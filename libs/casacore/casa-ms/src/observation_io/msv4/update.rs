// SPDX-License-Identifier: LGPL-3.0-or-later
//! Writing back to an MSv4 processing set: each target variable's chunks
//! are replaced whole through the [`ReplacingStore`], from a held window of
//! one chunk-row of times ([`Window`]).
//!
//! Batches may come in any order; each moves the window, and a window left
//! for another row is written then. Every chunk the updater writes replaces
//! the stored object atomically: a failure leaves chunks already replaced
//! intact and the others as they were. Each updater has its own store
//! for counting chunk reads and writes and tracking changed directories.
//! Large updates synchronize directories in batches during flush. Finish
//! synchronizes any remaining directories.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;
use std::path::Path;
#[cfg(not(unix))]
use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, PoisonError};

use casa_observation::{
    AccessRequest, BatchAddress, Correlation, ObservationError, PartitionEntry, PartitionId,
    PatchValues, ResolvedTarget, TimeRuns, UpdateReport, Updater, VisibilityBatch, WeightChannels,
    WritableRole, check_values, refuse_payload_checks,
};
use num_complex::Complex32;
use zarrs::array::{Array, ArraySubset, CodecOptions};
use zarrs::storage::{ReadableStorageTraits, StoreKey, WritableStorageTraits};

use super::Msv4Observation;
use super::metadata::{chunk_bytes, invalid, storage};
use super::store::ReplacingStore;
use super::window::Window;
use crate::observation_io::OpenOptions;
use crate::observation_io::flag_versions::{owned_flag_version_array, snapshot_group_for_array};
use crate::observation_io::update::{Claim, Intent, Unit, request_error};
use crate::schema::main_table::initial_model_visibility;

/// An MSv4 opened for update: the observation it reads and the
/// processing set its updaters replace chunks in, each through a
/// [`ReplacingStore`] of its own.
pub(in crate::observation_io) struct Msv4Update {
    observation: Msv4Observation,
    initialization: Mutex<Initialization>,
    #[cfg(not(unix))]
    root: PathBuf,
    /// The failure the next updater's store injects (failure laws).
    #[cfg(test)]
    failure: std::sync::Mutex<Option<(usize, super::store::FailurePoint)>>,
}

#[derive(Default)]
struct Initialization {
    published: BTreeSet<String>,
    /// Peak seeding workspace by group, shared by estimates of each partition.
    bytes: BTreeMap<String, usize>,
}

/// One bound target's window in one partition.
enum Target {
    Visibilities(Window<Complex32>),
    Flags(Window<bool>),
    Weights(Window<f32>),
}

/// One requested partition: its dataset times by bit pattern and its
/// targets' windows.
struct Partition {
    id: PartitionId,
    /// The dataset times the traversal selects.
    selected: TimeRuns,
    targets: Vec<Target>,
}

struct Msv4Updater<'s> {
    update: &'s Msv4Update,
    _claim: Claim<'s>,
    /// This updater's store: its counts and the directories it changed.
    store: Arc<ReplacingStore>,
    roles: Vec<WritableRole>,
    partitions: Vec<Partition>,
    /// The partition whose windows hold values.
    open: Option<usize>,
    /// The traversal's channels, which every batch delivers.
    channels: Range<usize>,
    options: CodecOptions,
    report: UpdateReport,
}

impl Msv4Update {
    pub(in crate::observation_io) fn open(
        path: &Path,
        options: &OpenOptions,
    ) -> Result<Self, ObservationError> {
        Ok(Self {
            observation: Msv4Observation::open_with(path, options)?,
            initialization: Mutex::default(),
            #[cfg(not(unix))]
            root: path.to_path_buf(),
            #[cfg(test)]
            failure: std::sync::Mutex::new(None),
        })
    }

    /// An update over `observation`, opened already.
    pub(in crate::observation_io) fn over(observation: Msv4Observation) -> Self {
        Self {
            #[cfg(not(unix))]
            root: observation.path().to_path_buf(),
            observation,
            initialization: Mutex::default(),
            #[cfg(test)]
            failure: std::sync::Mutex::new(None),
        }
    }

    pub(in crate::observation_io) fn observation(&self) -> &Msv4Observation {
        &self.observation
    }

    #[cfg(unix)]
    pub(in crate::observation_io) fn save_flag_backup<'a>(
        &self,
        targets: impl IntoIterator<Item = (PartitionId, &'a str)>,
        prefix: &str,
        comment: &str,
        budget: usize,
    ) -> Result<String, ObservationError> {
        let targets = targets
            .into_iter()
            .map(|(partition, variable)| {
                self.observation
                    .datasets
                    .get(partition.0 as usize)
                    .map(|dataset| (dataset.path.trim_start_matches('/'), variable))
                    .ok_or_else(|| {
                        request_error(format!("unknown flag backup partition {partition:?}"))
                    })
            })
            .collect::<Result<Vec<_>, _>>()?;
        super::flag_versions::Msv4FlagVersions::open_held(
            Arc::clone(&self.observation.directory),
            budget,
        )?
        .save_automatic(targets, prefix, comment)
    }

    /// Seed the session's missing groups before any updater changes their
    /// initial values, flags or weights. The reader keeps
    /// its original catalogue and the writer binds the inherited layout.
    pub(in crate::observation_io) fn prepare_targets(
        &self,
        targets: &[ResolvedTarget],
    ) -> Result<(), ObservationError> {
        if !targets.iter().any(creates_group) {
            return Ok(());
        }
        let mut initialization = self
            .initialization
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let needs_initialization = |target: &ResolvedTarget| {
            creates_group(target) && !initialization.published.contains(&target.target.data_group)
        };
        if !targets.iter().any(needs_initialization) {
            return Ok(());
        }
        let store = Arc::new(
            ReplacingStore::new(
                #[cfg(not(unix))]
                &self.root,
                #[cfg(unix)]
                Arc::clone(&self.observation.directory),
            )
            .map_err(storage)?,
        );
        let options = super::codec_options();
        for target in targets.iter().filter(|target| creates_group(target)) {
            if initialization.published.contains(&target.target.data_group) {
                continue;
            }
            for (index, dataset) in self.observation.datasets.iter().enumerate() {
                if dataset
                    .groups
                    .iter()
                    .any(|group| group.record.name == target.target.data_group)
                {
                    continue;
                }
                let entry = &self.observation.catalogue().partitions[index];
                seed_dataset_data_group(
                    &store,
                    &dataset.path,
                    entry,
                    base_group(dataset, entry)?,
                    &target.target.data_group,
                    &target.variable,
                    &options,
                )?;
            }
            initialization
                .published
                .insert(target.target.data_group.clone());
        }
        Ok(())
    }

    /// Fail the replacement of the next updater's store that follows
    /// `replacements` completed ones, at `point` (failure laws).
    #[cfg(test)]
    pub(in crate::observation_io) fn fail_after(
        &self,
        replacements: usize,
        point: super::store::FailurePoint,
    ) {
        *self.failure.lock().expect("failure hook") = Some((replacements, point));
    }

    /// Open the windows of `targets` in each partition `request` reads,
    /// and claim the chunk rows of times they may replace: the selected
    /// times widened to whole chunk rows of each variable.
    pub(in crate::observation_io) fn updater<'s>(
        &'s self,
        request: &AccessRequest,
        targets: &[&ResolvedTarget],
        declared: &[ResolvedTarget],
        claim: impl FnOnce(Vec<Unit>) -> Result<Claim<'s>, ObservationError>,
    ) -> Result<Box<dyn Updater + 's>, ObservationError> {
        let store = Arc::new(
            ReplacingStore::new(
                #[cfg(not(unix))]
                &self.root,
                #[cfg(unix)]
                Arc::clone(&self.observation.directory),
            )
            .map_err(storage)?,
        );
        #[cfg(test)]
        if let Some((replacements, point)) = self.failure.lock().expect("failure hook").take() {
            store.fail_after(replacements, point);
        }
        let partitions = self.partitions(&store, request, targets, declared)?;
        let units = partitions
            .iter()
            .flat_map(|partition| {
                partition.targets.iter().flat_map(|window| {
                    partition.selected.runs().iter().map(|run| Unit {
                        partition: partition.id,
                        variable: window.variable().to_owned(),
                        times: window.chunk_rows(run.clone()),
                    })
                })
            })
            .collect();
        let claim = claim(units)?;
        self.prepare_targets(declared)?;
        Ok(Box::new(Msv4Updater {
            update: self,
            _claim: claim,
            store,
            roles: targets.iter().map(|target| target.target.role).collect(),
            partitions,
            open: None,
            channels: request.channels.clone(),
            options: super::codec_options(),
            report: UpdateReport::default(),
        }))
    }

    /// All bindings and claims survive initialization and writing. Only
    /// one partition holds payloads, and only one chunk is replaced at a time.
    pub(in crate::observation_io) fn write_bytes(
        &self,
        request: &AccessRequest,
        targets: &[&ResolvedTarget],
        declared: &[ResolvedTarget],
    ) -> Result<usize, ObservationError> {
        let store = Arc::new(
            ReplacingStore::new(
                #[cfg(not(unix))]
                &self.root,
                #[cfg(unix)]
                Arc::clone(&self.observation.directory),
            )
            .map_err(storage)?,
        );
        let mut bindings = 0usize;
        let mut directories = 0usize;
        let mut windows = 0usize;
        for partition in self.partitions(&store, request, targets, declared)? {
            let mut held = 0usize;
            let mut replacement = 0usize;
            for target in &partition.targets {
                let variable = target.variable();
                // The selected runs, candidate units and merged claim ranges.
                let per_run = variable.len() + 4 * size_of::<Unit>();
                let claims = partition.selected.runs().len().saturating_mul(per_run);
                let (binding, chunk) = target.workspace_bytes();
                bindings = bindings.saturating_add(binding).saturating_add(claims);
                directories = directories.max(store.update_directory_bytes(variable));
                held = held.saturating_add(target.held_bytes());
                replacement = replacement.max(chunk);
            }
            windows = windows.max(held.saturating_add(replacement));
        }
        let writing = windows.saturating_add(directories);
        Ok(bindings.saturating_add(writing.max(self.seed_bytes(&store, declared)?)))
    }

    /// Activation may initialize groups beyond the selected partitions.
    /// Each dataset publishes before the next one is seeded.
    fn seed_bytes(
        &self,
        store: &ReplacingStore,
        targets: &[ResolvedTarget],
    ) -> Result<usize, ObservationError> {
        if !targets.iter().any(creates_group) {
            return Ok(0);
        }
        let mut initialization = self
            .initialization
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let mut most = 0;
        for target in targets.iter().filter(|target| creates_group(target)) {
            let group = &target.target.data_group;
            if initialization.published.contains(group) {
                continue;
            }
            let peak = match initialization.bytes.get(group) {
                Some(&bytes) => bytes,
                None => {
                    let bytes = self.group_seed_bytes(store, target)?;
                    initialization.bytes.insert(group.clone(), bytes);
                    bytes
                }
            };
            most = most.max(peak);
        }
        Ok(most)
    }

    fn group_seed_bytes(
        &self,
        store: &ReplacingStore,
        target: &ResolvedTarget,
    ) -> Result<usize, ObservationError> {
        let group = target.target.data_group.as_str();
        let mut most = 0;
        for (dataset, entry) in self
            .observation
            .datasets
            .iter()
            .zip(&self.observation.catalogue().partitions)
        {
            if dataset
                .groups
                .iter()
                .any(|entry| entry.record.name == group)
            {
                continue;
            }
            let base = base_group(dataset, entry)?;
            let meta_bytes = |path: &str| {
                let key = super::read_store::metadata_key(path)?;
                let size = store
                    .size_key(&key)
                    .map_err(storage)?
                    .ok_or_else(|| invalid(format!("missing Zarr metadata {}", key.as_str())))?;
                Ok::<_, ObservationError>(super::decoded_group_metadata_bytes(size))
            };
            let header = meta_bytes(&dataset.path)?;
            // The source visibility handle, raw header and new array
            // description can coexist during seeding.
            let visibility_meta = meta_bytes(base.values.path().as_str())?.saturating_mul(2);
            let visibility = chunk_bytes(&base.values)?;
            // Corrected holds an encoded chunk. Model also holds its
            // output, a weight subset, and one weight decoder at a time.
            let payload = if group == "model" {
                visibility
                    .saturating_mul(3)
                    .saturating_add(chunk_bytes(&base.weights)?.saturating_mul(2))
                    .saturating_add(meta_bytes(base.weights.path().as_str())?)
            } else {
                visibility.saturating_mul(2)
            };
            let bytes = super::GROUP_METADATA_OVERHEAD
                .saturating_add(header)
                .saturating_add(visibility_meta)
                .saturating_add(seed_directory_bytes(
                    &base.values,
                    &dataset.path,
                    &target.variable,
                ))
                .saturating_add(payload);
            most = most.max(bytes);
        }
        Ok(most)
    }

    /// Each partition `request` reads, with the windows of `targets` over
    /// `store`.
    fn partitions(
        &self,
        store: &Arc<ReplacingStore>,
        request: &AccessRequest,
        targets: &[&ResolvedTarget],
        declared: &[ResolvedTarget],
    ) -> Result<Vec<Partition>, ObservationError> {
        let estimate = self.observation.estimate(request)?;
        let mut partitions = Vec::with_capacity(request.partitions.len());
        for (id, selection) in request.partitions.iter().zip(&estimate.partitions) {
            let (dataset, entry) = self.observation.dataset(*id)?;
            let mut windows = Vec::with_capacity(targets.len());
            for target in targets {
                let group = dataset
                    .groups
                    .iter()
                    .find(|group| group.record.name == target.target.data_group);
                let channels = request.channels.clone();
                let (group, destination) = match group {
                    Some(group) => (group, None),
                    None => {
                        let creation = declared
                            .iter()
                            .find(|declaration| {
                                creates_group(declaration)
                                    && declaration.target.data_group == target.target.data_group
                            })
                            .ok_or_else(|| {
                                request_error(format!(
                                    "{id:?} has no data group {}",
                                    target.target.data_group
                                ))
                            })?;
                        let template = base_group(dataset, entry)?;
                        if target.target.role != WritableRole::Visibilities
                            && target.target.aliases == casa_observation::AliasScope::Refuse
                        {
                            return Err(request_error(format!(
                                "group {} will share {:?} with {}; accept those aliases to write it",
                                target.target.data_group, target.target.role, template.record.name
                            )));
                        }
                        (template, Some(&creation.variable))
                    }
                };
                let planned = match target.target.role {
                    WritableRole::Visibilities => {
                        let array = match destination {
                            Some(variable) => Array::new_with_metadata(
                                Arc::clone(store),
                                &format!("{}/{variable}", dataset.path),
                                group.values.metadata().clone(),
                            )
                            .map_err(storage)?,
                            None => group.values.with_storage(Arc::clone(store)),
                        };
                        Target::Visibilities(Window::new(array, channels)?)
                    }
                    WritableRole::Flags => {
                        refuse_snapshot_flag_write(store, &dataset.path, &group.record.flag)?;
                        Target::Flags(Window::new(
                            group.flags.with_storage(Arc::clone(store)),
                            channels,
                        )?)
                    }
                    // A weight patch may change every channel
                    // (`WeightChannels::All`).
                    WritableRole::Weights => Target::Weights(Window::new(
                        group.weights.with_storage(Arc::clone(store)),
                        0..catalogue_channels(self, *id),
                    )?),
                };
                if windows
                    .iter()
                    .any(|window: &Target| window.variable() == planned.variable())
                {
                    return Err(request_error(format!(
                        "two bound targets write {}; bind it once",
                        planned.variable()
                    )));
                }
                windows.push(planned);
            }
            partitions.push(Partition {
                id: *id,
                selected: selection.time_runs.clone(),
                targets: windows,
            });
        }
        Ok(partitions)
    }
}

fn creates_group(target: &ResolvedTarget) -> bool {
    target.target.create && target.target.role == WritableRole::Visibilities
}

fn refuse_snapshot_flag_write(
    store: &Arc<ReplacingStore>,
    dataset: &str,
    flag: &str,
) -> Result<(), ObservationError> {
    if !owned_flag_version_array(flag) {
        return Ok(());
    }
    let header = zarrs::group::Group::open(Arc::clone(store), dataset).map_err(storage)?;
    let groups = header
        .attributes()
        .get("data_groups")
        .and_then(serde_json::Value::as_object)
        .ok_or_else(|| invalid(format!("{dataset} has no data groups")))?;
    if let Some(snapshot) = snapshot_group_for_array(groups, flag) {
        return Err(request_error(format!(
            "active flags share an array with snapshot {snapshot} in {dataset}"
        )));
    }
    Ok(())
}

fn base_group<'a>(
    dataset: &'a super::read::Dataset,
    entry: &PartitionEntry,
) -> Result<&'a super::read::GroupArrays, ObservationError> {
    entry
        .initialization_group()
        .and_then(|(index, _)| dataset.groups.get(index))
        .ok_or_else(|| invalid(format!("dataset {} has no base data group", dataset.path)))
}

/// Bound the paths retained before directory synchronization. Built-in
/// slash encodings create one directory per prefix of the chunk grid.
pub(super) fn seed_directory_bytes<S>(array: &Array<S>, dataset: &str, variable: &str) -> usize {
    let grid = array.chunk_grid_shape();
    let last: Vec<_> = grid.iter().map(|extent| extent.saturating_sub(1)).collect();
    let encoding = array.chunk_key_encoding();
    let key = encoding.encode(&last);
    let components = key.as_str().split('/').count();
    let directories = if components == 1 {
        0
    } else if matches!(encoding.metadata().name(), "default" | "v2") {
        grid.iter()
            .take(grid.len().saturating_sub(1))
            .scan(1_usize, |prefix, &extent| {
                *prefix = prefix.saturating_mul(usize::try_from(extent).unwrap_or(usize::MAX));
                Some(*prefix)
            })
            .fold(0, usize::saturating_add)
    } else {
        grid.iter().fold(components, |count, &extent| {
            count.saturating_mul(usize::try_from(extent).unwrap_or(usize::MAX))
        })
    };
    let path_bytes = dataset.len() + variable.len() + key.as_str().len() + 2;
    // Include the dataset, the array, the chunk prefix and the store root.
    ReplacingStore::directory_bytes(directories.saturating_add(4), path_bytes)
}

impl Target {
    fn variable(&self) -> &str {
        match self {
            Self::Visibilities(window) => window.variable(),
            Self::Flags(window) => window.variable(),
            Self::Weights(window) => window.variable(),
        }
    }

    /// The grid times `times` widened to whole chunk rows of the variable.
    fn chunk_rows(&self, times: Range<usize>) -> Range<usize> {
        match self {
            Self::Visibilities(window) => window.chunk_rows(times),
            Self::Flags(window) => window.chunk_rows(times),
            Self::Weights(window) => window.chunk_rows(times),
        }
    }

    /// The most bytes the window holds ([`Window::held_bytes`]).
    fn held_bytes(&self) -> usize {
        match self {
            Self::Visibilities(window) => window.held_bytes(),
            Self::Flags(window) => window.held_bytes(),
            Self::Weights(window) => window.held_bytes(),
        }
    }

    /// Bound array and scratch for one replacement, respectively.
    fn workspace_bytes(&self) -> (usize, usize) {
        match self {
            Self::Visibilities(window) => window.workspace_bytes(),
            Self::Flags(window) => window.workspace_bytes(),
            Self::Weights(window) => window.workspace_bytes(),
        }
    }
}

impl Msv4Updater<'_> {
    /// Write what every window of the open partition holds.
    fn flush(&mut self) -> Result<(), ObservationError> {
        if let Some(open) = self.open.take() {
            for target in &mut self.partitions[open].targets {
                match target {
                    Target::Visibilities(window) => window.flush(&self.options)?,
                    Target::Flags(window) => window.flush(&self.options)?,
                    Target::Weights(window) => window.flush(&self.options)?,
                }
            }
        }
        Ok(())
    }

    /// The most bytes the windows hold at once: one partition's.
    fn held_bytes(&self) -> usize {
        self.partitions
            .iter()
            .map(|partition| {
                partition
                    .targets
                    .iter()
                    .map(Target::held_bytes)
                    .sum::<usize>()
            })
            .max()
            .unwrap_or(0)
    }
}

impl Updater for Msv4Updater<'_> {
    fn write(
        &mut self,
        batch: &VisibilityBatch<'_>,
        values: &[PatchValues<'_>],
    ) -> Result<(), ObservationError> {
        let address = batch.address();
        // Shapes first: the padding check indexes the values by the batch.
        check_values(&address, &self.roles, values)?;
        for value in values {
            refuse_padding_changes(batch, value)?;
        }
        self.write_checked(&address, values)
    }

    fn write_at(
        &mut self,
        address: &BatchAddress,
        values: &[PatchValues<'_>],
    ) -> Result<(), ObservationError> {
        refuse_payload_checks(values)?;
        check_values(address, &self.roles, values)?;
        self.write_checked(address, values)
    }

    fn finish(mut self: Box<Self>) -> Result<UpdateReport, ObservationError> {
        self.flush()?;
        self.store.sync().map_err(storage)?;
        let counters = &self.store.counters;
        let mut report = self.report;
        report.units_read = counters.chunk_reads.load(Ordering::Relaxed);
        report.units_written =
            counters.replaced.load(Ordering::Relaxed) + counters.erased.load(Ordering::Relaxed);
        report.held_bytes = self.held_bytes();
        Ok(report)
    }
}

impl Msv4Updater<'_> {
    /// Assign `values`, checked against the bound targets and the batch's
    /// shape ([`check_values`]), for the samples of the batch at `address`
    /// into the windows of its partition, moving them there first.
    fn write_checked(
        &mut self,
        address: &BatchAddress,
        values: &[PatchValues<'_>],
    ) -> Result<(), ObservationError> {
        if !Arc::ptr_eq(address.catalogue(), self.update.observation.catalogue()) {
            return Err(request_error(
                "the batch was not delivered by this session's observation",
            ));
        }
        // Every window holds the traversal's channels; a batch of others
        // would be refused by one target after another had taken it.
        if address.channels() != self.channels {
            return Err(request_error(
                "the batch's channels are not the traversal's the updater was bound to",
            ));
        }
        let index = self
            .partitions
            .iter()
            .position(|partition| partition.id == address.partition())
            .ok_or_else(|| request_error("the batch's partition is not the traversal's"))?;
        let entry = address.catalogue().partition(address.partition());
        let (dataset, _) = self.update.observation.dataset(address.partition())?;
        let times = dataset_times(address, entry, &dataset.times)?;
        if !self.partitions[index].selected.holds(times.clone()) {
            return Err(request_error(
                "the batch's times are outside the traversal's time and field selection",
            ));
        }
        let products = product_indices(address.correlations(), entry)?;
        if self.open != Some(index) {
            self.flush()?;
            self.open = Some(index);
        }
        let channels = address.channels();
        let all_channels = 0..entry.frequencies_hz.len();
        for (target, value) in self.partitions[index].targets.iter_mut().zip(values) {
            assign(
                target,
                value,
                times.clone(),
                (channels.clone(), all_channels.clone()),
                &products,
                &self.options,
            )?;
        }
        self.report.batches += 1;
        self.report.samples += address.samples();
        Ok(())
    }
}

/// Partition `id`'s channel count.
fn catalogue_channels(update: &Msv4Update, id: PartitionId) -> usize {
    update
        .observation
        .catalogue()
        .partition(id)
        .frequencies_hz
        .len()
}

/// Assign one target's values into its window.
fn assign(
    target: &mut Target,
    value: &PatchValues<'_>,
    times: Range<usize>,
    (channels, all_channels): (Range<usize>, Range<usize>),
    products: &[usize],
    options: &CodecOptions,
) -> Result<(), ObservationError> {
    match (target, value) {
        (Target::Visibilities(window), PatchValues::Visibilities { values, written }) => {
            if written.is_none()
                && let Some(values) = values.as_slice()
                && window.assign_contiguous(
                    times.clone(),
                    channels.clone(),
                    products,
                    options,
                    values,
                )?
            {
                return Ok(());
            }
            window.assign(times, channels, products, options, |s, c, p| {
                written
                    .is_none_or(|written| written[[s, c, p]])
                    .then(|| values[[s, c, p]])
            })
        }
        (Target::Flags(window), PatchValues::Flags { set, clear }) => {
            window.assign(times, channels, products, options, |s, c, p| {
                if set.as_ref().is_some_and(|set| set[[s, c, p]]) {
                    Some(true)
                } else if clear.as_ref().is_some_and(|clear| clear[[s, c, p]]) {
                    Some(false)
                } else {
                    None
                }
            })
        }
        (
            Target::Weights(window),
            PatchValues::Weights {
                values,
                channels: which,
            },
        ) => match which {
            WeightChannels::Delivered => {
                window.assign(times, channels, products, options, |s, c, p| {
                    Some(values[[s, c, p]])
                })
            }
            WeightChannels::All => {
                window.assign(times, all_channels, products, options, |s, _, p| {
                    Some(values[[s, 0, p]])
                })
            }
        },
        _ => Err(request_error("a patch value's role is not its target's")),
    }
}

/// The dataset times of the batch at `address`, which must be contiguous.
fn dataset_times(
    address: &BatchAddress,
    entry: &PartitionEntry,
    known: &[f64],
) -> Result<Range<usize>, ObservationError> {
    let time = address.time();
    let first_offset = time.seconds_since(0, entry.time_origin);
    // The held axis is strictly increasing. total_cmp preserves the exact
    // float identity of the old bit-key lookup, including signed zero.
    let first = known
        .binary_search_by(|stored| stored.total_cmp(&first_offset))
        .map_err(|_| request_error("a batch time is not one of the dataset's"))?;
    let range = first..first.saturating_add(address.times());
    if !known.get(range.clone()).is_some_and(|offsets| {
        offsets.iter().enumerate().all(|(index, stored)| {
            stored.to_bits() == time.seconds_since(index, entry.time_origin).to_bits()
        })
    }) {
        return Err(request_error(
            "the batch's times are not contiguous in the dataset",
        ));
    }
    Ok(range)
}

/// The delivered products' positions among the partition's.
fn product_indices(
    correlations: &[Correlation],
    entry: &PartitionEntry,
) -> Result<Vec<usize>, ObservationError> {
    correlations
        .iter()
        .map(|product| {
            entry
                .correlations
                .iter()
                .position(|known| known == product)
                .ok_or_else(|| request_error("a delivered product is not the partition's"))
        })
        .collect()
}

/// Refuse a change that would make padding read as an acquisition: a
/// cleared flag, or a finite weight, where the store holds padding (a
/// non-finite weight: XRADIO and casa-rs's writer pad with NaN weights).
/// Either change needs the traversal to read weights, which mark padding;
/// a non-finite weight of an acquisition is kept the same way.
fn refuse_padding_changes(
    batch: &VisibilityBatch<'_>,
    value: &PatchValues<'_>,
) -> Result<(), ObservationError> {
    let changes_padding: Box<dyn Fn(usize, usize, usize) -> bool + '_> = match value {
        PatchValues::Flags {
            clear: Some(clear), ..
        } if clear.iter().any(|cleared| *cleared) => Box::new(|s, c, p| clear[[s, c, p]]),
        PatchValues::Weights { values, channels } => {
            let all = *channels == WeightChannels::All;
            Box::new(move |s, c, p| values[[s, if all { 0 } else { c }, p]].is_finite())
        }
        _ => return Ok(()),
    };
    let Some(weights) = batch.group.weights else {
        return Err(request_error(
            "clearing MSv4 flags or writing MSv4 weights needs the traversal to read weights, \
             which mark padding",
        ));
    };
    if weights
        .indexed_iter()
        .any(|((s, c, p), weight)| !weight.is_finite() && changes_padding(s, c, p))
    {
        return Err(request_error(
            "a flag cleared or a finite weight written where the store holds padding (a \
             non-finite weight)",
        ));
    }
    Ok(())
}

// The marker distinguishes a recoverable seed from a pre-existing array.
const SEED_MARKER: &[u8] = b"casa-rs pending derived visibility group\n";

fn seed_dataset_data_group(
    store: &Arc<ReplacingStore>,
    dataset: &str,
    entry: &casa_observation::PartitionEntry,
    base: &super::read::GroupArrays,
    group_name: &str,
    variable: &str,
    options: &CodecOptions,
) -> Result<(), ObservationError> {
    let rel = dataset.trim_start_matches('/');
    let ds_meta_key = StoreKey::new(format!("{rel}/zarr.json")).map_err(storage)?;
    let seed_key = StoreKey::new(format!("{rel}/{variable}/.casars-seeding")).map_err(storage)?;
    let ds_bytes = store
        .get(&ds_meta_key)
        .map_err(storage)?
        .ok_or_else(|| invalid(format!("missing Zarr metadata {}", ds_meta_key.as_str())))?;
    let mut doc: serde_json::Value = serde_json::from_slice(&ds_bytes).map_err(storage)?;
    let groups = doc
        .pointer_mut("/attributes/data_groups")
        .and_then(serde_json::Value::as_object_mut)
        .ok_or_else(|| invalid(format!("dataset {dataset} has no data_groups map")))?;
    if let Some(group) = groups.get(group_name) {
        if group
            .get("correlated_data")
            .and_then(serde_json::Value::as_str)
            != Some(variable)
        {
            return Err(request_error(format!(
                "data group {group_name} changed in {dataset}"
            )));
        }
        // Retry a failed directory sync after a successful header replacement.
        store.sync_directory(Path::new(rel)).map_err(storage)?;
        if owns_seed(store, &seed_key)? {
            store.erase(&seed_key).map_err(storage)?;
            store.sync().map_err(storage)?;
        }
        return Ok(());
    }
    let mut new_entry = groups
        .get(&base.record.name)
        .and_then(serde_json::Value::as_object)
        .ok_or_else(|| {
            invalid(format!(
                "dataset {dataset} has no {} entry",
                base.record.name
            ))
        })?
        .clone();
    new_entry.insert(
        "correlated_data".to_owned(),
        serde_json::Value::String(variable.to_owned()),
    );
    groups.insert(group_name.to_owned(), serde_json::Value::Object(new_entry));
    let updated = serde_json::to_vec_pretty(&doc).map_err(storage)?;
    let dst_path = format!("{dataset}/{variable}");
    let src_meta_key = StoreKey::new(format!("{rel}/{}/zarr.json", base.record.correlated_data))
        .map_err(storage)?;
    let dst_meta_key = StoreKey::new(format!("{rel}/{variable}/zarr.json")).map_err(storage)?;
    let source = base.values.with_storage(Arc::clone(store));
    let destination =
        Array::new_with_metadata(Arc::clone(store), &dst_path, source.metadata().clone())
            .map_err(storage)?;
    let metadata = store
        .get(&src_meta_key)
        .map_err(storage)?
        .ok_or_else(|| invalid(format!("missing Zarr metadata {}", src_meta_key.as_str())))?;
    let occupied = || {
        request_error(format!(
            "cannot initialize {group_name}: {dst_path} is occupied by a different array or seed"
        ))
    };
    let pending = owns_seed(store, &seed_key)?;
    let existing = store.size_key(&dst_meta_key).map_err(storage)?;
    if let Some(bytes) = existing {
        if !pending
            || bytes != metadata.len() as u64
            || store.get(&dst_meta_key).map_err(storage)?.as_ref() != Some(&metadata)
        {
            return Err(occupied());
        }
        erase_seed_chunks(store, &destination)?;
    } else if !pending {
        if store.size_key(&seed_key).map_err(storage)?.is_some() {
            return Err(occupied());
        }
        store.set(&seed_key, SEED_MARKER.into()).map_err(storage)?;
    }
    store.set(&dst_meta_key, metadata).map_err(storage)?;
    store.sync().map_err(storage)?;
    let seeded = match group_name {
        "corrected" => copy_array_chunks(store, &source, &destination, false),
        "model" => seed_model_chunks(
            &base.weights.with_storage(Arc::clone(store)),
            &destination,
            &entry.correlations,
            options,
        ),
        _ => Err(ObservationError::Unsupported {
            what: "adding a data group other than corrected or model to an MSv4 store",
        }),
    };
    let published = seeded.and_then(|()| {
        store.sync().map_err(storage)?;
        store.set(&ds_meta_key, updated.into()).map_err(storage)
    });
    if let Err(error) = published {
        // No group references this array. Erase only the new array's keys
        // through the held directory, leaving earlier publications intact.
        erase_seed_chunks(store, &destination)?;
        store.erase(&dst_meta_key).map_err(storage)?;
        store.sync().map_err(storage)?;
        return Err(error);
    }
    store.sync().map_err(storage)?;
    store.erase(&seed_key).map_err(storage)?;
    store.sync().map_err(storage)
}

fn owns_seed(store: &ReplacingStore, key: &StoreKey) -> Result<bool, ObservationError> {
    Ok(
        store.size_key(key).map_err(storage)? == Some(SEED_MARKER.len() as u64)
            && store.get(key).map_err(storage)?.as_deref() == Some(SEED_MARKER),
    )
}

pub(super) fn erase_seed_chunks(
    store: &ReplacingStore,
    destination: &Array<ReplacingStore>,
) -> Result<(), ObservationError> {
    for indices in &ArraySubset::new_with_shape(destination.chunk_grid_shape().to_vec()).indices() {
        let key = encoded_chunk_key(destination, &indices)?;
        store.erase(&key).map_err(storage)?;
    }
    Ok(())
}

pub(super) fn is_safe_segment(segment: &str) -> bool {
    !segment.is_empty()
        && segment != "."
        && segment != ".."
        && !segment.contains('/')
        && !segment.contains('\\')
}

fn validated_child_dir(
    root: &Path,
    rel: &str,
    variable: &str,
) -> Result<std::path::PathBuf, ObservationError> {
    if !is_safe_segment(variable)
        || rel
            .split('/')
            .filter(|part| !part.is_empty())
            .any(|part| !is_safe_segment(part))
    {
        return Err(request_error(format!(
            "unsafe MSv4 variable path segment in {rel}/{variable}"
        )));
    }
    let trimmed = rel.trim_start_matches('/');
    let dataset_dir = if trimmed.is_empty() {
        root.to_path_buf()
    } else {
        root.join(trimmed)
    };
    Ok(dataset_dir.join(variable))
}

fn encoded_chunk_key(
    array: &Array<ReplacingStore>,
    indices: &[u64],
) -> Result<StoreKey, ObservationError> {
    let encoded = array.chunk_key_encoding().encode(indices);
    let prefix = array.path().as_str().trim_start_matches('/');
    let key = if prefix.is_empty() {
        encoded.as_str().to_owned()
    } else {
        format!("{prefix}/{}", encoded.as_str())
    };
    StoreKey::new(key).map_err(storage)
}

pub(super) fn copy_array_chunks(
    store: &Arc<ReplacingStore>,
    src: &Array<ReplacingStore>,
    dst: &Array<ReplacingStore>,
    erase_missing: bool,
) -> Result<(), ObservationError> {
    let grid = src.chunk_grid_shape();
    if grid.len() != 4 {
        return Err(invalid(format!("{} is not four-dimensional", src.path())));
    }
    for t in 0..grid[0] {
        for b in 0..grid[1] {
            for f in 0..grid[2] {
                for p in 0..grid[3] {
                    let indices = [t, b, f, p];
                    let src_key = encoded_chunk_key(src, &indices)?;
                    if let Some(bytes) = store.get(&src_key).map_err(storage)? {
                        let dst_key = encoded_chunk_key(dst, &indices)?;
                        store.set(&dst_key, bytes).map_err(storage)?;
                    } else if erase_missing {
                        store
                            .erase(&encoded_chunk_key(dst, &indices)?)
                            .map_err(storage)?;
                    }
                }
            }
        }
    }
    Ok(())
}

fn seed_model_chunks(
    weights: &Array<ReplacingStore>,
    dst: &Array<ReplacingStore>,
    correlations: &[casa_core::Correlation],
    options: &CodecOptions,
) -> Result<(), ObservationError> {
    let grid = dst.chunk_grid_shape();
    if grid.len() != 4 {
        return Err(invalid(format!("{} is not four-dimensional", dst.path())));
    }
    let fill_bytes = dst.fill_value().as_ne_bytes();
    let fill = Complex32::new(
        f32::from_ne_bytes(fill_bytes[0..4].try_into().expect("four bytes")),
        f32::from_ne_bytes(fill_bytes[4..8].try_into().expect("four bytes")),
    );
    let unit: Vec<Complex32> = correlations
        .iter()
        .map(|corr| initial_model_visibility(corr.casacore_code()))
        .collect();
    for t in 0..grid[0] {
        for b in 0..grid[1] {
            for f in 0..grid[2] {
                for p in 0..grid[3] {
                    let indices = [t, b, f, p];
                    let bounded = dst.chunk_subset_bounded(&indices).map_err(storage)?;
                    let extent = bounded.shape_usize();
                    let start: Vec<usize> = bounded.start().iter().map(|n| *n as usize).collect();
                    let chunk_shape = dst.chunk_shape_usize(&indices).map_err(storage)?;
                    let w_vals = weights
                        .retrieve_array_subset_opt::<Vec<f32>>(&bounded, options)
                        .map_err(storage)?;
                    if w_vals.iter().all(|w| !w.is_finite()) && fill.re.is_nan() && fill.im.is_nan()
                    {
                        continue;
                    }
                    let mut chunk = vec![fill; chunk_shape.iter().product()];
                    for it in 0..extent[0] {
                        for ib in 0..extent[1] {
                            for ic in 0..extent[2] {
                                for ip in 0..extent[3] {
                                    let w_idx =
                                        ((it * extent[1] + ib) * extent[2] + ic) * extent[3] + ip;
                                    if w_vals[w_idx].is_finite() {
                                        let dst_idx = ((it * chunk_shape[1] + ib) * chunk_shape[2]
                                            + ic)
                                            * chunk_shape[3]
                                            + ip;
                                        chunk[dst_idx] = unit[start[3] + ip];
                                    }
                                }
                            }
                        }
                    }
                    dst.store_chunk_opt(&indices, chunk.as_slice(), options)
                        .map_err(storage)?;
                }
            }
        }
    }
    Ok(())
}

/// Remove a derived MSv4 data group (`"corrected"` or `"model"`) from every
/// dataset in the processing set at `path`, erasing its underlying array if no
/// remaining group references it.
///
/// # Errors
///
/// Refuses removing `"base"`, concurrent in-process update sessions, or
/// malformed/unwritable MSv4 stores.
pub fn remove_data_group(path: &Path, group: &str) -> Result<bool, ObservationError> {
    if group == "base" {
        return Err(request_error("cannot remove the base data group"));
    }
    let _intent = Intent::take(path)?;
    let obs = Msv4Observation::open_with(path, &OpenOptions::default())?;
    let store = Arc::new(
        ReplacingStore::new(
            #[cfg(not(unix))]
            path,
            #[cfg(unix)]
            Arc::clone(&obs.directory),
        )
        .map_err(storage)?,
    );
    let mut removed_any = false;
    let mut unreferenced_dirs = Vec::new();
    for dataset in &obs.datasets {
        let rel = dataset.path.trim_start_matches('/');
        let ds_meta_key = StoreKey::new(format!("{rel}/zarr.json")).map_err(storage)?;
        let Some(ds_bytes) = store.get(&ds_meta_key).map_err(storage)? else {
            continue;
        };
        let mut doc: serde_json::Value = serde_json::from_slice(&ds_bytes).map_err(storage)?;
        let Some(groups) = doc
            .pointer_mut("/attributes/data_groups")
            .and_then(serde_json::Value::as_object_mut)
        else {
            continue;
        };
        let Some(removed) = groups.remove(group) else {
            continue;
        };
        removed_any = true;
        if let Some(variable) = removed
            .get("correlated_data")
            .and_then(serde_json::Value::as_str)
            && !groups.values().any(|entry| {
                entry
                    .get("correlated_data")
                    .and_then(serde_json::Value::as_str)
                    == Some(variable)
            })
        {
            unreferenced_dirs.push(validated_child_dir(path, rel, variable)?);
        }
        let updated = serde_json::to_vec_pretty(&doc).map_err(storage)?;
        store.set(&ds_meta_key, updated.into()).map_err(storage)?;
    }
    if removed_any {
        store.sync().map_err(storage)?;
        for dir in unreferenced_dirs {
            if dir.exists() {
                std::fs::remove_dir_all(&dir).map_err(storage)?;
            }
        }
    }
    Ok(removed_any)
}
