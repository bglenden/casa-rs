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
    /// Set once a storage/assign failure leaves windows torn so subsequent
    /// writes or finish cannot commit corrupted partial state.
    failed: bool,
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

    fn open_store(&self) -> Result<Arc<ReplacingStore>, ObservationError> {
        Ok(Arc::new(
            ReplacingStore::new(
                #[cfg(not(unix))]
                &self.root,
                #[cfg(unix)]
                Arc::clone(&self.observation.directory),
            )
            .map_err(storage)?,
        ))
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
        let store = self.open_store()?;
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
        let store = self.open_store()?;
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
            failed: false,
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
        let store = self.open_store()?;
        let mut bindings = 0usize;
        let mut directories = 0usize;
        let mut windows = 0usize;
        for partition in self.partitions(&store, request, targets, declared)? {
            let mut held = 0usize;
            let mut replacement = 0usize;
            for target in &partition.targets {
                let variable = target.variable();
                // The selected runs, candidate units and merged claim ranges.
                let per_run = variable.len().saturating_add(4 * size_of::<Unit>());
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

macro_rules! target_window {
    ($self:expr, $window:ident => $body:expr) => {
        match $self {
            Self::Visibilities($window) => $body,
            Self::Flags($window) => $body,
            Self::Weights($window) => $body,
        }
    };
}

impl Target {
    fn variable(&self) -> &str {
        target_window!(self, w => w.variable())
    }

    /// The grid times `times` widened to whole chunk rows of the variable.
    fn chunk_rows(&self, times: Range<usize>) -> Range<usize> {
        target_window!(self, w => w.chunk_rows(times))
    }

    /// The most bytes the window holds ([`Window::held_bytes`]).
    fn held_bytes(&self) -> usize {
        target_window!(self, w => w.held_bytes())
    }

    /// Bound array and scratch for one replacement, respectively.
    fn workspace_bytes(&self) -> (usize, usize) {
        target_window!(self, w => w.workspace_bytes())
    }

    fn flush(&mut self, options: &CodecOptions) -> Result<(), ObservationError> {
        target_window!(self, w => w.flush(options))
    }
}

impl Msv4Updater<'_> {
    /// Write what every window of the open partition holds.
    fn flush(&mut self) -> Result<(), ObservationError> {
        if let Some(open) = self.open {
            for target in &mut self.partitions[open].targets {
                if let Err(error) = target.flush(&self.options) {
                    self.failed = true;
                    return Err(error);
                }
            }
            self.open = None;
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
                    .fold(0_usize, usize::saturating_add)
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
        if self.failed {
            return Err(request_error(
                "the MSv4 updater is poisoned after a prior storage failure",
            ));
        }
        self.flush()?;
        self.store.sync().map_err(storage)?;
        let counters = &self.store.counters;
        let mut report = self.report;
        report.units_read = counters.chunk_reads.load(Ordering::Relaxed);
        report.units_written = counters
            .replaced
            .load(Ordering::Relaxed)
            .saturating_add(counters.erased.load(Ordering::Relaxed));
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
        if self.failed {
            return Err(request_error(
                "the MSv4 updater is poisoned after a prior storage failure",
            ));
        }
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
            if let Err(error) = assign(
                target,
                value,
                times.clone(),
                (channels.clone(), all_channels.clone()),
                &products,
                &self.options,
            ) {
                self.failed = true;
                return Err(error);
            }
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

fn canonical_zero(value: f64) -> f64 {
    if value == 0.0 { 0.0 } else { value }
}

/// The dataset times of the batch at `address`, which must be contiguous.
fn dataset_times(
    address: &BatchAddress,
    entry: &PartitionEntry,
    known: &[f64],
) -> Result<Range<usize>, ObservationError> {
    let time = address.time();
    if time.reference() != entry.time_scale {
        return Err(request_error(
            "the batch's time scale does not match the partition's",
        ));
    }
    if address.times() == 0 {
        return Ok(0..0);
    }
    let first_offset = canonical_zero(time.seconds_since(0, entry.time_origin));
    let first = known
        .binary_search_by(|stored| canonical_zero(*stored).total_cmp(&first_offset))
        .map_err(|_| request_error("a batch time is not one of the dataset's"))?;
    let range = first..first.saturating_add(address.times());
    if !known.get(range.clone()).is_some_and(|offsets| {
        offsets.iter().enumerate().all(|(index, stored)| {
            canonical_zero(*stored).to_bits()
                == canonical_zero(time.seconds_since(index, entry.time_origin)).to_bits()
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
    let check_weights =
        |pred: &dyn Fn(usize, usize, usize) -> bool| -> Result<(), ObservationError> {
            let Some(weights) = batch.group.weights else {
                return Err(request_error(
                    "clearing MSv4 flags or writing MSv4 weights needs the traversal to read \
                     weights, which mark padding",
                ));
            };
            if weights
                .indexed_iter()
                .any(|((s, c, p), weight)| !weight.is_finite() && pred(s, c, p))
            {
                return Err(request_error(
                    "a flag cleared or a finite weight written where the store holds padding (a \
                     non-finite weight)",
                ));
            }
            Ok(())
        };
    match value {
        PatchValues::Flags {
            clear: Some(clear), ..
        } if clear.iter().any(|cleared| *cleared) => check_weights(&|s, c, p| clear[[s, c, p]]),
        PatchValues::Weights { values, channels } => {
            let all = *channels == WeightChannels::All;
            check_weights(&|s, c, p| values[[s, if all { 0 } else { c }, p]].is_finite())
        }
        _ => Ok(()),
    }
}

// The marker distinguishes a recoverable seed from a pre-existing array.
const SEED_MARKER: &[u8] = b"casa-rs pending derived visibility group\n";

const GROUP_ROLES: [&str; 5] = [
    "correlated_data",
    "flag",
    "weight",
    "uvw",
    "field_and_source",
];

fn strip_consolidated_metadata(doc: &mut serde_json::Value) -> bool {
    doc.as_object_mut()
        .and_then(|fields| fields.remove("consolidated_metadata"))
        .is_some()
}

fn invalidate_root_consolidated_metadata(store: &ReplacingStore) -> Result<(), ObservationError> {
    let root_key = super::read_store::metadata_key("")?;
    let Some(raw) = store.get(&root_key).map_err(storage)? else {
        return Ok(());
    };
    let mut doc: serde_json::Value = serde_json::from_slice(&raw).map_err(storage)?;
    if strip_consolidated_metadata(&mut doc) {
        let bytes = serde_json::to_vec_pretty(&doc).map_err(storage)?;
        store.set(&root_key, bytes.into()).map_err(storage)?;
        store.sync().map_err(storage)?;
    }
    Ok(())
}

fn seed_dataset_data_group(
    store: &Arc<ReplacingStore>,
    dataset: &str,
    entry: &casa_observation::PartitionEntry,
    base: &super::read::GroupArrays,
    group_name: &str,
    variable: &str,
    options: &CodecOptions,
) -> Result<(), ObservationError> {
    if !matches!(group_name, "corrected" | "model") {
        return Err(ObservationError::Unsupported {
            what: "adding a data group other than corrected or model to an MSv4 store",
        });
    }
    if !is_safe_segment(variable) {
        return Err(request_error(format!(
            "unsafe MSv4 variable name {variable:?}"
        )));
    }
    let rel = dataset.trim_start_matches('/');
    let ds_meta_key = super::read_store::metadata_key(dataset)?;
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
    strip_consolidated_metadata(&mut doc);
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
    } else if !pending {
        if store.size_key(&seed_key).map_err(storage)?.is_some() {
            return Err(occupied());
        }
        store.set(&seed_key, SEED_MARKER.into()).map_err(storage)?;
    }
    if pending {
        erase_seed_chunks(store, &destination)?;
    }
    let published = (|| -> Result<(), ObservationError> {
        store.set(&dst_meta_key, metadata).map_err(storage)?;
        store.sync().map_err(storage)?;
        match group_name {
            "corrected" => copy_array_chunks(store, &source, &destination, false)?,
            "model" => seed_model_chunks(
                &base.weights.with_storage(Arc::clone(store)),
                &destination,
                &entry.correlations,
                options,
            )?,
            _ => unreachable!("group_name validated above"),
        }
        store.sync().map_err(storage)?;
        invalidate_root_consolidated_metadata(store)?;
        store.set(&ds_meta_key, updated.into()).map_err(storage)
    })();
    if let Err(error) = published {
        // No group references this array. Erase only the new array's keys
        // through the held directory, preserving the original failure.
        let chunks_ok = erase_seed_chunks(store, &destination).is_ok();
        let meta_ok = store.erase(&dst_meta_key).is_ok();
        if chunks_ok && meta_ok {
            let _ = store.erase(&seed_key);
        }
        let _ = store.sync();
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
        && !segment.contains('\0')
}

fn validate_rel_and_variable(rel: &str, variable: &str) -> Result<(), ObservationError> {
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
    Ok(())
}

#[cfg(unix)]
fn remove_held_array_dir(
    root: &std::fs::File,
    rel: &str,
    variable: &str,
) -> Result<(), ObservationError> {
    validate_rel_and_variable(rel, variable)?;
    let (parent, _) =
        super::bound_root::subdirectory(root, Path::new(rel), false).map_err(storage)?;
    let name = std::ffi::CString::new(variable.as_bytes())
        .map_err(|_| request_error(format!("unsafe MSv4 variable name {variable:?}")))?;
    remove_dir_at(&parent, &name).map_err(storage)?;
    parent.sync_all().map_err(storage)
}

#[cfg(unix)]
fn remove_dir_at(parent: &std::fs::File, name: &std::ffi::CStr) -> std::io::Result<()> {
    use std::os::fd::AsRawFd;
    let child = match super::bound_root::open_at(parent, name, libc::O_RDONLY | libc::O_DIRECTORY) {
        Ok(dir) => dir,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    };
    let mut entries = super::bound_root::DirectoryEntries::open(&child)?;
    while let Some((entry_name, is_dir)) = entries.next_entry()? {
        let entry = entry_name.to_owned();
        if is_dir == Some(true) {
            remove_dir_at(&child, &entry)?;
            continue;
        }
        // SAFETY: `child` is an open directory fd and `entry` is NUL-terminated.
        if unsafe { libc::unlinkat(child.as_raw_fd(), entry.as_ptr(), 0) } != 0 {
            let err = std::io::Error::last_os_error();
            if is_dir.is_none() && matches!(err.raw_os_error(), Some(libc::EISDIR | libc::EPERM)) {
                remove_dir_at(&child, &entry)?;
            } else if err.kind() != std::io::ErrorKind::NotFound {
                return Err(err);
            }
        }
    }
    drop((entries, child));
    // SAFETY: `parent` is an open directory fd and `name` is NUL-terminated.
    if unsafe { libc::unlinkat(parent.as_raw_fd(), name.as_ptr(), libc::AT_REMOVEDIR) } != 0 {
        let err = std::io::Error::last_os_error();
        if err.kind() != std::io::ErrorKind::NotFound {
            return Err(err);
        }
    }
    Ok(())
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
    if dst.chunk_grid_shape() != grid {
        return Err(invalid(format!(
            "{} and {} have differing chunk grids",
            src.path(),
            dst.path()
        )));
    }
    for indices in &ArraySubset::new_with_shape(grid.to_vec()).indices() {
        let src_key = encoded_chunk_key(src, &indices)?;
        if let Some(bytes) = store.get(&src_key).map_err(storage)? {
            store
                .set(&encoded_chunk_key(dst, &indices)?, bytes)
                .map_err(storage)?;
        } else if erase_missing {
            store
                .erase(&encoded_chunk_key(dst, &indices)?)
                .map_err(storage)?;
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
    if dst.shape()[3] != correlations.len() as u64 {
        return Err(invalid(format!(
            "{} polarization extent {} does not match {} correlations",
            dst.path(),
            dst.shape()[3],
            correlations.len()
        )));
    }
    let fill_bytes = dst.fill_value().as_ne_bytes();
    if fill_bytes.len() != 8 {
        return Err(invalid(format!(
            "{} fill value is {} bytes, expected 8 for complex64",
            dst.path(),
            fill_bytes.len()
        )));
    }
    let fill = Complex32::new(
        f32::from_ne_bytes(fill_bytes[0..4].try_into().expect("four bytes")),
        f32::from_ne_bytes(fill_bytes[4..8].try_into().expect("four bytes")),
    );
    let unit: Vec<Complex32> = correlations
        .iter()
        .map(|corr| initial_model_visibility(corr.casacore_code()))
        .collect();
    for indices in &ArraySubset::new_with_shape(grid.to_vec()).indices() {
        let bounded = dst.chunk_subset_bounded(&indices).map_err(storage)?;
        let extent = bounded.shape_usize();
        let start_pol = bounded.start()[3] as usize;
        let chunk_shape = dst.chunk_shape_usize(&indices).map_err(storage)?;
        let chunk_len = chunk_shape
            .iter()
            .try_fold(1_usize, |acc, &n| acc.checked_mul(n))
            .ok_or_else(|| invalid(format!("{} chunk shape overflows memory", dst.path())))?;
        let w_vals = weights
            .retrieve_array_subset_opt::<Vec<f32>>(&bounded, options)
            .map_err(storage)?;
        if w_vals.iter().all(|w| !w.is_finite()) && fill.re.is_nan() && fill.im.is_nan() {
            continue;
        }
        let mut chunk = vec![fill; chunk_len];
        for it in 0..extent[0] {
            for ib in 0..extent[1] {
                for ic in 0..extent[2] {
                    for ip in 0..extent[3] {
                        let w_idx = ((it * extent[1] + ib) * extent[2] + ic) * extent[3] + ip;
                        if w_vals[w_idx].is_finite() {
                            let dst_idx = ((it * chunk_shape[1] + ib) * chunk_shape[2] + ic)
                                * chunk_shape[3]
                                + ip;
                            chunk[dst_idx] = unit[start_pol + ip];
                        }
                    }
                }
            }
        }
        dst.store_chunk_opt(&indices, chunk.as_slice(), options)
            .map_err(storage)?;
    }
    Ok(())
}

/// Remove a derived MSv4 data group (`"corrected"` or `"model"`) from every
/// dataset in the processing set at `path`, erasing its underlying array if no
/// remaining group references it.
///
/// # Errors
///
/// Refuses removing `"base"`, owned flag-version snapshot groups, the sole
/// remaining data group of any dataset, concurrent in-process update sessions,
/// or malformed/unwritable MSv4 stores.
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
    let mut updates = Vec::new();
    let mut unreferenced = Vec::new();
    for dataset in &obs.datasets {
        let rel = dataset.path.trim_start_matches('/');
        let ds_meta_key = super::read_store::metadata_key(&dataset.path)?;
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
        let Some(existing) = groups.get(group) else {
            continue;
        };
        if existing
            .get("flag")
            .and_then(serde_json::Value::as_str)
            .is_some_and(|flag| {
                crate::observation_io::flag_versions::is_flag_snapshot_group(group, flag)
            })
        {
            return Err(request_error(format!(
                "use Msv4FlagVersions::delete to remove flag version {group:?}"
            )));
        }
        if groups.len() <= 1 {
            return Err(request_error(format!(
                "cannot remove the sole remaining data group {group:?} from {}",
                dataset.path
            )));
        }
        let removed = groups.remove(group).expect("checked present");
        if let Some(variable) = removed
            .get("correlated_data")
            .and_then(serde_json::Value::as_str)
            && !groups.values().any(|entry| {
                GROUP_ROLES.iter().any(|role| {
                    entry.get(role).and_then(serde_json::Value::as_str) == Some(variable)
                })
            })
        {
            validate_rel_and_variable(rel, variable)?;
            unreferenced.push((rel.to_owned(), variable.to_owned()));
        }
        strip_consolidated_metadata(&mut doc);
        updates.push((
            ds_meta_key,
            serde_json::to_vec_pretty(&doc).map_err(storage)?,
        ));
    }
    if updates.is_empty() {
        return Ok(false);
    }
    invalidate_root_consolidated_metadata(&store)?;
    for (ds_meta_key, updated) in updates {
        store.set(&ds_meta_key, updated.into()).map_err(storage)?;
    }
    store.sync().map_err(storage)?;
    for (rel, variable) in unreferenced {
        #[cfg(unix)]
        remove_held_array_dir(&obs.directory, &rel, &variable)?;
        #[cfg(not(unix))]
        {
            validate_rel_and_variable(&rel, &variable)?;
            let dir = if rel.is_empty() {
                path.join(&variable)
            } else {
                path.join(&rel).join(&variable)
            };
            if dir.exists() {
                std::fs::remove_dir_all(&dir).map_err(storage)?;
            }
        }
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::observation_io::msv4::store::FailurePoint;
    use crate::observation_io::open_update;
    use casa_observation::{
        BatchBuffers, CorrelationRequest, FieldSelection, Grouping, ReadEvent, Roles,
        TimeSelection, UpdateTarget, WeightRequest,
    };

    fn unpack_trial(root: &Path) -> std::path::PathBuf {
        let trial = include_bytes!("../../../tests/fixtures/ms_trial/ms_trial.ps.zarr.tgz");
        tar::Archive::new(flate2::read::GzDecoder::new(trial.as_slice()))
            .unpack(root)
            .unwrap();
        root.join("ms_trial.ps.zarr")
    }

    #[test]
    fn safe_segment_dataset_times_and_poisoned_updater() {
        for bad in ["", ".", "..", "a/b", "a\\b", "bad\0seg"] {
            assert!(!is_safe_segment(bad), "{bad:?}");
        }
        assert!(is_safe_segment("VISIBILITY_MODEL"));
        let root = tempfile::tempdir().unwrap();
        let path = unpack_trial(root.path());
        let req = AccessRequest {
            partitions: vec![PartitionId(0)],
            data_group: "base".into(),
            roles: Roles::ALL,
            channels: 0..8,
            correlations: CorrelationRequest::ALL,
            times: TimeSelection::All,
            fields: FieldSelection::All,
            weights: WeightRequest::Stored,
            grouping: Grouping::None,
            batch_bytes: usize::MAX,
        };
        let obs = Msv4Observation::open(&path).unwrap();
        let entry = obs.catalogue().partition(PartitionId(0));
        let mut cursor = obs.bind_read(&req).unwrap();
        let mut buffers = BatchBuffers::default();
        let address = loop {
            if let Some(ReadEvent::Batch(b)) = cursor.next(&mut buffers).unwrap() {
                break b.address();
            }
        };
        assert_eq!(
            dataset_times(&address, entry, &obs.datasets[0].times).unwrap(),
            0..address.times()
        );
        let tai = PartitionEntry {
            time_scale: casa_core::measures::EpochRef::TAI,
            ..entry.clone()
        };
        assert!(matches!(
            dataset_times(&address, &tai, &obs.datasets[0].times),
            Err(ObservationError::InvalidRequest { .. })
        ));
    }

    #[test]
    fn seed_rollback_cleans_marker_and_pending_seed_without_metadata_erases_strays() {
        let root = tempfile::tempdir().unwrap();
        let path = unpack_trial(root.path());
        let obs = Msv4Observation::open(&path).unwrap();
        let store = Arc::new(ReplacingStore::new(Arc::clone(&obs.directory)).unwrap());
        store.fail_after(2, FailurePoint::BeforeWrite);
        let err = seed_dataset_data_group(
            &store,
            "/ms_trial_0",
            obs.catalogue().partition(PartitionId(0)),
            &obs.datasets[0].groups[0],
            "corrected",
            "VISIBILITY_CORRECTED",
            &super::super::codec_options(),
        );
        assert!(matches!(err, Err(ObservationError::Storage(_))));
        let corr = path.join("ms_trial_0/VISIBILITY_CORRECTED");
        assert!(!corr.join(".casars-seeding").exists() && !corr.join("zarr.json").exists());
        drop(obs);

        let stray = corr.join("c/0/0/0/0");
        std::fs::create_dir_all(stray.parent().unwrap()).unwrap();
        std::fs::write(corr.join(".casars-seeding"), SEED_MARKER).unwrap();
        std::fs::write(&stray, b"corrupt stray chunk").unwrap();
        let target = UpdateTarget {
            create: true,
            ..UpdateTarget::new("corrected", WritableRole::Visibilities)
        };
        open_update(&path, &OpenOptions::default(), &[target])
            .unwrap()
            .initialize_msv4_targets()
            .unwrap();
        let cat = Msv4Observation::open(&path).unwrap();
        assert!(
            cat.catalogue()
                .partition(PartitionId(0))
                .data_group("corrected")
                .is_some()
        );
    }
}
