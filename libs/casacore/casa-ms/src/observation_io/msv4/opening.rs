// SPDX-License-Identifier: LGPL-3.0-or-later
//! What opening a processing set holds: projected from each dataset's
//! array shapes and element sizes before any is decoded, so that the
//! opening can be granted first ([`super::Msv4Observation::open_granted`]),
//! and counted by capacity once it is open
//! ([`super::Msv4Observation::held_bytes`]).
//!
//! A dataset's opening decodes its per-time coordinates (`time`,
//! `field_name`, `scan_name`), its baselines and frequencies, its field
//! datasets and their ephemerides, and keeps the times, each time's scan
//! and, for each data group, each time's field. The names are
//! `fixed_length_utf32`, so their decoded size is known from the array's
//! data type. Array handles hold their metadata, which the count takes
//! from its serialized size.

use std::io;
use std::path::Path;
use std::sync::Arc;

use casa_observation::{Catalogue, FieldId, ObservationError, OrderedBaseline, ScanId};
use zarrs::array::Array;

use super::ephemeris::{self, EPHEMERIS_DATASET};
use super::held;
use super::metadata::{
    has_node, invalid, open_array, open_group_v3, optional_array, selected_data_groups, storage,
    text,
};
use super::read::{Dataset, GroupArrays, Msv4Observation, dataset_antennas};
use super::read_store::ReadStore;
use crate::observation_io::OpenOptions;

#[derive(Clone, Copy)]
pub(super) enum OpeningProfile {
    Full,
    #[cfg(unix)]
    Summary,
    #[cfg(unix)]
    Catalogue,
}

impl OpeningProfile {
    pub(super) fn only_group(self) -> Option<&'static str> {
        match self {
            #[cfg(unix)]
            Self::Summary => Some("base"),
            _ => None,
        }
    }

    #[cfg(unix)]
    pub(super) fn group_identified_sessions(self) -> bool {
        matches!(self, Self::Catalogue)
    }

    #[cfg(not(unix))]
    pub(super) fn group_identified_sessions(self) -> bool {
        false
    }
}

impl Msv4Observation {
    /// Open the processing set at `path`.
    ///
    /// Decoding runs on the calling thread: the codec options fix zarrs'
    /// concurrency target at one rather than its default of the global rayon
    /// pool's size.
    ///
    /// # Errors
    ///
    /// When the store is not a processing set of the supported profile.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, ObservationError> {
        Self::open_with(path, &OpenOptions::default())
    }

    /// [`Self::open`] with `options`.
    ///
    /// # Errors
    ///
    /// As [`Self::open`].
    pub fn open_with(
        path: impl AsRef<Path>,
        options: &OpenOptions,
    ) -> Result<Self, ObservationError> {
        Self::open_granted(path, options, &mut |_| Ok(()))
    }

    /// [`Self::open_with`], asking `grant` for the bytes the opening will
    /// hold: metadata before it is parsed, then before decoding any dataset
    /// what each dataset holds once
    /// open and, beyond, the largest dataset's decoding, projected from the
    /// arrays' shapes and element sizes (the `opening` module). The
    /// processing set's metadata documents and the projection are read
    /// first. An error from `grant` refuses the opening with nothing more
    /// decoded. What the opened observation holds is
    /// [`Self::held_bytes`], to which a caller that admitted the grant
    /// trims or raises its charge.
    ///
    /// # Errors
    ///
    /// As [`Self::open`], and whatever `grant` returns.
    pub fn open_granted(
        path: impl AsRef<Path>,
        options: &OpenOptions,
        grant: &mut dyn FnMut(usize) -> Result<(), ObservationError>,
    ) -> Result<Self, ObservationError> {
        Self::open_granted_at(path.as_ref(), options, grant, None, OpeningProfile::Full)
    }

    /// Open the processing set only if its acquired directory matches the
    /// caller's existing handle. A replacement detected during opening is
    /// refused before handing a catalogue and visibility reader to the caller.
    /// # Errors
    /// The directory identity changed, or [`Self::open_granted`] failed.
    pub fn open_granted_matching(
        path: impl AsRef<Path>,
        expected: &std::fs::File,
        options: &OpenOptions,
        grant: &mut dyn FnMut(usize) -> Result<(), ObservationError>,
    ) -> Result<Self, ObservationError> {
        Self::open_granted_at(
            path.as_ref(),
            options,
            grant,
            Some(expected),
            OpeningProfile::Full,
        )
    }

    #[cfg(unix)]
    pub(super) fn open_catalogue(
        path: &Path,
        expected: &std::fs::File,
        grant: &mut dyn FnMut(usize) -> Result<(), ObservationError>,
    ) -> Result<Self, ObservationError> {
        Self::open_granted_at(
            path,
            &OpenOptions::default(),
            grant,
            Some(expected),
            OpeningProfile::Catalogue,
        )
    }

    /// Open the base-group catalogue for the observation summary. Read no
    /// alternate group's field or source records into that catalogue.
    #[cfg(unix)]
    pub(in crate::observation_io) fn open_summary_base(
        path: &Path,
        expected: &std::fs::File,
        grant: &mut dyn FnMut(usize) -> Result<(), ObservationError>,
    ) -> Result<Self, ObservationError> {
        Self::open_granted_at(
            path,
            &OpenOptions::default(),
            grant,
            Some(expected),
            OpeningProfile::Summary,
        )
    }

    fn open_granted_at(
        path: &Path,
        options: &OpenOptions,
        grant: &mut dyn FnMut(usize) -> Result<(), ObservationError>,
        expected: Option<&std::fs::File>,
        profile: OpeningProfile,
    ) -> Result<Self, ObservationError> {
        #[cfg(unix)]
        let directory = Arc::new(super::bound_root::open_directory(path).map_err(storage)?);
        #[cfg(unix)]
        let generation = expected
            .map(|expected| required_generation(expected, &directory))
            .transpose()?;
        #[cfg(not(unix))]
        if expected.is_some() {
            return Err(ObservationError::Unsupported {
                what: "a bound MSv4 directory identity",
            });
        }
        #[cfg(unix)]
        let store = Arc::new(
            if matches!(profile, OpeningProfile::Catalogue) || options.omit_owned_flag_versions {
                ReadStore::open_held(directory.clone())?
            } else {
                ReadStore::open_path(path)?
            },
        );
        #[cfg(not(unix))]
        let store = Arc::new(ReadStore::open_path(path)?);
        let metadata = held::metadata_summary(&store)?;
        grant(metadata.root)?;
        let names = processing_set_names(&store)?;
        grant(metadata.max_doc)?;
        let only_group = profile.only_group();
        let omit_versions = options.omit_owned_flag_versions;
        let projections: Vec<Projection> = names
            .iter()
            .map(|name| project(&store, &format!("/{name}"), only_group, omit_versions))
            .collect();
        let decoded = names.iter().try_fold(0_usize, |total, name| {
            Ok::<_, ObservationError>(total.saturating_add(held::dataset_bytes(
                &store,
                &format!("/{name}"),
                only_group,
                omit_versions,
            )?))
        })?;
        grant(
            metadata
                .max_doc
                .saturating_add(opening_bytes(&projections).max(decoded)),
        )?;
        let mut observation = Self {
            root: path.to_path_buf(),
            #[cfg(unix)]
            directory,
            store: store.clone(),
            catalogue: Arc::new(Catalogue::default()),
            datasets: Vec::new(),
            options: super::codec_options(),
            open: options.clone(),
        };
        let (antennas, per_dataset, receptors) = dataset_antennas(&store, &names)?;
        observation.catalogue_mut().antennas = antennas;
        for ((name, antennas), receptors) in names.iter().zip(&per_dataset).zip(receptors) {
            observation.add_dataset(&store, &format!("/{name}"), antennas, receptors, profile)?;
        }
        let last_times: Vec<(Vec<FieldId>, f64)> = observation
            .datasets
            .iter()
            .zip(&observation.catalogue.partitions)
            .filter_map(|(dataset, entry)| {
                let origin = entry.time_origin.day() + entry.time_origin.frac();
                let last = dataset.times.iter().copied().reduce(f64::max)?;
                Some((
                    entry.fields.clone(),
                    origin + last / ephemeris::SECONDS_PER_DAY,
                ))
            })
            .collect();
        ephemeris::reach_last_tdb(&mut observation.catalogue_mut().fields, &last_times)?;
        #[cfg(unix)]
        if let Some(generation) = generation {
            let current = std::fs::metadata(path).map_err(storage)?;
            if generation != directory_generation(&current) {
                return Err(changed_directory());
            }
        }
        Ok(observation)
    }
}

#[cfg(unix)]
pub(super) fn directory_generation(metadata: &std::fs::Metadata) -> (u64, u64, i64, i64) {
    use std::os::unix::fs::MetadataExt;
    (
        metadata.dev(),
        metadata.ino(),
        metadata.ctime(),
        metadata.ctime_nsec(),
    )
}

#[cfg(unix)]
fn required_generation(
    expected: &std::fs::File,
    opened: &std::fs::File,
) -> Result<(u64, u64, i64, i64), ObservationError> {
    let expected = directory_generation(&expected.metadata().map_err(storage)?);
    let current = directory_generation(&opened.metadata().map_err(storage)?);
    if (expected.0, expected.1) != (current.0, current.1) {
        return Err(changed_directory());
    }
    Ok(current)
}

#[cfg(unix)]
fn changed_directory() -> ObservationError {
    invalid("the MSv4 directory changed after simulation imaging planned its output")
}

pub(super) fn open_processing_set(
    path: &Path,
) -> Result<(Arc<ReadStore>, Vec<String>), ObservationError> {
    let store = Arc::new(ReadStore::open_path(path)?);
    let names = processing_set_names(&store)?;
    Ok((store, names))
}

fn processing_set_names(store: &Arc<ReadStore>) -> Result<Vec<String>, ObservationError> {
    let root = open_group_v3(store, "/")?;
    if text(root.attributes(), "type", "the processing set")? != "processing_set" {
        return Err(invalid("the root group is not a processing_set"));
    }
    processing_set_datasets(store)
}

pub(super) fn processing_set_datasets(
    store: &Arc<ReadStore>,
) -> Result<Vec<String>, ObservationError> {
    let mut names = Vec::new();
    store.visit_directories("", |name| {
        if has_node(store, &format!("/{name}"))? {
            names.push(name.to_owned());
        }
        Ok(())
    })?;
    names.sort();
    if names.is_empty() {
        return Err(invalid("the processing set has no visibility datasets"));
    }
    Ok(names)
}

/// What decoding holds besides the arrays it decodes, at most: Zstd
/// decompression state and small per-dataset scratch. Metadata documents
/// are bounded separately by `held::metadata_summary` and `handle_bytes`.
pub(super) const WORKSPACE_BYTES: usize = 256 << 10;

/// What a dataset holds beyond its per-time, per-baseline, per-channel and
/// retained array handles, at most: its catalogue entries and names.
/// [`dataset_bytes`] counts them once open.
const DATASET_BYTES: usize = 32 << 10;

/// What an array handle holds beside its metadata document's serialized
/// bytes: its codec chain and chunk grid.
const HANDLE_BYTES: usize = 4 << 10;

/// The heap a handle's parsed metadata takes per byte of its document.
const METADATA_FACTOR: usize = 4;

/// A dataset's opening, projected: what it holds once open, and what
/// decoding it holds beyond that while it opens.
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct Projection {
    pub(super) held: usize,
    pub(super) transient: usize,
}

/// The opening of the processing set whose datasets `projections` are: what
/// it holds once open and, at its peak, while the largest dataset decodes.
pub(super) fn opening_bytes(projections: &[Projection]) -> usize {
    projections
        .iter()
        .fold(0_usize, |total, each| total.saturating_add(each.held))
        .saturating_add(
            projections
                .iter()
                .map(|each| each.transient)
                .max()
                .unwrap_or(0),
        )
        .saturating_add(WORKSPACE_BYTES)
}

/// Dataset `path`'s opening, projected from its metadata. A dataset whose
/// metadata does not state a shape projects nothing for it: opening refuses
/// it, with the reason, before decoding it.
fn project(
    store: &Arc<ReadStore>,
    path: &str,
    only_group: Option<&str>,
    omit_versions: bool,
) -> Projection {
    let length = |name: &str| shape(store, &format!("{path}/{name}"), 0);
    let times = length("time");
    let baselines = length("baseline_id");
    let channels = length("frequency");
    let names = string_bytes(
        open_array(store, &format!("{path}/field_name"))
            .ok()
            .as_ref(),
        times,
    );
    let (scans, scan_names) = {
        let array = optional_array(store, &format!("{path}/scan_name"))
            .ok()
            .flatten();
        (array.is_some(), string_bytes(array.as_ref(), times))
    };
    let records = open_group_v3(store, path)
        .ok()
        .and_then(|group| selected_data_groups(group.attributes(), only_group, omit_versions).ok())
        .unwrap_or_default();
    let mut retained_handles = doc_handle_bytes(store, &format!("{path}/TIME_CENTROID"))
        .saturating_add(doc_handle_bytes(
            store,
            &format!("{path}/EFFECTIVE_INTEGRATION_TIME"),
        ));
    for record in &records {
        for var in [
            &record.correlated_data,
            &record.flag,
            &record.weight,
            &record.uvw,
        ] {
            retained_handles =
                retained_handles.saturating_add(doc_handle_bytes(store, &format!("{path}/{var}")));
        }
    }
    let mut field_datasets: Vec<&str> = records
        .iter()
        .map(|record| record.field_and_source.as_str())
        .collect();
    field_datasets.sort_unstable();
    field_datasets.dedup();
    let (mut ephemeris_held, mut ephemeris_transient) = (0_usize, 0_usize);
    for name in field_datasets {
        let dataset = format!("{path}/{name}");
        let moving = open_group_v3(store, &dataset).is_ok_and(|group| {
            text(group.attributes(), "type", &dataset).is_ok_and(|kind| kind == EPHEMERIS_DATASET)
        });
        let names = open_array(store, &format!("{dataset}/field_name")).ok();
        let fields = names.as_ref().and_then(first_extent).unwrap_or(0);
        ephemeris_transient = ephemeris_transient
            .saturating_add(string_bytes(names.as_ref(), fields).saturating_mul(2));
        if moving {
            let samples = shape(store, &format!("{dataset}/time_ephemeris"), times);
            // Times, directions (and their pairs), distances and radial
            // velocities; and each time's phase centre while it is read.
            // Two more retained angles and a flat decoding buffer only for disk samples.
            let disk = usize::from(
                open_array(store, &format!("{dataset}/SUB_OBSERVER_DIRECTION")).is_ok(),
            );
            ephemeris_held = ephemeris_held.saturating_add(
                samples
                    .saturating_mul(5 + 2 * disk)
                    .saturating_mul(size_of::<f64>()),
            );
            ephemeris_transient = ephemeris_transient
                .saturating_add(
                    samples
                        .saturating_mul(7 + 4 * disk)
                        .saturating_mul(size_of::<f64>()),
                )
                .saturating_add(times.saturating_mul(2 * size_of::<f64>()));
        }
    }
    let per_time = size_of::<f64>()
        .saturating_add(usize::from(scans).saturating_mul(size_of::<ScanId>()))
        .saturating_add(records.len().max(1).saturating_mul(size_of::<FieldId>()));
    Projection {
        held: times
            .saturating_mul(per_time)
            .saturating_add(baselines.saturating_mul(size_of::<OrderedBaseline>()))
            // The partition's frequencies and widths, and its window's.
            .saturating_add(channels.saturating_mul(4 * size_of::<f64>()))
            .saturating_add(ephemeris_held)
            .saturating_add(retained_handles)
            .saturating_add(DATASET_BYTES),
        // The time coordinate as decoded beside its copy, and the names.
        transient: times
            .saturating_mul(size_of::<f64>())
            .saturating_add(names)
            .saturating_add(scan_names)
            .saturating_add(ephemeris_transient),
    }
}

fn doc_handle_bytes(store: &ReadStore, path: &str) -> usize {
    use zarrs::storage::ReadableStorageTraits as _;
    let Ok(key) = super::read_store::metadata_key(path) else {
        return 0;
    };
    let Ok(Some(size)) = store.size_key(&key) else {
        return 0;
    };
    handle_bytes_from_document(usize::try_from(size).unwrap_or(usize::MAX))
}

/// The length of the one-dimensional array at `path`, or `missing` when it
/// has none.
fn shape(store: &Arc<ReadStore>, path: &str, missing: usize) -> usize {
    open_array(store, path)
        .ok()
        .as_ref()
        .and_then(first_extent)
        .unwrap_or(missing)
}

fn first_extent(array: &Array<ReadStore>) -> Option<usize> {
    Some(usize::try_from(*array.shape().first()?).unwrap_or(usize::MAX))
}

/// What decoding `elements` names of a `fixed_length_utf32` array
/// holds at its peak: the stored code units, each name's `Vec<char>`
/// and its `String`.
fn string_bytes(array: Option<&Array<ReadStore>>, elements: usize) -> usize {
    let Some(fixed) = array.and_then(|array| array.data_type().fixed_size()) else {
        return 0;
    };
    let per_element = fixed
        .saturating_mul(3)
        .saturating_add(size_of::<Vec<char>>())
        .saturating_add(size_of::<String>());
    elements.saturating_mul(per_element)
}

struct ByteCounter(usize);

impl io::Write for ByteCounter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0 = self.0.saturating_add(buf.len());
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// What array handle `array` holds: the handle, its metadata as parsed, at
/// [`METADATA_FACTOR`] times its document's serialized bytes, and its codec
/// chain.
pub(super) fn handle_bytes<S>(array: &Array<S>) -> usize {
    let mut counter = ByteCounter(0);
    let encoded = serde_json::to_writer(&mut counter, array.metadata()).map_or(0, |()| counter.0);
    handle_bytes_from_document(encoded)
}

pub(super) fn handle_bytes_from_document(encoded: usize) -> usize {
    (size_of::<Array<ReadStore>>() + HANDLE_BYTES)
        .saturating_add(METADATA_FACTOR.saturating_mul(encoded))
}

/// What `dataset` holds beyond its catalogue entries, by capacity.
pub(super) fn dataset_bytes(dataset: &Dataset) -> usize {
    dataset
        .path
        .capacity()
        .saturating_add(dataset.times.capacity().saturating_mul(size_of::<f64>()))
        .saturating_add(dataset.scans.as_ref().map_or(0, |scans| {
            scans.capacity().saturating_mul(size_of::<ScanId>())
        }))
        .saturating_add(
            [&dataset.centroid, &dataset.exposure]
                .into_iter()
                .flatten()
                .map(handle_bytes)
                .fold(0_usize, usize::saturating_add),
        )
        .saturating_add(
            dataset
                .groups
                .capacity()
                .saturating_mul(size_of::<GroupArrays>()),
        )
        .saturating_add(
            dataset
                .groups
                .iter()
                .map(group_bytes)
                .fold(0_usize, usize::saturating_add),
        )
        .saturating_add(
            dataset
                .antennas
                .capacity()
                .saturating_mul(size_of::<(String, casa_observation::AntennaId)>()),
        )
        .saturating_add(
            dataset
                .antennas
                .iter()
                .map(|(name, _)| name.capacity())
                .fold(0_usize, usize::saturating_add),
        )
}

/// What data group `group` holds: its record's names, each time's field
/// and its four arrays' handles.
fn group_bytes(group: &GroupArrays) -> usize {
    let record = &group.record;
    [
        &record.name,
        &record.correlated_data,
        &record.flag,
        &record.weight,
        &record.uvw,
        &record.field_and_source,
    ]
    .into_iter()
    .map(String::capacity)
    .fold(0_usize, usize::saturating_add)
    .saturating_add(group.fields.capacity().saturating_mul(size_of::<FieldId>()))
    .saturating_add(
        [&group.values, &group.flags, &group.weights, &group.uvw]
            .into_iter()
            .map(handle_bytes)
            .fold(0_usize, usize::saturating_add),
    )
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;

    const TRIAL: &[u8] = include_bytes!("../../../tests/fixtures/ms_trial/ms_trial.ps.zarr.tgz");

    #[test]
    fn opening_bytes_saturates_without_overflow() {
        let huge = [
            Projection {
                held: usize::MAX - 10,
                transient: usize::MAX - 5,
            },
            Projection {
                held: 100,
                transient: 200,
            },
        ];
        assert_eq!(opening_bytes(&huge), usize::MAX);
    }

    #[test]
    fn open_granted_refuses_oversized_child_metadata_before_parsing_it() {
        let scratch = tempfile::tempdir().expect("scratch");
        tar::Archive::new(flate2::read::GzDecoder::new(TRIAL))
            .unpack(scratch.path())
            .expect("unpack");
        let ps = scratch.path().join("ms_trial.ps.zarr");
        let ds_meta = ps.join("ms_trial_0/zarr.json");
        // Write malformed huge JSON (> 64 KiB) in child dataset zarr.json.
        // If open_granted parsed it before granting metadata.max_doc, it would
        // return Storage/InvalidStore instead of OverBudget.
        fs::write(&ds_meta, vec![b'{'; 128 << 10]).expect("corrupt huge child");

        let root_size = fs::metadata(ps.join("zarr.json")).unwrap().len() as usize;
        let budget = root_size * 32 + 4096;
        let mut grants = Vec::new();
        let result = Msv4Observation::open_granted(&ps, &OpenOptions::default(), &mut |bytes| {
            grants.push(bytes);
            if bytes > budget {
                Err(ObservationError::OverBudget {
                    what: "test",
                    required: bytes,
                    budget,
                })
            } else {
                Ok(())
            }
        });
        let error = result.err();
        assert!(
            matches!(error, Some(ObservationError::OverBudget { required, .. }) if required >= (128 << 10) * 16),
            "expected OverBudget before parsing child zarr.json, got {error:?} (grants: {grants:?})"
        );
    }

    #[test]
    fn zarr_v2_root_without_v3_zarr_json_is_refused() {
        let scratch = tempfile::tempdir().expect("scratch");
        let ps = scratch.path().join("v2.ps.zarr");
        fs::create_dir(&ps).unwrap();
        fs::write(ps.join(".zgroup"), br#"{"zarr_format": 2}"#).unwrap();
        fs::write(ps.join(".zattrs"), br#"{"type": "processing_set"}"#).unwrap();
        assert!(Msv4Observation::open(&ps).is_err());
    }
}
