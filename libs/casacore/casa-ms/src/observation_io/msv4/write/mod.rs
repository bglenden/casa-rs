// SPDX-License-Identifier: LGPL-3.0-or-later
//! A narrow MSv4 writer: known-shape `VisibilityXds` datasets in a new
//! local processing set ([`Msv4ProcessingSetWriter`]), each filled from
//! batches ([`Msv4Writer`]) and the set published whole.
//!
//! What the dataset *is* comes from the common vocabulary: the source's
//! [`Catalogue`] (antennas, fields, scans, the partition and its data
//! group) and a [`TimeBaselineGrid`] (baselines, times, the field and scan
//! of each time, the interval). How it is stored comes from
//! [`Msv4StorageOptions`]: dataset name, provenance, chunks and codec.
//!
//! The trial profile writes what the reader admits (module docs): the main
//! dataset's coordinates and its data groups: the first declared holds
//! `VISIBILITY`, `FLAG`, `WEIGHT` and `UVW`, and each further one
//! (`corrected`, `model`) its own `VISIBILITY_<GROUP>` beside the first's
//! flags, weights and UVW, as XRADIO lays out a converted MSv2. Then
//! `TIME_CENTROID` and `EFFECTIVE_INTEGRATION_TIME`, an `antenna_xds` of the
//! antennas the dataset's baselines name (as XRADIO's converter writes it),
//! and a `field_and_source_<group>_xds` of the first group, which every
//! group names: the fields' phase centres, or, when they follow an
//! ephemeris, the ephemeris's samples and each time's phase centre
//! (`field_and_source_ephemeris`, `write/fields.rs`). Optional pointing
//! (`Msv4Writer::write_pointing`) and staged antenna calibration
//! (`Msv4Observation::stage_antenna_calibration`, writing `gain_curve_xds`
//! and `system_calibration_xds`) are supported; it writes no weather or
//! phase-calibration datasets and no `EFFECTIVE_CHANNEL_WIDTH`. Every time
//! must be written exactly once, from batches whose coordinates and context
//! match the declaration ([`Msv4Writer::write_batch`]); the payload
//! variables' fill values are the padding convention (flag true, values and
//! weights NaN, as XRADIO pads them), so a cell never delivered reads back
//! as padding; the processing set is built in a staging directory of its
//! own and published only by [`Msv4ProcessingSetWriter::finish`].

#[cfg(unix)]
mod antenna_calibration;
#[cfg(unix)]
pub use antenna_calibration::{AntennaGainCurve, SystemTemperatures};
mod chunks;
mod fields;
mod payload;
mod pointing;
mod set;

pub use fields::{check_fields, kept_samples};
pub use payload::Msv4WriteScratch;
pub use set::Msv4ProcessingSetWriter;

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use casa_core::measures::frequency::MFrequency;
use casa_core::measures::position::PositionRef;
use casa_core::measures::{EpochRef, EpochView, MEpoch, MjdHighPrec};
use casa_core::quanta::{MvTime, Quantity, Unit};
use casa_observation::{
    AntennaEntry, AntennaId, Catalogue, Correlation, DataGroupEntry, ObservationError,
    PartitionEntry, PartitionId, Receptors, TimeBaselineGrid, VisibilityUnits,
};
use ndarray::ArrayView1;
use serde_json::{Value, json};
use zarrs::array::{
    Array, ArrayMetadata, ArrayMetadataOptions, ArraySubset, CodecOptions, Element,
};
use zarrs::filesystem::FilesystemStore;
use zarrs::group::{Group, GroupMetadata};
use zarrs::metadata::v3::{ArrayMetadataV3, GroupMetadataV3};

use super::metadata::{SCHEMA_VERSION, UNIX_EPOCH_MJD, WindowMetadata, storage};

/// The bytes-to-bytes codec of the payload variables. Coordinates always
/// use Zstandard, as XRADIO's converter does.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Msv4Codec {
    /// No compression.
    None,
    /// Blosc with LZ4, level 5, no shuffle: XRADIO's default.
    BloscLz4,
    /// Zstandard, level 0.
    Zstd,
}

/// How a new dataset is stored: everything about the Zarr realization and
/// its provenance, nothing about the observation.
#[derive(Clone, Debug)]
pub struct Msv4StorageOptions {
    /// The dataset's name in the processing set.
    pub dataset_name: String,
    /// Software recorded as the creator.
    pub creator: String,
    /// Creation time, ISO 8601.
    pub creation_date: String,
    /// Chunk shape of the payload variables, `[time, baseline, frequency,
    /// polarization]`.
    pub chunks: [u64; 4],
    /// Bytes codec of the payload variables.
    pub codec: Msv4Codec,
}

/// What a writer did, for the evidence.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Msv4WriteCounters {
    /// Region writes issued, over every variable.
    pub region_writes: usize,
    /// Payload elements encoded.
    pub elements: usize,
    /// Elements copied to reorder or broadcast a batch into the stored
    /// layout before encoding.
    pub packed_elements: usize,
    /// Elements held (copied) until their chunk was complete, because
    /// their batch covered that chunk only partly; none when every batch
    /// covers whole chunks of [`Msv4Writer::chunk_times`] times.
    pub held_elements: usize,
    /// Writes that covered a chunk only partly along time, counted for
    /// every variable written: zarrs decodes, merges and re-encodes such a
    /// chunk when its other times are written. Held times make this zero
    /// for batches in time order; batches out of order, or a dataset
    /// finished with times still held toward a chunk, count here.
    pub partial_chunks: usize,
}

/// What every batch written must agree with: the declaration, resolved
/// once at creation.
struct Destination {
    partition: PartitionId,
    /// The declared data groups; the first carries every role.
    groups: Vec<DataGroupEntry>,
    entry: PartitionEntry,
    grid: TimeBaselineGrid,
    /// The grid's times in Unix seconds, by bit pattern.
    times: HashMap<u64, usize>,
}

/// The dataset's payload variables.
struct Payload {
    /// Each declared group's visibilities, in declaration order.
    values: Vec<Array<FilesystemStore>>,
    flags: Array<FilesystemStore>,
    weights: Array<FilesystemStore>,
    uvw: Array<FilesystemStore>,
    centroid: Array<FilesystemStore>,
    exposure: Array<FilesystemStore>,
}

/// One dataset of a processing set being created
/// ([`Msv4ProcessingSetWriter::dataset`]).
pub struct Msv4Writer {
    /// The dataset's name in the processing set.
    dataset: String,
    store: Arc<FilesystemStore>,
    registry: Arc<set::Registry>,
    payload: Option<Payload>,
    target: Destination,
    shape: [usize; 4],
    written: Vec<bool>,
    chunk_times: usize,
    options: CodecOptions,
    scratch: Msv4WriteScratch,
    /// Times held toward a chunk a batch covered only partly.
    held: chunks::Held,
    counters: Msv4WriteCounters,
    /// Set once a payload storage write fails so the writer cannot continue or publish.
    failed: bool,
}

/// The codec chain. The bytes codec always carries its endianness: zarrs
/// writes a configuration-less codec as a bare name, which zarr-python
/// 3.4.1 refuses to parse.
fn codecs(codec: Msv4Codec, type_size: usize) -> Value {
    let bytes = json!({"name": "bytes", "configuration": {"endian": "little"}});
    match codec {
        Msv4Codec::None => json!([bytes]),
        Msv4Codec::BloscLz4 => json!([bytes, {"name": "blosc", "configuration": {
            "typesize": type_size, "cname": "lz4", "clevel": 5, "shuffle": "noshuffle", "blocksize": 0
        }}]),
        Msv4Codec::Zstd => {
            json!([bytes, {"name": "zstd", "configuration": {"level": 0, "checksum": false}}])
        }
    }
}

/// A Zarr v3 array description.
struct ArraySpec<'a> {
    shape: &'a [u64],
    chunks: &'a [u64],
    data_type: Value,
    codecs: Value,
    fill: Value,
    dimensions: &'a [&'a str],
    attributes: Value,
}

fn create_array(
    store: &Arc<FilesystemStore>,
    path: &str,
    spec: ArraySpec<'_>,
) -> Result<Array<FilesystemStore>, ObservationError> {
    let metadata: ArrayMetadataV3 = serde_json::from_value(json!({
        "zarr_format": 3,
        "node_type": "array",
        "shape": spec.shape,
        "data_type": spec.data_type,
        "chunk_grid": {"name": "regular", "configuration": {"chunk_shape": spec.chunks}},
        "chunk_key_encoding": {"name": "default", "configuration": {"separator": "/"}},
        "fill_value": spec.fill,
        "codecs": spec.codecs,
        "attributes": spec.attributes,
        "dimension_names": spec.dimensions,
    }))
    .map_err(storage)?;
    let array = Array::new_with_metadata(store.clone(), path, ArrayMetadata::V3(metadata))
        .map_err(storage)?;
    array
        .store_metadata_opt(&metadata_options())
        .map_err(storage)?;
    Ok(array)
}

/// Metadata as written, without the `_zarrs` provenance attribute zarrs adds
/// by default.
fn metadata_options() -> ArrayMetadataOptions {
    ArrayMetadataOptions::default().with_include_zarrs_metadata(false)
}

fn create_group(
    store: &Arc<FilesystemStore>,
    path: &str,
    attributes: Value,
) -> Result<(), ObservationError> {
    let metadata: GroupMetadataV3 = serde_json::from_value(json!({
        "zarr_format": 3,
        "node_type": "group",
        "attributes": attributes,
    }))
    .map_err(storage)?;
    Group::new_with_metadata(store.clone(), path, GroupMetadata::V3(metadata))
        .map_err(storage)?
        .store_metadata()
        .map_err(storage)
}

/// A one-dimensional coordinate written in one chunk.
fn coordinate<T: Element>(
    store: &Arc<FilesystemStore>,
    path: &str,
    data_type: Value,
    fill: Value,
    dimension: &str,
    values: &[T],
    attributes: Value,
) -> Result<(), ObservationError> {
    let shape = [values.len() as u64];
    let array = create_array(
        store,
        path,
        ArraySpec {
            shape: &shape,
            chunks: &[shape[0].max(1)],
            data_type,
            codecs: codecs(Msv4Codec::Zstd, 8),
            fill,
            dimensions: &[dimension],
            attributes,
        },
    )?;
    array
        .store_array_subset_opt(
            &ArraySubset::new_with_shape(shape.to_vec()),
            values,
            &super::codec_options(),
        )
        .map_err(storage)
}

/// A small `float64` variable written whole, in one chunk.
pub(super) fn f64_array(
    store: &Arc<FilesystemStore>,
    path: &str,
    shape: &[u64],
    dimensions: &[&str],
    values: &[f64],
    attributes: Value,
) -> Result<(), ObservationError> {
    let chunks: Vec<u64> = shape.iter().map(|&n| n.max(1)).collect();
    let array = create_array(
        store,
        path,
        ArraySpec {
            shape,
            chunks: &chunks,
            data_type: json!("float64"),
            codecs: codecs(Msv4Codec::Zstd, 8),
            fill: json!("NaN"),
            dimensions,
            attributes,
        },
    )?;
    array
        .store_array_subset_opt(
            &ArraySubset::new_with_shape(shape.to_vec()),
            values,
            &super::codec_options(),
        )
        .map_err(storage)
}

/// A string coordinate of any shape, as `fixed_length_utf32` sized to its
/// longest element, as numpy's `<U` arrays are stored.
fn strings(
    store: &Arc<FilesystemStore>,
    path: &str,
    shape: &[u64],
    dimensions: &[&str],
    values: &[String],
) -> Result<Array<FilesystemStore>, ObservationError> {
    strings_with_attributes(store, path, shape, dimensions, values, json!({}))
}

/// [`strings`] with explicit Zarr v3 array attributes written in one metadata pass.
fn strings_with_attributes(
    store: &Arc<FilesystemStore>,
    path: &str,
    shape: &[u64],
    dimensions: &[&str],
    values: &[String],
    attributes: Value,
) -> Result<Array<FilesystemStore>, ObservationError> {
    let length = values
        .iter()
        .map(|value| value.chars().count())
        .max()
        .unwrap_or(0)
        .max(1);
    let length_bytes = u64::try_from(length)
        .ok()
        .and_then(|n| n.checked_mul(4))
        .ok_or_else(|| request_error("string coordinate length overflows fixed_length_utf32"))?;
    let chars: Vec<Vec<char>> = values
        .iter()
        .map(|value| {
            let mut chars = Vec::with_capacity(length);
            chars.extend(value.chars());
            chars.resize(length, '\0');
            chars
        })
        .collect();
    let chunks: Vec<u64> = shape.iter().map(|&n| n.max(1)).collect();
    let array = create_array(
        store,
        path,
        ArraySpec {
            shape,
            chunks: &chunks,
            data_type: json!({"name": "fixed_length_utf32", "configuration": {"length_bytes": length_bytes}}),
            codecs: codecs(Msv4Codec::Zstd, 4),
            fill: json!(""),
            dimensions,
            attributes,
        },
    )?;
    array
        .store_array_subset_opt(
            &ArraySubset::new_with_shape(shape.to_vec()),
            &chars,
            &super::codec_options(),
        )
        .map_err(storage)?;
    Ok(array)
}

/// Canonicalize `-0.0` to `+0.0` so signed zero agrees with numeric equality.
pub(super) fn canonical_time(seconds: f64) -> f64 {
    if seconds == 0.0 { 0.0 } else { seconds }
}

/// Bit representation of a canonical timestamp (`-0.0` folded to `+0.0`).
pub(super) fn canonical_time_bits(seconds: f64) -> u64 {
    canonical_time(seconds).to_bits()
}

/// Reject empty, dot, or path-separator segments before constructing Zarr node paths.
fn validate_node_segment(name: &str, kind: &str) -> Result<(), ObservationError> {
    if name.is_empty() || name == "." || name == ".." || name.contains(['/', '\\', '\0']) {
        return Err(request_error(format!(
            "{kind} {name:?} is not a valid MSv4 Zarr node name"
        )));
    }
    Ok(())
}

fn quantity(value: f64, units: &str) -> Value {
    json!({"data": value, "dims": [], "attrs": {"units": units, "type": "quantity"}})
}

/// `quantity` in `unit`.
fn value_in(quantity: &Quantity, unit: &str) -> Result<f64, ObservationError> {
    quantity
        .get_value_in(&Unit::new(unit).expect("unit parses"))
        .map_err(|_| ObservationError::InvalidRequest {
            reason: format!("{quantity:?} is not convertible to {unit}"),
        })
}

/// XRADIO records release dates as UTC calendar strings. Round the time
/// separately so that a subsecond carry also advances the calendar date.
fn release_date(epoch: &MEpoch) -> Result<String, ObservationError> {
    if epoch.refer() != EpochRef::UTC {
        return Err(ObservationError::Unsupported {
            what: "writing an MSv4 release date in a scale other than UTC",
        });
    }
    const NS_PER_DAY: f64 = 86_400e9;
    let value = epoch.value();
    if !value.day().is_finite() || !value.frac().is_finite() {
        return Err(request_error(
            "MSv4 release date outside the ISO calendar range",
        ));
    }
    // Fold any fractional component carried in `value.day()` before rounding.
    let whole_day = value.day().floor();
    let normalized = MjdHighPrec::new(whole_day, value.frac() + (value.day() - whole_day));
    let rounded = MjdHighPrec::new(
        normalized.day(),
        (normalized.frac() * NS_PER_DAY).round() / NS_PER_DAY,
    );
    // MJD bounds of ISO years 0000 through 9999, checked on the exact whole day
    // so late 9999-12-31 timestamps do not round up to 2_973_484.0 in `as_mjd()`.
    if !rounded.day().is_finite()
        || !rounded.frac().is_finite()
        || !(-678_941.0..2_973_484.0).contains(&rounded.day())
    {
        return Err(request_error(
            "MSv4 release date outside the ISO calendar range",
        ));
    }
    let date = MvTime::from_mjd_days(rounded.day());
    let time = MvTime::from_mjd_days(rounded.frac());
    Ok(format!(
        "{:04}-{:02}-{:02}T{}",
        date.year(),
        date.month(),
        date.month_day(),
        time.format_time(9)
    ))
}

const PAYLOAD_COORDINATES: &str =
    "baseline_antenna1_name baseline_antenna2_name field_name scan_name";

/// `grid`'s times as the Unix seconds a dataset states them in.
pub fn unix_times(grid: &TimeBaselineGrid) -> Vec<f64> {
    let view = EpochView::new(
        grid.time_scale,
        grid.time_origin,
        ArrayView1::from(&grid.times_s[..]),
    );
    let unix = MjdHighPrec::new(UNIX_EPOCH_MJD, 0.0);
    (0..grid.times_s.len())
        .map(|t| view.seconds_since(t, unix))
        .collect()
}

fn request_error(reason: impl Into<String>) -> ObservationError {
    ObservationError::InvalidRequest {
        reason: reason.into(),
    }
}

/// The visibility variable of declared group `index` named `name`: the
/// first group's is `VISIBILITY`, any other's `VISIBILITY_<NAME>`
/// (XRADIO's `VISIBILITY_CORRECTED`, `VISIBILITY_MODEL`).
fn visibility_variable(index: usize, name: &str) -> String {
    if index == 0 {
        "VISIBILITY".to_string()
    } else {
        format!("VISIBILITY_{}", name.to_uppercase())
    }
}

/// Resolve and check the declaration: the partition, its data groups
/// (which must share the first's flags, weights and UVW), the grid's
/// identities against the catalogue, and the grid's times in Unix seconds.
fn destination(
    catalogue: &Catalogue,
    partition: PartitionId,
    data_groups: &[&str],
    grid: &TimeBaselineGrid,
) -> Result<(Destination, Vec<f64>), ObservationError> {
    for name in data_groups {
        validate_node_segment(name, "data group")?;
    }
    let mut groups = data_groups
        .iter()
        .map(|name| {
            catalogue
                .data_group(partition, name)
                .cloned()
                .ok_or_else(|| request_error(format!("no data group {name} in {partition:?}")))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let Some(first) = groups.first() else {
        return Err(request_error("a dataset declares at least one data group"));
    };
    if groups.iter().any(|group| {
        group.flags != first.flags
            || group.weights != first.weights
            || group.uvw != first.uvw
            || group.uvw_frame != first.uvw_frame
    }) {
        return Err(ObservationError::Unsupported {
            what: "data groups that do not share the first group's flags, weights and UVW",
        });
    }
    if crate::observation_io::distinct(data_groups).len() != data_groups.len() {
        return Err(request_error("a data group is declared twice"));
    }
    // Distinct group names can acquire the same uppercase suffix. Resolve
    // the destination variables once for both the group records and arrays.
    let mut variables = HashMap::new();
    for (index, group) in groups.iter_mut().enumerate() {
        group.visibilities = visibility_variable(index, &group.name);
        if let Some(other) = variables.insert(&group.visibilities, &group.name) {
            return Err(request_error(format!(
                "data groups {other} and {} would both write {}",
                group.name, group.visibilities
            )));
        }
    }
    let entry = catalogue.partition(partition).clone();
    validate_partition_and_grid(catalogue, &entry, grid)?;
    let unix_times = unix_times(grid);
    if unix_times.iter().any(|time| !time.is_finite())
        || !unix_times.windows(2).all(|pair| pair[0] < pair[1])
    {
        return Err(request_error(
            "the grid's Unix times must be finite and strictly ascending",
        ));
    }
    Ok((
        Destination {
            partition,
            groups,
            entry,
            times: unix_times
                .iter()
                .enumerate()
                .map(|(index, time)| (canonical_time_bits(*time), index))
                .collect(),
            grid: grid.clone(),
        },
        unix_times,
    ))
}

/// Validate partition axes, catalogue bounds, finiteness, and unique antenna names.
fn validate_partition_and_grid(
    catalogue: &Catalogue,
    entry: &PartitionEntry,
    grid: &TimeBaselineGrid,
) -> Result<(), ObservationError> {
    let times = grid.times_s.len();
    if grid.field_per_time.len() != times || grid.scan_per_time.len() != times {
        return Err(request_error("the grid has one field and scan per time"));
    }
    if grid.baselines.is_empty() || times == 0 {
        return Err(request_error(
            "the grid has at least one time and one baseline",
        ));
    }
    if grid.times_s.iter().any(|time| !time.is_finite())
        || !grid.times_s.windows(2).all(|pair| pair[0] < pair[1])
    {
        return Err(request_error("the grid's times are strictly ascending"));
    }
    if !grid.interval_s.is_finite() {
        return Err(request_error(
            "the grid's integration interval is not finite",
        ));
    }
    if entry.observation.0 as usize >= catalogue.observations.len()
        || grid
            .field_per_time
            .iter()
            .any(|f| f.0 as usize >= catalogue.fields.len())
        || grid
            .scan_per_time
            .iter()
            .any(|s| s.0 as usize >= catalogue.scans.len())
        || grid.baselines.iter().any(|b| {
            b.antenna1.0 as usize >= catalogue.antennas.len()
                || b.antenna2.0 as usize >= catalogue.antennas.len()
        })
    {
        return Err(request_error(
            "the grid names an identity the catalogue lacks",
        ));
    }
    if crate::observation_io::distinct(&grid.field_per_time) != entry.fields
        || crate::observation_io::distinct(&grid.scan_per_time) != entry.scans
    {
        return Err(request_error(
            "the grid's fields and scans are not the partition's",
        ));
    }
    if entry.frequencies_hz.is_empty() || entry.correlations.is_empty() {
        return Err(request_error(
            "the partition must declare at least one channel and one correlation",
        ));
    }
    if entry.channel_widths_hz.len() != entry.frequencies_hz.len() {
        return Err(request_error(
            "the partition's channel_widths_hz length does not match frequencies_hz",
        ));
    }
    if entry.frequencies_hz.iter().any(|hz| !hz.is_finite())
        || entry.channel_widths_hz.iter().any(|w| !w.is_finite())
    {
        return Err(request_error(
            "the partition's frequencies and channel widths must be finite",
        ));
    }
    if entry
        .channel_widths_hz
        .iter()
        .any(|width| *width != entry.channel_widths_hz[0])
    {
        return Err(ObservationError::Unsupported {
            what: "writing channels of unequal width",
        });
    }
    let used_antennas = dataset_antennas(catalogue, grid);
    let mut seen_antennas: HashSet<&str> = HashSet::with_capacity(used_antennas.len());
    for (_, antenna) in &used_antennas {
        if !seen_antennas.insert(antenna.name.as_str()) {
            return Err(request_error(format!(
                "distinct dataset antennas share the MSv4 antenna_name {:?}",
                antenna.name
            )));
        }
    }
    Ok(())
}

impl Msv4Writer {
    /// Write the dataset's coordinates and sub-datasets into `store` and
    /// create its payload variables ([`Msv4ProcessingSetWriter::dataset`]).
    fn create(
        store: &Arc<FilesystemStore>,
        registry: &Arc<set::Registry>,
        catalogue: &Catalogue,
        partition: PartitionId,
        data_groups: &[&str],
        grid: &TimeBaselineGrid,
        options: &Msv4StorageOptions,
    ) -> Result<Self, ObservationError> {
        validate_node_segment(&options.dataset_name, "dataset name")?;
        if options.chunks.contains(&0) {
            return Err(request_error("MSv4 chunk extents must be non-zero"));
        }
        let chunk_times = usize::try_from(options.chunks[0])
            .map_err(|_| request_error("a chunk of more times than a usize holds"))?;
        let (target, unix_times) = destination(catalogue, partition, data_groups, grid)?;
        let entry = &target.entry;
        let shape = [
            grid.times_s.len(),
            grid.baselines.len(),
            entry.frequencies_hz.len(),
            entry.correlations.len(),
        ];
        let cube = shape[1]
            .checked_mul(shape[2])
            .and_then(|n| n.checked_mul(shape[3]))
            .ok_or_else(|| request_error("dataset per-time cube size overflows usize"))?;
        let per = chunks::PerTime {
            baselines: shape[1],
            cube,
            groups: target.groups.len(),
        };
        if !per.checked_fits(chunk_times.min(shape[0]), shape[0]) {
            return Err(request_error("dataset payload dimensions overflow usize"));
        }
        // XRADIO's schema requires a reference frequency. Use the source's
        // value and frame when finite, or the middle channel when unstated
        // or nonfinite. Admission checks the same value we will write.
        let reference = catalogue
            .windows
            .get(entry.window.0 as usize)
            .and_then(|window| window.reference_frequency.as_ref())
            .filter(|frequency| frequency.hz().is_finite())
            .cloned()
            .unwrap_or_else(|| {
                MFrequency::new(
                    entry.frequencies_hz[entry.frequencies_hz.len() / 2],
                    entry.frequency_frame,
                )
            });
        registry.admit_window(
            &entry.spectral_window,
            WindowMetadata::new(entry, entry.channel_widths_hz[0], Some(&reference)),
        )?;
        let mut writer = Self {
            dataset: options.dataset_name.clone(),
            store: store.clone(),
            registry: registry.clone(),
            payload: None,
            shape,
            written: vec![false; grid.times_s.len()],
            chunk_times,
            target,
            options: super::codec_options(),
            scratch: Msv4WriteScratch::default(),
            held: chunks::Held::default(),
            counters: Msv4WriteCounters::default(),
            failed: false,
        };
        let root = format!("/{}", options.dataset_name);
        let fields_xds = format!("field_and_source_{}_xds", data_groups[0]);
        let observation = catalogue.observation(writer.target.entry.observation);
        writer.write_main_group(store, &root, observation, options, &fields_xds)?;
        writer.write_coordinates(store, &root, catalogue, &unix_times, &reference)?;
        write_antennas(
            store,
            &format!("{root}/antenna_xds"),
            &dataset_antennas(catalogue, grid),
            &writer.target.entry,
            &observation.telescope,
        )?;
        fields::write_fields(
            store,
            &format!("{root}/{fields_xds}"),
            catalogue,
            &writer.target.grid,
            &unix_times,
            writer.target.groups[0].uvw_frame.effective,
        )?;
        writer.payload = Some(writer.create_payload(store, &root, options)?);
        Ok(writer)
    }

    fn write_main_group(
        &self,
        store: &Arc<FilesystemStore>,
        root: &str,
        observation: &casa_observation::ObservationEntry,
        options: &Msv4StorageOptions,
        fields_xds: &str,
    ) -> Result<(), ObservationError> {
        let mut groups = serde_json::Map::new();
        for group in &self.target.groups {
            groups.insert(
                group.name.clone(),
                json!({
                    "correlated_data": group.visibilities,
                    "flag": "FLAG",
                "weight": "WEIGHT",
                "uvw": "UVW",
                "field_and_source": fields_xds,
                "description": "Data group written by the casa-rs MSv4 trial writer",
                "date": options.creation_date,
                }),
            );
        }
        let release = observation
            .release_date
            .as_ref()
            .map(release_date)
            .transpose()?;
        let mut info = json!({
            "observer": observation.observers,
            "release_date": release.as_deref().unwrap_or(&options.creation_date),
            "project_UID": observation.project,
        });
        for (key, uid) in [
            ("execution_block_UID", &observation.execution_block),
            ("session_reference_UID", &observation.session_reference),
            ("scheduling_block_UID", &observation.scheduling_block),
        ] {
            if let Some(uid) = uid {
                info[key] = uid.clone().into();
            }
        }
        create_group(
            store,
            root,
            json!({
                "schema_version": SCHEMA_VERSION,
                "creator": {"software_name": options.creator, "version": env!("CARGO_PKG_VERSION")},
                "creation_date": options.creation_date,
                "type": "visibility",
                "data_groups": groups,
                "observation_info": info,
                "processor_info": {"type": "", "sub_type": ""},
            }),
        )
    }

    fn write_coordinates(
        &self,
        store: &Arc<FilesystemStore>,
        root: &str,
        catalogue: &Catalogue,
        unix_times: &[f64],
        reference: &MFrequency,
    ) -> Result<(), ObservationError> {
        let grid = &self.target.grid;
        let entry = &self.target.entry;
        let mut time = super::metadata::time_attributes(grid.time_scale)?;
        time.insert("integration_time".into(), quantity(grid.interval_s, "s"));
        coordinate(
            store,
            &format!("{root}/time"),
            json!("float64"),
            json!("NaN"),
            "time",
            unix_times,
            Value::Object(time),
        )?;
        let ids: Vec<i64> = (0..grid.baselines.len() as i64).collect();
        coordinate(
            store,
            &format!("{root}/baseline_id"),
            json!("int64"),
            json!(0),
            "baseline_id",
            &ids,
            json!({}),
        )?;
        let baselines = grid.baselines.len() as u64;
        for (which, first) in [("1", true), ("2", false)] {
            let names: Vec<String> = grid
                .baselines
                .iter()
                .map(|baseline| {
                    let antenna = if first {
                        baseline.antenna1
                    } else {
                        baseline.antenna2
                    };
                    catalogue.antennas[antenna.0 as usize].name.clone()
                })
                .collect();
            strings(
                store,
                &format!("{root}/baseline_antenna{which}_name"),
                &[baselines],
                &["baseline_id"],
                &names,
            )?;
        }
        let observer = super::metadata::frequency_observer(entry.frequency_frame);
        let reference_observer = super::metadata::frequency_observer(reference.refer());
        coordinate(
            store,
            &format!("{root}/frequency"),
            json!("float64"),
            json!("NaN"),
            "frequency",
            &entry.frequencies_hz,
            json!({
                "type": "spectral_coord",
                "units": "Hz",
                "observer": observer,
                "spectral_window_name": entry.spectral_window,
                "spectral_window_intents": ["UNSPECIFIED"],
                "reference_frequency": {"data": reference.hz(), "dims": [], "attrs": {"units": "Hz", "observer": reference_observer, "type": "spectral_coord"}},
                "channel_width": quantity(entry.channel_widths_hz[0], "Hz"),
            }),
        )?;
        let labels: Vec<String> = entry
            .correlations
            .iter()
            .map(|c| c.label().to_string())
            .collect();
        strings(
            store,
            &format!("{root}/polarization"),
            &[labels.len() as u64],
            &["polarization"],
            &labels,
        )?;
        strings(
            store,
            &format!("{root}/uvw_label"),
            &[3],
            &["uvw_label"],
            &["u", "v", "w"].map(String::from),
        )?;
        let times = grid.times_s.len() as u64;
        let fields: Vec<String> = grid
            .field_per_time
            .iter()
            .map(|field| catalogue.fields[field.0 as usize].name.clone())
            .collect();
        strings(
            store,
            &format!("{root}/field_name"),
            &[times],
            &["time"],
            &fields,
        )?;
        let scans: Vec<String> = grid
            .scan_per_time
            .iter()
            .map(|scan| catalogue.scans[scan.0 as usize].name.clone())
            .collect();
        // XRADIO writes the partition's OBS_MODE intents here. A scan can
        // span several partitions; the reader unions their intents by scan.
        strings_with_attributes(
            store,
            &format!("{root}/scan_name"),
            &[times],
            &["time"],
            &scans,
            json!({"scan_intents": entry.intents}),
        )?;
        Ok(())
    }

    fn create_payload(
        &self,
        store: &Arc<FilesystemStore>,
        root: &str,
        options: &Msv4StorageOptions,
    ) -> Result<Payload, ObservationError> {
        let shape = self.shape.map(|n| n as u64);
        let dims = ["time", "baseline_id", "frequency", "polarization"];
        let chunks = options.chunks;
        // An undeclared unit is written as XRADIO's converter spells it, so
        // that no reader takes the data for calibrated janskys.
        let units = |group: &DataGroupEntry| match &group.units {
            VisibilityUnits::Jansky => "Jy".to_string(),
            VisibilityUnits::Declared(units) => units.clone(),
            VisibilityUnits::Undeclared => "unkown".to_string(),
        };
        let cube = |data_type: &str, size: usize, fill: Value, attributes: Value| ArraySpec {
            shape: &shape,
            chunks: &chunks,
            data_type: json!(data_type),
            codecs: codecs(options.codec, size),
            fill,
            dimensions: &dims,
            attributes,
        };
        let coordinates = json!(PAYLOAD_COORDINATES);
        // Fill values are the padding convention: a cell never delivered
        // reads back flagged, its values and weight NaN as XRADIO pads
        // them, so the non-finite weight marks it as padding.
        let values = self
            .target
            .groups
            .iter()
            .map(|group| {
                create_array(
                    store,
                    &format!("{root}/{}", group.visibilities),
                    cube(
                        "complex64",
                        8,
                        json!(["NaN", "NaN"]),
                        json!({"type": "quanta", "units": units(group), "coordinates": coordinates}),
                    ),
                )
            })
            .collect::<Result<Vec<_>, _>>()?;
        let flags = create_array(
            store,
            &format!("{root}/FLAG"),
            cube("bool", 1, json!(true), json!({"coordinates": coordinates})),
        )?;
        let weights = create_array(
            store,
            &format!("{root}/WEIGHT"),
            cube(
                "float32",
                4,
                json!("NaN"),
                json!({"coordinates": coordinates}),
            ),
        )?;
        let triple = [shape[0], shape[1], 3];
        let uvw = create_array(
            store,
            &format!("{root}/UVW"),
            ArraySpec {
                shape: &triple,
                chunks: &[chunks[0], chunks[1], 3],
                data_type: json!("float64"),
                codecs: codecs(options.codec, 8),
                fill: json!("NaN"),
                dimensions: &["time", "baseline_id", "uvw_label"],
                attributes: json!({
                    "type": "uvw", "units": "m",
                    "frame": super::metadata::direction_name(self.target.groups[0].uvw_frame.effective)?,
                    "coordinates": coordinates,
                }),
            },
        )?;
        let plane = [shape[0], shape[1]];
        let time_baseline = |name: &str, attributes: Value| {
            create_array(
                store,
                &format!("{root}/{name}"),
                ArraySpec {
                    shape: &plane,
                    chunks: &[chunks[0], chunks[1]],
                    data_type: json!("float64"),
                    codecs: codecs(options.codec, 8),
                    fill: json!("NaN"),
                    dimensions: &["time", "baseline_id"],
                    attributes,
                },
            )
        };
        let mut centroid = super::metadata::time_attributes(self.target.grid.time_scale)?;
        centroid.insert("coordinates".into(), coordinates.clone());
        Ok(Payload {
            values,
            flags,
            weights,
            uvw,
            centroid: time_baseline("TIME_CENTROID", Value::Object(centroid))?,
            exposure: time_baseline(
                "EFFECTIVE_INTEGRATION_TIME",
                json!({"type": "quantity", "units": "s", "coordinates": coordinates}),
            )?,
        })
    }

    /// Write the dataset's `pointing_xds`: `series`, the partition's
    /// pointing ([`casa_observation::Observation::pointing`], times in the
    /// partition's time system), for the antennas the dataset's baselines
    /// name. Nothing is written when none has a sample. Of multiple samples
    /// of one antenna at the same time, the first is kept.
    ///
    /// # Errors
    ///
    /// [`ObservationError::Unsupported`] for a frame or time scale MSv4 does
    /// not name; [`ObservationError::InvalidRequest`] when `catalogue` lacks a
    /// dataset antenna, pointing timestamps are non-finite, or `pointing_xds`
    /// was already written; any error writing the store.
    pub fn write_pointing(
        &self,
        catalogue: &Catalogue,
        series: &casa_observation::PointingSeries,
    ) -> Result<(), ObservationError> {
        let grid = &self.target.grid;
        if grid.baselines.iter().any(|b| {
            b.antenna1.0 as usize >= catalogue.antennas.len()
                || b.antenna2.0 as usize >= catalogue.antennas.len()
        }) {
            return Err(request_error(
                "the pointing catalogue lacks an antenna named by the dataset grid",
            ));
        }
        let antennas = dataset_antennas(catalogue, grid);
        pointing::write_pointing(
            &self.store,
            &format!("/{}/pointing_xds", self.dataset),
            &antennas,
            series,
            grid.time_scale,
            grid.time_origin,
        )
    }

    /// Upper bound for encoding a single fixed-length UTF-32 coordinate
    /// chunk of `elements` labels. The caller supplies the largest UTF-8
    /// length and Unicode scalar count across the labels in that chunk.
    /// Includes owned label copies, padded character buffers and the raw,
    /// byte-ordered and Zstd compression buffers. A caller that holds
    /// several such coordinates must also account for their overlapping
    /// lifetimes and the rest of its metadata.
    #[must_use]
    pub fn string_coordinate_work_bytes(
        elements: usize,
        utf8_bytes: usize,
        characters: usize,
    ) -> u64 {
        let utf32 = (characters.max(1) as u64).saturating_mul(size_of::<char>() as u64);
        let containers = (size_of::<String>() + size_of::<Vec<char>>()) as u64;
        let padded_characters = utf32.max(16).saturating_mul(2);
        // Character vectors can grow to twice their final length. For
        // encoding, allow the flat native and reordered buffers and a
        // compression destination above the input size.
        let encoding = utf32.saturating_mul(4);
        (elements as u64).saturating_mul(
            containers
                .saturating_add(utf8_bytes as u64)
                .saturating_add(padded_characters)
                .saturating_add(encoding),
        )
    }

    /// What the writer has done.
    #[must_use]
    pub fn counters(&self) -> Msv4WriteCounters {
        self.counters
    }

    /// Times per chunk ([`Msv4StorageOptions::chunks`]). Batches in time
    /// order write each chunk once whatever their size: the times of a
    /// chunk a batch covers only partly are held until the chunk is
    /// complete ([`Self::buffer_bytes`]). A producer whose batches hold a
    /// multiple of this many times, from a chunk boundary, makes the writer
    /// hold nothing and copy nothing more.
    #[must_use]
    pub fn chunk_times(&self) -> usize {
        self.chunk_times
    }

    /// Bytes one time holds across every payload variable (matching
    /// [`Self::buffer_bytes`] per time).
    #[must_use]
    pub fn payload_per_time_bytes(
        baselines: usize,
        channels: usize,
        correlations: usize,
        groups: usize,
    ) -> usize {
        chunks::PerTime {
            baselines,
            cube: baselines
                .saturating_mul(channels)
                .saturating_mul(correlations),
            groups,
        }
        .bytes()
    }

    /// Peak transient workspace (Rust Zarr buffers plus native codec scratch)
    /// while encoding one batch of `batch_times` times into an array of
    /// `extents` (`[time, baseline, frequency, polarization]`) and `chunks`
    /// with `codec`.
    ///
    /// For `Msv4Codec::BloscLz4` (single-threaded), `zarrs` allocates a
    /// `chunk + BLOSC_MAX_OVERHEAD` destination vector (plus one `chunk`
    /// extraction buffer when a write touches multiple chunks), and `c-blosc`
    /// allocates a `3 * min(chunk, 1 MiB) + 32` native temporary buffer.
    #[must_use]
    pub fn write_workspace_bytes(
        chunks: [u64; 4],
        extents: [usize; 4],
        codec: Msv4Codec,
        batch_times: usize,
    ) -> usize {
        let [times, baselines, channels, correlations] = extents;
        let physical = |axis: u64| usize::try_from(axis.max(1)).unwrap_or(usize::MAX);
        // Zarr v3 regular chunks allocate and encode the full physical chunk
        // shape even when a chunk axis exceeds the logical array extent.
        let ct = physical(chunks[0]);
        let cb = physical(chunks[1]);
        let cf = physical(chunks[2]);
        let cp = physical(chunks[3]);
        let cube_chunk = ct
            .saturating_mul(cb)
            .saturating_mul(cf)
            .saturating_mul(cp)
            .saturating_mul(size_of::<num_complex::Complex32>());
        let uvw_chunk = ct.saturating_mul(cb).saturating_mul(3 * size_of::<f64>());
        let aux_chunk = ct.saturating_mul(cb).saturating_mul(size_of::<f64>());
        let max_chunk_raw = cube_chunk.max(uvw_chunk).max(aux_chunk);
        let inner_chunks = cb != baselines || cf != channels || cp != correlations;
        let multi_chunk = batch_times > ct || ct > times || inner_chunks;
        let extract = if multi_chunk { max_chunk_raw } else { 0 };
        // `blosc_compress_ctx` uses `typesize <= 8` and caps automatic LZ4
        // level-5 blocks at 1 MiB (`tmp = 3 * blocksize + typesize * 4`),
        // plus `blosc_context` and `zarrs` `store_encoded_chunk` handles.
        let encode = match codec {
            Msv4Codec::None => 0,
            Msv4Codec::BloscLz4 => max_chunk_raw
                .saturating_add(16)
                .saturating_add(max_chunk_raw.min(1 << 20).saturating_mul(3))
                .saturating_add(32 + (32 << 10)),
            Msv4Codec::Zstd => max_chunk_raw
                .saturating_add(max_chunk_raw / 128)
                .saturating_add((256 << 10) + 4096),
        };
        extract.saturating_add(encode)
    }

    /// Upper bound for what an open [`Msv4Writer`] retains between batches
    /// (excluding its optional held chunk, [`Self::buffer_bytes`]): the
    /// resolved grid, time lookup map, written bitmap, and payload array
    /// handles.
    #[must_use]
    pub fn retained_bytes(
        times: usize,
        baselines: usize,
        groups: usize,
        array_doc_bytes: usize,
    ) -> usize {
        let handles = (5usize.saturating_add(groups))
            .saturating_mul(size_of::<Array<FilesystemStore>>() + (4 << 10))
            .saturating_add(array_doc_bytes.saturating_mul(4));
        let times_map = times.saturating_mul(size_of::<(u64, usize)>() * 2 + 16);
        let grid = times
            .saturating_mul(size_of::<f64>() + 2 * size_of::<u32>() + size_of::<bool>())
            .saturating_add(baselines.saturating_mul(2 * size_of::<u32>()));
        handles
            .saturating_add(times_map)
            .saturating_add(grid)
            .saturating_add(32 << 10)
    }

    /// Upper bound for the transient buffers used by [`Self::write_pointing`]
    /// for `samples` pointing timestamps across `antennas` antennas (one chunk
    /// of `POINTING_BEAM` plus coordinate/Zstd encode scratch).
    #[must_use]
    pub fn pointing_write_workspace_bytes(samples: usize, antennas: usize) -> usize {
        let chunk_times = samples.min(pointing::CHUNK_TIMES);
        let chunk_bytes = chunk_times
            .saturating_mul(antennas)
            .saturating_mul(2 * size_of::<f64>());
        let time_coord_bytes = samples.saturating_mul(size_of::<f64>());
        let coords = time_coord_bytes.saturating_mul(2);
        // `time_pointing` is written in one Zstd chunk, so bound encode scratch
        // by the larger of a `POINTING_BEAM` chunk and the time coordinate.
        let encode_raw = chunk_bytes.max(time_coord_bytes);
        let encode = encode_raw
            .saturating_add(encode_raw / 128)
            .saturating_add(if encode_raw > 0 { 256 << 10 } else { 0 });
        chunk_bytes.saturating_add(coords).saturating_add(encode)
    }
}

/// The antennas `grid`'s baselines name, in catalogue order: a dataset's
/// `antenna_xds` holds these alone, as XRADIO's converter writes the
/// antennas of a partition's baselines. The grid was checked against the
/// catalogue.
fn dataset_antennas<'a>(
    catalogue: &'a Catalogue,
    grid: &TimeBaselineGrid,
) -> Vec<(AntennaId, &'a AntennaEntry)> {
    let mut named = vec![false; catalogue.antennas.len()];
    for baseline in &grid.baselines {
        named[baseline.antenna1.0 as usize] = true;
        named[baseline.antenna2.0 as usize] = true;
    }
    catalogue
        .antennas
        .iter()
        .zip(named)
        .enumerate()
        .filter(|(_, (_, named))| *named)
        .map(|(id, (antenna, _))| (AntennaId(id as u32), antenna))
        .collect()
}

/// `antennas` as an `antenna_xds`, with their receptors in the dataset's
/// partition `entry`. Where the partition states none (`FEED` has no row
/// for its window), the receptors its correlation products name stand as
/// every antenna's `polarization_type`, without angles
/// ([`product_receptors`]), as XRADIO writes them: its schema requires
/// `receptor_label` and `polarization_type`, and an MSv4 reader takes
/// types without angles as no receptors.
fn write_antennas(
    store: &Arc<FilesystemStore>,
    path: &str,
    antennas: &[(AntennaId, &AntennaEntry)],
    entry: &PartitionEntry,
    telescope: &str,
) -> Result<(), ObservationError> {
    let none = Receptors {
        types: Vec::new(),
        angles: Vec::new(),
    };
    let own: Vec<&Receptors> = antennas
        .iter()
        .map(|(id, _)| entry.receptors.get(id).unwrap_or(&none))
        .collect();
    let antennas: Vec<&AntennaEntry> = antennas.iter().map(|(_, antenna)| *antenna).collect();
    let count = antennas.len() as u64;
    let receptors = own.first().map_or(0, |own| own.types.len());
    if own
        .iter()
        .any(|own| own.types.len() != receptors || own.angles.len() != receptors)
    {
        return Err(ObservationError::Unsupported {
            what: "antennas with different receptor counts",
        });
    }
    if antennas
        .iter()
        .any(|antenna| antenna.position.refer() != PositionRef::ITRF)
    {
        return Err(ObservationError::Unsupported {
            what: "writing antenna positions in other than ITRF",
        });
    }
    let diameters = antennas
        .iter()
        .map(|a| value_in(&a.dish_diameter, "m"))
        .collect::<Result<Vec<_>, _>>()?;
    let mut angles = Vec::with_capacity(antennas.len() * receptors);
    for own in &own {
        for angle in &own.angles {
            angles.push(value_in(angle, "rad")?);
        }
    }
    let types: Vec<String> = if receptors > 0 {
        own.iter()
            .flat_map(|own| own.types.iter().cloned())
            .collect()
    } else {
        let named = product_receptors(&entry.correlations);
        own.iter().flat_map(|_| named.iter().cloned()).collect()
    };
    let width = types.len() / own.len().max(1);
    let mut attributes = json!({
        "type": "antenna",
        "overall_telescope_name": telescope,
        "relocatable_antennas": super::STATION_NAMED.contains(&telescope),
    });
    if receptors == 0 && width > 0 {
        // No ANTENNA_RECEPTOR_ANGLE names polarization_type among its
        // coordinates, so the group does, as xarray (and XRADIO) writes a
        // coordinate no variable refers to.
        attributes["coordinates"] = json!("polarization_type");
    }
    create_group(store, path, attributes)?;
    let column = |f: fn(&AntennaEntry) -> String| {
        antennas
            .iter()
            .map(|antenna| f(antenna))
            .collect::<Vec<_>>()
    };
    for (name, values) in [
        ("antenna_name", column(|a| a.name.clone())),
        ("station_name", column(|a| a.station.clone())),
        ("mount", column(|a| a.mount.clone())),
        (
            "telescope_name",
            vec![telescope.to_string(); antennas.len()],
        ),
    ] {
        strings(
            store,
            &format!("{path}/{name}"),
            &[count],
            &["antenna_name"],
            &values,
        )?;
    }
    if width > 0 {
        let labels: Vec<String> = (0..width).map(|r| format!("pol_{r}")).collect();
        strings(
            store,
            &format!("{path}/receptor_label"),
            &[width as u64],
            &["receptor_label"],
            &labels,
        )?;
        strings(
            store,
            &format!("{path}/polarization_type"),
            &[count, width as u64],
            &["antenna_name", "receptor_label"],
            &types,
        )?;
    }
    strings(
        store,
        &format!("{path}/cartesian_pos_label"),
        &[3],
        &["cartesian_pos_label"],
        &["x", "y", "z"].map(String::from),
    )?;
    let positions: Vec<f64> = antennas.iter().flat_map(|a| a.position.values()).collect();
    f64_array(
        store,
        &format!("{path}/ANTENNA_POSITION"),
        &[count, 3],
        &["antenna_name", "cartesian_pos_label"],
        &positions,
        json!({
            "type": "location", "units": "m", "frame": "ITRS", "coordinate_system": "geocentric",
            "origin_object_name": "earth", "coordinates": "mount station_name telescope_name",
        }),
    )?;
    f64_array(
        store,
        &format!("{path}/ANTENNA_DISH_DIAMETER"),
        &[count],
        &["antenna_name"],
        &diameters,
        json!({"type": "quantity", "units": "m", "coordinates": "mount station_name telescope_name"}),
    )?;
    if receptors == 0 {
        return Ok(());
    }
    f64_array(
        store,
        &format!("{path}/ANTENNA_RECEPTOR_ANGLE"),
        &[count, receptors as u64],
        &["antenna_name", "receptor_label"],
        &angles,
        json!({
            "type": "quantity", "units": "rad", "coordinates": "mount polarization_type station_name telescope_name",
        }),
    )
}

/// The receptor types a partition's correlation products name, for the
/// `antenna_xds` of a window `FEED` states no receptors for: each receptor
/// of its receptor products (`RR` to `QQ` in casacore's order, mixed
/// products included) once, in order of first appearance, so `RR, LL`
/// names `R, L`. Without a receptor product (Stokes or single-dish
/// products only), the letters of the first product's label.
///
/// XRADIO's converter (1.3.1, `create_antenna_xds`) takes the letters of
/// the first product's label alone, which names `R, R` for `RR, LL`,
/// where its schema describes `polarization_type` as the receptors'
/// types (`['R', 'L']`), which this writer follows. A single
/// receptor product (`RR` alone) names one receptor here and two in
/// XRADIO.
fn product_receptors(correlations: &[Correlation]) -> Vec<String> {
    let receptor_products = Correlation::RR.casacore_code()..=Correlation::QQ.casacore_code();
    let mut types: Vec<String> = Vec::new();
    for correlation in correlations
        .iter()
        .filter(|correlation| receptor_products.contains(&correlation.casacore_code()))
    {
        for letter in correlation.label().chars().map(String::from) {
            if !types.contains(&letter) {
                types.push(letter);
            }
        }
    }
    if types.is_empty()
        && let Some(first) = correlations.first()
    {
        types = first.label().chars().map(String::from).collect();
    }
    types
}

impl std::fmt::Debug for Msv4Writer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Msv4Writer")
            .field("dataset", &self.dataset)
            .field("shape", &self.shape)
            .finish_non_exhaustive()
    }
}
