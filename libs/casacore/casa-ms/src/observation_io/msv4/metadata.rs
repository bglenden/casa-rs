// SPDX-License-Identifier: LGPL-3.0-or-later
//! The MSv4 profile's metadata conventions: measure attributes, string
//! coordinates and the data-group record.

use std::borrow::Cow;
use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap, HashSet};
use std::sync::Arc;

use casa_core::measures::direction::DirectionRef;
use casa_core::measures::frequency::{FrequencyRef, MFrequency};
use casa_core::measures::{EpochRef, MEpoch, MjdHighPrec};
use casa_core::quanta::time::MvTime;
use casa_observation::{ObservationError, PartitionEntry, PartitionId, VisibilityUnits};
use serde_json::{Map, Value};
use zarrs::array::{Array, ArrayMetadata, ArraySubset};
use zarrs::storage::ReadableStorageTraits;

use super::read_store::ReadStore;
use crate::observation_io::flag_versions::is_flag_snapshot_group;

/// The schema version this profile reads and writes.
pub(crate) const SCHEMA_VERSION: &str = "4.0.1";

/// MJD of the Unix epoch, the origin of `format: unix` times.
pub(crate) const UNIX_EPOCH_MJD: f64 = 40_587.0;

impl super::Msv4Observation {
    /// Whether the data groups of each visibility dataset reference one
    /// stored field-and-source dataset. Group-specific source coordinates
    /// may differ even when their catalogue field IDs agree.
    #[must_use]
    pub fn data_groups_share_field_and_source(&self) -> bool {
        self.datasets.iter().all(|dataset| {
            let mut groups = dataset.groups.iter();
            groups.next().is_none_or(|first| {
                groups.all(|group| group.record.field_and_source == first.record.field_and_source)
            })
        })
    }

    /// Whether a copied dataset can reuse the held visibility coordinates
    /// for fixed-field prediction. The caller has bound the same ordered
    /// antenna identities. Field and scan numbers may differ between
    /// openings, so compare their meaning on each integration.
    /// # Errors
    /// Either partition is absent in its opening.
    pub fn same_fixed_visibility_coordinates(
        &self,
        id: PartitionId,
        copy: &Self,
        copied_id: PartitionId,
    ) -> Result<bool, ObservationError> {
        let (old, entry) = self.dataset(id)?;
        let (staged, copied) = copy.dataset(copied_id)?;
        if !entry.same_content(copied)
            || entry.spectral_window != copied.spectral_window
            || entry.baselines != copied.baselines
            || entry.receptors != copied.receptors
            || entry.time_scale != copied.time_scale
            || entry.time_origin.day() != copied.time_origin.day()
            || entry.time_origin.frac() != copied.time_origin.frac()
            || entry.data_groups.len() != copied.data_groups.len()
            || old.times != staged.times
            || old.interval_s != staged.interval_s
        {
            return Ok(false);
        }
        if let (Some(old), Some(staged)) = (&old.scans, &staged.scans) {
            if old.len() != staged.len()
                || !old.iter().zip(staged).all(|(a, b)| {
                    self.catalogue
                        .scans
                        .get(a.0 as usize)
                        .zip(copy.catalogue.scans.get(b.0 as usize))
                        .is_some_and(|(left, right)| left == right)
                })
            {
                return Ok(false);
            }
        } else if old.scans.is_some() || staged.scans.is_some() {
            return Ok(false);
        }
        Ok(entry.data_groups.iter().enumerate().all(|(index, group)| {
            copied.data_group(&group.name).is_some_and(|(other, dest)| {
                let old = &old.groups[index];
                let staged = &staged.groups[other];
                group.visibilities == dest.visibilities
                    && group.flags == dest.flags
                    && group.weights == dest.weights
                    && group.uvw == dest.uvw
                    && group.uvw_frame == dest.uvw_frame
                    && old.record.field_and_source == staged.record.field_and_source
                    && old.fields.len() == staged.fields.len()
                    && old.fields.iter().zip(&staged.fields).all(|(a, b)| {
                        self.catalogue
                            .fields
                            .get(a.0 as usize)
                            .zip(copy.catalogue.fields.get(b.0 as usize))
                            .is_some_and(|(left, right)| super::read::same_field(left, right))
                    })
            })
        }))
    }
}

#[cfg(unix)]
const DECLARED_TELESCOPE_MISSING: &str =
    "MSv4 requires a declared overall_telescope_name in each antenna_xds";
#[cfg(unix)]
const DECLARED_TELESCOPE_CONFLICT: &str =
    "MSv4 requires a consistent declared overall_telescope_name for each observation";

#[cfg(unix)]
impl super::Msv4Observation {
    /// The declared telescope of each observing session, in catalogue order.
    /// The callback admits both retained names and the current antenna dataset
    /// header before they are read.
    ///
    /// # Errors
    /// An observation lacks a consistent declared telescope, or its metadata
    /// cannot be read within the caller's grant.
    pub fn declared_telescopes(
        &self,
        grant: &mut dyn FnMut(usize) -> Result<(), ObservationError>,
    ) -> Result<Vec<String>, ObservationError> {
        self.read_overall_telescopes(grant, true)
    }

    /// For an output with an OBSERVATION table, use XRADIO's declared
    /// overall telescope for that column. An observation without an
    /// unambiguous declaration retains its constituent telescope label.
    pub(in crate::observation_io) fn use_declared_observation_telescopes(
        &mut self,
        grant: &mut dyn FnMut(usize) -> Result<(), ObservationError>,
    ) -> Result<(), ObservationError> {
        let names = self.read_overall_telescopes(grant, false)?;
        let catalogue = Arc::get_mut(&mut self.catalogue).expect("unshared creation input");
        for (observation, name) in catalogue.observations.iter_mut().zip(names) {
            if !name.is_empty() {
                observation.telescope = name;
            }
        }
        Ok(())
    }

    fn read_overall_telescopes(
        &self,
        grant: &mut dyn FnMut(usize) -> Result<(), ObservationError>,
        required: bool,
    ) -> Result<Vec<String>, ObservationError> {
        const MISSING: ObservationError = ObservationError::Unsupported {
            what: DECLARED_TELESCOPE_MISSING,
        };
        let count = self.catalogue.observations.len();
        let conflict_slots = if required { 0 } else { count };
        let mut retained = count
            .saturating_mul(size_of::<String>())
            .saturating_add(conflict_slots.saturating_mul(size_of::<bool>()));
        grant(retained)?;
        let mut names = vec![String::new(); count];
        let mut conflicts = vec![false; conflict_slots];
        for (dataset, partition) in self.datasets.iter().zip(&self.catalogue.partitions) {
            let session = partition.observation.0 as usize;
            if conflicts.get(session) == Some(&true) {
                continue;
            }
            let path = format!("{}/antenna_xds", dataset.path);
            let header_bytes = super::held::group_metadata_bytes(&self.store, &path)?;
            grant(retained.saturating_add(header_bytes))?;
            let group = open_group_v3(&self.store, &path)?;
            let name = group
                .attributes()
                .get("overall_telescope_name")
                .and_then(Value::as_str)
                .filter(|name| !name.trim().is_empty());
            let Some(name) = name else {
                if required {
                    return Err(MISSING);
                }
                continue;
            };
            let known = &mut names[session];
            if known.is_empty() {
                retained = retained.saturating_add(name.len());
                grant(retained.saturating_add(header_bytes))?;
                *known = name.to_string();
            } else if known != name {
                if required {
                    return Err(ObservationError::Unsupported {
                        what: DECLARED_TELESCOPE_CONFLICT,
                    });
                }
                retained = retained.saturating_sub(known.capacity());
                *known = String::new();
                conflicts[session] = true;
            }
        }
        if required && (names.is_empty() || names.iter().any(String::is_empty)) {
            return Err(MISSING);
        }
        Ok(names)
    }
}

/// The metadata that all datasets of one spectral window must share.
#[derive(Debug)]
pub(super) struct WindowMetadata<'a> {
    frequencies_hz: Cow<'a, [f64]>,
    frame: FrequencyRef,
    channel_width_hz: f64,
    reference: Option<(f64, FrequencyRef)>,
}

impl<'a> WindowMetadata<'a> {
    pub(super) fn new(
        partition: &'a PartitionEntry,
        channel_width_hz: f64,
        reference: Option<&MFrequency>,
    ) -> Self {
        Self {
            frequencies_hz: Cow::Borrowed(&partition.frequencies_hz),
            frame: partition.frequency_frame,
            channel_width_hz,
            reference: reference.map(|frequency| (frequency.hz(), frequency.refer())),
        }
    }

    /// Keep one channel axis per name across writer declarations.
    pub(super) fn into_owned(self) -> WindowMetadata<'static> {
        WindowMetadata {
            frequencies_hz: Cow::Owned(self.frequencies_hz.into_owned()),
            frame: self.frame,
            channel_width_hz: self.channel_width_hz,
            reference: self.reference,
        }
    }

    /// Compare the values in stored order, with signed zeros equal.
    pub(super) fn conflict(&self, other: &WindowMetadata<'_>, name: &str) -> Option<String> {
        let attribute = if self.reference != other.reference {
            "reference_frequency"
        } else if self.frame != other.frame {
            "frequency observer"
        } else if self.channel_width_hz != other.channel_width_hz {
            "channel_width"
        } else if self.frequencies_hz.as_ref() != other.frequencies_hz.as_ref() {
            "channel frequencies"
        } else {
            return None;
        };
        Some(format!(
            "spectral window {name:?} has conflicting {attribute}"
        ))
    }
}

pub(crate) fn invalid(reason: impl Into<String>) -> ObservationError {
    ObservationError::InvalidStore {
        reason: reason.into(),
    }
}

pub(crate) fn storage(error: impl std::error::Error + Send + Sync + 'static) -> ObservationError {
    ObservationError::Storage(Box::new(error))
}

/// A string attribute.
pub(crate) fn text<'a>(
    attributes: &'a Map<String, Value>,
    name: &str,
    of: &str,
) -> Result<&'a str, ObservationError> {
    attributes
        .get(name)
        .and_then(Value::as_str)
        .ok_or_else(|| invalid(format!("{of} has no string attribute {name}")))
}

/// Require `units` to be `expected`: the profile's canonical unit, which
/// the reader does not convert.
pub(crate) fn require_units(
    attributes: &Map<String, Value>,
    expected: &str,
    of: &str,
) -> Result<(), ObservationError> {
    let units = text(attributes, "units", of)?;
    if units == expected {
        Ok(())
    } else {
        Err(invalid(format!(
            "{of} is in {units}; the MSv4 schema requires {expected}"
        )))
    }
}

/// The time scale and origin of a `time` measure.
///
/// XRADIO defines its time attributes by astropy's `Time` (schema
/// `measures.py`, `TimeArray`), and astropy's `unix` format counts seconds
/// from 1970-01-01 00:00:00 *UTC* whatever the requested scale: with
/// `scale: tai`, the represented instant is not the Unix epoch read as TAI
/// plus the offset, and re-expressing it needs the leap-second table. The
/// trial profile reads `format: unix` with `scale: utc` only, where the
/// origin is the Unix epoch in UTC and the offsets are UTC seconds, and
/// refuses the rest rather than mislabel the instant.
pub(crate) fn time_reference(
    attributes: &Map<String, Value>,
    of: &str,
) -> Result<(EpochRef, MjdHighPrec), ObservationError> {
    require_units(attributes, "s", of)?;
    if text(attributes, "format", of)? != "unix" {
        return Err(ObservationError::Unsupported {
            what: "an MSv4 time format other than unix",
        });
    }
    if text(attributes, "scale", of)? != "utc" {
        return Err(ObservationError::Unsupported {
            what: "an MSv4 unix-format time in a scale other than utc (astropy's unix epoch is UTC)",
        });
    }
    Ok((EpochRef::UTC, MjdHighPrec::new(UNIX_EPOCH_MJD, 0.0)))
}

/// The time measure attributes the writer records: `format: unix`,
/// `scale: utc`, the only pair whose instant the writer's arithmetic
/// represents ([`time_reference`]).
pub(crate) fn time_attributes(scale: EpochRef) -> Result<Map<String, Value>, ObservationError> {
    if scale != EpochRef::UTC {
        return Err(ObservationError::Unsupported {
            what: "writing MSv4 times in a scale other than UTC",
        });
    }
    let mut attributes = Map::new();
    attributes.insert("type".into(), "time".into());
    attributes.insert("units".into(), "s".into());
    attributes.insert("scale".into(), "utc".into());
    attributes.insert("format".into(), "unix".into());
    Ok(attributes)
}

/// Require `array` to have Zarr data type `data_type` and dimensions
/// `dimensions`, as the profile defines the variable at `path`. Anything
/// else is refused before a byte is decoded: the reader's decode is a raw
/// byte copy, which would reinterpret a same-width type silently.
pub(crate) fn require_layout<S>(
    array: &Array<S>,
    path: &str,
    data_type: &str,
    dimensions: &[&str],
) -> Result<(), ObservationError> {
    let ArrayMetadata::V3(metadata) = array.metadata() else {
        return Err(ObservationError::Unsupported {
            what: "an MSv4 variable that is not Zarr v3",
        });
    };
    let stored = metadata.data_type.name();
    if stored != data_type {
        return Err(invalid(format!(
            "{path} is {stored}; the trial profile reads it only as {data_type}"
        )));
    }
    let matches = metadata.dimension_names.as_deref().is_some_and(|names| {
        names.len() == dimensions.len()
            && names
                .iter()
                .zip(dimensions)
                .all(|(stored, &expected)| stored.as_deref() == Some(expected))
    });
    if !matches {
        return Err(invalid(format!(
            "{path} has dimensions {:?}, not {dimensions:?}",
            metadata.dimension_names
        )));
    }
    Ok(())
}

/// XRADIO's spelling of a spectral frame (`observer`) and back. Lowercase
/// names are astropy's; XRADIO keeps the frames astropy lacks in upper case.
const FREQUENCY_FRAMES: [(&str, FrequencyRef); 9] = [
    ("REST", FrequencyRef::REST),
    ("lsrk", FrequencyRef::LSRK),
    ("lsrd", FrequencyRef::LSRD),
    ("BARY", FrequencyRef::BARY),
    ("gcrs", FrequencyRef::GEO),
    ("TOPO", FrequencyRef::TOPO),
    ("GALACTO", FrequencyRef::GALACTO),
    ("LGROUP", FrequencyRef::LGROUP),
    ("CMB", FrequencyRef::CMB),
];

pub(crate) fn frequency_frame(
    attributes: &Map<String, Value>,
    of: &str,
) -> Result<FrequencyRef, ObservationError> {
    require_units(attributes, "Hz", of)?;
    let observer = text(attributes, "observer", of)?;
    FREQUENCY_FRAMES
        .iter()
        .find(|(name, _)| *name == observer)
        .map(|(_, frame)| *frame)
        .ok_or_else(|| invalid(format!("{of} has unknown observer {observer}")))
}

pub(crate) fn frequency_observer(frame: FrequencyRef) -> &'static str {
    FREQUENCY_FRAMES
        .iter()
        .find(|(_, known)| *known == frame)
        .map(|(name, _)| *name)
        .expect("every frequency frame has an MSv4 name")
}

/// XRADIO's `frame` for a direction or UVW measure.
const DIRECTION_FRAMES: [(&str, DirectionRef); 2] =
    [("fk5", DirectionRef::J2000), ("icrs", DirectionRef::ICRS)];

pub(crate) fn direction_frame(
    attributes: &Map<String, Value>,
    of: &str,
) -> Result<DirectionRef, ObservationError> {
    let frame = text(attributes, "frame", of)?;
    DIRECTION_FRAMES
        .iter()
        .find(|(name, _)| *name == frame)
        .map(|(_, reference)| *reference)
        .ok_or(ObservationError::Unsupported {
            what: "an MSv4 direction or UVW frame other than fk5 or icrs",
        })
}

pub(crate) fn direction_name(reference: DirectionRef) -> Result<&'static str, ObservationError> {
    DIRECTION_FRAMES
        .iter()
        .find(|(_, known)| *known == reference)
        .map(|(name, _)| *name)
        .ok_or(ObservationError::Unsupported {
            what: "writing an MSv4 direction or UVW frame other than J2000 (fk5) or ICRS",
        })
}

/// What a correlated-data variable's `units` attribute says.
pub(crate) fn visibility_units(attributes: &Map<String, Value>) -> VisibilityUnits {
    match attributes.get("units").and_then(Value::as_str) {
        Some("Jy") => VisibilityUnits::Jansky,
        Some(other) => VisibilityUnits::Declared(other.to_string()),
        None => VisibilityUnits::Undeclared,
    }
}

/// Whether the store has node (group or array) `path`: a node absent is
/// `false`, a store that cannot say an error.
pub(crate) fn has_node<S: ReadableStorageTraits>(
    store: &Arc<S>,
    path: &str,
) -> Result<bool, ObservationError> {
    let key = super::read_store::metadata_key(path)?;
    store
        .size_key(&key)
        .map(|size| size.is_some())
        .map_err(storage)
}

/// Open a Zarr v3 group at `path` without falling back to Zarr v2 `.zgroup`.
pub(super) fn open_group_v3<S: ReadableStorageTraits + 'static>(
    store: &Arc<S>,
    path: &str,
) -> Result<zarrs::group::Group<S>, ObservationError> {
    zarrs::group::Group::open_opt(
        store.clone(),
        path,
        &zarrs::config::MetadataRetrieveVersion::V3,
    )
    .map_err(storage)
}

/// Cap configurable fixed-size Zarr data types (`fixed_length_utf32`,
/// `raw_bits` `r*`) before `zarrs` materializes the array's `fill_value`
/// buffer (a crafted `zarr.json` with a multi-terabyte `length_bytes`
/// otherwise aborts the process inside `Array::open`).
const MAX_FIXED_ELEMENT_BYTES: u64 = 1 << 20;

pub(super) fn parse_v3_array_metadata(
    header: &[u8],
    path: &str,
) -> Result<zarrs::metadata::v3::ArrayMetadataV3, ObservationError> {
    let metadata: zarrs::metadata::v3::ArrayMetadataV3 =
        serde_json::from_slice(header).map_err(storage)?;
    let dtype = &metadata.data_type;
    let width = if dtype.name() == "fixed_length_utf32" {
        dtype
            .configuration()
            .and_then(|cfg| cfg.get("length_bytes"))
            .and_then(Value::as_u64)
    } else {
        dtype
            .name()
            .strip_prefix('r')
            .and_then(|bits| bits.parse::<u64>().ok())
            .map(|bits| bits / 8)
    };
    if let Some(bytes) = width
        && bytes > MAX_FIXED_ELEMENT_BYTES
    {
        return Err(invalid(format!(
            "{path} element width {bytes} bytes exceeds {MAX_FIXED_ELEMENT_BYTES}-byte limit"
        )));
    }
    Ok(metadata)
}

/// Open Zarr V3 array `path` after validating element-width bounds.
pub(crate) fn open_array<S: ReadableStorageTraits + 'static>(
    store: &Arc<S>,
    path: &str,
) -> Result<Array<S>, ObservationError> {
    optional_array(store, path)?
        .ok_or_else(|| storage(zarrs::array::ArrayCreateError::MissingMetadata))
}

/// Open an optional Zarr V3 array and distinguish missing and invalid data.
pub(super) fn optional_array<S: ReadableStorageTraits + 'static>(
    store: &Arc<S>,
    path: &str,
) -> Result<Option<Array<S>>, ObservationError> {
    let key = super::read_store::metadata_key(path)?;
    let Some(header) = store.get(&key).map_err(storage)? else {
        return Ok(None);
    };
    let metadata = parse_v3_array_metadata(&header, path)?;
    Array::new_with_metadata(store.clone(), path, ArrayMetadata::V3(metadata))
        .map(Some)
        .map_err(storage)
}

/// Largest decoded physical chunk of `array`. A regular grid has one shape;
/// varying grids are inspected up to a bounded number of chunks so opening
/// never understates a chunk extending beyond the logical array extent.
pub(crate) fn chunk_bytes<S>(array: &Array<S>) -> Result<usize, ObservationError> {
    max_chunk_charge(array, |_, bytes| bytes)
}

/// Maximum charge across physical shapes. A smaller chunk can need more
/// workspace than a larger one if its layout prevents streaming.
pub(super) fn max_chunk_charge<S>(
    array: &Array<S>,
    charge: impl Fn(&[u64], usize) -> usize,
) -> Result<usize, ObservationError> {
    let grid = array.chunk_grid();
    let size = array.data_type().fixed_size().unwrap_or(0);
    let bytes = |shape: &[u64]| {
        shape.iter().fold(size, |product, extent| {
            product.saturating_mul(usize::try_from(*extent).unwrap_or(usize::MAX))
        })
    };
    let chunk = |indices: &[u64]| -> Result<usize, ObservationError> {
        let shape = grid.chunk_shape_u64(indices).map_err(storage)?.ok_or(
            ObservationError::Unsupported {
                what: "an MSv4 chunk grid without known chunk shapes",
            },
        )?;
        Ok(charge(&shape, bytes(&shape)))
    };
    let mut indices = vec![0; array.shape().len()];
    if grid.metadata().name() == "regular" {
        return chunk(&indices);
    }
    let grid_shape = grid.grid_shape();
    let chunks = grid_shape.iter().fold(1_usize, |count, extent| {
        count.saturating_mul(usize::try_from(*extent).unwrap_or(usize::MAX))
    });
    if chunks > 4096 {
        return Err(ObservationError::Unsupported {
            what: "an MSv4 varying chunk grid with more than 4096 chunks",
        });
    }
    let mut most = 0;
    for _ in 0..chunks {
        most = most.max(chunk(&indices)?);
        for (index, extent) in indices.iter_mut().zip(grid_shape).rev() {
            *index += 1;
            if *index < *extent {
                break;
            }
            *index = 0;
        }
    }
    Ok(most)
}

/// Every string in an already opened `fixed_length_utf32` coordinate.
pub(super) fn array_strings(
    array: &Array<impl ReadableStorageTraits + 'static>,
) -> Result<Vec<String>, ObservationError> {
    if array.shape().contains(&0) {
        return Ok(Vec::new());
    }
    let subset = ArraySubset::new_with_shape(array.shape().to_vec());
    let values: Vec<Vec<char>> = array
        .retrieve_array_subset_opt(&subset, &super::codec_options())
        .map_err(storage)?;
    Ok(values
        .into_iter()
        .map(|chars| chars.into_iter().collect())
        .collect())
}

/// Decode a `fixed_length_utf32` coordinate after verifying its layout and
/// optional exact shape.
pub(super) fn typed_strings(
    store: &Arc<impl ReadableStorageTraits + 'static>,
    path: &str,
    dimensions: &[&str],
    expected_shape: Option<&[u64]>,
) -> Result<Vec<String>, ObservationError> {
    let array = open_array(store, path)?;
    require_layout(&array, path, "fixed_length_utf32", dimensions)?;
    if let Some(expected) = expected_shape
        && array.shape() != expected
    {
        return Err(invalid(format!(
            "{path} has shape {:?}, not {expected:?}",
            array.shape()
        )));
    }
    array_strings(&array)
}

/// Decode a finite `float64` variable after verifying layout, shape and units.
pub(super) fn typed_f64_with_units(
    store: &Arc<impl ReadableStorageTraits + 'static>,
    path: &str,
    dimensions: &[&str],
    expected_shape: &[u64],
    units: &str,
    of: &str,
) -> Result<Vec<f64>, ObservationError> {
    let array = open_array(store, path)?;
    require_layout(&array, path, "float64", dimensions)?;
    if array.shape() != expected_shape {
        return Err(invalid(format!(
            "{path} has shape {:?}, not {expected_shape:?}",
            array.shape()
        )));
    }
    require_units(array.attributes(), units, of)?;
    if expected_shape.contains(&0) {
        return Ok(Vec::new());
    }
    let values: Vec<f64> = array
        .retrieve_array_subset_opt(&array.subset_all(), &super::codec_options())
        .map_err(storage)?;
    if values.iter().any(|value| !value.is_finite()) {
        return Err(invalid(format!("{path} contains non-finite values")));
    }
    Ok(values)
}

/// The main time or frequency axis. Validates layout and attributes before
/// decoding and rejects non-finite coordinates.
pub(super) fn main_axis<T>(
    store: &Arc<impl ReadableStorageTraits + 'static>,
    dataset: &str,
    name: &str,
    check_attributes: impl FnOnce(&Map<String, Value>) -> Result<T, ObservationError>,
) -> Result<(Vec<f64>, T), ObservationError> {
    let path = format!("{dataset}/{name}");
    let array = open_array(store, &path)?;
    require_layout(&array, &path, "float64", &[name])?;
    let checked = check_attributes(array.attributes())?;
    let values: Vec<f64> = if array.shape()[0] == 0 {
        Vec::new()
    } else {
        array
            .retrieve_array_subset_opt(&array.subset_all(), &super::codec_options())
            .map_err(storage)?
    };
    if values.iter().any(|value| !value.is_finite()) {
        return Err(invalid(format!("{path} contains non-finite values")));
    }
    Ok((values, checked))
}

/// One data group of a dataset's `data_groups` attribute.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct DataGroupRecord {
    pub(crate) name: String,
    pub(crate) correlated_data: String,
    pub(crate) flag: String,
    pub(crate) weight: String,
    pub(crate) uvw: String,
    pub(crate) field_and_source: String,
}

fn is_safe_segment(segment: &str) -> bool {
    !segment.is_empty() && !matches!(segment, "." | "..") && !segment.contains(['/', '\\', '\0'])
}

pub(super) fn selected_data_groups(
    attributes: &Map<String, Value>,
    only_group: Option<&str>,
    omit_owned_flag_versions: bool,
) -> Result<Vec<DataGroupRecord>, ObservationError> {
    let groups = attributes
        .get("data_groups")
        .and_then(Value::as_object)
        .ok_or_else(|| invalid("the dataset has no data_groups"))?;
    if only_group.is_some_and(|name| !groups.contains_key(name)) {
        return Err(ObservationError::Unsupported {
            what: "the MSv4 summary requires a base data group in each dataset",
        });
    }
    groups
        .iter()
        .filter(|(name, group)| {
            only_group.is_none_or(|only| only == name.as_str())
                && !(omit_owned_flag_versions
                    && group
                        .get("flag")
                        .and_then(Value::as_str)
                        .is_some_and(|flag| is_flag_snapshot_group(name, flag)))
        })
        .map(|(name, group)| {
            if name.is_empty() {
                return Err(invalid("data group name cannot be empty"));
            }
            let group = group
                .as_object()
                .ok_or_else(|| invalid(format!("data group {name} is not a record")))?;
            let role = |role: &str| {
                let value = text(group, role, name)?;
                if !is_safe_segment(value) {
                    return Err(invalid(format!(
                        "data group {name} has invalid {role} path {value:?}"
                    )));
                }
                Ok(value.to_string())
            };
            Ok(DataGroupRecord {
                name: name.clone(),
                correlated_data: role("correlated_data")?,
                flag: role("flag")?,
                weight: role("weight")?,
                uvw: role("uvw")?,
                field_and_source: role("field_and_source")?,
            })
        })
        .collect()
}

/// The items of `lists`, each once (by `key`), in an order that keeps each
/// list's: a topological order of the lists' successions, the item first
/// seen first among those free to come next. Lists that disagree (neither
/// converter writes them) are reconciled the same way: when none is free,
/// the earliest seen item left goes next, which need not lie on the cycle
/// and may break more of the lists' order than the cycle requires.
pub(super) fn merge_orders<T, K: Eq + std::hash::Hash>(
    lists: Vec<Vec<T>>,
    key: impl Fn(&T) -> K,
) -> Vec<T> {
    let mut index: HashMap<K, usize> = HashMap::new();
    let mut items: Vec<Option<T>> = Vec::new();
    let mut ranks: Vec<Vec<usize>> = Vec::with_capacity(lists.len());
    for list in lists {
        let mut ranked = Vec::with_capacity(list.len());
        for item in list {
            let next = items.len();
            let rank = *index.entry(key(&item)).or_insert(next);
            if rank == next {
                items.push(Some(item));
            }
            ranked.push(rank);
        }
        ranks.push(ranked);
    }
    let mut successors: Vec<HashSet<usize>> = vec![HashSet::new(); items.len()];
    let mut predecessors = vec![0_usize; items.len()];
    for ranked in &ranks {
        for pair in ranked.windows(2) {
            if pair[0] != pair[1] && successors[pair[0]].insert(pair[1]) {
                predecessors[pair[1]] += 1;
            }
        }
    }
    let mut free: BinaryHeap<Reverse<usize>> = (0..items.len())
        .filter(|item| predecessors[*item] == 0)
        .map(Reverse)
        .collect();
    let mut merged = Vec::with_capacity(items.len());
    while merged.len() < items.len() {
        let Reverse(item) = free.pop().unwrap_or_else(|| {
            // A cycle: the lists disagree; the earliest seen item left goes
            // next.
            let item = (0..items.len())
                .find(|item| items[*item].is_some() && predecessors[*item] > 0)
                .expect("an item is left");
            Reverse(item)
        });
        let Some(value) = items[item].take() else {
            continue;
        };
        predecessors[item] = 0;
        for next in std::mem::take(&mut successors[item]) {
            predecessors[next] = predecessors[next].saturating_sub(1);
            if predecessors[next] == 0 && items[next].is_some() {
                free.push(Reverse(next));
            }
        }
        merged.push(value);
    }
    merged
}

/// Indices of the named components of a stored triple. Without an
/// explicit coordinate, use the schema order.
pub(super) fn triple_axes(
    store: &Arc<ReadStore>,
    path: &str,
    coordinate: &str,
    [first, second, third]: [&str; 3],
) -> Result<[usize; 3], ObservationError> {
    let path = format!("{path}/{coordinate}");
    let Some(axis) = optional_array(store, &path)? else {
        return Ok([0, 1, 2]);
    };
    require_layout(&axis, &path, "fixed_length_utf32", &[coordinate])?;
    if axis.shape() != [3] {
        return Err(invalid(format!("{path} must have three labels")));
    }
    let labels = array_strings(&axis)?;
    let index = |name: &str| {
        labels
            .iter()
            .position(|label| label == name)
            .ok_or_else(|| invalid(format!("{path} has no {name} component")))
    };
    Ok([index(first)?, index(second)?, index(third)?])
}

/// A UTC instant as XRADIO writes one (`2026-10-24T16:32:07.399771`, with
/// an optional `Z` or `+00:00`); `None` for any other form.
pub(super) fn iso_utc(text: &str) -> Option<MEpoch> {
    let text = text
        .strip_suffix('Z')
        .or_else(|| text.strip_suffix("+00:00"))
        .unwrap_or(text);
    let (date, time) = text.split_once('T')?;
    let mut date = date.splitn(3, '-').map(str::parse::<u32>);
    let (year, month, day) = (date.next()?.ok()?, date.next()?.ok()?, date.next()?.ok()?);
    let mut time = time.splitn(3, ':');
    let (hour, minute) = (time.next()?.parse().ok()?, time.next()?.parse().ok()?);
    let second: f64 = time.next()?.parse().ok()?;
    // Parse the clock relative to MJD zero. Combining it with the date
    // in one f64 would lose the fractional seconds on every rewrite.
    let date = MvTime::from_ymd_hms_utc(i32::try_from(year).ok()?, month, day, 0, 0, 0.0)?;
    let clock = MvTime::from_ymd_hms_utc(1858, 11, 17, hour, minute, second)?;
    Some(MEpoch::new(
        MjdHighPrec::new(date.as_mjd_days(), clock.as_mjd_days()),
        EpochRef::UTC,
    ))
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::{Path, PathBuf};

    use serde_json::json;
    use zarrs::filesystem::FilesystemStore;

    use super::*;
    use crate::observation_io::Msv4Observation;

    const TRIAL: &[u8] = include_bytes!("../../../tests/fixtures/ms_trial/ms_trial.ps.zarr.tgz");

    fn unpack_trial(root: &Path) -> PathBuf {
        tar::Archive::new(flate2::read::GzDecoder::new(TRIAL))
            .unpack(root)
            .expect("unpack");
        root.join("ms_trial.ps.zarr")
    }

    fn edit_json(path: &Path, edit: impl FnOnce(&mut Value)) {
        let mut doc: Value = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
        edit(&mut doc);
        fs::write(path, serde_json::to_vec(&doc).unwrap()).unwrap();
    }

    #[test]
    fn xradio_instants_read_as_utc_and_others_as_none() {
        let mjd = |text: &str| iso_utc(text).map(|epoch| epoch.value().as_mjd());
        assert_eq!(mjd("1858-11-17T00:00:00.000000"), Some(0.0));
        let afternoon = mjd("2026-10-24T16:32:07.399771").expect("an instant");
        let expected = 61_337.0 + (16.0 * 3600.0 + 32.0 * 60.0 + 7.399_771) / 86_400.0;
        assert!(
            (afternoon - expected).abs() < 1e-9,
            "{afternoon} against {expected}"
        );
        assert_eq!(mjd("2026-10-24T16:32:07Z"), mjd("2026-10-24T16:32:07"));
        assert_eq!(mjd("2026-10-24T16:32:07+00:00"), mjd("2026-10-24T16:32:07"));
        assert_eq!(mjd("2026-10-24T16:32:07+02:00"), None);
        assert_eq!(mjd("24 Oct 2026"), None);
    }

    fn merged(lists: &[&[&str]]) -> Vec<String> {
        let lists = lists
            .iter()
            .map(|list| list.iter().map(ToString::to_string).collect())
            .collect();
        merge_orders(lists, Clone::clone)
    }

    #[test]
    fn merged_antennas_keep_every_datasets_order() {
        assert_eq!(
            merged(&[&["W08", "W16", "W32"], &["W08", "W16", "W24", "W32"]]),
            ["W08", "W16", "W24", "W32"]
        );
        assert_eq!(merged(&[&["A", "B"], &["C", "D"]]), ["A", "B", "C", "D"]);
        assert_eq!(
            merged(&[&["A", "C"], &["B", "D"], &["A", "B", "C"]]),
            ["A", "B", "C", "D"]
        );
        assert_eq!(merged(&[&["A", "B"], &["B", "A"]]), ["A", "B"]);
    }

    #[test]
    fn selected_data_groups_rejects_traversal_and_empty_names_and_has_node_handles_root() {
        for bad in ["", ".", "..", "../escape", "sub/var", "a\\b", "a\0b"] {
            let mut attrs = Map::new();
            attrs.insert(
                "data_groups".into(),
                json!({
                    "base": {
                        "correlated_data": bad,
                        "flag": "FLAG",
                        "weight": "WEIGHT",
                        "uvw": "UVW",
                        "field_and_source": "field_and_source_base_xds"
                    }
                }),
            );
            assert!(
                matches!(
                    selected_data_groups(&attrs, None, false),
                    Err(ObservationError::InvalidStore { .. })
                ),
                "role value {bad:?}"
            );
        }
        let mut empty_name = Map::new();
        empty_name.insert(
            "data_groups".into(),
            json!({
                "": {
                    "correlated_data": "VISIBILITY",
                    "flag": "FLAG",
                    "weight": "WEIGHT",
                    "uvw": "UVW",
                    "field_and_source": "field_and_source_base_xds"
                }
            }),
        );
        assert!(matches!(
            selected_data_groups(&empty_name, None, false),
            Err(ObservationError::InvalidStore { .. })
        ));

        let scratch = tempfile::tempdir().unwrap();
        let ps = unpack_trial(scratch.path());
        let store = Arc::new(ReadStore::open_path(&ps).unwrap());
        assert!(has_node(&store, "/").unwrap());
        assert!(has_node(&store, "").unwrap());
    }

    #[test]
    fn same_fixed_visibility_coordinates_rejects_extra_data_group_in_copy() {
        let scratch = tempfile::tempdir().unwrap();
        let a = unpack_trial(&scratch.path().join("a"));
        let b = unpack_trial(&scratch.path().join("b"));
        edit_json(&b.join("ms_trial_0/zarr.json"), |doc| {
            let base = doc["attributes"]["data_groups"]["base"].clone();
            doc["attributes"]["data_groups"]["extra"] = base;
        });
        let obs_a = Msv4Observation::open(&a).unwrap();
        let obs_b = Msv4Observation::open(&b).unwrap();
        assert!(
            !obs_a
                .same_fixed_visibility_coordinates(PartitionId(0), &obs_b, PartitionId(0))
                .unwrap(),
            "extra data group in copy must break coordinate equivalence"
        );
    }

    #[test]
    fn opening_refuses_corrupt_coordinate_layouts_shapes_duplicates_and_non_finite_values() {
        // 1. int64 ANTENNA_DISH_DIAMETER must be refused as InvalidStore, not reinterpreted.
        {
            let scratch = tempfile::tempdir().unwrap();
            let ps = unpack_trial(scratch.path());
            edit_json(
                &ps.join("ms_trial_0/antenna_xds/ANTENNA_DISH_DIAMETER/zarr.json"),
                |doc| {
                    doc["data_type"] = "int64".into();
                    doc["fill_value"] = 0.into();
                },
            );
            assert!(matches!(
                Msv4Observation::open(&ps),
                Err(ObservationError::InvalidStore { reason }) if reason.contains("ANTENNA_DISH_DIAMETER")
            ));
        }
        // 2. Negative ANTENNA_DISH_DIAMETER and NaN time/frequency/ANTENNA_POSITION are refused.
        for (array_rel, value) in [
            ("ms_trial_0/time", f64::NAN),
            ("ms_trial_0/frequency", f64::INFINITY),
            ("ms_trial_0/antenna_xds/ANTENNA_POSITION", f64::NAN),
            ("ms_trial_0/antenna_xds/ANTENNA_DISH_DIAMETER", -1.0),
        ] {
            let scratch = tempfile::tempdir().unwrap();
            let ps = unpack_trial(scratch.path());
            let fs_store = Arc::new(FilesystemStore::new(&ps).unwrap());
            let array = Array::open(fs_store, &format!("/{array_rel}")).unwrap();
            let mut data: Vec<f64> = array.retrieve_array_subset(&array.subset_all()).unwrap();
            data[0] = value;
            array
                .store_array_subset(&array.subset_all(), &data)
                .unwrap();
            assert!(
                matches!(
                    Msv4Observation::open(&ps),
                    Err(ObservationError::InvalidStore { .. })
                ),
                "{array_rel} = {value}"
            );
        }
        // 3. Negative integration_time is refused.
        {
            let scratch = tempfile::tempdir().unwrap();
            let ps = unpack_trial(scratch.path());
            edit_json(&ps.join("ms_trial_0/time/zarr.json"), |doc| {
                doc["attributes"]["integration_time"]["data"] = (-5.0).into();
            });
            assert!(matches!(
                Msv4Observation::open(&ps),
                Err(ObservationError::InvalidStore { .. })
            ));
        }
        // 4. Transposed ANTENNA_RECEPTOR_ANGLE is refused before decoding.
        {
            let scratch = tempfile::tempdir().unwrap();
            let ps = unpack_trial(scratch.path());
            edit_json(
                &ps.join("ms_trial_0/antenna_xds/ANTENNA_RECEPTOR_ANGLE/zarr.json"),
                |doc| {
                    doc["dimension_names"] = json!(["receptor_label", "antenna_name"]);
                },
            );
            assert!(matches!(
                Msv4Observation::open(&ps),
                Err(ObservationError::InvalidStore { reason }) if reason.contains("ANTENNA_RECEPTOR_ANGLE")
            ));
        }
        // 5. Unexpected field_and_source group type is refused.
        {
            let scratch = tempfile::tempdir().unwrap();
            let ps = unpack_trial(scratch.path());
            edit_json(
                &ps.join("ms_trial_0/field_and_source_base_xds/zarr.json"),
                |doc| {
                    doc["attributes"]["type"] = "pointing".into();
                },
            );
            assert!(matches!(
                Msv4Observation::open(&ps),
                Err(ObservationError::InvalidStore { reason }) if reason.contains("unexpected type")
            ));
        }
        // 6. Mismatched baseline_antenna2_name length is refused (no silent zip truncation).
        {
            let scratch = tempfile::tempdir().unwrap();
            let ps = unpack_trial(scratch.path());
            edit_json(
                &ps.join("ms_trial_0/baseline_antenna2_name/zarr.json"),
                |doc| {
                    doc["shape"] = json!([5]);
                },
            );
            assert!(matches!(
                Msv4Observation::open(&ps),
                Err(ObservationError::InvalidStore { .. })
            ));
        }
        // 7. Mismatched field_and_source/source_name length is refused.
        {
            let scratch = tempfile::tempdir().unwrap();
            let ps = unpack_trial(scratch.path());
            edit_json(
                &ps.join("ms_trial_0/field_and_source_base_xds/source_name/zarr.json"),
                |doc| {
                    doc["shape"] = json!([0]);
                },
            );
            assert!(matches!(
                Msv4Observation::open(&ps),
                Err(ObservationError::InvalidStore { .. })
            ));
        }
        // 8. Wrong dimension_names on string coordinates (e.g. polarization, field_name) are refused.
        for rel in [
            "ms_trial_0/polarization",
            "ms_trial_0/field_name",
            "ms_trial_0/scan_name",
        ] {
            let scratch = tempfile::tempdir().unwrap();
            let ps = unpack_trial(scratch.path());
            edit_json(&ps.join(rel).join("zarr.json"), |doc| {
                doc["dimension_names"] = json!(["bogus"]);
            });
            assert!(
                matches!(
                    Msv4Observation::open(&ps),
                    Err(ObservationError::InvalidStore { .. })
                ),
                "{rel}"
            );
        }
        // 9. Duplicate antenna_name within one antenna_xds is refused.
        {
            let scratch = tempfile::tempdir().unwrap();
            let ps = unpack_trial(scratch.path());
            let fs_store = Arc::new(FilesystemStore::new(&ps).unwrap());
            let path = "/ms_trial_0/antenna_xds/antenna_name";
            let mut names = typed_strings(&fs_store, path, &["antenna_name"], None).unwrap();
            names[1] = names[0].clone();
            let labels: Vec<Vec<char>> = names.iter().map(|s| s.chars().collect()).collect();
            let array = Array::open(fs_store, path).unwrap();
            array
                .store_array_subset(&array.subset_all(), &labels)
                .unwrap();
            assert!(matches!(
                Msv4Observation::open(&ps),
                Err(ObservationError::InvalidStore { reason }) if reason.contains("duplicate antenna")
            ));
        }
    }
}
