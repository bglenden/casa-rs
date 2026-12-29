// SPDX-License-Identifier: LGPL-3.0-or-later
//! The MSv4 profile's metadata conventions: measure attributes, string
//! coordinates and the data-group record.

use std::borrow::Cow;
use std::sync::Arc;

use casa_core::measures::direction::DirectionRef;
use casa_core::measures::frequency::{FrequencyRef, MFrequency};
use casa_core::measures::{EpochRef, MjdHighPrec};
use casa_observation::{ObservationError, PartitionEntry, PartitionId, VisibilityUnits};
use serde_json::{Map, Value};
use zarrs::array::{Array, ArrayMetadata, ArraySubset};
use zarrs::storage::{ReadableStorageTraits, StoreKey};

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
            || old.times != staged.times
            || old.interval_s != staged.interval_s
        {
            return Ok(false);
        }
        if let (Some(old), Some(staged)) = (&old.scans, &staged.scans) {
            if !old.iter().zip(staged).all(|(a, b)| {
                self.catalogue.scans[a.0 as usize] == copy.catalogue.scans[b.0 as usize]
            }) {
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
                    && old.fields.iter().zip(&staged.fields).all(|(a, b)| {
                        super::read::same_field(
                            &self.catalogue.fields[a.0 as usize],
                            &copy.catalogue.fields[b.0 as usize],
                        )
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
            let group = zarrs::group::Group::open(self.store.clone(), &path).map_err(storage)?;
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
    let names: Option<Vec<&str>> = metadata.dimension_names.as_ref().map(|names| {
        names
            .iter()
            .map(|name| name.as_deref().unwrap_or(""))
            .collect()
    });
    if names.as_deref() != Some(dimensions) {
        return Err(invalid(format!(
            "{path} has dimensions {names:?}, not {dimensions:?}"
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
    let key =
        StoreKey::new(format!("{}/zarr.json", path.trim_start_matches('/'))).map_err(storage)?;
    store
        .size_key(&key)
        .map(|size| size.is_some())
        .map_err(storage)
}

/// Open array `path`.
pub(crate) fn open_array<S: ReadableStorageTraits + 'static>(
    store: &Arc<S>,
    path: &str,
) -> Result<Array<S>, ObservationError> {
    Array::open(store.clone(), path).map_err(storage)
}

/// Open an optional Zarr V3 array and distinguish missing and invalid data.
pub(super) fn optional_array<S: ReadableStorageTraits + 'static>(
    store: &Arc<S>,
    path: &str,
) -> Result<Option<Array<S>>, ObservationError> {
    use zarrs::{array::ArrayCreateError, config::MetadataRetrieveVersion};

    match Array::open_opt(store.clone(), path, &MetadataRetrieveVersion::V3) {
        Ok(array) => Ok(Some(array)),
        Err(ArrayCreateError::MissingMetadata) => Ok(None),
        Err(error) => Err(storage(error)),
    }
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
    let metadata = serde_json::to_value(grid.metadata()).map_err(storage)?;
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
    if metadata.get("name").and_then(Value::as_str) == Some("regular") {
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

/// Every element of a one-dimensional `fixed_length_utf32` coordinate.
pub(crate) fn strings(
    store: &Arc<impl ReadableStorageTraits + 'static>,
    path: &str,
) -> Result<Vec<String>, ObservationError> {
    array_strings(&open_array(store, path)?)
}

/// Every string in an already opened coordinate.
pub(super) fn array_strings(
    array: &Array<impl ReadableStorageTraits + 'static>,
) -> Result<Vec<String>, ObservationError> {
    let subset = ArraySubset::new_with_shape(array.shape().to_vec());
    let values: Vec<Vec<char>> = array
        .retrieve_array_subset_opt(&subset, &super::codec_options())
        .map_err(storage)?;
    Ok(values
        .into_iter()
        .map(|chars| chars.into_iter().collect())
        .collect())
}

/// The main time or frequency axis. Its name binds the values to the cube.
pub(super) fn main_axis(
    store: &Arc<impl ReadableStorageTraits + 'static>,
    dataset: &str,
    name: &str,
) -> Result<(Vec<f64>, Map<String, Value>), ObservationError> {
    let path = format!("{dataset}/{name}");
    let mut array = open_array(store, &path)?;
    require_layout(&array, &path, "float64", &[name])?;
    let values = array
        .retrieve_array_subset_opt(&array.subset_all(), &super::codec_options())
        .map_err(storage)?;
    Ok((values, std::mem::take(array.attributes_mut())))
}

/// Every element of a numeric coordinate or small variable.
pub(crate) fn numbers<T: zarrs::array::ElementOwned>(
    store: &Arc<impl ReadableStorageTraits + 'static>,
    path: &str,
) -> Result<(Vec<T>, Map<String, Value>), ObservationError> {
    let array = open_array(store, path)?;
    let subset = ArraySubset::new_with_shape(array.shape().to_vec());
    let values = array
        .retrieve_array_subset_opt(&subset, &super::codec_options())
        .map_err(storage)?;
    Ok((values, array.attributes().clone()))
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
            let group = group
                .as_object()
                .ok_or_else(|| invalid(format!("data group {name} is not a record")))?;
            let role = |role: &str| text(group, role, name).map(str::to_string);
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
