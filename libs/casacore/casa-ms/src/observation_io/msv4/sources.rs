// SPDX-License-Identifier: LGPL-3.0-or-later
//! A `field_and_source` dataset's fixed phase centres and sources (#976).
//! Its directions share one sky coordinate. Source records also carry
//! the spectral lines for the dataset's window.
//!
//! XRADIO's converter fills them from the MSv2 `SOURCE` rows of the
//! partition's window (`SPECTRAL_WINDOW_ID` equal to it, not −1), the first
//! row of each source: `DIRECTION` as `SOURCE_DIRECTION`, `REST_FREQUENCY`
//! and `SYSVEL` as `LINE_REST_FREQUENCY` and `LINE_SYSTEMIC_VELOCITY`,
//! `TRANSITION` as the line names, each line variable padded with `NaN`
//! (and each name with an empty string) to the most lines a field's source
//! has. The schema names the names' coordinate `line_names`; XRADIO's
//! converter writes it `line_name`, which is read first.
//! A record is therefore for one window, at no time, and states nothing
//! else; its velocities are quantities in m/s without a frame, and none is
//! invented. A source is one name (XRADIO's `NAME_SOURCEID`), however many
//! datasets state it.
//!
//! The ephemeris form (`field_and_source_ephemeris`) states its lines per
//! time; they are not read, and its fields name no source.

use std::sync::Arc;

use casa_core::measures::direction::{DirectionRef, MDirection};
use casa_core::measures::frequency::{FrequencyRef, MFrequency};
use casa_observation::{
    ObservationError, SourceEntry, SourceId, SourceRecord, SourceWindow, Velocity, WindowId,
};
use serde_json::{Map, Value};
use zarrs::array::ArraySubset;

use super::metadata::{
    array_strings, direction_frame, frequency_frame, has_node, invalid, open_array, optional_array,
    require_layout, require_units, storage, strings,
};
use super::read_store::ReadStore;

type NumericSourceVariable = Option<(Vec<f64>, Map<String, Value>)>;

/// A source variable in field-major order, with its second axis named by
/// `axis`. A flat element count alone cannot distinguish a transposed array.
fn variable(
    store: &Arc<ReadStore>,
    path: &str,
    name: &str,
    rows: usize,
    per_row: usize,
    axis: &str,
) -> Result<NumericSourceVariable, ObservationError> {
    let path = format!("{path}/{name}");
    if !has_node(store, &path)? {
        return Ok(None);
    }
    let array = open_array(store, &path)?;
    require_layout(&array, &path, "float64", &["field_name", axis])?;
    let expected = [
        u64::try_from(rows).unwrap_or(u64::MAX),
        u64::try_from(per_row).unwrap_or(u64::MAX),
    ];
    if array.shape() != expected {
        return Err(invalid(format!(
            "{path} has shape {:?}, not {expected:?}",
            array.shape()
        )));
    }
    let values = array
        .retrieve_array_subset_opt(
            &ArraySubset::new_with_shape(expected.to_vec()),
            &super::codec_options(),
        )
        .map_err(storage)?;
    Ok(Some((values, array.attributes().clone())))
}

/// Source and phase directions share one coordinate. The frame names the
/// celestial system and the coordinate determines which component comes first.
pub(super) fn sky_axes(
    store: &Arc<ReadStore>,
    path: &str,
) -> Result<Option<[usize; 2]>, ObservationError> {
    let path = format!("{path}/sky_dir_label");
    let Some(axis) = optional_array(store, &path)? else {
        return Ok(None);
    };
    require_layout(&axis, &path, "fixed_length_utf32", &["sky_dir_label"])?;
    if axis.shape() == [2] {
        let labels = array_strings(&axis)?;
        if labels == ["ra", "dec"] {
            return Ok(Some([0, 1]));
        }
        if labels == ["dec", "ra"] {
            return Ok(Some([1, 0]));
        }
    }
    Err(invalid(format!("{path} must name ra and dec once each")))
}

/// Each fixed field's phase centre and its optional source record for
/// `window`, in field order. The phase centres must share the UVW frame.
pub(super) fn fixed_fields(
    store: &Arc<ReadStore>,
    path: &str,
    rows: usize,
    window: WindowId,
    uvw_frame: DirectionRef,
) -> Result<impl Iterator<Item = (MDirection, Option<SourceRecord>)>, ObservationError> {
    let name = "FIELD_PHASE_CENTER_DIRECTION";
    let (centres, attributes) = variable(store, path, name, rows, 2, "sky_dir_label")?
        .ok_or_else(|| invalid(format!("missing {path}/{name}")))?;
    require_units(&attributes, "rad", name)?;
    let frame = direction_frame(&attributes, name)?;
    if frame != uvw_frame {
        return Err(ObservationError::Unsupported {
            what: "an MSv4 data group whose UVW frame is not its phase centres' frame",
        });
    }
    let axes @ [ra, dec] =
        sky_axes(store, path)?.ok_or_else(|| invalid(format!("missing {path}/sky_dir_label")))?;
    let stated = Stated::read(store, path, rows)?;
    Ok((0..rows).map(move |row| {
        let phase = MDirection::from_angles(centres[2 * row + ra], centres[2 * row + dec], frame);
        (phase, stated.record(row, window, axes))
    }))
}

/// What a `field_and_source` dataset states of its fields' sources, each
/// variable flattened field by field (by line within a field).
struct Stated {
    lines: usize,
    directions: Option<(Vec<f64>, DirectionRef)>,
    rest: Option<(Vec<f64>, FrequencyRef)>,
    velocities: Option<Vec<f64>>,
    names: Option<Vec<String>>,
}

impl Stated {
    /// The source variables of the dataset at `path`, of `rows` fields.
    fn read(store: &Arc<ReadStore>, path: &str, rows: usize) -> Result<Self, ObservationError> {
        let label = format!("{path}/line_label");
        let lines = if has_node(store, &label)? {
            let array = open_array(store, &label)?;
            require_layout(&array, &label, "fixed_length_utf32", &["line_label"])?;
            if array.shape().len() != 1 {
                return Err(invalid(format!("{label} is not one-dimensional")));
            }
            strings(store, &label)?.len()
        } else {
            0
        };
        let directions = variable(store, path, "SOURCE_DIRECTION", rows, 2, "sky_dir_label")?
            .map(|(values, attributes)| {
                require_units(&attributes, "rad", "SOURCE_DIRECTION")?;
                Ok::<_, ObservationError>((
                    values,
                    direction_frame(&attributes, "SOURCE_DIRECTION")?,
                ))
            })
            .transpose()?;
        let rest = variable(
            store,
            path,
            "LINE_REST_FREQUENCY",
            rows,
            lines,
            "line_label",
        )?
        .map(|(values, attributes)| {
            Ok::<_, ObservationError>((
                values,
                frequency_frame(&attributes, "LINE_REST_FREQUENCY")?,
            ))
        })
        .transpose()?;
        let velocities = variable(
            store,
            path,
            "LINE_SYSTEMIC_VELOCITY",
            rows,
            lines,
            "line_label",
        )?
        .map(|(values, attributes)| {
            require_units(&attributes, "m/s", "LINE_SYSTEMIC_VELOCITY")?;
            Ok::<_, ObservationError>(values)
        })
        .transpose()?;
        let mut names = None;
        for coordinate in ["line_name", "line_names"] {
            let coordinate = format!("{path}/{coordinate}");
            if names.is_none() && has_node(store, &coordinate)? {
                let array = open_array(store, &coordinate)?;
                require_layout(
                    &array,
                    &coordinate,
                    "fixed_length_utf32",
                    &["field_name", "line_label"],
                )?;
                let expected = [
                    u64::try_from(rows).unwrap_or(u64::MAX),
                    u64::try_from(lines).unwrap_or(u64::MAX),
                ];
                if array.shape() != expected {
                    return Err(invalid(format!(
                        "{coordinate} has shape {:?}, not {expected:?}",
                        array.shape()
                    )));
                }
                let stated = strings(store, &coordinate)?;
                names = Some(stated);
            }
        }
        Ok(Self {
            lines,
            directions,
            rest,
            velocities,
            names,
        })
    }

    /// How many of field `row`'s lines are stated: a line is when any of
    /// its variables is, since XRADIO pads a source's lines to the
    /// dataset's most with `NaN` and `""`.
    fn stated_lines(&self, row: usize) -> usize {
        let at = |index: usize| row * self.lines + index;
        (0..self.lines)
            .rev()
            .find(|index| {
                self.rest
                    .as_ref()
                    .is_some_and(|(values, _)| !values[at(*index)].is_nan())
                    || self
                        .velocities
                        .as_ref()
                        .is_some_and(|values| !values[at(*index)].is_nan())
                    || self
                        .names
                        .as_ref()
                        .is_some_and(|names| !names[at(*index)].is_empty())
            })
            .map_or(0, |last| last + 1)
    }

    /// Field `row`'s record for `window`, or `None` when nothing of its
    /// source is stated.
    fn record(&self, row: usize, window: WindowId, [ra, dec]: [usize; 2]) -> Option<SourceRecord> {
        let stated = self.stated_lines(row);
        let direction = self
            .directions
            .as_ref()
            .map(|(values, frame)| (values[2 * row + ra], values[2 * row + dec], *frame))
            .filter(|(longitude, latitude, _)| !longitude.is_nan() && !latitude.is_nan())
            .map(|(longitude, latitude, frame)| {
                MDirection::from_angles(longitude, latitude, frame)
            });
        if direction.is_none() && stated == 0 {
            return None;
        }
        let lines = row * self.lines..row * self.lines + stated;
        let has_lines = stated > 0;
        Some(SourceRecord {
            model: None,
            window: SourceWindow::Window(window),
            time: None,
            interval_s: None,
            code: None,
            calibration_group: None,
            direction,
            proper_motion_rad_s: None,
            position: None,
            pulsar_id: None,
            num_lines: u32::try_from(stated).expect("few lines"),
            transitions: self
                .names
                .as_ref()
                .filter(|_| has_lines)
                .map(|names| names[lines.clone()].to_vec()),
            rest_frequencies: self
                .rest
                .as_ref()
                .filter(|_| has_lines)
                .map(|(values, frame)| {
                    values[lines.clone()]
                        .iter()
                        .map(|hz| MFrequency::new(*hz, *frame))
                        .collect()
                }),
            systemic_velocities: self
                .velocities
                .as_ref()
                .filter(|_| has_lines)
                .map(|values| {
                    values[lines.clone()]
                        .iter()
                        .map(|value| Velocity {
                            value_m_s: *value,
                            frame: None,
                        })
                        .collect()
                }),
        })
    }
}

/// The source named `name` in `sources`, added if new, with `record` added
/// to its records unless it holds the same already (each dataset of one
/// window states its sources again).
pub(super) fn add(
    sources: &mut Vec<SourceEntry>,
    name: &str,
    record: Option<SourceRecord>,
) -> SourceId {
    let index = sources
        .iter()
        .position(|source| source.name == name)
        .unwrap_or_else(|| {
            sources.push(SourceEntry {
                name: name.to_string(),
                records: Vec::new(),
            });
            sources.len() - 1
        });
    if let Some(record) = record {
        let records = &mut sources[index].records;
        if !records.iter().any(|known| same_record(known, &record)) {
            records.push(record);
        }
    }
    SourceId(u32::try_from(index).expect("few sources"))
}

/// Whether two records of an MSv4 state the same: their window, direction
/// and lines, bit for bit (what [`fixed_fields`] reads).
fn same_record(a: &SourceRecord, b: &SourceRecord) -> bool {
    let direction = |record: &SourceRecord| {
        record.direction.as_ref().map(|direction| {
            let (longitude, latitude) = direction.as_angles();
            (longitude.to_bits(), latitude.to_bits(), direction.refer())
        })
    };
    let rest = |record: &SourceRecord| {
        record.rest_frequencies.as_ref().map(|lines| {
            lines
                .iter()
                .map(|line| (line.hz().to_bits(), line.refer()))
                .collect::<Vec<_>>()
        })
    };
    let velocities = |record: &SourceRecord| {
        record.systemic_velocities.as_ref().map(|lines| {
            lines
                .iter()
                .map(|line| (line.value_m_s.to_bits(), line.frame))
                .collect::<Vec<_>>()
        })
    };
    a.window == b.window
        && a.num_lines == b.num_lines
        && a.transitions == b.transitions
        && direction(a) == direction(b)
        && rest(a) == rest(b)
        && velocities(a) == velocities(b)
}

#[cfg(test)]
mod tests {
    use std::fs;

    use serde_json::json;

    use super::*;

    /// Two fields have the same flattened element count after transposition;
    /// their values must still be refused before field-major interpretation.
    #[test]
    fn source_variables_require_field_major_axes_and_shape() {
        let root = tempfile::tempdir().expect("root");
        let store = Arc::new(ReadStore::open_path(root.path()).expect("store"));
        for (name, axis) in [
            ("SOURCE_DIRECTION", "sky_dir_label"),
            ("LINE_REST_FREQUENCY", "line_label"),
            ("LINE_SYSTEMIC_VELOCITY", "line_label"),
        ] {
            let path = root.path().join("field").join(name);
            fs::create_dir_all(&path).expect("array directory");
            let metadata = |shape: [u64; 2], dimensions: [&str; 2]| {
                json!({
                    "zarr_format": 3,
                    "node_type": "array",
                    "shape": shape,
                    "data_type": "float64",
                    "chunk_grid": {"name": "regular", "configuration": {"chunk_shape": shape}},
                    "chunk_key_encoding": {"name": "default", "configuration": {"separator": "/"}},
                    "fill_value": "NaN",
                    "codecs": [{"name": "bytes", "configuration": {"endian": "little"}}],
                    "attributes": {},
                    "dimension_names": dimensions,
                    "storage_transformers": []
                })
            };
            fs::write(
                path.join("zarr.json"),
                serde_json::to_vec(&metadata([2, 2], [axis, "field_name"])).expect("metadata"),
            )
            .expect("transposed array");
            assert!(matches!(
                variable(&store, "/field", name, 2, 2, axis),
                Err(ObservationError::InvalidStore { .. })
            ));
            fs::write(
                path.join("zarr.json"),
                serde_json::to_vec(&metadata([1, 4], ["field_name", axis])).expect("metadata"),
            )
            .expect("wrong shape");
            assert!(matches!(
                variable(&store, "/field", name, 2, 2, axis),
                Err(ObservationError::InvalidStore { .. })
            ));
        }
    }
}
