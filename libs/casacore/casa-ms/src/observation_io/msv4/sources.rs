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
    require_layout, require_units, storage,
};
use super::read_store::ReadStore;

/// A source variable in field-major order, with its second axis named by
/// `axis`. A flat element count alone cannot distinguish a transposed array.
/// Attributes are validated before any chunk is decoded.
fn variable<T>(
    store: &Arc<ReadStore>,
    path: &str,
    name: &str,
    rows: usize,
    per_row: usize,
    axis: &str,
    check_attributes: impl FnOnce(&Map<String, Value>) -> Result<T, ObservationError>,
) -> Result<Option<(Vec<f64>, T)>, ObservationError> {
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
    rows.checked_mul(per_row)
        .ok_or_else(|| invalid(format!("{path} element count overflows addressable memory")))?;
    let checked = check_attributes(array.attributes())?;
    let values = if rows == 0 || per_row == 0 {
        Vec::new()
    } else {
        array
            .retrieve_array_subset_opt(
                &ArraySubset::new_with_shape(expected.to_vec()),
                &super::codec_options(),
            )
            .map_err(storage)?
    };
    Ok(Some((values, checked)))
}

/// Optional two-element direction label coordinate, returning `[0, 1]` when in
/// `expected` order, `[1, 0]` when swapped, or `None` when absent.
fn pair_axes(
    store: &Arc<ReadStore>,
    path: &str,
    axis_name: &str,
    expected: [&str; 2],
) -> Result<Option<[usize; 2]>, ObservationError> {
    let path = format!("{path}/{axis_name}");
    let Some(axis) = optional_array(store, &path)? else {
        return Ok(None);
    };
    require_layout(&axis, &path, "fixed_length_utf32", &[axis_name])?;
    if axis.shape() == [2] {
        let labels = array_strings(&axis)?;
        if labels == expected {
            return Ok(Some([0, 1]));
        }
        if labels == [expected[1], expected[0]] {
            return Ok(Some([1, 0]));
        }
    }
    Err(invalid(format!(
        "{path} must name {} and {} once each",
        expected[0], expected[1]
    )))
}

/// Source and phase directions share one coordinate. The frame names the
/// celestial system and the coordinate determines which component comes first.
pub(super) fn sky_axes(
    store: &Arc<ReadStore>,
    path: &str,
) -> Result<Option<[usize; 2]>, ObservationError> {
    pair_axes(store, path, "sky_dir_label", ["ra", "dec"])
}

/// Optional `ellipsoid_dir_label` order (`["lon", "lat"]` or swapped) for
/// planetodetic ephemeris sub-observer directions.
pub(super) fn ellipsoid_axes(
    store: &Arc<ReadStore>,
    path: &str,
) -> Result<Option<[usize; 2]>, ObservationError> {
    pair_axes(store, path, "ellipsoid_dir_label", ["lon", "lat"])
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
    let (centres, frame) = variable(store, path, name, rows, 2, "sky_dir_label", |attrs| {
        require_units(attrs, "rad", name)?;
        let frame = direction_frame(attrs, name)?;
        if frame != uvw_frame {
            return Err(ObservationError::Unsupported {
                what: "an MSv4 data group whose UVW frame is not its phase centres' frame",
            });
        }
        Ok(frame)
    })?
    .ok_or_else(|| invalid(format!("missing {path}/{name}")))?;
    if centres.iter().any(|value| !value.is_finite()) {
        return Err(invalid(format!(
            "{path}/{name} contains non-finite phase centre angles"
        )));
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
            let count = usize::try_from(array.shape()[0])
                .map_err(|_| invalid(format!("{label} exceeds addressable line count")))?;
            u32::try_from(count).map_err(|_| invalid(format!("{label} exceeds u32 line count")))?;
            count
        } else {
            0
        };
        rows.checked_mul(lines)
            .ok_or_else(|| invalid(format!("{path} source line table overflows memory")))?;
        let directions = variable(
            store,
            path,
            "SOURCE_DIRECTION",
            rows,
            2,
            "sky_dir_label",
            |attrs| {
                require_units(attrs, "rad", "SOURCE_DIRECTION")?;
                direction_frame(attrs, "SOURCE_DIRECTION")
            },
        )?;
        if directions
            .as_ref()
            .is_some_and(|(values, _)| values.iter().any(|v| v.is_infinite()))
        {
            return Err(invalid(format!(
                "{path}/SOURCE_DIRECTION contains infinite values"
            )));
        }
        let rest = variable(
            store,
            path,
            "LINE_REST_FREQUENCY",
            rows,
            lines,
            "line_label",
            |attrs| frequency_frame(attrs, "LINE_REST_FREQUENCY"),
        )?;
        if rest
            .as_ref()
            .is_some_and(|(values, _)| values.iter().any(|v| v.is_infinite()))
        {
            return Err(invalid(format!(
                "{path}/LINE_REST_FREQUENCY contains infinite values"
            )));
        }
        let velocities = variable(
            store,
            path,
            "LINE_SYSTEMIC_VELOCITY",
            rows,
            lines,
            "line_label",
            |attrs| require_units(attrs, "m/s", "LINE_SYSTEMIC_VELOCITY"),
        )?
        .map(|(values, ())| values);
        if velocities
            .as_ref()
            .is_some_and(|values| values.iter().any(|v| v.is_infinite()))
        {
            return Err(invalid(format!(
                "{path}/LINE_SYSTEMIC_VELOCITY contains infinite values"
            )));
        }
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
                let stated = if rows == 0 || lines == 0 {
                    Vec::new()
                } else {
                    array_strings(&array)?
                };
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
            .filter(|(longitude, latitude, _)| longitude.is_finite() && latitude.is_finite())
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
            num_lines: u32::try_from(stated).expect("checked in Stated::read"),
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

/// Whether two optional slices have equal length and element-wise match `eq`.
fn same_opt_slice<T>(a: Option<&[T]>, b: Option<&[T]>, eq: impl Fn(&T, &T) -> bool) -> bool {
    match (a, b) {
        (None, None) => true,
        (Some(a), Some(b)) => a.len() == b.len() && a.iter().zip(b).all(|(x, y)| eq(x, y)),
        _ => false,
    }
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
    a.window == b.window
        && a.num_lines == b.num_lines
        && a.transitions == b.transitions
        && direction(a) == direction(b)
        && same_opt_slice(
            a.rest_frequencies.as_deref(),
            b.rest_frequencies.as_deref(),
            |x, y| x.hz().to_bits() == y.hz().to_bits() && x.refer() == y.refer(),
        )
        && same_opt_slice(
            a.systemic_velocities.as_deref(),
            b.systemic_velocities.as_deref(),
            |x, y| x.value_m_s.to_bits() == y.value_m_s.to_bits() && x.frame == y.frame,
        )
}

#[cfg(test)]
mod tests {
    use std::fs;

    use serde_json::json;

    use super::*;

    fn write_f64_array(
        dir: &std::path::Path,
        shape: &[u64],
        dimensions: &[&str],
        attributes: Value,
        values: &[f64],
    ) {
        fs::create_dir_all(dir).expect("array directory");
        let meta = json!({
            "zarr_format": 3,
            "node_type": "array",
            "shape": shape,
            "data_type": "float64",
            "chunk_grid": {"name": "regular", "configuration": {"chunk_shape": shape}},
            "chunk_key_encoding": {"name": "default", "configuration": {"separator": "/"}},
            "fill_value": "NaN",
            "codecs": [{"name": "bytes", "configuration": {"endian": "little"}}],
            "attributes": attributes,
            "dimension_names": dimensions,
            "storage_transformers": []
        });
        fs::write(dir.join("zarr.json"), serde_json::to_vec(&meta).unwrap()).unwrap();
        let chunk_dir = dir.join("c").join("0");
        fs::create_dir_all(&chunk_dir).unwrap();
        let bytes: Vec<u8> = values.iter().flat_map(|v| v.to_le_bytes()).collect();
        fs::write(chunk_dir.join("0"), bytes).unwrap();
    }

    fn write_utf32_1d(dir: &std::path::Path, dimension: &str, labels: &[&str]) {
        fs::create_dir_all(dir).expect("label directory");
        let max_chars = labels
            .iter()
            .map(|s| s.chars().count())
            .max()
            .unwrap_or(1)
            .max(1);
        let meta = json!({
            "zarr_format": 3,
            "node_type": "array",
            "shape": [labels.len() as u64],
            "data_type": {
                "name": "fixed_length_utf32",
                "configuration": {"length_bytes": max_chars * 4}
            },
            "chunk_grid": {"name": "regular", "configuration": {"chunk_shape": [labels.len().max(1) as u64]}},
            "chunk_key_encoding": {"name": "default", "configuration": {"separator": "/"}},
            "fill_value": "",
            "codecs": [{"name": "bytes", "configuration": {"endian": "little"}}],
            "attributes": {},
            "dimension_names": [dimension],
            "storage_transformers": []
        });
        fs::write(dir.join("zarr.json"), serde_json::to_vec(&meta).unwrap()).unwrap();
        let chunk_dir = dir.join("c");
        fs::create_dir_all(&chunk_dir).unwrap();
        let mut bytes = Vec::new();
        for label in labels {
            let mut count = 0;
            for ch in label.chars() {
                bytes.extend_from_slice(&(ch as u32).to_le_bytes());
                count += 1;
            }
            for _ in count..max_chars {
                bytes.extend_from_slice(&0_u32.to_le_bytes());
            }
        }
        fs::write(chunk_dir.join("0"), bytes).unwrap();
    }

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
                variable(&store, "/field", name, 2, 2, axis, |_| Ok(())),
                Err(ObservationError::InvalidStore { .. })
            ));
            fs::write(
                path.join("zarr.json"),
                serde_json::to_vec(&metadata([1, 4], ["field_name", axis])).expect("metadata"),
            )
            .expect("wrong shape");
            assert!(matches!(
                variable(&store, "/field", name, 2, 2, axis, |_| Ok(())),
                Err(ObservationError::InvalidStore { .. })
            ));
        }
    }

    #[test]
    fn fixed_fields_rejects_non_finite_phase_centres_and_infinite_source_values() {
        let root = tempfile::tempdir().unwrap();
        let field = root.path().join("field");
        write_utf32_1d(
            &field.join("sky_dir_label"),
            "sky_dir_label",
            &["ra", "dec"],
        );
        write_f64_array(
            &field.join("FIELD_PHASE_CENTER_DIRECTION"),
            &[1, 2],
            &["field_name", "sky_dir_label"],
            json!({"units": "rad", "frame": "icrs"}),
            &[f64::NAN, 0.2],
        );
        let store = Arc::new(ReadStore::open_path(root.path()).unwrap());
        assert!(matches!(
            fixed_fields(&store, "/field", 1, WindowId(0), DirectionRef::ICRS),
            Err(ObservationError::InvalidStore { .. })
        ));

        // Finite phase centre with infinite SOURCE_DIRECTION is refused.
        write_f64_array(
            &field.join("FIELD_PHASE_CENTER_DIRECTION"),
            &[1, 2],
            &["field_name", "sky_dir_label"],
            json!({"units": "rad", "frame": "icrs"}),
            &[0.1, 0.2],
        );
        write_f64_array(
            &field.join("SOURCE_DIRECTION"),
            &[1, 2],
            &["field_name", "sky_dir_label"],
            json!({"units": "rad", "frame": "icrs"}),
            &[f64::INFINITY, 0.2],
        );
        assert!(matches!(
            fixed_fields(&store, "/field", 1, WindowId(0), DirectionRef::ICRS),
            Err(ObservationError::InvalidStore { .. })
        ));

        // NaN SOURCE_DIRECTION remains valid absent-source padding.
        write_f64_array(
            &field.join("SOURCE_DIRECTION"),
            &[1, 2],
            &["field_name", "sky_dir_label"],
            json!({"units": "rad", "frame": "icrs"}),
            &[f64::NAN, f64::NAN],
        );
        let rows: Vec<_> = fixed_fields(&store, "/field", 1, WindowId(0), DirectionRef::ICRS)
            .unwrap()
            .collect();
        assert_eq!(rows.len(), 1);
        assert!(rows[0].1.is_none());
    }

    #[test]
    fn ellipsoid_axes_supports_normal_and_swapped_labels_and_rejects_invalid() {
        let root = tempfile::tempdir().unwrap();
        let store = Arc::new(ReadStore::open_path(root.path()).unwrap());
        assert_eq!(ellipsoid_axes(&store, "/eph").unwrap(), None);

        let dir = root.path().join("eph/ellipsoid_dir_label");
        write_utf32_1d(&dir, "ellipsoid_dir_label", &["lon", "lat"]);
        assert_eq!(ellipsoid_axes(&store, "/eph").unwrap(), Some([0, 1]));

        write_utf32_1d(&dir, "ellipsoid_dir_label", &["lat", "lon"]);
        assert_eq!(ellipsoid_axes(&store, "/eph").unwrap(), Some([1, 0]));

        write_utf32_1d(&dir, "ellipsoid_dir_label", &["lon", "lon"]);
        assert!(matches!(
            ellipsoid_axes(&store, "/eph"),
            Err(ObservationError::InvalidStore { .. })
        ));
    }

    #[test]
    fn line_label_reads_shape_without_decoding_and_rejects_u32_overflow() {
        let root = tempfile::tempdir().unwrap();
        let label = root.path().join("field/line_label");
        fs::create_dir_all(&label).unwrap();
        let huge = u64::from(u32::MAX) + 1;
        let meta = json!({
            "zarr_format": 3,
            "node_type": "array",
            "shape": [huge],
            "data_type": {"name": "fixed_length_utf32", "configuration": {"length_bytes": 4}},
            "chunk_grid": {"name": "regular", "configuration": {"chunk_shape": [1]}},
            "chunk_key_encoding": {"name": "default", "configuration": {"separator": "/"}},
            "fill_value": "",
            "codecs": [{"name": "bytes", "configuration": {"endian": "little"}}],
            "attributes": {},
            "dimension_names": ["line_label"],
            "storage_transformers": []
        });
        fs::write(label.join("zarr.json"), serde_json::to_vec(&meta).unwrap()).unwrap();
        let store = Arc::new(ReadStore::open_path(root.path()).unwrap());
        assert!(matches!(
            Stated::read(&store, "/field", 1),
            Err(ObservationError::InvalidStore { .. })
        ));
    }
}
