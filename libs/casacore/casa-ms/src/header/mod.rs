// SPDX-License-Identifier: LGPL-3.0-or-later
//! MeasurementSet metadata header inspection and updates (`vishead`).

use std::collections::BTreeMap;
use std::path::Path;

use casa_core::quanta::format::{ANGLE, TIME, YMD, format_angle, format_time};
use casa_core::quanta::{Quantity, Unit};
use casa_core::{ArrayValue, PrimitiveType, RecordValue, ScalarValue, Value};
use casa_tables::{ArrayShapeContract, ColumnType, Table, TableOptions, TableWriteLock};

use crate::ms::measurement_set_table_options;
use crate::{MeasurementSet, MsError, MsResult, SubtableId};

/// Subtable and column mapping for a CASA `vishead` keyword.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VisHeadKeywordSpec {
    /// Public CASA keyword name (e.g. `"field"`, `"telescope"`).
    pub keyword: &'static str,
    /// Target subtable containing the column.
    pub subtable: SubtableId,
    /// Column name within `subtable`.
    pub column: &'static str,
}

/// All 14 standard CASA `vishead` keyword mappings.
pub const VISHEAD_KEYWORDS: [VisHeadKeywordSpec; 14] = [
    VisHeadKeywordSpec {
        keyword: "cal_grp",
        subtable: SubtableId::Source,
        column: "CALIBRATION_GROUP",
    },
    VisHeadKeywordSpec {
        keyword: "field",
        subtable: SubtableId::Field,
        column: "NAME",
    },
    VisHeadKeywordSpec {
        keyword: "fld_code",
        subtable: SubtableId::Field,
        column: "CODE",
    },
    VisHeadKeywordSpec {
        keyword: "freq_group_name",
        subtable: SubtableId::SpectralWindow,
        column: "FREQ_GROUP_NAME",
    },
    VisHeadKeywordSpec {
        keyword: "log",
        subtable: SubtableId::Observation,
        column: "LOG",
    },
    VisHeadKeywordSpec {
        keyword: "observer",
        subtable: SubtableId::Observation,
        column: "OBSERVER",
    },
    VisHeadKeywordSpec {
        keyword: "project",
        subtable: SubtableId::Observation,
        column: "PROJECT",
    },
    VisHeadKeywordSpec {
        keyword: "ptcs",
        subtable: SubtableId::Field,
        column: "PHASE_DIR",
    },
    VisHeadKeywordSpec {
        keyword: "release_date",
        subtable: SubtableId::Observation,
        column: "RELEASE_DATE",
    },
    VisHeadKeywordSpec {
        keyword: "schedule",
        subtable: SubtableId::Observation,
        column: "SCHEDULE",
    },
    VisHeadKeywordSpec {
        keyword: "schedule_type",
        subtable: SubtableId::Observation,
        column: "SCHEDULE_TYPE",
    },
    VisHeadKeywordSpec {
        keyword: "source_name",
        subtable: SubtableId::Source,
        column: "NAME",
    },
    VisHeadKeywordSpec {
        keyword: "spw_name",
        subtable: SubtableId::SpectralWindow,
        column: "NAME",
    },
    VisHeadKeywordSpec {
        keyword: "telescope",
        subtable: SubtableId::Observation,
        column: "TELESCOPE_NAME",
    },
];

/// Look up the subtable/column specification for a `vishead` keyword.
pub fn vishead_keyword_spec(keyword: &str) -> Option<VisHeadKeywordSpec> {
    VISHEAD_KEYWORDS
        .iter()
        .copied()
        .find(|spec| spec.keyword == keyword)
}

/// Value returned by [`vishead_get`] and [`vishead_list`].
#[derive(Debug, Clone, PartialEq)]
pub enum VisHeadValue {
    /// A single row's cell value (returned when `hdindex` is specified).
    Cell(Value),
    /// A full scalar column vector (returned when `hdindex` is omitted on a scalar column).
    ScalarColumn(Vec<ScalarValue>),
    /// A full fixed-shape array column (returned as `[shape..., nrows]` rows).
    ArrayColumn(Vec<ArrayValue>),
    /// A variable-shaped array column keyed `"r1"`, `"r2"`, ..., `"rN"`.
    ///
    /// Defined cells hold their cell-shaped array (without a trailing row
    /// axis); undefined cells are `None`.
    VarRows(Vec<(String, Option<ArrayValue>)>),
}

/// One `(value, colkeywords)` tuple returned by `vishead(mode='get'|'list')`.
#[derive(Debug, Clone)]
pub struct VisHeadEntry {
    /// Keyword name.
    pub keyword: String,
    /// Value read from the subtable column or cell.
    pub value: VisHeadValue,
    /// Column keywords (`MEASINFO`, `QuantumUnits`, etc.).
    pub column_keywords: RecordValue,
    /// Formatted summary digest string for `mode='list'`.
    pub display: String,
}

/// Output of `vishead(mode='list')`.
#[derive(Debug, Clone, Default)]
pub struct VisHeadListResult {
    /// Resolved header entries keyed by keyword name (preserving sorted order).
    pub entries: BTreeMap<String, VisHeadEntry>,
    /// Ordered log lines (`"<key>: <digest>"` or `"<key>: <undefined>"`).
    pub info_lines: Vec<String>,
    /// Warnings for unrecognized keyword names.
    pub warnings: Vec<String>,
}

/// Input value accepted by [`vishead_put`].
#[derive(Debug, Clone)]
pub enum VisHeadPutValue {
    /// Single scalar value (allowed when `hdindex` is given, or when the target
    /// column has 1 row or broadcasts).
    Scalar(ScalarValue),
    /// Full column of scalar values matching `table.row_count()`.
    ScalarColumn(Vec<ScalarValue>),
}

/// Read one `vishead` keyword (or a single cell at `hdindex`) from `ms`.
///
/// # Errors
/// Returns an error if `hdkey` is unrecognized, the subtable/column is missing,
/// `hdindex` is out of range, or a cell cannot be decoded.
pub fn vishead_get(
    ms: &MeasurementSet,
    hdkey: &str,
    hdindex: Option<usize>,
) -> MsResult<VisHeadEntry> {
    let spec = lookup_vishead_spec(hdkey)?;
    let table = ms
        .subtable(spec.subtable)
        .ok_or_else(|| MsError::MissingSubtable(spec.subtable.name().to_string()))?;
    read_keyword_entry(table, spec, hdindex)
}

/// Read one `vishead` keyword (or a single cell at `hdindex`) directly from
/// `ms_path` without opening unrelated subtables.
///
/// # Errors
/// Returns an error if `ms_path` is unreadable, `hdkey` is unrecognized, the
/// subtable/column is missing, `hdindex` is out of range, or a cell cannot be
/// decoded.
pub fn vishead_get_path(
    ms_path: &Path,
    hdkey: &str,
    hdindex: Option<usize>,
) -> MsResult<VisHeadEntry> {
    let spec = lookup_vishead_spec(hdkey)?;
    let subtable_paths = MeasurementSet::linked_subtable_paths_at(ms_path, spec.subtable, false)?;
    if subtable_paths.len() != 1 {
        let ms = MeasurementSet::open(ms_path)?;
        return vishead_get(&ms, hdkey, hdindex);
    }
    let table = Table::open(TableOptions::new(&subtable_paths[0]))?;
    read_keyword_entry(&table, spec, hdindex)
}

/// List metadata keywords on `ms` for `vishead(mode='list')`.
///
/// When `listitems` is empty, all 14 standard keywords are inspected in
/// alphabetical order, matching CASA.
///
/// # Errors
/// Returns an error if an existing keyword column fails to read.
pub fn vishead_list(ms: &MeasurementSet, listitems: &[String]) -> MsResult<VisHeadListResult> {
    let requested = requested_listitems(listitems);
    vishead_list_with(&requested, |id| Ok(ms.subtable(id)))
}

/// List metadata keywords directly from `ms_path` for `vishead(mode='list')`,
/// opening only the subtables referenced by `listitems`.
///
/// # Errors
/// Returns an error if `ms_path` or a referenced subtable is unreadable, or an
/// existing keyword column fails to read.
pub fn vishead_list_path(ms_path: &Path, listitems: &[String]) -> MsResult<VisHeadListResult> {
    let requested = requested_listitems(listitems);
    let mut needed_ids = Vec::new();
    for key in &requested {
        if let Some(spec) = vishead_keyword_spec(key)
            && !needed_ids.contains(&spec.subtable)
        {
            needed_ids.push(spec.subtable);
        }
    }
    let linked = MeasurementSet::linked_subtables_at(ms_path, &needed_ids, false)?;
    if linked.values().any(|paths| paths.len() > 1) {
        let ms = MeasurementSet::open(ms_path)?;
        return vishead_list(&ms, listitems);
    }
    let mut opened = std::collections::HashMap::with_capacity(linked.len());
    for (id, paths) in linked {
        if let Some(path) = paths.into_iter().next() {
            opened.insert(id, Table::open(TableOptions::new(path))?);
        }
    }
    vishead_list_with(&requested, |id| Ok(opened.get(&id)))
}

fn lookup_vishead_spec(hdkey: &str) -> MsResult<VisHeadKeywordSpec> {
    vishead_keyword_spec(hdkey).ok_or_else(|| {
        let valid: Vec<_> = VISHEAD_KEYWORDS.iter().map(|s| s.keyword).collect();
        MsError::InvalidInput(format!(
            "hdkey {hdkey} is not a recognized keyword. Your options are {valid:?}"
        ))
    })
}

fn requested_listitems(listitems: &[String]) -> Vec<String> {
    if listitems.is_empty() {
        let mut all: Vec<String> = VISHEAD_KEYWORDS
            .iter()
            .map(|spec| spec.keyword.to_string())
            .collect();
        all.sort();
        all
    } else {
        listitems.to_vec()
    }
}

fn vishead_list_with<'a>(
    requested: &[String],
    mut get_subtable: impl FnMut(SubtableId) -> MsResult<Option<&'a Table>>,
) -> MsResult<VisHeadListResult> {
    let mut result = VisHeadListResult::default();
    for key in requested {
        let Some(spec) = vishead_keyword_spec(key) else {
            result.warnings.push(format!("Unrecognized item: {key}"));
            continue;
        };
        let Some(table) = get_subtable(spec.subtable)? else {
            result.info_lines.push(format!("{key}: <undefined>"));
            continue;
        };
        if !table
            .schema()
            .is_some_and(|schema| schema.contains_column(spec.column))
        {
            result.info_lines.push(format!("{key}: <undefined>"));
            continue;
        }
        let entry = read_keyword_entry(table, spec, None)?;
        result.info_lines.push(format!("{key}: {}", entry.display));
        result.entries.insert(key.clone(), entry);
    }
    Ok(result)
}

/// Update one `vishead` keyword (or single cell at `hdindex`) in place on `ms_path`.
///
/// # Errors
/// Returns an error if `hdkey` is unrecognized, the column is variably sized,
/// `hdindex` is out of range, the value type/length does not match the column,
/// or the subtable cannot be locked and saved.
pub fn vishead_put(
    ms_path: &Path,
    hdkey: &str,
    hdindex: Option<usize>,
    hdvalue: &VisHeadPutValue,
) -> MsResult<()> {
    let spec = lookup_vishead_spec(hdkey)?;
    let subtable_paths = MeasurementSet::linked_subtable_paths_at(ms_path, spec.subtable, true)?;
    if subtable_paths.len() != 1 {
        return Err(MsError::InvalidInput(format!(
            "vishead put requires a single plain {} subtable",
            spec.subtable.name()
        )));
    }
    let subtable_path = &subtable_paths[0];

    let mut lock = TableWriteLock::acquire_to_reread(subtable_path, 0)?;
    let res = mutate_subtable_under_lock(subtable_path, spec, hdindex, hdvalue, &mut lock);
    let released = lock.release();
    res?;
    released?;
    Ok(())
}

fn mutate_subtable_under_lock(
    subtable_path: &Path,
    spec: VisHeadKeywordSpec,
    hdindex: Option<usize>,
    hdvalue: &VisHeadPutValue,
    lock: &mut TableWriteLock,
) -> MsResult<()> {
    let mut table = lock.open_table(TableOptions::new(subtable_path))?;
    let schema = table.schema().ok_or_else(|| {
        MsError::InvalidInput(format!("subtable {} has no schema", spec.subtable.name()))
    })?;
    let col_schema = schema.column(spec.column).ok_or_else(|| {
        MsError::InvalidInput(format!(
            "column {} missing from {}",
            spec.column,
            spec.subtable.name()
        ))
    })?;
    if !matches!(col_schema.column_type(), ColumnType::Scalar) {
        return Err(MsError::InvalidInput(
            "vishead does not yet read/write variably sized columns".to_string(),
        ));
    }
    let target_type = col_schema.data_type().ok_or_else(|| {
        MsError::InvalidInput(format!("column {} has no primitive data type", spec.column))
    })?;
    let row_count = table.row_count();

    if row_count == 0 {
        return match (hdindex, hdvalue) {
            (Some(row), VisHeadPutValue::Scalar(_)) => Err(MsError::InvalidIndex {
                index: row,
                max: 0,
                context: format!("{}.{}", spec.subtable.name(), spec.column),
            }),
            (Some(_), VisHeadPutValue::ScalarColumn(_)) => Err(MsError::InvalidInput(
                "vishead put with hdindex requires a scalar value".to_string(),
            )),
            (None, VisHeadPutValue::Scalar(scalar)) => {
                coerce_scalar(scalar, target_type, spec)?;
                Ok(())
            }
            (None, VisHeadPutValue::ScalarColumn(values)) if values.is_empty() => Ok(()),
            (None, VisHeadPutValue::ScalarColumn(values)) => Err(MsError::InvalidInput(format!(
                "vishead put for {}.{}: expected 0 values, got {}",
                spec.subtable.name(),
                spec.column,
                values.len()
            ))),
        };
    }

    let current = table.column_accessor(spec.column)?.scalar_cells_owned()?;
    let (changed_rows, replacement_values) =
        build_put_replacement(&current, spec, target_type, hdindex, hdvalue)?;

    if changed_rows.is_empty() {
        return Ok(());
    }

    let columns = BTreeMap::from([(spec.column.to_string(), replacement_values)]);
    if let Ok(mut edit) = table.prepare_column_replacement(&columns, None, lock) {
        if let Err(error) = edit.publish().and_then(|()| edit.synchronize()) {
            if let Err(restore_err) = edit.restore() {
                return Err(MsError::InvalidInput(format!(
                    "vishead put failed ({error}); rollback also failed ({restore_err})"
                )));
            }
            return Err(error.into());
        }
        return Ok(());
    }

    let replacement = columns.get(spec.column).expect("replacement values");
    for &row in &changed_rows {
        if let Some(val) = replacement[row].clone() {
            table.cell_accessor_mut(row, spec.column)?.set(val)?;
        }
    }
    lock.record_write();
    table
        .prepare_write()
        .using_write_lock(Some(lock))
        .save(measurement_set_table_options(subtable_path))?;
    Ok(())
}

fn broadcast_replacement(
    current: &[Option<ScalarValue>],
    scalar: &ScalarValue,
    target_type: PrimitiveType,
    spec: VisHeadKeywordSpec,
) -> MsResult<(Vec<usize>, Vec<Option<Value>>)> {
    let coerced = coerce_scalar(scalar, target_type, spec)?;
    let changed: Vec<usize> = current
        .iter()
        .enumerate()
        .filter_map(|(row, cell)| (cell.as_ref() != Some(&coerced)).then_some(row))
        .collect();
    let full = vec![Some(Value::Scalar(coerced)); current.len()];
    Ok((changed, full))
}

fn build_put_replacement(
    current: &[Option<ScalarValue>],
    spec: VisHeadKeywordSpec,
    target_type: PrimitiveType,
    hdindex: Option<usize>,
    hdvalue: &VisHeadPutValue,
) -> MsResult<(Vec<usize>, Vec<Option<Value>>)> {
    let row_count = current.len();
    match (hdindex, hdvalue) {
        (Some(row), VisHeadPutValue::Scalar(scalar)) => {
            if row >= row_count {
                return Err(MsError::InvalidIndex {
                    index: row,
                    max: row_count,
                    context: format!("{}.{}", spec.subtable.name(), spec.column),
                });
            }
            let coerced = coerce_scalar(scalar, target_type, spec)?;
            if current[row].as_ref() == Some(&coerced) {
                return Ok((Vec::new(), Vec::new()));
            }
            let mut full = current
                .iter()
                .map(|cell| cell.clone().map(Value::Scalar))
                .collect::<Vec<_>>();
            full[row] = Some(Value::Scalar(coerced));
            Ok((vec![row], full))
        }
        (None, VisHeadPutValue::Scalar(scalar)) => {
            broadcast_replacement(current, scalar, target_type, spec)
        }
        (None, VisHeadPutValue::ScalarColumn(values)) if values.len() == 1 && row_count > 1 => {
            broadcast_replacement(current, &values[0], target_type, spec)
        }
        (None, VisHeadPutValue::ScalarColumn(values)) if values.len() != row_count => {
            Err(MsError::InvalidInput(format!(
                "vishead put for {}.{}: expected {} values, got {}",
                spec.subtable.name(),
                spec.column,
                row_count,
                values.len()
            )))
        }
        (None, VisHeadPutValue::ScalarColumn(values)) => {
            let coerced_vals = values
                .iter()
                .map(|scalar| coerce_scalar(scalar, target_type, spec))
                .collect::<MsResult<Vec<_>>>()?;
            let changed: Vec<usize> = current
                .iter()
                .zip(&coerced_vals)
                .enumerate()
                .filter_map(|(row, (old, new))| (old.as_ref() != Some(new)).then_some(row))
                .collect();
            let full = coerced_vals
                .into_iter()
                .map(|v| Some(Value::Scalar(v)))
                .collect();
            Ok((changed, full))
        }
        (Some(_), VisHeadPutValue::ScalarColumn(_)) => Err(MsError::InvalidInput(
            "vishead put with hdindex requires a scalar value".to_string(),
        )),
    }
}

fn read_keyword_entry(
    table: &Table,
    spec: VisHeadKeywordSpec,
    hdindex: Option<usize>,
) -> MsResult<VisHeadEntry> {
    let schema = table.schema().ok_or_else(|| {
        MsError::InvalidInput(format!("subtable {} has no schema", spec.subtable.name()))
    })?;
    let col_schema = schema.column(spec.column).ok_or_else(|| {
        MsError::InvalidInput(format!(
            "column {} missing from {}",
            spec.column,
            spec.subtable.name()
        ))
    })?;
    let column_keywords = table
        .column_keywords(spec.column)
        .cloned()
        .unwrap_or_default();
    let row_count = table.row_count();

    let value = if let Some(row) = hdindex {
        if row >= row_count {
            return Err(MsError::InvalidIndex {
                index: row,
                max: row_count,
                context: format!("{}.{}", spec.subtable.name(), spec.column),
            });
        }
        let val = if matches!(col_schema.column_type(), ColumnType::Scalar)
            && !col_schema.options().undefined
        {
            table
                .column_accessor(spec.column)?
                .scalar_cells_owned_for_rows(&[row])?
                .pop()
                .flatten()
                .map(Value::Scalar)
        } else {
            table.cell_accessor(row, spec.column)?.value()?.cloned()
        }
        .ok_or_else(|| {
            MsError::InvalidInput(format!(
                "cell {}.{}[{row}] is undefined",
                spec.subtable.name(),
                spec.column
            ))
        })?;
        VisHeadValue::Cell(val)
    } else if matches!(col_schema.column_type(), ColumnType::Scalar) {
        let cells = table.column_accessor(spec.column)?.scalar_cells_owned()?;
        let mut scalars = Vec::with_capacity(row_count);
        for (row, cell) in cells.into_iter().enumerate() {
            let scalar = cell.ok_or_else(|| {
                MsError::InvalidInput(format!(
                    "cell {}.{}[{row}] is undefined",
                    spec.subtable.name(),
                    spec.column
                ))
            })?;
            scalars.push(scalar);
        }
        VisHeadValue::ScalarColumn(scalars)
    } else if is_variable_array_column(col_schema) {
        let rows = if row_count == 0 {
            Vec::new()
        } else {
            let row_indices: Vec<usize> = (0..row_count).collect();
            table
                .column_accessor(spec.column)?
                .array_cells_owned_uncached(&row_indices)?
                .into_iter()
                .enumerate()
                .map(|(row, arr)| (format!("r{}", row + 1), arr))
                .collect()
        };
        VisHeadValue::VarRows(rows)
    } else {
        let mut arrays = Vec::with_capacity(row_count);
        for row in 0..row_count {
            let arr = table.cell_accessor(row, spec.column)?.array()?.clone();
            arrays.push(arr);
        }
        VisHeadValue::ArrayColumn(arrays)
    };

    let display = format_digest(spec.keyword, &value, &column_keywords);
    Ok(VisHeadEntry {
        keyword: spec.keyword.to_string(),
        value,
        column_keywords,
        display,
    })
}

fn is_variable_array_column(col: &casa_tables::ColumnSchema) -> bool {
    matches!(
        col.column_type(),
        ColumnType::Array(ArrayShapeContract::Variable { .. })
    )
}

fn coerce_scalar(
    value: &ScalarValue,
    target: PrimitiveType,
    spec: VisHeadKeywordSpec,
) -> MsResult<ScalarValue> {
    match (target, value) {
        (PrimitiveType::String, ScalarValue::String(s)) => Ok(ScalarValue::String(s.clone())),
        (PrimitiveType::Int32, ScalarValue::Int32(v)) => Ok(ScalarValue::Int32(*v)),
        (PrimitiveType::Int32, ScalarValue::Int64(v)) => i32::try_from(*v)
            .map(ScalarValue::Int32)
            .map_err(|_| MsError::InvalidInput(format!("Int64 {v} overflows Int32"))),
        (PrimitiveType::Int32, ScalarValue::Float64(v)) if v.is_finite() => {
            if !(f64::from(i32::MIN)..=f64::from(i32::MAX)).contains(v) {
                return Err(MsError::InvalidInput(format!(
                    "Float64 {v} overflows Int32"
                )));
            }
            Ok(ScalarValue::Int32(*v as i32))
        }
        (PrimitiveType::Int32, ScalarValue::Float32(v)) if v.is_finite() => {
            let wide = f64::from(*v);
            if !(f64::from(i32::MIN)..=f64::from(i32::MAX)).contains(&wide) {
                return Err(MsError::InvalidInput(format!(
                    "Float32 {v} overflows Int32"
                )));
            }
            Ok(ScalarValue::Int32(wide as i32))
        }
        (PrimitiveType::Float64, ScalarValue::Float64(v)) => Ok(ScalarValue::Float64(*v)),
        (PrimitiveType::Float64, ScalarValue::Float32(v)) => {
            Ok(ScalarValue::Float64(f64::from(*v)))
        }
        (PrimitiveType::Float64, ScalarValue::Int32(v)) => Ok(ScalarValue::Float64(f64::from(*v))),
        (PrimitiveType::Float64, ScalarValue::Int64(v)) => Ok(ScalarValue::Float64(*v as f64)),
        (PrimitiveType::Bool, ScalarValue::Bool(v)) => Ok(ScalarValue::Bool(*v)),
        _ => Err(MsError::ColumnTypeMismatch {
            column: spec.column.into(),
            table: spec.subtable.name().into(),
            expected: format!("{target:?}"),
            found: format!("{:?}", value.primitive_type()),
        }),
    }
}

/// Safe finite MJD-day magnitude within `casa_core::quanta::format::format_time`'s `i64` arithmetic.
const MAX_CALENDAR_MJD_DAYS: f64 = 1.0e12;

fn phase_dir_pair(array: &ndarray::ArrayD<f64>) -> Option<(f64, f64)> {
    match array.shape() {
        [rows, cols] if *rows >= 2 && *cols >= 1 => Some((array[[0, 0]], array[[1, 0]])),
        [n] if *n >= 2 => Some((array[[0]], array[[1]])),
        shape if shape.len() > 2 && shape[0] >= 2 && shape[1..].iter().all(|&dim| dim >= 1) => {
            let ra_idx = vec![0; shape.len()];
            let mut dec_idx = vec![0; shape.len()];
            dec_idx[0] = 1;
            Some((array[ra_idx.as_slice()], array[dec_idx.as_slice()]))
        }
        _ => None,
    }
}

fn format_digest(keyword: &str, value: &VisHeadValue, colkw: &RecordValue) -> String {
    if keyword == "ptcs"
        && let VisHeadValue::VarRows(rows) = value
    {
        let refer = measinfo_ref(colkw).unwrap_or("UNKNOWN");
        let (u0, u1) = angle_units(colkw);
        let formatted: Vec<String> = rows
            .iter()
            .filter_map(|(_, cell)| match cell {
                Some(ArrayValue::Float64(a)) => {
                    let (ra_raw, dec_raw) = phase_dir_pair(a)?;
                    let ra = to_radians(ra_raw, u0).unwrap_or(0.0);
                    let dec = to_radians(dec_raw, u1).unwrap_or(0.0);
                    if !ra.is_finite() || !dec.is_finite() {
                        return Some(format!("{refer} {ra} {dec}"));
                    }
                    Some(format!(
                        "{refer} {} {}",
                        format_angle(ra, TIME, 9),
                        format_angle(dec, ANGLE, 9)
                    ))
                }
                _ => None,
            })
            .collect();
        return format!("{formatted:?}");
    }
    if keyword == "release_date"
        && let VisHeadValue::ScalarColumn(vals) = value
        && let Some(ScalarValue::Float64(sec)) = vals.first()
    {
        let days =
            to_days(*sec, first_quantum_unit(colkw).unwrap_or("s")).unwrap_or(*sec / 86_400.0);
        if !days.is_finite() || days.abs() > MAX_CALENDAR_MJD_DAYS {
            return format!("{sec}");
        }
        return format_time(days, YMD, 0);
    }
    let body = match value {
        VisHeadValue::Cell(v) => format!("{v:?}"),
        VisHeadValue::ScalarColumn(v) => format!(
            "[{}]",
            v.iter()
                .map(format_scalar_compact)
                .collect::<Vec<_>>()
                .join(", ")
        ),
        VisHeadValue::ArrayColumn(v) => format!("{v:?}"),
        VisHeadValue::VarRows(rows) => match rows.iter().find(|(k, _)| k == "r1") {
            Some((_, Some(first))) => format!("{first:?}"),
            Some((_, None)) => "False".to_string(),
            None => "{}".to_string(),
        },
    };
    if colkw.is_empty() {
        body
    } else {
        format!("{body} {colkw:?}")
    }
}

fn measinfo_ref(colkw: &RecordValue) -> Option<&str> {
    let Value::Record(rec) = colkw.get("MEASINFO")? else {
        return None;
    };
    let Value::Scalar(ScalarValue::String(refer)) = rec.get("Ref")? else {
        return None;
    };
    Some(refer.as_str())
}

fn angle_units(colkw: &RecordValue) -> (&str, &str) {
    if let Some(Value::Array(ArrayValue::String(units))) = colkw.get("QuantumUnits") {
        let mut it = units.iter().map(String::as_str);
        let u0 = it.next().unwrap_or("rad");
        let u1 = it.next().unwrap_or(u0);
        (u0, u1)
    } else {
        ("rad", "rad")
    }
}

fn first_quantum_unit(colkw: &RecordValue) -> Option<&str> {
    let Value::Array(ArrayValue::String(units)) = colkw.get("QuantumUnits")? else {
        return None;
    };
    units.iter().next().map(String::as_str)
}

fn to_radians(value: f64, unit: &str) -> Option<f64> {
    if unit == "rad" {
        return Some(value);
    }
    let rad = Unit::new("rad").ok()?;
    Quantity::new(value, unit).ok()?.get_value_in(&rad).ok()
}

fn to_days(value: f64, unit: &str) -> Option<f64> {
    if unit == "s" {
        return Some(value / 86_400.0);
    }
    let days = Unit::new("d").ok()?;
    Quantity::new(value, unit).ok()?.get_value_in(&days).ok()
}

fn format_scalar_compact(scalar: &ScalarValue) -> String {
    match scalar {
        ScalarValue::String(s) => format!("{s:?}"),
        ScalarValue::Int32(v) => v.to_string(),
        ScalarValue::Int64(v) => v.to_string(),
        ScalarValue::Float32(v) => v.to_string(),
        ScalarValue::Float64(v) => v.to_string(),
        ScalarValue::Bool(v) => v.to_string(),
        other => format!("{other:?}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    fn extract_small_ms(dir: &Path) -> PathBuf {
        let archive =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/mssel_test_small.ms.tgz");
        tar::Archive::new(flate2::read::GzDecoder::new(
            std::fs::File::open(archive).unwrap(),
        ))
        .unpack(dir)
        .unwrap();
        dir.join("mssel_test_small.ms")
    }

    #[test]
    fn vishead_list_get_and_put_roundtrip() {
        let tmp = tempfile::tempdir().unwrap();
        let ms_path = extract_small_ms(tmp.path());
        let ms = MeasurementSet::open(&ms_path).unwrap();

        let field = Table::open(TableOptions::new(ms_path.join("FIELD"))).unwrap();
        let entry =
            read_keyword_entry(&field, lookup_vishead_spec("field").unwrap(), Some(0)).unwrap();
        assert!(matches!(
            entry.value,
            VisHeadValue::Cell(Value::Scalar(ScalarValue::String(_)))
        ));
        assert_eq!(field.retained_cell_cache_bytes(), Some(0));
        drop(field);
        let listed = vishead_list(&ms, &[]).unwrap();
        assert!(listed.warnings.is_empty());
        assert!(listed.entries.contains_key("field"));
        assert!(listed.entries.contains_key("telescope"));
        assert!(listed.entries.contains_key("ptcs"));

        // Variable-shape column returns VarRows keyed r1, r2, ... without populating row cache
        let ptcs = vishead_get(&ms, "ptcs", None).unwrap();
        let VisHeadValue::VarRows(rows) = ptcs.value else {
            panic!("expected VarRows for ptcs");
        };
        assert!(!rows.is_empty());
        assert_eq!(rows[0].0, "r1");
        assert!(matches!(rows[0].1, Some(ArrayValue::Float64(_))));

        // Cell get
        let cell = vishead_get(&ms, "field", Some(0)).unwrap();
        let VisHeadValue::Cell(Value::Scalar(ScalarValue::String(ref orig_name))) = cell.value
        else {
            panic!("expected String cell");
        };
        assert!(!orig_name.is_empty());

        // Out-of-bounds index refuses cleanly
        assert!(vishead_get(&ms, "field", Some(999)).is_err());

        // Path-based list and get agree with open-MS variants without opening all subtables
        let listed_path = vishead_list_path(&ms_path, &[]).unwrap();
        assert!(listed_path.warnings.is_empty());
        assert_eq!(listed_path.entries.len(), listed.entries.len());
        assert_eq!(
            vishead_get_path(&ms_path, "field", Some(0)).unwrap().value,
            cell.value
        );

        drop(ms);

        // Put single cell with longer string
        vishead_put(
            &ms_path,
            "field",
            Some(0),
            &VisHeadPutValue::Scalar(ScalarValue::String("UPDATED_FIELD_LONGER".into())),
        )
        .unwrap();
        let ms_after = MeasurementSet::open(&ms_path).unwrap();
        let updated = vishead_get(&ms_after, "field", Some(0)).unwrap();
        assert_eq!(
            updated.value,
            VisHeadValue::Cell(Value::Scalar(ScalarValue::String(
                "UPDATED_FIELD_LONGER".into()
            )))
        );
        assert_eq!(
            vishead_get_path(&ms_path, "field", Some(0)).unwrap().value,
            updated.value
        );

        // Refusing put on variable-length column
        assert!(
            vishead_put(
                &ms_path,
                "ptcs",
                None,
                &VisHeadPutValue::Scalar(ScalarValue::Float64(0.0)),
            )
            .is_err()
        );
    }

    fn extract_tgz(dir: &Path, rel_archive: &str, name: &str) -> PathBuf {
        let archive = Path::new(env!("CARGO_MANIFEST_DIR")).join(rel_archive);
        tar::Archive::new(flate2::read::GzDecoder::new(
            std::fs::File::open(archive).unwrap(),
        ))
        .unpack(dir)
        .unwrap();
        dir.join(name)
    }

    #[test]
    fn ms_trial_var_rows_preserve_cell_shapes_and_skip_cache() {
        let tmp = tempfile::tempdir().unwrap();
        let ms_path = extract_tgz(
            tmp.path(),
            "tests/fixtures/ms_trial/ms_trial.ms.tgz",
            "ms_trial.ms",
        );
        let field = Table::open(TableOptions::new(ms_path.join("FIELD"))).unwrap();
        let ptcs = read_keyword_entry(&field, lookup_vishead_spec("ptcs").unwrap(), None).unwrap();
        assert_eq!(field.retained_cell_cache_bytes(), Some(0));
        let VisHeadValue::VarRows(rows) = ptcs.value else {
            panic!("expected VarRows for ptcs");
        };
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].0, "r1");
        let Some(ArrayValue::Float64(arr)) = &rows[0].1 else {
            panic!("expected defined Float64 cell");
        };
        assert_eq!(arr.shape(), &[2, 1]);

        let obs = Table::open(TableOptions::new(ms_path.join("OBSERVATION"))).unwrap();
        let sched =
            read_keyword_entry(&obs, lookup_vishead_spec("schedule").unwrap(), None).unwrap();
        assert_eq!(obs.retained_cell_cache_bytes(), Some(0));
        let VisHeadValue::VarRows(srows) = sched.value else {
            panic!("expected VarRows for schedule");
        };
        assert_eq!(srows.len(), 1);
        let Some(ArrayValue::String(sarr)) = &srows[0].1 else {
            panic!("expected defined String cell");
        };
        assert_eq!(sarr.shape(), &[1]);
        assert_eq!(
            sarr.iter().map(String::as_str).collect::<Vec<_>>(),
            ["synthetic"]
        );
    }

    #[test]
    fn multifield_var_rows_distinguish_undefined_from_defined_empty() {
        let tmp = tempfile::tempdir().unwrap();
        let ms_path = extract_tgz(
            tmp.path(),
            "tests/fixtures/mssel_test_small_multifield_spw.ms.tgz",
            "mssel_test_small_multifield_spw.ms",
        );
        let ms = MeasurementSet::open(&ms_path).unwrap();

        let ptcs = vishead_get(&ms, "ptcs", None).unwrap();
        let VisHeadValue::VarRows(prows) = ptcs.value else {
            panic!("expected VarRows for ptcs");
        };
        assert_eq!(prows.len(), 9);
        for (idx, (key, cell)) in prows.iter().enumerate() {
            assert_eq!(key, &format!("r{}", idx + 1));
            let Some(ArrayValue::Float64(arr)) = cell else {
                panic!("expected defined Float64 at {key}");
            };
            assert_eq!(arr.shape(), &[2, 1]);
        }

        let sched = vishead_get(&ms, "schedule", None).unwrap();
        assert_eq!(sched.display, "False");
        let VisHeadValue::VarRows(srows) = sched.value else {
            panic!("expected VarRows for schedule");
        };
        assert_eq!(srows.len(), 5);
        assert_eq!(srows[0], ("r1".to_string(), None));
        for (idx, (key, cell)) in srows.iter().enumerate().skip(1) {
            assert_eq!(key, &format!("r{}", idx + 1));
            let Some(ArrayValue::String(arr)) = cell else {
                panic!("expected defined empty String array at {key}");
            };
            assert_eq!(arr.shape(), &[0]);
        }

        assert!(vishead_get(&ms, "schedule", Some(0)).is_err());
        let cell1 = vishead_get(&ms, "schedule", Some(1)).unwrap();
        let VisHeadValue::Cell(Value::Array(ArrayValue::String(arr1))) = cell1.value else {
            panic!("expected empty String cell at row 1");
        };
        assert_eq!(arr1.shape(), &[0]);

        let listed = vishead_list(&ms, &["schedule".to_string()]).unwrap();
        assert_eq!(listed.info_lines, vec!["schedule: False"]);
    }

    #[test]
    fn baseline2_schedule_undefined_then_defined_empty() {
        let tmp = tempfile::tempdir().unwrap();
        let archive = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../../frontends/casars-python/python/tests/data/casa_blcal.tar.xz");
        let status = std::process::Command::new("tar")
            .args(["-xJf"])
            .arg(&archive)
            .arg("-C")
            .arg(tmp.path())
            .status()
            .expect("run tar");
        assert!(status.success(), "tar failed for {}", archive.display());
        let ms_path = tmp.path().join("baseline-2.ms");

        let ms = MeasurementSet::open(&ms_path).unwrap();
        let undef = vishead_get(&ms, "schedule", None).unwrap();
        assert_eq!(undef.display, "False");
        assert_eq!(
            undef.value,
            VisHeadValue::VarRows(vec![("r1".into(), None)])
        );
        assert!(vishead_get(&ms, "schedule", Some(0)).is_err());
        drop(ms);

        let obs_path = ms_path.join("OBSERVATION");
        let mut lock = TableWriteLock::acquire_to_reread(&obs_path, 0).unwrap();
        let mut obs = lock.open_table(TableOptions::new(&obs_path)).unwrap();
        obs.cell_accessor_mut(0, "SCHEDULE")
            .unwrap()
            .set(Value::Array(ArrayValue::from_string_vec(vec![])))
            .unwrap();
        lock.record_write();
        obs.prepare_write()
            .using_write_lock(Some(&lock))
            .save(measurement_set_table_options(&obs_path))
            .unwrap();
        lock.release().unwrap();

        let ms_after = MeasurementSet::open(&ms_path).unwrap();
        let empty = vishead_get(&ms_after, "schedule", None).unwrap();
        let VisHeadValue::VarRows(rows) = empty.value else {
            panic!("expected VarRows for schedule");
        };
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].0, "r1");
        let Some(ArrayValue::String(arr)) = &rows[0].1 else {
            panic!("expected defined empty String array");
        };
        assert_eq!(arr.shape(), &[0]);
        let cell0 = vishead_get(&ms_after, "schedule", Some(0)).unwrap();
        let VisHeadValue::Cell(Value::Array(ArrayValue::String(carr))) = cell0.value else {
            panic!("expected String cell");
        };
        assert_eq!(carr.shape(), &[0]);
    }

    #[test]
    fn digest_handles_empty_var_rows_and_skips_undefined_ptcs() {
        let empty_rows = VisHeadValue::VarRows(vec![]);
        assert_eq!(
            format_digest("schedule", &empty_rows, &RecordValue::default()),
            "{}"
        );
        let ptcs_with_none = VisHeadValue::VarRows(vec![("r1".into(), None)]);
        assert_eq!(
            format_digest("ptcs", &ptcs_with_none, &RecordValue::default()),
            "[]"
        );
    }

    #[test]
    fn ptcs_digest_reads_dec_from_axis0_row1_for_polynomial_phase_dir() {
        // Shape [2, 2]: [[ra0, ra1], [dec0, dec1]].
        // ra0 = 0.0 rad (00:00:00), ra1 = 0.5 rad (derivative, must NOT be read as dec),
        // dec0 = +pi/4 (+45 deg), dec1 = 0.25 rad.
        let poly = ndarray::ArrayD::from_shape_vec(
            ndarray::IxDyn(&[2, 2]),
            vec![0.0, 0.5, std::f64::consts::FRAC_PI_4, 0.25],
        )
        .unwrap();
        let rows = VisHeadValue::VarRows(vec![("r1".into(), Some(ArrayValue::Float64(poly)))]);
        let digest = format_digest("ptcs", &rows, &RecordValue::default());
        assert!(
            digest.contains("00:00:00.000 +045.00.00.000"),
            "expected dec0=+45deg instead of ra1 derivative, got {digest}"
        );

        let nonfinite =
            ndarray::ArrayD::from_shape_vec(ndarray::IxDyn(&[2, 1]), vec![f64::NAN, f64::INFINITY])
                .unwrap();
        let nf_rows =
            VisHeadValue::VarRows(vec![("r1".into(), Some(ArrayValue::Float64(nonfinite)))]);
        let nf_digest = format_digest("ptcs", &nf_rows, &RecordValue::default());
        assert!(nf_digest.contains("NaN"));
    }

    #[test]
    fn release_date_digest_handles_nonfinite_and_extreme_values_without_panic() {
        for bad in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, 1.0e25] {
            let value = VisHeadValue::ScalarColumn(vec![ScalarValue::Float64(bad)]);
            let digest = format_digest("release_date", &value, &RecordValue::default());
            assert!(!digest.is_empty());
        }
    }

    #[test]
    fn coerce_scalar_rejects_float_int32_overflow_and_reports_real_column() {
        let cal_grp = lookup_vishead_spec("cal_grp").unwrap();
        assert_eq!(
            coerce_scalar(&ScalarValue::Float64(42.0), PrimitiveType::Int32, cal_grp).unwrap(),
            ScalarValue::Int32(42)
        );
        assert_eq!(
            coerce_scalar(&ScalarValue::Float32(-7.0), PrimitiveType::Int32, cal_grp).unwrap(),
            ScalarValue::Int32(-7)
        );
        let overflow_f64 =
            coerce_scalar(&ScalarValue::Float64(1.0e20), PrimitiveType::Int32, cal_grp)
                .expect_err("out-of-range Float64 must fail");
        assert!(overflow_f64.to_string().contains("overflows Int32"));
        let overflow_f32 =
            coerce_scalar(&ScalarValue::Float32(1.0e20), PrimitiveType::Int32, cal_grp)
                .expect_err("out-of-range Float32 must fail");
        assert!(overflow_f32.to_string().contains("overflows Int32"));
        let mismatch = coerce_scalar(
            &ScalarValue::String("bad".into()),
            PrimitiveType::Int32,
            cal_grp,
        )
        .expect_err("String into Int32 must fail");
        assert!(matches!(
            mismatch,
            MsError::ColumnTypeMismatch {
                ref table,
                ref column,
                ..
            } if table == "SOURCE" && column == "CALIBRATION_GROUP"
        ));
    }

    #[test]
    fn vishead_put_validates_scalar_type_on_empty_subtable() {
        let tmp = tempfile::tempdir().unwrap();
        let ms_path = tmp.path().join("empty_subtable.ms");
        let ms = MeasurementSet::create(
            &ms_path,
            crate::MeasurementSetBuilder::new().with_optional_subtable(SubtableId::Source),
        )
        .unwrap();
        drop(ms);

        // Empty SOURCE subtable: valid Int32 succeeds, wrong String type fails.
        vishead_put(
            &ms_path,
            "cal_grp",
            None,
            &VisHeadPutValue::Scalar(ScalarValue::Int32(1)),
        )
        .unwrap();
        let err = vishead_put(
            &ms_path,
            "cal_grp",
            None,
            &VisHeadPutValue::Scalar(ScalarValue::String("not-an-int".into())),
        )
        .expect_err("type mismatch must fail even on empty subtable");
        assert!(matches!(err, MsError::ColumnTypeMismatch { .. }));
    }
}
