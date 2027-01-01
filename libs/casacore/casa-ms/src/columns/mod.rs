// SPDX-License-Identifier: LGPL-3.0-or-later
//! Typed column accessors for MeasurementSet main and subtable columns.
//!
//! Includes physical measure accessors (`MEpoch`, `MDirection`, `MPosition`,
//! `MFrequency`) that respect `MEASINFO` and `QuantumUnits`, as well as typed
//! accessors for visibility data, flags, weights, UVW, exposure/interval, and
//! main-table ID columns.

pub mod data_columns;
pub mod direction_columns;
pub mod exposure_interval;
pub mod flag_columns;
pub mod frequency_columns;
pub mod main_ids;
pub mod position_columns;
pub mod time_columns;
pub mod uvw_column;
pub mod weight_columns;

use std::str::FromStr;

use casa_core::measures::MeasureError;
use casa_core::quanta::casacore::{casacore_unit, get_conformant_value};
use casa_core::quanta::{Quantity, Unit};
use casa_core::{ArrayValue, ScalarValue, Value};
use casa_measures::table_measures::{MeasRefDesc, MeasureType, TableMeasDesc};
use casa_tables::{Table, TableError};

use crate::error::{MsError, MsResult};

pub(super) enum MeasureRefCell {
    String(String),
    Int(i32),
}

enum ColumnMeasureState {
    Missing,
    Invalid,
    Present(TableMeasDesc),
}

pub(super) struct ColumnMeasureRef {
    table_name: &'static str,
    column: &'static str,
    expected_type: MeasureType,
    state: ColumnMeasureState,
}

impl ColumnMeasureRef {
    pub(super) fn read(
        table: &Table,
        table_name: &'static str,
        column: &'static str,
        expected_type: MeasureType,
    ) -> Self {
        let expected_str = expected_type.as_str();
        let state = if let Some(desc) = TableMeasDesc::reconstruct(table, column) {
            ColumnMeasureState::Present(desc)
        } else if let Some(Value::Record(info)) = table
            .column_keywords(column)
            .and_then(|kw| kw.get("MEASINFO"))
            && matches!(info.get("type"), Some(Value::Scalar(ScalarValue::String(t))) if t.eq_ignore_ascii_case(expected_str))
            && info.get("Ref").is_none()
            && info.get("VarRefCol").is_none()
        {
            ColumnMeasureState::Missing
        } else if table
            .column_keywords(column)
            .is_some_and(|kw| kw.get("MEASINFO").is_some())
        {
            ColumnMeasureState::Invalid
        } else {
            ColumnMeasureState::Missing
        };
        Self {
            table_name,
            column,
            expected_type,
            state,
        }
    }

    pub(super) fn resolve<R>(
        &self,
        table: &Table,
        row: usize,
        default_ref: R,
        from_code: fn(i32) -> Option<R>,
    ) -> MsResult<R>
    where
        R: FromStr<Err = MeasureError>,
    {
        match &self.state {
            ColumnMeasureState::Missing => Ok(default_ref),
            ColumnMeasureState::Invalid => Err(MsError::Table(TableError::Storage(format!(
                "invalid MEASINFO for {}.{}",
                self.table_name, self.column
            )))),
            ColumnMeasureState::Present(desc) => {
                if desc.measure_type() != self.expected_type {
                    return Err(MsError::ColumnTypeMismatch {
                        column: self.column.to_string(),
                        table: self.table_name.to_string(),
                        expected: format!("{} measure", self.expected_type.as_str()),
                        found: desc.measure_type().as_str().to_string(),
                    });
                }
                match desc.ref_desc() {
                    MeasRefDesc::Fixed { refer } => Ok(refer.parse()?),
                    MeasRefDesc::VariableString { ref_column } => {
                        match read_measure_ref_cell(table, self.table_name, row, ref_column)? {
                            MeasureRefCell::String(name) => Ok(name.parse()?),
                            MeasureRefCell::Int(code) => {
                                from_code(code).ok_or_else(|| MsError::InvalidMeasureCode {
                                    table: self.table_name.to_string(),
                                    column: ref_column.clone(),
                                    code,
                                })
                            }
                        }
                    }
                    MeasRefDesc::VariableInt {
                        ref_column,
                        tab_ref_types,
                        tab_ref_codes,
                    } => {
                        let code = read_i32_measure_code(table, self.table_name, row, ref_column)?;
                        let idx =
                            tab_ref_codes
                                .iter()
                                .position(|&c| c == code)
                                .ok_or_else(|| MsError::InvalidMeasureCode {
                                    table: self.table_name.to_string(),
                                    column: ref_column.clone(),
                                    code,
                                })?;
                        let name =
                            tab_ref_types
                                .get(idx)
                                .ok_or_else(|| MsError::InvalidMeasureCode {
                                    table: self.table_name.to_string(),
                                    column: ref_column.clone(),
                                    code,
                                })?;
                        Ok(name.parse()?)
                    }
                }
            }
        }
    }
}

/// Read an array cell's shape from table storage metadata without loading its payload.
pub(super) fn array_cell_shape(table: &Table, row: usize, column: &str) -> MsResult<Vec<usize>> {
    table.array_shape(row, column)?.ok_or_else(|| {
        MsError::Table(TableError::ColumnNotFound {
            row_index: row,
            column: column.to_string(),
        })
    })
}

/// Extract a 1D `[3]` `Float64` triple regardless of ndarray memory layout.
pub(super) fn extract_f64_triple(
    arr: &ArrayValue,
    table: &str,
    column: &str,
) -> MsResult<[f64; 3]> {
    match arr {
        ArrayValue::Float64(a) => {
            if a.shape() != [3] {
                return Err(MsError::ColumnTypeMismatch {
                    column: column.to_string(),
                    table: table.to_string(),
                    expected: "f64[3]".to_string(),
                    found: format!("shape {:?}", a.shape()),
                });
            }
            let mut iter = a.iter().copied();
            Ok([
                iter.next().expect("shape [3] has element 0"),
                iter.next().expect("shape [3] has element 1"),
                iter.next().expect("shape [3] has element 2"),
            ])
        }
        other => Err(MsError::ColumnTypeMismatch {
            column: column.to_string(),
            table: table.to_string(),
            expected: "Float64 array".to_string(),
            found: format!("{:?}", other.primitive_type()),
        }),
    }
}

/// Read a scalar integer measure reference code (`Int32`, `UInt32`, or `Int64`).
pub(super) fn read_i32_measure_code(
    table: &Table,
    table_name: &str,
    row: usize,
    column: &str,
) -> MsResult<i32> {
    match table.cell_accessor(row, column)?.scalar()? {
        ScalarValue::Int32(value) => Ok(*value),
        ScalarValue::UInt32(value) => {
            i32::try_from(*value).map_err(|_| MsError::ColumnTypeMismatch {
                column: column.to_string(),
                table: table_name.to_string(),
                expected: "Int32".to_string(),
                found: value.to_string(),
            })
        }
        ScalarValue::Int64(value) => {
            i32::try_from(*value).map_err(|_| MsError::ColumnTypeMismatch {
                column: column.to_string(),
                table: table_name.to_string(),
                expected: "Int32".to_string(),
                found: value.to_string(),
            })
        }
        other => Err(MsError::ColumnTypeMismatch {
            column: column.to_string(),
            table: table_name.to_string(),
            expected: "Int32".to_string(),
            found: format!("{:?}", other.primitive_type()),
        }),
    }
}

/// Read a measure reference cell that may store either a string name or an integer code.
pub(super) fn read_measure_ref_cell(
    table: &Table,
    table_name: &str,
    row: usize,
    column: &str,
) -> MsResult<MeasureRefCell> {
    match table.cell_accessor(row, column)?.scalar()? {
        ScalarValue::String(value) => Ok(MeasureRefCell::String(value.clone())),
        ScalarValue::Int32(value) => Ok(MeasureRefCell::Int(*value)),
        ScalarValue::UInt32(value) => {
            i32::try_from(*value).map(MeasureRefCell::Int).map_err(|_| {
                MsError::ColumnTypeMismatch {
                    column: column.to_string(),
                    table: table_name.to_string(),
                    expected: "String or Int32".to_string(),
                    found: value.to_string(),
                }
            })
        }
        ScalarValue::Int64(value) => i32::try_from(*value).map(MeasureRefCell::Int).map_err(|_| {
            MsError::ColumnTypeMismatch {
                column: column.to_string(),
                table: table_name.to_string(),
                expected: "String or Int32".to_string(),
                found: value.to_string(),
            }
        }),
        other => Err(MsError::ColumnTypeMismatch {
            column: column.to_string(),
            table: table_name.to_string(),
            expected: "String or Int32".to_string(),
            found: format!("{:?}", other.primitive_type()),
        }),
    }
}

fn read_row_units(table: &Table, column: &str, row: usize) -> MsResult<Option<Vec<String>>> {
    let Some(keywords) = table.column_keywords(column) else {
        return Ok(None);
    };
    if let Some(Value::Scalar(ScalarValue::String(units_col))) = keywords.get("VariableUnits")
        && !units_col.is_empty()
    {
        return match table.cell_accessor(row, units_col)?.value()? {
            Some(Value::Scalar(ScalarValue::String(unit))) => Ok(Some(vec![unit.clone()])),
            Some(Value::Array(ArrayValue::String(units))) => {
                Ok(Some(units.iter().cloned().collect()))
            }
            _ => Err(MsError::InvalidInput(format!(
                "invalid VariableUnits cell in {units_col} row {row}"
            ))),
        };
    }
    match keywords.get("QuantumUnits") {
        Some(Value::Array(ArrayValue::String(units))) => Ok(Some(units.iter().cloned().collect())),
        Some(Value::Scalar(ScalarValue::String(unit))) => Ok(Some(vec![unit.clone()])),
        _ => Ok(None),
    }
}

/// Convert `QuantumUnits` / `VariableUnits` on `column` to multiplicative factors into `expected`.
///
/// Missing unit keywords default to `[1.0; N]` (MSv2 SI units).
pub(super) fn quantum_unit_scales<const N: usize>(
    table: &Table,
    column: &str,
    row: usize,
    expected: [&str; N],
) -> MsResult<[f64; N]> {
    let Some(units) = read_row_units(table, column, row)? else {
        return Ok([1.0; N]);
    };
    let mut scales = [1.0; N];
    for (axis, target_name) in expected.into_iter().enumerate() {
        let source_name = units
            .get(axis)
            .or_else(|| units.first())
            .ok_or_else(|| MsError::InvalidInput(format!("empty QuantumUnits on {column}")))?;
        if source_name == target_name {
            continue;
        }
        let source = casacore_unit(source_name).map_err(|error| {
            MsError::InvalidInput(format!("invalid QuantumUnits on {column}: {error}"))
        })?;
        let target = Unit::new(target_name).map_err(|error| {
            MsError::InvalidInput(format!("invalid target unit {target_name}: {error}"))
        })?;
        let scale =
            get_conformant_value(&Quantity::with_unit(1.0, source), &target).map_err(|error| {
                MsError::InvalidInput(format!("incompatible QuantumUnits on {column}: {error}"))
            })?;
        scales[axis] = scale;
    }
    Ok(scales)
}
