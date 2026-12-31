// SPDX-License-Identifier: LGPL-3.0-or-later
//! Quantum column support: unit-tagged table columns.
//!
//! This module provides the Rust counterparts of C++ `TableQuantumDesc`,
//! `ScalarQuantColumn`, and `ArrayQuantColumn` from the casacore
//! `measures/TableMeasures` subsystem.
//!
//! A "quantum column" is a regular numeric column whose values carry physical
//! units. The unit metadata is stored in the column's keyword record as either:
//!
//! - **`QuantumUnits`** — a `Vector<String>` of fixed unit name(s), or
//! - **`VariableUnits`** — the name of a companion `String` column that holds
//!   per-row (scalar) or per-element (array) unit strings.
//!
//! # Examples
//!
//! ```rust
//! use casa_tables::{Table, TableSchema, ColumnSchema, table_quantum::TableQuantumDesc};
//! use casa_core::*;
//!
//! // Create a table with a quantum column
//! let schema = TableSchema::new(vec![
//!     ColumnSchema::scalar("flux", PrimitiveType::Float64),
//! ]).unwrap();
//! let mut table = Table::with_schema(schema);
//!
//! // Attach fixed units
//! let desc = TableQuantumDesc::with_unit("flux", "Jy");
//! desc.write(&mut table).unwrap();
//! assert!(TableQuantumDesc::has_quanta(&table, "flux"));
//! ```

use crate::schema::ColumnType;
use crate::table::{Table, TableError};
use casa_core::quanta::{Quantity, Unit};
use casa_core::{ArrayValue, PrimitiveType, ScalarValue, Value};

// ─── Keyword names (matching C++ casacore) ──────────────────────────────────

const QUANTUM_UNITS_KW: &str = "QuantumUnits";
const VARIABLE_UNITS_KW: &str = "VariableUnits";

// ─── TableQuantumDesc ───────────────────────────────────────────────────────

/// Descriptor for a quantum column's unit metadata.
///
/// Corresponds to C++ `casa::TableQuantumDesc`.
///
/// A `TableQuantumDesc` records whether a column uses **fixed units**
/// (stored in the column's keyword record) or **variable units** (stored in
/// a companion `String` column). It can read, write, and detect quantum
/// metadata on table columns.
#[derive(Debug, Clone)]
pub struct TableQuantumDesc {
    /// Name of the data column.
    column_name: String,
    /// Fixed unit names (non-empty when `units_column_name` is `None`).
    units: Vec<String>,
    /// Name of the companion units column (variable-unit mode).
    units_column_name: Option<String>,
}

impl TableQuantumDesc {
    /// Creates a descriptor with a single fixed unit.
    ///
    /// All cells in the column share the same unit string.
    ///
    /// # Examples
    ///
    /// ```
    /// use casa_tables::table_quantum::TableQuantumDesc;
    ///
    /// let desc = TableQuantumDesc::with_unit("flux", "Jy");
    /// assert!(!desc.is_unit_variable());
    /// assert_eq!(desc.units(), &["Jy"]);
    /// ```
    pub fn with_unit(column: &str, unit: &str) -> Self {
        Self {
            column_name: column.to_owned(),
            units: vec![unit.to_owned()],
            units_column_name: None,
        }
    }

    /// Creates a descriptor with multiple fixed units.
    ///
    /// Typically used for array columns where each axis has a different unit
    /// (e.g. `["MHz", "GHz"]`).
    pub fn with_units(column: &str, units: &[&str]) -> Self {
        Self {
            column_name: column.to_owned(),
            units: units.iter().map(|u| (*u).to_owned()).collect(),
            units_column_name: None,
        }
    }

    /// Creates a descriptor with variable units stored in a companion column.
    ///
    /// The companion column must be a `String` column. If it is a scalar
    /// column, units vary per row; if an array column, units vary per element.
    pub fn with_variable_units(column: &str, units_column: &str) -> Self {
        Self {
            column_name: column.to_owned(),
            units: Vec::new(),
            units_column_name: Some(units_column.to_owned()),
        }
    }

    /// Returns `true` if the column `column` in `table` has valid quantum keywords.
    ///
    /// Matches [`TableQuantumDesc::reconstruct`]: returns `true` iff a valid
    /// `QuantumUnits` (`Array<String>`) or non-empty `VariableUnits` (`String`)
    /// keyword is present.
    pub fn has_quanta(table: &Table, column: &str) -> bool {
        Self::reconstruct(table, column).is_some()
    }

    /// Reconstructs a descriptor from a column's persisted keywords.
    ///
    /// Returns `None` if the column has no valid quantum keywords.
    pub fn reconstruct(table: &Table, column: &str) -> Option<Self> {
        let kw = table.column_keywords(column)?;

        // Check for variable units first (ignore empty companion column names).
        if let Some(Value::Scalar(ScalarValue::String(units_col))) = kw.get(VARIABLE_UNITS_KW)
            && !units_col.is_empty()
        {
            return Some(Self {
                column_name: column.to_owned(),
                units: Vec::new(),
                units_column_name: Some(units_col.clone()),
            });
        }

        // Check for fixed units.
        if let Some(Value::Array(ArrayValue::String(arr))) = kw.get(QUANTUM_UNITS_KW) {
            let units: Vec<String> = arr.iter().cloned().collect();
            return Some(Self {
                column_name: column.to_owned(),
                units,
                units_column_name: None,
            });
        }

        None
    }

    /// Writes the quantum keywords to the column's keyword record.
    ///
    /// For fixed units, writes `QuantumUnits` as a `Vector<String>`.
    /// For variable units, writes `VariableUnits` as a `String`.
    pub fn write(&self, table: &mut Table) -> Result<(), TableError> {
        let mut kw = table
            .column_keywords(&self.column_name)
            .cloned()
            .unwrap_or_default();

        if let Some(col_name) = &self.units_column_name {
            if col_name.is_empty() {
                return Err(TableError::Storage(
                    "VariableUnits column name cannot be empty".into(),
                ));
            }
            kw.upsert(
                VARIABLE_UNITS_KW,
                Value::Scalar(ScalarValue::String(col_name.clone())),
            );
            // Remove QuantumUnits if it existed.
            kw.remove(QUANTUM_UNITS_KW);
        } else {
            kw.upsert(
                QUANTUM_UNITS_KW,
                Value::Array(ArrayValue::from_string_vec(self.units.clone())),
            );
            // Remove VariableUnits if it existed.
            kw.remove(VARIABLE_UNITS_KW);
        }

        table.set_column_keywords(&self.column_name, kw);
        Ok(())
    }

    /// Returns the data column name.
    pub fn column_name(&self) -> &str {
        &self.column_name
    }

    /// Returns `true` if units vary per row or per element.
    pub fn is_unit_variable(&self) -> bool {
        self.units_column_name.is_some()
    }

    /// Returns the companion units column name, if variable.
    pub fn unit_column_name(&self) -> Option<&str> {
        self.units_column_name.as_deref()
    }

    /// Returns the fixed unit name(s). Empty if variable.
    pub fn units(&self) -> &[String] {
        &self.units
    }
}

// ─── ScalarQuantColumn (read-only) ─────────────────────────────────────────

/// Read-only accessor for a scalar column with quantum (unit) metadata.
///
/// Corresponds to C++ `casa::ScalarQuantColumn<Double>`.
///
/// The unit is resolved once at construction time. Each [`get`](Self::get)
/// call returns a [`Quantity`] (value + unit) with no additional parsing or
/// locking overhead.
pub struct ScalarQuantColumn<'a> {
    table: &'a Table,
    column_name: String,
    desc: TableQuantumDesc,
    /// Cached unit for fixed-unit columns; `None` for variable-unit.
    fixed_unit: Option<Unit>,
    /// Optional on-read conversion target.
    convert_unit: Option<Unit>,
}

impl<'a> ScalarQuantColumn<'a> {
    /// Attaches to a scalar quantum column.
    ///
    /// Returns an error if the column has no quantum keywords.
    pub fn new(table: &'a Table, column: &str) -> Result<Self, TableError> {
        let desc = TableQuantumDesc::reconstruct(table, column).ok_or_else(|| {
            TableError::Storage(format!("column '{column}' has no quantum keywords"))
        })?;
        let fixed_unit = parse_scalar_fixed_unit(&desc)?;
        Ok(Self {
            table,
            column_name: column.to_owned(),
            desc,
            fixed_unit,
            convert_unit: None,
        })
    }

    /// Attaches to a scalar quantum column with on-read conversion to `unit`.
    ///
    /// Every [`get`](Self::get) call converts the stored value to the target
    /// unit automatically.
    pub fn with_unit(table: &'a Table, column: &str, unit: &str) -> Result<Self, TableError> {
        let mut col = Self::new(table, column)?;
        col.convert_unit = Some(
            Unit::new(unit)
                .map_err(|e| TableError::Storage(format!("invalid target unit '{unit}': {e}")))?,
        );
        Ok(col)
    }

    /// Returns `true` if units vary per row.
    pub fn is_unit_variable(&self) -> bool {
        self.desc.is_unit_variable()
    }

    /// Returns the fixed unit name(s). Empty if variable.
    pub fn units(&self) -> &[String] {
        self.desc.units()
    }

    /// Reads the quantity at `row`.
    ///
    /// For fixed-unit columns, the unit is the one stored in the keyword.
    /// For variable-unit columns, the unit is read from the companion column.
    /// If a conversion unit was set at construction, the value is converted.
    pub fn get(&self, row: usize) -> Result<Quantity, TableError> {
        let scalar = self.table.cell_accessor(row, &self.column_name)?.scalar()?;
        let value = scalar_to_f64(scalar, row, &self.column_name)?;

        let unit = if let Some(ref u) = self.fixed_unit {
            u.clone()
        } else {
            self.read_variable_unit(row)?
        };

        let q = Quantity::with_unit(value, unit);

        if let Some(ref target) = self.convert_unit {
            q.get_value_in(target)
                .map(|v| Quantity::with_unit(v, target.clone()))
                .map_err(|e| TableError::Storage(format!("unit conversion failed: {e}")))
        } else {
            Ok(q)
        }
    }

    fn read_variable_unit(&self, row: usize) -> Result<Unit, TableError> {
        let units_col = self.desc.unit_column_name().ok_or_else(|| {
            TableError::Storage(format!(
                "column '{}' has no variable units column",
                self.column_name
            ))
        })?;
        let scalar = self.table.cell_accessor(row, units_col)?.scalar()?;
        match scalar {
            ScalarValue::String(s) => Unit::new(s)
                .map_err(|e| TableError::Storage(format!("invalid unit '{s}' at row {row}: {e}"))),
            _ => Err(TableError::Storage(format!(
                "units column '{units_col}' at row {row}: expected String"
            ))),
        }
    }
}

// ─── ScalarQuantColumnMut (write) ──────────────────────────────────────────

/// Mutable accessor for writing quantum values to a scalar column.
///
/// Corresponds to the write path of C++ `casa::ScalarQuantColumn<Double>`.
pub struct ScalarQuantColumnMut<'a> {
    table: &'a mut Table,
    column_name: String,
    desc: TableQuantumDesc,
    fixed_unit: Option<Unit>,
    is_float32: bool,
}

impl<'a> ScalarQuantColumnMut<'a> {
    /// Attaches to a scalar quantum column for writing.
    pub fn new(table: &'a mut Table, column: &str) -> Result<Self, TableError> {
        let desc = TableQuantumDesc::reconstruct(table, column).ok_or_else(|| {
            TableError::Storage(format!("column '{column}' has no quantum keywords"))
        })?;
        let fixed_unit = parse_scalar_fixed_unit(&desc)?;
        let is_float32 = column_is_float32(table, column);
        Ok(Self {
            table,
            column_name: column.to_owned(),
            desc,
            fixed_unit,
            is_float32,
        })
    }

    /// Writes a quantity at `row`.
    ///
    /// For fixed-unit columns, the quantity's value is converted to the
    /// column's unit before writing. For variable-unit columns, both the
    /// value and unit string are written to their respective columns.
    pub fn put(&mut self, row: usize, q: &Quantity) -> Result<(), TableError> {
        if let Some(col_unit) = &self.fixed_unit {
            let converted = q
                .get_value_in(col_unit)
                .map_err(|e| TableError::Storage(format!("unit conversion failed: {e}")))?;
            self.table
                .cell_accessor_mut(row, &self.column_name)?
                .set(encode_scalar_value(converted, self.is_float32))?;
        } else {
            let units_col = self
                .desc
                .unit_column_name()
                .ok_or_else(|| {
                    TableError::Storage(format!(
                        "column '{}' has no variable units column",
                        self.column_name
                    ))
                })?
                .to_owned();
            // Write value as-is and record its unit string.
            self.table
                .cell_accessor_mut(row, &self.column_name)?
                .set(encode_scalar_value(q.value(), self.is_float32))?;
            self.table
                .cell_accessor_mut(row, &units_col)?
                .set(Value::Scalar(ScalarValue::String(
                    q.unit().name().to_owned(),
                )))?;
        }
        Ok(())
    }
}

// ─── ArrayQuantColumn (read-only) ──────────────────────────────────────────

/// Read-only accessor for an array column with quantum (unit) metadata.
///
/// Corresponds to C++ `casa::ArrayQuantColumn<Double>`.
///
/// Supports three unit modes:
/// - **Fixed**: all elements share the same unit(s) from the keyword.
/// - **Variable per-element**: each array element has its own unit, stored in
///   an array `String` column with the same shape.
/// - **Variable per-row**: each row has a single unit, stored in a scalar
///   `String` column.
pub struct ArrayQuantColumn<'a> {
    table: &'a Table,
    desc: TableQuantumDesc,
    fixed_units: Vec<Unit>,
    convert_unit: Option<Unit>,
}

impl<'a> ArrayQuantColumn<'a> {
    /// Attaches to an array quantum column.
    pub fn new(table: &'a Table, column: &str) -> Result<Self, TableError> {
        let desc = TableQuantumDesc::reconstruct(table, column).ok_or_else(|| {
            TableError::Storage(format!("column '{column}' has no quantum keywords"))
        })?;
        let fixed_units = parse_array_fixed_units(&desc)?;
        Ok(Self {
            table,
            desc,
            fixed_units,
            convert_unit: None,
        })
    }

    /// Attaches with on-read conversion to `unit`.
    pub fn with_unit(table: &'a Table, column: &str, unit: &str) -> Result<Self, TableError> {
        let mut col = Self::new(table, column)?;
        col.convert_unit = Some(
            Unit::new(unit)
                .map_err(|e| TableError::Storage(format!("invalid target unit '{unit}': {e}")))?,
        );
        Ok(col)
    }

    /// Returns `true` if units vary per row or per element.
    pub fn is_unit_variable(&self) -> bool {
        self.desc.is_unit_variable()
    }

    /// Returns the fixed unit name(s). Empty if variable.
    pub fn units(&self) -> &[String] {
        self.desc.units()
    }

    /// Reads all quantities at `row`, returned as a `Vec<Quantity>`.
    ///
    /// The result is row-major. Fixed units cycle in casacore's
    /// first-axis-fastest order, regardless of the array's memory layout.
    pub fn get(&self, row: usize) -> Result<Vec<Quantity>, TableError> {
        let column = self.desc.column_name();
        let arr = self.table.row_accessor().array_cell(row, column)?;
        match arr {
            ArrayValue::Float64(a) => self.read(row, a.shape(), a.iter().copied()),
            ArrayValue::Float32(a) => self.read(row, a.shape(), a.iter().map(|&v| f64::from(v))),
            ArrayValue::Int32(a) => self.read(row, a.shape(), a.iter().map(|&v| f64::from(v))),
            ArrayValue::Int64(a) => self.read(row, a.shape(), a.iter().map(|&v| v as f64)),
            _ => Err(TableError::Storage(format!(
                "column '{column}' at row {row}: expected numeric array"
            ))),
        }
    }

    fn read(
        &self,
        row: usize,
        shape: &[usize],
        values: impl ExactSizeIterator<Item = f64>,
    ) -> Result<Vec<Quantity>, TableError> {
        let mut result = Vec::with_capacity(values.len());
        let mut push = |value, unit| -> Result<(), TableError> {
            let q = Quantity::with_unit(value, unit);
            result.push(if let Some(target) = &self.convert_unit {
                q.convert(target)
                    .map_err(|e| TableError::Storage(format!("unit conversion failed: {e}")))?
            } else {
                q
            });
            Ok(())
        };
        if let Some(units_col) = self.desc.unit_column_name() {
            let parse = |name: &str| {
                Unit::new(name).map_err(|e| {
                    TableError::Storage(format!("invalid unit '{name}' at row {row}: {e}"))
                })
            };
            match self.table.cell_accessor(row, units_col)?.value()? {
                Some(Value::Array(ArrayValue::String(units))) => {
                    if units.shape() != shape {
                        return Err(TableError::Storage(format!(
                            "unit array shape {:?} != value array shape {:?} at row {row}",
                            units.shape(),
                            shape
                        )));
                    }
                    for (value, name) in values.zip(units) {
                        push(value, parse(name)?)?;
                    }
                }
                Some(Value::Scalar(ScalarValue::String(name))) => {
                    let unit = parse(name)?;
                    for value in values {
                        push(value, unit.clone())?;
                    }
                }
                _ => {
                    return Err(TableError::Storage(format!(
                        "units column '{units_col}' has no String value at row {row}"
                    )));
                }
            }
        } else {
            match self.fixed_units.as_slice() {
                [] => {
                    for value in values {
                        push(value, Unit::dimensionless())?;
                    }
                }
                [unit] => {
                    for value in values {
                        push(value, unit.clone())?;
                    }
                }
                units => {
                    for (index, value) in values.enumerate() {
                        let offset = casacore_offset(index, shape);
                        push(value, units[offset % units.len()].clone())?;
                    }
                }
            }
        }
        Ok(result)
    }
}

/// Expand a row-major index from the last axis and accumulate the
/// first-axis-fastest offset used by ArrayQuantColumn::getData.
fn casacore_offset(mut index: usize, shape: &[usize]) -> usize {
    let Some((&first, rest)) = shape.split_first() else {
        return 0;
    };
    let mut offset = 0;
    for &length in rest.iter().rev() {
        offset = offset * length + index % length;
        index /= length;
    }
    offset * first + index
}

// ─── ArrayQuantColumnMut (write) ───────────────────────────────────────────

/// Mutable accessor for writing quantum arrays to an array column.
///
/// Corresponds to the write path of C++ `casa::ArrayQuantColumn<Double>`.
pub struct ArrayQuantColumnMut<'a> {
    table: &'a mut Table,
    column_name: String,
    desc: TableQuantumDesc,
    fixed_units: Vec<Unit>,
    /// Whether the units companion column is scalar (per-row) vs array (per-element).
    /// Determined once at construction from the column descriptor, matching C++
    /// `ArrayQuantColumn::init` which inspects the column desc, not cell contents.
    units_col_is_scalar: Option<bool>,
    is_float32: bool,
}

impl<'a> ArrayQuantColumnMut<'a> {
    /// Attaches to an array quantum column for writing.
    pub fn new(table: &'a mut Table, column: &str) -> Result<Self, TableError> {
        let desc = TableQuantumDesc::reconstruct(table, column).ok_or_else(|| {
            TableError::Storage(format!("column '{column}' has no quantum keywords"))
        })?;
        let fixed_units = parse_array_fixed_units(&desc)?;
        let units_col_is_scalar = if let Some(units_col_name) = desc.unit_column_name() {
            table
                .schema()
                .and_then(|s| s.column(units_col_name))
                .map(|cs| matches!(cs.column_type(), ColumnType::Scalar))
        } else {
            None
        };
        let is_float32 = column_is_float32(table, column);
        Ok(Self {
            table,
            column_name: column.to_owned(),
            desc,
            fixed_units,
            units_col_is_scalar,
            is_float32,
        })
    }

    /// Writes an array of quantities at `row`.
    ///
    /// For fixed-unit columns, values are converted to the column's unit(s).
    /// For variable-unit columns with an array companion column, each
    /// quantity's value and unit string are written directly. For variable-unit
    /// columns with a scalar companion column (per-row unit), all elements are
    /// converted to the first element's unit before writing.
    pub fn put(&mut self, row: usize, quanta: &[Quantity]) -> Result<(), TableError> {
        if let Some(units_col) = self.desc.unit_column_name().map(str::to_owned) {
            let is_scalar = self.units_col_is_scalar.unwrap_or(true);
            if is_scalar {
                let (values, row_unit_name) = if let Some(first) = quanta.first() {
                    let row_unit = first.unit();
                    let converted: Result<Vec<f64>, _> = quanta
                        .iter()
                        .map(|q| {
                            q.get_value_in(row_unit).map_err(|e| {
                                TableError::Storage(format!("unit conversion failed: {e}"))
                            })
                        })
                        .collect();
                    (converted?, row_unit.name().to_owned())
                } else {
                    (Vec::new(), String::new())
                };
                self.table
                    .cell_accessor_mut(row, &self.column_name)?
                    .set(encode_array_values(values, self.is_float32))?;
                self.table
                    .cell_accessor_mut(row, &units_col)?
                    .set(Value::Scalar(ScalarValue::String(row_unit_name)))?;
            } else {
                let values: Vec<f64> = quanta.iter().map(|q| q.value()).collect();
                let units: Vec<String> =
                    quanta.iter().map(|q| q.unit().name().to_owned()).collect();
                self.table
                    .cell_accessor_mut(row, &self.column_name)?
                    .set(encode_array_values(values, self.is_float32))?;
                self.table
                    .cell_accessor_mut(row, &units_col)?
                    .set(Value::Array(ArrayValue::from_string_vec(units)))?;
            }
        } else if self.fixed_units.is_empty() {
            let dimensionless = Unit::dimensionless();
            let values: Result<Vec<f64>, _> = quanta
                .iter()
                .map(|q| {
                    q.get_value_in(&dimensionless)
                        .map_err(|e| TableError::Storage(format!("unit conversion failed: {e}")))
                })
                .collect();
            self.table
                .cell_accessor_mut(row, &self.column_name)?
                .set(encode_array_values(values?, self.is_float32))?;
        } else {
            let unit_count = self.fixed_units.len();
            let values: Result<Vec<f64>, _> = quanta
                .iter()
                .enumerate()
                .map(|(i, q)| {
                    q.get_value_in(&self.fixed_units[i % unit_count])
                        .map_err(|e| TableError::Storage(format!("unit conversion failed: {e}")))
                })
                .collect();
            self.table
                .cell_accessor_mut(row, &self.column_name)?
                .set(encode_array_values(values?, self.is_float32))?;
        }
        Ok(())
    }
}

// ─── Helpers ────────────────────────────────────────────────────────────────

fn parse_scalar_fixed_unit(desc: &TableQuantumDesc) -> Result<Option<Unit>, TableError> {
    if desc.is_unit_variable() {
        return Ok(None);
    }
    if let Some(unit_name) = desc.units.first() {
        Unit::new(unit_name)
            .map(Some)
            .map_err(|e| TableError::Storage(format!("invalid unit '{unit_name}': {e}")))
    } else {
        Ok(Some(Unit::dimensionless()))
    }
}

fn parse_array_fixed_units(desc: &TableQuantumDesc) -> Result<Vec<Unit>, TableError> {
    desc.units
        .iter()
        .map(|u| Unit::new(u).map_err(|e| TableError::Storage(format!("invalid unit '{u}': {e}"))))
        .collect()
}

fn column_is_float32(table: &Table, column: &str) -> bool {
    table
        .schema()
        .and_then(|schema| schema.column(column))
        .and_then(|col| col.data_type())
        == Some(PrimitiveType::Float32)
}

fn encode_scalar_value(value: f64, is_float32: bool) -> Value {
    if is_float32 {
        Value::Scalar(ScalarValue::Float32(value as f32))
    } else {
        Value::Scalar(ScalarValue::Float64(value))
    }
}

fn encode_array_values(values: Vec<f64>, is_float32: bool) -> Value {
    if is_float32 {
        Value::Array(ArrayValue::from_f32_vec(
            values.into_iter().map(|v| v as f32).collect(),
        ))
    } else {
        Value::Array(ArrayValue::from_f64_vec(values))
    }
}

fn scalar_to_f64(sv: &ScalarValue, row: usize, column: &str) -> Result<f64, TableError> {
    match sv {
        ScalarValue::Float64(v) => Ok(*v),
        ScalarValue::Float32(v) => Ok(*v as f64),
        ScalarValue::Int32(v) => Ok(*v as f64),
        ScalarValue::Int64(v) => Ok(*v as f64),
        _ => Err(TableError::Storage(format!(
            "column '{column}' at row {row}: expected numeric scalar"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::{ColumnSchema, TableSchema};
    use casa_core::PrimitiveType;

    /// Verifies that `ArrayQuantColumnMut::put` writes array units (not scalar)
    /// on an empty row when the schema says the units column is an array column.
    #[test]
    fn array_quant_put_writes_array_units_on_empty_row() {
        let schema = TableSchema::new(vec![
            ColumnSchema::array_variable("DATA", PrimitiveType::Float64, Some(1)),
            ColumnSchema::array_variable("DATA_UNITS", PrimitiveType::String, Some(1)),
        ])
        .unwrap();
        let mut table = crate::Table::with_schema(schema);

        TableQuantumDesc::with_variable_units("DATA", "DATA_UNITS")
            .write(&mut table)
            .unwrap();

        // Add an empty row
        table.add_row(casa_core::RecordValue::default()).unwrap();

        // Write quanta to the empty row
        let quanta = vec![
            Quantity::with_unit(1.0, Unit::new("Hz").unwrap()),
            Quantity::with_unit(2.0, Unit::new("kHz").unwrap()),
        ];
        {
            let mut col = ArrayQuantColumnMut::new(&mut table, "DATA").unwrap();
            col.put(0, &quanta).unwrap();
        }

        // Read back: the units column should be an array, not a scalar
        let cell = table
            .cell_accessor(0, "DATA_UNITS")
            .and_then(|cell| cell.value());
        assert!(
            matches!(cell, Ok(Some(Value::Array(ArrayValue::String(_))))),
            "expected array units but got: {cell:?}"
        );
        if let Ok(Some(Value::Array(ArrayValue::String(arr)))) = cell {
            let units: Vec<&str> = arr.iter().map(|s| s.as_str()).collect();
            assert_eq!(units, vec!["Hz", "kHz"]);
        }
    }

    #[test]
    fn array_quant_fixed_multiple_units_roundtrip() {
        let schema = TableSchema::new(vec![ColumnSchema::array_fixed(
            "DATA",
            PrimitiveType::Float64,
            vec![4],
        )])
        .unwrap();
        let mut table = crate::Table::with_schema(schema);

        TableQuantumDesc::with_units("DATA", &["MHz", "GHz"])
            .write(&mut table)
            .unwrap();

        table
            .add_row(casa_core::RecordValue::new(vec![
                casa_core::RecordField::new(
                    "DATA",
                    Value::Array(ArrayValue::from_f64_vec(vec![0.0; 4])),
                ),
            ]))
            .unwrap();

        let quanta = vec![
            Quantity::with_unit(1000.0, Unit::new("kHz").unwrap()),
            Quantity::with_unit(2.0, Unit::new("GHz").unwrap()),
            Quantity::with_unit(3.0, Unit::new("MHz").unwrap()),
            Quantity::with_unit(4_000_000.0, Unit::new("kHz").unwrap()),
        ];
        {
            let mut col = ArrayQuantColumnMut::new(&mut table, "DATA").unwrap();
            col.put(0, &quanta).unwrap();
        }

        let col = ArrayQuantColumn::new(&table, "DATA").unwrap();
        let got = col.get(0).unwrap();
        let got_units: Vec<&str> = got.iter().map(|q| q.unit().name()).collect();
        let got_values: Vec<f64> = got.iter().map(|q| q.value()).collect();

        assert_eq!(got_units, vec!["MHz", "GHz", "MHz", "GHz"]);
        assert_eq!(got_values, vec![1.0, 2.0, 3.0, 4.0]);
    }

    #[test]
    fn array_quant_scalar_variable_units_converts_heterogeneous_and_handles_empty() {
        let schema = TableSchema::new(vec![
            ColumnSchema::array_variable("DIST", PrimitiveType::Float64, Some(1)),
            ColumnSchema::scalar("DIST_UNIT", PrimitiveType::String),
        ])
        .unwrap();
        let mut table = crate::Table::with_schema(schema);
        TableQuantumDesc::with_variable_units("DIST", "DIST_UNIT")
            .write(&mut table)
            .unwrap();
        let default_row = table.schema().unwrap().default_row();
        table.add_row(default_row.clone()).unwrap();
        table.add_row(default_row).unwrap();

        {
            let mut col = ArrayQuantColumnMut::new(&mut table, "DIST").unwrap();
            // Empty slice must not panic.
            col.put(0, &[]).unwrap();
            // Heterogeneous conformant units must convert to the row unit ("km").
            let mixed = vec![
                Quantity::with_unit(1.0, Unit::new("km").unwrap()),
                Quantity::with_unit(500.0, Unit::new("m").unwrap()),
            ];
            col.put(1, &mixed).unwrap();
            // Non-conformant units must fail without corrupting row 1.
            let bad = vec![
                Quantity::with_unit(1.0, Unit::new("km").unwrap()),
                Quantity::with_unit(2.0, Unit::new("Jy").unwrap()),
            ];
            assert!(col.put(1, &bad).is_err());
        }

        let reader = ArrayQuantColumn::new(&table, "DIST").unwrap();
        assert!(reader.get(0).unwrap().is_empty());
        let row1 = reader.get(1).unwrap();
        assert_eq!(row1.len(), 2);
        assert_eq!(row1[0].unit().name(), "km");
        assert_eq!(row1[1].unit().name(), "km");
        assert!((row1[0].value() - 1.0).abs() < 1e-12);
        assert!((row1[1].value() - 0.5).abs() < 1e-12);
    }

    #[test]
    fn empty_fixed_quantum_units_behave_as_dimensionless_without_panicking() {
        let schema = TableSchema::new(vec![
            ColumnSchema::scalar("S", PrimitiveType::Float64),
            ColumnSchema::array_fixed("A", PrimitiveType::Float64, vec![2]),
        ])
        .unwrap();
        let mut table = crate::Table::with_schema(schema);
        TableQuantumDesc::with_units("S", &[])
            .write(&mut table)
            .unwrap();
        TableQuantumDesc::with_units("A", &[])
            .write(&mut table)
            .unwrap();
        let default_row = table.schema().unwrap().default_row();
        table.add_row(default_row).unwrap();

        {
            let mut sm = ScalarQuantColumnMut::new(&mut table, "S").unwrap();
            sm.put(0, &Quantity::dimensionless(3.5)).unwrap();
            assert!(
                sm.put(0, &Quantity::with_unit(1.0, Unit::new("Hz").unwrap()))
                    .is_err()
            );
            let mut am = ArrayQuantColumnMut::new(&mut table, "A").unwrap();
            am.put(
                0,
                &[Quantity::dimensionless(1.0), Quantity::dimensionless(2.0)],
            )
            .unwrap();
            assert!(
                am.put(
                    0,
                    &[
                        Quantity::with_unit(1.0, Unit::new("Hz").unwrap()),
                        Quantity::dimensionless(2.0),
                    ]
                )
                .is_err()
            );
        }

        let s = ScalarQuantColumn::new(&table, "S").unwrap();
        assert_eq!(s.get(0).unwrap().value(), 3.5);
        // ArrayQuantColumn::with_unit must enforce target unit compatibility on empty fixed_units.
        let a_bad = ArrayQuantColumn::with_unit(&table, "A", "Hz").unwrap();
        assert!(a_bad.get(0).is_err());
    }

    #[test]
    fn has_quanta_matches_reconstruct_and_rejects_empty_variable_units() {
        let schema = TableSchema::new(vec![
            ColumnSchema::scalar("X", PrimitiveType::Float32),
            ColumnSchema::array_variable("V", PrimitiveType::Float32, Some(2)),
            ColumnSchema::array_variable("VU", PrimitiveType::String, Some(2)),
        ])
        .unwrap();
        let mut table = crate::Table::with_schema(schema);

        // Writing empty VariableUnits must error.
        assert!(
            TableQuantumDesc::with_variable_units("X", "")
                .write(&mut table)
                .is_err()
        );

        // Wrong-type QuantumUnits keyword: has_quanta must match reconstruct (false/None).
        let mut kw = casa_core::RecordValue::default();
        kw.upsert("QuantumUnits", Value::Scalar(ScalarValue::Int32(42)));
        table.set_column_keywords("X", kw);
        assert!(!TableQuantumDesc::has_quanta(&table, "X"));
        assert!(TableQuantumDesc::reconstruct(&table, "X").is_none());

        // Float32 scalar and array writes succeed via QuantColumnMut.
        TableQuantumDesc::with_unit("X", "m")
            .write(&mut table)
            .unwrap();
        TableQuantumDesc::with_variable_units("V", "VU")
            .write(&mut table)
            .unwrap();
        table
            .add_row(casa_core::RecordValue::new(vec![
                casa_core::RecordField::new("X", Value::Scalar(ScalarValue::Float32(0.0))),
                casa_core::RecordField::new(
                    "V",
                    Value::Array(ArrayValue::Float32(casa_core::ArrayD::zeros(vec![2, 3]))),
                ),
                casa_core::RecordField::new(
                    "VU",
                    Value::Array(ArrayValue::String(casa_core::ArrayD::from_elem(
                        vec![3, 2],
                        "m".to_string(),
                    ))),
                ),
            ]))
            .unwrap();

        {
            let mut sm = ScalarQuantColumnMut::new(&mut table, "X").unwrap();
            sm.put(0, &Quantity::with_unit(2.0, Unit::new("km").unwrap()))
                .unwrap();
        }
        assert!(
            (ScalarQuantColumn::new(&table, "X")
                .unwrap()
                .get(0)
                .unwrap()
                .value()
                - 2000.0)
                .abs()
                < 1e-3
        );
        // Transposed variable unit array shape [3, 2] vs [2, 3] must be rejected.
        let reader = ArrayQuantColumn::new(&table, "V").unwrap();
        assert!(reader.get(0).is_err());
    }
}
