// SPDX-License-Identifier: LGPL-3.0-or-later
//! The measure and quantum columns of a component list, read as casacore's
//! `ScalarMeasColumn` and `ScalarQuantColumn`/`ArrayQuantColumn` read them.
//!
//! casa-tables' measure accessors read array cells only and ignore
//! `QuantumUnits`, while a component list's `Reference_Frequency` is a scalar
//! `Double` column. These readers honour what casacore honours: the
//! `QuantumUnits` of the value column (default the measure's own units), and a
//! reference that is fixed (`MEASINFO.Ref`) or read per row from a string or
//! integer column (`MEASINFO.VarRefCol`).

use std::path::Path;

use casa_core::measures::direction::{DirectionRef, MDirection};
use casa_core::measures::frequency::{FrequencyRef, MFrequency};
use casa_core::quanta::{Dimension, Quantity, Unit, UnitDim};
use casa_core::{ArrayValue, ScalarValue, Value};
use casa_measures::table_measures::{MeasRefDesc, MeasureType, TableMeasDesc};
use casa_tables::Table;
use casa_tables::table_quantum::TableQuantumDesc;

use crate::error::ComponentListError;
use crate::spectrum::FREQUENCY_DIM;

/// Where a measure column's reference frame comes from.
#[derive(Debug, Clone)]
enum Reference {
    Fixed(String),
    StringColumn(String),
    IntColumn {
        column: String,
        types: Vec<String>,
        codes: Vec<i32>,
    },
}

/// A scalar measure column: one direction or frequency per row.
#[derive(Debug, Clone)]
pub(super) struct MeasureColumn {
    column: &'static str,
    measure: MeasureType,
    /// Factors taking each stored value to radians or hertz (`[f0, f1]` for
    /// direction, `[f0, 1.0]` for frequency).
    to_si: [f64; 2],
    reference: Reference,
}

impl MeasureColumn {
    /// Attach to `column`, which must carry `MEASINFO` of type `measure`.
    pub(super) fn attach(
        table: &Table,
        path: &Path,
        column: &'static str,
        measure: MeasureType,
    ) -> Result<Self, ComponentListError> {
        let keyword_error = |reason: String| ComponentListError::ColumnKeywords {
            path: path.to_path_buf(),
            column: column.to_string(),
            reason,
        };
        let desc = TableMeasDesc::reconstruct(table, column)
            .ok_or_else(|| keyword_error("no MEASINFO measure description".to_string()))?;
        if desc.measure_type() != measure {
            return Err(keyword_error(format!(
                "MEASINFO describes a {} measure, not a {}",
                desc.measure_type().as_str(),
                measure.as_str()
            )));
        }
        if desc.offset_desc().is_some() {
            return Err(keyword_error(
                "measure offsets are not used by component lists and are not supported".to_string(),
            ));
        }
        let has_column = |name: &str| {
            table
                .schema()
                .is_some_and(|schema| schema.contains_column(name))
        };
        let reference = match desc.ref_desc() {
            MeasRefDesc::Fixed { refer } => Reference::Fixed(refer.clone()),
            MeasRefDesc::VariableString { ref_column } => {
                if !has_column(ref_column) {
                    return Err(keyword_error(format!(
                        "MEASINFO.VarRefCol names unknown column {ref_column:?}"
                    )));
                }
                Reference::StringColumn(ref_column.clone())
            }
            MeasRefDesc::VariableInt {
                ref_column,
                tab_ref_types,
                tab_ref_codes,
            } => {
                if !has_column(ref_column) {
                    return Err(keyword_error(format!(
                        "MEASINFO.VarRefCol names unknown column {ref_column:?}"
                    )));
                }
                if tab_ref_types.len() != tab_ref_codes.len() {
                    return Err(keyword_error(format!(
                        "MEASINFO TabRefTypes ({}) and TabRefCodes ({}) differ in length",
                        tab_ref_types.len(),
                        tab_ref_codes.len()
                    )));
                }
                Reference::IntColumn {
                    column: ref_column.clone(),
                    types: tab_ref_types.clone(),
                    codes: tab_ref_codes.clone(),
                }
            }
        };
        let units = measure_units(table, column, measure).map_err(keyword_error)?;
        let (expected_dim, si) = match measure {
            MeasureType::Direction => (UnitDim::basis(Dimension::Angle), "rad"),
            _ => (FREQUENCY_DIM, "Hz"),
        };
        let count = measure.values_per_measure();
        let factors = conversion_factors(&units, count, expected_dim, si).map_err(keyword_error)?;
        let to_si = match factors.as_slice() {
            [f0] => [*f0, 1.0],
            [f0, f1] => [*f0, *f1],
            _ => return Err(keyword_error(format!("unexpected measure arity {count}"))),
        };
        Ok(Self {
            column,
            measure,
            to_si,
            reference,
        })
    }

    /// The direction at `row`.
    pub(super) fn direction(
        &self,
        table: &Table,
        path: &Path,
        row: usize,
    ) -> Result<MDirection, ComponentListError> {
        let raw = self.fixed_values::<2>(table, path, row)?;
        let reference = self.reference(table, path, row)?;
        let refer = reference
            .parse::<DirectionRef>()
            .map_err(|_| cell_error(path, row, self.column, unsupported_frame(&reference)))?;
        Ok(MDirection::from_angles(
            raw[0] * self.to_si[0],
            raw[1] * self.to_si[1],
            refer,
        ))
    }

    /// The frequency at `row`. A one-value measure may sit in a scalar column,
    /// as `ScalarMeasColumn` allows.
    pub(super) fn frequency(
        &self,
        table: &Table,
        path: &Path,
        row: usize,
    ) -> Result<MFrequency, ComponentListError> {
        let [raw] = self.fixed_values::<1>(table, path, row)?;
        let reference = self.reference(table, path, row)?;
        let refer = reference
            .parse::<FrequencyRef>()
            .map_err(|_| cell_error(path, row, self.column, unsupported_frame(&reference)))?;
        Ok(MFrequency::new(raw * self.to_si[0], refer))
    }

    fn fixed_values<const N: usize>(
        &self,
        table: &Table,
        path: &Path,
        row: usize,
    ) -> Result<[f64; N], ComponentListError> {
        match cell(table, path, row, self.column)? {
            Value::Scalar(scalar) => match scalar_f64(scalar) {
                Some(value) if N == 1 => Ok([value; N]),
                Some(_) => Err(cell_error(
                    path,
                    row,
                    self.column,
                    format!("expected {N} values, got 1"),
                )),
                None => Err(cell_error(
                    path,
                    row,
                    self.column,
                    "expected a real number".to_string(),
                )),
            },
            Value::Array(array) => fixed_real_array(array, path, row, self.column),
            _ => Err(cell_error(
                path,
                row,
                self.column,
                "expected a number or array".to_string(),
            )),
        }
    }

    fn reference(
        &self,
        table: &Table,
        path: &Path,
        row: usize,
    ) -> Result<String, ComponentListError> {
        match &self.reference {
            Reference::Fixed(refer) => Ok(refer.clone()),
            Reference::StringColumn(column) => match cell(table, path, row, column)? {
                Value::Scalar(ScalarValue::String(refer)) => Ok(refer.clone()),
                _ => Err(cell_error(
                    path,
                    row,
                    column,
                    "expected a frame name".to_string(),
                )),
            },
            Reference::IntColumn {
                column,
                types,
                codes,
            } => {
                let code = match cell(table, path, row, column)? {
                    Value::Scalar(scalar) => scalar_i32(scalar),
                    _ => None,
                }
                .ok_or_else(|| {
                    cell_error(path, row, column, "expected a frame code".to_string())
                })?;
                if self.measure == MeasureType::Frequency {
                    return casa_measures::table_measures::frequency_ref_for_table_code(
                        types, codes, code,
                    )
                    .map(|frame| frame.as_str().to_string())
                    .ok_or_else(|| {
                        cell_error(path, row, column, format!("unknown frame code {code}"))
                    });
                }
                if !codes.is_empty() {
                    return codes
                        .iter()
                        .position(|candidate| *candidate == code)
                        .and_then(|position| types.get(position).cloned())
                        .ok_or_else(|| {
                            cell_error(path, row, column, format!("unknown frame code {code}"))
                        });
                }
                DirectionRef::from_casacore_code(code)
                    .map(|refer| refer.as_str().to_string())
                    .ok_or_else(|| {
                        cell_error(path, row, column, format!("unknown frame code {code}"))
                    })
            }
        }
    }
}

/// Pre-attached unit metadata for a quantum column (`Direction_Error` or
/// `Frequency_Error`), avoiding per-row keyword reconstruction.
#[derive(Debug, Clone)]
pub(super) struct QuantumColumn {
    column: &'static str,
    source: QuantumUnitsSource,
}

#[derive(Debug, Clone)]
enum QuantumUnitsSource {
    Missing,
    Fixed(Vec<String>),
    Variable(String),
}

impl QuantumColumn {
    /// Attach to `column`. A missing `VariableUnits` companion column is
    /// rejected immediately (matching `TableQuantum::checkUnitsColumn`), while
    /// completely absent quantum keywords fail only when a row is read.
    pub(super) fn attach(
        table: &Table,
        path: &Path,
        column: &'static str,
    ) -> Result<Self, ComponentListError> {
        let source = match TableQuantumDesc::reconstruct(table, column) {
            Some(desc) => match desc.unit_column_name() {
                Some(units_column) => {
                    if !table
                        .schema()
                        .is_some_and(|schema| schema.contains_column(units_column))
                    {
                        return Err(ComponentListError::ColumnKeywords {
                            path: path.to_path_buf(),
                            column: column.to_string(),
                            reason: format!("VariableUnits names unknown column {units_column:?}"),
                        });
                    }
                    QuantumUnitsSource::Variable(units_column.to_string())
                }
                None => QuantumUnitsSource::Fixed(desc.units().to_vec()),
            },
            None => QuantumUnitsSource::Missing,
        };
        Ok(Self { column, source })
    }

    /// `N` unit strings for the quantum cell at `row`, broadcasting a single
    /// unit across all `N` elements as casacore's `ArrayQuantColumn` does.
    pub(super) fn units<'a, const N: usize>(
        &'a self,
        table: &'a Table,
        path: &Path,
        row: usize,
    ) -> Result<[&'a str; N], ComponentListError> {
        fn collect<'a, const N: usize>(
            len: usize,
            mut iter: impl Iterator<Item = &'a str>,
            path: &Path,
            row: usize,
            column: &str,
        ) -> Result<[&'a str; N], ComponentListError> {
            match len {
                length if length == N => {
                    Ok(std::array::from_fn(|_| iter.next().expect("checked len")))
                }
                1 => Ok([iter.next().expect("single unit"); N]),
                length => Err(cell_error(
                    path,
                    row,
                    column,
                    format!("expected {N} units, got {length}"),
                )),
            }
        }
        match &self.source {
            QuantumUnitsSource::Missing => Err(ComponentListError::ColumnKeywords {
                path: path.to_path_buf(),
                column: self.column.to_string(),
                reason: "no QuantumUnits or VariableUnits keyword".to_string(),
            }),
            QuantumUnitsSource::Fixed(units) => collect(
                units.len(),
                units.iter().map(String::as_str),
                path,
                row,
                self.column,
            ),
            QuantumUnitsSource::Variable(units_column) => {
                match cell(table, path, row, units_column)? {
                    Value::Scalar(ScalarValue::String(unit)) => Ok([unit.as_str(); N]),
                    Value::Array(ArrayValue::String(units)) => collect(
                        units.len(),
                        units.iter().map(String::as_str),
                        path,
                        row,
                        self.column,
                    ),
                    _ => Err(cell_error(
                        path,
                        row,
                        units_column,
                        "expected unit names".to_string(),
                    )),
                }
            }
        }
    }
}

pub(super) fn fixed_real_array<const N: usize>(
    array: &ArrayValue,
    path: &Path,
    row: usize,
    column: &str,
) -> Result<[f64; N], ComponentListError> {
    match array_f64_fixed::<N>(array) {
        Some(Ok(values)) => Ok(values),
        Some(Err(actual)) => Err(cell_error(
            path,
            row,
            column,
            format!("expected {N} values, got {actual}"),
        )),
        None => Err(cell_error(
            path,
            row,
            column,
            "expected a real array".to_string(),
        )),
    }
}

/// Extract fixed `QuantumUnits` for a measure column, refusing `VariableUnits`
/// and malformed `QuantumUnits` rather than silently defaulting to SI units.
fn measure_units(table: &Table, column: &str, measure: MeasureType) -> Result<Vec<String>, String> {
    let Some(keywords) = table.column_keywords(column) else {
        return Ok(measure.default_units());
    };
    if keywords.get("VariableUnits").is_some() {
        return Err("variable units are not supported on measure columns".to_string());
    }
    match keywords.get("QuantumUnits") {
        None => Ok(measure.default_units()),
        Some(Value::Array(ArrayValue::String(units))) => Ok(units.iter().cloned().collect()),
        Some(_) => Err("QuantumUnits must be a string array".to_string()),
    }
}

/// A quantity from a value and a unit name.
pub(super) fn quantity(
    path: &Path,
    row: usize,
    column: &str,
    value: f64,
    unit: &str,
) -> Result<Quantity, ComponentListError> {
    Quantity::new(value, unit).map_err(|error| {
        cell_error(
            path,
            row,
            column,
            format!("cannot parse unit {unit:?}: {error}"),
        )
    })
}

/// A direction's longitude and latitude as casacore stores them
/// (`MVDirection::get`): `atan2(y, x)` in (−π, π] and `atan2(z, hypot(x, y))`
/// in [−π/2, π/2], from the direction cosines.
pub(crate) fn casacore_angles(direction: &MDirection) -> [f64; 2] {
    let [x, y, z] = direction.cosines();
    let longitude = if x != 0.0 || y != 0.0 {
        y.atan2(x)
    } else {
        0.0
    };
    [longitude, z.atan2(x.hypot(y))]
}

/// The cell at `row` of `column`.
pub(super) fn cell<'a>(
    table: &'a Table,
    path: &Path,
    row: usize,
    column: &str,
) -> Result<&'a Value, ComponentListError> {
    table
        .cell_accessor(row, column)
        .and_then(|cell| cell.value())
        .map_err(|source| ComponentListError::Table {
            path: path.to_path_buf(),
            source,
        })?
        .ok_or_else(|| cell_error(path, row, column, "the cell is undefined".to_string()))
}

pub(super) fn cell_error(
    path: &Path,
    row: usize,
    column: &str,
    reason: String,
) -> ComponentListError {
    ComponentListError::Cell {
        path: path.to_path_buf(),
        row,
        column: column.to_string(),
        reason,
    }
}

pub(super) fn array_f64(array: &ArrayValue) -> Option<Vec<f64>> {
    match array {
        ArrayValue::Float64(values) => Some(values.iter().copied().collect()),
        ArrayValue::Float32(values) => Some(values.iter().map(|value| f64::from(*value)).collect()),
        ArrayValue::Int32(values) => Some(values.iter().map(|value| f64::from(*value)).collect()),
        ArrayValue::Int64(values) => Some(values.iter().map(|value| *value as f64).collect()),
        ArrayValue::UInt32(values) => Some(values.iter().map(|value| f64::from(*value)).collect()),
        _ => None,
    }
}

pub(super) fn array_f64_len(array: &ArrayValue) -> Option<usize> {
    match array {
        ArrayValue::Float64(values) => Some(values.len()),
        ArrayValue::Float32(values) => Some(values.len()),
        ArrayValue::Int32(values) => Some(values.len()),
        ArrayValue::Int64(values) => Some(values.len()),
        ArrayValue::UInt32(values) => Some(values.len()),
        _ => None,
    }
}

pub(super) fn array_f64_fixed<const N: usize>(
    array: &ArrayValue,
) -> Option<Result<[f64; N], usize>> {
    fn collect<const N: usize>(mut iter: impl Iterator<Item = f64>) -> [f64; N] {
        std::array::from_fn(|_| iter.next().expect("checked length"))
    }
    match array {
        ArrayValue::Float64(values) if values.len() == N => {
            Some(Ok(collect(values.iter().copied())))
        }
        ArrayValue::Float32(values) if values.len() == N => {
            Some(Ok(collect(values.iter().map(|&v| f64::from(v)))))
        }
        ArrayValue::Int32(values) if values.len() == N => {
            Some(Ok(collect(values.iter().map(|&v| f64::from(v)))))
        }
        ArrayValue::Int64(values) if values.len() == N => {
            Some(Ok(collect(values.iter().map(|&v| v as f64))))
        }
        ArrayValue::UInt32(values) if values.len() == N => {
            Some(Ok(collect(values.iter().map(|&v| f64::from(v)))))
        }
        other => array_f64_len(other).map(Err),
    }
}

pub(super) fn scalar_f64(scalar: &ScalarValue) -> Option<f64> {
    match scalar {
        ScalarValue::Float64(value) => Some(*value),
        ScalarValue::Float32(value) => Some(f64::from(*value)),
        ScalarValue::Int32(value) => Some(f64::from(*value)),
        ScalarValue::Int64(value) => Some(*value as f64),
        ScalarValue::UInt32(value) => Some(f64::from(*value)),
        _ => None,
    }
}

fn scalar_i32(scalar: &ScalarValue) -> Option<i32> {
    match scalar {
        ScalarValue::Int32(value) => Some(*value),
        ScalarValue::UInt32(value) => i32::try_from(*value).ok(),
        ScalarValue::Int64(value) => i32::try_from(*value).ok(),
        ScalarValue::Int16(value) => Some(i32::from(*value)),
        ScalarValue::UInt16(value) => Some(i32::from(*value)),
        ScalarValue::UInt8(value) => Some(i32::from(*value)),
        _ => None,
    }
}

fn unsupported_frame(reference: &str) -> String {
    format!("the frame {reference:?} is not one casa-core supports")
}

/// Factors converting each of `count` stored values in `units` to coherent SI
/// (`rad` or `Hz`), checked against immutable `expected_dim` so user unit
/// overrides of `rad`/`Hz` cannot distort the dimension or scale.
fn conversion_factors(
    units: &[String],
    count: usize,
    expected_dim: UnitDim,
    si: &str,
) -> Result<Vec<f64>, String> {
    let units: Vec<&String> = match units.len() {
        length if length == count => units.iter().collect(),
        1 => vec![&units[0]; count],
        length => {
            return Err(format!(
                "QuantumUnits holds {length} units for {count} values"
            ));
        }
    };
    units
        .into_iter()
        .map(|unit| {
            let parsed = Unit::new(unit).map_err(|error| format!("unit {unit:?}: {error}"))?;
            if parsed.val().dim != expected_dim {
                return Err(format!("unit {unit:?} is not convertible to {si}"));
            }
            let factor = parsed.val().factor;
            if !factor.is_finite() || factor <= 0.0 {
                return Err(format!("unit {unit:?} has non-positive scale {factor}"));
            }
            Ok(factor)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stored_angles_follow_casacore_atan2_convention_and_preserve_pole_precision() {
        // RA 20h is stored as -60 degrees, as casacore's MVDirection::get gives.
        let direction = MDirection::from_angles(300.0_f64.to_radians(), -0.5, DirectionRef::J2000);
        let [longitude, latitude] = casacore_angles(&direction);
        assert!(
            (longitude + 60.0_f64.to_radians()).abs() < 1e-15,
            "{longitude}"
        );
        assert!((latitude + 0.5).abs() < 1e-15);
        let pole = MDirection::from_cosines([0.0, 0.0, 1.0], DirectionRef::J2000);
        assert_eq!(casacore_angles(&pole), [0.0, std::f64::consts::FRAC_PI_2]);
        // Near-pole precision: 1e-9 rad from the north pole would collapse to
        // pi/2 under naive asin(z).
        let near_pole = MDirection::from_angles(
            0.25,
            std::f64::consts::FRAC_PI_2 - 1.0e-9,
            DirectionRef::J2000,
        );
        let [_, near_lat] = casacore_angles(&near_pole);
        assert!(
            (near_lat - (std::f64::consts::FRAC_PI_2 - 1.0e-9)).abs() < 1e-15,
            "{near_lat}"
        );
    }

    #[test]
    fn conversion_factors_honour_quantum_units() {
        let angle_dim = UnitDim::basis(Dimension::Angle);
        let factors =
            conversion_factors(&["deg".to_string(), "rad".to_string()], 2, angle_dim, "rad")
                .expect("angles");
        assert!((factors[0] - 1.0_f64.to_radians()).abs() < 1e-18);
        assert_eq!(factors[1], 1.0);
        assert_eq!(
            conversion_factors(&["GHz".to_string()], 1, FREQUENCY_DIM, "Hz"),
            Ok(vec![1.0e9])
        );
        assert!(conversion_factors(&["m".to_string()], 1, FREQUENCY_DIM, "Hz").is_err());
    }

    #[test]
    fn numeric_helpers_accept_int64_and_uint32_and_check_fixed_lengths() {
        assert_eq!(scalar_f64(&ScalarValue::Int64(3_000_000_000)), Some(3.0e9));
        assert_eq!(scalar_f64(&ScalarValue::UInt32(3_000_000_000)), Some(3.0e9));
        let wide = ArrayValue::from_i64_vec(vec![3_000_000_000, 4_000_000_000]);
        assert_eq!(array_f64(&wide), Some(vec![3.0e9, 4.0e9]));
        assert_eq!(array_f64_fixed::<2>(&wide), Some(Ok([3.0e9, 4.0e9])));
        assert_eq!(array_f64_fixed::<1>(&wide), Some(Err(2)));
        assert_eq!(scalar_i32(&ScalarValue::Int64(5)), Some(5));
        assert_eq!(scalar_i32(&ScalarValue::Int64(i64::MAX)), None);
    }
}
