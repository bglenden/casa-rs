// SPDX-License-Identifier: LGPL-3.0-or-later
//! Typed accessors for direction columns (PHASE_DIR, DELAY_DIR, REFERENCE_DIR).
//!
//! Direction columns in the FIELD subtable store polynomial coefficients
//! with shape `[2, NUM_POLY+1]`. The constant term gives the direction
//! at the reference time; higher-order terms give rates.
//!
//! Cf. C++ `MSFieldColumns::phaseDirMeas()`.

use casa_core::ArrayValue;
use casa_core::measures::direction::MDirection;
use casa_tables::Table;
use ndarray::ArrayD;

use crate::derived::engine::resolve_direction_reference;
use crate::error::{MsError, MsResult};
use crate::subtables::get_array;

/// Typed accessor for a direction column (polynomial in time).
pub struct DirectionColumn<'a> {
    table: &'a Table,
    column: &'static str,
}

impl<'a> DirectionColumn<'a> {
    /// Create a PHASE_DIR column accessor.
    pub fn phase_dir(table: &'a Table) -> Self {
        Self {
            table,
            column: "PHASE_DIR",
        }
    }

    /// Create a DELAY_DIR column accessor.
    pub fn delay_dir(table: &'a Table) -> Self {
        Self {
            table,
            column: "DELAY_DIR",
        }
    }

    /// Create a REFERENCE_DIR column accessor.
    pub fn reference_dir(table: &'a Table) -> Self {
        Self {
            table,
            column: "REFERENCE_DIR",
        }
    }

    /// Read the direction at the constant term (t=0) as [`MDirection`].
    ///
    /// This extracts the first column of the polynomial (the direction
    /// at the reference time), converts `QuantumUnits` to radians when
    /// declared, and resolves the row's frame from `MEASINFO` (defaulting to
    /// `J2000` when absent).
    pub fn get_direction(&self, row: usize) -> MsResult<MDirection> {
        let (lon, lat) = self.get_angles(row)?;
        let refer = resolve_direction_reference(self.table, "FIELD", self.column, row)?;
        Ok(MDirection::from_angles(lon, lat, refer))
    }

    /// The constant term's stored longitude and latitude in radians, as
    /// written: [`Self::get_direction`]'s angles without its round trip
    /// through direction cosines.
    pub fn get_angles(&self, row: usize) -> MsResult<(f64, f64)> {
        let arr = direction_matrix(get_array(self.table, row, self.column)?, self.column)?;
        let [lon_scale, lat_scale] =
            super::quantum_unit_scales(self.table, self.column, row, ["rad", "rad"])?;
        Ok((arr[[0, 0]] * lon_scale, arr[[1, 0]] * lat_scale))
    }

    /// Evaluate the direction polynomial at time offset `dt` seconds
    /// from the TIME reference.
    ///
    /// For `NUM_POLY == 0`, this returns the same as `get_direction()`.
    /// For higher orders, evaluates:
    ///   lon(dt) = lon0 + lon1*dt + lon2*dt^2 + ...
    ///   lat(dt) = lat0 + lat1*dt + lat2*dt^2 + ...
    pub fn get_direction_at(&self, row: usize, dt: f64) -> MsResult<MDirection> {
        let arr = direction_matrix(get_array(self.table, row, self.column)?, self.column)?;
        let (lon, lat) = evaluate_direction_polynomial(arr, dt);
        let [lon_scale, lat_scale] =
            super::quantum_unit_scales(self.table, self.column, row, ["rad", "rad"])?;
        let refer = resolve_direction_reference(self.table, "FIELD", self.column, row)?;
        Ok(MDirection::from_angles(
            lon * lon_scale,
            lat * lat_scale,
            refer,
        ))
    }
}

/// Validate a FIELD direction polynomial array (`Float64`, shape `[2, N]` with `N >= 1`).
fn direction_matrix<'a>(arr: &'a ArrayValue, col_name: &str) -> MsResult<&'a ArrayD<f64>> {
    match arr {
        ArrayValue::Float64(a) => {
            let shape = a.shape();
            // A polynomial of no terms (N = 0) has no constant term to read.
            if shape.len() != 2 || shape[0] != 2 || shape[1] == 0 {
                return Err(MsError::ColumnTypeMismatch {
                    column: col_name.to_string(),
                    table: "FIELD".to_string(),
                    expected: "shape [2, N]".to_string(),
                    found: format!("shape {shape:?}"),
                });
            }
            Ok(a)
        }
        other => Err(MsError::ColumnTypeMismatch {
            column: col_name.to_string(),
            table: "FIELD".to_string(),
            expected: "Float64 array".to_string(),
            found: format!("{:?}", other.primitive_type()),
        }),
    }
}

/// Evaluate a validated `[2, N]` (`N >= 1`) direction polynomial at `dt` via Horner's method.
fn evaluate_direction_polynomial(a: &ArrayD<f64>, dt: f64) -> (f64, f64) {
    let n_poly = a.shape()[1];
    let mut lon = a[[0, n_poly - 1]];
    let mut lat = a[[1, n_poly - 1]];
    for i in (0..n_poly - 1).rev() {
        lon = lon * dt + a[[0, i]];
        lat = lat * dt + a[[1, i]];
    }
    (lon, lat)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::column_def::build_table_schema;
    use crate::schema;
    use casa_core::measures::direction::DirectionRef;
    use casa_core::{PrimitiveType, RecordField, RecordValue, ScalarValue, Value};
    use casa_measures::table_measures::{MeasureType, TableMeasDesc};
    use casa_tables::table_quantum::TableQuantumDesc;
    use casa_tables::{ColumnSchema, TableSchema};
    use ndarray::ArrayD;

    fn make_field_table_with_direction(ra: f64, dec: f64) -> Table {
        let schema = build_table_schema(schema::field::REQUIRED_COLUMNS).expect("valid schema");
        let mut table = Table::with_schema(schema);

        let dir = ArrayValue::Float64(ArrayD::from_shape_vec(vec![2, 1], vec![ra, dec]).unwrap());

        let row = RecordValue::new(vec![
            RecordField::new("CODE", Value::Scalar(ScalarValue::String(String::new()))),
            RecordField::new("DELAY_DIR", Value::Array(dir.clone())),
            RecordField::new("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
            RecordField::new(
                "NAME",
                Value::Scalar(ScalarValue::String("test".to_string())),
            ),
            RecordField::new("NUM_POLY", Value::Scalar(ScalarValue::Int32(0))),
            RecordField::new("PHASE_DIR", Value::Array(dir.clone())),
            RecordField::new("REFERENCE_DIR", Value::Array(dir)),
            RecordField::new("SOURCE_ID", Value::Scalar(ScalarValue::Int32(0))),
            RecordField::new("TIME", Value::Scalar(ScalarValue::Float64(0.0))),
        ]);
        table.add_row(row).unwrap();
        table
    }

    #[test]
    fn constant_direction() {
        let ra = 1.5;
        let dec = 0.3;
        let table = make_field_table_with_direction(ra, dec);

        let col = DirectionColumn::phase_dir(&table);
        let dir = col.get_direction(0).unwrap();
        assert_eq!(dir.refer(), DirectionRef::J2000);

        // Convert back to angles and check
        let (lon, lat) = dir.as_angles();
        assert!((lon - ra).abs() < 1e-14);
        assert!((lat - dec).abs() < 1e-14);
    }

    #[test]
    fn polynomial_at_t0_matches_constant() {
        let ra = 2.0;
        let dec = -0.5;
        let table = make_field_table_with_direction(ra, dec);

        let col = DirectionColumn::phase_dir(&table);
        let dir_const = col.get_direction(0).unwrap();
        let dir_t0 = col.get_direction_at(0, 0.0).unwrap();

        let (lon1, lat1) = dir_const.as_angles();
        let (lon2, lat2) = dir_t0.as_angles();
        assert!((lon1 - lon2).abs() < 1e-14);
        assert!((lat1 - lat2).abs() < 1e-14);
    }

    #[test]
    fn respects_fixed_and_variable_measinfo_and_quantum_units() {
        let mut table = make_field_table_with_direction(90.0, -30.0);
        TableMeasDesc::new_fixed("PHASE_DIR", MeasureType::Direction, "ICRS")
            .write(&mut table)
            .unwrap();
        TableQuantumDesc::with_units("PHASE_DIR", &["deg", "deg"])
            .write(&mut table)
            .unwrap();

        let col = DirectionColumn::phase_dir(&table);
        let (lon, lat) = col.get_angles(0).unwrap();
        assert!((lon - std::f64::consts::FRAC_PI_2).abs() < 1e-14);
        assert!((lat + std::f64::consts::FRAC_PI_6).abs() < 1e-14);
        let dir = col.get_direction(0).unwrap();
        assert_eq!(dir.refer(), DirectionRef::ICRS);
        assert_eq!(
            col.get_direction_at(0, 5.0).unwrap().refer(),
            DirectionRef::ICRS
        );

        let schema = TableSchema::new(vec![
            ColumnSchema::array_variable("PHASE_DIR", PrimitiveType::Float64, Some(2)),
            ColumnSchema::scalar("PhaseDir_Ref", PrimitiveType::Int32),
        ])
        .unwrap();
        let mut var_table = Table::with_schema(schema);
        TableMeasDesc::new_variable_int(
            "PHASE_DIR",
            MeasureType::Direction,
            "PhaseDir_Ref",
            vec!["J2000".into(), "GALACTIC".into()],
            vec![0, 3],
        )
        .unwrap()
        .write(&mut var_table)
        .unwrap();
        let dir_cell =
            ArrayValue::Float64(ArrayD::from_shape_vec(vec![2, 1], vec![0.4, 0.2]).unwrap());
        var_table
            .add_row(RecordValue::new(vec![
                RecordField::new("PHASE_DIR", Value::Array(dir_cell.clone())),
                RecordField::new("PhaseDir_Ref", Value::Scalar(ScalarValue::Int32(0))),
            ]))
            .unwrap();
        var_table
            .add_row(RecordValue::new(vec![
                RecordField::new("PHASE_DIR", Value::Array(dir_cell)),
                RecordField::new("PhaseDir_Ref", Value::Scalar(ScalarValue::Int32(3))),
            ]))
            .unwrap();

        let var_col = DirectionColumn::phase_dir(&var_table);
        assert_eq!(
            var_col.get_direction(0).unwrap().refer(),
            DirectionRef::J2000
        );
        assert_eq!(
            var_col.get_direction(1).unwrap().refer(),
            DirectionRef::GALACTIC
        );
    }

    #[test]
    fn empty_polynomial_rejected_and_quadratic_evaluated() {
        let schema = TableSchema::new(vec![ColumnSchema::array_variable(
            "PHASE_DIR",
            PrimitiveType::Float64,
            Some(2),
        )])
        .unwrap();
        let mut table = Table::with_schema(schema);
        table
            .add_row(RecordValue::new(vec![RecordField::new(
                "PHASE_DIR",
                Value::Array(ArrayValue::Float64(
                    ArrayD::from_shape_vec(vec![2, 0], vec![]).unwrap(),
                )),
            )]))
            .unwrap();
        // Shape [2, 3]: lon(dt) = 0.1 + 0.01*dt + 0.002*dt^2, lat(dt) = -0.2 + 0.03*dt - 0.001*dt^2
        table
            .add_row(RecordValue::new(vec![RecordField::new(
                "PHASE_DIR",
                Value::Array(ArrayValue::Float64(
                    ArrayD::from_shape_vec(vec![2, 3], vec![0.1, 0.01, 0.002, -0.2, 0.03, -0.001])
                        .unwrap(),
                )),
            )]))
            .unwrap();

        let col = DirectionColumn::phase_dir(&table);
        assert!(matches!(
            col.get_direction_at(0, 0.0),
            Err(MsError::ColumnTypeMismatch { expected, .. }) if expected == "shape [2, N]"
        ));
        let (lon, lat) = col.get_direction_at(1, 2.0).unwrap().as_angles();
        assert!((lon - (0.1 + 0.02 + 0.008)).abs() < 1e-14);
        assert!((lat - (-0.2 + 0.06 - 0.004)).abs() < 1e-14);
    }
}
