// SPDX-License-Identifier: LGPL-3.0-or-later
//! Typed accessor for the POSITION column in the ANTENNA subtable.
//!
//! Returns antenna positions as [`MPosition`], respecting `MEASINFO`
//! (`ITRF`, `WGS84`, or variable per-row references) and `QuantumUnits`.
//!
//! Cf. C++ `MSAntennaColumns::positionMeas()`.

use casa_core::measures::{MPosition, PositionRef};
use casa_measures::table_measures::MeasureType;
use casa_tables::Table;

use crate::error::MsResult;
use crate::subtables::get_array;

use super::ColumnMeasureRef;

/// Typed accessor for the POSITION column.
pub struct AntennaPositionColumn<'a> {
    table: &'a Table,
    reference: ColumnMeasureRef,
}

impl<'a> AntennaPositionColumn<'a> {
    /// Create a POSITION column accessor over the ANTENNA subtable.
    pub fn new(table: &'a Table) -> Self {
        Self {
            table,
            reference: ColumnMeasureRef::read(table, "ANTENNA", "POSITION", MeasureType::Position),
        }
    }

    /// Read the antenna position as an [`MPosition`] for the given row.
    pub fn get_position(&self, row: usize) -> MsResult<MPosition> {
        let arr = get_array(self.table, row, "POSITION")?;
        let [x, y, z] = super::extract_f64_triple(arr, "ANTENNA", "POSITION")?;
        let refer = self.reference.resolve(
            self.table,
            row,
            PositionRef::ITRF,
            PositionRef::from_casacore_code,
        )?;
        match refer {
            PositionRef::ITRF => {
                let [sx, sy, sz] =
                    super::quantum_unit_scales(self.table, "POSITION", row, ["m"; 3])?;
                Ok(MPosition::new_itrf(x * sx, y * sy, z * sz))
            }
            PositionRef::WGS84 => {
                if let Ok([sx, sy, sz]) =
                    super::quantum_unit_scales(self.table, "POSITION", row, ["m"; 3])
                {
                    let [mx, my, mz] = [x / sx.recip(), y / sy.recip(), z / sz.recip()];
                    let vector = if mx == 0.0 && my == 0.0 {
                        [0.0, 0.0, mz]
                    } else {
                        [mx, my, mz]
                    };
                    Ok(MPosition::from_wgs84_vector(vector))
                } else {
                    let [sh, slon, slat] = super::quantum_unit_scales(
                        self.table,
                        "POSITION",
                        row,
                        ["m", "rad", "rad"],
                    )?;
                    Ok(MPosition::new_wgs84(y * slon, z * slat, x * sh))
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::column_def::build_table_schema;
    use crate::error::MsError;
    use crate::schema;
    use crate::subtables::antenna::MsAntennaMut;
    use casa_core::{ArrayValue, PrimitiveType, RecordField, RecordValue, ScalarValue, Value};
    use casa_measures::table_measures::TableMeasDesc;
    use casa_tables::table_quantum::TableQuantumDesc;
    use casa_tables::{ColumnSchema, TableSchema};
    use ndarray::{ArrayD, ShapeBuilder};

    #[test]
    fn read_position_as_mposition() {
        let schema = build_table_schema(schema::antenna::REQUIRED_COLUMNS).expect("valid schema");
        let mut table = Table::with_schema(schema);

        let mut ant = MsAntennaMut::new(&mut table);
        ant.add_antenna(
            "ANT1",
            "PAD1",
            "GROUND-BASED",
            "ALT-AZ",
            [2225142.0, -5440307.0, -2481029.0],
            [0.0, 0.0, 0.0],
            25.0,
        )
        .unwrap();

        let col = AntennaPositionColumn::new(&table);
        let pos = col.get_position(0).unwrap();
        assert_eq!(pos.refer(), PositionRef::ITRF);
        let vals = pos.values();
        assert!((vals[0] - 2225142.0).abs() < 1e-6);
        assert!((vals[1] - (-5440307.0)).abs() < 1e-6);
        assert!((vals[2] - (-2481029.0)).abs() < 1e-6);
    }

    #[test]
    fn rejects_wrong_rank_and_accepts_strided_1d_triple() {
        let schema = TableSchema::new(vec![ColumnSchema::array_variable(
            "POSITION",
            PrimitiveType::Float64,
            None,
        )])
        .unwrap();
        let mut table = Table::with_schema(schema);
        table
            .add_row(RecordValue::new(vec![RecordField::new(
                "POSITION",
                Value::Array(ArrayValue::Float64(
                    ArrayD::from_shape_vec(vec![1, 3], vec![1.0, 2.0, 3.0]).unwrap(),
                )),
            )]))
            .unwrap();
        let mut strided =
            ArrayD::from_shape_vec(vec![6].f(), vec![10.0, 0.0, 20.0, 0.0, 30.0, 0.0]).unwrap();
        strided.slice_axis_inplace(ndarray::Axis(0), ndarray::Slice::new(0, None, 2));
        assert!(strided.as_slice().is_none());
        table
            .add_row(RecordValue::new(vec![RecordField::new(
                "POSITION",
                Value::Array(ArrayValue::Float64(strided)),
            )]))
            .unwrap();

        let col = AntennaPositionColumn::new(&table);
        assert!(matches!(
            col.get_position(0),
            Err(MsError::ColumnTypeMismatch { expected, .. }) if expected == "f64[3]"
        ));
        assert_eq!(col.get_position(1).unwrap().values(), [10.0, 20.0, 30.0]);
    }

    #[test]
    fn respects_wgs84_measinfo_and_quantum_units() {
        let schema = TableSchema::new(vec![ColumnSchema::array_fixed(
            "POSITION",
            PrimitiveType::Float64,
            vec![3],
        )])
        .unwrap();
        let mut table = Table::with_schema(schema.clone());
        TableQuantumDesc::with_units("POSITION", &["km", "cm", "m"])
            .write(&mut table)
            .unwrap();
        table
            .add_row(RecordValue::new(vec![RecordField::new(
                "POSITION",
                Value::Array(ArrayValue::Float64(
                    ArrayD::from_shape_vec(vec![3], vec![2.0, 300.0, 4.0]).unwrap(),
                )),
            )]))
            .unwrap();
        let itrf = AntennaPositionColumn::new(&table).get_position(0).unwrap();
        assert_eq!(itrf.refer(), PositionRef::ITRF);
        assert!((itrf.values()[0] - 2000.0).abs() < 1e-9);
        assert!((itrf.values()[1] - 3.0).abs() < 1e-9);
        assert!((itrf.values()[2] - 4.0).abs() < 1e-9);

        let mut wgs_table = Table::with_schema(schema);
        TableMeasDesc::new_fixed("POSITION", MeasureType::Position, "WGS84")
            .write(&mut wgs_table)
            .unwrap();
        TableQuantumDesc::with_units("POSITION", &["m", "deg", "deg"])
            .write(&mut wgs_table)
            .unwrap();
        // Casacore spherical MVPosition order: [height, lon, lat]
        wgs_table
            .add_row(RecordValue::new(vec![RecordField::new(
                "POSITION",
                Value::Array(ArrayValue::Float64(
                    ArrayD::from_shape_vec(vec![3], vec![500.0, 90.0, -30.0]).unwrap(),
                )),
            )]))
            .unwrap();
        let wgs = AntennaPositionColumn::new(&wgs_table)
            .get_position(0)
            .unwrap();
        assert_eq!(wgs.refer(), PositionRef::WGS84);
        assert!((wgs.values()[0] - std::f64::consts::FRAC_PI_2).abs() < 1e-14);
        assert!((wgs.values()[1] + std::f64::consts::FRAC_PI_6).abs() < 1e-14);
        assert!((wgs.values()[2] - 500.0).abs() < 1e-12);
    }

    #[test]
    fn rejects_invalid_position_measinfo() {
        let schema = TableSchema::new(vec![ColumnSchema::array_fixed(
            "POSITION",
            PrimitiveType::Float64,
            vec![3],
        )])
        .unwrap();
        let mut table = Table::with_schema(schema);
        table.set_column_keywords(
            "POSITION",
            RecordValue::new(vec![RecordField::new(
                "MEASINFO",
                Value::Scalar(ScalarValue::Int32(42)),
            )]),
        );
        table
            .add_row(RecordValue::new(vec![RecordField::new(
                "POSITION",
                Value::Array(ArrayValue::Float64(
                    ArrayD::from_shape_vec(vec![3], vec![1.0, 2.0, 3.0]).unwrap(),
                )),
            )]))
            .unwrap();

        let err = AntennaPositionColumn::new(&table)
            .get_position(0)
            .unwrap_err();
        assert!(err.to_string().contains("invalid MEASINFO"), "{err}");
    }
}
