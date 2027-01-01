// SPDX-License-Identifier: LGPL-3.0-or-later
//! Typed accessor for the UVW column.
//!
//! Returns UVW coordinates as `[f64; 3]` in meters, respecting `QuantumUnits`.
//!
//! Cf. C++ `MSMainColumns::uvw()`.

use casa_tables::Table;

use crate::error::MsResult;
use crate::subtables::get_array;

/// Typed accessor for the UVW column.
pub struct UvwColumn<'a> {
    table: &'a Table,
}

impl<'a> UvwColumn<'a> {
    /// Create a UVW column accessor.
    pub fn new(table: &'a Table) -> Self {
        Self { table }
    }

    /// Read the UVW coordinates for the given row as `[u, v, w]` in meters.
    pub fn get(&self, row: usize) -> MsResult<[f64; 3]> {
        let arr = get_array(self.table, row, "UVW")?;
        let [u, v, w] = super::extract_f64_triple(arr, "MAIN", "UVW")?;
        let [su, sv, sw] = super::quantum_unit_scales(self.table, "UVW", row, ["m"; 3])?;
        Ok([u * su, v * sv, w * sw])
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::MsError;
    use casa_core::{ArrayValue, PrimitiveType, RecordField, RecordValue, Value};
    use casa_tables::table_quantum::TableQuantumDesc;
    use casa_tables::{ColumnSchema, TableSchema};
    use ndarray::{ArrayD, ShapeBuilder};

    #[test]
    fn uvw_rejects_wrong_rank_accepts_strided_and_scales_units() {
        let schema = TableSchema::new(vec![ColumnSchema::array_variable(
            "UVW",
            PrimitiveType::Float64,
            None,
        )])
        .unwrap();
        let mut table = Table::with_schema(schema);
        TableQuantumDesc::with_unit("UVW", "km")
            .write(&mut table)
            .unwrap();
        table
            .add_row(RecordValue::new(vec![RecordField::new(
                "UVW",
                Value::Array(ArrayValue::Float64(
                    ArrayD::from_shape_vec(vec![1, 3], vec![1.0, 2.0, 3.0]).unwrap(),
                )),
            )]))
            .unwrap();
        let mut strided =
            ArrayD::from_shape_vec(vec![6].f(), vec![1.5, 0.0, -2.5, 0.0, 3.0, 0.0]).unwrap();
        strided.slice_axis_inplace(ndarray::Axis(0), ndarray::Slice::new(0, None, 2));
        table
            .add_row(RecordValue::new(vec![RecordField::new(
                "UVW",
                Value::Array(ArrayValue::Float64(strided)),
            )]))
            .unwrap();

        let col = UvwColumn::new(&table);
        assert!(matches!(
            col.get(0),
            Err(MsError::ColumnTypeMismatch { expected, .. }) if expected == "f64[3]"
        ));
        let [u, v, w] = col.get(1).unwrap();
        assert!((u - 1500.0).abs() < 1e-9);
        assert!((v + 2500.0).abs() < 1e-9);
        assert!((w - 3000.0).abs() < 1e-9);
    }
}
