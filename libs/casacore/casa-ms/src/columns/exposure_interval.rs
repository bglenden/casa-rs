// SPDX-License-Identifier: LGPL-3.0-or-later
//! Typed accessors for EXPOSURE and INTERVAL scalar double columns.
//!
//! Cf. C++ `MSMainColumns::exposure()`, `interval()`.

use casa_tables::Table;

use crate::error::MsResult;
use crate::subtables::get_f64;

/// Typed accessor for the EXPOSURE column (seconds).
pub struct ExposureColumn<'a> {
    table: &'a Table,
}

impl<'a> ExposureColumn<'a> {
    /// Create an EXPOSURE column accessor.
    pub fn new(table: &'a Table) -> Self {
        Self { table }
    }

    /// Read the effective integration time in seconds.
    pub fn get(&self, row: usize) -> MsResult<f64> {
        let value = get_f64(self.table, row, "EXPOSURE")?;
        let scale = super::quantum_unit_scales(self.table, "EXPOSURE", row, ["s"])?[0];
        Ok(value * scale)
    }
}

/// Typed accessor for the INTERVAL column (seconds).
pub struct IntervalColumn<'a> {
    table: &'a Table,
}

impl<'a> IntervalColumn<'a> {
    /// Create an INTERVAL column accessor.
    pub fn new(table: &'a Table) -> Self {
        Self { table }
    }

    /// Read the sampling interval in seconds.
    pub fn get(&self, row: usize) -> MsResult<f64> {
        let value = get_f64(self.table, row, "INTERVAL")?;
        let scale = super::quantum_unit_scales(self.table, "INTERVAL", row, ["s"])?[0];
        Ok(value * scale)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::column_def::build_table_schema;
    use crate::schema;
    use casa_core::{RecordField, RecordValue, ScalarValue, Value};
    use casa_tables::table_quantum::TableQuantumDesc;

    #[test]
    fn exposure_and_interval_respect_quantum_units() {
        let schema =
            build_table_schema(schema::main_table::REQUIRED_COLUMNS).expect("valid schema");
        let mut table = Table::with_schema(schema);
        TableQuantumDesc::with_unit("EXPOSURE", "ms")
            .write(&mut table)
            .unwrap();
        TableQuantumDesc::with_unit("INTERVAL", "min")
            .write(&mut table)
            .unwrap();

        let fields = schema::main_table::REQUIRED_COLUMNS
            .iter()
            .map(|c| {
                let value = match c.name {
                    "EXPOSURE" => Value::Scalar(ScalarValue::Float64(2500.0)),
                    "INTERVAL" => Value::Scalar(ScalarValue::Float64(0.5)),
                    _ => crate::test_helpers::default_value_for_def(c),
                };
                RecordField::new(c.name, value)
            })
            .collect();
        table.add_row(RecordValue::new(fields)).unwrap();

        assert!((ExposureColumn::new(&table).get(0).unwrap() - 2.5).abs() < 1e-12);
        assert!((IntervalColumn::new(&table).get(0).unwrap() - 30.0).abs() < 1e-12);
    }
}
