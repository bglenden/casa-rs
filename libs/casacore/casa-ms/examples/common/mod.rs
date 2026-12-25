// SPDX-License-Identifier: LGPL-3.0-or-later
//! MAIN rows for the small MeasurementSet examples and integration fixtures.

use casa_core::{RecordField, RecordValue, Value};
use casa_ms::MeasurementSet;
use casa_tables::{ArrayShapeContract, ColumnSchema, ColumnType};

pub fn add_main_row(ms: &mut MeasurementSet, overrides: &[(&str, Value)]) {
    let fields = ms
        .main_table()
        .schema()
        .unwrap()
        .columns()
        .iter()
        .map(|column| {
            let name = column.name();
            let value = overrides
                .iter()
                .find_map(|(key, value)| (*key == name).then(|| value.clone()))
                .unwrap_or_else(|| fixture_value(column));
            RecordField::new(name, value)
        })
        .collect();
    ms.main_table_mut()
        .add_row(RecordValue::new(fields))
        .unwrap();
}

fn fixture_value(column: &ColumnSchema) -> Value {
    // Demo rows need defined cells even for variable arrays. Give each axis extent one.
    if let ColumnType::Array(ArrayShapeContract::Variable { ndim: Some(rank) }) =
        column.column_type()
    {
        return ColumnSchema::array_fixed("", column.data_type().unwrap(), vec![1; *rank])
            .initial_value()
            .unwrap();
    }
    column
        .initial_value()
        .unwrap_or_else(|| panic!("provide an override for {}", column.name()))
}
