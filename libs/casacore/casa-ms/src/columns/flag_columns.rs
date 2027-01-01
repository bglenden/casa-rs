// SPDX-License-Identifier: LGPL-3.0-or-later
//! Typed accessors for FLAG and FLAG_ROW columns.
//!
//! Cf. C++ `MSMainColumns::flag()`, `flagRow()`.

use casa_core::ArrayValue;
use casa_tables::Table;

use crate::error::MsResult;
use crate::subtables::{get_array, get_bool};

/// Typed accessor for the FLAG column (Bool array, same shape as DATA).
pub struct FlagColumn<'a> {
    table: &'a Table,
}

impl<'a> FlagColumn<'a> {
    /// Create a FLAG column accessor.
    pub fn new(table: &'a Table) -> Self {
        Self { table }
    }

    /// Read the flags for the given row.
    pub fn get(&self, row: usize) -> MsResult<&ArrayValue> {
        get_array(self.table, row, "FLAG")
    }

    /// Return the shape of the flags in the given row.
    pub fn shape(&self, row: usize) -> MsResult<Vec<usize>> {
        super::array_cell_shape(self.table, row, "FLAG")
    }
}

/// Typed accessor for the FLAG_ROW column (scalar Bool).
pub struct FlagRowColumn<'a> {
    table: &'a Table,
}

impl<'a> FlagRowColumn<'a> {
    /// Create a FLAG_ROW column accessor.
    pub fn new(table: &'a Table) -> Self {
        Self { table }
    }

    /// Read the row flag for the given row.
    pub fn get(&self, row: usize) -> MsResult<bool> {
        get_bool(self.table, row, "FLAG_ROW")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::column_def::build_table_schema;
    use crate::schema;
    use casa_core::{RecordField, RecordValue, Value};
    use ndarray::ArrayD;

    #[test]
    fn flag_shape_reads_cell_dimensions() {
        let schema =
            build_table_schema(schema::main_table::REQUIRED_COLUMNS).expect("valid schema");
        let mut table = Table::with_schema(schema);
        let fields = schema::main_table::REQUIRED_COLUMNS
            .iter()
            .map(|c| {
                let value = if c.name == "FLAG" {
                    Value::Array(ArrayValue::Bool(ArrayD::from_elem(vec![2, 5], false)))
                } else {
                    crate::test_helpers::default_value_for_def(c)
                };
                RecordField::new(c.name, value)
            })
            .collect();
        table.add_row(RecordValue::new(fields)).unwrap();

        let flag = FlagColumn::new(&table);
        assert_eq!(flag.shape(0).unwrap(), [2, 5]);
        assert!(!FlagRowColumn::new(&table).get(0).unwrap());
    }
}
