// SPDX-License-Identifier: LGPL-3.0-or-later
//! Typed accessors for visibility data columns (DATA, CORRECTED_DATA,
//! MODEL_DATA, FLOAT_DATA).
//!
//! [`DataColumn`] provides read-only access; [`DataColumnMut`] adds
//! write support via [`put`](DataColumnMut::put).
//!
//! Cf. C++ `MSMainColumns::data()`, `correctedData()`, `modelData()`.

use casa_core::ArrayValue;
use casa_tables::Table;

use crate::error::{MsError, MsResult};
use crate::subtables::{get_array, has_column, set_array};

/// Typed accessor for a complex visibility column (DATA, CORRECTED_DATA, MODEL_DATA).
pub struct DataColumn<'a> {
    table: &'a Table,
    column: &'static str,
}

impl<'a> DataColumn<'a> {
    /// Create a DATA column accessor.
    pub fn data(table: &'a Table) -> MsResult<Self> {
        Self::new(table, "DATA")
    }

    /// Create a CORRECTED_DATA column accessor.
    pub fn corrected_data(table: &'a Table) -> MsResult<Self> {
        Self::new(table, "CORRECTED_DATA")
    }

    /// Create a MODEL_DATA column accessor.
    pub fn model_data(table: &'a Table) -> MsResult<Self> {
        Self::new(table, "MODEL_DATA")
    }

    fn new(table: &'a Table, column: &'static str) -> MsResult<Self> {
        if !has_column(table, column) {
            return Err(MsError::ColumnNotPresent(column.to_string()));
        }
        Ok(Self { table, column })
    }

    /// Read the visibility data for the given row as an [`ArrayValue`].
    ///
    /// Returns Complex32 array with shape `[num_corr, num_chan]`.
    pub fn get(&self, row: usize) -> MsResult<&ArrayValue> {
        get_array(self.table, row, self.column)
    }

    /// Return the shape of the data in the given row.
    pub fn shape(&self, row: usize) -> MsResult<Vec<usize>> {
        super::array_cell_shape(self.table, row, self.column)
    }

    /// The column name.
    pub fn column_name(&self) -> &str {
        self.column
    }
}

/// Typed accessor for the FLOAT_DATA column (single-dish float data).
pub struct FloatDataColumn<'a> {
    table: &'a Table,
}

impl<'a> FloatDataColumn<'a> {
    /// Create a FLOAT_DATA column accessor.
    pub fn new(table: &'a Table) -> MsResult<Self> {
        if !has_column(table, "FLOAT_DATA") {
            return Err(MsError::ColumnNotPresent("FLOAT_DATA".to_string()));
        }
        Ok(Self { table })
    }

    /// Read the float data for the given row.
    ///
    /// Returns Float32 array with shape `[num_corr, num_chan]`.
    pub fn get(&self, row: usize) -> MsResult<&ArrayValue> {
        get_array(self.table, row, "FLOAT_DATA")
    }

    /// Return the shape of the data in the given row.
    pub fn shape(&self, row: usize) -> MsResult<Vec<usize>> {
        super::array_cell_shape(self.table, row, "FLOAT_DATA")
    }
}

/// Mutable accessor for a complex visibility column (DATA, CORRECTED_DATA, MODEL_DATA).
///
/// Provides write access to visibility data. Obtain via
/// [`MeasurementSet::data_column_mut`](crate::ms::MeasurementSet::data_column_mut).
///
/// Cf. C++ `MSMainColumns::data()` (writable).
pub struct DataColumnMut<'a> {
    table: &'a mut Table,
    column: &'static str,
}

impl<'a> DataColumnMut<'a> {
    /// Create a mutable DATA column accessor.
    pub fn data(table: &'a mut Table) -> MsResult<Self> {
        Self::new(table, "DATA")
    }

    /// Create a mutable CORRECTED_DATA column accessor.
    pub fn corrected_data(table: &'a mut Table) -> MsResult<Self> {
        Self::new(table, "CORRECTED_DATA")
    }

    /// Create a mutable MODEL_DATA column accessor.
    pub fn model_data(table: &'a mut Table) -> MsResult<Self> {
        Self::new(table, "MODEL_DATA")
    }

    fn new(table: &'a mut Table, column: &'static str) -> MsResult<Self> {
        if !has_column(table, column) {
            return Err(MsError::ColumnNotPresent(column.to_string()));
        }
        Ok(Self { table, column })
    }

    /// Read the visibility data for the given row.
    pub fn get(&self, row: usize) -> MsResult<&ArrayValue> {
        get_array(self.table, row, self.column)
    }

    /// Write visibility data for the given row.
    ///
    /// The `data` array should be Complex32 with shape `[num_corr, num_chan]`.
    pub fn put(&mut self, row: usize, data: ArrayValue) -> MsResult<()> {
        set_array(self.table, row, self.column, data)
    }

    /// Return the shape of the data in the given row.
    pub fn shape(&self, row: usize) -> MsResult<Vec<usize>> {
        super::array_cell_shape(self.table, row, self.column)
    }

    /// The column name.
    pub fn column_name(&self) -> &str {
        self.column
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::column_def::build_table_schema;
    use crate::schema;
    use crate::{MeasurementSetBuilder, OptionalMainColumn};
    use casa_core::{RecordField, RecordValue, Value};
    use ndarray::{Array2, ArrayD};
    use num_complex::Complex32;

    fn table_with_data(data: ArrayValue) -> Table {
        let schemas = MeasurementSetBuilder::new()
            .with_main_column(OptionalMainColumn::Data)
            .build_schemas()
            .unwrap();
        let fields = schemas
            .main
            .columns()
            .iter()
            .map(|column| {
                let name = column.name();
                let value = if name == "DATA" {
                    Value::Array(data.clone())
                } else {
                    crate::test_helpers::default_value(name)
                };
                RecordField::new(name, value)
            })
            .collect();
        let mut table = Table::with_schema(schemas.main);
        table.add_row(RecordValue::new(fields)).unwrap();
        table
    }

    fn ramp(imaginary: f32) -> ArrayValue {
        let data = Array2::from_shape_fn((2, 4), |(corr, chan)| {
            Complex32::new((4 * corr + chan) as f32, imaginary)
        });
        ArrayValue::Complex32(data.into_dyn())
    }

    #[test]
    fn data_column_not_present() {
        let schema =
            build_table_schema(schema::main_table::REQUIRED_COLUMNS).expect("valid schema");
        let table = Table::with_schema(schema);
        assert!(matches!(
            DataColumn::data(&table),
            Err(MsError::ColumnNotPresent(name)) if name == "DATA"
        ));
    }

    #[test]
    fn read_data_column() {
        let table = table_with_data(ramp(0.0));
        let col = DataColumn::data(&table).unwrap();
        assert_eq!(col.shape(0).unwrap(), [2, 4]);
        let ArrayValue::Complex32(data) = col.get(0).unwrap() else {
            panic!("expected Complex32 DATA");
        };
        assert_eq!(data[[0, 1]], Complex32::new(1.0, 0.0));
        assert_eq!(data[[1, 3]], Complex32::new(7.0, 0.0));
    }

    #[test]
    fn write_data_column_mut() {
        let mut table = table_with_data(ArrayValue::Complex32(ArrayD::zeros(vec![2, 4])));
        let mut col = DataColumnMut::data(&mut table).unwrap();
        let ArrayValue::Complex32(initial) = col.get(0).unwrap() else {
            panic!("expected Complex32 DATA");
        };
        assert_eq!(initial.shape(), [2, 4]);
        assert!(initial.iter().all(|&value| value == Complex32::ZERO));

        col.put(0, ramp(1.0)).unwrap();
        assert_eq!(col.shape(0).unwrap(), [2, 4]);
        let reader = DataColumn::data(&table).unwrap();
        let ArrayValue::Complex32(data) = reader.get(0).unwrap() else {
            panic!("expected Complex32 DATA");
        };
        assert_eq!(data[[0, 0]], Complex32::new(0.0, 1.0));
        assert_eq!(data[[1, 3]], Complex32::new(7.0, 1.0));
    }

    #[test]
    fn data_shape_reports_undefined_cell_as_column_not_found() {
        let schemas = MeasurementSetBuilder::new()
            .with_main_column(OptionalMainColumn::Data)
            .build_schemas()
            .unwrap();
        let fields = schemas
            .main
            .columns()
            .iter()
            .filter(|column| column.name() != "DATA")
            .map(|column| {
                RecordField::new(
                    column.name(),
                    crate::test_helpers::default_value(column.name()),
                )
            })
            .collect();
        let mut table = Table::with_schema(schemas.main);
        table.add_row(RecordValue::new(fields)).unwrap();

        let col = DataColumn::data(&table).unwrap();
        assert!(matches!(
            col.shape(0),
            Err(MsError::Table(casa_tables::TableError::ColumnNotFound {
                row_index: 0,
                column,
            })) if column == "DATA"
        ));
    }
}
