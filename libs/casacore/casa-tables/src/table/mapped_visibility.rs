// SPDX-License-Identifier: LGPL-3.0-or-later
//! Live rows and publication of the casacore mapped visibility view.

use casa_core::{ArrayValue, PrimitiveType, RecordValue, ScalarValue, Value};

use super::{Table, TableError};
use crate::schema::{ArrayShapeContract, ColumnType};
use crate::storage::virtual_engine::VirtualColumnBinding;
use crate::storage::virtual_mapped_array::{BACKING_COLUMN, MAPPED_VISIBILITY, narrow_visibility};

impl Table {
    /// Bind a single-precision complex array view over a double-precision array.
    ///
    /// Both columns must be declared in the schema. The view keeps the backing
    /// cell's shape, including undefined cells. Write the double-precision
    /// source column through a typed accessor to preserve the stored precision.
    /// The stored column determines the physical storage manager.
    ///
    /// # C++ equivalent
    ///
    /// `MappedArrayEngine<Complex,DComplex>`, registered by default in casacore.
    pub fn bind_mapped_array_column(
        &mut self,
        virtual_col: &str,
        stored_col: &str,
    ) -> Result<(), TableError> {
        let virtual_shape = self.mapped_column_shape(virtual_col, PrimitiveType::Complex32)?;
        let stored_shape = self.mapped_column_shape(stored_col, PrimitiveType::Complex64)?;
        if !compatible_shapes(virtual_shape, stored_shape) {
            return Err(TableError::Storage(format!(
                "MappedArrayEngine view '{virtual_col}' has a shape contract incompatible \
                 with backing column '{stored_col}'"
            )));
        }

        let undefined = self.inner.undefined_cells()?;
        let values = self
            .rows()?
            .iter()
            .enumerate()
            .map(|(row_index, row)| {
                let backing = if undefined
                    .get(row_index)
                    .is_some_and(|set| set.contains(stored_col))
                {
                    None
                } else {
                    row.get(stored_col)
                };
                mapped_value(virtual_col, virtual_shape, backing)
            })
            .collect::<Result<Vec<_>, _>>()?;
        let defined_flags: Vec<bool> = values.iter().map(Option::is_some).collect();
        for (row, value) in self.inner.rows_mut()?.iter_mut().zip(values) {
            set_view(row, virtual_col, value);
        }
        for (row_index, is_defined) in defined_flags.into_iter().enumerate() {
            if let Some(set) = self.inner.undefined_for_row_mut(row_index)? {
                if is_defined {
                    set.remove(virtual_col);
                } else {
                    set.insert(virtual_col.to_string());
                }
            }
        }
        self.virtual_columns.insert(virtual_col.to_string());
        self.virtual_bindings
            .push(VirtualColumnBinding::MappedVisibility {
                virtual_col: virtual_col.to_string(),
                stored_col: stored_col.to_string(),
            });
        Ok(())
    }

    fn mapped_column_shape(
        &self,
        name: &str,
        expected: PrimitiveType,
    ) -> Result<&ArrayShapeContract, TableError> {
        let schema = self.schema().ok_or_else(|| {
            TableError::Storage("declared column types required to bind MappedArrayEngine".into())
        })?;
        let column = schema
            .column(name)
            .ok_or_else(|| TableError::SchemaColumnUnknown {
                column: name.to_string(),
            })?;
        if let ColumnType::Array(shape) = column.column_type()
            && column.data_type() == Some(expected)
            && !self.is_virtual_column(name)
        {
            Ok(shape)
        } else {
            Err(TableError::Storage(format!(
                "MappedArrayEngine requires a {expected:?} array column for '{name}' before binding"
            )))
        }
    }

    pub(super) fn is_mapped_visibility(&self, column: &str) -> bool {
        self.virtual_columns.contains(column)
            && (self.virtual_bindings.iter().any(|binding| {
                matches!(binding, VirtualColumnBinding::MappedVisibility { virtual_col, .. } if virtual_col == column)
            }) || self.dm_info.iter().any(|manager| {
                manager.dm_type == MAPPED_VISIBILITY
                    && manager.columns.iter().any(|name| name == column)
            }))
    }

    pub(super) fn has_mapped_visibility(&self) -> bool {
        self.virtual_columns
            .iter()
            .any(|column| self.is_mapped_visibility(column))
    }

    pub(super) fn mapped_columns(&self) -> Result<Vec<(&str, &str)>, TableError> {
        if self.virtual_columns.is_empty() {
            return Ok(Vec::new());
        }
        let mut columns = self
            .virtual_bindings
            .iter()
            .filter_map(|binding| {
                if let VirtualColumnBinding::MappedVisibility {
                    virtual_col,
                    stored_col,
                } = binding
                    && self.virtual_columns.contains(virtual_col.as_str())
                {
                    Some((virtual_col.as_str(), stored_col.as_str()))
                } else {
                    None
                }
            })
            .collect::<Vec<_>>();
        for manager in self
            .dm_info
            .iter()
            .filter(|manager| manager.dm_type == MAPPED_VISIBILITY)
        {
            for name in &manager.columns {
                if !self.virtual_columns.contains(name.as_str())
                    || columns.iter().any(|(existing, _)| *existing == name)
                {
                    continue;
                }
                let source = self
                    .column_keywords(name)
                    .and_then(|keywords| keywords.get(BACKING_COLUMN));
                let Some(Value::Scalar(ScalarValue::String(backing))) = source else {
                    return Err(TableError::Storage(format!(
                        "MappedArrayEngine column '{name}' lacks its backing-column keyword"
                    )));
                };
                columns.push((name, backing));
            }
        }
        Ok(columns)
    }

    pub(super) fn initialize_mapped_values(&self, row: &mut RecordValue) -> Result<(), TableError> {
        for (name, backing) in self.mapped_columns()? {
            let value = self.cast_mapped_value(name, row.get(backing))?;
            set_view(row, name, value);
        }
        Ok(())
    }

    pub(super) fn mapped_updates(
        &self,
        backing: &str,
        value: &Value,
    ) -> Result<Vec<(String, Value)>, TableError> {
        self.mapped_columns()?
            .into_iter()
            .filter(|(_, source)| *source == backing)
            .map(|(name, _)| {
                let view = self.cast_mapped_value(name, Some(value))?.ok_or_else(|| {
                    TableError::Storage(format!(
                        "MappedArrayEngine column '{name}' has no backing value"
                    ))
                })?;
                Ok((name.to_string(), view))
            })
            .collect()
    }

    pub(super) fn is_mapped_backing(&self, column: &str) -> Result<bool, TableError> {
        Ok(self
            .mapped_columns()?
            .iter()
            .any(|(_, backing)| *backing == column))
    }

    fn cast_mapped_value(
        &self,
        name: &str,
        source: Option<&Value>,
    ) -> Result<Option<Value>, TableError> {
        let column = self.schema().and_then(|schema| schema.column(name));
        let Some(ColumnType::Array(shape)) = column.map(|column| column.column_type()) else {
            return Err(TableError::Storage(format!(
                "MappedArrayEngine column '{name}' lacks an array shape"
            )));
        };
        mapped_value(name, shape, source)
    }
}

fn compatible_shapes(view: &ArrayShapeContract, backing: &ArrayShapeContract) -> bool {
    use ArrayShapeContract::{Fixed, Variable};
    match (view, backing) {
        (Fixed { shape: view }, Fixed { shape: backing }) => view == backing,
        (Variable { .. }, Fixed { .. }) => false,
        (Fixed { shape }, Variable { ndim }) => ndim.is_none_or(|rank| shape.len() == rank),
        (Variable { ndim: view }, Variable { ndim: backing }) => {
            view.is_none() || backing.is_none() || view == backing
        }
    }
}

fn mapped_value(
    name: &str,
    shape: &ArrayShapeContract,
    source: Option<&Value>,
) -> Result<Option<Value>, TableError> {
    let array = match source {
        None => return Ok(None),
        Some(Value::Array(ArrayValue::Complex64(array))) => array,
        Some(_) => {
            return Err(TableError::Storage(format!(
                "MappedArrayEngine column '{name}' needs a Complex64 backing array"
            )));
        }
    };
    let accepted = match shape {
        ArrayShapeContract::Fixed { shape } => array.shape() == shape,
        ArrayShapeContract::Variable { ndim } => ndim.is_none_or(|rank| array.ndim() == rank),
    };
    if !accepted {
        return Err(TableError::Storage(format!(
            "MappedArrayEngine column '{name}' cannot represent backing shape {:?}",
            array.shape()
        )));
    }
    Ok(Some(Value::Array(narrow_visibility(array))))
}

fn set_view(row: &mut RecordValue, name: &str, value: Option<Value>) {
    if let Some(value) = value {
        row.upsert(name, value);
    } else {
        row.remove(name);
    }
}

#[cfg(test)]
mod tests {
    use casa_core::{
        ArrayValue, Complex32, Complex64, PrimitiveType, RecordField, RecordValue, Value,
    };
    use ndarray::{ArrayD, IxDyn};

    use crate::storage::DataManagerInfo;
    use crate::{ColumnSchema, Table, TableSchema};

    use super::*;

    #[test]
    fn bind_mapped_array_column_synchronizes_undefined_cells_both_ways() {
        let schema = TableSchema::new(vec![
            ColumnSchema::array_variable("wide", PrimitiveType::Complex64, Some(2)),
            ColumnSchema::array_variable("view", PrimitiveType::Complex32, Some(2)),
        ])
        .unwrap();
        let mut table = Table::with_schema(schema);
        // Row 0: backing defined, view omitted -> view starts in undefined_cells[0].
        table
            .add_row(RecordValue::new(vec![RecordField::new(
                "wide",
                Value::Array(ArrayValue::Complex64(ArrayD::from_elem(
                    IxDyn(&[2, 3]),
                    Complex64::new(1.5, -2.5),
                ))),
            )]))
            .unwrap();
        // Row 1: backing omitted, view populated -> view not in undefined_cells[1].
        table
            .add_row(RecordValue::new(vec![RecordField::new(
                "view",
                Value::Array(ArrayValue::Complex32(ArrayD::from_elem(
                    IxDyn(&[2, 3]),
                    Complex32::new(9.0, 9.0),
                ))),
            )]))
            .unwrap();
        assert!(!table.is_cell_defined(0, "view").unwrap());
        assert!(table.is_cell_defined(1, "view").unwrap());

        table.bind_mapped_array_column("view", "wide").unwrap();

        assert!(table.is_cell_defined(0, "view").unwrap());
        assert_eq!(table.array_shape(0, "view").unwrap(), Some(vec![2, 3]));
        assert!(!table.is_cell_defined(1, "view").unwrap());
        assert_eq!(table.array_shape(1, "view").unwrap(), None);
        assert!(table.undefined_cells().unwrap()[1].contains("view"));
    }

    #[test]
    fn mapped_columns_deduplicates_and_filters_by_virtual_columns() {
        let schema = TableSchema::new(vec![
            ColumnSchema::array_variable("wide", PrimitiveType::Complex64, Some(1)),
            ColumnSchema::array_variable("view", PrimitiveType::Complex32, Some(1)),
        ])
        .unwrap();
        let mut table = Table::with_schema(schema);
        table.bind_mapped_array_column("view", "wide").unwrap();
        table.set_column_keywords(
            "view",
            RecordValue::new(vec![RecordField::new(
                BACKING_COLUMN,
                Value::Scalar(ScalarValue::String("wide".into())),
            )]),
        );
        table.dm_info.push(DataManagerInfo {
            dm_type: MAPPED_VISIBILITY.into(),
            name: MAPPED_VISIBILITY.into(),
            seq_nr: 1,
            columns: vec!["view".into(), "removed_view".into()],
        });
        assert_eq!(table.mapped_columns().unwrap(), vec![("view", "wide")]);
    }
}
