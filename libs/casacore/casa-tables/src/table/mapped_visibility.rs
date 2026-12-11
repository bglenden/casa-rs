// SPDX-License-Identifier: LGPL-3.0-or-later
//! Live rows and publication of the casacore mapped visibility view.

use std::borrow::Cow;

use casa_core::{ArrayValue, PrimitiveType, RecordValue, ScalarValue, Value};

use super::{DataManagerKind, Table, TableError};
use crate::schema::{ArrayShapeContract, ColumnType};
use crate::storage::virtual_engine::VirtualColumnBinding;
use crate::storage::virtual_mapped_array::{BACKING_COLUMN, MAPPED_VISIBILITY, narrow_visibility};

impl Table {
    /// Bind a single-precision complex array view over a double-precision array.
    ///
    /// Both columns must be declared in the schema. The view keeps the backing
    /// cell's shape, including undefined cells. Write the double-precision
    /// source column through a typed accessor to preserve the stored precision.
    /// A full save supports one StandardStMan or StManAipsIO backing manager.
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

        let values = self
            .rows()?
            .iter()
            .map(|row| mapped_value(virtual_col, virtual_shape, row.get(stored_col)))
            .collect::<Result<Vec<_>, _>>()?;
        for (row, value) in self.inner.rows_mut()?.iter_mut().zip(values) {
            set_view(row, virtual_col, value);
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

    pub(super) fn mapped_bindings_for_save(
        &self,
        manager: DataManagerKind,
    ) -> Result<Cow<'_, [VirtualColumnBinding]>, TableError> {
        let mapped = self.mapped_columns()?;
        if mapped.is_empty() {
            return Ok(Cow::Borrowed(&self.virtual_bindings));
        }
        if !matches!(
            manager,
            DataManagerKind::StandardStMan | DataManagerKind::StManAipsIO
        ) {
            return Err(TableError::Storage(
                "MappedArrayEngine full saves require StandardStMan or StManAipsIO".into(),
            ));
        }
        let mut bindings = self.virtual_bindings.clone();
        for (name, backing) in mapped {
            if !bindings.iter().any(|binding| {
                matches!(binding, VirtualColumnBinding::MappedVisibility { virtual_col, .. } if virtual_col == name)
            }) {
                bindings.push(VirtualColumnBinding::MappedVisibility {
                    virtual_col: name.to_string(),
                    stored_col: backing.to_string(),
                });
            }
        }
        if bindings.len() != self.virtual_columns.len() {
            return Err(TableError::Storage(
                "a full save cannot preserve all virtual bindings of this table".into(),
            ));
        }
        Ok(Cow::Owned(bindings))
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
