// SPDX-License-Identifier: LGPL-3.0-or-later
mod array_metadata;

use std::collections::HashSet;

use super::*;
use crate::storage::RequiredScalarColumnData;
mod cells;
mod rows;

pub(super) use cells::initialize_missing_cells;
pub(super) use cells::initialize_missing_fields;
pub(super) use cells::validate_cell_against_schema_column;
pub(super) use cells::validate_row_against_schema;
use cells::{require_column_is_array, require_column_is_scalar};
use rows::*;

impl Table {
    /// Returns the attached schema, if any.
    ///
    /// When a schema is present, all row and cell mutations are validated
    /// against it. Returns `None` for schema-free tables.
    pub fn schema(&self) -> Option<&TableSchema> {
        self.inner.schema()
    }

    /// Attaches or replaces the schema, validating all existing rows.
    ///
    /// Returns the first [`TableError`] encountered during validation,
    /// leaving the existing schema and rows unchanged on validation failure.
    pub fn set_schema(&mut self, schema: TableSchema) -> Result<(), TableError> {
        let auto_unlock = self.begin_buffered_mutation("set_schema")?;
        let result = (|| {
            self.validate_against_schema(&schema)?;
            let undefined = initialize_missing_cells(self.inner.rows_mut()?, &schema);
            self.inner
                .undefined_cells_mut()?
                .clone_from_slice(&undefined);
            self.inner.set_schema(Some(schema));
            Ok(())
        })();
        self.finish_write_operation(auto_unlock, result)
    }

    /// Removes the attached schema, disabling per-mutation validation.
    ///
    /// Existing row data is preserved unchanged.
    pub fn clear_schema(&mut self) {
        self.inner.set_schema(None);
    }

    /// Validates all rows against the attached schema.
    ///
    /// Returns `Ok(())` immediately when no schema is attached. Otherwise,
    /// checks every cell in every row and returns the first [`TableError`]
    /// encountered. This is called automatically by [`save`][Table::save],
    /// [`open`][Table::open], and schema-setting methods.
    pub fn validate(&self) -> Result<(), TableError> {
        let Some(schema) = self.schema() else {
            return Ok(());
        };

        self.validate_against_schema(schema)
    }

    fn validate_against_schema(&self, schema: &TableSchema) -> Result<(), TableError> {
        for (row_index, row) in self.rows()?.iter().enumerate() {
            validate_row_against_schema(row_index, row, schema)?;
        }
        Ok(())
    }

    /// Returns the number of rows in the table.
    pub fn row_count(&self) -> usize {
        self.inner.row_count()
    }

    /// Returns the canonical read-only row accessor for this table.
    pub fn row_accessor(&self) -> TableRow<'_> {
        TableRow { table: self }
    }

    /// Returns the canonical mutable row accessor for this table.
    pub fn row_accessor_mut(&mut self) -> TableRowMut<'_> {
        TableRowMut { table: self }
    }

    /// Prepare a schema-bound appender for a sequence of rows.
    pub fn prepare_row_appender(&mut self) -> Result<PreparedRowAppender<'_>, TableError> {
        let schema = self
            .schema()
            .cloned()
            .ok_or(TableError::PreparedRowRequiresSchema)?;
        Ok(PreparedRowAppender {
            table: self,
            schema,
        })
    }

    pub(super) fn has_asdm_manager(&self) -> bool {
        self.dm_info
            .iter()
            .any(|manager| manager.dm_type == crate::storage::asdm_stman::TYPE)
    }

    fn asdm_manages(&self, column: &str) -> bool {
        self.dm_info.iter().any(|manager| {
            manager.dm_type == crate::storage::asdm_stman::TYPE
                && manager.columns.iter().any(|name| name == column)
        })
    }

    pub(super) fn require_writable_column(&self, column: &str) -> Result<(), TableError> {
        if self.asdm_manages(column) {
            return Err(TableError::Storage(format!(
                "AsdmStMan column '{column}' is read-only"
            )));
        }
        if self.is_mapped_visibility(column) {
            return Err(TableError::Storage(format!(
                "MappedArrayEngine column '{column}' is a computed view; write its backing column"
            )));
        }
        Ok(())
    }

    pub(super) fn require_mutable_row_registration(&self) -> Result<(), TableError> {
        if self.has_asdm_manager() {
            return Err(TableError::Storage(
                "AsdmStMan row registration is read-only".into(),
            ));
        }
        Ok(())
    }

    /// Returns the canonical read-only column accessor for `column`.
    pub fn column_accessor(&self, column: &str) -> Result<TableColumn<'_>, TableError> {
        self.require_column(column)?;
        Ok(TableColumn {
            table: self,
            column: column.to_string(),
        })
    }

    /// Returns the canonical mutable column accessor for `column`.
    pub fn column_accessor_mut(&mut self, column: &str) -> Result<TableColumnMut<'_>, TableError> {
        self.require_column(column)?;
        self.require_writable_column(column)?;
        Ok(TableColumnMut {
            table: self,
            column: column.to_string(),
        })
    }

    /// Returns the canonical read-only cell accessor for `(row_index, column)`.
    pub fn cell_accessor(
        &self,
        row_index: usize,
        column: &str,
    ) -> Result<TableCell<'_>, TableError> {
        self.require_row(row_index)?;
        self.require_column(column)?;
        Ok(TableCell {
            table: self,
            row_index,
            column: column.to_string(),
        })
    }

    /// Returns the canonical mutable cell accessor for `(row_index, column)`.
    pub fn cell_accessor_mut(
        &mut self,
        row_index: usize,
        column: &str,
    ) -> Result<TableCellMut<'_>, TableError> {
        self.require_row(row_index)?;
        self.require_column(column)?;
        self.require_writable_column(column)?;
        Ok(TableCellMut {
            table: self,
            row_index,
            column: column.to_string(),
        })
    }

    /// Returns a slice over all rows in insertion order.
    pub fn rows(&self) -> Result<&[RecordValue], TableError> {
        self.inner.rows()
    }

    /// Returns per-row sets of column names that are explicitly undefined.
    pub fn undefined_cells(&self) -> Result<&[std::collections::HashSet<String>], TableError> {
        self.inner.undefined_cells()
    }

    /// Appends a row to the table.
    ///
    /// If a schema is attached, the row is validated before insertion.
    /// Returns [`TableError`] if the row violates the schema; the table is
    /// left unchanged in that case.
    pub fn add_row(&mut self, row: RecordValue) -> Result<(), TableError> {
        self.append_row_inner("add_row", row, None)
    }

    pub(super) fn append_row_inner(
        &mut self,
        operation: &str,
        mut row: RecordValue,
        schema_override: Option<&TableSchema>,
    ) -> Result<(), TableError> {
        self.require_mutable_row_registration()?;
        let auto_unlock = self.begin_buffered_mutation(operation)?;
        let result = (|| {
            self.initialize_mapped_values(&mut row)?;
            let mut undefined = None;
            if let Some(schema) = schema_override.or_else(|| self.schema()) {
                validate_row_against_schema(self.row_count(), &row, schema)?;
                undefined = Some(initialize_missing_fields(&mut row, schema));
            }
            self.inner.add_row(row)?;
            if let Some(undefined) = undefined
                && !undefined.is_empty()
                && let Some(set) = self.inner.undefined_for_row_mut(self.row_count() - 1)?
            {
                *set = undefined;
            }
            Ok(())
        })();
        self.finish_write_operation(auto_unlock, result)
    }

    /// Returns a shared reference to the row at `row_index`.
    ///
    /// Compatibility note: new row-oriented code should prefer
    /// [`row_accessor`](Table::row_accessor).
    pub(crate) fn row(&self, row_index: usize) -> Result<&RecordValue, TableError> {
        self.inner
            .row(row_index)?
            .ok_or(TableError::RowOutOfBounds {
                row_index,
                row_count: self.row_count(),
            })
    }

    /// Returns an exclusive reference to the row at `row_index`.
    ///
    /// Direct mutation through this reference bypasses schema validation.
    /// Use [`set_cell`][Table::set_cell] or [`add_row`][Table::add_row] for
    /// validated writes.
    ///
    /// Compatibility note: new row-oriented write paths should prefer
    /// [`row_accessor_mut`](Table::row_accessor_mut).
    pub(crate) fn row_mut(&mut self, row_index: usize) -> Result<&mut RecordValue, TableError> {
        self.require_mutable_row_registration()?;
        if self.has_mapped_visibility() {
            return Err(TableError::Storage(
                "mapped visibility rows require typed cell edits to update the view".into(),
            ));
        }
        let auto_unlock = self.begin_buffered_mutation("row_mut")?;
        let check = (|| {
            if self.is_unloaded_construction() {
                return Err(TableError::RowOutOfBounds {
                    row_index,
                    row_count: 0,
                });
            }
            let rows = self.inner.rows()?;
            if row_index >= rows.len() {
                return Err(TableError::RowOutOfBounds {
                    row_index,
                    row_count: rows.len(),
                });
            }
            Ok(())
        })();
        if let Err(err) = check {
            return self.finish_write_operation(auto_unlock, Err(err));
        }
        let row_count = self.row_count();
        self.inner
            .row_mut(row_index)?
            .ok_or(TableError::RowOutOfBounds {
                row_index,
                row_count,
            })
    }

    /// Returns a reference to the value at `(row_index, column)`, or `None` if absent.
    ///
    /// Returns [`TableError::RowOutOfBounds`] when `row_index` is out of bounds,
    /// and `Ok(None)` when the column is absent from the row. Use
    /// [`get_scalar_cell`][Table::get_scalar_cell] or
    /// [`get_array_cell`][Table::get_array_cell] for type-checked access with
    /// descriptive errors.
    ///
    /// Compatibility note: new cell-oriented code should prefer
    /// [`cell_accessor`](Table::cell_accessor).
    pub(crate) fn cell(
        &self,
        row_index: usize,
        column: &str,
    ) -> Result<Option<&Value>, TableError> {
        Ok(self.row(row_index)?.get(column))
    }

    /// Returns an iterator over every cell in `column`, covering all rows.
    ///
    /// This is a shorthand for `get_column_range(column, RowRange::new(0, row_count()))`.
    /// Returns [`TableError::SchemaColumnUnknown`] if a schema is attached and
    /// `column` is not declared in it.
    ///
    /// Compatibility note: new column-oriented code should prefer
    /// [`column_accessor`](Table::column_accessor).
    pub(crate) fn get_column<'a>(&'a self, column: &str) -> Result<ColumnCellIter<'a>, TableError> {
        self.get_column_range(column, RowRange::new(0, self.row_count()))
    }

    /// Returns an iterator over the cells in `column` within `row_range`.
    ///
    /// The iterator borrows the table's row data and yields one
    /// [`ColumnCellRef`] per selected row. Returns [`TableError`] if the
    /// column is unknown or the range is invalid.
    pub(crate) fn get_column_range<'a>(
        &'a self,
        column: &str,
        row_range: RowRange,
    ) -> Result<ColumnCellIter<'a>, TableError> {
        self.require_column(column)?;
        if self.is_unloaded_construction() {
            row_range.validate(0)?;
            return Ok(ColumnCellIter {
                row_data: &[],
                column: column.to_string(),
                rows: row_range.iter(),
            });
        }
        row_range.validate(self.row_count())?;
        let row_data = self.rows()?;
        row_range.validate(row_data.len())?;
        Ok(ColumnCellIter {
            row_data,
            column: column.to_string(),
            rows: row_range.iter(),
        })
    }

    /// Returns the record value at `(row_index, column)`.
    ///
    /// When a schema is attached and the column is declared as a record column,
    /// a missing cell is treated as an empty [`RecordValue`]. Without a schema,
    /// an absent cell returns [`TableError::ColumnNotFound`].
    ///
    /// Returns [`TableError::SchemaColumnNotRecord`] if the schema declares the
    /// column with a non-record type.
    pub fn record_cell(&self, row_index: usize, column: &str) -> Result<RecordValue, TableError> {
        self.require_row(row_index)?;
        if let Some(schema) = self.schema() {
            let column_schema =
                schema
                    .column(column)
                    .ok_or_else(|| TableError::SchemaColumnUnknown {
                        column: column.to_string(),
                    })?;
            if !matches!(column_schema.column_type(), ColumnType::Record) {
                return Err(TableError::SchemaColumnNotRecord {
                    column: column.to_string(),
                });
            }
            return match self.cell(row_index, column)? {
                Some(Value::Record(record)) => Ok(record.clone()),
                Some(value) => Err(TableError::ColumnTypeMismatch {
                    row_index,
                    column: column.to_string(),
                    expected: "record",
                    found: value.kind(),
                }),
                None => Ok(RecordValue::default()),
            };
        }

        match self.cell(row_index, column)? {
            Some(Value::Record(record)) => Ok(record.clone()),
            Some(value) => Err(TableError::ColumnTypeMismatch {
                row_index,
                column: column.to_string(),
                expected: "record",
                found: value.kind(),
            }),
            None => Err(TableError::ColumnNotFound {
                row_index,
                column: column.to_string(),
            }),
        }
    }

    /// Writes a record value to `(row_index, column)`.
    ///
    /// This is a convenience wrapper around [`set_cell`][Table::set_cell] that
    /// wraps `value` in [`Value::Record`].
    ///
    /// Compatibility note: new cell-oriented write paths should prefer
    /// [`cell_accessor_mut`](Table::cell_accessor_mut).
    pub(crate) fn set_record_cell(
        &mut self,
        row_index: usize,
        column: &str,
        value: RecordValue,
    ) -> Result<(), TableError> {
        self.set_cell(row_index, column, Value::Record(value))
    }

    /// Returns an iterator over every record cell in `column`, covering all rows.
    ///
    /// Shorthand for `get_record_column_range(column, RowRange::new(0, row_count()))`.
    pub(crate) fn get_record_column<'a>(
        &'a self,
        column: &str,
    ) -> Result<RecordColumnIter<'a>, TableError> {
        self.get_record_column_range(column, RowRange::new(0, self.row_count()))
    }

    /// Returns an iterator over the record cells in `column` within `row_range`.
    ///
    /// Each item is a [`RecordColumnCell`] whose `value` is always populated:
    /// absent cells are defaulted to an empty [`RecordValue`] when the schema
    /// permits it. Returns [`TableError`] if the column is unknown, not a
    /// record column, or a cell has the wrong type.
    pub(crate) fn get_record_column_range<'a>(
        &'a self,
        column: &str,
        row_range: RowRange,
    ) -> Result<RecordColumnIter<'a>, TableError> {
        let definition = self.require_column(column)?;
        let default_missing = if let Some(column_schema) = definition {
            if !matches!(column_schema.column_type(), ColumnType::Record) {
                return Err(TableError::SchemaColumnNotRecord {
                    column: column.to_string(),
                });
            }
            true
        } else {
            false
        };

        if self.is_unloaded_construction() {
            row_range.validate(0)?;
            return Ok(RecordColumnIter {
                row_data: &[],
                column: column.to_string(),
                rows: row_range.iter(),
                default_missing,
            });
        }
        row_range.validate(self.row_count())?;
        let row_data = self.rows()?;
        row_range.validate(row_data.len())?;
        for row_index in row_range.iter() {
            match row_data[row_index].get(column) {
                Some(Value::Record(_)) => {}
                Some(value) => {
                    return Err(TableError::ColumnTypeMismatch {
                        row_index,
                        column: column.to_string(),
                        expected: "record",
                        found: value.kind(),
                    });
                }
                None => {
                    if !default_missing {
                        return Err(TableError::ColumnNotFound {
                            row_index,
                            column: column.to_string(),
                        });
                    }
                }
            }
        }

        Ok(RecordColumnIter {
            row_data,
            column: column.to_string(),
            rows: row_range.iter(),
            default_missing,
        })
    }

    /// Writes values from an iterator into `column` for all rows.
    ///
    /// Shorthand for `put_column_range(column, RowRange::new(0, row_count()), values)`.
    /// Returns the number of cells written, or [`TableError`] if the value
    /// count does not match the row count.
    ///
    /// Compatibility note: new column-oriented write paths should prefer
    /// [`column_accessor_mut`](Table::column_accessor_mut).
    pub(crate) fn put_column<I>(&mut self, column: &str, values: I) -> Result<usize, TableError>
    where
        I: IntoIterator<Item = Value>,
    {
        self.put_column_range(column, RowRange::new(0, self.row_count()), values)
    }

    /// Writes values from an iterator into `column` for the rows in `row_range`.
    ///
    /// The iterator must produce exactly as many values as there are rows in
    /// `row_range`; otherwise [`TableError::ColumnWriteTooFewValues`] or
    /// [`TableError::ColumnWriteTooManyValues`] is returned. Returns the
    /// number of cells written on success.
    pub(crate) fn put_column_range<I>(
        &mut self,
        column: &str,
        row_range: RowRange,
        values: I,
    ) -> Result<usize, TableError>
    where
        I: IntoIterator<Item = Value>,
    {
        let auto_unlock = self.begin_buffered_mutation("put_column_range")?;
        let result = (|| {
            self.require_column(column)?;
            self.require_writable_column(column)?;
            row_range.validate(self.row_count())?;

            let expected = row_range.len();
            let row_iter = row_range.iter();
            let mut value_iter = values.into_iter();
            let mut provided = 0usize;
            for row_index in row_iter {
                let Some(value) = value_iter.next() else {
                    return Err(TableError::ColumnWriteTooFewValues { expected, provided });
                };
                self.set_cell_impl(row_index, column, value)?;
                provided += 1;
            }
            if value_iter.next().is_some() {
                return Err(TableError::ColumnWriteTooManyValues { expected });
            }
            Ok(provided)
        })();
        self.finish_write_operation(auto_unlock, result)
    }

    /// Returns `true` if the cell at `(row_index, column)` is considered defined.
    ///
    /// A scalar with the Undefined option is defined when its stored value
    /// differs from its column default, as in C++ `ScalarColumnData::isDefined`.
    /// A missing record in a declared record column defaults to an empty
    /// record and is defined. Returns [`TableError`] if `row_index` is out of
    /// bounds or the column is unknown per the schema.
    pub fn is_cell_defined(&self, row_index: usize, column: &str) -> Result<bool, TableError> {
        self.require_row(row_index)?;
        let definition = self.require_column(column)?;
        let kind = definition.map(ColumnSchema::column_type);
        let defined =
            |value: &ScalarValue| definition.is_none_or(|col| col.scalar_is_defined(value));
        if !self.inner.rows_are_loaded() && !matches!(kind, Some(ColumnType::Record)) {
            if !matches!(kind, Some(ColumnType::Scalar)) {
                if let Some(shape) = self.stored_array_shape(row_index, column)? {
                    return Ok(shape.is_some());
                }
                match self.inner.array_cell(row_index, column)? {
                    crate::table_impl::LazyArrayLookup::Hit(_) => return Ok(true),
                    crate::table_impl::LazyArrayLookup::Missing => return Ok(false),
                    crate::table_impl::LazyArrayLookup::Unknown => {}
                }
            }
            if !matches!(kind, Some(ColumnType::Array(_))) {
                match self.inner.scalar_cell(row_index, column)? {
                    crate::table_impl::LazyScalarLookup::Hit(value) => return Ok(defined(value)),
                    crate::table_impl::LazyScalarLookup::Missing => return Ok(false),
                    crate::table_impl::LazyScalarLookup::Unknown => {}
                }
            }
        }
        if !matches!(kind, Some(ColumnType::Record))
            && self
                .inner
                .undefined_cells()?
                .get(row_index)
                .is_some_and(|set| set.contains(column))
        {
            return Ok(false);
        }
        Ok(match self.cell(row_index, column)? {
            Some(Value::Scalar(value)) => defined(value),
            Some(_) => true,
            None => matches!(kind, Some(ColumnType::Record)),
        })
    }

    /// Returns the shape of the array at `(row_index, column)`, or `None` if absent.
    ///
    /// Returns [`TableError::ColumnTypeMismatch`] if the cell is present but
    /// is not an array value.
    pub fn array_shape(
        &self,
        row_index: usize,
        column: &str,
    ) -> Result<Option<Vec<usize>>, TableError> {
        self.require_row(row_index)?;
        let definition = self.require_column(column)?;
        require_column_is_array(row_index, column, definition)?;
        if self.inner.rows_are_loaded()
            && self
                .inner
                .undefined_cells()?
                .get(row_index)
                .is_some_and(|set| set.contains(column))
        {
            return Ok(None);
        }
        if let Some(shape) = self.stored_array_shape(row_index, column)? {
            return Ok(shape);
        }
        // Ask the lazy store first: `cell` loads every row of the table.
        match self.inner.array_cell(row_index, column)? {
            crate::table_impl::LazyArrayLookup::Hit(array) => {
                return Ok(Some(array.shape().to_vec()));
            }
            crate::table_impl::LazyArrayLookup::Missing => return Ok(None),
            crate::table_impl::LazyArrayLookup::Unknown => {}
        }
        match self.cell(row_index, column)? {
            None => Ok(None),
            Some(Value::Array(array)) => Ok(Some(array.shape().to_vec())),
            Some(value) => Err(TableError::ColumnTypeMismatch {
                row_index,
                column: column.to_string(),
                expected: "array",
                found: value.kind(),
            }),
        }
    }

    /// Read one cell's dimensions without retaining an indirect array payload.
    pub fn array_shape_uncached(
        &self,
        row_index: usize,
        column: &str,
    ) -> Result<Option<Vec<usize>>, TableError> {
        self.require_row(row_index)?;
        let definition = self.require_column(column)?;
        require_column_is_array(row_index, column, definition)?;
        if self.inner.rows_are_loaded()
            && self
                .inner
                .undefined_cells()?
                .get(row_index)
                .is_some_and(|set| set.contains(column))
        {
            return Ok(None);
        }
        if let Some(shape) = self.stored_array_shape(row_index, column)? {
            return Ok(shape);
        }
        let mut cells = self.get_array_cells_owned_uncached(column, &[row_index])?;
        Ok(cells.pop().flatten().map(|cell| cell.shape().to_vec()))
    }

    fn stored_array_shape(
        &self,
        row_index: usize,
        column: &str,
    ) -> Result<Option<Option<Vec<usize>>>, TableError> {
        if !matches!(
            self.schema()
                .and_then(|schema| schema.column(column))
                .map(ColumnSchema::column_type),
            Some(ColumnType::Array(_))
        ) {
            return Ok(None);
        }
        let manager = self
            .dm_info
            .iter()
            .find(|manager| manager.columns.iter().any(|name| name == column));
        // Projections may lack manager information. Treat their dependencies
        // conservatively when a backing cell has pending changes.
        self.inner.try_retained_array_shape(
            row_index,
            column,
            manager.map(|manager| {
                crate::storage::virtual_engine::is_virtual_engine(&manager.dm_type)
                    || self.virtual_columns.contains(column)
            }),
        )
    }

    /// Writes `value` to the cell at `(row_index, column)`.
    ///
    /// When a schema is attached the value is validated against the column
    /// schema before writing; new column names are allowed only if they are
    /// declared in the schema. Without a schema the column must already exist
    /// in the row (use [`add_row`][Table::add_row] to populate new rows first).
    ///
    /// Returns [`TableError`] if the row is out of bounds, the column is
    /// unknown per the schema, or the value violates the column type/shape.
    ///
    /// Compatibility note: new cell-oriented write paths should prefer
    /// [`cell_accessor_mut`](Table::cell_accessor_mut).
    pub(crate) fn set_cell(
        &mut self,
        row_index: usize,
        column: &str,
        value: Value,
    ) -> Result<(), TableError> {
        let auto_unlock = self.begin_buffered_mutation("set_cell")?;
        let result = self.set_cell_impl(row_index, column, value);
        self.finish_write_operation(auto_unlock, result)
    }

    fn set_cell_impl(
        &mut self,
        row_index: usize,
        column: &str,
        value: Value,
    ) -> Result<(), TableError> {
        self.require_writable_column(column)?;
        let definition = self.require_column(column)?;
        if let Some(column_schema) = definition {
            validate_cell_against_schema_column(row_index, column_schema, Some(&value))?;
        }
        let has_schema = definition.is_some();
        let views = self.mapped_updates(column, &value)?;
        if !has_schema {
            if self.is_unloaded_construction() {
                return Err(TableError::RowOutOfBounds {
                    row_index,
                    row_count: 0,
                });
            }
            if self.row(row_index)?.get(column).is_none() {
                return Err(TableError::ColumnNotFound {
                    row_index,
                    column: column.to_string(),
                });
            }
        }
        let row = self.inner.editable_cell_row(row_index, column)?;

        if has_schema {
            row.upsert(column.to_string(), value);
            for (name, view) in views {
                row.upsert(name, view);
            }
            return Ok(());
        }

        let target = row
            .get_mut(column)
            .ok_or_else(|| TableError::ColumnNotFound {
                row_index,
                column: column.to_string(),
            })?;
        *target = value;
        Ok(())
    }

    /// Returns all cell values for `column` as an allocated `Vec`.
    ///
    /// This materializes the entire column into memory. For large tables,
    /// prefer [`Table::column_accessor`](Table::column_accessor) with
    /// [`TableColumn::iter`] or [`TableColumn::chunks`] to stream lazily.
    ///
    /// Compatibility note: new column-oriented code should prefer
    /// [`column_accessor`](Table::column_accessor).
    pub(crate) fn column_cells(&self, column: &str) -> Result<Vec<Option<&Value>>, TableError> {
        self.require_column(column)?;
        Ok(self
            .rows()?
            .iter()
            .map(|record| record.get(column))
            .collect())
    }

    /// Returns a chunked iterator over a column's cells.
    ///
    /// Each iteration yields a `Vec<ColumnCellRef>` of up to `chunk_size` rows.
    /// This avoids materializing the entire column at once while still allowing
    /// batch processing.
    ///
    /// Compatibility note: new column-oriented code should prefer
    /// [`column_accessor`](Table::column_accessor).
    pub(crate) fn iter_column_chunks<'a>(
        &'a self,
        column: &str,
        row_range: RowRange,
        chunk_size: usize,
    ) -> Result<ColumnChunkIter<'a>, TableError> {
        let inner = self.get_column_range(column, row_range)?;
        Ok(ColumnChunkIter {
            inner,
            chunk_size: chunk_size.max(1),
        })
    }

    /// Returns a reference to the array value in a cell without cloning.
    ///
    /// Use ndarray's slicing on the returned `ArrayValue` for sub-array access.
    ///
    /// Compatibility note: new cell-oriented code should prefer
    /// [`cell_accessor`](Table::cell_accessor).
    pub(crate) fn get_array_cell(
        &self,
        row_index: usize,
        column: &str,
    ) -> Result<&ArrayValue, TableError> {
        let definition = self.require_column(column)?;
        self.require_row(row_index)?;
        require_column_is_array(row_index, column, definition)?;
        if self.inner.rows_are_loaded()
            && self
                .inner
                .undefined_cells()?
                .get(row_index)
                .is_some_and(|set| set.contains(column))
        {
            return Err(TableError::ColumnNotFound {
                row_index,
                column: column.to_string(),
            });
        }
        match self.inner.array_cell(row_index, column)? {
            crate::table_impl::LazyArrayLookup::Hit(array) => return Ok(array),
            crate::table_impl::LazyArrayLookup::Missing => {
                return Err(TableError::ColumnNotFound {
                    row_index,
                    column: column.to_string(),
                });
            }
            crate::table_impl::LazyArrayLookup::Unknown => {}
        }
        match self.cell(row_index, column)? {
            Some(Value::Array(array)) => Ok(array),
            Some(value) => Err(TableError::ColumnTypeMismatch {
                row_index,
                column: column.to_string(),
                expected: "array",
                found: value.kind(),
            }),
            None => Err(TableError::ColumnNotFound {
                row_index,
                column: column.to_string(),
            }),
        }
    }

    /// Returns owned array values for the selected rows in `column`.
    ///
    /// The output preserves the order of `row_indices`. Missing cells are
    /// returned as `None`.
    ///
    /// Compatibility note: new column-oriented code should prefer
    /// [`column_accessor`](Table::column_accessor).
    pub(crate) fn get_array_cells_owned(
        &self,
        column: &str,
        row_indices: &[usize],
    ) -> Result<Vec<Option<ArrayValue>>, TableError> {
        let definition = self.require_column(column)?;
        self.require_rows(row_indices)?;
        require_column_is_array(
            row_indices.first().copied().unwrap_or(0),
            column,
            definition,
        )?;
        if !self.inner.rows_are_loaded()
            && let Some(values) = self.inner.array_cells_owned(row_indices, column)?
        {
            return Ok(values);
        }
        cells::resident_array_cells_owned(self, column, row_indices)
    }

    pub(crate) fn get_array_cells_owned_uncached(
        &self,
        column: &str,
        row_indices: &[usize],
    ) -> Result<Vec<Option<ArrayValue>>, TableError> {
        let definition = self.require_column(column)?;
        self.require_rows(row_indices)?;
        require_column_is_array(
            row_indices.first().copied().unwrap_or(0),
            column,
            definition,
        )?;
        if !self.inner.rows_are_loaded()
            && let Some(values) = self.inner.array_cells_owned_uncached(row_indices, column)?
        {
            return Ok(values);
        }
        cells::resident_array_cells_owned(self, column, row_indices)
    }

    pub(crate) fn get_array_cells_2d_channel_range_typed_uncached(
        &self,
        column: &str,
        row_indices: &[usize],
        channel_start: usize,
        channel_count: usize,
    ) -> Result<Option<SelectedArray2DCells>, TableError> {
        self.require_column(column)?;
        self.require_rows(row_indices)?;
        self.inner.array_cells_2d_channel_range_typed_uncached(
            row_indices,
            column,
            channel_start,
            channel_count,
        )
    }

    pub(crate) fn fill_array_cells_2d_channel_range_typed_uncached(
        &self,
        column: &str,
        row_indices: &[usize],
        channel_start: usize,
        channel_count: usize,
        destination: SelectedArray2DCellsMut<'_>,
    ) -> Result<Option<SelectedArray2DShape>, TableError> {
        let mut session = crate::storage::TileReadSession::default();
        self.fill_array_cells_2d_channel_range_typed_uncached_with_session(
            column,
            row_indices,
            channel_start,
            channel_count,
            destination,
            &mut session,
        )
    }

    pub(crate) fn fill_array_cells_2d_channel_range_typed_uncached_with_session(
        &self,
        column: &str,
        row_indices: &[usize],
        channel_start: usize,
        channel_count: usize,
        destination: SelectedArray2DCellsMut<'_>,
        session: &mut crate::storage::TileReadSession,
    ) -> Result<Option<SelectedArray2DShape>, TableError> {
        self.require_column(column)?;
        self.require_rows(row_indices)?;
        self.inner
            .array_cells_2d_channel_range_typed_uncached_into_with_session(
                row_indices,
                column,
                channel_start,
                channel_count,
                destination,
                session,
            )
    }

    pub(crate) fn fill_array_cells_2d_channel_range_slice_uncached_with_session(
        &self,
        column: &str,
        row_indices: &[usize],
        channel_start: usize,
        channel_count: usize,
        destination: crate::RowChannelSliceMut<'_>,
        session: &mut crate::TileReadSession,
    ) -> Result<Option<SelectedArray2DShape>, TableError> {
        self.require_column(column)?;
        self.require_rows(row_indices)?;
        self.inner
            .array_cells_2d_channel_range_slice_uncached_into_with_session(
                row_indices,
                column,
                channel_start,
                channel_count,
                destination,
                session,
            )
    }

    pub(crate) fn get_array_cells_1d_typed_uncached(
        &self,
        column: &str,
        row_indices: &[usize],
    ) -> Result<SelectedArray1DCells, TableError> {
        self.require_column(column)?;
        self.require_rows(row_indices)?;
        self.inner
            .array_cells_1d_typed_uncached(row_indices, column)
    }

    pub(crate) fn fill_array_cells_1d_typed_uncached(
        &self,
        column: &str,
        row_indices: &[usize],
        destination: SelectedArray1DCellsMut<'_>,
    ) -> Result<SelectedArray1DShape, TableError> {
        let mut session = crate::storage::TileReadSession::default();
        self.fill_array_cells_1d_typed_uncached_with_session(
            column,
            row_indices,
            destination,
            &mut session,
        )
    }

    pub(crate) fn fill_array_cells_1d_typed_uncached_with_session(
        &self,
        column: &str,
        row_indices: &[usize],
        destination: SelectedArray1DCellsMut<'_>,
        session: &mut crate::storage::TileReadSession,
    ) -> Result<SelectedArray1DShape, TableError> {
        self.require_column(column)?;
        self.require_rows(row_indices)?;
        self.inner.array_cells_1d_typed_uncached_into_with_session(
            row_indices,
            column,
            destination,
            session,
        )
    }

    /// Returns owned scalar values for every row in `column`.
    ///
    /// Missing cells are returned as `None`.
    ///
    /// Compatibility note: new column-oriented code should prefer
    /// [`column_accessor`](Table::column_accessor).
    pub(crate) fn get_scalar_cells_owned(
        &self,
        column: &str,
    ) -> Result<Vec<Option<ScalarValue>>, TableError> {
        let definition = self.require_column(column)?;
        require_column_is_scalar(0, column, definition)?;
        if !self.inner.rows_are_loaded()
            && let Some(values) = self.inner.scalar_cells_owned(column)?
        {
            return Ok(values);
        }
        cells::resident_scalar_cells_owned(self, column)
    }

    /// Returns owned scalar values for every row in each requested column.
    ///
    /// Missing cells are returned as `None`. Disk-backed callers should prefer
    /// this over repeated single-column calls when several scalar columns from
    /// the same storage manager are needed together.
    pub fn scalar_columns_owned(
        &self,
        columns: &[&str],
    ) -> Result<HashMap<String, Vec<Option<ScalarValue>>>, TableError> {
        for &column in columns {
            let definition = self.require_column(column)?;
            require_column_is_scalar(0, column, definition)?;
        }
        if !self.inner.rows_are_loaded()
            && let Some(values_by_column) = self.inner.scalar_columns_owned(columns)?
        {
            return Ok(values_by_column);
        }
        columns
            .iter()
            .map(|&column| {
                self.get_scalar_cells_owned(column)
                    .map(|values| (column.to_string(), values))
            })
            .collect()
    }

    /// Load persisted scalar columns together without opening a table handle.
    /// Missing cells return `None`. Callers with a handle and pending edits
    /// should use [`Self::scalar_columns_owned`] to include those edits.
    ///
    /// # Errors
    /// Returns an error if the table, a required manager or a requested
    /// scalar column is unavailable or unreadable.
    pub fn read_scalar_columns_from_disk(
        path: &Path,
        columns: &[&str],
    ) -> Result<HashMap<String, Vec<Option<ScalarValue>>>, TableError> {
        let names = columns.iter().copied().collect::<HashSet<_>>();
        let snapshot =
            CompositeStorage.load_named_scalar_columns_with_row_hint(path, &names, None)?;
        for &column in columns {
            if !snapshot.columns.contains_key(column) {
                return Err(TableError::SchemaColumnUnknown {
                    column: column.into(),
                });
            }
        }
        Ok(snapshot.columns)
    }

    /// Returns required scalar values for every row in each requested column.
    ///
    /// This is a typed, column-oriented variant of
    /// [`scalar_columns_owned`](Self::scalar_columns_owned) for hot paths that
    /// know the selected scalar columns are fully populated.
    pub fn required_scalar_columns_owned(
        &self,
        columns: &[&str],
    ) -> Result<HashMap<String, RequiredScalarColumnValues>, TableError> {
        for &column in columns {
            if let Some(def) = self.require_column(column)?
                && !matches!(def.column_type(), ColumnType::Scalar)
            {
                return Err(TableError::Storage(format!(
                    "required scalar column {column} is not a scalar column"
                )));
            }
        }
        if let Some(values_by_column) = self.inner.required_scalar_columns_owned(columns)? {
            return Ok(values_by_column
                .into_iter()
                .map(|(name, values)| (name, required_scalar_column_values(values)))
                .collect());
        }
        columns
            .iter()
            .map(|&column| {
                let values = self.get_scalar_cells_owned(column)?;
                required_scalar_column_values_from_optional_scalars(&values, column, self.schema())
                    .map(|values| (column.to_string(), values))
            })
            .collect()
    }

    /// Returns typed required scalar values for selected rows in each column.
    ///
    /// Storage managers may coalesce these reads by manager and bucket. This
    /// remains a column/cell operation; manager bindings persisted by CASA are
    /// honored rather than replaced by a separate read convention.
    pub fn required_scalar_columns_owned_for_rows(
        &self,
        columns: &[&str],
        row_indices: &[usize],
    ) -> Result<HashMap<String, RequiredScalarColumnValues>, TableError> {
        for &column in columns {
            if let Some(def) = self.require_column(column)?
                && !matches!(def.column_type(), ColumnType::Scalar)
            {
                return Err(TableError::Storage(format!(
                    "required scalar column {column} is not a scalar column"
                )));
            }
        }
        self.require_rows(row_indices)?;
        if let Some(values_by_column) = self
            .inner
            .required_scalar_columns_owned_for_rows(row_indices, columns)?
        {
            return Ok(values_by_column
                .into_iter()
                .map(|(name, values)| (name, required_scalar_column_values(values)))
                .collect());
        }
        columns
            .iter()
            .map(|&column| {
                let values = self.get_scalar_cells_owned_for_rows(column, row_indices)?;
                required_scalar_column_values_from_optional_scalars(&values, column, self.schema())
                    .map(|values| (column.to_string(), values))
            })
            .collect()
    }

    /// Fill caller-owned typed vectors for required scalar values at selected
    /// rows while preserving storage-manager grouped I/O on unmodified lazy
    /// plain tables, and falling back to cell reads on loaded, edited, virtual,
    /// or non-plain tables.
    pub fn required_scalar_columns_for_rows_into(
        &self,
        row_indices: &[usize],
        destinations: &mut [RequiredScalarColumnDestination<'_>],
    ) -> Result<(), TableError> {
        let mut names = HashSet::with_capacity(destinations.len());
        let mut has_virtual = false;
        for destination in destinations.iter() {
            let column = destination.column();
            let definition = self.require_column(column)?;
            if !names.insert(column) {
                return Err(TableError::Storage(format!(
                    "required scalar reusable fill contains duplicate column '{column}'"
                )));
            }
            if let Some(schema_column) = definition {
                validate_required_scalar_destination_schema(schema_column, destination)?;
            }
            has_virtual |= self.is_virtual_column(column);
        }
        self.require_rows(row_indices)?;
        if destinations.is_empty() {
            return Ok(());
        }
        if !has_virtual
            && self
                .inner
                .try_required_scalar_columns_for_rows_into(row_indices, destinations)?
        {
            return Ok(());
        }
        for destination in destinations.iter_mut() {
            let values = self.get_scalar_cells_owned_for_rows(destination.column(), row_indices)?;
            fill_required_scalar_destination_from_optional_scalars(destination, &values)?;
        }
        Ok(())
    }

    pub(crate) fn get_scalar_cells_owned_for_rows(
        &self,
        column: &str,
        row_indices: &[usize],
    ) -> Result<Vec<Option<ScalarValue>>, TableError> {
        let definition = self.require_column(column)?;
        self.require_rows(row_indices)?;
        require_column_is_scalar(
            row_indices.first().copied().unwrap_or(0),
            column,
            definition,
        )?;
        if !self.inner.rows_are_loaded()
            && let Some(values) = self
                .inner
                .scalar_cells_owned_for_rows(row_indices, column)?
        {
            return Ok(values);
        }
        cells::resident_scalar_cells_owned_for_rows(self, column, row_indices)
    }

    /// Returns a reference to the scalar value in a cell without cloning.
    ///
    /// Compatibility note: new cell-oriented code should prefer
    /// [`cell_accessor`](Table::cell_accessor).
    pub(crate) fn get_scalar_cell(
        &self,
        row_index: usize,
        column: &str,
    ) -> Result<&ScalarValue, TableError> {
        let definition = self.require_column(column)?;
        self.require_row(row_index)?;
        require_column_is_scalar(row_index, column, definition)?;
        match self.inner.scalar_cell(row_index, column)? {
            crate::table_impl::LazyScalarLookup::Hit(scalar) => return Ok(scalar),
            crate::table_impl::LazyScalarLookup::Missing => {
                return Err(TableError::ColumnNotFound {
                    row_index,
                    column: column.to_string(),
                });
            }
            crate::table_impl::LazyScalarLookup::Unknown => {}
        }
        match self.cell(row_index, column)? {
            Some(Value::Scalar(scalar)) => Ok(scalar),
            Some(value) => Err(TableError::ColumnTypeMismatch {
                row_index,
                column: column.to_string(),
                expected: "scalar",
                found: value.kind(),
            }),
            None => Err(TableError::ColumnNotFound {
                row_index,
                column: column.to_string(),
            }),
        }
    }

    /// Updates a scalar cell while preserving lazy column-backed state when possible.
    ///
    /// This is an advanced path for callers that already know the replacement
    /// value satisfies the schema. When the table is still in lazy mode, it
    /// updates the cached scalar column rather than forcing full-row
    /// materialization. If rows are already loaded, it mutates the row in
    /// memory directly.
    ///
    /// Compatibility note: new write paths should prefer
    /// [`cell_accessor_mut`](Table::cell_accessor_mut) or
    /// [`column_accessor_mut`](Table::column_accessor_mut).
    pub(crate) fn write_scalar_cell_bound(
        &mut self,
        row_index: usize,
        column: &str,
        value: ScalarValue,
    ) -> Result<(), TableError> {
        let auto_unlock = self.begin_buffered_mutation("write_scalar_cell_bound")?;
        let result = (|| {
            self.require_column(column)?;
            self.require_writable_column(column)?;
            self.require_row_index_without_loading_rows(row_index)?;
            let Some(value) = self
                .inner
                .set_cached_scalar_cell(row_index, column, value)?
            else {
                return Ok(());
            };
            self.set_cell_impl(row_index, column, Value::Scalar(value))
        })();
        self.finish_write_operation(auto_unlock, result)
    }

    /// Updates an array cell while preserving lazy column-backed state when possible.
    ///
    /// This is an advanced path for callers that already know the replacement
    /// value satisfies the schema. When the table is still in lazy mode, it
    /// updates the cached array column rather than forcing full-row
    /// materialization. If rows are already loaded, it mutates the row in
    /// memory directly.
    ///
    /// Compatibility note: new write paths should prefer
    /// [`cell_accessor_mut`](Table::cell_accessor_mut) or
    /// [`column_accessor_mut`](Table::column_accessor_mut).
    pub(crate) fn write_array_cell_bound(
        &mut self,
        row_index: usize,
        column: &str,
        value: ArrayValue,
    ) -> Result<(), TableError> {
        let auto_unlock = self.begin_buffered_mutation("write_array_cell_bound")?;
        let result = (|| {
            self.require_column(column)?;
            self.require_writable_column(column)?;
            self.require_row_index_without_loading_rows(row_index)?;
            if self.is_mapped_backing(column)? {
                return self.set_cell_impl(row_index, column, Value::Array(value));
            }
            let Some(value) = self.inner.set_cached_array_cell(row_index, column, value)? else {
                return Ok(());
            };
            self.set_cell_impl(row_index, column, Value::Array(value))
        })();
        self.finish_write_operation(auto_unlock, result)
    }

    /// Reserves sparse lazy-update capacity for repeated array-cell writes.
    ///
    /// This is useful when a caller knows it will update many rows of the same
    /// array column while keeping the table in lazy disk-backed mode.
    pub fn reserve_array_cell_updates(&mut self, column: &str, additional: usize) {
        self.inner.reserve_pending_array_cells(column, additional);
    }

    /// Returns the table-level keyword record.
    ///
    /// Keywords are arbitrary key/value pairs attached to the table as a whole.
    /// They correspond to the `TableRecord` stored in C++ casacore's `Table`
    /// object and are persisted alongside the row data.
    pub fn keywords(&self) -> &RecordValue {
        self.inner.keywords()
    }

    /// Returns a mutable reference to the table-level keyword record.
    ///
    /// Use this to insert or update table-level keywords before saving.
    pub fn keywords_mut(&mut self) -> &mut RecordValue {
        self.inner.keywords_mut()
    }

    /// Returns the keyword record for `column`, or `None` if no keywords have been set.
    ///
    /// Per-column keywords correspond to the `TableRecord` stored in C++
    /// casacore's `ROTableColumn::keywordSet()`.
    pub fn column_keywords(&self, column: &str) -> Option<&RecordValue> {
        self.inner.column_keywords(column)
    }

    /// Sets the keyword record for `column`, replacing any existing keywords.
    pub fn set_column_keywords(&mut self, column: impl Into<String>, keywords: RecordValue) {
        self.inner.set_column_keywords(column.into(), keywords);
    }

    /// Returns `true` if `column` has quantum (unit) metadata keywords.
    ///
    /// Convenience wrapper around
    /// [`TableQuantumDesc::has_quanta`](crate::table_quantum::TableQuantumDesc::has_quanta).
    pub fn has_quantum_column(&self, column: &str) -> bool {
        crate::table_quantum::TableQuantumDesc::has_quanta(self, column)
    }

    /// Reconstructs the quantum descriptor for `column`, if present.
    ///
    /// Returns `None` if the column has no `QuantumUnits` or `VariableUnits`
    /// keyword. Convenience wrapper around
    /// [`TableQuantumDesc::reconstruct`](crate::table_quantum::TableQuantumDesc::reconstruct).
    pub fn quantum_desc(&self, column: &str) -> Option<crate::table_quantum::TableQuantumDesc> {
        crate::table_quantum::TableQuantumDesc::reconstruct(self, column)
    }

    fn is_unloaded_construction(&self) -> bool {
        !self.inner.rows_are_loaded() && self.source_path.is_none()
    }

    pub(super) fn require_column(&self, column: &str) -> Result<Option<&ColumnSchema>, TableError> {
        let Some(schema) = self.schema() else {
            return Ok(None);
        };
        let definition = schema
            .column(column)
            .ok_or_else(|| TableError::SchemaColumnUnknown {
                column: column.to_string(),
            })?;
        Ok(Some(definition))
    }

    pub(super) fn require_rows(&self, row_indices: &[usize]) -> Result<(), TableError> {
        for &row_index in row_indices {
            self.require_row_index_without_loading_rows(row_index)?;
        }
        Ok(())
    }

    pub(super) fn require_row_index_without_loading_rows(
        &self,
        row_index: usize,
    ) -> Result<(), TableError> {
        if row_index >= self.row_count() {
            return Err(TableError::RowOutOfBounds {
                row_index,
                row_count: self.row_count(),
            });
        }
        Ok(())
    }

    /// Checks that `row_index` is a row, without loading the rows of a table
    /// read lazily (`row` does).
    fn require_row(&self, row_index: usize) -> Result<(), TableError> {
        self.require_row_index_without_loading_rows(row_index)
    }
}
