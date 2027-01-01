// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

pub(super) fn compile_prepared_row_slots(
    table: &Table,
    columns: &[&str],
) -> Result<
    (
        Vec<PreparedRowSlot>,
        std::collections::HashMap<String, usize>,
    ),
    TableError,
> {
    let schema = table
        .schema()
        .ok_or(TableError::PreparedRowRequiresSchema)?;
    let mut slots = Vec::with_capacity(columns.len());
    let mut column_indices = std::collections::HashMap::with_capacity(columns.len());

    for &column in columns {
        table.require_column(column)?;
        let schema_column = schema
            .columns()
            .iter()
            .find(|candidate| candidate.name() == column)
            .ok_or_else(|| TableError::SchemaColumnUnknown {
                column: column.to_string(),
            })?;
        let kind = match schema_column.column_type() {
            ColumnType::Scalar => PreparedRowSlotKind::Scalar,
            ColumnType::Array(_) => PreparedRowSlotKind::Array,
            ColumnType::Record => {
                return Err(TableError::PreparedRowRecordColumnUnsupported {
                    column: column.to_string(),
                });
            }
        };
        let slot_index = slots.len();
        slots.push(PreparedRowSlot {
            column: column.to_string(),
            kind,
            schema_column: schema_column.clone(),
        });
        column_indices
            .entry(column.to_string())
            .or_insert(slot_index);
    }

    Ok((slots, column_indices))
}

pub(super) fn placeholder_value(kind: PreparedRowSlotKind) -> Value {
    match kind {
        PreparedRowSlotKind::Scalar => Value::Scalar(ScalarValue::Bool(false)),
        PreparedRowSlotKind::Array => Value::Array(ArrayValue::from_bool_vec(Vec::new())),
    }
}

pub(super) fn prepared_row_record(slots: &[PreparedRowSlot]) -> RecordValue {
    RecordValue::new(
        slots
            .iter()
            .map(|slot| RecordField::new(slot.column.clone(), placeholder_value(slot.kind)))
            .collect(),
    )
}

pub(super) fn load_prepared_row_value(
    table: &Table,
    row_index: usize,
    slot: &PreparedRowSlot,
) -> Result<Value, TableError> {
    match slot.kind {
        PreparedRowSlotKind::Scalar => table
            .get_scalar_cell(row_index, &slot.column)
            .map(|value| Value::Scalar(value.clone())),
        PreparedRowSlotKind::Array => table
            .get_array_cell(row_index, &slot.column)
            .map(|value| Value::Array(value.clone())),
    }
}

pub(super) fn fill_prepared_row_buffer(
    table: &Table,
    slots: &[PreparedRowSlot],
    row: &mut RecordValue,
    row_index: usize,
) -> Result<(), TableError> {
    let aligned = row.fields().len() == slots.len()
        && slots
            .iter()
            .zip(row.fields().iter())
            .all(|(slot, field)| field.name == slot.column);
    if !aligned {
        *row = prepared_row_record(slots);
    }
    let fields = row.fields_mut();
    for (slot, field) in slots.iter().zip(fields.iter_mut()) {
        field.value = load_prepared_row_value(table, row_index, slot)?;
    }
    Ok(())
}

/// The value of the slot `slot_index`, column `column`, in a cached row of
/// the prepared columns: at the slot's position, unless an undefined cell
/// before it, which a row leaves out, moved it; `None` for an undefined
/// cell.
pub(super) fn cached_slot_value<'r>(
    row: &'r RecordValue,
    slot_index: usize,
    column: &str,
) -> Option<&'r Value> {
    row.fields()
        .get(slot_index)
        .filter(|field| field.name == column)
        .or_else(|| row.fields().iter().find(|field| field.name == column))
        .map(|field| &field.value)
}

pub(super) fn current_prepared_row_index(row_index: Option<usize>) -> Result<usize, TableError> {
    row_index.ok_or(TableError::RowOutOfBounds {
        row_index: 0,
        row_count: 0,
    })
}

fn validate_prepared_slot_value(
    row_index: usize,
    slot: &PreparedRowSlot,
    value: &Value,
) -> Result<(), TableError> {
    validate_cell_against_schema_column(row_index, &slot.schema_column, Some(value))?;
    match (slot.kind, value) {
        (PreparedRowSlotKind::Scalar, Value::Scalar(_))
        | (PreparedRowSlotKind::Array, Value::Array(_)) => Ok(()),
        (PreparedRowSlotKind::Scalar, value) => Err(TableError::ColumnTypeMismatch {
            row_index,
            column: slot.column.clone(),
            expected: "scalar",
            found: value.kind(),
        }),
        (PreparedRowSlotKind::Array, value) => Err(TableError::ColumnTypeMismatch {
            row_index,
            column: slot.column.clone(),
            expected: "array",
            found: value.kind(),
        }),
    }
}

pub(super) fn flush_prepared_row_buffer(
    table: &mut Table,
    slots: &[PreparedRowSlot],
    row: &RecordValue,
    row_index: usize,
) -> Result<(), TableError> {
    let fields = row.fields();
    if fields.len() != slots.len() {
        for slot in slots {
            if row.get(&slot.column).is_none() {
                return Err(TableError::ColumnNotFound {
                    row_index,
                    column: slot.column.clone(),
                });
            }
        }
        for field in fields {
            if !slots.iter().any(|slot| slot.column == field.name) {
                return Err(TableError::RowContainsUnknownColumn {
                    row_index,
                    column: field.name.clone(),
                });
            }
        }
        return Err(TableError::Schema(format!(
            "prepared row {row_index} has {} fields; expected {}",
            fields.len(),
            slots.len()
        )));
    }
    for (slot, field) in slots.iter().zip(fields.iter()) {
        if field.name != slot.column {
            return Err(TableError::RowContainsUnknownColumn {
                row_index,
                column: field.name.clone(),
            });
        }
        validate_prepared_slot_value(row_index, slot, &field.value)?;
    }

    let auto_unlock = table.begin_buffered_mutation("flush_prepared_row")?;
    let result = (|| {
        for (slot, field) in slots.iter().zip(fields.iter()) {
            match (slot.kind, &field.value) {
                (PreparedRowSlotKind::Scalar, Value::Scalar(value)) => {
                    table.write_scalar_cell_bound(row_index, &slot.column, value.clone())?;
                }
                (PreparedRowSlotKind::Array, Value::Array(value)) => {
                    table.write_array_cell_bound(row_index, &slot.column, value.clone())?;
                }
                _ => unreachable!("prepared slot value validated before flush"),
            }
        }
        Ok(())
    })();
    table.finish_write_operation(auto_unlock, result)
}

impl<'a> TableRow<'a> {
    /// Returns the number of rows in the underlying table.
    pub fn row_count(&self) -> usize {
        self.table.row_count()
    }

    /// Prepares a reusable row buffer for `columns`.
    ///
    /// The returned accessor compiles a stable slot order once and reuses a
    /// single `RecordValue` buffer across repeated row loads.
    pub fn prepare(self, columns: &[&str]) -> Result<PreparedTableRow<'a>, TableError> {
        let (slots, column_indices) = compile_prepared_row_slots(self.table, columns)?;
        Ok(PreparedTableRow {
            table: self.table,
            row: prepared_row_record(&slots),
            slots,
            column_indices,
            cached_rows: self.table.inner.prepared_rows(columns)?,
            row_index: None,
            row_materialized: false,
        })
    }

    /// Returns the row at `row_index`.
    pub fn row(&self, row_index: usize) -> Result<&'a RecordValue, TableError> {
        self.table.row(row_index)
    }

    /// Returns a cell accessor for `(row_index, column)`.
    pub fn cell(&self, row_index: usize, column: &str) -> Result<TableCell<'a>, TableError> {
        self.table.cell_accessor(row_index, column)
    }

    /// Returns the scalar cell at `(row_index, column)`.
    pub fn scalar_cell(
        &self,
        row_index: usize,
        column: &str,
    ) -> Result<&'a ScalarValue, TableError> {
        self.table.get_scalar_cell(row_index, column)
    }

    /// Returns the array cell at `(row_index, column)`.
    pub fn array_cell(&self, row_index: usize, column: &str) -> Result<&'a ArrayValue, TableError> {
        self.table.get_array_cell(row_index, column)
    }

    /// Returns the record cell at `(row_index, column)`.
    pub fn record_cell(&self, row_index: usize, column: &str) -> Result<RecordValue, TableError> {
        self.table.record_cell(row_index, column)
    }
}

impl<'a> TableRowMut<'a> {
    /// Returns the number of rows in the underlying table.
    pub fn row_count(&self) -> usize {
        self.table.row_count()
    }

    /// Prepares a reusable mutable row buffer for `columns`.
    ///
    /// Call [`PreparedTableRowMut::flush`] after the final mutation so the
    /// last loaded row is written back through the table accessor layer.
    pub fn prepare(self, columns: &[&str]) -> Result<PreparedTableRowMut<'a>, TableError> {
        let mut seen = HashSet::with_capacity(columns.len());
        for &column in columns {
            if !seen.insert(column) {
                return Err(TableError::Storage(format!(
                    "prepared mutable row contains duplicate column '{column}'"
                )));
            }
            self.table.require_writable_column(column)?;
        }
        let (slots, column_indices) = compile_prepared_row_slots(self.table, columns)?;
        Ok(PreparedTableRowMut {
            table: self.table,
            row: prepared_row_record(&slots),
            slots,
            column_indices,
            row_index: None,
            row_materialized: false,
            dirty: false,
        })
    }

    /// Returns the row at `row_index`.
    pub fn row(&self, row_index: usize) -> Result<&RecordValue, TableError> {
        self.table.row(row_index)
    }

    /// Returns the row at `row_index` for direct mutation.
    pub fn row_mut(&mut self, row_index: usize) -> Result<&mut RecordValue, TableError> {
        self.table.row_mut(row_index)
    }

    /// Returns a read-only cell accessor for `(row_index, column)`.
    pub fn cell(&self, row_index: usize, column: &str) -> Result<TableCell<'_>, TableError> {
        self.table.cell_accessor(row_index, column)
    }

    /// Returns a mutable cell accessor for `(row_index, column)`.
    pub fn cell_mut(
        &mut self,
        row_index: usize,
        column: &str,
    ) -> Result<TableCellMut<'_>, TableError> {
        self.table.cell_accessor_mut(row_index, column)
    }

    /// Writes `value` to `(row_index, column)`.
    pub fn set_cell(
        &mut self,
        row_index: usize,
        column: &str,
        value: Value,
    ) -> Result<(), TableError> {
        self.table.set_cell(row_index, column, value)
    }

    /// Writes a record value to `(row_index, column)`.
    pub fn set_record_cell(
        &mut self,
        row_index: usize,
        column: &str,
        value: RecordValue,
    ) -> Result<(), TableError> {
        self.table.set_record_cell(row_index, column, value)
    }
}

impl PreparedRowAppender<'_> {
    /// Append one row through this schema proof.
    pub fn append(&mut self, row: RecordValue) -> Result<(), TableError> {
        self.table
            .append_row_inner("append_row_bound", row, Some(&self.schema))
    }

    /// Append a sequence of rows, stopping before the first invalid row.
    ///
    /// Rows accepted before a later value-validation error remain appended;
    /// callers that require transactional construction should prepare and
    /// validate their values before opening the appender.
    pub fn extend<I>(&mut self, rows: I) -> Result<usize, TableError>
    where
        I: IntoIterator<Item = RecordValue>,
    {
        let mut count = 0;
        for row in rows {
            self.append(row)?;
            count += 1;
        }
        Ok(count)
    }

    /// Return the number of rows currently in the table.
    pub fn row_count(&self) -> usize {
        self.table.row_count()
    }
}

impl<'a> PreparedTableRow<'a> {
    /// Returns the number of rows in the underlying table.
    pub fn row_count(&self) -> usize {
        self.table.row_count()
    }

    /// Returns the stable slot index for `column`.
    pub fn column_index(&self, column: &str) -> Option<usize> {
        self.column_indices.get(column).copied()
    }

    /// Returns the currently loaded row index, if any.
    pub fn current_row_index(&self) -> Option<usize> {
        self.row_index
    }

    /// Returns the current reusable row buffer, if one has been loaded.
    pub fn row(&mut self) -> Option<&RecordValue> {
        let row_index = self.row_index?;
        if let Some(rows) = self.cached_rows.as_ref() {
            if !self.row_materialized {
                let cached_row = rows.get(row_index)?;
                // As without cached rows, a row with an undefined cell has
                // no buffer.
                for (slot_index, target) in self.row.fields_mut().iter_mut().enumerate() {
                    target.value = cached_slot_value(cached_row, slot_index, &target.name)?.clone();
                }
                self.row_materialized = true;
            }
            return Some(&self.row);
        }
        if !self.row_materialized {
            fill_prepared_row_buffer(self.table, &self.slots, &mut self.row, row_index).ok()?;
            self.row_materialized = true;
        }
        Some(&self.row)
    }

    /// Selects `row_index` as the current row for indexed access.
    pub fn load(&mut self, row_index: usize) -> Result<(), TableError> {
        self.table
            .require_row_index_without_loading_rows(row_index)?;
        self.row_index = Some(row_index);
        self.row_materialized = false;
        Ok(())
    }

    /// Returns the scalar value for `slot_index` in the current row without cloning.
    pub fn scalar_at(&self, slot_index: usize) -> Result<&ScalarValue, TableError> {
        let row_index = current_prepared_row_index(self.row_index)?;
        let slot = self
            .slots
            .get(slot_index)
            .ok_or_else(|| TableError::SchemaColumnUnknown {
                column: format!("#{slot_index}"),
            })?;
        if slot.kind != PreparedRowSlotKind::Scalar {
            return Err(TableError::ColumnTypeMismatch {
                row_index,
                column: slot.column.clone(),
                expected: "scalar",
                found: ValueKind::Array,
            });
        }
        if let Some(rows) = self.cached_rows.as_ref() {
            let row = rows.get(row_index).ok_or(TableError::RowOutOfBounds {
                row_index,
                row_count: rows.len(),
            })?;
            return match cached_slot_value(row, slot_index, &slot.column) {
                Some(Value::Scalar(value)) => Ok(value),
                Some(value) => Err(TableError::ColumnTypeMismatch {
                    row_index,
                    column: slot.column.clone(),
                    expected: "scalar",
                    found: value.kind(),
                }),
                None => Err(TableError::ColumnNotFound {
                    row_index,
                    column: slot.column.clone(),
                }),
            };
        }
        self.table.get_scalar_cell(row_index, &slot.column)
    }

    /// Returns the array value for `slot_index` in the current row without cloning.
    pub fn array_at(&self, slot_index: usize) -> Result<&ArrayValue, TableError> {
        let row_index = current_prepared_row_index(self.row_index)?;
        let slot = self
            .slots
            .get(slot_index)
            .ok_or_else(|| TableError::SchemaColumnUnknown {
                column: format!("#{slot_index}"),
            })?;
        if slot.kind != PreparedRowSlotKind::Array {
            return Err(TableError::ColumnTypeMismatch {
                row_index,
                column: slot.column.clone(),
                expected: "array",
                found: ValueKind::Scalar,
            });
        }
        if let Some(rows) = self.cached_rows.as_ref() {
            let row = rows.get(row_index).ok_or(TableError::RowOutOfBounds {
                row_index,
                row_count: rows.len(),
            })?;
            return match cached_slot_value(row, slot_index, &slot.column) {
                Some(Value::Array(value)) => Ok(value),
                Some(value) => Err(TableError::ColumnTypeMismatch {
                    row_index,
                    column: slot.column.clone(),
                    expected: "array",
                    found: value.kind(),
                }),
                None => Err(TableError::ColumnNotFound {
                    row_index,
                    column: slot.column.clone(),
                }),
            };
        }
        self.table.get_array_cell(row_index, &slot.column)
    }
}

impl<'a> PreparedTableRowMut<'a> {
    /// Returns the number of rows in the underlying table.
    pub fn row_count(&self) -> usize {
        self.table.row_count()
    }

    /// Returns the stable slot index for `column`.
    pub fn column_index(&self, column: &str) -> Option<usize> {
        self.column_indices.get(column).copied()
    }

    /// Returns the currently loaded row index, if any.
    pub fn current_row_index(&self) -> Option<usize> {
        self.row_index
    }

    /// Returns the current reusable row buffer, if one has been loaded.
    pub fn row(&self) -> Option<&RecordValue> {
        self.row_materialized.then_some(&self.row)
    }

    /// Returns the current reusable row buffer for mutation, if one has been loaded.
    pub fn row_mut(&mut self) -> Option<&mut RecordValue> {
        if self.row_materialized {
            self.dirty = true;
            Some(&mut self.row)
        } else {
            None
        }
    }

    /// Loads `row_index` into the reusable row buffer.
    ///
    /// If the current row buffer is dirty and `row_index` differs from the
    /// loaded row, the current row is flushed first.
    pub fn load(&mut self, row_index: usize) -> Result<&RecordValue, TableError> {
        self.table
            .require_row_index_without_loading_rows(row_index)?;
        if self.row_index != Some(row_index) || !self.row_materialized {
            self.flush()?;
            self.row_materialized = false;
            fill_prepared_row_buffer(self.table, &self.slots, &mut self.row, row_index)?;
            self.row_index = Some(row_index);
            self.row_materialized = true;
        }
        Ok(&self.row)
    }

    /// Selects `row_index` as the current row for direct indexed writes.
    ///
    /// This avoids loading the reusable row buffer unless [`row_mut`](Self::row_mut)
    /// is used afterwards.
    pub fn seek(&mut self, row_index: usize) -> Result<(), TableError> {
        self.table
            .require_row_index_without_loading_rows(row_index)?;
        if self.row_index != Some(row_index) && self.dirty {
            self.flush()?;
        }
        if self.row_index != Some(row_index) {
            self.row_materialized = false;
        }
        self.row_index = Some(row_index);
        Ok(())
    }

    /// Flushes the current row buffer through the table accessor layer.
    pub fn flush(&mut self) -> Result<(), TableError> {
        let Some(row_index) = self.row_index else {
            self.dirty = false;
            return Ok(());
        };
        if self.dirty {
            flush_prepared_row_buffer(self.table, &self.slots, &self.row, row_index)?;
            self.dirty = false;
        }
        Ok(())
    }

    /// Writes `value` to `slot_index` in the currently selected row.
    ///
    /// This is the fast path for callers that already computed replacement
    /// values and do not need a materialized row buffer.
    pub fn set_value_at(&mut self, slot_index: usize, value: Value) -> Result<(), TableError> {
        let row_index = current_prepared_row_index(self.row_index)?;
        let slot = self
            .slots
            .get(slot_index)
            .ok_or_else(|| TableError::SchemaColumnUnknown {
                column: format!("#{slot_index}"),
            })?;
        validate_prepared_slot_value(row_index, slot, &value)?;
        if self.dirty && self.row_materialized {
            if let Some(field) = self
                .row
                .fields_mut()
                .get_mut(slot_index)
                .filter(|field| field.name == slot.column)
            {
                field.value = value;
                return Ok(());
            }
            let target =
                self.row
                    .get_mut(&slot.column)
                    .ok_or_else(|| TableError::ColumnNotFound {
                        row_index,
                        column: slot.column.clone(),
                    })?;
            *target = value;
            return Ok(());
        }
        let cached_copy = self.row_materialized.then(|| value.clone());
        match (slot.kind, value) {
            (PreparedRowSlotKind::Scalar, Value::Scalar(value)) => self
                .table
                .write_scalar_cell_bound(row_index, &slot.column, value)?,
            (PreparedRowSlotKind::Array, Value::Array(value)) => self
                .table
                .write_array_cell_bound(row_index, &slot.column, value)?,
            _ => unreachable!("prepared slot value validated before write"),
        }
        if let Some(cached) = cached_copy
            && let Some(field) = self
                .row
                .fields_mut()
                .get_mut(slot_index)
                .filter(|field| field.name == slot.column)
        {
            field.value = cached;
        }
        Ok(())
    }
}

pub(super) fn required_scalar_column_values(
    values: RequiredScalarColumnData,
) -> RequiredScalarColumnValues {
    match values {
        RequiredScalarColumnData::Bool(values) => RequiredScalarColumnValues::Bool(values),
        RequiredScalarColumnData::Int32(values) => RequiredScalarColumnValues::Int32(values),
        RequiredScalarColumnData::Float32(values) => RequiredScalarColumnValues::Float32(values),
        RequiredScalarColumnData::Float64(values) => RequiredScalarColumnValues::Float64(values),
    }
}

pub(super) fn required_scalar_column_values_from_optional_scalars(
    values: &[Option<ScalarValue>],
    column: &str,
    schema: Option<&TableSchema>,
) -> Result<RequiredScalarColumnValues, TableError> {
    let Some(first) = values.iter().find_map(|value| value.as_ref()) else {
        if values.is_empty()
            && let Some(schema_column) = schema.and_then(|schema| schema.column(column))
            && matches!(schema_column.column_type(), ColumnType::Scalar)
        {
            return match schema_column.data_type() {
                Some(PrimitiveType::Bool) => Ok(RequiredScalarColumnValues::Bool(Vec::new())),
                Some(PrimitiveType::Int32) => Ok(RequiredScalarColumnValues::Int32(Vec::new())),
                Some(PrimitiveType::Float32) => Ok(RequiredScalarColumnValues::Float32(Vec::new())),
                Some(PrimitiveType::Float64) => Ok(RequiredScalarColumnValues::Float64(Vec::new())),
                other => Err(TableError::Storage(format!(
                    "required scalar column {column} has unsupported type {other:?}"
                ))),
            };
        }
        return Err(TableError::Storage(format!(
            "required scalar column {column} has no values"
        )));
    };
    match first {
        ScalarValue::Bool(_) => values
            .iter()
            .enumerate()
            .map(|(row, value)| match value {
                Some(ScalarValue::Bool(value)) => Ok(*value),
                _ => Err(TableError::Storage(format!(
                    "required scalar column {column} row {row} is not Bool"
                ))),
            })
            .collect::<Result<Vec<_>, _>>()
            .map(RequiredScalarColumnValues::Bool),
        ScalarValue::Int32(_) => values
            .iter()
            .enumerate()
            .map(|(row, value)| match value {
                Some(ScalarValue::Int32(value)) => Ok(*value),
                _ => Err(TableError::Storage(format!(
                    "required scalar column {column} row {row} is not Int32"
                ))),
            })
            .collect::<Result<Vec<_>, _>>()
            .map(RequiredScalarColumnValues::Int32),
        ScalarValue::Float32(_) => values
            .iter()
            .enumerate()
            .map(|(row, value)| match value {
                Some(ScalarValue::Float32(value)) => Ok(*value),
                _ => Err(TableError::Storage(format!(
                    "required scalar column {column} row {row} is not Float32"
                ))),
            })
            .collect::<Result<Vec<_>, _>>()
            .map(RequiredScalarColumnValues::Float32),
        ScalarValue::Float64(_) => values
            .iter()
            .enumerate()
            .map(|(row, value)| match value {
                Some(ScalarValue::Float64(value)) => Ok(*value),
                _ => Err(TableError::Storage(format!(
                    "required scalar column {column} row {row} is not Float64"
                ))),
            })
            .collect::<Result<Vec<_>, _>>()
            .map(RequiredScalarColumnValues::Float64),
        other => Err(TableError::Storage(format!(
            "required scalar column {column} has unsupported type {:?}",
            other.primitive_type()
        ))),
    }
}

pub(super) fn validate_required_scalar_destination_schema(
    schema_column: &ColumnSchema,
    destination: &RequiredScalarColumnDestination<'_>,
) -> Result<(), TableError> {
    let column = schema_column.name();
    if !matches!(schema_column.column_type(), ColumnType::Scalar) {
        return Err(TableError::Storage(format!(
            "required scalar column {column} is not a scalar column"
        )));
    }
    let expected = match destination.values {
        RequiredScalarColumnValuesMut::Bool(_) => PrimitiveType::Bool,
        RequiredScalarColumnValuesMut::Int32(_) => PrimitiveType::Int32,
        RequiredScalarColumnValuesMut::Float32(_) => PrimitiveType::Float32,
        RequiredScalarColumnValuesMut::Float64(_) => PrimitiveType::Float64,
    };
    if schema_column.data_type() != Some(expected) {
        return Err(TableError::Storage(format!(
            "required scalar column {column} has type {:?}, expected {expected:?}",
            schema_column.data_type()
        )));
    }
    Ok(())
}

pub(super) fn fill_required_scalar_destination_from_optional_scalars(
    destination: &mut RequiredScalarColumnDestination<'_>,
    values: &[Option<ScalarValue>],
) -> Result<(), TableError> {
    let column = destination.column().to_string();
    match destination.values_mut() {
        RequiredScalarColumnValuesMut::Bool(out) => {
            out.clear();
            out.reserve(values.len());
            for (row, value) in values.iter().enumerate() {
                match value {
                    Some(ScalarValue::Bool(v)) => out.push(*v),
                    _ => {
                        return Err(TableError::Storage(format!(
                            "required scalar column {column} row {row} is not Bool"
                        )));
                    }
                }
            }
        }
        RequiredScalarColumnValuesMut::Int32(out) => {
            out.clear();
            out.reserve(values.len());
            for (row, value) in values.iter().enumerate() {
                match value {
                    Some(ScalarValue::Int32(v)) => out.push(*v),
                    _ => {
                        return Err(TableError::Storage(format!(
                            "required scalar column {column} row {row} is not Int32"
                        )));
                    }
                }
            }
        }
        RequiredScalarColumnValuesMut::Float32(out) => {
            out.clear();
            out.reserve(values.len());
            for (row, value) in values.iter().enumerate() {
                match value {
                    Some(ScalarValue::Float32(v)) => out.push(*v),
                    _ => {
                        return Err(TableError::Storage(format!(
                            "required scalar column {column} row {row} is not Float32"
                        )));
                    }
                }
            }
        }
        RequiredScalarColumnValuesMut::Float64(out) => {
            out.clear();
            out.reserve(values.len());
            for (row, value) in values.iter().enumerate() {
                match value {
                    Some(ScalarValue::Float64(v)) => out.push(*v),
                    _ => {
                        return Err(TableError::Storage(format!(
                            "required scalar column {column} row {row} is not Float64"
                        )));
                    }
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod required_scalar_into_tests {
    use super::*;
    use crate::{ColumnSchema, TableOptions, TableSchema};
    use casa_core::{PrimitiveType, RecordField, RecordValue};

    #[test]
    fn selected_ssm_scalar_fill_rejects_an_array_of_the_same_primitive_type() {
        use crate::{ColumnOptions, DataManagerKind, RequiredScalarColumnValuesMut::Float64};
        use casa_core::ArrayValue;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("main.tab");
        let schema = TableSchema::new(vec![
            ColumnSchema::scalar("TIME", PrimitiveType::Float64),
            ColumnSchema::array_fixed("UVW", PrimitiveType::Float64, vec![3])
                .with_options(ColumnOptions {
                    direct: true,
                    ..ColumnOptions::default()
                })
                .unwrap(),
        ])
        .unwrap();
        let mut table = Table::with_schema(schema);
        for time in [10.0, 20.0] {
            table
                .add_row(RecordValue::new(vec![
                    RecordField::new("TIME", Value::Scalar(ScalarValue::Float64(time))),
                    RecordField::new(
                        "UVW",
                        Value::Array(ArrayValue::from_f64_vec(vec![1., 2., 3.])),
                    ),
                ]))
                .unwrap();
        }
        table
            .save(TableOptions::new(&path).with_data_manager(DataManagerKind::StandardStMan))
            .unwrap();
        let table = Table::open(TableOptions::new(&path)).unwrap();
        let mut values = Vec::new();
        let fill = |column: &str, rows: &[usize], values: &mut Vec<f64>| {
            table.required_scalar_columns_for_rows_into(
                rows,
                &mut [RequiredScalarColumnDestination::new(
                    column,
                    Float64(values),
                )],
            )
        };
        fill("TIME", &[1, 0, 1], &mut values).unwrap();
        assert_eq!(values, [20., 10., 20.]);
        // A populated buffer used to accept array elements as scalar rows.
        for rows in [&[0, 1][..], &[1, 0, 1], &[]] {
            let error = fill("UVW", rows, &mut values).unwrap_err();
            assert!(matches!(error, TableError::Storage(message) if message.contains("UVW")));
            values.clear();
        }
    }

    #[test]
    fn required_scalar_columns_for_rows_into_handles_loaded_and_edited_tables() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("loaded_scalar.tab");
        let schema = TableSchema::new(vec![
            ColumnSchema::scalar("ANTENNA1", PrimitiveType::Int32),
            ColumnSchema::scalar("TIME", PrimitiveType::Float64),
            ColumnSchema::scalar("FLAG_ROW", PrimitiveType::Bool),
        ])
        .expect("schema");
        let mut table = Table::with_schema(schema);
        for row in 0..4 {
            table
                .add_row(RecordValue::new(vec![
                    RecordField::new("ANTENNA1", Value::Scalar(ScalarValue::Int32(row))),
                    RecordField::new(
                        "TIME",
                        Value::Scalar(ScalarValue::Float64(10.0 + f64::from(row))),
                    ),
                    RecordField::new("FLAG_ROW", Value::Scalar(ScalarValue::Bool(row % 2 == 1))),
                ]))
                .expect("add row");
        }
        // In-memory table (lazy_rows is None)
        let mut ant = Vec::new();
        let mut times = Vec::new();
        let mut flags = Vec::new();
        table
            .required_scalar_columns_for_rows_into(
                &[1, 3],
                &mut [
                    RequiredScalarColumnDestination::new(
                        "ANTENNA1",
                        RequiredScalarColumnValuesMut::Int32(&mut ant),
                    ),
                    RequiredScalarColumnDestination::new(
                        "TIME",
                        RequiredScalarColumnValuesMut::Float64(&mut times),
                    ),
                    RequiredScalarColumnDestination::new(
                        "FLAG_ROW",
                        RequiredScalarColumnValuesMut::Bool(&mut flags),
                    ),
                ],
            )
            .expect("in-memory reusable fill");
        assert_eq!(ant, vec![1, 3]);
        assert_eq!(times, vec![11.0, 13.0]);
        assert_eq!(flags, vec![true, true]);

        // Persisted disk table after rows() populates loaded_rows (as TaQL selection does)
        table.save(TableOptions::new(&path)).expect("save");
        let mut reopened = Table::open(TableOptions::new(&path)).expect("open");
        let _ = reopened.rows().expect("load rows");
        reopened
            .set_cell(2, "ANTENNA1", Value::Scalar(ScalarValue::Int32(42)))
            .expect("edit cell");
        reopened
            .required_scalar_columns_for_rows_into(
                &[0, 2],
                &mut [
                    RequiredScalarColumnDestination::new(
                        "ANTENNA1",
                        RequiredScalarColumnValuesMut::Int32(&mut ant),
                    ),
                    RequiredScalarColumnDestination::new(
                        "TIME",
                        RequiredScalarColumnValuesMut::Float64(&mut times),
                    ),
                    RequiredScalarColumnDestination::new(
                        "FLAG_ROW",
                        RequiredScalarColumnValuesMut::Bool(&mut flags),
                    ),
                ],
            )
            .expect("loaded-rows reusable fill");
        assert_eq!(ant, vec![0, 42]);
        assert_eq!(times, vec![10.0, 12.0]);
        assert_eq!(flags, vec![false, false]);
    }

    #[test]
    fn required_scalar_fill_and_fallback_reject_non_scalar_on_resident_empty_selections() {
        use crate::RequiredScalarColumnValuesMut::{Float64, Int32};
        use casa_core::ArrayValue;

        let schema = TableSchema::new(vec![
            ColumnSchema::scalar("TIME", PrimitiveType::Float64),
            ColumnSchema::array_fixed("UVW", PrimitiveType::Float64, vec![3]),
        ])
        .unwrap();
        let mut table = Table::with_schema(schema.clone());
        table
            .add_row(RecordValue::new(vec![
                RecordField::new("TIME", Value::Scalar(ScalarValue::Float64(10.0))),
                RecordField::new(
                    "UVW",
                    Value::Array(ArrayValue::from_f64_vec(vec![1.0, 2.0, 3.0])),
                ),
            ]))
            .unwrap();

        let mut floats = vec![99.0];
        let err = table
            .required_scalar_columns_for_rows_into(
                &[],
                &mut [RequiredScalarColumnDestination::new(
                    "UVW",
                    Float64(&mut floats),
                )],
            )
            .unwrap_err();
        assert!(matches!(err, TableError::Storage(msg) if msg.contains("UVW")));
        assert_eq!(floats, vec![99.0]);

        let mut ints = vec![7];
        let err = table
            .required_scalar_columns_for_rows_into(
                &[],
                &mut [RequiredScalarColumnDestination::new(
                    "TIME",
                    Int32(&mut ints),
                )],
            )
            .unwrap_err();
        assert!(matches!(err, TableError::Storage(msg) if msg.contains("TIME")));
        assert_eq!(ints, vec![7]);

        assert_eq!(
            required_scalar_column_values_from_optional_scalars(&[], "TIME", Some(&schema))
                .unwrap(),
            RequiredScalarColumnValues::Float64(Vec::new())
        );
    }

    #[test]
    fn add_row_and_appender_preserve_empty_dirty_cells_and_mapped_views() {
        use crate::DataManagerKind;
        use casa_core::{ArrayValue, Complex64};
        use ndarray::{ArrayD, IxDyn};

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("mapped_append");
        let schema = TableSchema::new(vec![
            ColumnSchema::array_fixed("wide", PrimitiveType::Complex64, vec![2]),
            ColumnSchema::array_fixed("view", PrimitiveType::Complex32, vec![2]),
        ])
        .unwrap();
        let mut table = Table::with_schema(schema);
        table.bind_mapped_array_column("view", "wide").unwrap();

        let row0 = RecordValue::new(vec![RecordField::new(
            "wide",
            Value::Array(ArrayValue::Complex64(ArrayD::from_elem(
                IxDyn(&[2]),
                Complex64::new(1.5, -2.5),
            ))),
        )]);
        table.add_row(row0.clone()).unwrap();
        {
            let mut appender = table.prepare_row_appender().unwrap();
            appender.append(row0.clone()).unwrap();
        }
        assert_eq!(table.row_count(), 2);
        table
            .save(TableOptions::new(&path).with_data_manager(DataManagerKind::StandardStMan))
            .unwrap();

        #[cfg(unix)]
        {
            use crate::{LockMode, LockOptions, LockType};
            let mut locked = Table::open_with_lock(
                TableOptions::new(&path),
                LockOptions::new(LockMode::UserLocking),
            )
            .unwrap();
            assert!(locked.lock(LockType::Write, 1).unwrap());
            locked.add_row(row0).unwrap();
            let dirty = locked.inner.dirty_changes().unwrap();
            assert!(
                dirty.cells.is_empty(),
                "fully-defined append must not pollute dirty.cells"
            );
            assert_eq!(dirty.appended_from, Some(2));
            locked.unlock().unwrap();
            let reopened = Table::open(TableOptions::new(&path)).unwrap();
            assert_eq!(reopened.row_count(), 3);
        }
    }

    #[cfg(unix)]
    #[test]
    fn bound_writes_and_row_mut_enforce_user_and_auto_locking() {
        use crate::{DataManagerKind, LockMode, LockOptions, LockType, RowRange};
        use casa_core::ArrayValue;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bound_locks");
        let schema = TableSchema::new(vec![
            ColumnSchema::scalar("id", PrimitiveType::Int32),
            ColumnSchema::array_fixed("vis", PrimitiveType::Float32, vec![2]),
        ])
        .unwrap();
        let mut src = Table::with_schema(schema);
        src.add_row(RecordValue::new(vec![
            RecordField::new("id", Value::Scalar(ScalarValue::Int32(1))),
            RecordField::new(
                "vis",
                Value::Array(ArrayValue::from_f32_vec(vec![1.0, 2.0])),
            ),
        ]))
        .unwrap();
        src.save(TableOptions::new(&path).with_data_manager(DataManagerKind::StandardStMan))
            .unwrap();

        // UserLocking without write lock must reject prepared writes and row_mut.
        let mut user = Table::open_with_lock(
            TableOptions::new(&path),
            LockOptions::new(LockMode::UserLocking),
        )
        .unwrap();
        assert!(matches!(
            user.row_accessor_mut().row_mut(0),
            Err(TableError::LockFailed { .. })
        ));
        {
            let mut prepared = user.row_accessor_mut().prepare(&["id", "vis"]).unwrap();
            prepared.load(0).unwrap();
            assert!(matches!(
                prepared.set_value_at(0, Value::Scalar(ScalarValue::Int32(9))),
                Err(TableError::LockFailed { .. })
            ));
            // Failed set_value_at must leave the loaded buffer untouched.
            assert_eq!(
                prepared.row().unwrap().fields()[0].value,
                Value::Scalar(ScalarValue::Int32(1))
            );
            prepared.row_mut().unwrap().fields_mut()[0].value =
                Value::Scalar(ScalarValue::Int32(9));
            assert!(matches!(
                prepared.flush(),
                Err(TableError::LockFailed { .. })
            ));
        }

        // AutoLocking automatically locks, writes, flushes, and releases.
        let mut auto = Table::open_with_lock(
            TableOptions::new(&path),
            LockOptions::new(LockMode::AutoLocking),
        )
        .unwrap();
        {
            let mut prepared = auto.row_accessor_mut().prepare(&["id", "vis"]).unwrap();
            prepared.seek(0).unwrap();
            prepared
                .set_value_at(0, Value::Scalar(ScalarValue::Int32(42)))
                .unwrap();
            prepared
                .set_value_at(1, Value::Array(ArrayValue::from_f32_vec(vec![5.0, 6.0])))
                .unwrap();
        }
        assert!(!auto.has_lock(LockType::Write));
        let verify = Table::open(TableOptions::new(&path)).unwrap();
        assert_eq!(verify.get_scalar_cell(0, "id"), Ok(&ScalarValue::Int32(42)));
        assert_eq!(
            verify.get_array_cell(0, "vis"),
            Ok(&ArrayValue::from_f32_vec(vec![5.0, 6.0]))
        );

        // Construction descriptor row_mut reports 0 rows without clobbering row_count.
        let mut construction =
            Table::open_metadata_for_construction(TableOptions::new(&path), 4).unwrap();
        assert_eq!(
            construction.row_accessor_mut().row_mut(0),
            Err(TableError::RowOutOfBounds {
                row_index: 0,
                row_count: 0,
            })
        );
        assert_eq!(construction.row_count(), 4);

        // Empty put_column_range still enforces writability on mapped views.
        let mut mapped = Table::with_schema(
            TableSchema::new(vec![
                ColumnSchema::array_fixed("wide", PrimitiveType::Complex64, vec![1]),
                ColumnSchema::array_fixed("view", PrimitiveType::Complex32, vec![1]),
            ])
            .unwrap(),
        );
        mapped.bind_mapped_array_column("view", "wide").unwrap();
        assert!(matches!(
            mapped.put_column_range("view", RowRange::new(0, 0), std::iter::empty()),
            Err(TableError::Storage(_))
        ));
    }

    #[test]
    fn prepared_row_mut_validation_load_failure_flush_atomicity_and_duplicates() {
        use casa_core::ArrayValue;

        let schema = TableSchema::new(vec![
            ColumnSchema::scalar("id", PrimitiveType::Int32),
            ColumnSchema::array_variable("vis", PrimitiveType::Float32, Some(1)),
        ])
        .unwrap();
        let mut table = Table::with_schema(schema);
        table
            .add_row(RecordValue::new(vec![
                RecordField::new("id", Value::Scalar(ScalarValue::Int32(1))),
                RecordField::new(
                    "vis",
                    Value::Array(ArrayValue::from_f32_vec(vec![1.0, 2.0])),
                ),
            ]))
            .unwrap();
        // Row 1 has undefined vis.
        table
            .add_row(RecordValue::new(vec![RecordField::new(
                "id",
                Value::Scalar(ScalarValue::Int32(2)),
            )]))
            .unwrap();

        // Duplicate columns rejected on mutable prepare.
        assert!(matches!(
            table.row_accessor_mut().prepare(&["id", "id"]),
            Err(TableError::Storage(_))
        ));

        {
            let mut prepared = table.row_accessor_mut().prepare(&["id", "vis"]).unwrap();
            prepared.load(0).unwrap();

            // F4a: dirty buffer must still validate set_value_at.
            let _ = prepared.row_mut().unwrap();
            assert!(matches!(
                prepared.set_value_at(0, Value::Scalar(ScalarValue::Float64(9.0))),
                Err(TableError::PrimitiveTypeMismatch { .. })
            ));
            assert_eq!(
                prepared.row().unwrap().fields()[0].value,
                Value::Scalar(ScalarValue::Int32(1))
            );

            // F4c: flush validates all slots before writing any slot.
            {
                let row = prepared.row_mut().unwrap();
                row.fields_mut()[0].value = Value::Scalar(ScalarValue::Int32(77));
                row.fields_mut()[1].value = Value::Scalar(ScalarValue::Bool(true));
            }
            assert!(matches!(
                prepared.flush(),
                Err(TableError::ColumnTypeMismatch { .. })
            ));
            // Revert slot 1 and verify renaming a field is also rejected atomically.
            {
                let row = prepared.row_mut().unwrap();
                row.fields_mut()[1].value = Value::Array(ArrayValue::from_f32_vec(vec![3.0]));
                row.fields_mut()[1].name = "other".to_string();
            }
            assert!(matches!(
                prepared.flush(),
                Err(TableError::RowContainsUnknownColumn { .. })
            ));
        }
        // Slot 0 must NOT have been partially written to row 0.
        assert_eq!(table.get_scalar_cell(0, "id"), Ok(&ScalarValue::Int32(1)));

        // F4b: failed load(1) must not leave a hybrid Frankenstein row buffer.
        {
            let mut prepared = table.row_accessor_mut().prepare(&["id", "vis"]).unwrap();
            prepared.load(0).unwrap();
            assert!(matches!(
                prepared.load(1),
                Err(TableError::ColumnNotFound { row_index: 1, .. })
            ));
            assert!(prepared.row().is_none());
            assert!(prepared.row_mut().is_none());
        }
        assert_eq!(table.get_scalar_cell(0, "id"), Ok(&ScalarValue::Int32(1)));
    }

    #[test]
    fn prepared_row_reader_reports_type_mismatch_for_undefined_lazy_cells() {
        use crate::DataManagerKind;
        use casa_core::{ArrayValue, ValueKind};

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("lazy_prepared_mismatch");
        let schema = TableSchema::new(vec![
            ColumnSchema::scalar("id", PrimitiveType::Int32),
            ColumnSchema::array_variable("vis", PrimitiveType::Float32, Some(1)),
        ])
        .unwrap();
        let mut src = Table::with_schema(schema);
        src.add_row(RecordValue::new(vec![
            RecordField::new("id", Value::Scalar(ScalarValue::Int32(1))),
            RecordField::new("vis", Value::Array(ArrayValue::from_f32_vec(vec![1.0]))),
        ]))
        .unwrap();
        src.add_row(RecordValue::new(vec![RecordField::new(
            "id",
            Value::Scalar(ScalarValue::Int32(2)),
        )]))
        .unwrap();
        src.save(TableOptions::new(&path).with_data_manager(DataManagerKind::StandardStMan))
            .unwrap();

        let lazy = Table::open(TableOptions::new(&path)).unwrap();
        let mut prepared = lazy.row_accessor().prepare(&["id", "vis"]).unwrap();
        prepared.load(1).unwrap();
        assert!(matches!(
            prepared.scalar_at(1),
            Err(TableError::ColumnTypeMismatch {
                row_index: 1,
                expected: "scalar",
                found: ValueKind::Array,
                ..
            })
        ));
    }
}
