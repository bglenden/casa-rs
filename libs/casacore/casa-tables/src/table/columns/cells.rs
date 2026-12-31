// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

impl<'a> TableColumn<'a> {
    /// Returns the column name bound to this accessor.
    pub fn name(&self) -> &str {
        &self.column
    }

    /// Returns the number of rows in the underlying table.
    pub fn row_count(&self) -> usize {
        self.table.row_count()
    }

    /// Returns a cell accessor for `row_index`.
    pub fn cell(&self, row_index: usize) -> Result<TableCell<'a>, TableError> {
        self.table.cell_accessor(row_index, &self.column)
    }

    /// Returns the cell value at `row_index`, or `None` if absent.
    pub fn get(&self, row_index: usize) -> Result<Option<&'a Value>, TableError> {
        self.table.cell(row_index, &self.column)
    }

    /// Returns an iterator over all rows in the column.
    pub fn iter(&self) -> Result<ColumnCellIter<'a>, TableError> {
        self.table.get_column(&self.column)
    }

    /// Returns an iterator over a row range in the column.
    pub fn iter_range(&self, row_range: RowRange) -> Result<ColumnCellIter<'a>, TableError> {
        self.table.get_column_range(&self.column, row_range)
    }

    /// Returns record cells over all rows in the column.
    pub fn record_iter(&self) -> Result<RecordColumnIter<'a>, TableError> {
        self.table.get_record_column(&self.column)
    }

    /// Returns record cells over `row_range`.
    pub fn record_iter_range(
        &self,
        row_range: RowRange,
    ) -> Result<RecordColumnIter<'a>, TableError> {
        self.table.get_record_column_range(&self.column, row_range)
    }

    /// Returns a chunked iterator over the column.
    pub fn chunks(
        &self,
        row_range: RowRange,
        chunk_size: usize,
    ) -> Result<ColumnChunkIter<'a>, TableError> {
        self.table
            .iter_column_chunks(&self.column, row_range, chunk_size)
    }

    /// Returns all cells for the column as an allocated vector.
    pub fn cells(&self) -> Result<Vec<Option<&'a Value>>, TableError> {
        self.table.column_cells(&self.column)
    }

    /// Returns the scalar cell at `row_index`.
    pub fn scalar_cell(&self, row_index: usize) -> Result<&'a ScalarValue, TableError> {
        self.table.get_scalar_cell(row_index, &self.column)
    }

    /// Returns the array cell at `row_index`.
    pub fn array_cell(&self, row_index: usize) -> Result<&'a ArrayValue, TableError> {
        self.table.get_array_cell(row_index, &self.column)
    }

    /// Returns the record cell at `row_index`.
    pub fn record_cell(&self, row_index: usize) -> Result<RecordValue, TableError> {
        self.table.record_cell(row_index, &self.column)
    }

    /// Returns owned scalar values for the column.
    pub fn scalar_cells_owned(&self) -> Result<Vec<Option<ScalarValue>>, TableError> {
        self.table.get_scalar_cells_owned(&self.column)
    }

    /// Returns owned scalar values for selected rows in this column.
    ///
    /// The output preserves the order of `row_indices`. Missing cells are
    /// returned as `None`.
    pub fn scalar_cells_owned_for_rows(
        &self,
        row_indices: &[usize],
    ) -> Result<Vec<Option<ScalarValue>>, TableError> {
        self.table
            .get_scalar_cells_owned_for_rows(&self.column, row_indices)
    }

    /// Returns owned array values for the selected rows.
    pub fn array_cells_owned(
        &self,
        row_indices: &[usize],
    ) -> Result<Vec<Option<ArrayValue>>, TableError> {
        self.table.get_array_cells_owned(&self.column, row_indices)
    }

    /// Returns owned array values for selected rows without populating the
    /// table-level row cache.
    ///
    /// This is intended for bounded streaming scans where retaining each row
    /// defeats the caller's memory budget. The output preserves the order of
    /// `row_indices`. Missing cells are returned as `None`.
    pub fn array_cells_owned_uncached(
        &self,
        row_indices: &[usize],
    ) -> Result<Vec<Option<ArrayValue>>, TableError> {
        self.table
            .get_array_cells_owned_uncached(&self.column, row_indices)
    }

    /// Read a uniform two-dimensional column selection as one array with
    /// shape `[axis0, axis1, selected_rows]` in Fortran order.
    ///
    /// Row order and duplicates are preserved. Returns `None` when the
    /// storage manager cannot fill a packed buffer, the table has pending
    /// cell changes, or selected cells are empty, undefined, or differ in
    /// shape. The read bypasses the row cache.
    ///
    /// # Errors
    /// A selected row is out of bounds or the storage read fails.
    pub fn packed_2d_cells_uncached(
        &self,
        row_indices: &[usize],
    ) -> Result<Option<ArrayValue>, TableError> {
        self.read_packed_2d_cells(row_indices, false)
    }

    /// Read a uniform two-dimensional `Bool` column selection directly in
    /// casacore's LSB-first packed bit layout (`[axis0, channel]` per row,
    /// byte-aligned rows) without unpacking to `Vec<bool>` or populating the
    /// row cache.
    ///
    /// Returns `Ok(None)` when the storage manager is not `TiledShapeStMan`,
    /// the column is not `Bool`, the table has pending edits, cells differ in
    /// shape, or row/channel tile bit widths are not byte-aligned.
    ///
    /// # Errors
    /// A selected row is out of bounds or the storage read fails.
    pub fn read_packed_bool_bits_uncached(
        &self,
        row_indices: &[usize],
    ) -> Result<Option<PackedBoolBits2D>, TableError> {
        self.table.require_rows(row_indices)?;
        self.table
            .inner
            .read_packed_bool_bits_uncached(&self.column, row_indices)
    }

    /// Read a uniform two-dimensional `Bool` column selection directly in
    /// casacore's LSB-first packed bit layout, reusing `session`'s open file
    /// handles and scratch buffer across repeated calls.
    ///
    /// Supports both separate `.tsm` files and casacore `MultiFile` containers.
    /// Returns `Ok(None)` when the storage layout cannot be read packed.
    ///
    /// # Errors
    /// A selected row is out of bounds or the storage read fails.
    pub fn read_packed_bool_bits_uncached_with_session(
        &self,
        row_indices: &[usize],
        session: &mut crate::TileReadSession,
    ) -> Result<Option<PackedBoolBits2D>, TableError> {
        self.table.require_rows(row_indices)?;
        self.table
            .inner
            .read_packed_bool_bits_uncached_with_session(&self.column, row_indices, session)
    }

    /// Read a byte-aligned channel slice (`channel_start..channel_start + channel_count`)
    /// of a uniform two-dimensional `Bool` column directly in casacore's LSB-first
    /// packed bit layout, reusing `session`'s open file handles and scratch buffer.
    ///
    /// Returns `Ok(None)` when `(axis0 * channel_start) % 8 != 0`,
    /// `(axis0 * channel_count) % 8 != 0`, `channel_count == 0`, the slice exceeds
    /// the stored channel count, or the storage layout cannot be read packed.
    ///
    /// # Errors
    /// A selected row is out of bounds or the storage read fails.
    pub fn read_packed_bool_bits_channel_range_uncached_with_session(
        &self,
        row_indices: &[usize],
        channel_start: usize,
        channel_count: usize,
        session: &mut crate::TileReadSession,
    ) -> Result<Option<PackedBoolBits2D>, TableError> {
        self.table.require_rows(row_indices)?;
        self.table
            .inner
            .read_packed_bool_bits_channel_range_uncached_with_session(
                &self.column,
                row_indices,
                channel_start,
                channel_count,
                session,
            )
    }

    /// Fill a caller-owned byte buffer with a byte-aligned channel slice of a
    /// uniform two-dimensional `Bool` column directly in casacore's LSB-first
    /// packed bit layout, reusing `session`'s open file handles and scratch buffer.
    ///
    /// Returns `Ok(None)` when `destination.len()` does not match the packed byte
    /// size or when the storage layout cannot be read packed.
    ///
    /// # Errors
    /// A selected row is out of bounds or the storage read fails.
    pub fn fill_packed_bool_bits_channel_range_uncached_with_session(
        &self,
        row_indices: &[usize],
        channel_start: usize,
        channel_count: usize,
        destination: &mut [u8],
        session: &mut crate::TileReadSession,
    ) -> Result<Option<SelectedArray2DShape>, TableError> {
        self.table.require_rows(row_indices)?;
        self.table
            .inner
            .fill_packed_bool_bits_channel_range_uncached_with_session(
                &self.column,
                row_indices,
                channel_start,
                channel_count,
                destination,
                session,
            )
    }

    /// Read as in [`Self::packed_2d_cells_uncached`], but decode Complex32
    /// storage directly into a Complex64 result. Other supported element
    /// types retain their normal representation.
    ///
    /// # Errors
    /// A selected row is out of bounds or the storage read fails.
    pub fn packed_2d_cells_uncached_with_complex_promotion(
        &self,
        row_indices: &[usize],
    ) -> Result<Option<ArrayValue>, TableError> {
        self.read_packed_2d_cells(row_indices, true)
    }

    fn read_packed_2d_cells(
        &self,
        row_indices: &[usize],
        widen_complex: bool,
    ) -> Result<Option<ArrayValue>, TableError> {
        self.table.require_rows(row_indices)?;
        self.table
            .inner
            .packed_2d_cells_uncached(&self.column, row_indices, widen_complex)
    }

    /// Read whole 2-D cells of exactly `shape`, packed `[channel][row][axis0]`,
    /// without populating the table cache. This never truncates extra channels.
    ///
    /// StandardStMan indirect arrays grow a flat block after validating each
    /// stored shape; channel transposition or reordered rows require a second
    /// block. Other managers hold the selected whole cells while packing.
    /// Returns `None` for an unsupported layout, an
    /// undefined/differently-shaped cell, an empty selection/shape, or a table
    /// already materialized or holding pending writes. I/O errors propagate.
    pub fn array_cells_fixed_2d_typed_uncached(
        &self,
        row_indices: &[usize],
        shape: [usize; 2],
    ) -> Result<Option<SelectedArray2DCells>, TableError> {
        self.table.require_column(&self.column)?;
        self.table.require_rows(row_indices)?;
        self.table
            .inner
            .fixed_2d_cells_uncached(&self.column, row_indices, shape)
    }

    /// Returns typed 2-D array channel slices for selected rows without
    /// populating the table-level row cache.
    ///
    /// The returned values are packed as `[channel][row][axis0]`. Returns
    /// `None` when the column exists but all requested cells are undefined.
    pub fn array_cells_2d_channel_range_typed_uncached(
        &self,
        row_indices: &[usize],
        channel_start: usize,
        channel_count: usize,
    ) -> Result<Option<SelectedArray2DCells>, TableError> {
        self.table.get_array_cells_2d_channel_range_typed_uncached(
            &self.column,
            row_indices,
            channel_start,
            channel_count,
        )
    }

    /// Fill a caller-owned typed 2-D selected-channel vector without
    /// populating the table-level row cache.
    pub fn fill_array_cells_2d_channel_range_typed_uncached(
        &self,
        row_indices: &[usize],
        channel_start: usize,
        channel_count: usize,
        destination: SelectedArray2DCellsMut<'_>,
    ) -> Result<Option<SelectedArray2DShape>, TableError> {
        self.table.fill_array_cells_2d_channel_range_typed_uncached(
            &self.column,
            row_indices,
            channel_start,
            channel_count,
            destination,
        )
    }

    /// Fill a caller-owned typed 2-D selected-channel vector without
    /// populating the table-level row cache, reusing `session`'s open tile
    /// handles and read-ahead buffer across repeated calls.
    pub fn fill_array_cells_2d_channel_range_typed_uncached_with_session(
        &self,
        row_indices: &[usize],
        channel_start: usize,
        channel_count: usize,
        destination: SelectedArray2DCellsMut<'_>,
        session: &mut crate::TileReadSession,
    ) -> Result<Option<SelectedArray2DShape>, TableError> {
        self.table
            .fill_array_cells_2d_channel_range_typed_uncached_with_session(
                &self.column,
                row_indices,
                channel_start,
                channel_count,
                destination,
                session,
            )
    }

    /// Returns typed 1-D array cells for selected rows without populating the
    /// table-level row cache.
    ///
    /// The returned values are packed as `[row][axis0]`.
    pub fn array_cells_1d_typed_uncached(
        &self,
        row_indices: &[usize],
    ) -> Result<SelectedArray1DCells, TableError> {
        self.table
            .get_array_cells_1d_typed_uncached(&self.column, row_indices)
    }

    /// Fill a caller-owned pre-sized row-major `[row][channel][corr]` slice
    /// without populating the table-level row cache, reusing `session`.
    pub fn fill_array_cells_2d_channel_range_slice_uncached_with_session(
        &self,
        row_indices: &[usize],
        channel_start: usize,
        channel_count: usize,
        destination: crate::RowChannelSliceMut<'_>,
        session: &mut crate::TileReadSession,
    ) -> Result<Option<SelectedArray2DShape>, TableError> {
        self.table
            .fill_array_cells_2d_channel_range_slice_uncached_with_session(
                &self.column,
                row_indices,
                channel_start,
                channel_count,
                destination,
                session,
            )
    }

    /// Fill a caller-owned typed 1-D selected-row vector without populating
    /// the table-level row cache.
    pub fn fill_array_cells_1d_typed_uncached(
        &self,
        row_indices: &[usize],
        destination: SelectedArray1DCellsMut<'_>,
    ) -> Result<SelectedArray1DShape, TableError> {
        self.table
            .fill_array_cells_1d_typed_uncached(&self.column, row_indices, destination)
    }

    /// Fill a caller-owned typed 1-D selected-row vector without populating
    /// the table-level row cache, reusing `session`'s open tile handles and
    /// recent-tile cache across repeated calls.
    pub fn fill_array_cells_1d_typed_uncached_with_session(
        &self,
        row_indices: &[usize],
        destination: SelectedArray1DCellsMut<'_>,
        session: &mut crate::TileReadSession,
    ) -> Result<SelectedArray1DShape, TableError> {
        self.table.fill_array_cells_1d_typed_uncached_with_session(
            &self.column,
            row_indices,
            destination,
            session,
        )
    }
}

impl<'a> TableColumnMut<'a> {
    /// Returns the column name bound to this accessor.
    pub fn name(&self) -> &str {
        &self.column
    }

    /// Returns the number of rows in the underlying table.
    pub fn row_count(&self) -> usize {
        self.table.row_count()
    }

    /// Returns a read-only cell accessor for `row_index`.
    pub fn cell(&self, row_index: usize) -> Result<TableCell<'_>, TableError> {
        self.table.cell_accessor(row_index, &self.column)
    }

    /// Returns a mutable cell accessor for `row_index`.
    pub fn cell_mut(&mut self, row_index: usize) -> Result<TableCellMut<'_>, TableError> {
        self.table.cell_accessor_mut(row_index, &self.column)
    }

    /// Returns an iterator over all rows in the column.
    pub fn iter(&self) -> Result<ColumnCellIter<'_>, TableError> {
        self.table.get_column(&self.column)
    }

    /// Returns an iterator over a row range in the column.
    pub fn iter_range(&self, row_range: RowRange) -> Result<ColumnCellIter<'_>, TableError> {
        self.table.get_column_range(&self.column, row_range)
    }

    /// Returns a chunked iterator over the column.
    pub fn chunks(
        &self,
        row_range: RowRange,
        chunk_size: usize,
    ) -> Result<ColumnChunkIter<'_>, TableError> {
        self.table
            .iter_column_chunks(&self.column, row_range, chunk_size)
    }

    /// Returns the scalar cell at `row_index`.
    pub fn scalar_cell(&self, row_index: usize) -> Result<&ScalarValue, TableError> {
        self.table.get_scalar_cell(row_index, &self.column)
    }

    /// Returns the array cell at `row_index`.
    pub fn array_cell(&self, row_index: usize) -> Result<&ArrayValue, TableError> {
        self.table.get_array_cell(row_index, &self.column)
    }

    /// Returns owned scalar values for the column.
    pub fn scalar_cells_owned(&self) -> Result<Vec<Option<ScalarValue>>, TableError> {
        self.table.get_scalar_cells_owned(&self.column)
    }

    /// Returns owned array values for the selected rows.
    pub fn array_cells_owned(
        &self,
        row_indices: &[usize],
    ) -> Result<Vec<Option<ArrayValue>>, TableError> {
        self.table.get_array_cells_owned(&self.column, row_indices)
    }

    /// Writes `value` to `row_index`.
    pub fn set(&mut self, row_index: usize, value: Value) -> Result<(), TableError> {
        self.table.set_cell(row_index, &self.column, value)
    }

    /// Writes a record value to `row_index`.
    pub fn set_record(&mut self, row_index: usize, value: RecordValue) -> Result<(), TableError> {
        self.table.set_record_cell(row_index, &self.column, value)
    }

    /// Writes a full column's values.
    pub fn put<I>(&mut self, values: I) -> Result<usize, TableError>
    where
        I: IntoIterator<Item = Value>,
    {
        self.table.put_column(&self.column, values)
    }

    /// Writes values for `row_range`.
    pub fn put_range<I>(&mut self, row_range: RowRange, values: I) -> Result<usize, TableError>
    where
        I: IntoIterator<Item = Value>,
    {
        self.table.put_column_range(&self.column, row_range, values)
    }
}

impl<'a> TableCell<'a> {
    /// Returns the row index bound to this accessor.
    pub fn row_index(&self) -> usize {
        self.row_index
    }

    /// Returns the column name bound to this accessor.
    pub fn column(&self) -> &str {
        &self.column
    }

    /// Returns the cell value, or `None` if absent.
    pub fn value(&self) -> Result<Option<&'a Value>, TableError> {
        self.table.cell(self.row_index, &self.column)
    }

    /// Returns the cell as a scalar value.
    pub fn scalar(&self) -> Result<&'a ScalarValue, TableError> {
        self.table.get_scalar_cell(self.row_index, &self.column)
    }

    /// Returns the cell as an array value.
    pub fn array(&self) -> Result<&'a ArrayValue, TableError> {
        self.table.get_array_cell(self.row_index, &self.column)
    }

    /// Returns the cell as a record value.
    pub fn record(&self) -> Result<RecordValue, TableError> {
        self.table.record_cell(self.row_index, &self.column)
    }

    /// Returns whether the cell is defined.
    pub fn is_defined(&self) -> Result<bool, TableError> {
        self.table.is_cell_defined(self.row_index, &self.column)
    }

    /// Returns the array shape of the cell, if it is an array.
    pub fn array_shape(&self) -> Result<Option<Vec<usize>>, TableError> {
        self.table.array_shape(self.row_index, &self.column)
    }
}

impl<'a> TableCellMut<'a> {
    /// Returns the row index bound to this accessor.
    pub fn row_index(&self) -> usize {
        self.row_index
    }

    /// Returns the column name bound to this accessor.
    pub fn column(&self) -> &str {
        &self.column
    }

    /// Returns the cell value, or `None` if absent.
    pub fn value(&self) -> Result<Option<&Value>, TableError> {
        self.table.cell(self.row_index, &self.column)
    }

    /// Returns the cell as a scalar value.
    pub fn scalar(&self) -> Result<&ScalarValue, TableError> {
        self.table.get_scalar_cell(self.row_index, &self.column)
    }

    /// Returns the cell as an array value.
    pub fn array(&self) -> Result<&ArrayValue, TableError> {
        self.table.get_array_cell(self.row_index, &self.column)
    }

    /// Returns the cell as a record value.
    pub fn record(&self) -> Result<RecordValue, TableError> {
        self.table.record_cell(self.row_index, &self.column)
    }

    /// Returns whether the cell is defined.
    pub fn is_defined(&self) -> Result<bool, TableError> {
        self.table.is_cell_defined(self.row_index, &self.column)
    }

    /// Returns the array shape of the cell, if it is an array.
    pub fn array_shape(&self) -> Result<Option<Vec<usize>>, TableError> {
        self.table.array_shape(self.row_index, &self.column)
    }

    /// Writes a new value to the cell.
    pub fn set(&mut self, value: Value) -> Result<(), TableError> {
        self.table.set_cell(self.row_index, &self.column, value)
    }

    /// Writes a record value to the cell.
    pub fn set_record(&mut self, value: RecordValue) -> Result<(), TableError> {
        self.table
            .set_record_cell(self.row_index, &self.column, value)
    }
}

// ── Schema validation helpers ─────────────────────────────────────────

pub(crate) fn validate_row_against_schema(
    row_index: usize,
    row: &RecordValue,
    schema: &TableSchema,
) -> Result<(), TableError> {
    let mut matched = 0usize;
    for column in schema.columns() {
        let value = row.get(column.name());
        if value.is_some() {
            matched += 1;
        }
        validate_cell_against_schema_column(row_index, column, value)?;
    }
    if matched != row.fields().len() {
        for field in row.fields() {
            if !schema.contains_column(&field.name) {
                return Err(TableError::RowContainsUnknownColumn {
                    row_index,
                    column: field.name.clone(),
                });
            }
        }
        let mut seen = HashSet::with_capacity(row.fields().len());
        for field in row.fields() {
            if !seen.insert(field.name.as_str()) {
                return Err(TableError::Schema(format!(
                    "row {row_index} contains duplicate column \"{}\"",
                    field.name
                )));
            }
        }
    }
    Ok(())
}

pub(crate) fn initialize_missing_cells(
    rows: &mut [RecordValue],
    schema: &TableSchema,
) -> Vec<HashSet<String>> {
    rows.iter_mut()
        .map(|row| initialize_missing_fields(row, schema))
        .collect()
}

/// Fill omitted scalars whose descriptor specifies a custom default. This
/// keeps a valid zero distinct from an omission when a writer fills absent
/// fields with zero. Record columns always read as defined, even when absent.
pub(crate) fn initialize_missing_fields(
    row: &mut RecordValue,
    schema: &TableSchema,
) -> HashSet<String> {
    let mut undefined = HashSet::new();
    for column in schema.columns() {
        if column.options().undefined
            && !matches!(column.column_type(), ColumnType::Record)
            && row.get(column.name()).is_none()
        {
            if let Some(default) = column.scalar_default.explicit() {
                row.upsert(column.name().to_owned(), Value::Scalar(default.clone()));
            } else {
                undefined.insert(column.name().to_owned());
            }
        }
    }
    undefined
}

pub(crate) fn validate_cell_against_schema_column(
    row_index: usize,
    column: &ColumnSchema,
    value: Option<&Value>,
) -> Result<(), TableError> {
    match (column.column_type(), value) {
        (ColumnType::Scalar, Some(Value::Scalar(value))) => {
            validate_primitive_type(row_index, column, value.primitive_type())
        }
        (ColumnType::Scalar, Some(value)) => Err(TableError::ColumnTypeMismatch {
            row_index,
            column: column.name().to_string(),
            expected: "scalar",
            found: value.kind(),
        }),
        (ColumnType::Scalar, None) => {
            if column.options().undefined {
                Ok(())
            } else {
                Err(TableError::SchemaColumnMissing {
                    row_index,
                    column: column.name().to_string(),
                })
            }
        }
        (ColumnType::Record, Some(Value::Record(_))) => Ok(()),
        (ColumnType::Record, Some(value)) => Err(TableError::ColumnTypeMismatch {
            row_index,
            column: column.name().to_string(),
            expected: "record",
            found: value.kind(),
        }),
        (ColumnType::Record, None) => Ok(()),
        (ColumnType::Array(contract), Some(Value::Array(array))) => {
            validate_primitive_type(row_index, column, array.primitive_type())?;
            validate_array_contract(row_index, column.name(), contract, array)
        }
        (ColumnType::Array(_), Some(value)) => Err(TableError::ColumnTypeMismatch {
            row_index,
            column: column.name().to_string(),
            expected: "array",
            found: value.kind(),
        }),
        (ColumnType::Array(ArrayShapeContract::Fixed { .. }), None) => {
            Err(TableError::SchemaColumnMissing {
                row_index,
                column: column.name().to_string(),
            })
        }
        (ColumnType::Array(ArrayShapeContract::Variable { .. }), None) => Ok(()),
    }
}

pub(super) fn validate_primitive_type(
    row_index: usize,
    column: &ColumnSchema,
    found: PrimitiveType,
) -> Result<(), TableError> {
    let Some(expected) = column.data_type() else {
        return Ok(());
    };
    if found == expected {
        Ok(())
    } else {
        Err(TableError::PrimitiveTypeMismatch {
            row_index,
            column: column.name().to_string(),
            expected,
            found,
        })
    }
}

pub(super) fn validate_array_contract(
    row_index: usize,
    column_name: &str,
    contract: &ArrayShapeContract,
    array: &ArrayValue,
) -> Result<(), TableError> {
    match contract {
        ArrayShapeContract::Fixed { shape } => {
            if array.shape() == shape.as_slice() {
                Ok(())
            } else {
                Err(TableError::ArrayShapeMismatch {
                    row_index,
                    column: column_name.to_string(),
                    expected: shape.clone(),
                    found: array.shape().to_vec(),
                })
            }
        }
        ArrayShapeContract::Variable {
            ndim: Some(expected),
        } => {
            let found = array.ndim();
            if found == *expected {
                Ok(())
            } else {
                Err(TableError::ArrayNdimMismatch {
                    row_index,
                    column: column_name.to_string(),
                    expected: *expected,
                    found,
                })
            }
        }
        ArrayShapeContract::Variable { ndim: None } => Ok(()),
    }
}

fn column_type_value_kind(column_type: &ColumnType) -> ValueKind {
    match column_type {
        ColumnType::Scalar => ValueKind::Scalar,
        ColumnType::Array(_) => ValueKind::Array,
        ColumnType::Record => ValueKind::Record,
    }
}

pub(super) fn require_column_is_array(
    row_index: usize,
    column: &str,
    definition: Option<&ColumnSchema>,
) -> Result<(), TableError> {
    if let Some(def) = definition
        && !matches!(def.column_type(), ColumnType::Array(_))
    {
        return Err(TableError::ColumnTypeMismatch {
            row_index,
            column: column.to_string(),
            expected: "array",
            found: column_type_value_kind(def.column_type()),
        });
    }
    Ok(())
}

pub(super) fn require_column_is_scalar(
    row_index: usize,
    column: &str,
    definition: Option<&ColumnSchema>,
) -> Result<(), TableError> {
    if let Some(def) = definition
        && !matches!(def.column_type(), ColumnType::Scalar)
    {
        return Err(TableError::ColumnTypeMismatch {
            row_index,
            column: column.to_string(),
            expected: "scalar",
            found: column_type_value_kind(def.column_type()),
        });
    }
    Ok(())
}

pub(super) fn resident_array_cells_owned(
    table: &Table,
    column: &str,
    row_indices: &[usize],
) -> Result<Vec<Option<ArrayValue>>, TableError> {
    let rows = table.rows()?;
    let undefined = table.inner.undefined_cells()?;
    let mut values = Vec::with_capacity(row_indices.len());
    for &row_index in row_indices {
        let row = rows.get(row_index).ok_or(TableError::RowOutOfBounds {
            row_index,
            row_count: rows.len(),
        })?;
        if undefined
            .get(row_index)
            .is_some_and(|set| set.contains(column))
        {
            values.push(None);
            continue;
        }
        let cell = match row.get(column) {
            Some(Value::Array(array)) => Some(array.clone()),
            Some(value) => {
                return Err(TableError::ColumnTypeMismatch {
                    row_index,
                    column: column.to_string(),
                    expected: "array",
                    found: value.kind(),
                });
            }
            None => None,
        };
        values.push(cell);
    }
    Ok(values)
}

pub(super) fn resident_scalar_cells_owned(
    table: &Table,
    column: &str,
) -> Result<Vec<Option<ScalarValue>>, TableError> {
    let rows = table.rows()?;
    let mut values = Vec::with_capacity(rows.len());
    for (row_index, row) in rows.iter().enumerate() {
        let cell = match row.get(column) {
            Some(Value::Scalar(scalar)) => Some(scalar.clone()),
            Some(value) => {
                return Err(TableError::ColumnTypeMismatch {
                    row_index,
                    column: column.to_string(),
                    expected: "scalar",
                    found: value.kind(),
                });
            }
            None => None,
        };
        values.push(cell);
    }
    Ok(values)
}

pub(super) fn resident_scalar_cells_owned_for_rows(
    table: &Table,
    column: &str,
    row_indices: &[usize],
) -> Result<Vec<Option<ScalarValue>>, TableError> {
    let rows = table.rows()?;
    let mut values = Vec::with_capacity(row_indices.len());
    for &row_index in row_indices {
        let row = rows.get(row_index).ok_or(TableError::RowOutOfBounds {
            row_index,
            row_count: rows.len(),
        })?;
        let cell = match row.get(column) {
            Some(Value::Scalar(scalar)) => Some(scalar.clone()),
            Some(value) => {
                return Err(TableError::ColumnTypeMismatch {
                    row_index,
                    column: column.to_string(),
                    expected: "scalar",
                    found: value.kind(),
                });
            }
            None => None,
        };
        values.push(cell);
    }
    Ok(values)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ColumnSchema, DataManagerKind, RowRange, TableOptions, TableSchema};
    use casa_core::{
        ArrayValue, PrimitiveType, RecordField, RecordValue, ScalarValue, Value, ValueKind,
    };

    #[test]
    fn schema_free_set_cell_missing_column_leaves_dirty_and_generation_clean() {
        let mut table = Table::from_rows(vec![RecordValue::new(vec![RecordField::new(
            "id",
            Value::Scalar(ScalarValue::Int32(1)),
        )])]);
        table.inner.track_dirty_changes();
        let gen_before = table.inner.generation();

        assert_eq!(
            table.set_cell(0, "missing", Value::Scalar(ScalarValue::Int32(9))),
            Err(TableError::ColumnNotFound {
                row_index: 0,
                column: "missing".to_string(),
            })
        );
        assert_eq!(table.inner.generation(), gen_before);
        assert_eq!(table.inner.has_dirty_changes(), Some(false));

        // Schema-free unloaded construction descriptor fails cleanly without dropping row_count.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("schema_free_construction");
        let mut src = Table::with_schema(
            TableSchema::new(vec![ColumnSchema::scalar("id", PrimitiveType::Int32)]).unwrap(),
        );
        src.add_row(RecordValue::new(vec![RecordField::new(
            "id",
            Value::Scalar(ScalarValue::Int32(1)),
        )]))
        .unwrap();
        src.save(TableOptions::new(&path).with_data_manager(DataManagerKind::StandardStMan))
            .unwrap();

        let mut construction =
            Table::open_metadata_for_construction(TableOptions::new(&path), 5).unwrap();
        construction.clear_schema();
        construction.inner.track_dirty_changes();
        let construction_gen = construction.inner.generation();
        assert_eq!(
            construction.set_cell(0, "id", Value::Scalar(ScalarValue::Int32(2))),
            Err(TableError::RowOutOfBounds {
                row_index: 0,
                row_count: 0,
            })
        );
        assert_eq!(construction.row_count(), 5);
        assert_eq!(construction.inner.generation(), construction_gen);
        assert_eq!(construction.inner.has_dirty_changes(), Some(false));
    }

    #[test]
    fn column_type_checks_match_between_lazy_and_resident_including_empty_selections() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("type_parity");
        let schema = TableSchema::new(vec![
            ColumnSchema::scalar("TIME", PrimitiveType::Float64),
            ColumnSchema::array_fixed("UVW", PrimitiveType::Float64, vec![3]),
            ColumnSchema::record("META"),
        ])
        .unwrap();
        let mut src = Table::with_schema(schema);
        src.add_row(RecordValue::new(vec![
            RecordField::new("TIME", Value::Scalar(ScalarValue::Float64(10.0))),
            RecordField::new(
                "UVW",
                Value::Array(ArrayValue::from_f64_vec(vec![1.0, 2.0, 3.0])),
            ),
        ]))
        .unwrap();
        src.save(TableOptions::new(&path).with_data_manager(DataManagerKind::StandardStMan))
            .unwrap();

        let lazy = Table::open(TableOptions::new(&path)).unwrap();
        let resident = Table::open(TableOptions::new(&path)).unwrap();
        let _ = resident.rows().unwrap();

        for (label, table) in [("lazy", &lazy), ("resident", &resident), ("mem", &src)] {
            assert!(
                matches!(
                    table.array_shape(0, "TIME"),
                    Err(TableError::ColumnTypeMismatch {
                        expected: "array",
                        found: ValueKind::Scalar,
                        ..
                    })
                ),
                "{label}: array_shape on scalar"
            );
            assert!(
                matches!(
                    table.array_shape_uncached(0, "TIME"),
                    Err(TableError::ColumnTypeMismatch {
                        expected: "array",
                        found: ValueKind::Scalar,
                        ..
                    })
                ),
                "{label}: array_shape_uncached on scalar"
            );
            assert!(
                matches!(
                    table.get_array_cell(0, "TIME"),
                    Err(TableError::ColumnTypeMismatch {
                        expected: "array",
                        found: ValueKind::Scalar,
                        ..
                    })
                ),
                "{label}: get_array_cell on scalar"
            );
            assert!(
                matches!(
                    table.get_scalar_cell(0, "UVW"),
                    Err(TableError::ColumnTypeMismatch {
                        expected: "scalar",
                        found: ValueKind::Array,
                        ..
                    })
                ),
                "{label}: get_scalar_cell on array"
            );
            for rows in [&[0][..], &[]] {
                assert!(
                    matches!(
                        table
                            .column_accessor("TIME")
                            .unwrap()
                            .array_cells_owned(rows),
                        Err(TableError::ColumnTypeMismatch {
                            expected: "array",
                            found: ValueKind::Scalar,
                            ..
                        })
                    ),
                    "{label}: array_cells_owned({rows:?}) on scalar"
                );
                assert!(
                    matches!(
                        table
                            .column_accessor("TIME")
                            .unwrap()
                            .array_cells_owned_uncached(rows),
                        Err(TableError::ColumnTypeMismatch {
                            expected: "array",
                            found: ValueKind::Scalar,
                            ..
                        })
                    ),
                    "{label}: array_cells_owned_uncached({rows:?}) on scalar"
                );
                assert!(
                    matches!(
                        table
                            .column_accessor("UVW")
                            .unwrap()
                            .scalar_cells_owned_for_rows(rows),
                        Err(TableError::ColumnTypeMismatch {
                            expected: "scalar",
                            found: ValueKind::Array,
                            ..
                        })
                    ),
                    "{label}: scalar_cells_owned_for_rows({rows:?}) on array"
                );
            }
            assert!(
                matches!(
                    table.column_accessor("UVW").unwrap().scalar_cells_owned(),
                    Err(TableError::ColumnTypeMismatch {
                        expected: "scalar",
                        found: ValueKind::Array,
                        ..
                    })
                ),
                "{label}: scalar_cells_owned on array"
            );
            assert!(
                matches!(
                    table.scalar_columns_owned(&["UVW"]),
                    Err(TableError::ColumnTypeMismatch {
                        expected: "scalar",
                        found: ValueKind::Array,
                        ..
                    })
                ),
                "{label}: scalar_columns_owned on array"
            );
        }
        assert!(
            !lazy.inner.has_loaded_rows(),
            "type-mismatch rejections on lazy tables must not materialize rows"
        );
    }

    #[test]
    fn column_range_iterators_guard_unloaded_construction_descriptors() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("iter_construction");
        let schema = TableSchema::new(vec![
            ColumnSchema::scalar("id", PrimitiveType::Int32),
            ColumnSchema::record("meta"),
        ])
        .unwrap();
        let mut src = Table::with_schema(schema);
        src.add_row(RecordValue::new(vec![RecordField::new(
            "id",
            Value::Scalar(ScalarValue::Int32(1)),
        )]))
        .unwrap();
        src.save(TableOptions::new(&path).with_data_manager(DataManagerKind::StandardStMan))
            .unwrap();

        let construction =
            Table::open_metadata_for_construction(TableOptions::new(&path), 5).unwrap();
        assert_eq!(
            construction
                .column_accessor("id")
                .unwrap()
                .iter()
                .map(Iterator::count),
            Err(TableError::InvalidRowRange {
                start: 0,
                end: 5,
                row_count: 0,
            })
        );
        assert_eq!(
            construction
                .column_accessor("meta")
                .unwrap()
                .record_iter()
                .map(Iterator::count),
            Err(TableError::InvalidRowRange {
                start: 0,
                end: 5,
                row_count: 0,
            })
        );
        assert_eq!(
            construction
                .column_accessor("id")
                .unwrap()
                .iter_range(RowRange::new(0, 0))
                .unwrap()
                .count(),
            0
        );
        assert_eq!(
            construction
                .column_accessor("meta")
                .unwrap()
                .record_iter_range(RowRange::new(0, 0))
                .unwrap()
                .count(),
            0
        );
        assert_eq!(construction.row_count(), 5);
    }

    #[test]
    fn resident_undefined_cells_respected_in_is_cell_defined_and_array_shape() {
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
        table.inner.undefined_cells_mut().unwrap()[0].insert("vis".to_string());
        assert_eq!(table.is_cell_defined(0, "vis"), Ok(false));
        assert_eq!(table.array_shape(0, "vis"), Ok(None));
        assert_eq!(table.array_shape_uncached(0, "vis"), Ok(None));
        assert!(matches!(
            table.get_array_cell(0, "vis"),
            Err(TableError::ColumnNotFound { row_index: 0, .. })
        ));
    }

    #[test]
    fn validate_row_against_schema_rejects_duplicate_field_names() {
        let schema = TableSchema::new(vec![
            ColumnSchema::scalar("id", PrimitiveType::Int32),
            ColumnSchema::scalar("opt", PrimitiveType::Int32)
                .with_options(crate::ColumnOptions {
                    undefined: true,
                    ..crate::ColumnOptions::default()
                })
                .unwrap(),
        ])
        .unwrap();
        let mut table = Table::with_schema(schema);

        let dup_invalid_second = RecordValue::new(vec![
            RecordField::new("id", Value::Scalar(ScalarValue::Int32(1))),
            RecordField::new("id", Value::Scalar(ScalarValue::Float64(2.0))),
        ]);
        assert!(matches!(
            table.add_row(dup_invalid_second),
            Err(TableError::Schema(message)) if message.contains("duplicate column")
        ));

        let dup_same_type = RecordValue::new(vec![
            RecordField::new("id", Value::Scalar(ScalarValue::Int32(1))),
            RecordField::new("id", Value::Scalar(ScalarValue::Int32(2))),
        ]);
        assert!(matches!(
            table.add_row(dup_same_type),
            Err(TableError::Schema(message)) if message.contains("duplicate column")
        ));
        assert_eq!(table.row_count(), 0);
    }

    #[test]
    fn resident_owned_cell_reads_preserve_exact_vec_capacity() {
        let schema = TableSchema::new(vec![
            ColumnSchema::scalar("id", PrimitiveType::Int32),
            ColumnSchema::array_fixed("dir", PrimitiveType::Float64, vec![2]),
        ])
        .unwrap();
        let mut table = Table::with_schema(schema);
        for i in 0..19i32 {
            table
                .add_row(RecordValue::new(vec![
                    RecordField::new("id", Value::Scalar(ScalarValue::Int32(i))),
                    RecordField::new(
                        "dir",
                        Value::Array(ArrayValue::from_f64_vec(vec![f64::from(i), 0.0])),
                    ),
                ]))
                .unwrap();
        }
        let rows: Vec<usize> = (0..19).collect();
        let arrays_cached = table
            .column_accessor("dir")
            .unwrap()
            .array_cells_owned(&rows)
            .unwrap();
        let arrays_uncached = table
            .column_accessor("dir")
            .unwrap()
            .array_cells_owned_uncached(&rows)
            .unwrap();
        let scalars_all = table
            .column_accessor("id")
            .unwrap()
            .scalar_cells_owned()
            .unwrap();
        let scalars_rows = table
            .column_accessor("id")
            .unwrap()
            .scalar_cells_owned_for_rows(&rows)
            .unwrap();
        assert_eq!(arrays_cached.capacity(), 19);
        assert_eq!(arrays_uncached.capacity(), 19);
        assert_eq!(scalars_all.capacity(), 19);
        assert_eq!(scalars_rows.capacity(), 19);
    }
}
