// SPDX-License-Identifier: LGPL-3.0-or-later
use super::*;

impl Table {
    // -----------------------------------------------------------------------
    // Selection (RefTable creation)
    // -----------------------------------------------------------------------

    /// Creates a reference table containing only the specified rows.
    ///
    /// Row indices are validated against `row_count()`. The returned
    /// [`RefTable`](crate::RefTable) borrows `self` immutably.
    ///
    /// C++ equivalent: constructing a `RefTable` from a `Vector<rownr_t>`.
    pub fn select_rows(&self, indices: &[usize]) -> Result<crate::RefTable<'_>, TableError> {
        crate::RefTable::from_rows(self, indices.to_vec())
    }

    /// Creates a reference table containing the specified rows and columns.
    pub fn select_rows_and_columns(
        &self,
        indices: &[usize],
        columns: &[String],
    ) -> Result<crate::RefTable<'_>, TableError> {
        crate::RefTable::from_rows_and_columns(self, indices.to_vec(), columns)
    }

    /// Creates a mutable reference table containing only the specified rows.
    pub fn select_rows_mut(
        &mut self,
        indices: &[usize],
    ) -> Result<crate::RefTableMut<'_>, TableError> {
        crate::RefTableMut::from_rows(self, indices.to_vec())
    }

    /// Creates a reference table containing only the named columns.
    ///
    /// All rows are included. Column names are validated against the schema.
    ///
    /// C++ equivalent: constructing a `RefTable` from a `Vector<String>`.
    pub fn select_columns(&self, names: &[&str]) -> Result<crate::RefTable<'_>, TableError> {
        crate::RefTable::from_columns(self, names)
    }

    /// Creates a mutable reference table containing only the named columns.
    pub fn select_columns_mut(
        &mut self,
        names: &[&str],
    ) -> Result<crate::RefTableMut<'_>, TableError> {
        crate::RefTableMut::from_columns(self, names)
    }

    /// Creates a reference table containing rows that satisfy `predicate`.
    ///
    /// Iterates all rows, calling `predicate` on each. Rows for which the
    /// closure returns `true` are included in the view.
    pub fn select<F>(&self, predicate: F) -> Result<crate::RefTable<'_>, TableError>
    where
        F: Fn(&RecordValue) -> bool,
    {
        crate::RefTable::from_predicate(self, predicate)
    }

    /// Creates a mutable reference table containing rows that satisfy `predicate`.
    pub fn select_mut<F>(&mut self, predicate: F) -> Result<crate::RefTableMut<'_>, TableError>
    where
        F: Fn(&RecordValue) -> bool,
    {
        crate::RefTableMut::from_predicate(self, predicate)
    }

    // -----------------------------------------------------------------------
    // Row-set algebra
    // -----------------------------------------------------------------------

    /// Returns row indices present in **either** `a` or `b` (union).
    ///
    /// The result is sorted and deduplicated. If both inputs are already
    /// sorted, this runs in O(n) via a merge; otherwise it falls back to
    /// sort + dedup.
    ///
    /// # C++ equivalent
    ///
    /// `TableExprNode::operator|` (set union on row numbers).
    pub fn row_union(a: &[usize], b: &[usize]) -> Vec<usize> {
        if a.is_sorted() && b.is_sorted() {
            let mut result = Vec::with_capacity(a.len() + b.len());
            let (mut i, mut j) = (0, 0);
            while i < a.len() && j < b.len() {
                match a[i].cmp(&b[j]) {
                    std::cmp::Ordering::Less => {
                        push_unique(&mut result, a[i]);
                        i += 1;
                    }
                    std::cmp::Ordering::Greater => {
                        push_unique(&mut result, b[j]);
                        j += 1;
                    }
                    std::cmp::Ordering::Equal => {
                        push_unique(&mut result, a[i]);
                        i += 1;
                        j += 1;
                    }
                }
            }
            for &row in &a[i..] {
                push_unique(&mut result, row);
            }
            for &row in &b[j..] {
                push_unique(&mut result, row);
            }
            result
        } else {
            let mut set: Vec<usize> = a.iter().chain(b.iter()).copied().collect();
            set.sort_unstable();
            set.dedup();
            set
        }
    }

    /// Returns row indices present in **both** `a` and `b` (intersection).
    ///
    /// The result is sorted. If both inputs are already sorted, this runs
    /// in O(n) via a merge; otherwise it falls back to hash + sort.
    ///
    /// # C++ equivalent
    ///
    /// `TableExprNode::operator&` (set intersection on row numbers).
    pub fn row_intersection(a: &[usize], b: &[usize]) -> Vec<usize> {
        if a.is_sorted() && b.is_sorted() {
            let mut result = Vec::new();
            let (mut i, mut j) = (0, 0);
            while i < a.len() && j < b.len() {
                match a[i].cmp(&b[j]) {
                    std::cmp::Ordering::Less => i += 1,
                    std::cmp::Ordering::Greater => j += 1,
                    std::cmp::Ordering::Equal => {
                        push_unique(&mut result, a[i]);
                        i += 1;
                        j += 1;
                    }
                }
            }
            result
        } else {
            let set_b: std::collections::HashSet<usize> = b.iter().copied().collect();
            let mut result: Vec<usize> = a.iter().copied().filter(|x| set_b.contains(x)).collect();
            result.sort_unstable();
            result.dedup();
            result
        }
    }

    /// Returns row indices present in `a` but not in `b` (difference).
    ///
    /// The result is sorted. If both inputs are already sorted, this runs
    /// in O(n) via a merge; otherwise it falls back to hash + sort.
    ///
    /// # C++ equivalent
    ///
    /// `TableExprNode::operator-` (set difference on row numbers).
    pub fn row_difference(a: &[usize], b: &[usize]) -> Vec<usize> {
        if a.is_sorted() && b.is_sorted() {
            let mut result = Vec::new();
            let (mut i, mut j) = (0, 0);
            while i < a.len() && j < b.len() {
                match a[i].cmp(&b[j]) {
                    std::cmp::Ordering::Less => {
                        push_unique(&mut result, a[i]);
                        i += 1;
                    }
                    std::cmp::Ordering::Greater => j += 1,
                    std::cmp::Ordering::Equal => {
                        // Advance only `i` so repeated occurrences of `a[i]`
                        // are excluded by the same `b[j]`.
                        i += 1;
                    }
                }
            }
            for &row in &a[i..] {
                push_unique(&mut result, row);
            }
            result
        } else {
            let set_b: std::collections::HashSet<usize> = b.iter().copied().collect();
            let mut result: Vec<usize> = a.iter().copied().filter(|x| !set_b.contains(x)).collect();
            result.sort_unstable();
            result.dedup();
            result
        }
    }

    // -----------------------------------------------------------------------
    // Array cell slicing
    // -----------------------------------------------------------------------

    /// Reads a sub-region of an array cell.
    ///
    /// Returns a new `Value::Array` containing only the elements selected by
    /// the [`Slicer`]. The cell must be an array-valued cell; returns
    /// [`TableError::CellNotArray`] otherwise.
    ///
    /// # C++ equivalent
    ///
    /// `ArrayColumn<T>::getSlice(rownr, slicer)`.
    pub fn get_cell_slice(
        &self,
        column: &str,
        row: usize,
        slicer: &Slicer,
    ) -> Result<Value, TableError> {
        let array = self.array_cell_to_slice(column, row)?;
        validate_slicer_bounds(slicer, array.shape())?;
        Ok(Value::Array(slice_array_value(array, slicer)))
    }

    /// The array cell a slice is read from or written to. Only that cell is
    /// loaded: a table read lazily keeps the rest of its rows on disk.
    fn array_cell_to_slice(&self, column: &str, row: usize) -> Result<&ArrayValue, TableError> {
        let row_count = self.row_count();
        if row >= row_count {
            return Err(TableError::RowOutOfBounds {
                row_index: row,
                row_count,
            });
        }
        match self.get_array_cell(row, column) {
            Err(TableError::ColumnTypeMismatch { .. }) => Err(TableError::CellNotArray {
                row,
                column: column.to_string(),
            }),
            Err(TableError::SchemaColumnUnknown { .. }) => Err(TableError::ColumnNotFound {
                row_index: row,
                column: column.to_string(),
            }),
            other => other,
        }
    }

    /// Writes a sub-region of an array cell.
    ///
    /// Loads the full cell, replaces the slice region with `data`, and writes
    /// the updated array back. Both the existing cell and `data` must be
    /// arrays with the same primitive type and exact selected slice shape.
    ///
    /// # Errors
    ///
    /// - [`TableError::RowOutOfBounds`] if `row >= self.row_count()`
    /// - [`TableError::ColumnNotFound`] if `column` or the cell is absent
    /// - [`TableError::CellNotArray`] if the cell is not an array
    /// - [`TableError::SlicerDimensionMismatch`] if `slicer.ndim()` != cell ndim
    /// - [`TableError::SlicerOutOfBounds`] if `slicer` exceeds the cell shape
    /// - [`TableError::PrimitiveTypeMismatch`] if `data` has a different element type
    /// - [`TableError::ArrayNdimMismatch`] if `data.ndim()` != `slicer.ndim()`
    /// - [`TableError::ArrayShapeMismatch`] if `data.shape()` != selected slice shape
    ///
    /// Validation completes before cloning or mutating the cell.
    ///
    /// # C++ equivalent
    ///
    /// `ArrayColumn<T>::putSlice(rownr, slicer, array)`.
    pub fn put_cell_slice(
        &mut self,
        column: &str,
        row: usize,
        slicer: &Slicer,
        data: &ArrayValue,
    ) -> Result<(), TableError> {
        let cell = self.array_cell_to_slice(column, row)?;
        validate_slicer_bounds(slicer, cell.shape())?;
        validate_slice_patch(slicer, cell, data, row, column)?;
        let mut array = cell.clone();
        put_slice_array_value(&mut array, slicer, data);
        // As a cell write does: the new cell replaces the old one without
        // loading the table's other rows.
        self.write_array_cell_bound(row, column, array)
    }

    /// Reads a sub-region of an array cell for each row in `row_range`,
    /// returning one sliced value per row.
    ///
    /// Combines row selection ([`RowRange`]) with array slicing ([`Slicer`]).
    /// Each returned element is the slice of the array cell for that row.
    ///
    /// # Errors
    ///
    /// - [`TableError::CellNotArray`] if a cell in the column is scalar
    /// - [`TableError::SlicerDimensionMismatch`] if slicer ndim != array ndim
    /// - [`TableError::SlicerOutOfBounds`] if slicer exceeds array shape
    /// - [`TableError::ColumnNotFound`] if `column` does not exist
    ///
    /// # C++ equivalent
    ///
    /// `ArrayColumn<T>::getColumnRange(slicer, rowRange)`.
    pub fn get_column_slice(
        &self,
        column: &str,
        row_range: RowRange,
        slicer: &Slicer,
    ) -> Result<Vec<Value>, TableError> {
        row_range.validate(self.row_count())?;
        let mut results = Vec::new();
        for row in row_range.iter() {
            results.push(self.get_cell_slice(column, row, slicer)?);
        }
        Ok(results)
    }

    /// Writes a sub-region of an array cell for each row in `row_range`.
    ///
    /// `data` must have one element per selected row. Each element replaces
    /// the corresponding slice region in that row's array cell.
    ///
    /// # Errors
    ///
    /// - [`TableError::CellNotArray`] if a cell in the column is scalar
    /// - [`TableError::SlicerDimensionMismatch`] if slicer ndim != array ndim
    /// - [`TableError::SlicerOutOfBounds`] if slicer exceeds array shape
    /// - [`TableError::ColumnNotFound`] if `column` does not exist
    /// - [`TableError::ColumnSliceLengthMismatch`] if `data` does not contain
    ///   one slice per selected in-bounds row
    /// - [`TableError::PrimitiveTypeMismatch`], [`TableError::ArrayNdimMismatch`],
    ///   or [`TableError::ArrayShapeMismatch`] if a patch does not match its
    ///   affected cell's element type, rank, or selected shape (checked before
    ///   mutating that cell)
    ///
    /// # C++ equivalent
    ///
    /// `ArrayColumn<T>::putColumnRange(slicer, rowRange, data)`.
    pub fn put_column_slice(
        &mut self,
        column: &str,
        row_range: RowRange,
        slicer: &Slicer,
        data: &[ArrayValue],
    ) -> Result<(), TableError> {
        row_range.validate(self.row_count())?;
        let rows = row_range.len();
        if rows != data.len() {
            return Err(TableError::ColumnSliceLengthMismatch {
                rows,
                data_len: data.len(),
            });
        }
        for (row, patch) in row_range.iter().zip(data.iter()) {
            self.put_cell_slice(column, row, slicer, patch)?;
        }
        Ok(())
    }

    // -----------------------------------------------------------------------
    // Sorting
    // -----------------------------------------------------------------------

    /// Sorts the table by the given key columns, returning a [`RefTable`]
    /// with the rows in the new order.
    ///
    /// The result is an indirect sort: no data is moved, only the row
    /// index permutation changes. The returned [`RefTable`] has
    /// `row_order = false` (not in original ascending order).
    ///
    /// Only scalar columns with a total ordering can be sort keys.
    /// Complex columns are rejected. This matches C++ `Table::sort`.
    ///
    /// # Errors
    ///
    /// - [`TableError::SortNoKeys`] if `keys` is empty
    /// - [`TableError::SortKeyNotScalar`] if a key column is non-scalar
    /// - [`TableError::SortKeyUnsortable`] if a key column is Complex
    /// - [`TableError::UnknownColumn`] if a key column is not in schema
    ///
    /// # C++ equivalent
    ///
    /// `Table::sort(columnNames, sortOrders)`.
    ///
    /// [`RefTable`]: crate::RefTable
    pub fn sort(&self, keys: &[(&str, SortOrder)]) -> Result<crate::RefTable<'_>, TableError> {
        let permutation = crate::sorting::argsort(self, keys)?;
        crate::RefTable::from_rows(self, permutation)
    }

    /// Sorts the table by the given key columns, returning a mutable [`crate::RefTableMut`].
    pub fn sort_mut(
        &mut self,
        keys: &[(&str, SortOrder)],
    ) -> Result<crate::RefTableMut<'_>, TableError> {
        let permutation = crate::sorting::argsort(self, keys)?;
        crate::RefTableMut::from_rows(self, permutation)
    }

    /// Sorts the table by a single column using a custom comparison function.
    ///
    /// The closure receives two [`Value`] references from the specified column
    /// and must return an [`Ordering`]. This is the Rust analogue of passing
    /// a `BaseCompare` object to C++ `Table::sort`.
    ///
    /// [`Ordering`]: std::cmp::Ordering
    pub fn sort_by<F>(&self, column: &str, compare: F) -> Result<crate::RefTable<'_>, TableError>
    where
        F: Fn(&Value, &Value) -> std::cmp::Ordering,
    {
        let indices = sort_indices_by_column(self, column, &compare)?;
        crate::RefTable::from_rows(self, indices)
    }

    /// Sorts the table by a single column using a custom comparison function, returning a mutable view.
    pub fn sort_by_mut<F>(
        &mut self,
        column: &str,
        compare: F,
    ) -> Result<crate::RefTableMut<'_>, TableError>
    where
        F: Fn(&Value, &Value) -> std::cmp::Ordering,
    {
        let indices = sort_indices_by_column(self, column, &compare)?;
        crate::RefTableMut::from_rows(self, indices)
    }

    // Avoid materializing visibility arrays for a pass over scalar keys.
    // Keep resident rows, undefined defaults and managers that may read
    // a whole snapshot per key on the ordinary row path.
    pub(crate) fn group_key_columns(
        &self,
        names: &[String],
    ) -> Result<Option<Vec<crate::table_impl::ScalarColumnView<'_>>>, TableError> {
        let Some(schema) = self.schema() else {
            return Ok(None);
        };
        if self.inner.rows_are_loaded()
            || !schema
                .columns()
                .iter()
                .any(|c| matches!(c.column_type(), ColumnType::Array(_)))
            || names.iter().enumerate().any(|(i, name)| {
                names[..i].contains(name)
                    || schema
                        .column(name)
                        .is_none_or(|column| column.options().undefined)
                    || !matches!(
                        self.column_data_manager(name),
                        Some("StandardStMan" | "IncrementalStMan")
                    )
            })
        {
            return Ok(None);
        }
        names
            .iter()
            .map(|name| self.inner.scalar_column_view(name))
            .collect()
    }

    /// Returns an iterator that groups rows by equal values in the key columns.
    ///
    /// The table is first sorted by the key columns, then consecutive rows
    /// with equal key values are collected into [`TableGroup`] values.
    /// Each group contains the shared key values and the parent-table row
    /// indices for that group.
    ///
    /// Unlike [`sort`](Table::sort), this borrows the table immutably because
    /// it yields owned data rather than a mutable view.
    ///
    /// # C++ equivalent
    ///
    /// `casacore::TableIterator`.
    ///
    /// [`TableGroup`]: crate::TableGroup
    pub fn iter_groups(
        &self,
        keys: &[(&str, SortOrder)],
    ) -> Result<crate::sorting::TableIterator<'_>, TableError> {
        crate::sorting::TableIterator::new(self, keys)
    }

    /// Groups one column using the same stable ordering as [`Table::sort_by`].
    ///
    /// Supply a consistent total ordering of groups. Values comparing equal
    /// stay in input order, and the first row supplies the original key.
    /// Missing cells form a final group with an empty key record. They are
    /// never passed to `compare`. Reverse the comparison for descending order.
    ///
    /// For example, to reproduce casacore's real interval comparison on
    /// finite times, compare `((time - start) / width).floor()` for each
    /// value with a positive width. Bins include their lower edge.
    pub fn iter_groups_by<'a>(
        &'a self,
        column: &'a str,
        compare: impl Fn(&Value, &Value) -> std::cmp::Ordering + 'a,
    ) -> Result<impl Iterator<Item = crate::TableGroup> + 'a, TableError> {
        let indices = sort_indices_by_column(self, column, &compare)?;
        let rows = self.rows()?;
        let undefined = self.undefined_cells()?;
        let mut cursor = 0;
        Ok(std::iter::from_fn(move || {
            let start = cursor;
            let key = defined_cell(rows, undefined, *indices.get(start)?, column);
            cursor += 1;
            while let Some(&next) = indices.get(cursor) {
                let next_cell = defined_cell(rows, undefined, next, column);
                if !compare_cells(key, next_cell, &compare).is_eq() {
                    break;
                }
                cursor += 1;
            }
            let keys = key.map_or_else(RecordValue::default, |value| {
                RecordValue::new(vec![RecordField::new(column, value.clone())])
            });
            Some(crate::TableGroup {
                keys,
                row_indices: indices[start..cursor].to_vec(),
            })
        }))
    }

    /// Groups rows by key columns in natural (insertion) order, without sorting.
    ///
    /// Consecutive rows with equal key values are grouped together, but
    /// non-adjacent duplicates appear as separate groups. This is useful when
    /// the table is already sorted or when group ordering must match the
    /// on-disk row order.
    ///
    /// # C++ equivalent
    ///
    /// `TableIterator` constructed with `TableIterator::NoSort`.
    pub fn iter_groups_nosort(
        &self,
        key_columns: &[&str],
    ) -> Result<crate::sorting::TableIterator<'_>, TableError> {
        crate::sorting::TableIterator::new_nosort(self, key_columns)
    }

    /// Creates a [`crate::ConcatTable`] from two or more tables with the same schema.
    ///
    /// The resulting virtual table has a row count equal to the sum of all
    /// constituent tables. Row reads dispatch to the correct underlying table
    /// via binary search on cumulative row offsets. No data is copied.
    ///
    /// Tables must have matching column names and types. Differing fixed
    /// array shapes become variable. Returns
    /// [`TableError::SchemaMismatch`] for incompatible columns, or
    /// [`TableError::ConcatEmpty`] if the vector is empty.
    ///
    /// # C++ equivalent
    ///
    /// `ConcatTable(Block<Table>(...), Block<String>(), "")`.
    pub fn concat(tables: Vec<Table>) -> Result<crate::ConcatTable, TableError> {
        crate::ConcatTable::new(tables)
    }

    // ── TaQL query methods ──────────────────────────────────────────

    /// Executes a TaQL SELECT query and returns a [`QueryResult`].
    ///
    /// For simple SELECTs (only column references, no computed expressions),
    /// returns `QueryResult::View` with a zero-copy [`RefTable`](crate::RefTable). For SELECTs
    /// with computed columns, GROUP BY, or aggregate functions, returns
    /// `QueryResult::Materialized` with an owned in-memory [`Table`] containing
    /// the evaluated result rows.
    ///
    /// # Errors
    ///
    /// Returns [`TableError::Taql`] if the query is invalid or execution fails.
    ///
    /// # Examples
    ///
    /// ```rust
    /// # use casa_tables::{Table, TableSchema, ColumnSchema, QueryResult};
    /// # use casa_core::*;
    /// # let schema = TableSchema::new(vec![
    /// #     ColumnSchema::scalar("id", PrimitiveType::Int32),
    /// #     ColumnSchema::scalar("flux", PrimitiveType::Float64),
    /// # ]).unwrap();
    /// # let mut table = Table::with_schema(schema);
    /// # for i in 0..5 {
    /// #     table.add_row(RecordValue::new(vec![
    /// #         RecordField::new("id", Value::Scalar(ScalarValue::Int32(i))),
    /// #         RecordField::new("flux", Value::Scalar(ScalarValue::Float64(i as f64))),
    /// #     ])).unwrap();
    /// # }
    /// match table.query_result("SELECT * WHERE flux > 2.0").unwrap() {
    ///     QueryResult::View(view) => assert_eq!(view.row_count(), 2),
    ///     QueryResult::Materialized(mat) => {
    ///         // Computed columns produce a materialized table
    ///         let _ = mat.row_count();
    ///     }
    /// }
    /// ```
    ///
    /// C++ equivalent: `tableCommand()` with a SELECT query.
    pub fn query_result(&self, taql: &str) -> Result<QueryResult<'_>, TableError> {
        let stmt = crate::taql::parse(taql).map_err(|e| TableError::Taql(e.to_string()))?;
        let result = crate::taql::exec::execute_materializing_readonly(&stmt, self)
            .map_err(|e| TableError::Taql(e.to_string()))?;
        match result {
            crate::taql::TaqlResult::Select {
                row_indices,
                columns,
            } => {
                let view = if columns.is_empty() {
                    crate::RefTable::from_rows(self, row_indices)?
                } else {
                    crate::RefTable::from_rows_and_columns(self, row_indices, &columns)?
                };
                Ok(QueryResult::View(view))
            }
            crate::taql::TaqlResult::Materialized { table } => {
                Ok(QueryResult::Materialized(table))
            }
            _ => Err(TableError::Taql(
                "Table::query_result() only supports SELECT statements; use execute_taql() for mutations"
                    .to_string(),
            )),
        }
    }

    /// Executes a TaQL SELECT query and returns a [`RefTable`](crate::RefTable) view.
    ///
    /// This is a convenience method that parses the query, executes it, and
    /// wraps the result in a [`RefTable`](crate::RefTable). Only SELECT statements are accepted;
    /// for UPDATE/INSERT/DELETE use [`execute_taql`](Table::execute_taql).
    ///
    /// # Errors
    ///
    /// Returns [`TableError::Taql`] if the query is invalid or execution fails.
    ///
    /// # Examples
    ///
    /// ```rust
    /// # use casa_tables::{Table, TableSchema, ColumnSchema};
    /// # use casa_core::*;
    /// # let schema = TableSchema::new(vec![
    /// #     ColumnSchema::scalar("id", PrimitiveType::Int32),
    /// #     ColumnSchema::scalar("flux", PrimitiveType::Float64),
    /// # ]).unwrap();
    /// # let mut table = Table::with_schema(schema);
    /// # for i in 0..5 {
    /// #     table.add_row(RecordValue::new(vec![
    /// #         RecordField::new("id", Value::Scalar(ScalarValue::Int32(i))),
    /// #         RecordField::new("flux", Value::Scalar(ScalarValue::Float64(i as f64))),
    /// #     ])).unwrap();
    /// # }
    /// let view = table.query("SELECT * WHERE flux > 2.0").unwrap();
    /// assert_eq!(view.row_count(), 2);
    /// ```
    ///
    /// C++ equivalent: `tableCommand()` with a SELECT query.
    pub fn query(&self, taql: &str) -> Result<crate::RefTable<'_>, TableError> {
        let stmt = crate::taql::parse(taql).map_err(|e| TableError::Taql(e.to_string()))?;
        let result = crate::taql::exec::execute_readonly(&stmt, self)
            .map_err(|e| TableError::Taql(e.to_string()))?;
        match result {
            crate::taql::TaqlResult::Select {
                row_indices,
                columns,
            } => {
                if columns.is_empty() {
                    crate::RefTable::from_rows(self, row_indices)
                } else {
                    crate::RefTable::from_rows_and_columns(self, row_indices, &columns)
                }
            }
            _ => Err(TableError::Taql(
                "Table::query() only supports SELECT statements; use execute_taql() for mutations"
                    .to_string(),
            )),
        }
    }

    /// Executes a TaQL SELECT query and returns a mutable [`RefTableMut`](crate::RefTableMut) view.
    pub fn query_mut(&mut self, taql: &str) -> Result<crate::RefTableMut<'_>, TableError> {
        let stmt = crate::taql::parse(taql).map_err(|e| TableError::Taql(e.to_string()))?;
        let result = crate::taql::exec::execute_readonly(&stmt, self)
            .map_err(|e| TableError::Taql(e.to_string()))?;
        match result {
            crate::taql::TaqlResult::Select {
                row_indices,
                columns,
            } => {
                if columns.is_empty() {
                    crate::RefTableMut::from_rows(self, row_indices)
                } else {
                    crate::RefTableMut::from_rows_and_columns(self, row_indices, &columns)
                }
            }
            _ => Err(TableError::Taql(
                "Table::query_mut() only supports SELECT statements; use execute_taql() for mutations"
                    .to_string(),
            )),
        }
    }

    /// Executes any TaQL statement (SELECT, UPDATE, INSERT, DELETE).
    ///
    /// Returns a [`TaqlResult`](crate::taql::TaqlResult) describing the outcome.
    ///
    /// # Errors
    ///
    /// Returns [`TableError::Taql`] if the query is invalid or execution fails.
    ///
    /// C++ equivalent: `tableCommand()`.
    pub fn execute_taql(&mut self, taql: &str) -> Result<crate::taql::TaqlResult, TableError> {
        let stmt = crate::taql::parse(taql).map_err(|e| TableError::Taql(e.to_string()))?;
        crate::taql::execute(&stmt, self).map_err(|e| TableError::Taql(e.to_string()))
    }
}

#[inline]
fn push_unique(result: &mut Vec<usize>, value: usize) {
    if result.last() != Some(&value) {
        result.push(value);
    }
}

fn defined_cell<'a>(
    rows: &'a [RecordValue],
    undefined: &[HashSet<String>],
    row: usize,
    column: &str,
) -> Option<&'a Value> {
    if undefined.get(row).is_some_and(|set| set.contains(column)) {
        return None;
    }
    rows[row].get(column)
}

fn sort_indices_by_column<F>(
    table: &Table,
    column: &str,
    compare: &F,
) -> Result<Vec<usize>, TableError>
where
    F: Fn(&Value, &Value) -> std::cmp::Ordering,
{
    table.require_column(column)?;
    // Resolve the rows once, avoiding two owned column names per comparison.
    let rows = table.rows()?;
    let undefined = table.undefined_cells()?;
    let mut indices: Vec<usize> = (0..rows.len()).collect();
    indices.sort_by(|&a, &b| {
        compare_cells(
            defined_cell(rows, undefined, a, column),
            defined_cell(rows, undefined, b, column),
            compare,
        )
    });
    Ok(indices)
}

fn compare_cells(
    a: Option<&Value>,
    b: Option<&Value>,
    compare: &impl Fn(&Value, &Value) -> std::cmp::Ordering,
) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    match (a, b) {
        (Some(a), Some(b)) => compare(a, b),
        (Some(_), None) => Ordering::Less,
        (None, Some(_)) => Ordering::Greater,
        (None, None) => Ordering::Equal,
    }
}

// ── Slicer helpers ────────────────────────────────────────────────────

fn validate_slicer_bounds(slicer: &Slicer, shape: &[usize]) -> Result<(), TableError> {
    if slicer.ndim() != shape.len() {
        return Err(TableError::SlicerDimensionMismatch {
            start_ndim: slicer.ndim(),
            end_ndim: shape.len(),
            stride_ndim: slicer.ndim(),
        });
    }
    for (axis, (&end, &extent)) in slicer.end().iter().zip(shape).enumerate() {
        if end > extent {
            return Err(TableError::SlicerOutOfBounds {
                axis,
                index: end,
                extent,
            });
        }
    }
    Ok(())
}

#[inline]
fn axis_selected_len(start: usize, end: usize, stride: usize) -> usize {
    if start == end {
        0
    } else {
        (end - start - 1) / stride + 1
    }
}

#[inline]
fn axis_len_matches(start: usize, end: usize, stride: usize, found: usize) -> bool {
    if start == end {
        return found == 0;
    }
    if found == 0 {
        return false;
    }
    let span = end - start - 1;
    match (found - 1).checked_mul(stride) {
        Some(last_offset) => last_offset <= span && span - last_offset < stride,
        None => false,
    }
}

#[cold]
fn slice_patch_shape_error(
    row: usize,
    column: &str,
    slicer: &Slicer,
    found: &[usize],
) -> TableError {
    let expected = slicer
        .start()
        .iter()
        .zip(slicer.end())
        .zip(slicer.stride())
        .map(|((&start, &end), &stride)| axis_selected_len(start, end, stride))
        .collect();
    TableError::ArrayShapeMismatch {
        row_index: row,
        column: column.to_string(),
        expected,
        found: found.to_vec(),
    }
}

#[inline]
fn validate_slice_patch(
    slicer: &Slicer,
    target: &ArrayValue,
    data: &ArrayValue,
    row: usize,
    column: &str,
) -> Result<(), TableError> {
    let expected_type = target.primitive_type();
    let found_type = data.primitive_type();
    if found_type != expected_type {
        return Err(TableError::PrimitiveTypeMismatch {
            row_index: row,
            column: column.to_string(),
            expected: expected_type,
            found: found_type,
        });
    }
    let found = data.shape();
    if found.len() != slicer.ndim() {
        return Err(TableError::ArrayNdimMismatch {
            row_index: row,
            column: column.to_string(),
            expected: slicer.ndim(),
            found: found.len(),
        });
    }
    for (((&start, &end), &stride), &len) in slicer
        .start()
        .iter()
        .zip(slicer.end())
        .zip(slicer.stride())
        .zip(found)
    {
        if !axis_len_matches(start, end, stride, len) {
            return Err(slice_patch_shape_error(row, column, slicer, found));
        }
    }
    Ok(())
}

fn axis_slice(slicer: &Slicer, axis: usize) -> ndarray::Slice {
    // The bounds fit the validated non-ZST ndarray axis, so both are <= isize::MAX.
    // A positive stride larger than isize::MAX can only select the start of a
    // nonempty range, and casting it directly would reverse the slice.
    ndarray::Slice::new(
        slicer.start()[axis] as isize,
        Some(slicer.end()[axis] as isize),
        isize::try_from(slicer.stride()[axis]).unwrap_or(isize::MAX),
    )
}

/// Extract a sub-array from `av` using `slicer`.
fn slice_array_value(av: &ArrayValue, slicer: &Slicer) -> ArrayValue {
    macro_rules! do_slice {
        ($arr:expr) => {
            $arr.slice_each_axis(|ax| axis_slice(slicer, ax.axis.index()))
                .to_owned()
        };
    }

    match av {
        ArrayValue::Bool(a) => ArrayValue::Bool(do_slice!(a)),
        ArrayValue::UInt8(a) => ArrayValue::UInt8(do_slice!(a)),
        ArrayValue::UInt16(a) => ArrayValue::UInt16(do_slice!(a)),
        ArrayValue::UInt32(a) => ArrayValue::UInt32(do_slice!(a)),
        ArrayValue::Int16(a) => ArrayValue::Int16(do_slice!(a)),
        ArrayValue::Int32(a) => ArrayValue::Int32(do_slice!(a)),
        ArrayValue::Int64(a) => ArrayValue::Int64(do_slice!(a)),
        ArrayValue::Float32(a) => ArrayValue::Float32(do_slice!(a)),
        ArrayValue::Float64(a) => ArrayValue::Float64(do_slice!(a)),
        ArrayValue::Complex32(a) => ArrayValue::Complex32(do_slice!(a)),
        ArrayValue::Complex64(a) => ArrayValue::Complex64(do_slice!(a)),
        ArrayValue::String(a) => ArrayValue::String(do_slice!(a)),
    }
}

/// Write `data` into a sub-region of `target` specified by `slicer`.
///
/// Callers must validate slicer bounds, matching primitive types, and exact
/// patch shape before calling.
fn put_slice_array_value(target: &mut ArrayValue, slicer: &Slicer, data: &ArrayValue) {
    macro_rules! do_put {
        ($dst:expr, $src:expr) => {
            $dst.slice_each_axis_mut(|ax| axis_slice(slicer, ax.axis.index()))
                .assign($src)
        };
    }

    match (target, data) {
        (ArrayValue::Bool(t), ArrayValue::Bool(s)) => do_put!(t, s),
        (ArrayValue::UInt8(t), ArrayValue::UInt8(s)) => do_put!(t, s),
        (ArrayValue::UInt16(t), ArrayValue::UInt16(s)) => do_put!(t, s),
        (ArrayValue::UInt32(t), ArrayValue::UInt32(s)) => do_put!(t, s),
        (ArrayValue::Int16(t), ArrayValue::Int16(s)) => do_put!(t, s),
        (ArrayValue::Int32(t), ArrayValue::Int32(s)) => do_put!(t, s),
        (ArrayValue::Int64(t), ArrayValue::Int64(s)) => do_put!(t, s),
        (ArrayValue::Float32(t), ArrayValue::Float32(s)) => do_put!(t, s),
        (ArrayValue::Float64(t), ArrayValue::Float64(s)) => do_put!(t, s),
        (ArrayValue::Complex32(t), ArrayValue::Complex32(s)) => do_put!(t, s),
        (ArrayValue::Complex64(t), ArrayValue::Complex64(s)) => do_put!(t, s),
        (ArrayValue::String(t), ArrayValue::String(s)) => do_put!(t, s),
        _ => unreachable!("slice patch primitive type must be validated before writing"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use casa_core::Array2;

    #[test]
    fn private_slice_helpers_cover_remaining_integer_variants() {
        let slicer = Slicer::contiguous(vec![0, 1], vec![2, 3]).unwrap();

        let u32_values = ArrayValue::UInt32(
            Array2::from_shape_vec((2, 3), vec![1_u32, 2, 3, 4, 5, 6])
                .unwrap()
                .into_dyn(),
        );
        assert_eq!(
            slice_array_value(&u32_values, &slicer),
            ArrayValue::UInt32(
                Array2::from_shape_vec((2, 2), vec![2_u32, 3, 5, 6])
                    .unwrap()
                    .into_dyn(),
            )
        );

        let i16_values = ArrayValue::Int16(
            Array2::from_shape_vec((2, 3), vec![1_i16, 2, 3, 4, 5, 6])
                .unwrap()
                .into_dyn(),
        );
        assert_eq!(
            slice_array_value(&i16_values, &slicer),
            ArrayValue::Int16(
                Array2::from_shape_vec((2, 2), vec![2_i16, 3, 5, 6])
                    .unwrap()
                    .into_dyn(),
            )
        );

        let i64_values = ArrayValue::Int64(
            Array2::from_shape_vec((2, 3), vec![1_i64, 2, 3, 4, 5, 6])
                .unwrap()
                .into_dyn(),
        );
        assert_eq!(
            slice_array_value(&i64_values, &slicer),
            ArrayValue::Int64(
                Array2::from_shape_vec((2, 2), vec![2_i64, 3, 5, 6])
                    .unwrap()
                    .into_dyn(),
            )
        );
    }

    #[test]
    fn private_put_slice_helpers_cover_remaining_integer_variants() {
        let slicer = Slicer::contiguous(vec![0, 1], vec![2, 3]).unwrap();

        let mut u32_target = ArrayValue::UInt32(Array2::zeros((2, 3)).into_dyn());
        let u32_patch = ArrayValue::UInt32(
            Array2::from_shape_vec((2, 2), vec![7_u32, 8, 9, 10])
                .unwrap()
                .into_dyn(),
        );
        put_slice_array_value(&mut u32_target, &slicer, &u32_patch);
        assert_eq!(
            u32_target,
            ArrayValue::UInt32(
                Array2::from_shape_vec((2, 3), vec![0_u32, 7, 8, 0, 9, 10])
                    .unwrap()
                    .into_dyn(),
            )
        );

        let mut i16_target = ArrayValue::Int16(Array2::zeros((2, 3)).into_dyn());
        let i16_patch = ArrayValue::Int16(
            Array2::from_shape_vec((2, 2), vec![7_i16, 8, 9, 10])
                .unwrap()
                .into_dyn(),
        );
        put_slice_array_value(&mut i16_target, &slicer, &i16_patch);
        assert_eq!(
            i16_target,
            ArrayValue::Int16(
                Array2::from_shape_vec((2, 3), vec![0_i16, 7, 8, 0, 9, 10])
                    .unwrap()
                    .into_dyn(),
            )
        );

        let mut i64_target = ArrayValue::Int64(Array2::zeros((2, 3)).into_dyn());
        let i64_patch = ArrayValue::Int64(
            Array2::from_shape_vec((2, 2), vec![7_i64, 8, 9, 10])
                .unwrap()
                .into_dyn(),
        );
        put_slice_array_value(&mut i64_target, &slicer, &i64_patch);
        assert_eq!(
            i64_target,
            ArrayValue::Int64(
                Array2::from_shape_vec((2, 3), vec![0_i64, 7, 8, 0, 9, 10])
                    .unwrap()
                    .into_dyn(),
            )
        );

        let mut f32_target = ArrayValue::Float32(Array2::zeros((2, 3)).into_dyn());
        let f32_patch = ArrayValue::Float32(
            Array2::from_shape_vec((2, 2), vec![1.5_f32, 2.5, 3.5, 4.5])
                .unwrap()
                .into_dyn(),
        );
        put_slice_array_value(&mut f32_target, &slicer, &f32_patch);
        assert_eq!(
            f32_target,
            ArrayValue::Float32(
                Array2::from_shape_vec((2, 3), vec![0.0_f32, 1.5, 2.5, 0.0, 3.5, 4.5])
                    .unwrap()
                    .into_dyn(),
            )
        );
    }

    #[test]
    fn slice_axis_len_matches_avoids_overflow() {
        let half_plus_one = usize::MAX / 2 + 1;
        let cases = [
            (0, usize::MAX, 1, usize::MAX),
            (0, usize::MAX, 2, (usize::MAX - 1) / 2 + 1),
            (0, usize::MAX, usize::MAX, 1),
            (usize::MAX, usize::MAX, usize::MAX, 0),
            (1, 4, usize::MAX, 1),
            (1, 4, isize::MAX as usize, 1),
            (1, 4, isize::MAX as usize + 1, 1),
            (0, 10, half_plus_one, 1),
            (4, 4, usize::MAX, 0),
        ];
        for (start, end, stride, expected) in cases {
            assert_eq!(
                axis_selected_len(start, end, stride),
                expected,
                "start={start} end={end} stride={stride}"
            );
            assert!(
                axis_len_matches(start, end, stride, expected),
                "expected match start={start} end={end} stride={stride} expected={expected}"
            );
            if expected > 0 {
                assert!(!axis_len_matches(start, end, stride, expected - 1));
            }
            if expected < usize::MAX {
                assert!(!axis_len_matches(start, end, stride, expected + 1));
            }
        }
        // Explicitly cover `(found - 1).checked_mul(stride)` overflowing usize.
        assert!(!axis_len_matches(0, 10, half_plus_one, 3));
    }

    #[test]
    fn row_set_algebra_deduplicates_sorted_inputs_and_excludes_all_duplicates() {
        assert_eq!(Table::row_union(&[1, 1, 2], &[2, 2, 3]), vec![1, 2, 3]);
        assert_eq!(Table::row_union(&[1, 1], &[1, 1]), vec![1]);
        assert_eq!(Table::row_union(&[], &[2, 2, 4, 4]), vec![2, 4]);

        assert_eq!(Table::row_intersection(&[1, 1, 2], &[1, 1, 3]), vec![1]);
        assert_eq!(
            Table::row_intersection(&[1, 2, 2, 3], &[2, 2, 3, 3]),
            vec![2, 3]
        );

        assert_eq!(Table::row_difference(&[1, 1, 2, 2], &[1]), vec![2]);
        assert_eq!(Table::row_difference(&[1, 1], &[1]), Vec::<usize>::new());
        assert_eq!(Table::row_difference(&[1, 2, 2, 3], &[1, 1, 3]), vec![2]);
        assert_eq!(Table::row_difference(&[1, 1, 2, 2], &[]), vec![1, 2]);
    }

    #[test]
    fn sort_by_and_iter_groups_by_treat_undefined_resident_cells_as_missing() {
        let schema = TableSchema::new(vec![
            ColumnSchema::scalar("val", PrimitiveType::Int32)
                .with_options(crate::ColumnOptions {
                    undefined: true,
                    ..Default::default()
                })
                .unwrap(),
        ])
        .unwrap();
        let mut table = Table::with_schema(schema);
        for v in [30, 10, 20] {
            table
                .add_row(RecordValue::new(vec![RecordField::new(
                    "val",
                    Value::Scalar(ScalarValue::Int32(v)),
                )]))
                .unwrap();
        }
        // Mark row 1 (which still holds 10 in its resident RecordValue) explicitly undefined.
        table.inner.undefined_cells_mut().unwrap()[1].insert("val".to_string());

        let cmp = |a: &Value, b: &Value| match (a, b) {
            (Value::Scalar(ScalarValue::Int32(x)), Value::Scalar(ScalarValue::Int32(y))) => {
                assert_ne!(*x, 10, "undefined cell must never be passed to compare");
                assert_ne!(*y, 10, "undefined cell must never be passed to compare");
                x.cmp(y)
            }
            _ => std::cmp::Ordering::Equal,
        };

        let sorted = table.sort_by("val", cmp).unwrap();
        assert_eq!(sorted.row_numbers(), &[2, 0, 1]);

        let groups: Vec<_> = table.iter_groups_by("val", cmp).unwrap().collect();
        assert_eq!(groups.len(), 3);
        assert_eq!(groups[0].row_indices, vec![2]);
        assert_eq!(groups[1].row_indices, vec![0]);
        assert_eq!(groups[2].row_indices, vec![1]);
        assert!(groups[2].keys.fields().is_empty());
    }
}
