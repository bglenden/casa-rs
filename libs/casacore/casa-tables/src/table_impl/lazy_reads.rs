// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

impl TableImpl {
    pub(super) fn load_rows_now(source: &LazyRowsSource) -> Result<LoadedRows, TableError> {
        let mut profiler = StorageProfiler::start(format!(
            "table_impl::load_rows_now path={}",
            source.path.display()
        ));
        let storage = CompositeStorage;
        let row_hint = Some(source.row_count_hint as u64);
        let (rows, undefined_cells) = match source.read_metadata.get() {
            Some(metadata) => {
                storage.load_plain_rows_only(&source.path, &metadata.table_dat, row_hint)
            }
            None => storage
                .load_with_row_hint(&source.path, row_hint)
                .map(|snapshot| (snapshot.rows, snapshot.undefined_cells)),
        }
        .map_err(|err| {
            TableError::Storage(format!(
                "failed to materialize rows for table {}: {err}",
                source.path.display()
            ))
        })?;
        let row_count = rows.len();
        if let Some(profiler) = profiler.as_mut() {
            profiler.mark_with_detail(
                "storage_load_complete",
                Some(format!(
                    "row_count_hint={} rows={}",
                    source.row_count_hint, row_count
                )),
            );
        }
        let loaded = eager_loaded_rows(rows, undefined_cells);
        if let Some(profiler) = profiler.as_mut() {
            profiler.mark_with_detail(
                "eager_loaded_rows",
                Some(format!(
                    "rows={} undefined_rows={}",
                    loaded.rows.len(),
                    loaded.undefined_cells.len()
                )),
            );
        }
        Ok(loaded)
    }

    fn load_scalar_column_now(
        &self,
        source: &LazyRowsSource,
        column: &str,
    ) -> Result<Vec<Option<ScalarValue>>, TableError> {
        let mut profiler = StorageProfiler::start(format!(
            "table_impl::load_scalar_column_now path={} column={column}",
            source.path.display()
        ));
        let storage = CompositeStorage;
        let row_hint = Some(source.row_count_hint as u64);
        let mut values = match source.read_metadata.get() {
            Some(metadata) => storage.load_plain_scalar_column(
                &source.path,
                &metadata.table_dat,
                column,
                row_hint,
            ),
            None => storage.load_scalar_column_with_row_hint(&source.path, column, row_hint),
        }
        .map_err(|err| {
            TableError::Storage(format!(
                "failed to load scalar column '{column}' for table {}: {err}",
                source.path.display()
            ))
        })?;
        if let Some(profiler) = profiler.as_mut() {
            profiler.mark_with_detail(
                "storage_load_complete",
                Some(format!(
                    "row_count_hint={} values={}",
                    source.row_count_hint,
                    values.len()
                )),
            );
        }
        if let Some(overrides) = self.pending_scalar_cells.by_column.get(column) {
            for (&row, value) in overrides {
                if let Some(cell) = values.get_mut(row) {
                    *cell = Some(value.clone());
                }
            }
        }
        Ok(values)
    }

    pub(super) fn load_array_column_rows_now(
        source: &LazyRowsSource,
        column: &str,
        row_indices: &[usize],
    ) -> Result<Vec<Option<ArrayValue>>, TableError> {
        let mut profiler = StorageProfiler::start(format!(
            "table_impl::load_array_column_rows_now path={} column={column}",
            source.path.display()
        ));
        let storage = CompositeStorage;
        let values = match source.read_metadata.get() {
            Some(metadata) => storage.load_plain_array_column_rows(
                &source.path,
                &metadata.table_dat,
                column,
                row_indices,
                Some(source.row_count_hint as u64),
                Some(&metadata.tiled),
            ),
            None => storage.load_array_column_rows_with_row_hint(
                &source.path,
                column,
                row_indices,
                Some(source.row_count_hint as u64),
            ),
        }
        .map_err(|err| {
            TableError::Storage(format!(
                "failed to load selected rows for array column '{column}' from table {}: {err}",
                source.path.display()
            ))
        })?;
        if let Some(profiler) = profiler.as_mut() {
            profiler.mark_with_detail(
                "storage_load_complete",
                Some(format!(
                    "row_count_hint={} requested_rows={} values={}",
                    source.row_count_hint,
                    row_indices.len(),
                    values.len()
                )),
            );
        }
        Ok(values)
    }

    pub(super) fn load_array_column_rows_2d_channel_range_typed_now(
        source: &LazyRowsSource,
        column: &str,
        row_indices: &[usize],
        channel_start: usize,
        channel_count: usize,
    ) -> Result<Option<SelectedArray2DCells>, TableError> {
        let mut profiler = StorageProfiler::start(format!(
            "table_impl::load_array_column_rows_2d_channel_range_typed_now path={} column={column}",
            source.path.display()
        ));
        let storage = CompositeStorage;
        let read_metadata = source.read_metadata()?;
        let values = storage
            .load_array_column_rows_2d_channel_range_typed_from_plain(
                &source.path,
                &read_metadata.table_dat,
                &read_metadata.tiled,
                column,
                row_indices,
                channel_start,
                channel_count,
            )
            .map_err(|err| {
                TableError::Storage(format!(
                    "failed to load typed selected channel range for array column '{column}' from table {}: {err}",
                    source.path.display()
                ))
            })?;
        if let Some(profiler) = profiler.as_mut() {
            profiler.mark_with_detail(
                "storage_load_complete",
                Some(format!(
                    "row_count_hint={} requested_rows={} channel_start={} channel_count={} values={}",
                    source.row_count_hint,
                    row_indices.len(),
                    channel_start,
                    channel_count,
                    values.as_ref().map_or(0, SelectedArray2DCells::row_count)
                )),
            );
        }
        Ok(values)
    }

    pub(super) fn fill_array_column_rows_2d_channel_range_typed_now_with_session(
        source: &LazyRowsSource,
        column: &str,
        row_indices: &[usize],
        channel_start: usize,
        channel_count: usize,
        destination: SelectedArray2DCellsMut<'_>,
        session: &mut crate::storage::TileReadSession,
    ) -> Result<Option<SelectedArray2DShape>, TableError> {
        let storage = CompositeStorage;
        let read_metadata = source.read_metadata()?;
        storage
            .fill_array_column_rows_2d_channel_range_typed_from_plain_with_session(
                &source.path,
                &read_metadata.table_dat,
                &read_metadata.tiled,
                column,
                row_indices,
                channel_start,
                channel_count,
                destination,
                session,
            )
            .map_err(|err| {
                TableError::Storage(format!(
                    "failed to fill typed selected channel range for array column '{column}' from table {}: {err}",
                    source.path.display()
                ))
            })
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn fill_array_column_rows_2d_channel_range_slice_now_with_session(
        source: &LazyRowsSource,
        column: &str,
        row_indices: &[usize],
        channel_start: usize,
        channel_count: usize,
        destination: crate::storage::RowChannelSliceMut<'_>,
        session: &mut crate::storage::TileReadSession,
    ) -> Result<Option<SelectedArray2DShape>, TableError> {
        let storage = CompositeStorage;
        let read_metadata = source.read_metadata()?;
        storage
            .fill_array_column_rows_2d_channel_range_slice_from_plain_with_session(
                &source.path,
                &read_metadata.table_dat,
                &read_metadata.tiled,
                column,
                row_indices,
                channel_start,
                channel_count,
                destination,
                session,
            )
            .map_err(|err| {
                TableError::Storage(format!(
                    "failed to fill typed selected channel slice for array column '{column}' from table {}: {err}",
                    source.path.display()
                ))
            })
    }

    pub(super) fn load_array_column_rows_1d_typed_now(
        source: &LazyRowsSource,
        column: &str,
        row_indices: &[usize],
    ) -> Result<SelectedArray1DCells, TableError> {
        let mut profiler = StorageProfiler::start(format!(
            "table_impl::load_array_column_rows_1d_typed_now path={} column={column}",
            source.path.display()
        ));
        let storage = CompositeStorage;
        let read_metadata = source.read_metadata()?;
        let values = storage
            .load_array_column_rows_1d_typed_from_plain(
                &source.path,
                &read_metadata.table_dat,
                &read_metadata.tiled,
                column,
                row_indices,
            )
            .map_err(|err| {
                TableError::Storage(format!(
                    "failed to load typed selected 1-D rows for array column '{column}' from table {}: {err}",
                    source.path.display()
                ))
            })?;
        if let Some(profiler) = profiler.as_mut() {
            profiler.mark_with_detail(
                "storage_load_complete",
                Some(format!(
                    "row_count_hint={} requested_rows={} values={}",
                    source.row_count_hint,
                    row_indices.len(),
                    values.row_count()
                )),
            );
        }
        Ok(values)
    }

    pub(super) fn fill_array_column_rows_1d_typed_now_with_session(
        source: &LazyRowsSource,
        column: &str,
        row_indices: &[usize],
        destination: SelectedArray1DCellsMut<'_>,
        session: &mut crate::storage::TileReadSession,
    ) -> Result<SelectedArray1DShape, TableError> {
        let storage = CompositeStorage;
        let read_metadata = source.read_metadata()?;
        storage
            .fill_array_column_rows_1d_typed_from_plain_with_session(
                &source.path,
                &read_metadata.table_dat,
                &read_metadata.tiled,
                column,
                row_indices,
                destination,
                session,
            )
            .map_err(|err| {
                TableError::Storage(format!(
                    "failed to fill typed selected 1-D rows for array column '{column}' from table {}: {err}",
                    source.path.display()
                ))
            })
    }

    pub(super) fn load_scalar_column_rows_now(
        source: &LazyRowsSource,
        column: &str,
        row_indices: &[usize],
        preserve_ism_defaults: bool,
    ) -> Result<Vec<Option<ScalarValue>>, TableError> {
        let mut profiler = StorageProfiler::start(format!(
            "table_impl::load_scalar_column_rows_now path={} column={column}",
            source.path.display()
        ));
        let storage = CompositeStorage;
        let values = match source.read_metadata.get() {
            Some(metadata) => storage.load_plain_scalar_column_rows_in_layout(
                &source.path,
                &metadata.table_dat,
                column,
                row_indices,
                Some(source.row_count_hint as u64),
                preserve_ism_defaults,
            ),
            None => storage.load_scalar_column_rows_in_layout(
                &source.path,
                column,
                row_indices,
                Some(source.row_count_hint as u64),
                preserve_ism_defaults,
            ),
        }
        .map_err(|err| {
            TableError::Storage(format!(
                "failed to load selected rows for scalar column '{column}' from table {}: {err}",
                source.path.display()
            ))
        })?;
        if let Some(profiler) = profiler.as_mut() {
            profiler.mark_with_detail(
                "storage_load_complete",
                Some(format!(
                    "row_count_hint={} requested_rows={} values={}",
                    source.row_count_hint,
                    row_indices.len(),
                    values.len()
                )),
            );
        }
        Ok(values)
    }

    /// Lays over freshly loaded rows the cells written while the table was
    /// read lazily: those of the scalar columns read so far (a write updates
    /// a warm scalar column in place) and the sparse ones written to the rest.
    /// The disk has not these writes, so the rows loaded from it would lose
    /// them; and a cell written is defined, whatever the disk had.
    pub(super) fn overlay_lazy_writes(&self, loaded: &mut LoadedRows) {
        if self.generation() == 0 {
            return;
        }
        let mut defined = |column: &str, row_index: usize| {
            if let Some(undefined) = loaded.undefined_cells.get_mut(row_index) {
                undefined.remove(column);
            }
        };
        for (column, cached) in &self.loaded_scalar_columns {
            if let Some(values) = cached.get() {
                apply_prepared_scalar_column(&mut loaded.rows, column, values);
                for (row_index, value) in values.iter().enumerate() {
                    if value.is_some() {
                        defined(column, row_index);
                    }
                }
            }
        }
        for (column, overrides) in &self.pending_scalar_cells.by_column {
            if self.has_loaded_scalar_column(column) {
                continue;
            }
            apply_prepared_scalar_overrides(&mut loaded.rows, column, overrides);
            for row_index in overrides.keys() {
                defined(column, *row_index);
            }
        }
        for (column, overrides) in &self.pending_array_cells.by_column {
            apply_prepared_array_overrides(&mut loaded.rows, column, overrides);
            for (row_index, _) in &overrides.rows {
                defined(column, *row_index);
            }
        }
    }

    pub(super) fn ensure_loaded(&self) -> Result<&LoadedRows, TableError> {
        if let Some(loaded) = self.loaded_rows.get() {
            return Ok(loaded);
        }
        let mut loaded = match &self.lazy_rows {
            Some(source) => Self::load_rows_now(source)?,
            None => LoadedRows {
                rows: Vec::new(),
                undefined_cells: Vec::new(),
            },
        };
        self.overlay_lazy_writes(&mut loaded);
        let _ = self.loaded_rows.set(loaded);
        Ok(self
            .loaded_rows
            .get()
            .expect("row store initialized before shared access"))
    }

    pub(super) fn ensure_loaded_mut(&mut self) -> Result<&mut LoadedRows, TableError> {
        if self.loaded_rows.get().is_none() {
            let mut loaded = match &self.lazy_rows {
                Some(source) => Self::load_rows_now(source)?,
                None => LoadedRows {
                    rows: Vec::new(),
                    undefined_cells: Vec::new(),
                },
            };
            self.overlay_lazy_writes(&mut loaded);
            self.loaded_rows
                .set(loaded)
                .expect("initialize mutable row store");
        }
        // Both row initialization paths already overlaid the latest scalar and
        // array writes. Clear sparse pending maps now that `loaded_rows` owns
        // all cell values.
        self.pending_array_cells.by_column.clear();
        self.pending_scalar_cells.by_column.clear();
        Ok(self
            .loaded_rows
            .get_mut()
            .expect("row store initialized before mutable access"))
    }
}

impl TableImpl {
    pub(crate) fn scalar_cell(
        &self,
        row_index: usize,
        column: &str,
    ) -> Result<LazyScalarLookup<'_>, TableError> {
        if let Some(loaded) = self.loaded_rows.get() {
            let Some(row) = loaded.rows.get(row_index) else {
                return Ok(LazyScalarLookup::Missing);
            };
            return Ok(match row.get(column) {
                Some(Value::Scalar(scalar)) => LazyScalarLookup::Hit(scalar),
                Some(_) => LazyScalarLookup::Unknown,
                None => LazyScalarLookup::Missing,
            });
        }

        let Some(source) = &self.lazy_rows else {
            return Ok(LazyScalarLookup::Unknown);
        };

        let cached_column = self.loaded_scalar_columns.get(column);
        if let Some(values) = cached_column.and_then(OnceLock::get) {
            return match values.get(row_index) {
                Some(Some(value)) => Ok(LazyScalarLookup::Hit(value)),
                Some(None) | None => Ok(LazyScalarLookup::Missing),
            };
        }
        if let Some(overrides) = self.pending_scalar_cells.by_column.get(column)
            && let Some(value) = overrides.get(&row_index)
        {
            return Ok(LazyScalarLookup::Hit(value));
        }
        if self.is_unpersisted_added_column(column) {
            return Ok(LazyScalarLookup::Missing);
        }

        let Some(cached_column) = cached_column else {
            return Ok(LazyScalarLookup::Unknown);
        };
        let loaded = self.load_scalar_column_now(source, column)?;
        let _ = cached_column.set(loaded);
        match cached_column
            .get()
            .expect("scalar column initialized before shared access")
            .get(row_index)
        {
            Some(Some(value)) => Ok(LazyScalarLookup::Hit(value)),
            Some(None) | None => Ok(LazyScalarLookup::Missing),
        }
    }

    // Borrow warm keys, including any edits. Keep small fixed-width keys
    // warm for repeated passes over short tables, but don't pin a second
    // full set of large keys if the caller subsequently reads all rows.
    pub(crate) fn scalar_column_view(
        &self,
        column: &str,
    ) -> Result<Option<ScalarColumnView<'_>>, TableError> {
        if self.loaded_rows.get().is_some() {
            return Ok(None);
        }
        let (Some(source), Some(cache)) = (&self.lazy_rows, self.loaded_scalar_columns.get(column))
        else {
            return Ok(None);
        };
        if let Some(values) = cache.get() {
            return Ok(Some(ScalarColumnView::Borrowed(values)));
        }
        if self.is_unpersisted_added_column(column) {
            return Ok(Some(ScalarColumnView::Owned(
                self.unpersisted_scalar_column_values(column),
            )));
        }
        let values = self.load_scalar_column_now(source, column)?;
        const CACHE_BYTES_PER_KEY: usize = 4096;
        if size_of_val(values.as_slice()) <= CACHE_BYTES_PER_KEY
            && !values
                .iter()
                .any(|v| matches!(v, Some(ScalarValue::String(_))))
        {
            return Ok(Some(ScalarColumnView::Borrowed(
                cache.get_or_init(|| values),
            )));
        }
        Ok(Some(ScalarColumnView::Owned(values)))
    }

    pub(crate) fn scalar_column_values(
        &self,
        column: &str,
    ) -> Result<Option<&[Option<ScalarValue>]>, TableError> {
        if self.loaded_rows.get().is_some() {
            return Ok(None);
        }

        let Some(source) = &self.lazy_rows else {
            return Ok(None);
        };
        if self.is_unpersisted_added_column(column) {
            return Ok(None);
        }

        let Some(cached_column) = self.loaded_scalar_columns.get(column) else {
            return Ok(None);
        };
        if cached_column.get().is_none() {
            let loaded = self.load_scalar_column_now(source, column)?;
            let _ = cached_column.set(loaded);
        }

        Ok(cached_column.get().map(|values| values.as_slice()))
    }

    pub(crate) fn scalar_cells_owned(
        &self,
        column: &str,
    ) -> Result<Option<Vec<Option<ScalarValue>>>, TableError> {
        if let Some(loaded) = self.loaded_rows.get() {
            let values = loaded
                .rows
                .iter()
                .map(|row| match row.get(column) {
                    Some(Value::Scalar(scalar)) => Some(scalar.clone()),
                    _ => None,
                })
                .collect();
            return Ok(Some(values));
        }

        if let Some(cached_column) = self.loaded_scalar_columns.get(column)
            && let Some(values) = cached_column.get()
        {
            return Ok(Some(values.clone()));
        }

        let Some(source) = &self.lazy_rows else {
            return Ok(None);
        };
        if self.is_unpersisted_added_column(column) {
            return Ok(Some(self.unpersisted_scalar_column_values(column)));
        }

        let values = self.load_scalar_column_now(source, column)?;
        if let Some(cached_column) = self.loaded_scalar_columns.get(column)
            && cached_column.get().is_none()
        {
            let _ = cached_column.set(values.clone());
        }
        Ok(Some(values))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use casa_core::{PrimitiveType, RecordField, RecordValue, ScalarValue, Value};

    use crate::{
        ColumnOptions, ColumnSchema, DataManagerKind, Table, TableOptions, TableSchema,
        table_impl::{LazyScalarLookup, TableImpl},
    };

    #[test]
    fn scalar_column_view_returns_none_after_rows_materialized() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("view_loaded");
        let schema =
            TableSchema::new(vec![ColumnSchema::scalar("id", PrimitiveType::Int32)]).unwrap();
        let mut src = Table::with_schema(schema.clone());
        for id in [10, 20] {
            src.add_row(RecordValue::new(vec![RecordField::new(
                "id",
                Value::Scalar(ScalarValue::Int32(id)),
            )]))
            .unwrap();
        }
        src.save(TableOptions::new(&path).with_data_manager(DataManagerKind::StandardStMan))
            .unwrap();

        let mut inner = TableImpl::with_lazy_rows_keywords_and_schema(
            2,
            RecordValue::default(),
            HashMap::new(),
            Some(schema),
            path,
            None,
        );
        assert!(inner.scalar_column_view("id").unwrap().is_some());
        let row = inner.editable_cell_row(0, "id").unwrap();
        row.upsert("id".to_string(), Value::Scalar(ScalarValue::Int32(99)));
        assert!(inner.scalar_column_view("id").unwrap().is_none());
    }

    #[test]
    fn unpersisted_added_scalar_column_reads_lazily() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("added_scalar");
        let schema =
            TableSchema::new(vec![ColumnSchema::scalar("id", PrimitiveType::Int32)]).unwrap();
        let mut src = Table::with_schema(schema.clone());
        for id in [1, 2] {
            src.add_row(RecordValue::new(vec![RecordField::new(
                "id",
                Value::Scalar(ScalarValue::Int32(id)),
            )]))
            .unwrap();
        }
        src.save(TableOptions::new(&path).with_data_manager(DataManagerKind::StandardStMan))
            .unwrap();

        let mut inner = TableImpl::with_lazy_rows_keywords_and_schema(
            2,
            RecordValue::default(),
            HashMap::new(),
            Some(schema.clone()),
            path,
            None,
        );
        inner.track_dirty_changes();
        let mut extended = schema;
        extended
            .add_column(
                ColumnSchema::scalar("opt", PrimitiveType::Int32)
                    .with_options(ColumnOptions {
                        undefined: true,
                        ..ColumnOptions::default()
                    })
                    .unwrap(),
            )
            .unwrap();
        inner.install_added_column(extended, "opt", None).unwrap();
        assert!(
            inner
                .set_cached_scalar_cell(1, "opt", ScalarValue::Int32(77))
                .unwrap()
                .is_none()
        );
        assert!(matches!(
            inner.scalar_cell(0, "opt").unwrap(),
            LazyScalarLookup::Missing
        ));
        assert!(matches!(
            inner.scalar_cell(1, "opt").unwrap(),
            LazyScalarLookup::Hit(ScalarValue::Int32(77))
        ));
        assert_eq!(
            inner.scalar_cells_owned("opt").unwrap(),
            Some(vec![None, Some(ScalarValue::Int32(77))])
        );
        assert_eq!(
            inner.scalar_column_view("opt").unwrap().as_deref(),
            Some(&[None, Some(ScalarValue::Int32(77))][..])
        );
        assert!(inner.scalar_column_values("opt").unwrap().is_none());
        assert!(!inner.has_loaded_rows());
    }

    #[test]
    fn concurrent_ensure_loaded_does_not_panic() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("concurrent_rows");
        let schema =
            TableSchema::new(vec![ColumnSchema::scalar("id", PrimitiveType::Int32)]).unwrap();
        let mut src = Table::with_schema(schema);
        for id in 0..8 {
            src.add_row(RecordValue::new(vec![RecordField::new(
                "id",
                Value::Scalar(ScalarValue::Int32(id)),
            )]))
            .unwrap();
        }
        src.save(TableOptions::new(&path).with_data_manager(DataManagerKind::StandardStMan))
            .unwrap();

        let table = Table::open(TableOptions::new(&path)).unwrap();
        std::thread::scope(|scope| {
            let handles: Vec<_> = (0..4)
                .map(|_| scope.spawn(|| table.rows().unwrap().len()))
                .collect();
            for handle in handles {
                assert_eq!(handle.join().unwrap(), 8);
            }
        });
    }
}
