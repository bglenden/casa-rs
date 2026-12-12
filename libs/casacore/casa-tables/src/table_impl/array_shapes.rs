// SPDX-License-Identifier: LGPL-3.0-or-later
//! Metadata-only array inspections do not populate numerical row caches.
use super::*;
use crate::storage::StorageError;

impl TableImpl {
    pub(crate) fn array_batch_read_buffer_bytes(&self, column: &str) -> Result<usize, TableError> {
        let Some(source) = &self.lazy_rows else {
            return Ok(0);
        };
        let Some(metadata) = source.try_read_plain_metadata()? else {
            return Ok(0);
        };
        CompositeStorage
            .plain_array_batch_read_buffer_bytes(metadata, column)
            .map_err(TableError::from)
    }

    /// Prefer the current cell, then retained storage headers. Unsupported
    /// managers and expressions leave the ordinary value lookup in charge.
    pub(crate) fn try_retained_array_shape(
        &self,
        row: usize,
        column: &str,
        computed: Option<bool>,
    ) -> Result<Option<Option<Vec<usize>>>, TableError> {
        if self.loaded_rows.get().is_some() || self.rows_reshaped() {
            return Ok(None);
        }
        if let Some(value) = self
            .pending_array_cells
            .by_column
            .get(column)
            .and_then(|edits| edits.get(row))
        {
            return Ok(Some(Some(value.shape().to_vec())));
        }
        if computed.unwrap_or(true)
            && (!self.pending_array_cells.by_column.is_empty()
                || !self.pending_scalar_cells.by_column.is_empty())
        {
            // Any of the changed columns could feed a computed expression.
            return Ok(None);
        }
        if let Some(cell) = self
            .loaded_array_columns
            .get(column)
            .and_then(OnceLock::get)
            .and_then(|cells| cells.get(row))
            .or_else(|| {
                self.buffered_array_cells
                    .get(column)?
                    .get()?
                    .get(row)?
                    .get()
            })
        {
            return Ok(Some(cell.as_ref().map(|value| value.shape().to_vec())));
        }
        let Some(source) = &self.lazy_rows else {
            return Ok(None);
        };
        let result = match source.read_metadata.get() {
            Some(metadata) if computed.is_some() => CompositeStorage
                .plain_array_cell_shapes_uncached(&source.path, metadata, column, &[row])
                .map(Some),
            Some(_) => return Ok(None), // The column has no persisted binding.
            None => CompositeStorage.load_array_shapes_for_projection(&source.path, column, &[row]),
        };
        match result {
            Ok(shapes) => Ok(shapes.and_then(|mut shapes| shapes.pop())),
            Err(
                StorageError::ArrayShapeUnavailable(_) | StorageError::UnsupportedDataManager(_),
            ) => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    pub(crate) fn can_probe_persisted_expression(&self) -> bool {
        self.loaded_rows.get().is_none()
            && !self.rows_reshaped()
            && self.pending_array_cells.by_column.is_empty()
            && self.pending_scalar_cells.by_column.is_empty()
    }

    fn metadata_source(&self, column: &str) -> Result<&LazyRowsSource, TableError> {
        if self.loaded_rows.get().is_some() || self.lazy_rows.is_none() {
            return Err(TableError::Storage(format!(
                "{column} metadata-only inspection requires a lazy disk-backed table"
            )));
        }
        if self.pending_array_cells.by_column.contains_key(column) {
            return Err(TableError::Storage(format!(
                "{column} metadata-only inspection does not support pending array-cell overrides"
            )));
        }
        Ok(self
            .lazy_rows
            .as_ref()
            .expect("lazy source checked before metadata inspection"))
    }

    pub(crate) fn retained_plain_table_dat(&self) -> Option<&TableDatContents> {
        self.lazy_rows
            .as_ref()?
            .read_metadata
            .get()
            .map(|data| &data.table_dat)
    }

    pub(crate) fn retained_read_metadata(
        &self,
    ) -> Result<Option<&RetainedTableReadMetadata>, TableError> {
        let Some(source) = &self.lazy_rows else {
            return Ok(None);
        };
        source.try_read_plain_metadata()
    }

    pub(crate) fn invalidate_cached_array_column(&mut self, column: &str) {
        if let Some(values) = self.loaded_array_columns.get_mut(column) {
            *values = OnceLock::new();
        }
        if let Some(values) = self.buffered_array_cells.get_mut(column) {
            *values = OnceLock::new();
        }
    }

    pub(crate) fn checked_array_workspace_bytes(&self, column: &str) -> Result<usize, TableError> {
        let source = self.metadata_source(column)?;
        CompositeStorage
            .checked_array_workspace_bytes(&source.path, source.plain_table_dat()?, column)
            .map_err(TableError::from)
    }

    pub(crate) fn standard_array_write_workspace_bytes(
        &self,
        column: &str,
        selected_rows: usize,
    ) -> Result<Option<usize>, TableError> {
        let source = self.metadata_source(column)?;
        CompositeStorage
            .standard_array_write_workspace_bytes(
                &source.path,
                source.plain_table_dat()?,
                column,
                selected_rows,
            )
            .map_err(TableError::from)
    }

    pub(crate) fn standard_string_bucket_bytes(&self, column: &str) -> Option<usize> {
        let source = self.lazy_rows.as_ref()?;
        let table_dat = source.read_metadata.get().map(|data| &data.table_dat)?;
        CompositeStorage.standard_string_bucket_bytes(&source.path, table_dat, column)
    }

    pub(crate) fn checked_array_cells_with_shape(
        &self,
        column: &str,
        rows: &[usize],
        shape: &[usize],
    ) -> Result<Vec<Option<ArrayValue>>, TableError> {
        let source = self.metadata_source(column)?;
        if self.rows_reshaped() {
            return Err(TableError::Storage(
                "shape-checked array reads require unchanged rows".into(),
            ));
        }
        CompositeStorage
            .checked_array_cells_with_shape(
                &source.path,
                source.plain_table_dat()?,
                column,
                rows,
                shape,
            )
            .map_err(TableError::from)
    }

    pub(crate) fn array_cell_is_defined_uncached(
        &self,
        row: usize,
        column: &str,
    ) -> Result<bool, TableError> {
        let source = self.metadata_source(column)?;
        if self.rows_reshaped() || source.read_metadata.get().is_none() {
            return Ok(self
                .disk_array_cell_shapes(source, column, &[row])?
                .pop()
                .flatten()
                .is_some());
        }
        let metadata = source.read_metadata()?;
        CompositeStorage
            .plain_array_cell_is_defined_uncached(&source.path, metadata, column, row)
            .map_err(|error| {
                TableError::Storage(format!(
                    "failed to inspect {column} cell {row} in table {}: {error}",
                    source.path.display()
                ))
            })
    }

    pub(crate) fn array_cell_shapes_uncached(
        &self,
        column: &str,
        rows: &[usize],
    ) -> Result<Vec<Option<Vec<usize>>>, TableError> {
        let source = self.metadata_source(column)?;
        self.disk_array_cell_shapes(source, column, rows)
    }

    pub(crate) fn array_cell_has_content_uncached(
        &self,
        row: usize,
        column: &str,
    ) -> Result<bool, TableError> {
        let nonempty = |shape: &[usize]| !shape.is_empty() && !shape.contains(&0);
        if let Some(loaded) = self.loaded_rows.get() {
            return Ok(matches!(
                loaded.rows.get(row).and_then(|row| row.get(column)),
                Some(Value::Array(array)) if nonempty(array.shape())
            ));
        }
        if let Some(value) = self
            .pending_array_cells
            .by_column
            .get(column)
            .and_then(|edits| edits.get(row))
        {
            return Ok(nonempty(value.shape()));
        }
        let source = self.lazy_rows.as_ref().ok_or_else(|| {
            TableError::Storage(format!("{column} has no resident rows or metadata source"))
        })?;
        let shapes = self.disk_array_cell_shapes(source, column, &[row])?;
        Ok(shapes
            .first()
            .and_then(Option::as_deref)
            .is_some_and(nonempty))
    }

    fn disk_array_cell_shapes(
        &self,
        source: &LazyRowsSource,
        column: &str,
        rows: &[usize],
    ) -> Result<Vec<Option<Vec<usize>>>, TableError> {
        let report = |error| match error {
            StorageError::ArrayShapeUnavailable(manager) => {
                TableError::ArrayShapeUnavailable { manager }
            }
            _ => TableError::Storage(format!(
                "failed to inspect {column} shapes in table {}: {error}",
                source.path.display()
            )),
        };
        if self.rows_reshaped.load(Ordering::Relaxed) {
            return Err(TableError::Storage(
                "metadata-only shapes do not support changed row registration".to_string(),
            ));
        }
        if source.read_metadata.get().is_none()
            && let Some(shapes) = CompositeStorage
                .load_array_shapes_for_projection(&source.path, column, rows)
                .map_err(report)?
        {
            return Ok(shapes);
        }
        let metadata = source.read_metadata()?;
        CompositeStorage
            .plain_array_cell_shapes_uncached(&source.path, metadata, column, rows)
            .map_err(report)
    }
}
