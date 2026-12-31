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
        if self.is_unpersisted_added_column(column) {
            return Ok(Some(None));
        }
        if computed.unwrap_or(true)
            && (self.has_any_pending_array_cells() || self.has_unpersisted_scalar_edits())
        {
            // Any of the changed columns could feed a computed expression.
            return Ok(None);
        }
        if let Some(cell) = self
            .buffered_array_cells
            .get(column)
            .and_then(OnceLock::get)
            .and_then(|cells| cells.get(row))
            .and_then(OnceLock::get)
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
            && !self.has_any_pending_array_cells()
            && !self.has_unpersisted_scalar_edits()
    }

    fn metadata_source(&self, column: &str) -> Result<&LazyRowsSource, TableError> {
        if self.loaded_rows.get().is_some() || self.lazy_rows.is_none() {
            return Err(TableError::Storage(format!(
                "{column} metadata-only inspection requires a lazy disk-backed table"
            )));
        }
        if self.has_pending_array_cells(column) {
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
            if loaded
                .undefined_cells
                .get(row)
                .is_some_and(|undefined| undefined.contains(column))
            {
                return Ok(false);
            }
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
        if self.is_unpersisted_added_column(column) {
            return Ok(false);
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

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use casa_core::{ArrayValue, PrimitiveType, RecordField, RecordValue, ScalarValue, Value};
    use ndarray::ArrayD;

    use crate::{
        ColumnSchema, DataManagerKind, Table, TableOptions, TableSchema,
        storage::{RetainedTableReadMetadata, table_control},
        table_impl::TableImpl,
    };

    #[test]
    fn warm_scalar_edit_invalidates_computed_shape_and_expression_probe() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("computed_warm_scalar");
        let schema = TableSchema::new(vec![
            ColumnSchema::scalar("WIDTH", PrimitiveType::Int32),
            ColumnSchema::array_variable("DATA", PrimitiveType::Float32, Some(2)),
        ])
        .unwrap();
        let mut table = Table::with_schema(schema);
        table
            .add_row(RecordValue::new(vec![
                RecordField::new("WIDTH", Value::Scalar(ScalarValue::Int32(4))),
                RecordField::new(
                    "DATA",
                    Value::Array(ArrayValue::Float32(
                        ArrayD::from_shape_vec(vec![2, 6], vec![1.0; 12]).unwrap(),
                    )),
                ),
            ]))
            .unwrap();
        table
            .add_column(
                ColumnSchema::array_variable("derived", PrimitiveType::Float32, Some(2)),
                None,
            )
            .unwrap();
        table
            .bind_taql_column("derived", "array(1.0, 2, WIDTH * 2)")
            .unwrap();
        table
            .save(TableOptions::new(&path).with_data_manager(DataManagerKind::StandardStMan))
            .unwrap();

        let reopened_schema = Table::open(TableOptions::new(&path))
            .unwrap()
            .schema()
            .cloned()
            .unwrap();
        let table_dat = table_control::read_table_dat(&path.join("table.dat")).unwrap();
        let retained = RetainedTableReadMetadata::open(&path, table_dat).unwrap();
        let mut inner = TableImpl::with_lazy_rows_keywords_and_schema(
            1,
            RecordValue::default(),
            HashMap::new(),
            Some(reopened_schema),
            path.clone(),
            Some(retained),
        );
        inner.track_dirty_changes();

        assert!(inner.can_probe_persisted_expression());
        assert_eq!(
            inner
                .try_retained_array_shape(0, "derived", Some(true))
                .unwrap(),
            Some(Some(vec![2, 8]))
        );

        // Warm WIDTH, verify read-only warm cache keeps probes valid.
        let _ = inner.scalar_cell(0, "WIDTH").unwrap();
        assert!(inner.has_loaded_scalar_column("WIDTH"));
        assert!(inner.can_probe_persisted_expression());

        // Edit WIDTH in-place inside loaded_scalar_columns (pending_scalar_cells stays empty).
        assert!(
            inner
                .set_cached_scalar_cell(0, "WIDTH", ScalarValue::Int32(2))
                .unwrap()
                .is_none()
        );
        assert!(!inner.has_pending_scalar_cells("WIDTH"));
        assert!(!inner.can_probe_persisted_expression());
        assert_eq!(
            inner
                .try_retained_array_shape(0, "derived", Some(true))
                .unwrap(),
            None
        );
    }

    #[test]
    fn reserve_and_unpersisted_added_column_work_with_shape_probes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("shape_reserve");
        let schema = TableSchema::new(vec![ColumnSchema::array_variable(
            "vis",
            PrimitiveType::Float32,
            Some(2),
        )])
        .unwrap();
        let mut src = Table::with_schema(schema);
        for _ in 0..2 {
            src.add_row(RecordValue::new(vec![RecordField::new(
                "vis",
                Value::Array(ArrayValue::Float32(
                    ArrayD::from_shape_vec(vec![2, 3], vec![1.0; 6]).unwrap(),
                )),
            )]))
            .unwrap();
        }
        src.save(TableOptions::new(&path).with_data_manager(DataManagerKind::TiledShapeStMan))
            .unwrap();

        let mut table = Table::open(TableOptions::new(&path)).unwrap();
        table.reserve_array_cell_updates("vis", 0);
        table.reserve_array_cell_updates("vis", 8);
        assert_eq!(
            table
                .column_accessor("vis")
                .unwrap()
                .array_shapes_uncached(&[0])
                .unwrap(),
            vec![Some(vec![2, 3])]
        );
        assert!(
            table
                .column_accessor("vis")
                .unwrap()
                .array_cell_is_defined_uncached(0)
                .unwrap()
        );

        table
            .add_column(
                ColumnSchema::array_variable("extra", PrimitiveType::Float32, Some(1)),
                None,
            )
            .unwrap();
        let arr = ArrayValue::Float32(ArrayD::from_shape_vec(vec![2], vec![5.0, 6.0]).unwrap());
        {
            let mut row = table.row_accessor_mut().prepare(&["extra"]).unwrap();
            row.seek(1).unwrap();
            row.set_value_at(0, Value::Array(arr)).unwrap();
            row.flush().unwrap();
        }
        assert_eq!(table.array_shape(0, "extra").unwrap(), None);
        assert_eq!(table.array_shape(1, "extra").unwrap(), Some(vec![2]));
        assert!(
            !table
                .column_accessor("extra")
                .unwrap()
                .array_cell_has_content_uncached(0)
                .unwrap()
        );
        assert!(
            table
                .column_accessor("extra")
                .unwrap()
                .array_cell_has_content_uncached(1)
                .unwrap()
        );
        assert!(table.retained_cell_cache_bytes().is_some());
    }
}
