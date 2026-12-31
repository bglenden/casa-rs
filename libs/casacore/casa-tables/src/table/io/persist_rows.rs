// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

/// Payload source when cloning a single-column tiled manager.
pub(crate) enum CloneTiledPayload<'a> {
    CopySource,
    FillComplex32(crate::TiledComplex32Fill<'a>),
}

/// Payload source when directly patching whole 2-D `Complex32` tiled rows.
pub(crate) enum TiledComplex32RowFill<'a> {
    Slice(&'a [casa_core::Complex32]),
    Constant(casa_core::Complex32),
}

/// Retire edited managers after publication or a partial write failure.
pub(super) struct TileManagerInvalidation<'a> {
    pub(super) table: &'a Path,
    pub(super) managers: &'a [crate::storage::DataManagerInfo],
}

impl Drop for TileManagerInvalidation<'_> {
    fn drop(&mut self) {
        crate::storage::tiled_stman::advance_table_cache_write_generation(self.table);
        for manager in self.managers {
            crate::storage::tiled_stman::invalidate_shared_tile_cache_for_manager(
                self.table,
                manager.seq_nr,
            );
        }
    }
}

impl<'a> TableWritePlan<'a> {
    /// Use the caller's verified write guard for saves through this plan.
    /// The guard must cover the destination.
    #[doc(hidden)]
    pub fn using_write_lock(mut self, lock: Option<&'a crate::TableWriteLock>) -> Self {
        self.write_lock = lock;
        self
    }

    /// Validate the complete table and save it to `options.path()`.
    pub fn save(&mut self, options: TableOptions) -> Result<(), TableError> {
        let path = options.path.clone();
        self.table.save_with_write_lock(options, self.write_lock)?;
        self.table.refresh_dm_metadata_if_own(&path)
    }

    /// Validate the table and per-column bindings, then save it.
    pub fn save_with_bindings(
        &mut self,
        options: TableOptions,
        bindings: &std::collections::HashMap<String, ColumnBinding>,
    ) -> Result<(), TableError> {
        self.validate_bindings(bindings)?;
        let path = options.path.clone();
        self.table
            .persist_with_bindings(options, bindings, self.write_lock)?;
        self.table.refresh_dm_metadata_if_own(&path)
    }

    /// Validate bindings and column overrides, then save without materializing
    /// deferred override columns into row records.
    pub fn save_with_column_overrides(
        &mut self,
        options: TableOptions,
        bindings: &std::collections::HashMap<String, ColumnBinding>,
        overrides: &ColumnOverrides,
    ) -> Result<(), TableError> {
        self.table.require_full_save_destination(&options.path)?;
        self.validate_bindings(bindings)?;
        let _ = overrides.effective_row_count(self.table.row_count())?;
        if let Some(schema) = self.table.schema() {
            for (column, override_value) in overrides.iter() {
                let schema_column =
                    schema
                        .column(column)
                        .ok_or_else(|| TableError::SchemaColumnUnknown {
                            column: column.clone(),
                        })?;
                match override_value {
                    ColumnOverride::Values(values) => {
                        for (row_index, value) in values.iter().enumerate() {
                            super::super::columns::validate_cell_against_schema_column(
                                row_index,
                                schema_column,
                                value.as_ref(),
                            )?;
                        }
                    }
                    ColumnOverride::GeneratedScalar(column) => {
                        if let Some(runs) = column.scalar_runs() {
                            for run in runs {
                                if let Some(value) = run.value() {
                                    super::super::columns::validate_cell_against_schema_column(
                                        run.start_row(),
                                        schema_column,
                                        Some(&Value::Scalar(value.clone())),
                                    )?;
                                }
                            }
                        }
                    }
                    ColumnOverride::GeneratedArray(column) => {
                        for run in column.array_runs().unwrap_or_default() {
                            if let Some(value) = run.cell() {
                                super::super::columns::validate_cell_against_schema_column(
                                    run.start_row(),
                                    schema_column,
                                    Some(value),
                                )?;
                            }
                        }
                    }
                    ColumnOverride::StreamedScalar(_) | ColumnOverride::Deferred => {}
                }
            }
        }
        let path = options.path.clone();
        self.table.persist_with_bindings_and_column_overrides(
            options,
            bindings,
            overrides,
            self.write_lock,
        )?;
        self.table.refresh_dm_metadata_if_own(&path)
    }

    fn validate_bindings(
        &self,
        bindings: &std::collections::HashMap<String, ColumnBinding>,
    ) -> Result<(), TableError> {
        for (column, binding) in bindings {
            self.table.require_column(column)?;
            if binding
                .tile_shape
                .as_ref()
                .is_some_and(|shape| shape.is_empty() || shape.contains(&0))
            {
                return Err(TableError::Storage(format!(
                    "binding for column \"{column}\" has an invalid tile shape"
                )));
            }
        }
        Ok(())
    }
}
impl<'a> TablePatch<'a> {
    /// Use a write guard covering the patched table.
    #[doc(hidden)]
    pub fn using_write_lock(mut self, lock: Option<&'a crate::TableWriteLock>) -> Self {
        self.write_lock = lock;
        self
    }

    /// Cap coalesced tiled-write runs to at most `max_run_bytes` (treating `0` as the default).
    #[doc(hidden)]
    pub fn with_max_run_bytes(mut self, max_run_bytes: usize) -> Self {
        self.max_run_bytes = if max_run_bytes == 0 {
            crate::storage::tiled_stman::MAX_COALESCED_RUN_BYTES
        } else {
            max_run_bytes
        };
        self
    }

    /// Replace a cell in an existing row.
    pub fn set_cell(&mut self, row: usize, column: &str, value: Value) -> Result<(), TableError> {
        self.table.set_cell(row, column, value)
    }

    /// Add a column without changing the row sequence.
    pub fn add_column(
        &mut self,
        column: ColumnSchema,
        default: Option<Value>,
    ) -> Result<(), TableError> {
        self.table.add_column(column, default)
    }
    /// Install a newly added tiled column by cloning an existing single-column
    /// tiled manager.
    pub fn add_tiled_column_clone(
        &mut self,
        source_column: &str,
        target_column: &str,
        target_data_manager_name: &str,
    ) -> Result<(), TableError> {
        self.table.persist_added_tiled_column_clone_in_place(
            source_column,
            target_column,
            target_data_manager_name,
            CloneTiledPayload::CopySource,
            self.write_lock,
        )
    }

    /// Install a newly added single-column `Complex32` tiled column from an
    /// existing source column's layout while writing a deterministic
    /// per-row correlation pattern directly into the new `.tsm` files.
    #[doc(hidden)]
    pub fn add_tiled_column_clone_complex32_filled(
        &mut self,
        source_column: &str,
        target_column: &str,
        target_data_manager_name: &str,
        fill: crate::TiledComplex32Fill<'_>,
    ) -> Result<(), TableError> {
        self.table.persist_added_tiled_column_clone_in_place(
            source_column,
            target_column,
            target_data_manager_name,
            CloneTiledPayload::FillComplex32(fill),
            self.write_lock,
        )
    }

    /// Stage a newly added tiled column with same-sized sparse `.tsm` files
    /// without publishing it in `table.dat` until the caller commits.
    #[doc(hidden)]
    pub fn stage_tiled_column_clone_sparse(
        &mut self,
        source_column: &str,
        target_column: &str,
        target_data_manager_name: &str,
    ) -> Result<super::StagedTiledColumnClone, TableError> {
        self.table.stage_added_tiled_column_clone_sparse(
            source_column,
            target_column,
            target_data_manager_name,
            self.write_lock,
        )
    }

    /// Directly patch a 2-D `Complex32` channel window in an eligible
    /// single-column `TiledShapeStMan` or `TiledColumnStMan` manager without
    /// allocating full-cell `ArrayValue` buffers or rewriting `table.dat`.
    ///
    /// Returns `Ok(false)` when the destination or table state requires the
    /// general `save_selected_rows` path.
    #[doc(hidden)]
    pub fn patch_tiled_complex32_window(
        &mut self,
        column: &str,
        patch: &crate::TiledComplex32WindowPatch<'_>,
    ) -> Result<bool, TableError> {
        self.table.patch_tiled_complex32_window_in_place(
            column,
            patch,
            self.write_lock,
            self.max_run_bytes,
        )
    }

    /// Directly patch whole 2-D `Complex32` cells for `rows` in `[row][channel][correlation]` order.
    ///
    /// Returns `Ok(false)` when the destination or table state requires `save_selected_rows`.
    #[doc(hidden)]
    pub fn patch_tiled_complex32_rows(
        &mut self,
        column: &str,
        rows: &[usize],
        cell_shape: [usize; 2],
        values: &[casa_core::Complex32],
    ) -> Result<bool, TableError> {
        self.table.patch_tiled_complex32_column_in_place(
            column,
            rows,
            cell_shape,
            TiledComplex32RowFill::Slice(values),
            self.write_lock,
            self.max_run_bytes,
        )
    }

    /// Directly patch whole 2-D `Complex32` cells for `rows` with one repeated constant value.
    ///
    /// Returns `Ok(false)` when the destination or table state requires `save_selected_rows`.
    #[doc(hidden)]
    pub fn patch_tiled_complex32_constant(
        &mut self,
        column: &str,
        rows: &[usize],
        cell_shape: [usize; 2],
        value: casa_core::Complex32,
    ) -> Result<bool, TableError> {
        self.table.patch_tiled_complex32_column_in_place(
            column,
            rows,
            cell_shape,
            TiledComplex32RowFill::Constant(value),
            self.write_lock,
            self.max_run_bytes,
        )
    }

    /// Directly patch whole 2-D `Float32` cells for `rows` in `[row][channel][correlation]` order.
    ///
    /// Returns `Ok(false)` when the destination or table state requires `save_selected_rows`.
    #[doc(hidden)]
    pub fn patch_tiled_float32_rows(
        &mut self,
        column: &str,
        rows: &[usize],
        cell_shape: [usize; 2],
        values: &[f32],
    ) -> Result<bool, TableError> {
        self.table.patch_tiled_float32_column_in_place(
            column,
            rows,
            cell_shape,
            values,
            self.write_lock,
            self.max_run_bytes,
        )
    }

    /// Directly patch whole 2-D `Bool` cells for `rows` in `[row][channel][correlation]` order.
    ///
    /// Returns `Ok(false)` when the destination or table state requires `save_selected_rows`.
    #[doc(hidden)]
    pub fn patch_tiled_bool_rows(
        &mut self,
        column: &str,
        rows: &[usize],
        cell_shape: [usize; 2],
        values: &[bool],
    ) -> Result<bool, TableError> {
        self.table.patch_tiled_bool_column_in_place(
            column,
            rows,
            cell_shape,
            values,
            self.write_lock,
            self.max_run_bytes,
        )
    }

    /// Directly patch whole 2-D `Bool` cells for `rows` with one constant boolean
    /// value without allocating an unpacked `Vec<bool>` grid.
    ///
    /// Returns `Ok(false)` when the destination or table state requires `save_selected_rows`.
    pub fn patch_tiled_bool_constant(
        &mut self,
        column: &str,
        rows: &[usize],
        cell_shape: [usize; 2],
        value: bool,
    ) -> Result<bool, TableError> {
        self.table.patch_tiled_bool_with_in_place(
            column,
            rows,
            cell_shape,
            self.write_lock,
            self.max_run_bytes,
            |prepared| prepared.apply_constant(value),
        )
    }

    /// Directly patch whole 2-D `Bool` cells for `rows` with one constant boolean
    /// per row (`row_values.len() == rows.len()`).
    ///
    /// Returns `Ok(false)` when the destination or table state requires `save_selected_rows`.
    pub fn patch_tiled_bool_row_constants(
        &mut self,
        column: &str,
        rows: &[usize],
        cell_shape: [usize; 2],
        row_values: &[bool],
    ) -> Result<bool, TableError> {
        self.table.patch_tiled_bool_with_in_place(
            column,
            rows,
            cell_shape,
            self.write_lock,
            self.max_run_bytes,
            |prepared| prepared.apply_row_constants(row_values),
        )
    }

    /// Directly patch whole 2-D `Bool` cells for `rows` from LSB-first packed bits
    /// (`[row][row_bytes]`, where `row_bytes == (cell_shape[0] * cell_shape[1]).div_ceil(8)`).
    ///
    /// Returns `Ok(false)` when the destination or table state requires `save_selected_rows`.
    pub fn patch_tiled_bool_packed_bits(
        &mut self,
        column: &str,
        rows: &[usize],
        cell_shape: [usize; 2],
        row_bytes: usize,
        bytes: &[u8],
    ) -> Result<bool, TableError> {
        self.table.patch_tiled_bool_with_in_place(
            column,
            rows,
            cell_shape,
            self.write_lock,
            self.max_run_bytes,
            |prepared| prepared.apply_packed_bits(row_bytes, bytes),
        )
    }

    /// Directly patch whole 1-D `Float32` cells for `rows` in `[row][element]` order.
    ///
    /// Returns `Ok(false)` when the destination or table state requires `save_selected_rows`.
    #[doc(hidden)]
    pub fn patch_tiled_float32_vec1d_rows(
        &mut self,
        column: &str,
        rows: &[usize],
        cell_len: usize,
        values: &[f32],
    ) -> Result<bool, TableError> {
        self.table.patch_tiled_float32_vec1d_column_in_place(
            column,
            rows,
            cell_len,
            values,
            self.write_lock,
            self.max_run_bytes,
        )
    }

    /// Directly patch multiple single-column tiled columns in one batch,
    /// reusing persistent `.tsm` file handles and running independent column
    /// writes concurrently. Returns one `bool` per spec indicating whether the
    /// direct tiled path handled that column.
    #[doc(hidden)]
    pub fn patch_tiled_columns_batch(
        &mut self,
        rows: &[usize],
        specs: &[super::TiledColumnPatchSpec<'_>],
        caches: &mut std::collections::HashMap<String, crate::TiledPatchFileCache>,
    ) -> Result<Vec<bool>, TableError> {
        self.table.patch_tiled_columns_batch_in_place(
            rows,
            specs,
            caches,
            self.write_lock,
            self.max_run_bytes,
        )
    }

    /// Install a newly added variable-shape tiled column.
    pub fn add_tiled_shape_column(
        &mut self,
        column: &str,
        changed_rows: &[usize],
        tile_shape: Option<&[usize]>,
    ) -> Result<(), TableError> {
        self.validate_selection(&[column], changed_rows)?;
        if tile_shape.is_some_and(|shape| shape.is_empty() || shape.contains(&0)) {
            return Err(TableError::Storage(
                "tiled shape must contain non-zero dimensions".to_string(),
            ));
        }
        self.table.persist_added_tiled_shape_column_in_place(
            column,
            changed_rows,
            tile_shape,
            None,
            self.write_lock,
        )
    }

    /// Install a newly added variable-shape column from its completed stream.
    ///
    /// The stream must use the schema's element type and provide one cell for
    /// each table row. The column is published after its payload is installed.
    #[doc(hidden)]
    pub fn add_streamed_tiled_shape_column(
        &mut self,
        column: &str,
        streamed: crate::streamed_tiled::StreamedTiledShapeColumn,
    ) -> Result<(), TableError> {
        self.validate_selection(&[column], &[])?;
        self.table.persist_added_tiled_shape_column_in_place(
            column,
            &[],
            None,
            Some(streamed),
            self.write_lock,
        )
    }

    pub(super) fn validate_selection(
        &self,
        columns: &[&str],
        rows: &[usize],
    ) -> Result<(), TableError> {
        let mut seen_columns = std::collections::HashSet::with_capacity(columns.len());
        for &column in columns {
            self.table.require_column(column)?;
            if !seen_columns.insert(column) {
                return Err(TableError::Storage(format!(
                    "duplicate selected column \"{column}\""
                )));
            }
        }
        let mut seen_rows = std::collections::HashSet::with_capacity(rows.len());
        for &row in rows {
            self.table.require_row_index_without_loading_rows(row)?;
            if !seen_rows.insert(row) {
                return Err(TableError::Storage(format!("duplicate selected row {row}")));
            }
        }
        Ok(())
    }
}

impl Table {
    /// Rewrites only the existing data-manager groups that contain `changed_columns`.
    ///
    /// This is a narrow in-place optimization for schema-stable disk-backed
    /// tables. It preserves untouched `table.f*` payloads and rewrites only
    /// the groups that contain one or more changed columns, updating `table.dat`
    /// when the rewritten storage manager carries a data blob (for example
    /// `StandardStMan` / `IncrementalStMan`).
    ///
    /// Callers must ensure that:
    /// - the table schema and column-keyword layout are unchanged
    /// - all modified values already satisfy the schema
    /// - the table was opened from disk and still points at its source path
    ///
    /// If those conditions do not hold, use the normal save path instead.
    pub(crate) fn persist_selected_columns_in_place(
        &mut self,
        changed_columns: &[&str],
    ) -> Result<(), TableError> {
        self.persist_selected_rows_in_place(changed_columns, &[])
    }

    /// Saves only the affected storage-manager groups for the given columns,
    /// using row hints when available to avoid rewriting untouched tiled rows.
    ///
    /// `changed_rows` may be empty, in which case the save falls back to
    /// column-only invalidation semantics.
    pub(crate) fn persist_selected_rows_in_place(
        &mut self,
        changed_columns: &[&str],
        changed_rows: &[usize],
    ) -> Result<(), TableError> {
        self.persist_selected_rows(changed_columns, changed_rows, true, true)
    }

    pub(in crate::table) fn persist_selected_rows(
        &mut self,
        changed_columns: &[&str],
        changed_rows: &[usize],
        allow_reference_rewrite: bool,
        allow_standard_rewrite: bool,
    ) -> Result<(), TableError> {
        if changed_columns.is_empty() {
            return Ok(());
        }
        if !allow_standard_rewrite && self.kind != TableKind::Plain {
            return Err(TableError::Storage(
                "a sparse StandardStMan save requires a plain table".to_owned(),
            ));
        }
        if self.try_save_reference_cells(changed_columns, changed_rows, allow_reference_rewrite)? {
            return Ok(());
        }
        if self.kind != TableKind::Plain {
            return Err(TableError::Storage(
                "partial in-place save requires a plain disk-backed table".to_string(),
            ));
        }
        if changed_columns
            .iter()
            .any(|name| self.virtual_columns.contains(*name))
            || !self.virtual_bindings.is_empty()
        {
            return Err(TableError::Storage(
                "partial in-place save takes physical column values".to_string(),
            ));
        }

        let source_path = self
            .source_path
            .as_ref()
            .ok_or_else(|| TableError::Storage("table has no source path".to_string()))?
            .clone();
        let changed_rows = if changed_rows.is_empty() {
            None
        } else {
            let mut rows: Vec<usize> = changed_rows
                .iter()
                .copied()
                .filter(|&row_idx| row_idx < self.row_count())
                .collect();
            rows.sort_unstable();
            rows.dedup();
            Some(rows)
        };
        let control_path = source_path.join(crate::storage::TABLE_CONTROL_FILE);
        let mut table_dat =
            match crate::storage::table_control::read_table_dat_dispatch(&control_path)? {
                crate::storage::table_control::TableDatResult::Plain(table_dat) => table_dat,
                _ => {
                    return Err(TableError::Storage(
                        "partial in-place save only supports plain tables".to_string(),
                    ));
                }
            };
        let disk_dm_info = CompositeStorage::extract_dm_info(&source_path, &table_dat);
        let changed_set: std::collections::HashSet<&str> =
            changed_columns.iter().copied().collect();
        let affected_groups: Vec<_> = disk_dm_info
            .iter()
            .filter(|dm| {
                dm.columns
                    .iter()
                    .any(|column| changed_set.contains(column.as_str()))
            })
            .cloned()
            .collect();
        if affected_groups
            .iter()
            .any(|group| group.dm_type == crate::storage::asdm_stman::TYPE)
        {
            return Err(TableError::Storage(
                "AsdmStMan columns are read-only".into(),
            ));
        }
        if affected_groups.is_empty() {
            return Ok(());
        }
        super::group_write::preflight_groups(&affected_groups, &table_dat)?;
        if !allow_standard_rewrite && table_dat.uses_multifile() {
            return Err(TableError::Storage(
                "a sparse StandardStMan save cannot rewrite a MultiFile container".to_owned(),
            ));
        }
        let persisted_rows = self.require_persisted_rows(&source_path, &table_dat)?;
        table_dat.set_row_count(persisted_rows);
        let packed_edit = crate::storage::multifile::PackedManagerEdit::stage(
            &source_path,
            &table_dat,
            &affected_groups,
        )?;
        let storage_path = packed_edit
            .as_ref()
            .map_or(source_path.as_path(), |edit| edit.path());
        let control = packed_edit
            .is_none()
            .then(|| StagedTableDat::for_existing_table(&source_path))
            .transpose()?;

        let mut profiler = StorageProfiler::start(format!(
            "Table::save_selected_columns_in_place path={}",
            source_path.display()
        ));
        if let Some(profiler) = profiler.as_mut() {
            profiler.mark_with_detail(
                "start",
                Some(format!(
                    "rows={} changed_columns={} affected_groups={} changed_rows={}",
                    self.row_count(),
                    changed_columns.len(),
                    affected_groups.len(),
                    changed_rows.as_ref().map_or(0, |rows| rows.len())
                )),
            );
        }

        let cache_invalidation = TileManagerInvalidation {
            table: &source_path,
            managers: &affected_groups,
        };
        let selection = super::group_write::SelectedRows {
            table: self,
            source_path: &source_path,
            storage_path,
            rows: changed_rows.as_deref(),
            columns: &changed_set,
            stage_fallbacks: packed_edit.is_none(),
        };
        let mut group_stage = super::group_write::GroupStage::new(&source_path);
        let mut noted_write = false;
        for group in &affected_groups {
            let sparse = selection.write(
                group,
                &mut table_dat,
                allow_standard_rewrite,
                &mut group_stage,
            )?;
            if sparse && control.is_some() && !noted_write {
                self.note_persisted_write(&source_path);
                noted_write = true;
            }
            if let Some(profiler) = profiler.as_mut() {
                profiler.mark_with_detail(
                    "group_save",
                    Some(format!(
                        "seq={} dm={} cols={}",
                        group.seq_nr,
                        group.dm_type,
                        group.columns.len()
                    )),
                );
            }
        }

        if let Some(control) = control {
            if !noted_write {
                self.note_persisted_write(&source_path);
            }
            if group_stage.has_staged_files() {
                group_stage.publish(control, &table_dat)?;
            } else {
                control.publish(&table_dat)?;
            }
        } else {
            let edit = packed_edit.expect("in-place saves use a plain descriptor or a packed edit");
            edit.publish(&table_dat)?;
            self.note_persisted_write(&source_path);
        }
        if let Some(profiler) = profiler.as_mut() {
            profiler.mark("publish");
        }
        drop(cache_invalidation);
        self.dm_info = disk_dm_info;
        self.inner.refresh_read_metadata(table_dat)?;
        self.inner
            .note_selected_cells_saved(changed_columns, changed_rows.as_deref().unwrap_or(&[]));
        Ok(())
    }

    pub(super) fn refresh_dm_metadata_if_own(&mut self, path: &Path) -> Result<(), TableError> {
        if !self
            .source_path
            .as_deref()
            .is_some_and(|source| super::super::locking::same_directory(source, path))
        {
            return Ok(());
        }
        let control_path = path.join(crate::storage::TABLE_CONTROL_FILE);
        if let Ok(crate::storage::table_control::TableDatResult::Plain(table_dat)) =
            crate::storage::table_control::read_table_dat_dispatch(&control_path)
        {
            self.dm_info = CompositeStorage::extract_dm_info(path, &table_dat);
            self.inner.refresh_read_metadata(table_dat)?;
        }
        Ok(())
    }

    /// Drop successfully persisted lazy cell updates for a bounded write batch.
    ///
    /// This construction API does not alter on-disk data. It releases the
    /// pending values that were just saved by
    /// [`Self::persist_selected_rows_in_place`] so a long mutation
    /// does not retain every completed batch.
    #[doc(hidden)]
    pub fn discard_persisted_cell_updates(&mut self, columns: &[&str], rows: &[usize]) {
        self.inner.discard_pending_cell_updates(columns, rows);
    }

    /// Persists a newly-added array column by cloning an existing single-column
    /// tiled data manager and binding the clone to `target_column`.
    ///
    /// This is the storage-layout clone used by casacore
    /// `TableCopy::cloneColumnTyped` + `TableCopy::copyColumnData` for
    /// MeasurementSet scratch columns: the target starts as a byte-for-byte copy
    /// of the source tiled payload, then callers can sparsely patch rows.
    ///
    /// Callers must ensure that `target_column` already exists in the in-memory
    /// schema, is not yet present on disk, and has the same primitive array
    /// type as `source_column`.
    pub(crate) fn persist_added_tiled_column_clone_in_place(
        &mut self,
        source_column: &str,
        target_column: &str,
        target_data_manager_name: &str,
        payload: CloneTiledPayload<'_>,
        lock: Option<&crate::TableWriteLock>,
    ) -> Result<(), TableError> {
        if self.kind != TableKind::Plain {
            return Err(TableError::Storage(
                "cloning a tiled column in place requires a plain disk-backed table".to_string(),
            ));
        }
        if self.virtual_columns.contains(source_column)
            || self.virtual_columns.contains(target_column)
            || !self.virtual_bindings.is_empty()
        {
            return Err(TableError::Storage(
                "cloning a tiled column in place does not support virtual columns".to_string(),
            ));
        }

        let source_path = self
            .source_path
            .as_ref()
            .ok_or_else(|| TableError::Storage("table has no source path".to_string()))?
            .clone();
        let target_schema_column = self
            .inner
            .schema()
            .and_then(|schema| schema.column(target_column))
            .cloned()
            .ok_or_else(|| TableError::SchemaColumnUnknown {
                column: target_column.to_string(),
            })?;

        let auto_unlock = self.begin_plan_write("save_added_tiled_column_clone", lock)?;
        let result = (|| {
            let mut table_dat = super::tiled_clone::read_plain_table_dat_for_clone(&source_path)?;
            let persisted_rows = self.require_persisted_rows(&source_path, &table_dat)?;
            table_dat.set_row_count(persisted_rows);
            let (source_dm, target_desc) = super::tiled_clone::prepare_tiled_clone_metadata(
                &table_dat,
                source_column,
                target_column,
                &target_schema_column,
                target_data_manager_name,
                self.inner.column_keywords(target_column),
                matches!(payload, CloneTiledPayload::FillComplex32(_)),
            )?;
            let source_seq_nr = source_dm.seq_nr;
            let target_seq_nr = table_dat
                .column_set
                .data_managers
                .iter()
                .map(|dm| dm.seq_nr)
                .max()
                .map_or(0, |seq| seq + 1);
            let control = StagedTableDat::for_existing_table(&source_path)?;
            self.note_persisted_write(&source_path);
            match payload {
                CloneTiledPayload::CopySource => {
                    crate::storage::tiled_stman::clone_tiled_manager_files(
                        &source_path,
                        source_seq_nr,
                        target_seq_nr,
                        target_data_manager_name,
                    )?;
                }
                CloneTiledPayload::FillComplex32(fill) => {
                    crate::storage::tiled_stman::clone_tiled_manager_complex32_filled(
                        &source_path,
                        source_seq_nr,
                        target_seq_nr,
                        target_data_manager_name,
                        persisted_rows as usize,
                        fill,
                    )?;
                }
            }

            table_dat.table_desc.columns.push(target_desc);
            table_dat
                .column_set
                .columns
                .push(crate::storage::table_control::PlainColumnEntry {
                    original_name: target_column.to_string(),
                    dm_seq_nr: target_seq_nr,
                    is_array: true,
                });
            table_dat.column_set.data_managers.push(
                crate::storage::table_control::DataManagerEntry {
                    type_name: source_dm.type_name.clone(),
                    seq_nr: target_seq_nr,
                    data: source_dm.data,
                },
            );
            table_dat.column_set.seq_count = table_dat
                .column_set
                .data_managers
                .iter()
                .map(|dm| dm.seq_nr + 1)
                .max()
                .unwrap_or(1);
            control.publish(&table_dat)?;
            crate::storage::tiled_stman::invalidate_shared_tile_cache_for_table(&source_path);
            self.dm_info.push(crate::storage::DataManagerInfo {
                dm_type: source_dm.type_name,
                name: target_data_manager_name.to_string(),
                seq_nr: target_seq_nr,
                columns: vec![target_column.to_string()],
            });
            self.inner.note_added_column_saved(target_column);
            self.inner.refresh_read_metadata(table_dat)
        })();
        if result.is_ok() {
            self.observe_guard_publication(lock);
        }
        self.finish_write_operation(auto_unlock, result)
    }

    pub(crate) fn patch_tiled_complex32_window_in_place(
        &mut self,
        column: &str,
        patch: &crate::TiledComplex32WindowPatch<'_>,
        lock: Option<&crate::TableWriteLock>,
        max_run_bytes: usize,
    ) -> Result<bool, TableError> {
        self.require_column(column)?;
        self.validate_unique_selected_rows(
            patch.present.iter().map(|&(_, row)| row),
            patch.present.len(),
        )?;
        self.patch_single_column_tiled_in_place(
            column,
            "patch tiled window",
            lock,
            |source_path, group, metadata| {
                crate::storage::tiled_stman::prepare_tiled_column_complex32_window(
                    source_path,
                    group.seq_nr,
                    &group.dm_type,
                    &metadata.tiled,
                    patch,
                    max_run_bytes,
                )
            },
            |prepared| prepared.apply(patch),
        )
    }

    pub(crate) fn patch_tiled_complex32_column_in_place(
        &mut self,
        column: &str,
        rows: &[usize],
        cell_shape: [usize; 2],
        fill: TiledComplex32RowFill<'_>,
        lock: Option<&crate::TableWriteLock>,
        max_run_bytes: usize,
    ) -> Result<bool, TableError> {
        self.require_column(column)?;
        self.validate_unique_selected_rows(rows.iter().copied(), rows.len())?;
        if let TiledComplex32RowFill::Slice(values) = fill
            && cell_shape[0] > 0
            && cell_shape[1] > 0
        {
            let expected = cell_shape[0]
                .checked_mul(cell_shape[1])
                .and_then(|cell| cell.checked_mul(rows.len()))
                .ok_or_else(|| {
                    TableError::Storage("tiled Complex32 patch size overflowed".to_string())
                })?;
            if values.len() != expected {
                return Err(TableError::Storage(format!(
                    "tiled Complex32 patch expected {expected} samples, got {}",
                    values.len()
                )));
            }
        }
        self.patch_single_column_tiled_in_place(
            column,
            "patch tiled rows",
            lock,
            |source_path, group, metadata| {
                crate::storage::tiled_stman::prepare_tiled_column_complex32_rows(
                    source_path,
                    group.seq_nr,
                    &group.dm_type,
                    &metadata.tiled,
                    rows,
                    cell_shape,
                    max_run_bytes,
                )
            },
            |prepared| match fill {
                TiledComplex32RowFill::Slice(values) => prepared.apply_slice(values),
                TiledComplex32RowFill::Constant(value) => prepared.apply_constant(value),
            },
        )
    }

    pub(crate) fn patch_tiled_float32_column_in_place(
        &mut self,
        column: &str,
        rows: &[usize],
        cell_shape: [usize; 2],
        values: &[f32],
        lock: Option<&crate::TableWriteLock>,
        max_run_bytes: usize,
    ) -> Result<bool, TableError> {
        self.require_column(column)?;
        self.validate_unique_selected_rows(rows.iter().copied(), rows.len())?;
        self.patch_single_column_tiled_in_place(
            column,
            "patch tiled Float32 rows",
            lock,
            |source_path, group, metadata| {
                crate::storage::tiled_stman::prepare_tiled_column_float32_rows(
                    source_path,
                    group.seq_nr,
                    &group.dm_type,
                    &metadata.tiled,
                    rows,
                    cell_shape,
                    max_run_bytes,
                )
            },
            |prepared| prepared.apply_slice(values),
        )
    }

    pub(crate) fn patch_tiled_bool_column_in_place(
        &mut self,
        column: &str,
        rows: &[usize],
        cell_shape: [usize; 2],
        values: &[bool],
        lock: Option<&crate::TableWriteLock>,
        max_run_bytes: usize,
    ) -> Result<bool, TableError> {
        self.patch_tiled_bool_with_in_place(
            column,
            rows,
            cell_shape,
            lock,
            max_run_bytes,
            |prepared| prepared.apply_slice(values),
        )
    }

    pub(crate) fn patch_tiled_bool_with_in_place(
        &mut self,
        column: &str,
        rows: &[usize],
        cell_shape: [usize; 2],
        lock: Option<&crate::TableWriteLock>,
        max_run_bytes: usize,
        apply: impl FnOnce(
            crate::storage::tiled_stman::PreparedTiledBoolRowsPatch,
        ) -> Result<(), crate::storage::StorageError>,
    ) -> Result<bool, TableError> {
        self.require_column(column)?;
        self.validate_unique_selected_rows(rows.iter().copied(), rows.len())?;
        self.patch_single_column_tiled_in_place(
            column,
            "patch tiled Bool rows",
            lock,
            |source_path, group, metadata| {
                crate::storage::tiled_stman::prepare_tiled_column_bool_rows(
                    source_path,
                    group.seq_nr,
                    &group.dm_type,
                    &metadata.tiled,
                    rows,
                    cell_shape,
                    max_run_bytes,
                )
            },
            apply,
        )
    }

    pub(crate) fn patch_tiled_float32_vec1d_column_in_place(
        &mut self,
        column: &str,
        rows: &[usize],
        cell_len: usize,
        values: &[f32],
        lock: Option<&crate::TableWriteLock>,
        max_run_bytes: usize,
    ) -> Result<bool, TableError> {
        self.require_column(column)?;
        self.validate_unique_selected_rows(rows.iter().copied(), rows.len())?;
        self.patch_single_column_tiled_in_place(
            column,
            "patch tiled Float32 1D rows",
            lock,
            |source_path, group, metadata| {
                crate::storage::tiled_stman::prepare_tiled_column_float32_vec1d_rows(
                    source_path,
                    group.seq_nr,
                    &group.dm_type,
                    &metadata.tiled,
                    rows,
                    cell_len,
                    max_run_bytes,
                )
            },
            |prepared| prepared.apply_slice(values),
        )
    }

    pub(super) fn validate_unique_selected_rows(
        &self,
        rows: impl Iterator<Item = usize> + Clone,
        count: usize,
    ) -> Result<(), TableError> {
        let mut prev: Option<usize> = None;
        let mut monotonic = true;
        for row in rows.clone() {
            self.require_row_index_without_loading_rows(row)?;
            if prev.is_some_and(|p| p >= row) {
                monotonic = false;
            }
            prev = Some(row);
        }
        if monotonic {
            return Ok(());
        }
        let mut seen = std::collections::HashSet::with_capacity(count);
        for row in rows {
            if !seen.insert(row) {
                return Err(TableError::Storage(format!("duplicate selected row {row}")));
            }
        }
        Ok(())
    }

    fn patch_single_column_tiled_in_place<P>(
        &mut self,
        column: &str,
        operation: &str,
        lock: Option<&crate::TableWriteLock>,
        prepare: impl FnOnce(
            &Path,
            &crate::storage::DataManagerInfo,
            &crate::storage::RetainedTableReadMetadata,
        ) -> Result<Option<P>, crate::storage::StorageError>,
        apply: impl FnOnce(P) -> Result<(), crate::storage::StorageError>,
    ) -> Result<bool, TableError> {
        if self.kind != TableKind::Plain
            || self.virtual_columns.contains(column)
            || !self.virtual_bindings.is_empty()
            || self.inner.rows_are_loaded()
            || self.inner.rows_reshaped()
            || self
                .inner
                .pending_array_cells(column)
                .is_some_and(|pending| !pending.is_empty())
        {
            return Ok(false);
        }
        let Some(source_path) = self.source_path.clone() else {
            return Ok(false);
        };
        let Some(group) = self
            .dm_info
            .iter()
            .find(|dm| {
                dm.columns.len() == 1
                    && dm.columns[0] == column
                    && matches!(dm.dm_type.as_str(), "TiledShapeStMan" | "TiledColumnStMan")
            })
            .cloned()
        else {
            return Ok(false);
        };
        let auto_unlock = self.begin_plan_write(operation, lock)?;
        let result = (|| {
            let prepared = {
                let Some(metadata) = self.inner.retained_read_metadata()? else {
                    return Ok(false);
                };
                if metadata.table_dat.uses_multifile() {
                    return Ok(false);
                }
                self.require_persisted_rows(&source_path, &metadata.table_dat)?;
                prepare(&source_path, &group, metadata)?
            };
            let Some(prepared) = prepared else {
                return Ok(false);
            };
            StagedTableDat::verify_existing_regular(&source_path)?;
            self.note_persisted_write(&source_path);
            let managers = [group];
            let cache_invalidation = TileManagerInvalidation {
                table: &source_path,
                managers: &managers,
            };
            // A later tile run can fail after earlier runs reached disk.
            self.inner.invalidate_cached_array_column(column);
            apply(prepared)?;
            drop(cache_invalidation);
            Ok(true)
        })();
        if matches!(result, Ok(true)) {
            self.observe_guard_publication(lock);
        }
        self.finish_write_operation(auto_unlock, result)
    }

    /// Check whether a new standalone TiledShapeStMan column can be added
    /// without changing the existing table's storage layout.
    #[doc(hidden)]
    pub fn can_add_tiled_shape_column(&self, column: &str) -> Result<bool, TableError> {
        if self.kind != TableKind::Plain
            || self.virtual_columns.contains(column)
            || !self.virtual_bindings.is_empty()
        {
            return Ok(false);
        }
        if let Some(table) = self.inner.retained_plain_table_dat() {
            return Ok(table.require_separate_storage_for_write().is_ok()
                && !table
                    .table_desc
                    .columns
                    .iter()
                    .any(|desc| desc.col_name == column));
        }
        let Some(path) = self.path() else {
            return Ok(false);
        };
        use crate::storage::table_control::{TableDatResult, read_table_dat_dispatch};
        Ok(matches!(
            read_table_dat_dispatch(&path.join(crate::storage::TABLE_CONTROL_FILE))?,
            TableDatResult::Plain(table) if table.require_separate_storage_for_write().is_ok()
                && !table.table_desc.columns.iter().any(|desc| desc.col_name == column)
        ))
    }

    /// Persists a newly-added variable-shape array column as a standalone
    /// `TiledShapeStMan` data manager without rewriting existing managers.
    ///
    /// The column must already exist in the in-memory schema and must not
    /// exist in the on-disk `table.dat` descriptor. Defined cells are written
    /// to the tiled row map; undefined or absent cells are left undefined.
    ///
    /// C++ equivalent: `Table::addColumn(desc, TiledShapeStMan(...))` followed
    /// by cell writes.
    pub(crate) fn persist_added_tiled_shape_column_in_place(
        &mut self,
        column: &str,
        changed_rows: &[usize],
        tile_shape: Option<&[usize]>,
        streamed: Option<crate::streamed_tiled::StreamedTiledShapeColumn>,
        lock: Option<&crate::TableWriteLock>,
    ) -> Result<(), TableError> {
        if self.kind != TableKind::Plain {
            return Err(TableError::Storage(
                "adding a tiled column in place requires a plain disk-backed table".to_string(),
            ));
        }
        if self.virtual_columns.contains(column) || !self.virtual_bindings.is_empty() {
            return Err(TableError::Storage(
                "adding a tiled column in place does not support virtual columns".to_string(),
            ));
        }

        let source_path = self
            .source_path
            .as_ref()
            .ok_or_else(|| TableError::Storage("table has no source path".to_string()))?
            .clone();
        let schema_column = self
            .inner
            .schema()
            .and_then(|schema| schema.column(column))
            .cloned()
            .ok_or_else(|| TableError::SchemaColumnUnknown {
                column: column.to_string(),
            })?;

        let auto_unlock = self.begin_plan_write("save_added_tiled_shape_column", lock)?;
        let result = (|| {
            let control_path = source_path.join(crate::storage::TABLE_CONTROL_FILE);
            let mut table_dat =
                match crate::storage::table_control::read_table_dat_dispatch(&control_path)? {
                    crate::storage::table_control::TableDatResult::Plain(table_dat) => table_dat,
                    _ => {
                        return Err(TableError::Storage(
                            "adding a tiled column in place only supports plain tables".to_string(),
                        ));
                    }
                };
            table_dat.require_separate_storage_for_write()?;
            let persisted_rows = self.require_persisted_rows(&source_path, &table_dat)?;
            table_dat.set_row_count(persisted_rows);

            if table_dat
                .table_desc
                .columns
                .iter()
                .any(|desc| desc.col_name == column)
            {
                return Err(TableError::Storage(format!(
                    "column \"{column}\" already exists on disk"
                )));
            }

            let mut desc = crate::storage::table_control::ColumnDescContents::from_column_schema(
                &schema_column,
            );
            desc.data_manager_type = "TiledShapeStMan".to_string();
            desc.data_manager_group = column.to_string();
            if let Some(keywords) = self.inner.column_keywords(column) {
                desc.keywords = keywords.clone();
            }

            if streamed
                .as_ref()
                .is_some_and(|stream| !stream.matches_descriptor(&desc))
            {
                return Err(TableError::Storage(format!(
                    "streamed column {column:?} does not match the declared array type or rank"
                )));
            }
            if let Some(stream) = &streamed
                && stream.row_count() != self.row_count()
            {
                return Err(TableError::Storage(format!(
                    "streamed column {column:?} has {} rows but the table has {}",
                    stream.row_count(),
                    self.row_count(),
                )));
            }

            let seq_nr = table_dat
                .column_set
                .data_managers
                .iter()
                .map(|dm| dm.seq_nr)
                .max()
                .map_or(0, |seq| seq + 1);
            let control = StagedTableDat::for_existing_table(&source_path)?;
            self.note_persisted_write(&source_path);
            let pending_values = self.inner.pending_array_cells(column);
            let staged = if let Some(streamed) = streamed {
                let edit = crate::storage::row_changes::StagedEdit::new(&source_path)?;
                crate::streamed_tiled::install_streamed_tiled_shape_column(
                    edit.stage_path(),
                    seq_nr,
                    column,
                    streamed,
                )?;
                Some(edit)
            } else if changed_rows.is_empty()
                && pending_values.is_none_or(|values| values.is_empty())
            {
                crate::storage::tiled_stman::save_empty_tiled_shape_column(
                    &source_path,
                    seq_nr,
                    &desc,
                    self.row_count(),
                    table_dat.big_endian,
                    tile_shape,
                    column,
                )?;
                None
            } else {
                let mut value_storage = vec![None; self.row_count()];
                if let Some(pending_values) = pending_values {
                    for (row_idx, value) in pending_values {
                        if *row_idx < value_storage.len() {
                            value_storage[*row_idx] = Some(Value::Array(value.clone()));
                        }
                    }
                }
                for &row_idx in changed_rows {
                    if row_idx >= value_storage.len() || value_storage[row_idx].is_some() {
                        continue;
                    }
                    value_storage[row_idx] = current_value_for_column(self, row_idx, &desc)?;
                }
                let values: Vec<Option<&Value>> =
                    value_storage.iter().map(Option::as_ref).collect();

                crate::storage::tiled_stman::save_tiled_single_column_values(
                    &source_path,
                    seq_nr,
                    &desc,
                    &values,
                    crate::storage::tiled_stman::SingleColumnTiledSaveOptions {
                        dm_type_name: "TiledShapeStMan",
                        big_endian: table_dat.big_endian,
                        default_tile_shape: tile_shape,
                        dm_name: column,
                    },
                )?;
                None
            };

            table_dat.table_desc.columns.push(desc);
            table_dat
                .column_set
                .columns
                .push(crate::storage::table_control::PlainColumnEntry {
                    original_name: column.to_string(),
                    dm_seq_nr: seq_nr,
                    is_array: true,
                });
            table_dat.column_set.data_managers.push(
                crate::storage::table_control::DataManagerEntry {
                    type_name: "TiledShapeStMan".to_string(),
                    seq_nr,
                    data: Vec::new(),
                },
            );
            table_dat.column_set.seq_count = table_dat
                .column_set
                .data_managers
                .iter()
                .map(|dm| dm.seq_nr + 1)
                .max()
                .unwrap_or(1);
            if let Some(staged) = staged {
                let mut edit = staged.prepare_manager_replacement(control, &table_dat, &[])?;
                if let Err(error) = edit.apply() {
                    return Err(edit.restore_after(error).into());
                }
            } else {
                control.publish(&table_dat)?;
            }
            crate::storage::tiled_stman::invalidate_shared_tile_cache_for_table(&source_path);
            self.dm_info.push(crate::storage::DataManagerInfo {
                dm_type: "TiledShapeStMan".to_string(),
                name: column.to_string(),
                seq_nr,
                columns: vec![column.to_string()],
            });
            self.inner.note_added_column_saved(column);
            self.inner.refresh_read_metadata(table_dat)
        })();
        if result.is_ok() {
            self.observe_guard_publication(lock);
        }
        self.finish_write_operation(auto_unlock, result)
    }
}
