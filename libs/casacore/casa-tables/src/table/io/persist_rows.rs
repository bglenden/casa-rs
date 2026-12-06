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
struct TileManagerInvalidation<'a> {
    table: &'a Path,
    managers: &'a [crate::storage::DataManagerInfo],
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
        self.table.save_with_write_lock(options, self.write_lock)
    }

    /// Validate the table and per-column bindings, then save it.
    pub fn save_with_bindings(
        &mut self,
        options: TableOptions,
        bindings: &std::collections::HashMap<String, ColumnBinding>,
    ) -> Result<(), TableError> {
        self.validate_bindings(bindings)?;
        self.table
            .save_bindings_with_write_lock(options, bindings, self.write_lock)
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
        self.table.persist_with_bindings_and_column_overrides(
            options,
            bindings,
            overrides,
            self.write_lock,
        )
    }

    /// Persist the data-manager groups containing `columns`.
    pub fn save_selected_columns(&mut self, columns: &[&str]) -> Result<(), TableError> {
        self.validate_selection(columns, &[])?;
        let auto_unlock = self
            .table
            .begin_plan_write("save selected columns", self.write_lock)?;
        let result = self.table.persist_selected_columns_in_place(columns);
        if result.is_ok() {
            self.table.observe_guard_publication(self.write_lock);
        }
        self.table.finish_write_operation(auto_unlock, result)
    }

    /// Persist the selected rows within the data-manager groups containing
    /// `columns`.
    pub fn save_selected_rows(
        &mut self,
        columns: &[&str],
        rows: &[usize],
    ) -> Result<(), TableError> {
        self.validate_selection(columns, rows)?;
        let auto_unlock = self
            .table
            .begin_plan_write("save selected rows", self.write_lock)?;
        let result = self.table.persist_selected_rows_in_place(columns, rows);
        if result.is_ok() {
            self.table.observe_guard_publication(self.write_lock);
        }
        self.table.finish_write_operation(auto_unlock, result)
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
        self.table
            .patch_tiled_complex32_window_in_place(column, patch, self.write_lock)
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

    fn validate_selection(&self, columns: &[&str], rows: &[usize]) -> Result<(), TableError> {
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
        self.persist_selected_rows(changed_columns, changed_rows, true)
    }

    /// A full manager rewrite must still publish only the selected cells.
    fn selected_group_rows(
        &self,
        source: &Path,
        columns: &[crate::storage::table_control::ColumnDescContents],
        selected_rows: Option<&[usize]>,
        selected_columns: &std::collections::HashSet<&str>,
    ) -> Result<Vec<RecordValue>, TableError> {
        let row_count = self.row_count();
        if selected_rows.is_none()
            && columns
                .iter()
                .all(|col| selected_columns.contains(col.col_name.as_str()))
        {
            return build_group_rows_from_current_cells(self, row_count, columns);
        }

        // The current write guard protects this snapshot. Read only the group
        // being saved and leave the other managers' cached tiles available.
        let disk = Self::open_disk(TableOptions::new(source), None, false)?;
        let mut rows = build_group_rows_from_current_cells(&disk, row_count, columns)?;
        let all_rows;
        let indices = match selected_rows {
            Some(indices) => indices,
            None => {
                all_rows = (0..row_count).collect::<Vec<_>>();
                &all_rows
            }
        };
        for col in columns
            .iter()
            .filter(|col| selected_columns.contains(col.col_name.as_str()))
        {
            let name = &col.col_name;
            let values = if col.is_array && !col.is_record() {
                self.get_array_cells_owned_uncached(name, indices)?
                    .into_iter()
                    .map(|value| value.map(Value::Array))
                    .collect()
            } else {
                indices
                    .iter()
                    .map(|&index| current_value_for_column(self, index, col))
                    .collect::<Result<Vec<_>, _>>()?
            };
            for (&index, value) in indices.iter().zip(values) {
                match value {
                    Some(value) => rows[index].upsert(name, value),
                    None => {
                        rows[index].remove(name);
                    }
                }
            }
        }
        Ok(rows)
    }

    #[expect(
        clippy::too_many_lines,
        reason = "predates the function-length limit; #705"
    )]
    pub(in crate::table) fn persist_selected_rows(
        &mut self,
        changed_columns: &[&str],
        changed_rows: &[usize],
        allow_reference_rewrite: bool,
    ) -> Result<(), TableError> {
        if changed_columns.is_empty() {
            return Ok(());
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
            .ok_or_else(|| TableError::Storage("table has no source path".to_string()))?;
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
        let changed_set: std::collections::HashSet<&str> =
            changed_columns.iter().copied().collect();
        let affected_groups: Vec<_> = self
            .dm_info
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
        let persisted_rows = self.require_persisted_rows(source_path, &table_dat)?;
        table_dat.set_row_count(persisted_rows);
        let packed_edit = crate::storage::multifile::PackedManagerEdit::stage(
            source_path,
            &table_dat,
            &affected_groups,
        )?;
        let storage_path = packed_edit
            .as_ref()
            .map_or(source_path.as_path(), |edit| edit.path());
        let control = packed_edit
            .is_none()
            .then(|| StagedTableDat::for_existing_table(source_path))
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
            table: source_path,
            managers: &affected_groups,
        };
        if control.is_some() {
            self.note_persisted_write(source_path);
        }
        for group in &affected_groups {
            let data_path = storage_path.join(format!(
                "{}{}",
                crate::storage::TABLE_DATA_FILE_PREFIX,
                group.seq_nr
            ));
            let group_col_set: std::collections::HashSet<&str> =
                group.columns.iter().map(|column| column.as_str()).collect();
            let group_col_descs: Vec<_> = table_dat
                .table_desc
                .columns
                .iter()
                .filter(|desc| group_col_set.contains(desc.col_name.as_str()))
                .cloned()
                .collect();
            if group_col_descs.is_empty() {
                return Err(TableError::Storage(format!(
                    "data manager group {} has no columns in current table.dat",
                    group.seq_nr
                )));
            }

            match group.dm_type.as_str() {
                "StManAipsIO" => {
                    let group_changed_columns: Vec<&str> = group_col_descs
                        .iter()
                        .filter_map(|desc| {
                            changed_set
                                .contains(desc.col_name.as_str())
                                .then_some(desc.col_name.as_str())
                        })
                        .collect();
                    let sparse_saved = match changed_rows.as_ref() {
                        Some(rows) => {
                            let sparse_values = collect_sparse_column_values_from_current_cells(
                                self,
                                rows,
                                &group_col_descs,
                                &group_changed_columns,
                            )?;
                            crate::storage::stman_aipsio::save_stman_file_rows_in_place(
                                &data_path,
                                &group_col_descs,
                                &sparse_values,
                                casa_aipsio::ByteOrder::BigEndian,
                            )?
                        }
                        None => false,
                    };
                    if !sparse_saved {
                        let rows = self.selected_group_rows(
                            source_path,
                            &group_col_descs,
                            changed_rows.as_deref(),
                            &changed_set,
                        )?;
                        let name = crate::storage::stman_aipsio::name_from_file(&data_path)
                            .unwrap_or_default();
                        crate::storage::stman_aipsio::write_named_stman_file(
                            &data_path,
                            group.seq_nr,
                            &group_col_descs,
                            &rows,
                            casa_aipsio::ByteOrder::BigEndian,
                            &name,
                        )?;
                    }
                }
                "StandardStMan" => {
                    let group_changed_columns: std::collections::HashSet<&str> = group_col_descs
                        .iter()
                        .filter_map(|desc| {
                            changed_set
                                .contains(desc.col_name.as_str())
                                .then_some(desc.col_name.as_str())
                        })
                        .collect();
                    let sparse_saved = if let Some(rows) = changed_rows.as_ref() {
                        if let Some(sparse_group_columns) =
                            collect_sparse_scalar_group_values_from_current_cells(
                                self,
                                rows,
                                &group_col_descs,
                                &group_changed_columns,
                            )?
                        {
                            let dm_data = table_dat
                                .column_set
                                .data_managers
                                .iter()
                                .find(|entry| entry.seq_nr == group.seq_nr)
                                .map(|entry| entry.data.clone())
                                .ok_or_else(|| {
                                    TableError::Storage(format!(
                                        "StandardStMan group {} is missing data-manager metadata",
                                        group.seq_nr
                                    ))
                                })?;
                            crate::storage::standard_stman::save_ssm_file_scalar_columns_sparse_rows_in_place(
                                &data_path,
                                &dm_data,
                                &group_col_descs,
                                &sparse_group_columns,
                                rows,
                                table_dat.big_endian,
                            )?
                        } else if let Some(columns) =
                            collect_sparse_array_group_values_from_current_cells(
                                self,
                                rows,
                                &group_col_descs,
                                &group_changed_columns,
                                true,
                            )?
                        {
                            let dm_data = table_dat
                                .column_set
                                .data_managers
                                .iter()
                                .find(|entry| entry.seq_nr == group.seq_nr)
                                .ok_or_else(|| {
                                    TableError::Storage("SSM group metadata missing".into())
                                })?;
                            crate::storage::standard_stman::save_ssm_array_rows_in_place(
                                &data_path,
                                &dm_data.data,
                                &group_col_descs,
                                columns,
                                table_dat.big_endian,
                            )?
                        } else {
                            false
                        }
                    } else {
                        false
                    };
                    if !sparse_saved {
                        let rows = self.selected_group_rows(
                            source_path,
                            &group_col_descs,
                            changed_rows.as_deref(),
                            &changed_set,
                        )?;
                        let stored_name = table_dat
                            .column_set
                            .data_managers
                            .iter()
                            .find(|entry| entry.seq_nr == group.seq_nr)
                            .and_then(|entry| {
                                crate::storage::standard_stman::dm_name_from_blob(&entry.data)
                            });
                        let dm_name = stored_name.as_deref().unwrap_or(if group.name.is_empty() {
                            "SSM"
                        } else {
                            group.name.as_str()
                        });
                        let dm_data = crate::storage::standard_stman::rewrite_ssm_rows(
                            &data_path,
                            &data_path,
                            &group_col_descs,
                            &rows,
                            dm_name,
                        )?;
                        if let Some(entry) = table_dat
                            .column_set
                            .data_managers
                            .iter_mut()
                            .find(|entry| entry.seq_nr == group.seq_nr)
                        {
                            entry.data = dm_data;
                        }
                    }
                }
                "IncrementalStMan" => {
                    let group_changed_columns: std::collections::HashSet<&str> = group_col_descs
                        .iter()
                        .filter_map(|desc| {
                            changed_set
                                .contains(desc.col_name.as_str())
                                .then_some(desc.col_name.as_str())
                        })
                        .collect();
                    let sparse_saved = if let Some(rows) = changed_rows.as_ref() {
                        if let Some(sparse_group_columns) =
                            collect_sparse_scalar_group_values_from_current_cells(
                                self,
                                rows,
                                &group_col_descs,
                                &group_changed_columns,
                            )?
                        {
                            crate::storage::incremental_stman::save_ism_file_scalar_columns_sparse_rows_in_place(
                                &data_path,
                                &group_col_descs,
                                &sparse_group_columns,
                                rows,
                                table_dat.big_endian,
                            )?
                        } else {
                            false
                        }
                    } else {
                        false
                    };
                    let dm_data = if sparse_saved {
                        None
                    } else if changed_rows.is_none()
                        && group_changed_columns.len() == group_col_descs.len()
                        && let Some(scalar_group_columns) =
                            borrow_scalar_group_columns_from_current_cells(self, &group_col_descs)?
                    {
                        Some(
                            crate::storage::incremental_stman::write_ism_file_scalar_columns(
                                &data_path,
                                &group_col_descs,
                                &scalar_group_columns,
                                table_dat.big_endian,
                            )?,
                        )
                    } else {
                        let rows = self.selected_group_rows(
                            source_path,
                            &group_col_descs,
                            changed_rows.as_deref(),
                            &changed_set,
                        )?;
                        Some(crate::storage::incremental_stman::write_ism_file(
                            &data_path,
                            &group_col_descs,
                            &rows,
                            table_dat.big_endian,
                        )?)
                    };
                    if let Some(dm_data) = dm_data
                        && let Some(entry) = table_dat
                            .column_set
                            .data_managers
                            .iter_mut()
                            .find(|entry| entry.seq_nr == group.seq_nr)
                    {
                        entry.data = dm_data;
                    }
                }
                "TiledColumnStMan" | "TiledShapeStMan" | "TiledCellStMan" | "TiledDataStMan" => {
                    let group_changed_columns: std::collections::HashSet<&str> = group_col_descs
                        .iter()
                        .filter_map(|desc| {
                            changed_set
                                .contains(desc.col_name.as_str())
                                .then_some(desc.col_name.as_str())
                        })
                        .collect();
                    let dm_name = if group_col_descs[0].data_manager_group.is_empty() {
                        group_col_descs[0].col_name.as_str()
                    } else {
                        group_col_descs[0].data_manager_group.as_str()
                    };
                    let sparse_saved = if let Some(rows) = changed_rows.as_ref() {
                        // A TiledDataStMan's scalar columns are its id columns,
                        // held in the hypercube values records, not in its tiles.
                        if let Some(sparse_group_columns) =
                            collect_sparse_array_group_values_from_current_cells(
                                self,
                                rows,
                                &group_col_descs,
                                &group_changed_columns,
                                group.dm_type == "TiledDataStMan",
                            )?
                        {
                            crate::storage::tiled_stman::save_tiled_columns_sparse_rows_in_place(
                                storage_path,
                                group.seq_nr,
                                &group.dm_type,
                                &group_col_descs,
                                &table_dat.table_desc,
                                &sparse_group_columns,
                                rows,
                            )?
                        } else if group_col_descs.len() == 1 {
                            let values = collect_column_values_from_current_cells(
                                self,
                                self.row_count(),
                                &group_col_descs[0],
                            )?;
                            let value_refs: Vec<_> =
                                values.iter().map(|value| value.as_ref()).collect();
                            crate::storage::tiled_stman::save_tiled_single_column_rows_in_place(
                                storage_path,
                                group.seq_nr,
                                &group_col_descs[0],
                                &value_refs,
                                rows,
                                crate::storage::tiled_stman::SingleColumnTiledSaveOptions {
                                    dm_type_name: &group.dm_type,
                                    big_endian: table_dat.big_endian,
                                    default_tile_shape: None,
                                    dm_name,
                                },
                            )?
                        } else {
                            false
                        }
                    } else {
                        false
                    };
                    if !sparse_saved {
                        let mut rows = self.selected_group_rows(
                            source_path,
                            &group_col_descs,
                            changed_rows.as_deref(),
                            &changed_set,
                        )?;
                        if let [col_desc] = group_col_descs.as_slice() {
                            let values: Vec<_> = rows
                                .iter_mut()
                                .map(|row| row.remove(&col_desc.col_name))
                                .collect();
                            let value_refs: Vec<_> =
                                values.iter().map(|value| value.as_ref()).collect();
                            crate::storage::tiled_stman::save_tiled_single_column_values(
                                storage_path,
                                group.seq_nr,
                                &group_col_descs[0],
                                &value_refs,
                                crate::storage::tiled_stman::SingleColumnTiledSaveOptions {
                                    dm_type_name: &group.dm_type,
                                    big_endian: table_dat.big_endian,
                                    default_tile_shape: None,
                                    dm_name,
                                },
                            )?;
                        } else {
                            crate::storage::tiled_stman::save_tiled_columns(
                                storage_path,
                                group.seq_nr,
                                &group.dm_type,
                                &group_col_descs,
                                &rows,
                                table_dat.big_endian,
                                None,
                                dm_name,
                                &table_dat.table_desc.private_keywords,
                            )?;
                        }
                    }
                }
                other => {
                    return Err(TableError::Storage(format!(
                        "partial in-place save does not support data manager type {other}"
                    )));
                }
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
            control.publish(&table_dat)?;
        } else {
            let edit = packed_edit.expect("in-place saves use a plain descriptor or a packed edit");
            edit.publish(&table_dat)?;
            self.note_persisted_write(source_path);
        }
        if let Some(profiler) = profiler.as_mut() {
            profiler.mark("publish");
        }
        drop(cache_invalidation);
        self.inner.refresh_read_metadata(table_dat)?;
        self.inner
            .note_selected_cells_saved(changed_columns, changed_rows.as_deref().unwrap_or(&[]));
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
    ) -> Result<bool, TableError> {
        self.require_column(column)?;
        self.validate_unique_selected_rows(
            patch.present.iter().map(|&(_, row)| row),
            patch.present.len(),
        )?;
        self.patch_single_column_tiled_complex32_in_place(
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
        self.patch_single_column_tiled_complex32_in_place(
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
                )
            },
            |prepared| match fill {
                TiledComplex32RowFill::Slice(values) => prepared.apply_slice(values),
                TiledComplex32RowFill::Constant(value) => prepared.apply_constant(value),
            },
        )
    }

    fn validate_unique_selected_rows(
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

    fn patch_single_column_tiled_complex32_in_place<P>(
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
            apply(prepared)?;
            drop(cache_invalidation);
            self.inner.invalidate_cached_array_column(column);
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
