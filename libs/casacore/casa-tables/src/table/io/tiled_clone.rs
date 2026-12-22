// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

pub(super) fn read_plain_table_dat_for_clone(
    source_path: &Path,
) -> Result<crate::storage::table_control::TableDatContents, TableError> {
    let control_path = source_path.join(crate::storage::TABLE_CONTROL_FILE);
    let table_dat = match crate::storage::table_control::read_table_dat_dispatch(&control_path)? {
        crate::storage::table_control::TableDatResult::Plain(table_dat) => table_dat,
        _ => {
            return Err(TableError::Storage(
                "cloning a tiled column in place only supports plain tables".to_string(),
            ));
        }
    };
    table_dat.require_separate_storage_for_write()?;
    Ok(table_dat)
}

pub(super) fn prepare_tiled_clone_metadata(
    table_dat: &crate::storage::table_control::TableDatContents,
    source_column: &str,
    target_column: &str,
    target_schema_column: &ColumnSchema,
    target_data_manager_name: &str,
    custom_keywords: Option<&RecordValue>,
    require_complex32: bool,
) -> Result<
    (
        crate::storage::table_control::DataManagerEntry,
        crate::storage::table_control::ColumnDescContents,
    ),
    TableError,
> {
    if table_dat
        .table_desc
        .columns
        .iter()
        .any(|desc| desc.col_name == target_column)
    {
        return Err(TableError::Storage(format!(
            "column \"{target_column}\" already exists on disk"
        )));
    }
    let source_desc = table_dat
        .table_desc
        .columns
        .iter()
        .find(|desc| desc.col_name == source_column)
        .ok_or_else(|| TableError::SchemaColumnUnknown {
            column: source_column.to_string(),
        })?;
    let source_plain_column = table_dat
        .column_set
        .columns
        .iter()
        .find(|entry| entry.original_name == source_column)
        .ok_or_else(|| {
            TableError::Storage(format!(
                "column \"{source_column}\" is not bound to an on-disk data manager"
            ))
        })?;
    let source_dm = table_dat
        .column_set
        .data_managers
        .iter()
        .find(|entry| entry.seq_nr == source_plain_column.dm_seq_nr)
        .cloned()
        .ok_or_else(|| {
            TableError::Storage(format!(
                "data manager {} for column \"{source_column}\" is missing",
                source_plain_column.dm_seq_nr
            ))
        })?;
    if !matches!(
        source_dm.type_name.as_str(),
        "TiledColumnStMan" | "TiledShapeStMan" | "TiledCellStMan" | "TiledDataStMan"
    ) {
        return Err(TableError::Storage(format!(
            "column \"{source_column}\" is stored in {}, not a tiled data manager",
            source_dm.type_name
        )));
    }
    let source_group_columns = table_dat
        .column_set
        .columns
        .iter()
        .filter(|entry| entry.dm_seq_nr == source_plain_column.dm_seq_nr)
        .count();
    if source_group_columns != 1 {
        return Err(TableError::Storage(format!(
            "column \"{source_column}\" shares data manager {} with {source_group_columns} columns; clone currently supports single-column tiled managers",
            source_plain_column.dm_seq_nr
        )));
    }
    let mut target_desc =
        crate::storage::table_control::ColumnDescContents::from_column_schema(target_schema_column);
    let target_type = target_desc.require_primitive_type()?;
    if source_desc.require_primitive_type()? != target_type {
        return Err(TableError::Storage(format!(
            "cannot clone \"{source_column}\" into \"{target_column}\" with a different primitive type"
        )));
    }
    if require_complex32 && target_type != casa_core::PrimitiveType::Complex32 {
        return Err(TableError::Storage(format!(
            "Complex32 clone fill requires Complex32 column, got {target_type:?}"
        )));
    }
    target_desc.data_manager_type = source_dm.type_name.clone();
    target_desc.data_manager_group = target_data_manager_name.to_string();
    target_desc.keywords = custom_keywords
        .cloned()
        .unwrap_or_else(|| source_desc.keywords.clone());
    Ok((source_dm, target_desc))
}

/// A newly staged single-column sparse tiled clone whose files exist on disk
/// while its registration in `table.dat` is deferred until full completion.
#[doc(hidden)]
#[derive(Debug)]
pub struct StagedTiledColumnClone {
    table_path: PathBuf,
    column_name: String,
    dm_seq_nr: u32,
    persisted_rows: u64,
    column_desc: crate::storage::table_control::ColumnDescContents,
    plain_column: crate::storage::table_control::PlainColumnEntry,
    data_manager: crate::storage::table_control::DataManagerEntry,
    published: bool,
}

impl StagedTiledColumnClone {
    /// Column name bound to this staged tiled manager.
    pub fn column_name(&self) -> &str {
        &self.column_name
    }

    /// Data-manager sequence number allocated for this staged column.
    pub fn dm_seq_nr(&self) -> u32 {
        self.dm_seq_nr
    }

    /// Publish this staged column into `table.dat` on disk.
    pub fn publish(&mut self, lock: &mut crate::TableWriteLock) -> Result<(), TableError> {
        Self::publish_all(std::slice::from_mut(self), lock)
    }

    /// Atomically publish all unpublished staged columns into `table.dat`.
    pub fn publish_all(
        staged: &mut [Self],
        lock: &mut crate::TableWriteLock,
    ) -> Result<(), TableError> {
        let Some(first) = staged.iter().find(|item| !item.published) else {
            return Ok(());
        };
        let table_path = first.table_path.clone();
        let persisted_rows = first.persisted_rows;
        let mut table_dat = read_plain_table_dat_for_clone(&table_path)?;
        table_dat.set_row_count(persisted_rows);
        for item in staged.iter().filter(|item| !item.published) {
            if item.table_path != table_path {
                return Err(TableError::Storage(
                    "staged tiled columns belong to different tables".to_string(),
                ));
            }
            if table_dat
                .table_desc
                .columns
                .iter()
                .any(|desc| desc.col_name == item.column_name)
            {
                return Err(TableError::Storage(format!(
                    "column \"{}\" already exists on disk",
                    item.column_name
                )));
            }
            append_staged_to_table_dat(&mut table_dat, item);
        }
        let control = StagedTableDat::for_existing_table(&table_path)?;
        lock.record_write();
        control.publish(&table_dat)?;
        crate::storage::tiled_stman::invalidate_shared_tile_cache_for_table(&table_path);
        for item in staged.iter_mut() {
            item.published = true;
        }
        Ok(())
    }

    /// Re-attach any still-unpublished staged columns to `table`'s in-memory
    /// read metadata after another column's fallback save refreshed `table.dat`.
    pub fn attach_all_to_table_metadata(
        staged: &[Self],
        table: &mut Table,
    ) -> Result<(), TableError> {
        let pending: Vec<&Self> = staged.iter().filter(|item| !item.published).collect();
        if pending.is_empty() {
            return Ok(());
        }
        let table_path = &pending[0].table_path;
        let mut table_dat = match table.inner.retained_plain_table_dat().cloned() {
            Some(dat) => dat,
            None => read_plain_table_dat_for_clone(table_path)?,
        };
        let mut changed = false;
        for item in pending {
            if !table_dat
                .table_desc
                .columns
                .iter()
                .any(|desc| desc.col_name == item.column_name)
            {
                append_staged_to_table_dat(&mut table_dat, item);
                changed = true;
            }
        }
        if changed {
            table.inner.refresh_read_metadata(table_dat)?;
        }
        Ok(())
    }

    /// Remove this staged column's on-disk files, and if it was published early
    /// (for a fallback write), atomically detach it from `table.dat` first.
    pub fn rollback(&mut self) -> Result<(), TableError> {
        if self.published {
            let mut table_dat = read_plain_table_dat_for_clone(&self.table_path)?;
            if let Some(index) = table_dat
                .table_desc
                .columns
                .iter()
                .position(|desc| desc.col_name == self.column_name)
            {
                table_dat.table_desc.columns.remove(index);
                table_dat.column_set.columns.remove(index);
            }
            table_dat.names_on_file.remove(&self.column_name);
            table_dat
                .column_set
                .data_managers
                .retain(|dm| dm.seq_nr != self.dm_seq_nr);
            crate::storage::hypercolumn::remove_from_hypercolumns(
                &mut table_dat.table_desc.private_keywords,
                &[self.column_name.as_str()],
            );
            let control = StagedTableDat::for_existing_table(&self.table_path)?;
            control.publish(&table_dat)?;
            self.published = false;
        }
        remove_staged_manager_files(&self.table_path, self.dm_seq_nr)?;
        crate::storage::tiled_stman::invalidate_shared_tile_cache_for_table(&self.table_path);
        Ok(())
    }
}

fn append_staged_to_table_dat(
    table_dat: &mut crate::storage::table_control::TableDatContents,
    item: &StagedTiledColumnClone,
) {
    table_dat.table_desc.columns.push(item.column_desc.clone());
    table_dat.column_set.columns.push(item.plain_column.clone());
    table_dat
        .column_set
        .data_managers
        .push(item.data_manager.clone());
    table_dat.column_set.seq_count = table_dat
        .column_set
        .data_managers
        .iter()
        .map(|dm| dm.seq_nr + 1)
        .max()
        .unwrap_or(1);
}

fn remove_staged_manager_files(table_dir: &Path, seq_nr: u32) -> Result<(), TableError> {
    let prefix = format!("table.f{seq_nr}");
    let entries = match std::fs::read_dir(table_dir) {
        Ok(entries) => entries,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(err) => return Err(crate::storage::StorageError::from(err).into()),
    };
    for entry in entries {
        let entry = entry.map_err(crate::storage::StorageError::from)?;
        let matches = entry.file_name().to_str().is_some_and(|name| {
            name.strip_prefix(&prefix)
                .is_some_and(|rest| rest.is_empty() || rest == "i" || rest.starts_with('_'))
        });
        if matches
            && let Err(err) = std::fs::remove_file(entry.path())
            && err.kind() != std::io::ErrorKind::NotFound
        {
            return Err(crate::storage::StorageError::from(err).into());
        }
    }
    Ok(())
}

impl Table {
    pub(crate) fn stage_added_tiled_column_clone_sparse(
        &mut self,
        source_column: &str,
        target_column: &str,
        target_data_manager_name: &str,
        lock: Option<&crate::TableWriteLock>,
    ) -> Result<StagedTiledColumnClone, TableError> {
        if self.kind != TableKind::Plain {
            return Err(TableError::Storage(
                "staging a sparse tiled column clone requires a plain disk-backed table"
                    .to_string(),
            ));
        }
        if self.virtual_columns.contains(source_column)
            || self.virtual_columns.contains(target_column)
            || !self.virtual_bindings.is_empty()
        {
            return Err(TableError::Storage(
                "staging a sparse tiled column clone does not support virtual columns".to_string(),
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

        let auto_unlock = self.begin_plan_write("stage_added_tiled_column_clone_sparse", lock)?;
        let result = (|| {
            let mut table_dat = read_plain_table_dat_for_clone(&source_path)?;
            let persisted_rows = self.require_persisted_rows(&source_path, &table_dat)?;
            table_dat.set_row_count(persisted_rows);
            let mut mem_table_dat = self
                .inner
                .retained_plain_table_dat()
                .cloned()
                .unwrap_or(table_dat);
            mem_table_dat.set_row_count(persisted_rows);
            let (source_dm, target_desc) = prepare_tiled_clone_metadata(
                &mem_table_dat,
                source_column,
                target_column,
                &target_schema_column,
                target_data_manager_name,
                self.inner.column_keywords(target_column),
                false,
            )?;
            let source_seq_nr = source_dm.seq_nr;
            let max_dat_seq = mem_table_dat
                .column_set
                .data_managers
                .iter()
                .map(|dm| dm.seq_nr)
                .max();
            let max_dm_info_seq = self.dm_info.iter().map(|dm| dm.seq_nr).max();
            let target_seq_nr = max_dat_seq.max(max_dm_info_seq).map_or(0, |seq| seq + 1);
            crate::storage::tiled_stman::clone_tiled_manager_sparse(
                &source_path,
                source_seq_nr,
                target_seq_nr,
                target_data_manager_name,
            )?;

            let plain_column = crate::storage::table_control::PlainColumnEntry {
                original_name: target_column.to_string(),
                dm_seq_nr: target_seq_nr,
                is_array: true,
            };
            let data_manager = crate::storage::table_control::DataManagerEntry {
                type_name: source_dm.type_name.clone(),
                seq_nr: target_seq_nr,
                data: source_dm.data,
            };
            let staged = StagedTiledColumnClone {
                table_path: source_path,
                column_name: target_column.to_string(),
                dm_seq_nr: target_seq_nr,
                persisted_rows,
                column_desc: target_desc,
                plain_column,
                data_manager,
                published: false,
            };
            append_staged_to_table_dat(&mut mem_table_dat, &staged);
            self.dm_info.push(crate::storage::DataManagerInfo {
                dm_type: source_dm.type_name,
                name: target_data_manager_name.to_string(),
                seq_nr: target_seq_nr,
                columns: vec![target_column.to_string()],
            });
            self.inner.note_added_column_saved(target_column);
            self.inner.refresh_read_metadata(mem_table_dat)?;
            Ok(staged)
        })();
        if result.is_ok() {
            self.observe_guard_publication(lock);
        }
        self.finish_write_operation(auto_unlock, result)
    }

    /// Prepare a lock-free private `.tsm` staging writer for a newly created
    /// `Complex32` column (e.g. `CORRECTED_DATA`) cloned from `source_column`'s
    /// tiled layout. Writes happen inside a private temporary directory under
    /// the table directory; dropping the returned handle without calling
    /// [`Table::publish_staged_tiled_complex32_column`] removes all staged files.
    #[doc(hidden)]
    pub fn prepare_staged_tiled_complex32_column(
        &self,
        source_column: &str,
        target_column: &str,
        target_data_manager_name: &str,
        max_run_bytes: usize,
    ) -> Result<Option<StagedTiledComplex32Column>, TableError> {
        if self.kind != TableKind::Plain
            || self.virtual_columns.contains(source_column)
            || self.virtual_columns.contains(target_column)
            || !self.virtual_bindings.is_empty()
            || self.inner.rows_are_loaded()
            || self.inner.rows_reshaped()
            || self.row_count() == 0
        {
            return Ok(None);
        }
        let Some(source_path) = self.source_path.as_ref() else {
            return Ok(None);
        };
        let Some(metadata) = self.inner.retained_read_metadata()? else {
            return Ok(None);
        };
        if metadata.table_dat.uses_multifile()
            || metadata
                .table_dat
                .table_desc
                .columns
                .iter()
                .any(|desc| desc.col_name == target_column)
        {
            return Ok(None);
        }
        let Some(group) = self.dm_info.iter().find(|dm| {
            dm.columns.len() == 1
                && dm.columns[0] == source_column
                && matches!(dm.dm_type.as_str(), "TiledShapeStMan" | "TiledColumnStMan")
        }) else {
            return Ok(None);
        };
        let Some(files) = crate::storage::tiled_stman::StagedTiledComplex32Files::prepare(
            source_path,
            source_column,
            target_column,
            target_data_manager_name,
            group.seq_nr,
            &group.dm_type,
            self.row_count(),
            max_run_bytes,
        )?
        else {
            return Ok(None);
        };
        Ok(Some(StagedTiledComplex32Column { files }))
    }

    /// Atomically move a completed [`StagedTiledComplex32Column`]'s `.tsm`
    /// files into this table directory and register the column in `table.dat`.
    #[doc(hidden)]
    pub fn publish_staged_tiled_complex32_column(
        &mut self,
        mut staged: StagedTiledComplex32Column,
        mut lock: Option<&mut crate::TableWriteLock>,
    ) -> Result<(), TableError> {
        if self.kind != TableKind::Plain {
            return Err(TableError::Storage(
                "publishing a staged tiled column requires a plain disk-backed table".to_string(),
            ));
        }
        let source_path = self
            .source_path
            .as_ref()
            .ok_or_else(|| TableError::Storage("table has no source path".to_string()))?
            .clone();
        if source_path != staged.files.table_path {
            return Err(TableError::Storage(
                "staged tiled column belongs to a different table path".to_string(),
            ));
        }
        let target_column = staged.files.target_column.clone();
        let source_column = staged.files.source_column.clone();
        let target_dm_name = staged.files.target_dm_name.clone();
        let target_schema_column = self
            .inner
            .schema()
            .and_then(|schema| schema.column(&target_column))
            .cloned()
            .ok_or_else(|| TableError::SchemaColumnUnknown {
                column: target_column.clone(),
            })?;
        let auto_unlock =
            self.begin_plan_write("publish_staged_tiled_complex32_column", lock.as_deref())?;
        let result = (|| {
            let mut table_dat = read_plain_table_dat_for_clone(&source_path)?;
            let persisted_rows = self.require_persisted_rows(&source_path, &table_dat)?;
            table_dat.set_row_count(persisted_rows);
            let mut mem_table_dat = self
                .inner
                .retained_plain_table_dat()
                .cloned()
                .unwrap_or_else(|| table_dat.clone());
            mem_table_dat.set_row_count(persisted_rows);
            let (source_dm, target_desc) = prepare_tiled_clone_metadata(
                &table_dat,
                &source_column,
                &target_column,
                &target_schema_column,
                &target_dm_name,
                self.inner.column_keywords(&target_column),
                true,
            )?;
            if source_dm.seq_nr != staged.files.source_dm_seq_nr {
                return Err(TableError::Storage(format!(
                    "source column \"{source_column}\" data manager changed before commit"
                )));
            }
            let max_dat_seq = table_dat
                .column_set
                .data_managers
                .iter()
                .map(|dm| dm.seq_nr)
                .max();
            let max_dm_info_seq = self.dm_info.iter().map(|dm| dm.seq_nr).max();
            let target_seq_nr = max_dat_seq.max(max_dm_info_seq).map_or(0, |seq| seq + 1);
            let moves = staged.files.prepare_commit_files(target_seq_nr)?;
            for (src, dst) in moves {
                if let Err(err) = std::fs::rename(&src, &dst) {
                    let _ = remove_staged_manager_files(&source_path, target_seq_nr);
                    return Err(crate::storage::StorageError::from(err).into());
                }
            }
            let plain_column = crate::storage::table_control::PlainColumnEntry {
                original_name: target_column.clone(),
                dm_seq_nr: target_seq_nr,
                is_array: true,
            };
            let data_manager = crate::storage::table_control::DataManagerEntry {
                type_name: source_dm.type_name.clone(),
                seq_nr: target_seq_nr,
                data: source_dm.data,
            };
            let staged_meta = StagedTiledColumnClone {
                table_path: source_path.clone(),
                column_name: target_column.clone(),
                dm_seq_nr: target_seq_nr,
                persisted_rows,
                column_desc: target_desc,
                plain_column,
                data_manager,
                published: false,
            };
            append_staged_to_table_dat(&mut table_dat, &staged_meta);
            let control = StagedTableDat::for_existing_table(&source_path)?;
            if let Some(guard) = lock.as_deref_mut() {
                guard.record_write();
            }
            self.note_persisted_write(&source_path);
            if let Err(err) = control.publish(&table_dat) {
                let _ = remove_staged_manager_files(&source_path, target_seq_nr);
                return Err(err.into());
            }
            crate::storage::tiled_stman::invalidate_shared_tile_cache_for_table(&source_path);
            append_staged_to_table_dat(&mut mem_table_dat, &staged_meta);
            self.dm_info.push(crate::storage::DataManagerInfo {
                dm_type: source_dm.type_name,
                name: target_dm_name,
                seq_nr: target_seq_nr,
                columns: vec![target_column.clone()],
            });
            self.inner.note_added_column_saved(&target_column);
            self.inner.refresh_read_metadata(mem_table_dat)
        })();
        if result.is_ok() {
            self.observe_guard_publication(lock.as_deref());
        }
        self.finish_write_operation(auto_unlock, result)
    }

    /// Return the 2-D cell-shape histogram in O(cubes + row-map intervals) for
    /// a single-column tiled array column when every row is defined on disk.
    #[doc(hidden)]
    #[allow(clippy::type_complexity)]
    pub fn tiled_2d_shape_histogram(
        &self,
        column: &str,
    ) -> Result<Option<Vec<([usize; 2], usize)>>, TableError> {
        let Some((source_path, group, metadata)) = self.standalone_tiled_read_target(column)?
        else {
            return Ok(None);
        };
        Ok(crate::storage::tiled_stman::tiled_2d_shape_histogram(
            source_path,
            group.seq_nr,
            &group.dm_type,
            &metadata.tiled,
            self.row_count(),
        )?)
    }

    /// Check whether `column` can be raw-cloned directly into a standalone
    /// `TiledShapeStMan` `Bool` column without unpacking or repacking.
    #[doc(hidden)]
    pub fn can_clone_tiled_bool_column(&self, column: &str) -> Result<bool, TableError> {
        let Some((source_path, group, metadata)) = self.standalone_tiled_read_target(column)?
        else {
            return Ok(false);
        };
        Ok(crate::storage::tiled_stman::can_clone_tiled_bool_manager(
            source_path,
            group.seq_nr,
            &group.dm_type,
            &metadata.tiled,
            self.row_count(),
        )?)
    }

    /// Raw-copy a standalone single-column tiled `Bool` column (`TiledShapeStMan`
    /// or `TiledColumnStMan`) into a destination table directory whose `table.dat`
    /// already declares `dest_column` as a deferred `TiledShapeStMan` column.
    #[doc(hidden)]
    pub fn clone_tiled_bool_column_to_deferred(
        &self,
        column: &str,
        dest_dir: &Path,
        dest_column: &str,
    ) -> Result<bool, TableError> {
        let Some((source_path, group, metadata)) = self.standalone_tiled_read_target(column)?
        else {
            return Ok(false);
        };
        let dest_dat = read_plain_table_dat_for_clone(dest_dir)?;
        let Some(dest_plain) = dest_dat
            .column_set
            .columns
            .iter()
            .find(|entry| entry.original_name == dest_column)
        else {
            return Ok(false);
        };
        let Some(dest_dm) = dest_dat
            .column_set
            .data_managers
            .iter()
            .find(|dm| dm.seq_nr == dest_plain.dm_seq_nr)
        else {
            return Ok(false);
        };
        if dest_dm.type_name != "TiledShapeStMan" {
            return Ok(false);
        }
        let dest_dm_name = dest_dat
            .table_desc
            .columns
            .iter()
            .find(|desc| desc.col_name == dest_column)
            .map(|desc| desc.data_manager_group.as_str())
            .filter(|name| !name.is_empty())
            .unwrap_or(dest_column);
        Ok(
            crate::storage::tiled_stman::clone_tiled_bool_manager_to_dir(
                source_path,
                group.seq_nr,
                &group.dm_type,
                &metadata.tiled,
                self.row_count(),
                dest_dir,
                dest_plain.dm_seq_nr,
                dest_dm_name,
                dest_dat.big_endian,
            )?,
        )
    }

    fn standalone_tiled_read_target(
        &self,
        column: &str,
    ) -> Result<
        Option<(
            &Path,
            &crate::storage::DataManagerInfo,
            &crate::storage::RetainedTableReadMetadata,
        )>,
        TableError,
    > {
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
            return Ok(None);
        }
        let Some(source_path) = self.source_path.as_deref() else {
            return Ok(None);
        };
        let Some(group) = self.dm_info.iter().find(|dm| {
            dm.columns.len() == 1
                && dm.columns[0] == column
                && matches!(dm.dm_type.as_str(), "TiledShapeStMan" | "TiledColumnStMan")
        }) else {
            return Ok(None);
        };
        let Some(metadata) = self.inner.retained_read_metadata()? else {
            return Ok(None);
        };
        if metadata.table_dat.uses_multifile() {
            return Ok(None);
        }
        Ok(Some((source_path, group, metadata)))
    }

    pub(crate) fn patch_tiled_columns_batch_in_place(
        &mut self,
        rows: &[usize],
        specs: &[TiledColumnPatchSpec<'_>],
        caches: &mut std::collections::HashMap<String, crate::TiledPatchFileCache>,
        lock: Option<&crate::TableWriteLock>,
        max_run_bytes: usize,
    ) -> Result<Vec<bool>, TableError> {
        let mut applied = vec![false; specs.len()];
        if specs.is_empty() {
            return Ok(applied);
        }
        for spec in specs {
            self.require_column(spec.column)?;
        }
        self.validate_unique_selected_rows(rows.iter().copied(), rows.len())?;
        if self.kind != TableKind::Plain
            || !self.virtual_bindings.is_empty()
            || self.inner.rows_are_loaded()
            || self.inner.rows_reshaped()
            || self.row_count() == 0
        {
            return Ok(applied);
        }
        let Some(source_path) = self.source_path.clone() else {
            return Ok(applied);
        };
        let auto_unlock = self.begin_plan_write("patch tiled columns batch", lock)?;
        let result = (|| {
            let mut eligible = Vec::new();
            let mut seen_seq_nrs = std::collections::HashSet::new();
            {
                let Some(metadata) = self.inner.retained_read_metadata()? else {
                    return Ok(applied);
                };
                if metadata.table_dat.uses_multifile() {
                    return Ok(applied);
                }
                self.require_persisted_rows(&source_path, &metadata.table_dat)?;
                for (idx, spec) in specs.iter().enumerate() {
                    if self.virtual_columns.contains(spec.column)
                        || self
                            .inner
                            .pending_array_cells(spec.column)
                            .is_some_and(|pending| !pending.is_empty())
                    {
                        continue;
                    }
                    let Some(group) = self.dm_info.iter().find(|dm| {
                        dm.columns.len() == 1
                            && dm.columns[0] == spec.column
                            && matches!(dm.dm_type.as_str(), "TiledShapeStMan" | "TiledColumnStMan")
                    }) else {
                        continue;
                    };
                    if seen_seq_nrs.insert(group.seq_nr) {
                        eligible.push((idx, group.clone()));
                    }
                }
            }
            if eligible.is_empty() {
                return Ok(applied);
            }
            let effective_budget = if max_run_bytes == 0 {
                DEFAULT_BATCH_RUN_BUDGET_BYTES
            } else {
                max_run_bytes
            };
            let total_tile_bytes = eligible.iter().fold(0usize, |acc, &(idx, _)| {
                let col_tile = self
                    .array_column_tile_bytes(specs[idx].column)
                    .ok()
                    .flatten()
                    .unwrap_or(effective_budget.saturating_add(1));
                acc.saturating_add(col_tile)
            });
            let can_parallel = eligible.len() > 1 && total_tile_bytes <= effective_budget;
            if !can_parallel {
                let mut verified_table = false;
                for (idx, group) in eligible {
                    let spec = specs[idx];
                    let prepared = {
                        let Some(metadata) = self.inner.retained_read_metadata()? else {
                            continue;
                        };
                        prepare_batch_column(
                            &source_path,
                            &group,
                            &metadata.tiled,
                            rows,
                            spec.values,
                            max_run_bytes,
                        )?
                    };
                    let Some(prepared) = prepared else {
                        continue;
                    };
                    if !verified_table {
                        StagedTableDat::verify_existing_regular(&source_path)?;
                        self.note_persisted_write(&source_path);
                        verified_table = true;
                    }
                    let single_manager = [group];
                    let cache_invalidation = super::persist_rows::TileManagerInvalidation {
                        table: &source_path,
                        managers: &single_manager,
                    };
                    let cache = caches.entry(spec.column.to_string()).or_default();
                    let exec_res = prepared.apply(cache);
                    cache.release_run_buf();
                    exec_res?;
                    drop(cache_invalidation);
                    self.inner.invalidate_cached_array_column(spec.column);
                    applied[idx] = true;
                }
                return Ok(applied);
            }

            let per_col_budget = (effective_budget / eligible.len()).max(1);
            let mut prepared_work = Vec::with_capacity(eligible.len());
            let mut managers = Vec::with_capacity(eligible.len());
            {
                let Some(metadata) = self.inner.retained_read_metadata()? else {
                    return Ok(applied);
                };
                for (idx, group) in eligible {
                    let spec = specs[idx];
                    let Some(prepared) = prepare_batch_column(
                        &source_path,
                        &group,
                        &metadata.tiled,
                        rows,
                        spec.values,
                        per_col_budget,
                    )?
                    else {
                        continue;
                    };
                    applied[idx] = true;
                    managers.push(group);
                    prepared_work.push((spec.column, prepared));
                }
            }
            if prepared_work.is_empty() {
                return Ok(applied);
            }
            StagedTableDat::verify_existing_regular(&source_path)?;
            self.note_persisted_write(&source_path);
            let cache_invalidation = super::persist_rows::TileManagerInvalidation {
                table: &source_path,
                managers: &managers,
            };
            let mut work_with_caches: Vec<(
                &str,
                Option<PreparedBatchColumn<'_>>,
                crate::TiledPatchFileCache,
            )> = prepared_work
                .into_iter()
                .map(|(col, prep)| {
                    let cache = caches.remove(col).unwrap_or_default();
                    (col, Some(prep), cache)
                })
                .collect();
            let exec_result = execute_batch_column_writes(&mut work_with_caches, effective_budget);
            let cols_applied: Vec<&str> = work_with_caches
                .into_iter()
                .map(|(col, _, cache)| {
                    caches.insert(col.to_string(), cache);
                    col
                })
                .collect();
            exec_result?;
            drop(cache_invalidation);
            for col in cols_applied {
                self.inner.invalidate_cached_array_column(col);
            }
            Ok(applied)
        })();
        if let Ok(ref flags) = result
            && flags.iter().any(|&ok| ok)
        {
            self.observe_guard_publication(lock);
        }
        self.finish_write_operation(auto_unlock, result)
    }
}

/// Lock-free private `.tsm` staging handle for a newly created `Complex32`
/// tiled column. Drops and deletes its private staging directory automatically
/// unless published via [`Table::publish_staged_tiled_complex32_column`].
#[doc(hidden)]
#[derive(Debug)]
pub struct StagedTiledComplex32Column {
    files: crate::storage::tiled_stman::StagedTiledComplex32Files,
}

impl StagedTiledComplex32Column {
    /// Target column name being staged.
    pub fn target_column(&self) -> &str {
        &self.files.target_column
    }

    /// Write packed `[row][channel][correlation]` cells for `rows` directly
    /// into the private staged `.tsm` files.
    pub fn write_rows(
        &mut self,
        rows: &[usize],
        cell_shape: [usize; 2],
        values: &[casa_core::Complex32],
    ) -> Result<bool, TableError> {
        Ok(self.files.write_rows(rows, cell_shape, values)?)
    }

    /// Write a repeated constant `Complex32` value for `rows` directly into
    /// the private staged `.tsm` files.
    pub fn write_constant(
        &mut self,
        rows: &[usize],
        cell_shape: [usize; 2],
        value: casa_core::Complex32,
    ) -> Result<bool, TableError> {
        Ok(self.files.write_constant(rows, cell_shape, value)?)
    }
}

/// Borrowed payload for one direct tiled column patch in a multi-column batch.
#[doc(hidden)]
#[derive(Clone, Copy)]
pub enum TiledColumnPatchValues<'a> {
    Complex32Slice {
        cell_shape: [usize; 2],
        values: &'a [casa_core::Complex32],
    },
    Complex32Constant {
        cell_shape: [usize; 2],
        value: casa_core::Complex32,
    },
    Float32Slice {
        cell_shape: [usize; 2],
        values: &'a [f32],
    },
    BoolSlice {
        cell_shape: [usize; 2],
        values: &'a [bool],
    },
    BoolConstant {
        cell_shape: [usize; 2],
        value: bool,
    },
    BoolRowConstants {
        cell_shape: [usize; 2],
        row_values: &'a [bool],
    },
    BoolPackedBits {
        cell_shape: [usize; 2],
        row_bytes: usize,
        bytes: &'a [u8],
    },
    Float32Vec1DSlice {
        cell_len: usize,
        values: &'a [f32],
    },
}

/// Column name and payload pair for [`TablePatch::patch_tiled_columns_batch`].
#[doc(hidden)]
#[derive(Clone, Copy)]
pub struct TiledColumnPatchSpec<'a> {
    pub column: &'a str,
    pub values: TiledColumnPatchValues<'a>,
}

enum PreparedBatchColumn<'a> {
    Complex32Slice(
        crate::storage::tiled_stman::PreparedTiledComplex32RowsPatch,
        &'a [casa_core::Complex32],
    ),
    Complex32Constant(
        crate::storage::tiled_stman::PreparedTiledComplex32RowsPatch,
        casa_core::Complex32,
    ),
    Float32Slice(
        crate::storage::tiled_stman::PreparedTiledFloat32RowsPatch,
        &'a [f32],
    ),
    BoolSlice(
        crate::storage::tiled_stman::PreparedTiledBoolRowsPatch,
        &'a [bool],
    ),
    BoolConstant(
        crate::storage::tiled_stman::PreparedTiledBoolRowsPatch,
        bool,
    ),
    BoolRowConstants(
        crate::storage::tiled_stman::PreparedTiledBoolRowsPatch,
        &'a [bool],
    ),
    BoolPackedBits {
        patch: crate::storage::tiled_stman::PreparedTiledBoolRowsPatch,
        row_bytes: usize,
        bytes: &'a [u8],
    },
    Float32Vec1DSlice(
        crate::storage::tiled_stman::PreparedTiledFloat32Vec1DRowsPatch,
        &'a [f32],
    ),
}

impl PreparedBatchColumn<'_> {
    fn max_tile_bytes(&self) -> usize {
        match self {
            Self::Complex32Slice(p, _) | Self::Complex32Constant(p, _) => p.max_tile_bytes(),
            Self::Float32Slice(p, _) => p.max_tile_bytes(),
            Self::BoolSlice(p, _)
            | Self::BoolConstant(p, _)
            | Self::BoolRowConstants(p, _)
            | Self::BoolPackedBits { patch: p, .. } => p.max_tile_bytes(),
            Self::Float32Vec1DSlice(p, _) => p.max_tile_bytes(),
        }
    }

    fn set_max_run_bytes(&mut self, bytes: usize) {
        match self {
            Self::Complex32Slice(p, _) | Self::Complex32Constant(p, _) => {
                p.set_max_run_bytes(bytes);
            }
            Self::Float32Slice(p, _) => p.set_max_run_bytes(bytes),
            Self::BoolSlice(p, _)
            | Self::BoolConstant(p, _)
            | Self::BoolRowConstants(p, _)
            | Self::BoolPackedBits { patch: p, .. } => p.set_max_run_bytes(bytes),
            Self::Float32Vec1DSlice(p, _) => p.set_max_run_bytes(bytes),
        }
    }

    fn apply(
        self,
        cache: &mut crate::TiledPatchFileCache,
    ) -> Result<(), crate::storage::StorageError> {
        match self {
            Self::Complex32Slice(p, values) => p.apply_slice_with_cache(values, Some(cache)),
            Self::Complex32Constant(p, value) => p.apply_constant_with_cache(value, Some(cache)),
            Self::Float32Slice(p, values) => p.apply_slice_with_cache(values, Some(cache)),
            Self::BoolSlice(p, values) => p.apply_slice_with_cache(values, Some(cache)),
            Self::BoolConstant(p, value) => p.apply_constant_with_cache(value, Some(cache)),
            Self::BoolRowConstants(p, values) => {
                p.apply_row_constants_with_cache(values, Some(cache))
            }
            Self::BoolPackedBits {
                patch,
                row_bytes,
                bytes,
            } => patch.apply_packed_bits_with_cache(row_bytes, bytes, Some(cache)),
            Self::Float32Vec1DSlice(p, values) => p.apply_slice_with_cache(values, Some(cache)),
        }
    }
}

fn prepare_batch_column<'a>(
    source_path: &Path,
    group: &crate::storage::DataManagerInfo,
    tiled: &crate::storage::TiledReadMetadata,
    rows: &[usize],
    values: TiledColumnPatchValues<'a>,
    max_run_bytes: usize,
) -> Result<Option<PreparedBatchColumn<'a>>, crate::storage::StorageError> {
    Ok(match values {
        TiledColumnPatchValues::Complex32Slice { cell_shape, values } => {
            crate::storage::tiled_stman::prepare_tiled_column_complex32_rows(
                source_path,
                group.seq_nr,
                &group.dm_type,
                tiled,
                rows,
                cell_shape,
                max_run_bytes,
            )?
            .map(|p| PreparedBatchColumn::Complex32Slice(p, values))
        }
        TiledColumnPatchValues::Complex32Constant { cell_shape, value } => {
            crate::storage::tiled_stman::prepare_tiled_column_complex32_rows(
                source_path,
                group.seq_nr,
                &group.dm_type,
                tiled,
                rows,
                cell_shape,
                max_run_bytes,
            )?
            .map(|p| PreparedBatchColumn::Complex32Constant(p, value))
        }
        TiledColumnPatchValues::Float32Slice { cell_shape, values } => {
            crate::storage::tiled_stman::prepare_tiled_column_float32_rows(
                source_path,
                group.seq_nr,
                &group.dm_type,
                tiled,
                rows,
                cell_shape,
                max_run_bytes,
            )?
            .map(|p| PreparedBatchColumn::Float32Slice(p, values))
        }
        TiledColumnPatchValues::BoolSlice { cell_shape, values } => {
            crate::storage::tiled_stman::prepare_tiled_column_bool_rows(
                source_path,
                group.seq_nr,
                &group.dm_type,
                tiled,
                rows,
                cell_shape,
                max_run_bytes,
            )?
            .map(|p| PreparedBatchColumn::BoolSlice(p, values))
        }
        TiledColumnPatchValues::BoolConstant { cell_shape, value } => {
            crate::storage::tiled_stman::prepare_tiled_column_bool_rows(
                source_path,
                group.seq_nr,
                &group.dm_type,
                tiled,
                rows,
                cell_shape,
                max_run_bytes,
            )?
            .map(|p| PreparedBatchColumn::BoolConstant(p, value))
        }
        TiledColumnPatchValues::BoolRowConstants {
            cell_shape,
            row_values,
        } => crate::storage::tiled_stman::prepare_tiled_column_bool_rows(
            source_path,
            group.seq_nr,
            &group.dm_type,
            tiled,
            rows,
            cell_shape,
            max_run_bytes,
        )?
        .map(|p| PreparedBatchColumn::BoolRowConstants(p, row_values)),
        TiledColumnPatchValues::BoolPackedBits {
            cell_shape,
            row_bytes,
            bytes,
        } => crate::storage::tiled_stman::prepare_tiled_column_bool_rows(
            source_path,
            group.seq_nr,
            &group.dm_type,
            tiled,
            rows,
            cell_shape,
            max_run_bytes,
        )?
        .map(|patch| PreparedBatchColumn::BoolPackedBits {
            patch,
            row_bytes,
            bytes,
        }),
        TiledColumnPatchValues::Float32Vec1DSlice { cell_len, values } => {
            crate::storage::tiled_stman::prepare_tiled_column_float32_vec1d_rows(
                source_path,
                group.seq_nr,
                &group.dm_type,
                tiled,
                rows,
                cell_len,
                max_run_bytes,
            )?
            .map(|p| PreparedBatchColumn::Float32Vec1DSlice(p, values))
        }
    })
}

const DEFAULT_BATCH_RUN_BUDGET_BYTES: usize = 8 * 1024 * 1024;

fn execute_batch_column_writes(
    work: &mut [(
        &str,
        Option<PreparedBatchColumn<'_>>,
        crate::TiledPatchFileCache,
    )],
    max_run_bytes: usize,
) -> Result<(), crate::storage::StorageError> {
    let effective_budget = if max_run_bytes == 0 {
        DEFAULT_BATCH_RUN_BUDGET_BYTES
    } else {
        max_run_bytes
    };
    let total_min_tile_bytes: usize = work
        .iter()
        .filter_map(|(_, prep, _)| prep.as_ref())
        .map(PreparedBatchColumn::max_tile_bytes)
        .fold(0usize, usize::saturating_add);
    if work.len() <= 1 || total_min_tile_bytes > effective_budget {
        for (_, prep, cache) in work.iter_mut() {
            if let Some(prep) = prep.take() {
                let res = prep.apply(cache);
                cache.release_run_buf();
                res?;
            }
        }
        return Ok(());
    }
    let per_col_budget = (effective_budget / work.len()).max(1);
    let results: Vec<Result<(), crate::storage::StorageError>> = std::thread::scope(|scope| {
        let handles: Vec<_> = work
            .iter_mut()
            .map(|(_, prep, cache)| {
                let mut prep = prep.take();
                if let Some(p) = prep.as_mut() {
                    p.set_max_run_bytes(per_col_budget);
                }
                scope.spawn(move || {
                    if let Some(prep) = prep {
                        let res = prep.apply(cache);
                        cache.release_run_buf();
                        res
                    } else {
                        Ok(())
                    }
                })
            })
            .collect();
        handles
            .into_iter()
            .map(|h| h.join().expect("tiled column patch worker panicked"))
            .collect()
    });
    for res in results {
        res?;
    }
    Ok(())
}
