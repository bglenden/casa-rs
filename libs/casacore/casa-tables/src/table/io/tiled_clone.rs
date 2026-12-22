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
}
