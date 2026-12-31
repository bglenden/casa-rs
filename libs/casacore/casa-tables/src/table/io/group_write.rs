// SPDX-License-Identifier: LGPL-3.0-or-later
//! Per-manager writes for a validated row selection. The caller holds the
//! table lock and publishes the shared descriptor after all groups succeed.
use super::*;
use crate::storage::{
    DataManagerInfo, incremental_stman, standard_stman, stman_aipsio,
    table_control::{ColumnDescContents, StagedTableDat, TableDatContents},
    tiled_stman,
};

pub(super) fn preflight_groups(
    affected_groups: &[DataManagerInfo],
    table_dat: &TableDatContents,
) -> Result<(), TableError> {
    for group in affected_groups {
        let has_col = table_dat
            .table_desc
            .columns
            .iter()
            .any(|desc| group.columns.iter().any(|col| col == &desc.col_name));
        if !has_col {
            return Err(TableError::Storage(format!(
                "data manager group {} has no columns in current table.dat",
                group.seq_nr
            )));
        }
        match group.dm_type.as_str() {
            "StManAipsIO" | "StandardStMan" | "IncrementalStMan" | "TiledColumnStMan"
            | "TiledShapeStMan" | "TiledCellStMan" | "TiledDataStMan" => {}
            other => {
                return Err(TableError::Storage(format!(
                    "partial in-place save does not support data manager type {other}"
                )));
            }
        }
    }
    Ok(())
}

pub(super) struct SelectedRows<'a> {
    pub(super) table: &'a Table,
    pub(super) source_path: &'a Path,
    pub(super) storage_path: &'a Path,
    pub(super) columns: &'a std::collections::HashSet<&'a str>,
    pub(super) rows: Option<&'a [usize]>,
    pub(super) stage_fallbacks: bool,
}

pub(super) struct GroupStage<'a> {
    table_dir: &'a Path,
    staged: Option<tempfile::TempDir>,
    replaced_sequences: Vec<u32>,
}

impl<'a> GroupStage<'a> {
    pub(super) fn new(table_dir: &'a Path) -> Self {
        Self {
            table_dir,
            staged: None,
            replaced_sequences: Vec::new(),
        }
    }

    pub(super) fn has_staged_files(&self) -> bool {
        self.staged.is_some()
    }

    fn stage_dir(&mut self) -> Result<&Path, TableError> {
        if self.staged.is_none() {
            let dir = tempfile::Builder::new()
                .prefix(".casa-rs-group-stage-")
                .tempdir_in(self.table_dir)
                .map_err(crate::storage::StorageError::from)?;
            self.staged = Some(dir);
        }
        Ok(self.staged.as_ref().expect("stage initialized").path())
    }

    /// Publish staged manager files preserving live inode identity, remove
    /// stale indirect array files for replaced sequences, and commit `table.dat`
    /// last. Restores modified or removed files on error while preserving
    /// unwritten managers' shared tile cache entries.
    pub(super) fn publish(
        self,
        control: StagedTableDat<'_>,
        table_dat: &TableDatContents,
    ) -> Result<(), TableError> {
        let Some(staged_dir) = self.staged else {
            control.publish(table_dat)?;
            return Ok(());
        };
        let staging = staged_dir.path();
        let mut entries = std::fs::read_dir(staging)
            .map_err(crate::storage::StorageError::from)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(crate::storage::StorageError::from)?;
        entries.sort_by_key(std::fs::DirEntry::file_name);
        let staged_files: Vec<(PathBuf, std::ffi::OsString)> = entries
            .into_iter()
            .map(|entry| (entry.path(), entry.file_name()))
            .collect();
        let staged_names: std::collections::BTreeSet<std::ffi::OsString> =
            staged_files.iter().map(|(_, name)| name.clone()).collect();

        let commit = control.stage_contents(table_dat)?;
        let backup_dir = tempfile::Builder::new()
            .prefix(".casa-rs-group-backup-")
            .tempdir_in(self.table_dir)
            .map_err(crate::storage::StorageError::from)?;

        enum Applied {
            Rewritten { target: PathBuf, backup: PathBuf },
            Created { target: PathBuf },
            Removed { target: PathBuf, backup: PathBuf },
        }

        let mut applied: Vec<Applied> = Vec::new();
        let rollback = |applied: Vec<Applied>| {
            for item in applied.into_iter().rev() {
                match item {
                    Applied::Rewritten { target, backup } => {
                        if let (Ok(mut dst), Ok(mut src)) = (
                            std::fs::OpenOptions::new().write(true).open(&target),
                            std::fs::File::open(&backup),
                        ) {
                            let _ =
                                std::io::copy(&mut src, &mut dst).and_then(|len| dst.set_len(len));
                        }
                    }
                    Applied::Created { target } => {
                        let _ = std::fs::remove_file(&target);
                    }
                    Applied::Removed { target, backup } => {
                        let _ = std::fs::rename(&backup, &target);
                    }
                }
            }
        };

        let apply_all = || -> std::io::Result<()> {
            for (staged, name) in &staged_files {
                let target = self.table_dir.join(name);
                match target.symlink_metadata() {
                    Ok(_) => {
                        let backup = backup_dir.path().join(name);
                        std::fs::copy(&target, &backup)?;
                        let mut dst = std::fs::OpenOptions::new()
                            .read(true)
                            .write(true)
                            .open(&target)?;
                        let mut src = std::fs::File::open(staged)?;
                        applied.push(Applied::Rewritten {
                            target: target.clone(),
                            backup,
                        });
                        let len = std::io::copy(&mut src, &mut dst)?;
                        dst.set_len(len)?;
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                        std::fs::rename(staged, &target)?;
                        applied.push(Applied::Created { target });
                    }
                    Err(error) => return Err(error),
                }
            }
            for &seq_nr in &self.replaced_sequences {
                let indirect = std::ffi::OsString::from(format!("table.f{seq_nr}i"));
                if staged_names.contains(&indirect) {
                    continue;
                }
                let target = self.table_dir.join(&indirect);
                match target.symlink_metadata() {
                    Ok(_) => {
                        let backup = backup_dir.path().join(&indirect);
                        std::fs::rename(&target, &backup)?;
                        applied.push(Applied::Removed { target, backup });
                    }
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                    Err(error) => return Err(error),
                }
            }
            commit.publish()
        };

        if let Err(error) = apply_all() {
            rollback(applied);
            return Err(crate::storage::StorageError::from(error).into());
        }
        Ok(())
    }
}

impl<'a> SelectedRows<'a> {
    /// Returns `true` when this group wrote directly to live storage via a
    /// sparse in-place update, or `false` when its rewrite was staged.
    pub(super) fn write(
        &self,
        group: &DataManagerInfo,
        table_dat: &mut TableDatContents,
        allow_standard_rewrite: bool,
        stage: &mut GroupStage<'a>,
    ) -> Result<bool, TableError> {
        let file_name = format!("{}{}", crate::storage::TABLE_DATA_FILE_PREFIX, group.seq_nr);
        let data_path = self.storage_path.join(&file_name);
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

        let sparse = match group.dm_type.as_str() {
            "StManAipsIO" => self.aipsio(group, &group_col_descs, &data_path, &file_name, stage)?,
            "StandardStMan" => self.standard(
                group,
                &group_col_descs,
                &data_path,
                &file_name,
                table_dat,
                allow_standard_rewrite,
                stage,
            )?,
            "IncrementalStMan" => self.incremental(
                group,
                &group_col_descs,
                &data_path,
                &file_name,
                table_dat,
                stage,
            )?,
            "TiledColumnStMan" | "TiledShapeStMan" | "TiledCellStMan" | "TiledDataStMan" => {
                self.tiled(group, &group_col_descs, table_dat, stage)?
            }
            other => {
                return Err(TableError::Storage(format!(
                    "partial in-place save does not support data manager type {other}"
                )));
            }
        };

        Ok(sparse)
    }

    fn fallback_target_dir(&self, stage: &mut GroupStage<'a>) -> Result<PathBuf, TableError> {
        if self.stage_fallbacks {
            Ok(stage.stage_dir()?.to_path_buf())
        } else {
            Ok(self.storage_path.to_path_buf())
        }
    }

    /// A full manager rewrite must still publish only the selected cells.
    fn merged_rows(&self, columns: &[ColumnDescContents]) -> Result<Vec<RecordValue>, TableError> {
        let selected_rows = self.rows;
        let selected_columns = self.columns;
        let source = self.source_path;
        let row_count = self.table.row_count();
        if selected_rows.is_none()
            && columns
                .iter()
                .all(|col| selected_columns.contains(col.col_name.as_str()))
        {
            return build_group_rows_from_current_cells(self.table, row_count, columns);
        }

        // The current write guard protects this snapshot. Read only the group
        // being saved and leave the other managers' cached tiles available.
        let disk = Table::open_disk(TableOptions::new(source), None, false)?;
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
                self.table
                    .get_array_cells_owned_uncached(name, indices)?
                    .into_iter()
                    .map(|value| value.map(Value::Array))
                    .collect()
            } else {
                indices
                    .iter()
                    .map(|&index| current_value_for_column(self.table, index, col))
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

    fn aipsio(
        &self,
        group: &DataManagerInfo,
        group_col_descs: &[ColumnDescContents],
        data_path: &Path,
        file_name: &str,
        stage: &mut GroupStage<'a>,
    ) -> Result<bool, TableError> {
        let sparse_saved = match self.rows {
            Some(rows) => {
                let sparse_values = collect_sparse_column_values_from_current_cells(
                    self.table,
                    rows,
                    group_col_descs,
                    self.columns,
                )?;
                stman_aipsio::save_stman_file_rows_in_place(
                    data_path,
                    group_col_descs,
                    &sparse_values,
                    casa_aipsio::ByteOrder::BigEndian,
                )?
            }
            None => false,
        };
        if !sparse_saved {
            let rows = self.merged_rows(group_col_descs)?;
            let name = stman_aipsio::name_from_file(data_path).unwrap_or_default();
            let target = self.fallback_target_dir(stage)?.join(file_name);
            stman_aipsio::write_named_stman_file(
                &target,
                group.seq_nr,
                group_col_descs,
                &rows,
                casa_aipsio::ByteOrder::BigEndian,
                &name,
            )?;
            if self.stage_fallbacks {
                stage.replaced_sequences.push(group.seq_nr);
            }
        }
        Ok(sparse_saved)
    }

    #[allow(clippy::too_many_arguments)]
    fn standard(
        &self,
        group: &DataManagerInfo,
        group_col_descs: &[ColumnDescContents],
        data_path: &Path,
        file_name: &str,
        table_dat: &mut TableDatContents,
        allow_standard_rewrite: bool,
        stage: &mut GroupStage<'a>,
    ) -> Result<bool, TableError> {
        let dm_index = table_dat
            .column_set
            .data_managers
            .iter()
            .position(|entry| entry.seq_nr == group.seq_nr);
        let sparse_saved = if let Some(rows) = self.rows {
            if let Some(sparse_group_columns) =
                collect_sparse_scalar_group_values_from_current_cells(
                    self.table,
                    rows,
                    group_col_descs,
                    self.columns,
                )?
            {
                let dm_data = dm_index
                    .map(|idx| table_dat.column_set.data_managers[idx].data.as_slice())
                    .ok_or_else(|| {
                        TableError::Storage(format!(
                            "StandardStMan group {} is missing data-manager metadata",
                            group.seq_nr
                        ))
                    })?;
                standard_stman::save_ssm_file_scalar_columns_sparse_rows_in_place(
                    data_path,
                    dm_data,
                    group_col_descs,
                    &sparse_group_columns,
                    rows,
                    table_dat.big_endian,
                )?
            } else if let Some(columns) = collect_sparse_array_group_values_from_current_cells(
                self.table,
                rows,
                group_col_descs,
                self.columns,
                true,
            )? {
                let dm_data = dm_index
                    .map(|idx| table_dat.column_set.data_managers[idx].data.as_slice())
                    .ok_or_else(|| {
                        TableError::Storage(format!(
                            "StandardStMan group {} is missing data-manager metadata",
                            group.seq_nr
                        ))
                    })?;
                standard_stman::save_ssm_array_rows_in_place(
                    data_path,
                    dm_data,
                    group_col_descs,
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
            if !allow_standard_rewrite {
                return Err(TableError::Storage(format!(
                    "StandardStMan group {} does not support a sparse write",
                    group.seq_nr
                )));
            }
            let rows = self.merged_rows(group_col_descs)?;
            let stored_name = dm_index.and_then(|idx| {
                standard_stman::dm_name_from_blob(&table_dat.column_set.data_managers[idx].data)
            });
            let dm_name = stored_name.as_deref().unwrap_or(if group.name.is_empty() {
                "SSM"
            } else {
                group.name.as_str()
            });
            let destination = self.fallback_target_dir(stage)?.join(file_name);
            let dm_data = standard_stman::rewrite_ssm_rows(
                data_path,
                &destination,
                group_col_descs,
                &rows,
                dm_name,
            )?;
            if let Some(idx) = dm_index {
                table_dat.column_set.data_managers[idx].data = dm_data;
            }
            if self.stage_fallbacks {
                stage.replaced_sequences.push(group.seq_nr);
            }
        }
        Ok(sparse_saved)
    }

    fn incremental(
        &self,
        group: &DataManagerInfo,
        group_col_descs: &[ColumnDescContents],
        data_path: &Path,
        file_name: &str,
        table_dat: &mut TableDatContents,
        stage: &mut GroupStage<'a>,
    ) -> Result<bool, TableError> {
        let sparse_saved = if let Some(rows) = self.rows {
            if let Some(sparse_group_columns) =
                collect_sparse_scalar_group_values_from_current_cells(
                    self.table,
                    rows,
                    group_col_descs,
                    self.columns,
                )?
            {
                incremental_stman::save_ism_file_scalar_columns_sparse_rows_in_place(
                    data_path,
                    group_col_descs,
                    &sparse_group_columns,
                    rows,
                    table_dat.big_endian,
                )?
            } else if let Some(mut arrays) = collect_sparse_array_group_values_from_current_cells(
                self.table,
                rows,
                group_col_descs,
                self.columns,
                true,
            )? && arrays.iter().flatten().count() == 1
                && let Some((column, updates)) = arrays
                    .iter_mut()
                    .enumerate()
                    .find_map(|(index, cells)| cells.take().map(|cells| (index, cells)))
                && updates.len() == rows.len()
            {
                incremental_stman::patch_vectors(
                    data_path,
                    group_col_descs,
                    column,
                    &updates,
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
        } else if self.rows.is_none()
            && group_col_descs
                .iter()
                .all(|desc| self.columns.contains(desc.col_name.as_str()))
            && let Some(scalar_group_columns) =
                borrow_scalar_group_columns_from_current_cells(self.table, group_col_descs)?
        {
            let target = self.fallback_target_dir(stage)?.join(file_name);
            Some(incremental_stman::write_ism_file_scalar_columns(
                &target,
                group_col_descs,
                &scalar_group_columns,
                table_dat.big_endian,
            )?)
        } else {
            let rows = self.merged_rows(group_col_descs)?;
            let target = self.fallback_target_dir(stage)?.join(file_name);
            Some(incremental_stman::write_ism_file(
                &target,
                group_col_descs,
                &rows,
                table_dat.big_endian,
            )?)
        };
        if let Some(dm_data) = dm_data {
            if let Some(entry) = table_dat
                .column_set
                .data_managers
                .iter_mut()
                .find(|entry| entry.seq_nr == group.seq_nr)
            {
                entry.data = dm_data;
            }
            if self.stage_fallbacks {
                stage.replaced_sequences.push(group.seq_nr);
            }
        }
        Ok(sparse_saved)
    }

    fn tiled(
        &self,
        group: &DataManagerInfo,
        group_col_descs: &[ColumnDescContents],
        table_dat: &TableDatContents,
        stage: &mut GroupStage<'a>,
    ) -> Result<bool, TableError> {
        let dm_name = if group_col_descs[0].data_manager_group.is_empty() {
            group_col_descs[0].col_name.as_str()
        } else {
            group_col_descs[0].data_manager_group.as_str()
        };
        let sparse_saved = if let Some(rows) = self.rows {
            // A TiledDataStMan's scalar columns are its id columns,
            // held in the hypercube values records, not in its tiles.
            if let Some(sparse_group_columns) =
                collect_sparse_array_group_values_from_current_cells(
                    self.table,
                    rows,
                    group_col_descs,
                    self.columns,
                    group.dm_type == "TiledDataStMan",
                )?
            {
                tiled_stman::save_tiled_columns_sparse_rows_in_place(
                    self.storage_path,
                    group.seq_nr,
                    &group.dm_type,
                    group_col_descs,
                    &table_dat.table_desc,
                    &sparse_group_columns,
                    rows,
                )?
            } else if group_col_descs.len() == 1 {
                let values = collect_column_values_from_current_cells(
                    self.table,
                    self.table.row_count(),
                    &group_col_descs[0],
                )?;
                let value_refs: Vec<_> = values.iter().map(|value| value.as_ref()).collect();
                tiled_stman::save_tiled_single_column_rows_in_place(
                    self.storage_path,
                    group.seq_nr,
                    &group_col_descs[0],
                    &value_refs,
                    rows,
                    tiled_stman::SingleColumnTiledSaveOptions {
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
            let mut rows = self.merged_rows(group_col_descs)?;
            let target_dir = self.fallback_target_dir(stage)?;
            if let [col_desc] = group_col_descs {
                let values: Vec<_> = rows
                    .iter_mut()
                    .map(|row| row.remove(&col_desc.col_name))
                    .collect();
                let value_refs: Vec<_> = values.iter().map(|value| value.as_ref()).collect();
                tiled_stman::save_tiled_single_column_values(
                    &target_dir,
                    group.seq_nr,
                    &group_col_descs[0],
                    &value_refs,
                    tiled_stman::SingleColumnTiledSaveOptions {
                        dm_type_name: &group.dm_type,
                        big_endian: table_dat.big_endian,
                        default_tile_shape: None,
                        dm_name,
                    },
                )?;
            } else {
                tiled_stman::save_tiled_columns(
                    &target_dir,
                    group.seq_nr,
                    &group.dm_type,
                    group_col_descs,
                    &rows,
                    table_dat.big_endian,
                    None,
                    dm_name,
                    &table_dat.table_desc.private_keywords,
                )?;
            }
            if self.stage_fallbacks {
                stage.replaced_sequences.push(group.seq_nr);
            }
        }
        Ok(sparse_saved)
    }
}

fn build_group_rows_from_current_cells(
    table: &Table,
    row_count: usize,
    col_descs: &[ColumnDescContents],
) -> Result<Vec<RecordValue>, TableError> {
    let mut rows: Vec<_> = (0..row_count)
        .map(|_| RecordValue::new(Vec::with_capacity(col_descs.len())))
        .collect();
    let has_array = col_descs.iter().any(|col| col.is_array && !col.is_record());
    let indices = if has_array {
        (0..row_count).collect::<Vec<_>>()
    } else {
        Vec::new()
    };
    for col_desc in col_descs {
        let name = &col_desc.col_name;
        if col_desc.is_array && !col_desc.is_record() {
            // Managers such as IncrementalStMan scan array storage even for
            // a single row. Read the column once while rebuilding the group.
            let values = table.get_array_cells_owned_uncached(name, &indices)?;
            for (row, value) in rows.iter_mut().zip(values) {
                if let Some(value) = value {
                    row.push(RecordField::new(name.clone(), Value::Array(value)));
                }
            }
        } else if !col_desc.is_record()
            && !table.inner.has_pending_scalar_cells(name)
            && let Some(values) = table.inner.scalar_column_values(name)?
            && values.len() == row_count
        {
            // A full manager rewrite reads every row. Borrow one decoded
            // scalar column, preserving undefined cells and row order.
            for (row, value) in rows.iter_mut().zip(values) {
                if let Some(value) = value {
                    row.push(RecordField::new(name.clone(), Value::Scalar(value.clone())));
                }
            }
        } else {
            for (index, row) in rows.iter_mut().enumerate() {
                if let Some(value) = current_value_for_column(table, index, col_desc)? {
                    row.push(RecordField::new(name.clone(), value));
                }
            }
        }
    }
    Ok(rows)
}

fn collect_column_values_from_current_cells(
    table: &Table,
    row_count: usize,
    col_desc: &ColumnDescContents,
) -> Result<Vec<Option<Value>>, TableError> {
    (0..row_count)
        .map(|row_index| current_value_for_column(table, row_index, col_desc))
        .collect()
}

type SparseCurrentColumnValues<'a> =
    std::collections::HashMap<&'a str, Vec<(usize, Option<Value>)>>;

fn collect_sparse_column_values_from_current_cells<'a>(
    table: &Table,
    row_indices: &[usize],
    col_descs: &'a [ColumnDescContents],
    changed_columns: &std::collections::HashSet<&str>,
) -> Result<SparseCurrentColumnValues<'a>, TableError> {
    let mut patches =
        std::collections::HashMap::with_capacity(changed_columns.len().min(col_descs.len()));
    for col_desc in col_descs {
        let column = col_desc.col_name.as_str();
        if !changed_columns.contains(column) {
            continue;
        }
        let mut values = Vec::with_capacity(row_indices.len());
        for &row_index in row_indices {
            values.push((
                row_index,
                current_value_for_column(table, row_index, col_desc)?,
            ));
        }
        patches.insert(column, values);
    }
    Ok(patches)
}

fn borrow_scalar_group_columns_from_current_cells<'a>(
    table: &'a Table,
    col_descs: &[ColumnDescContents],
) -> Result<Option<Vec<&'a [Option<ScalarValue>]>>, TableError> {
    let mut values = Vec::with_capacity(col_descs.len());
    for col_desc in col_descs {
        if col_desc.is_array || col_desc.is_record() {
            return Ok(None);
        }
        if table.inner.has_pending_scalar_cells(&col_desc.col_name) {
            return Ok(None);
        }
        let Some(column_values) = table.inner.scalar_column_values(&col_desc.col_name)? else {
            return Ok(None);
        };
        values.push(column_values);
    }
    Ok(Some(values))
}

fn collect_sparse_scalar_group_values_from_current_cells(
    table: &Table,
    row_indices: &[usize],
    col_descs: &[ColumnDescContents],
    changed_columns: &std::collections::HashSet<&str>,
) -> Result<Option<SparseScalarColumns>, TableError> {
    let mut columns = Vec::with_capacity(col_descs.len());
    for col_desc in col_descs {
        if !changed_columns.contains(col_desc.col_name.as_str()) {
            columns.push(None);
            continue;
        }
        if col_desc.is_array || col_desc.is_record() {
            return Ok(None);
        }
        let Some(pending_values) = table.inner.pending_scalar_cells(&col_desc.col_name) else {
            return Ok(None);
        };
        let mut values = Vec::with_capacity(row_indices.len());
        for &row_index in row_indices {
            if let Some(value) = pending_values(row_index) {
                values.push((row_index, Some(value.clone())));
            }
        }
        columns.push(Some(values));
    }
    Ok(Some(columns))
}

fn collect_sparse_array_group_values_from_current_cells<'a>(
    table: &'a Table,
    row_indices: &[usize],
    col_descs: &[ColumnDescContents],
    changed_columns: &std::collections::HashSet<&str>,
    unchanged_scalars_allowed: bool,
) -> Result<Option<SparseArrayColumns<'a>>, TableError> {
    let mut columns = Vec::with_capacity(col_descs.len());
    for col_desc in col_descs {
        let unchanged = !changed_columns.contains(col_desc.col_name.as_str());
        if !col_desc.is_array || col_desc.is_record() {
            if unchanged_scalars_allowed && unchanged && !col_desc.is_record() {
                columns.push(None);
                continue;
            }
            return Ok(None);
        }
        if unchanged {
            columns.push(None);
            continue;
        }
        let Some(pending_values) = table.inner.pending_array_cells(&col_desc.col_name) else {
            return Ok(None);
        };
        let mut values = Vec::with_capacity(row_indices.len());
        if row_indices.windows(2).all(|pair| pair[0] < pair[1])
            && pending_values.windows(2).all(|pair| pair[0].0 < pair[1].0)
        {
            let mut slot = 0;
            for &row_index in row_indices {
                while slot < pending_values.len() && pending_values[slot].0 < row_index {
                    slot += 1;
                }
                if slot < pending_values.len() && pending_values[slot].0 == row_index {
                    values.push((row_index, Some(&pending_values[slot].1)));
                }
            }
        } else {
            // Unsorted pending updates can repeat a row: the last value wins.
            let pending_by_row: std::collections::HashMap<usize, &ArrayValue> = pending_values
                .iter()
                .map(|(row_index, value)| (*row_index, value))
                .collect();
            for &row_index in row_indices {
                if let Some(&value) = pending_by_row.get(&row_index) {
                    values.push((row_index, Some(value)));
                }
            }
        }
        columns.push(Some(values));
    }
    Ok(Some(columns))
}

pub(super) fn current_value_for_column(
    table: &Table,
    row_index: usize,
    col_desc: &ColumnDescContents,
) -> Result<Option<Value>, TableError> {
    if col_desc.is_record() {
        return match table
            .column_accessor(&col_desc.col_name)
            .and_then(|column| column.record_cell(row_index))
        {
            Ok(value) => Ok(Some(Value::Record(value))),
            Err(TableError::ColumnNotFound { .. }) => Ok(None),
            Err(err) => Err(err),
        };
    }
    if col_desc.is_array {
        match table
            .column_accessor(&col_desc.col_name)
            .and_then(|column| column.array_cell(row_index))
        {
            Ok(value) => Ok(Some(Value::Array(value.clone()))),
            Err(TableError::ColumnNotFound { .. }) => Ok(None),
            Err(err) => Err(err),
        }
    } else {
        match table
            .column_accessor(&col_desc.col_name)
            .and_then(|column| column.scalar_cell(row_index))
        {
            Ok(value) => Ok(Some(Value::Scalar(value.clone()))),
            Err(TableError::ColumnNotFound { .. }) => Ok(None),
            Err(err) => Err(err),
        }
    }
}
