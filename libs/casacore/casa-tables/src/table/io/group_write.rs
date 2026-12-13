// SPDX-License-Identifier: LGPL-3.0-or-later
//! Per-manager writes for a validated row selection. The caller holds the
//! table lock and publishes the shared descriptor after all groups succeed.
use super::*;
use crate::storage::{
    DataManagerInfo, incremental_stman, standard_stman, stman_aipsio,
    table_control::{ColumnDescContents, TableDatContents},
    tiled_stman,
};

pub(super) struct SelectedRows<'a> {
    pub(super) table: &'a Table,
    pub(super) source_path: &'a Path,
    pub(super) storage_path: &'a Path,
    pub(super) columns: &'a std::collections::HashSet<&'a str>,
    pub(super) rows: Option<&'a [usize]>,
}

impl SelectedRows<'_> {
    pub(super) fn write(
        &self,
        group: &DataManagerInfo,
        table_dat: &mut TableDatContents,
        allow_standard_rewrite: bool,
    ) -> Result<(), TableError> {
        let data_path = self.storage_path.join(format!(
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
            "StManAipsIO" => self.aipsio(group, &group_col_descs, &data_path)?,
            "StandardStMan" => self.standard(
                group,
                &group_col_descs,
                &data_path,
                table_dat,
                allow_standard_rewrite,
            )?,
            "IncrementalStMan" => {
                self.incremental(group, &group_col_descs, &data_path, table_dat)?
            }
            "TiledColumnStMan" | "TiledShapeStMan" | "TiledCellStMan" | "TiledDataStMan" => {
                self.tiled(group, &group_col_descs, table_dat)?
            }
            other => {
                return Err(TableError::Storage(format!(
                    "partial in-place save does not support data manager type {other}"
                )));
            }
        }

        Ok(())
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
    ) -> Result<(), TableError> {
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
            stman_aipsio::write_named_stman_file(
                data_path,
                group.seq_nr,
                group_col_descs,
                &rows,
                casa_aipsio::ByteOrder::BigEndian,
                &name,
            )?;
        }
        Ok(())
    }

    fn standard(
        &self,
        group: &DataManagerInfo,
        group_col_descs: &[ColumnDescContents],
        data_path: &Path,
        table_dat: &mut TableDatContents,
        allow_standard_rewrite: bool,
    ) -> Result<(), TableError> {
        let sparse_saved = if let Some(rows) = self.rows {
            if let Some(sparse_group_columns) =
                collect_sparse_scalar_group_values_from_current_cells(
                    self.table,
                    rows,
                    group_col_descs,
                    self.columns,
                )?
            {
                let dm_data = table_dat
                    .column_set
                    .data_managers
                    .iter()
                    .find(|entry| entry.seq_nr == group.seq_nr)
                    .map(|entry| entry.data.as_slice())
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
                let dm_data = table_dat
                    .column_set
                    .data_managers
                    .iter()
                    .find(|entry| entry.seq_nr == group.seq_nr)
                    .ok_or_else(|| TableError::Storage("SSM group metadata missing".into()))?;
                standard_stman::save_ssm_array_rows_in_place(
                    data_path,
                    &dm_data.data,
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
            let stored_name = table_dat
                .column_set
                .data_managers
                .iter()
                .find(|entry| entry.seq_nr == group.seq_nr)
                .and_then(|entry| standard_stman::dm_name_from_blob(&entry.data));
            let dm_name = stored_name.as_deref().unwrap_or(if group.name.is_empty() {
                "SSM"
            } else {
                group.name.as_str()
            });
            let dm_data = standard_stman::rewrite_ssm_rows(
                data_path,
                data_path,
                group_col_descs,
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
        Ok(())
    }

    fn incremental(
        &self,
        group: &DataManagerInfo,
        group_col_descs: &[ColumnDescContents],
        data_path: &Path,
        table_dat: &mut TableDatContents,
    ) -> Result<(), TableError> {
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
            Some(incremental_stman::write_ism_file_scalar_columns(
                data_path,
                group_col_descs,
                &scalar_group_columns,
                table_dat.big_endian,
            )?)
        } else {
            let rows = self.merged_rows(group_col_descs)?;
            Some(incremental_stman::write_ism_file(
                data_path,
                group_col_descs,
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
        Ok(())
    }

    fn tiled(
        &self,
        group: &DataManagerInfo,
        group_col_descs: &[ColumnDescContents],
        table_dat: &TableDatContents,
    ) -> Result<(), TableError> {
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
            if let [col_desc] = group_col_descs {
                let values: Vec<_> = rows
                    .iter_mut()
                    .map(|row| row.remove(&col_desc.col_name))
                    .collect();
                let value_refs: Vec<_> = values.iter().map(|value| value.as_ref()).collect();
                tiled_stman::save_tiled_single_column_values(
                    self.storage_path,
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
                    self.storage_path,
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
        }
        Ok(())
    }
}
