// SPDX-License-Identifier: LGPL-3.0-or-later
//! Structural changes made in place on disk: the change is written to
//! `table.dat` (and, where a storage manager goes away, its files are
//! deleted); every other storage manager file is left as it is, so a
//! MeasurementSet keeps its tiled, incremental and standard managers.
//!
//! Each operation edits what `table.dat` holds, then reloads the table from
//! the disk ([`Table::resync_or_discard`]), so the handle is what the disk
//! says without the change having loaded a row, and holds nothing a release
//! of the write lock would write in full. An operation refused before it
//! wrote leaves the handle as clean as it found it. The in-memory edits of
//! [`Table::rename_column`] and [`Table::remove_column`] load every row and
//! are for a table written in full afterwards.
//!
//! # C++ equivalent
//!
//! `Table::renameColumn` and `Table::removeColumn`, which change the
//! table description and the column set and leave a storage manager that
//! keeps other columns where it is.

use std::cell::RefCell;

use super::*;
use crate::storage::StorageError;
use crate::storage::row_changes::StagedEdit;
use crate::storage::standard_stman::{
    IndirectRewriteReader, dm_name_from_blob, rewrite_ssm_columns,
};
use crate::storage::table_control::{ColumnDescContents, TableDatContents, TableDatResult};

/// Prefix of the files of the storage manager with sequence number `seq_nr`:
/// `table.f<seq_nr>`, the `_TSM<n>` files of a tiled manager, and the `i`
/// file of a standard manager's indirect arrays. A manager whose number
/// merely starts with the same digits is another manager.
fn belongs_to_manager(file_name: &str, seq_nr: u32) -> bool {
    let Some(rest) = file_name.strip_prefix(&format!("table.f{seq_nr}")) else {
        return false;
    };
    rest.is_empty() || rest == "i" || rest.starts_with('_')
}

/// Deletes the files of the storage manager with sequence number `seq_nr`.
fn remove_manager_files(table_dir: &Path, seq_nr: u32) -> std::io::Result<()> {
    for entry in std::fs::read_dir(table_dir)? {
        let entry = entry?;
        if entry
            .file_name()
            .to_str()
            .is_some_and(|name| belongs_to_manager(name, seq_nr))
        {
            std::fs::remove_file(entry.path())?;
        }
    }
    Ok(())
}

use crate::storage::hypercolumn::{
    is_id_or_coordinate_column, remove_from_hypercolumns, rename_in_hypercolumns,
};

impl Table {
    /// Check access to the control file and its declared packed manager file
    /// before reporting a writable attachment.
    #[doc(hidden)]
    pub fn check_storage_update_access(path: &Path) -> Result<(), TableError> {
        let control = path.join(crate::storage::TABLE_CONTROL_FILE);
        std::fs::File::options()
            .write(true)
            .open(&control)
            .map_err(StorageError::from)?;
        let archive = path.join("table.mf");
        if archive.is_file()
            && matches!(
                crate::storage::table_control::read_table_dat_dispatch(&control)?,
                TableDatResult::Plain(table) if table.uses_multifile()
            )
        {
            std::fs::File::options()
                .write(true)
                .open(archive)
                .map_err(StorageError::from)?;
        }
        Ok(())
    }

    /// Convert the manager files of a newly written, private plain table into
    /// a casacore MultiFile container. If conversion fails, discard the private
    /// table. Call this before publishing the table directory to other readers.
    #[doc(hidden)]
    pub fn pack_staged_multifile(path: &Path, block_size: usize) -> Result<(), TableError> {
        crate::storage::multifile::pack_staged_manager_files(path, block_size)?;
        Ok(())
    }

    /// Reload persisted keyword records and table information after a metadata
    /// write announced in this process. Row and lock state stay in place.
    #[doc(hidden)]
    pub fn refresh_persisted_keywords(&mut self) -> Result<(), TableError> {
        if let Some(path) = self.path().filter(|path| path.join("table.dat").is_file()) {
            let snapshot = crate::storage::CompositeStorage.load_metadata_only(path)?;
            self.inner
                .replace_keyword_records(snapshot.keywords, snapshot.column_keywords);
            self.table_info = snapshot.table_info;
        }
        Ok(())
    }

    /// Atomically publish table keywords while preserving column keywords,
    /// the table information file, and all row storage.
    ///
    /// Hold the table's write lock from the metadata read until publication
    /// when updating an existing table.
    ///
    /// # Errors
    /// Returns an error if the destination is not a plain table with a
    /// writable regular control file, or the new keywords cannot be saved.
    pub fn save_keywords_atomically(&self, path: &Path) -> Result<(), TableError> {
        self.save_keywords_with_sync(path, crate::publication::sync_publication_file)
    }

    /// Publish keywords for a cache that can be rebuilt from persisted rows.
    ///
    /// The same write-lock and atomic-replacement contract as
    /// [`Self::save_keywords_atomically`] applies. The staged descriptor
    /// is synchronized with ordinary filesystem `fsync`.
    ///
    /// # Errors
    /// Returns an error when the destination cannot be atomically updated.
    pub fn save_cache_keywords_atomically(&self, path: &Path) -> Result<(), TableError> {
        self.save_keywords_with_sync(path, crate::publication::sync_publication_file)
    }

    fn save_keywords_with_sync(
        &self,
        path: &Path,
        sync: fn(&std::fs::File) -> std::io::Result<()>,
    ) -> Result<(), TableError> {
        crate::storage::table_keyword_write::save_keywords(path, self.inner.keywords(), sync)?;
        self.note_persisted_write(path);
        if self
            .source_path
            .as_deref()
            .is_some_and(|source| super::locking::same_directory(source, path))
        {
            self.inner.note_table_keywords_saved();
        }
        Ok(())
    }

    /// Renames column `old` to `new` in the table on disk, without loading
    /// its rows or touching a storage manager's file.
    ///
    /// Only `table.dat` changes: the column's description, and its name in
    /// the hypercolumn definitions. The name the column's storage manager
    /// knows it by (casacore's `originalName`) stays as it was. Fails if
    /// `old` is not a column or `new` already is one. The table is reloaded
    /// from the disk afterwards, so changes this handle has not saved are
    /// discarded.
    ///
    /// # C++ equivalent
    ///
    /// `Table::renameColumn`.
    pub fn rename_column_in_place(&mut self, old: &str, new: &str) -> Result<(), TableError> {
        self.edit_structure_in_place("rename_column_in_place", false, |_, dat, _| {
            let index = column_index(dat, old)?;
            if column_index(dat, new).is_ok() {
                return Err(SchemaError::DuplicateColumn(new.to_string()).into());
            }
            // The name of an id or coordinate column is also kept in the
            // hypercube values of its tiled manager's file, which an edit of
            // `table.dat` alone leaves behind: the renamed column would be
            // unreadable. (casacore's own `adjustHypercolumns` does not carry
            // these names over either.)
            if is_id_or_coordinate_column(&dat.table_desc.private_keywords, old) {
                return Err(TableError::Storage(format!(
                    "column \"{old}\" is an id or coordinate column of a hypercolumn: its name \
                     is also held in the hypercube values of its storage manager's file, which \
                     cannot be renamed in place"
                )));
            }
            dat.table_desc.columns[index].col_name = new.to_string();
            dat.column_set.columns[index].original_name = new.to_string();
            let on_file = dat
                .names_on_file
                .remove(old)
                .unwrap_or_else(|| old.to_string());
            if on_file != new {
                dat.names_on_file.insert(new.to_string(), on_file);
            }
            rename_in_hypercolumns(&mut dat.table_desc.private_keywords, old, new);
            Ok((Vec::new(), None))
        })
    }

    /// Removes the columns `names` from the table on disk, without loading
    /// its rows. Every storage manager that held any of them must hold only
    /// them: its files are deleted, and the other managers' files are not
    /// touched. A column whose manager keeps other columns cannot be taken
    /// out in place (the manager's file holds its data), and is refused
    /// before anything changes. The table is reloaded from the disk
    /// afterwards, so changes this handle has not saved are discarded.
    ///
    /// # C++ equivalent
    ///
    /// `Table::removeColumn`.
    pub fn remove_columns_in_place(&mut self, names: &[&str]) -> Result<(), TableError> {
        self.remove_persisted_columns(names, false)
    }

    /// Remove persisted columns, allowing shared `StandardStMan` and
    /// `StManAipsIO` managers. A shared manager is rebuilt from its surviving
    /// columns while other managers keep their existing files and bindings.
    /// A compressed virtual column and its backing columns may be removed
    /// together. Shared groups whose storage managers cannot remove
    /// individual columns are refused before the table is changed.
    pub fn remove_columns_preserving_managers(&mut self, names: &[&str]) -> Result<(), TableError> {
        self.remove_persisted_columns(names, true)
    }

    fn remove_persisted_columns(
        &mut self,
        names: &[&str],
        allow_shared_managers: bool,
    ) -> Result<(), TableError> {
        self.edit_structure_in_place(
            "remove_columns_in_place",
            allow_shared_managers,
            |table, dat, path| {
                let mut indices = names
                    .iter()
                    .map(|name| column_index(dat, name))
                    .collect::<Result<Vec<_>, _>>()?;
                indices.sort_unstable();
                indices.dedup();
                let (gone, shared) = removal_groups(dat, &indices, allow_shared_managers)?;
                let staged = if allow_shared_managers {
                    check_virtual_dependencies(table, dat, names)?;
                    rewrite_shared_groups(table, dat, path, &shared)?
                } else {
                    None
                };
                detach_columns(dat, indices, names, &gone);
                Ok((gone, staged))
            },
        )
    }

    /// Applies `edit` to the table's `table.dat` and writes it, then deletes
    /// the files of the storage managers `edit` returns the numbers of, and
    /// reloads the table from the disk. `edit` refuses before anything is
    /// written.
    fn edit_structure_in_place(
        &mut self,
        operation: &str,
        allow_persisted_virtual: bool,
        edit: impl for<'a> FnOnce(
            &Self,
            &mut TableDatContents,
            &'a Path,
        )
            -> Result<(Vec<u32>, Option<(StagedEdit<'a>, Vec<u32>)>), TableError>,
    ) -> Result<(), TableError> {
        if self.kind != TableKind::Plain {
            return Err(TableError::Storage(format!(
                "{operation} requires a plain disk-backed table"
            )));
        }
        if !self.virtual_bindings.is_empty()
            || (!allow_persisted_virtual && !self.virtual_columns.is_empty())
        {
            return Err(TableError::Storage(format!(
                "{operation} does not support virtual columns"
            )));
        }
        let path = self
            .source_path
            .clone()
            .ok_or_else(|| TableError::Storage("table has no source path".to_string()))?;
        // Every admitted write operation counts as a change of the handle,
        // and a change the disk lacks is what releasing the write lock writes
        // in full (as `StManAipsIO`, whatever the table's layout). This
        // operation writes to the disk itself, so it must leave the handle
        // as clean as it found it.
        let dirty_before = self.holds_unflushed_changes();
        let auto_unlock = self.begin_write_operation(operation)?;
        let mut wrote = false;
        let result = (|| {
            let control_path = path.join(crate::storage::TABLE_CONTROL_FILE);
            let TableDatResult::Plain(mut table_dat) =
                crate::storage::table_control::read_table_dat_dispatch(&control_path)?
            else {
                return Err(TableError::Storage(format!(
                    "{operation} only supports plain tables"
                )));
            };
            if table_dat.uses_multifile() {
                return Err(TableError::Storage(format!(
                    "{operation} cannot change MultiFile storage-manager bindings"
                )));
            }
            let persisted_rows = self.require_persisted_rows(&path, &table_dat)?;
            table_dat.set_row_count(persisted_rows);
            let control = crate::storage::table_control::StagedTableDat::for_existing_table(&path)?;
            let (removed_managers, staged) = edit(self, &mut table_dat, &path)?;
            if let Some((staged_edit, replaced_seqs)) = staged {
                let mut reversible =
                    staged_edit.prepare_manager_replacement(control, &table_dat, &replaced_seqs)?;
                if let Err(error) = reversible.apply() {
                    if let Err(recovery) = reversible.restore() {
                        self.note_persisted_write(&path);
                        wrote = true;
                        let preserved = reversible.preserve();
                        return Err(TableError::Storage(format!(
                            "table update failed: {error}; recovery failed: {recovery}; original files at {}",
                            preserved.display()
                        )));
                    }
                    return Err(error.into());
                }
                self.note_persisted_write(&path);
                wrote = true;
            } else {
                control.publish(&table_dat)?;
                self.note_persisted_write(&path);
                wrote = true;
            }
            for seq_nr in removed_managers {
                remove_manager_files(&path, seq_nr).map_err(StorageError::from)?;
            }
            Ok(())
        })();
        if !wrote && !dirty_before {
            // Refused before anything reached the disk.
            self.mark_flushed();
        }
        let result = if wrote {
            crate::storage::tiled_stman::invalidate_shared_tile_cache_for_table(&path);
            // The disk changed, wholly or in part: the handle takes what it
            // holds from the disk, and is clean whether or not that works.
            let reloaded = self.resync_or_discard();
            result.and(reloaded)
        } else {
            result
        };
        self.finish_write_operation(auto_unlock, result)
    }
}

type SharedManagerGroup = (u32, Vec<usize>);

fn removal_groups(
    dat: &TableDatContents,
    removed: &[usize],
    allow_shared_managers: bool,
) -> Result<(Vec<u32>, Vec<SharedManagerGroup>), TableError> {
    let mut drop_managers = Vec::new();
    let mut shared = Vec::new();
    for manager in &dat.column_set.data_managers {
        let columns = dat
            .column_set
            .columns
            .iter()
            .enumerate()
            .filter_map(|(index, column)| (column.dm_seq_nr == manager.seq_nr).then_some(index));
        let (retain, discard): (Vec<_>, Vec<_>) =
            columns.partition(|index| removed.binary_search(index).is_err());
        if discard.is_empty() {
            continue;
        }
        if retain.is_empty() {
            drop_managers.push(manager.seq_nr);
        } else if allow_shared_managers
            && matches!(manager.type_name.as_str(), "StandardStMan" | "StManAipsIO")
        {
            shared.push((manager.seq_nr, retain));
        } else {
            let name = &dat.table_desc.columns[discard[0]].col_name;
            return Err(TableError::Storage(format!(
                "column {name:?} shares storage manager {} ({}) with {} other columns",
                manager.seq_nr,
                manager.type_name,
                retain.len()
            )));
        }
    }
    Ok((drop_managers, shared))
}

fn check_virtual_dependencies(
    table: &Table,
    dat: &TableDatContents,
    removed: &[&str],
) -> Result<(), TableError> {
    for column in &dat.table_desc.columns {
        if !table.virtual_columns.contains(&column.col_name)
            || removed.contains(&column.col_name.as_str())
        {
            continue;
        }
        let depends_on_removed = column
            .keywords
            .fields()
            .iter()
            .any(|field| virtual_keyword_references_removed(field, removed));
        if depends_on_removed {
            return Err(TableError::Storage(format!(
                "removing columns required by virtual column {:?}",
                column.col_name
            )));
        }
    }
    Ok(())
}

fn virtual_keyword_references_removed(field: &RecordField, removed: &[&str]) -> bool {
    let Value::Scalar(ScalarValue::String(value)) = &field.value else {
        return false;
    };
    if !field.name.starts_with('_')
        || matches!(
            field.name.as_str(),
            "_CompressComplex_Type" | "_VirtualTaQLEngine_Style" | "_ForwardColumn_TableName"
        )
    {
        return false;
    }
    if matches!(
        field.name.as_str(),
        "_VirtualTaQLEngine_CalcExpr" | "_VirtualTaQLColumn_CalcExpr"
    ) {
        return removed
            .iter()
            .any(|name| expr_references_column(value, name));
    }
    removed.iter().any(|name| value == name)
}

fn expr_references_column(expr: &str, column: &str) -> bool {
    if column.is_empty() {
        return false;
    }
    let is_ident = |c: char| c.is_alphanumeric() || c == '_';
    let mut offset = 0;
    while let Some(pos) = expr[offset..].find(column) {
        let start = offset + pos;
        let end = start + column.len();
        let before_ok = expr[..start]
            .chars()
            .next_back()
            .is_none_or(|c| !is_ident(c));
        let after_ok = expr[end..].chars().next().is_none_or(|c| !is_ident(c));
        if before_ok && after_ok {
            return true;
        }
        offset = start + expr[start..].chars().next().map_or(1, char::len_utf8);
    }
    false
}

fn detach_columns(dat: &mut TableDatContents, indices: Vec<usize>, names: &[&str], gone: &[u32]) {
    for index in indices.into_iter().rev() {
        dat.table_desc.columns.remove(index);
        dat.column_set.columns.remove(index);
    }
    for name in names {
        dat.names_on_file.remove(*name);
    }
    dat.column_set
        .data_managers
        .retain(|manager| !gone.contains(&manager.seq_nr));
    remove_from_hypercolumns(&mut dat.table_desc.private_keywords, names);
}

fn rewrite_shared_groups<'a>(
    table: &Table,
    dat: &mut TableDatContents,
    path: &'a Path,
    groups: &[SharedManagerGroup],
) -> Result<Option<(StagedEdit<'a>, Vec<u32>)>, TableError> {
    if groups.is_empty() {
        return Ok(None);
    }
    let edit = StagedEdit::new(path)?;
    let mut replaced = Vec::with_capacity(groups.len());
    for (seq_nr, indices) in groups {
        let columns: Vec<_> = indices
            .iter()
            .map(|&index| dat.table_desc.columns[index].clone())
            .collect();
        let manager = dat
            .column_set
            .data_managers
            .iter_mut()
            .find(|manager| manager.seq_nr == *seq_nr)
            .expect("shared storage manager is present");
        let source = path.join(format!("table.f{seq_nr}"));
        let staged = edit.stage_path().join(format!("table.f{seq_nr}"));
        let data = rewrite_shared_group(table, manager, &columns, (&source, &staged, *seq_nr))?;
        manager.data = data;
        replaced.push(*seq_nr);
    }
    Ok(Some((edit, replaced)))
}

fn rewrite_shared_group(
    table: &Table,
    manager: &crate::storage::table_control::DataManagerEntry,
    columns: &[ColumnDescContents],
    (source, staged, next_seq): (&Path, &Path, u32),
) -> Result<Vec<u8>, TableError> {
    match manager.type_name.as_str() {
        "StandardStMan" => {
            let name = dm_name_from_blob(&manager.data)
                .unwrap_or_else(|| columns[0].data_manager_group.clone());
            // A materialized or edited table can own values newer than the manager.
            let retained = if table.inner.rows_are_loaded() || table.inner.generation() != 0 {
                None
            } else {
                table.inner.retained_plain_table_dat()
            };
            let cache = RefCell::new((usize::MAX, 0, Vec::new(), None));
            rewrite_ssm_columns(
                source,
                staged,
                columns,
                table.row_count(),
                &name,
                |column, row| {
                    let (current, start, values, reader) = &mut *cache.borrow_mut();
                    if *current != column {
                        *current = column;
                        *values = Vec::new();
                        *reader = None;
                        if let Some(dat) = retained {
                            *reader = IndirectRewriteReader::open(
                                source,
                                dat,
                                manager,
                                &columns[column],
                            )?;
                        }
                    }
                    if let Some(reader) = reader {
                        return reader.read(row);
                    }
                    if row < *start || row - *start >= values.len() {
                        *values = structural_cells(table, &columns[column], row)
                            .map_err(|error| StorageError::FormatMismatch(error.to_string()))?;
                        *start = row;
                    }
                    Ok(values[row - *start].take())
                },
            )
            .map_err(TableError::from)
        }
        "StManAipsIO" => {
            let name = crate::storage::stman_aipsio::name_from_file(source)
                .unwrap_or_else(|| columns[0].data_manager_group.clone());
            let rows = collect_stman_rows(table, columns)?;
            crate::storage::stman_aipsio::write_named_stman_file(
                staged,
                next_seq,
                columns,
                &rows,
                casa_aipsio::ByteOrder::BigEndian,
                &name,
            )?;
            Ok(manager.data.clone())
        }
        other => Err(TableError::Storage(format!(
            "cannot rewrite shared storage manager {other}"
        ))),
    }
}

fn collect_stman_rows(
    table: &Table,
    columns: &[ColumnDescContents],
) -> Result<Vec<RecordValue>, TableError> {
    let row_count = table.row_count();
    let mut row_fields = vec![Vec::with_capacity(columns.len()); row_count];
    for column in columns {
        let mut row = 0;
        while row < row_count {
            let chunk = structural_cells(table, column, row)?;
            let count = chunk.len();
            debug_assert!(count > 0);
            for (offset, value) in chunk.into_iter().enumerate() {
                if let Some(value) = value {
                    row_fields[row + offset].push(RecordField::new(&column.col_name, value));
                }
            }
            row += count;
        }
    }
    Ok(row_fields.into_iter().map(RecordValue::new).collect())
}

fn structural_cells(
    table: &Table,
    column: &ColumnDescContents,
    row: usize,
) -> Result<Vec<Option<Value>>, TableError> {
    let reader = table.column_accessor(&column.col_name)?;
    // Keep at most one array cell, or a small block of scalar cells.
    if column.is_record() {
        return Ok(vec![Some(Value::Record(reader.record_cell(row)?))]);
    }
    if column.is_array {
        return Ok(reader
            .array_cells_owned_uncached(&[row])?
            .into_iter()
            .map(|value| value.map(Value::Array))
            .collect());
    }
    let rows: Vec<_> = (row..table.row_count().min(row.saturating_add(512))).collect();
    Ok(reader
        .scalar_cells_owned_for_rows(&rows)?
        .into_iter()
        .map(|value| value.map(Value::Scalar))
        .collect())
}

/// The position of column `name` in the table description (the column set
/// lists its columns in the same order).
fn column_index(dat: &TableDatContents, name: &str) -> Result<usize, TableError> {
    dat.table_desc
        .columns
        .iter()
        .position(|column| column.col_name == name)
        .ok_or_else(|| TableError::SchemaColumnUnknown {
            column: name.to_string(),
        })
}

#[cfg(test)]
mod tests {
    use super::belongs_to_manager;

    #[test]
    fn a_manager_owns_its_own_files_and_not_those_of_a_longer_number() {
        for file in ["table.f1", "table.f1i", "table.f1_TSM0", "table.f1_TSM12"] {
            assert!(belongs_to_manager(file, 1), "{file}");
        }
        for file in [
            "table.f10",
            "table.f11_TSM1",
            "table.dat",
            "table.lock",
            "table.info",
        ] {
            assert!(!belongs_to_manager(file, 1), "{file}");
        }
    }

    #[test]
    fn virtual_dependency_check_ignores_substrings_and_non_column_keywords() {
        use super::{expr_references_column, virtual_keyword_references_removed};
        use casa_core::{RecordField, ScalarValue, Value};

        let field = |name: &str, value: &str| {
            RecordField::new(name, Value::Scalar(ScalarValue::String(value.to_string())))
        };

        let mapped = field("_BaseMappedArrayEngine_Name", "MODEL_DATA_COMPRESSED");
        assert!(!virtual_keyword_references_removed(&mapped, &["DATA"]));
        assert!(!virtual_keyword_references_removed(
            &mapped,
            &["MODEL_DATA"]
        ));
        assert!(virtual_keyword_references_removed(
            &mapped,
            &["MODEL_DATA_COMPRESSED"]
        ));

        let cc_type = field("_CompressComplex_Type", "CompressComplex");
        assert!(!virtual_keyword_references_removed(
            &cc_type,
            &["CompressComplex"]
        ));

        let forward = field("_ForwardColumn_TableName", "../DATA");
        assert!(!virtual_keyword_references_removed(&forward, &["DATA"]));

        let calc = field("_VirtualTaQLEngine_CalcExpr", "MODEL_DATA * 2 + FLAG");
        assert!(!virtual_keyword_references_removed(&calc, &["DATA"]));
        assert!(virtual_keyword_references_removed(&calc, &["MODEL_DATA"]));
        assert!(virtual_keyword_references_removed(&calc, &["FLAG"]));

        // Non-ASCII characters in expressions must not panic on boundary slicing.
        assert!(!expr_references_column("α_DATA + β", "DATA"));
        assert!(expr_references_column("α + DATA", "DATA"));
    }
}
