// SPDX-License-Identifier: LGPL-3.0-or-later
//! The rows a table holds on disk, which a partial in-place save must leave
//! `table.dat` describing (#880).
//!
//! casacore rewrites `table.dat` only when a table's structure changed or
//! the table is closed (`PlainTable::putFile`). Row additions and removals
//! can publish a different count in `table.lock`'s sync data. A partial save
//! that rewrites `table.dat` uses the persisted count for both descriptor
//! fields because casacore reconciles storage managers against that count.

use super::*;
use crate::storage::table_control::TableDatContents;

/// The rows the table at `table_dir` holds as persisted, counted as
/// [`Table::open`] counts them, preferring a nonzero published sync count.
pub(super) fn persisted_row_count(table_dir: &Path, table_dat: &TableDatContents) -> u64 {
    table_dat.effective_row_count(table_dir, None)
}

impl Table {
    /// Borrow this disk table for partial saves without changing row identity.
    ///
    /// Refuses unsaved changes to the row sequence, including a removal and
    /// insertion that leave its length unchanged. The write still checks the
    /// disk count under the write lock, since another process can change it.
    ///
    /// ```compile_fail,E0499
    /// use casa_tables::Table;
    /// fn invalid(table: &mut Table) {
    ///     let mut patch = table.prepare_patch().unwrap();
    ///     table.remove_rows(&[0]).unwrap();
    ///     patch.save_selected_columns(&["DATA"]).unwrap();
    /// }
    /// ```
    pub fn prepare_patch(&mut self) -> Result<TablePatch<'_>, TableError> {
        let path = self
            .source_path
            .as_deref()
            .ok_or_else(|| TableError::Storage("table has no source path".into()))?;
        self.require_unchanged_row_sequence(path)?;
        Ok(TablePatch {
            table: self,
            write_lock: None,
            max_run_bytes: crate::storage::tiled_stman::MAX_COALESCED_RUN_BYTES,
        })
    }

    /// The rows the plain table at `table_dir` holds on disk, counted as
    /// [`Table::open`] counts them, read from `table.dat` and `table.lock`
    /// without loading a row: for a caller that admits the memory an open
    /// will take before it opens.
    ///
    /// # Errors
    ///
    /// The control file cannot be read, or the table is not a plain table.
    pub fn rows_on_disk(table_dir: &Path) -> Result<usize, TableError> {
        let control = table_dir.join(crate::storage::TABLE_CONTROL_FILE);
        let table_dat = crate::storage::table_control::read_table_dat(&control)?;
        let count = persisted_row_count(table_dir, &table_dat);
        usize::try_from(count).map_err(|_| {
            TableError::Storage(format!(
                "persisted row count {count} in {} exceeds usize",
                table_dir.display()
            ))
        })
    }

    pub(super) fn require_unchanged_row_sequence(
        &self,
        table_dir: &Path,
    ) -> Result<(), TableError> {
        if self.inner.rows_reshaped() {
            return Err(TableError::Storage(format!(
                "a partial in-place save cannot write {}: rows were added or removed since \
                 the table was opened or saved in full; save the whole table instead",
                table_dir.display()
            )));
        }
        Ok(())
    }

    /// Check that a partial in-place save may write the table at
    /// `table_dir`, whose `table.dat` is `table_dat`, and return the rows the
    /// table holds there.
    ///
    /// A partial save rewrites some data managers and leaves the others, so
    /// this handle's rows must be the ones on disk: none added, inserted or
    /// removed since the table was opened or last saved in full, and as many
    /// as the disk holds. Otherwise the rewritten managers would disagree
    /// with the others, or with `table.dat`, about the rows, and casacore
    /// refuses the table. The check writes nothing, so a refused save leaves
    /// the disk as it was.
    pub(super) fn require_persisted_rows(
        &self,
        table_dir: &Path,
        table_dat: &TableDatContents,
    ) -> Result<u64, TableError> {
        self.require_unchanged_row_sequence(table_dir)?;
        let persisted = persisted_row_count(table_dir, table_dat);
        if self.row_count() as u64 != persisted {
            return Err(TableError::Storage(format!(
                "a partial in-place save cannot write {}: it holds {persisted} rows on disk \
                 and this handle {}; reopen the table",
                table_dir.display(),
                self.row_count()
            )));
        }
        Ok(persisted)
    }

    /// Mark the in-memory state clean after its full save succeeds.
    pub(super) fn note_full_save(&self, path: &Path) {
        if self
            .source_path
            .as_deref()
            .is_some_and(|source| locking::same_directory(source, path))
        {
            self.inner.note_rows_persisted();
            self.mark_flushed();
        }
    }
}
