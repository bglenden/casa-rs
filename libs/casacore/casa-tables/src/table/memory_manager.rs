// SPDX-License-Identifier: LGPL-3.0-or-later
//! A disk table whose schema persists and whose cells live in MemoryStMan.

use std::fs;

use crate::storage::table_control::{StagedTableDat, TableDatContents};
use crate::storage::{DataManagerInfo, StorageError, TABLE_INFO_FILE};

use super::*;

const MANAGER: &str = "MemoryStMan";

impl Table {
    /// Bind this table's cells to a single named MemoryStMan, and save its
    /// descriptor to disk. This table keeps the current cell values in
    /// memory; reopening the path starts with default values, as in
    /// casacore's `MSMBase::open64`.
    ///
    /// The output path must not already exist. This operation is intended
    /// for a newly constructed table (e.g. a FITS import with memory storage).
    #[cfg(unix)]
    pub fn into_named_memory_manager(
        mut self,
        path: &Path,
        manager_name: &str,
        lock: LockOptions,
    ) -> Result<Self, TableError> {
        let columns: Vec<String> = self
            .schema()
            .ok_or_else(|| {
                StorageError::FormatMismatch("a MemoryStMan descriptor requires a schema".into())
            })?
            .columns()
            .iter()
            .map(|column| column.name().to_owned())
            .collect();
        if !self.inner.rows_are_loaded() || self.source_path.is_some() {
            let rows = self.inner.rows()?.to_vec();
            let undefined = self.inner.undefined_cells()?.to_vec();
            self.inner = TableImpl::with_rows_keywords_and_schema(
                rows,
                undefined,
                self.inner.keywords().clone(),
                self.inner.all_column_keywords().clone(),
                self.inner.schema().cloned(),
            )
            .with_private_keywords(self.inner.private_keywords().clone());
        }
        let io = |error| StorageError::Io(error);
        fs::create_dir(path).map_err(io)?;
        self.lock_state = None;
        self.automatic_parts.clear();
        self.external_sync = None;
        self.virtual_columns.clear();
        self.virtual_bindings.clear();
        self.marked_for_delete = false;
        self.kind = TableKind::Memory;
        self.source_path = Some(path.to_path_buf());
        self.dm_info = if columns.is_empty() {
            Vec::new()
        } else {
            vec![DataManagerInfo {
                dm_type: MANAGER.to_string(),
                name: manager_name.into(),
                seq_nr: 0,
                columns,
            }]
        };
        if let Err(error) = self.write_memory_layout(path, manager_name) {
            let _ = fs::remove_dir_all(path);
            return Err(error);
        }
        let result = Self::open_with_lock_using(TableOptions::new(path), lock, |_| Ok(self));
        if result.is_err() {
            let _ = fs::remove_dir_all(path);
        }
        result
    }

    fn write_memory_layout(&self, path: &Path, name: &str) -> Result<(), TableError> {
        let schema = self.schema().ok_or_else(|| {
            StorageError::FormatMismatch("a MemoryStMan descriptor requires a schema".into())
        })?;
        let mut contents = TableDatContents::from_snapshot(
            schema,
            self.keywords(),
            self.inner.all_column_keywords(),
            self.row_count() as u64,
            MANAGER,
            &[],
            EndianFormat::default().is_big_endian(),
        );
        contents.table_desc.private_keywords = self.inner.private_keywords().clone();
        if schema.columns().is_empty() {
            contents.column_set.data_managers.clear();
        }
        for column in &mut contents.table_desc.columns {
            column.data_manager_type = MANAGER.into();
            column.data_manager_group = name.into();
        }
        let control = StagedTableDat::in_table_directory(path)?;
        self.note_persisted_write(path);
        control.publish(&contents)?;
        fs::write(path.join(TABLE_INFO_FILE), self.table_info.to_string())
            .map_err(StorageError::Io)?;
        Ok(())
    }

    /// Whether this table stores its cells in a memory manager while keeping
    /// a descriptor and a lock file at a persistent path.
    pub fn is_named_memory_manager(&self) -> bool {
        self.kind == TableKind::Memory && self.source_path.is_some()
    }

    /// Finish a write to a named MemoryStMan table. Metadata changes write
    /// the descriptor; cell changes stay on the current handle.
    pub fn finish_memory_manager_write(&self, metadata: bool) -> Result<(), TableError> {
        if self.is_named_memory_manager()
            && let Some(path) = &self.source_path
        {
            if metadata {
                let group = self
                    .dm_info
                    .first()
                    .map_or(MANAGER, |manager| manager.name.as_str());
                self.write_memory_layout(path, group)?;
            }
            self.mark_flushed();
        }
        Ok(())
    }

    pub(super) fn memory_manager_snapshot(snapshot: &StorageSnapshot) -> bool {
        !snapshot.dm_info.is_empty()
            && snapshot
                .dm_info
                .iter()
                .all(|manager| manager.dm_type == MANAGER)
    }

    pub(super) fn from_memory_manager_snapshot(
        path: PathBuf,
        mut snapshot: StorageSnapshot,
        rows: usize,
    ) -> Self {
        // MSMBase::flush writes no manager name. A reopened manager reports
        // its type name as its group (even if a named handle created it).
        for manager in &mut snapshot.dm_info {
            manager.name = MANAGER.into();
        }
        let default = snapshot
            .schema
            .as_ref()
            .expect("memory table has a schema")
            .default_row();
        let inner = TableImpl::with_rows_keywords_and_schema(
            vec![default; rows],
            Vec::new(),
            snapshot.keywords,
            snapshot.column_keywords,
            snapshot.schema,
        )
        .with_private_keywords(snapshot.private_keywords);
        Self {
            inner,
            source_path: Some(path),
            kind: TableKind::Memory,
            virtual_columns: snapshot.virtual_columns,
            virtual_bindings: Vec::new(),
            table_info: snapshot.table_info,
            dm_info: snapshot.dm_info,
            external_sync: None,
            measures: None,
            marked_for_delete: false,
            #[cfg(unix)]
            lock_state: None,
            #[cfg(unix)]
            automatic_parts: Vec::new(),
        }
    }
}

#[cfg(all(test, unix))]
mod tests {
    use casa_core::{PrimitiveType, RecordField, RecordValue, ScalarValue, Value};
    use tempfile::tempdir;

    use crate::{ColumnSchema, LockMode, LockOptions, LockType, Table, TableOptions, TableSchema};

    #[test]
    fn into_named_memory_manager_validates_schema_handles_empty_columns_and_keeps_private_keywords()
    {
        let dir = tempdir().unwrap();

        let no_schema_path = dir.path().join("no_schema");
        assert!(
            Table::new()
                .into_named_memory_manager(
                    &no_schema_path,
                    "mem",
                    LockOptions::new(LockMode::UserLocking),
                )
                .is_err()
        );
        assert!(!no_schema_path.exists());

        let zero_col_path = dir.path().join("zero_col");
        let zero_col = Table::with_schema(TableSchema::new(Vec::new()).unwrap())
            .into_named_memory_manager(
                &zero_col_path,
                "mem",
                LockOptions::new(LockMode::UserLocking),
            )
            .unwrap();
        assert!(zero_col.data_manager_info().is_empty());

        let pk_path = dir.path().join("with_pk");
        let schema =
            TableSchema::new(vec![ColumnSchema::scalar("id", PrimitiveType::Int32)]).unwrap();
        let mut table = Table::with_schema(schema.clone());
        table.inner = crate::table_impl::TableImpl::with_rows_keywords_and_schema(
            Vec::new(),
            Vec::new(),
            RecordValue::default(),
            std::collections::HashMap::new(),
            Some(schema),
        )
        .with_private_keywords(RecordValue::new(vec![RecordField::new(
            "TAG",
            Value::Scalar(ScalarValue::String("keep".into())),
        )]));
        table
            .add_row(RecordValue::new(vec![RecordField::new(
                "id",
                Value::Scalar(ScalarValue::Int32(42)),
            )]))
            .unwrap();
        let _mem = table
            .into_named_memory_manager(&pk_path, "mem", LockOptions::new(LockMode::UserLocking))
            .unwrap();
        let reopened = Table::open(TableOptions::new(&pk_path)).unwrap();
        assert_eq!(
            reopened.inner.private_keywords().get("TAG"),
            Some(&Value::Scalar(ScalarValue::String("keep".into())))
        );
    }

    #[test]
    fn into_named_memory_manager_materializes_lazy_rows_before_detaching_source() {
        let dir = tempdir().unwrap();
        let src_path = dir.path().join("src");
        let mem_path = dir.path().join("mem");
        let schema =
            TableSchema::new(vec![ColumnSchema::scalar("id", PrimitiveType::Int32)]).unwrap();
        let mut src = Table::with_schema(schema);
        src.add_row(RecordValue::new(vec![RecordField::new(
            "id",
            Value::Scalar(ScalarValue::Int32(99)),
        )]))
        .unwrap();
        src.save(TableOptions::new(&src_path)).unwrap();

        let lazy = Table::open(TableOptions::new(&src_path)).unwrap();
        assert!(!lazy.inner.rows_are_loaded());
        let mem = lazy
            .into_named_memory_manager(&mem_path, "mem", LockOptions::new(LockMode::UserLocking))
            .unwrap();
        std::fs::remove_dir_all(&src_path).unwrap();
        assert_eq!(
            mem.cell(0, "id").unwrap(),
            Some(&Value::Scalar(ScalarValue::Int32(99)))
        );
    }

    #[test]
    fn into_named_memory_manager_detaches_loaded_disk_table_and_releases_prior_lock() {
        let dir = tempdir().unwrap();
        let src_path = dir.path().join("src_loaded");
        let mem_path = dir.path().join("mem_nolock");
        let schema =
            TableSchema::new(vec![ColumnSchema::scalar("id", PrimitiveType::Int32)]).unwrap();
        let mut src = Table::with_schema(schema);
        src.add_row(RecordValue::new(vec![RecordField::new(
            "id",
            Value::Scalar(ScalarValue::Int32(123)),
        )]))
        .unwrap();
        src.save(TableOptions::new(&src_path)).unwrap();

        let mut loaded = Table::open_with_lock(
            TableOptions::new(&src_path),
            LockOptions::new(LockMode::PermanentLocking),
        )
        .unwrap();
        assert!(loaded.has_lock(LockType::Write));
        // Loading rows leaves `lazy_rows` attached to `src_path` on the original handle.
        assert_eq!(loaded.rows().unwrap().len(), 1);
        assert!(loaded.inner.retained_plain_table_dat().is_some());
        loaded.mark_for_delete();

        let mem = loaded
            .into_named_memory_manager(&mem_path, "mem", LockOptions::new(LockMode::NoLocking))
            .unwrap();
        assert!(mem.inner.retained_plain_table_dat().is_none());
        assert!(!mem.has_lock(LockType::Read));
        assert!(!mem.has_lock(LockType::Write));

        // Another writer can now acquire a write lock on `src_path`, confirming the old lock dropped.
        let mut peer = Table::open_with_lock(
            TableOptions::new(&src_path),
            LockOptions::new(LockMode::UserLocking),
        )
        .unwrap();
        assert!(peer.lock(LockType::Write, 1).unwrap());
        peer.unlock().unwrap();
        drop(peer);

        std::fs::remove_dir_all(&src_path).unwrap();
        assert_eq!(
            mem.cell(0, "id").unwrap(),
            Some(&Value::Scalar(ScalarValue::Int32(123)))
        );
        // Dropping `mem` must not delete `mem_path` from the inherited `marked_for_delete` flag.
        drop(mem);
        assert!(mem_path.exists());
    }
}
