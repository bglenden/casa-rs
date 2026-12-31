// SPDX-License-Identifier: LGPL-3.0-or-later
//! Scope of edits that a locked handle has yet to persist.

use std::collections::{BTreeSet, HashMap};
use std::sync::{Mutex, PoisonError};

use super::{RecordValue, TableError, TableImpl};

#[derive(Debug, Default, Clone)]
pub(crate) struct DirtyChanges {
    // Atomic table-keyword publication leaves column keywords and TableInfo on disk unchanged.
    table_keywords: bool,
    other_metadata: bool,
    /// Row count/order or schema changed, or a raw mutable row slice escaped.
    pub(crate) whole: bool,
    /// First row of a tracked append, with earlier rows still in disk order.
    pub(crate) appended_from: Option<usize>,
    pub(crate) added_columns: BTreeSet<String>,
    pub(crate) cells: HashMap<String, BTreeSet<usize>>,
}

impl DirtyChanges {
    pub(crate) fn has_metadata(&self) -> bool {
        self.table_keywords || self.other_metadata
    }

    fn is_empty(&self) -> bool {
        !self.has_metadata()
            && !self.whole
            && self.appended_from.is_none()
            && self.added_columns.is_empty()
            && self.cells.is_empty()
    }
}

impl TableImpl {
    pub(crate) fn track_dirty_changes(&mut self) {
        self.dirty = Some(Mutex::new(DirtyChanges::default()));
    }

    pub(crate) fn dirty_changes(&self) -> Option<DirtyChanges> {
        self.dirty
            .as_ref()
            .map(|dirty| dirty.lock().unwrap_or_else(PoisonError::into_inner).clone())
    }

    pub(crate) fn has_dirty_changes(&self) -> Option<bool> {
        self.dirty.as_ref().map(|dirty| {
            !dirty
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .is_empty()
        })
    }

    pub(crate) fn note_change(&mut self) {
        self.record_change(|dirty| dirty.whole = true);
    }

    pub(crate) fn note_row_append(&mut self, row: usize) {
        self.record_change(|dirty| {
            dirty.appended_from.get_or_insert(row);
        });
    }

    pub(crate) fn note_append_saved(&mut self) {
        if let Some(dirty) = &mut self.dirty {
            let dirty = dirty.get_mut().unwrap_or_else(PoisonError::into_inner);
            if let Some(first) = dirty.appended_from.take() {
                dirty.cells.retain(|_, rows| {
                    rows.retain(|&row| row < first);
                    !rows.is_empty()
                });
            }
        }
    }

    pub(crate) fn note_column_added(&mut self, column: &str) {
        self.record_change(|dirty| {
            dirty.added_columns.insert(column.to_owned());
        });
    }

    pub(crate) fn note_added_column_saved(&mut self, column: &str) {
        if let Some(dirty) = &mut self.dirty {
            dirty
                .get_mut()
                .unwrap_or_else(PoisonError::into_inner)
                .added_columns
                .remove(column);
        }
    }

    pub(super) fn is_unpersisted_added_column(&self, column: &str) -> bool {
        self.dirty.as_ref().is_some_and(|dirty| {
            dirty
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .added_columns
                .contains(column)
        })
    }

    pub(super) fn has_unpersisted_scalar_edits(&self) -> bool {
        if self
            .pending_scalar_cells
            .by_column
            .values()
            .any(|cells| !cells.is_empty())
        {
            return true;
        }
        let any_warm = self
            .loaded_scalar_columns
            .values()
            .any(|cached| cached.get().is_some());
        if !any_warm {
            return false;
        }
        match &self.dirty {
            Some(dirty) => dirty
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .cells
                .keys()
                .any(|column| self.has_loaded_scalar_column(column)),
            None => self.generation() != 0,
        }
    }

    pub(super) fn note_table_keywords_change(&mut self) {
        self.record_change(|dirty| dirty.table_keywords = true);
    }

    pub(crate) fn note_metadata_change(&mut self) {
        self.record_change(|dirty| dirty.other_metadata = true);
    }

    pub(crate) fn note_cell_change(&mut self, row: usize, name: &str) {
        self.record_change(|dirty| {
            if let Some(rows) = dirty.cells.get_mut(name) {
                rows.insert(row);
            } else {
                dirty.cells.insert(name.to_owned(), BTreeSet::from([row]));
            }
        });
    }

    pub(crate) fn note_row_change(&mut self, row: usize) {
        self.generation = self.generation.wrapping_add(1);
        if let Some(dirty) = &mut self.dirty {
            let dirty = dirty.get_mut().unwrap_or_else(PoisonError::into_inner);
            if let Some(schema) = &self.schema {
                for column in schema.columns() {
                    if let Some(rows) = dirty.cells.get_mut(column.name()) {
                        rows.insert(row);
                    } else {
                        dirty
                            .cells
                            .insert(column.name().to_owned(), BTreeSet::from([row]));
                    }
                }
            } else {
                dirty.whole = true;
            }
        }
    }

    fn record_change(&mut self, register: impl FnOnce(&mut DirtyChanges)) {
        self.generation = self.generation.wrapping_add(1);
        if let Some(dirty) = &mut self.dirty {
            register(dirty.get_mut().unwrap_or_else(PoisonError::into_inner));
        }
    }

    pub(crate) fn note_table_keywords_saved(&self) {
        if let Some(dirty) = &self.dirty {
            dirty
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .table_keywords = false;
        }
    }

    pub(crate) fn note_metadata_saved(&self) {
        if let Some(dirty) = &self.dirty {
            let mut dirty = dirty.lock().unwrap_or_else(PoisonError::into_inner);
            dirty.table_keywords = false;
            dirty.other_metadata = false;
        }
    }

    pub(crate) fn note_selected_cells_saved(&mut self, columns: &[&str], sorted_rows: &[usize]) {
        let Some(dirty) = &mut self.dirty else {
            return;
        };
        let dirty = dirty.get_mut().unwrap_or_else(PoisonError::into_inner);
        for column in columns {
            if sorted_rows.is_empty() {
                dirty.cells.remove(*column);
            } else if let Some(rows) = dirty.cells.get_mut(*column) {
                rows.retain(|row| sorted_rows.binary_search(row).is_err());
                if rows.is_empty() {
                    dirty.cells.remove(*column);
                }
            }
        }
    }

    pub(crate) fn clear_dirty_changes(&self) {
        if let Some(dirty) = &self.dirty {
            *dirty.lock().unwrap_or_else(PoisonError::into_inner) = DirtyChanges::default();
        }
    }

    /// Apply a typed or record cell edit to a materialized row and clear
    /// that cell's undefined marker without marking the whole row dirty.
    pub(crate) fn editable_cell_row(
        &mut self,
        row: usize,
        name: &str,
    ) -> Result<&mut RecordValue, TableError> {
        if self.is_unloaded_construction() {
            return Err(TableError::RowOutOfBounds {
                row_index: row,
                row_count: 0,
            });
        }
        let row_count = self.ensure_loaded_mut()?.rows.len();
        if row >= row_count {
            return Err(TableError::RowOutOfBounds {
                row_index: row,
                row_count,
            });
        }
        self.note_cell_change(row, name);
        let loaded = self
            .loaded_rows
            .get_mut()
            .expect("row store initialized before cell edit");
        if let Some(undefined) = loaded.undefined_cells.get_mut(row) {
            undefined.remove(name);
        }
        Ok(&mut loaded.rows[row])
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use casa_core::{ArrayValue, PrimitiveType, RecordField, RecordValue, ScalarValue, Value};
    use ndarray::ArrayD;

    use crate::{
        ColumnOptions, ColumnSchema, DataManagerKind, Table, TableError, TableOptions, TableSchema,
        storage::{RetainedTableReadMetadata, table_control},
        table_impl::TableImpl,
    };

    fn scalar_schema() -> TableSchema {
        TableSchema::new(vec![
            ColumnSchema::scalar("antenna", PrimitiveType::Int32),
            ColumnSchema::scalar("other", PrimitiveType::Int32),
        ])
        .unwrap()
    }

    fn scalar_table(path: &std::path::Path) {
        let mut table = Table::with_schema(scalar_schema());
        for i in 0..3 {
            table
                .add_row(RecordValue::new(vec![
                    RecordField::new("antenna", Value::Scalar(ScalarValue::Int32(i))),
                    RecordField::new("other", Value::Scalar(ScalarValue::Int32(i + 10))),
                ]))
                .unwrap();
        }
        table
            .save(TableOptions::new(path).with_data_manager(DataManagerKind::StandardStMan))
            .unwrap();
    }

    fn lazy_impl_for_plain(path: &std::path::Path, schema: TableSchema, rows: usize) -> TableImpl {
        let table_dat = table_control::read_table_dat(&path.join("table.dat")).unwrap();
        let retained = RetainedTableReadMetadata::open(path, table_dat).unwrap();
        let mut inner = TableImpl::with_lazy_rows_keywords_and_schema(
            rows,
            RecordValue::default(),
            HashMap::new(),
            Some(schema),
            path.to_path_buf(),
            Some(retained),
        );
        inner.track_dirty_changes();
        inner
    }

    fn write_scalar_prepared(table: &mut Table, row: usize, column: &str, value: i32) {
        let mut prepared = table.row_accessor_mut().prepare(&[column]).unwrap();
        prepared.seek(row).unwrap();
        prepared
            .set_value_at(0, Value::Scalar(ScalarValue::Int32(value)))
            .unwrap();
        prepared.flush().unwrap();
    }

    #[test]
    fn install_schema_preserves_warm_scalar_column_edits() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("warm_schema");
        scalar_table(&path);

        // 1. add_column(..., None) after warming and editing a scalar column.
        let mut table = Table::open(TableOptions::new(&path)).unwrap();
        assert_eq!(
            table
                .column_accessor("antenna")
                .unwrap()
                .scalar_cell(0)
                .unwrap(),
            &ScalarValue::Int32(0)
        );
        write_scalar_prepared(&mut table, 0, "antenna", 99);
        table
            .add_column(
                ColumnSchema::array_variable("vis", PrimitiveType::Float32, Some(2)),
                None,
            )
            .unwrap();
        assert!(table.retained_cell_cache_bytes().is_some());
        assert_eq!(
            table
                .column_accessor("antenna")
                .unwrap()
                .scalar_cell(0)
                .unwrap(),
            &ScalarValue::Int32(99)
        );

        // 2. remove_column on an unrelated column preserves warm scalar edit.
        let mut table2 = Table::open(TableOptions::new(&path)).unwrap();
        let _ = table2
            .column_accessor("antenna")
            .unwrap()
            .scalar_cell(1)
            .unwrap();
        write_scalar_prepared(&mut table2, 1, "antenna", 77);
        table2.remove_column("other").unwrap();
        assert_eq!(
            table2
                .column_accessor("antenna")
                .unwrap()
                .scalar_cell(1)
                .unwrap(),
            &ScalarValue::Int32(77)
        );

        // 3. clear_schema preserves warm scalar edit before materialization.
        let mut table3 = Table::open(TableOptions::new(&path)).unwrap();
        let _ = table3
            .column_accessor("antenna")
            .unwrap()
            .scalar_cell(2)
            .unwrap();
        write_scalar_prepared(&mut table3, 2, "antenna", 55);
        table3.clear_schema();
        assert_eq!(
            table3.rows().unwrap()[2].get("antenna"),
            Some(&Value::Scalar(ScalarValue::Int32(55)))
        );
    }

    #[test]
    fn cached_cell_writes_clear_undefined_cells_on_resident_rows() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("resident_undef");
        let schema = TableSchema::new(vec![
            ColumnSchema::scalar("opt", PrimitiveType::Int32)
                .with_options(ColumnOptions {
                    undefined: true,
                    ..ColumnOptions::default()
                })
                .unwrap(),
            ColumnSchema::array_variable("vis", PrimitiveType::Float32, Some(1)),
        ])
        .unwrap();
        let mut table = Table::with_schema(schema);
        table.add_row(RecordValue::default()).unwrap();
        assert!(table.undefined_cells().unwrap()[0].contains("opt"));

        let arr = ArrayValue::Float32(ArrayD::from_shape_vec(vec![2], vec![1.5, 2.5]).unwrap());
        {
            let mut row = table.row_accessor_mut().prepare(&["opt", "vis"]).unwrap();
            row.seek(0).unwrap();
            row.set_value_at(0, Value::Scalar(ScalarValue::Int32(42)))
                .unwrap();
            row.set_value_at(1, Value::Array(arr.clone())).unwrap();
            row.flush().unwrap();
        }
        assert!(!table.undefined_cells().unwrap()[0].contains("opt"));
        assert!(!table.undefined_cells().unwrap()[0].contains("vis"));

        table
            .save(TableOptions::new(&path).with_data_manager(DataManagerKind::StandardStMan))
            .unwrap();
        let reopened = Table::open(TableOptions::new(&path)).unwrap();
        assert_eq!(
            reopened
                .column_accessor("opt")
                .unwrap()
                .scalar_cell(0)
                .unwrap(),
            &ScalarValue::Int32(42)
        );
        assert_eq!(
            reopened
                .column_accessor("vis")
                .unwrap()
                .array_cell(0)
                .unwrap(),
            &arr
        );
    }

    #[test]
    fn row_reshaping_guards_construction_descriptors_bounds_and_clears_caches() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("construction");
        scalar_table(&path);

        let mut construction =
            Table::open_metadata_for_construction(TableOptions::new(&path), 5).unwrap();
        let sample = RecordValue::new(vec![
            RecordField::new("antenna", Value::Scalar(ScalarValue::Int32(1))),
            RecordField::new("other", Value::Scalar(ScalarValue::Int32(2))),
        ]);
        assert_eq!(
            construction.insert_row(1, sample.clone()),
            Err(TableError::RowOutOfBounds {
                row_index: 1,
                row_count: 0,
            })
        );
        assert!(matches!(
            construction.insert_row(0, sample.clone()),
            Err(TableError::Storage(_))
        ));
        assert!(matches!(
            construction.add_row(sample.clone()),
            Err(TableError::Storage(_))
        ));
        assert_eq!(construction.row_count(), 5);
        assert!(construction.retained_cell_cache_bytes().is_some());

        let mut inner = lazy_impl_for_plain(&path, scalar_schema(), 3);
        let _ = inner.scalar_cell(0, "antenna").unwrap();
        assert!(inner.has_loaded_scalar_column("antenna"));
        assert!(matches!(
            inner.remove_rows(&[10]),
            Err(TableError::RowOutOfBounds {
                row_index: 10,
                row_count: 3
            })
        ));
        assert!(matches!(
            inner.remove_rows(&[1, 1]),
            Err(TableError::InvalidRowRange {
                start: 1,
                end: 1,
                row_count: 3
            })
        ));
        assert_eq!(inner.generation(), 0);
        assert_eq!(inner.row_count(), 3);

        inner.add_row(sample).unwrap();
        assert!(!inner.has_loaded_scalar_column("antenna"));
        assert_eq!(inner.dirty_changes().unwrap().appended_from, Some(3));
    }

    #[test]
    fn failed_mutators_leave_dirty_generation_and_schema_intact() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rollback");
        scalar_table(&path);

        let mut inner = lazy_impl_for_plain(&path, scalar_schema(), 3);
        assert!(matches!(
            inner.editable_cell_row(999, "antenna"),
            Err(TableError::RowOutOfBounds {
                row_index: 999,
                row_count: 3
            })
        ));
        assert_eq!(inner.generation(), 0);
        assert_eq!(inner.has_dirty_changes(), Some(false));
        assert!(inner.row_mut(999).unwrap().is_none());
        assert_eq!(inner.generation(), 0);
        assert_eq!(inner.has_dirty_changes(), Some(false));

        // Construction descriptor cell mutators fail without dropping row_count to 0.
        let mut construction =
            Table::open_metadata_for_construction(TableOptions::new(&path), 5).unwrap();
        assert!(matches!(
            construction.set_cell(0, "antenna", Value::Scalar(ScalarValue::Int32(1))),
            Err(TableError::RowOutOfBounds {
                row_index: 0,
                row_count: 0
            })
        ));
        assert_eq!(construction.row_count(), 5);
        assert!(construction.retained_cell_cache_bytes().is_some());

        // Failed install_added_column with default value rolls back schema & dirty state.
        let mut broken = Table::open(TableOptions::new(&path)).unwrap();
        std::fs::remove_file(path.join("table.f0")).unwrap();
        assert!(
            broken
                .add_column(
                    ColumnSchema::scalar("added", PrimitiveType::Int32),
                    Some(Value::Scalar(ScalarValue::Int32(0))),
                )
                .is_err()
        );
        assert!(broken.schema().unwrap().column("added").is_none());
    }

    #[test]
    fn discard_scalar_cells_and_note_append_saved_keep_coherent_state() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("discard_state");
        scalar_table(&path);

        let mut inner = lazy_impl_for_plain(&path, scalar_schema(), 3);
        let _ = inner.scalar_cell(0, "antenna").unwrap();
        assert!(
            inner
                .set_cached_scalar_cell(0, "antenna", ScalarValue::Int32(91))
                .unwrap()
                .is_none()
        );
        // Discarding row 0 directly (even before note_selected_cells_saved) must
        // not re-insert row 0 or leave an empty pending map behind.
        inner.discard_pending_cell_updates(&["antenna"], &[0]);
        assert!(!inner.has_loaded_scalar_column("antenna"));
        assert!(!inner.has_pending_scalar_cells("antenna"));
        assert!(inner.retained_lazy_metadata_heap_bytes().is_some());

        // Untracked handle preserves unsaved rows when discarding another row.
        let mut untracked = TableImpl::with_lazy_rows_keywords_and_schema(
            3,
            RecordValue::default(),
            HashMap::new(),
            Some(scalar_schema()),
            path.clone(),
            None,
        );
        let _ = untracked.scalar_cell(0, "antenna").unwrap();
        untracked
            .set_cached_scalar_cell(0, "antenna", ScalarValue::Int32(41))
            .unwrap();
        untracked
            .set_cached_scalar_cell(1, "antenna", ScalarValue::Int32(42))
            .unwrap();
        untracked.discard_pending_cell_updates(&["antenna"], &[0]);
        assert!(matches!(
            untracked.scalar_cell(1, "antenna").unwrap(),
            crate::table_impl::LazyScalarLookup::Hit(ScalarValue::Int32(42))
        ));

        // note_append_saved clears only rows >= appended_from and is a no-op when
        // appended_from is None.
        let mut dirty_impl = lazy_impl_for_plain(&path, scalar_schema(), 3);
        dirty_impl.note_cell_change(0, "antenna");
        dirty_impl.note_row_append(3);
        dirty_impl.note_cell_change(3, "antenna");
        dirty_impl.note_append_saved();
        let snapshot = dirty_impl.dirty_changes().unwrap();
        assert_eq!(snapshot.appended_from, None);
        assert_eq!(
            snapshot
                .cells
                .get("antenna")
                .map(|s| s.iter().copied().collect::<Vec<_>>()),
            Some(vec![0])
        );
        dirty_impl.note_append_saved();
        assert_eq!(
            dirty_impl
                .dirty_changes()
                .unwrap()
                .cells
                .get("antenna")
                .map(|s| s.iter().copied().collect::<Vec<_>>()),
            Some(vec![0])
        );
    }

    #[test]
    fn pending_array_deduplicates_rewrites_and_accounts_for_cache_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("pending_bytes");
        let schema = TableSchema::new(vec![ColumnSchema::array_variable(
            "vis",
            PrimitiveType::Float32,
            Some(1),
        )])
        .unwrap();
        let mut src = Table::with_schema(schema.clone());
        for v in [1.0_f32, 2.0_f32] {
            src.add_row(RecordValue::new(vec![RecordField::new(
                "vis",
                Value::Array(ArrayValue::Float32(
                    ArrayD::from_shape_vec(vec![64], vec![v; 64]).unwrap(),
                )),
            )]))
            .unwrap();
        }
        src.save(TableOptions::new(&path).with_data_manager(DataManagerKind::StandardStMan))
            .unwrap();

        let mut inner = lazy_impl_for_plain(&path, schema, 2);
        assert_eq!(inner.retained_cell_cache_bytes(), Some(0));
        let _ = inner.array_cell(0, "vis").unwrap();
        assert!(inner.retained_cell_cache_bytes().unwrap() > 0);

        for pass in 0..5 {
            for row in [0, 1] {
                let arr = ArrayValue::Float32(
                    ArrayD::from_shape_vec(vec![64], vec![(pass * 10 + row) as f32; 64]).unwrap(),
                );
                assert!(
                    inner
                        .set_cached_array_cell(row, "vis", arr)
                        .unwrap()
                        .is_none()
                );
            }
        }
        assert_eq!(inner.pending_array_cells("vis").unwrap().len(), 2);
        assert!(inner.retained_cell_cache_bytes().unwrap() >= 2 * 64 * size_of::<f32>());

        inner.discard_pending_cell_updates(&["vis"], &[0, 1]);
        assert_eq!(inner.retained_cell_cache_bytes(), Some(0));
    }
}
