// SPDX-License-Identifier: LGPL-3.0-or-later
//! Row locations through reference and concatenation descriptors.

use std::collections::HashSet;
use std::path::PathBuf;

use crate::storage::table_control::{TableDatResult, read_table_dat_dispatch};
use crate::storage::{CompositeStorage, TABLE_CONTROL_FILE};
use crate::table_path::add_directory_for_link;

use super::{Table, TableError};

const MAX_ROW_SOURCE_HOPS: usize = 128;

fn resolve_linked_table(link: &str, owner: &std::path::Path) -> Result<PathBuf, TableError> {
    let target = add_directory_for_link(link, owner);
    if target.as_os_str().is_empty() {
        return Err(TableError::Storage("empty table link".into()));
    }
    Ok(target)
}

impl Table {
    /// Return each row's number in the root table, in view order. Repeated
    /// rows stay repeated, and mappings from nested references are composed.
    /// A plain, concatenated, or memory table is its own root.
    ///
    /// An unreadable parent, invalid mapping, or reference cycle is an error.
    /// This reads each reference's on-disk metadata; it does not read its cells.
    ///
    /// # C++ equivalent
    ///
    /// `Table::rowNumbers()`.
    pub fn root_row_numbers(&self) -> Result<Vec<u64>, TableError> {
        let mut rows: Vec<u64> = (0..self.row_count()).map(|row| row as u64).collect();
        let Some(mut path) = self.source_path.clone() else {
            return Ok(rows);
        };
        let mut seen = HashSet::new();
        let mut followed_ref = false;
        for _ in 0..MAX_ROW_SOURCE_HOPS {
            let real = std::fs::canonicalize(&path)
                .map_err(|error| TableError::Storage(error.to_string()))?;
            if !seen.insert(real) {
                return Err(TableError::Storage("reference table cycle".into()));
            }
            let control = path.join(TABLE_CONTROL_FILE);
            match read_table_dat_dispatch(&control)? {
                TableDatResult::Ref(reference) => {
                    followed_ref = true;
                    for row in &mut rows {
                        let index = usize::try_from(*row).map_err(|_| {
                            TableError::Storage("reference row is too large".into())
                        })?;
                        *row = *reference.row_map.get(index).ok_or_else(|| {
                            TableError::Storage(format!("reference row {index} is out of bounds"))
                        })?;
                    }
                    path = resolve_linked_table(&reference.parent_relative_path, &path)?;
                }
                TableDatResult::Plain(plain) => {
                    if followed_ref {
                        let count = super::persisted_rows::persisted_row_count(&path, &plain);
                        if let Some(&bad) = rows.iter().find(|&&row| row >= count) {
                            return Err(TableError::Storage(format!(
                                "reference row {bad} is out of bounds for root table with {count} rows"
                            )));
                        }
                    }
                    return Ok(rows);
                }
                TableDatResult::Concat(_) => return Ok(rows),
            }
        }
        Err(TableError::Storage(
            "reference table chain is too deep".into(),
        ))
    }

    /// Find the physical table directory containing a logical row. This
    /// follows reference row maps and concatenated member boundaries without
    /// loading any cells. A memory table returns `None`.
    ///
    /// # Errors
    /// The view row is invalid or a source descriptor is unreadable or cyclic.
    pub fn physical_row_path(&self, row: usize) -> Result<Option<PathBuf>, TableError> {
        self.require_row_index_without_loading_rows(row)?;
        let Some(mut path) = self.source_path.clone() else {
            return Ok(None);
        };
        let mut row = row;
        let mut seen = HashSet::new();
        let mut traversed = false;
        for _ in 0..MAX_ROW_SOURCE_HOPS {
            let real = std::fs::canonicalize(&path)
                .map_err(|error| TableError::Storage(error.to_string()))?;
            if !seen.insert(real) {
                return Err(TableError::Storage("table row source cycle".into()));
            }
            match read_table_dat_dispatch(&path.join(TABLE_CONTROL_FILE))? {
                TableDatResult::Plain(plain) => {
                    if traversed {
                        let count = super::persisted_rows::persisted_row_count(&path, &plain);
                        if (row as u64) >= count {
                            return Err(TableError::Storage(format!(
                                "physical row {row} is out of bounds for table with {count} rows"
                            )));
                        }
                    }
                    return Ok(Some(path));
                }
                TableDatResult::Ref(reference) => {
                    traversed = true;
                    row = reference
                        .row_map
                        .get(row)
                        .and_then(|&index| usize::try_from(index).ok())
                        .ok_or_else(|| TableError::Storage("invalid reference row".into()))?;
                    path = resolve_linked_table(&reference.parent_relative_path, &path)?;
                }
                TableDatResult::Concat(concat) => {
                    traversed = true;
                    let mut found = None;
                    for link in &concat.table_paths {
                        let member = resolve_linked_table(link, &path)?;
                        let count = CompositeStorage.load_metadata_only(&member)?.row_count;
                        if row < count {
                            found = Some(member);
                            break;
                        }
                        row -= count;
                    }
                    path = found.ok_or_else(|| {
                        TableError::Storage("invalid concatenated table row".into())
                    })?;
                }
            }
        }
        Err(TableError::Storage(
            "table row source chain is too deep".into(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ColumnSchema, TableOptions, TableSchema};
    use casa_core::{PrimitiveType, RecordField, RecordValue, ScalarValue, Value};

    fn make_plain_table(rows: i32) -> Table {
        let schema =
            TableSchema::new(vec![ColumnSchema::scalar("id", PrimitiveType::Int32)]).unwrap();
        let mut table = Table::with_schema(schema);
        for id in 0..rows {
            table
                .add_row(RecordValue::new(vec![RecordField::new(
                    "id",
                    Value::Scalar(ScalarValue::Int32(id)),
                )]))
                .unwrap();
        }
        table
    }

    #[test]
    fn memory_table_without_source_path_returns_identity_rows_and_no_physical_path() {
        let mem = make_plain_table(2).to_memory().unwrap();
        assert_eq!(mem.root_row_numbers().unwrap(), vec![0, 1]);
        assert_eq!(mem.physical_row_path(1).unwrap(), None);
    }

    #[test]
    fn physical_row_path_refuses_cyclic_reference_immediately() {
        let scratch = tempfile::tempdir().unwrap();
        let parent = scratch.path().join("parent.table");
        let view = scratch.path().join("view.table");
        make_plain_table(3)
            .save(TableOptions::new(&parent))
            .unwrap();
        let opened_parent = Table::open(TableOptions::new(&parent)).unwrap();
        opened_parent
            .select_rows(&[2])
            .unwrap()
            .save(TableOptions::new(&view))
            .unwrap();
        let opened_view = Table::open(TableOptions::new(&view)).unwrap();
        let control = view.join(TABLE_CONTROL_FILE);
        let TableDatResult::Ref(mut reference) = read_table_dat_dispatch(&control).unwrap() else {
            panic!("expected reference table");
        };
        reference.parent_relative_path = "./view.table".into();
        crate::storage::table_control::write_ref_table_dat(&control, &reference).unwrap();

        let err = opened_view.physical_row_path(0).unwrap_err();
        assert!(err.to_string().contains("cycle"), "unexpected error: {err}");
    }

    #[test]
    fn traversed_reference_checks_leaf_plain_row_bounds_while_buffered_plain_succeeds() {
        let scratch = tempfile::tempdir().unwrap();
        let parent = scratch.path().join("parent.table");
        let view = scratch.path().join("view.table");
        make_plain_table(3)
            .save(TableOptions::new(&parent))
            .unwrap();
        let mut opened_parent = Table::open(TableOptions::new(&parent)).unwrap();
        opened_parent
            .select_rows(&[2])
            .unwrap()
            .save(TableOptions::new(&view))
            .unwrap();
        let opened_view = Table::open(TableOptions::new(&view)).unwrap();

        // Buffered in-memory append on a plain table still resolves its own rows.
        opened_parent
            .add_row(RecordValue::new(vec![RecordField::new(
                "id",
                Value::Scalar(ScalarValue::Int32(99)),
            )]))
            .unwrap();
        assert_eq!(opened_parent.root_row_numbers().unwrap(), vec![0, 1, 2, 3]);
        assert_eq!(
            opened_parent.physical_row_path(3).unwrap(),
            Some(parent.clone())
        );

        // Truncate the parent on disk below the reference's mapped row (2).
        make_plain_table(1)
            .save(TableOptions::new(&parent))
            .unwrap();
        assert!(opened_view.physical_row_path(0).is_err());
        assert!(opened_view.root_row_numbers().is_err());
    }

    #[test]
    fn resolve_linked_table_rejects_empty_and_curdir_links() {
        let owner = std::path::Path::new("/tmp/view.table");
        assert!(resolve_linked_table("", owner).is_err());
        assert!(resolve_linked_table(".", owner).is_err());
        assert!(resolve_linked_table("./", owner).is_err());
    }
}
