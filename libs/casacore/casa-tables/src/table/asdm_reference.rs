// SPDX-License-Identifier: LGPL-3.0-or-later
//! Resolve a column's lazy ASDM index through a saved table projection.

use std::collections::HashSet;

use super::{Table, TableError};
use crate::AsdmBdfIndex;
use crate::storage::TABLE_CONTROL_FILE;
use crate::storage::asdm_stman::TYPE;
use crate::storage::table_control::{TableDatResult, read_table_dat_dispatch};
use crate::table_path::add_directory_for_link;

impl Table {
    /// Find the index of observed visibility data backed by ASDM BDFs.
    ///
    /// A reference follows its visible column to the physical table. A
    /// concatenation uses its first member, as casacore's findDataManager
    /// does. DATA is preferred, followed by FLOAT_DATA when DATA is absent.
    ///
    /// # Errors
    /// The table has neither observed column, or its projection cannot be read.
    pub fn asdm_bdf_index(&self) -> Result<Option<AsdmBdfIndex>, TableError> {
        let column = if self.schema().is_some_and(|schema| {
            !schema.contains_column("DATA") && schema.contains_column("FLOAT_DATA")
        }) {
            "FLOAT_DATA"
        } else {
            "DATA"
        };
        self.require_column(column)?;
        if self.is_memory() {
            return Ok(None);
        }
        let Some(source) = self.path() else {
            return Ok(None);
        };
        if !self.data_manager_info().is_empty() && !self.is_reference_table()? {
            return self.asdm_index_for_column(column);
        }
        let mut path = source.to_owned();
        let mut column = column.to_owned();
        let mut seen = HashSet::new();
        for _ in 0..32 {
            let real = std::fs::canonicalize(&path)
                .map_err(|error| TableError::Storage(error.to_string()))?;
            if !seen.insert(real) {
                return Err(TableError::Storage(
                    "ASDM storage manager reference cycle".into(),
                ));
            }
            match read_table_dat_dispatch(&path.join(TABLE_CONTROL_FILE))? {
                TableDatResult::Plain(table_dat) => {
                    let seq_nr = table_dat
                        .column_set
                        .columns
                        .iter()
                        .find(|entry| entry.original_name == column)
                        .and_then(|entry| {
                            table_dat
                                .column_set
                                .data_managers
                                .iter()
                                .find(|dm| dm.seq_nr == entry.dm_seq_nr && dm.type_name == TYPE)
                                .map(|dm| dm.seq_nr)
                        });
                    return seq_nr
                        .map(|seq_nr| AsdmBdfIndex::new(path, seq_nr))
                        .transpose();
                }
                TableDatResult::Ref(reference) => {
                    column = reference.parent_column(&column).to_owned();
                    let next = add_directory_for_link(&reference.parent_relative_path, &path);
                    if next.as_os_str().is_empty() {
                        return Err(TableError::Storage(
                            "ASDM storage manager reference has an empty parent link".into(),
                        ));
                    }
                    path = next;
                }
                TableDatResult::Concat(concat) => {
                    let Some(first) = concat.table_paths.first() else {
                        return Ok(None);
                    };
                    let next = add_directory_for_link(first, &path);
                    if next.as_os_str().is_empty() {
                        return Err(TableError::Storage(
                            "ASDM storage manager concatenation has an empty member link".into(),
                        ));
                    }
                    path = next;
                }
            }
        }
        Err(TableError::Storage(
            "ASDM storage manager path is too deep".into(),
        ))
    }

    fn asdm_index_for_column(&self, column: &str) -> Result<Option<AsdmBdfIndex>, TableError> {
        let Some(path) = self.path() else {
            return Ok(None);
        };
        self.data_manager_info()
            .iter()
            .find(|manager| {
                // On reopen, casacore constructs this manager with the
                // persisted type as its name. The column's declared group
                // can still describe the materialized storage layout.
                manager.dm_type == TYPE && manager.columns.iter().any(|name| name == column)
            })
            .map(|manager| AsdmBdfIndex::new(path.to_owned(), manager.seq_nr))
            .transpose()
    }
}

#[cfg(test)]
mod tests {
    use casa_core::{PrimitiveType, RecordField, RecordValue, ScalarValue, Value};
    use tempfile::tempdir;

    use crate::storage::table_control::{RefTableDatContents, write_ref_table_dat};
    use crate::{ColumnSchema, Table, TableOptions, TableSchema};

    #[test]
    fn asdm_bdf_index_rejects_cycles_and_empty_links_and_skips_memory_tables() {
        let dir = tempdir().unwrap();
        let schema = TableSchema::new(vec![
            ColumnSchema::scalar("id", PrimitiveType::Int32),
            ColumnSchema::array_variable("DATA", PrimitiveType::Complex32, Some(2)),
        ])
        .unwrap();
        let mut plain = Table::with_schema(schema);
        plain
            .add_row(RecordValue::new(vec![RecordField::new(
                "id",
                Value::Scalar(ScalarValue::Int32(1)),
            )]))
            .unwrap();
        assert!(plain.asdm_bdf_index().unwrap().is_none());

        let base_path = dir.path().join("base");
        plain.save(TableOptions::new(&base_path)).unwrap();
        let opened = Table::open(TableOptions::new(&base_path)).unwrap();
        let view_path = dir.path().join("view");
        opened
            .select_rows(&[0])
            .unwrap()
            .save(TableOptions::new(&view_path))
            .unwrap();
        let view = Table::open(TableOptions::new(&view_path)).unwrap();
        assert!(view.asdm_bdf_index().unwrap().is_none());

        // Overwrite view's table.dat with a self-cycle.
        let cyclic = RefTableDatContents {
            nrrow: 1,
            big_endian: false,
            parent_relative_path: "./view".into(),
            column_name_map: Vec::new(),
            column_names: vec!["id".into(), "DATA".into()],
            parent_nrrow: 1,
            row_order: true,
            row_map: vec![0],
        };
        write_ref_table_dat(&view_path.join("table.dat"), &cyclic).unwrap();
        let err = view.asdm_bdf_index().unwrap_err();
        assert!(
            err.to_string().contains("cycle"),
            "expected cycle error, got: {err}"
        );

        // Overwrite view's table.dat with an empty parent link.
        let empty_link = RefTableDatContents {
            parent_relative_path: String::new(),
            ..cyclic
        };
        write_ref_table_dat(&view_path.join("table.dat"), &empty_link).unwrap();
        let err = view.asdm_bdf_index().unwrap_err();
        assert!(
            err.to_string().contains("empty parent link"),
            "expected empty link error, got: {err}"
        );
    }
}
