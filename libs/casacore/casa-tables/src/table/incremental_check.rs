// SPDX-License-Identifier: LGPL-3.0-or-later
//! Inspect an IncrementalStMan's stored row indexes.

use super::{Table, TableError};

pub use crate::storage::incremental_stman::IncrementalCorruption;

/// Result of examining the manager bound to a column.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IncrementalLayoutCheck {
    /// The column does not use IncrementalStMan.
    NotIncremental,
    /// No non-ascending row index was found in the manager's buckets.
    Valid,
    /// A bucket contains a non-ascending row index.
    Corrupt(IncrementalCorruption),
}

impl Table {
    /// Check all bucket row indexes in the IncrementalStMan bound to `column`.
    ///
    /// A non-incremental manager returns `NotIncremental`. A missing column,
    /// unreadable storage, or a table whose manager binding cannot be resolved
    /// returns an error rather than asserting that its layout is valid. This
    /// checks the same ascending-row property as casacore's
    /// `ROIncrementalStManAccessor::checkBucketLayout`, not cell contents.
    pub fn check_incremental_layout(
        &self,
        column: &str,
    ) -> Result<IncrementalLayoutCheck, TableError> {
        if !self
            .schema()
            .is_some_and(|schema| schema.contains_column(column))
        {
            return Err(TableError::SchemaColumnUnknown {
                column: column.into(),
            });
        }
        if self.is_memory() {
            return Ok(IncrementalLayoutCheck::NotIncremental);
        }
        let manager = self
            .data_manager_info()
            .iter()
            .find(|manager| manager.columns.iter().any(|name| name == column))
            .ok_or_else(|| {
                TableError::Storage(format!("cannot resolve data manager for column {column}"))
            })?;
        if manager.dm_type != "IncrementalStMan" {
            return Ok(IncrementalLayoutCheck::NotIncremental);
        }
        let path = self
            .source_path
            .as_ref()
            .ok_or_else(|| TableError::Storage("incremental manager has no storage path".into()))?
            .join(format!(
                "{}{}",
                crate::storage::TABLE_DATA_FILE_PREFIX,
                manager.seq_nr
            ));
        Ok(
            match crate::storage::incremental_stman::check_incremental_layout(
                &path,
                manager.columns.len(),
            )? {
                Some(corruption) => IncrementalLayoutCheck::Corrupt(corruption),
                None => IncrementalLayoutCheck::Valid,
            },
        )
    }
}

#[cfg(test)]
mod tests {
    use casa_core::{PrimitiveType, RecordField, RecordValue, ScalarValue, Value};
    use tempfile::tempdir;

    use crate::{ColumnSchema, DataManagerKind, Table, TableError, TableOptions, TableSchema};

    use super::IncrementalLayoutCheck;

    #[test]
    fn check_incremental_layout_covers_unknown_memory_ssm_ism_and_ref_tables() {
        let dir = tempdir().unwrap();
        let schema =
            TableSchema::new(vec![ColumnSchema::scalar("id", PrimitiveType::Int32)]).unwrap();
        let mut table = Table::with_schema(schema);
        table
            .add_row(RecordValue::new(vec![RecordField::new(
                "id",
                Value::Scalar(ScalarValue::Int32(1)),
            )]))
            .unwrap();
        assert!(matches!(
            table.check_incremental_layout("missing"),
            Err(TableError::SchemaColumnUnknown { .. })
        ));
        assert!(table.check_incremental_layout("id").is_err());
        assert_eq!(
            table
                .to_memory()
                .unwrap()
                .check_incremental_layout("id")
                .unwrap(),
            IncrementalLayoutCheck::NotIncremental
        );

        let ssm_path = dir.path().join("ssm");
        table
            .save(TableOptions::new(&ssm_path).with_data_manager(DataManagerKind::StandardStMan))
            .unwrap();
        let ssm = Table::open(TableOptions::new(&ssm_path)).unwrap();
        assert_eq!(
            ssm.check_incremental_layout("id").unwrap(),
            IncrementalLayoutCheck::NotIncremental
        );

        let ism_path = dir.path().join("ism");
        table
            .save(TableOptions::new(&ism_path).with_data_manager(DataManagerKind::IncrementalStMan))
            .unwrap();
        let ism = Table::open(TableOptions::new(&ism_path)).unwrap();
        assert_eq!(
            ism.check_incremental_layout("id").unwrap(),
            IncrementalLayoutCheck::Valid
        );

        let view_path = dir.path().join("view");
        ism.select_rows(&[0])
            .unwrap()
            .save(TableOptions::new(&view_path))
            .unwrap();
        let view = Table::open(TableOptions::new(&view_path)).unwrap();
        assert!(view.check_incremental_layout("id").is_err());
    }
}
