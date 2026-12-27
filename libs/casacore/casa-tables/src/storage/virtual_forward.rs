// SPDX-License-Identifier: LGPL-3.0-or-later
//! ForwardColumnEngine — virtual columns that delegate to another table.
//!
//! A forwarding column reads its values from a column with the same name in
//! a referenced table. This avoids data duplication when multiple tables
//! share reference data (e.g. antenna positions, spectral windows).
//!
//! # On-disk convention
//!
//! Each forwarding column stores a keyword `_ForwardColumn_TableName` whose
//! value is the relative path (using the C++ `Path::addDirectory` convention)
//! to the referenced table. The DM type string is `"ForwardColumnEngine"`.
//!
//! # C++ equivalent
//!
//! `ForwardColumnEngine` / `ForwardColumn` in
//! `casacore/tables/DataMan/ForwardCol.h`.

use casa_core::{RecordField, RecordValue, ScalarValue, Value};

use super::CompositeStorage;
use super::StorageError;
use super::table_control::{ColumnDescContents, PlainColumnEntry};
use super::virtual_engine::{VirtualColumnEngine, VirtualContext};
use crate::table_path::add_directory_for_link;

/// Keyword name storing the referenced table path on each forwarding column.
const FORWARD_TABLE_KEYWORD: &str = "_ForwardColumn_TableName";

/// Virtual column engine that reads values from a column in another table.
///
/// During materialization, for each bound column:
/// 1. Read the `_ForwardColumn_TableName` keyword to find the referenced table.
/// 2. Open the referenced table and load its rows.
/// 3. Copy the matching column values into this table's rows.
///
/// # C++ equivalent
///
/// `ForwardColumnEngine` in `casacore/tables/DataMan/ForwardCol.h`.
#[derive(Debug)]
pub(crate) struct ForwardColumnEngine;

impl VirtualColumnEngine for ForwardColumnEngine {
    fn type_name(&self) -> &str {
        "ForwardColumnEngine"
    }

    fn materialize(
        &self,
        ctx: &VirtualContext,
        bound_cols: &[(usize, &PlainColumnEntry)],
        rows: &mut [RecordValue],
    ) -> Result<(), StorageError> {
        for &(desc_idx, _pc) in bound_cols {
            let col_desc = &ctx.col_descs[desc_idx];
            let col_name = &col_desc.col_name;

            // Read the referenced table path from the column keyword.
            let ref_table_rel = get_forward_table_name(&col_desc.keywords, col_name)?;

            // Resolve relative path using C++ addDirectory convention.
            let ref_table_path = add_directory_for_link(&ref_table_rel, ctx.table_path);

            // Open the referenced table.
            let storage = CompositeStorage;
            let ref_snapshot = storage.load(&ref_table_path)?;

            // Copy matching column values from referenced table into our rows.
            for (row_idx, row) in rows.iter_mut().enumerate() {
                let value = if row_idx < ref_snapshot.rows.len() {
                    ref_snapshot.rows[row_idx]
                        .get(col_name)
                        .cloned()
                        .unwrap_or(Value::Scalar(casa_core::ScalarValue::Int32(0)))
                } else {
                    Value::Scalar(casa_core::ScalarValue::Int32(0))
                };
                row.push(RecordField::new(col_name.clone(), value));
            }
        }
        Ok(())
    }
}

/// Keyword name storing the referenced table path (with `_Row` suffix) for
/// ForwardColumnIndexedRowEngine.
const FORWARD_TABLE_ROW_KEYWORD: &str = "_ForwardColumn_TableName_Row";

/// Virtual column engine that reads values from another table with row remapping.
///
/// Like `ForwardColumnEngine`, but for each row `r` it reads an index column
/// to determine which row in the referenced table to read from. This is used
/// by MeasurementSet subtables.
///
/// # On-disk keywords
///
/// - `_ForwardColumn_TableName_Row` (String) — path to referenced table
/// - Table keyword `_ForwardColumn_RowName_<seqnr>` — name of the row-mapping column
///
/// # C++ equivalent
///
/// `ForwardColumnIndexedRowEngine` in `casacore/tables/DataMan/ForwardColRow.h`.
#[derive(Debug)]
pub(crate) struct ForwardColumnIndexedRowEngine;

impl VirtualColumnEngine for ForwardColumnIndexedRowEngine {
    fn type_name(&self) -> &str {
        "ForwardColumnIndexedRowEngine"
    }

    fn materialize(
        &self,
        ctx: &VirtualContext,
        bound_cols: &[(usize, &PlainColumnEntry)],
        rows: &mut [RecordValue],
    ) -> Result<(), StorageError> {
        if bound_cols.is_empty() {
            return Ok(());
        }

        // All columns bound to this engine share the same referenced table and
        // row mapping. Use the first bound column to find the table path.
        let (first_desc_idx, binding) = bound_cols[0];
        let first_col_desc = &ctx.col_descs[first_desc_idx];

        let ref_table_rel = indexed_forward_table_name(first_col_desc)?;
        let ref_table_path = add_directory_for_link(&ref_table_rel, ctx.table_path);
        let row_col_name = indexed_row_column_name(
            ctx.table_keywords,
            ctx.col_descs,
            first_col_desc,
            binding.dm_seq_nr,
        )?;

        // Open the referenced table.
        let storage = CompositeStorage;
        let ref_snapshot = storage.load(&ref_table_path)?;

        for &(desc_idx, _pc) in bound_cols {
            let column = &ctx.col_descs[desc_idx];
            for (row_idx, row) in rows.iter_mut().enumerate() {
                let mapped_row = get_row_index(&ctx.rows[row_idx], row_col_name).unwrap_or(row_idx);
                if let Some(value) = ref_snapshot
                    .rows
                    .get(mapped_row)
                    .and_then(|row| row.get(&column.col_name))
                {
                    row.push(RecordField::new(column.col_name.clone(), value.clone()));
                } else if !column.is_array {
                    row.push(RecordField::new(
                        column.col_name.clone(),
                        Value::Scalar(ScalarValue::Int32(0)),
                    ));
                }
            }
        }
        Ok(())
    }
}

/// Interpret a stored index as the value reader does. A missing value uses
/// the source row; an out-of-range signed index points outside the origin.
fn get_row_index(row: &RecordValue, col_name: &str) -> Option<usize> {
    match row.get(col_name)? {
        Value::Scalar(value) => indexed_row(value),
        _ => None,
    }
}

pub(super) fn indexed_row(value: &ScalarValue) -> Option<usize> {
    match value {
        ScalarValue::UInt32(value) => Some(*value as usize),
        ScalarValue::Int32(value) => Some(*value as usize),
        ScalarValue::Int64(value) => Some(*value as usize),
        ScalarValue::UInt16(value) => Some(*value as usize),
        _ => None,
    }
}

pub(super) fn indexed_forward_table_name(
    column: &ColumnDescContents,
) -> Result<String, StorageError> {
    get_string_keyword(
        &column.keywords,
        FORWARD_TABLE_ROW_KEYWORD,
        &column.col_name,
    )
    .or_else(|_| get_forward_table_name(&column.keywords, &column.col_name))
}

pub(super) fn indexed_row_column_name<'a>(
    table_keywords: Option<&'a RecordValue>,
    columns: &'a [ColumnDescContents],
    column: &'a ColumnDescContents,
    sequence: u32,
) -> Result<&'a str, StorageError> {
    let string_value = |value: &'a Value| match value {
        Value::Scalar(ScalarValue::String(name)) => Some(name.as_str()),
        _ => None,
    };
    let casacore_key = format!("_ForwardColumn_RowName_{sequence}");
    if let Some(name) = table_keywords
        .and_then(|keywords| keywords.get(&casacore_key))
        .and_then(string_value)
    {
        return Ok(name);
    }

    // Older Rust tables used column keywords for the row map.
    let legacy_key = format!("{}_ForwardColumn_RowName", column.data_manager_group);
    columns
        .iter()
        .find_map(|column| column.keywords.get(&legacy_key).and_then(string_value))
        .or_else(|| {
            column
                .keywords
                .get("ForwardColumnIndexedRowEngine_RowName")
                .and_then(string_value)
        })
        .ok_or_else(|| {
            StorageError::FormatMismatch(format!(
                "ForwardColumnIndexedRowEngine: cannot find row column name keyword '{casacore_key}'"
            ))
        })
}

/// Extract a string keyword value from a RecordValue.
fn get_string_keyword(kw: &RecordValue, key: &str, col_name: &str) -> Result<String, StorageError> {
    match kw.get(key) {
        Some(Value::Scalar(casa_core::ScalarValue::String(s))) => Ok(s.clone()),
        Some(_) => Err(StorageError::FormatMismatch(format!(
            "column '{col_name}': keyword '{key}' is not a string"
        ))),
        None => Err(StorageError::FormatMismatch(format!(
            "column '{col_name}': missing keyword '{key}'"
        ))),
    }
}

/// Extract the `_ForwardColumn_TableName` keyword value from a column's keywords.
pub(super) fn get_forward_table_name(
    keywords: &RecordValue,
    col_name: &str,
) -> Result<String, StorageError> {
    match keywords.get(FORWARD_TABLE_KEYWORD) {
        Some(Value::Scalar(casa_core::ScalarValue::String(s))) => Ok(s.clone()),
        Some(_) => Err(StorageError::FormatMismatch(format!(
            "column '{col_name}': keyword '{FORWARD_TABLE_KEYWORD}' is not a string"
        ))),
        None => Err(StorageError::FormatMismatch(format!(
            "column '{col_name}': missing keyword '{FORWARD_TABLE_KEYWORD}'"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::data_type::CasacoreDataType;
    use crate::storage::table_control::ColumnDescContents;
    use casa_core::{PrimitiveType, RecordField, RecordValue, ScalarValue, Value};
    use tempfile::tempdir;

    fn keyword_record(key: &str, value: Value) -> RecordValue {
        let mut record = RecordValue::default();
        record.upsert(key, value);
        record
    }

    fn column_desc(
        col_name: &str,
        data_manager_group: &str,
        keywords: RecordValue,
    ) -> ColumnDescContents {
        ColumnDescContents {
            class_name: String::new(),
            col_name: col_name.to_string(),
            comment: String::new(),
            data_manager_type: "ForwardColumnEngine".to_string(),
            data_manager_group: data_manager_group.to_string(),
            data_type: CasacoreDataType::TpInt,
            option: 0,
            nrdim: 0,
            shape: Vec::new(),
            max_length: 0,
            scalar_default: Default::default(),
            keywords,
            is_array: false,
            primitive_type: Some(PrimitiveType::Int32),
        }
    }

    #[test]
    fn helper_functions_cover_keyword_and_row_index_variants() {
        let string_kw = keyword_record(
            "name",
            Value::Scalar(ScalarValue::String("table".to_string())),
        );
        assert_eq!(
            get_string_keyword(&string_kw, "name", "col").unwrap(),
            "table".to_string()
        );
        assert!(matches!(
            get_string_keyword(
                &keyword_record("name", Value::Scalar(ScalarValue::Int32(1))),
                "name",
                "col"
            ),
            Err(StorageError::FormatMismatch(msg)) if msg.contains("not a string")
        ));
        assert!(matches!(
            get_string_keyword(&RecordValue::default(), "name", "col"),
            Err(StorageError::FormatMismatch(msg)) if msg.contains("missing keyword")
        ));

        let forward_kw = keyword_record(
            FORWARD_TABLE_KEYWORD,
            Value::Scalar(ScalarValue::String("ref".to_string())),
        );
        assert_eq!(
            get_forward_table_name(&forward_kw, "col").unwrap(),
            "ref".to_string()
        );
        assert!(matches!(
            get_forward_table_name(
                &keyword_record(FORWARD_TABLE_KEYWORD, Value::Scalar(ScalarValue::Int32(1))),
                "col"
            ),
            Err(StorageError::FormatMismatch(msg)) if msg.contains("is not a string")
        ));
        assert!(matches!(
            get_forward_table_name(&RecordValue::default(), "col"),
            Err(StorageError::FormatMismatch(msg)) if msg.contains("missing keyword")
        ));

        let row = RecordValue::new(vec![
            RecordField::new("u32", Value::Scalar(ScalarValue::UInt32(3))),
            RecordField::new("i32", Value::Scalar(ScalarValue::Int32(4))),
            RecordField::new("i64", Value::Scalar(ScalarValue::Int64(5))),
            RecordField::new("u16", Value::Scalar(ScalarValue::UInt16(6))),
            RecordField::new(
                "bad",
                Value::Scalar(ScalarValue::String("not-an-index".to_string())),
            ),
        ]);
        assert_eq!(get_row_index(&row, "u32"), Some(3));
        assert_eq!(get_row_index(&row, "i32"), Some(4));
        assert_eq!(get_row_index(&row, "i64"), Some(5));
        assert_eq!(get_row_index(&row, "u16"), Some(6));
        assert_eq!(get_row_index(&row, "bad"), None);
        assert_eq!(get_row_index(&row, "missing"), None);

        let ctx_descs = [column_desc(
            "value",
            "dm",
            keyword_record(
                "dm_ForwardColumn_RowName",
                Value::Scalar(ScalarValue::String("row_index".to_string())),
            ),
        )];
        assert_eq!(
            indexed_row_column_name(None, &ctx_descs, &ctx_descs[0], 2).unwrap(),
            "row_index"
        );
        let casacore = keyword_record(
            "_ForwardColumn_RowName_2",
            Value::Scalar(ScalarValue::String("casacore_index".to_string())),
        );
        assert_eq!(
            indexed_row_column_name(Some(&casacore), &ctx_descs, &ctx_descs[0], 2).unwrap(),
            "casacore_index"
        );

        let column = column_desc("value", "dm", RecordValue::default());
        assert!(matches!(
            indexed_row_column_name(None, &[], &column, 2),
            Err(StorageError::FormatMismatch(msg)) if msg.contains("cannot find row column name keyword")
        ));
    }

    #[test]
    fn forward_engine_reports_missing_reference_table() {
        let dir = tempdir().unwrap();

        let col_descs = [column_desc(
            "value",
            "dm",
            keyword_record(
                FORWARD_TABLE_KEYWORD,
                Value::Scalar(ScalarValue::String("ref".to_string())),
            ),
        )];
        let ctx = VirtualContext {
            col_descs: &col_descs,
            table_keywords: None,
            rows: &[],
            table_path: dir.path(),
            nrrow: 2,
        };
        let entry = PlainColumnEntry {
            original_name: "value".to_string(),
            dm_seq_nr: 0,
            is_array: false,
        };
        let mut rows = vec![RecordValue::default(), RecordValue::default()];

        assert!(matches!(
            ForwardColumnEngine.materialize(&ctx, &[(0, &entry)], &mut rows),
            Err(StorageError::MissingPath(_))
        ));
    }

    #[test]
    fn indexed_forward_engine_reports_missing_reference_table() {
        let dir = tempdir().unwrap();

        let col_descs = [column_desc(
            "value",
            "dm",
            keyword_record(
                FORWARD_TABLE_KEYWORD,
                Value::Scalar(ScalarValue::String("ref".to_string())),
            ),
        )];
        let mut first_keywords = col_descs[0].keywords.clone();
        first_keywords.upsert(
            "dm_ForwardColumn_RowName",
            Value::Scalar(ScalarValue::String("row_index".to_string())),
        );
        let col_descs = [ColumnDescContents {
            keywords: first_keywords,
            ..col_descs[0].clone()
        }];
        let ctx = VirtualContext {
            col_descs: &col_descs,
            table_keywords: None,
            rows: &[
                RecordValue::new(vec![RecordField::new(
                    "row_index",
                    Value::Scalar(ScalarValue::UInt32(0)),
                )]),
                RecordValue::default(),
            ],
            table_path: dir.path(),
            nrrow: 2,
        };
        let entry = PlainColumnEntry {
            original_name: "value".to_string(),
            dm_seq_nr: 0,
            is_array: false,
        };
        let mut rows = vec![RecordValue::default(), RecordValue::default()];

        assert!(matches!(
            ForwardColumnIndexedRowEngine.materialize(&ctx, &[(0, &entry)], &mut rows),
            Err(StorageError::MissingPath(_))
        ));
    }

    #[test]
    fn indexed_forward_engine_requires_row_column_name_keyword() {
        let dir = tempdir().unwrap();
        let col_descs = [column_desc(
            "value",
            "dm",
            keyword_record(
                FORWARD_TABLE_KEYWORD,
                Value::Scalar(ScalarValue::String("ref".to_string())),
            ),
        )];
        let ctx = VirtualContext {
            col_descs: &col_descs,
            table_keywords: None,
            rows: &[],
            table_path: dir.path(),
            nrrow: 0,
        };
        let entry = PlainColumnEntry {
            original_name: "value".to_string(),
            dm_seq_nr: 0,
            is_array: false,
        };
        let mut rows = Vec::new();

        let error = ForwardColumnIndexedRowEngine
            .materialize(&ctx, &[(0, &entry)], &mut rows)
            .unwrap_err();
        assert!(matches!(
            error,
            StorageError::FormatMismatch(msg) if msg.contains("cannot find row column name keyword")
        ));
    }
}
