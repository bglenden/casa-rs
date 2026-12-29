// SPDX-License-Identifier: LGPL-3.0-or-later
//! Sorting and grouped iteration over tables.
//!
//! This module provides [`TableIterator`] for grouping table rows by equal
//! values in one or more key columns, and [`TableGroup`] for representing
//! each group. Sorting itself is exposed through [`Table::sort`] and
//! [`Table::sort_by`].
//!
//! # C++ reference
//!
//! `Sort`, `TableIterator`, `BaseTableIterator`.

use std::cmp::Ordering;

use casa_core::{PrimitiveType, RecordField, RecordValue, ScalarValue, Value};

use crate::schema::ColumnType;
use crate::table::{SortOrder, Table, TableError};

/// A group of rows sharing equal key values, produced by [`TableIterator`].
///
/// Each group contains the key values that define the group and the indices
/// of all matching rows in the parent table.
///
/// # C++ equivalent
///
/// The `Table` returned by `TableIterator::table()`. The Rust version yields
/// owned data instead of a sub-`RefTable` to avoid mutable-borrow conflicts.
#[derive(Debug, Clone, PartialEq)]
pub struct TableGroup {
    /// The first row's original key values. Custom comparisons can group
    /// distinct values and omit a missing key from the record.
    ///
    /// Contains one field per key column, in the same order as the key columns
    /// were specified when creating the iterator.
    pub keys: RecordValue,
    /// Parent-table row indices for the rows in this group.
    pub row_indices: Vec<usize>,
}

/// An iterator that groups table rows by equal values in key columns.
///
/// Created via [`Table::iter_groups`]. The table is first sorted internally
/// by the key columns, then consecutive rows with equal key values are
/// collected into [`TableGroup`] values.
///
/// Implements the standard [`Iterator`] trait, yielding one [`TableGroup`]
/// per group.
///
/// # C++ equivalent
///
/// `casacore::TableIterator`. The C++ version yields sub-`Table` (RefTable)
/// objects per group; the Rust version yields owned [`TableGroup`] values to
/// avoid borrow conflicts.
pub struct TableIterator<'a> {
    values: KeyValues<'a>,
    sorted_indices: Vec<usize>,
    key_columns: Vec<String>,
    cursor: usize,
}

enum KeyValues<'a> {
    Rows(&'a [RecordValue]),
    Columns(Vec<crate::table_impl::ScalarColumnView<'a>>),
}

impl KeyValues<'_> {
    fn scalar(&self, row: usize, column: usize, name: &str) -> Option<&ScalarValue> {
        match self {
            Self::Columns(values) => values[column].get(row)?.as_ref(),
            Self::Rows(rows) => match rows[row].get(name)? {
                Value::Scalar(scalar) => Some(scalar),
                _ => None,
            },
        }
    }

    fn sort(&self, indices: &mut [usize], keys: &[(&str, SortOrder)]) {
        indices.sort_by(|&a, &b| {
            for (column, &(name, order)) in keys.iter().enumerate() {
                let left = self.scalar(a, column, name);
                let right = self.scalar(b, column, name);
                let cmp = match (left, right) {
                    (Some(a), Some(b)) => a.sort_cmp(b).unwrap_or(Ordering::Equal),
                    (Some(_), None) => Ordering::Less,
                    (None, Some(_)) => Ordering::Greater,
                    (None, None) => Ordering::Equal,
                };
                if !cmp.is_eq() {
                    return match order {
                        SortOrder::Ascending => cmp,
                        SortOrder::Descending => cmp.reverse(),
                    };
                }
            }
            Ordering::Equal
        });
    }

    // Preserve the original value even in schemaless rows. Group equality
    // differs from sort order for missing keys, signed zero and NaNs.
    fn group_value(&self, row: usize, column: usize, name: &str) -> Value {
        match self {
            Self::Rows(rows) => rows[row].get(name).cloned(),
            Self::Columns(values) => values[column]
                .get(row)
                .and_then(Option::as_ref)
                .cloned()
                .map(Value::Scalar),
        }
        .unwrap_or(Value::Scalar(ScalarValue::Bool(false)))
    }
}

impl<'a> TableIterator<'a> {
    pub(crate) fn new(table: &'a Table, keys: &[(&str, SortOrder)]) -> Result<Self, TableError> {
        if keys.is_empty() {
            return Err(TableError::SortNoKeys);
        }
        let mut iter = Self::prepare(table, keys.iter().map(|&(name, _)| name))?;
        iter.values.sort(&mut iter.sorted_indices, keys);
        Ok(iter)
    }

    pub(crate) fn new_nosort(table: &'a Table, key_columns: &[&str]) -> Result<Self, TableError> {
        Self::prepare(table, key_columns.iter().copied())
    }

    fn prepare<'b>(
        table: &'a Table,
        names: impl Iterator<Item = &'b str>,
    ) -> Result<Self, TableError> {
        let key_columns = names
            .map(|name| {
                validate_sort_column(table, name)?;
                Ok(name.to_owned())
            })
            .collect::<Result<Vec<_>, TableError>>()?;
        let values = match table.group_key_columns(&key_columns)? {
            Some(columns) => KeyValues::Columns(columns),
            None => KeyValues::Rows(table.rows()?),
        };
        Ok(Self {
            values,
            sorted_indices: (0..table.row_count()).collect(),
            key_columns,
            cursor: 0,
        })
    }
}

impl Iterator for TableIterator<'_> {
    type Item = TableGroup;

    fn next(&mut self) -> Option<Self::Item> {
        let start = self.cursor;
        let first = *self.sorted_indices.get(start)?;
        let keys = RecordValue::new(
            self.key_columns
                .iter()
                .enumerate()
                .map(|(i, name)| RecordField::new(name, self.values.group_value(first, i, name)))
                .collect(),
        );
        self.cursor += 1;
        while let Some(&row) = self.sorted_indices.get(self.cursor) {
            if keys
                .fields()
                .iter()
                .enumerate()
                .any(|(i, field)| self.values.group_value(row, i, &field.name) != field.value)
            {
                break;
            }
            self.cursor += 1;
        }
        Some(TableGroup {
            keys,
            row_indices: self.sorted_indices[start..self.cursor].to_vec(),
        })
    }
}

/// Compute the row permutation for sorted views and indexes.
pub(crate) fn argsort(table: &Table, keys: &[(&str, SortOrder)]) -> Result<Vec<usize>, TableError> {
    if keys.is_empty() {
        return Err(TableError::SortNoKeys);
    }
    for &(name, _) in keys {
        validate_sort_column(table, name)?;
    }
    let mut indices: Vec<_> = (0..table.row_count()).collect();
    if indices.len() > 1 {
        let rows = table.rows()?;
        if rows.len() < indices.len() {
            return Err(TableError::RowOutOfBounds {
                row_index: rows.len(),
                row_count: rows.len(),
            });
        }
        KeyValues::Rows(rows).sort(&mut indices, keys);
    }
    Ok(indices)
}

/// Validates that a column can be used as a sort key.
///
/// A sort key column must be scalar and must not be a Complex type.
pub(crate) fn validate_sort_column(table: &Table, col_name: &str) -> Result<(), TableError> {
    // Use schema if available for authoritative type info.
    if let Some(schema) = table.schema() {
        let col = schema
            .column(col_name)
            .ok_or_else(|| TableError::UnknownColumn {
                name: col_name.to_string(),
            })?;

        if !matches!(col.column_type(), ColumnType::Scalar) {
            return Err(TableError::SortKeyNotScalar {
                column: col_name.to_string(),
            });
        }

        if let Some(dt) = col.data_type()
            && matches!(dt, PrimitiveType::Complex32 | PrimitiveType::Complex64)
        {
            return Err(TableError::SortKeyUnsortable {
                column: col_name.to_string(),
            });
        }

        return Ok(());
    }

    // Without schema, check the first row dynamically.
    if table.row_count() > 0 {
        match table.cell_accessor(0, col_name)?.value()? {
            Some(Value::Scalar(sv)) if sv.sort_cmp(sv).is_none() => {
                return Err(TableError::SortKeyUnsortable {
                    column: col_name.to_string(),
                });
            }
            Some(Value::Scalar(_)) => {}
            Some(_) => {
                return Err(TableError::SortKeyNotScalar {
                    column: col_name.to_string(),
                });
            }
            None => {} // Column not in this row; allow (may exist in other rows).
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::{ColumnSchema, TableSchema};
    use casa_core::PrimitiveType;

    /// Build a 5-row test table with (id: Int32, name: String).
    fn test_table() -> Table {
        let schema = TableSchema::new(vec![
            ColumnSchema::scalar("id", PrimitiveType::Int32),
            ColumnSchema::scalar("name", PrimitiveType::String),
        ])
        .unwrap();

        let mut table = Table::with_schema(schema);
        let data = [
            (4, "delta"),
            (1, "alpha"),
            (3, "charlie"),
            (0, "zero"),
            (2, "bravo"),
        ];
        for (id, name) in data {
            table
                .add_row(RecordValue::new(vec![
                    RecordField::new("id", Value::Scalar(ScalarValue::Int32(id))),
                    RecordField::new("name", Value::Scalar(ScalarValue::String(name.into()))),
                ]))
                .unwrap();
        }
        table
    }

    #[test]
    fn sort_single_column_ascending() {
        let table = test_table();
        let view = table.sort(&[("id", SortOrder::Ascending)]).unwrap();
        assert_eq!(view.row_count(), 5);
        // Should be 0,1,2,3,4.
        for i in 0..5 {
            let val = view.cell(i, "id").unwrap();
            assert_eq!(val, Some(&Value::Scalar(ScalarValue::Int32(i as i32))));
        }
    }

    #[test]
    fn sort_single_column_descending() {
        let table = test_table();
        let view = table.sort(&[("id", SortOrder::Descending)]).unwrap();
        assert_eq!(view.row_count(), 5);
        // Should be 4,3,2,1,0.
        for i in 0..5 {
            let val = view.cell(i, "id").unwrap();
            assert_eq!(
                val,
                Some(&Value::Scalar(ScalarValue::Int32((4 - i) as i32)))
            );
        }
    }

    #[test]
    fn sort_multiple_columns_mixed_order() {
        let schema = TableSchema::new(vec![
            ColumnSchema::scalar("group", PrimitiveType::String),
            ColumnSchema::scalar("value", PrimitiveType::Int32),
        ])
        .unwrap();
        let mut table = Table::with_schema(schema);
        let data = [("b", 2), ("a", 3), ("b", 1), ("a", 1), ("a", 2)];
        for (g, v) in data {
            table
                .add_row(RecordValue::new(vec![
                    RecordField::new("group", Value::Scalar(ScalarValue::String(g.into()))),
                    RecordField::new("value", Value::Scalar(ScalarValue::Int32(v))),
                ]))
                .unwrap();
        }

        // Sort by group ascending, then value descending.
        let view = table
            .sort(&[
                ("group", SortOrder::Ascending),
                ("value", SortOrder::Descending),
            ])
            .unwrap();

        // Expected: a3, a2, a1, b2, b1
        let expected = [("a", 3), ("a", 2), ("a", 1), ("b", 2), ("b", 1)];
        for (i, (eg, ev)) in expected.iter().enumerate() {
            let g = view.cell(i, "group").unwrap();
            let v = view.cell(i, "value").unwrap();
            assert_eq!(g, Some(&Value::Scalar(ScalarValue::String(eg.to_string()))));
            assert_eq!(v, Some(&Value::Scalar(ScalarValue::Int32(*ev))));
        }
    }

    #[test]
    fn sort_floats_with_nan() {
        let schema =
            TableSchema::new(vec![ColumnSchema::scalar("x", PrimitiveType::Float64)]).unwrap();
        let mut table = Table::with_schema(schema);
        for v in [f64::NAN, 1.0, -0.0, f64::INFINITY, 0.0] {
            table
                .add_row(RecordValue::new(vec![RecordField::new(
                    "x",
                    Value::Scalar(ScalarValue::Float64(v)),
                )]))
                .unwrap();
        }

        let view = table.sort(&[("x", SortOrder::Ascending)]).unwrap();
        // total_cmp order: -0.0 < 0.0 < 1.0 < inf < NaN
        let vals: Vec<f64> = (0..5)
            .map(|i| match view.cell(i, "x").unwrap().unwrap() {
                Value::Scalar(ScalarValue::Float64(f)) => *f,
                _ => panic!("expected Float64"),
            })
            .collect();
        assert!(vals[0].is_sign_negative() && vals[0] == 0.0); // -0.0
        assert!(vals[1] == 0.0 && vals[1].is_sign_positive()); // +0.0
        assert_eq!(vals[2], 1.0);
        assert!(vals[3].is_infinite());
        assert!(vals[4].is_nan());
    }

    #[test]
    fn sort_complex_rejected() {
        let schema =
            TableSchema::new(vec![ColumnSchema::scalar("z", PrimitiveType::Complex64)]).unwrap();
        let table = Table::with_schema(schema);
        let result = table.sort(&[("z", SortOrder::Ascending)]);
        assert!(matches!(result, Err(TableError::SortKeyUnsortable { .. })));
    }

    #[test]
    fn sort_non_scalar_rejected() {
        let schema = TableSchema::new(vec![ColumnSchema::array_variable(
            "arr",
            PrimitiveType::Float64,
            Some(1),
        )])
        .unwrap();
        let table = Table::with_schema(schema);
        let result = table.sort(&[("arr", SortOrder::Ascending)]);
        assert!(matches!(result, Err(TableError::SortKeyNotScalar { .. })));
    }

    #[test]
    fn sort_no_keys() {
        let table = test_table();
        let result = table.sort(&[]);
        assert!(matches!(result, Err(TableError::SortNoKeys)));
    }

    #[test]
    fn sort_empty_table() {
        let schema =
            TableSchema::new(vec![ColumnSchema::scalar("id", PrimitiveType::Int32)]).unwrap();
        let table = Table::with_schema(schema);
        let view = table.sort(&[("id", SortOrder::Ascending)]).unwrap();
        assert_eq!(view.row_count(), 0);
    }

    #[test]
    fn sort_by_custom_comparator() {
        let schema =
            TableSchema::new(vec![ColumnSchema::scalar("name", PrimitiveType::String)]).unwrap();
        let mut table = Table::with_schema(schema);
        for s in ["Charlie", "alpha", "BRAVO"] {
            table
                .add_row(RecordValue::new(vec![RecordField::new(
                    "name",
                    Value::Scalar(ScalarValue::String(s.into())),
                )]))
                .unwrap();
        }

        // Case-insensitive sort.
        let view = table
            .sort_by("name", |a, b| {
                let a = match a {
                    Value::Scalar(ScalarValue::String(s)) => s.to_lowercase(),
                    _ => String::new(),
                };
                let b = match b {
                    Value::Scalar(ScalarValue::String(s)) => s.to_lowercase(),
                    _ => String::new(),
                };
                a.cmp(&b)
            })
            .unwrap();

        let names: Vec<&str> = (0..3)
            .map(|i| match view.cell(i, "name").unwrap().unwrap() {
                Value::Scalar(ScalarValue::String(s)) => s.as_str(),
                _ => panic!("expected String"),
            })
            .collect();
        assert_eq!(names, ["alpha", "BRAVO", "Charlie"]);
    }

    #[test]
    fn iter_groups_by_real_interval() {
        let mut table = Table::with_schema(
            TableSchema::new(vec![ColumnSchema::scalar("time", PrimitiveType::Float64)]).unwrap(),
        );
        let compare = |a: &Value, b: &Value| {
            let bin = |value: &Value| match value {
                Value::Scalar(ScalarValue::Float64(t)) => ((t - 1.) / 2.).floor(),
                _ => panic!("expected time"),
            };
            bin(a).partial_cmp(&bin(b)).unwrap()
        };
        assert!(
            table
                .iter_groups_by("time", compare)
                .unwrap()
                .next()
                .is_none()
        );
        assert!(table.iter_groups_by("unknown", compare).is_err());
        for t in [3., 0.99, 2., -1., 1., -1.01, 4.9] {
            table
                .add_row(RecordValue::new(vec![RecordField::new(
                    "time",
                    Value::Scalar(ScalarValue::Float64(t)),
                )]))
                .unwrap();
        }
        // casacore 3.7.1 CompareIntervalReal<double>(2, 1), stable sort.
        let groups: Vec<_> = table.iter_groups_by("time", compare).unwrap().collect();
        assert_eq!(
            groups[1].keys.get("time"),
            Some(&Value::Scalar(ScalarValue::Float64(0.99)))
        );
        assert_eq!(
            groups
                .into_iter()
                .map(|g| g.row_indices)
                .collect::<Vec<_>>(),
            [vec![5], vec![1, 3], vec![2, 4], vec![0, 6]]
        );
    }

    #[test]
    fn iter_groups_by_descending_with_missing_cells() {
        let mut table = Table::new();
        for value in [Some(2), None, Some(3), None, Some(2)] {
            let fields = value
                .into_iter()
                .map(|v| RecordField::new("id", Value::Scalar(ScalarValue::Int32(v))))
                .collect();
            table.add_row(RecordValue::new(fields)).unwrap();
        }
        let groups: Vec<_> = table
            .iter_groups_by("id", |a, b| match (a, b) {
                (Value::Scalar(a), Value::Scalar(b)) => b.sort_cmp(a).unwrap(),
                _ => panic!("expected scalars"),
            })
            .unwrap()
            .collect();
        assert_eq!(groups[2].keys, RecordValue::default());
        assert_eq!(
            groups
                .into_iter()
                .map(|g| g.row_indices)
                .collect::<Vec<_>>(),
            [vec![2], vec![0, 4], vec![1, 3]]
        );
    }

    #[test]
    fn iter_groups_single_key() {
        let schema = TableSchema::new(vec![
            ColumnSchema::scalar("group", PrimitiveType::String),
            ColumnSchema::scalar("value", PrimitiveType::Int32),
        ])
        .unwrap();
        let mut table = Table::with_schema(schema);
        let data = [("b", 1), ("a", 2), ("b", 3), ("a", 4), ("c", 5)];
        for (g, v) in data {
            table
                .add_row(RecordValue::new(vec![
                    RecordField::new("group", Value::Scalar(ScalarValue::String(g.into()))),
                    RecordField::new("value", Value::Scalar(ScalarValue::Int32(v))),
                ]))
                .unwrap();
        }

        let groups: Vec<TableGroup> = table
            .iter_groups(&[("group", SortOrder::Ascending)])
            .unwrap()
            .collect();

        assert_eq!(groups.len(), 3);
        // Group "a": rows 1,3
        assert_eq!(
            groups[0].keys.get("group").unwrap(),
            &Value::Scalar(ScalarValue::String("a".into()))
        );
        assert_eq!(groups[0].row_indices.len(), 2);
        // Group "b": rows 0,2
        assert_eq!(
            groups[1].keys.get("group").unwrap(),
            &Value::Scalar(ScalarValue::String("b".into()))
        );
        assert_eq!(groups[1].row_indices.len(), 2);
        // Group "c": row 4
        assert_eq!(
            groups[2].keys.get("group").unwrap(),
            &Value::Scalar(ScalarValue::String("c".into()))
        );
        assert_eq!(groups[2].row_indices.len(), 1);
    }

    #[test]
    fn iter_groups_composite_key() {
        let schema = TableSchema::new(vec![
            ColumnSchema::scalar("k1", PrimitiveType::Int32),
            ColumnSchema::scalar("k2", PrimitiveType::String),
        ])
        .unwrap();
        let mut table = Table::with_schema(schema);
        let data = [(1, "a"), (2, "a"), (1, "b"), (1, "a"), (2, "b")];
        for (k1, k2) in data {
            table
                .add_row(RecordValue::new(vec![
                    RecordField::new("k1", Value::Scalar(ScalarValue::Int32(k1))),
                    RecordField::new("k2", Value::Scalar(ScalarValue::String(k2.into()))),
                ]))
                .unwrap();
        }

        let groups: Vec<TableGroup> = table
            .iter_groups(&[("k1", SortOrder::Ascending), ("k2", SortOrder::Ascending)])
            .unwrap()
            .collect();

        // Groups: (1,"a"), (1,"b"), (2,"a"), (2,"b")
        assert_eq!(groups.len(), 4);
        assert_eq!(groups[0].row_indices.len(), 2); // rows 0,3
        assert_eq!(groups[1].row_indices.len(), 1); // row 2
        assert_eq!(groups[2].row_indices.len(), 1); // row 1
        assert_eq!(groups[3].row_indices.len(), 1); // row 4
    }

    #[test]
    fn iter_groups_all_equal() {
        let schema =
            TableSchema::new(vec![ColumnSchema::scalar("k", PrimitiveType::Int32)]).unwrap();
        let mut table = Table::with_schema(schema);
        for _ in 0..4 {
            table
                .add_row(RecordValue::new(vec![RecordField::new(
                    "k",
                    Value::Scalar(ScalarValue::Int32(42)),
                )]))
                .unwrap();
        }

        let groups: Vec<TableGroup> = table
            .iter_groups(&[("k", SortOrder::Ascending)])
            .unwrap()
            .collect();
        assert_eq!(groups.len(), 1);
        assert_eq!(groups[0].row_indices.len(), 4);
    }

    #[test]
    fn iter_groups_all_distinct() {
        let schema =
            TableSchema::new(vec![ColumnSchema::scalar("k", PrimitiveType::Int32)]).unwrap();
        let mut table = Table::with_schema(schema);
        for i in 0..5 {
            table
                .add_row(RecordValue::new(vec![RecordField::new(
                    "k",
                    Value::Scalar(ScalarValue::Int32(i)),
                )]))
                .unwrap();
        }

        let groups: Vec<TableGroup> = table
            .iter_groups(&[("k", SortOrder::Ascending)])
            .unwrap()
            .collect();
        assert_eq!(groups.len(), 5);
        for group in &groups {
            assert_eq!(group.row_indices.len(), 1);
        }
    }

    #[test]
    fn sorted_ref_table_save_and_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let parent_path = dir.path().join("parent.tbl");
        let sorted_path = dir.path().join("sorted.tbl");

        // Build and save parent.
        let mut table = test_table();
        table
            .save(crate::table::TableOptions::new(&parent_path))
            .unwrap();
        table.set_path(&parent_path);

        // Sort descending by id and save as RefTable.
        let sorted = table.sort(&[("id", SortOrder::Descending)]).unwrap();
        sorted
            .save(crate::table::TableOptions::new(&sorted_path))
            .unwrap();
        drop(sorted);

        // Reopen — materializes the sorted RefTable.
        let reopened = Table::open(crate::table::TableOptions::new(&sorted_path)).unwrap();
        assert_eq!(reopened.row_count(), 5);
        // Should be 4,3,2,1,0.
        let ids = reopened.column_accessor("id").unwrap();
        for i in 0..5 {
            let val = ids.scalar_cell(i).unwrap();
            assert_eq!(val, &ScalarValue::Int32((4 - i) as i32));
        }
    }
}
