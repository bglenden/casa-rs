// SPDX-License-Identifier: LGPL-3.0-or-later
//! Concatenated table — a virtual union of tables with the same schema.
//!
//! A [`ConcatTable`] owns two or more tables and presents them as a single
//! logical table. Row reads dispatch to the correct underlying table via
//! binary search on cumulative row offsets. No data is copied.
//!
//! # C++ reference
//!
//! `ConcatTable`, `ConcatColumn`, `ConcatRows`.

use std::collections::HashMap;

use casa_core::{RecordValue, Value};

use crate::schema::TableSchema;
use crate::storage::{CompositeStorage, StorageSnapshot, table_control::ConcatTableDatContents};
use crate::table::{Table, TableError, TableOptions};
use crate::table_path::strip_directory;

/// Row mapping for concatenated tables.
///
/// Stores cumulative row counts as a prefix-sum array. Given N tables with
/// row counts \[r₀, r₁, …, rₙ₋₁\], the offsets array holds
/// \[0, r₀, r₀+r₁, …\]. A global row number is mapped to
/// `(table_index, local_row)` via binary search on the prefix sums.
///
/// # C++ equivalent
///
/// `casacore::ConcatRows`.
struct ConcatRows {
    /// Prefix sums: `offsets[0] = 0`, `offsets[i+1] = offsets[i] + tables[i].row_count()`.
    offsets: Vec<usize>,
}

impl ConcatRows {
    /// Creates a new `ConcatRows` from a slice of tables.
    fn new(tables: &[Table]) -> Result<Self, TableError> {
        let mut offsets = Vec::with_capacity(tables.len() + 1);
        offsets.push(0usize);
        for table in tables {
            let prev = *offsets.last().unwrap();
            let next = prev.checked_add(table.row_count()).ok_or_else(|| {
                TableError::Storage("concat table row count overflows usize".into())
            })?;
            offsets.push(next);
        }
        Ok(Self { offsets })
    }

    /// Returns the total number of rows across all tables.
    fn total_rows(&self) -> usize {
        *self.offsets.last().unwrap_or(&0)
    }

    /// Maps a global row index to `(table_index, local_row)`.
    ///
    /// Returns `None` if `global_row` is out of range.
    fn map_row(&self, global_row: usize) -> Option<(usize, usize)> {
        if global_row >= self.total_rows() {
            return None;
        }
        // Binary search: find the last offset ≤ global_row.
        let pos = self.offsets.partition_point(|&o| o <= global_row);
        // partition_point returns the first index where offset > global_row,
        // so the table index is pos - 1.
        let table_idx = pos - 1;
        let local_row = global_row - self.offsets[table_idx];
        Some((table_idx, local_row))
    }
}

/// A virtual table formed by concatenating two or more tables with the same
/// schema.
///
/// `ConcatTable` owns the constituent tables and presents them as a single
/// logical table whose row count is the sum of all parts. Cell reads dispatch
/// to the correct underlying table using binary search on cumulative row
/// counts.
///
/// # Construction
///
/// Use [`Table::concat`] to create a `ConcatTable`:
///
/// ```rust,no_run
/// # use casa_tables::{Table, TableSchema, ColumnSchema};
/// # use casa_core::PrimitiveType;
/// # let schema = TableSchema::new(vec![
/// #     ColumnSchema::scalar("id", PrimitiveType::Int32),
/// # ]).unwrap();
/// # let table_a = Table::with_schema(schema.clone());
/// # let table_b = Table::with_schema(schema);
/// let concat = Table::concat(vec![table_a, table_b]).unwrap();
/// ```
///
/// # Persistence
///
/// [`ConcatTable::save`] writes a `table.dat` with a `"ConcatTable"` type
/// marker that is binary-compatible with C++ casacore. The file stores
/// relative paths to each constituent table (which must themselves have been
/// saved to disk).
///
/// When reopened via [`Table::open`], the concatenation is materialized: all
/// constituent tables are loaded and their rows collected into a single table.
///
/// # C++ equivalent
///
/// `casacore::ConcatTable`.
pub struct ConcatTable {
    tables: Vec<Table>,
    rows: ConcatRows,
    schema: TableSchema,
    keywords: RecordValue,
    column_keywords: HashMap<String, RecordValue>,
}

impl ConcatTable {
    /// Creates a new `ConcatTable` from a vector of tables.
    ///
    /// Members must have the same column names and types. Fixed array shapes
    /// that differ are exposed as variable. Returns [`TableError::SchemaMismatch`]
    /// for incompatible columns, or [`TableError::ConcatEmpty`] for no tables.
    pub(crate) fn new(tables: Vec<Table>) -> Result<Self, TableError> {
        if tables.is_empty() {
            return Err(TableError::ConcatEmpty);
        }

        let mut schema = tables[0]
            .schema()
            .cloned()
            .ok_or_else(|| TableError::SchemaMismatch {
                message: "first table has no schema".to_string(),
            })?;

        for (i, table) in tables.iter().enumerate().skip(1) {
            let other = table.schema().ok_or_else(|| TableError::SchemaMismatch {
                message: format!("table {i} has no schema"),
            })?;
            if !schema.merge_concatenation(other) {
                let detail = if other.columns().len() != schema.columns().len() {
                    format!(
                        "{} columns vs {}",
                        other.columns().len(),
                        schema.columns().len()
                    )
                } else {
                    "incompatible column names or types".to_string()
                };
                return Err(TableError::SchemaMismatch {
                    message: format!("table {i} schema differs from table 0 ({detail})"),
                });
            }
        }

        let keywords = tables[0].keywords().clone();
        let column_keywords: HashMap<String, RecordValue> = schema
            .columns()
            .iter()
            .filter_map(|col| {
                tables[0]
                    .column_keywords(col.name())
                    .cloned()
                    .map(|kw| (col.name().to_string(), kw))
            })
            .collect();

        let rows = ConcatRows::new(&tables)?;

        Ok(Self {
            tables,
            rows,
            schema,
            keywords,
            column_keywords,
        })
    }

    /// Returns the total number of rows across all constituent tables.
    pub fn row_count(&self) -> usize {
        self.rows.total_rows()
    }

    /// Returns the number of constituent tables.
    pub fn table_count(&self) -> usize {
        self.tables.len()
    }

    /// Returns the shared schema.
    pub fn schema(&self) -> &TableSchema {
        &self.schema
    }

    /// Returns a reference to the constituent tables.
    pub fn tables(&self) -> &[Table] {
        &self.tables
    }

    /// Returns table-level keywords (from the first constituent table).
    pub fn keywords(&self) -> &RecordValue {
        &self.keywords
    }

    /// Returns column keywords for the named column (from the first
    /// constituent table).
    pub fn column_keywords(&self, column: &str) -> Option<&RecordValue> {
        self.column_keywords.get(column)
    }

    /// Returns a reference to the row at the given global index.
    ///
    /// The global index spans all constituent tables: rows `0..n₀` come from
    /// the first table, `n₀..n₀+n₁` from the second, and so on.
    pub fn row(&self, index: usize) -> Result<&RecordValue, TableError> {
        let (table_idx, local_row) =
            self.rows.map_row(index).ok_or(TableError::RowOutOfBounds {
                row_index: index,
                row_count: self.row_count(),
            })?;
        self.tables[table_idx].row(local_row)
    }

    /// Returns a reference to the cell value at `(row, column)`.
    ///
    /// Returns an error if the column name does not exist in the schema or
    /// if the row index is out of range.
    pub fn cell(&self, row: usize, column: &str) -> Result<Option<&Value>, TableError> {
        let (table_idx, local_row) = self.rows.map_row(row).ok_or(TableError::RowOutOfBounds {
            row_index: row,
            row_count: self.row_count(),
        })?;
        self.tables[table_idx].cell(local_row, column)
    }

    /// Saves this concatenated table to disk in C++-compatible format.
    ///
    /// Each constituent table must have a disk path (i.e. must have been
    /// saved or opened from disk). The `table.dat` file stores relative
    /// paths to each constituent table, plus an empty list of subtable
    /// names to concatenate, inheriting the first constituent's [`TableInfo`](crate::TableInfo).
    ///
    /// # C++ equivalent
    ///
    /// `ConcatTable::writeConcatTable`.
    pub fn save(&self, opts: TableOptions) -> Result<(), TableError> {
        self.save_with_info(opts, self.tables[0].info())
    }

    /// Save the concatenation with caller-supplied table type and descriptive
    /// metadata. CASA Multi-MS containers use the `CONCATENATED` subtype.
    pub fn save_with_info(
        &self,
        opts: TableOptions,
        info: &crate::storage::TableInfo,
    ) -> Result<(), TableError> {
        self.save_with_subtables(opts, info, &[])
    }

    /// Save a casacore concatenation that also joins the named table
    /// keywords. Each name must identify a compatible subtable in every
    /// constituent. The descriptor stores the names, and casacore derives
    /// the subtable views when opening it.
    pub fn save_with_subtables(
        &self,
        opts: TableOptions,
        info: &crate::storage::TableInfo,
        subtable_names: &[String],
    ) -> Result<(), TableError> {
        let concat_path = opts.path();

        // Compute relative paths for each constituent table and reject self-overwrite.
        let mut table_paths = Vec::with_capacity(self.tables.len());
        for (i, table) in self.tables.iter().enumerate() {
            let src_path = table
                .path()
                .ok_or(TableError::ConstituentNotSaved { index: i })?;
            if same_table_path(src_path, concat_path) {
                return Err(TableError::Storage(format!(
                    "cannot save ConcatTable over constituent table {i} ({})",
                    src_path.display()
                )));
            }
            table_paths.push(strip_directory(src_path, concat_path));
        }

        // Validate that each named subtable exists as a table keyword in every constituent.
        let mut seen_subtables = std::collections::HashSet::with_capacity(subtable_names.len());
        for name in subtable_names {
            if name.is_empty() || !seen_subtables.insert(name.as_str()) {
                return Err(TableError::Storage(format!(
                    "invalid or duplicate concatenated subtable name '{name}'"
                )));
            }
            for (i, table) in self.tables.iter().enumerate() {
                if !matches!(table.keywords().get(name), Some(Value::TableRef(_))) {
                    return Err(TableError::Storage(format!(
                        "concatenated subtable keyword '{name}' is missing or not a table reference in constituent {i}"
                    )));
                }
            }
        }

        let contents = ConcatTableDatContents {
            nrrow: self.row_count() as u64,
            big_endian: opts.endian_format().is_big_endian(),
            table_paths,
            sub_table_names: subtable_names.to_vec(),
        };

        let storage = CompositeStorage;
        storage
            .save_concat_table(concat_path, &contents, info)
            .map_err(|e| TableError::Storage(e.to_string()))?;
        Ok(())
    }

    /// Creates a deep copy of this concatenated table as a standalone table.
    ///
    /// All rows from all constituent tables are collected and written to a
    /// new physical table at the specified path with the specified storage
    /// manager. This "materializes" the virtual concatenation.
    ///
    /// # C++ equivalent
    ///
    /// `TableCopy::makeEmptyTable` + `TableCopy::copyRows`.
    pub fn deep_copy(&self, opts: TableOptions) -> Result<(), TableError> {
        let mut all_rows = Vec::with_capacity(self.row_count());
        let mut all_undef = Vec::with_capacity(self.row_count());
        for table in &self.tables {
            all_rows.extend(table.rows()?.iter().cloned());
            all_undef.extend(table.undefined_cells()?.iter().cloned());
        }

        let mut keywords = self.keywords.clone();
        let mut column_keywords = self.column_keywords.clone();
        if let Some(src_path) = self.tables[0].path() {
            crate::table_path::rebase_table_keywords(&mut keywords, src_path, opts.path());
            for record in column_keywords.values_mut() {
                crate::table_path::rebase_table_keywords(record, src_path, opts.path());
            }
        }

        let snapshot = StorageSnapshot {
            row_count: all_rows.len(),
            rows: all_rows,
            undefined_cells: all_undef,
            keywords,
            private_keywords: self.tables[0].private_keywords().clone(),
            column_keywords,
            schema: Some(self.schema.clone()),
            table_info: self.tables[0].info().clone(),
            virtual_columns: std::collections::HashSet::new(),
            virtual_bindings: Vec::new(),
            dm_info: vec![],
            retained_read_metadata: None,
        };

        Table::save_materialized_snapshot(snapshot, opts)
    }
}

fn same_table_path(a: &std::path::Path, b: &std::path::Path) -> bool {
    crate::table_path::lexical_absolute(a) == crate::table_path::lexical_absolute(b)
        || matches!(
            (std::fs::canonicalize(a), std::fs::canonicalize(b)),
            (Ok(a), Ok(b)) if a == b
        )
}

#[cfg(test)]
mod tests {
    use casa_core::{PrimitiveType, RecordField, RecordValue, ScalarValue, Value};

    use crate::schema::{ColumnSchema, TableSchema};
    use crate::table::{DataManagerKind, Table, TableError, TableOptions};

    /// Build a table with the given id range: schema (id: Int32, name: String).
    fn build_table(ids: std::ops::Range<i32>) -> Table {
        let schema = TableSchema::new(vec![
            ColumnSchema::scalar("id", PrimitiveType::Int32),
            ColumnSchema::scalar("name", PrimitiveType::String),
        ])
        .unwrap();

        let mut table = Table::with_schema(schema);
        for i in ids {
            table
                .add_row(RecordValue::new(vec![
                    RecordField::new("id", Value::Scalar(ScalarValue::Int32(i))),
                    RecordField::new(
                        "name",
                        Value::Scalar(ScalarValue::String(format!("row_{i}"))),
                    ),
                ]))
                .unwrap();
        }
        table
    }

    #[test]
    fn concat_two_tables_basic() {
        let t0 = build_table(0..5);
        let t1 = build_table(5..10);
        let concat = Table::concat(vec![t0, t1]).unwrap();
        assert_eq!(concat.row_count(), 10);
        assert_eq!(concat.table_count(), 2);
    }

    #[test]
    fn concat_row_access_spans_boundary() {
        let t0 = build_table(0..5);
        let t1 = build_table(5..10);
        let concat = Table::concat(vec![t0, t1]).unwrap();

        // Last row of first table.
        let row4 = concat.row(4).expect("row 4 exists");
        assert_eq!(
            row4.get("id").unwrap(),
            &Value::Scalar(ScalarValue::Int32(4))
        );

        // First row of second table.
        let row5 = concat.row(5).expect("row 5 exists");
        assert_eq!(
            row5.get("id").unwrap(),
            &Value::Scalar(ScalarValue::Int32(5))
        );
    }

    #[test]
    fn concat_cell_access() {
        let t0 = build_table(0..3);
        let t1 = build_table(10..13);
        let concat = Table::concat(vec![t0, t1]).unwrap();

        assert_eq!(
            concat.cell(0, "id").unwrap(),
            Some(&Value::Scalar(ScalarValue::Int32(0)))
        );
        assert_eq!(
            concat.cell(3, "id").unwrap(),
            Some(&Value::Scalar(ScalarValue::Int32(10)))
        );
        assert_eq!(
            concat.cell(5, "name").unwrap(),
            Some(&Value::Scalar(ScalarValue::String("row_12".to_string())))
        );
    }

    #[test]
    fn concat_schema_mismatch_rejected() {
        let t0 = build_table(0..3);
        let schema2 =
            TableSchema::new(vec![ColumnSchema::scalar("x", PrimitiveType::Float64)]).unwrap();
        let t1 = Table::with_schema(schema2);

        let result = Table::concat(vec![t0, t1]);
        assert!(matches!(result, Err(TableError::SchemaMismatch { .. })));
    }

    #[test]
    fn concat_empty_vec_rejected() {
        let result = Table::concat(vec![]);
        assert!(matches!(result, Err(TableError::ConcatEmpty)));
    }

    #[test]
    fn concat_single_table() {
        let t = build_table(0..5);
        let concat = Table::concat(vec![t]).unwrap();
        assert_eq!(concat.row_count(), 5);
        assert_eq!(concat.table_count(), 1);

        for i in 0..5 {
            assert_eq!(
                concat.cell(i, "id").unwrap(),
                Some(&Value::Scalar(ScalarValue::Int32(i as i32)))
            );
        }
    }

    #[test]
    fn concat_three_tables() {
        let t0 = build_table(0..3);
        let t1 = build_table(10..12);
        let t2 = build_table(20..24);
        let concat = Table::concat(vec![t0, t1, t2]).unwrap();
        assert_eq!(concat.row_count(), 9);
        assert_eq!(concat.table_count(), 3);

        // Verify dispatch to each table.
        assert_eq!(
            concat.cell(2, "id").unwrap(),
            Some(&Value::Scalar(ScalarValue::Int32(2)))
        );
        assert_eq!(
            concat.cell(3, "id").unwrap(),
            Some(&Value::Scalar(ScalarValue::Int32(10)))
        );
        assert_eq!(
            concat.cell(5, "id").unwrap(),
            Some(&Value::Scalar(ScalarValue::Int32(20)))
        );
        assert_eq!(
            concat.cell(8, "id").unwrap(),
            Some(&Value::Scalar(ScalarValue::Int32(23)))
        );
    }

    #[test]
    fn concat_save_round_trip() {
        let dir = tempfile::tempdir().unwrap();
        let p0 = dir.path().join("part0.tbl");
        let p1 = dir.path().join("part1.tbl");
        let concat_path = dir.path().join("concat.tbl");

        let t0 = build_table(0..3);
        t0.save(TableOptions::new(&p0)).unwrap();
        let mut t0 = Table::open(TableOptions::new(&p0)).unwrap();
        t0.set_path(&p0);

        let t1 = build_table(10..13);
        t1.save(TableOptions::new(&p1)).unwrap();
        let mut t1 = Table::open(TableOptions::new(&p1)).unwrap();
        t1.set_path(&p1);

        let concat = Table::concat(vec![t0, t1]).unwrap();
        concat.save(TableOptions::new(&concat_path)).unwrap();

        // Reopen — materializes as plain Table.
        let reopened = Table::open(TableOptions::new(&concat_path)).unwrap();
        assert_eq!(reopened.row_count(), 6);

        let expected_ids = [0, 1, 2, 10, 11, 12];
        for (i, &expected) in expected_ids.iter().enumerate() {
            assert_eq!(
                reopened.cell(i, "id").unwrap(),
                Some(&Value::Scalar(ScalarValue::Int32(expected))),
                "row {i} id mismatch"
            );
        }
    }

    #[test]
    fn selected_concat_columns_preserve_row_order_duplicates_and_missing_arrays() {
        use casa_core::ArrayValue;
        use ndarray::Array1;

        let directory = tempfile::tempdir().unwrap();
        let schema = TableSchema::new(vec![
            ColumnSchema::scalar("id", PrimitiveType::Int32),
            ColumnSchema::array_variable("samples", PrimitiveType::Float32, Some(1)),
        ])
        .unwrap();
        let parts = [0, 2]
            .into_iter()
            .map(|start| {
                let path = directory.path().join(format!("part-{start}"));
                let mut part = Table::with_schema(schema.clone());
                for id in start..start + 2 {
                    let mut row = RecordValue::new(vec![RecordField::new(
                        "id",
                        Value::Scalar(ScalarValue::Int32(id)),
                    )]);
                    if id == start {
                        row.upsert(
                            "samples",
                            Value::Array(ArrayValue::Float32(
                                Array1::from_elem(id as usize + 1, id as f32).into_dyn(),
                            )),
                        );
                    }
                    part.add_row(row).unwrap();
                }
                part.save(
                    TableOptions::new(&path).with_data_manager(DataManagerKind::StandardStMan),
                )
                .unwrap();
                Table::open(TableOptions::new(path)).unwrap()
            })
            .collect::<Vec<_>>();
        let path = directory.path().join("output");
        Table::concat(parts)
            .unwrap()
            .save(TableOptions::new(&path))
            .unwrap();
        let result = Table::open(TableOptions::new(path)).unwrap();
        let rows = [2, 1, 2, 0];
        let ids = result
            .column_accessor("id")
            .unwrap()
            .scalar_cells_owned_for_rows(&rows)
            .unwrap();
        assert_eq!(ids, rows.map(|id| Some(ScalarValue::Int32(id as i32))));
        let samples = result.column_accessor("samples").unwrap();
        assert_eq!(
            samples.array_shapes_uncached(&rows).unwrap(),
            [Some(vec![3]), None, Some(vec![3]), Some(vec![1])]
        );
        let arrays = samples.array_cells_owned_uncached(&rows).unwrap();
        assert_eq!(arrays[0], arrays[2]);
        assert!(arrays[1].is_none());
        assert_eq!(
            arrays[3],
            Some(ArrayValue::Float32(Array1::from_vec(vec![0.0]).into_dyn()))
        );
        let reference_path = directory.path().join("reference");
        result
            .select_rows(&[2, 1, 0])
            .unwrap()
            .save(TableOptions::new(&reference_path))
            .unwrap();
        let reference = Table::open(TableOptions::new(reference_path)).unwrap();
        assert_eq!(
            reference
                .column_accessor("samples")
                .unwrap()
                .array_shapes_uncached(&[1, 0, 1, 2])
                .unwrap(),
            [None, Some(vec![3]), None, Some(vec![1])]
        );
    }

    #[test]
    fn concat_keywords_from_first() {
        let mut t0 = build_table(0..3);
        t0.keywords_mut().push(RecordField::new(
            "origin",
            Value::Scalar(ScalarValue::String("first_table".to_string())),
        ));

        let t1 = build_table(10..13);
        let concat = Table::concat(vec![t0, t1]).unwrap();

        assert_eq!(
            concat.keywords().get("origin").unwrap(),
            &Value::Scalar(ScalarValue::String("first_table".to_string()))
        );
    }

    #[test]
    fn deep_copy_with_dm_conversion() {
        let dir = tempfile::tempdir().unwrap();
        let original_path = dir.path().join("original.tbl");
        let copy_path = dir.path().join("copy.tbl");

        let table = build_table(0..5);
        table.save(TableOptions::new(&original_path)).unwrap();

        let table = Table::open(TableOptions::new(&original_path)).unwrap();
        table
            .deep_copy(
                TableOptions::new(&copy_path).with_data_manager(DataManagerKind::StandardStMan),
            )
            .unwrap();

        let reopened = Table::open(TableOptions::new(&copy_path)).unwrap();
        assert_eq!(reopened.row_count(), 5);
        for i in 0..5 {
            assert_eq!(
                reopened.cell(i, "id").unwrap(),
                Some(&Value::Scalar(ScalarValue::Int32(i as i32))),
                "row {i} id mismatch after deep copy"
            );
        }
    }

    #[test]
    fn deep_copy_preserves_keywords() {
        let dir = tempfile::tempdir().unwrap();
        let original_path = dir.path().join("original.tbl");
        let copy_path = dir.path().join("copy.tbl");

        let mut table = build_table(0..3);
        table.keywords_mut().push(RecordField::new(
            "author",
            Value::Scalar(ScalarValue::String("test".to_string())),
        ));
        table.set_column_keywords(
            "id",
            RecordValue::new(vec![RecordField::new(
                "unit",
                Value::Scalar(ScalarValue::String("count".to_string())),
            )]),
        );
        table.save(TableOptions::new(&original_path)).unwrap();

        let table = Table::open(TableOptions::new(&original_path)).unwrap();
        table.deep_copy(TableOptions::new(&copy_path)).unwrap();

        let reopened = Table::open(TableOptions::new(&copy_path)).unwrap();
        assert_eq!(
            reopened.keywords().get("author").unwrap(),
            &Value::Scalar(ScalarValue::String("test".to_string()))
        );
        let col_kw = reopened.column_keywords("id").unwrap();
        assert_eq!(
            col_kw.get("unit").unwrap(),
            &Value::Scalar(ScalarValue::String("count".to_string()))
        );
    }

    #[test]
    fn shallow_copy_zero_rows() {
        let dir = tempfile::tempdir().unwrap();
        let original_path = dir.path().join("original.tbl");
        let copy_path = dir.path().join("shallow.tbl");

        let mut table = build_table(0..10);
        table.keywords_mut().push(RecordField::new(
            "key",
            Value::Scalar(ScalarValue::Int32(42)),
        ));
        table.save(TableOptions::new(&original_path)).unwrap();

        let table = Table::open(TableOptions::new(&original_path)).unwrap();
        table.shallow_copy(TableOptions::new(&copy_path)).unwrap();

        let reopened = Table::open(TableOptions::new(&copy_path)).unwrap();
        assert_eq!(reopened.row_count(), 0);
        assert!(reopened.schema().is_some());
        assert_eq!(
            reopened.schema().unwrap().columns().len(),
            2,
            "schema preserved"
        );
        assert_eq!(
            reopened.keywords().get("key").unwrap(),
            &Value::Scalar(ScalarValue::Int32(42)),
            "keywords preserved"
        );
    }

    #[test]
    fn concat_rows_rejects_usize_overflow() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("template.tbl");
        build_table(0..1).save(TableOptions::new(&p)).unwrap();
        let t0 = Table::open_metadata_for_construction(TableOptions::new(&p), usize::MAX / 2 + 1)
            .unwrap();
        let t1 = Table::open_metadata_for_construction(TableOptions::new(&p), usize::MAX / 2 + 1)
            .unwrap();
        let err = Table::concat(vec![t0, t1]).err().expect("overflow error");
        assert!(err.to_string().contains("overflows usize"), "{err}");
    }

    #[test]
    fn concat_save_rejects_self_overwrite_plain_overwrite_invalid_subtables_and_cycles() {
        let dir = tempfile::tempdir().unwrap();
        let p0 = dir.path().join("p0.tbl");
        let p1 = dir.path().join("p1.tbl");
        let other = dir.path().join("other.tbl");
        let sub0 = p0.join("SUB");
        let sub1 = p1.join("SUB");
        build_table(0..2).save(TableOptions::new(&sub0)).unwrap();
        build_table(0..3).save(TableOptions::new(&sub1)).unwrap();

        let mut t0 = build_table(0..2);
        t0.set_info(crate::TableInfo {
            table_type: "Measurement Set".into(),
            sub_type: "VLA".into(),
            readme: vec![],
        });
        t0.keywords_mut()
            .upsert("SUB", Value::table_ref(sub0.to_string_lossy().into_owned()));
        t0.save(TableOptions::new(&p0)).unwrap();

        let mut t1 = build_table(2..4);
        t1.keywords_mut()
            .upsert("SUB", Value::table_ref(sub1.to_string_lossy().into_owned()));
        t1.save(TableOptions::new(&p1)).unwrap();
        build_table(0..1).save(TableOptions::new(&other)).unwrap();

        let o0 = Table::open(TableOptions::new(&p0)).unwrap();
        let o1 = Table::open(TableOptions::new(&p1)).unwrap();
        let concat = Table::concat(vec![o0, o1]).unwrap();

        // Self-overwrite and overwriting an existing PlainTable are refused.
        assert!(concat.save(TableOptions::new(&p0)).is_err());
        assert!(concat.save(TableOptions::new(&other)).is_err());

        // Missing or duplicate subtable names are refused.
        let bad_sub = dir.path().join("bad_sub.tbl");
        assert!(
            concat
                .save_with_subtables(
                    TableOptions::new(&bad_sub),
                    &crate::TableInfo::default(),
                    &["MISSING_SUB".to_string()],
                )
                .is_err()
        );
        assert!(
            concat
                .save_with_subtables(
                    TableOptions::new(&bad_sub),
                    &crate::TableInfo::default(),
                    &["SUB".to_string(), "SUB".to_string()],
                )
                .is_err()
        );

        // Default save inherits tables[0].info().
        let good = dir.path().join("good.tbl");
        concat.save(TableOptions::new(&good)).unwrap();
        let reopened = Table::open(TableOptions::new(&good)).unwrap();
        assert_eq!(reopened.info().table_type, "Measurement Set");
        assert_eq!(reopened.info().sub_type, "VLA");

        // Hand-crafted self-cyclic ConcatTable is rejected cleanly even by open_metadata_only.
        let cyclic = dir.path().join("cyclic.tbl");
        std::fs::create_dir_all(&cyclic).unwrap();
        crate::storage::table_control::write_concat_table_dat(
            &cyclic.join("table.dat"),
            &crate::storage::table_control::ConcatTableDatContents {
                nrrow: 2,
                big_endian: false,
                table_paths: vec!["./cyclic.tbl".into()],
                sub_table_names: vec![],
            },
        )
        .unwrap();
        let err = Table::open_metadata_only(TableOptions::new(&cyclic)).unwrap_err();
        assert!(err.to_string().contains("cyclic"), "{err}");
    }

    #[test]
    fn concat_deep_copy_widens_variable_ndim_preserves_info_and_rebases_subtables() {
        let dir = tempfile::tempdir().unwrap();
        let p0 = dir.path().join("p0.tbl");
        let p1 = dir.path().join("p1.tbl");
        let sub0 = p0.join("SUB");
        let dc = dir.path().join("deep.tbl");
        build_table(0..2).save(TableOptions::new(&sub0)).unwrap();

        let s2 = TableSchema::new(vec![
            ColumnSchema::scalar("id", PrimitiveType::Int32),
            ColumnSchema::array_variable("arr", PrimitiveType::Float32, Some(2)),
        ])
        .unwrap();
        let s3 = TableSchema::new(vec![
            ColumnSchema::scalar("id", PrimitiveType::Int32),
            ColumnSchema::array_variable("arr", PrimitiveType::Float32, Some(3)),
        ])
        .unwrap();
        let mut t0 = Table::with_schema(s2);
        t0.set_info(crate::TableInfo {
            table_type: "Measurement Set".into(),
            sub_type: "ALMA".into(),
            readme: vec![],
        });
        t0.keywords_mut()
            .upsert("SUB", Value::table_ref(sub0.to_string_lossy().into_owned()));
        t0.add_row(RecordValue::new(vec![
            RecordField::new("id", Value::Scalar(ScalarValue::Int32(0))),
            RecordField::new(
                "arr",
                Value::Array(casa_core::ArrayValue::Float32(
                    ndarray::Array2::<f32>::zeros((2, 2)).into_dyn(),
                )),
            ),
        ]))
        .unwrap();
        t0.save(TableOptions::new(&p0)).unwrap();

        let mut t1 = Table::with_schema(s3);
        t1.add_row(RecordValue::new(vec![
            RecordField::new("id", Value::Scalar(ScalarValue::Int32(1))),
            RecordField::new(
                "arr",
                Value::Array(casa_core::ArrayValue::Float32(
                    ndarray::Array3::<f32>::zeros((2, 2, 2)).into_dyn(),
                )),
            ),
        ]))
        .unwrap();
        t1.save(TableOptions::new(&p1)).unwrap();

        let o0 = Table::open(TableOptions::new(&p0)).unwrap();
        let o1 = Table::open(TableOptions::new(&p1)).unwrap();
        let concat = Table::concat(vec![o0, o1]).unwrap();
        concat.deep_copy(TableOptions::new(&dc)).unwrap();

        let reopened = Table::open(TableOptions::new(&dc)).unwrap();
        reopened.validate().unwrap();
        assert_eq!(reopened.info().table_type, "Measurement Set");
        assert_eq!(reopened.info().sub_type, "ALMA");
        let Some(Value::TableRef(rel)) = reopened.keywords().get("SUB") else {
            panic!("expected SUB TableRef");
        };
        let resolved = crate::add_directory(rel, &dc);
        assert!(resolved.exists(), "rebased SUB should exist: {resolved:?}");
    }

    #[test]
    fn concat_table_rejects_forged_ntable_without_oom() {
        let dir = tempfile::tempdir().unwrap();
        let p0 = dir.path().join("p0.tbl");
        let forged = dir.path().join("forged.tbl");
        build_table(0..1).save(TableOptions::new(&p0)).unwrap();
        let o0 = Table::open(TableOptions::new(&p0)).unwrap();
        Table::concat(vec![o0])
            .unwrap()
            .save(TableOptions::new(&forged))
            .unwrap();
        let dat_path = forged.join("table.dat");
        let mut bytes = std::fs::read(&dat_path).unwrap();
        let needle = b"ConcatTable";
        let first = bytes
            .windows(needle.len())
            .position(|w| w == needle)
            .unwrap();
        let second = first
            + 1
            + bytes[first + 1..]
                .windows(needle.len())
                .position(|w| w == needle)
                .unwrap();
        let ntable_pos = second + needle.len() + 4;
        assert_eq!(&bytes[ntable_pos..ntable_pos + 4], &1u32.to_be_bytes());
        bytes[ntable_pos..ntable_pos + 4].copy_from_slice(&0x1000_0000u32.to_be_bytes());
        std::fs::write(&dat_path, &bytes).unwrap();

        let err = Table::open(TableOptions::new(&forged)).unwrap_err();
        assert!(err.to_string().contains("exceeds remaining"), "{err}");
    }
}
