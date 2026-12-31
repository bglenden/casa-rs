// SPDX-License-Identifier: LGPL-3.0-or-later
//! Reference table — a view over a parent table's rows and columns.
//!
//! [`RefTable`] is a read-only view over a parent [`Table`]. [`RefTableMut`]
//! adds write-through cell mutation while retaining the same row/column
//! mapping semantics.
//!
//! # C++ reference
//!
//! `RefTable`, `RefColumn`, `RefRows`.

use std::path::Path;

use casa_core::{RecordValue, Value};

use crate::schema::{ColumnSchema, TableSchema};
use crate::storage::{CompositeStorage, RefTableDatContents};
use crate::table::{Table, TableError};
use crate::table_path::strip_directory;

#[derive(Clone)]
struct RefLayout {
    row_map: Vec<usize>,
    column_names: Vec<String>,
    /// (view_name, parent_name) pairs for column name translation.
    column_name_map: Vec<(String, String)>,
    row_order: bool,
}

impl RefLayout {
    fn from_rows(parent: &Table, row_map: Vec<usize>) -> Result<Self, TableError> {
        validate_row_map(parent, &row_map)?;
        let column_names = default_column_names(parent);
        Ok(Self {
            row_order: row_map.windows(2).all(|w| w[0] < w[1]),
            row_map,
            column_name_map: identity_column_name_map(&column_names),
            column_names,
        })
    }

    fn from_columns(parent: &Table, columns: &[&str]) -> Result<Self, TableError> {
        validate_columns(parent, columns.iter().copied())?;
        let row_map: Vec<usize> = (0..parent.row_count()).collect();
        let column_names: Vec<String> = columns.iter().map(|&s| s.to_string()).collect();
        Ok(Self {
            row_map,
            row_order: true,
            column_name_map: identity_column_name_map(&column_names),
            column_names,
        })
    }

    fn from_rows_and_columns(
        parent: &Table,
        row_map: Vec<usize>,
        columns: &[String],
    ) -> Result<Self, TableError> {
        validate_row_map(parent, &row_map)?;
        validate_columns(parent, columns.iter().map(String::as_str))?;
        Ok(Self {
            row_order: row_map.windows(2).all(|w| w[0] < w[1]),
            row_map,
            column_name_map: identity_column_name_map(columns),
            column_names: columns.to_vec(),
        })
    }

    fn from_predicate<F>(parent: &Table, predicate: F) -> Result<Self, TableError>
    where
        F: Fn(&RecordValue) -> bool,
    {
        let mut row_map = Vec::new();
        for i in 0..parent.row_count() {
            if predicate(parent.row_accessor().row(i)?) {
                row_map.push(i);
            }
        }

        let column_names = default_column_names(parent);
        Ok(Self {
            row_map,
            row_order: true,
            column_name_map: identity_column_name_map(&column_names),
            column_names,
        })
    }

    fn row_count(&self) -> usize {
        self.row_map.len()
    }

    fn row_numbers(&self) -> &[usize] {
        &self.row_map
    }

    fn column_names(&self) -> &[String] {
        &self.column_names
    }

    fn translate_row(&self, index: usize) -> Result<usize, TableError> {
        self.row_map
            .get(index)
            .copied()
            .ok_or(TableError::RowIndexOutOfRange {
                index,
                count: self.row_map.len(),
            })
    }

    fn translate_column<'a>(&'a self, name: &str) -> Result<&'a str, TableError> {
        self.column_name_map
            .iter()
            .find(|(view_name, _)| view_name == name)
            .map(|(_, parent_name)| parent_name.as_str())
            .ok_or_else(|| TableError::UnknownColumn {
                name: name.to_string(),
            })
    }

    fn schema(&self, parent: &Table) -> Option<TableSchema> {
        let parent_schema = parent.schema()?;
        let cols: Vec<ColumnSchema> = self
            .column_names
            .iter()
            .filter_map(|name| {
                let parent_name = self
                    .column_name_map
                    .iter()
                    .find(|(view_name, _)| view_name == name)
                    .map(|(_, parent_name)| parent_name.as_str())
                    .unwrap_or(name.as_str());
                parent_schema
                    .columns()
                    .iter()
                    .find(|c| c.name() == parent_name)
                    .cloned()
            })
            .collect();
        TableSchema::new(cols).ok()
    }

    fn save(
        &self,
        parent: &Table,
        opts: &crate::table::TableOptions,
        link_owner: &Path,
    ) -> Result<(), TableError> {
        let parent_path = parent.path().ok_or(TableError::ParentNotSaved)?;
        let ref_dat = RefTableDatContents {
            nrrow: self.row_map.len() as u64,
            big_endian: opts.endian_format().is_big_endian(),
            parent_relative_path: String::new(),
            column_name_map: self.column_name_map.clone(),
            column_names: self.column_names.clone(),
            parent_nrrow: parent.row_count() as u64,
            row_order: self.row_order,
            row_map: self.row_map.iter().map(|&r| r as u64).collect(),
        };
        save_ref_dat(parent_path, parent.info(), ref_dat, opts, link_owner)
    }
}

fn save_ref_dat(
    parent_path: &Path,
    parent_info: &crate::TableInfo,
    mut ref_dat: RefTableDatContents,
    opts: &crate::table::TableOptions,
    link_owner: &Path,
) -> Result<(), TableError> {
    let ref_path = opts.path();
    if same_table_path(parent_path, ref_path) || same_table_path(parent_path, link_owner) {
        return Err(TableError::Storage(
            "cannot save RefTable over its own parent table".into(),
        ));
    }
    ref_dat.parent_relative_path = strip_directory(parent_path, link_owner);

    CompositeStorage
        .save_ref_table(ref_path, &ref_dat, parent_info)
        .map_err(|e| TableError::Storage(e.to_string()))?;
    Ok(())
}

fn same_table_path(a: &Path, b: &Path) -> bool {
    crate::table_path::lexical_absolute(a) == crate::table_path::lexical_absolute(b)
        || matches!(
            (std::fs::canonicalize(a), std::fs::canonicalize(b)),
            (Ok(a), Ok(b)) if a == b
        )
}

fn default_column_names(parent: &Table) -> Vec<String> {
    parent
        .schema()
        .map(|s| s.columns().iter().map(|c| c.name().to_string()).collect())
        .unwrap_or_default()
}

fn identity_column_name_map(column_names: &[String]) -> Vec<(String, String)> {
    column_names
        .iter()
        .map(|name| (name.clone(), name.clone()))
        .collect()
}

fn validate_row_map(parent: &Table, row_map: &[usize]) -> Result<(), TableError> {
    let count = parent.row_count();
    for &idx in row_map {
        if idx >= count {
            return Err(TableError::RowIndexOutOfRange { index: idx, count });
        }
    }
    Ok(())
}

fn validate_columns<'a>(
    parent: &Table,
    columns: impl IntoIterator<Item = &'a str>,
) -> Result<(), TableError> {
    let mut seen = std::collections::HashSet::new();
    let schema = parent.schema();
    for name in columns {
        if !seen.insert(name) {
            return Err(crate::SchemaError::DuplicateColumn(name.to_string()).into());
        }
        if let Some(schema) = schema
            && !schema.columns().iter().any(|c| c.name() == name)
        {
            return Err(TableError::UnknownColumn {
                name: name.to_string(),
            });
        }
    }
    Ok(())
}

/// A read-only view over a parent [`Table`]'s rows and/or columns.
pub struct RefTable<'a> {
    parent: &'a Table,
    layout: RefLayout,
}

impl<'a> RefTable<'a> {
    pub(crate) fn from_rows(parent: &'a Table, row_map: Vec<usize>) -> Result<Self, TableError> {
        Ok(Self {
            parent,
            layout: RefLayout::from_rows(parent, row_map)?,
        })
    }

    pub(crate) fn from_columns(parent: &'a Table, columns: &[&str]) -> Result<Self, TableError> {
        Ok(Self {
            parent,
            layout: RefLayout::from_columns(parent, columns)?,
        })
    }

    pub(crate) fn from_rows_and_columns(
        parent: &'a Table,
        row_map: Vec<usize>,
        columns: &[String],
    ) -> Result<Self, TableError> {
        Ok(Self {
            parent,
            layout: RefLayout::from_rows_and_columns(parent, row_map, columns)?,
        })
    }

    pub(crate) fn from_predicate<F>(parent: &'a Table, predicate: F) -> Result<Self, TableError>
    where
        F: Fn(&RecordValue) -> bool,
    {
        Ok(Self {
            parent,
            layout: RefLayout::from_predicate(parent, predicate)?,
        })
    }

    /// Returns the number of rows visible in this reference selection.
    pub fn row_count(&self) -> usize {
        self.layout.row_count()
    }

    /// Borrows a parent row by zero-based position within the selection. An invalid position
    /// returns a table error.
    pub fn row(&self, index: usize) -> Result<&RecordValue, TableError> {
        self.parent
            .row_accessor()
            .row(self.layout.translate_row(index)?)
    }

    /// Borrows a cell by selection row and visible column. An absent value is returned as None.
    pub fn cell(&self, row: usize, column: &str) -> Result<Option<&Value>, TableError> {
        let parent_idx = self.layout.translate_row(row)?;
        let parent_col = self.layout.translate_column(column)?;
        self.parent.cell_accessor(parent_idx, parent_col)?.value()
    }

    /// Borrows the zero-based parent row indices in view order.
    pub fn row_numbers(&self) -> &[usize] {
        self.layout.row_numbers()
    }

    /// Borrows the visible column names in selection order.
    pub fn column_names(&self) -> &[String] {
        self.layout.column_names()
    }

    /// Returns the parent schema projected to the selected columns, when the parent has a schema.
    pub fn schema(&self) -> Option<TableSchema> {
        self.layout.schema(self.parent)
    }

    /// Borrows the parent table's saved path, if available.
    pub fn parent_path(&self) -> Option<&Path> {
        self.parent.path()
    }

    /// Saves the selection as a casacore reference table, which requires a persisted parent.
    /// This keeps the immediate parent link. If the parent is itself a saved
    /// reference, C++ casacore can report row numbers in that parent even
    /// when the cells resolve to the physical root. Use [`Self::save_for_destination`]
    /// when C++ readers need physical root row numbers.
    ///
    /// # Errors
    /// The parent has no persisted path, or the descriptor cannot be written.
    pub fn save(&self, opts: crate::table::TableOptions) -> Result<(), TableError> {
        self.layout.save(self.parent, &opts, opts.path())
    }

    /// Save this view with its immediate parent link encoded relative to
    /// `destination`. Move the staged directory there before opening the view.
    /// Unlike [`Self::save_for_destination`], this retains any intermediate
    /// persisted views of the parent table. The same C++ row numbering
    /// caveat as [`Self::save`] applies.
    /// # Errors
    /// The parent has no persisted path, or the staged descriptor cannot be written.
    pub fn save_relative_to(
        &self,
        staging: crate::table::TableOptions,
        destination: &Path,
    ) -> Result<(), TableError> {
        self.layout.save(self.parent, &staging, destination)
    }

    /// Stage this reference table with its parent link relative to
    /// the intended publication path. The staged directory must be moved
    /// to that destination before opening it. A saved reference parent is
    /// flattened to its root (plain or concatenated), with its visible column names preserved.
    /// Hold the root's write lock and verify the source descriptors while staging.
    ///
    /// # Errors
    /// The parent has no persisted path, or the staged descriptor cannot be written.
    pub fn save_for_destination(
        &self,
        staging: crate::table::TableOptions,
        destination: &Path,
    ) -> Result<(), TableError> {
        if !self.parent.has_retained_plain_table_dat()
            && let Some(root) = self
                .parent
                .resolve_reference_root_for_save(&self.layout.row_map, &self.layout.column_names)?
        {
            let column_names = self.layout.column_names.clone();
            let column_name_map = column_names.iter().cloned().zip(root.columns).collect();
            let ref_dat = RefTableDatContents {
                nrrow: root.rows.len() as u64,
                big_endian: staging.endian_format().is_big_endian(),
                parent_relative_path: String::new(),
                column_name_map,
                column_names,
                parent_nrrow: root.root_nrrow,
                row_order: root.row_order,
                row_map: root.rows,
            };
            return save_ref_dat(&root.path, &root.info, ref_dat, &staging, destination);
        }
        self.save_relative_to(staging, destination)
    }
}

/// A mutable write-through view over a parent [`Table`]'s rows and/or columns.
pub struct RefTableMut<'a> {
    parent: &'a mut Table,
    layout: RefLayout,
}

impl<'a> RefTableMut<'a> {
    pub(crate) fn from_rows(
        parent: &'a mut Table,
        row_map: Vec<usize>,
    ) -> Result<Self, TableError> {
        let layout = RefLayout::from_rows(&*parent, row_map)?;
        Ok(Self { parent, layout })
    }

    pub(crate) fn from_columns(
        parent: &'a mut Table,
        columns: &[&str],
    ) -> Result<Self, TableError> {
        let layout = RefLayout::from_columns(&*parent, columns)?;
        Ok(Self { parent, layout })
    }

    pub(crate) fn from_rows_and_columns(
        parent: &'a mut Table,
        row_map: Vec<usize>,
        columns: &[String],
    ) -> Result<Self, TableError> {
        let layout = RefLayout::from_rows_and_columns(&*parent, row_map, columns)?;
        Ok(Self { parent, layout })
    }

    pub(crate) fn from_predicate<F>(parent: &'a mut Table, predicate: F) -> Result<Self, TableError>
    where
        F: Fn(&RecordValue) -> bool,
    {
        let layout = RefLayout::from_predicate(&*parent, predicate)?;
        Ok(Self { parent, layout })
    }

    /// Borrows a read-only reference selection over the same parent rows and columns.
    pub fn as_ref(&self) -> RefTable<'_> {
        RefTable {
            parent: &*self.parent,
            layout: self.layout.clone(),
        }
    }

    /// Returns the number of rows visible in this mutable selection.
    pub fn row_count(&self) -> usize {
        self.layout.row_count()
    }

    /// Borrows a parent row by zero-based position within the selection. An invalid position
    /// returns a table error.
    pub fn row(&self, index: usize) -> Result<&RecordValue, TableError> {
        self.parent
            .row_accessor()
            .row(self.layout.translate_row(index)?)
    }

    /// Borrows a cell by selection row and visible column. An absent value is returned as None.
    pub fn cell(&self, row: usize, column: &str) -> Result<Option<&Value>, TableError> {
        let parent_idx = self.layout.translate_row(row)?;
        let parent_col = self.layout.translate_column(column)?;
        self.parent.cell_accessor(parent_idx, parent_col)?.value()
    }

    /// Updates a selected cell in the parent table. Invalid rows, invisible columns, and
    /// incompatible values return a table error.
    pub fn set_cell(&mut self, row: usize, column: &str, value: Value) -> Result<(), TableError> {
        let parent_idx = self.layout.translate_row(row)?;
        let parent_col = self.layout.translate_column(column)?;
        self.parent
            .cell_accessor_mut(parent_idx, parent_col)?
            .set(value)
    }

    /// Borrows the zero-based parent row indices in view order.
    pub fn row_numbers(&self) -> &[usize] {
        self.layout.row_numbers()
    }

    /// Borrows the visible column names in selection order.
    pub fn column_names(&self) -> &[String] {
        self.layout.column_names()
    }

    /// Returns the parent schema projected to the selected columns, when the parent has a schema.
    pub fn schema(&self) -> Option<TableSchema> {
        self.layout.schema(&*self.parent)
    }

    /// Borrows the parent table's saved path, if available.
    pub fn parent_path(&self) -> Option<&Path> {
        self.parent.path()
    }

    /// Saves the current selection as a casacore reference table without copying parent cells. A
    /// persisted parent is required.
    pub fn save(&self, opts: crate::table::TableOptions) -> Result<(), TableError> {
        self.layout.save(&*self.parent, &opts, opts.path())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use casa_core::{PrimitiveType, RecordField, ScalarValue};

    fn test_table() -> Table {
        let schema = TableSchema::new(vec![
            ColumnSchema::scalar("id", PrimitiveType::Int32),
            ColumnSchema::scalar("name", PrimitiveType::String),
        ])
        .unwrap();

        let mut table = Table::with_schema(schema);
        for i in 0..5 {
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
    fn select_rows_basic() {
        let table = test_table();
        let view = table.select_rows(&[1, 3]).unwrap();
        assert_eq!(view.row_count(), 2);

        let id = view.cell(0, "id").unwrap().unwrap();
        assert_eq!(id, &Value::Scalar(ScalarValue::Int32(1)));

        let id = view.cell(1, "id").unwrap().unwrap();
        assert_eq!(id, &Value::Scalar(ScalarValue::Int32(3)));
    }

    #[test]
    fn select_rows_out_of_range() {
        let table = test_table();
        let result = table.select_rows(&[0, 99]);
        assert!(matches!(
            result,
            Err(TableError::RowIndexOutOfRange {
                index: 99,
                count: 5
            })
        ));
    }

    #[test]
    fn select_columns_basic() {
        let table = test_table();
        let view = table.select_columns(&["name"]).unwrap();
        assert_eq!(view.row_count(), 5);
        assert_eq!(view.column_names(), &["name"]);

        let name = view.cell(0, "name").unwrap().unwrap();
        assert_eq!(
            name,
            &Value::Scalar(ScalarValue::String("row_0".to_string()))
        );

        let result = view.cell(0, "id");
        assert!(matches!(result, Err(TableError::UnknownColumn { .. })));
    }

    #[test]
    fn select_columns_unknown() {
        let table = test_table();
        let result = table.select_columns(&["nonexistent"]);
        assert!(matches!(result, Err(TableError::UnknownColumn { .. })));
    }

    #[test]
    fn select_predicate() {
        let table = test_table();
        let view = table
            .select(|row| {
                row.get("id")
                    .map(|v| matches!(v, Value::Scalar(ScalarValue::Int32(i)) if *i >= 3))
                    .unwrap_or(false)
            })
            .unwrap();
        assert_eq!(view.row_count(), 2);
        assert_eq!(view.row_numbers(), &[3, 4]);
    }

    #[test]
    fn write_through_view() {
        let mut table = test_table();
        {
            let mut view = table.select_rows_mut(&[2]).unwrap();
            view.set_cell(
                0,
                "name",
                Value::Scalar(ScalarValue::String("modified".into())),
            )
            .unwrap();
        }
        let name = table.row_accessor().row(2).unwrap().get("name").unwrap();
        assert_eq!(
            name,
            &Value::Scalar(ScalarValue::String("modified".to_string()))
        );
    }

    #[test]
    fn ref_table_schema_projection() {
        let table = test_table();
        let view = table.select_columns(&["name"]).unwrap();
        let schema = view.schema().unwrap();
        assert_eq!(schema.columns().len(), 1);
        assert_eq!(schema.columns()[0].name(), "name");
    }

    #[test]
    fn save_and_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let parent_path = dir.path().join("parent.tbl");
        let ref_path = dir.path().join("ref.tbl");

        let table = test_table();
        table
            .save(crate::table::TableOptions::new(&parent_path))
            .unwrap();

        let table = Table::open(crate::table::TableOptions::new(&parent_path)).unwrap();
        let view = table.select_rows(&[0, 2, 4]).unwrap();
        view.save(crate::table::TableOptions::new(&ref_path))
            .unwrap();

        let reopened = Table::open(crate::table::TableOptions::new(&ref_path)).unwrap();
        assert_eq!(reopened.row_count(), 3);

        let id = reopened.row_accessor().row(0).unwrap().get("id").unwrap();
        assert_eq!(id, &Value::Scalar(ScalarValue::Int32(0)));
        let id = reopened.row_accessor().row(1).unwrap().get("id").unwrap();
        assert_eq!(id, &Value::Scalar(ScalarValue::Int32(2)));
        let id = reopened.row_accessor().row(2).unwrap().get("id").unwrap();
        assert_eq!(id, &Value::Scalar(ScalarValue::Int32(4)));
    }

    #[test]
    fn full_row_projection_preserves_schema_field_order() {
        use crate::table::{ColumnBinding, DataManagerKind, TableOptions};

        let dir = tempfile::tempdir().unwrap();
        let parent_path = dir.path().join("parent.tbl");
        let bindings = std::collections::HashMap::from([(
            "id".to_owned(),
            ColumnBinding {
                data_manager: DataManagerKind::IncrementalStMan,
                tile_shape: None,
            },
        )]);
        test_table()
            .save_with_bindings(
                TableOptions::new(&parent_path).with_data_manager(DataManagerKind::StandardStMan),
                &bindings,
            )
            .unwrap();
        let table = Table::open(TableOptions::new(&parent_path)).unwrap();
        for (filename, indices) in [("unique", &[4, 0, 2][..]), ("repeated", &[4, 1, 4][..])] {
            let path = dir.path().join(filename);
            table
                .select_rows(indices)
                .unwrap()
                .save(TableOptions::new(&path))
                .unwrap();
            let projected = Table::open(TableOptions::new(&path)).unwrap();
            for (row, &id) in projected.rows().unwrap().iter().zip(indices) {
                assert_eq!(
                    row.fields()
                        .iter()
                        .map(|field| field.name.as_str())
                        .collect::<Vec<_>>(),
                    ["id", "name"],
                );
                assert_eq!(
                    row.get("id"),
                    Some(&Value::Scalar(ScalarValue::Int32(id as i32)))
                );
            }
        }
    }

    #[test]
    fn selected_scalar_reads_follow_reference_column_and_row_maps() {
        use crate::storage::table_control::{
            TableDatResult, read_table_dat_dispatch, write_ref_table_dat,
        };
        use crate::table::TableOptions;

        let dir = tempfile::tempdir().unwrap();
        let parent = dir.path().join("parent.tbl");
        let view = dir.path().join("view.tbl");
        test_table().save(TableOptions::new(&parent)).unwrap();
        let base = Table::open(TableOptions::new(&parent)).unwrap();
        base.select_rows(&[4, 1, 3, 1])
            .unwrap()
            .save(TableOptions::new(&view))
            .unwrap();
        let control = view.join("table.dat");
        let TableDatResult::Ref(mut reference) = read_table_dat_dispatch(&control).unwrap() else {
            panic!("expected a reference descriptor");
        };
        reference.column_names[0] = "selected_id".to_owned();
        reference
            .column_name_map
            .retain(|(column, _)| column != "id");
        reference
            .column_name_map
            .push(("selected_id".into(), "id".into()));
        write_ref_table_dat(&control, &reference).unwrap();

        let table = Table::open(TableOptions::new(&view)).unwrap();
        let values = table
            .column_accessor("selected_id")
            .unwrap()
            .scalar_cells_owned_for_rows(&[3, 0, 1, 2])
            .unwrap();
        assert_eq!(values, [1, 4, 1, 3].map(|id| Some(ScalarValue::Int32(id))));
    }

    #[test]
    fn staged_selection_flattens_nested_row_maps() -> Result<(), Box<dyn std::error::Error>> {
        use crate::{TableOptions, TableWriteLock};

        let dir = tempfile::tempdir()?;
        let root = dir.path().join("root.tbl");
        let inputs = dir.path().join("inputs");
        let first = inputs.join("first.tbl");
        let second = inputs.join("second.tbl");
        let stage = dir.path().join("stage");
        let output = root.join("SORTED_TABLE");
        test_table().save(TableOptions::new(&root))?;
        let lock = TableWriteLock::acquire(&root, 1)?;
        Table::open(TableOptions::new(&root))?
            .select_rows(&[4, 1, 3, 1])?
            .save(TableOptions::new(&first))?;
        Table::open(TableOptions::new(&first))?
            .select_rows(&[2, 0, 3, 1, 0])?
            .save(TableOptions::new(&second))?;
        Table::open(TableOptions::new(&second))?
            .select_rows(&[0, 1, 3, 4])?
            .save_for_destination(TableOptions::new(&stage), &output)?;
        std::fs::rename(stage, &output)?;
        lock.release()?;
        std::fs::rename(inputs, dir.path().join("moved"))?;

        let saved = Table::open(TableOptions::new(&output))?;
        assert_eq!(saved.root_row_numbers()?, [3, 4, 1, 4]);
        let names = saved.column_accessor("name")?;
        for (row, name) in ["row_3", "row_4", "row_1", "row_4"].into_iter().enumerate() {
            assert_eq!(names.scalar_cell(row)?, &ScalarValue::String(name.into()));
        }
        Ok(())
    }

    #[test]
    fn staged_reference_keeps_renamed_columns_and_does_not_depend_on_the_input_view() {
        use crate::storage::table_control::{
            TableDatResult, read_table_dat_dispatch, write_ref_table_dat,
        };
        use crate::table::TableOptions;

        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("root.tbl");
        let input = dir.path().join("input.tbl");
        let stage = root.join("stage");
        let output = root.join("SORTED_TABLE");
        test_table().save(TableOptions::new(&root)).unwrap();
        let parent = Table::open(TableOptions::new(&root)).unwrap();
        parent
            .select_rows_and_columns(&[4, 1, 3], &["id".into()])
            .unwrap()
            .save(TableOptions::new(&input))
            .unwrap();
        let control = input.join("table.dat");
        let TableDatResult::Ref(mut reference) = read_table_dat_dispatch(&control).unwrap() else {
            panic!("expected a reference descriptor");
        };
        reference.column_names = vec!["row_id".into()];
        reference.column_name_map = vec![("row_id".into(), "id".into())];
        write_ref_table_dat(&control, &reference).unwrap();

        let view = Table::open(TableOptions::new(&input)).unwrap();
        let lock = crate::TableWriteLock::acquire(&root, 1).unwrap();
        view.select_rows(&[2, 0, 2])
            .unwrap()
            .save_for_destination(TableOptions::new(&stage), &output)
            .unwrap();
        std::fs::rename(stage, &output).unwrap();
        lock.release().unwrap();
        std::fs::rename(&input, dir.path().join("moved.tbl")).unwrap();
        let saved = Table::open(TableOptions::new(&output)).unwrap();
        assert_eq!(saved.root_row_numbers().unwrap(), [3, 4, 3]);
        assert!(saved.column_accessor("id").is_err());
        let values = saved
            .column_accessor("row_id")
            .unwrap()
            .scalar_cells_owned_for_rows(&[0, 1, 2])
            .unwrap();
        assert_eq!(values, [3, 4, 3].map(|id| Some(ScalarValue::Int32(id))));
    }

    #[test]
    fn projected_reference_reads_keep_physical_incremental_scalar_values() {
        use crate::schema::ColumnOptions;
        use crate::table::{DataManagerKind, TableOptions};

        let dir = tempfile::tempdir().unwrap();
        let parent = dir.path().join("parent.tbl");
        let view = dir.path().join("view.tbl");
        let column = ColumnSchema::scalar("probe", PrimitiveType::Int32)
            .with_options(ColumnOptions {
                undefined: true,
                ..ColumnOptions::default()
            })
            .unwrap();
        let mut base = Table::with_schema(TableSchema::new(vec![column]).unwrap());
        for value in [0, 4] {
            base.add_row(RecordValue::new(vec![RecordField::new(
                "probe",
                Value::Scalar(ScalarValue::Int32(value)),
            )]))
            .unwrap();
        }
        base.save(TableOptions::new(&parent).with_data_manager(DataManagerKind::IncrementalStMan))
            .unwrap();
        let base = Table::open(TableOptions::new(&parent)).unwrap();
        base.select_rows(&[1, 0])
            .unwrap()
            .save(TableOptions::new(&view))
            .unwrap();

        let storage = CompositeStorage;
        let parent_values = storage
            .load_scalar_column_rows_with_row_hint(&parent, "probe", &[1, 0], None)
            .unwrap();
        assert_eq!(parent_values, [Some(ScalarValue::Int32(4)), None]);
        let reference_values = storage
            .load_scalar_column_rows_with_row_hint(&view, "probe", &[0, 1], None)
            .unwrap();
        assert_eq!(
            reference_values,
            [4, 0].map(|value| Some(ScalarValue::Int32(value)))
        );

        let reference = Table::open(TableOptions::new(&view)).unwrap();
        let plain_copy = base.to_memory_rows(&[1, 0, 1]).unwrap();
        let reference_copy = reference.to_memory_rows(&[0, 1, 0]).unwrap();
        for (row, expected) in [4, 0, 4].into_iter().enumerate() {
            assert_eq!(
                plain_copy.row(row).unwrap(),
                reference_copy.row(row).unwrap()
            );
            assert_eq!(
                plain_copy.cell(row, "probe").unwrap(),
                Some(&Value::Scalar(ScalarValue::Int32(expected))),
            );
        }
    }

    #[test]
    fn reference_metadata_writes_keep_parent_table_and_column_keyword_links() {
        use crate::table::TableOptions;
        use crate::table_path::add_directory;

        let dir = tempfile::tempdir().unwrap();
        let parent = dir.path().join("run").join("parent.tbl");
        let view = dir.path().join("view.tbl");
        let target = parent.join("child.tbl");
        std::fs::create_dir_all(parent.parent().unwrap()).unwrap();
        let mut base = test_table();
        let link = Value::table_ref(target.to_string_lossy().into_owned());
        base.keywords_mut().upsert("LINK", link.clone());
        base.set_column_keywords("id", RecordValue::new(vec![RecordField::new("LINK", link)]));
        base.save(TableOptions::new(&parent)).unwrap();

        let base = Table::open(TableOptions::new(&parent)).unwrap();
        base.select_rows(&[1])
            .unwrap()
            .save(TableOptions::new(&view))
            .unwrap();
        let mut selected = Table::open(TableOptions::new(&view)).unwrap();
        let check = |table: &Table, owner: &std::path::Path| {
            for record in [table.keywords(), table.column_keywords("id").unwrap()] {
                let Some(Value::TableRef(path)) = record.get("LINK") else {
                    panic!("expected a table keyword");
                };
                assert_eq!(add_directory(path, owner), target);
            }
        };
        check(&selected, &view);
        selected
            .keywords_mut()
            .upsert("CHANGED", Value::Scalar(ScalarValue::Bool(true)));
        selected
            .save_metadata_only(TableOptions::new(&view))
            .unwrap();
        let reopened = Table::open(TableOptions::new(&parent)).unwrap();
        assert_eq!(
            reopened.keywords().get("CHANGED"),
            Some(&Value::Scalar(ScalarValue::Bool(true)))
        );
        check(&reopened, &parent);
    }

    #[test]
    fn row_numbers_accessor() {
        let table = test_table();
        let view = table.select_rows(&[4, 1, 3]).unwrap();
        assert_eq!(view.row_numbers(), &[4, 1, 3]);
        assert!(!view.layout.row_order);
    }

    #[test]
    fn mutable_projection_exposes_read_only_view_and_saves() {
        let dir = tempfile::tempdir().unwrap();
        let parent_path = dir.path().join("parent.tbl");
        let ref_path = dir.path().join("ref.tbl");

        let table = test_table();
        table
            .save(crate::table::TableOptions::new(&parent_path))
            .unwrap();

        let mut reopened = Table::open(crate::table::TableOptions::new(&parent_path)).unwrap();
        let mut view = reopened.select_columns_mut(&["name"]).unwrap();

        assert_eq!(view.parent_path(), Some(parent_path.as_path()));
        assert_eq!(view.column_names(), &["name"]);
        assert_eq!(view.as_ref().column_names(), &["name"]);
        assert_eq!(view.schema().unwrap().columns().len(), 1);
        assert_eq!(
            view.row(0).unwrap().get("id"),
            Some(&Value::Scalar(ScalarValue::Int32(0)))
        );
        assert_eq!(
            view.cell(0, "name").unwrap(),
            Some(&Value::Scalar(ScalarValue::String("row_0".to_string())))
        );

        view.set_cell(
            1,
            "name",
            Value::Scalar(ScalarValue::String("projected".into())),
        )
        .unwrap();
        drop(view);

        assert_eq!(
            reopened.row_accessor().row(1).unwrap().get("name"),
            Some(&Value::Scalar(ScalarValue::String("projected".to_string())))
        );

        reopened.flush().unwrap();
        let view = reopened.select_columns_mut(&["name"]).unwrap();
        view.save(crate::table::TableOptions::new(&ref_path))
            .unwrap();
        drop(view);

        let saved = Table::open(crate::table::TableOptions::new(&ref_path)).unwrap();
        assert_eq!(saved.row_count(), 5);
        assert_eq!(saved.schema().unwrap().columns().len(), 1);
        assert_eq!(
            saved.row_accessor().row(1).unwrap().get("name"),
            Some(&Value::Scalar(ScalarValue::String("projected".to_string())))
        );
    }

    #[test]
    fn direct_read_only_constructors_wrap_layout_builders() {
        let table = test_table();

        let from_rows = RefTable::from_rows(&table, vec![0, 2]).unwrap();
        assert_eq!(from_rows.row_count(), 2);
        assert_eq!(from_rows.row_numbers(), &[0, 2]);
        assert!(from_rows.parent_path().is_none());

        let from_columns = RefTable::from_columns(&table, &["name"]).unwrap();
        assert_eq!(from_columns.column_names(), &["name"]);

        let projected =
            RefTable::from_rows_and_columns(&table, vec![1, 4], &["name".to_string()]).unwrap();
        assert_eq!(projected.row_count(), 2);
        assert_eq!(projected.column_names(), &["name"]);

        let filtered = RefTable::from_predicate(&table, |row| {
            matches!(
                row.get("id"),
                Some(Value::Scalar(ScalarValue::Int32(id))) if *id >= 3
            )
        })
        .unwrap();
        assert_eq!(filtered.row_numbers(), &[3, 4]);
    }

    #[test]
    fn direct_mutable_constructors_wrap_layout_builders() {
        let mut table = test_table();

        let from_rows = RefTableMut::from_rows(&mut table, vec![0, 4]).unwrap();
        assert_eq!(from_rows.row_count(), 2);
        drop(from_rows);

        let from_columns = RefTableMut::from_columns(&mut table, &["name"]).unwrap();
        assert_eq!(from_columns.row_count(), 5);
        assert_eq!(from_columns.column_names(), &["name"]);
        drop(from_columns);

        let projected =
            RefTableMut::from_rows_and_columns(&mut table, vec![1, 3], &["name".to_string()])
                .unwrap();
        assert_eq!(projected.row_count(), 2);
        assert_eq!(projected.column_names(), &["name"]);
        drop(projected);

        let filtered = RefTableMut::from_predicate(&mut table, |row| {
            matches!(
                row.get("id"),
                Some(Value::Scalar(ScalarValue::Int32(id))) if *id <= 1
            )
        })
        .unwrap();
        assert_eq!(filtered.row_count(), 2);
    }

    #[test]
    fn strip_directory_siblings() {
        let rel = strip_directory(Path::new("/a/b/parent.tbl"), Path::new("/a/b/ref.tbl"));
        assert_eq!(rel, "./parent.tbl");
    }

    #[test]
    fn strip_directory_nested() {
        let rel = strip_directory(Path::new("/a/b/ref.tbl/sub"), Path::new("/a/b/ref.tbl"));
        assert_eq!(rel, "././sub");
    }

    fn stored_parent(ref_table: &Path) -> String {
        let control = ref_table.join("table.dat");
        match crate::storage::table_control::read_table_dat_dispatch(&control).unwrap() {
            crate::storage::table_control::TableDatResult::Ref(dat) => dat.parent_relative_path,
            _ => panic!("{} is not a RefTable", ref_table.display()),
        }
    }

    #[test]
    fn deeper_and_enclosing_parents_are_stored_relative_and_survive_a_move() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("run");
        let parent_path = root.join("sub").join("parent.tbl");
        let beside = root.join("beside.tbl");
        let inside = parent_path.join("sel.tbl");
        std::fs::create_dir_all(parent_path.parent().unwrap()).unwrap();
        test_table()
            .save(crate::table::TableOptions::new(&parent_path))
            .unwrap();
        let table = Table::open(crate::table::TableOptions::new(&parent_path)).unwrap();
        let rows = table.select_rows(&[0, 2, 4]).unwrap();
        rows.save(crate::table::TableOptions::new(&beside)).unwrap();
        let rows = table.select_rows(&[1, 3]).unwrap();
        rows.save(crate::table::TableOptions::new(&inside)).unwrap();
        assert_eq!(stored_parent(&beside), "./sub/parent.tbl");
        assert_eq!(stored_parent(&inside), "sel.tbl/.");

        let moved = dir.path().join("elsewhere").join("run");
        std::fs::create_dir_all(moved.parent().unwrap()).unwrap();
        std::fs::rename(&root, &moved).unwrap();
        let reopened = Table::open(crate::table::TableOptions::new(moved.join("beside.tbl")));
        assert_eq!(reopened.unwrap().row_count(), 3);
        let inside = moved.join("sub").join("parent.tbl").join("sel.tbl");
        let reopened = Table::open(crate::table::TableOptions::new(inside)).unwrap();
        assert_eq!(reopened.row_count(), 2);
    }

    #[test]
    fn duplicate_columns_are_rejected() {
        let table = test_table();
        let err = table
            .select_columns(&["id", "id"])
            .err()
            .expect("duplicate column error");
        assert!(
            matches!(err, TableError::Schema(ref msg) if msg.contains("duplicate") && msg.contains("id")),
            "{err}"
        );
    }

    #[test]
    fn save_preserves_parent_table_info_and_rejects_self_or_plain_overwrite() {
        let dir = tempfile::tempdir().unwrap();
        let parent_path = dir.path().join("parent.tbl");
        let other_plain = dir.path().join("other_plain.tbl");
        let ref_path = dir.path().join("ref.tbl");
        let mut table = test_table();
        table.set_info(crate::TableInfo {
            table_type: "Measurement Set".into(),
            sub_type: "VLA".into(),
            readme: vec!["from parent".into()],
        });
        table
            .save(crate::table::TableOptions::new(&parent_path))
            .unwrap();
        test_table()
            .save(crate::table::TableOptions::new(&other_plain))
            .unwrap();

        let parent = Table::open(crate::table::TableOptions::new(&parent_path)).unwrap();
        let view = parent.select_rows(&[0, 2]).unwrap();
        view.save(crate::table::TableOptions::new(&ref_path))
            .unwrap();
        let reopened = Table::open(crate::table::TableOptions::new(&ref_path)).unwrap();
        assert_eq!(reopened.info().table_type, "Measurement Set");
        assert_eq!(reopened.info().sub_type, "VLA");
        assert_eq!(reopened.info().readme, vec!["from parent".to_string()]);

        // Self-overwrite and overwriting a PlainTable are both rejected cleanly.
        assert!(
            view.save(crate::table::TableOptions::new(&parent_path))
                .is_err()
        );
        assert!(
            view.save(crate::table::TableOptions::new(&other_plain))
                .is_err()
        );
        assert_eq!(
            Table::open(crate::table::TableOptions::new(&parent_path))
                .unwrap()
                .row_count(),
            5
        );
        assert_eq!(
            Table::open(crate::table::TableOptions::new(&other_plain))
                .unwrap()
                .row_count(),
            5
        );
    }

    #[test]
    fn save_for_destination_flattens_ref_over_concat_table() {
        let dir = tempfile::tempdir().unwrap();
        let p0 = dir.path().join("p0.tbl");
        let p1 = dir.path().join("p1.tbl");
        let concat_path = dir.path().join("concat.tbl");
        let ref_path = dir.path().join("ref.tbl");
        let stage = dir.path().join("stage.tbl");
        let dest = dir.path().join("dest.tbl");

        test_table()
            .save(crate::table::TableOptions::new(&p0))
            .unwrap();
        test_table()
            .save(crate::table::TableOptions::new(&p1))
            .unwrap();
        let t0 = Table::open(crate::table::TableOptions::new(&p0)).unwrap();
        let t1 = Table::open(crate::table::TableOptions::new(&p1)).unwrap();
        Table::concat(vec![t0, t1])
            .unwrap()
            .save(crate::table::TableOptions::new(&concat_path))
            .unwrap();

        let concat = Table::open(crate::table::TableOptions::new(&concat_path)).unwrap();
        concat
            .select_rows(&[1, 6, 8])
            .unwrap()
            .save(crate::table::TableOptions::new(&ref_path))
            .unwrap();

        let outer = Table::open(crate::table::TableOptions::new(&ref_path)).unwrap();
        outer
            .select_rows(&[2, 0])
            .unwrap()
            .save_for_destination(crate::table::TableOptions::new(&stage), &dest)
            .unwrap();
        std::fs::rename(&stage, &dest).unwrap();

        let reopened = Table::open(crate::table::TableOptions::new(&dest)).unwrap();
        assert_eq!(reopened.row_count(), 2);
        assert_eq!(stored_parent(&dest), "./concat.tbl");
    }

    #[test]
    fn open_rejects_oob_row_on_normal_parent_and_forged_row_count() {
        let dir = tempfile::tempdir().unwrap();
        let parent_path = dir.path().join("parent.tbl");
        let ref_path = dir.path().join("ref.tbl");
        test_table()
            .save(crate::table::TableOptions::new(&parent_path))
            .unwrap();
        let parent = Table::open(crate::table::TableOptions::new(&parent_path)).unwrap();
        parent
            .select_rows(&[0, 1])
            .unwrap()
            .save(crate::table::TableOptions::new(&ref_path))
            .unwrap();

        // Patch row_map[0] = 999 while parent_nrrow remains 5 (normal non-stale parent).
        let dat_path = ref_path.join("table.dat");
        let original = std::fs::read(&dat_path).unwrap();
        let mut oob = original.clone();
        let len = oob.len();
        assert_eq!(&oob[len - 8..len], &[0, 0, 0, 0, 0, 0, 0, 1]);
        oob[len - 8..len - 4].copy_from_slice(&999u32.to_be_bytes());
        std::fs::write(&dat_path, &oob).unwrap();
        let err = Table::open(crate::table::TableOptions::new(&ref_path)).unwrap_err();
        assert!(err.to_string().contains("beyond its parent"), "{err}");

        // Patch ref_nrrow = 0x1000_0000 in ~80-byte file: must error cleanly without OOM.
        let mut forged = original;
        assert_eq!(&forged[len - 12..len - 8], &2u32.to_be_bytes());
        forged[len - 12..len - 8].copy_from_slice(&0x1000_0000u32.to_be_bytes());
        std::fs::write(&dat_path, &forged).unwrap();
        let err = Table::open(crate::table::TableOptions::new(&ref_path)).unwrap_err();
        assert!(err.to_string().contains("exceeds remaining"), "{err}");
    }
}
