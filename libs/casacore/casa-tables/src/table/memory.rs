// SPDX-License-Identifier: LGPL-3.0-or-later

use std::borrow::Cow;

use super::*;
use crate::storage::load_standard_record_rows;
use crate::storage::table_control::{TableDatContents, TableDatResult, read_table_dat_dispatch};
use crate::storage::virtual_engine::is_virtual_engine;

impl Table {
    /// Create an independent in-memory copy of this table. Rows, schema and
    /// keywords are copied. The source path and lock state are discarded.
    ///
    /// C++ equivalent: `Table::copyToMemoryTable`.
    pub fn to_memory(&self) -> Result<Self, TableError> {
        Ok(self.memory_copy(
            self.inner.rows()?.to_vec(),
            self.inner.undefined_cells()?.to_vec(),
        ))
    }

    /// Whether [`Self::to_memory_rows`] can read selected rows directly from
    /// storage without loading every row of the table into memory.
    pub fn can_project_rows(&self) -> Result<bool, TableError> {
        let Some(schema) = self.schema() else {
            return Ok(false);
        };
        let Some(path) = self.path() else {
            return Ok(false);
        };
        if self.inner.rows_are_loaded() || !self.virtual_bindings.is_empty() {
            return Ok(false);
        }
        let has_records = schema
            .columns()
            .iter()
            .any(|column| column.column_type() == &ColumnType::Record);
        if !has_records {
            return self.can_project_copy();
        }
        Ok(self.record_projection_descriptor(schema, path)?.is_some())
    }

    /// Copy the given rows and table metadata into an independent memory
    /// table. The result preserves selection order and repeated row indices.
    /// Where available, read projected columns through their storage managers
    /// without loading all the rows of the source table.
    ///
    /// # Errors
    /// A row lies outside the source or a selected value could not be read.
    pub fn to_memory_rows(&self, indices: &[usize]) -> Result<Self, TableError> {
        for &index in indices {
            self.require_row_index_without_loading_rows(index)?;
        }
        if indices.is_empty() {
            return Ok(self.memory_copy(Vec::new(), Vec::new()));
        }
        let Some(schema) = self.schema() else {
            return self.memory_copy_from_rows(indices);
        };
        let Some(path) = self.path() else {
            return self.memory_copy_from_rows(indices);
        };
        if self.inner.rows_are_loaded() || !self.virtual_bindings.is_empty() {
            return self.memory_copy_from_rows(indices);
        }
        let has_records = schema
            .columns()
            .iter()
            .any(|column| column.column_type() == &ColumnType::Record);
        let record_table = if !has_records {
            if !self.can_project_copy()? {
                return self.memory_copy_from_rows(indices);
            }
            None
        } else {
            let Some(table) = self.record_projection_descriptor(schema, path)? else {
                return self.memory_copy_from_rows(indices);
            };
            Some(table)
        };
        let mut rows = (0..indices.len())
            .map(|_| RecordValue::new(Vec::with_capacity(schema.columns().len())))
            .collect::<Vec<_>>();
        let mut undefined = vec![HashSet::new(); indices.len()];
        for column in schema.columns() {
            let name = column.name();
            let values: Vec<Option<Value>> = match column.column_type() {
                ColumnType::Scalar => self
                    .inner
                    .selected_scalar_cells(indices, name, column.options().undefined)?
                    .ok_or_else(|| TableError::Storage("table has no selected scalar rows".into()))?
                    .into_iter()
                    .map(|value| value.map(Value::Scalar))
                    .collect(),
                ColumnType::Array(_) => self
                    .get_array_cells_owned_uncached(name, indices)?
                    .into_iter()
                    .map(|value| value.map(Value::Array))
                    .collect(),
                ColumnType::Record => load_standard_record_rows(
                    path,
                    record_table
                        .as_deref()
                        .expect("record columns have a plain descriptor"),
                    name,
                    indices,
                )?
                .into_iter()
                .map(|record| Some(Value::Record(record.unwrap_or_default())))
                .collect(),
            };
            for ((row, undefined), value) in rows.iter_mut().zip(&mut undefined).zip(values) {
                if let Some(value) = value {
                    row.push(RecordField::new(name, value));
                } else if column.options().undefined
                    || matches!(column.column_type(), ColumnType::Array(_))
                {
                    undefined.insert(name.to_owned());
                }
            }
        }
        Ok(self.memory_copy(rows, undefined))
    }

    fn record_projection_descriptor(
        &self,
        schema: &TableSchema,
        path: &Path,
    ) -> Result<Option<Cow<'_, TableDatContents>>, TableError> {
        if self.table_kind() != TableKind::Plain {
            return Ok(None);
        }
        let table = match self.inner.retained_copy_descriptor() {
            Some(descriptor) => Cow::Borrowed(descriptor),
            None => {
                match read_table_dat_dispatch(&path.join(crate::storage::TABLE_CONTROL_FILE))? {
                    TableDatResult::Plain(descriptor) => Cow::Owned(descriptor),
                    TableDatResult::Ref(_) | TableDatResult::Concat(_) => return Ok(None),
                }
            }
        };
        if !can_project_plain_copy(&table) {
            return Ok(None);
        }
        let all_columns_stored = schema.columns().iter().all(|column| {
            table
                .table_desc
                .columns
                .iter()
                .any(|stored| stored.col_name == column.name())
        });
        if !all_columns_stored {
            return Ok(None);
        }
        let records_standard = schema
            .columns()
            .iter()
            .filter(|column| column.column_type() == &ColumnType::Record)
            .all(|column| {
                let Some(binding) = table
                    .column_set
                    .columns
                    .iter()
                    .find(|entry| entry.original_name == column.name())
                else {
                    return false;
                };
                table.column_set.data_managers.iter().any(|manager| {
                    manager.seq_nr == binding.dm_seq_nr && manager.type_name == "StandardStMan"
                })
            });
        Ok(records_standard.then_some(table))
    }

    fn memory_copy_from_rows(&self, indices: &[usize]) -> Result<Self, TableError> {
        let source = self.inner.rows()?;
        let source_undefined = self.inner.undefined_cells()?;
        let mut rows = Vec::with_capacity(indices.len());
        let mut undefined = Vec::with_capacity(indices.len());
        for &row_index in indices {
            let row = source.get(row_index).ok_or(TableError::RowOutOfBounds {
                row_index,
                row_count: source.len(),
            })?;
            rows.push(row.clone());
            undefined.push(source_undefined.get(row_index).cloned().unwrap_or_default());
        }
        Ok(self.memory_copy(rows, undefined))
    }

    fn can_project_copy(&self) -> Result<bool, TableError> {
        if let Some(descriptor) = self.inner.retained_copy_descriptor() {
            return Ok(can_project_plain_copy(descriptor));
        }
        for path in self.cache_plain_table_paths()? {
            if let TableDatResult::Plain(descriptor) =
                read_table_dat_dispatch(&path.join(crate::storage::TABLE_CONTROL_FILE))?
                && !can_project_plain_copy(&descriptor)
            {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn memory_copy(&self, rows: Vec<RecordValue>, undefined: Vec<HashSet<String>>) -> Self {
        Self {
            inner: TableImpl::with_rows_keywords_and_schema(
                rows,
                undefined,
                self.inner.keywords().clone(),
                self.inner.all_column_keywords().clone(),
                self.inner.schema().cloned(),
            )
            .with_private_keywords(self.inner.private_keywords().clone()),
            source_path: None,
            kind: TableKind::Memory,
            virtual_columns: HashSet::new(),
            virtual_bindings: Vec::new(),
            table_info: self.table_info.clone(),
            dm_info: vec![],
            external_sync: None,
            measures: self.measures.clone(),
            marked_for_delete: false,
            #[cfg(unix)]
            lock_state: None,
            #[cfg(unix)]
            automatic_parts: Vec::new(),
        }
    }
}

fn can_project_plain_copy(descriptor: &TableDatContents) -> bool {
    // Most virtual engines need a full snapshot of their backing columns.
    // The compressed complex reader can decode only the selected rows.
    descriptor.column_set.data_managers.iter().all(|manager| {
        let name = manager.type_name.as_str();
        !is_virtual_engine(name) || matches!(name, "CompressComplex" | "CompressComplexSD")
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn selected_memory_rows_keep_order_duplicates_and_undefined_cells() {
        let schema = TableSchema::new(vec![
            ColumnSchema::scalar("id", PrimitiveType::Int32),
            ColumnSchema::array_variable("samples", PrimitiveType::Int32, Some(1)),
        ])
        .unwrap();
        let mut table = Table::with_schema(schema);
        for index in 0..12 {
            let mut row = RecordValue::new(vec![RecordField::new(
                "id",
                Value::Scalar(ScalarValue::Int32(index)),
            )]);
            if index != 2 {
                let samples = ndarray::array![index, index + 1].into_dyn();
                row.push(RecordField::new(
                    "samples",
                    Value::Array(ArrayValue::Int32(samples)),
                ));
            }
            table.add_row(row).unwrap();
        }
        let disk = tempfile::tempdir().unwrap();
        table.save(TableOptions::new(disk.path())).unwrap();
        let saved = Table::open(TableOptions::new(disk.path())).unwrap();
        let selection = [7, 2, 0, 7];
        let copied = saved.to_memory_rows(&selection).unwrap();
        assert!(!saved.inner.has_loaded_rows());
        assert!(copied.is_memory() && copied.path().is_none());
        for (destination, source) in selection.into_iter().enumerate() {
            assert_eq!(copied.row(destination).unwrap(), table.row(source).unwrap());
        }
        assert!(!copied.is_cell_defined(1, "samples").unwrap());
        assert!(saved.to_memory_rows(&[12]).is_err());
    }

    #[test]
    fn selected_memory_rows_read_standard_records_and_string_arrays() {
        let schema = TableSchema::new(vec![
            ColumnSchema::scalar("id", PrimitiveType::Int32),
            ColumnSchema::record("details"),
            ColumnSchema::array_variable("labels", PrimitiveType::String, Some(1)),
        ])
        .unwrap();
        let mut source = Table::with_schema(schema);
        for row in 0..2048 {
            let mut values = RecordValue::new(vec![RecordField::new(
                "id",
                Value::Scalar(ScalarValue::Int32(row)),
            )]);
            if row != 3 {
                values.push(RecordField::new("details", Value::Record(values.clone())));
                values.push(RecordField::new(
                    "labels",
                    Value::Array(ArrayValue::from_string_vec(vec![
                        format!("sample {row}"),
                        "second label".to_string(),
                    ])),
                ));
            }
            source.add_row(values).unwrap();
        }
        let root = tempfile::tempdir().unwrap();
        for endian in [EndianFormat::LittleEndian, EndianFormat::BigEndian] {
            let disk = root.path().join(format!("{endian:?}"));
            let options = TableOptions::new(&disk)
                .with_data_manager(DataManagerKind::StandardStMan)
                .with_endian_format(endian);
            source.save(options.clone()).unwrap();
            let table = Table::open(options.clone()).unwrap();
            let indices = [2047, 3, 8, 2047, 1200];
            let projected = table.to_memory_rows(&indices).unwrap();
            assert!(!table.inner.has_loaded_rows());
            let mut edited = Table::open(options).unwrap();
            edited
                .add_column(
                    ColumnSchema::array_variable("new", PrimitiveType::Int32, Some(1)),
                    None,
                )
                .unwrap();
            assert!(!edited.inner.has_loaded_rows());
            let pending = edited.to_memory_rows(&indices).unwrap();
            assert!(pending.schema().unwrap().contains_column("new"));
            assert!(!pending.is_cell_defined(0, "new").unwrap());
            for (target, row) in indices.into_iter().enumerate() {
                assert_eq!(projected.row(target).unwrap(), table.row(row).unwrap());
                assert_eq!(
                    projected.undefined_cells().unwrap()[target],
                    table.undefined_cells().unwrap()[row]
                );
                assert_eq!(
                    projected.record_cell(target, "details").unwrap(),
                    table.record_cell(row, "details").unwrap()
                );
                assert_eq!(
                    projected.cell(target, "labels").unwrap(),
                    table.cell(row, "labels").unwrap()
                );
            }
        }
    }

    #[test]
    fn selected_memory_rows_report_missing_construction_rows() {
        let schema =
            TableSchema::new(vec![ColumnSchema::scalar("id", PrimitiveType::Int32)]).unwrap();
        let disk = tempfile::tempdir().unwrap();
        let options = TableOptions::new(disk.path());
        Table::with_schema(schema).save(options.clone()).unwrap();
        let construction = Table::open_metadata_for_construction(options, 1).unwrap();
        assert!(matches!(
            construction.to_memory_rows(&[0]),
            Err(TableError::RowOutOfBounds {
                row_index: 0,
                row_count: 0
            })
        ));
    }

    #[test]
    fn selected_memory_rows_share_one_materialization_across_virtual_columns() {
        let schema = TableSchema::new(
            ["id", "first", "second"]
                .into_iter()
                .map(|name| ColumnSchema::scalar(name, PrimitiveType::Int64))
                .collect(),
        )
        .unwrap();
        let mut table = Table::with_schema(schema);
        for id in [7, 14] {
            table
                .add_row(RecordValue::new(
                    [("id", id), ("first", 0), ("second", 0)]
                        .into_iter()
                        .map(|(name, value)| {
                            RecordField::new(name, Value::Scalar(ScalarValue::Int64(value)))
                        })
                        .collect(),
                ))
                .unwrap();
        }
        table.bind_taql_column("first", "id + 1").unwrap();
        table.bind_taql_column("second", "id * 3").unwrap();
        let disk = tempfile::tempdir().unwrap();
        let options = TableOptions::new(disk.path());
        table.save(options.clone()).unwrap();
        let saved = Table::open(options).unwrap();
        assert!(!saved.inner.has_loaded_rows());
        assert!(!saved.can_project_rows().unwrap());
        let copied = saved.to_memory_rows(&[1, 0, 1]).unwrap();
        assert!(saved.inner.has_loaded_rows());
        assert!(!copied.can_project_rows().unwrap());
        for (row, (first, second)) in [(15, 42), (8, 21), (15, 42)].into_iter().enumerate() {
            for (name, value) in [("first", first), ("second", second)] {
                assert_eq!(
                    copied.cell(row, name).unwrap(),
                    Some(&Value::Scalar(ScalarValue::Int64(value)))
                );
            }
        }
    }

    #[test]
    fn selected_memory_rows_project_standard_records_with_tiled_cell_arrays() {
        let schema = TableSchema::new(vec![
            ColumnSchema::scalar("id", PrimitiveType::Int32),
            ColumnSchema::record("details"),
            ColumnSchema::array_variable("labels", PrimitiveType::String, Some(1)),
            ColumnSchema::array_variable("optional_params", PrimitiveType::Float64, Some(1)),
        ])
        .unwrap();
        let mut source = Table::with_schema(schema);
        for row in 0..8 {
            let mut values = RecordValue::new(vec![
                RecordField::new("id", Value::Scalar(ScalarValue::Int32(row))),
                RecordField::new(
                    "labels",
                    Value::Array(ArrayValue::from_string_vec(vec![format!("c{row}")])),
                ),
            ]);
            if row % 2 == 0 {
                let entry = RecordValue::new(vec![RecordField::new(
                    "idx",
                    Value::Scalar(ScalarValue::Float64(row as f64 * 0.5)),
                )]);
                values.push(RecordField::new("details", Value::Record(entry)));
                values.push(RecordField::new(
                    "optional_params",
                    Value::Array(ArrayValue::from_f64_vec(vec![row as f64 + 0.25])),
                ));
            }
            source.add_row(values).unwrap();
        }
        let disk = tempfile::tempdir().unwrap();
        let mut bindings = HashMap::new();
        bindings.insert(
            "optional_params".to_string(),
            ColumnBinding {
                data_manager: DataManagerKind::TiledCellStMan,
                tile_shape: Some(vec![1]),
            },
        );
        source
            .prepare_write()
            .save_with_bindings(
                TableOptions::new(disk.path()).with_data_manager(DataManagerKind::StandardStMan),
                &bindings,
            )
            .unwrap();
        let table = Table::open(TableOptions::new(disk.path())).unwrap();
        assert!(table.can_project_rows().unwrap());
        let indices = [5, 0, 5, 3, 2, 7];
        let projected = table.to_memory_rows(&indices).unwrap();
        assert!(!table.inner.has_loaded_rows());
        for (target, row) in indices.into_iter().enumerate() {
            assert_eq!(projected.row(target).unwrap(), table.row(row).unwrap());
            assert_eq!(
                projected.undefined_cells().unwrap()[target],
                table.undefined_cells().unwrap()[row]
            );
            assert_eq!(
                projected
                    .is_cell_defined(target, "optional_params")
                    .unwrap(),
                table.is_cell_defined(row, "optional_params").unwrap()
            );
        }
        assert!(table.inner.has_loaded_rows());
        assert!(!table.can_project_rows().unwrap());
    }

    #[test]
    fn can_project_rows_is_false_when_unpersisted_virtual_binding_is_added_to_lazy_table() {
        let schema = TableSchema::new(vec![
            ColumnSchema::scalar("id", PrimitiveType::Int64),
            ColumnSchema::scalar("computed", PrimitiveType::Int64),
        ])
        .unwrap();
        let mut table = Table::with_schema(schema);
        table
            .add_row(RecordValue::new(vec![
                RecordField::new("id", Value::Scalar(ScalarValue::Int64(5))),
                RecordField::new("computed", Value::Scalar(ScalarValue::Int64(0))),
            ]))
            .unwrap();
        let disk = tempfile::tempdir().unwrap();
        let options = TableOptions::new(disk.path());
        table.save(options.clone()).unwrap();

        let mut lazy = Table::open(options).unwrap();
        assert!(lazy.can_project_rows().unwrap());
        lazy.bind_taql_column("computed", "id + 10").unwrap();
        assert!(!lazy.inner.has_loaded_rows());
        assert!(!lazy.can_project_rows().unwrap());
        let copied = lazy.to_memory_rows(&[0]).unwrap();
        assert!(lazy.inner.has_loaded_rows());
        assert_eq!(copied.row_count(), 1);
    }
}
