// SPDX-License-Identifier: LGPL-3.0-or-later

//! StandardStMan scalar layouts owned by one retained table descriptor.

use std::collections::HashMap;
use std::path::Path;

use crate::storage::{
    TABLE_DATA_FILE_PREFIX, data_file::DataFileStamp, table_control::TableDatContents,
};

use super::{
    DataFile, SsmDmInfo, SsmHeader, SsmIndex, StorageError, parse_ssm_dm_blob, parse_ssm_header,
    parse_ssm_indices,
};

#[derive(Clone, Debug)]
pub(in crate::storage) struct SelectedScalarLayout {
    pub(super) header: SsmHeader,
    pub(super) dm_info: SsmDmInfo,
    pub(super) indices: Vec<SsmIndex>,
}

impl SelectedScalarLayout {
    pub(super) fn read(file: &mut DataFile, dm_blob: &[u8]) -> Result<Self, StorageError> {
        let header = parse_ssm_header(file)?;
        let dm_info = parse_ssm_dm_blob(dm_blob)?;
        let indices = parse_ssm_indices(file, &header)?;
        Ok(Self {
            header,
            dm_info,
            indices,
        })
    }

    pub(super) fn retained_heap_bytes(&self) -> Option<usize> {
        let mut bytes = self.dm_info.name.capacity();
        for count in [
            self.dm_info.column_offsets.capacity(),
            self.dm_info.col_index_map.capacity(),
        ] {
            bytes = bytes.checked_add(count.checked_mul(size_of::<u32>())?)?;
        }
        bytes = bytes.checked_add(self.indices.capacity().checked_mul(size_of::<SsmIndex>())?)?;
        for index in &self.indices {
            bytes = bytes
                .checked_add(
                    index
                        .free_space
                        .capacity()
                        .checked_mul(size_of::<(i32, i32)>())?,
                )?
                .checked_add(index.last_row.capacity().checked_mul(size_of::<u64>())?)?
                .checked_add(
                    index
                        .bucket_number
                        .capacity()
                        .checked_mul(size_of::<u32>())?,
                )?;
        }
        Some(bytes)
    }
}

#[derive(Clone, Debug)]
pub(in crate::storage) struct RetainedScalarLayout {
    stamp: DataFileStamp,
    layout: SelectedScalarLayout,
}

impl RetainedScalarLayout {
    pub(super) fn for_file(&self, file: &DataFile) -> Option<&SelectedScalarLayout> {
        (Some(self.stamp) == DataFileStamp::for_open_file(file)).then_some(&self.layout)
    }
}

#[derive(Clone, Debug, Default)]
pub(in crate::storage) struct StandardReadMetadata {
    managers: HashMap<u32, RetainedScalarLayout>,
}

fn string_buckets_size(header: &SsmHeader, indices: &[SsmIndex]) -> usize {
    if header.last_string_bucket < 0 {
        return 0;
    }
    let data_buckets = indices.iter().fold(0usize, |acc, index| {
        acc.saturating_add((index.n_used as usize).min(index.bucket_number.len()))
    });
    let non_string = data_buckets
        .saturating_add(header.nr_idx_buckets as usize)
        .saturating_add(header.nr_free_buckets as usize);
    let string_buckets = (header.nr_buckets as usize).saturating_sub(non_string);
    string_buckets.saturating_mul(header.bucket_size as usize)
}

pub(in crate::storage) fn string_bucket_bytes_from_file(path: &Path) -> Option<usize> {
    let mut file = DataFile::open(path).ok()?;
    let header = parse_ssm_header(&mut file).ok()?;
    if header.last_string_bucket < 0 {
        return Some(0);
    }
    let indices = parse_ssm_indices(&mut file, &header).ok()?;
    Some(string_buckets_size(&header, &indices))
}

impl StandardReadMetadata {
    pub(in crate::storage) fn open(table: &Path, layout: &TableDatContents) -> Self {
        let mut retained = Self::default();
        for manager in &layout.column_set.data_managers {
            if manager.type_name != "StandardStMan" {
                continue;
            }
            let path = table.join(format!("{TABLE_DATA_FILE_PREFIX}{}", manager.seq_nr));
            let Ok(mut file) = DataFile::open(&path) else {
                continue;
            };
            let Some(stamp) =
                DataFileStamp::for_open_file(&file).and_then(DataFileStamp::when_stable)
            else {
                continue;
            };
            // Only a current, readable index is retained. Failed reads still
            // take the regular selected-row path, keeping their error timing.
            let layout = SelectedScalarLayout::read(&mut file, &manager.data);
            if let Ok(layout) = layout
                && Some(stamp) == DataFileStamp::for_open_file(&file)
            {
                retained
                    .managers
                    .insert(manager.seq_nr, RetainedScalarLayout { stamp, layout });
            }
        }
        retained
    }

    pub(in crate::storage) fn get(&self, manager: u32) -> Option<&RetainedScalarLayout> {
        self.managers.get(&manager)
    }

    pub(in crate::storage) fn string_bucket_bytes(&self, manager: u32) -> Option<usize> {
        let layout = &self.managers.get(&manager)?.layout;
        Some(string_buckets_size(&layout.header, &layout.indices))
    }

    pub(in crate::storage) fn retained_heap_bytes(&self) -> Option<usize> {
        let entries = self
            .managers
            .capacity()
            .checked_mul(size_of::<(u32, RetainedScalarLayout)>())?;
        self.managers.values().try_fold(entries, |bytes, source| {
            bytes.checked_add(source.layout.retained_heap_bytes()?)
        })
    }
}

#[cfg(all(test, unix))]
mod tests {
    use std::path::Path;

    use casa_core::{ArrayValue, PrimitiveType, RecordField, RecordValue, ScalarValue, Value};
    use ndarray::ArrayD;

    use crate::{ColumnSchema, DataManagerKind, Table, TableOptions, TableSchema};

    use super::super::INDEX_READS;

    fn write_table(path: &Path, start: i32) {
        let schema = TableSchema::new(vec![ColumnSchema::scalar("id", PrimitiveType::Int32)])
            .expect("schema");
        let mut table = Table::with_schema(schema);
        for value in start..start + 6 {
            table
                .add_row(RecordValue::new(vec![RecordField::new(
                    "id",
                    Value::Scalar(ScalarValue::Int32(value)),
                )]))
                .expect("row");
        }
        table
            .save(TableOptions::new(path).with_data_manager(DataManagerKind::StandardStMan))
            .expect("save StandardStMan");
    }

    #[test]
    fn selected_index_rejects_a_chain_bucket_with_no_payload() {
        use super::super::{DataFile, parse_ssm_header, parse_ssm_indices};

        let root = tempfile::tempdir().expect("test directory");
        let path = root.path().join("input");
        write_table(&path, 0);
        let mut file = DataFile::open(path.join("table.f0")).expect("open manager");
        let mut header = parse_ssm_header(&mut file).expect("manager header");
        assert!(header.nr_indices > 0);
        header.idx_bucket_offset = 0;
        for size in [7, 8] {
            header.bucket_size = size;
            assert!(parse_ssm_indices(&mut file, &header).is_err());
        }
    }

    #[test]
    fn selected_scalar_reads_share_the_index_until_the_manager_file_changes() {
        let root = tempfile::tempdir().expect("test directory");
        let original = root.path().join("original");
        let replacement = root.path().join("replacement");
        write_table(&original, 0);
        write_table(&replacement, 100);
        // The production freshness check intentionally skips files whose
        // timestamps are less than a second old.
        std::thread::sleep(std::time::Duration::from_millis(1_050));
        let opened = Table::open(TableOptions::new(&original)).expect("open original");
        let charged = opened.retained_read_metadata_bytes();

        let cells = |rows: &[usize]| {
            opened
                .column_accessor("id")
                .unwrap()
                .scalar_cells_owned_for_rows(rows)
                .unwrap()
        };
        let expected = |values: &[i32]| {
            values
                .iter()
                .map(|&value| Some(ScalarValue::Int32(value)))
                .collect::<Vec<_>>()
        };
        let parses = INDEX_READS.get();
        assert_eq!(cells(&[4, 0, 4]), expected(&[4, 0, 4]));
        assert_eq!(cells(&[2, 5]), expected(&[2, 5]));
        assert_eq!(INDEX_READS.get(), parses, "no per-batch parsing");
        assert_eq!(opened.retained_read_metadata_bytes(), charged);

        std::fs::rename(replacement.join("table.f0"), original.join("table.f0"))
            .expect("replace the manager file");
        assert_eq!(cells(&[3, 1]), expected(&[103, 101]));
        assert!(INDEX_READS.get() > parses, "replacement uses a fresh index");
    }

    #[test]
    fn string_bucket_bytes_tracks_inline_and_long_strings() {
        let root = tempfile::tempdir().expect("test directory");
        let inline_path = root.path().join("inline");
        let long_path = root.path().join("long");
        let schema = TableSchema::new(vec![ColumnSchema::scalar("name", PrimitiveType::String)])
            .expect("schema");

        let mut inline = Table::with_schema(schema.clone());
        for row in 0..4 {
            inline
                .add_row(RecordValue::new(vec![RecordField::new(
                    "name",
                    Value::Scalar(ScalarValue::String(format!("r{row}"))),
                )]))
                .expect("inline row");
        }
        inline
            .save(TableOptions::new(&inline_path).with_data_manager(DataManagerKind::StandardStMan))
            .expect("save inline");
        let fresh_inline = Table::open(TableOptions::new(&inline_path)).expect("open fresh inline");
        assert_eq!(
            fresh_inline
                .column_accessor("name")
                .unwrap()
                .standard_string_bucket_bytes(),
            Some(0)
        );
        std::thread::sleep(std::time::Duration::from_millis(1_050));
        let reopened_inline = Table::open(TableOptions::new(&inline_path)).expect("open inline");
        assert_eq!(
            reopened_inline
                .column_accessor("name")
                .unwrap()
                .standard_string_bucket_bytes(),
            Some(0)
        );

        let long_len = 40_000;
        let mut long = Table::with_schema(schema);
        long.add_row(RecordValue::new(vec![RecordField::new(
            "name",
            Value::Scalar(ScalarValue::String("s".repeat(long_len))),
        )]))
        .expect("long row");
        long.save(TableOptions::new(&long_path).with_data_manager(DataManagerKind::StandardStMan))
            .expect("save long");
        let fresh_long = Table::open(TableOptions::new(&long_path)).expect("open fresh long");
        let fresh_buckets = fresh_long
            .column_accessor("name")
            .unwrap()
            .standard_string_bucket_bytes()
            .expect("fresh SSM string bucket bytes");
        assert!(fresh_buckets >= long_len);
        assert_eq!(fresh_buckets % 32_768, 0);
        std::thread::sleep(std::time::Duration::from_millis(1_050));
        let reopened_long = Table::open(TableOptions::new(&long_path)).expect("open long");
        let bucket_bytes = reopened_long
            .column_accessor("name")
            .unwrap()
            .standard_string_bucket_bytes()
            .expect("SSM string bucket bytes");
        assert_eq!(bucket_bytes, fresh_buckets);
    }

    #[test]
    fn removing_a_shared_column_reads_each_indirect_source_once() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("input");
        let schema = TableSchema::new(vec![
            ColumnSchema::array_variable("a", PrimitiveType::Int32, None),
            ColumnSchema::scalar("remove", PrimitiveType::Int32),
            ColumnSchema::array_variable("b", PrimitiveType::Int32, None),
        ])
        .unwrap();
        let mut table = Table::with_schema(schema);
        let cell = |row: i32| ArrayValue::from_i32_vec(vec![row; 1 + row as usize % 7]);
        for row in 0..257 {
            let mut fields = vec![
                RecordField::new("a", Value::Array(cell(row))),
                RecordField::new("remove", Value::Scalar(ScalarValue::Int32(row))),
            ];
            if row % 3 != 0 {
                fields.push(RecordField::new("b", Value::Array(cell(1000 + row))));
            }
            table.add_row(RecordValue::new(fields)).unwrap();
        }
        table
            .save(TableOptions::new(&path).with_data_manager(DataManagerKind::StandardStMan))
            .unwrap();
        let mut writer = Table::open(TableOptions::new(&path)).unwrap();
        let before = INDEX_READS.get();
        writer
            .remove_columns_preserving_managers(&["remove"])
            .unwrap();
        // Two surviving columns and one reopen. A retained layout can skip a parse.
        assert!(INDEX_READS.get() - before <= 3);
        let reopened = Table::open(TableOptions::new(&path)).unwrap();
        assert!(!reopened.schema().unwrap().contains_column("remove"));
        let cells = |name| {
            reopened
                .column_accessor(name)
                .unwrap()
                .array_cells_owned_uncached(&[256, 0, 1, 255])
                .unwrap()
        };
        assert_eq!(
            cells("a"),
            vec![
                Some(cell(256)),
                Some(cell(0)),
                Some(cell(1)),
                Some(cell(255))
            ]
        );
        assert_eq!(
            cells("b"),
            vec![Some(cell(1256)), None, Some(cell(1001)), None]
        );
    }

    #[test]
    fn selected_indirect_array_reads_reuse_retained_layout() {
        let root = tempfile::tempdir().expect("test directory");
        let path = root.path().join("indirect");
        let schema = TableSchema::new(vec![
            ColumnSchema::scalar("id", PrimitiveType::Int32),
            ColumnSchema::array_variable("dir", PrimitiveType::Float64, Some(2)),
        ])
        .expect("schema");
        let mut table = Table::with_schema(schema);
        for row in 0..8 {
            let cell = ArrayValue::Float64(
                ArrayD::from_shape_vec(vec![2, 1], vec![row as f64, -(row as f64)]).unwrap(),
            );
            table
                .add_row(RecordValue::new(vec![
                    RecordField::new("id", Value::Scalar(ScalarValue::Int32(row))),
                    RecordField::new("dir", Value::Array(cell)),
                ]))
                .expect("row");
        }
        table
            .save(TableOptions::new(&path).with_data_manager(DataManagerKind::StandardStMan))
            .expect("save indirect");
        std::thread::sleep(std::time::Duration::from_millis(1_050));
        let opened = Table::open(TableOptions::new(&path)).expect("open indirect");
        let column = opened.column_accessor("dir").unwrap();
        let expected = |rows: &[usize]| {
            rows.iter()
                .map(|&row| {
                    Some(ArrayValue::Float64(
                        ArrayD::from_shape_vec(vec![2, 1], vec![row as f64, -(row as f64)])
                            .unwrap(),
                    ))
                })
                .collect::<Vec<_>>()
        };
        let parses = INDEX_READS.get();
        assert_eq!(
            column.array_cells_owned_uncached(&[0, 1, 2, 3]).unwrap(),
            expected(&[0, 1, 2, 3])
        );
        assert_eq!(
            column.array_cells_owned_uncached(&[4, 5, 6, 7]).unwrap(),
            expected(&[4, 5, 6, 7])
        );
        assert_eq!(
            INDEX_READS.get(),
            parses,
            "retained SSM index avoids re-parsing on repeated array blocks"
        );
    }

    #[test]
    fn record_only_standard_manager_reuses_retained_layout() {
        let root = tempfile::tempdir().expect("test directory");
        let path = root.path().join("record_only");
        let schema =
            TableSchema::new(vec![ColumnSchema::record("details")]).expect("record schema");
        let mut table = Table::with_schema(schema);
        for row in 0..4_i32 {
            let entry = RecordValue::new(vec![RecordField::new(
                "row",
                Value::Scalar(ScalarValue::Int32(row)),
            )]);
            table
                .add_row(RecordValue::new(vec![RecordField::new(
                    "details",
                    Value::Record(entry),
                )]))
                .expect("record row");
        }
        table
            .save(TableOptions::new(&path).with_data_manager(DataManagerKind::StandardStMan))
            .expect("save record-only StandardStMan");
        std::thread::sleep(std::time::Duration::from_millis(1_050));
        let opened = Table::open(TableOptions::new(&path)).expect("open record-only");
        assert!(opened.can_project_rows().unwrap());
        let parses = INDEX_READS.get();
        let first = opened.to_memory_rows(&[0, 1]).unwrap();
        let second = opened.to_memory_rows(&[2, 3]).unwrap();
        assert_eq!(
            INDEX_READS.get(),
            parses,
            "retained SSM index avoids re-parsing on record-only batches"
        );
        for (idx, row) in [0_usize, 1].into_iter().enumerate() {
            assert_eq!(
                first.record_cell(idx, "details").unwrap(),
                table.record_cell(row, "details").unwrap()
            );
        }
        for (idx, row) in [2_usize, 3].into_iter().enumerate() {
            assert_eq!(
                second.record_cell(idx, "details").unwrap(),
                table.record_cell(row, "details").unwrap()
            );
        }
    }
}
