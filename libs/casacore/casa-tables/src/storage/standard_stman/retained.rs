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

    fn retained_heap_bytes(&self) -> Option<usize> {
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

impl StandardReadMetadata {
    pub(in crate::storage) fn open(table: &Path, layout: &TableDatContents) -> Self {
        let mut retained = Self::default();
        let scalar_bindings = layout
            .column_set
            .columns
            .iter()
            .zip(&layout.table_desc.columns)
            .filter(|(_, descriptor)| !descriptor.is_array && !descriptor.is_record())
            .map(|(binding, _)| binding.dm_seq_nr);
        for manager in &layout.column_set.data_managers {
            if manager.type_name != "StandardStMan"
                || !scalar_bindings
                    .clone()
                    .any(|sequence| sequence == manager.seq_nr)
            {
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

    use casa_core::{PrimitiveType, RecordField, RecordValue, ScalarValue, Value};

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
}
