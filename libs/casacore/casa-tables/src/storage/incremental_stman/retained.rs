// SPDX-License-Identifier: LGPL-3.0-or-later

//! IncrementalStMan layouts owned by one retained table descriptor.

use std::collections::HashMap;
use std::path::Path;

use crate::storage::{
    TABLE_DATA_FILE_PREFIX, data_file::DataFileStamp, table_control::TableDatContents,
};

use super::{
    DataFile, IsmHeader, IsmIndex, StorageError, parse_ism_dm_blob, parse_ism_header,
    parse_ism_index,
};

#[derive(Clone, Debug)]
pub(in crate::storage) struct SelectedIsmLayout {
    pub(super) header: IsmHeader,
    pub(super) index: IsmIndex,
}

impl SelectedIsmLayout {
    pub(super) fn read(file: &mut DataFile, dm_blob: &[u8]) -> Result<Self, StorageError> {
        let _dm_name = parse_ism_dm_blob(dm_blob)?;
        let header = parse_ism_header(file)?;
        let index = parse_ism_index(file, &header)?;
        super::read::validate_ism_index(&index)?;
        Ok(Self { header, index })
    }

    fn retained_heap_bytes(&self) -> Option<usize> {
        self.index
            .rows
            .capacity()
            .checked_mul(size_of::<u64>())?
            .checked_add(
                self.index
                    .bucket_nrs
                    .capacity()
                    .checked_mul(size_of::<u32>())?,
            )
    }
}

#[derive(Clone, Debug)]
pub(in crate::storage) struct RetainedIsmLayout {
    stamp: DataFileStamp,
    layout: SelectedIsmLayout,
}

impl RetainedIsmLayout {
    pub(super) fn for_file(&self, file: &DataFile) -> Option<&SelectedIsmLayout> {
        (Some(self.stamp) == DataFileStamp::for_open_file(file)).then_some(&self.layout)
    }
}

#[derive(Clone, Debug, Default)]
pub(in crate::storage) struct IncrementalReadMetadata {
    managers: HashMap<u32, RetainedIsmLayout>,
}

impl IncrementalReadMetadata {
    pub(in crate::storage) fn open(table: &Path, layout: &TableDatContents) -> Self {
        let mut retained = Self::default();
        for manager in &layout.column_set.data_managers {
            if manager.type_name != "IncrementalStMan" {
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
            let layout = SelectedIsmLayout::read(&mut file, &manager.data);
            if let Ok(layout) = layout
                && Some(stamp) == DataFileStamp::for_open_file(&file)
            {
                retained
                    .managers
                    .insert(manager.seq_nr, RetainedIsmLayout { stamp, layout });
            }
        }
        retained
    }

    pub(in crate::storage) fn get(&self, manager: u32) -> Option<&RetainedIsmLayout> {
        self.managers.get(&manager)
    }

    pub(in crate::storage) fn retained_heap_bytes(&self) -> Option<usize> {
        let entries = self
            .managers
            .capacity()
            .checked_mul(size_of::<(u32, RetainedIsmLayout)>())?;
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

    use crate::{
        ColumnOptions, ColumnSchema, DataManagerKind, RequiredScalarColumnDestination,
        RequiredScalarColumnValuesMut, SelectedArray1DCellsMut, Table, TableOptions, TableSchema,
        storage::{incremental_stman::*, table_control::ColumnDescContents},
    };

    fn write_ism_table(path: &Path, base: i32, row_count: usize) {
        let schema = TableSchema::new(vec![
            ColumnSchema::scalar("id", PrimitiveType::Int32),
            ColumnSchema::array_fixed("pos", PrimitiveType::Float64, vec![3])
                .with_options(ColumnOptions {
                    direct: true,
                    ..Default::default()
                })
                .expect("direct"),
        ])
        .expect("schema");
        let mut table = Table::with_schema(schema);
        for row in 0..row_count {
            let v = base + row as i32;
            let pos = ArrayD::from_shape_vec(
                vec![3],
                vec![v as f64, (v as f64) * 2.0, (v as f64) * -0.5],
            )
            .expect("pos shape");
            table
                .add_row(RecordValue::new(vec![
                    RecordField::new("id", Value::Scalar(ScalarValue::Int32(v))),
                    RecordField::new("pos", Value::Array(ArrayValue::Float64(pos))),
                ]))
                .expect("add row");
        }
        table
            .save(TableOptions::new(path).with_data_manager(DataManagerKind::IncrementalStMan))
            .expect("save IncrementalStMan");
    }

    #[test]
    fn selected_ism_reads_share_the_index_until_the_manager_file_changes() {
        let root = tempfile::tempdir().expect("test directory");
        let original = root.path().join("original");
        let replacement = root.path().join("replacement");
        // 2,500 rows with per-row distinct Float64[3] exceeds the 32 KiB default ISM bucket.
        let row_count = 2_500usize;
        write_ism_table(&original, 0, row_count);
        write_ism_table(&replacement, 10_000, row_count);
        // The production freshness check intentionally skips files whose
        // timestamps are less than a second old.
        std::thread::sleep(std::time::Duration::from_millis(1_050));
        let opened = Table::open(TableOptions::new(&original)).expect("open original");
        let charged = opened.retained_read_metadata_bytes();
        assert!(
            charged.is_some_and(|bytes| bytes > 0),
            "expected retained ISM metadata bytes"
        );

        let parses = INDEX_READS.get();
        let batch1: Vec<usize> = (10..520).collect();
        let batch2: Vec<usize> = vec![2_499, 0, 1_500, 750, 12];
        let mut req_ids = Vec::new();
        opened
            .required_scalar_columns_for_rows_into(
                &batch1,
                &mut [RequiredScalarColumnDestination::new(
                    "id",
                    RequiredScalarColumnValuesMut::Int32(&mut req_ids),
                )],
            )
            .expect("required scalar read");
        assert_eq!(
            req_ids,
            batch1.iter().map(|&r| r as i32).collect::<Vec<_>>()
        );

        let opt_ids = opened
            .column_accessor("id")
            .expect("id col")
            .scalar_cells_owned_for_rows(&batch2)
            .expect("optional scalar read");
        assert_eq!(
            opt_ids,
            batch2
                .iter()
                .map(|&r| Some(ScalarValue::Int32(r as i32)))
                .collect::<Vec<_>>()
        );

        let mut pos_vals = Vec::new();
        let pos_shape = opened
            .column_accessor("pos")
            .expect("pos col")
            .fill_array_cells_1d_typed_uncached(
                &batch2,
                SelectedArray1DCellsMut::Float64(&mut pos_vals),
            )
            .expect("typed f64 array read");
        assert_eq!(pos_shape.row_count, batch2.len());
        assert_eq!(pos_shape.axis0_count, 3);
        assert_eq!(pos_vals[..3], [2499.0, 4998.0, -1249.5]);

        assert_eq!(INDEX_READS.get(), parses, "no per-batch ISM index parsing");
        assert_eq!(opened.retained_read_metadata_bytes(), charged);

        std::fs::rename(replacement.join("table.f0"), original.join("table.f0"))
            .expect("replace ISM manager file");
        let replaced_opt = opened
            .column_accessor("id")
            .expect("id col")
            .scalar_cells_owned_for_rows(&[3, 1])
            .expect("replaced optional read");
        assert_eq!(
            replaced_opt,
            vec![
                Some(ScalarValue::Int32(10_003)),
                Some(ScalarValue::Int32(10_001)),
            ]
        );
        assert!(INDEX_READS.get() > parses, "replacement uses a fresh index");
    }

    #[test]
    fn contiguous_run_length_decode_matches_point_reads_for_both_endians_and_defaults() {
        let make_desc = |name: &str, dt: CasacoreDataType, ptype: PrimitiveType, option: i32| {
            ColumnDescContents {
                class_name: format!("ScalarColumnDesc<{name}>"),
                col_name: name.to_string(),
                comment: String::new(),
                data_manager_type: "IncrementalStMan".to_string(),
                data_manager_group: "ISMData".to_string(),
                data_type: dt,
                option,
                nrdim: 0,
                shape: vec![],
                max_length: 0,
                scalar_default: Default::default(),
                keywords: RecordValue::default(),
                is_array: false,
                primitive_type: Some(ptype),
            }
        };

        let i_desc = make_desc("I_COL", CasacoreDataType::TpInt, PrimitiveType::Int32, 0);
        let d_default_desc = make_desc(
            "D_DEF",
            CasacoreDataType::TpDouble,
            PrimitiveType::Float64,
            2,
        );
        let s_desc = make_desc(
            "S_COL",
            CasacoreDataType::TpString,
            PrimitiveType::String,
            0,
        );
        let col_descs = [i_desc.clone(), d_default_desc.clone(), s_desc.clone()];
        let refs = [&i_desc, &d_default_desc, &s_desc];

        let row_count = 96usize;
        let i_vals: Vec<Option<ScalarValue>> = (0..row_count)
            .map(|r| Some(ScalarValue::Int32((r / 7) as i32 * 5)))
            .collect();
        let d_vals: Vec<Option<ScalarValue>> = (0..row_count)
            .map(|r| {
                let v = if r % 11 == 3 { (r as f64) * 1.25 } else { 0.0 };
                Some(ScalarValue::Float64(v))
            })
            .collect();
        let s_vals: Vec<Option<ScalarValue>> = (0..row_count)
            .map(|r| Some(ScalarValue::String(format!("g{}", r / 13))))
            .collect();

        let dir = tempfile::tempdir().expect("tempdir");
        for big_endian in [false, true] {
            let path = dir.path().join(format!("ism_be_{big_endian}.f0"));
            let dm_blob = write_ism_scalar_columns_with_layout(
                &path,
                &col_descs,
                &[i_vals.as_slice(), d_vals.as_slice(), s_vals.as_slice()],
                (big_endian, Some(128), 1),
            )
            .expect("write multi-bucket ISM");

            let contiguous: Vec<usize> = (10..85).collect();
            let reversed: Vec<usize> = contiguous.iter().copied().rev().collect();
            for preserve_defaults in [false, true] {
                let got_contig = read_ism_scalar_columns_rows_uncached(
                    &path,
                    &dm_blob,
                    None,
                    &refs,
                    &contiguous,
                    preserve_defaults,
                )
                .expect("contiguous read");
                let mut got_rev = read_ism_scalar_columns_rows_uncached(
                    &path,
                    &dm_blob,
                    None,
                    &refs,
                    &reversed,
                    preserve_defaults,
                )
                .expect("reversed read");
                for col in &mut got_rev {
                    col.reverse();
                }
                assert_eq!(
                    got_contig, got_rev,
                    "endian={big_endian} preserve_defaults={preserve_defaults}"
                );
            }
        }
    }
}
