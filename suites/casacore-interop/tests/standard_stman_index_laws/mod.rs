// SPDX-License-Identifier: LGPL-3.0-or-later

use std::collections::HashSet;
use std::fs::{File, OpenOptions};
use std::io::{Cursor, Read, Seek, SeekFrom, Write};
use std::path::Path;

use casa_aipsio::AipsIo;
use casa_aipsio::internal::detect_aipsio_byte_order;
use casa_core::{ArrayValue, PrimitiveType, RecordField, RecordValue, ScalarValue, Value};
use casa_tables::{
    ColumnOptions, ColumnSchema, DataManagerKind, EndianFormat, Table, TableOptions, TableSchema,
};
use casa_test_support::{SsmStatistics, TableOracle};

const HEADER_BYTES: usize = super::SSM_HEADER_BYTES;
const BUCKET_BYTES: usize = 1_024;
const CHAIN_BYTES: usize = 8;
const ROWS_PER_BUCKET: usize = 32;
const BLOCK_BYTES: usize = 20;

struct IndexHeader {
    bucket_bytes: usize,
    length: usize,
    offset_position: u64,
}

fn read_index_header(file: &mut File) -> IndexHeader {
    let mut header = [0; HEADER_BYTES];
    file.read_exact(&mut header).expect("StandardStMan header");
    let order = detect_aipsio_byte_order(&header).expect("header byte order");
    let mut input = AipsIo::new_read_only_with_order(Cursor::new(header), order);
    let version = input.getstart("StandardStMan").unwrap();
    assert!((2..=3).contains(&version));
    if version == 3 {
        input.get_bool().unwrap(); // Explicit bucket byte order.
    }
    let bucket_bytes = input.get_u32().unwrap() as usize;
    // Skip the bucket count, persistent cache, free-list count and head,
    // index-bucket count and head.
    for _ in 0..6 {
        input.get_u32().unwrap();
    }
    let offset_position = input.getpos().unwrap();
    input.get_u32().unwrap(); // index offset within its first bucket
    input.get_i32().unwrap(); // last string bucket
    let length = input.get_u32().unwrap() as usize;
    IndexHeader {
        bucket_bytes,
        length,
        offset_position,
    }
}

fn bucket_position(bucket: i64, bucket_bytes: usize) -> u64 {
    assert!(bucket >= 0);
    (HEADER_BYTES + bucket as usize * bucket_bytes) as u64
}

pub(super) fn assert_chain(path: &Path, stats: &SsmStatistics) {
    let mut file = File::open(path.join("table.f0")).unwrap();
    let header = read_index_header(&mut file);
    let data_bytes = header.bucket_bytes - CHAIN_BYTES;
    assert_eq!(
        stats.index_buckets as usize,
        header.length.div_ceil(data_bytes)
    );
    match stats.index_bucket_offset as usize {
        0 => {}
        offset => {
            assert_eq!(stats.index_buckets, 1);
            assert!(offset == CHAIN_BYTES || offset == CHAIN_BYTES + data_bytes / 2);
            assert!(header.length <= data_bytes / 2);
        }
    }
    let mut visited = HashSet::new();
    let mut next = stats.first_index_bucket;
    for _ in 0..stats.index_buckets {
        assert!((0..stats.buckets).contains(&next) && visited.insert(next));
        file.seek(SeekFrom::Start(
            bucket_position(next, header.bucket_bytes) + 4,
        ))
        .unwrap();
        let mut pointer = [0; 4];
        file.read_exact(&mut pointer).unwrap();
        next = i64::from(i32::from_be_bytes(pointer));
    }
    assert_eq!(next, -1, "index chain must end after its stated count");
}

fn row_value(row: usize) -> RecordValue {
    let bytes = (0..BLOCK_BYTES)
        .map(|column| ((row + column * 13) % 251) as u8)
        .collect();
    let block = ndarray::ArrayD::from_shape_vec(vec![BLOCK_BYTES], bytes).unwrap();
    RecordValue::new(vec![
        RecordField::new("NAME", Value::Scalar(ScalarValue::String(row.to_string()))),
        RecordField::new("BLOCK", Value::Array(ArrayValue::UInt8(block))),
    ])
}

fn write_fixture(path: &Path, rows: usize, endian: EndianFormat) {
    let schema = TableSchema::new(vec![
        ColumnSchema::scalar("NAME", PrimitiveType::String),
        ColumnSchema::array_fixed("BLOCK", PrimitiveType::UInt8, vec![BLOCK_BYTES])
            .with_options(ColumnOptions {
                direct: true,
                undefined: false,
            })
            .unwrap(),
    ])
    .unwrap();
    let mut table = Table::with_schema(schema);
    for row in 0..rows {
        table.add_row(row_value(row)).unwrap();
    }
    // 32 rows of a 12-byte string reference and the 20-byte fixed array.
    table
        .save(
            TableOptions::new(path)
                .with_data_manager(DataManagerKind::StandardStMan)
                .with_casacore_default_ssm(true)
                .with_endian_format(endian),
        )
        .unwrap();
}

fn set_legacy_index_header(path: &Path, stats: &SsmStatistics) {
    assert_eq!(stats.index_bucket_offset, CHAIN_BYTES as i64);
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(path.join("table.f0"))
        .unwrap();
    let header = read_index_header(&mut file);
    file.seek(SeekFrom::Start(header.offset_position)).unwrap();
    file.write_all(&[0; 4]).unwrap();
    file.seek(SeekFrom::Start(bucket_position(
        stats.first_index_bucket,
        header.bucket_bytes,
    )))
    .unwrap();
    file.write_all(&[0; 4]).unwrap(); // The old check number, leaving next == -1.
}

#[test]
fn casacore_replaces_one_bucket_and_chained_standard_stman_indexes() {
    if !casa_test_support::casacore_oracle_available() {
        return;
    }
    for endian in [EndianFormat::BigEndian, EndianFormat::LittleEndian] {
        // 64 data buckets make a 886-byte native index, between half and
        // one bucket. 300 keep multiple index buckets even if casacore
        // rewrites the row numbers with the smaller version 1 encoding.
        for (data_buckets, index_buckets, legacy) in [(64, 1, false), (300, 4, false), (1, 1, true)]
        {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("ssm");
            let rows = data_buckets * ROWS_PER_BUCKET;
            write_fixture(&path, rows, endian);
            let mut written = TableOracle::ssm_statistics(&path).expect("initial index");
            if legacy {
                set_legacy_index_header(&path, &written);
                written = TableOracle::ssm_statistics(&path).expect("legacy index");
            }
            let mut file = File::open(path.join("table.f0")).unwrap();
            let header = read_index_header(&mut file);
            assert_eq!(header.bucket_bytes, BUCKET_BYTES);
            assert_eq!(written.index_bucket_offset, 0);
            assert_eq!(written.index_buckets, index_buckets);
            if legacy {
                let position = bucket_position(written.first_index_bucket, header.bucket_bytes);
                file.seek(SeekFrom::Start(position)).unwrap();
                let mut chain = [0; CHAIN_BYTES];
                file.read_exact(&mut chain).unwrap();
                assert_eq!(chain, [0, 0, 0, 0, 255, 255, 255, 255]);
            } else if index_buckets == 1 {
                let bucket_data = BUCKET_BYTES - CHAIN_BYTES;
                assert!((bucket_data / 2 + 1..=bucket_data).contains(&header.length));
            }
            assert_chain(&path, &written);

            let appended = ROWS_PER_BUCKET + 1;
            TableOracle::append_ssm_index_rows(&path, appended as u32)
                .expect("casacore appends and reads all cells after reopening");
            let rewritten = TableOracle::ssm_statistics(&path).expect("rewritten index");
            if !legacy {
                assert_eq!(rewritten.index_bucket_offset, 0);
                assert_eq!(rewritten.index_buckets == 1, index_buckets == 1);
            }
            assert_chain(&path, &rewritten);

            let at = format!("{endian:?}, {data_buckets} data buckets, legacy={legacy}");
            let table =
                Table::open(TableOptions::new(&path)).expect("native reopens casacore update");
            assert_eq!(table.row_count(), rows + appended, "{at}");
            for row in 0..table.row_count() {
                let expected = row_value(row);
                let actual = table.row_accessor().row(row).unwrap();
                for column in ["NAME", "BLOCK"] {
                    assert_eq!(
                        actual.get(column),
                        expected.get(column),
                        "{at}, {column} row {row}"
                    );
                }
            }
        }
    }
}
