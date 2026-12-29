// SPDX-License-Identifier: LGPL-3.0-or-later
//! Streamed scalar construction sources write the same StandardStMan and
//! IncrementalStMan files as the same values held in memory.
//!
//! A streamed source of the column's type is encoded a block of cells at a
//! time; an in-memory source goes cell by cell through each manager's value
//! encoder. The two must agree byte for byte, in either byte order, with
//! undefined cells and across block and bucket boundaries.

use std::collections::HashMap;
use std::fs;
use std::path::Path;

use casa_core::{PrimitiveType, ScalarValue, Value};
use casa_tables::{
    ColumnBinding, ColumnOverrides, ColumnSchema, DataManagerKind, EndianFormat,
    StreamedScalarType, StreamingScalarColumnWriter, Table, TableOptions, TableSchema,
};

/// More rows than three of the IncrementalStMan writer's encoding blocks.
const ROWS: usize = 3 * 4096 + 123;

struct Column {
    name: &'static str,
    primitive: PrimitiveType,
    streamed: StreamedScalarType,
    value: fn(usize) -> Option<ScalarValue>,
}

const COLUMNS: [Column; 5] = [
    Column {
        name: "ANTENNA1",
        primitive: PrimitiveType::Int32,
        streamed: StreamedScalarType::Int32,
        value: |row| Some(ScalarValue::Int32((row % 43) as i32 - 7)),
    },
    Column {
        name: "FLAG_ROW",
        primitive: PrimitiveType::Bool,
        streamed: StreamedScalarType::Bool,
        value: |row| (row % 13 != 0).then_some(ScalarValue::Bool(row % 3 == 0)),
    },
    Column {
        name: "GAIN",
        primitive: PrimitiveType::Float32,
        streamed: StreamedScalarType::Float32,
        value: |row| (row % 17 != 5).then_some(ScalarValue::Float32((row / 7) as f32 * -0.25)),
    },
    Column {
        name: "SCAN_NUMBER",
        primitive: PrimitiveType::Int32,
        streamed: StreamedScalarType::Int32,
        value: |row| Some(ScalarValue::Int32((row / 351) as i32)),
    },
    Column {
        name: "TIME",
        primitive: PrimitiveType::Float64,
        streamed: StreamedScalarType::Float64,
        value: |row| (row % 1000 != 999).then_some(ScalarValue::Float64(4.0e9 + (row / 50) as f64)),
    },
];

fn save(
    path: &Path,
    columns: &[&Column],
    rows: usize,
    manager: DataManagerKind,
    endian: EndianFormat,
    streamed: bool,
) {
    let schema = TableSchema::new(
        columns
            .iter()
            .map(|column| ColumnSchema::scalar(column.name, column.primitive))
            .collect(),
    )
    .expect("schema");
    let mut table = Table::with_schema(schema);
    fs::create_dir_all(path).expect("table directory");
    let mut overrides = ColumnOverrides::for_row_count(rows);
    let mut bindings = HashMap::new();
    for column in columns {
        if streamed {
            let mut writer = StreamingScalarColumnWriter::create(
                path.join(format!(".{}.scalar.tmp", column.name)),
                rows,
                column.streamed,
            )
            .expect("construction source");
            for row in 0..rows {
                writer.push((column.value)(row)).expect("push");
            }
            overrides.insert_streamed_scalar(column.name, writer.finish().expect("finish"));
        } else {
            // In-memory overrides need every cell; an undefined streamed
            // cell is stored as zero.
            let zero = match column.streamed {
                StreamedScalarType::Bool => ScalarValue::Bool(false),
                StreamedScalarType::Int32 => ScalarValue::Int32(0),
                StreamedScalarType::Float32 => ScalarValue::Float32(0.0),
                StreamedScalarType::Float64 => ScalarValue::Float64(0.0),
            };
            let values = (0..rows)
                .map(|row| Some(Value::Scalar((column.value)(row).unwrap_or(zero.clone()))))
                .collect();
            overrides.insert_values(column.name, values);
        }
        bindings.insert(
            column.name.to_string(),
            ColumnBinding {
                data_manager: manager,
                tile_shape: None,
            },
        );
    }
    table
        .prepare_write()
        .save_with_column_overrides(
            TableOptions::new(path)
                .with_data_manager(manager)
                .with_endian_format(endian),
            &bindings,
            &overrides,
        )
        .expect("save");
    for column in columns {
        let _ = fs::remove_file(path.join(format!(".{}.scalar.tmp", column.name)));
    }
}

/// Every file of a table, by name.
fn files(path: &Path) -> Vec<(String, Vec<u8>)> {
    let mut files = fs::read_dir(path)
        .expect("table directory")
        .map(|entry| entry.expect("entry").path())
        .filter(|path| path.is_file())
        .map(|file| {
            let name = file.file_name().unwrap().to_string_lossy().into_owned();
            (name, fs::read(&file).expect("read file"))
        })
        .collect::<Vec<_>>();
    files.sort();
    files
}

/// Save `columns` of `rows` rows from in-memory values and from streamed
/// sources under `root`, in `manager` and both byte orders, and assert that
/// the two write the same files and the streamed table reads back its
/// defined values.
fn assert_streamed_writes_in_memory_files(
    root: &Path,
    columns: &[&Column],
    rows: usize,
    manager: DataManagerKind,
) {
    for endian in [EndianFormat::LittleEndian, EndianFormat::BigEndian] {
        let names = columns.iter().map(|column| column.name).collect::<Vec<_>>();
        let case = format!("{manager:?}-{endian:?}-{}-{rows}", names.join("-"));
        let in_memory = root.join(format!("{case}-values"));
        let streamed = root.join(format!("{case}-streamed"));
        save(&in_memory, columns, rows, manager, endian, false);
        save(&streamed, columns, rows, manager, endian, true);
        let expected = files(&in_memory);
        assert!(
            expected.iter().any(|(name, _)| name.starts_with("table.f")),
            "{case}: no data file in {expected:?}",
            expected = expected.iter().map(|(name, _)| name).collect::<Vec<_>>()
        );
        assert!(files(&streamed) == expected, "{case}: files differ");

        let reopened = Table::open(TableOptions::new(&streamed)).expect("reopen");
        for column in columns {
            let stored = reopened
                .column_accessor(column.name)
                .and_then(|cells| cells.scalar_cells_owned())
                .expect("read column");
            assert_eq!(stored.len(), rows);
            for (row, stored) in stored.into_iter().enumerate() {
                if let Some(expected) = (column.value)(row) {
                    assert_eq!(stored, Some(expected), "{case} {} row {row}", column.name);
                }
            }
        }
    }
}

#[test]
fn streamed_sources_write_the_files_of_in_memory_values() {
    let root = tempfile::tempdir().expect("tempdir");
    let columns = COLUMNS.iter().collect::<Vec<_>>();
    for manager in [
        DataManagerKind::StandardStMan,
        DataManagerKind::IncrementalStMan,
    ] {
        assert_streamed_writes_in_memory_files(root.path(), &columns, ROWS, manager);
    }
}

/// A StandardStMan bucket of one column holds several encoding blocks, which
/// the writer fills a block at a time: a Bool bucket of 262,144 rows ends
/// inside its fourth block, and Float32 and Int32 buckets of 8,192 rows hold
/// two blocks each, the last bucket one partial block.
#[test]
fn streamed_sources_fill_standard_buckets_a_block_at_a_time() {
    let root = tempfile::tempdir().expect("tempdir");
    let column = |name: &str| {
        COLUMNS
            .iter()
            .find(|column| column.name == name)
            .expect("column")
    };
    for (name, rows) in [
        ("FLAG_ROW", 3 * 4096 + 123),
        ("GAIN", 20_000),
        ("ANTENNA1", 20_000),
    ] {
        assert_streamed_writes_in_memory_files(
            root.path(),
            &[column(name)],
            rows,
            DataManagerKind::StandardStMan,
        );
    }
}

#[test]
fn required_incremental_columns_expand_runs_without_a_row_sized_scratch_vector() {
    use super::memory_harness::{alone, peak_temporary_heap};
    use casa_tables::RequiredScalarColumnValues as Values;

    if !alone() {
        return;
    }
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("metadata");
    let rows = 131_073;
    save(
        &path,
        &COLUMNS.iter().collect::<Vec<_>>(),
        rows,
        DataManagerKind::IncrementalStMan,
        EndianFormat::BigEndian,
        true,
    );
    let table = Table::open(TableOptions::new(&path)).unwrap();
    // Keep the result alive so the bound measures only scratch space.
    let mut columns = HashMap::new();
    let peak = peak_temporary_heap(|| {
        columns = table
            .required_scalar_columns_owned(&["TIME", "SCAN_NUMBER", "FLAG_ROW", "GAIN"])
            .unwrap();
    });
    assert!(
        peak < rows * size_of::<usize>(),
        "temporary heap {peak} could hold an index for every row"
    );
    let (Values::Float64(times), Values::Int32(scans), Values::Bool(flags), Values::Float32(gains)) = (
        &columns["TIME"],
        &columns["SCAN_NUMBER"],
        &columns["FLAG_ROW"],
        &columns["GAIN"],
    ) else {
        panic!("wrong required column types");
    };
    for row in 0..rows {
        assert_eq!(
            times[row],
            if row % 1000 == 999 {
                0.0
            } else {
                4.0e9 + (row / 50) as f64
            }
        );
        assert_eq!(scans[row], (row / 351) as i32);
        assert_eq!(flags[row], row % 13 != 0 && row % 3 == 0);
        assert_eq!(
            gains[row],
            if row % 17 == 5 {
                0.0
            } else {
                (row / 7) as f32 * -0.25
            }
        );
    }

    // Cross several buckets and revisit one of them in caller order.
    let rows = [rows - 1, 999, 0, 351, 999, 5];
    let selected = table
        .required_scalar_columns_owned_for_rows(&["GAIN", "TIME"], &rows)
        .unwrap();
    assert_eq!(
        selected["TIME"],
        Values::Float64(rows.map(|i| times[i]).to_vec())
    );
    assert_eq!(
        selected["GAIN"],
        Values::Float32(rows.map(|i| gains[i]).to_vec())
    );
}

#[test]
fn scattered_standard_scalars_need_only_one_data_bucket_at_a_time() {
    use super::memory_harness::{alone, peak_temporary_heap};
    use casa_tables::RequiredScalarColumnValues as Values;

    if !alone() {
        return;
    }
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("metadata");
    save(
        &path,
        &COLUMNS.iter().collect::<Vec<_>>(),
        ROWS,
        DataManagerKind::StandardStMan,
        EndianFormat::BigEndian,
        true,
    );
    let table = Table::open(TableOptions::new(&path)).unwrap();
    let rows = [4095, 9, 8, 999, 9, 5];
    let mut columns = HashMap::new();
    let peak = peak_temporary_heap(|| {
        columns = table
            .required_scalar_columns_owned_for_rows(
                &["TIME", "FLAG_ROW", "ANTENNA1", "GAIN"],
                &rows,
            )
            .unwrap();
    });
    // This writer uses 32 KiB buckets. Changing buckets must release the
    // previous bytes before allocating the next one.
    assert!(
        peak < 2 * 32 * 1024,
        "temporary heap {peak} holds two buckets"
    );
    assert_eq!(columns["ANTENNA1"], Values::Int32(vec![3, 2, 1, 3, 2, -2]));
    assert_eq!(
        columns["FLAG_ROW"],
        Values::Bool(vec![false, true, false, true, true, false])
    );
    assert_eq!(
        columns["TIME"],
        Values::Float64(vec![4.0e9 + 81.0, 4.0e9, 4.0e9, 0.0, 4.0e9, 4.0e9])
    );
    assert_eq!(
        columns["GAIN"],
        Values::Float32(vec![-146.25, -0.25, -0.25, -35.5, -0.25, 0.0])
    );
}
