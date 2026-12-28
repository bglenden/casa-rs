// SPDX-License-Identifier: LGPL-3.0-or-later
//! Tile-order laws on tables casacore wrote (#755).
//!
//! `tests/data/tiled_tile_order/shape_mixed/{little,big}` hold the
//! `CppTableFixture::TiledShapeMixed` table of `casa-test-support` as
//! casacore 3.7.1 wrote it in each byte order: a TiledShapeStMan
//! hypercolumn `TiledMixed` defined as data \[flag, sigma, data, weight\]
//! and bound flag (Bool), data (Complex), weight, sigma (Float), so its tile
//! is data, weight, sigma, flag. `column_nodef/{little,big}` hold
//! `CppTableFixture::TiledColumnNoDef`: a TiledColumnStMan without a
//! definition, bound count (Int), flag (Bool), value (Double), amp (Float),
//! so its tile is value, amp, count, flag. Regenerate them with those
//! fixtures' writers when a fixture changes.

use std::path::{Path, PathBuf};

use casa_core::{ArrayValue, Complex32, Value};
use ndarray::ShapeBuilder;
use tempfile::tempdir;

use super::save_columns::save_single_column_tiled_column_stman;
use super::*;
use crate::{DataManagerKind, EndianFormat, SelectedArray2DCells, Table, TableOptions};

const ENDIANS: [&str; 2] = ["little", "big"];
const PATCHED_ROWS: [usize; 2] = [1, 3];
const MIXED_ROWS: usize = 4;
const MIXED_COLUMNS: [&str; 4] = ["flag", "data", "weight", "sigma"];
const NODEF_ROWS: usize = 3;
const NODEF_COLUMNS: [&str; 4] = ["count", "flag", "value", "amp"];

/// The fixture table at `name` under `tests/data/tiled_tile_order`.
fn fixture(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/data/tiled_tile_order")
        .join(name)
}

/// A writable copy in `dir` of the fixture table at `name`.
fn copy_fixture(name: &str, dir: &Path) -> PathBuf {
    let table = dir.join(format!("{}.tbl", name.replace('/', "-")));
    std::fs::create_dir_all(&table).expect("create table dir");
    for entry in std::fs::read_dir(fixture(name)).expect("fixture dir") {
        let entry = entry.expect("fixture entry");
        std::fs::copy(entry.path(), table.join(entry.file_name())).expect("copy fixture file");
    }
    table
}

/// A column-major cell of `shape` whose element `i` is `value(i)`.
fn cell<T>(shape: &[usize], value: impl Fn(usize) -> T) -> ArrayD<T> {
    let count = shape.iter().product();
    ArrayD::from_shape_vec(IxDyn(shape).f(), (0..count).map(value).collect()).expect("cell shape")
}

/// The shape-mixed fixture's cell of `column` in `row`; `patched` negates
/// data and inverts flag in [`PATCHED_ROWS`].
fn mixed_cell(column: &str, row: usize, patched: bool) -> ArrayValue {
    let shape: &[usize] = if row < 2 { &[2, 3] } else { &[3, 2] };
    let changed = patched && PATCHED_ROWS.contains(&row);
    let r = row as f32;
    match column {
        "data" => ArrayValue::Complex32(cell(shape, |i| {
            let value = Complex32::new(10.0 * r + i as f32, -(i as f32));
            if changed { -value } else { value }
        })),
        "weight" => ArrayValue::Float32(cell(shape, |i| 0.5 * (r + 1.0) + i as f32)),
        "sigma" => ArrayValue::Float32(cell(shape, |i| 100.0 + 10.0 * r + i as f32)),
        "flag" => ArrayValue::Bool(cell(shape, |i| ((i + row) % 2 == 1) != changed)),
        other => panic!("no shape-mixed column {other}"),
    }
}

/// The no-definition fixture's cell of `column` in `row`.
fn nodef_cell(column: &str, row: usize) -> ArrayValue {
    let shape = [2, 3];
    match column {
        "count" => ArrayValue::Int32(cell(&shape, |i| (1000 * row + i) as i32)),
        "flag" => ArrayValue::Bool(cell(&shape, |i| i % 3 == row)),
        "value" => ArrayValue::Float64(cell(&shape, |i| 0.25 + row as f64 + 10.0 * i as f64)),
        "amp" => ArrayValue::Float32(cell(&shape, |i| -1.5 * (i as f32 + 1.0) - row as f32)),
        other => panic!("no column {other}"),
    }
}

/// Every cell of `columns` in `rows` rows of the table at `table_path` is
/// `expected`'s, read lazily and in a whole-table load.
fn assert_cells(
    table_path: &Path,
    rows: usize,
    columns: &[&str],
    expected: impl Fn(&str, usize) -> ArrayValue,
) {
    let table = Table::open(TableOptions::new(table_path)).expect("open table");
    assert_eq!(table.row_count(), rows);
    for &column in columns {
        let cells = table.column_accessor(column).expect("column");
        let selection = [rows - 1, 0, rows - 1, 0];
        assert_eq!(
            cells
                .array_cells_owned_uncached(&selection)
                .expect("complete selected cells"),
            selection.map(|row| Some(expected(column, row))),
            "mixed cube selection for {column}"
        );
        for row in 0..rows {
            assert_eq!(
                cells.array_cell(row).expect("lazy cell"),
                &expected(column, row),
                "{column} row {row}"
            );
        }
    }
    let whole = Table::open(TableOptions::new(table_path)).expect("open table");
    for (row, record) in whole.rows().expect("all rows").iter().enumerate() {
        for &column in columns {
            assert_eq!(
                record.get(column),
                Some(&Value::Array(expected(column, row))),
                "whole-table {column} row {row}"
            );
        }
    }
}

/// #755: casacore lays a TiledShapeStMan tile out over the definition's
/// data columns by descending pixel size, Bool last and ties in descending
/// definition position, and a TiledColumnStMan without a definition the
/// same way over its bound columns.
#[test]
fn mixed_size_columns_read_as_casacore_lays_them_out() {
    for endian in ENDIANS {
        assert_cells(
            &fixture(&format!("shape_mixed/{endian}")),
            MIXED_ROWS,
            &MIXED_COLUMNS,
            |column, row| mixed_cell(column, row, false),
        );
        assert_cells(
            &fixture(&format!("column_nodef/{endian}")),
            NODEF_ROWS,
            &NODEF_COLUMNS,
            nodef_cell,
        );
    }
}

/// The typed channel-range reads take the same layout: Complex cells by
/// copy, Bool cells by the decode callback.
#[test]
fn typed_reads_of_mixed_size_columns_take_casacores_layout() {
    for endian in ENDIANS {
        let table = Table::open(TableOptions::new(fixture(&format!("shape_mixed/{endian}"))))
            .expect("open table");
        // Rows 0 and 1 have [2, 3] cells; channels 1 and 2 of axis 1, packed
        // [channel][row][axis0], at column-major index axis0 + 2·channel.
        let cells = || {
            (1..3).flat_map(|channel| {
                (0..2).flat_map(move |row| (0..2).map(move |axis0| (row, axis0 + 2 * channel)))
            })
        };
        let read = |column: &str| {
            table
                .column_accessor(column)
                .expect("column")
                .array_cells_2d_channel_range_typed_uncached(&[0, 1], 1, 2)
                .expect("typed read")
                .expect("defined cells")
        };
        let SelectedArray2DCells::Complex32(data) = read("data") else {
            panic!("{endian}: data reads as Complex32");
        };
        let expected = cells()
            .map(|(row, i)| Complex32::new(10.0 * row as f32 + i as f32, -(i as f32)))
            .collect::<Vec<_>>();
        assert_eq!(data.values(), expected, "{endian} data");
        let SelectedArray2DCells::Bool(flag) = read("flag") else {
            panic!("{endian}: flag reads as Bool");
        };
        let expected = cells()
            .map(|(row, i)| (i + row) % 2 == 1)
            .collect::<Vec<_>>();
        assert_eq!(flag.values(), expected, "{endian} flag");
    }
}

/// Patching two of a hypercolumn's mixed-size columns in place writes
/// their bytes where casacore laid them out and no other column's, and
/// leaves the header as casacore wrote it.
#[test]
fn patching_mixed_size_columns_leaves_the_others_untouched() {
    let dir = tempdir().expect("tempdir");
    for endian in ENDIANS {
        let name = format!("shape_mixed/{endian}");
        let table_path = copy_fixture(&name, dir.path());
        let mut table = Table::open(TableOptions::new(&table_path)).expect("open table");
        let mut row = table
            .row_accessor_mut()
            .prepare(&["data", "flag"])
            .expect("prepare data and flag");
        for patched_row in PATCHED_ROWS {
            row.seek(patched_row).expect("seek row");
            row.set_value_at(0, Value::Array(mixed_cell("data", patched_row, true)))
                .expect("set data");
            row.set_value_at(1, Value::Array(mixed_cell("flag", patched_row, true)))
                .expect("set flag");
        }
        row.flush().expect("flush rows");
        drop(row);
        table
            .prepare_patch()
            .expect("row-stable patch")
            .save_selected_rows(&["data", "flag"], &PATCHED_ROWS)
            .expect("patch rows in place");
        drop(table);
        assert_cells(&table_path, MIXED_ROWS, &MIXED_COLUMNS, |column, row| {
            mixed_cell(column, row, true)
        });
        assert_eq!(
            std::fs::read(table_path.join("table.f0")).expect("patched header"),
            std::fs::read(fixture(&name).join("table.f0")).expect("fixture header"),
            "{endian}: the header is as casacore wrote it"
        );
    }
}

/// casa-rs's writer lays a TiledColumnStMan tile out as casacore does:
/// rewriting casacore's no-definition table with its tile shape gives
/// casacore's tiles byte for byte, and the rewrite reads back.
#[test]
fn casa_rs_writes_casacores_tiles_byte_for_byte() {
    let dir = tempdir().expect("tempdir");
    for (endian, format) in [
        ("little", EndianFormat::LittleEndian),
        ("big", EndianFormat::BigEndian),
    ] {
        let source = fixture(&format!("column_nodef/{endian}"));
        let table = Table::open(TableOptions::new(&source)).expect("open table");
        let rewritten = dir.path().join(format!("rewritten-{endian}.tbl"));
        table
            .save(
                TableOptions::new(&rewritten)
                    .with_data_manager(DataManagerKind::TiledColumnStMan)
                    .with_tile_shape(vec![2, 3, 2])
                    .with_endian_format(format),
            )
            .expect("rewrite the table");
        assert_cells(&rewritten, NODEF_ROWS, &NODEF_COLUMNS, nodef_cell);
        assert_eq!(
            std::fs::read(rewritten.join("table.f0_TSM0")).expect("rewritten tiles"),
            std::fs::read(source.join("table.f0_TSM0")).expect("casacore's tiles"),
            "{endian}: casa-rs's tiles are casacore's"
        );
    }
}

/// A manager casa-rs writes with no rows is casacore's: it lists every
/// bound column's type, and its hypercube is the cell shape with an empty
/// row axis, which a first row extends (#764 review). One earlier casa-rs
/// wrote with no types and no hypercube still reads while it has no rows;
/// on a table with rows it is refused, whole-table and lazily.
#[test]
fn an_empty_tiled_manager_is_casacores() {
    let dir = tempdir().expect("tempdir");
    let mut table =
        Table::open(TableOptions::new(fixture("column_nodef/little"))).expect("open table");
    let empty = dir.path().join("empty.tbl");
    table.remove_rows(&[0, 1, 2]).expect("remove every row");
    let save = |table: &mut Table, path: &Path| {
        table
            .save(
                TableOptions::new(path)
                    .with_data_manager(DataManagerKind::TiledColumnStMan)
                    .with_tile_shape(vec![2, 3, 2]),
            )
            .expect("save the table");
    };
    save(&mut table, &empty);
    let (variant, header) = read_tiled_header(&empty.join("table.f0")).expect("empty header");
    assert_eq!(header.col_data_types.len(), NODEF_COLUMNS.len());
    assert_eq!(header.nrdim, 3);
    let [cube] = header.cubes.as_slice() else {
        panic!("one hypercube, found {}", header.cubes.len());
    };
    assert_eq!(cube.cube_shape, [2, 3, 0]);
    assert_eq!(cube.tile_shape, [2, 3, 2]);
    assert!(matches!(
        variant,
        TiledVariant::Column { ref default_tile_shape } if default_tile_shape == &[2, 3, 2]
    ));

    // The single-column writer makes the same hypercube.
    let single = dir.path().join("single.tbl");
    std::fs::create_dir_all(&single).expect("single-column table dir");
    let count = ColumnDescContents {
        class_name: String::new(),
        col_name: "count".to_string(),
        comment: String::new(),
        data_manager_type: "TiledColumnStMan".to_string(),
        data_manager_group: "count".to_string(),
        data_type: CasacoreDataType::TpInt,
        option: 5,
        nrdim: 2,
        shape: vec![2, 3],
        max_length: 0,
        scalar_default: Default::default(),
        keywords: RecordValue::default(),
        is_array: true,
        primitive_type: Some(PrimitiveType::Int32),
    };
    save_single_column_tiled_column_stman(
        &single,
        0,
        &count,
        &[],
        false,
        Some(&[2, 3, 2]),
        "count",
    )
    .expect("save one empty column");
    let (_, one) = read_tiled_header(&single.join("table.f0")).expect("single-column header");
    assert_eq!(one.nrdim, 3);
    assert_eq!(one.col_data_types, [CasacoreDataType::TpInt]);
    let [one_cube] = one.cubes.as_slice() else {
        panic!("one single-column hypercube, found {}", one.cubes.len());
    };
    assert_eq!(
        (&one_cube.cube_shape, &one_cube.tile_shape),
        (&cube.cube_shape, &cube.tile_shape)
    );

    let mut table = Table::open(TableOptions::new(&empty)).expect("open the empty table");
    assert_eq!(table.row_count(), 0);
    let first = RecordValue::new(
        NODEF_COLUMNS
            .iter()
            .map(|&column| RecordField::new(column, Value::Array(nodef_cell(column, 0))))
            .collect(),
    );
    table.add_row(first).expect("add a first row");
    let extended = dir.path().join("extended.tbl");
    save(&mut table, &extended);
    assert_cells(&extended, 1, &NODEF_COLUMNS, nodef_cell);

    // The form earlier casa-rs wrote: no column types and no hypercube.
    let legacy = TiledStManHeader {
        col_data_types: Vec::new(),
        cubes: Vec::new(),
        nrdim: 0,
        files: Vec::new(),
        ..header
    };
    let column = TiledVariant::Column {
        default_tile_shape: Vec::new(),
    };
    write_tiled_header(&empty.join("table.f0"), &column, &legacy).expect("write a legacy header");
    assert_eq!(
        Table::open(TableOptions::new(&empty))
            .expect("open a legacy empty table")
            .rows()
            .expect("no rows")
            .len(),
        0
    );

    // On a table of three rows, claiming them or not, it is refused.
    for nrrow in [0, NODEF_ROWS as u64] {
        let rows = copy_fixture("column_nodef/little", dir.path());
        let malformed = TiledStManHeader {
            nrrow,
            ..legacy.clone()
        };
        write_tiled_header(&rows.join("table.f0"), &column, &malformed)
            .expect("write a legacy header over rows");
        let table = Table::open(TableOptions::new(&rows)).expect("open lazily");
        let lazy = table.column_accessor("count").expect("column");
        assert!(
            lazy.array_cell(0).is_err(),
            "header rows {nrrow}: lazy read"
        );
        let whole = Table::open(TableOptions::new(&rows));
        assert!(
            whole.and_then(|table| table.rows().map(|_| ())).is_err(),
            "header rows {nrrow}: whole-table read"
        );
    }
}

fn assert_tile0_f32_at(path: &Path, offset: usize, big_endian: bool, expected: f32) {
    let bytes = std::fs::read(path.join("table.f0_TSM0")).expect("read tile payload");
    let raw: [u8; 4] = bytes[offset..offset + 4]
        .try_into()
        .expect("four bytes at float offset");
    let actual = if big_endian {
        f32::from_be_bytes(raw)
    } else {
        f32::from_le_bytes(raw)
    };
    assert_eq!(actual, expected, "tile0 f32 at offset {offset}");
}

#[test]
fn rewriting_mixed_table_keeps_hypercolumn_and_casacore_tile_order() {
    use crate::storage::table_control::{read_table_dat, write_table_dat};
    use casa_core::RecordValue;

    let dir = tempdir().expect("tempdir");
    for source_endian in ENDIANS {
        let source = copy_fixture(&format!("shape_mixed/{source_endian}"), dir.path());
        let opened = Table::open(TableOptions::new(&source)).expect("open shape_mixed fixture");

        for format in [EndianFormat::LittleEndian, EndianFormat::BigEndian] {
            let big_endian = format == EndianFormat::BigEndian;

            let direct = dir
                .path()
                .join(format!("direct-{source_endian}-{format:?}"));
            opened
                .save(
                    TableOptions::new(&direct)
                        .with_data_manager(DataManagerKind::TiledShapeStMan)
                        .with_tile_shape(vec![2, 3, 2])
                        .with_endian_format(format),
                )
                .expect("direct save");

            let memory = dir
                .path()
                .join(format!("memory-{source_endian}-{format:?}"));
            opened
                .to_memory()
                .expect("to_memory")
                .save(
                    TableOptions::new(&memory)
                        .with_data_manager(DataManagerKind::TiledShapeStMan)
                        .with_tile_shape(vec![2, 3, 2])
                        .with_endian_format(format),
                )
                .expect("to_memory save");

            let ssm_path = dir.path().join(format!("ssm-{source_endian}-{format:?}"));
            opened
                .save(
                    TableOptions::new(&ssm_path)
                        .with_data_manager(DataManagerKind::StandardStMan)
                        .with_endian_format(format),
                )
                .expect("SSM save");
            let roundtrip = dir
                .path()
                .join(format!("roundtrip-{source_endian}-{format:?}"));
            Table::open(TableOptions::new(&ssm_path))
                .expect("open SSM")
                .save(
                    TableOptions::new(&roundtrip)
                        .with_data_manager(DataManagerKind::TiledShapeStMan)
                        .with_tile_shape(vec![2, 3, 2])
                        .with_endian_format(format),
                )
                .expect("roundtrip save");

            for rewritten in [&direct, &memory, &roundtrip] {
                let dat = read_table_dat(&rewritten.join("table.dat")).expect("read table.dat");
                assert!(
                    dat.table_desc
                        .private_keywords
                        .get("Hypercolumn_TiledMixed")
                        .is_some(),
                    "missing Hypercolumn_TiledMixed in {}",
                    rewritten.display()
                );
                assert!(
                    dat.table_desc
                        .columns
                        .iter()
                        .all(|col| col.data_manager_group == "TiledMixed")
                );
                let (_, header) = read_tiled_header(&rewritten.join("table.f0")).expect("header");
                assert_eq!(header.hypercolumn_name, "TiledMixed");
                assert_eq!(
                    header.col_data_types,
                    [
                        CasacoreDataType::TpBool,
                        CasacoreDataType::TpComplex,
                        CasacoreDataType::TpFloat,
                        CasacoreDataType::TpFloat,
                    ]
                );
                // weight[0] = 0.5 immediately follows the 12 Complex32 pixels (96 bytes).
                assert_tile0_f32_at(rewritten, 96, big_endian, 0.5);
                assert_cells(rewritten, MIXED_ROWS, &MIXED_COLUMNS, |c, r| {
                    mixed_cell(c, r, false)
                });
            }
        }
    }

    // Contrasting control: clear private_keywords on a StandardStMan copy so source
    // cells stay intact while resaving under TiledShapeStMan reverts to binding order
    // (putting sigma before weight).
    let stripped_src = copy_fixture("shape_mixed/little", &dir.path().join("stripped"));
    let stripped_ssm = dir.path().join("stripped-ssm");
    Table::open(TableOptions::new(&stripped_src))
        .expect("open stripped")
        .save(TableOptions::new(&stripped_ssm).with_data_manager(DataManagerKind::StandardStMan))
        .expect("save stripped ssm");
    let mut dat = read_table_dat(&stripped_ssm.join("table.dat")).expect("read ssm table.dat");
    dat.table_desc.private_keywords = RecordValue::default();
    write_table_dat(&stripped_ssm.join("table.dat"), &dat).expect("write stripped ssm table.dat");
    let stripped_out = dir.path().join("stripped-rewritten");
    Table::open(TableOptions::new(&stripped_ssm))
        .expect("open stripped ssm")
        .save(
            TableOptions::new(&stripped_out)
                .with_data_manager(DataManagerKind::TiledShapeStMan)
                .with_tile_shape(vec![2, 3, 2]),
        )
        .expect("save stripped tiled");
    let (_, header) = read_tiled_header(&stripped_out.join("table.f0")).expect("stripped header");
    assert_eq!(header.hypercolumn_name, "flag");
    // Without Hypercolumn_TiledMixed, binding order [flag, data, weight, sigma] reverses ties -> sigma[0] = 100.0 at 96.
    assert_tile0_f32_at(&stripped_out, 96, false, 100.0);
    assert_cells(&stripped_out, MIXED_ROWS, &MIXED_COLUMNS, |c, r| {
        mixed_cell(c, r, false)
    });
}

#[derive(Clone, Copy)]
enum RustCoordVariant {
    Column,
    Shape,
    Cell,
    Data,
}

fn hypercolumn_coord_keywords(ndim: u32, has_time: bool, has_id: bool) -> casa_core::RecordValue {
    use casa_core::{RecordField, RecordValue, ScalarValue};

    let coords = if has_time {
        vec!["pol".to_string(), "freq".to_string(), "time".to_string()]
    } else {
        vec!["pol".to_string(), "freq".to_string()]
    };
    let mut fields = vec![
        RecordField::new("ndim", Value::Scalar(ScalarValue::UInt32(ndim))),
        RecordField::new(
            "data",
            Value::Array(ArrayValue::from_string_vec(vec!["data".to_string()])),
        ),
        RecordField::new("coord", Value::Array(ArrayValue::from_string_vec(coords))),
    ];
    if has_id {
        fields.push(RecordField::new(
            "id",
            Value::Array(ArrayValue::from_string_vec(vec!["id".to_string()])),
        ));
    }
    RecordValue::new(vec![RecordField::new(
        "TiledCoord",
        Value::Record(RecordValue::new(fields)),
    )])
}

fn coord_hypercube_values(
    pol: &[i32],
    freq: Option<&[f64]>,
    time: Option<&[f64]>,
    id: Option<i32>,
) -> casa_core::RecordValue {
    use casa_core::{RecordField, RecordValue, ScalarValue};

    let mut fields = vec![RecordField::new(
        "pol",
        Value::Array(ArrayValue::from_i32_vec(pol.to_vec())),
    )];
    if let Some(freq) = freq {
        fields.push(RecordField::new(
            "freq",
            Value::Array(ArrayValue::from_f64_vec(freq.to_vec())),
        ));
    }
    if let Some(time) = time {
        fields.push(RecordField::new(
            "time",
            Value::Array(ArrayValue::from_f64_vec(time.to_vec())),
        ));
    }
    if let Some(id) = id {
        fields.push(RecordField::new(
            "id",
            Value::Scalar(ScalarValue::Int32(id)),
        ));
    }
    RecordValue::new(fields)
}

fn rust_coord_variant_and_cubes(kind: RustCoordVariant) -> (TiledVariant, Vec<TsmCubeInfo>) {
    use casa_core::RecordValue;

    match kind {
        RustCoordVariant::Column => (
            TiledVariant::Column {
                default_tile_shape: vec![2, 2, 2],
            },
            vec![TsmCubeInfo {
                values: coord_hypercube_values(
                    &[10, 11],
                    Some(&[100.5, 101.5]),
                    Some(&[5000.0, 5001.5]),
                    None,
                ),
                extensible: true,
                cube_shape: vec![2, 2, 2],
                tile_shape: vec![2, 2, 2],
                file_seq_nr: 0,
                file_offset: 0,
            }],
        ),
        RustCoordVariant::Shape => (
            TiledVariant::Shape {
                default_tile_shape: vec![2, 2, 1],
                nr_used_row_map: 3,
                row_map: vec![0, 1, 2],
                cube_map: vec![1, 0, 2],
                pos_map: vec![0, 0, 0],
            },
            vec![
                TsmCubeInfo {
                    values: RecordValue::default(),
                    extensible: false,
                    cube_shape: vec![0, 0, 0],
                    tile_shape: vec![2, 2, 1],
                    file_seq_nr: -1,
                    file_offset: 0,
                },
                TsmCubeInfo {
                    values: coord_hypercube_values(
                        &[10, 11],
                        Some(&[100.5, 101.5]),
                        Some(&[5000.0]),
                        None,
                    ),
                    extensible: true,
                    cube_shape: vec![2, 2, 1],
                    tile_shape: vec![2, 2, 1],
                    file_seq_nr: 0,
                    file_offset: 0,
                },
                TsmCubeInfo {
                    // Intentionally omit `freq` on cube 2 to cover undefined coord cells.
                    values: coord_hypercube_values(&[20, 21], None, Some(&[5003.0]), None),
                    extensible: true,
                    cube_shape: vec![2, 2, 1],
                    tile_shape: vec![2, 2, 1],
                    file_seq_nr: 0,
                    file_offset: 16,
                },
            ],
        ),
        RustCoordVariant::Cell => (
            TiledVariant::Cell {
                default_tile_shape: vec![2, 2],
            },
            vec![
                TsmCubeInfo {
                    values: coord_hypercube_values(&[10, 11], Some(&[100.5, 101.5]), None, None),
                    extensible: false,
                    cube_shape: vec![2, 2],
                    tile_shape: vec![2, 2],
                    file_seq_nr: 0,
                    file_offset: 0,
                },
                TsmCubeInfo {
                    values: coord_hypercube_values(&[20, 21], Some(&[200.5, 201.5]), None, None),
                    extensible: false,
                    cube_shape: vec![2, 2],
                    tile_shape: vec![2, 2],
                    file_seq_nr: 0,
                    file_offset: 16,
                },
            ],
        ),
        RustCoordVariant::Data => (
            TiledVariant::Data {
                nrrow_last: 2,
                row_map: vec![0, 1],
                cube_map: vec![0, 1],
                pos_map: vec![0, 0],
            },
            vec![
                TsmCubeInfo {
                    values: coord_hypercube_values(
                        &[10, 11],
                        Some(&[100.5, 101.5]),
                        Some(&[5000.0]),
                        Some(10),
                    ),
                    extensible: true,
                    cube_shape: vec![2, 2, 1],
                    tile_shape: vec![2, 2, 1],
                    file_seq_nr: 0,
                    file_offset: 0,
                },
                TsmCubeInfo {
                    values: coord_hypercube_values(
                        &[20, 21],
                        Some(&[200.5, 201.5]),
                        Some(&[5001.5]),
                        Some(20),
                    ),
                    extensible: true,
                    cube_shape: vec![2, 2, 1],
                    tile_shape: vec![2, 2, 1],
                    file_seq_nr: 0,
                    file_offset: 16,
                },
            ],
        ),
    }
}

fn write_rust_coord_fixture(path: &Path, kind: RustCoordVariant, big_endian: bool) {
    use std::collections::HashMap;

    use crate::schema::{ColumnSchema, TableSchema};
    use crate::storage::TABLE_INFO_FILE;
    use crate::storage::table_control::{TableDatContents, write_table_dat};
    use casa_core::{PrimitiveType, RecordField, RecordValue};

    std::fs::create_dir_all(path).expect("create table dir");
    let has_time = !matches!(kind, RustCoordVariant::Cell);
    let has_id = matches!(kind, RustCoordVariant::Data);
    let is_column = matches!(kind, RustCoordVariant::Column);
    let ndim = if matches!(kind, RustCoordVariant::Cell) {
        2
    } else {
        3
    };
    let nrrow = match kind {
        RustCoordVariant::Column | RustCoordVariant::Data | RustCoordVariant::Cell => 2u64,
        RustCoordVariant::Shape => 3u64, // row 1 is unmapped -> undefined cell test
    };

    let mut cols = vec![
        if is_column {
            ColumnSchema::array_fixed("data", PrimitiveType::Float32, vec![2, 2])
        } else {
            ColumnSchema::array_variable("data", PrimitiveType::Float32, Some(2))
        },
        if is_column {
            ColumnSchema::array_fixed("pol", PrimitiveType::Int32, vec![2])
        } else {
            ColumnSchema::array_variable("pol", PrimitiveType::Int32, Some(1))
        },
        if is_column {
            ColumnSchema::array_fixed("freq", PrimitiveType::Float64, vec![2])
        } else {
            ColumnSchema::array_variable("freq", PrimitiveType::Float64, Some(1))
        },
    ];
    let mut col_types = vec![
        CasacoreDataType::TpFloat,
        CasacoreDataType::TpInt,
        CasacoreDataType::TpDouble,
    ];
    if has_time {
        cols.push(ColumnSchema::scalar("time", PrimitiveType::Float64));
        col_types.push(CasacoreDataType::TpDouble);
    }
    if has_id {
        cols.push(ColumnSchema::scalar("id", PrimitiveType::Int32));
        col_types.push(CasacoreDataType::TpInt);
    }
    let schema = TableSchema::new(cols).expect("schema");
    let dm_type_name = match kind {
        RustCoordVariant::Column => "TiledColumnStMan",
        RustCoordVariant::Shape => "TiledShapeStMan",
        RustCoordVariant::Cell => "TiledCellStMan",
        RustCoordVariant::Data => "TiledDataStMan",
    };

    let mut table_dat = TableDatContents::from_snapshot(
        &schema,
        &RecordValue::default(),
        &HashMap::new(),
        nrrow,
        dm_type_name,
        &[],
        big_endian,
    );
    for col in &mut table_dat.table_desc.columns {
        col.data_manager_group = "TiledCoord".to_string();
    }
    let hc_record = hypercolumn_coord_keywords(ndim, has_time, has_id);
    if let Some(Value::Record(def)) = hc_record.get("TiledCoord") {
        table_dat.table_desc.private_keywords = RecordValue::new(vec![RecordField::new(
            "Hypercolumn_TiledCoord",
            Value::Record(def.clone()),
        )]);
    }
    write_table_dat(&path.join("table.dat"), &table_dat).expect("write table.dat");
    std::fs::write(path.join(TABLE_INFO_FILE), "").expect("write table.info");

    let mut payload = Vec::new();
    let push_f32 = |buf: &mut Vec<u8>, value: f32| {
        if big_endian {
            buf.extend_from_slice(&value.to_be_bytes());
        } else {
            buf.extend_from_slice(&value.to_le_bytes());
        }
    };
    for v in 0..8 {
        push_f32(&mut payload, v as f32 + 1.0);
    }
    std::fs::write(path.join("table.f0_TSM0"), &payload).expect("write tile payload");

    let (variant, cubes) = rust_coord_variant_and_cubes(kind);

    let header = TiledStManHeader {
        big_endian,
        seq_nr: 0,
        nrrow,
        col_data_types: col_types,
        hypercolumn_name: "TiledCoord".to_string(),
        max_cache_size: 0,
        nrdim: ndim,
        files: vec![Some(TsmFileInfo {
            seq_nr: 0,
            length: payload.len() as i64,
        })],
        cubes,
    };
    write_tiled_header(&path.join("table.f0"), &variant, &header).expect("write tiled header");
}

#[test]
fn coordinate_columns_read_across_all_tiled_variants_and_byte_orders() {
    use crate::{RequiredScalarColumnValues, SelectedArray1DCells};
    use casa_core::ScalarValue;

    let dir = tempdir().expect("tempdir");
    for (idx, &kind) in [
        RustCoordVariant::Column,
        RustCoordVariant::Shape,
        RustCoordVariant::Cell,
        RustCoordVariant::Data,
    ]
    .iter()
    .enumerate()
    {
        for big_endian in [false, true] {
            let table_path = dir.path().join(format!("coord-{idx}-{big_endian}"));
            write_rust_coord_fixture(&table_path, kind, big_endian);

            let whole = Table::open(TableOptions::new(&table_path)).expect("open whole");
            let rows = whole.rows().expect("Table::rows");
            let lazy = Table::open(TableOptions::new(&table_path)).expect("open lazy");
            let pol_col = lazy.column_accessor("pol").expect("pol");
            let freq_col = lazy.column_accessor("freq").expect("freq");

            match kind {
                RustCoordVariant::Column => {
                    assert_eq!(rows.len(), 2);
                    assert_eq!(
                        pol_col
                            .array_cells_owned_uncached(&[1, 0])
                            .expect("pol batch"),
                        vec![
                            Some(ArrayValue::from_i32_vec(vec![10, 11])),
                            Some(ArrayValue::from_i32_vec(vec![10, 11])),
                        ]
                    );
                    let SelectedArray1DCells::Float64(block) = freq_col
                        .array_cells_1d_typed_uncached(&[0, 1])
                        .expect("freq 1d")
                    else {
                        panic!("expected Float64 1D");
                    };
                    assert_eq!(block.values(), &[100.5, 101.5, 100.5, 101.5]);
                    assert_eq!(
                        freq_col.array_shapes_uncached(&[0, 1]).expect("shapes"),
                        vec![Some(vec![2]), Some(vec![2])]
                    );
                }
                RustCoordVariant::Shape => {
                    assert_eq!(rows.len(), 3);
                    assert_eq!(
                        rows[0].get("pol"),
                        Some(&Value::Array(ArrayValue::from_i32_vec(vec![10, 11])))
                    );
                    assert!(rows[1].get("pol").is_none());
                    assert!(rows[2].get("freq").is_none());
                    assert_eq!(
                        freq_col
                            .array_cells_owned_uncached(&[0, 1, 2])
                            .expect("freq batch"),
                        vec![
                            Some(ArrayValue::from_f64_vec(vec![100.5, 101.5])),
                            None,
                            None
                        ]
                    );
                    assert_eq!(
                        freq_col.array_shapes_uncached(&[0, 1, 2]).expect("shapes"),
                        vec![Some(vec![2]), None, None]
                    );
                    assert_eq!(
                        pol_col
                            .array_shapes_uncached(&[0, 1, 2])
                            .expect("pol shapes"),
                        vec![Some(vec![2]), None, Some(vec![2])]
                    );
                    let time_col = lazy.column_accessor("time").expect("time");
                    assert_eq!(
                        time_col.scalar_cells_owned().expect("time cells"),
                        vec![
                            Some(ScalarValue::Float64(5000.0)),
                            None,
                            Some(ScalarValue::Float64(5003.0)),
                        ]
                    );
                }
                RustCoordVariant::Cell => {
                    assert_eq!(rows.len(), 2);
                    assert_eq!(
                        pol_col.array_cell(1).expect("cell pol"),
                        &ArrayValue::from_i32_vec(vec![20, 21])
                    );
                    let SelectedArray1DCells::Float64(block) = freq_col
                        .array_cells_1d_typed_uncached(&[0, 1])
                        .expect("freq 1d")
                    else {
                        panic!("expected Float64 1D");
                    };
                    assert_eq!(block.values(), &[100.5, 101.5, 200.5, 201.5]);
                }
                RustCoordVariant::Data => {
                    assert_eq!(rows.len(), 2);
                    assert_eq!(
                        rows[0].get("id"),
                        Some(&Value::Scalar(ScalarValue::Int32(10)))
                    );
                    assert_eq!(
                        rows[1].get("id"),
                        Some(&Value::Scalar(ScalarValue::Int32(20)))
                    );
                    let time_col = lazy.column_accessor("time").expect("time");
                    assert_eq!(
                        time_col
                            .scalar_cells_owned_for_rows(&[1, 0])
                            .expect("time rows"),
                        vec![
                            Some(ScalarValue::Float64(5001.5)),
                            Some(ScalarValue::Float64(5000.0)),
                        ]
                    );
                    let required = lazy
                        .required_scalar_columns_owned(&["id", "time"])
                        .expect("required");
                    assert_eq!(
                        required.get("id"),
                        Some(&RequiredScalarColumnValues::Int32(vec![10, 20]))
                    );
                    assert_eq!(
                        required.get("time"),
                        Some(&RequiredScalarColumnValues::Float64(vec![5000.0, 5001.5]))
                    );
                }
            }
        }
    }
}
