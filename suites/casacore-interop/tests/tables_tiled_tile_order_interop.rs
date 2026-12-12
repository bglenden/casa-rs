// SPDX-License-Identifier: LGPL-3.0-or-later
#![cfg(feature = "cpp-interop-tests")]
//! Tile-order interop for TiledShapeStMan, TiledCellStMan and
//! TiledColumnStMan (#755).
//!
//! casacore lays a tile out over a hypercolumn's data columns by
//! descending pixel size, Bool last and ties in descending position in the
//! hypercolumn definition or, without one, in binding order. Each fixture
//! binds columns of mixed sizes in an order that is not the tile's: CR,
//! casa-rs reads what C++ wrote; RC, C++ reads what casa-rs patched in place
//! or rewrote.

use std::path::{Path, PathBuf};

use casa_core::{ArrayValue, Complex32, ScalarValue, Value};
use casa_tables::{
    DataManagerKind, EndianFormat, RequiredScalarColumnValues, SelectedArray1DCells, Table,
    TableOptions,
};
use casa_test_support::{CppTableFixture, TableOracle, casacore_oracle_available};
use ndarray::{ArrayD, IxDyn, ShapeBuilder};

const PATCHED_ROWS: [usize; 2] = [1, 3];
const MIXED_ROWS: usize = 4;
const MIXED_COLUMNS: [&str; 4] = ["flag", "data", "weight", "sigma"];
const NODEF_ROWS: usize = 3;
const NODEF_COLUMNS: [&str; 4] = ["count", "flag", "value", "amp"];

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

fn cpp_table(dir: &Path, writer: CppTableFixture) -> PathBuf {
    let path = dir.join(format!("{writer:?}.tbl"));
    TableOracle::table_write(writer, &path).expect("C++ writes the fixture");
    path
}

/// Every cell of `columns` in `rows` rows reads as `expected`, lazily and
/// in a whole-table load.
fn assert_cells(
    path: &Path,
    rows: usize,
    columns: &[&str],
    expected: impl Fn(&str, usize) -> ArrayValue,
) {
    let table = Table::open(TableOptions::new(path)).expect("casa-rs opens the table");
    assert_eq!(table.row_count(), rows);
    for &column in columns {
        let cells = table.column_accessor(column).expect("column");
        for row in 0..rows {
            assert_eq!(
                cells.array_cell(row).expect("lazy cell"),
                &expected(column, row),
                "{column} row {row}"
            );
        }
    }
    let whole = Table::open(TableOptions::new(path)).expect("casa-rs opens the table");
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

#[test]
fn cr_mixed_size_columns_read_as_casacore_lays_them_out() {
    if !casacore_oracle_available() {
        eprintln!("skipping: C++ casacore not available");
        return;
    }
    let dir = tempfile::tempdir().expect("tempdir");
    for writer in [
        CppTableFixture::TiledShapeMixed,
        CppTableFixture::TiledShapeMixedBigEndian,
        CppTableFixture::TiledCellMixed,
        CppTableFixture::TiledCellMixedBigEndian,
    ] {
        let path = cpp_table(dir.path(), writer);
        TableOracle::table_verify(writer, &path).expect("CC: C++ reads its own table");
        assert_cells(&path, MIXED_ROWS, &MIXED_COLUMNS, |column, row| {
            mixed_cell(column, row, false)
        });
    }
    for writer in [
        CppTableFixture::TiledColumnNoDef,
        CppTableFixture::TiledColumnNoDefBigEndian,
    ] {
        let path = cpp_table(dir.path(), writer);
        TableOracle::table_verify(writer, &path).expect("CC: C++ reads its own table");
        assert_cells(&path, NODEF_ROWS, &NODEF_COLUMNS, nodef_cell);
    }
}

/// casa-rs patches data and flag in rows 1 and 3 in place; C++ reads the
/// patched cells and every other cell unchanged.
#[test]
fn rc_casacore_reads_mixed_size_columns_casa_rs_patched() {
    if !casacore_oracle_available() {
        eprintln!("skipping: C++ casacore not available");
        return;
    }
    let dir = tempfile::tempdir().expect("tempdir");
    for writer in [
        CppTableFixture::TiledShapeMixed,
        CppTableFixture::TiledShapeMixedBigEndian,
        CppTableFixture::TiledCellMixed,
        CppTableFixture::TiledCellMixedBigEndian,
    ] {
        let path = cpp_table(dir.path(), writer);
        let mut table = Table::open(TableOptions::new(&path)).expect("casa-rs opens the table");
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
            .expect("casa-rs patches the rows in place");
        drop(table);
        TableOracle::table_verify(CppTableFixture::TiledShapeMixedPatched, &path)
            .expect("RC: C++ reads the patched cells");
        assert_cells(&path, MIXED_ROWS, &MIXED_COLUMNS, |column, row| {
            mixed_cell(column, row, true)
        });
    }
}

/// casa-rs rewrites each C++ table under the same manager in each byte
/// order; C++ reads every cell of the rewrite.
#[test]
fn rc_casacore_reads_mixed_size_columns_casa_rs_wrote() {
    if !casacore_oracle_available() {
        eprintln!("skipping: C++ casacore not available");
        return;
    }
    let dir = tempfile::tempdir().expect("tempdir");
    let cases = [
        (
            CppTableFixture::TiledShapeMixed,
            DataManagerKind::TiledShapeStMan,
            vec![2, 3, 2],
        ),
        (
            CppTableFixture::TiledCellMixed,
            DataManagerKind::TiledCellStMan,
            vec![2, 2],
        ),
        (
            CppTableFixture::TiledColumnNoDef,
            DataManagerKind::TiledColumnStMan,
            vec![2, 3, 2],
        ),
    ];
    for (writer, manager, tile_shape) in cases {
        let source = cpp_table(dir.path(), writer);
        let table = Table::open(TableOptions::new(&source)).expect("casa-rs opens the table");
        for format in [EndianFormat::LittleEndian, EndianFormat::BigEndian] {
            let rewritten = dir
                .path()
                .join(format!("{writer:?}-{format:?}-rewritten.tbl"));
            table
                .save(
                    TableOptions::new(&rewritten)
                        .with_data_manager(manager)
                        .with_tile_shape(tile_shape.clone())
                        .with_endian_format(format),
                )
                .expect("casa-rs rewrites the table");
            TableOracle::table_verify(writer, &rewritten)
                .unwrap_or_else(|error| panic!("RC {writer:?} {format:?}: {error}"));
        }
    }
}

/// #764 review: an empty TiledColumnStMan is casacore's either way. CR:
/// casa-rs opens casacore's empty table and reads the first row C++ then
/// adds. RC: casa-rs empties the C++ table and rewrites it in each byte
/// order; C++ opens it with each column's shape and its one empty
/// hypercube, and adds the first row, which casa-rs reads back.
#[test]
fn an_empty_tiled_column_manager_is_casacores_both_ways() {
    if !casacore_oracle_available() {
        eprintln!("skipping: C++ casacore not available");
        return;
    }
    let dir = tempfile::tempdir().expect("tempdir");
    let cases = [
        (
            CppTableFixture::TiledColumnNoDefEmpty,
            EndianFormat::LittleEndian,
        ),
        (
            CppTableFixture::TiledColumnNoDefEmptyBigEndian,
            EndianFormat::BigEndian,
        ),
    ];
    let source = cpp_table(dir.path(), CppTableFixture::TiledColumnNoDef);
    for (empty, format) in cases {
        let cpp = cpp_table(dir.path(), empty);
        let table = Table::open(TableOptions::new(&cpp)).expect("CR: casa-rs opens it");
        assert_eq!(table.row_count(), 0);
        assert!(table.rows().expect("CR: no rows").is_empty());
        drop(table);
        TableOracle::table_verify(empty, &cpp).expect("CC: C++ adds the first row");
        assert_cells(&cpp, 1, &NODEF_COLUMNS, nodef_cell);

        let mut table = Table::open(TableOptions::new(&source)).expect("casa-rs opens the table");
        table.remove_rows(&[0, 1, 2]).expect("remove every row");
        let rewritten = dir.path().join(format!("empty-{format:?}.tbl"));
        table
            .save(
                TableOptions::new(&rewritten)
                    .with_data_manager(DataManagerKind::TiledColumnStMan)
                    .with_tile_shape(vec![2, 3, 2])
                    .with_endian_format(format),
            )
            .expect("casa-rs writes the empty table");
        TableOracle::table_verify(empty, &rewritten)
            .unwrap_or_else(|error| panic!("RC {format:?}: {error}"));
        assert_cells(&rewritten, 1, &NODEF_COLUMNS, nodef_cell);
    }
}

#[derive(Clone, Copy)]
enum CoordFixtureKind {
    Column,
    Shape,
    Cell,
    Data,
}

struct CoordFixtureCase {
    fixture: CppTableFixture,
    kind: CoordFixtureKind,
    rows: usize,
    has_time: bool,
    has_id: bool,
    freq_groups: &'static [&'static [usize]],
}

fn coord_data_shape(kind: CoordFixtureKind, row: usize) -> Vec<usize> {
    match kind {
        CoordFixtureKind::Column => vec![2, 3],
        CoordFixtureKind::Shape | CoordFixtureKind::Data => {
            if row < 2 {
                vec![2, 3]
            } else {
                vec![3, 2]
            }
        }
        CoordFixtureKind::Cell => match row {
            0 => vec![2, 3],
            1 => vec![3, 2],
            _ => vec![2, 4],
        },
    }
}

fn coord_expected_pol(kind: CoordFixtureKind, row: usize) -> Vec<i32> {
    let base = match kind {
        CoordFixtureKind::Column => 10,
        CoordFixtureKind::Shape | CoordFixtureKind::Data => {
            if row < 2 {
                10
            } else {
                20
            }
        }
        CoordFixtureKind::Cell => ((row + 1) * 10) as i32,
    };
    let len = coord_data_shape(kind, row)[0];
    (0..len).map(|i| base + i as i32).collect()
}

fn coord_expected_freq(kind: CoordFixtureKind, row: usize) -> Vec<f64> {
    let base = match kind {
        CoordFixtureKind::Column => 100.0,
        CoordFixtureKind::Shape | CoordFixtureKind::Data => {
            if row < 2 {
                100.0
            } else {
                200.0
            }
        }
        CoordFixtureKind::Cell => ((row + 1) * 100) as f64,
    };
    let len = coord_data_shape(kind, row)[1];
    (0..len).map(|i| base + 0.5 + i as f64).collect()
}

fn coord_expected_data(kind: CoordFixtureKind, row: usize) -> ArrayValue {
    let shape = coord_data_shape(kind, row);
    ArrayValue::Float32(cell(&shape, |i| 100.0 * row as f32 + i as f32))
}

fn verify_coord_fixture(dir: &Path, case: &CoordFixtureCase) {
    let path = cpp_table(dir, case.fixture);
    TableOracle::table_verify(case.fixture, &path)
        .unwrap_or_else(|error| panic!("CC {:?}: {error}", case.fixture));

    let whole = Table::open(TableOptions::new(&path)).expect("open for whole rows");
    let rows = whole.rows().expect("Table::rows");
    assert_eq!(rows.len(), case.rows);
    for (r, record) in rows.iter().enumerate() {
        assert_eq!(
            record.get("data"),
            Some(&Value::Array(coord_expected_data(case.kind, r)))
        );
        assert_eq!(
            record.get("pol"),
            Some(&Value::Array(ArrayValue::from_i32_vec(coord_expected_pol(
                case.kind, r
            ))))
        );
        assert_eq!(
            record.get("freq"),
            Some(&Value::Array(ArrayValue::from_f64_vec(
                coord_expected_freq(case.kind, r)
            )))
        );
        if case.has_time {
            assert_eq!(
                record.get("time"),
                Some(&Value::Scalar(ScalarValue::Float64(
                    5000.0 + 1.5 * r as f64
                )))
            );
        }
        if case.has_id {
            let expected_id = if r < 2 { 10 } else { 20 };
            assert_eq!(
                record.get("id"),
                Some(&Value::Scalar(ScalarValue::Int32(expected_id)))
            );
        }
    }

    let lazy = Table::open(TableOptions::new(&path)).expect("open lazy table");
    let data_col = lazy.column_accessor("data").expect("data col");
    let pol_col = lazy.column_accessor("pol").expect("pol col");
    let freq_col = lazy.column_accessor("freq").expect("freq col");
    let all_rows: Vec<usize> = (0..case.rows).collect();
    for &r in &all_rows {
        assert_eq!(
            data_col.array_cell(r).expect("lazy data cell"),
            &coord_expected_data(case.kind, r)
        );
        assert_eq!(
            pol_col.array_cell(r).expect("lazy pol cell"),
            &ArrayValue::from_i32_vec(coord_expected_pol(case.kind, r))
        );
        assert_eq!(
            freq_col.array_cell(r).expect("lazy freq cell"),
            &ArrayValue::from_f64_vec(coord_expected_freq(case.kind, r))
        );
    }

    let sample_rows = [case.rows - 1, 0, case.rows - 1];
    let pol_batch = pol_col
        .array_cells_owned_uncached(&sample_rows)
        .expect("pol array_cells_owned_uncached");
    let freq_batch = freq_col
        .array_cells_owned_uncached(&sample_rows)
        .expect("freq array_cells_owned_uncached");
    for (idx, &r) in sample_rows.iter().enumerate() {
        assert_eq!(
            pol_batch[idx],
            Some(ArrayValue::from_i32_vec(coord_expected_pol(case.kind, r)))
        );
        assert_eq!(
            freq_batch[idx],
            Some(ArrayValue::from_f64_vec(coord_expected_freq(case.kind, r)))
        );
    }

    let pol_shapes = pol_col
        .array_shapes_uncached(&all_rows)
        .expect("pol array_shapes_uncached");
    let freq_shapes = freq_col
        .array_shapes_uncached(&all_rows)
        .expect("freq array_shapes_uncached");
    for &r in &all_rows {
        let shape = coord_data_shape(case.kind, r);
        assert_eq!(pol_shapes[r], Some(vec![shape[0]]));
        assert_eq!(freq_shapes[r], Some(vec![shape[1]]));
    }

    for &group in case.freq_groups {
        let typed = freq_col
            .array_cells_1d_typed_uncached(group)
            .expect("freq array_cells_1d_typed_uncached");
        let SelectedArray1DCells::Float64(block) = typed else {
            panic!("expected Float64 1-D cells for freq");
        };
        let expected_axis0 = coord_expected_freq(case.kind, group[0]).len();
        assert_eq!(block.row_count(), group.len());
        assert_eq!(block.axis0_count(), expected_axis0);
        let expected_vals: Vec<f64> = group
            .iter()
            .flat_map(|&r| coord_expected_freq(case.kind, r))
            .collect();
        assert_eq!(block.values(), expected_vals.as_slice());
    }

    if case.has_time {
        let time_col = lazy.column_accessor("time").expect("time col");
        let expected_times: Vec<Option<ScalarValue>> = (0..case.rows)
            .map(|r| Some(ScalarValue::Float64(5000.0 + 1.5 * r as f64)))
            .collect();
        for r in 0..case.rows {
            assert_eq!(
                time_col.get(r).expect("time get"),
                Some(&Value::Scalar(ScalarValue::Float64(
                    5000.0 + 1.5 * r as f64
                )))
            );
        }
        assert_eq!(
            time_col
                .scalar_cells_owned()
                .expect("time scalar_cells_owned"),
            expected_times
        );
        assert_eq!(
            time_col
                .scalar_cells_owned_for_rows(&[3, 0, 2])
                .expect("time scalar_cells_owned_for_rows"),
            vec![
                expected_times[3].clone(),
                expected_times[0].clone(),
                expected_times[2].clone(),
            ]
        );
        let req_cols = if case.has_id {
            &["time", "id"][..]
        } else {
            &["time"][..]
        };
        let required = lazy
            .required_scalar_columns_owned(req_cols)
            .expect("required_scalar_columns_owned");
        let expected_req_times: Vec<f64> =
            (0..case.rows).map(|r| 5000.0 + 1.5 * r as f64).collect();
        assert_eq!(
            required.get("time"),
            Some(&RequiredScalarColumnValues::Float64(expected_req_times))
        );
        if case.has_id {
            let id_col = lazy.column_accessor("id").expect("id col");
            assert_eq!(
                id_col.scalar_cells_owned().expect("id scalar_cells_owned"),
                vec![
                    Some(ScalarValue::Int32(10)),
                    Some(ScalarValue::Int32(10)),
                    Some(ScalarValue::Int32(20)),
                    Some(ScalarValue::Int32(20)),
                ]
            );
            assert_eq!(
                required.get("id"),
                Some(&RequiredScalarColumnValues::Int32(vec![10, 10, 20, 20]))
            );
        }
    }
}

/// Issue #768: casa-rs reads hypercube-resident vector and scalar coordinate
/// columns (and id columns on TiledDataStMan) across all four tiled storage
/// managers and both byte orders.
#[test]
fn cr_coordinate_columns_read_across_all_tiled_managers_and_byte_orders() {
    if !casacore_oracle_available() {
        eprintln!("skipping: C++ casacore not available");
        return;
    }
    let dir = tempfile::tempdir().expect("tempdir");
    let cases = [
        CoordFixtureCase {
            fixture: CppTableFixture::TiledColumnCoord,
            kind: CoordFixtureKind::Column,
            rows: 4,
            has_time: true,
            has_id: false,
            freq_groups: &[&[0, 1, 2, 3]],
        },
        CoordFixtureCase {
            fixture: CppTableFixture::TiledColumnCoordBigEndian,
            kind: CoordFixtureKind::Column,
            rows: 4,
            has_time: true,
            has_id: false,
            freq_groups: &[&[0, 1, 2, 3]],
        },
        CoordFixtureCase {
            fixture: CppTableFixture::TiledShapeCoord,
            kind: CoordFixtureKind::Shape,
            rows: 4,
            has_time: true,
            has_id: false,
            freq_groups: &[&[0, 1], &[2, 3]],
        },
        CoordFixtureCase {
            fixture: CppTableFixture::TiledShapeCoordBigEndian,
            kind: CoordFixtureKind::Shape,
            rows: 4,
            has_time: true,
            has_id: false,
            freq_groups: &[&[0, 1], &[2, 3]],
        },
        CoordFixtureCase {
            fixture: CppTableFixture::TiledCellCoord,
            kind: CoordFixtureKind::Cell,
            rows: 3,
            has_time: false,
            has_id: false,
            freq_groups: &[&[0], &[1], &[2]],
        },
        CoordFixtureCase {
            fixture: CppTableFixture::TiledCellCoordBigEndian,
            kind: CoordFixtureKind::Cell,
            rows: 3,
            has_time: false,
            has_id: false,
            freq_groups: &[&[0], &[1], &[2]],
        },
        CoordFixtureCase {
            fixture: CppTableFixture::TiledDataCoord,
            kind: CoordFixtureKind::Data,
            rows: 4,
            has_time: true,
            has_id: true,
            freq_groups: &[&[0, 1], &[2, 3]],
        },
        CoordFixtureCase {
            fixture: CppTableFixture::TiledDataCoordBigEndian,
            kind: CoordFixtureKind::Data,
            rows: 4,
            has_time: true,
            has_id: true,
            freq_groups: &[&[0, 1], &[2, 3]],
        },
    ];
    for case in &cases {
        verify_coord_fixture(dir.path(), case);
    }
}

fn assert_weight_precedes_sigma_in_tile0(path: &Path, offset: usize, big_endian: bool) {
    let bytes = std::fs::read(path.join("table.f0_TSM0")).expect("read tile payload");
    let raw: [u8; 4] = bytes[offset..offset + 4]
        .try_into()
        .expect("four bytes at weight offset");
    let value = if big_endian {
        f32::from_be_bytes(raw)
    } else {
        f32::from_le_bytes(raw)
    };
    assert_eq!(
        value, 0.5_f32,
        "expected weight[0]=0.5 at tile0 offset {offset}, found {value}"
    );
}

/// Issue #768: rewriting a table keeps its hypercolumn definition and manager
/// name across direct save, `to_memory()?.save`, and a `StandardStMan` roundtrip,
/// preserving casacore's tile column order on disk.
#[test]
fn rc_rewrite_keeps_hypercolumn_definition_and_casacore_tile_order() {
    if !casacore_oracle_available() {
        eprintln!("skipping: C++ casacore not available");
        return;
    }
    let dir = tempfile::tempdir().expect("tempdir");
    let cases = [
        (
            CppTableFixture::TiledShapeMixed,
            CppTableFixture::TiledShapeMixedDefinition,
            DataManagerKind::TiledShapeStMan,
            vec![2, 3, 2],
            96usize,
        ),
        (
            CppTableFixture::TiledShapeMixedBigEndian,
            CppTableFixture::TiledShapeMixedDefinition,
            DataManagerKind::TiledShapeStMan,
            vec![2, 3, 2],
            96usize,
        ),
        (
            CppTableFixture::TiledCellMixed,
            CppTableFixture::TiledCellMixedDefinition,
            DataManagerKind::TiledCellStMan,
            vec![2, 2],
            32usize,
        ),
        (
            CppTableFixture::TiledCellMixedBigEndian,
            CppTableFixture::TiledCellMixedDefinition,
            DataManagerKind::TiledCellStMan,
            vec![2, 2],
            32usize,
        ),
    ];

    for (source_fixture, verifier, manager, tile_shape, weight_offset) in cases {
        let source = cpp_table(dir.path(), source_fixture);
        let opened = Table::open(TableOptions::new(&source)).expect("open C++ mixed fixture");
        for format in [EndianFormat::LittleEndian, EndianFormat::BigEndian] {
            let big_endian = format == EndianFormat::BigEndian;

            let direct = dir
                .path()
                .join(format!("{source_fixture:?}-{format:?}-direct.tbl"));
            opened
                .save(
                    TableOptions::new(&direct)
                        .with_data_manager(manager)
                        .with_tile_shape(tile_shape.clone())
                        .with_endian_format(format),
                )
                .expect("direct rewrite");
            TableOracle::table_verify(verifier, &direct)
                .unwrap_or_else(|e| panic!("direct {source_fixture:?} {format:?}: {e}"));
            assert_weight_precedes_sigma_in_tile0(&direct, weight_offset, big_endian);

            let memory = dir
                .path()
                .join(format!("{source_fixture:?}-{format:?}-memory.tbl"));
            opened
                .to_memory()
                .expect("to_memory")
                .save(
                    TableOptions::new(&memory)
                        .with_data_manager(manager)
                        .with_tile_shape(tile_shape.clone())
                        .with_endian_format(format),
                )
                .expect("memory rewrite");
            TableOracle::table_verify(verifier, &memory)
                .unwrap_or_else(|e| panic!("memory {source_fixture:?} {format:?}: {e}"));
            assert_weight_precedes_sigma_in_tile0(&memory, weight_offset, big_endian);

            let ssm_path = dir
                .path()
                .join(format!("{source_fixture:?}-{format:?}-ssm.tbl"));
            opened
                .save(
                    TableOptions::new(&ssm_path)
                        .with_data_manager(DataManagerKind::StandardStMan)
                        .with_endian_format(format),
                )
                .expect("save to StandardStMan");
            let roundtrip = dir
                .path()
                .join(format!("{source_fixture:?}-{format:?}-roundtrip.tbl"));
            Table::open(TableOptions::new(&ssm_path))
                .expect("reopen StandardStMan")
                .save(
                    TableOptions::new(&roundtrip)
                        .with_data_manager(manager)
                        .with_tile_shape(tile_shape.clone())
                        .with_endian_format(format),
                )
                .expect("resave from StandardStMan to tiled");
            TableOracle::table_verify(verifier, &roundtrip)
                .unwrap_or_else(|e| panic!("roundtrip {source_fixture:?} {format:?}: {e}"));
            assert_weight_precedes_sigma_in_tile0(&roundtrip, weight_offset, big_endian);
        }
    }
}
