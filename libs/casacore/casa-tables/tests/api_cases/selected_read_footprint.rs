// SPDX-License-Identifier: LGPL-3.0-or-later
//! Process-isolated allocation checks for materializing indirect cells and
//! for the published footprint of typed selected reads.

use super::memory_harness::{alone, peak_temporary_heap};
use casa_core::{ArrayValue, PrimitiveType, RecordField, RecordValue, Value};
use casa_tables::{
    ColumnBinding, ColumnOptions, ColumnSchema, DataManagerKind, SelectedArray2DCellsMut,
    SelectedReadFootprint, Table, TableOptions, TableSchema,
};
use ndarray::{ArrayD, ArrayView3, IxDyn, ShapeBuilder};

const ROWS: usize = 256;
const CORRELATIONS: usize = 2;
const CHANNELS: usize = 4096;
const SELECTED_ROWS: usize = 32;

/// How the wide column is declared, which decides how a manager stores it.
#[derive(Debug, Clone, Copy)]
enum CellShape {
    /// Fixed shape stored inline (casacore `ColumnDesc::Direct`).
    Direct,
    /// Fixed shape stored in the manager's indirect array file.
    Fixed,
    /// Variable shape, as CASA declares visibility columns.
    Variable,
}

/// A table of `ROWS` wide `[CORRELATIONS, CHANNELS]` cells.
fn wide_table(shape: CellShape) -> Table {
    let fixed =
        || ColumnSchema::array_fixed("DATA", PrimitiveType::Float32, vec![CORRELATIONS, CHANNELS]);
    let column = match shape {
        CellShape::Direct => fixed()
            .with_options(ColumnOptions {
                direct: true,
                undefined: false,
            })
            .expect("direct fixed-shape column"),
        CellShape::Fixed => fixed(),
        CellShape::Variable => {
            ColumnSchema::array_variable("DATA", PrimitiveType::Float32, Some(2))
        }
    };
    let schema = TableSchema::new(vec![column]).expect("schema");
    let mut table = Table::with_schema(schema);
    for row in 0..ROWS {
        // All 2^21 samples are distinct exact f32 integers, including the final row.
        let start = row * CORRELATIONS * CHANNELS;
        let values = (start..start + CORRELATIONS * CHANNELS)
            .map(|index| index as f32)
            .collect();
        table
            .add_row(RecordValue::new(vec![RecordField::new(
                "DATA",
                Value::Array(ArrayValue::Float32(
                    ArrayD::from_shape_vec(IxDyn(&[CORRELATIONS, CHANNELS]).f(), values)
                        .expect("cell"),
                )),
            )]))
            .expect("row");
    }
    table
}

fn sample(row: usize, channel: usize, correlation: usize) -> f32 {
    ((row * CHANNELS + channel) * CORRELATIONS + correlation) as f32
}

fn check_row_channel_values(values: &[f32], rows: &[usize], first: usize, count: usize) {
    assert_eq!(values.len(), rows.len() * count * CORRELATIONS);
    let block = ArrayView3::from_shape((rows.len(), count, CORRELATIONS), values).unwrap();
    for ((slot, offset, correlation), &value) in block.indexed_iter() {
        assert_eq!(value, sample(rows[slot], first + offset, correlation));
    }
}

/// Peak temporary heap of a one-channel read of `selected_rows` from the
/// table saved at `path`, and that column's published footprint.
fn measure_narrow_read(
    path: &std::path::Path,
    selected_rows: &[usize],
) -> (usize, SelectedReadFootprint) {
    let reopened = Table::open(TableOptions::new(path)).expect("open");
    let footprint = reopened.selected_channel_read_footprint("DATA");
    let column = reopened.column_accessor("DATA").expect("DATA");
    let mut values = Vec::with_capacity(SELECTED_ROWS * CORRELATIONS);
    // Warm the reader's metadata before measuring.
    column
        .fill_array_cells_2d_channel_range_typed_uncached(
            &[ROWS - 1],
            7,
            1,
            SelectedArray2DCellsMut::RowChannelFloat32(&mut values),
        )
        .expect("warm read");
    let peak = peak_temporary_heap(|| {
        column
            .fill_array_cells_2d_channel_range_typed_uncached(
                selected_rows,
                7,
                1,
                SelectedArray2DCellsMut::RowChannelFloat32(&mut values),
            )
            .expect("selected read")
            .expect("defined cells");
    });
    check_row_channel_values(&values, selected_rows, 7, 1);

    // Refill the same buffer out of order across a tile boundary. A single
    // channel cannot distinguish row-major from channel-major packing.
    let rows = [ROWS - 1, selected_rows[1], ROWS - 1];
    let shape = column
        .fill_array_cells_2d_channel_range_typed_uncached(
            &rows,
            511,
            4,
            SelectedArray2DCellsMut::RowChannelFloat32(&mut values),
        )
        .expect("refill")
        .expect("defined cells");
    assert_eq!(
        (shape.row_count, shape.channel_count, shape.axis0_count),
        (rows.len(), 4, CORRELATIONS)
    );
    check_row_channel_values(&values, &rows, 511, 4);
    (peak, footprint)
}

/// A narrow channel selection of a wide column held by a manager read cell
/// by cell holds every selected row's whole cell, and no more than the
/// footprint casa-tables publishes for it, for cells stored directly or
/// indirectly and for a contiguous or a strided selection: the rows between
/// strided ones are never staged. `TiledShapeStMan` streams the selection:
/// with `[2, 16, 1]` tiles it holds far less than one cell.
#[test]
fn narrow_selections_of_wide_cells_stay_within_the_published_footprint() {
    if !alone() {
        return;
    }
    let stored_cell_bytes = CORRELATIONS * CHANNELS * size_of::<f32>();
    let contiguous = (0..SELECTED_ROWS).collect::<Vec<_>>();
    let strided = (0..SELECTED_ROWS).map(|row| row * 8).collect::<Vec<_>>();
    let charged = SelectedReadFootprint::WholeCells
        .staging_bytes_per_row(stored_cell_bytes)
        .and_then(|per_row| per_row.checked_mul(SELECTED_ROWS))
        .and_then(|rows| {
            rows.checked_add(
                SelectedReadFootprint::WholeCells.staging_fixed_bytes(stored_cell_bytes)?,
            )
        })
        .expect("footprint");
    // A tiled manager's tile buffers lie outside the footprint; small tiles
    // keep them below its fixed allowance here.
    let small_tiles = Some(vec![CORRELATIONS, 512, 1]);
    for (manager, shape, tile_shape) in [
        (DataManagerKind::StandardStMan, CellShape::Direct, None),
        (DataManagerKind::StandardStMan, CellShape::Fixed, None),
        (DataManagerKind::StandardStMan, CellShape::Variable, None),
        (DataManagerKind::StManAipsIO, CellShape::Direct, None),
        (DataManagerKind::StManAipsIO, CellShape::Fixed, None),
        (DataManagerKind::StManAipsIO, CellShape::Variable, None),
        (
            DataManagerKind::TiledColumnStMan,
            CellShape::Fixed,
            small_tiles,
        ),
    ] {
        let directory = tempfile::tempdir().expect("temporary directory");
        let path = directory.path().join("wide.tbl");
        wide_table(shape)
            .prepare_write()
            .save_with_bindings(
                TableOptions::new(&path),
                &std::collections::HashMap::from([(
                    "DATA".to_string(),
                    ColumnBinding {
                        data_manager: manager,
                        tile_shape,
                    },
                )]),
            )
            .expect("save");
        for selected_rows in [&contiguous, &strided] {
            let (peak, footprint) = measure_narrow_read(&path, selected_rows);
            assert_eq!(footprint, SelectedReadFootprint::WholeCells, "{manager:?}");
            assert!(
                (SELECTED_ROWS * stored_cell_bytes..=charged).contains(&peak),
                "{manager:?} ({shape:?}): reading rows {:?}.. held {peak} bytes; \
                 its footprint is {charged}",
                &selected_rows[..2]
            );
        }
    }

    let directory = tempfile::tempdir().expect("temporary directory");
    let path = directory.path().join("wide.tbl");
    wide_table(CellShape::Variable)
        .prepare_write()
        .save_with_bindings(
            TableOptions::new(&path),
            &std::collections::HashMap::from([(
                "DATA".to_string(),
                ColumnBinding {
                    data_manager: DataManagerKind::TiledShapeStMan,
                    tile_shape: Some(vec![CORRELATIONS, 16, 1]),
                },
            )]),
        )
        .expect("save tiled-shape table");
    for selected_rows in [&contiguous, &strided] {
        let (peak, footprint) = measure_narrow_read(&path, selected_rows);
        assert_eq!(footprint, SelectedReadFootprint::Streamed);
        assert!(
            peak < stored_cell_bytes,
            "TiledShapeStMan held {peak} bytes for a one-channel selection"
        );
    }
    check_reference_cells(&path, stored_cell_bytes);
}

fn check_reference_cells(parent: &std::path::Path, cell_bytes: usize) {
    let table = Table::open(TableOptions::new(parent)).expect("open parent");
    let path = parent.with_file_name("reference.tbl");
    let mut mapping = (0..ROWS).rev().collect::<Vec<_>>();
    mapping[50] = 7;
    table
        .select_rows(&mapping)
        .expect("selected rows")
        .save(TableOptions::new(&path))
        .expect("save RefTable");
    let reference = Table::open(TableOptions::new(path)).expect("open RefTable");
    let column = reference.column_accessor("DATA").expect("resolve DATA");
    let rows = [50, ROWS - 1, 0, 50];
    let mut result = Vec::new();
    let peak = peak_temporary_heap(|| {
        result = column
            .array_cells_owned_uncached(&rows)
            .expect("selected cells");
    });
    assert_eq!(result.len(), rows.len());
    for (&view_row, value) in rows.iter().zip(&result) {
        let Some(ArrayValue::Float32(value)) = value else {
            panic!("expected floats");
        };
        assert_eq!(value.shape(), &[CORRELATIONS, CHANNELS]);
        for (index, &actual) in value.indexed_iter() {
            assert_eq!(actual, sample(mapping[view_row], index[1], index[0]));
        }
    }
    assert!(
        peak < (ROWS - rows.len()) * cell_bytes,
        "sparse RefTable read held {peak} temporary bytes, at least one unrequested parent array column"
    );
}

/// The decoded indirect column belongs to the materialized rows. Allow
/// bookkeeping and read buffers, but no second copy of the array payload.
#[test]
fn loading_rows_does_not_duplicate_the_indirect_array_payload() {
    if !alone() {
        return;
    }
    let payload = ROWS * CORRELATIONS * CHANNELS * size_of::<f32>();
    for manager in [
        DataManagerKind::StandardStMan,
        DataManagerKind::IncrementalStMan,
    ] {
        let directory = tempfile::tempdir().expect("temporary directory");
        let path = directory.path().join("wide.tbl");
        wide_table(CellShape::Variable)
            .save(TableOptions::new(&path).with_data_manager(manager))
            .expect("save");
        let table = Table::open(TableOptions::new(&path)).expect("open");
        let peak = peak_temporary_heap(|| {
            assert_eq!(table.rows().expect("rows").len(), ROWS);
        });
        assert!(
            peak < payload / 2,
            "{manager:?} held {peak} temporary bytes loading {payload} array bytes"
        );
        for (r, row) in table.rows().unwrap().iter().enumerate() {
            let Some(Value::Array(ArrayValue::Float32(data))) = row.get("DATA") else {
                panic!("missing DATA at row {r}");
            };
            assert_eq!(data.shape(), &[CORRELATIONS, CHANNELS]);
            assert_eq!(data[[1, CHANNELS - 1]], sample(r, CHANNELS - 1, 1));
        }
    }
}

/// A direct Bool column shares bytes across row boundaries. Even distant
/// rows in one bucket must fit the advertised shape-checked workspace.
#[test]
fn checked_flags_do_not_expand_the_gap_between_selected_rows() {
    use casa_tables::{LockMode, LockOptions, LockType};

    if !alone() {
        return;
    }
    // 57 cells of 4113 bits fit in a single 32 KiB bucket.
    let shape = [3, 1371];
    let flag = |row: usize, bit: usize| (row * 17 + bit * 29 + row * bit) % 37 < 16;
    let column = ColumnSchema::array_fixed("FLAG", PrimitiveType::Bool, shape.to_vec())
        .with_options(ColumnOptions {
            direct: true,
            undefined: false,
        })
        .unwrap();
    let mut table = Table::with_schema(TableSchema::new(vec![column]).unwrap());
    for row in 0..57 {
        let flags = ArrayD::from_shape_fn(IxDyn(&shape).f(), |index| {
            flag(row, index[0] + shape[0] * index[1])
        });
        table
            .add_row(RecordValue::new(vec![RecordField::new(
                "FLAG",
                Value::Array(ArrayValue::Bool(flags)),
            )]))
            .unwrap();
    }
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("flags.tbl");
    table
        .save(TableOptions::new(&path).with_data_manager(DataManagerKind::StandardStMan))
        .unwrap();
    let mut reopened = Table::open_with_lock(
        TableOptions::new(&path),
        LockOptions::new(LockMode::UserLocking),
    )
    .unwrap();
    assert!(reopened.lock(LockType::Read, 1).unwrap());
    let column = reopened.column_accessor("FLAG").unwrap();
    let workspace = column.checked_array_workspace_bytes().unwrap();
    let rows = [56, 3, 1, 3];
    let mut cells = Vec::new();
    let peak = peak_temporary_heap(|| {
        cells = column
            .read_checked_array_cells_with_shape(&rows, &shape)
            .unwrap();
    });
    assert_eq!(cells.len(), rows.len());
    for (row, cell) in rows.into_iter().zip(cells) {
        let Some(ArrayValue::Bool(flags)) = cell else {
            panic!("missing flags for row {row}");
        };
        assert_eq!(flags.shape(), shape);
        for (index, value) in flags.indexed_iter() {
            assert_eq!(*value, flag(row, index[0] + shape[0] * index[1]));
        }
    }
    reopened.unlock().unwrap();
    assert!(
        peak <= workspace,
        "{peak} temporary bytes exceed {workspace}"
    );
}

#[test]
fn rename_releases_an_unedited_scalar_cache_before_loading_rows() {
    if !alone() {
        return;
    }
    use casa_core::ScalarValue;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("scalars");
    let schema = TableSchema::new(vec![ColumnSchema::scalar("ID", PrimitiveType::Int32)]).unwrap();
    let mut table = Table::with_schema(schema);
    for id in 0..4096 {
        table
            .add_row(RecordValue::new(vec![RecordField::new(
                "ID",
                Value::Scalar(ScalarValue::Int32(id)),
            )]))
            .unwrap();
    }
    table
        .save(TableOptions::new(&path).with_data_manager(DataManagerKind::StandardStMan))
        .unwrap();

    let measure = |warm| {
        let mut table = Table::open(TableOptions::new(&path)).unwrap();
        if warm {
            table.column_accessor("ID").unwrap().scalar_cell(0).unwrap();
        }
        let peak = peak_temporary_heap(|| table.rename_column("ID", "KEY").unwrap());
        assert_eq!(
            table
                .column_accessor("KEY")
                .unwrap()
                .scalar_cell(4095)
                .unwrap(),
            &ScalarValue::Int32(4095)
        );
        peak
    };
    let cold = measure(false);
    let warm = measure(true);
    assert!(warm <= cold, "warm {warm} bytes, cold {cold} bytes");
}
