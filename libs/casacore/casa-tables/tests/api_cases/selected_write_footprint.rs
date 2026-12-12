// SPDX-License-Identifier: LGPL-3.0-or-later
//! Temporary heap used to persist already-staged selected array cells.

use std::time::Instant;

use casa_core::{ArrayValue, PrimitiveType, RecordField, RecordValue, Value};
use casa_tables::{ColumnSchema, DataManagerKind, Table, TableOptions, TableSchema};
use ndarray::{ArrayD, IxDyn, ShapeBuilder};

use super::memory_harness::{alone, peak_temporary_heap};

#[test]
fn sparse_standard_array_writes_do_not_duplicate_the_pending_payload() {
    if !alone() {
        return;
    }

    const ROWS: usize = 128;
    const SHAPE: [usize; 2] = [2, 4096];
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("arrays.table");
    let schema = TableSchema::new(vec![ColumnSchema::array_variable(
        "DATA",
        PrimitiveType::Float32,
        Some(2),
    )])
    .unwrap();
    let cell = |value| {
        Value::Array(ArrayValue::Float32(ArrayD::from_elem(
            IxDyn(&SHAPE).f(),
            value,
        )))
    };
    {
        let mut table = Table::with_schema(schema);
        for row in 0..ROWS {
            table
                .add_row(RecordValue::new(vec![RecordField::new(
                    "DATA",
                    cell(row as f32),
                )]))
                .unwrap();
        }
        table
            .save(TableOptions::new(&path).with_data_manager(DataManagerKind::StandardStMan))
            .unwrap();
    }

    let mut table = Table::open(TableOptions::new(&path)).unwrap();
    let rows: Vec<_> = (0..ROWS).step_by(2).collect();
    {
        let mut writer = table.row_accessor_mut().prepare(&["DATA"]).unwrap();
        for &row in &rows {
            writer.seek(row).unwrap();
            writer.set_value_at(0, cell(-1.0 - row as f32)).unwrap();
        }
        writer.flush().unwrap();
    }
    let started = Instant::now();
    let peak = peak_temporary_heap(|| {
        table
            .prepare_patch()
            .expect("row-stable patch")
            .save_selected_rows(&["DATA"], &rows)
            .unwrap();
    });
    let pending_bytes = rows.len() * SHAPE.iter().product::<usize>() * size_of::<f32>();
    eprintln!(
        "sparse StandardStMan save held {peak} temporary bytes over {pending_bytes} pending bytes in {:?}",
        started.elapsed()
    );
    // The index, selected offsets and serialization of one cell fit comfortably
    // below the cost of a second copy of the selected payload.
    assert!(peak < pending_bytes / 4);

    let reopened = Table::open(TableOptions::new(&path)).unwrap();
    let column = reopened.column_accessor("DATA").unwrap();
    for row in 0..ROWS {
        let expected = if row % 2 == 0 {
            -1.0 - row as f32
        } else {
            row as f32
        };
        assert_eq!(column.get(row).unwrap(), Some(&cell(expected)));
    }
}
