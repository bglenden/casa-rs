// SPDX-License-Identifier: LGPL-3.0-or-later
//! Header-only shape probes through saved references and forwarding engines.
use super::memory_harness::{alone, peak_temporary_heap};
use casa_core::{ArrayValue, PrimitiveType, RecordField, RecordValue, Value};
use casa_tables::{ColumnSchema, DataManagerKind, Table, TableOptions, TableSchema};
use ndarray::{ArrayD, IxDyn};
use std::path::Path;

fn arrays() -> Table {
    Table::with_schema(
        TableSchema::new(vec![ColumnSchema::array_variable(
            "DATA",
            PrimitiveType::Float32,
            Some(2),
        )])
        .unwrap(),
    )
}

fn forward(path: &Path, target: &Path) {
    let mut table = arrays();
    table.bind_forward_column("DATA", target).unwrap();
    for _ in 0..2 {
        table.add_row(RecordValue::default()).unwrap();
    }
    table
        .save(TableOptions::new(path).with_data_manager(DataManagerKind::StandardStMan))
        .unwrap();
}

#[test]
fn sparse_shapes_do_not_load_an_entire_reference_map() {
    if !alone() {
        return;
    }
    let directory = tempfile::tempdir().unwrap();
    let parent = directory.path().join("parent");
    let reference = directory.path().join("reference");
    let forwarded = directory.path().join("forward");
    let mut source = arrays();
    for width in [7, 0] {
        let cell = ArrayD::from_elem(IxDyn(&[2, width]), 1.);
        source
            .add_row(RecordValue::new(vec![RecordField::new(
                "DATA",
                Value::Array(ArrayValue::Float32(cell)),
            )]))
            .unwrap();
    }
    source.save(TableOptions::new(&parent)).unwrap();
    const ROWS: usize = 1 << 18;
    let mapping = (0..ROWS).map(|row| 1 - row % 2).collect::<Vec<_>>();
    Table::open(TableOptions::new(&parent))
        .unwrap()
        .select_rows(&mapping)
        .unwrap()
        .save(TableOptions::new(&reference))
        .unwrap();
    forward(&forwarded, &reference);
    for (path, last) in [(&reference, ROWS - 1), (&forwarded, 1)] {
        let table = Table::open(TableOptions::new(path)).unwrap();
        let column = table.column_accessor("DATA").unwrap();
        let peak = peak_temporary_heap(|| {
            let shapes = column.array_shapes_uncached(&[last, 0, last]).unwrap();
            assert_eq!(
                shapes,
                [Some(vec![2, 7]), Some(vec![2, 0]), Some(vec![2, 7])]
            );
        });
        eprintln!("{path:?} used {peak} temporary bytes");
        // Less than one quarter of even a 32-bit map.
        assert!(peak < ROWS, "{path:?} used {peak} temporary bytes");
    }
}

#[test]
fn ordinary_forward_cycle_reports_a_storage_error() {
    let dir = tempfile::tempdir().unwrap();
    let a = dir.path().join("a");
    let b = dir.path().join("b");
    forward(&a, &b);
    forward(&b, &a);
    let table = Table::open(TableOptions::new(&a)).unwrap();
    let error = table
        .column_accessor("DATA")
        .unwrap()
        .array_shapes_uncached(&[0])
        .unwrap_err();
    assert!(
        error.to_string().contains("cyclic array forwarding"),
        "{error}"
    );
}
