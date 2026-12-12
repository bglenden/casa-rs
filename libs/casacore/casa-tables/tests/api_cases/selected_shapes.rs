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

#[test]
fn numeric_mask_counts_use_one_admitted_cell_per_predicate() {
    let dir = tempfile::tempdir().unwrap();
    let mut source = Table::with_schema(
        TableSchema::new(vec![
            ColumnSchema::array_variable("DATA", PrimitiveType::Float32, Some(2)),
            ColumnSchema::scalar("CUT", PrimitiveType::Int32),
            ColumnSchema::scalar("BYTE_CUT", PrimitiveType::UInt8),
        ])
        .unwrap(),
    );
    source.bind_taql_column("BYTE_CUT", "CUT + 256").unwrap();
    for (name, expr) in [
        ("nan_count", "array(1.,2,ntrue(isnan(DATA)))"),
        ("finite_values", "flatten(marray(DATA, !isfinite(DATA)))"),
        ("above_byte", "array(1.,2,ntrue(DATA > BYTE_CUT))"),
        ("above_cut", "array(1.,2,ntrue(DATA > CUT))"),
        ("below_cut", "flatten(marray(DATA, CUT + 1 > DATA))"),
        ("negative", "array(1.,2,ntrue(-1. >= DATA))"),
        ("nonzero", "array(1.,2,ntrue(DATA != 0))"),
        ("positive", "array(1.,2,ntrue(DATA > 0))"),
        ("remaining", "flatten(marray(DATA, 0. < DATA))"),
        ("mixed", "array(1.,ntrue(DATA > 0),nfalse(DATA > 0))"),
        ("different", "array(1.,ntrue(DATA > 0),ntrue(DATA > 2))"),
    ] {
        source
            .add_column(
                ColumnSchema::array_variable(name, PrimitiveType::Float32, None),
                None,
            )
            .unwrap();
        source.bind_taql_column(name, expr).unwrap();
    }
    for (cut, values) in [
        (2, vec![1., 2.]),
        (-1, vec![0., -1.]),
        (0, vec![1., 0.]),
        (1, vec![]),
        (1, vec![f32::NAN, 0.]),
    ] {
        let cell = ArrayD::from_shape_vec(IxDyn(&[2, values.len() / 2]), values).unwrap();
        source
            .add_row(RecordValue::new(vec![
                RecordField::new("CUT", Value::Scalar(casa_core::ScalarValue::Int32(cut))),
                RecordField::new("BYTE_CUT", Value::Scalar(casa_core::ScalarValue::UInt8(0))),
                RecordField::new("DATA", Value::Array(ArrayValue::Float32(cell))),
            ]))
            .unwrap();
    }
    for kind in [
        DataManagerKind::StandardStMan,
        DataManagerKind::TiledShapeStMan,
        DataManagerKind::IncrementalStMan,
        DataManagerKind::StManAipsIO,
    ] {
        let path = dir.path().join(format!("{kind:?}"));
        let bindings = std::collections::HashMap::from([(
            "DATA".to_owned(),
            casa_tables::ColumnBinding {
                data_manager: kind,
                tile_shape: None,
            },
        )]);
        source
            .save_with_bindings(
                TableOptions::new(&path).with_data_manager(DataManagerKind::StandardStMan),
                &bindings,
            )
            .unwrap();
        let table = Table::open(TableOptions::new(path)).unwrap();
        for (name, answers) in [
            ("nan_count", [false, false, false, false, true]),
            ("finite_values", [true, true, true, false, true]),
            ("above_byte", [false, false, true, false, false]),
            ("above_cut", [false, true, true, false, false]),
            ("below_cut", [false, true, true, false, true]),
            ("positive", [true, false, true, false, false]),
            ("negative", [false, true, false, false, false]),
            ("nonzero", [true, true, true, false, true]),
            ("remaining", [false, true, true, false, true]),
            ("mixed", [false, false, true, false, false]),
            ("different", [false; 5]),
        ] {
            let column = table.column_accessor(name).unwrap();
            assert!(matches!(
                column.probe_taql_array_content(0, &mut Err),
                Err(casa_tables::ArrayProbeError::Refused(_))
            ));
            for (row, expected) in answers.into_iter().enumerate() {
                let mut requests = 0;
                let result = column
                    .probe_taql_array_content(row, &mut |_| {
                        requests += 1;
                        Ok::<_, ()>(())
                    })
                    .unwrap();
                assert_eq!(result, Some(expected), "{kind:?} {name} {row}");
                assert_eq!(
                    requests,
                    if row == 3 {
                        0
                    } else if name == "different" {
                        2
                    } else {
                        1
                    }
                );
            }
        }
    }
}

#[test]
fn integer_mask_counts_keep_adjacent_values_above_f64_precision() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("integer");
    let mut source = Table::with_schema(
        TableSchema::new(vec![
            ColumnSchema::array_variable("DATA", PrimitiveType::Int64, Some(1)),
            ColumnSchema::array_variable("mixed", PrimitiveType::Float32, Some(2)),
        ])
        .unwrap(),
    );
    source
        .bind_taql_column(
            "mixed",
            "array(1.,ntrue(DATA > 9007199254740992),nfalse(DATA > 9007199254740992))",
        )
        .unwrap();
    source
        .add_column(
            ColumnSchema::array_variable("finite", PrimitiveType::Float32, Some(2)),
            None,
        )
        .unwrap();
    source
        .bind_taql_column(
            "finite",
            "array(1.,ntrue(isfinite(DATA)),nfalse(isinf(DATA)))",
        )
        .unwrap();
    let values = ndarray::arr1(&[1_i64 << 53, (1_i64 << 53) + 1]).into_dyn();
    source
        .add_row(RecordValue::new(vec![RecordField::new(
            "DATA",
            Value::Array(ArrayValue::Int64(values)),
        )]))
        .unwrap();
    source.save(TableOptions::new(&path)).unwrap();
    let table = Table::open(TableOptions::new(path)).unwrap();
    let finite = table.column_accessor("finite").unwrap();
    assert_eq!(
        finite.probe_taql_array_content(0, &mut Err).unwrap(),
        Some(true)
    );
    assert_eq!(finite.array_cell(0).unwrap().shape(), [2, 2]);
    let mixed = table.column_accessor("mixed").unwrap();
    assert_eq!(
        mixed
            .probe_taql_array_content(0, &mut |_| Ok::<_, ()>(()))
            .unwrap(),
        Some(true)
    );
    assert_eq!(mixed.array_cell(0).unwrap().shape(), [1, 1]);
}

#[test]
fn arithmetic_on_array_inspections_uses_only_selected_shapes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("inspections");
    let mut source = arrays();
    for width in [7, 4, 0] {
        source
            .add_row(RecordValue::new(vec![RecordField::new(
                "DATA",
                Value::Array(ArrayValue::Float32(ArrayD::zeros(IxDyn(&[2, width])))),
            )]))
            .unwrap();
    }
    for (name, expr) in [
        (
            "combined",
            "array(1.,2,nelements(DATA)+shape(DATA)[ndim(DATA)])",
        ),
        ("strided", "DATA[:,::ndim(DATA)+1]"),
        ("signed", "array(1.,2,-(-shape(DATA)[2]))"),
    ] {
        source
            .add_column(
                ColumnSchema::array_variable(name, PrimitiveType::Float32, Some(2)),
                None,
            )
            .unwrap();
        source.bind_taql_column(name, expr).unwrap();
    }
    source
        .save(TableOptions::new(&path).with_data_manager(DataManagerKind::TiledShapeStMan))
        .unwrap();
    let mut removed = false;
    for entry in std::fs::read_dir(&path).unwrap() {
        let entry = entry.unwrap();
        if entry.file_name().to_string_lossy().contains("_TSM") {
            std::fs::remove_file(entry.path()).unwrap();
            removed = true;
        }
    }
    assert!(removed);
    let table = Table::open(TableOptions::new(path)).unwrap();
    for (name, widths) in [
        ("combined", [12, 0, 21, 12]),
        ("strided", [2, 0, 3, 2]),
        ("signed", [4, 0, 7, 4]),
    ] {
        let shapes = table
            .column_accessor(name)
            .unwrap()
            .array_shapes_uncached(&[1, 2, 0, 1])
            .unwrap();
        assert_eq!(shapes, widths.map(|width| Some(vec![2, width])), "{name}");
    }
}
