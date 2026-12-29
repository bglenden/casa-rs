// SPDX-License-Identifier: LGPL-3.0-or-later
//! A table whose columns use different data managers, as a MeasurementSet's
//! do, writes each manager's data file as casacore expects.
//!
//! The C++ side of these laws is in casa-test-support's
//! `tables_cross_matrix_mixed_managers` (feature `cpp-interop-tests`).
#![cfg(unix)]

use std::collections::HashMap;
use std::path::Path;

use casa_aipsio::{AipsIo, AipsOpenOption};
use casa_core::{
    ArrayValue, Complex32, PrimitiveType, RecordField, RecordValue, ScalarValue, Value,
};
use casa_tables::{ColumnBinding, ColumnSchema, DataManagerKind, Table, TableOptions, TableSchema};

/// Three rows: antenna in StandardStMan (the default, so data manager 0),
/// flux and a variable spectrum in StManAipsIO, time in IncrementalStMan,
/// and a variable complex data column in TiledShapeStMan.
fn mixed_table(path: &Path) {
    mixed_table_with_rows(path, 3);
}

fn mixed_table_with_rows(path: &Path, count: usize) {
    let schema = TableSchema::new(vec![
        ColumnSchema::scalar("antenna", PrimitiveType::Int32),
        ColumnSchema::scalar("flux", PrimitiveType::Float64),
        ColumnSchema::array_variable("spectrum", PrimitiveType::Float32, Some(1)),
        ColumnSchema::scalar("time", PrimitiveType::Float64),
        ColumnSchema::array_variable("data", PrimitiveType::Complex32, Some(2)),
    ])
    .expect("schema");
    let rows = (0..count)
        .map(|r: usize| {
            RecordValue::new(vec![
                RecordField::new("antenna", Value::Scalar(ScalarValue::Int32(r as i32))),
                RecordField::new("flux", Value::Scalar(ScalarValue::Float64(r as f64 + 1.5))),
                RecordField::new(
                    "spectrum",
                    Value::Array(ArrayValue::Float32(ndarray::ArrayD::from_elem(
                        ndarray::IxDyn(&[r + 1]),
                        r as f32,
                    ))),
                ),
                RecordField::new("time", Value::Scalar(ScalarValue::Float64(100.0))),
                RecordField::new(
                    "data",
                    Value::Array(ArrayValue::Complex32(ndarray::ArrayD::from_elem(
                        ndarray::IxDyn(&[2, 3]),
                        Complex32::new(r as f32, 1.0),
                    ))),
                ),
            ])
        })
        .collect();
    let binding = |data_manager, tile_shape| ColumnBinding {
        data_manager,
        tile_shape,
    };
    let bindings = HashMap::from([
        (
            "flux".to_string(),
            binding(DataManagerKind::StManAipsIO, None),
        ),
        (
            "spectrum".to_string(),
            binding(DataManagerKind::StManAipsIO, None),
        ),
        (
            "time".to_string(),
            binding(DataManagerKind::IncrementalStMan, None),
        ),
        (
            "data".to_string(),
            binding(DataManagerKind::TiledShapeStMan, Some(vec![2, 3, 2])),
        ),
    ]);
    let mut table = Table::from_rows_with_schema(rows, schema).expect("table");
    table
        .prepare_write()
        .save_with_bindings(
            TableOptions::new(path).with_data_manager(DataManagerKind::StandardStMan),
            &bindings,
        )
        .expect("save with mixed managers");
}

fn write_antenna(table: &mut Table, index: usize, id: i32) {
    let mut row = table.row_accessor_mut().prepare(&["antenna"]).unwrap();
    row.seek(index).unwrap();
    row.set_value_at(0, Value::Scalar(ScalarValue::Int32(id)))
        .unwrap();
    row.flush().unwrap();
}

#[test]
fn a_scalar_rewritten_across_dense_and_sparse_batches_keeps_the_current_rows() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("mixed");
    mixed_table_with_rows(&path, 8);
    let mut table = Table::open(TableOptions::new(&path)).unwrap();
    for i in 0..7 {
        write_antenna(&mut table, i, 42);
    }
    table
        .column_accessor("antenna")
        .unwrap()
        .scalar_cell(7)
        .unwrap();
    for i in 0..7 {
        write_antenna(&mut table, i, 88);
    }
    table.rows().unwrap();
    for rows in [&[0][..], &[1, 2], &[3, 4, 5, 6]] {
        table
            .prepare_patch()
            .unwrap()
            .save_selected_rows_without_standard_rewrite(&["antenna"], rows)
            .unwrap();
        table.discard_persisted_cell_updates(&["antenna"], rows);
    }
    let saved = Table::read_scalar_columns_from_disk(&path, &["antenna"]).unwrap();
    assert_eq!(
        saved["antenna"][..7],
        [const { Some(ScalarValue::Int32(88)) }; 7]
    );
    assert_eq!(saved["antenna"][7], Some(ScalarValue::Int32(7)));
}

#[test]
fn a_scalar_rewritten_after_reading_its_column_keeps_the_last_edit() {
    use casa_tables::RequiredScalarColumnValues;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("mixed");
    mixed_table(&path);
    let mut table = Table::open(TableOptions::new(&path)).unwrap();
    write_antenna(&mut table, 1, 42);
    // Reading a different row loads the column without hitting a sparse edit.
    let column = table.column_accessor("antenna").unwrap();
    column.scalar_cell(0).unwrap();
    assert_eq!(
        column.scalar_cells_owned_for_rows(&[2, 1]).unwrap(),
        [Some(ScalarValue::Int32(2)), Some(ScalarValue::Int32(42))]
    );
    write_antenna(&mut table, 1, 88);
    // Only row 1 has an earlier sparse entry. Both edits must survive.
    write_antenna(&mut table, 2, 89);
    assert_eq!(
        table
            .column_accessor("antenna")
            .unwrap()
            .scalar_cell(1)
            .unwrap(),
        &ScalarValue::Int32(88)
    );
    assert_eq!(
        table
            .required_scalar_columns_owned_for_rows(&["antenna"], &[2, 1, 2])
            .unwrap()["antenna"],
        RequiredScalarColumnValues::Int32(vec![89, 88, 89])
    );

    table
        .prepare_patch()
        .unwrap()
        .save_selected_rows_without_standard_rewrite(&["antenna"], &[1])
        .unwrap();
    table.discard_persisted_cell_updates(&["antenna"], &[1]);
    let before_flush = Table::open(TableOptions::new(&path)).unwrap();
    assert_eq!(
        before_flush
            .required_scalar_columns_owned(&["antenna"])
            .unwrap()["antenna"],
        RequiredScalarColumnValues::Int32(vec![0, 88, 2])
    );
    drop(before_flush);
    assert_eq!(
        table
            .column_accessor("antenna")
            .unwrap()
            .scalar_cell(2)
            .unwrap(),
        &ScalarValue::Int32(89)
    );
    table.flush().unwrap();
    drop(table);

    let reopened = Table::open(TableOptions::new(&path)).unwrap();
    assert_eq!(
        reopened
            .required_scalar_columns_owned(&["antenna"])
            .unwrap()["antenna"],
        RequiredScalarColumnValues::Int32(vec![0, 88, 89])
    );
}

#[test]
fn a_scalar_rewritten_after_a_bulk_read_reaches_materialized_rows() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("mixed");
    mixed_table(&path);
    let mut table = Table::open(TableOptions::new(&path)).unwrap();
    {
        let mut row = table
            .row_accessor_mut()
            .prepare(&["antenna", "time"])
            .unwrap();
        row.seek(1).unwrap();
        row.set_value_at(0, Value::Scalar(ScalarValue::Int32(42)))
            .unwrap();
        row.set_value_at(1, Value::Scalar(ScalarValue::Float64(123.5)))
            .unwrap();
        row.flush().unwrap();
    }
    table
        .column_accessor("antenna")
        .unwrap()
        .scalar_cells_owned()
        .unwrap();
    write_antenna(&mut table, 1, 88);
    let values = table.scalar_columns_owned(&["antenna", "time"]).unwrap();
    assert_eq!(values["antenna"][1], Some(ScalarValue::Int32(88)));
    assert_eq!(values["time"][1], Some(ScalarValue::Float64(123.5)));
    let row = &table.rows().unwrap()[1];
    assert_eq!(
        row.get("antenna"),
        Some(&Value::Scalar(ScalarValue::Int32(88)))
    );
    assert_eq!(
        row.get("time"),
        Some(&Value::Scalar(ScalarValue::Float64(123.5)))
    );

    // Inspecting the rows is read-only. A restricted sparse save must still
    // work, even if its first attempt fails before opening the manager.
    let file = path.join("table.f0");
    let away = path.join("away");
    std::fs::rename(&file, &away).unwrap();
    let save = |table: &mut Table| {
        table
            .prepare_patch()?
            .save_selected_rows_without_standard_rewrite(&["antenna"], &[1])
    };
    let failed = save(&mut table);
    std::fs::rename(&away, &file).unwrap();
    assert!(failed.is_err());
    save(&mut table).unwrap();
    let saved = Table::read_scalar_columns_from_disk(&path, &["antenna", "time"]).unwrap();
    assert_eq!(saved["antenna"][1], Some(ScalarValue::Int32(88)));
    assert_eq!(saved["time"][1], Some(ScalarValue::Float64(100.0)));
    table.flush().unwrap();
    let saved = Table::read_scalar_columns_from_disk(&path, &["time"]).unwrap();
    assert_eq!(saved["time"][1], Some(ScalarValue::Float64(123.5)));
}

/// casacore's `StManAipsIO::open` refuses a data file whose sequence number
/// is not its manager's in `table.dat` (#698). Beside StandardStMan,
/// StManAipsIO is not manager 0, and its file must say so.
#[test]
fn a_stmanaipsio_beside_other_managers_records_its_own_sequence_number() {
    let dir = tempfile::tempdir().expect("temp dir");
    let path = dir.path().join("mixed");
    mixed_table(&path);
    let table = Table::open(TableOptions::new(&path)).expect("open");
    let aipsio = table
        .data_manager_info()
        .iter()
        .find(|manager| manager.dm_type == "StManAipsIO")
        .expect("a StManAipsIO manager")
        .seq_nr;
    assert_ne!(aipsio, 0, "the law needs StManAipsIO after another manager");
    let mut file = AipsIo::open(path.join(format!("table.f{aipsio}")), AipsOpenOption::Old)
        .expect("open the StManAipsIO file");
    file.getstart("StManAipsIO").expect("StManAipsIO object");
    file.get_string().expect("manager name");
    assert_eq!(file.get_u32().expect("sequence number"), aipsio);
}

#[test]
fn prepared_arrays_keep_their_positions_within_each_manager() {
    let names = ["DATA", "WEIGHT", "MODEL_DATA", "SIGMA"];
    let schema = TableSchema::new(
        names
            .map(|name| ColumnSchema::array_variable(name, PrimitiveType::Float64, Some(1)))
            .to_vec(),
    )
    .unwrap();
    let mut table = Table::with_schema(schema);
    for offset in [0., 1.] {
        let fields = names
            .iter()
            .zip([10., 20., 30., 40.])
            .map(|(&name, value)| {
                RecordField::new(
                    name,
                    Value::Array(ArrayValue::from_f64_vec(vec![value + offset])),
                )
            })
            .collect();
        table.add_row(RecordValue::new(fields)).unwrap();
    }

    let dir = tempfile::tempdir().unwrap();
    let bindings = ["WEIGHT", "SIGMA"].map(|name| {
        (
            name.to_string(),
            ColumnBinding {
                data_manager: DataManagerKind::IncrementalStMan,
                tile_shape: None,
            },
        )
    });
    table
        .save_with_bindings(
            TableOptions::new(dir.path()).with_data_manager(DataManagerKind::StandardStMan),
            &HashMap::from(bindings),
        )
        .unwrap();
    let reopened = Table::open(TableOptions::new(dir.path())).unwrap();
    // Both requested columns are second in their manager. A projection that
    // renumbers either one can return plausible data of the correct type.
    let mut rows = reopened
        .row_accessor()
        .prepare(&["SIGMA", "MODEL_DATA"])
        .unwrap();
    for (row, sigma, model) in [(1, 41., 31.), (0, 40., 30.)] {
        rows.load(row).unwrap();
        assert_eq!(
            rows.array_at(0).unwrap(),
            &ArrayValue::from_f64_vec(vec![sigma])
        );
        assert_eq!(
            rows.array_at(1).unwrap(),
            &ArrayValue::from_f64_vec(vec![model])
        );
    }
}

#[test]
fn rename_preserves_edits_to_cached_columns() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("mixed");
    mixed_table(&path);
    let mut table = Table::open(TableOptions::new(&path)).unwrap();
    for name in ["antenna", "time"] {
        table.column_accessor(name).unwrap().scalar_cell(0).unwrap();
    }
    {
        let mut row = table
            .row_accessor_mut()
            .prepare(&["antenna", "time"])
            .unwrap();
        row.seek(1).unwrap();
        row.set_value_at(0, Value::Scalar(ScalarValue::Int32(42)))
            .unwrap();
        row.set_value_at(1, Value::Scalar(ScalarValue::Float64(123.5)))
            .unwrap();
        row.flush().unwrap();
    }

    table.rename_column("antenna", "dish").unwrap();
    let row = &table.rows().unwrap()[1];
    assert_eq!(
        row.get("dish"),
        Some(&Value::Scalar(ScalarValue::Int32(42)))
    );
    assert_eq!(
        row.get("time"),
        Some(&Value::Scalar(ScalarValue::Float64(123.5)))
    );
}

#[test]
fn rename_can_retry_after_a_row_load_error() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("mixed");
    mixed_table(&path);
    let mut table = Table::open(TableOptions::new(&path)).unwrap();
    let backing = path.join("table.f0");
    let away = dir.path().join("away");
    std::fs::rename(&backing, &away).unwrap();
    let result = table.rename_column("antenna", "dish");
    std::fs::rename(&away, &backing).unwrap();
    assert!(matches!(result, Err(casa_tables::TableError::Storage(_))));
    assert!(table.schema().unwrap().contains_column("antenna"));
    assert!(!table.schema().unwrap().contains_column("dish"));

    table.rename_column("antenna", "dish").unwrap();
    assert_eq!(
        table
            .column_accessor("dish")
            .unwrap()
            .scalar_cell(2)
            .unwrap(),
        &ScalarValue::Int32(2)
    );
}
