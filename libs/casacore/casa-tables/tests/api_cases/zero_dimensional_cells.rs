// SPDX-License-Identifier: LGPL-3.0-or-later
//! A 0-dimensional cell keeps its element on disk in row/column managers (#923)
//! and is refused by tiled managers, including `TiledCellStMan` (#930).
//!
//! A casa-types array of no dimensions holds one element. casacore's
//! 0-dimensional shape, the empty `IPosition`, holds none, and casacore and
//! casa-rs read a cell stored with it as empty. Such a cell is therefore
//! stored as `[1]`, numeric or string, by `StManAipsIO` and `StandardStMan`,
//! and reads back as one element. `IncrementalStMan` and all tiled managers
//! (including `TiledCellStMan`) refuse 0-dimensional cells, and `TiledCellStMan`
//! refuses columns of unset dimensionality just as casacore does.

use std::collections::HashMap;

use casa_core::{ArrayValue, PrimitiveType, RecordField, RecordValue, Value};
use casa_tables::{ColumnBinding, ColumnSchema, DataManagerKind, Table, TableOptions, TableSchema};
use ndarray::{ArrayD, IxDyn};

#[test]
fn a_zero_dimensional_cell_is_stored_with_its_element() {
    for manager in [DataManagerKind::StManAipsIO, DataManagerKind::StandardStMan] {
        let directory = tempfile::tempdir().expect("directory");
        let path = directory.path().join("table");
        let mut table = Table::with_schema(
            TableSchema::new(vec![
                ColumnSchema::array_variable("VALUES", PrimitiveType::Float64, None),
                ColumnSchema::array_variable("NAMES", PrimitiveType::String, None),
            ])
            .expect("schema"),
        );
        table
            .add_row(RecordValue::new(vec![
                RecordField::new(
                    "VALUES",
                    Value::Array(ArrayValue::Float64(ArrayD::from_elem(IxDyn(&[]), 7.0))),
                ),
                RecordField::new(
                    "NAMES",
                    Value::Array(ArrayValue::String(ArrayD::from_elem(
                        IxDyn(&[]),
                        "line".to_string(),
                    ))),
                ),
            ]))
            .expect("row");
        table
            .save(TableOptions::new(&path).with_data_manager(manager))
            .expect("save");
        let reopened = Table::open(TableOptions::new(&path)).expect("reopen");
        let row = reopened.row_accessor().row(0).expect("row");
        match row.get("VALUES") {
            Some(Value::Array(ArrayValue::Float64(values))) => {
                assert_eq!(values.shape(), [1], "{manager:?}");
                assert_eq!(values[[0]], 7.0, "{manager:?}");
            }
            other => panic!("{manager:?}: VALUES {other:?}"),
        }
        match row.get("NAMES") {
            Some(Value::Array(ArrayValue::String(names))) => {
                assert_eq!(names.shape(), [1], "{manager:?}");
                assert_eq!(names[[0]], "line", "{manager:?}");
            }
            other => panic!("{manager:?}: NAMES {other:?}"),
        }
    }
}

#[test]
fn tiled_cell_refuses_unset_dimension_and_leaves_no_table_dat() {
    for with_row in [true, false] {
        for use_bindings in [false, true] {
            let directory = tempfile::tempdir().expect("directory");
            let path = directory.path().join("unset_dim");
            let mut table = Table::with_schema(
                TableSchema::new(vec![ColumnSchema::array_variable(
                    "VALUES",
                    PrimitiveType::Float64,
                    None,
                )])
                .expect("schema"),
            );
            if with_row {
                table
                    .add_row(RecordValue::new(vec![RecordField::new(
                        "VALUES",
                        Value::Array(ArrayValue::Float64(
                            ArrayD::from_shape_vec(IxDyn(&[2]), vec![1.0, 2.0]).expect("shape"),
                        )),
                    )]))
                    .expect("row");
            }
            let err = if use_bindings {
                let bindings = HashMap::from([(
                    "VALUES".to_string(),
                    ColumnBinding {
                        data_manager: DataManagerKind::TiledCellStMan,
                        tile_shape: None,
                    },
                )]);
                table.save_with_bindings(TableOptions::new(&path), &bindings)
            } else {
                table.save(
                    TableOptions::new(&path).with_data_manager(DataManagerKind::TiledCellStMan),
                )
            }
            .expect_err("TiledCellStMan must refuse unset-dimension column");
            let err_msg = err.to_string();
            assert!(
                err_msg.contains("unknown dimensionality") && err_msg.contains("VALUES"),
                "error must report unknown dimensionality for VALUES: {err}"
            );
            assert!(
                !path.join("table.dat").exists(),
                "failed save must not leave orphan table.dat (with_row={with_row}, bindings={use_bindings})"
            );
        }
    }
}

#[test]
fn tiled_cell_refuses_zero_dimensional_cells() {
    use casa_tables::{ColumnOverrides, TableError};

    let directory = tempfile::tempdir().expect("directory");

    // 1) Through Table::add_row with explicit dimension Some(1), 0-D is refused upfront.
    let mut table_add = Table::with_schema(
        TableSchema::new(vec![ColumnSchema::array_variable(
            "VALUES",
            PrimitiveType::Float64,
            Some(1),
        )])
        .expect("schema"),
    );
    let add_err = table_add
        .add_row(RecordValue::new(vec![RecordField::new(
            "VALUES",
            Value::Array(ArrayValue::Float64(ArrayD::from_elem(IxDyn(&[]), 7.0))),
        )]))
        .expect_err("add_row with Some(1) must refuse 0-D cell");
    assert_eq!(
        add_err,
        TableError::ArrayNdimMismatch {
            row_index: 0,
            column: "VALUES".to_string(),
            expected: 1,
            found: 0,
        }
    );

    // 2) Through save_with_column_overrides with explicit dimension Some(1), save refuses 0-D
    //    both on the primary column and on a secondary column in the same group.
    let path1 = directory.path().join("override_zero_dim");
    let mut base1 = Table::with_schema(
        TableSchema::new(vec![ColumnSchema::array_variable(
            "VALUES",
            PrimitiveType::Float64,
            Some(1),
        )])
        .expect("schema"),
    );
    base1
        .add_row(RecordValue::new(vec![RecordField::new(
            "VALUES",
            Value::Array(ArrayValue::Float64(
                ArrayD::from_shape_vec(IxDyn(&[1]), vec![1.0]).expect("shape"),
            )),
        )]))
        .expect("seed row");
    let mut ov1 = ColumnOverrides::for_row_count(1);
    ov1.insert_values(
        "VALUES",
        vec![Some(Value::Array(ArrayValue::Float64(ArrayD::from_elem(
            IxDyn(&[]),
            7.0,
        ))))],
    );
    let err1 = base1
        .prepare_write()
        .save_with_column_overrides(
            TableOptions::new(&path1).with_data_manager(DataManagerKind::TiledCellStMan),
            &HashMap::new(),
            &ov1,
        )
        .expect_err("0-D override in TiledCellStMan must be refused");
    let msg1 = err1.to_string();
    assert!(
        matches!(
            err1,
            TableError::ArrayNdimMismatch {
                expected: 1,
                found: 0,
                ..
            }
        ) || msg1.contains("tile layout requires at least one logical cell axis"),
        "unexpected 0-D override error: {msg1}"
    );
    assert!(!path1.join("table.dat").exists());

    let path2 = directory.path().join("secondary_zero_dim");
    let mut base2 = Table::with_schema(
        TableSchema::new(vec![
            ColumnSchema::array_variable("VALUES", PrimitiveType::Float64, Some(1)),
            ColumnSchema::array_variable("EXTRA", PrimitiveType::Float64, Some(1)),
        ])
        .expect("schema"),
    );
    base2
        .add_row(RecordValue::new(vec![
            RecordField::new(
                "VALUES",
                Value::Array(ArrayValue::Float64(
                    ArrayD::from_shape_vec(IxDyn(&[2]), vec![1.0, 2.0]).expect("shape"),
                )),
            ),
            RecordField::new(
                "EXTRA",
                Value::Array(ArrayValue::Float64(
                    ArrayD::from_shape_vec(IxDyn(&[2]), vec![3.0, 4.0]).expect("shape"),
                )),
            ),
        ]))
        .expect("seed row");
    let mut ov2 = ColumnOverrides::for_row_count(1);
    ov2.insert_values(
        "EXTRA",
        vec![Some(Value::Array(ArrayValue::Float64(ArrayD::from_elem(
            IxDyn(&[]),
            9.0,
        ))))],
    );
    let err2 = base2
        .prepare_write()
        .save_with_column_overrides(
            TableOptions::new(&path2).with_data_manager(DataManagerKind::TiledCellStMan),
            &HashMap::new(),
            &ov2,
        )
        .expect_err("secondary 0-D override in TiledCellStMan must be refused");
    let msg2 = err2.to_string();
    assert!(
        matches!(
            err2,
            TableError::ArrayNdimMismatch {
                expected: 1,
                found: 0,
                ..
            }
        ) || msg2.contains("tile layout requires at least one logical cell axis"),
        "unexpected secondary 0-D override error: {msg2}"
    );
    assert!(!path2.join("table.dat").exists());
}

#[test]
fn tiled_cell_with_explicit_dimension_round_trips_and_keeps_undefined_rows() {
    let directory = tempfile::tempdir().expect("directory");
    let path = directory.path().join("valid_tiled_cell");
    let mut table = Table::with_schema(
        TableSchema::new(vec![ColumnSchema::array_variable(
            "VALUES",
            PrimitiveType::Float64,
            Some(1),
        )])
        .expect("schema"),
    );
    table
        .add_row(RecordValue::new(vec![RecordField::new(
            "VALUES",
            Value::Array(ArrayValue::Float64(
                ArrayD::from_shape_vec(IxDyn(&[2]), vec![1.5, 2.5]).expect("shape"),
            )),
        )]))
        .expect("row 0");
    table.add_row(RecordValue::default()).expect("row 1");
    table
        .add_row(RecordValue::new(vec![RecordField::new(
            "VALUES",
            Value::Array(ArrayValue::Float64(
                ArrayD::from_shape_vec(IxDyn(&[3]), vec![3.0, 4.0, 5.0]).expect("shape"),
            )),
        )]))
        .expect("row 2");
    table
        .save(TableOptions::new(&path).with_data_manager(DataManagerKind::TiledCellStMan))
        .expect("save");

    let reopened = Table::open(TableOptions::new(&path)).expect("reopen");
    assert_eq!(reopened.row_count(), 3);
    let r0 = reopened.row_accessor().row(0).expect("row 0");
    let r1 = reopened.row_accessor().row(1).expect("row 1");
    let r2 = reopened.row_accessor().row(2).expect("row 2");
    match r0.get("VALUES") {
        Some(Value::Array(ArrayValue::Float64(v))) => {
            assert_eq!(v.as_slice().unwrap(), &[1.5, 2.5])
        }
        other => panic!("row 0 VALUES: {other:?}"),
    }
    assert!(r1.get("VALUES").is_none(), "row 1 should stay undefined");
    match r2.get("VALUES") {
        Some(Value::Array(ArrayValue::Float64(v))) => {
            assert_eq!(v.as_slice().unwrap(), &[3.0, 4.0, 5.0])
        }
        other => panic!("row 2 VALUES: {other:?}"),
    }

    // Defining previously-undefined row 1 via sparse save_selected_rows must fall back
    // to rebuilding the manager and persist row 1 rather than dropping the write.
    let mut reopened = reopened;
    reopened
        .column_accessor_mut("VALUES")
        .expect("VALUES mut accessor")
        .set(
            1,
            Value::Array(ArrayValue::Float64(
                ArrayD::from_shape_vec(IxDyn(&[2]), vec![9.0, 10.0]).expect("shape"),
            )),
        )
        .expect("set row 1");
    reopened
        .prepare_patch()
        .expect("row-stable patch")
        .save_selected_rows(&["VALUES"], &[1])
        .expect("sparse update on undefined TiledCellStMan row");
    drop(reopened);

    let after_sparse = Table::open(TableOptions::new(&path)).expect("reopen after sparse update");
    assert_eq!(after_sparse.row_count(), 3);
    for (row_idx, expected) in [
        (0, &[1.5, 2.5][..]),
        (1, &[9.0, 10.0][..]),
        (2, &[3.0, 4.0, 5.0][..]),
    ] {
        match after_sparse
            .row_accessor()
            .row(row_idx)
            .expect("row")
            .get("VALUES")
        {
            Some(Value::Array(ArrayValue::Float64(v))) => {
                assert_eq!(v.as_slice().unwrap(), expected, "row {row_idx}")
            }
            other => panic!("row {row_idx} VALUES after sparse update: {other:?}"),
        }
    }
}

#[test]
fn tiled_cell_refuses_zero_dim_schema_and_add_columns_in_place() {
    use casa_core::ScalarValue;
    use casa_tables::{ColumnAddition, ManagerAddition};

    let directory = tempfile::tempdir().expect("directory");

    // a) Explicit 0-D schemas (Some(0) variable and empty fixed shape) are refused with
    //    "unknown dimensionality" and leave no table.dat behind.
    for (label, schema_col) in [
        (
            "var_some_0",
            ColumnSchema::array_variable("VALUES", PrimitiveType::Float64, Some(0)),
        ),
        (
            "fixed_empty",
            ColumnSchema::array_fixed("VALUES", PrimitiveType::Float64, vec![]),
        ),
    ] {
        let path = directory.path().join(label);
        let table = Table::with_schema(TableSchema::new(vec![schema_col]).expect("schema"));
        let err = table
            .save(TableOptions::new(&path).with_data_manager(DataManagerKind::TiledCellStMan))
            .expect_err("TiledCellStMan must refuse 0-D schema");
        let msg = err.to_string();
        assert!(
            msg.contains("unknown dimensionality") && msg.contains("VALUES"),
            "{label}: unexpected error: {msg}"
        );
        assert!(
            !path.join("table.dat").exists(),
            "{label}: failed save must leave no table.dat"
        );
    }

    // b) Adding a TiledCellStMan column in-place whose default value is 0-D bypasses
    //    add_row/override upfront checks and must still be refused cleanly by TiledCellStMan
    //    while preserving the existing table intact on disk.
    let existing_path = directory.path().join("existing_standard");
    let mut base = Table::with_schema(
        TableSchema::new(vec![ColumnSchema::scalar("ID", PrimitiveType::Int32)]).expect("schema"),
    );
    base.add_row(RecordValue::new(vec![RecordField::new(
        "ID",
        Value::Scalar(ScalarValue::Int32(1)),
    )]))
    .expect("row");
    base.save(TableOptions::new(&existing_path).with_data_manager(DataManagerKind::StandardStMan))
        .expect("save base");

    let mut writable = Table::open(TableOptions::new(&existing_path)).expect("open base");
    let err = writable
        .add_columns_in_place(
            vec![ColumnAddition {
                schema: ColumnSchema::array_variable("VALUES", PrimitiveType::Float64, Some(1)),
                default: Some(Value::Array(ArrayValue::Float64(ArrayD::from_elem(
                    IxDyn(&[]),
                    7.0,
                )))),
                keywords: RecordValue::default(),
                manager_type: Some("TiledCellStMan".to_string()),
                manager_group: Some("TC".to_string()),
            }],
            Some(ManagerAddition {
                kind: "TiledCellStMan".to_string(),
                name: "TC".to_string(),
                spec: RecordValue::default(),
            }),
        )
        .expect_err("add_columns_in_place with 0-D default in TiledCellStMan must fail");
    let msg = err.to_string();
    assert!(
        msg.contains("tile layout requires at least one logical cell axis"),
        "unexpected add_columns_in_place error: {msg}"
    );
    drop(writable);

    let preserved = Table::open(TableOptions::new(&existing_path)).expect("reopen preserved");
    assert_eq!(preserved.row_count(), 1);
    assert!(
        preserved.column_accessor("VALUES").is_err(),
        "failed add_columns_in_place must not publish column VALUES"
    );
    assert_eq!(
        preserved.row_accessor().row(0).expect("row 0").get("ID"),
        Some(&Value::Scalar(ScalarValue::Int32(1)))
    );
}
