// SPDX-License-Identifier: LGPL-3.0-or-later
//! An undefined array cell reads back as no value (#852, undefined
//! indirect cells).
//!
//! casacore has no array to give for a variable-shape cell no row wrote:
//! `ArrayColumn::get` throws "no array in row" and `isDefined` is false. A
//! table casa-rs opened once read such a cell as a placeholder array (of
//! rank 0 and one element when the column's rank is unknown) while
//! `is_cell_defined` said it was undefined. Now the cell reads as a table
//! built from rows holds it: no field in the row, `None` from a cell read,
//! a missing-cell error from an array read.

use std::collections::HashMap;
use std::path::Path;

use casa_core::{ArrayValue, PrimitiveType, RecordField, RecordValue, ScalarValue, Value};
use casa_tables::{
    ColumnBinding, ColumnSchema, DataManagerKind, Table, TableError, TableOptions, TableSchema,
};
use ndarray::{ArrayD, IxDyn};

const ROWS: usize = 3;

/// The storage of a case: the table's manager, and FLAGS's own when it has
/// one.
type Storage = (DataManagerKind, Option<DataManagerKind>);

/// StManAipsIO and StandardStMan keep undefined cells as array-file offsets
/// of 0, TiledShapeStMan as rows no hypercube holds.
const STORAGES: [Storage; 3] = [
    (DataManagerKind::StManAipsIO, None),
    (DataManagerKind::StandardStMan, None),
    (
        DataManagerKind::StandardStMan,
        Some(DataManagerKind::TiledShapeStMan),
    ),
];

fn schema() -> TableSchema {
    TableSchema::new(vec![
        // Of unknown rank: a placeholder was a rank-0 array.
        ColumnSchema::array_variable("DATA", PrimitiveType::Float64, None),
        ColumnSchema::scalar("ID", PrimitiveType::Int32),
        ColumnSchema::array_variable("FLAGS", PrimitiveType::Bool, Some(2)),
    ])
    .expect("schema")
}

/// DATA is undefined in row 0 and FLAGS in row 1.
fn cell(column: &str, row: usize) -> Option<Value> {
    match (column, row) {
        ("DATA", 0) | ("FLAGS", 1) => None,
        ("DATA", _) => Some(Value::Array(ArrayValue::Float64(
            ArrayD::from_shape_vec(IxDyn(&[row]), (0..row).map(|i| i as f64).collect())
                .expect("shape"),
        ))),
        ("FLAGS", _) => Some(Value::Array(ArrayValue::Bool(ArrayD::from_elem(
            IxDyn(&[2, row + 1]),
            true,
        )))),
        _ => Some(Value::Scalar(ScalarValue::Int32(10 * row as i32))),
    }
}

/// Save `table` at `path` with `storage`.
fn save(table: &Table, path: &Path, (manager, flags): Storage) {
    let bindings = flags
        .map(|data_manager| {
            let binding = ColumnBinding {
                data_manager,
                tile_shape: Some(vec![2, 4, 2]),
            };
            HashMap::from([("FLAGS".to_string(), binding)])
        })
        .unwrap_or_default();
    table
        .save_with_bindings(
            TableOptions::new(path).with_data_manager(manager),
            &bindings,
        )
        .expect("save");
}

/// The table of [`cell`]'s cells.
fn table() -> Table {
    let mut table = Table::with_schema(schema());
    for row in 0..ROWS {
        let fields = ["DATA", "ID", "FLAGS"]
            .into_iter()
            .filter_map(|column| cell(column, row).map(|value| RecordField::new(column, value)))
            .collect();
        table.add_row(RecordValue::new(fields)).expect("add row");
    }
    table
}

/// Every read of `table` sees the cells of [`cell`], the undefined ones as
/// no value.
fn assert_reads(table: &Table, case: &str) {
    for column in ["DATA", "FLAGS"] {
        let read = table
            .column_accessor(column)
            .and_then(|cells| cells.array_cells_owned(&[0, 1, 2]))
            .expect("column read");
        for (row, column_read) in read.into_iter().enumerate() {
            let expected = cell(column, row);
            let cell_read = table.cell_accessor(row, column).expect("cell");
            assert_eq!(
                column_read.map(Value::Array),
                expected,
                "{case}: {column} row {row} column read"
            );
            assert_eq!(
                cell_read.value().expect("value"),
                expected.as_ref(),
                "{case}: {column} row {row}"
            );
            assert_eq!(
                cell_read.is_defined(),
                Ok(expected.is_some()),
                "{case}: {column} row {row} definedness"
            );
            if expected.is_none() {
                assert!(
                    matches!(cell_read.array(), Err(TableError::ColumnNotFound { .. })),
                    "{case}: {column} row {row} array read"
                );
                assert_eq!(
                    cell_read.array_shape(),
                    Ok(None),
                    "{case}: {column} row {row}"
                );
            }
        }
    }
}

#[test]
fn undefined_array_cells_read_back_as_no_value() {
    let dir = tempfile::tempdir().expect("tempdir");
    for storage in STORAGES {
        let case = format!("{storage:?}");
        let path = dir.path().join(&case);
        save(&table(), &path, storage);

        // A prepared row of the freshly opened table, whose cached rows
        // leave out undefined cells, finds each slot after one.
        let opened = Table::open(TableOptions::new(&path)).expect("open");
        let flags_manager = opened
            .data_manager_info()
            .iter()
            .find(|manager| manager.columns.iter().any(|column| column == "FLAGS"))
            .map(|manager| manager.dm_type.clone());
        assert_eq!(
            flags_manager,
            Some(format!("{:?}", storage.1.unwrap_or(storage.0))),
            "{case}: FLAGS's manager"
        );
        let mut row = opened
            .row_accessor()
            .prepare(&["DATA", "ID", "FLAGS"])
            .expect("prepare");
        row.load(0).expect("load row 0");
        assert!(row.array_at(0).is_err(), "{case}: DATA row 0");
        assert_eq!(row.scalar_at(1), Ok(&ScalarValue::Int32(0)), "{case}");
        assert_eq!(
            row.array_at(2).map(|array| array.shape().to_vec()),
            Ok(vec![2, 1]),
            "{case}"
        );
        assert!(row.row().is_none(), "{case}: row 0 has an undefined cell");

        // Column reads of a freshly opened table, then the loaded rows.
        let table = Table::open(TableOptions::new(&path)).expect("open");
        assert_reads(&table, &case);
        let rows = table.rows().expect("rows");
        assert!(rows[0].get("DATA").is_none(), "{case}: row 0 has no DATA");
        assert!(rows[1].get("FLAGS").is_none(), "{case}: row 1 has no FLAGS");
        assert_reads(&table, &format!("{case}, loaded"));

        // Saving the opened table keeps the cells undefined.
        let copy = dir.path().join(format!("{case}-copy"));
        save(&table, &copy, storage);
        let reopened = Table::open(TableOptions::new(&copy)).expect("reopen");
        assert_reads(&reopened, &format!("{case}, saved again"));
    }
}

/// A saved view of some of a stored table's columns holds only its columns
/// in a row with an undefined cell. That row has fewer fields than the
/// table has columns, which once skipped the view's projection, so row 0's
/// view of DATA and ID held the unselected FLAGS (#867 review).
#[test]
fn a_saved_column_view_of_a_row_with_an_undefined_cell_holds_only_its_columns() {
    let dir = tempfile::tempdir().expect("tempdir");
    let parent_path = dir.path().join("parent");
    save(&table(), &parent_path, STORAGES[1]);
    let parent = Table::open(TableOptions::new(&parent_path)).expect("open");
    let view_path = dir.path().join("view");
    parent
        .select_columns(&["DATA", "ID"])
        .expect("select")
        .save(TableOptions::new(&view_path))
        .expect("save the view");
    let view = Table::open(TableOptions::new(&view_path)).expect("reopen the view");
    for (row, record) in view.rows().expect("rows").iter().enumerate() {
        assert!(
            record.get("FLAGS").is_none(),
            "row {row}: the unselected FLAGS"
        );
        for column in ["DATA", "ID"] {
            assert_eq!(
                record.get(column),
                cell(column, row).as_ref(),
                "row {row}: {column}"
            );
        }
    }
    assert_eq!(
        view.cell_accessor(0, "DATA").expect("cell").is_defined(),
        Ok(false),
        "row 0's DATA stays undefined"
    );
}

#[test]
fn variable_string_shapes_fall_back_to_cells_for_standard_storage() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("strings");
    let column = ColumnSchema::array_variable("DATA", PrimitiveType::String, Some(1));
    let mut table = Table::with_schema(TableSchema::new(vec![column]).unwrap());
    let strings = ArrayD::from_elem(IxDyn(&[2]), "line".to_owned());
    table
        .add_row(RecordValue::new(vec![RecordField::new(
            "DATA",
            Value::Array(ArrayValue::String(strings)),
        )]))
        .unwrap();
    table.add_row(RecordValue::new(vec![])).unwrap();
    table
        .save(TableOptions::new(&path).with_data_manager(DataManagerKind::StandardStMan))
        .unwrap();
    let reopened = Table::open(TableOptions::new(&path)).unwrap();
    assert!(reopened.is_cell_defined(0, "DATA").unwrap());
    assert!(!reopened.is_cell_defined(1, "DATA").unwrap());
    assert_eq!(reopened.array_shape(0, "DATA").unwrap(), Some(vec![2]));
    assert_eq!(reopened.array_shape_uncached(1, "DATA").unwrap(), None);
}

#[test]
fn compressed_complex_rows_inherit_undefined_packed_cells() {
    let schema = TableSchema::new(vec![
        ColumnSchema::array_variable("PACKED", PrimitiveType::Int32, Some(2)),
        ColumnSchema::array_variable("DATA", PrimitiveType::Complex32, Some(2)),
    ])
    .unwrap();
    let mut table = Table::with_schema(schema);
    table
        .bind_compress_complex_column("DATA", "PACKED", 1.0, 0.0, false)
        .unwrap();
    table.add_row(RecordValue::default()).unwrap();
    let packed = ArrayD::from_elem(IxDyn(&[2, 3]), 65_538);
    table
        .add_row(RecordValue::new(vec![RecordField::new(
            "PACKED",
            Value::Array(ArrayValue::Int32(packed)),
        )]))
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("compressed");
    table
        .save(TableOptions::new(&path).with_data_manager(DataManagerKind::StandardStMan))
        .unwrap();

    let reopened = Table::open(TableOptions::new(&path)).unwrap();
    let selected = reopened
        .column_accessor("DATA")
        .unwrap()
        .array_cells_owned_uncached(&[1, 0])
        .unwrap();
    assert!(selected[1].is_none());
    let rows = reopened.rows().unwrap();
    assert!(rows[0].get("DATA").is_none());
    assert!(reopened.undefined_cells().unwrap()[0].contains("DATA"));
    let Some(Value::Array(ArrayValue::Complex32(data))) = rows[1].get("DATA") else {
        panic!("expected complex DATA");
    };
    assert_eq!(data[[1, 2]], casa_core::Complex32::new(1.0, 2.0));
}

#[test]
fn scaled_complex_rows_inherit_undefined_cells_and_round_each_component() {
    use casa_core::{Complex32, Complex64};
    use ndarray::ShapeBuilder;

    let schema = TableSchema::new(vec![
        ColumnSchema::array_variable("STORED", PrimitiveType::Int16, Some(3)),
        ColumnSchema::array_variable("DATA", PrimitiveType::Complex32, Some(2)),
    ])
    .unwrap();
    let mut table = Table::with_schema(schema);
    table
        .bind_scaled_complex_column(
            "DATA",
            "STORED",
            Complex64::new(0.1, 0.2),
            Complex64::new(-1000.0, 1000.0),
        )
        .unwrap();
    table.add_row(RecordValue::default()).unwrap();
    let pairs =
        ArrayD::from_shape_vec(IxDyn(&[2, 1, 2]).f(), vec![10000, -5000, 10001, -4999]).unwrap();
    table
        .add_row(RecordValue::new(vec![RecordField::new(
            "STORED",
            Value::Array(ArrayValue::Int16(pairs)),
        )]))
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("scaled");
    table
        .save(TableOptions::new(&path).with_data_manager(DataManagerKind::StandardStMan))
        .unwrap();
    let reopened = Table::open(TableOptions::new(&path)).unwrap();
    let column = reopened.column_accessor("DATA").unwrap();
    // ScaledComplexData<Complex, Short> rounds the coefficients and product
    // before the addition. The first pair cancels exactly in both components.
    let expected = ArrayValue::Complex32(
        ArrayD::from_shape_vec(
            IxDyn(&[1, 2]),
            vec![
                Complex32::new(0.0, 0.0),
                Complex32::new(0.10003662, 0.2000122),
            ],
        )
        .unwrap(),
    );
    let selected = column.array_cells_owned_uncached(&[1, 0, 1]).unwrap();
    assert_eq!(selected[0].as_ref(), Some(&expected));
    assert_eq!(selected[1], None);
    assert_eq!(selected[2].as_ref(), Some(&expected));
    let rows = reopened.rows().unwrap();
    assert!(rows[0].get("DATA").is_none());
    assert!(reopened.undefined_cells().unwrap()[0].contains("DATA"));
    assert_eq!(rows[1].get("DATA"), Some(&Value::Array(expected)));
}
