// SPDX-License-Identifier: LGPL-3.0-or-later

use std::path::Path;

use casa_core::{ArrayValue, Complex32, PrimitiveType, RecordField, RecordValue, Value};
use casa_tables::{ColumnSchema, DataManagerKind, Table, TableError, TableOptions, TableSchema};
use ndarray::Array2;

fn save_visibilities(path: &Path, last_flags: (usize, usize)) -> Result<(), TableError> {
    let schema = TableSchema::new(vec![
        ColumnSchema::array_variable("DATA", PrimitiveType::Complex32, Some(2)),
        ColumnSchema::array_variable("FLAG", PrimitiveType::Bool, Some(2)),
    ])
    .expect("schema");
    let mut table = Table::with_schema(schema);
    for (row, shape) in [(4, 7), (3, 5), (4, 7), (3, 5)].into_iter().enumerate() {
        let data = Array2::from_elem(shape, Complex32::new(row as f32, -1.0));
        let flags = Array2::from_elem(if row == 3 { last_flags } else { shape }, true);
        table
            .add_row(RecordValue::new(vec![
                RecordField::new("DATA", Value::Array(ArrayValue::Complex32(data.into_dyn()))),
                RecordField::new("FLAG", Value::Array(ArrayValue::Bool(flags.into_dyn()))),
            ]))
            .expect("valid variable-shape cells");
    }
    table.save(
        TableOptions::new(path)
            .with_data_manager(DataManagerKind::TiledShapeStMan)
            .with_tile_shape(vec![3, 3, 3]),
    )
}

#[test]
fn tiled_shape_allows_different_rows_but_requires_matching_data_columns() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("matching.tab");
    save_visibilities(&path, (3, 5)).expect("matching columns");
    let reopened = Table::open(TableOptions::new(&path)).expect("open");
    let flags = reopened.cell_accessor(3, "FLAG").expect("FLAG");
    assert_eq!(
        flags.array().expect("flags"),
        &ArrayValue::Bool(Array2::from_elem((3, 5), true).into_dyn())
    );

    // A different element count used to zero-fill the cell. With equal
    // counts the writer silently assigned the first column's dimensions.
    for shape in [(3, 4), (5, 3)] {
        let path = dir.path().join(format!("bad-{shape:?}.tab"));
        let err = save_visibilities(&path, shape).expect_err("incompatible FLAG shape");
        let message = err.to_string();
        assert!(
            message.contains("FLAG") && message.contains("row 3"),
            "{message}"
        );
        assert!(!path.join("table.dat").exists());
    }
}
