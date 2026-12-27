// SPDX-License-Identifier: LGPL-3.0-or-later

use casa_core::{ArrayValue, PrimitiveType, RecordField, RecordValue, Value};
use casa_tables::{
    ColumnSchema, DataManagerKind, SelectedArray1DCellsMut, Table, TableOptions, TableSchema,
    TileReadSession,
};

#[test]
fn selected_vectors_keep_row_order_across_tiled_shapes_and_columns() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("vectors.tab");
    let schema = TableSchema::new(vec![
        ColumnSchema::array_variable("WEIGHT", PrimitiveType::Float32, Some(1)),
        ColumnSchema::array_variable("SIGMA", PrimitiveType::Float32, Some(1)),
    ])
    .expect("schema");
    let mut table = Table::with_schema(schema);
    // Each width has its own cube. Both span multiple row tiles and end
    // with a partial tile along the correlation axis.
    for (row, width) in [5, 5, 3, 5, 3, 3, 5, 5, 3].into_iter().enumerate() {
        let field = |name, sign: f32| {
            let values = (1..=width).map(|i| sign * (10 * row + i) as f32).collect();
            RecordField::new(name, Value::Array(ArrayValue::from_f32_vec(values)))
        };
        table
            .add_row(RecordValue::new(vec![
                field("WEIGHT", 1.0),
                field("SIGMA", -1.0),
            ]))
            .expect("add row");
    }
    table
        .save(
            TableOptions::new(&path)
                .with_data_manager(DataManagerKind::TiledShapeStMan)
                .with_tile_shape(vec![2, 3]),
        )
        .expect("save tiled vectors");

    let table = Table::open(TableOptions::new(&path)).expect("open lazy table");
    let mut session = TileReadSession::new();
    let mut values = Vec::new();
    let mut read = |name: &str, rows: &[usize], values: &mut Vec<f32>| {
        table
            .column_accessor(name)
            .expect("column")
            .fill_array_cells_1d_typed_uncached_with_session(
                rows,
                SelectedArray1DCellsMut::Float32(values),
                &mut session,
            )
    };
    let shape = read("WEIGHT", &[7, 1, 7], &mut values).expect("wide vectors");
    assert_eq!((shape.row_count, shape.axis0_count), (3, 5));
    assert_eq!(
        values,
        [
            71., 72., 73., 74., 75., 11., 12., 13., 14., 15., 71., 72., 73., 74., 75.
        ]
    );
    assert!(read("WEIGHT", &[1, 2], &mut values).is_err());
    let shape = read("WEIGHT", &[8, 4, 2, 8], &mut values).expect("narrow vectors");
    assert_eq!((shape.row_count, shape.axis0_count), (4, 3));
    assert_eq!(
        values,
        [81., 82., 83., 41., 42., 43., 21., 22., 23., 81., 82., 83.]
    );
    read("SIGMA", &[8, 2], &mut values).expect("other column");
    assert_eq!(values, [-81., -82., -83., -21., -22., -23.]);
    read("WEIGHT", &[7], &mut values).expect("revisit first cube");
    assert_eq!(values, [71., 72., 73., 74., 75.]);
}
