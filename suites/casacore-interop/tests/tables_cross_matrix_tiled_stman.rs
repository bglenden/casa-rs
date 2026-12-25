// SPDX-License-Identifier: LGPL-3.0-or-later
#![cfg(feature = "cpp-interop-tests")]

use casa_core::{
    ArrayValue, Complex32, Complex64, PrimitiveType, RecordField, RecordValue, ScalarValue, Value,
};
use casa_tables::{ColumnSchema, DataManagerKind, TableSchema};
use casa_test_support::CppTableFixture;
use casa_test_support::table_interop::TableFixture;
#[path = "tables_cross_matrix_support/arrays.rs"]
mod arrays;
use arrays::{data_row, direct};

fn tiled_column_stman_fixture() -> TableFixture {
    TableFixture {
        tile_shape: Some(vec![2, 3, 2]),
        ..arrays::fixed_array(CppTableFixture::TiledColumnStMan)
    }
}

fn tiled_shape_stman_fixture() -> TableFixture {
    let schema = TableSchema::new(vec![ColumnSchema::array_variable(
        "data",
        PrimitiveType::Float32,
        Some(2),
    )])
    .expect("schema");

    let rows = vec![
        data_row(&[2, 3], vec![1.0, 2.0, 3.0, 4.0, 5.0, 6.0]),
        data_row(&[3, 2], vec![10.0, 11.0, 12.0, 13.0, 14.0, 15.0]),
        data_row(&[3, 2], vec![20.0, 21.0, 22.0, 23.0, 24.0, 25.0]),
        data_row(&[2, 3], vec![30.0, 31.0, 32.0, 33.0, 34.0, 35.0]),
    ];

    TableFixture {
        schema,
        rows,
        table_keywords: RecordValue::default(),
        column_keywords: vec![],
        cpp_fixture: Some(CppTableFixture::TiledShapeStMan),
        tile_shape: Some(vec![2, 3, 2]),
        column_bindings: Vec::new(),
    }
}

fn tiled_cell_stman_fixture() -> TableFixture {
    let schema = TableSchema::new(vec![ColumnSchema::array_variable(
        "data",
        PrimitiveType::Float32,
        Some(2),
    )])
    .expect("schema");

    let rows = vec![
        data_row(&[2, 3], vec![1.0, 2.0, 3.0, 4.0, 5.0, 6.0]),
        data_row(
            &[4, 2],
            vec![10.0, 11.0, 12.0, 13.0, 14.0, 15.0, 16.0, 17.0],
        ),
        data_row(
            &[3, 3],
            vec![20.0, 21.0, 22.0, 23.0, 24.0, 25.0, 26.0, 27.0, 28.0],
        ),
    ];

    TableFixture {
        schema,
        rows,
        table_keywords: RecordValue::default(),
        column_keywords: vec![],
        cpp_fixture: Some(CppTableFixture::TiledCellStMan),
        tile_shape: Some(vec![4, 4]),
        column_bindings: Vec::new(),
    }
}

fn tiled_column_3d_array_fixture() -> TableFixture {
    let values = vec![
        (1..=24).map(|v| v as f32).collect(),
        (25..=48).map(|v| v as f32).collect(),
        vec![0.; 24],
    ];
    TableFixture {
        tile_shape: Some(vec![2, 3, 2, 2]),
        ..arrays::float_arrays(CppTableFixture::TiledColumn3DArray, &[2, 3, 4], values)
    }
}

#[test]
fn tiled_column_stman_cross_matrix() {
    tiled_column_stman_fixture().check_all_orders(DataManagerKind::TiledColumnStMan);
}

#[test]
fn tiled_shape_stman_cross_matrix() {
    tiled_shape_stman_fixture().check_all_orders(DataManagerKind::TiledShapeStMan);
}

#[test]
fn tiled_cell_stman_cross_matrix() {
    tiled_cell_stman_fixture().check_all_orders(DataManagerKind::TiledCellStMan);
}

#[test]
fn tiled_column_3d_array_cross_matrix() {
    tiled_column_3d_array_fixture().check_default_order(DataManagerKind::TiledColumnStMan);
}

// --- RR-only fixtures for expanded type coverage ---

// All numeric array types with uniform shape [4] (required by TiledColumnStMan).
fn tiled_all_numeric_arrays_fixture() -> TableFixture {
    let schema = TableSchema::new(vec![
        direct("arr_i16", PrimitiveType::Int16, &[4]),
        direct("arr_i32", PrimitiveType::Int32, &[4]),
        direct("arr_f64", PrimitiveType::Float64, &[4]),
        direct("arr_i64", PrimitiveType::Int64, &[4]),
    ])
    .expect("schema");

    let rows = [
        (
            vec![1, 2, 3, 4],
            vec![100, 200, 300, 400],
            vec![1.1, 2.2, 3.3, 4.4],
            vec![i64::MAX, i64::MIN, 0, 1],
        ),
        (
            vec![i16::MIN, i16::MAX, 0, -1],
            vec![-1, -2, -3, -4],
            vec![-1e10, 0.0, 1e-10, 1e10],
            vec![0; 4],
        ),
        (vec![0; 4], vec![0; 4], vec![0.0; 4], vec![0; 4]),
    ]
    .into_iter()
    .map(|(short, int, double, long)| {
        RecordValue::new(vec![
            RecordField::new("arr_i16", ArrayValue::from_i16_vec(short).into()),
            RecordField::new("arr_i32", ArrayValue::from_i32_vec(int).into()),
            RecordField::new("arr_f64", ArrayValue::from_f64_vec(double).into()),
            RecordField::new("arr_i64", ArrayValue::from_i64_vec(long).into()),
        ])
    })
    .collect();

    TableFixture {
        schema,
        rows,
        table_keywords: RecordValue::default(),
        column_keywords: vec![],
        cpp_fixture: None,
        tile_shape: Some(vec![4, 2]),
        column_bindings: Vec::new(),
    }
}

// Complex array types with uniform shape [2].
fn tiled_complex_arrays_fixture() -> TableFixture {
    let schema = TableSchema::new(vec![
        direct("arr_c32", PrimitiveType::Complex32, &[2]),
        direct("arr_c64", PrimitiveType::Complex64, &[2]),
    ])
    .expect("schema");

    let rows = [
        (
            vec![Complex32::new(1.0, 2.0), Complex32::new(3.0, 4.0)],
            vec![Complex64::new(5.0, 6.0), Complex64::new(7.0, 8.0)],
        ),
        (
            vec![Complex32::new(0.0, 0.0); 2],
            vec![Complex64::new(0.0, 0.0); 2],
        ),
        (
            vec![Complex32::new(-5.5, 7.25), Complex32::new(1e3, -1e3)],
            vec![Complex64::new(-1e10, 1e-10), Complex64::new(1e10, -1e-10)],
        ),
    ]
    .into_iter()
    .map(|(single, double)| {
        RecordValue::new(vec![
            RecordField::new("arr_c32", ArrayValue::from_complex32_vec(single).into()),
            RecordField::new("arr_c64", ArrayValue::from_complex64_vec(double).into()),
        ])
    })
    .collect();

    TableFixture {
        schema,
        rows,
        table_keywords: RecordValue::default(),
        column_keywords: vec![],
        cpp_fixture: None,
        tile_shape: Some(vec![2, 2]),
        column_bindings: Vec::new(),
    }
}

// Table keywords with a Float32 [2] column.
fn tiled_table_keywords_fixture() -> TableFixture {
    let schema =
        TableSchema::new(vec![direct("data", PrimitiveType::Float32, &[2])]).expect("schema");

    let rows = vec![
        data_row(&[2], vec![1.0, 2.0]),
        data_row(&[2], vec![3.0, 4.0]),
    ];

    let table_keywords = RecordValue::new(vec![
        RecordField::new(
            "telescope",
            Value::Scalar(ScalarValue::String("ALMA".to_string())),
        ),
        RecordField::new("version", Value::Scalar(ScalarValue::Int32(3))),
    ]);

    TableFixture {
        schema,
        rows,
        table_keywords,
        column_keywords: vec![],
        cpp_fixture: None,
        tile_shape: Some(vec![2, 2]),
        column_bindings: Vec::new(),
    }
}

// Column keywords with two Float64 [4] columns.
fn tiled_column_keywords_fixture() -> TableFixture {
    let schema = TableSchema::new(vec![
        direct("flux", PrimitiveType::Float64, &[4]),
        direct("data", PrimitiveType::Float64, &[4]),
    ])
    .expect("schema");

    let rows = [
        (vec![1.1, 2.2, 3.3, 4.4], vec![10.0, 20.0, 30.0, 40.0]),
        (vec![5.5, 6.6, 7.7, 8.8], vec![50.0, 60.0, 70.0, 80.0]),
    ]
    .into_iter()
    .map(|(flux, data)| {
        RecordValue::new(vec![
            RecordField::new("flux", ArrayValue::from_f64_vec(flux).into()),
            RecordField::new("data", ArrayValue::from_f64_vec(data).into()),
        ])
    })
    .collect();

    let table_keywords = RecordValue::new(vec![RecordField::new(
        "telescope",
        Value::Scalar(ScalarValue::String("VLA".to_string())),
    )]);

    let column_keywords = vec![
        (
            "flux".to_string(),
            RecordValue::new(vec![RecordField::new(
                "unit",
                Value::Scalar(ScalarValue::String("Jy".to_string())),
            )]),
        ),
        (
            "data".to_string(),
            RecordValue::new(vec![RecordField::new(
                "description",
                Value::Scalar(ScalarValue::String("raw visibilities".to_string())),
            )]),
        ),
    ];

    TableFixture {
        schema,
        rows,
        table_keywords,
        column_keywords,
        cpp_fixture: None,
        tile_shape: Some(vec![4, 2]),
        column_bindings: Vec::new(),
    }
}

#[test]
fn tiled_all_numeric_arrays_rr() {
    tiled_all_numeric_arrays_fixture().check_all_orders(DataManagerKind::TiledColumnStMan);
}

#[test]
fn tiled_complex_arrays_rr() {
    tiled_complex_arrays_fixture().check_all_orders(DataManagerKind::TiledColumnStMan);
}

#[test]
fn tiled_table_keywords_rr() {
    tiled_table_keywords_fixture().check_all_orders(DataManagerKind::TiledColumnStMan);
}

#[test]
fn tiled_column_keywords_rr() {
    tiled_column_keywords_fixture().check_all_orders(DataManagerKind::TiledColumnStMan);
}
