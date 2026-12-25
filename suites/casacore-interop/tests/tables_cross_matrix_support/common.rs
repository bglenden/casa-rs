// SPDX-License-Identifier: LGPL-3.0-or-later
//! Fixtures shared by StManAipsIO, StandardStMan and IncrementalStMan.
//! Each test selects its own C++ fixture, or None for Rust-only rows.

use casa_core::{Complex32, Complex64, PrimitiveType, RecordField, RecordValue, ScalarValue};
use casa_tables::{ColumnSchema, TableSchema};
use casa_test_support::CppTableFixture;
use casa_test_support::table_interop::TableFixture;

pub(crate) fn scalar_primitives(cpp_fixture: CppTableFixture) -> TableFixture {
    let schema = TableSchema::new(vec![
        ColumnSchema::scalar("col_bool", PrimitiveType::Bool),
        ColumnSchema::scalar("col_i32", PrimitiveType::Int32),
        ColumnSchema::scalar("col_f64", PrimitiveType::Float64),
        ColumnSchema::scalar("col_str", PrimitiveType::String),
    ])
    .expect("schema");

    let rows = [
        (true, 42, 1.5, "hello"),
        (false, -7, -99.5, "world"),
        (true, 0, 0.0, ""),
    ]
    .into_iter()
    .map(|(flag, number, value, text)| {
        RecordValue::new(vec![
            RecordField::new("col_bool", ScalarValue::Bool(flag).into()),
            RecordField::new("col_i32", ScalarValue::Int32(number).into()),
            RecordField::new("col_f64", ScalarValue::Float64(value).into()),
            RecordField::new("col_str", ScalarValue::String(text.into()).into()),
        ])
    })
    .collect();

    let table_keywords = RecordValue::new(vec![RecordField::new(
        "observer",
        ScalarValue::String("test-harness".into()).into(),
    )]);

    TableFixture {
        schema,
        rows,
        table_keywords,
        column_keywords: vec![],
        cpp_fixture: Some(cpp_fixture),
        tile_shape: None,
        column_bindings: Vec::new(),
    }
}

pub(crate) fn complex_scalars(cpp_fixture: CppTableFixture) -> TableFixture {
    let schema = TableSchema::new(vec![
        ColumnSchema::scalar("col_c32", PrimitiveType::Complex32),
        ColumnSchema::scalar("col_c64", PrimitiveType::Complex64),
    ])
    .expect("schema");

    let rows = [
        ((1.0, 2.0), (3.0, 4.0)),
        ((0.0, 0.0), (0.0, 0.0)),
        ((-5.5, 7.25), (-1e10, 1e-10)),
    ]
    .into_iter()
    .map(|((re32, im32), (re64, im64))| {
        let c32 = ScalarValue::Complex32(Complex32::new(re32, im32));
        let c64 = ScalarValue::Complex64(Complex64::new(re64, im64));
        RecordValue::new(vec![
            RecordField::new("col_c32", c32.into()),
            RecordField::new("col_c64", c64.into()),
        ])
    })
    .collect();

    TableFixture {
        schema,
        rows,
        table_keywords: RecordValue::default(),
        column_keywords: vec![],
        cpp_fixture: Some(cpp_fixture),
        tile_shape: None,
        column_bindings: Vec::new(),
    }
}

pub(crate) fn all_numeric_scalars(cpp_fixture: Option<CppTableFixture>) -> TableFixture {
    let schema = TableSchema::new(vec![
        ColumnSchema::scalar("col_u8", PrimitiveType::UInt8),
        ColumnSchema::scalar("col_i16", PrimitiveType::Int16),
        ColumnSchema::scalar("col_u16", PrimitiveType::UInt16),
        ColumnSchema::scalar("col_u32", PrimitiveType::UInt32),
        ColumnSchema::scalar("col_f32", PrimitiveType::Float32),
        ColumnSchema::scalar("col_i64", PrimitiveType::Int64),
    ])
    .expect("schema");

    let rows = [
        (255, -1234, 65535, 100_000, 2.75, i64::MAX),
        (0, 0, 0, 0, 0.0, 0),
        (128, i16::MIN, 32768, u32::MAX, -1e10, i64::MIN),
    ]
    .into_iter()
    .map(|(byte, short, ushort, uint, float, long)| {
        RecordValue::new(vec![
            RecordField::new("col_u8", ScalarValue::UInt8(byte).into()),
            RecordField::new("col_i16", ScalarValue::Int16(short).into()),
            RecordField::new("col_u16", ScalarValue::UInt16(ushort).into()),
            RecordField::new("col_u32", ScalarValue::UInt32(uint).into()),
            RecordField::new("col_f32", ScalarValue::Float32(float).into()),
            RecordField::new("col_i64", ScalarValue::Int64(long).into()),
        ])
    })
    .collect();

    TableFixture {
        schema,
        rows,
        table_keywords: RecordValue::default(),
        column_keywords: vec![],
        cpp_fixture,
        tile_shape: None,
        column_bindings: Vec::new(),
    }
}

pub(crate) fn column_keywords(cpp_fixture: Option<CppTableFixture>) -> TableFixture {
    let schema = TableSchema::new(vec![
        ColumnSchema::scalar("flux", PrimitiveType::Float64),
        ColumnSchema::scalar("id", PrimitiveType::Int32),
    ])
    .expect("schema");

    let rows = [(1.5, 1), (2.7, 2)]
        .into_iter()
        .map(|(flux, id)| {
            RecordValue::new(vec![
                RecordField::new("flux", ScalarValue::Float64(flux).into()),
                RecordField::new("id", ScalarValue::Int32(id).into()),
            ])
        })
        .collect();

    let table_keywords = RecordValue::new(vec![RecordField::new(
        "telescope",
        ScalarValue::String("VLA".into()).into(),
    )]);
    let column_keywords = vec![
        (
            "flux".to_string(),
            RecordValue::new(vec![
                RecordField::new("unit", ScalarValue::String("Jy".into()).into()),
                RecordField::new("ref_frame", ScalarValue::String("LSRK".into()).into()),
            ]),
        ),
        (
            "id".to_string(),
            RecordValue::new(vec![RecordField::new(
                "description",
                ScalarValue::String("source identifier".into()).into(),
            )]),
        ),
    ];

    TableFixture {
        schema,
        rows,
        table_keywords,
        column_keywords,
        cpp_fixture,
        tile_shape: None,
        column_bindings: Vec::new(),
    }
}
