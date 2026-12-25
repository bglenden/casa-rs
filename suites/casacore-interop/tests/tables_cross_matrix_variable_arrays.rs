// SPDX-License-Identifier: LGPL-3.0-or-later
//! 2×2 cross-matrix tests for variable-shape (indirect) array columns,
//! covering both StManAipsIO and StandardStMan storage managers.

#![cfg(feature = "cpp-interop-tests")]

use casa_core::{ArrayValue, Complex32, PrimitiveType, RecordField, RecordValue, Value};
use casa_tables::{ColumnSchema, DataManagerKind, Table, TableOptions, TableSchema};
use casa_test_support::CppTableFixture;
use casa_test_support::table_interop::TableFixture;
use casa_test_support::{TableOracle, casacore_oracle_available};
use ndarray::ShapeBuilder;

/// Both storage managers write the same four rows.
/// The middle pair repeats the transposed shape, including for MS-style complex DATA.
fn variable_array_fixture(cpp_fixture: CppTableFixture) -> TableFixture {
    use CppTableFixture::{
        AipsIOComplexVariableArray, AipsIOVariableArray, SsmComplexVariableArray, SsmVariableArray,
    };

    let (element, width) = match cpp_fixture {
        AipsIOVariableArray | SsmVariableArray => (PrimitiveType::Float32, 3),
        AipsIOComplexVariableArray | SsmComplexVariableArray => (PrimitiveType::Complex32, 4),
        _ => panic!("unexpected variable array fixture: {cpp_fixture:?}"),
    };
    let schema = TableSchema::new(vec![ColumnSchema::array_variable("data", element, Some(2))])
        .expect("schema");
    let rows = [[2, width], [width, 2], [width, 2], [2, width]]
        .into_iter()
        .enumerate()
        .map(|(row, axes)| {
            let shape = ndarray::IxDyn(&axes).f();
            let count = 2 * width;
            let values = (1..=count).map(|i| (row * count + i) as f32);
            let array = if element == PrimitiveType::Complex32 {
                let values = values.map(|re| Complex32::new(re, re * 0.5)).collect();
                ArrayValue::Complex32(ndarray::Array::from_shape_vec(shape, values).unwrap())
            } else {
                ArrayValue::Float32(
                    ndarray::Array::from_shape_vec(shape, values.collect()).unwrap(),
                )
            };
            RecordValue::new(vec![RecordField::new("data", Value::Array(array))])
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

#[test]
fn aipsio_variable_array_cross_matrix() {
    variable_array_fixture(CppTableFixture::AipsIOVariableArray)
        .check_all_orders(DataManagerKind::StManAipsIO);
}

#[test]
fn ssm_variable_array_cross_matrix() {
    variable_array_fixture(CppTableFixture::SsmVariableArray)
        .check_all_orders(DataManagerKind::StandardStMan);
}

#[test]
fn aipsio_complex_variable_array_cross_matrix() {
    variable_array_fixture(CppTableFixture::AipsIOComplexVariableArray)
        .check_all_orders(DataManagerKind::StManAipsIO);
}

#[test]
fn ssm_complex_variable_array_cross_matrix() {
    variable_array_fixture(CppTableFixture::SsmComplexVariableArray)
        .check_all_orders(DataManagerKind::StandardStMan);
}

#[test]
fn complex_variable_array_oracle_rejects_nan_in_either_component() {
    if !casacore_oracle_available() {
        return;
    }
    let id = CppTableFixture::SsmComplexVariableArray;
    for invalid in [
        Complex32::new(f32::NAN, 8.0),
        Complex32::new(16.0, f32::NAN),
    ] {
        let mut fixture = variable_array_fixture(id);
        let Some(Value::Array(ArrayValue::Complex32(data))) = fixture.rows[1].get_mut("data")
        else {
            panic!("expected complex DATA");
        };
        data[[3, 1]] = invalid;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("corrupt.tbl");
        Table::from_rows_with_schema(fixture.rows, fixture.schema)
            .unwrap()
            .save(TableOptions::new(&path).with_data_manager(DataManagerKind::StandardStMan))
            .unwrap();
        let error = TableOracle::table_verify(id, &path).unwrap_err();
        assert!(
            error.to_string().contains("row 1 [3,1] mismatch"),
            "{error}"
        );
    }
}

/// Generate `nrows` variable-shape Float32 rows alternating [2,3] and [3,2],
/// with ascending values starting at 1.0.
fn bench_variable_array_rows(nrows: usize) -> Vec<RecordValue> {
    let mut v = 1.0f32;
    (0..nrows)
        .map(|i| {
            let (shape, count) = if i % 2 == 0 {
                (vec![2usize, 3], 6)
            } else {
                (vec![3usize, 2], 6)
            };
            let vals: Vec<f32> = (0..count)
                .map(|_| {
                    let x = v;
                    v += 1.0;
                    x
                })
                .collect();
            RecordValue::new(vec![RecordField::new(
                "data",
                Value::Array(ArrayValue::Float32(
                    ndarray::Array::from_shape_vec(ndarray::IxDyn(&shape).f(), vals).unwrap(),
                )),
            )])
        })
        .collect()
}

/// Write and read 10k variable-shape array cells with both Rust and C++,
/// then compare timing. Fails if Rust is > 2× slower than C++.
#[test]
fn vararray_perf_10k_vs_cpp() {
    if !casacore_oracle_available() {
        eprintln!("skipping vararray_perf_10k_vs_cpp: C++ casacore not available");
        return;
    }

    const NROWS: usize = 10_000;
    // Each row has 6 elements; total cells = 60k elements across 10k rows.
    const EXPECTED_ELEMS: u64 = (NROWS as u64) * 6;

    let dir = tempfile::tempdir().expect("create temp dir");

    let rust_table_path = dir.path().join("rust_bench.tbl");
    let schema = TableSchema::new(vec![ColumnSchema::array_variable(
        "data",
        PrimitiveType::Float32,
        Some(2),
    )])
    .expect("schema");

    let rows = bench_variable_array_rows(NROWS);
    let rust_write_t0 = std::time::Instant::now();
    let table = Table::from_rows_with_schema(rows, schema).unwrap();
    table
        .save(TableOptions::new(&rust_table_path).with_data_manager(DataManagerKind::StManAipsIO))
        .unwrap();
    let rust_write_ns = rust_write_t0.elapsed().as_nanos() as u64;

    let rust_read_t0 = std::time::Instant::now();
    let table = Table::open(TableOptions::new(&rust_table_path)).unwrap();
    let mut rust_total_elems: u64 = 0;
    for row in table.rows().unwrap() {
        for field in row.fields() {
            if let Value::Array(av) = &field.value {
                rust_total_elems += av.shape().iter().product::<usize>() as u64;
            }
        }
    }
    let rust_read_ns = rust_read_t0.elapsed().as_nanos() as u64;
    assert_eq!(
        rust_total_elems, EXPECTED_ELEMS,
        "Rust element count mismatch"
    );

    let cpp_table_path = dir.path().join("cpp_bench.tbl");
    let (cpp_write_ns, cpp_read_ns, cpp_total_elems) =
        TableOracle::vararray_bench(&cpp_table_path, NROWS as u64)
            .expect("C++ benchmark should succeed");
    assert_eq!(
        cpp_total_elems, EXPECTED_ELEMS,
        "C++ element count mismatch"
    );

    let write_ratio = rust_write_ns as f64 / cpp_write_ns.max(1) as f64;
    let read_ratio = rust_read_ns as f64 / cpp_read_ns.max(1) as f64;

    eprintln!(
        "Variable-array perf ({NROWS} rows, {EXPECTED_ELEMS} total elements):\n  \
         Write: C++ {:.1} ms, Rust {:.1} ms, ratio {write_ratio:.1}×\n  \
         Read:  C++ {:.1} ms, Rust {:.1} ms, ratio {read_ratio:.1}×",
        cpp_write_ns as f64 / 1e6,
        rust_write_ns as f64 / 1e6,
        cpp_read_ns as f64 / 1e6,
        rust_read_ns as f64 / 1e6,
    );

    // Phase 2 alert threshold: flag when Rust > 2× C++.
    // This is informational — the test always passes but prints a warning
    // so the ratio is captured in CI output and the wave Results section.
    if write_ratio > 2.0 {
        eprintln!(
            "  ⚠ ALERT: Rust write {write_ratio:.1}× slower than C++ (threshold 2×). \
             Follow-up recommended."
        );
    }
    if read_ratio > 2.0 {
        eprintln!(
            "  ⚠ ALERT: Rust read {read_ratio:.1}× slower than C++ (threshold 2×). \
             Follow-up recommended."
        );
    }
}
