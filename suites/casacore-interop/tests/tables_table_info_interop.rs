// SPDX-License-Identifier: LGPL-3.0-or-later
//! 2x2 interop tests for TableInfo (Wave 18).
//!
//! Verifies that `table.info` metadata (type + subType) round-trips correctly
//! between Rust and C++ casacore.

#![cfg(feature = "cpp-interop-tests")]

use std::path::Path;

use casa_core::{PrimitiveType, RecordField, RecordValue, ScalarValue};
use casa_tables::{ColumnSchema, DataManagerKind, Table, TableInfo, TableOptions, TableSchema};
use casa_test_support::table_interop::{
    TableFixture, assert_matrix_results, read_and_verify, run_cc_only,
};
use casa_test_support::{CppTableFixture, TableOracle, casacore_oracle_available};

const CPP_FIXTURE: CppTableFixture = CppTableFixture::TableInfoMetadata;

fn table_info_fixture() -> TableFixture {
    let schema =
        TableSchema::new(vec![ColumnSchema::scalar("id", PrimitiveType::Int32)]).expect("schema");

    let rows = vec![RecordValue::new(vec![RecordField::new(
        "id",
        ScalarValue::Int32(1).into(),
    )])];

    TableFixture {
        schema,
        rows,
        table_keywords: RecordValue::default(),
        column_keywords: vec![],
        cpp_fixture: Some(CPP_FIXTURE),
        tile_shape: None,
        column_bindings: Vec::new(),
    }
}

fn expected_info() -> TableInfo {
    TableInfo {
        table_type: "Measurement".to_string(),
        sub_type: "UVFITS".to_string(),
        readme: Vec::new(),
    }
}

fn write_with_info(fixture: &TableFixture, path: &Path) {
    let mut table = Table::from_rows_with_schema(fixture.rows.clone(), fixture.schema.clone())
        .expect("build TableInfo fixture");
    table.set_info(expected_info());
    table
        .save(TableOptions::new(path).with_data_manager(DataManagerKind::StManAipsIO))
        .expect("Rust save with TableInfo");
}

#[track_caller]
fn verify_with_info(fixture: &TableFixture, path: &Path) {
    read_and_verify(fixture, path).expect("TableInfo row verification");
    let table = Table::open(TableOptions::new(path)).expect("reopen TableInfo");
    assert_eq!(table.info(), &expected_info());
}

#[test]
fn table_info_rr() {
    let fixture = table_info_fixture();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rr_info");
    write_with_info(&fixture, &path);
    verify_with_info(&fixture, &path);
}

#[test]
fn table_info_cc() {
    if let Some(result) = run_cc_only(&table_info_fixture()) {
        assert_matrix_results("TableInfo", &[result]);
    } else {
        eprintln!("skipping: C++ casacore unavailable");
    }
}

fn with_cpp_path(name: &str, run: impl FnOnce(&Path)) {
    if casacore_oracle_available() {
        let dir = tempfile::tempdir().unwrap();
        run(&dir.path().join(name));
    } else {
        eprintln!("skipping: C++ casacore unavailable");
    }
}

#[test]
fn table_info_cr() {
    with_cpp_path("cr_info", |path| {
        TableOracle::table_write(CPP_FIXTURE, path).expect("CR: C++ write");
        verify_with_info(&table_info_fixture(), path);
    });
}

#[test]
fn table_info_rc() {
    with_cpp_path("rc_info", |path| {
        write_with_info(&table_info_fixture(), path);
        TableOracle::table_verify(CPP_FIXTURE, path).expect("RC: C++ verify");
    });
}
