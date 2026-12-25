// SPDX-License-Identifier: LGPL-3.0-or-later
//! Task 1.7: Empty table cross-matrix tests — schema with columns but zero rows.
#![cfg(feature = "cpp-interop-tests")]

use casa_core::{PrimitiveType, RecordValue};
use casa_tables::{ColumnOptions, ColumnSchema, DataManagerKind, TableSchema};
use casa_test_support::CppTableFixture;
use casa_test_support::table_interop::TableFixture;

fn empty_table_fixture(cpp_fixture: CppTableFixture) -> TableFixture {
    let schema = TableSchema::new(vec![
        ColumnSchema::scalar("col_i32", PrimitiveType::Int32),
        ColumnSchema::array_fixed("arr_f32", PrimitiveType::Float32, vec![4])
            .with_options(ColumnOptions {
                direct: true,
                undefined: false,
            })
            .expect("direct fixed array column"),
    ])
    .expect("schema");

    TableFixture {
        schema,
        rows: vec![],
        table_keywords: RecordValue::default(),
        column_keywords: vec![],
        cpp_fixture: Some(cpp_fixture),
        tile_shape: None,
        column_bindings: Vec::new(),
    }
}

#[test]
fn empty_table_aipsio_cross_matrix() {
    empty_table_fixture(CppTableFixture::AipsioEmptyTable)
        .check_default_order(DataManagerKind::StManAipsIO);
}

#[test]
fn empty_table_ssm_cross_matrix() {
    empty_table_fixture(CppTableFixture::SsmEmptyTable)
        .check_default_order(DataManagerKind::StandardStMan);
}
