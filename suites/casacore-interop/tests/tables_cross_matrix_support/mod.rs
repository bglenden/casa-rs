// SPDX-License-Identifier: LGPL-3.0-or-later
//! Additional fixtures shared only by StManAipsIO and StandardStMan.

pub(crate) mod arrays;
mod common;
use arrays::{array, direct, fixture};
pub(crate) use common::{all_numeric_scalars, column_keywords, complex_scalars, scalar_primitives};

use casa_core::{
    ArrayValue, Complex32, Complex64, PrimitiveType, RecordField, RecordValue, ScalarValue, Value,
};
use casa_tables::{ColumnSchema, DataManagerKind, Table, TableOptions};
use casa_test_support::table_interop::TableFixture;
use casa_test_support::{CppTableFixture, TableOracle};

pub(crate) fn scalar_table() -> Table {
    let fixture = scalar_primitives(CppTableFixture::ScalarPrimitives);
    Table::from_rows_with_schema(fixture.rows, fixture.schema).unwrap()
}

#[track_caller]
fn verify_mutation(table: Table, manager: DataManagerKind, expected: CppTableFixture) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("table");
    table
        .save(TableOptions::new(&path).with_data_manager(manager))
        .unwrap();
    let reopened = Table::open(TableOptions::new(&path)).unwrap();
    assert_eq!(reopened.schema(), table.schema(), "{expected:?} schema");
    assert_eq!(
        reopened.rows().unwrap(),
        table.rows().unwrap(),
        "{expected:?} rows"
    );

    if casa_test_support::casacore_oracle_available() {
        TableOracle::table_verify(expected, &path)
            .unwrap_or_else(|e| panic!("{expected:?}: C++ verify failed: {e}"));
    }
}

pub(crate) fn check_add_column(manager: DataManagerKind) {
    let mut table = scalar_table();
    let value = Value::Scalar(ScalarValue::Float32(42.0));
    table
        .add_column(
            ColumnSchema::scalar("extra", PrimitiveType::Float32),
            Some(value.clone()),
        )
        .unwrap();
    assert_eq!(table.schema().unwrap().columns().len(), 5);
    for row in table.rows().unwrap() {
        assert_eq!(row.get("extra"), Some(&value));
    }
    verify_mutation(table, manager, CppTableFixture::MutationAddedColumn);
}

pub(crate) fn check_remove_column(manager: DataManagerKind) {
    let mut table = scalar_table();
    table.remove_column("col_str").unwrap();
    let schema = table.schema().unwrap();
    assert_eq!(schema.columns().len(), 3);
    assert!(!schema.contains_column("col_str"));
    verify_mutation(table, manager, CppTableFixture::MutationRemovedColumn);
}

pub(crate) fn check_remove_rows(manager: DataManagerKind) {
    let mut table = scalar_table();
    table.remove_rows(&[1]).unwrap();
    let rows = table.rows().unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(
        rows[0].get("col_i32"),
        Some(&Value::Scalar(ScalarValue::Int32(42)))
    );
    assert_eq!(
        rows[1].get("col_i32"),
        Some(&Value::Scalar(ScalarValue::Int32(0)))
    );
    verify_mutation(table, manager, CppTableFixture::MutationRemovedRows);
}

pub(crate) fn keywords(cpp: CppTableFixture) -> TableFixture {
    let rows = [1, 2]
        .map(|id| RecordValue::new(vec![RecordField::new("id", ScalarValue::Int32(id).into())]));
    TableFixture {
        table_keywords: RecordValue::new(vec![
            RecordField::new("telescope", ScalarValue::String("ALMA".into()).into()),
            RecordField::new("version", ScalarValue::Int32(3).into()),
        ]),
        ..fixture(
            cpp,
            vec![ColumnSchema::scalar("id", PrimitiveType::Int32)],
            rows.into(),
        )
    }
}

pub(crate) fn unsigned_arrays(cpp: CppTableFixture) -> TableFixture {
    let columns = vec![
        direct("arr_u8", PrimitiveType::UInt8, &[4]),
        direct("arr_u16", PrimitiveType::UInt16, &[4]),
        direct("arr_u32", PrimitiveType::UInt32, &[4]),
    ];
    let rows = [
        (
            [255, 128, 0, 1],
            [65535, 32768, 0, 1],
            [u32::MAX, 100_000, 0, 1],
        ),
        ([0; 4], [0; 4], [0; 4]),
        ([1, 2, 3, 4], [100, 200, 300, 400], [1000, 2000, 3000, 4000]),
    ]
    .map(|(u8s, u16s, u32s)| {
        RecordValue::new(vec![
            RecordField::new("arr_u8", ArrayValue::UInt8(array(&[4], u8s.into())).into()),
            RecordField::new(
                "arr_u16",
                ArrayValue::UInt16(array(&[4], u16s.into())).into(),
            ),
            RecordField::new(
                "arr_u32",
                ArrayValue::UInt32(array(&[4], u32s.into())).into(),
            ),
        ])
    });
    fixture(cpp, columns, rows.into())
}

pub(crate) fn string_array(cpp: CppTableFixture) -> TableFixture {
    let column = direct("arr_str", PrimitiveType::String, &[3]);
    let rows = [
        ["alpha", "beta", "gamma"],
        ["", "", ""],
        ["hello world", "café", "line\nnewline"],
    ]
    .map(|texts| {
        let data = ArrayValue::String(array(&[3], texts.map(str::to_owned).into()));
        RecordValue::new(vec![RecordField::new("arr_str", data.into())])
    });
    fixture(cpp, vec![column], rows.into())
}

pub(crate) fn complex64_2d_array(cpp: CppTableFixture) -> TableFixture {
    let column = direct("arr_c64", PrimitiveType::Complex64, &[2, 2]);
    let rows = [
        [(1., 2.), (3., 4.), (5., 6.), (7., 8.)],
        [(0., 0.); 4],
        [(-1., 0.5), (1e10, -1e10), (0., 0.), (-0.25, 0.75)],
    ]
    .map(|pairs| {
        let values = pairs.map(|(re, im)| Complex64::new(re, im));
        let data = ArrayValue::Complex64(array(&[2, 2], values.into()));
        RecordValue::new(vec![RecordField::new("arr_c64", data.into())])
    });
    fixture(cpp, vec![column], rows.into())
}

pub(crate) fn typed_arrays(cpp: CppTableFixture) -> TableFixture {
    let mut columns = vec![
        direct("arr_i32", PrimitiveType::Int32, &[4]),
        direct("arr_f64", PrimitiveType::Float64, &[2, 2]),
    ];
    let mut rows = [
        ([10, 20, 30, 40], [1.1, 2.2, 3.3, 4.4]),
        ([-1, -2, -3, -4], [5.5, 6.6, 7.7, 8.8]),
        ([0; 4], [0.; 4]),
    ]
    .map(|(ints, floats)| {
        RecordValue::new(vec![
            RecordField::new(
                "arr_i32",
                ArrayValue::Int32(array(&[4], ints.into())).into(),
            ),
            RecordField::new(
                "arr_f64",
                ArrayValue::Float64(array(&[2, 2], floats.into())).into(),
            ),
        ])
    });
    match cpp {
        CppTableFixture::AipsioTypedArrays => {
            columns.push(direct("arr_f32", PrimitiveType::Float32, &[3]));
            columns.push(ColumnSchema::array_variable(
                "arr_optional",
                PrimitiveType::Float64,
                Some(1),
            ));
            let floats = [[1.5, 2.5, 3.5], [-1.5, -2.5, -3.5], [0.; 3]];
            for (row, values) in rows.iter_mut().zip(floats) {
                let data = ArrayValue::Float32(array(&[3], values.into()));
                row.push(RecordField::new("arr_f32", data.into()));
            }
            // The middle row deliberately leaves this cell undefined.
            for (index, values) in [(0, vec![12.5]), (2, vec![-7.25, -7.25])] {
                let data = ArrayValue::Float64(array(&[values.len()], values));
                rows[index].push(RecordField::new("arr_optional", data.into()));
            }
        }
        CppTableFixture::SsmTypedArrays => {
            columns.push(direct("arr_c32", PrimitiveType::Complex32, &[2]));
            let pairs = [[(1., 2.), (3., 4.)], [(-1., -2.), (0., 0.)], [(0., 0.); 2]];
            for (row, values) in rows.iter_mut().zip(pairs) {
                let complex = values.map(|(re, im)| Complex32::new(re, im));
                let data = ArrayValue::Complex32(array(&[2], complex.into()));
                row.push(RecordField::new("arr_c32", data.into()));
            }
        }
        _ => panic!("unexpected typed-array fixture: {cpp:?}"),
    }
    fixture(cpp, columns, rows.into())
}
