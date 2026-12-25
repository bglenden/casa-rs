// SPDX-License-Identifier: LGPL-3.0-or-later
//! Shared fixed and variable array cases for the three storage layouts.

use casa_core::{ArrayValue, PrimitiveType, RecordField, RecordValue};
use casa_tables::{ColumnOptions, ColumnSchema, TableSchema};
use casa_test_support::{CppTableFixture, table_interop::TableFixture};
use ndarray::ShapeBuilder;

pub(crate) fn fixture(
    cpp: CppTableFixture,
    columns: Vec<ColumnSchema>,
    rows: Vec<RecordValue>,
) -> TableFixture {
    TableFixture {
        schema: TableSchema::new(columns).expect("schema"),
        rows,
        table_keywords: RecordValue::default(),
        column_keywords: vec![],
        cpp_fixture: Some(cpp),
        tile_shape: None,
        column_bindings: vec![],
    }
}

pub(crate) fn direct(name: &str, ty: PrimitiveType, shape: &[usize]) -> ColumnSchema {
    ColumnSchema::array_fixed(name, ty, shape.to_vec())
        .with_options(ColumnOptions {
            direct: true,
            undefined: false,
        })
        .expect("direct fixed array column")
}

// The C++ fixtures give the first axis unit stride.
pub(crate) fn array<T>(shape: &[usize], values: Vec<T>) -> ndarray::ArrayD<T> {
    ndarray::ArrayD::from_shape_vec(ndarray::IxDyn(shape).f(), values).unwrap()
}

pub(crate) fn data_row(shape: &[usize], values: Vec<f32>) -> RecordValue {
    let data = ArrayValue::Float32(array(shape, values));
    RecordValue::new(vec![RecordField::new("data", data.into())])
}

pub(crate) fn float_arrays(
    cpp: CppTableFixture,
    shape: &[usize],
    values: Vec<Vec<f32>>,
) -> TableFixture {
    let rows = values
        .into_iter()
        .map(|cells| data_row(shape, cells))
        .collect();
    fixture(
        cpp,
        vec![direct("data", PrimitiveType::Float32, shape)],
        rows,
    )
}

pub(crate) fn fixed_array(cpp: CppTableFixture) -> TableFixture {
    float_arrays(
        cpp,
        &[2, 3],
        vec![
            vec![1., 2., 3., 4., 5., 6.],
            vec![7., 8., 9., 10., 11., 12.],
            vec![0.; 6],
        ],
    )
}
