// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

#[test]
fn slicer_contiguous_2d() {
    use super::super::Slicer;
    let s = Slicer::contiguous(vec![0, 1], vec![2, 3]).unwrap();
    assert_eq!(s.ndim(), 2);
    assert_eq!(s.start(), &[0, 1]);
    assert_eq!(s.end(), &[2, 3]);
    assert_eq!(s.stride(), &[1, 1]);
}

#[test]
fn slicer_rejects_zero_stride() {
    use super::super::Slicer;
    assert!(Slicer::new(vec![0], vec![5], vec![0]).is_err());
}

#[test]
fn slicer_rejects_start_gt_end() {
    use super::super::Slicer;
    assert!(Slicer::new(vec![5], vec![3], vec![1]).is_err());
}

#[test]
fn get_cell_slice_2d() {
    use super::super::Slicer;
    use casa_core::ArrayD;
    use ndarray::IxDyn;

    let schema = TableSchema::new(vec![ColumnSchema::array_fixed(
        "data",
        PrimitiveType::Float64,
        vec![3, 4],
    )])
    .unwrap();
    let mut table = Table::with_schema(schema);

    // 3x4 array filled with value = row*10 + col
    let arr: ArrayD<f64> =
        ArrayD::from_shape_fn(IxDyn(&[3, 4]), |idx| (idx[0] * 10 + idx[1]) as f64);
    table
        .add_row(RecordValue::new(vec![RecordField::new(
            "data",
            Value::Array(ArrayValue::Float64(arr)),
        )]))
        .unwrap();

    // Slice rows 1..3, cols 2..4
    let slicer = Slicer::contiguous(vec![1, 2], vec![3, 4]).unwrap();
    let sliced = table.get_cell_slice("data", 0, &slicer).unwrap();

    match sliced {
        Value::Array(ArrayValue::Float64(a)) => {
            assert_eq!(a.shape(), &[2, 2]);
            assert_eq!(a[[0, 0]], 12.0); // row=1, col=2
            assert_eq!(a[[0, 1]], 13.0); // row=1, col=3
            assert_eq!(a[[1, 0]], 22.0); // row=2, col=2
            assert_eq!(a[[1, 1]], 23.0); // row=2, col=3
        }
        other => panic!("expected Float64 array, got {other:?}"),
    }
}

#[test]
fn put_cell_slice_2d() {
    use super::super::Slicer;
    use casa_core::ArrayD;
    use ndarray::IxDyn;

    let schema = TableSchema::new(vec![ColumnSchema::array_fixed(
        "data",
        PrimitiveType::Float64,
        vec![3, 4],
    )])
    .unwrap();
    let mut table = Table::with_schema(schema);

    let arr: ArrayD<f64> = ArrayD::zeros(IxDyn(&[3, 4]));
    table
        .add_row(RecordValue::new(vec![RecordField::new(
            "data",
            Value::Array(ArrayValue::Float64(arr)),
        )]))
        .unwrap();

    // Write 99.0 into the [1..3, 0..2] sub-region
    let patch: ArrayD<f64> = ArrayD::from_elem(IxDyn(&[2, 2]), 99.0);
    let slicer = Slicer::contiguous(vec![1, 0], vec![3, 2]).unwrap();
    table
        .put_cell_slice("data", 0, &slicer, &ArrayValue::Float64(patch))
        .unwrap();

    match table_cell(&table, 0, "data").unwrap().unwrap() {
        Value::Array(ArrayValue::Float64(a)) => {
            assert_eq!(a[[0, 0]], 0.0); // untouched
            assert_eq!(a[[1, 0]], 99.0); // patched
            assert_eq!(a[[2, 1]], 99.0); // patched
            assert_eq!(a[[0, 3]], 0.0); // untouched
        }
        other => panic!("expected Float64 array, got {other:?}"),
    }
}

#[test]
fn get_cell_slice_with_stride() {
    use super::super::Slicer;
    use casa_core::ArrayD;
    use ndarray::IxDyn;

    let schema = TableSchema::new(vec![ColumnSchema::array_fixed(
        "data",
        PrimitiveType::Int32,
        vec![6],
    )])
    .unwrap();
    let mut table = Table::with_schema(schema);

    let arr: ArrayD<i32> = ArrayD::from_shape_fn(IxDyn(&[6]), |idx| idx[0] as i32);
    table
        .add_row(RecordValue::new(vec![RecordField::new(
            "data",
            Value::Array(ArrayValue::Int32(arr)),
        )]))
        .unwrap();

    // Every other element: [0, 2, 4]
    let slicer = Slicer::new(vec![0], vec![6], vec![2]).unwrap();
    let sliced = table.get_cell_slice("data", 0, &slicer).unwrap();

    match sliced {
        Value::Array(ArrayValue::Int32(a)) => {
            assert_eq!(a.as_slice().unwrap(), &[0, 2, 4]);
        }
        other => panic!("expected Int32 array, got {other:?}"),
    }
}

#[test]
fn column_slice_with_max_stride_selects_the_first_element_in_each_range() {
    use super::super::Slicer;
    let table = Table::from_rows(vec![
        row_with_fixed_arrays(0, &[0, 1, 2, 3], &[4]),
        row_with_fixed_arrays(1, &[10, 11, 12, 13], &[14]),
    ]);
    let slicer = Slicer::new(vec![1], vec![4], vec![usize::MAX]).unwrap();
    assert_eq!(
        table
            .get_column_slice("data", RowRange::new(0, 2), &slicer)
            .unwrap(),
        [
            Value::Array(ArrayValue::from_i32_vec(vec![1])),
            Value::Array(ArrayValue::from_i32_vec(vec![11])),
        ]
    );
}

#[test]
fn put_cell_slice_with_stride_above_isize_max_updates_only_the_start() {
    use super::super::Slicer;
    let mut table = Table::from_rows(vec![row_with_fixed_arrays(0, &[0, 1, 2, 3], &[4])]);
    let slicer = Slicer::new(vec![1], vec![4], vec![isize::MAX as usize + 1]).unwrap();
    table
        .put_cell_slice("data", 0, &slicer, &ArrayValue::from_i32_vec(vec![9]))
        .unwrap();
    assert_eq!(
        table_array(&table, 0, "data").unwrap(),
        &ArrayValue::from_i32_vec(vec![0, 9, 2, 3])
    );
}

#[test]
fn get_cell_slice_scalar_cell_fails() {
    use super::super::Slicer;

    let schema = TableSchema::new(vec![ColumnSchema::scalar("x", PrimitiveType::Int32)]).unwrap();
    let mut table = Table::with_schema(schema);
    table
        .add_row(RecordValue::new(vec![RecordField::new(
            "x",
            Value::Scalar(ScalarValue::Int32(42)),
        )]))
        .unwrap();

    let slicer = Slicer::contiguous(vec![0], vec![1]).unwrap();
    assert!(table.get_cell_slice("x", 0, &slicer).is_err());
}

#[test]
fn slice_errors_cover_missing_columns_and_invalid_bounds() {
    use super::super::Slicer;
    use casa_core::ArrayD;
    use ndarray::IxDyn;

    let schema = TableSchema::new(vec![
        ColumnSchema::array_fixed("data", PrimitiveType::Int32, vec![4]),
        ColumnSchema::scalar("x", PrimitiveType::Int32),
    ])
    .unwrap();
    let mut table = Table::with_schema(schema);
    table
        .add_row(RecordValue::new(vec![
            RecordField::new(
                "data",
                Value::Array(ArrayValue::Int32(
                    ArrayD::from_shape_vec(IxDyn(&[4]), vec![0, 1, 2, 3]).unwrap(),
                )),
            ),
            RecordField::new("x", Value::Scalar(ScalarValue::Int32(42))),
        ]))
        .unwrap();

    let slicer = Slicer::contiguous(vec![0], vec![2]).unwrap();
    let missing_read = table.get_cell_slice("missing", 0, &slicer).unwrap_err();
    assert!(matches!(
        missing_read,
        TableError::ColumnNotFound {
            row_index: 0,
            ref column
        } if column == "missing"
    ));

    let missing_write = table
        .put_cell_slice(
            "missing",
            0,
            &slicer,
            &ArrayValue::Int32(ArrayD::from_shape_vec(IxDyn(&[2]), vec![9, 9]).unwrap()),
        )
        .unwrap_err();
    assert!(matches!(
        missing_write,
        TableError::ColumnNotFound {
            row_index: 0,
            ref column
        } if column == "missing"
    ));

    let scalar_write = table
        .put_cell_slice(
            "x",
            0,
            &slicer,
            &ArrayValue::Int32(ArrayD::from_shape_vec(IxDyn(&[2]), vec![9, 9]).unwrap()),
        )
        .unwrap_err();
    assert!(matches!(
        scalar_write,
        TableError::CellNotArray { row: 0, ref column } if column == "x"
    ));

    let mismatch = table
        .get_cell_slice(
            "data",
            0,
            &Slicer::contiguous(vec![0, 0], vec![1, 1]).unwrap(),
        )
        .unwrap_err();
    assert!(matches!(
        mismatch,
        TableError::SlicerDimensionMismatch {
            start_ndim: 2,
            end_ndim: 1,
            stride_ndim: 2
        }
    ));

    let out_of_bounds = table
        .get_cell_slice("data", 0, &Slicer::contiguous(vec![3], vec![5]).unwrap())
        .unwrap_err();
    assert!(matches!(
        out_of_bounds,
        TableError::SlicerOutOfBounds {
            axis: 0,
            index: 5,
            extent: 4
        }
    ));
}

#[test]
fn get_column_slice_multiple_rows() {
    use super::super::{RowRange, Slicer};
    use casa_core::ArrayD;
    use ndarray::IxDyn;

    let schema = TableSchema::new(vec![ColumnSchema::array_fixed(
        "data",
        PrimitiveType::Int32,
        vec![4],
    )])
    .unwrap();
    let mut table = Table::with_schema(schema);

    for i in 0..3 {
        let arr = ArrayD::from_shape_fn(IxDyn(&[4]), |idx| (i * 10 + idx[0]) as i32);
        table
            .add_row(RecordValue::new(vec![RecordField::new(
                "data",
                Value::Array(ArrayValue::Int32(arr)),
            )]))
            .unwrap();
    }

    // Slice elements [1..3] from rows 0 and 1
    let slicer = Slicer::contiguous(vec![1], vec![3]).unwrap();
    let results = table
        .get_column_slice("data", RowRange::new(0, 2), &slicer)
        .unwrap();

    assert_eq!(results.len(), 2);
    match &results[0] {
        Value::Array(ArrayValue::Int32(a)) => assert_eq!(a.as_slice().unwrap(), &[1, 2]),
        other => panic!("expected Int32 array, got {other:?}"),
    }
    match &results[1] {
        Value::Array(ArrayValue::Int32(a)) => assert_eq!(a.as_slice().unwrap(), &[11, 12]),
        other => panic!("expected Int32 array, got {other:?}"),
    }
}

#[test]
fn put_column_slice_multiple_rows() {
    use super::super::{RowRange, Slicer};
    use casa_core::ArrayD;
    use ndarray::IxDyn;

    let schema = TableSchema::new(vec![ColumnSchema::array_fixed(
        "data",
        PrimitiveType::Float64,
        vec![4],
    )])
    .unwrap();
    let mut table = Table::with_schema(schema);

    for _ in 0..3 {
        let arr: ArrayD<f64> = ArrayD::zeros(IxDyn(&[4]));
        table
            .add_row(RecordValue::new(vec![RecordField::new(
                "data",
                Value::Array(ArrayValue::Float64(arr)),
            )]))
            .unwrap();
    }

    // Patch elements [1..3] in rows 0 and 2 (stride=2)
    let slicer = Slicer::contiguous(vec![1], vec![3]).unwrap();
    let patches = vec![
        ArrayValue::Float64(ArrayD::from_elem(IxDyn(&[2]), 11.0)),
        ArrayValue::Float64(ArrayD::from_elem(IxDyn(&[2]), 22.0)),
    ];
    table
        .put_column_slice("data", RowRange::with_stride(0, 3, 2), &slicer, &patches)
        .unwrap();

    // Row 0: [0, 11, 11, 0]
    match table_cell(&table, 0, "data").unwrap().unwrap() {
        Value::Array(ArrayValue::Float64(a)) => {
            assert_eq!(a.as_slice().unwrap(), &[0.0, 11.0, 11.0, 0.0]);
        }
        other => panic!("unexpected {other:?}"),
    }
    // Row 1: untouched
    match table_cell(&table, 1, "data").unwrap().unwrap() {
        Value::Array(ArrayValue::Float64(a)) => {
            assert_eq!(a.as_slice().unwrap(), &[0.0, 0.0, 0.0, 0.0]);
        }
        other => panic!("unexpected {other:?}"),
    }
    // Row 2: [0, 22, 22, 0]
    match table_cell(&table, 2, "data").unwrap().unwrap() {
        Value::Array(ArrayValue::Float64(a)) => {
            assert_eq!(a.as_slice().unwrap(), &[0.0, 22.0, 22.0, 0.0]);
        }
        other => panic!("unexpected {other:?}"),
    }
}

#[test]
fn put_column_slice_length_mismatch() {
    use super::super::{RowRange, Slicer};
    use casa_core::ArrayD;
    use ndarray::IxDyn;

    let schema = TableSchema::new(vec![ColumnSchema::array_fixed(
        "data",
        PrimitiveType::Float64,
        vec![4],
    )])
    .unwrap();
    let mut table = Table::with_schema(schema);

    for _ in 0..2 {
        let arr: ArrayD<f64> = ArrayD::zeros(IxDyn(&[4]));
        table
            .add_row(RecordValue::new(vec![RecordField::new(
                "data",
                Value::Array(ArrayValue::Float64(arr)),
            )]))
            .unwrap();
    }

    let slicer = Slicer::contiguous(vec![0], vec![2]).unwrap();
    // 2 rows selected but only 1 data element
    let patches = vec![ArrayValue::Float64(ArrayD::from_elem(IxDyn(&[2]), 1.0))];
    let result = table.put_column_slice("data", RowRange::new(0, 2), &slicer, &patches);
    assert!(result.is_err());
}

#[test]
fn slice_helpers_cover_remaining_array_variants() {
    use super::super::Slicer;
    use casa_core::{ArrayD, Complex32, Complex64};
    use ndarray::IxDyn;

    let schema = TableSchema::new(vec![
        ColumnSchema::array_fixed("c32", PrimitiveType::Complex32, vec![2]),
        ColumnSchema::array_fixed("c64", PrimitiveType::Complex64, vec![2]),
        ColumnSchema::array_fixed("text", PrimitiveType::String, vec![2]),
        ColumnSchema::array_fixed("ints", PrimitiveType::Int32, vec![2]),
    ])
    .unwrap();
    let mut table = Table::with_schema(schema);
    table
        .add_row(RecordValue::new(vec![
            RecordField::new(
                "c32",
                Value::Array(ArrayValue::Complex32(
                    ArrayD::from_shape_vec(
                        IxDyn(&[2]),
                        vec![Complex32::new(1.0, 2.0), Complex32::new(3.0, 4.0)],
                    )
                    .unwrap(),
                )),
            ),
            RecordField::new(
                "c64",
                Value::Array(ArrayValue::Complex64(
                    ArrayD::from_shape_vec(
                        IxDyn(&[2]),
                        vec![Complex64::new(5.0, 6.0), Complex64::new(7.0, 8.0)],
                    )
                    .unwrap(),
                )),
            ),
            RecordField::new(
                "text",
                Value::Array(ArrayValue::String(
                    ArrayD::from_shape_vec(
                        IxDyn(&[2]),
                        vec!["alpha".to_string(), "beta".to_string()],
                    )
                    .unwrap(),
                )),
            ),
            RecordField::new(
                "ints",
                Value::Array(ArrayValue::Int32(
                    ArrayD::from_shape_vec(IxDyn(&[2]), vec![1, 2]).unwrap(),
                )),
            ),
        ]))
        .unwrap();

    let slicer = Slicer::contiguous(vec![0], vec![2]).unwrap();

    match table.get_cell_slice("c32", 0, &slicer).unwrap() {
        Value::Array(ArrayValue::Complex32(values)) => {
            assert_eq!(values[[1]], Complex32::new(3.0, 4.0));
        }
        other => panic!("unexpected sliced complex32 value: {other:?}"),
    }

    match table.get_cell_slice("c64", 0, &slicer).unwrap() {
        Value::Array(ArrayValue::Complex64(values)) => {
            assert_eq!(values[[0]], Complex64::new(5.0, 6.0));
        }
        other => panic!("unexpected sliced complex64 value: {other:?}"),
    }

    match table.get_cell_slice("text", 0, &slicer).unwrap() {
        Value::Array(ArrayValue::String(values)) => {
            assert_eq!(values[[1]], "beta");
        }
        other => panic!("unexpected sliced string value: {other:?}"),
    }

    table
        .put_cell_slice(
            "c32",
            0,
            &slicer,
            &ArrayValue::Complex32(
                ArrayD::from_shape_vec(
                    IxDyn(&[2]),
                    vec![Complex32::new(9.0, 1.0), Complex32::new(8.0, 2.0)],
                )
                .unwrap(),
            ),
        )
        .unwrap();
    match table_cell(&table, 0, "c32").unwrap().unwrap() {
        Value::Array(ArrayValue::Complex32(values)) => {
            assert_eq!(values[[0]], Complex32::new(9.0, 1.0));
        }
        other => panic!("unexpected put complex32 value: {other:?}"),
    }

    table
        .put_cell_slice(
            "c64",
            0,
            &slicer,
            &ArrayValue::Complex64(
                ArrayD::from_shape_vec(
                    IxDyn(&[2]),
                    vec![Complex64::new(6.0, 5.0), Complex64::new(8.0, 7.0)],
                )
                .unwrap(),
            ),
        )
        .unwrap();
    match table_cell(&table, 0, "c64").unwrap().unwrap() {
        Value::Array(ArrayValue::Complex64(values)) => {
            assert_eq!(values[[1]], Complex64::new(8.0, 7.0));
        }
        other => panic!("unexpected put complex64 value: {other:?}"),
    }

    table
        .put_cell_slice(
            "text",
            0,
            &slicer,
            &ArrayValue::String(
                ArrayD::from_shape_vec(IxDyn(&[2]), vec!["delta".to_string(), "gamma".to_string()])
                    .unwrap(),
            ),
        )
        .unwrap();
    match table_cell(&table, 0, "text").unwrap().unwrap() {
        Value::Array(ArrayValue::String(values)) => {
            assert_eq!(values[[0]], "delta");
        }
        other => panic!("unexpected put string value: {other:?}"),
    }

    let mismatch = table
        .put_cell_slice(
            "ints",
            0,
            &slicer,
            &ArrayValue::Float64(ArrayD::from_shape_vec(IxDyn(&[2]), vec![9.0, 9.0]).unwrap()),
        )
        .unwrap_err();
    assert!(matches!(
        mismatch,
        TableError::PrimitiveTypeMismatch {
            row_index: 0,
            ref column,
            expected: PrimitiveType::Int32,
            found: PrimitiveType::Float64,
        } if column == "ints"
    ));
    match table_cell(&table, 0, "ints").unwrap().unwrap() {
        Value::Array(ArrayValue::Int32(values)) => assert_eq!(values.as_slice().unwrap(), &[1, 2]),
        other => panic!("unexpected mismatch target value: {other:?}"),
    }
}

#[test]
fn put_cell_slice_rejects_malformed_shapes_and_wrong_type_without_mutating() {
    use super::super::Slicer;
    use casa_core::ArrayD;
    use ndarray::{IxDyn, ShapeBuilder};

    let schema = TableSchema::new(vec![ColumnSchema::array_fixed(
        "data",
        PrimitiveType::Float64,
        vec![4, 7],
    )])
    .unwrap();
    let mut table = Table::with_schema(schema);
    let original = ArrayD::from_shape_fn(IxDyn(&[4, 7]), |idx| (100 * idx[0] + idx[1]) as f64);
    table
        .add_row(RecordValue::new(vec![RecordField::new(
            "data",
            Value::Array(ArrayValue::Float64(original.clone())),
        )]))
        .unwrap();

    let slicer = Slicer::new(vec![1, 0], vec![4, 7], vec![2, 3]).unwrap();

    // Exact malformed shapes from #3099 that previously broadcast or panicked.
    for bad_shape in [vec![1, 3], vec![3, 2], vec![2, 4], vec![2, 0]] {
        let patch = ArrayValue::Float64(ArrayD::from_elem(IxDyn(&bad_shape), -1.0));
        let err = table
            .put_cell_slice("data", 0, &slicer, &patch)
            .unwrap_err();
        assert!(
            matches!(
                err,
                TableError::ArrayShapeMismatch {
                    row_index: 0,
                    ref column,
                    ref expected,
                    ref found,
                } if column == "data" && expected == &[2, 3] && found == &bad_shape
            ),
            "shape {bad_shape:?}: unexpected error {err:?}"
        );
        assert_eq!(
            table_array(&table, 0, "data").unwrap(),
            &ArrayValue::Float64(original.clone()),
            "shape {bad_shape:?} mutated cell"
        );
    }

    for bad_rank in [vec![3], vec![]] {
        let patch = ArrayValue::Float64(ArrayD::from_elem(IxDyn(&bad_rank), -1.0));
        let err = table
            .put_cell_slice("data", 0, &slicer, &patch)
            .unwrap_err();
        assert!(
            matches!(
                err,
                TableError::ArrayNdimMismatch {
                    row_index: 0,
                    ref column,
                    expected: 2,
                    found,
                } if column == "data" && found == bad_rank.len()
            ),
            "rank shape {bad_rank:?}: unexpected error {err:?}"
        );
        assert_eq!(
            table_array(&table, 0, "data").unwrap(),
            &ArrayValue::Float64(original.clone()),
            "rank shape {bad_rank:?} mutated cell"
        );
    }

    let wrong_type = ArrayValue::String(ArrayD::from_elem(IxDyn(&[2, 3]), "x".to_string()));
    let err = table
        .put_cell_slice("data", 0, &slicer, &wrong_type)
        .unwrap_err();
    assert!(matches!(
        err,
        TableError::PrimitiveTypeMismatch {
            row_index: 0,
            ref column,
            expected: PrimitiveType::Float64,
            found: PrimitiveType::String,
        } if column == "data"
    ));
    assert_eq!(
        table_array(&table, 0, "data").unwrap(),
        &ArrayValue::Float64(original.clone())
    );

    // Valid Fortran-order patch preserves logical element order.
    let mut patch_f = ArrayD::zeros(IxDyn(&[2, 3]).f());
    let values = [[900.0, 901.0, 902.0], [903.0, 904.0, 905.0]];
    for i in 0..2 {
        for j in 0..3 {
            patch_f[[i, j]] = values[i][j];
        }
    }
    assert!(patch_f.as_slice().is_none());
    table
        .put_cell_slice("data", 0, &slicer, &ArrayValue::Float64(patch_f))
        .unwrap();

    let mut expected = original;
    for (pi, ti) in [1, 3].into_iter().enumerate() {
        for (pj, tj) in [0, 3, 6].into_iter().enumerate() {
            expected[[ti, tj]] = values[pi][pj];
        }
    }
    assert_eq!(
        table_array(&table, 0, "data").unwrap(),
        &ArrayValue::Float64(expected)
    );
    assert_eq!(
        table.get_cell_slice("data", 0, &slicer).unwrap(),
        Value::Array(ArrayValue::Float64(
            ArrayD::from_shape_vec(IxDyn(&[2, 3]), values.into_iter().flatten().collect()).unwrap()
        ))
    );
}

#[test]
fn put_cell_slice_with_max_stride_updates_only_start_and_validates_length() {
    use super::super::Slicer;

    let mut table = Table::from_rows(vec![row_with_fixed_arrays(0, &[10, 20, 30, 40], &[4])]);
    let slicer = Slicer::new(vec![1], vec![4], vec![usize::MAX]).unwrap();

    for bad_len in [0, 2] {
        let patch = ArrayValue::from_i32_vec(vec![99; bad_len]);
        let err = table
            .put_cell_slice("data", 0, &slicer, &patch)
            .unwrap_err();
        assert!(matches!(
            err,
            TableError::ArrayShapeMismatch {
                row_index: 0,
                ref column,
                ref expected,
                ref found,
            } if column == "data" && expected == &[1] && found == &[bad_len]
        ));
        assert_eq!(
            table_array(&table, 0, "data").unwrap(),
            &ArrayValue::from_i32_vec(vec![10, 20, 30, 40])
        );
    }

    table
        .put_cell_slice("data", 0, &slicer, &ArrayValue::from_i32_vec(vec![99]))
        .unwrap();
    assert_eq!(
        table_array(&table, 0, "data").unwrap(),
        &ArrayValue::from_i32_vec(vec![10, 99, 30, 40])
    );
    assert_eq!(
        table.get_cell_slice("data", 0, &slicer).unwrap(),
        Value::Array(ArrayValue::from_i32_vec(vec![99]))
    );

    let at_end = Slicer::new(vec![4], vec![4], vec![usize::MAX]).unwrap();
    assert!(
        table
            .put_cell_slice("data", 0, &at_end, &ArrayValue::from_i32_vec(vec![]))
            .is_ok()
    );
    let err = table
        .put_cell_slice("data", 0, &at_end, &ArrayValue::from_i32_vec(vec![7]))
        .unwrap_err();
    assert!(matches!(
        err,
        TableError::ArrayShapeMismatch {
            row_index: 0,
            ref column,
            ref expected,
            ref found,
        } if column == "data" && expected == &[0] && found == &[1]
    ));
    assert_eq!(
        table_array(&table, 0, "data").unwrap(),
        &ArrayValue::from_i32_vec(vec![10, 99, 30, 40])
    );
}

#[test]
fn zero_rank_and_empty_slices_round_trip_and_validate() {
    use super::super::Slicer;
    use casa_core::ArrayD;
    use ndarray::IxDyn;

    let schema = TableSchema::new(vec![
        ColumnSchema::array_variable("scalar_arr", PrimitiveType::Float64, Some(0)),
        ColumnSchema::array_fixed("grid", PrimitiveType::Float64, vec![4, 7]),
        ColumnSchema::array_fixed("empty_rows", PrimitiveType::Float64, vec![0, 4]),
    ])
    .unwrap();
    let mut table = Table::with_schema(schema);
    let grid = ArrayD::from_shape_fn(IxDyn(&[4, 7]), |idx| (10 * idx[0] + idx[1]) as f64);
    table
        .add_row(RecordValue::new(vec![
            RecordField::new(
                "scalar_arr",
                Value::Array(ArrayValue::Float64(ArrayD::from_elem(IxDyn(&[]), 7.5))),
            ),
            RecordField::new("grid", Value::Array(ArrayValue::Float64(grid.clone()))),
            RecordField::new(
                "empty_rows",
                Value::Array(ArrayValue::Float64(ArrayD::zeros(IxDyn(&[0, 4])))),
            ),
        ]))
        .unwrap();

    let zero_rank = Slicer::new(vec![], vec![], vec![]).unwrap();
    assert_eq!(
        table.get_cell_slice("scalar_arr", 0, &zero_rank).unwrap(),
        Value::Array(ArrayValue::Float64(ArrayD::from_elem(IxDyn(&[]), 7.5)))
    );
    assert!(matches!(
        table
            .put_cell_slice(
                "scalar_arr",
                0,
                &zero_rank,
                &ArrayValue::Float64(ArrayD::from_elem(IxDyn(&[1]), 9.0)),
            )
            .unwrap_err(),
        TableError::ArrayNdimMismatch {
            row_index: 0,
            expected: 0,
            found: 1,
            ..
        }
    ));
    assert!(matches!(
        table
            .put_cell_slice(
                "scalar_arr",
                0,
                &zero_rank,
                &ArrayValue::String(ArrayD::from_elem(IxDyn(&[]), "bad".to_string())),
            )
            .unwrap_err(),
        TableError::PrimitiveTypeMismatch {
            row_index: 0,
            expected: PrimitiveType::Float64,
            found: PrimitiveType::String,
            ..
        }
    ));
    assert_eq!(
        table_array(&table, 0, "scalar_arr").unwrap(),
        &ArrayValue::Float64(ArrayD::from_elem(IxDyn(&[]), 7.5))
    );
    table
        .put_cell_slice(
            "scalar_arr",
            0,
            &zero_rank,
            &ArrayValue::Float64(ArrayD::from_elem(IxDyn(&[]), 9.5)),
        )
        .unwrap();
    assert_eq!(
        table_array(&table, 0, "scalar_arr").unwrap(),
        &ArrayValue::Float64(ArrayD::from_elem(IxDyn(&[]), 9.5))
    );

    let empty_col = Slicer::new(vec![1, 3], vec![4, 3], vec![2, 3]).unwrap();
    assert_eq!(
        table.get_cell_slice("grid", 0, &empty_col).unwrap(),
        Value::Array(ArrayValue::Float64(ArrayD::zeros(IxDyn(&[2, 0]))))
    );
    table
        .put_cell_slice(
            "grid",
            0,
            &empty_col,
            &ArrayValue::Float64(ArrayD::zeros(IxDyn(&[2, 0]))),
        )
        .unwrap();
    assert_eq!(
        table_array(&table, 0, "grid").unwrap(),
        &ArrayValue::Float64(grid.clone())
    );
    assert!(matches!(
        table
            .put_cell_slice(
                "grid",
                0,
                &empty_col,
                &ArrayValue::Float64(ArrayD::zeros(IxDyn(&[0, 0]))),
            )
            .unwrap_err(),
        TableError::ArrayShapeMismatch {
            row_index: 0,
            ref expected,
            ref found,
            ..
        } if expected == &[2, 0] && found == &[0, 0]
    ));
    assert!(matches!(
        table
            .put_cell_slice(
                "grid",
                0,
                &empty_col,
                &ArrayValue::String(ArrayD::from_elem(IxDyn(&[2, 0]), String::new())),
            )
            .unwrap_err(),
        TableError::PrimitiveTypeMismatch {
            row_index: 0,
            expected: PrimitiveType::Float64,
            found: PrimitiveType::String,
            ..
        }
    ));

    let empty_rows = Slicer::contiguous(vec![0, 0], vec![0, 4]).unwrap();
    table
        .put_cell_slice(
            "empty_rows",
            0,
            &empty_rows,
            &ArrayValue::Float64(ArrayD::zeros(IxDyn(&[0, 4]))),
        )
        .unwrap();
    assert_eq!(
        table.get_cell_slice("empty_rows", 0, &empty_rows).unwrap(),
        Value::Array(ArrayValue::Float64(ArrayD::zeros(IxDyn(&[0, 4]))))
    );
}

#[test]
fn put_column_slice_preserves_selected_row_order_and_rejects_bad_patch() {
    use super::super::{RowRange, Slicer};
    use casa_core::ArrayD;
    use ndarray::IxDyn;

    let schema = TableSchema::new(vec![ColumnSchema::array_fixed(
        "data",
        PrimitiveType::Float64,
        vec![4],
    )])
    .unwrap();
    let mut table = Table::with_schema(schema);
    for row in 0..4 {
        let arr = ArrayD::from_shape_fn(IxDyn(&[4]), |idx| (row * 10 + idx[0]) as f64);
        table
            .add_row(RecordValue::new(vec![RecordField::new(
                "data",
                Value::Array(ArrayValue::Float64(arr)),
            )]))
            .unwrap();
    }

    let slicer = Slicer::contiguous(vec![1], vec![3]).unwrap();
    let patches = vec![
        ArrayValue::Float64(ArrayD::from_shape_vec(IxDyn(&[2]), vec![101.0, 102.0]).unwrap()),
        ArrayValue::Float64(ArrayD::from_shape_vec(IxDyn(&[2]), vec![301.0, 302.0]).unwrap()),
    ];
    table
        .put_column_slice("data", RowRange::with_stride(1, 4, 2), &slicer, &patches)
        .unwrap();
    assert_eq!(
        table_array(&table, 0, "data").unwrap(),
        &ArrayValue::Float64(
            ArrayD::from_shape_vec(IxDyn(&[4]), vec![0.0, 1.0, 2.0, 3.0]).unwrap()
        )
    );
    assert_eq!(
        table_array(&table, 1, "data").unwrap(),
        &ArrayValue::Float64(
            ArrayD::from_shape_vec(IxDyn(&[4]), vec![10.0, 101.0, 102.0, 13.0]).unwrap()
        )
    );
    assert_eq!(
        table_array(&table, 2, "data").unwrap(),
        &ArrayValue::Float64(
            ArrayD::from_shape_vec(IxDyn(&[4]), vec![20.0, 21.0, 22.0, 23.0]).unwrap()
        )
    );
    assert_eq!(
        table_array(&table, 3, "data").unwrap(),
        &ArrayValue::Float64(
            ArrayD::from_shape_vec(IxDyn(&[4]), vec![30.0, 301.0, 302.0, 33.0]).unwrap()
        )
    );

    let bad_patches = vec![
        ArrayValue::Float64(ArrayD::from_shape_vec(IxDyn(&[2]), vec![201.0, 202.0]).unwrap()),
        ArrayValue::Float64(ArrayD::from_shape_vec(IxDyn(&[1]), vec![999.0]).unwrap()),
    ];
    let err = table
        .put_column_slice(
            "data",
            RowRange::with_stride(1, 4, 2),
            &slicer,
            &bad_patches,
        )
        .unwrap_err();
    assert!(matches!(
        err,
        TableError::ArrayShapeMismatch {
            row_index: 3,
            ref column,
            ref expected,
            ref found,
        } if column == "data" && expected == &[2] && found == &[1]
    ));
    assert_eq!(
        table_array(&table, 3, "data").unwrap(),
        &ArrayValue::Float64(
            ArrayD::from_shape_vec(IxDyn(&[4]), vec![30.0, 301.0, 302.0, 33.0]).unwrap()
        )
    );
}

// ---- Row copy and fill tests ----

#[test]
fn copy_rows_appends_all() {
    let schema = TableSchema::new(vec![ColumnSchema::scalar("x", PrimitiveType::Int32)]).unwrap();
    let mut dst = Table::with_schema(schema.clone());
    dst.add_row(RecordValue::new(vec![RecordField::new(
        "x",
        Value::Scalar(ScalarValue::Int32(0)),
    )]))
    .unwrap();

    let src = Table::from_rows_with_schema(
        vec![
            RecordValue::new(vec![RecordField::new(
                "x",
                Value::Scalar(ScalarValue::Int32(1)),
            )]),
            RecordValue::new(vec![RecordField::new(
                "x",
                Value::Scalar(ScalarValue::Int32(2)),
            )]),
        ],
        schema,
    )
    .unwrap();

    dst.copy_rows(&src).unwrap();
    assert_eq!(dst.row_count(), 3);
    assert_eq!(
        table_cell(&dst, 2, "x"),
        Ok(Some(&Value::Scalar(ScalarValue::Int32(2))))
    );
}

#[test]
fn copy_rows_schema_mismatch() {
    let s1 = TableSchema::new(vec![ColumnSchema::scalar("x", PrimitiveType::Int32)]).unwrap();
    let s2 = TableSchema::new(vec![ColumnSchema::scalar("y", PrimitiveType::Int32)]).unwrap();
    let mut dst = Table::with_schema(s1);
    let src = Table::with_schema(s2);
    assert!(dst.copy_rows(&src).is_err());
}

#[test]
fn copy_rows_with_mapping_selects_rows() {
    let schema = TableSchema::new(vec![ColumnSchema::scalar("x", PrimitiveType::Int32)]).unwrap();
    let src = Table::from_rows_with_schema(
        vec![
            RecordValue::new(vec![RecordField::new(
                "x",
                Value::Scalar(ScalarValue::Int32(10)),
            )]),
            RecordValue::new(vec![RecordField::new(
                "x",
                Value::Scalar(ScalarValue::Int32(20)),
            )]),
            RecordValue::new(vec![RecordField::new(
                "x",
                Value::Scalar(ScalarValue::Int32(30)),
            )]),
        ],
        schema.clone(),
    )
    .unwrap();

    let mut dst = Table::with_schema(schema);
    dst.copy_rows_with_mapping(&src, &[2, 0]).unwrap();
    assert_eq!(dst.row_count(), 2);
    assert_eq!(
        table_cell(&dst, 0, "x"),
        Ok(Some(&Value::Scalar(ScalarValue::Int32(30))))
    );
    assert_eq!(
        table_cell(&dst, 1, "x"),
        Ok(Some(&Value::Scalar(ScalarValue::Int32(10))))
    );
}

#[test]
fn copy_info_transfers_metadata() {
    let schema = TableSchema::new(vec![ColumnSchema::scalar("x", PrimitiveType::Int32)]).unwrap();
    let mut src = Table::with_schema(schema.clone());
    src.set_info(crate::TableInfo {
        table_type: "MeasurementSet".into(),
        sub_type: "".into(),
        readme: Vec::new(),
    });

    let mut dst = Table::with_schema(schema);
    dst.copy_info(&src);
    assert_eq!(dst.info().table_type, "MeasurementSet");
}

#[test]
fn fill_column_sets_all_cells() {
    let schema = TableSchema::new(vec![ColumnSchema::scalar("x", PrimitiveType::Int32)]).unwrap();
    let mut table = Table::from_rows_with_schema(
        vec![
            RecordValue::new(vec![RecordField::new(
                "x",
                Value::Scalar(ScalarValue::Int32(1)),
            )]),
            RecordValue::new(vec![RecordField::new(
                "x",
                Value::Scalar(ScalarValue::Int32(2)),
            )]),
            RecordValue::new(vec![RecordField::new(
                "x",
                Value::Scalar(ScalarValue::Int32(3)),
            )]),
        ],
        schema,
    )
    .unwrap();

    table
        .fill_column("x", Value::Scalar(ScalarValue::Int32(99)))
        .unwrap();
    for i in 0..3 {
        assert_eq!(
            table_cell(&table, i, "x"),
            Ok(Some(&Value::Scalar(ScalarValue::Int32(99))))
        );
    }
}

#[test]
fn fill_column_range_sets_subset() {
    let schema = TableSchema::new(vec![ColumnSchema::scalar("x", PrimitiveType::Int32)]).unwrap();
    let mut table = Table::from_rows_with_schema(
        vec![
            RecordValue::new(vec![RecordField::new(
                "x",
                Value::Scalar(ScalarValue::Int32(0)),
            )]),
            RecordValue::new(vec![RecordField::new(
                "x",
                Value::Scalar(ScalarValue::Int32(0)),
            )]),
            RecordValue::new(vec![RecordField::new(
                "x",
                Value::Scalar(ScalarValue::Int32(0)),
            )]),
            RecordValue::new(vec![RecordField::new(
                "x",
                Value::Scalar(ScalarValue::Int32(0)),
            )]),
        ],
        schema,
    )
    .unwrap();

    // Fill only rows 1 and 3 (stride=2 starting at 1)
    table
        .fill_column_range(
            "x",
            super::super::RowRange::with_stride(1, 4, 2),
            Value::Scalar(ScalarValue::Int32(77)),
        )
        .unwrap();

    assert_eq!(
        table_cell(&table, 0, "x"),
        Ok(Some(&Value::Scalar(ScalarValue::Int32(0))))
    );
    assert_eq!(
        table_cell(&table, 1, "x"),
        Ok(Some(&Value::Scalar(ScalarValue::Int32(77))))
    );
    assert_eq!(
        table_cell(&table, 2, "x"),
        Ok(Some(&Value::Scalar(ScalarValue::Int32(0))))
    );
    assert_eq!(
        table_cell(&table, 3, "x"),
        Ok(Some(&Value::Scalar(ScalarValue::Int32(77))))
    );
}
