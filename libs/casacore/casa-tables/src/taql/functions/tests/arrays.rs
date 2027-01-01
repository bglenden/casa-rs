// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

fn make_2d_array_f(rows: usize, cols: usize, vals: Vec<f64>) -> ExprValue {
    ExprValue::Array(super::super::super::eval::ArrayValue {
        shape: vec![rows, cols],
        data: vals.into_iter().map(ExprValue::Float).collect(),
    })
}

#[test]
fn marray_takes_boolean_values_even_from_a_masked_argument() {
    let data = make_float_array(vec![3., 4.]);
    let first = make_bool_array(vec![true, false]);
    let masked = call("marray", vec![data.clone(), first.clone()]);
    let flags = call("marray", vec![make_bool_array(vec![false, true]), first]);
    let result = call("MARRAY", vec![masked, flags]);
    let (_, mask) = result.array_with_mask().unwrap();
    assert_eq!(mask.unwrap(), [false, true]);
    assert_eq!(call("arraydata", vec![result]), data);
}

#[test]
fn partial_reductions_require_axes_and_keep_a_singleton_result() {
    for (op, expected) in [("sums", 6.), ("means", 2.), ("mins", 1.)] {
        let input = make_array(vec![3., 1., 2.]);
        assert!(call_err(op, std::slice::from_ref(&input)).is_err());
        assert_eq!(
            call(op, vec![input, ExprValue::Int(1)]),
            make_array(vec![expected])
        );
    }
    for (op, expected) in [("anys", true), ("alls", false)] {
        let input = make_bool_array(vec![false, true]);
        assert!(call_err(op, std::slice::from_ref(&input)).is_err());
        assert_eq!(
            call(op, vec![input, ExprValue::Int(1)]),
            make_bool_array(vec![expected])
        );
    }
}

#[test]
fn sums_axis0_2d() {
    // 2x3 array: [[1,2,3],[4,5,6]] stored in column-major flat order
    // Sum along axis 1 (1-based) = axis 0 (0-based) → [5, 7, 9]
    let v = call(
        "sums",
        vec![
            make_2d_array_f(2, 3, vec![1.0, 4.0, 2.0, 5.0, 3.0, 6.0]),
            ExprValue::Int(1),
        ],
    );
    match v {
        ExprValue::Array(a) => {
            assert_eq!(a.shape, vec![3]);
            let vals: Vec<f64> = a.data.iter().map(|v| v.to_float().unwrap()).collect();
            assert_eq!(vals, vec![5.0, 7.0, 9.0]);
        }
        _ => panic!("expected Array"),
    }
}

#[test]
fn sums_axis1_2d() {
    // 2x3 array: [[1,2,3],[4,5,6]] stored in column-major flat order
    // Sum along axis 2 (1-based) = axis 1 (0-based) → [6, 15]
    let v = call(
        "sums",
        vec![
            make_2d_array_f(2, 3, vec![1.0, 4.0, 2.0, 5.0, 3.0, 6.0]),
            ExprValue::Int(2),
        ],
    );
    match v {
        ExprValue::Array(a) => {
            assert_eq!(a.shape, vec![2]);
            let vals: Vec<f64> = a.data.iter().map(|v| v.to_float().unwrap()).collect();
            assert_eq!(vals, vec![6.0, 15.0]);
        }
        _ => panic!("expected Array"),
    }
}

#[test]
fn means_axis0_2d() {
    // 2x3 array: [[1,2,3],[4,5,6]] stored in column-major flat order
    // Mean along axis 1 (1-based) = axis 0 (0-based)
    let v = call(
        "means",
        vec![
            make_2d_array_f(2, 3, vec![1.0, 4.0, 2.0, 5.0, 3.0, 6.0]),
            ExprValue::Int(1),
        ],
    );
    match v {
        ExprValue::Array(a) => {
            assert_eq!(a.shape, vec![3]);
            let vals: Vec<f64> = a.data.iter().map(|v| v.to_float().unwrap()).collect();
            assert_eq!(vals, vec![2.5, 3.5, 4.5]);
        }
        _ => panic!("expected Array"),
    }
}

#[test]
fn maxs_axis1_2d() {
    // 2x3 array: [[1,5,3],[4,2,6]] stored in column-major flat order
    // Max along axis 2 (1-based) = axis 1 (0-based)
    let v = call(
        "maxs",
        vec![
            make_2d_array_f(2, 3, vec![1.0, 4.0, 5.0, 2.0, 3.0, 6.0]),
            ExprValue::Int(2),
        ],
    );
    match v {
        ExprValue::Array(a) => {
            assert_eq!(a.shape, vec![2]);
            let vals: Vec<f64> = a.data.iter().map(|v| v.to_float().unwrap()).collect();
            assert_eq!(vals, vec![5.0, 6.0]);
        }
        _ => panic!("expected Array"),
    }
}

#[test]
fn sums_ignores_axes_beyond_the_rank() {
    let input = make_array(vec![1., 2.]);
    assert_eq!(call("sums", vec![input.clone(), ExprValue::Int(2)]), input);
}

#[test]
fn transpose_2d() {
    // [[1,2,3],[4,5,6]] → [[1,4],[2,5],[3,6]]
    // Input column-major flat: [1,4,2,5,3,6]
    // Output column-major flat: [1,2,3,4,5,6]
    let v = call(
        "transpose",
        vec![make_2d_array_f(2, 3, vec![1.0, 4.0, 2.0, 5.0, 3.0, 6.0])],
    );
    match v {
        ExprValue::Array(a) => {
            assert_eq!(a.shape, vec![3, 2]);
            let vals: Vec<f64> = a.data.iter().map(|v| v.to_float().unwrap()).collect();
            assert_eq!(vals, vec![1.0, 2.0, 3.0, 4.0, 5.0, 6.0]);
        }
        _ => panic!("expected Array"),
    }
}

#[test]
fn diagonal_3x3() {
    // 3x3 array: [[1,2,3],[4,5,6],[7,8,9]] stored in column-major flat order
    let v = call(
        "diagonal",
        vec![make_2d_array_f(
            3,
            3,
            vec![1.0, 4.0, 7.0, 2.0, 5.0, 8.0, 3.0, 6.0, 9.0],
        )],
    );
    match v {
        ExprValue::Array(a) => {
            assert_eq!(a.shape, vec![3]);
            let vals: Vec<f64> = a.data.iter().map(|v| v.to_float().unwrap()).collect();
            assert_eq!(vals, vec![1.0, 5.0, 9.0]);
        }
        _ => panic!("expected Array"),
    }
}

#[test]
fn unary_math_keeps_array_axes_masks_and_empty_cells() {
    let data = make_2d_array_f(2, 2, vec![1., 4., 9., 16.]);
    let mask = vec![false, true, true, false];
    let masked = ExprValue::from_array_with_mask(
        data.array_with_mask().unwrap().0.clone(),
        Some(mask.clone()),
    );
    let result = call("sqrt", vec![masked]);
    let (array, flags) = result.array_with_mask().unwrap();
    assert_eq!(array.shape, [2, 2]);
    assert_eq!(flags, Some(mask.as_slice()));
    assert_eq!(array.data[3], ExprValue::Float(4.));
    let logs = call("log10", vec![make_2d_array_f(1, 2, vec![1., 100.])]);
    assert_eq!(logs, make_2d_array_f(1, 2, vec![0., 2.]));
    let empty = make_2d_array_f(2, 0, vec![]);
    assert_eq!(call("exp", vec![empty.clone()]), empty);
}

#[test]
fn masked_array_inspection_counts_all_axes_and_elements() {
    for width in [0, 3] {
        let data = make_2d_array_f(2, width, vec![1.; 2 * width]);
        let masked = ExprValue::from_array_with_mask(
            data.array_with_mask().unwrap().0.clone(),
            Some(vec![true; 2 * width]),
        );
        for name in ["shape", "ndim", "nelements", "count"] {
            assert_eq!(
                call(name, vec![masked.clone()]),
                call(name, vec![data.clone()])
            );
        }
    }
}

#[test]
fn move_array_values_and_masks_together() {
    let data = make_2d_array_f(2, 3, vec![1., 2., 3., 4., 5., 6.]);
    let masked = ExprValue::from_array_with_mask(
        data.array_with_mask().unwrap().0.clone(),
        Some(vec![true, true, false, false, false, true]),
    );
    for (name, expected, flags) in [
        (
            "transpose",
            vec![1., 3., 5., 2., 4., 6.],
            vec![true, false, false, true, false, true],
        ),
        (
            "areverse",
            vec![6., 5., 4., 3., 2., 1.],
            vec![true, false, false, false, true, true],
        ),
    ] {
        let result = call(name, vec![masked.clone()]);
        let (values, mask) = result.array_with_mask().unwrap();
        assert_eq!(
            values.data,
            expected
                .into_iter()
                .map(ExprValue::Float)
                .collect::<Vec<_>>()
        );
        assert_eq!(mask, Some(flags.as_slice()));
    }
    for name in ["flatten", "arrayflatten"] {
        assert_eq!(
            call(name, vec![masked.clone()]),
            make_array(vec![3., 4., 5.])
        );
    }
    assert!(call_err("diagonal", &[masked]).is_err());
}

#[test]
fn diagonal_preserves_planes_and_their_masks() {
    let array = ArrayValue {
        shape: vec![2, 2, 2],
        data: (1..=8).map(ExprValue::Int).collect(),
    };
    let masked = ExprValue::from_array_with_mask(
        array,
        Some(vec![true, false, false, false, false, true, true, true]),
    );
    let result = call("diagonal", vec![masked]);
    let (array, mask) = result.array_with_mask().unwrap();
    assert_eq!(array.shape, [2, 2]);
    assert_eq!(array.data, [1, 4, 5, 8].map(ExprValue::Int));
    assert_eq!(mask.unwrap(), [true, false, false, true]);
}

#[test]
fn cell_reductions_reject_mismatched_masks_from_external_functions() {
    let data = ArrayValue {
        shape: vec![2],
        data: vec![ExprValue::Float(1.), ExprValue::Float(2.)],
    };
    for flags in [vec![false], vec![false; 3]] {
        let input = ExprValue::MaskedArray(Box::new(data.clone()), flags);
        for name in ["avdev", "samplevariance", "median"] {
            assert!(matches!(
                call_err(name, std::slice::from_ref(&input)),
                Err(TaqlError::TypeError { .. })
            ));
        }
        assert!(matches!(
            call_err("fractile", &[input, ExprValue::Float(0.5)]),
            Err(TaqlError::TypeError { .. })
        ));
    }
}
