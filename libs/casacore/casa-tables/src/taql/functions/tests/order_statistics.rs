// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;
use crate::taql::eval::ArrayValue;

#[test]
fn median_uses_the_original_cell_size_for_the_even_rule() {
    for (size, expected) in [(100, 1.5), (101, 1.0)] {
        let data = ArrayValue {
            shape: vec![size],
            data: (1..=size).map(|i| ExprValue::Int(i as i64)).collect(),
        };
        let mask = (0..size).map(|i| i >= 2).collect();
        let input = ExprValue::MaskedArray(Box::new(data), mask);
        assert_eq!(call("median", vec![input]), ExprValue::Float(expected));
    }
    let large = make_float_array((1..=256).rev().map(f64::from).collect());
    assert_eq!(call("median", vec![large]), ExprValue::Float(128.0));
}

#[test]
fn median_and_fractile_keep_the_sign_of_the_middle_zero() {
    let input = make_float_array(vec![0., -0., 0.]);
    let median = call("median", vec![input.clone()]);
    assert!(matches!(median, ExprValue::Float(x) if x.to_bits() == (-0.0f64).to_bits()));
    let fractile = call("fractile", vec![input, ExprValue::Float(0.5)]);
    assert!(matches!(fractile, ExprValue::Float(x) if x.to_bits() == (-0.0f64).to_bits()));
    let four = make_float_array(vec![0., -0., 0., -0.]);
    let fractile_four = call("fractile", vec![four, ExprValue::Float(0.5)]);
    assert!(matches!(fractile_four, ExprValue::Float(x) if x.to_bits() == (-0.0f64).to_bits()));
}

#[test]
fn fractile_uses_single_precision_and_casacore_rank_rounding() {
    let array = make_float_array(vec![4.0, 3.0, 1.0, 2.0]);
    for (fraction, expected) in [
        (0.0, 1.),
        (-0.0, 1.),
        (0.32, 1.),
        (0.33, 2.),
        (0.5, 2.),
        (1.0, 4.),
        (1.000000001, 4.),
    ] {
        let v = call("fractile", vec![array.clone(), ExprValue::Float(fraction)]);
        assert_eq!(v, ExprValue::Float(expected), "fraction={fraction}");
    }
    for bad in [-0.000000001, -0.01, 1.01, f64::NAN] {
        assert!(
            matches!(
                call_err("fractile", &[array.clone(), ExprValue::Float(bad)]),
                Err(TaqlError::TypeError { .. })
            ),
            "bad={bad}"
        );
    }
    assert!(matches!(
        call_err("fractile", &[array.clone(), ExprValue::Bool(true)]),
        Err(TaqlError::TypeError { .. })
    ));
    assert!(matches!(
        call_err("fractile", &[array, make_float_array(vec![0.5, 0.6])]),
        Err(TaqlError::TypeError { .. })
    ));
}

#[test]
fn order_statistics_short_circuit_empty_masked_and_scalar_before_range_check() {
    let empty = make_float_array(vec![]);
    let all_masked = ExprValue::MaskedArray(
        Box::new(ArrayValue {
            shape: vec![2],
            data: vec![ExprValue::Float(10.0), ExprValue::Float(20.0)],
        }),
        vec![true, true],
    );
    assert_eq!(call("median", vec![empty.clone()]), ExprValue::Float(0.0));
    assert_eq!(
        call("median", vec![all_masked.clone()]),
        ExprValue::Float(0.0)
    );
    assert_eq!(
        call("median", vec![ExprValue::Int(3)]),
        ExprValue::Float(3.0)
    );
    for input in [empty, all_masked] {
        assert_eq!(
            call("fractile", vec![input, ExprValue::Float(1.5)]),
            ExprValue::Float(0.0)
        );
    }
    assert_eq!(
        call("fractile", vec![ExprValue::Int(3), ExprValue::Float(1.5)]),
        ExprValue::Float(3.0)
    );
    assert!(matches!(
        call_err("fractile", &[ExprValue::Int(3), ExprValue::Bool(true)]),
        Err(TaqlError::TypeError { .. })
    ));
    let masked_bool = ExprValue::MaskedArray(
        Box::new(ArrayValue {
            shape: vec![2],
            data: vec![ExprValue::Bool(true), ExprValue::Bool(false)],
        }),
        vec![true, true],
    );
    assert!(matches!(
        call_err("fractile", &[masked_bool, ExprValue::Float(0.5)]),
        Err(TaqlError::TypeError { .. })
    ));
}
