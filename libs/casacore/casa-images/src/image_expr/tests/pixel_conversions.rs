// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

fn pixels<T: ImageExprValue>(values: &[T]) -> CountingImage<T> {
    CountingImage::new(ndarray::arr1(values).into_dyn()).0
}

#[test]
fn complex32_real_imag_arg() {
    let c = Complex32::new;
    let image = pixels(&[c(3.0, 4.0), c(1.0, 2.0), c(1.0, 1.0), c(0.0, 1.0)]);
    let expr = ImageExprBuilder::from_image(&image).unwrap();
    let re = expr.clone().real_part().get().unwrap();
    let im = expr.clone().imag_part().get().unwrap();
    let arg = expr.arg_phase().get().unwrap();
    assert_eq!(re, ndarray::array![3.0, 1.0, 1.0, 0.0].into_dyn());
    assert_eq!(im, ndarray::array![4.0, 2.0, 1.0, 1.0].into_dyn());
    assert!((arg[[2]] - std::f32::consts::FRAC_PI_4).abs() < 1e-5);
    assert!((arg[[3]] - std::f32::consts::FRAC_PI_2).abs() < 1e-5);
}

#[test]
fn complex64_real_imag_arg() {
    let high = 1.0 + f64::EPSILON;
    let image = pixels(&[Complex64::new(3.0, 4.0), Complex64::new(high, -high)]);
    let expr = ImageExprBuilder::from_image(&image).unwrap();
    let re = expr.clone().real_part();
    let im = expr.clone().imag_part();
    assert_eq!(re.get_at(&[0]).unwrap(), 3.0);
    assert_eq!(im.get_at(&[0]).unwrap(), 4.0);
    assert_eq!(re.get_at(&[1]).unwrap(), high);
    assert_eq!(im.get_at(&[1]).unwrap(), -high);
    let arg = expr.arg_phase().get_at(&[0]).unwrap();
    assert!((arg - 4.0f64.atan2(3.0)).abs() < 1e-10);
}

#[test]
fn f32_to_complex() {
    let re = pixels(&[1.0f32, 3.0]);
    let im = pixels(&[2.0f32, 4.0]);
    let result = ImageExprBuilder::from_image(&re)
        .unwrap()
        .to_complex(ImageExprBuilder::from_image(&im).unwrap())
        .unwrap()
        .get()
        .unwrap();
    assert_eq!(result[[0]], Complex32::new(1.0, 2.0));
    assert_eq!(result[[1]], Complex32::new(3.0, 4.0));
}

#[test]
fn f64_to_complex() {
    let high = 1.0 + f64::EPSILON;
    let re = pixels(&[1.0f64, 3.0, high]);
    let im = pixels(&[2.0f64, 4.0, -high]);
    let result = ImageExprBuilder::from_image(&re)
        .unwrap()
        .to_complex(ImageExprBuilder::from_image(&im).unwrap())
        .unwrap()
        .get()
        .unwrap();
    assert_eq!(result[[0]], Complex64::new(1.0, 2.0));
    assert_eq!(result[[1]], Complex64::new(3.0, 4.0));
    assert_eq!(result[[2]], Complex64::new(high, -high));
}

fn check_transcendentals<T: ImageExprValue + num_complex::ComplexFloat>(
    value: T,
    inverse_trig_input: T,
    tolerance: T::Real,
) {
    let x = inverse_trig_input;
    assert!((value.expr_exp() - value.exp()).abs() < tolerance);
    assert!((value.expr_sin() - value.sin()).abs() < tolerance);
    assert!((value.expr_cos() - value.cos()).abs() < tolerance);
    assert!((value.expr_tan() - value.tan()).abs() < tolerance);
    assert!((x.expr_asin() - x.asin()).abs() < tolerance);
    assert!((x.expr_acos() - x.acos()).abs() < tolerance);
    assert!((value.expr_atan() - value.atan()).abs() < tolerance);
    assert!((value.expr_sinh() - value.sinh()).abs() < tolerance);
    assert!((value.expr_cosh() - value.cosh()).abs() < tolerance);
    assert!((value.expr_tanh() - value.tanh()).abs() < tolerance);
    assert!((value.expr_log() - value.ln()).abs() < tolerance);
    assert!((value.expr_log10() - value.log10()).abs() < tolerance);
    assert!((value.expr_sqrt() - value.sqrt()).abs() < tolerance);
}

#[test]
fn real_expression_operations() {
    use ImageExprCompareOp::*;
    check_transcendentals(1.25f32, 0.5, 1e-5);
    check_transcendentals(1.25f64, 0.5, 1e-14);
    assert_eq!((-1.25f64).expr_abs(), 1.25);
    assert_eq!(1.25f64.expr_conj(), 1.25);
    assert_eq!(1.2f64.expr_ceil(), 2.0);
    assert_eq!(1.8f64.expr_floor(), 1.0);
    assert_eq!(1.5f64.expr_round(), 2.0);
    assert_eq!((-2.0f64).expr_sign(), -1.0);
    assert_eq!((-0.0f64).expr_sign().to_bits(), 0);
    assert!((9.0f64.expr_pow(0.5) - 3.0).abs() < 1e-14);
    assert_eq!(7.5f64.expr_fmod(2.0), 1.5);
    assert!((3.0f64.expr_atan2(2.0) - 3.0f64.atan2(2.0)).abs() < 1e-14);
    assert!(f64::NAN.expr_isnan());
    assert_eq!(f32::NAN.expr_min(1.0), 1.0);
    assert_eq!(1.0f64.expr_min(f64::NAN), 1.0);
    assert_eq!(f64::NAN.expr_max(1.0), 1.0);
    assert_eq!(1.0f32.expr_max(f32::NAN), 1.0);

    let high = 1.0 + f64::EPSILON;
    assert_eq!(f64::from_f64_lossy(high), high);
    assert_eq!(high.to_f64_lossy(), high);
    assert_eq!(high.expr_min(1.0), 1.0);
    assert_eq!(1.0f64.expr_max(high), high);
    assert!(high.expr_compare(1.0, GreaterThan));
    assert!(high.expr_compare(high, GreaterEqual));
    assert!(1.0f64.expr_compare(high, LessThan));
    assert!(1.0f64.expr_compare(high, LessEqual));
    assert!(high.expr_compare(high, Equal));
    assert!(high.expr_compare(1.0, NotEqual));
}

#[test]
fn scalar_division_uses_native_pixel_precision() {
    // 2^24 + 1 rounds down to 2^24 in f32 before division.
    let x = 16_777_216.0f32;
    let divisor = 16_777_217.0;
    assert_eq!(x.div_by_real(divisor), 1.0);
    let quotient = Complex32::new(x, -0.0).div_by_real(divisor);
    assert_eq!(quotient.re, 1.0);
    assert_eq!(quotient.im.to_bits(), (-0.0f32).to_bits());
    let high = 1.0 + f64::EPSILON;
    assert_eq!(Complex64::from_f64_lossy(high), Complex64::new(high, 0.0));
    assert_eq!(
        Complex64::new(high, -high).div_by_real(high),
        Complex64::new(1.0, -1.0)
    );
}

fn check_complex_order<T: ImageExprValue + PartialEq>(small: T, left: T, tied: T) {
    use ImageExprCompareOp::*;
    assert_eq!(left.expr_min(small), small);
    assert_eq!(small.expr_max(left), left);
    assert!(left.expr_compare(small, GreaterThan));
    assert!(small.expr_compare(left, LessThan));
    assert!(left.expr_compare(left, Equal));
    assert!(!left.expr_compare(tied, Equal));
    assert!(left.expr_compare(tied, NotEqual));
    assert!(left.expr_compare(tied, GreaterEqual));
    assert!(left.expr_compare(tied, LessEqual));
    assert!(!left.expr_compare(tied, LessThan));
    assert!(!left.expr_compare(tied, GreaterThan));
    assert_eq!(left.expr_min(tied), left);
    assert_eq!(left.expr_max(tied), left);
}

#[test]
fn complex32_expression_operations() {
    let c = Complex32::new;
    let z = c(1.25, -0.75);
    check_transcendentals(z, z, 1e-5);
    // The squared norm is 1 + EPSILON, but the magnitude rounds back to 1.
    let tiny = f32::EPSILON.sqrt();
    check_complex_order(c(1.0, 0.0), c(1.0, tiny), c(tiny, -1.0));
    assert_eq!(z.expr_abs(), c(z.norm(), 0.0));
    assert_eq!(z.expr_conj(), c(1.25, 0.75));
    assert_eq!(z.expr_ceil(), c(2.0, 0.0));
    assert_eq!(z.expr_floor(), c(1.0, -1.0));
    assert_eq!(z.expr_round(), c(1.0, -1.0));
    assert!((z.expr_sign() - z / z.norm()).norm() < 1e-5);
    assert_eq!(Complex32::ZERO.expr_sign(), Complex32::ZERO);
    assert!((z.expr_pow(c(0.5, 0.0)) - z.sqrt()).norm() < 1e-5);
    assert_eq!(c(5.5, 7.25).expr_fmod(c(2.0, 3.0)), c(1.5, 1.25));
    assert_eq!(
        c(3.0, 4.0).expr_atan2(c(2.0, 5.0)),
        c(3.0f32.atan2(2.0), 4.0f32.atan2(5.0))
    );
    let nan = c(f32::NAN, 0.0);
    assert!(z.expr_min(nan).expr_isnan());
    assert_eq!(nan.expr_min(z), z);
    assert_eq!(Complex32::from_f64_lossy(2.0), c(2.0, 0.0));
    assert_eq!(c(3.0, 4.0).to_f64_lossy(), 5.0);
}

#[test]
fn complex64_expression_operations() {
    let c = Complex64::new;
    let z = c(-1.5, 0.25);
    check_transcendentals(z, z, 1e-12);
    check_complex_order(c(1.0, 0.0), c(3.0, 4.0), c(4.0, -3.0));
    assert_eq!(z.expr_abs(), c(z.norm(), 0.0));
    assert_eq!(z.expr_conj(), c(-1.5, -0.25));
    assert_eq!(z.expr_ceil(), c(-1.0, 1.0));
    assert_eq!(z.expr_floor(), c(-2.0, 0.0));
    assert_eq!(z.expr_round(), c(-2.0, 0.0));
    assert!((z.expr_sign() - z / z.norm()).norm() < 1e-12);
    assert_eq!(Complex64::ZERO.expr_sign(), Complex64::ZERO);
    assert!((z.expr_pow(c(2.0, 0.0)) - z * z).norm() < 1e-12);
    assert_eq!(c(5.5, 7.25).expr_fmod(c(2.0, 3.0)), c(1.5, 1.25));
    assert_eq!(
        c(3.0, 4.0).expr_atan2(c(2.0, 5.0)),
        c(3.0f64.atan2(2.0), 4.0f64.atan2(5.0))
    );
    let nan = c(0.0, f64::NAN);
    assert!(z.expr_max(nan).expr_isnan());
    assert_eq!(nan.expr_max(z), z);
    assert_eq!(c(3.0, 4.0).to_f64_lossy(), 5.0);
}
