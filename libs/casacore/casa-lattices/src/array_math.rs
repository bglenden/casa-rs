// SPDX-License-Identifier: LGPL-3.0-or-later
//! Array-level mathematical utilities mirroring C++ `casacore/casa/Arrays/ArrayMath.h`.
//!
//! `ndarray` already covers element-wise arithmetic and basic reductions
//! (`sum`, `mean`). The functions here fill the gaps needed for idiomatic
//! casa-rs code:
//!
//! | Rust                 | C++ equivalent                                     |
//! |----------------------|----------------------------------------------------|
//! | [`array_median`]     | `casacore::median(arr)`                            |
//! | [`array_fractile`]   | `casacore::fractile(arr, fraction)`                |
//! | [`array_madfm`]      | `casacore::madfm(arr)`                             |
//! | [`near`]             | `casacore::near(a, b)` (f64 default tol=1e-13)     |
//! | [`near_f32`]         | `casacore::near(a, b)` (f32 default tol=1e-5)      |
//! | [`near_tol`]         | `casacore::near(a, b, tol)`                        |
//! | [`near_abs`]         | `casacore::nearAbs(a, b, tol)`                     |

use ndarray::ArrayD;

use crate::statistics::{
    StatsElement, casacore_fractile_in_place, casacore_madfm_in_place, casacore_median_in_place,
};

// ─────────────────────────────────────────────────────────────────────────────
// Order statistics (array-level)
// ─────────────────────────────────────────────────────────────────────────────

/// Compute the median of all elements in `arr`.
///
/// For even-length arrays the two middle elements are averaged, matching C++
/// `casacore::median(arr, takeEvenMean=true)`. Any `NaN` values sort after
/// `+∞` under a strict total order. Returns `f64::NAN` if `arr` is empty.
///
/// # Example
///
/// ```rust
/// use casa_lattices::array_median;
/// use ndarray::{ArrayD, IxDyn};
///
/// let a = ArrayD::from_shape_vec(IxDyn(&[4]), vec![3.0_f32, 1.0, 4.0, 2.0]).unwrap();
/// // sorted: [1,2,3,4], median = (2+3)/2 = 2.5
/// assert_eq!(array_median(&a), 2.5);
/// ```
pub fn array_median<T: StatsElement>(arr: &ArrayD<T>) -> f64 {
    let mut values: Vec<f64> = arr.iter().map(|v| v.to_f64_stats()).collect();
    casacore_median_in_place(&mut values)
}

/// Compute the `fraction`-th fractile (percentile) of all elements in `arr`.
///
/// Uses C++ `casacore::fractile` semantics: returns
/// `sorted[floor((n-1)*fraction + 0.01)]` — nearest-rank selection with the
/// C++ epsilon offset. Any `NaN` values sort after `+∞`. Returns `f64::NAN` if
/// `arr` is empty or `fraction` is `NaN` or outside `[0.0, 1.0]`.
///
/// # Example
///
/// ```rust
/// use casa_lattices::array_fractile;
/// use ndarray::{ArrayD, IxDyn};
///
/// // indgen 0..63
/// let a = ArrayD::from_shape_fn(IxDyn(&[64]), |idx| idx[0] as f32);
/// // C++ fractile(arr, 0.25) = sorted[floor(63*0.25+0.01)] = sorted[15] = 15
/// assert_eq!(array_fractile(&a, 0.25), 15.0);
/// assert_eq!(array_fractile(&a, 0.75), 47.0);
/// ```
pub fn array_fractile<T: StatsElement>(arr: &ArrayD<T>, fraction: f64) -> f64 {
    if arr.is_empty() || !(0.0..=1.0).contains(&fraction) {
        return f64::NAN;
    }
    let mut values: Vec<f64> = arr.iter().map(|v| v.to_f64_stats()).collect();
    casacore_fractile_in_place(&mut values, fraction)
}

/// Compute the median absolute deviation from the median.
///
/// Matches C++ `casacore::madfm(arr)`. Any `NaN` values sort after `+∞`.
/// Returns `f64::NAN` if `arr` is empty.
///
/// # Example
///
/// ```rust
/// use casa_lattices::array_madfm;
/// use ndarray::{ArrayD, IxDyn};
///
/// let a = ArrayD::from_shape_fn(IxDyn(&[64]), |idx| idx[0] as f32);
/// // For indgen 0..63: median=31.5, madfm=16.0
/// assert_eq!(array_madfm(&a), 16.0);
/// ```
pub fn array_madfm<T: StatsElement>(arr: &ArrayD<T>) -> f64 {
    let mut values: Vec<f64> = arr.iter().map(|v| v.to_f64_stats()).collect();
    casacore_madfm_in_place(&mut values)
}

// ─────────────────────────────────────────────────────────────────────────────
// Tolerance comparison (near / nearAbs)
// ─────────────────────────────────────────────────────────────────────────────

/// Relative-tolerance comparison for `f64` values.
///
/// Returns `true` if `|a - b| <= tol * max(|a|, |b|)`.
///
/// Default tolerance for `f64` is `1e-13`, matching C++
/// `casacore::near(Double, Double)` (`casacore/casa/BasicMath/Math.cc`).
///
/// # Special cases
///
/// - Returns `true` if `a == b` (including equal infinities).
/// - Returns `false` if `a` and `b` have opposite signs.
/// - Returns `true` if one operand is zero and the other has magnitude at most
///   `(1 + tol) * f64::MIN_POSITIVE`.
/// - Matching C++ `casacore::near`, an infinite operand compared against a
///   same-signed finite operand evaluates `inf <= inf` and returns `true`.
///
/// # Example
///
/// ```rust
/// use casa_lattices::near;
/// assert!(near(1.0, 1.0 + 1e-14));
/// assert!(!near(1.0, 1.001));
/// ```
pub fn near(a: f64, b: f64) -> bool {
    near_tol(a, b, 1e-13)
}

/// Relative-tolerance comparison for `f32`-precision values.
///
/// Uses tolerance `1e-5` and `f32::MIN_POSITIVE` (`FLT_MIN`) near zero,
/// matching C++ `casacore::near(Float, Float)`.
pub fn near_f32(a: f64, b: f64) -> bool {
    near_tol_with_min(a, b, 1e-5, f64::from(f32::MIN_POSITIVE))
}

/// Relative-tolerance comparison with explicit tolerance.
///
/// Mirrors C++ `casacore::near(Double, Double, Double)`.
pub fn near_tol(a: f64, b: f64, tol: f64) -> bool {
    near_tol_with_min(a, b, tol, f64::MIN_POSITIVE)
}

fn near_tol_with_min(a: f64, b: f64, tol: f64, min_positive: f64) -> bool {
    if tol <= 0.0 {
        return a == b;
    }
    if a == b {
        return true;
    }
    if a == 0.0 {
        return b.abs() <= (1.0 + tol) * min_positive;
    }
    if b == 0.0 {
        return a.abs() <= (1.0 + tol) * min_positive;
    }
    if (a > 0.0) != (b > 0.0) {
        return false;
    }
    (a - b).abs() <= tol * a.abs().max(b.abs())
}

/// Absolute-tolerance comparison.
///
/// Returns `true` if `|a - b| <= tol`, mirroring C++
/// `casacore::nearAbs(Double, Double, Double)` (including `false` when both
/// operands are infinite because `inf - inf` is `NaN`).
pub fn near_abs(a: f64, b: f64, tol: f64) -> bool {
    (a - b).abs() <= tol
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ArrayLattice, LatticeStatistics, Statistic};
    use ndarray::{ArrayD, IxDyn};

    #[test]
    fn order_statistics_match_casacore_semantics() {
        let values = ArrayD::from_shape_vec(IxDyn(&[2, 3]), vec![9.0_f32, 1.0, 4.0, 7.0, 3.0, 6.0])
            .expect("valid test array");

        assert_eq!(array_median(&values), 5.0);
        assert_eq!(array_fractile(&values, 0.25), 3.0);
        assert_eq!(array_fractile(&values, 0.75), 6.0);
        assert_eq!(array_madfm(&values), 2.0);
    }

    #[test]
    fn order_statistics_sort_nans_last_without_panicking() {
        // Matches CASA 6.7.6-14 oracle on 0..99 with index 22 set to NaN:
        // sorted with NaN last -> indices 49, 50 are 50 and 51 -> median = 50.5, madfm = 25.0.
        let mut vals: Vec<f32> = (0..100).map(|i| i as f32).collect();
        vals[22] = f32::NAN;
        let arr = ArrayD::from_shape_vec(IxDyn(&[10, 10]), vals).unwrap();
        assert_eq!(array_median(&arr), 50.5);
        assert_eq!(array_fractile(&arr, 0.25), 25.0);
        assert_eq!(array_fractile(&arr, 0.75), 75.0);
        assert_eq!(array_madfm(&arr), 25.0);

        // Verify LatticeStatistics order stats agree and do not panic on NaN.
        let lat = ArrayLattice::new(arr);
        let stats = LatticeStatistics::new(&lat);
        assert_eq!(stats.get_statistic(Statistic::Median).unwrap()[[0]], 50.5);
        assert_eq!(
            stats.get_statistic(Statistic::MedAbsDevMed).unwrap()[[0]],
            25.0
        );

        // Small NaN-barrier case (including negative NaN).
        let barrier =
            ArrayD::from_shape_vec(IxDyn(&[5]), vec![10.0_f64, 20.0, -f64::NAN, 1.0, 2.0]).unwrap();
        assert_eq!(array_median(&barrier), 10.0);
        assert_eq!(array_madfm(&barrier), 9.0);

        // Larger reversed array with periodic NaNs that previously panicked driftsort.
        let big: Vec<f64> = (0..64)
            .rev()
            .map(|i| if i % 7 == 0 { f64::NAN } else { i as f64 })
            .collect();
        let big_arr = ArrayD::from_shape_vec(IxDyn(&[64]), big).unwrap();
        assert_eq!(array_median(&big_arr), 37.5);
        assert!(!array_madfm(&big_arr).is_nan());
    }

    #[test]
    fn order_statistics_return_nan_for_empty_arrays_and_invalid_fractions() {
        let empty = ArrayD::<f64>::zeros(IxDyn(&[0]));
        assert!(array_median(&empty).is_nan());
        assert!(array_fractile(&empty, 0.5).is_nan());
        assert!(array_madfm(&empty).is_nan());

        let arr = ArrayD::from_shape_vec(IxDyn(&[5]), vec![10.0, 20.0, 30.0, 40.0, 50.0]).unwrap();
        assert!(array_fractile(&arr, f64::NAN).is_nan());
        assert!(array_fractile(&arr, -0.01).is_nan());
        assert!(array_fractile(&arr, 1.01).is_nan());
        assert_eq!(array_fractile(&arr, 0.0), 10.0);
        assert_eq!(array_fractile(&arr, 1.0), 50.0);
    }

    #[test]
    fn near_wrappers_use_expected_default_tolerances() {
        assert!(near(1.0, 1.0 + 5.0e-14));
        assert!(!near(1.0, 1.0 + 5.0e-12));

        assert!(near_f32(1.0, 1.0 + 5.0e-6));
        assert!(!near_f32(1.0, 1.0 + 5.0e-4));
        assert!(near_f32(0.0, f64::from(f32::MIN_POSITIVE)));
        assert!(!near_f32(0.0, 1.0e-30));
    }

    #[test]
    fn near_tol_handles_special_cases() {
        assert!(near_tol(3.0, 3.0, 0.0));
        assert!(!near_tol(3.0, 4.0, 0.0));

        assert!(near_tol(f64::INFINITY, f64::INFINITY, 1.0));

        let tiny = f64::MIN_POSITIVE;
        assert!(near_tol(0.0, tiny, 0.5));
        assert!(near_tol(tiny, 0.0, 0.5));
        assert!(!near_tol(0.0, 1.0e-100, 0.5));

        assert!(!near_tol(1.0, -1.0, 0.1));
        assert!(near_tol(10.0, 10.5, 0.05));
        assert!(!near_tol(10.0, 10.6, 0.05));
    }

    #[test]
    fn near_abs_uses_absolute_tolerance() {
        assert!(near_abs(1.0, 1.049, 0.05));
        assert!(!near_abs(1.0, 1.06, 0.05));
    }
}
