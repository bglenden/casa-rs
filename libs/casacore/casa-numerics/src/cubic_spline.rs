// SPDX-License-Identifier: LGPL-3.0-or-later
//! One-dimensional cubic spline tridiagonal solvers and evaluators.
//!
//! Provides both general non-uniform 1D cubic splines (natural, clamped, and
//! not-a-knot boundary conditions) and unit-spaced lattice cubic splines
//! matching casacore's `InterpolateArray1D`.

use std::ops::{Add, Div, Mul, Sub};

/// Real scalar operations needed by generic unit-spaced cubic spline solvers.
pub trait SplineReal: Copy + PartialOrd {
    /// Operation table for this scalar type.
    const OPS: SplineRealOps<Self>;
    /// Additive identity.
    fn zero() -> Self;
    /// Multiplicative identity.
    fn one() -> Self;
    /// Convert a finite `f64` constant or index.
    fn from_f64(value: f64) -> Self;
    /// Convert to a `usize` index when representable.
    fn to_usize(self) -> Option<usize>;
    /// Ceiling value.
    fn ceil(self) -> Self;
    /// Maximum of two values.
    fn max(self, other: Self) -> Self;
    /// Minimum of two values.
    fn min(self, other: Self) -> Self;
}

/// Function-pointer operation table allowing arbitrary `NdFloat` scalars to invoke unit spline routines.
#[derive(Clone, Copy)]
pub struct SplineRealOps<R> {
    /// Additive identity `0`.
    pub zero: R,
    /// Multiplicative identity `1`.
    pub one: R,
    /// Constant `4`.
    pub four: R,
    /// Constant `6`.
    pub six: R,
    /// Convert `usize` index to `R`.
    pub from_usize: fn(usize) -> R,
    /// Ceiling operation.
    pub ceil: fn(R) -> R,
    /// Convert nonnegative integer value to `usize`.
    pub to_usize: fn(R) -> Option<usize>,
    /// Maximum of two `R` values.
    pub max: fn(R, R) -> R,
    /// Minimum of two `R` values.
    pub min: fn(R, R) -> R,
}

impl SplineReal for f32 {
    const OPS: SplineRealOps<Self> = SplineRealOps {
        zero: 0.0,
        one: 1.0,
        four: 4.0,
        six: 6.0,
        from_usize: |v| v as Self,
        ceil: Self::ceil,
        to_usize: |v| (v.is_finite() && v >= 0.0 && v < usize::MAX as Self).then_some(v as usize),
        max: Self::max,
        min: Self::min,
    };
    fn zero() -> Self {
        0.0
    }
    fn one() -> Self {
        1.0
    }
    fn from_f64(value: f64) -> Self {
        value as Self
    }
    fn to_usize(self) -> Option<usize> {
        (Self::OPS.to_usize)(self)
    }
    fn ceil(self) -> Self {
        f32::ceil(self)
    }
    fn max(self, other: Self) -> Self {
        f32::max(self, other)
    }
    fn min(self, other: Self) -> Self {
        f32::min(self, other)
    }
}

impl SplineReal for f64 {
    const OPS: SplineRealOps<Self> = SplineRealOps {
        zero: 0.0,
        one: 1.0,
        four: 4.0,
        six: 6.0,
        from_usize: |v| v as Self,
        ceil: Self::ceil,
        to_usize: |v| (v.is_finite() && v >= 0.0 && v < usize::MAX as Self).then_some(v as usize),
        max: Self::max,
        min: Self::min,
    };
    fn zero() -> Self {
        0.0
    }
    fn one() -> Self {
        1.0
    }
    fn from_f64(value: f64) -> Self {
        value
    }
    fn to_usize(self) -> Option<usize> {
        (Self::OPS.to_usize)(self)
    }
    fn ceil(self) -> Self {
        f64::ceil(self)
    }
    fn max(self, other: Self) -> Self {
        f64::max(self, other)
    }
    fn min(self, other: Self) -> Self {
        f64::min(self, other)
    }
}

/// Solve a tridiagonal linear system `lower[i] * x[i-1] + diag[i] * x[i] + upper[i] * x[i+1] = rhs[i]`
/// via `O(n)` partial-pivoted Gaussian elimination (`dgtsv`-style).
///
/// `lower[0]` and `upper[n - 1]` are unused. Returns `None` for empty/mismatched
/// slices, non-finite inputs, or a singular pivot.
#[must_use]
pub fn solve_tridiagonal(
    lower: &[f64],
    diag: &[f64],
    upper: &[f64],
    rhs: &[f64],
) -> Option<Vec<f64>> {
    let n = diag.len();
    if n == 0 || lower.len() != n || upper.len() != n || rhs.len() != n {
        return None;
    }
    let mut d = diag.to_vec();
    let mut du = upper.to_vec();
    let mut du2 = vec![0.0; n];
    let mut x = rhs.to_vec();
    du[n - 1] = 0.0;
    if d.iter().chain(&x).any(|v| !v.is_finite())
        || lower[1..].iter().any(|v| !v.is_finite())
        || du[..n - 1].iter().any(|v| !v.is_finite())
    {
        return None;
    }
    for i in 0..n - 1 {
        let sub = lower[i + 1];
        if d[i].abs() >= sub.abs() {
            if d[i] == 0.0 {
                return None;
            }
            let factor = sub / d[i];
            d[i + 1] -= factor * du[i];
            x[i + 1] -= factor * x[i];
        } else {
            let factor = d[i] / sub;
            d[i] = sub;
            let next_d = d[i + 1];
            let next_du = du[i + 1];
            let cur_du = du[i];
            du[i] = next_d;
            du2[i] = next_du;
            d[i + 1] = cur_du - factor * next_d;
            du[i + 1] = -factor * next_du;
            let cur_x = x[i];
            x[i] = x[i + 1];
            x[i + 1] = cur_x - factor * x[i];
        }
    }
    if !d[n - 1].is_finite() || d[n - 1] == 0.0 {
        return None;
    }
    x[n - 1] /= d[n - 1];
    if n >= 2 {
        x[n - 2] = (x[n - 2] - du[n - 2] * x[n - 1]) / d[n - 2];
    }
    for i in (0..n.saturating_sub(2)).rev() {
        x[i] = (x[i] - du[i] * x[i + 1] - du2[i] * x[i + 2]) / d[i];
    }
    x.iter().all(|v| v.is_finite()).then_some(x)
}

/// Compute second derivatives for a unit-spaced 1D natural cubic spline,
/// optionally invoking `check` per `batch_size` elements for cooperative cancellation.
///
/// When `casacore_compat` is `true`, back-substitution stops at index `2` to match
/// casacore `InterpolateArray1D::spline` arithmetic; otherwise back-substitution runs
/// through index `1` for an exact natural spline.
pub fn try_unit_cubic_spline_derivatives<R, V, E>(
    ops: SplineRealOps<R>,
    at: impl Fn(usize) -> V,
    count: usize,
    casacore_compat: bool,
    batch_size: usize,
    mut check: impl FnMut() -> Result<(), E>,
) -> Result<Vec<V>, E>
where
    R: Copy + PartialOrd + Add<Output = R> + Sub<Output = R> + Mul<Output = R> + Div<Output = R>,
    V: Copy + Default + Add<Output = V> + Sub<Output = V> + Mul<R, Output = V> + Div<R, Output = V>,
{
    let mut coefficients = vec![ops.zero; count];
    let mut result = vec![V::default(); count];
    if count <= 2 {
        return Ok(result);
    }
    let end = count - 1;
    let step = batch_size.max(1);
    for start in (1..end).step_by(step) {
        check()?;
        for i in start..(start + step).min(end) {
            let diagonal = ops.four - coefficients[i - 1];
            let difference = (at(i + 1) - at(i)) - (at(i) - at(i - 1));
            coefficients[i] = ops.one / diagonal;
            result[i] = (difference * ops.six - result[i - 1]) / diagonal;
        }
    }
    let min_backsub = if casacore_compat { 2 } else { 1 };
    for last in (min_backsub..end).rev().step_by(step) {
        check()?;
        for i in (last.saturating_sub(step - 1).max(min_backsub)..=last).rev() {
            result[i] = result[i] - result[i + 1] * coefficients[i];
        }
    }
    Ok(result)
}

/// Evaluate a unit-spaced 1D cubic spline at fractional index `x` over `0..derivatives.len()`.
///
/// # Panics
/// Panics if `derivatives` is empty.
pub fn evaluate_unit_cubic_spline<R, V>(
    ops: SplineRealOps<R>,
    x: R,
    at: impl Fn(usize) -> (V, bool),
    derivatives: &[V],
) -> (V, bool)
where
    R: Copy + PartialOrd + Add<Output = R> + Sub<Output = R> + Mul<Output = R> + Div<Output = R>,
    V: Copy + Add<Output = V> + Sub<Output = V> + Mul<R, Output = V> + Div<R, Output = V>,
{
    assert!(
        !derivatives.is_empty(),
        "evaluate_unit_cubic_spline requires at least one knot derivative"
    );
    let last = derivatives.len() - 1;
    if last == 0 {
        let (y, good) = at(0);
        return (y, good && x >= ops.zero && x <= ops.zero);
    }
    let max_r = (ops.from_usize)(last);
    let clamped = (ops.min)((ops.max)((ops.ceil)(x), ops.zero), max_r);
    let right = (ops.to_usize)(clamped).unwrap_or(last).max(1).min(last);
    let left = right - 1;
    let a = (ops.from_usize)(right) - x;
    let b = ops.one - a;
    let (y1, good1) = at(left);
    let (y2, good2) = at(right);
    let a3 = a * a * a - a;
    let b3 = b * b * b - b;
    let value =
        y1 * a + y2 * b + derivatives[left] * a3 / ops.six + derivatives[right] * b3 / ops.six;
    let in_bounds = x >= ops.zero && x <= max_r;
    (value, good1 && good2 && in_bounds)
}

/// Boundary condition for a non-uniform 1D cubic spline [`CubicSpline`].
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum SplineBoundary {
    /// Zero second derivatives at both endpoints (`y''(x_0) = y''(x_{n-1}) = 0`).
    Natural,
    /// Fixed first derivatives at the left and right endpoints.
    Clamped(f64, f64),
    /// Continuous third derivative across the second and penultimate knots.
    NotAKnot,
}

/// One-dimensional piecewise cubic spline over strictly increasing knot abscissae.
#[derive(Debug, Clone)]
pub struct CubicSpline {
    x: Vec<f64>,
    y: Vec<f64>,
    y2: Vec<f64>,
}

impl CubicSpline {
    /// Fit a 1D cubic spline over strictly increasing `x` coordinates and `y` values.
    ///
    /// Returns `None` if `x.len() != y.len()`, `x.len() < 2`, `x` is not strictly increasing,
    /// or non-finite values are encountered.
    #[must_use]
    pub fn new(x: Vec<f64>, y: Vec<f64>, boundary: SplineBoundary) -> Option<Self> {
        let n = x.len();
        if n < 2
            || y.len() != n
            || x.iter().chain(&y).any(|v| !v.is_finite())
            || x.windows(2).any(|w| w[1] <= w[0])
        {
            return None;
        }
        let y2 = match (n, boundary) {
            (2, SplineBoundary::Natural | SplineBoundary::NotAKnot) => vec![0.0; 2],
            (2, SplineBoundary::Clamped(dy0, dy1)) => {
                let h = x[1] - x[0];
                let s = (y[1] - y[0]) / h;
                let lower = [0.0, h];
                let diag = [2.0 * h, 2.0 * h];
                let upper = [h, 0.0];
                let rhs = [6.0 * (s - dy0), 6.0 * (dy1 - s)];
                solve_tridiagonal(&lower, &diag, &upper, &rhs)?
            }
            (3, SplineBoundary::NotAKnot) => {
                // Single quadratic through 3 points has constant second derivative.
                let h0 = x[1] - x[0];
                let h1 = x[2] - x[1];
                let d0 = (y[1] - y[0]) / h0;
                let d1 = (y[2] - y[1]) / h1;
                let d2 = 2.0 * (d1 - d0) / (h0 + h1);
                d2.is_finite().then(|| vec![d2; 3])?
            }
            (_, SplineBoundary::NotAKnot) => return Self::not_a_knot_reduced(x, y),
            _ => {
                let mut lower = vec![0.0; n];
                let mut diag = vec![0.0; n];
                let mut upper = vec![0.0; n];
                let mut rhs = vec![0.0; n];
                for i in 1..n - 1 {
                    let h0 = x[i] - x[i - 1];
                    let h1 = x[i + 1] - x[i];
                    lower[i] = h0;
                    diag[i] = 2.0 * (h0 + h1);
                    upper[i] = h1;
                    rhs[i] = 6.0 * ((y[i + 1] - y[i]) / h1 - (y[i] - y[i - 1]) / h0);
                }
                match boundary {
                    SplineBoundary::Natural => {
                        diag[0] = 1.0;
                        diag[n - 1] = 1.0;
                        solve_tridiagonal(&lower, &diag, &upper, &rhs)?
                    }
                    SplineBoundary::Clamped(dy0, dy1) => {
                        let h0 = x[1] - x[0];
                        let hn = x[n - 1] - x[n - 2];
                        diag[0] = 2.0 * h0;
                        upper[0] = h0;
                        rhs[0] = 6.0 * ((y[1] - y[0]) / h0 - dy0);
                        lower[n - 1] = hn;
                        diag[n - 1] = 2.0 * hn;
                        rhs[n - 1] = 6.0 * (dy1 - (y[n - 1] - y[n - 2]) / hn);
                        solve_tridiagonal(&lower, &diag, &upper, &rhs)?
                    }
                    SplineBoundary::NotAKnot => unreachable!("handled above"),
                }
            }
        };
        y2.iter()
            .all(|v| v.is_finite())
            .then_some(Self { x, y, y2 })
    }

    /// Solve the `(n - 2) x (n - 2)` strictly diagonally dominant interior tridiagonal
    /// system obtained by eliminating `m_0` and `m_{n-1}` via the not-a-knot conditions.
    fn not_a_knot_reduced(x: Vec<f64>, y: Vec<f64>) -> Option<Self> {
        let n = x.len();
        let h0 = x[1] - x[0];
        let h1 = x[2] - x[1];
        let hm = x[n - 2] - x[n - 3];
        let hn = x[n - 1] - x[n - 2];
        let mut lower = vec![0.0; n - 2];
        let mut diag = vec![0.0; n - 2];
        let mut upper = vec![0.0; n - 2];
        let mut rhs = vec![0.0; n - 2];
        for i in 1..n - 1 {
            let hl = x[i] - x[i - 1];
            let hr = x[i + 1] - x[i];
            let k = i - 1;
            lower[k] = hl;
            diag[k] = 2.0 * (hl + hr);
            upper[k] = hr;
            rhs[k] = 6.0 * ((y[i + 1] - y[i]) / hr - (y[i] - y[i - 1]) / hl);
        }
        // Substitute m_0 = m_1 + (h0 / h1) * (m_1 - m_2) into interior row k = 0.
        diag[0] += h0 * (h0 + h1) / h1;
        upper[0] -= h0 * h0 / h1;
        // Substitute m_{n-1} = m_{n-2} + (hn / hm) * (m_{n-2} - m_{n-3}) into k = n - 3.
        let last = n - 3;
        diag[last] += hn * (hm + hn) / hm;
        lower[last] -= hn * hn / hm;
        lower[0] = 0.0;
        upper[last] = 0.0;
        let interior = solve_tridiagonal(&lower, &diag, &upper, &rhs)?;
        let mut y2 = Vec::with_capacity(n);
        let m0 = interior[0] + (h0 / h1) * (interior[0] - interior[1]);
        let mn = interior[last] + (hn / hm) * (interior[last] - interior[last - 1]);
        y2.push(m0);
        y2.extend(interior);
        y2.push(mn);
        y2.iter()
            .all(|v| v.is_finite())
            .then_some(Self { x, y, y2 })
    }

    /// Evaluate the spline at `x_val` (extrapolating the boundary cubic outside `[x_0, x_{n-1}]`).
    #[must_use]
    pub fn evaluate(&self, x_val: f64) -> f64 {
        let n = self.x.len();
        let right = match self.x.binary_search_by(|probe| probe.total_cmp(&x_val)) {
            Ok(idx) => return self.y[idx],
            Err(idx) => idx.clamp(1, n - 1),
        };
        let left = right - 1;
        let h = self.x[right] - self.x[left];
        let a = (self.x[right] - x_val) / h;
        let b = (x_val - self.x[left]) / h;
        a * self.y[left]
            + b * self.y[right]
            + ((a * a * a - a) * self.y2[left] + (b * b * b - b) * self.y2[right]) * (h * h / 6.0)
    }

    /// Computed second derivatives at each knot.
    #[must_use]
    pub fn second_derivatives(&self) -> &[f64] {
        &self.y2
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn natural_unit_spline_reproduces_linear_data() {
        let y = [2.0_f64, 5.0, 8.0, 11.0, 14.0];
        let d2 = try_unit_cubic_spline_derivatives(
            f64::OPS,
            |i| y[i],
            y.len(),
            false,
            64,
            || Ok::<(), ()>(()),
        )
        .unwrap();
        assert!(d2.iter().all(|&v| v.abs() < 1e-12));
        let (val, good) = evaluate_unit_cubic_spline(f64::OPS, 2.35, |i| (y[i], true), &d2);
        assert!(good);
        assert!((val - (2.0 + 3.0 * 2.35)).abs() < 1e-12);
    }

    #[test]
    fn not_a_knot_spline_reproduces_exact_cubic_on_uniform_and_near_uniform_knots() {
        let cubic = |t: f64| 1.5 - 2.0 * t + 0.5 * t * t - 0.25 * t * t * t;
        let d2_exact = |t: f64| 1.0 - 1.5 * t;
        let grids = [
            vec![0.0, 1.0, 2.5, 4.0, 6.0],
            vec![0.0, 1.0, 2.0, 3.0, 4.0],
            vec![0.1, 0.2, 0.3, 0.4, 0.5],
            vec![0.1, 0.2, 0.3, 0.4],
            vec![0.0, 1.0, 2.0 + 1e-13, 3.0, 4.0],
        ];
        for x in grids {
            let y: Vec<f64> = x.iter().copied().map(cubic).collect();
            let spline = CubicSpline::new(x.clone(), y, SplineBoundary::NotAKnot).unwrap();
            for (&xi, &m) in x.iter().zip(spline.second_derivatives()) {
                assert!(
                    (m - d2_exact(xi)).abs() < 1e-12,
                    "x={x:?}: y2({xi})={m} != {}",
                    d2_exact(xi)
                );
            }
            for pair in x.windows(2) {
                let probe = 0.5 * (pair[0] + pair[1]);
                assert!(
                    (spline.evaluate(probe) - cubic(probe)).abs() < 1e-14,
                    "x={x:?} probe={probe}"
                );
            }
        }
    }

    #[test]
    fn clamped_spline_reproduces_exact_cubic() {
        let x = vec![0.0, 0.8, 2.1, 3.5];
        let cubic = |t: f64| 0.4 * t * t * t - 1.2 * t * t + 0.7 * t - 2.0;
        let deriv = |t: f64| 1.2 * t * t - 2.4 * t + 0.7;
        let y: Vec<f64> = x.iter().copied().map(cubic).collect();
        let spline =
            CubicSpline::new(x, y, SplineBoundary::Clamped(deriv(0.0), deriv(3.5))).unwrap();
        for probe in [0.2, 1.5, 2.9] {
            assert!((spline.evaluate(probe) - cubic(probe)).abs() < 1e-12);
        }
    }

    #[test]
    fn three_point_not_a_knot_rejects_overflowing_second_derivative() {
        assert!(
            CubicSpline::new(
                vec![0.0, 1e-308, 2e-308],
                vec![0.0, 1.0, 0.0],
                SplineBoundary::NotAKnot,
            )
            .is_none()
        );
    }

    #[test]
    fn tridiagonal_solver_handles_pivoted_and_near_zero_diagonal_systems() {
        let perm = solve_tridiagonal(&[0.0, 1.0], &[0.0, 0.0], &[1.0, 0.0], &[1.0, 2.0]).unwrap();
        assert!((perm[0] - 2.0).abs() < 1e-14, "{perm:?}");
        assert!((perm[1] - 1.0).abs() < 1e-14, "{perm:?}");

        let zero_d0 =
            solve_tridiagonal(&[0.0, 1.0], &[0.0, 1.0], &[1.0, 0.0], &[1.0, 2.0]).unwrap();
        assert!((zero_d0[0] - 1.0).abs() < 1e-14, "{zero_d0:?}");
        assert!((zero_d0[1] - 1.0).abs() < 1e-14, "{zero_d0:?}");

        let near = solve_tridiagonal(&[0.0, 1.0], &[1e-16, 1.0], &[1.0, 0.0], &[1.0, 2.0]).unwrap();
        assert!((near[0] - 1.0).abs() < 1e-14, "{near:?}");
        assert!((near[1] - 1.0).abs() < 1e-14, "{near:?}");

        // 4x4 system requiring row swaps and `du2` fill-in: exact x = [1, 2, 3, 4].
        let lower = [0.0, 3.0, 4.0, 2.0];
        let diag = [0.0, 1.0, 0.5, 5.0];
        let upper = [2.0, -1.0, 1.0, 0.0];
        let rhs = [4.0, 2.0, 13.5, 26.0];
        let sol = solve_tridiagonal(&lower, &diag, &upper, &rhs).unwrap();
        for (idx, (&got, expected)) in sol.iter().zip([1.0, 2.0, 3.0, 4.0]).enumerate() {
            assert!(
                (got - expected).abs() < 1e-13,
                "x[{idx}]={got} != {expected}"
            );
        }
    }

    #[test]
    #[should_panic(expected = "at least one knot derivative")]
    fn evaluate_unit_cubic_spline_panics_cleanly_on_empty_derivatives() {
        let _ = evaluate_unit_cubic_spline(f64::OPS, 0.0, |_| (0.0_f64, true), &[]);
    }
}
