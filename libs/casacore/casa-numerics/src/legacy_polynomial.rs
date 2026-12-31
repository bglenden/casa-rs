// SPDX-License-Identifier: LGPL-3.0-or-later
//! Evaluation of polynomials stored by legacy CASA calibration tables.

/// Evaluate a BPOLY Chebyshev expansion over the physical frequency interval.
/// CASA stores twice the constant term. An empty expansion represents zero.
#[must_use]
pub fn legacy_bpoly_chebyshev_value(coefficients: &[f64], x_start: f64, x_end: f64, x: f64) -> f64 {
    if coefficients.is_empty() {
        return 0.0;
    }
    if coefficients.len() == 1 || x_end == x_start {
        return 0.5_f64 * coefficients[0];
    }

    let xcap = ((x - x_start) - (x_end - x)) / (x_end - x_start);
    let mut sum = 0.5_f64 * coefficients[0];
    let mut t_prev = 1.0_f64;
    let mut t_curr = xcap;
    sum += coefficients[1] * t_curr;
    for coefficient in coefficients.iter().copied().skip(2) {
        let t_next = 2.0_f64 * xcap * t_curr - t_prev;
        sum += coefficient * t_next;
        t_prev = t_curr;
        t_curr = t_next;
    }
    sum
}

/// Evaluate the clamped cubic B-spline stored by a GSPLINE solution.
/// The first `knots.len() - 4` coefficients carry data. CASA sometimes
/// retains additional padding at the end of each receptor's coefficients.
/// Returns `None` for a malformed interval or a point outside its domain.
#[must_use]
pub fn legacy_cubic_spline(knots: &[f64], coefficients: &[f64], x: f64) -> Option<f64> {
    let count = knots.len().checked_sub(4)?;
    if count < 4
        || coefficients.len() < count
        || !x.is_finite()
        || !knots[0].is_finite()
        || !knots[knots.len() - 1].is_finite()
        || !knots.windows(2).all(|pair| pair[0] <= pair[1])
        || x < knots[3]
        || x > knots[count]
    {
        return None;
    }
    let interval = if x == knots[count] {
        knots[..=count]
            .partition_point(|&knot| knot < x)
            .saturating_sub(1)
    } else {
        knots
            .partition_point(|&knot| knot <= x)
            .saturating_sub(1)
            .min(count - 1)
    };
    let start = interval.checked_sub(3)?;
    let mut work: [f64; 4] = coefficients.get(start..=interval)?.try_into().ok()?;
    for depth in 1..=3 {
        for j in (depth..=3).rev() {
            let left = start + j;
            let span = knots[left + 4 - depth] - knots[left];
            if span <= 0.0 {
                return None;
            }
            let weight = (x - knots[left]) / span;
            work[j] = (1.0 - weight) * work[j - 1] + weight * work[j];
        }
    }
    work[3].is_finite().then_some(work[3])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chebyshev_evaluates_exact_polynomials_and_narrow_spans() {
        assert_eq!(legacy_bpoly_chebyshev_value(&[], 0.0, 1.0, 0.5), 0.0);
        assert_eq!(legacy_bpoly_chebyshev_value(&[6.0], 0.0, 1.0, 0.5), 3.0);
        assert_eq!(
            legacy_bpoly_chebyshev_value(&[6.0, 5.0], 2.0, 2.0, 2.0),
            3.0
        );

        // 0.5*c0 + c1*T1(u) + c2*T2(u) + c3*T3(u) at u = 0.5:
        // T1 = 0.5, T2 = -0.5, T3 = -1.0.
        let coeffs = [2.0, 3.0, -4.0, 5.0];
        let val = legacy_bpoly_chebyshev_value(&coeffs, 1.0e11, 1.0e11 + 4.0e6, 1.0e11 + 3.0e6);
        let expected = 1.0 + 3.0 * 0.5 - 4.0 * (-0.5) - 5.0;
        assert!((val - expected).abs() < 1.0e-12, "{val} vs {expected}");

        // Narrow positive span smaller than f64::EPSILON must keep higher terms.
        let narrow = legacy_bpoly_chebyshev_value(&[2.0, 3.0], 0.0, 1.0e-17, 1.0e-17);
        assert!((narrow - 4.0).abs() < 1.0e-12, "{narrow}");
    }

    #[test]
    fn cubic_spline_reproduces_polynomials_and_handles_endpoints_and_padding() {
        // Clamped cubic B-spline on [0, 2] with interior knot at 1:
        // Greville abscissae for [0,0,0,0, 1, 2,2,2,2] are [0, 1/3, 1, 5/3, 2].
        let knots = [0.0, 0.0, 0.0, 0.0, 1.0, 2.0, 2.0, 2.0, 2.0];
        // Linear f(x) = 2x + 1 -> coefficients equal f(greville_i), with extra trailing padding.
        let greville = [0.0, 1.0 / 3.0, 1.0, 5.0 / 3.0, 2.0];
        let mut coeffs: Vec<f64> = greville.iter().map(|&g| 2.0 * g + 1.0).collect();
        coeffs.extend([999.0, -999.0]);
        for x in [0.0, 0.25, 0.5, 1.0, 1.5, 2.0] {
            let y = legacy_cubic_spline(&knots, &coeffs, x).expect("in domain");
            assert!((y - (2.0 * x + 1.0)).abs() < 1.0e-12, "at {x}: {y}");
        }

        // Extra repeated trailing knot (multiplicity 5 at right endpoint) must evaluate at x=1.
        let extra_right = [0.0, 0.0, 0.0, 0.0, 1.0, 1.0, 1.0, 1.0, 1.0];
        let c = [1.0, 2.0, 3.0, 4.0, 99.0];
        let at_end = legacy_cubic_spline(&extra_right, &c, 1.0).expect("right endpoint");
        assert!((at_end - 4.0).abs() < 1.0e-12, "{at_end}");
    }

    #[test]
    fn cubic_spline_rejects_unsorted_nonfinite_degenerate_and_oob_inputs() {
        let valid_c = [1.0, 2.0, 3.0, 4.0, 5.0];
        // Unsorted knots.
        assert!(
            legacy_cubic_spline(&[0.0, 0.0, 0.0, 0.0, 2.0, 1.0, 1.0, 1.0], &valid_c, 0.5).is_none()
        );
        // NaN and infinite knots.
        assert!(
            legacy_cubic_spline(
                &[0.0, 0.0, 0.0, 0.0, f64::NAN, 1.0, 1.0, 1.0],
                &valid_c,
                0.5
            )
            .is_none()
        );
        assert!(
            legacy_cubic_spline(
                &[f64::NEG_INFINITY, 0.0, 0.0, 0.0, 1.0, 1.0, 1.0, 1.0],
                &valid_c,
                0.5
            )
            .is_none()
        );
        assert!(
            legacy_cubic_spline(
                &[0.0, 0.0, 0.0, 0.0, 1.0, 1.0, 1.0, f64::INFINITY],
                &valid_c,
                0.5
            )
            .is_none()
        );
        // Zero-width domain.
        assert!(legacy_cubic_spline(&[1.0; 8], &valid_c, 1.0).is_none());
        // Out of domain & non-finite x.
        let knots = [0.0, 0.0, 0.0, 0.0, 1.0, 1.0, 1.0, 1.0];
        assert!(legacy_cubic_spline(&knots, &valid_c, -0.01).is_none());
        assert!(legacy_cubic_spline(&knots, &valid_c, 1.01).is_none());
        assert!(legacy_cubic_spline(&knots, &valid_c, f64::NAN).is_none());
    }
}
