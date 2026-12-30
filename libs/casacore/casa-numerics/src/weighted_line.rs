// SPDX-License-Identifier: LGPL-3.0-or-later
//! Weighted straight lines with casacore LinearFitSVD rank handling.

/// Fit and formal errors for a line with independent measurement errors.
#[derive(Clone, Copy, Debug)]
pub struct WeightedLine {
    /// Fitted value at x = 0.
    pub intercept: f64,
    /// Change in fitted value per unit x.
    pub slope: f64,
    /// Standard error of the intercept.
    pub intercept_error: f64,
    /// Standard error of the slope.
    pub slope_error: f64,
    /// Sum of weighted squared residuals before degrees-of-freedom correction.
    pub chi_squared: f64,
    /// Number of independent model parameters under the casacore rank test.
    pub rank: usize,
}

/// Fit `intercept + slope * x` with inverse-variance weights.
///
/// Uses the zero initial polynomial and rank threshold of casacore's
/// `LinearFitSVD`. Centered weighted sums avoid catastrophic cancellation
/// when `x` is shifted far from zero while preserving the exact casacore
/// collinearity boundary. A numerically dependent slope gives the minimum-norm
/// solution in the remaining direction. Its formal errors describe only that
/// direction. Returns `None` for mismatched or invalid observations or when no
/// parameter can be constrained.
#[must_use]
pub fn fit_weighted_line(x: &[f64], y: &[f64], weights: &[f64]) -> Option<WeightedLine> {
    if x.len() != y.len() || x.len() != weights.len() {
        return None;
    }
    let (mut sw, mut sx, mut sy) = (0.0_f64, 0.0_f64, 0.0_f64);
    for ((&xi, &yi), &w) in x.iter().zip(y).zip(weights) {
        if !xi.is_finite() || !yi.is_finite() || !w.is_finite() || w <= 0.0 {
            return None;
        }
        sw += w;
        sx += w * xi;
        sy += w * yi;
    }
    const PRECISION: f64 = 1e-8 * 1e-8;
    if sw <= PRECISION || ![sw, sx, sy].into_iter().all(f64::is_finite) {
        return None;
    }
    let mean_x = sx / sw;
    let mean_y = sy / sw;
    if !mean_x.is_finite() || !mean_y.is_finite() {
        return None;
    }
    let (mut sxx_c, mut sxy_c) = (0.0_f64, 0.0_f64);
    for ((&xi, &yi), &w) in x.iter().zip(y).zip(weights) {
        let dx = xi - mean_x;
        let dy = yi - mean_y;
        sxx_c += w * dx * dx;
        sxy_c += w * dx * dy;
    }
    if !sxx_c.is_finite() || !sxy_c.is_finite() {
        return None;
    }
    // In exact arithmetic, the uncentered normal diagonal is `sxx = sw * mean_x^2 + sxx_c`
    // and the LDLT Schur complement pivot is `sxx_c >= 0`. Test `(sxx_c / sxx) * sxx_c`
    // to preserve casacore's exact `d1^2 / sxx > PRECISION` boundary without cancellation
    // or squaring overflow.
    let sxx = sw * mean_x * mean_x + sxx_c;
    let rel_var_floor = 16.0 * f64::EPSILON * f64::EPSILON;
    let full_rank = sxx_c > 0.0
        && sxx.is_finite()
        && sxx > 0.0
        && sxx_c > sxx * rel_var_floor
        && (sxx_c / sxx) * sxx_c > PRECISION;
    let (intercept, slope, intercept_error, slope_error, rank) = if full_rank {
        let slope = sxy_c / sxx_c;
        let intercept = mean_y - slope * mean_x;
        let slope_error = (1.0 / sxx_c).sqrt();
        let intercept_error = (1.0 / sw).sqrt().hypot(mean_x / sxx_c.sqrt());
        (intercept, slope, intercept_error, slope_error, 2)
    } else {
        // Project the fitted mean and its uncertainty onto [1, mean_x] without
        // overflowing `mean_x * mean_x` at extreme coordinates.
        let norm = 1.0_f64.hypot(mean_x);
        let inv_norm = 1.0 / norm;
        let inv_sq = inv_norm * inv_norm;
        let intercept = mean_y * inv_sq;
        let slope = (mean_y * inv_norm) * (mean_x * inv_norm);
        let inv_sqrt_sw = 1.0 / sw.sqrt();
        let intercept_error = inv_sq * inv_sqrt_sw;
        let slope_error = (inv_norm * (mean_x.abs() * inv_norm)) * inv_sqrt_sw;
        (intercept, slope, intercept_error, slope_error, 1)
    };
    let chi_squared = x
        .iter()
        .zip(y)
        .zip(weights)
        .map(|((&xi, &yi), &w)| {
            let fitted = if rank == 2 {
                mean_y + slope * (xi - mean_x)
            } else {
                intercept + slope * xi
            };
            let residual = yi - fitted;
            w * residual * residual
        })
        .sum::<f64>();
    [intercept, slope, intercept_error, slope_error, chi_squared]
        .into_iter()
        .all(f64::is_finite)
        .then_some(WeightedLine {
            intercept,
            slope,
            intercept_error,
            slope_error,
            chi_squared,
            rank,
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn measured_errors_set_the_line_covariance() {
        let fit = fit_weighted_line(&[-1., 0., 1.], &[0., 2., 4.], &[1., 2., 1.]).unwrap();
        assert_eq!(fit.rank, 2);
        assert_eq!((fit.intercept, fit.slope, fit.chi_squared), (2., 2., 0.));
        assert_eq!(fit.intercept_error, 0.5);
        assert!((fit.slope_error.powi(2) - 0.5).abs() < 1e-14);
    }

    #[test]
    fn narrow_span_preserves_only_the_constrained_direction() {
        let x = [2. - 1e-6, 2., 2. + 1e-6];
        let y = [4., 5., 6.];
        let fit = fit_weighted_line(&x, &y, &[1.; 3]).unwrap();
        assert_eq!(fit.rank, 1);
        assert!((fit.intercept - 1.).abs() < 1e-12);
        assert!((fit.slope - 2.).abs() < 1e-12);
        assert!((fit.intercept_error - 1. / (5. * 3_f64.sqrt())).abs() < 1e-12);
        assert!((fit.slope_error - 2. * fit.intercept_error).abs() < 1e-12);
        assert_eq!(fit_weighted_line(&x, &y, &[1e14; 3]).unwrap().rank, 2);
    }

    #[test]
    fn shifted_coordinates_retain_full_precision_and_exact_rank_boundary() {
        for (x0, weight) in [(1e8_f64, 1.0_f64), (1e7, 1e14), (1e8, 1e14), (1e9, 1e14)] {
            let x = [x0, x0 + 1.0, x0 + 2.0];
            let y = [1.0, 3.0, 5.0];
            let fit = fit_weighted_line(&x, &y, &[weight; 3]).unwrap();
            assert_eq!(fit.rank, 2, "x0={x0} w={weight}");
            assert!(
                (fit.slope - 2.0).abs() < 1e-12,
                "x0={x0} w={weight}: {fit:?}"
            );
            assert!(
                (fit.slope_error - (1.0 / (2.0 * weight)).sqrt()).abs() < 1e-12 * fit.slope_error,
                "x0={x0} w={weight}: {fit:?}"
            );
            assert!(fit.chi_squared < 1e-24, "x0={x0} w={weight}: {fit:?}");
        }
        // CASA 6.7.6-14 ImagePol::rotationMeasure narrow-band rank-1 control (df=10Hz @ 100MHz)
        let c = 299_792_458.0_f64;
        let lam2 = [0.0, 10.0, 20.0, 30.0].map(|df| (c / (1e8 + df)).powi(2));
        let fit = fit_weighted_line(&lam2, &[0.816; 4], &[40_000.0; 4]).unwrap();
        assert_eq!(fit.rank, 1);
        assert!((fit.slope_error - 0.000_274_75).abs() < 1e-7);

        // Extreme constant coordinates do not overflow rank-1 projection.
        let big = fit_weighted_line(&[1e155; 3], &[5.0; 3], &[1e-10; 3]).unwrap();
        assert_eq!(big.rank, 1);
        assert!(big.chi_squared.abs() < 1e-20, "{big:?}");
    }

    #[test]
    fn rejects_invalid_rows() {
        assert!(fit_weighted_line(&[], &[], &[]).is_none());
        assert!(fit_weighted_line(&[0.], &[1.], &[]).is_none());
        assert!(fit_weighted_line(&[0.], &[1.], &[0.]).is_none());
        assert!(fit_weighted_line(&[0.], &[f64::NAN], &[1.]).is_none());
    }
}
