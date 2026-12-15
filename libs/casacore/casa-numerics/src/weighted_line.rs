// SPDX-License-Identifier: LGPL-3.0-or-later
//! Weighted straight lines with casacore LinearFitSVD rank handling.

use crate::CasacoreLdlt;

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
/// `LinearFitSVD`. A numerically dependent slope gives the minimum-norm
/// solution in the remaining direction. Its formal errors describe only
/// that direction. Returns `None` for mismatched or invalid observations
/// or when no parameter can be constrained.
#[must_use]
pub fn fit_weighted_line(x: &[f64], y: &[f64], weights: &[f64]) -> Option<WeightedLine> {
    if x.len() != y.len() || x.len() != weights.len() {
        return None;
    }
    let (mut sw, mut sx, mut sxx, mut sy, mut sxy) = (0., 0., 0., 0., 0.);
    for ((&xi, &yi), &w) in x.iter().zip(y).zip(weights) {
        if !xi.is_finite() || !yi.is_finite() || !w.is_finite() || w <= 0. {
            return None;
        }
        sw += w;
        sx += w * xi;
        sxx += w * xi * xi;
        sy += w * yi;
        sxy += w * xi * yi;
    }
    const PRECISION: f64 = 1e-8 * 1e-8;
    if sw <= PRECISION || ![sw, sx, sxx, sy, sxy].into_iter().all(f64::is_finite) {
        return None;
    }
    let mut normal = [sw, sx, sx, sxx];
    let (intercept, slope, intercept_error, slope_error, rank) =
        if let Some(factor) = CasacoreLdlt::factor(&mut normal, 2, PRECISION) {
            let mut params = [sy, sxy];
            let mut first = [1., 0.];
            let mut second = [0., 1.];
            factor.solve(&mut params)?;
            factor.solve(&mut first)?;
            factor.solve(&mut second)?;
            (params[0], params[1], first[0].sqrt(), second[1].sqrt(), 2)
        } else {
            // Project the fitted mean and its uncertainty onto [1, mean(x)].
            let mean = sx / sw;
            let scale = 1. / (1. + mean * mean);
            let value = sy / sw * scale;
            let error = scale / sw.sqrt();
            (value, value * mean, error, error * mean.abs(), 1)
        };
    let chi_squared = x
        .iter()
        .zip(y)
        .zip(weights)
        .map(|((&xi, &yi), &w)| w * (yi - (intercept + slope * xi)).powi(2))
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
    fn rejects_invalid_rows() {
        assert!(fit_weighted_line(&[], &[], &[]).is_none());
        assert!(fit_weighted_line(&[0.], &[1.], &[]).is_none());
        assert!(fit_weighted_line(&[0.], &[1.], &[0.]).is_none());
        assert!(fit_weighted_line(&[0.], &[f64::NAN], &[1.]).is_none());
    }
}
