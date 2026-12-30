// SPDX-License-Identifier: LGPL-3.0-or-later
//! Weighted polynomial fits for one visibility row and correlation component.

use std::num::NonZeroUsize;

use crate::solve_weighted_active_flat;

/// Weight handling for the continuum fit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowWeights {
    /// Use the caller's weights for one fit, as in the imaging continuum stage.
    Supplied,
    /// Normalize the initial weights and refit with CASA's residual weights
    /// for up to this many passes. One pass performs only the normalized fit.
    Reweighted(NonZeroUsize),
}

/// Fit a real polynomial to admitted channels of one visibility row.
///
/// Each sample is `(coordinate, observed, weight)`. Supply a cloneable iterator
/// over the admitted channels, with finite coordinates on the caller's
/// frequency basis and positive finite weights. The caller selects usable
/// channels and reduces `terms` when fewer channels are available. Fit real and
/// imaginary components independently.
///
/// Returns coefficients in increasing power order, or `None` if the input
/// cannot be fitted (including non-finite polynomial powers). Rank-deficient
/// designs use a relative SVD cutoff of `1e-12 * sigma_max`.
#[must_use]
pub fn fit_polynomial_row(
    samples: impl ExactSizeIterator<Item = (f64, f64, f64)> + Clone,
    terms: usize,
    weights: RowWeights,
) -> Option<Vec<f64>> {
    let count = samples.len();
    if terms == 0 || count < terms {
        return None;
    }
    let passes = match weights {
        RowWeights::Supplied => 1,
        RowWeights::Reweighted(passes) => passes.get(),
    };
    let total = count.checked_mul(terms)?;
    let mut observed = Vec::with_capacity(count);
    let mut row_weights = Vec::with_capacity(count);
    let mut basis = Vec::with_capacity(total);

    for (coordinate, value, weight) in samples.clone() {
        if !coordinate.is_finite() || !value.is_finite() || !weight.is_finite() || weight <= 0.0 {
            return None;
        }
        let mut power = 1.0_f64;
        for _ in 0..terms {
            if !power.is_finite() {
                return None;
            }
            basis.push(power);
            power *= coordinate;
        }
        observed.push(value);
        row_weights.push(weight);
    }
    if observed.len() != count {
        return None;
    }

    let mut coefficients =
        solve_weighted_active_flat(&basis, &observed, &row_weights, None, terms)?;
    if passes == 1 {
        return Some(coefficients);
    }

    let mut active = vec![true; count];
    let amplitude = observed.iter().map(|v| v.abs()).fold(0.0_f64, f64::max);
    for _ in 1..passes {
        if !update_weights(
            samples.clone(),
            &observed,
            &mut row_weights,
            &mut active,
            &coefficients,
            amplitude,
        ) {
            return Some(coefficients);
        }
        coefficients =
            solve_weighted_active_flat(&basis, &observed, &row_weights, Some(&active), terms)?;
    }
    Some(coefficients)
}

fn update_weights(
    samples: impl Iterator<Item = (f64, f64, f64)>,
    observed: &[f64],
    weights: &mut [f64],
    active: &mut [bool],
    coefficients: &[f64],
    amplitude: f64,
) -> bool {
    let mut largest = 0.0_f64;
    for (((coordinate, _, _), (&value, weight)), &is_active) in samples
        .zip(observed.iter().zip(weights.iter_mut()))
        .zip(active.iter())
    {
        let residual = if is_active {
            let prediction = coefficients
                .iter()
                .rev()
                .fold(0.0, |sum, coeff| sum * coordinate + coeff);
            (value - prediction).abs()
        } else {
            0.0
        };
        if !residual.is_finite() {
            return false;
        }
        largest = largest.max(residual);
        *weight = residual;
    }
    if largest <= amplitude * 64.0 * f64::EPSILON {
        return false;
    }
    let tie_tol = amplitude.max(largest) * 64.0 * f64::EPSILON;
    let mut surviving = 0usize;
    for (weight, is_active) in weights.iter_mut().zip(active.iter_mut()) {
        if *is_active && largest - *weight > tie_tol {
            *weight = (largest - *weight) / largest;
            surviving += 1;
        } else {
            *is_active = false;
            *weight = 0.0;
        }
    }
    surviving > 0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_or_invalid_rows_fail_before_the_svd() {
        assert!(fit_polynomial_row(std::iter::empty(), 1, RowWeights::Supplied).is_none());
        assert!(
            fit_polynomial_row(std::iter::once((0.0, 2.0, 1.0)), 0, RowWeights::Supplied).is_none()
        );
        for sample in [
            (f64::NAN, 2.0, 1.0),
            (0.0, f64::INFINITY, 1.0),
            (0.0, 2.0, 0.0),
        ] {
            assert!(fit_polynomial_row(std::iter::once(sample), 1, RowWeights::Supplied).is_none());
        }
    }

    #[test]
    fn overflowing_polynomial_powers_return_none_without_hanging() {
        let samples = [
            (1e100, 1.0, 1.0),
            (2e100, 2.0, 1.0),
            (3e100, 3.0, 1.0),
            (4e100, 4.0, 1.0),
            (5e100, 5.0, 1.0),
        ];
        assert!(fit_polynomial_row(samples.into_iter(), 5, RowWeights::Supplied).is_none());
    }

    #[test]
    fn supplied_weights_are_scale_invariant_across_extreme_magnitudes() {
        let make = |w: f64| {
            [0, 1, 2, 5, 6, 7].map(move |ch| {
                let x = 1.0 - 2.0 * f64::from(ch) / 7.0;
                (x, 3.0 + 1.5 * x, w)
            })
        };
        for w in [1e-30, 1e-26, 1.0, 1e24] {
            let fit = fit_polynomial_row(make(w).into_iter(), 2, RowWeights::Supplied).unwrap();
            assert!((fit[0] - 3.0).abs() < 1e-12, "w={w}: {fit:?}");
            assert!((fit[1] - 1.5).abs() < 1e-12, "w={w}: {fit:?}");
        }
        // Rank-deficient and near-rank-deficient designs keep bounded minimum-norm regularization.
        for w in [1e-30, 1.0, 1e10, 1e24] {
            let exact_dup = [(1.0, 2.0, w), (1.0, 4.0, 3.0 * w)];
            let fit = fit_polynomial_row(exact_dup.into_iter(), 2, RowWeights::Supplied).unwrap();
            assert!((fit[0] - 1.75).abs() < 1e-12, "exact w={w}: {fit:?}");
            assert!((fit[1] - 1.75).abs() < 1e-12, "exact w={w}: {fit:?}");

            let near_dup = [(1.0, 2.0, w), (1.0 + 1e-13, 4.0, 3.0 * w)];
            let near = fit_polynomial_row(near_dup.into_iter(), 2, RowWeights::Supplied).unwrap();
            assert!((near[0] - 1.75).abs() < 1e-2, "near w={w}: {near:?}");
            assert!((near[1] - 1.75).abs() < 1e-2, "near w={w}: {near:?}");
        }
    }

    #[test]
    fn reweighted_fit_preserves_prior_estimate_on_tied_residuals_and_wide_weights() {
        let passes2 = RowWeights::Reweighted(NonZeroUsize::new(2).unwrap());
        let tied_const = [(0.0, 101.0, 1.0), (1.0, 99.0, 1.0)];
        let c = fit_polynomial_row(tied_const.into_iter(), 1, passes2).unwrap();
        assert!((c[0] - 100.0).abs() < 1e-12, "{c:?}");

        let tied_linear = [
            (-1.0, 101.0, 1.0),
            (-0.5, 99.0, 1.0),
            (0.5, 99.0, 1.0),
            (1.0, 101.0, 1.0),
        ];
        let l = fit_polynomial_row(tied_linear.into_iter(), 2, passes2).unwrap();
        assert!((l[0] - 100.0).abs() < 1e-12 && l[1].abs() < 1e-12, "{l:?}");

        let wide = [(-1.0, 1.0, 1e-200), (1.0, 3.0, 1e200)];
        let w = fit_polynomial_row(
            wide.into_iter(),
            2,
            RowWeights::Reweighted(NonZeroUsize::new(1).unwrap()),
        )
        .unwrap();
        assert!(
            (w[0] - 1.5).abs() < 1e-12 && (w[1] - 1.5).abs() < 1e-12,
            "{w:?}"
        );
    }
}
