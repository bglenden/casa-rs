// SPDX-License-Identifier: LGPL-3.0-or-later
//! Sigma-clipped linear least-squares baseline fitting shared across single-dish and image cubes.

use crate::LeastSquaresDesign;

use super::basis::{PolynomialFamily, polynomial_basis_matrix, scale_monomial_coefficients};

/// Result of a sigma-clipped linear least-squares baseline fit.
#[derive(Debug, Clone)]
pub struct ClippedFitResult {
    /// Fitted basis coefficients (table-scaled for monomial polynomials).
    pub coefficients: Vec<f64>,
    /// Input spectrum minus the evaluated baseline (`spectrum - baseline`).
    pub residuals: Vec<f32>,
    /// Evaluated baseline model across every channel.
    pub baseline: Vec<f32>,
    /// Final channel inclusion mask after sigma clipping.
    pub included: Vec<bool>,
    /// Residual RMS over the final included channels.
    pub rms: f32,
}

/// Precomputed row-major linear basis matrix for iterative sigma-clipped baseline fitting.
#[derive(Debug, Clone)]
pub struct LinearBasisModel<'a> {
    /// Flat row-major `channels x terms` basis matrix.
    pub basis_row_major: &'a [f64],
    /// Number of spectral channels (rows).
    pub channels: usize,
    /// Number of basis columns.
    pub terms: usize,
    /// Segment boundary end indices (`1..=channels`) kept eligible during clipping.
    pub segment_ends: &'a [usize],
    /// Diagnostic failure message returned if a fit fails after clipping.
    pub failure_message: &'static str,
}

impl LinearBasisModel<'_> {
    fn prepare(&self, included: &[bool]) -> Option<LeastSquaresDesign> {
        let rows = (0..self.channels)
            .zip(included)
            .filter(|&(_, &use_channel)| use_channel)
            .map(|(channel, _)| {
                let start = channel * self.terms;
                &self.basis_row_major[start..start + self.terms]
            });
        LeastSquaresDesign::unweighted(rows, self.terms)
    }

    /// Solve the linear model with up to `max_fits` iterative `clip_sigma` residual clipping passes.
    ///
    /// Returns `Ok(None)` if fewer than `terms` channels are included on the initial pass.
    ///
    /// # Errors
    /// Returns `Err(self.failure_message)` when observations are nonfinite, too few channels
    /// remain after clipping, or the linear solver fails.
    pub fn solve(
        &self,
        spectrum: &[f32],
        included: &[bool],
        clip_sigma: f64,
        max_fits: usize,
        mut first_design: Option<&mut Option<LeastSquaresDesign>>,
    ) -> Result<Option<ClippedFitResult>, String> {
        if spectrum.len() != self.channels || included.len() != self.channels {
            return Err(self.failure_message.into());
        }
        let mut included = included.to_vec();
        let mut observed = Vec::with_capacity(self.channels);
        for iteration in 0..max_fits {
            observed.clear();
            for (&value, &use_channel) in spectrum.iter().zip(&included) {
                if use_channel {
                    observed.push(f64::from(value));
                }
            }
            if observed.len() < self.terms {
                return if iteration == 0 {
                    Ok(None)
                } else {
                    Err(self.failure_message.into())
                };
            }
            let mut uncached = None;
            let design = first_design.take().unwrap_or(&mut uncached);
            if design.is_none() && observed.iter().all(|value| value.is_finite()) {
                *design = self.prepare(&included);
            }
            let coefficients = design
                .as_ref()
                .and_then(|design| design.solve(&observed))
                .ok_or(self.failure_message)?;

            let mut baseline = Vec::with_capacity(self.channels);
            let mut residuals = Vec::with_capacity(self.channels);
            let (mut sum, mut power) = (0.0_f64, 0.0_f64);
            for (channel, (&value, &use_channel)) in spectrum.iter().zip(&included).enumerate() {
                let row = &self.basis_row_major[channel * self.terms..(channel + 1) * self.terms];
                let fit = row
                    .iter()
                    .zip(&coefficients)
                    .map(|(b, c)| b * c)
                    .sum::<f64>() as f32;
                let res = value - fit;
                baseline.push(fit);
                residuals.push(res);
                if use_channel {
                    let r = f64::from(res);
                    sum += r;
                    power += r * r;
                }
            }
            let count = observed.len() as f64;
            let mean = sum / count;
            let rms = (power / count - mean * mean).abs().sqrt();
            if iteration + 1 < max_fits
                && self.clip(&residuals, &mut included, mean, clip_sigma * rms)
            {
                continue;
            }
            return Ok(Some(ClippedFitResult {
                coefficients,
                residuals,
                baseline,
                included,
                rms: rms as f32,
            }));
        }
        Err(self.failure_message.into())
    }

    fn clip(&self, residuals: &[f32], included: &mut [bool], mean: f64, radius: f64) -> bool {
        let radius = f64::from(radius as f32);
        let lower = (mean - radius) as f32;
        let upper = (mean + radius) as f32;
        let mut changed = false;
        let mut endpoints = self.segment_ends.iter().copied();
        let mut next = endpoints.next();
        for (channel, (&value, use_channel)) in residuals.iter().zip(included).enumerate() {
            if next == Some(channel + 1) {
                next = endpoints.next();
            } else if *use_channel && (value - lower) * (upper - value) < 0.0 {
                *use_channel = false;
                changed = true;
            }
        }
        changed
    }
}

/// Reusable design-matrix cache for repeated polynomial fits sharing a channel mask.
#[derive(Default)]
pub struct PreparedPolynomialCache {
    key: Option<(PolynomialFamily, usize, usize)>,
    included: Vec<bool>,
    /// Cached SVD factorization for the initial mask.
    pub design: Option<LeastSquaresDesign>,
}

/// Precomputed polynomial basis model ready to fit spectra across many rows/pixels.
pub struct PolynomialBaselineModel {
    family: PolynomialFamily,
    channels: usize,
    terms: usize,
    basis_row_major: Vec<f64>,
    segment_ends: [usize; 1],
}

impl PolynomialBaselineModel {
    /// Failure message matching `sakura_LSQFitPolynomialFloat() failed -- NG`.
    pub const FAILURE_MESSAGE: &'static str = "sakura_LSQFitPolynomialFloat() failed -- NG";
    /// Invalid-argument message matching `sakura_LSQFitPolynomialFloat() failed -- InvalidArgument`.
    pub const INVALID_ARGUMENT: &'static str =
        "sakura_LSQFitPolynomialFloat() failed -- InvalidArgument";

    /// Construct a polynomial baseline model for `order` over `channels`.
    #[must_use]
    pub fn new(family: PolynomialFamily, order: usize, channels: usize) -> Option<Self> {
        let terms = order.checked_add(1)?;
        if terms > channels {
            return None;
        }
        let basis_row_major = polynomial_basis_matrix(family, channels, terms);
        Some(Self {
            family,
            channels,
            terms,
            basis_row_major,
            segment_ends: [channels],
        })
    }

    /// Return the polynomial family (`Monomial` or `Chebyshev`).
    #[must_use]
    pub fn family(&self) -> PolynomialFamily {
        self.family
    }

    /// Return the number of basis terms (`order + 1`).
    #[must_use]
    pub fn terms(&self) -> usize {
        self.terms
    }

    /// Fit a single spectrum using an optional mask-keyed SVD cache.
    ///
    /// # Errors
    /// Propagates errors from [`LinearBasisModel::solve`].
    pub fn fit(
        &self,
        spectrum: &[f32],
        included: &[bool],
        clip_sigma: f64,
        max_fits: usize,
        cache: Option<&mut PreparedPolynomialCache>,
    ) -> Result<Option<ClippedFitResult>, String> {
        let key = (self.family, spectrum.len(), self.terms);
        let first_design = if let Some(cache) = cache {
            if cache.key != Some(key) || cache.included != included {
                cache.key = Some(key);
                cache.included.clear();
                cache.included.extend_from_slice(included);
                cache.design = None;
            }
            Some(&mut cache.design)
        } else {
            None
        };
        let model = LinearBasisModel {
            basis_row_major: &self.basis_row_major,
            channels: self.channels,
            terms: self.terms,
            segment_ends: &self.segment_ends,
            failure_message: Self::FAILURE_MESSAGE,
        };
        let mut fit = model.solve(spectrum, included, clip_sigma, max_fits, first_design)?;
        if let Some(fit) = &mut fit
            && matches!(self.family, PolynomialFamily::Monomial)
        {
            scale_monomial_coefficients(&mut fit.coefficients, self.channels);
        }
        Ok(fit)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn linear_basis_clips_line_outlier_and_recovers_baseline() {
        let channels = 32;
        let model = PolynomialBaselineModel::new(PolynomialFamily::Chebyshev, 1, channels).unwrap();
        let mut spectrum: Vec<f32> = (0..channels).map(|c| 2.0 + 0.1 * c as f32).collect();
        spectrum[15] += 25.0;
        let included = vec![true; channels];
        let mut cache = PreparedPolynomialCache::default();
        let fit = model
            .fit(&spectrum, &included, 3.0, 3, Some(&mut cache))
            .unwrap()
            .unwrap();
        assert!(!fit.included[15]);
        assert!((fit.baseline[0] - 2.0).abs() < 1e-4);
        assert!((fit.baseline[31] - 5.1).abs() < 1e-4);
    }
}
