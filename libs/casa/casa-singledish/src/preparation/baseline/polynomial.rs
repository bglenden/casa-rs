// SPDX-License-Identifier: LGPL-3.0-or-later
//! Polynomial and Chebyshev fits used for single-dish baseline subtraction.

use std::sync::Arc;

use super::linear_fit::{FitScratch, LinearFit, PreparedDesign};

pub(super) const FIT_FAILED: &str = "sakura_LSQFitPolynomialFloat() failed -- NG";
pub(super) const INVALID_FIT_ARGUMENT: &str =
    "sakura_LSQFitPolynomialFloat() failed -- InvalidArgument";

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Polynomial {
    Monomial,
    Chebyshev,
}

pub(super) struct PolynomialFit {
    family: Polynomial,
    linear: LinearFit,
}

pub(super) struct PreparedPolynomial {
    basis: (Polynomial, usize, usize),
    included: Vec<bool>,
    design: Option<PreparedDesign>,
}

impl PolynomialFit {
    pub(super) fn new(family: Polynomial, order: usize, channels: usize) -> Option<Self> {
        let terms = order.checked_add(1)?;
        if terms > channels {
            return None;
        }
        let mut basis = vec![0.0_f64; terms * channels];
        basis[..channels].fill(1.0);
        if terms > 1 {
            let span = channels.saturating_sub(1).max(1) as f64;
            let row1 = &mut basis[channels..2 * channels];
            match family {
                Polynomial::Monomial => {
                    for (channel, slot) in row1.iter_mut().enumerate() {
                        *slot = channel as f64 / span;
                    }
                }
                Polynomial::Chebyshev => {
                    for (channel, slot) in row1.iter_mut().enumerate() {
                        *slot = 2.0 * (channel as f64 / span) - 1.0;
                    }
                }
            }
            for degree in 2..terms {
                let (head, tail) = basis.split_at_mut(degree * channels);
                let x = &head[channels..2 * channels];
                let prev = &head[(degree - 1) * channels..degree * channels];
                let curr = &mut tail[..channels];
                match family {
                    Polynomial::Monomial => {
                        for i in 0..channels {
                            curr[i] = x[i] * prev[i];
                        }
                    }
                    Polynomial::Chebyshev => {
                        let prev2 = &head[(degree - 2) * channels..(degree - 1) * channels];
                        for i in 0..channels {
                            curr[i] = 2.0 * x[i] * prev[i] - prev2[i];
                        }
                    }
                }
            }
        }
        Some(Self {
            family,
            linear: LinearFit {
                basis,
                channels,
                terms,
                unit_first_term: true,
                segment_ends: vec![channels],
                failure: FIT_FAILED,
            },
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn fit_in_place(
        &self,
        spectrum: &mut [f32],
        included: &[bool],
        clip_sigma: f64,
        max_fits: usize,
        need_rms: bool,
        prepared: &mut Option<Arc<PreparedPolynomial>>,
        scratch: &mut FitScratch,
    ) -> Result<Option<(f32, bool)>, String> {
        let basis = (self.family, spectrum.len(), self.linear.terms);
        if let Some(cached) = prepared
            .as_ref()
            .filter(|cached| cached.basis == basis && cached.included == included)
            && let Some(design) = cached.design.as_ref()
        {
            let outcome = self.linear.solve_in_place_with_shared_design(
                spectrum, included, clip_sigma, max_fits, need_rms, design, scratch,
            )?;
            if outcome.is_some() {
                self.scale_table_coefficients(&mut scratch.coefficients);
            }
            return Ok(outcome);
        }
        let mut fresh = PreparedPolynomial {
            basis,
            included: included.to_vec(),
            design: None,
        };
        let result = self.linear.solve_in_place(
            spectrum,
            included,
            clip_sigma,
            max_fits,
            need_rms,
            Some(&mut fresh.design),
            scratch,
        );
        *prepared = Some(Arc::new(fresh));
        let outcome = result?;
        if outcome.is_some() {
            self.scale_table_coefficients(&mut scratch.coefficients);
        }
        Ok(outcome)
    }

    #[cfg(test)]
    pub(super) fn fit(
        &self,
        spectrum: &[f32],
        included: &[bool],
        clip_sigma: f64,
        max_fits: usize,
        prepared: &mut Option<PreparedPolynomial>,
    ) -> Result<Option<super::linear_fit::Fit>, String> {
        let basis = (self.family, spectrum.len(), self.linear.terms);
        if prepared
            .as_ref()
            .is_none_or(|cached| cached.basis != basis || cached.included != included)
        {
            *prepared = Some(PreparedPolynomial {
                basis,
                included: included.to_vec(),
                design: None,
            });
        }
        let mut fit = self.linear.solve(
            spectrum,
            included,
            clip_sigma,
            max_fits,
            prepared.as_mut().map(|cached| &mut cached.design),
        )?;
        if let Some(fit) = &mut fit {
            self.scale_table_coefficients(&mut fit.coefficients);
        }
        Ok(fit)
    }

    fn scale_table_coefficients(&self, coefficients: &mut [f64]) {
        if matches!(self.family, Polynomial::Monomial) {
            let span = self.linear.channels.saturating_sub(1).max(1) as f64;
            let mut scale = 1.;
            for coefficient in coefficients {
                *coefficient /= scale;
                scale *= span;
            }
        }
    }
}

impl Polynomial {
    pub(super) fn subtract(self, spectrum: &mut [f32], coefficients: &[f64]) {
        if coefficients.is_empty() {
            return;
        }
        let channels = spectrum.len();
        match self {
            Self::Monomial => {
                for (channel, sample) in spectrum.iter_mut().enumerate() {
                    let x = channel as f64;
                    let baseline = coefficients
                        .iter()
                        .rev()
                        .fold(0., |value, coefficient| value * x + coefficient);
                    *sample -= baseline as f32;
                }
            }
            Self::Chebyshev => {
                let span = channels.saturating_sub(1).max(1) as f64;
                for (channel, sample) in spectrum.iter_mut().enumerate() {
                    let x = 2.0 * (channel as f64 / span) - 1.0;
                    let mut baseline = coefficients[0];
                    if coefficients.len() > 1 {
                        let mut prev2 = 1.0_f64;
                        let mut prev1 = x;
                        baseline += coefficients[1] * prev1;
                        for &coeff in &coefficients[2..] {
                            let curr = 2.0 * x * prev1 - prev2;
                            baseline += coeff * curr;
                            prev2 = prev1;
                            prev1 = curr;
                        }
                    }
                    *sample -= baseline as f32;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use casa_numerics::solve_weighted_least_squares;

    #[test]
    fn nonfinite_observations_do_not_prepare_a_design() {
        let polynomial = PolynomialFit::new(Polynomial::Monomial, 1, 4).unwrap();
        let spectrum = [0., f32::NAN, 2., f32::INFINITY];
        let mut cached = None;
        assert_eq!(
            polynomial
                .fit(&spectrum, &[true; 4], 3., 1, &mut cached)
                .err()
                .as_deref(),
            Some(FIT_FAILED),
        );
        assert!(cached.as_ref().unwrap().design.is_none());
        assert!(
            polynomial
                .fit(&spectrum, &[false, true, false, false], 3., 1, &mut cached)
                .unwrap()
                .is_none()
        );
        assert!(cached.as_ref().unwrap().design.is_none());
        let fit = polynomial
            .fit(&spectrum, &[true, false, true, false], 3., 1, &mut cached)
            .unwrap()
            .unwrap();
        assert!((fit.coefficients[1] - 1.).abs() < 1e-12);
        assert!(cached.as_ref().unwrap().design.is_some());
    }

    #[test]
    fn prepared_polynomial_tracks_mask_and_basis() {
        let ordinary = PolynomialFit::new(Polynomial::Monomial, 2, 9).unwrap();
        let chebyshev = PolynomialFit::new(Polynomial::Chebyshev, 2, 9).unwrap();
        let lower_order = PolynomialFit::new(Polynomial::Chebyshev, 1, 9).unwrap();
        let all = [true; 9];
        let masked = [true, false, true, true, false, true, true, false, true];
        let first = [2., 1., 6., 4., 12., 5., 7., 9., 11.];
        let second = [5., 6., 4., 7., 2., 8., 9., 2., 10.];
        let mut cached = None;
        for (polynomial, mask, observations) in [
            (&ordinary, &all, &first),
            (&ordinary, &all, &second),
            (&ordinary, &masked, &second),
            (&chebyshev, &masked, &second),
            (&lower_order, &masked, &second),
            (&ordinary, &all, &first),
        ] {
            let samples: Vec<_> = (0..polynomial.linear.channels)
                .zip(observations)
                .zip(mask)
                .filter(|(_, include)| **include)
                .map(|((channel, &value), _)| {
                    (
                        polynomial.linear.channel_basis(channel),
                        f64::from(value),
                        1.,
                    )
                })
                .collect();
            let mut expected =
                solve_weighted_least_squares(&samples, polynomial.linear.terms).unwrap();
            polynomial.scale_table_coefficients(&mut expected);
            let actual = polynomial
                .fit(observations, mask, 3., 1, &mut cached)
                .unwrap()
                .unwrap();
            for (value, reference) in actual.coefficients.iter().zip(expected) {
                assert!((value - reference).abs() <= 1e-12 * reference.abs().max(1.));
            }
        }
    }
}
