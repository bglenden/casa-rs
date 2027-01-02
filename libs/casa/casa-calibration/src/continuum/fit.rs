// SPDX-License-Identifier: LGPL-3.0-or-later
//! Fit a complex continuum to the time-averaged spectrum of each baseline.

use casa_core::{Complex32, Complex64};
use casa_numerics::solve_weighted_least_squares;
use ndarray::{Array2, ArrayView2};

/// Upper bound on requested continuum polynomial degree to prevent OOM and
/// extreme ill-conditioning while covering all practical spectral orders.
pub(super) const MAX_CONTINUUM_ORDER: usize = 64;
const MAX_CONTINUUM_TERMS: usize = MAX_CONTINUUM_ORDER + 1;

pub(super) struct BaselineAverage {
    sums: Array2<Complex64>,
    weights: Array2<f64>,
    flagged: Option<Array2<bool>>,
}

impl BaselineAverage {
    pub(super) fn new(correlations: usize, channels: usize, old_iterator: bool) -> Self {
        let shape = (correlations, channels);
        Self {
            sums: Array2::zeros(shape),
            weights: Array2::zeros(shape),
            flagged: (!old_iterator).then(|| Array2::from_elem(shape, true)),
        }
    }

    pub(super) fn channels(&self) -> usize {
        self.sums.ncols()
    }

    pub(super) fn accumulate(
        &mut self,
        data: ArrayView2<'_, Complex32>,
        flags: ArrayView2<'_, bool>,
        weights: &[f32],
        spectrum: Option<ArrayView2<'_, f32>>,
        hands: &[usize],
    ) {
        for channel in 0..data.ncols() {
            for (hand, &correlation) in hands.iter().enumerate() {
                let input = (correlation, channel);
                let output = (hand, channel);
                let weight = spectrum.as_ref().map_or(weights[correlation], |w| w[input]);
                let sample = data[input];
                if !weight.is_finite() || weight <= 0.0 || !sample.is_finite() {
                    continue;
                }
                let input_flagged = flags[input];
                if let Some(group_flags) = &mut self.flagged {
                    // VI2 averages flagged samples until an unflagged sample
                    // arrives. The MSSelector used by VI1 leaves these cells zero.
                    if input_flagged && !group_flags[output] {
                        continue;
                    }
                    if !input_flagged && group_flags[output] {
                        self.sums[output] = Complex64::ZERO;
                        self.weights[output] = 0.0;
                        group_flags[output] = false;
                    }
                } else if input_flagged {
                    continue;
                }
                let w = f64::from(weight);
                self.sums[output] += Complex64::new(f64::from(sample.re), f64::from(sample.im)) * w;
                self.weights[output] += w;
            }
        }
    }

    pub(super) fn model(self, fit: &FitGrid) -> Array2<Complex32> {
        let (hands, channels) = self.sums.dim();
        let mut result = Array2::zeros((hands, channels));
        for hand in 0..hands {
            let observed = fit.channels.iter().map(|&channel| {
                let weight = self.weights[[hand, channel]];
                if weight.is_finite() && weight > 0.0 {
                    let mean = self.sums[[hand, channel]] / weight;
                    let value = Complex32::new(mean.re as f32, mean.im as f32);
                    if value.is_finite() {
                        value
                    } else {
                        Complex32::ZERO
                    }
                } else {
                    Complex32::ZERO
                }
            });
            fit.fit_hand(observed, result.row_mut(hand));
        }
        result
    }
}

pub(super) struct FitGrid {
    channels: Vec<usize>,
    apply: Vec<usize>,
    coordinates: Vec<f64>,
    terms: usize,
}

impl FitGrid {
    pub(super) fn new(order: usize, channels: Vec<usize>, apply: Vec<usize>, count: usize) -> Self {
        let span = count.saturating_sub(1).max(1) as f64;
        let terms = order
            .checked_add(1)
            .filter(|&requested| requested <= MAX_CONTINUUM_TERMS && requested <= channels.len())
            .unwrap_or(0);
        Self {
            terms,
            channels,
            apply,
            // An affine change of x retains the polynomial space and avoids
            // ill-conditioned powers of a large integral channel index.
            coordinates: (0..count)
                .map(|channel| 2.0 * channel as f64 / span - 1.0)
                .collect(),
        }
    }

    pub(super) fn channel_count(&self) -> usize {
        self.coordinates.len()
    }

    fn fit_hand(
        &self,
        values: impl Iterator<Item = Complex32>,
        mut model: ndarray::ArrayViewMut1<'_, Complex32>,
    ) {
        let samples = self
            .channels
            .iter()
            .zip(values)
            .map(|(&channel, value)| (self.coordinates[channel], value, 1.0));
        let fit = ComplexPolynomial::fit(samples, self.terms);
        if !fit.is_defined() {
            return;
        }
        for &channel in &self.apply {
            model[channel] = fit.at(self.coordinates[channel]);
        }
    }
}

/// Two real least-squares fits in Chebyshev coordinates normalized to the valid
/// fit samples' span.
#[derive(Default)]
pub(super) struct ComplexPolynomial {
    mid: f64,
    half_span: f64,
    real: Vec<f64>,
    imaginary: Vec<f64>,
}

impl ComplexPolynomial {
    pub(super) fn fit(
        samples: impl Iterator<Item = (f64, Complex32, f64)>,
        max_terms: usize,
    ) -> Self {
        if max_terms == 0 || max_terms > MAX_CONTINUUM_TERMS {
            return Self::default();
        }
        let samples: Vec<_> = samples
            .filter(|&(x, value, weight)| {
                x.is_finite() && value.is_finite() && weight.is_finite() && weight > 0.0
            })
            .collect();
        let terms = max_terms.min(samples.len());
        if terms == 0 {
            return Self::default();
        }
        if terms == 1 {
            return Self::constant(&samples);
        }
        let (x_min, x_max) = samples.iter().fold(
            (f64::INFINITY, f64::NEG_INFINITY),
            |(low, high), &(x, _, _)| (low.min(x), high.max(x)),
        );
        let mid = 0.5 * x_min + 0.5 * x_max;
        let half_span = 0.5 * x_max - 0.5 * x_min;
        if !mid.is_finite() || !half_span.is_finite() || half_span <= 0.0 {
            return Self::constant(&samples);
        }
        let mut design = samples
            .iter()
            .map(|&(x, value, weight)| {
                let u = ((x - mid) / half_span).clamp(-1.0, 1.0);
                (chebyshev_basis(u, terms), f64::from(value.re), weight)
            })
            .collect::<Vec<_>>();
        let Some(real) = solve_weighted_least_squares(&design, terms) else {
            return Self::default();
        };
        for ((_, y, _), &(_, observed, _)) in design.iter_mut().zip(&samples) {
            *y = f64::from(observed.im);
        }
        let Some(imaginary) = solve_weighted_least_squares(&design, terms) else {
            return Self::default();
        };
        if !real.iter().all(|v| v.is_finite()) || !imaginary.iter().all(|v| v.is_finite()) {
            return Self::default();
        }
        Self {
            mid,
            half_span,
            real,
            imaginary,
        }
    }

    fn constant(samples: &[(f64, Complex32, f64)]) -> Self {
        let max_weight = samples
            .iter()
            .map(|&(_, _, weight)| weight)
            .fold(0.0_f64, f64::max);
        if !max_weight.is_finite() || max_weight <= 0.0 {
            return Self::default();
        }
        let (real, imaginary, weight) =
            samples
                .iter()
                .fold((0.0, 0.0, 0.0), |(re, im, total), &(_, value, w)| {
                    let scaled = w / max_weight;
                    (
                        re + f64::from(value.re) * scaled,
                        im + f64::from(value.im) * scaled,
                        total + scaled,
                    )
                });
        if !weight.is_finite() || weight <= 0.0 {
            return Self::default();
        }
        let mean_re = real / weight;
        let mean_im = imaginary / weight;
        if !mean_re.is_finite() || !mean_im.is_finite() {
            return Self::default();
        }
        Self {
            mid: 0.0,
            half_span: 0.0,
            real: vec![mean_re],
            imaginary: vec![mean_im],
        }
    }

    pub(super) fn at(&self, x: f64) -> Complex32 {
        if !self.is_defined() || !x.is_finite() {
            return Complex32::ZERO;
        }
        let u = if self.half_span == 0.0 {
            0.0
        } else {
            (x - self.mid) / self.half_span
        };
        if !u.is_finite() {
            return Complex32::ZERO;
        }
        let re = clenshaw(&self.real, u) as f32;
        let im = clenshaw(&self.imaginary, u) as f32;
        if re.is_finite() && im.is_finite() {
            Complex32::new(re, im)
        } else {
            Complex32::ZERO
        }
    }

    pub(super) fn is_defined(&self) -> bool {
        !self.real.is_empty() && self.real.len() == self.imaginary.len()
    }
}

fn chebyshev_basis(u: f64, terms: usize) -> Vec<f64> {
    let mut basis = Vec::with_capacity(terms);
    basis.push(1.0);
    if terms > 1 {
        basis.push(u);
        let two_u = 2.0 * u;
        for index in 2..terms {
            basis.push(two_u * basis[index - 1] - basis[index - 2]);
        }
    }
    basis
}

fn clenshaw(coefficients: &[f64], u: f64) -> f64 {
    match coefficients {
        [] => 0.0,
        [c0] => *c0,
        [c0, tail @ ..] => {
            let mut next1 = 0.0;
            let mut next2 = 0.0;
            let two_u = 2.0 * u;
            for &coeff in tail.iter().rev() {
                let current = two_u * next1 - next2 + coeff;
                next2 = next1;
                next1 = current;
            }
            u * next1 - next2 + c0
        }
    }
}

#[cfg(test)]
mod tests {
    use ndarray::array;

    use super::*;

    #[test]
    fn complex_polynomial_chebyshev_recovers_narrow_subset_and_high_order() {
        // Narrow channel window [4000..=4010] out of 4096 channels: raw monomials
        // on [-1, 1] are badly conditioned, while local Chebyshev coordinates remain exact.
        let count = 4096usize;
        let span = (count - 1) as f64;
        let coord = |ch: usize| 2.0 * ch as f64 / span - 1.0;
        let poly = |x: f64| {
            let t = (x - coord(4005)) * 100.0;
            Complex32::new(
                (2.0 - 0.5 * t + 0.3 * t * t - 0.1 * t.powi(3) + 0.02 * t.powi(4)) as f32,
                (-1.0 + 0.4 * t - 0.2 * t * t + 0.05 * t.powi(3)) as f32,
            )
        };
        let samples = (4000..=4010).map(|ch| {
            let x = coord(ch);
            (x, poly(x), 1.0)
        });
        let fit = ComplexPolynomial::fit(samples, 5);
        assert!(fit.is_defined());
        for ch in 4000..=4010 {
            let diff = (fit.at(coord(ch)) - poly(coord(ch))).norm();
            assert!(diff < 1e-4, "ch={ch} diff={diff}");
        }

        // High degree (25) on 40 channels recovers a quadratic cleanly without NaN.
        let high_samples = (0..40).map(|ch| {
            let x = 2.0 * ch as f64 / 39.0 - 1.0;
            let v = Complex32::new((10.0 + 2.0 * x - 3.0 * x * x) as f32, (1.0 - x) as f32);
            (x, v, 1.0)
        });
        let high_fit = ComplexPolynomial::fit(high_samples, 26);
        assert!(high_fit.is_defined());
        for ch in 0..40 {
            let x = 2.0 * ch as f64 / 39.0 - 1.0;
            let expected = Complex32::new((10.0 + 2.0 * x - 3.0 * x * x) as f32, (1.0 - x) as f32);
            let diff = (high_fit.at(x) - expected).norm();
            assert!(diff < 1e-4, "high ch={ch} diff={diff}");
        }
    }

    #[test]
    fn complex_polynomial_filters_invalid_samples_and_scales_extreme_weights() {
        let samples = [
            (-1.0, Complex32::new(2.0, -1.0), 1e300),
            (0.0, Complex32::new(f32::NAN, 0.0), 0.0),
            (0.25, Complex32::new(999.0, 999.0), -5.0),
            (0.5, Complex32::new(5.0, 2.0), f64::NAN),
            (0.75, Complex32::new(f32::INFINITY, 0.0), 1e300),
            (1.0, Complex32::new(6.0, 3.0), 1e300),
        ];
        // Degree 0 with extreme 1e300 weights and poisoned zero/negative/NaN samples.
        let c0 = ComplexPolynomial::fit(samples.iter().copied(), 1);
        assert!(c0.is_defined());
        assert!((c0.at(0.0) - Complex32::new(4.0, 1.0)).norm() < 1e-5);

        // Degree 1 linear fit through (-1, 2-i) and (1, 6+3i) -> (4+i) + (2+2i)*x.
        let c1 = ComplexPolynomial::fit(samples.iter().copied(), 2);
        assert!(c1.is_defined());
        assert!((c1.at(0.0) - Complex32::new(4.0, 1.0)).norm() < 1e-5);
        assert!((c1.at(-1.0) - Complex32::new(2.0, -1.0)).norm() < 1e-5);
        assert!((c1.at(1.0) - Complex32::new(6.0, 3.0)).norm() < 1e-5);
    }

    #[test]
    fn complex_polynomial_guards_excessive_terms_and_duplicate_x() {
        let samples = [(0.5, Complex32::new(3.0, -2.0), 2.0); 4];
        // Duplicate x reduces cleanly to constant without NaN.
        let constant = ComplexPolynomial::fit(samples.iter().copied(), 3);
        assert!(constant.is_defined());
        assert!((constant.at(0.5) - Complex32::new(3.0, -2.0)).norm() < 1e-5);
        assert!((constant.at(-0.5) - Complex32::new(3.0, -2.0)).norm() < 1e-5);

        // Excessive terms beyond MAX_CONTINUUM_TERMS return undefined (0+0i) cleanly.
        let huge = ComplexPolynomial::fit(samples.iter().copied(), MAX_CONTINUUM_TERMS + 1);
        assert!(!huge.is_defined());
        assert_eq!(huge.at(0.0), Complex32::ZERO);

        // FitGrid with usize::MAX order does not overflow or panic.
        let grid = FitGrid::new(usize::MAX, vec![0, 1, 2], vec![0, 1, 2], 3);
        assert_eq!(grid.terms, 0);
    }

    #[test]
    fn baseline_average_guards_zero_weight_nan_negative_weight_and_f32_overflow() {
        for old_iterator in [false, true] {
            let mut avg = BaselineAverage::new(1, 2, old_iterator);
            let good = array![[Complex32::new(1.0e20, -2.0e20), Complex32::new(1.0e20, 0.0)]];
            let unflagged = array![[false, false]];
            // Large f32 weight * large f32 data would overflow f32 (>3.4e38) if summed in f32.
            avg.accumulate(good.view(), unflagged.view(), &[1.0e20], None, &[0]);

            // Zero-weight NaN and negative-weight outlier must be ignored cleanly.
            let nan_data = array![[
                Complex32::new(f32::NAN, f32::NAN),
                Complex32::new(f32::NAN, 0.0)
            ]];
            avg.accumulate(nan_data.view(), unflagged.view(), &[0.0], None, &[0]);
            let outlier = array![[Complex32::new(9.0e20, 0.0), Complex32::new(9.0e20, 0.0)]];
            avg.accumulate(outlier.view(), unflagged.view(), &[-1.0e20], None, &[0]);

            let grid = FitGrid::new(0, vec![0, 1], vec![0, 1], 2);
            let model = avg.model(&grid);
            assert!(model[[0, 0]].is_finite());
            assert!((model[[0, 0]].re - 1.0e20).abs() / 1.0e20 < 1e-6);
            assert!((model[[0, 0]].im - (-1.0e20)).abs() / 1.0e20 < 1e-6);
        }
    }

    #[test]
    fn fit_grid_extrapolates_and_preserves_vi2_vs_vi1_all_flagged_behavior() {
        // Fit channels [0, 1, 4, 5] (holding out line channels 2, 3) on an exact linear slope.
        let mut avg = BaselineAverage::new(1, 6, false);
        let spec = array![[
            Complex32::new(10.0, -2.0),
            Complex32::new(12.0, -1.0),
            Complex32::new(500.0, 500.0), // line spike on excluded channel 2
            Complex32::new(600.0, 600.0), // line spike on excluded channel 3
            Complex32::new(18.0, 2.0),
            Complex32::new(20.0, 3.0),
        ]];
        let unflagged = array![[false, false, false, false, false, false]];
        avg.accumulate(spec.view(), unflagged.view(), &[1.0], None, &[0]);
        let grid = FitGrid::new(1, vec![0, 1, 4, 5], (0..6).collect(), 6);
        let model = avg.model(&grid);
        for ch in 0..6 {
            let expected = Complex32::new(10.0 + 2.0 * ch as f32, -2.0 + ch as f32);
            assert!((model[[0, ch]] - expected).norm() < 1e-4, "ch={ch}");
        }

        // All-flagged channel 1 (=1000) vs unflagged channels 0,2,3 (=10):
        // VI2 (old_iterator=false) averages flagged data -> (10+1000+10+10)/4 = 257.5;
        // VI1 (old_iterator=true) leaves all-flagged channel zero -> (10+0+10+10)/4 = 7.5.
        let row_data = array![[
            Complex32::new(10.0, 0.0),
            Complex32::new(1000.0, 0.0),
            Complex32::new(10.0, 0.0),
            Complex32::new(10.0, 0.0),
        ]];
        let row_flags = array![[false, true, false, false]];
        for (old_iterator, expected) in [(false, 257.5_f32), (true, 7.5_f32)] {
            let mut avg = BaselineAverage::new(1, 4, old_iterator);
            avg.accumulate(row_data.view(), row_flags.view(), &[4.0], None, &[0]);
            let grid = FitGrid::new(0, vec![0, 1, 2, 3], vec![0, 1, 2, 3], 4);
            let model = avg.model(&grid);
            assert!((model[[0, 0]].re - expected).abs() < 1e-4);
        }
    }
}
