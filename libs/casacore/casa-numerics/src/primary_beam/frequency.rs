// SPDX-License-Identifier: LGPL-3.0-or-later
//! PBMath1DIPoly's coefficient columns and Float voltage interpolation.
use super::{BeamPattern, Lookup};
use std::sync::Arc;

pub(super) struct Curve {
    pub(super) maximum_radius: f64,
    coefficients: Box<[f64]>,
    frequencies: Box<[f64]>,
    per_fit: usize,
    is_voltage: bool,
}

impl BeamPattern {
    /// A saved inverse-polynomial matrix. Coefficients are fit-major, each
    /// column's even powers in ascending order; frequencies are in Hz.
    /// Input storage is shared by clones, without a dense table per fit.
    #[must_use]
    pub fn frequency_inverse_polynomial(
        maximum_radius: f64,
        coefficients: Vec<f64>,
        frequencies: Vec<f64>,
        is_voltage: bool,
    ) -> Option<Self> {
        if !maximum_radius.is_finite()
            || maximum_radius <= 0.
            || frequencies.is_empty()
            || coefficients.is_empty()
            || !coefficients.len().is_multiple_of(frequencies.len())
            || coefficients.iter().any(|v| !v.is_finite())
            || frequencies.iter().any(|v| !v.is_finite() || *v <= 0.)
            || !frequencies.windows(2).all(|pair| pair[0] < pair[1])
        {
            return None;
        }
        Some(Self(Lookup::Frequency(Arc::new(Curve {
            maximum_radius,
            per_fit: coefficients.len() / frequencies.len(),
            coefficients: coefficients.into_boxed_slice(),
            frequencies: frequencies.into_boxed_slice(),
            is_voltage,
        }))))
    }
}

impl Curve {
    pub(super) fn at(&self, frequency: f64) -> Interpolated<'_> {
        let upper = self.frequencies.partition_point(|&f| f < frequency);
        let (low, high) = if upper == 0 {
            (0, 0)
        } else if upper == self.frequencies.len() {
            let last = self.frequencies.len() - 1;
            (last, last)
        } else if self.frequencies[upper] == frequency {
            (upper, upper)
        } else {
            (upper - 1, upper)
        };
        let column = |index| &self.coefficients[index * self.per_fit..(index + 1) * self.per_fit];
        Interpolated {
            low: column(low),
            high: column(high),
            weight: if low == high {
                0.
            } else {
                ((frequency - self.frequencies[low])
                    / (self.frequencies[high] - self.frequencies[low])) as f32
            },
            maximum_radius: self.maximum_radius,
            is_voltage: self.is_voltage,
        }
    }
}

pub(super) struct Interpolated<'a> {
    low: &'a [f64],
    high: &'a [f64],
    weight: f32,
    maximum_radius: f64,
    is_voltage: bool,
}

impl Interpolated<'_> {
    pub(super) fn voltage(&self, radius: f64) -> f32 {
        if !radius.is_finite() || !(0. ..=self.maximum_radius).contains(&radius) {
            return 0.;
        }
        let inverse_increment = 9999. / self.maximum_radius;
        let sampled = if inverse_increment.is_finite() {
            (radius * inverse_increment).floor() / inverse_increment
        } else {
            (radius / self.maximum_radius * 9999.).floor() * (self.maximum_radius / 9999.)
        };
        let x2 = sampled * sampled;
        let sample = |coefficients: &[f64]| {
            let mut power = 1.;
            let mut taper = 0.;
            for c in coefficients {
                taper += power * c;
                power *= x2;
            }
            if taper == 0. {
                0.
            } else if self.is_voltage {
                (1. / taper) as f32
            } else {
                (1. / taper.sqrt()) as f32
            }
        };
        let voltage = if std::ptr::eq(self.low, self.high) {
            sample(self.low)
        } else {
            sample(self.low) * (1. - self.weight) + sample(self.high) * self.weight
        };
        // CASA interpolates its stored Float samples first; apply's norm(vp)>0
        // then excludes a NaN, including one contributed by either fit. Also
        // mask +/-inf from near-zero taper overflow so outputs stay finite.
        if voltage.is_finite() { voltage } else { 0. }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_unsorted_and_duplicate_fit_frequencies() {
        assert!(
            BeamPattern::frequency_inverse_polynomial(
                50.0,
                vec![1.0, 1.0],
                vec![2.0e9, 1.0e9],
                false
            )
            .is_none()
        );
        assert!(
            BeamPattern::frequency_inverse_polynomial(
                50.0,
                vec![1.0, 1.0],
                vec![1.5e9, 1.5e9],
                false
            )
            .is_none()
        );
    }

    #[test]
    fn exact_knot_is_not_poisoned_by_neighbor_nan_and_interior_blends_exclude_nan() {
        // Fit 0 goes negative for r > 10 (NaN power sqrt); fit 1 stays positive (taper = 1).
        let beam = BeamPattern::frequency_inverse_polynomial(
            50.0,
            vec![1.0, -0.01, 1.0, 0.0],
            vec![120.0e9, 240.0e9],
            false,
        )
        .expect("valid mixed-sign curve");
        // Strictly between knots at r = 20, fit 0's NaN excludes the blended sample (CASA rule).
        assert_eq!(beam.at_frequency(180.0e9).voltage(20.0), 0.0);
        // At exact knot 240 GHz and above it, fit 1 alone applies without NaN * 0.0 poisoning.
        assert_eq!(beam.at_frequency(240.0e9).voltage(20.0), 1.0);
        assert_eq!(beam.at_frequency(250.0e9).voltage(20.0), 1.0);
        // At exact lower knot 120 GHz and below it, fit 0 applies cleanly.
        assert_eq!(beam.at_frequency(120.0e9).voltage(0.0), 1.0);
        assert_eq!(beam.at_frequency(100.0e9).voltage(20.0), 0.0);
    }

    #[test]
    fn near_zero_taper_overflow_and_tiny_maximum_radius_stay_finite() {
        // 1 / 1e-50 overflows f32::MAX; must never leak +inf at interior or knot frequencies.
        let overflow = BeamPattern::frequency_inverse_polynomial(
            50.0,
            vec![1.0e-50, 1.0],
            vec![1.0e9, 2.0e9],
            true,
        )
        .expect("valid curve");
        assert_eq!(overflow.at_frequency(1.5e9).voltage(0.0), 0.0);
        assert_eq!(overflow.at_frequency(1.0e9).voltage(0.0), 0.0);
        assert_eq!(overflow.at_frequency(2.0e9).voltage(0.0), 1.0);

        // Tiny maximum_radius where 9999.0 / maximum_radius overflows f64 to +inf.
        let tiny =
            BeamPattern::frequency_inverse_polynomial(1.0e-306, vec![1.0], vec![1.0e9], true)
                .expect("tiny support");
        assert_eq!(tiny.at_frequency(1.0e9).voltage(0.0), 1.0);
        assert_eq!(tiny.at_frequency(1.0e9).voltage(0.5e-306), 1.0);
    }
}
