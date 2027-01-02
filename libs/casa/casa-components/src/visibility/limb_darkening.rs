// SPDX-License-Identifier: LGPL-3.0-or-later
//! CASA LimbDarkenedDiskShape::calcVis: Γ(η+1) (2/r)^η Jη(r), η=1+n/2.
use num_complex::Complex64;

use crate::ComponentError;

#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) struct LimbDarkening {
    order: f64,
    log_gamma: f64,
}

fn refused(reason: impl ToString) -> ComponentError {
    ComponentError::Visibility {
        shape: "limb-darkened disk",
        reason: reason.to_string(),
    }
}

impl LimbDarkening {
    pub(super) fn new(exponent: f64) -> Result<Self, ComponentError> {
        let order = 1. + f64::from(exponent as f32) / 2.;
        if !order.is_finite() || order < 0. {
            return Err(refused(
                "the stored exponent must be finite and at least -2",
            ));
        }
        Ok(Self {
            order,
            log_gamma: libm::lgamma(order + 1.),
        })
    }

    pub(super) fn at_radius(self, radius: f64) -> Result<f64, ComponentError> {
        if !radius.is_finite() || radius < 0. {
            return Err(refused("the Fourier radius must be finite and nonnegative"));
        }
        // The normalized power series avoids multiplying an underflowed Jη
        // by an overflowing r^-η near zero. In this range its terms decrease.
        if radius <= 2. * (self.order + 1.).sqrt() {
            let mut sum = 1.;
            let mut term = 1.;
            for k in 1..=64 {
                let k = f64::from(k);
                term *= -(radius * radius / 4.) / (k * (self.order + k));
                sum += term;
                if term.abs() <= f64::EPSILON * sum.abs() {
                    break;
                }
            }
            return Ok(sum);
        }
        // AMOS 644 supplies real-order J without a native GSL dependency or
        // heap allocation. Log normalization avoids intermediate overflow.
        let bessel = complex_bessel::besselj(self.order, Complex64::new(radius, 0.))
            .map_err(refused)?
            .re;
        let log_scale = self.log_gamma + self.order * (2. / radius).ln();
        if bessel == 0. {
            return if log_scale > 0. {
                Err(refused("Bessel underflow prevents normalized evaluation"))
            } else {
                Ok(0.)
            };
        }
        let value = bessel.signum() * (log_scale + bessel.abs().ln()).exp();
        if !value.is_finite() {
            return Err(refused("normalized Bessel evaluation overflowed"));
        }
        Ok(value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_invalid_exponents_and_radii() {
        for bad_n in [-2.5, f64::NAN, f64::INFINITY, f64::NEG_INFINITY, 1.0e40] {
            assert!(LimbDarkening::new(bad_n).is_err(), "n={bad_n}");
        }
        let limb = LimbDarkening::new(0.05).unwrap();
        for bad_r in [-1.0e-6, f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            assert!(limb.at_radius(bad_r).is_err(), "r={bad_r}");
        }
    }

    #[test]
    fn order_zero_and_series_switchover_are_continuous() {
        // n = -2 -> order = 0 -> J_0(r).
        let order_zero = LimbDarkening::new(-2.0).unwrap();
        assert_eq!(order_zero.at_radius(0.0).unwrap(), 1.0);
        for r in [0.5, 2.0, 2.001, 10.0] {
            let actual = order_zero.at_radius(r).unwrap();
            let expected = libm::j0(r);
            assert!(
                (actual - expected).abs() < 1e-13,
                "r={r}: {actual} vs {expected}"
            );
        }
        // Continuity across r = 2 * sqrt(order + 1) switchover between series and AMOS.
        for n in [0.0, 0.05, 1.0, 8.0] {
            let limb = LimbDarkening::new(n).unwrap();
            let order = 1.0 + f64::from(n as f32) / 2.0;
            let switch = 2.0 * (order + 1.0).sqrt();
            let below = limb.at_radius(switch * (1.0 - 1.0e-12)).unwrap();
            let above = limb.at_radius(switch * (1.0 + 1.0e-12)).unwrap();
            assert!(
                (below - above).abs() < 1e-10,
                "n={n}: below={below}, above={above}"
            );
        }
    }

    #[test]
    fn deep_tunneling_bessel_underflow_returns_error() {
        // Large order (n = 1000 -> order = 501) at r = 50 > 2*sqrt(502) ≈ 44.8:
        // unnormalized J_501(50) underflows to 0.0 while log_scale > 0.
        let steep = LimbDarkening::new(1000.0).unwrap();
        assert!(steep.at_radius(50.0).is_err());
    }
}
