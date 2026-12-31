// SPDX-License-Identifier: LGPL-3.0-or-later

use std::f64::consts::{FRAC_PI_2, PI};

use crate::CoordinateError;

/// Zenithal polynomial with the outer limit of its branch at the pole.
pub(super) struct ZenithalPolynomial<'a> {
    coefficients: &'a [f64],
    limit: f64,
}

impl<'a> ZenithalPolynomial<'a> {
    pub(super) fn new(parameters: &'a [f64]) -> Result<Self, CoordinateError> {
        let bad =
            || CoordinateError::ConversionFailed("Invalid ZPN polynomial coefficients".into());
        let coefficients = &parameters[..parameters.len().min(30)];
        let degree = coefficients
            .iter()
            .rposition(|value| *value != 0.0)
            .ok_or_else(bad)?;
        let coefficients = &coefficients[..=degree];
        if degree == 0
            || coefficients.iter().any(|value| !value.is_finite())
            || coefficients[1] <= 0.0
        {
            return Err(bad());
        }
        let mut result = Self {
            coefficients,
            limit: PI,
        };
        if degree >= 2
            && coefficients[2..]
                .iter()
                .any(|coefficient| *coefficient < 0.0)
        {
            result.limit = result.first_stationary_distance();
        }
        Ok(result)
    }

    fn radius(&self, distance: f64) -> f64 {
        self.coefficients
            .iter()
            .rev()
            .fold(0.0, |acc, coefficient| acc * distance + coefficient)
    }

    fn slope(&self, distance: f64) -> f64 {
        self.coefficients
            .iter()
            .enumerate()
            .skip(1)
            .rev()
            .fold(0.0, |acc, (degree, coefficient)| {
                acc * distance + coefficient * degree as f64
            })
    }

    fn first_stationary_distance(&self) -> f64 {
        let mut lower = 0.0_f64;
        // Bracket the first stationary point in one-degree steps through 180°.
        for degree in 1..=180 {
            let mut upper = if degree == 180 {
                PI
            } else {
                f64::from(degree).to_radians()
            };
            if self.slope(upper) <= 0.0 {
                for _ in 0..48 {
                    let middle = lower.midpoint(upper);
                    if middle == lower || middle == upper {
                        break;
                    }
                    if self.slope(middle) > 0.0 {
                        lower = middle;
                    } else {
                        upper = middle;
                    }
                }
                return lower.midpoint(upper);
            }
            lower = upper;
        }
        PI
    }

    pub(super) fn project(&self, phi: f64, theta: f64) -> Result<(f64, f64), CoordinateError> {
        let distance = FRAC_PI_2 - theta;
        let radius = self.radius(distance);
        if !phi.is_finite() || !theta.is_finite() || distance > self.limit || !radius.is_finite() {
            return Err(CoordinateError::ConversionFailed(
                "Direction is outside the ZPN projection".into(),
            ));
        }
        let (sine, cosine) = phi.sin_cos();
        Ok((radius * sine, -radius * cosine))
    }

    pub(super) fn deproject(&self, x: f64, y: f64) -> Result<(f64, f64), CoordinateError> {
        const TOLERANCE: f64 = 1.0e-13;
        let invalid =
            || CoordinateError::ConversionFailed("Pixel is outside the ZPN projection".into());
        if !x.is_finite() || !y.is_finite() {
            return Err(invalid());
        }
        let dy = -y;
        let radius = x.hypot(dy);
        let distance = match self.coefficients {
            [_constant] => return Err(invalid()),
            [constant, linear] => (radius - constant) / linear,
            [constant, linear, quadratic] => {
                let c = constant - radius;
                let square = linear * linear - 4.0 * quadratic * c;
                if square < 0.0 {
                    return Err(invalid());
                }
                let denominator = -linear - square.sqrt();
                let roots = [denominator / (2.0 * quadratic), 2.0 * c / denominator];
                let nearest = roots[0].min(roots[1]);
                if nearest < -TOLERANCE {
                    roots[0].max(roots[1])
                } else {
                    nearest
                }
            }
            _ => {
                let maximum = self.radius(self.limit);
                if radius < self.coefficients[0] - TOLERANCE || maximum + TOLERANCE < radius {
                    return Err(invalid());
                }
                if (radius - self.coefficients[0]).abs() == 0.0 {
                    0.0
                } else {
                    let (mut lower, mut upper) = (0.0_f64, self.limit);
                    for _ in 0..60 {
                        let middle = lower.midpoint(upper);
                        if middle == lower || middle == upper {
                            break;
                        }
                        if self.radius(middle) < radius {
                            lower = middle;
                        } else {
                            upper = middle;
                        }
                    }
                    lower.midpoint(upper)
                }
            }
        };
        if !(-TOLERANCE..=self.limit + TOLERANCE).contains(&distance) {
            return Err(invalid());
        }
        let phi = if radius == 0.0 { 0.0 } else { x.atan2(dy) };
        Ok((phi, FRAC_PI_2 - distance.clamp(0.0, self.limit)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zpn_rejects_constant_nonpositive_linear_and_nan_inputs() {
        assert!(ZenithalPolynomial::new(&[1.0]).is_err());
        assert!(ZenithalPolynomial::new(&[0.0, -1.0]).is_err());
        let cubic = ZenithalPolynomial::new(&[0.0, 1.0, 0.0, 0.1]).unwrap();
        assert!(cubic.deproject(f64::NAN, 0.0).is_err());
        assert!(cubic.project(f64::NAN, 1.0).is_err());
        // Exact native pole round-trip for cubic ZPN with P0 = 0.
        assert_eq!(cubic.deproject(0.0, 0.0).unwrap(), (0.0, FRAC_PI_2));
    }

    #[test]
    fn zpn_enforces_stationary_limit_through_180_degrees_and_in_quadratic_deproject() {
        // Stationary point at 179.5 degrees (inside (179°, 180°]).
        let p2 = -1.0 / (2.0 * 179.5_f64.to_radians());
        let coeffs = [0.0, 1.0, p2];
        let near_antipode = ZenithalPolynomial::new(&coeffs).unwrap();
        assert!(near_antipode.project(0.0, (-89.2_f64).to_radians()).is_ok());
        assert!(
            near_antipode
                .project(0.0, (-89.8_f64).to_radians())
                .is_err()
        );

        // Quadratic with limit = 1.0 rad and R([0, 1]) = [0.5, 1.0] must reject radius 0.2.
        let quad = ZenithalPolynomial::new(&[0.5, 1.0, -0.5]).unwrap();
        assert!(quad.deproject(0.0, -0.2).is_err());
        let (x, y) = quad.project(0.3, FRAC_PI_2 - 0.6).unwrap();
        let (phi2, theta2) = quad.deproject(x, y).unwrap();
        assert!((phi2 - 0.3).abs() < 1e-12);
        assert!((theta2 - (FRAC_PI_2 - 0.6)).abs() < 1e-12);
    }
}
