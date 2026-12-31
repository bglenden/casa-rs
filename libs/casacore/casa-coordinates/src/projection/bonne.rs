// SPDX-License-Identifier: LGPL-3.0-or-later

use std::f64::consts::{FRAC_PI_2, PI};

use crate::CoordinateError;

use super::{deproject_sfl, project_sfl};

pub(super) fn latitude(parameters: &[f64]) -> Result<f64, CoordinateError> {
    let angle = parameters.first().copied().unwrap_or(f64::NAN);
    if angle.is_finite() {
        Ok(angle.to_radians())
    } else {
        Err(CoordinateError::ConversionFailed(
            "BON requires a finite conformal latitude".into(),
        ))
    }
}

// The Bonne projection uses the sinusoidal projection in the zero-latitude
// limit. The radius of each latitude arc is cot(theta1) + theta1 - theta.
pub(super) fn project(phi: f64, theta: f64, theta1: f64) -> Result<(f64, f64), CoordinateError> {
    if theta1 == 0.0 {
        return project_sfl(phi, theta);
    }
    if theta.abs() == FRAC_PI_2 {
        return Ok((0.0, theta));
    }
    let radius0 = 1.0 / theta1.tan() + theta1;
    let radius = radius0 - theta;
    if radius == 0.0 {
        return Ok((0.0, radius0));
    }
    let angle = phi * theta.cos() / radius;
    let half_sine = (angle / 2.0).sin();
    // Express radius0 - radius * cos(angle) as theta + 2 * radius * sin²(angle/2)
    // to avoid catastrophic cancellation when |theta1| is small (|radius0| >> 1).
    Ok((
        radius * angle.sin(),
        theta + 2.0 * radius * half_sine * half_sine,
    ))
}

pub(super) fn deproject(x: f64, y: f64, theta1: f64) -> Result<(f64, f64), CoordinateError> {
    const TOLERANCE: f64 = 2e-13;
    let (phi, theta) = if theta1 == 0.0 {
        deproject_sfl(x, y)?
    } else {
        let radius0 = 1.0 / theta1.tan() + theta1;
        let dy = radius0 - y;
        let abs_radius = x.hypot(dy);
        let radius = abs_radius.copysign(theta1);
        // Avoid cancellation in radius0 - radius when |radius0| >> 1 and dy
        // shares the sign of radius (radius - dy = x² / (radius + dy)).
        let theta = if dy * radius > 0.0 {
            y - (x * x) / (radius + dy)
        } else {
            radius0 - radius
        };
        let phi = if radius == 0.0 {
            0.0
        } else {
            let angle = (x / radius).atan2(dy / radius);
            let cos_theta = theta.cos();
            if theta.abs() >= FRAC_PI_2 - TOLERANCE || cos_theta.abs() < 1e-15 {
                if (angle * radius).abs() > 1e-12 {
                    return Err(CoordinateError::ConversionFailed(
                        "Pixel is outside the BON projection".into(),
                    ));
                }
                0.0
            } else {
                angle * radius / cos_theta
            }
        };
        (phi, theta)
    };
    if phi.abs() <= PI + TOLERANCE && theta.abs() <= FRAC_PI_2 + TOLERANCE {
        Ok((phi.clamp(-PI, PI), theta.clamp(-FRAC_PI_2, FRAC_PI_2)))
    } else {
        Err(CoordinateError::ConversionFailed(
            "Pixel is outside the BON projection".into(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bonne_rejects_off_axis_pixels_at_poles_and_on_pole_circle() {
        // Zero-latitude Bonne reduces to SFL and must reject off-axis pixels at the pole.
        assert!(deproject(1.0, FRAC_PI_2, 0.0).is_err());
        assert_eq!(deproject(0.0, FRAC_PI_2, 0.0).unwrap(), (0.0, FRAC_PI_2));

        // At theta1 = 45°, the north pole is a single point (0, pi/2), NOT the
        // entire circle of radius R0 - pi/2 centered at (0, R0).
        let theta1 = 45.0_f64.to_radians();
        let r0 = 1.0 / theta1.tan() + theta1;
        let r_pole = r0 - FRAC_PI_2;
        assert!(deproject(r_pole, r0, theta1).is_err());
        assert!(deproject(0.0, r0 + r_pole, theta1).is_err());
        let (phi, theta) = deproject(0.0, FRAC_PI_2, theta1).unwrap();
        assert_eq!(phi, 0.0);
        assert!((theta - FRAC_PI_2).abs() < 1e-12);
    }

    #[test]
    fn bonne_avoids_cancellation_for_small_nonzero_theta1() {
        let theta1 = 1e-10_f64.to_radians();
        let phi = 120.0_f64.to_radians();
        let theta = 45.0_f64.to_radians();
        let (x, y) = project(phi, theta, theta1).unwrap();
        assert!((y - theta).abs() < 1e-9, "y={y}, theta={theta}");
        let (phi2, theta2) = deproject(x, y, theta1).unwrap();
        assert!((phi2 - phi).abs() < 1e-12, "phi2={phi2}, phi={phi}");
        assert!(
            (theta2 - theta).abs() < 1e-12,
            "theta2={theta2}, theta={theta}"
        );
    }
}
