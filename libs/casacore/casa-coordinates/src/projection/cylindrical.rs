// SPDX-License-Identifier: LGPL-3.0-or-later

use std::f64::consts::{FRAC_PI_2, PI};

use crate::CoordinateError;

fn invalid(message: &str) -> CoordinateError {
    CoordinateError::ConversionFailed(message.into())
}

pub(super) fn cyp_parameters(parameters: &[f64]) -> Result<(f64, f64), CoordinateError> {
    let mu = parameters.first().copied().unwrap_or(1.0);
    let lambda = parameters.get(1).copied().unwrap_or(1.0);
    if !mu.is_finite() || !lambda.is_finite() || lambda == 0.0 || mu + lambda == 0.0 {
        return Err(invalid(
            "CYP requires finite parameters and nonzero lambda and mu + lambda",
        ));
    }
    Ok((mu, lambda))
}

pub(super) fn cea_scale(parameters: &[f64]) -> Result<f64, CoordinateError> {
    let lambda = parameters.first().copied().unwrap_or(1.0);
    if 0.0 < lambda && lambda <= 1.0 {
        Ok(lambda)
    } else {
        Err(invalid("CEA requires 0 < lambda <= 1"))
    }
}

fn native_angles(phi: f64, theta: f64) -> Result<(f64, f64), CoordinateError> {
    const TOLERANCE: f64 = 1.0e-13;
    if phi.abs() <= PI + TOLERANCE && theta.abs() <= FRAC_PI_2 + TOLERANCE {
        Ok((phi.clamp(-PI, PI), theta.clamp(-FRAC_PI_2, FRAC_PI_2)))
    } else {
        Err(invalid("Pixel is outside the cylindrical projection"))
    }
}

pub(super) fn project_cyp(
    parameters: &[f64],
    phi: f64,
    theta: f64,
) -> Result<(f64, f64), CoordinateError> {
    let (mu, lambda) = cyp_parameters(parameters)?;
    let cos_theta = if theta.abs() == FRAC_PI_2 {
        0.0
    } else {
        theta.cos()
    };
    if mu + cos_theta == 0.0 {
        return Err(invalid(
            "CYP cannot project a direction on its singular latitude",
        ));
    }
    Ok((lambda * phi, (mu + lambda) * theta.sin() / (mu + cos_theta)))
}

pub(super) fn deproject_cyp(
    parameters: &[f64],
    x: f64,
    y: f64,
) -> Result<(f64, f64), CoordinateError> {
    let (mu, lambda) = cyp_parameters(parameters)?;
    let eta = y / (mu + lambda);
    let theta = if mu == -1.0 {
        // For mu = -1, eta = sin(theta)/(-1 + cos(theta)) = -cot(theta/2),
        // whose non-spurious root is theta = 2*atan(eta) +/- pi for |eta| >= 1.
        if eta.abs() < 1.0 - 1.0e-13 {
            return Err(invalid("Pixel is outside the CYP projection"));
        }
        2.0 * eta.atan() - PI.copysign(eta)
    } else {
        let arg = mu * (eta / eta.hypot(1.0));
        if arg.abs() > 1.0 + 1.0e-13 {
            return Err(invalid("Pixel is outside the CYP projection"));
        }
        eta.atan() + arg.clamp(-1.0, 1.0).asin()
    };
    native_angles(x / lambda, theta)
}

pub(super) fn project_cea(
    parameters: &[f64],
    phi: f64,
    theta: f64,
) -> Result<(f64, f64), CoordinateError> {
    Ok((phi, theta.sin() / cea_scale(parameters)?))
}

pub(super) fn deproject_cea(
    parameters: &[f64],
    x: f64,
    y: f64,
) -> Result<(f64, f64), CoordinateError> {
    let sin_theta = y * cea_scale(parameters)?;
    if sin_theta.abs() > 1.0 + 1.0e-13 {
        return Err(invalid("Pixel is outside the CEA projection"));
    }
    native_angles(x, sin_theta.clamp(-1.0, 1.0).asin())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cyp_handles_mu_minus_one_and_limb_roundoff() {
        let params = [-1.0, 2.0];
        for theta in [-60.0_f64.to_radians(), 60.0_f64.to_radians()] {
            let (x, y) = project_cyp(&params, 0.3, theta).unwrap();
            let (phi2, theta2) = deproject_cyp(&params, x, y).unwrap();
            assert!((phi2 - 0.3).abs() < 1e-12);
            assert!((theta2 - theta).abs() < 1e-12);
        }
        assert!(deproject_cyp(&params, 0.0, 0.5).is_err());

        // Exact limb for mu = -2, lambda = 1 is theta = 60 deg, y = 1/sqrt(3).
        let limb = [-2.0, 1.0];
        let y_limb = 1.0 / 3.0_f64.sqrt();
        let (_, theta) = deproject_cyp(&limb, 0.0, y_limb.next_up()).unwrap();
        assert!((theta - 60.0_f64.to_radians()).abs() < 1e-6);
    }

    #[test]
    fn cea_roundtrips_and_rejects_outside_boundary() {
        let (x, y) = project_cea(&[0.7], 0.4, -0.5).unwrap();
        let (phi, theta) = deproject_cea(&[0.7], x, y).unwrap();
        assert!((phi - 0.4).abs() < 1e-12 && (theta + 0.5).abs() < 1e-12);
        assert!(deproject_cea(&[0.7], 0.0, 1.5).is_err());
    }
}
