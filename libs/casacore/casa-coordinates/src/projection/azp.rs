// SPDX-License-Identifier: LGPL-3.0-or-later
//! Zenithal perspective with a tilted projection plane (FITS AZP).

use std::f64::consts::FRAC_PI_2;

use super::{deproject_tan, planeward_latitude, project_tan};
use crate::error::CoordinateError;

pub(super) struct ZenithalPerspective {
    distance: f64,
    sin_tilt: f64,
    cos_tilt: f64,
}

impl ZenithalPerspective {
    pub(super) fn new(parameters: &[f64]) -> Result<Self, CoordinateError> {
        let distance = parameters.first().copied().unwrap_or(0.0);
        let tilt = parameters.get(1).copied().unwrap_or(0.0) % 360.0;
        if !distance.is_finite()
            || distance == -1.0
            || !tilt.is_finite()
            || tilt.abs() % 180.0 == 90.0
        {
            return Err(CoordinateError::ConversionFailed(
                "AZP requires a finite distance other than -1 and a finite tilt with nonzero cosine"
                    .into(),
            ));
        }
        let (sin_tilt, cos_tilt) = match tilt {
            0.0 => (0.0, 1.0),
            -180.0 | 180.0 => (0.0, -1.0),
            _ => tilt.to_radians().sin_cos(),
        };
        Ok(Self {
            distance,
            sin_tilt,
            cos_tilt,
        })
    }

    /// Calabretta & Greisen (2002), section 5.1.1. WCSLIB uses the
    /// plane-facing branch and excludes points behind either visibility limit.
    pub(super) fn project(&self, phi: f64, theta: f64) -> Result<(f64, f64), CoordinateError> {
        if self.distance == 0.0 && self.sin_tilt == 0.0 && self.cos_tilt == 1.0 {
            return project_tan(phi, theta);
        }
        let (sin_phi, cos_phi) = phi.sin_cos();
        let (sin_theta, cos_theta) = if theta == FRAC_PI_2 {
            (1.0, 0.0)
        } else {
            theta.sin_cos()
        };
        let plane_slope = self.sin_tilt / self.cos_tilt * cos_phi;
        let denominator = self.distance + sin_theta + cos_theta * plane_slope;
        let overlap = self.distance.abs() > 1.0 && theta < (-1.0 / self.distance).asin();
        let asymptote = self.distance / plane_slope.hypot(1.0);
        let beyond_asymptote = (self.distance * self.cos_tilt).abs() < 1.0
            && asymptote.abs() <= 1.0
            && theta < planeward_latitude(-plane_slope.atan(), asymptote.asin());
        if !denominator.is_finite() || denominator == 0.0 || overlap || beyond_asymptote {
            return Err(CoordinateError::ConversionFailed(
                "AZP project: direction outside the visible region".into(),
            ));
        }
        let radius = (self.distance + 1.0) * cos_theta / denominator;
        Ok((radius * sin_phi, -radius * cos_phi / self.cos_tilt))
    }

    pub(super) fn deproject(&self, x: f64, y: f64) -> Result<(f64, f64), CoordinateError> {
        if self.distance == 0.0 && self.sin_tilt == 0.0 && self.cos_tilt == 1.0 {
            return deproject_tan(x, y);
        }
        let plane_y = y * self.cos_tilt;
        let radius = x.hypot(plane_y);
        if radius == 0.0 {
            return Ok((0.0, FRAC_PI_2));
        }
        // The sign of the perspective denominator selects the quadrant. Work
        // with its length directly so a zero denominator has a finite limit.
        let offset = self.distance + 1.0 + y * self.sin_tilt;
        let signed_radius = radius.copysign(offset);
        let ratio = self.distance * (signed_radius / radius.hypot(offset));
        let theta = planeward_latitude(
            offset.abs().atan2(signed_radius),
            ratio.clamp(-1.0, 1.0).asin(),
        );
        const TOLERANCE: f64 = 1e-13;
        if !ratio.is_finite() || ratio.abs() > 1.0 + TOLERANCE || theta < -FRAC_PI_2 - TOLERANCE {
            return Err(CoordinateError::ConversionFailed(
                "AZP deproject: pixel outside the projected sphere".into(),
            ));
        }
        Ok((x.atan2(-plane_y), theta.max(-FRAC_PI_2)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::projection::{DEG_TO_RAD, Projection, ProjectionType};

    const TOL: f64 = 1e-12;

    #[test]
    fn azp_maps_native_pole_to_exact_origin_and_handles_zero_offset() {
        let proj = ZenithalPerspective::new(&[2.0, 30.0]).unwrap();
        let (x, y) = proj.project(0.7, FRAC_PI_2).unwrap();
        assert_eq!((x, y), (0.0, 0.0));
        assert_eq!(proj.deproject(0.0, 0.0).unwrap(), (0.0, FRAC_PI_2));

        // Offset mu + 1 + y*sin(gamma) == 0 at y = -3.0 for mu=0.5, gamma=30 deg.
        let zero_offset = ZenithalPerspective::new(&[0.5, 30.0]).unwrap();
        let (phi, theta) = zero_offset.deproject(0.0, -3.0).unwrap();
        assert!(phi.abs() < 1e-12);
        assert!((theta - (-30.0_f64).to_radians()).abs() < 1e-12);
    }

    #[test]
    fn azp_matches_wcslib_for_tilted_planes() {
        // WCSLIB through Astropy Sky2Pix_ZenithalPerspective, in degrees.
        for (distance, tilt, phi, theta, x, y) in [
            (
                2.0,
                30.0,
                35.0,
                55.0,
                18.29823807694109,
                -30.175318324704378,
            ),
            (
                -2.0,
                -35.0,
                -52.0,
                50.0,
                -19.206219600866895,
                -18.318385967910768,
            ),
            (0.7, 55.0, 115.0, 40.0, 76.80775157299566, 62.44336498899339),
            (
                0.0,
                25.0,
                25.0,
                30.0,
                24.215004766569404,
                -57.29758261470182,
            ),
        ] {
            let projection = Projection::with_parameters(ProjectionType::AZP, vec![distance, tilt]);
            let (phi, theta) = (phi * DEG_TO_RAD, theta * DEG_TO_RAD);
            let expected = (x * DEG_TO_RAD, y * DEG_TO_RAD);
            let projected = projection.project(phi, theta).unwrap();
            assert!((projected.0 - expected.0).abs() < TOL);
            assert!((projected.1 - expected.1).abs() < TOL);
            let actual = projection.deproject(expected.0, expected.1).unwrap();
            assert!((actual.0 - phi).abs() < TOL);
            assert!((actual.1 - theta).abs() < TOL);
        }
    }

    #[test]
    fn azp_rejects_points_beyond_the_visible_limb() {
        let projection = Projection::with_parameters(ProjectionType::AZP, vec![2.0, 0.0]);
        assert!(projection.project(0.0, -45.0 * DEG_TO_RAD).is_err());
        assert!(projection.deproject(120.0 * DEG_TO_RAD, 0.0).is_err());
    }
}
