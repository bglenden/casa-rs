// SPDX-License-Identifier: LGPL-3.0-or-later
//! Slant zenithal perspective with a displaced projection point (FITS SZP).

use std::f64::consts::FRAC_PI_2;

use super::{deproject_slant_ray, deproject_tan, planeward_latitude, project_tan};
use crate::error::CoordinateError;

pub(super) struct SlantZenithalPerspective {
    distance: f64,
    center_x: f64,
    center_y: f64,
    depth: f64,
}

impl SlantZenithalPerspective {
    pub(super) fn new(parameters: &[f64]) -> Result<Self, CoordinateError> {
        let distance = parameters.first().copied().unwrap_or(0.0);
        let longitude = parameters.get(1).copied().unwrap_or(0.0);
        let latitude = parameters.get(2).copied().unwrap_or(90.0);
        let (sin_latitude, mut cos_latitude) = (latitude % 360.0).to_radians().sin_cos();
        if latitude.abs() % 180.0 == 90.0 {
            cos_latitude = 0.0;
        }
        let depth = 1.0 + distance * sin_latitude;
        if !distance.is_finite() || !longitude.is_finite() || !depth.is_finite() || depth == 0.0 {
            return Err(CoordinateError::ConversionFailed(
                "SZP requires a finite projection point off the projection plane".into(),
            ));
        }
        let (sin_longitude, cos_longitude) = (longitude % 360.0).to_radians().sin_cos();
        let transverse = distance * cos_latitude;
        Ok(Self {
            distance,
            center_x: -transverse * sin_longitude,
            center_y: transverse * cos_longitude,
            depth,
        })
    }

    /// Calabretta & Greisen (2002), section 5.1.2. WCSLIB limits this
    /// projection to its visible region before the map diverges or overlaps.
    pub(super) fn project(&self, phi: f64, theta: f64) -> Result<(f64, f64), CoordinateError> {
        if self.distance == 0.0 {
            return project_tan(phi, theta);
        }
        let (sin_phi, cos_phi) = phi.sin_cos();
        let (sin_theta, cos_theta) = if theta == FRAC_PI_2 {
            (1.0, 0.0)
        } else {
            theta.sin_cos()
        };
        let z = 1.0 - sin_theta;
        let divisor = self.depth - z;
        let axial_distance = self.depth - 1.0;
        let diverges = axial_distance.abs() < 1.0 && theta < (-axial_distance).asin();
        let transverse = self.center_x * sin_phi - self.center_y * cos_phi;
        let tangent = (axial_distance * self.depth - 1.0 + transverse * transverse)
            .sqrt()
            .recip();
        let overlaps = self.distance.abs() > 1.0
            && tangent <= 1.0
            && theta < planeward_latitude(transverse.atan2(axial_distance), tangent.asin());
        if !divisor.is_finite() || divisor == 0.0 || diverges || overlaps {
            return Err(CoordinateError::ConversionFailed(
                "SZP project: direction outside the visible region".into(),
            ));
        }
        let radius = self.depth * cos_theta / divisor;
        let shift = z / divisor;
        Ok((
            radius * sin_phi - self.center_x * shift,
            -radius * cos_phi - self.center_y * shift,
        ))
    }

    pub(super) fn deproject(&self, x: f64, y: f64) -> Result<(f64, f64), CoordinateError> {
        if self.distance == 0.0 {
            return deproject_tan(x, y);
        }
        if x == 0.0 && y == 0.0 {
            return Ok((0.0, FRAC_PI_2));
        }
        let ray_x = (x - self.center_x) / self.depth;
        let ray_y = (y - self.center_y) / self.depth;
        deproject_slant_ray(
            x,
            y,
            ray_x,
            ray_y,
            "SZP deproject: pixel outside the projected sphere",
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::projection::{DEG_TO_RAD, Projection, ProjectionType};

    const TOL: f64 = 1e-12;

    #[test]
    fn szp_maps_native_pole_exactly_and_inverts_large_displacement_near_pole() {
        let proj = SlantZenithalPerspective::new(&[2.0, 30.0, 45.0]).unwrap();
        assert_eq!(proj.project(0.5, FRAC_PI_2).unwrap(), (0.0, 0.0));
        assert_eq!(proj.deproject(0.0, 0.0).unwrap(), (0.0, FRAC_PI_2));

        // Large displacement near the pole where r² < 1e-10 and dot is O(1).
        let steep = SlantZenithalPerspective::new(&[1.0e5, 0.0, 0.0]).unwrap();
        let theta = FRAC_PI_2 - 1.0e-5;
        let (x, y) = steep.project(0.0, theta).unwrap();
        let (phi2, theta2) = steep.deproject(x, y).unwrap();
        assert!(phi2.abs() < 1e-10, "phi2={phi2}");
        assert!(
            (theta2 - theta).abs() < 1e-10,
            "theta2={theta2}, theta={theta}"
        );
    }

    #[test]
    fn szp_matches_wcslib_for_displaced_projection_points() {
        // WCSLIB via Astropy's slant perspective transform, in degrees.
        for (parameters, native, plane) in [
            (
                [2.0, 30.0, 45.0],
                [35.0, 55.0],
                [23.656763006284216, -34.782361134931605],
            ),
            (
                [0.7, 55.0, 40.0],
                [115.0, 40.0],
                [61.0095691277204, 18.85213736129163],
            ),
            (
                [3.0, 25.0, 90.0],
                [25.0, 30.0],
                [23.96588497000227, -51.395006174305884],
            ),
            (
                [2.0, 30.0, 45.0],
                [30.0, 89.9998],
                [0.00010000010224184309, -0.00017320525784495465],
            ),
        ] {
            let projection = Projection::with_parameters(ProjectionType::SZP, parameters.to_vec());
            let [phi, theta] = native.map(|value| value * DEG_TO_RAD);
            let [x, y] = plane.map(|value| value * DEG_TO_RAD);
            let actual = projection.project(phi, theta).unwrap();
            assert!((actual.0 - x).abs() < TOL);
            assert!((actual.1 - y).abs() < TOL);
            let actual = projection.deproject(x, y).unwrap();
            assert!((actual.0 - phi).abs() < TOL);
            assert!((actual.1 - theta).abs() < TOL);
        }
        let projection = Projection::with_parameters(ProjectionType::SZP, vec![-2.0, -35.0, 70.0]);
        assert!(
            projection
                .project(-52.0 * DEG_TO_RAD, 50.0 * DEG_TO_RAD)
                .is_err()
        );
    }
}
