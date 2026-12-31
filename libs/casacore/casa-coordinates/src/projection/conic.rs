// SPDX-License-Identifier: LGPL-3.0-or-later

use std::f64::consts::{FRAC_PI_2, PI};

use crate::direction::wcslib_sin_cos_degrees;
use crate::{CoordinateError, ProjectionType};

// Calabretta & Greisen (2002), section 5.4. The four conic projections use
// the same plane geometry and differ in their cone constant and radius law.
enum Radius {
    Perspective { scale: f64 },
    Equidistant,
    EqualArea { offset: f64 },
    Orthomorphic { scale: f64 },
}

pub(super) struct Conic {
    mean_latitude: f64,
    cone: f64,
    fiducial_radius: f64,
    radius: Radius,
}

fn bad_projection(message: &str) -> CoordinateError {
    CoordinateError::ConversionFailed(message.into())
}

impl Conic {
    pub(super) fn new(kind: ProjectionType, parameters: &[f64]) -> Result<Self, CoordinateError> {
        let sigma_degrees = parameters.first().copied().unwrap_or(f64::NAN);
        let delta_degrees = parameters.get(1).copied().unwrap_or_default();
        let sigma = sigma_degrees.to_radians();
        let delta = delta_degrees.to_radians();
        let (first, second) = (sigma_degrees - delta_degrees, sigma_degrees + delta_degrees);
        let (sin_sigma, cos_sigma) = wcslib_sin_cos_degrees(sigma_degrees);
        let (sin_delta, cos_delta) = wcslib_sin_cos_degrees(delta_degrees);
        let (cone, fiducial_radius, radius) = match kind {
            ProjectionType::COP => {
                if cos_delta == 0.0 {
                    return Err(bad_projection("Invalid COP parallel separation"));
                }
                (
                    sin_sigma,
                    cos_delta * cos_sigma / sin_sigma,
                    Radius::Perspective { scale: cos_delta },
                )
            }
            ProjectionType::COD => {
                let cone = if delta == 0.0 {
                    sin_sigma
                } else {
                    sin_sigma * sin_delta / delta
                };
                (cone, cos_delta * cos_sigma / cone, Radius::Equidistant)
            }
            ProjectionType::COE => {
                let (s1, _) = wcslib_sin_cos_degrees(first);
                let (s2, _) = wcslib_sin_cos_degrees(second);
                let cone = (s1 + s2) / 2.0;
                let offset = 1.0 + s1 * s2;
                (
                    cone,
                    (offset - 2.0 * cone * sin_sigma).sqrt() / cone,
                    Radius::EqualArea { offset },
                )
            }
            ProjectionType::COO => {
                let tangent = |latitude: f64| {
                    let (sine, cosine) = wcslib_sin_cos_degrees((90.0 - latitude) / 2.0);
                    sine / cosine
                };
                let (t1, t2) = (tangent(first), tangent(second));
                let (_, c1) = wcslib_sin_cos_degrees(first);
                let (_, c2) = wcslib_sin_cos_degrees(second);
                let cone = if (second - first).abs() < 1e-7 {
                    sin_sigma
                } else {
                    (c2 / c1).ln() / (t2 / t1).ln()
                };
                let scale = c1 / (cone * t1.powf(cone));
                if !scale.is_finite() || scale == 0.0 {
                    return Err(bad_projection("Invalid COO standard parallels"));
                }
                (
                    cone,
                    scale * tangent(sigma_degrees).powf(cone),
                    Radius::Orthomorphic { scale },
                )
            }
            _ => return Err(bad_projection("Unknown conic projection")),
        };
        if !cone.is_finite() || cone == 0.0 || !fiducial_radius.is_finite() {
            return Err(bad_projection("Invalid conic standard parallels"));
        }
        Ok(Self {
            mean_latitude: sigma,
            cone,
            fiducial_radius,
            radius,
        })
    }

    pub(super) fn project(&self, phi: f64, theta: f64) -> Result<(f64, f64), CoordinateError> {
        let radius = match self.radius {
            Radius::Perspective { scale } => {
                if (theta - self.mean_latitude).abs() == FRAC_PI_2 {
                    return Err(bad_projection("Latitude of divergence for COP"));
                }
                if theta.abs() == FRAC_PI_2 && theta.signum() == self.mean_latitude.signum() {
                    0.0
                } else {
                    let value = self.fiducial_radius - scale * (theta - self.mean_latitude).tan();
                    if value * self.cone < 0.0 || theta.abs() == FRAC_PI_2 {
                        return Err(bad_projection("Direction is beyond the COP cone"));
                    }
                    value
                }
            }
            Radius::Equidistant => self.fiducial_radius + self.mean_latitude - theta,
            Radius::EqualArea { offset } => {
                (offset - 2.0 * self.cone * theta.sin()).max(0.0).sqrt() / self.cone
            }
            Radius::Orthomorphic { scale } => {
                if theta == -FRAC_PI_2 {
                    if self.cone > 0.0 {
                        return Err(bad_projection("Latitude of divergence for COO"));
                    }
                    0.0
                } else {
                    scale * ((FRAC_PI_2 - theta) / 2.0).tan().powf(self.cone)
                }
            }
        };
        if !radius.is_finite() {
            return Err(bad_projection("Direction is outside the conic projection"));
        }
        let (sin_angle, cos_angle) = (self.cone * phi).sin_cos();
        Ok((
            radius * sin_angle,
            self.fiducial_radius - radius * cos_angle,
        ))
    }

    pub(super) fn deproject(&self, x: f64, y: f64) -> Result<(f64, f64), CoordinateError> {
        let relative_y = self.fiducial_radius - y;
        let r = x.hypot(relative_y).copysign(self.cone);
        let angle = if r == 0.0 {
            0.0
        } else {
            (x / r).atan2(relative_y / r)
        };
        let phi = angle / self.cone;
        let theta = match self.radius {
            Radius::Perspective { scale } => {
                self.mean_latitude + ((self.fiducial_radius - r) / scale).atan()
            }
            Radius::Equidistant => self.fiducial_radius + self.mean_latitude - r,
            Radius::EqualArea { offset } => {
                let sine = (offset - (self.cone * r).powi(2)) / (2.0 * self.cone);
                if sine.abs() > 1.0 + 1e-12 {
                    return Err(bad_projection("Pixel is outside the COE projection"));
                }
                sine.clamp(-1.0, 1.0).asin()
            }
            Radius::Orthomorphic { scale } => {
                if r == 0.0 {
                    FRAC_PI_2.copysign(self.cone)
                } else {
                    FRAC_PI_2 - 2.0 * (r / scale).powf(1.0 / self.cone).atan()
                }
            }
        };
        if phi.abs() <= PI + 1e-13 && theta.abs() <= FRAC_PI_2 + 1e-13 {
            Ok((phi.clamp(-PI, PI), theta.clamp(-FRAC_PI_2, FRAC_PI_2)))
        } else {
            Err(bad_projection("Pixel is outside the conic projection"))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn coo_roundtrips_convergent_poles_and_avoids_tiny_delta_cancellation() {
        for (sigma, pole) in [(45.0, FRAC_PI_2), (-45.0, -FRAC_PI_2)] {
            let coo = Conic::new(ProjectionType::COO, &[sigma, 15.0]).unwrap();
            let (x, y) = coo.project(0.0, pole).unwrap();
            let (phi, theta) = coo.deproject(x, y).unwrap();
            assert_eq!(phi, 0.0);
            assert!((theta - pole).abs() < 1e-12);
        }

        let exact = Conic::new(ProjectionType::COO, &[45.0, 0.0]).unwrap();
        let tiny = Conic::new(ProjectionType::COO, &[45.0, 1e-10]).unwrap();
        let (x0, y0) = exact
            .project(30.0_f64.to_radians(), 60.0_f64.to_radians())
            .unwrap();
        let (x1, y1) = tiny
            .project(30.0_f64.to_radians(), 60.0_f64.to_radians())
            .unwrap();
        assert!((x1 - x0).abs() < 1e-12 && (y1 - y0).abs() < 1e-12);
    }

    #[test]
    fn all_four_conics_roundtrip_both_hemispheres() {
        for kind in [
            ProjectionType::COP,
            ProjectionType::COD,
            ProjectionType::COE,
            ProjectionType::COO,
        ] {
            for sign in [-1.0, 1.0] {
                let conic = Conic::new(kind, &[30.0 * sign, 10.0]).unwrap();
                let (phi, theta) = (0.4, 0.5 * sign);
                let (x, y) = conic.project(phi, theta).unwrap();
                let (phi2, theta2) = conic.deproject(x, y).unwrap();
                assert!((phi2 - phi).abs() < 1e-12, "{kind:?} {sign}");
                assert!((theta2 - theta).abs() < 1e-12, "{kind:?} {sign}");
            }
        }
    }
}
