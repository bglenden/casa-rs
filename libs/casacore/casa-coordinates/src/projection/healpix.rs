// SPDX-License-Identifier: LGPL-3.0-or-later

use std::f64::consts::{FRAC_PI_2, PI};

use crate::CoordinateError;

/// The equatorial band and polar facets in Calabretta & Roukema (2007).
pub(super) struct Healpix {
    facets: f64,
    layers: f64,
    half_width: f64,
}

impl Healpix {
    pub(super) fn new(parameters: &[f64]) -> Result<Self, CoordinateError> {
        let facets = parameters.first().copied().unwrap_or(4.0);
        let layers = parameters.get(1).copied().unwrap_or(3.0);
        if !(facets.is_finite() && layers.is_finite() && facets > 0.0 && layers > 0.0) {
            return Err(CoordinateError::ConversionFailed(
                "HPX needs positive, finite longitude and latitude facet counts".into(),
            ));
        }
        Ok(Self {
            facets,
            layers,
            half_width: PI / facets,
        })
    }

    fn facet_offset(&self, longitude: f64, southern: bool) -> f64 {
        let width = 2.0 * self.half_width;
        if southern && self.layers.round() % 2.0 == 0.0 {
            let facet = ((longitude + PI) / width + 0.5).floor();
            let center = -PI + facet * width;
            longitude - center
        } else {
            let mut facet = ((longitude + PI) / width).floor();
            if facet == self.facets && longitude <= PI {
                facet -= 1.0;
            }
            let center = -PI + (2.0 * facet + 1.0) * self.half_width;
            longitude - center
        }
    }

    pub(super) fn project(&self, phi: f64, theta: f64) -> Result<(f64, f64), CoordinateError> {
        let sin_theta = theta.sin();
        let z = sin_theta.abs();
        if z <= (self.layers - 1.0) / self.layers {
            return Ok((phi, self.half_width * self.layers * sin_theta / 2.0));
        }
        let sigma = (self.layers * (1.0 - z)).sqrt();
        let offset = self.facet_offset(phi, theta < 0.0);
        let x = phi + offset * (sigma - 1.0);
        let y = self.half_width * ((self.layers + 1.0) / 2.0 - sigma);
        Ok((x, y.copysign(theta)))
    }

    pub(super) fn deproject(&self, x: f64, y: f64) -> Result<(f64, f64), CoordinateError> {
        const TOLERANCE: f64 = 2.0e-14;
        let invalid =
            || CoordinateError::ConversionFailed("Pixel is outside the HPX projection".into());
        let outer = self.half_width * (self.layers + 1.0) / 2.0;
        if !x.is_finite() || !y.is_finite() || y.abs() > outer + TOLERANCE {
            return Err(invalid());
        }
        let (phi, theta) = if y.abs() <= self.half_width * (self.layers - 1.0) / 2.0 {
            (
                x,
                (2.0 * y / (self.half_width * self.layers))
                    .clamp(-1.0, 1.0)
                    .asin(),
            )
        } else {
            let sigma = ((self.layers + 1.0) / 2.0 - y.abs() / self.half_width).max(0.0);
            let offset = self.facet_offset(x, y < 0.0);
            let difference = if sigma == 0.0 {
                1.0e9 * offset
            } else {
                offset / sigma
            };
            let sin_theta = 1.0 - sigma * sigma / self.layers;
            if difference.abs() > self.half_width + TOLERANCE || sin_theta < -1.0 {
                return Err(invalid());
            }
            (x + difference - offset, sin_theta.asin().copysign(y))
        };
        if phi.abs() > PI + TOLERANCE || theta.abs() > FRAC_PI_2 + TOLERANCE {
            return Err(invalid());
        }
        Ok((phi.clamp(-PI, PI), theta.clamp(-FRAC_PI_2, FRAC_PI_2)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hpx_has_no_facet_jump_at_pi_for_even_layers_across_all_h() {
        for facets in [3.0, 4.0, 11.0, 13.0] {
            for layers in [2.0, 3.0, 4.0] {
                let hpx = Healpix::new(&[facets, layers]).unwrap();
                let theta = -80.0_f64.to_radians();
                let (x, y) = hpx.project(PI, theta).unwrap();
                if (layers as u32).is_multiple_of(2) {
                    assert!(
                        (x - PI).abs() < 1e-12,
                        "H={facets}, K={layers}: x={x} expected PI"
                    );
                }
                let (phi2, theta2) = hpx.deproject(x, y).unwrap();
                assert!(
                    (phi2 - PI).abs() < 1e-11,
                    "H={facets}, K={layers}: phi2={phi2}"
                );
                assert!(
                    (theta2 - theta).abs() < 1e-11,
                    "H={facets}, K={layers}: theta2={theta2}"
                );
            }
        }
    }

    #[test]
    fn hpx_tolerates_one_ulp_pole_roundoff() {
        let hpx = Healpix::new(&[4.0, 3.0]).unwrap();
        let (x, y) = hpx.project(0.25 * PI, FRAC_PI_2).unwrap();
        let (_, theta) = hpx.deproject(x, y.next_up()).unwrap();
        assert!((theta - FRAC_PI_2).abs() < 1e-12);
    }
}
