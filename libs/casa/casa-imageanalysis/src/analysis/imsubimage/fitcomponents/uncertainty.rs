// SPDX-License-Identifier: LGPL-3.0-or-later

use std::f64::consts::{FRAC_PI_2, LN_2, PI, SQRT_2};

#[derive(Clone, Copy)]
pub(super) struct Uncertainty {
    pub(super) peak: f64,
    pub(super) flux: f64,
    pub(super) direction: [f64; 2],
    pub(super) major: f64,
    pub(super) minor: f64,
    pub(super) angle: f64,
}

pub(super) struct Noise {
    pub(super) rms: f64,
    pub(super) pixel_width: f64,
    pub(super) correlation: Option<f64>,
}

impl Noise {
    // Condon's uncertainty equations as used by CASA's ImageFitter.
    // Axes, angle, correlation and direction errors are all in radians.
    pub(super) fn uncertainty(
        &self,
        brightness: f64,
        integrated: f64,
        flux_per_peak: f64,
        [major, minor, angle]: [f64; 3],
        [fix_flux, fix_x, fix_y, fix_major, fix_ratio, fix_angle]: [bool; 6],
    ) -> Uncertainty {
        if !self.rms.is_finite() || self.rms <= 0. {
            return Uncertainty {
                peak: 0.,
                flux: 0.,
                direction: [0., 0.],
                major: 0.,
                minor: 0.,
                angle: if !fix_angle && major == minor {
                    FRAC_PI_2
                } else {
                    0.
                },
            };
        }
        let fwhm_sigma = (8. * LN_2).sqrt();
        let [peak_denom, major_denom, minor_denom] = if let Some(noise) = self.correlation {
            let base = 0.5 * (major * minor).sqrt() / noise;
            let major_term = 1. + (noise / major).powi(2);
            let minor_term = 1. + (noise / minor).powi(2);
            [[1.5, 1.5], [2.5, 0.5], [0.5, 2.5]]
                .map(|[a, b]| base * major_term.powf(a / 2.) * minor_term.powf(b / 2.))
        } else {
            let base = PI.sqrt() / fwhm_sigma / self.pixel_width * (major * minor).sqrt();
            [base; 3]
        };
        let signal_to_noise = brightness.abs() / self.rms;
        let peak_error = if fix_flux {
            0.
        } else {
            SQRT_2 * self.rms / peak_denom
        };
        let mut major_factor = SQRT_2 / (signal_to_noise * major_denom);
        let mut minor_factor = SQRT_2 / (signal_to_noise * minor_denom);
        if self.correlation.is_some() {
            if fix_major && fix_x {
                major_factor = 0.;
            }
            if fix_major && fix_ratio && fix_y && fix_angle {
                minor_factor = 0.;
            }
        }
        let major_error = if fix_major { 0. } else { major_factor * major };
        let minor_error = if fix_major && fix_ratio {
            0.
        } else {
            minor_factor * minor
        };
        let angle_error = if fix_angle {
            0.
        } else if major == minor {
            FRAC_PI_2
        } else {
            minor_factor * SQRT_2 * major * minor / (major * major - minor * minor)
        };

        let (sin, cos) = (angle + FRAC_PI_2).sin_cos();
        let err_x = major_factor * major / fwhm_sigma;
        let err_y = minor_factor * minor / fwhm_sigma;
        let longitude = if fix_x {
            0.
        } else {
            (err_x * cos).hypot(err_y * sin)
        };
        let latitude = if fix_y {
            0.
        } else {
            (err_x * sin).hypot(err_y * cos)
        };

        let flux_error = if let Some(noise) = self.correlation {
            let peak_term = if fix_flux {
                0.
            } else {
                peak_error * flux_per_peak.abs()
            };
            let area_ratio = noise * noise / major / minor;
            let axis_term = (major_error / major).powi(2) + (minor_error / minor).powi(2);
            let shape_term = if axis_term == 0. {
                0.
            } else {
                integrated.abs() * (area_ratio * axis_term).sqrt()
            };
            peak_term.hypot(shape_term)
        } else if fix_flux && fix_major && fix_ratio {
            0.
        } else {
            SQRT_2 * self.rms / peak_denom * flux_per_peak.abs()
        };
        Uncertainty {
            peak: peak_error,
            flux: flux_error,
            direction: [longitude, latitude],
            major: major_error,
            minor: minor_error,
            angle: angle_error,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::Noise;

    #[test]
    fn absorption_flux_error_is_non_negative_and_zero_peak_or_rms_stays_finite() {
        let arcsec = std::f64::consts::PI / 648_000.0;
        let axes = [6.0 * arcsec, 4.0 * arcsec, 0.3];
        for correlation in [None, Some(3.0 * arcsec)] {
            let noise = Noise {
                rms: 0.05,
                pixel_width: arcsec,
                correlation,
            };
            let neg = noise.uncertainty(-5.0, -13.43, 2.686, axes, [false; 6]);
            assert!(
                neg.flux.is_finite() && neg.flux > 0.0,
                "flux_err={}",
                neg.flux
            );
            assert!(neg.peak.is_finite() && neg.peak > 0.0);

            let zero_fixed = noise.uncertainty(0.0, 0.0, 2.686, axes, [true; 6]);
            assert_eq!(zero_fixed.peak, 0.0);
            assert_eq!(zero_fixed.flux, 0.0);
            assert_eq!(zero_fixed.direction, [0.0, 0.0]);

            let zero_free_peak =
                noise.uncertainty(0.0, 0.0, 2.686, axes, [false, true, true, true, true, true]);
            assert!(zero_free_peak.peak.is_finite() && zero_free_peak.peak > 0.0);
            assert!(zero_free_peak.flux.is_finite() && zero_free_peak.flux > 0.0);

            let noiseless = Noise {
                rms: 0.0,
                pixel_width: arcsec,
                correlation,
            };
            let z = noiseless.uncertainty(0.0, 0.0, 2.686, axes, [false; 6]);
            assert_eq!(z.peak, 0.0);
            assert_eq!(z.flux, 0.0);
            assert_eq!(z.direction, [0.0, 0.0]);
        }
    }
}
