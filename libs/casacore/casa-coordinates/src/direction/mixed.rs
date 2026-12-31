// SPDX-License-Identifier: LGPL-3.0-or-later

use std::f64::consts::{FRAC_PI_2, PI, TAU};

use crate::CoordinateError;

use super::DirectionCoordinate;

const PIXEL_TOLERANCE: f64 = 1e-10;
const ANGLE_TOLERANCE: f64 = PIXEL_TOLERANCE * PI / 180.0;
pub(super) const DEFAULT_RANGES: [[f64; 2]; 2] = [[-PI, PI], [-FRAC_PI_2, FRAC_PI_2]];

#[derive(Clone, Copy)]
struct Sample {
    angle: f64,
    error: f64,
    pixel: [f64; 2],
}

fn invalid_world() -> CoordinateError {
    CoordinateError::ConversionFailed("wcs wcsmix_error: Invalid world coordinate".into())
}

fn signed_longitude(value: f64) -> f64 {
    let wrapped = value % TAU;
    if wrapped > PI {
        wrapped - TAU
    } else if wrapped < -PI {
        wrapped + TAU
    } else {
        wrapped
    }
}

fn longitude_range(center: f64, width: f64, latitude: f64) -> [f64; 2] {
    let cos_lat = latitude.cos().abs();
    if !center.is_finite() || !width.is_finite() || !cos_lat.is_finite() || width >= PI * cos_lat {
        return [-PI, PI];
    }
    // Keep the search bracket contiguous even when the image straddles RA = +-pi.
    let center = signed_longitude(center);
    let half = width / cos_lat;
    [center - half, center + half]
}

impl DirectionCoordinate {
    pub(crate) fn reset_mix_ranges(&mut self) {
        self.mix_ranges = DEFAULT_RANGES;
    }

    pub(crate) fn retain_mix_ranges(&mut self, previous: &Self) {
        self.mix_ranges = previous.mix_ranges;
    }

    /// Casacore uses each positive image length to choose the midpoint,
    /// then extends the search interval around its projected sky position.
    pub(crate) fn set_mix_shape(
        &mut self,
        shape: [i64; 2],
        fixed_pixels: [Option<f64>; 2],
    ) -> Result<(), CoordinateError> {
        let center = [0, 1].map(|axis| {
            if shape[axis] > 0 {
                shape[axis] as f64 / 2.0
            } else {
                self.crpix[axis]
            }
        });
        let world = self.pixel_to_world(center)?;
        let width = [0, 1].map(|axis| {
            let half = if shape[axis] > 1 {
                shape[axis].saturating_add(shape[axis] / 2) / 2
            } else {
                10
            };
            self.cdelt[axis].abs() * half as f64
        });
        self.mix_ranges = [
            longitude_range(world[0], width[0], world[1]),
            [world[1] - width[1], world[1] + width[1]],
        ];
        if fixed_pixels.iter().any(Option::is_some) {
            let fixed = [0, 1].map(|axis| fixed_pixels[axis].unwrap_or(self.crpix[axis]));
            let fixed_world = self.pixel_to_world(fixed)?;
            for (axis, fixed_pixel) in fixed_pixels.into_iter().enumerate() {
                if fixed_pixel.is_some() {
                    let width = 10.0 * self.cdelt[axis].abs();
                    self.mix_ranges[axis] = if axis == 0 {
                        let reference_latitude = self.pixel_to_world(self.crpix)?[1];
                        longitude_range(fixed_world[0], width, reference_latitude)
                    } else {
                        [
                            (fixed_world[1] - width).max(-FRAC_PI_2),
                            (fixed_world[1] + width).min(FRAC_PI_2),
                        ]
                    };
                }
            }
        }
        Ok(())
    }

    /// Solve for the missing pixel component from the other pixel and a
    /// sky coordinate in the active conversion frame. WCSLIB searches the
    /// missing sky component.
    pub(crate) fn pixels_from_mixed(
        &self,
        mut world: [f64; 2],
        pixels: [f64; 2],
        fixed_pixel_axis: usize,
    ) -> Result<[f64; 2], CoordinateError> {
        let target = pixels[fixed_pixel_axis];
        let [first, second] = self.mix_ranges[fixed_pixel_axis];
        let (lower, upper) = (first.min(second), first.max(second));
        let known_axis = 1 - fixed_pixel_axis;
        let known_world = world[known_axis];
        if !target.is_finite()
            || !known_world.is_finite()
            || !lower.is_finite()
            || !upper.is_finite()
        {
            return Err(invalid_world());
        }
        let project = |angle: f64, phi: f64, theta: f64| {
            let (x, y) = self
                .projection
                .project(phi, theta)
                .map_err(|_| invalid_world())?;
            let (px, py) = self
                .intermediate_to_pixel(x, y)
                .map_err(|_| invalid_world())?;
            let mut pixel = [px, py];
            let error = pixel[fixed_pixel_axis] - target;
            if !error.is_finite() {
                return Err(invalid_world());
            }
            pixel[fixed_pixel_axis] = target;
            Ok(Sample {
                angle,
                error,
                pixel,
            })
        };
        let mut evaluate = |angle: f64| {
            world[fixed_pixel_axis] = angle;
            // An image-centred interval can cross a celestial pole. The
            // rotation folds trial latitudes across it before projection.
            if !world[0].is_finite() || !world[1].is_finite() {
                return Err(invalid_world());
            }
            let native = self.convert_frame(world, self.conversion_ref, self.direction_ref)?;
            let (phi, theta) = self.celestial_to_native(native[0], native[1]);
            project(angle, phi, theta)
        };
        let low = evaluate(lower)?;
        if low.error.abs() < PIXEL_TOLERANCE {
            return Ok(low.pixel);
        }
        let high = evaluate(upper)?;
        if high.error.abs() < PIXEL_TOLERANCE {
            return Ok(high.pixel);
        }
        if let Some(pixel) = refine_crossing(low, high, &mut evaluate)? {
            return Ok(pixel);
        }
        if lower < upper {
            let mut step = ((upper - lower) / 10.0).min(1.0_f64.to_radians());
            for _ in 0..=5 {
                let mut previous = high;
                let mut best = high;
                loop {
                    let angle = (previous.angle - step).max(lower);
                    if angle >= previous.angle {
                        break;
                    }
                    let sample = evaluate(angle)?;
                    if sample.error.abs() < PIXEL_TOLERANCE {
                        return Ok(sample.pixel);
                    }
                    if let Some(pixel) = refine_crossing(sample, previous, &mut evaluate)? {
                        return Ok(pixel);
                    }
                    if sample.error.abs() < best.error.abs() {
                        best = sample;
                    }
                    previous = sample;
                }
                if let Some(pixel) = refine_minimum(best, lower, upper, step, &mut evaluate)? {
                    return Ok(pixel);
                }
                step *= 0.5;
            }
        }
        // A celestial coordinate at a native pole does not determine native
        // longitude. Some projections map that pole onto an edge or a line.
        for theta in [FRAC_PI_2, -FRAC_PI_2] {
            let (longitude, latitude) = self.native_to_celestial(0.0, theta, false);
            let pole = self.convert_frame(
                [longitude, latitude],
                self.direction_ref,
                self.conversion_ref,
            )?;
            let (difference, unknown) = if known_axis == 0 {
                (signed_longitude(known_world - pole[0]), pole[1])
            } else {
                let longitude = pole[0] + ((lower - pole[0]) / TAU).ceil() * TAU;
                (known_world - pole[1], longitude)
            };
            if difference.abs() > ANGLE_TOLERANCE
                || unknown < lower - ANGLE_TOLERANCE
                || unknown > upper + ANGLE_TOLERANCE
            {
                continue;
            }
            let mut evaluate = |phi| project(phi, phi, theta);
            let Ok(mut previous) = evaluate(-PI) else {
                continue;
            };
            if previous.error.abs() < PIXEL_TOLERANCE {
                return Ok(previous.pixel);
            }
            for degrees in -179..=180 {
                let Ok(sample) = evaluate(f64::from(degrees).to_radians()) else {
                    continue;
                };
                if sample.error.abs() < PIXEL_TOLERANCE {
                    return Ok(sample.pixel);
                }
                if let Some(pixel) = refine_crossing(previous, sample, &mut evaluate)? {
                    return Ok(pixel);
                }
                previous = sample;
            }
        }
        Err(CoordinateError::ConversionFailed(
            "wcs wcsmix_error: No solution found in the specified interval".into(),
        ))
    }
}

fn refine_crossing(
    mut lower: Sample,
    mut upper: Sample,
    evaluate: &mut impl FnMut(f64) -> Result<Sample, CoordinateError>,
) -> Result<Option<[f64; 2]>, CoordinateError> {
    if lower.error.is_sign_negative() == upper.error.is_sign_negative() {
        return Ok(None);
    }
    let mut prev_span = upper.angle - lower.angle;
    let mut at_ulp = false;
    for iter in 0..80 {
        let span = upper.angle - lower.angle;
        let use_bisection = iter % 3 == 2 || span > 0.75 * prev_span;
        let fraction = if use_bisection {
            0.5
        } else {
            (lower.error / (lower.error - upper.error)).clamp(0.1, 0.9)
        };
        prev_span = span;
        let mid = lower.angle + fraction * span;
        if mid <= lower.angle || mid >= upper.angle {
            at_ulp = true;
            break;
        }
        let sample = evaluate(mid)?;
        if sample.error.abs() < PIXEL_TOLERANCE {
            return Ok(Some(sample.pixel));
        }
        if sample.error.is_sign_negative() == lower.error.is_sign_negative() {
            lower = sample;
        } else {
            upper = sample;
        }
    }
    let closer = if lower.error.abs() <= upper.error.abs() {
        lower
    } else {
        upper
    };
    let jump = (upper.error - lower.error).abs();
    let converged = closer.error.abs() < 100.0 * PIXEL_TOLERANCE
        || (at_ulp && jump < 1e-2 && closer.error.abs() <= jump);
    Ok(converged.then_some(closer.pixel))
}

fn refine_minimum(
    mut best: Sample,
    lower: f64,
    upper: f64,
    step: f64,
    evaluate: &mut impl FnMut(f64) -> Result<Sample, CoordinateError>,
) -> Result<Option<[f64; 2]>, CoordinateError> {
    let mut left = (best.angle - step).max(lower);
    let mut right = (best.angle + step).min(upper);
    for _ in 0..90 {
        let part = (right - left) / 3.0;
        let probe_a = left + part;
        let probe_b = right - part;
        if probe_a <= left || probe_b >= right || probe_a >= probe_b {
            break;
        }
        let a = evaluate(probe_a)?;
        let b = evaluate(probe_b)?;
        let candidate = if a.error.abs() < b.error.abs() {
            right = b.angle;
            a
        } else {
            left = a.angle;
            b
        };
        if candidate.error.abs() < best.error.abs() {
            best = candidate;
            if best.error.abs() < PIXEL_TOLERANCE {
                return Ok(Some(best.pixel));
            }
        }
    }
    Ok((best.error.abs() < PIXEL_TOLERANCE).then_some(best.pixel))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::projection::{Projection, ProjectionType};
    use casa_core::measures::direction::DirectionRef;

    #[test]
    fn mixed_solver_handles_ra_pi_seam_and_polar_center() {
        // F1: RA = 180 deg (12h) previously wrapped to [-177, +177] (back hemisphere).
        let mut seam = DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::new(ProjectionType::SIN),
            [PI, 0.0],
            [-0.1_f64.to_radians(), 0.1_f64.to_radians()],
            [20.0, 20.0],
        );
        seam.set_mix_shape([40, 40], [None, None]).unwrap();
        let target = [22.5, 17.25];
        let world = seam.pixel_to_world(target).unwrap();
        let solved_x = seam.pixels_from_mixed(world, target, 0).unwrap();
        let solved_y = seam.pixels_from_mixed(world, target, 1).unwrap();
        assert!((solved_x[0] - target[0]).abs() < 1e-8 && (solved_x[1] - target[1]).abs() < 1e-8);
        assert!((solved_y[0] - target[0]).abs() < 1e-8 && (solved_y[1] - target[1]).abs() < 1e-8);

        // F1 + F3: North Celestial Pole center (euler_1 == 0, cos(lat) ~ 0) with shape crossing pole.
        let mut polar = DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::new(ProjectionType::TAN),
            [25.0_f64.to_radians(), FRAC_PI_2],
            [-1.0_f64.to_radians(), 1.0_f64.to_radians()],
            [10.0, 10.0],
        );
        polar.set_mix_shape([20, 20], [None, None]).unwrap();
        let pt = [10.0, 13.0];
        let pw = polar.pixel_to_world(pt).unwrap();
        let back = polar.pixels_from_mixed(pw, pt, 1).unwrap();
        assert!((back[0] - pt[0]).abs() < 1e-8 && (back[1] - pt[1]).abs() < 1e-8);
    }

    #[test]
    fn mixed_solver_respects_conversion_ref_and_zero_two_pi_pole() {
        // F2: active conversion_ref != direction_ref (J2000 -> GALACTIC).
        let mut coord = DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::new(ProjectionType::SIN),
            [0.6, 0.3],
            [-0.1_f64.to_radians(), 0.1_f64.to_radians()],
            [16.0, 16.0],
        )
        .with_conversion_direction_ref(DirectionRef::GALACTIC);
        coord.set_mix_shape([32, 32], [None, None]).unwrap();
        let target = [18.5, 13.25];
        let world = coord.pixel_to_world(target).unwrap();
        let solved = coord.pixels_from_mixed(world, target, 1).unwrap();
        assert!((solved[0] - target[0]).abs() < 1e-7 && (solved[1] - target[1]).abs() < 1e-7);

        // F2: pole fallback across 0/2pi seam on CAR.
        let car = DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::new(ProjectionType::CAR),
            [0.0, 0.0],
            [1.0_f64.to_radians(), 1.0_f64.to_radians()],
            [0.0, 0.0],
        );
        let solved_pole = car
            .pixels_from_mixed([TAU - 1e-15, FRAC_PI_2], [30.0, 90.0], 1)
            .unwrap();
        assert!((solved_pole[0] - 0.0).abs() < 1e-8 && (solved_pole[1] - 90.0).abs() < 1e-8);
    }

    #[test]
    fn mixed_solver_converges_on_microarcsecond_and_milliarcsecond_grids() {
        // F5: 1 uas and 1 mas pixels previously aborted at span < ANGLE_TOLERANCE (1.75e-12 rad).
        // At 1 uas and RA = 1 rad, 1 ULP of f64 is ~4.6e-5 px, so allow 1e-4 px at 1 uas.
        for (arcsec, tol) in [(1e-6_f64, 1e-4), (1e-3, 1e-6), (1e-2, 1e-7)] {
            let step = (arcsec / 3600.0).to_radians();
            let mut coord = DirectionCoordinate::new(
                DirectionRef::J2000,
                Projection::new(ProjectionType::TAN),
                [1.0, 0.4],
                [-step, step],
                [8.0, 8.0],
            );
            coord.set_mix_shape([16, 16], [None, None]).unwrap();
            let target = [11.25, 5.75];
            let world = coord.pixel_to_world(target).unwrap();
            let solved_y = coord.pixels_from_mixed(world, target, 1).unwrap();
            let solved_x = coord.pixels_from_mixed(world, target, 0).unwrap();
            assert!(
                (solved_y[0] - target[0]).abs() < tol && (solved_y[1] - target[1]).abs() < tol,
                "arcsec={arcsec}: y-fixed solved={solved_y:?} vs {target:?}"
            );
            assert!(
                (solved_x[0] - target[0]).abs() < tol && (solved_x[1] - target[1]).abs() < tol,
                "arcsec={arcsec}: x-fixed solved={solved_x:?} vs {target:?}"
            );
        }
    }

    #[test]
    fn mixed_solver_rejects_non_finite_inputs() {
        let coord = DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::new(ProjectionType::CAR),
            [0.0, 0.0],
            [1.0_f64.to_radians(), 1.0_f64.to_radians()],
            [0.0, 0.0],
        );
        assert!(
            coord
                .pixels_from_mixed([f64::NAN, 0.0], [0.0, 0.0], 1)
                .is_err()
        );
        assert!(
            coord
                .pixels_from_mixed([0.0, 0.0], [0.0, f64::INFINITY], 1)
                .is_err()
        );
    }
}
