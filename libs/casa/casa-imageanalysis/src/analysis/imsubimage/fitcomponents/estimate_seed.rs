// SPDX-License-Identifier: LGPL-3.0-or-later

use std::f64::consts::FRAC_PI_2;

use casa_coordinates::DirectionCoordinate;
use casa_core::quanta::Unit;

use casa_images::ImageError;

use super::estimates::Estimate;

impl Estimate {
    pub(super) fn parameters(
        &self,
        direction: &DirectionCoordinate,
        lower: [f64; 2],
        stride: [f64; 2],
        transposed: bool,
    ) -> Result<[f64; 9], ImageError> {
        let radians = Unit::new("rad").expect("standard angular unit");
        let [major, minor, angle] = [&self.major, &self.minor, &self.angle].map(|value| {
            value.get_value_in(&radians).map_err(|error| {
                ImageError::CasaSelection(format!("Invalid estimate angle: {error}"))
            })
        });
        let (major, minor, angle) = (major?, minor?, angle?);
        if !major.is_finite()
            || !minor.is_finite()
            || !angle.is_finite()
            || major <= 0.
            || minor <= 0.
            || major < minor
        {
            return Err(ImageError::CasaSelection(
                "Estimated axes must be finite, positive and ordered from major to minor".into(),
            ));
        }
        let lon_lat_pixel = if transposed {
            [self.center[1], self.center[0]]
        } else {
            self.center
        };
        let to_selected = |pixel: [f64; 2]| -> [f64; 2] {
            std::array::from_fn(|i| (pixel[i] - lower[i]) / stride[i])
        };
        let center = to_selected(lon_lat_pixel);
        let center_world = direction.pixel_to_world(lon_lat_pixel)?;
        let major_tip_world = offset_direction(center_world, 0.5 * major, angle);
        let major_tip = to_selected(direction.world_to_pixel(major_tip_world)?);
        let [dx, dy] = std::array::from_fn(|i| major_tip[i] - center[i]);
        let major_pixels = 2. * dx.hypot(dy);
        let pixel_pa = dy.atan2(dx);
        // Estimate the minor-axis length by interpolating angular separations
        // along the direction orthogonal to the major axis in pixel space.
        let distance = |step: f64| {
            let pixel = [
                lon_lat_pixel[0] - stride[0] * step * pixel_pa.sin(),
                lon_lat_pixel[1] + stride[1] * step * pixel_pa.cos(),
            ];
            direction
                .pixel_to_world(pixel)
                .map(|tip| separation(center_world, tip))
        };
        let minor_pixels = 2. * angular_step(0.5 * minor, distance)?;
        let ratio = minor_pixels / major_pixels;
        if !major_pixels.is_finite()
            || !minor_pixels.is_finite()
            || major_pixels <= 0.
            || minor_pixels <= 0.
            || !ratio.is_finite()
            || ratio <= 0.
        {
            return Err(ImageError::CasaSelection(
                "Estimated Gaussian could not be placed in the pixel grid".into(),
            ));
        }
        Ok([
            self.peak,
            center[0],
            center[1],
            major_pixels,
            ratio,
            pixel_pa - FRAC_PI_2,
            0.,
            0.,
            0.,
        ])
    }
}

fn angular_step(
    target: f64,
    at: impl Fn(f64) -> Result<f64, casa_coordinates::CoordinateError>,
) -> Result<f64, ImageError> {
    let mut low = (0_u32, 0.);
    let mut high = (1_u32, at(1.)?);
    if !high.1.is_finite() {
        return Err(ImageError::CasaSelection(
            "Estimated axis extends beyond the WCS projection".into(),
        ));
    }
    while high.1 <= target {
        low = high;
        let Some(next) = high.0.checked_mul(2) else {
            return Err(ImageError::CasaSelection(
                "Estimated axis extends beyond the WCS projection".into(),
            ));
        };
        let distance = at(f64::from(next))?;
        if !distance.is_finite() {
            return Err(ImageError::CasaSelection(
                "Estimated axis extends beyond the WCS projection".into(),
            ));
        }
        high = (next, distance);
    }
    while high.0 - low.0 > 1 {
        let middle = low.0.midpoint(high.0);
        let distance = at(f64::from(middle))?;
        if !distance.is_finite() {
            return Err(ImageError::CasaSelection(
                "Estimated axis extends beyond the WCS projection".into(),
            ));
        }
        if distance <= target {
            low = (middle, distance);
        } else {
            high = (middle, distance);
        }
    }
    let span = high.1 - low.1;
    if !span.is_finite() || span <= 0. {
        return Err(ImageError::CasaSelection(
            "Estimated axis extends beyond the WCS projection".into(),
        ));
    }
    Ok(f64::from(low.0) + (target - low.1) / span)
}

fn offset_direction([lon, lat]: [f64; 2], distance: f64, pa: f64) -> [f64; 2] {
    let (sin_lat, cos_lat) = lat.sin_cos();
    let (sin_d, cos_d) = distance.sin_cos();
    let (sin_pa, cos_pa) = pa.sin_cos();
    let sin_tip = (sin_lat * cos_d + cos_lat * sin_d * cos_pa).clamp(-1., 1.);
    let delta_lon = (sin_pa * sin_d * cos_lat).atan2(cos_d - sin_lat * sin_tip);
    [lon + delta_lon, sin_tip.asin()]
}

fn separation([lon, lat]: [f64; 2], [tip_lon, tip_lat]: [f64; 2]) -> f64 {
    let hav = |angle: f64| (0.5 * angle).sin().powi(2);
    let distance = hav(tip_lat - lat) + lat.cos() * tip_lat.cos() * hav(tip_lon - lon);
    2. * distance.clamp(0., 1.).sqrt().asin()
}

#[cfg(test)]
mod tests {
    use casa_coordinates::{DirectionCoordinate, Projection, ProjectionType};
    use casa_core::measures::direction::DirectionRef;
    use casa_core::quanta::Quantity;
    use ndarray::arr2;

    use super::super::estimates::Estimate;
    use super::separation;

    #[test]
    fn rectangular_pixels_preserve_world_major_minor_without_90deg_swap() {
        let arcsec = std::f64::consts::PI / 648_000.0;
        let dir = DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::new(ProjectionType::SIN),
            [0.0, 0.0],
            [-arcsec, 4.0 * arcsec],
            [16.0, 16.0],
        );
        let est = Estimate {
            peak: 5.0,
            center: [16.0, 16.0],
            major: Quantity::new(8.0, "arcsec").unwrap(),
            minor: Quantity::new(6.0, "arcsec").unwrap(),
            angle: Quantity::new(0.0, "deg").unwrap(),
            fixed: [false; 6],
        };
        let p = est.parameters(&dir, [0.0, 0.0], [1.0, 1.0], false).unwrap();
        // Major=8" along 4"/pix Y -> 2 px; minor=6" along 1"/pix X -> 6 px (ratio=3).
        assert!((p[3] - 2.0).abs() < 1e-4, "major_px={}", p[3]);
        assert!((p[3] * p[4] - 6.0).abs() < 1e-4, "minor_px={}", p[3] * p[4]);
        assert!(p[5].abs() < 1e-4, "pa={}", p[5]);
    }

    #[test]
    fn rotated_rectangular_wcs_uses_orthogonal_minor_axis_direction() {
        let arcsec = std::f64::consts::PI / 648_000.0;
        let theta = 35.0_f64.to_radians();
        let (s, c) = theta.sin_cos();
        let dir = DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::new(ProjectionType::SIN),
            [0.0, 0.0],
            [-arcsec, 4.0 * arcsec],
            [16.0, 16.0],
        )
        .with_pc_matrix(arr2(&[[c, -s], [s, c]]));
        let est = Estimate {
            peak: 5.0,
            center: [16.0, 16.0],
            major: Quantity::new(12.0, "arcsec").unwrap(),
            minor: Quantity::new(6.0, "arcsec").unwrap(),
            angle: Quantity::new(45.0, "deg").unwrap(),
            fixed: [false; 6],
        };
        let p = est.parameters(&dir, [0.0, 0.0], [1.0, 1.0], false).unwrap();
        let center_w = dir.pixel_to_world([16.0, 16.0]).unwrap();
        // Minor tip in pixel space is along (cos(p[5]), sin(p[5])) at half-width 0.5*p[3]*p[4].
        let half_minor = 0.5 * p[3] * p[4];
        let minor_tip = [
            16.0 + half_minor * p[5].cos(),
            16.0 + half_minor * p[5].sin(),
        ];
        let minor_arcsec =
            2.0 * separation(center_w, dir.pixel_to_world(minor_tip).unwrap()) / arcsec;
        assert!(
            (minor_arcsec - 6.0).abs() < 0.05,
            "expected ~6 arcsec along pixel minor axis, got {minor_arcsec}"
        );
    }
}
