// SPDX-License-Identifier: LGPL-3.0-or-later
//! The position angle of one direction seen from another, and the
//! parallactic angle.

use super::MeasFrame;
use super::direction::{DirectionRef, MDirection};
use super::error::MeasureError;

impl MDirection {
    /// The position angle of `target` seen from `self`, in radians: from
    /// the direction of `self`'s pole towards increasing longitude, in
    /// `(-π, π]`. Both directions are taken in their own longitude and
    /// latitude, so they should share a frame.
    ///
    /// A parallactic angle is the position angle of the celestial pole seen
    /// from the source, both in the observer's `AZEL`.
    ///
    /// Cf. casacore `MVDirection::positionAngle`.
    #[must_use]
    pub fn position_angle(&self, target: &Self) -> f64 {
        let normalize = |angle: f64| {
            if angle == -std::f64::consts::PI {
                std::f64::consts::PI
            } else if angle == 0.0 {
                0.0
            } else {
                angle
            }
        };
        // Project onto local east and north. Both components carry the same
        // scale, including the origin's length if it is not exactly one.
        let [x, y, z] = self.cosines();
        let [u, v, w] = target.cosines();
        let east = x * v - y * u;
        if east * east > f64::EPSILON {
            let horizontal = x * x + y * y;
            let north = horizontal * w - z * (x * u + y * v);
            return normalize((east * (horizontal + z * z).sqrt()).atan2(north));
        }

        // When the squared east component is below unit-vector precision,
        // keep the spherical result for close pairs, meridians and poles.
        let (origin_lon, origin_lat) = self.as_angles();
        let (target_lon, target_lat) = target.as_angles();
        let delta_lon = target_lon - origin_lon;
        // On a meridian only the sign of the latitude difference matters.
        // Preserve the spherical cancellation for differences within machine epsilon.
        let delta_lat = target_lat - origin_lat;
        if delta_lon == 0.0 && (delta_lat == 0.0 || delta_lat.abs() > f64::EPSILON) {
            return normalize(0.0_f64.atan2(delta_lat));
        }
        let y = delta_lon.sin() * target_lat.cos();
        let x = origin_lat.cos() * target_lat.sin()
            - origin_lat.sin() * target_lat.cos() * delta_lon.cos();
        normalize(y.atan2(x))
    }

    /// The parallactic angle of this direction for the observer `frame`
    /// places (its epoch and position), in radians: the position angle of
    /// the celestial pole seen from the direction, both in the observer's
    /// `AZEL`.
    ///
    /// Cf. C++ `MSCalEngine::getPA`.
    ///
    /// # Errors
    ///
    /// When a conversion to `AZEL` fails (the frame lacks its epoch or
    /// position).
    pub fn parallactic_angle(&self, frame: &MeasFrame) -> Result<f64, MeasureError> {
        let source = self.convert_to(DirectionRef::AZEL, frame)?;
        let pole = Self::from_angles(0.0, std::f64::consts::FRAC_PI_2, DirectionRef::HADEC)
            .convert_to(DirectionRef::AZEL, frame)?;
        Ok(source.position_angle(&pole))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::f64::consts::{FRAC_PI_2, FRAC_PI_4};

    #[test]
    fn position_angle_is_measured_from_north_through_east() {
        let origin = MDirection::from_angles(0.0, 0.0, DirectionRef::J2000);
        let south = MDirection::from_angles(0.0, -0.5, DirectionRef::J2000);
        assert_eq!(origin.position_angle(&south), std::f64::consts::PI);
        assert_eq!(south.position_angle(&origin), 0.0);
        assert_eq!(origin.position_angle(&origin), 0.0);

        for sign in [-1.0, 1.0] {
            let target = MDirection::from_cosines([1.0, sign, 1.0], DirectionRef::J2000);
            assert!((origin.position_angle(&target) - sign * FRAC_PI_4).abs() < 1e-14);
        }

        // Local east and north project the y axis to 1/√2 and −1/√6.
        let origin = MDirection::from_cosines([1.0, 1.0, 1.0], DirectionRef::J2000);
        let target = MDirection::from_cosines([0.0, 1.0, 0.0], DirectionRef::J2000);
        assert!((origin.position_angle(&target) - 120.0_f64.to_radians()).abs() < 1e-14);

        // Both vertical cosines round to one. The two directions remain
        // distinct, with equal east and north components to this precision.
        let lat = FRAC_PI_2 - (1.0_f64 / 3_600_000.0).to_radians();
        let direction = |lon| MDirection::from_angles(lon, lat, DirectionRef::J2000);
        assert!((direction(0.0).position_angle(&direction(FRAC_PI_2)) - FRAC_PI_4).abs() < 1e-14);
    }

    #[test]
    fn position_angle_handles_wrapped_meridian_antipodes_and_poles() {
        use std::f64::consts::{PI, TAU};

        let origin = MDirection::from_angles(0.0, 0.0, DirectionRef::J2000);
        let wrapped_south = MDirection::from_angles(TAU, -0.5, DirectionRef::J2000);
        assert_eq!(origin.position_angle(&wrapped_south), PI);

        // CASA 6.7.7-19 me.posangle: antipodal pairs yield +pi/2; poles yield
        // pi - lon (north pole) and +lon (south pole).
        let antipode_eq = MDirection::from_angles(PI, 0.0, DirectionRef::J2000);
        assert!((origin.position_angle(&antipode_eq) - FRAC_PI_2).abs() < 1e-14);

        let off_origin = MDirection::from_angles(0.0, 0.5, DirectionRef::J2000);
        let off_antipode = MDirection::from_angles(PI, -0.5, DirectionRef::J2000);
        assert!((off_origin.position_angle(&off_antipode) - FRAC_PI_2).abs() < 1e-14);

        let npole = MDirection::from_angles(0.0, FRAC_PI_2, DirectionRef::J2000);
        let spole = MDirection::from_angles(0.0, -FRAC_PI_2, DirectionRef::J2000);
        let target = MDirection::from_angles(0.5, 0.2, DirectionRef::J2000);
        assert!((npole.position_angle(&target) - (PI - 0.5)).abs() < 1e-13);
        assert!((spole.position_angle(&target) - 0.5).abs() < 1e-13);
        let pole_to_pole = npole.position_angle(&spole);
        assert!(pole_to_pole > -PI && pole_to_pole <= PI);
    }
}
