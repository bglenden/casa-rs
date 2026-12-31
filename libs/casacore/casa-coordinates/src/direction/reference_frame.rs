// SPDX-License-Identifier: LGPL-3.0-or-later

use casa_core::measures::direction::DirectionRef;

use crate::{CoordinateError, ProjectionType};

use super::DirectionCoordinate;

impl DirectionCoordinate {
    /// Rebuild the projection in a native frame. When supplied, `reference`
    /// gives the adjusted reference angles in radians. Increments and PC
    /// are retained.
    ///
    /// # Errors
    /// Returns an error if the PC matrix cannot be normalized or the
    /// reference angles cannot be represented with the projection's pole.
    pub fn with_reassigned_reference_frame(
        &self,
        frame: DirectionRef,
        reference: Option<[f64; 2]>,
    ) -> Result<Self, CoordinateError> {
        let mut coordinate = Self::new(
            frame,
            self.projection.clone(),
            self.crval,
            self.cdelt,
            self.crpix,
        )
        .with_normalized_pc_matrix(self.pc.clone())?;
        if let Some(mut reference) = reference {
            if !reference[0].is_finite()
                || !reference[1].is_finite()
                || reference[1].abs() > std::f64::consts::FRAC_PI_2
            {
                return Err(CoordinateError::InvalidRecord(
                    "wcs wcsset_error: Ill-conditioned coordinate transformation parameter".into(),
                ));
            }
            if self.projection.projection_type() == ProjectionType::SFL
                && coordinate.cdelt[1] != 0.0
            {
                // Casacore puts an adjusted SFL reference on the equator and
                // shifts the reference pixel to preserve its latitude offset.
                coordinate.crpix[1] -= reference[1] / coordinate.cdelt[1];
                if !coordinate.crpix[1].is_finite() {
                    return Err(CoordinateError::InvalidRecord(
                        "wcs wcsset_error: Ill-conditioned coordinate transformation parameter"
                            .into(),
                    ));
                }
                reference[1] = 0.0;
            }
            coordinate = coordinate.with_reference_value(reference);
            coordinate.validate_native_pole().map_err(|_| {
                CoordinateError::InvalidRecord(
                    "wcs wcsset_error: Ill-conditioned coordinate transformation parameter".into(),
                )
            })?;
        }
        coordinate.latpole = coordinate.native_pole()[1];
        coordinate.removed_axis = self.removed_axis;
        Ok(coordinate)
    }

    /// Rebuild the direction coordinate in a new native reference frame.
    ///
    /// Keep the projection, pixel origin, and angular increments. The new
    /// coordinate starts with an identity PC matrix. The returned angle in
    /// radians describes the old pixel plane's rotation relative to the new
    /// frame, with clockwise positive as in casacore's `convert`.
    ///
    /// # Errors
    /// Returns an error for nonsquare pixels, an unavailable frame conversion,
    /// or an invalid projected offset used to measure the rotation.
    pub fn convert_reference_frame(
        &self,
        frame: DirectionRef,
    ) -> Result<(Self, f64), CoordinateError> {
        // Casacore restores direction records with unit-length PC rows. Their
        // scale belongs in the increments before checking for square pixels.
        let mut old = self
            .clone()
            .with_normalized_pc_matrix(self.pc.clone())?
            .with_conversion_direction_ref(frame);
        let [first, second] = old.cdelt.map(f64::abs);
        if !first.is_finite()
            || !second.is_finite()
            || first == 0.0
            || second == 0.0
            || (first - second).abs() > 2e-10 * first.max(second)
        {
            return Err(CoordinateError::ConversionFailed(
                "Coordinate rotation can only be performed on a coordinate that has square pixels"
                    .into(),
            ));
        }
        let world = old.pixel_to_world(old.crpix)?;
        let mut converted = Self::new(frame, self.projection.clone(), world, old.cdelt, old.crpix);
        // CASA saves the native pole selected by the WCS constructor.
        converted.latpole = converted.native_pole()[1];

        // Measure the new frame's positive latitude direction on the old
        // projection. A one-degree offset toward the equator avoids crossing
        // a pole, and a zero reference pixel avoids cancellation.
        old.crpix = [0.0; 2];
        old.cdelt = old.cdelt.map(|step| 1.0_f64.to_radians().copysign(step));
        let toward_equator: f64 = if world[1] < 0.0 { 1.0 } else { -1.0 };
        let [x, y] = old.world_to_pixel([world[0], world[1] + toward_equator.to_radians()])?;
        let (x, y) = (x * toward_equator, y * toward_equator);
        let length = x.hypot(y);
        if !length.is_finite() || length == 0.0 {
            return Err(CoordinateError::ConversionFailed(
                "Unable to measure the rotation of the converted direction coordinate".into(),
            ));
        }
        // WCSLIB's degree trigonometry gives zero at the negative meridian.
        // Radian roundoff at that meridian must leave the half-turn positive.
        let angle = if y < 0.0 && x.abs() <= 8.0 * f64::EPSILON * length {
            std::f64::consts::PI
        } else if x == 0.0 && y > 0.0 {
            0.0
        } else {
            (-x).atan2(y)
        };
        Ok((converted, angle))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::projection::Projection;
    use ndarray::arr2;

    #[test]
    fn convert_reference_frame_checks_square_pixels_in_radians_not_mixed_units() {
        let arcmin = std::f64::consts::PI / (180.0 * 60.0);
        // Physically square pixels stored in mixed ["deg", "'"] units must succeed.
        let square = DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::new(ProjectionType::SIN),
            [0.2, 0.3],
            [-arcmin, arcmin],
            [0.0, 0.0],
        )
        .with_world_units(["deg", "'"])
        .unwrap();
        assert!(
            square
                .convert_reference_frame(DirectionRef::GALACTIC)
                .is_ok()
        );

        // Physically 60:1 rectangular pixels stored in ["deg", "'"] (both "1.0" in display units) must fail.
        let rect = DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::new(ProjectionType::SIN),
            [0.2, 0.3],
            [-1.0_f64.to_radians(), arcmin],
            [0.0, 0.0],
        )
        .with_world_units(["deg", "'"])
        .unwrap();
        assert!(
            rect.convert_reference_frame(DirectionRef::GALACTIC)
                .is_err()
        );

        // Zero or NaN increments must be rejected.
        let zero = DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::new(ProjectionType::SIN),
            [0.2, 0.3],
            [0.0, 0.0],
            [0.0, 0.0],
        );
        assert!(zero.convert_reference_frame(DirectionRef::J2000).is_err());
        let nan = DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::new(ProjectionType::SIN),
            [0.2, 0.3],
            [f64::NAN, arcmin],
            [0.0, 0.0],
        );
        assert!(nan.convert_reference_frame(DirectionRef::J2000).is_err());
    }

    #[test]
    fn convert_reference_frame_preserves_small_angle_precision_and_half_turn() {
        let theta = 1e-9_f64;
        let (s, c) = theta.sin_cos();
        let coord = DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::new(ProjectionType::SIN),
            [0.0, 0.0],
            [-1e-3, 1e-3],
            [0.0, 0.0],
        )
        .with_pc_matrix(arr2(&[[c, -s], [s, c]]));
        let (_, angle) = coord.convert_reference_frame(DirectionRef::J2000).unwrap();
        assert!(
            (angle.abs() - theta).abs() < 1e-14,
            "small rotation lost precision: got {angle}, expected magnitude {theta}"
        );

        // Negative meridian still yields exact +PI.
        let flipped = DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::new(ProjectionType::SIN),
            [0.0, -30.0_f64.to_radians()],
            [1.0_f64.to_radians(), -1.0_f64.to_radians()],
            [0.0, 0.0],
        );
        let (_, half_turn) = flipped
            .convert_reference_frame(DirectionRef::J2000)
            .unwrap();
        assert_eq!(half_turn, std::f64::consts::PI);
    }

    #[test]
    fn reassigned_reference_frame_rejects_invalid_sfl_latitude_and_keeps_removed_axis() {
        let mut sfl = DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::new(ProjectionType::SFL),
            [0.0, 0.0],
            [-1e-3, 1e-3],
            [0.0, 0.0],
        );
        assert!(
            sfl.with_reassigned_reference_frame(DirectionRef::GALACTIC, Some([0.0, 2.0]))
                .is_err()
        );
        assert!(
            sfl.with_reassigned_reference_frame(DirectionRef::GALACTIC, Some([f64::NAN, 0.0]))
                .is_err()
        );
        sfl.remove_record_axis(0, 5.0, 0.2).unwrap();
        let reassigned = sfl
            .with_reassigned_reference_frame(DirectionRef::ICRS, None)
            .unwrap();
        assert_eq!(reassigned.removed_axis().unwrap().index, 0);
    }

    #[test]
    fn celestial_to_native_folds_latitudes_across_coincident_poles() {
        // F3: WCSLIB 8.4 folds (25 deg, 105 deg) -> (205 deg, 75 deg) when euler_1 == 0 or 180.
        for (pole_deg, over_deg, folded_deg) in
            [(90.0_f64, 105.0_f64, 75.0_f64), (-90.0, -105.0, -75.0)]
        {
            let tan = DirectionCoordinate::new(
                DirectionRef::J2000,
                Projection::new(ProjectionType::TAN),
                [25.0_f64.to_radians(), pole_deg.to_radians()],
                [-1.0_f64.to_radians(), 1.0_f64.to_radians()],
                [10.0, 10.0],
            );
            let p_over = tan
                .world_to_pixel([25.0_f64.to_radians(), over_deg.to_radians()])
                .unwrap();
            let p_fold = tan
                .world_to_pixel([205.0_f64.to_radians(), folded_deg.to_radians()])
                .unwrap();
            assert!((p_over[0] - p_fold[0]).abs() < 1e-10 && (p_over[1] - p_fold[1]).abs() < 1e-10);
        }

        // MER at equatorial reference (euler_1 == 0) must fold 105 deg to 75 deg instead of failing.
        let mer = DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::new(ProjectionType::MER),
            [0.0, 0.0],
            [1.0_f64.to_radians(), 1.0_f64.to_radians()],
            [0.0, 0.0],
        );
        let p_over = mer
            .world_to_pixel([10.0_f64.to_radians(), 105.0_f64.to_radians()])
            .unwrap();
        let p_fold = mer
            .world_to_pixel([190.0_f64.to_radians(), 75.0_f64.to_radians()])
            .unwrap();
        assert!((p_over[0] - p_fold[0]).abs() < 1e-10 && (p_over[1] - p_fold[1]).abs() < 1e-10);
    }

    #[test]
    fn native_pole_fixes_near_pole_ra_bugs_multi_turn_longpole_and_large_trig_angles() {
        // F4: COD(89.9995, 0.0001) at CRVAL=[45, 89.9995], LONPOLE=60 previously had 60 deg RA error.
        let cod = DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::with_parameters(ProjectionType::COD, vec![89.9995, 0.0001]),
            [45.0_f64.to_radians(), 89.9995_f64.to_radians()],
            [-1.0_f64.to_radians(), 1.0_f64.to_radians()],
            [0.0, 0.0],
        )
        .with_wcs_poles(60.0_f64.to_radians(), 0.0)
        .unwrap();
        let at_ref = cod.pixel_to_world([0.0, 0.0]).unwrap();
        assert!(
            (at_ref[0].to_degrees() - 45.0).abs() < 1e-6
                && (at_ref[1].to_degrees() - 89.9995).abs() < 1e-6,
            "COD near-pole CRPIX drifted: {at_ref:?}"
        );

        // F4: CAR at CRVAL=[45, 89.999999999], LONPOLE=0 previously had 180 deg RA error.
        let car_near_pole = DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::new(ProjectionType::CAR),
            [45.0_f64.to_radians(), 89.999_999_999_f64.to_radians()],
            [-1.0_f64.to_radians(), 1.0_f64.to_radians()],
            [0.0, 0.0],
        )
        .with_longpole(0.0);
        let at_pole_ref = car_near_pole.pixel_to_world([0.0, 0.0]).unwrap();
        assert!(
            (at_pole_ref[0].to_degrees() - 45.0).abs() < 1e-6,
            "CAR near-pole CRPIX RA jumped: {}",
            at_pole_ref[0].to_degrees()
        );

        // F4: Negative LONPOLE=-180 at CRVAL=[350, 0] previously returned RA=530 deg at pole.
        let car_neg_lp = DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::new(ProjectionType::CAR),
            [350.0_f64.to_radians(), 0.0],
            [1.0_f64.to_radians(), 1.0_f64.to_radians()],
            [0.0, 0.0],
        )
        .with_longpole(-std::f64::consts::PI);
        let pole_world = car_neg_lp.pixel_to_world([180.0, 90.0]).unwrap();
        assert!(
            (0.0..=360.0).contains(&pole_world[0].to_degrees()),
            "longitude out of [0, 360]: {}",
            pole_world[0].to_degrees()
        );
        assert!((pole_world[0].to_degrees() - 170.0).abs() < 1e-10);

        // F4: Large exact multiples of 90 deg must not saturate i64 cast.
        assert_eq!(
            super::super::wcslib_sin_cos_degrees(360.0 * 1e18),
            (0.0, 1.0)
        );
        assert_eq!(super::super::wcslib_sin_cos_degrees(-90.0), (-1.0, 0.0));
        assert_eq!(super::super::wcslib_sin_cos_degrees(-270.0), (1.0, 0.0));
    }

    #[test]
    fn rank_one_normalized_pc_is_rejected_and_extreme_scale_pc_inverts() {
        // F6: [[1, 3], [7, 21]] normalized leaves det ~ 5.55e-17; must return SingularTransform.
        let singular = DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::new(ProjectionType::SIN),
            [0.0, 0.0],
            [-1e-3, 1e-3],
            [0.0, 0.0],
        )
        .with_normalized_pc_matrix(arr2(&[[1.0, 3.0], [7.0, 21.0]]))
        .unwrap();
        let w = singular.pixel_to_world([1.0, 1.0]).unwrap();
        assert!(matches!(
            singular.world_to_pixel(w),
            Err(CoordinateError::SingularTransform(_))
        ));

        // F6: Extreme-scale invertible PC must not underflow norm_squared or det.
        let tiny_pc = DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::new(ProjectionType::SIN),
            [0.0, 0.0],
            [-1e155, 1e155],
            [0.0, 0.0],
        )
        .with_normalized_pc_matrix(arr2(&[[1e-160, 0.0], [0.0, 1e-160]]))
        .unwrap();
        let w2 = tiny_pc.pixel_to_world([2.0, 3.0]).unwrap();
        let p2 = tiny_pc.world_to_pixel(w2).unwrap();
        assert!((p2[0] - 2.0).abs() < 1e-9 && (p2[1] - 3.0).abs() < 1e-9);

        // F6: Direct un-normalized tiny PC must invert without det underflow.
        let raw_tiny = DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::new(ProjectionType::SIN),
            [0.0, 0.0],
            [-1e155, 1e155],
            [0.0, 0.0],
        )
        .with_pc_matrix(arr2(&[[1e-160, 0.0], [0.0, 1e-160]]));
        let w3 = raw_tiny.pixel_to_world([2.0, 3.0]).unwrap();
        let p3 = raw_tiny.world_to_pixel(w3).unwrap();
        assert!((p3[0] - 2.0).abs() < 1e-9 && (p3[1] - 3.0).abs() < 1e-9);
    }

    #[test]
    fn direction_validation_rejects_non_finite_and_out_of_range_latitudes() {
        // F10: validate_native_pole and with_wcs_poles reject NaN and |lat| > 90 deg.
        let nan_sin = DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::new(ProjectionType::SIN),
            [0.0, f64::NAN],
            [-1e-3, 1e-3],
            [0.0, 0.0],
        );
        assert!(nan_sin.validate_native_pole().is_err());
        assert!(nan_sin.clone().with_wcs_poles(0.0, 0.0).is_err());
        assert!(nan_sin.pixel_to_world([0.0, 0.0]).is_err());

        let over_car = DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::new(ProjectionType::CAR),
            [0.0, 100.0_f64.to_radians()],
            [-1e-3, 1e-3],
            [0.0, 0.0],
        )
        .with_longpole(0.0);
        assert!(over_car.validate_native_pole().is_err());

        // F11: from_record, pixel_to_world, world_to_pixel, convert_world_offset reject NaN/Inf.
        let valid = DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::new(ProjectionType::SIN),
            [0.2, 0.3],
            [-1e-3, 1e-3],
            [0.0, 0.0],
        );
        assert!(valid.pixel_to_world([f64::NAN, 0.0]).is_err());
        assert!(valid.world_to_pixel([f64::INFINITY, 0.0]).is_err());
        let mut offset = [f64::NAN, 0.0];
        assert!(valid.convert_world_offset(&mut offset, true).is_err());
        let mut overflow_offset = [1e300, std::f64::consts::FRAC_PI_2];
        assert!(
            valid
                .convert_world_offset(&mut overflow_offset, true)
                .is_err()
        );

        let mut bad_rec = valid.to_record();
        bad_rec.upsert(
            "crval",
            casa_core::Value::Array(casa_core::ArrayValue::from_f64_vec(vec![f64::NAN, 0.0])),
        );
        assert!(DirectionCoordinate::from_record(&bad_rec).is_err());
    }

    #[test]
    fn casa_999_sentinel_poles_preserve_projection_defaults() {
        // Mirrors n4826_bima.im's on-disk direction0 record where WCSLIB
        // UNDEFINED sentinels (999.0 deg) are stored in longpole/latpole.
        let crval = [3.389_155_97, 0.378_470_28];
        let cdelt = [-4.848_136_81e-6, 4.848_136_81e-6];
        let crpix = [128.0, 128.0];
        let baseline = DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::new(ProjectionType::SIN),
            crval,
            cdelt,
            crpix,
        );
        let mut record = baseline.to_record();
        record.upsert(
            "longpole",
            casa_core::Value::Scalar(casa_core::ScalarValue::Float64(999.0)),
        );
        record.upsert(
            "latpole",
            casa_core::Value::Scalar(casa_core::ScalarValue::Float64(999.0)),
        );

        let restored = DirectionCoordinate::from_record(&record).unwrap();
        assert!((restored.longpole() - std::f64::consts::PI).abs() < 1e-12);
        assert!((restored.latpole() - std::f64::consts::FRAC_PI_2).abs() < 1e-12);
        assert_eq!(
            restored.pixel_to_world([45.0, 45.0]).unwrap(),
            baseline.pixel_to_world([45.0, 45.0]).unwrap()
        );
    }
}
