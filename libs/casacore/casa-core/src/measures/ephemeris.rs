// SPDX-License-Identifier: LGPL-3.0-or-later
//! The direction of a body that moves across the sky, as CASA's imager
//! evaluates a field that follows an ephemeris: the body's geocentric
//! position seen from the observatory (casacore `MeasComet`'s topocentric
//! correction), and a phase centre offset from that direction.
//!
//! The arithmetic follows the evaluation casa-rs's MeasurementSet geometry
//! has always made, statement by statement, so that every route that
//! evaluates an ephemeris gets the same bits.

use super::direction::{DirectionRef, MDirection};
use super::epoch::EpochRef;
use super::error::MeasureError;
use super::frame::MeasFrame;
use super::position::MPosition;

/// The J2000 direction, from `observatory` at `frame`'s epoch, of a body
/// at `geocentric_m` (metres, in `reference`'s axes from the Earth's
/// centre).
///
/// The observatory is placed on the apparent equator at the local apparent
/// sidereal time and its geocentric latitude. When `reference` is already
/// [`DirectionRef::APP`], only the topocentric subtraction `-observer_app /
/// distance` is applied (matching casacore's `MCDirection::doConvert`
/// `R_COMET` rule). For non-`APP` references, the body's position is shifted
/// by `+observer_app`, converted to `APP`, and shifted back by
/// `-observer_app / distance` before converting to `J2000` (matching CASA's
/// `MeasComet` route). A geocentric observatory (`[0, 0, 0]`) has zero
/// parallax. `frame` holds the epoch, `observatory` as its position, and the
/// Measures provider.
///
/// # Errors
///
/// [`MeasureError::ModelError`] for a position whose distance is not
/// positive and finite, a non-finite observatory position, or a degenerate
/// shifted direction; [`MeasureError::MissingFrameData`] for a frame
/// without an epoch; a failed conversion.
pub fn topocentric_j2000(
    geocentric_m: [f64; 3],
    reference: DirectionRef,
    observatory: &MPosition,
    frame: &MeasFrame,
) -> Result<MDirection, MeasureError> {
    let [x, y, z] = geocentric_m;
    let distance = x.hypot(y).hypot(z);
    if !distance.is_finite() || distance <= 0.0 {
        return Err(MeasureError::ModelError {
            model: "ephemeris",
            reason: "the position has no positive finite distance".to_string(),
        });
    }
    let [observer_x, observer_y, observer_z] = observatory.as_itrf();
    let observer_radius = observer_x.hypot(observer_y).hypot(observer_z);
    if !observer_radius.is_finite() {
        return Err(MeasureError::ModelError {
            model: "ephemeris",
            reason: "the observatory position is not finite".to_string(),
        });
    }
    let epoch = frame
        .epoch()
        .ok_or(MeasureError::MissingFrameData { what: "epoch" })?;
    let observer_app = if observer_radius == 0.0 {
        [0.0; 3]
    } else {
        let observer_latitude = (observer_z / observer_radius).clamp(-1.0, 1.0).asin();
        let last_days = epoch.convert_to(EpochRef::LAST, frame)?.value().as_mjd();
        let last = last_days.fract() * 2.0 * std::f64::consts::PI;
        let (sin_last, cos_last) = last.sin_cos();
        let (sin_latitude, cos_latitude) = observer_latitude.sin_cos();
        [
            observer_radius * cos_latitude * cos_last,
            observer_radius * cos_latitude * sin_last,
            observer_radius * sin_latitude,
        ]
    };
    let pre_topocentric_vec = if reference == DirectionRef::APP {
        geocentric_m
    } else {
        [
            x + observer_app[0],
            y + observer_app[1],
            z + observer_app[2],
        ]
    };
    let pre_topocentric = checked_direction(
        pre_topocentric_vec,
        reference,
        "the pre-topocentric ephemeris direction is degenerate",
    )?;
    let apparent = pre_topocentric.convert_to(DirectionRef::APP, frame)?;
    let apparent_cosines = apparent.cosines();
    checked_direction(
        [
            apparent_cosines[0] - observer_app[0] / distance,
            apparent_cosines[1] - observer_app[1] / distance,
            apparent_cosines[2] - observer_app[2] / distance,
        ],
        DirectionRef::APP,
        "the topocentric ephemeris direction is degenerate",
    )?
    .convert_to(DirectionRef::J2000, frame)
}

fn checked_direction(
    vector: [f64; 3],
    reference: DirectionRef,
    reason: &str,
) -> Result<MDirection, MeasureError> {
    let norm = vector[0].hypot(vector[1]).hypot(vector[2]);
    if !norm.is_finite() || norm <= 0.0 {
        return Err(MeasureError::ModelError {
            model: "ephemeris",
            reason: reason.to_string(),
        });
    }
    Ok(MDirection::from_cosines(vector, reference))
}

/// `direction` offset by `offset_rad` (longitude, latitude) in its own
/// frame, as casacore reads a moving field's `PHASE_DIR`: the latitude
/// offset is added along the meridian, then the longitude offset turns the
/// result about the pole by its true angle.
///
/// # Errors
///
/// [`MeasureError::ModelError`] when the offset direction is not finite.
pub fn offset_true_angle(
    direction: &MDirection,
    offset_rad: [f64; 2],
) -> Result<MDirection, MeasureError> {
    let (longitude, latitude) = direction.as_angles();
    let [longitude_offset, latitude_offset] = offset_rad;
    let (sin_offset, cos_offset) = longitude_offset.sin_cos();
    let shifted_latitude = latitude + latitude_offset;
    let (sin_latitude, cos_latitude) = shifted_latitude.sin_cos();
    let (sin_longitude, cos_longitude) = longitude.sin_cos();
    let x = cos_offset * cos_latitude * cos_longitude - sin_offset * sin_longitude;
    let y = cos_offset * cos_latitude * sin_longitude + sin_offset * cos_longitude;
    let z = cos_offset * sin_latitude;
    if [x, y, z].iter().any(|value| !value.is_finite()) {
        return Err(MeasureError::ModelError {
            model: "ephemeris",
            reason: "a moving field's phase-centre offset is not finite".to_string(),
        });
    }
    Ok(MDirection::from_angles(
        y.atan2(x).rem_euclid(std::f64::consts::TAU),
        z.atan2(x.hypot(y)),
        direction.refer(),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::measures::epoch::MEpoch;
    use crate::measures::provider::test_measures;

    fn test_frame(observatory: &MPosition) -> MeasFrame {
        MeasFrame::new()
            .with_measures(test_measures())
            .with_epoch(MEpoch::from_mjd(59_000.25, EpochRef::UTC))
            .with_position(observatory.clone())
    }

    fn separation_rad(a: [f64; 3], b: [f64; 3]) -> f64 {
        let cross = [
            a[1] * b[2] - a[2] * b[1],
            a[2] * b[0] - a[0] * b[2],
            a[0] * b[1] - a[1] * b[0],
        ];
        let dot = a[0] * b[0] + a[1] * b[1] + a[2] * b[2];
        cross[0].hypot(cross[1]).hypot(cross[2]).atan2(dot)
    }

    #[test]
    fn topocentric_j2000_handles_geocentric_observer_and_rejects_invalid_inputs() {
        const AU_M: f64 = 149_597_870_700.0;
        let geocentre = MPosition::new_itrf(0.0, 0.0, 0.0);
        let frame = test_frame(&geocentre);
        let body = [AU_M * 0.6, AU_M * 0.8, 0.0];

        let dir = topocentric_j2000(body, DirectionRef::J2000, &geocentre, &frame).unwrap();
        assert!(dir.cosines().iter().all(|v| v.is_finite()));
        let expected = MDirection::from_cosines(body, DirectionRef::J2000)
            .convert_to(DirectionRef::APP, &frame)
            .unwrap()
            .convert_to(DirectionRef::J2000, &frame)
            .unwrap();
        assert!(separation_rad(dir.cosines(), expected.cosines()) < 1e-14);

        // Zero or non-finite body distance and non-finite observatory are rejected.
        for bad_body in [
            [0.0, 0.0, 0.0],
            [f64::NAN, 1.0, 0.0],
            [f64::INFINITY, 0.0, 0.0],
        ] {
            assert!(matches!(
                topocentric_j2000(bad_body, DirectionRef::J2000, &geocentre, &frame),
                Err(MeasureError::ModelError {
                    model: "ephemeris",
                    ..
                })
            ));
        }
        let bad_obs = MPosition::new_itrf(f64::NAN, 0.0, 0.0);
        assert!(matches!(
            topocentric_j2000(body, DirectionRef::J2000, &bad_obs, &frame),
            Err(MeasureError::ModelError {
                model: "ephemeris",
                ..
            })
        ));
        // Missing epoch fails cleanly.
        assert!(matches!(
            topocentric_j2000(body, DirectionRef::J2000, &geocentre, &MeasFrame::new()),
            Err(MeasureError::MissingFrameData { what: "epoch" })
        ));
    }

    #[test]
    fn topocentric_j2000_applies_physical_parallax_for_app_ephemerides() {
        // Moon-like distance (~384,400 km) so topocentric parallax is ~1 degree
        // (6371 / 384400 ≈ 0.0166 rad) when the body is near the horizon.
        const MOON_M: f64 = 384_400_000.0;
        let vla = MPosition::new_itrf(-1_601_185.365, -5_041_977.547, 3_554_875.870);
        let frame = test_frame(&vla);
        let geocentre = MPosition::new_itrf(0.0, 0.0, 0.0);
        let geo_frame = test_frame(&geocentre);

        // Place body 90 degrees from the observer's meridian on the apparent equator.
        let last = frame
            .epoch()
            .unwrap()
            .convert_to(EpochRef::LAST, &frame)
            .unwrap()
            .value()
            .as_mjd()
            .fract()
            * std::f64::consts::TAU;
        let body_app = [
            MOON_M * (last + std::f64::consts::FRAC_PI_2).cos(),
            MOON_M * (last + std::f64::consts::FRAC_PI_2).sin(),
            0.0,
        ];
        let geo = topocentric_j2000(body_app, DirectionRef::APP, &geocentre, &geo_frame).unwrap();
        let topo = topocentric_j2000(body_app, DirectionRef::APP, &vla, &frame).unwrap();
        let parallax = separation_rad(geo.cosines(), topo.cosines());
        let obs_radius = (-1_601_185.365_f64)
            .hypot(-5_041_977.547)
            .hypot(3_554_875.870);
        let expected_parallax = (obs_radius / MOON_M).atan();
        assert!(
            (parallax - expected_parallax).abs() < 2.0e-4,
            "APP parallax={parallax} expected≈{expected_parallax}"
        );
    }

    #[test]
    fn offset_true_angle_scales_longitude_by_cosine_of_latitude_and_rejects_non_finite() {
        let mid_lat =
            MDirection::from_angles(1.2, std::f64::consts::FRAC_PI_3, DirectionRef::J2000);
        let shifted = offset_true_angle(&mid_lat, [1.0e-3, -2.0e-3]).unwrap();
        assert_eq!(shifted.refer(), DirectionRef::J2000);
        let (ra, dec) = shifted.as_angles();
        // At dec = 60 deg, cos(dec) = 0.5, so true-angle d_lon = 1e-3 produces
        // d_RA ≈ d_lon / cos(dec) ≈ 2e-3 rad.
        assert!((ra - (1.2 + 2.0e-3)).abs() < 2.0e-5, "ra={ra}");
        assert!(
            (dec - (std::f64::consts::FRAC_PI_3 - 2.0e-3)).abs() < 1.0e-5,
            "dec={dec}"
        );

        // Zero offset is the identity.
        let same = offset_true_angle(&mid_lat, [0.0, 0.0]).unwrap();
        assert!(separation_rad(same.cosines(), mid_lat.cosines()) < 1e-15);

        // Non-finite offset returns ModelError.
        assert!(matches!(
            offset_true_angle(&mid_lat, [f64::NAN, 0.0]),
            Err(MeasureError::ModelError {
                model: "ephemeris",
                ..
            })
        ));
    }
}
