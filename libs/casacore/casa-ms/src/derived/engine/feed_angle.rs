// SPDX-License-Identifier: LGPL-3.0-or-later
//! The angle an antenna's mount turns its feed by on the sky
//! ([`MsCalEngine::feed_parallactic_angle`]).

use std::f64::consts::{FRAC_PI_2, PI, TAU};

use casa_core::measures::direction::{DirectionRef, MDirection};

use super::{MPosition, MsCalEngine, ensure_finite_time, ensure_finite_vec3};
use crate::error::MsResult;

/// How an antenna's mount turns its feed, from `ANTENNA::MOUNT` as casacore's
/// `MSDerivedValues::setAntennaMount` reads it: the names in all lower or
/// all upper case, an empty mount as alt-az.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FeedMount {
    /// `ALT-AZ`, `ALT-AZ+ROTATOR` or no mount.
    AltAz,
    /// `EQUATORIAL`: the feed keeps its angle to the sky.
    Equatorial,
    /// `X-Y`.
    XY,
    /// `ALT-AZ+NASMYTH-R`.
    NasmythRight,
    /// `ALT-AZ+NASMYTH-L`.
    NasmythLeft,
    /// `ALT-AZ+BWG-R`, a right-handed beam waveguide.
    BeamWaveguideRight,
    /// `ALT-AZ+BWG-L`.
    BeamWaveguideLeft,
    /// `ORBITING` or a mount casacore does not know; it warns and uses no
    /// rotation.
    Unhandled,
}

impl FeedMount {
    pub(crate) fn parse(mount: &str) -> Self {
        match mount {
            "" | "alt-az" | "ALT-AZ" | "alt-az+rotator" | "ALT-AZ+ROTATOR" => Self::AltAz,
            "equatorial" | "EQUATORIAL" => Self::Equatorial,
            "x-y" | "X-Y" => Self::XY,
            "alt-az+nasmyth-r" | "ALT-AZ+NASMYTH-R" => Self::NasmythRight,
            "alt-az+nasmyth-l" | "ALT-AZ+NASMYTH-L" => Self::NasmythLeft,
            "alt-az+bwg-r" | "ALT-AZ+BWG-R" => Self::BeamWaveguideRight,
            "alt-az+bwg-l" | "ALT-AZ+BWG-L" => Self::BeamWaveguideLeft,
            _ => Self::Unhandled,
        }
    }

    fn rotation(
        self,
        sky: impl FnOnce() -> MsResult<f64>,
        sky_and_azel: impl FnOnce() -> MsResult<(f64, (f64, f64))>,
        hadec: impl FnOnce() -> MsResult<(f64, f64)>,
    ) -> MsResult<f64> {
        Ok(match self {
            Self::AltAz => sky()?,
            Self::NasmythRight => {
                let (chi, (_, elevation)) = sky_and_azel()?;
                chi + elevation
            }
            Self::NasmythLeft => {
                let (chi, (_, elevation)) = sky_and_azel()?;
                chi - elevation
            }
            Self::BeamWaveguideRight => {
                let (chi, (azimuth, elevation)) = sky_and_azel()?;
                chi + elevation - azimuth
            }
            Self::BeamWaveguideLeft => {
                let (chi, (azimuth, elevation)) = sky_and_azel()?;
                chi - (elevation - azimuth)
            }
            Self::XY => {
                let (hour_angle, declination) = hadec()?;
                (-hour_angle.cos()).atan2(-hour_angle.sin() * declination.sin())
            }
            Self::Equatorial | Self::Unhandled => 0.0,
        })
    }
}

impl MsCalEngine {
    /// The angle (radians) the antenna's mount turns its feed by on the sky
    /// at `time_mjd_sec`, towards `field_id`, before its receptor angle: what
    /// CASA's visibility iterator calls the feed parallactic angle
    /// (`VisibilityIteratorImpl2::feed_pa`, from casacore
    /// `MSDerivedValues::parAngle`).
    ///
    /// For an alt-az mount it is the parallactic angle χ. A Nasmyth mount
    /// adds the elevation E (right-handed) or subtracts it (left-handed), and
    /// a beam-waveguide mount adds E − A, A the azimuth (right-handed), or
    /// subtracts it (left-handed). An X-Y mount turns by
    /// atan2(−cos H, −sin H sin δ), H and δ the hour angle and declination.
    /// An equatorial mount, an orbiting one and an unknown one give 0.
    ///
    /// [`Self::parallactic_angle`] is χ for every `ALT-AZ…` mount and 0
    /// otherwise, as casacore's derived MS columns compute it
    /// (`MSCalEngine::getPA`); the two differ for Nasmyth, beam-waveguide and
    /// X-Y mounts and for an empty `MOUNT`.
    ///
    /// # Errors
    ///
    /// An antenna or field index out of range, a non-finite epoch, or a
    /// direction conversion that fails.
    pub fn feed_parallactic_angle(
        &self,
        time_mjd_sec: f64,
        field_id: usize,
        antenna_id: usize,
    ) -> MsResult<f64> {
        ensure_finite_time(time_mjd_sec)?;
        self.field_dir(field_id)?;
        self.feed_mount(antenna_id)?.rotation(
            || self.sky_parallactic_angle(time_mjd_sec, field_id, antenna_id),
            || {
                Ok((
                    self.sky_parallactic_angle(time_mjd_sec, field_id, antenna_id)?,
                    self.azel(time_mjd_sec, field_id, antenna_id)?,
                ))
            },
            || self.hadec(time_mjd_sec, field_id, antenna_id),
        )
    }

    /// The visibility iterator evaluates waveguide mounts with signed azimuths.
    pub fn iterator_feed_parallactic_angle(
        &self,
        time_mjd_sec: f64,
        field_id: usize,
        antenna_id: usize,
    ) -> MsResult<f64> {
        ensure_finite_time(time_mjd_sec)?;
        self.field_dir(field_id)?;
        self.feed_mount(antenna_id)?.rotation(
            || self.sky_parallactic_angle(time_mjd_sec, field_id, antenna_id),
            || {
                Ok((
                    self.sky_parallactic_angle(time_mjd_sec, field_id, antenna_id)?,
                    signed_azimuth(self.azel(time_mjd_sec, field_id, antenna_id)?),
                ))
            },
            || self.hadec(time_mjd_sec, field_id, antenna_id),
        )
    }

    /// CASA's array parallactic angle uses the first antenna's mount at
    /// the array reference position.
    pub fn array_feed_angle_at_position(
        &self,
        time_mjd_sec: f64,
        field_id: usize,
        position: MPosition,
    ) -> MsResult<f64> {
        ensure_finite_time(time_mjd_sec)?;
        ensure_finite_vec3(position.as_itrf(), "position")?;
        self.field_dir(field_id)?;
        self.feed_mount(0)?.rotation(
            || self.parallactic_angle_at_position(time_mjd_sec, field_id, position.clone()),
            || {
                let frame = self.make_frame_with_position(time_mjd_sec, position.clone())?;
                let source = self
                    .direction_at(time_mjd_sec, field_id)?
                    .convert_to(DirectionRef::AZEL, &frame)?;
                let pole = MDirection::from_angles(0.0, FRAC_PI_2, DirectionRef::HADEC)
                    .convert_to(DirectionRef::AZEL, &frame)?;
                Ok((
                    source.position_angle(&pole),
                    signed_azimuth(source.as_angles()),
                ))
            },
            || self.hadec_at_position(time_mjd_sec, field_id, position.clone()),
        )
    }

    fn feed_mount(&self, antenna_id: usize) -> MsResult<FeedMount> {
        self.antenna_feed_mounts
            .get(antenna_id)
            .copied()
            .ok_or_else(|| crate::error::MsError::InvalidIndex {
                index: antenna_id,
                max: self.antenna_feed_mounts.len(),
                context: "antenna_id".to_string(),
            })
    }
}

fn signed_azimuth((azimuth, elevation): (f64, f64)) -> (f64, f64) {
    ((azimuth + PI).rem_euclid(TAU) - PI, elevation)
}

#[cfg(test)]
mod tests {
    use super::*;
    use casa_core::measures::direction::{DirectionRef, MDirection};
    use casa_core::measures::position::MPosition;

    #[test]
    fn mounts_parse_as_casacore_reads_them() {
        for (mount, expected) in [
            ("", FeedMount::AltAz),
            ("ALT-AZ", FeedMount::AltAz),
            ("alt-az", FeedMount::AltAz),
            ("ALT-AZ+ROTATOR", FeedMount::AltAz),
            ("EQUATORIAL", FeedMount::Equatorial),
            ("X-Y", FeedMount::XY),
            ("ALT-AZ+NASMYTH-R", FeedMount::NasmythRight),
            ("alt-az+nasmyth-l", FeedMount::NasmythLeft),
            ("ALT-AZ+BWG-R", FeedMount::BeamWaveguideRight),
            ("alt-az+bwg-l", FeedMount::BeamWaveguideLeft),
            ("ORBITING", FeedMount::Unhandled),
            ("SPACE-HALCA", FeedMount::Unhandled),
            // casacore compares whole names in one case only.
            ("Alt-Az", FeedMount::Unhandled),
        ] {
            assert_eq!(FeedMount::parse(mount), expected, "{mount:?}");
        }
    }

    #[test]
    fn each_mount_turns_the_feed_by_its_casacore_term() {
        // Seven antennas at the VLA, one per mount kind, towards Dec +45°.
        let position = MPosition::new_itrf(-1_601_185.4, -5_041_977.5, 3_554_875.9);
        let mut engine = MsCalEngine::from_parts(
            vec![position.clone(); 7],
            vec![MDirection::from_angles(
                0.3,
                std::f64::consts::FRAC_PI_4,
                DirectionRef::J2000,
            )],
            position,
            casa_test_support::deterministic_measures_provider(),
        );
        engine.antenna_feed_mounts = [
            "ALT-AZ",
            "ALT-AZ+NASMYTH-R",
            "ALT-AZ+NASMYTH-L",
            "ALT-AZ+BWG-R",
            "ALT-AZ+BWG-L",
            "EQUATORIAL",
            "X-Y",
        ]
        .map(FeedMount::parse)
        .into();
        let time = 59_000.5 * 86_400.0;
        let chi = engine.parallactic_angle(time, 0, 0).unwrap();
        let (azimuth, elevation) = engine.azel(time, 0, 0).unwrap();
        let (hour_angle, declination) = engine.hadec(time, 0, 0).unwrap();
        let feed = |antenna| engine.feed_parallactic_angle(time, 0, antenna).unwrap();
        assert_eq!(feed(0), chi);
        assert_eq!(feed(1), chi + elevation);
        assert_eq!(feed(2), chi - elevation);
        assert_eq!(feed(3), chi + elevation - azimuth);
        assert_eq!(feed(4), chi - (elevation - azimuth));
        assert_eq!(feed(5), 0.0);
        assert_eq!(
            feed(6),
            (-hour_angle.cos()).atan2(-hour_angle.sin() * declination.sin())
        );
        // The derived columns' angle ignores the mount's own turn.
        assert_eq!(engine.parallactic_angle(time, 0, 3).unwrap(), chi);
    }

    #[test]
    fn iterator_and_array_feed_angles_use_signed_azimuth_and_validate_bounds() {
        let position = MPosition::new_itrf(-1_601_185.4, -5_041_977.5, 3_554_875.9);
        let mut engine = MsCalEngine::from_parts(
            vec![position.clone(); 4],
            vec![MDirection::from_angles(0.3, 0.5, DirectionRef::J2000)],
            position.clone(),
            casa_test_support::deterministic_measures_provider(),
        );
        engine.antenna_feed_mounts = ["ALT-AZ+BWG-R", "ALT-AZ+BWG-L", "EQUATORIAL", "ORBITING"]
            .map(FeedMount::parse)
            .into();

        // Find a time where azimuth is in (PI, TAU) so signed_azimuth differs by 2*PI.
        let mut time = 59_000.0 * 86_400.0;
        for hour in 0..24 {
            let candidate = (59_000.0 + f64::from(hour) / 24.0) * 86_400.0;
            if engine.azel(candidate, 0, 0).unwrap().0 > PI {
                time = candidate;
                break;
            }
        }
        let (az, _) = engine.azel(time, 0, 0).unwrap();
        assert!(az > PI, "expected western azimuth > PI, got {az}");

        let raw_bwg_r = engine.feed_parallactic_angle(time, 0, 0).unwrap();
        let iter_bwg_r = engine.iterator_feed_parallactic_angle(time, 0, 0).unwrap();
        let arr_bwg_r = engine
            .array_feed_angle_at_position(time, 0, position.clone())
            .unwrap();
        assert!(((iter_bwg_r - raw_bwg_r) - TAU).abs() < 1e-12);
        assert!((arr_bwg_r - iter_bwg_r).abs() < 1e-12);

        // Equatorial and unhandled mounts must still reject OOB field_id and non-finite time.
        for ant in [2, 3] {
            assert!(engine.feed_parallactic_angle(time, 99, ant).is_err());
            assert!(
                engine
                    .iterator_feed_parallactic_angle(time, 99, ant)
                    .is_err()
            );
            assert!(engine.feed_parallactic_angle(f64::NAN, 0, ant).is_err());
            assert!(
                engine
                    .iterator_feed_parallactic_angle(f64::INFINITY, 0, ant)
                    .is_err()
            );
        }
        assert!(
            engine
                .array_feed_angle_at_position(time, 99, position.clone())
                .is_err()
        );
        assert!(
            engine
                .array_feed_angle_at_position(f64::NAN, 0, position)
                .is_err()
        );
        assert!(
            engine
                .array_feed_angle_at_position(time, 0, MPosition::new_itrf(f64::NAN, 0.0, 0.0))
                .is_err()
        );
    }

    #[test]
    fn parallactic_and_xy_angles_are_finite_at_poles_and_zenith() {
        let north_pole = MPosition::new_itrf(0.0, 0.0, 6_356_752.314);
        let south_pole = MPosition::new_itrf(0.0, 0.0, -6_356_752.314);
        let dirs = vec![
            MDirection::from_angles(0.0, FRAC_PI_2, DirectionRef::J2000),
            MDirection::from_angles(0.0, -FRAC_PI_2, DirectionRef::J2000),
            MDirection::from_angles(0.0, 0.0, DirectionRef::J2000),
        ];
        let mut engine = MsCalEngine::from_parts(
            vec![north_pole.clone(), south_pole, north_pole.clone()],
            dirs,
            north_pole,
            casa_test_support::deterministic_measures_provider(),
        );
        engine.antenna_feed_mounts = [FeedMount::AltAz, FeedMount::AltAz, FeedMount::XY].into();
        let time = 51_544.5 * 86_400.0;
        for field in 0..3 {
            for ant in 0..3 {
                let pa = engine.feed_parallactic_angle(time, field, ant).unwrap();
                assert!(pa.is_finite(), "non-finite PA for field={field} ant={ant}");
            }
        }
        // At North Pole observer, equatorial source has PA ≈ 0; at South Pole, |PA| ≈ PI.
        assert!(engine.parallactic_angle(time, 2, 0).unwrap().abs() < 1e-2);
        assert!((engine.parallactic_angle(time, 2, 1).unwrap().abs() - PI).abs() < 1e-2);
    }
}
