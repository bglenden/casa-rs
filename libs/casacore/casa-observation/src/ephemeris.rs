// SPDX-License-Identifier: LGPL-3.0-or-later
//! The ephemeris a field follows: a body's geocentric direction, distance
//! and radial velocity, sampled in time.
//!
//! It is what MSv4's `field_and_source_ephemeris` dataset holds, and what
//! casacore attaches to an MSv2 field (`FIELD/EPHEM<id>_<name>.tab`, named
//! by the field's `EPHEMERIS_ID`). Casacore reads such a field's phase
//! centre ([`crate::FieldEntry::phase_centre`]) as an offset from the
//! body's direction, shifted by its true angle; CASA's imager evaluates
//! that direction from the observatory, its samples interpolated at the
//! time's TDB ([`casa_core::measures::ephemeris`]).

use std::f64::consts::{PI, TAU};
use std::mem::size_of;

use casa_core::measures::direction::DirectionRef;
use casa_core::measures::radial_velocity::RadialVelocityRef;

use crate::ObservationError;

/// A body's geocentric samples, in time order.
///
/// Built only through [`Self::new`], which checks them, so every
/// ephemeris has at least two samples, at strictly increasing finite
/// times, with finite directions and velocities and positive distances.
/// Its last samples may be extrapolated rather than the store's
/// ([`Self::extrapolated_to`], [`Self::extrapolated`]).
#[derive(Clone, Debug, PartialEq)]
pub struct FieldEphemeris {
    name: String,
    times_mjd: Vec<f64>,
    directions_rad: Vec<[f64; 2]>,
    sub_observer_rad: Option<Vec<[f64; 2]>>,
    frame: DirectionRef,
    distances_m: Vec<f64>,
    radial_velocities_m_s: Vec<f64>,
    velocity_frame: RadialVelocityRef,
    extrapolated: usize,
}

/// An ephemeris at one time.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct EphemerisSample {
    /// The body's geocentric position, metres, along the axes of the
    /// ephemeris's frame ([`FieldEphemeris::frame`]).
    pub position_m: [f64; 3],
    /// The body's radial velocity, metres a second, in the ephemeris's
    /// velocity frame ([`FieldEphemeris::velocity_frame`]).
    pub radial_velocity_m_s: f64,
}

impl FieldEphemeris {
    /// The ephemeris of body `name`: at each of `times_mjd` (days, as the
    /// store states them), its geocentric direction (`directions_rad`,
    /// longitude and latitude in `frame`), distance (`distances_m`) and
    /// radial velocity (`radial_velocities_m_s`, in `velocity_frame`).
    ///
    /// # Errors
    ///
    /// [`ObservationError::InvalidRequest`] when the four series differ in
    /// length, hold fewer than two samples, a time is not finite or not
    /// after the one before, a direction or velocity is not finite, a
    /// distance is not positive, or `frame` is neither ICRS nor J2000.
    pub fn new(
        name: impl Into<String>,
        times_mjd: Vec<f64>,
        directions_rad: Vec<[f64; 2]>,
        frame: DirectionRef,
        distances_m: Vec<f64>,
        (radial_velocities_m_s, velocity_frame): (Vec<f64>, RadialVelocityRef),
    ) -> Result<Self, ObservationError> {
        let name = name.into();
        let invalid = |reason: &str| ObservationError::InvalidRequest {
            reason: format!("the ephemeris of {name}: {reason}"),
        };
        let samples = times_mjd.len();
        if directions_rad.len() != samples
            || distances_m.len() != samples
            || radial_velocities_m_s.len() != samples
        {
            return Err(invalid("its series differ in length"));
        }
        if samples < 2 {
            return Err(invalid("it has fewer than two samples"));
        }
        if !matches!(frame, DirectionRef::ICRS | DirectionRef::J2000) {
            return Err(invalid("its directions are neither ICRS nor J2000"));
        }
        for sample in 0..samples {
            let time = times_mjd[sample];
            if !time.is_finite() || (sample > 0 && times_mjd[sample - 1] >= time) {
                return Err(invalid(&format!(
                    "sample {sample}'s time is not finite and after the one before"
                )));
            }
            if directions_rad[sample]
                .iter()
                .any(|angle| !angle.is_finite())
                || !radial_velocities_m_s[sample].is_finite()
                || !(distances_m[sample].is_finite() && distances_m[sample] > 0.0)
            {
                return Err(invalid(&format!(
                    "sample {sample} has no finite direction, velocity and positive distance"
                )));
            }
        }
        Ok(Self {
            name,
            times_mjd,
            directions_rad,
            frame,
            distances_m,
            radial_velocities_m_s,
            velocity_frame,
            extrapolated: 0,
            sub_observer_rad: None,
        })
    }

    /// Attach the apparent planetodetic longitude and latitude of the disk
    /// centre (radians), one pair per ephemeris time.
    ///
    /// # Errors
    ///
    /// Returns an invalid request for a missing, extra or nonfinite pair.
    pub fn with_sub_observer_rad(
        mut self,
        angles: Vec<[f64; 2]>,
    ) -> Result<Self, ObservationError> {
        if angles.len() != self.times_mjd.len()
            || angles.as_flattened().iter().any(|v| !v.is_finite())
        {
            return Err(ObservationError::InvalidRequest {
                reason: format!(
                    "the ephemeris of {} needs one finite sub-observer pair per sample",
                    self.name
                ),
            });
        }
        self.sub_observer_rad = Some(angles);
        Ok(self)
    }

    /// Apparent planetodetic disk centres in radians, when supplied.
    #[must_use]
    pub fn sub_observer_rad(&self) -> Option<&[[f64; 2]]> {
        self.sub_observer_rad.as_deref()
    }

    /// Interpolate a disk centre across the shorter longitude arc.
    #[must_use]
    pub fn sub_observer_at(&self, mjd: f64) -> Option<[f64; 2]> {
        let angles = self.sub_observer_rad()?;
        let i = self.times_mjd.partition_point(|t| *t < mjd);
        if *self.times_mjd.get(i)? == mjd {
            return Some(angles[i]);
        }
        let left = i.checked_sub(1)?;
        let factor = (mjd - self.times_mjd[left]) / (self.times_mjd[i] - self.times_mjd[left]);
        Some(along_angles(angles[left], angles[i], factor))
    }

    /// This ephemeris with a sample more at each of `times_mjd`, after its
    /// last: each series continued along the straight line through its
    /// last two samples, directions in angle, as XRADIO interpolates
    /// between samples (a longitude crossing a turn continues from the last
    /// one's). The samples are not the store's, so [`Self::extrapolated`]
    /// counts them.
    ///
    /// # Errors
    ///
    /// [`ObservationError::InvalidRequest`] when `times_mjd` are not
    /// increasing after the last sample, or the line reaches no positive
    /// distance at one.
    pub fn extrapolated_to(&self, times_mjd: &[f64]) -> Result<Self, ObservationError> {
        let last = self.times_mjd.len() - 1;
        let mut prev = self.times_mjd[last];
        for (offset, &time) in times_mjd.iter().enumerate() {
            if !time.is_finite() || time <= prev {
                return Err(ObservationError::InvalidRequest {
                    reason: format!(
                        "the ephemeris of {}: sample {}'s time is not finite and after the one before",
                        self.name,
                        self.times_mjd.len() + offset
                    ),
                });
            }
            prev = time;
        }
        let span = self.times_mjd[last] - self.times_mjd[last - 1];
        let total = self.times_mjd.len() + times_mjd.len();
        let copy_with_room = |src: &[f64]| {
            let mut out = Vec::with_capacity(total);
            out.extend_from_slice(src);
            out
        };
        let mut times = copy_with_room(&self.times_mjd);
        let mut directions = Vec::with_capacity(total);
        directions.extend_from_slice(&self.directions_rad);
        let mut distances = copy_with_room(&self.distances_m);
        let mut velocities = copy_with_room(&self.radial_velocities_m_s);
        let mut disk = self.sub_observer_rad.as_ref().map(|src| {
            let mut out = Vec::with_capacity(total);
            out.extend_from_slice(src);
            out
        });
        for &time in times_mjd {
            let step = (time - self.times_mjd[last]) / span;
            let along = |series: &[f64]| series[last] + step * (series[last] - series[last - 1]);
            times.push(time);
            directions.push(extrapolate_angles(
                self.directions_rad[last - 1],
                self.directions_rad[last],
                step,
            ));
            if let Some(angles) = &mut disk {
                angles.push(extrapolate_angles(angles[last - 1], angles[last], step));
            }
            distances.push(along(&self.distances_m));
            velocities.push(along(&self.radial_velocities_m_s));
        }
        let mut extended = Self::new(
            self.name.clone(),
            times,
            directions,
            self.frame,
            distances,
            (velocities, self.velocity_frame),
        )?;
        if let Some(angles) = disk {
            extended = extended.with_sub_observer_rad(angles)?;
        }
        extended.extrapolated = self.extrapolated + times_mjd.len();
        Ok(extended)
    }

    /// How many of the last samples are extrapolated
    /// ([`Self::extrapolated_to`]) rather than the store's: none unless a
    /// reader added them.
    #[must_use]
    pub const fn extrapolated(&self) -> usize {
        self.extrapolated
    }

    /// The body's name.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Each sample's time, MJD days as the store states it (MSv2 `MJD`).
    /// Casacore's `MeasComet` reads it on whatever scale its caller
    /// evaluates in: CASA's imager evaluates directions at a time's TDB
    /// and radial velocities at its UTC.
    #[must_use]
    pub fn times_mjd(&self) -> &[f64] {
        &self.times_mjd
    }

    /// Each sample's geocentric (longitude, latitude), radians, in
    /// [`Self::frame`].
    #[must_use]
    pub fn directions_rad(&self) -> &[[f64; 2]] {
        &self.directions_rad
    }

    /// The directions' frame: ICRS or J2000.
    #[must_use]
    pub const fn frame(&self) -> DirectionRef {
        self.frame
    }

    /// Each sample's geocentric distance, metres.
    #[must_use]
    pub fn distances_m(&self) -> &[f64] {
        &self.distances_m
    }

    /// Each sample's radial velocity, metres a second, in
    /// [`Self::velocity_frame`].
    #[must_use]
    pub fn radial_velocities_m_s(&self) -> &[f64] {
        &self.radial_velocities_m_s
    }

    /// The radial velocities' frame: GEO for an ephemeris whose observer is
    /// the Earth's centre, TOPO for one stated from a point away from it
    /// (casacore: `GeoDist` above a metre).
    #[must_use]
    pub const fn velocity_frame(&self) -> RadialVelocityRef {
        self.velocity_frame
    }

    /// The ephemeris at `time_mjd`, or `None` outside its samples: a
    /// sample's own values at its time, else the linear interpolation, in
    /// time, of the Cartesian positions and of the velocities of the
    /// samples either side, as casacore's `MeasComet` interpolates.
    #[must_use]
    pub fn sample(&self, time_mjd: f64) -> Option<EphemerisSample> {
        let last = self.times_mjd.len() - 1;
        if !time_mjd.is_finite() || time_mjd < self.times_mjd[0] || time_mjd > self.times_mjd[last]
        {
            return None;
        }
        let upper = self.times_mjd.partition_point(|time| *time < time_mjd);
        if upper <= last && self.times_mjd[upper] == time_mjd {
            return Some(EphemerisSample {
                position_m: self.position_m(upper),
                radial_velocity_m_s: self.radial_velocities_m_s[upper],
            });
        }
        let lower = upper.saturating_sub(1);
        let factor =
            (time_mjd - self.times_mjd[lower]) / (self.times_mjd[upper] - self.times_mjd[lower]);
        let [before, after] = [lower, upper].map(|sample| self.position_m(sample));
        Some(EphemerisSample {
            position_m: std::array::from_fn(|axis| interpolate(before[axis], after[axis], factor)),
            radial_velocity_m_s: interpolate(
                self.radial_velocities_m_s[lower],
                self.radial_velocities_m_s[upper],
                factor,
            ),
        })
    }

    /// Bytes the ephemeris holds beside itself: its name and samples.
    #[must_use]
    pub fn held_bytes(&self) -> usize {
        self.sub_observer_rad
            .as_ref()
            .map_or(0, |v| v.capacity() * size_of::<[f64; 2]>())
            + self.name.capacity()
            + self.times_mjd.capacity() * size_of::<f64>()
            + self.directions_rad.capacity() * size_of::<[f64; 2]>()
            + self.distances_m.capacity() * size_of::<f64>()
            + self.radial_velocities_m_s.capacity() * size_of::<f64>()
    }

    /// Sample `sample`'s geocentric position, metres.
    fn position_m(&self, sample: usize) -> [f64; 3] {
        let [longitude, latitude] = self.directions_rad[sample];
        let distance = self.distances_m[sample];
        let (sin_longitude, cos_longitude) = longitude.sin_cos();
        let (sin_latitude, cos_latitude) = latitude.sin_cos();
        [
            distance * cos_latitude * cos_longitude,
            distance * cos_latitude * sin_longitude,
            distance * sin_latitude,
        ]
    }
}

fn along_angles([lon0, lat0]: [f64; 2], [lon1, lat1]: [f64; 2], factor: f64) -> [f64; 2] {
    let turn = (lon1 - lon0 + PI).rem_euclid(TAU) - PI;
    [lon1 + (factor - 1.0) * turn, lat0 + factor * (lat1 - lat0)]
}

fn extrapolate_angles([lon0, lat0]: [f64; 2], [lon1, lat1]: [f64; 2], step: f64) -> [f64; 2] {
    let turn = (lon1 - lon0 + PI).rem_euclid(TAU) - PI;
    [lon1 + step * turn, lat1 + step * (lat1 - lat0)]
}

fn interpolate(before: f64, after: f64, factor: f64) -> f64 {
    before + factor * (after - before)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ephemeris() -> FieldEphemeris {
        FieldEphemeris::new(
            "Moon",
            vec![60_000.0, 60_000.5, 60_001.0],
            vec![[0.1, 0.2], [0.2, 0.25], [0.3, 0.2]],
            DirectionRef::ICRS,
            vec![3.8e8, 3.9e8, 4.0e8],
            (vec![10.0, 20.0, 40.0], RadialVelocityRef::GEO),
        )
        .expect("an ephemeris")
    }

    #[test]
    fn a_sample_time_gives_its_own_values_and_a_time_between_interpolates() {
        let ephemeris = ephemeris();
        let own = ephemeris.sample(60_000.5).expect("inside");
        assert_eq!(own.radial_velocity_m_s, 20.0);
        assert_eq!(own.position_m, ephemeris.position_m(1));
        let between = ephemeris.sample(60_000.75).expect("inside");
        assert_eq!(between.radial_velocity_m_s, 30.0);
        let [before, after] = [ephemeris.position_m(1), ephemeris.position_m(2)];
        for axis in 0..3 {
            assert_eq!(
                between.position_m[axis],
                before[axis] + 0.5 * (after[axis] - before[axis])
            );
        }
        assert!(ephemeris.sample(59_999.9).is_none());
        assert!(ephemeris.sample(60_001.1).is_none());
        assert!(ephemeris.sample(f64::NAN).is_none());
    }

    #[test]
    fn an_extrapolated_sample_continues_the_last_two_along_a_line() {
        let ephemeris = ephemeris();
        assert_eq!(ephemeris.extrapolated(), 0);
        let extended = ephemeris
            .extrapolated_to(&[60_001.25, 60_001.5])
            .expect("after the last");
        assert_eq!(extended.extrapolated(), 2);
        assert_eq!(
            extended.times_mjd(),
            [60_000.0, 60_000.5, 60_001.0, 60_001.25, 60_001.5]
        );
        let close = |a: f64, b: f64| assert!((a - b).abs() < 1.0e-12, "{a} and {b}");
        close(extended.directions_rad()[3][0], 0.35);
        close(extended.directions_rad()[3][1], 0.175);
        close(extended.distances_m()[3], 4.05e8);
        close(extended.radial_velocities_m_s()[3], 50.0);
        close(extended.directions_rad()[4][0], 0.4);
        close(extended.radial_velocities_m_s()[4], 60.0);
        // Longitude continues from the last across a turn, not back around.
        let across = FieldEphemeris::new(
            "Moon",
            vec![60_000.0, 60_000.5],
            vec![[TAU - 0.1, 0.0], [0.0, 0.0]],
            DirectionRef::ICRS,
            vec![3.8e8; 2],
            (vec![0.0; 2], RadialVelocityRef::GEO),
        )
        .expect("an ephemeris")
        .extrapolated_to(&[60_001.0])
        .expect("after the last");
        close(across.directions_rad()[2][0], 0.1);
        assert!(ephemeris.extrapolated_to(&[60_000.75]).is_err());
        assert!(ephemeris.extrapolated_to(&[60_001.5, 60_001.25]).is_err());
    }

    #[test]
    fn construction_refuses_samples_it_could_not_interpolate() {
        let refused = |times: Vec<f64>, distances: Vec<f64>, frame: DirectionRef| {
            let samples = times.len();
            FieldEphemeris::new(
                "body",
                times,
                vec![[0.0, 0.0]; samples],
                frame,
                distances,
                (vec![0.0; samples], RadialVelocityRef::GEO),
            )
            .is_err()
        };
        assert!(refused(vec![1.0], vec![1.0], DirectionRef::ICRS));
        assert!(refused(vec![2.0, 1.0], vec![1.0, 1.0], DirectionRef::ICRS));
        assert!(refused(vec![1.0, 1.0], vec![1.0, 1.0], DirectionRef::ICRS));
        assert!(refused(vec![1.0, 2.0], vec![1.0, 0.0], DirectionRef::ICRS));
        assert!(refused(vec![1.0, 2.0], vec![1.0, 1.0], DirectionRef::APP));
        assert!(!refused(
            vec![1.0, 2.0],
            vec![1.0, 1.0],
            DirectionRef::J2000
        ));
    }
    #[test]
    fn disk_angles_follow_the_short_arc_and_the_sample_budget() {
        let base = ephemeris();
        assert!(base.sub_observer_rad().is_none());
        assert!(
            base.clone()
                .with_sub_observer_rad(vec![[0.; 2]; 2])
                .is_err()
        );
        assert!(
            base.clone()
                .with_sub_observer_rad(vec![[f64::NAN; 2]; 3])
                .is_err()
        );
        let disk = base
            .clone()
            .with_sub_observer_rad(vec![[6.0, 0.1], [TAU - 0.1, 0.2], [0.1, 0.3]])
            .unwrap();
        assert_eq!(
            disk.held_bytes() - base.held_bytes(),
            3 * size_of::<[f64; 2]>()
        );
        assert!(disk.sub_observer_at(60000.75).unwrap()[0].abs() < 1e-12);
        let extended = disk.extrapolated_to(&[60001.5]).unwrap();
        assert!((extended.sub_observer_rad().unwrap()[3][0] - 0.3).abs() < 1e-12);
        assert!(extended.sub_observer_at(60002.0).is_none());
        assert!(extended.sub_observer_at(59999.0).is_none());
        assert!(extended.sub_observer_at(f64::NAN).is_none());
        assert!(extended.sub_observer_at(f64::INFINITY).is_none());
        assert!(extended.sub_observer_at(f64::NEG_INFINITY).is_none());
        assert_eq!(extended.sub_observer_at(60000.0), Some([6.0, 0.1]));
        assert_eq!(
            extended.sub_observer_at(60001.5),
            extended.sub_observer_rad().map(|angles| angles[3])
        );
    }

    #[test]
    fn extrapolated_to_prevalidates_and_keeps_exact_capacity() {
        let base = ephemeris();
        assert!(base.extrapolated_to(&[60_001.0]).is_err());
        assert!(base.extrapolated_to(&[f64::NAN]).is_err());
        assert!(base.extrapolated_to(&[f64::INFINITY]).is_err());
        let same = base.extrapolated_to(&[]).expect("empty");
        assert_eq!(same, base);

        let added: Vec<f64> = (1..=10).map(|i| 60_001.0 + i as f64 * 0.5).collect();
        let extended = base.extrapolated_to(&added).expect("extend");
        let expected_bytes =
            extended.name.capacity() + 13 * (3 * size_of::<f64>() + size_of::<[f64; 2]>());
        assert_eq!(
            extended.held_bytes(),
            expected_bytes,
            "extrapolated_to must not retain geometric excess capacity"
        );

        // Decreasing distance that crosses zero must be refused.
        let approaching = FieldEphemeris::new(
            "Comet",
            vec![60_000.0, 60_001.0],
            vec![[0.1, 0.0], [TAU - 0.1, 0.0]],
            DirectionRef::ICRS,
            vec![2.0e8, 1.0e8],
            (vec![-10.0, -10.0], RadialVelocityRef::GEO),
        )
        .expect("approaching")
        .with_sub_observer_rad(vec![[0.1, 0.0], [TAU - 0.1, 0.0]])
        .expect("disk");
        let retrograde = approaching.sub_observer_at(60_000.5).expect("midpoint");
        assert!((retrograde[0] - TAU).abs() < 1e-12);
        assert!(approaching.extrapolated_to(&[60_002.0]).is_err());
    }
}
