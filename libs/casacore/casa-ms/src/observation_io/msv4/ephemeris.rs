// SPDX-License-Identifier: LGPL-3.0-or-later
//! MSv4 `field_and_source_ephemeris` datasets: the fields of a visibility
//! dataset that follow an ephemeris, and that ephemeris, as XRADIO's
//! converter lays them out (`create_field_and_source_xds.py`,
//! `extract_ephemeris_info`).
//!
//! The body's geocentric samples are `SOURCE_DIRECTION`, `SOURCE_DISTANCE`
//! and `SOURCE_RADIAL_VELOCITY`, in SI units, on their own times
//! (`time_ephemeris`, what XRADIO's `convert_msv2_to_processing_set`
//! writes by default) or interpolated onto the visibility times (`time`).
//! Either way their times are the ephemeris table's `MJD` as Unix seconds
//! labelled UTC, which the boundary reads back as the table's `MJD`
//! ([`FieldEphemeris::times_mjd`]), so that a store converted from an MSv2
//! is evaluated as the MSv2 is.
//!
//! `FIELD_PHASE_CENTER_DIRECTION` is per visibility time: the field's
//! offset from the body (MSv2 `PHASE_DIR`) added to the body's direction,
//! interpolated linearly in angle onto the time, and wrapped as XRADIO
//! wraps angles ([`wrap_to_pi`]). It is a label, not the direction casacore
//! derives (which shifts the body's direction by the offset's true angle),
//! so the reader recovers the offset by subtracting the body's direction
//! again, to the store's rounding, and the writer writes the sum as XRADIO
//! does.

use std::f64::consts::{PI, TAU};
use std::sync::Arc;

use casa_core::measures::radial_velocity::RadialVelocityRef;
use casa_observation::{FieldEntry, FieldEphemeris, FieldId, ObservationError};
use zarrs::array::ArraySubset;

use super::metadata::{
    UNIX_EPOCH_MJD, direction_frame, has_node, invalid, numbers, open_array, require_layout,
    require_units, storage, strings, text, time_reference,
};
use super::read_store::ReadStore;

/// The `type` of a field dataset whose fields follow an ephemeris.
pub(super) const EPHEMERIS_DATASET: &str = "field_and_source_ephemeris";

/// Seconds per day.
pub(super) const SECONDS_PER_DAY: f64 = 86_400.0;

/// How far two recovered offsets of one field may differ, radians. The
/// store holds the offset only within its sum with the body's direction,
/// an angle of up to 2π whose rounding is about 1e-15 rad.
pub(super) const OFFSET_RESOLUTION_RAD: f64 = 1.0e-12;

/// What a `field_and_source_ephemeris` dataset states.
pub(super) struct MovingFields {
    /// The dataset's fields, in the order of their first time.
    pub(super) fields: Vec<MovingField>,
    /// Each visibility time's field: an index into [`Self::fields`].
    pub(super) per_time: Vec<usize>,
    /// The ephemeris every field of the dataset follows (XRADIO writes one
    /// per dataset).
    pub(super) ephemeris: FieldEphemeris,
}

/// One field of a [`MovingFields`].
pub(super) struct MovingField {
    pub(super) name: String,
    /// The source as stored, XRADIO's placeholder included.
    pub(super) source_name: String,
    /// The offset from the body, (longitude, latitude) radians: the first
    /// of its times', which agree to [`OFFSET_RESOLUTION_RAD`].
    pub(super) offset_rad: [f64; 2],
}

/// Read the `field_and_source_ephemeris` dataset at `path`, whose
/// visibility dataset has `times_s` (Unix seconds, UTC) and the fields
/// `per_time` names at them.
///
/// # Errors
///
/// [`ObservationError::InvalidStore`] when a variable is missing or not of
/// the profile's type, dimensions, shape and units, the per-time field
/// names differ from the visibility dataset's, a field names two sources
/// or its offsets from the body differ, or the samples are not an
/// ephemeris ([`FieldEphemeris::new`]); [`ObservationError::Unsupported`]
/// for an ephemeris in another frame than ICRS or J2000, a phase centre in
/// another frame than its ephemeris, or one stated from another observer
/// than the Earth's centre.
pub(super) fn read(
    store: &Arc<ReadStore>,
    path: &str,
    times_s: &[f64],
    per_time: &[String],
) -> Result<MovingFields, ObservationError> {
    let time_ephemeris = format!("{path}/time_ephemeris");
    let (sample_times_s, axis) = if has_node(store, &time_ephemeris)? {
        let (times, attributes) = numbers::<f64>(store, &time_ephemeris)?;
        time_reference(&attributes, "time_ephemeris")?;
        (times, "time_ephemeris")
    } else {
        tracing::warn!(
            "{path}: the ephemeris is interpolated onto the visibility times \
             (ephemeris_interpolate=True): its table's own samples are not in the store, and the \
             body's direction is evaluated from these, which start at the first time and end at \
             the last"
        );
        (times_s.to_vec(), "time")
    };
    let samples = sample_times_s.len();
    let (mut directions, attributes) = series(
        store,
        path,
        "SOURCE_DIRECTION",
        &[axis, "sky_dir_label"],
        &[samples, 2],
        "rad",
    )?;
    let frame = direction_frame(&attributes, "SOURCE_DIRECTION")?;
    let (distances, _) = series(
        store,
        path,
        "SOURCE_DISTANCE",
        &[axis, "sky_dis_label"],
        &[samples, 1],
        "m",
    )?;
    let (velocities, _) = series(
        store,
        path,
        "SOURCE_RADIAL_VELOCITY",
        &[axis],
        &[samples],
        "m/s",
    )?;
    require_geocentric(store, path)?;
    let (mut centres, attributes) = series(
        store,
        path,
        "FIELD_PHASE_CENTER_DIRECTION",
        &["time", "sky_dir_label"],
        &[times_s.len(), 2],
        "rad",
    )?;
    if direction_frame(&attributes, "FIELD_PHASE_CENTER_DIRECTION")? != frame {
        return Err(ObservationError::Unsupported {
            what: "an MSv4 moving phase centre in another frame than its ephemeris",
        });
    }
    // FieldSourceEphemerisXds defaults to RA, Dec when the coordinate
    // is absent. Both series must be in that order before interpolation
    // and subtraction, even when their time grids differ.
    if super::sources::sky_axes(store, path)? == Some([1, 0]) {
        for pair in directions
            .as_chunks_mut::<2>()
            .0
            .iter_mut()
            .chain(centres.as_chunks_mut::<2>().0)
        {
            pair.swap(0, 1);
        }
    }
    let directions: Vec<[f64; 2]> = directions.as_chunks::<2>().0.to_vec();
    let names = strings(store, &format!("{path}/field_name"))?;
    let sources = strings(store, &format!("{path}/source_name"))?;
    if names != per_time || sources.len() != names.len() {
        return Err(invalid(format!(
            "{path}'s field_name and source_name are not the visibility dataset's fields at its \
             times"
        )));
    }
    let bodies = at_times(&sample_times_s, &directions, times_s)
        .ok_or_else(|| invalid(format!("{path}: a time outside SOURCE_DIRECTION's samples")))?;
    let (fields, per_time) = moving_fields(path, &names, &sources, &centres, &bodies)?;
    let name = fields
        .first()
        .map(|field| {
            if super::is_unknown_source(&field.source_name) {
                field.name.clone()
            } else {
                field.source_name.clone()
            }
        })
        .unwrap_or_default();
    if samples < 2 {
        return Err(ObservationError::Unsupported {
            what: "an MSv4 ephemeris of fewer than two samples (as XRADIO interpolates one onto \
                   a dataset of one time)",
        });
    }
    let mut ephemeris = FieldEphemeris::new(
        name,
        sample_times_s
            .iter()
            .map(|seconds| UNIX_EPOCH_MJD + seconds / SECONDS_PER_DAY)
            .collect(),
        directions,
        frame,
        distances,
        (velocities, RadialVelocityRef::GEO),
    )
    .map_err(|error| invalid(format!("{path}: {error}")))?;
    if has_node(store, &format!("{path}/SUB_OBSERVER_DIRECTION"))? {
        let (angles, attrs) = series(
            store,
            path,
            "SUB_OBSERVER_DIRECTION",
            &[axis, "ellipsoid_dir_label"],
            &[samples, 2],
            "rad",
        )?;
        if text(&attrs, "coordinate_system", "SUB_OBSERVER_DIRECTION")? != "planetodetic" {
            return Err(invalid(format!(
                "{path}: expected planetodetic sub-observer angles"
            )));
        }
        ephemeris = ephemeris
            .with_sub_observer_rad(angles.as_chunks::<2>().0.to_vec())
            .map_err(|error| invalid(format!("{path}: {error}")))?;
    }
    Ok(MovingFields {
        fields,
        per_time,
        ephemeris,
    })
}

/// Variable `name` of the dataset at `path`: `float64` of `dimensions` and
/// `shape`, in `units`, with its attributes.
fn series(
    store: &Arc<ReadStore>,
    path: &str,
    name: &str,
    dimensions: &[&str],
    shape: &[usize],
    units: &str,
) -> Result<(Vec<f64>, serde_json::Map<String, serde_json::Value>), ObservationError> {
    let variable = format!("{path}/{name}");
    let mut array = open_array(store, &variable)?;
    require_layout(&array, &variable, "float64", dimensions)?;
    let expected: Vec<u64> = shape.iter().map(|n| *n as u64).collect();
    if array.shape() != expected {
        return Err(invalid(format!(
            "{variable} has shape {:?}, not {expected:?}",
            array.shape()
        )));
    }
    require_units(array.attributes(), units, name)?;
    let values = array
        .retrieve_array_subset_opt(
            &ArraySubset::new_with_shape(expected),
            &super::codec_options(),
        )
        .map_err(storage)?;
    Ok((values, std::mem::take(array.attributes_mut())))
}

/// Refuse an ephemeris stated from anywhere but the Earth's centre: XRADIO
/// converts only geocentric tables (`obsloc` `GEOCENTRIC`), and records
/// that as `OBSERVER_POSITION`'s `coordinate_system`. (Its position is not
/// the geocentre: XRADIO places the table's `GeoLong`, `GeoLat` and
/// `GeoDist` on the WGS84 ellipsoid, the distance as a height.) The schema
/// makes `OBSERVER_POSITION` optional; a dataset without one is read as
/// geocentric, the only kind XRADIO writes.
fn require_geocentric(store: &Arc<ReadStore>, path: &str) -> Result<(), ObservationError> {
    let observer = format!("{path}/OBSERVER_POSITION");
    if !has_node(store, &observer)? {
        return Ok(());
    }
    let array = open_array(store, &observer)?;
    if text(array.attributes(), "coordinate_system", "OBSERVER_POSITION")? == "geocentric" {
        Ok(())
    } else {
        Err(ObservationError::Unsupported {
            what: "an MSv4 ephemeris stated from another observer than the Earth's centre",
        })
    }
}

/// The distinct fields of `names` (each time's field), with their sources
/// and offsets from `bodies` (the body's direction at each time), and each
/// time's field.
fn moving_fields(
    path: &str,
    names: &[String],
    sources: &[String],
    centres: &[f64],
    bodies: &[[f64; 2]],
) -> Result<(Vec<MovingField>, Vec<usize>), ObservationError> {
    let mut fields: Vec<MovingField> = Vec::new();
    let mut per_time = Vec::with_capacity(names.len());
    for (time, name) in names.iter().enumerate() {
        let offset_rad =
            std::array::from_fn(|axis| wrap_to_pi(centres[2 * time + axis] - bodies[time][axis]));
        let index = match fields.iter().position(|field| field.name == *name) {
            Some(index) => {
                let field = &fields[index];
                if field.source_name != sources[time] {
                    return Err(invalid(format!("{path}: field {name} names two sources")));
                }
                if !same_angles(offset_rad, field.offset_rad) {
                    return Err(invalid(format!(
                        "{path}: field {name}'s phase centre is not one offset from \
                         SOURCE_DIRECTION"
                    )));
                }
                index
            }
            None => {
                fields.push(MovingField {
                    name: name.clone(),
                    source_name: sources[time].clone(),
                    offset_rad,
                });
                fields.len() - 1
            }
        };
        per_time.push(index);
    }
    Ok((fields, per_time))
}

/// `values` (at `sample_times`) at each of `times`, interpolated linearly
/// (in angle, for directions) as XRADIO interpolates them (numpy's
/// `interp`), or `None` for a time outside the samples. Times are Unix
/// seconds; one within [`TIME_RESOLUTION_S`] of an end sample is at it, as
/// a sample at a visibility time comes back from its MJD.
pub(super) fn at_times<const N: usize>(
    sample_times: &[f64],
    values: &[[f64; N]],
    times: &[f64],
) -> Option<Vec<[f64; N]>> {
    let last = sample_times.len().checked_sub(1)?;
    let (first_sample, last_sample) = (sample_times[0], sample_times[last]);
    times
        .iter()
        .map(|time| {
            if *time < first_sample - TIME_RESOLUTION_S || *time > last_sample + TIME_RESOLUTION_S {
                return None;
            }
            let time = &time.clamp(first_sample, last_sample);
            let upper = sample_times.partition_point(|sample| sample <= time);
            if upper > last {
                return Some(values[last]);
            }
            let lower = upper - 1;
            let span = sample_times[upper] - sample_times[lower];
            Some(std::array::from_fn(|axis| {
                let slope = (values[upper][axis] - values[lower][axis]) / span;
                slope * (time - sample_times[lower]) + values[lower][axis]
            }))
        })
        .collect()
}

/// An angle wrapped to [-π, π) as XRADIO wraps angles
/// (`coord_math.wrap_to_pi`).
pub(super) fn wrap_to_pi(angle: f64) -> f64 {
    (angle + PI).rem_euclid(TAU) - PI
}

/// How far apart two statements of one time may be, seconds: 1 ms.
/// Converters state a table's `MJD` as Unix seconds by their own
/// arithmetic, which rounds differently, and a time read back as MJD days
/// moves by up to a microsecond.
pub(super) const TIME_RESOLUTION_S: f64 = 1.0e-3;

/// [`TIME_RESOLUTION_S`] in days: how far apart two datasets' samples of
/// one body may be stated and still be one sample.
const SAMPLE_TIME_RESOLUTION_DAYS: f64 = TIME_RESOLUTION_S / SECONDS_PER_DAY;

/// How far two datasets' values of one sample may differ, relative to
/// the larger: their converters' unit conversions round differently, by
/// about 1e-16.
const SAMPLE_RESOLUTION: f64 = 1.0e-12;

/// Time, direction, distance, radial velocity and optional disk centre.
type Sample = (f64, [f64; 2], f64, f64, Option<[f64; 2]>);

/// How far past a time its TDB can be, seconds: 69.184 s since 2017 (TT −
/// TAI 32.184 s, TAI − UTC 37 s), TDB − TT within 2 ms, and room for two
/// more leap seconds. Opening a store takes no leap-second table, so it
/// bounds the TDB rather than computing it.
const TDB_LEAD_S: f64 = 72.0;

/// The most grid points an extension adds, so that opening stays quick. A
/// finer grid, as a union of datasets whose times nearly coincide has,
/// gains one point at the bound instead.
const MOST_EXTRAPOLATED: f64 = 10_000.0;

/// Make `fields` whose ephemerides hold the same samples share one, then
/// extend each ephemeris they follow whose samples cover the last time of
/// every partition one of its fields is in but end less than
/// [`TDB_LEAD_S`] after the latest of them: with the samples' grid points
/// up to that bound ([`trailing_step`]), each on the straight line through
/// the last two ([`FieldEphemeris::extrapolated_to`]), and a warning.
/// Imaging reads a body's direction at each time's TDB, and XRADIO keeps
/// only the samples that bracket a dataset's UTC times; the owner chose
/// extending them over refusing those times (#995). Sharing first extends
/// one body's fields in different datasets together, to the latest of
/// their last times, and the catalogue counts each ephemeris once
/// ([`Catalogue::ephemeris_bytes`](casa_observation::Catalogue::ephemeris_bytes)),
/// as the fields of one MSv2 `EPHEMERIS_ID` share one. `last_times` holds
/// each partition's fields and last time, MJD UTC.
///
/// # Errors
///
/// An extension [`FieldEphemeris`] refuses.
pub(super) fn reach_last_tdb(
    fields: &mut [FieldEntry],
    last_times: &[(Vec<FieldId>, f64)],
) -> Result<(), ObservationError> {
    let mut shared: Vec<Arc<FieldEphemeris>> = Vec::new();
    for ephemeris in fields
        .iter_mut()
        .filter_map(|field| field.ephemeris.as_mut())
    {
        match shared.iter().find(|known| ***known == **ephemeris) {
            Some(known) => *ephemeris = Arc::clone(known),
            None => shared.push(Arc::clone(ephemeris)),
        }
    }
    let mut needed: Vec<(Arc<FieldEphemeris>, f64)> = Vec::new();
    for (ids, last) in last_times {
        for field in ids {
            let Some(ephemeris) = &fields[field.0 as usize].ephemeris else {
                continue;
            };
            match needed
                .iter_mut()
                .find(|(known, _)| Arc::ptr_eq(known, ephemeris))
            {
                Some((_, end)) => *end = end.max(*last),
                None => needed.push((Arc::clone(ephemeris), *last)),
            }
        }
    }
    for (ephemeris, last) in needed {
        let times = ephemeris.times_mjd();
        let end = times[times.len() - 1];
        let tdb = last + TDB_LEAD_S / SECONDS_PER_DAY;
        // `read` refuses a dataset whose own samples do not cover its times,
        // and uniting only adds samples, so the first test is a defence.
        if end < last - SAMPLE_TIME_RESOLUTION_DAYS || end >= tdb {
            continue;
        }
        let step = trailing_step(times);
        let points = ((tdb - end) / step).ceil();
        let at: Vec<f64> = if points > MOST_EXTRAPOLATED {
            vec![tdb]
        } else {
            (1..=points as usize)
                .map(|point| end + point as f64 * step)
                .collect()
        };
        let extended = Arc::new(ephemeris.extrapolated_to(&at).map_err(|error| {
            invalid(format!(
                "extending the ephemeris of {}: {error}",
                ephemeris.name()
            ))
        })?);
        tracing::warn!(
            "the ephemeris of {}: its samples end {:.1} s after the last time, short of its TDB; \
             {} samples extrapolated, to {:.1} s after it, along the line through the last two",
            ephemeris.name(),
            (end - last) * SECONDS_PER_DAY,
            at.len(),
            (at[at.len() - 1] - last) * SECONDS_PER_DAY
        );
        for field in fields.iter_mut() {
            if field
                .ephemeris
                .as_ref()
                .is_some_and(|known| Arc::ptr_eq(known, &ephemeris))
            {
                field.ephemeris = Some(Arc::clone(&extended));
            }
        }
    }
    Ok(())
}

/// The spacing of the trailing run of `times` (MJD days) whose intervals
/// agree to 1 ms, from the run's whole span: a grid continued from it
/// keeps the run's rounding, not the last pair's, which a microsecond off
/// would carry a thousand points out of an MSv2 table's 1 ms tolerance.
fn trailing_step(times: &[f64]) -> f64 {
    let last = times.len() - 1;
    let pair = times[last] - times[last - 1];
    let mut first = last - 1;
    while first > 0
        && ((times[first] - times[first - 1]) - pair).abs() <= SAMPLE_TIME_RESOLUTION_DAYS
    {
        first -= 1;
    }
    (times[last] - times[first]) / (last - first) as f64
}

/// The ephemeris of `known` and `other` together, when they are one
/// body's samples: the same frames, and the same values (to
/// [`SAMPLE_RESOLUTION`]) at every time both hold (to
/// [`SAMPLE_TIME_RESOLUTION_DAYS`]), where `known`'s are kept. Two datasets
/// of one field each hold the samples their own times need; `None` when
/// they disagree.
pub(super) fn union(
    known: &Arc<FieldEphemeris>,
    other: &FieldEphemeris,
) -> Option<Arc<FieldEphemeris>> {
    if **known == *other {
        return Some(Arc::clone(known));
    }
    if known.sub_observer_rad().is_some() != other.sub_observer_rad().is_some()
        || known.frame() != other.frame()
        || known.velocity_frame() != other.velocity_frame()
    {
        return None;
    }
    // Read the two sorted inputs in place. Only the merged sequence
    // needs storage, even when both inputs also carry disk centres.
    let sample = |ephemeris: &FieldEphemeris, index: usize| -> Option<Sample> {
        Some((
            *ephemeris.times_mjd().get(index)?,
            ephemeris.directions_rad()[index],
            ephemeris.distances_m()[index],
            ephemeris.radial_velocities_m_s()[index],
            ephemeris.sub_observer_rad().map(|v| v[index]),
        ))
    };
    let (mut a, mut b) = (0, 0);
    let mut merged = Vec::with_capacity(known.times_mjd().len() + other.times_mjd().len());
    loop {
        let next = match (sample(known, a), sample(other, b)) {
            (Some(mine), Some(theirs))
                if (mine.0 - theirs.0).abs() <= SAMPLE_TIME_RESOLUTION_DAYS =>
            {
                if !same_sample(&mine, &theirs) {
                    return None;
                }
                a += 1;
                b += 1;
                mine
            }
            (Some(mine), Some(theirs)) if mine.0 < theirs.0 => {
                a += 1;
                mine
            }
            (Some(mine), None) => {
                a += 1;
                mine
            }
            (_, Some(theirs)) => {
                b += 1;
                theirs
            }
            (None, None) => break,
        };
        merged.push(next);
    }
    let mut series = FieldEphemeris::new(
        known.name(),
        merged.iter().map(|sample| sample.0).collect(),
        merged.iter().map(|sample| sample.1).collect(),
        known.frame(),
        merged.iter().map(|sample| sample.2).collect(),
        (
            merged.iter().map(|sample| sample.3).collect(),
            known.velocity_frame(),
        ),
    )
    .ok()?;
    if known.sub_observer_rad().is_some() {
        series = series
            .with_sub_observer_rad(
                merged
                    .iter()
                    .map(|sample| sample.4)
                    .collect::<Option<Vec<_>>>()?,
            )
            .ok()?;
    }
    Some(Arc::new(series))
}

/// Whether two samples at one time hold one body's values
/// ([`SAMPLE_RESOLUTION`]; angles to [`OFFSET_RESOLUTION_RAD`]).
fn same_sample(a: &Sample, b: &Sample) -> bool {
    let close = |x: f64, y: f64| (x - y).abs() <= SAMPLE_RESOLUTION * x.abs().max(y.abs());
    a.4.zip(b.4).is_none_or(|(x, y)| same_angles(x, y))
        && same_angles(a.1, b.1)
        && close(a.2, b.2)
        && (close(a.3, b.3) || (a.3 - b.3).abs() <= 1.0e-9)
}

/// Whether the angles `a` and `b` (longitude, latitude) are one, to the
/// store's resolution ([`OFFSET_RESOLUTION_RAD`]), whatever turn each is
/// stated in: a recovered offset is wrapped to [-π, π), and
/// [`MDirection::as_angles`](casa_core::measures::direction::MDirection::as_angles)
/// states a longitude in [0, 2π).
pub(super) fn same_angles(a: [f64; 2], b: [f64; 2]) -> bool {
    (0..2).all(|axis| wrap_to_pi(a[axis] - b[axis]).abs() <= OFFSET_RESOLUTION_RAD)
}

#[cfg(test)]
mod tests {
    use casa_core::measures::direction::DirectionRef;

    use super::*;

    #[test]
    fn angles_wrap_as_xradio_wraps_them() {
        assert_eq!(wrap_to_pi(0.25), 0.25);
        assert!((wrap_to_pi(1.5 * PI) + 0.5 * PI).abs() < 1e-15);
        assert_eq!(wrap_to_pi(-PI), -PI);
        assert!((wrap_to_pi(PI) + PI).abs() < 1e-15);
    }

    #[test]
    fn angles_are_one_whatever_turn_they_are_stated_in() {
        let offset = [-1.0e-5, 2.0e-6];
        assert!(same_angles(offset, [TAU - 1.0e-5, 2.0e-6]));
        assert!(same_angles([-1.0e-17, 0.0], [TAU - 1.0e-17, 0.0]));
        assert!(same_angles([PI - 1.0e-13, 0.0], [-PI + 1.0e-13, 0.0]));
        assert!(!same_angles(offset, [1.0e-5, 2.0e-6]));
    }

    #[test]
    fn directions_interpolate_linearly_in_angle_and_not_beyond_the_samples() {
        let times = [0.0, 10.0, 20.0];
        let directions = [[1.0, 0.5], [2.0, 0.25], [4.0, 0.0]];
        let at = at_times(&times, &directions, &[0.0, 5.0, 10.0, 15.0, 20.0]).expect("inside");
        assert_eq!(
            at,
            vec![
                [1.0, 0.5],
                [1.5, 0.375],
                [2.0, 0.25],
                [3.0, 0.125],
                [4.0, 0.0]
            ]
        );
        assert!(at_times(&times, &directions, &[20.5]).is_none());
        assert!(at_times(&times, &directions, &[-0.5]).is_none());
        // A time a rounding outside an end sample is at it.
        let ends = at_times(&times, &directions, &[-1.0e-7, 20.0 + 1.0e-7]).expect("at the ends");
        assert_eq!(ends, [directions[0], directions[directions.len() - 1]]);
    }

    fn ephemeris(times: &[f64]) -> FieldEphemeris {
        FieldEphemeris::new(
            "body",
            times.to_vec(),
            times.iter().map(|time| [time * 1e-3, 0.1]).collect(),
            DirectionRef::ICRS,
            times.iter().map(|time| 1e8 + time).collect(),
            (times.to_vec(), RadialVelocityRef::GEO),
        )
        .expect("an ephemeris")
    }

    #[test]
    fn disk_samples_unite_only_when_the_overlap_agrees() {
        let disk = |times: &[f64], start: f64| {
            ephemeris(times)
                .with_sub_observer_rad(vec![[start, 0.], [start + 0.1, 0.]])
                .unwrap()
        };
        let first = Arc::new(disk(&[1., 2.], 0.1));
        let merged = union(&first, &disk(&[2., 3.], 0.2)).unwrap();
        assert_eq!(merged.sub_observer_rad().unwrap().len(), 3);
        assert!(union(&first, &disk(&[2., 3.], 0.5)).is_none());
        assert!(union(&first, &ephemeris(&[2., 3.])).is_none());
    }

    #[test]
    fn two_datasets_samples_of_one_body_unite_and_conflicting_ones_do_not() {
        let known = Arc::new(ephemeris(&[1.0, 2.0, 3.0]));
        assert!(Arc::ptr_eq(
            &union(&known, &ephemeris(&[1.0, 2.0, 3.0])).expect("equal"),
            &known
        ));
        let united = union(&known, &ephemeris(&[3.0, 4.0, 6.0])).expect("one body");
        assert_eq!(*united, ephemeris(&[1.0, 2.0, 3.0, 4.0, 6.0]));
        // Another converter's statement of a sample's time, 0.1 ms off, is
        // the same sample.
        let restated = ephemeris(&[3.0, 4.0]);
        let shifted = FieldEphemeris::new(
            "body",
            vec![3.0 + 1.0e-4 / SECONDS_PER_DAY, 4.0],
            restated.directions_rad().to_vec(),
            DirectionRef::ICRS,
            restated.distances_m().to_vec(),
            (
                restated.radial_velocities_m_s().to_vec(),
                RadialVelocityRef::GEO,
            ),
        )
        .expect("an ephemeris");
        let united = union(&known, &shifted).expect("one body");
        assert_eq!(united.times_mjd(), [1.0, 2.0, 3.0, 4.0]);
        let mut moved = ephemeris(&[2.0, 5.0]);
        moved = FieldEphemeris::new(
            "body",
            moved.times_mjd().to_vec(),
            vec![[2.0e-3, 0.2], [5.0e-3, 0.1]],
            DirectionRef::ICRS,
            moved.distances_m().to_vec(),
            (
                moved.radial_velocities_m_s().to_vec(),
                RadialVelocityRef::GEO,
            ),
        )
        .expect("an ephemeris");
        assert!(union(&known, &moved).is_none());
    }

    /// A field following `ephemeris`.
    fn following(name: &str, ephemeris: &Arc<FieldEphemeris>) -> FieldEntry {
        FieldEntry {
            name: name.to_string(),
            phase_centre: casa_core::measures::direction::MDirection::from_angles(
                0.0,
                0.0,
                DirectionRef::ICRS,
            ),
            reference_epoch: None,
            source_name: None,
            source: None,
            code: None,
            delay_centre: None,
            reference_centre: None,
            flagged: None,
            ephemeris: Some(Arc::clone(ephemeris)),
        }
    }

    #[test]
    fn an_ephemeris_short_of_the_latest_last_times_tdb_is_extended_on_its_grid() {
        let day = |seconds: f64| 60_000.0 + seconds / SECONDS_PER_DAY;
        // One-minute samples to 300 s; field A's partition ends at 200 s,
        // B's at 280 s. Only B's needs more: a sample at 360 s, past 352 s.
        let samples: Vec<f64> = (0..=5)
            .map(|minute| day(60.0 * f64::from(minute)))
            .collect();
        let body = Arc::new(ephemeris(&samples));
        let mut fields = vec![following("A", &body), following("B", &body)];
        let last_times = [
            (vec![FieldId(0)], day(200.0)),
            (vec![FieldId(1)], day(280.0)),
        ];
        reach_last_tdb(&mut fields, &last_times).expect("extended");
        let extended = fields[0].ephemeris.as_ref().expect("an ephemeris");
        assert!(Arc::ptr_eq(
            extended,
            fields[1].ephemeris.as_ref().expect("an ephemeris")
        ));
        assert_eq!(extended.extrapolated(), 1);
        let last = extended.times_mjd()[6];
        assert!((last - day(360.0)).abs() * SECONDS_PER_DAY < 1.0e-6);
        // Ten-second samples ending at the last time: each grid point to 72 s
        // past it, eight samples and no gap.
        let samples: Vec<f64> = (0..=3).map(|step| day(10.0 * f64::from(step))).collect();
        let body = Arc::new(ephemeris(&samples));
        let mut fields = vec![following("A", &body)];
        reach_last_tdb(&mut fields, &[(vec![FieldId(0)], day(30.0))]).expect("extended");
        let extended = fields[0].ephemeris.as_ref().expect("an ephemeris");
        assert_eq!(extended.extrapolated(), 8);
        assert!(
            extended
                .times_mjd()
                .windows(2)
                .all(|pair| ((pair[1] - pair[0]) * SECONDS_PER_DAY - 10.0).abs() < 1.0e-6)
        );
        // Equal ephemerides of two fields in different partitions are
        // shared first, so both reach the later one's TDB together.
        let samples: Vec<f64> = (0..=5)
            .map(|minute| day(60.0 * f64::from(minute)))
            .collect();
        let (first, second) = (Arc::new(ephemeris(&samples)), Arc::new(ephemeris(&samples)));
        let mut fields = vec![following("A", &first), following("B", &second)];
        reach_last_tdb(&mut fields, &last_times).expect("extended");
        let shared = fields[0].ephemeris.as_ref().expect("an ephemeris");
        assert!(Arc::ptr_eq(
            shared,
            fields[1].ephemeris.as_ref().expect("an ephemeris")
        ));
        assert_eq!(shared.extrapolated(), 1);
        // A grid too fine to extend point by point gains one point, at the
        // bound.
        let fine: Vec<f64> = (0..10).map(|step| day(1.0e-3 * f64::from(step))).collect();
        let mut fields = vec![following("A", &Arc::new(ephemeris(&fine)))];
        reach_last_tdb(&mut fields, &[(vec![FieldId(0)], fine[9])]).expect("extended");
        let extended = fields[0].ephemeris.as_ref().expect("an ephemeris");
        assert_eq!(extended.extrapolated(), 1);
        assert!(((extended.times_mjd()[10] - fine[9]) * SECONDS_PER_DAY - 72.0).abs() < 1.0e-6);
        // Samples that end before a last time, or reach its TDB, are left.
        for last in [day(40.0), day(30.0 - 72.0)] {
            let mut fields = vec![following("A", &body)];
            reach_last_tdb(&mut fields, &[(vec![FieldId(0)], last)]).expect("left");
            assert!(Arc::ptr_eq(
                fields[0].ephemeris.as_ref().expect("an ephemeris"),
                &body
            ));
        }
    }
}
