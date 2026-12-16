// SPDX-License-Identifier: LGPL-3.0-or-later
//! Place spectra through the observation's POINTING window, in the image frame.

use std::collections::BTreeMap;
use std::f64::consts::{PI, TAU};
use std::sync::Arc;

use crate::RunContext;
use casa_coordinates::{Coordinate, DirectionCoordinate};
use casa_core::measures::MeasuresProvider;
use casa_core::measures::direction::{DirectionRef, MDirection};
use casa_core::measures::epoch::MEpoch;
use casa_core::measures::frame::MeasFrame;
use casa_core::measures::position::MPosition;
use casa_imaging_runtime::{Admitted, Demand, admit};
use casa_imaging_singledish::Pointing;
use casa_observation::{
    AntennaId, AntennaPointing, FieldEphemeris, FieldId, Observation, PointingDirection,
    PointingRequest, VisibilityBatch,
};

use super::{MovingSource, TotalPowerError, failure, geometry};

type ProjectedPointings = (Vec<Option<[f64; 2]>>, Vec<Pointing>);

/// Projected pointing sample in the target direction frame before pixel lookup.
pub(super) struct SampleDirection {
    pub direction_rad: [f64; 2],
    pub time_offset_s: f64,
    pub epoch: MEpoch,
    pub antenna_position: MPosition,
    pub field_ephemeris: Option<Arc<FieldEphemeris>>,
}

/// Visit each row in order, keeping only one converted direction at a time.
#[allow(clippy::too_many_arguments)]
pub(super) fn visit_directions(
    observation: &dyn Observation,
    batch: &VisibilityBatch<'_>,
    out_frame: DirectionRef,
    measures: &Arc<dyn MeasuresProvider>,
    selected_antennas: &[AntennaId],
    selected_fields: &[FieldId],
    context: &RunContext,
    mut visit: impl FnMut(Option<SampleDirection>) -> Result<(), TotalPowerError>,
) -> Result<(), TotalPowerError> {
    let times = batch.time.offsets_s();
    let first_t = *times.first().ok_or_else(|| failure("empty batch"))?;
    let last_t = *times.last().ok_or_else(|| failure("empty batch"))?;
    let antennas: Vec<_> = batch
        .baselines
        .iter()
        .map(|baseline| baseline.antenna1)
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect();
    // Pad slightly beyond the batch span so boundary integrations keep cubic-spline knots.
    let pointing = observation
        .pointing(&PointingRequest {
            partition: batch.partition,
            direction: PointingDirection::Beam,
            antennas,
            times: (first_t - 10.0)..=(last_t + 10.0),
            budget_bytes: 8 << 20,
        })
        .map_err(failure)?;
    // At most 20 doubles per knot during spline construction: time,
    // two angles, spacing, eight coefficients and eight output values.
    // Solving the second axis uses three work vectors before the final
    // segments exist. Charge one more window for the smaller map nodes.
    let knots: usize = pointing
        .antennas
        .values()
        .map(|series| series.times_s().len())
        .sum();
    let _spline_memory = admit(
        &context.host,
        &context.policy,
        &Demand {
            phase: "total-power pointing splines",
            memory: (knots * 20 * size_of::<f64>() + pointing.held_bytes()) as u64,
        },
    )
    .map_err(failure)?;
    let interpolators: BTreeMap<AntennaId, Option<PointingInterpolator>> = pointing
        .antennas
        .iter()
        .map(|(&ant, series)| (ant, PointingInterpolator::from_series(series)))
        .collect();

    for row in 0..batch.samples() {
        if row % 1024 == 0 && context.cancel.is_cancelled() {
            return Err(failure("cancelled while projecting pointings"));
        }
        let sample = batch.sample(row);
        if !sample.baseline.is_auto()
            || (!selected_antennas.is_empty()
                && !selected_antennas.contains(&sample.baseline.antenna1))
            || (!selected_fields.is_empty() && !selected_fields.contains(&sample.field))
        {
            visit(None)?;
            continue;
        }
        let field = &batch.catalogue.fields[sample.field.0 as usize];
        let direction = if !pointing.store_has_pointing {
            Some(field.phase_centre.clone())
        } else if let Some(series) = pointing.antennas.get(&sample.baseline.antenna1) {
            let sample_interval = batch.interval_s(row).unwrap_or(0.0);
            let spline = interpolators
                .get(&sample.baseline.antenna1)
                .and_then(Option::as_ref);
            selected_direction(
                series,
                spline,
                sample.time_offset_s,
                sample_interval,
                pointing.frame,
            )?
        } else {
            None
        };
        let Some(direction) = direction else {
            visit(None)?;
            continue;
        };
        let epoch = batch.time.get(row / batch.samples_per_time());
        let antenna_position = batch.catalogue.antennas[sample.baseline.antenna1.0 as usize]
            .position
            .clone();
        let frame = MeasFrame::new()
            .with_measures(measures.clone())
            .with_epoch(epoch.clone())
            .with_position(antenna_position.clone());
        let converted = direction.convert_to(out_frame, &frame).map_err(failure)?;
        let (lon, lat) = converted.as_angles();
        visit(Some(SampleDirection {
            direction_rad: [lon, lat],
            time_offset_s: sample.time_offset_s,
            epoch,
            antenna_position,
            field_ephemeris: field.ephemeris.clone(),
        }))?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(super) fn pixels(
    observation: &dyn Observation,
    batch: &VisibilityBatch<'_>,
    coordinate: &DirectionCoordinate,
    measures: &Arc<dyn MeasuresProvider>,
    selected_antennas: &[AntennaId],
    selected_fields: &[FieldId],
    moving_source: Option<MovingSource>,
    first_moving_pixel: &mut Option<[f64; 2]>,
    context: &RunContext,
) -> Result<Admitted<ProjectedPointings>, TotalPowerError> {
    let out_frame = coordinate.direction_ref();
    let reservation = admit(
        &context.host,
        &context.policy,
        &Demand {
            phase: "total-power projected samples",
            memory: (batch.samples() * (size_of::<Option<[f64; 2]>>() + size_of::<Pointing>()))
                as u64,
        },
    )
    .map_err(failure)?;
    let mut pixels = Vec::with_capacity(batch.samples());
    let mut sampling = Vec::with_capacity(batch.samples());
    visit_directions(
        observation,
        batch,
        out_frame,
        measures,
        selected_antennas,
        selected_fields,
        context,
        |entry| {
            let Some(sample) = entry else {
                pixels.push(None);
                return Ok(());
            };
            let mut pixel = coordinate
                .to_pixel(&sample.direction_rad)
                .map_err(failure)?;
            if let Some(source) = moving_source {
                let frame = MeasFrame::new()
                    .with_measures(measures.clone())
                    .with_epoch(sample.epoch)
                    .with_position(sample.antenna_position);
                let act_dir = geometry::moving_direction(
                    source,
                    sample.field_ephemeris.as_deref(),
                    &frame,
                    out_frame,
                )?;
                let (act_lon, act_lat) = act_dir.as_angles();
                let act_pixel = coordinate.to_pixel(&[act_lon, act_lat]).map_err(failure)?;
                let orig_pixel = *first_moving_pixel.get_or_insert([act_pixel[0], act_pixel[1]]);
                pixel[0] = pixel[0] + orig_pixel[0] - act_pixel[0];
                pixel[1] = pixel[1] + orig_pixel[1] - act_pixel[1];
            }
            pixels.push(Some([pixel[0], pixel[1]]));
            sampling.push(Pointing {
                time_s: sample.time_offset_s,
                direction_rad: sample.direction_rad,
            });
            Ok(())
        },
    )?;
    Ok(Admitted {
        value: (pixels, sampling),
        reservation,
    })
}

/// Binary-search covering lookup followed by CASA `SDPosInterpolator` spline/linear
/// interpolation when MAIN integrations are finer than POINTING intervals.
fn selected_direction(
    series: &AntennaPointing,
    interpolator: Option<&PointingInterpolator>,
    time: f64,
    interval: f64,
    frame: DirectionRef,
) -> Result<Option<MDirection>, TotalPowerError> {
    let times = series.times_s();
    if times.is_empty() {
        return Ok(None);
    }
    let epsilon = time.abs() * f64::EPSILON;
    let selected = if let Some(intervals) = series.intervals_s() {
        let mut found = None;
        for tolerance in [epsilon, interval / 2.0] {
            let max_reach = 0.5
                * series
                    .intervals_s()
                    .map_or(0.0, |v| v.iter().copied().fold(0.0_f64, f64::max))
                + tolerance;
            let lo = times.partition_point(|knot| *knot < time - max_reach);
            let hi = times.partition_point(|knot| *knot <= time + max_reach);
            if let Some(pos) = (lo..hi).find(|&i| {
                intervals[i] > 0.0 && (times[i] - time).abs() <= intervals[i] / 2.0 + tolerance
            }) {
                found = Some(pos);
                break;
            }
        }
        found
    } else {
        let pos = times.partition_point(|knot| *knot < time);
        let candidates = [pos.checked_sub(1), (pos < times.len()).then_some(pos)];
        candidates
            .into_iter()
            .flatten()
            .min_by(|&a, &b| (times[a] - time).abs().total_cmp(&(times[b] - time).abs()))
            .filter(|&i| (times[i] - time).abs() <= interval / 2.0 + epsilon)
    };
    let Some(index) = selected else {
        return Ok(None);
    };
    let need_interp = series.intervals_s().is_some_and(|v| interval < v[index])
        && (times[index] - time).abs() > epsilon;
    let direction = if need_interp {
        if let Some(interp) = interpolator {
            interp.evaluate(time)
        } else {
            series.direction_at(index, time)
        }
    } else {
        series.direction_at(index, time)
    };
    if direction.iter().any(|v| !v.is_finite()) {
        return Err(failure("nonfinite pointing direction"));
    }
    Ok(Some(MDirection::from_angles(
        direction[0],
        direction[1],
        frame,
    )))
}

struct SplineSegment {
    c: [[f64; 4]; 2],
}

enum PointingInterpolator {
    Spline {
        times: Vec<f64>,
        segments: Vec<SplineSegment>,
    },
    Linear {
        times: Vec<f64>,
        dirs: Vec<[f64; 2]>,
    },
}

impl PointingInterpolator {
    fn from_series(series: &AntennaPointing) -> Option<Self> {
        let raw_times = series.times_s();
        if raw_times.is_empty() {
            return None;
        }
        let mut times: Vec<f64> = Vec::with_capacity(raw_times.len());
        let mut dirs: Vec<[f64; 2]> = Vec::with_capacity(raw_times.len());
        for (i, &t) in raw_times.iter().enumerate() {
            let d = series.direction_at(i, t);
            if !d[0].is_finite() || !d[1].is_finite() {
                continue;
            }
            if let Some(&prev_t) = times.last()
                && (t - prev_t).abs() <= 1.0e-12 * prev_t.abs().max(1.0)
            {
                continue;
            }
            let mut lon = d[0];
            if let Some(prev) = dirs.last() {
                while lon - prev[0] > PI {
                    lon -= TAU;
                }
                while lon - prev[0] < -PI {
                    lon += TAU;
                }
            }
            times.push(t);
            dirs.push([lon, d[1]]);
        }
        if times.len() < 2 {
            return None;
        }
        if times.len() < 4 {
            return Some(Self::Linear { times, dirs });
        }
        let segments = natural_cubic_spline(&times, &dirs);
        Some(Self::Spline { times, segments })
    }

    fn evaluate(&self, time: f64) -> [f64; 2] {
        match self {
            Self::Linear { times, dirs } => {
                let n = times.len();
                let pos = times.partition_point(|&t| t < time);
                let idx = pos.saturating_sub(1).min(n - 2);
                let dt = times[idx + 1] - times[idx];
                let frac = if dt > 0.0 {
                    (time - times[idx]) / dt
                } else {
                    0.0
                };
                [
                    dirs[idx][0] + frac * (dirs[idx + 1][0] - dirs[idx][0]),
                    dirs[idx][1] + frac * (dirs[idx + 1][1] - dirs[idx][1]),
                ]
            }
            Self::Spline { times, segments } => {
                let last = times.len() - 1;
                let first_after = times.partition_point(|&t| t <= time);
                let seg = first_after.saturating_sub(1).min(last - 1);
                let dt = time - times[seg];
                let c = &segments[seg].c;
                [0, 1].map(|axis| {
                    c[axis][0] + dt * (c[axis][1] + dt * (c[axis][2] + dt * c[axis][3]))
                })
            }
        }
    }
}

/// Natural cubic spline matching CASA `SDPosInterpolator::calcSplineCoeff`.
fn natural_cubic_spline(times: &[f64], dirs: &[[f64; 2]]) -> Vec<SplineSegment> {
    let n = times.len();
    let h: Vec<f64> = times.windows(2).map(|w| w[1] - w[0]).collect();
    let solve_axis = |axis: usize| -> Vec<[f64; 4]> {
        let mut a = vec![0.0_f64; n];
        let mut rhs = vec![0.0_f64; n];
        for i in 1..(n - 1) {
            a[i] = 2.0 * (times[i + 1] - times[i - 1]);
            rhs[i] = 6.0
                * ((dirs[i + 1][axis] - dirs[i][axis]) / h[i]
                    - (dirs[i][axis] - dirs[i - 1][axis]) / h[i - 1]);
        }
        for i in 2..(n - 1) {
            let factor = h[i - 1] / a[i - 1];
            a[i] -= factor * h[i - 1];
            rhs[i] -= factor * rhs[i - 1];
        }
        let mut u = vec![0.0_f64; n];
        for i in (1..(n - 1)).rev() {
            u[i] = (rhs[i] - h[i] * u[i + 1]) / a[i];
        }
        (0..(n - 1))
            .map(|i| {
                let dy = dirs[i + 1][axis] - dirs[i][axis];
                [
                    dirs[i][axis],
                    dy / h[i] - h[i] * (2.0 * u[i] + u[i + 1]) / 6.0,
                    u[i] / 2.0,
                    (u[i + 1] - u[i]) / (6.0 * h[i]),
                ]
            })
            .collect()
    };
    let lon_segs = solve_axis(0);
    let lat_segs = solve_axis(1);
    lon_segs
        .into_iter()
        .zip(lat_segs)
        .map(|(lon, lat)| SplineSegment { c: [lon, lat] })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn natural_cubic_spline_reproduces_cubic_and_wraps_longitude() {
        let times: Vec<f64> = (0..=10).map(|i| i as f64).collect();
        // Smooth cubic across the +pi/-pi wrap boundary.
        let dirs: Vec<[f64; 2]> = times
            .iter()
            .map(|&t| {
                let raw_lon = std::f64::consts::PI - 0.05 + 0.01 * t + 0.0002 * (t - 5.0).powi(3);
                let wrapped = raw_lon.rem_euclid(std::f64::consts::TAU);
                let wrapped = if wrapped > std::f64::consts::PI {
                    wrapped - std::f64::consts::TAU
                } else {
                    wrapped
                };
                [wrapped, -0.4 + 0.002 * t]
            })
            .collect();
        let mut unwrapped = dirs.clone();
        for i in 1..unwrapped.len() {
            let prev = unwrapped[i - 1][0];
            while unwrapped[i][0] - prev > std::f64::consts::PI {
                unwrapped[i][0] -= std::f64::consts::TAU;
            }
            while prev - unwrapped[i][0] > std::f64::consts::PI {
                unwrapped[i][0] += std::f64::consts::TAU;
            }
        }
        let segs = natural_cubic_spline(&times, &unwrapped);
        assert_eq!(segs.len(), times.len() - 1);
        for &t in &[1.25_f64, 4.7, 8.3] {
            let seg = times
                .partition_point(|&pt| pt <= t)
                .saturating_sub(1)
                .min(segs.len() - 1);
            let dt = t - times[seg];
            let c = segs[seg].c[0];
            let interp_lon = c[0] + dt * (c[1] + dt * (c[2] + dt * c[3]));
            let true_lon = std::f64::consts::PI - 0.05 + 0.01 * t + 0.0002 * (t - 5.0).powi(3);
            assert!(
                (interp_lon - true_lon).abs() < 2e-4,
                "t={t}: interp={interp_lon}, true={true_lon}"
            );
            let clat = segs[seg].c[1];
            let interp_lat = clat[0] + dt * (clat[1] + dt * (clat[2] + dt * clat[3]));
            let true_lat = -0.4 + 0.002 * t;
            assert!(
                (interp_lat - true_lat).abs() < 1e-12,
                "t={t}: lat={interp_lat}, true={true_lat}"
            );
        }
    }
}
