// SPDX-License-Identifier: LGPL-3.0-or-later

use std::f64::consts::{PI, TAU};

use casa_core::measures::direction::{DirectionRef, MDirection};
use casa_tables::{RequiredScalarColumnValues, Table};

use crate::{MsError, MsResult};

use super::super::metadata_field::signed_angles;
use super::super::metadata_measure::{DirectionCell, MetadataDirection};
use super::MsPointing;

const FIRST_BATCH_ROWS: usize = 1 << 15;
const FOLLOWUP_BATCH_ROWS: usize = 1 << 17;

#[derive(Clone, Copy)]
struct Sample {
    row: usize,
    time: f64,
    interval: f64,
}

struct PointingDirection {
    measure: MetadataDirection,
    longitude: f64,
    radians_per_unit: f64,
}

impl PointingDirection {
    fn read(cell: DirectionCell<'_>) -> MsResult<Self> {
        let measure = cell.coefficient(0)?;
        let (longitude, radians_per_unit) = cell.stored_longitude()?;
        Ok(Self {
            measure,
            longitude,
            radians_per_unit,
        })
    }

    fn half_turn(&self) -> f64 {
        let half = PI / self.radians_per_unit;
        // A prefixed sexagesimal unit can lose an integer half turn in the
        // reciprocal (e.g. 648000000 mas). Only use that integer if the
        // degree, arcminute or arcsecond scale reproduces the column factor
        // exactly. Never round the samples or widen the comparison.
        let whole = half.round();
        if whole != half && whole > 0.0 {
            for parts in [1.0, 60.0, 3600.0] {
                let prefix = 180.0 * parts / whole;
                if PI / 180.0 / parts * prefix == self.radians_per_unit {
                    return whole;
                }
            }
        }
        half
    }

    fn crosses_cut(&self, other: &Self, a: f64, b: f64) -> bool {
        let reference = self.measure.direction.refer();
        if a.is_sign_negative() == b.is_sign_negative()
            || self.measure.offset.is_some()
            || other.measure.offset.is_some()
            || reference != other.measure.direction.refer()
            || !DirectionRef::ALL.contains(&reference)
        {
            return false;
        }

        // The direction cosines give the signed branch, but converting a
        // stored half turn (e.g. -172 to +8 degrees) can round it above π.
        // Compare magnitudes in the column's own unit, folding whole turns.
        let half = self.half_turn();
        let magnitude = |longitude: f64| {
            let angle = longitude.abs() % (2.0 * half);
            angle.min(2.0 * half - angle)
        };
        magnitude(self.longitude) + magnitude(other.longitude) > half
    }
}

struct PointingRows<'a>(&'a Table);

struct PointingBatch<'a> {
    rows: &'a [usize],
    antennas: &'a [i32],
    times: &'a [f64],
}

impl PointingBatch<'_> {
    fn other_times(
        &self,
        antenna: i32,
        time: f64,
    ) -> impl DoubleEndedIterator<Item = Option<f64>> + ExactSizeIterator + '_ {
        self.antennas
            .iter()
            .copied()
            .zip(self.times.iter().copied())
            .map(move |(id, other)| (antenna == id && time != other).then_some(other))
    }
}

impl PointingRows<'_> {
    fn visit(
        &self,
        mut rows: impl Iterator<Item = usize>,
        antennas: &[i32],
        mut stop: impl FnMut(i32, Sample, &PointingBatch<'_>, usize) -> MsResult<bool>,
    ) -> MsResult<bool> {
        let mut indices = Vec::with_capacity(FIRST_BATCH_ROWS);
        let mut size = FIRST_BATCH_ROWS;
        loop {
            indices.extend(rows.by_ref().take(size));
            if indices.is_empty() {
                return Ok(false);
            }
            // The storage manager parses its bucket index on each request.
            // A small first read retains short-search latency, and wider
            // contiguous reads amortize that cost for a longer search.
            let values = self.0.required_scalar_columns_owned_for_rows(
                &["ANTENNA_ID", "TIME", "INTERVAL"],
                &indices,
            )?;
            let (
                Some(RequiredScalarColumnValues::Int32(ids)),
                Some(RequiredScalarColumnValues::Float64(times)),
                Some(RequiredScalarColumnValues::Float64(intervals)),
            ) = (
                values.get("ANTENNA_ID"),
                values.get("TIME"),
                values.get("INTERVAL"),
            )
            else {
                return Err(MsError::InvalidInput(
                    "Invalid POINTING scalar columns".into(),
                ));
            };
            let batch = PointingBatch {
                rows: &indices,
                antennas: ids,
                times,
            };
            for (index, (&row, &id)) in indices.iter().zip(ids).enumerate() {
                if antennas.contains(&id) {
                    let sample = Sample {
                        row,
                        time: times[index],
                        interval: intervals[index],
                    };
                    if stop(id, sample, &batch, index)? {
                        return Ok(true);
                    }
                }
            }
            size = FOLLOWUP_BATCH_ROWS;
            indices.clear();
        }
    }

    fn distinct_time(
        &self,
        rows: impl Iterator<Item = usize>,
        antenna: i32,
        time: f64,
    ) -> MsResult<Option<f64>> {
        let mut found = None;
        self.visit(rows, &[antenna], |_, other, _, _| {
            if other.time != time {
                found = Some(other.time);
            }
            Ok(found.is_some())
        })?;
        Ok(found)
    }

    fn zero_interval_half_width(
        &self,
        antenna: i32,
        sample: Sample,
        batch: &PointingBatch<'_>,
        index: usize,
    ) -> MsResult<f64> {
        let times = || batch.other_times(antenna, sample.time);
        let next = match times().skip(index + 1).flatten().next() {
            Some(next) => Some(next),
            None => {
                let start = batch.rows.last().expect("scanning a nonempty batch") + 1;
                self.distinct_time(start..self.0.row_count(), antenna, sample.time)?
            }
        };
        let distinct = match next {
            Some(next) => Some(next),
            None => match times().take(index).rev().flatten().next() {
                Some(previous) => Some(previous),
                None => self.distinct_time((0..batch.rows[0]).rev(), antenna, sample.time)?,
            },
        };
        Ok(distinct.map_or(0.0, |other| (other - sample.time).abs() / 2.0))
    }

    fn lookup(&self, antennas: [i32; 2], time: f64, guess: usize) -> MsResult<[Option<Sample>; 2]> {
        let end = self.0.row_count();
        let guess = guess.min(end);
        let mut samples = [None; 2];
        for segment in [guess..end, 0..guess] {
            let mut zero_intervals = [None::<(f64, f64)>; 2];
            let matched = self.visit(segment, &antennas, |id, sample, batch, position| {
                let index = usize::from(id != antennas[0]);
                if samples[index].is_some() {
                    return Ok(false);
                }
                let cached = &mut zero_intervals[index];
                if cached.is_some_and(|(time, _)| time != sample.time) {
                    *cached = None;
                }
                let half = match (sample.interval, *cached) {
                    (0.0, Some((_, half))) => half,
                    (0.0, None) => {
                        let half = self.zero_interval_half_width(id, sample, batch, position)?;
                        *cached = Some((sample.time, half));
                        half
                    }
                    (interval, _) => interval / 2.0,
                };
                // Preserve casacore's endpoint comparison at large epochs.
                if half <= 0.0 || (sample.time >= time - half && sample.time <= time + half) {
                    samples[index] = Some(sample);
                    if antennas[0] == antennas[1] {
                        samples[1] = Some(sample);
                    }
                }
                Ok(samples.iter().all(Option::is_some))
            })?;
            if matched {
                break;
            }
        }
        Ok(samples)
    }
}

impl MsPointing<'_> {
    /// Read unique `(ANTENNA_ID, TIME, DIRECTION)` samples sorted for PlotMS.
    pub fn plotms_samples(&self, antennas: &[i32]) -> MsResult<Vec<(i32, f64, MDirection)>> {
        let mut samples = Vec::new();
        PointingRows(self.table()).visit(0..self.row_count(), antennas, |id, sample, _, _| {
            if !sample.time.is_finite() {
                return Err(MsError::InvalidInput("Nonfinite POINTING time".into()));
            }
            samples.push((id, sample.time, sample.row));
            Ok(false)
        })?;
        samples.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.total_cmp(&b.1)));
        samples.dedup_by(|a, b| a.0 == b.0 && a.1 == b.1);
        let rows = samples.iter().map(|&(_, _, row)| row).collect::<Vec<_>>();
        let directions = self.read_metadata_directions(&rows, |cell| cell.coefficient(0))?;
        Ok(samples
            .into_iter()
            .zip(directions)
            .map(|((id, time, _), direction)| (id, time, direction.direction))
            .collect())
    }

    /// Read the pointing directions of the antennas associated with one MAIN
    /// row. Start at the requested POINTING row and wrap through the subtable.
    /// Interpolate only when requested and the integration interval is shorter
    /// than the matched POINTING interval. Absolute samples in the same
    /// coordinate frame follow the shorter longitude step across ±π.
    ///
    /// # Errors
    ///
    /// A required column or pointing sample is missing or malformed, or an
    /// adjacent sample is unavailable when interpolation is requested.
    pub fn metadata_baseline_directions(
        &self,
        antennas: [i32; 2],
        time: f64,
        main_interval: f64,
        initial_row: usize,
        interpolate: bool,
    ) -> MsResult<[MetadataDirection; 2]> {
        let rows = PointingRows(self.table());
        let [first, second] = rows.lookup(antennas, time, initial_row)?;
        let require_sample = |antenna, sample: Option<Sample>| {
            sample.ok_or_else(|| {
                MsError::InvalidInput(format!(
                    "No POINTING direction for antenna {antenna} at time {time}"
                ))
            })
        };
        let first_sample = require_sample(antennas[0], first)?;
        let second_sample = require_sample(antennas[1], second)?;
        let selected = [first_sample.row, second_sample.row];
        let autocorrelation = antennas[0] == antennas[1];
        let mut directions = self
            .read_metadata_directions(
                &selected[..if autocorrelation { 1 } else { 2 }],
                PointingDirection::read,
            )?
            .into_iter();
        let direction = |antenna, sample: Sample, mut left: PointingDirection| {
            if !interpolate || main_interval >= sample.interval {
                return Ok(left.measure);
            }
            let after = (sample.row + 1, sample.time + sample.interval);
            let before = (0, sample.time - sample.interval);
            let [preferred, alternate] = if time >= sample.time {
                [after, before]
            } else {
                [before, after]
            };
            let distinct = |(guess, time)| -> MsResult<Option<Sample>> {
                Ok(rows.lookup([antenna; 2], time, guess)?[0]
                    .filter(|other| other.row != sample.row))
            };
            let neighbor = match distinct(preferred)? {
                Some(neighbor) => Some(neighbor),
                None => distinct(alternate)?,
            }
            .ok_or_else(|| {
                MsError::InvalidInput(
                    "Failed to find pointing index to interpolate direction".into(),
                )
            })?;
            if neighbor.time == sample.time {
                return Err(MsError::InvalidInput(
                    "Pointing interpolation needs distinct times".into(),
                ));
            }
            let a = signed_angles(&left.measure.direction);
            let right = self.read_metadata_directions(&[neighbor.row], PointingDirection::read)?;
            let right = &right[0];
            let b = signed_angles(&right.measure.direction);
            let mut longitude_step = b[0] - a[0];
            if left.crosses_cut(right, a[0], b[0]) {
                longitude_step -= TAU.copysign(longitude_step);
            }
            let delta = (time - sample.time) / (neighbor.time - sample.time);
            left.measure.direction = MDirection::from_angles(
                a[0] + longitude_step * delta,
                a[1] + (b[1] - a[1]) * delta,
                left.measure.direction.refer(),
            );
            Ok(left.measure)
        };
        let first = direction(
            antennas[0],
            first_sample,
            directions.next().expect("first requested direction"),
        )?;
        let last = if autocorrelation {
            first.clone()
        } else {
            direction(
                antennas[1],
                second_sample,
                directions.next().expect("second requested direction"),
            )?
        };
        Ok([first, last])
    }

    fn read_metadata_directions<T>(
        &self,
        rows: &[usize],
        decode: impl Fn(DirectionCell<'_>) -> MsResult<T>,
    ) -> MsResult<Vec<T>> {
        let table = self.table();
        let values = table
            .column_accessor("DIRECTION")?
            .array_cells_owned_uncached(rows)?;
        rows.iter()
            .zip(values)
            .map(|(&row, values)| {
                let values = values
                    .ok_or_else(|| MsError::InvalidInput("Missing POINTING direction".into()))?;
                decode(DirectionCell::new(table, "DIRECTION", row, &values)?)
            })
            .collect()
    }
}
