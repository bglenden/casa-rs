// SPDX-License-Identifier: LGPL-3.0-or-later
//! Legacy SDGrid pointing selection and fast-scan interpolation.

use std::collections::BTreeMap;

use casa_core::measures::direction::{DirectionRef, MDirection};
use casa_core::measures::{EpochRef, MEpoch, MeasFrame};

use crate::MsError;
use crate::derived::engine::MsCalEngine;

use super::super::metadata_measure::epoch_reference;
use super::{MsPointing, MsResult, ensure_finite};

#[derive(Clone, Copy)]
struct PointingSample {
    row: usize,
    time: f64,
    interval: f64,
}

#[derive(Default)]
struct AntennaPointings {
    samples: Vec<PointingSample>,
    last: usize,
    curve: Option<PointingCurve>,
}

fn checked_antenna_index(antenna: i32) -> MsResult<usize> {
    usize::try_from(antenna)
        .map_err(|_| MsError::InvalidInput(format!("Negative antenna ID {antenna}")))
}

impl MsPointing<'_> {
    /// Interpolate DIRECTION for map calibration at the requested antenna and
    /// epoch in MAIN seconds. Use finite endpoints outside the sampled range.
    /// CASA uses linear interpolation within three knots of a sampling gap.
    ///
    /// # Errors
    /// A requested antenna has no usable pointing or its frame is invalid.
    pub fn scan_directions(
        &self,
        requests: &[(i32, f64)],
        engine: &MsCalEngine,
    ) -> MsResult<Vec<MDirection>> {
        let Some(&(first_antenna, first_time)) = requests.first() else {
            return Ok(Vec::new());
        };
        let mut antennas = requests
            .iter()
            .map(|&(id, time)| {
                checked_antenna_index(id)?;
                ensure_finite(time, "POINTING request time")?;
                Ok((id, Vec::new()))
            })
            .collect::<MsResult<BTreeMap<_, _>>>()?;
        let mut shared = Vec::new();
        let mut sample_counts = BTreeMap::<_, usize>::new();
        for row in 0..self.row_count() {
            let antenna = self.i32(row, "ANTENNA_ID")?;
            *sample_counts.entry(antenna).or_default() += 1;
            let samples = if antenna == -1 {
                Some(&mut shared)
            } else {
                antennas.get_mut(&antenna)
            };
            if let Some(samples) = samples {
                let raw_time = ensure_finite(self.f64(row, "TIME")?, "POINTING TIME")?;
                let pointing_reference = epoch_reference(self.table(), "TIME", row, 0)?;
                let time = if pointing_reference == EpochRef::UTC {
                    raw_time
                } else {
                    let antenna = if antenna == -1 {
                        first_antenna
                    } else {
                        antenna
                    };
                    let frame =
                        engine.antenna_frame(first_time, checked_antenna_index(antenna)?)?;
                    ensure_finite(
                        utc_seconds(raw_time, pointing_reference, &frame)?,
                        "POINTING UTC TIME",
                    )?
                };
                let interval = ensure_finite(self.f64(row, "INTERVAL")?, "POINTING INTERVAL")?;
                let direction = self.read_direction(row, None)?;
                samples.push((time, interval, direction));
            }
        }
        for samples in antennas.values_mut().filter(|samples| samples.is_empty()) {
            samples.clone_from(&shared);
        }
        let interpolate_spline = sample_counts.values().all(|&count| count >= 4);
        let curves = antennas
            .into_iter()
            .map(|(antenna, mut samples)| {
                samples.sort_by(|left, right| left.0.total_cmp(&right.0));
                samples.dedup_by(|left, right| left.0 == right.0);
                let knots = samples
                    .iter()
                    .map(|(time, _, dir)| {
                        let (lon, lat) = dir.as_angles();
                        // casacore presents the signed longitude to the spline.
                        let lon = (lon + std::f64::consts::PI).rem_euclid(std::f64::consts::TAU)
                            - std::f64::consts::PI;
                        (*time, [lon, lat])
                    })
                    .collect();
                let curve = PointingCurve::new(knots);
                let mut linear = vec![!interpolate_spline; samples.len()];
                if samples.len() >= 7 {
                    let rounded = |seconds: f64| (seconds * 10_000.).round();
                    for (index, pair) in samples.windows(2).enumerate() {
                        if rounded(pair[1].0 - pair[0].0) > rounded(pair[1].1) {
                            let low = (index + 1).saturating_sub(3);
                            let high = (index + 5).min(samples.len());
                            linear[low..high].fill(true);
                        }
                    }
                }
                (antenna, (samples, curve, linear))
            })
            .collect::<BTreeMap<_, _>>();
        requests
            .iter()
            .map(|&(antenna, time)| {
                let (samples, curve, linear) = &curves[&antenna];
                let frame = engine.antenna_frame(time, checked_antenna_index(antenna)?)?;
                let time = ensure_finite(
                    utc_seconds(time, engine.time_reference(), &frame)?,
                    "UTC time",
                )?;
                let index = samples.partition_point(|&(epoch, _, _)| epoch < time);
                let direction = if let Some((_, _, direction)) = samples
                    .get(index)
                    .filter(|(epoch, _, _)| *epoch == time || index == 0)
                    .or_else(|| samples.last().filter(|_| index == samples.len()))
                {
                    direction.clone()
                } else if let (Some(left), Some(right)) =
                    (samples.get(index.wrapping_sub(1)), samples.get(index))
                {
                    let (lon, lat) = if linear[index] || left.2.refer() != right.2.refer() {
                        let frame = frame
                            .clone()
                            .with_epoch(MEpoch::from_mjd_seconds(right.0, EpochRef::UTC));
                        let right_dir = right.2.convert_to(left.2.refer(), &frame)?;
                        let to_signed = |value: f64| value.sin().atan2(value.cos());
                        let (left_lon, left_lat) = left.2.as_angles();
                        let (right_lon, right_lat) = right_dir.as_angles();
                        let part = (time - left.0) / (right.0 - left.0);
                        (
                            to_signed(left_lon)
                                + part * (to_signed(right_lon) - to_signed(left_lon)),
                            left_lat + part * (right_lat - left_lat),
                        )
                    } else {
                        let [lon, lat] = curve.at(time).ok_or_else(|| {
                            MsError::InvalidInput(format!(
                                "Cannot interpolate pointing for antenna {antenna} at time {time}"
                            ))
                        })?;
                        (lon, lat)
                    };
                    MDirection::from_angles(lon, lat, left.2.refer())
                } else {
                    return Err(MsError::InvalidInput(format!(
                        "No pointing for antenna {antenna}"
                    )));
                };
                Ok(direction.convert_to(DirectionRef::J2000, &frame)?)
            })
            .collect()
    }

    /// Resolve `SDGrid` pointings in visibility order. Each request gives the
    /// first antenna, MAIN time and MAIN interval in seconds. A nonempty
    /// POINTING table leaves unmatched samples blank. Faster visibility
    /// sampling interpolates between each antenna's recorded pointings.
    /// Missing optional `column` values use DIRECTION. With `convert_first`,
    /// each direction is converted in its recorded antenna frame and epoch
    /// before interpolation.
    ///
    /// # Errors
    /// A pointing row or its direction is malformed.
    pub fn single_dish_directions(
        &self,
        requests: &[(i32, f64, f64)],
        column: &str,
        convert_first: Option<(&MsCalEngine, DirectionRef)>,
    ) -> MsResult<Vec<Option<MDirection>>> {
        let mut antennas: BTreeMap<_, _> = requests
            .iter()
            .map(|&(antenna, time, interval)| {
                if convert_first.is_some() {
                    checked_antenna_index(antenna)?;
                }
                ensure_finite(time, "POINTING request time")?;
                ensure_finite(interval, "POINTING request interval")?;
                Ok((antenna, AntennaPointings::default()))
            })
            .collect::<MsResult<_>>()?;
        for row in 0..self.row_count() {
            if let Some(antenna) = antennas.get_mut(&self.i32(row, "ANTENNA_ID")?) {
                let time = ensure_finite(self.f64(row, "TIME")?, "POINTING TIME")?;
                let interval = ensure_finite(self.f64(row, "INTERVAL")?, "POINTING INTERVAL")?;
                antenna.samples.push(PointingSample {
                    row,
                    time,
                    interval,
                });
            }
        }
        let mut directions = BTreeMap::new();
        let column = if self
            .table()
            .schema()
            .is_some_and(|schema| schema.contains_column(column))
        {
            column
        } else {
            "DIRECTION"
        };
        requests
            .iter()
            .map(|&(id, time, interval)| {
                let read = |sample: PointingSample| {
                    if let Some(direction) = directions.get(&sample.row) {
                        return Ok(MDirection::clone(direction));
                    }
                    let target_col = if column != "DIRECTION"
                        && !self.table().is_cell_defined(sample.row, column)?
                    {
                        "DIRECTION"
                    } else {
                        column
                    };
                    let mut direction = self.read_direction_column(sample.row, target_col, None)?;
                    if let Some((engine, target)) = convert_first {
                        let frame =
                            engine.antenna_frame(sample.time, checked_antenna_index(id)?)?;
                        direction = direction.convert_to(target, &frame)?;
                    }
                    directions.insert(sample.row, direction.clone());
                    Ok(direction)
                };
                antennas
                    .get_mut(&id)
                    .expect("requested antenna")
                    .direction(time, interval, read)
            })
            .collect()
    }
}

fn utc_seconds(seconds: f64, reference: EpochRef, frame: &MeasFrame) -> MsResult<f64> {
    if reference == EpochRef::UTC {
        return Ok(seconds);
    }
    let epoch = MEpoch::from_mjd_seconds(seconds, reference).convert_to(EpochRef::UTC, frame)?;
    let time = epoch.value();
    Ok(time.day() * 86_400. + time.frac_as_seconds())
}

impl AntennaPointings {
    fn direction(
        &mut self,
        time: f64,
        interval: f64,
        mut read: impl FnMut(PointingSample) -> MsResult<MDirection>,
    ) -> MsResult<Option<MDirection>> {
        let find = |tolerance: f64| {
            (self.last..self.samples.len())
                .chain((0..self.last).rev())
                .find_map(|index| {
                    let sample = self.samples[index];
                    if sample.interval < 0. {
                        Some(self.last)
                    } else {
                        ((sample.time - time).abs() <= sample.interval / 2. + tolerance)
                            .then_some(index)
                    }
                })
        };
        let Some(index) = find(time.abs() * f64::EPSILON).or_else(|| find(interval / 2.)) else {
            return Ok(None);
        };
        self.last = index;
        let sample = self.samples[index];
        let point = read(sample)?;
        if interval >= sample.interval || time == sample.time {
            return Ok(Some(point));
        }
        if self.curve.is_none() {
            let knots = self
                .samples
                .iter()
                .map(|sample| {
                    let point = read(*sample)?;
                    let (longitude, latitude) = point.as_angles();
                    Ok((sample.time, [longitude, latitude]))
                })
                .collect::<MsResult<Vec<_>>>()?;
            self.curve = Some(PointingCurve::new(knots));
        }
        let coordinates = self
            .curve
            .as_ref()
            .expect("prepared pointing curve")
            .at(time);
        Ok(Some(
            coordinates.map_or(point.clone(), |[longitude, latitude]| {
                MDirection::from_angles(longitude, latitude, point.refer())
            }),
        ))
    }
}

struct PointingCurve {
    knots: Vec<(f64, [f64; 2])>,
    second_derivatives: Vec<[f64; 2]>,
}

impl PointingCurve {
    fn new(mut knots: Vec<(f64, [f64; 2])>) -> Self {
        knots.retain(|(time, angles)| {
            time.is_finite() && angles[0].is_finite() && angles[1].is_finite()
        });
        knots.sort_by(|left, right| left.0.total_cmp(&right.0));
        knots.dedup_by(|left, right| left.0 == right.0);
        let mut second_derivatives = vec![[0.; 2]; knots.len()];
        // SDPosInterpolator uses natural boundary conditions with four or
        // more pointings. The shorter curve has zero second derivatives.
        if knots.len() >= 4 {
            let mut upper = vec![0.; knots.len()];
            let mut valid = true;
            for index in 1..knots.len() - 1 {
                let (earlier, prev) = knots[index - 1];
                let (time, middle) = knots[index];
                let (later, next) = knots[index + 1];
                let left = time - earlier;
                let right = later - time;
                let pivot = 2. * (left + right) - left * upper[index - 1];
                if !left.is_finite() || !right.is_finite() || !pivot.is_finite() || pivot == 0.0 {
                    valid = false;
                    break;
                }
                upper[index] = right / pivot;
                second_derivatives[index] = std::array::from_fn(|axis| {
                    let slopes =
                        (next[axis] - middle[axis]) / right - (middle[axis] - prev[axis]) / left;
                    (6. * slopes - left * second_derivatives[index - 1][axis]) / pivot
                });
                if !second_derivatives[index][0].is_finite()
                    || !second_derivatives[index][1].is_finite()
                {
                    valid = false;
                    break;
                }
            }
            if valid {
                for index in (1..knots.len() - 1).rev() {
                    let next = second_derivatives[index + 1];
                    for (current, next) in second_derivatives[index].iter_mut().zip(next) {
                        *current -= upper[index] * next;
                    }
                }
            } else {
                second_derivatives.fill([0.0; 2]);
            }
        }
        Self {
            knots,
            second_derivatives,
        }
    }

    fn at(&self, epoch: f64) -> Option<[f64; 2]> {
        if !epoch.is_finite() || self.knots.len() < 2 {
            return None;
        }
        let left = self
            .knots
            .partition_point(|(time, _)| *time <= epoch)
            .saturating_sub(1)
            .min(self.knots.len() - 2);
        let (start, first) = self.knots[left];
        let (end, last) = self.knots[left + 1];
        let width = end - start;
        if !width.is_finite() || width <= 0.0 {
            return None;
        }
        let b = (epoch - start) / width;
        let a = 1. - b;
        let cubic_term = |weight: f64, sd: f64| {
            if sd == 0.0 {
                0.0
            } else {
                ((weight.powi(3) - weight) / 6.) * width * (width * sd)
            }
        };
        let result = std::array::from_fn(|axis| {
            a * first[axis]
                + b * last[axis]
                + cubic_term(a, self.second_derivatives[left][axis])
                + cubic_term(b, self.second_derivatives[left + 1][axis])
        });
        (result[0].is_finite() && result[1].is_finite()).then_some(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::column_def::build_table_schema;
    use crate::schema;
    use casa_core::{ArrayValue, RecordField, RecordValue, ScalarValue, Value};
    use casa_tables::Table;
    use ndarray::ArrayD;

    #[test]
    fn pointing_curve_handles_nonfinite_and_wide_spacing_without_nan() {
        let curve = PointingCurve::new(vec![
            (0.0, [0.0, 0.0]),
            (1e200, [1.0, 0.5]),
            (f64::NAN, [9.0, 9.0]),
        ]);
        assert!(curve.at(f64::NAN).is_none());
        let mid = curve.at(0.5e200).unwrap();
        assert!((mid[0] - 0.5).abs() < 1e-12);
        assert!((mid[1] - 0.25).abs() < 1e-12);

        // Extreme knot separation that overflows tridiagonal pivots degrades to finite linear segments.
        let wide = PointingCurve::new(vec![
            (-1e308, [0.0, 0.0]),
            (0.0, [0.2, 0.1]),
            (1e308, [0.4, 0.2]),
            (1.5e308, [0.5, 0.25]),
        ]);
        let sample = wide.at(0.5e308).unwrap();
        assert!(sample[0].is_finite() && sample[1].is_finite());
        assert!(checked_antenna_index(-1).is_err());
    }

    #[test]
    fn single_dish_directions_rejects_nonfinite_and_falls_back_on_undefined_target() {
        let schema = build_table_schema(schema::pointing::REQUIRED_COLUMNS).unwrap();
        let mut table = Table::with_schema(schema);
        let dir = ArrayValue::Float64(ArrayD::from_shape_vec(vec![2, 1], vec![0.4, 0.2]).unwrap());
        table
            .add_row(RecordValue::new(vec![
                RecordField::new("ANTENNA_ID", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new("DIRECTION", Value::Array(dir)),
                RecordField::new("INTERVAL", Value::Scalar(ScalarValue::Float64(10.0))),
                RecordField::new("NAME", Value::Scalar(ScalarValue::String("P0".into()))),
                RecordField::new("NUM_POLY", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new("TIME", Value::Scalar(ScalarValue::Float64(100.0))),
                RecordField::new("TIME_ORIGIN", Value::Scalar(ScalarValue::Float64(100.0))),
                RecordField::new("TRACKING", Value::Scalar(ScalarValue::Bool(true))),
            ]))
            .unwrap();

        let pointing = MsPointing::new(&table);
        let res = pointing
            .single_dish_directions(&[(0, 100.0, 10.0)], "TARGET", None)
            .unwrap();
        let (lon, lat) = res[0].as_ref().unwrap().as_angles();
        assert!((lon - 0.4).abs() < 1e-12 && (lat - 0.2).abs() < 1e-12);

        assert!(
            pointing
                .single_dish_directions(&[(0, f64::NAN, 10.0)], "DIRECTION", None)
                .is_err()
        );
        assert!(
            pointing
                .single_dish_directions(&[(0, 100.0, f64::INFINITY)], "DIRECTION", None)
                .is_err()
        );
    }
}
