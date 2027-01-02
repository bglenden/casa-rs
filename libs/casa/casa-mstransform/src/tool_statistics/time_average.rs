// SPDX-License-Identifier: LGPL-3.0-or-later

use std::ops::{AddAssign, Div, Mul};

use casa_core::ArrayValue;
use casa_core::quanta::Quantity;
use casa_core::quanta::casacore::{casacore_unit, get_values_in_place};
use casa_tables::Table;
use ndarray::ArrayD;
use num_complex::Complex32;

use super::cube::{CubeInput, SampleAxes, WeightCells, required};
use super::reduction::Moments;
use super::rows::Row;
use super::spec::{Axis, Column, Weighting};
use super::{CHUNK_AXES, ToolStatisticsOptions, same_group};
use crate::transform::time_average::{
    TimeChunk, TimeGroup, TimeSample, centered_time_and_interval, group_baselines,
};
use casa_ms::{MeasurementSet, MsError, MsResult};

pub(super) struct TimeAverage {
    pub(super) seconds: f64,
    max_uvw_distance: f64,
    mask: bool,
    weighting: Weighting,
}

impl TimeAverage {
    pub(super) fn new(
        ms: &MeasurementSet,
        options: &ToolStatisticsOptions,
        column: Column,
    ) -> MsResult<Self> {
        if !matches!(
            column,
            Column::Complex(_, _) | Column::FloatCube("FLOAT_DATA")
        ) {
            return Err(MsError::InvalidInput(format!(
                "Time averaging of '{}' is not supported",
                options.column.to_ascii_uppercase()
            )));
        }
        if options.max_uvw_distance.is_nan() {
            return Err(MsError::InvalidInput(
                "max_uvw_distance must not be NaN".into(),
            ));
        }
        let seconds = parse_time_bin_seconds(&options.time_bin)?;
        let weighting = if options.use_weights && matches!(column, Column::Complex("MODEL_DATA", _))
        {
            let schema = ms.main_table().schema();
            if schema.is_some_and(|schema| schema.column("CORRECTED_DATA").is_some()) {
                Weighting::VisibilityWeight
            } else if schema.is_some_and(|schema| schema.column("DATA").is_some()) {
                Weighting::InverseSigmaSquared
            } else {
                Weighting::Unweighted
            }
        } else {
            column.weighting(options.use_weights)
        };
        Ok(Self {
            seconds,
            max_uvw_distance: options.max_uvw_distance,
            mask: options.use_flags,
            weighting,
        })
    }

    pub(super) fn reporting_axes(axes: &mut Vec<Axis>, timespan: &str) {
        axes.retain(|&axis| axis != Axis::Integration);
        for (name, axis) in [("scan", Axis::Scan), ("state", Axis::Subscan)] {
            if !timespan.split(',').any(|span| span == name) && !axes.contains(&axis) {
                axes.push(axis);
            }
        }
        axes.push(Axis::Integration);
    }

    pub(super) fn report_chunks<'a>(&self, mut rows: &'a [Row], axes: &[Axis]) -> Vec<&'a [Row]> {
        let Some((_, reporting)) = axes.split_last() else {
            return Vec::new();
        };
        let mut chunks = Vec::new();
        while let Some(first) = rows.first() {
            let same_bin = |row: &Row| {
                let delta = row.time - first.time;
                if self.seconds == 0.0 {
                    delta == 0.0
                } else {
                    let anchor = first.time - 0.01;
                    ((row.time - anchor) / self.seconds).floor()
                        == ((first.time - anchor) / self.seconds).floor()
                }
            };
            let within_report = |row: &Row| same_group(row, first, reporting) && same_bin(row);
            let size = rows
                .iter()
                .take_while(|row| within_report(row) && same_group(row, first, &CHUNK_AXES[..3]))
                .count();
            let (chunk, rest) = rows.split_at(size);
            chunks.push(chunk);
            // A change only to a hidden array/field/DDID starts a new
            // averaging chunk but contributes to the same statistics record.
            if rest.first().is_none_or(|row| !within_report(row)) {
                break;
            }
            rows = rest;
        }
        chunks
    }

    pub(super) fn reduce(
        &self,
        input: &CubeInput<'_>,
        rows: &[Row],
        axes: &SampleAxes,
        column: Column,
        dataset: usize,
        moments: &mut Moments,
    ) -> MsResult<f64> {
        let name = match column {
            Column::Complex(name, _) | Column::FloatCube(name) => name,
            _ => unreachable!("only visibility cells are time averaged"),
        };
        let physical: Vec<_> = rows.iter().map(|row| row.physical).collect();
        let cells = input.read_data(name, &physical)?;
        let table = input.table;
        let flags = if self.mask {
            input.read_column("FLAG", &physical)?
        } else {
            Vec::new()
        };
        let weights = WeightCells::read(table, input.parts, &physical, self.weighting)?;
        let groups = self.groups(table, input.parts, rows, &physical)?;
        let first = groups
            .first()
            .ok_or_else(|| shape_error("baseline group"))?;
        let begin = &rows[first.first.row];
        let end_slot = first
            .rows
            .last()
            .ok_or_else(|| shape_error("baseline group"))?
            .physical;
        let end = &rows[end_slot];
        let (center, interval) =
            centered_time_and_interval((begin.time, begin.interval), (end.time, end.interval));
        let mut index = 0;
        for group in groups {
            let grids = GroupCells::read(&group, rows, &cells, &flags, name)?;
            for &channel in &axes.channels {
                for &correlation in &axes.correlations {
                    let position = [correlation, channel];
                    let sample_index = index;
                    index += 1;
                    let (value, weight) = match column {
                        Column::Complex(name, component) => {
                            let (value, _, _) =
                                average(&grids, position, &weights, |data| match data {
                                    ArrayValue::Complex32(data) => data.get(position).copied(),
                                    ArrayValue::Float32(data) if name == "FLOAT_DATA" => {
                                        data.get(position).map(|&value| Complex32::new(value, 0.0))
                                    }
                                    _ => None,
                                })?;
                            (component.project(value), 1.0)
                        }
                        Column::FloatCube(_) => {
                            let (mean, weight, flagged) =
                                average(&grids, position, &weights, |data| match data {
                                    ArrayValue::Float32(data) => data.get(position).copied(),
                                    _ => None,
                                })?;
                            if flagged && self.mask {
                                continue;
                            }
                            let weight = if self.weighting == Weighting::Unweighted {
                                1.0
                            } else {
                                weight
                            };
                            (mean, weight)
                        }
                        _ => unreachable!(),
                    };
                    let value = f64::from(value);
                    moments.push(
                        value,
                        value * value,
                        f64::from(weight),
                        dataset,
                        sample_index,
                    );
                }
            }
        }
        Ok(center - interval * 0.5)
    }

    fn groups(
        &self,
        table: &Table,
        parts: Option<&[super::packed::PhysicalPart]>,
        rows: &[Row],
        physical: &[usize],
    ) -> MsResult<Vec<TimeGroup>> {
        let uvw = if self.max_uvw_distance > 0.0 {
            super::cube::read_cells_layout(table, parts, "UVW", physical)?
        } else {
            Vec::new()
        };
        let mut samples = Vec::with_capacity(rows.len());
        for (row, metadata) in rows.iter().enumerate() {
            let xyz = if uvw.is_empty() {
                [0.0; 3]
            } else {
                let ArrayValue::Float64(cell) = required(&uvw, row, metadata.physical, "UVW")?
                else {
                    return Err(shape_error("UVW"));
                };
                if cell.shape() != [3] {
                    return Err(shape_error("UVW"));
                }
                [cell[[0]], cell[[1]], cell[[2]]]
            };
            // Rows in this call already belong to one reporting bin and
            // one ARRAY/FIELD/DATA_DESC group.
            samples.push(TimeSample {
                row,
                description: 0,
                chunk: TimeChunk([0; 8]),
                time: metadata.time,
                antenna_pair: [metadata.antenna1, metadata.antenna2],
                uvw: xyz,
            });
        }
        Ok(group_baselines(
            samples,
            self.seconds,
            self.max_uvw_distance,
            &[0],
            None,
        ))
    }
}

fn parse_time_bin_seconds(raw: &str) -> MsResult<f64> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(0.0);
    }
    let time_bin =
        Quantity::read(trimmed).map_err(|error| MsError::InvalidInput(error.to_string()))?;
    let seconds = if time_bin.unit().name().is_empty() {
        time_bin.value()
    } else {
        let seconds_unit =
            casacore_unit("s").map_err(|error| MsError::InvalidInput(error.to_string()))?;
        let mut values = [time_bin.value()];
        get_values_in_place(&mut values, time_bin.unit(), &seconds_unit, true)
            .map_err(|_| MsError::InvalidInput(format!("invalid time averaging interval {raw}")))?;
        values[0]
    };
    if !seconds.is_finite() {
        return Err(MsError::InvalidInput(format!(
            "invalid time averaging interval {raw}"
        )));
    }
    // CASA treats negative and zero width as one buffer per integration.
    Ok(seconds.max(0.0))
}

struct GroupCells<'a> {
    slot: usize,
    value: &'a ArrayValue,
    flags: Option<&'a ArrayD<bool>>,
}

impl<'a> GroupCells<'a> {
    fn read(
        group: &TimeGroup,
        rows: &[Row],
        cells: &'a [Option<ArrayValue>],
        flags: &'a [Option<ArrayValue>],
        name: &str,
    ) -> MsResult<Vec<Self>> {
        group
            .rows
            .iter()
            .map(|row| {
                let slot = row.physical;
                let physical = rows[slot].physical;
                let value = required(cells, slot, physical, name)?;
                let value_shape = match value {
                    ArrayValue::Complex32(data) if data.ndim() == 2 => data.shape(),
                    ArrayValue::Float32(data) if data.ndim() == 2 => data.shape(),
                    _ => return Err(shape_error(name)),
                };
                let flags = if flags.is_empty() {
                    None
                } else {
                    let ArrayValue::Bool(flags) = required(flags, slot, physical, "FLAG")? else {
                        return Err(shape_error("FLAG"));
                    };
                    if flags.shape() != value_shape {
                        return Err(shape_error("FLAG"));
                    }
                    Some(flags)
                };
                Ok(Self { slot, value, flags })
            })
            .collect()
    }
}

fn average<T>(
    group: &[GroupCells<'_>],
    position: [usize; 2],
    weights: &WeightCells,
    project: impl Fn(&ArrayValue) -> Option<T>,
) -> MsResult<(T, f32, bool)>
where
    T: AddAssign + Copy + Default + Mul<f32, Output = T> + Div<f32, Output = T>,
{
    let mut sum = T::default();
    let mut sum_weights = 0.0;
    let mut all_flagged = true;
    for cell in group {
        let flagged = match cell.flags {
            Some(flags) => *flags.get(position).ok_or_else(|| shape_error("FLAG"))?,
            None => false,
        };
        if !all_flagged && flagged {
            continue;
        }
        if all_flagged && !flagged {
            sum = T::default();
            sum_weights = 0.0;
            all_flagged = false;
        }
        let weight = weights.row(cell.slot).get(position[0], position[1])? as f32;
        let value = project(cell.value).ok_or_else(|| shape_error("visibility"))?;
        if weight.is_nan() || weight <= 0.0 {
            continue;
        }
        sum += value * weight;
        sum_weights += weight;
    }
    let mean = if sum_weights > 0.0 {
        sum / sum_weights
    } else {
        sum
    };
    Ok((mean, sum_weights, all_flagged))
}

fn shape_error(column: &str) -> MsError {
    MsError::InvalidInput(format!(
        "invalid {column} cell shape in statistics time averaging"
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tool_statistics::cube::WeightCells;
    use ndarray::IxDyn;

    #[test]
    fn parse_time_bin_enforces_conformant_time_units() {
        assert_eq!(parse_time_bin_seconds("").unwrap(), 0.0);
        assert_eq!(parse_time_bin_seconds("0s").unwrap(), 0.0);
        assert_eq!(parse_time_bin_seconds("-5s").unwrap(), 0.0);
        assert_eq!(parse_time_bin_seconds("20").unwrap(), 20.0);
        assert_eq!(parse_time_bin_seconds("30s").unwrap(), 30.0);
        assert!((parse_time_bin_seconds("2min").unwrap() - 120.0).abs() < 1e-12);
        assert!((parse_time_bin_seconds("00:00:20").unwrap() - 20.0).abs() < 1e-9);
        assert!(parse_time_bin_seconds("10m").is_err());
        assert!(parse_time_bin_seconds("10Hz").is_err());
    }

    #[test]
    fn average_skips_nan_and_non_positive_weights() {
        let c0 = ArrayValue::Float32(ArrayD::from_shape_vec(IxDyn(&[1, 1]), vec![10.0]).unwrap());
        let c1 = ArrayValue::Float32(ArrayD::from_shape_vec(IxDyn(&[1, 1]), vec![20.0]).unwrap());
        let c2 = ArrayValue::Float32(ArrayD::from_shape_vec(IxDyn(&[1, 1]), vec![30.0]).unwrap());
        let c3 = ArrayValue::Float32(ArrayD::from_shape_vec(IxDyn(&[1, 1]), vec![40.0]).unwrap());
        let group = [
            GroupCells {
                slot: 0,
                value: &c0,
                flags: None,
            },
            GroupCells {
                slot: 1,
                value: &c1,
                flags: None,
            },
            GroupCells {
                slot: 2,
                value: &c2,
                flags: None,
            },
            GroupCells {
                slot: 3,
                value: &c3,
                flags: None,
            },
        ];
        let weights = WeightCells::from_test_vectors(
            Weighting::VisibilityWeight,
            vec![
                Some(ArrayValue::Float32(
                    ArrayD::from_shape_vec(IxDyn(&[1]), vec![f32::NAN]).unwrap(),
                )),
                Some(ArrayValue::Float32(
                    ArrayD::from_shape_vec(IxDyn(&[1]), vec![-5.0]).unwrap(),
                )),
                Some(ArrayValue::Float32(
                    ArrayD::from_shape_vec(IxDyn(&[1]), vec![1.0]).unwrap(),
                )),
                Some(ArrayValue::Float32(
                    ArrayD::from_shape_vec(IxDyn(&[1]), vec![3.0]).unwrap(),
                )),
            ],
        );
        let (mean, sum_w, flagged) = average(&group, [0, 0], &weights, |data| match data {
            ArrayValue::Float32(a) => a.get([0, 0]).copied(),
            _ => None,
        })
        .unwrap();
        assert!(!flagged);
        assert_eq!(sum_w, 4.0);
        assert!((mean - 37.5).abs() < 1e-6);
    }

    #[test]
    fn group_cells_read_rejects_mismatched_flag_shape() {
        let rows = [Row {
            physical: 0,
            array: 0,
            field: 0,
            data_description: 0,
            scan: 1,
            state: 0,
            time: 100.0,
            interval: 10.0,
            flag: false,
            antenna1: 0,
            antenna2: 1,
        }];
        let sample = TimeSample {
            row: 0,
            description: 0,
            chunk: TimeChunk([0; 8]),
            time: 100.0,
            antenna_pair: [0, 1],
            uvw: [0.0; 3],
        };
        let groups = group_baselines(vec![sample], 10.0, 0.0, &[0], None);
        let cells = [Some(ArrayValue::Float32(
            ArrayD::from_shape_vec(IxDyn(&[2, 4]), vec![1.0; 8]).unwrap(),
        ))];
        let bad_flags = [Some(ArrayValue::Bool(
            ArrayD::from_shape_vec(IxDyn(&[2, 2]), vec![false; 4]).unwrap(),
        ))];
        assert!(GroupCells::read(&groups[0], &rows, &cells, &bad_flags, "FLOAT_DATA").is_err());

        let good_flags = [Some(ArrayValue::Bool(
            ArrayD::from_shape_vec(IxDyn(&[2, 4]), vec![false; 8]).unwrap(),
        ))];
        assert!(GroupCells::read(&groups[0], &rows, &cells, &good_flags, "FLOAT_DATA").is_ok());
    }
}
