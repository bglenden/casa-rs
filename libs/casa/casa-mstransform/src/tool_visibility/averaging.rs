// SPDX-License-Identifier: LGPL-3.0-or-later
//! Flag-aware row and integration averaging for the public MeasurementSet tool.

use std::ops::{AddAssign, Div, Mul};

use casa_core::ArrayValue;
use ndarray::ArrayD;
use num_complex::{Complex32, Complex64};

use super::baseline_axis::{element_count, filled};
use super::{BaselineGrid, input, shaped};
use casa_ms::MsResult;

pub(super) struct RowAverage<'a> {
    grid: Option<&'a BaselineGrid>,
    flags: ArrayD<bool>,
    weights: ArrayD<f32>,
    total_weight: Vec<f64>,
    result_flags: ArrayD<bool>,
}

impl<'a> RowAverage<'a> {
    pub(super) fn new(
        flags: ArrayValue,
        weights: ArrayValue,
        grid: Option<&'a BaselineGrid>,
    ) -> MsResult<Self> {
        let (ArrayValue::Bool(flags), ArrayValue::Float32(weights)) = (flags, weights) else {
            return Err(input(
                "visibility averaging requires Bool FLAG and Float WEIGHT",
            ));
        };
        let groups = grid.map_or(1, BaselineGrid::baseline_count);
        if flags.shape() == [0] && weights.shape() == [0] {
            return Ok(Self {
                grid,
                flags,
                weights,
                total_weight: Vec::new(),
                result_flags: shaped(&[0, 0, groups], Vec::new())?,
            });
        }
        let &[correlations, channels, rows] = flags.shape() else {
            return Err(input(
                "visibility averaging requires correlation, channel and row axes",
            ));
        };
        if correlations == 0
            || channels == 0
            || weights.shape() != [correlations, rows]
            || grid.is_some_and(|grid| grid.row_count() != rows)
        {
            return Err(input("WEIGHT does not match the visibility averaging axes"));
        }
        let shape = [correlations, channels, groups];
        Ok(Self {
            grid,
            flags,
            weights,
            total_weight: Vec::new(),
            result_flags: shaped(&shape, filled(element_count(&shape)?, true)?)?,
        })
    }

    pub(super) fn reduce(&mut self, data: &ArrayValue) -> MsResult<ArrayValue> {
        match data {
            ArrayValue::Float32(values) => Ok(ArrayValue::Float32(self.mean(
                values,
                f64::from,
                |value| value as f32,
            )?)),
            ArrayValue::Complex32(values) => Ok(ArrayValue::Complex32(self.mean(
                values,
                |value| Complex64::new(f64::from(value.re), f64::from(value.im)),
                |value| Complex32::new(value.re as f32, value.im as f32),
            )?)),
            _ => Err(input(
                "visibility averaging requires Float or Complex cells",
            )),
        }
    }

    fn mean<Input, Sum>(
        &mut self,
        data: &ArrayD<Input>,
        widen: impl Fn(Input) -> Sum,
        narrow: impl Fn(Sum) -> Input,
    ) -> MsResult<ArrayD<Input>>
    where
        Input: Copy,
        Sum: Default + Clone + AddAssign + Mul<f64, Output = Sum> + Div<f64, Output = Sum>,
    {
        if data.shape() != self.flags.shape() {
            return Err(input("FLAG and visibility averaging axes differ"));
        }
        if data.is_empty() {
            let shape = if self.grid.is_some() {
                self.result_flags.shape()
            } else {
                &[0, 0]
            };
            return shaped(shape, Vec::new());
        }
        let correlations = data.shape()[0];
        let length = self.result_flags.len();
        let mut sums = filled(length, Sum::default())?;
        let samples = memory_order(data)?;
        if self.total_weight.is_empty() {
            self.total_weight = filled(length, 0.0)?;
            self.accumulate::<_, _, true>(samples, &mut sums, correlations, widen)?;
        } else {
            self.accumulate::<_, _, false>(samples, &mut sums, correlations, widen)?;
        }
        let means = sums
            .into_iter()
            .zip(&self.total_weight)
            .map(|(sum, &weight)| {
                narrow(if weight > 0.0 {
                    sum / weight
                } else {
                    Sum::default()
                })
            })
            .collect();
        let shape = if self.grid.is_some() {
            self.result_flags.shape()
        } else {
            &data.shape()[..2]
        };
        shaped(shape, means)
    }

    /// Compute the shared weight sum and flags with the first product.
    fn accumulate<Input, Sum, const CAPTURE_WEIGHTS: bool>(
        &mut self,
        samples: &[Input],
        sums: &mut [Sum],
        correlations: usize,
        widen: impl Fn(Input) -> Sum,
    ) -> MsResult<()>
    where
        Input: Copy,
        Sum: AddAssign + Mul<f64, Output = Sum>,
    {
        let plane = element_count(&self.flags.shape()[..2])?;
        let flags = memory_order(&self.flags)?;
        let weights = memory_order(&self.weights)?;
        let result_flags = self
            .result_flags
            .as_slice_memory_order_mut()
            .ok_or_else(|| input("averaged flags are not contiguous"))?;
        let mut add_row = |dest: usize, row: &[Input], row_flags: &[bool], row_weights: &[f32]| {
            // One WEIGHT vector covers every channel in this row.
            for (((sums, totals), result_flags), (samples, flags)) in sums[dest..dest + plane]
                .chunks_exact_mut(correlations)
                .zip(self.total_weight[dest..dest + plane].chunks_exact_mut(correlations))
                .zip(result_flags[dest..dest + plane].chunks_exact_mut(correlations))
                .zip(
                    row.chunks_exact(correlations)
                        .zip(row_flags.chunks_exact(correlations)),
                )
            {
                for (((sum, total), result_flag), ((&sample, &flagged), &weight)) in sums
                    .iter_mut()
                    .zip(totals)
                    .zip(result_flags)
                    .zip(samples.iter().zip(flags).zip(row_weights))
                {
                    if !flagged {
                        let weight = f64::from(weight);
                        *sum += widen(sample) * weight;
                        if CAPTURE_WEIGHTS {
                            *total += weight;
                            *result_flag = false;
                        }
                    }
                }
            }
        };
        if let Some(grid) = self.grid {
            for (baseline, source) in grid.reduction_rows() {
                let start = source * plane;
                let weight = source * correlations;
                add_row(
                    baseline * plane,
                    &samples[start..start + plane],
                    &flags[start..start + plane],
                    &weights[weight..weight + correlations],
                );
            }
        } else {
            for ((row, row_flags), row_weights) in samples
                .chunks_exact(plane)
                .zip(flags.chunks_exact(plane))
                .zip(weights.chunks_exact(correlations))
            {
                add_row(0, row, row_flags, row_weights);
            }
        }
        Ok(())
    }

    pub(super) fn into_fields(self) -> (ArrayD<bool>, ArrayD<bool>, ArrayValue) {
        (
            self.flags,
            self.result_flags,
            ArrayValue::Float32(self.weights),
        )
    }
}

pub(super) fn common_id(ids: &mut Vec<i32>) {
    if let Some(&first) = ids.first() {
        let common = if ids.iter().all(|&id| id == first) {
            first
        } else {
            -1
        };
        ids.truncate(1);
        ids[0] = common;
    }
}

pub(super) fn sigma(values: ArrayValue, grid: Option<&BaselineGrid>) -> MsResult<ArrayValue> {
    sum_row_values(values, grid, true)
}

pub(super) fn sum_weights(values: ArrayValue, grid: Option<&BaselineGrid>) -> MsResult<ArrayValue> {
    sum_row_values(values, grid, false)
}

fn sum_row_values(
    values: ArrayValue,
    grid: Option<&BaselineGrid>,
    sigma: bool,
) -> MsResult<ArrayValue> {
    let ArrayValue::Float32(values) = values else {
        return Err(input("WEIGHT and SIGMA must contain Float cells"));
    };
    if values.is_empty() {
        return Ok(ArrayValue::Float32(values));
    }
    let &[correlations, rows] = values.shape() else {
        return Err(input("WEIGHT and SIGMA require correlation and row axes"));
    };
    if grid.is_some_and(|grid| grid.row_count() != rows) {
        return Err(input(
            "WEIGHT or SIGMA row count does not match baseline grid",
        ));
    }
    let mut shape = vec![correlations];
    if let Some(grid) = grid {
        shape.push(grid.baseline_count());
    }
    let mut totals = filled(element_count(&shape)?, 0.0_f64)?;
    let samples = memory_order(&values)?;
    let mut add_row = |dest: usize, row: &[f32]| {
        for (sum, &value) in totals[dest..dest + correlations].iter_mut().zip(row) {
            let value = f64::from(value);
            *sum += if sigma { value * value } else { value };
        }
    };
    if let Some(grid) = grid {
        for (baseline, source) in grid.reduction_rows() {
            let start = source * correlations;
            add_row(
                baseline * correlations,
                &samples[start..start + correlations],
            );
        }
    } else {
        for row in samples.chunks_exact(correlations) {
            add_row(0, row);
        }
    }
    let reduced = totals
        .into_iter()
        .map(|value| if sigma { value.sqrt() } else { value } as f32)
        .collect();
    Ok(ArrayValue::Float32(shaped(&shape, reduced)?))
}

pub(super) fn row_flag_sums(flags: &ArrayD<bool>, empty: bool) -> MsResult<ArrayD<i64>> {
    let (shape, rows) = match flags.shape() {
        [correlations, channels, rows] => ([*correlations, *channels], *rows),
        _ if empty => ([0, 0], 0),
        _ => return Err(input("FLAG column has no row axis")),
    };
    let samples = element_count(&shape)?;
    let mut sums = filled(samples, 0_i64)?;
    let memory = flags
        .as_slice_memory_order()
        .ok_or_else(|| input("FLAG block is not contiguous"))?;
    for row in memory.chunks_exact(samples.max(1)).take(rows) {
        for (sum, &flagged) in sums.iter_mut().zip(row) {
            *sum += i64::from(flagged);
        }
    }
    shaped(&shape, sums)
}

fn memory_order<Value>(array: &ArrayD<Value>) -> MsResult<&[Value]> {
    array
        .as_slice_memory_order()
        .ok_or_else(|| input("visibility averaging requires contiguous arrays"))
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use casa_tables::RequiredScalarColumnValues;

    use super::*;

    fn two_row_grid() -> BaselineGrid {
        let mut columns = HashMap::new();
        columns.insert(
            "TIME".to_owned(),
            RequiredScalarColumnValues::Float64(vec![100.0, 110.0]),
        );
        columns.insert(
            "ANTENNA1".to_owned(),
            RequiredScalarColumnValues::Int32(vec![0, 0]),
        );
        columns.insert(
            "ANTENNA2".to_owned(),
            RequiredScalarColumnValues::Int32(vec![1, 1]),
        );
        BaselineGrid::new(&columns, None, 0).expect("valid 2-row grid")
    }

    #[test]
    fn rejects_grid_row_count_mismatch_without_panicking() {
        let grid = two_row_grid();
        let flags = ArrayValue::Bool(shaped(&[2, 1, 1], vec![false, false]).unwrap());
        let weights = ArrayValue::Float32(shaped(&[2, 1], vec![1.0, 1.0]).unwrap());
        assert!(RowAverage::new(flags, weights.clone(), Some(&grid)).is_err());
        assert!(sigma(weights.clone(), Some(&grid)).is_err());
        assert!(sum_weights(weights, Some(&grid)).is_err());
    }

    #[test]
    fn sigma_rss_avoids_f32_square_overflow() {
        let large = 2.0e19_f32;
        assert!(
            (large * large).is_infinite(),
            "test precondition: f32 square overflows"
        );
        let values = ArrayValue::Float32(shaped(&[1, 2], vec![large, large]).unwrap());
        let ArrayValue::Float32(reduced) = sigma(values, None).unwrap() else {
            panic!("expected Float32");
        };
        let expected = (f64::from(large) * 2.0_f64.sqrt()) as f32;
        assert!(reduced[[0]].is_finite());
        assert!((reduced[[0]] - expected).abs() / expected < 1e-6);
    }

    #[test]
    fn nonpositive_total_weight_returns_zero_not_nan_or_unnormalized_sum() {
        let flags = ArrayValue::Bool(shaped(&[1, 1, 2], vec![false, false]).unwrap());
        let zero_weights = ArrayValue::Float32(shaped(&[1, 2], vec![0.0, 0.0]).unwrap());
        let mut avg = RowAverage::new(flags.clone(), zero_weights, None).unwrap();
        let inf_data = ArrayValue::Complex32(
            shaped(
                &[1, 1, 2],
                vec![Complex32::new(f32::INFINITY, 0.0), Complex32::new(1.0, 2.0)],
            )
            .unwrap(),
        );
        let ArrayValue::Complex32(out) = avg.reduce(&inf_data).unwrap() else {
            panic!("expected Complex32");
        };
        assert_eq!(out[[0, 0]], Complex32::ZERO);

        let neg_weights = ArrayValue::Float32(shaped(&[1, 2], vec![-2.0, -2.0]).unwrap());
        let mut neg_avg = RowAverage::new(flags, neg_weights, None).unwrap();
        let data =
            ArrayValue::Complex32(shaped(&[1, 1, 2], vec![Complex32::new(5.0, 2.0); 2]).unwrap());
        let ArrayValue::Complex32(neg_out) = neg_avg.reduce(&data).unwrap() else {
            panic!("expected Complex32");
        };
        assert_eq!(neg_out[[0, 0]], Complex32::ZERO);
    }
}
