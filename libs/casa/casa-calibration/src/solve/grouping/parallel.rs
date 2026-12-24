// SPDX-License-Identifier: LGPL-3.0-or-later
//! Streaming prior evaluation and parallel batch accumulation for calibration solves.

use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap};
use std::sync::Mutex;

use casa_core::{ArrayValue, Complex32};
use casa_ms::MeasurementSet;
use ndarray::{ArrayD, ArrayView2, Ix2, IxDyn, ShapeBuilder};
use rayon::prelude::*;

use crate::execute::{
    ChunkContext, EvaluatedApplyRow, PreappliedRows, PriorWeightFactors, RowGeometryCache,
    RowScratch, flags_already_shared, shared_channel_flags, shared_channel_flags_in_place,
};

pub(super) struct SolvePriorWorker {
    pub(super) data_geometry: RowGeometryCache,
    pub(super) data_chunk: ChunkContext,
    pub(super) data_scratch: RowScratch,
    pub(super) model_geometry: RowGeometryCache,
    pub(super) model_chunk: ChunkContext,
    pub(super) model_scratch: RowScratch,
}

impl SolvePriorWorker {
    fn new(data_tables: usize, model_tables: usize) -> Self {
        Self {
            data_geometry: RowGeometryCache::default(),
            data_chunk: ChunkContext::new(data_tables),
            data_scratch: RowScratch::default(),
            model_geometry: RowGeometryCache::default(),
            model_chunk: ChunkContext::new(model_tables),
            model_scratch: RowScratch::default(),
        }
    }
}

pub(super) struct SolvePriorPool {
    data_tables: usize,
    model_tables: usize,
    workers: Mutex<Vec<SolvePriorWorker>>,
}

impl SolvePriorPool {
    pub(super) fn new(preapplied: Option<&PreappliedRows>) -> Self {
        let data_tables = preapplied
            .and_then(|p| p.data_prior.as_ref())
            .map_or(0, |p| p.table_count());
        let model_tables = preapplied
            .and_then(|p| p.model.as_ref())
            .map_or(0, |p| p.table_count());
        Self {
            data_tables,
            model_tables,
            workers: Mutex::default(),
        }
    }

    pub(super) fn checkout(&self) -> PooledPriorWorker<'_> {
        let worker = self
            .workers
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .pop()
            .unwrap_or_else(|| SolvePriorWorker::new(self.data_tables, self.model_tables));
        PooledPriorWorker {
            pool: self,
            worker: Some(worker),
        }
    }
}

pub(super) struct PooledPriorWorker<'a> {
    pool: &'a SolvePriorPool,
    worker: Option<SolvePriorWorker>,
}

impl std::ops::Deref for PooledPriorWorker<'_> {
    type Target = SolvePriorWorker;

    fn deref(&self) -> &Self::Target {
        self.worker.as_ref().expect("worker present until drop")
    }
}

impl std::ops::DerefMut for PooledPriorWorker<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.worker.as_mut().expect("worker present until drop")
    }
}

impl Drop for PooledPriorWorker<'_> {
    fn drop(&mut self) {
        if let Some(worker) = self.worker.take() {
            self.pool
                .workers
                .lock()
                .unwrap_or_else(|poison| poison.into_inner())
                .push(worker);
        }
    }
}

use super::inputs::{SolveInputBatch, input_cell};
use super::samples::{self, SolveRowLayout, SolveRowLayouts, two_dimensional};
use super::time::{FirstTBuffer, SolveInputRows};
use super::weights::{RowWeights, solve_row_weights};
use super::{
    BucketedRow, GainSolveError, GainType, SelectedChannels, SelectedSolveRow, SolveAccumulator,
    SolveBaseKey, SolveBucketKey, SolveGroupOptions, SolveSampleRow, SolveSamples,
    correlation_types_for_ddid, unsupported_shape,
};

pub(super) struct PreparedStreamingRow<'a> {
    borrowed_data: Option<&'a ArrayD<Complex32>>,
    owned_data: Option<ArrayD<Complex32>>,
    borrowed_flags: Option<&'a ArrayD<bool>>,
    owned_flags: Option<ArrayD<bool>>,
    weights: RowWeights,
    predicted: Option<ArrayD<Complex32>>,
    rotated: Option<Vec<Complex32>>,
}

enum ResolvedWeightFactors<'a> {
    None,
    Uniform([f32; 4]),
    Spectrum(ArrayD<f32>),
    BorrowedSpectrum(&'a ArrayD<f32>),
}

impl From<PriorWeightFactors> for ResolvedWeightFactors<'_> {
    fn from(factors: PriorWeightFactors) -> Self {
        match factors {
            PriorWeightFactors::None => Self::None,
            PriorWeightFactors::Uniform(values) => Self::Uniform(values),
            PriorWeightFactors::Spectrum(arr) => Self::Spectrum(arr),
        }
    }
}

fn prior_error(source: crate::apply::ApplyExecutionError) -> GainSolveError {
    GainSolveError::PriorCalibrationApply {
        source: Box::new(source),
    }
}

pub(super) fn point_model_fortran(
    shape: &[usize],
    correlations: &[i32],
    stokes: [f32; 4],
    rotated: Option<&[Complex32]>,
) -> ArrayD<Complex32> {
    let ncorr = shape[0];
    let nchan = shape[1];
    let mut out = Vec::with_capacity(ncorr * nchan);
    if let Some(pts) = rotated {
        debug_assert_eq!(pts.len(), ncorr);
        for _ in 0..nchan {
            out.extend_from_slice(pts);
        }
    } else if ncorr <= 4 {
        let mut pts = [Complex32::default(); 4];
        for c in 0..ncorr {
            pts[c] = samples::point_visibility(stokes, correlations[c], correlations[0]);
        }
        for _ in 0..nchan {
            out.extend_from_slice(&pts[..ncorr]);
        }
    } else {
        let pts: Vec<_> = (0..ncorr)
            .map(|c| samples::point_visibility(stokes, correlations[c], correlations[0]))
            .collect();
        for _ in 0..nchan {
            out.extend_from_slice(&pts);
        }
    }
    ArrayD::from_shape_vec(IxDyn(&[ncorr, nchan]).f(), out).expect("point model shape")
}

fn multiply_weights_by_factors(
    weights: RowWeights,
    mut factors: ArrayD<f32>,
    data_dim: &IxDyn,
) -> RowWeights {
    match weights {
        RowWeights::Scalar { len, values } => {
            if factors.ndim() == 2
                && factors.strides()[0] == 1
                && factors.shape()[0] == len
                && let Some(f_slice) = factors.as_slice_memory_order_mut()
            {
                for chunk in f_slice.chunks_exact_mut(len) {
                    for (factor, &weight) in chunk.iter_mut().zip(&values[..len]) {
                        *factor *= weight;
                    }
                }
                return RowWeights::Array(factors);
            }
            let w_arr = RowWeights::Scalar { len, values }.into_array();
            RowWeights::Array(
                &w_arr
                    .broadcast(data_dim.clone())
                    .expect("checked weight shape")
                    * &factors,
            )
        }
        RowWeights::Array(weights) => {
            if factors.ndim() == 2 && factors.strides()[0] == 1 {
                let corr_count = factors.shape()[0];
                if weights.ndim() == 2 && weights.shape() == [corr_count, 1] {
                    if let (Some(w_slice), Some(f_slice)) = (
                        weights.as_slice_memory_order(),
                        factors.as_slice_memory_order_mut(),
                    ) {
                        for chunk in f_slice.chunks_exact_mut(corr_count) {
                            for (factor, &weight) in chunk.iter_mut().zip(w_slice) {
                                *factor *= weight;
                            }
                        }
                        return RowWeights::Array(factors);
                    }
                } else if weights.ndim() == 2
                    && weights.strides()[0] == 1
                    && weights.shape() == factors.shape()
                    && let (Some(w_slice), Some(f_slice)) = (
                        weights.as_slice_memory_order(),
                        factors.as_slice_memory_order_mut(),
                    )
                {
                    for (factor, &weight) in f_slice.iter_mut().zip(w_slice) {
                        *factor *= weight;
                    }
                    return RowWeights::Array(factors);
                }
            }
            RowWeights::Array(
                &weights
                    .broadcast(data_dim.clone())
                    .expect("checked weight shape")
                    * &factors,
            )
        }
    }
}

fn multiply_weights_by_borrowed_factors(
    weights: RowWeights,
    factors: &ArrayD<f32>,
    data_dim: &IxDyn,
) -> RowWeights {
    match weights {
        RowWeights::Scalar { len, values } => {
            if factors.ndim() == 2
                && factors.strides()[0] == 1
                && factors.shape()[0] == len
                && let Some(f_slice) = factors.as_slice_memory_order()
            {
                let mut out = Vec::with_capacity(f_slice.len());
                for chunk in f_slice.chunks_exact(len) {
                    for (&factor, &weight) in chunk.iter().zip(&values[..len]) {
                        out.push(factor * weight);
                    }
                }
                return RowWeights::Array(
                    ArrayD::from_shape_vec(data_dim.clone().f(), out)
                        .expect("multiplied weights shape"),
                );
            }
            let w_arr = RowWeights::Scalar { len, values }.into_array();
            RowWeights::Array(
                &w_arr
                    .broadcast(data_dim.clone())
                    .expect("checked weight shape")
                    * factors,
            )
        }
        RowWeights::Array(weights) => RowWeights::Array(
            &weights
                .broadcast(data_dim.clone())
                .expect("checked weight shape")
                * factors,
        ),
    }
}

fn multiply_weights_by_uniform(weights: &mut RowWeights, factors: &[f32]) {
    match weights {
        RowWeights::Scalar { len, values } if *len == factors.len() => {
            for (w, &f) in values[..*len].iter_mut().zip(factors) {
                *w *= f;
            }
        }
        RowWeights::Scalar { len, values } => {
            let mut arr = ArrayD::from_shape_vec(IxDyn(&[*len, 1]).f(), values[..*len].to_vec())
                .expect("scalar weight shape");
            for (c, &f) in factors.iter().enumerate() {
                arr.index_axis_mut(ndarray::Axis(0), c)
                    .mapv_inplace(|w| w * f);
            }
            *weights = RowWeights::Array(arr);
        }
        RowWeights::Array(weights) => {
            if weights.ndim() == 2
                && weights.strides()[0] == 1
                && weights.shape()[0] == factors.len()
                && let Some(slice) = weights.as_slice_memory_order_mut()
            {
                for chunk in slice.chunks_exact_mut(factors.len()) {
                    for (w, &f) in chunk.iter_mut().zip(factors) {
                        *w *= f;
                    }
                }
                return;
            }
            for (c, &f) in factors.iter().enumerate() {
                weights
                    .index_axis_mut(ndarray::Axis(0), c)
                    .mapv_inplace(|w| w * f);
            }
        }
    }
}

fn borrow_flag_cell<'a>(
    slot: &'a Option<Cow<'a, ArrayValue>>,
    ms: &'a MeasurementSet,
    row_index: usize,
    batch: (&'a SolveInputBatch, usize),
) -> Result<Cow<'a, ArrayValue>, GainSolveError> {
    match slot.as_ref() {
        Some(v) => Ok(Cow::Borrowed(v.as_ref())),
        None => input_cell(ms, row_index, batch, "FLAG"),
    }
}

fn fortran_view2<T>(shape: [usize; 2], slice: &[T]) -> ArrayView2<'_, T> {
    ArrayView2::from_shape((shape[0], shape[1]).f(), slice).expect("checked packed 2d shape")
}

struct StreamingDataFlags<'a> {
    borrowed_data: Option<&'a ArrayD<Complex32>>,
    owned_data: Option<ArrayD<Complex32>>,
    borrowed_flags: Option<&'a ArrayD<bool>>,
    owned_flags: Option<ArrayD<bool>>,
    weight_factors: ResolvedWeightFactors<'a>,
    packed_data: Option<([usize; 2], &'a [Complex32])>,
    packed_flags: Option<([usize; 2], &'a [bool])>,
    fallback_data: Option<Cow<'a, ArrayValue>>,
    fallback_flags: Option<Cow<'a, ArrayValue>>,
}

#[allow(clippy::too_many_arguments)]
fn resolve_streaming_data_flags<'a>(
    ms: &'a MeasurementSet,
    row: &SelectedSolveRow,
    index: usize,
    inputs: &'a SolveInputBatch,
    layout: &SolveRowLayout,
    preapplied_rows: Option<&'a PreappliedRows>,
    worker: &mut SolvePriorWorker,
) -> Result<StreamingDataFlags<'a>, GainSolveError> {
    let packed_data = inputs.packed_complex32("DATA", index);
    let packed_flags = inputs.packed_bool("FLAG", index);
    if let Some(cached) = preapplied_rows.and_then(|rows| rows.data.get(&row.row_index)) {
        let ArrayValue::Complex32(data) = &cached.corrected_data else {
            return Err(unsupported_shape("DATA", &cached.corrected_data));
        };
        let ArrayValue::Bool(flags) = &cached.flags else {
            return Err(unsupported_shape("FLAG", &cached.flags));
        };
        let weight_factors = cached
            .weight_factors
            .as_ref()
            .map_or(ResolvedWeightFactors::None, |wf| {
                ResolvedWeightFactors::BorrowedSpectrum(wf)
            });
        return Ok(StreamingDataFlags {
            borrowed_data: Some(data),
            owned_data: None,
            borrowed_flags: Some(flags),
            owned_flags: None,
            weight_factors,
            packed_data,
            packed_flags,
            fallback_data: None,
            fallback_flags: None,
        });
    }
    let Some(data_prior) = preapplied_rows.and_then(|rows| rows.data_prior.as_ref()) else {
        let owned_flags = if preapplied_rows.is_some_and(|rows| rows.share_input_flags) {
            if let Some((fs, f_slice)) = packed_flags {
                let already = fs[0] <= 1
                    || f_slice.chunks_exact(fs[0]).all(|ch| {
                        let first = ch[0];
                        ch[1..].iter().all(|&f| f == first)
                    });
                if already {
                    None
                } else {
                    let mut arr = ArrayD::from_shape_vec(IxDyn(&fs).f(), f_slice.to_vec())
                        .expect("packed flag shape");
                    shared_channel_flags_in_place(&mut arr);
                    Some(arr)
                }
            } else {
                let raw_flags_val = input_cell(ms, row.row_index, (inputs, index), "FLAG")?;
                match raw_flags_val.as_ref() {
                    ArrayValue::Bool(flags) if flags_already_shared(flags) => None,
                    _ => match shared_channel_flags(raw_flags_val.as_ref()) {
                        Some(ArrayValue::Bool(flags)) => Some(flags),
                        _ => None,
                    },
                }
            }
        } else {
            None
        };
        return Ok(StreamingDataFlags {
            borrowed_data: None,
            owned_data: None,
            borrowed_flags: None,
            owned_flags,
            weight_factors: ResolvedWeightFactors::None,
            packed_data,
            packed_flags,
            fallback_data: None,
            fallback_flags: None,
        });
    };
    if let (Some((ds, d_slice)), Some((fs, f_slice))) = (packed_data, packed_flags) {
        if ds != fs {
            return Err(GainSolveError::UnsupportedParameterShape {
                path: "<measurement-set row>".to_string(),
                shape: ds.to_vec(),
            });
        }
        let (owned_data, owned_flags, weight_factors) = match data_prior
            .correct_packed(
                row.row_index,
                &layout.correlations,
                ds,
                d_slice,
                f_slice,
                &mut worker.data_geometry,
                &mut worker.data_scratch,
                &mut worker.data_chunk,
            )
            .map_err(prior_error)?
        {
            Some(ev) => (Some(ev.data), Some(ev.flags), ev.weight_factors.into()),
            None => (None, None, ResolvedWeightFactors::None),
        };
        return Ok(StreamingDataFlags {
            borrowed_data: None,
            owned_data,
            borrowed_flags: None,
            owned_flags,
            weight_factors,
            packed_data,
            packed_flags,
            fallback_data: None,
            fallback_flags: None,
        });
    }
    let raw_data_val = input_cell(ms, row.row_index, (inputs, index), "DATA")?;
    let raw_flags_val = input_cell(ms, row.row_index, (inputs, index), "FLAG")?;
    let ev: Option<EvaluatedApplyRow> = data_prior
        .correct_with_geometry(
            row.row_index,
            &layout.correlations,
            raw_data_val.as_ref(),
            raw_flags_val.as_ref(),
            &mut worker.data_geometry,
        )
        .map_err(prior_error)?;
    let (owned_data, owned_flags, weight_factors) = match ev {
        Some(ev) => {
            let ArrayValue::Complex32(data) = ev.corrected_data else {
                return Err(unsupported_shape("DATA", &ev.corrected_data));
            };
            let ArrayValue::Bool(flags) = ev.flags else {
                return Err(unsupported_shape("FLAG", &ev.flags));
            };
            let wf = ev
                .weight_factors
                .map_or(ResolvedWeightFactors::None, ResolvedWeightFactors::Spectrum);
            (Some(data), Some(flags), wf)
        }
        None => (None, None, ResolvedWeightFactors::None),
    };
    Ok(StreamingDataFlags {
        borrowed_data: None,
        owned_data,
        borrowed_flags: None,
        owned_flags,
        weight_factors,
        packed_data,
        packed_flags,
        fallback_data: Some(raw_data_val),
        fallback_flags: Some(raw_flags_val),
    })
}

fn validate_streaming_shapes(
    ms: &MeasurementSet,
    row: &SelectedSolveRow,
    index: usize,
    inputs: &SolveInputBatch,
    resolved: &StreamingDataFlags<'_>,
) -> Result<[usize; 2], GainSolveError> {
    let data_shape: [usize; 2] = if let Some(data) =
        resolved.owned_data.as_ref().or(resolved.borrowed_data)
    {
        if data.ndim() != 2 {
            return Err(GainSolveError::UnsupportedParameterShape {
                path: "<measurement-set row>".to_string(),
                shape: data.shape().to_vec(),
            });
        }
        [data.shape()[0], data.shape()[1]]
    } else if let Some((ds, _)) = resolved.packed_data {
        ds
    } else {
        let owned_data_val;
        let val = match resolved.fallback_data.as_ref() {
            Some(v) => v.as_ref(),
            None => {
                owned_data_val = input_cell(ms, row.row_index, (inputs, index), "DATA")?;
                owned_data_val.as_ref()
            }
        };
        match val {
            ArrayValue::Complex32(data) if data.ndim() == 2 => [data.shape()[0], data.shape()[1]],
            other => return Err(unsupported_shape("DATA", other)),
        }
    };
    let flags_shape_ok = if let Some(flags) =
        resolved.owned_flags.as_ref().or(resolved.borrowed_flags)
    {
        flags.ndim() == 2 && flags.shape() == data_shape.as_slice()
    } else if let Some((fs, _)) = resolved.packed_flags {
        fs == data_shape
    } else {
        let raw_flags_val = match resolved.fallback_flags.as_ref() {
            Some(v) => Cow::Borrowed(v.as_ref()),
            None => input_cell(ms, row.row_index, (inputs, index), "FLAG")?,
        };
        match raw_flags_val.as_ref() {
            ArrayValue::Bool(flags) => flags.ndim() == 2 && flags.shape() == data_shape.as_slice(),
            other => return Err(unsupported_shape("FLAG", other)),
        }
    };
    if !flags_shape_ok {
        return Err(GainSolveError::UnsupportedParameterShape {
            path: "<measurement-set row>".to_string(),
            shape: data_shape.to_vec(),
        });
    }
    Ok(data_shape)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn prepare_streaming_row<'a>(
    ms: &'a MeasurementSet,
    row: &SelectedSolveRow,
    index: usize,
    inputs: &'a SolveInputBatch,
    layout: &SolveRowLayout,
    preapplied_rows: Option<&'a PreappliedRows>,
    options: &SolveGroupOptions,
    models: &crate::solve::model::ModelInputs,
    rotation: Option<&crate::execute::ParallacticAngleState>,
    worker: &mut SolvePriorWorker,
) -> Result<PreparedStreamingRow<'a>, GainSolveError> {
    let resolved =
        resolve_streaming_data_flags(ms, row, index, inputs, layout, preapplied_rows, worker)?;
    let data_shape = validate_streaming_shapes(ms, row, index, inputs, &resolved)?;
    let StreamingDataFlags {
        borrowed_data,
        owned_data,
        borrowed_flags,
        mut owned_flags,
        weight_factors,
        packed_flags,
        fallback_flags,
        ..
    } = resolved;
    let data_dim = IxDyn(&data_shape);

    let reads_model = models.reads_column(row.field_id);
    if reads_model && inputs.cell_shape("MODEL_DATA", index) != Some(data_shape) {
        let model = input_cell(ms, row.row_index, (inputs, index), "MODEL_DATA")?;
        match model.as_ref() {
            ArrayValue::Complex32(m) if m.shape() == data_shape.as_slice() => {}
            other => return Err(unsupported_shape("MODEL_DATA", other)),
        }
    }

    let mut weights = solve_row_weights(ms, row.row_index, &data_shape, (inputs, index))?;
    match weight_factors {
        ResolvedWeightFactors::None => {}
        ResolvedWeightFactors::Uniform(factors) => {
            multiply_weights_by_uniform(&mut weights, &factors[..data_shape[0]]);
        }
        ResolvedWeightFactors::Spectrum(factors) => {
            if factors.shape() != data_shape.as_slice() {
                return Err(GainSolveError::UnsupportedParameterShape {
                    path: "<pre-applied weight factors>".to_string(),
                    shape: factors.shape().to_vec(),
                });
            }
            weights = multiply_weights_by_factors(weights, factors, &data_dim);
        }
        ResolvedWeightFactors::BorrowedSpectrum(factors) => {
            if factors.shape() != data_shape.as_slice() {
                return Err(GainSolveError::UnsupportedParameterShape {
                    path: "<pre-applied weight factors>".to_string(),
                    shape: factors.shape().to_vec(),
                });
            }
            weights = multiply_weights_by_borrowed_factors(weights, factors, &data_dim);
        }
    }

    if row.flag_row {
        owned_flags = Some(ArrayD::from_elem(IxDyn(&data_shape).f(), true));
    }

    let need_raw_flags_arr = models.uses_fourier(row.field_id)
        || (preapplied_rows.is_some_and(|rows| rows.model.is_some())
            && owned_flags.is_none()
            && borrowed_flags.is_none());
    let materialized_raw_flags = need_raw_flags_arr
        .then(|| {
            packed_flags.map(|(fs, f_slice)| {
                ArrayD::from_shape_vec(IxDyn(&fs).f(), f_slice.to_vec()).expect("flag shape")
            })
        })
        .flatten();
    let raw_flags_for_predict_cow;
    let raw_flags_for_predict: &ArrayD<bool> =
        if preapplied_rows.is_some() && models.uses_fourier(row.field_id) {
            if let Some(flags) = materialized_raw_flags.as_ref() {
                flags
            } else {
                raw_flags_for_predict_cow =
                    borrow_flag_cell(&fallback_flags, ms, row.row_index, (inputs, index))?;
                match raw_flags_for_predict_cow.as_ref() {
                    ArrayValue::Bool(flags) if flags.shape() == data_shape.as_slice() => flags,
                    other => return Err(unsupported_shape("FLAG", other)),
                }
            }
        } else if let Some(flags) = owned_flags
            .as_ref()
            .or(borrowed_flags)
            .or(materialized_raw_flags.as_ref())
        {
            flags
        } else {
            raw_flags_for_predict_cow =
                borrow_flag_cell(&fallback_flags, ms, row.row_index, (inputs, index))?;
            match raw_flags_for_predict_cow.as_ref() {
                ArrayValue::Bool(flags) => flags,
                other => return Err(unsupported_shape("FLAG", other)),
            }
        };

    let uvw_cow = inputs.cell("UVW", index);
    let mut predicted = models.predict(
        ms,
        row,
        &layout.correlations,
        raw_flags_for_predict,
        uvw_cow.as_deref(),
    )?;

    let clone_model_col = || -> Result<Option<ArrayD<Complex32>>, GainSolveError> {
        if !reads_model {
            return Ok(None);
        }
        let model = input_cell(ms, row.row_index, (inputs, index), "MODEL_DATA")?;
        match model.as_ref() {
            ArrayValue::Complex32(m) if m.shape() == data_shape.as_slice() => Ok(Some(m.clone())),
            other => Err(unsupported_shape("MODEL_DATA", other)),
        }
    };

    let mut rotated = rotation
        .map(|state| {
            if predicted.is_none() {
                predicted = clone_model_col()?;
            }
            samples::rotate_model(
                ms,
                row,
                state,
                &layout.correlations,
                options.point_stokes,
                predicted.as_mut(),
            )
        })
        .transpose()?
        .flatten();

    if let Some(forward) = preapplied_rows.and_then(|rows| rows.model.as_ref()) {
        let rotated_point = rotated.take();
        let model = match predicted.take() {
            Some(m) => m,
            None => clone_model_col()?.unwrap_or_else(|| {
                point_model_fortran(
                    &data_shape,
                    &layout.correlations,
                    options.point_stokes,
                    rotated_point.as_deref(),
                )
            }),
        };
        let current_flags_cow;
        let current_flags: &ArrayD<bool> = if let Some(flags) = owned_flags
            .as_ref()
            .or(borrowed_flags)
            .or(materialized_raw_flags.as_ref())
        {
            flags
        } else {
            current_flags_cow =
                borrow_flag_cell(&fallback_flags, ms, row.row_index, (inputs, index))?;
            match current_flags_cow.as_ref() {
                ArrayValue::Bool(flags) => flags,
                other => return Err(unsupported_shape("FLAG", other)),
            }
        };
        let (corrupted, model_flags) = forward
            .corrupt_packed(
                row.row_index,
                &layout.correlations,
                model,
                current_flags,
                &mut worker.model_geometry,
                &mut worker.model_scratch,
                &mut worker.model_chunk,
            )
            .map_err(prior_error)?;
        predicted = Some(corrupted);
        if let Some(model_flags) = model_flags {
            owned_flags = Some(model_flags);
        }
    }

    if let Some(predicted) = &predicted
        && predicted.shape() != data_shape.as_slice()
    {
        return Err(GainSolveError::UnsupportedParameterShape {
            path: "<virtual model visibility>".to_string(),
            shape: predicted.shape().to_vec(),
        });
    }

    Ok(PreparedStreamingRow {
        borrowed_data,
        owned_data,
        borrowed_flags,
        owned_flags,
        weights,
        predicted,
        rotated,
    })
}

#[allow(clippy::too_many_arguments)]
fn accumulate_prepared_row(
    group: &mut SolveAccumulator,
    ms: &MeasurementSet,
    row: &SelectedSolveRow,
    index: usize,
    inputs: &SolveInputBatch,
    prepared: &PreparedStreamingRow<'_>,
    layout: &SolveRowLayout,
    models: &crate::solve::model::ModelInputs,
    channel_bin_widths: &BTreeMap<i32, usize>,
    options: &SolveGroupOptions,
    flags_buf: &mut Vec<bool>,
) -> Result<(), GainSolveError> {
    let data_cow;
    let (data_view, data_dim): (ArrayView2<'_, Complex32>, IxDyn) =
        if let Some(data) = prepared.owned_data.as_ref().or(prepared.borrowed_data) {
            (two_dimensional(data), data.raw_dim())
        } else if let Some((shape, slice)) = inputs.packed_complex32("DATA", index) {
            (fortran_view2(shape, slice), IxDyn(&shape))
        } else {
            data_cow = input_cell(ms, row.row_index, (inputs, index), "DATA")?;
            match data_cow.as_ref() {
                ArrayValue::Complex32(data) => (two_dimensional(data), data.raw_dim()),
                other => return Err(unsupported_shape("DATA", other)),
            }
        };
    let flags_cow;
    let flags_view: ArrayView2<'_, bool> =
        if let Some(flags) = prepared.owned_flags.as_ref().or(prepared.borrowed_flags) {
            two_dimensional(flags)
        } else if let Some((shape, slice)) = inputs.packed_bool("FLAG", index) {
            fortran_view2(shape, slice)
        } else {
            flags_cow = input_cell(ms, row.row_index, (inputs, index), "FLAG")?;
            match flags_cow.as_ref() {
                ArrayValue::Bool(flags) => two_dimensional(flags),
                other => return Err(unsupported_shape("FLAG", other)),
            }
        };
    let model_cow;
    let model_view: Option<ArrayView2<'_, Complex32>> =
        if let Some(pred) = prepared.predicted.as_ref() {
            Some(two_dimensional(pred))
        } else if models.reads_column(row.field_id) {
            if let Some((shape, slice)) = inputs.packed_complex32("MODEL_DATA", index) {
                Some(fortran_view2(shape, slice))
            } else {
                model_cow = input_cell(ms, row.row_index, (inputs, index), "MODEL_DATA")?;
                match model_cow.as_ref() {
                    ArrayValue::Complex32(model) => Some(two_dimensional(model)),
                    other => return Err(unsupported_shape("MODEL_DATA", other)),
                }
            }
        } else {
            None
        };
    let scalar_weight_view;
    let weights_view: ArrayView2<'_, f32> = match &prepared.weights {
        RowWeights::Scalar { len, values } => {
            scalar_weight_view = ArrayView2::from_shape((*len, 1).f(), &values[..*len])
                .expect("scalar weight shape");
            scalar_weight_view
                .broadcast((data_dim[0], data_dim[1]))
                .expect("checked receptor/channel weight shape")
        }
        RowWeights::Array(arr) => arr
            .broadcast(data_dim)
            .expect("checked receptor/channel weight shape")
            .into_dimensionality::<Ix2>()
            .expect("checked two-dimensional"),
    };
    let samples = SolveSamples {
        data: data_view,
        flags: flags_view,
        weights: weights_view,
        model: model_view,
        point_model: prepared.rotated.as_deref(),
    };
    let bin_weights_cow;
    let bin_weights = match inputs.polynomial_bin_weights(index) {
        Some(bw) => {
            bin_weights_cow = bw;
            match bin_weights_cow.as_ref() {
                ArrayValue::Float32(weights) if weights.shape() == data_view.shape() => {
                    Some(two_dimensional(weights))
                }
                other => return Err(unsupported_shape("WEIGHT_SPECTRUM", other)),
            }
        }
        None => None,
    };
    let channels = SelectedChannels {
        indices: &layout.channels,
        all_channels: layout.all_channels,
        bin_width: channel_bin_widths.get(&row.data_spw_id).copied(),
        excluded: &layout.excluded,
        bin_weights,
    };
    let sample_row = SolveSampleRow::of(row);
    group.observe_selected_samples_with_scratch(
        &sample_row,
        &samples,
        &layout.correlations,
        channels,
        options,
        flags_buf,
    )
}

fn pre_populate_layouts(
    ms: &MeasurementSet,
    batch: &[BucketedRow<'_>],
    inputs: &SolveInputBatch,
    preapplied_rows: Option<&PreappliedRows>,
    options: &SolveGroupOptions,
    layouts: &mut SolveRowLayouts<'_>,
) -> Result<bool, GainSolveError> {
    let mut seen: HashMap<i32, (usize, Option<&casa_ms::ChannelSelection>)> = HashMap::new();
    for (index, &(row, _, _)) in batch.iter().enumerate() {
        let Some([_, channel_count]) = inputs.cell_shape("DATA", index).or_else(|| {
            let cached = preapplied_rows?.data.get(&row.row_index)?;
            match &cached.corrected_data {
                ArrayValue::Complex32(arr) if arr.ndim() == 2 => {
                    Some([arr.shape()[0], arr.shape()[1]])
                }
                _ => None,
            }
        }) else {
            return Ok(false);
        };
        if let Some(&(prev_chans, prev_sel)) = seen.get(&row.data_desc_id) {
            if prev_chans != channel_count || prev_sel != row.channel_selection.as_ref() {
                return Ok(false);
            }
            continue;
        }
        seen.insert(
            row.data_desc_id,
            (channel_count, row.channel_selection.as_ref()),
        );
        let layout = match layouts.by_ddid.entry(row.data_desc_id) {
            std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
            std::collections::hash_map::Entry::Vacant(entry) => entry.insert(SolveRowLayout {
                correlations: correlation_types_for_ddid(ms, row.data_desc_id)?,
                channel_count: 0,
                selection: None,
                channels: Vec::new(),
                excluded: Vec::new(),
                all_channels: false,
            }),
        };
        if layout.channel_count != channel_count || layout.selection != row.channel_selection {
            layout.select_channels(row, channel_count, options.legacy_chan_selection())?;
        }
    }
    Ok(true)
}

/// Fixed baseline shard count for one large group. It is independent of the
/// host's core count, so the merge order, and therefore the caltable, is the
/// same on every machine. Each baseline's samples stay in one shard in input
/// order; only the group totals (`total_interval`, time centroids and the
/// running per-baseline sums merged batch by batch) are reassociated, so this
/// path agrees with the serial one to rounding, not bitwise.
const BASELINE_SHARDS: usize = 8;

#[inline]
fn baseline_shard(ant1: i32, ant2: i32, shard_count: usize) -> usize {
    let h = (ant1 as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15)
        ^ (ant2 as u64).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    (h as usize) % shard_count
}

/// Persistent baseline shards kept across batches so small-group solves
/// (`solint='inf'`, `'60s'`, etc.) merge shard HashMaps once at the end rather
/// than once per batch.
#[derive(Default)]
pub(super) struct PersistentBaselineShards {
    by_group: BTreeMap<(SolveBaseKey, SolveBucketKey), Vec<Option<SolveAccumulator>>>,
}

impl PersistentBaselineShards {
    fn flush_key(
        &mut self,
        groups: &mut BTreeMap<(SolveBaseKey, SolveBucketKey), SolveAccumulator>,
        key: &(SolveBaseKey, SolveBucketKey),
        gain_type: GainType,
    ) -> Result<(), GainSolveError> {
        let Some(shards) = self.by_group.remove(key) else {
            return Ok(());
        };
        let Some(group) = groups.get_mut(key) else {
            return Ok(());
        };
        for shard in shards.into_iter().flatten() {
            group.merge_from_shard(shard, gain_type)?;
        }
        Ok(())
    }

    pub(super) fn flush_all(
        &mut self,
        groups: &mut BTreeMap<(SolveBaseKey, SolveBucketKey), SolveAccumulator>,
        gain_type: GainType,
    ) -> Result<(), GainSolveError> {
        let pending = std::mem::take(&mut self.by_group);
        for (key, shards) in pending {
            let Some(group) = groups.get_mut(&key) else {
                continue;
            };
            for shard in shards.into_iter().flatten() {
                group.merge_from_shard(shard, gain_type)?;
            }
        }
        Ok(())
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn try_consume_batch_parallel(
    ms: &MeasurementSet,
    batch: &[BucketedRow<'_>],
    inputs: &SolveInputBatch,
    preapplied_rows: Option<&PreappliedRows>,
    options: &SolveGroupOptions,
    layouts: &mut SolveRowLayouts<'_>,
    groups: &mut BTreeMap<(SolveBaseKey, SolveBucketKey), SolveAccumulator>,
    seed_buffers: &BTreeMap<(SolveBaseKey, SolveBucketKey), FirstTBuffer>,
    seed_combined_g: bool,
    max_workers: Option<usize>,
    prior_pool: &SolvePriorPool,
    persistent_shards: &mut PersistentBaselineShards,
) -> Result<bool, GainSolveError> {
    let eligible = batch.len() >= 64
        && max_workers != Some(1)
        && !options.polynomial_bandpass
        && !matches!(
            options.input_rows,
            SolveInputRows::LegacyAdditivePolynomial | SolveInputRows::LegacyBaseline
        );
    if !eligible || !pre_populate_layouts(ms, batch, inputs, preapplied_rows, options, layouts)? {
        return Ok(false);
    }

    let num_threads = rayon::current_num_threads().max(1);
    let chunk_size = (batch.len() / (num_threads * 2).max(1)).clamp(16, 128);
    let by_ddid = &layouts.by_ddid;
    let models = layouts.models;
    let rotation = layouts.rotation.as_ref();
    let channel_bin_widths = layouts.channel_bin_widths;

    let chunk_results: Result<Vec<Vec<PreparedStreamingRow>>, GainSolveError> = batch
        .par_chunks(chunk_size)
        .enumerate()
        .map_init(
            || prior_pool.checkout(),
            |worker, (chunk_idx, chunk)| {
                let base = chunk_idx * chunk_size;
                let mut out = Vec::with_capacity(chunk.len());
                for (offset, &(row, _, _)) in chunk.iter().enumerate() {
                    let layout = &by_ddid[&row.data_desc_id];
                    out.push(prepare_streaming_row(
                        ms,
                        row,
                        base + offset,
                        inputs,
                        layout,
                        preapplied_rows,
                        options,
                        models,
                        rotation,
                        worker,
                    )?);
                }
                Ok(out)
            },
        )
        .collect();
    let prepared: Vec<PreparedStreamingRow> = chunk_results?.into_iter().flatten().collect();

    let mut by_group: BTreeMap<(SolveBaseKey, SolveBucketKey), Vec<usize>> = BTreeMap::new();
    for (index, &(row, base_key, bucket_key)) in batch.iter().enumerate() {
        let key = (base_key, bucket_key);
        let group = groups.entry(key).or_insert_with(|| {
            let buffer = seed_buffers.get(&key);
            let mut group = SolveAccumulator::new(
                row.field_id,
                buffer.map_or(row.data_spw_id, |first| first.spw_id),
                buffer.map_or(row.observation_id, |first| first.observation_id),
            );
            group.first_t_buffer = buffer.copied();
            group.first_g_graphs = seed_combined_g.then(Box::default);
            group.direct_gain = options.input_rows.tracks_gather().then(Default::default);
            group
        });
        group.apply_bucket_identity(row, options);
        if options.input_rows.is_baseline() {
            group
                .baseline_correlation_counts
                .insert(by_ddid[&row.data_desc_id].correlations.len());
        }
        by_group.entry(key).or_default().push(index);
    }

    if by_group.len() >= 4 {
        for key in by_group.keys() {
            persistent_shards.flush_key(groups, key, options.gain_type)?;
        }
        let mut work: Vec<(&mut SolveAccumulator, Vec<usize>)> = Vec::with_capacity(by_group.len());
        for (key, group) in groups.iter_mut() {
            if let Some(indices) = by_group.remove(key) {
                work.push((group, indices));
            }
        }
        work.into_par_iter()
            .try_for_each_init(Vec::new, |flags_buf, (group, indices)| {
                for idx in indices {
                    let row = batch[idx].0;
                    let layout = &by_ddid[&row.data_desc_id];
                    accumulate_prepared_row(
                        group,
                        ms,
                        row,
                        idx,
                        inputs,
                        &prepared[idx],
                        layout,
                        models,
                        channel_bin_widths,
                        options,
                        flags_buf,
                    )?;
                    if matches!(options.input_rows, SolveInputRows::GatherOnlyTool { .. })
                        && (group.attempted || group.gather_attempted())
                    {
                        return Err(GainSolveError::GatherOnlyCannotFit);
                    }
                }
                Ok::<_, GainSolveError>(())
            })?;
    } else {
        let can_shard_baselines = options.gain_type != GainType::GSpline
            && options.preaverage_max_span.is_none()
            && !options.input_rows.tracks_gather()
            && !options.input_rows.is_accor()
            && !options.input_rows.is_fringe()
            && options.input_rows != SolveInputRows::GainTool;
        let shard_count = BASELINE_SHARDS;
        let mut flags_buf = Vec::new();
        for (key, indices) in by_group {
            let group = groups.get_mut(&key).expect("inserted group");
            if can_shard_baselines
                && (indices.len() >= 128 || persistent_shards.by_group.contains_key(&key))
            {
                let mut shards: Vec<Vec<usize>> = vec![Vec::new(); shard_count];
                for idx in indices {
                    let row = batch[idx].0;
                    shards[baseline_shard(row.antenna1, row.antenna2, shard_count)].push(idx);
                }
                let base_field = group.field_id;
                let base_spw = group.spw_id;
                let base_obs = group.observation_id;
                let first_t = group.first_t_buffer;
                let shard_slots = persistent_shards
                    .by_group
                    .entry(key)
                    .or_insert_with(|| (0..shard_count).map(|_| None).collect());
                shard_slots
                    .par_iter_mut()
                    .zip(shards.into_par_iter())
                    .filter(|(_, s)| !s.is_empty())
                    .try_for_each_init(Vec::new, |shard_flags, (slot, shard_indices)| {
                        let acc = slot.get_or_insert_with(|| {
                            let mut fresh = SolveAccumulator::new(base_field, base_spw, base_obs);
                            fresh.first_t_buffer = first_t;
                            fresh
                        });
                        for idx in shard_indices {
                            let row = batch[idx].0;
                            let layout = &by_ddid[&row.data_desc_id];
                            accumulate_prepared_row(
                                acc,
                                ms,
                                row,
                                idx,
                                inputs,
                                &prepared[idx],
                                layout,
                                models,
                                channel_bin_widths,
                                options,
                                shard_flags,
                            )?;
                        }
                        Ok::<_, GainSolveError>(())
                    })?;
            } else {
                for idx in indices {
                    let row = batch[idx].0;
                    let layout = &by_ddid[&row.data_desc_id];
                    accumulate_prepared_row(
                        group,
                        ms,
                        row,
                        idx,
                        inputs,
                        &prepared[idx],
                        layout,
                        models,
                        channel_bin_widths,
                        options,
                        &mut flags_buf,
                    )?;
                    if matches!(options.input_rows, SolveInputRows::GatherOnlyTool { .. })
                        && (group.attempted || group.gather_attempted())
                    {
                        return Err(GainSolveError::GatherOnlyCannotFit);
                    }
                }
            }
        }
    }

    Ok(true)
}

impl SolveAccumulator {
    pub(super) fn merge_from_shard(
        &mut self,
        other: Self,
        gain_type: GainType,
    ) -> Result<(), GainSolveError> {
        if other.sample_rows == 0 {
            return Ok(());
        }
        if !gain_type.is_delay()
            && self.sample_rows > 0
            && self.solution_channels != other.solution_channels
        {
            return Err(GainSolveError::UnsupportedParameterShape {
                path: "<measurement-set DATA>".to_string(),
                shape: vec![other.solution_channels],
            });
        }
        self.min_time = self.min_time.min(other.min_time);
        self.max_time = self.max_time.max(other.max_time);
        for bits in other.unique_time_bits {
            if self.unique_time_bits.insert(bits) {
                self.unique_time_sum += f64::from_bits(bits);
                self.unique_time_count += 1;
            }
        }
        self.total_interval += other.total_interval;
        if self.sample_rows == 0 {
            self.single_parallel_hand = other.single_parallel_hand;
        } else {
            self.single_parallel_hand &= other.single_parallel_hand;
        }
        self.sample_rows += other.sample_rows;
        self.legacy_parallel_hands[0] |= other.legacy_parallel_hands[0];
        self.legacy_parallel_hands[1] |= other.legacy_parallel_hands[1];
        self.parallel_hands = self.parallel_hands.max(other.parallel_hands);
        self.field_ids.extend(other.field_ids);
        self.scan_numbers.extend(other.scan_numbers);
        self.antenna_ids.extend(other.antenna_ids);
        self.solution_channels = self.solution_channels.max(other.solution_channels);
        self.baseline_correlation_counts
            .extend(other.baseline_correlation_counts);
        self.attempted |= other.attempted;
        for (baseline, centroid) in other.baseline_centroids {
            match self.baseline_centroids.entry(baseline) {
                std::collections::hash_map::Entry::Vacant(entry) => {
                    entry.insert(centroid);
                }
                std::collections::hash_map::Entry::Occupied(mut entry) => {
                    entry.get_mut().merge(centroid);
                }
            }
        }
        if self.receptor_accumulations.len() < other.receptor_accumulations.len() {
            self.receptor_accumulations
                .resize_with(other.receptor_accumulations.len(), HashMap::new);
        }
        for (mine, theirs) in self
            .receptor_accumulations
            .iter_mut()
            .zip(other.receptor_accumulations)
        {
            for (key, channels) in theirs {
                let entries = mine.entry(key).or_insert_with(|| {
                    vec![super::samples::SolveEdgeAccumulation::default(); channels.len()]
                });
                for (entry, accumulation) in entries.iter_mut().zip(channels) {
                    entry.merge(accumulation);
                }
            }
        }
        Ok(())
    }

    pub(super) fn bandpass_centroid(
        &self,
        weights: HashMap<super::time::AveragedBaseline, f64>,
    ) -> f64 {
        let mut baselines = weights.into_iter().collect::<Vec<_>>();
        baselines.sort_unstable_by_key(|(baseline, _)| {
            (
                baseline.field_id,
                baseline.data_desc_id,
                baseline.start_bits,
                baseline.antennas,
            )
        });
        // SDBList::aggregateTimeCentroid uses absolute epochs. Rounding at
        // an integration boundary decides which two solutions CASA blends.
        let mut sum = 0.0;
        let mut total = 0.0;
        for buffer in baselines.chunk_by(|(left, _), (right, _)| {
            (left.field_id, left.data_desc_id, left.start_bits)
                == (right.field_id, right.data_desc_id, right.start_bits)
        }) {
            let mut buffer_sum = 0.0;
            let mut buffer_total = 0.0;
            for (baseline, weight) in buffer {
                let Some(time) = self
                    .baseline_centroids
                    .get(baseline)
                    .map(|time| time.baseline_time())
                else {
                    continue;
                };
                let weight = f64::from(*weight as f32);
                buffer_sum += weight * time;
                buffer_total += weight;
            }
            sum += buffer_sum;
            total += buffer_total;
        }
        if total > 0.0 {
            sum / total
        } else {
            self.aggregate_time()
        }
    }

    /// Add `other`'s accumulation, of the same group, to this one before
    /// [`Self::finalize_for_solve`], as if its samples had been observed
    /// here: the fragment work units of the MSv2/MSv4 trial accumulate apart
    /// and merge before the group closes. Sums change order, so results
    /// agree to rounding, not bitwise.
    #[cfg(test)]
    pub(crate) fn merge(&mut self, other: Self) {
        self.min_time = self.min_time.min(other.min_time);
        self.max_time = self.max_time.max(other.max_time);
        for bits in other.unique_time_bits {
            if self.unique_time_bits.insert(bits) {
                self.unique_time_sum += f64::from_bits(bits);
                self.unique_time_count += 1;
            }
        }
        self.total_interval += other.total_interval;
        self.sample_rows += other.sample_rows;
        self.field_ids.extend(other.field_ids);
        self.scan_numbers.extend(other.scan_numbers);
        self.antenna_ids.extend(other.antenna_ids);
        self.solution_channels = self.solution_channels.max(other.solution_channels);
        self.baseline_correlation_counts
            .extend(other.baseline_correlation_counts);
        self.attempted |= other.attempted;
        for (baseline, centroid) in other.baseline_centroids {
            self.baseline_centroids
                .entry(baseline)
                .or_default()
                .merge(centroid);
        }
        if self.receptor_accumulations.len() < other.receptor_accumulations.len() {
            self.receptor_accumulations
                .resize_with(other.receptor_accumulations.len(), HashMap::new);
        }
        for (mine, theirs) in self
            .receptor_accumulations
            .iter_mut()
            .zip(other.receptor_accumulations)
        {
            for (key, channels) in theirs {
                let entries = mine.entry(key).or_insert_with(|| {
                    vec![super::samples::SolveEdgeAccumulation::default(); channels.len()]
                });
                for (entry, accumulation) in entries.iter_mut().zip(channels) {
                    entry.merge(accumulation);
                }
            }
        }
    }

    /// Entries the accumulation's sets and maps hold: its state grows with
    /// the group's distinct times, antennas, baselines and baseline
    /// correlations, not with its samples.
    #[cfg(test)]
    pub(crate) fn state_entries(&self) -> usize {
        self.unique_time_bits.len()
            + self.scan_numbers.len()
            + self.antenna_ids.len()
            + self.baseline_centroids.len()
            + self
                .receptor_accumulations
                .iter()
                .flat_map(HashMap::values)
                .map(Vec::len)
                .sum::<usize>()
    }

    /// The mean of the interval's distinct TIMEs (`SDBList::aggregateTime`,
    /// CASA's TIME when no sample carries weight).
    pub(crate) fn aggregate_time(&self) -> f64 {
        if self.unique_time_count > 0 {
            self.unique_time_sum / self.unique_time_count as f64
        } else {
            (self.min_time + self.max_time) / 2.0
        }
    }
}
