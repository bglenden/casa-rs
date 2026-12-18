// SPDX-License-Identifier: LGPL-3.0-or-later
//! Streaming prior evaluation and parallel batch accumulation for calibration solves.

use std::collections::{BTreeMap, HashMap};

use casa_core::{ArrayValue, Complex32};
use casa_ms::MeasurementSet;
use ndarray::{ArrayD, Ix2, IxDyn, ShapeBuilder};
use rayon::prelude::*;

use crate::execute::{EvaluatedApplyRow, PreappliedRows, RowGeometryCache, shared_channel_flags};

use super::inputs::{SolveInputBatch, input_cell};
use super::samples::{self, SolveRowLayout, SolveRowLayouts, two_dimensional};
use super::time::{FirstTBuffer, SolveInputRows};
use super::weights::solve_weights;
use super::{
    BucketedRow, GainSolveError, GainType, SelectedChannels, SelectedSolveRow, SolveAccumulator,
    SolveBaseKey, SolveBucketKey, SolveGroupOptions, SolveSampleRow, SolveSamples,
    correlation_types_for_ddid, unsupported_shape,
};

pub(super) struct PreparedStreamingRow {
    owned_data: Option<ArrayD<Complex32>>,
    owned_flags: Option<ArrayD<bool>>,
    weights: ArrayD<f32>,
    predicted: Option<ArrayD<Complex32>>,
    rotated: Option<Vec<Complex32>>,
}

fn prior_error(source: crate::apply::ApplyExecutionError) -> GainSolveError {
    GainSolveError::PriorCalibrationApply {
        source: Box::new(source),
    }
}

fn point_model_fortran(
    shape: &[usize],
    correlations: &[i32],
    stokes: [f32; 4],
) -> ArrayD<Complex32> {
    let ncorr = shape[0];
    let nchan = shape[1];
    let mut out = Vec::with_capacity(ncorr * nchan);
    if ncorr <= 4 {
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
    weights: ArrayD<f32>,
    mut factors: ArrayD<f32>,
    data_dim: &IxDyn,
) -> ArrayD<f32> {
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
                return factors;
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
            return factors;
        }
    }
    &weights
        .broadcast(data_dim.clone())
        .expect("checked weight shape")
        * &factors
}

#[allow(clippy::too_many_arguments)]
pub(super) fn prepare_streaming_row(
    ms: &MeasurementSet,
    row: &SelectedSolveRow,
    index: usize,
    inputs: &SolveInputBatch,
    layout: &SolveRowLayout,
    preapplied_rows: Option<&PreappliedRows>,
    options: &SolveGroupOptions,
    models: &crate::solve::model::ModelInputs,
    rotation: Option<&crate::execute::ParallacticAngleState>,
    data_geometry: &mut RowGeometryCache,
    model_geometry: &mut RowGeometryCache,
) -> Result<PreparedStreamingRow, GainSolveError> {
    let raw_data_val = input_cell(ms, row.row_index, (inputs, index), "DATA")?;
    let raw_flags_val = input_cell(ms, row.row_index, (inputs, index), "FLAG")?;

    let evaluated: Option<EvaluatedApplyRow> =
        if let Some(data_prior) = preapplied_rows.and_then(|rows| rows.data_prior.as_ref()) {
            data_prior
                .correct_with_geometry(
                    row.row_index,
                    &layout.correlations,
                    raw_data_val,
                    raw_flags_val,
                    data_geometry,
                )
                .map_err(prior_error)?
        } else {
            None
        };

    let (owned_data, mut owned_flags, weight_factors) = match evaluated {
        Some(ev) => {
            let ArrayValue::Complex32(data) = ev.corrected_data else {
                return Err(unsupported_shape("DATA", &ev.corrected_data));
            };
            let ArrayValue::Bool(flags) = ev.flags else {
                return Err(unsupported_shape("FLAG", &ev.flags));
            };
            (Some(data), Some(flags), ev.weight_factors)
        }
        None => {
            let owned_flags = if preapplied_rows.is_some_and(|rows| rows.share_input_flags) {
                match shared_channel_flags(raw_flags_val) {
                    Some(ArrayValue::Bool(flags)) => Some(flags),
                    _ => None,
                }
            } else {
                None
            };
            (None, owned_flags, None)
        }
    };

    let data_ref: &ArrayD<Complex32> = match owned_data.as_ref() {
        Some(data) => data,
        None => match raw_data_val {
            ArrayValue::Complex32(data) => data,
            other => return Err(unsupported_shape("DATA", other)),
        },
    };
    let flags_ref: &ArrayD<bool> = match owned_flags.as_ref() {
        Some(flags) => flags,
        None => match raw_flags_val {
            ArrayValue::Bool(flags) => flags,
            other => return Err(unsupported_shape("FLAG", other)),
        },
    };
    if data_ref.ndim() != 2 || data_ref.shape() != flags_ref.shape() {
        return Err(GainSolveError::UnsupportedParameterShape {
            path: "<measurement-set row>".to_string(),
            shape: data_ref.shape().to_vec(),
        });
    }
    let data_shape = data_ref.shape().to_vec();
    let data_dim = data_ref.raw_dim();

    let model_col = if models.reads_column(row.field_id) {
        let model = input_cell(ms, row.row_index, (inputs, index), "MODEL_DATA")?;
        match model {
            ArrayValue::Complex32(model) if model.shape() == data_shape.as_slice() => Some(model),
            other => return Err(unsupported_shape("MODEL_DATA", other)),
        }
    } else {
        None
    };

    let mut weights = solve_weights(ms, row.row_index, &data_shape, (inputs, index))?;
    if let Some(factors) = weight_factors {
        if factors.shape() != data_shape.as_slice() {
            return Err(GainSolveError::UnsupportedParameterShape {
                path: "<pre-applied weight factors>".to_string(),
                shape: factors.shape().to_vec(),
            });
        }
        weights = multiply_weights_by_factors(weights, factors, &data_dim);
    }

    if row.flag_row {
        owned_flags = Some(ArrayD::from_elem(data_dim.f(), true));
    }

    let raw_flags_for_predict: &ArrayD<bool> =
        if preapplied_rows.is_some() && models.uses_fourier(row.field_id) {
            match raw_flags_val {
                ArrayValue::Bool(flags) if flags.shape() == data_shape.as_slice() => flags,
                other => return Err(unsupported_shape("FLAG", other)),
            }
        } else {
            match owned_flags.as_ref() {
                Some(flags) => flags,
                None => match raw_flags_val {
                    ArrayValue::Bool(flags) => flags,
                    other => return Err(unsupported_shape("FLAG", other)),
                },
            }
        };

    let mut predicted = models.predict(
        ms,
        row,
        &layout.correlations,
        raw_flags_for_predict,
        inputs.cell("UVW", index),
    )?;

    let rotated = rotation
        .map(|state| {
            if predicted.is_none() {
                predicted = model_col.cloned();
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
        let model = predicted
            .take()
            .or_else(|| model_col.cloned())
            .unwrap_or_else(|| {
                point_model_fortran(&data_shape, &layout.correlations, options.point_stokes)
            });
        let current_flags: &ArrayD<bool> = match owned_flags.as_ref() {
            Some(flags) => flags,
            None => match raw_flags_val {
                ArrayValue::Bool(flags) => flags,
                other => return Err(unsupported_shape("FLAG", other)),
            },
        };
        let (corrupted, model_flags) = forward
            .corrupt_with_geometry(
                row.row_index,
                &layout.correlations,
                model,
                current_flags,
                model_geometry,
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
        owned_data,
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
    prepared: &PreparedStreamingRow,
    layout: &SolveRowLayout,
    models: &crate::solve::model::ModelInputs,
    channel_bin_widths: &BTreeMap<i32, usize>,
    options: &SolveGroupOptions,
) -> Result<(), GainSolveError> {
    let data: &ArrayD<Complex32> = match prepared.owned_data.as_ref() {
        Some(data) => data,
        None => match input_cell(ms, row.row_index, (inputs, index), "DATA")? {
            ArrayValue::Complex32(data) => data,
            other => return Err(unsupported_shape("DATA", other)),
        },
    };
    let flags: &ArrayD<bool> = match prepared.owned_flags.as_ref() {
        Some(flags) => flags,
        None => match input_cell(ms, row.row_index, (inputs, index), "FLAG")? {
            ArrayValue::Bool(flags) => flags,
            other => return Err(unsupported_shape("FLAG", other)),
        },
    };
    let model_col = if prepared.predicted.is_none() && models.reads_column(row.field_id) {
        match input_cell(ms, row.row_index, (inputs, index), "MODEL_DATA")? {
            ArrayValue::Complex32(model) => Some(model),
            other => return Err(unsupported_shape("MODEL_DATA", other)),
        }
    } else {
        None
    };
    let model_view = prepared
        .predicted
        .as_ref()
        .or(model_col)
        .map(two_dimensional);
    let samples = SolveSamples {
        data: two_dimensional(data),
        flags: two_dimensional(flags),
        weights: prepared
            .weights
            .broadcast(data.raw_dim())
            .expect("checked receptor/channel weight shape")
            .into_dimensionality::<Ix2>()
            .expect("checked two-dimensional"),
        model: model_view,
        point_model: prepared.rotated.as_deref(),
    };
    let bin_weights = match inputs.polynomial_bin_weights(index) {
        Some(ArrayValue::Float32(weights)) if weights.shape() == data.shape() => {
            Some(two_dimensional(weights))
        }
        Some(other) => return Err(unsupported_shape("WEIGHT_SPECTRUM", other)),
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
    group.observe_selected_samples(
        &sample_row,
        &samples,
        &layout.correlations,
        channels,
        options,
    )
}

fn pre_populate_layouts(
    ms: &MeasurementSet,
    batch: &[BucketedRow<'_>],
    inputs: &SolveInputBatch,
    options: &SolveGroupOptions,
    layouts: &mut SolveRowLayouts<'_>,
) -> Result<bool, GainSolveError> {
    let mut seen: HashMap<i32, (usize, Option<&casa_ms::ChannelSelection>)> = HashMap::new();
    for (index, &(row, _, _)) in batch.iter().enumerate() {
        let data_val = input_cell(ms, row.row_index, (inputs, index), "DATA")?;
        let ArrayValue::Complex32(data) = data_val else {
            return Ok(false);
        };
        if data.ndim() != 2 {
            return Ok(false);
        }
        let channel_count = data.shape()[1];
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
) -> Result<bool, GainSolveError> {
    let eligible = batch.len() >= 64
        && max_workers != Some(1)
        && !options.polynomial_bandpass
        && !matches!(
            options.input_rows,
            SolveInputRows::LegacyAdditivePolynomial | SolveInputRows::LegacyBaseline
        )
        && preapplied_rows.is_none_or(|rows| rows.data.is_empty());
    if !eligible || !pre_populate_layouts(ms, batch, inputs, options, layouts)? {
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
            || (RowGeometryCache::default(), RowGeometryCache::default()),
            |(data_geometry, model_geometry), (chunk_idx, chunk)| {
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
                        data_geometry,
                        model_geometry,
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
        let mut work: Vec<(&mut SolveAccumulator, Vec<usize>)> = Vec::with_capacity(by_group.len());
        for (key, group) in groups.iter_mut() {
            if let Some(indices) = by_group.remove(key) {
                work.push((group, indices));
            }
        }
        work.into_par_iter().try_for_each(|(group, indices)| {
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
        for (key, indices) in by_group {
            let group = groups.get_mut(&key).expect("inserted group");
            if can_shard_baselines && indices.len() >= 128 {
                let mut shards: Vec<Vec<usize>> = vec![Vec::new(); shard_count];
                for idx in indices {
                    let row = batch[idx].0;
                    shards[baseline_shard(row.antenna1, row.antenna2, shard_count)].push(idx);
                }
                let base_field = group.field_id;
                let base_spw = group.spw_id;
                let base_obs = group.observation_id;
                let first_t = group.first_t_buffer;
                let shard_accs: Result<Vec<SolveAccumulator>, GainSolveError> = shards
                    .into_par_iter()
                    .filter(|s| !s.is_empty())
                    .map(|shard_indices| {
                        let mut acc = SolveAccumulator::new(base_field, base_spw, base_obs);
                        acc.first_t_buffer = first_t;
                        for idx in shard_indices {
                            let row = batch[idx].0;
                            let layout = &by_ddid[&row.data_desc_id];
                            accumulate_prepared_row(
                                &mut acc,
                                ms,
                                row,
                                idx,
                                inputs,
                                &prepared[idx],
                                layout,
                                models,
                                channel_bin_widths,
                                options,
                            )?;
                        }
                        Ok(acc)
                    })
                    .collect();
                for shard in shard_accs? {
                    group.merge_from_shard(shard, options.gain_type)?;
                }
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
