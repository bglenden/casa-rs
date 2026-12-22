// SPDX-License-Identifier: LGPL-3.0-or-later
//! Bounded observation batches, projected pointings and Stokes I spectra.
use super::{TotalPowerError, TotalPowerRequest, failure, pointing};
use crate::RunContext;
use casa_core::measures::MeasuresProvider;
use casa_imaging_runtime::{
    Demand, Reservation, admit,
    pass::{WORKER_STACK_BYTES, WorkerTeam},
};
use casa_imaging_singledish::{Pointing, SpectrumBlock, TotalPowerGrid, weights_from_spectra};
use casa_observation::{
    AccessRequest, BatchBuffers, CorrelationRequest, FieldSelection, Grouping, Observation,
    PartitionId, ReadEvent, Roles, TimeSelection, VisibilityBatch, WeightRequest,
};
use ndarray::{ArrayView2, ArrayView3};
use std::sync::Arc;

const BATCH_BYTES: usize = 4 << 20;
// Only the beam estimator retains samples across batches. Admit the vector's
// next capacity before growing it, capped at 128 MiB (5,592,405 Pointings).
const MAX_SAMPLING_BYTES: usize = 128 << 20;

pub(super) fn grid(
    observation: &dyn Observation,
    request: &TotalPowerRequest,
    context: &RunContext,
    partitions: &[PartitionId],
    measures: &Arc<dyn MeasuresProvider>,
    grid: &mut TotalPowerGrid,
) -> Result<
    (
        Vec<Pointing>,
        Reservation,
        Option<casa_core::measures::epoch::MEpoch>,
    ),
    TotalPowerError,
> {
    let workers = context.policy.workers(&context.host).min(
        request
            .channels
            .len()
            .saturating_mul(request.size[1])
            .max(1),
    );
    // Two traversal buffers, real values, flags, weights and row/pixel maps,
    // one bounded POINTING window and its input buffers. Pointing splines,
    // projected rows and retained sampling have separate reservations.
    let mut memory = admit(
        &context.host,
        &context.policy,
        &Demand {
            phase: "total-power streaming and worker team",
            memory: (8 * BATCH_BYTES
                + 2 * (8 << 20)
                + if workers > 1 {
                    workers * (WORKER_STACK_BYTES + 65536)
                } else {
                    0
                }) as u64,
        },
    )
    .map_err(failure)?;
    let team = WorkerTeam::new(workers).map_err(failure)?;
    let mut sampling = Vec::new();
    let mut first_moving_pixel: Option<[f64; 2]> = None;
    let mut date = None;
    let channel_map: Vec<_> = (0..request.channels.len()).map(Some).collect();
    let mut values_buf: Vec<f32> = Vec::new();
    let mut flags_buf: Vec<bool> = Vec::new();
    let mut weights_buf: Vec<f32> = Vec::new();
    let mut row_flags_buf: Vec<bool> = Vec::new();
    let mut correlation_map: Vec<Option<usize>> = Vec::new();
    let fields_sel = if request.fields.is_empty() {
        FieldSelection::All
    } else {
        FieldSelection::Only(request.fields.clone())
    };
    for &partition in partitions {
        let current = observation.catalogue().partition(partition);
        let group = ["corrected", "float", "base"]
            .into_iter()
            .find_map(|name| current.data_group(name).map(|(_, group)| group))
            .ok_or_else(|| failure("no total-power data group"))?;
        let access = AccessRequest {
            partitions: vec![partition],
            data_group: group.name.clone(),
            roles: Roles {
                values: true,
                flags: true,
                weights: true,
                uvw: false,
                time_centroid: false,
                interval: true,
                exposure: false,
                scan: false,
            },
            weights: WeightRequest::Stored,
            channels: request.channels.clone(),
            times: TimeSelection::All,
            fields: fields_sel.clone(),
            correlations: CorrelationRequest::ALL,
            grouping: Grouping::None,
            batch_bytes: BATCH_BYTES,
        };
        let mut traversal = observation.bind_read(&access).map_err(failure)?;
        let mut buffers = BatchBuffers::default();
        while let Some(event) = traversal.next(&mut buffers).map_err(failure)? {
            if context.cancel.is_cancelled() {
                return Err(failure("cancelled while gridding"));
            }
            let ReadEvent::Batch(batch) = event else {
                continue;
            };
            if date.is_none() {
                date = Some(batch.time.get(0));
            }
            let projection = pointing::pixels(
                observation,
                &batch,
                &request.direction,
                measures,
                &request.antennas,
                &request.fields,
                request.moving_source,
                &mut first_moving_pixel,
                context,
                &team,
            )?;
            let (pixels, pointings) = projection.value;
            let needed = sampling.len() + pointings.len();
            if needed > sampling.capacity() {
                let limit = MAX_SAMPLING_BYTES / size_of::<Pointing>();
                if needed > limit {
                    return Err(failure("raster sampling exceeds its admitted memory"));
                }
                let capacity = needed.next_power_of_two().min(limit);
                let extra = admit(
                    &context.host,
                    &context.policy,
                    &Demand {
                        phase: "total-power raster sampling growth",
                        memory: ((capacity - sampling.capacity()) * size_of::<Pointing>()) as u64,
                    },
                )
                .map_err(failure)?;
                memory.join(extra);
                sampling.reserve_exact(capacity - sampling.len());
            }
            sampling.extend(pointings);
            let dim = extract_batch_buffers(
                &batch,
                &team,
                &mut values_buf,
                &mut flags_buf,
                &mut weights_buf,
                &mut row_flags_buf,
            )?;
            correlation_map.clear();
            correlation_map.resize(batch.correlations.len(), Some(0));
            let values_view = ArrayView3::from_shape(dim, &values_buf).map_err(failure)?;
            let flags_view = ArrayView3::from_shape(dim, &flags_buf).map_err(failure)?;
            let weights_view =
                ArrayView2::from_shape((dim.0, dim.1), &weights_buf).map_err(failure)?;
            grid.grid(
                &SpectrumBlock {
                    pixels: &pixels,
                    values: values_view,
                    flags: flags_view,
                    row_flags: &row_flags_buf,
                    weights: weights_view,
                    channel_map: &channel_map,
                    correlation_map: &correlation_map,
                },
                &team,
            )
            .map_err(failure)?;
        }
    }
    // The outcome keeps its coordinate records and selected-partition metadata.
    memory.retain((sampling.capacity() * size_of::<Pointing>()) as u64);
    Ok((sampling, memory, date))
}

#[inline]
fn combine_stokes_weight(w0: f32, w1: f32) -> f32 {
    let denominator = w0 + w1;
    if denominator.abs() < f32::MIN_POSITIVE {
        0.0
    } else {
        4.0 * (w0 * w1) / denominator
    }
}

/// Fused single-pass extraction of real values, validity flags, combined
/// Stokes I weights and auto-correlation row flags into caller-owned buffers.
fn extract_batch_buffers(
    batch: &VisibilityBatch<'_>,
    team: &WorkerTeam,
    values_out: &mut Vec<f32>,
    flags_out: &mut Vec<bool>,
    weights_out: &mut Vec<f32>,
    row_flags_out: &mut Vec<bool>,
) -> Result<(usize, usize, usize), TotalPowerError> {
    let values = batch
        .group
        .values
        .ok_or_else(|| failure("missing values"))?;
    let raw_weights = batch
        .group
        .weights
        .ok_or_else(|| failure("missing weights"))?;
    let raw_flags = batch.group.flags;
    let dim @ (samples, channels, correlations) = values.dim();
    if correlations != 1 && correlations != 2 {
        // Delegate unsupported correlation counts to the canonical error message.
        weights_from_spectra(raw_weights).map_err(failure)?;
    }
    let total = samples * channels * correlations;
    values_out.resize(total, 0.0);
    flags_out.resize(total, false);
    weights_out.resize(samples * channels, 0.0);
    row_flags_out.resize(samples, false);

    let per_time = batch.samples_per_time();
    let baselines = batch.baselines;
    let v_slice = values.as_slice();
    let f_slice = raw_flags.as_ref().and_then(|f| f.as_slice());
    let w_slice = raw_weights.as_slice();
    let w_strides = raw_weights.strides();
    let row_elems = channels * correlations;

    let fill_row = |sample: usize,
                    v_dst: &mut [f32],
                    f_dst: &mut [bool],
                    w_dst: &mut [f32],
                    rf_dst: &mut bool| {
        *rf_dst = !baselines[sample % per_time].is_auto();
        let row_off = sample * row_elems;
        if let (Some(vs), Some(fs), Some(ws)) = (v_slice, f_slice, w_slice) {
            let v_src = &vs[row_off..row_off + row_elems];
            let f_src = &fs[row_off..row_off + row_elems];
            let w_src = &ws[row_off..row_off + row_elems];
            if correlations == 1 {
                for ch in 0..channels {
                    let v = v_src[ch];
                    let w = w_src[ch];
                    v_dst[ch] = v.re;
                    f_dst[ch] = f_src[ch] || !v.is_finite() || !w.is_finite();
                    w_dst[ch] = w;
                }
            } else {
                for (ch, w_slot) in w_dst.iter_mut().enumerate().take(channels) {
                    let i0 = ch * 2;
                    let i1 = i0 + 1;
                    let (v0, v1) = (v_src[i0], v_src[i1]);
                    let (w0, w1) = (w_src[i0], w_src[i1]);
                    v_dst[i0] = v0.re;
                    v_dst[i1] = v1.re;
                    f_dst[i0] = f_src[i0] || !v0.is_finite() || !w0.is_finite();
                    f_dst[i1] = f_src[i1] || !v1.is_finite() || !w1.is_finite();
                    *w_slot = combine_stokes_weight(w0, w1);
                }
            }
            return;
        }
        // Broadcast-weight (zero channel stride) or non-contiguous view path.
        if let (Some(vs), Some(fs)) = (v_slice, f_slice)
            && w_strides[1] == 0
            && w_strides[2] == 1
        {
            let v_src = &vs[row_off..row_off + row_elems];
            let f_src = &fs[row_off..row_off + row_elems];
            if correlations == 1 {
                let w = raw_weights[[sample, 0, 0]];
                let w_bad = !w.is_finite();
                for ch in 0..channels {
                    let v = v_src[ch];
                    v_dst[ch] = v.re;
                    f_dst[ch] = f_src[ch] || !v.is_finite() || w_bad;
                    w_dst[ch] = w;
                }
            } else {
                let (w0, w1) = (raw_weights[[sample, 0, 0]], raw_weights[[sample, 0, 1]]);
                let (w0_bad, w1_bad) = (!w0.is_finite(), !w1.is_finite());
                let combined_w = combine_stokes_weight(w0, w1);
                for (ch, w_slot) in w_dst.iter_mut().enumerate().take(channels) {
                    let i0 = ch * 2;
                    let i1 = i0 + 1;
                    let (v0, v1) = (v_src[i0], v_src[i1]);
                    v_dst[i0] = v0.re;
                    v_dst[i1] = v1.re;
                    f_dst[i0] = f_src[i0] || !v0.is_finite() || w0_bad;
                    f_dst[i1] = f_src[i1] || !v1.is_finite() || w1_bad;
                    *w_slot = combined_w;
                }
            }
            return;
        }
        for (ch, w_slot) in w_dst.iter_mut().enumerate() {
            if correlations == 1 {
                let v = values[[sample, ch, 0]];
                let w = raw_weights[[sample, ch, 0]];
                let f = raw_flags.is_some_and(|flags| flags[[sample, ch, 0]]);
                v_dst[ch] = v.re;
                f_dst[ch] = f || !v.is_finite() || !w.is_finite();
                *w_slot = w;
            } else {
                let i0 = ch * 2;
                let i1 = i0 + 1;
                let (v0, v1) = (values[[sample, ch, 0]], values[[sample, ch, 1]]);
                let (w0, w1) = (raw_weights[[sample, ch, 0]], raw_weights[[sample, ch, 1]]);
                let f0 = raw_flags.is_some_and(|flags| flags[[sample, ch, 0]]);
                let f1 = raw_flags.is_some_and(|flags| flags[[sample, ch, 1]]);
                v_dst[i0] = v0.re;
                v_dst[i1] = v1.re;
                f_dst[i0] = f0 || !v0.is_finite() || !w0.is_finite();
                f_dst[i1] = f1 || !v1.is_finite() || !w1.is_finite();
                *w_slot = combine_stokes_weight(w0, w1);
            }
        }
    };

    if team.workers() > 1 && samples >= 64 && row_elems > 0 {
        let chunk_rows = samples.div_ceil(team.workers());
        let mut jobs: Vec<_> = values_out
            .chunks_mut(chunk_rows * row_elems)
            .zip(flags_out.chunks_mut(chunk_rows * row_elems))
            .zip(weights_out.chunks_mut(chunk_rows * channels))
            .zip(row_flags_out.chunks_mut(chunk_rows))
            .enumerate()
            .map(|(idx, (((v, f), w), rf))| (idx * chunk_rows, v, f, w, rf))
            .collect();
        team.for_each_mut(&mut jobs, |_, (base, v_c, f_c, w_c, rf_c)| {
            for (local, rf_slot) in rf_c.iter_mut().enumerate() {
                fill_row(
                    *base + local,
                    &mut v_c[local * row_elems..(local + 1) * row_elems],
                    &mut f_c[local * row_elems..(local + 1) * row_elems],
                    &mut w_c[local * channels..(local + 1) * channels],
                    rf_slot,
                );
            }
            Ok::<_, TotalPowerError>(())
        })?;
    } else {
        for (sample, rf_slot) in row_flags_out.iter_mut().enumerate() {
            fill_row(
                sample,
                &mut values_out[sample * row_elems..(sample + 1) * row_elems],
                &mut flags_out[sample * row_elems..(sample + 1) * row_elems],
                &mut weights_out[sample * channels..(sample + 1) * channels],
                rf_slot,
            );
        }
    }
    Ok(dim)
}
