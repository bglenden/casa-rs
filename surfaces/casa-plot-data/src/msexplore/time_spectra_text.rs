// SPDX-License-Identifier: LGPL-3.0-or-later
//! Bounded-memory wave scheduling and streamed text export for averaged PlotMS
//! spectra.

use std::collections::HashMap;
use std::ops::Range;

use casa_core::Complex32;
use casa_ms::MeasurementSet;
use casa_mstransform::{TimeUvwAverage, sigma_from_weight, weight_from_sigma};
use rayon::prelude::*;

use super::plotms_ordinates::{TimeProjection, VisibilityTimeBounds, channel_visibility_mean};
use super::time_spectra::{BatchAccum, StreamCtx, accumulate_batch_only, prepare_stream_ctx};
use super::time_spectra_columns::{Batch, BlockColumns, Plan, Shape, stream_block_rows};
use super::time_spectra_spectral::{
    BatchSumsConfig, BufferTimeTracker, FrameConversionCache, TimeChannelSlot, WeightedSum,
    eligible, has_uniform_frequency_frame_ids,
};
use super::time_spectra_wave::TimeSumSoa32;
use super::{MsAxis, MsExploreSpec, MsPlotPreset, PlotMsInput, VisibilityColumnProjection};

const HOST_MEMORY_FALLBACK_BYTES: usize = 2 * 1024 * 1024 * 1024;
const PLANNED_WAVE_MIN_BYTES: usize = 64 * 1024 * 1024;
const PLANNED_WAVE_MAX_BYTES: usize = 256 * 1024 * 1024;
const PLANNED_WAVE_MAX_PARALLEL: usize = 4;

#[allow(clippy::too_many_arguments)]
pub(super) fn project_time_channel_single_bin(
    slots: &TimeSumSoa32,
    group: usize,
    start: usize,
    bin_len: usize,
    corr_idx: usize,
    n_sel_corr: usize,
    observed: bool,
    equal_channel_means: bool,
    axis: MsAxis,
) -> Option<f64> {
    let g_val = group * slots.row_stride;
    let g_bit = group * slots.bit_stride;
    let mut sum = Complex32::default();
    let mut total = 0.0_f32;
    let mut visibility_weight = 0.0_f32;
    let mut any_present = false;
    for k in 0..bin_len {
        let cell = (start + k) * n_sel_corr + corr_idx;
        if (slots.present[g_bit + (cell >> 3)] & (1u8 << (cell & 7))) == 0 {
            continue;
        }
        any_present = true;
        let idx = g_val + cell;
        let raw_w = slots.weight[idx];
        let post_w = if observed {
            weight_from_sigma(sigma_from_weight(raw_w))
        } else {
            raw_w
        };
        visibility_weight += post_w;
        let w = if equal_channel_means { 1.0 } else { post_w };
        let (mut re, mut im) = (slots.sum_re[idx], slots.sum_im[idx]);
        // AveragingTvi2 keeps the accumulated value for a nonpositive weight.
        if raw_w > 0.0 {
            re /= raw_w;
            im /= raw_w;
        }
        sum += Complex32::new(re, im) * w;
        total += w;
    }
    if !any_present || visibility_weight == 0.0 || visibility_weight.is_nan() {
        return None;
    }
    let mean = channel_visibility_mean(sum, total, true);
    Some(VisibilityColumnProjection::vector_axis_value(axis, mean))
}

/// Exact byte size of the `BatchSums` accumulator for one batch.
pub(super) fn batch_sums_bytes(
    cfg: BatchSumsConfig,
    total_bin_channels: usize,
    n_bins: usize,
    n_sel_corr: usize,
    groups: usize,
) -> usize {
    if cfg.uses_time_channel_single() {
        TimeSumSoa32::group_byte_size(total_bin_channels.saturating_mul(n_sel_corr))
            .unwrap_or(usize::MAX)
            .saturating_mul(groups)
    } else if cfg.use_time_channel {
        groups
            .saturating_mul(total_bin_channels)
            .saturating_mul(n_sel_corr)
            .saturating_mul(size_of::<TimeChannelSlot>())
    } else if cfg.use_time_projection && cfg.projection.is_none() {
        TimeSumSoa32::group_byte_size(n_bins.saturating_mul(n_sel_corr))
            .unwrap_or(usize::MAX)
            .saturating_mul(groups)
    } else if cfg.use_time_projection {
        groups
            .saturating_mul(n_bins)
            .saturating_mul(n_sel_corr)
            .saturating_mul(size_of::<Option<TimeProjection>>())
    } else {
        groups
            .saturating_mul(n_bins)
            .saturating_mul(n_sel_corr)
            .saturating_mul(size_of::<WeightedSum>())
    }
}

/// Counting law for planned PlotMS batch waves:
/// `wave_budget = clamp(host_ram / 16, 64 MiB, 256 MiB)`.
///
/// Each wave packs consecutive batches while
/// `sum_{b in wave} (acc_bytes(b) + io_bytes(b)) <= wave_budget` and
/// `wave.len() <= min(rayon_threads, 4)`, always admitting at least one batch
/// so a single reduction group larger than `wave_budget` still makes progress.
/// Concurrent batches inside a wave use single-buffered chunk reads, while a
/// singleton wave may overlap chunk I/O and accumulation (`<= 2` chunks).
pub(super) fn planned_wave_budget_bytes() -> usize {
    let host =
        casa_ms::selection::system_physical_memory_bytes().unwrap_or(HOST_MEMORY_FALLBACK_BYTES);
    (host / 16).clamp(PLANNED_WAVE_MIN_BYTES, PLANNED_WAVE_MAX_BYTES)
}

pub(super) fn planned_wave_max_parallel() -> usize {
    rayon::current_num_threads().clamp(1, PLANNED_WAVE_MAX_PARALLEL)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn batch_working_bytes(
    cfg: BatchSumsConfig,
    block_cols: BlockColumns,
    shape: &Shape,
    batch: &Batch,
    need_uvw: bool,
    need_spectral_acc: bool,
    per_bin_spectral: bool,
    need_group_times: bool,
) -> usize {
    let acc_bytes = batch_sums_bytes(
        cfg,
        shape.spectral.total_bin_channels(),
        shape.spectral.bins.len(),
        shape.correlations.len(),
        batch.groups,
    );
    let uvw_bytes = if need_uvw {
        batch.groups.saturating_mul(size_of::<TimeUvwAverage>())
    } else {
        0
    };
    let spectral_bytes = if !need_spectral_acc {
        0
    } else if per_bin_spectral {
        batch
            .groups
            .saturating_mul(shape.spectral.bins.len())
            .saturating_mul(size_of::<f64>())
            .saturating_add(batch.groups.saturating_mul(size_of::<usize>()))
    } else {
        batch
            .groups
            .saturating_mul(size_of::<f64>() + size_of::<usize>())
    };
    let group_time_bytes = if need_group_times {
        batch
            .groups
            .saturating_mul(size_of::<Option<VisibilityTimeBounds>>())
    } else {
        0
    };
    let chunk_rows = batch
        .range
        .len()
        .min(stream_block_rows(shape.ncorr, shape.nchan));
    // DATA (Complex32 = 8 B) + FLAG (<= 1 B) + optional MODEL (8 B) + optional spectra (4 B each).
    let sample_bytes = 9usize
        + usize::from(block_cols.model.is_some()) * 8
        + usize::from(block_cols.has_weight_spectrum) * 4
        + usize::from(block_cols.has_sigma_spectrum) * 4;
    let io_bytes = chunk_rows
        .saturating_mul(shape.ncorr)
        .saturating_mul(shape.nchan)
        .saturating_mul(sample_bytes);
    acc_bytes
        .saturating_add(uvw_bytes)
        .saturating_add(spectral_bytes)
        .saturating_add(group_time_bytes)
        .saturating_add(io_bytes)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn plan_batch_waves_with_budget(
    batches: &[Batch],
    shapes: &HashMap<usize, Shape>,
    cfg: BatchSumsConfig,
    block_cols: BlockColumns,
    need_uvw: bool,
    need_spectral_acc: bool,
    per_bin_spectral: bool,
    need_group_times: bool,
    max_parallel: usize,
    wave_budget: usize,
) -> Vec<Range<usize>> {
    let max_par = max_parallel.max(1);
    let mut waves = Vec::new();
    let mut start = 0usize;
    while start < batches.len() {
        let mut end = start + 1;
        let first_bytes = batch_working_bytes(
            cfg,
            block_cols,
            &shapes[&batches[start].description],
            &batches[start],
            need_uvw,
            need_spectral_acc,
            per_bin_spectral,
            need_group_times,
        );
        let mut used_bytes = first_bytes;
        while end < batches.len() && (end - start) < max_par {
            let next_bytes = batch_working_bytes(
                cfg,
                block_cols,
                &shapes[&batches[end].description],
                &batches[end],
                need_uvw,
                need_spectral_acc,
                per_bin_spectral,
                need_group_times,
            );
            if used_bytes.saturating_add(next_bytes) > wave_budget {
                break;
            }
            used_bytes = used_bytes.saturating_add(next_bytes);
            end += 1;
        }
        waves.push(start..end);
        start = end;
    }
    waves
}

/// One streamed PlotMS averaged point ready for text export.
pub struct PlotMsTextPoint<'a> {
    /// Unscaled X coordinate in the axis's native units (`Hz` for Frequency, `km/s` for Velocity).
    pub x: f64,
    /// Y coordinate in the axis's native units.
    pub y: f64,
    /// Display channel index (native channel or averaged bin ordinal).
    pub channel: usize,
    /// Scan number reported for the point.
    pub scan: i32,
    /// Field ID reported for the point.
    pub field: i32,
    /// First antenna ID.
    pub ant1: i32,
    /// Second antenna ID.
    pub ant2: i32,
    /// Averaged MJD timestamp in seconds.
    pub time_s: f64,
    /// Reporting frequency in GHz (converted to the requested frame when active).
    pub frequency_ghz: f64,
    /// Spectral window ID.
    pub window: i32,
    /// Polarization label (for example `"XX"`).
    pub pol: &'a str,
    /// Observation ID.
    pub observation: i32,
}

/// Consumer for bounded-memory streamed PlotMS text exports.
pub trait PlotMsTextSink {
    /// Start a new non-empty panel (`panel_index` is 0-based among emitted panels).
    fn begin_panel(
        &mut self,
        panel_index: usize,
        x_axis: MsAxis,
        y_axis: MsAxis,
    ) -> Result<(), String>;

    /// Write one point belonging to the current panel.
    fn write_point(&mut self, point: PlotMsTextPoint<'_>) -> Result<(), String>;
}

/// Stream an eligible binned time-averaged PlotMS text export directly to
/// `sink` in exact PlotMS order while keeping memory bounded by active
/// reduction waves. Returns `Ok(None)` when the request falls outside the
/// streamed binned-text contract and should use the inline fallback.
pub(super) fn stream_text(
    ms: &MeasurementSet,
    spec: &MsExploreSpec,
    input: &PlotMsInput<'_>,
    verbose: bool,
    panel_limit: usize,
    sink: &mut impl PlotMsTextSink,
) -> Result<Option<()>, String> {
    let [plot] = spec.plots.as_slice() else {
        return Ok(None);
    };
    if spec.max_plot_points != usize::MAX
        || input.time_bins.is_none()
        || plot.averaging.avgbaseline
        || !eligible(ms, plot, input)
    {
        return Ok(None);
    }
    spec.validate_with_plotms(false, false, true)?;
    let setup = prepare_stream_ctx(ms, plot, input, verbose)?;
    let field = ms.field().map_err(|e| e.to_string())?;
    let windows = ms.spectral_window().map_err(|e| e.to_string())?;
    let ctx = setup.as_ctx(ms, plot, input, &field, &windows);
    let bins = input.time_bins.expect("checked above");
    let need_buffer_times =
        setup.spectral.need_freq_transform || (verbose && ctx.use_time_projection);
    let need_group_times = verbose && !ctx.use_time_projection;
    let need_freq = setup.spectral.need_freq || verbose;
    let Some(plan) = Plan::new_binned(
        ms,
        spec,
        input,
        bins,
        need_freq,
        need_buffer_times,
        setup.use_time_channel,
        setup.use_direct_single,
    )?
    else {
        return Ok(None);
    };
    if plot.x_axis == MsAxis::UvWave
        && !has_uniform_frequency_frame_ids(ms, plan.shapes.values().map(|s| s.window))
    {
        return Ok(None);
    }
    let need_uvw = matches!(plot.x_axis, MsAxis::UvWave | MsAxis::UvDistance);
    let mut frame_cache = FrameConversionCache::new(setup.spectral.target_ref);
    let mut buffer_tracker = need_buffer_times.then(|| BufferTimeTracker::new(bins));
    let wave_budget = planned_wave_budget_bytes();
    let max_par = planned_wave_max_parallel();
    let cfg = ctx.batches_cfg();
    let use_buffer_scan_field = verbose
        && ctx.use_time_projection
        && !input.extended_derived
        && (plot.averaging.avgscan || plot.averaging.avgfield)
        && matches!(
            plot.x_axis,
            MsAxis::Channel | MsAxis::Frequency | MsAxis::Velocity
        );

    let mut emitted_panels = 0usize;
    let max_panels = if plot.iteration.iteraxis.is_some() {
        panel_limit
    } else {
        1
    };
    for (_, batches) in &plan.panels {
        if emitted_panels >= max_panels {
            break;
        }
        let mut panel_started = false;
        let waves = plan_batch_waves_with_budget(
            batches,
            &plan.shapes,
            cfg,
            ctx.block_cols,
            need_uvw,
            false,
            false,
            need_group_times,
            max_par,
            wave_budget,
        );
        for wave in waves {
            let slice = &batches[wave];
            let results = if slice.len() == 1 {
                vec![accumulate_batch_only(
                    &ctx,
                    &plan,
                    &slice[0],
                    need_buffer_times,
                    need_group_times,
                    true,
                )?]
            } else {
                slice
                    .par_iter()
                    .map(|b| {
                        accumulate_batch_only(
                            &ctx,
                            &plan,
                            b,
                            need_buffer_times,
                            need_group_times,
                            false,
                        )
                    })
                    .collect::<Result<Vec<_>, String>>()?
            };
            for (batch, mut acc) in slice.iter().zip(results) {
                if let (Some(global), Some(local)) =
                    (buffer_tracker.as_mut(), acc.buffer_tracker.take())
                {
                    global.merge(local);
                }
                let shape = &plan.shapes[&batch.description];
                flush_text_batch(
                    &ctx,
                    shape,
                    batch,
                    &acc,
                    &mut frame_cache,
                    buffer_tracker.as_ref(),
                    verbose,
                    use_buffer_scan_field,
                    emitted_panels,
                    &mut panel_started,
                    sink,
                )?;
                if let (Some(global), Some(&last_slot)) =
                    (buffer_tracker.as_mut(), batch.group_first_slots.last())
                {
                    global.prune_ended_before(bins.group(last_slot) + 1);
                }
            }
        }
        if panel_started {
            emitted_panels += 1;
        }
    }
    if emitted_panels == 0 {
        let combined_vector_average = plot.averaging.avgchannel.is_some_and(|w| w > 1);
        if combined_vector_average {
            return Err(
                "empty MeasurementSet plots after channel and time averaging are pending #1032"
                    .into(),
            );
        }
        return Err(format!(
            "{} produced no unflagged visibility points for the current selection",
            plot.preset
                .map(MsPlotPreset::display_name)
                .unwrap_or("Requested plot")
        ));
    }
    Ok(Some(()))
}

#[allow(clippy::too_many_arguments)]
fn flush_text_batch(
    ctx: &StreamCtx<'_>,
    shape: &Shape,
    batch: &Batch,
    acc: &BatchAccum<'_>,
    frame_cache: &mut FrameConversionCache,
    buffer_tracker: Option<&BufferTimeTracker<'_>>,
    verbose: bool,
    use_buffer_scan_field: bool,
    panel_index: usize,
    panel_started: &mut bool,
    sink: &mut impl PlotMsTextSink,
) -> Result<(), String> {
    let bins = ctx.bins.expect("stream_text requires time_bins");
    let n_sel_corr = shape.correlations.len();
    let x_axis = ctx.plot.x_axis;
    let y_axis = ctx.plot.y_axis();
    let fields = ctx.meta.fields.as_deref();
    let scans = ctx.meta.scans.as_deref();
    let ant1s = ctx.meta.ant1.as_deref();
    let ant2s = ctx.meta.ant2.as_deref();
    let observations = ctx.meta.observations.as_deref();
    let times = ctx.meta.times.as_deref();
    let uvws = acc.uvws.as_deref();
    let group_times = acc.group_times.as_deref();

    for g in 0..batch.groups {
        let uvw = uvws.map(|u| u[g].mean());
        let first_slot = batch.group_first_slots[g];
        let time_group = bins.group(first_slot);
        let buffer_time = if let (Some(tracker), Some(ts)) = (buffer_tracker, times) {
            Some(tracker.buffer_time(time_group, ts[first_slot]))
        } else {
            None
        };
        let conv = if ctx.spectral.need_freq_transform {
            if let (Some(bt), Some(src_ref), Some(flds)) =
                (buffer_time, shape.spectral.freq_source_ref, fields)
            {
                frame_cache.get(ctx.ms, src_ref, flds[first_slot], bt)?
            } else {
                None
            }
        } else {
            None
        };
        let (scan, field, ant1, ant2, observation, time_s) = if verbose {
            let flds = fields.expect("verbose fields");
            let scns = scans.expect("verbose scans");
            let (scan, field) = if use_buffer_scan_field {
                let buf_start = buffer_tracker
                    .and_then(|t| t.buffer_start_of(time_group))
                    .unwrap_or(time_group);
                let buf_slot = bins.first_row_slot(buf_start);
                (scns[buf_slot], flds[buf_slot])
            } else {
                (scns[first_slot], flds[first_slot])
            };
            let fallback_time = times.expect("verbose times")[first_slot];
            let time_s = if let Some(bt) = buffer_time {
                bt
            } else if let Some(gt) = group_times {
                gt[g]
                    .as_ref()
                    .and_then(VisibilityTimeBounds::midpoint)
                    .unwrap_or(fallback_time)
            } else {
                fallback_time
            };
            (
                scan,
                field,
                ant1s.expect("verbose ant1")[first_slot],
                ant2s.expect("verbose ant2")[first_slot],
                observations.expect("verbose obs")[first_slot],
                time_s,
            )
        } else {
            (0, 0, 0, 0, 0, 0.0)
        };

        for ci in 0..shape.spectral.bins.len() {
            let (x_raw, _) = ctx.x_coords(shape, ci, uvw, conv)?;
            let frequency_ghz = if verbose {
                let src_hz = shape.spectral.bin_freq_hz[ci];
                let freq_hz = conv.map_or(src_hz, |c| c.conv.convert_hz(src_hz));
                freq_hz / 1e9
            } else {
                0.0
            };
            let channel = shape.spectral.bins[ci].display_channel();
            for ki in 0..n_sel_corr {
                let Some(value) = acc.sums.project(
                    &shape.spectral,
                    n_sel_corr,
                    g,
                    ci,
                    ki,
                    y_axis,
                    ctx.zero_invalid_weight,
                ) else {
                    continue;
                };
                if !*panel_started {
                    sink.begin_panel(panel_index, x_axis, y_axis)?;
                    *panel_started = true;
                }
                let pol = shape.corr_labels.get(ki).map_or("?", String::as_str);
                sink.write_point(PlotMsTextPoint {
                    x: x_raw,
                    y: value,
                    channel,
                    scan,
                    field,
                    ant1,
                    ant2,
                    time_s,
                    frequency_ghz,
                    window: shape.window,
                    pol,
                    observation,
                })?;
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::msexplore::ChannelBin;
    use crate::msexplore::time_spectra_spectral::ChannelShape;

    fn dummy_shape(n_corr: usize, n_chan: usize, bin_width: usize) -> Shape {
        let bins: Vec<ChannelBin> = (0..n_chan / bin_width)
            .map(|ordinal| ChannelBin {
                start: ordinal * bin_width,
                end: (ordinal + 1) * bin_width,
                stride: 1,
                ordinal,
                averaged: bin_width > 1,
                selection: None,
                selection_width: 0,
            })
            .collect();
        Shape {
            window: 0,
            nchan: n_chan,
            ncorr: n_corr,
            spectral: ChannelShape::build(bins, n_chan, None, 0, None, true).unwrap(),
            correlations: (0..n_corr).collect(),
            corr_labels: (0..n_corr).map(|i| format!("P{i}")).collect(),
            is_identity_layout: bin_width == 1,
            is_identity_channels: true,
        }
    }

    #[test]
    fn planned_wave_budget_bounds_multi_batch_waves_and_admits_oversized_singleton() {
        let mut shapes = HashMap::new();
        shapes.insert(0usize, dummy_shape(2, 400, 5));
        let cfg = BatchSumsConfig {
            use_time_channel: true,
            use_time_projection: true,
            projection: None,
            observed_operands: [true, false],
            primary_is_observed: true,
            single_primary_weight: true,
            equal_channel_means: false,
        };
        let block_cols = BlockColumns {
            data: "DATA",
            model: None,
            need_calibrated: false,
            need_observed: true,
            use_spectra: true,
            has_weight_spectrum: false,
            has_sigma_spectrum: false,
        };
        // 8 batches: 7 normal (20 groups, 10 rows each) + 1 oversized (500 groups, 500 rows).
        let mut batches: Vec<Batch> = (0..7)
            .map(|i| Batch {
                description: 0,
                range: i * 10..(i + 1) * 10,
                groups: 20,
                group_first_slots: vec![0; 20],
            })
            .collect();
        batches.push(Batch {
            description: 0,
            range: 70..570,
            groups: 500,
            group_first_slots: vec![0; 500],
        });

        let normal_bytes = batch_working_bytes(
            cfg,
            block_cols,
            &shapes[&0],
            &batches[0],
            false,
            false,
            false,
            false,
        );
        let oversized_bytes = batch_working_bytes(
            cfg,
            block_cols,
            &shapes[&0],
            &batches[7],
            false,
            false,
            false,
            false,
        );
        // Budget admits at most 2 normal batches per wave; oversized batch exceeds budget.
        let budget = normal_bytes * 2 + normal_bytes / 2;
        assert!(oversized_bytes > budget);

        let waves = plan_batch_waves_with_budget(
            &batches, &shapes, cfg, block_cols, false, false, false, false, 4, budget,
        );
        // Expected waves: [0..2, 2..4, 4..6, 6..7, 7..8].
        assert_eq!(waves, vec![0..2, 2..4, 4..6, 6..7, 7..8]);
        for wave in &waves {
            assert!(!wave.is_empty());
            if wave.len() > 1 {
                assert!(wave.len() <= 4);
                let total: usize = batches[wave.clone()]
                    .iter()
                    .map(|b| {
                        batch_working_bytes(
                            cfg,
                            block_cols,
                            &shapes[&b.description],
                            b,
                            false,
                            false,
                            false,
                            false,
                        )
                    })
                    .sum();
                assert!(
                    total <= budget,
                    "wave {wave:?} exceeded budget: {total} > {budget}"
                );
            }
        }
    }

    #[test]
    fn buffer_time_tracker_prunes_completed_buffers_to_constant_retention() {
        // 200 sequential buffers of 3 groups each (600 groups total), processed
        // in 2-group batches so some buffers span batch boundaries.
        let buffers: Vec<Range<usize>> = (0..200).map(|i| (i * 3)..(i * 3 + 3)).collect();
        let mut global = BufferTimeTracker::from_buffers(&buffers);
        let mut max_retained = 0usize;
        for batch_start in (0..600).step_by(2) {
            let mut local = BufferTimeTracker::from_buffers(&buffers);
            for g in batch_start..batch_start + 2 {
                if local.is_buffer_start(g) {
                    local.observe(g, 5_000_000_000.0 + g as f64 * 10.0, 6.0, true);
                }
            }
            global.merge(local);
            for g in batch_start..batch_start + 2 {
                let buf_start = (g / 3) * 3;
                let expected = 5_000_000_000.0 + buf_start as f64 * 10.0;
                assert_eq!(global.buffer_time(g, -1.0), expected);
            }
            global.prune_ended_before(batch_start + 2);
            max_retained = max_retained.max(global.retained_buffers());
        }
        assert!(
            max_retained <= 1,
            "expected <= 1 retained active buffer after pruning, got {max_retained}"
        );
        assert_eq!(global.retained_buffers(), 0);
    }
}
