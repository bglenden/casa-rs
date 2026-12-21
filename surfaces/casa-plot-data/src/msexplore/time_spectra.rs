// SPDX-License-Identifier: LGPL-3.0-or-later
//! File-backed PlotMS figure streaming. Keeps the time planner, baseline
//! averaging, UVW weighting, and complex averaging arithmetic shared with
//! table export while holding bounded memory independent of MS size.

use std::collections::{BTreeMap, HashMap};
use std::path::Path;

use casa_core::{ArrayValue, Complex64};
use casa_ms::MeasurementSet;
use casa_mstransform::{PlotTimeGroups, TimeUvwAverage, WeightKind};
use ndarray::Ix2;

use super::plotms_columns;
use super::plotms_time_baselines::{Integration, TimeBaselineRow, TimeBaselineStatistics};
use super::time_spectra_columns::{
    Batch, BlockColumns, BlockVis, DerivedOp, DirectOutcome, FallbackReader, PackedVis, Plan,
    RowWeightBufs, STREAM_BLOCK_ROWS, SeriesSink, Shape, ShapeLoader, physical_data_column,
    push_finalized_panel, read_block_uvw, stream_block_rows,
};
use super::time_spectra_spectral::{
    BatchSums, BatchSumsConfig, BufferTimeTracker, CachedConversion, CompactScope,
    DENSE_BUCKET_LIMIT, DIRECT_BUCKETED_ACC_BYTES, DirectPlan, FrameConversionCache,
    GroupSpectralAcc, MetaColumns, ScopeDims, SpectralConfig, TimeBounds, WeightedSum, eligible,
    fallback_has_unflagged_input, for_each_meta_chunk, has_uniform_frequency_frame_ids,
    packed_has_unflagged_input, push_direct_single_identity_row, push_weighted_identity_row,
};
use super::{
    FloatGrid, MsAxis, MsColorAxis, MsExploreSpec, MsPlotPayload, MsPlotSpec, PlotMsInput,
    apply_page_header_lines, metres_to_wavelengths, spectral_layout, uvw_metres_coordinate,
    visibility_group,
};
use crate::{PlotLayerData, PlotPayloadWriter};

/// Figure layout and optional file-backed coordinates prepared together.
pub struct PlotMsFigureData {
    /// The complete inline payload or, for file-backed spectra, only the
    /// extrema used by the normal axis and panel layout calculations.
    pub layout: MsPlotPayload,
    /// Midnight reference for clock labels, when needed.
    pub clock_reference: Option<i64>,
    /// Per-panel, per-series binary point views, or empty for inline data.
    pub spectra: Vec<Vec<PlotLayerData>>,
}

impl PlotMsFigureData {
    /// Use the inline coordinates in the supplied payload.
    pub fn inline(layout: MsPlotPayload, clock_reference: Option<i64>) -> Self {
        Self {
            layout,
            clock_reference,
            spectra: Vec::new(),
        }
    }
}

struct StreamCtx<'a> {
    ms: &'a MeasurementSet,
    plot: &'a MsPlotSpec,
    input: &'a PlotMsInput<'a>,
    bins: Option<&'a PlotTimeGroups>,
    meta: &'a MetaColumns,
    field: &'a casa_ms::subtables::field::MsField<'a>,
    windows: &'a casa_ms::subtables::spectral_window::MsSpectralWindow<'a>,
    block_cols: BlockColumns,
    spectral: &'a SpectralConfig,
    derived: Option<DerivedOp>,
    use_operands: bool,
    data_weight_kind: WeightKind,
    model_weight_kind: WeightKind,
    primary_weight_kind: WeightKind,
    equal_channel_means: bool,
    use_time_projection: bool,
    use_time_channel: bool,
    zero_invalid_weight: bool,
    row_kind: WeightKind,
}

impl StreamCtx<'_> {
    fn x_coords(
        &self,
        shape: &Shape,
        bin_idx: usize,
        uvw: Option<[f64; 3]>,
        conv: Option<CachedConversion>,
    ) -> Result<(f64, f64), String> {
        match self.plot.x_axis {
            MsAxis::Channel => {
                let c = shape.spectral.bins[bin_idx].display_channel() as f64;
                Ok((c, c))
            }
            MsAxis::Frequency | MsAxis::Velocity => {
                super::time_spectra_spectral::spectral_x_coords(
                    self.spectral,
                    &shape.spectral,
                    bin_idx,
                    conv,
                )
            }
            MsAxis::UvDistance => {
                let m = uvw_metres_coordinate(MsAxis::UvDistance, uvw.expect("uvw present"));
                Ok((m, m))
            }
            MsAxis::UvWave => {
                let m = uvw_metres_coordinate(MsAxis::UvWave, uvw.expect("uvw present"));
                let w = metres_to_wavelengths(m, shape.spectral.bin_freq_hz[bin_idx]);
                Ok((w, w))
            }
            _ => unreachable!("checked by eligible"),
        }
    }

    fn series_id(&self, shape: &Shape, first_slot: usize, corr_idx: usize) -> (String, String) {
        if self.plot.color_by == MsColorAxis::None {
            return ("all".into(), "All data".into());
        }
        let f_id = self.meta.fields.as_ref().map_or(0, |v| v[first_slot]);
        let s_id = self.meta.scans.as_ref().map_or(0, |v| v[first_slot]);
        let corr_label = shape.corr_labels.get(corr_idx).map(String::as_str);
        visibility_group(
            self.plot.color_by,
            f_id,
            self.field,
            shape.window,
            self.windows,
            s_id,
            0,
            0,
            corr_label,
            None,
        )
    }

    fn batches_cfg(&self) -> BatchSumsConfig {
        BatchSumsConfig {
            use_time_channel: self.use_time_channel,
            use_time_projection: self.use_time_projection,
            projection: self
                .derived
                .filter(|_| self.use_operands)
                .map(DerivedOp::to_projection),
            observed_operands: [
                self.data_weight_kind == WeightKind::Observed,
                self.use_operands && self.model_weight_kind == WeightKind::Observed,
            ],
            primary_is_observed: self.primary_weight_kind == WeightKind::Observed,
            equal_channel_means: self.equal_channel_means,
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn observe_post_row(
        &self,
        shape: &Shape,
        slot: usize,
        group: usize,
        contributed: bool,
        need_uvw: bool,
        exact_unflagged: impl FnOnce() -> bool,
        frame_cache: &mut FrameConversionCache,
        spec_acc: &mut GroupSpectralAcc,
        buffer_tracker: &mut Option<BufferTimeTracker<'_>>,
    ) -> Result<bool, String> {
        if spec_acc.is_active() {
            spec_acc.observe_row(
                self.ms,
                frame_cache,
                shape.spectral.freq_source_ref.expect("source ref"),
                &shape.spectral.bin_freq_hz,
                group,
                self.meta.fields.as_deref().expect("fields")[slot],
                self.meta.times.as_deref().expect("times")[slot],
            )?;
        }
        let is_buf_start = buffer_tracker
            .as_ref()
            .is_some_and(|t| t.is_buffer_start(self.bins.expect("bins").group(slot)));
        let unflagged = if shape.spectral.has_dropped_channels && (need_uvw || is_buf_start) {
            exact_unflagged()
        } else {
            contributed
        };
        if let (Some(tracker), true) = (buffer_tracker.as_mut(), is_buf_start) {
            tracker.observe(
                self.bins.expect("bins").group(slot),
                self.meta.times.as_deref().expect("times")[slot],
                self.meta.intervals.as_deref().expect("intervals")[slot],
                unflagged,
            );
        }
        Ok(unflagged)
    }

    fn uvw_weight(&self, shape: &Shape, row_w: &RowWeightBufs) -> f64 {
        shape
            .correlations
            .iter()
            .map(|&c| f64::from(row_w.scalar_weight(self.row_kind, c)))
            .sum()
    }

    fn uvw_weight_slice(&self, shape: &Shape, row_w: &[f32]) -> f64 {
        shape
            .correlations
            .iter()
            .map(|&c| match self.row_kind {
                WeightKind::Unit => 1.0,
                _ => f64::from(row_w[c]),
            })
            .sum()
    }
}

#[allow(clippy::too_many_arguments)]
fn accumulate_packed_block(
    ctx: &StreamCtx<'_>,
    shape: &Shape,
    chunk: &[(usize, usize)],
    vis: &PackedVis,
    block_uvw: Option<&[[f64; 3]]>,
    row_w: &mut RowWeightBufs,
    sums: &mut BatchSums,
    uvws: &mut Option<Vec<TimeUvwAverage>>,
    frame_cache: &mut FrameConversionCache,
    spec_acc: &mut GroupSpectralAcc,
    buffer_tracker: &mut Option<BufferTimeTracker<'_>>,
) -> Result<usize, String> {
    let n_bins = shape.spectral.bins.len();
    let n_sel_corr = shape.correlations.len();
    let unit_data = ctx.data_weight_kind == WeightKind::Unit;
    let d_slice = vis.data.as_slice_memory_order().expect("checked layout");
    let m_slice = vis.model.as_ref().and_then(|m| m.as_slice_memory_order());
    let f_slice = vis.flags.as_slice_memory_order().expect("checked layout");
    let w_spec = vis
        .weight_spectrum
        .as_ref()
        .and_then(|s| s.as_slice_memory_order());
    let s_spec = vis
        .sigma_spectrum
        .as_ref()
        .and_then(|s| s.as_slice_memory_order());
    let (n_corr, n_chan) = (vis.n_corr, vis.n_chan);
    let row_stride = n_corr * n_chan;
    let ranges = ctx.input.channels.get(&shape.window).map(Vec::as_slice);
    let fast_direct = shape.is_identity_layout
        && ctx.derived.is_none()
        && !ctx.use_operands
        && !ctx.use_time_channel
        && matches!(sums, BatchSums::DirectSingle(_));
    let fast_weighted = shape.is_identity_layout
        && ctx.derived.is_none()
        && !ctx.use_operands
        && !ctx.use_time_channel
        && ctx.data_weight_kind == WeightKind::Calibrated
        && matches!(sums, BatchSums::Weighted(_));
    let mut rows_out = 0usize;
    for (r_idx, &(slot, group)) in chunk.iter().enumerate() {
        row_w.load(vis, r_idx)?;
        let r_base = r_idx * row_stride;
        let contributed = if fast_direct {
            let slots = sums.direct_single_mut().expect("checked");
            let g_base = group * row_stride;
            push_direct_single_identity_row(
                &mut slots[g_base..g_base + row_stride],
                &d_slice[r_base..r_base + row_stride],
                &f_slice[r_base..r_base + row_stride],
                n_corr,
                n_chan,
                ctx.data_weight_kind,
                w_spec.map(|s| &s[r_base..r_base + row_stride]),
                s_spec.map(|s| &s[r_base..r_base + row_stride]),
                &row_w.calibrated,
                &row_w.observed,
            )
        } else if fast_weighted {
            let slots = sums.weighted_mut().expect("checked");
            let g_base = group * row_stride;
            push_weighted_identity_row(
                &mut slots[g_base..g_base + row_stride],
                &d_slice[r_base..r_base + row_stride],
                &f_slice[r_base..r_base + row_stride],
                n_corr,
                n_chan,
                w_spec.map(|s| &s[r_base..r_base + row_stride]),
                &row_w.calibrated,
            )
        } else {
            let mut hit = false;
            for ci in 0..n_bins {
                let flat_start = shape.spectral.bin_offsets[ci];
                let bin_chans = shape.spectral.bin_channel_slice(ci);
                for (local_k, &chan) in bin_chans.iter().enumerate() {
                    for (ki, &corr) in shape.correlations.iter().enumerate() {
                        let idx = r_base + chan * n_corr + corr;
                        if f_slice[idx] {
                            continue;
                        }
                        hit = true;
                        let w_data =
                            row_w.sample_weight(ctx.data_weight_kind, w_spec, s_spec, idx, corr);
                        let model = ctx.derived.map(|_| {
                            let m = m_slice.expect("derived packed block has model")[idx];
                            Complex64::new(f64::from(m.re), f64::from(m.im))
                        });
                        let w_model = if ctx.use_operands {
                            row_w.sample_weight(ctx.model_weight_kind, w_spec, s_spec, idx, corr)
                        } else {
                            0.0
                        };
                        let pw = if ctx.use_time_channel {
                            row_w.sample_weight(ctx.primary_weight_kind, w_spec, s_spec, idx, corr)
                        } else {
                            0.0
                        };
                        let v = d_slice[idx];
                        sums.record_cell(
                            group,
                            flat_start + local_k,
                            ci,
                            ki,
                            n_bins,
                            n_sel_corr,
                            Complex64::new(f64::from(v.re), f64::from(v.im)),
                            w_data,
                            model,
                            w_model,
                            pw,
                            ctx.derived,
                            ctx.use_operands,
                            unit_data,
                        );
                    }
                }
            }
            hit
        };
        let unflagged = ctx.observe_post_row(
            shape,
            slot,
            group,
            contributed,
            uvws.is_some(),
            || {
                packed_has_unflagged_input(
                    f_slice,
                    r_base,
                    n_corr,
                    n_chan,
                    &shape.correlations,
                    ranges,
                )
            },
            frame_cache,
            spec_acc,
            buffer_tracker,
        )?;
        if !(ctx.bins.is_some() && ctx.spectral.need_freq_transform) || contributed {
            rows_out += 1;
        }
        if let (Some(u_avg), Some(bu)) = (uvws.as_mut(), block_uvw) {
            let _ = u_avg[group].add(bu[r_idx], !unflagged, ctx.uvw_weight(shape, row_w));
        }
    }
    Ok(rows_out)
}

#[allow(clippy::too_many_arguments)]
fn accumulate_fallback_block(
    ctx: &StreamCtx<'_>,
    shape: &Shape,
    chunk: &[(usize, usize)],
    rows: &[usize],
    block_uvw: Option<&[[f64; 3]]>,
    row_w: &mut Vec<f32>,
    sums: &mut BatchSums,
    uvws: &mut Option<Vec<TimeUvwAverage>>,
    frame_cache: &mut FrameConversionCache,
    spec_acc: &mut GroupSpectralAcc,
    buffer_tracker: &mut Option<BufferTimeTracker<'_>>,
) -> Result<usize, String> {
    let n_bins = shape.spectral.bins.len();
    let n_sel_corr = shape.correlations.len();
    let unit_data = ctx.data_weight_kind == WeightKind::Unit;
    let fb = FallbackReader::new(ctx.ms, ctx.block_cols, rows, ctx.input)?;
    let ranges = ctx.input.channels.get(&shape.window).map(Vec::as_slice);
    let mut rows_out = 0usize;
    for (r_idx, &(slot, group)) in chunk.iter().enumerate() {
        let flag_cell = fb.flags.get(r_idx)?;
        let ArrayValue::Bool(f_arr) = &*flag_cell else {
            return Err("PlotMS requires Boolean flags".into());
        };
        let f_view = f_arr
            .view()
            .into_dimensionality::<Ix2>()
            .map_err(|_| "PlotMS requires 2D flags")?;
        let d_grid = fb.row_data(r_idx)?;
        let m_grid = fb.row_model(r_idx)?;
        let data_w = fb.row_weights(r_idx, ctx.data_weight_kind, shape.ncorr, shape.nchan)?;
        let model_w = if ctx.use_operands && ctx.model_weight_kind != ctx.data_weight_kind {
            fb.row_weights(r_idx, ctx.model_weight_kind, shape.ncorr, shape.nchan)?
        } else {
            None
        };
        let primary_w = if ctx.use_time_channel
            && ctx.primary_weight_kind != ctx.data_weight_kind
            && ctx.primary_weight_kind != ctx.model_weight_kind
        {
            fb.row_weights(r_idx, ctx.primary_weight_kind, shape.ncorr, shape.nchan)?
        } else {
            None
        };
        let mut contributed = false;
        for ci in 0..n_bins {
            let flat_start = shape.spectral.bin_offsets[ci];
            let bin_chans = shape.spectral.bin_channel_slice(ci);
            for (local_k, &chan) in bin_chans.iter().enumerate() {
                for (ki, &corr) in shape.correlations.iter().enumerate() {
                    if f_view[[corr, chan]] {
                        continue;
                    }
                    contributed = true;
                    let cell_idx = corr * d_grid.chan_count + chan;
                    let w_data = data_w
                        .as_ref()
                        .map_or(1.0_f32, |g| g.values[cell_idx] as f32);
                    let model = ctx.derived.map(|_| {
                        m_grid.as_ref().expect("derived fallback has model").values[cell_idx]
                    });
                    let w_model = if !ctx.use_operands {
                        0.0
                    } else if ctx.model_weight_kind == ctx.data_weight_kind {
                        w_data
                    } else {
                        model_w
                            .as_ref()
                            .map_or(1.0_f32, |g| g.values[cell_idx] as f32)
                    };
                    let pw = if !ctx.use_time_channel {
                        0.0
                    } else if ctx.primary_weight_kind == ctx.data_weight_kind {
                        w_data
                    } else if ctx.primary_weight_kind == ctx.model_weight_kind {
                        w_model
                    } else {
                        primary_w
                            .as_ref()
                            .map_or(1.0_f32, |g| g.values[cell_idx] as f32)
                    };
                    sums.record_cell(
                        group,
                        flat_start + local_k,
                        ci,
                        ki,
                        n_bins,
                        n_sel_corr,
                        d_grid.values[cell_idx],
                        w_data,
                        model,
                        w_model,
                        pw,
                        ctx.derived,
                        ctx.use_operands,
                        unit_data,
                    );
                }
            }
        }
        let unflagged = ctx.observe_post_row(
            shape,
            slot,
            group,
            contributed,
            uvws.is_some(),
            || {
                fallback_has_unflagged_input(
                    &f_view,
                    &shape.correlations,
                    &shape.corr_labels,
                    ranges,
                )
            },
            frame_cache,
            spec_acc,
            buffer_tracker,
        )?;
        if !(ctx.bins.is_some() && ctx.spectral.need_freq_transform) || contributed {
            rows_out += 1;
        }
        if let (Some(u_avg), Some(bu)) = (uvws.as_mut(), block_uvw) {
            fb.row_scalar_weights(r_idx, ctx.row_kind, shape.ncorr, row_w)?;
            let _ = u_avg[group].add(bu[r_idx], !unflagged, ctx.uvw_weight_slice(shape, row_w));
        }
    }
    Ok(rows_out)
}

#[allow(clippy::too_many_arguments)]
fn flush_direct_batch(
    ctx: &StreamCtx<'_>,
    shape: &Shape,
    batch: &Batch,
    sums: &BatchSums,
    uvws: Option<&[TimeUvwAverage]>,
    frame_cache: &mut FrameConversionCache,
    spec_acc: &GroupSpectralAcc,
    buffer_tracker: Option<&BufferTimeTracker<'_>>,
    sink: &mut SeriesSink<'_>,
) -> Result<(), String> {
    let n_sel_corr = shape.correlations.len();
    let axis = ctx.plot.y_axis();
    let multi = ctx.plot.color_by != MsColorAxis::None;
    let mut series_cache: Vec<Option<(String, String)>> =
        vec![None; if multi { n_sel_corr } else { 0 }];
    for g in 0..batch.groups {
        let uvw = uvws.map(|u| u[g].mean());
        let first_slot = batch.group_first_slots[g];
        if multi {
            series_cache.fill(None);
        }
        let conv = if !spec_acc.is_active() && ctx.spectral.need_freq_transform {
            if let (Some(tracker), Some(bins), Some(src_ref)) =
                (buffer_tracker, ctx.bins, shape.spectral.freq_source_ref)
            {
                let fallback = ctx.meta.times.as_deref().expect("times")[first_slot];
                let buffer_time = tracker.buffer_time(bins.group(first_slot), fallback);
                let field_id = ctx.meta.fields.as_deref().expect("fields")[first_slot];
                frame_cache.get(ctx.ms, src_ref, field_id, buffer_time)?
            } else {
                None
            }
        } else {
            None
        };
        for ci in 0..shape.spectral.bins.len() {
            let (x_raw, x_scaled) = if let Some(coords) = spec_acc.coords(
                ctx.spectral,
                g,
                ci,
                shape.spectral.bin_freq_hz.get(ci).copied().unwrap_or(0.0),
            )? {
                coords
            } else {
                ctx.x_coords(shape, ci, uvw, conv)?
            };
            for ki in 0..n_sel_corr {
                let Some(value) = sums.project(
                    &shape.spectral,
                    n_sel_corr,
                    g,
                    ci,
                    ki,
                    axis,
                    ctx.zero_invalid_weight,
                ) else {
                    continue;
                };
                if let Some(entry) = series_cache.get_mut(ki) {
                    let (key, label) =
                        entry.get_or_insert_with(|| ctx.series_id(shape, first_slot, ki));
                    sink.write_point(key, label, key, x_raw, x_scaled, value)?;
                } else {
                    sink.write_point("", "", "", x_raw, x_scaled, value)?;
                }
            }
        }
    }
    Ok(())
}

fn accumulate_direct_batch(
    ctx: &StreamCtx<'_>,
    plan: &Plan,
    batch: &Batch,
    frame_cache: &mut FrameConversionCache,
    buffer_tracker: &mut Option<BufferTimeTracker<'_>>,
    sink: &mut SeriesSink<'_>,
) -> Result<usize, String> {
    let shape = &plan.shapes[&batch.description];
    let need_uvw = matches!(ctx.plot.x_axis, MsAxis::UvWave | MsAxis::UvDistance);
    let mut sums = BatchSums::new(
        ctx.batches_cfg(),
        &shape.spectral,
        shape.correlations.len(),
        batch.groups,
    );
    let mut spec_acc = GroupSpectralAcc::new(
        ctx.spectral,
        ctx.bins.is_none(),
        frame_cache.needs_conversion(shape.spectral.freq_source_ref),
        batch.groups,
        shape.spectral.bins.len(),
    );
    let mut uvws = need_uvw.then(|| {
        (0..batch.groups)
            .map(|_| TimeUvwAverage::default())
            .collect::<Vec<_>>()
    });
    let mut row_w = RowWeightBufs::default();
    let mut fb_w = Vec::with_capacity(shape.ncorr);
    let mut rows_out = 0usize;
    let slice = &plan.slots[batch.range.clone()];
    let chunk_rows = stream_block_rows(shape.ncorr, shape.nchan);
    let mut block_rows = Vec::with_capacity(chunk_rows);

    for chunk in slice.chunks(chunk_rows) {
        block_rows.clear();
        block_rows.extend(chunk.iter().map(|&(slot, _)| ctx.input.row_order[slot]));
        let block_uvw = need_uvw
            .then(|| read_block_uvw(ctx.ms, &block_rows))
            .transpose()?;
        let vis = BlockVis::read(
            ctx.ms,
            ctx.block_cols,
            &block_rows,
            shape.ncorr,
            shape.nchan,
        )?;
        rows_out += match vis {
            BlockVis::Packed(packed) => accumulate_packed_block(
                ctx,
                shape,
                chunk,
                &packed,
                block_uvw.as_deref(),
                &mut row_w,
                &mut sums,
                &mut uvws,
                frame_cache,
                &mut spec_acc,
                buffer_tracker,
            )?,
            BlockVis::Fallback { rows } => accumulate_fallback_block(
                ctx,
                shape,
                chunk,
                &rows,
                block_uvw.as_deref(),
                &mut fb_w,
                &mut sums,
                &mut uvws,
                frame_cache,
                &mut spec_acc,
                buffer_tracker,
            )?,
        };
    }

    flush_direct_batch(
        ctx,
        shape,
        batch,
        &sums,
        uvws.as_deref(),
        frame_cache,
        &spec_acc,
        buffer_tracker.as_ref(),
        sink,
    )?;
    Ok(rows_out)
}

#[allow(clippy::too_many_arguments)]
fn observe_baseline_packed(
    ctx: &StreamCtx<'_>,
    bins: &PlotTimeGroups,
    shape: &Shape,
    desc: usize,
    chunk: &[(usize, usize)],
    vis: &PackedVis,
    row_w: &mut RowWeightBufs,
    grid_buf: &mut FloatGrid,
    stats: &mut TimeBaselineStatistics,
    per_group_sums: &mut HashMap<usize, (usize, Vec<WeightedSum>)>,
) -> Result<usize, String> {
    let fields = ctx.meta.fields.as_ref().expect("fields loaded");
    let scans = ctx.meta.scans.as_ref().expect("scans loaded");
    let obs = ctx.meta.observations.as_ref().expect("obs loaded");
    let times = ctx.meta.times.as_ref().expect("times loaded");
    let intervals = ctx.meta.intervals.as_ref().expect("intervals loaded");
    let width = shape.len();
    let d_slice = vis.data.as_slice_memory_order().expect("checked layout");
    let m_slice = vis.model.as_ref().and_then(|m| m.as_slice_memory_order());
    let f_slice = vis.flags.as_slice_memory_order().expect("checked layout");
    let w_spec = vis
        .weight_spectrum
        .as_ref()
        .and_then(|s| s.as_slice_memory_order());
    let s_spec = vis
        .sigma_spectrum
        .as_ref()
        .and_then(|s| s.as_slice_memory_order());
    let (n_corr, n_chan) = (vis.n_corr, vis.n_chan);
    let row_stride = n_corr * n_chan;
    let mut rows_out = 0usize;

    for (r_idx, &(slot, _)) in chunk.iter().enumerate() {
        let time_group = bins.group(slot);
        row_w.load(vis, r_idx)?;
        let r_base = r_idx * row_stride;
        for c in 0..n_corr {
            let row_dst = &mut grid_buf.values[c * n_chan..(c + 1) * n_chan];
            for (k, dst) in row_dst.iter_mut().enumerate() {
                let idx = r_base + k * n_corr + c;
                *dst = f64::from(row_w.sample_weight(ctx.row_kind, w_spec, s_spec, idx, c));
            }
        }
        let entry = per_group_sums
            .entry(time_group)
            .or_insert_with(|| (desc, vec![WeightedSum::default(); width]));
        let mut contributed = false;
        for (&chan, cells) in shape
            .spectral
            .bin_channels
            .iter()
            .zip(entry.1.chunks_exact_mut(shape.correlations.len()))
        {
            for (&corr, cell) in shape.correlations.iter().zip(cells) {
                let idx = r_base + chan * n_corr + corr;
                if f_slice[idx] {
                    continue;
                }
                contributed = true;
                let v = d_slice[idx];
                let obs64 = Complex64::new(f64::from(v.re), f64::from(v.im));
                let sample = match ctx.derived {
                    Some(op) => {
                        let m = m_slice.expect("derived packed block has model")[idx];
                        op.combine_pre_average(
                            obs64,
                            Complex64::new(f64::from(m.re), f64::from(m.im)),
                        )
                    }
                    None => obs64,
                };
                if !sample.re.is_finite() || !sample.im.is_finite() {
                    continue;
                }
                let w =
                    f64::from(row_w.sample_weight(ctx.data_weight_kind, w_spec, s_spec, idx, corr));
                cell.push(sample, w);
            }
        }
        let f_arr = vis
            .flags
            .index_axis(ndarray::Axis(2), r_idx)
            .into_dimensionality::<Ix2>()
            .expect("2D flag slice");
        stats.observe(TimeBaselineRow {
            time_group,
            partition: [obs[slot], scans[slot], fields[slot], shape.window],
            integration: Integration {
                time: times[slot],
                interval: intervals[slot],
            },
            first_correlation: Some(shape.correlations[0]),
            visibility_shape: None,
            bins: &shape.spectral.bins,
            flags: &f_arr,
            weights: (ctx.row_kind != WeightKind::Unit).then_some(grid_buf),
            has_unflagged_visibility: contributed,
        });
        rows_out += 1;
    }
    Ok(rows_out)
}

#[allow(clippy::too_many_arguments)]
fn observe_baseline_fallback(
    ctx: &StreamCtx<'_>,
    bins: &PlotTimeGroups,
    shape: &Shape,
    desc: usize,
    chunk: &[(usize, usize)],
    rows: &[usize],
    stats: &mut TimeBaselineStatistics,
    per_group_sums: &mut HashMap<usize, (usize, Vec<WeightedSum>)>,
) -> Result<usize, String> {
    let fields = ctx.meta.fields.as_ref().expect("fields loaded");
    let scans = ctx.meta.scans.as_ref().expect("scans loaded");
    let obs = ctx.meta.observations.as_ref().expect("obs loaded");
    let times = ctx.meta.times.as_ref().expect("times loaded");
    let intervals = ctx.meta.intervals.as_ref().expect("intervals loaded");
    let width = shape.len();
    let fb = FallbackReader::new(ctx.ms, ctx.block_cols, rows, ctx.input)?;
    let mut rows_out = 0usize;

    for (r_idx, &(slot, _)) in chunk.iter().enumerate() {
        let time_group = bins.group(slot);
        let flag_cell = fb.flags.get(r_idx)?;
        let ArrayValue::Bool(f_arr) = &*flag_cell else {
            return Err("PlotMS requires Boolean flags".into());
        };
        let f_view = f_arr
            .view()
            .into_dimensionality::<Ix2>()
            .map_err(|_| "PlotMS requires 2D flags")?;
        let d_grid = fb.row_data(r_idx)?;
        let m_grid = fb.row_model(r_idx)?;
        let data_w = fb.row_weights(r_idx, ctx.data_weight_kind, shape.ncorr, shape.nchan)?;
        let row_w = if ctx.row_kind == ctx.data_weight_kind {
            None
        } else {
            fb.row_weights(r_idx, ctx.row_kind, shape.ncorr, shape.nchan)?
        };
        let entry = per_group_sums
            .entry(time_group)
            .or_insert_with(|| (desc, vec![WeightedSum::default(); width]));
        let mut contributed = false;
        for (&chan, cells) in shape
            .spectral
            .bin_channels
            .iter()
            .zip(entry.1.chunks_exact_mut(shape.correlations.len()))
        {
            for (&corr, cell) in shape.correlations.iter().zip(cells) {
                if f_view[[corr, chan]] {
                    continue;
                }
                contributed = true;
                let cell_idx = corr * d_grid.chan_count + chan;
                let obs64 = d_grid.values[cell_idx];
                let sample = match ctx.derived {
                    Some(op) => {
                        let m64 =
                            m_grid.as_ref().expect("derived fallback has model").values[cell_idx];
                        op.combine_pre_average(obs64, m64)
                    }
                    None => obs64,
                };
                if !sample.re.is_finite() || !sample.im.is_finite() {
                    continue;
                }
                let w = data_w.as_ref().map_or(1.0, |g| g.values[cell_idx]);
                cell.push(sample, w);
            }
        }
        let stats_weights = if ctx.row_kind == ctx.data_weight_kind {
            data_w.as_ref()
        } else {
            row_w.as_ref()
        };
        stats.observe(TimeBaselineRow {
            time_group,
            partition: [obs[slot], scans[slot], fields[slot], shape.window],
            integration: Integration {
                time: times[slot],
                interval: intervals[slot],
            },
            first_correlation: Some(shape.correlations[0]),
            visibility_shape: None,
            bins: &shape.spectral.bins,
            flags: &f_view,
            weights: stats_weights,
            has_unflagged_visibility: contributed,
        });
        rows_out += 1;
    }
    Ok(rows_out)
}

fn stream_baseline_averaged_window(
    ctx: &StreamCtx<'_>,
    bins: &PlotTimeGroups,
    plan: &Plan,
    batches: &[&Batch],
    sink: &mut SeriesSink<'_>,
) -> Result<usize, String> {
    let mut stats = TimeBaselineStatistics::default();
    let mut per_group_sums: HashMap<usize, (usize, Vec<WeightedSum>)> = HashMap::new();
    let mut rows_out = 0usize;
    let mut row_w = RowWeightBufs::default();
    let mut block_rows = Vec::with_capacity(STREAM_BLOCK_ROWS);

    for batch in batches {
        let shape = &plan.shapes[&batch.description];
        let slice = &plan.slots[batch.range.clone()];
        let mut grid_buf = FloatGrid {
            corr_count: shape.ncorr,
            chan_count: shape.nchan,
            values: vec![0.0; shape.ncorr * shape.nchan],
        };
        for chunk in slice.chunks(stream_block_rows(shape.ncorr, shape.nchan)) {
            block_rows.clear();
            block_rows.extend(chunk.iter().map(|&(slot, _)| ctx.input.row_order[slot]));
            let vis = BlockVis::read(
                ctx.ms,
                ctx.block_cols,
                &block_rows,
                shape.ncorr,
                shape.nchan,
            )?;
            rows_out += match vis {
                BlockVis::Packed(packed) => observe_baseline_packed(
                    ctx,
                    bins,
                    shape,
                    batch.description,
                    chunk,
                    &packed,
                    &mut row_w,
                    &mut grid_buf,
                    &mut stats,
                    &mut per_group_sums,
                )?,
                BlockVis::Fallback { rows } => observe_baseline_fallback(
                    ctx,
                    bins,
                    shape,
                    batch.description,
                    chunk,
                    &rows,
                    &mut stats,
                    &mut per_group_sums,
                )?,
            };
        }
    }

    let tb_plan = stats.plan(bins, ctx.input.row_order, &ctx.plot.averaging)?;
    let mut combined: BTreeMap<(usize, usize), (usize, Vec<WeightedSum>)> = BTreeMap::new();
    for (time_group, (desc, sums)) in per_group_sums {
        let Some((out_group, weight)) = tb_plan.output_group_and_weight(time_group) else {
            continue;
        };
        let shape = &plan.shapes[&desc];
        let entry = combined
            .entry((out_group, desc))
            .or_insert_with(|| (desc, vec![WeightedSum::default(); shape.len()]));
        for (dst, src) in entry.1.iter_mut().zip(sums) {
            if let Some(mean) = src.vector_mean() {
                dst.push(mean, weight);
            }
        }
    }
    let axis = ctx.plot.y_axis();
    for (_, (desc, sums)) in combined {
        let shape = &plan.shapes[&desc];
        for (ci, cells) in sums.chunks_exact(shape.correlations.len()).enumerate() {
            let (x_raw, x_scaled) = ctx.x_coords(shape, ci, None, None)?;
            for (ci, acc) in cells.iter().enumerate() {
                let Some(value) = acc.project(axis, true) else {
                    continue;
                };
                let (key, label) = ctx.series_id(shape, 0, ci);
                sink.write_point(&key, &label, &key, x_raw, x_scaled, value)?;
            }
        }
    }
    Ok(rows_out)
}

fn stream_baseline_averaged_panel(
    ctx: &StreamCtx<'_>,
    plan: &Plan,
    batches: &[Batch],
    sink: &mut SeriesSink<'_>,
) -> Result<usize, String> {
    let bins = ctx.bins.expect("avgbaseline requires time_bins");
    let mut by_window: BTreeMap<i32, Vec<&Batch>> = BTreeMap::new();
    for batch in batches {
        let window = plan.shapes[&batch.description].window;
        by_window.entry(window).or_default().push(batch);
    }
    let mut rows_out = 0usize;
    for window_batches in by_window.values() {
        rows_out += stream_baseline_averaged_window(ctx, bins, plan, window_batches, sink)?;
    }
    Ok(rows_out)
}

fn build_direct_scopes(
    ctx: &StreamCtx<'_>,
    loader: &mut ShapeLoader<'_>,
    shapes: &mut HashMap<usize, Shape>,
    dd_info: &mut Vec<Option<(i32, usize)>>,
) -> Result<Result<Option<DirectPlan>, ()>, String> {
    let avgtime = ctx.plot.averaging.avgtime.expect("checked by eligible");
    let inf_avgtime = avgtime.is_infinite() && avgtime.is_sign_positive();
    let (use_field, use_scan) = (!ctx.plot.averaging.avgfield, !ctx.plot.averaging.avgscan);
    let fields = use_field.then(|| ctx.meta.fields.as_deref().expect("fields"));
    let scans = use_scan.then(|| ctx.meta.scans.as_deref().expect("scans"));
    let times = (!inf_avgtime).then(|| ctx.meta.times.as_deref().expect("times"));
    let (mut dims, mut tbounds) = (ScopeDims::new(use_field, use_scan), TimeBounds::default());
    let (mut valid, mut mx_c, mut mx_k) = (0usize, 1usize, 1usize);
    for_each_meta_chunk(
        ctx.ms.main_table(),
        ctx.input.row_order,
        STREAM_BLOCK_ROWS,
        |base, _, ids, flags, a1, a2| {
            for l in 0..ids.len() {
                if flags[l] || ids[l] < 0 {
                    continue;
                }
                let d = ids[l] as usize;
                let Some((w, _)) =
                    loader.load_info(shapes, dd_info, d, ctx.plot, ctx.input, false)?
                else {
                    continue;
                };
                let sh = &shapes[&d];
                mx_c = mx_c.max(sh.ncorr);
                mx_k = mx_k.max(sh.nchan);
                let slot = base + l;
                dims.observe(
                    w,
                    fields.map_or(0, |v| v[slot]),
                    scans.map_or(0, |v| v[slot]),
                    a1[l],
                    a2[l],
                );
                if let Some(ts) = times {
                    tbounds.observe(ts[slot]);
                }
                valid += 1;
            }
            Ok(())
        },
    )?;
    if valid == 0 || (!inf_avgtime && !tbounds.is_unbounded(avgtime)) {
        return Ok(Ok(None));
    }
    let Some(layout) = dims.layout().filter(|l| l.domain <= DENSE_BUCKET_LIMIT) else {
        return Ok(Ok(None));
    };
    let (mut scope_dd, mut conflict) = (vec![u32::MAX; layout.domain], false);
    for_each_meta_chunk(
        ctx.ms.main_table(),
        ctx.input.row_order,
        STREAM_BLOCK_ROWS,
        |base, _, ids, flags, a1, a2| {
            for l in 0..ids.len() {
                if conflict || flags[l] || ids[l] < 0 {
                    continue;
                }
                let d = ids[l] as usize;
                let Some(&(w, _)) = dd_info.get(d).and_then(Option::as_ref) else {
                    continue;
                };
                let slot = base + l;
                let s = layout.encode(
                    w,
                    fields.map_or(0, |v| v[slot]),
                    scans.map_or(0, |v| v[slot]),
                    a1[l],
                    a2[l],
                );
                if scope_dd[s] == u32::MAX {
                    scope_dd[s] = d as u32;
                } else if scope_dd[s] != d as u32 {
                    conflict = true;
                }
            }
            Ok(())
        },
    )?;
    if conflict {
        return Ok(Err(()));
    }
    let iter_spw = ctx.plot.iteration.iteraxis.is_some();
    let mut flat_to_compact = vec![u32::MAX; layout.domain];
    let mut dd_slot_map = vec![u32::MAX; dd_info.len()];
    let mut dd_meta: Vec<(usize, usize)> = Vec::new();
    let (mut scopes, mut panels, mut cells) = (
        Vec::new(),
        Vec::<(i32, std::ops::Range<usize>)>::new(),
        0usize,
    );
    for (s, &d_u32) in scope_dd.iter().enumerate() {
        if d_u32 == u32::MAX {
            continue;
        }
        let d = d_u32 as usize;
        let Some(next) = cells.checked_add(shapes[&d].len()).filter(|v| {
            v.checked_mul(size_of::<WeightedSum>())
                .is_some_and(|b| b <= DIRECT_BUCKETED_ACC_BYTES)
        }) else {
            return Ok(Ok(None));
        };
        let dd_slot = if dd_slot_map[d] == u32::MAX {
            let idx = dd_meta.len();
            dd_slot_map[d] = idx as u32;
            dd_meta.push((d, 0));
            idx
        } else {
            dd_slot_map[d] as usize
        };
        let local_group = dd_meta[dd_slot].1;
        dd_meta[dd_slot].1 += 1;
        let (w, field, scan) = layout.decode(s);
        let pid = if iter_spw { w } else { 0 };
        if panels.last().is_none_or(|(p, _)| *p != pid) {
            panels.push((pid, scopes.len()..scopes.len()));
        }
        let panel_idx = panels.len() - 1;
        flat_to_compact[s] = scopes.len() as u32;
        scopes.push(CompactScope {
            dd: d,
            dd_slot,
            local_group,
            field,
            scan,
            panel_idx,
        });
        panels[panel_idx].1.end = scopes.len();
        cells = next;
    }
    Ok(Ok(Some(DirectPlan {
        layout,
        flat_to_compact,
        scopes,
        dd_meta,
        panels,
        chunk_rows: stream_block_rows(mx_c, mx_k),
    })))
}

fn try_stream_direct_unbounded_bucketed(
    ctx: &StreamCtx<'_>,
    spec: &MsExploreSpec,
    arrays: &Path,
) -> Result<DirectOutcome, String> {
    let mut loader = ShapeLoader::new(ctx.ms, spec, ctx.spectral.need_freq, false)?;
    let (mut shapes, mut dd_info) = (HashMap::new(), Vec::new());
    let dp = match build_direct_scopes(ctx, &mut loader, &mut shapes, &mut dd_info)? {
        Err(()) => return Ok(DirectOutcome::Conflict),
        Ok(None) => return Ok(DirectOutcome::NotApplicable),
        Ok(Some(p)) => p,
    };
    let mut dd_sums: Vec<BatchSums> = dp
        .dd_meta
        .iter()
        .map(|&(d, n)| {
            let sh = &shapes[&d];
            BatchSums::new(ctx.batches_cfg(), &sh.spectral, sh.correlations.len(), n)
        })
        .collect();
    let fields =
        (!ctx.plot.averaging.avgfield).then(|| ctx.meta.fields.as_deref().expect("fields"));
    let scans = (!ctx.plot.averaging.avgscan).then(|| ctx.meta.scans.as_deref().expect("scans"));
    let mut panel_rows = vec![0usize; dp.panels.len()];
    type DdChunk = (usize, Vec<usize>, Vec<(usize, usize)>);
    let mut by_dd: Vec<DdChunk> = dp
        .dd_meta
        .iter()
        .map(|&(d, _)| (d, Vec::new(), Vec::new()))
        .collect();
    let (mut row_w, mut fb_w) = (RowWeightBufs::default(), Vec::new());
    let mut frame_cache = FrameConversionCache::new(ctx.spectral.target_ref);
    let mut spec_acc = GroupSpectralAcc::None;
    let (mut uvws, mut buf_tracker) = (None, None);
    for_each_meta_chunk(
        ctx.ms.main_table(),
        ctx.input.row_order,
        dp.chunk_rows,
        |base, chunk, ids, flags, a1, a2| {
            for (_, rows, pairs) in &mut by_dd {
                rows.clear();
                pairs.clear();
            }
            for l in 0..ids.len() {
                if flags[l] || ids[l] < 0 {
                    continue;
                }
                let d = ids[l] as usize;
                let Some(&(w, _)) = dd_info.get(d).and_then(Option::as_ref) else {
                    continue;
                };
                let slot = base + l;
                let s = dp.layout.encode(
                    w,
                    fields.map_or(0, |v| v[slot]),
                    scans.map_or(0, |v| v[slot]),
                    a1[l],
                    a2[l],
                );
                let sc = &dp.scopes[dp.flat_to_compact[s] as usize];
                panel_rows[sc.panel_idx] += 1;
                let (_, rows, pairs) = &mut by_dd[sc.dd_slot];
                rows.push(chunk[l]);
                pairs.push((0, sc.local_group));
            }
            for (d_slot, (d, rows, pairs)) in by_dd.iter().enumerate() {
                if pairs.is_empty() {
                    continue;
                }
                let sh = &shapes[d];
                match BlockVis::read(ctx.ms, ctx.block_cols, rows, sh.ncorr, sh.nchan)? {
                    BlockVis::Packed(vis) => {
                        accumulate_packed_block(
                            ctx,
                            sh,
                            pairs,
                            &vis,
                            None,
                            &mut row_w,
                            &mut dd_sums[d_slot],
                            &mut uvws,
                            &mut frame_cache,
                            &mut spec_acc,
                            &mut buf_tracker,
                        )?;
                    }
                    BlockVis::Fallback { rows: fb_rows } => {
                        accumulate_fallback_block(
                            ctx,
                            sh,
                            pairs,
                            &fb_rows,
                            None,
                            &mut fb_w,
                            &mut dd_sums[d_slot],
                            &mut uvws,
                            &mut frame_cache,
                            &mut spec_acc,
                            &mut buf_tracker,
                        )?;
                    }
                }
            }
            Ok(())
        },
    )?;
    flush_direct_scopes(ctx, &shapes, &dp, &dd_sums, &panel_rows, arrays)
}

fn flush_direct_scopes(
    ctx: &StreamCtx<'_>,
    shapes: &HashMap<usize, Shape>,
    dp: &DirectPlan,
    dd_sums: &[BatchSums],
    panel_rows: &[usize],
    arrays: &Path,
) -> Result<DirectOutcome, String> {
    let (multi, axis) = (ctx.plot.color_by != MsColorAxis::None, ctx.plot.y_axis());
    let mut writer = PlotPayloadWriter::open(arrays).map_err(|e| e.to_string())?;
    let (mut panels, mut spectra, mut total_rows, mut total_points) =
        (Vec::new(), Vec::new(), 0usize, 0usize);
    let mut cache: Vec<Option<(String, String)>> = Vec::new();
    for (p_idx, &(pid, ref range)) in dp.panels.iter().enumerate() {
        let mut sink = SeriesSink::new(&mut writer, multi);
        for sc in &dp.scopes[range.clone()] {
            let sh = &shapes[&sc.dd];
            let nc = sh.correlations.len();
            if multi {
                cache.clear();
                cache.resize(nc, None);
            }
            for ci in 0..sh.spectral.bins.len() {
                let (xr, xs) = ctx.x_coords(sh, ci, None, None)?;
                for ki in 0..nc {
                    let Some(val) = dd_sums[sc.dd_slot].project(
                        &sh.spectral,
                        nc,
                        sc.local_group,
                        ci,
                        ki,
                        axis,
                        false,
                    ) else {
                        continue;
                    };
                    if let Some(entry) = cache.get_mut(ki) {
                        let (k, l) = entry.get_or_insert_with(|| {
                            visibility_group(
                                ctx.plot.color_by,
                                sc.field,
                                ctx.field,
                                sh.window,
                                ctx.windows,
                                sc.scan,
                                0,
                                0,
                                sh.corr_labels.get(ki).map(String::as_str),
                                None,
                            )
                        });
                        sink.write_point(k, l, k, xr, xs, val)?;
                    } else {
                        sink.write_point("", "", "", xr, xs, val)?;
                    }
                }
            }
        }
        push_finalized_panel(
            ctx.plot,
            ctx.field,
            ctx.windows,
            pid,
            panel_rows[p_idx],
            sink.finish()?,
            &mut panels,
            &mut spectra,
            &mut total_rows,
            &mut total_points,
        );
    }
    writer.finish().map_err(|e| e.to_string())?;
    Ok(DirectOutcome::Done {
        panels,
        spectra,
        total_rows,
        total_points,
    })
}

pub(super) fn stream(
    ms: &MeasurementSet,
    spec: &MsExploreSpec,
    input: &PlotMsInput<'_>,
    arrays: &Path,
) -> Result<Option<PlotMsFigureData>, String> {
    let [plot] = spec.plots.as_slice() else {
        return Ok(None);
    };
    if spec.max_plot_points != usize::MAX || !eligible(ms, plot, input) {
        return Ok(None);
    }
    spec.validate_with_plotms(false, false, true)?;
    let spectral = SpectralConfig::new(plot)?;
    let derived = DerivedOp::from_column(plot.data_column);
    let avgchannel_gt1 = plot.averaging.avgchannel.is_some_and(|w| w > 1);
    let direct_time_projection = input.time_bins.is_some()
        && !plot.averaging.avgbaseline
        && !input.extended_derived
        && (plotms_columns::uses_averaged_geometry_coordinates(plot)
            || plotms_columns::uses_spectral_reporting_time_grid(plot)
            || plotms_columns::uses_direct_vector_time_projection(
                plot,
                input.x_data_column,
                input.prefer_float_data,
            ));
    let use_time_projection = input.extended_derived || direct_time_projection;
    let use_time_channel = use_time_projection && avgchannel_gt1;
    let use_direct_single = use_time_projection && !use_time_channel && !input.extended_derived;
    let need_buffer_times = input.time_bins.is_some() && spectral.need_freq_transform;
    let meta = MetaColumns::load(ms, plot, input, &spectral)?;
    let use_operands = input.extended_derived;
    let (data_weight_kind, model_weight_kind, primary_weight_kind, row_kind, equal_channel_means) =
        if input.time_bins.is_some() {
            let kinds = plotms_columns::weight_kinds(ms, plot, input);
            let model_kind = if use_operands {
                kinds.model.unwrap_or(WeightKind::Unit)
            } else {
                WeightKind::Unit
            };
            let equal_means = avgchannel_gt1 && kinds.row_weight == WeightKind::Unit;
            (
                kinds.axes[1],
                model_kind,
                kinds.primary,
                kinds.row_weight,
                equal_means,
            )
        } else {
            (
                WeightKind::Calibrated,
                WeightKind::Unit,
                WeightKind::Calibrated,
                WeightKind::Calibrated,
                false,
            )
        };
    let block_cols = BlockColumns::new(
        ms,
        physical_data_column(ms, plot.data_column),
        derived.map(|_| "MODEL_DATA"),
        &[
            data_weight_kind,
            model_weight_kind,
            primary_weight_kind,
            row_kind,
        ],
        true,
    );
    let field = ms.field().map_err(|e| e.to_string())?;
    let windows = ms.spectral_window().map_err(|e| e.to_string())?;
    let ctx = StreamCtx {
        ms,
        plot,
        input,
        bins: input.time_bins,
        meta: &meta,
        field: &field,
        windows: &windows,
        block_cols,
        spectral: &spectral,
        derived,
        use_operands,
        data_weight_kind,
        model_weight_kind,
        primary_weight_kind,
        equal_channel_means,
        use_time_projection,
        use_time_channel,
        zero_invalid_weight: input.time_bins.is_some(),
        row_kind,
    };
    let direct = if input.time_bins.is_none()
        && !plot.averaging.avgbaseline
        && !spectral.need_freq_transform
        && !matches!(plot.x_axis, MsAxis::UvWave | MsAxis::UvDistance)
        && !use_time_projection
        && derived.is_none()
    {
        try_stream_direct_unbounded_bucketed(&ctx, spec, arrays)?
    } else {
        DirectOutcome::NotApplicable
    };
    let (panels, spectra, total_rows, total_points) = match direct {
        DirectOutcome::Done {
            panels,
            spectra,
            total_rows,
            total_points,
        } => (panels, spectra, total_rows, total_points),
        DirectOutcome::Conflict => return Ok(None),
        DirectOutcome::NotApplicable => {
            let plan = match input.time_bins {
                Some(bins) => Plan::new_binned(
                    ms,
                    spec,
                    input,
                    bins,
                    spectral.need_freq,
                    need_buffer_times,
                    use_time_channel,
                    use_direct_single,
                )?,
                None => Plan::new_bucketed(ms, spec, input, &meta, spectral.need_freq)?,
            };
            let Some(plan) = plan else {
                return Ok(None);
            };
            if plot.x_axis == MsAxis::UvWave
                && !has_uniform_frequency_frame_ids(ms, plan.shapes.values().map(|s| s.window))
            {
                return Ok(None);
            }
            let mut frame_cache = FrameConversionCache::new(spectral.target_ref);
            let mut buffer_tracker =
                need_buffer_times.then(|| BufferTimeTracker::new(input.time_bins.expect("bins")));
            let multi = plot.color_by != MsColorAxis::None;
            let mut writer = PlotPayloadWriter::open(arrays).map_err(|e| e.to_string())?;
            let (mut panels, mut spectra, mut total_rows, mut total_points) =
                (Vec::new(), Vec::new(), 0usize, 0usize);
            for &(id, ref batches) in &plan.panels {
                let mut sink = SeriesSink::new(&mut writer, multi);
                let panel_rows = if plot.averaging.avgbaseline {
                    stream_baseline_averaged_panel(&ctx, &plan, batches, &mut sink)?
                } else {
                    let mut r = 0usize;
                    for b in batches {
                        r += accumulate_direct_batch(
                            &ctx,
                            &plan,
                            b,
                            &mut frame_cache,
                            &mut buffer_tracker,
                            &mut sink,
                        )?;
                    }
                    r
                };
                push_finalized_panel(
                    plot,
                    &field,
                    &windows,
                    id,
                    panel_rows,
                    sink.finish()?,
                    &mut panels,
                    &mut spectra,
                    &mut total_rows,
                    &mut total_points,
                );
            }
            writer.finish().map_err(|e| e.to_string())?;
            (panels, spectra, total_rows, total_points)
        }
    };
    let mut layout = spectral_layout(plot, input, panels, total_rows, total_points)?;
    apply_page_header_lines(
        &mut layout,
        super::plotms_page_headers::lines(ms, spec, input),
    );
    Ok(Some(PlotMsFigureData {
        layout,
        clock_reference: None,
        spectra,
    }))
}
