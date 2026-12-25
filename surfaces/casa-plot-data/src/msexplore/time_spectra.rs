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
use rayon::prelude::*;

use super::plotms_columns;
use super::plotms_ordinates::VisibilityTimeBounds;
use super::plotms_time_baselines::{Integration, TimeBaselineRow, TimeBaselineStatistics};
use super::time_spectra_columns::{
    Batch, BlockColumns, BlockVis, DerivedOp, DirectOutcome, FallbackReader, PackedVis, Plan,
    RowWeightBufs, STREAM_BLOCK_ROWS, SeriesSink, Shape, physical_data_column,
    push_finalized_panel, stream_block_rows,
};
use super::time_spectra_direct::try_stream_direct_unbounded_bucketed;
use super::time_spectra_io::{push_direct_derived_identity_row, read_block_uvw_into};
use super::time_spectra_spectral::{
    BatchSums, BatchSumsConfig, BufferTimeTracker, CachedConversion, FrameConversionCache,
    GroupSpectralAcc, MetaColumns, SpectralConfig, WeightedSum, eligible,
    fallback_has_unflagged_input, has_uniform_frequency_frame_ids, packed_has_unflagged_input,
    push_direct_single_identity_row, push_weighted_identity_row,
};
use super::time_spectra_text::{
    plan_batch_waves_with_budget, planned_wave_budget_bytes, planned_wave_max_parallel,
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

pub(super) struct StreamSetup {
    pub(super) spectral: SpectralConfig,
    pub(super) derived: Option<DerivedOp>,
    pub(super) use_time_projection: bool,
    pub(super) use_time_channel: bool,
    pub(super) use_direct_single: bool,
    pub(super) use_operands: bool,
    pub(super) data_weight_kind: WeightKind,
    pub(super) model_weight_kind: WeightKind,
    pub(super) primary_weight_kind: WeightKind,
    pub(super) row_kind: WeightKind,
    pub(super) equal_channel_means: bool,
    pub(super) block_cols: BlockColumns,
    pub(super) meta: MetaColumns,
}

impl StreamSetup {
    pub(super) fn as_ctx<'a>(
        &'a self,
        ms: &'a MeasurementSet,
        plot: &'a MsPlotSpec,
        input: &'a PlotMsInput<'a>,
        field: &'a casa_ms::subtables::field::MsField<'a>,
        windows: &'a casa_ms::subtables::spectral_window::MsSpectralWindow<'a>,
    ) -> StreamCtx<'a> {
        StreamCtx {
            ms,
            plot,
            input,
            bins: input.time_bins,
            meta: &self.meta,
            field,
            windows,
            block_cols: self.block_cols,
            spectral: &self.spectral,
            derived: self.derived,
            use_operands: self.use_operands,
            data_weight_kind: self.data_weight_kind,
            model_weight_kind: self.model_weight_kind,
            primary_weight_kind: self.primary_weight_kind,
            equal_channel_means: self.equal_channel_means,
            use_time_projection: self.use_time_projection,
            use_time_channel: self.use_time_channel,
            zero_invalid_weight: input.time_bins.is_some(),
            row_kind: self.row_kind,
        }
    }
}

pub(super) fn prepare_stream_ctx(
    ms: &MeasurementSet,
    plot: &MsPlotSpec,
    input: &PlotMsInput<'_>,
    verbose_text: bool,
) -> Result<StreamSetup, String> {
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
    let meta = MetaColumns::load_with_verbose(ms, plot, input, &spectral, verbose_text)?;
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
    Ok(StreamSetup {
        spectral,
        derived,
        use_time_projection,
        use_time_channel,
        use_direct_single,
        use_operands,
        data_weight_kind,
        model_weight_kind,
        primary_weight_kind,
        row_kind,
        equal_channel_means,
        block_cols,
        meta,
    })
}

pub(super) struct StreamCtx<'a> {
    pub(super) ms: &'a MeasurementSet,
    pub(super) plot: &'a MsPlotSpec,
    pub(super) input: &'a PlotMsInput<'a>,
    pub(super) bins: Option<&'a PlotTimeGroups>,
    pub(super) meta: &'a MetaColumns,
    pub(super) field: &'a casa_ms::subtables::field::MsField<'a>,
    pub(super) windows: &'a casa_ms::subtables::spectral_window::MsSpectralWindow<'a>,
    pub(super) block_cols: BlockColumns,
    pub(super) spectral: &'a SpectralConfig,
    pub(super) derived: Option<DerivedOp>,
    pub(super) use_operands: bool,
    pub(super) data_weight_kind: WeightKind,
    pub(super) model_weight_kind: WeightKind,
    pub(super) primary_weight_kind: WeightKind,
    pub(super) equal_channel_means: bool,
    pub(super) use_time_projection: bool,
    pub(super) use_time_channel: bool,
    pub(super) zero_invalid_weight: bool,
    pub(super) row_kind: WeightKind,
}

impl StreamCtx<'_> {
    pub(super) fn x_coords(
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
        let a1 = self.meta.ant1.as_ref().map_or(0, |v| v[first_slot]);
        let a2 = self.meta.ant2.as_ref().map_or(0, |v| v[first_slot]);
        let corr_label = shape.corr_labels.get(corr_idx).map(String::as_str);
        visibility_group(
            self.plot.color_by,
            f_id,
            self.field,
            shape.window,
            self.windows,
            s_id,
            a1,
            a2,
            corr_label,
            None,
        )
    }

    pub(super) fn batches_cfg(&self) -> BatchSumsConfig {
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
            single_primary_weight: self.primary_weight_kind == self.data_weight_kind,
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
        group_times: &mut Option<Vec<Option<VisibilityTimeBounds>>>,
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
        let need_gt = group_times.is_some();
        let unflagged =
            if shape.spectral.has_dropped_channels && (need_uvw || is_buf_start || need_gt) {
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
        if let Some(gt) = group_times.as_mut() {
            let integration = Integration {
                time: self.meta.times.as_deref().expect("times")[slot],
                interval: self.meta.intervals.as_deref().expect("intervals")[slot],
            };
            gt[group]
                .get_or_insert_with(|| VisibilityTimeBounds::new(integration))
                .observe(integration, unflagged);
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
pub(super) fn accumulate_packed_block(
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
    group_times: &mut Option<Vec<Option<VisibilityTimeBounds>>>,
) -> Result<usize, String> {
    let n_bins = shape.spectral.bins.len();
    let n_sel_corr = shape.correlations.len();
    let unit_data = ctx.data_weight_kind == WeightKind::Unit;
    let d_slice = vis.data.as_slice_memory_order().expect("checked layout");
    let m_slice = vis.model.as_ref().and_then(|m| m.as_slice_memory_order());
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
    let total_bin_chans = shape.spectral.total_bin_channels();
    let bin_chan_stride = n_corr * total_bin_chans;
    let ranges = ctx.input.channels.get(&shape.window).map(Vec::as_slice);
    let fast_direct = shape.is_identity_layout
        && ctx.derived.is_none()
        && !ctx.use_operands
        && !ctx.use_time_channel
        && matches!(sums, BatchSums::DirectSingle(_));
    let fast_time_channel_single = shape.is_identity_channels
        && ctx.derived.is_none()
        && !ctx.use_operands
        && ctx.use_time_channel
        && matches!(sums, BatchSums::TimeChannelSingle { .. });
    let fast_direct_derived = shape.is_identity_layout
        && ctx.derived.is_some()
        && ctx.use_operands
        && !ctx.use_time_channel
        && matches!(sums, BatchSums::Direct(_));
    let fast_weighted = shape.is_identity_layout
        && ctx.derived.is_none()
        && !ctx.use_operands
        && !ctx.use_time_channel
        && ctx.data_weight_kind == WeightKind::Calibrated
        && matches!(sums, BatchSums::Weighted(_));
    let mut rows_out = 0usize;
    let mut row_flag_buf = Vec::new();
    for (r_idx, &(slot, group)) in chunk.iter().enumerate() {
        row_w.load(vis, r_idx)?;
        let r_base = r_idx * row_stride;
        let contributed = if fast_direct {
            let mut slots = sums.direct_single_mut().expect("checked");
            push_direct_single_identity_row(
                &mut slots,
                group,
                &d_slice[r_base..r_base + row_stride],
                vis.flags.row_flags(r_idx),
                n_corr,
                n_chan,
                ctx.data_weight_kind,
                w_spec.map(|s| &s[r_base..r_base + row_stride]),
                s_spec.map(|s| &s[r_base..r_base + row_stride]),
                &row_w.calibrated,
                &row_w.observed,
            )
        } else if fast_time_channel_single {
            let mut slots = sums.time_channel_single_mut().expect("checked");
            push_direct_single_identity_row(
                &mut slots,
                group,
                &d_slice[r_base..r_base + bin_chan_stride],
                vis.flags.row_flags(r_idx),
                n_corr,
                total_bin_chans,
                ctx.data_weight_kind,
                w_spec.map(|s| &s[r_base..r_base + bin_chan_stride]),
                s_spec.map(|s| &s[r_base..r_base + bin_chan_stride]),
                &row_w.calibrated,
                &row_w.observed,
            )
        } else if fast_direct_derived {
            let slots = sums.direct_mut().expect("checked");
            let g_base = group * row_stride;
            let m_data = m_slice.expect("derived packed block has model");
            let f_row = vis.flags.unpack_row_into(r_idx, &mut row_flag_buf);
            push_direct_derived_identity_row(
                &mut slots[g_base..g_base + row_stride],
                &d_slice[r_base..r_base + row_stride],
                &m_data[r_base..r_base + row_stride],
                f_row,
                n_corr,
                n_chan,
                ctx.derived.expect("checked").to_projection(),
                ctx.data_weight_kind,
                ctx.model_weight_kind,
                w_spec.map(|s| &s[r_base..r_base + row_stride]),
                s_spec.map(|s| &s[r_base..r_base + row_stride]),
                &row_w.calibrated,
                &row_w.observed,
            )
        } else if fast_weighted {
            let slots = sums.weighted_mut().expect("checked");
            let g_base = group * row_stride;
            let f_row = vis.flags.unpack_row_into(r_idx, &mut row_flag_buf);
            push_weighted_identity_row(
                &mut slots[g_base..g_base + row_stride],
                &d_slice[r_base..r_base + row_stride],
                f_row,
                n_corr,
                n_chan,
                w_spec.map(|s| &s[r_base..r_base + row_stride]),
                &row_w.calibrated,
            )
        } else {
            let f_row = vis.flags.unpack_row_into(r_idx, &mut row_flag_buf);
            let mut hit = false;
            for ci in 0..n_bins {
                let flat_start = shape.spectral.bin_offsets[ci];
                let bin_chans = shape.spectral.bin_channel_slice(ci);
                for (local_k, &chan) in bin_chans.iter().enumerate() {
                    for (ki, &corr) in shape.correlations.iter().enumerate() {
                        let local_idx = chan * n_corr + corr;
                        if f_row[local_idx] {
                            continue;
                        }
                        let idx = r_base + local_idx;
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
                let f_row = vis.flags.unpack_row_into(r_idx, &mut row_flag_buf);
                packed_has_unflagged_input(f_row, 0, n_corr, n_chan, &shape.correlations, ranges)
            },
            frame_cache,
            spec_acc,
            buffer_tracker,
            group_times,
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
pub(super) fn accumulate_fallback_block(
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
    group_times: &mut Option<Vec<Option<VisibilityTimeBounds>>>,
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
            group_times,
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

pub(super) struct BatchAccum<'a> {
    pub(super) rows: usize,
    pub(super) sums: BatchSums,
    pub(super) uvws: Option<Vec<TimeUvwAverage>>,
    pub(super) spec_acc: GroupSpectralAcc,
    pub(super) buffer_tracker: Option<BufferTimeTracker<'a>>,
    pub(super) group_times: Option<Vec<Option<VisibilityTimeBounds>>>,
}

type BatchChunkRead = (Option<Vec<[f64; 3]>>, BlockVis);

fn read_batch_chunk(
    ctx: &StreamCtx<'_>,
    shape: &Shape,
    chunk: &[(usize, usize)],
    need_uvw: bool,
    block_rows: &mut Vec<usize>,
    uvw_buf: &mut Vec<f64>,
    flag_session: &mut casa_tables::TileReadSession,
) -> Result<BatchChunkRead, String> {
    block_rows.clear();
    block_rows.extend(chunk.iter().map(|&(slot, _)| ctx.input.row_order[slot]));
    let block_uvw = if need_uvw {
        let mut out = Vec::with_capacity(block_rows.len());
        read_block_uvw_into(ctx.ms, block_rows, uvw_buf, &mut out)?;
        Some(out)
    } else {
        None
    };
    let vis = BlockVis::read(
        ctx.ms,
        ctx.block_cols,
        block_rows,
        shape.ncorr,
        shape.nchan,
        flag_session,
    )?;
    Ok((block_uvw, vis))
}

#[allow(clippy::too_many_arguments)]
fn accumulate_batch_chunks(
    ctx: &StreamCtx<'_>,
    shape: &Shape,
    slice: &[(usize, usize)],
    need_uvw: bool,
    double_buffer: bool,
    sums: &mut BatchSums,
    uvws: &mut Option<Vec<TimeUvwAverage>>,
    frame_cache: &mut FrameConversionCache,
    spec_acc: &mut GroupSpectralAcc,
    buffer_tracker: &mut Option<BufferTimeTracker<'_>>,
    group_times: &mut Option<Vec<Option<VisibilityTimeBounds>>>,
) -> Result<usize, String> {
    let mut row_w = RowWeightBufs::default();
    let mut fb_w = Vec::with_capacity(shape.ncorr);
    let mut rows_out = 0usize;
    let chunk_rows = stream_block_rows(shape.ncorr, shape.nchan);
    let mut consume = |chunk: &[(usize, usize)],
                       block_uvw: Option<Vec<[f64; 3]>>,
                       vis: BlockVis|
     -> Result<usize, String> {
        match vis {
            BlockVis::Packed(packed) => accumulate_packed_block(
                ctx,
                shape,
                chunk,
                &packed,
                block_uvw.as_deref(),
                &mut row_w,
                sums,
                uvws,
                frame_cache,
                spec_acc,
                buffer_tracker,
                group_times,
            ),
            BlockVis::Fallback { rows } => accumulate_fallback_block(
                ctx,
                shape,
                chunk,
                &rows,
                block_uvw.as_deref(),
                &mut fb_w,
                sums,
                uvws,
                frame_cache,
                spec_acc,
                buffer_tracker,
                group_times,
            ),
        }
    };
    if !double_buffer || slice.len() <= chunk_rows {
        let mut block_rows = Vec::with_capacity(slice.len().min(chunk_rows));
        let mut uvw_buf = Vec::new();
        let mut flag_session = casa_tables::TileReadSession::new();
        for chunk in slice.chunks(chunk_rows) {
            let (block_uvw, vis) = read_batch_chunk(
                ctx,
                shape,
                chunk,
                need_uvw,
                &mut block_rows,
                &mut uvw_buf,
                &mut flag_session,
            )?;
            rows_out += consume(chunk, block_uvw, vis)?;
        }
        return Ok(rows_out);
    }
    type ChunkItem<'c> = (&'c [(usize, usize)], Option<Vec<[f64; 3]>>, BlockVis);
    std::thread::scope(|scope| {
        let (tx, rx) = std::sync::mpsc::sync_channel::<Result<ChunkItem<'_>, String>>(1);
        let reader = scope.spawn(move || {
            let mut block_rows = Vec::with_capacity(chunk_rows);
            let mut uvw_buf = Vec::new();
            let mut flag_session = casa_tables::TileReadSession::new();
            for chunk in slice.chunks(chunk_rows) {
                match read_batch_chunk(
                    ctx,
                    shape,
                    chunk,
                    need_uvw,
                    &mut block_rows,
                    &mut uvw_buf,
                    &mut flag_session,
                ) {
                    Ok((uvw, vis)) => {
                        if tx.send(Ok((chunk, uvw, vis))).is_err() {
                            return;
                        }
                    }
                    Err(err) => {
                        let _ = tx.send(Err(err));
                        return;
                    }
                }
            }
        });
        let mut status = Ok(());
        for item in rx {
            match item {
                Ok((chunk, uvw, vis)) => match consume(chunk, uvw, vis) {
                    Ok(r) => rows_out += r,
                    Err(err) => {
                        status = Err(err);
                        break;
                    }
                },
                Err(err) => {
                    status = Err(err);
                    break;
                }
            }
        }
        let _ = reader.join();
        status.map(|()| rows_out)
    })
}

pub(super) fn accumulate_batch_only<'a>(
    ctx: &StreamCtx<'a>,
    plan: &Plan,
    batch: &Batch,
    need_buffer_times: bool,
    need_group_times: bool,
    double_buffer: bool,
) -> Result<BatchAccum<'a>, String> {
    let shape = &plan.shapes[&batch.description];
    let need_uvw = matches!(ctx.plot.x_axis, MsAxis::UvWave | MsAxis::UvDistance);
    let mut frame_cache = FrameConversionCache::new(ctx.spectral.target_ref);
    let mut buffer_tracker =
        need_buffer_times.then(|| BufferTimeTracker::new(ctx.bins.expect("bins")));
    let mut group_times = need_group_times.then(|| (0..batch.groups).map(|_| None).collect());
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
    let rows = accumulate_batch_chunks(
        ctx,
        shape,
        &plan.slots[batch.range.clone()],
        need_uvw,
        double_buffer,
        &mut sums,
        &mut uvws,
        &mut frame_cache,
        &mut spec_acc,
        &mut buffer_tracker,
        &mut group_times,
    )?;
    Ok(BatchAccum {
        rows,
        sums,
        uvws,
        spec_acc,
        buffer_tracker,
        group_times,
    })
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
    let mut row_flag_buf = Vec::new();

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
        let f_row = vis.flags.unpack_row_into(r_idx, &mut row_flag_buf);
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
                let local_idx = chan * n_corr + corr;
                if f_row[local_idx] {
                    continue;
                }
                let idx = r_base + local_idx;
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
        let f_arr =
            ndarray::ArrayView2::from_shape(ndarray::ShapeBuilder::f((n_corr, n_chan)), f_row)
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
    let mut flag_session = casa_tables::TileReadSession::new();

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
                &mut flag_session,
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
    let setup = prepare_stream_ctx(ms, plot, input, false)?;
    let need_buffer_times = input.time_bins.is_some() && setup.spectral.need_freq_transform;
    let field = ms.field().map_err(|e| e.to_string())?;
    let windows = ms.spectral_window().map_err(|e| e.to_string())?;
    let ctx = setup.as_ctx(ms, plot, input, &field, &windows);
    let direct = if input.time_bins.is_none()
        && !setup.spectral.need_freq_transform
        && !matches!(plot.x_axis, MsAxis::UvWave | MsAxis::UvDistance)
        && !setup.use_time_projection
        && setup.derived.is_none()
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
            let Some((panels, spectra, total_rows, total_points)) = stream_planned_panels(
                &ctx,
                spec,
                arrays,
                need_buffer_times,
                setup.use_time_channel,
                setup.use_direct_single,
            )?
            else {
                return Ok(None);
            };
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

type PlannedPanels = (
    Vec<super::MsScatterPanelPayload>,
    Vec<Vec<PlotLayerData>>,
    usize,
    usize,
);

fn stream_planned_panels(
    ctx: &StreamCtx<'_>,
    spec: &MsExploreSpec,
    arrays: &Path,
    need_buffer_times: bool,
    use_time_channel: bool,
    use_direct_single: bool,
) -> Result<Option<PlannedPanels>, String> {
    let plot = ctx.plot;
    let plan = match ctx.input.time_bins {
        Some(bins) => Plan::new_binned(
            ctx.ms,
            spec,
            ctx.input,
            bins,
            ctx.spectral.need_freq,
            need_buffer_times,
            use_time_channel,
            use_direct_single,
        )?,
        None => Plan::new_bucketed(ctx.ms, spec, ctx.input, ctx.meta, ctx.spectral.need_freq)?,
    };
    let Some(plan) = plan else {
        return Ok(None);
    };
    if plot.x_axis == MsAxis::UvWave
        && !has_uniform_frequency_frame_ids(ctx.ms, plan.shapes.values().map(|s| s.window))
    {
        return Ok(None);
    }
    let mut frame_cache = FrameConversionCache::new(ctx.spectral.target_ref);
    let mut buffer_tracker =
        need_buffer_times.then(|| BufferTimeTracker::new(ctx.input.time_bins.expect("bins")));
    let need_uvw = matches!(plot.x_axis, MsAxis::UvWave | MsAxis::UvDistance);
    let need_spectral_acc = ctx.bins.is_none() && ctx.spectral.need_freq_transform;
    let per_bin_spectral = need_spectral_acc && plot.x_axis == MsAxis::Velocity;
    let wave_budget = planned_wave_budget_bytes();
    let max_par = planned_wave_max_parallel();
    let cfg = ctx.batches_cfg();
    let multi = plot.color_by != MsColorAxis::None;
    let mut writer = PlotPayloadWriter::open(arrays).map_err(|e| e.to_string())?;
    let (mut panels, mut spectra, mut total_rows, mut total_points) =
        (Vec::new(), Vec::new(), 0usize, 0usize);
    for &(id, ref batches) in &plan.panels {
        let mut sink = SeriesSink::new(&mut writer, multi);
        let panel_rows = if plot.averaging.avgbaseline {
            stream_baseline_averaged_panel(ctx, &plan, batches, &mut sink)?
        } else {
            let waves = plan_batch_waves_with_budget(
                batches,
                &plan.shapes,
                cfg,
                ctx.block_cols,
                need_uvw,
                need_spectral_acc,
                per_bin_spectral,
                false,
                max_par,
                wave_budget,
            );
            let mut r = 0usize;
            for wave in waves {
                let slice = &batches[wave];
                let computed = if slice.len() == 1 {
                    vec![accumulate_batch_only(
                        ctx,
                        &plan,
                        &slice[0],
                        need_buffer_times,
                        false,
                        true,
                    )?]
                } else {
                    slice
                        .par_iter()
                        .map(|b| {
                            accumulate_batch_only(ctx, &plan, b, need_buffer_times, false, false)
                        })
                        .collect::<Result<Vec<_>, String>>()?
                };
                for (b, acc) in slice.iter().zip(computed) {
                    if let (Some(global), Some(local)) =
                        (buffer_tracker.as_mut(), acc.buffer_tracker)
                    {
                        global.merge(local);
                    }
                    r += acc.rows;
                    flush_direct_batch(
                        ctx,
                        &plan.shapes[&b.description],
                        b,
                        &acc.sums,
                        acc.uvws.as_deref(),
                        &mut frame_cache,
                        &acc.spec_acc,
                        buffer_tracker.as_ref(),
                        &mut sink,
                    )?;
                    if let (Some(global), Some(bins), Some(&last_slot)) = (
                        buffer_tracker.as_mut(),
                        ctx.bins,
                        b.group_first_slots.last(),
                    ) {
                        global.prune_ended_before(bins.group(last_slot) + 1);
                    }
                }
            }
            r
        };
        push_finalized_panel(
            plot,
            ctx.field,
            ctx.windows,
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
    Ok(Some((panels, spectra, total_rows, total_points)))
}
