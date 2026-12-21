// SPDX-License-Identifier: LGPL-3.0-or-later
//! Streaming file-backed PlotMS figure builder for unaveraged and
//! channel-averaged-only plots (visibilities, weights, sigmas, UV-plane,
//! field/elevation buffers, all color axes, and spw/baseline/field/scan/corr
//! iteration). Reuses `time_spectra_io` block reading and single-FD paged sinks.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use casa_core::measures::MPosition;
use casa_core::{ArrayValue, Complex32, Complex64};
use casa_ms::MeasurementSet;
use casa_ms::derived::engine::MsCalEngine;
use casa_mstransform::WeightKind;
use ndarray::Ix2;
use rayon::prelude::*;

use super::plotms_columns;
use super::plotms_ordinates::channel_visibility_mean;
use super::plotms_row_axes;
use super::raw_output::RawScatterOutput;
use super::raw_stream_helpers::{
    MetaBlock, MetaCols, PanelKey, RawMode, SeriesCache, Shape, avg_derived_packed,
    avg_single_packed, block_columns, build_shapes_and_runs, classify, prepare_elevation_engine,
    project_complex, project_unaveraged_y, split_series, uv_any_clear,
};
use super::time_spectra::PlotMsFigureData;
use super::time_spectra_columns::{
    BlockColumns, BlockVis, DerivedOp, FallbackReader, PackedVis, RowWeightBufs, STREAM_BLOCK_ROWS,
    SeriesSink,
};
use super::time_spectra_io::{PagedPanelSeriesStore, read_block_uvw_into, update_bounds};
use super::{
    MsAxis, MsColorAxis, MsExploreSpec, MsIterationAxis, MsPlotPreset, MsPlotSpec,
    MsScatterPanelPayload, PlotMsInput, SelectedArrayColumn, WeightSpectrumColumn,
    apply_page_header_lines, float_axis_values, metres_to_wavelengths, plotms_page_headers,
    selected_i32_values, uvw_metres_coordinate,
};
use crate::PlotPayloadWriter;

struct StreamCtx<'a> {
    ms: &'a MeasurementSet,
    plot: &'a MsPlotSpec,
    input: &'a PlotMsInput<'a>,
    meta: &'a MetaCols,
    field: &'a casa_ms::subtables::field::MsField<'a>,
    windows: &'a casa_ms::subtables::spectral_window::MsSpectralWindow<'a>,
    elev_engine: Option<(MsCalEngine, MPosition)>,
    block_cols: BlockColumns,
    mode: RawMode,
    derived: Option<DerivedOp>,
    avg_channel: bool,
    channel_derived: bool,
    data_weight_kind: WeightKind,
    model_weight_kind: WeightKind,
    primary_weight_kind: WeightKind,
}

impl StreamCtx<'_> {
    fn coord(
        &self,
        axis: MsAxis,
        shape: &Shape,
        bin_idx: usize,
        slot: usize,
        uvw: Option<[f64; 3]>,
        elev: Option<f64>,
    ) -> (f64, f64) {
        match axis {
            MsAxis::Time => {
                let t = self.meta.times.as_ref().expect("times loaded")[slot];
                (t, t)
            }
            MsAxis::Channel | MsAxis::Frequency => shape.bin_x[bin_idx],
            MsAxis::Field => {
                let f = f64::from(self.meta.fields.as_ref().expect("fields loaded")[slot]);
                (f, f)
            }
            MsAxis::Elevation => {
                let e = elev.expect("elevation computed");
                (e, e)
            }
            a if a.uses_uvw() => {
                let m = uvw_metres_coordinate(a, uvw.expect("uvw present"));
                let v = if a.uses_wavelengths() {
                    metres_to_wavelengths(m, shape.bin_freq_hz[bin_idx])
                } else {
                    m
                };
                (v, v)
            }
            _ => unreachable!("checked by classify"),
        }
    }

    fn x_coords(
        &self,
        shape: &Shape,
        bin_idx: usize,
        slot: usize,
        uvw: Option<[f64; 3]>,
        elev: Option<f64>,
    ) -> (f64, f64) {
        self.coord(self.plot.x_axis, shape, bin_idx, slot, uvw, elev)
    }

    fn elevation_at(&self, slot: usize) -> Result<Option<f64>, String> {
        let Some((engine, pos)) = &self.elev_engine else {
            return Ok(None);
        };
        let t = self.meta.times.as_ref().expect("times")[slot];
        let f = self.meta.fields.as_ref().expect("fields")[slot];
        plotms_row_axes::array_horizontal_value(engine, MsAxis::Elevation, t, f, pos.clone())
            .map(Some)
    }

    fn panel_key(&self, slot: usize, corr_code: i32) -> PanelKey {
        match self.plot.iteration.iteraxis {
            Some(MsIterationAxis::Baseline) => PanelKey::Baseline(
                self.meta.ant1.as_ref().expect("ant1")[slot],
                self.meta.ant2.as_ref().expect("ant2")[slot],
            ),
            Some(MsIterationAxis::Correlation) => PanelKey::Corr(corr_code, 0),
            _ => PanelKey::Id(0),
        }
    }
}

enum EmitTarget<'a, 'w> {
    Single(&'a mut SeriesSink<'w>),
    ByPanel {
        store: &'a mut PagedPanelSeriesStore<PanelKey>,
        row_counts: &'a mut BTreeMap<PanelKey, usize>,
        per_corr: bool,
    },
}

impl EmitTarget<'_, '_> {
    #[allow(clippy::too_many_arguments)]
    fn push(
        &mut self,
        panel: PanelKey,
        key: &str,
        label: &str,
        x_raw: f64,
        x_scaled: f64,
        y: f64,
        row_hit: &mut bool,
    ) -> Result<(), String> {
        match self {
            Self::Single(sink) => {
                sink.write_point(key, label, key, x_raw, x_scaled, y)?;
                *row_hit = true;
            }
            Self::ByPanel { store, .. } => {
                store.push(panel, key, label, key, x_raw, x_scaled, y)?;
                *row_hit = true;
            }
        }
        Ok(())
    }

    fn write_bytes_with_bounds(
        &mut self,
        bytes: &[u8],
        bounds: Option<[(f64, f64); 2]>,
        points: usize,
    ) -> Result<(), String> {
        match self {
            Self::Single(sink) => sink.write_bytes_with_bounds(bytes, bounds, points),
            Self::ByPanel { .. } => {
                Err("write_bytes_with_bounds requires EmitTarget::Single".into())
            }
        }
    }

    fn note_corr_row(&mut self, corr_code: i32) {
        if let Self::ByPanel {
            row_counts,
            per_corr: true,
            ..
        } = self
        {
            *row_counts.entry(PanelKey::Corr(corr_code, 0)).or_default() += 1;
        }
    }

    fn note_panel_row(&mut self, panel: PanelKey) {
        if let Self::ByPanel {
            row_counts,
            per_corr: false,
            ..
        } = self
        {
            *row_counts.entry(panel).or_default() += 1;
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn eval_vis_packed_y(
    ctx: &StreamCtx<'_>,
    bin: &super::ChannelBin,
    n_chan: usize,
    n_corr: usize,
    r_base: usize,
    corr: usize,
    d_slice: &[casa_core::Complex32],
    m_slice: Option<&[casa_core::Complex32]>,
    f_slice: &[bool],
    w_spec: Option<&[f32]>,
    s_spec: Option<&[f32]>,
    row_w: &RowWeightBufs,
) -> Option<f64> {
    let axis = ctx.plot.y_axis();
    if !ctx.avg_channel {
        let idx = r_base + bin.start * n_corr + corr;
        if f_slice[idx] {
            return None;
        }
        let v = d_slice[idx];
        let obs64 = Complex64::new(f64::from(v.re), f64::from(v.im));
        let mod64 = m_slice.map(|m| {
            let mv = m[idx];
            Complex64::new(f64::from(mv.re), f64::from(mv.im))
        });
        return project_unaveraged_y(axis, ctx.derived, obs64, mod64);
    }
    if let Some(op) = ctx.derived {
        avg_derived_packed(
            ctx.data_weight_kind,
            ctx.model_weight_kind,
            ctx.primary_weight_kind,
            op,
            axis,
            bin,
            n_chan,
            n_corr,
            r_base,
            corr,
            d_slice,
            m_slice.expect("derived packed block has model"),
            f_slice,
            w_spec,
            s_spec,
            row_w,
        )
    } else {
        avg_single_packed(
            ctx.data_weight_kind,
            ctx.channel_derived,
            axis,
            bin,
            n_chan,
            n_corr,
            r_base,
            corr,
            d_slice,
            f_slice,
            w_spec,
            s_spec,
            row_w,
        )
    }
}

#[allow(clippy::too_many_arguments)]
fn emit_vis_packed(
    ctx: &StreamCtx<'_>,
    shape: &Shape,
    slots: &[usize],
    vis: &PackedVis,
    block_uvw: Option<&[[f64; 3]]>,
    row_w: &mut RowWeightBufs,
    cache: &mut SeriesCache,
    target: &mut EmitTarget<'_, '_>,
) -> Result<(usize, usize), String> {
    if matches!(target, EmitTarget::Single(_))
        && ctx.plot.color_by == MsColorAxis::None
        && slots.len() >= 256
    {
        return emit_vis_packed_parallel(ctx, shape, slots, vis, block_uvw, target);
    }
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
    let need_w = ctx.avg_channel
        && (ctx.data_weight_kind != WeightKind::Unit
            || ctx.model_weight_kind != WeightKind::Unit
            || ctx.primary_weight_kind != WeightKind::Unit);
    let (mut rows_out, mut points_out) = (0usize, 0usize);

    for (r_idx, &slot) in slots.iter().enumerate() {
        let r_base = r_idx * row_stride;
        let uvw = block_uvw.map(|u| u[r_idx]);
        if need_w {
            row_w.load(vis, r_idx)?;
        }
        let mut contributed = false;
        for (ki, &corr) in shape.correlations.iter().enumerate() {
            let corr_code = shape.corr_codes[ki];
            let mut corr_hit = false;
            for (bi, bin) in shape.bins.iter().enumerate() {
                let Some(y_value) = eval_vis_packed_y(
                    ctx, bin, n_chan, n_corr, r_base, corr, d_slice, m_slice, f_slice, w_spec,
                    s_spec, row_w,
                ) else {
                    continue;
                };
                let (x_raw, x_scaled) = ctx.x_coords(shape, bi, slot, uvw, None);
                let (key, label) = cache.get(
                    ctx.plot.color_by,
                    shape,
                    ctx.meta,
                    ctx.field,
                    ctx.windows,
                    slot,
                    ki,
                    bi,
                );
                target.push(
                    ctx.panel_key(slot, corr_code),
                    key,
                    label,
                    x_raw,
                    x_scaled,
                    y_value,
                    &mut corr_hit,
                )?;
                points_out += 1;
            }
            if corr_hit {
                contributed = true;
                target.note_corr_row(corr_code);
            }
        }
        if contributed {
            rows_out += 1;
            target.note_panel_row(ctx.panel_key(slot, 0));
        }
    }
    Ok((rows_out, points_out))
}

fn emit_vis_packed_parallel(
    ctx: &StreamCtx<'_>,
    shape: &Shape,
    slots: &[usize],
    vis: &PackedVis,
    block_uvw: Option<&[[f64; 3]]>,
    target: &mut EmitTarget<'_, '_>,
) -> Result<(usize, usize), String> {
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
    let need_w = ctx.avg_channel
        && (ctx.data_weight_kind != WeightKind::Unit
            || ctx.model_weight_kind != WeightKind::Unit
            || ctx.primary_weight_kind != WeightKind::Unit);
    let sub_chunks: Vec<(&[usize], usize)> = slots
        .chunks(128)
        .enumerate()
        .map(|(i, s)| (s, i * 128))
        .collect();
    let projected: Vec<_> = sub_chunks
        .par_iter()
        .map(|&(sub_slots, start_r)| {
            let mut bytes = Vec::new();
            let mut bounds = None;
            let (mut r_out, mut p_out) = (0usize, 0usize);
            let mut local_w = RowWeightBufs::default();
            for (offset, &slot) in sub_slots.iter().enumerate() {
                let r_idx = start_r + offset;
                let r_base = r_idx * row_stride;
                let uvw = block_uvw.map(|u| u[r_idx]);
                if need_w {
                    local_w.load(vis, r_idx)?;
                }
                let mut contributed = false;
                for &corr in &shape.correlations {
                    for (bi, bin) in shape.bins.iter().enumerate() {
                        let Some(y_value) = eval_vis_packed_y(
                            ctx, bin, n_chan, n_corr, r_base, corr, d_slice, m_slice, f_slice,
                            w_spec, s_spec, &local_w,
                        ) else {
                            continue;
                        };
                        let (x_raw, x_scaled) = ctx.x_coords(shape, bi, slot, uvw, None);
                        bytes.extend_from_slice(&x_scaled.to_le_bytes());
                        bytes.extend_from_slice(&y_value.to_le_bytes());
                        update_bounds(&mut bounds, x_raw, y_value);
                        contributed = true;
                        p_out += 1;
                    }
                }
                if contributed {
                    r_out += 1;
                }
            }
            Ok::<_, String>((bytes, bounds, r_out, p_out))
        })
        .collect();
    let (mut rows_out, mut points_out) = (0usize, 0usize);
    for res in projected {
        let (bytes, bounds, r, p) = res?;
        target.write_bytes_with_bounds(&bytes, bounds, p)?;
        rows_out += r;
        points_out += p;
    }
    Ok((rows_out, points_out))
}

#[allow(clippy::too_many_arguments)]
fn emit_vis_fallback(
    ctx: &StreamCtx<'_>,
    shape: &Shape,
    slots: &[usize],
    rows: &[usize],
    block_uvw: Option<&[[f64; 3]]>,
    cache: &mut SeriesCache,
    target: &mut EmitTarget<'_, '_>,
) -> Result<(usize, usize), String> {
    let fb = FallbackReader::new(ctx.ms, ctx.block_cols, rows, ctx.input)?;
    let axis = ctx.plot.y_axis();
    let data_weighted = ctx.data_weight_kind != WeightKind::Unit;
    let model_weighted = ctx.model_weight_kind != WeightKind::Unit;
    let check_primary = ctx.primary_weight_kind != WeightKind::Unit;
    let (mut rows_out, mut points_out) = (0usize, 0usize);

    for (r_idx, &slot) in slots.iter().enumerate() {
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
        let data_w = ctx
            .avg_channel
            .then(|| fb.row_weights(r_idx, ctx.data_weight_kind, shape.ncorr, shape.nchan))
            .transpose()?
            .flatten();
        let model_w = (ctx.avg_channel && ctx.model_weight_kind != ctx.data_weight_kind)
            .then(|| fb.row_weights(r_idx, ctx.model_weight_kind, shape.ncorr, shape.nchan))
            .transpose()?
            .flatten();
        let prim_w = (ctx.avg_channel
            && ctx.primary_weight_kind != ctx.data_weight_kind
            && ctx.primary_weight_kind != ctx.model_weight_kind)
            .then(|| fb.row_weights(r_idx, ctx.primary_weight_kind, shape.ncorr, shape.nchan))
            .transpose()?
            .flatten();
        let uvw = block_uvw.map(|u| u[r_idx]);
        let mut contributed = false;
        for (ki, &corr) in shape.correlations.iter().enumerate() {
            let corr_code = shape.corr_codes[ki];
            let mut corr_hit = false;
            for (bi, bin) in shape.bins.iter().enumerate() {
                let y_value = if !ctx.avg_channel {
                    let chan = bin.start;
                    if f_view[[corr, chan]] {
                        continue;
                    }
                    let cell_idx = corr * d_grid.chan_count + chan;
                    let obs64 = d_grid.values[cell_idx];
                    let mod64 = m_grid.as_ref().map(|m| m.values[cell_idx]);
                    let Some(y) = project_unaveraged_y(axis, ctx.derived, obs64, mod64) else {
                        continue;
                    };
                    y
                } else {
                    let mut sum_obs = Complex32::new(0.0, 0.0);
                    let mut sum_mod = Complex32::new(0.0, 0.0);
                    let (mut sum64, mut unw64) =
                        (Complex64::new(0.0, 0.0), Complex64::new(0.0, 0.0));
                    let (mut w_obs_s, mut w_mod_s, mut w_prim_s) = (0.0_f32, 0.0_f32, 0.0_f64);
                    let mut count = 0_usize;
                    for chan in bin.channels() {
                        if chan >= shape.nchan || f_view[[corr, chan]] {
                            continue;
                        }
                        let ci = corr * d_grid.chan_count + chan;
                        let wo = data_w.as_ref().map_or(1.0_f64, |g| g.values[ci]);
                        let wo32 = wo as f32;
                        let wm = if ctx.model_weight_kind == ctx.data_weight_kind {
                            wo32
                        } else {
                            model_w.as_ref().map_or(1.0_f32, |g| g.values[ci] as f32)
                        };
                        let wp = if ctx.primary_weight_kind == ctx.data_weight_kind {
                            wo
                        } else if ctx.primary_weight_kind == ctx.model_weight_kind {
                            f64::from(wm)
                        } else {
                            prim_w.as_ref().map_or(1.0, |g| g.values[ci])
                        };
                        let v64 = d_grid.values[ci];
                        if let Some(m) = m_grid.as_ref() {
                            let m64 = m.values[ci];
                            sum_mod += Complex32::new(m64.re as f32, m64.im as f32) * wm;
                            w_mod_s += wm;
                        }
                        sum_obs += Complex32::new(v64.re as f32, v64.im as f32) * wo32;
                        w_obs_s += wo32;
                        sum64 += v64 * wo;
                        unw64 += v64;
                        w_prim_s += wp;
                        count += 1;
                    }
                    if count == 0 || (check_primary && w_prim_s <= 0.0) {
                        continue;
                    }
                    if let Some(op) = ctx.derived {
                        let mo = channel_visibility_mean(
                            sum_obs,
                            if data_weighted { w_obs_s } else { count as f32 },
                            data_weighted,
                        );
                        let mm = channel_visibility_mean(
                            sum_mod,
                            if model_weighted {
                                w_mod_s
                            } else {
                                count as f32
                            },
                            model_weighted,
                        );
                        let Some(y) = op.to_projection().axis_value(axis, [mo, mm], true) else {
                            continue;
                        };
                        y
                    } else if ctx.channel_derived {
                        let norm = if data_weighted { w_obs_s } else { count as f32 };
                        project_complex(axis, channel_visibility_mean(sum_obs, norm, data_weighted))
                    } else if data_weighted && w_obs_s > 0.0 {
                        project_complex(axis, sum64 / f64::from(w_obs_s))
                    } else {
                        project_complex(axis, unw64 / count as f64)
                    }
                };
                let (x_raw, x_scaled) = ctx.x_coords(shape, bi, slot, uvw, None);
                let (key, label) = cache.get(
                    ctx.plot.color_by,
                    shape,
                    ctx.meta,
                    ctx.field,
                    ctx.windows,
                    slot,
                    ki,
                    bi,
                );
                target.push(
                    ctx.panel_key(slot, corr_code),
                    key,
                    label,
                    x_raw,
                    x_scaled,
                    y_value,
                    &mut corr_hit,
                )?;
                points_out += 1;
            }
            if corr_hit {
                contributed = true;
                target.note_corr_row(corr_code);
            }
        }
        if contributed {
            rows_out += 1;
            target.note_panel_row(ctx.panel_key(slot, 0));
        }
    }
    Ok((rows_out, points_out))
}

#[allow(clippy::too_many_arguments)]
fn emit_non_vis_packed(
    ctx: &StreamCtx<'_>,
    shape: &Shape,
    slots: &[usize],
    meta_block: &MetaBlock,
    block_uvw: Option<&[[f64; 3]]>,
    w_buf: &mut Vec<f32>,
    buf_emitted: &mut Vec<bool>,
    buf_elev: &mut Option<f64>,
    cache: &mut SeriesCache,
    target: &mut EmitTarget<'_, '_>,
) -> Result<(usize, usize), String> {
    let f_slice = meta_block
        .flags
        .as_ref()
        .and_then(|f| f.as_slice_memory_order());
    let uv_weight = ctx.plot.x_axis.is_uv_weight_pair(ctx.plot.y_axis());
    let (n_corr, n_chan) = (shape.ncorr, shape.nchan);
    let row_stride = n_corr * n_chan;
    let (mut rows_out, mut points_out) = (0usize, 0usize);

    if let RawMode::UvPlane { per_channel } = ctx.mode
        && matches!(target, EmitTarget::Single(_))
        && ctx.plot.color_by == MsColorAxis::None
        && slots.len() >= 256
    {
        return emit_uv_plane_parallel(
            ctx,
            shape,
            slots,
            f_slice.expect("checked layout"),
            block_uvw,
            per_channel,
            target,
        );
    }

    for (r_idx, &slot) in slots.iter().enumerate() {
        let r_base = r_idx * row_stride;
        let uvw = block_uvw.map(|u| u[r_idx]);
        let mut contributed = false;
        match ctx.mode {
            RawMode::WeightSigma => {
                meta_block
                    .weight_or_sigma
                    .as_ref()
                    .expect("weight/sigma block")
                    .extract_weight_slice(r_idx, n_corr, false, w_buf)?;
                for (ki, &corr) in shape.correlations.iter().enumerate() {
                    let y_value = f64::from(w_buf[corr]);
                    let corr_code = shape.corr_codes[ki];
                    let mut corr_hit = false;
                    for (bi, bin) in shape.bins.iter().enumerate() {
                        if uv_weight
                            && bin.channels().all(|ch| {
                                ch < n_chan
                                    && f_slice.expect("uv_weight loads flags")
                                        [r_base + ch * n_corr + corr]
                            })
                        {
                            continue;
                        }
                        let (x_raw, x_scaled) = ctx.x_coords(shape, bi, slot, uvw, None);
                        let (key, label) = cache.get(
                            ctx.plot.color_by,
                            shape,
                            ctx.meta,
                            ctx.field,
                            ctx.windows,
                            slot,
                            ki,
                            bi,
                        );
                        target.push(
                            ctx.panel_key(slot, corr_code),
                            key,
                            label,
                            x_raw,
                            x_scaled,
                            y_value,
                            &mut corr_hit,
                        )?;
                        points_out += 1;
                    }
                    if corr_hit {
                        contributed = true;
                        target.note_corr_row(corr_code);
                    }
                }
            }
            RawMode::UvPlane { per_channel } => {
                let f_slice = f_slice.expect("checked layout");
                let n_bins = if per_channel { shape.bins.len() } else { 1 };
                for bi in 0..n_bins {
                    if !uv_any_clear(
                        f_slice,
                        r_base,
                        n_corr,
                        n_chan,
                        &shape.correlations,
                        per_channel.then_some(&shape.bins[bi]),
                    ) {
                        continue;
                    }
                    let (x_raw, x_scaled) = ctx.x_coords(shape, bi, slot, uvw, None);
                    let (_, y_value) = ctx.coord(ctx.plot.y_axis(), shape, bi, slot, uvw, None);
                    let (key, label) = cache.get(
                        ctx.plot.color_by,
                        shape,
                        ctx.meta,
                        ctx.field,
                        ctx.windows,
                        slot,
                        0,
                        bi,
                    );
                    target.push(
                        ctx.panel_key(slot, 0),
                        key,
                        label,
                        x_raw,
                        x_scaled,
                        y_value,
                        &mut contributed,
                    )?;
                    points_out += 1;
                }
            }
            RawMode::MetadataBuffer { per_channel } => {
                let f_slice = f_slice.expect("checked layout");
                if ctx.meta.buffer_starts[slot] {
                    buf_emitted.clear();
                    buf_emitted.resize(if per_channel { shape.bins.len() } else { 1 }, false);
                    *buf_elev = ctx.elevation_at(slot)?;
                }
                for (bi, emitted) in buf_emitted.iter_mut().enumerate() {
                    if *emitted {
                        continue;
                    }
                    if !uv_any_clear(
                        f_slice,
                        r_base,
                        n_corr,
                        n_chan,
                        &shape.correlations,
                        per_channel.then_some(&shape.bins[bi]),
                    ) {
                        continue;
                    }
                    *emitted = true;
                    let (x_raw, x_scaled) = ctx.x_coords(shape, bi, slot, uvw, *buf_elev);
                    let (_, y_value) =
                        ctx.coord(ctx.plot.y_axis(), shape, bi, slot, uvw, *buf_elev);
                    let (key, label) = cache.get(
                        ctx.plot.color_by,
                        shape,
                        ctx.meta,
                        ctx.field,
                        ctx.windows,
                        slot,
                        0,
                        bi,
                    );
                    target.push(
                        ctx.panel_key(slot, 0),
                        key,
                        label,
                        x_raw,
                        x_scaled,
                        y_value,
                        &mut contributed,
                    )?;
                    points_out += 1;
                }
            }
            RawMode::Visibility => unreachable!("handled by emit_vis_packed"),
        }
        if contributed {
            rows_out += 1;
            target.note_panel_row(ctx.panel_key(slot, 0));
        }
    }
    Ok((rows_out, points_out))
}

fn emit_uv_plane_parallel(
    ctx: &StreamCtx<'_>,
    shape: &Shape,
    slots: &[usize],
    f_slice: &[bool],
    block_uvw: Option<&[[f64; 3]]>,
    per_channel: bool,
    target: &mut EmitTarget<'_, '_>,
) -> Result<(usize, usize), String> {
    let (n_corr, n_chan) = (shape.ncorr, shape.nchan);
    let row_stride = n_corr * n_chan;
    let n_bins = if per_channel { shape.bins.len() } else { 1 };
    let sub_chunks: Vec<(&[usize], usize)> = slots
        .chunks(128)
        .enumerate()
        .map(|(i, s)| (s, i * 128))
        .collect();
    let projected: Vec<_> = sub_chunks
        .par_iter()
        .map(|&(sub_slots, start_r)| {
            let mut bytes = Vec::new();
            let mut bounds = None;
            let (mut r_out, mut p_out) = (0usize, 0usize);
            for (offset, &slot) in sub_slots.iter().enumerate() {
                let r_idx = start_r + offset;
                let r_base = r_idx * row_stride;
                let uvw = block_uvw.map(|u| u[r_idx]);
                let mut contributed = false;
                for bi in 0..n_bins {
                    if !uv_any_clear(
                        f_slice,
                        r_base,
                        n_corr,
                        n_chan,
                        &shape.correlations,
                        per_channel.then_some(&shape.bins[bi]),
                    ) {
                        continue;
                    }
                    let (x_raw, x_scaled) = ctx.x_coords(shape, bi, slot, uvw, None);
                    let (_, y_value) = ctx.coord(ctx.plot.y_axis(), shape, bi, slot, uvw, None);
                    bytes.extend_from_slice(&x_scaled.to_le_bytes());
                    bytes.extend_from_slice(&y_value.to_le_bytes());
                    update_bounds(&mut bounds, x_raw, y_value);
                    contributed = true;
                    p_out += 1;
                }
                if contributed {
                    r_out += 1;
                }
            }
            (bytes, bounds, r_out, p_out)
        })
        .collect();
    let (mut rows_out, mut points_out) = (0usize, 0usize);
    for (bytes, bounds, r, p) in projected {
        target.write_bytes_with_bounds(&bytes, bounds, p)?;
        rows_out += r;
        points_out += p;
    }
    Ok((rows_out, points_out))
}

#[allow(clippy::too_many_arguments)]
fn emit_non_vis_fallback(
    ctx: &StreamCtx<'_>,
    shape: &Shape,
    slots: &[usize],
    rows: &[usize],
    block_uvw: Option<&[[f64; 3]]>,
    buf_emitted: &mut Vec<bool>,
    buf_elev: &mut Option<f64>,
    cache: &mut SeriesCache,
    target: &mut EmitTarget<'_, '_>,
) -> Result<(usize, usize), String> {
    let table = ctx.ms.main_table();
    let uv_weight = ctx.plot.x_axis.is_uv_weight_pair(ctx.plot.y_axis());
    let need_flags = ctx.mode != RawMode::WeightSigma || uv_weight;
    let flags_col = need_flags
        .then(|| SelectedArrayColumn::load(table, "FLAG", rows))
        .transpose()?;
    let weight_col = match ctx.mode {
        RawMode::WeightSigma => {
            let name = if ctx.plot.y_axis() == MsAxis::Sigma {
                "SIGMA"
            } else {
                "WEIGHT"
            };
            Some(SelectedArrayColumn::load(table, name, rows)?)
        }
        _ => None,
    };
    let (mut rows_out, mut points_out) = (0usize, 0usize);
    for (r_idx, &slot) in slots.iter().enumerate() {
        let cell = flags_col.as_ref().map(|c| c.get(r_idx)).transpose()?;
        let f_view = match cell.as_deref() {
            Some(ArrayValue::Bool(f_arr)) => Some(
                f_arr
                    .view()
                    .into_dimensionality::<Ix2>()
                    .map_err(|_| "PlotMS requires 2D flags")?,
            ),
            Some(_) => return Err("PlotMS requires Boolean flags".into()),
            None => None,
        };
        let uvw = block_uvw.map(|u| u[r_idx]);
        let mut contributed = false;
        match ctx.mode {
            RawMode::WeightSigma => {
                let col = weight_col.as_ref().expect("weight col");
                let vals = float_axis_values(&*col.get(r_idx)?, shape.ncorr, col.column)?;
                for (ki, &corr) in shape.correlations.iter().enumerate() {
                    let y_value = vals[corr];
                    let corr_code = shape.corr_codes[ki];
                    let mut corr_hit = false;
                    for (bi, bin) in shape.bins.iter().enumerate() {
                        if uv_weight
                            && bin.channels().all(|ch| {
                                ch < shape.nchan
                                    && f_view.expect("uv_weight loads flags")[[corr, ch]]
                            })
                        {
                            continue;
                        }
                        let (x_raw, x_scaled) = ctx.x_coords(shape, bi, slot, uvw, None);
                        let (key, label) = cache.get(
                            ctx.plot.color_by,
                            shape,
                            ctx.meta,
                            ctx.field,
                            ctx.windows,
                            slot,
                            ki,
                            bi,
                        );
                        target.push(
                            ctx.panel_key(slot, corr_code),
                            key,
                            label,
                            x_raw,
                            x_scaled,
                            y_value,
                            &mut corr_hit,
                        )?;
                        points_out += 1;
                    }
                    if corr_hit {
                        contributed = true;
                        target.note_corr_row(corr_code);
                    }
                }
            }
            RawMode::UvPlane { per_channel } | RawMode::MetadataBuffer { per_channel } => {
                let f_view = f_view.expect("checked layout");
                let is_buf = matches!(ctx.mode, RawMode::MetadataBuffer { .. });
                if is_buf && ctx.meta.buffer_starts[slot] {
                    buf_emitted.clear();
                    buf_emitted.resize(if per_channel { shape.bins.len() } else { 1 }, false);
                    *buf_elev = ctx.elevation_at(slot)?;
                }
                let elev = if is_buf { *buf_elev } else { None };
                let n_bins = if per_channel { shape.bins.len() } else { 1 };
                for (bi, bin) in shape.bins.iter().enumerate().take(n_bins) {
                    if is_buf && buf_emitted[bi] {
                        continue;
                    }
                    let any_clear = if per_channel {
                        bin.channels().any(|ch| {
                            ch < shape.nchan && shape.correlations.iter().any(|&c| !f_view[[c, ch]])
                        })
                    } else {
                        (0..shape.nchan)
                            .any(|ch| shape.correlations.iter().any(|&c| !f_view[[c, ch]]))
                    };
                    if !any_clear {
                        continue;
                    }
                    if let Some(flag) = is_buf.then(|| &mut buf_emitted[bi]) {
                        *flag = true;
                    }
                    let (x_raw, x_scaled) = ctx.x_coords(shape, bi, slot, uvw, elev);
                    let (_, y_value) = ctx.coord(ctx.plot.y_axis(), shape, bi, slot, uvw, elev);
                    let (key, label) = cache.get(
                        ctx.plot.color_by,
                        shape,
                        ctx.meta,
                        ctx.field,
                        ctx.windows,
                        slot,
                        0,
                        bi,
                    );
                    target.push(
                        ctx.panel_key(slot, 0),
                        key,
                        label,
                        x_raw,
                        x_scaled,
                        y_value,
                        &mut contributed,
                    )?;
                    points_out += 1;
                }
            }
            RawMode::Visibility => unreachable!("handled by emit_vis_fallback"),
        }
        if contributed {
            rows_out += 1;
            target.note_panel_row(ctx.panel_key(slot, 0));
        }
    }
    Ok((rows_out, points_out))
}

enum RawBlockData {
    Vis(BlockVis),
    Meta(Option<MetaBlock>),
}

type RawChunkRead = (Option<Vec<[f64; 3]>>, RawBlockData);

#[allow(clippy::too_many_arguments)]
fn read_raw_chunk(
    ctx: &StreamCtx<'_>,
    shape: &Shape,
    chunk: &[usize],
    need_uvw: bool,
    need_flags: bool,
    weight_col: Option<&'static str>,
    block_rows: &mut Vec<usize>,
    uvw_buf: &mut Vec<f64>,
) -> Result<RawChunkRead, String> {
    block_rows.clear();
    block_rows.extend(chunk.iter().map(|&slot| ctx.input.row_order[slot]));
    let block_uvw = if need_uvw {
        let mut out = Vec::with_capacity(block_rows.len());
        read_block_uvw_into(ctx.ms, block_rows, uvw_buf, &mut out)?;
        Some(out)
    } else {
        None
    };
    let data = if ctx.mode == RawMode::Visibility {
        RawBlockData::Vis(BlockVis::read(
            ctx.ms,
            ctx.block_cols,
            block_rows,
            shape.ncorr,
            shape.nchan,
        )?)
    } else {
        RawBlockData::Meta(MetaBlock::read(
            ctx.ms,
            block_rows,
            shape.ncorr,
            shape.nchan,
            need_flags,
            weight_col,
        )?)
    };
    Ok((block_uvw, data))
}

#[allow(clippy::too_many_arguments)]
fn stream_run(
    ctx: &StreamCtx<'_>,
    shape: &Shape,
    run_slots: &[usize],
    row_w: &mut RowWeightBufs,
    w_buf: &mut Vec<f32>,
    buf_emitted: &mut Vec<bool>,
    buf_elev: &mut Option<f64>,
    block_rows: &mut Vec<usize>,
    uvw_buf: &mut Vec<f64>,
    uvw_out: &mut Vec<[f64; 3]>,
    cache: &mut SeriesCache,
    target: &mut EmitTarget<'_, '_>,
) -> Result<(usize, usize), String> {
    let need_uvw = ctx.plot.x_axis.uses_uvw() || ctx.plot.y_axis().uses_uvw();
    let need_flags =
        ctx.mode != RawMode::WeightSigma || ctx.plot.x_axis.is_uv_weight_pair(ctx.plot.y_axis());
    let weight_col =
        matches!(ctx.mode, RawMode::WeightSigma).then_some(if ctx.plot.y_axis() == MsAxis::Sigma {
            "SIGMA"
        } else {
            "WEIGHT"
        });
    let _ = uvw_out;
    let (mut rows_out, mut points_out) = (0usize, 0usize);
    let mut emit_chunk = |chunk: &[usize],
                          uvw_vec: Option<Vec<[f64; 3]>>,
                          data: RawBlockData|
     -> Result<(usize, usize), String> {
        let uvw_slice = uvw_vec.as_deref();
        match data {
            RawBlockData::Vis(BlockVis::Packed(packed)) => {
                emit_vis_packed(ctx, shape, chunk, &packed, uvw_slice, row_w, cache, target)
            }
            RawBlockData::Vis(BlockVis::Fallback { rows }) => {
                emit_vis_fallback(ctx, shape, chunk, &rows, uvw_slice, cache, target)
            }
            RawBlockData::Meta(Some(mb)) => emit_non_vis_packed(
                ctx,
                shape,
                chunk,
                &mb,
                uvw_slice,
                w_buf,
                buf_emitted,
                buf_elev,
                cache,
                target,
            ),
            RawBlockData::Meta(None) => {
                let fallback_rows: Vec<usize> = chunk
                    .iter()
                    .map(|&slot| ctx.input.row_order[slot])
                    .collect();
                emit_non_vis_fallback(
                    ctx,
                    shape,
                    chunk,
                    &fallback_rows,
                    uvw_slice,
                    buf_emitted,
                    buf_elev,
                    cache,
                    target,
                )
            }
        }
    };
    if run_slots.len() <= STREAM_BLOCK_ROWS {
        for chunk in run_slots.chunks(STREAM_BLOCK_ROWS) {
            let (uvw_vec, data) = read_raw_chunk(
                ctx, shape, chunk, need_uvw, need_flags, weight_col, block_rows, uvw_buf,
            )?;
            let (r, p) = emit_chunk(chunk, uvw_vec, data)?;
            rows_out += r;
            points_out += p;
        }
        return Ok((rows_out, points_out));
    }
    type RawItem<'c> = (&'c [usize], Option<Vec<[f64; 3]>>, RawBlockData);
    std::thread::scope(|scope| {
        let (tx, rx) = std::sync::mpsc::sync_channel::<Result<RawItem<'_>, String>>(1);
        let reader = scope.spawn(move || {
            let mut reader_rows = Vec::with_capacity(STREAM_BLOCK_ROWS);
            let mut reader_uvw = Vec::new();
            for chunk in run_slots.chunks(STREAM_BLOCK_ROWS) {
                match read_raw_chunk(
                    ctx,
                    shape,
                    chunk,
                    need_uvw,
                    need_flags,
                    weight_col,
                    &mut reader_rows,
                    &mut reader_uvw,
                ) {
                    Ok((uvw_vec, data)) => {
                        if tx.send(Ok((chunk, uvw_vec, data))).is_err() {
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
                Ok((chunk, uvw_vec, data)) => match emit_chunk(chunk, uvw_vec, data) {
                    Ok((r, p)) => {
                        rows_out += r;
                        points_out += p;
                    }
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
        status.map(|()| (rows_out, points_out))
    })
}

pub(super) fn stream(
    ms: &MeasurementSet,
    spec: &MsExploreSpec,
    input: &PlotMsInput<'_>,
    arrays: &Path,
    clock_reference: Option<i64>,
) -> Result<Option<PlotMsFigureData>, String> {
    let [plot] = spec.plots.as_slice() else {
        return Ok(None);
    };
    let Some(mode) = classify(ms, plot, input) else {
        return Ok(None);
    };
    if spec.max_plot_points != usize::MAX {
        return Ok(None);
    }
    spec.validate_with_plotms(false, false, true)?;
    let avg_channel = plot.averaging.avgchannel.is_some_and(|w| w > 1);
    let derived = (mode == RawMode::Visibility)
        .then(|| DerivedOp::from_column(plot.data_column))
        .flatten();
    let channel_derived = mode == RawMode::Visibility
        && plotms_columns::uses_channel_derived(plot, input.x_data_column);
    let uv_weight = plot.x_axis.is_uv_weight_pair(plot.y_axis());
    let use_iterator_order = avg_channel
        || plot.iteration.iteraxis.is_some()
        || input.raw_symbols.is_some()
        || plot.x_axis.is_interval_or_wavelength()
        || plot.y_axis().is_interval_or_wavelength()
        || plot.y_axis() == MsAxis::UvDistance
        || uv_weight
        || matches!(
            mode,
            RawMode::UvPlane { .. } | RawMode::MetadataBuffer { .. }
        );
    let skip_flag_rows = !use_iterator_order;
    let first_selected_row = input.row_order.first().copied();
    let stored_spectrum = if mode == RawMode::Visibility && avg_channel {
        first_selected_row
            .filter(|_| WeightSpectrumColumn::new(ms.main_table()).is_ok())
            .map(|row| ms.main_table().is_cell_defined(row, "WEIGHT_SPECTRUM"))
            .transpose()
            .map_err(|e| e.to_string())?
            .unwrap_or(false)
    } else {
        false
    };
    let kinds = (mode == RawMode::Visibility && avg_channel && stored_spectrum)
        .then(|| plotms_columns::weight_kinds(ms, plot, input));
    let block_cols = block_columns(ms, plot, avg_channel, stored_spectrum, derived, kinds);
    let mut owned_row_order = None;
    let buffer_starts = if matches!(mode, RawMode::MetadataBuffer { .. }) {
        if input.starts_visibility_buffer.len() == input.row_order.len() {
            input.starts_visibility_buffer.to_vec()
        } else {
            let ddids = selected_i32_values(ms.main_table(), "DATA_DESC_ID", input.row_order)?;
            let ordered = casa_mstransform::selected_plotms_integration_order(
                ms,
                input.row_order.iter().copied().zip(ddids),
                false,
                false,
            )
            .map_err(|e| e.to_string())?;
            owned_row_order = Some(ordered.rows);
            ordered.starts_visibility_buffer
        }
    } else {
        Vec::new()
    };
    let effective_input = owned_row_order.as_deref().map(|rows| PlotMsInput {
        row_order: rows,
        header_row: input.header_row,
        starts_visibility_buffer: &[],
        time_bins: input.time_bins,
        extended_derived: input.extended_derived,
        channels: input.channels,
        rows: input.rows,
        models: input.models,
        x_data_column: input.x_data_column,
        secondary_y_data_column: input.secondary_y_data_column,
        additional_ordinates: input.additional_ordinates,
        weight_axis_columns: input.weight_axis_columns,
        prefer_float_data: input.prefer_float_data,
        raw_symbols: input.raw_symbols,
        pointing: input.pointing,
        phasecenter: None,
    });
    let input = effective_input.as_ref().unwrap_or(input);
    let meta = MetaCols::load(ms.main_table(), plot, input.row_order, mode, buffer_starts)?;
    let plan = build_shapes_and_runs(ms, spec, plot, input, &meta, mode, skip_flag_rows)?;
    let field = ms.field().map_err(|e| e.to_string())?;
    let windows = ms.spectral_window().map_err(|e| e.to_string())?;
    let antenna = (plot.iteration.iteraxis == Some(MsIterationAxis::Baseline))
        .then(|| ms.antenna().map_err(|e| e.to_string()))
        .transpose()?;
    let elev_engine = prepare_elevation_engine(ms, plot)?;
    let ctx = StreamCtx {
        ms,
        plot,
        input,
        meta: &meta,
        field: &field,
        windows: &windows,
        elev_engine,
        block_cols,
        mode,
        derived,
        avg_channel,
        channel_derived,
        data_weight_kind: kinds.map_or(WeightKind::Unit, |k| k.axes[1]),
        model_weight_kind: kinds.and_then(|k| k.model).unwrap_or(WeightKind::Unit),
        primary_weight_kind: kinds.map_or(WeightKind::Unit, |k| k.primary),
    };
    let (out_panels, spectra, total_rows, total_points) =
        execute_panels(&ctx, &plan, antenna.as_ref(), arrays)?;
    if total_points == 0 {
        return Err(format!(
            "{} produced no unflagged visibility points for the current selection",
            plot.preset
                .map(MsPlotPreset::display_name)
                .unwrap_or("Requested plot")
        ));
    }
    let mut layout = RawScatterOutput {
        spec: plot,
        metadata_axes: matches!(
            mode,
            RawMode::UvPlane { .. } | RawMode::MetadataBuffer { .. }
        ),
        pointing: None,
        project_plotms_columns: true,
        x_column: input.x_data_column.unwrap_or(plot.data_column),
        secondary_column: plot.data_column,
        paged_iteration: true,
        contributing_rows: total_rows,
        contributing_points: total_points,
        row_sampling_summary: String::new(),
    }
    .finish(out_panels)?;
    apply_page_header_lines(&mut layout, plotms_page_headers::lines(ms, spec, input));
    Ok(Some(PlotMsFigureData {
        layout,
        clock_reference,
        spectra,
    }))
}

type PanelResult = (
    Vec<MsScatterPanelPayload>,
    Vec<Vec<crate::PlotLayerData>>,
    usize,
    usize,
);

fn execute_panels(
    ctx: &StreamCtx<'_>,
    plan: &super::raw_stream_helpers::RawStreamPlan,
    antenna: Option<&casa_ms::subtables::MsAntenna<'_>>,
    arrays: &Path,
) -> Result<PanelResult, String> {
    let multi = ctx.plot.color_by != MsColorAxis::None;
    let conjugate = ctx.plot.x_axis.is_uv_plane_axis() && ctx.plot.y_axis().is_uv_plane_axis();
    let mut writer = PlotPayloadWriter::open(arrays).map_err(|e| e.to_string())?;
    let mut out_panels = Vec::new();
    let mut spectra = Vec::new();
    let (mut total_rows, mut total_points) = (0usize, 0usize);
    let iteraxis = ctx.plot.iteration.iteraxis;
    if matches!(
        iteraxis,
        Some(MsIterationAxis::Correlation | MsIterationAxis::Baseline)
    ) {
        let (rows, points) = execute_demuxed_panels(
            ctx,
            plan,
            antenna,
            conjugate,
            iteraxis == Some(MsIterationAxis::Correlation),
            &mut writer,
            &mut out_panels,
            &mut spectra,
        )?;
        total_rows += rows;
        total_points += points;
    } else {
        let mut row_w = RowWeightBufs::default();
        let (mut w_buf, mut buf_emitted, mut buf_elev) = (Vec::new(), Vec::new(), None);
        let mut block_rows = Vec::with_capacity(STREAM_BLOCK_ROWS);
        let (mut uvw_buf, mut uvw_out) = (Vec::new(), Vec::new());
        let mut cache = SeriesCache::default();
        for (&panel_key, runs) in &plan.panels {
            let mut sink = SeriesSink::new_with_conjugate(&mut writer, multi, conjugate);
            let (mut panel_rows, mut panel_points) = (0usize, 0usize);
            for run in runs {
                let mut target = EmitTarget::Single(&mut sink);
                let (r, p) = stream_run(
                    ctx,
                    &plan.shapes[&run.desc],
                    &plan.slots[run.start..run.end],
                    &mut row_w,
                    &mut w_buf,
                    &mut buf_emitted,
                    &mut buf_elev,
                    &mut block_rows,
                    &mut uvw_buf,
                    &mut uvw_out,
                    &mut cache,
                    &mut target,
                )?;
                panel_rows += r;
                panel_points += p;
            }
            let finalized = sink.finish()?;
            if finalized.is_empty() {
                continue;
            }
            let (key, label) =
                panel_key.label(iteraxis, ctx.field, ctx.windows, antenna, &plan.corr_labels)?;
            let (layers, series) = split_series(finalized, ctx.plot.y_axis());
            total_rows += panel_rows;
            total_points += panel_points;
            spectra.push(layers);
            out_panels.push(MsScatterPanelPayload {
                key,
                summary: format!(
                    "{label}. Rows={panel_rows} Points={panel_points} Data column={}",
                    ctx.plot.data_column
                ),
                label,
                series,
            });
        }
    }
    writer.finish().map_err(|e| e.to_string())?;
    Ok((out_panels, spectra, total_rows, total_points))
}

#[allow(clippy::too_many_arguments)]
fn execute_demuxed_panels(
    ctx: &StreamCtx<'_>,
    plan: &super::raw_stream_helpers::RawStreamPlan,
    antenna: Option<&casa_ms::subtables::MsAntenna<'_>>,
    conjugate: bool,
    per_corr: bool,
    writer: &mut PlotPayloadWriter,
    out_panels: &mut Vec<MsScatterPanelPayload>,
    spectra: &mut Vec<Vec<crate::PlotLayerData>>,
) -> Result<(usize, usize), String> {
    let mut row_w = RowWeightBufs::default();
    let (mut w_buf, mut buf_emitted, mut buf_elev) = (Vec::new(), Vec::new(), None);
    let mut block_rows = Vec::with_capacity(STREAM_BLOCK_ROWS);
    let (mut uvw_buf, mut uvw_out) = (Vec::new(), Vec::new());
    let mut cache = SeriesCache::default();
    let mut store: PagedPanelSeriesStore<PanelKey> = PagedPanelSeriesStore::new();
    let mut row_counts: BTreeMap<PanelKey, usize> = BTreeMap::new();
    let (mut total_rows, mut total_points) = (0usize, 0usize);
    for runs in plan.panels.values() {
        let mut target = EmitTarget::ByPanel {
            store: &mut store,
            row_counts: &mut row_counts,
            per_corr,
        };
        for run in runs {
            let (r, p) = stream_run(
                ctx,
                &plan.shapes[&run.desc],
                &plan.slots[run.start..run.end],
                &mut row_w,
                &mut w_buf,
                &mut buf_emitted,
                &mut buf_elev,
                &mut block_rows,
                &mut uvw_buf,
                &mut uvw_out,
                &mut cache,
                &mut target,
            )?;
            total_rows += r;
            total_points += p;
        }
    }
    let mut finished = store.finish_into(writer, conjugate)?;
    let keys: BTreeSet<PanelKey> = if per_corr {
        finished.keys().copied().collect()
    } else {
        plan.baseline_panels.clone()
    };
    let iteraxis = ctx.plot.iteration.iteraxis;
    for panel_key in keys {
        let finalized = finished.remove(&panel_key).unwrap_or_default();
        if finalized.is_empty() && per_corr {
            continue;
        }
        let panel_points: usize = finalized.iter().map(|s| s.points).sum();
        let panel_rows = row_counts.get(&panel_key).copied().unwrap_or(0);
        let (key, label) =
            panel_key.label(iteraxis, ctx.field, ctx.windows, antenna, &plan.corr_labels)?;
        let (layers, series) = split_series(finalized, ctx.plot.y_axis());
        spectra.push(layers);
        let summary = if per_corr {
            format!(
                "{label}. Rows={panel_rows} Points={panel_points} Data column={}",
                ctx.plot.data_column
            )
        } else {
            format!("{label}. Points={panel_points}.")
        };
        out_panels.push(MsScatterPanelPayload {
            key,
            summary,
            label,
            series,
        });
    }
    Ok((total_rows, total_points))
}
