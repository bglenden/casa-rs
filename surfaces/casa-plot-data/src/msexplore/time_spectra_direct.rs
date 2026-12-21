// SPDX-License-Identifier: LGPL-3.0-or-later
//! Direct unbounded-time bucketed streaming (including the zero-sort,
//! zero-`selected_plot_time_groups` fast path for `iteraxis=spw, x=channel`)
//! with Rayon parallelism across disjoint panels.

use std::collections::HashMap;
use std::ops::Range;
use std::path::Path;

use casa_ms::MeasurementSet;
use casa_ms::selection::ResolvedMsSelectionRow;
use casa_ms::selection::spw_expr::ChannelRange;
use casa_mstransform::WeightKind;
use rayon::prelude::*;

use super::plotms_model;
use super::time_spectra::{
    PlotMsFigureData, StreamCtx, accumulate_fallback_block, accumulate_packed_block,
};
use super::time_spectra_columns::{
    BlockColumns, BlockVis, DirectOutcome, RowWeightBufs, STREAM_BLOCK_ROWS, SeriesSink, Shape,
    ShapeLoader, physical_data_column, push_finalized_panel, stream_block_rows,
};
use super::time_spectra_spectral::{
    BatchSums, DENSE_BUCKET_LIMIT, DIRECT_BUCKETED_ACC_BYTES, DIRECT_SINGLE_ACC_BYTES,
    FrameConversionCache, GroupSpectralAcc, MetaColumns, ScopeDims, ScopeLayout, SpectralConfig,
    TimeBounds, WeightedSum, for_each_meta_chunk,
};
use super::{
    MsAxis, MsColorAxis, MsDataColumn, MsExploreSpec, MsIterationAxis, MsPlotSpec,
    PlotMsColumnSelection, PlotMsInput, apply_page_header_lines, selected_i32_values,
    spectral_layout, visibility_group,
};
use crate::PlotPayloadWriter;

pub(super) struct CompactScope {
    pub(super) dd: usize,
    pub(super) dd_slot: usize,
    pub(super) local_group: usize,
    pub(super) field: i32,
    pub(super) scan: i32,
    pub(super) ant1: i32,
    pub(super) ant2: i32,
    pub(super) panel_idx: usize,
}

pub(super) struct DirectPlan {
    pub(super) layout: ScopeLayout,
    pub(super) flat_to_compact: Vec<u32>,
    pub(super) scopes: Vec<CompactScope>,
    pub(super) dd_meta: Vec<(usize, usize)>,
    pub(super) panels: Vec<(i32, Range<usize>)>,
    pub(super) chunk_rows: usize,
    pub(super) elem_bytes: usize,
    pub(super) disjoint_panel_dds: bool,
}

struct DirectPlanShape {
    mx_c: usize,
    mx_k: usize,
    iter_spw: bool,
    use_direct_single: bool,
}

type DdEntryGroup = (usize, Vec<usize>, Vec<(usize, usize)>);
type SpwChannelPlan = (HashMap<usize, Shape>, Vec<Option<(i32, usize)>>, DirectPlan);

fn finalize_direct_plan(
    layout: ScopeLayout,
    scope_dd: &[u32],
    dd_info: &[Option<(i32, usize)>],
    shapes: &HashMap<usize, Shape>,
    cfg: DirectPlanShape,
) -> Option<DirectPlan> {
    let DirectPlanShape {
        mx_c,
        mx_k,
        iter_spw,
        use_direct_single,
    } = cfg;
    let elem_bytes = if use_direct_single {
        size_of::<super::time_spectra_spectral::TimeSum32>()
    } else {
        size_of::<WeightedSum>()
    };
    let mut flat_to_compact = vec![u32::MAX; layout.domain];
    let mut dd_slot_map = vec![u32::MAX; dd_info.len()];
    let mut dd_meta: Vec<(usize, usize)> = Vec::new();
    let mut dd_panel: Vec<Option<usize>> = Vec::new();
    let mut disjoint_panel_dds = true;
    let (mut scopes, mut panels, mut cells) =
        (Vec::new(), Vec::<(i32, Range<usize>)>::new(), 0usize);
    for (s, &d_u32) in scope_dd.iter().enumerate() {
        if d_u32 == u32::MAX {
            continue;
        }
        let d = d_u32 as usize;
        let shape_len = shapes[&d].len();
        // Non-iterated plans still require total accumulators within DIRECT_BUCKETED_ACC_BYTES.
        // `iteraxis=spw` plans stream panel-by-panel / slice-by-slice in bounded waves, so we
        // only reject if a single scope exceeds DIRECT_BUCKETED_ACC_BYTES.
        let scope_bytes = shape_len.checked_mul(elem_bytes)?;
        if scope_bytes > DIRECT_BUCKETED_ACC_BYTES {
            return None;
        }
        let next = cells.checked_add(shape_len)?;
        if !iter_spw
            && next
                .checked_mul(elem_bytes)
                .is_none_or(|b| b > DIRECT_BUCKETED_ACC_BYTES)
        {
            return None;
        }
        let dd_slot = if dd_slot_map[d] == u32::MAX {
            let idx = dd_meta.len();
            dd_slot_map[d] = idx as u32;
            dd_meta.push((d, 0));
            dd_panel.push(None);
            idx
        } else {
            dd_slot_map[d] as usize
        };
        let local_group = dd_meta[dd_slot].1;
        dd_meta[dd_slot].1 += 1;
        let (w, field, scan, ant1, ant2) = layout.decode(s);
        let pid = if iter_spw { w } else { 0 };
        if panels.last().is_none_or(|(p, _)| *p != pid) {
            panels.push((pid, scopes.len()..scopes.len()));
        }
        let panel_idx = panels.len() - 1;
        match dd_panel[dd_slot] {
            None => dd_panel[dd_slot] = Some(panel_idx),
            Some(prev) if prev != panel_idx => disjoint_panel_dds = false,
            Some(_) => {}
        }
        flat_to_compact[s] = scopes.len() as u32;
        scopes.push(CompactScope {
            dd: d,
            dd_slot,
            local_group,
            field,
            scan,
            ant1,
            ant2,
            panel_idx,
        });
        panels[panel_idx].1.end = scopes.len();
        cells = next;
    }
    let total_acc_bytes = cells.checked_mul(elem_bytes)?;
    if !disjoint_panel_dds && total_acc_bytes > DIRECT_BUCKETED_ACC_BYTES {
        return None;
    }
    Some(DirectPlan {
        layout,
        flat_to_compact,
        scopes,
        dd_meta,
        panels,
        chunk_rows: stream_block_rows(mx_c, mx_k),
        elem_bytes,
        disjoint_panel_dds,
    })
}

fn build_direct_scopes(
    ctx: &StreamCtx<'_>,
    loader: &mut ShapeLoader<'_>,
    shapes: &mut HashMap<usize, Shape>,
    dd_info: &mut Vec<Option<(i32, usize)>>,
) -> Result<Result<Option<DirectPlan>, ()>, String> {
    let avgtime = ctx.plot.averaging.avgtime.expect("checked by eligible");
    let inf_avgtime = avgtime.is_infinite() && avgtime.is_sign_positive();
    let (use_field, use_scan, use_baseline) = (
        !ctx.plot.averaging.avgfield,
        !ctx.plot.averaging.avgscan,
        !ctx.plot.averaging.avgbaseline,
    );
    let fields = use_field.then(|| ctx.meta.fields.as_deref().expect("fields"));
    let scans = use_scan.then(|| ctx.meta.scans.as_deref().expect("scans"));
    let times = (!inf_avgtime).then(|| ctx.meta.times.as_deref().expect("times"));
    let (mut dims, mut tbounds) = (
        ScopeDims::new(use_field, use_scan, use_baseline),
        TimeBounds::default(),
    );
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
    Ok(Ok(finalize_direct_plan(
        layout,
        &scope_dd,
        dd_info,
        shapes,
        DirectPlanShape {
            mx_c,
            mx_k,
            iter_spw: ctx.plot.iteration.iteraxis.is_some(),
            use_direct_single: ctx.use_time_projection,
        },
    )))
}

fn accumulate_panel_entries(
    ctx: &StreamCtx<'_>,
    shapes: &HashMap<usize, Shape>,
    dp: &DirectPlan,
    panel_dds: &[usize],
    entries: &[(usize, usize, usize)], // (physical_row, dd_slot, local_group)
    dd_sums: &mut HashMap<usize, BatchSums>,
) -> Result<(), String> {
    let mut by_dd: HashMap<usize, DdEntryGroup> = panel_dds
        .iter()
        .map(|&ds| (ds, (dp.dd_meta[ds].0, Vec::new(), Vec::new())))
        .collect();
    let mut row_w = RowWeightBufs::default();
    let mut fb_w = Vec::new();
    let mut frame_cache = FrameConversionCache::new(ctx.spectral.target_ref);
    let mut spec_acc = GroupSpectralAcc::None;
    let (mut uvws, mut buf_tracker) = (None, None);
    for chunk in entries.chunks(dp.chunk_rows) {
        for (_, rows, pairs) in by_dd.values_mut() {
            rows.clear();
            pairs.clear();
        }
        for &(row_idx, dd_slot, local_group) in chunk {
            let (_, rows, pairs) = by_dd.get_mut(&dd_slot).expect("panel dd");
            rows.push(row_idx);
            pairs.push((0, local_group));
        }
        for (&ds, (d, rows, pairs)) in &by_dd {
            if pairs.is_empty() {
                continue;
            }
            let sh = &shapes[d];
            let sums = dd_sums.get_mut(&ds).expect("panel sum");
            match BlockVis::read(ctx.ms, ctx.block_cols, rows, sh.ncorr, sh.nchan)? {
                BlockVis::Packed(vis) => {
                    accumulate_packed_block(
                        ctx,
                        sh,
                        pairs,
                        &vis,
                        None,
                        &mut row_w,
                        sums,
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
                        sums,
                        &mut uvws,
                        &mut frame_cache,
                        &mut spec_acc,
                        &mut buf_tracker,
                    )?;
                }
            }
        }
    }
    Ok(())
}

pub(super) fn try_stream_direct_unbounded_bucketed(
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
    let mut dd_sums: Vec<BatchSums> = Vec::new();
    let fields =
        (!ctx.plot.averaging.avgfield).then(|| ctx.meta.fields.as_deref().expect("fields"));
    let scans = (!ctx.plot.averaging.avgscan).then(|| ctx.meta.scans.as_deref().expect("scans"));
    let mut panel_rows = vec![0usize; dp.panels.len()];
    if dp.panels.len() > 1 && dp.disjoint_panel_dds {
        let mut panel_entries: Vec<Vec<(usize, usize, usize)>> = vec![Vec::new(); dp.panels.len()];
        for_each_meta_chunk(
            ctx.ms.main_table(),
            ctx.input.row_order,
            dp.chunk_rows,
            |base, chunk, ids, flags, a1, a2| {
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
                    panel_entries[sc.panel_idx].push((chunk[l], sc.dd_slot, sc.local_group));
                }
                Ok(())
            },
        )?;
        return stream_panel_waves(ctx, &shapes, &dp, &panel_entries, &panel_rows, arrays);
    }

    dd_sums.extend(dp.dd_meta.iter().map(|&(d, n)| {
        let sh = &shapes[&d];
        BatchSums::new(ctx.batches_cfg(), &sh.spectral, sh.correlations.len(), n)
    }));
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

fn project_scopes_range_parallel<'a>(
    ctx: &StreamCtx<'_>,
    shapes: &HashMap<usize, Shape>,
    scopes: &[CompactScope],
    get_sum: impl Fn(&CompactScope) -> (&'a BatchSums, usize) + Sync,
    sink: &mut SeriesSink<'_>,
) -> Result<(), String> {
    let axis = ctx.plot.y_axis();
    let chunk_scopes = 64usize;
    let scope_chunks: Vec<&[CompactScope]> = scopes.chunks(chunk_scopes).collect();
    type ProjectedChunk = (Vec<u8>, Option<[(f64, f64); 2]>, usize);
    let project_chunk = |sub: &[CompactScope]| -> Result<ProjectedChunk, String> {
        let mut bytes = Vec::new();
        let mut bounds = None;
        let mut points = 0usize;
        for sc in sub {
            let sh = &shapes[&sc.dd];
            let nc = sh.correlations.len();
            let (sums, local_group) = get_sum(sc);
            for ci in 0..sh.spectral.bins.len() {
                let (xr, xs) = ctx.x_coords(sh, ci, None, None)?;
                let xs_bytes = xs.to_le_bytes();
                for ki in 0..nc {
                    let Some(val) =
                        sums.project(&sh.spectral, nc, local_group, ci, ki, axis, false)
                    else {
                        continue;
                    };
                    bytes.extend_from_slice(&xs_bytes);
                    bytes.extend_from_slice(&val.to_le_bytes());
                    super::time_spectra_io::update_bounds(&mut bounds, xr, val);
                    points += 1;
                }
            }
        }
        Ok((bytes, bounds, points))
    };
    if scope_chunks.len() <= 1 {
        for sub in scope_chunks {
            let (bytes, bounds, points) = project_chunk(sub)?;
            sink.write_bytes_with_bounds(&bytes, bounds, points)?;
        }
        return Ok(());
    }
    let projected: Result<Vec<_>, String> =
        scope_chunks.par_iter().map(|s| project_chunk(s)).collect();
    for (bytes, bounds, points) in projected? {
        sink.write_bytes_with_bounds(&bytes, bounds, points)?;
    }
    Ok(())
}

fn flush_scopes_slice<'a>(
    ctx: &StreamCtx<'_>,
    shapes: &HashMap<usize, Shape>,
    scopes: &[CompactScope],
    get_sum: impl Fn(&CompactScope) -> (&'a BatchSums, usize) + Sync,
    sink: &mut SeriesSink<'_>,
) -> Result<(), String> {
    let (multi, axis) = (ctx.plot.color_by != MsColorAxis::None, ctx.plot.y_axis());
    if !multi {
        return project_scopes_range_parallel(ctx, shapes, scopes, get_sum, sink);
    }
    let mut cache: Vec<Option<(String, String)>> = Vec::new();
    for sc in scopes {
        let sh = &shapes[&sc.dd];
        let nc = sh.correlations.len();
        let (sums, local_group) = get_sum(sc);
        cache.clear();
        cache.resize(nc, None);
        for ci in 0..sh.spectral.bins.len() {
            let (xr, xs) = ctx.x_coords(sh, ci, None, None)?;
            for (ki, entry) in cache.iter_mut().enumerate().take(nc) {
                let Some(val) = sums.project(&sh.spectral, nc, local_group, ci, ki, axis, false)
                else {
                    continue;
                };
                let (k, l) = entry.get_or_insert_with(|| {
                    visibility_group(
                        ctx.plot.color_by,
                        sc.field,
                        ctx.field,
                        sh.window,
                        ctx.windows,
                        sc.scan,
                        sc.ant1,
                        sc.ant2,
                        sh.corr_labels.get(ki).map(String::as_str),
                        None,
                    )
                });
                sink.write_point(k, l, k, xr, xs, val)?;
            }
        }
    }
    Ok(())
}

fn flush_direct_scopes(
    ctx: &StreamCtx<'_>,
    shapes: &HashMap<usize, Shape>,
    dp: &DirectPlan,
    dd_sums: &[BatchSums],
    panel_rows: &[usize],
    arrays: &Path,
) -> Result<DirectOutcome, String> {
    let multi = ctx.plot.color_by != MsColorAxis::None;
    let mut writer = PlotPayloadWriter::open(arrays).map_err(|e| e.to_string())?;
    let (mut panels, mut spectra, mut total_rows, mut total_points) =
        (Vec::new(), Vec::new(), 0usize, 0usize);
    for (p_idx, &(pid, ref range)) in dp.panels.iter().enumerate() {
        let mut sink = SeriesSink::new(&mut writer, multi);
        flush_scopes_slice(
            ctx,
            shapes,
            &dp.scopes[range.clone()],
            |sc| (&dd_sums[sc.dd_slot], sc.local_group),
            &mut sink,
        )?;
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

fn is_uniform_i32_col(
    table: &casa_tables::Table,
    col: &'static str,
    rows: &[usize],
) -> Result<bool, String> {
    let Some(first_row) = rows.first().copied() else {
        return Ok(true);
    };
    let mut vals = selected_i32_values(table, col, &[first_row])?;
    let first = vals.pop().unwrap_or(0);
    for chunk in rows.chunks(STREAM_BLOCK_ROWS) {
        let block = selected_i32_values(table, col, chunk)?;
        if block.iter().any(|&v| v != first) {
            return Ok(false);
        }
    }
    Ok(true)
}

fn spw_channel_eligible(
    ms: &MeasurementSet,
    spec: &MsExploreSpec,
    selected_rows: &[ResolvedMsSelectionRow],
    columns: &PlotMsColumnSelection<'_>,
    prefer_float_data: bool,
) -> Option<f64> {
    let [plot] = spec.plots.as_slice() else {
        return None;
    };
    let avgtime = plot.averaging.avgtime.filter(|&t| t > 0.0)?;
    let ok = spec.max_plot_points == usize::MAX
        && !selected_rows.is_empty()
        && plot.iteration.iteraxis == Some(MsIterationAxis::SpectralWindow)
        && plot.x_axis == MsAxis::Channel
        && plot.y_axes.len() == 1
        && matches!(
            plot.y_axis(),
            MsAxis::Amplitude | MsAxis::Phase | MsAxis::Real | MsAxis::Imaginary
        )
        && !plot.averaging.avgbaseline
        && !plot.averaging.avgantenna
        && !plot.averaging.avgspw
        && !plot.averaging.scalar
        && plot.averaging.avgchannel.is_none_or(|w| w <= 1)
        && plot.transforms.freqframe.is_none()
        && columns.x.is_none()
        && columns.secondary_y.is_none()
        && columns.additional_y.is_empty()
        && columns.phasecenter.is_none()
        && columns.pointing.is_none()
        && !columns.extended_derived
        && !prefer_float_data
        && columns
            .raw_symbols
            .is_none_or(|s| s.unflagged && !s.flagged)
        && matches!(
            plot.data_column,
            MsDataColumn::Data | MsDataColumn::Corrected | MsDataColumn::Model
        )
        && matches!(
            plot.color_by,
            MsColorAxis::None
                | MsColorAxis::Correlation
                | MsColorAxis::SpectralWindow
                | MsColorAxis::Field
                | MsColorAxis::Scan
                | MsColorAxis::Antenna1
                | MsColorAxis::Antenna2
                | MsColorAxis::Baseline
        );
    if !ok {
        return None;
    }
    if plot.data_column == MsDataColumn::Model
        && (plotms_model::needs_model_references(ms, selected_rows, plot, columns)
            || !ms
                .main_table()
                .schema()
                .is_some_and(|s| s.contains_column("MODEL_DATA")))
    {
        return None;
    }
    Some(avgtime)
}

fn build_spw_channel_plan(
    ms: &MeasurementSet,
    spec: &MsExploreSpec,
    plot: &MsPlotSpec,
    input: &PlotMsInput<'_>,
    selected_rows: &[ResolvedMsSelectionRow],
    scans: Option<&[i32]>,
) -> Result<Option<SpwChannelPlan>, String> {
    let (use_field, use_scan) = (!plot.averaging.avgfield, !plot.averaging.avgscan);
    let mut loader = ShapeLoader::new(ms, spec, false, false)?;
    let (mut shapes, mut dd_info) = (HashMap::new(), Vec::new());
    let mut dims = ScopeDims::new(use_field, use_scan, true);
    let (mut valid, mut mx_c, mut mx_k) = (0usize, 1usize, 1usize);
    for (slot, r) in selected_rows.iter().enumerate() {
        if r.data_desc_id < 0 {
            continue;
        }
        let d = r.data_desc_id as usize;
        let Some((w, _)) = loader.load_info(&mut shapes, &mut dd_info, d, plot, input, false)?
        else {
            continue;
        };
        let sh = &shapes[&d];
        mx_c = mx_c.max(sh.ncorr);
        mx_k = mx_k.max(sh.nchan);
        dims.observe(
            w,
            if use_field { r.field_id } else { 0 },
            scans.filter(|_| use_scan).map_or(0, |v| v[slot]),
            r.antenna1_id,
            r.antenna2_id,
        );
        valid += 1;
    }
    if valid == 0 {
        return Ok(None);
    }
    let Some(layout) = dims.layout().filter(|l| l.domain <= DENSE_BUCKET_LIMIT) else {
        return Ok(None);
    };
    let mut scope_dd = vec![u32::MAX; layout.domain];
    for (slot, r) in selected_rows.iter().enumerate() {
        if r.data_desc_id < 0 {
            continue;
        }
        let d = r.data_desc_id as usize;
        let Some(&(w, _)) = dd_info.get(d).and_then(Option::as_ref) else {
            continue;
        };
        let s = layout.encode(
            w,
            if use_field { r.field_id } else { 0 },
            scans.filter(|_| use_scan).map_or(0, |v| v[slot]),
            r.antenna1_id,
            r.antenna2_id,
        );
        if scope_dd[s] == u32::MAX {
            scope_dd[s] = d as u32;
        } else if scope_dd[s] != d as u32 {
            return Ok(None);
        }
    }
    Ok(finalize_direct_plan(
        layout,
        &scope_dd,
        &dd_info,
        &shapes,
        DirectPlanShape {
            mx_c,
            mx_k,
            iter_spw: true,
            use_direct_single: true,
        },
    )
    .map(|dp| (shapes, dd_info, dp)))
}

struct PanelSlicePlan {
    panel_idx: usize,
    scope_range: Range<usize>,
    acc_bytes: usize,
    dds: Vec<usize>,
    dd_counts: Vec<(usize, usize)>, // (dd_slot, local_count)
    dd_base: HashMap<usize, usize>, // dd_slot -> first local_group in this slice
}

fn build_panel_slices(
    shapes: &HashMap<usize, Shape>,
    dp: &DirectPlan,
    panel_idx: usize,
    scope_range: Range<usize>,
) -> Vec<PanelSlicePlan> {
    let mut slices = Vec::new();
    let mut start = scope_range.start;
    while start < scope_range.end {
        let mut used = 0usize;
        let mut end = start;
        let mut dd_counts_map: HashMap<usize, usize> = HashMap::new();
        let mut dd_base: HashMap<usize, usize> = HashMap::new();
        while end < scope_range.end {
            let sc = &dp.scopes[end];
            let need = shapes[&sc.dd].len() * dp.elem_bytes;
            if end > start && used.saturating_add(need) > DIRECT_BUCKETED_ACC_BYTES {
                break;
            }
            used = used.saturating_add(need);
            dd_base.entry(sc.dd_slot).or_insert(sc.local_group);
            *dd_counts_map.entry(sc.dd_slot).or_default() += 1;
            end += 1;
        }
        let mut dd_counts: Vec<(usize, usize)> = dd_counts_map.into_iter().collect();
        dd_counts.sort_unstable_by_key(|&(ds, _)| ds);
        let dds: Vec<usize> = dd_counts.iter().map(|&(ds, _)| ds).collect();
        slices.push(PanelSlicePlan {
            panel_idx,
            scope_range: start..end,
            acc_bytes: used,
            dds,
            dd_counts,
            dd_base,
        });
        start = end;
    }
    slices
}

fn execute_slice(
    ctx: &StreamCtx<'_>,
    shapes: &HashMap<usize, Shape>,
    dp: &DirectPlan,
    slice: &PanelSlicePlan,
    entries: &[(usize, usize, usize)],
) -> Result<HashMap<usize, BatchSums>, String> {
    let mut local_sums: HashMap<usize, BatchSums> = slice
        .dd_counts
        .iter()
        .map(|&(ds, count)| {
            let d = dp.dd_meta[ds].0;
            let sh = &shapes[&d];
            (
                ds,
                BatchSums::new(
                    ctx.batches_cfg(),
                    &sh.spectral,
                    sh.correlations.len(),
                    count,
                ),
            )
        })
        .collect();
    accumulate_panel_entries(ctx, shapes, dp, &slice.dds, entries, &mut local_sums)?;
    Ok(local_sums)
}

fn stream_panel_waves(
    ctx: &StreamCtx<'_>,
    shapes: &HashMap<usize, Shape>,
    dp: &DirectPlan,
    panel_entries: &[Vec<(usize, usize, usize)>],
    panel_rows: &[usize],
    arrays: &Path,
) -> Result<DirectOutcome, String> {
    let multi = ctx.plot.color_by != MsColorAxis::None;
    let mut writer = PlotPayloadWriter::open(arrays).map_err(|e| e.to_string())?;
    let (mut panels, mut spectra, mut total_rows, mut total_points) =
        (Vec::new(), Vec::new(), 0usize, 0usize);

    // Build wave list keeping resident accumulator bytes bounded across panels/slices.
    let mut panel_slice_ranges: Vec<Vec<PanelSlicePlan>> = Vec::with_capacity(dp.panels.len());
    for (p_idx, (_, range)) in dp.panels.iter().enumerate() {
        panel_slice_ranges.push(build_panel_slices(shapes, dp, p_idx, range.clone()));
    }
    // Fast path: every panel fits in one slice and all panels together fit in DIRECT_SINGLE_ACC_BYTES.
    let all_single_slice = panel_slice_ranges.iter().all(|v| v.len() == 1);
    let total_bytes: usize = panel_slice_ranges
        .iter()
        .flatten()
        .map(|s| s.acc_bytes)
        .sum();
    if all_single_slice && total_bytes <= DIRECT_SINGLE_ACC_BYTES {
        let wave: Vec<&PanelSlicePlan> = panel_slice_ranges.iter().map(|v| &v[0]).collect();
        let results: Result<Vec<HashMap<usize, BatchSums>>, String> = wave
            .par_iter()
            .map(|sl| execute_slice(ctx, shapes, dp, sl, &panel_entries[sl.panel_idx]))
            .collect();
        for (sl, local_sums) in wave.into_iter().zip(results?) {
            let pid = dp.panels[sl.panel_idx].0;
            let mut sink = SeriesSink::new(&mut writer, multi);
            flush_scopes_slice(
                ctx,
                shapes,
                &dp.scopes[sl.scope_range.clone()],
                |sc| {
                    (
                        &local_sums[&sc.dd_slot],
                        sc.local_group - sl.dd_base[&sc.dd_slot],
                    )
                },
                &mut sink,
            )?;
            push_finalized_panel(
                ctx.plot,
                ctx.field,
                ctx.windows,
                pid,
                panel_rows[sl.panel_idx],
                sink.finish()?,
                &mut panels,
                &mut spectra,
                &mut total_rows,
                &mut total_points,
            );
        }
        writer.finish().map_err(|e| e.to_string())?;
        return Ok(DirectOutcome::Done {
            panels,
            spectra,
            total_rows,
            total_points,
        });
    }

    // Wave-based bounded-memory path: process panels sequentially (or group small panels
    // into waves <= DIRECT_SINGLE_ACC_BYTES) and slice oversized panels into <= 64 MiB chunks.
    let mut p_idx = 0usize;
    while p_idx < dp.panels.len() {
        let p_slices = &panel_slice_ranges[p_idx];
        if p_slices.len() == 1 {
            // Pack consecutive single-slice panels into one parallel wave <= DIRECT_SINGLE_ACC_BYTES.
            let mut wave_end = p_idx + 1;
            let mut wave_bytes = p_slices[0].acc_bytes;
            while wave_end < dp.panels.len() && panel_slice_ranges[wave_end].len() == 1 {
                let next_bytes = panel_slice_ranges[wave_end][0].acc_bytes;
                if wave_bytes.saturating_add(next_bytes) > DIRECT_SINGLE_ACC_BYTES {
                    break;
                }
                wave_bytes = wave_bytes.saturating_add(next_bytes);
                wave_end += 1;
            }
            let wave: Vec<&PanelSlicePlan> = (p_idx..wave_end)
                .map(|i| &panel_slice_ranges[i][0])
                .collect();
            let results: Result<Vec<HashMap<usize, BatchSums>>, String> = wave
                .par_iter()
                .map(|sl| execute_slice(ctx, shapes, dp, sl, &panel_entries[sl.panel_idx]))
                .collect();
            for (sl, local_sums) in wave.into_iter().zip(results?) {
                let pid = dp.panels[sl.panel_idx].0;
                let mut sink = SeriesSink::new(&mut writer, multi);
                flush_scopes_slice(
                    ctx,
                    shapes,
                    &dp.scopes[sl.scope_range.clone()],
                    |sc| {
                        (
                            &local_sums[&sc.dd_slot],
                            sc.local_group - sl.dd_base[&sc.dd_slot],
                        )
                    },
                    &mut sink,
                )?;
                push_finalized_panel(
                    ctx.plot,
                    ctx.field,
                    ctx.windows,
                    pid,
                    panel_rows[sl.panel_idx],
                    sink.finish()?,
                    &mut panels,
                    &mut spectra,
                    &mut total_rows,
                    &mut total_points,
                );
            }
            p_idx = wave_end;
            continue;
        }
        // Oversized single panel: partition `panel_entries[p_idx]` by slice in one pass
        // and execute waves of slices in parallel, flushing into a single panel sink.
        let mut slice_by_dd_local: HashMap<(usize, usize), u32> = HashMap::new();
        for (si, sl) in p_slices.iter().enumerate() {
            for sc in &dp.scopes[sl.scope_range.clone()] {
                slice_by_dd_local.insert((sc.dd_slot, sc.local_group), si as u32);
            }
        }
        let mut sliced_entries: Vec<Vec<(usize, usize, usize)>> = vec![Vec::new(); p_slices.len()];
        for &(row_idx, ds, lg) in &panel_entries[p_idx] {
            let si = slice_by_dd_local[&(ds, lg)] as usize;
            let rel_lg = lg - p_slices[si].dd_base[&ds];
            sliced_entries[si].push((row_idx, ds, rel_lg));
        }
        let mut sink = SeriesSink::new(&mut writer, multi);
        let mut si = 0usize;
        while si < p_slices.len() {
            let mut s_end = si + 1;
            let mut w_bytes = p_slices[si].acc_bytes;
            while s_end < p_slices.len()
                && w_bytes.saturating_add(p_slices[s_end].acc_bytes) <= DIRECT_SINGLE_ACC_BYTES
            {
                w_bytes = w_bytes.saturating_add(p_slices[s_end].acc_bytes);
                s_end += 1;
            }
            let results: Result<Vec<HashMap<usize, BatchSums>>, String> = (si..s_end)
                .into_par_iter()
                .map(|i| execute_slice(ctx, shapes, dp, &p_slices[i], &sliced_entries[i]))
                .collect();
            for (i, local_sums) in (si..s_end).zip(results?) {
                let sl = &p_slices[i];
                flush_scopes_slice(
                    ctx,
                    shapes,
                    &dp.scopes[sl.scope_range.clone()],
                    |sc| {
                        (
                            &local_sums[&sc.dd_slot],
                            sc.local_group - sl.dd_base[&sc.dd_slot],
                        )
                    },
                    &mut sink,
                )?;
            }
            si = s_end;
        }
        push_finalized_panel(
            ctx.plot,
            ctx.field,
            ctx.windows,
            dp.panels[p_idx].0,
            panel_rows[p_idx],
            sink.finish()?,
            &mut panels,
            &mut spectra,
            &mut total_rows,
            &mut total_points,
        );
        p_idx += 1;
    }
    writer.finish().map_err(|e| e.to_string())?;
    Ok(DirectOutcome::Done {
        panels,
        spectra,
        total_rows,
        total_points,
    })
}

/// Fast path for `iteraxis=spw, x=channel` with unbounded `avgtime` (e.g.
/// `m100 #19/#20`): bypasses chronological sorting, `selected_plot_time_groups`
/// `HashMap`, and `DATA_DESC_ID`/`ANTENNA1`/`ANTENNA2`/`FLAG_ROW` re-reads by
/// reusing `selected_rows` directly with `BatchSums::DirectSingle` (`TimeSum32`)
/// and Rayon parallelism across disjoint SPW panels.
pub(super) fn try_stream_direct_spw_channel(
    ms: &MeasurementSet,
    spec: &MsExploreSpec,
    selected_rows: &[ResolvedMsSelectionRow],
    columns: &PlotMsColumnSelection<'_>,
    prefer_float_data: bool,
    arrays: &Path,
) -> Result<Option<PlotMsFigureData>, String> {
    let Some(avgtime) = spw_channel_eligible(ms, spec, selected_rows, columns, prefer_float_data)
    else {
        return Ok(None);
    };
    let plot = &spec.plots[0];
    let inf_avgtime = avgtime.is_infinite() && avgtime.is_sign_positive();
    if !inf_avgtime {
        let mut tbounds = TimeBounds::default();
        for r in selected_rows {
            if r.data_desc_id >= 0 {
                tbounds.observe(r.time_mjd_seconds);
            }
        }
        if !tbounds.is_unbounded(avgtime) {
            return Ok(None);
        }
    }
    let row_indices: Vec<usize> = selected_rows.iter().map(|r| r.row_index).collect();
    if !is_uniform_i32_col(ms.main_table(), "OBSERVATION_ID", &row_indices)?
        || !is_uniform_i32_col(ms.main_table(), "ARRAY_ID", &row_indices)?
    {
        return Ok(None);
    }
    let (use_field, use_scan) = (!plot.averaging.avgfield, !plot.averaging.avgscan);
    let scans = (use_scan || plot.color_by == MsColorAxis::Scan)
        .then(|| selected_i32_values(ms.main_table(), "SCAN_NUMBER", &row_indices))
        .transpose()?;
    let spw_expr = spec
        .selection
        .spw
        .as_deref()
        .filter(|_| spec.selection.selectdata)
        .unwrap_or("*");
    let selection = ms
        .resolve_spw_selector(spw_expr)
        .map_err(|e| e.to_string())?;
    let mut channels = std::collections::BTreeMap::<i32, Vec<ChannelRange>>::new();
    for &range in selection.channel_list() {
        channels.entry(range.spw_id as i32).or_default().push(range);
    }
    let input = PlotMsInput {
        row_order: &row_indices,
        header_row: selected_rows.first().map(|r| r.row_index),
        starts_visibility_buffer: &[],
        time_bins: None,
        extended_derived: false,
        channels: &channels,
        rows: None,
        models: None,
        x_data_column: columns.x,
        secondary_y_data_column: columns.secondary_y,
        additional_ordinates: columns.additional_y,
        weight_axis_columns: columns.weights,
        prefer_float_data,
        raw_symbols: columns.raw_symbols,
        pointing: columns.pointing,
        phasecenter: None,
    };
    spec.validate_with_plotms(false, false, true)?;
    let Some((shapes, dd_info, dp)) =
        build_spw_channel_plan(ms, spec, plot, &input, selected_rows, scans.as_deref())?
    else {
        return Ok(None);
    };
    let kinds = super::plotms_columns::weight_kinds(ms, plot, &input);
    let data_weight_kind = kinds.axes[1];
    let block_cols = BlockColumns::new(
        ms,
        physical_data_column(ms, plot.data_column),
        None,
        &[data_weight_kind],
        true,
    );
    let field = ms.field().map_err(|e| e.to_string())?;
    let windows = ms.spectral_window().map_err(|e| e.to_string())?;
    let spectral = SpectralConfig::new(plot)?;
    let meta = MetaColumns {
        fields: None,
        scans,
        ant1: None,
        ant2: None,
        observations: None,
        times: None,
        intervals: None,
    };
    let ctx = StreamCtx {
        ms,
        plot,
        input: &input,
        bins: None,
        meta: &meta,
        field: &field,
        windows: &windows,
        block_cols,
        spectral: &spectral,
        derived: None,
        use_operands: false,
        data_weight_kind,
        model_weight_kind: WeightKind::Unit,
        primary_weight_kind: data_weight_kind,
        equal_channel_means: false,
        use_time_projection: true,
        use_time_channel: false,
        zero_invalid_weight: true,
        row_kind: data_weight_kind,
    };
    let mut panel_rows = vec![0usize; dp.panels.len()];
    let mut panel_entries: Vec<Vec<(usize, usize, usize)>> = vec![Vec::new(); dp.panels.len()];
    for (slot, r) in selected_rows.iter().enumerate() {
        if r.data_desc_id < 0 {
            continue;
        }
        let d = r.data_desc_id as usize;
        let Some(&(w, _)) = dd_info.get(d).and_then(Option::as_ref) else {
            continue;
        };
        let s = dp.layout.encode(
            w,
            if use_field { r.field_id } else { 0 },
            ctx.meta
                .scans
                .as_ref()
                .filter(|_| use_scan)
                .map_or(0, |v| v[slot]),
            r.antenna1_id,
            r.antenna2_id,
        );
        let sc = &dp.scopes[dp.flat_to_compact[s] as usize];
        panel_rows[sc.panel_idx] += 1;
        panel_entries[sc.panel_idx].push((r.row_index, sc.dd_slot, sc.local_group));
    }
    let DirectOutcome::Done {
        panels,
        spectra,
        total_rows,
        total_points,
    } = stream_panel_waves(&ctx, &shapes, &dp, &panel_entries, &panel_rows, arrays)?
    else {
        return Ok(None);
    };
    let mut layout = spectral_layout(plot, &input, panels, total_rows, total_points)?;
    apply_page_header_lines(
        &mut layout,
        super::plotms_page_headers::lines(ms, spec, &input),
    );
    Ok(Some(PlotMsFigureData {
        layout,
        clock_reference: None,
        spectra,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::msexplore::time_spectra_spectral::{ChannelShape, ScopeDims};

    #[test]
    fn build_panel_slices_partitions_oversized_panel_in_exact_scope_order() {
        let mut dims = ScopeDims::new(false, false, true);
        for a2 in 0..10 {
            dims.observe(0, 0, 0, 0, a2);
        }
        let layout = dims.layout().unwrap();
        let scopes: Vec<CompactScope> = (0..10)
            .map(|i| CompactScope {
                dd: 0,
                dd_slot: 0,
                local_group: i,
                field: 0,
                scan: 0,
                ant1: 0,
                ant2: i as i32,
                panel_idx: 0,
            })
            .collect();
        let bins = vec![crate::msexplore::ChannelBin {
            start: 0,
            end: 1,
            stride: 1,
            ordinal: 0,
            averaged: false,
            selection: None,
            selection_width: 1,
        }];
        let mut shapes = HashMap::new();
        shapes.insert(
            0usize,
            Shape {
                window: 0,
                nchan: 4,
                ncorr: 2,
                spectral: ChannelShape::build(bins, 4, None, 0, None, false).unwrap(),
                correlations: vec![0, 1],
                corr_labels: vec!["XX".into(), "YY".into()],
                is_identity_layout: true,
            },
        );
        // Each scope has shape.len() == 2; with elem_bytes = 64MiB / 5, each scope takes
        // 2/5 of the budget -> 2 scopes per slice, 5 slices total for 0..10.
        let dp = DirectPlan {
            layout,
            flat_to_compact: vec![0; layout.domain],
            scopes,
            dd_meta: vec![(0, 10)],
            panels: vec![(0, 0..10)],
            chunk_rows: 64,
            elem_bytes: DIRECT_BUCKETED_ACC_BYTES / 5,
            disjoint_panel_dds: true,
        };
        let slices = build_panel_slices(&shapes, &dp, 0, 0..10);
        assert_eq!(slices.len(), 5, "expected 5 slices covering 2 scopes each");
        let covered: Vec<usize> = slices.iter().flat_map(|s| s.scope_range.clone()).collect();
        assert_eq!(covered, (0..10).collect::<Vec<_>>());
        assert_eq!(slices[0].dd_base[&0], 0);
        for pair in slices.windows(2) {
            assert_eq!(pair[1].dd_base[&0], pair[0].scope_range.end);
        }
    }
}
