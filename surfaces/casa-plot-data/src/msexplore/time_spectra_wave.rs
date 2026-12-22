// SPDX-License-Identifier: LGPL-3.0-or-later
//! Single-read double-buffered wave execution and parallel `local_group`
//! scatter for direct unbounded-time PlotMS streaming.

use std::collections::HashMap;

use rayon::prelude::*;

use super::time_spectra::{StreamCtx, accumulate_fallback_block, accumulate_packed_block};
use super::time_spectra_columns::{BlockVis, PackedVis, RowWeightBufs, Shape};
use super::time_spectra_direct::{DirectPlan, PanelSlicePlan};
use super::time_spectra_spectral::{
    BatchSums, FrameConversionCache, GroupSpectralAcc, TimeSum32, push_direct_single_identity_row,
};

type LoadedDdChunk = (usize, Vec<(usize, usize)>, BlockVis);

fn slice_group_count(sl: &PanelSlicePlan, ds: usize) -> usize {
    sl.dd_counts
        .iter()
        .find(|&&(k, _)| k == ds)
        .expect("dd count present")
        .1
}

/// Scatter one decoded packed `DirectSingle` block into disjoint `local_group`
/// shards in parallel, preserving exact ascending row order per group.
fn scatter_direct_single_packed(
    ctx: &StreamCtx<'_>,
    vis: &PackedVis,
    rows_and_groups: &[(usize, usize)],
    targets: &mut [(&mut [TimeSum32], usize, usize)],
) -> Result<(), String> {
    let row_stride = vis.n_corr * vis.n_chan;
    let d_slice = vis.data.as_slice_memory_order().expect("checked layout");
    let f_slice = vis.flags.as_slice_memory_order().expect("checked layout");
    let w_spec = vis
        .weight_spectrum
        .as_ref()
        .and_then(|s| s.as_slice_memory_order());
    let s_spec = vis
        .sigma_spectrum
        .as_ref()
        .and_then(|s| s.as_slice_memory_order());
    let total_groups: usize = targets.iter().map(|(_, _, n)| *n).sum();
    let n_threads = rayon::current_num_threads().max(1);
    let target_shards = (n_threads * 2).min(total_groups.max(1));
    let mut shards: Vec<(&mut [TimeSum32], usize, usize)> = Vec::new();
    for (slots, base_lg, n_groups) in targets.iter_mut() {
        let count = *n_groups;
        if count == 0 {
            continue;
        }
        let want = ((count * target_shards) / total_groups.max(1)).clamp(1, count);
        let groups_per = count.div_ceil(want);
        let mut g_off = 0usize;
        for chunk in slots.chunks_mut(groups_per * row_stride) {
            let chunk_groups = chunk.len() / row_stride;
            shards.push((chunk, *base_lg + g_off, chunk_groups));
            g_off += chunk_groups;
        }
    }
    shards.sort_unstable_by_key(|&(_, base, _)| base);
    let boundaries: Vec<usize> = shards.iter().map(|&(_, base, _)| base).collect();
    let mut buckets: Vec<Vec<(usize, usize)>> = vec![Vec::new(); shards.len()];
    for &(r_idx, abs_lg) in rows_and_groups {
        let pos = boundaries.partition_point(|&b| b <= abs_lg);
        if pos > 0 {
            let s_idx = pos - 1;
            let (_, base, count) = shards[s_idx];
            if abs_lg < base + count {
                buckets[s_idx].push((r_idx, abs_lg - base));
            }
        }
    }
    shards
        .into_par_iter()
        .zip(buckets.par_iter())
        .try_for_each(|((slots, _, _), pairs)| {
            if pairs.is_empty() {
                return Ok::<_, String>(());
            }
            let mut row_w = RowWeightBufs::default();
            for &(r_idx, rel_lg) in pairs {
                row_w.load(vis, r_idx)?;
                let r_base = r_idx * row_stride;
                let g_base = rel_lg * row_stride;
                push_direct_single_identity_row(
                    &mut slots[g_base..g_base + row_stride],
                    &d_slice[r_base..r_base + row_stride],
                    &f_slice[r_base..r_base + row_stride],
                    vis.n_corr,
                    vis.n_chan,
                    ctx.data_weight_kind,
                    w_spec.map(|s| &s[r_base..r_base + row_stride]),
                    s_spec.map(|s| &s[r_base..r_base + row_stride]),
                    &row_w.calibrated,
                    &row_w.observed,
                );
            }
            Ok(())
        })
}

fn scatter_wave_chunk(
    ctx: &StreamCtx<'_>,
    shapes: &HashMap<usize, Shape>,
    dp: &DirectPlan,
    slices: &[PanelSlicePlan],
    dd_slice_ids: &HashMap<usize, Vec<usize>>,
    slice_sums: &mut [HashMap<usize, BatchSums>],
    loaded: Vec<LoadedDdChunk>,
) -> Result<(), String> {
    for (ds, pairs, vis) in loaded {
        let d = dp.dd_meta[ds].0;
        let sh = &shapes[&d];
        let owners = &dd_slice_ids[&ds];
        let fast_direct = sh.is_identity_layout
            && ctx.derived.is_none()
            && !ctx.use_operands
            && !ctx.use_time_channel
            && ctx.bins.is_none()
            && !ctx.spectral.need_freq_transform
            && ctx.use_time_projection;
        match vis {
            BlockVis::Packed(packed) if fast_direct => {
                let mut targets: Vec<(&mut [TimeSum32], usize, usize)> = Vec::new();
                let mut rest = &mut *slice_sums;
                let mut prev = 0usize;
                for &si in owners {
                    let (_skip, tail) = rest.split_at_mut(si - prev);
                    let (head, after) = tail.split_first_mut().expect("slice index");
                    rest = after;
                    prev = si + 1;
                    let base_lg = slices[si].dd_base[&ds];
                    let n_groups = slice_group_count(&slices[si], ds);
                    let slots = head
                        .get_mut(&ds)
                        .expect("sum")
                        .direct_single_mut()
                        .expect("DirectSingle");
                    targets.push((slots, base_lg, n_groups));
                }
                scatter_direct_single_packed(ctx, &packed, &pairs, &mut targets)?;
            }
            BlockVis::Packed(packed) => {
                let mut by_owner: Vec<Vec<(usize, usize)>> = vec![Vec::new(); owners.len()];
                for &(r_idx, abs_lg) in &pairs {
                    for (oi, &si) in owners.iter().enumerate() {
                        let base = slices[si].dd_base[&ds];
                        let count = slice_group_count(&slices[si], ds);
                        if abs_lg >= base && abs_lg < base + count {
                            by_owner[oi].push((r_idx, abs_lg - base));
                            break;
                        }
                    }
                }
                let mut target_sums: Vec<&mut BatchSums> = Vec::new();
                let mut rest = &mut *slice_sums;
                let mut prev = 0usize;
                for &si in owners {
                    let (_skip, tail) = rest.split_at_mut(si - prev);
                    let (head, after) = tail.split_first_mut().expect("slice index");
                    rest = after;
                    prev = si + 1;
                    target_sums.push(head.get_mut(&ds).expect("sum"));
                }
                target_sums
                    .into_par_iter()
                    .zip(by_owner.par_iter())
                    .try_for_each(|(sums, sub_pairs)| {
                        if sub_pairs.is_empty() {
                            return Ok::<_, String>(());
                        }
                        let mut row_w = RowWeightBufs::default();
                        let mut frame_cache = FrameConversionCache::new(ctx.spectral.target_ref);
                        let mut spec_acc = GroupSpectralAcc::None;
                        let (mut uvws, mut buf_tracker) = (None, None);
                        accumulate_packed_block(
                            ctx,
                            sh,
                            sub_pairs,
                            &packed,
                            None,
                            &mut row_w,
                            sums,
                            &mut uvws,
                            &mut frame_cache,
                            &mut spec_acc,
                            &mut buf_tracker,
                        )?;
                        Ok(())
                    })?;
            }
            BlockVis::Fallback { rows: fb_rows } => {
                let mut fb_w = Vec::new();
                let mut frame_cache = FrameConversionCache::new(ctx.spectral.target_ref);
                let mut spec_acc = GroupSpectralAcc::None;
                let (mut uvws, mut buf_tracker) = (None, None);
                for &si in owners {
                    let base = slices[si].dd_base[&ds];
                    let count = slice_group_count(&slices[si], ds);
                    let mut sub_rows = Vec::new();
                    let mut sub_pairs = Vec::new();
                    for &(r_idx, abs_lg) in &pairs {
                        if abs_lg >= base && abs_lg < base + count {
                            sub_rows.push(fb_rows[r_idx]);
                            sub_pairs.push((0, abs_lg - base));
                        }
                    }
                    if sub_pairs.is_empty() {
                        continue;
                    }
                    let sums = slice_sums[si].get_mut(&ds).expect("sum");
                    accumulate_fallback_block(
                        ctx,
                        sh,
                        &sub_pairs,
                        &sub_rows,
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

/// Read every row chunk of `wave_entries` ONCE (double-buffered against compute)
/// and scatter each decoded block across all active slices in `slices`.
pub(super) fn execute_wave_single_read(
    ctx: &StreamCtx<'_>,
    shapes: &HashMap<usize, Shape>,
    dp: &DirectPlan,
    slices: &[PanelSlicePlan],
    wave_entries: &[(usize, usize, usize)],
) -> Result<Vec<HashMap<usize, BatchSums>>, String> {
    let mut slice_sums: Vec<HashMap<usize, BatchSums>> = slices
        .iter()
        .map(|sl| {
            sl.dd_counts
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
                .collect()
        })
        .collect();
    let mut active_dds: Vec<usize> = slices
        .iter()
        .flat_map(|sl| sl.dds.iter().copied())
        .collect();
    active_dds.sort_unstable();
    active_dds.dedup();
    let mut dd_slice_ids: HashMap<usize, Vec<usize>> = HashMap::new();
    let mut dd_group_ranges: HashMap<usize, Vec<(usize, usize)>> = HashMap::new();
    for &ds in &active_dds {
        let mut owners = Vec::new();
        let mut ranges = Vec::new();
        for (si, sl) in slices.iter().enumerate() {
            if let Some(&base) = sl.dd_base.get(&ds) {
                owners.push(si);
                ranges.push((base, base + slice_group_count(sl, ds)));
            }
        }
        dd_slice_ids.insert(ds, owners);
        dd_group_ranges.insert(ds, ranges);
    }

    let read_chunk_dds = |chunk: &[(usize, usize, usize)]| -> Result<Vec<LoadedDdChunk>, String> {
        type DdRowBucket = (Vec<usize>, Vec<(usize, usize)>);
        let mut by_dd: HashMap<usize, DdRowBucket> = active_dds
            .iter()
            .map(|&ds| (ds, (Vec::new(), Vec::new())))
            .collect();
        for &(row_idx, ds, abs_lg) in chunk {
            let Some(ranges) = dd_group_ranges.get(&ds) else {
                continue;
            };
            if !ranges.iter().any(|&(lo, hi)| abs_lg >= lo && abs_lg < hi) {
                continue;
            }
            let (rows, pairs) = by_dd.get_mut(&ds).expect("active dd");
            let r_idx = rows.len();
            rows.push(row_idx);
            pairs.push((r_idx, abs_lg));
        }
        let mut out = Vec::new();
        for &ds in &active_dds {
            let (rows, pairs) = by_dd.remove(&ds).expect("active dd");
            if rows.is_empty() {
                continue;
            }
            let d = dp.dd_meta[ds].0;
            let sh = &shapes[&d];
            let vis = BlockVis::read(ctx.ms, ctx.block_cols, &rows, sh.ncorr, sh.nchan)?;
            out.push((ds, pairs, vis));
        }
        Ok(out)
    };

    if wave_entries.len() <= dp.chunk_rows {
        for chunk in wave_entries.chunks(dp.chunk_rows) {
            scatter_wave_chunk(
                ctx,
                shapes,
                dp,
                slices,
                &dd_slice_ids,
                &mut slice_sums,
                read_chunk_dds(chunk)?,
            )?;
        }
        return Ok(slice_sums);
    }
    std::thread::scope(|scope| {
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        let reader = scope.spawn(move || {
            for chunk in wave_entries.chunks(dp.chunk_rows) {
                let item = read_chunk_dds(chunk);
                let stop = item.is_err();
                if tx.send(item).is_err() || stop {
                    return;
                }
            }
        });
        let mut status = Ok(());
        for item in rx {
            match item {
                Ok(loaded) => {
                    if let Err(err) = scatter_wave_chunk(
                        ctx,
                        shapes,
                        dp,
                        slices,
                        &dd_slice_ids,
                        &mut slice_sums,
                        loaded,
                    ) {
                        status = Err(err);
                        break;
                    }
                }
                Err(err) => {
                    status = Err(err);
                    break;
                }
            }
        }
        let _ = reader.join();
        status.map(|()| slice_sums)
    })
}

/// Iterate `rows` in `chunk_rows`-sized slices, loading the four scalar
/// metadata columns (`DATA_DESC_ID`, `FLAG_ROW`, `ANTENNA1`, `ANTENNA2`) once
/// per chunk.
pub(super) fn for_each_meta_chunk(
    table: &casa_tables::Table,
    rows: &[usize],
    chunk_rows: usize,
    mut f: impl FnMut(usize, &[usize], &[i32], &[bool], &[i32], &[i32]) -> Result<(), String>,
) -> Result<(), String> {
    for (ci, chunk) in rows.chunks(chunk_rows).enumerate() {
        let ids = super::selected_i32_values(table, "DATA_DESC_ID", chunk)?;
        let flags = super::selected_bool_values(table, "FLAG_ROW", chunk)?;
        let ant1 = super::selected_i32_values(table, "ANTENNA1", chunk)?;
        let ant2 = super::selected_i32_values(table, "ANTENNA2", chunk)?;
        f(ci * chunk_rows, chunk, &ids, &flags, &ant1, &ant2)?;
    }
    Ok(())
}

/// Return non-empty group indices stably grouped by ascending panel id.
pub(super) fn order_groups_by_panel(group_count: &[u32], group_panel: &[i32]) -> Vec<usize> {
    let mut panel_ids: Vec<i32> = group_count
        .iter()
        .zip(group_panel)
        .filter_map(|(&cnt, &p)| (cnt > 0).then_some(p))
        .collect();
    panel_ids.sort_unstable();
    panel_ids.dedup();
    let pos = |p: i32| panel_ids.binary_search(&p).expect("present");
    let mut counts = vec![0usize; panel_ids.len()];
    for (&cnt, &panel) in group_count.iter().zip(group_panel) {
        if cnt > 0 {
            counts[pos(panel)] += 1;
        }
    }
    let mut cursor = vec![0usize; panel_ids.len()];
    let mut total = 0usize;
    for (dst, &c) in cursor.iter_mut().zip(&counts) {
        *dst = total;
        total += c;
    }
    let mut ordered = vec![0usize; total];
    for (g, (&cnt, &panel)) in group_count.iter().zip(group_panel).enumerate() {
        if cnt > 0 {
            let pi = pos(panel);
            ordered[cursor[pi]] = g;
            cursor[pi] += 1;
        }
    }
    ordered
}
