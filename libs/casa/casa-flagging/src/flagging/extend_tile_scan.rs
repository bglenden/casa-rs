// SPDX-License-Identifier: LGPL-3.0-or-later
//! Ascending-row bitpacked tile-scan implementation of `flagdata(mode='extend')`.
//!
//! Reads `FLAG` in sequential ascending `TILE_SCAN_BLOCK_ROWS` blocks instead of
//! re-reading time-major MS tiles per baseline. All read passes accumulate compact
//! bitpacked updates before writing so `packed_2d_cells_uncached` never sees
//! pending edits mid-scan.

use std::collections::BTreeMap;

use rayon::prelude::*;

use super::dense_extend::{
    apply_neighbor_growth, apply_percentage_growth, apply_pol_extension, has_overlapping_channels,
};
use super::tile_scan::{
    BitGrid, CompactFlagUpdate, ScanEvent, dispatch_active_groups,
    extend_bitpacked_with_thresholds, visit_packed_flag_blocks, write_compact_updates,
};
use super::{
    ChangeSet, ChannelSelection, CorrelationSelection, FLAG_COLUMN, FlagDataRequest, FlagSummary,
    FlaggingError, MeasurementSet, data_description_spw_map, is_calibration_table,
};

/// Default pass memory budget for bitpacked baseline flags (512 MiB = ~4 billion flag bits).
const EXTEND_TILE_SCAN_BUDGET_BYTES: usize = 512 * 1024 * 1024;

struct BaselineExtendState {
    ms_rows: Vec<usize>,
    n_corr: usize,
    n_chan: usize,
    planes: Vec<usize>,
    chans: Vec<usize>,
    grid: BitGrid,
}

impl BaselineExtendState {
    fn process(
        &self,
        request: &FlagDataRequest,
        value: bool,
    ) -> (Vec<CompactFlagUpdate>, usize, usize, usize) {
        let nt = self.ms_rows.len();
        let sc = self.planes.len();
        let sk = self.chans.len();
        if nt == 0 || sc == 0 || sk == 0 {
            return (Vec::new(), 0, 0, 0);
        }
        let n_corr = self.n_corr;
        let n_chan = self.n_chan;
        let row_stride = n_corr * n_chan;
        let total_samples = nt * row_stride;
        let orig_flagged = self.grid.count_ones();
        let full_planes = sc == n_corr && self.planes.iter().enumerate().all(|(i, &p)| i == p);
        let full_chans = sk == n_chan && self.chans.iter().enumerate().all(|(i, &k)| i == k);
        if value
            && !request.growaround
            && !request.flagneartime
            && !request.flagnearfreq
            && full_planes
            && full_chans
        {
            let mut modified = BitGrid::new(nt * row_stride);
            extend_bitpacked_with_thresholds(
                nt,
                n_corr,
                n_chan,
                &self.planes,
                None,
                None,
                request.growfreq,
                request.growtime,
                request.extendpols,
                &self.grid,
                &mut modified,
            );
            let mut updates = Vec::new();
            let mut changed_samples = 0usize;
            for (t, &ms_row) in self.ms_rows.iter().enumerate() {
                if let Some((update, changed)) = super::tile_scan::build_compact_flag_update(
                    ms_row,
                    n_corr,
                    n_chan,
                    &self.grid,
                    &modified,
                    t * row_stride,
                ) {
                    changed_samples += changed;
                    updates.push(update);
                }
            }
            return (updates, changed_samples, orig_flagged, total_samples);
        }
        let mut orig = vec![false; nt * sc * sk];
        for t in 0..nt {
            let base = t * row_stride;
            for (ci, &corr) in self.planes.iter().enumerate() {
                let dst = &mut orig[(t * sc + ci) * sk..(t * sc + ci + 1) * sk];
                for (ki, &ch) in self.chans.iter().enumerate() {
                    dst[ki] = self.grid.get(base + corr * n_chan + ch);
                }
            }
        }

        let mut cur = orig.clone();
        if value && (request.growaround || request.flagneartime || request.flagnearfreq) {
            apply_neighbor_growth(&orig, &mut cur, nt, sc, sk, request);
        }
        if request.growtime > 0.0 || request.growfreq > 0.0 {
            apply_percentage_growth(&mut cur, nt, sc, sk, request, value);
        }
        if request.extendpols {
            apply_pol_extension(&mut cur, nt, sc, sk, value);
        }
        if !value {
            for (c, &o) in cur.iter_mut().zip(&orig) {
                *c = o && !*c;
            }
        }

        let mut updates = Vec::new();
        let mut changed_samples = 0usize;
        for (t, &ms_row) in self.ms_rows.iter().enumerate() {
            let base = t * row_stride;
            let mut row_changed = false;
            for (ci, &corr) in self.planes.iter().enumerate() {
                let mask_slice = &cur[(t * sc + ci) * sk..(t * sc + ci + 1) * sk];
                for (ki, &ch) in self.chans.iter().enumerate() {
                    if mask_slice[ki] && self.grid.get(base + corr * n_chan + ch) != value {
                        row_changed = true;
                        break;
                    }
                }
                if row_changed {
                    break;
                }
            }
            if !row_changed {
                continue;
            }
            let mut bits = vec![0u64; row_stride.div_ceil(64)];
            self.grid.copy_range_to(base, row_stride, &mut bits);
            for (ci, &corr) in self.planes.iter().enumerate() {
                let mask_slice = &cur[(t * sc + ci) * sk..(t * sc + ci + 1) * sk];
                for (ki, &ch) in self.chans.iter().enumerate() {
                    let pos = corr * n_chan + ch;
                    let orig_bit = self.grid.get(base + pos);
                    if mask_slice[ki] && orig_bit != value {
                        changed_samples += 1;
                        if value {
                            bits[pos >> 6] |= 1u64 << (pos & 63);
                        } else {
                            bits[pos >> 6] &= !(1u64 << (pos & 63));
                        }
                    }
                }
            }
            updates.push(CompactFlagUpdate {
                ms_row,
                n_corr,
                n_chan,
                bits,
            });
        }
        (updates, changed_samples, orig_flagged, total_samples)
    }
}

struct BaselinePlan {
    ddid: i32,
    ms_rows: Vec<usize>,
    n_corr: usize,
    n_chan: usize,
    est_bytes: usize,
}

/// Fast ascending-row bitpacked tile-scan path for `flagdata(mode='extend')`.
/// Returns `Ok(None)` when the table layout or channel selection requires fallback.
pub(super) fn try_apply_extend_tile_scan(
    ms: &mut MeasurementSet,
    selected: &[usize],
    channels: Option<&BTreeMap<i32, ChannelSelection>>,
    correlations: Option<&CorrelationSelection>,
    request: &FlagDataRequest,
    path: &str,
    direct_persist: bool,
) -> Result<Option<ChangeSet>, FlaggingError> {
    try_apply_extend_tile_scan_impl(
        ms,
        selected,
        channels,
        correlations,
        request,
        path,
        EXTEND_TILE_SCAN_BUDGET_BYTES,
        direct_persist,
    )
}

#[cfg(test)]
pub(super) fn try_apply_extend_tile_scan_with_budget(
    ms: &mut MeasurementSet,
    selected: &[usize],
    channels: Option<&BTreeMap<i32, ChannelSelection>>,
    correlations: Option<&CorrelationSelection>,
    request: &FlagDataRequest,
    path: &str,
    budget_bytes: usize,
) -> Result<Option<ChangeSet>, FlaggingError> {
    try_apply_extend_tile_scan_impl(
        ms,
        selected,
        channels,
        correlations,
        request,
        path,
        budget_bytes,
        false,
    )
}

#[allow(clippy::too_many_arguments)]
pub(super) fn try_apply_extend_tile_scan_impl(
    ms: &mut MeasurementSet,
    selected: &[usize],
    channels: Option<&BTreeMap<i32, ChannelSelection>>,
    correlations: Option<&CorrelationSelection>,
    request: &FlagDataRequest,
    path: &str,
    budget_bytes: usize,
    direct_persist: bool,
) -> Result<Option<ChangeSet>, FlaggingError> {
    if selected.is_empty() || is_calibration_table(ms) {
        return Ok(None);
    }
    let ddid_to_spw = data_description_spw_map(ms)?;
    let timed = super::clip_time::ordered_baseline_chunks(
        ms,
        selected,
        request.time_chunk,
        request.combinescans,
        path,
        request.cancellation.as_ref(),
    )?;
    if timed.is_empty() {
        return Ok(Some(ChangeSet::default()));
    }

    let table = ms.main_table();
    let mut plans = Vec::new();
    let mut ddid_shapes = BTreeMap::<i32, (usize, usize, Vec<usize>, Vec<usize>)>::new();
    for chunk in timed.chunk_by(|a, b| a.baseline_key() == b.baseline_key()) {
        let ddid = chunk[0].description();
        let (n_corr, n_chan) = if let Some(&(nc, nk, _, _)) = ddid_shapes.get(&ddid) {
            (nc, nk)
        } else {
            let Some(&spw) = ddid_to_spw.get(&ddid) else {
                return Ok(None);
            };
            let shape = table
                .array_shape_uncached(chunk[0].row, FLAG_COLUMN)
                .map_err(|e| FlaggingError::MutateFlags {
                    path: path.to_string(),
                    reason: format!("read FLAG shape at row {}: {e}", chunk[0].row),
                })?;
            let Some(shape) = shape else {
                return Ok(None);
            };
            if shape.len() != 2 {
                return Ok(None);
            }
            let (nc, nk) = (shape[0], shape[1]);
            if has_overlapping_channels(channels, spw, nk, request.casa_row_selection) {
                return Ok(None);
            }
            let chans = match channels.and_then(|map| map.get(&spw)) {
                Some(sel) => sel
                    .indices(nk)
                    .map_err(|source| FlaggingError::MutateFlags {
                        path: path.to_string(),
                        reason: format!("resolve SPW {spw} channels: {source}"),
                    })?,
                None => (0..nk).collect(),
            };
            let planes = match correlations {
                Some(sel) => sel
                    .planes(ddid)
                    .iter()
                    .copied()
                    .filter(|&c| c < nc)
                    .collect(),
                None => (0..nc).collect(),
            };
            ddid_shapes.insert(ddid, (nc, nk, planes, chans));
            (nc, nk)
        };
        let ms_rows: Vec<usize> = chunk.iter().map(|row| row.row).collect();
        let total_bits = ms_rows.len().saturating_mul(n_corr).saturating_mul(n_chan);
        let est_bytes = total_bits
            .div_ceil(8)
            .saturating_add(ms_rows.len().saturating_mul(std::mem::size_of::<usize>()));
        plans.push(BaselinePlan {
            ddid,
            ms_rows,
            n_corr,
            n_chan,
            est_bytes,
        });
    }

    // Partition baselines into passes respecting `budget_bytes`.
    let mut passes: Vec<Vec<BaselinePlan>> = Vec::new();
    let mut cur_pass = Vec::new();
    let mut cur_bytes = 0usize;
    for plan in plans {
        if !cur_pass.is_empty() && cur_bytes.saturating_add(plan.est_bytes) > budget_bytes {
            passes.push(std::mem::take(&mut cur_pass));
            cur_bytes = 0;
        }
        cur_bytes = cur_bytes.saturating_add(plan.est_bytes);
        cur_pass.push(plan);
    }
    if !cur_pass.is_empty() {
        passes.push(cur_pass);
    }

    let value = request.action.value();
    let mut deferred_updates = Vec::new();
    let mut total_changed_samples = 0usize;
    let mut total_orig_flagged = 0usize;
    let mut total_samples = 0usize;
    let mut summary_exact = selected.windows(2).all(|w| w[0] < w[1]);
    for pass_plans in passes {
        request.check_cancelled()?;
        let mut group_ddid = Vec::with_capacity(pass_plans.len());
        let mut events = Vec::new();
        let mut states = Vec::with_capacity(pass_plans.len());
        for (gid, bp) in pass_plans.into_iter().enumerate() {
            let (_, _, ref planes, ref chans) = ddid_shapes[&bp.ddid];
            group_ddid.push(bp.ddid);
            for (t, &ms_row) in bp.ms_rows.iter().enumerate() {
                events.push(ScanEvent {
                    ms_row,
                    group_id: gid,
                    time_slot: t,
                });
            }
            let total_bits = bp.ms_rows.len() * bp.n_corr * bp.n_chan;
            states.push(BaselineExtendState {
                ms_rows: bp.ms_rows,
                n_corr: bp.n_corr,
                n_chan: bp.n_chan,
                planes: planes.clone(),
                chans: chans.clone(),
                grid: BitGrid::new(total_bits),
            });
        }
        events.sort_unstable_by_key(|ev| ev.ms_row);
        let mut sorted_buf = Vec::new();
        let mut ranges_buf = Vec::new();
        let mismatch = std::sync::atomic::AtomicBool::new(false);
        let ok = visit_packed_flag_blocks(
            ms,
            &events,
            &group_ddid,
            request.cancellation.as_ref(),
            |mapped, block| {
                dispatch_active_groups(
                    &mut states,
                    mapped,
                    &mut sorted_buf,
                    &mut ranges_buf,
                    |st, slice| {
                        if block.n_corr != st.n_corr || block.n_chan != st.n_chan {
                            mismatch.store(true, std::sync::atomic::Ordering::Relaxed);
                            return;
                        }
                        let row_stride = st.n_corr * st.n_chan;
                        for &(row_slot, ev) in slice {
                            if !block.any_flagged_in_row(row_slot) {
                                continue;
                            }
                            let base = ev.time_slot * row_stride;
                            for k in 0..st.n_chan {
                                for c in 0..st.n_corr {
                                    if block.flag(row_slot, c, k) {
                                        st.grid.set(base + c * st.n_chan + k);
                                    }
                                }
                            }
                        }
                    },
                );
                Ok(!mismatch.load(std::sync::atomic::Ordering::Relaxed))
            },
        )?;
        if !ok {
            return Ok(None);
        }

        let results: Vec<(Vec<CompactFlagUpdate>, usize, usize, usize)> = states
            .par_iter()
            .map(|st| st.process(request, value))
            .collect();
        for (updates, changed, orig_flagged, samples) in results {
            if samples == 0 {
                summary_exact = false;
            }
            total_changed_samples += changed;
            total_orig_flagged += orig_flagged;
            total_samples += samples;
            deferred_updates.extend(updates);
        }
    }

    let mut changed = write_compact_updates(
        ms,
        deferred_updates,
        total_changed_samples,
        !request.casa_row_selection,
        direct_persist,
        request.cancellation.as_ref(),
    )?;
    if summary_exact {
        changed.summary = Some(FlagSummary {
            flagged_samples: if value {
                total_orig_flagged + total_changed_samples
            } else {
                total_orig_flagged.saturating_sub(total_changed_samples)
            },
            total_samples,
        });
    }
    Ok(Some(changed))
}
