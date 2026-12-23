// SPDX-License-Identifier: LGPL-3.0-or-later
//! Ascending-row packed tile-scan execution for `flagdata(mode='tfcrop')`.
//!
//! Packs baseline groups into memory-bounded pass buckets and scans each pass
//! once in strictly ascending MS row order via `packed_2d_cells_uncached`,
//! eliminating `O(N_baselines)` tile re-reads while matching `tfcrop_stream`
//! bit-for-bit.

use std::collections::{BTreeMap, HashMap};

use casa_core::Complex64;
use casa_ms::MeasurementSet;
use rayon::prelude::*;

use super::clip_columns::PackedVisColumns;
use super::clip_time::ClipTimedRow;
use super::correlation::{ClipMetric, ClipProjection, TfcropCorrelations};
use super::tfcrop::{
    TfcropDirection, TfcropFit, TfcropOptions, tfcrop_fit_piecewise_poly, tfcrop_std_about_mean,
    tfcrop_window_flags,
};
use super::tile_scan::{
    BitGrid, CompactFlagUpdate, PackedBlock, PackedBlockBuffers, ScanEvent,
    adaptive_tile_scan_block_rows, build_compact_flag_update, extend_bitpacked_baseline,
    probe_packed_complex32, resolve_spw_channels, visit_packed_blocks_sized, write_compact_updates,
};
use super::{
    ChangeSet, ChannelSelection, FlagDataRequest, FlagSummary, FlaggingError,
    data_description_spw_map, display_ms_path,
};

/// Default per-pass resident budget (1 GiB, clamped down on low-memory hosts).
const TFCROP_PASS_BUDGET_BYTES: usize = 1024 * 1024 * 1024;

struct TfcropGroupMeta {
    ddid: i32,
    n_times: usize,
    n_corr: usize,
    n_chan: usize,
    projections: Vec<ClipProjection>,
    metric: Option<ClipMetric>,
    /// `None` means all channels `0..n_chan`.
    selected_chans: Option<Vec<usize>>,
    restrict_corrs: Option<Vec<usize>>,
    ms_rows: Vec<usize>,
    est_bytes: usize,
}

struct TfcropGroupData {
    meta: TfcropGroupMeta,
    /// Dense projected amplitudes laid out `[proj][time][sel_chan]`.
    amps: Vec<f32>,
    orig_flags: BitGrid,
    mod_flags: BitGrid,
    total_samples: usize,
    orig_flagged_samples: usize,
}

impl TfcropGroupData {
    fn new(meta: TfcropGroupMeta) -> Self {
        let n_sel_chan = meta.selected_chans.as_ref().map_or(meta.n_chan, Vec::len);
        let n_proj = meta.projections.len();
        let total_bits = meta.n_times * meta.n_corr * meta.n_chan;
        Self {
            amps: vec![0.0f32; n_proj * meta.n_times * n_sel_chan],
            orig_flags: BitGrid::new(total_bits),
            mod_flags: BitGrid::new(total_bits),
            meta,
            total_samples: 0,
            orig_flagged_samples: 0,
        }
    }

    fn ingest_row(
        &mut self,
        t: usize,
        row_slot: usize,
        block: &PackedBlock<'_>,
        row_flag_buf: &mut Vec<bool>,
    ) {
        let n_corr = self.meta.n_corr;
        let n_chan = self.meta.n_chan;
        let n_sel_chan = self.meta.selected_chans.as_ref().map_or(n_chan, Vec::len);
        let base_bit = t * n_corr * n_chan;
        let proj_stride = self.meta.n_times * n_sel_chan;
        let time_base = t * n_sel_chan;
        if self.meta.selected_chans.is_none()
            && self.meta.projections.len() == n_corr
            && self
                .meta
                .projections
                .iter()
                .enumerate()
                .all(|(i, &p)| matches!(p, ClipProjection::Stored(c) if c == i))
        {
            self.total_samples += n_corr * n_chan;
            let (d_row, f_row) = block.row_data_and_flags_into(row_slot, row_flag_buf);
            let metric = self.meta.metric;
            for k in 0..n_chan {
                let row_off = k * n_corr;
                for c in 0..n_corr {
                    if f_row[row_off + c] {
                        self.orig_flags.set(base_bit + c * n_chan + k);
                        self.orig_flagged_samples += 1;
                    }
                    let v = d_row[row_off + c];
                    let re = f64::from(v.re);
                    let im = f64::from(v.im);
                    let amp = match metric {
                        Some(ClipMetric::Amplitude) | None => {
                            if re.is_finite() && im.is_finite() {
                                (re * re + im * im).sqrt()
                            } else {
                                re.hypot(im)
                            }
                        }
                        Some(m) => m.apply64(Complex64::new(re, im)),
                    };
                    self.amps[c * proj_stride + time_base + k] = amp as f32;
                }
            }
            return;
        }
        if let Some(chans) = &self.meta.selected_chans {
            for k in 0..n_chan {
                for c in 0..n_corr {
                    if block.flag(row_slot, c, k) {
                        self.orig_flags.set(base_bit + c * n_chan + k);
                    }
                }
            }
            self.total_samples += n_corr * chans.len();
            for c in 0..n_corr {
                let c_base = base_bit + c * n_chan;
                for &k in chans {
                    if self.orig_flags.get(c_base + k) {
                        self.orig_flagged_samples += 1;
                    }
                }
            }
        } else {
            self.total_samples += n_corr * n_chan;
            for k in 0..n_chan {
                for c in 0..n_corr {
                    if block.flag(row_slot, c, k) {
                        self.orig_flags.set(base_bit + c * n_chan + k);
                        self.orig_flagged_samples += 1;
                    }
                }
            }
        }
        for (p_idx, &proj) in self.meta.projections.iter().enumerate() {
            let dst = &mut self.amps
                [p_idx * proj_stride + time_base..p_idx * proj_stride + time_base + n_sel_chan];
            if let Some(chans) = &self.meta.selected_chans {
                for (ki, &k) in chans.iter().enumerate() {
                    dst[ki] = project_amp(block, row_slot, k, proj, self.meta.metric);
                }
            } else {
                for (k, slot) in dst.iter_mut().enumerate().take(n_chan) {
                    *slot = project_amp(block, row_slot, k, proj, self.meta.metric);
                }
            }
        }
    }

    fn fit_and_extend(
        &mut self,
        options: &TfcropOptions,
        request: &FlagDataRequest,
        parallel_inner: bool,
    ) {
        let n_times = self.meta.n_times;
        let n_corr = self.meta.n_corr;
        let n_chan = self.meta.n_chan;
        let n_sel_chan = self.meta.selected_chans.as_ref().map_or(n_chan, Vec::len);
        if n_times == 0 || n_sel_chan == 0 {
            return;
        }
        let proj_stride = n_times * n_sel_chan;
        let row_stride = n_corr * n_chan;
        for (p_idx, &proj) in self.meta.projections.iter().enumerate() {
            let amps = &self.amps[p_idx * proj_stride..(p_idx + 1) * proj_stride];
            for &direction in options.passes.directions() {
                let cutoff = match direction {
                    TfcropDirection::Freq => request.freqcutoff,
                    TfcropDirection::Time => request.timecutoff,
                };
                fit_direction(
                    amps,
                    n_times,
                    n_sel_chan,
                    n_chan,
                    row_stride,
                    self.meta.selected_chans.as_deref(),
                    proj,
                    direction,
                    cutoff,
                    options,
                    parallel_inner,
                    &self.orig_flags,
                    &mut self.mod_flags,
                );
            }
            if let ClipProjection::Stokes(first, second, _) = proj {
                for t in 0..n_times {
                    let base = t * row_stride;
                    if let Some(chans) = &self.meta.selected_chans {
                        for &k in chans {
                            if self.mod_flags.get(base + first * n_chan + k) {
                                self.mod_flags.set(base + second * n_chan + k);
                            }
                        }
                    } else {
                        for k in 0..n_chan {
                            if self.mod_flags.get(base + first * n_chan + k) {
                                self.mod_flags.set(base + second * n_chan + k);
                            }
                        }
                    }
                }
            }
        }
        if request.extendflags {
            let active_corrs: Vec<usize> = (0..n_corr).collect();
            extend_bitpacked_baseline(
                n_times,
                n_corr,
                n_chan,
                &active_corrs,
                self.meta.selected_chans.as_deref(),
                self.meta.restrict_corrs.as_deref(),
                &self.orig_flags,
                &mut self.mod_flags,
            );
        }
    }

    fn collect_updates(&self, out: &mut Vec<CompactFlagUpdate>) -> usize {
        let row_stride = self.meta.n_corr * self.meta.n_chan;
        let mut changed_total = 0usize;
        for (t, &ms_row) in self.meta.ms_rows.iter().enumerate() {
            if let Some((update, changed)) = build_compact_flag_update(
                ms_row,
                self.meta.n_corr,
                self.meta.n_chan,
                &self.orig_flags,
                &self.mod_flags,
                t * row_stride,
            ) {
                changed_total += changed;
                out.push(update);
            }
        }
        changed_total
    }
}

#[inline]
fn project_amp(
    block: &PackedBlock<'_>,
    row_slot: usize,
    chan: usize,
    proj: ClipProjection,
    metric: Option<ClipMetric>,
) -> f32 {
    match proj {
        ClipProjection::Stored(c) => {
            let v = block.vis(row_slot, c, chan);
            let re = f64::from(v.re);
            let im = f64::from(v.im);
            let amp = match metric {
                Some(ClipMetric::Amplitude) | None => {
                    if re.is_finite() && im.is_finite() {
                        (re * re + im * im).sqrt()
                    } else {
                        re.hypot(im)
                    }
                }
                Some(m) => m.apply64(Complex64::new(re, im)),
            };
            amp as f32
        }
        ClipProjection::Stokes(l, r, comb) => {
            let vl = block.vis(row_slot, l, chan);
            let vr = block.vis(row_slot, r, chan);
            let combined = comb.apply64(
                Complex64::new(f64::from(vl.re), f64::from(vl.im)),
                Complex64::new(f64::from(vr.re), f64::from(vr.im)),
            );
            metric.unwrap_or(ClipMetric::Amplitude).apply64(combined) as f32
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn fit_direction(
    amps: &[f32],
    n_times: usize,
    n_sel_chan: usize,
    n_chan: usize,
    row_stride: usize,
    selected_chans: Option<&[usize]>,
    proj: ClipProjection,
    direction: TfcropDirection,
    cutoff: f64,
    options: &TfcropOptions,
    parallel_inner: bool,
    orig_flags: &BitGrid,
    mod_flags: &mut BitGrid,
) {
    let (n0, n1) = match direction {
        TfcropDirection::Freq => (n_sel_chan, n_times),
        TfcropDirection::Time => (n_times, n_sel_chan),
    };
    let _ = n1;
    let (write_corr, other_corr) = match proj {
        ClipProjection::Stored(c) => (c, None),
        ClipProjection::Stokes(l, r, _) => (l, Some(r)),
    };
    let is_flagged = |t: usize, ki: usize, mod_grid: &BitGrid| -> bool {
        let k = selected_chans.map_or(ki, |ch| ch[ki]);
        let b1 = t * row_stride + write_corr * n_chan + k;
        let f1 = orig_flags.get(b1) || mod_grid.get(b1);
        if f1 {
            return true;
        }
        if let Some(c2) = other_corr {
            let b2 = t * row_stride + c2 * n_chan + k;
            return orig_flags.get(b2) || mod_grid.get(b2);
        }
        false
    };
    let coords = |i0: usize, i1: usize| match direction {
        TfcropDirection::Freq => (i1, i0),
        TfcropDirection::Time => (i0, i1),
    };

    let mut avg_dat = vec![0.0f32; n0];
    let mut avg_flag = vec![false; n0];
    let mut all_zeros = true;
    match direction {
        TfcropDirection::Freq => {
            // Walk `t` outer / `ki` inner for unit-stride reads of `amps`,
            // preserving exact ascending-`t` `f32` sum order per channel.
            let mut sums = vec![0.0f32; n_sel_chan];
            let mut counts = vec![0usize; n_sel_chan];
            for t in 0..n_times {
                let a_row = &amps[t * n_sel_chan..(t + 1) * n_sel_chan];
                if selected_chans.is_none() && other_corr.is_none() {
                    let base = t * row_stride + write_corr * n_chan;
                    for ki in 0..n_sel_chan {
                        let bit = base + ki;
                        if !(orig_flags.get(bit) || mod_flags.get(bit)) {
                            sums[ki] += a_row[ki];
                            counts[ki] += 1;
                        }
                    }
                } else {
                    for ki in 0..n_sel_chan {
                        if !is_flagged(t, ki, mod_flags) {
                            sums[ki] += a_row[ki];
                            counts[ki] += 1;
                        }
                    }
                }
            }
            for ki in 0..n_sel_chan {
                if counts[ki] > 0 {
                    avg_dat[ki] = sums[ki] / counts[ki] as f32;
                    all_zeros = false;
                } else {
                    avg_flag[ki] = true;
                }
            }
        }
        TfcropDirection::Time => {
            for t in 0..n_times {
                let a_row = &amps[t * n_sel_chan..(t + 1) * n_sel_chan];
                let mut sum = 0.0f32;
                let mut count = 0usize;
                for (ki, &amp) in a_row.iter().enumerate() {
                    if !is_flagged(t, ki, mod_flags) {
                        sum += amp;
                        count += 1;
                    }
                }
                if count > 0 {
                    avg_dat[t] = sum / count as f32;
                    all_zeros = false;
                } else {
                    avg_flag[t] = true;
                }
            }
        }
    }
    if all_zeros {
        return;
    }

    let fit = match direction {
        TfcropDirection::Freq => options.frequency_fit,
        TfcropDirection::Time => options.time_fit,
    };
    let avg_fit = match fit {
        TfcropFit::Line => tfcrop_fit_piecewise_poly(&avg_dat, &mut avg_flag, 1, 1, true),
        TfcropFit::Poly => {
            tfcrop_fit_piecewise_poly(&avg_dat, &mut avg_flag, options.max_pieces, 4, true)
        }
    };

    if parallel_inner && n1 >= 64 {
        let flagged_rows: Vec<Vec<usize>> = (0..n1)
            .into_par_iter()
            .map_init(
                || (vec![0.0f32; n0], vec![false; n0]),
                |(normalized, flags), i1| {
                    normalized.fill(0.0);
                    for i0 in 0..n0 {
                        let (t, ki) = coords(i0, i1);
                        let flagged = is_flagged(t, ki, mod_flags);
                        flags[i0] = flagged;
                        if !flagged {
                            normalized[i0] = amps[t * n_sel_chan + ki] / avg_fit[i0];
                        }
                    }
                    let mut previous_sd = 0.0f32;
                    let mut sd = 0.0f32;
                    for _ in 0..5 {
                        sd = tfcrop_std_about_mean(normalized, flags, 1.0);
                        for i0 in 0..n0 {
                            if !flags[i0] && (normalized[i0] - 1.0).abs() > cutoff as f32 * sd {
                                flags[i0] = true;
                            }
                        }
                        if (previous_sd - sd).abs() < 0.1 {
                            break;
                        }
                        previous_sd = sd;
                    }
                    tfcrop_window_flags(normalized, None, flags, options, cutoff as f32 * sd);
                    flags
                        .iter()
                        .enumerate()
                        .filter_map(|(i0, &f)| {
                            if !f {
                                return None;
                            }
                            let (t, ki) = coords(i0, i1);
                            (!is_flagged(t, ki, mod_flags)).then_some(i0)
                        })
                        .collect()
                },
            )
            .collect();
        for (i1, hits) in flagged_rows.into_iter().enumerate() {
            for i0 in hits {
                let (t, ki) = coords(i0, i1);
                let k = selected_chans.map_or(ki, |ch| ch[ki]);
                mod_flags.set(t * row_stride + write_corr * n_chan + k);
            }
        }
        return;
    }

    let mut normalized = vec![0.0f32; n0];
    let mut flags = vec![false; n0];
    for i1 in 0..n1 {
        normalized.fill(0.0);
        for i0 in 0..n0 {
            let (t, ki) = coords(i0, i1);
            let flagged = is_flagged(t, ki, mod_flags);
            flags[i0] = flagged;
            if !flagged {
                normalized[i0] = amps[t * n_sel_chan + ki] / avg_fit[i0];
            }
        }
        let mut previous_sd = 0.0f32;
        let mut sd = 0.0f32;
        for _ in 0..5 {
            sd = tfcrop_std_about_mean(&normalized, &flags, 1.0);
            for i0 in 0..n0 {
                if !flags[i0] && (normalized[i0] - 1.0).abs() > cutoff as f32 * sd {
                    flags[i0] = true;
                }
            }
            if (previous_sd - sd).abs() < 0.1 {
                break;
            }
            previous_sd = sd;
        }
        tfcrop_window_flags(&normalized, None, &mut flags, options, cutoff as f32 * sd);
        for (i0, &flagged) in flags.iter().enumerate() {
            if !flagged {
                continue;
            }
            let (t, ki) = coords(i0, i1);
            let k = selected_chans.map_or(ki, |ch| ch[ki]);
            mod_flags.set(t * row_stride + write_corr * n_chan + k);
        }
    }
}

fn build_passes(
    ms: &MeasurementSet,
    cols: PackedVisColumns,
    timed: &[ClipTimedRow],
    channel_selections: Option<&BTreeMap<i32, ChannelSelection>>,
    correlations: Option<&TfcropCorrelations>,
    pass_budget_bytes: usize,
) -> Result<Option<Vec<Vec<TfcropGroupMeta>>>, FlaggingError> {
    let path = display_ms_path(ms);
    let ddid_to_spw = data_description_spw_map(ms)?;
    let mut ddid_shape = HashMap::<i32, (usize, usize)>::new();
    let mut flag_session = casa_tables::TileReadSession::new();
    let mut metas = Vec::new();
    for baseline in timed.chunk_by(|l, r| l.baseline_key() == r.baseline_key()) {
        let first = &baseline[0];
        let ddid = first.description();
        let spw = ddid_to_spw
            .get(&ddid)
            .copied()
            .ok_or_else(|| FlaggingError::MutateFlags {
                path: path.clone(),
                reason: format!("DATA_DESC_ID {ddid} has no SPW mapping"),
            })?;
        let (n_corr, n_chan) = match ddid_shape.get(&ddid) {
            Some(&s) => s,
            None => {
                let Some(buf) = PackedBlockBuffers::read(
                    ms.main_table(),
                    cols,
                    &[first.row],
                    &path,
                    &mut flag_session,
                )?
                else {
                    return Ok(None);
                };
                let v = buf.view();
                ddid_shape.insert(ddid, (v.n_corr, v.n_chan));
                (v.n_corr, v.n_chan)
            }
        };
        let (projections, metric, restrict_corrs) = match correlations {
            Some(sel) => {
                let projs = sel.for_description(ddid)?.to_vec();
                let restrict = sel
                    .restrict_extension
                    .then(|| sel.extension_planes(ddid).to_vec());
                (projs, Some(sel.metric), restrict)
            }
            None => (
                (0..n_corr).map(ClipProjection::Stored).collect(),
                None,
                None,
            ),
        };
        let selected_chans = resolve_spw_channels(spw, n_chan, channel_selections, &path)?;
        let n_sel_chan = selected_chans.as_ref().map_or(n_chan, Vec::len);
        let n_times = baseline.len();
        let amp_bytes = projections
            .len()
            .saturating_mul(n_times)
            .saturating_mul(n_sel_chan)
            .saturating_mul(4);
        let flag_bytes = n_times
            .saturating_mul(n_corr)
            .saturating_mul(n_chan)
            .saturating_mul(2)
            .div_ceil(8);
        let est_bytes = amp_bytes
            .saturating_add(flag_bytes)
            .saturating_add(n_times.saturating_mul(8));
        metas.push(TfcropGroupMeta {
            ddid,
            n_times,
            n_corr,
            n_chan,
            projections,
            metric,
            selected_chans,
            restrict_corrs,
            ms_rows: baseline.iter().map(|r| r.row).collect(),
            est_bytes,
        });
    }

    let mut passes: Vec<Vec<TfcropGroupMeta>> = Vec::new();
    let mut current: Vec<TfcropGroupMeta> = Vec::new();
    let mut used = 0usize;
    for meta in metas {
        if !current.is_empty() && used.saturating_add(meta.est_bytes) > pass_budget_bytes {
            passes.push(std::mem::take(&mut current));
            used = 0;
        }
        used = used.saturating_add(meta.est_bytes);
        current.push(meta);
    }
    if !current.is_empty() {
        passes.push(current);
    }
    Ok(Some(passes))
}

/// Attempt ascending-row packed tile-scan `tfcrop`.
/// Returns `Ok(None)` when the request is ineligible and the caller should fall back.
#[allow(clippy::too_many_arguments)]
pub(super) fn try_tfcrop_tile_scan(
    ms: &mut MeasurementSet,
    cols: PackedVisColumns,
    timed: &[ClipTimedRow],
    channel_selections: Option<&BTreeMap<i32, ChannelSelection>>,
    request: &FlagDataRequest,
    options: &TfcropOptions,
    correlations: Option<&TfcropCorrelations>,
    direct_persist: bool,
) -> Result<Option<ChangeSet>, FlaggingError> {
    try_tfcrop_tile_scan_impl(
        ms,
        cols,
        timed,
        channel_selections,
        request,
        options,
        correlations,
        TFCROP_PASS_BUDGET_BYTES,
        direct_persist,
    )
}

#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub(super) fn try_tfcrop_tile_scan_with_budget(
    ms: &mut MeasurementSet,
    cols: PackedVisColumns,
    timed: &[ClipTimedRow],
    channel_selections: Option<&BTreeMap<i32, ChannelSelection>>,
    request: &FlagDataRequest,
    options: &TfcropOptions,
    correlations: Option<&TfcropCorrelations>,
    pass_budget_bytes: usize,
) -> Result<Option<ChangeSet>, FlaggingError> {
    try_tfcrop_tile_scan_impl(
        ms,
        cols,
        timed,
        channel_selections,
        request,
        options,
        correlations,
        pass_budget_bytes,
        false,
    )
}

#[allow(clippy::too_many_arguments)]
pub(super) fn try_tfcrop_tile_scan_impl(
    ms: &mut MeasurementSet,
    cols: PackedVisColumns,
    timed: &[ClipTimedRow],
    channel_selections: Option<&BTreeMap<i32, ChannelSelection>>,
    request: &FlagDataRequest,
    options: &TfcropOptions,
    correlations: Option<&TfcropCorrelations>,
    pass_budget_bytes: usize,
    direct_persist: bool,
) -> Result<Option<ChangeSet>, FlaggingError> {
    if timed.is_empty() {
        return Ok(None);
    }
    let path = display_ms_path(ms);
    if !probe_packed_complex32(ms, cols, timed[0].row, &path)? {
        return Ok(None);
    }
    let Some(passes) = build_passes(
        ms,
        cols,
        timed,
        channel_selections,
        correlations,
        pass_budget_bytes,
    )?
    else {
        return Ok(None);
    };

    let mut total_samples = 0usize;
    let mut orig_flagged_samples = 0usize;
    let mut total_changed_samples = 0usize;
    let mut deferred_updates = Vec::new();
    for pass_metas in passes {
        request.check_cancelled()?;
        let mut events = Vec::new();
        let mut group_ddids = Vec::with_capacity(pass_metas.len());
        for (gid, meta) in pass_metas.iter().enumerate() {
            group_ddids.push(meta.ddid);
            for (time_slot, &ms_row) in meta.ms_rows.iter().enumerate() {
                events.push(ScanEvent {
                    ms_row,
                    group_id: gid,
                    time_slot,
                });
            }
        }
        events.sort_unstable_by_key(|ev| ev.ms_row);
        let block_rows = pass_metas
            .first()
            .map_or(super::tile_scan::TILE_SCAN_BLOCK_ROWS, |m| {
                adaptive_tile_scan_block_rows(m.n_corr, m.n_chan, cols.subtract.is_some())
            });
        let mut groups: Vec<TfcropGroupData> =
            pass_metas.into_iter().map(TfcropGroupData::new).collect();
        let mut buckets: Vec<Vec<(usize, usize)>> = vec![Vec::new(); groups.len()];
        let mut active_gids: Vec<usize> = Vec::new();
        let ok = visit_packed_blocks_sized(
            ms,
            cols,
            &events,
            &group_ddids,
            block_rows,
            request.cancellation.as_ref(),
            |mapped, block| {
                active_gids.clear();
                for &(row_slot, ev) in mapped {
                    let b = &mut buckets[ev.group_id];
                    if b.is_empty() {
                        active_gids.push(ev.group_id);
                    }
                    b.push((ev.time_slot, row_slot));
                }
                active_gids.sort_unstable();
                let mut tasks: Vec<(&mut TfcropGroupData, &mut Vec<(usize, usize)>)> =
                    Vec::with_capacity(active_gids.len());
                let mut g_rest = groups.as_mut_slice();
                let mut b_rest = buckets.as_mut_slice();
                let mut base = 0usize;
                for &gid in &active_gids {
                    let (_gs, gt) = g_rest.split_at_mut(gid - base);
                    let (g, ga) = gt.split_first_mut().expect("valid gid");
                    g_rest = ga;
                    let (_bs, bt) = b_rest.split_at_mut(gid - base);
                    let (b, ba) = bt.split_first_mut().expect("valid gid");
                    b_rest = ba;
                    base = gid + 1;
                    tasks.push((g, b));
                }
                tasks.into_par_iter().for_each(|(group, rows)| {
                    let mut row_flag_buf = Vec::new();
                    for &(time_slot, row_slot) in rows.iter() {
                        group.ingest_row(time_slot, row_slot, &block, &mut row_flag_buf);
                    }
                    rows.clear();
                });
                Ok(())
            },
        )?;
        if !ok {
            return Ok(None);
        }
        let parallel_inner = groups.len() < rayon::current_num_threads() * 2;
        groups
            .par_iter_mut()
            .for_each(|group| group.fit_and_extend(options, request, parallel_inner));

        let collected: Vec<(usize, usize, usize, Vec<CompactFlagUpdate>)> = groups
            .par_iter()
            .map(|group| {
                let mut local = Vec::new();
                let changed = group.collect_updates(&mut local);
                (
                    group.total_samples,
                    group.orig_flagged_samples,
                    changed,
                    local,
                )
            })
            .collect();
        for (samples, orig_flagged, changed, updates) in collected {
            total_samples += samples;
            orig_flagged_samples += orig_flagged;
            total_changed_samples += changed;
            deferred_updates.extend(updates);
        }
    }
    // Defer all table mutations until every read pass has finished so
    // `packed_2d_cells_uncached` never sees pending FLAG edits mid-scan.
    let mut total = write_compact_updates(
        ms,
        deferred_updates,
        total_changed_samples,
        false,
        direct_persist,
        request.cancellation.as_ref(),
    )?;
    total.summary = Some(FlagSummary {
        flagged_samples: orig_flagged_samples + total_changed_samples,
        total_samples,
    });
    Ok(Some(total))
}
