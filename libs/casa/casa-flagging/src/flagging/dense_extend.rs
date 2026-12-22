// SPDX-License-Identifier: LGPL-3.0-or-later
//! Dense rectangular flag-extension kernels shared by `extend`, `tfcrop`, and `rflag`.

use std::collections::{BTreeMap, BTreeSet};

use ndarray::ArrayD;
use rayon::prelude::*;

use super::autoflag_stream::pack_baseline_batches;
use super::clip_time::ClipTimedRow;
use super::extend::{grow, valid_request};
use super::rflag::extend_autoflag_grouped;
use super::tfcrop::extend_tfcrop_selected_channels;
use super::{
    ChangeSet, ChannelSelection, CorrelationSelection, FlagDataRequest, FlaggingError,
    MeasurementSet, Sample, SampleLoadOptions, data_description_spw_map, is_calibration_table,
    load_sample_flags, load_samples, sample_row_runs, stage_flag_mask, write_touched_flag_updates,
};

const EXTEND_BATCH_ROWS: usize = 16_384;

type ExtendTouched = (Vec<(usize, ArrayD<bool>)>, usize);

/// Batched, rayon-parallel implementation of `flagdata(mode='extend')`.
pub(super) fn apply_batched_extend(
    ms: &mut MeasurementSet,
    selected: &[usize],
    channels: Option<&BTreeMap<i32, ChannelSelection>>,
    correlations: Option<&CorrelationSelection>,
    request: &FlagDataRequest,
    path: &str,
    direct_persist: bool,
) -> Result<ChangeSet, FlaggingError> {
    let mut changed = ChangeSet::default();
    if !valid_request(request) {
        changed.agent_skipped = true;
        return Ok(changed);
    }
    if let Some(result) = super::extend_tile_scan::try_apply_extend_tile_scan(
        ms,
        selected,
        channels,
        correlations,
        request,
        path,
        direct_persist,
    )? {
        return Ok(result);
    }
    let calibration = is_calibration_table(ms);
    let ddid_to_spw = if calibration {
        BTreeMap::new()
    } else {
        data_description_spw_map(ms)?
    };
    let timed = super::clip_time::ordered_baseline_chunks(
        ms,
        selected,
        request.time_chunk,
        request.combinescans,
        path,
        request.cancellation.as_ref(),
    )?;
    let mut pending = BTreeMap::new();
    for batch in pack_baseline_batches(&timed, EXTEND_BATCH_ROWS) {
        request.check_cancelled()?;
        let rows = batch.iter().map(|row| row.row).collect::<Vec<_>>();
        let mut flag_cells =
            load_sample_flags(ms.main_table(), &rows, path, request.cancellation.as_ref())?;
        let baseline_ranges = baseline_slice_ranges(batch);
        let mut work = split_flag_work(batch, &mut flag_cells, &baseline_ranges);
        let part_results: Vec<Result<ExtendTouched, FlaggingError>> = work
            .par_iter_mut()
            .map(|(baseline, flags)| {
                process_extend_baseline(
                    baseline,
                    flags,
                    calibration,
                    &ddid_to_spw,
                    channels,
                    correlations,
                    request,
                    path,
                )
            })
            .collect();
        for res in part_results {
            let (touched, changed_samples) = res?;
            changed.changed_samples += changed_samples;
            for (row, flags) in touched {
                pending.insert(row, flags);
            }
        }
        let overlap_baselines: Vec<Vec<usize>> = baseline_ranges
            .iter()
            .filter_map(|&(start, end)| {
                let ddid = batch[start].description();
                let spw = if calibration {
                    ddid
                } else {
                    ddid_to_spw.get(&ddid).copied()?
                };
                let nchan = flag_cells[start].shape().get(1).copied().unwrap_or(0);
                has_overlapping_channels(channels, spw, nchan, request.casa_row_selection)
                    .then(|| batch[start..end].iter().map(|r| r.row).collect())
            })
            .collect();
        for overlap_rows in overlap_baselines {
            let mut loaded = load_samples(
                ms,
                &overlap_rows,
                channels,
                None,
                correlations,
                SampleLoadOptions {
                    retain_channel_overlaps: request.casa_row_selection,
                    cancellation: request.cancellation.as_ref(),
                    ..SampleLoadOptions::default()
                },
            )?;
            let grown = grow(&loaded.samples, request);
            let (touched, changed_samples) = stage_flag_mask(
                &loaded.samples,
                &grown,
                &mut loaded.flags_by_row,
                request.action.value(),
            );
            changed.changed_samples += changed_samples;
            loaded.flags_by_row.retain(|row, _| touched.contains(row));
            pending.append(&mut loaded.flags_by_row);
        }
    }
    let touched = pending.keys().copied().collect();
    write_touched_flag_updates(
        ms,
        pending,
        touched,
        |_| !request.casa_row_selection,
        &mut changed,
    )?;
    Ok(changed)
}

fn baseline_slice_ranges(batch: &[ClipTimedRow]) -> Vec<(usize, usize)> {
    let mut ranges = Vec::new();
    let mut offset = 0usize;
    for baseline in batch.chunk_by(|a, b| a.baseline_key() == b.baseline_key()) {
        ranges.push((offset, offset + baseline.len()));
        offset += baseline.len();
    }
    ranges
}

fn split_flag_work<'a>(
    batch: &'a [ClipTimedRow],
    mut flag_cells: &'a mut [ArrayD<bool>],
    ranges: &[(usize, usize)],
) -> Vec<(&'a [ClipTimedRow], &'a mut [ArrayD<bool>])> {
    let mut out = Vec::with_capacity(ranges.len());
    let mut prev_end = 0usize;
    for &(start, end) in ranges {
        let len = end - start;
        let (head, tail) = flag_cells.split_at_mut(len);
        flag_cells = tail;
        out.push((&batch[start..end], head));
        prev_end = end;
    }
    let _ = prev_end;
    out
}

pub(super) fn has_overlapping_channels(
    channels: Option<&BTreeMap<i32, ChannelSelection>>,
    spw: i32,
    nchan: usize,
    retain_overlaps: bool,
) -> bool {
    if !retain_overlaps {
        return false;
    }
    let Some(sel) = channels.and_then(|map| map.get(&spw)) else {
        return false;
    };
    let Ok(with_overlaps) = sel.indices_with_overlaps(nchan) else {
        return false;
    };
    let mut seen = BTreeSet::new();
    with_overlaps.into_iter().any(|c| !seen.insert(c))
}

#[allow(clippy::too_many_arguments)]
fn process_extend_baseline(
    baseline: &[ClipTimedRow],
    flags: &mut [ArrayD<bool>],
    calibration: bool,
    ddid_to_spw: &BTreeMap<i32, i32>,
    channels: Option<&BTreeMap<i32, ChannelSelection>>,
    correlations: Option<&CorrelationSelection>,
    request: &FlagDataRequest,
    path: &str,
) -> Result<ExtendTouched, FlaggingError> {
    let ddid = baseline[0].description();
    let spw = if calibration {
        ddid
    } else {
        ddid_to_spw
            .get(&ddid)
            .copied()
            .ok_or_else(|| FlaggingError::MutateFlags {
                path: path.to_string(),
                reason: format!("DATA_DESC_ID {ddid} has no SPW mapping"),
            })?
    };
    let first_shape = flags[0].shape();
    let n_corr = first_shape[0];
    let n_chan = first_shape[1];
    if has_overlapping_channels(channels, spw, n_chan, request.casa_row_selection) {
        return Ok((Vec::new(), 0));
    }
    let selected_chans: Vec<usize> = match channels.and_then(|map| map.get(&spw)) {
        Some(sel) => sel
            .indices(n_chan)
            .map_err(|source| FlaggingError::MutateFlags {
                path: path.to_string(),
                reason: format!("resolve SPW {spw} channels: {source}"),
            })?,
        None => (0..n_chan).collect(),
    };
    let selected_planes: Vec<usize> = match correlations {
        Some(sel) => sel
            .planes(ddid)
            .iter()
            .copied()
            .filter(|&c| c < n_corr)
            .collect(),
        None => (0..n_corr).collect(),
    };
    if selected_chans.is_empty() || selected_planes.is_empty() {
        return Ok((Vec::new(), 0));
    }
    if flags
        .iter()
        .all(|arr| arr.shape() == [n_corr, n_chan] && arr.as_slice().is_some())
    {
        return Ok(grow_dense_rect(
            baseline,
            flags,
            &selected_planes,
            &selected_chans,
            n_chan,
            request,
        ));
    }
    process_extend_heterogeneous(
        baseline,
        flags,
        spw,
        ddid,
        channels,
        correlations,
        request,
        path,
    )
}

fn grow_dense_rect(
    baseline: &[ClipTimedRow],
    flags: &mut [ArrayD<bool>],
    planes: &[usize],
    chans: &[usize],
    full_nchan: usize,
    request: &FlagDataRequest,
) -> (Vec<(usize, ArrayD<bool>)>, usize) {
    let nt = baseline.len();
    let sc = planes.len();
    let sk = chans.len();
    let total = nt * sc * sk;
    let mut orig = vec![false; total];
    let contiguous_planes =
        planes.len() == flags[0].shape()[0] && planes.iter().enumerate().all(|(i, &p)| i == p);
    let contiguous_chans =
        chans.len() == full_nchan && chans.iter().enumerate().all(|(i, &c)| i == c);
    if contiguous_planes && contiguous_chans {
        for (t, arr) in flags.iter().enumerate() {
            let src = arr.as_slice().expect("standard layout");
            orig[t * sc * sk..(t + 1) * sc * sk].copy_from_slice(src);
        }
    } else {
        for (t, arr) in flags.iter().enumerate() {
            let src = arr.as_slice().expect("standard layout");
            for (ci, &corr) in planes.iter().enumerate() {
                let row_slice = &src[corr * full_nchan..(corr + 1) * full_nchan];
                let dst = &mut orig[(t * sc + ci) * sk..(t * sc + ci + 1) * sk];
                for (ki, &ch) in chans.iter().enumerate() {
                    dst[ki] = row_slice[ch];
                }
            }
        }
    }

    let mut cur = orig.clone();
    let value = request.action.value();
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

    let mut touched = Vec::new();
    let mut changed_samples = 0usize;
    for (t, (meta, arr)) in baseline.iter().zip(flags.iter_mut()).enumerate() {
        let mut row_changed = false;
        let dst = arr.as_slice_mut().expect("standard layout");
        for (ci, &corr) in planes.iter().enumerate() {
            let row_slice = &mut dst[corr * full_nchan..(corr + 1) * full_nchan];
            let mask_slice = &cur[(t * sc + ci) * sk..(t * sc + ci + 1) * sk];
            for (ki, &ch) in chans.iter().enumerate() {
                if mask_slice[ki] && row_slice[ch] != value {
                    row_slice[ch] = value;
                    changed_samples += 1;
                    row_changed = true;
                }
            }
        }
        if row_changed {
            touched.push((meta.row, arr.clone()));
        }
    }
    (touched, changed_samples)
}

pub(super) fn apply_neighbor_growth(
    orig: &[bool],
    cur: &mut [bool],
    nt: usize,
    sc: usize,
    sk: usize,
    request: &FlagDataRequest,
) {
    let idx = |t: usize, c: usize, k: usize| (t * sc + c) * sk + k;
    for t in 0..nt {
        for c in 0..sc {
            for k in 0..sk {
                let pos = idx(t, c, k);
                if orig[pos] {
                    continue;
                }
                let near_time = request.flagneartime
                    && ((t > 0 && orig[idx(t - 1, c, k)])
                        || (t + 1 < nt && orig[idx(t + 1, c, k)]));
                let near_freq = request.flagnearfreq
                    && ((k > 0 && orig[idx(t, c, k - 1)])
                        || (k + 1 < sk && orig[idx(t, c, k + 1)]));
                let grow_around = if request.growaround {
                    let t0 = t.saturating_sub(1);
                    let t1 = (t + 1).min(nt - 1);
                    let k0 = k.saturating_sub(1);
                    let k1 = (k + 1).min(sk - 1);
                    let mut count = 0usize;
                    for tt in t0..=t1 {
                        for kk in k0..=k1 {
                            count += usize::from(orig[idx(tt, c, kk)]);
                        }
                    }
                    count > 4
                } else {
                    false
                };
                if near_time || near_freq || grow_around {
                    cur[pos] = true;
                }
            }
        }
    }
}

pub(super) fn apply_percentage_growth(
    cur: &mut [bool],
    nt: usize,
    sc: usize,
    sk: usize,
    request: &FlagDataRequest,
    value: bool,
) {
    let mut row_counts = vec![0usize; sc * nt];
    let mut chan_counts = vec![0usize; sc * sk];
    for t in 0..nt {
        for c in 0..sc {
            let row_slice = &cur[(t * sc + c) * sk..(t * sc + c + 1) * sk];
            let mut rsum = 0usize;
            for (k, &flagged) in row_slice.iter().enumerate() {
                let inc = usize::from(flagged);
                rsum += inc;
                chan_counts[c * sk + k] += inc;
            }
            row_counts[c * nt + t] = rsum;
        }
    }
    let reaches = |flagged: usize, total: usize, percent: f64| -> bool {
        percent > 0.0 && 100.0 * flagged as f64 / total as f64 >= percent
    };
    let row_hit: Vec<bool> = row_counts
        .iter()
        .map(|&f| reaches(f, sk, request.growfreq))
        .collect();
    let chan_hit: Vec<bool> = chan_counts
        .iter()
        .map(|&f| reaches(f, nt, request.growtime))
        .collect();
    for t in 0..nt {
        for c in 0..sc {
            let r_flag = row_hit[c * nt + t];
            let row_slice = &mut cur[(t * sc + c) * sk..(t * sc + c + 1) * sk];
            if r_flag {
                row_slice.fill(value);
            } else if request.growtime > 0.0 {
                let c_hits = &chan_hit[c * sk..(c + 1) * sk];
                for (cell, &hit) in row_slice.iter_mut().zip(c_hits) {
                    if hit {
                        *cell = value;
                    }
                }
            }
        }
    }
}

pub(super) fn apply_pol_extension(cur: &mut [bool], nt: usize, sc: usize, sk: usize, value: bool) {
    if sc <= 1 {
        return;
    }
    for t in 0..nt {
        let base = t * sc * sk;
        for k in 0..sk {
            let any = (0..sc).any(|c| cur[base + c * sk + k]);
            if any {
                for c in 0..sc {
                    cur[base + c * sk + k] = value;
                }
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn process_extend_heterogeneous(
    baseline: &[ClipTimedRow],
    flags: &mut [ArrayD<bool>],
    spw: i32,
    ddid: i32,
    channels: Option<&BTreeMap<i32, ChannelSelection>>,
    correlations: Option<&CorrelationSelection>,
    request: &FlagDataRequest,
    path: &str,
) -> Result<ExtendTouched, FlaggingError> {
    let mut samples = Vec::new();
    let mut flags_by_row = BTreeMap::new();
    let planes = correlations.map(|sel| sel.planes(ddid));
    for (meta, arr) in baseline.iter().zip(flags.iter()) {
        let nchan = arr.shape()[1];
        let chans = match channels.and_then(|map| map.get(&spw)) {
            Some(sel) => sel
                .indices(nchan)
                .map_err(|source| FlaggingError::MutateFlags {
                    path: path.to_string(),
                    reason: format!("resolve SPW {spw} channels: {source}"),
                })?,
            None => (0..nchan).collect(),
        };
        let row_meta = super::RowSampleMetadata {
            row: meta.row,
            field: meta.field(),
            spw,
            scan: meta.scan(),
            ant1: meta.antennas()[0],
            ant2: meta.antennas()[1],
        };
        super::push_flag_samples(arr, &chans, planes, row_meta, &mut samples);
        flags_by_row.insert(meta.row, arr.clone());
    }
    let grown = grow(&samples, request);
    let (touched, changed_samples) =
        stage_flag_mask(&samples, &grown, &mut flags_by_row, request.action.value());
    let out = touched
        .into_iter()
        .filter_map(|row| flags_by_row.remove(&row).map(|arr| (row, arr)))
        .collect();
    Ok((out, changed_samples))
}

/// Dense flag-extension for one baseline group in `tfcrop` / `rflag`.
///
/// `modified` is indexed by `sample.index - base_offset`. When `flags` is `Some`,
/// counts over all channels of each row's `FLAG` array (matching CASA's
/// selected-channel extension semantics).
pub(super) fn extend_autoflag_group_dense(
    group: &[Sample],
    flags: Option<&BTreeMap<usize, ArrayD<bool>>>,
    modified: &mut [bool],
    base_offset: usize,
) {
    if group.is_empty() {
        return;
    }
    if let Some(flags_map) = flags {
        if extend_autoflag_selected_channels_dense(group, flags_map, modified, base_offset) {
            return;
        }
        let mut local = modified.to_vec();
        if base_offset == 0 {
            extend_tfcrop_selected_channels(group, flags_map, modified);
        } else {
            let mut remapped = group.to_vec();
            for s in &mut remapped {
                s.index -= base_offset;
            }
            extend_tfcrop_selected_channels(&remapped, flags_map, &mut local);
            modified.copy_from_slice(&local);
        }
        return;
    }
    if extend_autoflag_rect(group, modified, base_offset) {
        return;
    }
    if base_offset == 0 {
        extend_autoflag_grouped([group], group, modified);
    } else {
        let mut remapped = group.to_vec();
        for s in &mut remapped {
            s.index -= base_offset;
        }
        extend_autoflag_grouped([remapped.as_slice()], &remapped, modified);
    }
}

fn extend_autoflag_selected_channels_dense(
    group: &[Sample],
    flags_map: &BTreeMap<usize, ArrayD<bool>>,
    modified: &mut [bool],
    base_offset: usize,
) -> bool {
    let row_runs = sample_row_runs(group);
    let nt = row_runs.len();
    let Some(first_flags) = flags_map.get(&row_runs[0][0].row) else {
        return false;
    };
    if first_flags.ndim() != 2 {
        return false;
    }
    let nc = first_flags.shape()[0];
    let nk = first_flags.shape()[1];
    if nc == 0 || nk == 0 {
        return true;
    }
    let mut all_arrays = Vec::with_capacity(nt);
    for run in &row_runs {
        let Some(arr) = flags_map.get(&run[0].row) else {
            return false;
        };
        if arr.shape() != [nc, nk] {
            return false;
        }
        let Some(slice) = arr.as_slice() else {
            return false;
        };
        all_arrays.push(slice);
    }

    let mut orig_or_mod = vec![false; nt * nc * nk];
    let mut row_counts = vec![0usize; nt * nc];
    let mut chan_counts = vec![0usize; nc * nk];
    for (t, (&arr, run)) in all_arrays.iter().zip(&row_runs).enumerate() {
        let base = t * nc * nk;
        orig_or_mod[base..base + nc * nk].copy_from_slice(arr);
        for s in *run {
            if s.corr < nc && s.chan < nk && modified[s.index - base_offset] {
                orig_or_mod[base + s.corr * nk + s.chan] = true;
            }
        }
        for c in 0..nc {
            let row_slice = &orig_or_mod[base + c * nk..base + (c + 1) * nk];
            let mut rsum = 0usize;
            for (k, &v) in row_slice.iter().enumerate() {
                let inc = usize::from(v);
                rsum += inc;
                chan_counts[c * nk + k] += inc;
            }
            row_counts[t * nc + c] = rsum;
        }
    }

    let row_hit: Vec<bool> = row_counts
        .iter()
        .map(|&f| 100.0 * f as f64 / nk as f64 >= 80.0)
        .collect();
    let chan_hit: Vec<bool> = chan_counts
        .iter()
        .map(|&f| 100.0 * f as f64 / nt as f64 >= 50.0)
        .collect();

    let mut pol_any = vec![false; nt * nk];
    for t in 0..nt {
        let p_base = t * nk;
        for c in 0..nc {
            if row_hit[t * nc + c] {
                pol_any[p_base..p_base + nk].fill(true);
                continue;
            }
            let c_hits = &chan_hit[c * nk..(c + 1) * nk];
            let o_slice = &orig_or_mod[(t * nc + c) * nk..(t * nc + c + 1) * nk];
            for k in 0..nk {
                if o_slice[k] || c_hits[k] {
                    pol_any[p_base + k] = true;
                }
            }
        }
    }
    for (t, run) in row_runs.iter().enumerate() {
        let p_base = t * nk;
        for s in *run {
            if s.chan < nk && pol_any[p_base + s.chan] {
                modified[s.index - base_offset] = true;
            }
        }
    }
    true
}

fn extend_autoflag_rect(group: &[Sample], modified: &mut [bool], base_offset: usize) -> bool {
    let row_runs = sample_row_runs(group);
    let nt = row_runs.len();
    let first_len = row_runs[0].len();
    if first_len == 0 || !row_runs.iter().all(|r| r.len() == first_len) {
        return false;
    }
    let first = row_runs[0];
    let nc = first.chunk_by(|a, b| a.corr == b.corr).count();
    let nk = first_len / nc;
    if nc == 0 || nk == 0 || nc * nk != first_len {
        return false;
    }
    for run in &row_runs {
        for c in 0..nc {
            let corr = first[c * nk].corr;
            for k in 0..nk {
                let s = &run[c * nk + k];
                if s.corr != corr || s.chan != first[k].chan {
                    return false;
                }
            }
        }
    }

    let mut row_counts = vec![0usize; nt * nc];
    let mut chan_counts = vec![0usize; nc * nk];
    for (t, run) in row_runs.iter().enumerate() {
        for c in 0..nc {
            let mut rsum = 0usize;
            for k in 0..nk {
                let s = &run[c * nk + k];
                let flagged = s.flag || modified[s.index - base_offset];
                if flagged {
                    rsum += 1;
                    chan_counts[c * nk + k] += 1;
                }
            }
            row_counts[t * nc + c] = rsum;
        }
    }
    let row_hit: Vec<bool> = row_counts
        .iter()
        .map(|&f| 100.0 * f as f64 / nk as f64 >= 80.0)
        .collect();
    let chan_hit: Vec<bool> = chan_counts
        .iter()
        .map(|&f| 100.0 * f as f64 / nt as f64 >= 50.0)
        .collect();

    let mut pol_any = vec![false; nt * nk];
    for (t, run) in row_runs.iter().enumerate() {
        let p_base = t * nk;
        for c in 0..nc {
            if row_hit[t * nc + c] {
                pol_any[p_base..p_base + nk].fill(true);
                continue;
            }
            let c_hits = &chan_hit[c * nk..(c + 1) * nk];
            for k in 0..nk {
                let s = &run[c * nk + k];
                if s.flag || modified[s.index - base_offset] || c_hits[k] {
                    pol_any[p_base + k] = true;
                }
            }
        }
    }
    for (t, run) in row_runs.iter().enumerate() {
        let p_base = t * nk;
        for c in 0..nc {
            for k in 0..nk {
                if pol_any[p_base + k] {
                    modified[run[c * nk + k].index - base_offset] = true;
                }
            }
        }
    }
    true
}
