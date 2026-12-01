// SPDX-License-Identifier: LGPL-3.0-or-later
//! Streaming boundary-bounded `flagdata(mode="extend")` over [`casa_observation`].

use std::collections::BTreeMap;

use casa_core::measures::MjdHighPrec;
use casa_ms::observation_io::UpdateSession;
use casa_ms::observation_io::selection::ObservationSelection;
use casa_observation::{
    AccessRequest, BatchBuffers, Catalogue, CorrelationRequest, Grouping, Observation, PartitionId,
    PatchValues, ReadEvent, Roles, TimeSelection, WeightRequest,
};
use ndarray::{Array3, ArrayView3};

use crate::flagging::extend::valid_request;
use crate::{FlagDataMode, FlagDataReport, FlagDataRequest, FlaggingError};

use super::map_obs_error;
use super::memory::{FlaggingRunPolicy, MemoryTracker, ObservationFlagReport};
use super::plan::FlaggingPlan;

/// Per-baseline Pass-1 counts per `(selected_channel_idx, selected_corr_idx)` within a chunk.
#[derive(Clone, Default)]
struct ExtendChunkCounts {
    flagged: Vec<usize>,
    total: Vec<usize>,
}

/// Sliding 3-time halo slice (`prev`, `cur`, `next`) per baseline, reused in place.
struct TimeSlice {
    flags: Vec<bool>,              // [kept_bl * sel_chan * sel_corr]
    valid: Vec<bool>,              // false for padding / unselected
    batch_offsets: (usize, usize), // (first_t_in_chunk, chunk_key)
}

pub(crate) fn run_extend(
    obs: &dyn Observation,
    selection: &ObservationSelection,
    request: &FlagDataRequest,
    plan: &FlaggingPlan,
    write_flags: bool,
    policy: FlaggingRunPolicy,
    session: Option<&UpdateSession>,
) -> Result<ObservationFlagReport, FlaggingError> {
    if !valid_request(request) {
        let (peak_memory, peak_total_bytes) = MemoryTracker::new(policy.budget_bytes).peak();
        return Ok(ObservationFlagReport {
            report: FlagDataReport {
                mode: FlagDataMode::Extend,
                selected_rows: 0,
                changed_rows: 0,
                changed_samples: 0,
                flagged_samples: 0,
                total_samples: 0,
                backup_version: None,
                timedev: None,
                freqdev: None,
                rflag_report: None,
                summary: None,
            },
            plan: plan.clone(),
            peak_memory,
            peak_total_bytes,
        });
    }

    let mut tracker = MemoryTracker::new(policy.budget_bytes);
    let mjd0 = MjdHighPrec::new(0.0, 0.0);
    let mut selected_rows = 0usize;
    let mut changed_samples = 0usize;
    let mut changed_rows = 0usize;
    let mut flagged_samples = 0usize;
    let mut total_samples = 0usize;

    for (&pid, sel_chans) in &selection.channels_by_partition {
        let mut chunk_counts = collect_extend_chunk_counts(
            obs,
            selection,
            pid,
            sel_chans,
            request,
            plan,
            policy,
            mjd0,
            &mut tracker,
        )?;
        let mut totals = (
            &mut selected_rows,
            &mut changed_rows,
            &mut changed_samples,
            &mut flagged_samples,
            &mut total_samples,
        );
        patch_extend_partition(
            obs,
            selection,
            pid,
            sel_chans,
            request,
            plan,
            write_flags,
            policy,
            mjd0,
            session,
            &mut chunk_counts,
            &mut tracker,
            &mut totals,
        )?;
    }

    let (peak_memory, peak_total_bytes) = tracker.peak();
    Ok(ObservationFlagReport {
        report: FlagDataReport {
            mode: FlagDataMode::Extend,
            selected_rows,
            changed_rows,
            changed_samples,
            flagged_samples,
            total_samples,
            backup_version: None,
            timedev: None,
            freqdev: None,
            rflag_report: None,
            summary: None,
        },
        plan: plan.clone(),
        peak_memory,
        peak_total_bytes,
    })
}

#[expect(
    clippy::too_many_arguments,
    reason = "runs Pass 1 neighbor counts for one extend partition"
)]
fn collect_extend_chunk_counts(
    obs: &dyn Observation,
    selection: &ObservationSelection,
    pid: PartitionId,
    sel_chans: &[usize],
    request: &FlagDataRequest,
    plan: &FlaggingPlan,
    policy: FlaggingRunPolicy,
    mjd0: MjdHighPrec,
    tracker: &mut MemoryTracker,
) -> Result<BTreeMap<(usize, usize), ExtendChunkCounts>, FlaggingError> {
    if request.growtime <= 0.0 {
        return Ok(BTreeMap::new());
    }
    let cat = obs.catalogue();
    let entry = cat.partition(pid);
    let kept_bls = selection.baseline_indices(pid);
    let corr_indices: Vec<usize> = selection
        .correlation_indices(pid)
        .map(<[usize]>::to_vec)
        .unwrap_or_else(|| (0..entry.correlations.len()).collect());
    let n_bl = kept_bls.len();
    let n_ch = sel_chans.len();
    let n_p = corr_indices.len();

    let eff_batch_bytes =
        effective_batch_bytes(obs, pid, &plan.data_group, roles(), policy.batch_bytes)?;
    let req = access_req(
        pid,
        &plan.data_group,
        eff_batch_bytes,
        entry.frequencies_hz.len(),
    );
    let mut chunk_counts: BTreeMap<(usize, usize), ExtendChunkCounts> = BTreeMap::new();
    let slice_bytes = n_bl * n_ch * n_p;
    tracker.set_masks("extend 3-time halo", slice_bytes * 3 * 2)?;

    let mut chunks = super::TimeChunkTracker::default();
    let mut trav = obs
        .bind_read(&req)
        .map_err(|e| map_obs_error("<obs>".as_ref(), e))?;
    let mut buf = BatchBuffers::default();
    let mut halo: [Option<TimeSlice>; 3] = [None, None, None];
    let mut time_idx = 0usize;
    while let Some(ev) = trav
        .next(&mut buf)
        .map_err(|e| map_obs_error("<obs>".as_ref(), e))?
    {
        let ReadEvent::Batch(b) = ev else { continue };
        let scans = b.scan.expect("scan");
        let weights = b.group.weights.expect("weights");
        let flags = b.group.flags.expect("flags");
        let in_b = b.samples_per_time();
        tracker.set_payload(
            "extend payload",
            b.samples() * entry.frequencies_hz.len() * entry.correlations.len() * 5,
        )?;
        for t in 0..b.times() {
            let field = b.field[t];
            let scan = scans[t];
            let mjd_s = b.time.seconds_since(t, mjd0);
            if !selection.field_selected(field)
                || !selection.scan_selected(cat, scan)
                || !selection.scan_intent_selected(cat, pid, scan)
                || !selection.time_selected(mjd_s)
            {
                continue;
            }
            let (cid, _) = chunks.advance(field, scan, mjd_s, request);
            let cur = extract_slice(
                time_idx,
                cid,
                n_bl,
                sel_chans,
                &corr_indices,
                kept_bls,
                in_b,
                t,
                flags,
                weights,
                &b,
                pid,
                selection,
            );
            time_idx += 1;
            push_halo(&mut halo, cur);
            if halo[1].is_some() {
                accumulate_center_counts(
                    &halo,
                    request,
                    n_bl,
                    n_ch,
                    n_p,
                    &mut chunk_counts,
                    tracker,
                )?;
            }
        }
    }
    push_halo_end(&mut halo);
    if halo[1].is_some() {
        accumulate_center_counts(&halo, request, n_bl, n_ch, n_p, &mut chunk_counts, tracker)?;
    }
    Ok(chunk_counts)
}

#[expect(
    clippy::too_many_arguments,
    reason = "runs Pass 2 double-buffered extend patch writes for one partition"
)]
fn patch_extend_partition(
    obs: &dyn Observation,
    selection: &ObservationSelection,
    pid: PartitionId,
    sel_chans: &[usize],
    request: &FlagDataRequest,
    plan: &FlaggingPlan,
    write_flags: bool,
    policy: FlaggingRunPolicy,
    mjd0: MjdHighPrec,
    session: Option<&UpdateSession>,
    chunk_counts: &mut BTreeMap<(usize, usize), ExtendChunkCounts>,
    tracker: &mut MemoryTracker,
    totals: &mut (&mut usize, &mut usize, &mut usize, &mut usize, &mut usize),
) -> Result<(), FlaggingError> {
    let cat = obs.catalogue();
    let entry = cat.partition(pid);
    let kept_bls = selection.baseline_indices(pid);
    let corr_indices: Vec<usize> = selection
        .correlation_indices(pid)
        .map(<[usize]>::to_vec)
        .unwrap_or_else(|| (0..entry.correlations.len()).collect());

    let eff_batch_bytes =
        effective_batch_bytes(obs, pid, &plan.data_group, roles(), policy.batch_bytes)?;
    let req = access_req(
        pid,
        &plan.data_group,
        eff_batch_bytes,
        entry.frequencies_hz.len(),
    );
    let mut updater = if write_flags {
        session
            .map(|s| s.updater(&req, &[0]))
            .transpose()
            .map_err(|e| map_obs_error("<obs>".as_ref(), e))?
    } else {
        None
    };

    let mut chunks = super::TimeChunkTracker::default();
    let mut time_idx = 0usize;
    let mut prev_slice: Option<TimeSlice> = None;
    let mut cur_slice: Option<TimeSlice> = None;
    let mut cur_buf = BatchBuffers::default();
    let mut cur_slices: Vec<(usize, TimeSlice)> = Vec::new();
    let mut next_buf = BatchBuffers::default();
    let mut has_cur_batch = false;

    let mut trav = obs
        .bind_read(&req)
        .map_err(|e| map_obs_error("<obs>".as_ref(), e))?;
    let mut patch_mask = Array3::<bool>::from_elem((0, 0, 0), false);
    let target_val = request.action.value();

    loop {
        let next_ev = trav
            .next(&mut next_buf)
            .map_err(|e| map_obs_error("<obs>".as_ref(), e))?;
        let lookahead_slice = match &next_ev {
            Some(ReadEvent::Batch(nb)) => first_valid_slice(
                nb,
                cat,
                pid,
                sel_chans,
                &corr_indices,
                kept_bls,
                selection,
                request,
                time_idx,
                &mut chunks.clone(),
                mjd0,
            ),
            _ => None,
        };

        if has_cur_batch {
            let b = cur_buf.batch().expect("valid current batch");
            let patch = process_and_patch_batch(
                &b,
                sel_chans,
                &corr_indices,
                kept_bls,
                request,
                chunk_counts,
                &mut prev_slice,
                &mut cur_slice,
                std::mem::take(&mut cur_slices),
                lookahead_slice.as_ref(),
                &mut patch_mask,
                target_val,
                tracker,
            )?;
            *totals.0 += patch.selected_rows;
            *totals.1 += patch.changed_rows;
            *totals.2 += patch.changed_samples;
            *totals.3 += patch.flagged_samples;
            *totals.4 += patch.total_samples;
            if write_flags
                && patch.any_changed
                && let Some(up) = updater.as_deref_mut()
            {
                tracker.set_queued("extend updater window", patch_mask.len())?;
                let pv = if target_val {
                    PatchValues::Flags {
                        set: Some(patch_mask.view()),
                        clear: None,
                    }
                } else {
                    PatchValues::Flags {
                        set: None,
                        clear: Some(patch_mask.view()),
                    }
                };
                up.write(&b, &[pv])
                    .map_err(|e| map_obs_error("<obs>".as_ref(), e))?;
            }
            has_cur_batch = false;
        }

        match next_ev {
            Some(ReadEvent::Batch(_)) => {
                std::mem::swap(&mut cur_buf, &mut next_buf);
                let b = cur_buf.batch().expect("valid next batch");
                cur_slices = extract_batch_slices(
                    &b,
                    cat,
                    pid,
                    sel_chans,
                    &corr_indices,
                    kept_bls,
                    selection,
                    request,
                    &mut time_idx,
                    &mut chunks,
                    mjd0,
                );
                has_cur_batch = true;
            }
            Some(_) => continue,
            None => break,
        }
    }

    tracker.set_payload("extend payload released", 0)?;
    tracker.set_masks("extend masks released", 0)?;
    if let Some(up) = updater.take() {
        let rep = up
            .finish()
            .map_err(|e| map_obs_error("<obs>".as_ref(), e))?;
        tracker.set_queued("updater finish held bytes", rep.held_bytes)?;
    }
    chunk_counts.clear();
    tracker.release_partition_scratch()
}

fn roles() -> Roles {
    Roles {
        values: false,
        flags: true,
        weights: true,
        uvw: true,
        time_centroid: false,
        interval: false,
        exposure: false,
        scan: true,
    }
}

fn access_req(
    pid: PartitionId,
    data_group: &str,
    batch_bytes: usize,
    n_ch: usize,
) -> AccessRequest {
    AccessRequest {
        partitions: vec![pid],
        data_group: data_group.to_string(),
        roles: roles(),
        channels: 0..n_ch,
        times: TimeSelection::All,
        fields: casa_observation::FieldSelection::All,
        weights: WeightRequest::Stored,
        correlations: CorrelationRequest::ALL,
        grouping: Grouping::None,
        batch_bytes,
    }
}

fn effective_batch_bytes(
    obs: &dyn Observation,
    pid: PartitionId,
    group: &str,
    r: Roles,
    requested: usize,
) -> Result<usize, FlaggingError> {
    let n_ch = obs.catalogue().partition(pid).frequencies_hz.len();
    let probe = AccessRequest {
        partitions: vec![pid],
        data_group: group.to_string(),
        roles: r,
        channels: 0..n_ch,
        times: TimeSelection::All,
        fields: casa_observation::FieldSelection::All,
        weights: WeightRequest::Stored,
        correlations: CorrelationRequest::ALL,
        grouping: Grouping::None,
        batch_bytes: usize::MAX,
    };
    let est = obs
        .estimate(&probe)
        .map_err(|e| map_obs_error("<obs>".as_ref(), e))?;
    Ok(requested.max(est.partitions[0].held_bytes_per_time().max(1)))
}

#[expect(
    clippy::too_many_arguments,
    reason = "extracts compact per-time extend state"
)]
fn extract_slice(
    _time_idx: usize,
    chunk_id: usize,
    n_bl: usize,
    sel_chans: &[usize],
    corr_indices: &[usize],
    kept_bls: &[usize],
    in_b: usize,
    t: usize,
    flags: ArrayView3<'_, bool>,
    weights: ArrayView3<'_, f32>,
    b: &casa_observation::VisibilityBatch<'_>,
    pid: PartitionId,
    selection: &ObservationSelection,
) -> TimeSlice {
    let n_ch = sel_chans.len();
    let n_p = corr_indices.len();
    let len = n_bl * n_ch * n_p;
    let _ = len;
    let mut out_fl = vec![false; n_bl * n_ch * n_p];
    let mut out_ok = vec![false; n_bl * n_ch * n_p];
    for (ob, &ib) in kept_bls.iter().enumerate() {
        let s = t * in_b + ib;
        let row_ok = super::any_finite_weight(weights, s, sel_chans, corr_indices)
            && (selection.uv_intervals.is_none()
                || b.group.uvw.is_none_or(|uvw| {
                    let m = uvw.metres();
                    selection.uv_selected(pid, m[[s, 0]], m[[s, 1]])
                }));
        for (ci, &ch) in sel_chans.iter().enumerate() {
            for (pi, &corr) in corr_indices.iter().enumerate() {
                let idx = (ob * n_ch + ci) * n_p + pi;
                let w = weights[[s, ch, corr]];
                out_ok[idx] = row_ok && w.is_finite();
                out_fl[idx] = flags[[s, ch, corr]];
            }
        }
    }
    TimeSlice {
        flags: out_fl,
        valid: out_ok,
        batch_offsets: (0, chunk_id),
    }
}

fn push_halo(halo: &mut [Option<TimeSlice>; 3], next: TimeSlice) {
    halo[0] = halo[1].take();
    halo[1] = halo[2].take();
    halo[2] = Some(next);
}

fn push_halo_end(halo: &mut [Option<TimeSlice>; 3]) {
    halo[0] = halo[1].take();
    halo[1] = halo[2].take();
    halo[2] = None;
}

#[expect(
    clippy::too_many_arguments,
    reason = "evaluates 3x3 halo neighbor condition"
)]
fn neighbor_grown_at(
    prev: Option<&TimeSlice>,
    cur: &TimeSlice,
    next: Option<&TimeSlice>,
    request: &FlagDataRequest,
    ob: usize,
    ci: usize,
    pi: usize,
    n_ch: usize,
    n_p: usize,
) -> bool {
    let idx = (ob * n_ch + ci) * n_p + pi;
    if !cur.valid[idx] {
        return false;
    }
    if cur.flags[idx] {
        return true;
    }
    let cid = cur.batch_offsets.1;
    let slice_flag = |slice: Option<&TimeSlice>, tc: usize| -> bool {
        let Some(sl) = slice else { return false };
        if sl.batch_offsets.1 != cid {
            return false;
        }
        let k = (ob * n_ch + tc) * n_p + pi;
        sl.valid[k] && sl.flags[k]
    };
    let get = |dt: isize, dc: isize| -> bool {
        let Some(tc) = ci.checked_add_signed(dc) else {
            return false;
        };
        if tc >= n_ch {
            return false;
        }
        match dt {
            -1 => slice_flag(prev, tc),
            0 => slice_flag(Some(cur), tc),
            1 => slice_flag(next, tc),
            _ => false,
        }
    };
    (request.flagneartime && (get(-1, 0) || get(1, 0)))
        || (request.flagnearfreq && (get(0, -1) || get(0, 1)))
        || (request.growaround
            && (-1..=1)
                .flat_map(|dt| (-1..=1).map(move |dc| (dt, dc)))
                .filter(|&(dt, dc)| get(dt, dc))
                .count()
                > 4)
}

fn accumulate_center_counts(
    halo: &[Option<TimeSlice>; 3],
    request: &FlagDataRequest,
    n_bl: usize,
    n_ch: usize,
    n_p: usize,
    counts: &mut BTreeMap<(usize, usize), ExtendChunkCounts>,
    tracker: &mut MemoryTracker,
) -> Result<(), FlaggingError> {
    let cur = halo[1].as_ref().expect("center");
    let prev = halo[0].as_ref();
    let next = halo[2].as_ref();
    let cid = cur.batch_offsets.1;
    for ob in 0..n_bl {
        let entry = counts
            .entry((cid, ob))
            .or_insert_with(|| ExtendChunkCounts {
                flagged: vec![0; n_ch * n_p],
                total: vec![0; n_ch * n_p],
            });
        for ci in 0..n_ch {
            for pi in 0..n_p {
                let idx = (ob * n_ch + ci) * n_p + pi;
                if !cur.valid[idx] {
                    continue;
                }
                let g = neighbor_grown_at(prev, cur, next, request, ob, ci, pi, n_ch, n_p);
                let cidx = ci * n_p + pi;
                entry.total[cidx] += 1;
                entry.flagged[cidx] += usize::from(g);
            }
        }
    }
    let agg_bytes = counts.len() * (n_ch * n_p * 16 + 64);
    tracker.set_aggregate("extend chunk counts", agg_bytes)?;
    Ok(())
}

#[expect(
    clippy::too_many_arguments,
    reason = "extracts lookahead first valid time slice for batch lookahead"
)]
fn first_valid_slice(
    b: &casa_observation::VisibilityBatch<'_>,
    cat: &Catalogue,
    pid: PartitionId,
    sel_chans: &[usize],
    corr_indices: &[usize],
    kept_bls: &[usize],
    selection: &ObservationSelection,
    request: &FlagDataRequest,
    time_idx: usize,
    chunks: &mut super::TimeChunkTracker,
    mjd0: MjdHighPrec,
) -> Option<TimeSlice> {
    let scans = b.scan.expect("scan");
    let weights = b.group.weights.expect("weights");
    let flags = b.group.flags.expect("flags");
    let in_b = b.samples_per_time();
    for t in 0..b.times() {
        let mjd_s = b.time.seconds_since(t, mjd0);
        if !selection.field_selected(b.field[t])
            || !selection.scan_selected(cat, scans[t])
            || !selection.scan_intent_selected(cat, pid, scans[t])
            || !selection.time_selected(mjd_s)
        {
            continue;
        }
        let (cid, _) = chunks.advance(b.field[t], scans[t], mjd_s, request);
        let sl = extract_slice(
            time_idx,
            cid,
            kept_bls.len(),
            sel_chans,
            corr_indices,
            kept_bls,
            in_b,
            t,
            flags,
            weights,
            b,
            pid,
            selection,
        );
        return Some(sl);
    }
    None
}

#[expect(
    clippy::too_many_arguments,
    reason = "pre-extracts Pass 2 batch slices so lookahead sees updated chunk state"
)]
fn extract_batch_slices(
    b: &casa_observation::VisibilityBatch<'_>,
    cat: &Catalogue,
    pid: PartitionId,
    sel_chans: &[usize],
    corr_indices: &[usize],
    kept_bls: &[usize],
    selection: &ObservationSelection,
    request: &FlagDataRequest,
    time_idx: &mut usize,
    chunks: &mut super::TimeChunkTracker,
    mjd0: MjdHighPrec,
) -> Vec<(usize, TimeSlice)> {
    let n_bl = kept_bls.len();
    let in_b = b.samples_per_time();
    let scans = b.scan.expect("scan");
    let weights = b.group.weights.expect("weights");
    let flags = b.group.flags.expect("flags");
    let mut slices = Vec::new();
    for t in 0..b.times() {
        let mjd_s = b.time.seconds_since(t, mjd0);
        if !selection.field_selected(b.field[t])
            || !selection.scan_selected(cat, scans[t])
            || !selection.scan_intent_selected(cat, pid, scans[t])
            || !selection.time_selected(mjd_s)
        {
            continue;
        }
        let (cid, _) = chunks.advance(b.field[t], scans[t], mjd_s, request);
        let sl = extract_slice(
            *time_idx,
            cid,
            n_bl,
            sel_chans,
            corr_indices,
            kept_bls,
            in_b,
            t,
            flags,
            weights,
            b,
            pid,
            selection,
        );
        *time_idx += 1;
        slices.push((t, sl));
    }
    slices
}

pub(crate) struct PatchOutcome {
    pub(crate) any_changed: bool,
    pub(crate) selected_rows: usize,
    pub(crate) changed_rows: usize,
    pub(crate) changed_samples: usize,
    pub(crate) flagged_samples: usize,
    pub(crate) total_samples: usize,
}

#[expect(
    clippy::too_many_arguments,
    reason = "computes Pass 2 extend patch over one batch"
)]
fn process_and_patch_batch(
    b: &casa_observation::VisibilityBatch<'_>,
    sel_chans: &[usize],
    corr_indices: &[usize],
    kept_bls: &[usize],
    request: &FlagDataRequest,
    chunk_counts: &BTreeMap<(usize, usize), ExtendChunkCounts>,
    prev_slice: &mut Option<TimeSlice>,
    cur_slice: &mut Option<TimeSlice>,
    mut slices: Vec<(usize, TimeSlice)>,
    lookahead_next: Option<&TimeSlice>,
    patch_mask: &mut Array3<bool>,
    target_val: bool,
    tracker: &mut MemoryTracker,
) -> Result<PatchOutcome, FlaggingError> {
    let shape = b.shape();
    if patch_mask.dim() != (shape[0], shape[1], shape[2]) {
        *patch_mask = Array3::from_elem((shape[0], shape[1], shape[2]), false);
    } else {
        patch_mask.fill(false);
    }
    tracker.set_payload("extend pass2 payload", shape[0] * shape[1] * shape[2] * 5)?;
    let n_bl = kept_bls.len();
    let n_ch = sel_chans.len();
    let n_p = corr_indices.len();
    let in_b = b.samples_per_time();
    let flags = b.group.flags.expect("flags");

    let mut out = PatchOutcome {
        any_changed: false,
        selected_rows: 0,
        changed_rows: 0,
        changed_samples: 0,
        flagged_samples: 0,
        total_samples: 0,
    };

    for i in 0..slices.len() {
        let next_ref = slices.get(i + 1).map(|(_, s)| s).or(lookahead_next);
        let prev_ref = if i == 0 {
            prev_slice.as_ref()
        } else {
            Some(&slices[i - 1].1)
        };
        let (t, ref cur) = slices[i];
        let cid = cur.batch_offsets.1;
        let mut after_neighbor = vec![false; cur.flags.len()];
        for ob in 0..n_bl {
            for ci in 0..n_ch {
                for pi in 0..n_p {
                    let idx = (ob * n_ch + ci) * n_p + pi;
                    after_neighbor[idx] =
                        neighbor_grown_at(prev_ref, cur, next_ref, request, ob, ci, pi, n_ch, n_p);
                }
            }
        }
        // Apply growfreq & growtime + extendpols
        for (ob, &ib) in kept_bls.iter().enumerate() {
            let s = t * in_b + ib;
            let base_ok =
                (0..n_ch).any(|ci| (0..n_p).any(|pi| cur.valid[(ob * n_ch + ci) * n_p + pi]));
            if !base_ok {
                continue;
            }
            out.selected_rows += 1;
            let cc = chunk_counts.get(&(cid, ob));
            let mut row_grown = after_neighbor[(ob * n_ch * n_p)..((ob + 1) * n_ch * n_p)].to_vec();
            if request.growfreq > 0.0 || request.growtime > 0.0 {
                for pi in 0..n_p {
                    let (mut fl_cnt, mut tot_cnt) = (0usize, 0usize);
                    for ci in 0..n_ch {
                        let idx = (ob * n_ch + ci) * n_p + pi;
                        if cur.valid[idx] {
                            tot_cnt += 1;
                            fl_cnt += usize::from(after_neighbor[idx]);
                        }
                    }
                    let freq_trigger = request.growfreq > 0.0
                        && tot_cnt > 0
                        && 100.0 * fl_cnt as f64 / tot_cnt as f64 >= request.growfreq;
                    for ci in 0..n_ch {
                        let time_trigger = request.growtime > 0.0
                            && cc.is_some_and(|c| {
                                let ttot = c.total[ci * n_p + pi];
                                ttot > 0
                                    && 100.0 * c.flagged[ci * n_p + pi] as f64 / ttot as f64
                                        >= request.growtime
                            });
                        if (freq_trigger || time_trigger) && cur.valid[(ob * n_ch + ci) * n_p + pi]
                        {
                            row_grown[ci * n_p + pi] = target_val;
                        }
                    }
                }
            }
            if request.extendpols {
                for ci in 0..n_ch {
                    let any_fl = (0..n_p).any(|pi| {
                        cur.valid[(ob * n_ch + ci) * n_p + pi] && row_grown[ci * n_p + pi]
                    });
                    if any_fl {
                        for pi in 0..n_p {
                            if cur.valid[(ob * n_ch + ci) * n_p + pi] {
                                row_grown[ci * n_p + pi] = target_val;
                            }
                        }
                    }
                }
            }
            let mut row_changed = false;
            for (ci, &ch) in sel_chans.iter().enumerate() {
                for (pi, &corr) in corr_indices.iter().enumerate() {
                    if !cur.valid[(ob * n_ch + ci) * n_p + pi] {
                        continue;
                    }
                    let cur_fl = flags[[s, ch, corr]];
                    let new_fl = row_grown[ci * n_p + pi];
                    out.total_samples += 1;
                    if new_fl != cur_fl && new_fl == target_val {
                        patch_mask[[s, ch, corr]] = true;
                        out.changed_samples += 1;
                        out.any_changed = true;
                        row_changed = true;
                    }
                    out.flagged_samples +=
                        usize::from(if new_fl == target_val { new_fl } else { cur_fl });
                }
            }
            if row_changed {
                out.changed_rows += 1;
            }
        }
    }
    if let Some((_, last)) = slices.pop() {
        *prev_slice = Some(last);
    }
    let _ = cur_slice;
    Ok(out)
}
