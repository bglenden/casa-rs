// SPDX-License-Identifier: LGPL-3.0-or-later
//! Streaming boundary-bounded `flagdata(mode="extend")` over [`casa_observation`].

use std::collections::BTreeMap;

use super::FlaggingUpdate;
use casa_core::measures::MjdHighPrec;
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

/// Compact per-time slice for one selected integration across kept baselines.
struct TimeSlice {
    flags: Vec<bool>, // [kept_bl * sel_chan * sel_corr]
    valid: Vec<bool>, // false for padding / unselected
    chunk_id: usize,
}

impl TimeSlice {
    fn byte_len(&self) -> usize {
        self.flags.len().saturating_add(self.valid.len())
    }
}

pub(crate) fn run_extend(
    obs: &dyn Observation,
    selection: &ObservationSelection,
    request: &FlagDataRequest,
    plan: &FlaggingPlan,
    write_flags: bool,
    policy: FlaggingRunPolicy,
    session: Option<&FlaggingUpdate<'_>>,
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
        request.check_cancelled()?;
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
    if request.growtime <= 0.0 || request.growtime.is_nan() {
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

    let r = roles(selection);
    let eff_batch_bytes =
        super::streaming::effective_batch_bytes(obs, pid, &plan.data_group, r, policy.batch_bytes)?;
    let req = access_req(
        pid,
        &plan.data_group,
        r,
        eff_batch_bytes,
        entry.frequencies_hz.len(),
    );
    let mut chunk_counts: BTreeMap<(usize, usize), ExtendChunkCounts> = BTreeMap::new();
    let slice_bytes = n_bl.saturating_mul(n_ch).saturating_mul(n_p);
    tracker.set_masks("extend 3-time halo", slice_bytes.saturating_mul(6))?;

    let mut chunks = super::TimeChunkTracker::default();
    let mut trav = obs
        .bind_read(&req)
        .map_err(|e| map_obs_error("<obs>".as_ref(), e))?;
    let mut buf = BatchBuffers::default();
    let mut halo: [Option<TimeSlice>; 3] = [None, None, None];
    let grow_neighbors = request.action.value();
    while let Some(ev) = trav
        .next(&mut buf)
        .map_err(|e| map_obs_error("<obs>".as_ref(), e))?
    {
        request.check_cancelled()?;
        let ReadEvent::Batch(b) = ev else { continue };
        let scans = b.scan.expect("scan");
        let weights = b.group.weights.expect("weights");
        let flags = b.group.flags.expect("flags");
        let in_b = b.samples_per_time();
        tracker.set_payload(
            "extend payload",
            b.samples()
                .saturating_mul(entry.frequencies_hz.len())
                .saturating_mul(entry.correlations.len())
                .saturating_mul(5),
        )?;
        for t in 0..b.times() {
            let field = b.field[t];
            let scan = scans[t];
            let mjd_s = b.time.seconds_since(t, mjd0);
            if !super::rflag_growtime::is_time_selected(selection, cat, pid, field, scan, mjd_s) {
                continue;
            }
            let (cid, _) = chunks.advance(field, scan, mjd_s, request);
            let cur = extract_slice(
                cid,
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
            push_halo(&mut halo, cur);
            if halo[1].is_some() {
                accumulate_center_counts(
                    &halo,
                    request,
                    grow_neighbors,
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
        accumulate_center_counts(
            &halo,
            request,
            grow_neighbors,
            n_bl,
            n_ch,
            n_p,
            &mut chunk_counts,
            tracker,
        )?;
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
    session: Option<&FlaggingUpdate<'_>>,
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

    let r = roles(selection);
    let eff_batch_bytes =
        super::streaming::effective_batch_bytes(obs, pid, &plan.data_group, r, policy.batch_bytes)?;
    let req = access_req(
        pid,
        &plan.data_group,
        r,
        eff_batch_bytes,
        entry.frequencies_hz.len(),
    );
    let mut updater = if write_flags {
        session
            .map(|s| s.updater(&req))
            .transpose()
            .map_err(|e| map_obs_error("<obs>".as_ref(), e))?
    } else {
        None
    };

    let mut chunks = super::TimeChunkTracker::default();
    let mut prev_slice: Option<TimeSlice> = None;
    let mut cur_buf = BatchBuffers::default();
    let mut next_buf = BatchBuffers::default();
    let mut trav = obs
        .bind_read(&req)
        .map_err(|e| map_obs_error("<obs>".as_ref(), e))?;
    let mut patch_mask = Array3::<bool>::from_elem((0, 0, 0), false);
    let mut after_neighbor = Vec::new();
    let mut row_grown = Vec::new();
    let target_val = request.action.value();

    let Some(mut cur_slices) = read_next_selected_batch(
        &mut trav,
        &mut cur_buf,
        cat,
        pid,
        sel_chans,
        &corr_indices,
        kept_bls,
        selection,
        request,
        &mut chunks,
        mjd0,
    )?
    else {
        return finish_extend_partition(updater, chunk_counts, tracker);
    };

    loop {
        let next_slices = read_next_selected_batch(
            &mut trav,
            &mut next_buf,
            cat,
            pid,
            sel_chans,
            &corr_indices,
            kept_bls,
            selection,
            request,
            &mut chunks,
            mjd0,
        )?;
        let lookahead_slice = next_slices
            .as_ref()
            .and_then(|s| s.first())
            .map(|(_, sl)| sl);

        let b = cur_buf.batch().expect("valid current batch");
        let patch = process_and_patch_batch(
            &b,
            sel_chans,
            &corr_indices,
            kept_bls,
            request,
            chunk_counts,
            &mut prev_slice,
            std::mem::take(&mut cur_slices),
            lookahead_slice,
            &mut patch_mask,
            &mut after_neighbor,
            &mut row_grown,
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

        match next_slices {
            Some(slices) => {
                std::mem::swap(&mut cur_buf, &mut next_buf);
                cur_slices = slices;
            }
            None => break,
        }
    }

    finish_extend_partition(updater, chunk_counts, tracker)
}

fn finish_extend_partition(
    mut updater: Option<Box<dyn casa_observation::Updater + '_>>,
    chunk_counts: &mut BTreeMap<(usize, usize), ExtendChunkCounts>,
    tracker: &mut MemoryTracker,
) -> Result<(), FlaggingError> {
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

fn roles(selection: &ObservationSelection) -> Roles {
    Roles {
        values: false,
        flags: true,
        weights: true,
        uvw: selection.uv_intervals.is_some(),
        time_centroid: false,
        interval: false,
        exposure: false,
        scan: true,
    }
}

fn access_req(
    pid: PartitionId,
    data_group: &str,
    roles: Roles,
    batch_bytes: usize,
    n_ch: usize,
) -> AccessRequest {
    AccessRequest {
        partitions: vec![pid],
        data_group: data_group.to_string(),
        roles,
        channels: 0..n_ch,
        times: TimeSelection::All,
        fields: casa_observation::FieldSelection::All,
        weights: WeightRequest::Stored,
        correlations: CorrelationRequest::ALL,
        grouping: Grouping::None,
        batch_bytes,
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "extracts compact per-time extend state"
)]
fn extract_slice(
    chunk_id: usize,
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
    let n_bl = kept_bls.len();
    let n_ch = sel_chans.len();
    let n_p = corr_indices.len();
    let len = n_bl * n_ch * n_p;
    let mut out_fl = vec![false; len];
    let mut out_ok = vec![false; len];
    for (ob, &ib) in kept_bls.iter().enumerate() {
        let s = t * in_b + ib;
        let row_ok = super::rflag_growtime::row_selected_at(
            b,
            weights,
            s,
            pid,
            sel_chans,
            corr_indices,
            selection,
        );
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
        chunk_id,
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
    grow_neighbors: bool,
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
    if !grow_neighbors {
        return false;
    }
    let cid = cur.chunk_id;
    let slice_flag = |slice: Option<&TimeSlice>, tc: usize| -> bool {
        let Some(sl) = slice else { return false };
        if sl.chunk_id != cid {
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

#[expect(
    clippy::too_many_arguments,
    reason = "accumulates center slice Pass 1 chunk counts"
)]
fn accumulate_center_counts(
    halo: &[Option<TimeSlice>; 3],
    request: &FlagDataRequest,
    grow_neighbors: bool,
    n_bl: usize,
    n_ch: usize,
    n_p: usize,
    counts: &mut BTreeMap<(usize, usize), ExtendChunkCounts>,
    tracker: &mut MemoryTracker,
) -> Result<(), FlaggingError> {
    let cur = halo[1].as_ref().expect("center");
    let prev = halo[0].as_ref();
    let next = halo[2].as_ref();
    let cid = cur.chunk_id;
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
                let g = neighbor_grown_at(
                    prev,
                    cur,
                    next,
                    request,
                    grow_neighbors,
                    ob,
                    ci,
                    pi,
                    n_ch,
                    n_p,
                );
                let cidx = ci * n_p + pi;
                entry.total[cidx] += 1;
                entry.flagged[cidx] += usize::from(g);
            }
        }
    }
    let agg_bytes = counts.len().saturating_mul(
        n_ch.saturating_mul(n_p)
            .saturating_mul(16)
            .saturating_add(64),
    );
    tracker.set_aggregate("extend chunk counts", agg_bytes)?;
    Ok(())
}

#[expect(
    clippy::too_many_arguments,
    reason = "reads next batch with at least one selected integration"
)]
fn read_next_selected_batch(
    trav: &mut casa_observation::Traversal<'_>,
    buf: &mut BatchBuffers,
    cat: &Catalogue,
    pid: PartitionId,
    sel_chans: &[usize],
    corr_indices: &[usize],
    kept_bls: &[usize],
    selection: &ObservationSelection,
    request: &FlagDataRequest,
    chunks: &mut super::TimeChunkTracker,
    mjd0: MjdHighPrec,
) -> Result<Option<Vec<(usize, TimeSlice)>>, FlaggingError> {
    while let Some(ev) = trav
        .next(buf)
        .map_err(|e| map_obs_error("<obs>".as_ref(), e))?
    {
        request.check_cancelled()?;
        let ReadEvent::Batch(b) = ev else {
            continue;
        };
        let slices = extract_batch_slices(
            &b,
            cat,
            pid,
            sel_chans,
            corr_indices,
            kept_bls,
            selection,
            request,
            chunks,
            mjd0,
        );
        if !slices.is_empty() {
            return Ok(Some(slices));
        }
    }
    Ok(None)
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
    chunks: &mut super::TimeChunkTracker,
    mjd0: MjdHighPrec,
) -> Vec<(usize, TimeSlice)> {
    let in_b = b.samples_per_time();
    let scans = b.scan.expect("scan");
    let weights = b.group.weights.expect("weights");
    let flags = b.group.flags.expect("flags");
    let mut slices = Vec::new();
    for t in 0..b.times() {
        let mjd_s = b.time.seconds_since(t, mjd0);
        if !super::rflag_growtime::is_time_selected(
            selection, cat, pid, b.field[t], scans[t], mjd_s,
        ) {
            continue;
        }
        let (cid, _) = chunks.advance(b.field[t], scans[t], mjd_s, request);
        let sl = extract_slice(
            cid,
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
    mut slices: Vec<(usize, TimeSlice)>,
    lookahead_next: Option<&TimeSlice>,
    patch_mask: &mut Array3<bool>,
    after_neighbor: &mut Vec<bool>,
    row_grown: &mut Vec<bool>,
    target_val: bool,
    tracker: &mut MemoryTracker,
) -> Result<PatchOutcome, FlaggingError> {
    let shape = b.shape();
    let patch_len = shape[0].saturating_mul(shape[1]).saturating_mul(shape[2]);
    let halo_bytes: usize = slices
        .iter()
        .map(|(_, s)| s.byte_len())
        .sum::<usize>()
        .saturating_add(prev_slice.as_ref().map_or(0, TimeSlice::byte_len))
        .saturating_add(lookahead_next.map_or(0, TimeSlice::byte_len));
    tracker.set_payload("extend pass2 payload", patch_len.saturating_mul(5))?;
    tracker.set_masks("extend pass2 masks", patch_len.saturating_add(halo_bytes))?;
    if patch_mask.dim() != (shape[0], shape[1], shape[2]) {
        *patch_mask = Array3::from_elem((shape[0], shape[1], shape[2]), false);
    } else {
        patch_mask.fill(false);
    }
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
        let cid = cur.chunk_id;
        after_neighbor.clear();
        after_neighbor.resize(cur.flags.len(), false);
        for ob in 0..n_bl {
            for ci in 0..n_ch {
                for pi in 0..n_p {
                    let idx = (ob * n_ch + ci) * n_p + pi;
                    after_neighbor[idx] = neighbor_grown_at(
                        prev_ref, cur, next_ref, request, target_val, ob, ci, pi, n_ch, n_p,
                    );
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
            row_grown.clear();
            row_grown
                .extend_from_slice(&after_neighbor[(ob * n_ch * n_p)..((ob + 1) * n_ch * n_p)]);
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
    Ok(out)
}

#[cfg(test)]
mod tests {
    use casa_core::cancellation::Cancellation;
    use casa_ms::selection::MsSelection;
    use tempfile::tempdir;

    use super::super::rflag_growtime::test_util::{
        SyntheticRowSpec, build_synthetic_ms, read_flags_by_row,
    };
    use super::super::{FlaggingRunPolicy, run_observation_flagdata_with_policy};
    use crate::{FlagDataAction, FlagDataMode, FlagDataRequest, FlaggingError};

    #[test]
    fn extend_lookahead_survives_unselected_middle_batch() {
        // F1: t=0 (scan 1, unflagged), t=1 (scan 2, unselected!), t=2 (scan 1, ch=1 flagged).
        // With batch_bytes=1 (one time per batch) and scan="1", t=0 must still see t=2 via lookahead.
        let tmp = tempdir().unwrap();
        let rows = vec![
            SyntheticRowSpec::new(0, 1, 0, 1, 0.0, vec![false; 4]),
            SyntheticRowSpec::new(0, 1, 0, 2, 10.0, vec![false; 4]),
            SyntheticRowSpec::new(0, 1, 0, 1, 20.0, vec![false, true, false, false]),
        ];
        let tiny = build_synthetic_ms(tmp.path(), "ext_tiny.ms", 4, 1, &rows);
        let huge = build_synthetic_ms(tmp.path(), "ext_huge.ms", 4, 1, &rows);

        let req = FlagDataRequest {
            mode: FlagDataMode::Extend,
            selection: MsSelection {
                scan: Some("1".into()),
                ..MsSelection::new()
            },
            flagneartime: true,
            flagbackup: false,
            ..FlagDataRequest::default()
        };
        let r_tiny = run_observation_flagdata_with_policy(
            &tiny,
            &req,
            true,
            FlaggingRunPolicy {
                budget_bytes: 32 << 20,
                batch_bytes: 1,
            },
        )
        .unwrap();
        let r_huge = run_observation_flagdata_with_policy(
            &huge,
            &req,
            true,
            FlaggingRunPolicy {
                budget_bytes: 32 << 20,
                batch_bytes: 64 << 20,
            },
        )
        .unwrap();

        let fl_tiny = read_flags_by_row(&tiny);
        let fl_huge = read_flags_by_row(&huge);
        assert_eq!(fl_tiny, fl_huge);
        assert!(
            fl_tiny[0][1],
            "t=0 ch=1 must grow from t=2 across skipped batch"
        );
        assert!(
            !fl_tiny[1][1],
            "unselected scan 2 row must remain unflagged"
        );
        assert_eq!(r_tiny.report.changed_samples, 1);
        assert_eq!(r_huge.report.changed_samples, 1);
    }

    #[test]
    fn extend_unflag_does_not_run_neighbor_growth() {
        // F2: 1/4 channels flagged (25% < 50%) with flagnearfreq=true, growfreq=50, action=Unflag.
        // Without neighbor growth, 25% < 50% so ch=1 must stay flagged; buggy neighbor growth
        // inflated count to 3/4 (75%) and cleared ch=1.
        let tmp = tempdir().unwrap();
        let rows = vec![SyntheticRowSpec::new(
            0,
            1,
            0,
            1,
            0.0,
            vec![false, true, false, false],
        )];
        let ms = build_synthetic_ms(tmp.path(), "ext_unflag.ms", 4, 1, &rows);
        let req = FlagDataRequest {
            mode: FlagDataMode::Extend,
            action: FlagDataAction::Unflag,
            flagnearfreq: true,
            growfreq: 50.0,
            flagbackup: false,
            ..FlagDataRequest::default()
        };
        let rep =
            run_observation_flagdata_with_policy(&ms, &req, true, FlaggingRunPolicy::default())
                .unwrap();
        assert_eq!(rep.report.changed_samples, 0);
        assert_eq!(read_flags_by_row(&ms)[0], vec![false, true, false, false]);
    }

    #[test]
    fn extend_nan_growtime_skips_pass1_and_preserves_neighbor_growth() {
        // F3: growtime=NaN disables percentage growth while flagnearfreq still runs cleanly.
        let tmp = tempdir().unwrap();
        let rows = vec![
            SyntheticRowSpec::new(0, 1, 0, 1, 0.0, vec![false, true, false, false]),
            SyntheticRowSpec::new(0, 1, 0, 1, 10.0, vec![false; 4]),
        ];
        let ms = build_synthetic_ms(tmp.path(), "ext_nan.ms", 4, 1, &rows);
        let req = FlagDataRequest {
            mode: FlagDataMode::Extend,
            growtime: f64::NAN,
            flagnearfreq: true,
            flagbackup: false,
            ..FlagDataRequest::default()
        };
        let rep =
            run_observation_flagdata_with_policy(&ms, &req, true, FlaggingRunPolicy::default())
                .unwrap();
        assert_eq!(rep.peak_memory.aggregate_state_bytes, 0);
        assert_eq!(rep.report.changed_samples, 2);
        let fl = read_flags_by_row(&ms);
        assert_eq!(fl[0], vec![true, true, true, false]);
        assert_eq!(fl[1], vec![false; 4]);
    }

    #[test]
    fn extend_respects_cancellation() {
        // F5: pre-cancelled token aborts before mutating flags.
        let tmp = tempdir().unwrap();
        let rows = vec![SyntheticRowSpec::new(
            0,
            1,
            0,
            1,
            0.0,
            vec![false, true, false, false],
        )];
        let ms = build_synthetic_ms(tmp.path(), "ext_cancel.ms", 4, 1, &rows);
        let cancel = Cancellation::new();
        cancel.cancel();
        let req = FlagDataRequest {
            mode: FlagDataMode::Extend,
            flagnearfreq: true,
            flagbackup: false,
            cancellation: Some(cancel),
            ..FlagDataRequest::default()
        };
        let err =
            run_observation_flagdata_with_policy(&ms, &req, true, FlaggingRunPolicy::default())
                .expect_err("cancelled request must abort");
        assert!(matches!(err, FlaggingError::Interrupted));
        assert_eq!(read_flags_by_row(&ms)[0], vec![false, true, false, false]);
    }
}
