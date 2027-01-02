// SPDX-License-Identifier: LGPL-3.0-or-later
//! Streaming two-pass, sliding-halo, fragment-invariant `flagdata(mode="rflag")` over [`casa_observation`].

use std::collections::{BTreeMap, VecDeque};

use super::FlaggingUpdate;
use casa_core::measures::MjdHighPrec;
use casa_ms::observation_io::selection::ObservationSelection;
use casa_observation::{
    AccessRequest, BatchBuffers, FieldId, Observation, PartitionId, ReadEvent, Roles, Traversal,
    Updater, VisibilityBatch,
};
use ndarray::ArrayView3;
use num_complex::Complex32;

use crate::flagging::rflag::{ChannelHistogram, rflag_time_window_at};
use crate::flagging::tfcrop::{median, median_in_place};
use crate::{
    FlagDataColumn, FlagDataMode, FlagDataReport, FlagDataRequest, FlaggingError,
    RFlagThresholdReport,
};

use super::memory::{FlaggingRunPolicy, MemoryTracker, ObservationFlagReport};
use super::plan::FlaggingPlan;
use super::rflag_growtime::{
    GrowtimeTracker, Pass2Totals, apply_rflag_growtime_pass, check_matrix_scale_for_key,
    complement_indices, is_time_selected, needs_matrix_scale_check, rflag_access_req, rflag_roles,
    row_selected_at, validate_matrix_scales_preflight, validate_rflag_columns,
};
use super::{
    PendingBatchPatch, TimeChunkTracker, flush_completed_batches, map_obs_error, sync_model_batch,
    update_pending_queued,
};

type Key = (i32, i32); // (field_id, spw_id)
type ChunkKey = (usize, i32, i32); // (chunk_id, field_id, spw_id)

/// Per-baseline, per-integration slice held inside that baseline's sliding halo.
struct BaselineRFlagSlice {
    batch_ord: usize,
    sample_base_t: usize,
    t_in_chunk: usize,
    in_b: usize,
    chunk_id: usize,
    field_id: FieldId,
    /// `[ci * n_p + pi]`; raw complex visibility (or `(w, 0)`) when `valid`, else `0`.
    vals: Vec<Complex32>,
    /// `[ci * n_p + pi]`; true stored flag for valid cells (`!valid || orig_flag`).
    flags: Vec<bool>,
    /// `[ci * n_p + pi]`; finite weight (`w.is_finite()`).
    valid: Vec<bool>,
    /// `[ci * n_p + pi]`; newly flagged by Pass 2 (empty in Pass 1).
    out_flags: Vec<bool>,
    /// `[pi]` -> `(flagged, total)` across unselected channels (empty if unsubsetted).
    unsel_chan_counts: Vec<(u32, u32)>,
    /// `[ci]` -> true if any unselected correlation is flagged or hit 80% growfreq.
    unsel_pol_flagged: Vec<bool>,
    /// `[ci * n_unsel_p + upi]` -> `(valid, flagged)` for unselected pol growtime tracking.
    unsel_pol_cells: Vec<(bool, bool)>,
}

impl BaselineRFlagSlice {
    fn byte_len(&self) -> usize {
        self.vals
            .len()
            .saturating_mul(8)
            .saturating_add(self.flags.len())
            .saturating_add(self.valid.len())
            .saturating_add(self.out_flags.len())
            .saturating_add(self.unsel_chan_counts.len().saturating_mul(8))
            .saturating_add(self.unsel_pol_flagged.len())
            .saturating_add(self.unsel_pol_cells.len().saturating_mul(2))
    }
}

struct RflagRunCtx<'a> {
    obs: &'a dyn Observation,
    selection: &'a ObservationSelection,
    request: &'a FlagDataRequest,
    plan: &'a FlaggingPlan,
    policy: FlaggingRunPolicy,
    window_size: usize,
    active: bool,
    do_extend: bool,
    casa_arith: bool,
    mjd0: MjdHighPrec,
}

struct RflagPartitionCtx<'a> {
    pid: PartitionId,
    spw_id: i32,
    sel_chans: &'a [usize],
    kept_bls: &'a [usize],
    corr_indices: Vec<usize>,
    unsel_chans: Vec<usize>,
    unsel_corrs: Vec<usize>,
    n_ch_full: usize,
    n_corr_full: usize,
    eff_batch: usize,
    roles: Roles,
    needs_model: bool,
}

#[expect(
    clippy::too_many_arguments,
    reason = "dispatches SPW-scoped RFlag execution across partitions"
)]
pub(crate) fn run_rflag(
    obs: &dyn Observation,
    selection: &ObservationSelection,
    spw_ids: &BTreeMap<PartitionId, i32>,
    request: &FlagDataRequest,
    plan: &FlaggingPlan,
    write_flags: bool,
    policy: FlaggingRunPolicy,
    session: Option<&FlaggingUpdate<'_>>,
) -> Result<ObservationFlagReport, FlaggingError> {
    let mut tracker = MemoryTracker::new(policy.budget_bytes);
    validate_rflag_columns(obs, selection, request, plan)?;

    let active = request.rflag_window.is_some();
    let do_extend = request.extendflags && request.extension_enabled;
    if !active && !do_extend {
        return Ok(finish_report(empty_rflag_report(None), plan, &tracker));
    }
    if !active && !write_flags {
        let rep = build_calculate_report(request, &BTreeMap::new(), &BTreeMap::new(), false);
        return Ok(finish_report(rep, plan, &tracker));
    }

    let run = RflagRunCtx {
        obs,
        selection,
        request,
        plan,
        policy,
        window_size: match request.rflag_window {
            Some(w) if w > 1 => 2 * ((w - 1) / 2) + 1,
            _ => 1,
        },
        active,
        do_extend,
        casa_arith: request.casa_row_selection,
        mjd0: MjdHighPrec::new(0.0, 0.0),
    };

    let mut pids_by_spw: BTreeMap<i32, Vec<PartitionId>> = BTreeMap::new();
    for &pid in selection.channels_by_partition.keys() {
        pids_by_spw.entry(spw_ids[&pid]).or_default().push(pid);
    }
    if write_flags && run.casa_arith && run.active && needs_matrix_scale_check(request) {
        validate_matrix_scales_preflight(
            obs,
            selection,
            &pids_by_spw,
            request,
            plan,
            policy,
            run.mjd0,
        )?;
    }

    let mut unscaled_timedev = BTreeMap::new();
    let mut unscaled_freqdev = BTreeMap::new();
    let (mut selected_rows, mut changed_rows, mut changed_samples) = (0, 0, 0);
    let (mut flagged_samples, mut total_samples) = (0, 0);

    for (&spw_id, pids) in &pids_by_spw {
        request.check_cancelled()?;
        if !write_flags {
            let mut time_hists = BTreeMap::new();
            let mut freq_hists = BTreeMap::new();
            let mut active_keys = BTreeMap::new();
            for &pid in pids {
                let ctx = prepare_partition_ctx(&run, pid, spw_id)?;
                run_rflag_pass1_partition(
                    &run,
                    &ctx,
                    &mut time_hists,
                    &mut freq_hists,
                    &mut active_keys,
                    None,
                    &mut tracker,
                )?;
            }
            for &key in active_keys.keys() {
                let (th_t, th_f, _, _) =
                    threshold_pair_for_key(key, request, &time_hists, &freq_hists, run.casa_arith);
                unscaled_timedev.insert(key, th_t);
                unscaled_freqdev.insert(key, th_f);
            }
            tracker.set_aggregate("rflag histograms", 0)?;
            continue;
        }

        for &pid in pids {
            let ctx = prepare_partition_ctx(&run, pid, spw_id)?;
            let mut chunk_thresholds = ChunkThresholdMaps::default();
            if run.active {
                let mut time_hists = BTreeMap::new();
                let mut freq_hists = BTreeMap::new();
                let mut active_keys = BTreeMap::new();
                run_rflag_pass1_partition(
                    &run,
                    &ctx,
                    &mut time_hists,
                    &mut freq_hists,
                    &mut active_keys,
                    Some(&mut chunk_thresholds),
                    &mut tracker,
                )?;
            }
            let mut totals = Pass2Totals {
                selected_rows: &mut selected_rows,
                changed_rows: &mut changed_rows,
                changed_samples: &mut changed_samples,
                flagged_samples: &mut flagged_samples,
                total_samples: &mut total_samples,
            };
            run_rflag_pass2_partition(
                &run,
                &ctx,
                &chunk_thresholds,
                session,
                &mut tracker,
                &mut totals,
            )?;
            tracker.set_aggregate("rflag histograms", 0)?;
        }
    }

    let report = if !write_flags {
        build_calculate_report(request, &unscaled_timedev, &unscaled_freqdev, active)
    } else {
        FlagDataReport {
            selected_rows,
            changed_rows,
            changed_samples,
            flagged_samples,
            total_samples,
            ..empty_rflag_report(None)
        }
    };
    Ok(finish_report(report, plan, &tracker))
}

fn finish_report(
    report: FlagDataReport,
    plan: &FlaggingPlan,
    tracker: &MemoryTracker,
) -> ObservationFlagReport {
    let (peak_memory, peak_total_bytes) = tracker.peak();
    ObservationFlagReport {
        report,
        plan: plan.clone(),
        peak_memory,
        peak_total_bytes,
    }
}

fn empty_rflag_report(rflag_report: Option<RFlagThresholdReport>) -> FlagDataReport {
    FlagDataReport {
        mode: FlagDataMode::Rflag,
        selected_rows: 0,
        changed_rows: 0,
        changed_samples: 0,
        flagged_samples: 0,
        total_samples: 0,
        backup_version: None,
        timedev: None,
        freqdev: None,
        rflag_report,
        summary: None,
    }
}

fn prepare_partition_ctx<'a>(
    run: &RflagRunCtx<'a>,
    pid: PartitionId,
    spw_id: i32,
) -> Result<RflagPartitionCtx<'a>, FlaggingError> {
    let entry = run.obs.catalogue().partition(pid);
    let sel_chans = run.selection.channels_by_partition[&pid].as_slice();
    let kept_bls = run.selection.baseline_indices(pid);
    let corr_indices: Vec<usize> = run
        .selection
        .correlation_indices(pid)
        .map(<[usize]>::to_vec)
        .unwrap_or_else(|| (0..entry.correlations.len()).collect());
    let track_unsel = run.casa_arith && run.do_extend;
    let unsel_chans = if track_unsel && sel_chans.len() < entry.frequencies_hz.len() {
        complement_indices(entry.frequencies_hz.len(), sel_chans)
    } else {
        Vec::new()
    };
    let unsel_corrs = if track_unsel && corr_indices.len() < entry.correlations.len() {
        complement_indices(entry.correlations.len(), &corr_indices)
    } else {
        Vec::new()
    };
    let roles = rflag_roles(run.request, run.selection, run.active);
    let eff_batch = super::streaming::effective_batch_bytes(
        run.obs,
        pid,
        &run.plan.data_group,
        roles,
        run.policy.batch_bytes,
    )?;
    let needs_model = run.active
        && matches!(
            run.request.data_column,
            FlagDataColumn::Residual | FlagDataColumn::ResidualData
        );
    Ok(RflagPartitionCtx {
        pid,
        spw_id,
        sel_chans,
        kept_bls,
        corr_indices,
        unsel_chans,
        unsel_corrs,
        n_ch_full: entry.frequencies_hz.len(),
        n_corr_full: entry.correlations.len(),
        eff_batch,
        roles,
        needs_model,
    })
}

fn bind_rflag_traversals<'o>(
    obs: &'o dyn Observation,
    req: &AccessRequest,
    needs_model: bool,
) -> Result<(Traversal<'o>, Option<Traversal<'o>>), FlaggingError> {
    let model_trav = if needs_model {
        let m_req = AccessRequest {
            data_group: "model".to_string(),
            ..req.clone()
        };
        Some(
            obs.bind_read(&m_req)
                .map_err(|e| map_obs_error("<obs>".as_ref(), e))?,
        )
    } else {
        None
    };
    let trav = obs
        .bind_read(req)
        .map_err(|e| map_obs_error("<obs>".as_ref(), e))?;
    Ok((trav, model_trav))
}

fn build_calculate_report(
    request: &FlagDataRequest,
    unscaled_timedev: &BTreeMap<Key, f64>,
    unscaled_freqdev: &BTreeMap<Key, f64>,
    active: bool,
) -> FlagDataReport {
    let rep_t = (!unscaled_timedev.is_empty())
        .then(|| median(unscaled_timedev.values().copied().collect()));
    let rep_f = (!unscaled_freqdev.is_empty())
        .then(|| median(unscaled_freqdev.values().copied().collect()));
    let threshold_rows =
        |values: &BTreeMap<Key, f64>, scalar: Option<f64>, supplied: &BTreeMap<Key, f64>| {
            if !active {
                return Vec::new();
            }
            let mut rows = supplied.clone();
            if !scalar.is_some_and(|v| v > 0.0) {
                rows.extend(values.iter().map(|(&k, &v)| (k, v)));
            }
            rows.into_iter()
                .map(|((f, s), v)| [f64::from(f), f64::from(s), v])
                .collect::<Vec<_>>()
        };
    FlagDataReport {
        timedev: rep_t,
        freqdev: rep_f,
        rflag_report: Some(RFlagThresholdReport {
            timedev: threshold_rows(
                unscaled_timedev,
                request.timedev,
                &request.timedev_by_field_spw,
            ),
            freqdev: threshold_rows(
                unscaled_freqdev,
                request.freqdev,
                &request.freqdev_by_field_spw,
            ),
        }),
        ..empty_rflag_report(None)
    }
}

#[derive(Default)]
struct ChunkThresholdMaps {
    scaled_timedev: BTreeMap<ChunkKey, f64>,
    scaled_freqdev: BTreeMap<ChunkKey, f64>,
}

impl ChunkThresholdMaps {
    fn byte_len(&self) -> usize {
        self.scaled_timedev
            .len()
            .saturating_add(self.scaled_freqdev.len())
            .saturating_mul(64)
    }
}

fn threshold_pair_for_key(
    key: Key,
    request: &FlagDataRequest,
    time_hists: &BTreeMap<Key, ChannelHistogram>,
    freq_hists: &BTreeMap<Key, ChannelHistogram>,
    casa_arith: bool,
) -> (f64, f64, f64, f64) {
    let th_t = request
        .timedev_by_field_spw
        .get(&key)
        .copied()
        .filter(|&v| v > 0.0)
        .or(request.timedev.filter(|&v| !casa_arith || v > 0.0))
        .unwrap_or_else(|| {
            time_hists
                .get(&key)
                .map_or(0.0, ChannelHistogram::threshold)
        });
    let th_f = request
        .freqdev_by_field_spw
        .get(&key)
        .copied()
        .filter(|&v| v > 0.0)
        .or(request.freqdev.filter(|&v| !casa_arith || v > 0.0))
        .unwrap_or_else(|| {
            freq_hists
                .get(&key)
                .map_or(0.0, ChannelHistogram::threshold)
        });
    let st = scale_threshold(
        th_t,
        request.timedev,
        request.timedev_by_field_spw.get(&key).copied(),
        request.timedevscale,
        casa_arith,
    );
    let sf = scale_threshold(
        th_f,
        request.freqdev,
        request.freqdev_by_field_spw.get(&key).copied(),
        request.freqdevscale,
        casa_arith,
    );
    (th_t, th_f, st, sf)
}

fn seal_chunk_thresholds(
    chunk_id: Option<usize>,
    request: &FlagDataRequest,
    casa_arith: bool,
    time_hists: &mut BTreeMap<Key, ChannelHistogram>,
    freq_hists: &mut BTreeMap<Key, ChannelHistogram>,
    active_keys: &mut BTreeMap<Key, ()>,
    chunk_thresholds: Option<&mut ChunkThresholdMaps>,
) -> Result<usize, FlaggingError> {
    let (Some(cid), Some(out)) = (chunk_id, chunk_thresholds) else {
        return Ok(0);
    };
    for &key in active_keys.keys() {
        if casa_arith {
            check_matrix_scale_for_key(key, request)?;
        }
        let (_, _, st, sf) =
            threshold_pair_for_key(key, request, time_hists, freq_hists, casa_arith);
        out.scaled_timedev.insert((cid, key.0, key.1), st);
        out.scaled_freqdev.insert((cid, key.0, key.1), sf);
    }
    time_hists.clear();
    freq_hists.clear();
    active_keys.clear();
    Ok(out.byte_len())
}

fn run_rflag_pass1_partition(
    run: &RflagRunCtx<'_>,
    ctx: &RflagPartitionCtx<'_>,
    time_hists: &mut BTreeMap<Key, ChannelHistogram>,
    freq_hists: &mut BTreeMap<Key, ChannelHistogram>,
    active_keys: &mut BTreeMap<Key, ()>,
    mut chunk_thresholds: Option<&mut ChunkThresholdMaps>,
    tracker: &mut MemoryTracker,
) -> Result<(), FlaggingError> {
    let (n_bl, n_ch, n_p) = (
        ctx.kept_bls.len(),
        ctx.sel_chans.len(),
        ctx.corr_indices.len(),
    );
    if n_bl == 0 || n_ch == 0 || n_p == 0 {
        return Ok(());
    }
    let cat = run.obs.catalogue();
    let pass1_req = rflag_access_req(
        ctx.pid,
        &run.plan.data_group,
        ctx.n_ch_full,
        ctx.eff_batch,
        ctx.roles,
    );
    let (mut trav, mut model_trav) = bind_rflag_traversals(run.obs, &pass1_req, ctx.needs_model)?;
    let (mut buf, mut model_buf) = (BatchBuffers::default(), BatchBuffers::default());
    let mut halos: Vec<VecDeque<BaselineRFlagSlice>> = (0..n_bl)
        .map(|_| VecDeque::with_capacity(run.window_size))
        .collect();
    let mut bl_times_seen = vec![0usize; n_bl];
    let mut chunk_tracker = TimeChunkTracker::default();
    let mut active_chunk_id: Option<usize> = None;

    while let Some(ev) = trav
        .next(&mut buf)
        .map_err(|e| map_obs_error("<obs>".as_ref(), e))?
    {
        run.request.check_cancelled()?;
        let ReadEvent::Batch(b) = ev else { continue };
        let has_model = sync_model_batch(&mut model_trav, &mut model_buf, b.times())?;
        let model_vals = has_model
            .then(|| model_buf.batch().expect("synced model batch").group.values)
            .flatten();
        let (scans, flags, weights) = (
            b.scan.expect("scan"),
            b.group.flags.expect("flags"),
            b.group.weights.expect("weights"),
        );
        let (vals, in_b) = (b.group.values, b.samples_per_time());
        tracker.set_payload(
            "rflag pass1 payload",
            b.samples()
                .saturating_mul(ctx.n_ch_full)
                .saturating_mul(ctx.n_corr_full)
                .saturating_mul(12)
                .saturating_mul(if has_model { 2 } else { 1 }),
        )?;

        for t in 0..b.times() {
            let (field_id, scan_id, mjd_s) =
                (b.field[t], scans[t], b.time.seconds_since(t, run.mjd0));
            if !is_time_selected(run.selection, cat, ctx.pid, field_id, scan_id, mjd_s) {
                continue;
            }
            let (cid, broke) = chunk_tracker.advance(field_id, scan_id, mjd_s, run.request);
            if broke {
                flush_pass1_halos(
                    &mut halos,
                    &mut bl_times_seen,
                    run.window_size,
                    ctx.spw_id,
                    n_ch,
                    n_p,
                    run.casa_arith,
                    time_hists,
                );
                seal_chunk_thresholds(
                    active_chunk_id.take(),
                    run.request,
                    run.casa_arith,
                    time_hists,
                    freq_hists,
                    active_keys,
                    chunk_thresholds.as_deref_mut(),
                )?;
            }
            active_chunk_id = Some(cid);
            let mut any_row_ok = false;

            for (ob, &ib) in ctx.kept_bls.iter().enumerate() {
                let s = t * in_b + ib;
                if !row_selected_at(
                    &b,
                    weights,
                    s,
                    ctx.pid,
                    ctx.sel_chans,
                    &ctx.corr_indices,
                    run.selection,
                ) {
                    continue;
                }
                any_row_ok = true;
                bl_times_seen[ob] += 1;
                let sl = extract_baseline_slice(
                    0, t, 0, in_b, cid, field_id, s, ctx, vals, model_vals, flags, weights, false,
                    false,
                );
                accumulate_spectral_for_slice(&sl, ctx.spw_id, n_ch, n_p, freq_hists);
                halos[ob].push_back(sl);
                if halos[ob].len() == run.window_size {
                    accumulate_time_window_stats(
                        halos[ob].make_contiguous(),
                        ctx.spw_id,
                        n_ch,
                        n_p,
                        run.casa_arith,
                        time_hists,
                    );
                    halos[ob].pop_front();
                }
            }
            if any_row_ok {
                active_keys.insert((field_id.0 as i32, ctx.spw_id), ());
            }
            let halo_bytes = total_halo_bytes(&halos);
            tracker.set_masks("rflag pass1 halo", halo_bytes)?;
            let sealed_bytes = chunk_thresholds
                .as_deref()
                .map_or(0, ChunkThresholdMaps::byte_len);
            let agg_bytes = time_hists
                .len()
                .saturating_add(freq_hists.len())
                .saturating_mul(n_ch.saturating_mul(16).saturating_add(32))
                .saturating_add(sealed_bytes);
            tracker.set_aggregate("rflag histograms", agg_bytes)?;
        }
    }
    flush_pass1_halos(
        &mut halos,
        &mut bl_times_seen,
        run.window_size,
        ctx.spw_id,
        n_ch,
        n_p,
        run.casa_arith,
        time_hists,
    );
    let after_sealed = seal_chunk_thresholds(
        active_chunk_id.take(),
        run.request,
        run.casa_arith,
        time_hists,
        freq_hists,
        active_keys,
        chunk_thresholds,
    )?;
    if after_sealed > 0 || active_keys.is_empty() {
        tracker.set_aggregate("rflag histograms", after_sealed)?;
    }
    tracker.release_partition_scratch()
}

fn run_rflag_pass2_partition(
    run: &RflagRunCtx<'_>,
    ctx: &RflagPartitionCtx<'_>,
    chunk_thresholds: &ChunkThresholdMaps,
    session: Option<&FlaggingUpdate<'_>>,
    tracker: &mut MemoryTracker,
    totals: &mut Pass2Totals<'_>,
) -> Result<(), FlaggingError> {
    let (n_bl, n_ch, n_p) = (
        ctx.kept_bls.len(),
        ctx.sel_chans.len(),
        ctx.corr_indices.len(),
    );
    if n_bl == 0 || n_ch == 0 || n_p == 0 {
        return Ok(());
    }
    let pass2_req = rflag_access_req(
        ctx.pid,
        &run.plan.data_group,
        ctx.n_ch_full,
        ctx.eff_batch,
        ctx.roles,
    );
    let (mut trav, mut model_trav) = bind_rflag_traversals(run.obs, &pass2_req, ctx.needs_model)?;
    let mut updater = session
        .map(|s| s.updater(&pass2_req))
        .transpose()
        .map_err(|e| map_obs_error("<obs>".as_ref(), e))?;
    let (mut buf, mut model_buf) = (BatchBuffers::default(), BatchBuffers::default());
    let threshold_bytes = chunk_thresholds.byte_len();
    tracker.set_aggregate("rflag pass2 aggregate", threshold_bytes)?;
    let mut pass2 = RflagPass2State {
        halos: (0..n_bl)
            .map(|_| VecDeque::with_capacity(run.window_size))
            .collect(),
        bl_times_seen: vec![0; n_bl],
        pending_batches: VecDeque::new(),
        growtime: run
            .do_extend
            .then(|| GrowtimeTracker::new(n_bl, n_ch, n_p, ctx.unsel_corrs.len())),
        chunks: TimeChunkTracker::default(),
        chunk_time_idx: 0,
        batch_ord: 0,
    };

    while let Some(ev) = trav
        .next(&mut buf)
        .map_err(|e| map_obs_error("<obs>".as_ref(), e))?
    {
        run.request.check_cancelled()?;
        let ReadEvent::Batch(b) = ev else { continue };
        let has_model = sync_model_batch(&mut model_trav, &mut model_buf, b.times())?;
        let model_vals = has_model
            .then(|| model_buf.batch().expect("synced model batch").group.values)
            .flatten();
        process_rflag_pass2_batch(
            run,
            ctx,
            &b,
            model_vals,
            has_model,
            chunk_thresholds,
            threshold_bytes,
            &mut updater,
            tracker,
            totals,
            &mut pass2,
        )?;
    }

    finalize_pass2_halos(run, ctx, chunk_thresholds, &mut pass2, totals);
    flush_completed_batches(
        &mut pass2.pending_batches,
        &mut updater,
        tracker,
        "rflag pending batch masks",
    )?;
    tracker.set_payload("rflag pass2 payload released", 0)?;
    tracker.set_masks("rflag pass2 masks released", 0)?;
    if let Some(up) = updater.take() {
        let rep = up
            .finish()
            .map_err(|e| map_obs_error("<obs>".as_ref(), e))?;
        tracker.set_queued("updater finish held bytes", rep.held_bytes)?;
    }
    if let Some(mut gt) = pass2.growtime {
        gt.flush_chunk();
        tracker.set_aggregate(
            "rflag growtime state",
            threshold_bytes.saturating_add(gt.held_bytes()),
        )?;
        if !gt.chunks.is_empty() {
            apply_rflag_growtime_pass(
                run.obs,
                run.selection,
                ctx.pid,
                &run.plan.data_group,
                ctx.sel_chans,
                &ctx.corr_indices,
                ctx.kept_bls,
                run.mjd0,
                run.request,
                &gt.chunks,
                session,
                ctx.eff_batch,
                tracker,
                totals,
            )?;
        }
    }
    tracker.release_partition_scratch()
}

struct RflagPass2State {
    halos: Vec<VecDeque<BaselineRFlagSlice>>,
    bl_times_seen: Vec<usize>,
    pending_batches: VecDeque<PendingBatchPatch>,
    growtime: Option<GrowtimeTracker>,
    chunks: TimeChunkTracker,
    chunk_time_idx: usize,
    batch_ord: usize,
}

#[expect(
    clippy::too_many_arguments,
    reason = "processes one delivered batch during RFlag Pass 2"
)]
fn process_rflag_pass2_batch(
    run: &RflagRunCtx<'_>,
    ctx: &RflagPartitionCtx<'_>,
    b: &VisibilityBatch<'_>,
    model_vals: Option<ArrayView3<'_, Complex32>>,
    has_model: bool,
    chunk_thresholds: &ChunkThresholdMaps,
    threshold_bytes: usize,
    updater: &mut Option<Box<dyn Updater + '_>>,
    tracker: &mut MemoryTracker,
    totals: &mut Pass2Totals<'_>,
    state: &mut RflagPass2State,
) -> Result<(), FlaggingError> {
    let cat = run.obs.catalogue();
    let (n_bl, n_ch, n_p) = (
        ctx.kept_bls.len(),
        ctx.sel_chans.len(),
        ctx.corr_indices.len(),
    );
    let shape = b.shape();
    let mask_len = shape[0].saturating_mul(shape[1]).saturating_mul(shape[2]);
    let next_queued: usize = state
        .pending_batches
        .iter()
        .map(|p| p.mask.len().saturating_add(128))
        .sum::<usize>()
        .saturating_add(mask_len)
        .saturating_add(128);
    tracker.set_queued("rflag pending batch masks", next_queued)?;
    let bytes_per_sample = if ctx.roles.values { 12usize } else { 5usize };
    tracker.set_payload(
        "rflag pass2 payload",
        b.samples()
            .saturating_mul(ctx.n_ch_full)
            .saturating_mul(ctx.n_corr_full)
            .saturating_mul(bytes_per_sample)
            .saturating_mul(if has_model { 2 } else { 1 }),
    )?;
    let cur_ord = state.batch_ord;
    state.batch_ord += 1;
    state.pending_batches.push_back(PendingBatchPatch {
        batch_ord: cur_ord,
        address: b.address(),
        mask: ndarray::Array3::from_elem((shape[0], shape[1], shape[2]), false),
        any_changed: false,
        released_times: 0,
        total_times: b.times().saturating_mul(n_bl),
    });
    update_pending_queued(&state.pending_batches, tracker, "rflag pending batch masks")?;

    let (scans, flags, weights) = (
        b.scan.expect("scan"),
        b.group.flags.expect("flags"),
        b.group.weights.expect("weights"),
    );
    let (vals, in_b) = (b.group.values, b.samples_per_time());
    let track_unsel = run.casa_arith && run.do_extend;
    for t in 0..b.times() {
        let (field_id, scan_id, mjd_s) = (b.field[t], scans[t], b.time.seconds_since(t, run.mjd0));
        if !is_time_selected(run.selection, cat, ctx.pid, field_id, scan_id, mjd_s) {
            release_batch_slots(&mut state.pending_batches, cur_ord, n_bl);
            flush_completed_batches(
                &mut state.pending_batches,
                updater,
                tracker,
                "rflag pending batch masks",
            )?;
            continue;
        }
        let (cid, broke) = state.chunks.advance(field_id, scan_id, mjd_s, run.request);
        if broke {
            finalize_pass2_halos(run, ctx, chunk_thresholds, state, totals);
            flush_completed_batches(
                &mut state.pending_batches,
                updater,
                tracker,
                "rflag pending batch masks",
            )?;
            state.chunk_time_idx = 0;
        }
        let t_in_chunk = state.chunk_time_idx;
        state.chunk_time_idx += 1;

        for (ob, &ib) in ctx.kept_bls.iter().enumerate() {
            let s = t * in_b + ib;
            if !row_selected_at(
                b,
                weights,
                s,
                ctx.pid,
                ctx.sel_chans,
                &ctx.corr_indices,
                run.selection,
            ) {
                release_batch_slots(&mut state.pending_batches, cur_ord, 1);
                continue;
            }
            state.bl_times_seen[ob] += 1;
            let sl = extract_baseline_slice(
                cur_ord,
                t,
                t_in_chunk,
                in_b,
                cid,
                field_id,
                s,
                ctx,
                vals,
                model_vals,
                flags,
                weights,
                true,
                track_unsel,
            );
            state.halos[ob].push_back(sl);
            if state.halos[ob].len() == run.window_size {
                if run.active {
                    flag_time_window_on_halo(
                        state.halos[ob].make_contiguous(),
                        ctx.spw_id,
                        n_ch,
                        n_p,
                        &chunk_thresholds.scaled_timedev,
                        run.casa_arith,
                    );
                }
                let mut done = state.halos[ob].pop_front().expect("nonempty halo");
                if run.active {
                    flag_spectral_on_slice(
                        &mut done,
                        ctx.spw_id,
                        n_ch,
                        n_p,
                        run.request,
                        &chunk_thresholds.scaled_freqdev,
                        run.casa_arith,
                    );
                }
                commit_slice_to_pending(
                    &done,
                    ob,
                    ctx,
                    run.request,
                    &mut state.pending_batches,
                    state.growtime.as_mut(),
                    totals,
                );
            }
        }
        flush_completed_batches(
            &mut state.pending_batches,
            updater,
            tracker,
            "rflag pending batch masks",
        )?;
        tracker.set_masks("rflag pass2 halo", total_halo_bytes(&state.halos))?;
        let grow_bytes = state
            .growtime
            .as_ref()
            .map_or(0, GrowtimeTracker::held_bytes);
        tracker.set_aggregate(
            "rflag pass2 aggregate",
            threshold_bytes.saturating_add(grow_bytes),
        )?;
    }
    Ok(())
}

fn total_halo_bytes(halos: &[VecDeque<BaselineRFlagSlice>]) -> usize {
    halos
        .iter()
        .flat_map(|h| h.iter())
        .map(BaselineRFlagSlice::byte_len)
        .fold(0usize, usize::saturating_add)
}

fn release_batch_slots(pending: &mut VecDeque<PendingBatchPatch>, batch_ord: usize, count: usize) {
    if let Some(target) = pending.iter_mut().find(|b| b.batch_ord == batch_ord) {
        target.released_times += count;
    }
}

fn scale_threshold(
    threshold: f64,
    scalar: Option<f64>,
    supplied: Option<f64>,
    scale: f64,
    casa_arithmetic: bool,
) -> f64 {
    if let Some(value) = supplied {
        return if value > 0.0 { value * scale } else { -scale };
    }
    if casa_arithmetic
        && !scalar.is_some_and(|v| v > 0.0)
        && (threshold == 0.0 || scale < 0.0 || scalar.is_some_and(|v| v < 0.0))
    {
        -scale
    } else {
        threshold * scale
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "extracts compact per-baseline integration slice for RFlag"
)]
fn extract_baseline_slice(
    batch_ord: usize,
    sample_base_t: usize,
    t_in_chunk: usize,
    in_b: usize,
    chunk_id: usize,
    field_id: FieldId,
    s: usize,
    ctx: &RflagPartitionCtx<'_>,
    vals: Option<ArrayView3<'_, Complex32>>,
    model_vals: Option<ArrayView3<'_, Complex32>>,
    flags: ArrayView3<'_, bool>,
    weights: ArrayView3<'_, f32>,
    allocate_out_flags: bool,
    track_unsel: bool,
) -> BaselineRFlagSlice {
    let (n_ch, n_p) = (ctx.sel_chans.len(), ctx.corr_indices.len());
    let len = n_ch * n_p;
    let mut out_v = vec![Complex32::new(0.0, 0.0); len];
    let mut out_fl = vec![false; len];
    let mut out_ok = vec![false; len];
    for (ci, &ch) in ctx.sel_chans.iter().enumerate() {
        for (pi, &corr) in ctx.corr_indices.iter().enumerate() {
            let idx = ci * n_p + pi;
            let w = weights[[s, ch, corr]];
            let ok = w.is_finite();
            let z = vals.map_or(Complex32::new(w, 0.0), |v| {
                model_vals.map_or(v[[s, ch, corr]], |mv| v[[s, ch, corr]] - mv[[s, ch, corr]])
            });
            out_ok[idx] = ok;
            out_v[idx] = if ok { z } else { Complex32::new(0.0, 0.0) };
            out_fl[idx] = !ok || flags[[s, ch, corr]];
        }
    }
    let unsel_chan_counts = if track_unsel && !ctx.unsel_chans.is_empty() {
        ctx.corr_indices
            .iter()
            .map(|&corr| {
                ctx.unsel_chans
                    .iter()
                    .fold((0u32, 0u32), |(ufl, utot), &ch| {
                        if weights[[s, ch, corr]].is_finite() {
                            (
                                ufl.saturating_add(u32::from(flags[[s, ch, corr]])),
                                utot.saturating_add(1),
                            )
                        } else {
                            (ufl, utot)
                        }
                    })
            })
            .collect()
    } else {
        Vec::new()
    };
    let (unsel_pol_flagged, unsel_pol_cells) = if track_unsel && !ctx.unsel_corrs.is_empty() {
        let n_unsel_p = ctx.unsel_corrs.len();
        let mut pol_fl = vec![false; n_ch];
        let mut pol_cells = vec![(false, false); n_ch * n_unsel_p];
        for (upi, &uc) in ctx.unsel_corrs.iter().enumerate() {
            let (fl_all, tot_all) = (0..ctx.n_ch_full).fold((0usize, 0usize), |(fl, tot), ch| {
                if weights[[s, ch, uc]].is_finite() {
                    (fl + usize::from(flags[[s, ch, uc]]), tot + 1)
                } else {
                    (fl, tot)
                }
            });
            if tot_all > 0 && 100.0 * fl_all as f64 / tot_all as f64 >= 80.0 {
                pol_fl.fill(true);
            }
            for (ci, &ch) in ctx.sel_chans.iter().enumerate() {
                let u_ok = weights[[s, ch, uc]].is_finite();
                let u_fl = u_ok && flags[[s, ch, uc]];
                pol_cells[ci * n_unsel_p + upi] = (u_ok, u_fl);
                pol_fl[ci] |= u_fl;
            }
        }
        (pol_fl, pol_cells)
    } else {
        (Vec::new(), Vec::new())
    };
    BaselineRFlagSlice {
        batch_ord,
        sample_base_t,
        t_in_chunk,
        in_b,
        chunk_id,
        field_id,
        vals: out_v,
        flags: out_fl,
        valid: out_ok,
        out_flags: if allocate_out_flags {
            vec![false; len]
        } else {
            Vec::new()
        },
        unsel_chan_counts,
        unsel_pol_flagged,
        unsel_pol_cells,
    }
}

fn window_time_dev(slices: &[BaselineRFlagSlice], k: usize, casa_arith: bool) -> Option<f64> {
    let mut count = 0usize;
    let (mut sr, mut si, mut ssr, mut ssi) = (0.0, 0.0, 0.0, 0.0);
    for sl in slices {
        if sl.flags[k] {
            continue;
        }
        let v = sl.vals[k];
        if !v.is_finite() {
            return None;
        }
        count += 1;
        let (r, im) = (v.re, v.im);
        sr += f64::from(r);
        si += f64::from(im);
        if casa_arith {
            ssr += f64::from(r * r);
            ssi += f64::from(im * im);
        } else {
            let (r64, im64) = (f64::from(r), f64::from(im));
            ssr += r64 * r64;
            ssi += im64 * im64;
        }
    }
    if count == 0 {
        return (!casa_arith).then_some(0.0);
    }
    let n = count as f64;
    let vr = (ssr / n - (sr / n).powi(2)).max(0.0);
    let vi = (ssi / n - (si / n).powi(2)).max(0.0);
    Some((vr + vi).sqrt())
}

fn accumulate_time_window_stats(
    slices: &[BaselineRFlagSlice],
    spw_id: i32,
    n_ch: usize,
    n_p: usize,
    casa_arith: bool,
    time_hists: &mut BTreeMap<Key, ChannelHistogram>,
) {
    let hist = time_hists
        .entry((slices[0].field_id.0 as i32, spw_id))
        .or_insert_with(|| ChannelHistogram::new(n_ch));
    for pi in 0..n_p {
        for ci in 0..n_ch {
            if let Some(dev) = window_time_dev(slices, ci * n_p + pi, casa_arith)
                && dev.is_finite()
            {
                hist.add(ci, dev);
            }
        }
    }
}

fn accumulate_spectral_for_slice(
    sl: &BaselineRFlagSlice,
    spw_id: i32,
    n_ch: usize,
    n_p: usize,
    freq_hists: &mut BTreeMap<Key, ChannelHistogram>,
) {
    let hist = freq_hists
        .entry((sl.field_id.0 as i32, spw_id))
        .or_insert_with(|| ChannelHistogram::new(n_ch));
    let mut reals = Vec::with_capacity(n_ch);
    let mut imags = Vec::with_capacity(n_ch);
    for pi in 0..n_p {
        reals.clear();
        imags.clear();
        for ci in 0..n_ch {
            let k = ci * n_p + pi;
            if !sl.flags[k] && sl.vals[k].is_finite() {
                reals.push(f64::from(sl.vals[k].re));
                imags.push(f64::from(sl.vals[k].im));
            }
        }
        if reals.is_empty() {
            continue;
        }
        let (avg_r, avg_i) = (median_in_place(&mut reals), median_in_place(&mut imags));
        for ci in 0..n_ch {
            let k = ci * n_p + pi;
            if !sl.flags[k] && sl.vals[k].is_finite() {
                let (dr, di) = (
                    (f64::from(sl.vals[k].re) - avg_r).abs(),
                    (f64::from(sl.vals[k].im) - avg_i).abs(),
                );
                if dr.is_finite() {
                    hist.add(ci, dr);
                }
                if di.is_finite() {
                    hist.add(ci, di);
                }
            }
        }
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "flushes remaining per-baseline tail slices on scan/chunk boundary"
)]
fn flush_pass1_halos(
    halos: &mut [VecDeque<BaselineRFlagSlice>],
    bl_times_seen: &mut [usize],
    window_size: usize,
    spw_id: i32,
    n_ch: usize,
    n_p: usize,
    casa_arith: bool,
    time_hists: &mut BTreeMap<Key, ChannelHistogram>,
) {
    for (halo, seen) in halos.iter_mut().zip(bl_times_seen.iter_mut()) {
        if *seen < window_size && !halo.is_empty() {
            let len = halo.len();
            let cont = halo.make_contiguous();
            for center in 0..len {
                if let Some((a, b)) = rflag_time_window_at(len, window_size, center) {
                    accumulate_time_window_stats(
                        &cont[a..=b],
                        spw_id,
                        n_ch,
                        n_p,
                        casa_arith,
                        time_hists,
                    );
                }
            }
        }
        halo.clear();
        *seen = 0;
    }
}

fn flag_spectral_on_slice(
    sl: &mut BaselineRFlagSlice,
    spw_id: i32,
    n_ch: usize,
    n_p: usize,
    request: &FlagDataRequest,
    scaled_freqdev: &BTreeMap<ChunkKey, f64>,
    casa_arith: bool,
) {
    let key = (sl.chunk_id, sl.field_id.0 as i32, spw_id);
    let freqdev = scaled_freqdev.get(&key).copied().unwrap_or(f64::INFINITY);
    if casa_arith && (freqdev < 0.0 || freqdev.is_nan()) {
        return;
    }
    let (mut reals, mut imags) = (Vec::with_capacity(n_ch), Vec::with_capacity(n_ch));
    let (mut r_res, mut i_res) = (Vec::with_capacity(n_ch), Vec::with_capacity(n_ch));
    for pi in 0..n_p {
        reals.clear();
        imags.clear();
        let mut any_unflagged = false;
        for ci in 0..n_ch {
            let k = ci * n_p + pi;
            if !sl.flags[k] {
                any_unflagged = true;
                if sl.vals[k].is_finite() {
                    reals.push(f64::from(sl.vals[k].re));
                    imags.push(f64::from(sl.vals[k].im));
                }
            }
        }
        if !any_unflagged {
            continue;
        }
        let (avg_r, avg_i, flag_all) = if reals.is_empty() {
            (0.0, 0.0, false)
        } else {
            let (avg_r, avg_i) = (median_in_place(&mut reals), median_in_place(&mut imags));
            r_res.clear();
            i_res.clear();
            for ci in 0..n_ch {
                let k = ci * n_p + pi;
                if !sl.flags[k] && sl.vals[k].is_finite() {
                    let (dr, di) = (
                        f64::from(sl.vals[k].re) - avg_r,
                        f64::from(sl.vals[k].im) - avg_i,
                    );
                    r_res.push(if casa_arith { dr } else { dr.abs() });
                    i_res.push(if casa_arith { di } else { di.abs() });
                }
            }
            let (std_r, std_i) = (
                1.4826 * median_in_place(&mut r_res),
                1.4826 * median_in_place(&mut i_res),
            );
            let flag_all = std_r > request.spectralmax
                || std_i > request.spectralmax
                || std_r < request.spectralmin
                || std_i < request.spectralmin;
            (avg_r, avg_i, flag_all)
        };
        for ci in 0..n_ch {
            let k = ci * n_p + pi;
            if sl.flags[k] || sl.out_flags[k] {
                continue;
            }
            let dev_r = (f64::from(sl.vals[k].re) - avg_r).abs();
            let dev_i = (f64::from(sl.vals[k].im) - avg_i).abs();
            if flag_all || dev_r > freqdev || dev_i > freqdev {
                sl.out_flags[k] = true;
            }
        }
    }
}

fn flag_time_window_on_halo(
    slices: &mut [BaselineRFlagSlice],
    spw_id: i32,
    n_ch: usize,
    n_p: usize,
    scaled_timedev: &BTreeMap<ChunkKey, f64>,
    casa_arith: bool,
) {
    let first = &slices[0];
    let timedev = scaled_timedev
        .get(&(first.chunk_id, first.field_id.0 as i32, spw_id))
        .copied()
        .unwrap_or(f64::INFINITY);
    if casa_arith && (timedev < 0.0 || timedev.is_nan()) {
        return;
    }
    for pi in 0..n_p {
        for ci in 0..n_ch {
            let k = ci * n_p + pi;
            if window_time_dev(slices, k, casa_arith).is_some_and(|d| d > timedev) {
                for sl in slices.iter_mut() {
                    if !sl.flags[k] {
                        sl.out_flags[k] = true;
                    }
                }
            }
        }
    }
}

fn finalize_pass2_halos(
    run: &RflagRunCtx<'_>,
    ctx: &RflagPartitionCtx<'_>,
    chunk_thresholds: &ChunkThresholdMaps,
    state: &mut RflagPass2State,
    totals: &mut Pass2Totals<'_>,
) {
    let (n_ch, n_p) = (ctx.sel_chans.len(), ctx.corr_indices.len());
    for (ob, (halo, seen)) in state
        .halos
        .iter_mut()
        .zip(state.bl_times_seen.iter_mut())
        .enumerate()
    {
        if run.active && *seen < run.window_size && !halo.is_empty() {
            let len = halo.len();
            let cont = halo.make_contiguous();
            for center in 0..len {
                if let Some((a, b)) = rflag_time_window_at(len, run.window_size, center) {
                    flag_time_window_on_halo(
                        &mut cont[a..=b],
                        ctx.spw_id,
                        n_ch,
                        n_p,
                        &chunk_thresholds.scaled_timedev,
                        run.casa_arith,
                    );
                }
            }
        }
        while let Some(mut done) = halo.pop_front() {
            if run.active {
                flag_spectral_on_slice(
                    &mut done,
                    ctx.spw_id,
                    n_ch,
                    n_p,
                    run.request,
                    &chunk_thresholds.scaled_freqdev,
                    run.casa_arith,
                );
            }
            commit_slice_to_pending(
                &done,
                ob,
                ctx,
                run.request,
                &mut state.pending_batches,
                state.growtime.as_mut(),
                totals,
            );
        }
        *seen = 0;
    }
}

fn commit_slice_to_pending(
    sl: &BaselineRFlagSlice,
    ob: usize,
    ctx: &RflagPartitionCtx<'_>,
    request: &FlagDataRequest,
    pending_batches: &mut VecDeque<PendingBatchPatch>,
    growtime: Option<&mut GrowtimeTracker>,
    totals: &mut Pass2Totals<'_>,
) {
    let (n_ch, n_p) = (ctx.sel_chans.len(), ctx.corr_indices.len());
    let mut newly = sl.out_flags.clone();
    if request.extendflags && request.extension_enabled {
        for pi in 0..n_p {
            let (mut fl, mut tot) = (0..n_ch).fold((0usize, 0usize), |(fl, tot), ci| {
                let k = ci * n_p + pi;
                if sl.valid[k] {
                    (fl + usize::from(sl.flags[k] || newly[k]), tot + 1)
                } else {
                    (fl, tot)
                }
            });
            if !sl.unsel_chan_counts.is_empty() {
                let (ufl, utot) = sl.unsel_chan_counts[pi];
                fl += ufl as usize;
                tot += utot as usize;
            }
            if tot > 0 && 100.0 * fl as f64 / tot as f64 >= 80.0 {
                for ci in 0..n_ch {
                    let k = ci * n_p + pi;
                    if sl.valid[k] {
                        newly[k] = true;
                    }
                }
            }
        }
        for ci in 0..n_ch {
            let unsel_hit = !sl.unsel_pol_flagged.is_empty() && sl.unsel_pol_flagged[ci];
            if unsel_hit
                || (0..n_p).any(|pi| {
                    let k = ci * n_p + pi;
                    sl.valid[k] && (sl.flags[k] || newly[k])
                })
            {
                for pi in 0..n_p {
                    let k = ci * n_p + pi;
                    if sl.valid[k] {
                        newly[k] = true;
                    }
                }
            }
        }
    }

    let mut row_changed = false;
    if let Some(target) = pending_batches
        .iter_mut()
        .find(|b| b.batch_ord == sl.batch_ord)
    {
        let s = sl.sample_base_t * sl.in_b + ctx.kept_bls[ob];
        if sl.valid.iter().any(|&v| v) {
            *totals.selected_rows += 1;
            for (ci, &ch) in ctx.sel_chans.iter().enumerate() {
                for (pi, &corr) in ctx.corr_indices.iter().enumerate() {
                    let idx = ci * n_p + pi;
                    if !sl.valid[idx] {
                        continue;
                    }
                    let orig = sl.flags[idx];
                    let new_fl = orig || newly[idx];
                    *totals.total_samples += 1;
                    if new_fl && !orig {
                        target.mask[[s, ch, corr]] = true;
                        target.any_changed = true;
                        *totals.changed_samples += 1;
                        row_changed = true;
                    }
                    *totals.flagged_samples += usize::from(new_fl);
                }
            }
            if row_changed {
                *totals.changed_rows += 1;
            }
        }
        target.released_times += 1;
    }
    if let Some(gt) = growtime {
        gt.record_slice(
            sl.chunk_id,
            sl.t_in_chunk,
            ob,
            &sl.valid,
            &sl.flags,
            &sl.out_flags,
            &sl.unsel_pol_cells,
            row_changed,
        );
    }
}
