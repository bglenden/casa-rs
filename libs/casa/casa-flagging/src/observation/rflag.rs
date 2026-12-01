// SPDX-License-Identifier: LGPL-3.0-or-later
//! Streaming two-pass, sliding-halo, fragment-invariant `flagdata(mode="rflag")` over [`casa_observation`].

use std::collections::{BTreeMap, VecDeque};

use casa_core::measures::MjdHighPrec;
use casa_ms::observation_io::UpdateSession;
use casa_ms::observation_io::selection::ObservationSelection;
use casa_observation::{
    AccessRequest, BatchBuffers, CorrelationRequest, FieldId, Grouping, Observation, PartitionId,
    ReadEvent, Roles, TimeSelection, Updater, WeightRequest,
};
use num_complex::Complex32;

use crate::flagging::rflag::{ChannelHistogram, rflag_clamped_deviation, rflag_time_window_at};
use crate::flagging::tfcrop::{median, median_in_place};
use crate::{
    FlagDataColumn, FlagDataMode, FlagDataReport, FlagDataRequest, FlaggingError,
    RFlagThresholdReport,
};

use super::memory::{FlaggingRunPolicy, MemoryTracker, ObservationFlagReport};
use super::plan::FlaggingPlan;
use super::rflag_growtime::{GrowtimeTracker, Pass2Totals, apply_rflag_growtime_pass};
use super::{
    PendingBatchPatch, TimeChunkTracker, any_finite_weight, flush_completed_batches, map_obs_error,
    mark_skipped_time, update_pending_queued,
};

type Key = (i32, i32); // (field_id, spw_id)

#[derive(Clone)]
struct RFlagTimeSlice {
    batch_ord: usize,
    sample_base_t: usize,
    in_b: usize,
    chunk_id: usize,
    field_id: FieldId,
    /// `[ob * n_ch * n_p + ci * n_p + pi]`
    vals: Vec<Complex32>,
    flags: Vec<bool>,
    valid: Vec<bool>,
    out_flags: Vec<bool>,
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
    session: Option<&UpdateSession>,
) -> Result<ObservationFlagReport, FlaggingError> {
    let mut tracker = MemoryTracker::new(policy.budget_bytes);
    let Some(window_size) = request.rflag_window else {
        let (peak_memory, peak_total_bytes) = tracker.peak();
        return Ok(ObservationFlagReport {
            report: FlagDataReport {
                mode: FlagDataMode::Rflag,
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
    };

    let mjd0 = MjdHighPrec::new(0.0, 0.0);
    let casa_arith = request.casa_row_selection;

    let mut unscaled_timedev = BTreeMap::new();
    let mut unscaled_freqdev = BTreeMap::new();
    let mut selected_rows = 0usize;
    let mut changed_rows = 0usize;
    let mut changed_samples = 0usize;
    let mut flagged_samples = 0usize;
    let mut total_samples = 0usize;

    let mut pids_by_spw: BTreeMap<i32, Vec<PartitionId>> = BTreeMap::new();
    for &pid in selection.channels_by_partition.keys() {
        pids_by_spw.entry(spw_ids[&pid]).or_default().push(pid);
    }

    for (&spw_id, pids) in &pids_by_spw {
        let mut time_hists: BTreeMap<Key, ChannelHistogram> = BTreeMap::new();
        let mut freq_hists: BTreeMap<Key, ChannelHistogram> = BTreeMap::new();
        let mut active_keys: BTreeMap<Key, ()> = BTreeMap::new();

        for &pid in pids {
            run_rflag_pass1_partition(
                obs,
                selection,
                pid,
                spw_id,
                request,
                plan,
                policy,
                window_size,
                casa_arith,
                mjd0,
                &mut time_hists,
                &mut freq_hists,
                &mut active_keys,
                &mut tracker,
            )?;
        }

        let mut scaled_timedev = BTreeMap::new();
        let mut scaled_freqdev = BTreeMap::new();
        for &key in active_keys.keys() {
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
            if !write_flags {
                unscaled_timedev.insert(key, th_t);
                unscaled_freqdev.insert(key, th_f);
            }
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
            scaled_timedev.insert(key, st);
            scaled_freqdev.insert(key, sf);
        }
        time_hists.clear();
        freq_hists.clear();
        tracker.set_aggregate("rflag histograms", 0)?;

        if !write_flags {
            continue;
        }

        for &pid in pids {
            let mut totals = Pass2Totals {
                selected_rows: &mut selected_rows,
                changed_rows: &mut changed_rows,
                changed_samples: &mut changed_samples,
                flagged_samples: &mut flagged_samples,
                total_samples: &mut total_samples,
            };
            run_rflag_pass2_partition(
                obs,
                selection,
                pid,
                spw_id,
                request,
                plan,
                policy,
                window_size,
                casa_arith,
                mjd0,
                &scaled_timedev,
                &scaled_freqdev,
                session,
                &mut tracker,
                &mut totals,
            )?;
        }
    }

    if !write_flags {
        let (peak_memory, peak_total_bytes) = tracker.peak();
        return Ok(ObservationFlagReport {
            report: build_calculate_report(request, &unscaled_timedev, &unscaled_freqdev),
            plan: plan.clone(),
            peak_memory,
            peak_total_bytes,
        });
    }

    let (peak_memory, peak_total_bytes) = tracker.peak();
    Ok(ObservationFlagReport {
        report: FlagDataReport {
            mode: FlagDataMode::Rflag,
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

fn build_calculate_report(
    request: &FlagDataRequest,
    unscaled_timedev: &BTreeMap<Key, f64>,
    unscaled_freqdev: &BTreeMap<Key, f64>,
) -> FlagDataReport {
    let rep_t = if unscaled_timedev.is_empty() {
        None
    } else {
        Some(median(unscaled_timedev.values().copied().collect()))
    };
    let rep_f = if unscaled_freqdev.is_empty() {
        None
    } else {
        Some(median(unscaled_freqdev.values().copied().collect()))
    };
    let threshold_rows =
        |values: &BTreeMap<Key, f64>, scalar: Option<f64>, supplied: &BTreeMap<Key, f64>| {
            let mut rows = supplied.clone();
            if !scalar.is_some_and(|v| v > 0.0) {
                rows.extend(values.iter().map(|(&k, &v)| (k, v)));
            }
            rows.into_iter()
                .map(|((f, s), v)| [f64::from(f), f64::from(s), v])
                .collect::<Vec<_>>()
        };
    FlagDataReport {
        mode: FlagDataMode::Rflag,
        selected_rows: 0,
        changed_rows: 0,
        changed_samples: 0,
        flagged_samples: 0,
        total_samples: 0,
        backup_version: None,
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
        summary: None,
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "runs bounded Pass 1 histogram accumulation for one partition"
)]
fn run_rflag_pass1_partition(
    obs: &dyn Observation,
    selection: &ObservationSelection,
    pid: PartitionId,
    spw_id: i32,
    request: &FlagDataRequest,
    plan: &FlaggingPlan,
    policy: FlaggingRunPolicy,
    window_size: usize,
    casa_arith: bool,
    mjd0: MjdHighPrec,
    time_hists: &mut BTreeMap<Key, ChannelHistogram>,
    freq_hists: &mut BTreeMap<Key, ChannelHistogram>,
    active_keys: &mut BTreeMap<Key, ()>,
    tracker: &mut MemoryTracker,
) -> Result<(), FlaggingError> {
    let cat = obs.catalogue();
    let sel_chans = &selection.channels_by_partition[&pid];
    let entry = cat.partition(pid);
    let needs_model = matches!(
        request.data_column,
        FlagDataColumn::Residual | FlagDataColumn::ResidualData
    );
    if entry.data_group(&plan.data_group).is_none()
        || (needs_model && entry.data_group("model").is_none())
    {
        return Err(FlaggingError::MissingRflagColumn);
    }
    let kept_bls = selection.baseline_indices(pid);
    let corr_indices: Vec<usize> = selection
        .correlation_indices(pid)
        .map(<[usize]>::to_vec)
        .unwrap_or_else(|| (0..entry.correlations.len()).collect());
    let n_bl = kept_bls.len();
    let n_ch = sel_chans.len();
    let n_p = corr_indices.len();

    let eff_batch = super::streaming::effective_batch_bytes(
        obs,
        pid,
        &plan.data_group,
        rflag_roles(request),
        policy.batch_bytes,
    )?;
    let pass1_req = rflag_access_req(
        pid,
        &plan.data_group,
        entry.frequencies_hz.len(),
        eff_batch,
        request,
    );
    let mut model_trav = if needs_model {
        let m_req = AccessRequest {
            data_group: "model".to_string(),
            ..pass1_req.clone()
        };
        Some(
            obs.bind_read(&m_req)
                .map_err(|e| map_obs_error("<obs>".as_ref(), e))?,
        )
    } else {
        None
    };
    let mut trav = obs
        .bind_read(&pass1_req)
        .map_err(|e| map_obs_error("<obs>".as_ref(), e))?;
    let mut buf = BatchBuffers::default();
    let mut model_buf = BatchBuffers::default();
    let mut halo: VecDeque<RFlagTimeSlice> = VecDeque::with_capacity(window_size);
    let mut chunk_tracker = TimeChunkTracker::default();
    let mut scan_times_seen = 0usize;

    while let Some(ev) = trav
        .next(&mut buf)
        .map_err(|e| map_obs_error("<obs>".as_ref(), e))?
    {
        let ReadEvent::Batch(b) = ev else { continue };
        let has_model = sync_model_batch(&mut model_trav, &mut model_buf, b.times())?;
        let model_vals = if has_model {
            model_buf.batch().expect("synced model batch").group.values
        } else {
            None
        };
        let scans = b.scan.expect("scan");
        let flags = b.group.flags.expect("flags");
        let weights = b.group.weights.expect("weights");
        let vals = b.group.values;
        let in_b = b.samples_per_time();
        tracker.set_payload(
            "rflag pass1 payload",
            b.samples()
                * entry.frequencies_hz.len()
                * entry.correlations.len()
                * 12
                * if has_model { 2 } else { 1 },
        )?;

        for t in 0..b.times() {
            let field_id = b.field[t];
            let scan_id = scans[t];
            let mjd_s = b.time.seconds_since(t, mjd0);
            if !selection.field_selected(field_id)
                || !selection.scan_selected(cat, scan_id)
                || !selection.scan_intent_selected(cat, pid, scan_id)
                || !selection.time_selected(mjd_s)
            {
                continue;
            }
            let (cid, broke) = chunk_tracker.advance(field_id, scan_id, mjd_s, request);
            if broke {
                flush_pass1_halo(
                    &halo,
                    window_size,
                    scan_times_seen,
                    spw_id,
                    n_bl,
                    n_ch,
                    n_p,
                    casa_arith,
                    time_hists,
                    freq_hists,
                );
                halo.clear();
                scan_times_seen = 0;
            }
            scan_times_seen += 1;
            active_keys.insert((field_id.0 as i32, spw_id), ());

            let sl = extract_rflag_slice(
                0,
                t,
                in_b,
                cid,
                field_id,
                n_bl,
                sel_chans,
                &corr_indices,
                kept_bls,
                t,
                vals,
                model_vals,
                flags,
                weights,
                &b,
                pid,
                selection,
            );
            accumulate_spectral_for_slice(&sl, spw_id, n_bl, n_ch, n_p, casa_arith, freq_hists);
            halo.push_back(sl);
            if halo.len() == window_size {
                accumulate_time_window_stats(
                    halo.make_contiguous(),
                    spw_id,
                    n_bl,
                    n_ch,
                    n_p,
                    casa_arith,
                    time_hists,
                );
                halo.pop_front();
            }
            let halo_bytes = halo.len() * n_bl * n_ch * n_p * 10;
            tracker.set_masks("rflag pass1 halo", halo_bytes)?;
            let agg_bytes = (time_hists.len() + freq_hists.len()) * (n_ch * 16 + 32);
            tracker.set_aggregate("rflag histograms", agg_bytes)?;
        }
    }
    if !halo.is_empty() {
        flush_pass1_halo(
            &halo,
            window_size,
            scan_times_seen,
            spw_id,
            n_bl,
            n_ch,
            n_p,
            casa_arith,
            time_hists,
            freq_hists,
        );
        halo.clear();
    }
    tracker.release_partition_scratch()
}

#[expect(
    clippy::too_many_arguments,
    reason = "runs bounded Pass 2 sliding-halo flagging and patching for one partition"
)]
fn run_rflag_pass2_partition(
    obs: &dyn Observation,
    selection: &ObservationSelection,
    pid: PartitionId,
    spw_id: i32,
    request: &FlagDataRequest,
    plan: &FlaggingPlan,
    policy: FlaggingRunPolicy,
    window_size: usize,
    casa_arith: bool,
    mjd0: MjdHighPrec,
    scaled_timedev: &BTreeMap<Key, f64>,
    scaled_freqdev: &BTreeMap<Key, f64>,
    session: Option<&UpdateSession>,
    tracker: &mut MemoryTracker,
    totals: &mut Pass2Totals<'_>,
) -> Result<(), FlaggingError> {
    let cat = obs.catalogue();
    let sel_chans = &selection.channels_by_partition[&pid];
    let entry = cat.partition(pid);
    let kept_bls = selection.baseline_indices(pid);
    let corr_indices: Vec<usize> = selection
        .correlation_indices(pid)
        .map(<[usize]>::to_vec)
        .unwrap_or_else(|| (0..entry.correlations.len()).collect());
    let n_bl = kept_bls.len();
    let n_ch = sel_chans.len();
    let n_p = corr_indices.len();

    let eff_batch = super::streaming::effective_batch_bytes(
        obs,
        pid,
        &plan.data_group,
        rflag_roles(request),
        policy.batch_bytes,
    )?;
    let needs_model = matches!(
        request.data_column,
        FlagDataColumn::Residual | FlagDataColumn::ResidualData
    );
    let pass2_req = rflag_access_req(
        pid,
        &plan.data_group,
        entry.frequencies_hz.len(),
        eff_batch,
        request,
    );
    let mut model_trav = if needs_model {
        let m_req = AccessRequest {
            data_group: "model".to_string(),
            ..pass2_req.clone()
        };
        Some(
            obs.bind_read(&m_req)
                .map_err(|e| map_obs_error("<obs>".as_ref(), e))?,
        )
    } else {
        None
    };
    let mut updater = session
        .map(|s| s.updater(&pass2_req, &[0]))
        .transpose()
        .map_err(|e| map_obs_error("<obs>".as_ref(), e))?;
    let mut trav = obs
        .bind_read(&pass2_req)
        .map_err(|e| map_obs_error("<obs>".as_ref(), e))?;
    let mut buf = BatchBuffers::default();
    let mut model_buf = BatchBuffers::default();
    let mut pass2 = RflagPass2State {
        halo: VecDeque::with_capacity(window_size),
        pending_batches: VecDeque::new(),
        growtime: (request.extendflags && request.extension_enabled)
            .then(|| GrowtimeTracker::new(n_bl, n_ch, n_p)),
        chunks: TimeChunkTracker::default(),
        scan_times_seen: 0,
        batch_ord: 0,
    };

    while let Some(ev) = trav
        .next(&mut buf)
        .map_err(|e| map_obs_error("<obs>".as_ref(), e))?
    {
        let ReadEvent::Batch(b) = ev else { continue };
        let has_model = sync_model_batch(&mut model_trav, &mut model_buf, b.times())?;
        let model_vals = if has_model {
            model_buf.batch().expect("synced model batch").group.values
        } else {
            None
        };
        process_rflag_pass2_batch(
            &b,
            model_vals,
            has_model,
            cat,
            selection,
            pid,
            spw_id,
            window_size,
            casa_arith,
            mjd0,
            request,
            scaled_timedev,
            scaled_freqdev,
            &mut updater,
            tracker,
            totals,
            &mut pass2,
        )?;
    }

    if !pass2.halo.is_empty() {
        finalize_pass2_halo(
            &mut pass2.halo,
            window_size,
            pass2.scan_times_seen,
            spw_id,
            n_bl,
            n_ch,
            n_p,
            sel_chans,
            &corr_indices,
            kept_bls,
            request,
            scaled_timedev,
            scaled_freqdev,
            &mut pass2.pending_batches,
            pass2.growtime.as_mut(),
            totals,
        );
        flush_completed_batches(
            &mut pass2.pending_batches,
            &mut updater,
            tracker,
            "rflag pending batch masks",
        )?;
    }
    if let Some(up) = updater.take() {
        let rep = up
            .finish()
            .map_err(|e| map_obs_error("<obs>".as_ref(), e))?;
        tracker.set_queued("updater finish held bytes", rep.held_bytes)?;
    }
    if let Some(mut gt) = pass2.growtime {
        gt.flush_chunk();
        tracker.set_aggregate("rflag growtime state", gt.held_bytes())?;
        if !gt.chunks.is_empty() {
            apply_rflag_growtime_pass(
                obs,
                selection,
                pid,
                &plan.data_group,
                sel_chans,
                &corr_indices,
                kept_bls,
                mjd0,
                request,
                &gt.chunks,
                session,
                eff_batch,
                tracker,
                totals,
            )?;
        }
    }
    tracker.release_partition_scratch()
}

fn sync_model_batch(
    model_trav: &mut Option<casa_observation::Traversal<'_>>,
    model_buf: &mut BatchBuffers,
    expected_times: usize,
) -> Result<bool, FlaggingError> {
    let Some(m_trav) = model_trav else {
        return Ok(false);
    };
    loop {
        match m_trav
            .next(model_buf)
            .map_err(|e| map_obs_error("<obs>".as_ref(), e))?
        {
            Some(ReadEvent::Batch(mb)) => {
                if mb.times() != expected_times {
                    return Err(FlaggingError::MutateFlags {
                        path: "<obs>".to_string(),
                        reason: "model traversal batch size diverged from visibility batch"
                            .to_string(),
                    });
                }
                return Ok(true);
            }
            Some(_) => continue,
            None => {
                return Err(FlaggingError::MutateFlags {
                    path: "<obs>".to_string(),
                    reason: "model traversal ended before visibility traversal".to_string(),
                });
            }
        }
    }
}

struct RflagPass2State {
    halo: VecDeque<RFlagTimeSlice>,
    pending_batches: VecDeque<PendingBatchPatch>,
    growtime: Option<GrowtimeTracker>,
    chunks: TimeChunkTracker,
    scan_times_seen: usize,
    batch_ord: usize,
}

#[expect(
    clippy::too_many_arguments,
    reason = "processes one delivered batch during RFlag Pass 2"
)]
fn process_rflag_pass2_batch(
    b: &casa_observation::VisibilityBatch<'_>,
    model_vals: Option<ndarray::ArrayView3<'_, Complex32>>,
    has_model: bool,
    cat: &casa_observation::Catalogue,
    selection: &ObservationSelection,
    pid: PartitionId,
    spw_id: i32,
    window_size: usize,
    casa_arith: bool,
    mjd0: MjdHighPrec,
    request: &FlagDataRequest,
    scaled_timedev: &BTreeMap<Key, f64>,
    scaled_freqdev: &BTreeMap<Key, f64>,
    updater: &mut Option<Box<dyn Updater + '_>>,
    tracker: &mut MemoryTracker,
    totals: &mut Pass2Totals<'_>,
    state: &mut RflagPass2State,
) -> Result<(), FlaggingError> {
    let entry = cat.partition(pid);
    let sel_chans = &selection.channels_by_partition[&pid];
    let kept_bls = selection.baseline_indices(pid);
    let corr_indices: Vec<usize> = selection
        .correlation_indices(pid)
        .map(<[usize]>::to_vec)
        .unwrap_or_else(|| (0..entry.correlations.len()).collect());
    let (n_bl, n_ch, n_p) = (kept_bls.len(), sel_chans.len(), corr_indices.len());
    let shape = b.shape();
    let cur_ord = state.batch_ord;
    state.batch_ord += 1;
    state.pending_batches.push_back(PendingBatchPatch {
        batch_ord: cur_ord,
        address: b.address(),
        mask: ndarray::Array3::from_elem((shape[0], shape[1], shape[2]), false),
        any_changed: false,
        released_times: 0,
        total_times: b.times(),
    });
    update_pending_queued(&state.pending_batches, tracker, "rflag pending batch masks")?;
    tracker.set_payload(
        "rflag pass2 payload",
        b.samples()
            * entry.frequencies_hz.len()
            * entry.correlations.len()
            * 12
            * if has_model { 2 } else { 1 },
    )?;
    let (scans, flags, weights) = (
        b.scan.expect("scan"),
        b.group.flags.expect("flags"),
        b.group.weights.expect("weights"),
    );
    let (vals, in_b) = (b.group.values, b.samples_per_time());
    let slice_bytes = n_bl * n_ch * n_p * 12;
    for t in 0..b.times() {
        let (field_id, scan_id, mjd_s) = (b.field[t], scans[t], b.time.seconds_since(t, mjd0));
        if !selection.field_selected(field_id)
            || !selection.scan_selected(cat, scan_id)
            || !selection.scan_intent_selected(cat, pid, scan_id)
            || !selection.time_selected(mjd_s)
        {
            mark_skipped_time(&mut state.pending_batches, cur_ord);
            flush_completed_batches(
                &mut state.pending_batches,
                updater,
                tracker,
                "rflag pending batch masks",
            )?;
            continue;
        }
        let (cid, broke) = state.chunks.advance(field_id, scan_id, mjd_s, request);
        if broke {
            finalize_pass2_halo(
                &mut state.halo,
                window_size,
                state.scan_times_seen,
                spw_id,
                n_bl,
                n_ch,
                n_p,
                sel_chans,
                &corr_indices,
                kept_bls,
                request,
                scaled_timedev,
                scaled_freqdev,
                &mut state.pending_batches,
                state.growtime.as_mut(),
                totals,
            );
            flush_completed_batches(
                &mut state.pending_batches,
                updater,
                tracker,
                "rflag pending batch masks",
            )?;
            state.scan_times_seen = 0;
        }
        state.scan_times_seen += 1;
        let sl = extract_rflag_slice(
            cur_ord,
            t,
            in_b,
            cid,
            field_id,
            n_bl,
            sel_chans,
            &corr_indices,
            kept_bls,
            t,
            vals,
            model_vals,
            flags,
            weights,
            b,
            pid,
            selection,
        );
        state.halo.push_back(sl);
        if state.halo.len() == window_size {
            flag_time_window_on_halo(
                state.halo.make_contiguous(),
                spw_id,
                n_bl,
                n_ch,
                n_p,
                scaled_timedev,
                casa_arith,
            );
            let mut done = state.halo.pop_front().expect("nonempty halo");
            flag_spectral_on_slice(
                &mut done,
                spw_id,
                n_bl,
                n_ch,
                n_p,
                request,
                scaled_freqdev,
                casa_arith,
            );
            commit_slice_to_pending(
                &done,
                n_bl,
                n_ch,
                n_p,
                sel_chans,
                &corr_indices,
                kept_bls,
                request,
                &mut state.pending_batches,
                state.growtime.as_mut(),
                totals,
            );
            flush_completed_batches(
                &mut state.pending_batches,
                updater,
                tracker,
                "rflag pending batch masks",
            )?;
        }
        tracker.set_masks("rflag pass2 halo", state.halo.len() * slice_bytes)?;
        if let Some(gt) = &state.growtime {
            tracker.set_aggregate("rflag growtime state", gt.held_bytes())?;
        }
    }
    Ok(())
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
    reason = "extracts compact per-time slice for RFlag"
)]
fn extract_rflag_slice(
    batch_ord: usize,
    sample_base_t: usize,
    in_b: usize,
    chunk_id: usize,
    field_id: FieldId,
    n_bl: usize,
    sel_chans: &[usize],
    corr_indices: &[usize],
    kept_bls: &[usize],
    t: usize,
    vals: Option<ndarray::ArrayView3<'_, Complex32>>,
    model_vals: Option<ndarray::ArrayView3<'_, Complex32>>,
    flags: ndarray::ArrayView3<'_, bool>,
    weights: ndarray::ArrayView3<'_, f32>,
    b: &casa_observation::VisibilityBatch<'_>,
    pid: PartitionId,
    selection: &ObservationSelection,
) -> RFlagTimeSlice {
    let n_ch = sel_chans.len();
    let n_p = corr_indices.len();
    let len = n_bl * n_ch * n_p;
    let mut out_v = vec![Complex32::new(0.0, 0.0); len];
    let mut out_fl = vec![false; len];
    let mut out_ok = vec![false; len];
    for (ob, &ib) in kept_bls.iter().enumerate() {
        let s = t * in_b + ib;
        let row_ok = any_finite_weight(weights, s, sel_chans, corr_indices)
            && (selection.uv_intervals.is_none()
                || b.group.uvw.is_none_or(|uvw| {
                    let m = uvw.metres();
                    selection.uv_selected(pid, m[[s, 0]], m[[s, 1]])
                }));
        for (ci, &ch) in sel_chans.iter().enumerate() {
            for (pi, &corr) in corr_indices.iter().enumerate() {
                let idx = (ob * n_ch + ci) * n_p + pi;
                let w = weights[[s, ch, corr]];
                let ok = row_ok && w.is_finite();
                let z = vals.map_or(Complex32::new(w, 0.0), |v| {
                    if let Some(mv) = model_vals {
                        v[[s, ch, corr]] - mv[[s, ch, corr]]
                    } else {
                        v[[s, ch, corr]]
                    }
                });
                let ok_val = ok && z.is_finite();
                out_ok[idx] = ok;
                out_v[idx] = if ok_val { z } else { Complex32::new(0.0, 0.0) };
                out_fl[idx] = !ok_val || flags[[s, ch, corr]];
            }
        }
    }
    RFlagTimeSlice {
        batch_ord,
        sample_base_t,
        in_b,
        chunk_id,
        field_id,
        vals: out_v,
        flags: out_fl,
        valid: out_ok,
        out_flags: vec![false; len],
    }
}

fn accumulate_time_window_stats(
    slices: &[RFlagTimeSlice],
    spw_id: i32,
    n_bl: usize,
    n_ch: usize,
    n_p: usize,
    casa_arith: bool,
    time_hists: &mut BTreeMap<Key, ChannelHistogram>,
) {
    let field_id = slices[0].field_id.0 as i32;
    let hist = time_hists
        .entry((field_id, spw_id))
        .or_insert_with(|| ChannelHistogram::new(n_ch));
    for ob in 0..n_bl {
        for pi in 0..n_p {
            for ci in 0..n_ch {
                let mut count = 0usize;
                let (mut sr, mut si, mut ssr, mut ssi) = (0.0, 0.0, 0.0, 0.0);
                for sl in slices {
                    let k = (ob * n_ch + ci) * n_p + pi;
                    if sl.flags[k] {
                        continue;
                    }
                    count += 1;
                    let (r, im) = (f64::from(sl.vals[k].re), f64::from(sl.vals[k].im));
                    sr += r;
                    si += im;
                    ssr += r * r;
                    ssi += im * im;
                }
                if count == 0 {
                    if !casa_arith {
                        hist.add(ci, 0.0);
                    }
                    continue;
                }
                let n = count as f64;
                let vr = (ssr / n - (sr / n).powi(2)).max(0.0);
                let vi = (ssi / n - (si / n).powi(2)).max(0.0);
                hist.add(ci, (vr + vi).sqrt());
            }
        }
    }
}

fn accumulate_spectral_for_slice(
    sl: &RFlagTimeSlice,
    spw_id: i32,
    n_bl: usize,
    n_ch: usize,
    n_p: usize,
    casa_arith: bool,
    freq_hists: &mut BTreeMap<Key, ChannelHistogram>,
) {
    let key = (sl.field_id.0 as i32, spw_id);
    let hist = freq_hists
        .entry(key)
        .or_insert_with(|| ChannelHistogram::new(n_ch));
    let mut reals = Vec::with_capacity(n_ch);
    let mut imags = Vec::with_capacity(n_ch);
    for ob in 0..n_bl {
        for pi in 0..n_p {
            reals.clear();
            imags.clear();
            for ci in 0..n_ch {
                let k = (ob * n_ch + ci) * n_p + pi;
                if !sl.flags[k] {
                    reals.push(f64::from(sl.vals[k].re));
                    imags.push(f64::from(sl.vals[k].im));
                }
            }
            if reals.is_empty() {
                continue;
            }
            let avg_r = median_in_place(&mut reals);
            let avg_i = median_in_place(&mut imags);
            let _ = casa_arith;
            for ci in 0..n_ch {
                let k = (ob * n_ch + ci) * n_p + pi;
                if !sl.flags[k] {
                    hist.add(ci, (f64::from(sl.vals[k].re) - avg_r).abs());
                    hist.add(ci, (f64::from(sl.vals[k].im) - avg_i).abs());
                }
            }
        }
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "flushes remaining tail slices on scan/chunk boundary"
)]
fn flush_pass1_halo(
    halo: &VecDeque<RFlagTimeSlice>,
    window_size: usize,
    scan_times_seen: usize,
    spw_id: i32,
    n_bl: usize,
    n_ch: usize,
    n_p: usize,
    casa_arith: bool,
    time_hists: &mut BTreeMap<Key, ChannelHistogram>,
    freq_hists: &mut BTreeMap<Key, ChannelHistogram>,
) {
    if scan_times_seen < window_size && !halo.is_empty() {
        let len = halo.len();
        let cont: Vec<_> = halo.iter().cloned().collect();
        for center in 0..len {
            if let Some((a, b)) = rflag_time_window_at(len, window_size, center) {
                accumulate_time_window_stats(
                    &cont[a..=b],
                    spw_id,
                    n_bl,
                    n_ch,
                    n_p,
                    casa_arith,
                    time_hists,
                );
            }
        }
    }
    let _ = freq_hists;
}

#[expect(
    clippy::too_many_arguments,
    reason = "evaluates spectral deviations on one integration slice"
)]
fn flag_spectral_on_slice(
    sl: &mut RFlagTimeSlice,
    spw_id: i32,
    n_bl: usize,
    n_ch: usize,
    n_p: usize,
    request: &FlagDataRequest,
    scaled_freqdev: &BTreeMap<Key, f64>,
    casa_arith: bool,
) {
    let key = (sl.field_id.0 as i32, spw_id);
    let freqdev = scaled_freqdev.get(&key).copied().unwrap_or(f64::INFINITY);
    if freqdev < 0.0 && casa_arith {
        return;
    }
    let mut reals = Vec::with_capacity(n_ch);
    let mut imags = Vec::with_capacity(n_ch);
    let mut r_res = Vec::with_capacity(n_ch);
    let mut i_res = Vec::with_capacity(n_ch);
    for ob in 0..n_bl {
        for pi in 0..n_p {
            reals.clear();
            imags.clear();
            for ci in 0..n_ch {
                let k = (ob * n_ch + ci) * n_p + pi;
                if !(sl.flags[k] || sl.out_flags[k]) {
                    reals.push(f64::from(sl.vals[k].re));
                    imags.push(f64::from(sl.vals[k].im));
                }
            }
            if reals.is_empty() {
                continue;
            }
            let avg_r = median_in_place(&mut reals);
            let avg_i = median_in_place(&mut imags);
            r_res.clear();
            i_res.clear();
            for ci in 0..n_ch {
                let k = (ob * n_ch + ci) * n_p + pi;
                if !(sl.flags[k] || sl.out_flags[k]) {
                    let dr = f64::from(sl.vals[k].re) - avg_r;
                    let di = f64::from(sl.vals[k].im) - avg_i;
                    r_res.push(if casa_arith { dr } else { dr.abs() });
                    i_res.push(if casa_arith { di } else { di.abs() });
                }
            }
            let std_r = 1.4826 * median_in_place(&mut r_res);
            let std_i = 1.4826 * median_in_place(&mut i_res);
            let flag_all = std_r > request.spectralmax
                || std_i > request.spectralmax
                || std_r < request.spectralmin
                || std_i < request.spectralmin;
            for ci in 0..n_ch {
                let k = (ob * n_ch + ci) * n_p + pi;
                if sl.flags[k] || sl.out_flags[k] {
                    continue;
                }
                let dev_r = rflag_clamped_deviation((f64::from(sl.vals[k].re) - avg_r).abs(), 0.0);
                let dev_i = rflag_clamped_deviation((f64::from(sl.vals[k].im) - avg_i).abs(), 0.0);
                if flag_all || dev_r > freqdev || dev_i > freqdev {
                    sl.out_flags[k] = true;
                }
            }
        }
    }
}

fn flag_time_window_on_halo(
    slices: &mut [RFlagTimeSlice],
    spw_id: i32,
    n_bl: usize,
    n_ch: usize,
    n_p: usize,
    scaled_timedev: &BTreeMap<Key, f64>,
    casa_arith: bool,
) {
    let field_id = slices[0].field_id.0 as i32;
    let timedev = scaled_timedev
        .get(&(field_id, spw_id))
        .copied()
        .unwrap_or(f64::INFINITY);
    if timedev < 0.0 && casa_arith {
        return;
    }
    for ob in 0..n_bl {
        for pi in 0..n_p {
            for ci in 0..n_ch {
                let k = (ob * n_ch + ci) * n_p + pi;
                let mut count = 0usize;
                let (mut sr, mut si, mut ssr, mut ssi) = (0.0, 0.0, 0.0, 0.0);
                for sl in slices.iter() {
                    if sl.flags[k] {
                        continue;
                    }
                    count += 1;
                    let r = f64::from(sl.vals[k].re);
                    let im = f64::from(sl.vals[k].im);
                    sr += r;
                    si += im;
                    ssr += r * r;
                    ssi += im * im;
                }
                let dev = if count == 0 {
                    if casa_arith { None } else { Some(0.0) }
                } else {
                    let n = count as f64;
                    let vr = (ssr / n - (sr / n).powi(2)).max(0.0);
                    let vi = (ssi / n - (si / n).powi(2)).max(0.0);
                    Some((vr + vi).sqrt())
                };
                if dev.is_some_and(|d| d > timedev) {
                    for sl in slices.iter_mut() {
                        if !sl.flags[k] {
                            sl.out_flags[k] = true;
                        }
                    }
                }
            }
        }
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "drains trailing Pass 2 halo entries cleanly"
)]
fn finalize_pass2_halo(
    halo: &mut VecDeque<RFlagTimeSlice>,
    window_size: usize,
    scan_times_seen: usize,
    spw_id: i32,
    n_bl: usize,
    n_ch: usize,
    n_p: usize,
    sel_chans: &[usize],
    corr_indices: &[usize],
    kept_bls: &[usize],
    request: &FlagDataRequest,
    scaled_timedev: &BTreeMap<Key, f64>,
    scaled_freqdev: &BTreeMap<Key, f64>,
    pending_batches: &mut VecDeque<PendingBatchPatch>,
    mut growtime: Option<&mut GrowtimeTracker>,
    totals: &mut Pass2Totals<'_>,
) {
    if scan_times_seen < window_size && !halo.is_empty() {
        let len = halo.len();
        let cont = halo.make_contiguous();
        for center in 0..len {
            if let Some((a, b)) = rflag_time_window_at(len, window_size, center) {
                flag_time_window_on_halo(
                    &mut cont[a..=b],
                    spw_id,
                    n_bl,
                    n_ch,
                    n_p,
                    scaled_timedev,
                    request.casa_row_selection,
                );
            }
        }
    }
    while let Some(mut done) = halo.pop_front() {
        flag_spectral_on_slice(
            &mut done,
            spw_id,
            n_bl,
            n_ch,
            n_p,
            request,
            scaled_freqdev,
            request.casa_row_selection,
        );
        commit_slice_to_pending(
            &done,
            n_bl,
            n_ch,
            n_p,
            sel_chans,
            corr_indices,
            kept_bls,
            request,
            pending_batches,
            growtime.as_deref_mut(),
            totals,
        );
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "writes finalized slice flags into PendingBatchPatch"
)]
fn commit_slice_to_pending(
    sl: &RFlagTimeSlice,
    n_bl: usize,
    n_ch: usize,
    n_p: usize,
    sel_chans: &[usize],
    corr_indices: &[usize],
    kept_bls: &[usize],
    request: &FlagDataRequest,
    pending_batches: &mut VecDeque<PendingBatchPatch>,
    mut growtime: Option<&mut GrowtimeTracker>,
    totals: &mut Pass2Totals<'_>,
) {
    let mut final_flags = sl.flags.clone();
    for (dst, &out_fl) in final_flags.iter_mut().zip(&sl.out_flags) {
        *dst |= out_fl;
    }
    if request.extendflags && request.extension_enabled {
        for ob in 0..n_bl {
            let start = ob * n_ch * n_p;
            let end = start + n_ch * n_p;
            let valid = &sl.valid[start..end];
            let orig = &sl.flags[start..end];
            let mut newly = sl.out_flags[start..end].to_vec();
            for pi in 0..n_p {
                let (fl, tot) = (0..n_ch).fold((0usize, 0usize), |(fl, tot), ci| {
                    let k = ci * n_p + pi;
                    if valid[k] {
                        (fl + usize::from(newly[k]), tot + 1)
                    } else {
                        (fl, tot)
                    }
                });
                if tot > 0 && 100.0 * fl as f64 / tot as f64 >= 80.0 {
                    for ci in 0..n_ch {
                        let k = ci * n_p + pi;
                        if valid[k] {
                            newly[k] = true;
                        }
                    }
                }
            }
            if let Some(gt) = growtime.as_deref_mut() {
                gt.record_slice(sl.chunk_id, ob, valid, &newly);
            }
            for ci in 0..n_ch {
                if (0..n_p).any(|pi| {
                    let k = ci * n_p + pi;
                    valid[k] && (orig[k] || newly[k])
                }) {
                    for pi in 0..n_p {
                        let k = ci * n_p + pi;
                        if valid[k] {
                            final_flags[start + k] = true;
                        }
                    }
                }
            }
        }
    }
    let Some(target) = pending_batches
        .iter_mut()
        .find(|b| b.batch_ord == sl.batch_ord)
    else {
        return;
    };
    for (ob, &ib) in kept_bls.iter().enumerate() {
        let s = sl.sample_base_t * sl.in_b + ib;
        let has_valid =
            (0..n_ch).any(|ci| (0..n_p).any(|pi| sl.valid[(ob * n_ch + ci) * n_p + pi]));
        if !has_valid {
            continue;
        }
        *totals.selected_rows += 1;
        let mut row_changed = false;
        for (ci, &ch) in sel_chans.iter().enumerate() {
            for (pi, &corr) in corr_indices.iter().enumerate() {
                let idx = (ob * n_ch + ci) * n_p + pi;
                if !sl.valid[idx] {
                    continue;
                }
                let orig = sl.flags[idx];
                let new_fl = final_flags[idx];
                *totals.total_samples += 1;
                if new_fl && !orig {
                    target.mask[[s, ch, corr]] = true;
                    target.any_changed = true;
                    *totals.changed_samples += 1;
                    row_changed = true;
                }
                *totals.flagged_samples += usize::from(orig || new_fl);
            }
        }
        if row_changed {
            *totals.changed_rows += 1;
        }
    }
    target.released_times += 1;
}

fn rflag_roles(request: &FlagDataRequest) -> Roles {
    Roles {
        values: !matches!(
            request.data_column,
            FlagDataColumn::Weight | FlagDataColumn::WeightSpectrum
        ),
        flags: true,
        weights: true,
        uvw: request
            .selection
            .uvrange
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty() && s.trim() != "*"),
        time_centroid: false,
        interval: false,
        exposure: false,
        scan: true,
    }
}

fn rflag_access_req(
    pid: PartitionId,
    data_group: &str,
    n_ch: usize,
    batch_bytes: usize,
    request: &FlagDataRequest,
) -> AccessRequest {
    AccessRequest {
        partitions: vec![pid],
        data_group: data_group.to_string(),
        roles: rflag_roles(request),
        channels: 0..n_ch,
        times: TimeSelection::All,
        fields: casa_observation::FieldSelection::All,
        weights: WeightRequest::Stored,
        correlations: CorrelationRequest::ALL,
        grouping: Grouping::None,
        batch_bytes,
    }
}
