// SPDX-License-Identifier: LGPL-3.0-or-later
//! Single-pass chunk-buffered, fragment-invariant `flagdata(mode="tfcrop")` over [`casa_observation`].

use std::collections::VecDeque;

use casa_core::measures::MjdHighPrec;
use casa_ms::observation_io::UpdateSession;
use casa_ms::observation_io::selection::ObservationSelection;
use casa_observation::{
    AccessRequest, BatchBuffers, CorrelationRequest, Grouping, Observation, PartitionId, ReadEvent,
    Roles, TimeSelection, WeightRequest,
};
use ndarray::{Array3, ArrayView3};
use num_complex::Complex32;

use crate::flagging::tfcrop::{
    TfcropDirection, TfcropFit, tfcrop_fit_piecewise_poly, tfcrop_std_about_mean,
    tfcrop_window_flags,
};
use crate::{
    FlagDataColumn, FlagDataMode, FlagDataReport, FlagDataRequest, FlaggingError, TfcropOptions,
};

use super::memory::{FlaggingRunPolicy, MemoryTracker, ObservationFlagReport};
use super::plan::FlaggingPlan;
use super::{
    PendingBatchPatch, TimeChunkTracker, any_finite_weight, flush_completed_batches, map_obs_error,
    mark_skipped_time, sync_model_batch, update_pending_queued,
};

/// Per-baseline amplitude/flag time series buffered ONLY for one logical chunk.
struct BaselineChunk {
    n_times: usize,
    amps: Vec<f32>,   // [t * n_ch * n_p + ci * n_p + pi]
    flags: Vec<bool>, // [t * n_ch * n_p + ci * n_p + pi]
    valid: Vec<bool>, // false for unselected / NaN weight
    row_ok: Vec<bool>,
}

impl BaselineChunk {
    fn clear(&mut self) {
        self.n_times = 0;
        self.amps.clear();
        self.flags.clear();
        self.valid.clear();
        self.row_ok.clear();
    }

    fn byte_len(&self) -> usize {
        self.amps.len() * 6 + self.row_ok.len()
    }
}

struct ChunkSlot {
    batch_ord: usize,
    t: usize,
    in_b: usize,
}

#[derive(Default)]
struct TfcropTotals {
    selected_rows: usize,
    changed_rows: usize,
    changed_samples: usize,
    flagged_samples: usize,
    total_samples: usize,
}

pub(crate) fn run_tfcrop(
    obs: &dyn Observation,
    selection: &ObservationSelection,
    request: &FlagDataRequest,
    plan: &FlaggingPlan,
    write_flags: bool,
    policy: FlaggingRunPolicy,
    session: Option<&UpdateSession>,
) -> Result<ObservationFlagReport, FlaggingError> {
    let mut tracker = MemoryTracker::new(policy.budget_bytes);
    let Some(tfcrop_opts) = request.tfcrop else {
        let (peak_memory, peak_total_bytes) = tracker.peak();
        return Ok(ObservationFlagReport {
            report: empty_report(),
            plan: plan.clone(),
            peak_memory,
            peak_total_bytes,
        });
    };

    let cat = obs.catalogue();
    let mjd0 = MjdHighPrec::new(0.0, 0.0);
    let mut totals = TfcropTotals::default();
    let needs_model = matches!(
        request.data_column,
        FlagDataColumn::Residual | FlagDataColumn::ResidualData
    );

    let all_pids: Vec<PartitionId> = selection.channels_by_partition.keys().copied().collect();
    let mut shared_updater = if write_flags {
        super::bind_uniform_updater(
            obs,
            session,
            &all_pids,
            &plan.data_group,
            tfcrop_roles(request),
            policy.batch_bytes,
        )?
    } else {
        None
    };

    for (&pid, sel_chans) in &selection.channels_by_partition {
        let entry = cat.partition(pid);
        if entry.data_group(&plan.data_group).is_none()
            || (needs_model && entry.data_group("model").is_none())
        {
            return Err(FlaggingError::MissingTfcropColumn);
        }
        let kept_bls = selection.baseline_indices(pid);
        let corr_indices: Vec<usize> = selection
            .correlation_indices(pid)
            .map(<[usize]>::to_vec)
            .unwrap_or_else(|| (0..entry.correlations.len()).collect());

        let eff_batch = super::streaming::effective_batch_bytes(
            obs,
            pid,
            &plan.data_group,
            tfcrop_roles(request),
            policy.batch_bytes,
        )?;

        run_tfcrop_partition(
            obs,
            selection,
            pid,
            request,
            plan,
            tfcrop_opts,
            write_flags,
            needs_model,
            session,
            &mut shared_updater,
            eff_batch,
            sel_chans,
            kept_bls,
            &corr_indices,
            mjd0,
            &mut tracker,
            &mut totals,
        )?;
    }

    if let Some(up) = shared_updater.take() {
        let rep = up
            .finish()
            .map_err(|e| map_obs_error("<obs>".as_ref(), e))?;
        tracker.set_queued("updater finish held bytes", rep.held_bytes)?;
    }
    let (peak_memory, peak_total_bytes) = tracker.peak();
    Ok(ObservationFlagReport {
        report: FlagDataReport {
            mode: FlagDataMode::Tfcrop,
            selected_rows: totals.selected_rows,
            changed_rows: totals.changed_rows,
            changed_samples: totals.changed_samples,
            flagged_samples: totals.flagged_samples,
            total_samples: totals.total_samples,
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

fn empty_report() -> FlagDataReport {
    FlagDataReport {
        mode: FlagDataMode::Tfcrop,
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
    }
}

fn record_tfcrop_queued(
    pending: &VecDeque<PendingBatchPatch>,
    updater_window_bytes: usize,
    tracker: &mut MemoryTracker,
) -> Result<(), FlaggingError> {
    if updater_window_bytes == 0 {
        return Ok(());
    }
    let pending_bytes: usize = pending.iter().map(|b| b.mask.len() + 128).sum();
    tracker.set_queued(
        "tfcrop pending + updater window",
        pending_bytes + updater_window_bytes,
    )
}

#[expect(
    clippy::too_many_arguments,
    reason = "streams single-pass chunk-buffered TFCrop over one partition"
)]
fn run_tfcrop_partition<'s>(
    obs: &dyn Observation,
    selection: &ObservationSelection,
    pid: PartitionId,
    request: &FlagDataRequest,
    plan: &FlaggingPlan,
    tfcrop_opts: TfcropOptions,
    write_flags: bool,
    needs_model: bool,
    session: Option<&'s UpdateSession>,
    shared_updater: &mut Option<Box<dyn casa_observation::Updater + 's>>,
    eff_batch: usize,
    sel_chans: &[usize],
    kept_bls: &[usize],
    corr_indices: &[usize],
    mjd0: MjdHighPrec,
    tracker: &mut MemoryTracker,
    totals: &mut TfcropTotals,
) -> Result<(), FlaggingError> {
    let cat = obs.catalogue();
    let entry = cat.partition(pid);
    let n_bl = kept_bls.len();
    let req = tfcrop_access_req(
        pid,
        &plan.data_group,
        entry.frequencies_hz.len(),
        eff_batch,
        request,
    );
    let mut model_trav = if needs_model {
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
    let mut local_updater = if write_flags && shared_updater.is_none() {
        session
            .map(|s| s.updater(&req, &[0]))
            .transpose()
            .map_err(|e| map_obs_error("<obs>".as_ref(), e))?
    } else {
        None
    };
    let updater = if shared_updater.is_some() {
        shared_updater
    } else {
        &mut local_updater
    };
    let updater_window_bytes = if updater.is_some() {
        kept_bls.len() * entry.frequencies_hz.len() * entry.correlations.len()
    } else {
        0
    };
    let mut trav = obs
        .bind_read(&req)
        .map_err(|e| map_obs_error("<obs>".as_ref(), e))?;
    let mut buf = BatchBuffers::default();
    let mut model_buf = BatchBuffers::default();
    let mut chunks = TimeChunkTracker::default();
    let mut active_chunk: Vec<BaselineChunk> = (0..n_bl)
        .map(|_| BaselineChunk {
            n_times: 0,
            amps: Vec::new(),
            flags: Vec::new(),
            valid: Vec::new(),
            row_ok: Vec::new(),
        })
        .collect();
    let mut chunk_slots: Vec<ChunkSlot> = Vec::new();
    let mut pending_batches: VecDeque<PendingBatchPatch> = VecDeque::new();
    let mut batch_ord = 0usize;
    record_tfcrop_queued(&pending_batches, updater_window_bytes, tracker)?;

    while let Some(ev) = trav
        .next(&mut buf)
        .map_err(|e| map_obs_error("<obs>".as_ref(), e))?
    {
        let ReadEvent::Batch(b) = ev else {
            continue;
        };
        let has_model = sync_model_batch(&mut model_trav, &mut model_buf, b.times())?;
        let model_vals = if has_model {
            model_buf.batch().expect("synced model batch").group.values
        } else {
            None
        };

        let cur_ord = batch_ord;
        batch_ord += 1;
        let shape = b.shape();
        pending_batches.push_back(PendingBatchPatch {
            batch_ord: cur_ord,
            address: b.address(),
            mask: Array3::from_elem((shape[0], shape[1], shape[2]), false),
            any_changed: false,
            released_times: 0,
            total_times: b.times(),
        });
        update_pending_queued(&pending_batches, tracker, "tfcrop pending batch masks")?;
        record_tfcrop_queued(&pending_batches, updater_window_bytes, tracker)?;

        let scans = b.scan.expect("scan");
        let weights = b.group.weights.expect("weights");
        let flags = b.group.flags.expect("flags");
        let values = b.group.values;
        let in_b = b.samples_per_time();
        let batch_bytes = b.samples()
            * entry.frequencies_hz.len()
            * entry.correlations.len()
            * 12
            * if has_model { 2 } else { 1 };

        for t in 0..b.times() {
            let mjd_s = b.time.seconds_since(t, mjd0);
            if !selection.field_selected(b.field[t])
                || !selection.scan_selected(cat, scans[t])
                || !selection.scan_intent_selected(cat, pid, scans[t])
                || !selection.time_selected(mjd_s)
            {
                mark_skipped_time(&mut pending_batches, cur_ord);
                flush_completed_batches(
                    &mut pending_batches,
                    updater,
                    tracker,
                    "tfcrop pending batch masks",
                )?;
                record_tfcrop_queued(&pending_batches, updater_window_bytes, tracker)?;
                continue;
            }
            let (_, broke) = chunks.advance(b.field[t], scans[t], mjd_s, request);
            if broke {
                fit_and_apply_chunk(
                    &mut active_chunk,
                    &mut chunk_slots,
                    sel_chans,
                    corr_indices,
                    kept_bls,
                    request,
                    tfcrop_opts,
                    &mut pending_batches,
                    tracker,
                    totals,
                )?;
                flush_completed_batches(
                    &mut pending_batches,
                    updater,
                    tracker,
                    "tfcrop pending batch masks",
                )?;
                record_tfcrop_queued(&pending_batches, updater_window_bytes, tracker)?;
            }

            append_time_to_chunk(
                &mut active_chunk,
                &b,
                pid,
                t,
                in_b,
                sel_chans,
                kept_bls,
                corr_indices,
                selection,
                values,
                model_vals,
                flags,
                weights,
            );
            chunk_slots.push(ChunkSlot {
                batch_ord: cur_ord,
                t,
                in_b,
            });
            let chunk_bytes: usize = active_chunk.iter().map(BaselineChunk::byte_len).sum();
            tracker.set_payload(
                "tfcrop batch + active chunk",
                batch_bytes + chunk_bytes + chunk_slots.len() * std::mem::size_of::<ChunkSlot>(),
            )?;
        }
    }

    fit_and_apply_chunk(
        &mut active_chunk,
        &mut chunk_slots,
        sel_chans,
        corr_indices,
        kept_bls,
        request,
        tfcrop_opts,
        &mut pending_batches,
        tracker,
        totals,
    )?;
    flush_completed_batches(
        &mut pending_batches,
        updater,
        tracker,
        "tfcrop pending batch masks",
    )?;
    record_tfcrop_queued(&pending_batches, updater_window_bytes, tracker)?;
    if let Some(up) = local_updater.take() {
        let rep = up
            .finish()
            .map_err(|e| map_obs_error("<obs>".as_ref(), e))?;
        tracker.set_queued("updater finish held bytes", rep.held_bytes)?;
    }
    tracker.set_payload("tfcrop payload released", 0)?;
    tracker.release_partition_scratch()
}

#[expect(
    clippy::too_many_arguments,
    reason = "extracts one selected integration into active TFCrop baseline chunks"
)]
fn append_time_to_chunk(
    active_chunk: &mut [BaselineChunk],
    b: &casa_observation::VisibilityBatch<'_>,
    pid: PartitionId,
    t: usize,
    in_b: usize,
    sel_chans: &[usize],
    kept_bls: &[usize],
    corr_indices: &[usize],
    selection: &ObservationSelection,
    values: Option<ArrayView3<'_, Complex32>>,
    model_vals: Option<ArrayView3<'_, Complex32>>,
    flags: ArrayView3<'_, bool>,
    weights: ArrayView3<'_, f32>,
) {
    for (ob, &ib) in kept_bls.iter().enumerate() {
        let s = t * in_b + ib;
        let row_ok = any_finite_weight(weights, s, sel_chans, corr_indices)
            && (selection.uv_intervals.is_none()
                || b.group.uvw.is_none_or(|uvw| {
                    let m = uvw.metres();
                    selection.uv_selected(pid, m[[s, 0]], m[[s, 1]])
                }));
        let bl = &mut active_chunk[ob];
        bl.row_ok.push(row_ok);
        bl.n_times += 1;
        for &ch in sel_chans {
            for &corr in corr_indices {
                let w = weights[[s, ch, corr]];
                let ok = row_ok && w.is_finite();
                let fl = !ok || flags[[s, ch, corr]];
                let amp = if ok {
                    if let Some(v) = values {
                        let z = if let Some(mv) = model_vals {
                            v[[s, ch, corr]] - mv[[s, ch, corr]]
                        } else {
                            v[[s, ch, corr]]
                        };
                        if z.is_finite() { z.norm() } else { 0.0 }
                    } else {
                        w
                    }
                } else {
                    0.0
                };
                bl.amps.push(amp);
                bl.flags.push(fl);
                bl.valid.push(ok);
            }
        }
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "fits completed chunk and applies flag deltas directly to queued batch masks"
)]
fn fit_and_apply_chunk(
    chunk: &mut [BaselineChunk],
    chunk_slots: &mut Vec<ChunkSlot>,
    sel_chans: &[usize],
    corr_indices: &[usize],
    kept_bls: &[usize],
    request: &FlagDataRequest,
    options: TfcropOptions,
    pending_batches: &mut VecDeque<PendingBatchPatch>,
    tracker: &mut MemoryTracker,
    totals: &mut TfcropTotals,
) -> Result<(), FlaggingError> {
    let n_slots = chunk_slots.len();
    if n_slots == 0 {
        for bl in chunk.iter_mut() {
            bl.clear();
        }
        return Ok(());
    }
    let n_ch = sel_chans.len();
    let n_p = corr_indices.len();
    let fitted: Vec<Vec<bool>> = chunk
        .iter()
        .map(|bl| fit_baseline_chunk(bl, n_ch, n_p, request, options))
        .collect();
    let fit_bytes: usize = fitted.iter().map(|v| v.len() + 24).sum();
    tracker.set_masks("tfcrop fitted chunk flags", fit_bytes)?;

    for (t_local, slot) in chunk_slots.drain(..).enumerate() {
        let Some(target) = pending_batches
            .iter_mut()
            .find(|b| b.batch_ord == slot.batch_ord)
        else {
            continue;
        };
        for (ob, &ib) in kept_bls.iter().enumerate() {
            if !chunk[ob].row_ok[t_local] {
                continue;
            }
            totals.selected_rows += 1;
            let s = slot.t * slot.in_b + ib;
            let mut row_changed = false;
            for (ci, &ch) in sel_chans.iter().enumerate() {
                for (pi, &corr) in corr_indices.iter().enumerate() {
                    let idx = (t_local * n_ch + ci) * n_p + pi;
                    if !chunk[ob].valid[idx] {
                        continue;
                    }
                    let orig_fl = chunk[ob].flags[idx];
                    let new_fl = fitted[ob][idx];
                    totals.total_samples += 1;
                    if new_fl && !orig_fl {
                        target.mask[[s, ch, corr]] = true;
                        target.any_changed = true;
                        row_changed = true;
                        totals.changed_samples += 1;
                    }
                    totals.flagged_samples += usize::from(orig_fl || new_fl);
                }
            }
            if row_changed {
                totals.changed_rows += 1;
            }
        }
        target.released_times += 1;
    }

    for bl in chunk.iter_mut() {
        bl.clear();
    }
    tracker.set_masks("tfcrop chunk fitted flags released", 0)?;
    Ok(())
}

fn fit_baseline_chunk(
    bl: &BaselineChunk,
    n_ch: usize,
    n_p: usize,
    request: &FlagDataRequest,
    options: TfcropOptions,
) -> Vec<bool> {
    let nt = bl.n_times;
    if nt == 0 {
        return Vec::new();
    }
    let casa_arith = request.casa_row_selection;
    let mut modified = bl.flags.clone();
    for dir in options.passes.directions() {
        let cutoff = match dir {
            TfcropDirection::Freq => request.freqcutoff,
            TfcropDirection::Time => request.timecutoff,
        };
        let fit_kind = match dir {
            TfcropDirection::Freq => options.frequency_fit,
            TfcropDirection::Time => options.time_fit,
        };
        let (n0, n1) = match dir {
            TfcropDirection::Freq => (n_ch, nt),
            TfcropDirection::Time => (nt, n_ch),
        };
        let idx_of = |pi: usize, i0: usize, i1: usize| match dir {
            TfcropDirection::Freq => (i1 * n_ch + i0) * n_p + pi,
            TfcropDirection::Time => (i0 * n_ch + i1) * n_p + pi,
        };

        for pi in 0..n_p {
            let mut avg_dat = vec![0.0f32; n0];
            let mut avg_flag = vec![false; n0];
            let mut all_zero = true;
            for i0 in 0..n0 {
                let mut sum = 0.0f32;
                let mut cnt = 0usize;
                for i1 in 0..n1 {
                    let idx = idx_of(pi, i0, i1);
                    if bl.valid[idx] && !modified[idx] {
                        sum += bl.amps[idx];
                        cnt += 1;
                    }
                }
                if cnt > 0 {
                    avg_dat[i0] = sum / cnt as f32;
                    all_zero = false;
                } else {
                    avg_flag[i0] = true;
                }
            }
            if all_zero {
                continue;
            }
            let avg_fit = match fit_kind {
                TfcropFit::Line => {
                    tfcrop_fit_piecewise_poly(&avg_dat, &mut avg_flag, 1, 1, casa_arith)
                }
                TfcropFit::Poly => tfcrop_fit_piecewise_poly(
                    &avg_dat,
                    &mut avg_flag,
                    options.max_pieces,
                    4,
                    casa_arith,
                ),
            };

            let mut pending_mark = Vec::new();
            for i1 in 0..n1 {
                let mut normalized = vec![0.0f32; n0];
                let mut row_flags = vec![false; n0];
                for i0 in 0..n0 {
                    let idx = idx_of(pi, i0, i1);
                    row_flags[i0] = !bl.valid[idx] || modified[idx];
                    if !row_flags[i0] && (casa_arith || avg_fit[i0].abs() > f32::EPSILON) {
                        normalized[i0] = bl.amps[idx] / avg_fit[i0];
                    }
                }
                let mut prev_sd = 0.0f32;
                let mut sd = 0.0f32;
                for _ in 0..5 {
                    sd = tfcrop_std_about_mean(&normalized, &row_flags, 1.0);
                    if !casa_arith && (!sd.is_finite() || sd <= f32::EPSILON) {
                        break;
                    }
                    for i0 in 0..n0 {
                        if !row_flags[i0] && (normalized[i0] - 1.0).abs() > cutoff as f32 * sd {
                            row_flags[i0] = true;
                        }
                    }
                    if (prev_sd - sd).abs() < 0.1 {
                        break;
                    }
                    prev_sd = sd;
                }
                tfcrop_window_flags(
                    &normalized,
                    None,
                    &mut row_flags,
                    &options,
                    cutoff as f32 * sd,
                );
                for (i0, &fl) in row_flags.iter().enumerate() {
                    if fl {
                        let idx = idx_of(pi, i0, i1);
                        if bl.valid[idx] && !modified[idx] {
                            pending_mark.push(idx);
                        }
                    }
                }
            }
            for idx in pending_mark {
                modified[idx] = true;
            }
        }
    }

    if request.extendflags && request.extension_enabled {
        let mut newly_modified = modified
            .iter()
            .zip(&bl.flags)
            .map(|(&m, &f)| m && !f)
            .collect::<Vec<_>>();
        extend_autoflag_dense(nt, n_ch, n_p, &bl.valid, &bl.flags, &mut newly_modified);
        for (m, &nm) in modified.iter_mut().zip(&newly_modified) {
            *m |= nm;
        }
    }
    modified
}

pub(crate) fn extend_autoflag_dense(
    nt: usize,
    n_ch: usize,
    n_p: usize,
    valid: &[bool],
    orig_flags: &[bool],
    modified: &mut [bool],
) {
    let idx = |t: usize, c: usize, p: usize| (t * n_ch + c) * n_p + p;
    let mut grown = modified.to_vec();
    for p in 0..n_p {
        for t in 0..nt {
            let (fl, tot) = (0..n_ch).fold((0usize, 0usize), |(fl, tot), c| {
                let k = idx(t, c, p);
                if valid[k] {
                    (fl + usize::from(modified[k]), tot + 1)
                } else {
                    (fl, tot)
                }
            });
            if tot > 0 && 100.0 * fl as f64 / tot as f64 >= 80.0 {
                for c in 0..n_ch {
                    let k = idx(t, c, p);
                    if valid[k] {
                        grown[k] = true;
                    }
                }
            }
        }
        for c in 0..n_ch {
            let (fl, tot) = (0..nt).fold((0usize, 0usize), |(fl, tot), t| {
                let k = idx(t, c, p);
                if valid[k] {
                    (fl + usize::from(modified[k]), tot + 1)
                } else {
                    (fl, tot)
                }
            });
            if tot > 0 && 100.0 * fl as f64 / tot as f64 >= 50.0 {
                for t in 0..nt {
                    let k = idx(t, c, p);
                    if valid[k] {
                        grown[k] = true;
                    }
                }
            }
        }
    }
    modified.copy_from_slice(&grown);
    for t in 0..nt {
        for c in 0..n_ch {
            if (0..n_p).any(|p| {
                let k = idx(t, c, p);
                valid[k] && (orig_flags[k] || modified[k])
            }) {
                for p in 0..n_p {
                    let k = idx(t, c, p);
                    if valid[k] {
                        modified[k] = true;
                    }
                }
            }
        }
    }
}

fn tfcrop_roles(request: &FlagDataRequest) -> Roles {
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

fn tfcrop_access_req(
    pid: PartitionId,
    data_group: &str,
    n_ch: usize,
    batch_bytes: usize,
    request: &FlagDataRequest,
) -> AccessRequest {
    AccessRequest {
        partitions: vec![pid],
        data_group: data_group.to_string(),
        roles: tfcrop_roles(request),
        channels: 0..n_ch,
        times: TimeSelection::All,
        fields: casa_observation::FieldSelection::All,
        weights: WeightRequest::Stored,
        correlations: CorrelationRequest::ALL,
        grouping: Grouping::None,
        batch_bytes,
    }
}
