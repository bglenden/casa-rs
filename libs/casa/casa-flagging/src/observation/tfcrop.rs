// SPDX-License-Identifier: LGPL-3.0-or-later
//! Single-pass chunk-buffered, fragment-invariant `flagdata(mode="tfcrop")` over [`casa_observation`].

use std::collections::VecDeque;

use super::FlaggingUpdate;
use casa_core::measures::MjdHighPrec;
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
use super::rflag_growtime::complement_indices;
use super::{
    PendingBatchPatch, TimeChunkTracker, flush_completed_batches, map_obs_error, mark_skipped_time,
    sync_model_batch,
};

/// Per-baseline amplitude/flag time series buffered ONLY for one logical chunk
/// over integrations where the baseline actually exists (`row_ok`).
#[derive(Default)]
struct BaselineChunk {
    n_times: usize,
    slot_indices: Vec<usize>,
    amps: Vec<f32>,   // [t_bl * n_ch * n_p + ci * n_p + pi]
    flags: Vec<bool>, // [t_bl * n_ch * n_p + ci * n_p + pi]
    valid: Vec<bool>, // false for NaN weight
    /// `[t_bl * n_p + pi]` -> `(flagged, total)` across unselected channels (empty if unsubsetted).
    unsel_chan_counts: Vec<(u32, u32)>,
    /// `[t_bl * n_ch + ci]` -> true if any unselected correlation is flagged or hit 80% growfreq.
    unsel_pol_flagged: Vec<bool>,
    /// `[ci * n_unsel_p + upi]` -> chunk-level flagged/total counts for unselected pols.
    unsel_pol_gt_flagged: Vec<u32>,
    unsel_pol_gt_total: Vec<u32>,
}

impl BaselineChunk {
    fn clear(&mut self) {
        self.n_times = 0;
        self.slot_indices.clear();
        self.amps.clear();
        self.flags.clear();
        self.valid.clear();
        self.unsel_chan_counts.clear();
        self.unsel_pol_flagged.clear();
        self.unsel_pol_gt_flagged.clear();
        self.unsel_pol_gt_total.clear();
    }

    fn byte_len(&self) -> usize {
        self.amps
            .len()
            .saturating_mul(6)
            .saturating_add(
                self.slot_indices
                    .len()
                    .saturating_mul(std::mem::size_of::<usize>()),
            )
            .saturating_add(self.unsel_chan_counts.len().saturating_mul(8))
            .saturating_add(self.unsel_pol_flagged.len())
            .saturating_add(self.unsel_pol_gt_flagged.len().saturating_mul(8))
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

struct TfcropPartitionLayout<'a> {
    sel_chans: &'a [usize],
    kept_bls: &'a [usize],
    corr_indices: &'a [usize],
    unsel_chans: &'a [usize],
    unsel_corrs: &'a [usize],
    n_ch_full: usize,
}

pub(crate) fn run_tfcrop(
    obs: &dyn Observation,
    selection: &ObservationSelection,
    request: &FlagDataRequest,
    plan: &FlaggingPlan,
    write_flags: bool,
    policy: FlaggingRunPolicy,
    session: Option<&FlaggingUpdate<'_>>,
) -> Result<ObservationFlagReport, FlaggingError> {
    let mut tracker = MemoryTracker::new(policy.budget_bytes);
    let cat = obs.catalogue();
    let column_needs_model = matches!(
        request.data_column,
        FlagDataColumn::Residual | FlagDataColumn::ResidualData
    );
    let column_needs_data = !matches!(
        request.data_column,
        FlagDataColumn::Weight | FlagDataColumn::WeightSpectrum
    );
    // Validate required columns across all selected partitions before mutating or skipping invalid fit options.
    for &pid in selection.channels_by_partition.keys() {
        let entry = cat.partition(pid);
        if (column_needs_data && entry.data_group(&plan.data_group).is_none())
            || (column_needs_model && entry.data_group("model").is_none())
        {
            return Err(FlaggingError::MissingTfcropColumn);
        }
    }

    let tfcrop_opts = request
        .tfcrop
        .filter(|o| (1..=9).contains(&o.max_pieces) && (1..=3).contains(&o.half_window));
    let do_extend = request.extendflags && request.extension_enabled;
    if tfcrop_opts.is_none() && !do_extend {
        let (peak_memory, peak_total_bytes) = tracker.peak();
        return Ok(ObservationFlagReport {
            report: empty_report(),
            plan: plan.clone(),
            peak_memory,
            peak_total_bytes,
        });
    }

    let fit_enabled = tfcrop_opts.is_some();
    let needs_model = fit_enabled && column_needs_model;
    let mjd0 = MjdHighPrec::new(0.0, 0.0);
    let mut totals = TfcropTotals::default();
    let roles = tfcrop_roles(request, selection, fit_enabled);

    let all_pids: Vec<PartitionId> = selection.channels_by_partition.keys().copied().collect();
    let mut shared_updater = if write_flags {
        super::bind_uniform_updater(
            obs,
            session,
            &all_pids,
            &plan.data_group,
            roles,
            policy.batch_bytes,
        )?
    } else {
        None
    };

    for (&pid, sel_chans) in &selection.channels_by_partition {
        request.check_cancelled()?;
        let entry = cat.partition(pid);
        let kept_bls = selection.baseline_indices(pid);
        let corr_indices: Vec<usize> = selection
            .correlation_indices(pid)
            .map(<[usize]>::to_vec)
            .unwrap_or_else(|| (0..entry.correlations.len()).collect());
        let track_unsel = request.casa_row_selection && do_extend;
        let unsel_chans: Vec<usize> = if track_unsel && sel_chans.len() < entry.frequencies_hz.len()
        {
            complement_indices(entry.frequencies_hz.len(), sel_chans)
        } else {
            Vec::new()
        };
        let unsel_corrs: Vec<usize> =
            if track_unsel && corr_indices.len() < entry.correlations.len() {
                complement_indices(entry.correlations.len(), &corr_indices)
            } else {
                Vec::new()
            };
        let layout = TfcropPartitionLayout {
            sel_chans,
            kept_bls,
            corr_indices: &corr_indices,
            unsel_chans: &unsel_chans,
            unsel_corrs: &unsel_corrs,
            n_ch_full: entry.frequencies_hz.len(),
        };

        let eff_batch = super::streaming::effective_batch_bytes(
            obs,
            pid,
            &plan.data_group,
            roles,
            policy.batch_bytes,
        )?;

        run_tfcrop_partition(
            obs,
            selection,
            pid,
            request,
            plan,
            tfcrop_opts,
            roles,
            write_flags,
            needs_model,
            session,
            &mut shared_updater,
            eff_batch,
            &layout,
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
    let pending_bytes: usize = pending
        .iter()
        .map(|b| b.mask.len().saturating_add(128))
        .sum();
    tracker.set_queued(
        "tfcrop pending + updater window",
        pending_bytes.saturating_add(updater_window_bytes),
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
    tfcrop_opts: Option<TfcropOptions>,
    roles: Roles,
    write_flags: bool,
    needs_model: bool,
    session: Option<&'s FlaggingUpdate<'s>>,
    shared_updater: &mut Option<Box<dyn casa_observation::Updater + 's>>,
    eff_batch: usize,
    layout: &TfcropPartitionLayout<'_>,
    mjd0: MjdHighPrec,
    tracker: &mut MemoryTracker,
    totals: &mut TfcropTotals,
) -> Result<(), FlaggingError> {
    let cat = obs.catalogue();
    let entry = cat.partition(pid);
    let n_bl = layout.kept_bls.len();
    let req = tfcrop_access_req(
        pid,
        &plan.data_group,
        entry.frequencies_hz.len(),
        eff_batch,
        roles,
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
            .map(|s| s.updater(&req))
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
        n_bl.saturating_mul(entry.frequencies_hz.len())
            .saturating_mul(entry.correlations.len())
    } else {
        0
    };
    let mut trav = obs
        .bind_read(&req)
        .map_err(|e| map_obs_error("<obs>".as_ref(), e))?;
    let mut buf = BatchBuffers::default();
    let mut model_buf = BatchBuffers::default();
    let mut chunks = TimeChunkTracker::default();
    let mut active_chunk: Vec<BaselineChunk> =
        (0..n_bl).map(|_| BaselineChunk::default()).collect();
    let mut chunk_slots: Vec<ChunkSlot> = Vec::new();
    let mut pending_batches: VecDeque<PendingBatchPatch> = VecDeque::new();
    let mut batch_ord = 0usize;
    record_tfcrop_queued(&pending_batches, updater_window_bytes, tracker)?;

    while let Some(ev) = trav
        .next(&mut buf)
        .map_err(|e| map_obs_error("<obs>".as_ref(), e))?
    {
        request.check_cancelled()?;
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
        process_tfcrop_batch(
            &b,
            model_vals,
            has_model,
            cat,
            selection,
            pid,
            cur_ord,
            roles,
            updater_window_bytes,
            layout,
            request,
            tfcrop_opts,
            mjd0,
            &mut chunks,
            &mut active_chunk,
            &mut chunk_slots,
            &mut pending_batches,
            updater,
            tracker,
            totals,
        )?;
    }

    fit_and_apply_chunk(
        &mut active_chunk,
        &mut chunk_slots,
        layout,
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
    reason = "streams one delivered batch into active TFCrop baseline chunks"
)]
fn process_tfcrop_batch(
    b: &casa_observation::VisibilityBatch<'_>,
    model_vals: Option<ArrayView3<'_, Complex32>>,
    has_model: bool,
    cat: &casa_observation::Catalogue,
    selection: &ObservationSelection,
    pid: PartitionId,
    cur_ord: usize,
    roles: Roles,
    updater_window_bytes: usize,
    layout: &TfcropPartitionLayout<'_>,
    request: &FlagDataRequest,
    tfcrop_opts: Option<TfcropOptions>,
    mjd0: MjdHighPrec,
    chunks: &mut TimeChunkTracker,
    active_chunk: &mut [BaselineChunk],
    chunk_slots: &mut Vec<ChunkSlot>,
    pending_batches: &mut VecDeque<PendingBatchPatch>,
    updater: &mut Option<Box<dyn casa_observation::Updater + '_>>,
    tracker: &mut MemoryTracker,
    totals: &mut TfcropTotals,
) -> Result<(), FlaggingError> {
    let entry = cat.partition(pid);
    let shape = b.shape();
    let mask_len = shape[0].saturating_mul(shape[1]).saturating_mul(shape[2]);
    let next_pending_bytes = pending_batches
        .iter()
        .map(|p| p.mask.len().saturating_add(128))
        .sum::<usize>()
        .saturating_add(mask_len)
        .saturating_add(128);
    tracker.set_queued(
        "tfcrop pending + updater window",
        next_pending_bytes.saturating_add(updater_window_bytes),
    )?;
    pending_batches.push_back(PendingBatchPatch {
        batch_ord: cur_ord,
        address: b.address(),
        mask: Array3::from_elem((shape[0], shape[1], shape[2]), false),
        any_changed: false,
        released_times: 0,
        total_times: b.times(),
    });

    let scans = b.scan.expect("scan");
    let weights = b.group.weights.expect("weights");
    let flags = b.group.flags.expect("flags");
    let values = b.group.values;
    let in_b = b.samples_per_time();
    let bytes_per_sample = if roles.values { 12usize } else { 5usize };
    let batch_bytes = b
        .samples()
        .saturating_mul(entry.frequencies_hz.len())
        .saturating_mul(entry.correlations.len())
        .saturating_mul(bytes_per_sample)
        .saturating_mul(if has_model { 2 } else { 1 });

    for t in 0..b.times() {
        let mjd_s = b.time.seconds_since(t, mjd0);
        if !super::rflag_growtime::is_time_selected(
            selection, cat, pid, b.field[t], scans[t], mjd_s,
        ) {
            mark_skipped_time(pending_batches, cur_ord);
            flush_completed_batches(
                pending_batches,
                updater,
                tracker,
                "tfcrop pending batch masks",
            )?;
            record_tfcrop_queued(pending_batches, updater_window_bytes, tracker)?;
            continue;
        }
        let (_, broke) = chunks.advance(b.field[t], scans[t], mjd_s, request);
        if broke {
            fit_and_apply_chunk(
                active_chunk,
                chunk_slots,
                layout,
                request,
                tfcrop_opts,
                pending_batches,
                tracker,
                totals,
            )?;
            flush_completed_batches(
                pending_batches,
                updater,
                tracker,
                "tfcrop pending batch masks",
            )?;
            record_tfcrop_queued(pending_batches, updater_window_bytes, tracker)?;
        }

        let slot_idx = chunk_slots.len();
        append_time_to_chunk(
            active_chunk,
            b,
            pid,
            t,
            in_b,
            slot_idx,
            layout,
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
        let chunk_bytes: usize = active_chunk
            .iter()
            .map(BaselineChunk::byte_len)
            .fold(0usize, usize::saturating_add);
        let slots_bytes = chunk_slots
            .len()
            .saturating_mul(std::mem::size_of::<ChunkSlot>());
        tracker.set_payload(
            "tfcrop batch + active chunk",
            batch_bytes
                .saturating_add(chunk_bytes)
                .saturating_add(slots_bytes),
        )?;
    }
    Ok(())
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
    slot_idx: usize,
    layout: &TfcropPartitionLayout<'_>,
    selection: &ObservationSelection,
    values: Option<ArrayView3<'_, Complex32>>,
    model_vals: Option<ArrayView3<'_, Complex32>>,
    flags: ArrayView3<'_, bool>,
    weights: ArrayView3<'_, f32>,
) {
    let n_ch = layout.sel_chans.len();
    let n_unsel_p = layout.unsel_corrs.len();
    for (ob, &ib) in layout.kept_bls.iter().enumerate() {
        let s = t * in_b + ib;
        if !super::rflag_growtime::row_selected_at(
            b,
            weights,
            s,
            pid,
            layout.sel_chans,
            layout.corr_indices,
            selection,
        ) {
            continue;
        }
        let bl = &mut active_chunk[ob];
        bl.slot_indices.push(slot_idx);
        bl.n_times += 1;
        for &ch in layout.sel_chans {
            for &corr in layout.corr_indices {
                let w = weights[[s, ch, corr]];
                let ok = w.is_finite();
                let fl = !ok || flags[[s, ch, corr]];
                let amp = if ok {
                    if let Some(v) = values {
                        let z = if let Some(mv) = model_vals {
                            v[[s, ch, corr]] - mv[[s, ch, corr]]
                        } else {
                            v[[s, ch, corr]]
                        };
                        let (re, im) = (f64::from(z.re), f64::from(z.im));
                        (if re.is_finite() && im.is_finite() {
                            (re * re + im * im).sqrt()
                        } else {
                            re.hypot(im)
                        }) as f32
                    } else {
                        w.abs()
                    }
                } else {
                    0.0
                };
                bl.amps.push(amp);
                bl.flags.push(fl);
                bl.valid.push(ok);
            }
        }
        if !layout.unsel_chans.is_empty() {
            for &corr in layout.corr_indices {
                let (mut ufl, mut utot) = (0u32, 0u32);
                for &ch in layout.unsel_chans {
                    if weights[[s, ch, corr]].is_finite() {
                        utot = utot.saturating_add(1);
                        if flags[[s, ch, corr]] {
                            ufl = ufl.saturating_add(1);
                        }
                    }
                }
                bl.unsel_chan_counts.push((ufl, utot));
            }
        }
        if n_unsel_p > 0 {
            if bl.unsel_pol_gt_flagged.is_empty() {
                bl.unsel_pol_gt_flagged.resize(n_ch * n_unsel_p, 0);
                bl.unsel_pol_gt_total.resize(n_ch * n_unsel_p, 0);
            }
            let base = bl.unsel_pol_flagged.len();
            bl.unsel_pol_flagged.resize(base + n_ch, false);
            for (upi, &uc) in layout.unsel_corrs.iter().enumerate() {
                let (mut fl_all, mut tot_all) = (0usize, 0usize);
                for ch in 0..layout.n_ch_full {
                    if weights[[s, ch, uc]].is_finite() {
                        tot_all += 1;
                        fl_all += usize::from(flags[[s, ch, uc]]);
                    }
                }
                let row_hit = tot_all > 0 && 100.0 * fl_all as f64 / tot_all as f64 >= 80.0;
                if row_hit {
                    bl.unsel_pol_flagged[base..base + n_ch].fill(true);
                }
                for (ci, &ch) in layout.sel_chans.iter().enumerate() {
                    if weights[[s, ch, uc]].is_finite() {
                        let k = ci * n_unsel_p + upi;
                        bl.unsel_pol_gt_total[k] = bl.unsel_pol_gt_total[k].saturating_add(1);
                        if flags[[s, ch, uc]] {
                            bl.unsel_pol_gt_flagged[k] =
                                bl.unsel_pol_gt_flagged[k].saturating_add(1);
                            bl.unsel_pol_flagged[base + ci] = true;
                        }
                    }
                }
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
    layout: &TfcropPartitionLayout<'_>,
    request: &FlagDataRequest,
    options: Option<TfcropOptions>,
    pending_batches: &mut VecDeque<PendingBatchPatch>,
    tracker: &mut MemoryTracker,
    totals: &mut TfcropTotals,
) -> Result<(), FlaggingError> {
    if chunk_slots.is_empty() {
        for bl in chunk.iter_mut() {
            bl.clear();
        }
        return Ok(());
    }
    let n_ch = layout.sel_chans.len();
    let n_p = layout.corr_indices.len();
    let n_unsel_p = layout.unsel_corrs.len();
    let fit_bytes: usize = chunk
        .iter()
        .map(|bl| bl.flags.len().saturating_add(24))
        .fold(0usize, usize::saturating_add);
    tracker.set_masks("tfcrop fitted chunk flags", fit_bytes)?;

    let fitted: Vec<Vec<bool>> = chunk
        .iter()
        .map(|bl| fit_baseline_chunk(bl, n_ch, n_p, n_unsel_p, request, options))
        .collect();
    let slots = std::mem::take(chunk_slots);

    for (ob, &ib) in layout.kept_bls.iter().enumerate() {
        let bl = &chunk[ob];
        for (t_local, &slot_idx) in bl.slot_indices.iter().enumerate() {
            let slot = &slots[slot_idx];
            let Some(target) = pending_batches
                .iter_mut()
                .find(|b| b.batch_ord == slot.batch_ord)
            else {
                continue;
            };
            totals.selected_rows += 1;
            let s = slot.t * slot.in_b + ib;
            let mut row_changed = false;
            for (ci, &ch) in layout.sel_chans.iter().enumerate() {
                for (pi, &corr) in layout.corr_indices.iter().enumerate() {
                    let idx = (t_local * n_ch + ci) * n_p + pi;
                    if !bl.valid[idx] {
                        continue;
                    }
                    let orig_fl = bl.flags[idx];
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
    }
    for slot in &slots {
        if let Some(target) = pending_batches
            .iter_mut()
            .find(|b| b.batch_ord == slot.batch_ord)
        {
            target.released_times += 1;
        }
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
    n_unsel_p: usize,
    request: &FlagDataRequest,
    options: Option<TfcropOptions>,
) -> Vec<bool> {
    let nt = bl.n_times;
    if nt == 0 {
        return Vec::new();
    }
    let casa_arith = request.casa_row_selection;
    let mut modified = bl.flags.clone();
    if let Some(options) = options {
        for &dir in options.passes.directions() {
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
            let mut avg_dat = vec![0.0f32; n0];
            let mut avg_flag = vec![false; n0];
            let mut normalized = vec![0.0f32; n0];
            let mut row_flags = vec![false; n0];

            for pi in 0..n_p {
                avg_dat.fill(0.0);
                avg_flag.fill(false);
                let mut all_flagged = true;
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
                        all_flagged = false;
                    } else {
                        avg_flag[i0] = true;
                    }
                }
                if all_flagged {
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

                for i1 in 0..n1 {
                    normalized.fill(0.0);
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
                            if bl.valid[idx] {
                                modified[idx] = true;
                            }
                        }
                    }
                }
            }
        }
    }

    if request.extendflags && request.extension_enabled {
        let mut newly_modified = modified
            .iter()
            .zip(&bl.flags)
            .map(|(&m, &f)| m && !f)
            .collect::<Vec<_>>();
        if bl.unsel_chan_counts.is_empty() && bl.unsel_pol_flagged.is_empty() && n_unsel_p == 0 {
            extend_autoflag_dense(nt, n_ch, n_p, &bl.valid, &bl.flags, &mut newly_modified);
        } else {
            extend_autoflag_dense_inner(
                nt,
                n_ch,
                n_p,
                &bl.valid,
                &bl.flags,
                &mut newly_modified,
                &bl.unsel_chan_counts,
                &bl.unsel_pol_flagged,
                &bl.unsel_pol_gt_flagged,
                &bl.unsel_pol_gt_total,
                n_unsel_p,
            );
        }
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
    extend_autoflag_dense_inner(
        nt,
        n_ch,
        n_p,
        valid,
        orig_flags,
        modified,
        &[],
        &[],
        &[],
        &[],
        0,
    );
}

#[expect(
    clippy::too_many_arguments,
    reason = "applies 80% growfreq, 50% growtime, and extendpols with optional full-window counts"
)]
fn extend_autoflag_dense_inner(
    nt: usize,
    n_ch: usize,
    n_p: usize,
    valid: &[bool],
    orig_flags: &[bool],
    modified: &mut [bool],
    unsel_chan_counts: &[(u32, u32)],
    unsel_pol_flagged: &[bool],
    unsel_pol_gt_flagged: &[u32],
    unsel_pol_gt_total: &[u32],
    n_unsel_p: usize,
) {
    let idx = |t: usize, c: usize, p: usize| (t * n_ch + c) * n_p + p;
    let mut grown = modified.to_vec();
    for p in 0..n_p {
        for t in 0..nt {
            let (mut fl, mut tot) = (0usize, 0usize);
            for c in 0..n_ch {
                let k = idx(t, c, p);
                if valid[k] {
                    fl += usize::from(orig_flags[k] || modified[k]);
                    tot += 1;
                }
            }
            if !unsel_chan_counts.is_empty() {
                let (ufl, utot) = unsel_chan_counts[t * n_p + p];
                fl += ufl as usize;
                tot += utot as usize;
            }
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
                    (fl + usize::from(orig_flags[k] || modified[k]), tot + 1)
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

    let unsel_gt_hit: Vec<bool> = if n_unsel_p > 0 && !unsel_pol_gt_total.is_empty() {
        (0..n_ch)
            .map(|c| {
                (0..n_unsel_p).any(|upi| {
                    let k = c * n_unsel_p + upi;
                    let tot = unsel_pol_gt_total[k];
                    tot > 0 && 100.0 * f64::from(unsel_pol_gt_flagged[k]) / f64::from(tot) >= 50.0
                })
            })
            .collect()
    } else {
        Vec::new()
    };

    for t in 0..nt {
        for c in 0..n_ch {
            let unsel_hit = (!unsel_pol_flagged.is_empty() && unsel_pol_flagged[t * n_ch + c])
                || (!unsel_gt_hit.is_empty() && unsel_gt_hit[c]);
            if unsel_hit
                || (0..n_p).any(|p| {
                    let k = idx(t, c, p);
                    valid[k] && (orig_flags[k] || modified[k])
                })
            {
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

fn tfcrop_roles(
    request: &FlagDataRequest,
    selection: &ObservationSelection,
    fit_enabled: bool,
) -> Roles {
    Roles {
        values: fit_enabled
            && !matches!(
                request.data_column,
                FlagDataColumn::Weight | FlagDataColumn::WeightSpectrum
            ),
        flags: true,
        weights: true,
        uvw: selection.uv_intervals.is_some(),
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
    roles: Roles,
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

#[cfg(test)]
mod tests {
    use casa_core::cancellation::Cancellation;
    use casa_ms::selection::MsSelection;
    use num_complex::Complex32;
    use tempfile::tempdir;

    use super::super::rflag_growtime::test_util::{
        SyntheticRowSpec, build_synthetic_ms, read_flags_by_row,
    };
    use super::super::{FlaggingRunPolicy, run_observation_flagdata_with_policy};
    use super::extend_autoflag_dense;
    use crate::{
        FlagDataColumn, FlagDataMode, FlagDataRequest, FlaggingError, TfcropFit, TfcropOptions,
        TfcropPasses, TfcropWindowStats,
    };

    #[test]
    fn extend_autoflag_dense_counts_preexisting_flags_for_growfreq_and_growtime() {
        // F6: 7/8 channels already flagged (87.5% >= 80%) on t=0, and 1/2 times already flagged
        // (50% >= 50%) on ch=0. With zero new flags, both growfreq and growtime must trigger.
        let (nt, n_ch, n_p) = (2, 8, 2);
        let valid = vec![true; nt * n_ch * n_p];
        let mut orig = vec![false; nt * n_ch * n_p];
        for c in 0..7 {
            orig[c * n_p] = true; // t=0, pol=0, ch=0..7
        }
        let mut modified = vec![false; nt * n_ch * n_p];
        extend_autoflag_dense(nt, n_ch, n_p, &valid, &orig, &mut modified);
        // t=0: growfreq >= 80% flags ch=7 on pol=0, then extendpols copies all 8 to pol=1.
        for c in 0..8 {
            assert!(modified[c * n_p], "t=0 ch={c} pol=0");
            assert!(modified[c * n_p + 1], "t=0 ch={c} pol=1");
        }
        // t=1: ch=0..7 had 1/2 = 50% in orig -> growtime flags ch=0..7 on t=1 (not ch=7!).
        for c in 0..7 {
            assert!(modified[(n_ch + c) * n_p], "t=1 ch={c} pol=0");
            assert!(modified[(n_ch + c) * n_p + 1], "t=1 ch={c} pol=1");
        }
        assert!(!modified[(n_ch + 7) * n_p], "t=1 ch=7 must stay clear");
    }

    #[test]
    fn tfcrop_invalid_max_pieces_and_halfwin_never_panic_and_still_extend() {
        // F7: max_pieces=0 previously panicked with divide-by-zero; invalid max_pieces/halfwin
        // must deactivate the fit while still running post-extension when extendflags=true.
        let tmp = tempdir().unwrap();
        for (label, opts) in [
            (
                "max0",
                Some(TfcropOptions {
                    max_pieces: 0,
                    ..TfcropOptions::default()
                }),
            ),
            (
                "hw4",
                Some(TfcropOptions {
                    half_window: 4,
                    ..TfcropOptions::default()
                }),
            ),
            ("none", None),
        ] {
            let mut flags0 = vec![false; 8 * 2];
            for c in 0..7 {
                flags0[c * 2] = true; // 7/8 = 87.5% on pol=0
            }
            let rows = vec![
                SyntheticRowSpec::new(0, 1, 0, 1, 0.0, flags0),
                SyntheticRowSpec::new(0, 1, 0, 1, 10.0, vec![false; 8 * 2]),
            ];
            let ms = build_synthetic_ms(tmp.path(), &format!("tf_{label}.ms"), 8, 2, &rows);
            let req = FlagDataRequest {
                mode: FlagDataMode::Tfcrop,
                tfcrop: opts,
                extendflags: true,
                flagbackup: false,
                ..FlagDataRequest::default()
            };
            let rep =
                run_observation_flagdata_with_policy(&ms, &req, true, FlaggingRunPolicy::default())
                    .unwrap();
            let fl = read_flags_by_row(&ms);
            assert!(fl[0].iter().all(|&f| f), "{label}: t=0 must grow to all 16");
            assert!(
                rep.report.changed_samples > 0,
                "{label}: expected extension"
            );
        }
    }

    #[test]
    fn tfcrop_nan_and_inf_visibilities_match_casa_zero_flags() {
        // F8: CASA 6.7.7-19 Probe 1 returns 0 flags on unflagged NaN or Inf visibility;
        // previously NaN/Inf was replaced by 0.0 and falsely flagged on >=10-channel spectra.
        let tmp = tempdir().unwrap();
        for (label, bad) in [("nan", f32::NAN), ("inf", f32::INFINITY)] {
            let mut rows = Vec::new();
            for t in 0..6 {
                let mut spec = SyntheticRowSpec::new(0, 1, 0, 1, t as f64 * 10.0, vec![false; 16]);
                if t == 2 {
                    spec.data[3] = Complex32::new(bad, 0.0);
                }
                rows.push(spec);
            }
            let ms = build_synthetic_ms(tmp.path(), &format!("tf_{label}.ms"), 16, 1, &rows);
            let req = FlagDataRequest {
                mode: FlagDataMode::Tfcrop,
                casa_row_selection: true,
                extendflags: false,
                flagbackup: false,
                ..FlagDataRequest::default()
            };
            let rep =
                run_observation_flagdata_with_policy(&ms, &req, true, FlaggingRunPolicy::default())
                    .unwrap();
            assert_eq!(rep.report.flagged_samples, 0, "{label}: must match CASA");
        }
    }

    #[test]
    fn tfcrop_weight_column_uses_abs_matching_samples() {
        // F8: WEIGHT = -1.0 vs +1.0 must have equal magnitude 1.0 (not a signed outlier).
        let tmp = tempdir().unwrap();
        let mut rows = Vec::new();
        for t in 0..6 {
            let mut spec = SyntheticRowSpec::new(0, 1, 0, 1, t as f64 * 10.0, vec![false; 4]);
            if t == 2 {
                spec.weights = vec![-1.0];
            }
            rows.push(spec);
        }
        let ms = build_synthetic_ms(tmp.path(), "tf_negw.ms", 4, 1, &rows);
        let req = FlagDataRequest {
            mode: FlagDataMode::Tfcrop,
            data_column: FlagDataColumn::Weight,
            casa_row_selection: true,
            timecutoff: 2.0,
            tfcrop: Some(TfcropOptions {
                passes: TfcropPasses::Time,
                time_fit: TfcropFit::Line,
                ..TfcropOptions::default()
            }),
            extendflags: false,
            flagbackup: false,
            ..FlagDataRequest::default()
        };
        let rep =
            run_observation_flagdata_with_policy(&ms, &req, true, FlaggingRunPolicy::default())
                .unwrap();
        assert_eq!(rep.report.flagged_samples, 0);
    }

    #[test]
    fn tfcrop_sparse_baseline_gap_does_not_inject_phantom_window_outlier() {
        // F9: Baseline (0,2) is absent at t=2 while (0,1) is present at all 6 times.
        // With flat data and usewindowstats=Sum, a phantom 0.0 at t=2 used to inflate |0-1|=1
        // in sliding windows around t=2 and falsely flag (0,2) at t=1 and t=3!
        let tmp = tempdir().unwrap();
        let mut rows = Vec::new();
        for t in 0..6 {
            let mut r01 = SyntheticRowSpec::new(0, 1, 0, 1, t as f64 * 10.0, vec![false; 4]);
            r01.data.fill(Complex32::new(1.0 + 0.01 * t as f32, 0.0));
            rows.push(r01);
            if t != 2 {
                let mut r02 = SyntheticRowSpec::new(0, 2, 0, 1, t as f64 * 10.0, vec![false; 4]);
                r02.data.fill(Complex32::new(1.0 + 0.01 * t as f32, 0.0));
                rows.push(r02);
            }
        }
        let ms = build_synthetic_ms(tmp.path(), "tf_sparse.ms", 4, 1, &rows);
        let req = FlagDataRequest {
            mode: FlagDataMode::Tfcrop,
            casa_row_selection: true,
            timecutoff: 2.0,
            tfcrop: Some(TfcropOptions {
                passes: TfcropPasses::Time,
                time_fit: TfcropFit::Line,
                window_stats: TfcropWindowStats::Sum,
                half_window: 1,
                ..TfcropOptions::default()
            }),
            extendflags: false,
            flagbackup: false,
            ..FlagDataRequest::default()
        };
        let rep =
            run_observation_flagdata_with_policy(&ms, &req, true, FlaggingRunPolicy::default())
                .unwrap();
        assert_eq!(rep.report.flagged_samples, 0);
    }

    #[test]
    fn tfcrop_selected_channel_and_pol_extension_uses_full_window() {
        // F10: 32-channel SPW, spw="0:0~7". Row 0 has ch 0..7 + ch 16 flagged on pol 0
        // (8/32 = 25% < 80% full window, vs 7/8 = 87.5% selected). Channel 7 must NOT be flagged,
        // while ch 0..7 extend to pol 1 and ch 16 remains untouched outside selection.
        let tmp = tempdir().unwrap();
        let mut fl0 = vec![false; 32 * 2];
        for c in 0..7 {
            fl0[c * 2] = true;
        }
        fl0[16 * 2] = true;
        let rows = vec![
            SyntheticRowSpec::new(0, 1, 0, 1, 0.0, fl0),
            SyntheticRowSpec::new(0, 1, 0, 1, 10.0, vec![false; 32 * 2]),
        ];
        let ms = build_synthetic_ms(tmp.path(), "tf_sel_ext.ms", 32, 2, &rows);
        let req = FlagDataRequest {
            mode: FlagDataMode::Tfcrop,
            casa_row_selection: true,
            spw: Some("0:0~7".into()),
            extendflags: true,
            flagbackup: false,
            ..FlagDataRequest::default()
        };
        run_observation_flagdata_with_policy(&ms, &req, true, FlaggingRunPolicy::default())
            .unwrap();
        let fl = read_flags_by_row(&ms);
        for c in 0..7 {
            assert!(fl[0][c * 2 + 1], "ch={c} pol=1 must extend from pol=0");
        }
        assert!(!fl[0][7 * 2] && !fl[0][7 * 2 + 1], "ch=7 must stay clear");
        assert!(
            fl[0][16 * 2] && !fl[0][16 * 2 + 1],
            "unselected ch=16 pol=1 must stay clear"
        );

        // Unselected pol contribution: select XX only when YY has ch=2 flagged -> extends into XX only.
        let mut fl_pol = vec![false; 8 * 2];
        fl_pol[2 * 2 + 1] = true; // YY ch=2 flagged
        let rows_pol = vec![
            SyntheticRowSpec::new(0, 1, 0, 1, 0.0, fl_pol),
            SyntheticRowSpec::new(0, 1, 0, 1, 10.0, vec![false; 8 * 2]),
        ];
        let ms_pol = build_synthetic_ms(tmp.path(), "tf_pol_ext.ms", 8, 2, &rows_pol);
        let req_pol = FlagDataRequest {
            mode: FlagDataMode::Tfcrop,
            casa_row_selection: true,
            selection: MsSelection {
                correlation: Some("XX".into()),
                ..MsSelection::new()
            },
            extendflags: true,
            flagbackup: false,
            ..FlagDataRequest::default()
        };
        run_observation_flagdata_with_policy(&ms_pol, &req_pol, true, FlaggingRunPolicy::default())
            .unwrap();
        let fl_after = read_flags_by_row(&ms_pol);
        assert!(fl_after[0][2 * 2], "XX ch=2 must extend from unselected YY");
        assert!(
            fl_after[1][2 * 2],
            "XX ch=2 at t=1 must extend from unselected YY 50% growtime"
        );
        assert!(
            !fl_after[1][2 * 2 + 1],
            "unselected YY at t=1 must stay untouched"
        );
    }

    #[test]
    fn tfcrop_respects_cancellation() {
        let tmp = tempdir().unwrap();
        let rows = vec![SyntheticRowSpec::new(0, 1, 0, 1, 0.0, vec![false; 8])];
        let ms = build_synthetic_ms(tmp.path(), "tf_cancel.ms", 8, 1, &rows);
        let cancel = Cancellation::new();
        cancel.cancel();
        let req = FlagDataRequest {
            mode: FlagDataMode::Tfcrop,
            flagbackup: false,
            cancellation: Some(cancel),
            ..FlagDataRequest::default()
        };
        let err =
            run_observation_flagdata_with_policy(&ms, &req, true, FlaggingRunPolicy::default())
                .expect_err("cancelled tfcrop must abort");
        assert!(matches!(err, FlaggingError::Interrupted));
    }
}
