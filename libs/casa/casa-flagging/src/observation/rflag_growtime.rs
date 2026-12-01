// SPDX-License-Identifier: LGPL-3.0-or-later
//! Chunk-level `growtime >= 50%` extension tracker and flags-only pass for RFlag.

use std::collections::BTreeMap;

use casa_core::measures::MjdHighPrec;
use casa_ms::observation_io::UpdateSession;
use casa_ms::observation_io::selection::ObservationSelection;
use casa_observation::{
    AccessRequest, BatchBuffers, CorrelationRequest, Grouping, Observation, PartitionId,
    PatchValues, ReadEvent, Roles, TimeSelection, WeightRequest,
};
use ndarray::Array3;

use crate::{FlagDataRequest, FlaggingError};

use super::memory::MemoryTracker;
use super::{TimeChunkTracker, any_finite_weight, map_obs_error};

pub(super) struct Pass2Totals<'a> {
    pub(super) selected_rows: &'a mut usize,
    pub(super) changed_rows: &'a mut usize,
    pub(super) changed_samples: &'a mut usize,
    pub(super) flagged_samples: &'a mut usize,
    pub(super) total_samples: &'a mut usize,
}

pub(super) struct GrowtimeTracker {
    n_bl: usize,
    n_ch: usize,
    n_p: usize,
    active_key: Option<usize>,
    newly_flagged: Vec<u32>,
    valid_total: Vec<u32>,
    pub(super) chunks: BTreeMap<usize, Vec<bool>>,
}

impl GrowtimeTracker {
    pub(super) fn new(n_bl: usize, n_ch: usize, n_p: usize) -> Self {
        let len = n_bl * n_ch * n_p;
        Self {
            n_bl,
            n_ch,
            n_p,
            active_key: None,
            newly_flagged: vec![0; len],
            valid_total: vec![0; len],
            chunks: BTreeMap::new(),
        }
    }

    pub(super) fn held_bytes(&self) -> usize {
        self.newly_flagged.len() * 8 + self.chunks.len() * (self.n_bl * self.n_ch + 32)
    }

    pub(super) fn flush_chunk(&mut self) {
        let Some(key) = self.active_key.take() else {
            return;
        };
        let mut mask = vec![false; self.n_bl * self.n_ch];
        let mut any = false;
        for ob in 0..self.n_bl {
            for ci in 0..self.n_ch {
                let mut hit = false;
                for pi in 0..self.n_p {
                    let k = (ob * self.n_ch + ci) * self.n_p + pi;
                    let tot = self.valid_total[k];
                    let fl = self.newly_flagged[k];
                    if tot > 0 && 100.0 * f64::from(fl) / f64::from(tot) >= 50.0 {
                        hit = true;
                        break;
                    }
                }
                if hit {
                    mask[ob * self.n_ch + ci] = true;
                    any = true;
                }
            }
        }
        if any {
            self.chunks.insert(key, mask);
        }
        self.newly_flagged.fill(0);
        self.valid_total.fill(0);
    }

    pub(super) fn record_slice(
        &mut self,
        chunk_id: usize,
        ob: usize,
        valid: &[bool],
        orig: &[bool],
        newly: &[bool],
    ) {
        if self.active_key != Some(chunk_id) {
            self.flush_chunk();
            self.active_key = Some(chunk_id);
        }
        for ci in 0..self.n_ch {
            for pi in 0..self.n_p {
                let src = ci * self.n_p + pi;
                let dst = (ob * self.n_ch + ci) * self.n_p + pi;
                if valid[src] {
                    self.valid_total[dst] += 1;
                    if orig[src] || newly[src] {
                        self.newly_flagged[dst] += 1;
                    }
                }
            }
        }
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "applies chunk-level growtime extension pass without buffering visibilities"
)]
pub(super) fn apply_rflag_growtime_pass(
    obs: &dyn Observation,
    selection: &ObservationSelection,
    pid: PartitionId,
    data_group: &str,
    sel_chans: &[usize],
    corr_indices: &[usize],
    kept_bls: &[usize],
    mjd0: MjdHighPrec,
    request: &FlagDataRequest,
    chunks: &BTreeMap<usize, Vec<bool>>,
    session: Option<&UpdateSession>,
    batch_bytes: usize,
    tracker: &mut MemoryTracker,
    totals: &mut Pass2Totals<'_>,
) -> Result<(), FlaggingError> {
    let cat = obs.catalogue();
    let entry = cat.partition(pid);
    let n_ch = sel_chans.len();
    let gt_req = AccessRequest {
        partitions: vec![pid],
        data_group: data_group.to_string(),
        roles: Roles {
            values: false,
            flags: true,
            weights: true,
            uvw: selection.uv_intervals.is_some(),
            time_centroid: false,
            interval: false,
            exposure: false,
            scan: true,
        },
        channels: 0..entry.frequencies_hz.len(),
        times: TimeSelection::All,
        fields: casa_observation::FieldSelection::All,
        weights: WeightRequest::Stored,
        correlations: CorrelationRequest::ALL,
        grouping: Grouping::None,
        batch_bytes,
    };
    let mut updater = session
        .map(|s| s.updater(&gt_req, &[0]))
        .transpose()
        .map_err(|e| map_obs_error("<obs>".as_ref(), e))?;
    let mut trav = obs
        .bind_read(&gt_req)
        .map_err(|e| map_obs_error("<obs>".as_ref(), e))?;
    let mut buf = BatchBuffers::default();
    let mut patch_mask = Array3::<bool>::from_elem((0, 0, 0), false);
    let mut chunk_tracker = TimeChunkTracker::default();

    while let Some(ev) = trav
        .next(&mut buf)
        .map_err(|e| map_obs_error("<obs>".as_ref(), e))?
    {
        let ReadEvent::Batch(b) = ev else { continue };
        let shape = b.shape();
        if patch_mask.dim() != (shape[0], shape[1], shape[2]) {
            patch_mask = Array3::from_elem((shape[0], shape[1], shape[2]), false);
        } else {
            patch_mask.fill(false);
        }
        tracker.set_payload("rflag growtime payload", shape[0] * shape[1] * shape[2] * 5)?;
        tracker.set_masks("rflag growtime patch mask", patch_mask.len())?;

        let scans = b.scan.expect("scan");
        let flags = b.group.flags.expect("flags");
        let weights = b.group.weights.expect("weights");
        let in_b = b.samples_per_time();
        let mut any_changed = false;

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
            let (cid, _) = chunk_tracker.advance(field_id, scan_id, mjd_s, request);
            let Some(chan_mask) = chunks.get(&cid) else {
                continue;
            };
            for (ob, &ib) in kept_bls.iter().enumerate() {
                let s = t * in_b + ib;
                let row_ok = any_finite_weight(weights, s, sel_chans, corr_indices)
                    && (selection.uv_intervals.is_none()
                        || b.group.uvw.is_none_or(|uvw| {
                            let m = uvw.metres();
                            selection.uv_selected(pid, m[[s, 0]], m[[s, 1]])
                        }));
                if !row_ok {
                    continue;
                }
                let mut row_changed = false;
                for (ci, &ch) in sel_chans.iter().enumerate() {
                    if !chan_mask[ob * n_ch + ci] {
                        continue;
                    }
                    for &corr in corr_indices {
                        if weights[[s, ch, corr]].is_finite() && !flags[[s, ch, corr]] {
                            patch_mask[[s, ch, corr]] = true;
                            any_changed = true;
                            row_changed = true;
                            *totals.changed_samples += 1;
                            *totals.flagged_samples += 1;
                        }
                    }
                }
                if row_changed {
                    *totals.changed_rows += 1;
                }
            }
        }
        if any_changed && let Some(up) = updater.as_deref_mut() {
            up.write(
                &b,
                &[PatchValues::Flags {
                    set: Some(patch_mask.view()),
                    clear: None,
                }],
            )
            .map_err(|e| map_obs_error("<obs>".as_ref(), e))?;
        }
    }
    tracker.set_payload("rflag growtime payload released", 0)?;
    tracker.set_masks("rflag growtime masks released", 0)?;
    if let Some(up) = updater.take() {
        let rep = up
            .finish()
            .map_err(|e| map_obs_error("<obs>".as_ref(), e))?;
        tracker.set_queued("rflag growtime updater held bytes", rep.held_bytes)?;
    }
    Ok(())
}
