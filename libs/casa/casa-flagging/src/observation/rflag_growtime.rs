// SPDX-License-Identifier: LGPL-3.0-or-later
//! Chunk-level `growtime >= 50%` extension tracker and flags-only pass for RFlag.

use std::collections::BTreeMap;

use super::FlaggingUpdate;
use casa_core::measures::MjdHighPrec;
use casa_ms::observation_io::selection::ObservationSelection;
use casa_observation::{
    AccessRequest, BatchBuffers, Catalogue, CorrelationRequest, FieldId, Grouping, Observation,
    PartitionId, PatchValues, ReadEvent, Roles, ScanId, TimeSelection, VisibilityBatch,
    WeightRequest,
};
use ndarray::{Array3, ArrayView3};

use crate::{FlagDataColumn, FlagDataRequest, FlaggingError};

use super::memory::{FlaggingRunPolicy, MemoryTracker};
use super::plan::FlaggingPlan;
use super::{TimeChunkTracker, any_finite_weight, map_obs_error};

pub(super) struct Pass2Totals<'a> {
    pub(super) selected_rows: &'a mut usize,
    pub(super) changed_rows: &'a mut usize,
    pub(super) changed_samples: &'a mut usize,
    pub(super) flagged_samples: &'a mut usize,
    pub(super) total_samples: &'a mut usize,
}

/// Completed chunk growtime mask plus compact Pass-2 `changed_rows` bitset so
/// Pass 3 never double-counts rows already counted in Pass 2.
pub(super) struct GrowtimeChunk {
    pub(super) chan_mask: Vec<bool>,
    pass2_changed_bits: Vec<u64>,
}

impl GrowtimeChunk {
    fn was_changed_in_pass2(&self, t_in_chunk: usize, ob: usize, n_bl: usize) -> bool {
        let bit = t_in_chunk.saturating_mul(n_bl).saturating_add(ob);
        self.pass2_changed_bits
            .get(bit / 64)
            .is_some_and(|word| (word & (1u64 << (bit % 64))) != 0)
    }

    fn byte_len(&self) -> usize {
        self.chan_mask
            .len()
            .saturating_add(self.pass2_changed_bits.len().saturating_mul(8))
            .saturating_add(48)
    }
}

pub(super) struct GrowtimeTracker {
    n_bl: usize,
    n_ch: usize,
    n_p_sel: usize,
    n_p_total: usize,
    active_key: Option<usize>,
    newly_flagged: Vec<u32>,
    valid_total: Vec<u32>,
    active_pass2_changed: Vec<u64>,
    pub(super) chunks: BTreeMap<usize, GrowtimeChunk>,
}

impl GrowtimeTracker {
    pub(super) fn new(n_bl: usize, n_ch: usize, n_p_sel: usize, n_p_unsel: usize) -> Self {
        let n_p_total = n_p_sel.saturating_add(n_p_unsel);
        let len = n_bl.saturating_mul(n_ch).saturating_mul(n_p_total);
        Self {
            n_bl,
            n_ch,
            n_p_sel,
            n_p_total,
            active_key: None,
            newly_flagged: vec![0; len],
            valid_total: vec![0; len],
            active_pass2_changed: Vec::new(),
            chunks: BTreeMap::new(),
        }
    }

    pub(super) fn held_bytes(&self) -> usize {
        let active_bytes = self
            .newly_flagged
            .len()
            .saturating_mul(8)
            .saturating_add(self.active_pass2_changed.len().saturating_mul(8));
        let chunks_bytes: usize = self
            .chunks
            .values()
            .map(GrowtimeChunk::byte_len)
            .fold(0usize, usize::saturating_add);
        active_bytes.saturating_add(chunks_bytes)
    }

    pub(super) fn flush_chunk(&mut self) {
        let Some(key) = self.active_key.take() else {
            return;
        };
        let mut mask = vec![false; self.n_bl.saturating_mul(self.n_ch)];
        let mut any = false;
        for ob in 0..self.n_bl {
            for ci in 0..self.n_ch {
                let mut hit = false;
                for pi in 0..self.n_p_total {
                    let k = (ob * self.n_ch + ci) * self.n_p_total + pi;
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
        let pass2_changed_bits = std::mem::take(&mut self.active_pass2_changed);
        if any {
            self.chunks.insert(
                key,
                GrowtimeChunk {
                    chan_mask: mask,
                    pass2_changed_bits,
                },
            );
        }
        self.newly_flagged.fill(0);
        self.valid_total.fill(0);
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "records one baseline integration for chunk growtime and Pass-2 row tracking"
    )]
    pub(super) fn record_slice(
        &mut self,
        chunk_id: usize,
        t_in_chunk: usize,
        ob: usize,
        valid: &[bool],
        orig: &[bool],
        newly: &[bool],
        unsel_pol_cells: &[(bool, bool)],
        row_changed_in_pass2: bool,
    ) {
        if self.active_key != Some(chunk_id) {
            self.flush_chunk();
            self.active_key = Some(chunk_id);
        }
        if row_changed_in_pass2 {
            let bit = t_in_chunk.saturating_mul(self.n_bl).saturating_add(ob);
            let word = bit / 64;
            if self.active_pass2_changed.len() <= word {
                self.active_pass2_changed.resize(word + 1, 0);
            }
            self.active_pass2_changed[word] |= 1u64 << (bit % 64);
        }
        let n_unsel = self.n_p_total - self.n_p_sel;
        for ci in 0..self.n_ch {
            for pi in 0..self.n_p_sel {
                let src = ci * self.n_p_sel + pi;
                let dst = (ob * self.n_ch + ci) * self.n_p_total + pi;
                if valid[src] {
                    self.valid_total[dst] = self.valid_total[dst].saturating_add(1);
                    if orig[src] || newly[src] {
                        self.newly_flagged[dst] = self.newly_flagged[dst].saturating_add(1);
                    }
                }
            }
            if n_unsel > 0 && !unsel_pol_cells.is_empty() {
                for upi in 0..n_unsel {
                    let (u_valid, u_flag) = unsel_pol_cells[ci * n_unsel + upi];
                    let dst = (ob * self.n_ch + ci) * self.n_p_total + self.n_p_sel + upi;
                    if u_valid {
                        self.valid_total[dst] = self.valid_total[dst].saturating_add(1);
                        if u_flag {
                            self.newly_flagged[dst] = self.newly_flagged[dst].saturating_add(1);
                        }
                    }
                }
            }
        }
    }
}

pub(super) fn is_time_selected(
    selection: &ObservationSelection,
    cat: &Catalogue,
    pid: PartitionId,
    field_id: FieldId,
    scan_id: ScanId,
    mjd_s: f64,
) -> bool {
    selection.field_selected(field_id)
        && selection.scan_selected(cat, scan_id)
        && selection.scan_intent_selected(cat, pid, scan_id)
        && selection.time_selected(mjd_s)
}

pub(super) fn row_selected_at(
    b: &VisibilityBatch<'_>,
    weights: ArrayView3<'_, f32>,
    s: usize,
    pid: PartitionId,
    sel_chans: &[usize],
    corr_indices: &[usize],
    selection: &ObservationSelection,
) -> bool {
    any_finite_weight(weights, s, sel_chans, corr_indices)
        && (selection.uv_intervals.is_none()
            || b.group.uvw.is_none_or(|uvw| {
                let m = uvw.metres();
                selection.uv_selected(pid, m[[s, 0]], m[[s, 1]])
            }))
}

pub(super) fn complement_indices(total: usize, selected: &[usize]) -> Vec<usize> {
    let mut is_sel = vec![false; total];
    for &idx in selected {
        if let Some(slot) = is_sel.get_mut(idx) {
            *slot = true;
        }
    }
    (0..total).filter(|&i| !is_sel[i]).collect()
}

pub(super) fn rflag_roles(
    request: &FlagDataRequest,
    selection: &ObservationSelection,
    active: bool,
) -> Roles {
    Roles {
        values: active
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

pub(super) fn rflag_access_req(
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

pub(super) fn validate_rflag_columns(
    obs: &dyn Observation,
    selection: &ObservationSelection,
    request: &FlagDataRequest,
    plan: &FlaggingPlan,
) -> Result<(), FlaggingError> {
    let cat = obs.catalogue();
    let needs_model = matches!(
        request.data_column,
        FlagDataColumn::Residual | FlagDataColumn::ResidualData
    );
    let needs_data = !matches!(
        request.data_column,
        FlagDataColumn::Weight | FlagDataColumn::WeightSpectrum
    );
    for &pid in selection.channels_by_partition.keys() {
        let entry = cat.partition(pid);
        if (needs_data && entry.data_group(&plan.data_group).is_none())
            || (needs_model && entry.data_group("model").is_none())
        {
            return Err(FlaggingError::MissingRflagColumn);
        }
    }
    Ok(())
}

fn is_nonpositive_or_nan(v: f64) -> bool {
    v <= 0.0 || v.is_nan()
}

pub(super) fn needs_matrix_scale_check(request: &FlagDataRequest) -> bool {
    (is_nonpositive_or_nan(request.timedevscale)
        && request.timedev_by_field_spw.values().any(|&v| v > 0.0))
        || (is_nonpositive_or_nan(request.freqdevscale)
            && request.freqdev_by_field_spw.values().any(|&v| v > 0.0))
}

pub(super) fn check_matrix_scale_for_key(
    key: (i32, i32),
    request: &FlagDataRequest,
) -> Result<(), FlaggingError> {
    if request
        .timedev_by_field_spw
        .get(&key)
        .is_some_and(|&v| v > 0.0)
        && is_nonpositive_or_nan(request.timedevscale)
    {
        return Err(FlaggingError::InvalidRFlagScale("timedevscale"));
    }
    if request
        .freqdev_by_field_spw
        .get(&key)
        .is_some_and(|&v| v > 0.0)
        && is_nonpositive_or_nan(request.freqdevscale)
    {
        return Err(FlaggingError::InvalidRFlagScale("freqdevscale"));
    }
    Ok(())
}

pub(super) fn validate_matrix_scales_preflight(
    obs: &dyn Observation,
    selection: &ObservationSelection,
    pids_by_spw: &BTreeMap<i32, Vec<PartitionId>>,
    request: &FlagDataRequest,
    plan: &FlaggingPlan,
    policy: FlaggingRunPolicy,
    mjd0: MjdHighPrec,
) -> Result<(), FlaggingError> {
    let cat = obs.catalogue();
    let roles = rflag_roles(request, selection, false);
    let mut bad_freq_seen = false;
    for (&spw_id, pids) in pids_by_spw {
        let spw_time = is_nonpositive_or_nan(request.timedevscale)
            && request
                .timedev_by_field_spw
                .iter()
                .any(|(&(_, s), &v)| s == spw_id && v > 0.0);
        let spw_freq = is_nonpositive_or_nan(request.freqdevscale)
            && request
                .freqdev_by_field_spw
                .iter()
                .any(|(&(_, s), &v)| s == spw_id && v > 0.0);
        if !spw_time && !spw_freq {
            continue;
        }
        for &pid in pids {
            request.check_cancelled()?;
            let entry = cat.partition(pid);
            let sel_chans = &selection.channels_by_partition[&pid];
            let kept_bls = selection.baseline_indices(pid);
            let corrs: Vec<usize> = selection
                .correlation_indices(pid)
                .map(<[usize]>::to_vec)
                .unwrap_or_else(|| (0..entry.correlations.len()).collect());
            if kept_bls.is_empty() || sel_chans.is_empty() || corrs.is_empty() {
                continue;
            }
            let eff = super::streaming::effective_batch_bytes(
                obs,
                pid,
                &plan.data_group,
                roles,
                policy.batch_bytes,
            )?;
            let req = rflag_access_req(
                pid,
                &plan.data_group,
                entry.frequencies_hz.len(),
                eff,
                roles,
            );
            let mut trav = obs
                .bind_read(&req)
                .map_err(|e| map_obs_error("<obs>".as_ref(), e))?;
            let mut buf = BatchBuffers::default();
            while let Some(ev) = trav
                .next(&mut buf)
                .map_err(|e| map_obs_error("<obs>".as_ref(), e))?
            {
                request.check_cancelled()?;
                let ReadEvent::Batch(b) = ev else { continue };
                let (scans, weights, in_b) = (
                    b.scan.expect("scan"),
                    b.group.weights.expect("weights"),
                    b.samples_per_time(),
                );
                for t in 0..b.times() {
                    let (field_id, scan_id, mjd_s) =
                        (b.field[t], scans[t], b.time.seconds_since(t, mjd0));
                    if !is_time_selected(selection, cat, pid, field_id, scan_id, mjd_s) {
                        continue;
                    }
                    let key = (field_id.0 as i32, spw_id);
                    let t_hit = spw_time
                        && request
                            .timedev_by_field_spw
                            .get(&key)
                            .is_some_and(|&v| v > 0.0);
                    let f_hit = spw_freq
                        && request
                            .freqdev_by_field_spw
                            .get(&key)
                            .is_some_and(|&v| v > 0.0);
                    if !t_hit && !f_hit {
                        continue;
                    }
                    let any_valid = kept_bls.iter().any(|&ib| {
                        row_selected_at(
                            &b,
                            weights,
                            t * in_b + ib,
                            pid,
                            sel_chans,
                            &corrs,
                            selection,
                        )
                    });
                    if any_valid {
                        if t_hit {
                            return Err(FlaggingError::InvalidRFlagScale("timedevscale"));
                        }
                        bad_freq_seen = true;
                    }
                }
            }
        }
    }
    if bad_freq_seen {
        return Err(FlaggingError::InvalidRFlagScale("freqdevscale"));
    }
    Ok(())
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
    chunks: &BTreeMap<usize, GrowtimeChunk>,
    session: Option<&FlaggingUpdate<'_>>,
    batch_bytes: usize,
    tracker: &mut MemoryTracker,
    totals: &mut Pass2Totals<'_>,
) -> Result<(), FlaggingError> {
    let cat = obs.catalogue();
    let entry = cat.partition(pid);
    let n_ch = sel_chans.len();
    let n_bl = kept_bls.len();
    let gt_req = rflag_access_req(
        pid,
        data_group,
        entry.frequencies_hz.len(),
        batch_bytes,
        rflag_roles(request, selection, false),
    );
    let mut updater = session
        .map(|s| s.updater(&gt_req))
        .transpose()
        .map_err(|e| map_obs_error("<obs>".as_ref(), e))?;
    let mut trav = obs
        .bind_read(&gt_req)
        .map_err(|e| map_obs_error("<obs>".as_ref(), e))?;
    let mut buf = BatchBuffers::default();
    let mut patch_mask = Array3::<bool>::from_elem((0, 0, 0), false);
    let mut chunk_tracker = TimeChunkTracker::default();
    let mut t_in_chunk = 0usize;

    while let Some(ev) = trav
        .next(&mut buf)
        .map_err(|e| map_obs_error("<obs>".as_ref(), e))?
    {
        request.check_cancelled()?;
        let ReadEvent::Batch(b) = ev else { continue };
        let shape = b.shape();
        let mask_len = shape[0].saturating_mul(shape[1]).saturating_mul(shape[2]);
        tracker.set_payload("rflag growtime payload", mask_len.saturating_mul(5))?;
        tracker.set_masks("rflag growtime patch mask", mask_len)?;
        if patch_mask.dim() != (shape[0], shape[1], shape[2]) {
            patch_mask = Array3::from_elem((shape[0], shape[1], shape[2]), false);
        } else {
            patch_mask.fill(false);
        }

        let scans = b.scan.expect("scan");
        let flags = b.group.flags.expect("flags");
        let weights = b.group.weights.expect("weights");
        let in_b = b.samples_per_time();
        let mut any_changed = false;

        for t in 0..b.times() {
            let field_id = b.field[t];
            let scan_id = scans[t];
            let mjd_s = b.time.seconds_since(t, mjd0);
            if !is_time_selected(selection, cat, pid, field_id, scan_id, mjd_s) {
                continue;
            }
            let (cid, broke) = chunk_tracker.advance(field_id, scan_id, mjd_s, request);
            if broke {
                t_in_chunk = 0;
            }
            let cur_t = t_in_chunk;
            t_in_chunk += 1;
            let Some(chunk) = chunks.get(&cid) else {
                continue;
            };
            for (ob, &ib) in kept_bls.iter().enumerate() {
                let s = t * in_b + ib;
                if !row_selected_at(&b, weights, s, pid, sel_chans, corr_indices, selection) {
                    continue;
                }
                let mut row_changed = false;
                for (ci, &ch) in sel_chans.iter().enumerate() {
                    if !chunk.chan_mask[ob * n_ch + ci] {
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
                if row_changed && !chunk.was_changed_in_pass2(cur_t, ob, n_bl) {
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

#[cfg(test)]
pub(super) mod test_util {
    use std::path::{Path, PathBuf};

    use casa_core::{ArrayValue, Complex32, RecordField, RecordValue, ScalarValue, Value};
    use casa_ms::schema::main_table::OptionalMainColumn;
    use casa_ms::schema::{self, SubtableId};
    use casa_ms::{ColumnDef, MeasurementSet, MeasurementSetBuilder};
    use ndarray::{ArrayD, IxDyn, ShapeBuilder};

    const TIME_BASE_S: f64 = 5_000_000_000.0;

    pub(in super::super) struct SyntheticRowSpec {
        pub(in super::super) ant1: i32,
        pub(in super::super) ant2: i32,
        pub(in super::super) field: i32,
        pub(in super::super) spw: i32,
        pub(in super::super) scan: i32,
        pub(in super::super) time_offset_s: f64,
        pub(in super::super) uvw_x: f64,
        pub(in super::super) data: Vec<Complex32>, // [ch * n_corr + corr]
        pub(in super::super) flags: Vec<bool>,     // [ch * n_corr + corr]
        pub(in super::super) weights: Vec<f32>,    // [n_corr]
    }

    impl SyntheticRowSpec {
        pub(in super::super) fn new(
            ant1: i32,
            ant2: i32,
            field: i32,
            scan: i32,
            time_offset_s: f64,
            flags: Vec<bool>,
        ) -> Self {
            let len = flags.len();
            Self {
                ant1,
                ant2,
                field,
                spw: 0,
                scan,
                time_offset_s,
                uvw_x: 100.0,
                data: vec![Complex32::new(1.0, 0.0); len],
                flags,
                weights: vec![1.0],
            }
        }
    }

    fn make_row(cols: &[ColumnDef], values: &[(&str, Value)]) -> RecordValue {
        let fields = cols
            .iter()
            .filter_map(|c| {
                values
                    .iter()
                    .find(|(name, _)| *name == c.name)
                    .map(|(_, val)| RecordField::new(c.name, val.clone()))
            })
            .collect();
        RecordValue::new(fields)
    }

    fn make_record(values: &[(&str, Value)]) -> RecordValue {
        RecordValue::new(
            values
                .iter()
                .map(|(name, val)| RecordField::new(*name, val.clone()))
                .collect(),
        )
    }

    pub(in super::super) fn build_synthetic_ms(
        dir: &Path,
        name: &str,
        n_chan: usize,
        n_corr: usize,
        rows: &[SyntheticRowSpec],
    ) -> PathBuf {
        build_multi_spw_synthetic_ms(dir, name, &[n_chan], n_corr, rows)
    }

    pub(in super::super) fn build_multi_spw_synthetic_ms(
        dir: &Path,
        name: &str,
        spw_chans: &[usize],
        n_corr: usize,
        rows: &[SyntheticRowSpec],
    ) -> PathBuf {
        let path = dir.join(name);
        let mut ms = MeasurementSet::create(
            &path,
            MeasurementSetBuilder::new().with_main_column(OptionalMainColumn::Data),
        )
        .unwrap();
        let max_ant = rows
            .iter()
            .flat_map(|r| [r.ant1, r.ant2])
            .max()
            .unwrap_or(1)
            .max(1);
        let max_field = rows.iter().map(|r| r.field).max().unwrap_or(0).max(0);
        populate_ant_pol_spw(&mut ms, max_ant, spw_chans, n_corr);
        populate_field_obs_state(&mut ms, max_field);
        append_test_main_rows(&mut ms, spw_chans, n_corr, rows);
        ms.save().unwrap();
        path
    }

    fn populate_ant_pol_spw(
        ms: &mut MeasurementSet,
        max_ant: i32,
        spw_chans: &[usize],
        n_corr: usize,
    ) {
        for i in 0..=max_ant {
            let row = make_row(
                schema::antenna::REQUIRED_COLUMNS,
                &[
                    (
                        "NAME",
                        Value::Scalar(ScalarValue::String(format!("ANT{i}"))),
                    ),
                    ("STATION", Value::Scalar(ScalarValue::String("ST0".into()))),
                    (
                        "TYPE",
                        Value::Scalar(ScalarValue::String("GROUND-BASED".into())),
                    ),
                    ("MOUNT", Value::Scalar(ScalarValue::String("ALT-AZ".into()))),
                    (
                        "POSITION",
                        Value::Array(ArrayValue::Float64(
                            ArrayD::from_shape_vec(
                                vec![3],
                                vec![
                                    1_600_000.0 + f64::from(i) * 100.0,
                                    -5_042_000.0,
                                    3_554_000.0,
                                ],
                            )
                            .unwrap(),
                        )),
                    ),
                    (
                        "OFFSET",
                        Value::Array(ArrayValue::Float64(
                            ArrayD::from_shape_vec(vec![3], vec![0.0, 0.0, 0.0]).unwrap(),
                        )),
                    ),
                    ("DISH_DIAMETER", Value::Scalar(ScalarValue::Float64(25.0))),
                    ("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
                ],
            );
            ms.subtable_mut(SubtableId::Antenna)
                .unwrap()
                .add_row(row)
                .unwrap();
        }
        let corr_types: Vec<i32> = match n_corr {
            1 => vec![9],
            2 => vec![9, 12],
            _ => vec![9, 10, 11, 12],
        };
        let pol_row = make_row(
            schema::polarization::REQUIRED_COLUMNS,
            &[
                ("NUM_CORR", Value::Scalar(ScalarValue::Int32(n_corr as i32))),
                (
                    "CORR_TYPE",
                    Value::Array(ArrayValue::Int32(
                        ArrayD::from_shape_vec(vec![n_corr], corr_types).unwrap(),
                    )),
                ),
                (
                    "CORR_PRODUCT",
                    Value::Array(ArrayValue::Int32(
                        ArrayD::from_shape_vec(IxDyn(&[2, n_corr]).f(), vec![0i32; 2 * n_corr])
                            .unwrap(),
                    )),
                ),
                ("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
            ],
        );
        ms.subtable_mut(SubtableId::Polarization)
            .unwrap()
            .add_row(pol_row)
            .unwrap();
        for (spw_idx, &n_chan) in spw_chans.iter().enumerate() {
            let freqs: Vec<f64> = (0..n_chan)
                .map(|c| 1.4e9 + spw_idx as f64 * 1e8 + c as f64 * 1e6)
                .collect();
            let widths = vec![1e6; n_chan];
            let spw_row = make_row(
                schema::spectral_window::REQUIRED_COLUMNS,
                &[
                    ("NUM_CHAN", Value::Scalar(ScalarValue::Int32(n_chan as i32))),
                    (
                        "NAME",
                        Value::Scalar(ScalarValue::String(format!("SPW{spw_idx}"))),
                    ),
                    (
                        "REF_FREQUENCY",
                        Value::Scalar(ScalarValue::Float64(freqs[0])),
                    ),
                    (
                        "CHAN_FREQ",
                        Value::Array(ArrayValue::Float64(
                            ArrayD::from_shape_vec(vec![n_chan], freqs).unwrap(),
                        )),
                    ),
                    (
                        "CHAN_WIDTH",
                        Value::Array(ArrayValue::Float64(
                            ArrayD::from_shape_vec(vec![n_chan], widths.clone()).unwrap(),
                        )),
                    ),
                    ("MEAS_FREQ_REF", Value::Scalar(ScalarValue::Int32(1))),
                    (
                        "EFFECTIVE_BW",
                        Value::Array(ArrayValue::Float64(
                            ArrayD::from_shape_vec(vec![n_chan], widths.clone()).unwrap(),
                        )),
                    ),
                    (
                        "RESOLUTION",
                        Value::Array(ArrayValue::Float64(
                            ArrayD::from_shape_vec(vec![n_chan], widths).unwrap(),
                        )),
                    ),
                    (
                        "TOTAL_BANDWIDTH",
                        Value::Scalar(ScalarValue::Float64(n_chan as f64 * 1e6)),
                    ),
                    ("NET_SIDEBAND", Value::Scalar(ScalarValue::Int32(0))),
                    ("IF_CONV_CHAIN", Value::Scalar(ScalarValue::Int32(0))),
                    ("FREQ_GROUP", Value::Scalar(ScalarValue::Int32(0))),
                    (
                        "FREQ_GROUP_NAME",
                        Value::Scalar(ScalarValue::String(String::new())),
                    ),
                    ("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
                ],
            );
            ms.subtable_mut(SubtableId::SpectralWindow)
                .unwrap()
                .add_row(spw_row)
                .unwrap();
            let dd_row = make_row(
                schema::data_description::REQUIRED_COLUMNS,
                &[
                    (
                        "SPECTRAL_WINDOW_ID",
                        Value::Scalar(ScalarValue::Int32(spw_idx as i32)),
                    ),
                    ("POLARIZATION_ID", Value::Scalar(ScalarValue::Int32(0))),
                    ("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
                ],
            );
            ms.subtable_mut(SubtableId::DataDescription)
                .unwrap()
                .add_row(dd_row)
                .unwrap();
        }
    }

    fn populate_field_obs_state(ms: &mut MeasurementSet, max_field: i32) {
        for f in 0..=max_field {
            let dir_vec = vec![0.5 + f64::from(f) * 0.1, 0.3];
            let f_row = make_row(
                schema::field::REQUIRED_COLUMNS,
                &[
                    (
                        "NAME",
                        Value::Scalar(ScalarValue::String(format!("FLD{f}"))),
                    ),
                    ("CODE", Value::Scalar(ScalarValue::String(String::new()))),
                    ("TIME", Value::Scalar(ScalarValue::Float64(TIME_BASE_S))),
                    ("NUM_POLY", Value::Scalar(ScalarValue::Int32(0))),
                    (
                        "DELAY_DIR",
                        Value::Array(ArrayValue::Float64(
                            ArrayD::from_shape_vec(IxDyn(&[2, 1]).f(), dir_vec.clone()).unwrap(),
                        )),
                    ),
                    (
                        "PHASE_DIR",
                        Value::Array(ArrayValue::Float64(
                            ArrayD::from_shape_vec(IxDyn(&[2, 1]).f(), dir_vec.clone()).unwrap(),
                        )),
                    ),
                    (
                        "REFERENCE_DIR",
                        Value::Array(ArrayValue::Float64(
                            ArrayD::from_shape_vec(IxDyn(&[2, 1]).f(), dir_vec).unwrap(),
                        )),
                    ),
                    ("SOURCE_ID", Value::Scalar(ScalarValue::Int32(-1))),
                    ("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
                ],
            );
            ms.subtable_mut(SubtableId::Field)
                .unwrap()
                .add_row(f_row)
                .unwrap();
        }
        let obs_row = make_row(
            schema::observation::REQUIRED_COLUMNS,
            &[
                (
                    "TELESCOPE_NAME",
                    Value::Scalar(ScalarValue::String("VLA".into())),
                ),
                (
                    "TIME_RANGE",
                    Value::Array(ArrayValue::Float64(
                        ArrayD::from_shape_vec(
                            vec![2],
                            vec![TIME_BASE_S - 10.0, TIME_BASE_S + 5000.0],
                        )
                        .unwrap(),
                    )),
                ),
                ("OBSERVER", Value::Scalar(ScalarValue::String("TST".into()))),
                (
                    "LOG",
                    Value::Array(ArrayValue::String(
                        ArrayD::from_shape_vec(vec![0], vec![]).unwrap(),
                    )),
                ),
                (
                    "SCHEDULE_TYPE",
                    Value::Scalar(ScalarValue::String(String::new())),
                ),
                (
                    "SCHEDULE",
                    Value::Array(ArrayValue::String(
                        ArrayD::from_shape_vec(vec![0], vec![]).unwrap(),
                    )),
                ),
                ("PROJECT", Value::Scalar(ScalarValue::String("P".into()))),
                (
                    "RELEASE_DATE",
                    Value::Scalar(ScalarValue::Float64(TIME_BASE_S)),
                ),
                ("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
            ],
        );
        ms.subtable_mut(SubtableId::Observation)
            .unwrap()
            .add_row(obs_row)
            .unwrap();
        let state_row = make_row(
            schema::state::REQUIRED_COLUMNS,
            &[
                ("SIG", Value::Scalar(ScalarValue::Bool(true))),
                ("REF", Value::Scalar(ScalarValue::Bool(false))),
                ("CAL", Value::Scalar(ScalarValue::Float64(0.0))),
                ("LOAD", Value::Scalar(ScalarValue::Float64(0.0))),
                ("SUB_SCAN", Value::Scalar(ScalarValue::Int32(0))),
                (
                    "OBS_MODE",
                    Value::Scalar(ScalarValue::String("OBSERVE_TARGET#ON_SOURCE".into())),
                ),
                ("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
            ],
        );
        ms.subtable_mut(SubtableId::State)
            .unwrap()
            .add_row(state_row)
            .unwrap();
    }

    fn append_test_main_rows(
        ms: &mut MeasurementSet,
        spw_chans: &[usize],
        n_corr: usize,
        rows: &[SyntheticRowSpec],
    ) {
        for r in rows {
            let n_chan = spw_chans[r.spw as usize];
            let time = TIME_BASE_S + r.time_offset_s;
            let weights = if r.weights.len() == n_corr {
                r.weights.clone()
            } else {
                vec![r.weights[0]; n_corr]
            };
            let row = make_record(&[
                ("ANTENNA1", Value::Scalar(ScalarValue::Int32(r.ant1))),
                ("ANTENNA2", Value::Scalar(ScalarValue::Int32(r.ant2))),
                ("FIELD_ID", Value::Scalar(ScalarValue::Int32(r.field))),
                ("DATA_DESC_ID", Value::Scalar(ScalarValue::Int32(r.spw))),
                ("TIME", Value::Scalar(ScalarValue::Float64(time))),
                ("TIME_CENTROID", Value::Scalar(ScalarValue::Float64(time))),
                ("EXPOSURE", Value::Scalar(ScalarValue::Float64(10.0))),
                ("INTERVAL", Value::Scalar(ScalarValue::Float64(10.0))),
                ("SCAN_NUMBER", Value::Scalar(ScalarValue::Int32(r.scan))),
                ("ARRAY_ID", Value::Scalar(ScalarValue::Int32(0))),
                ("OBSERVATION_ID", Value::Scalar(ScalarValue::Int32(0))),
                ("STATE_ID", Value::Scalar(ScalarValue::Int32(0))),
                ("FEED1", Value::Scalar(ScalarValue::Int32(0))),
                ("FEED2", Value::Scalar(ScalarValue::Int32(0))),
                ("PROCESSOR_ID", Value::Scalar(ScalarValue::Int32(0))),
                (
                    "UVW",
                    Value::Array(ArrayValue::Float64(
                        ArrayD::from_shape_vec(vec![3], vec![r.uvw_x, 0.0, 0.0]).unwrap(),
                    )),
                ),
                (
                    "DATA",
                    Value::Array(ArrayValue::Complex32(
                        ArrayD::from_shape_vec(IxDyn(&[n_corr, n_chan]).f(), r.data.clone())
                            .unwrap(),
                    )),
                ),
                (
                    "WEIGHT",
                    Value::Array(ArrayValue::Float32(
                        ArrayD::from_shape_vec(vec![n_corr], weights).unwrap(),
                    )),
                ),
                (
                    "SIGMA",
                    Value::Array(ArrayValue::Float32(
                        ArrayD::from_shape_vec(vec![n_corr], vec![1.0; n_corr]).unwrap(),
                    )),
                ),
                (
                    "FLAG",
                    Value::Array(ArrayValue::Bool(
                        ArrayD::from_shape_vec(IxDyn(&[n_corr, n_chan]).f(), r.flags.clone())
                            .unwrap(),
                    )),
                ),
                ("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
            ]);
            ms.main_table_mut().add_row(row).unwrap();
        }
    }

    /// Reads FLAG cells in `[ch * n_corr + corr]` order per row (matching `SyntheticRowSpec`).
    pub(in super::super) fn read_flags_by_row(path: &Path) -> Vec<Vec<bool>> {
        let ms = MeasurementSet::open(path).unwrap();
        let main = ms.main_table();
        let row_ids: Vec<usize> = (0..ms.row_count()).collect();
        main.column_accessor("FLAG")
            .unwrap()
            .array_cells_owned_uncached(&row_ids)
            .unwrap()
            .into_iter()
            .map(|cell| {
                let ArrayValue::Bool(arr) = cell.unwrap() else {
                    panic!("expected bool array");
                };
                let n_corr = arr.shape()[0];
                let n_chan = arr.shape()[1];
                let mut out = Vec::with_capacity(n_corr * n_chan);
                for ch in 0..n_chan {
                    for corr in 0..n_corr {
                        out.push(arr[[corr, ch]]);
                    }
                }
                out
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use casa_core::cancellation::Cancellation;
    use casa_ms::selection::MsSelection;
    use num_complex::Complex32;
    use tempfile::tempdir;

    use super::super::{FlaggingRunPolicy, run_observation_flagdata_with_policy};
    use super::test_util::{
        SyntheticRowSpec, build_multi_spw_synthetic_ms, build_synthetic_ms, read_flags_by_row,
    };
    use crate::{FlagDataMode, FlagDataRequest, FlaggingError, flagdata_path};

    #[test]
    fn rflag_nan_and_inf_visibilities_match_casa_probe1() {
        // F12: CASA 6.7.7-19 Probe 1:
        // - NaN (ext=false/true) -> 0 flags (must NOT extend to pol 1 or inflate flagged_samples!)
        // - +Inf (ext=false) -> 1 flag on pol 0 only
        // - +Inf (ext=true) -> 2 flags on pol 0 and pol 1
        let tmp = tempdir().unwrap();
        for (bad, bname, ext, want_p0, want_p1) in [
            (f32::NAN, "nan", false, false, false),
            (f32::NAN, "nan", true, false, false),
            (f32::INFINITY, "inf", false, true, false),
            (f32::INFINITY, "inf", true, true, true),
        ] {
            let mut rows = Vec::new();
            for t in 0..6 {
                let mut spec =
                    SyntheticRowSpec::new(0, 1, 0, 1, t as f64 * 10.0, vec![false; 8 * 2]);
                for ch in 0..8 {
                    let v = Complex32::new(1.0 + 0.01 * t as f32 + 0.001 * ch as f32, 0.0);
                    spec.data[ch * 2] = v;
                    spec.data[ch * 2 + 1] = v;
                }
                if t == 2 {
                    spec.data[3 * 2] = Complex32::new(bad, 0.0);
                }
                rows.push(spec);
            }
            let ms = build_synthetic_ms(tmp.path(), &format!("rf_{bname}_{ext}.ms"), 8, 2, &rows);
            let req = FlagDataRequest {
                mode: FlagDataMode::Rflag,
                casa_row_selection: true,
                timedevscale: 3.0,
                freqdevscale: 3.0,
                extendflags: ext,
                flagbackup: false,
                ..FlagDataRequest::default()
            };
            let rep =
                run_observation_flagdata_with_policy(&ms, &req, true, FlaggingRunPolicy::default())
                    .unwrap();
            let fl = read_flags_by_row(&ms);
            let on_disk_flagged: usize = fl.iter().flatten().filter(|&&f| f).count();
            assert_eq!(
                rep.report.flagged_samples, on_disk_flagged,
                "{bname} ext={ext}: reported flagged_samples must equal on-disk flags"
            );
            assert_eq!(fl[2][3 * 2], want_p0, "{bname} ext={ext}: pol 0");
            assert_eq!(fl[2][3 * 2 + 1], want_p1, "{bname} ext={ext}: pol 1");
            let want_total = usize::from(want_p0) + usize::from(want_p1);
            assert_eq!(
                on_disk_flagged, want_total,
                "{bname} ext={ext}: total flags"
            );
        }
    }

    #[test]
    fn rflag_growtime_pass3_does_not_double_count_changed_rows() {
        // F13: t=0 spikes ch=0, t=1 spikes ch=1 (n_times=2). Pass 2 changes BOTH rows
        // (changed_rows = 2 = selected_rows). Growtime >= 50% then flags ch=1 on t=0 and ch=0
        // on t=1 in Pass 3. Final changed_rows must remain 2 (never 4 > selected_rows!).
        let tmp = tempdir().unwrap();
        let mut r0 = SyntheticRowSpec::new(0, 1, 0, 1, 0.0, vec![false; 8]);
        let mut r1 = SyntheticRowSpec::new(0, 1, 0, 1, 10.0, vec![false; 8]);
        r0.data[0] = Complex32::new(50.0, 0.0);
        r1.data[1] = Complex32::new(50.0, 0.0);
        let ms = build_synthetic_ms(tmp.path(), "rf_gt_rows.ms", 8, 1, &[r0, r1]);
        let req = FlagDataRequest {
            mode: FlagDataMode::Rflag,
            casa_row_selection: true,
            timedev: Some(100.0),
            freqdev: Some(1.0),
            timedevscale: 1.0,
            freqdevscale: 1.0,
            extendflags: true,
            flagbackup: false,
            ..FlagDataRequest::default()
        };
        let rep =
            run_observation_flagdata_with_policy(&ms, &req, true, FlaggingRunPolicy::default())
                .unwrap();
        assert_eq!(rep.report.selected_rows, 2);
        assert_eq!(
            rep.report.changed_rows, 2,
            "Pass 3 must not double-count rows already changed in Pass 2"
        );
        assert_eq!(rep.report.changed_samples, 4);
        assert_eq!(rep.report.flagged_samples, 4);
        let fl = read_flags_by_row(&ms);
        assert!(fl[0][0] && fl[0][1] && fl[1][0] && fl[1][1]);
    }

    #[test]
    fn rflag_scale_validation_catches_nan_and_preserves_earlier_spw_atomicity() {
        // F14a & F14b: Multi-SPW MS where SPW 0 has a valid spike and SPW 1 triggers
        // InvalidRFlagScale (including NaN scale!). SPW 0 must remain untouched on error.
        let tmp = tempdir().unwrap();
        let mut rows = Vec::new();
        for spw in [0i32, 1i32] {
            for t in 0..4 {
                let mut spec = SyntheticRowSpec::new(0, 1, 0, 1, t as f64 * 10.0, vec![false; 8]);
                spec.spw = spw;
                if spw == 0 && t == 1 {
                    spec.data[3] = Complex32::new(100.0, 0.0);
                }
                rows.push(spec);
            }
        }
        let ms = build_multi_spw_synthetic_ms(tmp.path(), "rf_multi_spw.ms", &[8, 8], 1, &rows);
        for bad_scale in [0.0, f64::NAN] {
            let mut req = FlagDataRequest {
                mode: FlagDataMode::Rflag,
                casa_row_selection: true,
                timedevscale: bad_scale,
                flagbackup: false,
                ..FlagDataRequest::default()
            };
            req.timedev_by_field_spw.insert((0, 1), 1.0);
            let err =
                run_observation_flagdata_with_policy(&ms, &req, true, FlaggingRunPolicy::default())
                    .expect_err("non-positive or NaN timedevscale must fail");
            assert!(matches!(
                err,
                FlaggingError::InvalidRFlagScale("timedevscale")
            ));
            assert!(
                read_flags_by_row(&ms).iter().flatten().all(|&f| !f),
                "SPW 0 must remain completely unmutated when SPW 1 fails validation"
            );
        }
    }

    #[test]
    fn rflag_nan_freqdev_skips_spectralmax_and_uv_excluded_field_omits_bogus_calculate_row() {
        // F14c: freqdevscale=NaN under casa_row_selection must skip spectralmax/spectralmin.
        let tmp = tempdir().unwrap();
        let mut rows = Vec::new();
        for t in 0..4 {
            let mut r0 = SyntheticRowSpec::new(0, 1, 0, 1, t as f64 * 10.0, vec![false; 8]);
            r0.uvw_x = 10.0; // excluded by uvrange="50~300m"
            let mut r1 = SyntheticRowSpec::new(0, 1, 1, 2, 100.0 + t as f64 * 10.0, vec![false; 8]);
            r1.uvw_x = 150.0; // selected by uvrange="50~300m"
            rows.push(r0);
            rows.push(r1);
        }
        let ms = build_synthetic_ms(tmp.path(), "rf_nan_uv.ms", 8, 1, &rows);

        let nan_req = FlagDataRequest {
            mode: FlagDataMode::Rflag,
            casa_row_selection: true,
            freqdev: Some(1.0),
            freqdevscale: f64::NAN,
            spectralmax: -1.0, // would flag everything if NaN guard fails!
            extendflags: false,
            flagbackup: false,
            ..FlagDataRequest::default()
        };
        let rep =
            run_observation_flagdata_with_policy(&ms, &nan_req, true, FlaggingRunPolicy::default())
                .unwrap();
        assert_eq!(rep.report.flagged_samples, 0);

        // F14d: uvrange excludes field 0 completely; action=calculate must only report field 1!
        let calc_req = FlagDataRequest {
            mode: FlagDataMode::Rflag,
            casa_row_selection: true,
            selection: MsSelection {
                uvrange: Some("50~300m".into()),
                ..MsSelection::new()
            },
            flagbackup: false,
            ..FlagDataRequest::default()
        };
        let calc = run_observation_flagdata_with_policy(
            &ms,
            &calc_req,
            false,
            FlaggingRunPolicy::default(),
        )
        .unwrap();
        let report = calc.report.rflag_report.unwrap();
        assert_eq!(report.timedev.len(), 1);
        assert_eq!(report.timedev[0][0], 1.0, "only field 1 should appear");
    }

    #[test]
    fn rflag_window_none_with_extendflags_still_runs_extension_and_calculate_report() {
        // F15: rflag_window=None disables RFlag fit while running extendflags on apply and
        // emitting an empty RFlagThresholdReport on calculate.
        let tmp = tempdir().unwrap();
        let mut fl0 = vec![false; 8 * 2];
        for c in 0..7 {
            fl0[c * 2] = true; // 7/8 = 87.5% >= 80% on pol 0
        }
        let rows = vec![
            SyntheticRowSpec::new(0, 1, 0, 1, 0.0, fl0),
            SyntheticRowSpec::new(0, 1, 0, 1, 10.0, vec![false; 8 * 2]),
        ];
        let ms = build_synthetic_ms(tmp.path(), "rf_win_none.ms", 8, 2, &rows);
        let req = FlagDataRequest {
            mode: FlagDataMode::Rflag,
            rflag_window: None,
            extendflags: true,
            flagbackup: false,
            ..FlagDataRequest::default()
        };
        let calc =
            run_observation_flagdata_with_policy(&ms, &req, false, FlaggingRunPolicy::default())
                .unwrap();
        let rrep = calc
            .report
            .rflag_report
            .expect("calculate with extendflags must return empty report");
        assert!(rrep.timedev.is_empty() && rrep.freqdev.is_empty());

        let applied =
            run_observation_flagdata_with_policy(&ms, &req, true, FlaggingRunPolicy::default())
                .unwrap();
        let fl = read_flags_by_row(&ms);
        assert!(fl[0].iter().all(|&f| f), "t=0 must grow to all 16 samples");
        for c in 0..7 {
            assert!(fl[1][c * 2] && fl[1][c * 2 + 1], "t=1 ch={c} growtime");
        }
        assert!(
            !fl[1][7 * 2],
            "t=1 ch=7 must stay clear (pre-growfreq count)"
        );
        assert_eq!(applied.report.flagged_samples, 16 + 14);
    }

    #[test]
    fn rflag_sparse_baseline_matches_legacy_and_selected_channel_extension() {
        // F17: Baseline (0,2) absent at t=1 (sparse MSv4 / uv gap) matches legacy flagdata_path.
        let tmp = tempdir().unwrap();
        let mut rows = Vec::new();
        for t in 0..5 {
            let mut r01 = SyntheticRowSpec::new(0, 1, 0, 1, t as f64 * 10.0, vec![false; 8]);
            r01.data.fill(Complex32::new(1.0 + 0.05 * t as f32, 0.0));
            rows.push(r01);
            if t != 1 {
                let mut r02 = SyntheticRowSpec::new(0, 2, 0, 1, t as f64 * 10.0, vec![false; 8]);
                r02.data.fill(Complex32::new(
                    if t == 0 { 12.0 } else { 1.0 + 0.05 * t as f32 },
                    0.0,
                ));
                rows.push(r02);
            }
        }
        let obs_ms = build_synthetic_ms(tmp.path(), "rf_sparse_obs.ms", 8, 1, &rows);
        let leg_ms = build_synthetic_ms(tmp.path(), "rf_sparse_leg.ms", 8, 1, &rows);
        let req = FlagDataRequest {
            mode: FlagDataMode::Rflag,
            casa_row_selection: true,
            timedevscale: 2.0,
            freqdevscale: 3.0,
            extendflags: true,
            flagbackup: false,
            ..FlagDataRequest::default()
        };
        let r_obs = run_observation_flagdata_with_policy(
            &obs_ms,
            &req,
            true,
            FlaggingRunPolicy {
                budget_bytes: 32 << 20,
                batch_bytes: 1,
            },
        )
        .unwrap();
        let r_leg = flagdata_path(&leg_ms, &req).unwrap();
        assert_eq!(r_obs.report.flagged_samples, r_leg.flagged_samples);
        assert_eq!(read_flags_by_row(&obs_ms), read_flags_by_row(&leg_ms));

        // F10: Selected-channel full-window growfreq denominator (7/8 selected vs 8/32 full).
        let mut fl0 = vec![false; 32 * 2];
        for c in 0..7 {
            fl0[c * 2] = true;
        }
        fl0[16 * 2] = true;
        let sel_rows = vec![
            SyntheticRowSpec::new(0, 1, 0, 1, 0.0, fl0),
            SyntheticRowSpec::new(0, 1, 0, 1, 10.0, vec![false; 32 * 2]),
        ];
        let sel_ms = build_synthetic_ms(tmp.path(), "rf_sel_ext.ms", 32, 2, &sel_rows);
        let sel_req = FlagDataRequest {
            mode: FlagDataMode::Rflag,
            casa_row_selection: true,
            spw: Some("0:0~7".into()),
            timedev: Some(100.0),
            freqdev: Some(100.0),
            extendflags: true,
            flagbackup: false,
            ..FlagDataRequest::default()
        };
        run_observation_flagdata_with_policy(&sel_ms, &sel_req, true, FlaggingRunPolicy::default())
            .unwrap();
        let fl = read_flags_by_row(&sel_ms);
        assert!(!fl[0][7 * 2] && !fl[0][7 * 2 + 1], "ch=7 must stay clear");
        assert!(fl[0][1], "ch=0 pol=1 must extend from pol=0");
        assert!(
            !fl[0][16 * 2 + 1],
            "unselected ch=16 pol=1 must stay untouched"
        );

        // F16: Cancellation aborts cleanly.
        let cancel = Cancellation::new();
        cancel.cancel();
        let cancel_req = FlagDataRequest {
            cancellation: Some(cancel),
            ..sel_req
        };
        assert!(matches!(
            run_observation_flagdata_with_policy(
                &sel_ms,
                &cancel_req,
                true,
                FlaggingRunPolicy::default()
            ),
            Err(FlaggingError::Interrupted)
        ));
    }
}
