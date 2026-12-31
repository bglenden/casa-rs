// SPDX-License-Identifier: LGPL-3.0-or-later
//! Pre-staging planning for MSv2 RFlag agents inside mixed multi-agent lists.
//!
//! CASA's `FlagAgentRFlag` reads `originalFlagCube_p` for threshold histograms,
//! window statistics, and spectral statistics, while checking and updating
//! `commonFlagCube_p` (and running implicit `FlagAgentExtension` against it).
//! Pre-planning an `Rflag` that follows a potentially mutating agent lets it
//! inspect the untouched `MeasurementSet` view once without copying `FLAG`.

use std::collections::{BTreeMap, BTreeSet};

use ndarray::ArrayD;

use super::autoflag_stream::{
    autoflag_batch_rows, grouped_autoflag_batch, merge_autoflag_changes, pack_baseline_batches,
};
use super::program::{AgentSelection, select_agent};
use super::rflag::{
    apply_rflag_flags_with_plan, extend_autoflag_grouped, extend_rflag_selected_channels,
};
use super::tfcrop::{apply_tfcrop_mask, tfcrop_flag_coordinates};
use super::{
    AveragedAgentInput, AveragedSampleAxes, ChangeSet, FlagDataMode, FlagDataModelFactory,
    FlagDataRequest, FlagTimeSelection, FlaggingError, MeasurementSet, Sample, SampleLoadOptions,
    check_cancelled, clear_flag_row_for_unflag, clip_time, display_ms_path, load_samples,
    write_touched_flag_updates,
};

pub(super) type RflagPlanSlot = Option<Result<Option<RflagPlan>, FlaggingError>>;

pub(super) struct RflagPlanOptions<'a> {
    pub(super) allow_preplan: bool,
    pub(super) local_selection: bool,
    pub(super) calculate: bool,
    pub(super) model_factory: Option<FlagDataModelFactory>,
    pub(super) time_selection: FlagTimeSelection,
    pub(super) cancellation: Option<&'a super::Cancellation>,
}

pub(super) fn plan_program(
    ms: &mut MeasurementSet,
    requests: &[FlagDataRequest],
    options: RflagPlanOptions<'_>,
) -> Result<Vec<RflagPlanSlot>, FlaggingError> {
    let mut seen_mutator = false;
    requests
        .iter()
        .enumerate()
        .map(|(index, request)| {
            check_cancelled(options.cancellation)?;
            let needs = options.allow_preplan
                && index > 0
                && seen_mutator
                && request.casa_row_selection
                && request.mode == FlagDataMode::Rflag;
            if request.mode != FlagDataMode::Summary {
                seen_mutator = true;
            }
            Ok(needs.then(|| {
                plan_rflag(
                    ms,
                    request,
                    options.local_selection,
                    options.calculate,
                    options.model_factory,
                    options.time_selection,
                )
            }))
        })
        .collect()
}

pub(super) struct RflagPlan {
    pub(super) selection: AgentSelection,
    pub(super) data: RflagPlannedData,
}

pub(super) enum RflagPlannedData {
    Skipped,
    Calculated(ChangeSet),
    Candidates(RflagCandidatePlan),
}

#[derive(Default)]
pub(super) struct RflagCandidatePlan {
    rows: BTreeMap<usize, CandidateRowMask>,
    pub(super) thresholds: Option<(f64, f64)>,
    pub(super) selected_rows: Option<usize>,
}

struct CandidateRowMask {
    n_corr: usize,
    n_chan: usize,
    bits: Vec<u64>,
}

impl CandidateRowMask {
    fn new(n_corr: usize, n_chan: usize) -> Self {
        let len = n_corr.saturating_mul(n_chan);
        Self {
            n_corr,
            n_chan,
            bits: vec![0u64; len.div_ceil(64)],
        }
    }

    fn set(&mut self, corr: usize, chan: usize) {
        if corr >= self.n_corr || chan >= self.n_chan {
            return;
        }
        let bit = corr * self.n_chan + chan;
        self.bits[bit >> 6] |= 1u64 << (bit & 63);
    }

    fn is_set(&self, corr: usize, chan: usize) -> bool {
        if corr >= self.n_corr || chan >= self.n_chan {
            return false;
        }
        let bit = corr * self.n_chan + chan;
        (self.bits[bit >> 6] & (1u64 << (bit & 63))) != 0
    }
}

impl RflagCandidatePlan {
    pub(super) fn record_samples(
        &mut self,
        samples: &[Sample],
        modified: &[bool],
        flags_by_row: &BTreeMap<usize, ArrayD<bool>>,
        axes: &AveragedSampleAxes,
    ) {
        let record = |plan: &mut Self, row: usize, corr: usize, chan: usize| {
            let shape = flags_by_row[&row].shape();
            if shape.len() != 2 {
                return;
            }
            plan.rows
                .entry(row)
                .or_insert_with(|| CandidateRowMask::new(shape[0], shape[1]))
                .set(corr, chan);
        };
        if axes.channels_by_row.is_empty() && axes.rows_by_bin.is_empty() {
            for (sample, &hit) in samples.iter().zip(modified) {
                if hit {
                    record(self, sample.row, sample.corr, sample.chan);
                }
            }
            return;
        }
        for (sample, &hit) in samples.iter().zip(modified) {
            if !hit {
                continue;
            }
            for (row, corr, chan) in tfcrop_flag_coordinates(axes, sample) {
                record(self, row, corr, chan);
            }
        }
    }
}

pub(super) fn plan_rflag(
    ms: &mut MeasurementSet,
    request: &FlagDataRequest,
    local_selection: bool,
    calculate: bool,
    model_factory: Option<FlagDataModelFactory>,
    time_selection: FlagTimeSelection,
) -> Result<Option<RflagPlan>, FlaggingError> {
    request.check_cancelled()?;
    let Some(selection) = select_agent(ms, request, local_selection, time_selection, false, None)?
    else {
        return Ok(None);
    };
    if selection
        .correlations
        .as_ref()
        .is_some_and(|selection| !selection.has_active_products())
    {
        return Ok(None);
    }
    let mut candidate_plan = (!calculate).then(RflagCandidatePlan::default);
    let averaging = AveragedAgentInput {
        time: selection.averaged_time.as_ref(),
        uv: selection.averaged_uv.as_ref(),
        view: None,
    };
    let changes = apply_rflag_flags_with_plan(
        ms,
        &selection.rows,
        selection.channels.as_ref(),
        request,
        calculate,
        model_factory,
        averaging,
        false,
        candidate_plan.as_mut(),
    )?;
    if changes.agent_skipped {
        return Ok(Some(RflagPlan {
            selection,
            data: RflagPlannedData::Skipped,
        }));
    }
    let data = if let Some(mut plan) = candidate_plan {
        plan.thresholds = changes.thresholds;
        plan.selected_rows = changes.selected_rows;
        RflagPlannedData::Candidates(plan)
    } else {
        RflagPlannedData::Calculated(changes)
    };
    Ok(Some(RflagPlan { selection, data }))
}

pub(super) fn apply_candidates(
    ms: &mut MeasurementSet,
    selection: &AgentSelection,
    request: &FlagDataRequest,
    plan: RflagCandidatePlan,
) -> Result<ChangeSet, FlaggingError> {
    request.check_cancelled()?;
    let flag_value = request.action.value();
    if !request.extendflags {
        return apply_candidates_without_extend(ms, selection, request, plan, flag_value);
    }
    apply_candidates_with_extend(ms, selection, request, plan, flag_value)
}

fn apply_candidates_without_extend(
    ms: &mut MeasurementSet,
    selection: &AgentSelection,
    request: &FlagDataRequest,
    plan: RflagCandidatePlan,
    flag_value: bool,
) -> Result<ChangeSet, FlaggingError> {
    let mut changes = ChangeSet {
        selected_rows: plan.selected_rows,
        thresholds: plan.thresholds,
        ..ChangeSet::default()
    };
    if plan.rows.is_empty() {
        return Ok(changes);
    }
    let path = display_ms_path(ms);
    let rows: Vec<usize> = plan.rows.keys().copied().collect();
    let loaded = clip_time::read_flags(ms.main_table(), &rows, &path)?;
    let mut updates = BTreeMap::new();
    let mut touched = BTreeSet::new();
    for ((row, mask), mut flags) in plan.rows.into_iter().zip(loaded) {
        let mut row_changed = false;
        if flags.shape() == [mask.n_corr, mask.n_chan] {
            for (word_idx, &word) in mask.bits.iter().enumerate() {
                let mut bits = word;
                while bits != 0 {
                    let offset = bits.trailing_zeros() as usize;
                    bits &= bits - 1;
                    let flat = word_idx * 64 + offset;
                    let corr = flat / mask.n_chan;
                    let chan = flat % mask.n_chan;
                    let cell = &mut flags[[corr, chan]];
                    if *cell != flag_value {
                        *cell = flag_value;
                        changes.changed_samples += 1;
                        row_changed = true;
                    }
                }
            }
        }
        if row_changed {
            touched.insert(row);
            updates.insert(row, flags);
        }
    }
    let update_flag_rows = !request.casa_row_selection || !flag_value;
    write_touched_flag_updates(ms, updates, touched, |_| update_flag_rows, &mut changes)?;
    if !flag_value {
        clear_flag_row_for_unflag(
            ms,
            &selection.rows,
            &path,
            &mut changes,
            request.cancellation.as_ref(),
        )?;
    }
    Ok(changes)
}

fn apply_candidates_with_extend(
    ms: &mut MeasurementSet,
    selection: &AgentSelection,
    request: &FlagDataRequest,
    plan: RflagCandidatePlan,
    flag_value: bool,
) -> Result<ChangeSet, FlaggingError> {
    let path = display_ms_path(ms);
    let timed = clip_time::ordered_baseline_chunks(
        ms,
        &selection.rows,
        request.time_chunk,
        request.combinescans,
        &path,
        request.cancellation.as_ref(),
    )?;
    let batch_rows_limit = autoflag_batch_rows(ms, timed.first().map(|row| row.row));
    let mut changes = ChangeSet {
        selected_rows: plan.selected_rows,
        thresholds: plan.thresholds,
        ..ChangeSet::default()
    };
    let selected_channels = selection.channels.as_ref();
    for chunk_rows in timed.chunk_by(|left, right| left.chunk_key() == right.chunk_key()) {
        for batch in pack_baseline_batches(chunk_rows, batch_rows_limit) {
            request.check_cancelled()?;
            let batch_rows: Vec<usize> = batch.iter().map(|row| row.row).collect();
            let loaded = load_samples(
                ms,
                &batch_rows,
                selected_channels,
                None,
                None,
                SampleLoadOptions {
                    cancellation: request.cancellation.as_ref(),
                    timed: Some(batch),
                    ..SampleLoadOptions::default()
                },
            )?;
            let mut modified = vec![false; loaded.samples.len()];
            for (sample, hit) in loaded.samples.iter().zip(&mut modified) {
                if let Some(mask) = plan.rows.get(&sample.row)
                    && mask.is_set(sample.corr, sample.chan)
                {
                    *hit = true;
                }
            }
            let groups = grouped_autoflag_batch(batch, &loaded.samples);
            if selected_channels.is_some() && loaded.axes.channels_by_row.is_empty() {
                extend_rflag_selected_channels(
                    &groups,
                    &loaded.axes,
                    &loaded.flags_by_row,
                    &mut modified,
                    request,
                )?;
            } else {
                extend_autoflag_grouped(
                    groups.iter().map(|(_, group)| group.as_slice()),
                    &loaded.samples,
                    &mut modified,
                );
            }
            let mut part = apply_tfcrop_mask(
                &loaded.samples,
                &modified,
                loaded.flags_by_row,
                &loaded.axes,
                ms,
                !request.casa_row_selection || !flag_value,
                flag_value,
            )?;
            if !flag_value {
                clear_flag_row_for_unflag(
                    ms,
                    &batch_rows,
                    &path,
                    &mut part,
                    request.cancellation.as_ref(),
                )?;
            }
            merge_autoflag_changes(&mut changes, part);
        }
    }
    Ok(changes)
}
