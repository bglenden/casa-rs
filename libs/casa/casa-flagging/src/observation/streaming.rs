// SPDX-License-Identifier: LGPL-3.0-or-later
//! Observation-boundary flagging execution (`Manual`, `Clip`, `Quack`, `Shadow`, `Elevation`, `Antint`, `Summary`, and multi-pass delegates).

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use casa_core::Complex32;
use casa_core::measures::MjdHighPrec;
use casa_ms::observation_io::selection::ObservationSelection;
use casa_ms::observation_io::{OpenOptions, UpdateSession, open, open_update};
use casa_observation::{
    AccessRequest, AliasScope, BatchBuffers, Catalogue, CorrelationRequest, FieldSelection,
    Grouping, Observation, ObservationError, PartitionId, PatchValues, ReadEvent, Roles,
    TimeSelection, UpdateTarget, VisibilityBatch, WeightRequest, WritableRole,
};
use ndarray::{Array3, ArrayView3};

use crate::{
    FlagDataAction, FlagDataColumn, FlagDataMode, FlagDataReport, FlagDataRequest, FlaggingError,
};

use super::geometry::{ElevationEvaluator, QuackScanBounds, ShadowEvaluator, quack_disabled};
use super::memory::{FlaggingRunPolicy, MemoryTracker, ObservationFlagReport};
use super::plan::{
    FlaggingPlan, partition_needs_scan, preflight_rflag_scales, resolve_primary_group,
    roles_for_mode, shadow_supports_time_centroid, validate_requested_data_groups,
};
use super::rflag_growtime::{is_time_selected, row_selected_at};
use super::summary::SummaryAccumulator;
use super::{
    ClipCorrelationPlan, ClipMetric, ClipProjection, FlaggingUpdate, apply_autoflag_correlation,
    map_obs_error, resolve_clip_correlations, resolve_stored_agent_correlations,
};

struct PreparedAgent {
    selection: ObservationSelection,
    plan: FlaggingPlan,
    clip_correlations: Option<ClipCorrelationPlan>,
    direct_correlations: Option<BTreeMap<PartitionId, Vec<usize>>>,
    summary: Option<SummaryAccumulator>,
}

struct OpenedStore {
    session: Option<UpdateSession>,
    ro_obs: Option<Box<dyn Observation>>,
    bindings: Vec<Option<usize>>,
    open_update_err: Option<ObservationError>,
}

impl OpenedStore {
    fn observation(&self) -> &dyn Observation {
        match (&self.session, &self.ro_obs) {
            (Some(s), _) => s.observation(),
            (_, Some(o)) => o.as_ref(),
            _ => unreachable!(),
        }
    }
}

fn open_for_requests(
    path: &Path,
    requests: &[FlagDataRequest],
    write_flags: bool,
) -> Result<OpenedStore, FlaggingError> {
    let options = flagging_open_options();
    let mut targets = Vec::new();
    let bindings: Vec<Option<usize>> = requests
        .iter()
        .map(|req| {
            if !write_flags || req.mode == FlagDataMode::Summary {
                return None;
            }
            let target = update_target(req);
            let idx = targets
                .iter()
                .position(|existing| *existing == target)
                .unwrap_or_else(|| {
                    targets.push(target);
                    targets.len() - 1
                });
            Some(idx)
        })
        .collect();

    if !write_flags || targets.is_empty() {
        let obs = open(path, &options).map_err(|e| map_obs_error(path, e))?;
        return Ok(OpenedStore {
            session: None,
            ro_obs: Some(obs),
            bindings,
            open_update_err: None,
        });
    }

    let any_non_base = targets.iter().any(|t| t.data_group != "base");
    match open_update(path, &options, &targets) {
        Ok(session) => Ok(OpenedStore {
            session: Some(session),
            ro_obs: None,
            bindings,
            open_update_err: None,
        }),
        Err(err @ ObservationError::InvalidRequest { .. }) if any_non_base => {
            // Non-base target data group (e.g. "corrected") may be missing; open
            // read-only first so validate_requested_data_groups emits Missing*Column.
            let obs = open(path, &options).map_err(|e| map_obs_error(path, e))?;
            Ok(OpenedStore {
                session: None,
                ro_obs: Some(obs),
                bindings,
                open_update_err: Some(err),
            })
        }
        Err(err) => Err(map_obs_error(path, err)),
    }
}

pub(crate) fn run_single(
    path: &Path,
    request: &FlagDataRequest,
    write_flags: bool,
    policy: FlaggingRunPolicy,
) -> Result<ObservationFlagReport, FlaggingError> {
    let mut reports = run_requests(path, std::slice::from_ref(request), write_flags, policy)?;
    Ok(reports.pop().expect("single request produces one report"))
}

pub(super) fn run_program(
    path: &Path,
    requests: &[FlagDataRequest],
    write_flags: bool,
    policy: FlaggingRunPolicy,
) -> Result<Vec<Option<FlagDataReport>>, FlaggingError> {
    Ok(run_requests(path, requests, write_flags, policy)?
        .into_iter()
        .map(|r| Some(r.report))
        .collect())
}

fn run_requests(
    path: &Path,
    requests: &[FlagDataRequest],
    write_flags: bool,
    policy: FlaggingRunPolicy,
) -> Result<Vec<ObservationFlagReport>, FlaggingError> {
    let is_msv4 = casa_ms::observation_io::is_msv4_store(path);
    let mut opened = open_for_requests(path, requests, write_flags)?;
    let mut prepared_list = Vec::with_capacity(requests.len());
    let mut selected_for_backup = BTreeSet::new();

    for (request, &binding) in requests.iter().zip(&opened.bindings) {
        request.check_cancelled()?;
        let agent_write = binding.is_some();
        let prepared = prepare_agent(
            path,
            opened.observation(),
            is_msv4,
            request,
            agent_write,
            policy,
        )?;
        if requests.len() > 1 && request.mode == FlagDataMode::Rflag {
            preflight_rflag_scales(
                opened.observation(),
                &prepared.selection,
                request,
                &prepared.plan,
                policy,
            )?;
        }
        if let Some(index) = binding {
            selected_for_backup.extend(
                prepared
                    .selection
                    .channels_by_partition
                    .keys()
                    .map(|&partition| (partition, index)),
            );
        }
        prepared_list.push(prepared);
    }
    if let Some(err) = opened.open_update_err.take() {
        return Err(map_obs_error(path, err));
    }

    let any_backed = requests
        .iter()
        .any(|r| r.flagbackup && r.mode != FlagDataMode::Summary);
    let mut backup_version = if write_flags
        && any_backed
        && let Some(session) = &mut opened.session
        && session.is_msv4()
    {
        if let Some(first) = requests.first() {
            first.check_cancelled()?;
        }
        Some(save_flag_backup(
            path,
            session,
            selected_for_backup,
            policy,
        )?)
    } else {
        None
    };

    let mut reports = Vec::with_capacity(requests.len());
    for ((request, prepared), binding) in requests
        .iter()
        .zip(prepared_list)
        .zip(opened.bindings.iter().copied())
    {
        request.check_cancelled()?;
        let update = binding.and_then(|index| {
            opened
                .session
                .as_ref()
                .map(|session| FlaggingUpdate { session, index })
        });
        let mut result = run_prepared(
            path,
            opened.observation(),
            is_msv4,
            request,
            prepared,
            binding.is_some(),
            policy,
            update.as_ref(),
        )?;
        if backup_version.is_some() {
            result.report.backup_version = backup_version.take();
        }
        reports.push(result);
    }
    Ok(reports)
}

fn flagging_open_options() -> OpenOptions {
    OpenOptions {
        omit_owned_flag_versions: true,
        ..OpenOptions::default()
    }
}

fn update_target(request: &FlagDataRequest) -> UpdateTarget {
    UpdateTarget {
        data_group: resolve_primary_group(request).to_owned(),
        role: WritableRole::Flags,
        aliases: AliasScope::Accept,
        create: false,
    }
}

fn prepare_agent(
    path: &Path,
    obs: &dyn Observation,
    is_msv4: bool,
    request: &FlagDataRequest,
    write_flags: bool,
    policy: FlaggingRunPolicy,
) -> Result<PreparedAgent, FlaggingError> {
    request.check_cancelled()?;
    let cat = obs.catalogue();
    let spw = request
        .spw
        .as_deref()
        .or(request.selection.spw.as_deref())
        .unwrap_or("");
    let mut selection = ObservationSelection::resolve(obs, spw, &request.selection)
        .map_err(|e| map_obs_error(path, e))?;
    if matches!(
        request.mode,
        FlagDataMode::Clip | FlagDataMode::Tfcrop | FlagDataMode::Rflag
    ) && let Some(bins) = request.clip_channel_bins.as_deref()
        && bins.len() != 1
        && bins.len() != cat.windows.len()
    {
        return Err(FlaggingError::InvalidClipChannelBins);
    }

    let summary = (request.mode == FlagDataMode::Summary)
        .then(|| SummaryAccumulator::new(request, is_msv4, cat))
        .transpose()?;
    let clip_correlations = (request.mode == FlagDataMode::Clip)
        .then(|| resolve_clip_correlations(path, cat, &selection, request))
        .transpose()?;
    let direct_correlations = if matches!(
        request.mode,
        FlagDataMode::Manual
            | FlagDataMode::Quack
            | FlagDataMode::Shadow
            | FlagDataMode::Elevation
            | FlagDataMode::Antint
    ) {
        resolve_stored_agent_correlations(cat, &selection, request.correlation.as_deref())
    } else {
        None
    };
    apply_autoflag_correlation(cat, &mut selection, request)?;

    let primary_group = resolve_primary_group(request);
    validate_requested_data_groups(cat, &selection, request, primary_group)?;
    let plan = FlaggingPlan::build(obs, &selection, request, write_flags, policy)?;
    Ok(PreparedAgent {
        selection,
        plan,
        clip_correlations,
        direct_correlations,
        summary,
    })
}

fn save_flag_backup(
    path: &Path,
    session: &mut UpdateSession,
    selected: impl IntoIterator<Item = (PartitionId, usize)>,
    policy: FlaggingRunPolicy,
) -> Result<String, FlaggingError> {
    session
        .save_flag_backup(
            selected,
            "flagdata",
            &crate::flagging::autosave_comment(),
            policy.budget_bytes,
        )
        .map_err(|error| match error {
            ObservationError::InvalidRequest { reason } => FlaggingError::ObservationUnsupported {
                parameter: "flagbackup",
                reason,
            },
            ObservationError::OverBudget { .. } => map_obs_error(path, error),
            other => FlaggingError::FlagVersion {
                path: path.display().to_string(),
                reason: format!("save flagdata auto-backup: {other}"),
            },
        })
}

#[expect(
    clippy::too_many_arguments,
    reason = "executes an admitted agent against the selected observation and update"
)]
fn run_prepared(
    path: &Path,
    obs: &dyn Observation,
    is_msv4: bool,
    request: &FlagDataRequest,
    prepared: PreparedAgent,
    write_flags: bool,
    policy: FlaggingRunPolicy,
    session: Option<&FlaggingUpdate<'_>>,
) -> Result<ObservationFlagReport, FlaggingError> {
    let cat = obs.catalogue();
    let spw_ids: BTreeMap<PartitionId, i32> = prepared
        .selection
        .channels_by_partition
        .keys()
        .map(|&pid| (pid, cat.partition(pid).window.0 as i32))
        .collect();

    match request.mode {
        FlagDataMode::Extend => super::extend::run_extend(
            obs,
            &prepared.selection,
            request,
            &prepared.plan,
            write_flags,
            policy,
            session,
        ),
        FlagDataMode::Tfcrop => super::tfcrop::run_tfcrop(
            obs,
            &prepared.selection,
            request,
            &prepared.plan,
            write_flags,
            policy,
            session,
        ),
        FlagDataMode::Rflag => super::rflag::run_rflag(
            obs,
            &prepared.selection,
            &spw_ids,
            request,
            &prepared.plan,
            write_flags,
            policy,
            session,
        ),
        _ => run_direct_modes(
            path,
            obs,
            is_msv4,
            &spw_ids,
            request,
            prepared,
            write_flags,
            policy,
            session,
        ),
    }
}

fn empty_direct_report(
    mode: FlagDataMode,
    plan: &FlaggingPlan,
    tracker: &MemoryTracker,
) -> ObservationFlagReport {
    let (peak_memory, peak_total_bytes) = tracker.peak();
    ObservationFlagReport {
        report: FlagDataReport {
            mode,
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
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "streams single/2-pass direct flagging modes over observation"
)]
fn run_direct_modes(
    path: &Path,
    obs: &dyn Observation,
    is_msv4: bool,
    spw_ids: &BTreeMap<PartitionId, i32>,
    request: &FlagDataRequest,
    mut prepared: PreparedAgent,
    write_flags: bool,
    policy: FlaggingRunPolicy,
    session: Option<&FlaggingUpdate<'_>>,
) -> Result<ObservationFlagReport, FlaggingError> {
    request.check_cancelled()?;
    let mut tracker = MemoryTracker::new(policy.budget_bytes);
    let cat = obs.catalogue();
    let mjd0 = MjdHighPrec::new(0.0, 0.0);

    let clip_spec = (request.mode == FlagDataMode::Clip).then(|| prepare_clip_spec(request));
    if clip_spec.as_ref().is_some_and(|s| s.disabled)
        || (request.mode == FlagDataMode::Quack && quack_disabled(request))
        || (request.mode == FlagDataMode::Shadow && !request.shadow.enabled)
    {
        return Ok(empty_direct_report(request.mode, &prepared.plan, &tracker));
    }

    let quack_bounds = (request.mode == FlagDataMode::Quack)
        .then(|| {
            QuackScanBounds::scan(
                obs,
                &prepared.selection,
                &prepared.plan.data_group,
                request,
                policy.batch_bytes,
                &mut tracker,
            )
        })
        .transpose()?;
    let mut shadow_eval = (request.mode == FlagDataMode::Shadow)
        .then(|| ShadowEvaluator::new(cat, &request.shadow))
        .transpose()?;
    let mut elev_eval = (request.mode == FlagDataMode::Elevation)
        .then(|| ElevationEvaluator::new(cat))
        .transpose()?;
    let antint_ref_id = if request.mode == FlagDataMode::Antint {
        resolve_antint_ref_antenna(cat, &request.antint.reference_antenna, is_msv4)
    } else {
        None
    };

    let mut summary = prepared.summary.take();
    let mut totals = DirectTotals::default();
    let mut shadow_hits = Vec::new();
    let mut ctx = DirectModeCtx {
        path,
        obs,
        selection: &prepared.selection,
        spw_ids,
        request,
        plan: &prepared.plan,
        write_flags,
        policy,
        session,
        mjd0,
        quack_bounds: quack_bounds.as_ref(),
        shadow_eval: shadow_eval.as_mut(),
        shadow_hits: &mut shadow_hits,
        elev_eval: elev_eval.as_mut(),
        antint_ref_id,
        summary: summary.as_mut(),
        clip_spec: clip_spec.as_ref(),
        clip_correlations: prepared.clip_correlations.as_ref(),
        direct_correlations: prepared.direct_correlations.as_ref(),
        tracker: &mut tracker,
        totals: &mut totals,
    };
    for (&pid, sel_chans) in &prepared.selection.channels_by_partition {
        run_direct_partition(&mut ctx, pid, sel_chans)?;
    }

    if let Some(acc) = summary {
        if totals.selected_rows == 0 {
            return Err(FlaggingError::MutateFlags {
                path: path.display().to_string(),
                reason: "MSSelectionNullSelection : The selected table has zero rows.".into(),
            });
        }
        let rep = acc.finish(path, totals.selected_rows)?;
        let (peak_memory, peak_total_bytes) = tracker.peak();
        return Ok(ObservationFlagReport {
            report: rep,
            plan: prepared.plan,
            peak_memory,
            peak_total_bytes,
        });
    }

    let (peak_memory, peak_total_bytes) = tracker.peak();
    Ok(ObservationFlagReport {
        report: FlagDataReport {
            mode: request.mode,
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
        plan: prepared.plan,
        peak_memory,
        peak_total_bytes,
    })
}

#[derive(Default)]
struct DirectTotals {
    selected_rows: usize,
    changed_rows: usize,
    changed_samples: usize,
    flagged_samples: usize,
    total_samples: usize,
}

struct DirectModeCtx<'a> {
    path: &'a Path,
    obs: &'a dyn Observation,
    selection: &'a ObservationSelection,
    spw_ids: &'a BTreeMap<PartitionId, i32>,
    request: &'a FlagDataRequest,
    plan: &'a FlaggingPlan,
    write_flags: bool,
    policy: FlaggingRunPolicy,
    session: Option<&'a FlaggingUpdate<'a>>,
    mjd0: MjdHighPrec,
    quack_bounds: Option<&'a QuackScanBounds>,
    shadow_eval: Option<&'a mut ShadowEvaluator>,
    shadow_hits: &'a mut Vec<bool>,
    elev_eval: Option<&'a mut ElevationEvaluator>,
    antint_ref_id: Option<usize>,
    summary: Option<&'a mut SummaryAccumulator>,
    clip_spec: Option<&'a ClipSpec>,
    clip_correlations: Option<&'a ClipCorrelationPlan>,
    direct_correlations: Option<&'a BTreeMap<PartitionId, Vec<usize>>>,
    tracker: &'a mut MemoryTracker,
    totals: &'a mut DirectTotals,
}

fn run_direct_partition(
    ctx: &mut DirectModeCtx<'_>,
    pid: PartitionId,
    sel_chans: &[usize],
) -> Result<(), FlaggingError> {
    ctx.request.check_cancelled()?;
    let cat = ctx.obs.catalogue();
    let entry = cat.partition(pid);
    let request = ctx.request;
    let plan = ctx.plan;
    let selection = ctx.selection;
    let kept_bls = selection.baseline_indices(pid);
    let row_corrs: Vec<usize> = selection
        .correlation_indices(pid)
        .map(<[usize]>::to_vec)
        .unwrap_or_else(|| (0..entry.correlations.len()).collect());
    let write_corrs: &[usize] = ctx
        .direct_correlations
        .and_then(|map| map.get(&pid))
        .map_or(&row_corrs, Vec::as_slice);
    let summary_planes = ctx
        .summary
        .as_ref()
        .and_then(|summary| summary.planes(&entry.correlations, &row_corrs));

    let needs_model = matches!(request.mode, FlagDataMode::Clip)
        && matches!(
            request.data_column,
            FlagDataColumn::Residual | FlagDataColumn::ResidualData
        );
    let mut r = roles_for_mode(
        request,
        selection,
        partition_needs_scan(request, selection, !entry.scans.is_empty()),
    );
    if request.mode == FlagDataMode::Shadow
        && shadow_supports_time_centroid(
            ctx.obs,
            pid,
            &plan.data_group,
            r,
            entry.frequencies_hz.len(),
        )
    {
        r.time_centroid = true;
    }

    let mut eff_batch =
        effective_batch_bytes(ctx.obs, pid, &plan.data_group, r, ctx.policy.batch_bytes)?;
    if needs_model {
        eff_batch = eff_batch.max(effective_batch_bytes(
            ctx.obs,
            pid,
            "model",
            r,
            ctx.policy.batch_bytes,
        )?);
    }
    let req = AccessRequest {
        partitions: vec![pid],
        data_group: plan.data_group.clone(),
        roles: r,
        channels: 0..entry.frequencies_hz.len(),
        times: TimeSelection::All,
        fields: FieldSelection::All,
        weights: WeightRequest::Stored,
        correlations: CorrelationRequest::ALL,
        grouping: Grouping::None,
        batch_bytes: eff_batch,
    };

    let mut updater = if ctx.write_flags && request.mode != FlagDataMode::Summary {
        ctx.session
            .map(|s| s.updater(&req))
            .transpose()
            .map_err(|e| map_obs_error(ctx.path, e))?
    } else {
        None
    };
    let mut model_trav = if needs_model {
        let m_req = AccessRequest {
            data_group: "model".to_string(),
            ..req.clone()
        };
        Some(
            ctx.obs
                .bind_read(&m_req)
                .map_err(|e| map_obs_error(ctx.path, e))?,
        )
    } else {
        None
    };
    let mut model_buf = BatchBuffers::default();
    let mut trav = ctx
        .obs
        .bind_read(&req)
        .map_err(|e| map_obs_error(ctx.path, e))?;
    let mut buf = BatchBuffers::default();
    let mut patch_mask = Array3::<bool>::from_elem((0, 0, 0), false);

    while let Some(ev) = trav
        .next(&mut buf)
        .map_err(|e| map_obs_error(ctx.path, e))?
    {
        request.check_cancelled()?;
        let ReadEvent::Batch(b) = ev else {
            continue;
        };
        let has_model = super::sync_model_batch(&mut model_trav, &mut model_buf, b.times())?;
        let model_vals = if has_model {
            let mv = model_buf
                .batch()
                .expect("synced model batch")
                .group
                .values
                .expect("validated model values");
            if mv.shape() != b.shape() {
                return Err(FlaggingError::MutateFlags {
                    path: ctx.path.display().to_string(),
                    reason: format!(
                        "model batch shape {:?} diverged from visibility batch shape {:?}",
                        mv.shape(),
                        b.shape()
                    ),
                });
            }
            Some(mv)
        } else {
            None
        };

        let shape = b.shape();
        let mask_len = shape[0].saturating_mul(shape[1]).saturating_mul(shape[2]);
        let bytes_per_elem = if r.values { 13usize } else { 5usize };
        let payload_bytes = mask_len
            .saturating_mul(bytes_per_elem)
            .saturating_mul(if has_model { 2 } else { 1 });
        ctx.tracker
            .set_payload("streaming batch payload", payload_bytes)?;

        if let Some(acc) = ctx.summary.as_deref_mut() {
            let rows = acc.record_batch(
                ctx.path,
                &b,
                cat,
                pid,
                ctx.spw_ids[&pid],
                sel_chans,
                &row_corrs,
                summary_planes.as_deref().unwrap_or(&row_corrs),
                selection,
            )?;
            ctx.totals.selected_rows += rows;
            ctx.tracker
                .set_aggregate("summary breakdown", acc.held_bytes())?;
            continue;
        }

        ctx.tracker.set_masks("batch patch mask", mask_len)?;
        if patch_mask.dim() != (shape[0], shape[1], shape[2]) {
            patch_mask = Array3::from_elem((shape[0], shape[1], shape[2]), false);
        } else {
            patch_mask.fill(false);
        }
        let unflag = matches!(request.action, FlagDataAction::Unflag);
        let any_changed = process_direct_batch(
            ctx,
            pid,
            sel_chans,
            kept_bls,
            &row_corrs,
            write_corrs,
            &b,
            model_vals,
            unflag,
            &mut patch_mask,
        )?;
        if ctx.write_flags
            && any_changed
            && let Some(up) = updater.as_deref_mut()
        {
            request.check_cancelled()?;
            ctx.tracker
                .set_queued("direct updater window", patch_mask.len())?;
            let pv = if unflag {
                PatchValues::Flags {
                    set: None,
                    clear: Some(patch_mask.view()),
                }
            } else {
                PatchValues::Flags {
                    set: Some(patch_mask.view()),
                    clear: None,
                }
            };
            up.write(&b, &[pv])
                .map_err(|e| map_obs_error(ctx.path, e))?;
        }
    }
    ctx.tracker.set_payload("direct payload released", 0)?;
    ctx.tracker.set_masks("direct masks released", 0)?;
    if let Some(up) = updater.take() {
        let rep = up.finish().map_err(|e| map_obs_error(ctx.path, e))?;
        ctx.tracker
            .set_queued("updater finish held bytes", rep.held_bytes)?;
    }
    ctx.tracker.release_partition_scratch()
}

#[expect(
    clippy::too_many_arguments,
    reason = "evaluates flags for one direct streaming batch"
)]
fn process_direct_batch(
    ctx: &mut DirectModeCtx<'_>,
    pid: PartitionId,
    sel_chans: &[usize],
    kept_bls: &[usize],
    row_corrs: &[usize],
    write_corrs: &[usize],
    b: &VisibilityBatch<'_>,
    model_vals: Option<ArrayView3<'_, Complex32>>,
    unflag: bool,
    patch_mask: &mut Array3<bool>,
) -> Result<bool, FlaggingError> {
    let cat = ctx.obs.catalogue();
    let entry = cat.partition(pid);
    let n_ch_full = entry.frequencies_hz.len();
    let n_corr_full = entry.correlations.len();
    let selection = ctx.selection;
    let request = ctx.request;
    let scans = b.scan;
    let flags = b.group.flags.expect("flags");
    let weights = b.group.weights.expect("weights");
    let vals = b.group.values;
    let in_b = b.samples_per_time();
    let mut any_changed = false;
    let clip_plan = ctx.clip_correlations;
    let clip_projs = clip_plan.and_then(|plan| plan.by_partition.get(&pid).map(Vec::as_slice));
    let mut clip_plane_hits = vec![false; n_corr_full];

    for t in 0..b.times() {
        let field_id = b.field[t];
        let mjd_s = b.time.seconds_since(t, ctx.mjd0);
        let scan_id = if let Some(scans) = scans {
            let sid = scans[t];
            if !is_time_selected(selection, cat, pid, field_id, sid, mjd_s) {
                continue;
            }
            Some(sid)
        } else {
            if !selection.field_selected(field_id)
                || !selection.time_selected(mjd_s)
                || selection.scan_ranges.is_some()
            {
                continue;
            }
            None
        };
        if let Some(shadow_eval) = ctx.shadow_eval.as_deref_mut() {
            shadow_eval.eval_integration(
                b,
                t,
                field_id,
                cat,
                pid,
                kept_bls,
                sel_chans,
                row_corrs,
                selection,
                mjd_s,
                ctx.mjd0,
                ctx.shadow_hits,
            )?;
        }
        let quack_hit = scan_id.is_some_and(|sid| {
            ctx.quack_bounds
                .is_some_and(|qb| qb.integration_selected(cat, sid, mjd_s, request))
        });
        let antint_flagged = if request.mode == FlagDataMode::Antint {
            ctx.antint_ref_id.is_some_and(|ref_ant_id| {
                ref_ant_flagged_integration(
                    b,
                    cat,
                    pid,
                    t,
                    kept_bls,
                    n_ch_full,
                    n_corr_full,
                    selection,
                    ref_ant_id,
                    request.antint.min_channel_fraction,
                )
            })
        } else {
            false
        };

        for (bl_pos, &bl_idx) in kept_bls.iter().enumerate() {
            let s = t * in_b + bl_idx;
            let bl = b.baselines[bl_idx];
            if request.mode == FlagDataMode::Manual
                && request.action == FlagDataAction::Flag
                && request.autocorr
                && bl.antenna1 != bl.antenna2
            {
                continue;
            }
            if !row_selected_at(b, weights, s, pid, sel_chans, row_corrs, selection) {
                continue;
            }
            ctx.totals.selected_rows += 1;

            let row_changed = if let Some(spec) = ctx.clip_spec {
                eval_clip_row(
                    s,
                    sel_chans,
                    row_corrs,
                    flags,
                    weights,
                    vals,
                    model_vals,
                    request.data_column,
                    spec,
                    clip_plan.and_then(|p| p.metric),
                    clip_projs.unwrap_or(&[]),
                    unflag,
                    &mut clip_plane_hits,
                    patch_mask,
                    ctx.totals,
                    &mut any_changed,
                )
            } else {
                let row_hit = match request.mode {
                    FlagDataMode::Manual => true,
                    FlagDataMode::Quack => quack_hit,
                    FlagDataMode::Shadow => ctx.shadow_hits.get(bl_pos).copied().unwrap_or(false),
                    FlagDataMode::Elevation => ctx
                        .elev_eval
                        .as_deref_mut()
                        .expect("elev evaluator")
                        .sample_outside_limits(
                            cat,
                            field_id,
                            b.time.reference(),
                            mjd_s,
                            bl.antenna1.0 as usize,
                            bl.antenna2.0 as usize,
                            request.elevation_limits_deg,
                        )?,
                    FlagDataMode::Antint => antint_flagged,
                    _ => false,
                };
                apply_row_hit(
                    s,
                    sel_chans,
                    write_corrs,
                    flags,
                    weights,
                    row_hit,
                    unflag,
                    patch_mask,
                    ctx.totals,
                    &mut any_changed,
                )
            };
            if row_changed {
                ctx.totals.changed_rows += 1;
            }
        }
    }
    Ok(any_changed)
}

#[expect(
    clippy::too_many_arguments,
    reason = "applies a uniform row-level hit mask to selected channels and correlations"
)]
fn apply_row_hit(
    s: usize,
    sel_chans: &[usize],
    write_corrs: &[usize],
    flags: ArrayView3<'_, bool>,
    weights: ArrayView3<'_, f32>,
    row_hit: bool,
    unflag: bool,
    patch_mask: &mut Array3<bool>,
    totals: &mut DirectTotals,
    any_changed: &mut bool,
) -> bool {
    let mut row_changed = false;
    for &c in sel_chans {
        for &p in write_corrs {
            if unflag && !weights[[s, c, p]].is_finite() {
                continue;
            }
            totals.total_samples += 1;
            let cur_fl = flags[[s, c, p]];
            record_cell_change(
                s,
                c,
                p,
                cur_fl,
                row_hit,
                unflag,
                patch_mask,
                totals,
                &mut row_changed,
                any_changed,
            );
        }
    }
    row_changed
}

#[expect(
    clippy::too_many_arguments,
    reason = "evaluates clip projections (stored and derived Stokes) without overlap double-counting"
)]
fn eval_clip_row(
    s: usize,
    sel_chans: &[usize],
    row_corrs: &[usize],
    flags: ArrayView3<'_, bool>,
    weights: ArrayView3<'_, f32>,
    vals: Option<ArrayView3<'_, Complex32>>,
    model_vals: Option<ArrayView3<'_, Complex32>>,
    data_column: FlagDataColumn,
    spec: &ClipSpec,
    metric: Option<ClipMetric>,
    projections: &[ClipProjection],
    unflag: bool,
    plane_hits: &mut [bool],
    patch_mask: &mut Array3<bool>,
    totals: &mut DirectTotals,
    any_changed: &mut bool,
) -> bool {
    let is_weight = matches!(
        data_column,
        FlagDataColumn::Weight | FlagDataColumn::WeightSpectrum
    );
    let mut row_changed = false;
    for &c in sel_chans {
        plane_hits.fill(false);
        for &proj in projections {
            let hit = if is_weight {
                let scalar = match proj {
                    ClipProjection::Stored(p) => f64::from(weights[[s, c, p]]),
                    ClipProjection::Stokes(l, r, comb) => {
                        f64::from(comb.apply_real(weights[[s, c, l]], weights[[s, c, r]]))
                    }
                };
                clip_scalar_hit(scalar, spec)
            } else {
                let v_arr = vals.expect("values");
                let sample = |p: usize| {
                    let v = v_arr[[s, c, p]];
                    if let Some(mv) = model_vals {
                        v - mv[[s, c, p]]
                    } else {
                        v
                    }
                };
                let z = match proj {
                    ClipProjection::Stored(p) => sample(p),
                    ClipProjection::Stokes(l, r, comb) => comb.apply32(sample(l), sample(r)),
                };
                clip_complex_hit(z, metric, spec)
            };
            if hit {
                match proj {
                    ClipProjection::Stored(p) => {
                        if let Some(slot) = plane_hits.get_mut(p) {
                            *slot = true;
                        }
                    }
                    ClipProjection::Stokes(l, r, _) => {
                        if let Some(slot) = plane_hits.get_mut(l) {
                            *slot = true;
                        }
                        if let Some(slot) = plane_hits.get_mut(r) {
                            *slot = true;
                        }
                    }
                }
            }
        }
        for &p in row_corrs {
            if unflag && !weights[[s, c, p]].is_finite() {
                continue;
            }
            totals.total_samples += 1;
            let cur_fl = flags[[s, c, p]];
            let hit = plane_hits.get(p).copied().unwrap_or(false);
            record_cell_change(
                s,
                c,
                p,
                cur_fl,
                hit,
                unflag,
                patch_mask,
                totals,
                &mut row_changed,
                any_changed,
            );
        }
    }
    row_changed
}

#[expect(
    clippy::too_many_arguments,
    reason = "updates patch mask and report counters for one cell transition"
)]
#[inline]
fn record_cell_change(
    s: usize,
    c: usize,
    p: usize,
    cur_fl: bool,
    hit: bool,
    unflag: bool,
    patch_mask: &mut Array3<bool>,
    totals: &mut DirectTotals,
    row_changed: &mut bool,
    any_changed: &mut bool,
) {
    if unflag {
        if hit && cur_fl {
            patch_mask[[s, c, p]] = true;
            totals.changed_samples += 1;
            *row_changed = true;
            *any_changed = true;
        }
        totals.flagged_samples += usize::from(cur_fl && !hit);
    } else {
        if hit && !cur_fl {
            patch_mask[[s, c, p]] = true;
            totals.changed_samples += 1;
            *row_changed = true;
            *any_changed = true;
        }
        totals.flagged_samples += usize::from(cur_fl || hit);
    }
}

pub(crate) fn effective_batch_bytes(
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
        fields: FieldSelection::All,
        weights: WeightRequest::Stored,
        correlations: CorrelationRequest::ALL,
        grouping: Grouping::None,
        batch_bytes: usize::MAX,
    };
    let est = obs
        .estimate(&probe)
        .map_err(|e| map_obs_error("<obs>".as_ref(), e))?;
    let min_time = est
        .partitions
        .first()
        .map_or(1, casa_observation::PartitionEstimate::held_bytes_per_time)
        .max(1);
    Ok(requested.max(min_time))
}

struct ClipSpec {
    disabled: bool,
    zeros: bool,
    bounds: Option<[f64; 2]>,
    outside: bool,
}

fn prepare_clip_spec(request: &FlagDataRequest) -> ClipSpec {
    let Some(outside) = request.clipoutside else {
        return ClipSpec {
            disabled: true,
            zeros: false,
            bounds: None,
            outside: true,
        };
    };
    ClipSpec {
        disabled: false,
        zeros: request.clipzeros,
        bounds: request.clip_bounds(),
        outside,
    }
}

fn clip_matches_bounds(value: f64, [lo, hi]: [f64; 2], outside: bool) -> bool {
    if outside {
        value < lo || value > hi
    } else {
        value >= lo && value <= hi
    }
}

fn clip_scalar_hit(value: f64, spec: &ClipSpec) -> bool {
    if !value.is_finite() {
        return true;
    }
    if spec.zeros && value.abs() <= f64::from(f32::EPSILON) {
        return true;
    }
    spec.bounds
        .is_some_and(|bounds| clip_matches_bounds(value, bounds, spec.outside))
}

fn clip_complex_hit(value: Complex32, metric: Option<ClipMetric>, spec: &ClipSpec) -> bool {
    if let Some(metric) = metric {
        return clip_scalar_hit(f64::from(metric.apply32(value)), spec);
    }
    let norm = f64::from(value.norm());
    if !norm.is_finite() {
        return true;
    }
    let eps = f64::from(f32::EPSILON);
    if spec.zeros && f64::from(value.re * value.re + value.im * value.im) <= eps * eps {
        return true;
    }
    spec.bounds
        .is_some_and(|bounds| clip_matches_bounds(norm, bounds, spec.outside))
}

fn resolve_antint_ref_antenna(cat: &Catalogue, raw: &str, is_msv4: bool) -> Option<usize> {
    let target = raw.trim();
    if target.is_empty() || cat.antennas.len() < 2 {
        return None;
    }
    if let Some(pos) = cat.antennas.iter().position(|ant| ant.name == target) {
        return Some(pos);
    }
    if is_msv4 {
        // XRADIO names MSv4 antennas "<name>_<station>". Match bare "<name>" without
        // colliding with unrelated names sharing a prefix.
        return cat.antennas.iter().position(|ant| {
            !ant.station.is_empty()
                && ant
                    .name
                    .strip_suffix(&ant.station)
                    .and_then(|prefix| prefix.strip_suffix('_'))
                    == Some(target)
        });
    }
    None
}

#[expect(
    clippy::too_many_arguments,
    reason = "evaluates CASA reference-antenna integration flagging across all SPW channels and correlations"
)]
fn ref_ant_flagged_integration(
    b: &VisibilityBatch<'_>,
    cat: &Catalogue,
    pid: PartitionId,
    t: usize,
    kept_bls: &[usize],
    n_ch_full: usize,
    n_corr_full: usize,
    selection: &ObservationSelection,
    ref_ant_id: usize,
    min_channel_fraction: f64,
) -> bool {
    let antenna_count = cat.antennas.len();
    if antenna_count < 2 || n_ch_full == 0 || n_corr_full == 0 {
        return false;
    }
    let flags = b.group.flags.expect("flags");
    let weights = b.group.weights.expect("weights");
    let in_b = b.samples_per_time();
    let mut flags_by_other: BTreeMap<usize, Vec<bool>> = BTreeMap::new();
    for &bl_idx in kept_bls {
        let bl = b.baselines[bl_idx];
        let a1 = bl.antenna1.0 as usize;
        let a2 = bl.antenna2.0 as usize;
        if a1 >= antenna_count || a2 >= antenna_count {
            continue;
        }
        let other = match (a1 == ref_ant_id, a2 == ref_ant_id) {
            (true, false) => a2,
            (false, true) => a1,
            _ => continue,
        };
        let s = t * in_b + bl_idx;
        let has_finite =
            (0..n_ch_full).any(|ch| (0..n_corr_full).any(|p| weights[[s, ch, p]].is_finite()));
        if !has_finite {
            continue;
        }
        if selection.uv_intervals.is_some()
            && let Some(uvw) = b.group.uvw
        {
            let m = uvw.metres();
            if !selection.uv_selected(pid, m[[s, 0]], m[[s, 1]]) {
                continue;
            }
        }
        let entry = flags_by_other
            .entry(other)
            .or_insert_with(|| vec![false; n_ch_full]);
        for (ch, slot) in entry.iter_mut().enumerate() {
            if !*slot {
                *slot = (0..n_corr_full).any(|corr| flags[[s, ch, corr]]);
            }
        }
    }
    if flags_by_other.len() < antenna_count - 1 {
        return false;
    }
    let common = (0..n_ch_full)
        .filter(|&ch| flags_by_other.values().all(|baseline| baseline[ch]))
        .count();
    if n_ch_full == 1 {
        common == 1
    } else {
        let fraction = common as f64 / n_ch_full as f64;
        fraction
            .partial_cmp(&min_channel_fraction)
            .is_none_or(|order| order.is_gt())
    }
}
