// SPDX-License-Identifier: LGPL-3.0-or-later
//! Observation-boundary flagging execution (`Manual`, `Clip`, `Quack`, `Shadow`, `Elevation`, `Antint`, `Summary`, and multi-pass delegates).

use std::collections::BTreeMap;
use std::path::Path;

use casa_core::measures::MjdHighPrec;
#[cfg(feature = "msv4")]
use casa_ms::observation_io::UpdateSession;
use casa_ms::observation_io::selection::ObservationSelection;
use casa_ms::observation_io::{OpenOptions, open, open_update};
use casa_observation::{
    AccessRequest, AliasScope, BatchBuffers, Catalogue, CorrelationRequest, FieldSelection,
    Grouping, Observation, ObservationError, PartitionId, PatchValues, ReadEvent, Roles,
    TimeSelection, UpdateTarget, WeightRequest, WritableRole,
};
use ndarray::Array3;

use crate::{
    FlagDataAction, FlagDataColumn, FlagDataMode, FlagDataReport, FlagDataRequest, FlaggingError,
};

use super::FlaggingUpdate;
use super::geometry::{ElevationEvaluator, QuackScanBounds, shadowed_antennas_for_time};
use super::map_obs_error;
use super::memory::{FlaggingRunPolicy, MemoryTracker, ObservationFlagReport};
use super::plan::{FlaggingPlan, resolve_primary_group, roles_for_mode};
use super::summary::SummaryAccumulator;

pub(crate) fn run_single(
    path: &Path,
    request: &FlagDataRequest,
    write_flags: bool,
    policy: FlaggingRunPolicy,
) -> Result<ObservationFlagReport, FlaggingError> {
    let read_only = !write_flags || request.mode == FlagDataMode::Summary;
    let options = flagging_open_options();

    let mut open_update_err = None;
    let (session, ro_obs) = if read_only {
        let obs = open(path, &options).map_err(|e| map_obs_error(path, e))?;
        (None, Some(obs))
    } else {
        let target = update_target(request);
        let non_base = target.data_group != "base";
        match open_update(path, &options, &[target]) {
            Ok(session) => (Some(session), None),
            Err(err @ ObservationError::InvalidRequest { .. }) if non_base => {
                // Non-base target data group (e.g. "corrected") may be missing; open
                // read-only first so validate_requested_data_groups emits Missing*Column.
                open_update_err = Some(err);
                let obs = open(path, &options).map_err(|e| map_obs_error(path, e))?;
                (None, Some(obs))
            }
            Err(err) => return Err(map_obs_error(path, err)),
        }
    };

    let obs: &dyn Observation = match (&session, &ro_obs) {
        (Some(s), _) => s.observation(),
        (_, Some(o)) => o.as_ref(),
        _ => unreachable!(),
    };
    let (selection, plan) = prepare_agent(path, obs, request, write_flags, policy)?;
    if !read_only && session.is_none() {
        return Err(map_obs_error(
            path,
            open_update_err.expect("open_update failure retained"),
        ));
    }

    #[cfg(feature = "msv4")]
    let mut session = session;
    #[cfg(feature = "msv4")]
    if request.flagbackup
        && casa_ms::observation_io::is_msv4_store(path)
        && let Some(session) = &mut session
    {
        request.check_cancelled()?;
        save_flag_backup(
            path,
            session,
            selection
                .channels_by_partition
                .keys()
                .map(|&partition| (partition, 0)),
            policy,
        )?;
    }

    match (&session, &ro_obs) {
        (Some(session), _) => run_prepared(
            path,
            session.observation(),
            &selection,
            request,
            &plan,
            write_flags,
            policy,
            Some(&FlaggingUpdate { session, index: 0 }),
        ),
        (_, Some(obs)) => run_prepared(
            path,
            obs.as_ref(),
            &selection,
            request,
            &plan,
            write_flags,
            policy,
            None,
        ),
        _ => unreachable!(),
    }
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
    request: &FlagDataRequest,
    write_flags: bool,
    policy: FlaggingRunPolicy,
) -> Result<(ObservationSelection, FlaggingPlan), FlaggingError> {
    let spw = request.spw.as_deref().unwrap_or("");
    let selection = ObservationSelection::resolve(obs, spw, &request.selection)
        .map_err(|e| map_obs_error(path, e))?;
    let plan = FlaggingPlan::build(obs, &selection, request, write_flags, policy)?;
    validate_requested_data_groups(obs.catalogue(), &selection, request, &plan)?;
    Ok((selection, plan))
}

#[cfg(feature = "msv4")]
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

#[cfg(feature = "msv4")]
pub(super) fn run_backed_program(
    path: &Path,
    requests: &[FlagDataRequest],
    policy: FlaggingRunPolicy,
) -> Result<Vec<Option<FlagDataReport>>, FlaggingError> {
    let mut targets = Vec::new();
    let bindings: Vec<_> = requests
        .iter()
        .map(|request| {
            if request.mode == FlagDataMode::Summary {
                return None;
            }
            let target = update_target(request);
            let index = targets
                .iter()
                .position(|existing| *existing == target)
                .unwrap_or_else(|| {
                    targets.push(target);
                    targets.len() - 1
                });
            Some(index)
        })
        .collect();
    let mut session = open_update(path, &flagging_open_options(), &targets)
        .map_err(|error| map_obs_error(path, error))?;
    let mut selected = std::collections::BTreeSet::new();
    for (request, index) in requests.iter().zip(&bindings) {
        request.check_cancelled()?;
        let (selection, _) = prepare_agent(path, session.observation(), request, true, policy)?;
        if let Some(index) = index {
            selected.extend(
                selection
                    .channels_by_partition
                    .keys()
                    .map(|&partition| (partition, *index)),
            );
        }
    }
    save_flag_backup(path, &mut session, selected, policy)?;

    requests
        .iter()
        .zip(bindings)
        .map(|(request, index)| {
            let obs = session.observation();
            let (selection, plan) = prepare_agent(path, obs, request, true, policy)?;
            let update = index.map(|index| FlaggingUpdate {
                session: &session,
                index,
            });
            let result = run_prepared(
                path,
                obs,
                &selection,
                request,
                &plan,
                index.is_some(),
                policy,
                update.as_ref(),
            )?;
            Ok(Some(result.report))
        })
        .collect()
}

#[expect(
    clippy::too_many_arguments,
    reason = "executes an admitted agent against the selected observation and update"
)]
fn run_prepared(
    path: &Path,
    obs: &dyn Observation,
    selection: &ObservationSelection,
    request: &FlagDataRequest,
    plan: &FlaggingPlan,
    write_flags: bool,
    policy: FlaggingRunPolicy,
    session: Option<&FlaggingUpdate<'_>>,
) -> Result<ObservationFlagReport, FlaggingError> {
    let cat = obs.catalogue();
    let spw_ids: BTreeMap<PartitionId, i32> = selection
        .channels_by_partition
        .keys()
        .map(|&pid| (pid, cat.partition(pid).window.0 as i32))
        .collect();

    match request.mode {
        FlagDataMode::Extend => {
            super::extend::run_extend(obs, selection, request, plan, write_flags, policy, session)
        }
        FlagDataMode::Tfcrop => {
            super::tfcrop::run_tfcrop(obs, selection, request, plan, write_flags, policy, session)
        }
        FlagDataMode::Rflag => super::rflag::run_rflag(
            obs,
            selection,
            &spw_ids,
            request,
            plan,
            write_flags,
            policy,
            session,
        ),
        _ => run_direct_modes(
            path,
            obs,
            selection,
            &spw_ids,
            request,
            plan,
            write_flags,
            policy,
            session,
        ),
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "streams single/2-pass direct flagging modes over observation"
)]
fn run_direct_modes(
    path: &Path,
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
    let cat = obs.catalogue();
    let mjd0 = MjdHighPrec::new(0.0, 0.0);

    let quack_bounds = if request.mode == FlagDataMode::Quack {
        Some(QuackScanBounds::scan(
            obs,
            selection,
            &plan.data_group,
            request,
            policy.batch_bytes,
            &mut tracker,
        )?)
    } else {
        None
    };
    let mut elev_eval = if request.mode == FlagDataMode::Elevation {
        Some(ElevationEvaluator::new(cat)?)
    } else {
        None
    };
    let is_msv4 = casa_ms::observation_io::is_msv4_store(path);
    let mut summary =
        (request.mode == FlagDataMode::Summary).then(|| SummaryAccumulator::new(request, is_msv4));

    let clip_spec = if request.mode == FlagDataMode::Clip {
        Some(prepare_clip_spec(request))
    } else {
        None
    };
    if clip_spec.as_ref().is_some_and(|s| s.disabled) {
        let (peak_memory, peak_total_bytes) = tracker.peak();
        return Ok(ObservationFlagReport {
            report: FlagDataReport {
                mode: request.mode,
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

    let mut totals = DirectTotals {
        selected_rows: 0,
        changed_rows: 0,
        changed_samples: 0,
        flagged_samples: 0,
        total_samples: 0,
    };
    let mut ctx = DirectModeCtx {
        path,
        obs,
        selection,
        spw_ids,
        request,
        plan,
        write_flags,
        policy,
        session,
        mjd0,
        quack_bounds: quack_bounds.as_ref(),
        elev_eval: elev_eval.as_mut(),
        summary: summary.as_mut(),
        clip_spec: clip_spec.as_ref(),
        tracker: &mut tracker,
        totals: &mut totals,
    };
    for (&pid, sel_chans) in &selection.channels_by_partition {
        run_direct_partition(&mut ctx, pid, sel_chans)?;
    }

    if let Some(acc) = summary {
        if totals.selected_rows == 0 {
            return Err(FlaggingError::MutateFlags {
                path: path.display().to_string(),
                reason: "MSSelectionNullSelection : The selected table has zero rows.".into(),
            });
        }
        let mut rep = acc.finish(totals.selected_rows);
        rep.selected_rows = totals.selected_rows;
        let (peak_memory, peak_total_bytes) = tracker.peak();
        return Ok(ObservationFlagReport {
            report: rep,
            plan: plan.clone(),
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
        plan: plan.clone(),
        peak_memory,
        peak_total_bytes,
    })
}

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
    elev_eval: Option<&'a mut ElevationEvaluator>,
    summary: Option<&'a mut SummaryAccumulator>,
    clip_spec: Option<&'a ClipSpec>,
    tracker: &'a mut MemoryTracker,
    totals: &'a mut DirectTotals,
}

fn run_direct_partition(
    ctx: &mut DirectModeCtx<'_>,
    pid: PartitionId,
    sel_chans: &[usize],
) -> Result<(), FlaggingError> {
    let cat = ctx.obs.catalogue();
    let entry = cat.partition(pid);
    let request = ctx.request;
    let plan = ctx.plan;
    let selection = ctx.selection;
    if matches!(request.mode, FlagDataMode::Clip | FlagDataMode::Antint)
        && entry.data_group(&plan.data_group).is_none()
    {
        return Err(match request.mode {
            FlagDataMode::Clip => FlaggingError::MissingClipColumn,
            _ => FlaggingError::CalibrationAntint,
        });
    }
    let kept_bls = selection.baseline_indices(pid);
    let corr_indices: Vec<usize> = selection
        .correlation_indices(pid)
        .map(<[usize]>::to_vec)
        .unwrap_or_else(|| (0..entry.correlations.len()).collect());

    let needs_model = matches!(request.mode, FlagDataMode::Clip)
        && matches!(
            request.data_column,
            FlagDataColumn::Residual | FlagDataColumn::ResidualData
        );
    let r = roles_for_mode(request);
    let eff_batch =
        effective_batch_bytes(ctx.obs, pid, &plan.data_group, r, ctx.policy.batch_bytes)?;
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
        if entry.data_group("model").is_none() {
            return Err(FlaggingError::MissingClipColumn);
        }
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
        let ReadEvent::Batch(b) = ev else {
            continue;
        };
        let has_model = super::sync_model_batch(&mut model_trav, &mut model_buf, b.times())?;
        let model_vals = if has_model {
            model_buf.batch().expect("synced model batch").group.values
        } else {
            None
        };

        let shape = b.shape();
        let batch_bytes = shape[0] * shape[1] * shape[2] * if r.values { 13 } else { 5 };
        ctx.tracker.set_payload(
            "streaming batch payload",
            batch_bytes * if has_model { 2 } else { 1 },
        )?;

        if let Some(acc) = ctx.summary.as_deref_mut() {
            acc.record_batch(
                &b,
                cat,
                pid,
                ctx.spw_ids[&pid],
                sel_chans,
                &corr_indices,
                selection,
            );
            let scans = b.scan.expect("scan");
            let weights = b.group.weights.expect("weights");
            let in_b = b.samples_per_time();
            for t in 0..b.times() {
                let mjd_s = b.time.seconds_since(t, ctx.mjd0);
                if !selection.field_selected(b.field[t])
                    || !selection.scan_selected(cat, scans[t])
                    || !selection.scan_intent_selected(cat, pid, scans[t])
                    || !selection.time_selected(mjd_s)
                {
                    continue;
                }
                for &bl_idx in kept_bls {
                    let s = t * in_b + bl_idx;
                    let bl = b.baselines[bl_idx];
                    if request.autocorr && bl.antenna1 != bl.antenna2 {
                        continue;
                    }
                    if corr_indices
                        .iter()
                        .any(|&p| sel_chans.iter().any(|&c| weights[[s, c, p]].is_finite()))
                        && (selection.uv_intervals.is_none()
                            || b.group.uvw.is_none_or(|uvw| {
                                let m = uvw.metres();
                                selection.uv_selected(pid, m[[s, 0]], m[[s, 1]])
                            }))
                    {
                        ctx.totals.selected_rows += 1;
                    }
                }
            }
            continue;
        }

        if patch_mask.dim() != (shape[0], shape[1], shape[2]) {
            patch_mask = Array3::from_elem((shape[0], shape[1], shape[2]), false);
        } else {
            patch_mask.fill(false);
        }
        ctx.tracker
            .set_masks("batch patch mask", shape[0] * shape[1] * shape[2])?;
        let unflag = matches!(request.mode, FlagDataMode::Manual)
            && matches!(request.action, FlagDataAction::Unflag);
        let any_changed = process_direct_batch(
            ctx,
            pid,
            sel_chans,
            kept_bls,
            &corr_indices,
            &b,
            model_vals,
            unflag,
            &mut patch_mask,
        )?;
        if ctx.write_flags
            && any_changed
            && let Some(up) = updater.as_deref_mut()
        {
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
    corr_indices: &[usize],
    b: &casa_observation::VisibilityBatch<'_>,
    model_vals: Option<ndarray::ArrayView3<'_, num_complex::Complex32>>,
    unflag: bool,
    patch_mask: &mut Array3<bool>,
) -> Result<bool, FlaggingError> {
    let cat = ctx.obs.catalogue();
    let selection = ctx.selection;
    let request = ctx.request;
    let scans = b.scan.expect("scan");
    let flags = b.group.flags.expect("flags");
    let weights = b.group.weights.expect("weights");
    let vals = b.group.values;
    let in_b = b.samples_per_time();
    let mut any_changed = false;

    for t in 0..b.times() {
        let field_id = b.field[t];
        let scan_id = scans[t];
        let mjd_s = b.time.seconds_since(t, ctx.mjd0);
        if !selection.field_selected(field_id)
            || !selection.scan_selected(cat, scan_id)
            || !selection.scan_intent_selected(cat, pid, scan_id)
            || !selection.time_selected(mjd_s)
        {
            continue;
        }
        let shadowed = (request.mode == FlagDataMode::Shadow)
            .then(|| {
                shadowed_antennas_for_time(b, t, field_id, cat, sel_chans, corr_indices, request)
            })
            .transpose()?;
        let quack_hit = ctx
            .quack_bounds
            .is_some_and(|qb| qb.integration_selected(scan_id, mjd_s, request));
        let antint_flagged = if request.mode == FlagDataMode::Antint {
            ref_ant_flagged_integration(b, cat, t, kept_bls, sel_chans, corr_indices, request)
        } else {
            false
        };

        for &bl_idx in kept_bls {
            let s = t * in_b + bl_idx;
            let bl = b.baselines[bl_idx];
            if request.mode == FlagDataMode::Manual
                && request.autocorr
                && bl.antenna1 != bl.antenna2
            {
                continue;
            }
            let has_finite = corr_indices
                .iter()
                .any(|&p| sel_chans.iter().any(|&c| weights[[s, c, p]].is_finite()));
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
            ctx.totals.selected_rows += 1;

            let row_hit = match request.mode {
                FlagDataMode::Manual => true,
                FlagDataMode::Quack => quack_hit,
                FlagDataMode::Shadow => shadowed
                    .as_ref()
                    .is_some_and(|sh| sh[bl.antenna1.0 as usize] || sh[bl.antenna2.0 as usize]),
                FlagDataMode::Elevation => ctx
                    .elev_eval
                    .as_deref_mut()
                    .expect("elev evaluator")
                    .sample_outside_limits(
                        cat,
                        pid,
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

            let mut row_changed = false;
            for &c in sel_chans {
                for &p in corr_indices {
                    let w = weights[[s, c, p]];
                    if !w.is_finite() {
                        continue;
                    }
                    ctx.totals.total_samples += 1;
                    let cur_fl = flags[[s, c, p]];
                    let hit = if let Some(spec) = ctx.clip_spec {
                        let metric = if matches!(
                            request.data_column,
                            FlagDataColumn::Weight | FlagDataColumn::WeightSpectrum
                        ) {
                            f64::from(w)
                        } else {
                            let v = vals.expect("values")[[s, c, p]];
                            let z = if let Some(mv) = model_vals {
                                v - mv[[s, c, p]]
                            } else {
                                v
                            };
                            f64::from(z.norm())
                        };
                        clip_cell_hit(metric, spec)
                    } else {
                        row_hit
                    };

                    if unflag {
                        if hit && cur_fl {
                            patch_mask[[s, c, p]] = true;
                            ctx.totals.changed_samples += 1;
                            row_changed = true;
                            any_changed = true;
                        }
                        ctx.totals.flagged_samples += usize::from(cur_fl && !hit);
                    } else {
                        if hit && !cur_fl {
                            patch_mask[[s, c, p]] = true;
                            ctx.totals.changed_samples += 1;
                            row_changed = true;
                            any_changed = true;
                        }
                        ctx.totals.flagged_samples += usize::from(cur_fl || hit);
                    }
                }
            }
            if row_changed {
                ctx.totals.changed_rows += 1;
            }
        }
    }
    Ok(any_changed)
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
    Ok(requested.max(est.partitions[0].held_bytes_per_time().max(1)))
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
        bounds: request.clipminmax,
        outside,
    }
}

fn clip_cell_hit(metric: f64, spec: &ClipSpec) -> bool {
    if !metric.is_finite() {
        return true;
    }
    if spec.zeros && metric <= f64::from(f32::EPSILON) {
        return true;
    }
    if let Some([lo, hi]) = spec.bounds {
        let inside = metric >= lo && metric <= hi;
        if spec.outside { !inside } else { inside }
    } else {
        false
    }
}

fn validate_requested_data_groups(
    cat: &Catalogue,
    selection: &ObservationSelection,
    request: &FlagDataRequest,
    plan: &FlaggingPlan,
) -> Result<(), FlaggingError> {
    let needs_data_group = matches!(
        request.mode,
        FlagDataMode::Clip | FlagDataMode::Tfcrop | FlagDataMode::Rflag | FlagDataMode::Antint
    ) && !matches!(
        request.data_column,
        FlagDataColumn::Weight | FlagDataColumn::WeightSpectrum
    );
    let needs_model = matches!(
        request.mode,
        FlagDataMode::Clip | FlagDataMode::Tfcrop | FlagDataMode::Rflag
    ) && matches!(
        request.data_column,
        FlagDataColumn::Residual | FlagDataColumn::ResidualData
    );
    for &pid in selection.channels_by_partition.keys() {
        let entry = cat.partition(pid);
        if needs_data_group && entry.data_group(&plan.data_group).is_none() {
            return Err(match request.mode {
                FlagDataMode::Clip => FlaggingError::MissingClipColumn,
                FlagDataMode::Tfcrop => FlaggingError::MissingTfcropColumn,
                FlagDataMode::Rflag => FlaggingError::MissingRflagColumn,
                _ => FlaggingError::CalibrationAntint,
            });
        }
        if needs_model && entry.data_group("model").is_none() {
            return Err(match request.mode {
                FlagDataMode::Clip => FlaggingError::MissingClipColumn,
                FlagDataMode::Tfcrop => FlaggingError::MissingTfcropColumn,
                _ => FlaggingError::MissingRflagColumn,
            });
        }
    }
    Ok(())
}

fn ref_ant_flagged_integration(
    b: &casa_observation::VisibilityBatch<'_>,
    cat: &Catalogue,
    t: usize,
    kept_bls: &[usize],
    sel_chans: &[usize],
    corr_indices: &[usize],
    request: &FlagDataRequest,
) -> bool {
    let target = request.antint.reference_antenna.trim();
    if target.is_empty() || sel_chans.is_empty() {
        return false;
    }
    let Some(ref_ant_id) = cat.antennas.iter().position(|ant| {
        ant.name.eq_ignore_ascii_case(target)
            || ant
                .name
                .split('_')
                .next()
                .is_some_and(|prefix| prefix.eq_ignore_ascii_case(target))
    }) else {
        return false;
    };
    let antenna_count = cat.antennas.len();
    if antenna_count < 2 {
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
        let other = match (a1 == ref_ant_id, a2 == ref_ant_id) {
            (true, false) => a2,
            (false, true) => a1,
            _ => continue,
        };
        let s = t * in_b + bl_idx;
        let entry = flags_by_other
            .entry(other)
            .or_insert_with(|| vec![false; sel_chans.len()]);
        for (ci, &ch) in sel_chans.iter().enumerate() {
            entry[ci] |= corr_indices
                .iter()
                .any(|&corr| weights[[s, ch, corr]].is_finite() && flags[[s, ch, corr]]);
        }
    }
    if flags_by_other.len() < antenna_count - 1 {
        return false;
    }
    let common = (0..sel_chans.len())
        .filter(|&ci| flags_by_other.values().all(|baseline| baseline[ci]))
        .count();
    let fraction = common as f64 / sel_chans.len() as f64;
    if sel_chans.len() == 1 {
        common == 1
    } else {
        fraction
            .partial_cmp(&request.antint.min_channel_fraction)
            .is_none_or(|order| order.is_gt())
    }
}
