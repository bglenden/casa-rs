// SPDX-License-Identifier: LGPL-3.0-or-later
//! Shared MeasurementSet flagging execution and sequential multi-agent programs.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};

use casa_core::ScalarValue;

use casa_ms::MeasurementSet;
use casa_ms::schema::SubtableId;
use casa_ms::selection::syntax::ChannelSelection;
use casa_ms::selection::{
    TimeSelection, UvDistanceSelection, compile_flagdata_agent_time, first_unflagged_time_row,
    flagdata_c_string,
};

use super::shared_average::{SharedAgentSelection, SharedAveraging, SharedFlagView};

use super::{
    AveragedAgentInput, ChangeSet, CorrelationSelection, FlagDataAction, FlagDataMode,
    FlagDataModelFactory, FlagDataReport, FlagDataRequest, FlagSummary, FlagTimeSelection,
    FlaggingError, SelectedFlagRowPolicy, antint, apply_clip_flags, apply_quack_flags,
    apply_rflag_flags, apply_tfcrop_flags, check_cancelled, display_ms_path, elevation, extend,
    flagging_channels, is_calibration_table, load_i32_cells, persist_changed_flags, report_after,
    rflag_plan, save_next_casa_flag_backup, save_next_flag_backup, selected_flag_row_policy,
    selected_rows, set_selected_flags_with_summary, shadow, summary,
};

fn summary_matches_rows(request: &FlagDataRequest, time_selection: FlagTimeSelection) -> bool {
    request.casa_row_selection
        && (time_selection != FlagTimeSelection::Global
            || (request.selection.timerange.is_none() && request.selection.msselect.is_none()))
}

pub(super) struct AgentSelection {
    pub(super) rows: Vec<usize>,
    pub(super) channels: Option<BTreeMap<i32, ChannelSelection>>,
    pub(super) correlations: Option<CorrelationSelection>,
    pub(super) averaged_time: Option<TimeSelection>,
    pub(super) averaged_uv: Option<UvDistanceSelection>,
}

impl AgentSelection {
    fn shared(&self) -> SharedAgentSelection<'_> {
        SharedAgentSelection {
            rows: Some(&self.rows),
            channels: self.channels.as_ref(),
            correlations: self.correlations.as_ref(),
            time: self.averaged_time.as_ref(),
            uv: self.averaged_uv.as_ref(),
        }
    }
}

struct AntintPlan {
    selection: AgentSelection,
    affected: Option<Vec<usize>>,
}

enum AgentPlan {
    Antint(AntintPlan),
    Rflag(rflag_plan::RflagPlan),
}

/// Validate CASA's allowed time and channel averaging in a list of agents.
///
/// Each config provides the mode, channel-average switch, and time-average
/// switch, in list order.
///
/// # Errors
/// An agent requests averaging in an unsupported mode or alongside an agent
/// that cannot run with an averaged automatic agent.
pub fn validate_calibration_flag_averaging<'a>(
    configs: impl Iterator<Item = (&'a str, bool, bool)> + Clone,
) -> Result<(), FlaggingError> {
    validate_flag_averaging(configs, false)
}

/// Check whether a MeasurementSet list combines averaging with an unsupported mode.
///
/// # Errors
/// An agent requests averaging in an unsupported mode or list.
pub fn validate_ms_flag_averaging<'a>(
    configs: impl Iterator<Item = (&'a str, bool, bool)> + Clone,
) -> Result<(), FlaggingError> {
    validate_flag_averaging(configs, true)
}

fn validate_flag_averaging<'a>(
    configs: impl Iterator<Item = (&'a str, bool, bool)> + Clone,
    shared_averaging: bool,
) -> Result<(), FlaggingError> {
    let automatic = |mode: &str| matches!(mode, "clip" | "tfcrop" | "rflag");
    let incompatible = configs
        .clone()
        .map(|(mode, _, _)| mode)
        .find(|mode| !automatic(mode) && !matches!(*mode, "extend" | "display" | "antint"));
    let multiple_automatic = configs
        .clone()
        .filter(|(mode, _, _)| automatic(mode))
        .take(2)
        .count()
        > 1;
    for (mode, channelavg, timeavg) in configs {
        if !(channelavg || timeavg) {
            continue;
        }
        let (timeavg, channelavg) = (u8::from(timeavg), u8::from(channelavg));
        if !automatic(mode) {
            return Err(FlaggingError::CalibrationAgentConfiguration(format!(
                "Cannot use timeavg or channelavg in mode {mode}. timeavg={timeavg}, channelavg={channelavg}. These averaging options are only allowed for auto-flagging methods. Refusing this configuration."
            )));
        }
        if let Some(other) = incompatible {
            return Err(FlaggingError::CalibrationAgentConfiguration(format!(
                "Cannot use {mode} mode with timeavg=True or channelavg=True and additional modes other than extend, display, and antint. timeavg={timeavg}, channelavg={channelavg}, and the following mode has been set up: {other}. Refusing to accept this configuration."
            )));
        }
        if multiple_automatic && !shared_averaging {
            return Err(FlaggingError::CalibrationAgentConfiguration(
                "Averaging with multiple automatic flagging agents requires a shared averaged visibility iterator (#978).".into(),
            ));
        }
    }
    Ok(())
}

pub(super) fn run_ms_single(
    ms: &mut MeasurementSet,
    request: &FlagDataRequest,
    persist: bool,
    model_factory: Option<FlagDataModelFactory>,
) -> Result<FlagDataReport, FlaggingError> {
    let ms_path = display_ms_path(ms);
    tracing::info!(
        path = %ms_path,
        mode = ?request.mode,
        action = ?request.action,
        "flagdata started"
    );
    request.check_cancelled()?;
    // The CASA controller saves the working flags before selection. Typed
    // callers keep their existing selection-first backup behavior.
    let early_backup = persist
        && request.flagbackup
        && request.casa_row_selection
        && request.mode != FlagDataMode::Summary;
    let mut backup_version = early_backup
        .then(|| save_next_casa_flag_backup(ms, "flagdata"))
        .transpose()?;
    request.check_cancelled()?;
    let time_selection = FlagTimeSelection::Global;
    let selection = selected_rows(ms, request, time_selection, None)?;
    let selected = selection.rows;
    if selected.is_empty() {
        tracing::warn!(path = %ms_path, mode = ?request.mode, "flagdata selected no rows");
    }
    let channel_selections = flagging_channels(ms, request, selection.channel_ranges)?;
    let correlations = resolve_correlations(ms, request)?;
    if !request.display_column_is_scalar {
        return Err(FlaggingError::DisplayColumnVector);
    }
    if request.mode == FlagDataMode::Summary {
        return summary::report(
            ms,
            &selected,
            channel_selections.as_ref(),
            correlations.as_ref(),
            request.summary_options,
            request.cancellation.as_ref(),
        );
    }
    if persist && request.flagbackup && !early_backup && !selected.is_empty() {
        request.check_cancelled()?;
        backup_version = Some(save_next_flag_backup(ms, "flagdata")?);
    }
    let selection = AgentSelection {
        rows: selected,
        channels: channel_selections,
        correlations,
        averaged_time: None,
        averaged_uv: None,
    };
    let direct_persist = persist && ms.path().is_some();
    let changes = stage_selected_ms_request(
        ms,
        &selection,
        request,
        !persist,
        model_factory,
        None,
        time_selection,
        direct_persist,
    )?;
    if !changes.already_persisted {
        request.check_cancelled()?;
    }
    let mut report_cancellation = request.cancellation.as_ref();
    if persist && !changes.already_persisted && !changes.changed_row_indices.is_empty() {
        persist_changed_flags(ms, &changes, &ms_path, report_cancellation)?;
        report_cancellation = None;
    } else if changes.already_persisted {
        report_cancellation = None;
    }
    #[cfg(feature = "flagdata-test-hooks")]
    let mut changes = changes;
    #[cfg(feature = "flagdata-test-hooks")]
    {
        changes.summary = None;
    }
    let report = report_after(
        ms,
        request,
        &selection.rows,
        changes,
        backup_version,
        time_selection,
        report_cancellation,
    )?;
    tracing::info!(
        path = %ms_path,
        mode = ?report.mode,
        selected_rows = report.selected_rows,
        changed_rows = report.changed_rows,
        changed_samples = report.changed_samples,
        "flagdata completed"
    );
    Ok(report)
}

/// Execute a sequence of MeasurementSet flagging agents on one opened table view.
/// Earlier agents' staged edits are visible to later summary and propagation
/// passes. CASA's antenna-integration prepass reads the original input flags.
/// When `write_flags` is `false`, staged flags are discarded without mutating
/// the MeasurementSet on disk; when `true`, changed rows are written once at
/// the end. When `local_selection` is `true` (multiple commands in CASA's
/// `mode='list'`), an agent whose local selection fails is skipped (`None`)
/// rather than aborting the list; single-command runs propagate selection errors.
/// Use the same cancellation token for the program's requests.
pub fn flagdata_ms_program(
    mut ms: MeasurementSet,
    requests: &[FlagDataRequest],
    write_flags: bool,
    local_selection: bool,
    model_factory: Option<FlagDataModelFactory>,
) -> Result<Vec<Option<FlagDataReport>>, FlaggingError> {
    let cancellation = requests
        .iter()
        .find_map(|request| request.cancellation.as_ref());
    check_cancelled(cancellation)?;
    if is_calibration_table(&ms) {
        return Err(FlaggingError::MutateFlags {
            path: display_ms_path(&ms),
            reason: "MeasurementSet flag commands cannot run on a calibration table".to_owned(),
        });
    }
    let ms_path = display_ms_path(&ms);
    let time_selection = if local_selection {
        let has_timerange = requests.iter().any(|request| {
            request.casa_row_selection
                && request.selection.selectdata
                && request
                    .selection
                    .timerange
                    .as_deref()
                    .is_some_and(|text| !text.is_empty() && !text.starts_with('\0'))
        });
        let initial_default_row = if has_timerange {
            first_unflagged_time_row(&ms).map_err(|source| FlaggingError::MutateFlags {
                path: ms_path.clone(),
                reason: format!("select rows: {source}"),
            })?
        } else {
            0
        };
        FlagTimeSelection::Agent {
            initial_default_row,
        }
    } else {
        FlagTimeSelection::GlobalAndAgent
    };
    let mut shared = if let Some(config) = SharedAveraging::from_requests(requests.iter()) {
        let time_chunk = requests
            .iter()
            .filter_map(|request| request.time_chunk)
            .max_by(f64::total_cmp);
        let combinescans = requests.iter().any(|request| request.combinescans);
        Some(SharedFlagView::new(
            &ms,
            config,
            time_chunk,
            combinescans,
            &ms_path,
            cancellation,
        )?)
    } else {
        None
    };
    let agent_plans = plan_program_agents(
        &mut ms,
        requests,
        shared.is_none(),
        ProgramAgentContext {
            local_selection,
            calculate: !write_flags,
            direct_persist: false,
            model_factory,
            time_selection,
        },
        &ms_path,
        cancellation,
    )?;
    let mut selection_cache =
        (requests.len() > 1).then(|| casa_ms::selection::MsRowSelectionCache::new(ms.row_count()));
    let mut reports = Vec::with_capacity(requests.len());
    let mut touched = BTreeSet::new();
    let mut changed_flag_row_rows = 0usize;
    let mut already_persisted = false;
    let mut dirty_in_table = false;
    let mut summary_cache: Option<(Vec<usize>, FlagSummary)> = None;
    let allow_direct_persist =
        write_flags && requests.len() == 1 && shared.is_none() && ms.path().is_some();
    let can_coalesce_manual =
        write_flags && requests.len() > 1 && shared.is_none() && ms.path().is_some();
    let mut pending_manual: Vec<(&FlagDataRequest, AgentSelection)> = Vec::new();
    for (request, agent_plan) in requests.iter().zip(agent_plans) {
        check_cancelled(cancellation)?;
        if can_coalesce_manual
            && !dirty_in_table
            && agent_plan.is_none()
            && request.mode == FlagDataMode::Manual
            && !(request.autocorr && request.action == FlagDataAction::Flag)
        {
            dirty_in_table |= step_coalesced_manual(
                &mut ms,
                request,
                local_selection,
                time_selection,
                model_factory,
                cancellation,
                selection_cache.as_mut(),
                &mut pending_manual,
                &mut summary_cache,
                &mut reports,
                &mut touched,
                &mut changed_flag_row_rows,
                &mut already_persisted,
            )?;
            continue;
        }
        if !pending_manual.is_empty() {
            dirty_in_table |= flush_pending_manual(
                &mut ms,
                &mut pending_manual,
                false,
                time_selection,
                cancellation,
                &mut summary_cache,
                &mut reports,
                &mut touched,
                &mut changed_flag_row_rows,
                &mut already_persisted,
            )?;
        }
        match stage_ms_program_request(
            &mut ms,
            request,
            ProgramAgentContext {
                local_selection,
                calculate: !write_flags,
                direct_persist: allow_direct_persist,
                model_factory,
                time_selection,
            },
            agent_plan,
            shared.as_mut(),
            selection_cache.as_mut(),
            summary_cache.as_mut().filter(|_| requests.len() > 1),
        ) {
            Ok(Some(outcome)) => {
                if outcome.already_persisted {
                    already_persisted = true;
                } else if !outcome.changed_rows.is_empty() || outcome.changed_flag_rows > 0 {
                    dirty_in_table = true;
                }
                touched.extend(outcome.changed_rows);
                changed_flag_row_rows += outcome.changed_flag_rows;
                reports.push(Some(outcome.report));
            }
            Ok(None)
            | Err(
                FlaggingError::MissingClipColumn
                | FlaggingError::MissingTfcropColumn
                | FlaggingError::MissingRflagColumn
                | FlaggingError::MissingCorrelationSummary,
            ) => reports.push(None),
            Err(error) => return Err(error),
        }
    }
    if !pending_manual.is_empty() {
        flush_pending_manual(
            &mut ms,
            &mut pending_manual,
            !dirty_in_table && touched.is_empty(),
            time_selection,
            cancellation,
            &mut summary_cache,
            &mut reports,
            &mut touched,
            &mut changed_flag_row_rows,
            &mut already_persisted,
        )?;
    }
    if !already_persisted {
        check_cancelled(cancellation)?;
    }
    if let Some(view) = shared
        && write_flags
    {
        let mut changes = view.flush(&mut ms)?;
        touched.extend(std::mem::take(&mut changes.changed_row_indices));
        changed_flag_row_rows += changes.changed_flag_row_rows;
    }
    if !already_persisted {
        check_cancelled(cancellation)?;
    }
    if write_flags && !already_persisted && !touched.is_empty() {
        let changes = ChangeSet {
            changed_row_indices: touched.into_iter().collect(),
            changed_flag_row_rows,
            ..ChangeSet::default()
        };
        persist_changed_flags(&mut ms, &changes, &ms_path, cancellation)?;
    }
    Ok(reports)
}

type AgentPlanSlot = Option<Result<Option<AgentPlan>, FlaggingError>>;

// Scan the supplied FLAG view before any list agent stages changes.
// Keep row indices (or sparse RFlag candidate bits), never copies of FLAG arrays.
fn plan_program_agents(
    ms: &mut MeasurementSet,
    requests: &[FlagDataRequest],
    allow_preplan: bool,
    context: ProgramAgentContext,
    ms_path: &str,
    cancellation: Option<&casa_core::cancellation::Cancellation>,
) -> Result<Vec<AgentPlanSlot>, FlaggingError> {
    let antint_plans: Vec<_> = requests
        .iter()
        .enumerate()
        .map(|(index, request)| {
            check_cancelled(cancellation)?;
            Ok((allow_preplan
                && index > 0
                && context.local_selection
                && request.casa_row_selection
                && request.mode == FlagDataMode::Antint)
                .then(|| plan_antint(ms, request, ms_path, context.time_selection)))
        })
        .collect::<Result<_, FlaggingError>>()?;
    let rflag_plans = rflag_plan::plan_program(
        ms,
        requests,
        rflag_plan::RflagPlanOptions {
            allow_preplan,
            local_selection: context.local_selection,
            calculate: context.calculate,
            model_factory: context.model_factory,
            time_selection: context.time_selection,
            cancellation,
        },
    )?;
    Ok(antint_plans
        .into_iter()
        .zip(rflag_plans)
        .map(|(antint, rflag)| match (antint, rflag) {
            (Some(plan), _) => Some(plan.map(|p| p.map(AgentPlan::Antint))),
            (_, Some(plan)) => Some(plan.map(|p| p.map(AgentPlan::Rflag))),
            (None, None) => None,
        })
        .collect())
}

fn plan_antint(
    ms: &MeasurementSet,
    request: &FlagDataRequest,
    path: &str,
    time_selection: FlagTimeSelection,
) -> Result<Option<AntintPlan>, FlaggingError> {
    let Some(selection) = select_agent(ms, request, true, time_selection, false, None)? else {
        return Ok(None);
    };
    if selection
        .correlations
        .as_ref()
        .is_some_and(|selection| !selection.has_active_products())
    {
        return Ok(None);
    }
    let affected = antint::affected_rows(
        ms,
        &selection.rows,
        &request.antint,
        path,
        request.cancellation.as_ref(),
    )?;
    Ok(Some(AntintPlan {
        selection,
        affected,
    }))
}

pub(super) fn select_agent(
    ms: &MeasurementSet,
    request: &FlagDataRequest,
    local_selection: bool,
    time_selection: FlagTimeSelection,
    shared_time: bool,
    selection_cache: Option<&mut casa_ms::selection::MsRowSelectionCache>,
) -> Result<Option<AgentSelection>, FlaggingError> {
    let averages_time = shared_time
        || request.clip_time_bin.is_some()
            && matches!(
                request.mode,
                FlagDataMode::Clip | FlagDataMode::Tfcrop | FlagDataMode::Rflag
            );
    let mut averaged_time = None;
    let mut averaged_uv = None;
    let mut input = Cow::Borrowed(request);
    if request.casa_row_selection
        && averages_time
        && request.selection.selectdata
        && request
            .selection
            .timerange
            .as_deref()
            .is_some_and(|text| !text.is_empty() && !text.starts_with('\0'))
        && let FlagTimeSelection::Agent {
            initial_default_row,
        } = time_selection
    {
        match compile_flagdata_agent_time(ms, &request.selection, initial_default_row) {
            Ok(filter) => averaged_time = filter,
            Err(_) if local_selection => return Ok(None),
            Err(source) => {
                return Err(FlaggingError::MutateFlags {
                    path: display_ms_path(ms),
                    reason: format!("select rows: {source}"),
                });
            }
        }
        // The local agent filters the output TIME of the averaging iterator.
        // Every contributing integration must still reach the averaging step.
        input.to_mut().selection.timerange = None;
    }
    if shared_time
        && request.selection.selectdata
        && let Some(text) = request
            .selection
            .uvrange
            .as_deref()
            .map(flagdata_c_string)
            .filter(|text| !text.is_empty())
    {
        match UvDistanceSelection::parse(ms, text) {
            Ok(filter) => averaged_uv = Some(filter),
            Err(_) if local_selection => return Ok(None),
            Err(source) => {
                return Err(FlaggingError::MutateFlags {
                    path: display_ms_path(ms),
                    reason: format!("select rows: {source}"),
                });
            }
        }
        input.to_mut().selection.uvrange = None;
    }
    let input_time_selection = if averages_time {
        FlagTimeSelection::Global
    } else {
        time_selection
    };
    let selection = match selected_rows(ms, &input, input_time_selection, selection_cache) {
        Ok(selection) => selection,
        Err(_) if local_selection => return Ok(None),
        Err(error) => return Err(error),
    };
    let channels = match flagging_channels(ms, request, selection.channel_ranges) {
        Ok(channels) => channels,
        Err(_) if local_selection => return Ok(None),
        Err(error) => return Err(error),
    };
    let correlations = resolve_correlations(ms, request)?;
    if !request.display_column_is_scalar {
        return Err(FlaggingError::DisplayColumnVector);
    }
    Ok(Some(AgentSelection {
        rows: selection.rows,
        channels,
        correlations,
        averaged_time,
        averaged_uv,
    }))
}

struct ProgramAgentContext {
    local_selection: bool,
    calculate: bool,
    direct_persist: bool,
    model_factory: Option<FlagDataModelFactory>,
    time_selection: FlagTimeSelection,
}

fn update_program_summary_cache(
    summary_cache: &mut Option<&mut (Vec<usize>, FlagSummary)>,
    selection_rows: &[usize],
    request: &FlagDataRequest,
    time_selection: FlagTimeSelection,
    changes: &mut ChangeSet,
) {
    let Some(entry) = summary_cache.as_deref_mut() else {
        return;
    };
    let matches_rows = summary_matches_rows(request, time_selection);
    let rows_sorted_unique = selection_rows.windows(2).all(|w| w[0] < w[1]);
    if let Some(ref summary) = changes.summary {
        if matches_rows && rows_sorted_unique {
            if entry.0 != selection_rows {
                entry.0.clear();
                entry.0.extend_from_slice(selection_rows);
            }
            entry.1 = summary.clone();
        } else {
            entry.0.clear();
        }
        return;
    }
    if changes.changed_samples == 0 {
        if matches_rows && entry.0 == selection_rows {
            changes.summary = Some(entry.1.clone());
        }
        return;
    }
    let all_in_cache = !entry.0.is_empty()
        && !changes.changed_row_indices.is_empty()
        && changes
            .changed_row_indices
            .iter()
            .all(|row| entry.0.binary_search(row).is_ok());
    if all_in_cache && rows_sorted_unique {
        if request.action.value() {
            entry.1.flagged_samples += changes.changed_samples;
        } else {
            entry.1.flagged_samples = entry
                .1
                .flagged_samples
                .saturating_sub(changes.changed_samples);
        }
        if matches_rows && entry.0 == selection_rows {
            changes.summary = Some(entry.1.clone());
        }
    } else {
        entry.0.clear();
    }
}

struct ProgramAgentOutcome {
    report: FlagDataReport,
    changed_rows: Vec<usize>,
    changed_flag_rows: usize,
    already_persisted: bool,
}

#[allow(clippy::too_many_arguments)]
fn step_coalesced_manual<'a>(
    ms: &mut MeasurementSet,
    request: &'a FlagDataRequest,
    local_selection: bool,
    time_selection: FlagTimeSelection,
    model_factory: Option<FlagDataModelFactory>,
    cancellation: Option<&casa_core::cancellation::Cancellation>,
    selection_cache: Option<&mut casa_ms::selection::MsRowSelectionCache>,
    pending_manual: &mut Vec<(&'a FlagDataRequest, AgentSelection)>,
    summary_cache: &mut Option<(Vec<usize>, FlagSummary)>,
    reports: &mut Vec<Option<FlagDataReport>>,
    touched: &mut BTreeSet<usize>,
    changed_flag_row_rows: &mut usize,
    already_persisted: &mut bool,
) -> Result<bool, FlaggingError> {
    match select_agent(
        ms,
        request,
        local_selection,
        time_selection,
        false,
        selection_cache,
    ) {
        Ok(Some(selection))
            if selection.channels.is_none()
                && selection.correlations.is_none()
                && !selection
                    .correlations
                    .as_ref()
                    .is_some_and(|s| !s.has_active_products()) =>
        {
            pending_manual.push((request, selection));
            Ok(false)
        }
        Ok(Some(selection)) => {
            let mut dirty = flush_pending_manual(
                ms,
                pending_manual,
                false,
                time_selection,
                cancellation,
                summary_cache,
                reports,
                touched,
                changed_flag_row_rows,
                already_persisted,
            )?;
            if selection
                .correlations
                .as_ref()
                .is_some_and(|s| !s.has_active_products())
            {
                reports.push(None);
                return Ok(dirty);
            }
            let outcome = finalize_selected_manual_or_other(
                ms,
                request,
                selection,
                ProgramAgentContext {
                    local_selection,
                    calculate: false,
                    direct_persist: false,
                    model_factory,
                    time_selection,
                },
                summary_cache,
            )?;
            dirty |= !outcome.changed_rows.is_empty() || outcome.changed_flag_rows > 0;
            touched.extend(outcome.changed_rows);
            *changed_flag_row_rows += outcome.changed_flag_rows;
            reports.push(Some(outcome.report));
            Ok(dirty)
        }
        Ok(None)
        | Err(
            FlaggingError::MissingClipColumn
            | FlaggingError::MissingTfcropColumn
            | FlaggingError::MissingRflagColumn
            | FlaggingError::MissingCorrelationSummary,
        ) => {
            let dirty = flush_pending_manual(
                ms,
                pending_manual,
                false,
                time_selection,
                cancellation,
                summary_cache,
                reports,
                touched,
                changed_flag_row_rows,
                already_persisted,
            )?;
            reports.push(None);
            Ok(dirty)
        }
        Err(error) => Err(error),
    }
}

fn finalize_selected_manual_or_other(
    ms: &mut MeasurementSet,
    request: &FlagDataRequest,
    selection: AgentSelection,
    context: ProgramAgentContext,
    summary_cache: &mut Option<(Vec<usize>, FlagSummary)>,
) -> Result<ProgramAgentOutcome, FlaggingError> {
    let mut changes = stage_selected_ms_request(
        ms,
        &selection,
        request,
        context.calculate,
        context.model_factory,
        None,
        context.time_selection,
        context.direct_persist,
    )?;
    let mut cache_ref = summary_cache.as_mut();
    update_program_summary_cache(
        &mut cache_ref,
        &selection.rows,
        request,
        context.time_selection,
        &mut changes,
    );
    #[cfg(feature = "flagdata-test-hooks")]
    {
        changes.summary = None;
    }
    let changed_rows = std::mem::take(&mut changes.changed_row_indices);
    let changed_flag_rows = changes.changed_flag_row_rows;
    let persisted = changes.already_persisted;
    let report = report_after(
        ms,
        request,
        &selection.rows,
        changes,
        None,
        context.time_selection,
        (!persisted)
            .then_some(request.cancellation.as_ref())
            .flatten(),
    )?;
    if let Some(entry) = summary_cache
        && entry.0.is_empty()
        && summary_matches_rows(request, context.time_selection)
        && selection.rows.windows(2).all(|w| w[0] < w[1])
    {
        entry.0.extend_from_slice(&selection.rows);
        entry.1 = FlagSummary {
            flagged_samples: report.flagged_samples,
            total_samples: report.total_samples,
        };
    }
    Ok(ProgramAgentOutcome {
        report,
        changed_rows,
        changed_flag_rows,
        already_persisted: persisted,
    })
}

#[allow(clippy::too_many_arguments)]
fn flush_pending_manual(
    ms: &mut MeasurementSet,
    pending: &mut Vec<(&FlagDataRequest, AgentSelection)>,
    direct_persist: bool,
    time_selection: FlagTimeSelection,
    cancellation: Option<&casa_core::cancellation::Cancellation>,
    summary_cache: &mut Option<(Vec<usize>, FlagSummary)>,
    reports: &mut Vec<Option<FlagDataReport>>,
    touched: &mut BTreeSet<usize>,
    changed_flag_row_rows: &mut usize,
    already_persisted: &mut bool,
) -> Result<bool, FlaggingError> {
    if pending.is_empty() {
        return Ok(false);
    }
    let batch = std::mem::take(pending);
    let cmds: Vec<super::write_flags::WholeRowManualCmd<'_>> = batch
        .iter()
        .map(|(req, sel)| super::write_flags::WholeRowManualCmd {
            rows: &sel.rows,
            flag: req.action.value(),
            row_policy: SelectedFlagRowPolicy::AllSelectedRows,
            want_summary: summary_matches_rows(req, time_selection),
        })
        .collect();
    let changes_vec = if let Some(results) = super::write_flags::apply_whole_row_manual_sequence(
        ms,
        &cmds,
        direct_persist,
        cancellation,
    )? {
        results
    } else {
        let mut fallback = Vec::with_capacity(batch.len());
        for (req, sel) in &batch {
            fallback.push(set_selected_flags_with_summary(
                ms,
                &sel.rows,
                None,
                None,
                req.action.value(),
                SelectedFlagRowPolicy::AllSelectedRows,
                summary_matches_rows(req, time_selection),
                false,
                req.cancellation.as_ref(),
            )?);
        }
        fallback
    };
    let mut staged_any = false;
    for ((req, sel), mut changes) in batch.into_iter().zip(changes_vec) {
        let mut cache_ref = summary_cache.as_mut();
        update_program_summary_cache(&mut cache_ref, &sel.rows, req, time_selection, &mut changes);
        #[cfg(feature = "flagdata-test-hooks")]
        {
            changes.summary = None;
        }
        let persisted = changes.already_persisted;
        if persisted {
            *already_persisted = true;
        } else if !changes.changed_row_indices.is_empty() || changes.changed_flag_row_rows > 0 {
            staged_any = true;
        }
        touched.extend(std::mem::take(&mut changes.changed_row_indices));
        *changed_flag_row_rows += changes.changed_flag_row_rows;
        let report = report_after(
            ms,
            req,
            &sel.rows,
            changes,
            None,
            time_selection,
            (!persisted).then_some(req.cancellation.as_ref()).flatten(),
        )?;
        if let Some(entry) = summary_cache
            && entry.0.is_empty()
            && summary_matches_rows(req, time_selection)
            && sel.rows.windows(2).all(|w| w[0] < w[1])
        {
            entry.0.extend_from_slice(&sel.rows);
            entry.1 = FlagSummary {
                flagged_samples: report.flagged_samples,
                total_samples: report.total_samples,
            };
        }
        reports.push(Some(report));
    }
    Ok(staged_any)
}

fn stage_ms_program_request(
    ms: &mut MeasurementSet,
    request: &FlagDataRequest,
    context: ProgramAgentContext,
    agent_plan: AgentPlanSlot,
    mut shared: Option<&mut SharedFlagView>,
    selection_cache: Option<&mut casa_ms::selection::MsRowSelectionCache>,
    mut summary_cache: Option<&mut (Vec<usize>, FlagSummary)>,
) -> Result<Option<ProgramAgentOutcome>, FlaggingError> {
    let ProgramAgentContext {
        local_selection,
        calculate,
        direct_persist,
        model_factory,
        time_selection,
    } = context;
    let (selection, antint_affected, rflag_data) = if let Some(plan) = agent_plan {
        let Some(plan) = plan? else {
            return Ok(None);
        };
        match plan {
            AgentPlan::Antint(plan) => (plan.selection, Some(plan.affected), None),
            AgentPlan::Rflag(plan) => (plan.selection, None, Some(plan.data)),
        }
    } else {
        let Some(selection) = select_agent(
            ms,
            request,
            local_selection,
            time_selection,
            shared.as_ref().is_some_and(|view| view.averaged_in_time()),
            selection_cache,
        )?
        else {
            return Ok(None);
        };
        (selection, None, None)
    };
    if request.mode == FlagDataMode::Summary {
        return summary::report(
            ms,
            &selection.rows,
            selection.channels.as_ref(),
            selection.correlations.as_ref(),
            request.summary_options,
            request.cancellation.as_ref(),
        )
        .map(|report| {
            Some(ProgramAgentOutcome {
                report,
                changed_rows: Vec::new(),
                changed_flag_rows: 0,
                already_persisted: false,
            })
        });
    }
    if selection
        .correlations
        .as_ref()
        .is_some_and(|selection| !selection.has_active_products())
    {
        return Ok(None);
    }
    let mut changes = if let Some(affected) = antint_affected {
        antint::apply_affected(
            ms,
            affected,
            super::geometry::GeometricFlagTarget {
                channels: selection.channels.as_ref(),
                correlations: selection.correlations.as_ref(),
                flag_value: request.action.value(),
                direct_persist: false,
                cancellation: request.cancellation.as_ref(),
            },
        )?
    } else if let Some(data) = rflag_data {
        match data {
            rflag_plan::RflagPlannedData::Skipped => return Ok(None),
            rflag_plan::RflagPlannedData::Calculated(changes) => changes,
            rflag_plan::RflagPlannedData::Candidates(plan) => {
                rflag_plan::apply_candidates(ms, &selection, request, plan)?
            }
        }
    } else {
        stage_selected_ms_request(
            ms,
            &selection,
            request,
            calculate,
            model_factory,
            shared.as_deref_mut(),
            time_selection,
            direct_persist,
        )?
    };
    if changes.agent_skipped {
        return Ok(None);
    }
    if let Some(view) = shared {
        if request.extendflags && matches!(request.mode, FlagDataMode::Tfcrop | FlagDataMode::Rflag)
        {
            let extension = view.extend_implicit(&display_ms_path(ms))?;
            changes.changed_samples += extension.changed_samples;
            changes
                .changed_row_indices
                .extend(extension.changed_row_indices);
            changes.changed_row_indices.sort_unstable();
            changes.changed_row_indices.dedup();
            changes.changed_rows = changes.changed_row_indices.len();
        }
        let (selected_rows, summary) = view.summarize(selection.shared());
        changes.selected_rows = Some(selected_rows);
        changes.summary = Some(summary);
    } else {
        update_program_summary_cache(
            &mut summary_cache,
            &selection.rows,
            request,
            time_selection,
            &mut changes,
        );
        #[cfg(feature = "flagdata-test-hooks")]
        {
            changes.summary = None;
        }
    }
    let changed_rows = std::mem::take(&mut changes.changed_row_indices);
    let changed_flag_rows = changes.changed_flag_row_rows;
    let persisted = changes.already_persisted;
    let report = report_after(
        ms,
        request,
        &selection.rows,
        changes,
        None,
        time_selection,
        (!persisted)
            .then_some(request.cancellation.as_ref())
            .flatten(),
    )?;
    if let Some(entry) = summary_cache
        && entry.0.is_empty()
        && summary_matches_rows(request, time_selection)
        && selection.rows.windows(2).all(|w| w[0] < w[1])
    {
        entry.0.extend_from_slice(&selection.rows);
        entry.1 = FlagSummary {
            flagged_samples: report.flagged_samples,
            total_samples: report.total_samples,
        };
    }
    Ok(Some(ProgramAgentOutcome {
        report,
        changed_rows,
        changed_flag_rows,
        already_persisted: persisted,
    }))
}

fn resolve_correlations(
    ms: &MeasurementSet,
    request: &FlagDataRequest,
) -> Result<Option<CorrelationSelection>, FlaggingError> {
    let correlation = request
        .correlation
        .as_deref()
        .filter(|expression| !expression.is_empty() && !expression.starts_with('\0'))
        .or_else(|| (request.mode == FlagDataMode::Clip).then_some(""));
    let auto_correlations = matches!(request.mode, FlagDataMode::Tfcrop | FlagDataMode::Rflag)
        && request.casa_row_selection;
    match correlation.filter(|_| !auto_correlations) {
        Some(expression) => {
            CorrelationSelection::read(ms, request.mode, request.data_column, expression)
        }
        None => Ok(None),
    }
}

fn select_autocorrelations(
    ms: &MeasurementSet,
    rows: &[usize],
    path: &str,
) -> Result<Vec<usize>, FlaggingError> {
    let main = ms.main_table();
    let first = load_i32_cells(main, rows, "ANTENNA1", path)?;
    let second = load_i32_cells(main, rows, "ANTENNA2", path)?;
    let autocorrelations: Vec<_> = rows
        .iter()
        .copied()
        .zip(first)
        .zip(second)
        .filter_map(|((row, first), second)| (first == second).then_some(row))
        .collect();
    let Some(processor) = ms
        .subtable(SubtableId::Processor)
        .filter(|table| table.row_count() > 0 && !autocorrelations.is_empty())
    else {
        return Ok(autocorrelations);
    };
    let types = processor
        .column_accessor("TYPE")
        .and_then(|column| column.scalar_cells_owned())
        .map_err(|error| FlaggingError::MutateFlags {
            path: path.to_string(),
            reason: error.to_string(),
        })?;
    let processor_ids = load_i32_cells(main, &autocorrelations, "PROCESSOR_ID", path)?;
    Ok(autocorrelations
        .into_iter()
        .zip(processor_ids)
        .filter_map(|(row, id)| {
            let index = usize::try_from(id).ok()?;
            matches!(types.get(index), Some(Some(ScalarValue::String(kind))) if kind == "CORRELATOR")
                .then_some(row)
        })
        .collect())
}

#[allow(clippy::too_many_arguments)]
fn stage_selected_ms_request(
    ms: &mut MeasurementSet,
    selection: &AgentSelection,
    request: &FlagDataRequest,
    calculate: bool,
    model_factory: Option<FlagDataModelFactory>,
    shared: Option<&mut SharedFlagView>,
    time_selection: FlagTimeSelection,
    direct_persist: bool,
) -> Result<ChangeSet, FlaggingError> {
    request.check_cancelled()?;
    let selected_rows = &selection.rows;
    let channel_selections = selection.channels.as_ref();
    let correlations = selection.correlations.as_ref();
    let mut averaging = AveragedAgentInput {
        time: selection.averaged_time.as_ref(),
        uv: selection.averaged_uv.as_ref(),
        view: shared,
    };
    let ms_path = display_ms_path(ms);
    // The manual agent filters baselines after full MS selection, including
    // the rows that supply the default date for a partial time selector.
    let autocorrelation_rows = if request.autocorr
        && request.mode == FlagDataMode::Manual
        && request.action == FlagDataAction::Flag
    {
        Some(select_autocorrelations(ms, selected_rows, &ms_path)?)
    } else {
        None
    };
    if let Some(view) = averaging.view.as_deref_mut() {
        match request.mode {
            FlagDataMode::Extend => {
                return view.extend(selection.shared(), request, &ms_path);
            }
            FlagDataMode::Antint => {
                return view.antint(ms, selection.shared(), request, &ms_path);
            }
            _ => {}
        }
    }
    let matches_rows = summary_matches_rows(request, time_selection);
    match request.mode {
        FlagDataMode::Manual => set_selected_flags_with_summary(
            ms,
            autocorrelation_rows.as_deref().unwrap_or(selected_rows),
            channel_selections,
            correlations,
            request.action.value(),
            // FlagAgentBase::iterateInRows applies the row flag even when
            // all the selected samples already have the requested value.
            selected_flag_row_policy(
                correlations,
                if channel_selections.is_none() {
                    SelectedFlagRowPolicy::AllSelectedRows
                } else {
                    SelectedFlagRowPolicy::ChangedSamples
                },
            ),
            autocorrelation_rows.is_none() && matches_rows,
            direct_persist,
            request.cancellation.as_ref(),
        ),
        FlagDataMode::Clip => apply_clip_flags(
            ms,
            selected_rows,
            channel_selections,
            correlations,
            request,
            model_factory,
            averaging,
        ),
        FlagDataMode::Quack => {
            apply_quack_flags(ms, selected_rows, channel_selections, correlations, request)
        }
        FlagDataMode::Elevation => elevation::apply(
            ms,
            selected_rows,
            request.elevation_limits_deg,
            super::geometry::GeometricFlagTarget {
                channels: channel_selections,
                correlations,
                flag_value: request.action.value(),
                direct_persist,
                cancellation: request.cancellation.as_ref(),
            },
            &ms_path,
        ),
        FlagDataMode::Shadow => shadow::apply(
            ms,
            selected_rows,
            &request.shadow,
            super::geometry::GeometricFlagTarget {
                channels: channel_selections,
                correlations,
                flag_value: request.action.value(),
                direct_persist,
                cancellation: request.cancellation.as_ref(),
            },
            &ms_path,
        ),
        FlagDataMode::Antint => antint::apply(
            ms,
            selected_rows,
            &request.antint,
            super::geometry::GeometricFlagTarget {
                channels: channel_selections,
                correlations,
                flag_value: request.action.value(),
                direct_persist,
                cancellation: request.cancellation.as_ref(),
            },
            &ms_path,
        ),
        FlagDataMode::Tfcrop => apply_tfcrop_flags(
            ms,
            selected_rows,
            channel_selections,
            request,
            model_factory,
            averaging,
            direct_persist,
        ),
        FlagDataMode::Rflag => apply_rflag_flags(
            ms,
            selected_rows,
            channel_selections,
            request,
            calculate,
            model_factory,
            averaging,
            direct_persist,
        ),
        FlagDataMode::Extend => {
            let mut changes = extend::apply(
                ms,
                selected_rows,
                channel_selections,
                correlations,
                request,
                &ms_path,
                direct_persist,
            )?;
            if !matches_rows {
                changes.summary = None;
            }
            Ok(changes)
        }
        FlagDataMode::Summary => Ok(ChangeSet::default()),
    }
}
