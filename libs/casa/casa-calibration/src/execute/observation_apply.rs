// SPDX-License-Identifier: LGPL-3.0-or-later
//! Observation-boundary execution and planning of `applycal` on MSv4 stores.

use std::collections::BTreeSet;
use std::path::Path;
use std::time::Instant;

use casa_core::cancellation::Cancellation;
use casa_core::measures::MjdHighPrec;
use casa_core::{Complex32, ScalarValue};
use casa_ms::MsError;
use casa_ms::observation_io::{
    CalibrationObservation, OpenOptions, open_update, with_calibration_observation,
};
use casa_observation::{
    AccessRequest, AliasScope, BatchBuffers, CorrelationRequest, Grouping, ObservationError,
    PatchValues, ReadEvent, Roles, TimeSelection, UpdateTarget, VisibilityBatch, WeightChannels,
    WeightRequest, WritableRole,
};
use casa_tables::{Table, TableOptions};
use ndarray::{Array3, ArrayView2, s};

use super::{
    ApplyChain, ApplyExecutionError, ApplyExecutionOptions, ApplyExecutionReport,
    ApplyExecutionTimings, RowGeometryCache, availability, chunk_batch, row_apply,
};
use crate::observation_identities::validate_msv4_subtable_identities;
use crate::plan::{
    ApplyCalibrationTablePlan, ApplyMode, ApplyPlan, ApplyPlanError, ApplyPlanRequest,
    ApplyPreparationError, ApplyRowPlan, plan_for_observation_rows,
};
use crate::solve::GainSolveError;
use crate::solve::observation_selection::GainObservationSelection;

pub(crate) fn plan_apply_msv4_from_path(
    path: &Path,
    request: &ApplyPlanRequest,
) -> Result<ApplyPlan, ApplyPlanError> {
    with_calibration_observation(
        path,
        |_| Ok(()),
        |input| {
            let selection = resolve_msv4_selection(&input, &request.selection).map_err(|err| {
                ApplyPlanError::Observation(Box::new(match err {
                    ApplyExecutionError::Observation(obs) => *obs,
                    other => ObservationError::InvalidRequest {
                        reason: other.to_string(),
                    },
                }))
            })?;
            let (selected_rows, _partitions) = collect_selected_rows(&input, &selection, None)
                .map_err(|err| ApplyPlanError::Selection {
                    source: MsError::InvalidInput(err.to_string()),
                })?;
            let (plan, _) = build_msv4_plan(&input, request, None, selected_rows)?;
            Ok(plan)
        },
    )
    .map_err(|obs| ApplyPlanError::Observation(Box::new(obs)))?
}

pub(super) fn execute_msv4(
    path: &Path,
    request: &ApplyPlanRequest,
    options: ApplyExecutionOptions,
    preparation_error: Option<ApplyPreparationError<'_>>,
    cancellation: Option<&Cancellation>,
) -> Result<ApplyExecutionReport, ApplyExecutionError> {
    let total_started_at = Instant::now();
    check_cancel(cancellation)?;
    let planned = with_calibration_observation(
        path,
        |_| Ok(()),
        |input| {
            let selection_started = Instant::now();
            let selection = resolve_msv4_selection(&input, &request.selection)?;
            let selected_rows_started = Instant::now();
            let (selected_rows, selected_partitions) =
                collect_selected_rows(&input, &selection, cancellation)?;
            let planning_started = Instant::now();
            let (plan, mut timings) =
                build_msv4_plan(&input, request, preparation_error, selected_rows)?;
            timings.selection_ns = selected_rows_started
                .saturating_duration_since(selection_started)
                .as_nanos() as u64;
            timings.selected_rows_ns = planning_started
                .saturating_duration_since(selected_rows_started)
                .as_nanos() as u64;
            validate_msv4_plan_identities(input.subtables, &plan)?;
            let chain = ApplyChain::load(input.subtables, &plan, false)?;
            let has_calwt_table = plan
                .calibration_tables
                .iter()
                .zip(&chain.tables)
                .any(|(table, loaded)| table.calwt && loaded.supports_calwt);
            let parang_calwt = false;
            let any_calwt =
                plan.apply_mode.writes_corrected_data() && (parang_calwt || has_calwt_table);
            let trial_report = if plan.apply_mode == ApplyMode::Trial {
                Some(evaluate_trial(
                    &input,
                    &selection,
                    plan.clone(),
                    timings,
                    cancellation,
                )?)
            } else {
                None
            };
            Ok::<_, ApplyExecutionError>((
                selection,
                selected_partitions,
                plan,
                timings,
                chain,
                any_calwt,
                trial_report,
                (input.available_bytes / 2).max(1),
            ))
        },
    )
    .map_err(Box::new)??;

    let (
        selection,
        selected_partitions,
        plan,
        plan_timings,
        chain,
        any_calwt,
        trial_report,
        batch_bytes,
    ) = planned;
    if let Some(mut report) = trial_report {
        report.timings.total_ns = total_started_at.elapsed().as_nanos() as u64;
        return Ok(report);
    }

    let targets = build_update_targets(plan.apply_mode, any_calwt);
    let mut session = open_update(path, &OpenOptions::default(), &targets).map_err(Box::new)?;
    check_cancel(cancellation)?;
    let flag_backup_version = if options.flag_backup && plan.apply_mode.writes_flags() {
        let flag_target = targets
            .iter()
            .position(|target| target.role == WritableRole::Flags)
            .expect("flag-writing modes declare a flag target");
        let selected = selected_partitions.iter().map(|&id| (id, flag_target));
        Some(
            session
                .save_flag_backup(selected, "applycal", "Flags before applycal", batch_bytes)
                .map_err(|error| ApplyExecutionError::ObservationFlagBackup(Box::new(error)))?,
        )
    } else {
        None
    };
    let created_corrected_data_column = session
        .targets()
        .iter()
        .any(|target| target.target.data_group == "corrected" && target.created);
    let mut stats = ApplyStats::default();
    let mut geometry_cache = RowGeometryCache::default();
    let target_indices: Vec<usize> = (0..targets.len()).collect();
    let compute_started = Instant::now();
    execute_update_batches(
        &session,
        &targets,
        &target_indices,
        &selected_partitions,
        &selection,
        &plan,
        &chain,
        any_calwt,
        batch_bytes,
        &mut geometry_cache,
        &mut stats,
        cancellation,
    )?;
    let wrote_measurement_set = created_corrected_data_column || stats.updated_row_count > 0;
    Ok(ApplyExecutionReport {
        plan,
        created_corrected_data_column,
        wrote_measurement_set,
        updated_row_count: stats.updated_row_count,
        flagged_row_count: stats.flagged_row_count,
        flagged_sample_count: stats.flagged_sample_count,
        flag_backup_version,
        timings: ApplyExecutionTimings {
            planning_ns: plan_timings.calibration_table_plans_ns
                + plan_timings.measurement_set_spectral_windows_ns,
            planning_selection_ns: plan_timings.selection_ns,
            planning_selected_rows_ns: plan_timings.selected_rows_ns,
            planning_measurement_set_spectral_windows_ns: plan_timings
                .measurement_set_spectral_windows_ns,
            planning_calibration_table_plans_ns: plan_timings.calibration_table_plans_ns,
            row_compute_ns: compute_started.elapsed().as_nanos() as u64,
            total_ns: total_started_at.elapsed().as_nanos() as u64,
            ..ApplyExecutionTimings::default()
        },
    })
}

fn check_cancel(cancellation: Option<&Cancellation>) -> Result<(), ApplyExecutionError> {
    if cancellation.is_some_and(Cancellation::is_cancelled) {
        return Err(ApplyExecutionError::Interrupted);
    }
    Ok(())
}

fn resolve_msv4_selection(
    input: &CalibrationObservation<'_>,
    request: &casa_ms::MsSelection,
) -> Result<GainObservationSelection, ApplyExecutionError> {
    if request.selectdata {
        let unsupported = [
            ("timerange", &request.timerange),
            ("uvrange", &request.uvrange),
            ("antenna", &request.antenna),
            ("correlation", &request.correlation),
            ("array", &request.array),
            ("observation", &request.observation),
            ("intent", &request.intent),
            ("feed", &request.feed),
            ("data_description", &request.data_description),
            ("state", &request.state),
            ("msselect", &request.msselect),
        ];
        if let Some((name, _)) = unsupported
            .iter()
            .find(|(_, value)| value.as_deref().is_some_and(|s| !s.trim().is_empty()))
        {
            let what = match *name {
                "timerange" => "MSv4 applycal timerange selection",
                "uvrange" => "MSv4 applycal uvrange selection",
                "antenna" => "MSv4 applycal antenna selection",
                "correlation" => "MSv4 applycal correlation selection",
                "array" => "MSv4 applycal array selection",
                "observation" => "MSv4 applycal observation selection",
                "intent" => "MSv4 applycal intent selection",
                "feed" => "MSv4 applycal feed selection",
                _ => "MSv4 applycal raw selection expressions",
            };
            return Err(ApplyExecutionError::Observation(Box::new(
                ObservationError::Unsupported { what },
            )));
        }
    }
    GainObservationSelection::resolve(input, request).map_err(|err| match err {
        GainSolveError::Observation(obs) => ApplyExecutionError::Observation(Box::new(obs)),
        GainSolveError::ObservationSelector { parameter, reason } => {
            ApplyExecutionError::Observation(Box::new(ObservationError::InvalidRequest {
                reason: format!("{parameter}: {reason}"),
            }))
        }
        other => ApplyExecutionError::Plan(Box::new(ApplyPlanError::Selection {
            source: MsError::InvalidInput(other.to_string()),
        })),
    })
}

fn collect_selected_rows(
    input: &CalibrationObservation<'_>,
    selection: &GainObservationSelection,
    cancellation: Option<&Cancellation>,
) -> Result<(Vec<ApplyRowPlan>, Vec<casa_observation::PartitionId>), ApplyExecutionError> {
    let ddid_table = input.subtables.data_description().map_err(|source| {
        ApplyExecutionError::Plan(Box::new(ApplyPlanError::Selection { source }))
    })?;
    let mut rows = Vec::new();
    let mut selected_partitions = Vec::new();
    let zero = MjdHighPrec::new(0.0, 0.0);
    let catalogue = input.observation.catalogue();
    for id in catalogue.partition_ids() {
        let partition = catalogue.partition(id);
        let persisted = &input.partitions[id.0 as usize];
        if !selection.holds_partition(partition, persisted) {
            continue;
        }
        selected_partitions.push(id);
        let pol_id = ddid_table
            .polarization_id(persisted.data_description as usize)
            .map_err(|source| {
                ApplyExecutionError::Plan(Box::new(ApplyPlanError::Selection { source }))
            })?;
        let budget = selection
            .batch_budget(persisted, input.available_bytes)
            .map_err(Box::new)?;
        let request = AccessRequest {
            partitions: vec![id],
            data_group: "base".to_owned(),
            roles: Roles {
                values: false,
                flags: false,
                weights: true,
                uvw: false,
                time_centroid: false,
                interval: true,
                exposure: false,
                scan: true,
            },
            channels: 0..partition.frequencies_hz.len(),
            correlations: CorrelationRequest::ALL,
            times: TimeSelection::All,
            fields: selection.fields.clone(),
            weights: WeightRequest::Stored,
            grouping: Grouping::None,
            batch_bytes: budget,
        };
        let mut traversal = input.observation.bind_read(&request).map_err(Box::new)?;
        let mut buffers = BatchBuffers::default();
        while let Some(event) = traversal.next(&mut buffers).map_err(Box::new)? {
            check_cancel(cancellation)?;
            let ReadEvent::Batch(batch) = event else {
                continue;
            };
            let weights = batch.group.weights.expect("scan requests weights");
            let per_time = batch.samples_per_time().max(1);
            for time_index in 0..batch.times() {
                let scan_id = batch.scan.map(|scans| scans[time_index]);
                if !selection.holds_scan(scan_id) {
                    continue;
                }
                let scan_number = scan_id
                    .and_then(|scan| batch.catalogue.scans[scan.0 as usize].number)
                    .unwrap_or(-1);
                let field_id = batch.field[time_index].0 as i32;
                let time_seconds = batch.time.seconds_since(time_index, zero);
                for (baseline_offset, baseline) in batch.baselines.iter().enumerate() {
                    let sample = time_index * per_time + baseline_offset;
                    if !sample_is_occupied(weights, sample) {
                        continue;
                    }
                    let interval_seconds = batch.interval_s(sample).unwrap_or(0.0);
                    let row_index = rows.len();
                    rows.push(ApplyRowPlan {
                        row_index,
                        field_id,
                        observation_id: partition.observation.0 as i32,
                        calibration_observation_id: partition.observation.0 as i32,
                        scan_number,
                        data_desc_id: persisted.data_description as i32,
                        data_spw_id: persisted.window as i32,
                        polarization_id: pol_id,
                        antenna1: baseline.antenna1.0 as i32,
                        antenna2: baseline.antenna2.0 as i32,
                        feed1: 0,
                        feed2: 0,
                        time_seconds,
                        interval_seconds,
                    });
                }
            }
        }
    }
    Ok((rows, selected_partitions))
}

fn sample_is_occupied(weights: ndarray::ArrayView3<'_, f32>, sample: usize) -> bool {
    weights
        .slice(s![sample, .., ..])
        .iter()
        .any(|weight| weight.is_finite())
}

fn build_msv4_plan(
    input: &CalibrationObservation<'_>,
    request: &ApplyPlanRequest,
    preparation_error: Option<ApplyPreparationError<'_>>,
    selected_rows: Vec<ApplyRowPlan>,
) -> Result<(ApplyPlan, crate::plan::ApplyPlanTimings), ApplyPlanError> {
    let requires_corrected = request.apply_mode.writes_corrected_data()
        && !input
            .observation
            .catalogue()
            .partitions
            .iter()
            .all(|partition| partition.data_group("corrected").is_some());
    plan_for_observation_rows(
        input.subtables,
        request,
        preparation_error,
        selected_rows,
        requires_corrected,
    )
}

fn validate_msv4_plan_identities(
    subtables: &casa_ms::MeasurementSet,
    plan: &ApplyPlan,
) -> Result<(), ApplyExecutionError> {
    for table_plan in &plan.calibration_tables {
        let subtype = table_plan.summary.table_subtype.as_str();
        if matches!(subtype, "BPOLY" | "GSPLINE") {
            continue;
        }
        let path = &table_plan.spec.path;
        let table = Table::open(TableOptions::new(path)).map_err(|source| {
            ApplyExecutionError::OpenCalibrationAuxiliaryTable {
                path: path.display().to_string(),
                subtable: "MAIN",
                source,
            }
        })?;
        let (fields, antennas, windows) = collect_table_identity_ids(&table, table_plan, plan)?;
        validate_msv4_subtable_identities(
            subtables, &table, path, None, &fields, &antennas, &windows, true,
        )
        .map_err(|err| ApplyExecutionError::Observation(Box::new(err.into_invalid_request())))?;
    }
    Ok(())
}

type TableIdentityIds = (BTreeSet<usize>, BTreeSet<usize>, BTreeSet<usize>);

fn collect_table_identity_ids(
    table: &Table,
    table_plan: &ApplyCalibrationTablePlan,
    plan: &ApplyPlan,
) -> Result<TableIdentityIds, ApplyExecutionError> {
    let mut fields = BTreeSet::new();
    // Explicit gainfield / nearest / callibrary selectors remap across differing
    // field ordinals; default `gainfield=""` matches MS and caltable fields 1:1.
    if table_plan.resolved_gainfields.is_empty()
        && table_plan.resolved_nearest_gainfields.is_empty()
        && table_plan.spec.callibrary.is_none()
    {
        for row in &plan.selected_rows {
            if table_plan.applies_to(row)
                && let Ok(id) = usize::try_from(row.field_id)
            {
                fields.insert(id);
            }
        }
    }
    let windows: BTreeSet<usize> = table_plan
        .calibration_spectral_windows
        .iter()
        .filter_map(|spw| usize::try_from(spw.spw_id).ok())
        .collect();
    let mut antennas = BTreeSet::new();
    let col1 = table.column_accessor("ANTENNA1").ok();
    let col2 = table.column_accessor("ANTENNA2").ok();
    for row in 0..table.row_count() {
        if let Some(col) = &col1
            && let Ok(ScalarValue::Int32(val)) = col.scalar_cell(row)
            && let Ok(id) = usize::try_from(*val)
        {
            antennas.insert(id);
        }
        if let Some(col) = &col2
            && let Ok(ScalarValue::Int32(val)) = col.scalar_cell(row)
            && let Ok(id) = usize::try_from(*val)
        {
            antennas.insert(id);
        }
    }
    Ok((fields, antennas, windows))
}

fn evaluate_trial(
    _input: &CalibrationObservation<'_>,
    _selection: &GainObservationSelection,
    plan: ApplyPlan,
    timings: crate::plan::ApplyPlanTimings,
    cancellation: Option<&Cancellation>,
) -> Result<ApplyExecutionReport, ApplyExecutionError> {
    check_cancel(cancellation)?;
    Ok(ApplyExecutionReport {
        plan,
        created_corrected_data_column: false,
        wrote_measurement_set: false,
        updated_row_count: 0,
        flagged_row_count: 0,
        flagged_sample_count: 0,
        flag_backup_version: None,
        timings: ApplyExecutionTimings {
            planning_ns: timings.calibration_table_plans_ns
                + timings.measurement_set_spectral_windows_ns,
            planning_selection_ns: timings.selection_ns,
            planning_selected_rows_ns: timings.selected_rows_ns,
            planning_measurement_set_spectral_windows_ns: timings
                .measurement_set_spectral_windows_ns,
            planning_calibration_table_plans_ns: timings.calibration_table_plans_ns,
            ..ApplyExecutionTimings::default()
        },
    })
}

fn build_update_targets(mode: ApplyMode, any_calwt: bool) -> Vec<UpdateTarget> {
    let mut targets = Vec::new();
    if mode.writes_corrected_data() {
        targets.push(UpdateTarget {
            create: true,
            ..UpdateTarget::new("corrected", WritableRole::Visibilities)
        });
    }
    if mode.writes_flags() {
        targets.push(UpdateTarget {
            aliases: AliasScope::Accept,
            ..UpdateTarget::new("base", WritableRole::Flags)
        });
    }
    if any_calwt {
        targets.push(UpdateTarget {
            aliases: AliasScope::Accept,
            ..UpdateTarget::new("base", WritableRole::Weights)
        });
    }
    targets
}

#[derive(Default)]
struct ApplyStats {
    updated_row_count: usize,
    flagged_row_count: usize,
    flagged_sample_count: usize,
}

#[expect(
    clippy::too_many_arguments,
    reason = "threaded execution state across observation partition batches"
)]
fn execute_update_batches(
    session: &casa_ms::observation_io::UpdateSession,
    targets: &[UpdateTarget],
    target_indices: &[usize],
    selected_partitions: &[casa_observation::PartitionId],
    selection: &GainObservationSelection,
    plan: &ApplyPlan,
    chain: &ApplyChain,
    any_calwt: bool,
    batch_bytes: usize,
    geometry_cache: &mut RowGeometryCache,
    stats: &mut ApplyStats,
    cancellation: Option<&Cancellation>,
) -> Result<(), ApplyExecutionError> {
    let observation = session.observation();
    let catalogue = observation.catalogue();
    let mut row_cursor = 0usize;
    let strict = plan.apply_mode.is_strict();
    for &id in selected_partitions {
        let partition = catalogue.partition(id);
        let corr_codes: Vec<i32> = partition
            .correlations
            .iter()
            .map(|c| c.casacore_code())
            .collect();
        let request = AccessRequest {
            partitions: vec![id],
            data_group: "base".to_owned(),
            roles: Roles {
                values: true,
                flags: true,
                weights: true,
                uvw: false,
                time_centroid: false,
                interval: true,
                exposure: false,
                scan: true,
            },
            channels: 0..partition.frequencies_hz.len(),
            correlations: CorrelationRequest::ALL,
            times: TimeSelection::All,
            fields: selection.fields.clone(),
            weights: WeightRequest::Stored,
            grouping: Grouping::None,
            batch_bytes,
        };
        let mut traversal = observation.bind_read(&request).map_err(Box::new)?;
        let mut updater = session
            .updater(&request, target_indices)
            .map_err(Box::new)?;
        let mut buffers = BatchBuffers::default();
        while let Some(event) = traversal.next(&mut buffers).map_err(Box::new)? {
            check_cancel(cancellation)?;
            let ReadEvent::Batch(batch) = event else {
                continue;
            };
            apply_batch(
                &batch,
                &corr_codes,
                targets,
                &mut *updater,
                selection,
                plan,
                chain,
                any_calwt,
                strict,
                geometry_cache,
                &mut row_cursor,
                stats,
            )?;
        }
        updater.finish().map_err(Box::new)?;
    }
    Ok(())
}

#[expect(
    clippy::too_many_arguments,
    reason = "single-batch applycal kernel over MSv4 observation arrays"
)]
fn apply_batch(
    batch: &VisibilityBatch<'_>,
    corr_codes: &[i32],
    targets: &[UpdateTarget],
    updater: &mut dyn casa_observation::Updater,
    selection: &GainObservationSelection,
    plan: &ApplyPlan,
    chain: &ApplyChain,
    any_calwt: bool,
    strict: bool,
    geometry_cache: &mut RowGeometryCache,
    row_cursor: &mut usize,
    stats: &mut ApplyStats,
) -> Result<(), ApplyExecutionError> {
    let shape = batch.shape();
    let values = batch.group.values.expect("batch includes visibilities");
    let flags = batch.group.flags.expect("batch includes flags");
    let weights = batch.group.weights.expect("batch includes weights");
    let [n_samples, n_chan, n_corr] = shape;

    let mut out_vis = plan
        .apply_mode
        .writes_corrected_data()
        .then(|| Array3::<Complex32>::zeros(shape));
    let mut written_mask = plan
        .apply_mode
        .writes_corrected_data()
        .then(|| Array3::<bool>::from_elem(shape, false));
    let mut set_flags = plan
        .apply_mode
        .writes_flags()
        .then(|| Array3::<bool>::from_elem(shape, false));
    let mut out_weights = any_calwt.then(|| {
        if weights.is_standard_layout() {
            weights.to_owned()
        } else {
            weights.as_standard_layout().into_owned()
        }
    });

    let step_meta = chunk_batch::build_step_meta(plan, chain, false, false);
    let mut work = Vec::new();
    let per_time = batch.samples_per_time().max(1);
    let mut batch_had_write = false;
    for time_index in 0..batch.times() {
        let scan_id = batch.scan.map(|scans| scans[time_index]);
        if !selection.holds_scan(scan_id) {
            continue;
        }
        for baseline_offset in 0..batch.baselines.len() {
            let sample = time_index * per_time + baseline_offset;
            if !sample_is_occupied(weights, sample) {
                continue;
            }
            let row = &plan.selected_rows[*row_cursor];
            *row_cursor += 1;

            if !availability::available(row, plan) {
                if strict && let Some(set) = set_flags.as_mut() {
                    let mut changed = 0usize;
                    for chan in 0..n_chan {
                        for corr in 0..n_corr {
                            if !flags[[sample, chan, corr]] {
                                set[[sample, chan, corr]] = true;
                                changed += 1;
                            }
                        }
                    }
                    stats.flagged_sample_count += changed;
                    if changed > 0 {
                        stats.flagged_row_count += 1;
                    }
                    stats.updated_row_count += 1;
                    batch_had_write = true;
                }
                continue;
            }
            work.push((sample, row));
        }
    }

    let cell_len = n_chan * n_corr;
    if !work.is_empty() && n_chan > 0 && n_corr > 0 {
        let std_values = values.as_slice();
        let std_flags = flags.as_slice();
        let mut scratch = row_apply::RowScratch::default();
        let mut chunk = chunk_batch::ChunkContext::new(chain.tables.len());
        let mut data_buf = Vec::<Complex32>::new();
        let mut flag_buf = Vec::<bool>::new();
        let mut weight_buf = Vec::<f32>::new();
        for &(sample, row) in &work {
            let off = sample * cell_len;
            let data_slice: &mut [Complex32] = if let Some(vis) = out_vis.as_mut() {
                let dst = &mut vis.as_slice_mut().expect("Array3 C-order")[off..off + cell_len];
                if let Some(src) = std_values {
                    dst.copy_from_slice(&src[off..off + cell_len]);
                } else {
                    transpose_2d_into_slice(values.slice(s![sample, .., ..]), dst);
                }
                dst
            } else {
                data_buf.resize(cell_len, Complex32::new(0.0, 0.0));
                if let Some(src) = std_values {
                    data_buf.copy_from_slice(&src[off..off + cell_len]);
                } else {
                    transpose_2d_into_slice(values.slice(s![sample, .., ..]), &mut data_buf);
                }
                &mut data_buf
            };
            let flag_slice = if set_flags.is_some() {
                flag_buf.resize(cell_len, false);
                if let Some(src) = std_flags {
                    flag_buf.copy_from_slice(&src[off..off + cell_len]);
                } else {
                    transpose_2d_into_slice(flags.slice(s![sample, .., ..]), &mut flag_buf);
                }
                Some(flag_buf.as_mut_slice())
            } else {
                None
            };
            let (weight_slice, ws_slice) = if let Some(w_out) = out_weights.as_mut() {
                let dst = &mut w_out.as_slice_mut().expect("Array3 C-order")[off..off + cell_len];
                summarize_corr_weights_slice(dst, n_corr, n_chan, &mut weight_buf);
                (Some(weight_buf.as_mut_slice()), Some(dst))
            } else {
                (None, None)
            };
            let (newly_flagged, row_fully_flagged) = chunk_batch::apply_packed_row_in_place(
                row,
                corr_codes,
                data_slice,
                flag_slice,
                weight_slice,
                ws_slice,
                any_calwt,
                any_calwt,
                plan,
                chain,
                &step_meta,
                geometry_cache,
                &mut scratch,
                &mut chunk,
            )?;
            if let Some(written) = written_mask.as_mut() {
                written.as_slice_mut().expect("Array3 C-order")[off..off + cell_len].fill(true);
            }
            if let Some(set) = set_flags.as_mut() {
                if newly_flagged > 0 {
                    let set_slice =
                        &mut set.as_slice_mut().expect("Array3 C-order")[off..off + cell_len];
                    if let Some(orig) = std_flags {
                        for k in 0..cell_len {
                            if flag_buf[k] && !orig[off + k] {
                                set_slice[k] = true;
                            }
                        }
                    } else {
                        for chan in 0..n_chan {
                            for corr in 0..n_corr {
                                let k = chan * n_corr + corr;
                                if flag_buf[k] && !flags[[sample, chan, corr]] {
                                    set_slice[k] = true;
                                }
                            }
                        }
                    }
                }
                if row_fully_flagged {
                    stats.flagged_row_count += 1;
                }
                stats.flagged_sample_count += newly_flagged;
            }
            stats.updated_row_count += 1;
            batch_had_write = true;
        }
    }

    if !batch_had_write || n_samples == 0 {
        return Ok(());
    }
    let mut patches = Vec::with_capacity(targets.len());
    for target in targets {
        match target.role {
            WritableRole::Visibilities => patches.push(PatchValues::Visibilities {
                values: out_vis.as_ref().expect("visibilities").view(),
                written: written_mask.as_ref().map(|mask| mask.view()),
            }),
            WritableRole::Flags => patches.push(PatchValues::Flags {
                set: set_flags.as_ref().map(|set| set.view()),
                clear: None,
            }),
            WritableRole::Weights => patches.push(PatchValues::Weights {
                values: out_weights.as_ref().expect("weights").view(),
                channels: WeightChannels::Delivered,
            }),
        }
    }
    updater.write(batch, &patches).map_err(Box::new)?;
    Ok(())
}

fn transpose_2d_into_slice<T: Copy>(src: ArrayView2<'_, T>, dst: &mut [T]) {
    let (n_chan, n_corr) = src.dim();
    for chan in 0..n_chan {
        let base = chan * n_corr;
        for corr in 0..n_corr {
            dst[base + corr] = src[[chan, corr]];
        }
    }
}

fn summarize_corr_weights_slice(ws: &[f32], n_corr: usize, n_chan: usize, out: &mut Vec<f32>) {
    out.clear();
    out.reserve(n_corr);
    for corr in 0..n_corr {
        let mut chosen = 1.0_f32;
        for chan in 0..n_chan {
            let value = ws[corr + chan * n_corr];
            if value.is_finite() {
                chosen = value;
                break;
            }
        }
        out.push(chosen);
    }
}
