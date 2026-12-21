// SPDX-License-Identifier: LGPL-3.0-or-later

use super::chunk_batch::{
    ChunkContext, TableStepMeta, apply_packed_row_in_place, apply_row_prefetched_owned,
    build_balanced_chunk_ranges, build_balanced_chunk_ranges_refs, build_step_meta,
    pack_sigma_1d_to_weights, split_mut_ranges, unpack_data_to_complex32, unpack_fortran_3d,
};
use super::*;
use staging::{ApplyMutation, MainSnapshot};

/// Plan and execute calibration application against an on-disk MeasurementSet.
///
/// This is the mechanism alone and saves no flag backup; the `applycal` task
/// calls [`execute_apply_from_path_with_options`].
pub fn execute_apply_from_path(
    path: impl AsRef<Path>,
    request: &ApplyPlanRequest,
) -> Result<ApplyExecutionReport, ApplyExecutionError> {
    execute_apply_from_path_with_options(path, request, ApplyExecutionOptions::default())
}

/// Plan and execute calibration application against an on-disk MeasurementSet
/// with the task-level `options`.
pub fn execute_apply_from_path_with_options(
    path: impl AsRef<Path>,
    request: &ApplyPlanRequest,
    options: ApplyExecutionOptions,
) -> Result<ApplyExecutionReport, ApplyExecutionError> {
    execute_apply_from_path_inner(path.as_ref(), request, options, None, false, None)
}

/// Execute `applycal` with optional deferred preparation error checked after MS setup.
pub fn execute_apply_with_preparation_error(
    path: &Path,
    request: &ApplyPlanRequest,
    options: ApplyExecutionOptions,
    preparation_error: Option<crate::plan::ApplyPreparationError<'_>>,
) -> Result<ApplyExecutionReport, ApplyExecutionError> {
    execute_apply_from_path_inner(path, request, options, preparation_error, true, None)
}

/// Execute public applycal with cooperative cancellation before durable writes.
/// For a valid mutating request, stage selected outputs within bounded memory
/// then complete the existing on-disk writes and backup once accepted.
pub fn execute_apply_cancellable(
    path: &Path,
    request: &ApplyPlanRequest,
    options: ApplyExecutionOptions,
    preparation_error: Option<crate::plan::ApplyPreparationError<'_>>,
    cancellation: &Cancellation,
) -> Result<ApplyExecutionReport, ApplyExecutionError> {
    execute_apply_from_path_inner(
        path,
        request,
        options,
        preparation_error,
        true,
        Some(cancellation),
    )
}

/// Execute single-dish calibration application against an on-disk MeasurementSet.
pub fn execute_single_dish_apply(
    path: &Path,
    request: &ApplyPlanRequest,
) -> Result<ApplyExecutionReport, ApplyExecutionError> {
    execute_apply_from_path_inner(
        path,
        request,
        ApplyExecutionOptions::default(),
        None,
        true,
        None,
    )
}

pub(super) fn execute_apply_from_path_inner(
    path: &Path,
    request: &ApplyPlanRequest,
    options: ApplyExecutionOptions,
    preparation_error: Option<crate::plan::ApplyPreparationError<'_>>,
    prefer_float: bool,
    cancellation: Option<&Cancellation>,
) -> Result<ApplyExecutionReport, ApplyExecutionError> {
    if casa_ms::observation_io::is_msv4_store(path) {
        return super::observation_apply::execute_msv4(
            path,
            request,
            options,
            preparation_error,
            cancellation,
        );
    }
    let path = path.to_path_buf();
    let total_started_at = Instant::now();
    let mut perf_tracer = CalibrationPerfTracer::new(options.perf_output_dir.as_deref());
    let (mut report, plan_trace_summary, pre_drop_total_ns) = {
        staging::check(cancellation)?;
        let open_started_at = Instant::now();
        let snapshot = cancellation
            .filter(|_| request.apply_mode != ApplyMode::Trial)
            .map(|cancellation| {
                MainSnapshot::capture(&path).map(|snapshot| (snapshot, cancellation))
            })
            .transpose()?;
        let mut ms = MeasurementSet::open(&path).map_err(|source| {
            ApplyExecutionError::OpenMeasurementSet {
                path: path.display().to_string(),
                source,
            }
        })?;
        let observed_column = apply_observed_column(&ms, prefer_float);
        let open_measurement_set_ns = open_started_at.elapsed().as_nanos() as u64;
        let flag_backup_version = if snapshot.is_none() {
            save_apply_flag_backup(&ms, request.apply_mode, &options, None)?
        } else {
            None
        };
        let planning_started_at = Instant::now();
        let (plan, plan_timings) =
            match crate::plan::plan_apply_with_preparation_error(&ms, request, preparation_error) {
                Ok(planned) => planned,
                Err(error) => {
                    finish_rejected_request(
                        &mut ms,
                        request.apply_mode,
                        &options,
                        observed_column,
                        snapshot,
                    )?;
                    staging::check(
                        cancellation.filter(|_| request.apply_mode == ApplyMode::Trial),
                    )?;
                    return Err(error.into());
                }
            };
        let planning_ns = planning_started_at.elapsed().as_nanos() as u64;
        if plan.apply_mode == ApplyMode::Trial {
            let mut report = evaluate_apply_trial(&ms, plan, observed_column, cancellation)?;
            report.timings = ApplyExecutionTimings {
                planning_ns,
                planning_selection_ns: plan_timings.selection_ns,
                planning_selected_rows_ns: plan_timings.selected_rows_ns,
                planning_measurement_set_spectral_windows_ns: plan_timings
                    .measurement_set_spectral_windows_ns,
                planning_calibration_table_plans_ns: plan_timings.calibration_table_plans_ns,
                open_measurement_set_ns,
                total_ns: total_started_at.elapsed().as_nanos() as u64,
                ..ApplyExecutionTimings::default()
            };
            return Ok(report);
        }

        let input = ApplyInput {
            observed_column,
            use_row_cache: false,
        };
        let (mut report, trace_summary) = if let Some(snapshot) = snapshot {
            staging::execute(&mut ms, plan, input, &mut perf_tracer, &options, snapshot)?
        } else {
            let (mut report, trace) = execute_apply_plan(
                &mut ms,
                plan,
                input,
                Some(&mut perf_tracer),
                ApplyMutation::Direct(None),
                None,
            )?;
            report.flag_backup_version = flag_backup_version;
            (report, trace)
        };
        report.timings.planning_ns = planning_ns;
        report.timings.planning_selection_ns = plan_timings.selection_ns;
        report.timings.planning_selected_rows_ns = plan_timings.selected_rows_ns;
        report.timings.planning_measurement_set_spectral_windows_ns =
            plan_timings.measurement_set_spectral_windows_ns;
        report.timings.planning_calibration_table_plans_ns =
            plan_timings.calibration_table_plans_ns;
        report.timings.open_measurement_set_ns = open_measurement_set_ns;
        let pre_drop_total_ns = total_started_at.elapsed().as_nanos() as u64;
        if calibration_profile_enabled() {
            log_calibration_profile(
                "execute_apply_from_path.pre_drop",
                pre_drop_total_ns as f64 / 1_000_000_000.0,
                Some(format!(
                    "rows={} report_total_so_far={:.3}s",
                    report.updated_row_count,
                    pre_drop_total_ns as f64 / 1_000_000_000.0
                )),
            );
        }
        (report, trace_summary, pre_drop_total_ns)
    };
    let after_drop_ns = total_started_at.elapsed().as_nanos() as u64;
    let drop_ns = after_drop_ns.saturating_sub(pre_drop_total_ns);
    if calibration_profile_enabled() {
        log_calibration_profile(
            "execute_apply_from_path.drop",
            drop_ns as f64 / 1_000_000_000.0,
            Some(format!(
                "total_after_drop={:.3}s",
                after_drop_ns as f64 / 1_000_000_000.0
            )),
        );
    }
    report.timings.total_ns = after_drop_ns;
    perf_tracer.emit_apply_completed(
        &path.display().to_string(),
        &report,
        drop_ns,
        plan_trace_summary,
    );
    Ok(report)
}

pub(super) fn evaluate_apply_trial(
    ms: &MeasurementSet,
    plan: ApplyPlan,
    observed_column: &str,
    cancellation: Option<&Cancellation>,
) -> Result<ApplyExecutionReport, ApplyExecutionError> {
    // Calibrater::correct2 still runs the calibration operators in trial
    // mode, including their input/basis validation.
    preview::for_each_apply_row_controlled(
        ms,
        &plan,
        observed_column,
        false,
        false,
        PreviewWeightSource::UnitFactors,
        (None, preview::PreviewControl::Trial(cancellation)),
        |_, _| {},
    )?;
    Ok(ApplyExecutionReport {
        plan,
        created_corrected_data_column: false,
        wrote_measurement_set: false,
        updated_row_count: 0,
        flagged_row_count: 0,
        flagged_sample_count: 0,
        flag_backup_version: None,
        timings: ApplyExecutionTimings::default(),
    })
}

/// CASA opens with addcorr=True and takes the requested backup before
/// selectvis/setapply. Preserve those effects when planning rejects a call.
fn finish_rejected_request(
    ms: &mut MeasurementSet,
    mode: ApplyMode,
    options: &ApplyExecutionOptions,
    observed: &str,
    snapshot: Option<(MainSnapshot, &Cancellation)>,
) -> Result<(), ApplyExecutionError> {
    let mut lock = if let Some((snapshot, cancellation)) = snapshot {
        // No writes or backup are requested in a read-only mode.
        if !mode.writes_corrected_data() && !(mode.writes_flags() && options.flag_backup) {
            return staging::check(Some(cancellation));
        }
        let lock = snapshot.accept(ms.path().expect("disk-backed MS"), cancellation)?;
        save_apply_flag_backup(ms, mode, options, Some(&lock))?;
        Some(lock)
    } else {
        None
    };
    if mode.writes_corrected_data() {
        initialization::corrected_data(ms, observed, lock.as_mut())?;
    }
    Ok(())
}

pub(super) fn save_apply_flag_backup(
    ms: &MeasurementSet,
    mode: ApplyMode,
    options: &ApplyExecutionOptions,
    main_lock: Option<&TableWriteLock>,
) -> Result<Option<String>, ApplyExecutionError> {
    if !options.flag_backup || !mode.writes_flags() {
        return Ok(None);
    }
    let result = if main_lock.is_some() {
        save_next_flag_backup_without_replacing(ms, "applycal")
    } else {
        save_next_flag_backup(ms, "applycal")
    };
    result
        .map(Some)
        .map_err(|source| ApplyExecutionError::FlagBackup {
            path: display_ms_path(ms),
            source: Box::new(source),
        })
}

/// Plan and execute calibration application against an already-open MeasurementSet.
pub fn execute_apply(
    ms: &mut MeasurementSet,
    request: &ApplyPlanRequest,
) -> Result<ApplyExecutionReport, ApplyExecutionError> {
    let total_started_at = Instant::now();
    let mut perf_tracer = CalibrationPerfTracer::disabled();
    let planning_started_at = Instant::now();
    let (plan, plan_timings) = plan_apply_with_timings(ms, request)?;
    let planning_ns = planning_started_at.elapsed().as_nanos() as u64;
    if plan.apply_mode == ApplyMode::Trial {
        for_each_apply_row(
            ms,
            &plan,
            apply_observed_column(ms, false),
            false,
            false,
            PreviewWeightSource::UnitFactors,
            None,
            |_, _| {},
        )?;
        return Ok(ApplyExecutionReport {
            plan,
            created_corrected_data_column: false,
            wrote_measurement_set: false,
            updated_row_count: 0,
            flagged_row_count: 0,
            flagged_sample_count: 0,
            flag_backup_version: None,
            timings: ApplyExecutionTimings {
                planning_ns,
                planning_selection_ns: plan_timings.selection_ns,
                planning_selected_rows_ns: plan_timings.selected_rows_ns,
                planning_measurement_set_spectral_windows_ns: plan_timings
                    .measurement_set_spectral_windows_ns,
                planning_calibration_table_plans_ns: plan_timings.calibration_table_plans_ns,
                total_ns: total_started_at.elapsed().as_nanos() as u64,
                ..ApplyExecutionTimings::default()
            },
        });
    }
    let ms_path = display_ms_path(ms);
    let observed_column = apply_observed_column(ms, false);
    let (mut report, trace_summary) = execute_apply_plan(
        ms,
        plan,
        ApplyInput {
            observed_column,
            use_row_cache: true,
        },
        Some(&mut perf_tracer),
        ApplyMutation::Direct(None),
        None,
    )?;
    report.timings.planning_ns = planning_ns;
    report.timings.planning_selection_ns = plan_timings.selection_ns;
    report.timings.planning_selected_rows_ns = plan_timings.selected_rows_ns;
    report.timings.planning_measurement_set_spectral_windows_ns =
        plan_timings.measurement_set_spectral_windows_ns;
    report.timings.planning_calibration_table_plans_ns = plan_timings.calibration_table_plans_ns;
    report.timings.total_ns = total_started_at.elapsed().as_nanos() as u64;
    perf_tracer.emit_apply_completed(&ms_path, &report, 0, trace_summary);
    Ok(report)
}

#[derive(Clone, Copy)]
pub(crate) struct ToolCorrection {
    pub(crate) has_library_registration: bool,
    pub(crate) strict: bool,
    pub(crate) trial: bool,
    pub(crate) parang_terms: usize,
    pub(crate) parang_calwt: bool,
    pub(crate) tableless_opacity: bool,
}

pub(crate) struct ToolActivityInput<'a> {
    pub(crate) names: &'a [String],
    pub(crate) libraries: &'a [LibraryApplyRegistration],
    pub(crate) opacity: &'a [(&'static str, usize)],
    pub(crate) previous: ApplyTermCounts,
    pub(crate) additive: &'a additive::ToolState,
}

pub(super) fn unresolved_opacity(ms: &MeasurementSet) -> ApplyExecutionError {
    ApplyExecutionError::MutateMeasurementSet {
        path: display_ms_path(ms),
        source: MsError::InvalidInput("Error in TOpac::calcPar()".into()),
    }
}

pub(crate) fn has_usable_apply_rows(plan: &ApplyPlan) -> bool {
    plan.selected_rows
        .iter()
        .any(|row| availability::available(row, plan))
}

pub(super) struct ToolApplyExecution<'a> {
    pub(super) correction: ToolCorrection,
    pub(super) activity: &'a mut ToolApplyActivity,
    pub(super) additive: &'a additive::ToolState,
}

/// Correct the selection resolved under the same lock used for row writes.
pub(crate) fn execute_tool_apply(
    ms: &mut MeasurementSet,
    selected: &ResolvedMsSelection,
    lock: &mut TableWriteLock,
    request: &ApplyPlanRequest,
    correction: ToolCorrection,
    tracking: ToolActivityInput<'_>,
) -> Result<(bool, ToolApplyActivity), ApplyExecutionError> {
    let registration = RegisteredApplySelection {
        selected,
        has_library_registration: correction.has_library_registration,
        legacy_corruption: false,
        legacy_libraries: &[],
    };
    let (mut plan, _, _) = plan_with_selection(ms, request, None, Some(registration))?;
    if additive::in_plan(&plan) {
        plan.selected_rows =
            availability::rows_in_buffer_order(ms, std::mem::take(&mut plan.selected_rows))?;
    }
    let mut activity = ToolApplyActivity::from_plan(
        &plan,
        tracking.names,
        tracking.libraries,
        correction.parang_terms,
        tracking.opacity,
        tracking.previous,
    );
    let mut run = ToolApplyExecution {
        correction,
        activity: &mut activity,
        additive: tracking.additive,
    };
    let all_calibrated = plan
        .selected_rows
        .iter()
        .all(|row| availability::available(row, &plan));
    let observed_column = apply_observed_column(ms, false);
    if correction.strict && !all_calibrated {
        availability::execute_strict_tool(ms, plan, observed_column, lock, &mut run)?;
        return Ok((false, activity));
    }
    if correction.tableless_opacity && has_usable_apply_rows(&plan) {
        return Err(unresolved_opacity(ms));
    }
    if plan.apply_mode == ApplyMode::Trial {
        for_each_apply_row(
            ms,
            &plan,
            observed_column,
            false,
            false,
            PreviewWeightSource::UnitFactors,
            Some(&mut run),
            |_, _| {},
        )?;
    } else {
        execute_apply_plan(
            ms,
            plan,
            ApplyInput {
                observed_column,
                use_row_cache: true,
            },
            None,
            ApplyMutation::Direct(Some(lock)),
            Some(&mut run),
        )?;
    }
    Ok((all_calibrated, activity))
}

#[derive(Clone, Copy)]
pub(super) struct ApplyInput<'a> {
    pub(super) observed_column: &'a str,
    /// An already-open MeasurementSet can contain unflushed array edits.
    pub(super) use_row_cache: bool,
}

struct ApplyBatches<'a> {
    plan: &'a ApplyPlan,
    input: ApplyInput<'a>,
    ms_path: &'a str,
    chain: &'a ApplyChain,
    correlation_types_by_ddid: &'a HashMap<i32, Vec<i32>>,
    trial: bool,
    parang_calwt: bool,
    any_calwt: bool,
    has_weight_spectrum: bool,
    has_sigma_spectrum: bool,
    created_corrected_data_column: bool,
    geometry_cache: RowGeometryCache,
    geometry_cache_pool: GeometryCachePool,
    row_compute_profile: Option<ApplyRowComputeProfile>,
    trace: ExecuteApplyPlanTraceSummary,
}
impl ApplyBatches<'_> {
    fn write_plan(&self) -> Result<MeasurementSetWritePlan, ApplyExecutionError> {
        let plan = self.plan;
        let observed_column = self.input.observed_column;
        let created_corrected_data_column = self.created_corrected_data_column;
        let correlation_types_by_ddid = self.correlation_types_by_ddid;
        let mut changed_columns: Vec<&'static str> = if plan.apply_mode.writes_corrected_data() {
            vec![VisibilityDataColumn::CorrectedData.name()]
        } else {
            Vec::new()
        };
        if plan.apply_mode.writes_flags() {
            changed_columns.push("FLAG");
        }
        if self.any_calwt {
            changed_columns.push("WEIGHT");
            if self.has_weight_spectrum {
                changed_columns.push("WEIGHT_SPECTRUM");
            }
        }
        let maximum_data_elements = maximum_visibility_cells(plan, correlation_types_by_ddid)?;
        let maximum_weight_elements = plan
            .selected_rows
            .iter()
            .filter_map(|row| {
                correlation_types_by_ddid
                    .get(&row.data_desc_id)
                    .map(Vec::len)
            })
            .max()
            .unwrap_or(0);
        let write_columns = changed_columns
            .iter()
            .map(|column| MeasurementSetWriteColumnPlan {
                name: (*column).to_string(),
                bytes_per_row: match *column {
                    "CORRECTED_DATA" => maximum_data_elements.saturating_mul(8),
                    "FLAG" => maximum_data_elements,
                    "WEIGHT" => maximum_weight_elements.saturating_mul(4),
                    "WEIGHT_SPECTRUM" => maximum_data_elements.saturating_mul(4),
                    _ => 0,
                },
                mode: if *column == VisibilityDataColumn::CorrectedData.name()
                    && created_corrected_data_column
                {
                    MeasurementSetColumnWriteMode::Create
                } else {
                    MeasurementSetColumnWriteMode::Replace
                },
                storage_manager: if *column == VisibilityDataColumn::CorrectedData.name()
                    && created_corrected_data_column
                {
                    MeasurementSetColumnStorage::TiledShape
                } else {
                    MeasurementSetColumnStorage::Persisted
                },
                tile_shape: None,
                create_source_column: (*column == VisibilityDataColumn::CorrectedData.name()
                    && created_corrected_data_column
                    && observed_column == VisibilityDataColumn::Data.name())
                .then(|| observed_column.to_string()),
            })
            .collect();
        let write_resources =
            MeasurementSetWriteResources::from_system_memory(2).map_err(|source| {
                ApplyExecutionError::MutateMeasurementSet {
                    path: self.ms_path.to_string(),
                    source: MsError::InvalidInput(source.to_string()),
                }
            })?;
        let write_plan = MeasurementSetWritePlan::selected_row_mutation(
            plan.selected_rows.iter().map(|row| row.row_index).collect(),
            write_columns,
            write_resources,
        )
        .map_err(|source| ApplyExecutionError::MutateMeasurementSet {
            path: self.ms_path.to_string(),
            source: MsError::InvalidInput(source.to_string()),
        })?;

        Ok(write_plan)
    }
    fn calculate(
        &mut self,
        ms: &MeasurementSet,
        planned_rows: &[ApplyRowPlan],
        tool: Option<&mut ToolApplyExecution<'_>>,
    ) -> Result<MeasurementSetMutationBatch, ApplyExecutionError> {
        let input = self.input;
        let observed_column = input.observed_column;
        let plan = self.plan;
        let ms_path = self.ms_path;
        let any_calwt = self.any_calwt;
        let has_weight_spectrum = self.has_weight_spectrum;
        let step_meta = build_step_meta(plan, self.chain, self.trial, false);
        let partial_channels = planned_rows
            .iter()
            .any(|row| plan.channel_selections.contains_key(&row.data_spw_id));
        if !input.use_row_cache
            && !partial_channels
            && tool.is_none()
            && !self.trial
            && self.row_compute_profile.is_none()
            && !planned_rows.is_empty()
            && let Some(batch) = self.try_calculate_packed(ms, planned_rows, &step_meta)?
        {
            return Ok(batch);
        }
        let selected_row_indices = planned_rows
            .iter()
            .map(|row| row.row_index)
            .collect::<Vec<_>>();
        let row_read_started_at = Instant::now();
        let row_fetch_started_at = Instant::now();
        let read_cells = |name: &str| {
            ms.main_table()
                .column_accessor(name)
                .and_then(|column| {
                    if input.use_row_cache {
                        column.array_cells_owned(&selected_row_indices)
                    } else {
                        column.array_cells_owned_uncached(&selected_row_indices)
                    }
                })
                .map_err(|source| ApplyExecutionError::MutateMeasurementSet {
                    path: ms_path.to_string(),
                    source: MsError::from(source),
                })
        };
        let data_values = read_cells(observed_column)?;
        let flag_values = (plan.apply_mode.writes_flags() || tool.is_some())
            .then(|| read_cells("FLAG"))
            .transpose()?;
        let weight_values = any_calwt.then(|| read_cells("SIGMA")).transpose()?;
        let weight_spectrum_values = self
            .has_sigma_spectrum
            .then(|| read_cells("SIGMA_SPECTRUM"))
            .transpose()?;
        let preserved_corrected_values = (partial_channels
            && plan.apply_mode.writes_corrected_data()
            && !self.created_corrected_data_column)
            .then(|| read_cells("CORRECTED_DATA"))
            .transpose()?;
        let preserved_spectrum_values = (partial_channels && has_weight_spectrum)
            .then(|| read_cells("WEIGHT_SPECTRUM"))
            .transpose()?;
        self.trace.row_fetch_ns += row_fetch_started_at.elapsed().as_nanos() as u64;
        self.trace.row_read_total_ns += row_read_started_at.elapsed().as_nanos() as u64;
        let mut data_values = data_values.into_iter();
        let mut flag_values = flag_values.map(Vec::into_iter);
        let mut weight_values = weight_values.map(Vec::into_iter);
        let mut weight_spectrum_values = weight_spectrum_values.map(Vec::into_iter);
        let mut preserved_corrected_values = preserved_corrected_values.map(Vec::into_iter);
        let mut preserved_spectrum_values = preserved_spectrum_values.map(Vec::into_iter);

        let allocate =
            |enabled: bool| Vec::with_capacity(if enabled { planned_rows.len() } else { 0 });
        let mut corrected_batch = allocate(plan.apply_mode.writes_corrected_data());
        let mut flag_batch = allocate(plan.apply_mode.writes_flags());
        let mut weight_batch = allocate(any_calwt);
        let mut weight_spectrum_batch = allocate(has_weight_spectrum);
        let mut prefetched_rows = Vec::with_capacity(planned_rows.len());
        for row in planned_rows {
            let required = |values: &mut std::vec::IntoIter<Option<ArrayValue>>, column: &str| {
                required_prefetched_array(values.next().flatten(), row.row_index, column, ms_path)
            };
            let weight = |values: &mut Option<std::vec::IntoIter<Option<ArrayValue>>>,
                          column: &str| {
                values
                    .as_mut()
                    .map(|v| weights::from_sigma(required(v, column)?, column))
                    .transpose()
            };
            let data = match required(&mut data_values, observed_column)? {
                ArrayValue::Float32(values) => complex_visibility_from_float(&values),
                data => data,
            };
            let prefetched = PrefetchedExecutionRowInputs {
                trial: self.trial,
                parang_calwt: self.parang_calwt,
                preserved_corrected_data: preserved_corrected_values
                    .as_mut()
                    .and_then(|values| values.next().flatten()),
                preserved_weight_spectrum: preserved_spectrum_values
                    .as_mut()
                    .and_then(|values| values.next().flatten()),
                data,
                original_flags: flag_values
                    .as_mut()
                    .map(|v| required(v, "FLAG"))
                    .transpose()?,
                original_weight: weight(&mut weight_values, "SIGMA")?,
                original_weight_spectrum: weight(&mut weight_spectrum_values, "SIGMA_SPECTRUM")?,
            };
            let correlation_types = self
                .correlation_types_by_ddid
                .get(&row.data_desc_id)
                .ok_or_else(|| ApplyExecutionError::UnsupportedCorrelationLayout {
                    data_desc_id: row.data_desc_id,
                    correlation_types: Vec::new(),
                })?;
            prefetched_rows.push((row, correlation_types.as_slice(), prefetched));
        }

        let row_compute_started_at = Instant::now();
        let results = self.compute_prefetched_rows(prefetched_rows, &step_meta, tool)?;
        self.trace.row_compute_ns += row_compute_started_at.elapsed().as_nanos() as u64;

        for (result, unchanged_flags) in results {
            if plan.apply_mode.writes_corrected_data() {
                corrected_batch.push(result.corrected_data);
            }
            if plan.apply_mode.writes_flags() {
                flag_batch.push(
                    result
                        .updated_flags
                        .or(unchanged_flags)
                        .expect("CalFlag rows always prefetch FLAG"),
                );
                if result.row_became_fully_flagged {
                    self.trace.flagged_row_count += 1;
                }
                self.trace.flagged_sample_count += result.newly_flagged_samples;
            }
            if any_calwt {
                weight_batch.push(result.updated_weight.ok_or_else(|| {
                    ApplyExecutionError::MutateMeasurementSet {
                        path: ms_path.to_string(),
                        source: MsError::InvalidInput(
                            "calwt row did not produce WEIGHT output".to_string(),
                        ),
                    }
                })?);
                if has_weight_spectrum {
                    weight_spectrum_batch.push(result.updated_weight_spectrum.ok_or_else(
                        || ApplyExecutionError::MutateMeasurementSet {
                            path: ms_path.to_string(),
                            source: MsError::InvalidInput(
                                "calwt row did not produce WEIGHT_SPECTRUM output".to_string(),
                            ),
                        },
                    )?);
                }
            }
            self.trace.updated_row_count += 1;
        }

        let mut columns = if plan.apply_mode.writes_corrected_data() {
            vec![MeasurementSetMutationColumnBatch {
                name: VisibilityDataColumn::CorrectedData.name().to_string(),
                values: pack_complex32_batch(corrected_batch),
            }]
        } else {
            Vec::new()
        };
        if plan.apply_mode.writes_flags() {
            columns.push(MeasurementSetMutationColumnBatch {
                name: "FLAG".to_string(),
                values: pack_bool_batch(flag_batch),
            });
        }
        if any_calwt {
            columns.push(MeasurementSetMutationColumnBatch {
                name: "WEIGHT".to_string(),
                values: pack_float32_vec1d_batch(weight_batch),
            });
            if has_weight_spectrum {
                columns.push(MeasurementSetMutationColumnBatch {
                    name: "WEIGHT_SPECTRUM".to_string(),
                    values: pack_float32_grid_batch(weight_spectrum_batch),
                });
            }
        }

        Ok(MeasurementSetMutationBatch {
            row_indices: selected_row_indices,
            columns,
        })
    }

    fn try_calculate_packed(
        &mut self,
        ms: &MeasurementSet,
        planned_rows: &[ApplyRowPlan],
        step_meta: &[TableStepMeta],
    ) -> Result<Option<MeasurementSetMutationBatch>, ApplyExecutionError> {
        let row_count = planned_rows.len();
        let row_indices: Vec<usize> = planned_rows.iter().map(|r| r.row_index).collect();
        let row_read_started_at = Instant::now();
        let row_fetch_started_at = Instant::now();
        let table = ms.main_table();
        let read_err = |source: TableError| ApplyExecutionError::MutateMeasurementSet {
            path: self.ms_path.to_string(),
            source: MsError::from(source),
        };
        let writes_flags = self.plan.apply_mode.writes_flags();
        let writes_corr = self.plan.apply_mode.writes_corrected_data();
        let flag_packed = if writes_flags {
            match table
                .column_accessor("FLAG")
                .and_then(|c| c.packed_2d_cells_uncached(&row_indices))
                .map_err(read_err)?
            {
                Some(ArrayValue::Bool(arr)) => Some(arr),
                _ => return Ok(None),
            }
        } else {
            None
        };
        let data_arr = table
            .column_accessor(self.input.observed_column)
            .and_then(|c| c.packed_2d_cells_uncached(&row_indices))
            .map_err(read_err)?;
        let Some(data_arr) = data_arr else {
            return Ok(None);
        };
        let Some(([n_corr, n_chan], mut data_vec)) = unpack_data_to_complex32(data_arr, row_count)
        else {
            return Ok(None);
        };
        let cell_len = n_corr * n_chan;
        let mut flag_vec = match flag_packed {
            Some(arr) => match unpack_fortran_3d(arr, row_count) {
                Some((shape, vec)) if shape == [n_corr, n_chan] => Some(vec),
                _ => return Ok(None),
            },
            None => None,
        };
        let mut ws_vec = if self.has_sigma_spectrum {
            match table
                .column_accessor("SIGMA_SPECTRUM")
                .and_then(|c| c.packed_2d_cells_uncached(&row_indices))
                .map_err(read_err)?
            {
                Some(ArrayValue::Float32(arr)) => match unpack_fortran_3d(arr, row_count) {
                    Some((shape, vec)) if shape == [n_corr, n_chan] => Some(vec),
                    _ => return Ok(None),
                },
                _ => return Ok(None),
            }
        } else if self.any_calwt && self.has_weight_spectrum {
            Some(vec![0.0_f32; row_count * cell_len])
        } else {
            None
        };
        let mut weight_vec = if self.any_calwt {
            let cells = table
                .column_accessor("SIGMA")
                .and_then(|c| c.array_cells_owned_uncached(&row_indices))
                .map_err(read_err)?;
            let Some(vec) = pack_sigma_1d_to_weights(cells, n_corr) else {
                return Ok(None);
            };
            Some(vec)
        } else {
            None
        };
        self.trace.row_fetch_ns += row_fetch_started_at.elapsed().as_nanos() as u64;
        self.trace.row_read_total_ns += row_read_started_at.elapsed().as_nanos() as u64;

        let row_compute_started_at = Instant::now();
        let (flagged_rows, flagged_samples) = self.run_packed_rows(
            planned_rows,
            step_meta,
            [n_corr, n_chan],
            &mut data_vec,
            flag_vec.as_deref_mut(),
            weight_vec.as_deref_mut(),
            ws_vec.as_deref_mut(),
        )?;
        self.trace.row_compute_ns += row_compute_started_at.elapsed().as_nanos() as u64;
        self.trace.updated_row_count += row_count;
        self.trace.flagged_row_count += flagged_rows;
        self.trace.flagged_sample_count += flagged_samples;

        let mut columns = Vec::with_capacity(4);
        if writes_corr {
            columns.push(MeasurementSetMutationColumnBatch {
                name: VisibilityDataColumn::CorrectedData.name().to_string(),
                values: MeasurementSetMutationColumnValues::Complex32Grid {
                    cell_shape: [n_corr, n_chan],
                    values: Arc::new(data_vec),
                },
            });
        }
        if let Some(flags) = flag_vec {
            columns.push(MeasurementSetMutationColumnBatch {
                name: "FLAG".to_string(),
                values: MeasurementSetMutationColumnValues::BoolGrid {
                    cell_shape: [n_corr, n_chan],
                    values: Arc::new(flags),
                },
            });
        }
        if let Some(weights) = weight_vec {
            columns.push(MeasurementSetMutationColumnBatch {
                name: "WEIGHT".to_string(),
                values: MeasurementSetMutationColumnValues::Float32Vec1D {
                    cell_len: n_corr,
                    values: Arc::new(weights),
                },
            });
            if let Some(ws) = ws_vec {
                columns.push(MeasurementSetMutationColumnBatch {
                    name: "WEIGHT_SPECTRUM".to_string(),
                    values: MeasurementSetMutationColumnValues::Float32Grid {
                        cell_shape: [n_corr, n_chan],
                        values: Arc::new(ws),
                    },
                });
            }
        }
        Ok(Some(MeasurementSetMutationBatch {
            row_indices,
            columns,
        }))
    }

    #[allow(clippy::too_many_arguments)]
    fn run_packed_rows(
        &mut self,
        planned_rows: &[ApplyRowPlan],
        step_meta: &[TableStepMeta],
        [n_corr, n_chan]: [usize; 2],
        data_vec: &mut [Complex32],
        mut flag_vec: Option<&mut [bool]>,
        mut weight_vec: Option<&mut [f32]>,
        mut ws_vec: Option<&mut [f32]>,
    ) -> Result<(usize, usize), ApplyExecutionError> {
        let cell_len = n_corr * n_chan;
        let has_ws = self.any_calwt && self.has_weight_spectrum;
        let has_sigma_ws = self.has_sigma_spectrum;
        let plan = self.plan;
        let chain = self.chain;
        let corr_map = self.correlation_types_by_ddid;
        let run_chunk = |rows: &[ApplyRowPlan],
                         data: &mut [Complex32],
                         mut flags: Option<&mut [bool]>,
                         mut weights: Option<&mut [f32]>,
                         mut ws: Option<&mut [f32]>,
                         cache: &mut RowGeometryCache,
                         scratch: &mut RowScratch,
                         chunk: &mut ChunkContext|
         -> Result<(usize, usize), ApplyExecutionError> {
            if has_sigma_ws && let Some(ws_all) = ws.as_deref_mut() {
                for sigma in ws_all.iter_mut() {
                    *sigma = if *sigma > 0.0 {
                        1.0 / (*sigma * *sigma)
                    } else {
                        0.0
                    };
                }
            }
            let (mut flagged_rows, mut flagged_samples) = (0usize, 0usize);
            for (i, row) in rows.iter().enumerate() {
                let corr_types = corr_map.get(&row.data_desc_id).ok_or_else(|| {
                    ApplyExecutionError::UnsupportedCorrelationLayout {
                        data_desc_id: row.data_desc_id,
                        correlation_types: Vec::new(),
                    }
                })?;
                if corr_types.len() != n_corr {
                    return Err(ApplyExecutionError::UnsupportedCorrelationLayout {
                        data_desc_id: row.data_desc_id,
                        correlation_types: corr_types
                            .iter()
                            .map(|c| stokes_name(*c).to_string())
                            .collect(),
                    });
                }
                let (d_off, w_off) = (i * cell_len, i * n_corr);
                let (nf, full) = apply_packed_row_in_place(
                    row,
                    corr_types,
                    &mut data[d_off..d_off + cell_len],
                    flags
                        .as_deref_mut()
                        .map(|s| &mut s[d_off..d_off + cell_len]),
                    weights
                        .as_deref_mut()
                        .map(|s| &mut s[w_off..w_off + n_corr]),
                    ws.as_deref_mut().map(|s| &mut s[d_off..d_off + cell_len]),
                    has_ws,
                    has_sigma_ws,
                    plan,
                    chain,
                    step_meta,
                    cache,
                    scratch,
                    chunk,
                )?;
                flagged_samples += nf;
                flagged_rows += usize::from(full);
            }
            Ok((flagged_rows, flagged_samples))
        };
        if planned_rows.len() < 64 {
            let mut scratch = RowScratch::default();
            let mut chunk = ChunkContext::new(chain.tables.len());
            return run_chunk(
                planned_rows,
                data_vec,
                flag_vec,
                weight_vec,
                ws_vec,
                &mut self.geometry_cache,
                &mut scratch,
                &mut chunk,
            );
        }
        use rayon::prelude::*;
        let ranges = build_balanced_chunk_ranges(planned_rows, rayon::current_num_threads().max(1));
        let scale_ranges = |unit: usize| {
            ranges
                .iter()
                .map(|r| r.start * unit..r.end * unit)
                .collect::<Vec<_>>()
        };
        let cell_ranges = scale_ranges(cell_len);
        let weight_ranges = scale_ranges(n_corr);
        let data_chunks = split_mut_ranges(data_vec, &cell_ranges);
        let mut flag_chunks = flag_vec.take().map(|s| split_mut_ranges(s, &cell_ranges));
        let mut weight_chunks = weight_vec
            .take()
            .map(|s| split_mut_ranges(s, &weight_ranges));
        let mut ws_chunks = ws_vec.take().map(|s| split_mut_ranges(s, &cell_ranges));
        let tasks: Vec<_> = (0..ranges.len())
            .zip(data_chunks)
            .map(|(idx, data)| {
                let flags = flag_chunks.as_mut().map(|v| std::mem::take(&mut v[idx]));
                let weights = weight_chunks.as_mut().map(|v| std::mem::take(&mut v[idx]));
                let ws = ws_chunks.as_mut().map(|v| std::mem::take(&mut v[idx]));
                (&planned_rows[ranges[idx].clone()], data, flags, weights, ws)
            })
            .collect();
        let pool = &self.geometry_cache_pool;
        let totals: Result<Vec<(usize, usize)>, ApplyExecutionError> = tasks
            .into_par_iter()
            .map_init(
                || {
                    (
                        pool.checkout(),
                        RowScratch::default(),
                        ChunkContext::new(chain.tables.len()),
                    )
                },
                |(cache, scratch, chunk), (rows, data, flags, weights, ws)| {
                    run_chunk(rows, data, flags, weights, ws, cache, scratch, chunk)
                },
            )
            .collect();
        Ok(totals?
            .into_iter()
            .fold((0, 0), |(ra, sa), (rb, sb)| (ra + rb, sa + sb)))
    }

    fn compute_prefetched_rows(
        &mut self,
        mut prefetched_rows: Vec<(&ApplyRowPlan, &[i32], PrefetchedExecutionRowInputs)>,
        step_meta: &[TableStepMeta],
        mut tool: Option<&mut ToolApplyExecution<'_>>,
    ) -> Result<Vec<(ExecutionRowResult, Option<ArrayValue>)>, ApplyExecutionError> {
        let has_ws = self.any_calwt && self.has_weight_spectrum;
        if tool.is_none() && self.row_compute_profile.is_none() && prefetched_rows.len() >= 64 {
            use rayon::prelude::*;
            let plan = self.plan;
            let chain = self.chain;
            let row_headers: Vec<_> = prefetched_rows.iter().map(|(r, _, _)| *r).collect();
            let ranges =
                build_balanced_chunk_ranges_refs(&row_headers, rayon::current_num_threads().max(1));
            let mut chunks_in = Vec::with_capacity(ranges.len());
            for range in ranges.iter().rev() {
                chunks_in.push(prefetched_rows.split_off(range.start));
            }
            chunks_in.reverse();
            type RowChunkOutput = Vec<(ExecutionRowResult, Option<ArrayValue>)>;
            let pool = &self.geometry_cache_pool;
            let chunks: Result<Vec<RowChunkOutput>, ApplyExecutionError> = chunks_in
                .into_par_iter()
                .map_init(
                    || {
                        (
                            pool.checkout(),
                            RowScratch::default(),
                            ChunkContext::new(chain.tables.len()),
                        )
                    },
                    |(cache, scratch, chunk), rows| {
                        rows.into_iter()
                            .map(|(row, corr_types, prefetched)| {
                                chunk.prepare_row(row, plan, chain, step_meta);
                                apply_row_prefetched_owned(
                                    row,
                                    corr_types,
                                    prefetched,
                                    has_ws,
                                    plan,
                                    chain,
                                    Some(&mut **cache),
                                    None,
                                    None,
                                    Some(scratch),
                                    Some(chunk),
                                    Some(step_meta),
                                )
                            })
                            .collect()
                    },
                )
                .collect();
            return Ok(chunks?.into_iter().flatten().collect());
        }
        let mut results = Vec::with_capacity(prefetched_rows.len());
        let mut scratch = RowScratch::default();
        let mut chunk = ChunkContext::new(self.chain.tables.len());
        for (row, corr_types, prefetched) in prefetched_rows {
            chunk.prepare_row(row, self.plan, self.chain, step_meta);
            results.push(apply_row_prefetched_owned(
                row,
                corr_types,
                prefetched,
                has_ws,
                self.plan,
                self.chain,
                Some(&mut self.geometry_cache),
                self.row_compute_profile.as_mut(),
                tool.as_deref_mut().map(|run| &mut *run.activity),
                Some(&mut scratch),
                Some(&mut chunk),
                Some(step_meta),
            )?);
        }
        Ok(results)
    }
}

pub(crate) fn fortran_2d_shape<T>(array: &ArrayD<T>) -> Option<[usize; 2]> {
    let &[c, ch] = array.shape() else { return None };
    if c == 0 || ch == 0 {
        return None;
    }
    let strides = array.strides();
    let f_order = (c == 1 || strides[0] == 1) && (ch == 1 || strides[1] == c as isize);
    (f_order && array.as_slice_memory_order().is_some()).then_some([c, ch])
}

macro_rules! pack_fortran_2d_batch {
    ($values:expr, $variant:ident, $grid:ident) => {{
        let values = $values;
        let Some(ArrayValue::$variant(first)) = values.first() else {
            return MeasurementSetMutationColumnValues::Arrays(values);
        };
        let Some(shape) = fortran_2d_shape(first) else {
            return MeasurementSetMutationColumnValues::Arrays(values);
        };
        if !values.iter().all(|v| matches!(v, ArrayValue::$variant(a) if fortran_2d_shape(a) == Some(shape))) {
            return MeasurementSetMutationColumnValues::Arrays(values);
        }
        let mut packed = Vec::with_capacity(values.len() * shape[0] * shape[1]);
        for value in values {
            if let ArrayValue::$variant(array) = value {
                packed.extend_from_slice(array.as_slice_memory_order().expect("checked slice"));
            }
        }
        MeasurementSetMutationColumnValues::$grid {
            cell_shape: shape,
            values: Arc::new(packed),
        }
    }};
}

fn pack_complex32_batch(values: Vec<ArrayValue>) -> MeasurementSetMutationColumnValues {
    pack_fortran_2d_batch!(values, Complex32, Complex32Grid)
}

fn pack_bool_batch(values: Vec<ArrayValue>) -> MeasurementSetMutationColumnValues {
    pack_fortran_2d_batch!(values, Bool, BoolGrid)
}

fn pack_float32_grid_batch(values: Vec<ArrayValue>) -> MeasurementSetMutationColumnValues {
    pack_fortran_2d_batch!(values, Float32, Float32Grid)
}

fn pack_float32_vec1d_batch(values: Vec<ArrayValue>) -> MeasurementSetMutationColumnValues {
    let Some(ArrayValue::Float32(first)) = values.first() else {
        return MeasurementSetMutationColumnValues::Arrays(values);
    };
    let &[len] = first.shape() else {
        return MeasurementSetMutationColumnValues::Arrays(values);
    };
    if len == 0
        || !values.iter().all(|v| {
            matches!(v, ArrayValue::Float32(a) if a.shape() == [len] && a.as_slice_memory_order().is_some())
        })
    {
        return MeasurementSetMutationColumnValues::Arrays(values);
    }
    let mut packed = Vec::with_capacity(values.len() * len);
    for value in values {
        if let ArrayValue::Float32(array) = value {
            packed.extend_from_slice(array.as_slice_memory_order().expect("checked slice"));
        }
    }
    MeasurementSetMutationColumnValues::Float32Vec1D {
        cell_len: len,
        values: Arc::new(packed),
    }
}

pub(super) fn execute_apply_available(
    ms: &mut MeasurementSet,
    plan: ApplyPlan,
    input: ApplyInput<'_>,
    perf_tracer: Option<&mut CalibrationPerfTracer>,
    mutation: &mut ApplyMutation<'_, '_>,
    mut tool: Option<&mut ToolApplyExecution<'_>>,
    retained_chain: Option<&ApplyChain>,
) -> Result<(ApplyExecutionReport, ExecuteApplyPlanTraceSummary), ApplyExecutionError> {
    let ms_path = display_ms_path(ms);
    let observed_column = input.observed_column;
    let execute_apply_plan_started_at = Instant::now();
    let calibration_load_started_at = Instant::now();
    let correction = tool.as_ref().map(|run| run.correction);
    let loaded;
    let chain = if let Some(chain) = retained_chain {
        chain
    } else {
        let mut chain = ApplyChain::load(ms, &plan, false)?;
        if let Some(tool) = &tool {
            chain.arrange_for_tool(&plan, tool.correction.parang_terms, tool.additive);
        }
        loaded = chain;
        &loaded
    };
    let trial = correction.is_some_and(|tool| tool.trial);
    let calibration_load_ns = calibration_load_started_at.elapsed().as_nanos() as u64;
    let ensure_corrected_data_started_at = Instant::now();
    if mutation.tool_holds_lock()
        && plan.requires_corrected_data_column
        && !plan.selected_rows.is_empty()
    {
        return Err(ApplyExecutionError::MutateMeasurementSet {
            path: ms_path,
            source: MsError::ColumnNotPresent(VisibilityDataColumn::CorrectedData.name().into()),
        });
    }
    let created_corrected_data_column =
        if !plan.apply_mode.writes_corrected_data() || mutation.tool_holds_lock() {
            false
        } else if mutation.is_staged() {
            !crate::model_columns::has_column(ms, VisibilityDataColumn::CorrectedData)
        } else {
            ensure_corrected_data_column(ms, observed_column)
                .map_err(|source| ApplyExecutionError::CreateCorrectedData {
                    path: ms_path.clone(),
                    source,
                })?
                .created
        };
    let ensure_corrected_data_ns = ensure_corrected_data_started_at.elapsed().as_nanos() as u64;

    let correlation_lookup_started_at = Instant::now();
    let correlation_types_by_ddid = load_correlation_types_by_ddid(ms).map_err(|source| {
        ApplyExecutionError::MutateMeasurementSet {
            path: ms_path.clone(),
            source,
        }
    })?;
    let correlation_lookup_ns = correlation_lookup_started_at.elapsed().as_nanos() as u64;
    let parang_calwt = correction.is_some_and(|tool| tool.parang_calwt)
        && plan.selected_rows.iter().all(|row| {
            correlation_types_by_ddid
                .get(&row.data_desc_id)
                .and_then(|types| types.first())
                == Some(&5)
        });
    let any_calwt = plan.apply_mode.writes_corrected_data()
        && (parang_calwt
            || plan
                .calibration_tables
                .iter()
                .zip(&chain.tables)
                .any(|(table, loaded)| table.calwt && loaded.supports_calwt));
    let first_row = plan.selected_rows.first().map(|row| row.row_index);
    let has_weight_spectrum =
        any_calwt && weights::has_spectrum(ms.main_table(), first_row, "WEIGHT_SPECTRUM")?;
    let has_sigma_spectrum =
        has_weight_spectrum && weights::has_spectrum(ms.main_table(), first_row, "SIGMA_SPECTRUM")?;
    let row_loop_started_at = Instant::now();

    let mut batches = ApplyBatches {
        plan: &plan,
        input,
        ms_path: &ms_path,
        chain,
        correlation_types_by_ddid: &correlation_types_by_ddid,
        trial,
        parang_calwt,
        any_calwt,
        has_weight_spectrum,
        has_sigma_spectrum,
        created_corrected_data_column,
        geometry_cache: RowGeometryCache::default(),
        geometry_cache_pool: GeometryCachePool::default(),
        row_compute_profile: calibration_profile_enabled().then(ApplyRowComputeProfile::default),
        trace: Default::default(),
    };
    let write_plan = batches.write_plan()?;
    let write_error =
        |source: casa_ms::MeasurementSetWriteError| ApplyExecutionError::MutateMeasurementSet {
            path: ms_path.clone(),
            source: MsError::InvalidInput(source.to_string()),
        };

    let row_field_index_lookup_ns = 0;
    let save_started_at = mutation.write(ms, write_plan, write_error, |output, ms| {
        for (batch, planned_rows) in plan.selected_rows.chunks(output.batch_rows()).enumerate() {
            output.begin(batch)?;

            let result = batches.calculate(ms, planned_rows, tool.as_deref_mut())?;
            let row_writeback_started_at = Instant::now();
            output.write(ms, result, batch)?;
            batches.trace.row_writeback_ns += row_writeback_started_at.elapsed().as_nanos() as u64;
        }
        Ok(Instant::now())
    })?;

    let row_loop_ns = save_started_at
        .duration_since(row_loop_started_at)
        .as_nanos() as u64;
    let save_ns = save_started_at.elapsed().as_nanos() as u64;
    let trace = batches.trace;
    let execute_apply_plan_ns = execute_apply_plan_started_at.elapsed().as_nanos() as u64;
    let bucketed_ns = ensure_corrected_data_ns
        + correlation_lookup_ns
        + calibration_load_ns
        + row_field_index_lookup_ns
        + trace.row_read_total_ns
        + trace.row_compute_ns
        + trace.row_writeback_ns
        + save_ns;
    let execute_apply_plan_unattributed_ns = execute_apply_plan_ns.saturating_sub(bucketed_ns);
    let trace_summary = ExecuteApplyPlanTraceSummary {
        selected_row_count: plan.selected_rows.len(),
        calibration_table_count: plan.calibration_tables.len(),
        parang: plan.parang,
        created_corrected_data_column,
        row_field_index_lookup_ns,
        ensure_corrected_data_ns,
        correlation_lookup_ns,
        calibration_load_ns,
        row_loop_ns,
        save_ns,
        execute_apply_plan_ns,
        execute_apply_plan_unattributed_ns,
        row_read_overhead_ns: trace.row_read_total_ns.saturating_sub(trace.row_fetch_ns),
        ..trace
    };
    if let Some(perf_tracer) = perf_tracer {
        perf_tracer.emit_apply_plan_summary(&ms_path, &plan, trace_summary);
    }
    trace_summary.log_profile(bucketed_ns, batches.row_compute_profile);
    Ok((
        ApplyExecutionReport {
            plan,
            created_corrected_data_column,
            wrote_measurement_set: true,
            updated_row_count: trace_summary.updated_row_count,
            flagged_row_count: trace_summary.flagged_row_count,
            flagged_sample_count: trace_summary.flagged_sample_count,
            flag_backup_version: None,
            timings: ApplyExecutionTimings {
                planning_ns: 0,
                open_measurement_set_ns: 0,
                row_field_index_lookup_ns,
                ensure_corrected_data_ns,
                correlation_lookup_ns,
                calibration_load_ns,
                row_compute_ns: trace_summary.row_compute_ns,
                row_writeback_ns: trace_summary.row_writeback_ns,
                save_ns,
                total_ns: 0,
                ..ApplyExecutionTimings::default()
            },
        },
        trace_summary,
    ))
}

impl ExecuteApplyPlanTraceSummary {
    fn log_profile(&self, bucketed_ns: u64, row_compute_profile: Option<ApplyRowComputeProfile>) {
        if calibration_profile_enabled() {
            log_calibration_profile(
                "execute_apply_plan",
                self.execute_apply_plan_ns as f64 / 1_000_000_000.0,
                Some(format!(
                    "rows={} row_loop={:.3}s bucketed={:.3}s unattributed={:.3}s ensure_corrected_data={:.3}s correlation_lookup={:.3}s calibration_load={:.3}s row_field_index_lookup={:.3}s row_read_total={:.3}s row_fetch={:.3}s row_compute={:.3}s row_read_overhead={:.3}s row_writeback={:.3}s save={:.3}s",
                    self.selected_row_count,
                    self.row_loop_ns as f64 / 1_000_000_000.0,
                    bucketed_ns as f64 / 1_000_000_000.0,
                    self.execute_apply_plan_unattributed_ns as f64 / 1_000_000_000.0,
                    self.ensure_corrected_data_ns as f64 / 1_000_000_000.0,
                    self.correlation_lookup_ns as f64 / 1_000_000_000.0,
                    self.calibration_load_ns as f64 / 1_000_000_000.0,
                    self.row_field_index_lookup_ns as f64 / 1_000_000_000.0,
                    self.row_read_total_ns as f64 / 1_000_000_000.0,
                    self.row_fetch_ns as f64 / 1_000_000_000.0,
                    self.row_compute_ns as f64 / 1_000_000_000.0,
                    self.row_read_overhead_ns as f64 / 1_000_000_000.0,
                    self.row_writeback_ns as f64 / 1_000_000_000.0,
                    self.save_ns as f64 / 1_000_000_000.0
                )),
            );
            if let Some(profile) = row_compute_profile {
                log_calibration_profile(
                    "apply_row_compute",
                    self.row_compute_ns as f64 / 1_000_000_000.0,
                    Some(profile.detail_string()),
                );
            }
        }
    }
}
