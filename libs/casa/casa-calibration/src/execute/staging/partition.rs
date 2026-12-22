// SPDX-License-Identifier: LGPL-3.0-or-later
//! Shared scratch admission and prepared application for physical Multi-MS members.

use super::plan_memory::retained_plan_bytes;
use super::spool::SPOOL_BUFFER_BYTES;
use super::*;
use std::io;
use std::mem::size_of;

#[derive(Clone, Copy)]
struct Charges {
    retained: usize,
    active: usize,
    spill: u64,
    spill_limit: Option<u64>,
}

/// A shared scratch bound for all prepared members of one Multi-MS apply.
/// The first batches and spill reader buffers remain charged across members.
/// A single maximum active batch is reused for calculation and replay.
pub struct ApplyPartitionScratch {
    resident_limit: usize,
    spill_dir: PathBuf,
    charges: Charges,
}

impl ApplyPartitionScratch {
    /// Use the selected-row writer's existing system-memory allowance, checking
    /// and spilling temporary batches in `spill_dir`.
    pub fn from_system_memory(spill_dir: PathBuf) -> Result<Self, ApplyExecutionError> {
        let resources = MeasurementSetWriteResources::from_system_memory(2)
            .map_err(|error| scratch_error(error.to_string()))?;
        Ok(Self {
            resident_limit: resources.available_bytes,
            spill_dir,
            charges: Charges {
                retained: 0,
                active: 0,
                spill: 0,
                spill_limit: None,
            },
        })
    }

    pub(super) fn spill_dir(&self) -> &Path {
        &self.spill_dir
    }

    fn admit_retained(&mut self, bytes: usize) -> Result<(), ApplyExecutionError> {
        let retained = self.charges.retained.saturating_add(bytes);
        let required = retained.saturating_add(self.charges.active);
        if required > self.resident_limit {
            return Err(scratch_error(format!(
                "Multi-MS applycal scratch needs {required} resident bytes; {} are available",
                self.resident_limit,
            )));
        }
        self.charges.retained = retained;
        Ok(())
    }

    fn reserve_report(&mut self, plan: &ApplyPlan) -> Result<(), ApplyExecutionError> {
        self.admit_retained(retained_plan_bytes(plan))
    }

    pub(super) fn reserve(
        &mut self,
        plan: &MeasurementSetWritePlan,
        batch_rows: usize,
    ) -> Result<(), ApplyExecutionError> {
        let rows = plan.selected_rows().len();
        let first = rows.min(batch_rows);
        let payload = plan.columns().iter().fold(0usize, |total, column| {
            total.saturating_add(column.bytes_per_row)
        });
        let per_row = payload.saturating_add(
            size_of::<usize>()
                + plan.columns().len() * (size_of::<ArrayValue>() + 2 * size_of::<usize>()),
        );
        let spilled = rows - first;
        let buffers = if spilled == 0 { 0 } else { SPOOL_BUFFER_BYTES };
        // Selected row indices and the first retained batch own their payloads.
        // Replay can grow the temporary vectors as small batches are joined.
        let active = plan
            .batch_rows()
            .min(rows)
            .saturating_mul(per_row)
            .saturating_mul(2);
        self.charges.active = self.charges.active.max(active.saturating_add(buffers));
        self.admit_retained(
            first
                .saturating_mul(per_row)
                .saturating_add(rows.saturating_mul(size_of::<usize>()))
                .saturating_add(buffers),
        )?;
        if spilled != 0 {
            let bytes = spilled.saturating_mul(payload.saturating_add(8 * plan.columns().len()));
            let bytes = u64::try_from(bytes)
                .unwrap_or(u64::MAX)
                .saturating_add(4095)
                / 4096
                * 4096;
            let available = fs2::available_space(&self.spill_dir)
                .map_err(ApplyExecutionError::StageSelectedRows)?;
            let limit = *self.charges.spill_limit.get_or_insert(available);
            let needed = self.charges.spill.saturating_add(bytes);
            if needed > limit || bytes > available {
                return Err(scratch_error(format!(
                    "Multi-MS applycal scratch needs {needed} total spill bytes; {limit} were admitted and {available} remain free",
                )));
            }
            self.charges.spill = needed;
        }
        Ok(())
    }
}

fn scratch_error(message: impl Into<String>) -> ApplyExecutionError {
    ApplyExecutionError::StageSelectedRows(io::Error::other(message.into()))
}

pub(super) fn check_payload(
    plan: &MeasurementSetWritePlan,
    batch: &MeasurementSetMutationBatch,
) -> Result<(), ApplyExecutionError> {
    for column in &batch.columns {
        let declared = plan
            .columns()
            .iter()
            .find(|planned| planned.name == column.name)
            .expect("staged column was in the write plan");
        let check_cell_bytes = |bytes: usize| {
            if bytes > declared.bytes_per_row {
                return Err(scratch_error(format!(
                    "Multi-MS applycal staged {} requires {bytes} bytes per cell; {} were admitted",
                    column.name, declared.bytes_per_row,
                )));
            }
            Ok(())
        };
        match &column.values {
            MeasurementSetMutationColumnValues::Arrays(values) => {
                for array in values {
                    let width = array
                        .primitive_type()
                        .fixed_width_bytes()
                        .unwrap_or(usize::MAX);
                    let bytes = array
                        .shape()
                        .iter()
                        .copied()
                        .product::<usize>()
                        .saturating_mul(width);
                    if array.shape().len() > 2 {
                        return Err(scratch_error(format!(
                            "Multi-MS applycal staged {} has rank {} > 2",
                            column.name,
                            array.shape().len()
                        )));
                    }
                    check_cell_bytes(bytes)?;
                }
            }
            MeasurementSetMutationColumnValues::Complex32Grid { cell_shape, .. }
            | MeasurementSetMutationColumnValues::Complex32Constant { cell_shape, .. } => {
                check_cell_bytes(
                    cell_shape[0]
                        .saturating_mul(cell_shape[1])
                        .saturating_mul(size_of::<Complex32>()),
                )?;
            }
            MeasurementSetMutationColumnValues::Float32Grid { cell_shape, .. } => {
                check_cell_bytes(
                    cell_shape[0]
                        .saturating_mul(cell_shape[1])
                        .saturating_mul(size_of::<f32>()),
                )?;
            }
            MeasurementSetMutationColumnValues::BoolGrid { cell_shape, .. } => {
                check_cell_bytes(cell_shape[0].saturating_mul(cell_shape[1]))?;
            }
            MeasurementSetMutationColumnValues::BoolConstant { cell_shape, .. }
            | MeasurementSetMutationColumnValues::BoolRowConstants { cell_shape, .. }
            | MeasurementSetMutationColumnValues::BoolPackedGrid { cell_shape, .. } => {
                check_cell_bytes(cell_shape[0].saturating_mul(cell_shape[1]).div_ceil(8))?;
            }
            MeasurementSetMutationColumnValues::Float32Vec1D { cell_len, .. } => {
                check_cell_bytes(cell_len.saturating_mul(size_of::<f32>()))?;
            }
            MeasurementSetMutationColumnValues::Unchanged => {}
            MeasurementSetMutationColumnValues::Scalars(_) => {
                return Err(scratch_error("Multi-MS applycal expected staged arrays"));
            }
        }
    }
    Ok(())
}

/// A physical partition's calculated output or ordinary CASA refusal.
/// This holds selected scratch and the report, without an open table handle.
pub struct PreparedApplyPartition {
    path: PathBuf,
    observed: &'static str,
    outcome: PartitionOutcome,
}

enum PartitionOutcome {
    Calculated(Box<ApplyExecutionReport>, Vec<StagedMutation>),
    Rejected(ApplyExecutionError, bool),
}

impl PreparedApplyPartition {
    /// Complete this member after the caller validates and accepts all MAIN
    /// locks. An ordinary rejection still performs CASA's required column
    /// setup. No flag version is written on the member.
    pub fn publish(
        self,
        lock: &mut TableWriteLock,
    ) -> Result<ApplyExecutionReport, ApplyExecutionError> {
        match self.outcome {
            PartitionOutcome::Calculated(mut report, mutations) => {
                let started = Instant::now();
                if report.plan.apply_mode != ApplyMode::Trial {
                    let mut ms = open(&self.path)?;
                    publish_rows(&mut ms, self.observed, &report, mutations, lock)?;
                }
                let elapsed = started.elapsed().as_nanos() as u64;
                report.timings.save_ns += elapsed;
                report.timings.total_ns += elapsed;
                Ok(*report)
            }
            PartitionOutcome::Rejected(error, initialize) => {
                if initialize {
                    initialization::corrected_data(
                        &mut open(&self.path)?,
                        self.observed,
                        Some(lock),
                    )?;
                }
                Err(error)
            }
        }
    }
}

/// Calculate a physical member without persisting backup, MAIN, or HISTORY.
/// The caller checks cancellation before dispatch and validates the member's
/// MAIN identity separately.
/// Interruption and scratch errors abort the aggregate. Scientific, input
/// and planning refusals are deferred to the accepted per-member report.
pub fn prepare_apply_partition(
    path: &Path,
    request: &ApplyPlanRequest,
    preparation_error: Option<crate::plan::ApplyPreparationError<'_>>,
    scratch: &mut ApplyPartitionScratch,
    cancellation: &Cancellation,
) -> Result<PreparedApplyPartition, ApplyExecutionError> {
    let started = Instant::now();
    let ms = open(path)?;
    let observed = apply_observed_column(&ms, true);
    let open_ns = started.elapsed().as_nanos() as u64;
    let assemble = |outcome| {
        Ok(PreparedApplyPartition {
            path: path.to_path_buf(),
            observed,
            outcome,
        })
    };
    let planning = Instant::now();
    let (plan, phases) =
        match crate::plan::plan_apply_with_preparation_error(&ms, request, preparation_error) {
            Ok(plan) => plan,
            Err(error) => {
                check(Some(cancellation))?;
                return assemble(PartitionOutcome::Rejected(
                    error.into(),
                    request.apply_mode.writes_corrected_data(),
                ));
            }
        };
    let planning_ns = planning.elapsed().as_nanos() as u64;
    check(Some(cancellation))?;
    let checkpoint = scratch.charges;
    scratch.reserve_report(&plan)?;
    let mut stage = ApplyStaging {
        cancellation,
        mutations: Vec::new(),
        initialize_corrected_data_on_error: false,
    };
    let mut ms = ms;
    let calculated = if plan.apply_mode == ApplyMode::Trial {
        workflow::evaluate_apply_trial(&ms, plan, observed, Some(cancellation))
    } else {
        execute_apply_plan(
            &mut ms,
            plan,
            ApplyInput {
                observed_column: observed,
                use_row_cache: false,
            },
            None,
            ApplyMutation::Staged(&mut stage, Some(scratch)),
            None,
        )
        .map(|(report, _)| report)
    };
    check(Some(cancellation))?;
    let mut report = match calculated {
        Ok(report) => report,
        Err(
            error @ (ApplyExecutionError::Interrupted | ApplyExecutionError::StageSelectedRows(_)),
        ) => return Err(error),
        Err(error) => {
            scratch.charges = checkpoint;
            return assemble(PartitionOutcome::Rejected(
                error,
                stage.initialize_corrected_data_on_error,
            ));
        }
    };
    report.timings.planning_ns = planning_ns;
    report.timings.planning_selection_ns = phases.selection_ns;
    report.timings.planning_selected_rows_ns = phases.selected_rows_ns;
    report.timings.planning_measurement_set_spectral_windows_ns =
        phases.measurement_set_spectral_windows_ns;
    report.timings.planning_calibration_table_plans_ns = phases.calibration_table_plans_ns;
    report.timings.open_measurement_set_ns = open_ns;
    report.timings.total_ns = started.elapsed().as_nanos() as u64;
    assemble(PartitionOutcome::Calculated(
        Box::new(report),
        stage.mutations,
    ))
}

fn open(path: &Path) -> Result<MeasurementSet, ApplyExecutionError> {
    MeasurementSet::open(path).map_err(|source| ApplyExecutionError::OpenMeasurementSet {
        path: path.display().to_string(),
        source,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use casa_ms::MeasurementSetWriteColumnPlan;
    use std::collections::BTreeMap;

    #[test]
    fn scratch_admission_counts_first_batches_from_previous_members() {
        let resources = MeasurementSetWriteResources {
            available_bytes: 1024 * 1024,
            maximum_live_batches: 2,
            tiled_column_buffer_bytes: 0,
        };
        let plan = MeasurementSetWritePlan::selected_row_mutation(
            (0..8).collect(),
            vec![MeasurementSetWriteColumnPlan::visibility_array(
                "FLAG",
                8,
                MeasurementSetColumnWriteMode::Replace,
                2,
                4,
                "",
            )],
            resources,
        )
        .unwrap();
        let mut scratch = ApplyPartitionScratch::from_system_memory(std::env::temp_dir()).unwrap();
        // Every row fits into each member's first retained batch.
        scratch.reserve(&plan, 8).unwrap();
        assert_eq!(scratch.charges.spill, 0);
        assert!(scratch.charges.retained >= 8 * (8 + size_of::<usize>()));
        scratch.resident_limit = scratch.charges.active + scratch.charges.retained;
        let error = scratch.reserve(&plan, 8).unwrap_err();
        assert!(matches!(error, ApplyExecutionError::StageSelectedRows(_)));
        assert!(error.to_string().contains("resident bytes"));
    }

    #[test]
    fn trial_scratch_admits_retained_row_masks_and_channel_grids() {
        use crate::plan::{
            ApplyCalibrationTablePlan, ApplyCalibrationTableSpec, SpectralWindowPlan,
        };

        let caltable = PathBuf::from("gains.gcal");
        let selected_row_count = 8192;
        let mut plan = ApplyPlan {
            measurement_set_path: Some(PathBuf::from("member.ms")),
            apply_mode: ApplyMode::Trial,
            requires_corrected_data_column: false,
            selected_rows: (0..selected_row_count)
                .map(|row_index| ApplyRowPlan {
                    row_index,
                    field_id: 0,
                    observation_id: 0,
                    calibration_observation_id: 0,
                    scan_number: 1,
                    data_desc_id: 0,
                    data_spw_id: 0,
                    polarization_id: 0,
                    antenna1: 0,
                    antenna2: 1,
                    feed1: 0,
                    feed2: 0,
                    time_seconds: 30.0,
                    interval_seconds: 10.0,
                })
                .collect(),
            selected_row_count,
            parang: false,
            selected_field_ids: vec![0],
            selected_data_desc_ids: vec![0],
            selected_data_spw_ids: vec![0],
            channel_selections: BTreeMap::new(),
            measurement_set_spectral_windows: vec![SpectralWindowPlan {
                spw_id: 0,
                num_chan: 1,
                ref_frequency_hz: 1.4e9,
                channel_frequencies_hz: vec![1.4e9],
            }],
            calibration_tables: vec![ApplyCalibrationTablePlan {
                spec: ApplyCalibrationTableSpec::new(&caltable),
                applicable_row_indices: Some(vec![0]),
                unavailable_row_indices: Vec::new(),
                applicable_selected_row_count: 1,
                summary: crate::execute::tests::empty_cal_summary(caltable),
                resolved_gainfields: Vec::new(),
                resolved_nearest_gainfields: Vec::new(),
                spw_mapping: Vec::new(),
                calibration_spectral_windows: Vec::new(),
                interp: ApplyInterpolationMode::Linear,
                calwt: false,
            }],
        };
        let mut scratch = ApplyPartitionScratch::from_system_memory(std::env::temp_dir()).unwrap();
        scratch.reserve_report(&plan).unwrap();
        scratch.resident_limit = scratch.charges.retained * 2 + 4096;
        let rows = plan.calibration_tables[0]
            .applicable_row_indices
            .as_mut()
            .unwrap();
        rows.extend(1..selected_row_count);
        plan.calibration_tables[0].applicable_selected_row_count = selected_row_count;
        assert!(scratch.reserve_report(&plan).is_err());

        plan.calibration_tables[0].applicable_row_indices = Some(vec![0]);
        plan.calibration_tables[0].applicable_selected_row_count = 1;
        let window = &mut plan.measurement_set_spectral_windows[0];
        window.num_chan = 8192;
        window.channel_frequencies_hz = (0..window.num_chan)
            .map(|channel| window.ref_frequency_hz + f64::from(channel) * 1e4)
            .collect();
        assert!(scratch.reserve_report(&plan).is_err());
    }
}
