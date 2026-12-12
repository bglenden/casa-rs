// SPDX-License-Identifier: LGPL-3.0-or-later
//! Double-circle single-dish gain task adapter.

use std::path::Path;

use crate::{TaskFailure, TaskInvocation, TaskSuccess};
use casa_calibration::apply::SolvePriorApply;
use casa_calibration::sd_solver::gain::{Controls, GainGenerateError, generate};
use casa_calibration::sd_solver::lock_solve_output;
use casa_calibration::solve::resolve_casa_calibration_selection;
use casa_calibration::{
    apply::{ApplyMode, ApplyPlanRequest, plan_apply},
    output::CalibrationOutputMode,
    solve::GainSolveMode,
};
use casa_contracts::CasaValue;
use casa_ms::{MeasurementSet, MsSelection};

use super::{gain_options, selector};

pub(crate) fn run(task: &TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure> {
    let outfile = task.file_text("outfile")?.unwrap_or_default();
    let overwrite = task.flag("overwrite")?;
    if outfile.is_empty() {
        return Err(TaskFailure::validation("outfile is empty.").at("outfile"));
    }
    let output = Path::new(&outfile);
    if output.exists() && !overwrite {
        return Err(TaskFailure::execution(format!("{outfile} exists.")).at("outfile"));
    }
    let infile = task.input_path("infile")?;
    let selection = MsSelection {
        selectdata: true,
        antenna: selector(task, "antenna")?.map(|antenna| format!("{antenna}&&&")),
        field: selector(task, "field")?,
        spw: selector(task, "spw")?,
        scan: selector(task, "scan")?,
        intent: selector(task, "intent")?,
        ..MsSelection::default()
    };
    let controls = Controls {
        radius: gain_options::radius(task)?,
        smooth: task.flag("smooth")?,
        solve_mode: GainSolveMode::AmplitudePhase,
        correlation_dependent_flags: false,
    };
    if casa_calibration::paths::overlap(&infile, output)
        .map_err(|error| TaskFailure::execution(error.to_string()))?
    {
        return Err(TaskFailure::execution(
            "The MeasurementSet and output calibration table overlap.",
        )
        .at("outfile"));
    }
    let mode = if overwrite {
        CalibrationOutputMode::Replace
    } else {
        CalibrationOutputMode::Create
    };
    let _output_locks = lock_solve_output(output, mode)
        .map_err(|error| TaskFailure::execution(error.to_string()).at("outfile"))?;
    if casa_ms::observation_io::is_msv4_store(&infile) {
        #[cfg(unix)]
        if selection.antenna.is_none()
            && selection.field.is_none()
            && selection.spw.is_none()
            && selection.scan.is_none()
            && selection.intent.is_none()
            && gain_options::priors(task)?.is_empty()
        {
            use casa_calibration::sd_solver::gain::{ObservationGainError, generate_msv4};
            let count = generate_msv4(&infile, output, mode, controls).map_err(|error|match error {
                ObservationGainError::Input(reason) => TaskFailure::validation(format!(
                    "unsupported: MSv4 double-circle gain needs a scalar fixed-field scan with pointing. Use MSv2 for other inputs (#2600). {reason}"
                )).at("infile"),
                ObservationGainError::Output(reason)=>TaskFailure::execution(reason).at("outfile"),
            })?;
            return TaskSuccess::new(
                CasaValue::None,
                &serde_json::json!({"caltable":outfile,"row_count":count}),
            );
        }
        return Err(crate::calibration::cli::refuse_msv4(
            "infile",
            "Selections and prior tables require MSv2 for sdgaincal (#2600)",
        ));
    }
    let ms = MeasurementSet::open(&infile)
        .map_err(|error| TaskFailure::execution(error.to_string()).at("infile"))?;
    let selected = resolve_casa_calibration_selection(&ms, &selection).map_err(|error| {
        TaskFailure::execution(format!("Error in data selection specification: {error}"))
    })?;
    let tables = gain_options::priors(task)?;
    let priors = if tables.is_empty() {
        None
    } else {
        let plan = plan_apply(
            &ms,
            &ApplyPlanRequest {
                selection,
                apply_mode: ApplyMode::CalFlag,
                parang: false,
                calibration_tables: tables,
            },
        )
        .map_err(|_| gain_options::setapply_error("applytable"))?;
        Some(
            SolvePriorApply::single_dish(&ms, plan)
                .map_err(|_| gain_options::setapply_error("applytable"))?,
        )
    };
    let (count, _) = generate(
        &ms,
        &selected,
        priors.as_ref(),
        output,
        mode,
        controls,
        None,
    )
    .map_err(|error| match error {
        GainGenerateError::Spw(message) => TaskFailure::execution(message).at("spw"),
        GainGenerateError::Other(message) => TaskFailure::execution(message),
    })?;
    TaskSuccess::new(
        CasaValue::None,
        &serde_json::json!({"caltable": outfile, "row_count": count}),
    )
}
