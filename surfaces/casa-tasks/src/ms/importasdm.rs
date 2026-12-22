// SPDX-License-Identifier: LGPL-3.0-or-later
//! The public CASA ASDM task on the shared native MeasurementSet front end.

use std::{io::ErrorKind, path::PathBuf};

use super::task_contract::ImportAsdmTaskResult;
use crate::{TaskFailure, TaskInvocation, TaskSuccess};
use casa_contracts::CasaValue;
use casa_ms::{
    asdm_import::{ImportOptions, OutputFormat, import_asdm},
    observation_io::creation::default_memory_bytes,
};
use casa_observation::ObservationError;

pub(crate) fn run(task: &TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure> {
    let options = options(task)?;
    let report = import_asdm(&options).map_err(failure)?;
    let result = ImportAsdmTaskResult {
        vis: options.output,
        rows: report.rows,
        peak_payload_bytes: report.peak_payload_bytes,
        losses: report.losses.iter().map(ToString::to_string).collect(),
    };
    let mut success = TaskSuccess::new(CasaValue::None, &result)?.with_text(format!(
        "importasdm wrote {} acquisition rows to {}\n",
        result.rows,
        result.vis.display()
    ));
    for loss in &result.losses {
        success = success.with_output_line(format!("importasdm MSv4: {loss}"));
    }
    Ok(success)
}

fn options(task: &TaskInvocation<'_>) -> Result<ImportOptions, TaskFailure> {
    let input = task.input_path("asdm")?;
    if !input.is_dir() {
        return Err(TaskFailure::validation("asdm must name an archive directory").at("asdm"));
    }
    let format = match task.required_text("outformat")?.as_str() {
        "msv2" => OutputFormat::Msv2,
        "msv4" => OutputFormat::Msv4,
        _ => return Err(TaskFailure::validation("expected msv2 or msv4").at("outformat")),
    };
    let output = output_path(task, &input, &format)?;
    let process_flags = task.flag("process_flags")?;
    let apply_flags = task.flag("applyflags")? && process_flags;
    let process_syspower = task.flag("process_syspower")?;
    let flag_backup = task.flag("flagbackup")?;
    if flag_backup {
        return Err(TaskFailure::validation(
            "the eager ASDM profile requires flagbackup=False until #2841",
        )
        .at("flagbackup"));
    }
    if matches!(format, OutputFormat::Msv4) {
        for (refused, parameter, reason) in [
            (
                process_syspower,
                "process_syspower",
                "MSv4 ASDM import requires process_syspower=False",
            ),
            (
                process_flags && !apply_flags,
                "applyflags",
                "MSv4 has no online flag command table. Apply the commands or set process_flags=False.",
            ),
        ] {
            if refused {
                return Err(TaskFailure::validation(reason).at(parameter));
            }
        }
    }
    let flag_time_buffer_s = task.number("tbuff")?;
    if !flag_time_buffer_s.is_finite() || flag_time_buffer_s < 0.0 {
        return Err(
            TaskFailure::validation("expected a finite nonnegative time buffer").at("tbuff"),
        );
    }
    Ok(ImportOptions {
        input,
        output,
        format,
        scans: task.text("scans")?.unwrap_or_default(),
        process_flags,
        apply_flags,
        process_pointing: task.flag("process_pointing")?,
        process_caldevice: task.flag("process_caldevice")?,
        process_syspower,
        flag_backup,
        flag_time_buffer_s,
        memory_bytes: default_memory_bytes().map_err(failure)?,
    })
}

fn output_path(
    task: &TaskInvocation<'_>,
    input: &std::path::Path,
    format: &OutputFormat,
) -> Result<PathBuf, TaskFailure> {
    let mut paths = task.paths("vis")?;
    if paths.len() > 1 {
        return Err(TaskFailure::validation("importasdm writes one vis").at("vis"));
    }
    let output = paths.pop().unwrap_or_else(|| {
        let mut path = input.as_os_str().to_os_string();
        path.push(match format {
            OutputFormat::Msv2 => ".ms",
            OutputFormat::Msv4 => ".ps.zarr",
        });
        path.into()
    });
    match output.symlink_metadata() {
        Ok(_) => Err(TaskFailure::validation(format!(
            "output already exists: {}",
            output.display()
        ))
        .at("vis")),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(output),
        Err(error) => Err(TaskFailure::validation(format!(
            "cannot inspect output {}: {error}",
            output.display()
        ))
        .at("vis")),
    }
}

fn failure(error: ObservationError) -> TaskFailure {
    let message = error.to_string();
    match error {
        ObservationError::Unsupported { .. }
        | ObservationError::InvalidRequest { .. }
        | ObservationError::OverBudget { .. } => TaskFailure::validation(message),
        _ => TaskFailure::execution(message),
    }
}
