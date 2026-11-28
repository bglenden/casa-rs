// SPDX-License-Identifier: LGPL-3.0-or-later
//! The CASA task applies each referenced Multi-MS partition independently.

use std::path::{Path, PathBuf};

use crate::{ParameterSession, TaskFailure, TaskInvocation};
use casa_contracts::ParameterValue;
use casa_flagging::save_next_partition_flag_backup;
use casa_ms::MeasurementSet;
use casa_tables::{Table, TableInfo, table_cache_name};

use crate::calibration::managed_output::{ApplyMultiMsReport, ApplyPartitionReport};
use crate::calibration::{CalibrationTaskRequest, ExecuteApplyTaskRequest};
use casa_calibration::apply::ApplyExecutionReport;

mod cancellable;

pub(super) fn execute(
    task: &TaskInvocation<'_>,
    request: &ExecuteApplyTaskRequest,
) -> Result<Option<ApplyMultiMsReport>, TaskFailure> {
    let path = &request.measurement_set;
    if let Some(cancellation) = task.cancellation() {
        return cancellable::execute(task, request, cancellation);
    }
    let Some(parts) = partition_paths(path)? else {
        return Ok(None);
    };
    let backup = save_backup(request, &parts)?;
    let mut session = partition_session(task, backup.is_some())?;
    let mut partitions = Vec::with_capacity(parts.len());
    for path in parts {
        set_partition(&mut session, &path)?;
        let result = run_partition(&task.with_session(&session), &path);
        partitions.push(partition_report(path, result));
    }
    Ok(Some(ApplyMultiMsReport {
        measurement_set: path.clone(),
        flag_backup_version: backup,
        partitions,
    }))
}

fn save_backup(
    request: &ExecuteApplyTaskRequest,
    parts: &[PathBuf],
) -> Result<Option<String>, TaskFailure> {
    if request.flagbackup && request.apply_mode.writes_flags() {
        return save_next_partition_flag_backup(&request.measurement_set, parts, "applycal")
            .map(Some)
            .map_err(|error| TaskFailure::execution(error.to_string()));
    }
    Ok(None)
}

fn partition_session(
    task: &TaskInvocation<'_>,
    aggregate_backup: bool,
) -> Result<ParameterSession, TaskFailure> {
    let mut session = task.session().clone();
    let gain_paths = task
        .texts("gaintable")?
        .iter()
        .map(|path| {
            let path = if path.is_empty() {
                Path::new(".")
            } else {
                Path::new(path)
            };
            table_cache_name(path)
                .map(|absolute| ParameterValue::String(absolute.to_string_lossy().into_owned()))
                .map_err(|error| TaskFailure::execution(error.to_string()))
        })
        .collect::<Result<Vec<_>, _>>()?;
    session
        .set("gaintable", ParameterValue::Array(gain_paths))
        .map_err(|error| TaskFailure::execution(error.to_string()))?;
    if aggregate_backup {
        session
            .set("flagbackup", ParameterValue::Bool(false))
            .map_err(|error| TaskFailure::execution(error.to_string()))?;
    }
    Ok(session)
}

fn set_partition(session: &mut ParameterSession, path: &Path) -> Result<(), TaskFailure> {
    session
        .set(
            "vis",
            ParameterValue::String(path.to_string_lossy().into_owned()),
        )
        .map_err(|error| TaskFailure::execution(error.to_string()))
}

fn partition_report(
    path: PathBuf,
    result: Result<ApplyExecutionReport, String>,
) -> ApplyPartitionReport {
    if let Err(error) = &result {
        tracing::warn!(partition = %path.display(), %error, "applycal failed for Multi-MS partition");
    }
    ApplyPartitionReport {
        measurement_set: path,
        result,
    }
}

fn is_multi_ms(path: &Path) -> bool {
    std::fs::read_to_string(path.join("table.info"))
        .is_ok_and(|text| TableInfo::parse(&text).sub_type == "CONCATENATED")
}

fn read_partitions(path: &Path) -> Result<Vec<PathBuf>, TaskFailure> {
    Table::concatenated_source_paths(path)
        .map_err(|error| TaskFailure::execution(error.to_string()))?
        .ok_or_else(|| TaskFailure::execution("Multi-MS has no concatenation"))
}

pub(super) fn partition_paths(path: &Path) -> Result<Option<Vec<PathBuf>>, TaskFailure> {
    if !is_multi_ms(path) {
        return Ok(None);
    }
    let parts = read_partitions(path)?;
    // CASA opens the aggregate before dispatch, so a broken reference
    // fails before any partition receives changes.
    for part in &parts {
        MeasurementSet::open(part).map_err(|error| {
            TaskFailure::execution(format!(
                "open Multi-MS partition {}: {error}",
                part.display()
            ))
        })?;
    }
    Ok(Some(parts))
}

fn run_partition(task: &TaskInvocation<'_>, path: &Path) -> Result<ApplyExecutionReport, String> {
    let request = partition_request(task)?;
    let report = request.execute_apply().map_err(|error| error.to_string())?;
    super::history::record_applycal(task, path);
    Ok(report)
}

fn partition_request(task: &TaskInvocation<'_>) -> Result<ExecuteApplyTaskRequest, String> {
    let CalibrationTaskRequest::ExecuteApply(request) =
        super::casa_read::task_request(task).map_err(|failure| failure.message)?
    else {
        unreachable!("Multi-MS applycal uses an apply request");
    };
    Ok(request)
}
