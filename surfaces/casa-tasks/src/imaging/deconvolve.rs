// SPDX-License-Identifier: LGPL-3.0-or-later

//! `casars-imager` task adapter for CASA's standalone `deconvolve` task (#2698).

use std::path::PathBuf;
use std::time::Instant;

use casa_contracts::ParameterValue;
use casa_imaging::{DeconvolveRequest, execute_deconvolve};
use serde_json::Value;

use crate::{TaskFailure, TaskInvocation, TaskSuccess};

use super::casa_return::deconvolve_record;
use super::{ImagerRunTaskResult, ImagingExecutionOptions, ImagingParameters, history};

pub(super) fn run_task_with_options(
    task: &TaskInvocation<'_>,
    options: &ImagingExecutionOptions,
) -> Result<TaskSuccess, TaskFailure> {
    let raw = task.plain_values();
    let mut resolved = raw.clone();
    if task.native_options().is_some() {
        task.resolve_file_values(&mut resolved, &["imagename", "startmodel"]);
        if let Some(value) = resolved.get_mut("mask") {
            let rebase = |item: &mut Value| {
                if let Value::String(text) = item
                    && !text.is_empty()
                {
                    let path = task.io_path(text.as_str());
                    if path.exists() || !text.contains(['[', ',', ';']) {
                        *item = Value::String(path.to_string_lossy().into_owned());
                    }
                }
            };
            match value {
                Value::Array(items) => items.iter_mut().for_each(rebase),
                _ => rebase(value),
            }
        }
    }

    let request = DeconvolveRequest::from_parameters(&resolved)
        .map_err(|err| TaskFailure::validation(err.message).at(err.parameter))?;
    let context = super::build_run_context(&request.imaging, options, &raw)
        .map_err(TaskFailure::execution)?;
    let started = Instant::now();
    let outcome = execute_deconvolve(request.clone(), context).map_err(|error| {
        if options.cancel.is_cancelled() {
            TaskFailure::interrupted(format!("{error}; nothing was published"))
        } else {
            TaskFailure::execution(error.to_string())
        }
    })?;

    let mut values = raw.clone();
    values.insert(
        "threshold".to_string(),
        task.session()
            .given("threshold")
            .map_or(Value::from(0.0), ParameterValue::to_plain_json),
    );
    let record = deconvolve_record(
        &outcome,
        &request.imaging.imagename,
        request.imaging.mask_images.first().map(PathBuf::as_path),
        &values,
    );
    history::write_imaging_history("deconvolve", &request.imaging.imagename, task);

    let result = ImagerRunTaskResult::from_deconvolve(
        ImagingParameters(raw),
        &request.imaging.imagename,
        &outcome,
        started.elapsed(),
    );
    let text = format!(
        "Wrote CASA-compatible deconvolve products at prefix {} ({} reported minor iterations, {} actual components, stop={:?})\n",
        request.imaging.imagename.display(),
        result.run.minor_iterations,
        result.run.actual_minor_iterations,
        result.run.clean_stop_reason,
    );
    Ok(TaskSuccess::new(record, &result)?.with_text(text))
}
