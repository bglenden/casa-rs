// SPDX-License-Identifier: LGPL-3.0-or-later
//! `specflux` - CASA spectral flux density and profile reporting task.

use casa_contracts::CasaValue;
use casa_imageanalysis::spectral::{SpecfluxRequest, specflux};

use crate::{TaskFailure, TaskFrontEnd, TaskInvocation, TaskSuccess};

use super::front_end::image_task_front_end;
use super::task_contract::ImageAnalysisTaskResult;
use super::task_parse::{
    image_outcome_success, optional_io_path, parse_task_region, replay_info_lines,
    value_as_quantity_string,
};

/// The front end of the `specflux` binary.
pub fn specflux_front_end()
-> TaskFrontEnd<impl Fn(&TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure>> {
    image_task_front_end("specflux", &["specflux"], run)
}

pub(crate) fn run(task: &TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure> {
    let request = SpecfluxRequest {
        imagename: task.input_path("imagename")?,
        region: parse_task_region(task, "region")?,
        box_selection: task.text("box")?.unwrap_or_default(),
        chans: task.text("chans")?.unwrap_or_default(),
        stokes: task.text("stokes")?.unwrap_or_default(),
        mask: task.text("mask")?.unwrap_or_default(),
        stretch: task.flag("stretch")?,
        function: task.required_text("function")?,
        unit: task.required_text("unit")?,
        major: value_as_quantity_string(task, "major")?,
        minor: value_as_quantity_string(task, "minor")?,
        logfile: optional_io_path(task, "logfile")?,
        overwrite: task.flag("overwrite")?,
    };
    let outcome = specflux(&request).map_err(|e| TaskFailure::execution(e.to_string()))?;
    let json = serde_json::json!({
        "total_flux": outcome.total_flux,
        "report": outcome.report,
    });
    let success = image_outcome_success(CasaValue::None, ImageAnalysisTaskResult::Specflux, json)?;
    Ok(replay_info_lines(
        success,
        "specflux",
        &outcome.warnings,
        task.default_stderr_logs(),
    ))
}
