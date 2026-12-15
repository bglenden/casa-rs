// SPDX-License-Identifier: LGPL-3.0-or-later
//! `specsmooth` - CASA 1D spectral smoothing and decimation task.

use casa_contracts::CasaValue;
use casa_imageanalysis::spectral::{SpecsmoothRequest, specsmooth};

use crate::{TaskFailure, TaskFrontEnd, TaskInvocation, TaskSuccess};

use super::front_end::image_task_front_end;
use super::task_contract::ImageAnalysisTaskResult;
use super::task_parse::{image_outcome_success, optional_io_path, parse_task_region};

/// The front end of the `specsmooth` binary.
pub fn specsmooth_front_end()
-> TaskFrontEnd<impl Fn(&TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure>> {
    image_task_front_end("specsmooth", &["specsmooth"], run)
}

pub(crate) fn run(task: &TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure> {
    let outfile = optional_io_path(task, "outfile")?;
    let request = SpecsmoothRequest {
        imagename: task.input_path("imagename")?,
        outfile: outfile.clone(),
        box_selection: task.text("box")?.unwrap_or_default(),
        chans: task.text("chans")?.unwrap_or_default(),
        stokes: task.text("stokes")?.unwrap_or_default(),
        region: parse_task_region(task, "region")?,
        mask: task.text("mask")?.unwrap_or_default(),
        overwrite: task.flag("overwrite")?,
        stretch: task.flag("stretch")?,
        axis: task.integer("axis")?,
        function: task.required_text("function")?,
        width: task.integer("width")?,
        dmethod: task.text("dmethod")?.unwrap_or_default(),
    };
    specsmooth(&request).map_err(|e| TaskFailure::execution(e.to_string()))?;
    image_outcome_success(
        CasaValue::None,
        ImageAnalysisTaskResult::Specsmooth,
        serde_json::json!({ "outfile": outfile }),
    )
}
