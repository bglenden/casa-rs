// SPDX-License-Identifier: LGPL-3.0-or-later
//! `imcontsub` - CASA image polynomial continuum subtraction task.

use casa_contracts::CasaValue;
use casa_imageanalysis::spatial::{ImcontsubRequest, imcontsub};

use crate::{TaskFailure, TaskFrontEnd, TaskInvocation, TaskSuccess};

use super::front_end::image_task_front_end;
use super::task_contract::ImageAnalysisTaskResult;
use super::task_parse::{
    image_outcome_success, optional_io_path, parse_box_selection, parse_task_region,
};

/// The front end of the `imcontsub` binary.
pub fn imcontsub_front_end()
-> TaskFrontEnd<impl Fn(&TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure>> {
    image_task_front_end("imcontsub", &["imcontsub"], run)
}

pub(crate) fn run(task: &TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure> {
    let linefile = optional_io_path(task, "linefile")?;
    let contfile = optional_io_path(task, "contfile")?;
    let request = ImcontsubRequest {
        imagename: task.input_path("imagename")?,
        linefile: linefile.clone(),
        contfile: contfile.clone(),
        fitorder: task.integer("fitorder")?,
        region: parse_task_region(task, "region")?,
        box_selection: parse_box_selection(task, "box")?,
        chans: task.text("chans")?.unwrap_or_default(),
        stokes: task.text("stokes")?.unwrap_or_default(),
    };
    imcontsub(&request).map_err(|e| TaskFailure::execution(e.to_string()))?;
    image_outcome_success(
        CasaValue::None,
        ImageAnalysisTaskResult::Imcontsub,
        serde_json::json!({ "linefile": linefile, "contfile": contfile }),
    )
}
