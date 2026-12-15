// SPDX-License-Identifier: LGPL-3.0-or-later
//! `imrebin` - CASA integer-factor image rebinning task.

use casa_contracts::CasaValue;
use casa_imageanalysis::spatial::{ImrebinRequest, imrebin};

use crate::{TaskFailure, TaskFrontEnd, TaskInvocation, TaskSuccess};

use super::front_end::image_task_front_end;
use super::task_contract::ImageAnalysisTaskResult;
use super::task_parse::{image_outcome_success, int_list, optional_io_path, parse_task_region};

/// The front end of the `imrebin` binary.
pub fn imrebin_front_end()
-> TaskFrontEnd<impl Fn(&TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure>> {
    image_task_front_end("imrebin", &["imrebin"], run)
}

pub(crate) fn run(task: &TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure> {
    let outfile = optional_io_path(task, "outfile")?;
    let request = ImrebinRequest {
        imagename: task.input_path("imagename")?,
        outfile: outfile.clone(),
        factor: int_list(task, "factor")?,
        region: parse_task_region(task, "region")?,
        box_selection: task.text("box")?.unwrap_or_default(),
        chans: task.text("chans")?.unwrap_or_default(),
        stokes: task.text("stokes")?.unwrap_or_default(),
        mask: task.text("mask")?.unwrap_or_default(),
        dropdeg: task.flag("dropdeg")?,
        overwrite: task.flag("overwrite")?,
        stretch: task.flag("stretch")?,
        crop: task.flag("crop")?,
    };
    imrebin(&request).map_err(|e| TaskFailure::execution(e.to_string()))?;
    image_outcome_success(
        CasaValue::None,
        ImageAnalysisTaskResult::Imrebin,
        serde_json::json!({ "outfile": outfile }),
    )
}
