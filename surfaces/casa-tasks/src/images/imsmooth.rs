// SPDX-License-Identifier: LGPL-3.0-or-later
//! `imsmooth` - CASA 2D spatial image smoothing task.

use casa_contracts::{CasaValue, ParameterValue};
use casa_imageanalysis::spatial::{ImsmoothRequest, imsmooth};

use crate::{TaskFailure, TaskFrontEnd, TaskInvocation, TaskSuccess};

use super::front_end::{image_task_front_end, table_fields_to_record};
use super::task_contract::ImageAnalysisTaskResult;
use super::task_parse::{
    image_outcome_success, optional_io_path, parse_task_region, value_as_quantity_string,
};

/// The front end of the `imsmooth` binary.
pub fn imsmooth_front_end()
-> TaskFrontEnd<impl Fn(&TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure>> {
    image_task_front_end("imsmooth", &["imsmooth"], run)
}

pub(crate) fn run(task: &TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure> {
    let outfile = optional_io_path(task, "outfile")?;
    let beam = match task.value("beam") {
        Some(ParameterValue::Table(fields)) if !fields.is_empty() => {
            Some(table_fields_to_record(fields)?)
        }
        _ => None,
    };
    let request = ImsmoothRequest {
        imagename: task.input_path("imagename")?,
        kernel: task.required_text("kernel")?,
        major: value_as_quantity_string(task, "major")?,
        minor: value_as_quantity_string(task, "minor")?,
        pa: value_as_quantity_string(task, "pa")?,
        targetres: task.flag("targetres")?,
        kimage: optional_io_path(task, "kimage")?,
        scale: task.number("scale")?,
        region: parse_task_region(task, "region")?,
        box_selection: task.text("box")?.unwrap_or_default(),
        chans: task.text("chans")?.unwrap_or_default(),
        stokes: task.text("stokes")?.unwrap_or_default(),
        mask: task.text("mask")?.unwrap_or_default(),
        outfile: outfile.clone(),
        stretch: task.flag("stretch")?,
        overwrite: task.flag("overwrite")?,
        beam,
    };
    imsmooth(&request).map_err(|e| TaskFailure::execution(e.to_string()))?;
    image_outcome_success(
        CasaValue::None,
        ImageAnalysisTaskResult::Imsmooth,
        serde_json::json!({ "outfile": outfile }),
    )
}
