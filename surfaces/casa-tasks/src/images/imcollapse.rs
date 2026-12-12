// SPDX-License-Identifier: LGPL-3.0-or-later
//! `imcollapse` - CASA image axis reduction task.

use casa_contracts::{CasaValue, ParameterValue};
use casa_imageanalysis::spatial::{ImcollapseAxes, ImcollapseRequest, imcollapse};

use crate::{TaskFailure, TaskFrontEnd, TaskInvocation, TaskSuccess};

use super::front_end::image_task_front_end;
use super::task_contract::ImageAnalysisTaskResult;
use super::task_parse::{image_outcome_success, optional_io_path, parse_task_region};

/// The front end of the `imcollapse` binary.
pub fn imcollapse_front_end()
-> TaskFrontEnd<impl Fn(&TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure>> {
    image_task_front_end("imcollapse", &["imcollapse"], run)
}

pub(crate) fn run(task: &TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure> {
    let outfile = optional_io_path(task, "outfile")?;
    let request = ImcollapseRequest {
        imagename: task.input_path("imagename")?,
        function: task.required_text("function")?,
        axes: parse_axes(task)?,
        outfile: outfile.clone(),
        region: parse_task_region(task, "region")?,
        box_selection: task.text("box")?.unwrap_or_default(),
        chans: task.text("chans")?.unwrap_or_default(),
        stokes: task.text("stokes")?.unwrap_or_default(),
        mask: task.text("mask")?.unwrap_or_default(),
        overwrite: task.flag("overwrite")?,
        stretch: task.flag("stretch")?,
        wantreturn: true,
    };
    imcollapse(&request).map_err(|e| TaskFailure::execution(e.to_string()))?;
    image_outcome_success(
        CasaValue::None,
        ImageAnalysisTaskResult::Imcollapse,
        serde_json::json!({ "outfile": outfile }),
    )
}

fn parse_axes(task: &TaskInvocation<'_>) -> Result<ImcollapseAxes, TaskFailure> {
    match task.value("axes") {
        None => Ok(ImcollapseAxes::Missing),
        Some(ParameterValue::Integer(n)) => Ok(ImcollapseAxes::Numbers(vec![*n])),
        Some(ParameterValue::String(s)) => {
            if s.trim().is_empty() {
                Ok(ImcollapseAxes::Missing)
            } else {
                Ok(ImcollapseAxes::Names(vec![s.clone()]))
            }
        }
        Some(ParameterValue::EmptyArray { .. }) => Ok(ImcollapseAxes::Missing),
        Some(ParameterValue::Array(items)) if items.is_empty() => Ok(ImcollapseAxes::Missing),
        Some(ParameterValue::Array(items)) => {
            if let Some(nums) = items
                .iter()
                .map(|i| match i {
                    ParameterValue::Integer(v) => Some(*v),
                    _ => None,
                })
                .collect::<Option<Vec<_>>>()
            {
                Ok(ImcollapseAxes::Numbers(nums))
            } else if let Some(names) = items
                .iter()
                .map(|i| match i {
                    ParameterValue::String(s) => Some(s.clone()),
                    _ => None,
                })
                .collect::<Option<Vec<_>>>()
            {
                Ok(ImcollapseAxes::Names(names))
            } else {
                Err(TaskFailure::execution("unsupported axes element type"))
            }
        }
        Some(ParameterValue::NumpyScalar { value, .. })
        | Some(ParameterValue::ScalarArray(value)) => match value.as_ref() {
            ParameterValue::Integer(n) => Ok(ImcollapseAxes::Numbers(vec![*n])),
            ParameterValue::String(s) if !s.trim().is_empty() => {
                Ok(ImcollapseAxes::Names(vec![s.clone()]))
            }
            _ => Ok(ImcollapseAxes::Missing),
        },
        Some(_) => Err(TaskFailure::execution("unsupported axes parameter")),
    }
}
