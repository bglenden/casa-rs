// SPDX-License-Identifier: LGPL-3.0-or-later
//! `imdev` - CASA local image statistics / deviation map task.

use casa_contracts::{CasaValue, ParameterValue};
use casa_imageanalysis::spatial::{ImdevAnchor, ImdevLength, ImdevRequest, imdev};

use crate::{TaskFailure, TaskFrontEnd, TaskInvocation, TaskSuccess};

use super::front_end::image_task_front_end;
use super::task_contract::ImageAnalysisTaskResult;
use super::task_parse::{
    image_outcome_success, int_list, optional_io_path, parse_task_region, value_as_quantity_string,
};

/// The front end of the `imdev` binary.
pub fn imdev_front_end()
-> TaskFrontEnd<impl Fn(&TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure>> {
    image_task_front_end("imdev", &["imdev"], run)
}

pub(crate) fn run(task: &TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure> {
    let outfile = optional_io_path(task, "outfile")?;
    let request = ImdevRequest {
        imagename: task.input_path("imagename")?,
        outfile: outfile.clone(),
        region: parse_task_region(task, "region")?,
        box_selection: task.text("box")?.unwrap_or_default(),
        chans: task.text("chans")?.unwrap_or_default(),
        stokes: task.text("stokes")?.unwrap_or_default(),
        mask: task.text("mask")?.unwrap_or_default(),
        overwrite: task.flag("overwrite")?,
        stretch: task.flag("stretch")?,
        grid: int_list(task, "grid")?,
        anchor: parse_anchor(task)?,
        xlength: parse_length(task, "xlength")?,
        ylength: parse_length(task, "ylength")?,
        interp: task.required_text("interp")?,
        stattype: task.required_text("stattype")?,
        statalg: task.required_text("statalg")?,
        zscore: task.number("zscore")?,
        maxiter: task.integer("maxiter")?,
    };
    imdev(&request).map_err(|e| TaskFailure::execution(e.to_string()))?;
    image_outcome_success(
        CasaValue::None,
        ImageAnalysisTaskResult::Imdev,
        serde_json::json!({ "outfile": outfile }),
    )
}

fn parse_anchor(task: &TaskInvocation<'_>) -> Result<ImdevAnchor, TaskFailure> {
    match task.value("anchor") {
        None => Ok(ImdevAnchor::Reference),
        Some(ParameterValue::String(s)) if s.trim().is_empty() || s.trim() == "ref" => {
            Ok(ImdevAnchor::Reference)
        }
        Some(ParameterValue::String(s)) => {
            Err(TaskFailure::execution(format!("Unsupported value for anchor: {s}")).at("anchor"))
        }
        Some(ParameterValue::EmptyArray { .. }) => Ok(ImdevAnchor::Reference),
        Some(ParameterValue::Array(items)) if items.is_empty() => Ok(ImdevAnchor::Reference),
        Some(_) => {
            let coords = int_list(task, "anchor")?;
            let [x, y] = <[i64; 2]>::try_from(coords.as_slice()).map_err(|_| {
                TaskFailure::validation("anchor must have exactly two integer values").at("anchor")
            })?;
            Ok(ImdevAnchor::Pixel([x, y]))
        }
    }
}

fn parse_length(task: &TaskInvocation<'_>, key: &str) -> Result<ImdevLength, TaskFailure> {
    match task.value(key) {
        None => Ok(ImdevLength::Empty),
        Some(ParameterValue::Integer(px)) => Ok(ImdevLength::Pixels(*px)),
        Some(ParameterValue::EmptyArray { .. }) => Ok(ImdevLength::Empty),
        Some(ParameterValue::Array(items)) if items.is_empty() => Ok(ImdevLength::Empty),
        Some(ParameterValue::String(s)) if s.trim().is_empty() => Ok(ImdevLength::Empty),
        Some(_) => {
            let text = value_as_quantity_string(task, key)?;
            if text.trim().is_empty() {
                Ok(ImdevLength::Empty)
            } else {
                Ok(ImdevLength::Quantity(text))
            }
        }
    }
}
