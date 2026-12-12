// SPDX-License-Identifier: LGPL-3.0-or-later
//! `spxfit` - CASA spectral index and log-polynomial fitting task.

use std::path::PathBuf;

use casa_contracts::ParameterValue;
use casa_imageanalysis::spectral::{SpxDivisor, SpxfitRequest, spxfit};

use crate::{TaskFailure, TaskFrontEnd, TaskInvocation, TaskSuccess};

use super::front_end::image_task_front_end;
use super::specfit::parse_sigma;
use super::task_contract::ImageAnalysisTaskResult;
use super::task_parse::{
    float_list, image_outcome_success, optional_io_path, optional_record_to_casa,
    parse_task_region, value_as_quantity_string,
};

/// The front end of the `spxfit` binary.
pub fn spxfit_front_end()
-> TaskFrontEnd<impl Fn(&TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure>> {
    image_task_front_end("spxfit", &["spxfit"], run)
}

pub(crate) fn run(task: &TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure> {
    let imagenames: Vec<PathBuf> = task
        .paths("imagename")?
        .into_iter()
        .filter(|p| !p.as_os_str().is_empty())
        .map(|p| task.io_path(p))
        .collect();
    let wantreturn = task.flag("wantreturn")?;
    let request = SpxfitRequest {
        imagenames,
        box_selection: task.text("box")?.unwrap_or_default(),
        region: parse_task_region(task, "region")?,
        chans: task.text("chans")?.unwrap_or_default(),
        stokes: task.text("stokes")?.unwrap_or_default(),
        axis: task.integer("axis")?,
        mask: task.text("mask")?.unwrap_or_default(),
        minpts: task.integer("minpts")?,
        multifit: task.flag("multifit")?,
        spxtype: task.required_text("spxtype")?,
        spxest: float_list(task, "spxest")?,
        spxfix: bool_list(task, "spxfix")?,
        div: parse_div(task)?,
        spxsol: optional_io_path(task, "spxsol")?,
        spxerr: optional_io_path(task, "spxerr")?,
        model: optional_io_path(task, "model")?,
        residual: optional_io_path(task, "residual")?,
        wantreturn,
        stretch: task.flag("stretch")?,
        logresults: task.flag("logresults")?,
        logfile: optional_io_path(task, "logfile")?,
        append: task.flag("append")?,
        sigma: parse_sigma(task, "sigma")?,
        outsigma: optional_io_path(task, "outsigma")?,
    };
    let record = spxfit(&request).map_err(|e| TaskFailure::execution(e.to_string()))?;
    let present = record.is_some();
    let value = optional_record_to_casa(record)?;
    image_outcome_success(
        value,
        ImageAnalysisTaskResult::Spxfit,
        serde_json::json!({ "wantreturn": wantreturn, "returned": present }),
    )
}

fn bool_list(task: &TaskInvocation<'_>, key: &str) -> Result<Vec<bool>, TaskFailure> {
    let Some(value) = task.value(key) else {
        return Ok(Vec::new());
    };
    match value {
        ParameterValue::Array(items) => items
            .iter()
            .map(|item| match item {
                ParameterValue::Bool(b) => Ok(*b),
                _ => Err(TaskFailure::validation(format!("{key} must contain booleans")).at(key)),
            })
            .collect(),
        ParameterValue::EmptyArray { .. } => Ok(Vec::new()),
        ParameterValue::Bool(b) => Ok(vec![*b]),
        _ => Err(TaskFailure::validation(format!("{key} must be a list of booleans")).at(key)),
    }
}

fn parse_div(task: &TaskInvocation<'_>) -> Result<SpxDivisor, TaskFailure> {
    match task.value("div") {
        None => Ok(SpxDivisor::Automatic),
        Some(ParameterValue::Float(v)) => Ok(SpxDivisor::Number(*v)),
        Some(ParameterValue::Integer(v)) => Ok(SpxDivisor::Number(*v as f64)),
        Some(ParameterValue::EmptyArray { .. }) => Ok(SpxDivisor::Automatic),
        Some(ParameterValue::Array(items)) if items.is_empty() => Ok(SpxDivisor::Automatic),
        Some(ParameterValue::String(s)) if s.trim().is_empty() => Ok(SpxDivisor::Automatic),
        Some(_) => {
            let text = value_as_quantity_string(task, "div")?;
            if text.trim().is_empty() {
                Ok(SpxDivisor::Automatic)
            } else if let Ok(v) = text.trim().parse::<f64>() {
                Ok(SpxDivisor::Number(v))
            } else {
                Ok(SpxDivisor::Quantity(text))
            }
        }
    }
}
