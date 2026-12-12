// SPDX-License-Identifier: LGPL-3.0-or-later
//! `imfit` - CASA 2D Gaussian sky-component fitting task.

use casa_contracts::{CasaValue, ParameterValue, casacore_value_to_casa};
use casa_core::Value;
use casa_core::quanta::Quantity;
use casa_imageanalysis::spatial::{ImfitQuantity, ImfitRequest, imfit};

use crate::{TaskFailure, TaskFrontEnd, TaskInvocation, TaskSuccess};

use super::front_end::image_task_front_end;
use super::task_contract::ImageAnalysisTaskResult;
use super::task_parse::{
    float_list, image_outcome_success, optional_io_path, parse_chans_selection, parse_task_region,
    value_as_quantity_string,
};

/// The front end of the `imfit` binary.
pub fn imfit_front_end()
-> TaskFrontEnd<impl Fn(&TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure>> {
    image_task_front_end("imfit", &["imfit"], run)
}

pub(crate) fn run(task: &TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure> {
    let request = ImfitRequest {
        imagename: task.input_path("imagename")?,
        box_selection: task.text("box")?.unwrap_or_default(),
        region: parse_task_region(task, "region")?,
        chans: parse_chans_selection(task, "chans")?,
        stokes: task.text("stokes")?.unwrap_or_default(),
        mask: task.text("mask")?.unwrap_or_default(),
        includepix: float_list(task, "includepix")?,
        excludepix: float_list(task, "excludepix")?,
        residual: optional_io_path(task, "residual")?,
        model: optional_io_path(task, "model")?,
        estimates: optional_io_path(task, "estimates")?,
        logfile: optional_io_path(task, "logfile")?,
        append: task.flag("append")?,
        newestimates: optional_io_path(task, "newestimates")?,
        complist: optional_io_path(task, "complist")?,
        overwrite: task.flag("overwrite")?,
        dooff: task.flag("dooff")?,
        offset: task.number("offset")?,
        fixoffset: task.flag("fixoffset")?,
        stretch: task.flag("stretch")?,
        rms: parse_imfit_quantity(task, "rms")?,
        noise_fwhm: parse_imfit_quantity(task, "noisefwhm")?,
        summary: optional_io_path(task, "summary")?,
    };
    let record = imfit(&request).map_err(|e| TaskFailure::execution(e.to_string()))?;
    let converged = record.get("converged").is_some();
    let value: CasaValue = casacore_value_to_casa(&Value::Record(record))
        .map_err(|e| TaskFailure::execution(e.to_string()))?;
    image_outcome_success(
        value,
        ImageAnalysisTaskResult::Imfit,
        serde_json::json!({ "converged_present": converged }),
    )
}

fn parse_imfit_quantity(
    task: &TaskInvocation<'_>,
    key: &str,
) -> Result<ImfitQuantity, TaskFailure> {
    match task.value(key) {
        None => Ok(ImfitQuantity::None),
        Some(ParameterValue::Float(v)) => Ok(ImfitQuantity::Numeric(*v)),
        Some(ParameterValue::Integer(v)) => Ok(ImfitQuantity::Numeric(*v as f64)),
        Some(ParameterValue::Array(items)) if items.is_empty() => Ok(ImfitQuantity::None),
        Some(ParameterValue::EmptyArray { .. }) => Ok(ImfitQuantity::None),
        Some(ParameterValue::String(s)) if s.trim().is_empty() => Ok(ImfitQuantity::None),
        Some(_) => {
            let text = value_as_quantity_string(task, key)?;
            if text.trim().is_empty() {
                Ok(ImfitQuantity::None)
            } else if let Ok(v) = text.trim().parse::<f64>() {
                Ok(ImfitQuantity::Numeric(v))
            } else {
                let q = Quantity::read(text.trim())
                    .map_err(|e| TaskFailure::validation(e.to_string()).at(key))?;
                Ok(ImfitQuantity::Quantity(q))
            }
        }
    }
}
