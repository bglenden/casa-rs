// SPDX-License-Identifier: LGPL-3.0-or-later
//! `imbaseline` - CASA spectral baseline fitting and subtraction task.

use casa_contracts::CasaValue;
use casa_imageanalysis::spectral::{ImbaselineRequest, imbaseline};

use crate::{TaskFailure, TaskFrontEnd, TaskInvocation, TaskSuccess};

use super::front_end::image_task_front_end;
use super::task_contract::ImageAnalysisTaskResult;
use super::task_parse::{
    image_outcome_success, int_list, optional_io_path, optional_path_buf, value_as_quantity_string,
};

/// The front end of the `imbaseline` binary.
pub fn imbaseline_front_end()
-> TaskFrontEnd<impl Fn(&TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure>> {
    image_task_front_end("imbaseline", &["imbaseline"], run)
}

pub(crate) fn run(task: &TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure> {
    let request = ImbaselineRequest {
        imagename: task.input_path("imagename")?,
        linefile: optional_path_buf(task, "linefile")?.unwrap_or_default(),
        output_cont: task.flag("output_cont")?,
        bloutput: optional_io_path(task, "bloutput")?,
        maskmode: task.required_text("maskmode")?,
        chans: task.text("chans")?.unwrap_or_default(),
        thresh: task.number("thresh")?,
        avg_limit: task.integer("avg_limit")?,
        minwidth: task.integer("minwidth")?,
        edge: int_list(task, "edge")?,
        blfunc: task.required_text("blfunc")?,
        order: task.integer("order")?,
        npiece: task.integer("npiece")?,
        applyfft: task.flag("applyfft")?,
        fftthresh: value_as_quantity_string(task, "fftthresh")?,
        addwn: int_list(task, "addwn")?,
        rejwn: int_list(task, "rejwn")?,
        blparam: optional_io_path(task, "blparam")?,
        clipniter: task.integer("clipniter")?,
        clipthresh: task.number("clipthresh")?,
        dirkernel: task.required_text("dirkernel")?,
        major: value_as_quantity_string(task, "major")?,
        minor: value_as_quantity_string(task, "minor")?,
        pa: value_as_quantity_string(task, "pa")?,
        kimage: optional_io_path(task, "kimage")?,
        scale: task.number("scale")?,
        spkernel: task.required_text("spkernel")?,
        kwidth: task.integer("kwidth")?,
    };
    let outcome = imbaseline(&request).map_err(|e| TaskFailure::execution(e.to_string()))?;
    image_outcome_success(
        CasaValue::None,
        ImageAnalysisTaskResult::Imbaseline,
        serde_json::json!({
            "linefile": outcome.linefile,
            "contfile": outcome.contfile,
            "bloutput": outcome.bloutput,
            "spectra": outcome.spectra,
            "fitted": outcome.fitted,
        }),
    )
}
