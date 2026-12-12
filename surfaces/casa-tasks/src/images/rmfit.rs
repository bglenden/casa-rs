// SPDX-License-Identifier: LGPL-3.0-or-later
//! `rmfit` - CASA Rotation Measure fitting task.

use std::path::PathBuf;

use casa_contracts::CasaValue;
use casa_imageanalysis::{RmfitRequest, rmfit};

use crate::{TaskFailure, TaskFrontEnd, TaskInvocation, TaskSuccess};

use super::front_end::image_task_front_end;
use super::task_contract::ImageAnalysisTaskResult;
use super::task_parse::{image_outcome_success, optional_path_buf};

/// The front end of the `rmfit` binary.
pub fn rmfit_front_end()
-> TaskFrontEnd<impl Fn(&TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure>> {
    image_task_front_end("rmfit", &["rmfit"], run)
}

pub(crate) fn run(task: &TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure> {
    let imagename: Vec<PathBuf> = task
        .paths("imagename")?
        .into_iter()
        .filter(|p| !p.as_os_str().is_empty())
        .map(|p| task.io_path(p))
        .collect();
    let request = RmfitRequest {
        imagename,
        rm: optional_path_buf(task, "rm")?,
        rmerr: optional_path_buf(task, "rmerr")?,
        pa0: optional_path_buf(task, "pa0")?,
        pa0err: optional_path_buf(task, "pa0err")?,
        nturns: optional_path_buf(task, "nturns")?,
        chisq: optional_path_buf(task, "chisq")?,
        sigma: task.number("sigma")?,
        rmfg: task.number("rmfg")?,
        rmmax: task.number("rmmax")?,
        maxpaerr: task.number("maxpaerr")?,
    };
    let summary = rmfit(&request).map_err(|e| TaskFailure::execution(e.to_string()))?;
    image_outcome_success(
        CasaValue::None,
        ImageAnalysisTaskResult::Rmfit,
        serde_json::json!({ "outputs": summary.outputs }),
    )
}
