// SPDX-License-Identifier: LGPL-3.0-or-later
//! `imreframe` - CASA spectral reference frame conversion task.

use std::sync::Arc;

use casa_contracts::{CasaValue, ParameterValue};
use casa_core::measures::MeasuresProvider;
use casa_imageanalysis::spectral::{ImreframeRequest, imreframe};
use casa_measures::{MeasuresRuntime, RuntimePolicy};

use crate::{TaskFailure, TaskFrontEnd, TaskInvocation, TaskSuccess};

use super::front_end::image_task_front_end;
use super::task_contract::ImageAnalysisTaskResult;
use super::task_parse::{image_outcome_success, optional_path_buf, replay_info_lines};

/// The front end of the `imreframe` binary.
pub fn imreframe_front_end()
-> TaskFrontEnd<impl Fn(&TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure>> {
    image_task_front_end("imreframe", &["imreframe"], run)
}

pub(crate) fn run(task: &TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure> {
    let imagename = task.input_path("imagename")?;
    let output_text = task.text("output")?.unwrap_or_default();
    let request = ImreframeRequest {
        imagename: imagename.clone(),
        output: optional_path_buf(task, "output")?.unwrap_or_default(),
        outframe: task.text("outframe")?.unwrap_or_default(),
        epoch: task.text("epoch")?.unwrap_or_default(),
        restfreq: task.text("restfreq")?.unwrap_or_default(),
    };
    let measures: Option<Arc<dyn MeasuresProvider>> =
        MeasuresRuntime::open_discovered(RuntimePolicy::default())
            .ok()
            .map(|rt| Arc::new(rt) as Arc<dyn MeasuresProvider>);
    let outcome =
        imreframe(&request, measures).map_err(|e| TaskFailure::execution(e.to_string()))?;
    let given_imagename = task
        .session()
        .given("imagename")
        .and_then(|v| match v {
            ParameterValue::String(s) => Some(s.as_str()),
            _ => None,
        })
        .unwrap_or_else(|| imagename.to_str().unwrap_or(""));
    let call_msg = format!(
        "imreframe( imagename='{}', output='{}', outframe='{}', epoch='{}', restfreq='{}' )",
        given_imagename, output_text, request.outframe, request.epoch, request.restfreq
    );
    let success = image_outcome_success(
        CasaValue::None,
        ImageAnalysisTaskResult::Imreframe,
        serde_json::json!({
            "output": outcome.output,
            "frame": outcome.frame,
            "regridded": outcome.regridded,
        }),
    )?;
    Ok(replay_info_lines(
        success,
        "imreframe",
        &[call_msg],
        task.default_stderr_logs(),
    ))
}
