// SPDX-License-Identifier: LGPL-3.0-or-later
//! `imhistory` - CASA image history inspection and appending task.

use casa_contracts::CasaValue;
use casa_imageanalysis::{ImhistoryOutcome, ImhistoryRequest, imhistory};

use crate::{TaskFailure, TaskFrontEnd, TaskInvocation, TaskSuccess};

use super::front_end::image_task_front_end;
use super::task_contract::ImageAnalysisTaskResult;
use super::task_parse::{image_outcome_success, replay_info_lines, string_or_scalar_list};

/// The front end of the `imhistory` binary.
pub fn imhistory_front_end()
-> TaskFrontEnd<impl Fn(&TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure>> {
    image_task_front_end("imhistory", &["imhistory"], run)
}

pub(crate) fn run(task: &TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure> {
    let origin = task
        .text("origin")?
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "imhistory".to_owned());
    let request = ImhistoryRequest {
        imagename: task.input_path("imagename")?,
        mode: task.required_text("mode")?,
        verbose: task.flag("verbose")?,
        origin,
        messages: string_or_scalar_list(task, "message")?,
    };
    let outcome = imhistory(&request).map_err(|e| TaskFailure::execution(e.to_string()))?;
    match outcome {
        ImhistoryOutcome::Listed { messages, logs } => {
            let value = CasaValue::List {
                items: messages.iter().cloned().map(CasaValue::string).collect(),
            };
            let json = serde_json::json!({ "mode": "list", "count": messages.len() });
            let success = image_outcome_success(value, ImageAnalysisTaskResult::Imhistory, json)?;
            Ok(replay_info_lines(
                success,
                "ImageHistory",
                &logs,
                task.default_stderr_logs(),
            ))
        }
        ImhistoryOutcome::Appended { ok, logs } => {
            let json = serde_json::json!({ "mode": "append", "ok": ok });
            let success = image_outcome_success(
                CasaValue::Bool { value: ok },
                ImageAnalysisTaskResult::Imhistory,
                json,
            )?;
            Ok(replay_info_lines(
                success,
                "imhistory",
                &logs,
                task.default_stderr_logs(),
            ))
        }
    }
}
