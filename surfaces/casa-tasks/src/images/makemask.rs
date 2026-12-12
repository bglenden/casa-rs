// SPDX-License-Identifier: LGPL-3.0-or-later
//! `makemask` - CASA mask conversion, merging, and manipulation task.

use casa_contracts::{CasaValue, ParameterValue};
use casa_imageanalysis::masks::split_mask_target;
use casa_imageanalysis::{MakemaskFreqs, MakemaskRequest, makemask};

use crate::{TaskFailure, TaskFrontEnd, TaskInvocation, TaskSuccess};

use super::front_end::image_task_front_end;
use super::task_contract::ImageAnalysisTaskResult;
use super::task_parse::{image_outcome_success, int_list, replay_info_lines};

/// The front end of the `makemask` binary.
pub fn makemask_front_end()
-> TaskFrontEnd<impl Fn(&TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure>> {
    image_task_front_end("makemask", &["makemask"], run)
}

pub(crate) fn run(task: &TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure> {
    let inpimage = task
        .paths("inpimage")?
        .into_iter()
        .filter(|p| !p.as_os_str().is_empty())
        .map(|p| task.io_path(p))
        .collect();
    let inpmask = resolve_inpmask_list(task)?;
    let output = resolve_mask_target(task, &task.text("output")?.unwrap_or_default());
    let request = MakemaskRequest {
        mode: task.required_text("mode")?,
        inpimage,
        inpmask,
        output,
        overwrite: task.flag("overwrite")?,
        inpfreqs: parse_freqs(task, "inpfreqs")?,
        outfreqs: parse_freqs(task, "outfreqs")?,
    };
    let summary = makemask(&request).map_err(|e| TaskFailure::execution(e.to_string()))?;
    let json = serde_json::json!({
        "output": summary.output,
        "masks": summary.masks,
        "default_mask": summary.default_mask,
    });
    let success = image_outcome_success(CasaValue::None, ImageAnalysisTaskResult::Makemask, json)?;
    Ok(replay_info_lines(
        success,
        "makemask",
        &summary.logs,
        task.default_stderr_logs(),
    ))
}

fn resolve_inpmask_list(task: &TaskInvocation<'_>) -> Result<Vec<String>, TaskFailure> {
    let items = super::task_parse::string_or_scalar_list(task, "inpmask")?;
    Ok(items
        .into_iter()
        .map(|item| {
            let trimmed = item.trim();
            if trimmed.is_empty() || (trimmed.contains('[') && trimmed.contains(']')) {
                trimmed.to_owned()
            } else {
                resolve_mask_target(task, trimmed)
            }
        })
        .collect())
}

fn resolve_mask_target(task: &TaskInvocation<'_>, spec: &str) -> String {
    let trimmed = spec.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    let (parent, bmask) = split_mask_target(trimmed);
    if bmask.is_empty() {
        task.io_path(trimmed).to_string_lossy().into_owned()
    } else {
        format!("{}:{bmask}", task.io_path(parent).display())
    }
}

fn parse_freqs(task: &TaskInvocation<'_>, key: &str) -> Result<MakemaskFreqs, TaskFailure> {
    match task.value(key) {
        None => Ok(MakemaskFreqs::Empty),
        Some(ParameterValue::String(s)) => {
            let t = s.trim();
            if t.is_empty() {
                Ok(MakemaskFreqs::Empty)
            } else if !t.contains('~')
                && t.split(',')
                    .all(|part| part.trim().parse::<usize>().is_ok())
            {
                let channels = t
                    .split(',')
                    .map(|part| part.trim().parse::<usize>())
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(|e| TaskFailure::validation(e.to_string()).at(key))?;
                Ok(MakemaskFreqs::Channels(channels))
            } else {
                Ok(MakemaskFreqs::Range(t.to_owned()))
            }
        }
        Some(ParameterValue::EmptyArray { .. }) => Ok(MakemaskFreqs::Empty),
        Some(ParameterValue::Array(items)) if items.is_empty() => Ok(MakemaskFreqs::Empty),
        Some(_) => {
            let nums = int_list(task, key)?;
            let mut channels = Vec::with_capacity(nums.len());
            for n in nums {
                let u = usize::try_from(n).map_err(|_| {
                    TaskFailure::validation(format!("{key} channel index {n} must be non-negative"))
                        .at(key)
                })?;
                channels.push(u);
            }
            Ok(MakemaskFreqs::Channels(channels))
        }
    }
}
