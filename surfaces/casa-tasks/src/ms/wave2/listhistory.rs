// SPDX-License-Identifier: LGPL-3.0-or-later
//! `listhistory` - CASA MeasurementSet HISTORY listing task.

use casa_contracts::CasaValue;
use casa_ms::{MeasurementSet, ToolHistoryLogLevel, list_tool_history};

use crate::{TaskFailure, TaskFrontEnd, TaskInvocation, TaskSuccess};

use super::contract::{MsWave2TaskResult, map_ms_err, ms_wave2_front_end, ms_wave2_success};

/// The front end of the `listhistory` binary.
pub fn listhistory_front_end()
-> TaskFrontEnd<impl Fn(&TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure>> {
    ms_wave2_front_end("listhistory", &["listhistory"], run)
}

pub(crate) fn run(task: &TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure> {
    let vis = task.input_path("vis")?;
    let ms = MeasurementSet::open(&vis).map_err(|err| map_ms_err(err).at("vis"))?;
    let lines = list_tool_history(&ms, false).map_err(|err| map_ms_err(err).at("vis"))?;
    let mut output_lines = Vec::with_capacity(lines.len());
    for line in &lines {
        match line.level {
            ToolHistoryLogLevel::Debug => tracing::debug!("{}", line.message),
            ToolHistoryLogLevel::Info => output_lines.push(line.message.clone()),
            ToolHistoryLogLevel::Warning => {
                tracing::warn!("{}", line.message);
                output_lines.push(line.message.clone());
            }
            ToolHistoryLogLevel::Error => {
                tracing::error!("{}", line.message);
                output_lines.push(line.message.clone());
            }
        }
    }
    let success = ms_wave2_success(
        CasaValue::None,
        MsWave2TaskResult::Listhistory,
        serde_json::json!({
            "vis": vis.display().to_string(),
            "lines": output_lines.len(),
        }),
    )?;
    if output_lines.is_empty() {
        Ok(success)
    } else {
        Ok(success.with_output_line(output_lines.join("\n")))
    }
}
