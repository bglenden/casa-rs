// SPDX-License-Identifier: LGPL-3.0-or-later
//! `asdmsummary` - CASA ASDM dataset summary task.

use casa_contracts::CasaValue;
use casa_ms::asdm_import::asdm_summary;

use crate::{TaskFailure, TaskInvocation, TaskSuccess};

use super::contract::{MsWave2TaskResult, map_ms_err, ms_wave2_success};

pub(super) fn run(task: &TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure> {
    let asdm = task.input_path("asdm")?;
    let lines = asdm_summary(&asdm).map_err(|err| map_ms_err(err).at("asdm"))?;
    let nlines = lines.len();
    let success = ms_wave2_success(
        CasaValue::None,
        MsWave2TaskResult::Asdmsummary,
        serde_json::json!({ "asdm": asdm.display().to_string(), "lines": nlines }),
    )?;
    if lines.is_empty() {
        Ok(success)
    } else {
        Ok(success.with_output_line(lines.join("\n")))
    }
}
