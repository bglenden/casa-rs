// SPDX-License-Identifier: LGPL-3.0-or-later
//! `defintent` - CASA observing intent assignment task.

use casa_contracts::CasaValue;
use casa_ms::{DefintentMode, DefintentRequest, apply_defintent};

use crate::{TaskFailure, TaskFrontEnd, TaskInvocation, TaskSuccess};

use super::contract::{
    MsWave2TaskResult, map_ms_err, ms_wave2_front_end, ms_wave2_success, wave2_opt_selector,
};

/// The front end of the `defintent` binary.
pub fn defintent_front_end()
-> TaskFrontEnd<impl Fn(&TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure>> {
    ms_wave2_front_end("defintent", &["defintent"], run)
}

pub(crate) fn run(task: &TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure> {
    let vis = task.input_path("vis")?;
    let intent = task.text("intent")?.unwrap_or_default();
    if intent.is_empty() {
        tracing::warn!("you must specify an Intent");
        return ms_wave2_success(
            CasaValue::None,
            MsWave2TaskResult::Defintent,
            serde_json::json!({ "matched_rows": 0, "state_rows": 0 }),
        );
    }
    let output_raw = task.text("outputvis")?.unwrap_or_default();
    if output_raw.is_empty() {
        tracing::warn!("No outputvis has been specified, please enter an outputvis name");
        return ms_wave2_success(
            CasaValue::None,
            MsWave2TaskResult::Defintent,
            serde_json::json!({ "matched_rows": 0, "state_rows": 0 }),
        );
    }
    let outputvis = task.io_path(&output_raw);
    let mode_text = task.required_text("mode")?;
    let mode = match mode_text.trim().to_ascii_lowercase().as_str() {
        "set" => DefintentMode::Set,
        "append" => DefintentMode::Append,
        other => {
            return Err(TaskFailure::validation(format!("unallowed value {other}")).at("mode"));
        }
    };
    let report = apply_defintent(&DefintentRequest {
        vis,
        outputvis,
        intent,
        mode,
        scan: wave2_opt_selector(task, "scan")?,
        field: wave2_opt_selector(task, "field")?,
        obsid: wave2_opt_selector(task, "obsid")?,
    })
    .map_err(map_ms_err)?;
    ms_wave2_success(
        CasaValue::None,
        MsWave2TaskResult::Defintent,
        serde_json::json!({
            "matched_rows": report.matched_rows,
            "state_rows": report.state_rows,
        }),
    )
}
