// SPDX-License-Identifier: LGPL-3.0-or-later
//! `fixplanets` - CASA moving-target direction and UVW recalculation task.

use casa_contracts::CasaValue;
use casa_ms::{FixplanetsError, FixplanetsRequest, apply_fixplanets};
use casa_mstransform::append_task_history;

use crate::{TaskFailure, TaskFrontEnd, TaskInvocation, TaskSuccess};

use super::contract::{
    MsWave2TaskResult, ms_wave2_front_end, ms_wave2_success, wave2_param_text, wave2_task_history,
};

/// The front end of the `fixplanets` binary.
pub fn fixplanets_front_end()
-> TaskFrontEnd<impl Fn(&TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure>> {
    ms_wave2_front_end("fixplanets", &["fixplanets"], run)
}

pub(crate) fn run(task: &TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure> {
    let vis = task.input_path("vis")?;
    let field = wave2_param_text(task, "field")?;
    let fixuvw = task.flag("fixuvw")?;
    let direction_raw = wave2_param_text(task, "direction")?;
    let direction = resolve_direction_path(task, &direction_raw);
    let refant = wave2_param_text(task, "refant")?;
    let reftime = task.required_text("reftime")?;

    let report = apply_fixplanets(&FixplanetsRequest {
        vis: vis.clone(),
        field,
        fixuvw,
        direction,
        refant,
        reftime,
    })
    .map_err(|err| match err {
        FixplanetsError::InvalidTime(msg) => TaskFailure::execution(format!("InvalidTime: {msg}")),
        FixplanetsError::InvalidInput(msg) => TaskFailure::execution(msg),
        FixplanetsError::Ms(ms_err) => TaskFailure::execution(ms_err.to_string()),
    })?;
    for warning in &report.warnings {
        tracing::warn!("{warning}");
    }
    let history = wave2_task_history(task);
    if let Err(err) = append_task_history(&vis, &history) {
        tracing::warn!("*** Error '{err}' updating HISTORY");
    }
    ms_wave2_success(
        CasaValue::None,
        MsWave2TaskResult::Fixplanets,
        serde_json::json!({
            "updated_fields": report.updated_fields,
            "uvw_rows_updated": report.uvw_rows_updated,
        }),
    )
}

fn resolve_direction_path(task: &TaskInvocation<'_>, raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.contains(' ') {
        return trimmed.to_string();
    }
    let resolved = task.io_path(trimmed);
    if resolved.exists() {
        resolved.to_string_lossy().into_owned()
    } else {
        trimmed.to_string()
    }
}
