// SPDX-License-Identifier: LGPL-3.0-or-later
//! `fixvis` - CASA UVW recalculation and phase shifting task.

use casa_contracts::CasaValue;
use casa_mstransform::{FixVisOptions, fix_vis};

use crate::{TaskFailure, TaskFrontEnd, TaskInvocation, TaskSuccess};

use super::contract::{
    MsWave2TaskResult, map_mt_err, ms_wave2_front_end, ms_wave2_success, wave2_cancel,
    wave2_param_text, wave2_string_list, wave2_task_history,
};

/// The front end of the `fixvis` binary.
pub fn fixvis_front_end()
-> TaskFrontEnd<impl Fn(&TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure>> {
    ms_wave2_front_end("fixvis", &["fixvis"], run)
}

pub(crate) fn run(task: &TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure> {
    let vis = task.input_path("vis")?;
    let output_ms = task
        .text("outputvis")?
        .filter(|s| !s.trim().is_empty())
        .map(|s| task.io_path(&s));
    let written = fix_vis(&FixVisOptions {
        input_ms: vis,
        output_ms,
        field: wave2_param_text(task, "field")?,
        refcode: task.text("refcode")?.unwrap_or_default(),
        reuse: task.flag("reuse")?,
        phasecenter: wave2_param_text(task, "phasecenter")?,
        distances: wave2_string_list(task, "distances")?,
        data_column: task.required_text("datacolumn")?,
        history: Some(wave2_task_history(task)),
        cancel: wave2_cancel(task),
    })
    .map_err(map_mt_err)?;
    ms_wave2_success(
        CasaValue::None,
        MsWave2TaskResult::Fixvis,
        serde_json::json!({ "outputvis": written.display().to_string() }),
    )
}
