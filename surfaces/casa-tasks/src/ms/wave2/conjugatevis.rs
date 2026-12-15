// SPDX-License-Identifier: LGPL-3.0-or-later
//! `conjugatevis` - CASA visibility conjugation task.

use casa_contracts::CasaValue;
use casa_mstransform::{ConjugateVisOptions, conjugate_vis};

use crate::{TaskFailure, TaskFrontEnd, TaskInvocation, TaskSuccess};

use super::contract::{
    MsWave2TaskResult, map_mt_err, ms_wave2_front_end, ms_wave2_success, wave2_i32_list,
    wave2_task_history,
};

/// The front end of the `conjugatevis` binary.
pub fn conjugatevis_front_end()
-> TaskFrontEnd<impl Fn(&TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure>> {
    ms_wave2_front_end("conjugatevis", &["conjugatevis"], run)
}

pub(crate) fn run(task: &TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure> {
    let vis = task.input_path("vis")?;
    let spw_list = wave2_i32_list(task, "spwlist")?;
    let output_ms = task
        .text("outputvis")?
        .filter(|s| !s.is_empty())
        .map(|s| task.io_path(&s));
    let overwrite = task.flag("overwrite")?;
    let report = conjugate_vis(&ConjugateVisOptions {
        input_ms: vis,
        spw_list,
        output_ms,
        overwrite,
        history: Some(wave2_task_history(task)),
    })
    .map_err(map_mt_err)?;
    ms_wave2_success(
        CasaValue::None,
        MsWave2TaskResult::Conjugatevis,
        serde_json::json!({
            "outputvis": report.output_ms.display().to_string(),
            "conjugated_columns": report.conjugated_columns,
            "conjugated_rows": report.conjugated_rows,
        }),
    )
}
