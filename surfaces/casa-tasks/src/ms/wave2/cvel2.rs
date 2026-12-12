// SPDX-License-Identifier: LGPL-3.0-or-later
//! `cvel2` - CASA spectral MeasurementSet regridding task.

use casa_contracts::CasaValue;
use casa_mstransform::{Cvel2Options, cvel2};

use crate::{TaskFailure, TaskFrontEnd, TaskInvocation, TaskSuccess};

use super::contract::{
    MsWave2TaskResult, map_mt_err, ms_wave2_front_end, ms_wave2_success, wave2_cancel,
    wave2_param_text, wave2_task_history,
};

/// The front end of the `cvel2` binary.
pub fn cvel2_front_end()
-> TaskFrontEnd<impl Fn(&TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure>> {
    ms_wave2_front_end("cvel2", &["cvel2"], run)
}

pub(crate) fn run(task: &TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure> {
    let vis = task.input_path("vis")?;
    let out_raw = task.text("outputvis")?.unwrap_or_default();
    let output_ms = if out_raw.is_empty() {
        Default::default()
    } else {
        task.io_path(&out_raw)
    };
    let report = cvel2(&Cvel2Options {
        input_ms: vis,
        output_ms,
        keep_mms: task.flag("keepmms")?,
        pass_all: task.flag("passall")?,
        field: wave2_param_text(task, "field")?,
        spw: wave2_param_text(task, "spw")?,
        scan: wave2_param_text(task, "scan")?,
        antenna: wave2_param_text(task, "antenna")?,
        correlation: wave2_param_text(task, "correlation")?,
        timerange: wave2_param_text(task, "timerange")?,
        intent: wave2_param_text(task, "intent")?,
        array: wave2_param_text(task, "array")?,
        uvrange: wave2_param_text(task, "uvrange")?,
        observation: wave2_param_text(task, "observation")?,
        feed: wave2_param_text(task, "feed")?,
        data_column: task.required_text("datacolumn")?,
        mode: task.required_text("mode")?,
        nchan: task.integer("nchan")?,
        start: wave2_param_text(task, "start")?,
        width: wave2_param_text(task, "width")?,
        interpolation: task.required_text("interpolation")?,
        phasecenter: wave2_param_text(task, "phasecenter")?,
        restfreq: task.text("restfreq")?.unwrap_or_default(),
        outframe: task.text("outframe")?.unwrap_or_default(),
        veltype: task.required_text("veltype")?,
        hanning: task.flag("hanning")?,
        history: Some(wave2_task_history(task)),
        cancel: wave2_cancel(task),
    })
    .map_err(map_mt_err)?;
    ms_wave2_success(
        CasaValue::None,
        MsWave2TaskResult::Cvel2,
        serde_json::json!({
            "outputvis": report.output_ms.display().to_string(),
            "rows": report.row_count,
        }),
    )
}
