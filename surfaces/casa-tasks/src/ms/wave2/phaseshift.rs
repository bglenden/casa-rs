// SPDX-License-Identifier: LGPL-3.0-or-later
//! `phaseshift` - CASA visibility phase center shifting task.

use std::collections::{BTreeMap, btree_map::Entry};

use casa_contracts::{CasaValue, ParameterValue};
use casa_mstransform::{PhaseCenterTarget, PhaseShiftOptions, phase_shift};

use crate::{TaskFailure, TaskInvocation, TaskSuccess};

use super::contract::{
    MsWave2TaskResult, map_mt_err, ms_wave2_success, param_value_to_string, wave2_cancel,
    wave2_param_text, wave2_task_history,
};

pub(super) fn run(task: &TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure> {
    let vis = task.input_path("vis")?;
    let out_raw = task.text("outputvis")?.unwrap_or_default();
    let output_ms = if out_raw.is_empty() {
        Default::default()
    } else {
        task.io_path(&out_raw)
    };
    let phase_center = parse_phase_center(task.value("phasecenter"))?;
    let report = phase_shift(&PhaseShiftOptions {
        input_ms: vis,
        output_ms: output_ms.clone(),
        keep_mms: task.flag("keepmms")?,
        field: wave2_param_text(task, "field")?,
        spw: wave2_param_text(task, "spw")?,
        scan: wave2_param_text(task, "scan")?,
        intent: wave2_param_text(task, "intent")?,
        array: wave2_param_text(task, "array")?,
        observation: wave2_param_text(task, "observation")?,
        data_column: task.required_text("datacolumn")?,
        phase_center,
        history: Some(wave2_task_history(task)),
        cancel: wave2_cancel(task),
    })
    .map_err(map_mt_err)?;
    ms_wave2_success(
        CasaValue::None,
        MsWave2TaskResult::Phaseshift,
        serde_json::json!({
            "outputvis": report.output_ms.display().to_string(),
            "rows": report.row_count,
        }),
    )
}

fn parse_phase_center(value: Option<&ParameterValue>) -> Result<PhaseCenterTarget, TaskFailure> {
    let Some(val) = value else {
        return Ok(PhaseCenterTarget::Single(String::new()));
    };
    match val {
        ParameterValue::String(s) => Ok(PhaseCenterTarget::Single(s.clone())),
        ParameterValue::Table(map) => {
            let mut per_field = BTreeMap::new();
            for (k, v) in map {
                let fid = k.trim().parse::<i32>().map_err(|_| {
                    TaskFailure::execution(format!("Invalid field key {k:?} in phasecenter"))
                        .at("phasecenter")
                })?;
                let Entry::Vacant(entry) = per_field.entry(fid) else {
                    return Err(TaskFailure::execution(format!(
                        "Field {fid} is given multiple times"
                    ))
                    .at("phasecenter"));
                };
                let ParameterValue::String(center) = v else {
                    return Err(TaskFailure::execution(format!(
                        "For field {fid}, cannot interpret phasecenter value as a string"
                    ))
                    .at("phasecenter"));
                };
                entry.insert(center.clone());
            }
            Ok(PhaseCenterTarget::PerField(per_field))
        }
        other => Ok(PhaseCenterTarget::Single(param_value_to_string(
            "phasecenter",
            other,
        )?)),
    }
}
