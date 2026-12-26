// SPDX-License-Identifier: LGPL-3.0-or-later
//! `uvcontsub` - CASA UV-plane continuum subtraction task.

use casa_contracts::ParameterValue;
use casa_core::Value;
use casa_mstransform::{
    FieldFitRule, FieldFitSpec, FitSpec, SpwFitRule, UvContSubOptions, uvcontsub,
};

use crate::{TaskFailure, TaskInvocation, TaskSuccess};

use super::contract::{
    MsWave2TaskResult, casacore_to_casa_checked, map_mt_err, ms_wave2_success,
    param_value_to_string, wave2_cancel, wave2_param_text, wave2_task_history,
};

pub(super) fn run(task: &TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure> {
    let vis = task.input_path("vis")?;
    let out_raw = task.text("outputvis")?.unwrap_or_default();
    let output_ms = if out_raw.is_empty() {
        Default::default()
    } else {
        task.io_path(&out_raw)
    };
    let fit_spec = parse_fitspec(task.value("fitspec"))?;
    let fit_order_raw = task.integer("fitorder")?;
    let fit_order = usize::try_from(fit_order_raw)
        .map_err(|_| TaskFailure::validation("fitorder must be nonnegative").at("fitorder"))?;
    let options = UvContSubOptions {
        input_ms: vis,
        output_ms: output_ms.clone(),
        field: wave2_param_text(task, "field")?,
        spw: wave2_param_text(task, "spw")?,
        scan: wave2_param_text(task, "scan")?,
        intent: wave2_param_text(task, "intent")?,
        array: wave2_param_text(task, "array")?,
        observation: wave2_param_text(task, "observation")?,
        data_column: task.required_text("datacolumn")?,
        fit_spec,
        fit_method: task.required_text("fitmethod")?,
        fit_order,
        write_model: task.flag("writemodel")?,
        history: Some(wave2_task_history(task)),
        cancel: wave2_cancel(task),
    };
    let summary = uvcontsub(&options).map_err(map_mt_err)?;
    let value = casacore_to_casa_checked(&Value::Record(summary))?;
    ms_wave2_success(
        value,
        MsWave2TaskResult::Uvcontsub,
        serde_json::json!({ "outputvis": output_ms.display().to_string() }),
    )
}

fn parse_fitspec(value: Option<&ParameterValue>) -> Result<FitSpec, TaskFailure> {
    let Some(val) = value else {
        return Ok(FitSpec::default());
    };
    match val {
        ParameterValue::String(s) => Ok(FitSpec::Simple(s.clone())),
        ParameterValue::Table(fields) => {
            let mut rules = Vec::with_capacity(fields.len());
            for (field_key, field_val) in fields {
                let spec = match field_val {
                    ParameterValue::String(text) if text.trim().eq_ignore_ascii_case("NONE") => {
                        FieldFitSpec::None
                    }
                    ParameterValue::Table(spws) => {
                        let mut spw_rules = Vec::with_capacity(spws.len());
                        for (spw_key, spw_val) in spws {
                            let ParameterValue::Table(entry) = spw_val else {
                                return Err(TaskFailure::execution(format!(
                                    "Invalid fitspec entry for field {field_key} spw {spw_key}"
                                ))
                                .at("fitspec"));
                            };
                            let Some(chan_val) = entry.get("chan") else {
                                return Err(TaskFailure::execution(format!(
                                    "fitspec for field {field_key} spw {spw_key} must specify 'chan'"
                                ))
                                .at("fitspec"));
                            };
                            let ParameterValue::String(chan) = chan_val else {
                                return Err(TaskFailure::execution(format!(
                                    "fitspec for field {field_key} spw {spw_key} 'chan' must be a string"
                                ))
                                .at("fitspec"));
                            };
                            let fit_order = match entry.get("fitorder") {
                                Some(ParameterValue::Integer(n)) => {
                                    usize::try_from(*n).map_err(|_| {
                                        TaskFailure::execution(
                                            "fitspec fitorder must be nonnegative",
                                        )
                                        .at("fitspec")
                                    })?
                                }
                                Some(other) => {
                                    return Err(TaskFailure::execution(format!(
                                        "fitspec fitorder must be integer, got {other:?}"
                                    ))
                                    .at("fitspec"));
                                }
                                None => {
                                    return Err(TaskFailure::execution(format!(
                                        "fitspec for field {field_key} spw {spw_key} must specify 'fitorder'"
                                    ))
                                    .at("fitspec"));
                                }
                            };
                            spw_rules.push(SpwFitRule {
                                spw: spw_key.clone(),
                                chan: chan.clone(),
                                fit_order,
                            });
                        }
                        FieldFitSpec::BySpw(spw_rules)
                    }
                    other => {
                        return Err(TaskFailure::execution(format!(
                            "Unsupported fitspec rule for field {field_key}: {other:?}"
                        ))
                        .at("fitspec"));
                    }
                };
                rules.push(FieldFitRule {
                    field: field_key.clone(),
                    spec,
                });
            }
            Ok(FitSpec::PerField(rules))
        }
        other => Ok(FitSpec::Simple(param_value_to_string("fitspec", other)?)),
    }
}
