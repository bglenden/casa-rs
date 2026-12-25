// SPDX-License-Identifier: LGPL-3.0-or-later
//! Provider contract and shared parameter helpers for Wave 2 MS/flagging tasks.

use crate::ms::history;
use crate::provider;
use casa_contracts::{CasaValue, ParameterValue, TaskProviderContract, casacore_value_to_casa};
use casa_core::Value;
use casa_ms::MsError;
use casa_mstransform::TransformTaskHistory;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::{TaskFailure, TaskInvocation, TaskSuccess};

/// Catalog-named task parameters carried as a JSON map.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(transparent)]
pub struct MsWave2Parameters(pub serde_json::Map<String, serde_json::Value>);

/// Structured outcome payload for a Wave 2 MeasurementSet task.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(transparent)]
pub struct MsWave2Outcome(pub serde_json::Value);

/// Top-level Wave 2 MeasurementSet JSON task request.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "kind", content = "request", rename_all = "snake_case")]
pub enum MsWave2TaskRequest {
    /// CASA `uvcontsub` task.
    Uvcontsub(MsWave2Parameters),
    /// CASA `phaseshift` task.
    Phaseshift(MsWave2Parameters),
    /// CASA `fixvis` task.
    Fixvis(MsWave2Parameters),
    /// CASA `fixplanets` task.
    Fixplanets(MsWave2Parameters),
    /// CASA `cvel2` task.
    Cvel2(MsWave2Parameters),
    /// CASA `conjugatevis` task.
    Conjugatevis(MsWave2Parameters),
    /// CASA `visstat` task.
    Visstat(MsWave2Parameters),
    /// CASA `vishead` task.
    Vishead(MsWave2Parameters),
    /// CASA `listvis` task.
    Listvis(MsWave2Parameters),
    /// CASA `listhistory` task.
    Listhistory(MsWave2Parameters),
    /// CASA `flagcmd` task.
    Flagcmd(MsWave2Parameters),
    /// CASA `defintent` task.
    Defintent(MsWave2Parameters),
    /// CASA `asdmsummary` task.
    Asdmsummary(MsWave2Parameters),
    /// CASA `listsdm` task.
    Listsdm(MsWave2Parameters),
    /// CASA `plotants` task.
    Plotants(MsWave2Parameters),
    /// CASA `importuvfits` task.
    Importuvfits(MsWave2Parameters),
    /// CASA `importfitsidi` task.
    Importfitsidi(MsWave2Parameters),
    /// CASA `listfits` task.
    Listfits(MsWave2Parameters),
    /// CASA `msuvbin` task.
    Msuvbin(MsWave2Parameters),
    /// CASA `msuvbinflag` task.
    Msuvbinflag(MsWave2Parameters),
}

/// Top-level Wave 2 MeasurementSet JSON task result.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "kind", content = "result", rename_all = "snake_case")]
pub enum MsWave2TaskResult {
    /// Result for [`MsWave2TaskRequest::Uvcontsub`].
    Uvcontsub(MsWave2Outcome),
    /// Result for [`MsWave2TaskRequest::Phaseshift`].
    Phaseshift(MsWave2Outcome),
    /// Result for [`MsWave2TaskRequest::Fixvis`].
    Fixvis(MsWave2Outcome),
    /// Result for [`MsWave2TaskRequest::Fixplanets`].
    Fixplanets(MsWave2Outcome),
    /// Result for [`MsWave2TaskRequest::Cvel2`].
    Cvel2(MsWave2Outcome),
    /// Result for [`MsWave2TaskRequest::Conjugatevis`].
    Conjugatevis(MsWave2Outcome),
    /// Result for [`MsWave2TaskRequest::Visstat`].
    Visstat(MsWave2Outcome),
    /// Result for [`MsWave2TaskRequest::Vishead`].
    Vishead(MsWave2Outcome),
    /// Result for [`MsWave2TaskRequest::Listvis`].
    Listvis(MsWave2Outcome),
    /// Result for [`MsWave2TaskRequest::Listhistory`].
    Listhistory(MsWave2Outcome),
    /// Result for [`MsWave2TaskRequest::Flagcmd`].
    Flagcmd(MsWave2Outcome),
    /// Result for [`MsWave2TaskRequest::Defintent`].
    Defintent(MsWave2Outcome),
    /// Result for [`MsWave2TaskRequest::Asdmsummary`].
    Asdmsummary(MsWave2Outcome),
    /// Result for [`MsWave2TaskRequest::Listsdm`].
    Listsdm(MsWave2Outcome),
    /// Result for [`MsWave2TaskRequest::Plotants`].
    Plotants(MsWave2Outcome),
    /// Result for [`MsWave2TaskRequest::Importuvfits`].
    Importuvfits(MsWave2Outcome),
    /// Result for [`MsWave2TaskRequest::Importfitsidi`].
    Importfitsidi(MsWave2Outcome),
    /// Result for [`MsWave2TaskRequest::Listfits`].
    Listfits(MsWave2Outcome),
    /// Result for [`MsWave2TaskRequest::Msuvbin`].
    Msuvbin(MsWave2Outcome),
    /// Result for [`MsWave2TaskRequest::Msuvbinflag`].
    Msuvbinflag(MsWave2Outcome),
}

/// Protocol name advertised by Wave 2 MeasurementSet task binaries.
pub const MS_WAVE2_TASK_PROTOCOL_NAME: &str = "casa_ms_wave2_task";
/// Stable protocol version advertised by Wave 2 MeasurementSet task binaries.
pub const MS_WAVE2_TASK_PROTOCOL_VERSION: u32 = 1;

/// Build the provider contract covering all Wave 2 MeasurementSet tasks.
pub fn ms_wave2_task_schema_bundle() -> TaskProviderContract {
    provider::contract::<MsWave2TaskRequest, MsWave2TaskResult>(
        provider::protocol(MS_WAVE2_TASK_PROTOCOL_NAME, MS_WAVE2_TASK_PROTOCOL_VERSION),
        &super::TASKS.surfaces().collect::<Vec<_>>(),
        super::TASKS.surfaces().map(provider::operation).collect(),
    )
}

pub(crate) fn ms_wave2_success(
    value: CasaValue,
    wrap: fn(MsWave2Outcome) -> MsWave2TaskResult,
    payload: serde_json::Value,
) -> Result<TaskSuccess, TaskFailure> {
    let result = wrap(MsWave2Outcome(payload));
    TaskSuccess::pretty_report(value, &result)
}

pub(crate) fn wave2_cancel(
    task: &TaskInvocation<'_>,
) -> Option<casa_core::cancellation::Cancellation> {
    task.native_options().map(|opts| opts.cancel.clone())
}

pub(crate) fn wave2_param_text(
    task: &TaskInvocation<'_>,
    name: &str,
) -> Result<String, TaskFailure> {
    match task.value(name) {
        None => Ok(String::new()),
        Some(value) => param_value_to_string(name, value),
    }
}

pub(crate) fn wave2_opt_selector(
    task: &TaskInvocation<'_>,
    name: &str,
) -> Result<Option<String>, TaskFailure> {
    let text = wave2_param_text(task, name)?;
    Ok((!text.trim().is_empty()).then_some(text))
}

pub(crate) fn param_value_to_string(
    name: &str,
    value: &ParameterValue,
) -> Result<String, TaskFailure> {
    match value {
        ParameterValue::String(s) => Ok(s.clone()),
        ParameterValue::Integer(i) => Ok(i.to_string()),
        ParameterValue::Float(f) => Ok(f.to_string()),
        ParameterValue::Complex([re, im]) => Ok(format!("({}+{}j)", re.0, im.0)),
        ParameterValue::Bool(b) => Ok(if *b { "true" } else { "false" }.to_string()),
        ParameterValue::ScalarArray(inner) | ParameterValue::NumpyScalar { value: inner, .. } => {
            param_value_to_string(name, inner)
        }
        ParameterValue::EmptyArray { .. } => Ok(String::new()),
        ParameterValue::Array(items) => {
            let mut parts = Vec::with_capacity(items.len());
            for item in items {
                parts.push(param_value_to_string(name, item)?);
            }
            Ok(parts.join(","))
        }
        ParameterValue::Table(_) => Err(TaskFailure::validation(format!(
            "parameter {name:?} expects a string or scalar rather than a table/dict"
        ))
        .at(name)),
    }
}

pub(crate) fn wave2_string_list(
    task: &TaskInvocation<'_>,
    name: &str,
) -> Result<Vec<String>, TaskFailure> {
    let Some(value) = task.value(name) else {
        return Ok(Vec::new());
    };
    match value {
        ParameterValue::EmptyArray { .. } => Ok(Vec::new()),
        ParameterValue::Array(items) => items
            .iter()
            .map(|item| param_value_to_string(name, item))
            .collect(),
        ParameterValue::String(s) if s.is_empty() => Ok(Vec::new()),
        other => Ok(vec![param_value_to_string(name, other)?]),
    }
}

pub(crate) fn wave2_i32_list(
    task: &TaskInvocation<'_>,
    name: &str,
) -> Result<Vec<i32>, TaskFailure> {
    let Some(value) = task.value(name) else {
        return Ok(Vec::new());
    };
    fn parse_one(name: &str, val: &ParameterValue) -> Result<Option<i32>, TaskFailure> {
        match val {
            ParameterValue::Integer(i) => i32::try_from(*i).map(Some).map_err(|_| {
                TaskFailure::validation(format!("{name}: integer out of i32 range")).at(name)
            }),
            ParameterValue::String(s) if s.trim().is_empty() => Ok(None),
            ParameterValue::String(s) => s.trim().parse::<i32>().map(Some).map_err(|_| {
                TaskFailure::execution(format!("invalid integer {s:?} in {name}")).at(name)
            }),
            ParameterValue::ScalarArray(inner)
            | ParameterValue::NumpyScalar { value: inner, .. } => parse_one(name, inner),
            ParameterValue::EmptyArray { .. } => Ok(None),
            other => Err(TaskFailure::validation(format!(
                "parameter {name:?} expected integer(s), got {other:?}"
            ))
            .at(name)),
        }
    }
    match value {
        ParameterValue::Array(items) => {
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                if let Some(v) = parse_one(name, item)? {
                    out.push(v);
                }
            }
            Ok(out)
        }
        other => Ok(parse_one(name, other)?.into_iter().collect()),
    }
}

pub(crate) fn casacore_to_casa_checked(value: &Value) -> Result<CasaValue, TaskFailure> {
    casacore_value_to_casa(value).map_err(|err| TaskFailure::execution(err.to_string()))
}

pub(super) fn wave2_task_history(task: &TaskInvocation<'_>) -> TransformTaskHistory {
    history::build(task, history::positional, |_, value| history::repr(value))
}

pub(crate) fn map_ms_err(error: MsError) -> TaskFailure {
    TaskFailure::execution(error.to_string())
}

pub(crate) fn map_mt_err(error: casa_mstransform::MsTransformError) -> TaskFailure {
    TaskFailure::execution(error.to_string())
}

#[test]
fn wave2_contract_covers_the_registered_single_surface_tasks() {
    crate::assert_task_order(&ms_wave2_task_schema_bundle());
    let Err(error) = super::ms_wave2_front_end("msexplore") else {
        panic!("msexplore cannot be a single-surface Wave 2 task");
    };
    assert!(error.contains("msexplore"), "{error}");
}
