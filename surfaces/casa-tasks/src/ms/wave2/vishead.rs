// SPDX-License-Identifier: LGPL-3.0-or-later
//! `vishead` - CASA MeasurementSet header inspection and editing task.

use casa_contracts::{CasaEntry, CasaKey, CasaValue, ParameterValue};
use casa_core::{ArrayValue, ScalarValue, Value};
use casa_ms::{
    ListObsOptions, MeasurementSet, MeasurementSetSummary, VisHeadEntry, VisHeadPutValue,
    VisHeadValue, vishead_get, vishead_list, vishead_put,
};
use ndarray::{ArrayD, IxDyn};

use crate::{TaskFailure, TaskFrontEnd, TaskInvocation, TaskSuccess};

use super::contract::{
    MsWave2TaskResult, casacore_to_casa_checked, map_ms_err, ms_wave2_front_end, ms_wave2_success,
};

/// The front end of the `vishead` binary.
pub fn vishead_front_end()
-> TaskFrontEnd<impl Fn(&TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure>> {
    ms_wave2_front_end("vishead", &["vishead"], run)
}

pub(crate) fn run(task: &TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure> {
    let vis = task.input_path("vis")?;
    let mode = task
        .text("mode")?
        .unwrap_or_default()
        .trim()
        .to_ascii_lowercase();
    match mode.as_str() {
        "" | "list" => {
            let ms = MeasurementSet::open(&vis).map_err(|err| map_ms_err(err).at("vis"))?;
            let listitems = task.texts("listitems")?;
            let listed = vishead_list(&ms, &listitems).map_err(map_ms_err)?;
            for warning in &listed.warnings {
                tracing::warn!("{warning}");
            }
            for line in &listed.info_lines {
                tracing::info!("{line}");
            }
            let mut entries = Vec::with_capacity(listed.entries.len());
            for (key, entry) in &listed.entries {
                entries.push(CasaEntry {
                    key: CasaKey::String(key.clone()),
                    value: entry_to_casa(entry)?,
                });
            }
            let value = CasaValue::Dict { entries };
            let success = ms_wave2_success(
                value,
                MsWave2TaskResult::Vishead,
                serde_json::json!({ "mode": "list", "keywords": listed.entries.len() }),
            )?;
            if listed.info_lines.is_empty() {
                Ok(success)
            } else {
                Ok(success.with_output_line(listed.info_lines.join("\n")))
            }
        }
        "summary" => {
            let ms = MeasurementSet::open(&vis).map_err(|err| map_ms_err(err).at("vis"))?;
            let (summary, _) =
                MeasurementSetSummary::from_casa_task(&ms, &ListObsOptions::default())
                    .map_err(|err| TaskFailure::execution(err.to_string()))?;
            let text = summary.render_tool_text();
            let success = ms_wave2_success(
                CasaValue::None,
                MsWave2TaskResult::Vishead,
                serde_json::json!({ "mode": "summary" }),
            )?;
            Ok(success.with_output_line(text))
        }
        "get" => {
            let ms = MeasurementSet::open(&vis).map_err(|err| map_ms_err(err).at("vis"))?;
            let hdkey = task.required_text("hdkey")?;
            let hdindex = parse_hdindex(task.text("hdindex")?.as_deref())?;
            let entry = vishead_get(&ms, &hdkey, hdindex).map_err(map_ms_err)?;
            let value = entry_to_casa(&entry)?;
            tracing::info!("{hdkey}: {}", entry.display);
            ms_wave2_success(
                value,
                MsWave2TaskResult::Vishead,
                serde_json::json!({ "mode": "get", "hdkey": hdkey }),
            )
        }
        "put" => {
            let hdkey = task.required_text("hdkey")?;
            let hdindex = parse_hdindex(task.text("hdindex")?.as_deref())?;
            let hdvalue = task
                .value("hdvalue")
                .ok_or_else(|| TaskFailure::validation("missing hdvalue").at("hdvalue"))?;
            let put_val = parameter_to_put_value(hdvalue)?;
            vishead_put(&vis, &hdkey, hdindex, &put_val).map_err(map_ms_err)?;
            tracing::info!("{hdkey} set to {hdvalue:?}");
            ms_wave2_success(
                CasaValue::None,
                MsWave2TaskResult::Vishead,
                serde_json::json!({ "mode": "put", "hdkey": hdkey }),
            )
        }
        other => Err(TaskFailure::validation(format!("unallowed value {other}")).at("mode")),
    }
}

fn parse_hdindex(raw: Option<&str>) -> Result<Option<usize>, TaskFailure> {
    let Some(text) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    let parsed: isize = text
        .parse()
        .map_err(|_| TaskFailure::execution(format!("Illegal index {text}")).at("hdindex"))?;
    usize::try_from(parsed)
        .map_err(|_| TaskFailure::execution(format!("Illegal index {text}")).at("hdindex"))
        .map(Some)
}

fn parameter_to_scalar(val: &ParameterValue) -> Result<ScalarValue, TaskFailure> {
    match val {
        ParameterValue::String(s) => Ok(ScalarValue::String(s.clone())),
        ParameterValue::Integer(i) => Ok(ScalarValue::Int64(*i)),
        ParameterValue::Float(f) => Ok(ScalarValue::Float64(*f)),
        ParameterValue::Bool(b) => Ok(ScalarValue::Bool(*b)),
        ParameterValue::ScalarArray(inner) | ParameterValue::NumpyScalar { value: inner, .. } => {
            parameter_to_scalar(inner)
        }
        other => Err(TaskFailure::validation(format!(
            "unsupported hdvalue {other:?} for vishead put"
        ))
        .at("hdvalue")),
    }
}

fn parameter_to_put_value(val: &ParameterValue) -> Result<VisHeadPutValue, TaskFailure> {
    match val {
        ParameterValue::Array(items) => {
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                out.push(parameter_to_scalar(item)?);
            }
            Ok(VisHeadPutValue::ScalarColumn(out))
        }
        ParameterValue::ScalarArray(inner) | ParameterValue::NumpyScalar { value: inner, .. } => {
            parameter_to_put_value(inner)
        }
        other => Ok(VisHeadPutValue::Scalar(parameter_to_scalar(other)?)),
    }
}

fn entry_to_casa(entry: &VisHeadEntry) -> Result<CasaValue, TaskFailure> {
    let val_casa = match &entry.value {
        VisHeadValue::Cell(val) => casacore_to_casa_checked(val)?,
        VisHeadValue::ScalarColumn(scalars) => scalar_column_to_casa(scalars)?,
        VisHeadValue::VarRows(rows) => {
            let mut entries = Vec::with_capacity(rows.len());
            for (k, arr) in rows {
                entries.push(CasaEntry {
                    key: CasaKey::String(k.clone()),
                    value: casacore_to_casa_checked(&Value::Array(arr.clone()))?,
                });
            }
            CasaValue::Dict { entries }
        }
        VisHeadValue::ArrayColumn(arrays) => {
            let mut items = Vec::with_capacity(arrays.len());
            for arr in arrays {
                items.push(casacore_to_casa_checked(&Value::Array(arr.clone()))?);
            }
            CasaValue::List { items }
        }
    };
    let kw_casa = casacore_to_casa_checked(&Value::Record(entry.column_keywords.clone()))?;
    Ok(CasaValue::List {
        items: vec![val_casa, kw_casa],
    })
}

fn scalar_column_to_casa(scalars: &[ScalarValue]) -> Result<CasaValue, TaskFailure> {
    let len = scalars.len();
    let arr = match scalars.first() {
        Some(ScalarValue::String(_)) => {
            let items: Vec<String> = scalars
                .iter()
                .map(|s| match s {
                    ScalarValue::String(text) => text.clone(),
                    other => format!("{other:?}"),
                })
                .collect();
            ArrayValue::from_string_vec(items)
        }
        Some(ScalarValue::Bool(_)) => {
            let items: Vec<bool> = scalars
                .iter()
                .map(|s| matches!(s, ScalarValue::Bool(true)))
                .collect();
            ArrayValue::Bool(ArrayD::from_shape_vec(IxDyn(&[len]), items).unwrap())
        }
        Some(ScalarValue::Int32(_) | ScalarValue::Int64(_) | ScalarValue::Int16(_)) => {
            let items: Vec<i64> = scalars
                .iter()
                .map(|s| match s {
                    ScalarValue::Int32(v) => i64::from(*v),
                    ScalarValue::Int64(v) => *v,
                    ScalarValue::Int16(v) => i64::from(*v),
                    _ => 0,
                })
                .collect();
            ArrayValue::Int64(ArrayD::from_shape_vec(IxDyn(&[len]), items).unwrap())
        }
        _ => {
            let items: Vec<f64> = scalars
                .iter()
                .map(|s| match s {
                    ScalarValue::Float64(v) => *v,
                    ScalarValue::Float32(v) => f64::from(*v),
                    _ => 0.0,
                })
                .collect();
            ArrayValue::Float64(ArrayD::from_shape_vec(IxDyn(&[len]), items).unwrap())
        }
    };
    casacore_to_casa_checked(&Value::Array(arr))
}
