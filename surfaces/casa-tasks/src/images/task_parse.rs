// SPDX-License-Identifier: LGPL-3.0-or-later
//! Shared request-parsing and `CasaValue` projection helpers for Wave 1 image tasks.

use std::path::PathBuf;

use casa_contracts::{CasaValue, ParameterValue, casacore_value_to_casa};
use casa_core::{RecordValue, Value};
use casa_imageanalysis::spatial::TaskRegion;
use casa_images::ImageError;

use crate::{TaskFailure, TaskInvocation, TaskSuccess};

use super::front_end::{image_task_returning, table_fields_to_record};
use super::task_contract::{ImageAnalysisTaskResult, ImageTaskOutcome};

/// Resolve an optional parameter to a non-empty trimmed workspace path, or `""` when empty.
pub(super) fn optional_io_path(
    task: &TaskInvocation<'_>,
    key: &str,
) -> Result<String, TaskFailure> {
    let raw = task.text(key)?.unwrap_or_default();
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        Ok(String::new())
    } else {
        Ok(task.io_path(trimmed).to_string_lossy().into_owned())
    }
}

/// Resolve an optional path parameter to `Option<PathBuf>`.
pub(super) fn optional_path_buf(
    task: &TaskInvocation<'_>,
    key: &str,
) -> Result<Option<PathBuf>, TaskFailure> {
    let raw = task.text(key)?.unwrap_or_default();
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        Ok(None)
    } else {
        Ok(Some(task.io_path(trimmed)))
    }
}

/// Resolve an optional `region` parameter (CRTF text, file path, or region record).
pub(super) fn parse_task_region(
    task: &TaskInvocation<'_>,
    key: &str,
) -> Result<TaskRegion, TaskFailure> {
    match task.value(key) {
        None => Ok(TaskRegion::None),
        Some(ParameterValue::String(text))
            if text.trim().is_empty() || text.trim().eq_ignore_ascii_case("none") =>
        {
            Ok(TaskRegion::None)
        }
        Some(ParameterValue::String(text)) => {
            let trimmed = text.trim();
            if task.native_options().is_some() {
                let path = task.io_path(trimmed);
                if path.exists() {
                    return Ok(TaskRegion::Text(path.to_string_lossy().into_owned()));
                }
                if let Some((img, reg)) = trimmed.rsplit_once(':') {
                    let img_t = img.trim();
                    let reg_t = reg.trim();
                    if !img_t.is_empty() && !reg_t.is_empty() {
                        let img_path = task.io_path(img_t);
                        if img_path.exists() {
                            return Ok(TaskRegion::Text(format!("{}:{reg_t}", img_path.display())));
                        }
                    }
                }
            }
            Ok(TaskRegion::Text(trimmed.to_owned()))
        }
        Some(ParameterValue::Table(fields)) if fields.is_empty() => Ok(TaskRegion::None),
        Some(ParameterValue::Table(fields)) => {
            Ok(TaskRegion::Record(table_fields_to_record(fields)?))
        }
        Some(ParameterValue::Array(items)) if items.is_empty() => Ok(TaskRegion::None),
        Some(ParameterValue::EmptyArray { .. }) => Ok(TaskRegion::None),
        _ => Err(TaskFailure::validation(
            "region must be CRTF text, a filename, or a CASA region record",
        )
        .at(key)),
    }
}

/// Convert a parameter value (string, number, quantity record, or empty) into a string.
pub(super) fn value_as_quantity_string(
    task: &TaskInvocation<'_>,
    key: &str,
) -> Result<String, TaskFailure> {
    match task.value(key) {
        None => Ok(String::new()),
        Some(ParameterValue::String(text)) => Ok(text.clone()),
        Some(ParameterValue::Integer(v)) => Ok(v.to_string()),
        Some(ParameterValue::Float(v)) => Ok(casa_contracts::python_float(*v)),
        Some(ParameterValue::Bool(v)) => Ok(if *v { "True" } else { "False" }.into()),
        Some(ParameterValue::Table(fields)) if fields.is_empty() => Ok(String::new()),
        Some(ParameterValue::Table(fields)) => quantity_record_string(fields),
        Some(ParameterValue::Array(items)) if items.is_empty() => Ok(String::new()),
        Some(ParameterValue::EmptyArray { .. }) => Ok(String::new()),
        Some(ParameterValue::NumpyScalar { value, .. })
        | Some(ParameterValue::ScalarArray(value)) => scalar_as_string(value),
        Some(_) => Err(TaskFailure::validation(format!(
            "unsupported quantity/text parameter {key}"
        ))
        .at(key)),
    }
}

fn scalar_as_string(value: &ParameterValue) -> Result<String, TaskFailure> {
    match value {
        ParameterValue::String(s) => Ok(s.clone()),
        ParameterValue::Integer(i) => Ok(i.to_string()),
        ParameterValue::Float(f) => Ok(casa_contracts::python_float(*f)),
        ParameterValue::Bool(b) => Ok(if *b { "True" } else { "False" }.into()),
        _ => Err(TaskFailure::validation("unsupported scalar value")),
    }
}

fn quantity_record_string(
    fields: &std::collections::BTreeMap<String, ParameterValue>,
) -> Result<String, TaskFailure> {
    let val = fields
        .get("value")
        .ok_or_else(|| TaskFailure::validation("quantity record missing 'value'"))?;
    let unit = match fields.get("unit") {
        Some(ParameterValue::String(u)) => u.as_str(),
        _ => "",
    };
    let num = match val {
        ParameterValue::Float(f) => casa_contracts::python_float(*f),
        ParameterValue::Integer(i) => i.to_string(),
        _ => return Err(TaskFailure::validation("quantity 'value' must be numeric")),
    };
    Ok(format!("{num}{unit}"))
}

/// Convert a parameter to `Vec<f64>` accepting scalar numbers or sequences.
pub(super) fn float_list(task: &TaskInvocation<'_>, key: &str) -> Result<Vec<f64>, TaskFailure> {
    let Some(value) = task.value(key) else {
        return Ok(Vec::new());
    };
    let single = |item: &ParameterValue| -> Option<f64> {
        match item {
            ParameterValue::Float(v) => Some(*v),
            ParameterValue::Integer(v) => Some(*v as f64),
            ParameterValue::NumpyScalar { value, .. } | ParameterValue::ScalarArray(value) => {
                match value.as_ref() {
                    ParameterValue::Float(v) => Some(*v),
                    ParameterValue::Integer(v) => Some(*v as f64),
                    _ => None,
                }
            }
            _ => None,
        }
    };
    match value {
        ParameterValue::Array(items) => items
            .iter()
            .map(single)
            .collect::<Option<Vec<_>>>()
            .ok_or_else(|| TaskFailure::validation(format!("{key} must contain numbers")).at(key)),
        ParameterValue::EmptyArray { .. } => Ok(Vec::new()),
        other => single(other)
            .map(|v| vec![v])
            .ok_or_else(|| TaskFailure::validation(format!("{key} must be numeric")).at(key)),
    }
}

/// Convert a parameter to `Vec<i64>` accepting scalar integers or sequences.
pub(super) fn int_list(task: &TaskInvocation<'_>, key: &str) -> Result<Vec<i64>, TaskFailure> {
    let Some(value) = task.value(key) else {
        return Ok(Vec::new());
    };
    let single = |item: &ParameterValue| -> Option<i64> {
        match item {
            ParameterValue::Integer(v) => Some(*v),
            ParameterValue::NumpyScalar { value, .. } | ParameterValue::ScalarArray(value) => {
                match value.as_ref() {
                    ParameterValue::Integer(v) => Some(*v),
                    _ => None,
                }
            }
            _ => None,
        }
    };
    match value {
        ParameterValue::Array(items) => items
            .iter()
            .map(single)
            .collect::<Option<Vec<_>>>()
            .ok_or_else(|| TaskFailure::validation(format!("{key} must contain integers")).at(key)),
        ParameterValue::EmptyArray { .. } => Ok(Vec::new()),
        other => single(other)
            .map(|v| vec![v])
            .ok_or_else(|| TaskFailure::validation(format!("{key} must be integer")).at(key)),
    }
}

/// Convert a parameter to `Vec<String>` accepting scalar strings, numbers, or sequences.
pub(super) fn string_or_scalar_list(
    task: &TaskInvocation<'_>,
    key: &str,
) -> Result<Vec<String>, TaskFailure> {
    let Some(value) = task.value(key) else {
        return Ok(Vec::new());
    };
    let single = |item: &ParameterValue| -> Option<String> {
        match item {
            ParameterValue::String(s) => Some(s.clone()),
            ParameterValue::Integer(i) => Some(i.to_string()),
            ParameterValue::Float(f) => Some(casa_contracts::python_float(*f)),
            ParameterValue::Bool(b) => Some(if *b { "True" } else { "False" }.into()),
            _ => None,
        }
    };
    match value {
        ParameterValue::Array(items) => items
            .iter()
            .map(single)
            .collect::<Option<Vec<_>>>()
            .ok_or_else(|| TaskFailure::validation(format!("{key} must be strings")).at(key)),
        ParameterValue::EmptyArray { .. } => Ok(Vec::new()),
        other => single(other)
            .map(|s| vec![s])
            .ok_or_else(|| TaskFailure::validation(format!("{key} must be a string")).at(key)),
    }
}

/// Convert an optional `RecordValue` to `CasaValue` (`None` when absent).
pub(super) fn optional_record_to_casa(
    record: Option<RecordValue>,
) -> Result<CasaValue, TaskFailure> {
    match record {
        None => Ok(CasaValue::None),
        Some(record) => casacore_value_to_casa(&Value::Record(record))
            .map_err(|err| TaskFailure::execution(err.to_string())),
    }
}

/// Build a success result carrying `CasaValue` and a JSON summary outcome.
pub(super) fn image_outcome_success(
    value: CasaValue,
    wrap: impl FnOnce(ImageTaskOutcome) -> ImageAnalysisTaskResult,
    summary: serde_json::Value,
) -> Result<TaskSuccess, TaskFailure> {
    image_task_returning(value, Ok::<_, ImageError>(wrap(ImageTaskOutcome(summary))))
}

/// Current MJD timestamp in seconds for replayed INFO logs.
pub(super) fn current_mjd_seconds() -> f64 {
    let seconds = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0.0, |elapsed| elapsed.as_secs_f64());
    seconds + 40_587.0 * 86_400.0
}

/// Replay INFO messages onto a [`TaskSuccess`].
pub(super) fn replay_info_lines(
    mut success: TaskSuccess,
    location: &str,
    lines: &[String],
    default_logging: bool,
) -> TaskSuccess {
    if lines.is_empty() {
        return success;
    }
    let mjd = current_mjd_seconds();
    for line in lines {
        success = success.with_replayed_info(mjd, location, line, default_logging);
    }
    success
}

/// Convert a CASA `box` parameter (string or sequence of numbers/strings) into a selector string.
pub(super) fn parse_box_selection(
    task: &TaskInvocation<'_>,
    key: &str,
) -> Result<String, TaskFailure> {
    let Some(value) = task.value(key) else {
        return Ok(String::new());
    };
    format_box_value(value).ok_or_else(|| {
        TaskFailure::validation(format!("{key} must be text or a list of numbers/strings")).at(key)
    })
}

fn format_box_value(value: &ParameterValue) -> Option<String> {
    fn atom(v: &ParameterValue) -> Option<String> {
        match v {
            ParameterValue::String(s) => Some(s.clone()),
            ParameterValue::Integer(i) => Some(i.to_string()),
            ParameterValue::Float(f) => Some(casa_contracts::python_float(*f)),
            ParameterValue::NumpyScalar { value, .. } | ParameterValue::ScalarArray(value) => {
                atom(value)
            }
            _ => None,
        }
    }
    match value {
        ParameterValue::String(s) if s.trim().eq_ignore_ascii_case("none") => Some(String::new()),
        ParameterValue::String(s) => Some(s.clone()),
        ParameterValue::EmptyArray { .. } => Some(String::new()),
        ParameterValue::Array(items) if items.is_empty() => Some(String::new()),
        ParameterValue::Array(items) => items
            .iter()
            .map(atom)
            .collect::<Option<Vec<_>>>()
            .map(|parts| parts.join(",")),
        ParameterValue::NumpyScalar { value, .. } | ParameterValue::ScalarArray(value) => {
            match value.as_ref() {
                ParameterValue::String(s) if s.trim().eq_ignore_ascii_case("none") => {
                    Some(String::new())
                }
                ParameterValue::String(s) => Some(s.clone()),
                _ => None,
            }
        }
        _ => None,
    }
}

/// Convert a CASA `chans` variant parameter (string, integer, or integer list) into a selector string.
pub(super) fn parse_chans_selection(
    task: &TaskInvocation<'_>,
    key: &str,
) -> Result<String, TaskFailure> {
    let Some(value) = task.value(key) else {
        return Ok(String::new());
    };
    format_chans_value(value).ok_or_else(|| {
        TaskFailure::validation(format!(
            "{key} must be text, an integer, or a list of integers"
        ))
        .at(key)
    })
}

fn format_chans_value(value: &ParameterValue) -> Option<String> {
    fn atom(v: &ParameterValue) -> Option<String> {
        match v {
            ParameterValue::String(s) => Some(s.clone()),
            ParameterValue::Integer(i) => Some(i.to_string()),
            ParameterValue::NumpyScalar { value, .. } | ParameterValue::ScalarArray(value) => {
                atom(value)
            }
            _ => None,
        }
    }
    match value {
        ParameterValue::String(s) if s.trim().eq_ignore_ascii_case("none") => Some(String::new()),
        ParameterValue::String(s) => Some(s.clone()),
        ParameterValue::Integer(i) => Some(i.to_string()),
        ParameterValue::EmptyArray { .. } => Some(String::new()),
        ParameterValue::Array(items) if items.is_empty() => Some(String::new()),
        ParameterValue::Array(items) => items
            .iter()
            .map(atom)
            .collect::<Option<Vec<_>>>()
            .map(|parts| parts.join(",")),
        ParameterValue::NumpyScalar { value, .. } | ParameterValue::ScalarArray(value) => {
            format_chans_value(value)
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn box_and_chans_helpers_format_variants_cleanly() {
        let bx = ParameterValue::Array(vec![
            ParameterValue::Integer(400),
            ParameterValue::Integer(420),
            ParameterValue::Integer(490),
            ParameterValue::Integer(470),
        ]);
        assert_eq!(format_box_value(&bx).as_deref(), Some("400,420,490,470"));
        assert_eq!(
            format_box_value(&ParameterValue::String("none".into())).as_deref(),
            Some("")
        );
        assert_eq!(
            format_chans_value(&ParameterValue::Integer(0)).as_deref(),
            Some("0")
        );
        assert_eq!(
            format_chans_value(&ParameterValue::Array(vec![
                ParameterValue::Integer(1),
                ParameterValue::Integer(3),
            ]))
            .as_deref(),
            Some("1,3")
        );
    }
}
