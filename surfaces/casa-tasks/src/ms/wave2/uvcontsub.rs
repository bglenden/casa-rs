// SPDX-License-Identifier: LGPL-3.0-or-later
//! `uvcontsub` - CASA UV-plane continuum subtraction task.

use casa_contracts::ParameterValue;
use casa_core::Value;
use casa_mstransform::{
    FieldFitRule, FieldFitSpec, FitSpec, SpwFitRule, UvContSubOptions, uvcontsub,
};

use crate::{TaskFailure, TaskInvocation, TaskSuccess};

use super::contract::{
    MsWave2TaskResult, casacore_to_casa_checked, map_mt_err, ms_wave2_success, wave2_cancel,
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
        _ => Err(TaskFailure::validation(
            "{'fitspec': ['must be of cStr type', 'must be of cDict type']}",
        )
        .at("fitspec")),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::path::Path;

    use casa_contracts::{EmptyArrayType, NumpyScalarType, ParameterValue};

    use super::*;
    use crate::runtime::parse_parameter_cli_overrides;
    use crate::{OpenSessionRequest, ParameterRuntime};

    fn open_with_value(fitspec: ParameterValue) -> Result<crate::ParameterSession, String> {
        let bundle = casa_contracts::builtin_surface_bundle("uvcontsub").unwrap();
        let mut request = OpenSessionRequest::defaults(bundle, ".");
        request.managed_save = false;
        request
            .override_patch
            .values
            .insert("vis".into(), ParameterValue::String("input.ms".into()));
        request
            .override_patch
            .values
            .insert("fitspec".into(), fitspec);
        ParameterRuntime::default()
            .open_session(request)
            .map_err(|error| match error {
                crate::ParameterRuntimeError::Session(error) => crate::format_session_error(error),
                other => other.to_string(),
            })
    }

    #[test]
    fn rejects_non_text_non_dict_top_level_fitspec() {
        let expected = "{'fitspec': ['must be of cStr type', 'must be of cDict type']}";
        let cases = [
            ParameterValue::Array(vec![]),
            ParameterValue::Integer(0),
            ParameterValue::Float(0.0),
            ParameterValue::Bool(false),
            ParameterValue::Array(vec![ParameterValue::Integer(0)]),
            ParameterValue::Array(vec![ParameterValue::String("0".into())]),
            ParameterValue::Array(vec![ParameterValue::Array(vec![ParameterValue::String(
                "0".into(),
            )])]),
            ParameterValue::NumpyScalar {
                dtype: NumpyScalarType::Int64,
                value: Box::new(ParameterValue::Integer(0)),
            },
            ParameterValue::ScalarArray(Box::new(ParameterValue::String("0".into()))),
            ParameterValue::EmptyArray {
                dtype: EmptyArrayType::String,
                shape: vec![0],
            },
        ];
        for case in cases {
            let direct = parse_fitspec(Some(&case)).expect_err("must reject non-text");
            assert_eq!(direct.message, expected, "{case:?}");
            assert_eq!(direct.parameter.as_deref(), Some("fitspec"));
            let session_err = open_with_value(case.clone()).expect_err("schema must reject");
            assert_eq!(session_err, expected, "{case:?}");
        }
    }

    #[test]
    fn accepts_cli_zero_string_and_dict_top_level_fitspec() {
        use std::ffi::OsString;

        let bundle = casa_contracts::builtin_surface_bundle("uvcontsub").unwrap();
        let patch = parse_parameter_cli_overrides(
            &bundle,
            &[OsString::from("--fitspec"), OsString::from("0")],
        )
        .unwrap();
        let parsed = patch.values.get("fitspec").unwrap().clone();
        assert_eq!(parsed, ParameterValue::String("0".into()));

        let session = open_with_value(parsed).unwrap();
        let inv = TaskInvocation::new(&session, Path::new("."));
        assert!(matches!(
            parse_fitspec(inv.value("fitspec")).unwrap(),
            FitSpec::Simple(ref text) if text == "0"
        ));

        let mapping = ParameterValue::Table(BTreeMap::from([(
            "0".into(),
            ParameterValue::String("NONE".into()),
        )]));
        assert!(open_with_value(mapping.clone()).is_ok());
        assert!(matches!(
            parse_fitspec(Some(&mapping)).unwrap(),
            FitSpec::PerField(_)
        ));
    }
}
