// SPDX-License-Identifier: LGPL-3.0-or-later
//! `conjugatevis` - CASA visibility conjugation task.

use casa_contracts::{CasaValue, ParameterValue};
use casa_mstransform::{ConjugateVisOptions, conjugate_vis};

use crate::{TaskFailure, TaskInvocation, TaskSuccess};

use super::contract::{
    MsWave2TaskResult, map_mt_err, ms_wave2_success, wave2_i32_list, wave2_task_history,
};

pub(super) fn run(task: &TaskInvocation<'_>) -> Result<TaskSuccess, TaskFailure> {
    let vis = task.input_path("vis")?;
    let spw_list = parse_spw_list(task)?;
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

fn parse_spw_list(task: &TaskInvocation<'_>) -> Result<Vec<i32>, TaskFailure> {
    if let Some(value) = task.value("spwlist") {
        reject_blank_spw(value, false)?;
    }
    wave2_i32_list(task, "spwlist")
}

fn reject_blank_spw(value: &ParameterValue, in_list: bool) -> Result<(), TaskFailure> {
    // The shared parser skips blank strings and empty arrays. Only a
    // top-level empty selector may expand to every spectral window.
    match value {
        ParameterValue::String(text) if (in_list || !text.is_empty()) && text.trim().is_empty() => {
            Err(TaskFailure::execution(
                "Error reading DATA_DESCRIPTION table: blank spectral window ID",
            )
            .at("spwlist"))
        }
        ParameterValue::EmptyArray { .. } if in_list => Err(TaskFailure::execution(
            "Error reading DATA_DESCRIPTION table: empty spectral window ID",
        )
        .at("spwlist")),
        ParameterValue::ScalarArray(inner) | ParameterValue::NumpyScalar { value: inner, .. } => {
            reject_blank_spw(inner, in_list)
        }
        ParameterValue::Array(items) if !in_list => items
            .iter()
            .try_for_each(|item| reject_blank_spw(item, true)),
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use casa_contracts::{EmptyArrayType, NumpyScalarType, ParameterValue};

    use super::*;
    use crate::{OpenSessionRequest, ParameterRuntime};

    fn parse_with_value(spwlist: Option<ParameterValue>) -> Result<Vec<i32>, TaskFailure> {
        let bundle = casa_contracts::builtin_surface_bundle("conjugatevis").unwrap();
        let mut request = OpenSessionRequest::defaults(bundle, ".");
        request.managed_save = false;
        request
            .override_patch
            .values
            .insert("vis".into(), ParameterValue::String("input.ms".into()));
        if let Some(value) = spwlist {
            request
                .override_patch
                .values
                .insert("spwlist".into(), value);
        }
        let session = ParameterRuntime::default()
            .open_session(request)
            .map_err(|error| TaskFailure::validation(error.to_string()))?;
        parse_spw_list(&TaskInvocation::new(&session, Path::new(".")))
    }

    #[test]
    fn allows_empty_and_numeric_spw_selectors() {
        let empty_cases = [
            None,
            Some(ParameterValue::Array(vec![])),
            Some(ParameterValue::EmptyArray {
                dtype: EmptyArrayType::String,
                shape: vec![0],
            }),
            Some(ParameterValue::String(String::new())),
            Some(ParameterValue::ScalarArray(Box::new(
                ParameterValue::String(String::new()),
            ))),
        ];
        for case in empty_cases {
            assert_eq!(parse_with_value(case).unwrap(), Vec::<i32>::new());
        }

        assert_eq!(
            parse_with_value(Some(ParameterValue::Integer(0))).unwrap(),
            vec![0]
        );
        assert_eq!(
            parse_with_value(Some(ParameterValue::Integer(-1))).unwrap(),
            vec![-1]
        );
        assert_eq!(
            parse_with_value(Some(ParameterValue::String("0".into()))).unwrap(),
            vec![0]
        );
        assert_eq!(
            parse_with_value(Some(ParameterValue::NumpyScalar {
                dtype: NumpyScalarType::Int64,
                value: Box::new(ParameterValue::Integer(0)),
            }))
            .unwrap(),
            vec![0]
        );
        assert_eq!(
            parse_with_value(Some(ParameterValue::Array(vec![
                ParameterValue::Integer(0),
                ParameterValue::Integer(1),
            ])))
            .unwrap(),
            vec![0, 1]
        );
        assert_eq!(
            parse_with_value(Some(ParameterValue::Array(vec![ParameterValue::String(
                "0".into(),
            )])))
            .unwrap(),
            vec![0]
        );
    }

    #[test]
    fn rejects_blank_nested_empty_and_mixed_spw_selectors() {
        let blank_cases = [
            ParameterValue::String("  ".into()),
            ParameterValue::String("\t\n".into()),
            ParameterValue::ScalarArray(Box::new(ParameterValue::String("  ".into()))),
            ParameterValue::Array(vec![ParameterValue::String(String::new())]),
            ParameterValue::Array(vec![ParameterValue::String("  ".into())]),
            ParameterValue::Array(vec![
                ParameterValue::String("0".into()),
                ParameterValue::String(String::new()),
            ]),
            ParameterValue::Array(vec![
                ParameterValue::String(String::new()),
                ParameterValue::String("0".into()),
            ]),
            ParameterValue::Array(vec![
                ParameterValue::String("0".into()),
                ParameterValue::String("  ".into()),
            ]),
            ParameterValue::Array(vec![
                ParameterValue::Integer(0),
                ParameterValue::String(String::new()),
            ]),
            ParameterValue::Array(vec![
                ParameterValue::Integer(0),
                ParameterValue::ScalarArray(Box::new(ParameterValue::String(String::new()))),
            ]),
            ParameterValue::Array(vec![ParameterValue::EmptyArray {
                dtype: EmptyArrayType::String,
                shape: vec![0],
            }]),
            ParameterValue::Array(vec![
                ParameterValue::Integer(0),
                ParameterValue::EmptyArray {
                    dtype: EmptyArrayType::Integer,
                    shape: vec![0],
                },
            ]),
        ];
        for case in blank_cases {
            let err = parse_with_value(Some(case.clone())).expect_err("must reject blank spw");
            assert!(
                err.message.contains("DATA_DESCRIPTION"),
                "{case:?}: {}",
                err.message
            );
            assert_eq!(err.parameter.as_deref(), Some("spwlist"));
        }

        for comma_case in ["0, ", " ,0"] {
            let err = parse_with_value(Some(ParameterValue::String(comma_case.into())))
                .expect_err("must reject comma-separated string");
            assert!(err.message.contains("invalid integer"), "{}", err.message);
            assert_eq!(err.parameter.as_deref(), Some("spwlist"));
        }
    }
}
