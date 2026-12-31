// SPDX-License-Identifier: LGPL-3.0-or-later
//! `phaseshift` - CASA visibility phase center shifting task.

use std::collections::{BTreeMap, btree_map::Entry};

use casa_contracts::{CasaValue, ParameterValue};
use casa_mstransform::{PhaseCenterTarget, PhaseShiftOptions, phase_shift};

use crate::{TaskFailure, TaskInvocation, TaskSuccess};

use super::contract::{
    MsWave2TaskResult, map_mt_err, ms_wave2_success, wave2_cancel, wave2_param_text,
    wave2_task_history,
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
        _ => Err(TaskFailure::validation(
            "{'phasecenter': ['must be of cStr type', 'must be of cDict type']}",
        )
        .at("phasecenter")),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::path::Path;

    use casa_contracts::{EmptyArrayType, NumpyScalarType, ParameterValue};

    use super::*;
    use crate::{OpenSessionRequest, ParameterRuntime};

    const CENTER: &str = "J2000 19h53m50 40d06m00";

    fn open_with_value(phasecenter: ParameterValue) -> Result<crate::ParameterSession, String> {
        let bundle = casa_contracts::builtin_surface_bundle("phaseshift").unwrap();
        let mut request = OpenSessionRequest::defaults(bundle, ".");
        request.managed_save = false;
        request
            .override_patch
            .values
            .insert("vis".into(), ParameterValue::String("input.ms".into()));
        request
            .override_patch
            .values
            .insert("phasecenter".into(), phasecenter);
        ParameterRuntime::default()
            .open_session(request)
            .map_err(|error| match error {
                crate::ParameterRuntimeError::Session(error) => crate::format_session_error(error),
                other => other.to_string(),
            })
    }

    #[test]
    fn rejects_non_text_non_dict_top_level_phasecenter() {
        let expected = "{'phasecenter': ['must be of cStr type', 'must be of cDict type']}";
        let cases = [
            ParameterValue::Array(vec![]),
            ParameterValue::Integer(0),
            ParameterValue::Float(0.0),
            ParameterValue::Bool(false),
            ParameterValue::Array(vec![ParameterValue::String(CENTER.into())]),
            ParameterValue::Array(vec![ParameterValue::Array(vec![ParameterValue::String(
                CENTER.into(),
            )])]),
            ParameterValue::NumpyScalar {
                dtype: NumpyScalarType::Int64,
                value: Box::new(ParameterValue::Integer(0)),
            },
            ParameterValue::ScalarArray(Box::new(ParameterValue::String(CENTER.into()))),
            ParameterValue::EmptyArray {
                dtype: EmptyArrayType::String,
                shape: vec![0],
            },
        ];
        for case in cases {
            let direct = parse_phase_center(Some(&case)).expect_err("must reject non-text");
            assert_eq!(direct.message, expected, "{case:?}");
            assert_eq!(direct.parameter.as_deref(), Some("phasecenter"));
            let session_err = open_with_value(case.clone()).expect_err("schema must reject");
            assert_eq!(session_err, expected, "{case:?}");
        }
    }

    #[test]
    fn accepts_text_and_dict_top_level_phasecenter() {
        assert!(matches!(
            parse_phase_center(Some(&ParameterValue::String(CENTER.into()))).unwrap(),
            PhaseCenterTarget::Single(ref text) if text == CENTER
        ));
        let session = open_with_value(ParameterValue::String(CENTER.into())).unwrap();
        let inv = TaskInvocation::new(&session, Path::new("."));
        assert!(parse_phase_center(inv.value("phasecenter")).is_ok());

        let mapping = ParameterValue::Table(BTreeMap::from([(
            "0".into(),
            ParameterValue::String(CENTER.into()),
        )]));
        assert!(open_with_value(mapping.clone()).is_ok());
        assert!(matches!(
            parse_phase_center(Some(&mapping)).unwrap(),
            PhaseCenterTarget::PerField(_)
        ));
    }
}
