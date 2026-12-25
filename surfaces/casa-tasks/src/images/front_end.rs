// SPDX-License-Identifier: LGPL-3.0-or-later
//! Shared image argument conversion and task replies.

use std::collections::BTreeMap;

use crate::{TaskFailure, TaskInvocation, TaskSuccess};

use casa_contracts::{CasaValue, ParameterValue, parameter_value_to_casacore};
use casa_core::{RecordValue, Value};
use casa_imageanalysis::PbcorRegion;
use casa_images::ImageError;

use super::task_contract::ImageAnalysisTaskResult;

pub(super) fn region_in_workspace(
    task: &TaskInvocation<'_>,
) -> Result<Option<String>, TaskFailure> {
    Ok(task.text("region")?.map(|region| {
        let path = task.io_path(&region);
        if task.native_options().is_some() && path.is_file() {
            path.to_string_lossy().into_owned()
        } else {
            region
        }
    }))
}

/// A product-writing image task's reply: CASA's return value `None`, and
/// its summary as the result, which a command line prints as JSON.
pub(super) fn image_task_success(
    result: Result<ImageAnalysisTaskResult, ImageError>,
) -> Result<TaskSuccess, TaskFailure> {
    image_task_returning(CasaValue::None, result)
}

/// A product-writing image task's reply that returns CASA's `value`, as
/// `immath` returns `True`.
pub(super) fn image_task_returning(
    value: CasaValue,
    result: Result<ImageAnalysisTaskResult, ImageError>,
) -> Result<TaskSuccess, TaskFailure> {
    let result = result.map_err(|error| match error {
        ImageError::TaskArgumentType { parameter, message } => {
            TaskFailure::validation(message).at(parameter)
        }
        error => TaskFailure::execution(error.to_string()),
    })?;
    TaskSuccess::pretty_report(value, &result)
}

/// Convert a serialized table parameter dictionary into a casacore [`RecordValue`].
pub(super) fn table_fields_to_record(
    fields: &BTreeMap<String, ParameterValue>,
) -> Result<RecordValue, TaskFailure> {
    let value = parameter_value_to_casacore(&ParameterValue::Table(fields.clone()))
        .map_err(TaskFailure::execution)?;
    match value {
        Value::Record(record) => Ok(record),
        _ => Err(TaskFailure::execution("expected a casacore record")),
    }
}

/// Convert an optional `region` parameter value into [`PbcorRegion`].
pub(super) fn parse_region_parameter(
    value: Option<&ParameterValue>,
    allow_empty_array: bool,
) -> Result<Option<PbcorRegion>, TaskFailure> {
    match value {
        None => Ok(None),
        Some(ParameterValue::String(text)) if text.trim().is_empty() => Ok(None),
        Some(ParameterValue::String(text)) => Ok(Some(PbcorRegion::Text(text.clone()))),
        Some(ParameterValue::Table(fields)) if fields.is_empty() => Ok(None),
        Some(ParameterValue::Table(fields)) => {
            Ok(Some(PbcorRegion::Record(table_fields_to_record(fields)?)))
        }
        Some(ParameterValue::Array(items)) if allow_empty_array && items.is_empty() => Ok(None),
        _ => Err(TaskFailure::validation(
            "region must be CRTF text, a filename, or a CASA region record",
        )
        .at("region")),
    }
}

#[cfg(test)]
mod tests {
    use crate::images::imexplore::imexplore_front_end;
    use casa_contracts::{
        EXIT_VALIDATION_FAILED, ProviderProtocolDescriptor, TaskFailureKind, TaskReply,
    };
    use serde_json::json;

    #[test]
    fn imexplore_advertises_its_protocol_and_selects_the_requested_surface() {
        let host = imexplore_front_end(false);
        let info = host.dispatch(&["--protocol-info".into()]);
        assert_eq!(info.code, 0);
        let protocol: ProviderProtocolDescriptor = serde_json::from_str(&info.stdout).unwrap();
        assert_eq!(protocol.protocol_name, "casa_image_analysis_task");
        assert_eq!(protocol.protocol_version, 1);

        let help = host.dispatch(&["--help".into()]);
        assert_eq!(help.code, 0);
        assert_eq!(help.stdout.split_whitespace().next(), Some("imexplore"));
        let (_, after_imhead) = help.stdout.split_once("imhead").expect("imhead in help");
        assert!(after_imhead.contains("imstat"));
        for (args, selected) in [
            (vec!["--template".into()], "imhead"),
            (vec!["imstat".into(), "--template".into()], "imstat"),
        ] {
            let output = host.dispatch(&args);
            assert_eq!(output.code, 0, "{output:?}");
            let profile = crate::parse_profile(&output.stdout).unwrap();
            assert_eq!(profile.header.surface, selected);
        }
    }

    #[test]
    fn imexplore_refuses_an_invalid_or_missing_imagename_before_execution() {
        let host = imexplore_front_end(false);
        let workspace = tempfile::tempdir().unwrap();
        let path = workspace.path().join("request.json");
        for (surface, values) in [("imhead", json!({"imagename": 123})), ("imstat", json!({}))] {
            let request = json!({"surface": surface, "values": values});
            std::fs::write(&path, request.to_string()).unwrap();
            let output = host.dispatch(&["--json-run".into(), path.clone().into_os_string()]);
            assert_eq!(output.code, EXIT_VALIDATION_FAILED, "{request}: {output:?}");
            let TaskReply::Failed {
                surface: refused,
                kind,
                parameter,
                ..
            } = serde_json::from_str(&output.stdout).unwrap()
            else {
                panic!("{request}: expected refusal, got {output:?}");
            };
            assert_eq!(refused, surface);
            assert_eq!(kind, TaskFailureKind::Validation);
            assert_eq!(parameter.as_deref(), Some("imagename"));
        }
    }
}
