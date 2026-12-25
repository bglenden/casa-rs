// SPDX-License-Identifier: LGPL-3.0-or-later
//! CASA imhead recordings with per-operation history and readback evidence.

use super::*;

pub(super) fn edit_oracle(fixture: &Path, filename: &str) -> Value {
    let path = fixture.join(filename);
    let data = std::fs::read(&path).unwrap_or_else(|error| panic!("{}: {error}", path.display()));
    let oracle: Value = serde_json::from_slice(&data).unwrap();
    assert_eq!(oracle["casa_version"], "6.7.6-14", "{filename}");
    assert!(
        !oracle["cases"].as_array().unwrap().is_empty(),
        "{filename}: no cases"
    );
    oracle
}

pub(super) fn check_recorded_edit(
    path: &Path,
    mode: &str,
    key: &str,
    case: &Value,
    context: impl std::fmt::Display,
) -> Option<String> {
    let context = format!("{} {mode} {key:?}, case {context}", path.display());
    let before = casa_images::image_history_entries(path).unwrap();
    let (output, reply) = json_run(
        path.parent().unwrap(),
        "imhead",
        json!({"imagename": path, "mode": mode, "hdkey": key, "hdvalue": case["value"]}),
    );
    let after = casa_images::image_history_entries(path).unwrap();
    let added = after
        .strip_prefix(before.as_slice())
        .unwrap_or_else(|| panic!("{context}: edit changed prior history"));
    if case.get("error").is_some() {
        assert_eq!(
            output.status.code(),
            Some(casa_contracts::EXIT_EXECUTION_FAILED),
            "{context}"
        );
        let TaskReply::Failed {
            kind: casa_contracts::TaskFailureKind::Execution,
            message,
            ..
        } = reply
        else {
            panic!("{context}: expected refusal, got {reply:?}");
        };
        assert!(added.is_empty(), "{context}: refusal appended {added:?}");
        return Some(message);
    }

    assert!(output.status.success(), "{context}: {output:?}");
    let value = succeeded(reply);
    assert_eq!(value.to_plain_json(), case["return"], "{context}: return");
    if mode == "get" {
        assert!(added.is_empty(), "{context}: get appended {added:?}");
        return None;
    }
    assert_eq!(value, CasaValue::None, "{context}: edit return");
    let recorded = case["history"].as_array().expect("recorded edit history");
    assert_eq!(added.len(), recorded.len(), "{context}: history count");
    for (entry, line) in added.iter().zip(recorded) {
        let mut expected = line
            .as_str()
            .unwrap()
            .replace("<IMAGE>", &path.display().to_string());
        if expected.starts_with("version: ") {
            expected = format!("version: casa-rs {}", env!("CARGO_PKG_VERSION"));
        } else if let Some((_, dict)) = expected
            .split_once("hdvalue={")
            .filter(|(_, fields)| fields.starts_with("'unit': "))
        {
            // CASA recorded unit, value and an optional third field in insertion
            // order. ParameterValue stores the same fields in key order.
            let (fields, _) = dict.rsplit_once("}, verbose=").unwrap();
            let mut ordered = fields.splitn(3, ", ").collect::<Vec<_>>();
            ordered.sort_unstable();
            expected = expected.replace(fields, &ordered.join(", "));
        }
        assert_eq!(entry.message, expected, "{context}: appended history");
    }
    None
}
