// SPDX-License-Identifier: LGPL-3.0-or-later

//! The MeasurementSet task binaries return what CASA 6.7.6's tasks return
//! (#931): the structure of each return is compared with CASA's own,
//! recorded in `resources/casa-compat/casa-6.7.6.14/returns.json` by
//! `tools/casa-compat/record_casa_returns.py`. The CASA values casa-rs does
//! not implement yet are refused before the task starts, naming #978.

#[path = "../../../libs/casacore/casa-ms/tests/common/mod.rs"]
mod common;

#[path = "support/task_routes.rs"]
mod task_routes;

#[path = "support/casa_returns.rs"]
mod recording;

use recording::{casa, describe, entry, succeeded};
use std::path::Path;
use std::process::Command;
use task_routes::{json_run, read_both};

use casa_contracts::CasaValue;
use common::{create_msexplore_fixture_ms, create_msexplore_fixture_ms_with_flags};
use serde_json::{Value, json};

const FLAGMANAGER: &str = env!("CARGO_BIN_EXE_flagmanager");

fn flagmanager(workspace: &Path, vis: &Path, mut values: Value) -> CasaValue {
    values["vis"] = json!(vis);
    succeeded(json_run(FLAGMANAGER, "flagmanager", values, workspace))
}

#[test]
fn vishead_reads_the_fixture_field_via_cli_and_native() {
    let workspace = tempfile::tempdir().unwrap();
    let vis = create_msexplore_fixture_ms(workspace.path());
    for entry in read_both(
        env!("CARGO_BIN_EXE_vishead"),
        "vishead",
        json!({"vis": vis, "mode": "get", "hdkey": "field", "hdindex": "0"}),
        workspace.path(),
    ) {
        assert_eq!(entry[0], "TEST_FIELD");
    }
}

#[test]
fn flagmanager_returns_casas_version_list() {
    let workspace = tempfile::tempdir().unwrap();
    let vis = create_msexplore_fixture_ms_with_flags(workspace.path(), &[]);
    // The recording's sequence: two flagdata backups, then a saved version.
    for action in [
        casa_flagging::FlagDataAction::Flag,
        casa_flagging::FlagDataAction::Unflag,
    ] {
        casa_flagging::flagdata_path(
            &vis,
            &casa_flagging::FlagDataRequest {
                action,
                flagbackup: true,
                ..Default::default()
            },
        )
        .unwrap();
    }
    let saved = flagmanager(
        workspace.path(),
        &vis,
        json!({"mode": "save", "versionname": "v1"}),
    );
    assert_eq!(describe(&saved), casa("flagmanager save"));

    let listed = flagmanager(workspace.path(), &vis, json!({"mode": "list"}));
    assert_eq!(describe(&listed), casa("flagmanager list"));
    let CasaValue::Dict { entries } = &listed else {
        unreachable!()
    };
    let names = entries[..3]
        .iter()
        .map(|version| entry(&version.value, "name").clone())
        .collect::<Vec<_>>();
    assert_eq!(
        names,
        ["flagdata_1", "flagdata_2", "v1"].map(CasaValue::string)
    );
    assert_eq!(
        entry(&listed, "MS"),
        &CasaValue::string(vis.display().to_string())
    );
}

#[test]
fn saving_a_version_name_again_keeps_the_old_version() {
    // Astra's #997 F1: CASA's task renames the version a save would replace
    // to `<name>.old.<seconds>`, so both generations stay restorable.
    let workspace = tempfile::tempdir().unwrap();
    let vis = create_msexplore_fixture_ms_with_flags(workspace.path(), &[]);
    let flagged = || {
        let summary = casa_flagging::flagdata_path(
            &vis,
            &casa_flagging::FlagDataRequest {
                mode: casa_flagging::FlagDataMode::Summary,
                ..Default::default()
            },
        )
        .unwrap();
        CasaValue::float(summary.flagged_samples as f64)
    };
    let save = |comment| {
        flagmanager(
            workspace.path(),
            &vis,
            json!({"mode": "save", "versionname": "v1", "comment": comment}),
        )
    };
    save("first");
    casa_flagging::flagdata_path(
        &vis,
        &casa_flagging::FlagDataRequest {
            flagbackup: false,
            ..Default::default()
        },
    )
    .unwrap();
    let after_manual = flagged();
    assert_ne!(after_manual, CasaValue::float(0.0));
    save("second");

    let listed = flagmanager(workspace.path(), &vis, json!({"mode": "list"}));
    let CasaValue::Dict { entries } = &listed else {
        unreachable!()
    };
    assert_eq!(entries.len(), 3, "two versions and the MS: {listed:?}");
    let CasaValue::String { value: kept } = entry(&entries[0].value, "name") else {
        panic!("{listed:?}")
    };
    let seconds = kept.strip_prefix("v1.old.").expect("the renamed version");
    assert!(seconds.parse::<u64>().is_ok(), "{kept}");
    // casa-rs keeps the old version's own comment; CASA overwrites it.
    assert_eq!(
        entry(&entries[0].value, "comment"),
        &CasaValue::string("first")
    );
    assert_eq!(entry(&entries[1].value, "name"), &CasaValue::string("v1"));
    assert_eq!(
        entry(&entries[1].value, "comment"),
        &CasaValue::string("second")
    );

    let restore = |name: &str| {
        flagmanager(
            workspace.path(),
            &vis,
            json!({"mode": "restore", "versionname": name}),
        )
    };
    restore(kept);
    assert_eq!(flagged(), CasaValue::float(0.0));
    restore("v1");
    assert_eq!(flagged(), after_manual);
}

#[test]
fn flagmanager_binary_emits_json() {
    let temp = tempfile::tempdir().expect("tempdir");
    let ms_path = create_msexplore_fixture_ms(temp.path());
    let flagmanager_output = Command::new(FLAGMANAGER)
        .args([
            "--vis",
            ms_path.to_str().expect("UTF-8 MS path"),
            "--mode",
            "list",
        ])
        .output()
        .expect("run flagmanager");
    assert!(
        flagmanager_output.status.success(),
        "flagmanager stderr: {}",
        String::from_utf8_lossy(&flagmanager_output.stderr)
    );
    let flagmanager_json: serde_json::Value =
        serde_json::from_slice(&flagmanager_output.stdout).expect("flagmanager JSON");
    assert_eq!(flagmanager_json[0]["name"], "main");
}
