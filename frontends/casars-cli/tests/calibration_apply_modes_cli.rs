// SPDX-License-Identifier: LGPL-3.0-or-later
//! Calibration apply-mode CLI history test moved from `casa-calibration/tests/apply_modes.rs`.

#[path = "../../../libs/casa/casa-calibration/tests/common/mod.rs"]
mod common;

use casa_core::{Complex32, ScalarValue};
use casa_tables::{Table, TableOptions};

#[test]
fn public_applycal_records_all_parameters_including_trial_history() {
    let dir = tempfile::tempdir().unwrap();
    let path = common::create_apply_fixture_ms(dir.path(), false);
    let rows = [0, 1].map(
        |antenna| common::synthetic_tables::SyntheticGainSolutionRow {
            time_seconds: 100.,
            field_id: 0,
            spectral_window_id: 0,
            antenna_id: antenna,
            gains: vec![Complex32::new(2., 0.); 2],
            flags: vec![false; 2],
        },
    );
    let gain = common::synthetic_tables::create_apply_gain_caltable(
        &dir.path().join("gain.gcal"),
        &["TARGET0"],
        &rows,
    );
    let logging_cases = [
        ("calflag", "DEBUG1"),
        ("calflag", "INFO"),
        ("trial", "INFO"),
    ];
    for (index, (mode, threshold)) in logging_cases.into_iter().enumerate() {
        let request = dir.path().join("request.json");
        let log = dir.path().join(format!("{mode}-{threshold}.log"));
        std::fs::write(
            &request,
            serde_json::to_vec(&serde_json::json!({"surface":"applycal","values":{
                "vis":path,"gaintable":[gain],"spw":"0","applymode":mode,"flagbackup":false
            }}))
            .unwrap(),
        )
        .unwrap();
        let start = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs_f64()
            + 40587. * 86400.;
        let output = std::process::Command::new(env!("CARGO_BIN_EXE_calibrate"))
            .arg("--log-table")
            .arg(&log)
            .args([
                "--log-table-priority",
                threshold,
                "--log-stderr-priority",
                "off",
            ])
            .args(["--json-run", request.to_str().unwrap()])
            .current_dir(dir.path())
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let phase = "phase=execute_apply_from_path.drop";
        assert!(!String::from_utf8_lossy(&output.stderr).contains(phase));
        let log = Table::open(TableOptions::new(log)).unwrap();
        let has_apply_profile = (0..log.row_count()).any(|row| {
            let message = log.cell_accessor(row, "MESSAGE").unwrap().scalar().unwrap();
            if !matches!(message, ScalarValue::String(text) if text.contains(phase)) {
                return false;
            }
            let priority = log
                .cell_accessor(row, "PRIORITY")
                .unwrap()
                .scalar()
                .unwrap();
            assert_eq!(priority, &ScalarValue::String("DEBUG1".into()));
            true
        });
        assert_eq!(has_apply_profile, threshold == "DEBUG1");
        let end = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs_f64()
            + 40587. * 86400.;
        let history = Table::open(TableOptions::new(path.join("HISTORY"))).unwrap();
        assert_eq!(history.row_count(), 23 * (index + 1));
        let text = |row, name| match history.cell_accessor(row, name).unwrap().scalar().unwrap() {
            ScalarValue::String(text) => text.clone(),
            _ => panic!("{name}"),
        };
        assert_eq!(text(23 * index, "MESSAGE"), "taskname=applycal");
        assert_eq!(
            text(23 * index + 2, "MESSAGE"),
            format!("vis         = \"{}\"", path.display())
        );
        assert_eq!(text(23 * index + 3, "MESSAGE"), "field       = \"\"");

        assert_eq!(
            text(23 * index + 21, "MESSAGE"),
            format!("applymode   = \"{mode}\"")
        );
        for row in 23 * index..23 * (index + 1) {
            assert_eq!(text(row, "APPLICATION"), "ms");
            assert_eq!(text(row, "ORIGIN"), "applycal");
            assert_eq!(text(row, "PRIORITY"), "INFO");
            assert_eq!(
                history
                    .cell_accessor(row, "OBJECT_ID")
                    .unwrap()
                    .scalar()
                    .unwrap(),
                &ScalarValue::Int32(0)
            );
            let ScalarValue::Float64(time) = history
                .cell_accessor(row, "TIME")
                .unwrap()
                .scalar()
                .unwrap()
            else {
                panic!("TIME")
            };
            assert!(*time >= start - 1. && *time <= end + 1.);
        }
    }
}

#[test]
fn public_applycal_writes_perf_trace_only_when_env_is_set() {
    let dir = tempfile::tempdir().unwrap();
    let path = common::create_apply_fixture_ms(dir.path(), false);
    let rows = [0, 1].map(
        |antenna| common::synthetic_tables::SyntheticGainSolutionRow {
            time_seconds: 100.,
            field_id: 0,
            spectral_window_id: 0,
            antenna_id: antenna,
            gains: vec![Complex32::new(2., 0.); 2],
            flags: vec![false; 2],
        },
    );
    let gain = common::synthetic_tables::create_apply_gain_caltable(
        &dir.path().join("gain.gcal"),
        &["TARGET0"],
        &rows,
    );
    let request = dir.path().join("request.json");
    std::fs::write(
        &request,
        serde_json::to_vec(&serde_json::json!({"surface":"applycal","values":{
            "vis":path,"gaintable":[gain],"spw":"0","applymode":"calflag","flagbackup":false
        }}))
        .unwrap(),
    )
    .unwrap();

    let disabled_dir = dir.path().join("perf-disabled");
    std::fs::create_dir_all(&disabled_dir).unwrap();
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_calibrate"))
        .args(["--json-run", request.to_str().unwrap()])
        .current_dir(dir.path())
        .env_remove("CASA_RS_CALIBRATION_PERF")
        .env("CASA_RS_CALIBRATION_PERF_DIR", &disabled_dir)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(std::fs::read_dir(&disabled_dir).unwrap().count(), 0);

    let enabled_dir = dir.path().join("perf-enabled");
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_calibrate"))
        .args(["--json-run", request.to_str().unwrap()])
        .current_dir(dir.path())
        .env("CASA_RS_CALIBRATION_PERF", "1")
        .env("CASA_RS_CALIBRATION_PERF_DIR", &enabled_dir)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let mut names: Vec<_> = std::fs::read_dir(&enabled_dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    assert_eq!(names.len(), 2, "{names:?}");
    assert!(names[0].starts_with("casa-calibration-perf-") && names[0].ends_with(".jsonl"));
    assert!(names[1].starts_with("casa-calibration-perf-") && names[1].ends_with(".log"));
}

#[test]
fn gaincal_trace_writes_jsonl_and_routes_open_failures_to_warn_sink() {
    let dir = tempfile::tempdir().unwrap();
    let ms = common::create_gain_solve_fixture_ms(
        dir.path(),
        common::synthetic_tables::SyntheticGainFixtureKind::G,
    );
    let trace_file = dir.path().join("gain-trace.jsonl");
    let request = dir.path().join("gaincal.json");
    std::fs::write(
        &request,
        serde_json::to_vec(&serde_json::json!({
            "surface": "gaincal",
            "values": {"vis": ms, "caltable": "trace.gcal", "refant": "0", "minblperant": 2}
        }))
        .unwrap(),
    )
    .unwrap();

    let ok = std::process::Command::new(env!("CARGO_BIN_EXE_calibrate"))
        .args(["gaincal", "--json-run"])
        .arg(&request)
        .current_dir(dir.path())
        .env("CASA_RS_GAIN_TRACE", &trace_file)
        .output()
        .unwrap();
    assert!(
        ok.status.success(),
        "{}",
        String::from_utf8_lossy(&ok.stderr)
    );
    let trace_contents = std::fs::read_to_string(&trace_file).unwrap();
    assert!(trace_contents.contains("\"event\":\"rust_group\""));
    assert!(trace_contents.contains("\"event\":\"rust_solution\""));
    assert!(trace_contents.contains("\"event\":\"rust_phase_solver_iteration\""));

    let bad_trace_dir = dir.path().join("trace-is-dir");
    std::fs::create_dir_all(&bad_trace_dir).unwrap();
    let warn_log = dir.path().join("warn.log");
    let bad_request = dir.path().join("gaincal-warn.json");
    std::fs::write(
        &bad_request,
        serde_json::to_vec(&serde_json::json!({
            "surface": "gaincal",
            "values": {"vis": ms, "caltable": "warn.gcal", "refant": "0", "minblperant": 2}
        }))
        .unwrap(),
    )
    .unwrap();
    let warned = std::process::Command::new(env!("CARGO_BIN_EXE_calibrate"))
        .arg("--log-table")
        .arg(&warn_log)
        .args([
            "--log-table-priority",
            "WARN",
            "--log-stderr-priority",
            "off",
        ])
        .args(["gaincal", "--json-run"])
        .arg(&bad_request)
        .current_dir(dir.path())
        .env("CASA_RS_GAIN_TRACE", &bad_trace_dir)
        .output()
        .unwrap();
    assert!(
        warned.status.success(),
        "{}",
        String::from_utf8_lossy(&warned.stderr)
    );
    let stderr = String::from_utf8_lossy(&warned.stderr);
    assert!(
        !stderr.contains("failed to write gain-solver trace"),
        "{stderr}"
    );
    let log = Table::open(TableOptions::new(warn_log)).unwrap();
    let has_warning = (0..log.row_count()).any(|row| {
        let message = log.cell_accessor(row, "MESSAGE").unwrap().scalar().unwrap();
        let priority = log.cell_accessor(row, "PRIORITY").unwrap().scalar().unwrap();
        matches!(message, ScalarValue::String(text) if text.contains("failed to write gain-solver trace"))
            && priority == &ScalarValue::String("WARN".into())
    });
    assert!(has_warning, "expected gain trace warning in log table");
}
