// SPDX-License-Identifier: LGPL-3.0-or-later
//! Regressions for `autocorr=True` in observation-boundary `flagdata` (#3272).

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use casa_core::{ArrayValue, Value};
use casa_ms::MeasurementSet;
use casa_ms::selection::MsSelection;
use tempfile::TempDir;

use super::{run_observation_flagdata, run_observation_program};
use crate::{FlagDataAction, FlagDataMode, FlagDataRequest};

fn extract_fixture(tmp: &Path, name: &str, rel_tgz: &str, ext: &str) -> PathBuf {
    let dir = tmp.join(name);
    fs::create_dir_all(&dir).unwrap();
    let archive = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../casacore/casa-ms/tests/fixtures")
        .join(rel_tgz);
    let status = Command::new("tar")
        .args(["-xzf"])
        .arg(&archive)
        .arg("-C")
        .arg(&dir)
        .status()
        .expect("run tar");
    assert!(status.success(), "tar extract failed for {rel_tgz}");
    fs::read_dir(&dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| {
            path.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.ends_with(ext))
        })
        .unwrap_or_else(|| panic!("no entry ending with {ext} in {}", dir.display()))
}

fn summary_counts(path: &Path, autocorr: bool) -> (u64, u64) {
    let report = run_observation_flagdata(
        path,
        &FlagDataRequest {
            mode: FlagDataMode::Summary,
            casa_row_selection: true,
            autocorr,
            ..FlagDataRequest::default()
        },
        false,
    )
    .unwrap();
    let overall = report.summary.unwrap().overall;
    (overall.flagged, overall.total)
}

fn scan_flagged(path: &Path, scan: &str) -> u64 {
    let report = run_observation_flagdata(
        path,
        &FlagDataRequest {
            mode: FlagDataMode::Summary,
            casa_row_selection: true,
            selection: MsSelection {
                scan: Some(scan.into()),
                ..MsSelection::default()
            },
            ..FlagDataRequest::default()
        },
        false,
    )
    .unwrap();
    report.summary.unwrap().overall.flagged
}

#[cfg(feature = "msv4")]
fn unflag_scan3(path: &Path, autocorr: bool) {
    run_observation_flagdata(
        path,
        &FlagDataRequest {
            mode: FlagDataMode::Manual,
            action: FlagDataAction::Unflag,
            casa_row_selection: true,
            autocorr,
            selection: MsSelection {
                scan: Some("3".into()),
                ..MsSelection::default()
            },
            ..FlagDataRequest::default()
        },
        true,
    )
    .unwrap();
}

#[test]
fn mssel_test_small_unflag_scan3_clears_5982_flags_msv2_and_msv4() {
    let tmp = TempDir::new().unwrap();
    for autocorr in [false, true] {
        // Shipping MSv2 path goes through `flagdata_ms_program` (observation_io::msv2::update
        // does not clear FLAG_ROW when unflagging through the observation boundary).
        let ms = extract_fixture(
            tmp.path(),
            &format!("msv2_{autocorr}"),
            "mssel_test_small.ms.tgz",
            ".ms",
        );
        assert_eq!(summary_counts(&ms, false), (47_842, 137_540));
        let other_before = scan_flagged(&ms, "1");
        crate::flagdata_ms_program(
            MeasurementSet::open(&ms).unwrap(),
            &[FlagDataRequest {
                mode: FlagDataMode::Manual,
                action: FlagDataAction::Unflag,
                casa_row_selection: true,
                autocorr,
                selection: MsSelection {
                    scan: Some("3".into()),
                    ..MsSelection::default()
                },
                ..FlagDataRequest::default()
            }],
            true,
            false,
            None,
        )
        .unwrap();
        assert_eq!(summary_counts(&ms, false), (41_860, 137_540));
        assert_eq!(scan_flagged(&ms, "1"), other_before);

        #[cfg(feature = "msv4")]
        {
            let ps = extract_fixture(
                tmp.path(),
                &format!("msv4_{autocorr}"),
                "ms_trial/mssel_test_small.ps.zarr.tgz",
                ".ps.zarr",
            );
            assert_eq!(summary_counts(&ps, false), (47_842, 137_540));
            let other_before = scan_flagged(&ps, "1");
            unflag_scan3(&ps, autocorr);
            assert_eq!(summary_counts(&ps, false), (41_860, 137_540));
            assert_eq!(scan_flagged(&ps, "1"), other_before);
        }
    }
}

#[cfg(feature = "msv4")]
#[test]
fn mssel_test_small_msv4_backed_list_unflag_autocorr_clears_5982_flags() {
    let tmp = TempDir::new().unwrap();
    let ps = extract_fixture(
        tmp.path(),
        "msv4_backed_list",
        "ms_trial/mssel_test_small.ps.zarr.tgz",
        ".ps.zarr",
    );
    assert_eq!(summary_counts(&ps, false), (47_842, 137_540));
    let other_before = scan_flagged(&ps, "1");
    let reports = run_observation_program(
        &ps,
        &[
            FlagDataRequest {
                mode: FlagDataMode::Manual,
                action: FlagDataAction::Unflag,
                casa_row_selection: true,
                autocorr: true,
                flagbackup: true,
                selection: MsSelection {
                    scan: Some("3".into()),
                    ..MsSelection::default()
                },
                ..FlagDataRequest::default()
            },
            FlagDataRequest {
                mode: FlagDataMode::Summary,
                casa_row_selection: true,
                ..FlagDataRequest::default()
            },
        ],
        true,
    )
    .unwrap();
    let overall = reports[1]
        .as_ref()
        .unwrap()
        .summary
        .as_ref()
        .unwrap()
        .overall;
    assert_eq!((overall.flagged, overall.total), (41_860, 137_540));
    assert_eq!(scan_flagged(&ps, "1"), other_before);
}

#[test]
fn mixed_auto_cross_manual_flag_unflag_and_summary_match_casa() {
    let tmp = TempDir::new().unwrap();
    let ms_path = extract_fixture(tmp.path(), "mixed_auto", "ms_trial/ms_trial.ms.tgz", ".ms");
    {
        let mut ms = MeasurementSet::open(&ms_path).unwrap();
        let mut seen_time_ant = std::collections::BTreeSet::new();
        let mut auto_rows = Vec::new();
        let mut cross_rows = Vec::new();
        for row in 0..ms.row_count() {
            let time_bits = match ms
                .main_table()
                .cell_accessor(row, "TIME")
                .unwrap()
                .value()
                .unwrap()
            {
                Some(Value::Scalar(casa_core::ScalarValue::Float64(t))) => t.to_bits(),
                other => panic!("unexpected TIME cell: {other:?}"),
            };
            let a1_val = ms
                .main_table()
                .cell_accessor(row, "ANTENNA1")
                .unwrap()
                .value()
                .unwrap()
                .unwrap()
                .clone();
            let a1 = match a1_val {
                Value::Scalar(casa_core::ScalarValue::Int32(id)) => id,
                other => panic!("unexpected ANTENNA1 cell: {other:?}"),
            };
            let is_auto = if auto_rows.len() < 5 && seen_time_ant.insert((time_bits, a1)) {
                ms.main_table_mut()
                    .cell_accessor_mut(row, "ANTENNA2")
                    .unwrap()
                    .set(a1_val)
                    .unwrap();
                auto_rows.push(row);
                true
            } else {
                false
            };
            let is_flagged_cross = if !is_auto && cross_rows.len() < 5 {
                cross_rows.push(row);
                true
            } else {
                false
            };
            let mut flag = match ms
                .main_table()
                .cell_accessor(row, "FLAG")
                .unwrap()
                .value()
                .unwrap()
            {
                Some(Value::Array(ArrayValue::Bool(arr))) => arr.clone(),
                other => panic!("unexpected FLAG cell: {other:?}"),
            };
            flag.fill(false);
            let n_corr = flag.shape()[0];
            if is_auto {
                for c in 0..n_corr {
                    flag[[c, 0]] = true;
                }
            } else if is_flagged_cross {
                for c in 0..n_corr {
                    flag[[c, 1]] = true;
                }
            }
            ms.main_table_mut()
                .cell_accessor_mut(row, "FLAG")
                .unwrap()
                .set(Value::Array(ArrayValue::Bool(flag)))
                .unwrap();
        }
        assert_eq!(auto_rows.len(), 5);
        assert_eq!(cross_rows.len(), 5);
        ms.save().unwrap();
    }

    // List-mode summary with autocorr=True filters to the 5 autocorrelation rows.
    assert_eq!(summary_counts(&ms_path, false), (40, 3840));
    assert_eq!(summary_counts(&ms_path, true), (20, 160));

    // Manual Flag with autocorr=True flags ONLY the 5 autocorrelation rows.
    run_observation_flagdata(
        &ms_path,
        &FlagDataRequest {
            mode: FlagDataMode::Manual,
            action: FlagDataAction::Flag,
            casa_row_selection: true,
            autocorr: true,
            spw: Some("0:2".into()),
            selection: MsSelection {
                spw: Some("0:2".into()),
                ..MsSelection::default()
            },
            ..FlagDataRequest::default()
        },
        true,
    )
    .unwrap();
    assert_eq!(summary_counts(&ms_path, false), (60, 3840));
    assert_eq!(summary_counts(&ms_path, true), (40, 160));

    // Manual Unflag with autocorr=True clears cross-baseline flags too.
    run_observation_flagdata(
        &ms_path,
        &FlagDataRequest {
            mode: FlagDataMode::Manual,
            action: FlagDataAction::Unflag,
            casa_row_selection: true,
            autocorr: true,
            spw: Some("0:1".into()),
            selection: MsSelection {
                spw: Some("0:1".into()),
                ..MsSelection::default()
            },
            ..FlagDataRequest::default()
        },
        true,
    )
    .unwrap();
    assert_eq!(summary_counts(&ms_path, false), (40, 3840));
    assert_eq!(summary_counts(&ms_path, true), (40, 160));
}
