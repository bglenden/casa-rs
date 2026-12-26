// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

#[test]
fn preview_flag_edit_selects_one_unique_sample() {
    check_preview_sample(false);
}

#[test]
fn preview_flag_edit_expands_across_correlation_and_channel() {
    check_preview_sample(true);
}

fn check_preview_sample(extend_row: bool) {
    let temp = tempdir().expect("tempdir");
    let ms_path = create_msexplore_fixture_ms_with_flags(temp.path(), &[(2, 1, 4)]);
    let ms = MeasurementSet::open(&ms_path).expect("open fixture");
    let mut spec = MsPlotSpec::from_preset(MsPlotPreset::AmplitudeVsTime);
    // Fixture DATA[2, 1, 3] = 141 - 70.5i. Its neighbor is already flagged.
    let amplitude = 141.0_f64.hypot(70.5);
    spec.flag_edit = Some(MsFlagEditSpec {
        action: MsFlagAction::Flag,
        region: MsFlagRegion {
            x_min: TIME_BASE_SECONDS + 1.9,
            x_max: TIME_BASE_SECONDS + 2.1,
            y_min: amplitude - 0.1,
            y_max: amplitude + 0.1,
        },
        plot_index: None,
        panel_key: None,
        extcorr: extend_row,
        extchannel: extend_row,
    });

    let preview =
        preview_msexplore_flag_edit(&ms, &MsSelection::default(), &spec).expect("preview");
    let expected = if extend_row {
        common::NUM_CORR * common::NUM_CHAN - 1
    } else {
        1
    };
    assert_eq!(preview.matched_points, 1);
    assert_eq!(preview.affected_rows, 1);
    assert_eq!(preview.affected_samples, expected);
    assert_eq!(preview.sample_edits.len(), expected);
    assert_eq!(preview.row_edits.len(), 1);
    assert_eq!(preview.row_edits[0].row, 2);
    assert_eq!(preview.row_edits[0].changed_samples, expected);
    assert!(!preview.row_edits[0].old_flag_row);
    assert_eq!(preview.row_edits[0].new_flag_row, extend_row);
    let mut flags = row_flag_matrix(&ms, 2);
    for edit in &preview.sample_edits {
        assert_eq!(edit.row, 2);
        assert!(!edit.old_flag && edit.new_flag);
        assert!(!flags[(edit.corr, edit.chan)]);
        flags[(edit.corr, edit.chan)] = true;
    }
    for (index, &flag) in flags.indexed_iter() {
        assert_eq!(
            flag,
            extend_row || matches!(index, (1, 3) | (1, 4)),
            "{index:?}"
        );
    }
}

fn first_sample_edit() -> MsFlagEditSpec {
    MsFlagEditSpec {
        action: MsFlagAction::Flag,
        region: MsFlagRegion {
            x_min: TIME_BASE_SECONDS - 0.1,
            x_max: TIME_BASE_SECONDS + 0.1,
            y_min: -0.1,
            y_max: 0.1,
        },
        plot_index: None,
        panel_key: None,
        extcorr: false,
        extchannel: false,
    }
}

fn assert_fixture_flags(ms: &MeasurementSet, expected: impl Fn(usize, usize, usize) -> bool) {
    assert_eq!(ms.row_count(), 4);
    for row in 0..4 {
        let flags = row_flag_matrix(ms, row);
        assert_eq!(flags.dim(), (common::NUM_CORR, common::NUM_CHAN));
        let mut all_flagged = true;
        for ((corr, chan), &flag) in flags.indexed_iter() {
            let want = expected(row, corr, chan);
            assert_eq!(flag, want, "FLAG row {row}, corr {corr}, chan {chan}");
            all_flagged &= want;
        }
        assert_eq!(
            ms.flag_row_column().get(row).unwrap(),
            all_flagged,
            "FLAG_ROW {row}"
        );
    }
}

#[test]
fn apply_flag_edit_updates_flag_cells_and_flag_row() {
    let temp = tempdir().expect("tempdir");
    let ms_path = create_msexplore_fixture_ms(temp.path());
    let mut ms = MeasurementSet::open(&ms_path).expect("open fixture");
    let mut spec = MsPlotSpec::from_preset(MsPlotPreset::AmplitudeVsTime);
    spec.flag_edit = Some(MsFlagEditSpec {
        extcorr: true,
        extchannel: true,
        ..first_sample_edit()
    });

    let preview =
        apply_msexplore_flag_edit(&mut ms, &MsSelection::default(), &spec).expect("apply");
    assert_eq!(
        preview.affected_samples,
        common::NUM_CORR * common::NUM_CHAN
    );
    assert_fixture_flags(&ms, |row, _, _| row == 0);
}

fn cli_preview_and_apply(root: &Path, plot_args: &[&str]) -> serde_json::Value {
    let ms_path = create_msexplore_fixture_ms(root);
    let preview_path = root.join("flag-preview.json");
    let run = |apply: bool| {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_msexplore"));
        cmd.current_dir(root)
            .args(["--format", "json"])
            .args(plot_args)
            .args([
                "--flag-action",
                "flag",
                "--flag-xmin",
                &(TIME_BASE_SECONDS - 0.1).to_string(),
                "--flag-xmax",
                &(TIME_BASE_SECONDS + 0.1).to_string(),
                "--flag-ymin",
                "-0.1",
                "--flag-ymax",
                "0.1",
            ]);
        if apply {
            cmd.args(["--overwrite", "--flag-apply"]);
        }
        let output = cmd
            .arg("--flag-output")
            .arg(&preview_path)
            .arg(&ms_path)
            .output()
            .expect("run msexplore");
        assert!(output.status.success(), "{cmd:?}: {output:?}");

        let ms = MeasurementSet::open(&ms_path).expect("reopen after command");
        assert_fixture_flags(&ms, |r, c, ch| apply && (r, c, ch) == (0, 0, 0));
        serde_json::from_slice::<serde_json::Value>(&std::fs::read(&preview_path).unwrap()).unwrap()
    };
    let preview = run(false);
    assert_eq!(preview["matched_points"], 1);
    assert_eq!(preview["affected_rows"], 1);
    assert_eq!(preview["affected_samples"], 1);
    assert_eq!(
        preview["sample_edits"],
        serde_json::json!([{
            "row": 0, "corr": 0, "chan": 0, "old_flag": false, "new_flag": true
        }])
    );
    std::fs::write(&preview_path, "stale preview").unwrap();
    assert_eq!(run(true), preview);
    preview
}

#[test]
fn cli_flag_preview_is_non_mutating_and_cli_apply_persists_changes() {
    let temp = tempdir().expect("tempdir");
    cli_preview_and_apply(temp.path(), &["--preset", "amplitude_vs_time"]);
}

#[test]
fn cli_flag_selected_applies_to_selected_rows_without_plot_region() {
    let temp = tempdir().expect("tempdir");
    let ms_path = create_msexplore_fixture_ms(temp.path());
    let preview_path = temp.path().join("selected-flag-preview.json");

    let output = Command::new(env!("CARGO_BIN_EXE_msexplore"))
        .current_dir(temp.path())
        .args([
            "--format",
            "json",
            "--overwrite",
            "--scan",
            "2",
            "--flag-action",
            "flag",
            "--flag-selected",
            "--flag-apply",
            "--flag-output",
        ])
        .arg(&preview_path)
        .arg(&ms_path)
        .output()
        .expect("run selected flag apply");
    assert!(output.status.success(), "{output:?}");

    let preview_json: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&preview_path).expect("read preview json"))
            .expect("parse preview json");
    assert_eq!(preview_json["affected_rows"], 1);
    assert_eq!(
        preview_json["affected_samples"],
        common::NUM_CORR * common::NUM_CHAN
    );

    let ms = MeasurementSet::open(&ms_path).expect("reopen after apply");
    assert_fixture_flags(&ms, |row, _, _| row == 1);
    drop(ms);

    // Omitting both report paths must still apply the selected edit.
    let output = Command::new(env!("CARGO_BIN_EXE_msexplore"))
        .current_dir(temp.path())
        .args([
            "--scan",
            "2",
            "--flag-action",
            "unflag",
            "--flag-selected",
            "--flag-apply",
        ])
        .arg(&ms_path)
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let ms = MeasurementSet::open(&ms_path).unwrap();
    assert_fixture_flags(&ms, |_, _, _| false);
}

fn scan_panel(panel_key: Option<&str>) -> MsPlotSpec {
    let mut spec = MsPlotSpec::from_preset(MsPlotPreset::AmplitudeVsTime);
    spec.iteration.iteraxis = Some(MsIterationAxis::Scan);
    spec.flag_edit = Some(MsFlagEditSpec {
        panel_key: panel_key.map(str::to_owned),
        ..first_sample_edit()
    });
    spec
}

#[test]
fn preview_flag_edit_on_iterated_scan_grid_requires_panel_key() {
    let temp = tempdir().expect("tempdir");
    let ms_path = create_msexplore_fixture_ms(temp.path());
    let ms = MeasurementSet::open(&ms_path).expect("open fixture");
    let spec = scan_panel(None);

    let error =
        preview_msexplore_flag_edit(&ms, &MsSelection::default(), &spec).expect_err("error");
    assert!(error.contains("requires panel_key"));
    assert!(error.contains("scan-1"));
    assert!(error.contains("scan-4"));
}

#[test]
fn preview_flag_edit_on_iterated_scan_panel_reports_panel_metadata() {
    let temp = tempdir().expect("tempdir");
    let ms_path = create_msexplore_fixture_ms(temp.path());
    let ms = MeasurementSet::open(&ms_path).expect("open fixture");
    let spec = scan_panel(Some("scan-1"));

    let preview =
        preview_msexplore_flag_edit(&ms, &MsSelection::default(), &spec).expect("preview");
    assert_eq!(preview.panel_key.as_deref(), Some("scan-1"));
    assert_eq!(preview.panel_label.as_deref(), Some("Scan 1"));
    assert_eq!(preview.matched_points, 1);
    assert_eq!(preview.affected_rows, 1);
    assert_eq!(preview.affected_samples, 1);
    assert_eq!(preview.sample_edits[0].row, 0);
}

#[test]
fn apply_flag_edit_on_iterated_scan_panel_updates_only_target_panel_rows() {
    let temp = tempdir().expect("tempdir");
    let ms_path = create_msexplore_fixture_ms(temp.path());
    let mut ms = MeasurementSet::open(&ms_path).expect("open fixture");
    let spec = scan_panel(Some("scan-1"));

    let preview =
        apply_msexplore_flag_edit(&mut ms, &MsSelection::default(), &spec).expect("apply");
    assert_eq!(preview.panel_key.as_deref(), Some("scan-1"));
    assert_eq!(preview.affected_rows, 1);
    assert_eq!(preview.sample_edits[0].row, 0);
    assert_fixture_flags(&ms, |r, c, ch| (r, c, ch) == (0, 0, 0));
}

#[test]
fn cli_flag_preview_on_iterated_scan_panel_includes_panel_key_and_apply_is_selective() {
    let temp = tempdir().expect("tempdir");
    let preview = cli_preview_and_apply(
        temp.path(),
        &[
            "--preset",
            "amplitude_vs_time",
            "--iteraxis",
            "scan",
            "--flag-panel",
            "scan-1",
        ],
    );
    assert_eq!(preview["panel_key"], "scan-1");
    assert_eq!(preview["panel_label"], "Scan 1");
}

fn stacked_page(ms_path: std::path::PathBuf) -> MsExploreSpec {
    MsExploreSpec {
        ms_path,
        summary_format: MeasurementSetSummaryOutputFormat::Text,
        selection: MsSelection::default(),
        header_items: Vec::new(),
        page_title: None,
        exprange: MsPageExportRange::Current,
        max_plot_points: DEFAULT_MAX_PLOT_POINTS,
        plots: vec![MsPlotSpec::from_preset(
            MsPlotPreset::AmplitudePhaseVsTimeStacked,
        )],
    }
}

#[test]
fn preview_flag_edit_on_stacked_page_requires_plot_index() {
    let temp = tempdir().expect("tempdir");
    let ms_path = create_msexplore_fixture_ms(temp.path());
    let ms = MeasurementSet::open(&ms_path).expect("open fixture");
    let explore = stacked_page(ms_path);
    let flag_edit = first_sample_edit();

    let error =
        preview_msexplore_flag_edit_for_request(&ms, &explore, &flag_edit).expect_err("error");
    assert!(error.contains("requires plot_index"));
    assert!(error.contains("0, 1"), "{error}");
}

#[test]
fn preview_flag_edit_on_stacked_page_targets_selected_plot_index() {
    let temp = tempdir().expect("tempdir");
    let ms_path = create_msexplore_fixture_ms(temp.path());
    let ms = MeasurementSet::open(&ms_path).expect("open fixture");
    let explore = stacked_page(ms_path);
    let flag_edit = MsFlagEditSpec {
        plot_index: Some(0),
        ..first_sample_edit()
    };

    let preview =
        preview_msexplore_flag_edit_for_request(&ms, &explore, &flag_edit).expect("preview");
    assert_eq!(preview.plot_index, Some(0));
    assert_eq!(preview.plot_title, "Amplitude vs Time");
    assert_eq!(preview.matched_points, 1);
    assert_eq!(preview.affected_rows, 1);
    assert_eq!(preview.affected_samples, 1);

    // All samples on row 1 have phase atan(-0.5). No amplitude is negative.
    let phase = MsFlagEditSpec {
        plot_index: Some(1),
        region: MsFlagRegion {
            x_min: TIME_BASE_SECONDS + 0.9,
            x_max: TIME_BASE_SECONDS + 1.1,
            y_min: -27.,
            y_max: -26.,
        },
        ..flag_edit
    };
    let preview = preview_msexplore_flag_edit_for_request(&ms, &explore, &phase).unwrap();
    assert_eq!(preview.plot_index, Some(1));
    assert_eq!(preview.plot_title, "Phase vs Time");
    assert_eq!(
        preview.affected_samples,
        common::NUM_CORR * common::NUM_CHAN
    );
    assert_eq!(preview.sample_edits.len(), preview.affected_samples);
    assert!(preview.sample_edits.iter().all(|edit| edit.row == 1));
}

#[test]
fn apply_flag_edit_on_stacked_page_updates_selected_plot_samples() {
    let temp = tempdir().expect("tempdir");
    let ms_path = create_msexplore_fixture_ms(temp.path());
    let mut ms = MeasurementSet::open(&ms_path).expect("open fixture");
    let explore = stacked_page(ms_path);
    let flag_edit = MsFlagEditSpec {
        plot_index: Some(0),
        ..first_sample_edit()
    };

    let preview =
        apply_msexplore_flag_edit_for_request(&mut ms, &explore, &flag_edit).expect("apply");
    assert_eq!(preview.plot_index, Some(0));
    assert_fixture_flags(&ms, |r, c, ch| (r, c, ch) == (0, 0, 0));
}

#[test]
fn cli_flag_preview_on_page_spec_includes_plot_index_and_apply_persists_changes() {
    const PAGE: &str = "flag-page-spec.json";
    let temp = tempdir().expect("tempdir");
    std::fs::write(
        temp.path().join(PAGE),
        serde_json::json!({
            "gridrows": 1,
            "gridcols": 2,
            "plots": [
                {
                    "plotindex": 0,
                    "rowindex": 0,
                    "colindex": 0,
                    "preset": "amplitude_vs_time"
                },
                {
                    "plotindex": 1,
                    "rowindex": 0,
                    "colindex": 1,
                    "preset": "phase_vs_time"
                }
            ]
        })
        .to_string(),
    )
    .expect("write page spec");
    let preview =
        cli_preview_and_apply(temp.path(), &["--page-spec", PAGE, "--flag-plotindex", "0"]);
    assert_eq!(preview["plot_index"], 0);
}
