// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

#[test]
fn flag_edit_single_sample_matches_casa_table_writeback_and_post_edit_plot() {
    check_flag_writeback(false);
}

#[test]
fn flag_edit_extcorr_extchannel_matches_casa_table_writeback_and_post_edit_plot() {
    check_flag_writeback(true);
}

fn flag_edit_copies(root: &Path, suffix: &str) -> Option<(PathBuf, PathBuf, PathBuf)> {
    if !plotms_shared_dataset_available() {
        eprintln!("{}", skip_reason(true));
        return None;
    }
    let source = ngc5921_ms_path().expect("shared ngc5921.ms");
    let rust_copy = root.join(format!("rust-edit{suffix}.ms"));
    let casa_copy = root.join(format!("casa-edit{suffix}.ms"));
    copy_measurement_set(&source, &rust_copy).expect("copy rust ms");
    copy_measurement_set(&source, &casa_copy).expect("copy casa ms");
    Some((source, rust_copy, casa_copy))
}

fn post_edit_casa_points(ms: &Path, axis: &str) -> Vec<(f64, f64)> {
    let export = run_casa_plotms_export_on(
        ms,
        &[
            ("xaxis", "time"),
            ("yaxis", axis),
            ("field", "0"),
            ("spw", "0"),
            ("scan", "1"),
        ],
        "txt",
    )
    .unwrap_or_else(|error| panic!("post-edit CASA {axis} export: {error}"));
    casa_xy_points(std::str::from_utf8(&export.body).expect("decode CASA txt"))
}

fn check_flag_writeback(extend_row: bool) {
    use casa_ms::columns::{main_ids, time_columns::TimeColumn};

    let temp = tempdir().expect("tempdir");
    let Some((source, rust_copy, casa_copy)) = flag_edit_copies(temp.path(), "") else {
        return;
    };

    let selection = MsSelection {
        field: Some("0".to_string()),
        spw: Some("0".to_string()),
        scan: Some("1".to_string()),
        ..Default::default()
    };
    let ms = MeasurementSet::open(&source).expect("open shared ms");
    // In pristine ngc5921.ms the nearest other amplitude at this time is
    // over 7e-5 away. Fix the source before asking the plotter for any points.
    let row = 26;
    let sample = (1, 3);
    let main = ms.main_table();
    assert_eq!(main_ids::field_id(main).get(row).unwrap(), 0);
    assert_eq!(main_ids::scan_number(main).get(row).unwrap(), 1);
    let ddid = main_ids::data_desc_id(main).get(row).unwrap() as usize;
    assert_eq!(
        ms.data_description()
            .unwrap()
            .spectral_window_id(ddid)
            .unwrap(),
        0
    );
    let x = TimeColumn::new(main).get_mjd_seconds(row).unwrap();
    let data = ms.data_column(casa_ms::VisibilityDataColumn::Data).unwrap();
    let ArrayValue::Complex32(values) = data.get(row).unwrap() else {
        panic!("expected complex DATA");
    };
    let value = values[[sample.0, sample.1]];
    let y = f64::from(value.re).hypot(f64::from(value.im));
    let mut planned = flag_matrix_for_row(&ms, row);
    assert!(!ms.flag_row_column().get(row).unwrap() && !planned[sample]);
    let mut expected = planned.clone();
    let changes = if extend_row {
        let changes = expected.iter().filter(|&&flag| !flag).count();
        assert!(changes > 1);
        expected.fill(true);
        changes
    } else {
        expected[sample] = true;
        1
    };
    let flag_row = expected.iter().all(|&flag| flag);
    let mut spec = MsPlotSpec::from_preset(MsPlotPreset::AmplitudeVsTime);
    spec.flag_edit = Some(MsFlagEditSpec {
        action: MsFlagAction::Flag,
        region: MsFlagRegion {
            x_min: x - 1e-6,
            x_max: x + 1e-6,
            y_min: y - 1e-6,
            y_max: y + 1e-6,
        },
        plot_index: None,
        panel_key: None,
        extcorr: extend_row,
        extchannel: extend_row,
    });

    let preview = preview_msexplore_flag_edit(&ms, &selection, &spec).expect("preview");
    assert_eq!(preview.matched_points, 1);
    assert_eq!(preview.affected_rows, 1);
    assert_eq!(preview.affected_samples, changes);
    assert_eq!(
        preview.row_edits,
        [casa_plot_data::msexplore::MsFlagRowEdit {
            row,
            old_flag_row: false,
            new_flag_row: flag_row,
            changed_samples: changes,
        }]
    );
    assert_eq!(preview.sample_edits.len(), changes);
    for edit in &preview.sample_edits {
        assert_eq!(edit.row, row);
        let flag = &mut planned[(edit.corr, edit.chan)];
        assert_eq!((*flag, edit.old_flag, edit.new_flag), (false, false, true));
        *flag = true;
    }
    assert_eq!(
        planned, expected,
        "wrong preview for row {row}, sample {sample:?}"
    );

    let mut rust_ms = MeasurementSet::open(&rust_copy).expect("open rust copy");
    apply_msexplore_flag_edit(&mut rust_ms, &selection, &spec).expect("apply rust edit");
    rust_ms.save().expect("save rust copy");
    drop(rust_ms);
    let saved = MeasurementSet::open(&rust_copy).expect("reopen rust copy");
    assert_eq!(flag_matrix_for_row(&saved, row), expected);
    assert_eq!(
        saved.flag_row_column().get(row).expect("FLAG_ROW"),
        flag_row
    );
    drop(saved);

    apply_casa_flag_preview(&casa_copy, &preview).expect("apply casa edit");
    assert_main_flag_state_equal(&rust_copy, &casa_copy);

    let rust_manifest = run_rust_msexplore_on(
        &rust_copy,
        &[
            "--preset",
            "amplitude_vs_time",
            "--field",
            "0",
            "--spw",
            "0",
            "--scan",
            "1",
        ],
    )
    .expect("run rust post-edit manifest");
    let casa_manifest = post_edit_casa_points(&casa_copy, "amp");
    assert_points_match(&rust_xy_points(&rust_manifest), &casa_manifest);
}

#[test]
fn flag_edit_iterated_scan_panel_matches_casa_table_writeback_and_post_edit_plot() {
    let temp = tempdir().expect("tempdir");
    let Some((source, rust_copy, casa_copy)) = flag_edit_copies(temp.path(), "-iterated") else {
        return;
    };

    let selection = MsSelection {
        field: Some("0".to_string()),
        spw: Some("0".to_string()),
        ..Default::default()
    };
    let region = first_iterated_panel_point_region(
        &source,
        &selection,
        MsPlotPreset::AmplitudeVsTime,
        MsIterationAxis::Scan,
        "scan-1",
    )
    .expect("first iterated point region");
    let mut spec = MsPlotSpec::from_preset(MsPlotPreset::AmplitudeVsTime);
    spec.iteration.iteraxis = Some(MsIterationAxis::Scan);
    spec.flag_edit = Some(MsFlagEditSpec {
        action: MsFlagAction::Flag,
        region,
        plot_index: None,
        panel_key: Some("scan-1".to_string()),
        extcorr: false,
        extchannel: false,
    });

    let preview = preview_msexplore_flag_edit(
        &MeasurementSet::open(&source).expect("open shared ms"),
        &selection,
        &spec,
    )
    .expect("preview");
    assert_eq!(preview.panel_key.as_deref(), Some("scan-1"));
    assert_eq!(preview.affected_samples, 1);
    assert_eq!(preview.affected_rows, 1);

    let mut rust_ms = MeasurementSet::open(&rust_copy).expect("open rust copy");
    apply_msexplore_flag_edit(&mut rust_ms, &selection, &spec).expect("apply rust edit");
    rust_ms.save().expect("save rust copy");

    apply_casa_flag_preview(&casa_copy, &preview).expect("apply casa edit");

    assert_main_flag_state_equal(&rust_copy, &casa_copy);

    let rust_manifest = run_rust_msexplore_on(
        &rust_copy,
        &[
            "--preset",
            "amplitude_vs_time",
            "--field",
            "0",
            "--spw",
            "0",
            "--iteraxis",
            "scan",
        ],
    )
    .expect("run rust post-edit iterated manifest");
    let rust_panels = rust_iterated_xy_points(&rust_manifest);
    let casa_scan1 = post_edit_casa_points(&casa_copy, "amp");

    assert_points_match(
        rust_panels.get("scan-1").expect("rust scan-1 panel"),
        &casa_scan1,
    );
}

#[test]
fn flag_edit_stacked_page_plot_index_matches_casa_table_writeback_and_post_edit_plots() {
    let temp = tempdir().expect("tempdir");
    let Some((source, rust_copy, casa_copy)) = flag_edit_copies(temp.path(), "-stacked") else {
        return;
    };

    let selection = MsSelection {
        field: Some("0".to_string()),
        spw: Some("0".to_string()),
        scan: Some("1".to_string()),
        ..Default::default()
    };
    let region = first_point_region(&source, &selection, MsPlotPreset::AmplitudeVsTime)
        .expect("first point region");
    let explore = MsExploreSpec {
        ms_path: source.clone(),
        summary_format: casa_ms::MeasurementSetSummaryOutputFormat::Text,
        selection: selection.clone(),
        header_items: Vec::new(),
        page_title: None,
        exprange: MsPageExportRange::Current,
        max_plot_points: DEFAULT_MAX_PLOT_POINTS,
        plots: vec![MsPlotSpec::from_preset(
            MsPlotPreset::AmplitudePhaseVsTimeStacked,
        )],
    };
    let flag_edit = MsFlagEditSpec {
        action: MsFlagAction::Flag,
        region,
        plot_index: Some(0),
        panel_key: None,
        extcorr: false,
        extchannel: false,
    };

    let preview = preview_msexplore_flag_edit_for_request(
        &MeasurementSet::open(&source).expect("open shared ms"),
        &explore,
        &flag_edit,
    )
    .expect("preview");
    assert_eq!(preview.plot_index, Some(0));
    assert_eq!(preview.affected_samples, 1);

    let mut rust_ms = MeasurementSet::open(&rust_copy).expect("open rust copy");
    let mut rust_explore = explore.clone();
    rust_explore.ms_path = rust_copy.clone();
    apply_msexplore_flag_edit_for_request(&mut rust_ms, &rust_explore, &flag_edit)
        .expect("apply rust edit");
    rust_ms.save().expect("save rust copy");

    apply_casa_flag_preview(&casa_copy, &preview).expect("apply casa edit");

    assert_main_flag_state_equal(&rust_copy, &casa_copy);

    let rust_manifest = run_rust_msexplore_on(
        &rust_copy,
        &[
            "--preset",
            "amplitude_phase_vs_time_stacked",
            "--field",
            "0",
            "--spw",
            "0",
            "--scan",
            "1",
        ],
    )
    .expect("run rust stacked post-edit manifest");
    let rust_plots = rust_page_points_by_plot(&rust_manifest);
    let casa_amp = post_edit_casa_points(&casa_copy, "amp");
    let casa_phase = post_edit_casa_points(&casa_copy, "phase");

    assert_points_match(rust_plots.get(&0).expect("rust amplitude plot"), &casa_amp);
    assert_points_match(rust_plots.get(&1).expect("rust phase plot"), &casa_phase);
}
