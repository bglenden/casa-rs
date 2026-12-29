// SPDX-License-Identifier: LGPL-3.0-or-later

use std::fs::File;
use std::path::{Path, PathBuf};

use casa_ms::observation_io::{Msv4Codec, OpenOptions, open};
use casa_ms::{MeasurementSet, MeasurementSetSummaryOutputFormat, MsSelection};
use casa_mstransform::convert::{ConversionOptions, LossKind, PaddingRows, to_msv4};
use casa_plot_data::msexplore::{
    DEFAULT_MAX_PLOT_POINTS, MsAxis, MsColorAxis, MsDataColumn, MsExploreSpec, MsFlagAction,
    MsFlagEditSpec, MsFlagRegion, MsIterationAxis, MsPageExportRange, MsPlotPayload, MsPlotPreset,
    MsPlotSpec, MsScatterPlotPayload, RawSymbolVisibility, build_msexplore_payload,
    build_observation_msexplore_output, build_observation_msexplore_payload,
    build_observation_plotms_output,
};
use flate2::read::GzDecoder;
use tar::Archive;
use tempfile::tempdir;

fn unpack_and_convert_fixture() -> (tempfile::TempDir, PathBuf, PathBuf) {
    let temp = tempdir().expect("tempdir");
    let archive_path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("libs/casacore/casa-ms/tests/fixtures/mssel_test_small.ms.tgz");
    let file = File::open(&archive_path).expect("open fixture archive");
    let mut archive = Archive::new(GzDecoder::new(file));
    archive.unpack(temp.path()).expect("unpack fixture archive");
    let msv2 = temp.path().join("mssel_test_small.ms");
    let msv4 = temp.path().join("mssel_test_small.ps.zarr");
    to_msv4(
        &msv2,
        &msv4,
        &ConversionOptions {
            data_groups: None,
            accept: vec![
                LossKind::Sigma,
                LossKind::Tables,
                LossKind::Defaulted,
                LossKind::RowFlags,
                LossKind::Columns,
            ],
            batch_bytes: 16 << 20,
            workers: 1,
            chunks: [0; 4],
            codec: Msv4Codec::BloscLz4,
            padding: PaddingRows::Flagged,
            creator: "casa-plot-data-test".to_string(),
            creation_date: "2026-11-30T00:00:00+00:00".to_string(),
        },
    )
    .expect("convert fixture to MSv4");
    (temp, msv2, msv4)
}

fn spec_for(path: &Path, plot: MsPlotSpec) -> MsExploreSpec {
    MsExploreSpec {
        ms_path: path.to_path_buf(),
        summary_format: MeasurementSetSummaryOutputFormat::Text,
        selection: MsSelection::default(),
        header_items: Vec::new(),
        page_title: None,
        exprange: MsPageExportRange::Current,
        max_plot_points: DEFAULT_MAX_PLOT_POINTS,
        plots: vec![plot],
    }
}

fn total_points(payload: &MsPlotPayload) -> usize {
    match payload {
        MsPlotPayload::Scatter(s) => s.series.iter().map(|entry| entry.points.len()).sum(),
        MsPlotPayload::ScatterGrid(g) => g
            .panels
            .iter()
            .flat_map(|p| &p.series)
            .map(|entry| entry.points.len())
            .sum(),
        MsPlotPayload::ScatterPage(p) => p
            .items
            .iter()
            .flat_map(|i| &i.plot.series)
            .map(|entry| entry.points.len())
            .sum(),
        MsPlotPayload::ListObs(_) => 0,
    }
}

fn assert_plotted_point(plot: &MsScatterPlotPayload, x: f64, y: f64) {
    assert!(
        plot.series
            .iter()
            .flat_map(|series| &series.points)
            .any(|p| { (p.0 - x).abs() < 1e-4 && (p.1 - y).abs() < 1e-8 }),
        "{} is missing point ({x}, {y})",
        plot.title
    );
}

#[test]
fn msv4_observation_matches_msv2_across_scatter_averaging_and_pages() {
    let (_temp, msv2_path, msv4_path) = unpack_and_convert_fixture();
    let ms = MeasurementSet::open(&msv2_path).expect("open MSv2");
    let obs = open(&msv4_path, &OpenOptions::default()).expect("open MSv4");

    // 1. Amplitude vs Time + collected row metadata.
    let v2_spec = spec_for(
        &msv2_path,
        MsPlotSpec::from_preset(MsPlotPreset::AmplitudeVsTime),
    );
    let v4_spec = spec_for(
        &msv4_path,
        MsPlotSpec::from_preset(MsPlotPreset::AmplitudeVsTime),
    );
    let v2_amp = build_msexplore_payload(&ms, &v2_spec).expect("v2 amp vs time");
    let v4_amp_out =
        build_observation_msexplore_output(obs.as_ref(), &v4_spec, false, None, false, true)
            .expect("v4 amp vs time");
    assert_eq!(total_points(&v2_amp), total_points(&v4_amp_out.payload));
    assert!(!v4_amp_out.rows.is_empty());

    // Compare sorted (x, y) point sets closely.
    let MsPlotPayload::Scatter(v2s) = v2_amp else {
        panic!("expected scatter");
    };
    let MsPlotPayload::Scatter(v4s) = v4_amp_out.payload else {
        panic!("expected scatter");
    };
    let mut p2 = v2s.series[0].points.clone();
    let mut p4 = v4s.series[0].points.clone();
    p2.sort_by(|a, b| a.0.total_cmp(&b.0).then(a.1.total_cmp(&b.1)));
    p4.sort_by(|a, b| a.0.total_cmp(&b.0).then(a.1.total_cmp(&b.1)));
    assert_eq!(p2.len(), p4.len());
    for ((x2, y2), (x4, y4)) in p2.iter().zip(p4.iter()) {
        assert!((x2 - x4).abs() < 1e-6, "time mismatch: {x2} vs {x4}");
        assert!((y2 - y4).abs() < 1e-4, "amp mismatch: {y2} vs {y4}");
    }

    // MAIN row 0 and its first correlation/channel, read with CASA 6.7.6.14.
    // Scan 1 is flagged. The UV length excludes W, and the spectrum has no
    // defined weight cell for this row, so the plot uses its scalar WEIGHT.
    let time = 4_917_926_159.808;
    let amplitude = 0.006_667_839_729_806;
    for (preset, scan, x, y) in [
        (
            MsPlotPreset::AmplitudeVsUvDistance,
            "1",
            2_756.431_302_862,
            amplitude,
        ),
        (MsPlotPreset::WeightVsTime, "1", time, 120_000_000.0),
        (MsPlotPreset::FlagVsTime, "1", time, 1.0),
        (MsPlotPreset::FlagVsTime, "3", 4_917_926_256.0, 0.0),
    ] {
        let mut s = spec_for(&msv4_path, MsPlotSpec::from_preset(preset));
        s.selection.scan = Some(scan.to_string());
        let p = build_observation_msexplore_payload(obs.as_ref(), &s, true, None, true)
            .expect("preset payload");
        let MsPlotPayload::Scatter(plot) = p else {
            panic!("expected scatter for {preset:?}");
        };
        assert_plotted_point(&plot, x, y);
    }

    // 3. Channel + time averaging & color_by = SpectralWindow.
    let mut avg_plot = MsPlotSpec::from_preset(MsPlotPreset::AmplitudeVsFrequency);
    avg_plot.averaging.avgchannel = Some(2);
    avg_plot.averaging.avgtime = Some(60.0);
    avg_plot.color_by = MsColorAxis::SpectralWindow;
    let mut avg_spec = spec_for(&msv4_path, avg_plot);
    avg_spec.selection.scan = Some("3".to_string());
    let avg_payload =
        build_observation_msexplore_payload(obs.as_ref(), &avg_spec, true, None, false)
            .expect("averaged payload");
    let MsPlotPayload::Scatter(avg_plot) = avg_payload else {
        panic!("expected averaged scatter");
    };
    // Baseline 0–9, SPW 1, correlation 0. CASA reads 15 usable times
    // (rows 345, 368, …, 667) for channels 0–1, with equal weights.
    assert_plotted_point(&avg_plot, 86_274_679_999.9, 0.027_881_893_446_415);

    // 4. Iterated grid (Scan) & Stacked page & ListObs preset.
    let mut iter_plot = MsPlotSpec::from_preset(MsPlotPreset::PhaseVsChannel);
    iter_plot.iteration.iteraxis = Some(MsIterationAxis::Scan);
    let iter_payload = build_observation_msexplore_payload(
        obs.as_ref(),
        &spec_for(&msv4_path, iter_plot),
        true,
        None,
        false,
    )
    .expect("iterated payload");
    let MsPlotPayload::ScatterGrid(grid) = iter_payload else {
        panic!("expected a scatter grid");
    };
    // Channel 1 of MAIN row 345 is unflagged and has a negative phase.
    let panel = grid
        .panels
        .iter()
        .find(|panel| panel.key == "scan-3")
        .expect("scan 3 panel");
    assert!(
        panel
            .series
            .iter()
            .flat_map(|series| &series.points)
            .any(|&(x, y)| x == 1.0 && (y - (-0.474_816_038_748)).abs() < 1e-8),
        "scan 3 is missing the channel 1 phase from MAIN row 345"
    );

    let stacked_payload = build_observation_msexplore_payload(
        obs.as_ref(),
        &spec_for(
            &msv4_path,
            MsPlotSpec::from_preset(MsPlotPreset::AmplitudePhaseVsTimeStacked),
        ),
        true,
        None,
        false,
    )
    .expect("stacked payload");
    let MsPlotPayload::ScatterPage(page) = stacked_payload else {
        panic!("expected a scatter page");
    };
    assert_eq!(page.items.len(), 2);
    // First channel of the same scan-3 row, as real and imaginary components.
    let real: f64 = 0.049_229_919_910_431;
    let imaginary: f64 = -0.000_421_724_835_178;
    assert_plotted_point(&page.items[0].plot, 4_917_926_256.0, real.hypot(imaginary));
    assert_plotted_point(
        &page.items[1].plot,
        4_917_926_256.0,
        imaginary.atan2(real).to_degrees(),
    );

    let trial_archive = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("libs/casacore/casa-ms/tests/fixtures/ms_trial/ms_trial.ps.zarr.tgz");
    let trial_dir = tempdir().expect("trial tempdir");
    let trial_file = File::open(&trial_archive).expect("open trial archive");
    let mut trial_tar = Archive::new(GzDecoder::new(trial_file));
    trial_tar
        .unpack(trial_dir.path())
        .expect("unpack trial msv4");
    let trial_msv4 = trial_dir.path().join("ms_trial.ps.zarr");
    let trial_obs = open(&trial_msv4, &OpenOptions::default()).expect("open trial MSv4");

    for preset in [
        MsPlotPreset::AntennaLayout,
        MsPlotPreset::ScanTimeline,
        MsPlotPreset::SpectralWindowCoverage,
    ] {
        let payload = build_observation_msexplore_payload(
            trial_obs.as_ref(),
            &spec_for(&trial_msv4, MsPlotSpec::from_preset(preset)),
            true,
            None,
            false,
        )
        .expect("listobs preset");
        assert!(matches!(payload, MsPlotPayload::ListObs(_)));
    }
}

#[test]
fn uv_symbols_separate_flagged_wavelengths_and_skip_hidden_row_metadata() {
    let (_temp, _msv2_path, path) = unpack_and_convert_fixture();
    let obs = open(&path, &OpenOptions::default()).expect("open MSv4");
    let mut plot = MsPlotSpec::from_preset(MsPlotPreset::UvCoverage);
    plot.preset = None;
    plot.color_by = MsColorAxis::None;
    plot.x_axis = MsAxis::UWave;
    plot.y_axes = vec![MsAxis::VWave];
    let mut spec = spec_for(&path, plot);
    spec.selection.scan = Some("3".into());
    spec.selection.correlation = Some("XX".into());
    // The 64-channel window and the single-channel window share 23 fully
    // flagged baselines. Two more cells are flagged on otherwise clear rows.
    for unflagged in [true, false] {
        let symbols = RawSymbolVisibility {
            unflagged,
            flagged: true,
        };
        let out = build_observation_plotms_output(obs.as_ref(), &spec, symbols, true).unwrap();
        let MsPlotPayload::Scatter(payload) = out.payload else {
            panic!("expected UV scatter")
        };
        assert_eq!(payload.series.len(), 1 + usize::from(unflagged));
        let flagged = payload
            .series
            .iter()
            .find(|s| s.color_group == "flagged")
            .unwrap();
        assert_eq!(flagged.points.len(), 23 * 65 + 2);
        assert_eq!(out.rows.len(), if unflagged { 368 * 2 } else { 23 * 2 + 2 });
        assert!(flagged.provenance.iter().all(|p| p.row < out.rows.len()));
    }
}

#[test]
fn msv4_observation_refuses_unsupported_axes_transforms_and_columns() {
    let (_temp, _msv2_path, msv4_path) = unpack_and_convert_fixture();
    let obs = open(&msv4_path, &OpenOptions::default()).expect("open MSv4");

    for unsupported_y in [MsAxis::Sigma, MsAxis::Row, MsAxis::Feed1, MsAxis::Elevation] {
        let mut plot = MsPlotSpec::from_preset(MsPlotPreset::AmplitudeVsTime);
        plot.y_axes = vec![unsupported_y];
        let err = build_observation_msexplore_payload(
            obs.as_ref(),
            &spec_for(&msv4_path, plot),
            true,
            None,
            false,
        )
        .expect_err("unsupported axis must fail");
        assert!(err.contains("MSv4"), "unexpected error: {err}");
    }

    let mut frame_plot = MsPlotSpec::from_preset(MsPlotPreset::AmplitudeVsFrequency);
    frame_plot.transforms.freqframe = Some("LSRK".to_string());
    let err = build_observation_msexplore_payload(
        obs.as_ref(),
        &spec_for(&msv4_path, frame_plot),
        true,
        None,
        false,
    )
    .expect_err("freqframe should fail");
    assert!(err.contains("MSv4"), "unexpected error: {err}");

    let mut corr_plot = MsPlotSpec::from_preset(MsPlotPreset::AmplitudeVsTime);
    corr_plot.data_column = MsDataColumn::Corrected;
    let err = build_observation_msexplore_payload(
        obs.as_ref(),
        &spec_for(&msv4_path, corr_plot),
        true,
        None,
        false,
    )
    .expect_err("missing corrected group should fail");
    assert!(err.contains("corrected"), "unexpected error: {err}");

    let mut flag_edit_plot = MsPlotSpec::from_preset(MsPlotPreset::AmplitudeVsTime);
    flag_edit_plot.flag_edit = Some(MsFlagEditSpec {
        action: MsFlagAction::Flag,
        region: MsFlagRegion {
            x_min: 0.0,
            x_max: 1.0,
            y_min: 0.0,
            y_max: 1.0,
        },
        plot_index: None,
        panel_key: None,
        extcorr: false,
        extchannel: false,
    });
    let err = build_observation_msexplore_payload(
        obs.as_ref(),
        &spec_for(&msv4_path, flag_edit_plot),
        true,
        None,
        false,
    )
    .expect_err("flag_edit on MSv4 should fail");
    assert!(err.contains("MSv2"), "unexpected error: {err}");
}

#[test]
fn msv4_observation_uvrange_on_non_uv_plot_avgantenna_avgtime_and_msselect_refusal() {
    let (_temp, msv2_path, msv4_path) = unpack_and_convert_fixture();
    let ms = MeasurementSet::open(&msv2_path).expect("open MSv2");
    let obs = open(&msv4_path, &OpenOptions::default()).expect("open MSv4");

    // 1. uvrange must filter non-UV scatter plots (Time vs Amplitude), matching MSv2.
    let uv_all = spec_for(
        &msv4_path,
        MsPlotSpec::from_preset(MsPlotPreset::AmplitudeVsUvDistance),
    );
    let MsPlotPayload::Scatter(uv_scatter) =
        build_observation_msexplore_payload(obs.as_ref(), &uv_all, false, None, false)
            .expect("v4 uvdist scatter")
    else {
        panic!("expected scatter");
    };
    let mut uvs: Vec<f64> = uv_scatter
        .series
        .iter()
        .flat_map(|s| s.points.iter().map(|p| p.0))
        .collect();
    uvs.sort_by(f64::total_cmp);
    let uv_cutoff = uvs[uvs.len() / 2];
    let uv_expr = format!("0~{:.3}m", uv_cutoff);

    let mut uv_v2 = spec_for(
        &msv2_path,
        MsPlotSpec::from_preset(MsPlotPreset::AmplitudeVsTime),
    );
    uv_v2.selection.uvrange = Some(uv_expr.clone());
    let mut uv_v4 = spec_for(
        &msv4_path,
        MsPlotSpec::from_preset(MsPlotPreset::AmplitudeVsTime),
    );
    uv_v4.selection.uvrange = Some(uv_expr);
    let all_v4 = spec_for(
        &msv4_path,
        MsPlotSpec::from_preset(MsPlotPreset::AmplitudeVsTime),
    );

    let p_uv2 = build_msexplore_payload(&ms, &uv_v2).expect("v2 uvrange time/amp");
    let p_uv4 = build_observation_msexplore_output(obs.as_ref(), &uv_v4, false, None, false, false)
        .expect("v4 uvrange time/amp");
    let p_all =
        build_observation_msexplore_output(obs.as_ref(), &all_v4, false, None, false, false)
            .expect("v4 unfiltered time/amp");
    assert_eq!(total_points(&p_uv2), total_points(&p_uv4.payload));
    assert!(total_points(&p_uv4.payload) < total_points(&p_all.payload));
    assert!(p_uv4.min_time_mjd_s.is_some());

    // 2. avgantenna=True (phase vs time) conjugates the second endpoint and matches MSv2.
    let mut ph_plot = MsPlotSpec::from_preset(MsPlotPreset::PhaseVsTime);
    ph_plot.averaging.avgantenna = true;
    ph_plot.averaging.avgtime = Some(60.0);
    let ph_v2 = spec_for(&msv2_path, ph_plot.clone());
    let ph_v4 = spec_for(&msv4_path, ph_plot);

    let out2 = build_msexplore_payload(&ms, &ph_v2).expect("v2 avgantenna");
    let out4 = build_observation_msexplore_payload(obs.as_ref(), &ph_v4, false, None, false)
        .expect("v4 avgantenna");
    assert_eq!(total_points(&out2), total_points(&out4));
    let MsPlotPayload::Scatter(s2) = out2 else {
        panic!("expected scatter");
    };
    let MsPlotPayload::Scatter(s4) = out4 else {
        panic!("expected scatter");
    };
    let mut pts2: Vec<(f64, f64)> = s2
        .series
        .iter()
        .flat_map(|s| s.points.iter().copied())
        .collect();
    let mut pts4: Vec<(f64, f64)> = s4
        .series
        .iter()
        .flat_map(|s| s.points.iter().copied())
        .collect();
    pts2.sort_by(|a, b| a.0.total_cmp(&b.0).then(a.1.total_cmp(&b.1)));
    pts4.sort_by(|a, b| a.0.total_cmp(&b.0).then(a.1.total_cmp(&b.1)));
    assert_eq!(pts2.len(), pts4.len());
    for ((x2, y2), (x4, y4)) in pts2.iter().zip(pts4.iter()) {
        assert!(
            (x2 - x4).abs() < 1e-4,
            "avgtime midpoint mismatch: {x2} vs {x4}"
        );
        assert!(
            (y2 - y4).abs() < 1e-3,
            "avgantenna phase mismatch: {y2} vs {y4}"
        );
    }

    // 3. avgtime + WeightVsTime exercises mean_weight division by sample count, matching MSv2.
    let mut w_plot = MsPlotSpec::from_preset(MsPlotPreset::WeightVsTime);
    w_plot.averaging.avgtime = Some(60.0);
    w_plot.averaging.avgbaseline = true;
    let w_v2 = spec_for(&msv2_path, w_plot.clone());
    let w_v4 = spec_for(&msv4_path, w_plot);
    let w_out2 = build_msexplore_payload(&ms, &w_v2).expect("v2 avg weight");
    let w_out4 = build_observation_msexplore_payload(obs.as_ref(), &w_v4, false, None, false)
        .expect("v4 avg weight");
    let MsPlotPayload::Scatter(ws2) = w_out2 else {
        panic!("expected scatter");
    };
    let MsPlotPayload::Scatter(ws4) = w_out4 else {
        panic!("expected scatter");
    };
    let mut wp2: Vec<(f64, f64)> = ws2
        .series
        .iter()
        .flat_map(|s| s.points.iter().copied())
        .collect();
    let mut wp4: Vec<(f64, f64)> = ws4
        .series
        .iter()
        .flat_map(|s| s.points.iter().copied())
        .collect();
    wp2.sort_by(|a, b| a.0.total_cmp(&b.0).then(a.1.total_cmp(&b.1)));
    wp4.sort_by(|a, b| a.0.total_cmp(&b.0).then(a.1.total_cmp(&b.1)));
    assert_eq!(wp2.len(), wp4.len());
    for ((x2, y2), (x4, y4)) in wp2.iter().zip(wp4.iter()) {
        assert!(
            (x2 - x4).abs() < 1e-4,
            "avg weight time mismatch: {x2} vs {x4}"
        );
        assert!(
            (y2 - y4).abs() < 1e-3,
            "avg weight value mismatch: {y2} vs {y4}"
        );
    }

    // 4. msselect expressions refuse explicitly instead of plotting unselected MSv4 rows.
    let mut taql_spec = spec_for(
        &msv4_path,
        MsPlotSpec::from_preset(MsPlotPreset::AmplitudeVsTime),
    );
    taql_spec.selection.msselect = Some("ANTENNA1 == 0".to_string());
    let err = build_observation_msexplore_payload(obs.as_ref(), &taql_spec, true, None, false)
        .expect_err("msselect on MSv4 must refuse");
    assert!(err.contains("msselect"), "unexpected error: {err}");
}

#[test]
fn antenna2_color_tracks_second_endpoint_in_both_formats() {
    let (_temp, v2, v4) = unpack_and_convert_fixture();
    let ms = MeasurementSet::open(&v2).unwrap();
    let obs = open(&v4, &OpenOptions::default()).unwrap();
    let mut plot = MsPlotSpec::from_preset(MsPlotPreset::AmplitudeVsTime);
    plot.color_by = MsColorAxis::parse("ant2").unwrap();
    let selected = |path: &Path| {
        let mut spec = spec_for(path, plot.clone());
        spec.selection.selectdata = true;
        spec.selection.scan = Some("3".to_string());
        spec
    };
    let second = casa_ms::columns::main_ids::antenna2(ms.main_table());
    let mut expected = std::collections::BTreeMap::new();
    for (index, payload) in [
        build_msexplore_payload(&ms, &selected(&v2)).unwrap(),
        build_observation_msexplore_payload(obs.as_ref(), &selected(&v4), true, None, false)
            .unwrap(),
    ]
    .into_iter()
    .enumerate()
    {
        let MsPlotPayload::Scatter(scatter) = payload else {
            panic!("expected scatter");
        };
        assert!(scatter.series.len() > 1);
        let groups = scatter.series.len();
        assert!(scatter.series.iter().any(|s| s.color_group == "antenna2-9"));
        for series in scatter.series {
            let antenna = series.color_group.strip_prefix("antenna2-").unwrap();
            assert_eq!(series.label, format!("Antenna {antenna}"));
            assert!(!series.points.is_empty());
            if index == 0 {
                assert_eq!(series.points.len(), series.provenance.len());
                for point in series.provenance {
                    assert_eq!(second.get(point.row).unwrap().to_string(), antenna);
                }
                expected.insert(series.color_group, series.points.len());
            } else {
                assert_eq!(expected[&series.color_group], series.points.len());
            }
        }
        assert_eq!(groups, expected.len());
    }
}

#[test]
fn channel_color_tracks_channel_bins_in_both_formats() {
    let (_temp, v2, v4) = unpack_and_convert_fixture();
    let ms = MeasurementSet::open(&v2).unwrap();
    let obs = open(&v4, &OpenOptions::default()).unwrap();
    let mut plot = MsPlotSpec::from_preset(MsPlotPreset::AmplitudeVsTime);
    plot.color_by = MsColorAxis::parse("chan").unwrap();
    let selected = |path: &Path| {
        let mut spec = spec_for(path, plot.clone());
        spec.selection.selectdata = true;
        spec.selection.scan = Some("3".to_string());
        spec
    };
    let mut expected = std::collections::BTreeMap::new();
    for (index, payload) in [
        build_msexplore_payload(&ms, &selected(&v2)).unwrap(),
        build_observation_msexplore_payload(obs.as_ref(), &selected(&v4), true, None, false)
            .unwrap(),
    ]
    .into_iter()
    .enumerate()
    {
        let MsPlotPayload::Scatter(scatter) = payload else {
            panic!("expected scatter");
        };
        assert!(scatter.series.len() > 1);
        let groups = scatter.series.len();
        assert!(scatter.series.iter().any(|s| s.color_group == "channel-0"));
        for series in scatter.series {
            let channel = series.color_group.strip_prefix("channel-").unwrap();
            let ch_num: usize = channel.parse().unwrap();
            assert_eq!(series.label, format!("Channel {channel}"));
            assert!(!series.points.is_empty());
            if index == 0 {
                assert_eq!(series.points.len(), series.provenance.len());
                for point in series.provenance {
                    assert_eq!(point.chan_start, ch_num);
                    assert_eq!(point.chan_end, ch_num + 1);
                }
                expected.insert(series.color_group, series.points.len());
            } else {
                assert_eq!(expected[&series.color_group], series.points.len());
            }
        }
        assert_eq!(groups, expected.len());
    }
}
