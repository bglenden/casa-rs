// SPDX-License-Identifier: LGPL-3.0-or-later

mod ms_plots_support;

use std::fs::File;
use std::path::PathBuf;

use casa_ms::{ListObsOptions, ListObsSummary, MeasurementSet};
use casa_plot_data::plot::{
    ListObsPlotKind, ListObsPlotPayload, build_listobs_plot_payload_from_summary,
    build_listobs_visibility_plot_payload,
};
use ms_plots_support::{
    DEFAULT_COLUMNS, StreamedPlotCase, assert_streamed_plotms_case, prepare_derived_fixture_ms,
    unpack_fixture_ms,
};
use tempfile::tempdir;

#[test]
fn antenna_plot_uses_offset_coordinates_for_real_alma_fixture() {
    let (_temp, ms_path) = unpack_fixture_ms("mssel_test_small.ms.tgz");
    let ms = MeasurementSet::open(&ms_path).expect("open MS");
    let summary = ListObsSummary::from_ms(&ms).expect("summary");

    let spec = ListObsPlotKind::AntennaLayout.default_spec();
    let payload = build_listobs_plot_payload_from_summary(&summary, &spec).expect("plot payload");
    let ListObsPlotPayload::AntennaLayout(payload) = payload else {
        panic!("expected antenna layout payload");
    };

    assert_eq!(payload.x_label, "East Offset (m)");
    assert_eq!(payload.y_label, "North Offset (m)");
    assert!(
        payload
            .antennas
            .iter()
            .any(|point| point.x.abs() > 1.0 || point.y.abs() > 1.0)
    );
}

#[test]
fn curated_visibility_plots_build_stable_payloads_from_real_fixture() {
    let (_temp, ms_path) = unpack_fixture_ms("mssel_test_small_multifield_spw.ms.tgz");
    let ms = MeasurementSet::open(&ms_path).expect("open MS");
    let options = ListObsOptions {
        field: Some("NGC4826-F3".to_string()),
        spw: Some("5".to_string()),
        ..ListObsOptions::default()
    };

    // CASA 6.7.6.14 table reader, MAIN row 4770 in field 5 / SPW 5.
    // The ordinate is abs/arg of the mean of the unflagged complex channels.
    let time = 4_399_416_464.249_613;
    let amplitude = 0.659_141_245_157;
    let cases = [
        (
            ListObsPlotKind::AmplitudeVsTime,
            "Time (MJD seconds)",
            "Amplitude",
            None,
            "field-5",
            "NGC4826-F3",
            (time, amplitude),
        ),
        (
            ListObsPlotKind::PhaseVsTime,
            "Time (MJD seconds)",
            "Phase (deg)",
            Some((-180.0, 180.0)),
            "field-5",
            "NGC4826-F3",
            (time, -26.756_903_568_173),
        ),
        (
            ListObsPlotKind::AmplitudeVsUvDistance,
            "UV Distance (m)",
            "Amplitude",
            None,
            "spw-5",
            "",
            (12.103_166_921_869, amplitude),
        ),
    ];

    for (kind, x_label, y_label, fixed_y_bounds, color_group, expected_label, (x, y)) in cases {
        let spec = kind.default_spec();
        let payload = build_listobs_visibility_plot_payload(&ms, &options, &spec)
            .expect("visibility plot payload");
        let ListObsPlotPayload::VisibilityScatter(payload) = payload else {
            panic!("expected visibility scatter payload");
        };

        assert_eq!(payload.kind, kind);
        assert_eq!(payload.x_label, x_label);
        assert_eq!(payload.y_label, y_label);
        assert_eq!(payload.fixed_y_bounds, fixed_y_bounds);
        assert_eq!(payload.series.len(), 1);
        assert_eq!(payload.series[0].color_group, color_group);
        assert_eq!(payload.series[0].label, expected_label);
        let points = &payload.series[0].points;
        assert!(points.len() > 1);
        assert!(
            points
                .iter()
                .any(|p| (p.0 - x).abs() < 1e-6 && (p.1 - y).abs() < 1e-8),
            "{kind:?} is missing the point ({x}, {y}) from MAIN row 4770"
        );
        assert!(payload.summary.contains("Rows="));
        assert!(payload.summary.contains("Points="));
        assert!(payload.summary.contains("Data column=data"));
    }
}

#[test]
fn tied_windows_share_correlation_panels_after_spectral_averaging() {
    use casa_core::{ArrayValue, ScalarValue, Value};
    use casa_ms::{MeasurementSetSummaryOutputFormat, MsSelection};
    use casa_plot_data::msexplore::*;
    use casa_tables::{Table, TableOptions};
    let (_temp, path) = unpack_fixture_ms("ms_trial/ms_trial.ms.tgz");
    // Two windows share both integration times but use opposite slot orders.
    for name in ["SPECTRAL_WINDOW", "POLARIZATION", "DATA_DESCRIPTION"] {
        let sub = path.join(name);
        let mut table = Table::open(TableOptions::new(&sub)).unwrap();
        let row = table.rows().unwrap()[0].clone();
        table.add_row(row).unwrap();
        if name == "POLARIZATION" {
            for column in ["CORR_TYPE", "CORR_PRODUCT"] {
                let ArrayValue::Int32(mut codes) = table
                    .cell_accessor(0, column)
                    .unwrap()
                    .array()
                    .unwrap()
                    .clone()
                else {
                    panic!()
                };
                codes.invert_axis(ndarray::Axis(codes.ndim() - 1));
                table
                    .cell_accessor_mut(0, column)
                    .unwrap()
                    .set(Value::Array(ArrayValue::Int32(codes)))
                    .unwrap();
            }
        } else if name == "DATA_DESCRIPTION" {
            for column in ["POLARIZATION_ID", "SPECTRAL_WINDOW_ID"] {
                table
                    .cell_accessor_mut(1, column)
                    .unwrap()
                    .set(Value::Scalar(ScalarValue::Int32(1)))
                    .unwrap();
            }
        }
        table.save(TableOptions::new(&sub)).unwrap();
    }
    {
        let mut table = Table::open(TableOptions::new(&path)).unwrap();
        let remove = (0..table.row_count())
            .filter(|&r| r != 0 && r != 10)
            .collect::<Vec<_>>();
        table.remove_rows(&remove).unwrap();
        for r in 0..2 {
            let row = table.rows().unwrap()[r].clone();
            table.add_row(row).unwrap();
            table
                .cell_accessor_mut(r + 2, "DATA_DESC_ID")
                .unwrap()
                .set(Value::Scalar(ScalarValue::Int32(1)))
                .unwrap();
        }
        table.save(TableOptions::new(&path)).unwrap();
    }
    let ms = MeasurementSet::open(&path).unwrap();
    let mut plot = MsPlotSpec::from_preset(MsPlotPreset::AmplitudeVsChannel);
    plot.averaging.avgspw = true;
    plot.color_by = MsColorAxis::None;
    plot.iteration.iteraxis = Some(MsIterationAxis::Correlation);
    let spec = MsExploreSpec {
        ms_path: path,
        summary_format: MeasurementSetSummaryOutputFormat::Text,
        selection: MsSelection {
            spw: Some("0:1,1:1".into()),
            correlation: Some("XX,YY".into()),
            ..Default::default()
        },
        header_items: vec![],
        page_title: None,
        exprange: MsPageExportRange::All,
        max_plot_points: 1000,
        plots: vec![plot],
    };
    let (payload, _) =
        build_uncalibrated_plotms_payload(&ms, &spec, DEFAULT_COLUMNS, false, None, false).unwrap();
    let MsPlotPayload::ScatterGrid(grid) = payload else {
        panic!("expected iterated grid")
    };
    assert_eq!(grid.panels[0].label, "XX");
    for panel in grid.panels {
        assert_eq!(
            panel.series.iter().map(|s| s.points.len()).sum::<usize>(),
            2,
            "{}",
            panel.label
        );
    }
}

#[test]
fn calibrated_channels_follow_iterator_then_channel_then_correlation() {
    use casa_ms::{MeasurementSetSummaryOutputFormat, MsSelection};
    use casa_plot_data::msexplore::*;
    let (_temp, path) = unpack_fixture_ms("ms_trial/ms_trial.ms.tgz");
    let ms = MeasurementSet::open(&path).unwrap();
    let table = ms.main_table();
    let row_order: Vec<_> = (0..table.row_count()).collect();
    let rows = row_order
        .iter()
        .map(|&row| {
            let cell = |name: &str| {
                table
                    .cell_accessor(row, name)
                    .unwrap()
                    .array()
                    .unwrap()
                    .clone()
            };
            (
                row,
                PlotMsCalibratedRow {
                    corrected_data: cell("DATA"),
                    flags: casa_core::ArrayValue::Bool(ndarray::ArrayD::from_elem(
                        ndarray::IxDyn(&[4, 8]),
                        false,
                    )),
                    weight: cell("WEIGHT"),
                    weight_spectrum: None,
                },
            )
        })
        .collect();
    let calibration = PlotMsCalibration {
        row_order,
        rows,
        channels: Default::default(),
        x_data_column: None,
    };
    let mut plot = MsPlotSpec::from_preset(MsPlotPreset::AmplitudeVsChannel);
    plot.data_column = MsDataColumn::Corrected;
    plot.color_by = MsColorAxis::None;
    let spec = MsExploreSpec {
        ms_path: path,
        summary_format: MeasurementSetSummaryOutputFormat::Text,
        selection: MsSelection {
            spw: Some("0".into()),
            correlation: Some("XX,YY".into()),
            ..Default::default()
        },
        header_items: vec![],
        page_title: None,
        exprange: MsPageExportRange::All,
        max_plot_points: 5000,
        plots: vec![plot],
    };
    let MsPlotPayload::Scatter(scatter) =
        build_calibrated_plotms_payload(&ms, &spec, &calibration, None).unwrap()
    else {
        panic!("expected scatter")
    };
    assert_eq!(scatter.series.len(), 1);
    let series = &scatter.series[0];
    assert_eq!(series.points.len(), 1920);
    assert_eq!(series.provenance.len(), series.points.len());
    for (i, point) in series.provenance.iter().enumerate() {
        assert_eq!(
            (point.row, point.chan_start, point.corr),
            (i / 16, i / 2 % 8, i % 2 * 3),
            "sample {i}"
        );
        assert_eq!(series.points[i].0, point.chan_start as f64);
    }
}

#[test]
#[ignore = "requires CASA test data measurementset/vla/ngc5921.ms"]
fn mixed_uvw_time_and_channel_average_keeps_one_geometric_pair_per_baseline() {
    use casa_ms::{MeasurementSetSummaryOutputFormat, MsSelection};
    use casa_plot_data::msexplore::*;
    let path = PathBuf::from(std::env::var_os("CASA_RS_TESTDATA_ROOT").unwrap())
        .join("measurementset/vla/ngc5921.ms");
    let ms = MeasurementSet::open(&path).unwrap();
    let mut plot = MsPlotSpec::from_preset(MsPlotPreset::AmplitudeVsTime);
    plot.x_axis = MsAxis::U;
    plot.y_axes = vec![MsAxis::V, MsAxis::Amplitude];
    plot.color_by = MsColorAxis::None;
    plot.averaging.avgtime = Some(60.);
    plot.averaging.avgchannel = Some(64);
    let spec = MsExploreSpec {
        ms_path: path,
        summary_format: MeasurementSetSummaryOutputFormat::Text,
        selection: MsSelection {
            correlation: Some("RR,LL".into()),
            ..Default::default()
        },
        header_items: vec![],
        page_title: None,
        exprange: MsPageExportRange::All,
        max_plot_points: 100000,
        plots: vec![plot],
    };
    let (payload, _) =
        build_uncalibrated_plotms_payload(&ms, &spec, DEFAULT_COLUMNS, false, None, false).unwrap();
    let MsPlotPayload::Scatter(plot) = payload else {
        panic!("expected scatter")
    };
    let counts = plot
        .series
        .iter()
        .map(|s| s.points.len())
        .collect::<Vec<_>>();
    assert_eq!(counts, [18144, 36288]);
    // CASA PlotMS 2.9.1 exports a single geometric position per averaged
    // baseline and two parallel-hand amplitudes at that same U coordinate.
    let geometry = &plot.series[0];
    let amplitudes = &plot.series[1];
    for ((u, _), pair) in geometry
        .points
        .iter()
        .zip(amplitudes.points.as_chunks::<2>().0)
    {
        assert_eq!((*u, *u), (pair[0].0, pair[1].0));
    }
    assert_eq!(
        geometry.provenance.iter().filter(|p| p.corr == 1).count(),
        9067
    );
    for (pair, expected) in [
        (geometry.points[875], (46.0622, -215.055)),
        (amplitudes.points[875], (241.571, 1.21866)),
    ] {
        assert!((pair.0 - expected.0).abs() < 0.001 && (pair.1 - expected.1).abs() < 0.001);
    }
}

#[test]
fn streamed_spectra_keep_observations_and_every_selected_point() {
    use casa_core::{ScalarValue, Value};
    use casa_ms::{MeasurementSetSummaryOutputFormat, MsSelection};
    use casa_plot_data::{PlotArrayDtype, PlotLayerData, msexplore::*};
    use casa_tables::{Table, TableOptions};
    let (temp, path) = unpack_fixture_ms("ms_trial/ms_trial.ms.tgz");
    // Two identical spectra in each of two observations. Even an interval
    // spanning all scans may only average the rows within each observation.
    let mut table = Table::open(TableOptions::new(&path)).unwrap();
    let remove = (1..table.row_count()).collect::<Vec<_>>();
    table.remove_rows(&remove).unwrap();
    let row = table.rows().unwrap()[0].clone();
    for r in 1..4 {
        table.add_row(row.clone()).unwrap();
        table
            .cell_accessor_mut(r, "OBSERVATION_ID")
            .unwrap()
            .set(Value::Scalar(ScalarValue::Int32((r / 2) as i32)))
            .unwrap();
    }
    table.save(TableOptions::new(&path)).unwrap();
    drop(table);
    let ms = MeasurementSet::open(&path).unwrap();
    let mut plot = MsPlotSpec::from_preset(MsPlotPreset::AmplitudeVsChannel);
    plot.color_by = MsColorAxis::None;
    plot.averaging.avgtime = Some(1e8);
    plot.averaging.avgscan = true;
    plot.iteration.iteraxis = Some(MsIterationAxis::SpectralWindow);
    let spec = MsExploreSpec {
        ms_path: path,
        summary_format: MeasurementSetSummaryOutputFormat::Text,
        selection: MsSelection {
            spw: Some("0:1~3".into()),
            correlation: Some("XX,YY".into()),
            ..Default::default()
        },
        header_items: vec![],
        page_title: None,
        exprange: MsPageExportRange::All,
        max_plot_points: usize::MAX,
        plots: vec![plot],
    };
    let (inline, _) =
        build_uncalibrated_plotms_payload(&ms, &spec, DEFAULT_COLUMNS, false, None, false).unwrap();
    let MsPlotPayload::ScatterGrid(grid) = inline else {
        panic!("missing spectral panels")
    };
    let points = &grid.panels[0].series[0].points;
    assert_eq!(points.len(), 12);
    let dest = temp.path().join("coordinates");
    File::create(&dest).unwrap();
    let figure = build_uncalibrated_plotms_figure(
        &ms,
        &spec,
        DEFAULT_COLUMNS,
        false,
        None,
        false,
        Some(&dest),
    )
    .unwrap();
    let [panel] = figure.spectra.as_slice() else {
        panic!("missing panel spectra")
    };
    let [PlotLayerData::Points { x, y }] = panel.as_slice() else {
        panic!("missing binary coordinates")
    };
    assert_eq!((x.offset_bytes, y.offset_bytes), (0, 8));
    for axis in [x, y] {
        assert_eq!(axis.dtype, PlotArrayDtype::F64Le);
        assert_eq!(axis.strides_bytes, [16]);
        assert_eq!(axis.shape, [12]);
    }
    let bytes = std::fs::read(dest).unwrap();
    assert_eq!(bytes.len(), 16 * points.len());
    for (pair, &(x, y)) in bytes.as_chunks::<16>().0.iter().zip(points) {
        assert!(x.is_finite() && y.is_finite());
        assert_eq!(pair[..8], x.to_le_bytes());
        assert_eq!(pair[8..], y.to_le_bytes());
    }
}

#[test]
fn streamed_figures_match_inline_averaged_scatter_across_axes_and_colors() {
    use casa_plot_data::msexplore::*;

    let (temp, path) = unpack_fixture_ms("ms_trial/ms_trial.ms.tgz");
    let ms = MeasurementSet::open(&path).unwrap();
    let cases = [
        StreamedPlotCase {
            name: "freq_amp_color_corr_spw",
            x_axis: MsAxis::Frequency,
            y_axis: MsAxis::Amplitude,
            avgtime: Some(60.0),
            color_by: MsColorAxis::Correlation,
            iteraxis: Some(MsIterationAxis::SpectralWindow),
            x_scale: 1e9,
            ..Default::default()
        },
        StreamedPlotCase {
            name: "freq_amp_color_corr_flat",
            x_axis: MsAxis::Frequency,
            y_axis: MsAxis::Amplitude,
            avgtime: Some(60.0),
            color_by: MsColorAxis::Correlation,
            x_scale: 1e9,
            ..Default::default()
        },
        StreamedPlotCase {
            name: "freq_phase_avgbl_color_corr",
            x_axis: MsAxis::Frequency,
            y_axis: MsAxis::Phase,
            avgtime: Some(60.0),
            avgbaseline: true,
            color_by: MsColorAxis::Correlation,
            x_scale: 1e9,
            ..Default::default()
        },
        StreamedPlotCase {
            name: "freq_phase_avgbl_spw",
            x_axis: MsAxis::Frequency,
            y_axis: MsAxis::Phase,
            avgtime: Some(60.0),
            avgbaseline: true,
            color_by: MsColorAxis::Correlation,
            iteraxis: Some(MsIterationAxis::SpectralWindow),
            x_scale: 1e9,
            ..Default::default()
        },
        StreamedPlotCase {
            name: "uvwave_amp_xx",
            x_axis: MsAxis::UvWave,
            y_axis: MsAxis::Amplitude,
            avgtime: Some(30.0),
            corr: Some("XX"),
            ..Default::default()
        },
        StreamedPlotCase {
            name: "uvdist_amp",
            x_axis: MsAxis::UvDistance,
            y_axis: MsAxis::Amplitude,
            avgtime: Some(30.0),
            ..Default::default()
        },
        StreamedPlotCase {
            name: "chan_amp_color_spw",
            x_axis: MsAxis::Channel,
            y_axis: MsAxis::Amplitude,
            avgtime: Some(60.0),
            color_by: MsColorAxis::SpectralWindow,
            iteraxis: Some(MsIterationAxis::SpectralWindow),
            ..Default::default()
        },
        StreamedPlotCase {
            name: "raw_freq_amp",
            x_axis: MsAxis::Frequency,
            y_axis: MsAxis::Amplitude,
            x_scale: 1e9,
            ..Default::default()
        },
        StreamedPlotCase {
            name: "raw_freq_amp_color_corr",
            x_axis: MsAxis::Frequency,
            y_axis: MsAxis::Amplitude,
            color_by: MsColorAxis::Correlation,
            x_scale: 1e9,
            ..Default::default()
        },
        StreamedPlotCase {
            name: "raw_time_amp_avgchan4_color_field",
            x_axis: MsAxis::Time,
            y_axis: MsAxis::Amplitude,
            avgchannel: Some(4),
            color_by: MsColorAxis::Field,
            clock_labels: true,
            ..Default::default()
        },
        StreamedPlotCase {
            name: "raw_freq_phase_avgchan4_spw",
            x_axis: MsAxis::Frequency,
            y_axis: MsAxis::Phase,
            avgchannel: Some(4),
            iteraxis: Some(MsIterationAxis::SpectralWindow),
            x_scale: 1e9,
            ..Default::default()
        },
        StreamedPlotCase {
            name: "raw_uvwave_amp_xx",
            x_axis: MsAxis::UvWave,
            y_axis: MsAxis::Amplitude,
            corr: Some("XX"),
            ..Default::default()
        },
    ];
    for case in cases {
        assert_streamed_plotms_case(&ms, &path, temp.path(), case);
    }
}

#[test]
fn streamed_derived_data_and_c64_columns_match_inline() {
    use casa_plot_data::msexplore::*;

    let temp = tempdir().unwrap();
    let data_only_path =
        prepare_derived_fixture_ms(temp.path(), "data_model.ms", false, false, true);
    let c64_path = prepare_derived_fixture_ms(temp.path(), "c64_model.ms", false, true, false);
    let ms_data = MeasurementSet::open(&data_only_path).unwrap();
    let ms_c64 = MeasurementSet::open(&c64_path).unwrap();

    // The 3C75 DATA / MODEL_DATA cases include a zero denominator.
    for case in [
        StreamedPlotCase {
            name: "ext_data_div_model_uvdist_amp_xx",
            data_column: MsDataColumn::DataDivModel,
            extended_derived: true,
            x_axis: MsAxis::UvDistance,
            y_axis: MsAxis::Amplitude,
            avgtime: Some(30.0),
            corr: Some("XX"),
            check_stream_bounds: true,
            ..Default::default()
        },
        StreamedPlotCase {
            name: "ext_data_div_model_uvdist_amp_xy",
            data_column: MsDataColumn::DataDivModel,
            extended_derived: true,
            x_axis: MsAxis::UvDistance,
            y_axis: MsAxis::Amplitude,
            avgtime: Some(30.0),
            corr: Some("XY"),
            check_stream_bounds: true,
            ..Default::default()
        },
        StreamedPlotCase {
            name: "ext_data_div_model_uvdist_phase",
            data_column: MsDataColumn::DataDivModel,
            extended_derived: true,
            x_axis: MsAxis::UvDistance,
            y_axis: MsAxis::Phase,
            avgtime: Some(30.0),
            color_by: MsColorAxis::Correlation,
            check_stream_bounds: true,
            ..Default::default()
        },
        StreamedPlotCase {
            name: "nonext_data_div_model_uvdist_zero_denom",
            data_column: MsDataColumn::DataDivModel,
            extended_derived: false,
            x_axis: MsAxis::UvDistance,
            y_axis: MsAxis::Amplitude,
            avgtime: Some(30.0),
            corr: Some("XX"),
            check_stream_bounds: true,
            ..Default::default()
        },
        StreamedPlotCase {
            name: "nonext_data_minus_model_freq_avgbl",
            data_column: MsDataColumn::DataMinusModel,
            extended_derived: false,
            x_axis: MsAxis::Frequency,
            y_axis: MsAxis::Amplitude,
            avgtime: Some(60.0),
            avgbaseline: true,
            color_by: MsColorAxis::Correlation,
            x_scale: 1e9,
            check_stream_bounds: true,
            ..Default::default()
        },
        StreamedPlotCase {
            name: "raw_data_div_model_time_clock_zero_denom",
            data_column: MsDataColumn::DataDivModel,
            extended_derived: false,
            x_axis: MsAxis::Time,
            y_axis: MsAxis::Amplitude,
            corr: Some("XX"),
            clock_labels: true,
            check_stream_bounds: true,
            ..Default::default()
        },
        StreamedPlotCase {
            name: "raw_data_div_model_time_avgchan4_clock",
            data_column: MsDataColumn::DataDivModel,
            extended_derived: false,
            x_axis: MsAxis::Time,
            y_axis: MsAxis::Amplitude,
            avgchannel: Some(4),
            color_by: MsColorAxis::Field,
            clock_labels: true,
            check_stream_bounds: true,
            ..Default::default()
        },
        StreamedPlotCase {
            name: "raw_data_minus_model_uvwave_real",
            data_column: MsDataColumn::DataMinusModel,
            extended_derived: false,
            x_axis: MsAxis::UvWave,
            y_axis: MsAxis::Real,
            corr: Some("XX"),
            check_stream_bounds: true,
            ..Default::default()
        },
        StreamedPlotCase {
            name: "raw_data_minus_model_freq_real_avgchan4",
            data_column: MsDataColumn::DataMinusModel,
            extended_derived: false,
            x_axis: MsAxis::Frequency,
            y_axis: MsAxis::Real,
            avgchannel: Some(4),
            corr: Some("XX"),
            x_scale: 1e9,
            check_stream_bounds: true,
            ..Default::default()
        },
    ] {
        assert_streamed_plotms_case(&ms_data, &data_only_path, temp.path(), case);
    }

    for case in [
        StreamedPlotCase {
            name: "c64_fallback_ext_data_div_model_uvdist",
            data_column: MsDataColumn::DataDivModel,
            extended_derived: true,
            x_axis: MsAxis::UvDistance,
            y_axis: MsAxis::Amplitude,
            avgtime: Some(30.0),
            corr: Some("XX"),
            check_stream_bounds: true,
            ..Default::default()
        },
        StreamedPlotCase {
            name: "c64_fallback_raw_data_div_model_time_clock",
            data_column: MsDataColumn::DataDivModel,
            extended_derived: false,
            x_axis: MsAxis::Time,
            y_axis: MsAxis::Amplitude,
            corr: Some("XX"),
            clock_labels: true,
            check_stream_bounds: true,
            ..Default::default()
        },
    ] {
        assert_streamed_plotms_case(&ms_c64, &c64_path, temp.path(), case);
    }
}

#[test]
fn streamed_derived_dual_weight_columns_match_inline() {
    use casa_plot_data::msexplore::*;

    let temp = tempdir().unwrap();
    let full_path = prepare_derived_fixture_ms(temp.path(), "full_model.ms", true, false, false);
    let ms_full = MeasurementSet::open(&full_path).unwrap();

    for case in [
        StreamedPlotCase {
            name: "dual_weight_ext_data_div_model_uvdist",
            data_column: MsDataColumn::DataDivModel,
            extended_derived: true,
            x_axis: MsAxis::UvDistance,
            y_axis: MsAxis::Amplitude,
            avgtime: Some(30.0),
            corr: Some("XX"),
            check_stream_bounds: true,
            ..Default::default()
        },
        StreamedPlotCase {
            name: "dual_weight_ext_corrected_div_model_uvdist",
            data_column: MsDataColumn::CorrectedDivModel,
            extended_derived: true,
            x_axis: MsAxis::UvDistance,
            y_axis: MsAxis::Amplitude,
            avgtime: Some(30.0),
            corr: Some("XX"),
            check_stream_bounds: true,
            ..Default::default()
        },
        StreamedPlotCase {
            name: "dual_weight_ext_residual_uvdist_amp",
            data_column: MsDataColumn::CorrectedMinusModel,
            extended_derived: true,
            x_axis: MsAxis::UvDistance,
            y_axis: MsAxis::Amplitude,
            avgtime: Some(30.0),
            corr: Some("XX"),
            check_stream_bounds: true,
            ..Default::default()
        },
        StreamedPlotCase {
            name: "dual_weight_ext_data_minus_model_chan_phase",
            data_column: MsDataColumn::DataMinusModel,
            extended_derived: true,
            x_axis: MsAxis::Channel,
            y_axis: MsAxis::Phase,
            avgtime: Some(60.0),
            color_by: MsColorAxis::Correlation,
            check_stream_bounds: true,
            ..Default::default()
        },
        StreamedPlotCase {
            name: "dual_weight_nonext_residual_uvwave",
            data_column: MsDataColumn::CorrectedMinusModel,
            extended_derived: false,
            x_axis: MsAxis::UvWave,
            y_axis: MsAxis::Amplitude,
            avgtime: Some(30.0),
            corr: Some("XX"),
            check_stream_bounds: true,
            ..Default::default()
        },
        StreamedPlotCase {
            name: "raw_residual_freq_phase_corr",
            data_column: MsDataColumn::CorrectedMinusModel,
            extended_derived: false,
            x_axis: MsAxis::Frequency,
            y_axis: MsAxis::Phase,
            color_by: MsColorAxis::Correlation,
            x_scale: 1e9,
            check_stream_bounds: true,
            ..Default::default()
        },
        StreamedPlotCase {
            name: "raw_corrected_div_model_freq_avgchan4_spw",
            data_column: MsDataColumn::CorrectedDivModel,
            extended_derived: false,
            x_axis: MsAxis::Frequency,
            y_axis: MsAxis::Amplitude,
            avgchannel: Some(4),
            iteraxis: Some(MsIterationAxis::SpectralWindow),
            x_scale: 1e9,
            check_stream_bounds: true,
            ..Default::default()
        },
    ] {
        assert_streamed_plotms_case(&ms_full, &full_path, temp.path(), case);
    }
}
