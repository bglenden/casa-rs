// SPDX-License-Identifier: LGPL-3.0-or-later

use std::fs::File;
use std::path::{Path, PathBuf};

use casa_ms::{MeasurementSet, MeasurementSetSummaryOptions};
use casa_plot_data::{
    MeasurementSetPlotKind, MeasurementSetPlotPayload,
    build_measurement_set_plot_payload_from_summary, build_measurement_set_visibility_plot_payload,
};
use flate2::read::GzDecoder;
use tar::Archive;
use tempfile::tempdir;

fn unpack_fixture_ms(archive_name: &str) -> (tempfile::TempDir, PathBuf) {
    let temp = tempdir().expect("tempdir");
    let archive_path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("libs/casacore")
        .join("casa-ms")
        .join("tests")
        .join("fixtures")
        .join(archive_name);
    let archive_file = File::open(&archive_path).expect("open fixture archive");
    let mut archive = Archive::new(GzDecoder::new(archive_file));
    archive.unpack(temp.path()).expect("unpack fixture archive");

    let ms_dir_name = archive_name
        .strip_suffix(".tgz")
        .expect("fixture archive suffix");
    let ms_path = temp
        .path()
        .join(Path::new(ms_dir_name).file_name().unwrap());
    assert!(
        ms_path.is_dir(),
        "expected unpacked MS at {}",
        ms_path.display()
    );
    (temp, ms_path)
}

#[test]
fn antenna_plot_uses_offset_coordinates_for_real_alma_fixture() {
    let (_temp, ms_path) = unpack_fixture_ms("mssel_test_small.ms.tgz");
    let summary = MeasurementSet::open(&ms_path)
        .expect("open MS")
        .summary()
        .expect("summary");

    let spec = MeasurementSetPlotKind::AntennaLayout.default_spec();
    let payload =
        build_measurement_set_plot_payload_from_summary(&summary, &spec).expect("plot payload");
    let MeasurementSetPlotPayload::AntennaLayout(payload) = payload else {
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
    let options = MeasurementSetSummaryOptions {
        field: Some("NGC4826-F3".to_string()),
        spw: Some("5".to_string()),
        ..MeasurementSetSummaryOptions::default()
    };

    // CASA 6.7.6.14 table reader, MAIN row 4770 in field 5 / SPW 5.
    // The ordinate is abs/arg of the mean of the unflagged complex channels.
    let time = 4_399_416_464.249_613;
    let amplitude = 0.659_141_245_157;
    let cases = [
        (
            MeasurementSetPlotKind::AmplitudeVsTime,
            "Time (MJD seconds)",
            "Amplitude",
            None,
            "field-5",
            "NGC4826-F3",
            (time, amplitude),
        ),
        (
            MeasurementSetPlotKind::PhaseVsTime,
            "Time (MJD seconds)",
            "Phase (deg)",
            Some((-180.0, 180.0)),
            "field-5",
            "NGC4826-F3",
            (time, -26.756_903_568_173),
        ),
        (
            MeasurementSetPlotKind::AmplitudeVsUvDistance,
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
        let payload = build_measurement_set_visibility_plot_payload(&ms, &options, &spec)
            .expect("visibility plot payload");
        let MeasurementSetPlotPayload::VisibilityScatter(payload) = payload else {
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
    let columns = PlotMsColumnSelection {
        x: None,
        secondary_y: None,
        additional_y: &[],
        weights: [None; 3],
        raw_symbols: None,
        pointing: None,
        phasecenter: None,
        extended_derived: false,
        implicit_derived_model: false,
    };
    let (payload, _) =
        build_uncalibrated_plotms_payload(&ms, &spec, columns, false, None, false).unwrap();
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
    let columns = PlotMsColumnSelection {
        x: None,
        secondary_y: None,
        additional_y: &[],
        weights: [None; 3],
        raw_symbols: None,
        pointing: None,
        phasecenter: None,
        extended_derived: false,
        implicit_derived_model: false,
    };
    let (payload, _) =
        build_uncalibrated_plotms_payload(&ms, &spec, columns, false, None, false).unwrap();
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
    use casa_plot_data::{PlotLayerData, msexplore::*};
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
    let columns = || PlotMsColumnSelection {
        x: None,
        secondary_y: None,
        additional_y: &[],
        weights: [None; 3],
        raw_symbols: None,
        pointing: None,
        phasecenter: None,
        extended_derived: false,
        implicit_derived_model: false,
    };
    let (inline, _) =
        build_uncalibrated_plotms_payload(&ms, &spec, columns(), false, None, false).unwrap();
    let MsPlotPayload::ScatterGrid(grid) = inline else {
        panic!("missing spectral panels")
    };
    let points = &grid.panels[0].series[0].points;
    assert_eq!(points.len(), 12);
    let dest = temp.path().join("coordinates");
    File::create(&dest).unwrap();
    let figure =
        build_uncalibrated_plotms_figure(&ms, &spec, columns(), false, None, false, Some(&dest))
            .unwrap();
    let [panel] = figure.spectra.as_slice() else {
        panic!("missing panel spectra")
    };
    let [PlotLayerData::Points { x, y }] = panel.as_slice() else {
        panic!("missing binary coordinates")
    };
    assert_eq!((x.offset_bytes, y.offset_bytes), (0, 8));
    assert_eq!(x.strides_bytes, [16]);
    assert_eq!(y.strides_bytes, [16]);
    assert_eq!(x.shape, [12]);
    assert_eq!(y.shape, [12]);
    let bytes = std::fs::read(dest).unwrap();
    let (pairs, remainder) = bytes.as_chunks::<16>();
    assert!(remainder.is_empty());
    let streamed = pairs
        .iter()
        .map(|p| {
            (
                f64::from_le_bytes(p[..8].try_into().unwrap()),
                f64::from_le_bytes(p[8..].try_into().unwrap()),
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(streamed, *points);
}

struct StreamedPlotCase<'a> {
    name: &'a str,
    x_axis: casa_plot_data::msexplore::MsAxis,
    y_axis: casa_plot_data::msexplore::MsAxis,
    avgtime: Option<f64>,
    avgchannel: Option<usize>,
    avgbaseline: bool,
    color_by: casa_plot_data::msexplore::MsColorAxis,
    corr: Option<&'a str>,
    iteraxis: Option<casa_plot_data::msexplore::MsIterationAxis>,
    clock_labels: bool,
    x_scale: f64,
}

fn assert_streamed_plotms_case(
    ms: &MeasurementSet,
    path: &std::path::Path,
    temp_dir: &std::path::Path,
    case: StreamedPlotCase<'_>,
) {
    use casa_ms::{MeasurementSetSummaryOutputFormat, MsSelection};
    use casa_plot_data::{PlotLayerData, msexplore::*};

    let columns = || PlotMsColumnSelection {
        x: None,
        secondary_y: None,
        additional_y: &[],
        weights: [None; 3],
        raw_symbols: None,
        pointing: None,
        phasecenter: None,
        extended_derived: false,
        implicit_derived_model: false,
    };
    fn extract_panels<'a>(
        payload: &'a MsPlotPayload,
        name: &str,
    ) -> Vec<(&'a str, &'a [MsScatterSeries])> {
        match payload {
            MsPlotPayload::Scatter(plot) => vec![(plot.summary.as_str(), plot.series.as_slice())],
            MsPlotPayload::ScatterGrid(grid) => grid
                .panels
                .iter()
                .map(|p| (p.summary.as_str(), p.series.as_slice()))
                .collect(),
            _ => panic!("{name}: expected Scatter or ScatterGrid"),
        }
    }

    let name = case.name;
    let mut plot = MsPlotSpec::from_preset(MsPlotPreset::AmplitudeVsChannel);
    plot.x_axis = case.x_axis;
    plot.y_axes = vec![case.y_axis];
    plot.color_by = case.color_by;
    plot.averaging.avgtime = case.avgtime;
    plot.averaging.avgchannel = case.avgchannel;
    plot.averaging.avgbaseline = case.avgbaseline;
    plot.iteration.iteraxis = case.iteraxis;
    let spec = MsExploreSpec {
        ms_path: path.to_path_buf(),
        summary_format: MeasurementSetSummaryOutputFormat::Text,
        selection: MsSelection {
            correlation: case.corr.map(str::to_string),
            ..Default::default()
        },
        header_items: vec![],
        page_title: None,
        exprange: MsPageExportRange::All,
        max_plot_points: usize::MAX,
        plots: vec![plot],
    };
    let (inline, inline_clock) =
        build_uncalibrated_plotms_payload(ms, &spec, columns(), false, None, case.clock_labels)
            .unwrap();
    let inline_panels = extract_panels(&inline, name);
    let dest = temp_dir.join(format!("{name}.bin"));
    std::fs::File::create(&dest).unwrap();
    let figure = build_uncalibrated_plotms_figure(
        ms,
        &spec,
        columns(),
        false,
        None,
        case.clock_labels,
        Some(&dest),
    )
    .unwrap();
    assert_eq!(
        figure.clock_reference, inline_clock,
        "{name}: clock_reference mismatch"
    );
    let stream_panels = extract_panels(&figure.layout, name);
    assert_eq!(
        stream_panels.len(),
        inline_panels.len(),
        "{name}: panel count mismatch"
    );
    assert_eq!(
        figure.spectra.len(),
        stream_panels.len(),
        "{name}: spectra panel count mismatch"
    );
    let bytes = std::fs::read(&dest).unwrap();
    for (p_idx, ((i_sum, i_series), (s_sum, s_series))) in
        inline_panels.iter().zip(&stream_panels).enumerate()
    {
        assert_eq!(s_sum, i_sum, "{name} panel {p_idx}: summary");
        assert_eq!(
            s_series.len(),
            i_series.len(),
            "{name} panel {p_idx}: series len"
        );
        for (s_idx, (is_, ss)) in i_series.iter().zip(*s_series).enumerate() {
            assert_eq!(
                ss.label, is_.label,
                "{name} panel {p_idx} series {s_idx}: label"
            );
            let PlotLayerData::Points { x, y } = &figure.spectra[p_idx][s_idx] else {
                panic!("{name}: expected Points layer");
            };
            assert_eq!(x.shape[0] as usize, is_.points.len(), "{name} point count");
            let mut got = Vec::with_capacity(is_.points.len());
            for i in 0..is_.points.len() {
                let xo = (x.offset_bytes + (i as u64) * x.strides_bytes[0]) as usize;
                let yo = (y.offset_bytes + (i as u64) * y.strides_bytes[0]) as usize;
                got.push((
                    f64::from_le_bytes(bytes[xo..xo + 8].try_into().unwrap()) * case.x_scale,
                    f64::from_le_bytes(bytes[yo..yo + 8].try_into().unwrap()),
                ));
            }
            let mut exp = is_.points.clone();
            let cmp =
                |a: &(f64, f64), b: &(f64, f64)| a.0.total_cmp(&b.0).then(a.1.total_cmp(&b.1));
            got.sort_by(cmp);
            exp.sort_by(cmp);
            let mut max_diff = 0.0_f64;
            for (g, e) in got.iter().zip(&exp) {
                let dx = (g.0 - e.0).abs() / e.0.abs().max(1.0);
                let dy = (g.1 - e.1).abs() / e.1.abs().max(1.0);
                max_diff = max_diff.max(dx.max(dy));
            }
            assert!(
                max_diff <= 1e-11,
                "{name} panel {p_idx} series {s_idx}: max rel diff {max_diff}"
            );
        }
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
            avgchannel: None,
            avgbaseline: false,
            color_by: MsColorAxis::Correlation,
            corr: None,
            iteraxis: Some(MsIterationAxis::SpectralWindow),
            clock_labels: false,
            x_scale: 1e9,
        },
        StreamedPlotCase {
            name: "freq_amp_color_corr_flat",
            x_axis: MsAxis::Frequency,
            y_axis: MsAxis::Amplitude,
            avgtime: Some(60.0),
            avgchannel: None,
            avgbaseline: false,
            color_by: MsColorAxis::Correlation,
            corr: None,
            iteraxis: None,
            clock_labels: false,
            x_scale: 1e9,
        },
        StreamedPlotCase {
            name: "freq_phase_avgbl_color_corr",
            x_axis: MsAxis::Frequency,
            y_axis: MsAxis::Phase,
            avgtime: Some(60.0),
            avgchannel: None,
            avgbaseline: true,
            color_by: MsColorAxis::Correlation,
            corr: None,
            iteraxis: None,
            clock_labels: false,
            x_scale: 1e9,
        },
        StreamedPlotCase {
            name: "freq_phase_avgbl_spw",
            x_axis: MsAxis::Frequency,
            y_axis: MsAxis::Phase,
            avgtime: Some(60.0),
            avgchannel: None,
            avgbaseline: true,
            color_by: MsColorAxis::Correlation,
            corr: None,
            iteraxis: Some(MsIterationAxis::SpectralWindow),
            clock_labels: false,
            x_scale: 1e9,
        },
        StreamedPlotCase {
            name: "uvwave_amp_xx",
            x_axis: MsAxis::UvWave,
            y_axis: MsAxis::Amplitude,
            avgtime: Some(30.0),
            avgchannel: None,
            avgbaseline: false,
            color_by: MsColorAxis::None,
            corr: Some("XX"),
            iteraxis: None,
            clock_labels: false,
            x_scale: 1.0,
        },
        StreamedPlotCase {
            name: "uvdist_amp",
            x_axis: MsAxis::UvDistance,
            y_axis: MsAxis::Amplitude,
            avgtime: Some(30.0),
            avgchannel: None,
            avgbaseline: false,
            color_by: MsColorAxis::None,
            corr: None,
            iteraxis: None,
            clock_labels: false,
            x_scale: 1.0,
        },
        StreamedPlotCase {
            name: "chan_amp_color_spw",
            x_axis: MsAxis::Channel,
            y_axis: MsAxis::Amplitude,
            avgtime: Some(60.0),
            avgchannel: None,
            avgbaseline: false,
            color_by: MsColorAxis::SpectralWindow,
            corr: None,
            iteraxis: Some(MsIterationAxis::SpectralWindow),
            clock_labels: false,
            x_scale: 1.0,
        },
        StreamedPlotCase {
            name: "raw_freq_amp",
            x_axis: MsAxis::Frequency,
            y_axis: MsAxis::Amplitude,
            avgtime: None,
            avgchannel: None,
            avgbaseline: false,
            color_by: MsColorAxis::None,
            corr: None,
            iteraxis: None,
            clock_labels: false,
            x_scale: 1e9,
        },
        StreamedPlotCase {
            name: "raw_freq_amp_color_corr",
            x_axis: MsAxis::Frequency,
            y_axis: MsAxis::Amplitude,
            avgtime: None,
            avgchannel: None,
            avgbaseline: false,
            color_by: MsColorAxis::Correlation,
            corr: None,
            iteraxis: None,
            clock_labels: false,
            x_scale: 1e9,
        },
        StreamedPlotCase {
            name: "raw_time_amp_avgchan4_color_field",
            x_axis: MsAxis::Time,
            y_axis: MsAxis::Amplitude,
            avgtime: None,
            avgchannel: Some(4),
            avgbaseline: false,
            color_by: MsColorAxis::Field,
            corr: None,
            iteraxis: None,
            clock_labels: true,
            x_scale: 1.0,
        },
        StreamedPlotCase {
            name: "raw_freq_phase_avgchan4_spw",
            x_axis: MsAxis::Frequency,
            y_axis: MsAxis::Phase,
            avgtime: None,
            avgchannel: Some(4),
            avgbaseline: false,
            color_by: MsColorAxis::None,
            corr: None,
            iteraxis: Some(MsIterationAxis::SpectralWindow),
            clock_labels: false,
            x_scale: 1e9,
        },
        StreamedPlotCase {
            name: "raw_uvwave_amp_xx",
            x_axis: MsAxis::UvWave,
            y_axis: MsAxis::Amplitude,
            avgtime: None,
            avgchannel: None,
            avgbaseline: false,
            color_by: MsColorAxis::None,
            corr: Some("XX"),
            iteraxis: None,
            clock_labels: false,
            x_scale: 1.0,
        },
    ];
    for case in cases {
        assert_streamed_plotms_case(&ms, &path, temp.path(), case);
    }
}
