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

fn prepare_derived_fixture_ms(
    temp_dir: &Path,
    name: &str,
    include_corrected: bool,
    complex64_model: bool,
    include_zero_model: bool,
) -> PathBuf {
    use casa_core::{ArrayValue, Complex32, Complex64, PrimitiveType, Value};
    use casa_tables::{ColumnSchema, Table, TableOptions};

    let (_unpack_tmp, src) = unpack_fixture_ms("ms_trial/ms_trial.ms.tgz");
    let dst = temp_dir.join(name);
    let mut copy_stack = vec![(src, dst.clone())];
    while let Some((from, to)) = copy_stack.pop() {
        std::fs::create_dir_all(&to).unwrap();
        for entry in std::fs::read_dir(&from).unwrap() {
            let entry = entry.unwrap();
            let src_path = entry.path();
            let dst_path = to.join(entry.file_name());
            if src_path.is_dir() {
                copy_stack.push((src_path, dst_path));
            } else {
                std::fs::copy(&src_path, &dst_path).unwrap();
            }
        }
    }

    let mut table = Table::open(TableOptions::new(&dst)).unwrap();
    let nrows = table.row_count();
    let model_dtype = if complex64_model {
        PrimitiveType::Complex64
    } else {
        PrimitiveType::Complex32
    };
    if table
        .schema()
        .is_none_or(|s| !s.contains_column("MODEL_DATA"))
    {
        table
            .add_column(
                ColumnSchema::array_variable("MODEL_DATA", model_dtype, Some(2)),
                None,
            )
            .unwrap();
    }
    if include_corrected
        && table
            .schema()
            .is_none_or(|s| !s.contains_column("CORRECTED_DATA"))
    {
        table
            .add_column(
                ColumnSchema::array_variable("CORRECTED_DATA", PrimitiveType::Complex32, Some(2)),
                None,
            )
            .unwrap();
    }
    if include_corrected
        && table
            .schema()
            .is_none_or(|s| !s.contains_column("WEIGHT_SPECTRUM"))
    {
        table
            .add_column(
                ColumnSchema::array_variable("WEIGHT_SPECTRUM", PrimitiveType::Float32, Some(2)),
                None,
            )
            .unwrap();
    }
    for row in 0..nrows {
        let data_arr = match table
            .cell_accessor(row, "DATA")
            .unwrap()
            .array()
            .unwrap()
            .clone()
        {
            ArrayValue::Complex32(a) => a,
            other => panic!("expected Complex32 DATA, got {:?}", other.primitive_type()),
        };
        let shape = data_arr.shape().to_vec();
        let n_corr = shape[0];
        let n_chan = shape[1];
        // Distinct WEIGHT vs SIGMA so Observed vs Calibrated weighting is distinguishable.
        let weights = ndarray::ArrayD::from_shape_vec(
            ndarray::IxDyn(&[n_corr]),
            (0..n_corr)
                .map(|c| 2.0_f32 + 0.5 * c as f32 + 0.1 * (row % 7) as f32)
                .collect(),
        )
        .unwrap();
        let sigmas = ndarray::ArrayD::from_shape_vec(
            ndarray::IxDyn(&[n_corr]),
            (0..n_corr)
                .map(|c| 0.4_f32 + 0.3 * c as f32 + 0.05 * ((row + 3) % 5) as f32)
                .collect(),
        )
        .unwrap();
        table
            .cell_accessor_mut(row, "WEIGHT")
            .unwrap()
            .set(Value::Array(ArrayValue::Float32(weights)))
            .unwrap();
        table
            .cell_accessor_mut(row, "SIGMA")
            .unwrap()
            .set(Value::Array(ArrayValue::Float32(sigmas)))
            .unwrap();

        if complex64_model {
            let mut m = ndarray::ArrayD::<Complex64>::zeros(ndarray::IxDyn(&[n_corr, n_chan]));
            for c in 0..n_corr {
                for k in 0..n_chan {
                    let re = 1.2 + 0.1 * c as f64 + 0.05 * k as f64;
                    let im = -0.3 + 0.04 * (row % 5) as f64;
                    m[[c, k]] = Complex64::new(re, im);
                }
            }
            table
                .cell_accessor_mut(row, "MODEL_DATA")
                .unwrap()
                .set(Value::Array(ArrayValue::Complex64(m)))
                .unwrap();
        } else {
            let mut m = ndarray::ArrayD::<Complex32>::zeros(ndarray::IxDyn(&[n_corr, n_chan]));
            for c in 0..n_corr {
                for k in 0..n_chan {
                    let re = 1.2_f32 + 0.1 * c as f32 + 0.05 * k as f32;
                    let im = -0.3_f32 + 0.04 * (row % 5) as f32;
                    m[[c, k]] = if include_zero_model && row == 1 && k == 2 && c == 0 {
                        Complex32::new(0.0, 0.0)
                    } else {
                        Complex32::new(re, im)
                    };
                }
            }
            table
                .cell_accessor_mut(row, "MODEL_DATA")
                .unwrap()
                .set(Value::Array(ArrayValue::Complex32(m)))
                .unwrap();
        }
        if include_corrected {
            let mut corr = data_arr.clone();
            let mut wspec = ndarray::ArrayD::<f32>::zeros(ndarray::IxDyn(&[n_corr, n_chan]));
            for c in 0..n_corr {
                for k in 0..n_chan {
                    corr[[c, k]] = corr[[c, k]] * Complex32::new(1.15, -0.08)
                        + Complex32::new(0.05 * k as f32, -0.02 * c as f32);
                    wspec[[c, k]] = 1.0_f32 + 0.25 * (k as f32) + 0.5 * (c as f32);
                }
            }
            table
                .cell_accessor_mut(row, "CORRECTED_DATA")
                .unwrap()
                .set(Value::Array(ArrayValue::Complex32(corr)))
                .unwrap();
            table
                .cell_accessor_mut(row, "WEIGHT_SPECTRUM")
                .unwrap()
                .set(Value::Array(ArrayValue::Float32(wspec)))
                .unwrap();
        }
    }
    table.save(TableOptions::new(&dst)).unwrap();
    dst
}

struct DerivedStreamCase<'a> {
    name: &'a str,
    data_column: casa_plot_data::msexplore::MsDataColumn,
    extended_derived: bool,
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

fn assert_derived_stream_case(
    ms: &MeasurementSet,
    path: &Path,
    temp_dir: &Path,
    case: DerivedStreamCase<'_>,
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
        extended_derived: case.extended_derived,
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
    plot.data_column = case.data_column;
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
    File::create(&dest).unwrap();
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
    assert!(
        !figure.spectra.is_empty(),
        "{name}: must stream to binary file instead of falling back inline"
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
            // Bounded-memory invariant: inline layout keeps only [min, max] extrema and zero provenance.
            assert_eq!(
                ss.points.len(),
                2,
                "{name} panel {p_idx} series {s_idx}: streamed layout must retain only 2 extrema points"
            );
            assert!(
                ss.provenance.is_empty() && ss.plotms_metadata.is_empty(),
                "{name} panel {p_idx} series {s_idx}: streamed layout must retain zero per-point metadata"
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
                let dy = if (g.1.is_nan() && e.1.is_nan())
                    || (g.1.is_infinite()
                        && e.1.is_infinite()
                        && g.1.is_sign_positive() == e.1.is_sign_positive())
                {
                    0.0
                } else {
                    (g.1 - e.1).abs() / e.1.abs().max(1.0)
                };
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
fn streamed_derived_data_and_c64_columns_match_inline() {
    use casa_plot_data::msexplore::*;

    let temp = tempdir().unwrap();
    let data_only_path =
        prepare_derived_fixture_ms(temp.path(), "data_model.ms", false, false, true);
    let c64_path = prepare_derived_fixture_ms(temp.path(), "c64_model.ms", false, true, false);
    let ms_data = MeasurementSet::open(&data_only_path).unwrap();
    let ms_c64 = MeasurementSet::open(&c64_path).unwrap();

    // 1. DATA + MODEL_DATA (3C75 #40/#41 pattern, including zero-model edge case)
    for case in [
        DerivedStreamCase {
            name: "ext_data_div_model_uvdist_amp_xx",
            data_column: MsDataColumn::DataDivModel,
            extended_derived: true,
            x_axis: MsAxis::UvDistance,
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
        DerivedStreamCase {
            name: "ext_data_div_model_uvdist_amp_xy",
            data_column: MsDataColumn::DataDivModel,
            extended_derived: true,
            x_axis: MsAxis::UvDistance,
            y_axis: MsAxis::Amplitude,
            avgtime: Some(30.0),
            avgchannel: None,
            avgbaseline: false,
            color_by: MsColorAxis::None,
            corr: Some("XY"),
            iteraxis: None,
            clock_labels: false,
            x_scale: 1.0,
        },
        DerivedStreamCase {
            name: "ext_data_div_model_uvdist_phase",
            data_column: MsDataColumn::DataDivModel,
            extended_derived: true,
            x_axis: MsAxis::UvDistance,
            y_axis: MsAxis::Phase,
            avgtime: Some(30.0),
            avgchannel: None,
            avgbaseline: false,
            color_by: MsColorAxis::Correlation,
            corr: None,
            iteraxis: None,
            clock_labels: false,
            x_scale: 1.0,
        },
        DerivedStreamCase {
            name: "nonext_data_div_model_uvdist_zero_denom",
            data_column: MsDataColumn::DataDivModel,
            extended_derived: false,
            x_axis: MsAxis::UvDistance,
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
        DerivedStreamCase {
            name: "nonext_data_minus_model_freq_avgbl",
            data_column: MsDataColumn::DataMinusModel,
            extended_derived: false,
            x_axis: MsAxis::Frequency,
            y_axis: MsAxis::Amplitude,
            avgtime: Some(60.0),
            avgchannel: None,
            avgbaseline: true,
            color_by: MsColorAxis::Correlation,
            corr: None,
            iteraxis: None,
            clock_labels: false,
            x_scale: 1e9,
        },
        DerivedStreamCase {
            name: "raw_data_div_model_time_clock_zero_denom",
            data_column: MsDataColumn::DataDivModel,
            extended_derived: false,
            x_axis: MsAxis::Time,
            y_axis: MsAxis::Amplitude,
            avgtime: None,
            avgchannel: None,
            avgbaseline: false,
            color_by: MsColorAxis::None,
            corr: Some("XX"),
            iteraxis: None,
            clock_labels: true,
            x_scale: 1.0,
        },
        DerivedStreamCase {
            name: "raw_data_div_model_time_avgchan4_clock",
            data_column: MsDataColumn::DataDivModel,
            extended_derived: false,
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
        DerivedStreamCase {
            name: "raw_data_minus_model_uvwave_real",
            data_column: MsDataColumn::DataMinusModel,
            extended_derived: false,
            x_axis: MsAxis::UvWave,
            y_axis: MsAxis::Real,
            avgtime: None,
            avgchannel: None,
            avgbaseline: false,
            color_by: MsColorAxis::None,
            corr: Some("XX"),
            iteraxis: None,
            clock_labels: false,
            x_scale: 1.0,
        },
        DerivedStreamCase {
            name: "raw_data_minus_model_freq_real_avgchan4",
            data_column: MsDataColumn::DataMinusModel,
            extended_derived: false,
            x_axis: MsAxis::Frequency,
            y_axis: MsAxis::Real,
            avgtime: None,
            avgchannel: Some(4),
            avgbaseline: false,
            color_by: MsColorAxis::None,
            corr: Some("XX"),
            iteraxis: None,
            clock_labels: false,
            x_scale: 1e9,
        },
    ] {
        assert_derived_stream_case(&ms_data, &data_only_path, temp.path(), case);
    }

    for case in [
        DerivedStreamCase {
            name: "c64_fallback_ext_data_div_model_uvdist",
            data_column: MsDataColumn::DataDivModel,
            extended_derived: true,
            x_axis: MsAxis::UvDistance,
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
        DerivedStreamCase {
            name: "c64_fallback_raw_data_div_model_time_clock",
            data_column: MsDataColumn::DataDivModel,
            extended_derived: false,
            x_axis: MsAxis::Time,
            y_axis: MsAxis::Amplitude,
            avgtime: None,
            avgchannel: None,
            avgbaseline: false,
            color_by: MsColorAxis::None,
            corr: Some("XX"),
            iteraxis: None,
            clock_labels: true,
            x_scale: 1.0,
        },
    ] {
        assert_derived_stream_case(&ms_c64, &c64_path, temp.path(), case);
    }
}

#[test]
fn streamed_derived_dual_weight_columns_match_inline() {
    use casa_plot_data::msexplore::*;

    let temp = tempdir().unwrap();
    let full_path = prepare_derived_fixture_ms(temp.path(), "full_model.ms", true, false, false);
    let ms_full = MeasurementSet::open(&full_path).unwrap();

    // DATA + CORRECTED_DATA + MODEL_DATA + WEIGHT_SPECTRUM (dual Observed/Calibrated weights!)
    for case in [
        DerivedStreamCase {
            name: "dual_weight_ext_data_div_model_uvdist",
            data_column: MsDataColumn::DataDivModel,
            extended_derived: true,
            x_axis: MsAxis::UvDistance,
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
        DerivedStreamCase {
            name: "dual_weight_ext_corrected_div_model_uvdist",
            data_column: MsDataColumn::CorrectedDivModel,
            extended_derived: true,
            x_axis: MsAxis::UvDistance,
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
        DerivedStreamCase {
            name: "dual_weight_ext_residual_uvdist_amp",
            data_column: MsDataColumn::CorrectedMinusModel,
            extended_derived: true,
            x_axis: MsAxis::UvDistance,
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
        DerivedStreamCase {
            name: "dual_weight_ext_data_minus_model_chan_phase",
            data_column: MsDataColumn::DataMinusModel,
            extended_derived: true,
            x_axis: MsAxis::Channel,
            y_axis: MsAxis::Phase,
            avgtime: Some(60.0),
            avgchannel: None,
            avgbaseline: false,
            color_by: MsColorAxis::Correlation,
            corr: None,
            iteraxis: None,
            clock_labels: false,
            x_scale: 1.0,
        },
        DerivedStreamCase {
            name: "dual_weight_nonext_residual_uvwave",
            data_column: MsDataColumn::CorrectedMinusModel,
            extended_derived: false,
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
        DerivedStreamCase {
            name: "raw_residual_freq_phase_corr",
            data_column: MsDataColumn::CorrectedMinusModel,
            extended_derived: false,
            x_axis: MsAxis::Frequency,
            y_axis: MsAxis::Phase,
            avgtime: None,
            avgchannel: None,
            avgbaseline: false,
            color_by: MsColorAxis::Correlation,
            corr: None,
            iteraxis: None,
            clock_labels: false,
            x_scale: 1e9,
        },
        DerivedStreamCase {
            name: "raw_corrected_div_model_freq_avgchan4_spw",
            data_column: MsDataColumn::CorrectedDivModel,
            extended_derived: false,
            x_axis: MsAxis::Frequency,
            y_axis: MsAxis::Amplitude,
            avgtime: None,
            avgchannel: Some(4),
            avgbaseline: false,
            color_by: MsColorAxis::None,
            corr: None,
            iteraxis: Some(MsIterationAxis::SpectralWindow),
            clock_labels: false,
            x_scale: 1e9,
        },
    ] {
        assert_derived_stream_case(&ms_full, &full_path, temp.path(), case);
    }
}
