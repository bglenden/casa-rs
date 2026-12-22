// SPDX-License-Identifier: LGPL-3.0-or-later

mod ms_plots_support;

use casa_ms::MeasurementSet;
use ms_plots_support::{
    StreamedPlotCase, assert_streamed_plotms_case, prepare_derived_fixture_ms, unpack_fixture_ms,
};

#[test]
fn streamed_avgchannel_and_freqframe_velocity_match_averaged_scatter() {
    use casa_core::{ArrayValue, Value};
    use casa_plot_data::msexplore::*;
    use casa_tables::{Table, TableOptions};

    let (temp, path) = unpack_fixture_ms("mssel_test_small_multifield_spw.ms.tgz");
    let ms = MeasurementSet::open(&path).unwrap();
    let headers = [MsPageHeaderItem::Filename, MsPageHeaderItem::YColumn];
    for case in [
        // (a) M100_combine_CO.ms tutorial call shape: velocity/amp + avgchannel=5 + avgtime=1e8 + avgscan + LSRK + restfreq + coloraxis=spw
        StreamedPlotCase {
            name: "vel_amp_avgch5_avgscan_lsrk_spw",
            x_axis: MsAxis::Velocity,
            y_axis: MsAxis::Amplitude,
            avgtime: Some(1e8),
            avgchannel: Some(5),
            avgscan: true,
            color_by: MsColorAxis::SpectralWindow,
            spw: Some("0,5"),
            freqframe: Some("LSRK"),
            restfreq: Some("115.271201800GHz"),
            header_items: &headers,
            tol: 1e-10,
            check_stream_bounds: true,
            ..Default::default()
        },
        // (b) Antennae contsub tutorial call shape: velocity/amp + avgchannel=1 + avgtime=1e8 + avgscan + LSRK + restfreq
        StreamedPlotCase {
            name: "vel_amp_avgch1_avgscan_lsrk",
            x_axis: MsAxis::Velocity,
            y_axis: MsAxis::Amplitude,
            avgtime: Some(1e8),
            avgchannel: Some(1),
            avgscan: true,
            spw: Some("5"),
            freqframe: Some("LSRK"),
            restfreq: Some("345.79599GHz"),
            header_items: &headers,
            tol: 1e-10,
            check_stream_bounds: true,
            ..Default::default()
        },
        // Bucketed velocity with OPTICAL (non-RADIO) veldef and implicit restfreq=None + avgfield=true
        StreamedPlotCase {
            name: "vel_amp_avgch5_optical_avgfield_lsrk",
            x_axis: MsAxis::Velocity,
            y_axis: MsAxis::Amplitude,
            avgtime: Some(1e8),
            avgchannel: Some(5),
            avgfield: true,
            spw: Some("5"),
            freqframe: Some("LSRK"),
            veldef: "OPTICAL",
            tol: 1e-10,
            check_stream_bounds: true,
            ..Default::default()
        },
        // Binned (time_bins.is_some()) freqframe + velocity + avgchannel=5 (TimeChannelProjection path)
        StreamedPlotCase {
            name: "vel_amp_binned_avgch5_lsrk",
            x_axis: MsAxis::Velocity,
            y_axis: MsAxis::Amplitude,
            avgtime: Some(60.0),
            avgchannel: Some(5),
            spw: Some("5"),
            freqframe: Some("LSRK"),
            restfreq: Some("115.271201800GHz"),
            color_by: MsColorAxis::Correlation,
            tol: 1e-10,
            check_stream_bounds: true,
            ..Default::default()
        },
        // Binned (time_bins.is_some()) freqframe + frequency + avgchannel=5
        StreamedPlotCase {
            name: "freq_amp_binned_avgch5_lsrk",
            x_axis: MsAxis::Frequency,
            y_axis: MsAxis::Amplitude,
            avgtime: Some(60.0),
            avgchannel: Some(5),
            spw: Some("5"),
            freqframe: Some("LSRK"),
            x_scale: 1e9,
            tol: 1e-10,
            check_stream_bounds: true,
            ..Default::default()
        },
        // Bucketed frequency + avgchannel=5 + avgscan + LSRK
        StreamedPlotCase {
            name: "freq_amp_avgch5_avgscan_lsrk",
            x_axis: MsAxis::Frequency,
            y_axis: MsAxis::Amplitude,
            avgtime: Some(1e8),
            avgchannel: Some(5),
            avgscan: true,
            spw: Some("0,5"),
            freqframe: Some("LSRK"),
            color_by: MsColorAxis::SpectralWindow,
            x_scale: 1e9,
            tol: 1e-10,
            check_stream_bounds: true,
            ..Default::default()
        },
    ] {
        assert_streamed_plotms_case(&ms, &path, temp.path(), case);
    }

    // (c) Flagged + partial trailing bins on ms_trial (8 ch/SPW, avgchannel=5 drops ch 5..8)
    let flagged_path =
        prepare_derived_fixture_ms(temp.path(), "flagged_avgch.ms", true, false, false);
    let mut table = Table::open(TableOptions::new(&flagged_path)).unwrap();
    for row in 0..table.row_count().min(12) {
        let ArrayValue::Bool(mut flags) = table
            .cell_accessor(row, "FLAG")
            .unwrap()
            .array()
            .unwrap()
            .clone()
        else {
            panic!("expected bool FLAG");
        };
        let n_corr = flags.shape()[0];
        let n_chan = flags.shape()[1];
        for c in 0..n_corr {
            for k in 0..n_chan {
                if row < 4 || (row % 3 == 0 && k < 5) || (row % 2 == 0 && k == 1) {
                    flags[[c, k]] = true;
                }
            }
        }
        table
            .cell_accessor_mut(row, "FLAG")
            .unwrap()
            .set(Value::Array(ArrayValue::Bool(flags)))
            .unwrap();
    }
    table.save(TableOptions::new(&flagged_path)).unwrap();
    drop(table);
    let ms_flagged = MeasurementSet::open(&flagged_path).unwrap();
    for case in [
        StreamedPlotCase {
            name: "freq_amp_avgch5_flagged_partial",
            x_axis: MsAxis::Frequency,
            y_axis: MsAxis::Amplitude,
            avgtime: Some(60.0),
            avgchannel: Some(5),
            color_by: MsColorAxis::Correlation,
            x_scale: 1e9,
            tol: 1e-10,
            check_stream_bounds: true,
            ..Default::default()
        },
        StreamedPlotCase {
            name: "chan_amp_avgch5_flagged_partial",
            x_axis: MsAxis::Channel,
            y_axis: MsAxis::Amplitude,
            avgtime: Some(60.0),
            avgchannel: Some(5),
            color_by: MsColorAxis::Field,
            tol: 1e-10,
            check_stream_bounds: true,
            ..Default::default()
        },
        StreamedPlotCase {
            name: "derived_freq_amp_avgch5_flagged_partial",
            data_column: MsDataColumn::DataMinusModel,
            x_axis: MsAxis::Frequency,
            y_axis: MsAxis::Amplitude,
            avgtime: Some(60.0),
            avgchannel: Some(5),
            x_scale: 1e9,
            tol: 1e-10,
            check_stream_bounds: true,
            ..Default::default()
        },
        StreamedPlotCase {
            name: "chan_amp_avgch3_avgscan_flagged",
            x_axis: MsAxis::Channel,
            y_axis: MsAxis::Amplitude,
            avgtime: Some(1e8),
            avgchannel: Some(3),
            avgscan: true,
            tol: 1e-10,
            check_stream_bounds: true,
            ..Default::default()
        },
    ] {
        assert_streamed_plotms_case(&ms_flagged, &flagged_path, temp.path(), case);
    }
}

#[test]
fn iteraxis_spw_avgtime_avgscan_and_bucketed_streaming_match_inline() {
    use casa_plot_data::msexplore::*;

    let (temp, path) = unpack_fixture_ms("mssel_test_small_multifield_spw.ms.tgz");
    let ms = MeasurementSet::open(&path).unwrap();
    for case in [
        // #19/#20 call shape: iteraxis='spw', channel/amp, avgtime=1e8, avgscan=True (DirectSingle + dense binned counting sort)
        StreamedPlotCase {
            name: "iter_spw_chan_amp_avgtime1e8_avgscan",
            x_axis: MsAxis::Channel,
            y_axis: MsAxis::Amplitude,
            avgtime: Some(1e8),
            avgscan: true,
            iteraxis: Some(MsIterationAxis::SpectralWindow),
            tol: 1e-10,
            check_stream_bounds: true,
            ..Default::default()
        },
        StreamedPlotCase {
            name: "iter_spw_chan_phase_avgtime1e8_avgscan_corr",
            x_axis: MsAxis::Channel,
            y_axis: MsAxis::Phase,
            avgtime: Some(1e8),
            avgscan: true,
            iteraxis: Some(MsIterationAxis::SpectralWindow),
            color_by: MsColorAxis::Correlation,
            spw: Some("0,5"),
            tol: 1e-10,
            check_stream_bounds: true,
            ..Default::default()
        },
        StreamedPlotCase {
            name: "iter_spw_chan_real_avgtime1e8_avgscan_field",
            x_axis: MsAxis::Channel,
            y_axis: MsAxis::Real,
            avgtime: Some(1e8),
            avgscan: true,
            iteraxis: Some(MsIterationAxis::SpectralWindow),
            color_by: MsColorAxis::Field,
            tol: 1e-10,
            check_stream_bounds: true,
            ..Default::default()
        },
        // Bucketed unbounded-time direct accumulator short-circuit (input.time_bins.is_none())
        StreamedPlotCase {
            name: "bucketed_unbounded_iter_spw_vel_amp_avgscan_avgfield",
            x_axis: MsAxis::Velocity,
            y_axis: MsAxis::Amplitude,
            avgtime: Some(1e8),
            avgscan: true,
            avgfield: true,
            iteraxis: Some(MsIterationAxis::SpectralWindow),
            tol: 1e-10,
            check_stream_bounds: true,
            ..Default::default()
        },
    ] {
        assert_streamed_plotms_case(&ms, &path, temp.path(), case);
    }
    // Frequency cases on mssel_test_small_multifield_spw.ms: inline's NumericAxisStats
    // averages identical channel frequencies across N rows (sum / N), which can drift by
    // 1 ULP on spw-3 and break raw total_cmp(x) ties; sort by quantized x then y while
    // still asserting exact panel/summary/bounds and <= 1e-10 rel diff on both x and y.
    for case in [
        StreamedPlotCase {
            name: "bucketed_unbounded_iter_spw_freq_amp_avgscan",
            x_axis: MsAxis::Frequency,
            y_axis: MsAxis::Amplitude,
            avgtime: Some(1e8),
            avgscan: true,
            iteraxis: Some(MsIterationAxis::SpectralWindow),
            x_scale: 1e9,
            tol: 1e-10,
            check_stream_bounds: true,
            ..Default::default()
        },
        StreamedPlotCase {
            name: "bucketed_unbounded_iter_spw_freq_amp_avgscan_avgfield_corr",
            x_axis: MsAxis::Frequency,
            y_axis: MsAxis::Amplitude,
            avgtime: Some(1e8),
            avgscan: true,
            avgfield: true,
            iteraxis: Some(MsIterationAxis::SpectralWindow),
            color_by: MsColorAxis::Correlation,
            x_scale: 1e9,
            tol: 1e-10,
            check_stream_bounds: true,
            ..Default::default()
        },
        StreamedPlotCase {
            name: "bucketed_unbounded_freq_amp_avgscan_field_color",
            x_axis: MsAxis::Frequency,
            y_axis: MsAxis::Amplitude,
            avgtime: Some(1e8),
            avgscan: true,
            color_by: MsColorAxis::Field,
            x_scale: 1e9,
            tol: 1e-10,
            check_stream_bounds: true,
            ..Default::default()
        },
        // Bucketed bounded-time dense counting sort (origins path)
        StreamedPlotCase {
            name: "bucketed_bounded_iter_spw_freq_amp_scan_color",
            x_axis: MsAxis::Frequency,
            y_axis: MsAxis::Amplitude,
            avgtime: Some(10.0),
            iteraxis: Some(MsIterationAxis::SpectralWindow),
            color_by: MsColorAxis::Scan,
            x_scale: 1e9,
            tol: 1e-10,
            check_stream_bounds: true,
            ..Default::default()
        },
        StreamedPlotCase {
            name: "bucketed_bounded_freq_amp_avgscan_avgfield",
            x_axis: MsAxis::Frequency,
            y_axis: MsAxis::Amplitude,
            avgtime: Some(10.0),
            avgscan: true,
            avgfield: true,
            x_scale: 1e9,
            tol: 1e-10,
            check_stream_bounds: true,
            ..Default::default()
        },
    ] {
        assert_streamed_freq_case(&ms, &path, temp.path(), case);
    }
}

fn assert_streamed_freq_case(
    ms: &MeasurementSet,
    path: &std::path::Path,
    temp_dir: &std::path::Path,
    case: StreamedPlotCase<'_>,
) {
    use casa_ms::MeasurementSetSummaryOutputFormat;
    use casa_plot_data::{PlotLayerData, msexplore::*};

    let cols = || PlotMsColumnSelection {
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
    let mut plot = MsPlotSpec::from_preset(MsPlotPreset::AmplitudeVsChannel);
    plot.data_column = case.data_column;
    plot.x_axis = case.x_axis;
    plot.y_axes = vec![case.y_axis];
    plot.color_by = case.color_by;
    plot.averaging.avgtime = case.avgtime;
    plot.averaging.avgscan = case.avgscan;
    plot.averaging.avgfield = case.avgfield;
    plot.iteration.iteraxis = case.iteraxis;
    let spec = MsExploreSpec {
        ms_path: path.to_path_buf(),
        summary_format: MeasurementSetSummaryOutputFormat::Text,
        selection: Default::default(),
        header_items: vec![],
        page_title: None,
        exprange: MsPageExportRange::All,
        max_plot_points: usize::MAX,
        plots: vec![plot],
    };
    let name = case.name;
    let (inline, _) =
        build_uncalibrated_plotms_payload(ms, &spec, cols(), false, None, false).unwrap();
    let dest = temp_dir.join(format!("{name}.bin"));
    std::fs::File::create(&dest).unwrap();
    let figure =
        build_uncalibrated_plotms_figure(ms, &spec, cols(), false, None, false, Some(&dest))
            .unwrap();
    assert!(
        !figure.spectra.is_empty(),
        "{name}: must hit streaming path"
    );
    fn extract<'a>(
        payload: &'a MsPlotPayload,
        name: &str,
    ) -> Vec<(&'a str, &'a [MsScatterSeries])> {
        match payload {
            MsPlotPayload::Scatter(p) => vec![(p.summary.as_str(), p.series.as_slice())],
            MsPlotPayload::ScatterGrid(g) => g
                .panels
                .iter()
                .map(|p| (p.summary.as_str(), p.series.as_slice()))
                .collect(),
            _ => panic!("{name}: expected scatter"),
        }
    }
    let (i_panels, s_panels) = (extract(&inline, name), extract(&figure.layout, name));
    assert_eq!(s_panels.len(), i_panels.len(), "{name}: panel count");
    let bytes = std::fs::read(&dest).unwrap();
    let cmp = |a: &(f64, f64), b: &(f64, f64)| {
        let qa = (a.0 * 1e-3).round();
        let qb = (b.0 * 1e-3).round();
        qa.total_cmp(&qb).then(a.1.total_cmp(&b.1))
    };
    let rel = |g: f64, e: f64| (g - e).abs() / e.abs().max(1.0);
    for (p_idx, ((i_sum, i_series), (s_sum, s_series))) in
        i_panels.iter().zip(&s_panels).enumerate()
    {
        assert_eq!(s_sum, i_sum, "{name} panel {p_idx}: summary");
        assert_eq!(
            s_series.len(),
            i_series.len(),
            "{name} panel {p_idx}: series"
        );
        for (s_idx, (is_, ss)) in i_series.iter().zip(*s_series).enumerate() {
            assert_eq!(ss.label, is_.label, "{name}: series label");
            assert_eq!(ss.points.len(), 2, "{name}: extrema count");
            let PlotLayerData::Points { x, y } = &figure.spectra[p_idx][s_idx] else {
                panic!("{name}: expected Points");
            };
            assert_eq!(x.shape[0] as usize, is_.points.len(), "{name}: point count");
            let mut got: Vec<(f64, f64)> = (0..is_.points.len())
                .map(|i| {
                    let xo = (x.offset_bytes + (i as u64) * x.strides_bytes[0]) as usize;
                    let yo = (y.offset_bytes + (i as u64) * y.strides_bytes[0]) as usize;
                    (
                        f64::from_le_bytes(bytes[xo..xo + 8].try_into().unwrap()) * case.x_scale,
                        f64::from_le_bytes(bytes[yo..yo + 8].try_into().unwrap()),
                    )
                })
                .collect();
            let mut exp = is_.points.clone();
            got.sort_by(cmp);
            exp.sort_by(cmp);
            let max_diff = got.iter().zip(&exp).fold(0.0_f64, |acc, (g, e)| {
                acc.max(rel(g.0, e.0)).max(rel(g.1, e.1))
            });
            assert!(
                max_diff <= case.tol,
                "{name} panel {p_idx} series {s_idx}: max rel diff {max_diff}"
            );
        }
    }
}

#[test]
fn iteraxis_spw_edge_flags_zero_weight_and_nan_match_inline() {
    use casa_core::{ArrayValue, Complex32, ScalarValue, Value};
    use casa_plot_data::msexplore::*;
    use casa_tables::{Table, TableOptions};

    let temp = tempfile::tempdir().unwrap();
    // Flagged rows, zero-weight unflagged cell (TimeSum32::present), NaN cell, and WEIGHT_SPECTRUM
    let edge_path = prepare_derived_fixture_ms(temp.path(), "iter_spw_edge.ms", true, false, false);
    let mut table = Table::open(TableOptions::new(&edge_path)).unwrap();
    if table.row_count() > 2 {
        table
            .cell_accessor_mut(0, "FLAG_ROW")
            .unwrap()
            .set(Value::Scalar(ScalarValue::Bool(true)))
            .unwrap();
        let ArrayValue::Float32(mut wspec) = table
            .cell_accessor(1, "WEIGHT_SPECTRUM")
            .unwrap()
            .array()
            .unwrap()
            .clone()
        else {
            panic!("expected Float32 WEIGHT_SPECTRUM");
        };
        wspec.fill(0.0);
        table
            .cell_accessor_mut(1, "WEIGHT_SPECTRUM")
            .unwrap()
            .set(Value::Array(ArrayValue::Float32(wspec)))
            .unwrap();
        let ArrayValue::Complex32(mut corr) = table
            .cell_accessor(2, "CORRECTED_DATA")
            .unwrap()
            .array()
            .unwrap()
            .clone()
        else {
            panic!("expected Complex32 CORRECTED_DATA");
        };
        corr[[0, 0]] = Complex32::new(f32::NAN, 0.0);
        table
            .cell_accessor_mut(2, "CORRECTED_DATA")
            .unwrap()
            .set(Value::Array(ArrayValue::Complex32(corr)))
            .unwrap();
        table.save(TableOptions::new(&edge_path)).unwrap();
    }
    drop(table);
    let ms_edge = MeasurementSet::open(&edge_path).unwrap();
    for case in [
        StreamedPlotCase {
            name: "edge_iter_spw_chan_amp_corrected_zero_wt_nan",
            data_column: MsDataColumn::Corrected,
            x_axis: MsAxis::Channel,
            y_axis: MsAxis::Amplitude,
            avgtime: Some(1e8),
            avgscan: true,
            iteraxis: Some(MsIterationAxis::SpectralWindow),
            tol: 1e-10,
            check_stream_bounds: true,
            ..Default::default()
        },
        StreamedPlotCase {
            name: "edge_bucketed_iter_spw_freq_amp_corrected_flagrow_nan",
            data_column: MsDataColumn::Corrected,
            x_axis: MsAxis::Frequency,
            y_axis: MsAxis::Amplitude,
            avgtime: Some(1e8),
            avgscan: true,
            avgfield: true,
            iteraxis: Some(MsIterationAxis::SpectralWindow),
            x_scale: 1e9,
            tol: 1e-10,
            check_stream_bounds: true,
            ..Default::default()
        },
        StreamedPlotCase {
            name: "edge_bucketed_derived_chan_amp_avgscan",
            data_column: MsDataColumn::DataMinusModel,
            x_axis: MsAxis::Channel,
            y_axis: MsAxis::Amplitude,
            avgtime: Some(1e8),
            avgscan: true,
            tol: 1e-10,
            check_stream_bounds: true,
            ..Default::default()
        },
    ] {
        assert_streamed_plotms_case(&ms_edge, &edge_path, temp.path(), case);
    }
}

#[test]
fn raw_stream_expanded_axes_colors_and_iterations_match_inline() {
    use casa_plot_data::msexplore::*;

    let (temp, path) = unpack_fixture_ms("mssel_test_small_multifield_spw.ms.tgz");
    let ms = MeasurementSet::open(&path).unwrap();
    for case in [
        StreamedPlotCase {
            name: "raw_uvdist_wt_spw",
            x_axis: MsAxis::UvDistance,
            y_axis: MsAxis::Weight,
            spw: Some("0"),
            color_by: MsColorAxis::SpectralWindow,
            tol: 1e-10,
            check_stream_bounds: true,
            ..Default::default()
        },
        StreamedPlotCase {
            name: "raw_uvwave_wt_ant1",
            x_axis: MsAxis::UvWave,
            y_axis: MsAxis::Weight,
            spw: Some("0:0~2"),
            color_by: MsColorAxis::Antenna1,
            tol: 1e-10,
            check_stream_bounds: true,
            ..Default::default()
        },
        StreamedPlotCase {
            name: "raw_time_sigma_ant2",
            x_axis: MsAxis::Time,
            y_axis: MsAxis::Sigma,
            spw: Some("0:0"),
            color_by: MsColorAxis::Antenna2,
            tol: 1e-10,
            check_stream_bounds: true,
            ..Default::default()
        },
        StreamedPlotCase {
            name: "raw_time_field_scan",
            x_axis: MsAxis::Time,
            y_axis: MsAxis::Field,
            spw: Some("0"),
            color_by: MsColorAxis::Scan,
            tol: 1e-10,
            check_stream_bounds: true,
            ..Default::default()
        },
        StreamedPlotCase {
            name: "raw_time_elev_none",
            x_axis: MsAxis::Time,
            y_axis: MsAxis::Elevation,
            spw: Some("0"),
            tol: 1e-10,
            check_stream_bounds: true,
            ..Default::default()
        },
        StreamedPlotCase {
            name: "raw_freq_amp_color_baseline",
            x_axis: MsAxis::Frequency,
            y_axis: MsAxis::Amplitude,
            spw: Some("0:0~3"),
            color_by: MsColorAxis::Baseline,
            x_scale: 1e9,
            tol: 1e-10,
            check_stream_bounds: true,
            ..Default::default()
        },
        StreamedPlotCase {
            name: "raw_uvdist_amp_color_channel",
            x_axis: MsAxis::UvDistance,
            y_axis: MsAxis::Amplitude,
            spw: Some("0:0~3"),
            color_by: MsColorAxis::Channel,
            tol: 1e-10,
            check_stream_bounds: true,
            ..Default::default()
        },
        StreamedPlotCase {
            name: "raw_freq_amp_iter_baseline_color_spw",
            x_axis: MsAxis::Frequency,
            y_axis: MsAxis::Amplitude,
            spw: Some("0,5"),
            iteraxis: Some(MsIterationAxis::Baseline),
            color_by: MsColorAxis::SpectralWindow,
            x_scale: 1e9,
            tol: 1e-10,
            check_stream_bounds: true,
            ..Default::default()
        },
        StreamedPlotCase {
            name: "raw_chan_amp_iter_field",
            x_axis: MsAxis::Channel,
            y_axis: MsAxis::Amplitude,
            spw: Some("0:0~3"),
            iteraxis: Some(MsIterationAxis::Field),
            color_by: MsColorAxis::Correlation,
            tol: 1e-10,
            check_stream_bounds: true,
            ..Default::default()
        },
        StreamedPlotCase {
            name: "raw_chan_amp_iter_scan",
            x_axis: MsAxis::Channel,
            y_axis: MsAxis::Amplitude,
            spw: Some("0:0~3"),
            iteraxis: Some(MsIterationAxis::Scan),
            tol: 1e-10,
            check_stream_bounds: true,
            ..Default::default()
        },
        StreamedPlotCase {
            name: "raw_chan_amp_iter_corr",
            x_axis: MsAxis::Channel,
            y_axis: MsAxis::Amplitude,
            spw: Some("0:0~3"),
            iteraxis: Some(MsIterationAxis::Correlation),
            tol: 1e-10,
            check_stream_bounds: true,
            ..Default::default()
        },
    ] {
        assert_streamed_plotms_case(&ms, &path, temp.path(), case);
    }

    // UV-plane plots emit conjugated (-x, -y) points matching `plotms_figure::prepare`.
    for (name, x_axis, y_axis, color_by) in [
        (
            "raw_uwave_vwave_color_chan",
            MsAxis::UWave,
            MsAxis::VWave,
            MsColorAxis::Channel,
        ),
        ("raw_u_v_none", MsAxis::U, MsAxis::V, MsColorAxis::None),
    ] {
        assert_streamed_uv_plane_case(&ms, &path, temp.path(), name, x_axis, y_axis, color_by);
    }
}

fn assert_streamed_uv_plane_case(
    ms: &MeasurementSet,
    path: &std::path::Path,
    temp_dir: &std::path::Path,
    name: &str,
    x_axis: casa_plot_data::msexplore::MsAxis,
    y_axis: casa_plot_data::msexplore::MsAxis,
    color_by: casa_plot_data::msexplore::MsColorAxis,
) {
    use casa_ms::{MeasurementSetSummaryOutputFormat, MsSelection};
    use casa_plot_data::{PlotLayerData, msexplore::*};

    let cols = || PlotMsColumnSelection {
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
    let mut plot = MsPlotSpec::from_preset(MsPlotPreset::AmplitudeVsChannel);
    plot.x_axis = x_axis;
    plot.y_axes = vec![y_axis];
    plot.color_by = color_by;
    let spec = MsExploreSpec {
        ms_path: path.to_path_buf(),
        summary_format: MeasurementSetSummaryOutputFormat::Text,
        selection: MsSelection {
            spw: Some("0:0~2".into()),
            ..Default::default()
        },
        header_items: vec![],
        page_title: None,
        exprange: MsPageExportRange::All,
        max_plot_points: usize::MAX,
        plots: vec![plot],
    };
    let (inline, _) =
        build_uncalibrated_plotms_payload(ms, &spec, cols(), false, None, false).unwrap();
    let dest = temp_dir.join(format!("{name}.bin"));
    std::fs::File::create(&dest).unwrap();
    let figure =
        build_uncalibrated_plotms_figure(ms, &spec, cols(), false, None, false, Some(&dest))
            .unwrap();
    assert!(!figure.spectra.is_empty(), "{name}: must stream");
    let MsPlotPayload::Scatter(ip) = inline else {
        panic!("{name}: expected Scatter");
    };
    let MsPlotPayload::Scatter(sp) = figure.layout else {
        panic!("{name}: expected Scatter");
    };
    assert_eq!(sp.summary, ip.summary, "{name}: summary");
    assert_eq!(sp.series.len(), ip.series.len(), "{name}: series len");
    let bytes = std::fs::read(&dest).unwrap();
    let cmp = |a: &(f64, f64), b: &(f64, f64)| a.0.total_cmp(&b.0).then(a.1.total_cmp(&b.1));
    for (s_idx, (is_, ss)) in ip.series.iter().zip(&sp.series).enumerate() {
        assert_eq!(ss.label, is_.label, "{name} s{s_idx}: label");
        let PlotLayerData::Points { x, y } = &figure.spectra[0][s_idx] else {
            panic!("{name}: expected Points");
        };
        let n = is_.points.len();
        assert_eq!(
            x.shape[0] as usize,
            2 * n,
            "{name} s{s_idx}: conjugated count"
        );
        let mut got: Vec<(f64, f64)> = (0..2 * n)
            .map(|i| {
                let xo = (x.offset_bytes + (i as u64) * x.strides_bytes[0]) as usize;
                let yo = (y.offset_bytes + (i as u64) * y.strides_bytes[0]) as usize;
                (
                    f64::from_le_bytes(bytes[xo..xo + 8].try_into().unwrap()),
                    f64::from_le_bytes(bytes[yo..yo + 8].try_into().unwrap()),
                )
            })
            .collect();
        let mut exp: Vec<(f64, f64)> = is_
            .points
            .iter()
            .copied()
            .chain(is_.points.iter().map(|&(a, b)| (-a, -b)))
            .collect();
        got.sort_by(cmp);
        exp.sort_by(cmp);
        let max_diff = got.iter().zip(&exp).fold(0.0_f64, |acc, (g, e)| {
            let rx = (g.0 - e.0).abs() / e.0.abs().max(1.0);
            let ry = (g.1 - e.1).abs() / e.1.abs().max(1.0);
            acc.max(rx).max(ry)
        });
        assert!(
            max_diff <= 1e-10,
            "{name} s{s_idx}: max rel diff {max_diff}"
        );
    }
}

#[test]
fn time_spectra_expanded_color_model_and_avgbaseline_scan_match_inline() {
    use casa_plot_data::msexplore::*;

    let (temp, path) = unpack_fixture_ms("mssel_test_small_multifield_spw.ms.tgz");
    let ms = MeasurementSet::open(&path).unwrap();
    for case in [
        StreamedPlotCase {
            name: "ts_uvwave_amp_avgch4_avgtime1e8_color_baseline",
            x_axis: MsAxis::UvWave,
            y_axis: MsAxis::Amplitude,
            avgtime: Some(1e8),
            avgchannel: Some(4),
            spw: Some("0"),
            color_by: MsColorAxis::Baseline,
            tol: 1e-10,
            check_stream_bounds: true,
            ..Default::default()
        },
        StreamedPlotCase {
            name: "ts_chan_amp_avgtime1e8_avgscan_avgbaseline",
            x_axis: MsAxis::Channel,
            y_axis: MsAxis::Amplitude,
            avgtime: Some(1e8),
            avgscan: true,
            avgbaseline: true,
            spw: Some("0"),
            tol: 1e-10,
            check_stream_bounds: true,
            ..Default::default()
        },
    ] {
        assert_streamed_plotms_case(&ms, &path, temp.path(), case);
    }

    let model_path = prepare_derived_fixture_ms(temp.path(), "ts_model.ms", false, false, false);
    let ms_model = MeasurementSet::open(&model_path).unwrap();
    for case in [
        StreamedPlotCase {
            name: "ts_model_uvwave_amp_avgch2_avgtime30",
            data_column: MsDataColumn::Model,
            x_axis: MsAxis::UvWave,
            y_axis: MsAxis::Amplitude,
            avgtime: Some(30.0),
            avgchannel: Some(2),
            tol: 1e-10,
            check_stream_bounds: true,
            ..Default::default()
        },
        StreamedPlotCase {
            name: "ts_model_chan_amp_iter_spw_avgtime1e8_avgscan",
            data_column: MsDataColumn::Model,
            x_axis: MsAxis::Channel,
            y_axis: MsAxis::Amplitude,
            avgtime: Some(1e8),
            avgscan: true,
            iteraxis: Some(MsIterationAxis::SpectralWindow),
            // Physical-row vs time-sorted f32 TimeSum32 accumulation (~1.2 f32 ULPs).
            tol: 1e-6,
            check_stream_bounds: true,
            ..Default::default()
        },
        StreamedPlotCase {
            name: "ts_derived_uvdist_amp_avgtime30_fast_identity",
            data_column: MsDataColumn::DataDivModel,
            extended_derived: true,
            x_axis: MsAxis::UvDistance,
            y_axis: MsAxis::Amplitude,
            avgtime: Some(30.0),
            tol: 1e-10,
            check_stream_bounds: true,
            ..Default::default()
        },
    ] {
        assert_streamed_plotms_case(&ms_model, &model_path, temp.path(), case);
    }
}

#[test]
fn raw_stream_uvdist_weight_without_chan_slice_checks_entire_bin() {
    use casa_core::{ArrayValue, Value};
    use casa_plot_data::msexplore::*;
    use casa_tables::{Table, TableOptions};

    let (temp, _) = unpack_fixture_ms("mssel_test_small_multifield_spw.ms.tgz");
    let wt_path = prepare_derived_fixture_ms(temp.path(), "flagged_wt_bin.ms", true, false, false);
    let mut table = Table::open(TableOptions::new(&wt_path)).unwrap();
    for row in 0..table.row_count() {
        let ArrayValue::Bool(mut flags) = table
            .cell_accessor(row, "FLAG")
            .unwrap()
            .array()
            .unwrap()
            .clone()
        else {
            panic!("expected bool FLAG");
        };
        let n_corr = flags.shape()[0];
        let n_chan = flags.shape()[1];
        assert!(n_chan >= 2, "fixture must have at least 2 channels");
        for c in 0..n_corr {
            flags[[c, 0]] = true;
            flags[[c, 1]] = false;
        }
        table
            .cell_accessor_mut(row, "FLAG")
            .unwrap()
            .set(Value::Array(ArrayValue::Bool(flags)))
            .unwrap();
    }
    table.save(TableOptions::new(&wt_path)).unwrap();
    drop(table);
    let ms_wt = MeasurementSet::open(&wt_path).unwrap();
    let case = StreamedPlotCase {
        name: "raw_uvdist_wt_spw0_ch0_flagged_ch1_clear",
        x_axis: MsAxis::UvDistance,
        y_axis: MsAxis::Weight,
        spw: Some("0"),
        tol: 1e-10,
        check_stream_bounds: true,
        ..Default::default()
    };
    assert_streamed_plotms_case(&ms_wt, &wt_path, temp.path(), case);
}

#[test]
fn raw_stream_iteraxis_baseline_color_spw_handles_fully_flagged_baseline() {
    use casa_core::{ArrayValue, ScalarValue, Value};
    use casa_plot_data::msexplore::*;
    use casa_tables::{Table, TableOptions};

    let (temp, _) = unpack_fixture_ms("mssel_test_small_multifield_spw.ms.tgz");
    let bl_path = prepare_derived_fixture_ms(temp.path(), "baseline_iter.ms", true, false, false);
    let mut table = Table::open(TableOptions::new(&bl_path)).unwrap();
    let mut victim = None;
    let mut flagged_rows = 0usize;
    for row in 0..table.row_count() {
        let ScalarValue::Int32(a1) = table
            .cell_accessor(row, "ANTENNA1")
            .unwrap()
            .scalar()
            .unwrap()
        else {
            panic!("expected i32 ANTENNA1");
        };
        let ScalarValue::Int32(a2) = table
            .cell_accessor(row, "ANTENNA2")
            .unwrap()
            .scalar()
            .unwrap()
        else {
            panic!("expected i32 ANTENNA2");
        };
        let pair = *victim.get_or_insert((*a1, *a2));
        if (*a1, *a2) == pair {
            let ArrayValue::Bool(mut flags) = table
                .cell_accessor(row, "FLAG")
                .unwrap()
                .array()
                .unwrap()
                .clone()
            else {
                panic!("expected bool FLAG");
            };
            flags.fill(true);
            table
                .cell_accessor_mut(row, "FLAG")
                .unwrap()
                .set(Value::Array(ArrayValue::Bool(flags)))
                .unwrap();
            flagged_rows += 1;
        }
    }
    assert!(flagged_rows > 0, "expected at least one baseline to flag");
    table.save(TableOptions::new(&bl_path)).unwrap();
    drop(table);
    let ms_bl = MeasurementSet::open(&bl_path).unwrap();
    let case = StreamedPlotCase {
        name: "raw_freq_amp_iter_baseline_color_spw",
        x_axis: MsAxis::Frequency,
        y_axis: MsAxis::Amplitude,
        color_by: MsColorAxis::SpectralWindow,
        iteraxis: Some(MsIterationAxis::Baseline),
        x_scale: 1e9,
        tol: 1e-10,
        check_stream_bounds: true,
        ..Default::default()
    };
    assert_streamed_plotms_case(&ms_bl, &bl_path, temp.path(), case);
}

#[test]
fn raw_stream_parallel_single_series_and_iteraxis_spw_match_inline() {
    use casa_plot_data::msexplore::*;

    // `mssel_test_small_multifield_spw.ms` has > 256 rows so `raw_stream` exercises
    // parallel single-series `Visibility`, parallel `UvPlane` (`SingleConjugate`),
    // and wave-based `iteraxis=spw` direct streaming with parallel scope projection.
    let (temp, path) = unpack_fixture_ms("mssel_test_small_multifield_spw.ms.tgz");
    let ms = MeasurementSet::open(&path).unwrap();
    assert!(
        ms.row_count() >= 256,
        "fixture must exceed parallel raw_stream threshold (got {})",
        ms.row_count()
    );
    for case in [
        StreamedPlotCase {
            name: "raw_par_freq_amp_none",
            x_axis: MsAxis::Frequency,
            y_axis: MsAxis::Amplitude,
            x_scale: 1e9,
            tol: 1e-10,
            check_stream_bounds: true,
            ..Default::default()
        },
        StreamedPlotCase {
            name: "raw_par_uvdist_amp_none",
            x_axis: MsAxis::UvDistance,
            y_axis: MsAxis::Amplitude,
            tol: 1e-10,
            check_stream_bounds: true,
            ..Default::default()
        },
        StreamedPlotCase {
            name: "direct_wave_iter_spw_chan_amp_avgscan",
            x_axis: MsAxis::Channel,
            y_axis: MsAxis::Amplitude,
            avgtime: Some(1e8),
            avgscan: true,
            iteraxis: Some(MsIterationAxis::SpectralWindow),
            tol: 1e-10,
            check_stream_bounds: true,
            ..Default::default()
        },
    ] {
        assert_streamed_plotms_case(&ms, &path, temp.path(), case);
    }
    assert_streamed_uv_plane_case(
        &ms,
        &path,
        temp.path(),
        "raw_par_uwave_vwave_none_single_conjugate",
        MsAxis::UWave,
        MsAxis::VWave,
        MsColorAxis::None,
    );
}
