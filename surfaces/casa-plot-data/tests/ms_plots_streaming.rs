// SPDX-License-Identifier: LGPL-3.0-or-later

mod ms_plots_support;

use casa_ms::MeasurementSet;
use ms_plots_support::{
    DEFAULT_COLUMNS, PointComparison, StreamedPlotCase, assert_streamed_plotms_case,
    prepare_derived_fixture_ms, rel_diff, unpack_fixture_ms,
};

#[test]
fn streamed_nonfinite_values_must_match_on_both_sides() {
    for value in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        assert_eq!(rel_diff(value, value), 0.0);
        assert!(rel_diff(1.0, value) > 1e-10);
        assert!(rel_diff(value, 1.0) > 1e-10);
    }
    assert!(rel_diff(f64::INFINITY, f64::NEG_INFINITY) > 1e-10);
    assert!(rel_diff(f64::NAN, f64::INFINITY) > 1e-10);
}

#[test]
fn streamed_points_tie_signed_zeros_and_nan_encodings_before_pairing() {
    use casa_plot_data::{PlotArrayDtype, PlotLayerData, plot_array_view};
    let view = |offset| plot_array_view(offset, vec![3], vec![16], PlotArrayDtype::F64Le);
    let bytes = [0., -f64::NAN, -0., 2., 0., 1.].map(f64::to_le_bytes);
    ms_plots_support::assert_streamed_points(
        &PlotLayerData::Points {
            x: view(0),
            y: view(8),
        },
        bytes.as_flattened(),
        &[(0., 1.), (0., f64::NAN), (0., 2.)],
        &StreamedPlotCase::default(),
        "nonfinite ties panel 0 series 0",
    );
}

#[test]
#[should_panic(expected = "short Y panel 0 series 0: y shape")]
fn streamed_points_reject_truncated_y_even_when_the_bytes_exist() {
    use casa_plot_data::{PlotArrayDtype, PlotLayerData, plot_array_view};
    let layer = PlotLayerData::Points {
        x: plot_array_view(0, vec![2], vec![16], PlotArrayDtype::F64Le),
        y: plot_array_view(8, vec![1], vec![16], PlotArrayDtype::F64Le),
    };
    ms_plots_support::assert_streamed_points(
        &layer,
        &[0; 32],
        &[(0., 0.); 2],
        &StreamedPlotCase::default(),
        "short Y panel 0 series 0",
    );
}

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
    // Averaging equal channel frequencies can shift X by one ULP. Quantize
    // only the sort key so that ties are resolved by Y before comparing raw pairs.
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
        assert_streamed_plotms_case(
            &ms,
            &path,
            temp.path(),
            StreamedPlotCase {
                comparison: PointComparison::QuantizedX(1e-3),
                ..case
            },
        );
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
    assert_streamed_plotms_case(
        ms,
        path,
        temp_dir,
        StreamedPlotCase {
            name,
            x_axis,
            y_axis,
            color_by,
            spw: Some("0:0~2"),
            comparison: PointComparison::ConjugateUv,
            tol: 1e-10,
            ..Default::default()
        },
    );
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

fn build_three_window_multi_obs_fixture(
    temp_dir: &std::path::Path,
    src_path: &std::path::Path,
) -> (std::path::PathBuf, Vec<i32>) {
    use std::collections::{BTreeMap, BTreeSet};

    use casa_core::{ScalarValue, Value};
    use casa_plot_data::msexplore::selected_i32_values;
    use casa_tables::{Table, TableOptions};

    let dst_path = temp_dir.join("three_window_multi_obs.ms");
    let mut stack = vec![(src_path.to_path_buf(), dst_path.clone())];
    while let Some((from, to)) = stack.pop() {
        std::fs::create_dir_all(&to).unwrap();
        for entry in std::fs::read_dir(&from).unwrap() {
            let entry = entry.unwrap();
            let src = entry.path();
            let dst = to.join(entry.file_name());
            if src.is_dir() {
                stack.push((src, dst));
            } else {
                std::fs::copy(&src, &dst).unwrap();
            }
        }
    }

    let ms_orig = MeasurementSet::open(&dst_path).unwrap();
    let dd = ms_orig.data_description().unwrap();
    let spw_table = ms_orig.spectral_window().unwrap();
    let main_ro = ms_orig.main_table();
    let all_rows: Vec<usize> = (0..main_ro.row_count()).collect();
    let ddid_col = selected_i32_values(main_ro, "DATA_DESC_ID", &all_rows).unwrap();
    let fld_col = selected_i32_values(main_ro, "FIELD_ID", &all_rows).unwrap();
    let a1_col = selected_i32_values(main_ro, "ANTENNA1", &all_rows).unwrap();
    let a2_col = selected_i32_values(main_ro, "ANTENNA2", &all_rows).unwrap();
    let mut by_key: BTreeMap<(i32, i32, i32, i32), Vec<usize>> = BTreeMap::new();
    let mut eligible_spws = BTreeSet::new();
    for row in 0..main_ro.row_count() {
        let spw = dd.spectral_window_id(ddid_col[row] as usize).unwrap();
        if spw_table.num_chan(spw as usize).unwrap() >= 5 {
            by_key
                .entry((spw, fld_col[row], a1_col[row], a2_col[row]))
                .or_default()
                .push(row);
        }
    }
    for (&(spw, _, _, _), rows) in &by_key {
        if rows.len() >= 2 {
            eligible_spws.insert(spw);
        }
    }
    let chosen_spws: Vec<i32> = eligible_spws.into_iter().take(3).collect();
    assert_eq!(chosen_spws.len(), 3, "fixture must provide 3 SPWs");
    drop(ms_orig);

    let mut table = Table::open(TableOptions::new(&dst_path)).unwrap();
    let thirty_days_s = 30.0 * 86_400.0;
    let mut shifted_rows = 0usize;
    for (&(spw, _, _, _), rows) in &by_key {
        if !chosen_spws.contains(&spw) || rows.len() < 2 {
            continue;
        }
        let split = rows.len() / 2;
        for &row in &rows[..split] {
            table
                .cell_accessor_mut(row, "OBSERVATION_ID")
                .unwrap()
                .set(Value::Scalar(ScalarValue::Int32(0)))
                .unwrap();
        }
        for &row in &rows[split..] {
            table
                .cell_accessor_mut(row, "OBSERVATION_ID")
                .unwrap()
                .set(Value::Scalar(ScalarValue::Int32(1)))
                .unwrap();
            let scan = match table
                .cell_accessor(row, "SCAN_NUMBER")
                .unwrap()
                .scalar()
                .unwrap()
            {
                ScalarValue::Int32(v) => *v,
                other => panic!("unexpected SCAN_NUMBER {other:?}"),
            };
            table
                .cell_accessor_mut(row, "SCAN_NUMBER")
                .unwrap()
                .set(Value::Scalar(ScalarValue::Int32(scan + 100)))
                .unwrap();
            for col in ["TIME", "TIME_CENTROID"] {
                let t = match table.cell_accessor(row, col).unwrap().scalar().unwrap() {
                    ScalarValue::Float64(v) => *v,
                    other => panic!("unexpected {col} {other:?}"),
                };
                table
                    .cell_accessor_mut(row, col)
                    .unwrap()
                    .set(Value::Scalar(ScalarValue::Float64(t + thirty_days_s)))
                    .unwrap();
            }
            shifted_rows += 1;
        }
    }
    assert!(shifted_rows > 0);
    table.save(TableOptions::new(&dst_path)).unwrap();
    drop(table);

    // Mark the spectral windows TOPO (casacore MFrequency::TOPO = 5) so the
    // 30-day gap between observations produces a genuine TOPO->LSRK Doppler shift.
    let spw_path = dst_path.join("SPECTRAL_WINDOW");
    let mut spw_tbl = Table::open(TableOptions::new(&spw_path)).unwrap();
    for row in 0..spw_tbl.row_count() {
        spw_tbl
            .cell_accessor_mut(row, "MEAS_FREQ_REF")
            .unwrap()
            .set(Value::Scalar(ScalarValue::Int32(5)))
            .unwrap();
    }
    spw_tbl.save(TableOptions::new(&spw_path)).unwrap();
    (dst_path, chosen_spws)
}

#[derive(Debug)]
struct RecordedTextPoint {
    x: f64,
    y: f64,
    channel: usize,
    scan: i32,
    field: i32,
    ant1: i32,
    ant2: i32,
    time_s: f64,
    frequency_ghz: f64,
    window: i32,
    pol: String,
    observation: i32,
}

#[derive(Default)]
struct RecordingTextSink {
    panels: usize,
    points: Vec<RecordedTextPoint>,
}

impl casa_plot_data::msexplore::PlotMsTextSink for RecordingTextSink {
    fn begin_panel(
        &mut self,
        panel_index: usize,
        x_axis: casa_plot_data::msexplore::MsAxis,
        y_axis: casa_plot_data::msexplore::MsAxis,
    ) -> Result<(), String> {
        assert_eq!(panel_index, self.panels);
        assert_eq!(x_axis, casa_plot_data::msexplore::MsAxis::Velocity);
        assert_eq!(y_axis, casa_plot_data::msexplore::MsAxis::Amplitude);
        self.panels += 1;
        Ok(())
    }

    fn write_point(
        &mut self,
        p: casa_plot_data::msexplore::PlotMsTextPoint<'_>,
    ) -> Result<(), String> {
        self.points.push(RecordedTextPoint {
            x: p.x,
            y: p.y,
            channel: p.channel,
            scan: p.scan,
            field: p.field,
            ant1: p.ant1,
            ant2: p.ant2,
            time_s: p.time_s,
            frequency_ghz: p.frequency_ghz,
            window: p.window,
            pol: p.pol.to_string(),
            observation: p.observation,
        });
        Ok(())
    }
}

fn assert_streamed_velocity_text_matches_inline(
    ms: &MeasurementSet,
    spec: &casa_plot_data::msexplore::MsExploreSpec,
    chosen_spws: &[i32],
) {
    use std::collections::{BTreeMap, BTreeSet};

    use casa_plot_data::msexplore::*;

    let stream = |verbose| {
        let mut sink = RecordingTextSink::default();
        let streamed = try_stream_uncalibrated_plotms_text(
            ms,
            spec,
            &DEFAULT_COLUMNS,
            false,
            None,
            verbose,
            1,
            &mut sink,
        )
        .unwrap();
        assert!(
            streamed.is_some(),
            "expected streamed text path, verbose={verbose}"
        );
        assert_eq!(sink.panels, 1, "verbose={verbose}");
        sink.points
    };
    let verbose = stream(true);
    let compact = stream(false);
    assert_eq!(compact.len(), verbose.len());
    for (v, c) in verbose.iter().zip(&compact) {
        assert!((v.x - c.x).abs() <= 1e-12);
        assert!((v.y - c.y).abs() <= 1e-12);
    }

    let (inline, _) =
        build_uncalibrated_plotms_payload(ms, spec, DEFAULT_COLUMNS, false, None, false).unwrap();
    let MsPlotPayload::Scatter(scatter) = inline else {
        panic!("expected Scatter payload");
    };
    let main_tbl = ms.main_table();
    let all_rows: Vec<usize> = (0..main_tbl.row_count()).collect();
    let obs_all = selected_i32_values(main_tbl, "OBSERVATION_ID", &all_rows).unwrap();
    let a1_all = selected_i32_values(main_tbl, "ANTENNA1", &all_rows).unwrap();
    let a2_all = selected_i32_values(main_tbl, "ANTENNA2", &all_rows).unwrap();
    let mut inline_pts = Vec::new();
    let has_freqframe = spec.plots[0].transforms.freqframe.is_some();
    for s in &scatter.series {
        let scan_field = match s.plotms_averaged_ids.as_ref() {
            Some(MsScatterPlotMsAverageIds::ScanAndField(ids)) => Some(ids.as_ref()),
            _ => None,
        };
        for i in 0..s.points.len() {
            let prov = &s.provenance[i];
            let meta = s.plotms_metadata[i];
            let sf = scan_field.and_then(|ids| meta.averaging_group.map(|g| ids[g]));
            inline_pts.push((
                prov.plotms_order(meta.averaging_group),
                s.points[i].0,
                s.points[i].1,
                meta.channel,
                sf,
                a1_all[prov.row],
                a2_all[prov.row],
                meta.average_time.unwrap(),
                s.plotms_reporting_frequencies_hz.get(i).map(|&hz| hz / 1e9),
                obs_all[prov.row],
            ));
        }
    }
    inline_pts.sort_by_key(|p| p.0);
    assert_eq!(verbose.len(), inline_pts.len());

    type VelKey = (i32, i32, i32, i32, usize, String);
    let mut obs_by_spw: BTreeMap<i32, BTreeSet<i32>> = BTreeMap::new();
    let mut vel_by_key: BTreeMap<VelKey, BTreeMap<i32, f64>> = BTreeMap::new();
    for (got, exp) in verbose.iter().zip(&inline_pts) {
        let rel_x = rel_diff(got.x, exp.1);
        let rel_y = rel_diff(got.y, exp.2);
        assert!(rel_x <= 1e-10, "velocity diff: {} vs {}", got.x, exp.1);
        assert!(rel_y <= 1e-10, "amp diff: {} vs {}", got.y, exp.2);
        assert_eq!(got.channel, exp.3);
        if let Some((exp_scan, exp_field)) = exp.4 {
            assert_eq!((got.scan, got.field), (exp_scan, exp_field));
        }
        assert_eq!((got.ant1, got.ant2), (exp.5, exp.6));
        assert!((got.time_s - exp.7).abs() <= 1e-6);
        if let Some(exp_freq_ghz) = exp.8 {
            assert!((got.frequency_ghz - exp_freq_ghz).abs() <= 1e-9);
        }
        assert_eq!(got.observation, exp.9);
        obs_by_spw
            .entry(got.window)
            .or_default()
            .insert(got.observation);
        vel_by_key
            .entry((
                got.window,
                got.field,
                got.ant1,
                got.ant2,
                got.channel,
                got.pol.clone(),
            ))
            .or_default()
            .insert(got.observation, got.x);
    }

    assert_eq!(obs_by_spw.len(), 3, "expected all 3 SPWs in output");
    for &spw in chosen_spws {
        assert_eq!(
            obs_by_spw[&spw],
            BTreeSet::from([0, 1]),
            "SPW {spw} must preserve both observations under avgscan=True"
        );
    }
    if has_freqframe {
        let shifted_pairs = vel_by_key
            .values()
            .filter(|m| {
                m.get(&0)
                    .zip(m.get(&1))
                    .is_some_and(|(v0, v1)| (v1 - v0).abs() > 1.0)
            })
            .count();
        assert!(
            shifted_pairs > 0,
            "expected distinct LSRK Doppler velocities across observations 30 days apart"
        );
    }
}

#[test]
fn three_window_multi_obs_velocity_lsrk_figure_and_text_stream_match_inline() {
    use casa_plot_data::msexplore::*;

    let (temp, src_path) = unpack_fixture_ms("mssel_test_small_multifield_spw.ms.tgz");
    let (dst_path, chosen_spws) = build_three_window_multi_obs_fixture(temp.path(), &src_path);
    let ms = MeasurementSet::open(&dst_path).unwrap();
    let spw_expr = chosen_spws
        .iter()
        .map(i32::to_string)
        .collect::<Vec<_>>()
        .join(",");

    for (name, freqframe, restfreq, comparison) in [
        (
            "m100_3spw_multi_obs_vel_lsrk",
            Some("LSRK"),
            Some("115.271201800GHz"),
            PointComparison::Direct,
        ),
        // Untransformed channel means can differ by one ULP on SPW 3.
        // Quantize only for figure sorting. The text check keeps exact point order.
        (
            "m100_3spw_multi_obs_vel_notrans",
            None,
            None,
            PointComparison::QuantizedX(1e6),
        ),
    ] {
        let spec = assert_streamed_plotms_case(
            &ms,
            &dst_path,
            temp.path(),
            StreamedPlotCase {
                name,
                x_axis: MsAxis::Velocity,
                y_axis: MsAxis::Amplitude,
                avgtime: Some(1e8),
                avgchannel: Some(5),
                avgscan: true,
                color_by: MsColorAxis::SpectralWindow,
                spw: Some(&spw_expr),
                freqframe,
                restfreq,
                comparison,
                tol: 1e-10,
                check_stream_bounds: true,
                ..Default::default()
            },
        );
        assert_streamed_velocity_text_matches_inline(&ms, &spec, &chosen_spws);
    }
}
