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
