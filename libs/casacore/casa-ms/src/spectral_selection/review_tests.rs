// SPDX-License-Identifier: LGPL-3.0-or-later
//! Discriminating regression tests for Wave 2 `spectral_selection` scientific,
//! boundary, and CASA-parity fixes (F1–F13).

use super::*;
use casa_core::measures::direction::{DirectionRef, MDirection};
use casa_core::measures::doppler::DopplerRef;
use casa_core::measures::frequency::FrequencyRef;
use casa_core::measures::position::MPosition;

fn two_field_engine() -> MsCalEngine {
    let observatory = MPosition::new_itrf(-1_601_185.4, -5_041_977.5, 3_554_875.9);
    let field0 = MDirection::from_angles(0.0, 0.0, DirectionRef::J2000);
    let field1 = MDirection::from_angles(
        std::f64::consts::FRAC_PI_2,
        -std::f64::consts::FRAC_PI_4,
        DirectionRef::J2000,
    );
    MsCalEngine::from_parts(
        vec![observatory.clone()],
        vec![field0, field1],
        observatory,
        casa_test_support::deterministic_measures_provider(),
    )
}

#[test]
fn single_channel_cube_preserves_signed_cdelt_and_non_uniform_and_edge_channel_mode() {
    let engine = two_field_engine();
    let epoch = 59_000.0 * 86_400.0;
    let asc_freqs: Vec<f64> = (0..20).map(|i| 1.0e9 + i as f64 * 5.0e7).collect();
    let asc_widths = vec![5.0e7; 20];

    // Negative frequency width -> negative 1-channel CDELT (matches CASA 6.7.6-14 tclean).
    let freq_neg = CubeSpectralSetup::for_casa_cube_axis(
        FrequencyRef::TOPO,
        &asc_freqs,
        &asc_widths,
        Some(1),
        &CubeAxisConfig {
            outframe: FrequencyRef::TOPO,
            start: Some(CubeAxisValue::FrequencyHz {
                hz: 1.2e9,
                frame: None,
            }),
            width: Some(CubeAxisValue::FrequencyHz {
                hz: -5.0e7,
                frame: None,
            }),
            ..CubeAxisConfig::default()
        },
        epoch,
        0,
        None,
        &engine,
    )
    .unwrap();
    assert_eq!(freq_neg.output_channel_widths_hz, vec![-5.0e7]);

    // Positive radio velocity width -> negative 1-channel CDELT.
    let vel_pos = CubeSpectralSetup::for_casa_cube_axis(
        FrequencyRef::TOPO,
        &asc_freqs,
        &asc_widths,
        Some(1),
        &CubeAxisConfig {
            outframe: FrequencyRef::TOPO,
            rest_frequency_hz: Some(1.25e9),
            start: Some(CubeAxisValue::VelocityMs {
                ms: 11_991_700.0,
                frame: None,
            }),
            width: Some(CubeAxisValue::VelocityMs {
                ms: 11_991_700.0,
                frame: None,
            }),
            ..CubeAxisConfig::default()
        },
        epoch,
        0,
        None,
        &engine,
    )
    .unwrap();
    assert!(vel_pos.output_channel_widths_hz[0] < 0.0);

    // Negative channel width -> negative 1-channel CDELT.
    let chan_neg = CubeSpectralSetup::for_casa_cube_axis(
        FrequencyRef::TOPO,
        &asc_freqs,
        &asc_widths,
        Some(1),
        &CubeAxisConfig {
            outframe: FrequencyRef::TOPO,
            start: Some(CubeAxisValue::Channel(5)),
            width: Some(CubeAxisValue::Channel(-2)),
            ..CubeAxisConfig::default()
        },
        epoch,
        0,
        None,
        &engine,
    )
    .unwrap();
    assert_eq!(chan_neg.output_channel_widths_hz, vec![-1.0e8]);

    // Non-uniform SPW: 1-ch channel mode uses `widths[0] * |width|` (20 MHz), matching center.
    let nonu_f = [1.0e9, 1.015e9, 1.035e9, 1.055e9];
    let nonu_w = [1.0e7, 2.0e7, 2.0e7, 2.0e7];
    let nonu = CubeSpectralSetup::for_casa_cube_axis(
        FrequencyRef::TOPO,
        &nonu_f,
        &nonu_w,
        Some(1),
        &CubeAxisConfig {
            outframe: FrequencyRef::TOPO,
            start: Some(CubeAxisValue::Channel(0)),
            width: Some(CubeAxisValue::Channel(2)),
            ..CubeAxisConfig::default()
        },
        epoch,
        0,
        None,
        &engine,
    )
    .unwrap();
    assert_eq!(nonu.output_channel_frequencies_hz, vec![1.005e9]);
    assert_eq!(nonu.output_channel_widths_hz, vec![2.0e7]);

    // Edge bin `start=19, width=2, nchan=1` on 20-ch SPW succeeds (matches CASA tclean).
    let edge = CubeSpectralSetup::for_casa_cube_axis(
        FrequencyRef::TOPO,
        &asc_freqs,
        &asc_widths,
        Some(1),
        &CubeAxisConfig {
            outframe: FrequencyRef::TOPO,
            start: Some(CubeAxisValue::Channel(19)),
            width: Some(CubeAxisValue::Channel(2)),
            ..CubeAxisConfig::default()
        },
        epoch,
        0,
        None,
        &engine,
    )
    .unwrap();
    assert_eq!(edge.output_channel_frequencies_hz, vec![1.975e9]);
    assert_eq!(edge.output_channel_widths_hz, vec![1.0e8]);
}

#[test]
fn doppler_tracking_handles_geo_celestial_mosaics_and_offset_phase_center() {
    let engine = two_field_engine();
    let t0 = 59_000.0 * 86_400.0;
    let t_half_yr = t0 + 182.625 * 86_400.0;
    let freqs = [1.4e9, 1.400_1e9, 1.400_2e9, 1.400_3e9];
    let widths = [1.0e5; 4];

    // GEO->GEO 6-month orbital drift (~55 km/s).
    let geo_setup = CubeSpectralSetup::for_casa_cube_axis(
        FrequencyRef::GEO,
        &freqs,
        &widths,
        Some(4),
        &CubeAxisConfig {
            outframe: FrequencyRef::GEO,
            ..CubeAxisConfig::default()
        },
        t0,
        0,
        None,
        &engine,
    )
    .unwrap();
    let geo_shifted = geo_setup
        .row_source_frequencies_for_interpolation(&freqs, t_half_yr, 0, &engine)
        .unwrap();
    let f0 = engine.spectral_frame_observatory(t0, 0).unwrap();
    let f1 = engine.spectral_frame_observatory(t_half_yr, 0).unwrap();
    let expected_geo =
        prepare_frequency_conversion(FrequencyRef::GEO, FrequencyRef::LSRK, Some(&f1), Some(&f1))
            .unwrap()
            .convert_hz(1.0)
            / prepare_frequency_conversion(
                FrequencyRef::GEO,
                FrequencyRef::LSRK,
                Some(&f0),
                Some(&f0),
            )
            .unwrap()
            .convert_hz(1.0);
    assert!((geo_shifted[0] - freqs[0] * expected_geo).abs() < 1.0e-3);

    // Cross-field LSRD/GALACTO/CMB same-frame tracking.
    let ref_f0 = engine.spectral_frame_observatory(t0, 0).unwrap();
    let ref_f1 = engine.spectral_frame_observatory(t0, 1).unwrap();
    for frame in [FrequencyRef::LSRD, FrequencyRef::GALACTO, FrequencyRef::CMB] {
        let setup = CubeSpectralSetup::for_casa_cube_axis(
            frame,
            &freqs,
            &widths,
            Some(4),
            &CubeAxisConfig {
                outframe: frame,
                ..CubeAxisConfig::default()
            },
            t0,
            0,
            None,
            &engine,
        )
        .unwrap();
        let got = setup
            .row_source_frequencies_for_interpolation(&freqs, t0, 1, &engine)
            .unwrap();
        let expected =
            prepare_frequency_conversion(frame, FrequencyRef::LSRK, Some(&ref_f1), Some(&ref_f1))
                .unwrap()
                .convert_hz(1.0)
                / prepare_frequency_conversion(
                    frame,
                    FrequencyRef::LSRK,
                    Some(&ref_f0),
                    Some(&ref_f0),
                )
                .unwrap()
                .convert_hz(1.0);
        assert!((got[0] - freqs[0] * expected).abs() < 1.0e-3, "{frame:?}");
    }

    // Cross-frame mosaics (TOPO->LSRK, LSRK->TOPO, TOPO->BARY) must evaluate each
    // side in its own field's frame via LSRK.
    for (src_ref, out_ref) in [
        (FrequencyRef::TOPO, FrequencyRef::LSRK),
        (FrequencyRef::LSRK, FrequencyRef::TOPO),
        (FrequencyRef::TOPO, FrequencyRef::BARY),
    ] {
        let setup = CubeSpectralSetup::for_casa_cube_axis(
            src_ref,
            &freqs,
            &widths,
            Some(4),
            &CubeAxisConfig {
                outframe: out_ref,
                ..CubeAxisConfig::default()
            },
            t0,
            0,
            None,
            &engine,
        )
        .unwrap();
        let got = setup
            .row_source_frequencies_for_interpolation(&freqs, t0, 1, &engine)
            .unwrap();
        let src_to_lsrk = if src_ref == FrequencyRef::LSRK {
            1.0
        } else {
            prepare_frequency_conversion(src_ref, FrequencyRef::LSRK, Some(&ref_f1), Some(&ref_f1))
                .unwrap()
                .convert_hz(1.0)
        };
        let out_to_lsrk = if out_ref == FrequencyRef::LSRK {
            1.0
        } else {
            prepare_frequency_conversion(out_ref, FrequencyRef::LSRK, Some(&ref_f0), Some(&ref_f0))
                .unwrap()
                .convert_hz(1.0)
        };
        assert!(
            (got[0] - freqs[0] * (src_to_lsrk / out_to_lsrk)).abs() < 1.0e-3,
            "{src_ref:?}->{out_ref:?}"
        );
    }

    // Offset phase_center_direction is preserved by CubeSpectralSetup.
    let offset_dir = MDirection::from_angles(
        std::f64::consts::PI,
        -std::f64::consts::FRAC_PI_4,
        DirectionRef::J2000,
    );
    let setup_offset = CubeSpectralSetup::for_casa_cube_axis(
        FrequencyRef::TOPO,
        &freqs,
        &widths,
        Some(4),
        &CubeAxisConfig {
            outframe: FrequencyRef::TOPO,
            ..CubeAxisConfig::default()
        },
        t0,
        0,
        Some(offset_dir.clone()),
        &engine,
    )
    .unwrap();
    let got_offset = setup_offset
        .row_source_frequencies_for_interpolation(&freqs, t0, 0, &engine)
        .unwrap();
    let offset_frame = engine
        .spectral_frame_observatory_direction(t0, offset_dir)
        .unwrap();
    let expected_offset = prepare_frequency_conversion(
        FrequencyRef::TOPO,
        FrequencyRef::LSRK,
        Some(&ref_f0),
        Some(&ref_f0),
    )
    .unwrap()
    .convert_hz(1.0)
        / prepare_frequency_conversion(
            FrequencyRef::TOPO,
            FrequencyRef::LSRK,
            Some(&offset_frame),
            Some(&offset_frame),
        )
        .unwrap()
        .convert_hz(1.0);
    assert!((got_offset[0] - freqs[0] * expected_offset).abs() < 1.0e-3);
}

#[test]
fn source_channel_support_captures_annual_and_diurnal_interior_doppler_extrema() {
    let engine = two_field_engine();

    // 1-year multi-epoch 100 GHz track: endpoints t_start & t_end share Earth's
    // orbital velocity while t_mid (+6 months) shifts across the SPW.
    let chan_w = 1.0e5;
    let spw_f: Vec<f64> = (0..200).map(|i| 100.0e9 + i as f64 * chan_w).collect();
    let spw_w = vec![chan_w; 200];
    let t_start = 59_000.0 * 86_400.0;
    let t_mid = t_start + 182.625 * 86_400.0;
    let t_end = t_start + 365.25 * 86_400.0;
    let mid_frame = engine.spectral_frame_observatory(t_mid, 0).unwrap();
    let mid_lsrk = prepare_frequency_conversion(
        FrequencyRef::TOPO,
        FrequencyRef::LSRK,
        Some(&mid_frame),
        Some(&mid_frame),
    )
    .unwrap()
    .convert_hz(spw_f[100]);
    let setup_yr = CubeSpectralSetup::for_casa_cube_axis(
        FrequencyRef::TOPO,
        &spw_f,
        &spw_w,
        Some(4),
        &CubeAxisConfig {
            outframe: FrequencyRef::LSRK,
            start: Some(CubeAxisValue::FrequencyHz {
                hz: mid_lsrk,
                frame: None,
            }),
            width: Some(CubeAxisValue::FrequencyHz {
                hz: chan_w,
                frame: None,
            }),
            ..CubeAxisConfig::default()
        },
        t_start,
        0,
        None,
        &engine,
    )
    .unwrap();
    let support_yr = setup_yr
        .source_channel_support(&spw_f, &spw_w, [t_start, t_end], 0, &engine)
        .unwrap();
    let mid_used: Vec<usize> = setup_yr
        .row_spectral_contributions(&spw_f, &spw_w, t_mid, 0, &engine)
        .unwrap()
        .output_channel_contributions
        .into_iter()
        .flatten()
        .map(|c| c.source_channel)
        .collect();
    assert!(!mid_used.is_empty());
    for ch in &mid_used {
        assert!(
            support_yr.indices.contains(ch),
            "annual support {:?} missed active interior channel {ch}",
            support_yr.indices
        );
    }

    // 24-hour diurnal 345 GHz ALMA track (50 kHz channels).
    let chan_w_alma = 5.0e4;
    let alma_f: Vec<f64> = (0..100).map(|i| 345.0e9 + i as f64 * chan_w_alma).collect();
    let alma_w = vec![chan_w_alma; 100];
    let t_d12 = t_start + 12.0 * 3_600.0;
    let t_d24 = t_start + 24.0 * 3_600.0;
    let d12_frame = engine.spectral_frame_observatory(t_d12, 0).unwrap();
    let d12_lsrk = prepare_frequency_conversion(
        FrequencyRef::TOPO,
        FrequencyRef::LSRK,
        Some(&d12_frame),
        Some(&d12_frame),
    )
    .unwrap()
    .convert_hz(alma_f[50]);
    let setup_day = CubeSpectralSetup::for_casa_cube_axis(
        FrequencyRef::TOPO,
        &alma_f,
        &alma_w,
        Some(2),
        &CubeAxisConfig {
            outframe: FrequencyRef::LSRK,
            start: Some(CubeAxisValue::FrequencyHz {
                hz: d12_lsrk,
                frame: None,
            }),
            width: Some(CubeAxisValue::FrequencyHz {
                hz: chan_w_alma,
                frame: None,
            }),
            ..CubeAxisConfig::default()
        },
        t_start,
        0,
        None,
        &engine,
    )
    .unwrap();
    let support_day = setup_day
        .source_channel_support(&alma_f, &alma_w, [t_start, t_d24], 0, &engine)
        .unwrap();
    let d12_used: Vec<usize> = setup_day
        .row_spectral_contributions(&alma_f, &alma_w, t_d12, 0, &engine)
        .unwrap()
        .output_channel_contributions
        .into_iter()
        .flatten()
        .map(|c| c.source_channel)
        .collect();
    assert!(!d12_used.is_empty());
    for ch in &d12_used {
        assert!(
            support_day.indices.contains(ch),
            "diurnal support {:?} missed active 12h channel {ch}",
            support_day.indices
        );
    }
}

#[test]
fn axis_overflows_velocity_domain_tabular_veltypes_and_contributions_are_hardened() {
    // F8: integer overflow checks return Err instead of panicking.
    assert!(resolve_contiguous_channel_selection(&[1.0, 2.0], Some(1), Some(usize::MAX)).is_err());
    assert!(
        casa_transformed_channel_mode_output_channels(
            &[2.0, 1.0],
            &[1.0, 1.0],
            i32::MIN,
            1,
            Some(1)
        )
        .is_err()
    );

    // F10: velocity_ms_from_frequency_hz & casa_regrid_request domain validation.
    assert!(velocity_ms_from_frequency_hz(1.0e9, 0.0, DopplerRef::RADIO).is_err());
    assert!(velocity_ms_from_frequency_hz(1.0e9, -1.0e9, DopplerRef::BETA).is_err());
    assert!(velocity_ms_from_frequency_hz(0.0, 1.0e9, DopplerRef::Z).is_err());
    assert!(velocity_ms_from_frequency_hz(f64::NAN, 1.0e9, DopplerRef::RADIO).is_err());
    assert!(velocity_ms_from_frequency_hz(1.0e9, 1.0e9, DopplerRef::GAMMA).is_err());
    assert!(velocity_ms_from_frequency_hz(1.0e9, 1.0e9, DopplerRef::RATIO).is_err());
    assert!(
        casa_regrid_request(
            &CubeAxisConfig {
                veltype: DopplerRef::BETA,
                rest_frequency_hz: Some(1.25e9),
                start: Some(CubeAxisValue::Doppler {
                    value: 2.0,
                    convention: DopplerRef::BETA,
                }),
                ..CubeAxisConfig::default()
            },
            Some(4),
        )
        .is_err()
    );

    // F12: output_channel_table_hz populated for channel/frequency optical & BETA/GAMMA cubes.
    let engine = two_field_engine();
    let epoch = 59_000.0 * 86_400.0;
    let asc_freqs: Vec<f64> = (0..10).map(|i| 1.0e9 + i as f64 * 5.0e7).collect();
    let asc_widths = vec![5.0e7; 10];
    let chan_opt = CubeSpectralSetup::for_casa_cube_axis(
        FrequencyRef::TOPO,
        &asc_freqs,
        &asc_widths,
        Some(4),
        &CubeAxisConfig {
            outframe: FrequencyRef::TOPO,
            veltype: DopplerRef::Z,
            start: Some(CubeAxisValue::Channel(1)),
            width: Some(CubeAxisValue::Channel(1)),
            ..CubeAxisConfig::default()
        },
        epoch,
        0,
        None,
        &engine,
    )
    .unwrap();
    assert_eq!(
        chan_opt.output_channel_table_hz.as_deref(),
        Some(chan_opt.output_channel_frequencies_hz.as_slice())
    );
    let freq_beta = CubeSpectralSetup::for_casa_cube_axis(
        FrequencyRef::TOPO,
        &asc_freqs,
        &asc_widths,
        Some(4),
        &CubeAxisConfig {
            outframe: FrequencyRef::TOPO,
            veltype: DopplerRef::BETA,
            start: Some(CubeAxisValue::FrequencyHz {
                hz: 1.1e9,
                frame: None,
            }),
            width: Some(CubeAxisValue::FrequencyHz {
                hz: 5.0e7,
                frame: None,
            }),
            ..CubeAxisConfig::default()
        },
        epoch,
        0,
        None,
        &engine,
    )
    .unwrap();
    assert!(freq_beta.output_channel_table_hz.is_some());

    // F7: directional nearest_channel_index, NaN rejection, floor(c+0.5), non-uniform map.
    assert_eq!(
        nearest_channel_index(&[100.0, 102.0, 110.0], 105.0),
        Some(1)
    );
    assert!(linear_channel_contributions(&[10.0], &[10.0], &[2.0], f64::NAN).is_empty());
    assert!(
        spectral_interpolation_contributions(
            &[100.0],
            &[100.0],
            &[10.0],
            CubeInterpolation::Nearest,
            1.0e12,
        )
        .is_empty()
    );
    assert_eq!(
        build_source_channel_output_map(&[95.0, 105.0], &[100.0, 110.0, 120.0], &[10.0; 3]),
        vec![Some(0), Some(1)]
    );
    let opt_out = [1.5e9, 1.35e9, 1.227_27e9, 1.125e9, 1.038_46e9];
    assert_eq!(
        build_source_channel_output_map(&[opt_out[4]], &opt_out, &[]),
        vec![Some(4)]
    );
}
