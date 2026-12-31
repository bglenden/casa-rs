// SPDX-License-Identifier: LGPL-3.0-or-later
//! The CASA rule `regrid` ports, pinned with the spectral axes CASA
//! 6.7.6.14's tclean wrote (`niter=0`, `outframe='TOPO'`, so that no frame
//! conversion enters) for `refim_point.ms` and
//! `refim_point_descendingfreqs.ms` from casatestdata: spectral window 0,
//! 20 TOPO channels of 50 MHz from 1.0 to 1.95 GHz, `restfreq='1.25GHz'`.

use super::super::casa_regridded_image_axis_hz;
use super::*;
use casa_core::measures::doppler::DopplerRef;

/// `refim_point.ms` spectral window 0 as its `CHAN_FREQ` stores it.
fn ascending_hz() -> Vec<f64> {
    let mut frequencies_hz = (0..20)
        .map(|channel| 1.0e9 + f64::from(channel) * 5.0e7)
        .collect::<Vec<_>>();
    frequencies_hz[0] = 999_999_999.999_999_9;
    frequencies_hz[1] = 1_049_999_999.999_999_9;
    frequencies_hz
}

/// `refim_point_descendingfreqs.ms` spectral window 0.
fn descending_hz() -> Vec<f64> {
    let mut frequencies_hz = ascending_hz();
    frequencies_hz.reverse();
    frequencies_hz
}

const WIDTHS_HZ: [f64; 20] = [5.0e7; 20];
const REST_HZ: f64 = 1.25e9;

fn request(
    quantity: RegridQuantity,
    start: Option<f64>,
    width: Option<f64>,
    nchan: usize,
) -> RegridRequest {
    RegridRequest {
        quantity,
        start,
        width,
        nchan: Some(nchan),
        rest_frequency_hz: REST_HZ,
    }
}

fn channels(request: &RegridRequest, frequencies_hz: &[f64]) -> CasaChannelFrequencies {
    casa_channel_frequencies(request, frequencies_hz, &WIDTHS_HZ).unwrap()
}

/// The image axis tclean writes for `request` with `veltype`.
fn image_axis(request: &RegridRequest, frequencies_hz: &[f64], veltype: DopplerRef) -> Vec<f64> {
    casa_regridded_image_axis_hz(&channels(request, frequencies_hz), request, veltype)
}

/// CASA's linear axis: `crval + k·cdelt`.
fn linear(first_hz: f64, increment_hz: f64, nchan: usize) -> Vec<f64> {
    (0..nchan)
        .map(|plane| first_hz + plane as f64 * increment_hz)
        .collect()
}

#[test]
fn radio_velocity_start_below_the_data_clamps_the_band_centre_to_the_lower_edge() {
    // test_cube_11: start='11991.7km/s' is 1199999992.995 Hz, and the band
    // of ten 50 MHz channels below it would be centred at 974999993 Hz,
    // under the data's lower edge at 975 MHz. `regridChanBounds` resets
    // the centre to that edge, which puts the first channel at 1.2 GHz
    // exactly; it is not a snap to the nearest data channel.
    let grid = request(RegridQuantity::RadioVelocity, Some(11_991_700.0), None, 10);
    let exact_hz = REST_HZ * (1.0 - 11_991_700.0 / C);
    assert!((exact_hz - 1_199_999_992.995_154).abs() < 1e-3);
    assert_eq!(
        image_axis(&grid, &ascending_hz(), DopplerRef::RADIO),
        linear(1.2e9, -5.0e7, 10)
    );
}

#[test]
fn radio_velocity_start_inside_the_data_is_kept_exactly() {
    // test_cube_11 at start='11977.6km/s' (test_cube_12's start, in TOPO):
    // the band centre lies inside the data, so the first channel is the
    // start's radio-velocity frequency, not the data channel at 1.2 GHz.
    let grid = request(RegridQuantity::RadioVelocity, Some(11_977_600.0), None, 10);
    assert_eq!(
        image_axis(&grid, &ascending_hz(), DopplerRef::RADIO),
        linear(1_200_058_783.666_932_8, -5.0e7, 10)
    );
}

#[test]
fn radio_velocity_width_sets_the_order_and_the_channel_width() {
    // test_cube_9 and test_cube_10: no start, so the band starts at the
    // data's lower edge; a positive velocity width runs down in frequency.
    let down = request(RegridQuantity::RadioVelocity, None, Some(23_983_400.0), 10);
    assert_eq!(
        image_axis(&down, &ascending_hz(), DopplerRef::RADIO),
        linear(1_925_000_133.092_070_6, -100_000_014.009_691_72, 10)
    );
    let up = request(RegridQuantity::RadioVelocity, None, Some(-23_983_400.0), 10);
    assert_eq!(
        image_axis(&up, &ascending_hz(), DopplerRef::RADIO),
        linear(1_025_000_007.004_846_6, 100_000_014.009_691_72, 10)
    );
    let both = request(
        RegridQuantity::RadioVelocity,
        Some(11_991_700.0),
        Some(11_991_700.0),
        6,
    );
    assert_eq!(
        image_axis(&both, &ascending_hz(), DopplerRef::RADIO),
        linear(1_199_999_992.995_154_4, -50_000_007.004_846_57, 6)
    );
}

#[test]
fn frequency_start_is_kept_exactly_and_its_edge_clamped_into_the_data() {
    // test_cube_6 and test_cube_8.
    let start = request(RegridQuantity::Frequency, Some(1.1e9), None, 10);
    assert_eq!(
        image_axis(&start, &ascending_hz(), DopplerRef::RADIO),
        linear(1.1e9, 5.0e7, 10)
    );
    let downward = request(RegridQuantity::Frequency, Some(1.5e9), Some(-5.0e7), 10);
    assert_eq!(
        image_axis(&downward, &ascending_hz(), DopplerRef::RADIO),
        linear(1.5e9, -5.0e7, 10)
    );
    // test_cube_5: no start, so the band starts at the data's lower edge.
    let wide = request(RegridQuantity::Frequency, None, Some(1.0e8), 10);
    assert_eq!(
        image_axis(&wide, &ascending_hz(), DopplerRef::RADIO),
        linear(1.025e9, 1.0e8, 10)
    );
    // A frequency grid's starting edge (not its centre) is kept within the
    // data: below the data it moves up to the lower edge, above it down to
    // the upper edge.
    let low = request(RegridQuantity::Frequency, Some(0.9e9), None, 5);
    assert_eq!(
        image_axis(&low, &ascending_hz(), DopplerRef::RADIO),
        linear(1.0e9, 5.0e7, 5)
    );
    let high = request(RegridQuantity::Frequency, Some(2.5e9), None, 5);
    assert_eq!(
        image_axis(&high, &ascending_hz(), DopplerRef::RADIO),
        linear(2.0e9, 5.0e7, 5)
    );
}

#[test]
fn descending_data_keep_the_requested_order() {
    // test_cube_descendF5 and test_cube_descendF10, in TOPO.
    let frequency = request(RegridQuantity::Frequency, Some(1.5e9), None, 10);
    assert_eq!(
        image_axis(&frequency, &descending_hz(), DopplerRef::RADIO),
        linear(1.5e9, 5.0e7, 10)
    );
    let velocity = request(
        RegridQuantity::RadioVelocity,
        Some(-107_920_698.0),
        None,
        10,
    );
    assert_eq!(
        image_axis(&velocity, &descending_hz(), DopplerRef::RADIO),
        linear(1_699_980_874.769_037_7, -5.0e7, 10)
    );
}

#[test]
fn a_single_channel_takes_its_width_as_the_increment() {
    let velocity = request(RegridQuantity::RadioVelocity, Some(11_991_700.0), None, 1);
    let result = channels(&velocity, &ascending_hz());
    assert_eq!(result.centres_hz, vec![1_199_999_992.995_154]);
    assert_eq!(result.steps_hz, vec![-5.0e7]);
    let frequency = request(RegridQuantity::Frequency, Some(1.1e9), None, 1);
    let result = channels(&frequency, &ascending_hz());
    assert_eq!(result.centres_hz, vec![1.1e9]);
    assert_eq!(result.steps_hz, vec![5.0e7]);
}

#[test]
fn optical_velocity_grid_is_truncated_to_the_data() {
    // test_cube_13 in TOPO: CASA's table holds four of the eight channels.
    let grid = request(
        RegridQuantity::OpticalVelocity,
        Some(-41_347_800.0),
        Some(20_000_000.0),
        8,
    );
    let table = [
        1_253_244_052.817_556_9,
        1_176_783_981.410_044_4,
        1_109_124_277.594_536_8,
        1_048_827_218.620_406_3,
    ];
    assert_eq!(channels(&grid, &ascending_hz()).centres_hz, table);
    // CASA stores four samples and extrapolates the remaining centres
    // along the last interval of its tabular coordinate.
    let axis = image_axis(&grid, &ascending_hz(), DopplerRef::Z);
    assert_eq!(&axis[..4], &table);
    for (actual, expected) in axis[4..].iter().zip([
        988_530_159.646_275_8,
        928_233_100.672_145_1,
        867_936_041.698_014_7,
        807_638_982.723_884_1,
    ]) {
        assert!(
            (actual - expected).abs() < 1e-6,
            "{actual} versus {expected}"
        );
    }
}

#[test]
fn optical_velocity_grids_without_start_or_with_a_negative_width() {
    let no_start = request(RegridQuantity::OpticalVelocity, None, Some(20_000_000.0), 8);
    assert_eq!(
        channels(&no_start, &ascending_hz()).centres_hz,
        [
            1_607_164_356.204_674_7,
            1_475_000_000.0,
            1_362_949_519.199_134_3,
            1_266_740_743.405_724,
            1_183_232_574.136_740_2,
        ]
    );
    let upward = request(
        RegridQuantity::OpticalVelocity,
        Some(40_000_000.0),
        Some(-15_000_000.0),
        6,
    );
    assert_eq!(
        channels(&upward, &ascending_hz()).centres_hz,
        [
            1_075_316_900.294_067_9,
            1_125_030_445.004_171_4,
            1_179_566_288.607_190_4,
            1_239_662_328.922_543,
            1_306_215_217.140_808_6,
            1_380_325_513.633_546_4,
        ]
    );
}

#[test]
fn a_width_narrower_than_every_data_channel_is_refused() {
    let grid = request(RegridQuantity::Frequency, Some(1.1e9), Some(1.0e7), 5);
    let error = casa_channel_frequencies(&grid, &ascending_hz(), &WIDTHS_HZ).unwrap_err();
    assert!(error.to_string().contains("smaller than smallest original"));
}

#[test]
fn unordered_data_and_missing_rest_frequencies_are_refused() {
    let grid = request(RegridQuantity::Frequency, Some(1.1e9), None, 2);
    let error = casa_channel_frequencies(&grid, &[1.1e9, 1.0e9, 1.05e9], &[5.0e7; 3]).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("neither in ascending nor in descending")
    );
    let velocity = RegridRequest {
        rest_frequency_hz: 0.0,
        ..request(RegridQuantity::RadioVelocity, Some(0.0), None, 2)
    };
    let error = casa_channel_frequencies(&velocity, &ascending_hz(), &WIDTHS_HZ).unwrap_err();
    assert!(error.to_string().contains("rest frequency"));
}

/// The image axis tclean writes for `nchan=-1`: its first plane, its
/// increment and its plane count, against CASA's, to a millihertz.
fn assert_derived(
    quantity: RegridQuantity,
    (start, width): (Option<f64>, Option<f64>),
    veltype: DopplerRef,
    (first_hz, increment_hz, planes): (f64, f64, usize),
) {
    let grid = RegridRequest {
        nchan: None,
        ..request(quantity, start, width, 1)
    };
    let axis = image_axis(&grid, &ascending_hz(), veltype);
    assert_eq!(axis.len(), planes, "{quantity:?} {start:?} {width:?}");
    assert!((axis[0] - first_hz).abs() < 1e-3, "{axis:?}");
    assert!((axis[1] - axis[0] - increment_hz).abs() < 1e-3, "{axis:?}");
}

#[test]
fn an_unset_nchan_fills_the_band_from_the_start_in_whole_channels() {
    // CASA 6.7.6.14's axes for `nchan=-1`, `outframe='TOPO'`.
    let frequency = |start, width, expected| {
        assert_derived(
            RegridQuantity::Frequency,
            (start, width),
            DopplerRef::RADIO,
            expected,
        );
    };
    frequency(Some(1.2e9), None, (1.2e9, 5.0e7, 16));
    frequency(Some(1.2e9), Some(1.0e8), (1.2e9, 1.0e8, 8));
    frequency(None, Some(1.0e8), (1.025e9, 1.0e8, 10));
    frequency(None, Some(-1.0e8), (1.925e9, -1.0e8, 10));
    frequency(Some(1.5e9), Some(-5.0e7), (1.5e9, -5.0e7, 11));
    frequency(Some(1.234e9), Some(7.5e7), (1.234e9, 7.5e7, 10));
    let radio = |start, width, expected| {
        assert_derived(
            RegridQuantity::RadioVelocity,
            (start, width),
            DopplerRef::RADIO,
            expected,
        );
    };
    radio(
        Some(-11_991_700.0),
        None,
        (1_300_000_007.004_845_6, -5.0e7, 7),
    );
    radio(
        Some(-11_991_700.0),
        Some(20_000_000.0),
        (1_300_000_007.004_846_6, -83_391_023.799_537_9, 4),
    );
    radio(
        None,
        Some(20_000_000.0),
        (1_933_996_773.694_683_6, -83_391_023.799_537_66, 12),
    );
    radio(
        Some(50_000_000.0),
        Some(-20_000_000.0),
        (1_041_522_440.501_154, 83_391_023.799_538_14, 11),
    );
    radio(Some(30_000_000.0), None, (1_124_913_464.300_693, -5.0e7, 3));
}

#[test]
fn an_unset_nchan_keeps_an_optical_velocity_table_within_the_data() {
    let derived = |start, width| {
        let grid = RegridRequest {
            nchan: None,
            ..request(RegridQuantity::OpticalVelocity, start, width, 1)
        };
        channels(&grid, &ascending_hz()).centres_hz
    };
    let close = |left: &[f64], right: &[f64]| {
        left.len() == right.len()
            && left
                .iter()
                .zip(right)
                .all(|(left, right)| (left - right).abs() < 1e-3)
    };
    let table = derived(Some(-41_347_800.0), Some(20_000_000.0));
    assert!(
        close(
            &table,
            &[
                1_304_930_842.111_792_6,
                1_189_124_000.893_648_6,
                1_092_227_309.557_459,
            ]
        ),
        "{table:?}"
    );
    let table = derived(None, Some(20_000_000.0));
    assert_eq!(table.len(), 9, "{table:?}");
    assert!((table[0] - 1_823_506_829.302_6).abs() < 1e-3, "{table:?}");
    assert!(
        (table[8] - 1_041_992_381.611_148_4).abs() < 1e-3,
        "{table:?}"
    );
    let table = derived(Some(10_000_000.0), None);
    assert!(
        close(
            &table,
            &[
                1_163_611_090.244_059,
                1_111_198_424.928_366_4,
                1_063_305_998.119_715_9,
                1_019_372_985.302_970_4,
            ]
        ),
        "{table:?}"
    );
}

#[test]
fn centered_legacy_numeric_grids_match_casa() {
    use LegacyRegridQuantity::{Frequency, OpticalVelocity, RadioVelocity, Wavelength};

    // The unmodified ngc5921_ut.ms input in CASA 6.7.6.14's tool-ms suite.
    let width = 24_414.062_5;
    let channels = (0..63)
        .map(|channel| 1_412_665_073.768_775_5 + f64::from(channel) * width)
        .collect::<Vec<_>>();
    let centre = channels[24];
    let rest_hz = 1_420_405_751.0;
    let cases = [
        (
            Frequency,
            (centre, 32.0 * width, 2.0 * width, rest_hz),
            [1_412_884_800.331_275_5, 1_412_933_628.456_275_5],
            [48_828.125, 48_828.125],
        ),
        (
            RadioVelocity,
            (
                vrad(centre, rest_hz),
                32.0 * width * C / rest_hz,
                2.0 * width * C / rest_hz,
                rest_hz,
            ),
            [1_412_884_800.331_275_7, 1_412_933_628.456_275_7],
            [48_828.125, 48_828.125],
        ),
        (
            OpticalVelocity,
            (
                vopt(centre, rest_hz),
                32.0 * width * C * rest_hz / centre.powi(2),
                2.0 * width * C * rest_hz / centre.powi(2),
                rest_hz,
            ),
            [1_412_884_901.946_048, 1_412_933_705.618_680_5],
            [48_801.986_891_746_52, 48_805.358_372_926_71],
        ),
        (
            Wavelength,
            (
                C / centre,
                32.0 * width * C / centre.powi(2),
                2.0 * width * C / centre.powi(2),
                rest_hz,
            ),
            [1_412_884_901.946_047_3, 1_412_933_705.618_68],
            [48_801.986_891_984_94, 48_805.358_373_165_13],
        ),
    ];

    for (quantity, args, expected_centres, expected_widths) in cases {
        let grid =
            centered_numeric_frequencies(quantity, args, &channels, &[width; 63], 63).unwrap();
        assert_eq!(grid.centres_hz.len(), 16, "{quantity:?}");
        for (actual, expected) in grid.centres_hz.iter().zip(expected_centres) {
            assert!(
                (actual - expected).abs() < 1e-5,
                "{quantity:?}: {actual}, {expected}"
            );
        }
        for (actual, expected) in grid.steps_hz.iter().zip(expected_widths) {
            assert!(
                (actual - expected).abs() < 1e-5,
                "{quantity:?}: {actual}, {expected}"
            );
        }
    }
}

#[test]
fn regrid_rejects_non_monotonic_nan_negative_zero_mismatch_and_velocity_poles() {
    let asc_freqs: Vec<f64> = (0..20).map(|i| 1.0e9 + i as f64 * 5.0e7).collect();
    let asc_widths = vec![5.0e7; 20];

    let freq_req = RegridRequest {
        quantity: RegridQuantity::Frequency,
        start: Some(1.05e9),
        width: Some(5.0e7),
        nchan: Some(3),
        rest_frequency_hz: 0.0,
    };
    // Up-then-down non-monotonic band must be rejected.
    assert!(
        casa_data_channel_frequencies(&freq_req, &[1.0e9, 1.2e9, 1.1e9], &[5.0e7; 3], 100).is_err()
    );
    // Equal adjacent channels are handled symmetrically in ascending & descending bands.
    assert!(
        casa_data_channel_frequencies(&freq_req, &[1.0e9, 1.1e9, 1.1e9], &[5.0e7; 3], 100).is_ok()
    );
    assert!(
        casa_data_channel_frequencies(&freq_req, &[1.2e9, 1.1e9, 1.1e9], &[5.0e7; 3], 100).is_ok()
    );
    // NaN channel frequencies or start/centre must be rejected.
    assert!(
        casa_data_channel_frequencies(&freq_req, &[1.0e9, f64::NAN, 1.2e9], &[5.0e7; 3], 100)
            .is_err()
    );
    assert!(
        casa_data_channel_frequencies(
            &RegridRequest {
                start: Some(f64::NAN),
                ..freq_req
            },
            &asc_freqs,
            &asc_widths,
            100,
        )
        .is_err()
    );
    assert!(
        centered_numeric_frequencies(
            LegacyRegridQuantity::Frequency,
            (f64::NAN, 2.0e8, 5.0e7, 0.0),
            &asc_freqs,
            &asc_widths,
            100,
        )
        .is_err()
    );

    // `-0.0` width must agree with `+0.0` (start stays at channel 0).
    let neg_zero = casa_channel_frequencies(
        &RegridRequest {
            quantity: RegridQuantity::Frequency,
            start: Some(1.5e9),
            width: Some(-0.0),
            nchan: Some(5),
            rest_frequency_hz: 0.0,
        },
        &asc_freqs,
        &asc_widths,
    )
    .unwrap();
    assert_eq!(neg_zero.centres_hz[0], 1.5e9);

    // Unphysical radio velocity >= c and optical velocity <= -c (or crossing pole) must error.
    assert!(
        casa_data_channel_frequencies(
            &RegridRequest {
                quantity: RegridQuantity::RadioVelocity,
                start: Some(400_000_000.0),
                width: Some(20_000_000.0),
                nchan: Some(4),
                rest_frequency_hz: 1.25e9,
            },
            &asc_freqs,
            &asc_widths,
            100,
        )
        .is_err()
    );
    for start in [-C, -350_000_000.0, -299_792_000.0] {
        assert!(
            casa_data_channel_frequencies(
                &RegridRequest {
                    quantity: RegridQuantity::OpticalVelocity,
                    start: Some(start),
                    width: Some(20_000_000.0),
                    nchan: Some(4),
                    rest_frequency_hz: 1.25e9,
                },
                &asc_freqs,
                &asc_widths,
                100,
            )
            .is_err()
        );
    }
}

#[test]
fn optical_velocity_unset_width_and_truncate_fallback_stay_in_band() {
    let asc_freqs: Vec<f64> = (0..20).map(|i| 1.0e9 + i as f64 * 5.0e7).collect();
    let asc_widths = vec![5.0e7; 20];

    // Previously doubled the optical width (returning 10 channels spilling down to 1.009 GHz).
    let opt = casa_data_channel_frequencies(
        &RegridRequest {
            quantity: RegridQuantity::OpticalVelocity,
            start: Some(-60_000_000.0),
            width: None,
            nchan: Some(4),
            rest_frequency_hz: 1.25e9,
        },
        &asc_freqs,
        &asc_widths,
        100,
    )
    .unwrap();
    assert!((3..=4).contains(&opt.centres_hz.len()), "{opt:?}");
    assert!(
        opt.centres_hz
            .iter()
            .all(|&f| (1.35e9..=1.65e9).contains(&f)),
        "{opt:?}"
    );

    // Previously hit `last_width_hz` typo and jumped to 550 MHz with negative bandwidth.
    for start in [10_000_000.0, 70_000_000.0] {
        let edge = casa_data_channel_frequencies(
            &RegridRequest {
                quantity: RegridQuantity::OpticalVelocity,
                start: Some(start),
                width: None,
                nchan: Some(4),
                rest_frequency_hz: 1.25e9,
            },
            &asc_freqs,
            &asc_widths,
            100,
        )
        .unwrap();
        assert!(
            edge.centres_hz
                .iter()
                .all(|&f| (0.975e9..=1.975e9).contains(&f)),
            "start={start}: {edge:?}"
        );
        assert!(
            edge.steps_hz.iter().all(|&w| w > 0.0),
            "start={start}: {edge:?}"
        );
    }
}
