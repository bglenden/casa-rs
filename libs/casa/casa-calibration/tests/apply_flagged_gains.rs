// SPDX-License-Identifier: LGPL-3.0-or-later
//! Distinguish individual flagged antenna gains from unavailable spectral windows.

use crate::common;

use casa_calibration::apply::{
    ApplyCalibrationTableSpec, ApplyMode, ApplyPlanRequest, GainFieldSelector,
    execute_apply_from_path,
};
use casa_core::{ArrayValue, Complex32};
use casa_ms::{MeasurementSet, MsSelection};

#[test]
fn flagged_antenna_keeps_valid_partner_correction_and_weight_scale() {
    // CASA 6.7.6.14 same-gain probe: correcting a baseline with one flagged
    // gain preserves the valid antenna's division and squared-amplitude weight
    // factor. JonesDiag::invert/setMatByOk makes only the invalid gain unity.
    for calwt in [false, true] {
        for mode in [ApplyMode::CalOnly, ApplyMode::CalFlag] {
            let dir = tempfile::tempdir().unwrap();
            let ms_path = common::create_apply_fixture_ms(dir.path(), true);
            let ms = MeasurementSet::open(&ms_path).unwrap();
            let ArrayValue::Complex32(input) = ms
                .main_table()
                .cell_accessor(0, "DATA")
                .unwrap()
                .array()
                .unwrap()
            else {
                panic!("DATA type")
            };
            let input = input.clone();
            drop(ms);
            let rows =
                [(0, [2., 4.], false), (1, [99., 88.], true)].map(|(antenna, gains, flag)| {
                    common::synthetic_tables::SyntheticGainSolutionRow {
                        time_seconds: 100.,
                        field_id: 0,
                        spectral_window_id: 0,
                        antenna_id: antenna,
                        gains: gains
                            .into_iter()
                            .map(|value| Complex32::new(value, 0.))
                            .collect(),
                        flags: vec![flag; 2],
                    }
                });
            let gain = common::synthetic_tables::create_apply_gain_caltable(
                &dir.path().join("flagged.gcal"),
                &["TARGET0"],
                &rows,
            );
            let mut spec = ApplyCalibrationTableSpec::new(gain);
            spec.calwt = calwt;
            execute_apply_from_path(
                &ms_path,
                &ApplyPlanRequest {
                    selection: MsSelection::new().spw(&[0]),
                    apply_mode: mode,
                    parang: false,
                    calibration_tables: vec![spec],
                },
            )
            .unwrap();
            let ms = MeasurementSet::open(&ms_path).unwrap();
            let column = |name| {
                ms.main_table()
                    .cell_accessor(0, name)
                    .and_then(|cell| cell.array())
                    .unwrap()
            };
            let ArrayValue::Complex32(output) = column("CORRECTED_DATA") else {
                panic!("CORRECTED_DATA type")
            };
            let ArrayValue::Float32(weights) = column("WEIGHT") else {
                panic!("WEIGHT type")
            };
            let ArrayValue::Bool(flags) = column("FLAG") else {
                panic!("FLAG type")
            };
            for receptor in 0..2 {
                let gain = [2., 4.][receptor];
                assert_eq!(weights[[receptor]], if calwt { gain * gain } else { 1. });
                for channel in 0..input.shape()[1] {
                    assert_eq!(
                        output[[receptor, channel]],
                        input[[receptor, channel]] / gain
                    );
                    assert_eq!(flags[[receptor, channel]], mode == ApplyMode::CalFlag);
                }
            }
        }
    }
}

#[test]
fn remapped_windows_distinguish_flagged_gains_from_excluded_fields() {
    let dir = tempfile::tempdir().unwrap();
    let path = common::create_apply_fixture_ms(dir.path(), false);
    let solution = |field_id, spectral_window_id, antenna_id, gain, flag_x| {
        common::synthetic_tables::SyntheticGainSolutionRow {
            time_seconds: 100.,
            field_id,
            spectral_window_id,
            antenna_id,
            gains: vec![Complex32::new(gain, 0.); 2],
            flags: vec![flag_x, false],
        }
    };
    let gain = common::synthetic_tables::create_apply_gain_caltable(
        &dir.path().join("mapped.gcal"),
        &["CAL", "OTHER"],
        &[
            solution(0, 1, 0, 4., true),
            solution(0, 1, 1, 2., false),
            solution(1, 0, 0, 4., false),
            solution(1, 0, 1, 4., false),
        ],
    );
    let mut spec = ApplyCalibrationTableSpec::new(gain);
    spec.gainfield = GainFieldSelector::parse_casa("0");
    spec.spwmap = vec![1, 0];
    let report = execute_apply_from_path(
        &path,
        &ApplyPlanRequest {
            selection: MsSelection::new(),
            apply_mode: ApplyMode::CalFlag,
            parang: false,
            calibration_tables: vec![spec],
        },
    )
    .unwrap();
    assert_eq!(report.updated_row_count, 1);
    assert_eq!(report.flagged_sample_count, 2);

    let ms = MeasurementSet::open(&path).unwrap();
    let column = |row, name| {
        ms.main_table()
            .cell_accessor(row, name)
            .and_then(|cell| cell.array())
            .unwrap()
    };
    let visibilities = |x, y| {
        ArrayValue::Complex32(
            ndarray::array![
                [Complex32::new(x, 0.), Complex32::new(2. * x, 0.)],
                [Complex32::new(0., y), Complex32::new(0., 2. * y)]
            ]
            .into_dyn(),
        )
    };
    // SPW 0 maps to 1. Only the partner contributes on X, both gains on Y.
    assert_eq!(column(0, "CORRECTED_DATA"), &visibilities(1. / 2., 1. / 8.));
    assert_eq!(
        column(0, "FLAG"),
        &ArrayValue::Bool(ndarray::array![[true, true], [false, false]].into_dyn())
    );
    // SPW 1 maps to 0, which has solutions only in the excluded field.
    assert_eq!(column(1, "CORRECTED_DATA"), &visibilities(1., 1.));
    assert_eq!(
        column(1, "FLAG"),
        &ArrayValue::Bool(ndarray::array![[false, false], [false, false]].into_dyn())
    );
}
