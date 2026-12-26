// SPDX-License-Identifier: LGPL-3.0-or-later

use crate::common;

use tempfile::TempDir;

use casa_calibration::{
    apply::{
        ApplyCalibrationTableSpec, ApplyMode, ApplyPlanRequest, ApplyTableSelection,
        GainFieldSelector, execute_apply_from_path,
    },
    corrected_export::{ExportCorrectedDataRequest, export_corrected_data},
};
use casa_core::{ArrayValue, ScalarValue, Value};
use casa_ms::MeasurementSet;
use casa_ms::schema::main_table::VisibilityDataColumn;
use casa_ms::selection::MsSelection;
use ndarray::{ArrayD, IxDyn, ShapeBuilder};

#[test]
fn spline_time_apply_matches_the_closed_form_natural_curve() {
    let dir = TempDir::new().unwrap();
    let path = common::create_apply_fixture_ms(dir.path(), false);
    let rows = [(85., 1.), (95., 2.), (105., 0.5), (115., 1.25)]
        .into_iter()
        .flat_map(|(time_seconds, amplitude)| {
            [0, 1].map(
                |antenna_id| common::synthetic_tables::SyntheticGainSolutionRow {
                    time_seconds,
                    field_id: 0,
                    spectral_window_id: 0,
                    antenna_id,
                    gains: vec![casa_core::Complex32::new(amplitude, 0.); 2],
                    flags: vec![false; 2],
                },
            )
        })
        .collect::<Vec<_>>();
    let table = common::synthetic_tables::create_apply_gain_caltable(
        &dir.path().join("spline.gcal"),
        &["CAL"],
        &rows,
    );
    let mut spec = ApplyCalibrationTableSpec::new(table);
    spec.interp = casa_calibration::apply::ApplyInterpolationMode::Casa {
        time: casa_calibration::table::TimeInterpolation::Spline,
        frequency: casa_calibration::table::FrequencyInterpolation::Linear,
        per_observation: false,
        per_scan: false,
        phase_delay: false,
        relative_frequency: false,
    };
    execute_apply_from_path(
        &path,
        &ApplyPlanRequest {
            selection: MsSelection::new().spw(&[0]),
            apply_mode: ApplyMode::CalFlag,
            parang: false,
            calibration_tables: vec![spec],
        },
    )
    .unwrap();
    let ms = MeasurementSet::open(&path).unwrap();
    let cell = |column| {
        ms.main_table()
            .cell_accessor(0, column)
            .unwrap()
            .array()
            .unwrap()
    };
    let (ArrayValue::Complex32(data), ArrayValue::Complex32(corrected)) =
        (cell("DATA"), cell("CORRECTED_DATA"))
    else {
        panic!("complex data");
    };
    // The natural spline through [1,2,1/2,5/4] has middle half-knot 203/160.
    // This closed form is independent of the shared interpolation solver.
    let gain = 203_f32 / 160.;
    for (input, output) in data.iter().zip(corrected) {
        assert!((*output - *input / gain.powi(2)).norm() < 1e-6);
    }
}

#[test]
fn default_gainfield_interpolates_across_the_calibration_fields() {
    let dir = TempDir::new().unwrap();
    let path = common::create_apply_fixture_ms(dir.path(), false);
    let rows = [(0, 90., 2.), (1, 110., 4.)]
        .into_iter()
        .flat_map(|(field_id, time_seconds, amplitude)| {
            [0, 1].map(
                |antenna_id| common::synthetic_tables::SyntheticGainSolutionRow {
                    time_seconds,
                    field_id,
                    spectral_window_id: 0,
                    antenna_id,
                    gains: vec![casa_core::Complex32::new(amplitude, 0.); 2],
                    flags: vec![false; 2],
                },
            )
        })
        .collect::<Vec<_>>();
    let table = common::synthetic_tables::create_apply_gain_caltable(
        &dir.path().join("fields.gcal"),
        &["CAL0", "CAL1"],
        &rows,
    );
    execute_apply_from_path(
        &path,
        &ApplyPlanRequest {
            selection: MsSelection::new().spw(&[0]),
            apply_mode: ApplyMode::CalFlag,
            parang: false,
            calibration_tables: vec![ApplyCalibrationTableSpec::new(table)],
        },
    )
    .unwrap();
    let ms = MeasurementSet::open(&path).unwrap();
    let cell = |column| {
        ms.main_table()
            .cell_accessor(0, column)
            .unwrap()
            .array()
            .unwrap()
    };
    let (ArrayValue::Complex32(data), ArrayValue::Complex32(corrected)) =
        (cell("DATA"), cell("CORRECTED_DATA"))
    else {
        panic!("complex data");
    };
    // CTPatchedInterp combines the selected caltable fields by default.
    // At t=100 each antenna has interpolated amplitude 3, hence baseline 9.
    for (input, output) in data.iter().zip(corrected) {
        assert!((*output - *input / 9.).norm() < 1e-6);
    }
}

#[test]
fn msv4_trial_reports_the_complete_plan_without_updates() {
    use casa_calibration::apply::{
        ApplyExecutionOptions, execute_apply_from_path_with_options, plan_apply_from_path,
    };

    let dir = TempDir::new().unwrap();
    let archive = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../casacore/casa-ms/tests/fixtures/ms_trial/ms_trial.ps.zarr.tgz");
    tar::Archive::new(flate2::read::GzDecoder::new(
        std::fs::File::open(archive).unwrap(),
    ))
    .unpack(dir.path())
    .unwrap();
    let path = dir.path().join("ms_trial.ps.zarr");
    let request = ApplyPlanRequest {
        selection: MsSelection::new().field(&[0]).scan(&[1]).spw(&[0]),
        apply_mode: ApplyMode::Trial,
        parang: true,
        calibration_tables: vec![],
    };
    let plan = plan_apply_from_path(&path, &request).unwrap();
    let report = execute_apply_from_path_with_options(
        &path,
        &request,
        ApplyExecutionOptions {
            flag_backup: true,
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(report.plan.selected_rows.len(), 120);
    assert_eq!(report.plan, plan);
    assert!(!report.wrote_measurement_set);
    assert!(!report.created_corrected_data_column);
    assert_eq!(report.updated_row_count, 0);
    assert_eq!(report.flagged_row_count, 0);
    assert_eq!(report.flagged_sample_count, 0);
    assert!(report.flag_backup_version.is_none());
}

#[test]
fn execute_apply_trial_does_not_mutate_measurement_set() {
    let dir = TempDir::new().expect("tempdir");
    let ms_path = common::create_apply_fixture_ms(dir.path(), false);
    let caltable_path = common::synthetic_tables::create_apply_gain_caltable(
        &dir.path().join("phase.gcal"),
        &["TARGET0"],
        &[
            common::synthetic_tables::SyntheticGainSolutionRow {
                time_seconds: 100.0,
                field_id: 0,
                spectral_window_id: 0,
                antenna_id: 0,
                gains: vec![
                    casa_core::Complex32::new(2.0, 0.0),
                    casa_core::Complex32::new(4.0, 0.0),
                ],
                flags: vec![false, false],
            },
            common::synthetic_tables::SyntheticGainSolutionRow {
                time_seconds: 100.0,
                field_id: 0,
                spectral_window_id: 0,
                antenna_id: 1,
                gains: vec![
                    casa_core::Complex32::new(5.0, 0.0),
                    casa_core::Complex32::new(10.0, 0.0),
                ],
                flags: vec![false, false],
            },
        ],
    );

    let report = execute_apply_from_path(
        &ms_path,
        &ApplyPlanRequest {
            selection: MsSelection::new().spw(&[0]),
            apply_mode: ApplyMode::Trial,
            parang: false,
            calibration_tables: vec![ApplyCalibrationTableSpec::new(&caltable_path)],
        },
    )
    .expect("trial apply");

    assert!(!report.wrote_measurement_set);
    assert_eq!(report.updated_row_count, 0);

    let ms = MeasurementSet::open(&ms_path).expect("reopen measurement set");
    assert!(ms.data_column(VisibilityDataColumn::CorrectedData).is_err());
}

#[test]
fn execute_apply_creates_corrected_data_and_writes_corrected_visibilities() {
    let dir = TempDir::new().expect("tempdir");
    let ms_path = common::create_apply_fixture_ms(dir.path(), false);
    let caltable_path = common::synthetic_tables::create_apply_gain_caltable(
        &dir.path().join("phase.gcal"),
        &["TARGET0"],
        &[
            common::synthetic_tables::SyntheticGainSolutionRow {
                time_seconds: 100.0,
                field_id: 0,
                spectral_window_id: 0,
                antenna_id: 0,
                gains: vec![
                    casa_core::Complex32::new(2.0, 0.0),
                    casa_core::Complex32::new(4.0, 0.0),
                ],
                flags: vec![false, false],
            },
            common::synthetic_tables::SyntheticGainSolutionRow {
                time_seconds: 100.0,
                field_id: 0,
                spectral_window_id: 0,
                antenna_id: 1,
                gains: vec![
                    casa_core::Complex32::new(5.0, 0.0),
                    casa_core::Complex32::new(10.0, 0.0),
                ],
                flags: vec![false, false],
            },
        ],
    );

    let report = execute_apply_from_path(
        &ms_path,
        &ApplyPlanRequest {
            selection: MsSelection::new().spw(&[0]),
            apply_mode: ApplyMode::CalOnly,
            parang: false,
            calibration_tables: vec![ApplyCalibrationTableSpec::new(&caltable_path)],
        },
    )
    .expect("apply calibration");

    assert!(report.created_corrected_data_column);
    assert!(report.wrote_measurement_set);
    assert_eq!(report.updated_row_count, 1);

    let ms = MeasurementSet::open(&ms_path).expect("reopen measurement set");
    let corrected_column = ms
        .data_column(VisibilityDataColumn::CorrectedData)
        .expect("corrected data accessor");
    let corrected = corrected_column.get(0).expect("read corrected row");
    let ArrayValue::Complex32(corrected) = corrected else {
        panic!("expected Complex32 corrected data");
    };

    assert_eq!(corrected[[0, 0]], casa_core::Complex32::new(0.1, 0.0));
    assert_eq!(corrected[[1, 0]], casa_core::Complex32::new(0.0, 0.025));
    assert_eq!(corrected[[0, 1]], casa_core::Complex32::new(0.2, 0.0));
    assert_eq!(corrected[[1, 1]], casa_core::Complex32::new(0.0, 0.05));
}

#[test]
fn export_corrected_data_writes_imaging_ready_data_column() {
    let dir = TempDir::new().expect("tempdir");
    let ms_path = common::create_apply_fixture_ms(dir.path(), false);
    let caltable_path = common::synthetic_tables::create_apply_gain_caltable(
        &dir.path().join("phase.gcal"),
        &["TARGET0"],
        &[
            common::synthetic_tables::SyntheticGainSolutionRow {
                time_seconds: 100.0,
                field_id: 0,
                spectral_window_id: 0,
                antenna_id: 0,
                gains: vec![
                    casa_core::Complex32::new(2.0, 0.0),
                    casa_core::Complex32::new(4.0, 0.0),
                ],
                flags: vec![false, false],
            },
            common::synthetic_tables::SyntheticGainSolutionRow {
                time_seconds: 100.0,
                field_id: 0,
                spectral_window_id: 0,
                antenna_id: 1,
                gains: vec![
                    casa_core::Complex32::new(5.0, 0.0),
                    casa_core::Complex32::new(10.0, 0.0),
                ],
                flags: vec![false, false],
            },
        ],
    );

    execute_apply_from_path(
        &ms_path,
        &ApplyPlanRequest {
            selection: MsSelection::new().spw(&[0]),
            apply_mode: ApplyMode::CalOnly,
            parang: false,
            calibration_tables: vec![ApplyCalibrationTableSpec::new(&caltable_path)],
        },
    )
    .expect("apply calibration");

    let output_ms = dir.path().join("corrected-output.ms");
    let report = export_corrected_data(&ExportCorrectedDataRequest {
        input_ms: ms_path.clone(),
        output_ms: output_ms.clone(),
        selection: MsSelection::new(),
    })
    .expect("export corrected data");
    assert_eq!(report.row_count, 2);

    let input = MeasurementSet::open(&ms_path).expect("reopen input measurement set");
    let output = MeasurementSet::open(&output_ms).expect("reopen output measurement set");
    let input_corrected = input
        .data_column(VisibilityDataColumn::CorrectedData)
        .expect("input corrected column");
    let output_data = output
        .data_column(VisibilityDataColumn::Data)
        .expect("output data column");
    let input_data = input
        .data_column(VisibilityDataColumn::Data)
        .expect("input data column");
    for row in 0..input.row_count() {
        let corrected = input_corrected.get(row).expect("input corrected row");
        let expected = if !corrected.is_empty() {
            corrected
        } else {
            input_data.get(row).expect("input data row")
        };
        assert_eq!(expected, output_data.get(row).expect("output data row"));
    }
}

#[test]
fn export_corrected_data_applies_ms_selection_to_output_rows() {
    let dir = TempDir::new().expect("tempdir");
    let ms_path = common::create_apply_fixture_ms(dir.path(), false);
    let caltable_path = common::synthetic_tables::create_apply_gain_caltable(
        &dir.path().join("phase.gcal"),
        &["TARGET0", "TARGET1"],
        &[
            common::synthetic_tables::SyntheticGainSolutionRow {
                time_seconds: 100.0,
                field_id: 0,
                spectral_window_id: 0,
                antenna_id: 0,
                gains: vec![
                    casa_core::Complex32::new(2.0, 0.0),
                    casa_core::Complex32::new(4.0, 0.0),
                ],
                flags: vec![false, false],
            },
            common::synthetic_tables::SyntheticGainSolutionRow {
                time_seconds: 100.0,
                field_id: 0,
                spectral_window_id: 0,
                antenna_id: 1,
                gains: vec![
                    casa_core::Complex32::new(5.0, 0.0),
                    casa_core::Complex32::new(10.0, 0.0),
                ],
                flags: vec![false, false],
            },
            common::synthetic_tables::SyntheticGainSolutionRow {
                time_seconds: 200.0,
                field_id: 1,
                spectral_window_id: 1,
                antenna_id: 0,
                gains: vec![
                    casa_core::Complex32::new(2.0, 0.0),
                    casa_core::Complex32::new(2.0, 0.0),
                ],
                flags: vec![false, false],
            },
            common::synthetic_tables::SyntheticGainSolutionRow {
                time_seconds: 200.0,
                field_id: 1,
                spectral_window_id: 1,
                antenna_id: 1,
                gains: vec![
                    casa_core::Complex32::new(10.0, 0.0),
                    casa_core::Complex32::new(20.0, 0.0),
                ],
                flags: vec![false, false],
            },
        ],
    );

    execute_apply_from_path(
        &ms_path,
        &ApplyPlanRequest {
            selection: MsSelection::new(),
            apply_mode: ApplyMode::CalOnly,
            parang: false,
            calibration_tables: vec![ApplyCalibrationTableSpec::new(&caltable_path)],
        },
    )
    .expect("apply calibration");

    let output_ms = dir.path().join("corrected-selected.ms");
    let report = export_corrected_data(&ExportCorrectedDataRequest {
        input_ms: ms_path.clone(),
        output_ms: output_ms.clone(),
        selection: MsSelection::new().field(&[1]).spw(&[1]),
    })
    .expect("export selected corrected data");
    assert_eq!(report.row_count, 1);

    let input = MeasurementSet::open(&ms_path).expect("reopen input measurement set");
    let output = MeasurementSet::open(&output_ms).expect("reopen output measurement set");
    assert_eq!(output.row_count(), 1);
    let input_corrected = input
        .data_column(VisibilityDataColumn::CorrectedData)
        .expect("input corrected column");
    let output_data = output
        .data_column(VisibilityDataColumn::Data)
        .expect("output data column");
    assert_eq!(
        input_corrected.get(1).expect("input selected row"),
        output_data.get(0).expect("output selected row")
    );
}

#[test]
fn execute_apply_k_jones_delay_table_corrects_frequency_dependent_phase() {
    let dir = TempDir::new().expect("tempdir");
    let ms_path = common::create_apply_fixture_ms(dir.path(), false);
    let caltable_path = common::synthetic_tables::create_apply_delay_caltable(
        &dir.path().join("delay.kcal"),
        &["TARGET0"],
        &[
            common::synthetic_tables::SyntheticDelaySolutionRow {
                time_seconds: 100.0,
                field_id: 0,
                spectral_window_id: 0,
                antenna_id: 0,
                delays_ns: vec![250.0, 250.0],
                flags: vec![false, false],
            },
            common::synthetic_tables::SyntheticDelaySolutionRow {
                time_seconds: 100.0,
                field_id: 0,
                spectral_window_id: 0,
                antenna_id: 1,
                delays_ns: vec![0.0, 0.0],
                flags: vec![false, false],
            },
        ],
    );

    let report = execute_apply_from_path(
        &ms_path,
        &ApplyPlanRequest {
            selection: MsSelection::new().spw(&[0]),
            apply_mode: ApplyMode::CalOnly,
            parang: false,
            calibration_tables: vec![ApplyCalibrationTableSpec::new(&caltable_path)],
        },
    )
    .expect("apply K Jones delay calibration");

    assert!(report.created_corrected_data_column);
    assert_eq!(report.updated_row_count, 1);

    let ms = MeasurementSet::open(&ms_path).expect("reopen measurement set");
    let corrected_column = ms
        .data_column(VisibilityDataColumn::CorrectedData)
        .expect("corrected data accessor");
    let corrected = corrected_column.get(0).expect("read corrected row");
    let ArrayValue::Complex32(corrected) = corrected else {
        panic!("expected Complex32 corrected data");
    };

    assert_eq!(corrected[[0, 0]], casa_core::Complex32::new(1.0, 0.0));
    assert_eq!(corrected[[1, 0]], casa_core::Complex32::new(0.0, 1.0));
    assert!((corrected[[0, 1]].re - 0.0).abs() < 1.0e-6);
    assert!((corrected[[0, 1]].im + 2.0).abs() < 1.0e-6);
    assert!((corrected[[1, 1]].re - 2.0).abs() < 1.0e-6);
    assert!((corrected[[1, 1]].im - 0.0).abs() < 1.0e-6);
}

#[test]
fn execute_apply_bpoly_table_expands_channelized_bandpass() {
    let dir = TempDir::new().expect("tempdir");
    let ms_path = common::create_apply_fixture_ms(dir.path(), false);
    let amp_scale = (8.0_f32).sqrt();
    let amp_slope = 2.0_f64.ln() / 2.0;
    let bpoly_path = common::synthetic_tables::create_apply_bpoly_caltable(
        &dir.path().join("bandpass.bpoly"),
        &[
            common::synthetic_tables::SyntheticBPolySolutionRow {
                time_seconds: 100.0,
                field_id: 0,
                spectral_window_id: 0,
                antenna_id: 0,
                scale_factor: casa_core::Complex32::new(amp_scale, 0.0),
                valid_domain_hz: [1.0e9, 1.001e9],
                amp_coefficients: vec![vec![0.0, amp_slope], vec![0.0, amp_slope]],
                phase_coefficients: vec![vec![0.0], vec![0.0]],
                phase_units: "RADIANS",
            },
            common::synthetic_tables::SyntheticBPolySolutionRow {
                time_seconds: 100.0,
                field_id: 0,
                spectral_window_id: 0,
                antenna_id: 1,
                scale_factor: casa_core::Complex32::new(1.0, 0.0),
                valid_domain_hz: [1.0e9, 1.001e9],
                amp_coefficients: vec![vec![0.0, 0.0], vec![0.0, 0.0]],
                phase_coefficients: vec![vec![0.0], vec![0.0]],
                phase_units: "RADIANS",
            },
        ],
    );

    let report = execute_apply_from_path(
        &ms_path,
        &ApplyPlanRequest {
            selection: MsSelection::new().spw(&[0]),
            apply_mode: ApplyMode::CalOnly,
            parang: false,
            calibration_tables: vec![ApplyCalibrationTableSpec::new(&bpoly_path)],
        },
    )
    .expect("apply BPOLY bandpass calibration");

    assert!(report.created_corrected_data_column);
    assert_eq!(report.updated_row_count, 1);

    let ms = MeasurementSet::open(&ms_path).expect("reopen measurement set");
    let corrected_column = ms
        .data_column(VisibilityDataColumn::CorrectedData)
        .expect("corrected data accessor");
    let corrected = corrected_column.get(0).expect("read corrected row");
    let ArrayValue::Complex32(corrected) = corrected else {
        panic!("expected Complex32 corrected data");
    };

    assert!((corrected[[0, 0]].re - 0.5).abs() < 1.0e-6);
    assert!((corrected[[0, 1]].re - 0.5).abs() < 1.0e-6);
    assert!((corrected[[1, 0]].im - 0.5).abs() < 1.0e-6);
    assert!((corrected[[1, 1]].im - 0.5).abs() < 1.0e-6);
}

#[test]
fn execute_apply_uses_nearest_gainfield_mapping() {
    let dir = TempDir::new().expect("tempdir");
    let ms_path = common::create_apply_fixture_ms(dir.path(), false);
    common::set_ms_field_directions(&ms_path, &[(0, 1.19, 0.5), (1, 1.20, 0.6)]);
    let caltable_path = common::synthetic_tables::create_apply_gain_caltable(
        &dir.path().join("nearest.gcal"),
        &["CAL0", "CAL1"],
        &[
            common::synthetic_tables::SyntheticGainSolutionRow {
                time_seconds: 100.0,
                field_id: 0,
                spectral_window_id: 0,
                antenna_id: 0,
                gains: vec![
                    casa_core::Complex32::new(1.0, 0.0),
                    casa_core::Complex32::new(1.0, 0.0),
                ],
                flags: vec![false, false],
            },
            common::synthetic_tables::SyntheticGainSolutionRow {
                time_seconds: 100.0,
                field_id: 0,
                spectral_window_id: 0,
                antenna_id: 1,
                gains: vec![
                    casa_core::Complex32::new(1.0, 0.0),
                    casa_core::Complex32::new(1.0, 0.0),
                ],
                flags: vec![false, false],
            },
            common::synthetic_tables::SyntheticGainSolutionRow {
                time_seconds: 100.0,
                field_id: 1,
                spectral_window_id: 0,
                antenna_id: 0,
                gains: vec![
                    casa_core::Complex32::new(2.0, 0.0),
                    casa_core::Complex32::new(4.0, 0.0),
                ],
                flags: vec![false, false],
            },
            common::synthetic_tables::SyntheticGainSolutionRow {
                time_seconds: 100.0,
                field_id: 1,
                spectral_window_id: 0,
                antenna_id: 1,
                gains: vec![
                    casa_core::Complex32::new(5.0, 0.0),
                    casa_core::Complex32::new(10.0, 0.0),
                ],
                flags: vec![false, false],
            },
        ],
    );
    common::set_caltable_field_directions(&caltable_path, &[(0, 1.0, 0.5), (1, 1.2, 0.5)]);

    let report = execute_apply_from_path(
        &ms_path,
        &ApplyPlanRequest {
            selection: MsSelection::new().field(&[0]).spw(&[0]),
            apply_mode: ApplyMode::CalOnly,
            parang: false,
            calibration_tables: vec![ApplyCalibrationTableSpec {
                callibrary: None,
                path: caltable_path.clone(),
                apply_to: Default::default(),
                gainfield: Some(GainFieldSelector::Nearest),
                spwmap: Vec::new(),
                interp: casa_calibration::apply::ApplyInterpolationMode::Nearest,
                calwt: false,
            }],
        },
    )
    .expect("apply nearest gainfield calibration");

    assert_eq!(report.updated_row_count, 1);

    let ms = MeasurementSet::open(&ms_path).expect("reopen measurement set");
    let corrected_column = ms
        .data_column(VisibilityDataColumn::CorrectedData)
        .expect("corrected data accessor");
    let corrected = corrected_column.get(0).expect("read corrected row");
    let ArrayValue::Complex32(corrected) = corrected else {
        panic!("expected Complex32 corrected data");
    };

    assert_eq!(corrected[[0, 0]], casa_core::Complex32::new(0.1, 0.0));
    assert_eq!(corrected[[1, 0]], casa_core::Complex32::new(0.0, 0.025));
    assert_eq!(corrected[[0, 1]], casa_core::Complex32::new(0.2, 0.0));
    assert_eq!(corrected[[1, 1]], casa_core::Complex32::new(0.0, 0.05));
}

#[test]
fn execute_apply_calflag_marks_samples_when_solution_is_missing() {
    let dir = TempDir::new().expect("tempdir");
    let ms_path = common::create_apply_fixture_ms(dir.path(), true);
    let caltable_path = common::synthetic_tables::create_apply_gain_caltable(
        &dir.path().join("phase.gcal"),
        &["TARGET0"],
        &[common::synthetic_tables::SyntheticGainSolutionRow {
            time_seconds: 100.0,
            field_id: 0,
            spectral_window_id: 0,
            antenna_id: 0,
            gains: vec![
                casa_core::Complex32::new(2.0, 0.0),
                casa_core::Complex32::new(4.0, 0.0),
            ],
            flags: vec![false, false],
        }],
    );

    let report = execute_apply_from_path(
        &ms_path,
        &ApplyPlanRequest {
            selection: MsSelection::new().spw(&[0]),
            apply_mode: ApplyMode::CalFlag,
            parang: false,
            calibration_tables: vec![ApplyCalibrationTableSpec::new(&caltable_path)],
        },
    )
    .expect("apply calibration with calflag");

    assert_eq!(report.flagged_sample_count, 4);
    assert_eq!(report.flagged_row_count, 1);

    let ms = MeasurementSet::open(&ms_path).expect("reopen measurement set");
    let flag_column = ms.flag_column();
    let flags = flag_column.get(0).expect("read flags");
    let ArrayValue::Bool(flags) = flags else {
        panic!("expected bool flags");
    };
    assert!(flags.iter().all(|flag| *flag));
    assert!(!ms.flag_row_column().get(0).expect("flag row"));
}

#[test]
fn execute_apply_calflag_marks_samples_when_solution_is_missing_without_seeded_corrected_data() {
    let dir = TempDir::new().expect("tempdir");
    let ms_path = common::create_apply_fixture_ms(dir.path(), false);
    let caltable_path = common::synthetic_tables::create_apply_gain_caltable(
        &dir.path().join("phase.gcal"),
        &["TARGET0"],
        &[common::synthetic_tables::SyntheticGainSolutionRow {
            time_seconds: 100.0,
            field_id: 0,
            spectral_window_id: 0,
            antenna_id: 0,
            gains: vec![
                casa_core::Complex32::new(2.0, 0.0),
                casa_core::Complex32::new(4.0, 0.0),
            ],
            flags: vec![false, false],
        }],
    );

    let report = execute_apply_from_path(
        &ms_path,
        &ApplyPlanRequest {
            selection: MsSelection::new().spw(&[0]),
            apply_mode: ApplyMode::CalFlag,
            parang: false,
            calibration_tables: vec![ApplyCalibrationTableSpec::new(&caltable_path)],
        },
    )
    .expect("apply calibration with calflag via prepared-row writeback");

    assert!(report.created_corrected_data_column);
    assert_eq!(report.flagged_sample_count, 4);
    assert_eq!(report.flagged_row_count, 1);

    let ms = MeasurementSet::open(&ms_path).expect("reopen measurement set");
    let _corrected_column = ms
        .data_column(VisibilityDataColumn::CorrectedData)
        .expect("corrected data accessor");

    let flag_column = ms.flag_column();
    let flags = flag_column.get(0).expect("read flags");
    let ArrayValue::Bool(flags) = flags else {
        panic!("expected bool flags");
    };
    assert!(flags.iter().all(|flag| *flag));
    assert!(!ms.flag_row_column().get(0).expect("flag row"));
}

#[test]
fn execute_apply_calflag_does_not_rewrite_unchanged_flags_or_flag_row() {
    let dir = TempDir::new().expect("tempdir");
    let ms_path = common::create_apply_fixture_ms(dir.path(), true);
    {
        let mut ms = MeasurementSet::open(&ms_path).expect("open measurement set");
        ms.main_table_mut()
            .column_accessor_mut("FLAG")
            .and_then(|mut column| {
                column.set(
                    0,
                    Value::Array(ArrayValue::Bool(
                        ArrayD::from_shape_vec(IxDyn(&[2, 2]).f(), vec![true; 4]).unwrap(),
                    )),
                )
            })
            .expect("seed fully flagged samples");
        ms.main_table_mut()
            .column_accessor_mut("FLAG_ROW")
            .and_then(|mut column| column.set(0, Value::Scalar(ScalarValue::Bool(false))))
            .expect("seed unflagged row flag");
        ms.main_table_mut()
            .prepare_patch()
            .expect("row-stable patch")
            .save_selected_rows(&["FLAG", "FLAG_ROW"], &[0])
            .expect("save seeded flags");
    }
    let caltable_path = common::synthetic_tables::create_apply_gain_caltable(
        &dir.path().join("phase.gcal"),
        &["TARGET0"],
        &[
            common::synthetic_tables::SyntheticGainSolutionRow {
                time_seconds: 100.0,
                field_id: 0,
                spectral_window_id: 0,
                antenna_id: 0,
                gains: vec![
                    casa_core::Complex32::new(2.0, 0.0),
                    casa_core::Complex32::new(4.0, 0.0),
                ],
                flags: vec![false, false],
            },
            common::synthetic_tables::SyntheticGainSolutionRow {
                time_seconds: 100.0,
                field_id: 0,
                spectral_window_id: 0,
                antenna_id: 1,
                gains: vec![
                    casa_core::Complex32::new(5.0, 0.0),
                    casa_core::Complex32::new(10.0, 0.0),
                ],
                flags: vec![false, false],
            },
        ],
    );

    let report = execute_apply_from_path(
        &ms_path,
        &ApplyPlanRequest {
            selection: MsSelection::new().spw(&[0]),
            apply_mode: ApplyMode::CalFlag,
            parang: false,
            calibration_tables: vec![ApplyCalibrationTableSpec::new(&caltable_path)],
        },
    )
    .expect("apply calibration with unchanged flags");

    assert_eq!(report.flagged_sample_count, 0);
    assert_eq!(report.flagged_row_count, 0);

    let ms = MeasurementSet::open(&ms_path).expect("reopen measurement set");
    let flag_column = ms.flag_column();
    let flags = flag_column.get(0).expect("read flags");
    let ArrayValue::Bool(flags) = flags else {
        panic!("expected bool flags");
    };
    assert!(flags.iter().all(|flag| *flag));
    assert!(!ms.flag_row_column().get(0).expect("flag row"));
}

#[test]
fn execute_apply_calwt_updates_weight_column_for_gain_tables() {
    let dir = TempDir::new().expect("tempdir");
    let ms_path = common::create_apply_fixture_ms(dir.path(), true);
    let caltable_path = common::synthetic_tables::create_apply_gain_caltable(
        &dir.path().join("phase.gcal"),
        &["TARGET0"],
        &[
            common::synthetic_tables::SyntheticGainSolutionRow {
                time_seconds: 100.0,
                field_id: 0,
                spectral_window_id: 0,
                antenna_id: 0,
                gains: vec![
                    casa_core::Complex32::new(2.0, 0.0),
                    casa_core::Complex32::new(4.0, 0.0),
                ],
                flags: vec![false, false],
            },
            common::synthetic_tables::SyntheticGainSolutionRow {
                time_seconds: 100.0,
                field_id: 0,
                spectral_window_id: 0,
                antenna_id: 1,
                gains: vec![
                    casa_core::Complex32::new(5.0, 0.0),
                    casa_core::Complex32::new(10.0, 0.0),
                ],
                flags: vec![false, false],
            },
        ],
    );

    let mut spec = ApplyCalibrationTableSpec::new(&caltable_path);
    spec.calwt = true;
    execute_apply_from_path(
        &ms_path,
        &ApplyPlanRequest {
            selection: MsSelection::new().spw(&[0]),
            apply_mode: ApplyMode::CalOnly,
            parang: false,
            calibration_tables: vec![spec],
        },
    )
    .expect("apply calibration with calwt");

    let ms = MeasurementSet::open(&ms_path).expect("reopen measurement set");
    let weight = ms
        .main_table()
        .cell_accessor(0, "WEIGHT")
        .and_then(|cell| cell.array())
        .expect("read weight row");
    let ArrayValue::Float32(weight) = weight else {
        panic!("expected float32 WEIGHT");
    };

    assert_eq!(weight[[0]], 100.0);
    assert_eq!(weight[[1]], 1600.0);
}

#[test]
fn execute_apply_calwt_updates_weight_paths_without_seeded_corrected_data() {
    let dir = TempDir::new().expect("tempdir");
    let ms_path = common::create_apply_fixture_ms_with_options(dir.path(), false, true);
    let caltable_path = common::synthetic_tables::create_apply_gain_caltable(
        &dir.path().join("phase.gcal"),
        &["TARGET0"],
        &[
            common::synthetic_tables::SyntheticGainSolutionRow {
                time_seconds: 100.0,
                field_id: 0,
                spectral_window_id: 0,
                antenna_id: 0,
                gains: vec![
                    casa_core::Complex32::new(2.0, 0.0),
                    casa_core::Complex32::new(4.0, 0.0),
                ],
                flags: vec![false, false],
            },
            common::synthetic_tables::SyntheticGainSolutionRow {
                time_seconds: 100.0,
                field_id: 0,
                spectral_window_id: 0,
                antenna_id: 1,
                gains: vec![
                    casa_core::Complex32::new(5.0, 0.0),
                    casa_core::Complex32::new(10.0, 0.0),
                ],
                flags: vec![false, false],
            },
        ],
    );

    let mut spec = ApplyCalibrationTableSpec::new(&caltable_path);
    spec.calwt = true;
    let report = execute_apply_from_path(
        &ms_path,
        &ApplyPlanRequest {
            selection: MsSelection::new().spw(&[0]),
            apply_mode: ApplyMode::CalOnly,
            parang: false,
            calibration_tables: vec![spec],
        },
    )
    .expect("apply calibration with channelized calwt via prepared-row writeback");

    assert!(report.created_corrected_data_column);
    assert_eq!(report.updated_row_count, 1);

    let ms = MeasurementSet::open(&ms_path).expect("reopen measurement set");
    let corrected_column = ms
        .data_column(VisibilityDataColumn::CorrectedData)
        .expect("corrected data accessor");
    let corrected = corrected_column.get(0).expect("read corrected row");
    let ArrayValue::Complex32(corrected) = corrected else {
        panic!("expected Complex32 corrected data");
    };
    assert_eq!(corrected[[0, 0]], casa_core::Complex32::new(0.1, 0.0));
    assert_eq!(corrected[[1, 0]], casa_core::Complex32::new(0.0, 0.025));
    assert_eq!(corrected[[0, 1]], casa_core::Complex32::new(0.2, 0.0));
    assert_eq!(corrected[[1, 1]], casa_core::Complex32::new(0.0, 0.05));

    // CASA resets from SIGMA=1 before applying; the seeded WEIGHT values
    // 7 and 11 do not multiply the result. Old expectations scaled WEIGHT.
    let weight_spectrum = ms
        .main_table()
        .cell_accessor(0, "WEIGHT_SPECTRUM")
        .and_then(|cell| cell.array())
        .expect("read weight spectrum row");
    let ArrayValue::Float32(weight_spectrum) = weight_spectrum else {
        panic!("expected float32 WEIGHT_SPECTRUM");
    };
    assert_eq!(weight_spectrum[[0, 0]], 100.0);
    assert_eq!(weight_spectrum[[0, 1]], 100.0);
    assert_eq!(weight_spectrum[[1, 0]], 1600.0);
    assert_eq!(weight_spectrum[[1, 1]], 1600.0);

    let weight = ms
        .main_table()
        .cell_accessor(0, "WEIGHT")
        .and_then(|cell| cell.array())
        .expect("read weight row");
    let ArrayValue::Float32(weight) = weight else {
        panic!("expected float32 WEIGHT");
    };
    assert_eq!(weight[[0]], 100.0);
    assert_eq!(weight[[1]], 1600.0);
}

#[test]
fn execute_apply_calwt_updates_weight_spectrum_and_reduces_weight() {
    let dir = TempDir::new().expect("tempdir");
    let ms_path = common::create_apply_fixture_ms_with_options(dir.path(), true, true);
    let caltable_path = common::synthetic_tables::create_apply_gain_caltable(
        &dir.path().join("phase.gcal"),
        &["TARGET0"],
        &[
            common::synthetic_tables::SyntheticGainSolutionRow {
                time_seconds: 100.0,
                field_id: 0,
                spectral_window_id: 0,
                antenna_id: 0,
                gains: vec![
                    casa_core::Complex32::new(2.0, 0.0),
                    casa_core::Complex32::new(4.0, 0.0),
                ],
                flags: vec![false, false],
            },
            common::synthetic_tables::SyntheticGainSolutionRow {
                time_seconds: 100.0,
                field_id: 0,
                spectral_window_id: 0,
                antenna_id: 1,
                gains: vec![
                    casa_core::Complex32::new(5.0, 0.0),
                    casa_core::Complex32::new(10.0, 0.0),
                ],
                flags: vec![false, false],
            },
        ],
    );

    let mut spec = ApplyCalibrationTableSpec::new(&caltable_path);
    spec.calwt = true;
    execute_apply_from_path(
        &ms_path,
        &ApplyPlanRequest {
            selection: MsSelection::new().spw(&[0]),
            apply_mode: ApplyMode::CalOnly,
            parang: false,
            calibration_tables: vec![spec],
        },
    )
    .expect("apply calibration with channelized calwt");

    let ms = MeasurementSet::open(&ms_path).expect("reopen measurement set");

    // CASA resets from SIGMA=1 before applying; the seeded WEIGHT values
    // 7 and 11 do not multiply the result. Old expectations scaled WEIGHT.
    let weight_spectrum = ms
        .main_table()
        .cell_accessor(0, "WEIGHT_SPECTRUM")
        .and_then(|cell| cell.array())
        .expect("read weight spectrum row");
    let ArrayValue::Float32(weight_spectrum) = weight_spectrum else {
        panic!("expected float32 WEIGHT_SPECTRUM");
    };
    assert_eq!(weight_spectrum[[0, 0]], 100.0);
    assert_eq!(weight_spectrum[[0, 1]], 100.0);
    assert_eq!(weight_spectrum[[1, 0]], 1600.0);
    assert_eq!(weight_spectrum[[1, 1]], 1600.0);

    let weight = ms
        .main_table()
        .cell_accessor(0, "WEIGHT")
        .and_then(|cell| cell.array())
        .expect("read weight row");
    let ArrayValue::Float32(weight) = weight else {
        panic!("expected float32 WEIGHT");
    };

    assert_eq!(weight[[0]], 100.0);
    assert_eq!(weight[[1]], 1600.0);
}

#[test]
fn execute_apply_respects_per_table_applicability_selection() {
    let dir = TempDir::new().expect("tempdir");
    let ms_path = common::create_apply_fixture_ms(dir.path(), false);
    let field0_table = common::synthetic_tables::create_apply_gain_caltable(
        &dir.path().join("field0.gcal"),
        &["TARGET0"],
        &[
            common::synthetic_tables::SyntheticGainSolutionRow {
                time_seconds: 100.0,
                field_id: 0,
                spectral_window_id: 0,
                antenna_id: 0,
                gains: vec![
                    casa_core::Complex32::new(1.0, 0.0),
                    casa_core::Complex32::new(1.0, 0.0),
                ],
                flags: vec![false, false],
            },
            common::synthetic_tables::SyntheticGainSolutionRow {
                time_seconds: 100.0,
                field_id: 0,
                spectral_window_id: 0,
                antenna_id: 1,
                gains: vec![
                    casa_core::Complex32::new(2.0, 0.0),
                    casa_core::Complex32::new(4.0, 0.0),
                ],
                flags: vec![false, false],
            },
        ],
    );
    let field1_table = common::synthetic_tables::create_apply_gain_caltable(
        &dir.path().join("field1.gcal"),
        &["TARGET1"],
        &[
            common::synthetic_tables::SyntheticGainSolutionRow {
                time_seconds: 200.0,
                field_id: 1,
                spectral_window_id: 1,
                antenna_id: 0,
                gains: vec![
                    casa_core::Complex32::new(2.0, 0.0),
                    casa_core::Complex32::new(2.0, 0.0),
                ],
                flags: vec![false, false],
            },
            common::synthetic_tables::SyntheticGainSolutionRow {
                time_seconds: 200.0,
                field_id: 1,
                spectral_window_id: 1,
                antenna_id: 1,
                gains: vec![
                    casa_core::Complex32::new(10.0, 0.0),
                    casa_core::Complex32::new(20.0, 0.0),
                ],
                flags: vec![false, false],
            },
        ],
    );

    execute_apply_from_path(
        &ms_path,
        &ApplyPlanRequest {
            selection: MsSelection::new(),
            apply_mode: ApplyMode::CalOnly,
            parang: false,
            calibration_tables: vec![
                ApplyCalibrationTableSpec {
                    callibrary: None,
                    path: field0_table,
                    apply_to: ApplyTableSelection {
                        field_ids: vec![0],
                        spectral_window_ids: Vec::new(),
                        observation_ids: Vec::new(),
                    },
                    gainfield: None,
                    spwmap: Vec::new(),
                    interp: casa_calibration::apply::ApplyInterpolationMode::Nearest,
                    calwt: false,
                },
                ApplyCalibrationTableSpec {
                    callibrary: None,
                    path: field1_table,
                    apply_to: ApplyTableSelection {
                        field_ids: vec![1],
                        spectral_window_ids: Vec::new(),
                        observation_ids: Vec::new(),
                    },
                    gainfield: None,
                    spwmap: Vec::new(),
                    interp: casa_calibration::apply::ApplyInterpolationMode::Nearest,
                    calwt: false,
                },
            ],
        },
    )
    .expect("apply per-table-selected calibration chain");

    let ms = MeasurementSet::open(&ms_path).expect("reopen measurement set");
    let corrected_column = ms
        .data_column(VisibilityDataColumn::CorrectedData)
        .expect("corrected data accessor");
    let row0 = corrected_column.get(0).expect("corrected row 0");
    let row1 = corrected_column.get(1).expect("corrected row 1");
    let ArrayValue::Complex32(row0) = row0 else {
        panic!("expected complex corrected row 0");
    };
    let ArrayValue::Complex32(row1) = row1 else {
        panic!("expected complex corrected row 1");
    };

    assert_eq!(row0[[0, 0]], casa_core::Complex32::new(0.5, 0.0));
    assert_eq!(row1[[0, 0]], casa_core::Complex32::new(0.05, 0.0));
}

/// applycal's new `CORRECTED_DATA` clears CASA's cached sort keywords, as
/// `VisSetUtil::addScrCols` does (#912), and leaves the virtual model: only
/// adding `MODEL_DATA` makes that column the model's origin.
#[test]
fn execute_apply_creating_corrected_data_clears_casa_s_sort_keywords() {
    let dir = TempDir::new().expect("tempdir");
    let ms_path = common::create_apply_fixture_ms(dir.path(), false);
    {
        let text = |value: &str| Value::Scalar(ScalarValue::String(value.to_string()));
        let mut ms = MeasurementSet::open(&ms_path).expect("open");
        let keywords = ms.main_table_mut().keywords_mut();
        keywords.upsert("SORT_COLUMNS", text("TIME"));
        keywords.upsert("SORTED_TABLE", text("SORTED_TABLE"));
        keywords.upsert("definedmodel_field_0", text("model_0"));
        keywords.upsert("model_0", Value::Record(casa_core::RecordValue::default()));
        ms.save().expect("save");
    }
    let caltable_path = common::synthetic_tables::create_apply_gain_caltable(
        &dir.path().join("phase.gcal"),
        &["TARGET0"],
        &[common::synthetic_tables::SyntheticGainSolutionRow {
            time_seconds: 100.0,
            field_id: 0,
            spectral_window_id: 0,
            antenna_id: 0,
            gains: vec![casa_core::Complex32::new(1.0, 0.0); 2],
            flags: vec![false, false],
        }],
    );
    let report = execute_apply_from_path(
        &ms_path,
        &ApplyPlanRequest {
            selection: MsSelection::new().spw(&[0]),
            apply_mode: ApplyMode::CalOnly,
            parang: false,
            calibration_tables: vec![ApplyCalibrationTableSpec::new(&caltable_path)],
        },
    )
    .expect("apply calibration");
    assert!(report.created_corrected_data_column);
    let ms = MeasurementSet::open(&ms_path).expect("reopen");
    let keywords = ms.main_table().keywords();
    for key in ["SORT_COLUMNS", "SORTED_TABLE"] {
        assert!(keywords.get(key).is_none(), "{key}");
    }
    for key in ["definedmodel_field_0", "model_0"] {
        assert!(keywords.get(key).is_some(), "{key}");
    }
}
