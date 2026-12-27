// SPDX-License-Identifier: LGPL-3.0-or-later

use crate::solve_support::{
    PRIOR_GAINS, apply_cal_only, gain_prior, phase_gain_request, run_gain_solve,
};
use std::path::Path;

use crate::common;
use common::synthetic_tables::{
    SyntheticBPolySolutionRow, SyntheticGainFixtureKind, SyntheticGainSolutionRow,
    SyntheticGainTimeCluster, create_apply_bpoly_caltable, create_apply_gain_caltable,
};

use tempfile::TempDir;

use casa_calibration::{
    apply::{
        ApplyCalibrationTableSpec, ApplyInterpolationMode, ApplyMode, ApplyPlanRequest,
        execute_apply_from_path,
    },
    solve::{
        CalibrationError, GainSolveCombine, GainSolveInterval, GainSolveMode, GainSolveModelSource,
        GainSolveReport, GainSolveRequest, GainType, RefAntSelector,
    },
    table::summarize_table,
};
use casa_core::{ArrayValue, Complex32, ScalarValue, Value};
use casa_ms::MeasurementSet;
use casa_ms::selection::MsSelection;
use casa_tables::{Table, TableOptions};
use ndarray::{ArrayD, IxDyn, ShapeBuilder};

/// Assert that a solve found nothing to solve: CASA's behaviour is to write
/// no caltable at all rather than a table of flagged or fabricated rows.
fn assert_no_solutions(result: Result<GainSolveReport, CalibrationError>, caltable_path: &Path) {
    // CASA 6.7.6.14 returns statistics for a zero-solution solve (#945).
    assert_eq!(result.expect("no-solution report").solution_row_count, 0);
    assert!(
        !caltable_path.exists(),
        "no caltable should be written when nothing solves"
    );
}

#[test]
fn measurement_set_unit_fallback_ignores_the_point_source_request() {
    let dir = TempDir::new().expect("tempdir");
    let ms = common::create_gain_solve_fixture_ms(dir.path(), SyntheticGainFixtureKind::G);
    let mut request = phase_gain_request(dir.path().join("unit.gcal"));
    request.solve_mode = GainSolveMode::AmplitudePhase;
    run_gain_solve(&ms, &request).unwrap();
    let unit = Table::open(TableOptions::new(&request.output_table)).unwrap();
    request.output_table = dir.path().join("fallback.gcal");
    request.model_source = GainSolveModelSource::FromMeasurementSet;
    request.smodel = [4.0, 0.0, 0.0, 0.0];
    run_gain_solve(&ms, &request).unwrap();
    let fallback = Table::open(TableOptions::new(&request.output_table)).unwrap();
    assert_eq!(unit.row_count(), 3);
    assert_eq!(fallback.rows().unwrap(), unit.rows().unwrap());
}

#[test]
fn unavailable_prior_spectral_window_excludes_data_from_solving() {
    let dir = TempDir::new().expect("tempdir");
    let ms_path = common::create_gain_solve_fixture_ms(dir.path(), SyntheticGainFixtureKind::G);
    let baseline = phase_gain_request(dir.path().join("baseline.gcal"));
    assert_eq!(
        run_gain_solve(&ms_path, &baseline)
            .unwrap()
            .solution_row_count,
        3
    );

    let rows = (0..3)
        .map(|antenna_id| SyntheticGainSolutionRow {
            time_seconds: 100.0,
            field_id: 0,
            spectral_window_id: 1,
            antenna_id,
            gains: vec![Complex32::new(1.0, 0.0); 2],
            flags: vec![false; 2],
        })
        .collect::<Vec<_>>();
    let prior =
        create_apply_gain_caltable(&dir.path().join("unavailable.gcal"), &["TARGET0"], &rows);
    let rows = (0..3)
        .map(|antenna_id| SyntheticBPolySolutionRow {
            time_seconds: 100.,
            field_id: 0,
            spectral_window_id: 1,
            antenna_id,
            scale_factor: Complex32::new(1., 0.),
            valid_domain_hz: [1.0e9, 1.2e9],
            amp_coefficients: vec![vec![0.]; 2],
            phase_coefficients: vec![vec![0.]; 2],
            phase_units: "rad",
        })
        .collect::<Vec<_>>();
    let bpoly = create_apply_bpoly_caltable(&dir.path().join("unavailable.bpoly"), &rows);
    for (index, prior) in [prior, bpoly].iter().enumerate() {
        for calwt in [false, true] {
            let output = dir.path().join(format!("residual-{index}-{calwt}.gcal"));
            let mut request = phase_gain_request(output.clone());
            let mut spec = ApplyCalibrationTableSpec::new(prior);
            spec.calwt = calwt;
            request.prior_calibration_tables = vec![spec];
            // VisEquation::collapse2 flags unavailable prior calibration and zeroes
            // weights, so otherwise solvable data must yield no output solutions.
            assert_no_solutions(run_gain_solve(&ms_path, &request), &output);
        }
    }
}

#[test]
fn shared_solve_setup_reports_invalid_empty_missing_prior_and_refant_errors() {
    let dir = TempDir::new().expect("tempdir");
    let ms_path = common::create_gain_solve_fixture_ms(dir.path(), SyntheticGainFixtureKind::G);

    let mut invalid = phase_gain_request(dir.path().join("invalid.gcal"));
    invalid.selection.field = Some("[".to_string());
    let selector_error = run_gain_solve(&ms_path, &invalid)
        .expect_err("invalid selector must fail")
        .to_string();
    // CASA's FIELD grammar now names its column in uppercase (#1470).
    // The assertion checks which selector failed, irrespective of casing.
    assert!(
        selector_error.to_ascii_lowercase().contains("field"),
        "{selector_error}"
    );

    let mut empty = phase_gain_request(dir.path().join("empty.gcal"));
    empty.selection.scan = Some("999".to_string());
    assert!(
        run_gain_solve(&ms_path, &empty)
            .expect_err("empty selection must fail")
            .to_string()
            .contains("selection produced no rows")
    );

    let mut missing_prior = phase_gain_request(dir.path().join("missing-prior.gcal"));
    missing_prior.prior_calibration_tables = vec![ApplyCalibrationTableSpec::new(
        dir.path().join("does-not-exist.gcal"),
    )];
    assert!(
        run_gain_solve(&ms_path, &missing_prior)
            .expect_err("missing prior table must fail")
            .to_string()
            .contains("prior calibration")
    );

    let mut bad_refant = phase_gain_request(dir.path().join("bad-refant.gcal"));
    bad_refant.refant = RefAntSelector::AntennaName("missing".to_string());
    assert!(
        run_gain_solve(&ms_path, &bad_refant)
            .expect_err("missing refant must fail")
            .to_string()
            .contains("no ANTENNA.NAME match")
    );
}

fn assert_single_interval_correction(ms_path: &Path, caltable_path: &Path, subtype: &str) {
    let summary = summarize_table(caltable_path).expect("summarize solved table");
    assert_eq!(summary.table_subtype, subtype);
    assert_eq!(summary.row_count, 3);
    assert_eq!(summary.antenna1_ids, [0, 1, 2]);
    assert!(summary.supported_for_v1_apply());
    apply_cal_only(ms_path, vec![ApplyCalibrationTableSpec::new(caltable_path)]);
    common::assert_corrected_rows_are_unit_model(ms_path);
}

#[test]
fn solve_gain_phase_g_corrects_synthetic_ms_downstream() {
    let dir = TempDir::new().expect("tempdir");
    let ms_path = common::create_gain_solve_fixture_ms(dir.path(), SyntheticGainFixtureKind::G);
    let caltable_path = dir.path().join("solved.gcal");

    let report = run_gain_solve(
        &ms_path,
        &GainSolveRequest {
            min_snr: 3.0,
            ..phase_gain_request(caltable_path.clone())
        },
    )
    .expect("solve synthetic G gains");

    assert_eq!(report.solution_row_count, 3);
    assert_single_interval_correction(&ms_path, &caltable_path, "G Jones");
}

#[test]
fn solve_gain_phase_g_uses_model_data_column_downstream() {
    let dir = TempDir::new().expect("tempdir");
    let ms_path = common::create_gain_solve_model_column_fixture_ms(
        dir.path(),
        [2.0, 3.0, 4.0, 5.0].map(|value| Complex32::new(value, 0.0)),
    );
    let caltable_path = dir.path().join("solved-model.gcal");

    let report = run_gain_solve(
        &ms_path,
        &GainSolveRequest {
            model_source: GainSolveModelSource::ModelColumn,
            min_snr: 3.0,
            ..phase_gain_request(caltable_path.clone())
        },
    )
    .expect("solve synthetic G gains against MODEL_DATA");

    assert_eq!(report.solution_row_count, 3);
    apply_cal_only(
        &ms_path,
        vec![ApplyCalibrationTableSpec::new(&caltable_path)],
    );
    common::assert_corrected_rows_match_model_column(&ms_path);
}

#[test]
fn solve_gain_channel_average_uses_sigma_spectrum_when_present() {
    let dir = TempDir::new().expect("tempdir");
    let ms_path = common::create_gain_solve_weight_spectrum_fixture_ms(dir.path());
    let caltable_path = dir.path().join("solved-weight-spectrum.gcal");

    run_gain_solve(&ms_path, &phase_gain_request(caltable_path.clone()))
        .expect("solve synthetic G gains with weight spectrum");

    apply_cal_only(
        &ms_path,
        vec![ApplyCalibrationTableSpec::new(&caltable_path)],
    );

    let ms = MeasurementSet::open(&ms_path).expect("reopen solved weight-spectrum MS");
    assert_eq!(ms.row_count(), 9);
    let corrected = ms
        .data_column(casa_ms::schema::main_table::VisibilityDataColumn::CorrectedData)
        .expect("corrected data column");
    for row in 0..ms.row_count() {
        let ArrayValue::Complex32(values) = corrected.get(row).expect("corrected row") else {
            panic!("expected complex corrected data");
        };
        assert_eq!(values.shape(), [2, 2]);
        for corr_index in 0..2 {
            let value = values[[corr_index, 0]];
            assert!(
                (value.re - 1.0).abs() <= 1.0e-4 && value.im.abs() <= 1.0e-4,
                "row {row} corr {corr_index} channel 0 corrected to {value:?}"
            );
        }
    }
}

#[test]
fn solve_gain_phase_t_uses_per_correlation_model_data_column_downstream() {
    let dir = TempDir::new().expect("tempdir");
    let ms_path = common::create_gain_solve_model_column_fixture_ms_for_kind(
        dir.path(),
        SyntheticGainFixtureKind::T,
        [
            Complex32::new(1.0, 0.0),
            Complex32::new(0.0, 2.0),
            Complex32::new(1.0, 0.0),
            Complex32::new(0.0, 2.0),
        ],
    );
    let caltable_path = dir.path().join("solved-model.tcal");

    let report = run_gain_solve(
        &ms_path,
        &GainSolveRequest {
            gain_type: GainType::T,
            model_source: GainSolveModelSource::ModelColumn,
            ..phase_gain_request(caltable_path.clone())
        },
    )
    .expect("solve synthetic T gains against per-correlation MODEL_DATA");

    assert_eq!(report.solution_row_count, 3);
    apply_cal_only(
        &ms_path,
        vec![ApplyCalibrationTableSpec::new(&caltable_path)],
    );
    common::assert_corrected_rows_match_model_column(&ms_path);
}

// CASA's SolveDataBuffer::enforceAPonData uses corrIndepFlags, so marking
// LL on every channel also excludes RR and leaves no solutions.
fn flag_ll_on_all_channels(ms_path: &Path) {
    let mut ms = MeasurementSet::open(ms_path).expect("open synthetic MS");
    let flags = Value::Array(ArrayValue::Bool(
        ArrayD::from_shape_vec(IxDyn(&[2, 2]).f(), vec![false, true, false, true]).unwrap(),
    ));
    let rows = (0..ms.row_count()).collect::<Vec<_>>();
    let mut column = ms.main_table_mut().column_accessor_mut("FLAG").unwrap();
    for &row in &rows {
        column
            .set(row, flags.clone())
            .expect("write asymmetric flags");
    }
    ms.main_table_mut()
        .prepare_patch()
        .expect("row-stable patch")
        .save_selected_rows(&["FLAG"], &rows)
        .expect("save asymmetric flags");
}

#[test]
fn solve_gain_g_uses_casa_correlation_independent_flags() {
    let dir = TempDir::new().expect("tempdir");
    let ms_path = common::create_gain_solve_fixture_ms(dir.path(), SyntheticGainFixtureKind::G);
    flag_ll_on_all_channels(&ms_path);
    let caltable_path = dir.path().join("solved-corr-independent.gcal");

    let result = run_gain_solve(&ms_path, &phase_gain_request(caltable_path.clone()));

    assert_no_solutions(result, &caltable_path);
}

#[test]
fn solve_gain_t_uses_casa_correlation_independent_flags() {
    let dir = TempDir::new().expect("tempdir");
    let ms_path = common::create_gain_solve_fixture_ms(dir.path(), SyntheticGainFixtureKind::T);
    flag_ll_on_all_channels(&ms_path);
    let caltable_path = dir.path().join("solved-t-per-corr-flags.tcal");

    let result = run_gain_solve(
        &ms_path,
        &GainSolveRequest {
            gain_type: GainType::T,
            ..phase_gain_request(caltable_path.clone())
        },
    );

    assert_no_solutions(result, &caltable_path);
}

#[test]
fn solve_gain_min_snr_flags_low_snr_solutions_and_writes_diagnostics() {
    let dir = TempDir::new().expect("tempdir");
    let ms_path = common::create_gain_solve_fixture_ms(dir.path(), SyntheticGainFixtureKind::G);
    let solve = |name: &str, min_snr| {
        let mut request = phase_gain_request(dir.path().join(name));
        request.min_snr = min_snr;
        run_gain_solve(&ms_path, &request).expect("solve synthetic G gains");
        let table = Table::open(TableOptions::new(request.output_table)).expect("open gain table");
        assert_eq!(table.row_count(), 3);
        table
    };
    let ordinary = solve("ordinary.gcal", 0.0);
    let strict = solve("strict.gcal", 1.0e9);
    let reference = ordinary.row_accessor();
    let rows = strict.row_accessor();
    for (row, antenna) in [0, 1, 2].into_iter().enumerate() {
        for (table, flagged) in [(&ordinary, false), (&strict, true)] {
            let cells = table.row_accessor();
            assert_eq!(
                cells.scalar_cell(row, "ANTENNA1").unwrap(),
                &ScalarValue::Int32(antenna)
            );
            // G Jones declares WEIGHT but leaves its cells undefined.
            assert!(!table.is_cell_defined(row, "WEIGHT").unwrap(), "row {row}");
            let ArrayValue::Bool(flags) = cells.array_cell(row, "FLAG").unwrap() else {
                panic!("unexpected FLAG type at row {row}");
            };
            assert_eq!(flags.shape(), [2, 1]);
            assert!(flags.iter().all(|flag| *flag == flagged), "FLAG row {row}");
        }
        let ArrayValue::Complex32(gains) = rows.array_cell(row, "CPARAM").unwrap() else {
            panic!("unexpected CPARAM type at row {row}");
        };
        assert_eq!(gains.shape(), [2, 1]);
        assert!(
            gains
                .iter()
                .all(|gain| (gain.re - 1.0).abs() < 1.0e-6 && gain.im.abs() < 1.0e-6)
        );
        for column in ["SNR", "PARAMERR"] {
            let values = rows.array_cell(row, column).unwrap();
            assert_eq!(
                values,
                reference.array_cell(row, column).unwrap(),
                "{column} row {row}"
            );
            let ArrayValue::Float32(values) = values else {
                panic!("unexpected {column} type at row {row}");
            };
            assert_eq!(values.shape(), [2, 1], "{column} row {row}");
            assert!(
                values.iter().all(|value| value.is_finite() && *value > 0.0),
                "{column} at row {row}"
            );
        }
    }
}

#[test]
fn solve_gain_phase_t_corrects_synthetic_ms_downstream() {
    let dir = TempDir::new().expect("tempdir");
    let ms_path = common::create_gain_solve_fixture_ms(dir.path(), SyntheticGainFixtureKind::T);
    let caltable_path = dir.path().join("solved.tcal");

    let report = run_gain_solve(
        &ms_path,
        &GainSolveRequest {
            gain_type: GainType::T,
            ..phase_gain_request(caltable_path.clone())
        },
    )
    .expect("solve synthetic T gains");

    assert_eq!(report.solution_row_count, 3);
    assert_single_interval_correction(&ms_path, &caltable_path, "T Jones");
}

#[test]
fn solve_gain_amplitude_phase_g_corrects_synthetic_ms_downstream() {
    let dir = TempDir::new().expect("tempdir");
    let ms_path =
        common::create_gain_solve_fixture_ms(dir.path(), SyntheticGainFixtureKind::GAmplitudePhase);
    let caltable_path = dir.path().join("solved-ap.gcal");

    let report = run_gain_solve(
        &ms_path,
        &GainSolveRequest {
            solve_mode: GainSolveMode::AmplitudePhase,
            ..phase_gain_request(caltable_path.clone())
        },
    )
    .expect("solve synthetic amplitude+phase G gains");

    assert_eq!(report.solution_row_count, 3);
    assert_single_interval_correction(&ms_path, &caltable_path, "G Jones");
}

#[test]
fn solve_gain_amplitude_phase_t_corrects_synthetic_ms_downstream() {
    let dir = TempDir::new().expect("tempdir");
    let ms_path =
        common::create_gain_solve_fixture_ms(dir.path(), SyntheticGainFixtureKind::TAmplitudePhase);
    let caltable_path = dir.path().join("solved-ap.tcal");

    let report = run_gain_solve(
        &ms_path,
        &GainSolveRequest {
            gain_type: GainType::T,
            solve_mode: GainSolveMode::AmplitudePhase,
            ..phase_gain_request(caltable_path.clone())
        },
    )
    .expect("solve synthetic amplitude+phase T gains");

    assert_eq!(report.solution_row_count, 3);
    assert_single_interval_correction(&ms_path, &caltable_path, "T Jones");
}

#[test]
fn solve_gain_amplitude_phase_t_with_solnorm_normalizes_average_amplitude() {
    let dir = TempDir::new().expect("tempdir");
    let ms_path =
        common::create_gain_solve_fixture_ms(dir.path(), SyntheticGainFixtureKind::TAmplitudePhase);
    let caltable_path = dir.path().join("solved-ap-solnorm.tcal");

    run_gain_solve(
        &ms_path,
        &GainSolveRequest {
            gain_type: GainType::T,
            solve_mode: GainSolveMode::AmplitudePhase,
            normalize_average_amplitude: true,
            ..phase_gain_request(caltable_path.clone())
        },
    )
    .expect("solve normalized amplitude+phase T gains");

    let table = Table::open(TableOptions::new(&caltable_path)).expect("open gain table");
    assert_eq!(table.row_count(), 3);
    let rows = table.row_accessor();
    let mut amplitudes = [f32::NAN; 3];
    for row in 0..table.row_count() {
        let (ScalarValue::Int32(ant), ArrayValue::Complex32(gains)) = (
            rows.scalar_cell(row, "ANTENNA1").unwrap(),
            rows.array_cell(row, "CPARAM").unwrap(),
        ) else {
            panic!("expected antenna and complex CPARAM at row {row}");
        };
        assert_eq!(gains.shape(), [1, 1]);
        amplitudes[*ant as usize] = gains[[0, 0]].norm();
    }

    // Normalization preserves the injected amplitude ratios.
    let rms = |values: [f32; 3]| (values.iter().map(|v| v * v).sum::<f32>() / 3.0).sqrt();
    let injected = common::gains_for_fixture_kind(SyntheticGainFixtureKind::TAmplitudePhase)
        .map(|gains| gains[0].norm());
    let scale = rms(injected);
    for (antenna, &amplitude) in amplitudes.iter().enumerate() {
        assert!(
            (amplitude - injected[antenna] / scale).abs() <= 1.0e-4,
            "antenna {antenna}: {amplitude}"
        );
    }
    let rms_amplitude = rms(amplitudes);
    assert!(
        (rms_amplitude - 1.0).abs() <= 1.0e-4,
        "expected unit RMS amplitude, found {rms_amplitude}"
    );
}

fn four_integration_clusters() -> [SyntheticGainTimeCluster; 4] {
    let gains_a = common::gains_for_fixture_kind(SyntheticGainFixtureKind::G);
    let gains_b = [
        [Complex32::new(1.0, 0.0); 2],
        [
            Complex32::new(0.6967067, 0.7173561),
            Complex32::new(0.7648422, -0.64421767),
        ],
        [
            Complex32::new(0.5403023, -0.84147096),
            Complex32::new(0.8253356, 0.5646425),
        ],
    ];
    [
        (100.0, gains_a),
        (110.0, gains_a),
        (200.0, gains_b),
        (210.0, gains_b),
    ]
    .map(|(time_seconds, gains)| SyntheticGainTimeCluster {
        time_seconds,
        scan_number: 1,
        gains,
    })
}

#[test]
fn solve_gain_phase_g_solint_integration_writes_per_integration_solutions() {
    let dir = TempDir::new().expect("tempdir");
    let ms_path = common::create_gain_solve_fixture_ms_from_clusters(
        dir.path(),
        &four_integration_clusters(),
    );
    let caltable_path = dir.path().join("solved-int.gcal");

    let report = run_gain_solve(
        &ms_path,
        &GainSolveRequest {
            solve_interval: GainSolveInterval::Integration,
            ..phase_gain_request(caltable_path.clone())
        },
    )
    .expect("solve integration-bucket gains");

    assert_eq!(report.solution_row_count, 12);
    apply_cal_only(
        &ms_path,
        vec![ApplyCalibrationTableSpec::new(&caltable_path)],
    );
    common::assert_corrected_rows_are_unit_model(&ms_path);
}

#[test]
fn solve_gain_phase_g_solint_seconds_groups_nearby_integrations() {
    let dir = TempDir::new().expect("tempdir");
    let ms_path = common::create_gain_solve_fixture_ms_from_clusters(
        dir.path(),
        &four_integration_clusters(),
    );
    let caltable_path = dir.path().join("solved-30s.gcal");

    let report = run_gain_solve(
        &ms_path,
        &GainSolveRequest {
            solve_interval: GainSolveInterval::Seconds(30.0),
            ..phase_gain_request(caltable_path.clone())
        },
    )
    .expect("solve 30s-bucket gains");

    assert_eq!(report.solution_row_count, 6);
    let mut spec = ApplyCalibrationTableSpec::new(&caltable_path);
    spec.interp = ApplyInterpolationMode::Nearest;
    apply_cal_only(&ms_path, vec![spec]);
    common::assert_corrected_rows_are_unit_model(&ms_path);
}

#[test]
fn solve_gain_phase_g_combine_scans_writes_one_solution_group_across_scans() {
    let dir = TempDir::new().expect("tempdir");
    let gains = common::gains_for_fixture_kind(SyntheticGainFixtureKind::G);
    let ms_path = common::create_gain_solve_fixture_ms_from_clusters(
        dir.path(),
        &[(100.0, 1), (200.0, 2)].map(|(time_seconds, scan_number)| SyntheticGainTimeCluster {
            time_seconds,
            scan_number,
            gains,
        }),
    );
    let caltable_path = dir.path().join("solved-combine-scan.gcal");

    let report = run_gain_solve(
        &ms_path,
        &GainSolveRequest {
            combine: GainSolveCombine {
                scans: true,
                ..GainSolveCombine::default()
            },
            ..phase_gain_request(caltable_path.clone())
        },
    )
    .expect("solve combine-scan gains");

    assert_eq!(report.solution_row_count, 3);
    apply_cal_only(
        &ms_path,
        vec![ApplyCalibrationTableSpec::new(&caltable_path)],
    );
    common::assert_corrected_rows_are_unit_model(&ms_path);
}

#[test]
fn solve_gain_phase_g_combine_scan_and_field_writes_one_solution_group_across_fields() {
    let dir = TempDir::new().expect("tempdir");
    let gains = common::gains_for_fixture_kind(SyntheticGainFixtureKind::G);
    let ms_path = common::create_gain_solve_fixture_ms_from_clusters(
        dir.path(),
        &[SyntheticGainTimeCluster {
            time_seconds: 100.0,
            scan_number: 1,
            gains,
        }],
    );
    let mut ms = MeasurementSet::open(&ms_path).expect("reopen synthetic MS");
    common::append_gain_solve_cluster_for_field(
        &mut ms,
        1,
        &SyntheticGainTimeCluster {
            time_seconds: 200.0,
            scan_number: 2,
            gains,
        },
    );
    ms.save().expect("save multi-field synthetic MS");
    let caltable_path = dir.path().join("solved-combine-scan-field.gcal");

    let report = run_gain_solve(
        &ms_path,
        &GainSolveRequest {
            selection: MsSelection::new().field(&[0, 1]),
            combine: GainSolveCombine {
                scans: true,
                fields: true,
                ..GainSolveCombine::default()
            },
            ..phase_gain_request(caltable_path.clone())
        },
    )
    .expect("solve combined scan+field gains");

    assert_eq!(report.solution_row_count, 3);
    execute_apply_from_path(
        &ms_path,
        &ApplyPlanRequest {
            selection: MsSelection::new().field(&[0, 1]),
            apply_mode: ApplyMode::CalOnly,
            parang: false,
            calibration_tables: vec![ApplyCalibrationTableSpec::new(&caltable_path)],
        },
    )
    .expect("apply combined scan+field solved table");
    common::assert_corrected_rows_are_unit_model(&ms_path);
}

#[test]
fn solve_gain_phase_g_with_prior_caltable_corrects_residual_downstream() {
    let dir = TempDir::new().expect("tempdir");
    let residual_gains = [
        [Complex32::new(1.0, 0.0); 2],
        [
            Complex32::new(0.99875027, 0.04997917),
            Complex32::new(0.9800666, -0.19866933),
        ],
        [
            Complex32::new(0.9921977, -0.12467473),
            Complex32::new(0.9553365, 0.29552022),
        ],
    ];
    let total_gains = std::array::from_fn(|ant| {
        std::array::from_fn(|pol| PRIOR_GAINS[ant][pol] * residual_gains[ant][pol])
    });
    let ms_path = common::create_gain_solve_fixture_ms_from_clusters(
        dir.path(),
        &[SyntheticGainTimeCluster {
            time_seconds: 100.0,
            scan_number: 1,
            gains: total_gains,
        }],
    );
    let prior = gain_prior(
        &dir.path().join("prior.gcal"),
        &["TARGET0"],
        100.0,
        PRIOR_GAINS,
    );
    let residual_table = dir.path().join("residual.gcal");

    let report = run_gain_solve(
        &ms_path,
        &GainSolveRequest {
            prior_calibration_tables: vec![prior.clone()],
            ..phase_gain_request(residual_table.clone())
        },
    )
    .expect("solve residual gains after prior caltable");

    assert_eq!(report.solution_row_count, 3);
    apply_cal_only(
        &ms_path,
        vec![prior, ApplyCalibrationTableSpec::new(&residual_table)],
    );
    common::assert_corrected_rows_are_unit_model(&ms_path);
}

/// One `SPECTRAL_WINDOW` row of a gain table: the columns it collapses.
#[derive(Debug, PartialEq)]
struct GainTableWindow {
    channels: i32,
    frequency: Vec<f64>,
    width: Vec<f64>,
    effective_bw: Vec<f64>,
    resolution: Vec<f64>,
    total_bandwidth: f64,
    flagged: bool,
}

impl GainTableWindow {
    fn read(table: &Table, row: usize) -> Self {
        let cell = |column: &str| {
            table
                .cell_accessor(row, column)
                .and_then(|cell| cell.value().map(|value| value.cloned()))
                .expect("cell")
                .expect("defined")
        };
        let array = |column: &str| match cell(column) {
            Value::Array(ArrayValue::Float64(values)) => values.iter().copied().collect(),
            other => panic!("{column}: {other:?}"),
        };
        let (
            Value::Scalar(ScalarValue::Int32(channels)),
            Value::Scalar(ScalarValue::Float64(total_bandwidth)),
            Value::Scalar(ScalarValue::Bool(flagged)),
        ) = (cell("NUM_CHAN"), cell("TOTAL_BANDWIDTH"), cell("FLAG_ROW"))
        else {
            panic!("NUM_CHAN, TOTAL_BANDWIDTH or FLAG_ROW");
        };
        Self {
            channels,
            frequency: array("CHAN_FREQ"),
            width: array("CHAN_WIDTH"),
            effective_bw: array("EFFECTIVE_BW"),
            resolution: array("RESOLUTION"),
            total_bandwidth,
            flagged,
        }
    }

    /// A window a solve reached: one channel of `width` at `frequency`, its
    /// effective bandwidth `width` and its resolution and total bandwidth
    /// `frequency`, as CASA writes them.
    fn solved(frequency: f64, width: f64, flagged: bool) -> Self {
        Self {
            channels: 1,
            frequency: vec![frequency],
            width: vec![width],
            effective_bw: vec![width],
            resolution: vec![frequency],
            total_bandwidth: frequency,
            flagged,
        }
    }

    /// The fixture's second window, which no solve reached: collapsed over
    /// its two 1 MHz channels from 1.1 GHz, its total bandwidth the
    /// MeasurementSet's, and flagged.
    fn unsolved() -> Self {
        Self {
            channels: 1,
            frequency: vec![1.1005e9],
            width: vec![2.0e6],
            effective_bw: vec![2.0e6],
            resolution: vec![2.0e6],
            total_bandwidth: 2.0e6,
            flagged: true,
        }
    }
}

/// A gain table's windows are CASA's (#917). The solved window is one
/// channel at its selected channels' arithmetic mean frequency, of their
/// summed width; the window without solutions (the fixture's second,
/// 1.1 GHz) is one channel at the mean of all its channels, its widths
/// summed and its total bandwidth the MeasurementSet's, and flagged. The
/// fixture's windows are two 1 MHz channels from 1.0 and 1.1 GHz.
#[test]
fn solve_gain_writes_windows_collapsed_as_casa_does() {
    let dir = TempDir::new().expect("tempdir");
    let ms_path = common::create_gain_solve_fixture_ms(dir.path(), SyntheticGainFixtureKind::G);
    for (name, spw, frequency, width) in [
        ("all", None, 1.0005e9, 2.0e6),
        ("second", Some("0:1"), 1.001e9, 1.0e6),
    ] {
        let mut request = phase_gain_request(dir.path().join(format!("{name}.gcal")));
        if let Some(spw) = spw {
            request.selection = request.selection.spw_selector(spw).expect("spw");
        }
        let report = run_gain_solve(&ms_path, &request).expect("solve");
        assert_eq!(report.spectral_window_ids, vec![0], "{name}");
        let table = Table::open(TableOptions::new(
            request.output_table.join("SPECTRAL_WINDOW"),
        ))
        .expect("SPECTRAL_WINDOW");
        assert_eq!(
            GainTableWindow::read(&table, 0),
            GainTableWindow::solved(frequency, width, false),
            "{name}: solved"
        );
        assert_eq!(
            GainTableWindow::read(&table, 1),
            GainTableWindow::unsolved(),
            "{name}: without solutions"
        );
    }
}

/// A window a solve reached but could not solve keeps the solved
/// collapse, flagged, as CASA's: `Calibrater::genericGatherAndSolve` sets
/// the window's frequencies once an interval has unflagged weight, before
/// it solves, and `flagAbsentSpws` later flags the window it wrote no row
/// for. Here the fixture's second window holds one baseline, too few for
/// two baselines per antenna.
#[test]
fn solve_gain_keeps_the_collapse_of_a_window_it_could_not_solve() {
    let dir = TempDir::new().expect("tempdir");
    let ms_path = common::create_gain_solve_fixture_ms(dir.path(), SyntheticGainFixtureKind::G);
    {
        // Row 6 is baseline 0-1 at the third time; it moves to the second
        // window, which the second data description describes.
        let mut ms = MeasurementSet::open(&ms_path).expect("open");
        ms.main_table_mut()
            .cell_accessor_mut(6, "DATA_DESC_ID")
            .and_then(|mut cell| cell.set(Value::Scalar(ScalarValue::Int32(1))))
            .expect("move row 6");
        ms.save().expect("save");
    }
    // Whole, and with the second window's second channel alone selected,
    // which pins its frequency and width to the selection too.
    for (name, spw, frequency, width) in [
        ("whole", None, 1.1005e9, 2.0e6),
        ("second", Some("0,1:1"), 1.101e9, 1.0e6),
    ] {
        let mut request = phase_gain_request(dir.path().join(format!("{name}.gcal")));
        request.min_baselines_per_antenna = 2;
        if let Some(spw) = spw {
            request.selection = request.selection.spw_selector(spw).expect("spw");
        }
        let report = run_gain_solve(&ms_path, &request).expect("solve");
        assert_eq!(
            report.spectral_window_ids,
            vec![0],
            "{name}: only the first solves"
        );
        let table = Table::open(TableOptions::new(
            request.output_table.join("SPECTRAL_WINDOW"),
        ))
        .expect("SPECTRAL_WINDOW");
        assert_eq!(
            GainTableWindow::read(&table, 0),
            GainTableWindow::solved(1.0005e9, 2.0e6, false),
            "{name}"
        );
        assert_eq!(
            GainTableWindow::read(&table, 1),
            GainTableWindow::solved(frequency, width, true),
            "{name}: reached, not solved"
        );
    }
}
