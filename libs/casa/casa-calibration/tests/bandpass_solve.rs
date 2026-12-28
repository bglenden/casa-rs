// SPDX-License-Identifier: LGPL-3.0-or-later

use std::path::Path;

use crate::common::{self, synthetic_tables::SyntheticBandpassTimeCluster};
use crate::solve_support::{
    PRIOR_GAINS, bandpass_cluster, bandpass_request, gain_prior, run_bandpass_solve,
};
use casa_core::{ArrayValue, Complex32, ScalarValue};
use casa_ms::MeasurementSet;
use casa_ms::schema::main_table::VisibilityDataColumn;
use casa_ms::selection::MsSelection;
use casa_tables::{Table, TableOptions};
use tempfile::TempDir;

use casa_calibration::{
    apply::{ApplyCalibrationTableSpec, ApplyMode, ApplyPlanRequest, execute_apply_from_path},
    bandpass::{BandpassSolveRequest, BandpassType},
    solve::RefAntSelector,
    table::summarize_table,
};

fn apply_bandpass(ms_path: &Path, request: &BandpassSolveRequest, apply_mode: ApplyMode) {
    let mut calibration_tables = request.prior_calibration_tables.clone();
    calibration_tables.push(ApplyCalibrationTableSpec::new(&request.output_table));
    execute_apply_from_path(
        ms_path,
        &ApplyPlanRequest {
            selection: request.selection.clone(),
            apply_mode,
            parang: false,
            calibration_tables,
        },
    )
    .expect("apply bandpass with its priors");
}

fn assert_corrected_unity(ms_path: &Path, expected_rows: usize) {
    let ms = MeasurementSet::open(ms_path).expect("reopen solved MS");
    assert_eq!(ms.row_count(), expected_rows);
    let corrected = ms
        .data_column(VisibilityDataColumn::CorrectedData)
        .expect("corrected data");
    for row in 0..expected_rows {
        let ArrayValue::Complex32(values) = corrected.get(row).expect("corrected row") else {
            panic!("expected complex corrected data at row {row}");
        };
        assert_eq!(values.shape(), [2, 2], "row {row}");
        for &sample in values {
            assert!(
                (sample - Complex32::new(1.0, 0.0)).norm() <= 1.0e-3,
                "row {row}: expected unity, got {sample}"
            );
        }
    }
}

#[test]
fn solve_bandpass_with_prior_gain_corrects_synthetic_ms_downstream() {
    let dir = TempDir::new().expect("tempdir");
    let clusters = [100., 101.].map(bandpass_cluster);
    let ms_path = common::create_bandpass_solve_fixture_ms(dir.path(), &clusters);
    let prior = gain_prior(
        &dir.path().join("prior.gcal"),
        &["TARGET0"],
        100.,
        clusters[0].prior_gains,
    );
    let request = bandpass_request(dir.path().join("bandpass.bcal"), vec![prior]);

    for refant in [
        RefAntSelector::Unspecified,
        RefAntSelector::Expression {
            selection: "0,1".into(),
            strict: true,
        },
    ] {
        let invalid = BandpassSolveRequest {
            refant,
            band_type: BandpassType::BPoly,
            ..request.clone()
        };
        let error =
            run_bandpass_solve(&ms_path, &invalid).expect_err("legacy reference restriction");
        assert!(error.to_string().contains("requires one reference antenna"));
        assert!(!request.output_table.exists());
    }
    let report = run_bandpass_solve(&ms_path, &request).expect("solve bandpass");

    assert_eq!(report.solution_row_count, 3);
    assert_eq!(report.channel_count, 2);
    assert_eq!(report.table_subtype, "B Jones");

    let summary = summarize_table(&request.output_table).expect("summarize bandpass");
    assert_eq!(summary.table_subtype, "B Jones");
    assert_eq!(summary.row_count, 3);

    apply_bandpass(&ms_path, &request, ApplyMode::CalFlag);
    assert_corrected_unity(&ms_path, 6);
}

#[test]
fn solve_bandpass_excludes_a_row_whose_flag_row_is_set_and_flag_clear() {
    // CASA flags every sample of a FLAG_ROW row before solving
    // (`VisEquation::divideCorrByModel`), for B as for G and T.
    let dir = TempDir::new().expect("tempdir");
    let clusters = [100., 101.].map(|time| SyntheticBandpassTimeCluster {
        prior_gains: [[Complex32::new(1.0, 0.0); 2]; 3],
        ..bandpass_cluster(time)
    });
    let ms_path = common::create_bandpass_solve_fixture_ms(dir.path(), &clusters);
    common::make_row_flag_only_outlier(&ms_path, 0, Complex32::from_polar(3.0, 0.6));
    let request = bandpass_request(dir.path().join("row-flagged.bcal"), Vec::new());
    let report =
        run_bandpass_solve(&ms_path, &request).expect("solve bandpass around a FLAG_ROW outlier");
    assert_eq!(report.solution_row_count, 3);
    apply_bandpass(&ms_path, &request, ApplyMode::CalOnly);
    common::assert_corrected_rows_are_unit_model_except(&ms_path, &[0]);
}

#[test]
fn solve_bandpass_with_prior_gain_corrects_dense_synthetic_ms_downstream() {
    let dir = TempDir::new().expect("tempdir");
    let clusters = (0..128)
        .map(|index| bandpass_cluster(100.0 + index as f64))
        .collect::<Vec<_>>();
    let ms_path = common::create_bandpass_solve_fixture_ms(dir.path(), &clusters);
    let prior = gain_prior(
        &dir.path().join("prior_dense.gcal"),
        &["TARGET0"],
        100.,
        clusters[0].prior_gains,
    );
    let request = bandpass_request(dir.path().join("bandpass_dense.bcal"), vec![prior]);
    let report = run_bandpass_solve(&ms_path, &request).expect("solve dense bandpass");
    assert_eq!(report.solution_row_count, 3);
    assert_eq!(report.channel_count, 2);
    apply_bandpass(&ms_path, &request, ApplyMode::CalFlag);
    assert_corrected_unity(&ms_path, 128 * 3);
}

fn combined_cluster(
    time_seconds: f64,
    scan_number: i32,
    field_id: i32,
) -> SyntheticBandpassTimeCluster {
    SyntheticBandpassTimeCluster {
        field_id,
        time_seconds,
        scan_number,
        prior_gains: PRIOR_GAINS,
        bandpass_gains: [
            [[Complex32::new(1.0, 0.0); 2]; 2],
            [
                [Complex32::new(1.05, 0.10), Complex32::new(0.95, -0.05)],
                [Complex32::new(0.90, 0.02), Complex32::new(1.08, 0.03)],
            ],
            [
                [Complex32::new(0.92, -0.08), Complex32::new(1.03, 0.04)],
                [Complex32::new(1.10, -0.03), Complex32::new(0.97, 0.06)],
            ],
        ],
    }
}

#[test]
fn solve_bandpass_with_combine_scan_writes_one_solution_group_across_scans() {
    let dir = TempDir::new().expect("tempdir");
    let clusters = [combined_cluster(100., 1, 0), combined_cluster(200., 2, 0)];
    let ms_path = common::create_bandpass_solve_fixture_ms(dir.path(), &clusters);
    let prior = gain_prior(dir.path(), &["TARGET0"], 150., PRIOR_GAINS);
    let mut request = bandpass_request(dir.path().join("bandpass-combine-scan.bcal"), vec![prior]);
    request.combine.scans = true;
    let report = run_bandpass_solve(&ms_path, &request).expect("solve combined-scan bandpass");
    assert_eq!(report.solution_row_count, 3);
    apply_bandpass(&ms_path, &request, ApplyMode::CalOnly);
    common::assert_corrected_rows_are_unit_model(&ms_path);
}

#[test]
fn solve_bandpass_with_combine_field_writes_one_solution_group_across_fields() {
    let dir = TempDir::new().expect("tempdir");
    let clusters = [combined_cluster(100., 1, 0), combined_cluster(101., 1, 1)];
    let ms_path = common::create_bandpass_solve_fixture_ms(dir.path(), &clusters);
    let prior = gain_prior(dir.path(), &["TARGET0", "TARGET1"], 100.5, PRIOR_GAINS);
    let mut request = bandpass_request(dir.path().join("bandpass-combine-field.bcal"), vec![prior]);
    request.selection = MsSelection::new().field(&[0, 1]).spw(&[0]);
    request.combine.fields = true;
    let report = run_bandpass_solve(&ms_path, &request).expect("solve combined-field bandpass");
    assert_eq!(report.solution_row_count, 6);
    apply_bandpass(&ms_path, &request, ApplyMode::CalOnly);
    common::assert_corrected_rows_are_unit_model(&ms_path);
}

#[test]
fn solve_bandpass_with_solnorm_normalizes_per_receptor_average_amplitude() {
    let dir = TempDir::new().expect("tempdir");
    let bandpass_gains = [
        [[Complex32::new(1.0, 0.0); 2]; 2],
        [
            [Complex32::new(2.2, 0.3), Complex32::new(1.6, -0.4)],
            [Complex32::new(1.9, -0.2), Complex32::new(2.4, 0.5)],
        ],
        [
            [Complex32::new(1.8, -0.1), Complex32::new(2.3, 0.36)],
            [Complex32::new(2.1, 0.24), Complex32::new(1.76, -0.28)],
        ],
    ];
    let cluster = SyntheticBandpassTimeCluster {
        bandpass_gains,
        ..bandpass_cluster(100.0)
    };
    let prior = gain_prior(
        &dir.path().join("prior-solnorm.gcal"),
        &["TARGET0"],
        100.,
        cluster.prior_gains,
    );
    let ms_path = common::create_bandpass_solve_fixture_ms(dir.path(), &[cluster]);
    let mut request = bandpass_request(dir.path().join("bandpass-solnorm.bcal"), vec![prior]);
    request.normalize_average_amplitude = true;
    run_bandpass_solve(&ms_path, &request).expect("solve normalized bandpass");

    let table = Table::open(TableOptions::new(&request.output_table)).expect("open bandpass table");
    assert_eq!(table.row_count(), 3);
    let rows = table.row_accessor();
    let mut seen = [false; 3];
    let rms = |amps: [f32; 2]| ((amps[0] * amps[0] + amps[1] * amps[1]) / 2.0).sqrt();
    // A common complex normalization cancels in the phase difference between channels.
    let relative_phase = |[first, second]: [Complex32; 2]| {
        let product = second * first.conj();
        product / product.norm()
    };
    for row in 0..table.row_count() {
        let (ScalarValue::Int32(antenna), ArrayValue::Complex32(gains)) = (
            rows.scalar_cell(row, "ANTENNA1").unwrap(),
            rows.array_cell(row, "CPARAM").unwrap(),
        ) else {
            panic!("expected antenna and complex CPARAM at row {row}");
        };
        assert_eq!(gains.shape(), [2, 2]);
        seen[*antenna as usize] = true;
        for (receptor, channels) in bandpass_gains[*antenna as usize].iter().enumerate() {
            let injected = channels.map(|g| g.norm());
            let scale = rms(injected);
            let solved = [0, 1].map(|ch| gains[[receptor, ch]]);
            let amplitudes = solved.map(|g| g.norm());
            assert!(
                (relative_phase(solved) - relative_phase(*channels)).norm() <= 1.0e-4,
                "antenna {antenna}, receptor {receptor} lost the relative bandpass phase"
            );
            assert!(
                (rms(amplitudes) - 1.0).abs() <= 1.0e-4,
                "expected unit RMS: {amplitudes:?}"
            );
            for ch in 0..2 {
                assert!(
                    (amplitudes[ch] - injected[ch] / scale).abs() <= 1.0e-4,
                    "antenna {antenna}, receptor {receptor}, channel {ch}: {}",
                    amplitudes[ch]
                );
            }
        }
    }
    assert_eq!(seen, [true; 3]);
}

#[test]
fn solve_bpoly_bandpass_with_prior_gain_corrects_synthetic_ms_downstream() {
    let dir = TempDir::new().expect("tempdir");
    let cluster = bandpass_cluster(100.);
    let prior = gain_prior(
        &dir.path().join("prior-bpoly.gcal"),
        &["TARGET0"],
        100.,
        cluster.prior_gains,
    );
    let ms_path = common::create_bandpass_solve_fixture_ms(dir.path(), &[cluster]);
    let mut request = bandpass_request(dir.path().join("bandpass.bpoly"), vec![prior]);
    request.band_type = BandpassType::BPoly;
    let report = run_bandpass_solve(&ms_path, &request).expect("solve BPOLY bandpass");
    assert_eq!(report.table_subtype, "BPOLY");
    let summary = summarize_table(&request.output_table).expect("summarize BPOLY table");
    assert_eq!(summary.table_subtype, "BPOLY");
    apply_bandpass(&ms_path, &request, ApplyMode::CalFlag);
    assert_corrected_unity(&ms_path, 3);
}
