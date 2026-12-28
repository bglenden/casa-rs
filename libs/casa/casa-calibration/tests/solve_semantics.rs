// SPDX-License-Identifier: LGPL-3.0-or-later

//! CASA solve bookkeeping that the per-mode tests in `gain_solve.rs` and
//! `bandpass_solve.rs` do not pin: which solution intervals a solve keeps
//! (`Calibrater::genericGatherAndSolve` keeps an interval when its solve
//! succeeds, before the SNR threshold), the TIME and INTERVAL CASA writes
//! (`SolvableVisCal::keepNCT`), flex reference-antenna selection across an
//! interval that lacks the reference (`SolvableVisJones::applyRefAnt`), and
//! the exclusion of `FLAG_ROW` rows across gain types, modes, intervals and
//! prior tables (`VisEquation::divideCorrByModel`).

use crate::common;

use std::path::Path;

use crate::solve_support::{
    apply_cal_only, bandpass_cluster, bandpass_request, phase_gain_request, prior_row,
    run_bandpass_solve, run_gain_solve,
};
use casa_calibration::{
    apply::ApplyCalibrationTableSpec,
    solve::{GainSolveInterval, GainSolveMode, GainSolveRequest, GainType},
};
use casa_core::{ArrayValue, Complex32, ScalarValue, Value};
use casa_ms::MeasurementSet;
use casa_ms::selection::MsSelection;
use casa_tables::{Table, TableOptions};
use common::{
    synthetic_tables::SyntheticGainFixtureKind, synthetic_tables::SyntheticGainSolutionRow,
    synthetic_tables::SyntheticGainTimeCluster,
};
use ndarray::ArrayD;
use tempfile::TempDir;

/// MAIN rows per integration in the three-antenna fixtures, in the order
/// baselines 0-1, 0-2, 1-2.
const BASELINES: [(i32, i32); 3] = [(0, 1), (0, 2), (1, 2)];

/// A prior gain table pre-applied the way CASA's gaincal and bandpass tasks
/// pre-apply `gaintable`, with `calwt=True`.
fn calwt_prior(path: &Path, rows: &[SyntheticGainSolutionRow]) -> ApplyCalibrationTableSpec {
    let table = common::synthetic_tables::create_apply_gain_caltable(path, &["TARGET0"], rows);
    let mut spec = ApplyCalibrationTableSpec::new(table);
    spec.calwt = true;
    spec
}

fn unit_prior_rows(time_seconds: f64) -> Vec<SyntheticGainSolutionRow> {
    (0..3)
        .map(|antenna_id| prior_row(time_seconds, 0, antenna_id, [Complex32::new(1.0, 0.0); 2]))
        .collect()
}

/// One three-antenna fixture integration with the same per-antenna gain on
/// both polarizations.
fn cluster(time_seconds: f64, gains: [Complex32; 3]) -> SyntheticGainTimeCluster {
    SyntheticGainTimeCluster {
        time_seconds,
        scan_number: 1,
        gains: gains.map(|gain| [gain; 2]),
    }
}

/// One caltable row, as the assertions below need it.
#[derive(Debug)]
struct CalRow {
    time: f64,
    interval: f64,
    antenna: i32,
    refant: i32,
    gains: Vec<Complex32>,
    flags: Vec<bool>,
}

fn read_cal_rows(path: &Path, shape: [usize; 2]) -> Vec<CalRow> {
    let table = Table::open(TableOptions::new(path)).expect("open caltable");
    let rows = table.row_accessor();
    let scalar = |row, column| rows.scalar_cell(row, column).expect("caltable scalar cell");
    let array = |row, column| rows.array_cell(row, column).expect("caltable array cell");
    (0..table.row_count())
        .map(|row| {
            let (ScalarValue::Float64(time), ScalarValue::Float64(interval)) =
                (scalar(row, "TIME"), scalar(row, "INTERVAL"))
            else {
                panic!("TIME and INTERVAL are Float64");
            };
            let (ScalarValue::Int32(antenna), ScalarValue::Int32(refant)) =
                (scalar(row, "ANTENNA1"), scalar(row, "ANTENNA2"))
            else {
                panic!("ANTENNA1 and ANTENNA2 are Int32");
            };
            let (ArrayValue::Complex32(gains), ArrayValue::Bool(flags)) =
                (array(row, "CPARAM"), array(row, "FLAG"))
            else {
                panic!("CPARAM is Complex32 and FLAG is Bool");
            };
            assert_eq!(gains.shape(), shape, "CPARAM row {row}");
            assert_eq!(flags.shape(), shape, "FLAG row {row}");
            CalRow {
                time: *time,
                interval: *interval,
                antenna: *antenna,
                refant: *refant,
                gains: gains.iter().copied().collect(),
                flags: flags.iter().copied().collect(),
            }
        })
        .collect()
}

fn read_single_interval(path: &Path, shape: [usize; 2]) -> [CalRow; 3] {
    let mut rows: [CalRow; 3] = read_cal_rows(path, shape)
        .try_into()
        .expect("three antennas");
    rows.sort_by_key(|row| row.antenna);
    assert_eq!(rows.each_ref().map(|row| row.antenna), [0, 1, 2]);
    rows
}

fn solution_times(rows: &[CalRow]) -> Vec<f64> {
    let mut times = rows.iter().map(|row| row.time).collect::<Vec<_>>();
    times.dedup();
    times
}

/// Rewrite `column` on the MAIN rows `rows` of the MS at `ms_path`.
fn set_main_cells(ms_path: &Path, column: &str, rows: &[usize], value: impl Fn(usize) -> Value) {
    let mut ms = MeasurementSet::open(ms_path).expect("open measurement set");
    let table = ms.main_table_mut();
    for &row in rows {
        table
            .column_accessor_mut(column)
            .and_then(|mut accessor| accessor.set(row, value(row)))
            .expect("write MAIN cell");
    }
    table
        .prepare_patch()
        .expect("row-stable patch")
        .save_selected_rows(&[column], rows)
        .expect("save MAIN cells");
}

fn flag_cells(value: bool) -> Value {
    Value::Array(ArrayValue::Bool(ArrayD::from_elem(vec![2, 2], value)))
}

fn per_correlation(value: f32) -> Value {
    Value::Array(ArrayValue::Float32(ArrayD::from_elem(vec![2], value)))
}

/// MAIN rows of integration `integration` (0-based) whose baseline includes
/// `antenna`.
fn rows_with_antenna(integration: usize, antenna: i32) -> Vec<usize> {
    BASELINES
        .iter()
        .enumerate()
        .filter(|(_, (a1, a2))| *a1 == antenna || *a2 == antenna)
        .map(|(offset, _)| integration * BASELINES.len() + offset)
        .collect()
}

fn assert_close(actual: f64, expected: f64, what: &str) {
    assert!(
        (actual - expected).abs() <= 1.0e-6,
        "{what}: expected {expected}, got {actual}"
    );
}

fn assert_gain_close(actual: Complex32, expected: Complex32, what: &str) {
    assert!(
        (actual - expected).norm() <= 1.0e-4,
        "{what}: expected {expected}, got {actual}"
    );
}

// ---------------------------------------------------------------------------
// Which intervals a solve keeps (#903)

#[test]
fn an_interval_with_no_unflagged_data_is_omitted_rather_than_given_a_unit_refant() {
    let dir = TempDir::new().expect("tempdir");
    let ms_path = common::create_gain_solve_fixture_ms(dir.path(), SyntheticGainFixtureKind::G);
    set_main_cells(&ms_path, "FLAG", &[3, 4, 5], |_| flag_cells(true));
    let caltable = dir.path().join("omitted.gcal");

    let report = run_gain_solve(
        &ms_path,
        &GainSolveRequest {
            solve_interval: GainSolveInterval::Integration,
            ..phase_gain_request(caltable.clone())
        },
    )
    .expect("solve the two integrations that have data");

    assert_eq!(report.solution_row_count, 6);
    let rows = read_cal_rows(&caltable, [2, 1]);
    assert_eq!(solution_times(&rows), vec![100.0, 102.0]);
    assert!(rows.iter().all(|row| row.flags.iter().all(|flag| !flag)));
}

#[test]
fn an_interval_whose_antennas_cascade_below_minblperant_is_omitted() {
    // At t=101 baseline 1-2 is flagged: antennas 1 and 2 keep one baseline
    // each, fall below minblperant=2 and are removed, which leaves antenna 0
    // with none. CASA's verifyConstraints then fails the whole interval. The
    // other integrations sit exactly on the boundary (two baselines each).
    let dir = TempDir::new().expect("tempdir");
    let ms_path = common::create_gain_solve_fixture_ms(dir.path(), SyntheticGainFixtureKind::G);
    set_main_cells(&ms_path, "FLAG", &[5], |_| flag_cells(true));
    let caltable = dir.path().join("minblperant.gcal");
    let mut request = GainSolveRequest {
        solve_interval: GainSolveInterval::Integration,
        ..phase_gain_request(caltable.clone())
    };
    request.min_baselines_per_antenna = 2;

    let report = run_gain_solve(&ms_path, &request).expect("solve the boundary integrations");

    assert_eq!(report.solution_row_count, 6);
    let rows = read_cal_rows(&caltable, [2, 1]);
    assert_eq!(solution_times(&rows), vec![100.0, 102.0]);
    assert!(rows.iter().all(|row| row.flags.iter().all(|flag| !flag)));
}

#[test]
fn an_antenna_whose_prior_solution_is_flagged_is_flagged_inside_a_kept_interval() {
    // CASA flags the data of an antenna whose pre-applied solution is
    // flagged; the interval still solves from the other baselines and keeps
    // a flagged slot for that antenna.
    let dir = TempDir::new().expect("tempdir");
    let ms_path = common::create_gain_solve_fixture_ms(dir.path(), SyntheticGainFixtureKind::G);
    let mut prior_rows = unit_prior_rows(100.0);
    prior_rows[2].flags = vec![true, true];
    let prior = calwt_prior(&dir.path().join("prior.gcal"), &prior_rows);
    let caltable = dir.path().join("partial.gcal");
    let mut request = phase_gain_request(caltable.clone());
    request.prior_calibration_tables = vec![prior.clone()];

    let report = run_gain_solve(&ms_path, &request).expect("solve without antenna 2");

    assert_eq!(report.solution_row_count, 3);
    for row in read_single_interval(&caltable, [2, 1]) {
        assert_eq!(row.flags, [row.antenna == 2; 2], "antenna {}", row.antenna);
    }
    apply_cal_only(
        &ms_path,
        vec![prior, ApplyCalibrationTableSpec::new(&caltable)],
    );
    let antenna2_rows = (0..3)
        .flat_map(|integration| rows_with_antenna(integration, 2))
        .collect::<Vec<_>>();
    common::assert_corrected_rows_are_unit_model_except(&ms_path, &antenna2_rows);
}

#[test]
fn solutions_flagged_by_minsnr_keep_their_interval() {
    // A solve that succeeds and is then flagged by the SNR threshold is
    // still written: CASA marks the interval good before applying minsnr.
    let dir = TempDir::new().expect("tempdir");
    let ms_path = common::create_gain_solve_fixture_ms(dir.path(), SyntheticGainFixtureKind::G);
    // A small unflagged phase error gives the fit a finite SNR.
    let ArrayValue::Complex32(data) = MeasurementSet::open(&ms_path)
        .expect("open measurement set")
        .main_table()
        .cell_accessor(0, "DATA")
        .and_then(|cell| cell.array())
        .expect("DATA cell")
        .clone()
    else {
        panic!("expected complex DATA");
    };
    let rotated = data.mapv(|value| value * Complex32::from_polar(1.0, 0.05));
    set_main_cells(&ms_path, "DATA", &[0], |_| {
        Value::Array(ArrayValue::Complex32(rotated.clone()))
    });
    let caltable = dir.path().join("minsnr.gcal");
    let mut request = phase_gain_request(caltable.clone());
    request.min_snr = 1.0e9;

    let report = run_gain_solve(&ms_path, &request).expect("solve and flag by SNR");

    assert_eq!(report.solution_row_count, 3);
    for row in read_single_interval(&caltable, [2, 1]) {
        assert_eq!(row.flags, [true; 2], "antenna {}", row.antenna);
    }
}

#[test]
fn bandpass_preserves_the_position_of_an_unsolved_channel() {
    let dir = TempDir::new().expect("tempdir");
    let mut cluster = bandpass_cluster(100.0);
    cluster.prior_gains = [[Complex32::new(1.0, 0.0); 2]; 3];
    let injected = cluster.bandpass_gains;
    let ms_path = common::create_bandpass_solve_fixture_ms(dir.path(), &[cluster]);

    for flagged in 0..2 {
        set_main_cells(&ms_path, "FLAG", &[0, 1, 2], |_| {
            Value::Array(ArrayValue::Bool(ArrayD::from_shape_fn(
                vec![2, 2],
                |index| index[1] == flagged,
            )))
        });
        let caltable = dir.path().join(format!("flag-{flagged}.bcal"));
        let report = run_bandpass_solve(&ms_path, &bandpass_request(caltable.clone(), Vec::new()))
            .expect("solve remaining bandpass channel");
        assert_eq!(report.solution_row_count, 3);
        assert_eq!(report.channel_count, 2);

        let valid = 1 - flagged;
        for (antenna, row) in read_single_interval(&caltable, [2, 2])
            .into_iter()
            .enumerate()
        {
            // read_cal_rows flattens [receptor, channel] in logical order.
            for (receptor, channels) in injected[antenna].iter().enumerate() {
                let offset = 2 * receptor;
                assert!(row.flags[offset + flagged]);
                assert!(!row.flags[offset + valid]);
                assert_gain_close(
                    row.gains[offset + valid],
                    channels[valid],
                    "unflagged bandpass gain",
                );
            }
        }
    }
}

#[test]
fn bandpass_with_no_unflagged_data_writes_no_table() {
    let dir = TempDir::new().expect("tempdir");
    let clusters =
        [100.0, 101.0].map(
            |time_seconds| common::synthetic_tables::SyntheticBandpassTimeCluster {
                field_id: 0,
                time_seconds,
                scan_number: 1,
                prior_gains: [[Complex32::new(1.0, 0.0); 2]; 3],
                bandpass_gains: [[[Complex32::new(1.0, 0.0); 2]; 2]; 3],
            },
        );
    let ms_path = common::create_bandpass_solve_fixture_ms(dir.path(), &clusters);
    set_main_cells(&ms_path, "FLAG", &[0, 1, 2, 3, 4, 5], |_| flag_cells(true));
    let caltable = dir.path().join("empty.bcal");

    let result = run_bandpass_solve(&ms_path, &bandpass_request(caltable.clone(), Vec::new()));

    assert_eq!(
        result.expect("CASA no-solution report").solution_row_count,
        0
    );
    assert!(!caltable.exists());
}

// ---------------------------------------------------------------------------
// Solution weights, TIME and INTERVAL (#904)

#[test]
fn channel_average_prefers_sigma_spectrum_over_a_conflicting_weight_spectrum() {
    let dir = TempDir::new().expect("tempdir");
    let ms_path = common::create_gain_solve_weight_spectrum_fixture_ms(dir.path());
    // SIGMA_SPECTRUM selects channel 0. WEIGHT_SPECTRUM now selects only its negation.
    set_main_cells(
        &ms_path,
        "WEIGHT_SPECTRUM",
        &[0, 1, 2, 3, 4, 5, 6, 7, 8],
        |_| {
            Value::Array(ArrayValue::Float32(ArrayD::from_shape_fn(
                vec![2, 2],
                |index| index[1] as f32,
            )))
        },
    );
    let request = phase_gain_request(dir.path().join("conflicting-spectra.gcal"));
    run_gain_solve(&ms_path, &request).expect("solve G");
    let injected = common::gains_for_fixture_kind(SyntheticGainFixtureKind::G);
    for row in read_single_interval(&request.output_table, [2, 1]) {
        assert_eq!(row.flags, [false; 2]);
        for (gain, expected) in row.gains.into_iter().zip(injected[row.antenna as usize]) {
            assert_gain_close(gain, expected, "channel 0 phase");
        }
    }
}

#[test]
fn solution_time_is_the_sigma_weighted_centroid_and_interval_is_zero() {
    // CASA resets the solve weights from SIGMA (resetWeightsUsingSigma), so
    // WEIGHT is ignored: t=102 carries weight 4 and t=100's WEIGHT of 100
    // has no effect. TIME = (100 + 101 + 4*102) / 6.
    let dir = TempDir::new().expect("tempdir");
    let ms_path = common::create_gain_solve_fixture_ms(dir.path(), SyntheticGainFixtureKind::G);
    set_main_cells(&ms_path, "SIGMA", &[6, 7, 8], |_| per_correlation(0.5));
    set_main_cells(&ms_path, "WEIGHT", &[0, 1, 2], |_| per_correlation(100.0));
    let caltable = dir.path().join("centroid.gcal");

    run_gain_solve(&ms_path, &phase_gain_request(caltable.clone())).expect("solve G");

    for row in read_single_interval(&caltable, [2, 1]) {
        assert_close(row.time, 101.5, "TIME");
        assert_close(row.interval, 0.0, "INTERVAL");
    }
}

#[test]
fn phase_only_solution_time_weights_each_baseline_by_its_squared_amplitude() {
    // Baseline 0-1 is flagged at t=102, so its time centroid is 100.5 while
    // the other two baselines' is 101, each per-correlation weight being the
    // unflagged sample count (4, 6, 6). Amplitude-phase solves weight the
    // baseline centroids by those weights alone. Phase-only solves first
    // multiply each weight by |V|^2 (SolveDataBuffer::enforceAPonData),
    // which with antenna amplitudes 1, 2 and 0.5 is 4, 0.25 and 1. A 0.1 rad
    // closure-phase error on baseline 1-2 gives chi-square a floor, as noise
    // would; without one CASA's convergence test (|dchi2| < 0.1 chi2 in
    // VisCalSolver2::converged) can fail on noise-free data that converge
    // linearly.
    let gains = [
        Complex32::new(1.0, 0.0),
        Complex32::from_polar(2.0, 0.3),
        Complex32::from_polar(0.5, -0.2),
    ];
    let amplitude_phase_time = (4.0 * 100.5 + 6.0 * 101.0 + 6.0 * 101.0) / 16.0;
    let phase_time = (16.0 * 100.5 + 1.5 * 101.0 + 6.0 * 101.0) / 23.5;
    for (gain_type, solve_mode, expected) in [
        (
            GainType::G,
            GainSolveMode::AmplitudePhase,
            amplitude_phase_time,
        ),
        (GainType::G, GainSolveMode::Phase, phase_time),
        (GainType::T, GainSolveMode::Phase, phase_time),
    ] {
        let dir = TempDir::new().expect("tempdir");
        let clusters = [100.0, 101.0, 102.0].map(|time| cluster(time, gains));
        let ms_path = common::create_gain_solve_fixture_ms_from_clusters(dir.path(), &clusters);
        set_main_cells(&ms_path, "FLAG", &[6], |_| flag_cells(true));
        set_main_cells(&ms_path, "DATA", &[2, 5, 8], |_| {
            Value::Array(ArrayValue::Complex32(ArrayD::from_elem(
                vec![2, 2],
                gains[1] * gains[2].conj() * Complex32::from_polar(1.0, 0.1),
            )))
        });
        let caltable = dir.path().join("weighted.gcal");

        run_gain_solve(
            &ms_path,
            &GainSolveRequest {
                gain_type,
                solve_mode,
                ..phase_gain_request(caltable.clone())
            },
        )
        .unwrap_or_else(|error| panic!("{gain_type:?} {solve_mode:?}: {error}"));

        let receptors = if gain_type == GainType::G { 2 } else { 1 };
        for row in read_single_interval(&caltable, [receptors, 1]) {
            assert_close(
                row.time,
                expected,
                &format!("{gain_type:?} {solve_mode:?} TIME"),
            );
        }
    }
}

#[test]
fn prior_solve_weights_follow_the_measurement_equation_order() {
    // Same-type G priors corrupt the model (CASA VisEquation::collapse2,
    // corrected in #2152). Dividing by that model scales the solve weights
    // by |2*2|^2 = 16 at t=102, independently of calwt. A G prior precedes
    // a T solve and corrects DATA instead: only calwt then scales weights.
    let base = [
        Complex32::new(1.0, 0.0),
        Complex32::from_polar(1.0, 0.3),
        Complex32::from_polar(1.0, -0.2),
    ];
    for (gain_type, calwt) in [
        (GainType::G, true),
        (GainType::G, false),
        (GainType::T, true),
        (GainType::T, false),
    ] {
        let expected = if gain_type == GainType::G || calwt {
            (100.0 + 101.0 + 16.0 * 102.0) / 18.0
        } else {
            101.0
        };
        let dir = TempDir::new().expect("tempdir");
        let scales = [(100.0, 1.0), (101.0, 1.0), (102.0, 2.0)];
        let clusters = scales.map(|(time, scale)| cluster(time, base.map(|gain| gain * scale)));
        let ms_path = common::create_gain_solve_fixture_ms_from_clusters(dir.path(), &clusters);
        let prior_rows = scales
            .into_iter()
            .flat_map(|(time, scale)| {
                (0..3).map(move |antenna| {
                    prior_row(time, 0, antenna, [Complex32::new(scale, 0.0); 2])
                })
            })
            .collect::<Vec<_>>();
        let mut prior = calwt_prior(&dir.path().join("prior.gcal"), &prior_rows);
        prior.calwt = calwt;
        let caltable = dir.path().join("calwt.gcal");
        let mut request = GainSolveRequest {
            gain_type,
            solve_mode: GainSolveMode::AmplitudePhase,
            ..phase_gain_request(caltable.clone())
        };
        request.prior_calibration_tables = vec![prior];

        run_gain_solve(&ms_path, &request).expect("solve G through the prior");

        let receptors = if gain_type == GainType::G { 2 } else { 1 };
        for row in read_single_interval(&caltable, [receptors, 1]) {
            assert_close(
                row.time,
                expected,
                &format!("{gain_type:?} calwt={calwt} TIME"),
            );
            assert!(!row.flags.iter().any(|flag| *flag));
            for gain in row.gains {
                assert_gain_close(gain, base[row.antenna as usize], "solved gain");
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Flex reference antenna

#[test]
fn an_interval_without_the_refant_is_referred_through_the_nearest_antenna() {
    // Antenna 0 (the refant) has no data at t=101. CASA refers that
    // interval through the antenna nearest the refant that is good in both
    // it and the previous interval -- antenna 2 here, placed next to
    // antenna 0 -- and keeps that antenna for t=102, because antenna 0 was
    // not good at t=101. Phases stay continuous and no later interval is
    // flagged.
    let dir = TempDir::new().expect("tempdir");
    let ms_path = common::create_gain_solve_fixture_ms(dir.path(), SyntheticGainFixtureKind::G);
    {
        let antenna_path = ms_path.join("ANTENNA");
        let mut antenna = Table::open(TableOptions::new(&antenna_path)).expect("open ANTENNA");
        antenna
            .cell_accessor_mut(2, "POSITION")
            .and_then(|mut cell| {
                cell.set(Value::Array(ArrayValue::Float64(
                    ArrayD::from_shape_vec(vec![3], vec![0.1, 1.0, 0.0]).expect("position"),
                )))
            })
            .expect("move antenna 2 next to antenna 0");
        antenna
            .save(TableOptions::new(&antenna_path))
            .expect("save ANTENNA");
    }
    set_main_cells(&ms_path, "FLAG", &rows_with_antenna(1, 0), |_| {
        flag_cells(true)
    });
    let caltable = dir.path().join("flex.gcal");

    run_gain_solve(
        &ms_path,
        &GainSolveRequest {
            solve_interval: GainSolveInterval::Integration,
            ..phase_gain_request(caltable.clone())
        },
    )
    .expect("solve G per integration");

    let injected = common::gains_for_fixture_kind(SyntheticGainFixtureKind::G);
    let rows = read_cal_rows(&caltable, [2, 1]);
    assert_eq!(rows.len(), 9);
    for (time, refant) in [(100.0, 0), (101.0, 2), (102.0, 2)] {
        for (antenna, expected) in injected.iter().enumerate() {
            let row = rows
                .iter()
                .find(|row| row.time == time && row.antenna == antenna as i32)
                .unwrap_or_else(|| panic!("missing t={time} antenna {antenna}"));
            let absent = time == 101.0 && antenna == 0;
            assert_eq!(row.refant, refant, "t={time} antenna {antenna} refant");
            assert_eq!(row.flags, [absent; 2], "t={time} antenna {antenna} flags");
            if !absent {
                for (receptor, &gain) in expected.iter().enumerate() {
                    assert_gain_close(
                        row.gains[receptor],
                        gain,
                        &format!("t={time} antenna {antenna} receptor {receptor}"),
                    );
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// FLAG_ROW exclusion across gain types, modes, intervals and priors (#900)

/// Solve around an outlier on MAIN row 0 (baseline 0-1 at t=100) flagged
/// only by `FLAG_ROW`, optionally through a unit `calwt` prior table so the
/// solve reads its flags from the pre-applied rows, and check that every
/// other row corrects to the unit model. CASA flags every sample of a
/// `FLAG_ROW` row before solving (`VisEquation::divideCorrByModel`);
/// accumulated, the outlier would move the solutions by about 17 degrees.
fn assert_flag_row_outlier_is_excluded(
    kind: SyntheticGainFixtureKind,
    gain_type: GainType,
    solve_mode: GainSolveMode,
    solve_interval: GainSolveInterval,
    with_prior_table: bool,
) {
    let dir = TempDir::new().expect("tempdir");
    let ms_path = common::create_gain_solve_fixture_ms(dir.path(), kind);
    common::make_row_flag_only_outlier(&ms_path, 0, Complex32::from_polar(3.0, 0.6));
    let prior_tables = if with_prior_table {
        vec![calwt_prior(
            &dir.path().join("prior.gcal"),
            &unit_prior_rows(100.0),
        )]
    } else {
        Vec::new()
    };
    let caltable = dir.path().join("row-flagged.gcal");
    let mut request = GainSolveRequest {
        gain_type,
        solve_mode,
        solve_interval,
        ..phase_gain_request(caltable.clone())
    };
    request.prior_calibration_tables = prior_tables.clone();

    let report = run_gain_solve(&ms_path, &request).expect("solve around a FLAG_ROW outlier");

    let intervals = match solve_interval {
        GainSolveInterval::Integration => 3,
        _ => 1,
    };
    assert_eq!(report.solution_row_count, 3 * intervals);
    let mut calibration_tables = prior_tables;
    calibration_tables.push(ApplyCalibrationTableSpec::new(&caltable));
    apply_cal_only(&ms_path, calibration_tables);
    common::assert_corrected_rows_are_unit_model_except(&ms_path, &[0]);
}

#[test]
fn flag_row_outlier_is_excluded_from_g_phase() {
    use GainSolveInterval::{Infinite, Integration};
    for (interval, prior) in [(Infinite, false), (Infinite, true), (Integration, false)] {
        assert_flag_row_outlier_is_excluded(
            SyntheticGainFixtureKind::G,
            GainType::G,
            GainSolveMode::Phase,
            interval,
            prior,
        );
    }
}

#[test]
fn flag_row_outlier_is_excluded_from_g_amplitude_phase() {
    for prior in [false, true] {
        assert_flag_row_outlier_is_excluded(
            SyntheticGainFixtureKind::GAmplitudePhase,
            GainType::G,
            GainSolveMode::AmplitudePhase,
            GainSolveInterval::Infinite,
            prior,
        );
    }
}

#[test]
fn flag_row_outlier_is_excluded_from_t() {
    use GainSolveInterval::{Infinite, Integration};
    for (kind, mode, interval, prior) in [
        (
            SyntheticGainFixtureKind::T,
            GainSolveMode::Phase,
            Infinite,
            false,
        ),
        (
            SyntheticGainFixtureKind::T,
            GainSolveMode::Phase,
            Integration,
            true,
        ),
        (
            SyntheticGainFixtureKind::TAmplitudePhase,
            GainSolveMode::AmplitudePhase,
            Infinite,
            true,
        ),
    ] {
        assert_flag_row_outlier_is_excluded(kind, GainType::T, mode, interval, prior);
    }
}

#[test]
fn flag_row_outlier_is_excluded_from_bandpass_with_a_prior_table() {
    // Also pins B's TIME: row 0 leaves baseline 0-1 one sample at t=101
    // while the other baselines keep two centred on 100.5, so the weighted
    // centroid is (101 + 2*100.5 + 2*100.5) / 5 rather than a midpoint.
    let dir = TempDir::new().expect("tempdir");
    let prior_gains = [
        Complex32::new(1.0, 0.0),
        Complex32::from_polar(1.0, 0.3),
        Complex32::from_polar(1.0, -0.4),
    ];
    let clusters =
        [100.0, 101.0].map(
            |time| common::synthetic_tables::SyntheticBandpassTimeCluster {
                prior_gains: prior_gains.map(|gain| [gain; 2]),
                ..bandpass_cluster(time)
            },
        );
    let ms_path = common::create_bandpass_solve_fixture_ms(dir.path(), &clusters);
    common::make_row_flag_only_outlier(&ms_path, 0, Complex32::from_polar(3.0, 0.6));
    let prior_rows = (0..3)
        .map(|antenna| prior_row(100.0, 0, antenna, [prior_gains[antenna as usize]; 2]))
        .collect::<Vec<_>>();
    let prior = calwt_prior(&dir.path().join("prior.gcal"), &prior_rows);
    let caltable = dir.path().join("row-flagged.bcal");

    let report = run_bandpass_solve(
        &ms_path,
        &bandpass_request(caltable.clone(), vec![prior.clone()]),
    )
    .expect("solve bandpass around a FLAG_ROW outlier");

    assert_eq!(report.solution_row_count, 3);
    for row in read_single_interval(&caltable, [2, 2]) {
        assert_close(row.time, (101.0 + 4.0 * 100.5) / 5.0, "B TIME");
        assert_close(row.interval, 0.0, "B INTERVAL");
    }
    apply_cal_only(
        &ms_path,
        vec![prior, ApplyCalibrationTableSpec::new(&caltable)],
    );
    common::assert_corrected_rows_are_unit_model_except(&ms_path, &[0]);
}

fn set_linear_polarization(ms_path: &Path) {
    use ndarray::{IxDyn, ShapeBuilder};

    let pol_path = ms_path.join("POLARIZATION");
    let mut pol = Table::open(TableOptions::new(&pol_path)).expect("open POLARIZATION");
    pol.cell_accessor_mut(0, "NUM_CORR")
        .and_then(|mut cell| cell.set(Value::Scalar(ScalarValue::Int32(4))))
        .expect("set NUM_CORR");
    pol.cell_accessor_mut(0, "CORR_TYPE")
        .and_then(|mut cell| {
            cell.set(Value::Array(ArrayValue::Int32(
                ArrayD::from_shape_vec(vec![4], vec![9, 10, 11, 12]).unwrap(),
            )))
        })
        .expect("set CORR_TYPE");
    pol.cell_accessor_mut(0, "CORR_PRODUCT")
        .and_then(|mut cell| {
            cell.set(Value::Array(ArrayValue::Int32(
                ArrayD::from_shape_vec(IxDyn(&[2, 4]).f(), vec![0, 0, 0, 1, 1, 0, 1, 1]).unwrap(),
            )))
        })
        .expect("set CORR_PRODUCT");
    pol.save(TableOptions::new(&pol_path))
        .expect("save POLARIZATION");
}

#[test]
fn accor_uses_cross_hands_for_antenna_times_but_only_parallel_hands_for_gains() {
    use casa_calibration::solve::{
        CalibrationDataset, CalibrationSolveRequest, GainSolveModelSource, RefAntSelector,
        solve_calibration,
    };

    let dir = TempDir::new().unwrap();
    let clusters = [100., 114.].map(|time| cluster(time, [Complex32::ONE; 3]));
    let ms_path = common::create_gain_solve_fixture_ms_from_clusters(dir.path(), &clusters);
    set_linear_polarization(&ms_path);

    let mut main = Table::open(TableOptions::new(&ms_path)).unwrap();
    for row in 0..main.row_count() {
        let antenna = (row % 3) as i32;
        let mut set = |column: &str, value| {
            main.cell_accessor_mut(row, column)
                .unwrap()
                .set(value)
                .unwrap()
        };
        for column in ["ANTENNA1", "ANTENNA2"] {
            set(column, Value::Scalar(ScalarValue::Int32(antenna)));
        }
        let power = if row < 3 {
            [4., 78., 78., 9.]
        } else {
            [14., 78., 78., 23.]
        };
        let data = ArrayD::from_shape_fn(vec![4, 2], |i| Complex32::new(power[i[0]], 0.));
        set("DATA", Value::Array(ArrayValue::Complex32(data)));
        set(
            "FLAG",
            Value::Array(ArrayValue::Bool(ArrayD::from_elem(vec![4, 2], false))),
        );
        let sigma = if row == 0 {
            [1., 0.5, 0.5, 1.]
        } else {
            [1.; 4]
        };
        for (column, values) in [("SIGMA", sigma), ("WEIGHT", sigma.map(|s| 1. / (s * s)))] {
            set(
                column,
                Value::Array(ArrayValue::Float32(
                    ArrayD::from_shape_vec(vec![4], values.to_vec()).unwrap(),
                )),
            );
        }
    }
    main.save(TableOptions::new(&ms_path)).unwrap();

    let output = dir.path().join("accor.cal");
    let request = GainSolveRequest {
        model_source: GainSolveModelSource::FromMeasurementSet,
        solve_mode: GainSolveMode::Amplitude,
        refant: RefAntSelector::Unspecified,
        ..phase_gain_request(output.clone())
    };
    solve_calibration(
        CalibrationDataset::path(&ms_path),
        CalibrationSolveRequest::Accor(request),
    )
    .unwrap();

    // The first antenna's row weights are 10 and 4, giving t=104 s.
    // Each antenna carries equal parallel-hand weight in the final mean.
    for row in read_single_interval(&output, [2, 1]) {
        assert_close(row.time, (104. + 107. + 107.) / 3., "ACCOR time");
        assert_eq!(row.flags, [false, false]);
        assert_eq!(row.gains, [Complex32::new(3., 0.), Complex32::new(4., 0.)]);
    }
}

#[test]
fn linear_feed_parang_propagates_prior_flags_in_viscal_order() {
    use casa_core::{ArrayValue, Complex32, ScalarValue, Value};
    use casa_tables::{Table, TableOptions};
    use ndarray::{ArrayD, IxDyn, ShapeBuilder};

    let dir = TempDir::new().expect("tempdir");
    let ms_path = common::create_gain_solve_fixture_ms(dir.path(), SyntheticGainFixtureKind::G);
    let time_seconds = 59000.5 * 86400.0;

    // Convert ANTENNA positions, POLARIZATION, and MAIN visibilities to realistic ITRF + 4-pol linear feeds.
    {
        let antenna_path = ms_path.join("ANTENNA");
        let mut antenna = Table::open(TableOptions::new(&antenna_path)).expect("open ANTENNA");
        for ant in 0..antenna.row_count() {
            antenna
                .cell_accessor_mut(ant, "POSITION")
                .and_then(|mut cell| {
                    cell.set(Value::Array(ArrayValue::Float64(
                        ArrayD::from_shape_vec(
                            vec![3],
                            vec![
                                -1_601_185.4 + 100.0 * (ant as f64),
                                -5_041_977.5,
                                3_554_875.9,
                            ],
                        )
                        .unwrap(),
                    )))
                })
                .expect("set ANTENNA POSITION");
        }
        antenna
            .save(TableOptions::new(&antenna_path))
            .expect("save ANTENNA");

        set_linear_polarization(&ms_path);

        let mut main = Table::open(TableOptions::new(&ms_path)).expect("open MAIN");
        let stokes_i = Complex32::new(1.0, 0.0);
        let zero = Complex32::new(0.0, 0.0);
        let data = ArrayD::from_shape_vec(
            IxDyn(&[4, 2]).f(),
            vec![
                stokes_i, zero, zero, stokes_i, stokes_i, zero, zero, stokes_i,
            ],
        )
        .unwrap();
        let flags = ArrayD::from_shape_vec(IxDyn(&[4, 2]).f(), vec![false; 8]).unwrap();
        let unit4 = ArrayD::from_shape_vec(vec![4], vec![1.0_f32; 4]).unwrap();
        for row in 0..main.row_count() {
            main.cell_accessor_mut(row, "TIME")
                .and_then(|mut cell| cell.set(Value::Scalar(ScalarValue::Float64(time_seconds))))
                .expect("set TIME");
            main.cell_accessor_mut(row, "TIME_CENTROID")
                .and_then(|mut cell| cell.set(Value::Scalar(ScalarValue::Float64(time_seconds))))
                .expect("set TIME_CENTROID");
            main.cell_accessor_mut(row, "DATA")
                .and_then(|mut cell| cell.set(Value::Array(ArrayValue::Complex32(data.clone()))))
                .expect("set DATA");
            main.cell_accessor_mut(row, "FLAG")
                .and_then(|mut cell| cell.set(Value::Array(ArrayValue::Bool(flags.clone()))))
                .expect("set FLAG");
            main.cell_accessor_mut(row, "WEIGHT")
                .and_then(|mut cell| cell.set(Value::Array(ArrayValue::Float32(unit4.clone()))))
                .expect("set WEIGHT");
            main.cell_accessor_mut(row, "SIGMA")
                .and_then(|mut cell| cell.set(Value::Array(ArrayValue::Float32(unit4.clone()))))
                .expect("set SIGMA");
        }
        main.save(TableOptions::new(&ms_path)).expect("save MAIN");
    }

    // Prior K table flags only correlation 1 on antenna 2; antenna 0 & 1 remain unflagged.
    let prior_k = common::synthetic_tables::create_apply_delay_caltable(
        &dir.path().join("prior.kcal"),
        &["GAIN_CAL"],
        &[
            common::synthetic_tables::SyntheticDelaySolutionRow {
                time_seconds,
                field_id: 0,
                spectral_window_id: 0,
                antenna_id: 0,
                delays_ns: vec![0.0, 0.0],
                flags: vec![false, false],
            },
            common::synthetic_tables::SyntheticDelaySolutionRow {
                time_seconds,
                field_id: 0,
                spectral_window_id: 0,
                antenna_id: 1,
                delays_ns: vec![0.0, 0.0],
                flags: vec![false, false],
            },
            common::synthetic_tables::SyntheticDelaySolutionRow {
                time_seconds,
                field_id: 0,
                spectral_window_id: 0,
                antenna_id: 2,
                delays_ns: vec![0.0, 0.0],
                flags: vec![false, true],
            },
        ],
    );

    let solve_with_parang = |parang: bool, name: &str| {
        let out = dir.path().join(name);
        let mut request = GainSolveRequest {
            solve_mode: GainSolveMode::AmplitudePhase,
            ..phase_gain_request(out.clone())
        };
        request.prior_calibration_tables = vec![ApplyCalibrationTableSpec::new(&prior_k)];
        request.parang = parang;
        run_gain_solve(&ms_path, &request).expect("solve G");
        read_single_interval(&out, [2, 1])
    };
    let without_parang = solve_with_parang(false, "no_parang.gcal");
    let with_parang = solve_with_parang(true, "with_parang.gcal");
    assert_eq!(without_parang[2].flags, [false, true]);
    assert_eq!(with_parang[2].flags, [true, true]);
}

#[test]
fn parallel_streaming_priors_separate_data_and_model_caches() {
    // When a solve has both a preceding data prior (K at table_index 0) and a
    // same-order model prior (G at table_index 0), the parallel batch worker
    // must keep separate RowGeometryCaches so lookup keys at table_index 0 do
    // not collide across the two ApplyChains.
    let base = [
        Complex32::new(1.0, 0.0),
        Complex32::from_polar(1.2, 0.25),
        Complex32::from_polar(0.85, -0.15),
    ];
    let g_prior = [
        Complex32::new(1.0, 0.0),
        Complex32::from_polar(1.0, 0.7),
        Complex32::from_polar(1.0, -0.5),
    ];
    let combined = [
        base[0] * g_prior[0],
        base[1] * g_prior[1],
        base[2] * g_prior[2],
    ];
    let dir = TempDir::new().expect("tempdir");
    // 24 clusters * 3 baselines = 72 rows (>= 64 triggers parallel streaming).
    let clusters: Vec<_> = (0..24)
        .map(|i| cluster(100.0 + i as f64, combined))
        .collect();
    let ms_path = common::create_gain_solve_fixture_ms_from_clusters(dir.path(), &clusters);

    let k_rows: Vec<_> = (0..3)
        .map(
            |antenna_id| common::synthetic_tables::SyntheticDelaySolutionRow {
                time_seconds: 100.0,
                field_id: 0,
                spectral_window_id: 0,
                antenna_id,
                delays_ns: vec![0.0, 0.0],
                flags: vec![false, false],
            },
        )
        .collect();
    let prior_k = common::synthetic_tables::create_apply_delay_caltable(
        &dir.path().join("prior.kcal"),
        &["GAIN_CAL"],
        &k_rows,
    );
    let g_rows: Vec<_> = (0..3)
        .map(|antenna| prior_row(100.0, 0, antenna, [g_prior[antenna as usize]; 2]))
        .collect();
    let prior_g = calwt_prior(&dir.path().join("prior.gcal"), &g_rows);

    let caltable = dir.path().join("solved.gcal");
    let mut request = GainSolveRequest {
        solve_mode: GainSolveMode::AmplitudePhase,
        ..phase_gain_request(caltable.clone())
    };
    request.prior_calibration_tables = vec![ApplyCalibrationTableSpec::new(&prior_k), prior_g];

    run_gain_solve(&ms_path, &request).expect("solve G with K data prior + G model prior");

    for row in read_single_interval(&caltable, [2, 1]) {
        assert_eq!(row.flags, [false; 2]);
        for gain in row.gains {
            assert_gain_close(gain, base[row.antenna as usize], "solved gain");
        }
    }
}

#[test]
fn channel_selected_solve_prior_with_calwt_uses_unit_weight_factors() {
    // Regression test for VLA 3C391 G1 (introduced in 8fcc704fed): streaming
    // SolvePriorApply sets weight_factors_only=true and passes
    // original_weight=None, so a channel subset selection (channels.rs) must
    // scatter into a unit-weight base instead of failing with
    // UnsupportedParameterShape for WEIGHT.
    let base = [
        Complex32::new(1.0, 0.0),
        Complex32::from_polar(1.0, 0.3),
        Complex32::from_polar(1.0, -0.2),
    ];
    let expected_time = (100.0 + 101.0 + 16.0 * 102.0) / 18.0;
    let dir = TempDir::new().expect("tempdir");
    let clusters = [(100.0, 1.0), (101.0, 1.0), (102.0, 2.0)]
        .map(|(time, scale)| cluster(time, base.map(|gain| gain * scale)));
    let ms_path = common::create_gain_solve_fixture_ms_from_clusters(dir.path(), &clusters);
    let prior_rows = [(100.0, 1.0), (101.0, 1.0), (102.0, 2.0)]
        .into_iter()
        .flat_map(|(time, scale)| {
            (0..3).map(move |antenna| prior_row(time, 0, antenna, [Complex32::new(scale, 0.0); 2]))
        })
        .collect::<Vec<_>>();
    let prior_g = calwt_prior(&dir.path().join("prior.gcal"), &prior_rows);

    let caltable = dir.path().join("solved_chan_subset.tcal");
    let mut request = GainSolveRequest {
        gain_type: GainType::T,
        solve_mode: GainSolveMode::AmplitudePhase,
        ..phase_gain_request(caltable.clone())
    };
    request.selection = MsSelection::new().spw_selector("0:0").expect("spw 0:0");
    request.prior_calibration_tables = vec![prior_g];

    run_gain_solve(&ms_path, &request).expect("solve T with channel subset and G calwt prior");

    for row in read_single_interval(&caltable, [1, 1]) {
        assert_eq!(row.flags, [false], "antenna {}", row.antenna);
        assert_close(row.time, expected_time, "channel-selected calwt TIME");
        assert_gain_close(row.gains[0], base[row.antenna as usize], "solved gain");
    }
}
