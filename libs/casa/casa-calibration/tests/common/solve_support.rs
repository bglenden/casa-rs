// SPDX-License-Identifier: LGPL-3.0-or-later

use crate::common::{
    self,
    synthetic_tables::{
        SyntheticBandpassTimeCluster, SyntheticGainFixtureKind, SyntheticGainSolutionRow,
        create_apply_gain_caltable,
    },
};
use casa_calibration::{
    apply::{ApplyCalibrationTableSpec, ApplyMode, ApplyPlanRequest, execute_apply_from_path},
    bandpass::{BandpassSolveCombine, BandpassSolveReport, BandpassSolveRequest, BandpassType},
    solve::{
        CalibrationDataset, CalibrationError, CalibrationSolveRequest, CalibrationSolveResult,
        GainSolveCombine, GainSolveInterval, GainSolveMode, GainSolveModelSource, GainSolveReport,
        GainSolveRequest, GainType, RefAntSelector, solve_calibration,
    },
};
use casa_core::Complex32;
use casa_ms::selection::MsSelection;
use std::path::{Path, PathBuf};

pub(super) fn run_gain_solve(
    path: &Path,
    request: &GainSolveRequest,
) -> Result<GainSolveReport, CalibrationError> {
    match solve_calibration(
        CalibrationDataset::path(path),
        CalibrationSolveRequest::Gain(request.clone()),
    )? {
        CalibrationSolveResult::Gain(report) => Ok(report),
        CalibrationSolveResult::Bandpass(_) | CalibrationSolveResult::LegacyEp { .. } => {
            unreachable!("gain request result")
        }
    }
}

pub(super) fn run_bandpass_solve(
    path: &Path,
    request: &BandpassSolveRequest,
) -> Result<BandpassSolveReport, CalibrationError> {
    match solve_calibration(
        CalibrationDataset::path(path),
        CalibrationSolveRequest::Bandpass(request.clone()),
    )? {
        CalibrationSolveResult::Bandpass(report) => Ok(report),
        CalibrationSolveResult::Gain(_) | CalibrationSolveResult::LegacyEp { .. } => {
            unreachable!("bandpass request result")
        }
    }
}

pub(super) fn phase_gain_request(output_table: PathBuf) -> GainSolveRequest {
    GainSolveRequest {
        selection: MsSelection::new(),
        output_table,
        gain_type: GainType::G,
        solve_mode: GainSolveMode::Phase,
        solve_interval: GainSolveInterval::Infinite,
        combine: GainSolveCombine::default(),
        refant: RefAntSelector::AntennaId(0),
        prior_calibration_tables: Vec::new(),
        parang: false,
        model_source: GainSolveModelSource::PointSource,
        normalize_average_amplitude: false,
        preaverage_seconds: 0.0,
        correlation_dependent_flags: false,
        normalization_type: Default::default(),
        robustness: Default::default(),
        min_snr: 0.0,
        min_baselines_per_antenna: 0,
        smodel: [1.0, 0.0, 0.0, 0.0],
    }
}

pub(super) fn bandpass_request(
    output_table: PathBuf,
    prior_calibration_tables: Vec<ApplyCalibrationTableSpec>,
) -> BandpassSolveRequest {
    BandpassSolveRequest {
        model_source: Default::default(),
        solve_interval: Default::default(),
        frequency_interval: None,
        correlation_dependent_flags: false,
        selection: MsSelection::new().field(&[0]).spw(&[0]),
        output_table,
        refant: RefAntSelector::AntennaId(0),
        prior_calibration_tables,
        parang: false,
        combine: BandpassSolveCombine::default(),
        band_type: BandpassType::B,
        normalize_average_amplitude: false,
        amplitude_degree: 3,
        phase_degree: 3,
        smodel: [1.0, 0.0, 0.0, 0.0],
        cuts: None,
    }
}

pub(super) fn apply_cal_only(ms_path: &Path, calibration_tables: Vec<ApplyCalibrationTableSpec>) {
    execute_apply_from_path(
        ms_path,
        &ApplyPlanRequest {
            selection: MsSelection::new(),
            apply_mode: ApplyMode::CalOnly,
            parang: false,
            calibration_tables,
        },
    )
    .expect("apply solved tables");
}

pub(super) const PRIOR_GAINS: [[Complex32; 2]; 3] = [
    [Complex32::new(1.0, 0.0); 2],
    [
        Complex32::new(0.9887711, 0.14943813),
        Complex32::new(0.9689124, -0.24740396),
    ],
    [
        Complex32::new(0.9950042, -0.09983342),
        Complex32::new(0.9393727, 0.3428978),
    ],
];

pub(super) fn prior_row(
    time_seconds: f64,
    field_id: i32,
    antenna_id: i32,
    gains: [Complex32; 2],
) -> SyntheticGainSolutionRow {
    SyntheticGainSolutionRow {
        time_seconds,
        field_id,
        spectral_window_id: 0,
        antenna_id,
        gains: gains.to_vec(),
        flags: vec![false, false],
    }
}

pub(super) fn gain_prior(
    path: &Path,
    fields: &[&str],
    time_seconds: f64,
    gains: [[Complex32; 2]; 3],
) -> ApplyCalibrationTableSpec {
    let mut rows = Vec::new();
    for field in 0..fields.len() {
        for (antenna, gain) in gains.into_iter().enumerate() {
            rows.push(prior_row(time_seconds, field as i32, antenna as i32, gain));
        }
    }
    ApplyCalibrationTableSpec::new(create_apply_gain_caltable(path, fields, &rows))
}

pub(super) fn bandpass_cluster(time_seconds: f64) -> SyntheticBandpassTimeCluster {
    SyntheticBandpassTimeCluster {
        field_id: 0,
        time_seconds,
        scan_number: 1,
        prior_gains: common::gains_for_fixture_kind(SyntheticGainFixtureKind::G),
        bandpass_gains: [
            [[Complex32::new(1.0, 0.0); 2]; 2],
            [
                [Complex32::new(1.1, 0.15), Complex32::new(0.8, -0.2)],
                [Complex32::new(0.95, -0.1), Complex32::new(1.2, 0.25)],
            ],
            [
                [Complex32::new(0.9, -0.05), Complex32::new(1.15, 0.18)],
                [Complex32::new(1.05, 0.12), Complex32::new(0.88, -0.14)],
            ],
        ],
    }
}
