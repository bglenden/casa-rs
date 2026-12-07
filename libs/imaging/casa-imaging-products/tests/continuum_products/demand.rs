// SPDX-License-Identifier: LGPL-3.0-or-later
//! Tightened stage separation and restoration workspace demand laws (#728).

use std::mem::size_of;

use casa_imaging_deconvolution::psf_fit_workspace_bytes;
use casa_imaging_model::{
    InstrumentResponse, ProductKind, ReconstructionAlgorithm, ReconstructionBasis,
    RestoringBeamPolicy,
};
use casa_imaging_products::{
    ContinuumGenerationDemand, ContinuumProductControls, ContinuumProductInputs,
    PlannedContinuumGeneration, ProductStoragePlan, ProductWindow, RestoringBeam,
};

use super::common::ImageOutput;
use super::common::continuum::continuum_problem_with_reconstruction;
use super::{continuum_problem, run_continuum_round};

pub(super) fn expected_generic_peak(
    demand: &ContinuumGenerationDemand,
    member_beams: usize,
    window_workers: usize,
    cached_windows: bool,
) -> u64 {
    let member_beam_bytes = (member_beams * size_of::<Option<RestoringBeam>>()) as u64;
    let beam_fitting = demand.retained_metadata_bytes() + demand.beam_scratch_bytes();
    let cached = if cached_windows { 2 } else { 1 };
    let open_writer = demand.writer_bytes()
        - (4 - cached) * demand.maximum_window_payload_bytes()
        - 6 * demand.maximum_window_validity_bytes();
    let preparing = demand.retained_metadata_bytes()
        + member_beam_bytes
        + demand.algorithm_scratch_bytes()
        + open_writer;
    let slots = window_workers as u64
        * (demand.maximum_window_payload_bytes()
            + demand.maximum_window_validity_bytes()
            + size_of::<Option<ProductWindow>>() as u64);
    let writing =
        demand.retained_metadata_bytes() + member_beam_bytes + slots + demand.writer_bytes();
    beam_fitting.max(preparing).max(writing)
}

#[test]
fn continuum_restoration_demand_separates_beam_prepare_and_write_stages() {
    let base = continuum_problem(
        191,
        &[
            ProductKind::Psf,
            ProductKind::Residual,
            ProductKind::Model,
            ProductKind::RestoredImage,
        ],
    );
    let problem = continuum_problem_with_reconstruction(
        191,
        &[
            ProductKind::Psf,
            ProductKind::Residual,
            ProductKind::Model,
            ProductKind::RestoredImage,
        ],
        RestoringBeamPolicy::PerPlane,
        InstrumentResponse::Scalar,
        ReconstructionBasis::Constant,
        ReconstructionAlgorithm::Dirty,
        1,
    );
    let round = run_continuum_round(&problem);
    let inputs = ContinuumProductInputs::from_major_cycle(&problem, &round.join);
    let planned = PlannedContinuumGeneration::new(&inputs, &ContinuumProductControls::default())
        .expect("plan");
    let output = ImageOutput::for_problem(&base);

    let serial = planned
        .demand(&inputs, ProductStoragePlan::new(1, 1).unwrap(), &output)
        .expect("serial demand");
    let shape = super::SHAPE;
    let cells = (shape[0] * shape[1]) as u64;
    let spectrum = casa_fft::RealFft2::<f64>::spectrum_len(shape).expect("spectrum") as u64;
    // Resident Constant basis skips Complex64 conversion scratch during beam fitting.
    let expected_beam_scratch = cells * size_of::<f32>() as u64
        + psf_fit_workspace_bytes(shape)
        + size_of::<Option<Option<RestoringBeam>>>() as u64;
    assert_eq!(serial.beam_scratch_bytes(), expected_beam_scratch);

    // PerPlane restoration owns 2 real planes + 2 spectra (no extra output
    // plane, no dead cells * usize planning array), plus planning once.
    let model_stage = cells
        * (size_of::<f32>() + size_of::<casa_imaging_model::ModelSample>()) as u64
        + spectrum * 16;
    let normal_stage = cells * (3 * size_of::<f32>() + size_of::<bool>()) as u64 + spectrum * 16;
    let convolution_stage = cells * 2 * size_of::<f32>() as u64 + spectrum * 2 * 16;
    let expected_algorithm = model_stage.max(normal_stage).max(convolution_stage)
        + serial.maximum_window_payload_bytes()
        + serial.maximum_window_validity_bytes()
        + size_of::<Option<ProductWindow>>() as u64
        + casa_fft::planning_bytes::<f64>(spectrum as usize);
    assert_eq!(serial.algorithm_scratch_bytes(), expected_algorithm);

    let unstaged_upper = serial.retained_metadata_bytes()
        + serial
            .algorithm_scratch_bytes()
            .max(serial.beam_scratch_bytes())
        + serial.writer_bytes();
    assert!(
        serial.peak_residency_bytes() < unstaged_upper,
        "staged peak {} must stay below unstaged sum {}",
        serial.peak_residency_bytes(),
        unstaged_upper
    );
    assert_eq!(
        serial.peak_residency_bytes(),
        expected_generic_peak(&serial, 1, 1, false)
    );

    // Parallel single-window PerPlane restoration only adds plan_pair_bytes(4)
    // and never duplicates FFT planning scratch or Complex64 beam conversion.
    let parallel = planned
        .demand(&inputs, ProductStoragePlan::new(1, 4).unwrap(), &output)
        .expect("parallel demand");
    let plan_growth = if cfg!(unix) {
        casa_fft::plan_pair_bytes(4) as u64
    } else {
        0
    };
    assert_eq!(
        parallel.algorithm_scratch_bytes(),
        serial.algorithm_scratch_bytes() + plan_growth
    );
    assert_eq!(parallel.beam_scratch_bytes(), serial.beam_scratch_bytes());
}
