// SPDX-License-Identifier: LGPL-3.0-or-later
//! Saved PSF beam publication laws.

use super::*;

/// A saved PSF beam grid must cover every plane it will publish.
#[test]
fn an_incomplete_saved_psf_beam_grid_cannot_be_published() {
    let problem = continuum_problem(81, &CONTINUUM_PRODUCTS);
    let round = run_continuum_round(&problem);
    let inputs = ContinuumProductInputs::from_major_cycle(&problem, &round.join);
    assert!(matches!(
        inputs.with_saved_psf_beams(&[]),
        Err(ProductsError::BeamGrid {
            beams: 0,
            channels: 1
        })
    ));
}

/// The perpendicular envelope of the first and last saved PSFs cannot
/// serve the middle plane. Check the single beam in the written cube.
#[test]
fn a_saved_beam_between_perpendicular_planes_constrains_the_restored_image() {
    use casa_imaging_products::RestoringBeam;

    let problem = continuum_problem_with_reconstruction(
        184,
        &CONTINUUM_PRODUCTS,
        RestoringBeamPolicy::Common,
        InstrumentResponse::Scalar,
        ReconstructionBasis::ChannelLocal { channels: 3 },
        ReconstructionAlgorithm::Dirty,
        3,
    );
    let round = run_continuum_round(&problem);
    let arcsec = std::f64::consts::PI / 648_000.0;
    let beam = |a: f64, b: f64, pa: f64| {
        RestoringBeam::new(a * arcsec, b * arcsec, pa.to_radians()).unwrap()
    };
    let saved = [
        beam(8.0, 6.0, 0.0),
        beam(12.0, 3.0, 0.0),
        beam(9.0, 4.0, 90.0),
    ];
    let inputs = ContinuumProductInputs::from_major_cycle(&problem, &round.join)
        .with_saved_psf_beams(&saved)
        .unwrap();
    let planned = planned_for(&inputs, &ContinuumProductControls::default());
    let output = ImageOutput::for_problem(inputs.problem());
    produce_continuum_members(&planned, &inputs, full_window(&planned), &(), &output).unwrap();
    output.publish(|_| ()).expect("publish restored cube");
    let image = planned
        .members()
        .iter()
        .find(|m| m.name() == ".image")
        .unwrap();
    let common = PagedImage::<f32>::open(output.path(image))
        .unwrap()
        .image_info()
        .unwrap()
        .beam_set
        .single_beam()
        .unwrap();
    assert!((common.major / arcsec - 12.0).abs() < 1e-6);
    assert!((common.minor / arcsec - 9.0).abs() < 1e-6);
    assert!(common.position_angle.sin().abs() < 1e-6);
}
