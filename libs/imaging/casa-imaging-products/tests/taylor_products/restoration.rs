// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;
use casa_imaging_products::ProductStoragePlan;

/// The algorithm scratch a generation of `problem` is charged.
fn taylor_algorithm_scratch(
    problem: &casa_imaging_model::CompiledProblem,
    join: &MajorCycleCompletion,
) -> u64 {
    let inputs = ContinuumProductInputs::from_major_cycle(problem, join);
    let planned = PlannedContinuumGeneration::new(&inputs, &ContinuumProductControls::default())
        .expect("Taylor plan");
    planned
        .demand(
            &inputs,
            full_window(&planned),
            &ImageOutput::for_problem(problem),
        )
        .expect("Taylor demand")
        .algorithm_scratch_bytes()
}

/// A beam the request gives restores every Taylor term as
/// `SIImageStore::restore` restores each: the term's model convolved with
/// the given beam plus its principal residual rescaled from the PSF's
/// fitted beam (`rescaleResolution`). The images and the spectral index
/// record the given beam, the residuals and PSF the fitted one; the
/// rescaling retains a real plane and the cached restoring spectrum.
#[test]
fn t44_a_given_beam_restores_every_term_with_rescaled_principal_residuals() {
    let common = taylor_problem(213, &TAYLOR_PRODUCTS, InstrumentResponse::Scalar);
    let common_join = run_round(&common);
    let fitted = *member(&generate(&common, &common_join), ".image.tt0")
        .resolved_beam()
        .expect("the fitted beam");
    let given = RestoringBeam::new(
        2.5 * fitted.major_fwhm_rad(),
        2.0 * fitted.major_fwhm_rad(),
        0.4,
    )
    .expect("a beam");
    let problem = taylor_problem_with_beam(
        213,
        &TAYLOR_PRODUCTS,
        InstrumentResponse::Scalar,
        0.1,
        RestoringBeamPolicy::Fixed(
            casa_imaging_model::FixedRestoringBeam::new(
                given.major_fwhm_rad(),
                given.minor_fwhm_rad(),
                given.position_angle_rad(),
            )
            .expect("a beam"),
        ),
    );
    let join = run_round(&problem);
    let generated = generate(&problem, &join);
    for name in [".image.tt0", ".image.tt1", ".alpha", ".alpha.error"] {
        assert_eq!(
            member(&generated, name).resolved_beam(),
            Some(&given),
            "{name}"
        );
    }
    for name in [".psf.tt0", ".residual.tt0", ".residual.tt1"] {
        assert_eq!(
            member(&generated, name).resolved_beam(),
            Some(&fitted),
            "{name}"
        );
    }
    let principal = principal_residuals(&join);
    let kernel = gaussian_beam_image(SHAPE, &given, [1.0e-6, 1.0e-6]);
    for (term, principal) in principal.iter().enumerate() {
        let scaling = rescale_residual_to_beam(principal, SHAPE, [1.0e-6; 2], fitted, given)
            .expect("a rescaled residual");
        assert!(scaling.applied(), "tt{term}");
        let convolved = fft_convolve(
            member(&generated, &format!(".model.tt{term}")).payload(),
            kernel.as_slice().expect("contiguous kernel"),
            SHAPE,
        );
        let restored = member(&generated, &format!(".image.tt{term}")).payload();
        for index in 0..convolved.len() {
            assert_close(
                restored[index],
                convolved[index] + scaling.values()[index],
                &format!(".image.tt{term}: conv(model, given) + rescaled principal residual"),
            );
        }
    }
    let plane = (SHAPE[0] * SHAPE[1] * std::mem::size_of::<f32>()) as u64;
    let spectrum =
        (SHAPE[0] * (SHAPE[1] / 2 + 1) * std::mem::size_of::<num_complex::Complex64>()) as u64;
    assert_eq!(
        taylor_algorithm_scratch(&problem, &join),
        taylor_algorithm_scratch(&common, &common_join) + plane + spectrum
    );
}

#[test]
fn taylor_restoration_admits_inner_fft_workers_without_replica_buffers() {
    let base = taylor_problem(214, &TAYLOR_PRODUCTS, InstrumentResponse::Scalar);
    let base_join = run_round(&base);
    let fitted = *member(&generate(&base, &base_join), ".image.tt0")
        .resolved_beam()
        .expect("the fitted beam");
    let fixed_policy = RestoringBeamPolicy::Fixed(
        casa_imaging_model::FixedRestoringBeam::new(
            2.5 * fitted.major_fwhm_rad(),
            2.0 * fitted.major_fwhm_rad(),
            0.4,
        )
        .expect("a fixed beam"),
    );

    for policy in [RestoringBeamPolicy::Common, fixed_policy] {
        let problem = taylor_problem_with_beam(
            214,
            &TAYLOR_PRODUCTS,
            InstrumentResponse::Scalar,
            0.1,
            policy,
        );
        let join = run_round(&problem);
        let inputs = ContinuumProductInputs::from_major_cycle(&problem, &join);
        let planned =
            PlannedContinuumGeneration::new(&inputs, &ContinuumProductControls::default())
                .expect("Taylor plan");
        let serial_output = ImageOutput::for_problem(&problem);
        let serial = planned
            .demand(
                &inputs,
                ProductStoragePlan::new(1, 1).unwrap(),
                &serial_output,
            )
            .expect("serial Taylor demand");
        let serial_generation = produce_continuum_members(
            &planned,
            &inputs,
            serial.storage_plan(),
            &(),
            &serial_output,
        )
        .expect("serial Taylor products");
        let serial_values =
            GeneratedProducts::from_output(&planned, &serial_generation, &serial_output);

        for workers in [4, 8] {
            let parallel = planned
                .demand(
                    &inputs,
                    ProductStoragePlan::new(1, workers).unwrap(),
                    &serial_output,
                )
                .expect("parallel Taylor demand");
            assert_eq!(
                parallel.storage_plan().maximum_workers(),
                if cfg!(unix) { workers } else { 1 }
            );
            let fft_plan = if cfg!(unix) {
                casa_fft::plan_pair_bytes(workers) as u64
            } else {
                0
            };
            assert_eq!(
                parallel.algorithm_scratch_bytes(),
                serial.algorithm_scratch_bytes() + fft_plan
            );
            assert_eq!(parallel.beam_scratch_bytes(), serial.beam_scratch_bytes());
            let growth = parallel.peak_residency_bytes() - serial.peak_residency_bytes();
            assert!(growth <= fft_plan);

            let output = ImageOutput::for_problem(&problem);
            let generated =
                produce_continuum_members(&planned, &inputs, parallel.storage_plan(), &(), &output)
                    .expect("parallel Taylor products");
            let values = GeneratedProducts::from_output(&planned, &generated, &output);
            for (actual, expected) in values.members().iter().zip(serial_values.members()) {
                assert_eq!(actual.id(), expected.id());
                assert_eq!(actual.validity(), expected.validity());
                for (actual, expected) in actual.payload().iter().zip(expected.payload()) {
                    assert!(
                        (actual - expected).abs() <= 1.0e-6 * expected.abs().max(1.0),
                        "Taylor restoration differs for {workers} workers: {actual} != {expected}"
                    );
                }
            }
        }
    }
}
