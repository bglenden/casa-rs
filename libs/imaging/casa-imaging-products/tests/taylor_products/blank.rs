// SPDX-License-Identifier: LGPL-3.0-or-later
//! The all-zero, unrestored MVC product boundary.
use super::*;
use casa_imaging_deconvolution::{MajorCycle, ModelLifecycle, ModelStoragePlan, NormalStoragePlan};
use casa_imaging_products::encode_mvc_blank_taylor_planes;

fn completion(problem: &casa_imaging_model::CompiledProblem, change: &str) -> MajorCycleCompletion {
    let cells = SHAPE[0] * SHAPE[1];
    let mut images = if change == "one-term" {
        casa_imaging_deconvolution::PassImages {
            domain: 0,
            shape: SHAPE,
            channels: 0..1,
            polarizations: 1,
            residual: vec![0.0; cells],
            psf: Some(vec![0.0; cells]),
            sum_weights: vec![1.0],
            published_sum_weights: vec![0.0],
            weight: None,
        }
    } else {
        encode_mvc_blank_taylor_planes(SHAPE, vec![0.0; 3 * cells], vec![0.0; 2 * cells], [0.0; 3])
            .unwrap()
    };
    match change {
        "psf" => images.psf.as_mut().unwrap()[0] = 1.0,
        "residual" => images.residual[0] = 1.0,
        "weight" => images.published_sum_weights[1] = 1.0,
        _ => {}
    }
    let lifecycle = ModelLifecycle::new(problem, ModelStoragePlan::resident(usize::MAX).unwrap());
    let terms = if change == "model" {
        vec![ModelDeltaTerm::new(
            ModelCell::new(0, 0, 0, CENTRE),
            ModelValue::new(1.0).unwrap(),
        )]
    } else {
        Vec::new()
    };
    let model = lifecycle
        .prepare_final_model(lifecycle.initial_empty().unwrap(), terms)
        .unwrap();
    let mut cycle =
        MajorCycle::initial(problem, model, NormalStoragePlan::resident(1).unwrap()).unwrap();
    cycle.parts().1.append(images).unwrap();
    cycle.finish_read().unwrap()
}

fn generate(
    problem: &casa_imaging_model::CompiledProblem,
    completion: &MajorCycleCompletion,
    marker: bool,
) -> Result<(), ProductsError> {
    let beam = vec![0.5; SHAPE[0] * SHAPE[1]];
    let inputs = ContinuumProductInputs::from_major_cycle(problem, completion)
        .with_taylor_residual_sum_weight(1.0)?;
    let inputs = if marker {
        inputs.with_taylor_primary_beam(&beam)?
    } else {
        inputs
    };
    let controls = ContinuumProductControls::default()
        .with_primary_beam_model(AnalyticPrimaryBeamModel::CasaEvlaCommon);
    let plan = PlannedContinuumGeneration::new(&inputs, &controls)?;
    let output = ImageOutput::for_problem(problem);
    produce_continuum_members(&plan, &inputs, full_window(&plan), &(), &output)?;
    Ok(())
}

#[test]
fn blank_mvc_is_scoped_and_never_hides_nonzero_planes() {
    let kinds = [
        ProductKind::Psf,
        ProductKind::Residual,
        ProductKind::SumWeights,
        ProductKind::TaylorTerms,
        ProductKind::PrimaryBeam,
    ];
    let problem = taylor_problem_with_beam(
        220,
        &kinds,
        InstrumentResponse::Scalar,
        0.1,
        RestoringBeamPolicy::None,
    );
    let blank = completion(&problem, "blank");
    generate(&problem, &blank, true).unwrap();
    assert!(
        matches!(
            generate(&problem, &blank, false),
            Err(ProductsError::PrincipalSumWeight { .. })
        ),
        "ordinary Taylor retains its zero-weight refusal"
    );
    // A beam alone does not authorize MVC's unity-normalized handoff.
    let beam = vec![0.5; SHAPE[0] * SHAPE[1]];
    let ordinary = ContinuumProductInputs::from_major_cycle(&problem, &blank)
        .with_taylor_primary_beam(&beam)
        .unwrap();
    let controls = ContinuumProductControls::default()
        .with_primary_beam_model(AnalyticPrimaryBeamModel::CasaEvlaCommon);
    let plan = PlannedContinuumGeneration::new(&ordinary, &controls).unwrap();
    let output = ImageOutput::for_problem(&problem);
    assert!(matches!(
        produce_continuum_members(&plan, &ordinary, full_window(&plan), &(), &output),
        Err(ProductsError::PrincipalSumWeight { .. })
    ));
    for change in ["psf", "residual", "weight", "model"] {
        let corrupted = completion(&problem, change);
        assert!(
            generate(&problem, &corrupted, true).is_err(),
            "nonzero {change} must fail"
        );
    }
    let mut restored_kinds = kinds.to_vec();
    restored_kinds.extend([ProductKind::Model, ProductKind::RestoredImage]);
    let restored = taylor_problem_with_beam(
        221,
        &restored_kinds,
        InstrumentResponse::Scalar,
        0.1,
        RestoringBeamPolicy::PerPlane,
    );
    let blank = completion(&restored, "blank");
    assert!(
        generate(&restored, &blank, true).is_err(),
        "a blank restored PSF cannot be fitted"
    );
    let one_term = taylor_problem_with_beam_terms(
        224,
        &kinds,
        InstrumentResponse::Scalar,
        0.1,
        RestoringBeamPolicy::None,
        1,
        FacetLayout::Single,
    );
    let blank = completion(&one_term, "one-term");
    assert!(
        generate(&one_term, &blank, true).is_err(),
        "the MVC path needs two terms"
    );
    let mut kinds_with_model = kinds.to_vec();
    kinds_with_model.push(ProductKind::Model);
    let model = taylor_problem_with_beam(
        222,
        &kinds_with_model,
        InstrumentResponse::Scalar,
        0.1,
        RestoringBeamPolicy::None,
    );
    let blank = completion(&model, "blank");
    assert!(
        generate(&model, &blank, true).is_err(),
        "a model is outside the dirty-only path"
    );
}

#[test]
fn blank_mvc_keeps_the_common_beam_and_its_cutoff_mask() {
    let kinds = [
        ProductKind::Psf,
        ProductKind::Residual,
        ProductKind::SumWeights,
        ProductKind::TaylorTerms,
        ProductKind::PrimaryBeam,
    ];
    let problem = taylor_problem_with_beam(
        223,
        &kinds,
        InstrumentResponse::Scalar,
        0.1,
        RestoringBeamPolicy::None,
    );
    let completion = completion(&problem, "blank");
    let beam: Vec<f32> = (0..SHAPE[0] * SHAPE[1])
        .map(|i| [0.05, 0.2, 0.5][i % 3])
        .collect();
    let inputs = ContinuumProductInputs::from_major_cycle(&problem, &completion)
        .with_taylor_residual_sum_weight(1.0)
        .unwrap()
        .with_taylor_primary_beam(&beam)
        .unwrap();
    let controls = ContinuumProductControls::default()
        .with_primary_beam_model(AnalyticPrimaryBeamModel::CasaEvlaCommon);
    let plan = PlannedContinuumGeneration::new(&inputs, &controls).unwrap();
    let output = ImageOutput::for_problem(&problem);
    let published =
        produce_continuum_members(&plan, &inputs, full_window(&plan), &(), &output).unwrap();
    let products = GeneratedProducts::from_output(&plan, &published, &output);
    let pb = member(&products, ".pb.tt0");
    assert_eq!(pb.payload(), beam);
    assert_eq!(
        pb.validity(),
        beam.iter().map(|value| *value > 0.2).collect::<Vec<_>>()
    );
}

fn alpha_pb_mask_problem(
    seed: u8,
    uncorrected_mask: casa_imaging_model::UncorrectedImageMaskPolicy,
) -> casa_imaging_model::CompiledProblem {
    let kinds = [
        ProductKind::Psf,
        ProductKind::Residual,
        ProductKind::Model,
        ProductKind::RestoredImage,
        ProductKind::SumWeights,
        ProductKind::PrimaryBeam,
        ProductKind::TaylorTerms,
        ProductKind::SpectralIndex,
        ProductKind::SpectralIndexError,
        ProductKind::Beam,
    ];
    let direction = DirectionCoordinateSpec::new(
        Projection::Sin,
        SkyDirection::new(DirectionFrame::J2000, 1.0, -0.5),
        [(SHAPE[0] / 2) as f64, (SHAPE[1] / 2) as f64],
        // Large cell spacing at 1.1 GHz places corner pixels cleanly below PB=0.2.
        [-8.0e-3, 8.0e-3],
        [[1.0, 0.0], [0.0, 1.0]],
        [180.0, 0.0],
    );
    let geometry = GeometryInput::new(
        vec![ImageDomainSpec::new(
            ImageDomainRole::Main,
            ImageShape::new(SHAPE[0], SHAPE[1]),
            direction,
            FacetLayout::Single,
            AxisOrder::new([
                ImageAxis::DirectionLongitude,
                ImageAxis::DirectionLatitude,
                ImageAxis::Polarization,
                ImageAxis::Spectral,
            ]),
        )],
        CentreLaws::new(
            PhaseCentreLaw::Fixed(direction.reference_direction()),
            PointingCentreLaw::PhaseTrackingCentre,
        ),
        UvwCoordinateLaw::PhaseTrackingCentre,
        SpectralCoordinateSpec::new(
            FrequencyFrame::Topocentric,
            FrequencyFrame::Topocentric,
            SpectralFrameAnchor::NotApplicable,
            SpectralWcs::Linear {
                channels: 1,
                reference_pixel: 0.0,
                reference_frequency_hz: 1.1e9,
                increment_hz: 1.0e6,
            },
            RestFrequency::NotApplicable,
            DopplerConvention::NotApplicable,
        ),
    );
    let snapshot = compile_observation(ObservationSnapshotInput::new(vec![source(
        seed, "alpha-pb",
    )]))
    .expect("observation snapshot");
    compile(ProblemInput::new(
        ProblemSpecification::new(
            ScientificContract::new(
                SpectralContract::new(
                    SpectralSamplingLaw::IDENTITY,
                    SpectralCoupling::CommonRestoringBeam,
                ),
                MeasurementEquationContract::new(
                    InstrumentResponse::Scalar,
                    DeclaredInnerProducts::new(
                        ModelInnerProduct::HermitianEuclidean,
                        VisibilityInnerProduct::HermitianEuclidean,
                    ),
                ),
            ),
            ReconstructionContract::new(
                ReconstructionBasis::Taylor { terms: TERMS },
                ReconstructionAlgorithm::Mtmfs {
                    scales_px: vec![0.0],
                    small_scale_bias: 0.0,
                },
                ReconstructionControls::new(1, 1.0, 0.0),
                PolarizationContract::new(vec![PolarizationCoordinate::StokesI]),
            ),
            WeightingContract::new(WeightingScheme::Natural, WeightDensityScope::NotApplicable),
            ProductRequirements::new(
                kinds.to_vec(),
                ProductNormalization::UnitResponse,
                RestoringBeamPolicy::Common,
                validity_with_taylor_fraction(0.1).with_uncorrected_mask(uncorrected_mask),
            ),
            ObservationTransactionRequirements::new(ModelColumnWrite::Disabled),
            NumericsContract::new(
                vec![NumericPrecision::F64],
                ReductionPolicy::UnorderedWithinBudget,
                FiniteValuePolicy::RejectUnflaggedInput,
                NumericalStage::ALL
                    .into_iter()
                    .map(|stage| (stage, StageErrorBudget::new(1.0e-7, 1.0e-3)))
                    .collect(),
            ),
        ),
        geometry,
        snapshot,
        ModelLifecycleRequirements::new(
            ModelBounds::new(4_096, 4_096, 1.0e30, 1.0e30).expect("model bounds"),
            NumericPrecision::F64,
        ),
    ))
    .expect("compile alpha PB mask problem")
}

#[test]
fn fresh_taylor_alpha_cutoff_uses_primary_beam_residual_mask() {
    use casa_imaging_model::UncorrectedImageMaskPolicy;

    let run_case = |seed: u8, policy: UncorrectedImageMaskPolicy| {
        let problem = alpha_pb_mask_problem(seed, policy);
        // Strong uncleaned residual outlier outside PB (`[0, 0]`), weaker uncleaned
        // core at `[4, 4]` inside PB, plus cleaned source at `[5, 4]` whose
        // restored intensity falls strictly between 0.1 * in_beam_max and 0.1 * global_max.
        let scene = Scene::new(&problem)
            .with_point(0, [0, 0], &[10.0, 0.0])
            .with_point(0, CENTRE, &[2.0, -0.5])
            .with_point(0, [CENTRE[0] + 1, CENTRE[1]], &[0.6, -0.4]);
        let join = two_cycle_round(
            &problem,
            &scene,
            vec![
                ModelDeltaTerm::new(
                    ModelCell::new(0, 0, 0, CENTRE),
                    ModelValue::new(1.2).expect("model centre"),
                ),
                ModelDeltaTerm::new(
                    ModelCell::new(0, 0, 0, [CENTRE[0] + 1, CENTRE[1]]),
                    ModelValue::new(0.6).expect("model neighbor"),
                ),
            ],
        );
        let inputs = ContinuumProductInputs::from_major_cycle(&problem, &join);
        let controls = ContinuumProductControls::default()
            .with_primary_beam_model(AnalyticPrimaryBeamModel::CasaEvlaCommon);
        let plan = PlannedContinuumGeneration::new(&inputs, &controls).expect("plan");
        let output = ImageOutput::for_problem(&problem);
        let produced = produce_continuum_members(&plan, &inputs, full_window(&plan), &(), &output)
            .expect("produce");
        (
            join,
            GeneratedProducts::from_output(&plan, &produced, &output),
        )
    };

    let (join_pb, pb_masked) = run_case(230, UncorrectedImageMaskPolicy::PrimaryBeam);
    let principal_pb = principal_residuals(&join_pb);
    let pb0 = member(&pb_masked, ".pb.tt0");
    assert!(pb0.payload()[0] <= 0.2, "corner [0, 0] must be outside PB");
    assert!(pb0.payload()[CENTRE[0] * SHAPE[1] + CENTRE[1]] > 0.2);
    let image0_pb = member(&pb_masked, ".image.tt0");
    let res0_pb = member(&pb_masked, ".residual.tt0");
    assert_eq!(res0_pb.validity(), pb0.validity());
    let alpha_pb = member(&pb_masked, ".alpha");
    let err_pb = member(&pb_masked, ".alpha.error");

    let masked_res_max = principal_pb[0]
        .iter()
        .zip(res0_pb.validity())
        .filter_map(|(&v, &valid)| (valid && v.is_finite() && v > 0.0).then_some(v))
        .fold(f32::NEG_INFINITY, f32::max);
    let global_res_max = principal_pb[0]
        .iter()
        .copied()
        .filter(|v| v.is_finite() && *v > 0.0)
        .fold(f32::NEG_INFINITY, f32::max);
    assert!(
        global_res_max > 2.0 * masked_res_max,
        "corner outlier {global_res_max} must exceed in-beam peak {masked_res_max}"
    );
    let floor_pb = 0.1 * masked_res_max;
    for (idx, &i0) in image0_pb.payload().iter().enumerate() {
        let expected = i0 > floor_pb;
        assert_eq!(alpha_pb.validity()[idx], expected);
        assert_eq!(err_pb.validity()[idx], expected);
    }
    // Outside-PB bright pixel still keeps alpha validity when above the in-beam cutoff,
    // confirming PB masks only the residual peak search (matching CASA calculateAlphaBeta).
    assert!(alpha_pb.validity()[0]);
    // At least one restored pixel lies between 0.1 * in_beam_max and 0.1 * global_max.
    let floor_global = 0.1 * global_res_max;
    assert!(
        image0_pb
            .payload()
            .iter()
            .enumerate()
            .any(|(i, &v)| v > floor_pb && v <= floor_global && alpha_pb.validity()[i]),
        "fixture must distinguish masked vs unmasked cutoff"
    );

    let (join_all, unmasked) = run_case(231, UncorrectedImageMaskPolicy::None);
    let principal_all = principal_residuals(&join_all);
    let image0_all = member(&unmasked, ".image.tt0");
    let alpha_all = member(&unmasked, ".alpha");
    let err_all = member(&unmasked, ".alpha.error");
    let all_res_max = principal_all[0]
        .iter()
        .copied()
        .filter(|v| v.is_finite() && *v > 0.0)
        .fold(f32::NEG_INFINITY, f32::max);
    let floor_all = 0.1 * all_res_max;
    for (idx, &i0) in image0_all.payload().iter().enumerate() {
        let expected = i0 > floor_all;
        assert_eq!(alpha_all.validity()[idx], expected);
        assert_eq!(err_all.validity()[idx], expected);
    }
}
