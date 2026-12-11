// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;
use casa_imaging_deconvolution::{MajorCycle, NormalStoragePlan};
use casa_imaging_model::{
    AxisOrder, CentreLaws, DeclaredInnerProducts, DirectionCoordinateSpec, DirectionFrame,
    DopplerConvention, FacetLayout, FiniteValuePolicy, FrequencyFrame, GeometryInput, ImageAxis,
    ImageDomainRole, ImageDomainSpec, ImageShape, InstrumentResponse, MeasurementEquationContract,
    ModelBounds, ModelColumnWrite, ModelInnerProduct, ModelLifecycleRequirements, NumericPrecision,
    NumericalStage, NumericsContract, ObservationSnapshotInput, ObservationTransactionRequirements,
    PhaseCentreLaw, PointingCentreLaw, PolarizationContract, PolarizationCoordinate, ProblemInput,
    ProblemSpecification, ProductKind, ProductRequirements, Projection, ReconstructionContract,
    ReductionPolicy, RestFrequency, RestoringBeamPolicy, ScientificContract, SkyDirection,
    SpectralContract, SpectralCoordinateSpec, SpectralCoupling, SpectralFrameAnchor,
    SpectralSamplingLaw, SpectralWcs, StageErrorBudget, UvwCoordinateLaw, VisibilityInnerProduct,
    WeightDensityScope, WeightingContract, WeightingScheme, compile, compile_observation,
};

fn taylor_algo() -> ReconstructionAlgorithm {
    ReconstructionAlgorithm::Mtmfs {
        scales_px: vec![0.0],
        small_scale_bias: 0.0,
    }
}

fn domain_direction(shape: [usize; 2], centre_ra: f64) -> DirectionCoordinateSpec {
    DirectionCoordinateSpec::new(
        Projection::Sin,
        SkyDirection::new(DirectionFrame::J2000, centre_ra, -0.5),
        [shape[0] as f64 / 2.0, shape[1] as f64 / 2.0],
        [-1.0e-6, 1.0e-6],
        [[1.0, 0.0], [0.0, 1.0]],
        [180.0, 0.0],
    )
}

fn compile_multidomain_taylor_problem(
    main_shape: [usize; 2],
    outlier_shape: [usize; 2],
) -> CompiledProblem {
    let axes = AxisOrder::new([
        ImageAxis::DirectionLongitude,
        ImageAxis::DirectionLatitude,
        ImageAxis::Polarization,
        ImageAxis::Spectral,
    ]);
    let geometry = GeometryInput::new(
        vec![
            ImageDomainSpec::new(
                ImageDomainRole::Main,
                ImageShape::new(main_shape[0], main_shape[1]),
                domain_direction(main_shape, 1.0),
                FacetLayout::Single,
                axes.clone(),
            ),
            ImageDomainSpec::new(
                ImageDomainRole::Outlier("outlier-1".into()),
                ImageShape::new(outlier_shape[0], outlier_shape[1]),
                domain_direction(outlier_shape, 1.01),
                FacetLayout::Single,
                axes,
            ),
        ],
        CentreLaws::new(
            PhaseCentreLaw::Fixed(SkyDirection::new(DirectionFrame::J2000, 1.0, -0.5)),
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
                reference_frequency_hz: 1.05e9,
                increment_hz: 1.0e8,
            },
            RestFrequency::NotApplicable,
            DopplerConvention::NotApplicable,
        ),
    );
    let snapshot = compile_observation(ObservationSnapshotInput::new(vec![problems::source(55)]))
        .expect("snapshot");
    compile(ProblemInput::new(
        ProblemSpecification::new(
            ScientificContract::new(
                SpectralContract::new(SpectralSamplingLaw::IDENTITY, SpectralCoupling::Independent),
                MeasurementEquationContract::new(
                    InstrumentResponse::Scalar,
                    DeclaredInnerProducts::new(
                        ModelInnerProduct::HermitianEuclidean,
                        VisibilityInnerProduct::HermitianEuclidean,
                    ),
                ),
            ),
            ReconstructionContract::new(
                ReconstructionBasis::Taylor { terms: 2 },
                taylor_algo(),
                ReconstructionControls::new(100, 0.1, 0.0),
                PolarizationContract::new(vec![PolarizationCoordinate::StokesI]),
            ),
            WeightingContract::new(WeightingScheme::Natural, WeightDensityScope::NotApplicable),
            ProductRequirements::new(
                vec![ProductKind::Psf],
                ProductNormalization::UnitResponse,
                RestoringBeamPolicy::None,
                validity(),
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
            ModelBounds::new(1 << 20, 1 << 20, 1.0e30, 1.0e30).expect("valid bounds"),
            NumericPrecision::F64,
        ),
    ))
    .expect("compile multidomain Taylor problem")
}

/// Multi-domain Taylor minor cycles solve every domain with its own shape,
/// and the planned layout from problem compilation matches the completion layout.
#[test]
fn multidomain_taylor_minor_cycle_solves_each_domain_and_matches_layout() {
    let multi_problem = compile_multidomain_taylor_problem([16, 16], [20, 20]);
    let single0 = problem(16, ReconstructionBasis::Taylor { terms: 2 }, taylor_algo());
    let single1 = problem(20, ReconstructionBasis::Taylor { terms: 2 }, taylor_algo());
    let scene0 = Scene::new(&single0).with_point([8, 8], &[1.0, -0.5]);
    let scene1 = Scene::new(&single1).with_point([10, 10], &[0.8, 0.25]);
    let lc0 = model_lifecycle(&single0);
    let lc1 = model_lifecycle(&single1);
    let empty0 = empty_final_model(&lc0);
    let empty1 = empty_final_model(&lc1);
    let img0 = scene0.pass_images(empty0.generation(), true);
    let mut img1 = scene1.pass_images(empty1.generation(), true);
    img1.domain = 1;

    let lc = model_lifecycle(&multi_problem);
    let mut cycle = MajorCycle::initial(
        &multi_problem,
        empty_final_model(&lc),
        NormalStoragePlan::resident(2).unwrap(),
    )
    .expect("major cycle");
    cycle.parts().1.append(img0).expect("append domain 0");
    cycle.parts().1.append(img1).expect("append domain 1");
    let completion = cycle.finish(SAMPLES, BLOCKS).expect("complete");

    let masks =
        ImageDomainReconstructionMaskPlans::new(multi_problem.geometry().domains().iter().map(
            |domain| ReconstructionMaskPlan::FullPlane {
                coordinate: domain.direction(),
            },
        ))
        .expect("full-plane masks");
    let configured = setup(&multi_problem, None);
    let planned_layout = MinorLayout::planned(&multi_problem);
    let actual_layout = MinorLayout::of(completion.normal_state());
    assert_eq!(planned_layout, actual_layout);

    let team = WorkerTeam::new(1).expect("team");
    let mut cache = PsfCache::default();
    let prepared =
        prepare_minor_cycle(&completion, &masks, &configured, &mut cache, &team).expect("prepare");
    let outcome = run_minor_cycle(
        prepared,
        &completion,
        &configured,
        &controls(1, 0.1),
        &mut cache,
        &team,
        (&HOST, &POLICY),
    )
    .expect("run multidomain Taylor minor cycle");

    let budget = planned_layout.result_bytes(&configured, &masks, 1);
    assert_eq!(budget, actual_layout.result_bytes(&configured, &masks, 1));
    assert!(outcome.results.memory() <= budget);
    let domain0_terms: Vec<_> = outcome
        .terms
        .iter()
        .filter(|term| term.cell().domain() == 0)
        .collect();
    let domain1_terms: Vec<_> = outcome
        .terms
        .iter()
        .filter(|term| term.cell().domain() == 1)
        .collect();
    assert_eq!(domain0_terms.len(), 2);
    assert_eq!(domain1_terms.len(), 2);
    assert!((domain0_terms[0].increment().value() - 0.1).abs() < 1e-6);
    assert!((domain0_terms[1].increment().value() + 0.05).abs() < 1e-6);
    assert!((domain1_terms[0].increment().value() - 0.08).abs() < 1e-6);
    assert!((domain1_terms[1].increment().value() - 0.025).abs() < 1e-6);
}
