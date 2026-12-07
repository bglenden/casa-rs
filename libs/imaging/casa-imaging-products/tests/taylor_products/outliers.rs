// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;
use casa_imaging_model::{
    DirectionCoordinateSpec, DirectionFrame, FacetLayout, ImageDomainRole, ImageDomainSpec,
    ImageShape, ModelCell, ModelDeltaTerm, ModelValue, Projection, SkyDirection,
};

fn outlier_direction(shape: [usize; 2]) -> DirectionCoordinateSpec {
    DirectionCoordinateSpec::new(
        Projection::Sin,
        SkyDirection::new(DirectionFrame::J2000, 1.02, -0.48),
        [shape[0] as f64 / 2.0, shape[1] as f64 / 2.0],
        [-1.0e-6, 1.0e-6],
        [[1.0, 0.0], [0.0, 1.0]],
        [180.0, 0.0],
    )
}

fn check_multidomain_taylor_policy(
    seed: u8,
    policy: RestoringBeamPolicy,
    products: &[ProductKind],
    outlier_shape: [usize; 2],
) {
    let domains = vec![
        ImageDomainSpec::new(
            ImageDomainRole::Main,
            ImageShape::new(SHAPE[0], SHAPE[1]),
            common::continuum::two_domain_main_direction(),
            FacetLayout::Single,
            common::continuum::axes(),
        ),
        ImageDomainSpec::new(
            ImageDomainRole::Outlier("large".into()),
            ImageShape::new(outlier_shape[0], outlier_shape[1]),
            outlier_direction(outlier_shape),
            FacetLayout::Single,
            common::continuum::axes(),
        ),
    ];
    let problem = common::continuum::continuum_problem_with_domains_and_reconstruction(
        seed,
        products,
        policy,
        InstrumentResponse::Scalar,
        ReconstructionBasis::Taylor { terms: 2 },
        ReconstructionAlgorithm::Mtmfs {
            scales_px: vec![0.0],
            small_scale_bias: 0.0,
        },
        1,
        [1.4e9, 1.0e6],
        domains,
    );
    let scene = Scene::new(&problem)
        .with_point(0, CENTRE, &[1.0, -0.5])
        .with_point(1, [6, 5], &[0.8, 0.3]);
    let completion = two_cycle_round(
        &problem,
        &scene,
        vec![
            ModelDeltaTerm::new(
                ModelCell::new(0, 0, 0, CENTRE),
                ModelValue::new(0.75).unwrap(),
            ),
            ModelDeltaTerm::new(
                ModelCell::new(1, 0, 0, [6, 5]),
                ModelValue::new(0.6).unwrap(),
            ),
        ],
    );
    let inputs = ContinuumProductInputs::from_major_cycle(&problem, &completion);
    let controls = ContinuumProductControls::default()
        .with_primary_beam_model(AnalyticPrimaryBeamModel::CasaEvlaCommon);
    let planned = PlannedContinuumGeneration::new(&inputs, &controls).unwrap();
    let storage = full_window(&planned);
    let output = ImageOutput::for_problem(&problem);

    let planned_demand = planned.planned_demand(&problem, storage, &output).unwrap();
    let actual_demand = planned.demand(&inputs, storage, &output).unwrap();
    assert_eq!(planned_demand, actual_demand, "policy={policy:?}");

    let published = produce_continuum_members(&planned, &inputs, storage, &(), &output).unwrap();
    assert_eq!(
        common::retained_metadata_bytes(&published),
        planned_demand.retained_metadata_bytes(),
        "retained metadata bytes for {policy:?}"
    );
    let collected = GeneratedProducts::from_output(&planned, &published, &output);
    assert_eq!(collected.members().len(), planned.members().len());
    for (domain_role, expected_cells) in [
        (ImageDomainRole::Main, SHAPE[0] * SHAPE[1]),
        (
            ImageDomainRole::Outlier("large".into()),
            outlier_shape[0] * outlier_shape[1],
        ),
    ] {
        for suffix in [".psf.tt0", ".residual.tt0"] {
            let member = collected
                .members()
                .iter()
                .find(|m| m.contract().axes().domain() == &domain_role && m.name() == suffix)
                .unwrap_or_else(|| panic!("missing domain {domain_role:?} {suffix}"));
            assert_eq!(member.payload().len(), expected_cells);
            assert!(member.payload().iter().all(|v| v.is_finite()));
        }
    }
}

#[test]
fn multidomain_taylor_products_match_planned_demand_and_retained_metadata() {
    let outlier_shape = [12, 10];
    let restored_products = [
        ProductKind::Psf,
        ProductKind::Residual,
        ProductKind::Model,
        ProductKind::RestoredImage,
        ProductKind::SumWeights,
        ProductKind::Weight,
        ProductKind::PrimaryBeam,
        ProductKind::TaylorTerms,
        ProductKind::SpectralIndex,
        ProductKind::SpectralIndexError,
        ProductKind::Beam,
    ];
    let dirty_products = [
        ProductKind::Psf,
        ProductKind::Residual,
        ProductKind::Model,
        ProductKind::SumWeights,
        ProductKind::Weight,
        ProductKind::PrimaryBeam,
        ProductKind::TaylorTerms,
    ];
    let fixed_beam = casa_imaging_model::FixedRestoringBeam::new(4.0e-6, 3.0e-6, 0.0).unwrap();
    for (seed, policy, products) in [
        (221, RestoringBeamPolicy::Common, &restored_products[..]),
        (
            222,
            RestoringBeamPolicy::Fixed(fixed_beam),
            &restored_products[..],
        ),
        (223, RestoringBeamPolicy::PerPlane, &restored_products[..]),
        (224, RestoringBeamPolicy::None, &dirty_products[..]),
    ] {
        check_multidomain_taylor_policy(seed, policy, products, outlier_shape);
    }
}
