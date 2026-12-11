// SPDX-License-Identifier: LGPL-3.0-or-later

//! The wiring of the analytic primary beam the minor cycle reads (#1078):
//! `AnalyticPrimaryBeam` is the beam the products publish, giving `.pb`'s
//! values where it keeps them and `.pb`'s mask as its support; it refuses
//! the frequencies planning refuses, and is no beam of a mosaic's, whose
//! `.pb` is the weight image's. Both sides form the beam the same way, so
//! these tests check the wiring, not CASA: the beam's values are held to
//! CASA's in `analytic_beam`'s unit tests and by the T1.5 rows.

#[allow(unused_imports)]
use crate::common;
use common::continuum::{
    SHAPE, axes, continuum_problem_with_domains_and_reconstruction,
    continuum_problem_with_reconstruction,
};
use common::synthetic_pass::{Scene, two_cycle_round};
use common::{GeneratedProducts, ImageOutput, full_window};

use casa_imaging_model::{
    DirectionCoordinateSpec, DirectionFrame, DopplerConvention, FacetLayout, FrequencyFrame,
    ImageDomainRole, ImageDomainSpec, ImageShape, InstrumentResponse, ProductKind, Projection,
    ReconstructionAlgorithm, ReconstructionBasis, RestFrequency, RestoringBeamPolicy, SkyDirection,
    SpectralCoordinateSpec, SpectralFrameAnchor, SpectralWcs,
};
use casa_imaging_products::{
    AnalyticPrimaryBeam, AnalyticPrimaryBeamModel, ContinuumProductControls,
    ContinuumProductInputs, PlannedContinuumGeneration, ProductsError, produce_continuum_members,
};

/// The minor cycle and the products are wired to one beam: the support
/// is `.pb`'s mask and the values `.pb`'s where it keeps them.
#[test]
fn the_minor_cycle_and_the_products_share_one_analytic_beam() {
    let problem = continuum_problem_with_reconstruction(
        109,
        &[
            ProductKind::Psf,
            ProductKind::Residual,
            ProductKind::PrimaryBeam,
        ],
        RestoringBeamPolicy::None,
        InstrumentResponse::Scalar,
        ReconstructionBasis::Constant,
        ReconstructionAlgorithm::Dirty,
        1,
    );
    let scene = Scene::new(&problem);
    let amplitudes = vec![1.0; scene.planes()];
    let scene = scene.with_point(0, [SHAPE[0] / 2, SHAPE[1] / 2], &amplitudes);
    let join = two_cycle_round(&problem, &scene, Vec::new());
    let controls = ContinuumProductControls::default()
        .with_primary_beam_model(AnalyticPrimaryBeamModel::CasaEvlaCommon);
    let inputs = ContinuumProductInputs::from_major_cycle(&problem, &join);
    let planned = PlannedContinuumGeneration::new(&inputs, &controls).expect("planned generation");
    let output = ImageOutput::for_problem(&problem);
    let generated =
        produce_continuum_members(&planned, &inputs, full_window(&planned), &(), &output)
            .expect("product generation");
    let published = GeneratedProducts::from_output(&planned, &generated, &output);
    let pb = published
        .members()
        .iter()
        .find(|member| member.name() == ".pb")
        .expect("primary beam");

    let analytic = |model| AnalyticPrimaryBeam::new(&problem, model, None).expect("L band");
    let beam = analytic(AnalyticPrimaryBeamModel::CasaEvlaCommon).expect("an analytic beam");
    let support = beam.support(&ImageDomainRole::Main, 0).expect("support");
    assert_eq!(support, pb.validity());
    let plane = beam.plane(&ImageDomainRole::Main, 0).expect("plane");
    for ((value, published), kept) in plane.iter().zip(pb.payload()).zip(&support) {
        assert_eq!(if *kept { *value } else { 0.0 }, *published);
    }
    assert!(
        analytic(AnalyticPrimaryBeamModel::MosaicSensitivity).is_none(),
        "a mosaic's beam is its weight image's"
    );
}

/// The minor cycle's beam refuses the cube channel planning refuses, past
/// the EVLA's X band.
#[test]
fn the_minor_cycles_beam_refuses_an_unsupported_frequency() {
    let products = [ProductKind::Psf, ProductKind::PrimaryBeam];
    let template = continuum_problem_with_reconstruction(
        111,
        &products,
        RestoringBeamPolicy::None,
        InstrumentResponse::Scalar,
        ReconstructionBasis::ChannelLocal { channels: 2 },
        ReconstructionAlgorithm::Dirty,
        2,
    );
    let problem = continuum_problem_with_domains_and_reconstruction(
        111,
        &products,
        RestoringBeamPolicy::None,
        InstrumentResponse::Scalar,
        ReconstructionBasis::ChannelLocal { channels: 2 },
        ReconstructionAlgorithm::Dirty,
        2,
        [11.880e9, 128.0e6],
        vec![ImageDomainSpec::new(
            ImageDomainRole::Main,
            ImageShape::new(SHAPE[0], SHAPE[1]),
            template.geometry().domains()[0].direction(),
            FacetLayout::Single,
            axes(),
        )],
    );
    let refused =
        AnalyticPrimaryBeam::new(&problem, AnalyticPrimaryBeamModel::CasaEvlaCommon, None)
            .expect_err("past the X band");
    assert!(
        matches!(
            refused,
            ProductsError::UnsupportedPrimaryBeamFrequency {
                model: AnalyticPrimaryBeamModel::CasaEvlaCommon,
                output_channel: 1,
                frequency_hz,
            } if frequency_hz == 12.008e9
        ),
        "{refused:?}"
    );
}

/// An outlier domain with a shifted `domain_spectral` evaluates its primary
/// beam at its own spectral coordinate for both frequency-banded EVLA power
/// laws and channel-0-selected VLA bands.
#[test]
fn outlier_analytic_beam_uses_domain_spectral_coordinate() {
    let wide_direction = DirectionCoordinateSpec::new(
        Projection::Sin,
        SkyDirection::new(DirectionFrame::J2000, 1.0, -0.5),
        [(SHAPE[0] / 2) as f64, (SHAPE[1] / 2) as f64],
        [-1.0e-4, 1.0e-4],
        [[1.0, 0.0], [0.0, 1.0]],
        [180.0, 0.0],
    );
    let spectral_at = |reference_frequency_hz: f64, increment_hz: f64| {
        SpectralCoordinateSpec::new(
            FrequencyFrame::Topocentric,
            FrequencyFrame::Topocentric,
            SpectralFrameAnchor::NotApplicable,
            SpectralWcs::Linear {
                channels: 2,
                reference_pixel: 0.0,
                reference_frequency_hz,
                increment_hz,
            },
            RestFrequency::NotApplicable,
            DopplerConvention::NotApplicable,
        )
    };
    let single_pb = |obs: u8, model: AnalyticPrimaryBeamModel, freq: [f64; 2]| {
        let products = [ProductKind::Psf, ProductKind::PrimaryBeam];
        let problem = continuum_problem_with_domains_and_reconstruction(
            obs,
            &products,
            RestoringBeamPolicy::None,
            InstrumentResponse::Scalar,
            ReconstructionBasis::ChannelLocal { channels: 2 },
            ReconstructionAlgorithm::Dirty,
            2,
            freq,
            vec![ImageDomainSpec::new(
                ImageDomainRole::Main,
                ImageShape::new(SHAPE[0], SHAPE[1]),
                wide_direction,
                FacetLayout::Single,
                axes(),
            )],
        );
        AnalyticPrimaryBeam::new(&problem, model, None)
            .expect("single domain")
            .expect("analytic beam")
            .plane(&ImageDomainRole::Main, 0)
            .expect("single domain PB")
    };
    let multi_domain = |obs: u8, outlier_freq: [f64; 2]| {
        let products = [ProductKind::Psf, ProductKind::PrimaryBeam];
        continuum_problem_with_domains_and_reconstruction(
            obs,
            &products,
            RestoringBeamPolicy::None,
            InstrumentResponse::Scalar,
            ReconstructionBasis::ChannelLocal { channels: 2 },
            ReconstructionAlgorithm::Dirty,
            2,
            [1.4e9, 1.0e6],
            vec![
                ImageDomainSpec::new(
                    ImageDomainRole::Main,
                    ImageShape::new(SHAPE[0], SHAPE[1]),
                    wide_direction,
                    FacetLayout::Single,
                    axes(),
                ),
                ImageDomainSpec::new(
                    ImageDomainRole::Outlier("outlier".to_string()),
                    ImageShape::new(SHAPE[0], SHAPE[1]),
                    wide_direction,
                    FacetLayout::Single,
                    axes(),
                )
                .with_spectral(spectral_at(outlier_freq[0], outlier_freq[1])),
            ],
        )
    };

    let expected_s = single_pb(
        113,
        AnalyticPrimaryBeamModel::CasaEvlaCommon,
        [3.0e9, 1.0e6],
    );
    let s_multi = multi_domain(114, [3.0e9, 1.0e6]);
    let s_beam = AnalyticPrimaryBeam::new(&s_multi, AnalyticPrimaryBeamModel::CasaEvlaCommon, None)
        .expect("valid L+S domains")
        .expect("analytic beam");
    let outlier_role = ImageDomainRole::Outlier("outlier".to_string());
    assert_eq!(
        s_beam.plane(&outlier_role, 0).expect("outlier PB"),
        expected_s
    );
    assert_ne!(
        s_beam.plane(&outlier_role, 0).expect("outlier PB"),
        s_beam.plane(&ImageDomainRole::Main, 0).expect("main PB")
    );

    let expected_vla = single_pb(115, AnalyticPrimaryBeamModel::CasaVlaBand, [20.0e9, 1.0e6]);
    let vla_multi = multi_domain(116, [20.0e9, 1.0e6]);
    let vla_plane =
        AnalyticPrimaryBeam::new(&vla_multi, AnalyticPrimaryBeamModel::CasaVlaBand, None)
            .expect("VLA multi-domain")
            .expect("analytic beam")
            .plane(&outlier_role, 0)
            .expect("VLA outlier PB");
    assert_eq!(vla_plane, expected_vla);
}

/// Out-of-band frequencies on an outlier `domain_spectral` override are
/// rejected by `check_frequencies`.
#[test]
fn outlier_analytic_beam_rejects_out_of_band_domain_spectral() {
    let products = [ProductKind::Psf, ProductKind::PrimaryBeam];
    let wide_direction = DirectionCoordinateSpec::new(
        Projection::Sin,
        SkyDirection::new(DirectionFrame::J2000, 1.0, -0.5),
        [(SHAPE[0] / 2) as f64, (SHAPE[1] / 2) as f64],
        [-1.0e-4, 1.0e-4],
        [[1.0, 0.0], [0.0, 1.0]],
        [180.0, 0.0],
    );
    let invalid_outlier = continuum_problem_with_domains_and_reconstruction(
        117,
        &products,
        RestoringBeamPolicy::None,
        InstrumentResponse::Scalar,
        ReconstructionBasis::ChannelLocal { channels: 2 },
        ReconstructionAlgorithm::Dirty,
        2,
        [1.4e9, 1.0e6],
        vec![
            ImageDomainSpec::new(
                ImageDomainRole::Main,
                ImageShape::new(SHAPE[0], SHAPE[1]),
                wide_direction,
                FacetLayout::Single,
                axes(),
            ),
            ImageDomainSpec::new(
                ImageDomainRole::Outlier("outlier".to_string()),
                ImageShape::new(SHAPE[0], SHAPE[1]),
                wide_direction,
                FacetLayout::Single,
                axes(),
            )
            .with_spectral(SpectralCoordinateSpec::new(
                FrequencyFrame::Topocentric,
                FrequencyFrame::Topocentric,
                SpectralFrameAnchor::NotApplicable,
                SpectralWcs::Linear {
                    channels: 2,
                    reference_pixel: 0.0,
                    reference_frequency_hz: 11.880e9,
                    increment_hz: 128.0e6,
                },
                RestFrequency::NotApplicable,
                DopplerConvention::NotApplicable,
            )),
        ],
    );
    let refused = AnalyticPrimaryBeam::new(
        &invalid_outlier,
        AnalyticPrimaryBeamModel::CasaEvlaCommon,
        None,
    )
    .expect_err("outlier domain past X band");
    assert!(
        matches!(
            refused,
            ProductsError::UnsupportedPrimaryBeamFrequency {
                model: AnalyticPrimaryBeamModel::CasaEvlaCommon,
                output_channel: 1,
                frequency_hz,
            } if frequency_hz == 12.008e9
        ),
        "{refused:?}"
    );
}
