// SPDX-License-Identifier: LGPL-3.0-or-later

use casa_imaging::{
    BackendChoice, BackendRequest, GridPrecision, HostResources,
    availability::{ImplementationUnavailable, Unsupported, check, resolve_backend},
};
use casa_imaging_model::{
    AwProjectionContract, AxisOrder, CentreLaws, CompiledProblem, DeclaredInnerProducts,
    DirectionCoordinateSpec, DirectionFrame, DomainGridderOverride, DopplerConvention, FacetLayout,
    FiniteValuePolicy, FrequencyFrame, GeometryInput, ImageAxis, ImageDomainRole, ImageDomainSpec,
    ImageShape, InstrumentModel, InstrumentResponse, MeasurementEquationContract,
    MissingPointingPolicy, ModelColumnWrite, ModelInnerProduct, NumericPrecision, NumericalStage,
    NumericsContract, ObservationPointingLaw, ObservationTransactionRequirements, PhaseCentreLaw,
    PointingCentreLaw, PointingDirectionColumn, PointingDirectionSemantic, PointingExtrapolation,
    PointingInterpolation, PointingTimeSampling, PolarizationContract, PolarizationCoordinate,
    ProblemInput, ProblemSpecification, ProductKind, ProductNormalization, ProductRequirements,
    Projection, ReconstructionAlgorithm, ReconstructionBasis, ReconstructionContract,
    ReconstructionControls, ReductionPolicy, RequiredCapability, RestFrequency,
    RestoringBeamPolicy, ScientificContract, SkyDirection, SpectralContract,
    SpectralCoordinateSpec, SpectralCoupling, SpectralFrameAnchor, SpectralSamplingLaw,
    SpectralWcs, StageErrorBudget, UvwCoordinateLaw, VisibilityInnerProduct, WProjectionContract,
    WeightDensityScope, WeightingContract, WeightingScheme, compile,
};

#[allow(unused_imports)]
use crate::common;

/// A host with one core, a gibibyte free and a Metal device or not.
const fn host(metal: bool) -> HostResources {
    HostResources {
        threads: 1,
        performance_cores: 1,
        available_memory: 1 << 30,
        metal,
    }
}

/// The CPU backend at the default precision.
fn on_cpu(problem: &CompiledProblem) -> Result<(), ImplementationUnavailable> {
    check(problem, BackendChoice::Cpu, None, &host(false))
}

fn assert_exactly_unsupported<const N: usize>(
    outcome: Result<(), ImplementationUnavailable>,
    expected: [Unsupported; N],
) {
    let error = outcome.expect_err("the installed implementation must refuse");
    let mut expected = expected.to_vec();
    expected.sort_unstable();
    assert_eq!(error.unsupported(), expected);
}

fn product_validity() -> casa_imaging_model::ProductValidityPolicies {
    casa_imaging_model::ProductValidityPolicies::new(
        casa_imaging_model::PrimaryBeamValidityPolicy::new(
            0.2,
            casa_imaging_model::ProductSupportComparison::StrictlyGreater,
            casa_imaging_model::ProductBlankingPolicy::Zero,
        )
        .expect("valid PB policy"),
        casa_imaging_model::TaylorValidityPolicy::new(
            casa_imaging_model::TaylorSupportReference::PrincipalResidualTaylor0PositiveMaximum,
            0.1,
            casa_imaging_model::ProductSupportComparison::StrictlyGreater,
            casa_imaging_model::ProductBlankingPolicy::Zero,
        )
        .expect("valid Taylor policy"),
    )
}

#[test]
fn the_major_cycle_pass_accepts_its_compiled_contract() {
    on_cpu(&ProblemFixture::standard().compile()).expect("installed major-cycle pass contract");
}

#[test]
fn moving_source_is_available_through_selected_observation_geometry() {
    let problem = ProblemFixture {
        phase_centre: PhaseCentreLaw::Ephemeris("Mars".to_string()),
        ..ProblemFixture::standard()
    }
    .compile();
    on_cpu(&problem)
        .expect("moving-source geometry is evaluated by selected observation traversal");
}

/// A Taylor basis reconstructs a family per polarization, as CASA's
/// `SDAlgorithmMSMFS` cleans one Stokes plane at a time
/// (`test_stokes_mtmfs_Q`, `test_stokes_weighting`).
#[test]
fn a_taylor_basis_reconstructs_any_polarization() {
    for coordinates in [
        vec![PolarizationCoordinate::StokesQ],
        vec![PolarizationCoordinate::CircularRl],
        vec![
            PolarizationCoordinate::StokesI,
            PolarizationCoordinate::StokesQ,
            PolarizationCoordinate::StokesU,
            PolarizationCoordinate::StokesV,
        ],
    ] {
        for terms in [1, 2] {
            let problem = ProblemFixture {
                basis: ReconstructionBasis::Taylor { terms },
                algorithm: ReconstructionAlgorithm::Mtmfs {
                    scales_px: vec![0.0],
                    small_scale_bias: 0.0,
                },
                polarizations: coordinates.clone(),
                ..ProblemFixture::standard()
            }
            .compile();
            assert!(on_cpu(&problem).is_ok(), "{terms} terms of {coordinates:?}");
        }
    }
}

/// Standard, mosaic and W-projection kernels image polarized Taylor families.
#[test]
fn a_polarized_taylor_basis_grids_with_standard_mosaic_and_w_kernels() {
    let taylor = |polarizations: Vec<PolarizationCoordinate>| ProblemFixture {
        basis: ReconstructionBasis::Taylor { terms: 2 },
        algorithm: ReconstructionAlgorithm::Mtmfs {
            scales_px: vec![0.0],
            small_scale_bias: 0.0,
        },
        polarizations,
        ..ProblemFixture::standard()
    };
    let mosaic = |polarizations| {
        let mut fixture = taylor(polarizations)
            .with_primary_beam(InstrumentModel::CasaAlmaAcaHeterogeneousInterferometricResponseV1);
        fixture.uvw = UvwCoordinateLaw::MosaicPhaseTrackingCentre;
        fixture.products.push(ProductKind::Sensitivity);
        fixture
    };
    for polarizations in [
        vec![PolarizationCoordinate::StokesQ],
        vec![
            PolarizationCoordinate::StokesI,
            PolarizationCoordinate::StokesV,
        ],
    ] {
        let mut w = taylor(polarizations.clone());
        w.measurement_equation = w
            .measurement_equation
            .with_w_projection(WProjectionContract::new(100.0, None).expect("W contract"));
        on_cpu(&mosaic(polarizations).compile()).expect("a polarized mosaic Taylor basis runs");
        on_cpu(&w.compile()).expect("a polarized W-projection Taylor basis runs");
    }
    on_cpu(&mosaic(vec![PolarizationCoordinate::StokesI]).compile())
        .expect("a Stokes I mosaic Taylor basis runs");
}

#[test]
fn a_taylor_basis_supports_outliers() {
    let taylor = || ProblemFixture {
        basis: ReconstructionBasis::Taylor { terms: 2 },
        algorithm: ReconstructionAlgorithm::Mtmfs {
            scales_px: vec![0.0],
            small_scale_bias: 0.0,
        },
        ..ProblemFixture::standard()
    };
    assert!(on_cpu(&taylor().compile()).is_ok());
    let problem = ProblemFixture {
        outlier: true,
        ..taylor()
    }
    .compile();
    assert!(on_cpu(&problem).is_ok());
}

#[test]
fn standard_main_with_wproject_outlier_runs_on_cpu_only() {
    let contract = WProjectionContract::new(100.0, None).expect("W contract");
    let problem = ProblemFixture {
        outlier: true,
        outlier_gridder: DomainGridderOverride::WProjection(contract),
        ..ProblemFixture::standard()
    }
    .compile();
    assert!(on_cpu(&problem).is_ok());
    assert_exactly_unsupported(
        check(&problem, BackendChoice::Metal, None, &host(true)),
        [Unsupported::KernelSetOnMetal],
    );
}

#[test]
fn single_domain_w_projection_accepts_an_explicit_metal_request() {
    let mut fixture = ProblemFixture::standard();
    fixture.measurement_equation = fixture
        .measurement_equation
        .with_w_projection(WProjectionContract::new(100.0, None).expect("W contract"));
    let problem = fixture.compile();
    on_cpu(&problem).expect("W projection runs with its W-planes set");
    check(&problem, BackendChoice::Metal, None, &host(true)).expect("W planes on Metal");
    assert_exactly_unsupported(
        check(
            &problem,
            BackendChoice::Metal,
            Some(GridPrecision::F64),
            &host(true),
        ),
        [Unsupported::F64GridsOnMetal],
    );
}

#[test]
fn aw_projection_runs_on_cpu_and_explicit_metal() {
    let mut fixture =
        ProblemFixture::standard().with_primary_beam(InstrumentModel::CasaEvlaWidebandAwV1);
    fixture.measurement_equation = fixture.measurement_equation.with_aw_projection(
        AwProjectionContract::new(
            12_500.0,
            std::num::NonZeroUsize::new(32).expect("W planes"),
            true,
            false,
            true,
            true,
            false,
            [300.0, 30.0],
            5.0,
            5.0,
        )
        .expect("AW contract"),
    );
    fixture.products.push(ProductKind::Weight);
    let cube = ProblemFixture {
        basis: ReconstructionBasis::ChannelLocal { channels: 1 },
        measurement_equation: fixture.measurement_equation,
        products: fixture.products.clone(),
        ..ProblemFixture::standard().with_primary_beam(InstrumentModel::CasaEvlaWidebandAwV1)
    };
    let square_cells = fixture.image.1;
    let non_square = ProblemFixture {
        image: ([512, 256], square_cells),
        measurement_equation: fixture.measurement_equation,
        products: fixture.products.clone(),
        ..ProblemFixture::standard().with_primary_beam(InstrumentModel::CasaEvlaWidebandAwV1)
    };
    let unequal_cells = ProblemFixture {
        image: ([512, 512], [square_cells[0], 0.75 * square_cells[1]]),
        measurement_equation: fixture.measurement_equation,
        products: fixture.products.clone(),
        ..ProblemFixture::standard().with_primary_beam(InstrumentModel::CasaEvlaWidebandAwV1)
    };
    let polarized_taylor = |fixture| ProblemFixture {
        basis: ReconstructionBasis::Taylor { terms: 2 },
        algorithm: ReconstructionAlgorithm::Mtmfs {
            scales_px: vec![0.0],
            small_scale_bias: 0.0,
        },
        polarizations: vec![
            PolarizationCoordinate::StokesI,
            PolarizationCoordinate::StokesV,
        ],
        ..fixture
    };
    let aw_taylor = polarized_taylor(ProblemFixture {
        measurement_equation: fixture.measurement_equation,
        products: fixture.products.clone(),
        ..ProblemFixture::standard().with_primary_beam(InstrumentModel::CasaEvlaWidebandAwV1)
    });
    let awp2_taylor = polarized_taylor(ProblemFixture {
        products: fixture.products.clone(),
        ..ProblemFixture::standard().with_primary_beam(InstrumentModel::CasaVlaAwplpg)
    });
    let awp2 = ProblemFixture::standard().with_primary_beam(InstrumentModel::CasaVlaAwplpg);
    for case in [fixture, aw_taylor, cube, awp2] {
        let problem = case.compile();
        on_cpu(&problem).expect("AW projection runs with its catalog and sensitivity");
        check(&problem, BackendChoice::Metal, None, &host(true))
            .expect("single-domain AW on Metal");
        assert_eq!(
            resolve_backend(&problem, BackendRequest::Auto, None, &host(true)),
            BackendChoice::Cpu
        );
    }
    assert_exactly_unsupported(
        on_cpu(&awp2_taylor.compile()),
        [Unsupported::PolarizedTaylorKernelSet],
    );

    // Its convolution functions are laid out on one axis (#841 Phase 6b).
    for problem in [non_square, unequal_cells] {
        assert_exactly_unsupported(
            on_cpu(&problem.compile()),
            [Unsupported::NonSquareAwProjection],
        );
    }
}

/// #841 Phase 6b: the standard gridder images a non-square image of
/// non-square cells.
#[test]
fn the_standard_gridder_images_any_shape_and_cell() {
    let fixture = ProblemFixture {
        image: ([512, 256], [4.848_136_811_095_36e-6, 3.6e-6]),
        ..ProblemFixture::standard()
    };
    on_cpu(&fixture.compile()).expect("a non-square standard image");
}

#[test]
fn mosaic_runs_on_the_cpu_pass_and_on_metal() {
    let mut fixture = ProblemFixture::standard()
        .with_primary_beam(InstrumentModel::CasaAlmaAcaHeterogeneousInterferometricResponseV1);
    fixture.uvw = UvwCoordinateLaw::MosaicPhaseTrackingCentre;
    fixture.products.push(ProductKind::Sensitivity);
    let problem = fixture.compile();
    on_cpu(&problem).expect("mosaic runs with its primary-beam set and sensitivity image");
    // #787: Metal grids the mosaic set, in f32, its weight image summed
    // by contribution first (#792).
    check(&problem, BackendChoice::Metal, None, &host(true)).expect("mosaic runs on Metal");
    assert_exactly_unsupported(
        check(
            &problem,
            BackendChoice::Metal,
            Some(GridPrecision::F64),
            &host(true),
        ),
        [Unsupported::F64GridsOnMetal],
    );
}

/// Metal runs the standard set in `f32` on a host with a device, and is
/// refused without one or for `f64` grids, each reason named. The mosaic
/// set runs there too (`mosaic_runs_on_the_cpu_pass_and_on_metal`); W and
/// AW are refused in their own laws.
#[test]
fn metal_needs_a_device_and_single_precision() {
    let problem = ProblemFixture::standard().compile();
    check(&problem, BackendChoice::Metal, None, &host(true))
        .expect("standard gridding on a Metal device");
    check(
        &problem,
        BackendChoice::Metal,
        Some(GridPrecision::F32),
        &host(true),
    )
    .expect("explicit f32 grids on a Metal device");
    assert_exactly_unsupported(
        check(&problem, BackendChoice::Metal, None, &host(false)),
        [Unsupported::NoMetalDevice],
    );
    assert_exactly_unsupported(
        check(
            &problem,
            BackendChoice::Metal,
            Some(GridPrecision::F64),
            &host(false),
        ),
        [Unsupported::NoMetalDevice, Unsupported::F64GridsOnMetal],
    );
    check(
        &problem,
        BackendChoice::Cpu,
        Some(GridPrecision::F64),
        &host(true),
    )
    .expect("the CPU grids in either precision");
}

fn assert_auto_metal(problem: &CompiledProblem) {
    assert_eq!(
        resolve_backend(problem, BackendRequest::Auto, None, &host(true)),
        BackendChoice::Metal
    );
    assert_eq!(
        resolve_backend(problem, BackendRequest::Auto, None, &host(false)),
        BackendChoice::Cpu
    );
}

fn assert_auto_cpu(problem: &CompiledProblem) {
    assert_eq!(
        resolve_backend(problem, BackendRequest::Auto, None, &host(true)),
        BackendChoice::Cpu
    );
}

fn full_stokes() -> Vec<PolarizationCoordinate> {
    vec![
        PolarizationCoordinate::StokesI,
        PolarizationCoordinate::StokesQ,
        PolarizationCoordinate::StokesU,
        PolarizationCoordinate::StokesV,
    ]
}

fn with_w_projection(mut fixture: ProblemFixture) -> ProblemFixture {
    fixture.measurement_equation = fixture
        .measurement_equation
        .with_w_projection(WProjectionContract::new(100.0, None).expect("W contract"));
    fixture
}

fn mosaic_fixture() -> ProblemFixture {
    let mut fixture = ProblemFixture::standard()
        .with_primary_beam(InstrumentModel::CasaAlmaAcaHeterogeneousInterferometricResponseV1);
    fixture.uvw = UvwCoordinateLaw::MosaicPhaseTrackingCentre;
    fixture.products.push(ProductKind::Sensitivity);
    fixture
}

fn assert_auto_wide_field_and_mosaic_routes() {
    use BackendChoice::Metal;

    let w_constant = with_w_projection(ProblemFixture::standard()).compile();
    assert_auto_metal(&w_constant);
    let asked_w = resolve_backend(&w_constant, BackendRequest::Gpu, None, &host(true));
    assert_eq!(asked_w, Metal);
    check(&w_constant, asked_w, None, &host(true)).expect("wproject constant on explicit Metal");

    assert_auto_metal(
        &with_w_projection(ProblemFixture {
            model_column_write: ModelColumnWrite::SelectedSamples,
            ..ProblemFixture::standard()
        })
        .compile(),
    );
    let w_taylor_write = with_w_projection(ProblemFixture {
        basis: ReconstructionBasis::Taylor { terms: 2 },
        algorithm: ReconstructionAlgorithm::Mtmfs {
            scales_px: vec![0.0],
            small_scale_bias: 0.0,
        },
        weighting: WeightingScheme::Briggs { robust: 0.5 },
        model_column_write: ModelColumnWrite::SelectedSamples,
        ..ProblemFixture::standard()
    })
    .compile();
    assert_auto_metal(&w_taylor_write);
    let asked_w_mtmfs = resolve_backend(&w_taylor_write, BackendRequest::Gpu, None, &host(true));
    assert_eq!(asked_w_mtmfs, Metal);
    check(&w_taylor_write, asked_w_mtmfs, None, &host(true))
        .expect("wproject MT-MFS savemodel on explicit Metal");

    assert_auto_cpu(
        &with_w_projection(ProblemFixture {
            polarizations: full_stokes(),
            ..ProblemFixture::standard()
        })
        .compile(),
    );

    let mosaic = mosaic_fixture().compile();
    assert_auto_metal(&mosaic);
    let asked = resolve_backend(&mosaic, BackendRequest::Gpu, None, &host(true));
    assert_eq!(asked, Metal);
    check(&mosaic, asked, None, &host(true)).expect("mosaic on Metal");
    let mut conj_mosaic = mosaic_fixture();
    conj_mosaic.measurement_equation = conj_mosaic
        .measurement_equation
        .with_mosaic_conjugate_beams();
    assert_auto_cpu(&conj_mosaic.compile());
    let mut mosaic_write = mosaic_fixture();
    mosaic_write.weighting = WeightingScheme::Briggs { robust: 0.5 };
    mosaic_write.algorithm = ReconstructionAlgorithm::Multiscale {
        scales_px: vec![0.0, 5.0],
        small_scale_bias: 0.9,
    };
    mosaic_write.model_column_write = ModelColumnWrite::SelectedSamples;
    assert_auto_metal(&mosaic_write.compile());

    let mut aw =
        ProblemFixture::standard().with_primary_beam(InstrumentModel::CasaEvlaWidebandAwV1);
    aw.measurement_equation = aw.measurement_equation.with_aw_projection(
        AwProjectionContract::new(
            12_500.0,
            std::num::NonZeroUsize::new(32).expect("W planes"),
            true,
            false,
            true,
            true,
            false,
            [300.0, 30.0],
            5.0,
            5.0,
        )
        .expect("AW contract"),
    );
    aw.products.push(ProductKind::Weight);
    assert_auto_cpu(&aw.compile());
    assert_auto_cpu(
        &ProblemFixture::standard()
            .with_primary_beam(InstrumentModel::CasaVlaAwplpg)
            .compile(),
    );
}

/// `backend = auto` takes the GPU for what it runs and the T1 Metal laws
/// compare with the CPU, and the CPU otherwise. `cpu` and `gpu` are
/// taken as asked, and a `gpu`
/// request the GPU cannot run is refused by the gate.
#[test]
fn auto_takes_the_gpu_where_it_runs_the_problem_and_the_cpu_otherwise() {
    use BackendChoice::{Cpu, Metal};
    let resolve = |problem: &CompiledProblem, requested, precision, metal| {
        resolve_backend(problem, requested, precision, &host(metal))
    };

    let standard = ProblemFixture::standard().compile();
    assert_auto_metal(&standard);
    assert_eq!(
        resolve(
            &standard,
            BackendRequest::Auto,
            Some(GridPrecision::F32),
            true,
        ),
        Metal
    );
    assert_eq!(
        resolve(
            &standard,
            BackendRequest::Auto,
            Some(GridPrecision::F64),
            true,
        ),
        Cpu
    );
    assert_eq!(resolve(&standard, BackendRequest::Cpu, None, true), Cpu);
    assert_eq!(resolve(&standard, BackendRequest::Gpu, None, false), Metal);

    let taylor = ProblemFixture {
        basis: ReconstructionBasis::Taylor { terms: 2 },
        algorithm: ReconstructionAlgorithm::Mtmfs {
            scales_px: vec![0.0],
            small_scale_bias: 0.0,
        },
        ..ProblemFixture::standard()
    };
    assert_auto_metal(&taylor.compile());
    let faceted = ProblemFixture {
        facets: FacetLayout::Regular {
            columns: 2,
            rows: 2,
        },
        ..ProblemFixture::standard()
    };
    assert_auto_metal(&faceted.compile());

    assert_auto_cpu(
        &ProblemFixture {
            outlier: true,
            ..ProblemFixture::standard()
        }
        .compile(),
    );
    assert_auto_metal(
        &ProblemFixture {
            outlier: true,
            algorithm: ReconstructionAlgorithm::Hogbom,
            ..ProblemFixture::standard()
        }
        .compile(),
    );
    // Multi-domain GPU auto-routing obeys the capability-driven working-set
    // budget: the same outlier problem routes to GPU on M4/M2 budgets and
    // falls back cleanly to CPU on a small-VRAM device.
    let multi_domain_outlier = ProblemFixture {
        outlier: true,
        algorithm: ReconstructionAlgorithm::Hogbom,
        ..ProblemFixture::standard()
    }
    .compile();
    assert_eq!(
        casa_imaging::availability::resolve_backend_with_capabilities(
            &multi_domain_outlier,
            BackendRequest::Auto,
            None,
            &host(true),
            Some(casa_imaging_operator::DeviceCapabilities::APPLE_M4_REFERENCE),
        ),
        Metal
    );
    let tiny_vram = casa_imaging_operator::DeviceCapabilities {
        unified_memory: false,
        max_working_set_bytes: 128 << 20,
        ..casa_imaging_operator::DeviceCapabilities::APPLE_M4_REFERENCE
    };
    assert_eq!(
        casa_imaging::availability::resolve_backend_with_capabilities(
            &multi_domain_outlier,
            BackendRequest::Auto,
            None,
            &host(true),
            Some(tiny_vram),
        ),
        Cpu
    );
    for coordinate in [
        PolarizationCoordinate::StokesQ,
        PolarizationCoordinate::CircularRl,
    ] {
        let polarized = ProblemFixture {
            polarizations: vec![coordinate],
            ..ProblemFixture::standard()
        }
        .compile();
        assert_auto_cpu(&polarized);
        assert_eq!(resolve(&polarized, BackendRequest::Gpu, None, true), Metal);
    }

    let model_write = ProblemFixture {
        model_column_write: ModelColumnWrite::SelectedSamples,
        ..ProblemFixture::standard()
    }
    .compile();
    assert!(
        !model_write
            .observation_transaction()
            .write_set()
            .visibility_columns()
            .is_empty()
    );
    assert_auto_metal(&model_write);
    assert_auto_metal(
        &ProblemFixture {
            basis: ReconstructionBasis::Taylor { terms: 2 },
            algorithm: ReconstructionAlgorithm::Mtmfs {
                scales_px: vec![0.0, 5.0],
                small_scale_bias: 0.6,
            },
            weighting: WeightingScheme::Briggs { robust: 0.5 },
            model_column_write: ModelColumnWrite::SelectedSamples,
            ..ProblemFixture::standard()
        }
        .compile(),
    );
    assert_auto_metal(
        &ProblemFixture {
            algorithm: ReconstructionAlgorithm::Hogbom,
            polarizations: full_stokes(),
            ..ProblemFixture::standard()
        }
        .compile(),
    );
    let iquv_hogbom_write = ProblemFixture {
        algorithm: ReconstructionAlgorithm::Hogbom,
        polarizations: full_stokes(),
        model_column_write: ModelColumnWrite::SelectedSamples,
        ..ProblemFixture::standard()
    }
    .compile();
    assert_auto_metal(&iquv_hogbom_write);
    assert_eq!(
        resolve(&iquv_hogbom_write, BackendRequest::Gpu, None, true),
        Metal
    );
    check(&iquv_hogbom_write, Metal, None, &host(true))
        .expect("IQUV Hogbom savemodel on explicit Metal");
    assert_auto_metal(
        &ProblemFixture {
            basis: ReconstructionBasis::ChannelLocal { channels: 1 },
            sampling: SpectralSamplingLaw::NEAREST,
            weighting: WeightingScheme::Briggs { robust: 0.5 },
            algorithm: ReconstructionAlgorithm::Multiscale {
                scales_px: vec![0.0, 6.0],
                small_scale_bias: 0.6,
            },
            polarizations: full_stokes(),
            ..ProblemFixture::standard()
        }
        .compile(),
    );
    let iquv_taylor_write = ProblemFixture {
        basis: ReconstructionBasis::Taylor { terms: 2 },
        algorithm: ReconstructionAlgorithm::Mtmfs {
            scales_px: vec![0.0, 6.0],
            small_scale_bias: 0.6,
        },
        weighting: WeightingScheme::Briggs { robust: 0.5 },
        polarizations: full_stokes(),
        model_column_write: ModelColumnWrite::SelectedSamples,
        ..ProblemFixture::standard()
    }
    .compile();
    assert_auto_metal(&iquv_taylor_write);
    assert_eq!(
        resolve(&iquv_taylor_write, BackendRequest::Gpu, None, true),
        Metal
    );
    check(&iquv_taylor_write, Metal, None, &host(true))
        .expect("IQUV MT-MFS savemodel on explicit Metal");
    assert_auto_wide_field_and_mosaic_routes();
}

/// Constant-basis facets run with the standard or W kernel set, and
/// natural or Briggs Stokes I Taylor facets use the standard set (#1063).
#[test]
fn facets_admit_standard_continuum_and_bounded_w_and_taylor_modes() {
    let faceted = || ProblemFixture {
        facets: FacetLayout::Regular {
            columns: 2,
            rows: 2,
        },
        ..ProblemFixture::standard()
    };
    let problem = faceted().compile();
    assert!(
        problem
            .required_capabilities()
            .contains(&RequiredCapability::FacetedGeometry)
    );
    on_cpu(&problem).expect("standard facets on the CPU");
    check(&problem, BackendChoice::Metal, None, &host(true)).expect("standard facets on Metal");
    let taylor = || ProblemFixture {
        basis: ReconstructionBasis::Taylor { terms: 2 },
        algorithm: ReconstructionAlgorithm::Mtmfs {
            scales_px: vec![0.0],
            small_scale_bias: 0.0,
        },
        ..faceted()
    };
    on_cpu(&taylor().compile()).expect("standard natural Stokes I Taylor facets");
    let briggs_taylor = ProblemFixture {
        weighting: WeightingScheme::Briggs { robust: 0.5 },
        ..taylor()
    };
    on_cpu(&briggs_taylor.compile()).expect("standard Briggs Stokes I Taylor facets");
    use PolarizationCoordinate::{StokesI, StokesQ, StokesU, StokesV};
    let full_stokes_taylor = || ProblemFixture {
        polarizations: vec![StokesI, StokesQ, StokesU, StokesV],
        ..taylor()
    };
    on_cpu(&full_stokes_taylor().compile()).expect("standard natural Stokes IQUV Taylor facets");
    let unverified = [
        ProblemFixture {
            basis: ReconstructionBasis::Taylor { terms: 3 },
            ..taylor()
        },
        ProblemFixture {
            weighting: WeightingScheme::Uniform,
            ..taylor()
        },
        ProblemFixture {
            weighting: WeightingScheme::Briggs { robust: 0.5 },
            ..full_stokes_taylor()
        },
        ProblemFixture {
            polarizations: vec![
                PolarizationCoordinate::StokesI,
                PolarizationCoordinate::StokesQ,
            ],
            ..taylor()
        },
    ];
    for fixture in unverified {
        assert_exactly_unsupported(on_cpu(&fixture.compile()), [Unsupported::FacetedBasis]);
    }
    let cube = || ProblemFixture {
        basis: ReconstructionBasis::ChannelLocal { channels: 1 },
        sampling: SpectralSamplingLaw::NEAREST,
        ..faceted()
    };
    on_cpu(&cube().compile()).expect("standard natural Stokes I nearest cube facets");
    let unverified_cube = ProblemFixture {
        weighting: WeightingScheme::Uniform,
        ..cube()
    };
    assert_exactly_unsupported(
        on_cpu(&unverified_cube.compile()),
        [Unsupported::FacetedBasis],
    );
    let mut w = faceted();
    w.measurement_equation = w.measurement_equation.with_w_projection(
        WProjectionContract::new(100.0, std::num::NonZeroUsize::new(4)).expect("W contract"),
    );
    on_cpu(&w.compile()).expect("W-projection facets on CPU");
    let mut aw = faceted().with_primary_beam(InstrumentModel::CasaEvlaWidebandAwV1);
    aw.measurement_equation = aw.measurement_equation.with_aw_projection(
        AwProjectionContract::new(
            12_500.0,
            std::num::NonZeroUsize::new(32).unwrap(),
            true,
            false,
            true,
            true,
            false,
            [300.0, 30.0],
            5.0,
            5.0,
        )
        .unwrap(),
    );
    aw.products.push(ProductKind::Weight);
    assert_exactly_unsupported(on_cpu(&aw.compile()), [Unsupported::FacetedKernelSet]);
}

/// The public compiled capability report has the same W-facet scope as
/// the validated application request (#1063).
#[test]
fn w_facet_availability_refuses_unverified_compiled_modes() {
    let base = || {
        let mut fixture = ProblemFixture {
            facets: FacetLayout::Regular {
                columns: 2,
                rows: 2,
            },
            ..ProblemFixture::standard()
        };
        fixture.measurement_equation = fixture.measurement_equation.with_w_projection(
            WProjectionContract::new(100.0, std::num::NonZeroUsize::new(4)).unwrap(),
        );
        fixture
    };
    on_cpu(&base().compile()).expect("natural W facets");
    let mut uniform = base();
    uniform.weighting = WeightingScheme::Uniform;
    on_cpu(&uniform.compile()).expect("uniform W facets");
    let mut superuniform = base();
    superuniform.weighting = WeightingScheme::Uniform;
    superuniform.density_cells =
        casa_imaging_model::DensityCells::Box(std::num::NonZeroUsize::new(3).unwrap());
    assert_exactly_unsupported(on_cpu(&superuniform.compile()), [Unsupported::FacetedWMode]);
    let mut response = base();
    response.instrument_model =
        Some(InstrumentModel::CasaAlmaAcaHeterogeneousInterferometricResponseV1);
    response.measurement_equation =
        MeasurementEquationContract::new(InstrumentResponse::PrimaryBeam, inner_products())
            .with_w_projection(
                WProjectionContract::new(100.0, std::num::NonZeroUsize::new(4)).unwrap(),
            );
    assert_exactly_unsupported(on_cpu(&response.compile()), [Unsupported::FacetedWMode]);
    let mut automatic = base();
    automatic.measurement_equation =
        MeasurementEquationContract::new(InstrumentResponse::Scalar, inner_products())
            .with_w_projection(WProjectionContract::new(100.0, None).unwrap());
    assert_exactly_unsupported(on_cpu(&automatic.compile()), [Unsupported::FacetedWMode]);
    let mut clark = base();
    clark.algorithm = ReconstructionAlgorithm::Clark;
    assert_exactly_unsupported(on_cpu(&clark.compile()), [Unsupported::FacetedWMode]);
    let mut briggs = base();
    briggs.weighting = WeightingScheme::Briggs { robust: 0.5 };
    assert_exactly_unsupported(on_cpu(&briggs.compile()), [Unsupported::FacetedWMode]);
    let mut polarized = base();
    polarized
        .polarizations
        .push(PolarizationCoordinate::StokesV);
    assert_exactly_unsupported(on_cpu(&polarized.compile()), [Unsupported::FacetedWMode]);
    let mut outlier = base();
    outlier.outlier = true;
    assert_exactly_unsupported(on_cpu(&outlier.compile()), [Unsupported::FacetedWMode]);
}

#[test]
fn mem_compiled_scope_cannot_bypass_the_task_guard() {
    let mem = || ProblemFixture {
        algorithm: ReconstructionAlgorithm::Mem,
        ..ProblemFixture::standard()
    };
    on_cpu(&mem().compile()).expect("standard Stokes I MEM is available");
    on_cpu(
        &ProblemFixture {
            weighting: WeightingScheme::Briggs { robust: 0.5 },
            ..mem()
        }
        .compile(),
    )
    .expect("Briggs-weighted Stokes I MEM is available");
    for weighting in [
        WeightingScheme::Uniform,
        WeightingScheme::Radial,
        WeightingScheme::BriggsAbsolute {
            robust: 0.5,
            noise_jy: 1.0,
        },
    ] {
        on_cpu(&ProblemFixture { weighting, ..mem() }.compile())
            .unwrap_or_else(|error| panic!("MEM with {weighting:?}: {error}"));
    }
    on_cpu(
        &ProblemFixture {
            model_column_write: ModelColumnWrite::SelectedSamples,
            ..mem()
        }
        .compile(),
    )
    .expect("MEM can write MODEL_DATA");
    on_cpu(
        &ProblemFixture {
            polarizations: vec![PolarizationCoordinate::StokesQ],
            ..ProblemFixture::standard()
        }
        .compile(),
    )
    .expect("other reconstruction algorithms retain their scope");
    let mut w = mem();
    w.measurement_equation = w
        .measurement_equation
        .with_w_projection(WProjectionContract::new(100.0, None).unwrap());
    let cases = [
        ProblemFixture {
            basis: ReconstructionBasis::ChannelLocal { channels: 1 },
            ..mem()
        },
        ProblemFixture {
            polarizations: vec![PolarizationCoordinate::StokesQ],
            ..mem()
        },
        ProblemFixture {
            outlier: true,
            ..mem()
        },
        ProblemFixture {
            facets: FacetLayout::Regular {
                columns: 2,
                rows: 2,
            },
            ..mem()
        },
        ProblemFixture {
            weighting: WeightingScheme::BriggsBandwidthTaper { robust: 0.5 },
            ..mem()
        },
        ProblemFixture {
            sources: 2,
            ..mem()
        },
        mem().with_primary_beam(InstrumentModel::CasaAca7mInterferometricDirectPbV1),
        w,
    ];
    for fixture in cases {
        let result = on_cpu(&fixture.compile()).expect_err("unsupported MEM problem");
        assert!(
            result.unsupported().contains(&Unsupported::MemScope),
            "{result:?}"
        );
    }
}

/// One compiled-problem fixture; [`ProblemFixture::standard`] is a dirty
/// Stokes-I MFS request with a scalar measurement equation.
struct ProblemFixture {
    phase_centre: PhaseCentreLaw,
    basis: ReconstructionBasis,
    sampling: SpectralSamplingLaw,
    algorithm: ReconstructionAlgorithm,
    weighting: WeightingScheme,
    density_cells: casa_imaging_model::DensityCells,
    sources: usize,
    polarizations: Vec<PolarizationCoordinate>,
    uvw: UvwCoordinateLaw,
    facets: FacetLayout,
    measurement_equation: MeasurementEquationContract,
    instrument_model: Option<InstrumentModel>,
    products: Vec<ProductKind>,
    outlier: bool,
    outlier_gridder: DomainGridderOverride,
    model_column_write: ModelColumnWrite,
    /// The main domain's pixels and cell (radians), x then y.
    image: ([usize; 2], [f64; 2]),
}

impl ProblemFixture {
    fn standard() -> Self {
        Self {
            phase_centre: PhaseCentreLaw::Fixed(SkyDirection::new(
                DirectionFrame::J2000,
                1.0,
                -0.5,
            )),
            basis: ReconstructionBasis::Constant,
            sampling: SpectralSamplingLaw::IDENTITY,
            algorithm: ReconstructionAlgorithm::Dirty,
            weighting: WeightingScheme::Natural,
            density_cells: casa_imaging_model::DensityCells::Image,
            sources: 1,
            polarizations: vec![PolarizationCoordinate::StokesI],
            uvw: UvwCoordinateLaw::PhaseTrackingCentre,
            facets: FacetLayout::Single,
            measurement_equation: MeasurementEquationContract::new(
                InstrumentResponse::Scalar,
                inner_products(),
            ),
            instrument_model: None,
            products: vec![ProductKind::Psf],
            outlier: false,
            outlier_gridder: DomainGridderOverride::Inherit,
            model_column_write: ModelColumnWrite::Disabled,
            image: ([512, 512], [4.848_136_811_095_36e-6; 2]),
        }
    }

    /// Bind a direction-dependent primary-beam response to its exact
    /// instrument model.
    fn with_primary_beam(mut self, instrument_model: InstrumentModel) -> Self {
        self.measurement_equation =
            MeasurementEquationContract::new(InstrumentResponse::PrimaryBeam, inner_products());
        self.instrument_model = Some(instrument_model);
        self
    }

    fn compile(self) -> CompiledProblem {
        compile(self.request()).expect("compile availability fixture")
    }

    fn request(self) -> ProblemInput {
        let iteration_budget =
            usize::from(!matches!(self.algorithm, ReconstructionAlgorithm::Dirty));
        let density_scope = if self.weighting.uses_density() {
            WeightDensityScope::GlobalSelection
        } else {
            WeightDensityScope::NotApplicable
        };
        let ([nx, ny], [cell_x, cell_y]) = self.image;
        let direction = DirectionCoordinateSpec::new(
            Projection::Sin,
            SkyDirection::new(DirectionFrame::J2000, 1.0, -0.5),
            [(nx / 2) as f64 - 1.0, (ny / 2) as f64 - 1.0],
            [-cell_x, cell_y],
            [[1.0, 0.0], [0.0, 1.0]],
            [180.0, 0.0],
        );
        let spectral = SpectralCoordinateSpec::new(
            FrequencyFrame::Topocentric,
            FrequencyFrame::Topocentric,
            SpectralFrameAnchor::NotApplicable,
            SpectralWcs::Linear {
                channels: 1,
                reference_pixel: 0.0,
                reference_frequency_hz: 1.4e9,
                increment_hz: 1.0e6,
            },
            RestFrequency::NotApplicable,
            DopplerConvention::NotApplicable,
        );
        let axes = AxisOrder::new([
            ImageAxis::DirectionLongitude,
            ImageAxis::DirectionLatitude,
            ImageAxis::Polarization,
            ImageAxis::Spectral,
        ]);
        let mut domains = vec![ImageDomainSpec::new(
            ImageDomainRole::Main,
            ImageShape::new(nx, ny),
            direction,
            self.facets,
            axes.clone(),
        )];
        if self.outlier {
            domains.push(
                ImageDomainSpec::new(
                    ImageDomainRole::Outlier("east".into()),
                    ImageShape::new(64, 64),
                    DirectionCoordinateSpec::new(
                        Projection::Sin,
                        SkyDirection::new(DirectionFrame::J2000, 1.01, -0.5),
                        [31.0, 31.0],
                        [-4.848_136_811_095_36e-6, 4.848_136_811_095_36e-6],
                        [[1.0, 0.0], [0.0, 1.0]],
                        [180.0, 0.0],
                    ),
                    FacetLayout::Single,
                    axes,
                )
                .with_gridder_override(self.outlier_gridder),
            );
        }
        let geometry = GeometryInput::new(
            domains,
            CentreLaws::new(
                self.phase_centre,
                PointingCentreLaw::Observation(ObservationPointingLaw::new(
                    PointingDirectionColumn::Direction,
                    PointingDirectionSemantic::AntennaBoresight,
                    PointingTimeSampling::VisibilityTimeCentroid,
                    PointingInterpolation::GreatCircleShortestArc,
                    PointingExtrapolation::Reject,
                    MissingPointingPolicy::Reject,
                )),
            ),
            self.uvw,
            spectral,
        );
        let numerics = NumericsContract::new(
            vec![NumericPrecision::F64],
            ReductionPolicy::UnorderedWithinBudget,
            FiniteValuePolicy::RejectUnflaggedInput,
            NumericalStage::ALL
                .into_iter()
                .map(|stage| (stage, StageErrorBudget::new(1.0e-7, 1.0e-3)))
                .collect(),
        );
        let science = ScientificContract::new(
            SpectralContract::new(self.sampling, SpectralCoupling::Independent),
            self.measurement_equation,
        );
        let science = match self.instrument_model {
            Some(model) => science.with_instrument_model(model),
            None => science,
        };
        ProblemInput::new(
            ProblemSpecification::new(
                science,
                ReconstructionContract::new(
                    self.basis,
                    self.algorithm,
                    ReconstructionControls::new(iteration_budget, 1.0, 0.0),
                    PolarizationContract::new(self.polarizations),
                ),
                WeightingContract::new(self.weighting, density_scope)
                    .with_density_cells(self.density_cells),
                ProductRequirements::new(
                    self.products,
                    ProductNormalization::UnitResponse,
                    RestoringBeamPolicy::None,
                    product_validity(),
                ),
                ObservationTransactionRequirements::new(self.model_column_write),
                numerics,
            ),
            geometry,
            observation_with_sources(self.sources),
            common::model_lifecycle(),
        )
    }
}

fn observation_with_sources(count: usize) -> casa_imaging_model::ObservationSnapshot {
    if count == 1 {
        return common::observation();
    }
    use casa_imaging_model::{
        CorrelationProduct, FlagPolicy, IdSelection, IntentSelection, ObservationSelection,
        ObservationSnapshotInput, ObservationSourceInput, ObservationSourceProvenance, PartitionId,
        PartitionSelection, RowSelection, SelectedColumns, SpectralWindowSelection, UvSelection,
        VisibilityColumn, WeightColumn, compile_observation,
    };
    let selection = ObservationSelection::new(
        1,
        RowSelection::new(IdSelection::All, UvSelection::All, IntentSelection::All),
        vec![PartitionSelection::new(
            PartitionId(0),
            0,
            vec![CorrelationProduct::new(0, casa_core::Correlation::I)],
        )],
        vec![SpectralWindowSelection::new(0, vec![0])],
    );
    let sources = (0..count)
        .map(|index| {
            ObservationSourceInput::new(
                ObservationSourceProvenance::new(format!("fixture://store-{index}.ms")),
                selection.clone(),
                SelectedColumns::new(
                    VisibilityColumn::Data,
                    FlagPolicy::FlagOrFlagRow,
                    WeightColumn::Weight,
                ),
                false,
            )
        })
        .collect();
    compile_observation(ObservationSnapshotInput::new(sources)).unwrap()
}

fn inner_products() -> DeclaredInnerProducts {
    DeclaredInnerProducts::new(
        ModelInnerProduct::HermitianEuclidean,
        VisibilityInnerProduct::HermitianEuclidean,
    )
}
