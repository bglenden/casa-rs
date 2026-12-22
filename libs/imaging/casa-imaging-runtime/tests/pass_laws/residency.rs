// SPDX-License-Identifier: LGPL-3.0-or-later
//! Residency: the planned waves fit the budget and equal one resident pass;
//! a policy below one plane is refused at admission; a writing pass hands
//! each row its own prediction; a writing pass in waves and rows wider
//! apart than the planned spacing are typed errors.

use casa_imaging_operator::{
    Basis, CpuBackend, GridPrecision, ModeSet, PlaneRange, PredictionScratch, SpectralAxis,
    SpectralKernel, SpectralResampler, WeightingGeneration,
};
use casa_imaging_runtime::pass::{
    BackendChoice, BlockShape, BoundedSource, CHUNK_PLACEMENTS, Cancel, MajorCyclePass,
    NativeBlock, Partition, PassDomain, PassError, Residency, SourceError, VisibilitySink,
    WaveDemand, WorkerTeam, run_major_cycle,
};
use casa_imaging_runtime::{Admission, Demand, HostResources, ResourcePolicy, admit};
use num_complex::Complex32;

use super::fixture::{
    IMAGE, Rows, Run, WIDTH_HZ, nearest_cube, offset_linear_cube, operator, planes, run,
    sparse_model, try_run, window_of, worst_relative,
};

/// A host whose memory never binds, so the policy's ceiling does.
const HOST: HostResources = HostResources {
    threads: 1,
    performance_cores: 1,
    available_memory: u64::MAX,
    metal: true,
};

/// A pass whose grid three region owners split takes the largest chunks
/// that fit its budget (#736), two sets of them on the CPU so that its
/// owners pipeline (#449), and one set of the default chunks when nothing
/// else fits, so a pass that fits with the default is never refused for
/// more. Two sets of any size come before one of a larger size. A pass that
/// writes visibilities, or on Metal, takes one set of the largest chunks;
/// one region owner, or plane owners, keep one set of the default chunks
/// whatever the budget. The
/// block is wide enough for every chunk size to bind.
#[test]
fn region_owners_take_the_largest_chunks_that_fit() {
    let operator = operator(GridPrecision::F64, Basis::Constant);
    let resampler = SpectralResampler::direct(Basis::Constant).expect("direct");
    let rows = Rows::random(50, 17, operator.geometry());
    let block = BlockShape {
        rows: 1 << 20,
        ..rows.maximum_block()
    };
    let demand_of = |domains| WaveDemand {
        domains,
        modes: ModeSet::DATA,
        with_model: true,
        native_spacing_hz: WIDTH_HZ,
        workers: 3,
        backend: BackendChoice::Cpu,
        block,
        chunk_placements: CHUNK_PLACEMENTS,
        chunk_sets: 1,
        writes_predictions: false,
        stitched_bytes_per_channel: 0,
    };
    let regions = [PassDomain {
        operator: &operator,
        resampler: &resampler,
        partition: Partition::regions(&operator, 3),
    }];
    let demand = demand_of(&regions);
    let bytes = |chunk_placements, chunk_sets| {
        WaveDemand {
            chunk_placements,
            chunk_sets,
            ..demand
        }
        .bytes(1)
    };
    let default = bytes(CHUNK_PLACEMENTS, 1);
    let largest = bytes(1 << 18, 2);
    assert!(bytes(1 << 16, 1) > default && largest > bytes(1 << 17, 2));
    assert!(
        bytes(CHUNK_PLACEMENTS, 2) > default,
        "a second set costs its chunks"
    );
    assert_eq!(demand.plan_chunks(1, u64::MAX, false), (1 << 18, 2));
    assert_eq!(demand.plan_chunks(1, largest, false), (1 << 18, 2));
    assert_eq!(demand.plan_chunks(1, largest - 1, false), (1 << 17, 2));
    let two_default = bytes(CHUNK_PLACEMENTS, 2);
    assert_eq!(
        demand.plan_chunks(1, two_default, false),
        (CHUNK_PLACEMENTS, 2)
    );
    assert_eq!(demand.plan_chunks(1, default, false), (CHUNK_PLACEMENTS, 1));
    assert_eq!(
        demand.plan_chunks(1, 0, false),
        (CHUNK_PLACEMENTS, 1),
        "nothing fits: the default, which admission then refuses"
    );
    // A pass that writes visibilities does not pipeline (`Wave::pipelines`),
    // so it keeps one set of the largest chunks that fit rather than two of
    // smaller ones (#784 review, Astra 3 and Fable 5).
    for budget in [u64::MAX, largest - 1] {
        assert_eq!(
            demand.plan_chunks(1, budget, true),
            (1 << 18, 1),
            "a writing pass, budget {budget}"
        );
    }
    let metal = WaveDemand {
        backend: BackendChoice::Metal,
        ..demand
    };
    assert_eq!(
        metal.plan_chunks(1, u64::MAX, false),
        (1 << 18, 1),
        "Metal owners overlap their grid work already"
    );

    let one_owner = [PassDomain {
        operator: &operator,
        resampler: &resampler,
        partition: Partition::regions(&operator, 1),
    }];
    let cube = operator_of_planes();
    let cube_resampler = nearest_cube();
    let plane_owners = [planes(&cube, &cube_resampler, 3)];
    for domains in [&one_owner[..], &plane_owners[..]] {
        assert_eq!(
            demand_of(domains).plan_chunks(1, u64::MAX, false),
            (CHUNK_PLACEMENTS, 1)
        );
    }
}

fn operator_of_planes() -> casa_imaging_operator::MeasurementOperator {
    operator(GridPrecision::F64, Basis::ChannelLocal { planes: 3 })
}

/// A budget that fits exactly one plane gives one-plane waves whose images
/// equal one resident pass; a byte less is refused at admission. Every
/// plane fitting gives one resident wave. Nearest mapping, so no model halo
/// moves the boundary.
#[test]
fn a_one_plane_budget_gives_one_plane_waves_equal_to_the_resident_pass() {
    one_plane_budget(BackendChoice::Cpu, GridPrecision::F64);
}

/// The same law under the Metal demand (each owner's ring, the device copy
/// of the model); its waves equal the resident pass to the order of the
/// device's `f32` additions.
#[test]
fn a_one_plane_metal_budget_gives_one_plane_waves() {
    if !casa_imaging_metal::available() {
        eprintln!("skipped: no Metal device");
        return;
    }
    one_plane_budget(BackendChoice::Metal, GridPrecision::F32);
}

#[test]
fn a_cube_wave_admits_stitched_images_for_each_channel_it_holds() {
    let operator = operator_of_planes();
    let resampler = nearest_cube();
    let rows = Rows::random(50, 17, operator.geometry());
    let domains = [planes(&operator, &resampler, 1)];
    let demand = WaveDemand {
        domains: &domains,
        modes: ModeSet::DATA_PSF,
        with_model: false,
        native_spacing_hz: WIDTH_HZ,
        workers: 1,
        backend: BackendChoice::Cpu,
        block: rows.maximum_block(),
        chunk_placements: CHUNK_PLACEMENTS,
        chunk_sets: 1,
        writes_predictions: false,
        stitched_bytes_per_channel: 0,
    };
    // A charge comparable to the full pass makes the extra per-channel
    // storage decisive at this budget.
    let stitched = demand.bytes(3);
    let budget = 2 * stitched;
    assert_eq!(Residency::plan(&demand, budget), Residency::All);
    let faceted = WaveDemand {
        stitched_bytes_per_channel: stitched,
        ..demand
    };
    assert!(faceted.bytes(1) <= budget && faceted.bytes(2) > budget);
    assert_eq!(
        Residency::plan(&faceted, budget),
        Residency::Waves { planes_per_wave: 1 }
    );
}

fn one_plane_budget(backend: BackendChoice, precision: GridPrecision) {
    let operator = operator(precision, Basis::ChannelLocal { planes: 3 });
    let resampler = nearest_cube();
    let model = sparse_model(IMAGE, 3, 7);
    let prepare = |_: usize, planes: PlaneRange| -> Result<_, PassError> {
        Ok(window_of(&operator, &model, planes))
    };
    let mut rows = Rows::random(200, 13, operator.geometry());
    for (modes, with_model) in [(ModeSet::DATA_PSF, false), (ModeSet::DATA, true)] {
        let domains = [planes(&operator, &resampler, 1)];
        let demand = WaveDemand {
            domains: &domains,
            modes,
            with_model,
            native_spacing_hz: WIDTH_HZ,
            workers: 1,
            backend,
            block: rows.maximum_block(),
            chunk_placements: CHUNK_PLACEMENTS,
            chunk_sets: 1,
            writes_predictions: false,
            stitched_bytes_per_channel: 0,
        };
        let one = demand.bytes(1);
        assert_eq!(
            Residency::plan(&demand, one),
            Residency::Waves { planes_per_wave: 1 }
        );
        assert_eq!(Residency::plan(&demand, demand.bytes(3)), Residency::All);
        // A byte less than one plane still plans one-plane waves, and their
        // admission is refused: a policy that cannot hold one plane rejects
        // the pass before it reads anything.
        assert_eq!(
            Residency::plan(&demand, one - 1),
            Residency::Waves { planes_per_wave: 1 }
        );
        let ceiling = ResourcePolicy::Explicit {
            workers: 1,
            memory: one - 1,
        };
        assert_eq!(
            admit(
                &HOST,
                &ceiling,
                &Demand {
                    phase: "pass",
                    memory: one
                }
            )
            .expect_err("one plane does not fit"),
            Admission {
                phase: "pass",
                required: one,
                available: one - 1,
            }
        );
        let model = with_model.then_some(&prepare as &_);
        let resident = run(
            &domains,
            &mut rows,
            &Run {
                model,
                modes,
                backend,
                ..Run::initial()
            },
        );
        let waved = run(
            &domains,
            &mut rows,
            &Run {
                residency: Residency::plan(&demand, one),
                model,
                modes,
                backend,
                ..Run::initial()
            },
        );
        match backend {
            BackendChoice::Cpu => assert_eq!(waved, resident, "{modes:?}"),
            BackendChoice::Metal => {
                let worst = worst_relative(&waved[0], &resident[0]);
                assert!(worst <= 1.0e-4, "{modes:?}: {worst}");
            }
        }
    }
}

/// A pass that writes visibilities must hold every plane: each row is
/// written once with every output channel's prediction.
#[test]
fn a_writing_pass_in_waves_is_a_typed_error() {
    let operator = operator(GridPrecision::F64, Basis::ChannelLocal { planes: 3 });
    let resampler = nearest_cube();
    let mut rows = Rows::random(50, 17, operator.geometry());
    let weighting = WeightingGeneration::Natural { taper: None };
    let domains = [planes(&operator, &resampler, 1)];
    let pass = MajorCyclePass {
        domains: &domains,
        weighting: &weighting,
        modes: ModeSet::DATA_PSF,
        refill_scalar_sum_weight: false,
        model: None,
        residency: Residency::Waves { planes_per_wave: 1 },
        native_spacing_hz: WIDTH_HZ,
        backend: BackendChoice::Cpu,
        metal_stage_timing: false,
        metal_svd: casa_imaging_runtime::pass::MetalSvdAdmission::GridAndModel,
        weights: None,
        cube_weights: None,
        chunk_placements: CHUNK_PLACEMENTS,
        chunk_sets: 1,
    };
    let mut write = |_: &_, _: &[_]| -> Result<(), _> { panic!("nothing is written") };
    let mut sink = VisibilitySink {
        predictions: true,
        write: &mut write,
    };
    let result = run_major_cycle(
        &pass,
        &mut rows,
        &WorkerTeam::new(1).expect("team"),
        &Cancel::new(),
        &mut |_, _| panic!("no wave runs"),
        Some(&mut sink),
    );
    assert!(
        matches!(result, Err(PassError::VisibilityWriteWaves)),
        "{result:?}"
    );
}

/// A pass that writes visibilities hands its sink each row with the
/// prediction made from that row, although a pass otherwise takes a block's
/// rows grouped by baseline and the fixture's rows interleave five
/// baselines: every physical row arrives once, with its own prediction.
#[test]
fn a_writing_pass_hands_each_row_its_own_prediction() {
    let resampler = offset_linear_cube();
    let operator = operator(GridPrecision::F64, resampler.basis());
    let model = sparse_model(IMAGE, 3, 59);
    let prepare = |_: usize, planes: PlaneRange| -> Result<_, PassError> {
        Ok(window_of(&operator, &model, planes))
    };
    let mut rows = Rows::random(100, 61, operator.geometry());
    let whole = window_of(&operator, &model, PlaneRange::new(0, 3));
    let mut scratch = PredictionScratch::default();
    let expected = (0..rows.rows.len())
        .map(|index| {
            let mut predicted = vec![Complex32::default(); rows.rows[index].values.len()];
            resampler
                .predict_row(
                    &operator,
                    &mut CpuBackend::new(),
                    &whole,
                    &rows.native(0, index),
                    &mut scratch,
                    &mut predicted,
                )
                .expect("predict");
            predicted
        })
        .collect::<Vec<_>>();
    let weighting = WeightingGeneration::Natural { taper: None };
    for workers in [1, 3] {
        let domains = [planes(&operator, &resampler, workers)];
        let pass = MajorCyclePass {
            domains: &domains,
            weighting: &weighting,
            modes: ModeSet::DATA,
            refill_scalar_sum_weight: false,
            model: Some(&prepare),
            residency: Residency::All,
            native_spacing_hz: WIDTH_HZ,
            backend: BackendChoice::Cpu,
            metal_stage_timing: false,
            metal_svd: casa_imaging_runtime::pass::MetalSvdAdmission::GridAndModel,
            weights: None,
            cube_weights: None,
            chunk_placements: CHUNK_PLACEMENTS,
            chunk_sets: 1,
        };
        let mut written = vec![None; expected.len()];
        let mut write = |block: &NativeBlock, predictions: &[Complex32]| {
            let cells = block.channels() * block.correlations();
            for index in 0..block.len() {
                let row = block.header(index).address.physical_row as usize;
                assert!(written[row].is_none(), "row {row} is written once");
                written[row] = Some(predictions[index * cells..(index + 1) * cells].to_vec());
            }
            Ok::<_, SourceError>(())
        };
        let mut sink = VisibilitySink {
            predictions: true,
            write: &mut write,
        };
        run_major_cycle(
            &pass,
            &mut rows,
            &WorkerTeam::new(workers).expect("team"),
            &Cancel::new(),
            &mut |_, _| Ok(()),
            Some(&mut sink),
        )
        .expect("pass");
        for (row, (written, expected)) in written.iter().zip(&expected).enumerate() {
            assert_eq!(
                written.as_ref(),
                Some(expected),
                "{workers} workers, row {row}"
            );
        }
    }
}

/// A wave's model halo is sized from the planned native spacing; a row
/// whose natives lie further apart is refused rather than predicted from a
/// model window that misses planes.
#[test]
fn rows_wider_apart_than_the_planned_spacing_are_refused_in_waves() {
    let resampler = SpectralResampler::channel_local(
        SpectralAxis::new(1.003e9, 1.0e6, 10).expect("axis"),
        SpectralKernel::Linear,
    );
    let operator = operator(GridPrecision::F64, resampler.basis());
    let model = sparse_model(IMAGE, 10, 47);
    let prepare = |_: usize, planes: PlaneRange| -> Result<_, PassError> {
        Ok(window_of(&operator, &model, planes))
    };
    let mut rows = Rows::at(20, 53, operator.geometry(), vec![1.000e9, 1.010e9, 1.020e9]);
    let result = try_run(
        &[planes(&operator, &resampler, 1)],
        &mut rows,
        &Run {
            residency: Residency::Waves { planes_per_wave: 2 },
            model: Some(&prepare),
            modes: ModeSet::DATA,
            native_spacing_hz: 4.0e6,
            ..Run::initial()
        },
    );
    assert!(
        matches!(
            result,
            Err(PassError::NativeSpacing { observed_hz, bound_hz })
                if observed_hz == 10.0e6 && bound_hz == 4.0e6
        ),
        "{:?}",
        result.map(|_| ())
    );
}

fn spheroidal_pol_operator(
    image: usize,
    precision: GridPrecision,
    corrs: &[casa_core::Correlation],
    stokes: &[casa_imaging_model::PolarizationCoordinate],
) -> casa_imaging_operator::MeasurementOperator {
    use casa_imaging_operator::{
        GridGeometry, GridPadding, ImageExtent, MeasurementOperator, PaddingFactor,
        PolarizationRouting, Spheroidal,
    };
    let geometry = GridGeometry::new(
        ImageExtent {
            shape: [image, image],
            increment_rad: [-1.0e-5, 1.0e-5],
            reference_pixel: [image / 2, image / 2],
        },
        GridPadding::CasaComposite(PaddingFactor::TCLEAN),
    )
    .expect("geometry");
    let polarization = PolarizationRouting::compile(corrs, stokes).expect("routing");
    let cf = Spheroidal::new(&geometry, &polarization);
    MeasurementOperator::new(
        geometry,
        Basis::Constant,
        polarization,
        Box::new(cf),
        precision,
    )
}

/// #794: on Metal a wave's demand charges each owner's backend its ring and
/// shares one [`casa_imaging_metal::DeviceKernels`] copy per domain
/// ([`casa_imaging_metal::kernel_bytes`]) across all owners and chunk
/// predictors; the CPU demand charges neither. Standalone
/// [`casa_imaging_runtime::BlockPredictor::bytes_for`] likewise charges one
/// shared kernel copy per domain across all prediction chunks.
#[test]
fn metal_owners_and_predictors_are_shared_one_kernel_copy_per_domain() {
    use casa_core::Correlation;
    use casa_imaging_model::PolarizationCoordinate;
    // Cross-hand routing forces full-plane grids on both CPU and Metal so the
    // exact Metal-vs-CPU ring, shared kernel copy, and extra accumulator difference holds.
    let operator = spheroidal_pol_operator(
        IMAGE,
        GridPrecision::F32,
        &[Correlation::XY, Correlation::YX],
        &[PolarizationCoordinate::StokesU],
    );
    let resampler = SpectralResampler::direct(Basis::Constant).expect("direct");
    let rows = Rows::random(50, 17, operator.geometry());
    let owners = 3;
    let domains = [PassDomain {
        operator: &operator,
        resampler: &resampler,
        partition: Partition::regions(&operator, owners),
    }];
    let demand = |backend, with_model| WaveDemand {
        domains: &domains,
        modes: ModeSet::DATA_PSF,
        with_model,
        native_spacing_hz: WIDTH_HZ,
        workers: 2,
        backend,
        block: rows.maximum_block(),
        chunk_placements: CHUNK_PLACEMENTS,
        chunk_sets: 1,
        writes_predictions: false,
        stitched_bytes_per_channel: 0,
    };
    let kernels = casa_imaging_metal::kernel_bytes(operator.cf());
    assert!(kernels > 0, "the spheroidal's rows are charged");
    let ring = casa_imaging_metal::ring_bytes(operator.polarization().correlations().len());
    let cpu = demand(BackendChoice::Cpu, false).bytes(1);
    let metal = demand(BackendChoice::Metal, false).bytes(1);
    let Partition::Regions { regions, .. } = &domains[0].partition else {
        unreachable!()
    };
    let (metal_corrections, cpu_corrections) = regions
        .iter()
        .map(|region| {
            let layout = operator.accumulator_layout(
                PlaneRange::single(0),
                Some(region.tile),
                ModeSet::DATA_PSF,
            );
            let cells = layout.cells();
            (
                casa_imaging_metal::accumulator_extra_bytes(cells as u64)
                    + casa_imaging_metal::fold_state_bytes(&layout),
                casa_imaging_operator::GridAccumulator::cpu_correction_bytes(
                    cells as u64,
                    GridPrecision::F32,
                ),
            )
        })
        .fold((0, 0), |(metal, cpu), (m, c)| (metal + m, cpu + c));
    assert_eq!(
        metal + cpu_corrections,
        cpu + owners as u64 * ring + kernels + metal_corrections,
        "each owner's ring plus one shared kernel store per domain"
    );

    // Varying only the CF set's cell footprint (1 vs 20,000 cells) across
    // 3 owners and 4 workers (`16` prediction chunks) grows both `WaveDemand`
    // (with model) and `BlockPredictor::bytes_for` by exactly 1x the kernel
    // footprint delta, not `(owners + chunks) * Δkernels`.
    let keyed = |cells| {
        super::fixture::operator_with(
            IMAGE,
            GridPrecision::F32,
            Basis::Constant,
            move |geometry, polarization| {
                Box::new(
                    super::fixture::TestKernels::new(geometry, polarization, true, None)
                        .keyed_on_w(cells),
                )
            },
        )
    };
    let small_op = keyed(1);
    let large_op = keyed(20_000);
    let small_kernels = casa_imaging_metal::kernel_bytes(small_op.cf());
    let large_kernels = casa_imaging_metal::kernel_bytes(large_op.cf());
    assert!(large_kernels > small_kernels + (1 << 20));
    let keyed_demand = |op: &casa_imaging_operator::MeasurementOperator| {
        let domains = [PassDomain {
            operator: op,
            resampler: &resampler,
            partition: Partition::regions(op, owners),
        }];
        WaveDemand {
            domains: &domains,
            modes: ModeSet::DATA_PSF,
            with_model: true,
            native_spacing_hz: WIDTH_HZ,
            workers: 4,
            backend: BackendChoice::Metal,
            block: rows.maximum_block(),
            chunk_placements: CHUNK_PLACEMENTS,
            chunk_sets: 1,
            writes_predictions: false,
            stitched_bytes_per_channel: 0,
        }
        .bytes(1)
    };
    assert_eq!(
        keyed_demand(&large_op) - keyed_demand(&small_op),
        large_kernels - small_kernels,
        "WaveDemand shares one DeviceKernels copy across owners and chunk predictors"
    );
    for workers in [1, 4] {
        let pred = |op: &casa_imaging_operator::MeasurementOperator| {
            casa_imaging_runtime::pass::BlockPredictor::bytes_for(
                std::iter::once((op, &resampler)),
                BackendChoice::Metal,
                rows.maximum_block(),
                workers,
            )
        };
        assert_eq!(
            pred(&large_op) - pred(&small_op),
            large_kernels - small_kernels,
            "BlockPredictor({workers}w) shares one DeviceKernels copy across all chunks"
        );
    }
}

/// #824: Hermitian half-plane gridding reduces both grid/model storage and
/// FFT/transform demand on CPU compared with a full-plane operator of matching
/// grid polarization count.
#[test]
fn cpu_half_plane_reduces_grid_and_transform_demand() {
    use casa_core::Correlation;
    use casa_imaging_model::PolarizationCoordinate;
    let resampler = SpectralResampler::direct(Basis::Constant).expect("direct");
    let half_op = spheroidal_pol_operator(
        256,
        GridPrecision::F64,
        &[Correlation::XX, Correlation::YY],
        &[PolarizationCoordinate::StokesI],
    );
    let full_op = spheroidal_pol_operator(
        256,
        GridPrecision::F64,
        &[Correlation::XY, Correlation::YX],
        &[PolarizationCoordinate::StokesU],
    );
    assert!(half_op.supports_half_plane(ModeSet::DATA_PSF));
    assert!(!full_op.supports_half_plane(ModeSet::DATA_PSF));
    let rows = Rows::random(50, 17, half_op.geometry());
    let half_domains = [planes(&half_op, &resampler, 1)];
    let full_domains = [planes(&full_op, &resampler, 1)];
    let half_demand = WaveDemand {
        domains: &half_domains,
        modes: ModeSet::DATA_PSF,
        with_model: true,
        native_spacing_hz: WIDTH_HZ,
        workers: 1,
        backend: BackendChoice::Cpu,
        block: rows.maximum_block(),
        chunk_placements: CHUNK_PLACEMENTS,
        chunk_sets: 1,
        writes_predictions: false,
        stitched_bytes_per_channel: 0,
    }
    .bytes(1);
    let full_demand = WaveDemand {
        domains: &full_domains,
        modes: ModeSet::DATA_PSF,
        with_model: true,
        native_spacing_hz: WIDTH_HZ,
        workers: 1,
        backend: BackendChoice::Cpu,
        block: rows.maximum_block(),
        chunk_placements: CHUNK_PLACEMENTS,
        chunk_sets: 1,
        writes_predictions: false,
        stitched_bytes_per_channel: 0,
    }
    .bytes(1);
    assert!(
        half_demand * 100 <= full_demand * 65,
        "expected >=35% WaveDemand reduction from half-plane gridding: half={half_demand} vs full={full_demand}"
    );
}

/// #728: `WaveDemand::bytes` takes the maximum over Preparing, Gridding,
/// Finishing and Appending rather than adding chunks and transforms onto the
/// kept models and owner tiles, and grows monotonically with `planes`.
#[test]
fn wave_demand_separates_gridding_merging_transforming_and_appending() {
    let continuum = operator(GridPrecision::F64, Basis::Constant);
    let resampler = SpectralResampler::direct(Basis::Constant).expect("direct");
    let rows = Rows::random(50, 17, continuum.geometry());
    let domains = [PassDomain {
        operator: &continuum,
        resampler: &resampler,
        partition: Partition::regions(&continuum, 4),
    }];
    let without_model = WaveDemand {
        domains: &domains,
        modes: ModeSet::DATA_PSF,
        with_model: false,
        native_spacing_hz: WIDTH_HZ,
        workers: 4,
        backend: BackendChoice::Cpu,
        block: rows.maximum_block(),
        chunk_placements: CHUNK_PLACEMENTS,
        chunk_sets: 2,
        writes_predictions: false,
        stitched_bytes_per_channel: 0,
    };
    let with_model = WaveDemand {
        with_model: true,
        ..without_model
    };
    let one_owner = [PassDomain {
        operator: &continuum,
        resampler: &resampler,
        partition: Partition::regions(&continuum, 1),
    }];
    let transform_floor = WaveDemand {
        domains: &one_owner,
        modes: ModeSet::DATA_PSF,
        with_model: false,
        native_spacing_hz: WIDTH_HZ,
        workers: 1,
        backend: BackendChoice::Cpu,
        block: BlockShape::default(),
        chunk_placements: CHUNK_PLACEMENTS,
        chunk_sets: 1,
        writes_predictions: false,
        stitched_bytes_per_channel: 0,
    }
    .bytes(1);
    let staged = with_model.bytes(1);
    // Old demand added gridding (models + owner tiles + chunks) onto
    // finishing (merged accumulator + transforms).
    assert!(
        staged < without_model.bytes(1) + transform_floor,
        "staged demand ({staged}) must not stack finishing/transforming onto gridding ({})",
        without_model.bytes(1)
    );

    let cube = operator(GridPrecision::F64, Basis::ChannelLocal { planes: 4 });
    let cube_resampler = nearest_cube();
    let cube_domains = [planes(&cube, &cube_resampler, 2)];
    let cube_demand = WaveDemand {
        domains: &cube_domains,
        modes: ModeSet::DATA_PSF,
        with_model: true,
        native_spacing_hz: WIDTH_HZ,
        workers: 2,
        backend: BackendChoice::Cpu,
        block: rows.maximum_block(),
        chunk_placements: CHUNK_PLACEMENTS,
        chunk_sets: 1,
        writes_predictions: false,
        stitched_bytes_per_channel: 0,
    };
    let bytes: Vec<u64> = (1..=4).map(|p| cube_demand.bytes(p)).collect();
    assert!(
        bytes.windows(2).all(|pair| pair[0] <= pair[1]),
        "WaveDemand::bytes must be monotonic in planes: {bytes:?}"
    );
}
