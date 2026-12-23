// SPDX-License-Identifier: LGPL-3.0-or-later
//! The pass on Metal equals the pass on the CPU, both in `f32`, to the order
//! of the device's atomic additions (1e-4 of each image's peak, `sumwt`
//! included): plane owners and region tiles, waves, the fused residual of a
//! nearest-mapped cube and the native-channel residual of a linearly
//! interpolated one.

use casa_imaging_operator::{
    AiryDish, Basis, CellHold, GridPrecision, ModeSet, MosaicPb, MosaicRules, MosaicWindow,
    PlaneRange, SpectralAxis, SpectralKernel, SpectralResampler, WeightingGeneration,
};
use casa_imaging_runtime::pass::{
    BackendChoice, CHUNK_PLACEMENTS, Cancel, DevicePassCache, MajorCyclePass, Partition,
    PassDomain, PassError, Residency, VisibilitySink, WorkerTeam, run_major_cycle_with_device,
};
use num_complex::Complex32;

use super::fixture::{
    IMAGE, Rows, Run, SPEED_OF_LIGHT, TestKernels, context, nearest_cube, offset_linear_cube,
    operator, operator_with, planes, run, sparse_model, try_run, window_of, worst_relative,
};

const TOLERANCE: f64 = 1.0e-4;

fn available() -> bool {
    let available = casa_imaging_metal::available();
    if !available {
        eprintln!("skipped: no Metal device");
    }
    available
}

#[test]
fn metal_cube_passes_equal_cpu_passes_in_waves_and_with_a_model() {
    if !available() {
        return;
    }
    for resampler in [nearest_cube(), offset_linear_cube()] {
        let basis = resampler.basis();
        let operator = operator(GridPrecision::F32, basis);
        let model = sparse_model(IMAGE, basis.planes() as usize, 41);
        let prepare = |_: usize, planes: PlaneRange| -> Result<_, PassError> {
            Ok(window_of(&operator, &model, planes))
        };
        let mut rows = Rows::random(300, 43, operator.geometry());
        for (modes, with_model) in [(ModeSet::DATA_PSF, false), (ModeSet::DATA, true)] {
            for (workers, residency) in [
                (2, Residency::All),
                (3, Residency::Waves { planes_per_wave: 1 }),
            ] {
                let mut pass = |backend| {
                    run(
                        &[planes(&operator, &resampler, workers)],
                        &mut rows,
                        &Run {
                            residency,
                            workers,
                            model: with_model.then_some(&prepare as &_),
                            modes,
                            backend,
                            ..Run::initial()
                        },
                    )
                };
                let cpu = pass(BackendChoice::Cpu);
                let metal = pass(BackendChoice::Metal);
                let worst = worst_relative(&metal[0], &cpu[0]);
                assert!(
                    worst <= TOLERANCE,
                    "{basis:?} {modes:?} {workers} workers {residency:?}: {worst}"
                );
            }
        }
    }
}

/// #792 review (Fable 2): with a weight image (`ModeSet::ALL`), the Metal
/// pass equals the CPU's, the weight image included: on region tiles, where
/// the centre-row owner sums and grids it, and on plane owners in one-plane
/// waves, where each owner does. Both grid the summed groups after their
/// deferred device work (#787).
#[test]
fn metal_weight_images_equal_the_cpu_on_region_tiles_and_plane_owners() {
    if !available() {
        return;
    }
    let weighted = |basis| {
        operator_with(
            IMAGE,
            GridPrecision::F32,
            basis,
            |geometry, polarization| Box::new(TestKernels::new(geometry, polarization, true, None)),
        )
    };
    let constant = weighted(Basis::Constant);
    let direct = SpectralResampler::direct(Basis::Constant).expect("direct");
    let cube_resampler = nearest_cube();
    let cube = weighted(cube_resampler.basis());
    let mut rows = Rows::random(400, 59, constant.geometry());
    for (label, domain, residency) in [
        (
            "region tiles",
            PassDomain {
                operator: &constant,
                resampler: &direct,
                partition: Partition::regions(&constant, 3),
            },
            Residency::All,
        ),
        (
            "plane owners in waves",
            planes(&cube, &cube_resampler, 3),
            Residency::Waves { planes_per_wave: 1 },
        ),
    ] {
        let mut pass = |backend| {
            run(
                std::slice::from_ref(&domain),
                &mut rows,
                &Run {
                    workers: 3,
                    modes: ModeSet::ALL,
                    residency,
                    backend,
                    ..Run::initial()
                },
            )
        };
        let cpu = pass(BackendChoice::Cpu);
        let metal = pass(BackendChoice::Metal);
        assert!(
            cpu[0]
                .planes
                .iter()
                .flat_map(|plane| &plane.weight)
                .any(|image| image.iter().any(|value| *value != 0.0)),
            "{label}: a weight image"
        );
        let worst = worst_relative(&metal[0], &cpu[0]);
        assert!(worst <= TOLERANCE, "{label}: {worst}");
    }
}

#[test]
fn metal_region_tiles_equal_the_cpu_for_the_initial_and_residual_passes() {
    if !available() {
        return;
    }
    let operator = operator(GridPrecision::F32, Basis::Constant);
    let resampler = SpectralResampler::direct(Basis::Constant).expect("direct");
    let model = sparse_model(IMAGE, 1, 47);
    let prepare = |_: usize, planes: PlaneRange| -> Result<_, PassError> {
        Ok(window_of(&operator, &model, planes))
    };
    let mut rows = Rows::random(500, 53, operator.geometry());
    for (modes, with_model) in [(ModeSet::DATA_PSF, false), (ModeSet::DATA, true)] {
        let mut pass = |backend| {
            run(
                &[PassDomain {
                    operator: &operator,
                    resampler: &resampler,
                    partition: Partition::regions(&operator, 3),
                }],
                &mut rows,
                &Run {
                    workers: 3,
                    model: with_model.then_some(&prepare as &_),
                    modes,
                    backend,
                    ..Run::initial()
                },
            )
        };
        let cpu = pass(BackendChoice::Cpu);
        let metal = pass(BackendChoice::Metal);
        let worst = worst_relative(&metal[0], &cpu[0]);
        assert!(worst <= TOLERANCE, "{modes:?}: {worst}");
    }
}

/// Exercise the production row placement filter with native baselines on
/// every edge of the padded grid. Spheroidal drops an overrun. MosaicFT
/// clips a partially overlapping kernel and drops it once no tap can reach.
#[test]
fn metal_edge_rows_match_the_cpu_through_the_pass_placement_filter() {
    if !available() {
        return;
    }

    let frequency_hz = 1.0e11;
    let mosaic = operator_with(
        IMAGE,
        GridPrecision::F32,
        Basis::Constant,
        |geometry, polarization| {
            let dishes = [AiryDish::casa_alma(12.0, geometry).into()];
            let windows = [MosaicWindow {
                spectral_window: 0,
                window_frequencies_hz: vec![frequency_hz],
                channel_width_hz: 1.0e6,
                selected_frequencies_hz: vec![frequency_hz],
                buffer_band: None,
            }];
            Box::new(
                MosaicPb::new(
                    MosaicRules::Tclean,
                    geometry,
                    polarization,
                    frequency_hz,
                    &dishes,
                    &windows,
                )
                .expect("mosaic kernels"),
            )
        },
    );
    let standard = operator(GridPrecision::F32, Basis::Constant);
    let resampler = SpectralResampler::direct(Basis::Constant).expect("direct");

    for (label, operator, clips, modes) in [
        ("standard", &standard, false, ModeSet::DATA_PSF),
        ("mosaic", &mosaic, true, ModeSet::ALL),
    ] {
        let geometry = operator.geometry();
        let cf = operator.cf();
        let key = cf.key(&context(0), frequency_hz, 0.0);
        let half_support = cf
            .placement_half_support(key, &mut CellHold::new())
            .map(i64::from);
        let size = geometry.grid_shape().map(|n| n as i64);
        let center = size.map(|n| n / 2);
        let scale = geometry.scale().map(|s| s * frequency_hz / SPEED_OF_LIGHT);
        assert!(
            half_support
                .iter()
                .zip(center)
                .all(|(&half, middle)| half > 0 && half < middle)
        );
        let mut cases = vec![
            ("touch", [0; 2], true, true),
            ("overrun", [1; 2], clips, clips),
        ];
        if clips {
            cases.extend([
                ("last tap", half_support.map(|half| 2 * half), true, false),
                (
                    "no overlap",
                    half_support.map(|half| 2 * half + 1),
                    false,
                    false,
                ),
            ]);
        }

        for (edge, overrun, admitted, data_weight) in cases {
            let mut rows = Rows::at(4, 67, geometry, vec![frequency_hz]);
            for (index, row) in rows.rows.iter_mut().enumerate() {
                let axis = index / 2;
                let mut anchor = center;
                anchor[axis] = if index % 2 == 0 {
                    half_support[axis] - overrun[axis]
                } else {
                    size[axis] - 1 - half_support[axis] + overrun[axis]
                };
                row.projections[0].uvw_m = [
                    (anchor[0] - center[0]) as f64 / scale[0],
                    (anchor[1] - center[1]) as f64 / scale[1],
                    0.0,
                ];
                row.projections[0].phase_shift_m = 0.0;
                row.flags.fill(false);
                row.weights.fill(1.0);
            }

            let mut plane_owners = None;
            for (partition_label, domain) in [
                ("plane", planes(operator, &resampler, 3)),
                (
                    "regions",
                    PassDomain {
                        operator,
                        resampler: &resampler,
                        partition: Partition::regions(operator, 3),
                    },
                ),
            ] {
                let mut pass = |backend| {
                    let (images, receipt) = try_run(
                        std::slice::from_ref(&domain),
                        &mut rows,
                        &Run {
                            backend,
                            workers: 3,
                            modes,
                            ..Run::initial()
                        },
                    )
                    .expect("edge rows through the production pass");
                    let plane = &images[0].planes[0];
                    assert_eq!(
                        receipt.samples,
                        if admitted { 4 } else { 0 },
                        "{label}, {partition_label}, {edge}, {backend:?}",
                    );
                    assert!(
                        plane
                            .data
                            .iter()
                            .chain(&plane.psf)
                            .chain(&plane.weight)
                            .all(|image| image.iter().all(|value| value.is_finite()))
                    );
                    let sumwt = images[0].data_sumwt(0, 0, 0);
                    assert!(sumwt.is_finite() && sumwt >= 0.0);
                    assert_eq!(
                        sumwt > 0.0,
                        data_weight,
                        "{label}, {partition_label}, {edge}"
                    );
                    if clips {
                        let weight_sum = images[0].weight_sumwt(0, 0, 0);
                        assert_eq!(
                            weight_sum,
                            if admitted { 8.0 } else { 0.0 },
                            "{partition_label}, {edge}"
                        );
                    }
                    images
                };
                let cpu = pass(BackendChoice::Cpu);
                let metal = pass(BackendChoice::Metal);
                let worst = worst_relative(&metal[0], &cpu[0]);
                assert!(
                    worst <= TOLERANCE,
                    "{label}, {partition_label}, {edge}: {worst}"
                );
                if let Some(plane_owners) = &plane_owners {
                    let worst = worst_relative(&cpu[0], plane_owners);
                    assert!(
                        worst <= TOLERANCE,
                        "{label}, regions versus plane, {edge}: {worst}"
                    );
                } else {
                    plane_owners = cpu.into_iter().next();
                }
            }
        }
    }
}

/// Single-pass Metal `predict_and_grid_residual` for direct single-domain
/// `savemodel` matches CPU predictions and residual images (including partially
/// flagged channels and zero-weight rows) without spawning `BlockPrediction`.
#[test]
fn metal_direct_savemodel_single_pass_matches_cpu_predictions_and_residuals() {
    if !available() {
        return;
    }
    let operator = operator(GridPrecision::F32, Basis::Constant);
    let resampler = SpectralResampler::direct(Basis::Constant).expect("direct");
    let model = sparse_model(IMAGE, 1, 71);
    let prepare = |_: usize, planes: PlaneRange| -> Result<_, PassError> {
        Ok(window_of(&operator, &model, planes))
    };
    let mut rows = Rows::random(240, 73, operator.geometry());
    // Inject a partially-flagged channel and a zero-weight row to exercise edge handling.
    if let Some(row) = rows.rows.get_mut(5) {
        row.flags[0] = true;
    }
    if let Some(row) = rows.rows.get_mut(11) {
        row.weights.fill(0.0);
    }
    let domain = PassDomain {
        operator: &operator,
        resampler: &resampler,
        partition: Partition::regions(&operator, 1),
    };
    let weighting = WeightingGeneration::Natural { taper: None };
    let team = WorkerTeam::new(2).expect("team");
    let mut run_writing = |backend| {
        let pass = MajorCyclePass {
            domains: std::slice::from_ref(&domain),
            weighting: &weighting,
            modes: ModeSet::DATA,
            refill_scalar_sum_weight: false,
            model: Some(&prepare),
            residency: Residency::All,
            native_spacing_hz: super::fixture::WIDTH_HZ,
            backend,
            metal_stage_timing: false,
            metal_svd: casa_imaging_runtime::pass::MetalSvdAdmission::GridAndModel,
            weights: None,
            cube_weights: None,
            chunk_placements: CHUNK_PLACEMENTS,
            chunk_sets: 1,
        };
        let mut predicted = Vec::<Complex32>::new();
        let mut write = |_block: &casa_imaging_runtime::pass::NativeBlock, preds: &[Complex32]| {
            predicted.extend_from_slice(preds);
            Ok::<_, casa_imaging_runtime::pass::SourceError>(())
        };
        let mut sink = VisibilitySink {
            predictions: true,
            write: &mut write,
        };
        let mut images = Vec::new();
        let summary = run_major_cycle_with_device(
            &pass,
            &mut rows,
            &team,
            &Cancel::new(),
            &mut |_, img| {
                images.push(img);
                Ok(())
            },
            Some(&mut sink),
            Some(&casa_imaging_metal::MetalDriver),
            None,
        )
        .expect("writing pass");
        (images, predicted, summary)
    };
    let (cpu_img, cpu_pred, cpu_sum) = run_writing(BackendChoice::Cpu);
    let (metal_img, metal_pred, metal_sum) = run_writing(BackendChoice::Metal);
    assert_eq!(metal_sum.samples, cpu_sum.samples);
    assert_eq!(metal_pred.len(), cpu_pred.len());
    let peak_pred = cpu_pred.iter().map(|c| c.norm()).fold(0.0_f32, f32::max);
    assert!(peak_pred > 0.0, "non-zero model predictions");
    let worst_pred = metal_pred
        .iter()
        .zip(&cpu_pred)
        .map(|(m, c)| (m - c).norm())
        .fold(0.0_f32, f32::max);
    assert!(
        f64::from(worst_pred / peak_pred) <= TOLERANCE,
        "prediction relative diff {} > {TOLERANCE}",
        worst_pred / peak_pred
    );
    let worst_img = worst_relative(&metal_img[0], &cpu_img[0]);
    assert!(worst_img <= TOLERANCE, "residual image diff {worst_img}");
}

/// Double-buffered direct Metal `savemodel` preserves block-by-block ordering
/// and CPU parity across clean blocks, an all-flagged block (where only
/// `zero_native_cells` runs), partial flags, and `missed_rows` (zero-weight
/// rows), and drains in-flight work cleanly when `sink.write` fails mid-stream.
#[test]
fn metal_direct_savemodel_double_buffered_edge_blocks_and_error_drain() {
    if !available() {
        return;
    }
    let operator = operator(GridPrecision::F32, Basis::Constant);
    let resampler = SpectralResampler::direct(Basis::Constant).expect("direct");
    let model = sparse_model(IMAGE, 1, 131);
    let prepare = |_: usize, planes: PlaneRange| -> Result<_, PassError> {
        Ok(window_of(&operator, &model, planes))
    };
    let mut rows = Rows::random(60, 137, operator.geometry());
    rows.block_rows = 12;
    for row in &mut rows.rows {
        row.flags.fill(false);
    }
    // Block 1 (12..24): all flagged (only `zero_native_cells` executes).
    for row in &mut rows.rows[12..24] {
        row.flags.fill(true);
    }
    // Block 2 (24..36): partial polarization flag + zero-weight missed row.
    rows.rows[25].flags[0] = true;
    rows.rows[29].weights.fill(0.0);
    // Block 4 (48..60): zero-weight missed row in the final drained block.
    rows.rows[55].weights.fill(0.0);

    let domain = PassDomain {
        operator: &operator,
        resampler: &resampler,
        partition: Partition::regions(&operator, 1),
    };
    let weighting = WeightingGeneration::Natural { taper: None };
    let team = WorkerTeam::new(2).expect("team");
    let mut run_case = |backend, fail_at: Option<usize>| {
        let pass = MajorCyclePass {
            domains: std::slice::from_ref(&domain),
            weighting: &weighting,
            modes: ModeSet::DATA,
            refill_scalar_sum_weight: false,
            model: Some(&prepare),
            residency: Residency::All,
            native_spacing_hz: super::fixture::WIDTH_HZ,
            backend,
            metal_stage_timing: false,
            metal_svd: casa_imaging_runtime::pass::MetalSvdAdmission::GridAndModel,
            weights: None,
            cube_weights: None,
            chunk_placements: CHUNK_PLACEMENTS,
            chunk_sets: 1,
        };
        let mut per_block = Vec::<(Vec<u64>, Vec<Complex32>)>::new();
        let mut seen_blocks = 0usize;
        let mut write = |block: &casa_imaging_runtime::pass::NativeBlock, preds: &[Complex32]| {
            let ids = (0..block.len())
                .map(|r| block.header(r).address.physical_row)
                .collect();
            per_block.push((ids, preds.to_vec()));
            seen_blocks += 1;
            if fail_at == Some(seen_blocks - 1) {
                return Err(Box::<dyn std::error::Error + Send + Sync>::from(
                    "sink boom",
                ));
            }
            Ok(())
        };
        let mut sink = VisibilitySink {
            predictions: true,
            write: &mut write,
        };
        let mut images = Vec::new();
        let result = run_major_cycle_with_device(
            &pass,
            &mut rows,
            &team,
            &Cancel::new(),
            &mut |_, img| {
                images.push(img);
                Ok(())
            },
            Some(&mut sink),
            Some(&casa_imaging_metal::MetalDriver),
            None,
        );
        (result, images, per_block)
    };
    let (cpu_res, cpu_img, cpu_blocks) = run_case(BackendChoice::Cpu, None);
    let (metal_res, metal_img, metal_blocks) = run_case(BackendChoice::Metal, None);
    assert_eq!(
        metal_res.expect("metal ok").samples,
        cpu_res.expect("cpu ok").samples
    );
    assert_eq!(metal_blocks.len(), 5);
    assert_eq!(metal_blocks.len(), cpu_blocks.len());
    for (idx, ((m_ids, m_pred), (c_ids, c_pred))) in
        metal_blocks.iter().zip(&cpu_blocks).enumerate()
    {
        assert_eq!(m_ids, c_ids, "block {idx} row order changed");
        assert_eq!(m_pred.len(), c_pred.len(), "block {idx} len mismatch");
        if idx == 1 {
            assert!(
                m_pred.iter().all(|v| *v == Complex32::default()),
                "all-flagged block 1 must stay zeroed"
            );
            continue;
        }
        let peak = c_pred.iter().map(|c| c.norm()).fold(0.0_f32, f32::max);
        let worst = m_pred
            .iter()
            .zip(c_pred)
            .map(|(m, c)| (m - c).norm())
            .fold(0.0_f32, f32::max);
        assert!(
            peak > 0.0 && f64::from(worst / peak) <= TOLERANCE,
            "block {idx} pred rel diff {} > {TOLERANCE}",
            worst / peak
        );
    }
    let worst_img = worst_relative(&metal_img[0], &cpu_img[0]);
    assert!(worst_img <= TOLERANCE, "residual image diff {worst_img}");
    // Verify clean GPU drain when `sink.write` fails mid-stream while block N is in flight.
    let (err_res, _, _) = run_case(BackendChoice::Metal, Some(1));
    assert!(
        matches!(err_res, Err(PassError::VisibilityWrite(_))),
        "expected VisibilityWrite, got {err_res:?}"
    );
}

/// Reusing a [`MetalPassCache`] across initial and residual major cycles matches
/// uncached passes while keeping cached device kernels and owner backends live.
#[test]
fn metal_pass_cache_reuses_backends_across_cycles_with_identical_results() {
    if !available() {
        return;
    }
    let operator = operator(GridPrecision::F32, Basis::Constant);
    let resampler = SpectralResampler::direct(Basis::Constant).expect("direct");
    let model = sparse_model(IMAGE, 1, 79);
    let prepare = |_: usize, planes: PlaneRange| -> Result<_, PassError> {
        Ok(window_of(&operator, &model, planes))
    };
    let mut rows = Rows::random(240, 83, operator.geometry());
    let domain = PassDomain {
        operator: &operator,
        resampler: &resampler,
        partition: Partition::regions(&operator, 1),
    };
    let weighting = WeightingGeneration::Natural { taper: None };
    let team = WorkerTeam::new(2).expect("team");
    let mut cache = DevicePassCache::new();
    for (modes, with_model) in [(ModeSet::DATA_PSF, false), (ModeSet::DATA, true)] {
        let pass = MajorCyclePass {
            domains: std::slice::from_ref(&domain),
            weighting: &weighting,
            modes,
            refill_scalar_sum_weight: false,
            model: with_model.then_some(&prepare as &_),
            residency: Residency::All,
            native_spacing_hz: super::fixture::WIDTH_HZ,
            backend: BackendChoice::Metal,
            metal_stage_timing: false,
            metal_svd: casa_imaging_runtime::pass::MetalSvdAdmission::GridAndModel,
            weights: None,
            cube_weights: None,
            chunk_placements: CHUNK_PLACEMENTS,
            chunk_sets: 1,
        };
        let mut cached_img = Vec::new();
        run_major_cycle_with_device(
            &pass,
            &mut rows,
            &team,
            &Cancel::new(),
            &mut |_, img| {
                cached_img.push(img);
                Ok(())
            },
            None,
            Some(&casa_imaging_metal::MetalDriver),
            Some(&mut cache),
        )
        .expect("cached pass");
        assert!(!cache.is_empty());
        assert!(cache.admitted_bytes() > 0);
        let mut fresh_img = Vec::new();
        run_major_cycle_with_device(
            &pass,
            &mut rows,
            &team,
            &Cancel::new(),
            &mut |_, img| {
                fresh_img.push(img);
                Ok(())
            },
            None,
            Some(&casa_imaging_metal::MetalDriver),
            None,
        )
        .expect("fresh pass");
        let worst = worst_relative(&cached_img[0], &fresh_img[0]);
        assert!(
            worst <= TOLERANCE,
            "cached vs fresh {modes:?}: worst={worst}"
        );
    }
}

/// Eligible single-domain Metal `width >= 2` linear-cube residual passes
/// enable `restrict = true`, bypass `BlockPrediction` (0 retained predictors
/// in `MetalPassCache`), and match CPU across `All` and windowed waves,
/// plane and region partitions, and `DATA`/`DATA_PSF`.
#[test]
fn metal_fused_linear_cube_restricts_waves_and_matches_cpu() {
    if !available() {
        return;
    }
    let width_hz = super::fixture::WIDTH_HZ;
    let first_hz = super::fixture::FIRST_HZ;
    for (label, axis) in [
        (
            "width_2",
            SpectralAxis::new(first_hz + 0.7 * width_hz, 2.0 * width_hz, 3).expect("axis"),
        ),
        (
            "width_4",
            SpectralAxis::new(first_hz + 1.5 * width_hz, 4.0 * width_hz, 2).expect("axis"),
        ),
    ] {
        let resampler = SpectralResampler::channel_local(axis, SpectralKernel::Linear);
        let basis = resampler.basis();
        let operator = operator(GridPrecision::F32, basis);
        let model = sparse_model(IMAGE, basis.planes() as usize, 101);
        let prepare = |_: usize, planes: PlaneRange| -> Result<_, PassError> {
            Ok(window_of(&operator, &model, planes))
        };
        let mut rows = Rows::at(
            240,
            103,
            operator.geometry(),
            (0..10).map(|c| first_hz + c as f64 * width_hz).collect(),
        );
        for (modes, residency, regions) in [
            (ModeSet::DATA, Residency::All, false),
            (ModeSet::DATA_PSF, Residency::All, true),
            (
                ModeSet::DATA,
                Residency::Waves { planes_per_wave: 1 },
                false,
            ),
        ] {
            let domain = PassDomain {
                operator: &operator,
                resampler: &resampler,
                partition: if regions {
                    Partition::regions(&operator, 2)
                } else {
                    Partition::Planes { owners: 2 }
                },
            };
            let run_one = |backend,
                           rows: &mut Rows,
                           cache: Option<&mut DevicePassCache<casa_imaging_metal::MetalDriver>>| {
                let pass = MajorCyclePass {
                    domains: std::slice::from_ref(&domain),
                    weighting: &WeightingGeneration::Natural { taper: None },
                    modes,
                    refill_scalar_sum_weight: false,
                    model: Some(&prepare),
                    residency,
                    native_spacing_hz: width_hz,
                    backend,
                    metal_stage_timing: false,
                    metal_svd: casa_imaging_runtime::pass::MetalSvdAdmission::GridAndModel,
                    weights: None,
                    cube_weights: None,
                    chunk_placements: CHUNK_PLACEMENTS,
                    chunk_sets: 1,
                };
                let mut joined: Option<casa_imaging_operator::NormalImages> = None;
                rows.restricted.clear();
                run_major_cycle_with_device(
                    &pass,
                    rows,
                    &WorkerTeam::new(2).expect("team"),
                    &Cancel::new(),
                    &mut |_, img| {
                        match &mut joined {
                            Some(acc) => acc.planes.extend(img.planes),
                            None => joined = Some(img),
                        }
                        Ok(())
                    },
                    None,
                    Some(&casa_imaging_metal::MetalDriver),
                    cache,
                )
                .expect("linear cube pass");
                (joined.expect("images"), rows.restricted.clone())
            };
            let (cpu_img, cpu_restrict) = run_one(BackendChoice::Cpu, &mut rows, None);
            assert!(
                cpu_restrict.iter().all(|&r| !r),
                "{label} CPU native residual reads whole rows"
            );
            let mut cache = DevicePassCache::new();
            let (metal_img, metal_restrict) =
                run_one(BackendChoice::Metal, &mut rows, Some(&mut cache));
            assert!(
                !metal_restrict.is_empty() && metal_restrict.iter().all(|&r| r),
                "{label} Metal fused linear cube must set restrict=true: {metal_restrict:?}"
            );
            let worst = worst_relative(&metal_img, &cpu_img);
            assert!(
                worst <= TOLERANCE,
                "{label} {modes:?} {residency:?} regions={regions}: {worst}"
            );
        }
    }
}

/// Non-eligible linear cubes (`width = 1.5`, `width = 1.0`, `width = 0.5`,
/// `savemodel`, `tabular`) keep `restrict = false` and fall back cleanly to
/// `NativeResidual` with exact CPU parity.
#[test]
fn metal_linear_cube_fallbacks_preserve_native_residual() {
    if !available() {
        return;
    }
    let width_hz = super::fixture::WIDTH_HZ;
    let first_hz = super::fixture::FIRST_HZ;
    let cases = [
        ("offset_1p5", offset_linear_cube(), false),
        (
            "width_1",
            SpectralResampler::channel_local(
                SpectralAxis::new(first_hz + 0.3 * width_hz, width_hz, 3).expect("axis"),
                SpectralKernel::Linear,
            ),
            false,
        ),
        (
            "width_half",
            SpectralResampler::channel_local(
                SpectralAxis::new(first_hz + width_hz, 0.5 * width_hz, 4).expect("axis"),
                SpectralKernel::Linear,
            ),
            false,
        ),
        (
            "savemodel_w2",
            SpectralResampler::channel_local(
                SpectralAxis::new(first_hz + 0.5 * width_hz, 2.0 * width_hz, 3).expect("axis"),
                SpectralKernel::Linear,
            ),
            true,
        ),
        (
            "tabular_w2",
            SpectralResampler::channel_local(
                SpectralAxis::tabular(
                    &[
                        first_hz,
                        first_hz + 2.0 * width_hz,
                        first_hz + 4.5 * width_hz,
                    ],
                    2.0 * width_hz,
                )
                .expect("axis"),
                SpectralKernel::Linear,
            ),
            false,
        ),
    ];
    for (label, resampler, writes_predictions) in cases {
        let basis = resampler.basis();
        let operator = operator(GridPrecision::F32, basis);
        let model = sparse_model(IMAGE, basis.planes() as usize, 107);
        let prepare = |_: usize, planes: PlaneRange| -> Result<_, PassError> {
            Ok(window_of(&operator, &model, planes))
        };
        let mut rows = Rows::random(180, 109, operator.geometry());
        let domain = planes(&operator, &resampler, 2);
        let run_one = |backend, rows: &mut Rows| {
            let pass = MajorCyclePass {
                domains: std::slice::from_ref(&domain),
                weighting: &WeightingGeneration::Natural { taper: None },
                modes: ModeSet::DATA,
                refill_scalar_sum_weight: false,
                model: Some(&prepare),
                residency: Residency::All,
                native_spacing_hz: width_hz,
                backend,
                metal_stage_timing: false,
                metal_svd: casa_imaging_runtime::pass::MetalSvdAdmission::GridAndModel,
                weights: None,
                cube_weights: None,
                chunk_placements: CHUNK_PLACEMENTS,
                chunk_sets: 1,
            };
            let mut out = Vec::new();
            let mut write = |_b: &casa_imaging_runtime::pass::NativeBlock, p: &[Complex32]| {
                out.extend_from_slice(p);
                Ok::<_, casa_imaging_runtime::pass::SourceError>(())
            };
            let mut sink = VisibilitySink {
                predictions: true,
                write: &mut write,
            };
            let mut images = Vec::new();
            rows.restricted.clear();
            run_major_cycle_with_device(
                &pass,
                rows,
                &WorkerTeam::new(2).expect("team"),
                &Cancel::new(),
                &mut |_, img| {
                    images.push(img);
                    Ok(())
                },
                writes_predictions.then_some(&mut sink),
                Some(&casa_imaging_metal::MetalDriver),
                None,
            )
            .expect("fallback pass");
            (images, rows.restricted.clone())
        };
        let (cpu_img, _) = run_one(BackendChoice::Cpu, &mut rows);
        let (metal_img, metal_restrict) = run_one(BackendChoice::Metal, &mut rows);
        assert!(
            metal_restrict.iter().all(|&r| !r),
            "{label} fallback must keep restrict=false: {metal_restrict:?}"
        );
        let worst = worst_relative(&metal_img[0], &cpu_img[0]);
        assert!(worst <= TOLERANCE, "{label}: {worst}");
    }
}

#[derive(Default)]
struct DirectSavemodelLog(std::sync::Arc<std::sync::Mutex<Vec<(u64, u64, u64)>>>);

#[derive(Default)]
struct DirectSavemodelVisitor {
    is_target: bool,
    blocks: Option<u64>,
    missed_rows: Option<u64>,
    partial_flag_blocks: Option<u64>,
}

impl tracing::field::Visit for DirectSavemodelVisitor {
    fn record_u64(&mut self, field: &tracing::field::Field, value: u64) {
        match field.name() {
            "blocks" => self.blocks = Some(value),
            "missed_rows" => self.missed_rows = Some(value),
            "partial_flag_blocks" => self.partial_flag_blocks = Some(value),
            _ => {}
        }
    }

    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" && format!("{value:?}").contains("direct Metal savemodel") {
            self.is_target = true;
        }
    }
}

impl tracing::Subscriber for DirectSavemodelLog {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::Id {
        tracing::Id::from_u64(1)
    }

    fn record(&self, _: &tracing::Id, _: &tracing::span::Record<'_>) {}

    fn record_follows_from(&self, _: &tracing::Id, _: &tracing::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        let mut visitor = DirectSavemodelVisitor::default();
        event.record(&mut visitor);
        if visitor.is_target {
            self.0.lock().expect("log lock").push((
                visitor.blocks.unwrap_or(0),
                visitor.missed_rows.unwrap_or(u64::MAX),
                visitor.partial_flag_blocks.unwrap_or(0),
            ));
        }
    }

    fn enter(&self, _: &tracing::Id) {}

    fn exit(&self, _: &tracing::Id) {}
}

/// Direct Metal `savemodel` with a filled `WeightCache` (MC1 -> MC2) handles
/// partial flags, single zero-weight channels, zero-weight rows, all-flagged
/// rows, `row_flag`, and off-grid samples entirely on the GPU (`missed_rows=0`)
/// while matching CPU predictions, residual images, and sample counts.
#[test]
fn metal_direct_savemodel_filled_cache_and_edge_rows_avoid_cpu_fallback() {
    use casa_imaging_runtime::pass::WeightCache;

    if !available() {
        return;
    }
    let operator = operator(GridPrecision::F32, Basis::Constant);
    let resampler = SpectralResampler::direct(Basis::Constant).expect("direct");
    let model = sparse_model(IMAGE, 1, 163);
    let prepare = |_: usize, planes: PlaneRange| -> Result<_, PassError> {
        Ok(window_of(&operator, &model, planes))
    };
    let mut rows = Rows::random(80, 167, operator.geometry());
    rows.block_rows = 16;
    for row in &mut rows.rows {
        row.flags.fill(false);
    }
    // Partial polarization flags across several blocks.
    rows.rows[2].flags[0] = true;
    rows.rows[20].flags[5] = true;
    rows.rows[50].flags[2] = true;
    // Single unflagged zero-weight channel.
    rows.rows[4].weights[2] = 0.0;
    rows.rows[4].weights[3] = 0.0;
    // Entire zero-weight unflagged row.
    rows.rows[24].weights.fill(0.0);
    // All-flagged row and row_flag row.
    rows.rows[36].flags.fill(true);
    rows.rows[40].projections[0].row_flag = true;
    // Off-grid row (outside padded grid support).
    rows.rows[55].projections[0].uvw_m = [1.0e6, 1.0e6, 0.0];

    let domain = PassDomain {
        operator: &operator,
        resampler: &resampler,
        partition: Partition::regions(&operator, 1),
    };
    let weighting = WeightingGeneration::Natural { taper: None };
    let team = WorkerTeam::new(2).expect("team");
    let mut run_mc1_mc2 = |backend| {
        let cache = WeightCache::new(rows.rows.len() * super::fixture::CHANNELS);
        let mc1 = MajorCyclePass {
            domains: std::slice::from_ref(&domain),
            weighting: &weighting,
            modes: ModeSet::DATA_PSF,
            refill_scalar_sum_weight: false,
            model: None,
            residency: Residency::All,
            native_spacing_hz: super::fixture::WIDTH_HZ,
            backend,
            metal_stage_timing: false,
            metal_svd: casa_imaging_runtime::pass::MetalSvdAdmission::GridAndModel,
            weights: Some(&cache),
            cube_weights: None,
            chunk_placements: CHUNK_PLACEMENTS,
            chunk_sets: 1,
        };
        run_major_cycle_with_device(
            &mc1,
            &mut rows,
            &team,
            &Cancel::new(),
            &mut |_, _| Ok(()),
            None,
            Some(&casa_imaging_metal::MetalDriver),
            None,
        )
        .expect("mc1");
        let mc2 = MajorCyclePass {
            modes: ModeSet::DATA,
            model: Some(&prepare),
            ..mc1
        };
        let mut predicted = Vec::<Complex32>::new();
        let mut write = |_block: &casa_imaging_runtime::pass::NativeBlock, preds: &[Complex32]| {
            predicted.extend_from_slice(preds);
            Ok::<_, casa_imaging_runtime::pass::SourceError>(())
        };
        let mut sink = VisibilitySink {
            predictions: true,
            write: &mut write,
        };
        let mut images = Vec::new();
        let summary = run_major_cycle_with_device(
            &mc2,
            &mut rows,
            &team,
            &Cancel::new(),
            &mut |_, img| {
                images.push(img);
                Ok(())
            },
            Some(&mut sink),
            Some(&casa_imaging_metal::MetalDriver),
            None,
        )
        .expect("mc2");
        (images, predicted, summary)
    };
    let (cpu_img, cpu_pred, cpu_sum) = run_mc1_mc2(BackendChoice::Cpu);
    let log = DirectSavemodelLog::default();
    let captured = DirectSavemodelLog(std::sync::Arc::clone(&log.0));
    let (metal_img, metal_pred, metal_sum) =
        tracing::subscriber::with_default(captured, || run_mc1_mc2(BackendChoice::Metal));
    let events = log.0.lock().expect("log lock").clone();
    assert_eq!(events.len(), 1, "expected one direct savemodel log event");
    let (blocks, missed_rows, partial_flag_blocks) = events[0];
    assert_eq!(blocks, 5);
    assert_eq!(missed_rows, 0, "expected zero CPU missed_rows fallback");
    assert_eq!(partial_flag_blocks, 3, "expected 3 partial-flag blocks");
    assert_eq!(metal_sum.samples, cpu_sum.samples);
    assert_eq!(metal_pred.len(), cpu_pred.len());
    let peak_pred = cpu_pred.iter().map(|c| c.norm()).fold(0.0_f32, f32::max);
    let worst_pred = metal_pred
        .iter()
        .zip(&cpu_pred)
        .map(|(m, c)| (m - c).norm())
        .fold(0.0_f32, f32::max);
    assert!(
        peak_pred > 0.0 && f64::from(worst_pred / peak_pred) <= TOLERANCE,
        "mc2 pred rel diff {} > {TOLERANCE}",
        worst_pred / peak_pred
    );
    let worst_img = worst_relative(&metal_img[0], &cpu_img[0]);
    assert!(worst_img <= TOLERANCE, "mc2 residual diff {worst_img}");
}

/// Non-direct (`Nearest`) single-plane Metal `savemodel` exercises parallelized
/// CPU `missed_rows` fallback and in-place partial-flag zeroing via
/// `host_cells_mut()`, matching CPU predictions and residuals.
#[test]
fn metal_nearest_savemodel_parallel_missed_rows_matches_cpu() {
    if !available() {
        return;
    }
    let width_hz = super::fixture::WIDTH_HZ;
    let axis = SpectralAxis::new(super::fixture::FIRST_HZ + 2.5 * width_hz, 6.0 * width_hz, 1)
        .expect("axis");
    let resampler = SpectralResampler::channel_local(axis, SpectralKernel::Nearest);
    let operator = operator(GridPrecision::F32, resampler.basis());
    let model = sparse_model(IMAGE, 1, 173);
    let prepare = |_: usize, planes: PlaneRange| -> Result<_, PassError> {
        Ok(window_of(&operator, &model, planes))
    };
    let mut rows = Rows::random(48, 179, operator.geometry());
    rows.block_rows = 16;
    for row in &mut rows.rows {
        row.flags.fill(false);
    }
    for idx in [1usize, 3, 7, 9, 12, 19, 25, 33, 41] {
        rows.rows[idx].weights.fill(0.0);
    }
    rows.rows[2].flags[0] = true;
    rows.rows[22].flags[3] = true;

    let domain = PassDomain {
        operator: &operator,
        resampler: &resampler,
        partition: Partition::regions(&operator, 1),
    };
    let weighting = WeightingGeneration::Natural { taper: None };
    let team = WorkerTeam::new(2).expect("team");
    let mut run_case = |backend| {
        let pass = MajorCyclePass {
            domains: std::slice::from_ref(&domain),
            weighting: &weighting,
            modes: ModeSet::DATA,
            refill_scalar_sum_weight: false,
            model: Some(&prepare),
            residency: Residency::All,
            native_spacing_hz: width_hz,
            backend,
            metal_stage_timing: false,
            metal_svd: casa_imaging_runtime::pass::MetalSvdAdmission::GridAndModel,
            weights: None,
            cube_weights: None,
            chunk_placements: CHUNK_PLACEMENTS,
            chunk_sets: 1,
        };
        let mut predicted = Vec::<Complex32>::new();
        let mut write = |_block: &casa_imaging_runtime::pass::NativeBlock, preds: &[Complex32]| {
            predicted.extend_from_slice(preds);
            Ok::<_, casa_imaging_runtime::pass::SourceError>(())
        };
        let mut sink = VisibilitySink {
            predictions: true,
            write: &mut write,
        };
        let mut images = Vec::new();
        let summary = run_major_cycle_with_device(
            &pass,
            &mut rows,
            &team,
            &Cancel::new(),
            &mut |_, img| {
                images.push(img);
                Ok(())
            },
            Some(&mut sink),
            Some(&casa_imaging_metal::MetalDriver),
            None,
        )
        .expect("nearest savemodel");
        (images, predicted, summary)
    };
    let (cpu_img, cpu_pred, cpu_sum) = run_case(BackendChoice::Cpu);
    let log = DirectSavemodelLog::default();
    let captured = DirectSavemodelLog(std::sync::Arc::clone(&log.0));
    let (metal_img, metal_pred, metal_sum) =
        tracing::subscriber::with_default(captured, || run_case(BackendChoice::Metal));
    let events = log.0.lock().expect("log lock").clone();
    assert_eq!(events.len(), 1);
    assert!(
        events[0].1 > 0,
        "expected missed_rows > 0 for nearest fallback"
    );
    assert_eq!(metal_sum.samples, cpu_sum.samples);
    assert_eq!(metal_pred.len(), cpu_pred.len());
    let peak_pred = cpu_pred.iter().map(|c| c.norm()).fold(0.0_f32, f32::max);
    let worst_pred = metal_pred
        .iter()
        .zip(&cpu_pred)
        .map(|(m, c)| (m - c).norm())
        .fold(0.0_f32, f32::max);
    assert!(
        peak_pred > 0.0 && f64::from(worst_pred / peak_pred) <= TOLERANCE,
        "nearest pred rel diff {} > {TOLERANCE}",
        worst_pred / peak_pred
    );
    let worst_img = worst_relative(&metal_img[0], &cpu_img[0]);
    assert!(worst_img <= TOLERANCE, "nearest residual diff {worst_img}");
}
