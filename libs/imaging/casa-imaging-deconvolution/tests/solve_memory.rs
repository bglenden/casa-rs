// SPDX-License-Identifier: LGPL-3.0-or-later
//! What one plane's minor cycle holds ([`run_plane`]) stays within what the
//! minor cycle admits for it ([`solve_bytes`]).
//!
//! This binary's global allocator counts the live heap; the law measures
//! the most a solve adds to it, for every solver, on two plane shapes, over
//! a sky of points and broad sources on which multiscale and Taylor
//! components add flux to many pixels each. A global allocator applies to
//! this test binary alone.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use casa_imaging_deconvolution::{
    Clark, ClarkPolarized, CycleControls, Hogbom, MaskBox, MinorCycleView, Multiscale, PlaneShape,
    PlaneStatistics, PsfSummary, ReconstructionMask, ReconstructionMaskPlan, Solver, Support,
    Taylor, mem_plane_bytes, mem_step, mem_step_bytes, run_mem_plane, run_plane,
    run_plane_prepared, solve_bytes, solve_bytes_in_support, solve_bytes_prepared,
    solve_bytes_prepared_in_support,
};

#[global_allocator]
static HEAP: CountingHeap = CountingHeap;

/// The system allocator, counting live bytes.
struct CountingHeap;

static LIVE: AtomicU64 = AtomicU64::new(0);
static MEASURING: AtomicBool = AtomicBool::new(false);
static BASELINE: AtomicU64 = AtomicU64::new(0);
static PEAK: AtomicU64 = AtomicU64::new(0);

// SAFETY: every method forwards to `System` with the caller's arguments and
// only adds atomic bookkeeping, which allocates nothing.
unsafe impl GlobalAlloc for CountingHeap {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: the caller's contract for `alloc`.
        let pointer = unsafe { System.alloc(layout) };
        if !pointer.is_null() {
            grow(layout.size() as u64);
        }
        pointer
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        // SAFETY: the caller's contract for `alloc_zeroed`.
        let pointer = unsafe { System.alloc_zeroed(layout) };
        if !pointer.is_null() {
            grow(layout.size() as u64);
        }
        pointer
    }

    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        // SAFETY: the caller's contract for `dealloc`.
        unsafe { System.dealloc(pointer, layout) };
        LIVE.fetch_sub(layout.size() as u64, Ordering::Relaxed);
    }

    unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let (old, new) = (layout.size() as u64, new_size as u64);
        // SAFETY: the caller's contract for `realloc`.
        let moved = unsafe { System.realloc(pointer, layout, new_size) };
        if !moved.is_null() {
            if moved != pointer {
                // Old and new bytes were both held while the block moved.
                observe(LIVE.load(Ordering::Relaxed) + new);
            }
            if new >= old {
                grow(new - old);
            } else {
                LIVE.fetch_sub(old - new, Ordering::Relaxed);
            }
        }
        moved
    }
}

fn grow(bytes: u64) {
    observe(LIVE.fetch_add(bytes, Ordering::Relaxed) + bytes);
}

fn observe(live: u64) {
    if MEASURING.load(Ordering::Relaxed) {
        PEAK.fetch_max(
            live.saturating_sub(BASELINE.load(Ordering::Relaxed)),
            Ordering::Relaxed,
        );
    }
}

/// One measurement at a time: the allocator is the process's.
static MEASUREMENT: Mutex<()> = Mutex::new(());

/// A Gaussian of `width` pixels and unit peak at `at` on `shape`.
fn gaussian(shape: PlaneShape, at: [f64; 2], width: f64) -> Vec<f64> {
    (0..shape.len())
        .map(|index| {
            let [x, y] = shape.pixel(index);
            let r2 = (x as f64 - at[0]).powi(2) + (y as f64 - at[1]).powi(2);
            (-r2 / (2.0 * width * width)).exp()
        })
        .collect()
}

/// A sky of two points and two broad sources seen through a beam of two
/// pixels: the residual, and the PSF centred on the plane.
fn sky(shape: PlaneShape) -> (Vec<f64>, Vec<f64>) {
    let (nx, ny) = (shape.nx as f64, shape.ny as f64);
    let mut residual = vec![0.0; shape.len()];
    for (at, width, flux) in [
        ([0.3 * nx, 0.4 * ny], 2.0, 1.0),
        ([0.7 * nx, 0.6 * ny], 2.0, 0.6),
        ([0.5 * nx, 0.3 * ny], 9.0, 0.8),
        ([0.35 * nx, 0.7 * ny], 14.0, 0.5),
    ] {
        for (value, source) in residual.iter_mut().zip(gaussian(shape, at, width)) {
            *value += flux * source;
        }
    }
    (residual, psf(shape, 0))
}

/// PSF term `term` of a Taylor plane, centred on the plane, with peaks
/// 1, 0.1 and 0.05, so that their Hessian inverts.
fn psf(shape: PlaneShape, term: usize) -> Vec<f64> {
    let centre = shape.centre().map(|centre| centre as f64);
    let peak = [1.0, 0.1, 0.05][term];
    gaussian(shape, centre, 2.0)
        .into_iter()
        .map(|value| value * peak)
        .collect()
}

/// The most `solver` adds to the live heap solving a plane of `shape` for
/// `iterations` components, and what the minor cycle admits for it.
fn measure<S: Solver>(
    solver: &S,
    shape: PlaneShape,
    terms: usize,
    psf_terms: usize,
    iterations: usize,
) -> (u64, u64) {
    const TRACE: usize = 64;
    let (residual, _) = sky(shape);
    // A Taylor plane's higher residual terms: the residual weighted down.
    let residual = (0..terms)
        .map(|term| {
            residual
                .iter()
                .map(|value| value * 0.5_f64.powi(term as i32))
                .collect()
        })
        .collect::<Vec<Vec<f64>>>();
    let psf = (0..psf_terms)
        .map(|term| psf(shape, term))
        .collect::<Vec<_>>();
    let summary = PsfSummary::new(&psf[0], shape).expect("a PSF summary");
    let support = Support::full(shape);
    let statistics = PlaneStatistics::measure(&residual[0], &support, &support, 0.0, false);
    let view = MinorCycleView {
        shape,
        residual: &residual,
        psf: &psf,
        summary: &summary,
        support: &support,
    };
    let cycle = CycleControls {
        iterations,
        threshold: 0.0,
        threshold_reached: true,
        gain: 0.1,
        nsigma: 0.0,
    };
    PEAK.store(0, Ordering::Relaxed);
    BASELINE.store(LIVE.load(Ordering::Relaxed), Ordering::Relaxed);
    MEASURING.store(true, Ordering::Relaxed);
    let outcome = run_plane(solver, &view, &cycle, &statistics, TRACE);
    MEASURING.store(false, Ordering::Relaxed);
    let outcome = outcome.expect("the plane solves");
    assert!(outcome.components > 0, "the solve cleaned");
    (
        PEAK.load(Ordering::Relaxed),
        solve_bytes(solver, shape, terms, iterations + 1, TRACE),
    )
}

#[test]
fn a_plane_solve_holds_at_most_what_it_is_admitted() {
    let _measurement = MEASUREMENT.lock().expect("measurement lock");
    let mut breaches = Vec::new();
    for shape in [
        PlaneShape { nx: 97, ny: 80 },
        PlaneShape { nx: 256, ny: 256 },
    ] {
        let measured = [
            ("hogbom", measure(&Hogbom::new(false), shape, 1, 1, 300)),
            ("clark", measure(&Clark::new(), shape, 1, 1, 300)),
            (
                "clark IV",
                measure(&ClarkPolarized::<2>::new(), shape, 2, 1, 300),
            ),
            (
                "clark IQUV",
                measure(&ClarkPolarized::<4>::new(), shape, 4, 1, 300),
            ),
            (
                "multiscale",
                measure(
                    &Multiscale::new(vec![0.0, 6.0, 24.0], 0.6),
                    shape,
                    1,
                    1,
                    300,
                ),
            ),
            (
                "taylor",
                measure(&Taylor::new(2, vec![0.0], 0.6), shape, 2, 3, 300),
            ),
            (
                "multiscale taylor",
                measure(&Taylor::new(2, vec![0.0, 6.0, 24.0], 0.6), shape, 2, 3, 300),
            ),
        ];
        for (label, (held, admitted)) in measured {
            eprintln!(
                "{label} {}×{}: held {held} bytes, admitted {admitted}",
                shape.nx, shape.ny
            );
            if held > admitted {
                breaches.push(format!(
                    "{label} {}×{}: held {held} bytes, admitted {admitted}",
                    shape.nx, shape.ny
                ));
            }
        }
    }
    assert!(breaches.is_empty(), "{breaches:#?}");
}

/// The live heap kept by [`Solver::prepare`] and the peak incremental heap
/// added during a warm [`run_plane_prepared`] solve.
fn measure_prepared<S: Solver>(
    solver: &S,
    shape: PlaneShape,
    terms: usize,
    psf_terms: usize,
    iterations: usize,
) -> (u64, u64, u64, u64) {
    const TRACE: usize = 64;
    let (residual, _) = sky(shape);
    let residual = (0..terms)
        .map(|term| {
            residual
                .iter()
                .map(|value| value * 0.5_f64.powi(term as i32))
                .collect()
        })
        .collect::<Vec<Vec<f64>>>();
    let psf = (0..psf_terms)
        .map(|term| psf(shape, term))
        .collect::<Vec<_>>();
    let summary = PsfSummary::new(&psf[0], shape).expect("a PSF summary");
    let support = Support::full(shape);
    let statistics = PlaneStatistics::measure(&residual[0], &support, &support, 0.0, false);
    let view = MinorCycleView {
        shape,
        residual: &residual,
        psf: &psf,
        summary: &summary,
        support: &support,
    };
    let cycle = CycleControls {
        iterations,
        threshold: 0.0,
        threshold_reached: true,
        gain: 0.1,
        nsigma: 0.0,
    };
    let prep_before = LIVE.load(Ordering::Relaxed);
    let prepared = solver.prepare(&view).expect("prepare");
    let prep_kept = LIVE.load(Ordering::Relaxed).saturating_sub(prep_before);
    let prep_admitted = solver.prepared_bytes(shape, terms);
    let mut slot = Some(prepared);

    PEAK.store(0, Ordering::Relaxed);
    BASELINE.store(LIVE.load(Ordering::Relaxed), Ordering::Relaxed);
    MEASURING.store(true, Ordering::Relaxed);
    let outcome = run_plane_prepared(solver, &mut slot, &view, &cycle, &statistics, TRACE);
    MEASURING.store(false, Ordering::Relaxed);
    let outcome = outcome.expect("the warm plane solves");
    assert!(outcome.components > 0, "the solve cleaned");
    (
        prep_kept,
        prep_admitted,
        PEAK.load(Ordering::Relaxed),
        solve_bytes_prepared(solver, shape, terms, iterations + 1, TRACE),
    )
}

#[test]
fn a_prepared_plane_solve_holds_at_most_what_it_is_admitted() {
    let _measurement = MEASUREMENT.lock().expect("measurement lock");
    let mut breaches = Vec::new();
    for shape in [
        PlaneShape { nx: 97, ny: 80 },
        PlaneShape { nx: 256, ny: 256 },
    ] {
        let measured = [
            (
                "hogbom",
                measure_prepared(&Hogbom::new(false), shape, 1, 1, 300),
            ),
            ("clark", measure_prepared(&Clark::new(), shape, 1, 1, 300)),
            (
                "clark IV",
                measure_prepared(&ClarkPolarized::<2>::new(), shape, 2, 1, 300),
            ),
            (
                "clark IQUV",
                measure_prepared(&ClarkPolarized::<4>::new(), shape, 4, 1, 300),
            ),
            (
                "multiscale",
                measure_prepared(
                    &Multiscale::new(vec![0.0, 6.0, 24.0], 0.6),
                    shape,
                    1,
                    1,
                    300,
                ),
            ),
            (
                "taylor",
                measure_prepared(&Taylor::new(2, vec![0.0], 0.6), shape, 2, 3, 300),
            ),
            (
                "multiscale taylor",
                measure_prepared(&Taylor::new(2, vec![0.0, 6.0, 24.0], 0.6), shape, 2, 3, 300),
            ),
        ];
        for (label, (prep_kept, prep_admitted, held, admitted)) in measured {
            eprintln!(
                "{label} {}×{}: prep {prep_kept}/{prep_admitted}, warm {held}/{admitted}",
                shape.nx, shape.ny
            );
            if prep_kept > prep_admitted {
                breaches.push(format!(
                    "{label} {}×{} prepared: held {prep_kept} bytes, admitted {prep_admitted}",
                    shape.nx, shape.ny
                ));
            }
            if held > admitted {
                breaches.push(format!(
                    "{label} {}×{} warm: held {held} bytes, admitted {admitted}",
                    shape.nx, shape.ny
                ));
            }
        }
    }
    assert!(breaches.is_empty(), "{breaches:#?}");
}

#[test]
fn dense_mem_step_holds_at_most_what_it_is_admitted() {
    let _measurement = MEASUREMENT.lock().expect("measurement lock");
    for shape in [PlaneShape::new(97, 80), PlaneShape::new(256, 256)] {
        let (dirty, psf) = sky(shape);
        let residual = vec![dirty];
        let psf = vec![psf];
        let summary = PsfSummary::new(&psf[0], shape).unwrap();
        let support = Support::full(shape);
        let view = MinorCycleView {
            shape,
            residual: &residual,
            psf: &psf,
            summary: &summary,
            support: &support,
        };
        PEAK.store(0, Ordering::Relaxed);
        BASELINE.store(LIVE.load(Ordering::Relaxed), Ordering::Relaxed);
        MEASURING.store(true, Ordering::Relaxed);
        let result = mem_step(&view, 2, 0.1);
        MEASURING.store(false, Ordering::Relaxed);
        let result = result.expect("MEM step solves");
        assert_eq!(result.iterations, 2);
        let held = PEAK.load(Ordering::Relaxed);
        let admitted = mem_step_bytes(shape);
        assert!(
            held <= admitted,
            "MEM {}x{} holds {held} bytes, admits {admitted}",
            shape.nx,
            shape.ny
        );
    }
}

#[test]
fn dense_mem_plane_holds_at_most_what_it_is_admitted() {
    let _measurement = MEASUREMENT.lock().expect("measurement lock");
    let shape = PlaneShape::new(97, 80);
    let (dirty, psf) = sky(shape);
    let residual = vec![dirty];
    let psf = vec![psf];
    let summary = PsfSummary::new(&psf[0], shape).unwrap();
    let support = Support::full(shape);
    let statistics = PlaneStatistics::measure(&residual[0], &support, &support, 0.0, false);
    let view = MinorCycleView {
        shape,
        residual: &residual,
        psf: &psf,
        summary: &summary,
        support: &support,
    };
    let controls = CycleControls {
        iterations: 2,
        threshold: 0.1,
        threshold_reached: false,
        gain: 0.1,
        nsigma: 0.0,
    };
    PEAK.store(0, Ordering::Relaxed);
    BASELINE.store(LIVE.load(Ordering::Relaxed), Ordering::Relaxed);
    MEASURING.store(true, Ordering::Relaxed);
    let result = run_mem_plane(&view, &controls, &statistics);
    MEASURING.store(false, Ordering::Relaxed);
    let (result, model, _) = result.unwrap();
    assert!(result.iterations > 0);
    assert_eq!(model.len(), shape.len());
    let held = PEAK.load(Ordering::Relaxed);
    let admitted = mem_plane_bytes(shape);
    assert!(
        held <= admitted,
        "MEM plane holds {held} bytes, admits {admitted}"
    );
}

#[test]
fn dense_delta_and_masked_solve_hold_at_most_what_they_are_admitted() {
    use casa_imaging_model::{DirectionCoordinateSpec, DirectionFrame, Projection, SkyDirection};
    const TRACE: usize = 64;
    let _measurement = MEASUREMENT.lock().expect("measurement lock");
    let coord = DirectionCoordinateSpec::new(
        Projection::Sin,
        SkyDirection::new(DirectionFrame::J2000, 1.0, 0.5),
        [1.0, 1.0],
        [-1.0e-4, 1.0e-4],
        [[1.0, 0.0], [0.0, 1.0]],
        [180.0, 90.0],
    );

    // 1. Multi-step dense Delta promotion and merge under cold and prepared admissions.
    let small = PlaneShape::new(97, 80);
    for (label, cold_only, iterations) in [
        ("multiscale 1-step", false, 300),
        ("multiscale 2-step merge", true, 2500),
    ] {
        let solver = Multiscale::new(vec![0.0, 6.0, 24.0], 0.6);
        let (held, admitted) = measure(&solver, small, 1, 1, iterations);
        assert!(
            held <= admitted,
            "{label} cold: held {held} > admitted {admitted}"
        );
        if !cold_only {
            let (prep, prep_admit, warm_held, warm_admit) =
                measure_prepared(&solver, small, 1, 1, iterations);
            assert!(prep <= prep_admit);
            assert!(warm_held <= warm_admit);
        }
    }
    let taylor = Taylor::new(2, vec![0.0, 6.0, 24.0], 0.6);
    let (held, admitted) = measure(&taylor, small, 2, 3, 2500);
    assert!(
        held <= admitted,
        "taylor 2-step merge: held {held} > admitted {admitted}"
    );

    // 2. Masked multiscale and MT-MFS (both interior box and wrapped edge box) fit solve_bytes_in_support.
    let shape = PlaneShape::new(256, 256);
    let (mut base_res, _) = sky(shape);
    base_res[shape.index(4, 4)] += 2.0; // ensure edge box cleans too
    for (label, bx, scales) in [
        (
            "interior multiscale",
            MaskBox::new([68, 94], [84, 110]).unwrap(),
            vec![0.0, 5.0, 12.0],
        ),
        (
            "wrapped-scale0 taylor edge",
            MaskBox::new([0, 0], [16, 16]).unwrap(),
            vec![5.0, 12.0],
        ),
    ] {
        let plan = ReconstructionMaskPlan::Boxes {
            coordinate: coord,
            boxes: vec![bx],
        };
        let mask = ReconstructionMask::from_boxes(coord, [shape.nx, shape.ny], [bx]).expect("mask");
        let support = Support::new(shape, mask.plane(0, 0).expect("plane").to_vec());
        let is_taylor = scales[0] > 0.0;
        let (terms, psf_terms) = if is_taylor { (2, 3) } else { (1, 1) };
        let residual = (0..terms)
            .map(|t| {
                base_res
                    .iter()
                    .map(|v| v * 0.5_f64.powi(t as i32))
                    .collect()
            })
            .collect::<Vec<Vec<f64>>>();
        let psf = (0..psf_terms).map(|t| psf(shape, t)).collect::<Vec<_>>();
        let summary = PsfSummary::new(&psf[0], shape).expect("psf");
        let stats = PlaneStatistics::measure(&residual[0], &support, &support, 0.0, false);
        let view = MinorCycleView {
            shape,
            residual: &residual,
            psf: &psf,
            summary: &summary,
            support: &support,
        };
        let controls = CycleControls {
            iterations: 300,
            threshold: 0.0,
            threshold_reached: true,
            gain: 0.1,
            nsigma: 0.0,
        };
        let (radius, wrap, full_admit, masked_admit, warm_masked, outcome) = if is_taylor {
            let solver = Taylor::new(terms, scales, 0.6);
            let (radius, wrap) = solver.dilation_radius(shape);
            let max_cells = plan.dilated_support_cells([shape.nx, shape.ny], radius, wrap);
            let full_admit = solve_bytes(&solver, shape, terms, controls.iterations + 1, TRACE);
            let masked_admit = solve_bytes_in_support(
                &solver,
                shape,
                terms,
                controls.iterations + 1,
                TRACE,
                max_cells,
            );
            let warm_masked = solve_bytes_prepared_in_support(
                &solver,
                shape,
                terms,
                controls.iterations + 1,
                TRACE,
                max_cells,
            );
            PEAK.store(0, Ordering::Relaxed);
            BASELINE.store(LIVE.load(Ordering::Relaxed), Ordering::Relaxed);
            MEASURING.store(true, Ordering::Relaxed);
            let out = run_plane(&solver, &view, &controls, &stats, TRACE).unwrap();
            MEASURING.store(false, Ordering::Relaxed);
            (radius, wrap, full_admit, masked_admit, warm_masked, out)
        } else {
            let solver = Multiscale::new(scales, 0.6);
            let (radius, wrap) = solver.dilation_radius(shape);
            let max_cells = plan.dilated_support_cells([shape.nx, shape.ny], radius, wrap);
            let full_admit = solve_bytes(&solver, shape, terms, controls.iterations + 1, TRACE);
            let masked_admit = solve_bytes_in_support(
                &solver,
                shape,
                terms,
                controls.iterations + 1,
                TRACE,
                max_cells,
            );
            let warm_masked = solve_bytes_prepared_in_support(
                &solver,
                shape,
                terms,
                controls.iterations + 1,
                TRACE,
                max_cells,
            );
            PEAK.store(0, Ordering::Relaxed);
            BASELINE.store(LIVE.load(Ordering::Relaxed), Ordering::Relaxed);
            MEASURING.store(true, Ordering::Relaxed);
            let out = run_plane(&solver, &view, &controls, &stats, TRACE).unwrap();
            MEASURING.store(false, Ordering::Relaxed);
            (radius, wrap, full_admit, masked_admit, warm_masked, out)
        };
        assert!(outcome.components > 0, "{label} should clean");
        assert!(
            masked_admit < full_admit,
            "{label}: radius={radius} wrap={wrap} masked {masked_admit} should be < full {full_admit}"
        );
        let held = PEAK.load(Ordering::Relaxed);
        assert!(
            held <= masked_admit,
            "{label}: held {held} > masked_admit {masked_admit}"
        );
        assert!(warm_masked <= masked_admit);
    }
}

#[test]
fn concurrent_convolution_lanes_stay_within_admitted_solve_bytes() {
    let _measurement = MEASUREMENT.lock().expect("measurement lock");
    // Build the worker pool before enabling allocation measurement so pool
    // startup overhead is not attributed to solver working memory.
    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(4)
        .build()
        .expect("4-thread pool");
    let mut breaches = Vec::new();
    pool.install(|| {
        for shape in [
            PlaneShape { nx: 97, ny: 80 },
            PlaneShape { nx: 256, ny: 256 },
        ] {
            for (label, scales, is_taylor) in [
                ("ms 3-scale", vec![0.0, 6.0, 24.0], false),
                ("ms 5-scale", vec![0.0, 3.0, 6.0, 12.0, 24.0], false),
                ("mtmfs 3-scale", vec![0.0, 6.0, 24.0], true),
                ("mtmfs 5-scale", vec![0.0, 3.0, 6.0, 12.0, 24.0], true),
            ] {
                if is_taylor {
                    let solver = Taylor::new(2, scales, 0.6)
                        .with_fft_threads(4)
                        .with_convolution_lanes(4);
                    let (cold_held, cold_admitted) = measure(&solver, shape, 2, 3, 200);
                    let (prep_held, prep_admitted, warm_held, warm_admitted) =
                        measure_prepared(&solver, shape, 2, 3, 200);
                    if cold_held > cold_admitted {
                        breaches.push(format!(
                            "{label} {}x{} cold: held {cold_held} > admitted {cold_admitted}",
                            shape.nx, shape.ny
                        ));
                    }
                    if prep_held > prep_admitted {
                        breaches.push(format!(
                            "{label} {}x{} prep: held {prep_held} > admitted {prep_admitted}",
                            shape.nx, shape.ny
                        ));
                    }
                    if warm_held > warm_admitted {
                        breaches.push(format!(
                            "{label} {}x{} warm: held {warm_held} > admitted {warm_admitted}",
                            shape.nx, shape.ny
                        ));
                    }
                } else {
                    let solver = Multiscale::new(scales, 0.6)
                        .with_fft_threads(4)
                        .with_convolution_lanes(4);
                    let (cold_held, cold_admitted) = measure(&solver, shape, 1, 1, 200);
                    let (prep_held, prep_admitted, warm_held, warm_admitted) =
                        measure_prepared(&solver, shape, 1, 1, 200);
                    if cold_held > cold_admitted {
                        breaches.push(format!(
                            "{label} {}x{} cold: held {cold_held} > admitted {cold_admitted}",
                            shape.nx, shape.ny
                        ));
                    }
                    if prep_held > prep_admitted {
                        breaches.push(format!(
                            "{label} {}x{} prep: held {prep_held} > admitted {prep_admitted}",
                            shape.nx, shape.ny
                        ));
                    }
                    if warm_held > warm_admitted {
                        breaches.push(format!(
                            "{label} {}x{} warm: held {warm_held} > admitted {warm_admitted}",
                            shape.nx, shape.ny
                        ));
                    }
                }
            }
        }
    });
    assert!(breaches.is_empty(), "{breaches:#?}");
}
