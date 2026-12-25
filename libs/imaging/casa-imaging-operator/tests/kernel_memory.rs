// SPDX-License-Identifier: LGPL-3.0-or-later
//! Building a kernel set holds no more than the bytes it states before it
//! allocates them, and the set holds what it says it holds.
//!
//! A run admits a W-projection or mosaic set in two stages: the screens
//! (`screens_bytes`, before any is transformed), then the kernels cut from
//! them (`kernel_bytes`, once their supports are known), and keeps the
//! set's `resident_bytes` while the operator lives; a spheroidal set's
//! `bytes` before it is built; an AW catalog's `charge_bytes` once its
//! index is read, for the workers that fetch its cells. This binary's
//! global allocator counts the live heap and measures each stage against
//! its statement. A global allocator applies to this test binary alone,
//! and each law runs alone in a process of its own ([`alone`]).

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use casa_core::Correlation;
use casa_imaging_model::{
    EvlaDishSurface, NativeAwFrequencyGroup, NativeAwGrid, NativeAwRequestInput, NativeAwTerms,
    PolarizationCoordinate,
};
use casa_imaging_operator::{
    AiryDish, AwCatalog, AwIndexing, Basis, CellHold, CfKey, ConvolutionFunctionSet, CpuBackend,
    EvlaApertureModel, GridBackend, GridGeometry, GridPadding, GridPrecision, ImageExtent,
    LegacyEpConvolution, LegacyEpWPlanePlan, MeasurementOperator, Mode, ModeSet, MosaicPb,
    MosaicRules, MosaicWindow, PaddingFactor, Placement, PlaneRange, PolarizationRouting,
    RowContext, SampleBuffer, Spheroidal, TapLayout, WPlaneCount, WPlanes, Work,
};
use casa_numerics::PrimaryBeam;
use num_complex::Complex32;

#[path = "kernel_memory_cases/aw_cache.rs"]
mod aw_cache;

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

/// The environment variable that names the law a child process of
/// [`alone`] runs.
const LAW_VAR: &str = "CASA_RS_COUNTING_LAW";

/// The test a law's process runs before the law ([`alone`]).
const SETTLE: &str = "a_counting_law_process_settles";

/// Whether [`SETTLE`] ran in this process.
static SETTLED: AtomicBool = AtomicBool::new(false);

/// Runs first in a law's process ([`alone`]): libtest's main thread sets up
/// its wait for results while the first test it starts runs, so the law,
/// which runs second, measures none of it. The pause makes sure the main
/// thread is waiting before this test reports.
#[test]
#[ignore = "alone runs it before a law, in the law's process"]
fn a_counting_law_process_settles() {
    std::thread::sleep(std::time::Duration::from_millis(10));
    SETTLED.store(true, Ordering::Relaxed);
}

/// Whether this process runs the law `name` alone; if it does not, run the
/// law alone and assert that it passed.
///
/// The counters see every allocation in the process, and libtest runs a
/// binary's tests in one process: under `cargo test` its main thread starts
/// tests and reports their results, and the binary's other tests run, while
/// a law measures. So each law begins `if !alone("law") { return; }`, with
/// its own name. In the harness's process it runs [`SETTLE`], then the law
/// (libtest runs tests in name order), in a child process of this binary
/// with one test thread, so that the harness only waits while the law runs;
/// in the child it returns true.
fn alone(name: &str) -> bool {
    // libtest names each test's thread after the test.
    assert_eq!(
        std::thread::current().name(),
        Some(name),
        "a law runs alone under its own name"
    );
    let ran = format!("{name} ran alone");
    if std::env::var_os(LAW_VAR).is_some_and(|law| law == name) {
        assert!(
            SETTLED.load(Ordering::Relaxed),
            "{SETTLE} runs before {name}"
        );
        println!("{ran}");
        return true;
    }
    let output = std::process::Command::new(std::env::current_exe().expect("this test binary"))
        .args([
            SETTLE,
            name,
            "--exact",
            "--include-ignored",
            "--test-threads=1",
            "--nocapture",
        ])
        .env(LAW_VAR, name)
        .output()
        .expect("the law's process runs");
    eprint!("{}", String::from_utf8_lossy(&output.stderr));
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success(),
        "{name} alone: {}\n{stdout}",
        output.status
    );
    assert!(stdout.contains(&ran), "{name} did not run alone:\n{stdout}");
    false
}

/// The most `stage` adds to the live heap while it runs, and what it adds
/// to or frees from it by its end, with its result.
fn measure<T>(stage: impl FnOnce() -> T) -> (u64, i64, T) {
    let baseline = LIVE.load(Ordering::Relaxed);
    PEAK.store(0, Ordering::Relaxed);
    BASELINE.store(baseline, Ordering::Relaxed);
    MEASURING.store(true, Ordering::Relaxed);
    let result = stage();
    MEASURING.store(false, Ordering::Relaxed);
    let left = LIVE.load(Ordering::Relaxed) as i64 - baseline as i64;
    (PEAK.load(Ordering::Relaxed), left, result)
}

#[test]
fn supplied_continuum_fit_does_not_retain_copy_of_admitted_samples() {
    use casa_imaging_model::ContinuumChannelUse;
    use casa_imaging_operator::{ContinuumRowInput, ContinuumSample, fit_and_subtract_continuum};
    use num_complex::Complex64;

    if !alone("supplied_continuum_fit_does_not_retain_copy_of_admitted_samples") {
        return;
    }
    const CHANNELS: u64 = 8_192;
    let frequencies: Vec<_> = (0..CHANNELS).map(|channel| channel as f64).collect();
    let samples: Vec<_> = frequencies
        .iter()
        .map(|&frequency| {
            let normalized = 1.0 - 2.0 * frequency / (CHANNELS - 1) as f64;
            ContinuumSample::new(
                Complex64::new(3.0 + 1.5 * normalized, -2.0 + 0.5 * normalized),
                false,
                2.0,
                ContinuumChannelUse::FitAndApply,
            )
        })
        .collect();
    let (peak, _, fit) = measure(|| {
        fit_and_subtract_continuum(ContinuumRowInput::new(&frequencies, &samples, 1))
            .expect("two-term weighted fit")
    });
    assert_eq!(fit.fit_sample_indices().len() as u64, CHANNELS);
    assert!(
        fit.residual()
            .iter()
            .all(|residual| residual.norm() < 1.0e-10)
    );
    // Per channel: one normalized coordinate, one index, the two-term row
    // and its basis, and the weighted dense design and SVD's peak work arrays.
    let per_channel =
        size_of::<usize>() + size_of::<(Vec<f64>, f64, f64)>() + 11 * size_of::<f64>();
    let limit = CHANNELS * per_channel as u64 + 4096;
    assert!(
        peak <= limit,
        "supplied continuum fit peaked at {peak} bytes, above {limit}"
    );
    println!("continuum live peak: {peak} bytes across {CHANNELS} channels");
}

fn routing() -> PolarizationRouting {
    PolarizationRouting::compile(
        &[Correlation::XX, Correlation::YY],
        &[PolarizationCoordinate::StokesI],
    )
    .expect("routing")
}

fn geometry(image: usize, increment_rad: f64, padding: GridPadding) -> GridGeometry {
    GridGeometry::new(
        ImageExtent {
            shape: [image, image],
            increment_rad: [-increment_rad, increment_rad],
            reference_pixel: [image / 2, image / 2],
        },
        padding,
    )
    .expect("geometry")
}

#[test]
fn w_projection_stages_hold_at_most_what_they_state() {
    if !alone("w_projection_stages_hold_at_most_what_they_state") {
        return;
    }
    let routing = routing();
    for (image, planes) in [(64, 1), (64, 8), (200, 16), (200, 32)] {
        let geometry = geometry(
            image,
            1.0e-3,
            GridPadding::CasaComposite(PaddingFactor::TCLEAN),
        );
        let count = WPlaneCount::Fixed(planes);
        // FFTW's plan for the screen joins the process's plan cache, which
        // keeps it; plan it before measuring retained bytes.
        drop(WPlanes::new(&geometry, &routing, count).expect("warm planes"));
        for workers in [1, 4] {
            let label = format!("{image} px, {planes} planes, {workers} workers");
            let screens = WPlanes::screens_bytes(&geometry, count, workers).expect("screens bytes");
            let fixed =
                WPlanes::fixed_resident_bytes(&geometry, count).expect("fixed resident bytes");
            let admitted_cells = AtomicU64::new(0);
            let (peak, left, set) = measure(|| {
                WPlanes::build_admitted(&geometry, &routing, count, workers, |bytes| {
                    admitted_cells.fetch_add(bytes, Ordering::Relaxed);
                    Ok::<(), casa_imaging_operator::OperatorError>(())
                })
                .expect("planes")
            });
            let stated = screens + fixed + admitted_cells.load(Ordering::Relaxed);
            assert!(
                peak <= stated,
                "{label}: build held {peak}, stated {stated} (screens {screens}, fixed {fixed}, cells {})",
                admitted_cells.load(Ordering::Relaxed)
            );
            assert_eq!(
                left,
                set.resident_bytes() as i64,
                "{label}: the set holds what it says once its screens are freed"
            );
        }
    }
}

#[test]
fn legacy_pbw_generation_fits_the_screen_and_kernel_charges() {
    if !alone("legacy_pbw_generation_fits_the_screen_and_kernel_charges") {
        return;
    }
    let aperture = EvlaApertureModel::new(aw_request(256).surface);
    let cell = 15.0_f64.to_radians() / 3600.;
    let model_charge = 128 * 256 * 256;
    let screen_charge = LegacyEpConvolution::SCREEN_WORKSPACE_BYTES + model_charge;
    let (screen_peak, screens, plan) =
        measure(|| LegacyEpWPlanePlan::new(&aperture, 256, [-cell, cell], 1.4e9, 1.3, 4).unwrap());
    assert!(screen_peak <= screen_charge, "screens held {screen_peak}");
    let kernel_charge = plan.retained_kernel_bytes();
    let (output_peak, output, kernels) = measure(|| plan.build().unwrap());
    assert!(screens as u64 + output_peak <= screen_charge + kernel_charge);
    assert!(screens + output <= (model_charge + kernel_charge) as i64);
    assert_eq!(kernels.kernels.len(), 4);
}

#[test]
fn mosaic_stages_hold_at_most_what_they_state() {
    if !alone("mosaic_stages_hold_at_most_what_they_state") {
        return;
    }
    let routing = routing();
    let geometry = geometry(64, 2.0e-5, GridPadding::None);
    let tclean: [PrimaryBeam; 2] = [
        AiryDish::casa_alma(12.0, &geometry).into(),
        AiryDish::casa_alma(7.0, &geometry).into(),
    ];
    let simulator: [PrimaryBeam; 2] = [
        AiryDish::casa_alma_simulator(12.0).into(),
        AiryDish::casa_alma_simulator(7.0).into(),
    ];
    // CASA's common EVLA beam holds no table.
    let evla = [PrimaryBeam::Evla];
    let window = |spectral_window, selected: Vec<f64>, top: f64| MosaicWindow {
        spectral_window,
        window_frequencies_hz: vec![top - 2.0e9, top],
        channel_width_hz: 1.0e6,
        selected_frequencies_hz: selected,
        buffer_band: None,
    };
    let eight = (0..8)
        .map(|channel| 98.0e9 + 0.25e9 * f64::from(channel))
        .collect::<Vec<_>>();
    let windows = [window(0, vec![1.0e11], 1.0e11), window(1, eight, 101.0e9)];
    // The EVLA at S band, whose 15′ beam fills the screen.
    let s_band = [window(0, vec![2.9e9, 3.0e9, 3.1e9], 3.1e9)];
    let cases = [
        (MosaicRules::Tclean, &tclean[..1], 1.0e11, &windows[..]),
        (MosaicRules::Tclean, &tclean[..], 1.0e11, &windows[..]),
        (MosaicRules::Simulator, &simulator[..], 1.0e11, &windows[..]),
        (MosaicRules::Tclean, &evla[..], 3.0e9, &s_band[..]),
        (
            MosaicRules::TcleanConjugateBeams,
            &tclean[..],
            1.0e11,
            &windows[..],
        ),
        (
            MosaicRules::TcleanConjugateBeams,
            &evla[..],
            3.0e9,
            &s_band[..],
        ),
    ];
    for (rules, dishes, frequency_hz, windows) in cases {
        let label = format!("{rules:?}, {} dish classes", dishes.len());
        let stated = MosaicPb::screens_bytes(rules, &geometry, frequency_hz, dishes, windows)
            .expect("screens bytes");
        let screens = || {
            MosaicPb::screens(rules, &geometry, &routing, frequency_hz, dishes, windows)
                .expect("screens")
        };
        // FFTW's plan for the screen joins the process's plan cache, which
        // keeps it; plan it before measuring.
        drop(screens());
        let (peak, left, screens) = measure(screens);
        assert!(
            peak <= stated,
            "{label}: screens held {peak}, stated {stated}"
        );
        assert_eq!(
            left,
            screens.bytes() as i64,
            "{label}: the screens hold what they say"
        );
        let kernels = screens.kernel_bytes();
        let screens_bytes = screens.bytes() as i64;
        let (peak, left, set) = measure(|| screens.finish().expect("cells"));
        assert!(
            peak <= kernels,
            "{label}: the cells held {peak} beside the screens, stated {kernels}"
        );
        assert_eq!(
            left + screens_bytes,
            set.resident_bytes() as i64,
            "{label}: the set holds what it says once its screens are freed"
        );
    }
}

/// A CPU gridding call that clips a mosaic sample's support to the grid
/// (`GridEdge::Clipped`) holds one block of the set's widest support beside
/// its accumulator, in either precision: what `CpuBackend::clip_bytes`
/// states, which the wave charges each CPU owner.
#[test]
fn clipped_spreads_hold_at_most_their_charge() {
    if !alone("clipped_spreads_hold_at_most_their_charge") {
        return;
    }
    let routing = routing();
    let geometry = geometry(64, 2.0e-5, GridPadding::None);
    let dishes = [PrimaryBeam::from(AiryDish::casa_alma(12.0, &geometry))];
    let window = MosaicWindow {
        spectral_window: 0,
        window_frequencies_hz: vec![0.98e11, 1.0e11],
        channel_width_hz: 1.0e6,
        selected_frequencies_hz: vec![1.0e11],
        buffer_band: None,
    };
    for precision in [GridPrecision::F32, GridPrecision::F64] {
        let set = MosaicPb::new(
            MosaicRules::Tclean,
            &geometry,
            &routing,
            1.0e11,
            &dishes,
            std::slice::from_ref(&window),
        )
        .expect("mosaic set");
        let stated = CpuBackend::clip_bytes(&set, precision);
        assert!(stated > 0, "a mosaic set clips");
        let operator = MeasurementOperator::new(
            geometry.clone(),
            Basis::Constant,
            routing.clone(),
            Box::new(set),
            precision,
        );
        let key = CfKey::new(0, 0);
        // A sample anchored on the grid's last column, whose support
        // overruns it.
        let cell = 1.0 / geometry.scale()[0];
        let mut block = SampleBuffer::new(2);
        block.push(
            Placement {
                u: 31.0 * cell,
                v: 0.0,
                w: 0.0,
                prediction_w_positive: false,
                phase: 0.0,
                plane: 0,
                spectral: 0.0,
                cf: key,
                gradient: [0.0, 0.0],
            },
            &[Complex32::new(1.0, 0.0); 2],
            &[1.0; 2],
        );
        let mut acc = operator.accumulator(PlaneRange::single(0), None, ModeSet::ALL);
        let mut backend = CpuBackend::new();
        let mut grid = |acc: &mut _| {
            backend.apply(
                &block.block(),
                operator.cf(),
                Work::Grid {
                    mode: Mode::Data,
                    acc,
                },
            )
        };
        // The first call grows what the accumulator and the backend keep
        // (an f32 grid's rounding-loss cells, a power per term); the law
        // measures a second.
        grid(&mut acc).expect("grid");
        let (peak, left, result) = measure(|| grid(&mut acc));
        result.expect("grid");
        assert!(
            peak <= stated,
            "{precision:?}: the clipped spread held {peak}, stated {stated}"
        );
        assert_eq!(left, 0, "{precision:?}: the call keeps nothing");
    }
}

#[test]
fn a_spheroidal_set_holds_what_it_states() {
    if !alone("a_spheroidal_set_holds_what_it_states") {
        return;
    }
    let routing = routing();
    for image in [64, 1000] {
        let geometry = geometry(
            image,
            1.0e-5,
            GridPadding::CasaComposite(PaddingFactor::TCLEAN),
        );
        let (peak, _, set) = measure(|| Spheroidal::new(&geometry, &routing));
        assert!(
            peak <= Spheroidal::bytes(&geometry),
            "{image} px: held {peak}, stated {}",
            Spheroidal::bytes(&geometry)
        );
        drop(set);
    }
}

/// A native AW request as the `aw_laws` make: one parallactic angle, two
/// frequencies, two w planes and two Mueller elements for an image of 20″
/// cells, oversampled four times, on a working grid of `size` cells.
fn aw_request(size: usize) -> NativeAwRequestInput {
    aw_request_with(size, 2, 2)
}

/// [`aw_request`] with `frequencies` SPWs 10 MHz apart from 1.4 GHz and
/// `w_planes` w planes: `frequencies × w_planes` groups of two cells.
fn aw_request_with(size: usize, frequencies: usize, w_planes: usize) -> NativeAwRequestInput {
    const CELL_RAD: f64 = 1.0e-4;
    const OVERSAMPLING: usize = 4;
    let surface = EvlaDishSurface::new(
        (0..=125)
            .map(|i| {
                let r = f64::from(i) / 10.0;
                [r, r * r / 36.0, r / 18.0]
            })
            .collect(),
    )
    .expect("surface");
    let max_w = 1.0 / (CELL_RAD * 4.0);
    let w_increment = f64::from(((w_planes - 1) * (w_planes - 1)) as f32) / max_w;
    let working = CELL_RAD * OVERSAMPLING as f64;
    let spacing_hz = if frequencies == 2 { 2.0e8 } else { 1.0e7 };
    NativeAwRequestInput {
        surface,
        antenna_diameter_m: 25.0,
        frequencies: (0..frequencies)
            .map(|window| {
                let frequency = 1.4e9 + window as f64 * spacing_hz;
                NativeAwFrequencyGroup {
                    spectral_window: window as u32,
                    channel_frequencies_hz: vec![frequency],
                    cf_frequency_hz: frequency,
                }
            })
            .collect(),
        w_values: if w_planes == 1 {
            vec![0.]
        } else {
            (0..w_planes)
                .map(|index| (index * index) as f64 / w_increment)
                .collect()
        },
        w_increment,
        pa_values: vec![0.31],
        mueller_elements: vec![0, 15],
        reference_frequency_hz: 1.5e9,
        grid: NativeAwGrid {
            size,
            sky_increment_rad: [-working, working],
            oversampling: OVERSAMPLING,
        },
        terms: NativeAwTerms {
            aperture: true,
            w_term: w_planes > 1,
            prolate_spheroidal: false,
            wideband: true,
            conjugate_beams: false,
        },
        maximum_cells: 2 * frequencies * w_planes,
    }
}

/// #738, #708: native generation holds at most what the run admits for it
/// ([`AwCatalog::generation_bytes`]), on two working grids, on one worker
/// and on four, each of which generates one aperture's cells.
#[test]
fn native_generation_holds_at_most_its_charge() {
    if !alone("native_generation_holds_at_most_its_charge") {
        return;
    }
    for (size, workers) in [(64, 1), (64, 4), (256, 1), (256, 4)] {
        let request = aw_request(size);
        let root = tempfile::tempdir().expect("cache directory");
        let (peak, _, generated) =
            measure(|| AwCatalog::generate_native(root.path(), &request, false, workers));
        generated.expect("generate");
        let charge = AwCatalog::generation_bytes(&request, workers);
        eprintln!("working grid {size}, {workers} workers: held {peak}, charged {charge}");
        assert!(
            peak <= charge,
            "working grid {size}, {workers} workers: generation held {peak}, charged {charge}"
        );
    }
}

/// #708: native generation with intra-cell FFT threading (`fft_threads > 1`),
/// including the memory-capped 1-worker multi-FFT-thread case, holds at most
/// [`AwCatalog::generation_bytes_with_fft_threads`], which accounts for each
/// worker's owned threaded FFTW plan pair outside the process cache.
#[test]
fn threaded_fft_native_generation_holds_at_most_its_charge() {
    if !alone("threaded_fft_native_generation_holds_at_most_its_charge") {
        return;
    }
    for (size, workers, fft_threads) in [(64, 1, 4), (256, 1, 4), (256, 2, 2)] {
        let request = aw_request(size);
        let root = tempfile::tempdir().expect("cache directory");
        let (peak, _, generated) = measure(|| {
            AwCatalog::generate_native_with_fft_threads(
                root.path(),
                &request,
                false,
                workers,
                fft_threads,
            )
        });
        generated.expect("generate");
        let charge = AwCatalog::generation_bytes_with_fft_threads(&request, workers, fft_threads);
        let single_thread_charge = AwCatalog::generation_bytes(&request, workers);
        eprintln!(
            "working grid {size}, {workers} workers × {fft_threads} FFT threads: held {peak}, charged {charge} (single-thread {single_thread_charge})"
        );
        assert!(
            charge > single_thread_charge,
            "owned threaded FFTW plans must be charged above single-thread cache charge"
        );
        assert!(
            peak <= charge,
            "working grid {size}, {workers} workers × {fft_threads} FFT threads: generation held {peak}, charged {charge}"
        );
    }
}

#[test]
fn legacy_aw_generation_holds_at_most_its_charge() {
    if !alone("legacy_aw_generation_holds_at_most_its_charge") {
        return;
    }
    let workers = 2;
    let spectral = casa_coordinates::SpectralCoordinate::new(
        casa_core::measures::frequency::FrequencyRef::TOPO,
        1.4e9,
        2.4e4,
        0.,
        1.42e9,
    );
    for w_planes in [1, 4] {
        let request = aw_request_with(256, 1, w_planes);
        let root = tempfile::tempdir().unwrap();
        let (peak, _, result) = measure(|| {
            AwCatalog::generate_legacy_vla(root.path(), &request, "test", &spectral, workers)
        });
        result.unwrap();
        let charge = AwCatalog::generation_bytes(&request, workers);
        eprintln!("legacy A/W with {w_planes} W planes: held {peak}, charged {charge}");
        assert!(peak <= charge);
    }
}

/// #747 review: generation's bookkeeping grows with the request, and is
/// charged. Requests of 16 frequencies and 512 or 2,048 w planes, 16,384
/// (the review's probe) and 65,536 cells, whose flat dish fails at its
/// first cell: on one worker and on four, from a cleared directory and as a
/// fill, which first checks the directory's state, generation holds at most
/// its charge.
#[test]
fn generation_of_a_large_request_holds_at_most_its_charge() {
    if !alone("generation_of_a_large_request_holds_at_most_its_charge") {
        return;
    }
    for w_planes in [512, 2048] {
        let mut request = aw_request_with(64, 16, w_planes);
        request.surface =
            EvlaDishSurface::new((0..=125).map(|i| [f64::from(i) / 10.0, 0.0, 0.0]).collect())
                .expect("a valid surface");
        for (only_missing, workers) in [(false, 1), (false, 4), (true, 1), (true, 4)] {
            let root = tempfile::tempdir().expect("cache directory");
            let (peak, _, generated) = measure(|| {
                AwCatalog::generate_native(root.path(), &request, only_missing, workers)
            });
            assert!(generated.is_err(), "a flat dish has no aperture");
            let charge = AwCatalog::generation_bytes(&request, workers);
            let case = format!("{w_planes} w planes, fill {only_missing}, {workers} workers");
            eprintln!("{case}: held {peak}, charged {charge}");
            assert!(
                peak <= charge,
                "{case}: generation held {peak}, charged {charge}"
            );
        }
    }
}

/// Catalogs of 4, 64 and 512 groups (the last two the #745 review's
/// probes), whose index and cache bookkeeping grow with the catalog.
#[test]
fn an_aw_catalog_holds_at_most_its_charge() {
    if !alone("an_aw_catalog_holds_at_most_its_charge") {
        return;
    }
    for (frequencies, w_planes) in [(2, 2), (2, 32), (16, 32)] {
        let root = tempfile::tempdir().expect("cache directory");
        AwCatalog::generate_native(
            root.path(),
            &aw_request_with(64, frequencies, w_planes),
            false,
            4,
        )
        .expect("generate");
        catalog_holds_at_most_its_charge(|bound| aw_open(root.path(), bound));
    }
}

/// Each rotated legacy block retains its own base's frequency and W planes.
#[test]
fn a_legacy_multi_pa_catalog_holds_at_most_its_charge() {
    if !alone("a_legacy_multi_pa_catalog_holds_at_most_its_charge") {
        return;
    }
    let root = tempfile::tempdir().expect("cache directory");
    let mut request = aw_request_with(64, 2, 2);
    request.pa_values = vec![0.45, -0.2];
    request.maximum_cells *= 2;
    let spectral = casa_coordinates::SpectralCoordinate::new(
        casa_core::measures::frequency::FrequencyRef::TOPO,
        1.4e9,
        2.4e4,
        0.,
        1.42e9,
    );
    AwCatalog::generate_legacy_vla(root.path(), &request, "test", &spectral, 2).expect("generate");
    let routing = PolarizationRouting::from_saved_planes(
        &[Correlation::RR, Correlation::LL],
        &[
            PolarizationCoordinate::CircularRr,
            PolarizationCoordinate::CircularLl,
        ],
    )
    .expect("routing");
    let indexing = AwIndexing {
        conjugate_beams: false,
        image_reference_hz: 1.5e9,
        pa_tolerance_rad: 0.2,
        feed_zero_angles_rad: None,
        rotation: Some(casa_imaging_operator::AwPaRotation {
            step_rad: 0.01,
            require_repeatable_schedule: false,
            samples: std::sync::Arc::new([
                (1., 0.45),
                (2., 0.5),
                (3., -0.2),
                (4., -0.14),
                (5., 0.5),
            ]),
        }),
    };
    let geometry = geometry(64, 1.0e-4, GridPadding::None);
    catalog_holds_at_most_its_charge(|bound| {
        let catalog =
            AwCatalog::open_legacy_casa(root.path(), indexing.clone(), &geometry, &routing, bound)
                .expect("legacy catalog");
        assert_eq!(catalog.groups(), (2 + 2) * 2 * 2);
        catalog
    });
}

/// Open the catalog generated into `root`, at most `bound` bytes of cells
/// resident.
fn aw_open(root: &std::path::Path, bound: usize) -> AwCatalog {
    let routing = PolarizationRouting::compile(
        &[Correlation::RR, Correlation::LL],
        &[PolarizationCoordinate::StokesI],
    )
    .expect("routing");
    let indexing = AwIndexing {
        conjugate_beams: false,
        image_reference_hz: 1.5e9,
        pa_tolerance_rad: 360.0_f32.to_radians(),
        feed_zero_angles_rad: None,
        rotation: None,
    };
    let geometry = geometry(64, 1.0e-4, GridPadding::None);
    AwCatalog::open_casa(root, indexing, &geometry, &routing, bound).expect("open")
}

/// Fetch group `group`'s imaging and weight cells through the gridding
/// hold, as a pass's modes do, and the next group's prediction cell through
/// the prediction hold: a CPU backend's two holds (#449, #773 review).
fn fetch(catalog: &AwCatalog, group: usize, holds: &mut [CellHold; 2]) {
    let key = CfKey::new(group as u16, ((group + 1) % catalog.groups()) as u16);
    let [gridding, prediction] = holds;
    assert!(catalog.taps(key, gridding).half_support()[0] > 0);
    assert!(catalog.weight_taps(key, gridding).is_some());
    assert!(catalog.prediction_taps(key, prediction).half_support()[0] > 0);
}

/// Open the catalog and fetch every group through one worker's
/// holds, with a bound below one group and one above every group.
fn catalog_holds_at_most_its_charge(open: impl Fn(usize) -> AwCatalog) {
    let open_and_fetch = |bound: usize| {
        let catalog = open(bound);
        let mut holds = [CellHold::new(), CellHold::new()];
        for group in 0..catalog.groups() {
            fetch(&catalog, group, &mut holds);
        }
        catalog
    };
    // The cells are read through casa-tables, whose process-wide tile cache
    // keeps what it reads under its own charge; read them once first.
    drop(open_and_fetch(usize::MAX));
    // A bound below one group evicts at every fetch; a large one keeps
    // every group.
    for bound in [1, 64 << 20] {
        let (peak, _, catalog) = measure(|| open_and_fetch(bound));
        let charge = catalog.charge_bytes(1);
        eprintln!("bound {bound}: held {peak}, charged {charge}");
        assert!(
            peak <= charge,
            "bound {bound}: opening and fetching held {peak}, charged {charge}"
        );
    }
}

/// #744: workers that load different groups at once, outside the cache
/// lock, each keeping the cells it fetched last after a cache below one
/// group has evicted them (a gridding group's and a prediction group's,
/// #449), hold at most the charge for that many holders.
#[test]
fn concurrent_holders_hold_at_most_their_charge() {
    const WORKERS: usize = 4;
    const ROUNDS: usize = 64;
    if !alone("concurrent_holders_hold_at_most_their_charge") {
        return;
    }
    let root = tempfile::tempdir().expect("cache directory");
    AwCatalog::generate_native(root.path(), &aw_request(64), false, 4).expect("generate");
    // Warm the process-wide tile cache, as above.
    let warm = aw_open(root.path(), usize::MAX);
    for group in 0..warm.groups() {
        fetch(&warm, group, &mut [CellHold::new(), CellHold::new()]);
    }
    drop(warm);
    let (peak, _, (loads, charge)) = measure(|| {
        let catalog = aw_open(root.path(), 1);
        let groups = catalog.groups();
        assert!(groups >= WORKERS, "every worker loads its own group");
        // Every round, each worker grids through a group no other worker
        // grids through, and predicts through the next, as a CPU residual
        // does.
        let round = std::sync::Barrier::new(WORKERS);
        std::thread::scope(|scope| {
            for worker in 0..WORKERS {
                let (catalog, round) = (&catalog, &round);
                scope.spawn(move || {
                    let mut holds = [CellHold::new(), CellHold::new()];
                    for step in 0..ROUNDS {
                        round.wait();
                        fetch(catalog, (worker + step) % groups, &mut holds);
                    }
                });
            }
        });
        (catalog.loads(), catalog.charge_bytes(WORKERS))
    });
    eprintln!("{WORKERS} workers, {loads} loads: held {peak}, charged {charge}");
    assert!(
        loads > ROUNDS as u64,
        "the workers loaded groups beside each other"
    );
    assert!(
        peak <= charge,
        "{WORKERS} workers held {peak}, charged {charge}"
    );
}

#[test]
fn awp2_stages_hold_at_most_what_they_state() {
    if !alone("awp2_stages_hold_at_most_what_they_state") {
        return;
    }
    for (side, cell_arcsec, single_field, frequencies, w_planes) in [
        (100, 8.0_f64, true, &[1.0e9, 1.5e9][..], &[0.0][..]),
        (512, 10.0_f64, false, &[1.5e9][..], &[0.0][..]),
        (
            1200,
            1.6_f64,
            false,
            &[1.2e9, 1.3e9, 1.4e9, 1.5e9, 1.6e9][..],
            &[0.0, 2_152.12, 8_608.48, 19_369.08, 34_433.92, 53_803.0][..],
        ),
    ] {
        let geometry = geometry(side, cell_arcsec.to_radians() / 3600.0, GridPadding::None);
        check_awp2_stages(&geometry, single_field, frequencies, w_planes, &[]);
    }
}

#[test]
fn awp2_squint_groups_hold_at_most_what_they_state() {
    if !alone("awp2_squint_groups_hold_at_most_what_they_state") {
        return;
    }
    let geometry = geometry(1200, 1.6_f64.to_radians() / 3600.0, GridPadding::None);
    check_awp2_stages(
        &geometry,
        false,
        &[1.2e9, 1.5e9],
        &[0.0, 53_803.0],
        &[-3.0, -1.5, 0.0, 1.5, 3.0],
    );
}

fn check_awp2_stages(
    geometry: &GridGeometry,
    single_field: bool,
    frequencies: &[f64],
    w_planes: &[f64],
    pa_centres: &[f64],
) {
    let sampling = if pa_centres.is_empty() {
        casa_imaging_operator::Awp2Sampling::new(geometry, single_field)
    } else {
        casa_imaging_operator::Awp2Sampling::squinted(geometry)
    }
    .unwrap();
    let surface = EvlaDishSurface::new(
        (0..=1250)
            .map(|i| {
                let r = f64::from(i) / 100.0;
                [r, 0.028 * r * r, 0.056 * r]
            })
            .collect(),
    )
    .unwrap();
    let screens_bytes = sampling.screens_bytes(frequencies.len(), w_planes.len(), pa_centres.len());
    let (screen_peak, _, screens) = measure(|| {
        sampling
            .screens(frequencies, surface, single_field, w_planes, pa_centres)
            .unwrap()
    });
    assert!(
        screen_peak <= screens_bytes,
        "aperture scratch {screen_peak} exceeds {screens_bytes}"
    );
    let kernel_bytes = screens.kernel_bytes(geometry);
    let polarization = if pa_centres.is_empty() {
        routing()
    } else {
        PolarizationRouting::compile(
            &[Correlation::RR, Correlation::LL],
            &[
                PolarizationCoordinate::StokesI,
                PolarizationCoordinate::StokesV,
            ],
        )
        .unwrap()
    };
    let (peak, _, set) = measure(|| {
        screens.finish(
            geometry,
            &polarization,
            frequencies.into(),
            w_planes.into(),
            1.5e9,
            (pa_centres.into(), 0.0),
        )
    });
    assert!(
        peak <= kernel_bytes,
        "kernel construction {peak} exceeds {kernel_bytes}"
    );
    if !pa_centres.is_empty() {
        check_awp2_squint_routing(&set);
    } else if w_planes.len() > 1 {
        check_awp2_routing(&set);
    }
    // The screens were already live at the start of construction. Take
    // another baseline after dropping the set to measure its retained heap.
    let before_drop = LIVE.load(Ordering::Relaxed);
    let resident = set.resident_bytes();
    drop(set);
    let measured = before_drop - LIVE.load(Ordering::Relaxed);
    assert_eq!(
        measured, resident,
        "all resident AWP2 data and weight taps stay charged"
    );
    eprintln!(
        "AWP2 aperture {screen_peak}/{screens_bytes} B, kernel construction {peak}/{kernel_bytes} B, resident {resident} B"
    );
}

fn check_awp2_routing(set: &casa_imaging_operator::Awp2) {
    let row = RowContext {
        native_frequency_ratio: 1.0,
        original_uvw_m: None,
        time_s: 0.0,
        antennas: [0, 1],
        antenna_types: [0; 2],
        parallactic_angle_rad: [0.0; 2],
        field: 0,
        spectral_window: 0,
    };
    let lo = set.key(&row, 1.2e9, 5_800.0 * 1.2 / 1.5);
    let hi = set.key(&row, 1.6e9, -5_800.0 * 1.6 / 1.5);
    assert_eq!(
        (lo.group, hi.group),
        (2, 2),
        "W uses the row mean frequency"
    );
    assert_eq!((lo.cube, hi.cube), (0, 4), "A uses the sample frequency");
    let set_tap = |key: CfKey, psf: bool| {
        let mut hold = CellHold::new();
        let layout = if psf {
            set.psf_taps(key, &mut hold)
        } else {
            set.taps(key, &mut hold)
        };
        let TapLayout::Dense { data, .. } = layout else {
            panic!("AWP2 uses dense taps");
        };
        data.iter().map(|v| f64::from(v.im).abs()).sum::<f64>()
    };
    assert_eq!(
        set_tap(lo, true),
        set_tap(CfKey { group: 0, ..lo }, false),
        "PSF uses W=0 imaging taps"
    );
    assert_ne!(set_tap(lo, true), set_tap(lo, false));
}

fn check_awp2_squint_routing(set: &casa_imaging_operator::Awp2) {
    let row = RowContext {
        native_frequency_ratio: 1.0,
        original_uvw_m: None,
        time_s: 0.0,
        antennas: [0, 1],
        antenna_types: [0; 2],
        parallactic_angle_rad: [2.25; 2],
        field: 0,
        spectral_window: 0,
    };
    let key = set.key(&row, 1.2e9, 53_803.0);
    assert_eq!(key, CfKey::new(1, 6), "PA tie and half-turn prediction");
    let other_pa = set.key(
        &RowContext {
            parallactic_angle_rad: [0.0; 2],
            ..row
        },
        1.2e9,
        53_803.0,
    );
    assert_eq!(other_pa, CfKey::new(5, 0), "prediction wraps at -π");
    let mut hold = CellHold::new();
    let mut expected_hold = CellHold::new();
    fn data(layout: TapLayout<'_>) -> &[Complex32] {
        match layout {
            TapLayout::Dense { data, .. } => data,
            _ => panic!("AWP2 uses dense taps"),
        }
    }
    assert_eq!(
        data(set.prediction_taps(key, &mut hold)),
        data(set.taps(CfKey::new(7, 0), &mut expected_hold)),
        "prediction changes PA while retaining frequency and W",
    );
    assert_eq!(
        data(set.psf_taps(other_pa, &mut hold)),
        data(set.taps(CfKey::new(4, 0), &mut expected_hold)),
        "PSF uses W=0 at the same PA",
    );
    let zero = CfKey { group: 0, ..key };
    let other_zero = CfKey {
        group: 4,
        ..other_pa
    };
    assert!(set.adjoint_conjugates(zero, Mode::Data, false));
    assert!(!set.adjoint_conjugates(other_zero, Mode::Data, true));
    assert!(set.adjoint_conjugates(key, Mode::Data, true));
    assert!(!set.adjoint_conjugates(key, Mode::Data, false));
    assert!(set.adjoint_conjugates(key, Mode::Psf, false));
    assert!(!set.adjoint_conjugates(other_pa, Mode::Psf, true));
    assert!(!set.adjoint_conjugates(other_pa, Mode::Weight, true));
    assert!(set.prediction_conjugates(
        CfKey {
            group: 4,
            ..other_pa
        },
        false
    ));
    assert!(!set.prediction_conjugates(CfKey { group: 0, ..key }, true));

    let TapLayout::Dense {
        data,
        support,
        mueller_planes,
        ..
    } = set.taps(key, &mut hold)
    else {
        panic!("AWP2 uses dense taps");
    };
    assert_eq!(mueller_planes, 2);
    let span = usize::from(support[0]) * usize::from(support[1]);
    assert_ne!(
        &data[..span],
        &data[span..2 * span],
        "beam squint separates RR and LL"
    );
    for forward in [false, true] {
        for positive in [false, true] {
            assert_eq!(
                set.mueller().table(positive, forward),
                &[vec![Some(0), None], vec![None, Some(1)]],
            );
        }
    }
}
