// SPDX-License-Identifier: LGPL-3.0-or-later
//! A major-cycle pass holds no more than it is admitted: its wave's
//! [`WaveDemand::bytes`] and the source's blocks
//! ([`source_block_bytes`]), however wide the native spectrum is against the
//! output axis and however many chunks and owners place it.
//!
//! This binary's global allocator counts the live heap and keeps its peak
//! while a measured pass runs. Wide native spectra with few output planes
//! make the backends' per-block scratch large against the wave's grids:
//! Astra's probe on #712 held 40,136,661 bytes against 39,617,192 admitted
//! when the CPU backend's native prediction and residual batches went
//! uncharged. A block predictor, likewise, holds no more than
//! `BlockPredictor::bytes`, and on Metal, adding noise on the device as it
//! predicts, `BlockPredictor::noise_bytes` more. A global allocator applies
//! to this test binary alone, and each law runs alone in a process of its
//! own ([`alone`]).

#[allow(
    dead_code,
    reason = "the pass laws share the fixture; this law uses part of it"
)]
#[path = "pass_laws/fixture.rs"]
mod fixture;

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use casa_imaging_operator::{
    Basis, CfKey, GridBackend, GridPrecision, MeasurementOperator, Mode, ModeSet, Placement,
    PlaneRange, SampleBuffer, SpectralAxis, SpectralKernel, SpectralResampler, WeightingGeneration,
    Work,
};
use casa_imaging_runtime::pass::{
    BackendChoice, BlockPredictor, BoundedSource, CHUNK_PLACEMENTS, Cancel, DeviceNoise,
    MetalNoiseRow, MetalNoiseTerm, ModelPreparation, Partition, PassDomain, PassError,
    PredictionDomain, Residency, WaveDemand, WorkerTeam, row_work_pass_bytes, run_row_work_pass,
    source_block_bytes,
};
use num_complex::Complex32;

use fixture::{
    Rows, Run, TestKernels, operator_of, operator_with, planes, prediction_block,
    prediction_rows_at, prediction_shape, sparse_model, try_run_on, window_of_for,
};

#[path = "pass_memory_cases/metal_svd22.rs"]
mod metal_svd22;

#[global_allocator]
static HEAP: CountingHeap = CountingHeap;

/// The system allocator, counting live bytes and their peak while measuring.
struct CountingHeap;

static LIVE: AtomicU64 = AtomicU64::new(0);
static PEAK: AtomicU64 = AtomicU64::new(0);
static PEAK_DEVICE: AtomicU64 = AtomicU64::new(0);
static PEAK_COMBINED: AtomicU64 = AtomicU64::new(0);
static MEASURING: AtomicBool = AtomicBool::new(false);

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
        PEAK.fetch_max(live, Ordering::Relaxed);
        let dev = casa_imaging_metal::device_bytes();
        PEAK_DEVICE.fetch_max(dev, Ordering::Relaxed);
        PEAK_COMBINED.fetch_max(live.saturating_add(dev), Ordering::Relaxed);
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

/// Native channels 10 kHz apart from 1 GHz.
fn natives(count: usize) -> Vec<f64> {
    (0..count)
        .map(|channel| 1.0e9 + channel as f64 * 1.0e4)
        .collect()
}

/// The row-work pass holds at most its charge and the source's blocks over
/// region domains of increasing, unequal heights (#742 review, Astra): a
/// 1024² main field then a 1536² one, 1,250 and 1,920 padded rows, on one,
/// two and four workers, each on a team just built. Chunk histograms that
/// grew per domain held 2,500 rows each, 75,443 bytes over the charge on
/// four workers; a team's first parallel call held 7 KB more until the
/// team made it while being built ([`WorkerTeam::new`]). Each case runs
/// without and with weight images, whose groups each chunk counts (#792).
#[test]
fn the_row_work_pass_holds_at_most_its_admission_over_unequal_domains() {
    if !alone("the_row_work_pass_holds_at_most_its_admission_over_unequal_domains") {
        return;
    }
    let resampler = SpectralResampler::direct(Basis::Constant).expect("direct");
    let main = operator_of(1024, GridPrecision::F64, Basis::Constant);
    let taller = operator_of(1536, GridPrecision::F64, Basis::Constant);
    // The same with weight images, whose groups each chunk counts (#792).
    let weighted = |image| {
        operator_with(
            image,
            GridPrecision::F64,
            Basis::Constant,
            |geometry, polarization| Box::new(TestKernels::new(geometry, polarization, true, None)),
        )
    };
    let weighted_main = weighted(1024);
    let weighted_taller = weighted(1536);
    assert!(taller.geometry().grid_shape()[1] > main.geometry().grid_shape()[1]);
    assert!(taller.geometry().grid_shape()[1] < 2 * main.geometry().grid_shape()[1]);
    let weighting = WeightingGeneration::Natural { taper: None };
    for (workers, weight) in [1, 2, 4].into_iter().flat_map(|w| [(w, false), (w, true)]) {
        let operators = if weight {
            [&weighted_main, &weighted_taller]
        } else {
            [&main, &taller]
        };
        let domains = operators.map(|operator| PassDomain {
            operator,
            resampler: &resampler,
            partition: Partition::regions(operator, workers.max(2)),
        });
        let mut rows = Rows::random(37, 83, main.geometry());
        rows.add_domain(0.2, 89);
        let team = WorkerTeam::new(workers).expect("team");
        let admitted = row_work_pass_bytes(&domains, workers, weight)
            + source_block_bytes(rows.maximum_block());
        let cancel = Cancel::new();
        let baseline = LIVE.load(Ordering::Relaxed);
        PEAK.store(baseline, Ordering::Relaxed);
        MEASURING.store(true, Ordering::Relaxed);
        let result = run_row_work_pass(
            &domains,
            &weighting,
            &mut rows,
            &team,
            &cancel,
            ModeSet {
                data: true,
                psf: true,
                weight,
            },
            BackendChoice::Cpu,
        );
        MEASURING.store(false, Ordering::Relaxed);
        let work = result.expect("row-work pass").rows;
        assert!(work.iter().all(Option::is_some), "both domains are split");
        let held = PEAK.load(Ordering::Relaxed) - baseline;
        assert!(
            held <= admitted,
            "{workers} workers, weight image {weight}: the row-work pass held {held} bytes \
             against {admitted} admitted"
        );
    }
}

/// #991: count actual allocations of the lazy CPU correction, independently
/// of its Vec length. Inputs, grids and backend scratch exist before each
/// measured operation. The surrounding clean window releases its fixtures.
#[test]
fn cpu_f32_corrections_allocate_once_for_spread_and_host_merge() {
    use casa_imaging_operator::{CpuBackend, GridAccumulator};
    if !alone("cpu_f32_corrections_allocate_once_for_spread_and_host_merge") {
        return;
    }
    let operator = operator_of(32, GridPrecision::F32, Basis::Constant);
    let layout = operator.accumulator_layout(PlaneRange::single(0), None, ModeSet::DATA);
    let expected = GridAccumulator::cpu_correction_bytes(layout.cells() as u64, GridPrecision::F32);
    let mut input = SampleBuffer::with_capacity(2, 1);
    input.push(
        Placement {
            u: 0.0,
            v: 0.0,
            w: 0.0,
            phase: 0.0,
            plane: 0,
            spectral: 0.0,
            cf: CfKey::default(),
            gradient: [0.0; 2],
            prediction_w_positive: false,
        },
        &[Complex32::new(0.3, -0.2); 2],
        &[1.0; 2],
    );
    let mut backend = CpuBackend::new();
    let apply = |backend: &mut CpuBackend, acc: &mut GridAccumulator| {
        backend
            .apply(
                &input.block(),
                operator.cf(),
                Work::Grid {
                    mode: Mode::Data,
                    acc,
                },
            )
            .expect("spread");
    };
    let mut warm = GridAccumulator::new(layout.clone(), GridPrecision::F64);
    apply(&mut backend, &mut warm);
    let (_, (first, reuse)) = held_in_a_clean_window("CPU correction spread", || {
        let mut acc = GridAccumulator::new(layout.clone(), GridPrecision::F32);
        let first = counted_operation(|| apply(&mut backend, &mut acc));
        let reuse = counted_operation(|| {
            acc.reset();
            apply(&mut backend, &mut acc);
            apply(&mut backend, &mut acc);
        });
        drop(acc);
        (first, reuse)
    });
    assert_eq!(
        first,
        (expected, expected),
        "only one correction allocation"
    );
    assert_eq!(
        reuse,
        (0, 0),
        "reset and repeated apply retain the allocation"
    );

    let mut source = GridAccumulator::new(layout.clone(), GridPrecision::F32);
    apply(&mut backend, &mut source);
    let (_, (first, reuse, invalid)) = held_in_a_clean_window("CPU correction host merge", || {
        let mut target = GridAccumulator::new(layout.clone(), GridPrecision::F32);
        let invalid = counted_operation(|| {
            assert!(target.merge_from(&warm).is_err(), "precision mismatch");
        });
        let first = counted_operation(|| target.merge_from(&source).expect("merge"));
        let reuse = counted_operation(|| {
            target.reset();
            target.merge_from(&source).expect("merge after reset");
            target.merge_from(&source).expect("merge again");
        });
        drop(target);
        (first, reuse, invalid)
    });
    assert_eq!(
        first,
        (expected, expected),
        "host merge allocates one correction"
    );
    assert_eq!(
        reuse,
        (0, 0),
        "reset and repeated merge retain the allocation"
    );
    assert_eq!(invalid, (0, 0), "invalid merge allocates nothing");
}

/// Isolate an operation's peak and retained heap inside a clean window.
/// Resetting the peak keeps the already-live fixture in the outer window's
/// baseline; the inner result excludes that fixture's earlier allocation.
fn counted_operation(run: impl FnOnce()) -> (u64, u64) {
    let baseline = LIVE.load(Ordering::Relaxed);
    PEAK.store(baseline, Ordering::Relaxed);
    run();
    (
        PEAK.load(Ordering::Relaxed) - baseline,
        LIVE.load(Ordering::Relaxed) - baseline,
    )
}

#[test]
fn a_pass_with_a_model_holds_at_most_its_admission_over_wide_native_spectra() {
    const IMAGE: usize = 16;
    const NATIVES: usize = 4096;
    if !alone("a_pass_with_a_model_holds_at_most_its_admission_over_wide_native_spectra") {
        return;
    }
    // Two linear output channels, each 2,048 natives wide.
    let resampler = SpectralResampler::channel_local(
        SpectralAxis::new(1.0e9 + 1023.5e4, 2048.0e4, 2).expect("axis"),
        SpectralKernel::Linear,
    );
    assert!(resampler.forms_native_residuals());
    let operator = operator_of(IMAGE, GridPrecision::F64, resampler.basis());
    let model = sparse_model(IMAGE, 2, 7);
    let prepare = |_: usize, planes: PlaneRange| -> Result<_, PassError> {
        Ok(window_of_for(&operator, &model, planes, BackendChoice::Cpu))
    };
    for workers in [1, 2, 3] {
        let mut rows = Rows::at(74, 5, operator.geometry(), natives(NATIVES));
        let domains = [planes(&operator, &resampler, workers)];
        let demand = WaveDemand {
            domains: &domains,
            modes: ModeSet::DATA,
            with_model: true,
            native_spacing_hz: 1.0e4,
            workers,
            backend: BackendChoice::Cpu,
            block: rows.maximum_block(),
            chunk_placements: CHUNK_PLACEMENTS,
            chunk_sets: 1,
            writes_predictions: false,
            stitched_bytes_per_channel: 0,
        };
        let admitted = demand.bytes(demand.planes()) + source_block_bytes(rows.maximum_block());
        let run = Run {
            residency: Residency::All,
            workers,
            model: Some(&prepare),
            modes: ModeSet::DATA,
            native_spacing_hz: 1.0e4,
            ..Run::initial()
        };
        let team = WorkerTeam::new(workers).expect("team");
        let baseline = LIVE.load(Ordering::Relaxed);
        PEAK.store(baseline, Ordering::Relaxed);
        MEASURING.store(true, Ordering::Relaxed);
        let result = try_run_on(&domains, &mut rows, &run, &team);
        MEASURING.store(false, Ordering::Relaxed);
        let (images, summary) = result.expect("pass");
        assert!(summary.samples > 0 && !images.is_empty());
        let held = PEAK.load(Ordering::Relaxed) - baseline;
        assert!(
            held <= admitted,
            "{workers} workers: the pass held {held} bytes against {admitted} admitted"
        );
    }
}

/// A block predictor holds at most its charge ([`BlockPredictor::bytes`])
/// from its construction through its last block: on one to three workers,
/// over one and two domains, autocorrelations predicted, blocks full and
/// partial, of rows 512 natives wide mapped directly, where a chunk of
/// unflagged rows fills its backends' batches, and onto a linear cube of
/// two output channels. On the CPU that is its heap; on Metal its heap and
/// its device buffers together (`casa_imaging_metal::device_bytes`), the
/// models' device copies, which are the caller's, made beforehand. Each
/// case is measured over a window that frees what it allocates
/// ([`held_in_a_clean_window`]), and each case's team lives until the law
/// ends: rayon does not join a dropped pool's threads, which exit in their
/// own time, freeing and allocating inside a later case's window.
#[test]
fn the_block_predictor_holds_at_most_its_bytes() {
    const IMAGE: usize = 16;
    const NATIVES: usize = 512;
    if !alone("the_block_predictor_holds_at_most_its_bytes") {
        return;
    }
    let linear = SpectralResampler::channel_local(
        SpectralAxis::new(1.0e9 + 127.5e4, 256.0e4, 2).expect("axis"),
        SpectralKernel::Linear,
    );
    let direct = SpectralResampler::direct(Basis::Constant).expect("direct");
    let mut backends = vec![BackendChoice::Cpu];
    if casa_imaging_metal::available() {
        backends.push(BackendChoice::Metal);
    } else {
        eprintln!("skipped on Metal: no Metal device");
    }
    let mut teams = Vec::new();
    for resampler in [direct, linear].map(SpectralResampler::predicting_autocorrelations) {
        let planes = resampler.basis().planes();
        let operators = [1, 2].map(|_| operator_of(IMAGE, GridPrecision::F32, resampler.basis()));
        for &backend in &backends {
            let models = [3, 5].map(|seed| {
                window_of_for(
                    &operators[0],
                    &sparse_model(IMAGE, planes as usize, seed),
                    PlaneRange::new(0, planes),
                    backend,
                )
            });
            for (workers, domains) in [1, 2, 3]
                .into_iter()
                .flat_map(|workers| [(workers, 1), (workers, 2)])
            {
                let domains = (0..domains)
                    .map(|index| PredictionDomain {
                        operator: &operators[index],
                        resampler: &resampler,
                        model: (&models[index]).into(),
                    })
                    .collect::<Vec<_>>();
                teams.push(WorkerTeam::new(workers).expect("team"));
                let team = teams.last().expect("this case's team");
                predictor_holds_at_most_its_bytes(&domains, backend, team, NATIVES);
            }
        }
    }
}

/// [`the_block_predictor_holds_at_most_its_bytes`] for one case on `team`:
/// 100 rows of `channels` channels in blocks of 37. On Metal the predictor
/// also adds three terms of noise on the device as it predicts (#855), and
/// holds at most [`BlockPredictor::noise_bytes`] more.
fn predictor_holds_at_most_its_bytes(
    domains: &[PredictionDomain<'_>],
    backend: BackendChoice,
    team: &WorkerTeam,
    channels: usize,
) {
    const BLOCK_ROWS: usize = 37;
    let workers = team.workers();
    let label = format!(
        "{backend:?}, {:?}, {workers} workers, {} domains",
        domains[0].resampler.basis(),
        domains.len()
    );
    let rows = prediction_rows_at(
        100,
        41,
        domains[0].operator,
        domains.len(),
        natives(channels),
    );
    let shape = prediction_shape(&rows, BLOCK_ROWS);
    let blocks = (0..rows.rows.len())
        .step_by(BLOCK_ROWS)
        .map(|start| prediction_block(&rows, start..(start + BLOCK_ROWS).min(rows.rows.len())))
        .collect::<Vec<_>>();
    let cells = channels * 2;
    let mut out = vec![Complex32::default(); BLOCK_ROWS * cells];
    let noise_rows = (0..rows.rows.len())
        .map(|row| MetalNoiseRow {
            row: [row as u32, 0],
            autocorrelation: u32::from(row % 5 == 0),
        })
        .collect::<Vec<_>>();
    let terms = [0, 1, 2].map(|ordinal| MetalNoiseTerm {
        key: [41, 0x0100_0000 | ordinal],
        sigma: 0.1,
    });
    let predict = |predictor: &mut BlockPredictor<'_>, index: usize, out: &mut [Complex32]| {
        let block = &blocks[index];
        let out = &mut out[..block.len() * cells];
        match backend {
            BackendChoice::Cpu => predictor.predict_into(block, team, out),
            BackendChoice::Metal => {
                let start = index * BLOCK_ROWS;
                let noise = DeviceNoise {
                    rows: &noise_rows[start..start + block.len()],
                    terms: &terms,
                };
                predictor.predict_into_with_noise(block, team, out, noise)
            }
        }
    };
    // What the caller and the team hold apart from the predictor is made
    // first: the models' device copies on Metal, and what the team's
    // threads allocate when they first park ([`held_in_a_clean_window`]).
    // A whole prediction on the team and a 50 ms pause let most threads
    // park first, so a case rarely needs a second window.
    {
        let mut warm = BlockPredictor::new(domains, backend, shape, workers, false).expect("warm");
        for index in 0..blocks.len() {
            predict(&mut warm, index, &mut out).expect("warm prediction");
        }
    }
    std::thread::sleep(std::time::Duration::from_millis(50));
    let admitted = BlockPredictor::bytes(domains, backend, shape, workers)
        + BlockPredictor::noise_bytes(backend, shape, terms.len());
    let (heap_held, device_held) = held_in_a_clean_window(&label, || {
        let device = casa_imaging_metal::device_bytes();
        let mut predictor =
            BlockPredictor::new(domains, backend, shape, workers, false).expect("predictor");
        for index in 0..blocks.len() {
            predict(&mut predictor, index, &mut out).expect("prediction");
        }
        let device_held = casa_imaging_metal::device_bytes().saturating_sub(device);
        drop(predictor);
        device_held
    });
    let held = heap_held + device_held;
    assert!(
        out.iter().any(|value| *value != Complex32::default()),
        "{label}: the predictor predicts"
    );
    assert!(
        held <= admitted,
        "{label}: the predictor held {held} bytes ({device_held} on the device) against \
         {admitted} admitted"
    );
}

/// Windows [`held_in_a_clean_window`] measures before it fails the law:
/// under the load below, no case of 2,400 needed more than four.
const WINDOWS: usize = 8;

/// The peak live bytes over the baseline while `run` runs, with what `run`
/// returns, in the first of at most [`WINDOWS`] windows that ends where it
/// began.
///
/// `run` frees what it allocates, so a window that ends anywhere else also
/// counted another owner's allocation or free. A team's thread boxes its
/// sleep condition variable the first time it blocks: rayon-core's
/// `Sleep::sleep` waits on a `std` `Condvar`, which on macOS boxes its
/// 48-byte `pthread_cond_t` at first use. The thread blocks only once it
/// has yielded some thirty times without work, and under load that can fall
/// inside a window, which then holds and keeps the box: measured in one
/// window, 31 of 100 runs of this law, four at a time beside twelve busy
/// loops on the 8-core Mac mini, held 48 to 144 bytes over. Each thread
/// boxes it once, so such a window is measured again; a `run` that keeps
/// bytes in every window fails.
fn held_in_a_clean_window<T>(label: &str, mut run: impl FnMut() -> T) -> (u64, T) {
    let mut kept = Vec::with_capacity(WINDOWS);
    loop {
        let baseline = LIVE.load(Ordering::Relaxed);
        PEAK.store(baseline, Ordering::Relaxed);
        MEASURING.store(true, Ordering::Relaxed);
        let result = run();
        MEASURING.store(false, Ordering::Relaxed);
        let held = PEAK.load(Ordering::Relaxed) - baseline;
        let end = LIVE.load(Ordering::Relaxed);
        if end == baseline {
            if !kept.is_empty() {
                eprintln!("{label}: measured again after windows that kept {kept:?} bytes");
            }
            return (held, result);
        }
        kept.push(i128::from(end) - i128::from(baseline));
        assert!(
            kept.len() < WINDOWS,
            "{label}: none of {WINDOWS} windows ended where it began; they kept {kept:?} bytes"
        );
    }
}

/// The native spread backend's actual host allocations and live device
/// buffers fit its charged ring/kernel storage. Enough samples fill the ring.
#[test]
fn a_metal_spread_backend_holds_at_most_its_charged_scratch() {
    if !alone("a_metal_spread_backend_holds_at_most_its_charged_scratch") {
        return;
    }
    if !casa_imaging_metal::available() {
        eprintln!("skipped: no Metal device");
        return;
    }
    let operator = operator_of(32, GridPrecision::F32, Basis::Constant);
    let npol = operator.polarization().correlations().len();
    let mut buffer = SampleBuffer::with_capacity(npol, 1 << 18);
    let placement = Placement {
        u: 0.0,
        v: 0.0,
        w: 0.0,
        phase: 0.0,
        plane: 0,
        spectral: 0.0,
        cf: CfKey::new(0, 0),
        gradient: [0.0; 2],
        prediction_w_positive: false,
    };
    for _ in 0..(1 << 18) {
        buffer.push(placement, &[Complex32::new(1.0, 0.0); 2], &[1.0; 2]);
    }
    let layout = operator.accumulator_layout(PlaneRange::single(0), None, ModeSet::DATA_PSF);
    let admitted_grid = layout.cells() as u64 * size_of::<Complex32>() as u64
        + casa_imaging_metal::accumulator_extra_bytes(layout.cells() as u64);
    let before_grid = casa_imaging_metal::device_bytes();
    let mut acc = casa_imaging_metal::MetalBackend::accumulator(layout).unwrap();
    assert_eq!(
        casa_imaging_metal::device_bytes() - before_grid,
        admitted_grid
    );
    let apply = |backend: &mut casa_imaging_metal::MetalBackend, acc: &mut _| {
        backend
            .apply(
                &buffer.block(),
                operator.cf(),
                Work::Grid {
                    mode: Mode::Psf,
                    acc,
                },
            )
            .unwrap();
        backend.complete().unwrap();
    };
    // Warm process-wide device/kernel state before measuring a fresh owner.
    {
        let mut backend = casa_imaging_metal::MetalBackend::new(operator.cf(), false).unwrap();
        apply(&mut backend, &mut acc);
    }
    let admitted = casa_imaging_metal::ring_bytes(npol)
        + casa_imaging_metal::kernel_bytes(operator.cf())
        + casa_imaging_metal::fold_state_bytes(acc.layout());
    let (heap, device) = held_in_a_clean_window("Metal spread scratch", || {
        acc.reset();
        let before = casa_imaging_metal::device_bytes();
        // The backend is released when the closure returns, after the
        // device bytes are read and inside the measured window.
        let mut backend = casa_imaging_metal::MetalBackend::new(operator.cf(), false).unwrap();
        apply(&mut backend, &mut acc);
        casa_imaging_metal::device_bytes().saturating_sub(before)
    });
    assert!(acc.sumwt().iter().any(|weight| *weight > 0.0));
    eprintln!("Metal spread scratch: heap={heap}, device={device}, admitted={admitted}");
    assert!(
        heap + device <= admitted,
        "held {} against {admitted}",
        heap + device
    );
}

/// #449: a region pass on the CPU whose owners pipeline over two sets of
/// chunks holds at most its admission at two sets
/// ([`WaveDemand::chunk_sets`]): the second set of chunks, the owners'
/// queues and the locks the placer and the owners share. With a model
/// subtracted, and with a weight image, whose owner's buffers every set
/// holds (#784 review, Astra 4).
#[test]
fn a_pipelined_pass_holds_at_most_its_admission_at_two_sets() {
    const IMAGE: usize = 32;
    if !alone("a_pipelined_pass_holds_at_most_its_admission_at_two_sets") {
        return;
    }
    let resampler = SpectralResampler::direct(Basis::Constant).expect("direct");
    let operator = operator_of(IMAGE, GridPrecision::F64, Basis::Constant);
    let weighted = operator_with(
        IMAGE,
        GridPrecision::F64,
        Basis::Constant,
        |geometry, polarization| Box::new(TestKernels::new(geometry, polarization, true, None)),
    );
    let model = sparse_model(IMAGE, 1, 11);
    let prepare = |_: usize, planes: PlaneRange| -> Result<_, PassError> {
        Ok(window_of_for(&operator, &model, planes, BackendChoice::Cpu))
    };
    let cases: [(
        &str,
        &MeasurementOperator,
        ModeSet,
        Option<&ModelPreparation<'_>>,
    ); 2] = [
        ("a model", &operator, ModeSet::DATA, Some(&prepare)),
        ("a weight image", &weighted, ModeSet::ALL, None),
    ];
    for ((name, operator, modes, model), workers) in cases
        .into_iter()
        .flat_map(|case| [2, 3].map(|workers| (case, workers)))
    {
        let mut rows = Rows::random(300, 17, operator.geometry());
        let domains = [PassDomain {
            operator,
            resampler: &resampler,
            partition: Partition::regions(operator, workers),
        }];
        let demand = WaveDemand {
            domains: &domains,
            modes,
            with_model: model.is_some(),
            native_spacing_hz: fixture::WIDTH_HZ,
            workers,
            backend: BackendChoice::Cpu,
            block: rows.maximum_block(),
            chunk_placements: 64,
            chunk_sets: 2,
            writes_predictions: false,
            stitched_bytes_per_channel: 0,
        };
        let admitted = demand.bytes(demand.planes()) + source_block_bytes(rows.maximum_block());
        let run = Run {
            workers,
            model,
            modes,
            chunk_placements: 64,
            chunk_sets: 2,
            ..Run::initial()
        };
        let team = WorkerTeam::new(workers).expect("team");
        let baseline = LIVE.load(Ordering::Relaxed);
        PEAK.store(baseline, Ordering::Relaxed);
        MEASURING.store(true, Ordering::Relaxed);
        let result = try_run_on(&domains, &mut rows, &run, &team);
        MEASURING.store(false, Ordering::Relaxed);
        let (images, summary) = result.expect("pass");
        assert!(summary.blocks > 1 && !images.is_empty());
        let held = PEAK.load(Ordering::Relaxed) - baseline;
        assert!(
            held <= admitted,
            "{name}, {workers} workers: the pass held {held} bytes against {admitted} admitted"
        );
    }
}

/// The density pass holds at most its charge, the grid it returns and its
/// chunks' buffers ([`density_pass_bytes`]), and the source's blocks, on
/// every grid CASA's `npixels` makes (#980): the image's own cells, an
/// `npixels`-square continuum grid smaller and larger than the image, and
/// superuniform's box, which adds cells to no buffer.
#[test]
fn the_density_pass_holds_at_most_its_charge_on_every_npixels_grid() {
    use casa_imaging_operator::{DensityCellRule, DensityGridShape};
    use casa_imaging_runtime::pass::{density_pass_bytes, run_density_pass};
    if !alone("the_density_pass_holds_at_most_its_charge_on_every_npixels_grid") {
        return;
    }
    let resampler = SpectralResampler::direct(Basis::Constant).expect("direct");
    let operator = operator_of(64, GridPrecision::F64, Basis::Constant);
    let shape = |side: usize, box_half_width: usize| DensityGridShape {
        width: side,
        height: side,
        planes: 1,
        padding: 0,
        box_half_width,
        increment_rad: [-1.0e-5, 1.0e-5],
        rule: DensityCellRule::Standard,
        fields: None,
    };
    // The teams live for the whole law: a team dropped between cases ends
    // its threads while the next case is measured, and on macOS a thread
    // ending allocates (a few to a few hundred bytes the pass never holds).
    let teams = [1, 3].map(|workers| WorkerTeam::new(workers).expect("team"));
    for ((side, box_half_width), team) in [(64, 0), (8, 0), (300, 0), (64, 3)]
        .into_iter()
        .flat_map(|case| teams.iter().map(move |team| (case, team)))
    {
        let workers = team.workers();
        let shape = shape(side, box_half_width);
        let mut rows = Rows::random(300, 23, operator.geometry());
        let admitted = density_pass_bytes(&resampler, &shape, rows.maximum_block(), workers)
            + source_block_bytes(rows.maximum_block());
        let baseline = LIVE.load(Ordering::Relaxed);
        PEAK.store(baseline, Ordering::Relaxed);
        MEASURING.store(true, Ordering::Relaxed);
        let result = run_density_pass(
            &operator,
            &resampler,
            shape,
            &mut rows,
            team,
            &Cancel::new(),
        );
        MEASURING.store(false, Ordering::Relaxed);
        let grid = result.expect("density pass");
        assert!(grid.cells().iter().any(|cell| *cell > 0.0), "{side}");
        let held = PEAK.load(Ordering::Relaxed) - baseline;
        assert!(
            held <= admitted,
            "{side}² cells, box {box_half_width}, {workers} workers: the density pass held \
             {held} bytes against {admitted} admitted"
        );
    }
}

/// `mosweight` on a cube (#818): the density pass holds at most its charge
/// with every field's padded density cube (`BriggsCubeWeightor`'s
/// `multiField`), three fields of a linear cube of eight channels padded by
/// two planes on each side, where the charge of one field's cube is
/// exceeded.
#[test]
fn the_density_pass_holds_at_most_its_charge_with_every_fields_cube() {
    if !alone("the_density_pass_holds_at_most_its_charge_with_every_fields_cube") {
        return;
    }
    const CHANNELS: u32 = 8;
    const PADDING: u32 = 2;
    let linear = SpectralAxis::new(1.0e9, 4.0e4, CHANNELS).expect("uniform axis");
    let tabular = SpectralAxis::tabular(
        &[
            1.0e9, 1.00004e9, 1.00007e9, 1.00009e9, 1.0001e9, 1.00011e9, 1.00012e9, 1.00013e9,
        ],
        4.0e4,
    )
    .expect("tabular axis");
    for axis in [linear, tabular] {
        density_pass_with_every_fields_cube(axis, PADDING);
    }
}

fn density_pass_with_every_fields_cube(axis: SpectralAxis, padding: u32) {
    use casa_imaging_operator::{DensityCellRule, DensityFieldKeys, DensityGridShape};
    use casa_imaging_runtime::pass::{density_pass_bytes, run_density_pass};
    let channels = axis.channels();
    let resampler = SpectralResampler::channel_local(axis, SpectralKernel::Linear);
    let operator = operator_of(64, GridPrecision::F64, resampler.basis());
    let shape = |fields| DensityGridShape {
        width: 64,
        height: 64,
        planes: (channels + 2 * padding) as usize,
        padding,
        box_half_width: 0,
        increment_rad: [-1.0e-5, 1.0e-5],
        rule: DensityCellRule::Cube,
        fields,
    };
    let per_field = shape(Some(
        // Far apart, as a sparse selection is: three fields' planes, whatever
        // lies between them (#1072). Every row here is field 0.
        DensityFieldKeys::new([0, 1000, 5000]).expect("three fields"),
    ));
    assert_eq!(per_field.bytes(), 3 * shape(None).bytes());
    let teams = [1, 3].map(|workers| WorkerTeam::new(workers).expect("team"));
    for team in &teams {
        let workers = team.workers();
        // Natives 10 kHz apart from 1 GHz span the padded axis and beyond.
        let mut rows = Rows::at(300, 29, operator.geometry(), natives(48));
        let block = rows.maximum_block();
        let admitted =
            density_pass_bytes(&resampler, &per_field, block, workers) + source_block_bytes(block);
        let one_field = density_pass_bytes(&resampler, &shape(None), block, workers)
            + source_block_bytes(block);
        let baseline = LIVE.load(Ordering::Relaxed);
        PEAK.store(baseline, Ordering::Relaxed);
        MEASURING.store(true, Ordering::Relaxed);
        let result = run_density_pass(
            &operator,
            &resampler,
            per_field.clone(),
            &mut rows,
            team,
            &Cancel::new(),
        );
        MEASURING.store(false, Ordering::Relaxed);
        let grid = result.expect("density pass");
        assert!(grid.cells().iter().any(|cell| *cell > 0.0));
        let held = PEAK.load(Ordering::Relaxed) - baseline;
        eprintln!("{workers} workers: full density heap {held} of {admitted} admitted bytes");
        assert!(
            held <= admitted && held > one_field,
            "{workers} workers: the density pass held {held} bytes against {admitted} \
             admitted, {one_field} for one field's cube"
        );
    }
}

/// #1085 counting law: a field-ordered per-channel cube density pass holds at
/// most `per_field_cube_weight_pass_bytes + source_block_bytes` (only ONE
/// field's `f64` cube at a time instead of all 5 fields'), retains at most
/// `store.retained_bytes()`, and major-cycle waves (resident and windowed) hold
/// at most `WaveDemand::bytes(planes) + store.wave_bytes + source_block_bytes`
/// while reproducing full-grid `run_density_pass` + `run_major_cycle` images.
#[test]
fn a_per_field_cube_weight_pass_holds_one_fields_cube_and_its_weight_store() {
    if !alone("a_per_field_cube_weight_pass_holds_one_fields_cube_and_its_weight_store") {
        return;
    }
    const CHANNELS: u32 = 8;
    const PADDING: u32 = 2;
    let linear = SpectralAxis::new(1.0e9, 4.0e4, CHANNELS).expect("uniform axis");
    let tabular = SpectralAxis::tabular(
        &[
            1.0e9, 1.00004e9, 1.00007e9, 1.00009e9, 1.0001e9, 1.00011e9, 1.00012e9, 1.00013e9,
        ],
        4.0e4,
    )
    .expect("tabular axis");
    for axis in [linear, tabular] {
        per_field_cube_weight_counting_law(axis, PADDING);
    }
}

fn join_major_cycle(
    pass: &casa_imaging_runtime::pass::MajorCyclePass<'_>,
    source: &mut dyn BoundedSource,
    team: &WorkerTeam,
) -> Result<casa_imaging_operator::NormalImages, PassError> {
    let mut joined: Option<casa_imaging_operator::NormalImages> = None;
    casa_imaging_runtime::pass::run_major_cycle(
        pass,
        source,
        team,
        &Cancel::new(),
        &mut |_, images| {
            match &mut joined {
                Some(acc) => {
                    assert_eq!(
                        images.first_plane,
                        acc.first_plane + acc.planes.len() as u32
                    );
                    acc.planes.extend(images.planes);
                }
                slot @ None => *slot = Some(images),
            }
            Ok(())
        },
        None,
    )?;
    Ok(joined.expect("cube images"))
}

fn per_field_cube_weight_counting_law(axis: SpectralAxis, padding: u32) {
    use casa_imaging_operator::{DensityCellRule, DensityFieldKeys, DensityGridShape};
    use casa_imaging_runtime::pass::{
        CubeDensityRule, CubeWeightBacking, CubeWeightStore, MajorCyclePass, density_pass_bytes,
        per_field_cube_weight_pass_bytes, run_density_pass, run_per_field_cube_weight_pass,
    };

    let channels = axis.channels();
    let resampler = SpectralResampler::channel_local(axis, SpectralKernel::Linear);
    let operator = operator_of(64, GridPrecision::F64, resampler.basis());
    let shape = |fields| DensityGridShape {
        width: 64,
        height: 64,
        planes: (channels + 2 * padding) as usize,
        padding,
        box_half_width: 0,
        increment_rad: [-1.0e-5, 1.0e-5],
        rule: DensityCellRule::Cube,
        fields,
    };
    let field_keys = [0, 10, 100, 1000, 5000];
    let fields = DensityFieldKeys::new(field_keys).expect("five fields");
    let full_shape = shape(Some(fields));
    let single_shape = shape(None);
    assert_eq!(full_shape.bytes(), 5 * single_shape.bytes());
    let spill_dir = tempfile::tempdir().expect("spill dir");
    let teams = [1, 3].map(|workers| WorkerTeam::new(workers).expect("team"));
    for team in &teams {
        let workers = team.workers();
        let mut rows = Rows::at(300, 29, operator.geometry(), natives(48));
        rows.with_fields(&field_keys);
        rows.reserve_history(64);
        let block = rows.maximum_block();
        let partition_count = rows.partition_count();
        let max_entries = 300 * block.channels();
        let full_density_bytes = density_pass_bytes(&resampler, &full_shape, block, workers);
        let domains = [planes(&operator, &resampler, workers)];

        let ref_grid = run_density_pass(
            &operator,
            &resampler,
            full_shape.clone(),
            &mut rows,
            team,
            &Cancel::new(),
        )
        .expect("ref density");
        let ref_weighting =
            WeightingGeneration::density(ref_grid, Some(0.5), None, None).expect("briggs");
        let ref_pass = MajorCyclePass {
            domains: &domains,
            weighting: &ref_weighting,
            modes: ModeSet::DATA_PSF,
            refill_scalar_sum_weight: false,
            model: None,
            residency: Residency::All,
            native_spacing_hz: 1.0e4,
            backend: BackendChoice::Cpu,
            metal_stage_timing: false,
            metal_svd: casa_imaging_runtime::pass::MetalSvdAdmission::GridAndModel,
            weights: None,
            cube_weights: None,
            chunk_placements: CHUNK_PLACEMENTS,
            chunk_sets: 1,
        };
        let ref_images = join_major_cycle(&ref_pass, &mut rows, team).expect("ref pass");

        let rule = CubeDensityRule::Briggs {
            robust: 0.5,
            bandwidth: None,
            taper: None,
        };
        for in_memory in [true, false] {
            let (admitted_pass, admitted_retained) = per_field_cube_weight_pass_bytes(
                &resampler,
                &full_shape,
                block,
                workers,
                in_memory,
                max_entries,
                partition_count,
            );
            let admitted = admitted_pass + source_block_bytes(block);
            let baseline = LIVE.load(Ordering::Relaxed);
            PEAK.store(baseline, Ordering::Relaxed);
            MEASURING.store(true, Ordering::Relaxed);
            let backing = if in_memory {
                CubeWeightBacking::InMemory
            } else {
                CubeWeightBacking::Spilled(spill_dir.path().to_path_buf())
            };
            let store: CubeWeightStore = run_per_field_cube_weight_pass(
                &operator,
                &resampler,
                full_shape.clone(),
                &rule,
                backing,
                max_entries,
                &mut rows,
                team,
                &Cancel::new(),
            )
            .expect("per-field cube weight pass");
            MEASURING.store(false, Ordering::Relaxed);
            let pass_held = PEAK.load(Ordering::Relaxed) - baseline;
            let retained = LIVE.load(Ordering::Relaxed).saturating_sub(baseline);
            eprintln!(
                "{workers}w in_memory={in_memory}: pass peak {pass_held} / {admitted} B \
                 (5-field grid {full_density_bytes} B), retained {retained} / {} B",
                store.retained_bytes()
            );
            assert!(
                pass_held <= admitted,
                "{workers}w in_memory={in_memory}: pass held {pass_held} > {admitted}"
            );
            assert!(
                pass_held < full_density_bytes,
                "{workers}w in_memory={in_memory}: pass held {pass_held} >= 5-field grid \
                 {full_density_bytes}"
            );
            assert_eq!(store.retained_bytes(), admitted_retained);
            assert!(
                retained <= store.retained_bytes(),
                "{workers}w in_memory={in_memory}: retained {retained} > {}",
                store.retained_bytes()
            );

            for residency in [Residency::All, Residency::Waves { planes_per_wave: 2 }] {
                verify_stored_cube_wave(
                    &domains,
                    &store,
                    residency,
                    &mut rows,
                    team,
                    &ref_images,
                    workers,
                    in_memory,
                );
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn verify_stored_cube_wave(
    domains: &[PassDomain<'_>],
    store: &casa_imaging_runtime::pass::CubeWeightStore,
    residency: Residency,
    rows: &mut Rows,
    team: &WorkerTeam,
    ref_images: &casa_imaging_operator::NormalImages,
    workers: usize,
    in_memory: bool,
) {
    let block = rows.maximum_block();
    let demand = WaveDemand {
        domains,
        modes: ModeSet::DATA_PSF,
        with_model: false,
        native_spacing_hz: 1.0e4,
        workers,
        backend: BackendChoice::Cpu,
        block,
        chunk_placements: CHUNK_PLACEMENTS,
        chunk_sets: 1,
        writes_predictions: false,
        stitched_bytes_per_channel: 0,
    };
    let planes_held = match residency {
        Residency::All => demand.planes(),
        Residency::Waves { planes_per_wave } => planes_per_wave,
    };
    let wave_admitted =
        demand.bytes(planes_held) + store.wave_bytes(block, workers) + source_block_bytes(block);
    let pass = casa_imaging_runtime::pass::MajorCyclePass {
        domains,
        weighting: &WeightingGeneration::StoredCube,
        modes: ModeSet::DATA_PSF,
        refill_scalar_sum_weight: false,
        model: None,
        residency,
        native_spacing_hz: 1.0e4,
        backend: BackendChoice::Cpu,
        metal_stage_timing: false,
        metal_svd: casa_imaging_runtime::pass::MetalSvdAdmission::GridAndModel,
        weights: None,
        cube_weights: Some(store),
        chunk_placements: CHUNK_PLACEMENTS,
        chunk_sets: 1,
    };
    let mut seen_planes = 0usize;
    let mut diffs = (0.0_f64, 0.0_f64, 0.0_f64, true);
    let wave_base = LIVE.load(Ordering::Relaxed);
    PEAK.store(wave_base, Ordering::Relaxed);
    MEASURING.store(true, Ordering::Relaxed);
    casa_imaging_runtime::pass::run_major_cycle(
        &pass,
        rows,
        team,
        &Cancel::new(),
        &mut |_, images| {
            verify_wave_slice(&images, ref_images, &mut diffs);
            seen_planes += images.planes.len();
            Ok(())
        },
        None,
    )
    .expect("stored pass");
    MEASURING.store(false, Ordering::Relaxed);
    let wave_held = PEAK.load(Ordering::Relaxed) - wave_base;
    let (max_sw_diff, max_data_diff, max_psf_diff, exact) = diffs;
    eprintln!(
        "{workers}w in_memory={in_memory} {residency:?}: wave peak {wave_held} / \
         {wave_admitted} B"
    );
    assert!(
        wave_held <= wave_admitted,
        "{workers}w in_memory={in_memory} {residency:?}: wave held {wave_held} > \
         {wave_admitted}"
    );
    assert_eq!(seen_planes, ref_images.planes.len());
    assert!(max_sw_diff <= 1.0e-12, "sumwt mismatch: {max_sw_diff}");
    if workers == 1 {
        assert!(
            exact,
            "single-worker stored cube pass must match bit-for-bit"
        );
    } else {
        assert!(max_data_diff <= 1.0e-10, "data diff: {max_data_diff}");
        assert!(max_psf_diff <= 1.0e-10, "psf diff: {max_psf_diff}");
    }
}

fn verify_wave_slice(
    images: &casa_imaging_operator::NormalImages,
    reference: &casa_imaging_operator::NormalImages,
    diffs: &mut (f64, f64, f64, bool),
) {
    for offset in 0..images.planes.len() {
        let plane = images.first_plane as usize + offset;
        diffs.0 = diffs
            .0
            .max((images.data_sumwt(offset, 0, 0) - reference.data_sumwt(plane, 0, 0)).abs());
        let got_data = images.data(offset, 0, 0);
        let ref_data = reference.data(plane, 0, 0);
        diffs.3 &= got_data
            .iter()
            .map(|v| v.to_bits())
            .eq(ref_data.iter().map(|v| v.to_bits()));
        for (&a, &b) in got_data.iter().zip(ref_data.iter()) {
            diffs.1 = diffs.1.max(f64::from(a - b).abs());
        }
        let got_psf = images.psf(offset, 0, 0);
        let ref_psf = reference.psf(plane, 0, 0);
        diffs.3 &= got_psf
            .iter()
            .map(|v| v.to_bits())
            .eq(ref_psf.iter().map(|v| v.to_bits()));
        for (&a, &b) in got_psf.iter().zip(ref_psf.iter()) {
            diffs.2 = diffs.2.max(f64::from(a - b).abs());
        }
    }
}

/// A writing pass with a model reuses native predictions (CPU) or
/// double-buffers direct Metal `savemodel` (`+prediction_bytes + block.bytes`)
/// within `WaveDemand::bytes + source_block_bytes`.
#[test]
fn a_writing_pass_with_model_holds_at_most_its_admission() {
    if !alone("a_writing_pass_with_model_holds_at_most_its_admission") {
        return;
    }
    let resampler = SpectralResampler::direct(Basis::Constant).expect("direct");
    let operator = operator_of(16, GridPrecision::F64, Basis::Constant);
    let model = sparse_model(16, 1, 19);
    let prepare =
        |_: usize, p: PlaneRange| Ok(window_of_for(&operator, &model, p, BackendChoice::Cpu));
    for workers in [1, 2] {
        let mut rows = Rows::at(120, 29, operator.geometry(), natives(256));
        let domains = [PassDomain {
            operator: &operator,
            resampler: &resampler,
            partition: Partition::regions(&operator, workers),
        }];
        let (admitted, held) = measure_writing_pass(
            &domains,
            &mut rows,
            &prepare,
            BackendChoice::Cpu,
            workers,
            1024,
        );
        assert!(held <= admitted, "{workers}w writing: {held} > {admitted}");
    }
}

/// Double-buffered direct Metal `savemodel` charges `+prediction_bytes(block)`
/// and `+block.bytes()` in `WaveDemand::owners` (not `source_block_bytes`).
#[test]
fn a_direct_metal_savemodel_pass_fits_double_buffered_admission() {
    if !alone("a_direct_metal_savemodel_pass_fits_double_buffered_admission")
        || !casa_imaging_metal::available()
    {
        return;
    }
    let resampler = SpectralResampler::direct(Basis::Constant).expect("direct");
    let operator = operator_of(32, GridPrecision::F32, Basis::Constant);
    let model = sparse_model(32, 1, 149);
    let prepare =
        |_: usize, p: PlaneRange| Ok(window_of_for(&operator, &model, p, BackendChoice::Metal));
    let mut rows = Rows::random(148, 151, operator.geometry());
    rows.rows.iter_mut().for_each(|r| r.flags.fill(false));
    let domains = [PassDomain {
        operator: &operator,
        resampler: &resampler,
        partition: Partition::regions(&operator, 1),
    }];
    let (admitted, held) = measure_writing_pass(
        &domains,
        &mut rows,
        &prepare,
        BackendChoice::Metal,
        2,
        CHUNK_PLACEMENTS,
    );
    assert!(
        held <= admitted,
        "direct Metal savemodel: {held} > {admitted}"
    );
}

fn measure_writing_pass(
    domains: &[PassDomain<'_>],
    rows: &mut Rows,
    prepare: &ModelPreparation<'_>,
    backend: BackendChoice,
    workers: usize,
    chunk_placements: usize,
) -> (u64, u64) {
    use casa_imaging_runtime::pass::{MajorCyclePass, VisibilitySink, run_major_cycle};
    let block = rows.maximum_block();
    let demand = WaveDemand {
        domains,
        modes: ModeSet::DATA,
        with_model: true,
        native_spacing_hz: 1.0e4,
        workers,
        backend,
        block,
        chunk_placements,
        chunk_sets: 1,
        writes_predictions: true,
        stitched_bytes_per_channel: 0,
    };
    let without = WaveDemand {
        writes_predictions: false,
        ..demand
    };
    let extra = if backend == BackendChoice::Metal {
        (block.rows * block.channels() * block.correlations * 8) as u64 + block.bytes()
    } else {
        1
    };
    assert!(demand.bytes(1) >= without.bytes(1) + extra);
    let admitted = demand.bytes(1) + source_block_bytes(block);
    let weighting = WeightingGeneration::Natural { taper: None };
    let pass = MajorCyclePass {
        domains,
        weighting: &weighting,
        modes: ModeSet::DATA,
        refill_scalar_sum_weight: false,
        model: Some(prepare),
        residency: Residency::All,
        native_spacing_hz: 1.0e4,
        backend,
        metal_stage_timing: false,
        metal_svd: casa_imaging_runtime::pass::MetalSvdAdmission::GridAndModel,
        weights: None,
        cube_weights: None,
        chunk_placements,
        chunk_sets: 1,
    };
    let team = WorkerTeam::new(workers).expect("team");
    let expected_rows = rows.rows.len();
    let run_once = |rows: &mut Rows| {
        let mut seen = 0_usize;
        let mut write = |b: &casa_imaging_runtime::pass::NativeBlock, p: &[Complex32]| {
            assert_eq!(p.len(), b.len() * b.channels() * b.correlations());
            seen += b.len();
            Ok::<_, casa_imaging_runtime::pass::SourceError>(())
        };
        let mut sink = VisibilitySink {
            predictions: true,
            write: &mut write,
        };
        run_major_cycle(
            &pass,
            rows,
            &team,
            &Cancel::new(),
            &mut |_, _| Ok(()),
            Some(&mut sink),
        )
        .expect("writing pass");
        assert_eq!(seen, expected_rows);
    };
    if backend == BackendChoice::Metal {
        run_once(rows);
        std::thread::sleep(std::time::Duration::from_millis(50));
        let (heap, device) = held_in_a_clean_window("Metal direct savemodel", || {
            let before = casa_imaging_metal::device_bytes();
            run_once(rows);
            casa_imaging_metal::device_bytes().saturating_sub(before)
        });
        return (admitted, heap + device);
    }
    let baseline = LIVE.load(Ordering::Relaxed);
    PEAK.store(baseline, Ordering::Relaxed);
    MEASURING.store(true, Ordering::Relaxed);
    run_once(rows);
    MEASURING.store(false, Ordering::Relaxed);
    (admitted, PEAK.load(Ordering::Relaxed) - baseline)
}

/// Fused 2-plane Metal linear-cube residual bypasses `BlockPrediction`,
/// `NativeSource`, and `DeviceNativeCells`, charging its `LinearCubePair`
/// sidecar for a strict net memory reduction vs `NativeResidual` while keeping
/// peak heap + device allocations within `WaveDemand::bytes + source_block_bytes`.
#[test]
fn a_fused_linear_cube_metal_pass_bypasses_block_prediction_and_fits_admission() {
    if !alone("a_fused_linear_cube_metal_pass_bypasses_block_prediction_and_fits_admission") {
        return;
    }
    if !casa_imaging_metal::available() {
        eprintln!("skipped: no Metal device");
        return;
    }
    let step_hz = 1.0e5;
    let fused = SpectralResampler::channel_local(
        SpectralAxis::new(1.0e9 + 1.5e5, 4.0 * step_hz, 2).expect("axis"),
        SpectralKernel::Linear,
    );
    let fallback = SpectralResampler::channel_local(
        SpectralAxis::new(1.0e9 + 1.5e5, 1.5 * step_hz, 2).expect("axis"),
        SpectralKernel::Linear,
    );
    let operator = operator_of(32, GridPrecision::F32, fused.basis());
    let model = sparse_model(32, 2, 113);
    let prepare =
        |_: usize, p: PlaneRange| Ok(window_of_for(&operator, &model, p, BackendChoice::Metal));
    let mut rows = Rows::at(
        120,
        115,
        operator.geometry(),
        (0..12).map(|c| 1.0e9 + c as f64 * step_hz).collect(),
    );
    let block = rows.maximum_block();
    let workers = 2;
    let fused_domains = [planes(&operator, &fused, workers)];
    let fallback_domains = [planes(&operator, &fallback, workers)];
    let demand_for = |domains| WaveDemand {
        domains,
        modes: ModeSet::DATA,
        with_model: true,
        native_spacing_hz: step_hz,
        workers,
        backend: BackendChoice::Metal,
        block,
        chunk_placements: CHUNK_PLACEMENTS,
        chunk_sets: 1,
        writes_predictions: false,
        stitched_bytes_per_channel: 0,
    };
    let (fused_demand, fallback_demand) =
        (demand_for(&fused_domains), demand_for(&fallback_domains));
    assert!(
        fused_demand.bytes(2) < fallback_demand.bytes(2),
        "fused linear cube ({}) must cost strictly less than NativeResidual ({})",
        fused_demand.bytes(2),
        fallback_demand.bytes(2)
    );
    let admitted = fused_demand.bytes(2) + source_block_bytes(block);
    let team = WorkerTeam::new(workers).expect("team");
    let run = Run {
        residency: Residency::All,
        workers,
        model: Some(&prepare),
        modes: ModeSet::DATA,
        native_spacing_hz: step_hz,
        backend: BackendChoice::Metal,
        ..Run::initial()
    };
    let _ = try_run_on(&fused_domains, &mut rows, &run, &team).expect("warm pass");
    std::thread::sleep(std::time::Duration::from_millis(50));
    let (heap, device) = held_in_a_clean_window("Metal fused linear cube", || {
        let before_dev = casa_imaging_metal::device_bytes();
        let (images, summary) = try_run_on(&fused_domains, &mut rows, &run, &team).expect("pass");
        assert!(summary.samples > 0 && !images.is_empty());
        casa_imaging_metal::device_bytes().saturating_sub(before_dev)
    });
    assert!(
        heap + device <= admitted,
        "Metal fused linear cube held {} (heap={heap}, device={device}) > {admitted} admitted",
        heap + device
    );
    assert!(
        rows.restricted.last().copied().unwrap_or(false),
        "eligible fused linear cube pass must restrict wave reads"
    );
}
