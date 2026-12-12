// SPDX-License-Identifier: LGPL-3.0-or-later
//! Cached pairs through 8192² fit the base charge [`PLAN_PAIR_BYTES`].
//! Elongated primes share a byte budget per precision, even with live handles.
//!
//! FFTW allocates with the C allocator, which a Rust counting allocator
//! does not see; the law reads C heap bytes in use before and after a
//! plan pair is made and used, for transforms up to 8192² in both
//! precisions, complex and real, of composite and prime sizes. Each
//! integration test is its own process, so nothing else allocates meanwhile.
//! The large shapes in the general law use estimated plans. Linux also
//! measures the prime 8191² real pair with FFTW's measured planner.
//!
//! A threaded transform owns its plans ([`casa_fft::Fft2::with_owned_plan`])
//! and keeps at most [`casa_fft::plan_pair_bytes`] while it lives. The prime
//! 8191² real pair kept 1.78, 3.43 and 8.32 MB on 2, 4 and 10 threads when
//! the bound was set, about 0.83 MB a thread, and 4096² kept about 0.1 MB.
//! Replanning a measured owned 4096² pair on four threads took 18 ms
//! against 2.0 s the first time, from FFTW's wisdom.

use casa_fft::{Fft2, PLAN_PAIR_BYTES, RealFft2};
use num_complex::Complex;

// FFTW's C allocations are measured in a fresh process, even when libtest
// runs the other API tests in parallel.
fn measure_alone(name: &str, measure: impl FnOnce()) {
    const CHILD: &str = "CASA_RS_FFT_PLAN_HEAP_CHILD";
    const MEASURED: &str = "measured FFTW plan heap";
    static MEASUREMENTS: std::sync::Mutex<()> = std::sync::Mutex::new(());
    #[cfg(target_os = "linux")]
    if mallinfo2().is_none() {
        eprintln!("skipping {name}: this glibc does not expose mallinfo2");
        return;
    }
    if std::env::var_os(CHILD).is_some() {
        measure();
        println!("{MEASURED}");
        return;
    }
    let _measurement = MEASUREMENTS
        .lock()
        .expect("serialize the large FFT memory laws");
    let output = std::process::Command::new(std::env::current_exe().expect("test binary"))
        .args(["--exact", name, "--nocapture"])
        .env(CHILD, "1")
        .env("MALLOC_ARENA_MAX", "1")
        .output()
        .expect("run isolated FFTW heap measurement");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && stdout.contains(MEASURED),
        "{name}: {}
{stdout}
{}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
}

#[cfg(target_os = "macos")]
#[repr(C)]
struct Statistics {
    blocks_in_use: u32,
    size_in_use: usize,
    max_size_in_use: usize,
    size_allocated: usize,
}

#[cfg(target_os = "macos")]
unsafe extern "C" {
    fn malloc_zone_statistics(zone: *mut std::ffi::c_void, stats: *mut Statistics);
}

/// Bytes in use in every malloc zone.
#[cfg(target_os = "macos")]
fn in_use() -> usize {
    let mut stats = Statistics {
        blocks_in_use: 0,
        size_in_use: 0,
        max_size_in_use: 0,
        size_allocated: 0,
    };
    // SAFETY: a null zone sums every zone into `stats`.
    unsafe { malloc_zone_statistics(std::ptr::null_mut(), &mut stats) };
    stats.size_in_use
}

#[cfg(target_os = "linux")]
#[repr(C)]
struct MallInfo2 {
    arena: usize,
    ordblks: usize,
    smblks: usize,
    hblks: usize,
    hblkhd: usize,
    usmblks: usize,
    fsmblks: usize,
    uordblks: usize,
    fordblks: usize,
    keepcost: usize,
}

#[cfg(target_os = "linux")]
#[link(name = "dl")]
unsafe extern "C" {
    fn dlsym(
        handle: *mut std::ffi::c_void,
        symbol: *const std::ffi::c_char,
    ) -> *mut std::ffi::c_void;
}

#[cfg(target_os = "linux")]
type ReadHeap = unsafe extern "C" fn() -> MallInfo2;

#[cfg(target_os = "linux")]
fn mallinfo2() -> Option<ReadHeap> {
    static READ: std::sync::OnceLock<Option<ReadHeap>> = std::sync::OnceLock::new();
    *READ.get_or_init(|| {
        // SAFETY: glibc's RTLD_DEFAULT is null. The symbol string has static
        // storage and the returned function uses the MallInfo2 C ABI above.
        let symbol = unsafe { dlsym(std::ptr::null_mut(), c"mallinfo2".as_ptr()) };
        (!symbol.is_null())
            .then(|| unsafe { std::mem::transmute::<*mut std::ffi::c_void, ReadHeap>(symbol) })
    })
}

/// Allocated bytes, including malloc's separately mapped allocations.
#[cfg(target_os = "linux")]
fn in_use() -> usize {
    // SAFETY: MallInfo2 has glibc's C layout and the function takes no inputs.
    let read = mallinfo2().expect("the heap law checked for mallinfo2");
    let stats = unsafe { read() };
    stats.uordblks + stats.hblkhd
}

/// Bytes the C heap gains when `transform` makes and uses a plan pair.
fn kept(transform: impl FnOnce()) -> usize {
    let before = in_use();
    transform();
    in_use().saturating_sub(before)
}

/// Shapes past this many cells are planned by estimate.
const MEASURED_CELLS: usize = 2048 * 2048;

#[test]
fn a_plan_pair_keeps_at_most_its_bytes() {
    measure_alone(
        "plan_memory::a_plan_pair_keeps_at_most_its_bytes",
        check_a_plan_pair_keeps_at_most_its_bytes,
    );
}

fn check_a_plan_pair_keeps_at_most_its_bytes() {
    let complex32 = |shape: [usize; 2]| {
        kept(|| {
            let mut fft = Fft2::<f32>::with_threads(shape, 1).expect("plan");
            if shape[0] * shape[1] > MEASURED_CELLS {
                fft = fft.with_estimated_plan();
            }
            let mut data = vec![Complex::<f32>::default(); shape[0] * shape[1]];
            fft.transform(&mut data, false).expect("forward");
            fft.transform(&mut data, true).expect("inverse");
        })
    };
    let complex64 = |shape: [usize; 2]| {
        kept(|| {
            let mut fft = Fft2::<f64>::with_threads(shape, 1).expect("plan");
            if shape[0] * shape[1] > MEASURED_CELLS {
                fft = fft.with_estimated_plan();
            }
            let mut data = vec![Complex::<f64>::default(); shape[0] * shape[1]];
            fft.transform(&mut data, false).expect("forward");
            fft.transform(&mut data, true).expect("inverse");
        })
    };
    let real32 = |shape: [usize; 2]| {
        kept(|| {
            let mut fft = RealFft2::<f32>::with_threads(shape, 1).expect("plan");
            if shape[0] * shape[1] > MEASURED_CELLS {
                fft = fft.with_estimated_plan();
            }
            let mut data = vec![Complex::<f32>::default(); fft.storage_len()];
            fft.forward(&mut data).expect("forward");
            fft.inverse(&mut data).expect("inverse");
        })
    };
    let real64 = |shape: [usize; 2]| {
        kept(|| {
            let mut fft = RealFft2::<f64>::with_threads(shape, 1).expect("plan");
            if shape[0] * shape[1] > MEASURED_CELLS {
                fft = fft.with_estimated_plan();
            }
            let mut data = vec![Complex::<f64>::default(); fft.storage_len()];
            fft.forward(&mut data).expect("forward");
            fft.inverse(&mut data).expect("inverse");
        })
    };
    let pairs = [
        ("complex f32 1280²", complex32([1280, 1280])),
        ("complex f32 4096²", complex32([4096, 4096])),
        ("complex f64 4916²", complex64([4916, 4916])),
        ("real f32 2047²", real32([2047, 2047])),
        ("real f32 8191²", real32([8191, 8191])),
        ("real f32 8192²", real32([8192, 8192])),
        ("real f64 4097²", real64([4097, 4097])),
        ("real f64 8191²", real64([8191, 8191])),
    ];
    for (label, bytes) in pairs {
        eprintln!("{label}: {bytes} bytes");
        assert!(
            bytes <= PLAN_PAIR_BYTES,
            "the {label} plan pair keeps {bytes} bytes, more than {PLAN_PAIR_BYTES}"
        );
    }
}

#[cfg(target_os = "linux")]
#[test]
fn a_measured_prime_pair_fits_the_linux_cache_charge() {
    measure_alone(
        "plan_memory::a_measured_prime_pair_fits_the_linux_cache_charge",
        || {
            let bytes = kept(|| {
                let mut fft = RealFft2::<f64>::with_threads([8191, 8191], 1).expect("plan");
                let mut data = vec![Complex::<f64>::default(); fft.storage_len()];
                fft.forward(&mut data).expect("forward");
            });
            assert!(
                bytes <= PLAN_PAIR_BYTES,
                "the measured prime pair keeps {bytes} bytes, above {PLAN_PAIR_BYTES}"
            );
        },
    );
}

/// The C heap the transform `make` builds gains while it lives, once it
/// has made and used its plans and its data are dropped, and what stays
/// after it drops.
fn owned(make: impl FnOnce() -> Box<dyn std::any::Any>) -> (usize, usize) {
    let before = in_use();
    let held = make();
    let alive = in_use().saturating_sub(before);
    drop(held);
    (alive, in_use().saturating_sub(before))
}

/// #780 review: a threaded transform that owns its plans keeps at most
/// `plan_pair_bytes(threads)` of C heap while it lives, and gives it back
/// when it drops, for the prime 8191² and the composite 4096² real
/// transforms on two and four threads and on every thread the host has.
#[test]
fn an_owned_threaded_plan_pair_keeps_at_most_its_bytes() {
    measure_alone(
        "plan_memory::an_owned_threaded_plan_pair_keeps_at_most_its_bytes",
        check_an_owned_threaded_plan_pair_keeps_at_most_its_bytes,
    );
}

fn check_an_owned_threaded_plan_pair_keeps_at_most_its_bytes() {
    let host = std::thread::available_parallelism().map_or(4, std::num::NonZero::get);
    let mut counts = vec![2, 4, host];
    counts.dedup();
    for threads in counts {
        // FFTW's thread pool and its first threaded plans are the process's.
        let mut warm = RealFft2::<f64>::with_threads([8, 8], threads).expect("plan");
        let mut data = vec![Complex::<f64>::default(); warm.storage_len()];
        warm.forward(&mut data).expect("forward");
        for (label, shape) in [
            ("real f64 8191²", [8191, 8191]),
            ("real f64 4096²", [4096, 4096]),
        ] {
            let (alive, after) = owned(|| {
                let mut fft = RealFft2::<f64>::with_threads(shape, threads)
                    .expect("plan")
                    .with_owned_plan();
                if shape[0] * shape[1] > MEASURED_CELLS {
                    fft = fft.with_estimated_plan();
                }
                let mut data = vec![Complex::<f64>::default(); fft.storage_len()];
                fft.forward(&mut data).expect("forward");
                fft.inverse(&mut data).expect("inverse");
                Box::new(fft)
            });
            let charge = casa_fft::plan_pair_bytes(threads);
            eprintln!("{label} on {threads} threads: {alive} bytes alive, {after} after");
            assert!(
                alive <= charge,
                "the {label} pair on {threads} threads keeps {alive} bytes, more than {charge}"
            );
            assert!(
                after <= PLAN_PAIR_BYTES / 4,
                "the {label} pair on {threads} threads leaves {after} bytes after it drops"
            );
        }
    }
}

#[test]
fn elongated_prime_plans_fit_the_cache_with_live_transforms() {
    measure_alone(
        "plan_memory::elongated_prime_plans_fit_the_cache_with_live_transforms",
        || {
            // Keep each transform alive after it leaves the cache. Reversing
            // the axes exercises FFTW's more expensive complex prime planner.
            let mut transforms = Vec::new();
            let retained = kept(|| {
                for prime in [32749, 65521, 131071] {
                    for shape in [[1, prime], [prime, 1]] {
                        let mut fft = RealFft2::<f64>::with_threads(shape, 1)
                            .unwrap()
                            .with_estimated_plan();
                        let mut data = vec![Complex::<f64>::default(); fft.storage_len()];
                        fft.forward(&mut data).unwrap();
                        transforms.push(fft);
                    }
                }
            });
            eprintln!("elongated plans retained {retained} bytes");
            assert!(
                retained <= casa_fft::PLAN_CACHE_BYTES / 2,
                "f64 plans retained {retained} bytes"
            );
            let mut data = vec![Complex::<f64>::default(); transforms[0].storage_len()];
            data[0].re = 1.0;
            transforms[0].forward(&mut data).unwrap();
            assert!(
                data.iter()
                    .all(|z| (z.re - 1.0).abs() < 1e-10 && z.im.abs() < 1e-10)
            );
        },
    );
}

#[test]
fn elongated_owned_plans_fit_their_shape_charge() {
    measure_alone(
        "plan_memory::elongated_owned_plans_fit_their_shape_charge",
        || {
            for (shape, threads) in [
                ([19457, 1], 1),
                ([16381, 1], 1),
                ([58369, 1], 1),
                ([131071, 1], 1),
                ([131071, 2], 2),
                ([2, 131071], 2),
            ] {
                let (alive, _) = owned(|| {
                    let mut fft = RealFft2::<f64>::with_threads(shape, threads)
                        .unwrap()
                        .with_owned_plan()
                        .with_estimated_plan();
                    let mut data = vec![Complex::<f64>::default(); fft.storage_len()];
                    fft.forward(&mut data).unwrap();
                    fft.inverse(&mut data).unwrap();
                    Box::new(fft)
                });
                let charge = casa_fft::owned_plan_bytes(shape, threads);
                eprintln!("{shape:?} on {threads} threads retained {alive} of {charge} bytes");
                assert!(alive <= charge);
            }
            let oversized = [262139, 1];
            assert!(casa_fft::uncached_plan_bytes(oversized, 1) > casa_fft::PLAN_CACHE_BYTES / 2);
            assert_eq!(casa_fft::uncached_plan_bytes([8192, 8192], 1), 0);
        },
    );
}
