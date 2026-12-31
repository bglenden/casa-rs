// SPDX-License-Identifier: LGPL-3.0-or-later
#![warn(missing_docs)]
#![doc = include_str!("../README.md")]

use std::collections::{HashMap, VecDeque};
use std::ffi::{c_int, c_uint, c_void};
use std::fmt;
use std::marker::PhantomData;
use std::sync::{Arc, LazyLock, Mutex, OnceLock, Weak};

use num_complex::Complex;

const FORWARD: c_int = -1;
const BACKWARD: c_int = 1;
const MEASURE: c_uint = 0;
const ESTIMATE: c_uint = 1 << 6;

static PLANNER: Mutex<()> = Mutex::new(());
static F32_PLANS: LazyLock<Mutex<PlanCache<f32>>> =
    LazyLock::new(|| Mutex::new(PlanCache::default()));
static F64_PLANS: LazyLock<Mutex<PlanCache<f64>>> =
    LazyLock::new(|| Mutex::new(PlanCache::default()));
static F32_THREADS: OnceLock<c_int> = OnceLock::new();
static F64_THREADS: OnceLock<c_int> = OnceLock::new();

/// Base C heap charge for a cached single-threaded plan pair. Linux CI
/// measured 2,179,088 bytes for a cold 8191² real pair (#782). Reserve
/// 2.5 MiB for planner variability within the existing 32 MiB cache.
pub const PLAN_PAIR_BYTES: usize = if cfg!(target_os = "linux") {
    5 << 19
} else {
    1 << 20
};

/// Retained FFTW cache allowance across both precisions. Each precision
/// has its own half. Long axes consume multiple slots and plans exceeding
/// that half are built for one execution only. Idle transforms do not pin
/// evicted entries. This excludes active calls (including FFTW execution
/// scratch of up to 256 KiB per buffered node) and explicitly owned plans.
pub const PLAN_CACHE_BYTES: usize = if cfg!(target_os = "linux") {
    32 << 20
} else {
    16 << 20
};

/// The admitted C heap for one FFTW plan pair on `threads` threads,
/// which a transform that owns its plans charges
/// ([`Fft2::with_owned_plan`]). A threaded plan gives each thread's share
/// of the problem its own sub-plans and twiddles. Linux FFTW 3.3.10 kept
/// 0.84 MB for each thread and one more for the prime 8191² real pair (#780
/// review), so a pair is charged 1 MiB for each thread and one more (the
/// law `an_owned_threaded_plan_pair_keeps_at_most_its_bytes`).
#[must_use]
pub const fn plan_pair_bytes(threads: usize) -> usize {
    let bytes = threads.saturating_add(1).saturating_mul(1 << 20);
    if bytes < PLAN_PAIR_BYTES {
        PLAN_PAIR_BYTES
    } else {
        bytes
    }
}

// Linux FFTW 3.3.10 used up to 131 bytes per point in a sweep of
// elongated prime axes. The cold 19457 x 1 real f64 pair retained
// 2,743,504 bytes including initialization. Allow 144 bytes per point
// plus 256 KiB of fixed overhead on long axes. The square law covers
// the ordinary range through 8192².
const fn long_axis_bytes([rows, cols]: [usize; 2]) -> usize {
    if rows <= 8192 && cols <= 8192 {
        0
    } else {
        rows.saturating_add(cols)
            .saturating_mul(144)
            .saturating_add(256 << 10)
    }
}

/// C heap allowance for an explicitly owned pair, including long prime axes.
/// Each worker can hold independent twiddle tables.
#[must_use]
pub const fn owned_plan_bytes(shape: [usize; 2], threads: usize) -> usize {
    let threads = if threads == 0 { 1 } else { threads };
    let base = plan_pair_bytes(threads);
    let axes = long_axis_bytes(shape).saturating_mul(threads);
    if axes > base { axes } else { base }
}

/// Plan memory outside the cache for a default transform. Single-thread
/// plans exceeding one precision's budget live only during execution.
#[must_use]
pub const fn uncached_plan_bytes(shape: [usize; 2], threads: usize) -> usize {
    if threads > 1 || long_axis_bytes(shape) > PLAN_CACHE_BYTES / 2 {
        owned_plan_bytes(shape, threads)
    } else {
        0
    }
}

const ALIGNMENT_SLOTS: usize = 64;

/// Heap bytes planning a transform of `elements` values of `T` holds while
/// FFTW plans it, beside the plans: the aligned scratch plane it plans on.
/// A transform plans when its plan is not cached. The estimate saturates
/// at `u64::MAX` when the requested allocation would overflow.
#[must_use]
pub const fn planning_bytes<T: FftScalar>(elements: usize) -> u64 {
    (elements as u64)
        .saturating_add(ALIGNMENT_SLOTS as u64)
        .saturating_mul(size_of::<Complex<T>>() as u64)
}

struct PlanCache<T: FftScalar> {
    plans: HashMap<Key, Arc<Plans<T>>>,
    oldest_first: VecDeque<Key>,
}

impl<T: FftScalar> Default for PlanCache<T> {
    fn default() -> Self {
        Self {
            plans: HashMap::new(),
            oldest_first: VecDeque::new(),
        }
    }
}

impl<T: FftScalar> PlanCache<T> {
    fn get_or_create(&mut self, key: Key, elements: usize) -> Result<Arc<Plans<T>>, FftError> {
        if let Some(plans) = self.plans.get(&key) {
            self.oldest_first.retain(|cached| *cached != key);
            self.oldest_first.push_back(key);
            return Ok(Arc::clone(plans));
        }
        let charge = key.cache_bytes();
        let budget = PLAN_CACHE_BYTES / 2;
        if charge > budget {
            return Plans::<T>::create(key, elements).map(Arc::new);
        }
        let mut retained: usize = self.plans.keys().map(Key::cache_bytes).sum();
        while retained > budget - charge {
            let expired = self.oldest_first.pop_front().expect("nonempty cache");
            self.plans.remove(&expired);
            retained -= expired.cache_bytes();
        }
        let plans = Arc::new(Plans::<T>::create(key, elements)?);
        self.plans.insert(key, Arc::clone(&plans));
        self.oldest_first.push_back(key);
        Ok(plans)
    }
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
enum PlanKind {
    Complex2d,
    Real2d,
    Complex1dMany { stride: usize, dist: usize },
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
struct Key {
    shape: [usize; 2],
    alignment: c_int,
    threads: usize,
    kind: PlanKind,
    estimate: bool,
}

impl Key {
    fn cache_bytes(&self) -> usize {
        let axis_shape = match self.kind {
            PlanKind::Complex1dMany { .. } => [self.shape[0], 1],
            PlanKind::Complex2d | PlanKind::Real2d => self.shape,
        };
        PLAN_PAIR_BYTES.max(long_axis_bytes(axis_shape))
    }
}

/// A shape, layout, or native planner error.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum FftError {
    /// An extent is zero, exceeds FFTW's signed dimension range, or overflows.
    InvalidShape,
    /// The supplied storage does not match the transform's required shape or layout.
    InvalidPlane,
    /// FFTW could not create the requested plan.
    PlanningFailed,
    /// The requested thread count is invalid or FFTW threading initialization failed.
    InvalidThreads,
}

impl fmt::Display for FftError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "FFTW {self:?}")
    }
}

impl std::error::Error for FftError {}

/// The two supported FFTW scalar precisions, `f32` and `f64`.
///
/// This sealed bound permits generic transforms through [`Fft2`],
/// [`RealFft2`] and [`Fft1Many`]. Only this crate manages FFTW threads.
///
/// ```compile_fail,E0624
/// use casa_fft::FftScalar;
/// fn probe<T: FftScalar>() { unsafe { let _ = T::init_threads(); } }
/// ```
#[expect(
    private_bounds,
    reason = "Raw FFTW methods must be private even to generic callers"
)]
pub trait FftScalar: Fftw + Copy + Default + Send + Sync + 'static {}

// A public trait in a private module would still expose these methods
// through the FftScalar bound on downstream generic code.
trait Fftw: Sized {
    fn alignment(pointer: *mut Complex<Self>) -> c_int;
    unsafe fn plan(
        shape: [c_int; 2],
        pointer: *mut Complex<Self>,
        sign: c_int,
        flags: c_uint,
    ) -> *mut c_void;
    unsafe fn execute(plan: *mut c_void, pointer: *mut Complex<Self>);
    unsafe fn plan_many_1d(
        len: c_int,
        howmany: c_int,
        stride: c_int,
        dist: c_int,
        pointer: *mut Complex<Self>,
        sign: c_int,
        flags: c_uint,
    ) -> *mut c_void;
    unsafe fn plan_real(
        shape: [c_int; 2],
        pointer: *mut Complex<Self>,
        inverse: bool,
        flags: c_uint,
    ) -> *mut c_void;
    unsafe fn execute_real(plan: *mut c_void, pointer: *mut Complex<Self>, inverse: bool);
    unsafe fn destroy(plan: *mut c_void);
    unsafe fn init_threads() -> c_int;
    unsafe fn set_threads(count: c_int);
    fn get_plan(key: Key, elements: usize) -> Result<Arc<Plans<Self>>, FftError>
    where
        Self: FftScalar;
}

macro_rules! ffi {
    ($module:ident, $scalar:ty,
     $plan:literal, $plan_many:literal, $execute:literal, $destroy:literal,
     $alignment:literal, $init:literal, $set:literal,
     $plan_r2c:literal, $plan_c2r:literal, $execute_r2c:literal, $execute_c2r:literal,
     $cache:ident, $threads:ident) => {
        mod $module {
            use super::*;
            unsafe extern "C" {
                #[link_name = $plan]
                pub fn plan_dft_2d(
                    n0: c_int,
                    n1: c_int,
                    input: *mut Complex<$scalar>,
                    output: *mut Complex<$scalar>,
                    sign: c_int,
                    flags: c_uint,
                ) -> *mut c_void;
                #[link_name = $plan_many]
                #[allow(clippy::too_many_arguments)]
                pub fn plan_many_dft(
                    rank: c_int,
                    n: *const c_int,
                    howmany: c_int,
                    input: *mut Complex<$scalar>,
                    inembed: *const c_int,
                    istride: c_int,
                    idist: c_int,
                    output: *mut Complex<$scalar>,
                    onembed: *const c_int,
                    ostride: c_int,
                    odist: c_int,
                    sign: c_int,
                    flags: c_uint,
                ) -> *mut c_void;
                #[link_name = $execute]
                pub fn execute_dft(
                    plan: *mut c_void,
                    input: *mut Complex<$scalar>,
                    output: *mut Complex<$scalar>,
                );
                #[link_name = $destroy]
                pub fn destroy_plan(plan: *mut c_void);
                #[link_name = $alignment]
                pub fn alignment_of(pointer: *mut $scalar) -> c_int;
                #[link_name = $plan_r2c]
                pub fn plan_r2c(
                    n0: c_int,
                    n1: c_int,
                    input: *mut $scalar,
                    output: *mut Complex<$scalar>,
                    flags: c_uint,
                ) -> *mut c_void;
                #[link_name = $plan_c2r]
                pub fn plan_c2r(
                    n0: c_int,
                    n1: c_int,
                    input: *mut Complex<$scalar>,
                    output: *mut $scalar,
                    flags: c_uint,
                ) -> *mut c_void;
                #[link_name = $execute_r2c]
                pub fn execute_r2c(
                    plan: *mut c_void,
                    input: *mut $scalar,
                    output: *mut Complex<$scalar>,
                );
                #[link_name = $execute_c2r]
                pub fn execute_c2r(
                    plan: *mut c_void,
                    input: *mut Complex<$scalar>,
                    output: *mut $scalar,
                );
            }
            unsafe extern "C" {
                #[link_name = $init]
                pub fn init_threads() -> c_int;
                #[link_name = $set]
                pub fn plan_with_nthreads(count: c_int);
            }
        }

        impl FftScalar for $scalar {}

        impl Fftw for $scalar {
            fn alignment(pointer: *mut Complex<Self>) -> c_int {
                // SAFETY: Complex<T> is repr(C) with adjacent real/imaginary T.
                unsafe { $module::alignment_of(pointer.cast()) }
            }
            unsafe fn plan(
                shape: [c_int; 2],
                pointer: *mut Complex<Self>,
                sign: c_int,
                flags: c_uint,
            ) -> *mut c_void {
                // SAFETY: caller owns a writable, shape-sized, aligned scratch plane.
                unsafe { $module::plan_dft_2d(shape[0], shape[1], pointer, pointer, sign, flags) }
            }
            unsafe fn execute(plan: *mut c_void, pointer: *mut Complex<Self>) {
                // SAFETY: caller matched FFTW's rank, strides, in-place layout and alignment.
                unsafe { $module::execute_dft(plan, pointer, pointer) }
            }
            unsafe fn plan_many_1d(
                len: c_int,
                howmany: c_int,
                stride: c_int,
                dist: c_int,
                pointer: *mut Complex<Self>,
                sign: c_int,
                flags: c_uint,
            ) -> *mut c_void {
                // SAFETY: caller owns a writable aligned scratch buffer covering the strided batch.
                unsafe {
                    $module::plan_many_dft(
                        1,
                        &len,
                        howmany,
                        pointer,
                        std::ptr::null(),
                        stride,
                        dist,
                        pointer,
                        std::ptr::null(),
                        stride,
                        dist,
                        sign,
                        flags,
                    )
                }
            }
            unsafe fn plan_real(
                shape: [c_int; 2],
                pointer: *mut Complex<Self>,
                inverse: bool,
                flags: c_uint,
            ) -> *mut c_void {
                // SAFETY: caller owns the padded in-place real/half-complex plane.
                unsafe {
                    if inverse {
                        $module::plan_c2r(shape[0], shape[1], pointer, pointer.cast(), flags)
                    } else {
                        $module::plan_r2c(shape[0], shape[1], pointer.cast(), pointer, flags)
                    }
                }
            }
            unsafe fn execute_real(plan: *mut c_void, pointer: *mut Complex<Self>, inverse: bool) {
                // SAFETY: caller matched logical shape, padded strides and alignment.
                unsafe {
                    if inverse {
                        $module::execute_c2r(plan, pointer, pointer.cast());
                    } else {
                        $module::execute_r2c(plan, pointer.cast(), pointer);
                    }
                }
            }
            unsafe fn destroy(plan: *mut c_void) {
                // SAFETY: plan was created by the matching FFTW precision.
                unsafe { $module::destroy_plan(plan) }
            }
            unsafe fn init_threads() -> c_int {
                // SAFETY: serialized by PLANNER.
                *$threads.get_or_init(|| unsafe { $module::init_threads() })
            }
            unsafe fn set_threads(count: c_int) {
                // SAFETY: serialized by PLANNER.
                unsafe { $module::plan_with_nthreads(count) }
            }
            fn get_plan(key: Key, elements: usize) -> Result<Arc<Plans<Self>>, FftError> {
                $cache
                    .lock()
                    .expect("FFTW plan cache lock poisoned")
                    .get_or_create(key, elements)
            }
        }
    };
}

ffi!(
    single,
    f32,
    "fftwf_plan_dft_2d",
    "fftwf_plan_many_dft",
    "fftwf_execute_dft",
    "fftwf_destroy_plan",
    "fftwf_alignment_of",
    "fftwf_init_threads",
    "fftwf_plan_with_nthreads",
    "fftwf_plan_dft_r2c_2d",
    "fftwf_plan_dft_c2r_2d",
    "fftwf_execute_dft_r2c",
    "fftwf_execute_dft_c2r",
    F32_PLANS,
    F32_THREADS
);
ffi!(
    double,
    f64,
    "fftw_plan_dft_2d",
    "fftw_plan_many_dft",
    "fftw_execute_dft",
    "fftw_destroy_plan",
    "fftw_alignment_of",
    "fftw_init_threads",
    "fftw_plan_with_nthreads",
    "fftw_plan_dft_r2c_2d",
    "fftw_plan_dft_c2r_2d",
    "fftw_execute_dft_r2c",
    "fftw_execute_dft_c2r",
    F64_PLANS,
    F64_THREADS
);

struct Plans<T: FftScalar> {
    forward: *mut c_void,
    inverse: *mut c_void,
    _precision: PhantomData<T>,
}

// FFTW explicitly permits concurrent new-array execution of one immutable plan.
unsafe impl<T: FftScalar> Send for Plans<T> {}
unsafe impl<T: FftScalar> Sync for Plans<T> {}

impl<T: FftScalar> Drop for Plans<T> {
    fn drop(&mut self) {
        let _guard = PLANNER.lock().unwrap_or_else(|e| e.into_inner());
        // SAFETY: these owned plans have no remaining Arc execution owners.
        unsafe {
            T::destroy(self.forward);
            T::destroy(self.inverse);
        }
    }
}

impl<T: FftScalar> Plans<T> {
    fn for_direction(&self, inverse: bool) -> *mut c_void {
        if inverse { self.inverse } else { self.forward }
    }

    fn create(key: Key, elements: usize) -> Result<Self, FftError> {
        let _guard = PLANNER.lock().expect("FFTW planner lock poisoned");
        let threads = c_int::try_from(key.threads).map_err(|_| FftError::InvalidThreads)?;
        // SAFETY: FFTW planner and global thread settings are serialized.
        if unsafe { T::init_threads() } == 0 {
            return Err(FftError::InvalidThreads);
        }
        // SAFETY: FFTW planner and global thread settings are serialized.
        unsafe { T::set_threads(threads) };
        // Complex<T> is #[repr(C)] with size 2 * size_of::<T>() and alignment
        // align_of::<T>(). Stepping by T visits every valid alignment class
        // (including 8 mod 16 for f64 and 4/12 mod 16 for f32) within the exact
        // same byte budget accounted by planning_bytes::<T>(elements).
        const {
            assert!(size_of::<Complex<T>>() == 2 * size_of::<T>());
            assert!(align_of::<Complex<T>>() == align_of::<T>());
        }
        let scalar_slots = 2 * ALIGNMENT_SLOTS;
        let scratch_scalars = elements
            .checked_add(ALIGNMENT_SLOTS)
            .and_then(|complex_count| complex_count.checked_mul(2))
            .ok_or(FftError::InvalidShape)?;
        let mut scratch = vec![T::default(); scratch_scalars];
        let pointer = (0..scalar_slots)
            .map(|offset| {
                // SAFETY: `scratch` holds `2 * (elements + ALIGNMENT_SLOTS)` scalars
                // of `T`, so each offset in `0..2 * ALIGNMENT_SLOTS` is aligned for
                // `Complex<T>` and leaves at least `elements` complex values.
                unsafe { scratch.as_mut_ptr().add(offset).cast::<Complex<T>>() }
            })
            .find(|&pointer| T::alignment(pointer) == key.alignment)
            .ok_or(FftError::PlanningFailed)?;
        let shape = key
            .shape
            .map(|extent| c_int::try_from(extent).expect("validated extent"));
        let flags = if key.estimate { ESTIMATE } else { MEASURE };
        let plan_dir = |sign: c_int, inverse: bool| {
            // SAFETY: pointer addresses a writable scratch buffer matching key.kind.
            unsafe {
                match key.kind {
                    PlanKind::Real2d => T::plan_real(shape, pointer, inverse, flags),
                    PlanKind::Complex2d => T::plan(shape, pointer, sign, flags),
                    PlanKind::Complex1dMany { stride, dist } => T::plan_many_1d(
                        shape[0],
                        shape[1],
                        c_int::try_from(stride).expect("validated stride"),
                        c_int::try_from(dist).expect("validated dist"),
                        pointer,
                        sign,
                        flags,
                    ),
                }
            }
        };
        let forward = plan_dir(FORWARD, false);
        if forward.is_null() {
            return Err(FftError::PlanningFailed);
        }
        let inverse = plan_dir(BACKWARD, true);
        if inverse.is_null() {
            // SAFETY: the first plan belongs to this precision.
            unsafe { T::destroy(forward) };
            return Err(FftError::PlanningFailed);
        }
        Ok(Self {
            forward,
            inverse,
            _precision: PhantomData,
        })
    }
}

enum PlanHandle<T: FftScalar> {
    Owned(Arc<Plans<T>>),
    Cached(Weak<Plans<T>>),
}

impl<T: FftScalar> PlanHandle<T> {
    // Keep a strong reference through execution even if another thread
    // evicts this key. An idle transform retains only its owned plans.
    fn acquire(
        current: &mut Option<(Key, Self)>,
        key: Key,
        elements: usize,
        owned: bool,
    ) -> Result<Arc<Plans<T>>, FftError> {
        if let Some((held_key, handle)) = current
            && *held_key == key
            && let Some(plans) = handle.get()
        {
            return Ok(plans);
        }
        if owned {
            *current = None;
            let plans = Arc::new(Plans::create(key, elements)?);
            *current = Some((key, Self::Owned(Arc::clone(&plans))));
            Ok(plans)
        } else {
            let plans = T::get_plan(key, elements)?;
            *current = Some((key, Self::Cached(Arc::downgrade(&plans))));
            Ok(plans)
        }
    }

    fn get(&self) -> Option<Arc<Plans<T>>> {
        match self {
            Self::Owned(plan) => Some(Arc::clone(plan)),
            Self::Cached(plan) => plan.upgrade(),
        }
    }
}

/// A reusable direct in-place two-dimensional complex FFT. FFTW transforms
/// are unnormalized; callers own centering and inverse normalization.
pub struct Fft2<T: FftScalar> {
    shape: [usize; 2],
    elements: usize,
    threads: usize,
    estimate: bool,
    /// Whether the transform plans for itself, outside the process cache
    /// ([`Self::with_owned_plan`]).
    owned: bool,
    current: Option<(Key, PlanHandle<T>)>,
}

impl<T: FftScalar> fmt::Debug for Fft2<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Fft2")
            .field("shape", &self.shape)
            .field("threads", &self.threads)
            .field("estimate", &self.estimate)
            .finish()
    }
}

impl<T: FftScalar> Fft2<T> {
    /// Transform dimensions in row-major order.
    pub fn shape(&self) -> [usize; 2] {
        self.shape
    }

    /// Validate a two-dimensional shape and the native FFT thread count the
    /// caller chooses. A single-threaded transform runs on the caller and
    /// can share its plan with the process cache. A threaded transform owns
    /// its plan pair, charged at [`owned_plan_bytes`].
    pub fn with_threads(shape: [usize; 2], threads: usize) -> Result<Self, FftError> {
        let elements = shape[0]
            .checked_mul(shape[1])
            .ok_or(FftError::InvalidShape)?;
        Self::for_storage(shape, threads, elements)
    }

    fn for_storage(shape: [usize; 2], threads: usize, elements: usize) -> Result<Self, FftError> {
        if shape.contains(&0)
            || shape.iter().any(|&n| c_int::try_from(n).is_err())
            || planning_bytes::<T>(elements) > isize::MAX as u64
        {
            return Err(FftError::InvalidShape);
        }
        if threads == 0 || c_int::try_from(threads).is_err() {
            return Err(FftError::InvalidThreads);
        }
        Ok(Self {
            shape,
            elements,
            threads,
            estimate: false,
            owned: threads > 1,
            current: None,
        })
    }

    /// Select heuristic planning for short-lived operators with few transforms.
    /// The backend, transform semantics, and bounded cache remain unchanged.
    #[doc(hidden)]
    #[must_use]
    pub fn with_estimated_plan(mut self) -> Self {
        self.estimate = true;
        self.current = None;
        self
    }

    /// Plan for this transform alone, outside the process cache: its plans
    /// are made at its first transform of a layout and destroyed with it,
    /// and its owner charges them ([`owned_plan_bytes`]). For a threaded
    /// transform, whose plans the cache's allowance ([`PLAN_CACHE_BYTES`])
    /// does not cover (#780 review). FFTW's in-process wisdom keeps
    /// replanning a measured layout cheap.
    #[must_use]
    pub fn with_owned_plan(mut self) -> Self {
        self.owned = true;
        self.current = None;
        self
    }

    /// Execute a rank-two transform directly on the caller's contiguous plane.
    pub fn transform(&mut self, plane: &mut [Complex<T>], inverse: bool) -> Result<(), FftError> {
        self.transform_storage(plane, inverse, false)
    }

    fn transform_storage(
        &mut self,
        plane: &mut [Complex<T>],
        inverse: bool,
        real: bool,
    ) -> Result<(), FftError> {
        if plane.len() != self.elements {
            return Err(FftError::InvalidPlane);
        }
        let pointer = plane.as_mut_ptr();
        let kind = if real {
            PlanKind::Real2d
        } else {
            PlanKind::Complex2d
        };
        let key = Key {
            shape: self.shape,
            alignment: T::alignment(pointer),
            threads: self.threads,
            kind,
            estimate: self.estimate,
        };
        let plans = PlanHandle::acquire(&mut self.current, key, self.elements, self.owned)?;
        let plan = plans.for_direction(inverse);
        // SAFETY: key verifies equal rank, contiguous strides, in-place layout,
        // precision, and FFTW alignment class. The plane is uniquely borrowed.
        unsafe {
            if real {
                T::execute_real(plan, pointer, inverse);
            } else {
                T::execute(plan, pointer);
            }
        }
        Ok(())
    }

    /// Number of FFTW threads configured for each transform.
    pub fn threads(&self) -> usize {
        self.threads
    }
}

/// Reusable in-place rank-two real/Hermitian FFTW transforms.
///
/// The caller owns `shape[0] * (shape[1] / 2 + 1)` complex values. Before a
/// forward transform and after an inverse, interpret that allocation as real
/// scalars with row stride `2 * (shape[1] / 2 + 1)`, ignoring end-of-row padding.
/// In frequency space it is a contiguous Hermitian half-spectrum, reduced on
/// the last axis. Both directions are unnormalized. Callers preserve Hermitian
/// boundary constraints when modifying the spectrum before an inverse.
///
/// Planning, caching, alignment and worker-thread settings are shared with
/// [`Fft2`], but real and complex plans have distinct cache keys.
#[derive(Debug)]
pub struct RealFft2<T: FftScalar> {
    fft: Fft2<T>,
}

impl<T: FftScalar> RealFft2<T> {
    /// Validate the logical shape with an explicit native FFT thread count.
    pub fn with_threads(shape: [usize; 2], threads: usize) -> Result<Self, FftError> {
        // FFTW's rdft2_pad computes `2 * (shape[1] / 2 + 1)` in signed `c_int`.
        let padded_cols = (shape[1] / 2)
            .checked_add(1)
            .and_then(|cols| cols.checked_mul(2))
            .ok_or(FftError::InvalidShape)?;
        if c_int::try_from(padded_cols).is_err() {
            return Err(FftError::InvalidShape);
        }
        let elements = Self::spectrum_len(shape).ok_or(FftError::InvalidShape)?;
        Ok(Self {
            fft: Fft2::for_storage(shape, threads, elements)?,
        })
    }

    /// Use FFTW's inexpensive planning policy for a bounded transform sequence.
    #[must_use]
    pub fn with_estimated_plan(mut self) -> Self {
        self.fft = self.fft.with_estimated_plan();
        self
    }

    /// Plan for this transform alone, outside the process cache
    /// ([`Fft2::with_owned_plan`]).
    #[must_use]
    pub fn with_owned_plan(mut self) -> Self {
        self.fft = self.fft.with_owned_plan();
        self
    }

    /// Complex values of the shared real/spectrum allocation of a `shape`
    /// transform ([`Self::storage_len`]), for sizing one before it exists;
    /// `None` when the count overflows.
    #[must_use]
    pub const fn spectrum_len(shape: [usize; 2]) -> Option<usize> {
        if shape[0] == 0 || shape[1] == 0 {
            return Some(0);
        }
        shape[0].checked_mul(shape[1] / 2 + 1)
    }

    /// Number of complex values required by the shared real/spectrum allocation.
    pub fn storage_len(&self) -> usize {
        self.fft.elements
    }

    /// Physical number of real scalars per row, including FFTW's tail padding.
    pub fn real_row_stride(&self) -> usize {
        2 * (self.fft.shape[1] / 2 + 1)
    }

    /// Replace a padded real plane with its Hermitian half-spectrum, in place.
    pub fn forward(&mut self, storage: &mut [Complex<T>]) -> Result<(), FftError> {
        self.fft.transform_storage(storage, false, true)
    }

    /// Replace a Hermitian half-spectrum with an unnormalized padded real plane.
    pub fn inverse(&mut self, storage: &mut [Complex<T>]) -> Result<(), FftError> {
        self.fft.transform_storage(storage, true, true)
    }
}

/// A reusable direct in-place batched one-dimensional complex FFT backed by
/// FFTW's `plan_many_dft`. Transforms are unnormalized; callers own centering,
/// stride layout and inverse normalization.
pub struct Fft1Many<T: FftScalar> {
    transform_len: usize,
    howmany: usize,
    stride: usize,
    dist: usize,
    elements: usize,
    threads: usize,
    estimate: bool,
    owned: bool,
    current: Option<(Key, PlanHandle<T>)>,
}

impl<T: FftScalar> fmt::Debug for Fft1Many<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Fft1Many")
            .field("transform_len", &self.transform_len)
            .field("howmany", &self.howmany)
            .field("stride", &self.stride)
            .field("dist", &self.dist)
            .field("threads", &self.threads)
            .field("estimate", &self.estimate)
            .finish()
    }
}

const fn gcd_usize(mut a: usize, mut b: usize) -> usize {
    while b != 0 {
        let rem = a % b;
        a = b;
        b = rem;
    }
    a
}

/// Positive-stride batched indices `i * stride + b * dist` (`0 <= i < transform_len`,
/// `0 <= b < howmany`) collide iff `(dist / g) < transform_len && (stride / g) < howmany`
/// where `g = gcd(stride, dist)`.
const fn has_overlapping_many_layout(
    transform_len: usize,
    howmany: usize,
    stride: usize,
    dist: usize,
) -> bool {
    let g = gcd_usize(stride, dist);
    dist / g < transform_len && stride / g < howmany
}

impl<T: FftScalar> Fft1Many<T> {
    /// Validate a batched 1D in-place layout (`transform_len` points per
    /// transform, `howmany` transforms, element step `stride`, batch step
    /// `dist`) and native FFTW thread count.
    pub fn with_threads(
        transform_len: usize,
        howmany: usize,
        stride: usize,
        dist: usize,
        threads: usize,
    ) -> Result<Self, FftError> {
        // FFTW's `plan_many_dft` multiplies complex `stride` and `dist` by 2 in
        // signed `c_int` before sign-extending to `ptrdiff_t`.
        let fits_doubled_c_int = |v: usize| {
            v.checked_mul(2)
                .is_some_and(|doubled| c_int::try_from(doubled).is_ok())
        };
        if transform_len == 0
            || howmany == 0
            || stride == 0
            || dist == 0
            || c_int::try_from(transform_len).is_err()
            || c_int::try_from(howmany).is_err()
            || !fits_doubled_c_int(stride)
            || !fits_doubled_c_int(dist)
            || has_overlapping_many_layout(transform_len, howmany, stride, dist)
        {
            return Err(FftError::InvalidShape);
        }
        let elements = (howmany - 1)
            .checked_mul(dist)
            .and_then(|d| {
                (transform_len - 1)
                    .checked_mul(stride)
                    .and_then(|s| s.checked_add(1))
                    .and_then(|span| d.checked_add(span))
            })
            .ok_or(FftError::InvalidShape)?;
        if planning_bytes::<T>(elements) > isize::MAX as u64 {
            return Err(FftError::InvalidShape);
        }
        if threads == 0 || c_int::try_from(threads).is_err() {
            return Err(FftError::InvalidThreads);
        }
        Ok(Self {
            transform_len,
            howmany,
            stride,
            dist,
            elements,
            threads,
            estimate: false,
            owned: threads > 1,
            current: None,
        })
    }

    /// Select heuristic planning (`FFTW_ESTIMATE`) for short-lived operators.
    #[must_use]
    pub fn with_estimated_plan(mut self) -> Self {
        self.estimate = true;
        self.current = None;
        self
    }

    /// Plan for this transform alone, outside the process cache.
    #[must_use]
    pub fn with_owned_plan(mut self) -> Self {
        self.owned = true;
        self.current = None;
        self
    }

    /// Execute the batched 1D transform in place on `data`.
    pub fn transform(&mut self, data: &mut [Complex<T>], inverse: bool) -> Result<(), FftError> {
        if data.len() != self.elements {
            return Err(FftError::InvalidPlane);
        }
        let pointer = data.as_mut_ptr();
        let key = Key {
            shape: [self.transform_len, self.howmany],
            alignment: T::alignment(pointer),
            threads: self.threads,
            kind: PlanKind::Complex1dMany {
                stride: self.stride,
                dist: self.dist,
            },
            estimate: self.estimate,
        };
        let plans = PlanHandle::acquire(&mut self.current, key, self.elements, self.owned)?;
        let plan = plans.for_direction(inverse);
        // SAFETY: key verifies length, batch count, stride, dist, in-place layout and alignment.
        unsafe {
            T::execute(plan, pointer);
        }
        Ok(())
    }

    /// Length of each individual 1D transform.
    pub fn transform_len(&self) -> usize {
        self.transform_len
    }

    /// Number of 1D transforms in the batch.
    pub fn howmany(&self) -> usize {
        self.howmany
    }

    /// Number of FFTW threads configured for each transform.
    pub fn threads(&self) -> usize {
        self.threads
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread;

    #[test]
    fn planning_charge_covers_alignment_and_rejects_impossible_allocations() {
        assert_eq!(super::planning_bytes::<f32>(1), 65 * 8);
        let huge = [i32::MAX as usize; 2];
        assert!(matches!(
            Fft2::<f64>::with_threads(huge, 1),
            Err(super::FftError::InvalidShape)
        ));
        assert!(matches!(
            RealFft2::<f64>::with_threads(huge, 1),
            Err(super::FftError::InvalidShape)
        ));
        #[cfg(target_pointer_width = "64")]
        {
            assert_eq!(super::planning_bytes::<f64>(usize::MAX), u64::MAX);
            let shape = [1 << 30, 1 << 29];
            assert!(Fft2::<f64>::with_threads(shape, 1).is_err());
            assert!(RealFft2::<f64>::with_threads(shape, 1).is_ok());
        }
    }

    fn direct(input: &[Complex<f64>], shape: [usize; 2], inverse: bool) -> Vec<Complex<f64>> {
        let sign = if inverse { 1.0 } else { -1.0 };
        (0..shape[0])
            .flat_map(|u| {
                (0..shape[1]).map(move |v| {
                    input
                        .iter()
                        .enumerate()
                        .map(|(index, &value)| {
                            let x = index / shape[1];
                            let y = index % shape[1];
                            let angle = sign
                                * 2.0
                                * std::f64::consts::PI
                                * ((u * x) as f64 / shape[0] as f64
                                    + (v * y) as f64 / shape[1] as f64);
                            value * Complex::new(angle.cos(), angle.sin())
                        })
                        .sum()
                })
            })
            .collect()
    }

    #[test]
    fn rectangular_odd_rank_two_transform_matches_direct_dft_and_roundtrip() {
        let shape = [3, 5];
        let initial: Vec<_> = (0..15)
            .map(|i| Complex::new(i as f64 / 7.0, (i % 4) as f64))
            .collect();
        let mut actual = initial.clone();
        let mut fft = Fft2::<f64>::with_threads(shape, 1).unwrap();
        fft.transform(&mut actual, false).unwrap();
        let expected = direct(&initial, shape, false);
        for (left, right) in actual.iter().zip(expected) {
            assert!((*left - right).norm() < 1e-11);
        }
        fft.transform(&mut actual, true).unwrap();
        for (left, right) in actual.iter().zip(initial) {
            assert!((*left / 15.0 - right).norm() < 1e-11);
        }
    }

    #[test]
    fn real_half_spectrum_matches_direct_dft_and_padded_roundtrip() {
        for shape in [[3, 5], [4, 6], [1, 1], [5, 4]] {
            let mut fft = RealFft2::<f64>::with_threads(shape, 1).unwrap();
            let stride = fft.real_row_stride();
            let initial: Vec<_> = (0..shape[0] * shape[1])
                .map(|i| Complex::new((i % 7) as f64 - 2.5, 0.0))
                .collect();
            let mut storage = vec![Complex::default(); fft.storage_len()];
            for x in 0..shape[0] {
                for y in 0..shape[1] {
                    let offset = x * stride + y;
                    let value = initial[x * shape[1] + y].re;
                    if offset.is_multiple_of(2) {
                        storage[offset / 2].re = value;
                    } else {
                        storage[offset / 2].im = value;
                    }
                }
            }
            fft.forward(&mut storage).unwrap();
            let expected = direct(&initial, shape, false);
            for x in 0..shape[0] {
                for y in 0..shape[1] / 2 + 1 {
                    assert!(
                        (storage[x * (stride / 2) + y] - expected[x * shape[1] + y]).norm() < 1e-10
                    );
                }
            }
            fft.inverse(&mut storage).unwrap();
            for x in 0..shape[0] {
                for y in 0..shape[1] {
                    let offset = x * stride + y;
                    let actual = if offset.is_multiple_of(2) {
                        storage[offset / 2].re
                    } else {
                        storage[offset / 2].im
                    };
                    assert!(
                        (actual / initial.len() as f64 - initial[x * shape[1] + y].re).abs()
                            < 1e-11
                    );
                }
            }
            assert_eq!(fft.forward(&mut []), Err(FftError::InvalidPlane));
        }
    }

    #[test]
    fn real_single_precision_plans_reuse_concurrently_without_complex_cache_alias() {
        let handles: Vec<_> = (0..4)
            .map(|_| {
                thread::spawn(|| {
                    let shape = [16, 18];
                    let mut fft = RealFft2::<f32>::with_threads(shape, 1).unwrap();
                    let mut storage = vec![Complex::<f32>::new(1.0, 1.0); fft.storage_len()];
                    fft.forward(&mut storage).unwrap();
                    assert!((storage[0].re - 288.0).abs() < 1e-4);
                    let retained = fft.fft.current.as_ref().unwrap().1.get().unwrap();
                    let mut another = RealFft2::<f32>::with_threads(shape, 1).unwrap();
                    another.inverse(&mut storage).unwrap();
                    assert!(Arc::ptr_eq(
                        &retained,
                        &another.fft.current.as_ref().unwrap().1.get().unwrap()
                    ));
                    for row in storage.chunks_exact(fft.real_row_stride() / 2) {
                        for value in &row[..shape[1] / 2] {
                            assert!((value.re / 288.0 - 1.0).abs() < 1e-5);
                            assert!((value.im / 288.0 - 1.0).abs() < 1e-5);
                        }
                    }
                    let mut complex = Fft2::<f32>::with_threads(shape, 1).unwrap();
                    let mut full = vec![Complex::<f32>::default(); 288];
                    complex.transform(&mut full, false).unwrap();
                    assert!(!Arc::ptr_eq(
                        &retained,
                        &complex.current.as_ref().unwrap().1.get().unwrap()
                    ));
                })
            })
            .collect();
        for handle in handles {
            handle.join().unwrap();
        }
    }

    #[test]
    fn single_precision_concurrent_new_array_execution() {
        let handles: Vec<_> = (0..4)
            .map(|_| {
                thread::spawn(|| {
                    let mut fft = Fft2::<f32>::with_threads([16, 18], 1).unwrap();
                    let mut plane: Vec<_> = (0..288)
                        .map(|i| Complex::new((i % 13) as f32, (i % 7) as f32))
                        .collect();
                    let initial = plane.clone();
                    fft.transform(&mut plane, false).unwrap();
                    fft.transform(&mut plane, true).unwrap();
                    for (a, b) in plane.iter().zip(initial) {
                        assert!((*a / 288.0 - b).norm() < 1e-4);
                    }
                })
            })
            .collect();
        for handle in handles {
            handle.join().unwrap();
        }
    }

    #[test]
    fn temporary_callers_reuse_a_measured_plan() {
        let mut plane = vec![Complex::<f64>::new(1.0, 0.0); 37 * 43];
        let mut first = Fft2::<f64>::with_threads([37, 43], 1).unwrap();
        first.transform(&mut plane, false).unwrap();
        let retained = first.current.as_ref().unwrap().1.get().unwrap();
        drop(first);
        let mut second = Fft2::<f64>::with_threads([37, 43], 1).unwrap();
        second.transform(&mut plane, true).unwrap();
        assert!(Arc::ptr_eq(
            &retained,
            &second.current.as_ref().unwrap().1.get().unwrap()
        ));
    }

    #[test]
    fn estimated_plan_matches_dft_and_does_not_alias_measured_cache() {
        let shape = [5, 7];
        let initial: Vec<_> = (0..35)
            .map(|i| Complex::new((i % 11) as f64 / 3.0, (i % 7) as f64 / 5.0))
            .collect();
        let mut actual = initial.clone();
        let mut fft = Fft2::<f64>::with_threads(shape, 1)
            .unwrap()
            .with_estimated_plan();
        fft.transform(&mut actual, false).unwrap();
        for (actual, expected) in actual.iter().zip(direct(&initial, shape, false)) {
            assert!((*actual - expected).norm() < 1e-10);
        }
        let estimated = fft.current.as_ref().unwrap().1.get().unwrap();
        fft.transform(&mut actual, true).unwrap();
        for (actual, expected) in actual.iter().zip(&initial) {
            assert!((*actual / 35.0 - expected).norm() < 1e-11);
        }
        let mut measured = Fft2::<f64>::with_threads(shape, 1).unwrap();
        measured.transform(&mut actual, false).unwrap();
        assert!(!Arc::ptr_eq(
            &estimated,
            &measured.current.as_ref().unwrap().1.get().unwrap()
        ));
        let mut reused = Fft2::<f64>::with_threads(shape, 1)
            .unwrap()
            .with_estimated_plan();
        reused.transform(&mut actual, true).unwrap();
        assert!(Arc::ptr_eq(
            &estimated,
            &reused.current.as_ref().unwrap().1.get().unwrap()
        ));
    }

    #[test]
    fn offset_new_array_uses_its_actual_alignment_class() {
        let mut storage: Vec<_> = (0..17)
            .map(|index| Complex::new(index as f32 / 3.0, (index % 5) as f32))
            .collect();
        let expected = storage[1..].to_vec();
        let mut fft = Fft2::<f32>::with_threads([4, 4], 1).unwrap();
        fft.transform(&mut storage[1..], false).unwrap();
        fft.transform(&mut storage[1..], true).unwrap();
        for (actual, expected) in storage[1..].iter().zip(expected) {
            assert!((*actual / 16.0 - expected).norm() < 1e-5);
        }
    }

    #[test]
    fn threaded_plan_roundtrips_without_a_backend_switch() {
        let shape = [32, 24];
        let mut plane: Vec<_> = (0..shape[0] * shape[1])
            .map(|index| Complex::new((index % 11) as f32, (index % 5) as f32))
            .collect();
        let expected = plane.clone();
        let mut fft = Fft2::<f32>::with_threads(shape, 2).unwrap();
        assert!(fft.owned);
        fft.transform(&mut plane, false).unwrap();
        fft.transform(&mut plane, true).unwrap();
        for (actual, expected) in plane.iter().zip(expected) {
            assert!((*actual / plane.len() as f32 - expected).norm() < 1e-4);
        }
    }

    #[test]
    fn batched_1d_row_and_column_transforms_match_2d_fft() {
        let [rows, cols] = [12, 16];
        let mut ref_plane = vec![Complex::<f64>::default(); rows * cols];
        // Populate only the wrapped top/bottom 2*h rows (inner = 4 -> h = 2).
        for y in [0, 1, rows - 2, rows - 1] {
            for x in 0..cols {
                ref_plane[y * cols + x] =
                    Complex::new(((x * 7 + y * 3) % 11) as f64 - 5.0, (x % 5) as f64 - 2.0);
            }
        }
        let mut sep_plane = ref_plane.clone();
        let mut fft2 = Fft2::<f64>::with_threads([rows, cols], 1)
            .unwrap()
            .with_estimated_plan();
        fft2.transform(&mut ref_plane, false).unwrap();

        let mut row_fft = Fft1Many::<f64>::with_threads(cols, 2, 1, cols, 1)
            .unwrap()
            .with_estimated_plan();
        row_fft
            .transform(&mut sep_plane[..2 * cols], false)
            .unwrap();
        row_fft
            .transform(&mut sep_plane[(rows - 2) * cols..], false)
            .unwrap();

        let mut col_fft = Fft1Many::<f64>::with_threads(rows, cols, cols, 1, 1)
            .unwrap()
            .with_estimated_plan();
        col_fft.transform(&mut sep_plane, false).unwrap();

        for (idx, (got, want)) in sep_plane.iter().zip(&ref_plane).enumerate() {
            assert!((*got - *want).norm() < 1e-11, "idx {idx}: {got} vs {want}");
        }
        assert_eq!(row_fft.transform_len(), cols);
        assert_eq!(row_fft.howmany(), 2);
        assert_eq!(col_fft.threads(), 1);
        assert!(Fft1Many::<f64>::with_threads(4, 2, 1, 3, 1).is_err());
        assert!(Fft1Many::<f64>::with_threads(4, 3, 2, 1, 1).is_err());
        assert!(Fft1Many::<f64>::with_threads(4, 0, 1, 4, 1).is_err());
    }

    #[test]
    fn batched_1d_overlap_validation_matches_exhaustive_index_set_oracle() {
        use std::collections::HashSet;

        // Explicit positive-stride collision that slipped past stride==1/dist==1 checks.
        assert_eq!(
            Fft1Many::<f64>::with_threads(4, 2, 2, 2, 1).unwrap_err(),
            FftError::InvalidShape
        );
        // Valid strided non-overlapping layouts are accepted and execute cleanly.
        for (len, howmany, stride, dist) in [(4, 2, 2, 1), (3, 3, 2, 3), (4, 1, 2, 2), (1, 4, 2, 2)]
        {
            let mut fft = Fft1Many::<f64>::with_threads(len, howmany, stride, dist, 1)
                .unwrap()
                .with_estimated_plan();
            let elements = (howmany - 1) * dist + (len - 1) * stride + 1;
            let mut buf: Vec<Complex<f64>> = (0..elements)
                .map(|i| Complex::new(i as f64 + 1.0, -(i as f64) * 0.5))
                .collect();
            let orig = buf.clone();
            fft.transform(&mut buf, false).unwrap();
            fft.transform(&mut buf, true).unwrap();
            for b in 0..howmany {
                for i in 0..len {
                    let idx = b * dist + i * stride;
                    assert!((buf[idx] / len as f64 - orig[idx]).norm() < 1e-11);
                }
            }
        }

        // Exhaustive oracle over all small positive parameter tuples.
        let mut seen = HashSet::new();
        for len in 1..=8usize {
            for howmany in 1..=8usize {
                for stride in 1..=8usize {
                    for dist in 1..=8usize {
                        seen.clear();
                        let mut overlaps = false;
                        'pairs: for b in 0..howmany {
                            for i in 0..len {
                                if !seen.insert(b * dist + i * stride) {
                                    overlaps = true;
                                    break 'pairs;
                                }
                            }
                        }
                        let res = Fft1Many::<f64>::with_threads(len, howmany, stride, dist, 1);
                        assert_eq!(
                            res.is_err(),
                            overlaps,
                            "len={len} howmany={howmany} stride={stride} dist={dist}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn all_valid_alignment_classes_plan_and_roundtrip_for_f64_and_f32() {
        fn verify_alignments<T: FftScalar + From<i8>>(
            offsets: usize,
            expected_classes: &[c_int],
            tol: f64,
            to_f64: impl Fn(Complex<T>) -> Complex<f64>,
        ) {
            let mut backing = vec![T::default(); 32 * 2 + offsets];
            let mut seen = std::collections::HashSet::new();
            for offset in 0..offsets {
                // SAFETY: `backing` holds >= 15 `Complex<T>` values from `offset`, aligned to `T`.
                let slice = unsafe {
                    std::slice::from_raw_parts_mut(
                        backing.as_mut_ptr().add(offset).cast::<Complex<T>>(),
                        15,
                    )
                };
                seen.insert(T::alignment(slice.as_mut_ptr()));
                for (i, slot) in slice.iter_mut().enumerate() {
                    *slot = Complex::new(T::from((i as i8) - 5), T::from((i % 5) as i8));
                }
                let orig = slice.to_vec();
                let mut fft2 = Fft2::<T>::with_threads([3, 5], 1)
                    .unwrap()
                    .with_estimated_plan();
                fft2.transform(slice, false).unwrap();
                fft2.transform(slice, true).unwrap();
                for (got, want) in slice.iter().zip(&orig) {
                    assert!((to_f64(*got) / 15.0 - to_f64(*want)).norm() < tol);
                }

                let mut many = Fft1Many::<T>::with_threads(5, 3, 1, 5, 1)
                    .unwrap()
                    .with_estimated_plan();
                slice.copy_from_slice(&orig);
                many.transform(slice, false).unwrap();
                many.transform(slice, true).unwrap();
                for (got, want) in slice.iter().zip(&orig) {
                    assert!((to_f64(*got) / 5.0 - to_f64(*want)).norm() < tol);
                }

                let mut rfft = RealFft2::<T>::with_threads([3, 5], 1)
                    .unwrap()
                    .with_estimated_plan();
                let rslice = &mut slice[..rfft.storage_len()];
                rslice.copy_from_slice(&orig[..rfft.storage_len()]);
                rfft.forward(rslice).unwrap();
                rfft.inverse(rslice).unwrap();
            }
            assert!(
                expected_classes.iter().all(|a| seen.contains(a)),
                "missing alignment classes: expected {expected_classes:?}, saw {seen:?}"
            );
        }

        verify_alignments::<f64>(4, &[0, 8], 1e-11, |z| z);
        verify_alignments::<f32>(8, &[0, 4, 8, 12], 1e-4, |z| {
            Complex::new(f64::from(z.re), f64::from(z.im))
        });
    }

    #[test]
    fn rejects_fftw_doubled_c_int_overflows_and_handles_zero_spectrum_len() {
        assert_eq!(RealFft2::<f64>::spectrum_len([0, 4]), Some(0));
        assert_eq!(RealFft2::<f64>::spectrum_len([4, 0]), Some(0));
        assert_eq!(RealFft2::<f64>::spectrum_len([0, 0]), Some(0));
        assert_eq!(RealFft2::<f64>::spectrum_len([usize::MAX, 2]), None);

        for cols in [i32::MAX as usize, (i32::MAX - 1) as usize] {
            assert_eq!(
                RealFft2::<f32>::with_threads([1, cols], 1).unwrap_err(),
                FftError::InvalidShape
            );
        }
        let half_max_plus_one = (i32::MAX as usize) / 2 + 1;
        for (h, s, d) in [
            (1, half_max_plus_one, 1),
            (1, 1, half_max_plus_one),
            (2, 1, half_max_plus_one),
        ] {
            assert_eq!(
                Fft1Many::<f32>::with_threads(1, h, s, d, 1).unwrap_err(),
                FftError::InvalidShape
            );
        }
        assert!(Fft1Many::<f32>::with_threads(1, 1, half_max_plus_one - 1, 1, 1).is_ok());

        let key = Key {
            shape: [64, 120_000],
            alignment: 0,
            threads: 1,
            kind: PlanKind::Complex1dMany {
                stride: 1,
                dist: 64,
            },
            estimate: true,
        };
        assert_eq!(key.cache_bytes(), PLAN_PAIR_BYTES);
    }

    #[test]
    fn real_fft_1d_axis_edges_nyquist_symmetry_and_nan_padding_invariance() {
        for shape in [[1, 5], [5, 1], [1, 6], [6, 1], [4, 5], [5, 6]] {
            let mut fft = RealFft2::<f64>::with_threads(shape, 1)
                .unwrap()
                .with_estimated_plan();
            let stride = fft.real_row_stride();
            let initial: Vec<_> = (0..shape[0] * shape[1])
                .map(|i| Complex::new(((i * 5 + 1) % 13) as f64 - 6.0, 0.0))
                .collect();
            let mut storage = vec![Complex::new(f64::NAN, f64::NAN); fft.storage_len()];
            for x in 0..shape[0] {
                for y in 0..shape[1] {
                    let offset = x * stride + y;
                    let value = initial[x * shape[1] + y].re;
                    if offset.is_multiple_of(2) {
                        storage[offset / 2].re = value;
                    } else {
                        storage[offset / 2].im = value;
                    }
                }
            }
            fft.forward(&mut storage).unwrap();
            let expected = direct(&initial, shape, false);
            let spec_cols = shape[1] / 2 + 1;
            for x in 0..shape[0] {
                for y in 0..spec_cols {
                    let got = storage[x * spec_cols + y];
                    assert!(got.re.is_finite() && got.im.is_finite());
                    assert!((got - expected[x * shape[1] + y]).norm() < 1e-10);
                }
            }
            assert!(storage[0].im.abs() < 1e-12);
            if shape[0].is_multiple_of(2) {
                assert!(storage[(shape[0] / 2) * spec_cols].im.abs() < 1e-12);
            }
            if shape[1].is_multiple_of(2) {
                assert!(storage[shape[1] / 2].im.abs() < 1e-12);
                if shape[0].is_multiple_of(2) {
                    assert!(storage[(shape[0] / 2) * spec_cols + shape[1] / 2].im.abs() < 1e-12);
                }
            }
            fft.inverse(&mut storage).unwrap();
            let norm = (shape[0] * shape[1]) as f64;
            for x in 0..shape[0] {
                for y in 0..shape[1] {
                    let offset = x * stride + y;
                    let actual = if offset.is_multiple_of(2) {
                        storage[offset / 2].re
                    } else {
                        storage[offset / 2].im
                    };
                    assert!((actual / norm - initial[x * shape[1] + y].re).abs() < 1e-11);
                }
            }
        }
    }
}
