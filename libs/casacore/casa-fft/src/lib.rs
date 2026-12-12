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

// Temporary product/analysis callers drop their Fft2 after each plane. Retain
// a small bounded set of measured plans rather than replanning every channel.
const CACHED_PLAN_PAIRS_PER_PRECISION: usize = 8;

/// The base C heap charge for a cached, single-threaded plan pair (twiddles
/// and buffers). Linux FFTW keeps over 1 MiB for a measured prime 8191²
/// real pair (#782); the macOS tests stay below 1 MiB.
pub const PLAN_PAIR_BYTES: usize = if cfg!(target_os = "linux") {
    2 << 20
} else {
    1 << 20
};

/// Retained FFTW cache allowance across both precisions. Each precision
/// has its own half. Long axes consume multiple slots and plans exceeding
/// that half are built for one execution only. Idle transforms do not pin
/// evicted entries. This excludes active calls (including FFTW execution
/// scratch of up to 256 KiB per buffered node) and explicitly owned plans.
pub const PLAN_CACHE_BYTES: usize = 2 * CACHED_PLAN_PAIRS_PER_PRECISION * PLAN_PAIR_BYTES;

/// The admitted C heap for one FFTW plan pair on `threads` threads,
/// which a transform that owns its plans charges
/// ([`Fft2::with_owned_plan`]). A threaded plan gives each thread's share
/// of the problem its own sub-plans and twiddles. Linux FFTW 3.3.10 kept
/// 0.84 MB for each thread and one more for the prime 8191² real pair (#780
/// review), so a pair is charged 1 MiB for each thread and one more (the
/// law `an_owned_threaded_plan_pair_keeps_at_most_its_bytes`).
#[must_use]
pub const fn plan_pair_bytes(threads: usize) -> usize {
    threads.saturating_add(1).saturating_mul(1 << 20)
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
#[doc(hidden)]
pub struct Key {
    shape: [usize; 2],
    alignment: c_int,
    threads: usize,
    real: bool,
    estimate: bool,
}

impl Key {
    fn cache_bytes(&self) -> usize {
        PLAN_PAIR_BYTES.max(long_axis_bytes(self.shape))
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

mod sealed {
    pub trait Sealed {}
    impl Sealed for f32 {}
    impl Sealed for f64 {}
}

/// The two supported FFTW scalar precisions. This trait is sealed.
pub trait FftScalar: sealed::Sealed + Copy + Default + Send + Sync + 'static {
    #[doc(hidden)]
    fn alignment(pointer: *mut Complex<Self>) -> c_int;
    #[doc(hidden)]
    unsafe fn plan(
        shape: [c_int; 2],
        pointer: *mut Complex<Self>,
        sign: c_int,
        flags: c_uint,
    ) -> *mut c_void;
    #[doc(hidden)]
    unsafe fn execute(plan: *mut c_void, pointer: *mut Complex<Self>);
    #[doc(hidden)]
    unsafe fn plan_real(
        shape: [c_int; 2],
        pointer: *mut Complex<Self>,
        inverse: bool,
        flags: c_uint,
    ) -> *mut c_void;
    #[doc(hidden)]
    unsafe fn execute_real(plan: *mut c_void, pointer: *mut Complex<Self>, inverse: bool);
    #[doc(hidden)]
    unsafe fn destroy(plan: *mut c_void);
    #[doc(hidden)]
    unsafe fn init_threads() -> c_int;
    #[doc(hidden)]
    unsafe fn set_threads(count: c_int);
    #[doc(hidden)]
    fn get_plan(key: Key, elements: usize) -> Result<Arc<Plans<Self>>, FftError>;
}

macro_rules! ffi {
    ($module:ident, $scalar:ty,
     $plan:literal, $execute:literal, $destroy:literal,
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

        impl FftScalar for $scalar {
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

#[doc(hidden)]
pub struct Plans<T: FftScalar> {
    forward: *mut c_void,
    inverse: *mut c_void,
    _precision: PhantomData<T>,
}

// FFTW explicitly permits concurrent new-array execution of one immutable plan.
unsafe impl<T: FftScalar> Send for Plans<T> {}
unsafe impl<T: FftScalar> Sync for Plans<T> {}

impl<T: FftScalar> Drop for Plans<T> {
    fn drop(&mut self) {
        let _guard = PLANNER.lock().expect("FFTW planner lock poisoned");
        // SAFETY: these owned plans have no remaining Arc execution owners.
        unsafe {
            T::destroy(self.forward);
            T::destroy(self.inverse);
        }
    }
}

impl<T: FftScalar> Plans<T> {
    fn create(key: Key, elements: usize) -> Result<Self, FftError> {
        let _guard = PLANNER.lock().expect("FFTW planner lock poisoned");
        let threads = c_int::try_from(key.threads).map_err(|_| FftError::InvalidThreads)?;
        // SAFETY: FFTW planner and global thread settings are serialized.
        if unsafe { T::init_threads() } == 0 {
            return Err(FftError::InvalidThreads);
        }
        // SAFETY: FFTW planner and global thread settings are serialized.
        unsafe { T::set_threads(threads) };
        let mut scratch = vec![Complex::<T>::default(); elements + ALIGNMENT_SLOTS];
        let pointer = (0..ALIGNMENT_SLOTS)
            .map(|offset| {
                // SAFETY: the allocation contains at least elements + ALIGNMENT_SLOTS entries.
                unsafe { scratch.as_mut_ptr().add(offset) }
            })
            .find(|&pointer| T::alignment(pointer) == key.alignment)
            .ok_or(FftError::PlanningFailed)?;
        let shape = key
            .shape
            .map(|extent| c_int::try_from(extent).expect("validated extent"));
        let flags = if key.estimate { ESTIMATE } else { MEASURE };
        // SAFETY: pointer addresses a writable scratch plane of the requested shape.
        let forward = unsafe {
            if key.real {
                T::plan_real(shape, pointer, false, flags)
            } else {
                T::plan(shape, pointer, FORWARD, flags)
            }
        };
        if forward.is_null() {
            return Err(FftError::PlanningFailed);
        }
        // SAFETY: the planner may overwrite scratch; it remains disposable.
        let inverse = unsafe {
            if key.real {
                T::plan_real(shape, pointer, true, flags)
            } else {
                T::plan(shape, pointer, BACKWARD, flags)
            }
        };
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
        let key = Key {
            shape: self.shape,
            alignment: T::alignment(pointer),
            threads: self.threads,
            real,
            estimate: self.estimate,
        };
        let held = self
            .current
            .as_ref()
            .filter(|(k, _)| *k == key)
            .and_then(|(_, handle)| handle.get());
        // Hold a strong reference through execution even if a concurrent
        // insertion evicts this key.
        let plans = if let Some(plans) = held {
            plans
        } else if self.owned {
            self.current = None;
            let plans = Arc::new(Plans::create(key, self.elements)?);
            self.current = Some((key, PlanHandle::Owned(Arc::clone(&plans))));
            plans
        } else {
            let plans = T::get_plan(key, self.elements)?;
            self.current = Some((key, PlanHandle::Cached(Arc::downgrade(&plans))));
            plans
        };
        let plan = if inverse {
            plans.inverse
        } else {
            plans.forward
        };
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
        let elements = Self::spectrum_len(shape).ok_or(FftError::InvalidShape)?;
        Ok(Self {
            fft: Fft2::for_storage(shape, threads, elements)?,
        })
    }

    /// Use FFTW's inexpensive planning policy for a bounded transform sequence.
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
}
