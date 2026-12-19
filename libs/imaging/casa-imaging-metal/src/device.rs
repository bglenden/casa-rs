// SPDX-License-Identifier: LGPL-3.0-or-later
//! The process's Metal device, command queue and compiled kernels, and the
//! shared-memory buffers the host and device both address.

use std::ffi::c_void;
use std::ptr::NonNull;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering};

use casa_imaging_operator::{DeviceFailure, OperatorError};
use casa_numerics::cell_noise;
use objc2::rc::Retained;
use objc2::runtime::ProtocolObject;
use objc2_foundation::NSString;
use objc2_metal::{
    MTLBuffer, MTLCommandQueue, MTLCompileOptions, MTLComputePipelineState,
    MTLCreateSystemDefaultDevice, MTLDevice, MTLGPUFamily, MTLLanguageVersion, MTLLibrary,
    MTLResourceOptions,
};

const SOURCE: &str = include_str!("kernels.metal");

/// Threads per threadgroup; each serves one sample, or each SIMD group of it
/// does.
const THREADGROUP_THREADS: usize = 128;

/// One compiled kernel, its threadgroup size and SIMD width, and how many
/// samples a threadgroup serves when each SIMD group serves one.
pub(crate) struct Pipeline {
    pub state: Retained<ProtocolObject<dyn MTLComputePipelineState>>,
    pub threads: usize,
    pub width: usize,
    pub samples_per_group: usize,
}

/// The device, its queue and the kernels of the contract.
pub(crate) struct Device {
    pub device: Retained<ProtocolObject<dyn MTLDevice>>,
    pub queue: Retained<ProtocolObject<dyn MTLCommandQueue>>,
    pub max_tg_bytes: usize,
    pub spread: Pipeline,
    pub spread_single: Pipeline,
    pub spread_single_data_psf: Pipeline,
    pub predict: Pipeline,
    pub predict_single: Pipeline,
    pub residual: Pipeline,
    pub residual_single: Pipeline,
    pub native: Pipeline,
    /// The cell noise (`casa_numerics::cell_noise`).
    pub noise: Pipeline,
    pub fold: Pipeline,
}

// SAFETY: Metal documents `MTLDevice`, `MTLCommandQueue` and
// `MTLComputePipelineState` as thread-safe; command buffers made from the
// queue are created, encoded and committed by one thread at a time.
unsafe impl Send for Device {}
// SAFETY: as for `Send`.
unsafe impl Sync for Device {}

impl Device {
    /// The system default device with the kernels compiled, made once per
    /// process.
    pub(crate) fn shared() -> Result<&'static Self, OperatorError> {
        static SHARED: OnceLock<Option<Device>> = OnceLock::new();
        SHARED
            .get_or_init(|| objc2::rc::autoreleasepool(|_| Self::open()))
            .as_ref()
            .ok_or(OperatorError::Device(DeviceFailure::Unavailable))
    }

    /// Whether the system default device qualifies, without compiling the
    /// kernels; probed once per process.
    pub(crate) fn present() -> bool {
        static PRESENT: OnceLock<bool> = OnceLock::new();
        *PRESENT.get_or_init(|| {
            objc2::rc::autoreleasepool(|_| {
                MTLCreateSystemDefaultDevice().is_some_and(|device| qualifies(&device))
            })
        })
    }

    /// `None` when the device does not qualify ([`qualifies`]).
    fn open() -> Option<Self> {
        let device = MTLCreateSystemDefaultDevice()?;
        if !qualifies(&device) {
            return None;
        }
        let queue = device.newCommandQueue()?;
        let options = MTLCompileOptions::new();
        // The kernels use atomic_float, which needs Metal 3 even when the
        // calling application was linked against an older SDK.
        if options.languageVersion() < MTLLanguageVersion::Version3_0 {
            options.setLanguageVersion(MTLLanguageVersion::Version3_0);
        }
        #[allow(deprecated, reason = "the replacement `setMathMode` needs macOS 15")]
        options.setFastMathEnabled(false);
        // The contract's kernels and the cell noise, which the source of
        // `casa_numerics::cell_noise` defines beside its CPU draws. The
        // noise comes last: it turns contraction off from its start on.
        let source = format!("{SOURCE}\n{}", cell_noise::metal_source());
        let library = device
            .newLibraryWithSource_options_error(&NSString::from_str(&source), Some(&options))
            .unwrap_or_else(|error| {
                panic!("the bundled Metal kernels must compile on a Metal 3 device: {error}")
            });
        let pipeline = |name: &str| {
            let function = library
                .newFunctionWithName(&NSString::from_str(name))
                .unwrap_or_else(|| panic!("the bundled Metal kernels define {name}"));
            let state = device
                .newComputePipelineStateWithFunction_error(&function)
                .unwrap_or_else(|error| panic!("Metal pipeline {name}: {error}"));
            let width = state.threadExecutionWidth();
            let threads =
                THREADGROUP_THREADS.min(state.maxTotalThreadsPerThreadgroup()) / width * width;
            assert!(
                threads >= width,
                "a threadgroup holds at least one SIMD group"
            );
            Pipeline {
                samples_per_group: threads / width,
                threads,
                width,
                state,
            }
        };
        let max_tg_bytes = device.maxThreadgroupMemoryLength();
        Some(Self {
            max_tg_bytes,
            spread: pipeline("spread"),
            spread_single: pipeline("spread_single"),
            spread_single_data_psf: pipeline("spread_single_data_psf"),
            predict: pipeline("predict"),
            predict_single: pipeline("predict_single"),
            residual: pipeline("residual"),
            residual_single: pipeline("residual_single"),
            native: pipeline("native_model"),
            noise: pipeline(cell_noise::METAL_KERNEL),
            fold: pipeline("fold_grid"),
            device,
            queue,
        })
    }

    /// A zeroed buffer of at least `bytes` (never empty) in memory the host
    /// and the device share.
    pub(crate) fn buffer(&self, bytes: usize) -> Result<Buffer, OperatorError> {
        let length = bytes.max(16);
        let failure = OperatorError::Device(DeviceFailure::Allocation {
            bytes: length as u64,
        });
        if length > self.device.maxBufferLength() {
            return Err(failure);
        }
        let raw = self
            .device
            .newBufferWithLength_options(length, MTLResourceOptions::StorageModeShared)
            .ok_or(failure)?;
        // SAFETY: the buffer was just allocated with `length` bytes and no
        // command uses it yet.
        unsafe { raw.contents().cast::<u8>().as_ptr().write_bytes(0, length) };
        LIVE_BYTES.fetch_add(length as u64, Ordering::Relaxed);
        Ok(Buffer { raw, bytes: length })
    }
}

/// Bytes of every [`Buffer`] alive in the process.
static LIVE_BYTES: AtomicU64 = AtomicU64::new(0);

/// Bytes of every [`Buffer`] alive in the process now: what this crate
/// holds of the device's memory ([`crate::device_bytes`]).
pub(crate) fn live_bytes() -> u64 {
    LIVE_BYTES.load(Ordering::Relaxed)
}

/// Metal 3 (atomic `float` adds on device memory) and memory shared with
/// the host (the accumulators are shared-storage buffers the host reads in
/// place).
fn qualifies(device: &ProtocolObject<dyn MTLDevice>) -> bool {
    device.supportsFamily(MTLGPUFamily::Metal3) && device.hasUnifiedMemory()
}

/// A shared-storage Metal buffer.
pub(crate) struct Buffer {
    pub raw: Retained<ProtocolObject<dyn MTLBuffer>>,
    pub bytes: usize,
}

// SAFETY: `MTLBuffer` objects are thread-safe, and a command buffer retains
// those it binds. The host reaches the contents only through `&mut self`
// (writes) or `&self` (reads), never bytes a pending command writes: the
// backend waits for a slot's command before touching its buffers, appends
// to kernel tables only past the records in flight, and reaches a grid only
// through its `DeviceCells`, which wait for deferred work.
unsafe impl Send for Buffer {}
// SAFETY: as for `Send`.
unsafe impl Sync for Buffer {}

impl Drop for Buffer {
    fn drop(&mut self) {
        LIVE_BYTES.fetch_sub(self.bytes as u64, Ordering::Relaxed);
    }
}

impl Buffer {
    /// The contents as `len` values of `T`.
    pub(crate) fn slice<T: Copy>(&self, len: usize) -> &[T] {
        assert!(
            len * size_of::<T>() <= self.bytes,
            "buffer read past its end"
        );
        // SAFETY: the buffer holds `bytes` initialised bytes, aligned for
        // any `T` of this crate (Metal aligns buffers to at least 16 bytes),
        // and no pending command writes them (type invariant).
        unsafe { std::slice::from_raw_parts(self.raw.contents().cast::<T>().as_ptr(), len) }
    }

    /// The contents as `len` values of `T`, mutably.
    pub(crate) fn slice_mut<T: Copy>(&mut self, len: usize) -> &mut [T] {
        assert!(
            len * size_of::<T>() <= self.bytes,
            "buffer write past its end"
        );
        // SAFETY: as for `slice`; `&mut self` is the only host access.
        unsafe { std::slice::from_raw_parts_mut(self.raw.contents().cast::<T>().as_ptr(), len) }
    }

    /// Start of the contents.
    pub(crate) fn contents(&self) -> NonNull<c_void> {
        self.raw.contents()
    }
}
