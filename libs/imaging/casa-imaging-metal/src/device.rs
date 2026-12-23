// SPDX-License-Identifier: LGPL-3.0-or-later
//! The process's Metal device, command queue and compiled kernels, and the
//! shared-memory buffers the host and device both address.

use std::collections::HashMap;
use std::ffi::c_void;
use std::ptr::NonNull;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, RwLock};

use casa_imaging_operator::{DeviceCapabilities, DeviceFailure, OperatorError};
use casa_numerics::cell_noise;
use objc2::rc::Retained;
use objc2::runtime::ProtocolObject;
use objc2_foundation::NSString;
use objc2_metal::{
    MTLBuffer, MTLCommandQueue, MTLCompileOptions, MTLComputePipelineState,
    MTLCreateSystemDefaultDevice, MTLDataType, MTLDevice, MTLFunctionConstantValues, MTLGPUFamily,
    MTLLanguageVersion, MTLLibrary, MTLResourceOptions,
};

const SOURCE: &str = concat!(
    include_str!("kernels/common.metal"),
    "\n",
    include_str!("kernels/spread.metal"),
    "\n",
    include_str!("kernels/predict_residual.metal"),
    "\n",
    include_str!("kernels/hot_tile.metal"),
    "\n",
    include_str!("kernels/svd22.metal"),
    "\n",
    include_str!("kernels/bin_tile.metal"),
);

/// Threads per threadgroup; each serves one sample, or each SIMD group of it
/// does.
const THREADGROUP_THREADS: usize = 128;

/// Specialized kernel entry point name.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum KernelKind {
    Spread,
    SpreadSingle,
    SpreadSingleTg40,
    SpreadSingleDataPsf,
    SpreadSingleDenseDataPsf,
    SpreadSingleDenseDataPsfTg32,
    SpreadSimdDataPsf,
    Predict,
    PredictSingle,
    Residual,
    ResidualSingle,
    PredictAndGridResidual,
    PredictAndGridResidualSingle,
    LinearCubeResidual,
    LinearCubeResidualSingle,
    SpreadSvd22,
    SpreadDataPsfSvd22,
    ResidualSvd22,
    PredictAndGridResidualSvd22,
    LinearCubeResidualSvd22,
    BinGatherUniqueLegs,
    Bin2x2LinearCubeResidual,
    Bin2x2SpreadT1,
    Bin2x2SpreadT2,
    Bin2x2DataPsfT1,
    Bin2x2DataPsfT2,
    Bin2x2ResidualT1,
    Bin2x2ResidualT2,
}

impl KernelKind {
    const fn function_name(self) -> &'static str {
        match self {
            Self::Spread => "spread",
            Self::SpreadSingle => "spread_single",
            Self::SpreadSingleTg40 => "spread_single_tg40",
            Self::SpreadSingleDataPsf => "spread_single_data_psf",
            Self::SpreadSingleDenseDataPsf => "spread_single_dense_data_psf",
            Self::SpreadSingleDenseDataPsfTg32 => "spread_single_dense_data_psf_tg32",
            Self::SpreadSimdDataPsf => "spread_simd_data_psf",
            Self::Predict => "predict",
            Self::PredictSingle => "predict_single",
            Self::Residual => "residual",
            Self::ResidualSingle => "residual_single",
            Self::PredictAndGridResidual => "predict_and_grid_residual",
            Self::PredictAndGridResidualSingle => "predict_and_grid_residual_single",
            Self::LinearCubeResidual => "linear_cube_residual",
            Self::LinearCubeResidualSingle => "linear_cube_residual_single",
            Self::SpreadSvd22 => "spread_svd22",
            Self::SpreadDataPsfSvd22 => "spread_data_psf_svd22",
            Self::ResidualSvd22 => "residual_svd22",
            Self::PredictAndGridResidualSvd22 => "predict_and_grid_residual_svd22",
            Self::LinearCubeResidualSvd22 => "linear_cube_residual_svd22",
            Self::BinGatherUniqueLegs => "bin_gather_unique_legs",
            Self::Bin2x2LinearCubeResidual => "bin2x2_8x8_linear_cube_residual",
            Self::Bin2x2SpreadT1 => "bin2x2_8x8_spread_t1",
            Self::Bin2x2SpreadT2 => "bin2x2_8x8_spread_t2",
            Self::Bin2x2DataPsfT1 => "bin2x2_8x8_data_psf_t1",
            Self::Bin2x2DataPsfT2 => "bin2x2_8x8_data_psf_t2",
            Self::Bin2x2ResidualT1 => "bin2x2_8x8_residual_t1",
            Self::Bin2x2ResidualT2 => "bin2x2_8x8_residual_t2",
        }
    }
}

/// Specialization key for MSL `[[function_constant]]` pipelines.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) struct PsoKey {
    pub kind: KernelKind,
    /// `1`, `4`, or `0` (dynamic `p.gpols`).
    pub gpols: u32,
    /// `1`, `2`, or `0` (dynamic `p.term_count`).
    pub nterms: u32,
    pub ramped: bool,
    pub half_plane: bool,
    /// True when `gpols == 1` and every Mueller table has at most one route,
    /// allowing SIMD-group spread kernels to use `simd_broadcast` registers
    /// without threadgroup `SimdSpreadState`.
    pub single_route: bool,
    /// True for carry-only signed 64-bit fixed-point accumulation (#991);
    /// false for TwoSum `atomic_float` fallback on non-finite/extreme inputs.
    pub fixed_point: bool,
    /// True for the 28-`u32`/cell interleaved fixed-point layout (`gpols == 4`,
    /// 2+3 terms); compiled out completely for all other PSOs.
    pub ilv28: bool,
    /// True to cache ramped CF taps in `threadgroup(2)` across
    /// `gather_simd -> spread` in `residual` and `predict_and_grid_residual`.
    pub cache_tap: bool,
    /// True for split `ilv4` (`data`) + `ilv6` (`psf`) fixed-point layout
    /// (`gpols == 1`, 2(+3) terms).
    pub ilv46: bool,
    /// True for 32-bit `uint` grid/model addressing (`grid_floats < 2^31`).
    pub uint_addr: bool,
    /// True to clip spread loops tightly to `[uv_clip_low, uv_clip_high)`.
    pub tiled: bool,
    /// True for symmetric `M=22` Eckart–Young Spheroidal SVD accumulation
    /// (`[[function_constant(11)]]`); false for all non-SVD PSOs.
    pub svd22: bool,
    /// True when `svd22` uses a dense `hi` buffer (`[[function_constant(12)]]`);
    /// false for the default `lo`-only + sparse `hi_hash` path.
    pub svd22_has_hi: bool,
    /// True when `residual_svd22` / `predict_and_grid_residual_svd22` read the
    /// pre-convolved `M = 22` forward model (`[[function_constant(13)]]`).
    pub svd22_model: bool,
    /// True when every dense CF table in `DeviceKernels` is packed into
    /// de-interleaved `16 × (hx + 1) × (hy + 1)` quarter-planes
    /// (`[[function_constant(14)]]`).
    pub quadrant_cf: bool,
}

impl PsoKey {
    #[allow(clippy::too_many_arguments)]
    pub(crate) const fn new(
        kind: KernelKind,
        gpols: u32,
        nterms: u32,
        ramped: bool,
        half_plane: bool,
        single_route: bool,
        fixed_point: bool,
        ilv28: bool,
        cache_tap: bool,
        ilv46: bool,
        uint_addr: bool,
        tiled: bool,
        svd22: bool,
        svd22_has_hi: bool,
        svd22_model: bool,
        quadrant_cf: bool,
    ) -> Self {
        let fc_gpols = match gpols {
            1 => 1,
            4 => 4,
            _ => 0,
        };
        let fc_nterms = match nterms {
            1 => 1,
            2 => 2,
            _ => 0,
        };
        let is_single_route = fc_gpols == 1 && single_route;
        let is_svd22 = fixed_point
            && svd22
            && matches!(
                kind,
                KernelKind::SpreadSvd22
                    | KernelKind::SpreadDataPsfSvd22
                    | KernelKind::ResidualSvd22
                    | KernelKind::PredictAndGridResidualSvd22
                    | KernelKind::LinearCubeResidualSvd22
            );
        let is_svd22_model = is_svd22
            && svd22_model
            && matches!(
                kind,
                KernelKind::ResidualSvd22
                    | KernelKind::PredictAndGridResidualSvd22
                    | KernelKind::LinearCubeResidualSvd22
            );
        Self {
            kind,
            gpols: fc_gpols,
            nterms: fc_nterms,
            ramped,
            half_plane,
            single_route: is_single_route,
            fixed_point,
            ilv28: fixed_point && ilv28,
            cache_tap: cache_tap
                && matches!(
                    kind,
                    KernelKind::Residual | KernelKind::PredictAndGridResidual
                ),
            ilv46: fixed_point && !ilv28 && is_single_route && ilv46,
            uint_addr,
            tiled,
            svd22: is_svd22,
            svd22_has_hi: is_svd22 && svd22_has_hi,
            svd22_model: is_svd22_model,
            quadrant_cf: quadrant_cf
                && !is_svd22
                && !matches!(kind, KernelKind::SpreadSingleDataPsf),
        }
    }
}

/// One compiled kernel, its threadgroup size and SIMD width, and how many
/// samples a threadgroup serves when each SIMD group serves one.
pub(crate) struct Pipeline {
    pub state: Retained<ProtocolObject<dyn MTLComputePipelineState>>,
    pub threads: usize,
    pub width: usize,
    pub samples_per_group: usize,
}

// SAFETY: `MTLComputePipelineState` is documented thread-safe by Metal.
unsafe impl Send for Pipeline {}
// SAFETY: as for `Send`.
unsafe impl Sync for Pipeline {}

/// The device, its queue, compiled library, specialized PSO cache, and fixed
/// kernels of the contract.
pub(crate) struct Device {
    pub device: Retained<ProtocolObject<dyn MTLDevice>>,
    pub queue: Retained<ProtocolObject<dyn MTLCommandQueue>>,
    library: Retained<ProtocolObject<dyn MTLLibrary>>,
    pipelines: RwLock<HashMap<PsoKey, Arc<Pipeline>>>,
    pub max_tg_bytes: usize,
    pub capabilities: DeviceCapabilities,
    pub native: Pipeline,
    /// The cell noise (`casa_numerics::cell_noise`).
    pub noise: Pipeline,
    pub fold: Pipeline,
    pub rescale_fp: Pipeline,
    pub publish_fp: Pipeline,
    pub fp_to_twosum: Pipeline,
    pub ilv28_to_twosum: Pipeline,
    pub ilv46_to_twosum: Pipeline,
    pub svd_post_convolve: Pipeline,
    pub svd_pre_convolve: Pipeline,
    pub svd_rescale: Pipeline,
    svd_tables: OnceLock<(Buffer, f32)>,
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

    /// Hardware capabilities of the qualifying system Metal device, probed
    /// once per process without compiling shaders.
    pub(crate) fn probe_capabilities() -> Option<DeviceCapabilities> {
        static PROBED: OnceLock<Option<DeviceCapabilities>> = OnceLock::new();
        *PROBED.get_or_init(|| {
            objc2::rc::autoreleasepool(|_| {
                let device = MTLCreateSystemDefaultDevice()?;
                qualifies(&device).then(|| capabilities_for(&device, 32))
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
            build_pipeline(&device, name, &function)
        };
        let max_tg_bytes = device.maxThreadgroupMemoryLength();
        let native = pipeline("native_model");
        let capabilities = capabilities_for(&device, native.width);
        Some(Self {
            max_tg_bytes,
            capabilities,
            native,
            noise: pipeline(cell_noise::METAL_KERNEL),
            fold: pipeline("fold_grid_tiles"),
            rescale_fp: pipeline("rescale_fixed_block"),
            publish_fp: pipeline("publish_fixed_to_f32"),
            fp_to_twosum: pipeline("fixed_to_twosum"),
            ilv28_to_twosum: pipeline("ilv28_to_twosum"),
            ilv46_to_twosum: pipeline("ilv46_to_twosum"),
            svd_post_convolve: pipeline("post_convolve_svd22"),
            svd_pre_convolve: pipeline("pre_convolve_svd22_model"),
            svd_rescale: pipeline("rescale_svd22_block"),
            svd_tables: OnceLock::new(),
            library,
            pipelines: RwLock::new(HashMap::new()),
            device,
            queue,
        })
    }

    /// Lazily build and upload the shared `M=22` Spheroidal SVD constant table
    /// (`Buffer` + sound bound ratio relative to `7×7` separable taps).
    pub(crate) fn svd_tables(&self) -> Result<(&Buffer, f32), OperatorError> {
        if let Some((buf, ratio)) = self.svd_tables.get() {
            return Ok((buf, *ratio));
        }
        let (table, ratio) = crate::backend::svd_grid::build_svd_tables_and_ratio();
        // Process-singleton immutable constant table (2,448 B) lives for the
        // process alongside `MTLLibrary` and PSOs, so it is excluded from
        // per-run `LIVE_BYTES` (`device_bytes()`).
        let mut buf = self.alloc_buffer(size_of_val(&table), false)?;
        buf.slice_mut::<crate::backend::svd_grid::SvdTablesGpu>(1)[0] = table;
        let (buf, ratio) = self.svd_tables.get_or_init(|| (buf, ratio));
        Ok((buf, *ratio))
    }

    /// Return (compiling and caching on first use) the specialized PSO for
    /// `key`.
    pub(crate) fn pipeline(&self, key: PsoKey) -> Arc<Pipeline> {
        if let Some(cached) = self
            .pipelines
            .read()
            .expect("metal pipeline cache poisoned")
            .get(&key)
        {
            return Arc::clone(cached);
        }
        let compiled = objc2::rc::autoreleasepool(|_| self.compile_specialized(key));
        let mut cache = self
            .pipelines
            .write()
            .expect("metal pipeline cache poisoned");
        Arc::clone(cache.entry(key).or_insert_with(|| Arc::new(compiled)))
    }

    fn compile_specialized(&self, key: PsoKey) -> Pipeline {
        let constants = MTLFunctionConstantValues::new();
        let gpols = key.gpols;
        let nterms = key.nterms;
        let ramped = key.ramped;
        let half_plane = key.half_plane;
        let single_route = key.single_route;
        let fixed_point = key.fixed_point;
        let ilv28 = key.ilv28;
        let cache_tap = key.cache_tap;
        let ilv46 = key.ilv46;
        let uint_addr = key.uint_addr;
        let tiled = key.tiled;
        let svd22 = key.svd22;
        let svd22_has_hi = key.svd22_has_hi;
        let svd22_model = key.svd22_model;
        let quadrant_cf = key.quadrant_cf;
        // SAFETY: each pointer refers to a stack value of the exact Metal type
        // matching `[[function_constant(0..=14)]]` in `kernels/common.metal`;
        // Metal copies the value during the call.
        unsafe {
            constants.setConstantValue_type_atIndex(
                NonNull::from(&gpols).cast(),
                MTLDataType::UInt,
                0,
            );
            constants.setConstantValue_type_atIndex(
                NonNull::from(&nterms).cast(),
                MTLDataType::UInt,
                1,
            );
            constants.setConstantValue_type_atIndex(
                NonNull::from(&ramped).cast(),
                MTLDataType::Bool,
                2,
            );
            constants.setConstantValue_type_atIndex(
                NonNull::from(&half_plane).cast(),
                MTLDataType::Bool,
                3,
            );
            constants.setConstantValue_type_atIndex(
                NonNull::from(&single_route).cast(),
                MTLDataType::Bool,
                4,
            );
            constants.setConstantValue_type_atIndex(
                NonNull::from(&fixed_point).cast(),
                MTLDataType::Bool,
                5,
            );
            constants.setConstantValue_type_atIndex(
                NonNull::from(&ilv28).cast(),
                MTLDataType::Bool,
                6,
            );
            constants.setConstantValue_type_atIndex(
                NonNull::from(&cache_tap).cast(),
                MTLDataType::Bool,
                7,
            );
            constants.setConstantValue_type_atIndex(
                NonNull::from(&ilv46).cast(),
                MTLDataType::Bool,
                8,
            );
            constants.setConstantValue_type_atIndex(
                NonNull::from(&uint_addr).cast(),
                MTLDataType::Bool,
                9,
            );
            constants.setConstantValue_type_atIndex(
                NonNull::from(&tiled).cast(),
                MTLDataType::Bool,
                10,
            );
            constants.setConstantValue_type_atIndex(
                NonNull::from(&svd22).cast(),
                MTLDataType::Bool,
                11,
            );
            constants.setConstantValue_type_atIndex(
                NonNull::from(&svd22_has_hi).cast(),
                MTLDataType::Bool,
                12,
            );
            constants.setConstantValue_type_atIndex(
                NonNull::from(&svd22_model).cast(),
                MTLDataType::Bool,
                13,
            );
            constants.setConstantValue_type_atIndex(
                NonNull::from(&quadrant_cf).cast(),
                MTLDataType::Bool,
                14,
            );
        }
        let name = key.kind.function_name();
        let function = self
            .library
            .newFunctionWithName_constantValues_error(&NSString::from_str(name), &constants)
            .unwrap_or_else(|error| panic!("Metal specialized function {name} ({key:?}): {error}"));
        build_pipeline(&self.device, name, &function)
    }

    /// A zeroed buffer of at least `bytes` (never empty) in memory the host
    /// and the device share.
    pub(crate) fn buffer(&self, bytes: usize) -> Result<Buffer, OperatorError> {
        self.alloc_buffer(bytes, true)
    }

    fn alloc_buffer(&self, bytes: usize, tracked: bool) -> Result<Buffer, OperatorError> {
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
        if tracked {
            LIVE_BYTES.fetch_add(length as u64, Ordering::Relaxed);
        }
        Ok(Buffer {
            raw,
            bytes: length,
            tracked,
        })
    }
}

/// Compile a compute pipeline state from an `MTLFunction` and query its
/// threadgroup geometry.
pub(crate) fn build_pipeline_for_device(
    device: &ProtocolObject<dyn MTLDevice>,
    name: &str,
    function: &ProtocolObject<dyn objc2_metal::MTLFunction>,
) -> Pipeline {
    build_pipeline(device, name, function)
}

/// Compile a compute pipeline state from an `MTLFunction` and query its
/// threadgroup geometry.
fn build_pipeline(
    device: &ProtocolObject<dyn MTLDevice>,
    name: &str,
    function: &ProtocolObject<dyn objc2_metal::MTLFunction>,
) -> Pipeline {
    let state = device
        .newComputePipelineStateWithFunction_error(function)
        .unwrap_or_else(|error| panic!("Metal pipeline {name}: {error}"));
    let width = state.threadExecutionWidth();
    let threads = THREADGROUP_THREADS.min(state.maxTotalThreadsPerThreadgroup()) / width * width;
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

/// Derive effective SLC/L2 atomic grid residency capacity from the Metal
/// GPU family and tier (Apple9 M3/M4+ Dynamic Caching vs Apple7/8 M1/M2).
fn detect_slc_bytes(device: &ProtocolObject<dyn MTLDevice>) -> u64 {
    let name = device.name().to_string();
    let is_ultra = name.contains("Ultra");
    let is_max = name.contains("Max");
    let is_pro = name.contains("Pro");
    if device.supportsFamily(MTLGPUFamily::Apple9) {
        if is_ultra {
            96 << 20
        } else if is_max {
            64 << 20
        } else if is_pro {
            48 << 20
        } else {
            32 << 20
        }
    } else if device.supportsFamily(MTLGPUFamily::Apple7) {
        if is_ultra {
            64 << 20
        } else if is_max {
            48 << 20
        } else if is_pro {
            24 << 20
        } else {
            16 << 20
        }
    } else {
        16 << 20
    }
}

fn capabilities_for(
    device: &ProtocolObject<dyn MTLDevice>,
    simd_width: usize,
) -> DeviceCapabilities {
    DeviceCapabilities {
        unified_memory: device.hasUnifiedMemory(),
        max_working_set_bytes: device.recommendedMaxWorkingSetSize(),
        max_buffer_bytes: device.maxBufferLength() as u64,
        slc_bytes: detect_slc_bytes(device),
        max_threadgroup_bytes: device.maxThreadgroupMemoryLength(),
        simd_width,
        max_sub_samples: crate::MAX_SUB,
        max_single_lane_taps: crate::backend::THREAD_TAPS,
        max_pols: crate::records::MAX_POLS,
        max_terms: crate::records::MAX_TERMS,
        supports_direct_fill: true,
        supports_svd22: true,
    }
}

/// A shared-storage Metal buffer.
pub(crate) struct Buffer {
    pub raw: Retained<ProtocolObject<dyn MTLBuffer>>,
    pub bytes: usize,
    tracked: bool,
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
        if self.tracked {
            LIVE_BYTES.fetch_sub(self.bytes as u64, Ordering::Relaxed);
        }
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
