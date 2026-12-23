// SPDX-License-Identifier: LGPL-3.0-or-later
//! Backend-agnostic GPU portability seam, hardware capability formulas, and
//! zero-cost direct-ring/staged DMA lease traits.
//!
//! All traits in this module sit on the dependency boundary between
//! `casa-imaging-runtime` (execution) and concrete GPU backends such as
//! `casa-imaging-metal` or future CUDA/Vulkan backends (`docs/architecture.md`
//! imaging code rule 7). Concrete associated types allow `casa-imaging-runtime`
//! to monomorphize direct-ring slice writes with zero per-sample dynamic
//! dispatch and zero copies on Apple Silicon unified memory while still
//! supporting non-mappable discrete GPUs through explicit staged host↔device
//! DMA leases.

use std::convert::Infallible;
use std::marker::PhantomData;

pub use casa_numerics::cell_noise::{
    MetalNoiseRow as DeviceNoiseRow, MetalNoiseTerm as DeviceNoiseTerm,
};
use num_complex::Complex32;

use crate::accumulator::{AccumulatorLayout, GridAccumulator, Mode, ModeSet};
use crate::backend::{GridBackend, PreparedModelGrids, Work};
use crate::convolution::ConvolutionFunctionSet;
use crate::error::{DeviceFailure, OperatorError};
use crate::geometry::CellLocation;
use crate::native::{DeviceNativeCells, NO_CELL};
use crate::operator::{ModelImages, ModelPrescale, NormalImages};
use crate::sample::{CfKey, Placement, SampleBlock};
use crate::wstack::{WStackPlan, WStackSampleStore};

/// The `tracing` target emitted by GPU backends and source streams when stage
/// timing is enabled.
pub const DEVICE_STAGE_TIMING: &str = "casa_imaging::metal_stage_timing";

/// Host parallel loop callback: invokes `body(index)` for each `0..count`.
pub type ParallelFor<'a> = &'a (dyn Fn(usize, &(dyn Fn(usize) + Sync)) + Sync);

/// Two pre-scaled output-plane forward gathers for one placed sample of a
/// fused linear-cube residual pass ([`DeviceGridBackend::linear_cube_residual`]).
///
/// Packed to 32 bytes: `freq_delta` stores `ν_p / ν_sample - 1.0` in `f32`
/// (preserving `u * (1.0 + f64::from(delta))` accuracy), `plane` uses
/// `u16::MAX` ([`Self::UNUSED_PLANE`]) for unused legs, and `cf_group` packs
/// `CfKey::group` in bits `0..15` with `prediction_w_positive` in bit `15`
/// ([`Self::W_POSITIVE_FLAG`]) for kernel sets where `cube == 0` and
/// `w_plane == 0`.
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct LinearCubePair {
    /// `ν_p / ν_sample − 1.0` (`axis.centre_hz(plane) / sample_hz − 1.0`) for each leg.
    pub freq_delta: [f32; 2],
    /// Complex factor `β_p · e^{i(φ_sample − φ_p)}` (`[re, im]`) for each leg.
    pub alpha: [[f32; 2]; 2],
    /// Output-plane index on the operator's spectral axis
    /// ([`Self::UNUSED_PLANE`] when unused).
    pub plane: [u16; 2],
    /// Forward convolution-function group (`bits 0..15`) and
    /// `prediction_w_positive` ([`Self::W_POSITIVE_FLAG`], bit `15`).
    pub cf_group: [u16; 2],
}

impl Default for LinearCubePair {
    fn default() -> Self {
        Self {
            freq_delta: [0.0; 2],
            alpha: [[0.0; 2]; 2],
            plane: [Self::UNUSED_PLANE; 2],
            cf_group: [0; 2],
        }
    }
}

impl LinearCubePair {
    /// Sentinel value stored in [`Self::plane`] for an unused leg.
    pub const UNUSED_PLANE: u16 = u16::MAX;
    /// Bit 15 in [`Self::cf_group`] carrying `prediction_w_positive`.
    pub const W_POSITIVE_FLAG: u16 = 0x8000;
    /// Mask extracting `CfKey::group` from [`Self::cf_group`].
    pub const CF_GROUP_MASK: u16 = 0x7fff;

    /// Pack one leg if `plane < u16::MAX` and `cf` fits the 15-bit group field
    /// with `cube == 0 && w_plane == 0`.
    #[must_use]
    pub const fn pack_leg(
        plane: u32,
        freq_scale: f64,
        alpha: [f32; 2],
        cf: CfKey,
        w_positive: bool,
    ) -> Option<(f32, [f32; 2], u16, u16)> {
        if plane >= Self::UNUSED_PLANE as u32
            || cf.cube != 0
            || cf.w_plane != 0
            || cf.group > Self::CF_GROUP_MASK
        {
            return None;
        }
        let delta = (freq_scale - 1.0) as f32;
        let cf_word = cf.group | if w_positive { Self::W_POSITIVE_FLAG } else { 0 };
        Some((delta, alpha, plane as u16, cf_word))
    }

    /// Output-plane index for `leg`, or [`NO_CELL`] if unused.
    #[must_use]
    pub const fn plane_index(self, leg: usize) -> u32 {
        let p = self.plane[leg];
        if p == Self::UNUSED_PLANE {
            NO_CELL
        } else {
            p as u32
        }
    }

    /// Forward convolution-function key reconstructed for `leg`.
    #[must_use]
    pub const fn cf_key(self, leg: usize) -> CfKey {
        CfKey::new(self.cf_group[leg] & Self::CF_GROUP_MASK, 0)
    }

    /// Whether `leg` predicts with `w > 0`.
    #[must_use]
    pub const fn w_positive(self, leg: usize) -> bool {
        (self.cf_group[leg] & Self::W_POSITIVE_FLAG) != 0
    }

    /// Reconstructed `ν_p / ν_sample` scale factor in `f64` for `leg`.
    #[must_use]
    pub fn freq_scale(self, leg: usize) -> f64 {
        1.0 + f64::from(self.freq_delta[leg])
    }
}

const _: () = assert!(size_of::<LinearCubePair>() == 32);

/// Target operation for [`DeviceGridBackend::begin_direct_fill`].
pub enum DirectFillWork<'a> {
    /// Fused `Mode::Data` and `Mode::Psf` spread into `acc`.
    DataPsf {
        /// Destination accumulator.
        acc: &'a mut GridAccumulator,
    },
    /// Single-mode `Mode::Data` or `Mode::Psf` spread into `acc`.
    Grid {
        /// Spread mode (`Mode::Data` or `Mode::Psf`; `Mode::Weight` returns `None`).
        mode: Mode,
        /// Destination accumulator.
        acc: &'a mut GridAccumulator,
    },
    /// Fused predict-subtract-spread residual (`residual_out == None`).
    Residual {
        /// Prepared model grids.
        model: &'a PreparedModelGrids,
        /// Destination accumulator.
        acc: &'a mut GridAccumulator,
    },
    /// Fused 2-plane linear-cube residual spread.
    LinearCubeResidual {
        /// Single-term prepared model grids.
        model: &'a PreparedModelGrids,
        /// Single-term destination accumulator.
        acc: &'a mut GridAccumulator,
    },
}

/// Memory caps for `M = 22` Spheroidal SVD accumulation derived from
/// [`DeviceCapabilities::svd_memory_caps`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SvdMemoryCaps {
    /// Cap on the hot `lo` accumulator buffer for multi-term layouts (`6 GiB` on M4).
    pub lo_cap: u64,
    /// Cap on `Dense { terms: 1 }` cube `lo` buffers (`2 GiB` on M4).
    pub cube_grid_cap: u64,
    /// Cap on `lo + sparse hi_hash` SVD buffers (`6.5 GiB` on M4).
    pub total_cap: u64,
    /// Cap on one pre-convolved `M = 22` forward model buffer (`2 GiB` on M4).
    pub model_cap: u64,
    /// Cap on `lo + dense hi` promotion (`8 GiB` on M4).
    pub dense_hi_total_cap: u64,
}

/// Hardware capabilities and memory-hierarchy parameters reported by a GPU
/// gridding backend.
///
/// Explicit capability/cost formulas derive UV-tile dimensions, SLC-residency
/// thresholds, `svd22` minimum grid size and memory ceilings, direct-fill
/// thresholds, and multi-domain working-set budgets from these hardware
/// properties, preserving exact Apple M4 operating points while scaling cleanly
/// on smaller-SLC/RAM Apple Silicon (such as 24 GB M2) and discrete GPUs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DeviceCapabilities {
    /// Whether host and device share coherent unified memory (zero-copy mapped
    /// buffers on Apple Silicon; `false` on non-mappable discrete GPUs).
    pub unified_memory: bool,
    /// Recommended maximum device working-set size in bytes (`MTLDevice`
    /// `recommendedMaxWorkingSetSize` or discrete VRAM capacity).
    pub max_working_set_bytes: u64,
    /// Maximum single buffer allocation in bytes (`maxBufferLength`).
    pub max_buffer_bytes: u64,
    /// Effective last-level / system-level cache (SLC / GPU L2) capacity in
    /// bytes available to GPU atomic grid scatter traffic.
    pub slc_bytes: u64,
    /// Maximum threadgroup / shared-memory allocation per workgroup in bytes.
    pub max_threadgroup_bytes: usize,
    /// Execution SIMD / warp / subgroup width in lanes.
    pub simd_width: usize,
    /// Maximum samples accepted in one ring sub-block / staged transfer lease.
    pub max_sub_samples: usize,
    /// Maximum kernel taps per cell served by a single-lane thread kernel.
    pub max_single_lane_taps: usize,
    /// Maximum visibility/grid polarizations supported by device kernels.
    pub max_pols: usize,
    /// Maximum terms per mode supported by device kernels.
    pub max_terms: usize,
    /// Whether the backend supports direct-to-ring-slot host placement
    /// (zero-copy mapped ring on unified memory or staged DMA lease on
    /// discrete GPUs).
    pub supports_direct_fill: bool,
    /// Whether the backend implements symmetric `M = 22` Spheroidal SVD
    /// cell-major accumulation.
    pub supports_svd22: bool,
}

const fn isqrt_u64(n: u64) -> u64 {
    if n < 2 {
        return n;
    }
    let mut x = 1_u64 << ((64 - n.leading_zeros()).div_ceil(2));
    loop {
        let next = (x + n / x) / 2;
        if next >= x {
            return x;
        }
        x = next;
    }
}

const fn min_u64(a: u64, b: u64) -> u64 {
    if a < b { a } else { b }
}

impl DeviceCapabilities {
    /// Reference Apple M4 (32 GiB unified RAM, `32 MiB` effective SLC,
    /// `32 KiB` threadgroup memory, `32`-wide SIMD) capability profile.
    pub const APPLE_M4_REFERENCE: Self = Self {
        unified_memory: true,
        max_working_set_bytes: (32_u64 << 30) * 2 / 3,
        max_buffer_bytes: 16_u64 << 30,
        slc_bytes: 32 << 20,
        max_threadgroup_bytes: 32 << 10,
        simd_width: 32,
        max_sub_samples: 65_536,
        max_single_lane_taps: 81,
        max_pols: 4,
        max_terms: 16,
        supports_direct_fill: true,
        supports_svd22: true,
    };

    /// Synthesize unified-memory capabilities from a pinned host memory budget
    /// (used when evaluating availability against synthetic hosts on platforms
    /// without a live device).
    #[must_use]
    pub const fn from_host_memory(host_memory_bytes: u64) -> Self {
        let ws = (host_memory_bytes / 3).saturating_mul(2);
        let slc_bytes = if host_memory_bytes >= (30_u64 << 30) {
            32 << 20
        } else if host_memory_bytes >= (16_u64 << 30) {
            16 << 20
        } else {
            8 << 20
        };
        Self {
            max_working_set_bytes: ws,
            slc_bytes,
            ..Self::APPLE_M4_REFERENCE
        }
    }

    /// Per-plane active `lo` accumulator byte threshold above which
    /// large-support gridding activates UV-tiling and disables `FC_CACHE_TAP`
    /// and `FC_ILV46` (`slc_bytes`: `32 MiB` on M4, `16 MiB` on M2).
    #[must_use]
    pub const fn tile_threshold_bytes(&self) -> u64 {
        self.slc_bytes
    }

    /// Square UV-tile side length in complex cells sized so one tile's
    /// active 2-term complex `lo + hi` working set (`32 B/cell × 4×` cache
    /// headroom = `128 B/cell`) fits inside `slc_bytes`, floored to a
    /// `64`-cell alignment in `[128, 1024]` (`512` on `32 MiB` M4 SLC, `320`
    /// on `16 MiB` M2 SLC, `128` on `4 MiB` discrete L2).
    #[must_use]
    pub const fn uv_tile_dim(&self) -> u32 {
        const REF_CELL_BYTES_WITH_HEADROOM: u64 = 128;
        const ALIGN: u64 = 64;
        let cells = self.slc_bytes / REF_CELL_BYTES_WITH_HEADROOM;
        let raw_side = isqrt_u64(cells);
        let aligned = (raw_side / ALIGN) * ALIGN;
        if aligned < 128 {
            128
        } else if aligned > 1024 {
            1024
        } else {
            aligned as u32
        }
    }

    /// Minimum full-plane-equivalent tile cell count before symmetric
    /// `M = 22` Spheroidal SVD cell-major accumulation beats direct `7×7`
    /// `ilv28` scatter (`28 u32 = 112 B/cell` `lo` working set).
    ///
    /// Direct `ilv28` begins spilling atomic scatter out of SLC once
    /// `cells * 112 B > 3/4 * slc_bytes`. Rounding the side up to `16` cells
    /// in `[128, 1024]` yields `480² = 230,400` on `32 MiB` M4 SLC and
    /// `336² = 112,896` on `16 MiB` M2 SLC.
    #[must_use]
    pub const fn svd_min_cells(&self) -> usize {
        const ILV28_LO_BYTES_PER_CELL: u64 = 28 * 4;
        const ALIGN: u64 = 16;
        let target_bytes = (self.slc_bytes / 4).saturating_mul(3);
        let raw_side = isqrt_u64(target_bytes / ILV28_LO_BYTES_PER_CELL);
        let aligned = raw_side.div_ceil(ALIGN).saturating_mul(ALIGN);
        let side = if aligned < 128 {
            128
        } else if aligned > 1024 {
            1024
        } else {
            aligned as usize
        };
        side * side
    }

    /// Minimum full-plane-equivalent accumulator bytes before non-fused
    /// direct-to-ring placement beats `SampleBuffer` staging.
    ///
    /// Unified-memory grids smaller than `slc_bytes / 2` stay wholly
    /// SLC-resident so `SampleBuffer` batching wins (`16 MiB` on M4, `8 MiB`
    /// on M2). Discrete GPUs (`!unified_memory`) benefit from writing straight
    /// into pinned DMA staging leases at any grid size (`0`).
    #[must_use]
    pub const fn direct_fill_min_acc_bytes(&self) -> u64 {
        if self.unified_memory {
            self.slc_bytes / 2
        } else {
            0
        }
    }

    /// Minimum samples in a large-support table bucket before 25-way
    /// `(table, fine)` sub-bucketing (`128 * simd_width`; `4096` for 32-wide
    /// SIMD).
    #[must_use]
    pub const fn fine_bucket_min_len(&self) -> usize {
        let width = if self.simd_width == 0 {
            32
        } else {
            self.simd_width
        };
        width.saturating_mul(128)
    }

    /// Per-SIMD-group threadgroup memory budget for `FC_CACHE_TAP`
    /// (`max_threadgroup_bytes / 8`, preserving 4 SIMD groups/threadgroup
    /// occupancy; `4 KiB` on Apple Silicon's `32 KiB` threadgroup memory).
    #[must_use]
    pub const fn tap_cache_per_simd_bytes(&self) -> usize {
        self.max_threadgroup_bytes / 8
    }

    /// Memory caps for `M = 22` Spheroidal SVD scaled by
    /// `max_working_set_bytes` and `max_buffer_bytes` and bounded by validated
    /// 32 GiB M4 upper limits (`6 GiB` lo, `2 GiB` cube/model, `6.5 GiB`
    /// sparse total, `8 GiB` dense-hi promotion).
    #[must_use]
    pub const fn svd_memory_caps(&self) -> SvdMemoryCaps {
        const MAX_LO: u64 = 6 << 30;
        const MAX_CUBE: u64 = 2 << 30;
        const MAX_TOTAL: u64 = (13_u64 << 30) / 2;
        const MAX_MODEL: u64 = 2 << 30;
        const MAX_DENSE_HI: u64 = 8 << 30;
        let ws = self.max_working_set_bytes;
        let mb = self.max_buffer_bytes;
        let lo_cap = min_u64(min_u64((ws / 10).saturating_mul(3), MAX_LO), mb);
        let cube_grid_cap = min_u64(min_u64(ws / 10, MAX_CUBE), mb);
        let total_cap = min_u64(lo_cap.saturating_add(512 << 20), MAX_TOTAL);
        let model_cap = min_u64(min_u64(ws / 10, MAX_MODEL), mb);
        let dense_hi_total_cap = min_u64((ws / 5).saturating_mul(2), MAX_DENSE_HI);
        SvdMemoryCaps {
            lo_cap,
            cube_grid_cap,
            total_cap,
            model_cap,
            dense_hi_total_cap,
        }
    }

    /// Maximum simultaneous multi-domain device working-set bytes admitted by
    /// automatic GPU routing (`max_working_set_bytes / 2`).
    #[must_use]
    pub const fn multi_domain_working_set_budget(&self) -> u64 {
        self.max_working_set_bytes / 2
    }
}

/// Runtime specialization and UV-tiling knobs derived from
/// [`DeviceCapabilities`], overridable in tests without environment variables.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DeviceTuning {
    /// Square UV-tile side length in complex cells (`0` disables UV-tiling).
    pub tile_dim: u32,
    /// Minimum per-plane active `lo` byte size before UV-tiling activates
    /// (and above which `FC_CACHE_TAP` / `FC_ILV46` stay off). Setting `0`
    /// also permits UV-tiling on separable grids in tests.
    pub tile_threshold_bytes: u64,
    /// Minimum samples in a large-support table bucket before `(table, fine)`
    /// sub-bucketing (`usize::MAX` disables sub-bucketing).
    pub fine_bucket_min_len: usize,
    /// Enable `threadgroup float2` CF-tap caching in `residual` and
    /// `predict_and_grid_residual` (`FC_CACHE_TAP`).
    pub enable_cache_tap: bool,
    /// Enable 28-`u32`/cell interleaved fixed-point layout for `gpols == 4`,
    /// `2(+3)`-term separable grids (`FC_ILV28`).
    pub enable_ilv28: bool,
    /// Enable split `ilv4` (`data`) + `ilv6` (`psf`) cell-interleaved layout
    /// for `gpols == 1`, `2(+3)`-term fixed-point grids (`FC_ILV46`).
    pub enable_ilv46: bool,
    /// Enable 32-bit `uint` grid addressing when `grid_floats < 2^31`
    /// (`FC_UINT_ADDR`).
    pub enable_uint_addr: bool,
    /// Enable symmetric `M=22` Eckart–Young Spheroidal SVD SIMD-group
    /// cell-major accumulation and GPU 2D post-convolution (`FC_SVD22`).
    pub enable_svd_spheroidal: bool,
    /// Minimum per-plane tile cell count before `svd22` activates.
    pub svd_min_cells: usize,
}

impl DeviceTuning {
    /// Derive default tuning parameters from `capabilities` using explicit
    /// hardware capability/cost formulas.
    #[must_use]
    pub const fn from_capabilities(capabilities: DeviceCapabilities) -> Self {
        Self {
            tile_dim: capabilities.uv_tile_dim(),
            tile_threshold_bytes: capabilities.tile_threshold_bytes(),
            fine_bucket_min_len: capabilities.fine_bucket_min_len(),
            enable_cache_tap: true,
            enable_ilv28: true,
            enable_ilv46: true,
            enable_uint_addr: true,
            enable_svd_spheroidal: capabilities.supports_svd22,
            svd_min_cells: capabilities.svd_min_cells(),
        }
    }
}

impl Default for DeviceTuning {
    fn default() -> Self {
        Self::from_capabilities(DeviceCapabilities::APPLE_M4_REFERENCE)
    }
}

/// Object-safe capability and memory-accounting contract for a GPU gridding
/// backend, used by runtime admission (`WaveDemand`, `BlockPredictor`,
/// availability) without naming any concrete device crate.
///
/// Justified by imaging code rule 7 in `docs/architecture.md`: separates
/// `casa-imaging-runtime` from concrete device backends (`casa-imaging-metal`
/// and future CUDA/Vulkan backends) across the crate dependency boundary.
pub trait DeviceAccounting: Send + Sync {
    /// Hardware capabilities of the active device, or `None` when no suitable
    /// device is present on this host.
    fn capabilities(&self) -> Option<DeviceCapabilities>;

    /// Whether a qualifying device is available on this host.
    fn is_available(&self) -> bool {
        self.capabilities().is_some()
    }

    /// Capabilities used for planning/accounting even on hosts without a live
    /// device (defaults to [`Self::capabilities`] or
    /// [`DeviceCapabilities::APPLE_M4_REFERENCE`]).
    fn planning_capabilities(&self) -> DeviceCapabilities {
        self.capabilities()
            .unwrap_or(DeviceCapabilities::APPLE_M4_REFERENCE)
    }

    /// Upper-bound device + host memory one shared kernel store holds for `cf`.
    fn kernel_bytes(&self, cf: &dyn ConvolutionFunctionSet) -> u64;

    /// Upper-bound host + device memory one backend's ring holds for blocks of
    /// `npol` visibility polarizations.
    fn ring_bytes(&self, npol: usize) -> u64;

    /// Device memory one native-prediction batch of `samples` samples of
    /// `npol` polarizations holds.
    fn batch_bytes(&self, npol: usize, samples: usize) -> u64;

    /// Extra device + host fold/tracking bytes an accumulator for `layout`
    /// holds beyond its primary `Complex32` cells.
    fn accumulator_extra_bytes(&self, layout: &AccumulatorLayout) -> u64;

    /// Initial extra device bytes for `svd22` accumulation on `(cf, layout)`,
    /// or `0` when ineligible or unsupported.
    fn svd_extra_bytes(&self, cf: &dyn ConvolutionFunctionSet, layout: &AccumulatorLayout) -> u64;

    /// Extra device bytes for a pre-convolved `M = 22` forward model on
    /// `(cf, acc_layout, model_layout)`, or `0` when ineligible or unsupported.
    fn svd_model_extra_bytes(
        &self,
        cf: &dyn ConvolutionFunctionSet,
        acc_layout: &AccumulatorLayout,
        model_layout: &AccumulatorLayout,
    ) -> u64;

    /// Device memory held for on-device cell noise of at most `rows` rows and
    /// `terms` terms.
    fn noise_bytes(&self, rows: usize, terms: usize) -> u64;

    /// Host record size of one backend instance (`size_of::<Backend>()`).
    fn backend_record_bytes(&self) -> usize {
        0
    }

    /// Conservative host scratch bytes retained across direct-fill dispatches
    /// on a grid of `grid_shape` with `planes`, `gpols`, `terms` across
    /// `workers` worker slices.
    fn direct_fill_scratch_bytes(
        &self,
        grid_shape: [usize; 2],
        planes: usize,
        gpols: usize,
        terms: usize,
        workers: usize,
    ) -> u64;

    /// Host staging bytes needed to read back `cells` native prediction cells
    /// to the host (`0` on unified memory where host reads mapped cells in
    /// place; `cells * size_of::<Complex32>()` on non-mappable discrete GPUs).
    fn native_readback_staging_bytes(&self, cells: usize) -> u64 {
        if self.planning_capabilities().unified_memory {
            0
        } else {
            (cells * size_of::<Complex32>()) as u64
        }
    }

    /// Peak device + staging working-set bytes a [`DeviceWStacker`] for `plan`
    /// and `modes` holds while streaming one `w`-layer at a time (`0` when the
    /// driver does not accelerate W-stacking).
    fn wstack_layer_bytes(&self, _plan: &WStackPlan, _modes: ModeSet) -> u64 {
        0
    }
}

/// Backend-agnostic widefield W-stacking (`wgridder`) device executor.
///
/// Justified by imaging code rule 7 in `docs/architecture.md`: separates
/// `casa-imaging-runtime` from concrete GPU crates (`casa-imaging-metal` and
/// future CUDA/Vulkan backends) while allowing streaming 1-layer GPU 2D FFT
/// and threadgroup-tiled ES gridding/degridding.
pub trait DeviceWStacker: Send {
    /// Grid `Data` and/or `Psf` from `store` into [`NormalImages`].
    ///
    /// # Errors
    ///
    /// Returns [`OperatorError`] on invalid input or device/FFT failure.
    fn grid_data_psf(
        &mut self,
        store: &WStackSampleStore,
        modes: ModeSet,
    ) -> Result<NormalImages, OperatorError>;

    /// Predict model visibilities in the shifted `n - n_mid` folded frame into
    /// a vector indexed by `[orig_index * gpols + gpol]`.
    ///
    /// # Errors
    ///
    /// Returns [`OperatorError`] on model shape mismatch or device/FFT failure.
    fn predict_shifted(
        &mut self,
        store: &WStackSampleStore,
        model: &ModelImages,
        prescale: ModelPrescale<'_>,
    ) -> Result<Vec<Complex32>, OperatorError>;

    /// Predict model visibilities and grid residual visibilities, optionally
    /// returning the shifted folded predictions for `savemodel='modelcolumn'`.
    ///
    /// # Errors
    ///
    /// Returns [`OperatorError`] on model shape mismatch or device/FFT failure.
    fn predict_and_grid_residual(
        &mut self,
        store: &WStackSampleStore,
        model: &ModelImages,
        prescale: ModelPrescale<'_>,
        modes: ModeSet,
        return_predictions: bool,
    ) -> Result<(NormalImages, Option<Vec<Complex32>>), OperatorError>;

    /// Total device + staging bytes currently held by this executor.
    fn device_bytes(&self) -> u64;
}

/// Shared uploaded convolution-function store on a device, cloneable across
/// owners and predictors of one pass.
///
/// Justified by imaging code rule 7 in `docs/architecture.md` (crate
/// dependency boundary between `casa-imaging-runtime` and GPU backends).
pub trait DeviceKernelStore: Clone + Send + Sync {
    /// Device + host bytes currently held for uploaded kernel cells.
    fn bytes_held(&self) -> u64;
}

/// Disjoint per-worker slice backed by a reserved [`DirectRingLease`]
/// (mapped unified-memory ring buffers on Apple Silicon, or pinned host DMA
/// staging buffers on non-mappable discrete GPUs).
///
/// Monomorphized through [`DirectRingLease::Slice`] so per-sample writes incur
/// zero dynamic dispatch and zero copies on unified memory.
///
/// Justified by imaging code rule 7 in `docs/architecture.md` (crate
/// dependency boundary between `casa-imaging-runtime` and GPU backends).
pub trait DirectFillSlice: Send {
    /// Total sample capacity reserved for this slice.
    fn capacity(&self) -> usize;

    /// Number of in-bounds samples written to this slice so far.
    fn written(&self) -> usize;

    /// Remaining sample slots before this slice is full.
    fn remaining(&self) -> usize;

    /// Prepare and write one standard (`Data`, `Psf`, `DataPsf`, or `Residual`)
    /// sample directly into the reserved ring slot or staging buffer.
    fn push_standard(
        &mut self,
        placement: &Placement,
        located: Option<CellLocation>,
        values: &[Complex32],
        weights: &[f32],
    ) -> bool;

    /// Hint that a new baseline row is starting on a linear-cube direct fill so
    /// the slice may cache per-plane model cell locations across channels of
    /// that row without repeating `GridGeometry::locate`.
    #[inline]
    fn begin_linear_row(&mut self) {}

    /// Prepare and write one 2-plane linear-cube residual sample directly into
    /// the reserved ring slot or staging buffer.
    fn push_linear_cube(
        &mut self,
        placement: &Placement,
        located: Option<CellLocation>,
        pair: &LinearCubePair,
        values: &[Complex32],
        weights: &[f32],
    ) -> bool;

    /// Flush buffered per-slice metadata and return written sample count.
    fn finish(self) -> usize;
}

/// Reserved ring-slot / DMA staging lease allowing worker threads to place
/// samples directly without intermediate `SampleBuffer` allocations.
///
/// Justified by imaging code rule 7 in `docs/architecture.md` (crate
/// dependency boundary between `casa-imaging-runtime` and GPU backends).
pub trait DirectRingLease<'a>: Sized {
    /// Reusable host scratch across dispatches.
    type Scratch: Send + Default;
    /// Concrete disjoint worker slice type (monomorphized per backend).
    type Slice<'s>: DirectFillSlice + 's
    where
        Self: 's;

    /// Maximum samples reserved in this ring slot.
    fn capacity(&self) -> usize;

    /// Visibility polarization count per sample.
    fn npol(&self) -> usize;

    /// Whether this lease accepts linear-cube pairs.
    fn is_linear_cube(&self) -> bool;

    /// Split the reserved lease into `slice_count` disjoint `Send` worker
    /// slices.
    fn slices_mut<'s>(
        &'s mut self,
        slice_count: usize,
        scratch: &'s mut Self::Scratch,
    ) -> Vec<Self::Slice<'s>>;

    /// Merge per-slice metadata, commit any staged host→device DMA transfer,
    /// and dispatch the reserved ring slot on the device.
    ///
    /// # Errors
    ///
    /// Returns [`OperatorError::Device`] on device failure.
    fn commit(self, scratch: &mut Self::Scratch) -> Result<(), OperatorError>;
}

/// Full execution contract for a GPU gridding/prediction backend instance
/// (one owner or predictor in a pass).
///
/// Justified by imaging code rule 7 in `docs/architecture.md` (crate
/// dependency boundary between `casa-imaging-runtime` and GPU backends).
pub trait DeviceGridBackend: GridBackend + Send {
    /// Opaque handle to a committed device command for point-in-time waiting.
    type CommandToken: Clone + Send;
    /// Reusable host scratch for [`Self::begin_direct_fill`].
    type DirectScratch: Send + Default;
    /// Concrete reserved ring/DMA lease returned by [`Self::begin_direct_fill`].
    type DirectLease<'a>: DirectRingLease<'a, Scratch = Self::DirectScratch>
    where
        Self: 'a;

    /// Update the admitted `svd22` device-byte budget for subsequent dispatches.
    fn set_svd_budget(&mut self, bytes: Option<u64>);

    /// Drain pending GPU work, clear deferred fold/publish tracking, and zero
    /// every accumulator in `accumulators`.
    ///
    /// # Errors
    ///
    /// Returns [`OperatorError::Device`] if an earlier deferred dispatch failed.
    fn reset_accumulators(
        &mut self,
        accumulators: &mut [GridAccumulator],
    ) -> Result<(), OperatorError>;

    /// Flush deferred folds/publishes and wait for every in-flight device
    /// command to finish.
    ///
    /// # Errors
    ///
    /// Returns [`OperatorError::Device`] on device failure.
    fn complete(&mut self) -> Result<(), OperatorError>;

    /// Handle to the chronologically latest command committed by this backend.
    fn last_command_token(&self) -> Option<Self::CommandToken>;

    /// Wait for `token` (and all earlier commands on the queue) to finish
    /// without waiting for later commands.
    ///
    /// # Errors
    ///
    /// Returns [`OperatorError::Device`] when `token` failed on the device.
    fn wait_command_token(&mut self, token: Self::CommandToken) -> Result<(), OperatorError>;

    /// Zero the first `len` complex elements of `cells` on the device queue.
    ///
    /// # Errors
    ///
    /// Returns [`OperatorError::Device`] on device failure.
    fn zero_native_cells(
        &mut self,
        cells: &DeviceNativeCells,
        len: usize,
    ) -> Result<(), OperatorError>;

    /// Obtain a host-readable slice of the first `len` elements of `cells`
    /// after the caller has waited for device commands writing `cells`.
    ///
    /// Unified-memory backends borrow directly with zero copies (leaving
    /// `staging` untouched); non-mappable discrete GPUs perform an explicit
    /// device→host DMA transfer into `staging`.
    ///
    /// # Errors
    ///
    /// Returns [`OperatorError::Device`] if a staged transfer fails.
    fn read_native_cells<'s>(
        &self,
        cells: &'s DeviceNativeCells,
        len: usize,
        staging: &'s mut Vec<Complex32>,
    ) -> Result<&'s [Complex32], OperatorError>;

    /// Obtain a host-mutable slice of the first `len` elements of `cells`
    /// after waiting for device commands accessing `cells`.
    ///
    /// Unified-memory backends borrow directly with zero copies; non-mappable
    /// discrete GPUs perform an explicit device→host DMA transfer into
    /// `staging`.
    ///
    /// # Errors
    ///
    /// Returns [`OperatorError::Device`] if a staged transfer fails.
    fn read_native_cells_mut<'s>(
        &self,
        cells: &'s mut DeviceNativeCells,
        len: usize,
        staging: &'s mut Vec<Complex32>,
    ) -> Result<&'s mut [Complex32], OperatorError>;

    /// Copy `out.len()` elements of `cells` into host slice `out` after
    /// waiting for device commands writing `cells`.
    ///
    /// # Errors
    ///
    /// Returns [`OperatorError::Device`] if a staged transfer fails.
    fn copy_native_cells_to_host(
        &self,
        cells: &DeviceNativeCells,
        out: &mut [Complex32],
    ) -> Result<(), OperatorError>;

    /// Add deterministic cell noise `terms` to the first `rows.len()` rows of
    /// `cells` (`channels × correlations` per row) on the device.
    ///
    /// # Errors
    ///
    /// Returns [`OperatorError::Device`] on device failure.
    fn add_cell_noise(
        &mut self,
        cells: &DeviceNativeCells,
        rows: &[DeviceNoiseRow],
        terms: &[DeviceNoiseTerm],
        shape: (usize, usize),
    ) -> Result<(), OperatorError>;

    /// Apply `work` across `parts` taken in order, optionally fanning host
    /// record preparation across `parallel`.
    ///
    /// # Errors
    ///
    /// Returns [`OperatorError`] on invalid input or device failure.
    fn apply_parts_parallel(
        &mut self,
        parts: &[SampleBlock<'_>],
        cf: &dyn ConvolutionFunctionSet,
        work: Work<'_>,
        parallel: Option<ParallelFor<'_>>,
    ) -> Result<(), OperatorError>;

    /// Fused `Mode::Data` + `Mode::Psf` spread over `parts`.
    ///
    /// # Errors
    ///
    /// Returns [`OperatorError`] on invalid input or device failure.
    fn apply_data_and_psf_parts(
        &mut self,
        parts: &[SampleBlock<'_>],
        cf: &dyn ConvolutionFunctionSet,
        acc: &mut GridAccumulator,
        parallel: Option<ParallelFor<'_>>,
    ) -> Result<(), OperatorError>;

    /// Single-pass predict-and-grid-residual writing raw predictions into
    /// `predicted_out` at `cell_indices`.
    ///
    /// # Errors
    ///
    /// Returns [`OperatorError`] on invalid input or device failure.
    #[allow(clippy::too_many_arguments)]
    fn predict_and_grid_residual(
        &mut self,
        parts: &[SampleBlock<'_>],
        cell_indices: &[&[u32]],
        cf: &dyn ConvolutionFunctionSet,
        model: &PreparedModelGrids,
        acc: &mut GridAccumulator,
        predicted_out: &DeviceNativeCells,
        parallel: Option<ParallelFor<'_>>,
    ) -> Result<(), OperatorError>;

    /// Fused 2-plane linear-cube residual spread over `parts` and
    /// `linear_pairs`.
    ///
    /// # Errors
    ///
    /// Returns [`OperatorError`] on invalid input or device failure.
    #[allow(clippy::too_many_arguments)]
    fn linear_cube_residual(
        &mut self,
        parts: &[SampleBlock<'_>],
        linear_pairs: &[&[LinearCubePair]],
        cf: &dyn ConvolutionFunctionSet,
        model: &PreparedModelGrids,
        acc: &mut GridAccumulator,
        parallel: Option<ParallelFor<'_>>,
    ) -> Result<(), OperatorError>;

    /// Reserve a direct-to-ring-slot (or staged host→device DMA) lease for
    /// at most `max_samples` samples, or return `Ok(None)` when ineligible.
    ///
    /// # Errors
    ///
    /// Returns [`OperatorError::Device`] on allocation or prior command failure.
    fn begin_direct_fill<'a>(
        &'a mut self,
        cf: &'a dyn ConvolutionFunctionSet,
        work: DirectFillWork<'a>,
        max_samples: usize,
    ) -> Result<Option<Self::DirectLease<'a>>, OperatorError>;
}

/// Concrete device-backend driver wired from the application composition layer
/// (`casa-imaging`) into generic `casa-imaging-runtime`.
///
/// Justified by imaging code rule 7 in `docs/architecture.md`: separates
/// `casa-imaging-runtime` from concrete GPU crates (`casa-imaging-metal`,
/// future CUDA/Vulkan backends, and non-mappable discrete-GPU test drivers).
pub trait DeviceDriver: DeviceAccounting + Send + Sync {
    /// Shared kernel store type for this backend.
    type Kernels: DeviceKernelStore;
    /// Command token type for this backend.
    type CommandToken: Clone + Send;
    /// Reusable direct-fill host scratch type for this backend.
    type DirectScratch: Send + Default;
    /// Per-owner/predictor backend type for this driver.
    type Backend: DeviceGridBackend<CommandToken = Self::CommandToken, DirectScratch = Self::DirectScratch>;

    /// Create a shared device kernel store for `cf`.
    ///
    /// # Errors
    ///
    /// Returns [`OperatorError::Device`] when no device is available or
    /// allocation fails.
    fn create_kernels(
        &self,
        cf: &dyn ConvolutionFunctionSet,
    ) -> Result<Self::Kernels, OperatorError>;

    /// Create a device backend sharing `kernels`, optionally logging stage
    /// timing and deferring grid completion.
    ///
    /// # Errors
    ///
    /// Returns [`OperatorError::Device`] on device failure.
    fn create_backend(
        &self,
        kernels: &Self::Kernels,
        stage_timing: bool,
        defer_grid: bool,
    ) -> Result<Self::Backend, OperatorError>;

    /// Allocate a zeroed device accumulator for `layout`.
    ///
    /// # Errors
    ///
    /// Returns [`OperatorError::Device`] on device failure.
    fn create_accumulator(
        &self,
        layout: AccumulatorLayout,
    ) -> Result<GridAccumulator, OperatorError>;

    /// Allocate `len` zeroed native prediction cells in device memory.
    ///
    /// # Errors
    ///
    /// Returns [`OperatorError::Device`] on device failure.
    fn create_native_cells(&self, len: usize) -> Result<DeviceNativeCells, OperatorError>;

    /// Create a device-accelerated widefield W-stacking executor for `plan`,
    /// or `Ok(None)` when this driver does not accelerate W-stacking (caller
    /// falls back to [`crate::CpuWStacker`]).
    ///
    /// # Errors
    ///
    /// Returns [`OperatorError::Device`] on device initialization failure.
    fn create_wstacker(
        &self,
        _plan: &WStackPlan,
        _fft_threads: usize,
        _stage_timing: bool,
    ) -> Result<Option<Box<dyn DeviceWStacker>>, OperatorError> {
        Ok(None)
    }
}

/// Zero-sized placeholder [`DeviceDriver`] for CPU-only execution paths that
/// never construct a GPU backend.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoDeviceDriver;

/// Uninhabited kernel store for [`NoDeviceDriver`].
#[derive(Clone)]
pub struct NoDeviceKernels(Infallible);

/// Uninhabited command token for [`NoDeviceDriver`].
#[derive(Clone)]
pub struct NoDeviceCommandToken(Infallible);

/// Empty direct-fill scratch for [`NoDeviceDriver`].
#[derive(Default)]
pub struct NoDeviceDirectScratch;

/// Uninhabited direct-fill slice for [`NoDeviceDriver`].
pub struct NoDeviceDirectSlice<'a>(Infallible, PhantomData<&'a mut ()>);

/// Uninhabited direct-fill lease for [`NoDeviceDriver`].
pub struct NoDeviceDirectLease<'a>(Infallible, PhantomData<&'a mut ()>);

/// Uninhabited device backend for [`NoDeviceDriver`].
pub struct NoDeviceBackend(Infallible);

impl DeviceKernelStore for NoDeviceKernels {
    fn bytes_held(&self) -> u64 {
        match self.0 {}
    }
}

impl DirectFillSlice for NoDeviceDirectSlice<'_> {
    fn capacity(&self) -> usize {
        match self.0 {}
    }
    fn written(&self) -> usize {
        match self.0 {}
    }
    fn remaining(&self) -> usize {
        match self.0 {}
    }
    fn push_standard(
        &mut self,
        _: &Placement,
        _: Option<CellLocation>,
        _: &[Complex32],
        _: &[f32],
    ) -> bool {
        match self.0 {}
    }
    fn push_linear_cube(
        &mut self,
        _: &Placement,
        _: Option<CellLocation>,
        _: &LinearCubePair,
        _: &[Complex32],
        _: &[f32],
    ) -> bool {
        match self.0 {}
    }
    fn finish(self) -> usize {
        match self.0 {}
    }
}

impl<'a> DirectRingLease<'a> for NoDeviceDirectLease<'a> {
    type Scratch = NoDeviceDirectScratch;
    type Slice<'s>
        = NoDeviceDirectSlice<'s>
    where
        Self: 's;

    fn capacity(&self) -> usize {
        match self.0 {}
    }
    fn npol(&self) -> usize {
        match self.0 {}
    }
    fn is_linear_cube(&self) -> bool {
        match self.0 {}
    }
    fn slices_mut<'s>(&'s mut self, _: usize, _: &'s mut Self::Scratch) -> Vec<Self::Slice<'s>> {
        match self.0 {}
    }
    fn commit(self, _: &mut Self::Scratch) -> Result<(), OperatorError> {
        match self.0 {}
    }
}

impl GridBackend for NoDeviceBackend {
    fn apply(
        &mut self,
        _: &SampleBlock<'_>,
        _: &dyn ConvolutionFunctionSet,
        _: Work<'_>,
    ) -> Result<(), OperatorError> {
        match self.0 {}
    }
}

impl DeviceGridBackend for NoDeviceBackend {
    type CommandToken = NoDeviceCommandToken;
    type DirectScratch = NoDeviceDirectScratch;
    type DirectLease<'a>
        = NoDeviceDirectLease<'a>
    where
        Self: 'a;

    fn set_svd_budget(&mut self, _: Option<u64>) {
        match self.0 {}
    }
    fn reset_accumulators(&mut self, _: &mut [GridAccumulator]) -> Result<(), OperatorError> {
        match self.0 {}
    }
    fn complete(&mut self) -> Result<(), OperatorError> {
        match self.0 {}
    }
    fn last_command_token(&self) -> Option<Self::CommandToken> {
        match self.0 {}
    }
    fn wait_command_token(&mut self, token: Self::CommandToken) -> Result<(), OperatorError> {
        match token.0 {}
    }
    fn zero_native_cells(&mut self, _: &DeviceNativeCells, _: usize) -> Result<(), OperatorError> {
        match self.0 {}
    }
    fn read_native_cells<'s>(
        &self,
        _: &'s DeviceNativeCells,
        _: usize,
        _: &'s mut Vec<Complex32>,
    ) -> Result<&'s [Complex32], OperatorError> {
        match self.0 {}
    }
    fn read_native_cells_mut<'s>(
        &self,
        _: &'s mut DeviceNativeCells,
        _: usize,
        _: &'s mut Vec<Complex32>,
    ) -> Result<&'s mut [Complex32], OperatorError> {
        match self.0 {}
    }
    fn copy_native_cells_to_host(
        &self,
        _: &DeviceNativeCells,
        _: &mut [Complex32],
    ) -> Result<(), OperatorError> {
        match self.0 {}
    }
    fn add_cell_noise(
        &mut self,
        _: &DeviceNativeCells,
        _: &[DeviceNoiseRow],
        _: &[DeviceNoiseTerm],
        _: (usize, usize),
    ) -> Result<(), OperatorError> {
        match self.0 {}
    }
    fn apply_parts_parallel(
        &mut self,
        _: &[SampleBlock<'_>],
        _: &dyn ConvolutionFunctionSet,
        _: Work<'_>,
        _: Option<ParallelFor<'_>>,
    ) -> Result<(), OperatorError> {
        match self.0 {}
    }
    fn apply_data_and_psf_parts(
        &mut self,
        _: &[SampleBlock<'_>],
        _: &dyn ConvolutionFunctionSet,
        _: &mut GridAccumulator,
        _: Option<ParallelFor<'_>>,
    ) -> Result<(), OperatorError> {
        match self.0 {}
    }
    fn predict_and_grid_residual(
        &mut self,
        _: &[SampleBlock<'_>],
        _: &[&[u32]],
        _: &dyn ConvolutionFunctionSet,
        _: &PreparedModelGrids,
        _: &mut GridAccumulator,
        _: &DeviceNativeCells,
        _: Option<ParallelFor<'_>>,
    ) -> Result<(), OperatorError> {
        match self.0 {}
    }
    fn linear_cube_residual(
        &mut self,
        _: &[SampleBlock<'_>],
        _: &[&[LinearCubePair]],
        _: &dyn ConvolutionFunctionSet,
        _: &PreparedModelGrids,
        _: &mut GridAccumulator,
        _: Option<ParallelFor<'_>>,
    ) -> Result<(), OperatorError> {
        match self.0 {}
    }
    fn begin_direct_fill<'a>(
        &'a mut self,
        _: &'a dyn ConvolutionFunctionSet,
        _: DirectFillWork<'a>,
        _: usize,
    ) -> Result<Option<Self::DirectLease<'a>>, OperatorError> {
        match self.0 {}
    }
}

impl DeviceAccounting for NoDeviceDriver {
    fn capabilities(&self) -> Option<DeviceCapabilities> {
        None
    }
    fn kernel_bytes(&self, _: &dyn ConvolutionFunctionSet) -> u64 {
        0
    }
    fn ring_bytes(&self, _: usize) -> u64 {
        0
    }
    fn batch_bytes(&self, _: usize, _: usize) -> u64 {
        0
    }
    fn accumulator_extra_bytes(&self, _: &AccumulatorLayout) -> u64 {
        0
    }
    fn svd_extra_bytes(&self, _: &dyn ConvolutionFunctionSet, _: &AccumulatorLayout) -> u64 {
        0
    }
    fn svd_model_extra_bytes(
        &self,
        _: &dyn ConvolutionFunctionSet,
        _: &AccumulatorLayout,
        _: &AccumulatorLayout,
    ) -> u64 {
        0
    }
    fn noise_bytes(&self, _: usize, _: usize) -> u64 {
        0
    }
    fn direct_fill_scratch_bytes(
        &self,
        _: [usize; 2],
        _: usize,
        _: usize,
        _: usize,
        _: usize,
    ) -> u64 {
        0
    }
}

impl DeviceDriver for NoDeviceDriver {
    type Kernels = NoDeviceKernels;
    type CommandToken = NoDeviceCommandToken;
    type DirectScratch = NoDeviceDirectScratch;
    type Backend = NoDeviceBackend;

    fn create_kernels(
        &self,
        _: &dyn ConvolutionFunctionSet,
    ) -> Result<Self::Kernels, OperatorError> {
        Err(OperatorError::Device(DeviceFailure::Unavailable))
    }

    fn create_backend(
        &self,
        _: &Self::Kernels,
        _: bool,
        _: bool,
    ) -> Result<Self::Backend, OperatorError> {
        Err(OperatorError::Device(DeviceFailure::Unavailable))
    }

    fn create_accumulator(&self, _: AccumulatorLayout) -> Result<GridAccumulator, OperatorError> {
        Err(OperatorError::Device(DeviceFailure::Unavailable))
    }

    fn create_native_cells(&self, _: usize) -> Result<DeviceNativeCells, OperatorError> {
        Err(OperatorError::Device(DeviceFailure::Unavailable))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn apple_m4_capability_formulas_preserve_exact_operating_points() {
        let m4 = DeviceCapabilities::APPLE_M4_REFERENCE;
        let tuning = DeviceTuning::from_capabilities(m4);
        assert_eq!(tuning.tile_threshold_bytes, 32 << 20);
        assert_eq!(tuning.tile_dim, 512);
        assert_eq!(tuning.svd_min_cells, 480 * 480);
        assert_eq!(tuning.fine_bucket_min_len, 4096);
        assert!(tuning.enable_svd_spheroidal);
        assert_eq!(m4.direct_fill_min_acc_bytes(), 16 << 20);
        assert_eq!(m4.tap_cache_per_simd_bytes(), 4096);
        let caps = m4.svd_memory_caps();
        assert_eq!(caps.lo_cap, 6 << 30);
        assert_eq!(caps.cube_grid_cap, 2 << 30);
        assert_eq!(caps.total_cap, (13_u64 << 30) / 2);
        assert_eq!(caps.model_cap, 2 << 30);
        assert_eq!(caps.dense_hi_total_cap, 8 << 30);
    }

    #[test]
    fn smaller_slc_and_discrete_gpu_capabilities_scale_cleanly() {
        let m2_24gb = DeviceCapabilities {
            max_working_set_bytes: 16 << 30,
            slc_bytes: 16 << 20,
            ..DeviceCapabilities::APPLE_M4_REFERENCE
        };
        let m2_tuning = DeviceTuning::from_capabilities(m2_24gb);
        assert_eq!(m2_tuning.tile_threshold_bytes, 16 << 20);
        assert_eq!(m2_tuning.tile_dim, 320);
        assert!(u64::from(m2_tuning.tile_dim).pow(2) * 128 <= m2_24gb.slc_bytes);
        assert_eq!(m2_tuning.svd_min_cells, 336 * 336);
        assert_eq!(m2_24gb.direct_fill_min_acc_bytes(), 8 << 20);
        let m2_caps = m2_24gb.svd_memory_caps();
        assert!(m2_caps.lo_cap < (6 << 30) && m2_caps.lo_cap >= (4 << 30));
        assert!(m2_caps.cube_grid_cap < (2 << 30) && m2_caps.cube_grid_cap >= (1 << 30));

        let discrete_8gb = DeviceCapabilities {
            unified_memory: false,
            max_working_set_bytes: 8 << 30,
            max_buffer_bytes: 4 << 30,
            slc_bytes: 4 << 20,
            max_threadgroup_bytes: 48 << 10,
            simd_width: 32,
            max_sub_samples: 65_536,
            max_single_lane_taps: 81,
            max_pols: 4,
            max_terms: 16,
            supports_direct_fill: true,
            supports_svd22: false,
        };
        let d_tuning = DeviceTuning::from_capabilities(discrete_8gb);
        assert_eq!(d_tuning.tile_threshold_bytes, 4 << 20);
        assert_eq!(d_tuning.tile_dim, 128);
        assert!(!d_tuning.enable_svd_spheroidal);
        assert_eq!(discrete_8gb.direct_fill_min_acc_bytes(), 0);
        assert_eq!(discrete_8gb.multi_domain_working_set_budget(), 4 << 30);
    }
}
