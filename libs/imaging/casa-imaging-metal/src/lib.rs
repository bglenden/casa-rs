// SPDX-License-Identifier: LGPL-3.0-or-later
#![warn(missing_docs)]
#![doc = include_str!("../README.md")]
//!
//! <details>
//! <summary>API details</summary>
//!
//! Metal implementation of the imaging gridding backend.
//!
//! This crate is the only place a device API appears in the imaging stack.
//! [`MetalBackend`] implements the `casa-imaging-operator` backend trait for
//! both tap layouts and every [`Work`](casa_imaging_operator::Work) variant
//! with support-generic kernels: one SIMD group per sample, its lanes over
//! the taps, `f32` grids updated with atomic adds (ADR-0016 decision 6). The host locates
//! every sample with the operator's rounding rule and accumulates `sumwt`
//! in `f64`, so tap selection and `sumwt` equal the CPU backend's; only the
//! order of the `f32` grid additions differs.
//!
//! Accumulators live in memory the device addresses
//! ([`MetalBackend::accumulator`]). Every dispatch completes before `apply`
//! returns, except grid work a backend made with
//! [`MetalBackend::with_deferred_grid_completion`] leaves running; the
//! accumulator's cells wait for that work, so the host reads them like any
//! other accumulator. Without a
//! unified-memory Metal 3 device, constructors return
//! [`DeviceFailure::Unavailable`](casa_imaging_operator::DeviceFailure).
//!
//! The design is ADR-0016, with the IF-4 deviations on #653.
//!
//! </details>

#[cfg(all(target_os = "macos", not(coverage)))]
mod backend;
#[cfg(all(target_os = "macos", not(coverage)))]
mod device;
#[cfg(all(target_os = "macos", not(coverage)))]
mod dirty;
#[cfg(all(target_os = "macos", not(coverage)))]
mod records;
mod svd_budget;
#[cfg(not(all(target_os = "macos", not(coverage))))]
mod unavailable;

use casa_imaging_operator::{AccumulatorLayout, ConvolutionFunctionSet};

pub use svd_budget::{svd22_extra_bytes, svd22_model_extra_bytes};

#[cfg(all(target_os = "macos", not(coverage)))]
pub use backend::{
    CommandToken, DeviceKernels, DirectFillScratch, DirectFillWork, DirectRingFiller, DirectSlice,
    MetalBackend, MetalTuning, ParallelFor, uv_tile_order_max_bytes,
};
/// The rows and noise terms [`MetalBackend::add_cell_noise`] reads.
pub use casa_numerics::cell_noise::{MetalNoiseRow, MetalNoiseTerm};
#[cfg(not(all(target_os = "macos", not(coverage))))]
pub use unavailable::{
    CommandToken, DeviceKernels, DirectFillScratch, DirectFillWork, DirectRingFiller, DirectSlice,
    MetalBackend, MetalTuning, ParallelFor, uv_tile_order_max_bytes,
};

/// Two pre-scaled output-plane forward gathers for one placed sample of a
/// fused linear-cube residual pass ([`MetalBackend::linear_cube_residual`]).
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
        cf: casa_imaging_operator::CfKey,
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

    /// Output-plane index for `leg`, or [`casa_imaging_operator::NO_CELL`] if unused.
    #[must_use]
    pub const fn plane_index(self, leg: usize) -> u32 {
        let p = self.plane[leg];
        if p == Self::UNUSED_PLANE {
            casa_imaging_operator::NO_CELL
        } else {
            p as u32
        }
    }

    /// Forward convolution-function key reconstructed for `leg`.
    #[must_use]
    pub const fn cf_key(self, leg: usize) -> casa_imaging_operator::CfKey {
        casa_imaging_operator::CfKey::new(self.cf_group[leg] & Self::CF_GROUP_MASK, 0)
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

/// The `tracing` target of the event a backend made with stage timing logs
/// when it drops: its dispatches, samples and sub-blocks, the kernel cells
/// it uploaded, the host's preparation time and its waits for the device,
/// and the device's time on its commands (summed, and the span from the
/// first start to the last end). The copy timer covers gridding inputs
/// written to shared buffers within preparation. Work and rounding-loss
/// fold commands partition GPU time. The wait timer overlaps GPU time.
/// A pass also logs, once per wave, its
/// source stream: the producer's fill time and the pass's waits for it.
pub const METAL_STAGE_TIMING: &str = "casa_imaging::metal_stage_timing";

/// Ring slots of one backend: the host prepares one while the device runs
/// the others. Twice the sub-blocks of one apply ([`SPLIT`]), so that an
/// apply whose grid work is left in flight
/// (`MetalBackend::with_deferred_grid_completion`) seldom waits for the apply
/// before it.
const RING: usize = 2 * SPLIT;
/// Sub-blocks one apply is split into, so the host prepares one while the
/// device runs another.
const SPLIT: usize = 2;
/// The most samples in one ring sub-block.
const MAX_SUB: usize = 65_536;
/// Device bytes per sample of a ring slot: the record, its native endpoints
/// (or a native term / prediction output record), its bucketed order index,
/// and per visibility polarization a value, a weight, an inverse norm and an
/// output.
// The forward cell and its fine offsets share the grid anchor but
// may differ from the adjoint. Both dispatches use one ring record.
const SAMPLE_BYTES: usize = 64;
const SOURCE_BYTES: usize = 40;
const ORDER_BYTES: usize = 4;
const POLARIZATION_BYTES: usize = 8 + 4 + 8 + 8;

/// The most host/device memory one backend's ring holds for blocks of `npol`
/// visibility polarizations;
/// its kernel copies add [`kernel_bytes`], and a
/// native prediction its batch ([`batch_bytes`]).
#[must_use]
pub const fn ring_bytes(npol: usize) -> u64 {
    #[cfg(all(target_os = "macos", not(coverage)))]
    let host = backend::ring_host_bytes();
    #[cfg(not(all(target_os = "macos", not(coverage))))]
    let host = 0;
    (RING * MAX_SUB * (SAMPLE_BYTES + SOURCE_BYTES + ORDER_BYTES + npol * POLARIZATION_BYTES))
        as u64
        + host
}

/// Additional device-grid bytes for compensated f32 accumulation (#991).
/// Two correction grids each hold an f32 complex pair per accumulation cell.
#[must_use]
pub const fn accumulator_extra_bytes(cells: u64) -> u64 {
    cells.saturating_mul(16)
}

/// Side length in cells of one dirty-tracking tile for compensated `fold_grid`.
pub(crate) const FOLD_TILE_SIDE: usize = 128;

/// Host bytes retained by one backend to track per-plane dirty bounds,
/// `128×128` tile-dirty bitsets, and per-block `ever_tile_bits` for sparse
/// fixed-point rescales on `layout`.
#[must_use]
pub const fn fold_state_bytes(layout: &AccumulatorLayout) -> u64 {
    let planes = layout.planes().len();
    let [nx, ny] = layout.tile().shape;
    let tiles_x = nx.div_ceil(FOLD_TILE_SIDE);
    let tiles_y = ny.div_ceil(FOLD_TILE_SIDE);
    let words_per_plane = (tiles_x * tiles_y).div_ceil(64);
    let per_block_bits = layout.pols() * layout.terms() * words_per_plane * size_of::<u64>();
    // Per-plane header (32 B: low, high, samples, touched index) + u64 tile
    // bitset, doubled for the live tracker and the active preparation batch,
    // plus per-block cumulative tile bitsets for sparse rescale/fallback.
    (planes * (2 * (32 + words_per_plane * size_of::<u64>()) + per_block_bits)) as u64
}

/// Device bytes of one kernel table record (`records::TableRecord`).
const TABLE_RECORD_BYTES: u64 = 16;
/// Host bytes a backend keeps per kernel cell beside its norms: its table
/// record, its `KnownTable` and their map entry, at the map's load factor
/// and growth.
const HOST_TABLE_BYTES: u64 = 256;
/// Host and device bytes a backend keeps for its kernel copies before it
/// meets a cell: its empty arenas and table buffer (16 bytes each) and its
/// map's first allocation.
const KERNEL_BASE_BYTES: u64 = 1024;

/// The most memory one [`DeviceKernels`] store (shared across every
/// [`MetalBackend`] in a pass serving `cf`, #794) holds for its copies of
/// `cf`'s kernel cells:
/// the taps of every cell the set can lend, in a device arena reserved
/// whole from the set's footprint at the first upload, so it never grows
/// past them (for quadrant-symmetric oversampling-4 sets such as multi-plane
/// `WPlanes`, compressed bit-exact to `16 × (hx + 1) × (hy + 1) × 8` bytes
/// per cell via [`ConvolutionFunctionSet::quadrant_os4_tap_bytes`]); a device
/// table record per cell; and the host's norm tables and table map
/// ([`ConvolutionFunctionSet::tap_footprint`]). A store that meets only some
/// cells holds less; [`DeviceKernels::bytes_held`] says how much.
#[must_use]
pub fn kernel_bytes(cf: &dyn ConvolutionFunctionSet) -> u64 {
    let footprint = cf.tap_footprint();
    let tap_bytes = if cf.is_quadrant_symmetric_os4() {
        cf.quadrant_os4_tap_bytes().unwrap_or(footprint.tap_bytes)
    } else {
        footprint.tap_bytes
    };
    tap_bytes
        + footprint.norm_bytes
        + footprint.cells as u64 * (TABLE_RECORD_BYTES + HOST_TABLE_BYTES)
        + KERNEL_BASE_BYTES
}

/// Bytes of every device buffer this crate holds now: kernel copies, rings,
/// accumulators, model copies and native cells of every live backend. Zero
/// on a host without Metal.
#[must_use]
pub fn device_bytes() -> u64 {
    #[cfg(all(target_os = "macos", not(coverage)))]
    {
        device::live_bytes()
    }
    #[cfg(not(all(target_os = "macos", not(coverage))))]
    {
        0
    }
}

/// The device memory a backend's predictions of a native-prediction batch
/// of `samples` samples of `npol` polarizations hold.
#[must_use]
pub const fn batch_bytes(npol: usize, samples: usize) -> u64 {
    (samples * npol * size_of::<num_complex::Complex32>()) as u64
}

/// The most device memory a backend holds for cell noise
/// (`MetalBackend::add_cell_noise`) of at most `rows` rows and `terms`
/// terms: the two buffers it copies them to, made at its first noise and
/// grown to the largest, each at least a buffer's 16 bytes. A backend that
/// adds no noise holds none.
#[must_use]
pub const fn noise_bytes(rows: usize, terms: usize) -> u64 {
    (buffer_bytes(rows * size_of::<MetalNoiseRow>())
        + buffer_bytes(terms * size_of::<MetalNoiseTerm>())) as u64
}

/// The bytes of a device buffer made for `bytes`: at least 16.
const fn buffer_bytes(bytes: usize) -> usize {
    if bytes > 16 { bytes } else { 16 }
}

/// Whether this host has a Metal device the backend can use: Metal 3 with
/// memory shared with the host.
#[must_use]
pub fn available() -> bool {
    #[cfg(all(target_os = "macos", not(coverage)))]
    {
        device::Device::present()
    }
    #[cfg(not(all(target_os = "macos", not(coverage))))]
    {
        false
    }
}
