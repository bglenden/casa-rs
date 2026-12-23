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
mod driver;
#[cfg(all(target_os = "macos", not(coverage)))]
mod records;
mod svd_budget;
#[cfg(not(all(target_os = "macos", not(coverage))))]
mod unavailable;
#[cfg(all(target_os = "macos", not(coverage)))]
mod wstack;
mod wstack_budget;

use casa_imaging_operator::{AccumulatorLayout, ConvolutionFunctionSet, DeviceCapabilities};
pub use casa_imaging_operator::{DEVICE_STAGE_TIMING as METAL_STAGE_TIMING, LinearCubePair};

pub use driver::MetalDriver;
pub use svd_budget::{
    svd22_extra_bytes, svd22_extra_bytes_for, svd22_model_extra_bytes, svd22_model_extra_bytes_for,
};
pub use wstack_budget::{
    WSTACK_MAX_TERMS_PER_PASS, WSTACK_STAGE_BUDGET_BYTES, WSTACK_TILE_WORK_BUDGET_BYTES,
    wstack_layer_bytes, wstack_terms_per_batch,
};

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
    MetalBackend, MetalTuning, MetalWStacker, ParallelFor, uv_tile_order_max_bytes,
};
#[cfg(all(target_os = "macos", not(coverage)))]
pub use wstack::MetalWStacker;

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
/// Bounded per-slot device scratch for `2×2`-anchor-binned `8×8` cell-owned
/// `Spheroidal7` kernels (`4096 × 24 B` chunk descriptors + `8192 × 24 B`
/// deduplicated forward legs + `MAX_SUB × 4 B` leg-ref indices, plus
/// `8192 × npol × 8 B` pre-gathered leg sums; allocated lazily on activation).
pub(crate) const BIN_TILE_SLOT_FIXED_BYTES: usize = 4096 * 24 + 8192 * 24 + MAX_SUB * 4;
pub(crate) const BIN_TILE_SLOT_PER_POL_BYTES: usize = 8192 * 8;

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
    (RING
        * (MAX_SUB * (SAMPLE_BYTES + SOURCE_BYTES + ORDER_BYTES + npol * POLARIZATION_BYTES)
            + BIN_TILE_SLOT_FIXED_BYTES
            + npol * BIN_TILE_SLOT_PER_POL_BYTES)) as u64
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

/// Max `num_blocks` kept in a flat `Vec` inside `BlockBounds` before switching
/// to a sparse map for large cubes.
pub(crate) const DENSE_BOUNDS_LIMIT: usize = 1024;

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

/// Hardware capabilities of this host's qualifying Metal device, or `None`
/// when no Metal 3 unified-memory device is present.
#[must_use]
pub fn capabilities() -> Option<DeviceCapabilities> {
    #[cfg(all(target_os = "macos", not(coverage)))]
    {
        device::Device::probe_capabilities()
    }
    #[cfg(not(all(target_os = "macos", not(coverage))))]
    {
        None
    }
}

/// Whether this host has a Metal device the backend can use: Metal 3 with
/// memory shared with the host.
#[must_use]
pub fn available() -> bool {
    capabilities().is_some()
}
