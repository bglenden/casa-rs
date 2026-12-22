// SPDX-License-Identifier: LGPL-3.0-or-later
//! Carry-only signed 64-bit fixed-point accumulation (#991) for
//! [`MetalBackend`]: per-`(plane, gpol, term)` power-of-two block exponents,
//! host bound scanning, GPU rescale/publish/TwoSum-fallback dispatch, and
//! deferred CPU-side publish on direct `DeviceCells::cells()` reads.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};

use casa_imaging_operator::{AccumulatorLayout, DeviceFailure, OperatorError};
use num_complex::Complex32;
use objc2_metal::{
    MTLBlitCommandEncoder, MTLCommandBuffer, MTLCommandBufferStatus, MTLCommandEncoder,
    MTLCommandQueue, MTLComputeCommandEncoder, MTLSize,
};

use super::MetalBackend;
use super::compensation::{FoldParams, FoldTile, MAX_TILES_PER_DISPATCH};
use super::state::Command;
use crate::FOLD_TILE_SIDE;
use crate::device::Buffer;
use crate::records::{DirtyBatch, PlaneDirty};

/// Inclusive bounds on the block exponent `exp` (`value < 2^exp`) so both
/// `scale = 2^(30 - exp)` and `inv_scale = 2^(exp - 30)` remain strictly
/// normal IEEE-754 `f32` powers of two.
const EXP_MIN: i32 = -88;
const EXP_MAX: i32 = 120;
/// Single-sample integer headroom bits below `2^30`, ensuring quantized
/// contributions fit signed `i32` and `hi` stays carry-only (`>= 33` bits of
/// accumulation headroom = 8.5B full-scale adds).
const HEADROOM_BITS: i32 = 30;
/// Multiplicative headroom for `Residual`/`LinearCubeResidual` estimates
/// relative to scanned `values`/`model` bounds.
pub(super) const RESIDUAL_HEADROOM: f32 = 4.0;
/// Ramp factor upper bound for unit-magnitude complex phase ramp `cmul`.
pub(super) const SQRT2_BOUND: f32 = std::f32::consts::SQRT_2;
/// Max `num_blocks` kept in a flat `Vec` inside [`BlockBounds`] before
/// switching to a sparse map for large cubes.
const DENSE_BOUNDS_LIMIT: usize = 1024;
/// Matches `BlockRectParams` in `kernels.metal` (48 bytes).
#[repr(C)]
#[derive(Clone, Copy, Debug)]
struct BlockRectParams {
    comp: u64,
    block_offset: u64,
    row_stride: u32,
    x0: u32,
    y0: u32,
    width: u32,
    height: u32,
    delta: u32,
    inv_scale: f32,
    /// `0` for planar SoA, or `(stride << 8) | (slot + 1)` for interleaved layouts (`ilv28`, `ilv4`, `ilv6`).
    ilv_slot: u32,
}

const _: () = assert!(size_of::<BlockRectParams>() == 48);

/// Immutable grid geometry stored alongside the device accumulator buffer.
#[derive(Clone, Copy, Debug)]
pub(super) struct GridDims {
    pub(super) cells: usize,
    pub(super) planes: usize,
    pub(super) gpols: usize,
    pub(super) terms: usize,
    pub(super) tile_shape: [u32; 2],
}

impl GridDims {
    pub(super) fn from_layout(layout: &AccumulatorLayout) -> Self {
        Self {
            cells: layout.cells(),
            planes: layout.planes().len(),
            gpols: layout.pols(),
            terms: layout.terms(),
            tile_shape: layout.tile().shape.map(|n| n as u32),
        }
    }

    pub(super) fn num_blocks(self) -> usize {
        self.planes * self.gpols * self.terms
    }

    pub(super) fn tile_cells(self) -> usize {
        (self.tile_shape[0] as usize) * (self.tile_shape[1] as usize)
    }

    pub(super) fn comp_floats(self) -> usize {
        2 * self.cells
    }
}

fn ilv28_eligible(
    dims: GridDims,
    kernel: super::Kernel,
    params: &crate::records::Params,
    enable_ilv28: bool,
    all_separable: bool,
) -> bool {
    enable_ilv28
        && all_separable
        && dims.gpols == 4
        && dims.terms == 5
        && params.weighted == 0
        && match kernel {
            super::Kernel::SpreadDataPsf => {
                params.term_base == 0
                    && params.term_count == 2
                    && params.psf_term_base == 2
                    && params.psf_term_count == 3
            }
            super::Kernel::Spread | super::Kernel::Residual => {
                params.term_base == 0 && params.term_count == 2
            }
            _ => false,
        }
}

fn ilv46_eligible(
    dims: GridDims,
    kernel: super::Kernel,
    params: &crate::records::Params,
    enable_ilv46: bool,
    single_route: bool,
) -> bool {
    if !enable_ilv46 || !single_route || dims.gpols != 1 || params.weighted != 0 {
        return false;
    }
    // Keep split `ilv4`/`ilv6` on SLC-resident grids (`<= 32 MiB` active `lo`).
    // On large W-projection grids (e.g., `3c129 [3004, 5833]`), interleaved
    // `ilv4`/`ilv6` cells regressed `MC1` (`SpreadDataPsf`) by `+50 s` vs planar.
    if super::tile::per_plane_lo_bytes(
        dims.tile_shape,
        dims.gpols as u32,
        params.term_count,
        params.psf_term_count,
    ) > super::tile::DEFAULT_TILE_THRESHOLD_BYTES
    {
        return false;
    }
    match dims.terms {
        5 => match kernel {
            super::Kernel::SpreadDataPsf => {
                params.term_base == 0
                    && params.term_count == 2
                    && params.psf_term_base == 2
                    && params.psf_term_count == 3
            }
            super::Kernel::Spread => {
                (params.term_base == 0 && params.term_count == 2)
                    || (params.term_base == 2 && params.term_count == 3)
            }
            super::Kernel::Residual
            | super::Kernel::NativeResidual
            | super::Kernel::PredictAndGridResidual
            | super::Kernel::LinearCubeResidual => params.term_base == 0 && params.term_count == 2,
            _ => false,
        },
        2 => {
            params.term_base == 0
                && params.term_count == 2
                && params.psf_term_count == 0
                && matches!(
                    kernel,
                    super::Kernel::Spread
                        | super::Kernel::Residual
                        | super::Kernel::NativeResidual
                        | super::Kernel::PredictAndGridResidual
                        | super::Kernel::LinearCubeResidual
                )
        }
        _ => false,
    }
}

/// Active accumulation representation for one `(plane, gpol, term)` block.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum BlockMode {
    Empty,
    Fixed { exp: i32 },
    TwoSum,
}

/// Per-block fixed-point exponent, dirty bounds, and publish state.
#[derive(Clone, Copy, Debug)]
pub(super) struct BlockState {
    pub(super) mode: BlockMode,
    pub(super) pending_publish: bool,
    pub(super) ever_low: [u32; 2],
    pub(super) ever_high: [u32; 2],
}

impl BlockState {
    const EMPTY: Self = Self {
        mode: BlockMode::Empty,
        pending_publish: false,
        ever_low: [u32::MAX; 2],
        ever_high: [0; 2],
    };

    fn include_plane(&mut self, dirty: PlaneDirty) {
        if dirty.is_empty() {
            return;
        }
        self.ever_low[0] = self.ever_low[0].min(dirty.low[0]);
        self.ever_low[1] = self.ever_low[1].min(dirty.low[1]);
        self.ever_high[0] = self.ever_high[0].max(dirty.high[0]);
        self.ever_high[1] = self.ever_high[1].max(dirty.high[1]);
    }

    pub(super) fn has_ever_dirty(self) -> bool {
        self.ever_low[0] < self.ever_high[0] && self.ever_low[1] < self.ever_high[1]
    }
}

/// Per-accumulator host metadata for fixed-point accumulation and deferred
/// `DeviceCells::cells()` publication.
pub(super) struct FixedMeta {
    pub(super) blocks: Vec<BlockState>,
    tiles_x: u32,
    words_per_plane: usize,
    planes: Vec<PlaneDirty>,
    tile_bits: Vec<u64>,
    /// Cumulative per-block dirty `128×128` tile bitsets (`num_blocks * words_per_plane`)
    /// so `rescale_fixed_block` and `fixed_to_twosum` skip empty tiles inside
    /// sparse `ever_low..ever_high` bounding boxes.
    pub(super) ever_tile_bits: Vec<u64>,
    pub(super) write_gen: u64,
    pub(super) published_gen: u64,
    /// True when all non-empty blocks store `lo`/`hi` in the 28-`u32`/cell
    /// interleaved layout (`gpols=4, nterms=2, psf_terms=3`, separable real).
    pub(super) ilv28: bool,
    /// True when all non-empty blocks store `lo`/`hi` in split `ilv4`/`ilv6`
    /// layout (`gpols=1, terms=2` or `5`).
    pub(super) ilv46: bool,
    /// Active symmetric `M = 22` Spheroidal SVD accumulator state, if enabled.
    pub(super) svd: Option<super::svd_grid::SvdGridState>,
    /// Index of a previously observed non-zero `sumwt` entry, used to detect
    /// direct `GridAccumulator::reset()` calls that bypass `reset_accumulators`.
    pub(super) nonzero_sumwt_idx: Option<usize>,
}

impl FixedMeta {
    pub(super) fn new(dims: GridDims) -> Self {
        let tile_side = FOLD_TILE_SIDE as u32;
        let tiles_x = dims.tile_shape[0].div_ceil(tile_side);
        let tiles_y = dims.tile_shape[1].div_ceil(tile_side);
        let words_per_plane = ((tiles_x as usize) * (tiles_y as usize)).div_ceil(64);
        Self {
            blocks: vec![BlockState::EMPTY; dims.num_blocks()],
            tiles_x,
            words_per_plane,
            planes: vec![PlaneDirty::EMPTY; dims.planes],
            tile_bits: vec![0_u64; dims.planes * words_per_plane],
            ever_tile_bits: vec![0_u64; dims.num_blocks() * words_per_plane],
            write_gen: 0,
            published_gen: 0,
            ilv28: false,
            ilv46: false,
            svd: None,
            nonzero_sumwt_idx: None,
        }
    }

    pub(super) fn reset(&mut self) {
        self.blocks.fill(BlockState::EMPTY);
        self.planes.fill(PlaneDirty::EMPTY);
        self.tile_bits.fill(0);
        self.ever_tile_bits.fill(0);
        self.write_gen = 0;
        self.published_gen = 0;
        self.ilv28 = false;
        self.ilv46 = false;
        self.svd = None;
        self.nonzero_sumwt_idx = None;
    }

    pub(super) fn layout_code(&self) -> u32 {
        if let Some(svd) = &self.svd {
            svd.kind.layout_code()
        } else if self.ilv28 {
            1
        } else if self.ilv46 {
            2
        } else {
            0
        }
    }

    pub(super) fn plane_dirty_bbox(&self, plane: usize) -> Option<(u32, u32, u32, u32)> {
        let pd = self.planes[plane];
        (!pd.is_empty()).then_some((pd.low[0], pd.low[1], pd.high[0], pd.high[1]))
    }

    pub(super) fn clear_dirty_planes(&mut self) {
        self.planes.fill(PlaneDirty::EMPTY);
        self.tile_bits.fill(0);
    }

    pub(super) fn record_sumwt(&mut self, sumwt: &[f64]) {
        if self.nonzero_sumwt_idx.is_none() {
            self.nonzero_sumwt_idx = sumwt.iter().position(|&w| w != 0.0);
        }
    }

    pub(super) fn has_dirty(&self) -> bool {
        self.planes.iter().any(|p| !p.is_empty())
    }

    fn merge_dirty(&mut self, batch: &DirtyBatch) {
        for &plane_u32 in &batch.touched {
            let p = plane_u32 as usize;
            let src = batch.planes[p];
            if src.is_empty() {
                continue;
            }
            let dst = &mut self.planes[p];
            dst.samples = dst.samples.saturating_add(src.samples);
            dst.low[0] = dst.low[0].min(src.low[0]);
            dst.low[1] = dst.low[1].min(src.low[1]);
            dst.high[0] = dst.high[0].max(src.high[0]);
            dst.high[1] = dst.high[1].max(src.high[1]);
            let base = p * self.words_per_plane;
            for w in 0..self.words_per_plane {
                self.tile_bits[base + w] |= batch.tile_bits[base + w];
            }
        }
    }

    pub(super) fn push_block_tiles(
        &self,
        block: usize,
        low: [u32; 2],
        high: [u32; 2],
        op: BlockOp,
        out: &mut Vec<(usize, [u32; 2], [u32; 2], BlockOp)>,
    ) {
        let tile_side = FOLD_TILE_SIDE as u32;
        let tiles_x = self.tiles_x;
        let words = self.words_per_plane;
        let base = block * words;
        for w in 0..words {
            let mut bits = self.ever_tile_bits[base + w];
            while bits != 0 {
                let tz = bits.trailing_zeros();
                bits &= bits - 1;
                let tile_id = (w as u32) * 64 + tz;
                let tx = tile_id % tiles_x;
                let ty = tile_id / tiles_x;
                let x0 = (tx * tile_side).max(low[0]);
                let x1 = ((tx + 1) * tile_side).min(high[0]);
                let y0 = (ty * tile_side).max(low[1]);
                let y1 = ((ty + 1) * tile_side).min(high[1]);
                if x0 < x1 && y0 < y1 {
                    out.push((block, [x0, y0], [x1, y1], op));
                }
            }
        }
    }

    fn collect_tiles(&mut self, staging: &mut Vec<FoldTile>) -> bool {
        staging.clear();
        let tile_side = FOLD_TILE_SIDE as u32;
        let tiles_x = self.tiles_x;
        let words = self.words_per_plane;
        for (plane_idx, plane) in self.planes.iter_mut().enumerate() {
            if plane.is_empty() {
                continue;
            }
            let [low_x, low_y] = plane.low;
            let [high_x, high_y] = plane.high;
            let base = plane_idx * words;
            for w in 0..words {
                let mut bits = self.tile_bits[base + w];
                if bits == 0 {
                    continue;
                }
                self.tile_bits[base + w] = 0;
                while bits != 0 {
                    let tz = bits.trailing_zeros();
                    bits &= bits - 1;
                    let tile_id = (w as u32) * 64 + tz;
                    let tx = tile_id % tiles_x;
                    let ty = tile_id / tiles_x;
                    let x0 = (tx * tile_side).max(low_x);
                    let x1 = ((tx + 1) * tile_side).min(high_x);
                    let y0 = (ty * tile_side).max(low_y);
                    let y1 = ((ty + 1) * tile_side).min(high_y);
                    if x0 < x1 && y0 < y1 {
                        let width_floats = 2 * (x1 - x0);
                        let height = y1 - y0;
                        staging.push(FoldTile {
                            plane: plane_idx as u32,
                            x0,
                            y0,
                            wh: width_floats | (height << 16),
                        });
                    }
                }
            }
            *plane = PlaneDirty::EMPTY;
        }
        !staging.is_empty()
    }
}

/// Owner stored inside [`casa_imaging_operator::DeviceCells`] for every
/// accumulator created by [`MetalBackend::accumulator`].
pub(super) struct MetalGrid {
    pub(super) buffer: Buffer,
    pub(super) dims: GridDims,
    pub(super) meta: Mutex<FixedMeta>,
}

impl MetalGrid {
    pub(super) fn new(buffer: Buffer, layout: &AccumulatorLayout) -> Arc<Self> {
        let dims = GridDims::from_layout(layout);
        Arc::new(Self {
            buffer,
            dims,
            meta: Mutex::new(FixedMeta::new(dims)),
        })
    }

    pub(super) fn ptr_id(&self) -> usize {
        self.buffer.contents().as_ptr() as usize
    }

    pub(super) fn lock_meta(&self) -> std::sync::MutexGuard<'_, FixedMeta> {
        self.meta.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// CPU fallback executed inside `DeviceCells::defer` only if the caller
    /// reads cells directly without calling [`MetalBackend::complete`].
    pub(super) fn publish_cpu_if_needed(&self, target_gen: u64) {
        let mut meta = self.lock_meta();
        if meta.published_gen >= target_gen {
            return;
        }
        if meta.svd.is_some() {
            super::svd_grid::publish_svd_cpu(&self.buffer, self.dims, &mut meta);
            meta.published_gen = meta.published_gen.max(target_gen);
            return;
        }
        let mut tiles = Vec::new();
        if !meta.collect_tiles(&mut tiles) {
            meta.published_gen = meta.published_gen.max(target_gen);
            return;
        }
        let comp = self.dims.comp_floats();
        let nx = self.dims.tile_shape[0] as usize;
        let row_stride = 2 * nx;
        let tile_cells = self.dims.tile_cells();
        let block_stride = 2 * tile_cells;
        let layout_code = meta.layout_code();
        let total_floats = 3 * comp;
        // SAFETY: `DeviceCells::defer` waits for the latest GPU command before
        // invoking this closure, and `self.meta` serializes access.
        let ptr = self.buffer.contents().cast::<f32>().as_ptr();
        let raw = unsafe { std::slice::from_raw_parts_mut(ptr, total_floats) };
        let (pub_slice, rest) = raw.split_at_mut(comp);
        let (lo_slice, hi_slice) = rest.split_at(comp);
        for tile in &tiles {
            let width = (tile.wh & 0xffff) as usize;
            let height = (tile.wh >> 16) as usize;
            let plane = tile.plane as usize;
            for gpol in 0..self.dims.gpols {
                for term in 0..self.dims.terms {
                    let block = (plane * self.dims.gpols + gpol) * self.dims.terms + term;
                    let state = &mut meta.blocks[block];
                    let BlockMode::Fixed { exp } = state.mode else {
                        continue;
                    };
                    if !state.pending_publish {
                        continue;
                    }
                    let inv = inv_scale_for_exp(exp);
                    let base = block * block_stride;
                    for dy in 0..height {
                        let cy = tile.y0 as usize + dy;
                        let row = base + cy * row_stride + 2 * (tile.x0 as usize);
                        for dx in 0..width {
                            let idx = row + dx;
                            let src = match layout_code {
                                1 => {
                                    let c = dx & 1;
                                    if term >= 2 && c != 0 {
                                        pub_slice[idx] = 0.0;
                                        continue;
                                    }
                                    let cx = tile.x0 as usize + (dx >> 1);
                                    let slot = if term < 2 { 2 * term + c } else { term + 2 };
                                    (plane * tile_cells + cy * nx + cx) * 28 + gpol * 7 + slot
                                }
                                2 => {
                                    let c = dx & 1;
                                    let cx = tile.x0 as usize + (dx >> 1);
                                    let cell = cy * nx + cx;
                                    let pbase = plane * tile_cells * (2 * self.dims.terms);
                                    if term < 2 {
                                        pbase + cell * 4 + term * 2 + c
                                    } else {
                                        pbase + tile_cells * 4 + cell * 6 + (term - 2) * 2 + c
                                    }
                                }
                                _ => idx,
                            };
                            let lo = lo_slice[src].to_bits() as u64;
                            let hi = hi_slice[src].to_bits() as i32 as i64;
                            let bits = ((hi as u64) << 32) | lo;
                            let neg = hi < 0;
                            let mag = if neg { 0_u64.wrapping_sub(bits) } else { bits };
                            let val = mag as f32;
                            pub_slice[idx] = if neg { -val } else { val } * inv;
                        }
                    }
                }
            }
        }
        for state in &mut meta.blocks {
            if matches!(state.mode, BlockMode::Fixed { .. }) {
                state.pending_publish = false;
            }
        }
        meta.published_gen = meta.published_gen.max(target_gen);
    }
}

/// Device copy of [`casa_imaging_operator::PreparedModelGrids`] along with its
/// one-time host magnitude/finiteness summary for residual exponent selection.
pub(crate) struct ModelCopy {
    pub(super) buffer: Buffer,
    pub(super) max_abs: f32,
    pub(super) has_nonfinite: bool,
    pub(super) cell_count: usize,
    pub(super) svd_model: Mutex<Option<super::svd_model::SvdModelCache>>,
}

impl ModelCopy {
    pub(super) fn scan_and_upload(
        device: &crate::device::Device,
        cells: &[Complex32],
    ) -> Result<Self, OperatorError> {
        let mut max_abs = 0.0_f32;
        let mut has_nonfinite = false;
        for c in cells {
            if c.re.is_finite() && c.im.is_finite() {
                max_abs = max_abs.max(c.re.abs()).max(c.im.abs());
            } else {
                has_nonfinite = true;
            }
        }
        let mut buffer = device.buffer(size_of_val(cells))?;
        buffer
            .slice_mut::<Complex32>(cells.len())
            .copy_from_slice(cells);
        Ok(Self {
            buffer,
            max_abs,
            has_nonfinite,
            cell_count: cells.len(),
            svd_model: Mutex::new(None),
        })
    }
}

/// Power-of-two block exponent `exp` such that `bound < 2^exp <= 2 * bound`,
/// `Some(i32::MIN)` for exact zero, or `None` when non-finite/subnormal/extreme.
#[inline]
pub(super) fn exp_for_bound(bound: f32) -> Option<i32> {
    if !bound.is_finite() {
        return None;
    }
    if bound == 0.0 {
        return Some(i32::MIN);
    }
    let biased = ((bound.to_bits() >> 23) & 0xff) as i32;
    if biased == 0 {
        return None;
    }
    let exp = biased - 127 + 1;
    (EXP_MIN..=EXP_MAX).contains(&exp).then_some(exp)
}

#[inline]
pub(super) fn scale_for_exp(exp: i32) -> f32 {
    debug_assert!((EXP_MIN..=EXP_MAX).contains(&exp));
    f32::from_bits(((HEADROOM_BITS - exp + 127) as u32) << 23)
}

#[inline]
pub(super) fn inv_scale_for_exp(exp: i32) -> f32 {
    debug_assert!((EXP_MIN..=EXP_MAX).contains(&exp));
    f32::from_bits(((exp - HEADROOM_BITS + 127) as u32) << 23)
}

/// Per-block maximum contribution bounds gathered in `fill.rs` without
/// `unsafe` or `rayon`.
#[derive(Clone, Debug)]
pub(super) enum BoundsStorage {
    Dense(Vec<f32>),
    Sparse(HashMap<usize, f32>),
}

impl BoundsStorage {
    #[cfg(test)]
    fn new(num_blocks: usize) -> Self {
        if num_blocks <= DENSE_BOUNDS_LIMIT {
            Self::Dense(vec![0.0_f32; num_blocks])
        } else {
            Self::Sparse(HashMap::new())
        }
    }

    fn reset_for(&mut self, num_blocks: usize) {
        if num_blocks <= DENSE_BOUNDS_LIMIT {
            match self {
                Self::Dense(vec) => {
                    if vec.len() != num_blocks {
                        vec.clear();
                        vec.resize(num_blocks, 0.0_f32);
                    } else {
                        vec.fill(0.0_f32);
                    }
                }
                Self::Sparse(_) => *self = Self::Dense(vec![0.0_f32; num_blocks]),
            }
        } else {
            match self {
                Self::Sparse(map) => map.clear(),
                Self::Dense(_) => *self = Self::Sparse(HashMap::new()),
            }
        }
    }

    pub(super) fn record(&mut self, block: usize, value: f32) {
        if value <= 0.0 {
            return;
        }
        match self {
            Self::Dense(vec) => {
                if value > vec[block] {
                    vec[block] = value;
                }
            }
            Self::Sparse(map) => {
                let entry = map.entry(block).or_insert(0.0);
                if value > *entry {
                    *entry = value;
                }
            }
        }
    }

    fn merge(&mut self, other: &Self) {
        match (self, other) {
            (Self::Dense(dst), Self::Dense(src)) => {
                for (d, &s) in dst.iter_mut().zip(src) {
                    if s > *d {
                        *d = s;
                    }
                }
            }
            (Self::Sparse(dst), Self::Sparse(src)) => {
                for (&k, &v) in src {
                    let entry = dst.entry(k).or_insert(0.0);
                    if v > *entry {
                        *entry = v;
                    }
                }
            }
            _ => unreachable!("all chunks share the accumulator block count"),
        }
    }

    pub(super) fn iter_nonzero(&self) -> Vec<(usize, f32)> {
        match self {
            Self::Dense(vec) => vec
                .iter()
                .enumerate()
                .filter_map(|(i, &v)| (v > 0.0).then_some((i, v)))
                .collect(),
            Self::Sparse(map) => map
                .iter()
                .filter_map(|(&i, &v)| (v > 0.0).then_some((i, v)))
                .collect(),
        }
    }
}

/// Host-scanned finiteness and per-block contribution bounds for one sub-block.
#[derive(Clone, Debug)]
pub(super) struct BlockBounds {
    pub(super) has_nonfinite: bool,
    pub(super) storage: BoundsStorage,
    /// Sound upper bound on peak residual/sample contribution magnitude for
    /// overflow-safety checks against the `2^54` 64-bit fast-path limit.
    pub(super) safety: BoundsStorage,
}

impl BlockBounds {
    pub(super) fn empty() -> Self {
        Self {
            has_nonfinite: false,
            storage: BoundsStorage::Dense(Vec::new()),
            safety: BoundsStorage::Dense(Vec::new()),
        }
    }

    #[cfg(test)]
    pub(super) fn new(num_blocks: usize) -> Self {
        Self {
            has_nonfinite: false,
            storage: BoundsStorage::new(num_blocks),
            safety: BoundsStorage::new(num_blocks),
        }
    }

    pub(super) fn reset_for(&mut self, num_blocks: usize) {
        self.has_nonfinite = false;
        self.storage.reset_for(num_blocks);
        self.safety.reset_for(num_blocks);
    }

    pub(super) fn merge(&mut self, other: &Self) {
        if self.has_nonfinite {
            return;
        }
        if other.has_nonfinite {
            self.has_nonfinite = true;
            return;
        }
        if matches!(&self.storage, BoundsStorage::Dense(v) if v.is_empty()) {
            self.storage = other.storage.clone();
            self.safety = other.safety.clone();
            return;
        }
        if matches!(&other.storage, BoundsStorage::Dense(v) if v.is_empty()) {
            return;
        }
        self.storage.merge(&other.storage);
        self.safety.merge(&other.safety);
    }
}

/// Active accumulator tracked for deferred `publish_fixed_to_f32` at
/// [`MetalBackend::complete`].
pub(super) struct PublishTracker {
    pub(super) grid: Option<Arc<MetalGrid>>,
}

impl PublishTracker {
    pub(super) fn new() -> Self {
        Self { grid: None }
    }

    pub(super) fn track(&mut self, grid: &Arc<MetalGrid>) {
        if self.grid.as_ref().is_none_or(|g| !Arc::ptr_eq(g, grid)) {
            self.grid = Some(Arc::clone(grid));
        }
    }

    pub(super) fn clear(&mut self) {
        self.grid = None;
    }

    pub(super) fn tracked_ptr(&self) -> Option<usize> {
        self.grid.as_ref().map(|g| g.ptr_id())
    }
}

/// Parameter payload for [`MetalBackend::dispatch_block_ops`].
#[derive(Clone, Copy)]
pub(super) enum BlockOp {
    Rescale(u32),
    ToTwoSum(f32),
}

impl MetalBackend {
    /// Detect direct `GridAccumulator::reset()` (which zeroes `published`,
    /// `lo`, `hi`, and `sumwt` without notifying `MetalBackend`) in O(1).
    pub(super) fn detect_direct_reset(&mut self, grid: &Arc<MetalGrid>, sumwt: Option<&[f64]>) {
        let was_reset = {
            let mut meta = grid.lock_meta();
            let hit = meta
                .nonzero_sumwt_idx
                .zip(sumwt)
                .is_some_and(|(idx, sw)| sw.get(idx).copied() == Some(0.0));
            if hit {
                meta.reset();
            }
            hit
        };
        if was_reset {
            if self.fold_tracker.tracked_grid_ptr() == Some(grid.ptr_id()) {
                self.fold_tracker.clear();
            }
            if self.publish_tracker.tracked_ptr() == Some(grid.ptr_id()) {
                self.publish_tracker.clear();
            }
        }
    }

    /// Ensure `publish_tracker` tracks `grid`, flushing any dirty `Fixed`
    /// blocks from a previously tracked accumulator before switching.
    pub(super) fn ensure_publish_target(
        &mut self,
        grid: &Arc<MetalGrid>,
    ) -> Result<(), OperatorError> {
        if self
            .publish_tracker
            .grid
            .as_ref()
            .is_some_and(|g| !Arc::ptr_eq(g, grid))
        {
            self.flush_fixed_publishes()?;
        }
        Ok(())
    }

    /// Ensure every block touched by this sub-block is either prepared in
    /// `Fixed` mode (rescaling in-place on GPU if `new_exp > old_exp`) or
    /// losslessly converted to `TwoSum` mode (when `bounds.has_nonfinite`, any
    /// exponent is extreme, or any touched block is already `TwoSum`).
    ///
    /// Returns `(use_fixed_point, layout_code)` (`0` planar, `1` ilv28, `2` ilv46).
    #[allow(clippy::too_many_arguments)]
    pub(super) fn prepare_fixed_for_dispatch(
        &mut self,
        slot: usize,
        kernel: super::Kernel,
        grid: &Arc<MetalGrid>,
        dirty: &DirtyBatch,
        bounds: &BlockBounds,
        params: &crate::records::Params,
    ) -> Result<(bool, u32), OperatorError> {
        let dims = grid.dims;
        let num_blocks = dims.num_blocks();
        let all_separable = self.ring[slot].all_separable;
        let single_route =
            params.gpols == 1 && params.adjoint[0].count <= 1 && params.adjoint[1].count <= 1;
        let ilv28_ok = ilv28_eligible(
            dims,
            kernel,
            params,
            self.tuning.enable_ilv28,
            all_separable,
        );
        let ilv46_ok = ilv46_eligible(dims, kernel, params, self.tuning.enable_ilv46, single_route);
        let active_data =
            params.term_base as usize..(params.term_base + params.term_count) as usize;
        let active_psf = (params.psf_term_count > 0).then_some(
            params.psf_term_base as usize..(params.psf_term_base + params.psf_term_count) as usize,
        );
        let existing_svd = grid.lock_meta().svd.as_ref().map(|s| s.kind);
        let svd_target = super::svd_grid::svd22_eligible(
            dims,
            kernel,
            params,
            self.tuning.enable_svd_spheroidal,
            self.tuning.svd_min_cells,
            self.ring[slot].all_spheroidal7,
            self.ring[slot].tile_plan.active,
            existing_svd,
        );
        let svd_ratio = if svd_target.is_some() {
            self.device.svd_tables()?.1
        } else {
            1.0
        };
        let (mut needed_exps, mut fallback) = if bounds.has_nonfinite {
            (Vec::new(), true)
        } else {
            match super::svd_grid::compute_needed_exps(
                bounds,
                if svd_target.is_some() { svd_ratio } else { 1.0 },
            ) {
                Some(exps) => (exps, false),
                None => (Vec::new(), true),
            }
        };
        let mut meta = grid.lock_meta();
        if !fallback {
            'scan: for &plane_u32 in &dirty.touched {
                for gpol in 0..dims.gpols {
                    let base = ((plane_u32 as usize) * dims.gpols + gpol) * dims.terms;
                    if active_data
                        .clone()
                        .chain(active_psf.clone().unwrap_or(0..0))
                        .any(|t| meta.blocks[base + t].mode == BlockMode::TwoSum)
                    {
                        fallback = true;
                        break 'scan;
                    }
                }
            }
        }
        if meta.svd.is_some() && (fallback || svd_target.is_none()) {
            return self.exit_svd_to_twosum(grid, meta, dirty, active_data, active_psf);
        }
        if fallback || (meta.ilv28 && !ilv28_ok) || (meta.ilv46 && !ilv46_ok) {
            return self.handle_fixed_fallback(grid, meta, dirty, active_data, active_psf);
        }
        let all_empty = meta.blocks.iter().all(|b| b.mode == BlockMode::Empty);
        if meta.svd.is_none()
            && all_empty
            && !meta.ilv28
            && !meta.ilv46
            && let Some(kind) = svd_target
        {
            if let Some(state) = super::svd_grid::try_allocate_svd_state(self.device, dims, kind) {
                meta.svd = Some(state);
            } else {
                needed_exps = super::svd_grid::compute_needed_exps(bounds, 1.0).unwrap_or_default();
            }
        }
        if meta.svd.is_none() && !meta.ilv28 && !meta.ilv46 && all_empty {
            if ilv28_ok && kernel == super::Kernel::SpreadDataPsf {
                meta.ilv28 = true;
            } else if ilv46_ok
                && matches!(
                    kernel,
                    super::Kernel::SpreadDataPsf | super::Kernel::Spread | super::Kernel::Residual
                )
            {
                meta.ilv46 = true;
            }
        }
        let layout_code = meta.layout_code();

        // Fixed-point path: initialize Empty blocks, rescale Fixed blocks whose exp increased.
        let mut rescale_jobs = Vec::new();
        for (b, new_exp) in needed_exps {
            let (mode, has_dirty, low, high) = {
                let state = &mut meta.blocks[b];
                match state.mode {
                    BlockMode::Empty => {
                        state.mode = BlockMode::Fixed { exp: new_exp };
                        (None, false, [0; 2], [0; 2])
                    }
                    BlockMode::Fixed { exp: old_exp } if new_exp > old_exp => {
                        let delta = (new_exp - old_exp) as u32;
                        let dirty_flag = state.has_ever_dirty();
                        let (lo, hi) = (state.ever_low, state.ever_high);
                        state.mode = BlockMode::Fixed { exp: new_exp };
                        (Some(delta), dirty_flag, lo, hi)
                    }
                    BlockMode::Fixed { .. } => (None, false, [0; 2], [0; 2]),
                    BlockMode::TwoSum => unreachable!("checked above"),
                }
            };
            if let Some(delta) = mode
                && has_dirty
            {
                meta.push_block_tiles(b, low, high, BlockOp::Rescale(delta), &mut rescale_jobs);
            }
        }
        // Record touched blocks as pending publish and update cumulative dirty bounds & tiles.
        let mut touched_any = false;
        let words = meta.words_per_plane;
        for &plane_u32 in &dirty.touched {
            let p = plane_u32 as usize;
            let pd = dirty.planes[p];
            if pd.is_empty() {
                continue;
            }
            let src_base = p * words;
            for gpol in 0..dims.gpols {
                let base = (p * dims.gpols + gpol) * dims.terms;
                let terms_iter = active_data
                    .clone()
                    .chain(active_psf.clone().unwrap_or(0..0));
                for t in terms_iter {
                    let b = base + t;
                    let state = &mut meta.blocks[b];
                    if matches!(state.mode, BlockMode::Fixed { .. }) {
                        state.include_plane(pd);
                        state.pending_publish = true;
                        let dst_base = b * words;
                        for w in 0..words {
                            meta.ever_tile_bits[dst_base + w] |= dirty.tile_bits[src_base + w];
                        }
                        touched_any = true;
                    }
                }
            }
        }
        if touched_any {
            meta.merge_dirty(dirty);
            meta.write_gen += 1;
        }
        let slot_ref = &mut self.ring[slot];
        let needed_bytes = num_blocks * size_of::<f32>();
        if slot_ref.scales.bytes < needed_bytes {
            slot_ref.scales = self.device.buffer(needed_bytes)?;
        }
        let scales = slot_ref.scales.slice_mut::<f32>(num_blocks);
        for (dst, state) in scales.iter_mut().zip(&meta.blocks) {
            *dst = match state.mode {
                BlockMode::Fixed { exp } => scale_for_exp(exp),
                BlockMode::Empty | BlockMode::TwoSum => 0.0,
            };
        }
        let svd_rescale = (!rescale_jobs.is_empty())
            .then(|| {
                meta.svd.as_mut().map(|sv| {
                    let jobs: Vec<_> = rescale_jobs
                        .iter()
                        .filter_map(|&(b, lo, hi, op)| match op {
                            BlockOp::Rescale(d) => {
                                sv.rescaled_planes[b / (dims.gpols * dims.terms)] = true;
                                Some((b, lo, hi, d))
                            }
                            BlockOp::ToTwoSum(_) => None,
                        })
                        .collect();
                    jobs
                })
            })
            .flatten();
        drop(meta);
        if let Some(jobs) = svd_rescale {
            self.dispatch_svd_rescale(grid, &jobs)?;
        } else if !rescale_jobs.is_empty() {
            self.dispatch_block_ops(grid, &rescale_jobs, layout_code)?;
        }
        self.publish_tracker.track(grid);
        Ok((true, layout_code))
    }

    fn handle_fixed_fallback(
        &mut self,
        grid: &Arc<MetalGrid>,
        mut meta: std::sync::MutexGuard<'_, FixedMeta>,
        dirty: &DirtyBatch,
        active_data: std::ops::Range<usize>,
        active_psf: Option<std::ops::Range<usize>>,
    ) -> Result<(bool, u32), OperatorError> {
        let dims = grid.dims;
        if meta.ilv28 || meta.ilv46 {
            let was_ilv46 = meta.ilv46;
            let inv_scales: Vec<f32> = meta
                .blocks
                .iter()
                .map(|s| match s.mode {
                    BlockMode::Fixed { exp } => inv_scale_for_exp(exp),
                    BlockMode::Empty | BlockMode::TwoSum => 0.0,
                })
                .collect();
            for s in &mut meta.blocks {
                if matches!(s.mode, BlockMode::Fixed { .. }) {
                    s.mode = BlockMode::TwoSum;
                    s.pending_publish = false;
                }
            }
            meta.ilv28 = false;
            meta.ilv46 = false;
            drop(meta);
            self.exit_interleaved_to_twosum(grid, &inv_scales, was_ilv46)?;
            let mut meta = grid.lock_meta();
            for &plane_u32 in &dirty.touched {
                let p = plane_u32 as usize;
                for gpol in 0..dims.gpols {
                    let base = (p * dims.gpols + gpol) * dims.terms;
                    for t in active_data
                        .clone()
                        .chain(active_psf.clone().unwrap_or(0..0))
                    {
                        meta.blocks[base + t].mode = BlockMode::TwoSum;
                        meta.blocks[base + t].pending_publish = false;
                    }
                }
            }
            return Ok((false, 0));
        }
        // Convert any Fixed blocks touched by this sub-block losslessly to TwoSum.
        let mut convert_jobs = Vec::new();
        for &plane_u32 in &dirty.touched {
            let p = plane_u32 as usize;
            for gpol in 0..dims.gpols {
                let base = (p * dims.gpols + gpol) * dims.terms;
                let terms_iter = active_data
                    .clone()
                    .chain(active_psf.clone().unwrap_or(0..0));
                for t in terms_iter {
                    let b = base + t;
                    if let BlockMode::Fixed { exp } = meta.blocks[b].mode {
                        if meta.blocks[b].has_ever_dirty() {
                            let (low, high) = (meta.blocks[b].ever_low, meta.blocks[b].ever_high);
                            meta.push_block_tiles(
                                b,
                                low,
                                high,
                                BlockOp::ToTwoSum(inv_scale_for_exp(exp)),
                                &mut convert_jobs,
                            );
                        }
                        meta.blocks[b].mode = BlockMode::TwoSum;
                        meta.blocks[b].pending_publish = false;
                    } else if meta.blocks[b].mode == BlockMode::Empty {
                        meta.blocks[b].mode = BlockMode::TwoSum;
                        meta.blocks[b].pending_publish = false;
                    }
                }
            }
        }
        drop(meta);
        if !convert_jobs.is_empty() {
            self.dispatch_block_ops(grid, &convert_jobs, 0)?;
        }
        Ok((false, 0))
    }

    fn dispatch_block_ops(
        &mut self,
        grid: &Arc<MetalGrid>,
        jobs: &[(usize, [u32; 2], [u32; 2], BlockOp)],
        layout_code: u32,
    ) -> Result<(), OperatorError> {
        let to_twosum = matches!(jobs[0].3, BlockOp::ToTwoSum(_));
        let is_ilv = layout_code != 0;
        debug_assert!(!(is_ilv && to_twosum));
        let dims = grid.dims;
        let comp = dims.comp_floats() as u64;
        let comp_bytes = comp as usize * size_of::<f32>();
        let tile_cells = dims.tile_cells() as u64;
        let row_stride = if is_ilv {
            dims.tile_shape[0]
        } else {
            2 * dims.tile_shape[0]
        };
        let block_stride = 2 * tile_cells;
        let pipeline = if to_twosum {
            &self.device.fp_to_twosum
        } else {
            &self.device.rescale_fp
        };
        let failed = OperatorError::Device(DeviceFailure::CommandFailed { code: -1 });
        let command = objc2::rc::autoreleasepool(|_| {
            let command = self.device.queue.commandBuffer().ok_or(failed.clone())?;
            let encoder = command.computeCommandEncoder().ok_or(failed)?;
            encoder.setComputePipelineState(&pipeline.state);
            for &(block, low, high, op) in jobs {
                let height = high[1] - low[1];
                let width = if is_ilv {
                    high[0] - low[0]
                } else {
                    2 * (high[0] - low[0])
                };
                if width == 0 || height == 0 {
                    continue;
                }
                let (delta, inv_scale) = match op {
                    BlockOp::Rescale(d) => (d, 0.0),
                    BlockOp::ToTwoSum(inv) => (0, inv),
                };
                let (plane_offset, pair, slot_count) = match layout_code {
                    1 => {
                        let plane = block / (dims.gpols * dims.terms);
                        let rem = block % (dims.gpols * dims.terms);
                        let gpol = rem / dims.terms;
                        let term = rem % dims.terms;
                        let s_base = (gpol * 7) as u32;
                        let (p, count) = match term {
                            0 => ([(28 << 8) | (1 + s_base), (28 << 8) | (2 + s_base)], 2),
                            1 => ([(28 << 8) | (3 + s_base), (28 << 8) | (4 + s_base)], 2),
                            _ => ([(28 << 8) | (1 + s_base + (term + 2) as u32), 0], 1),
                        };
                        ((plane as u64) * tile_cells * 28, p, count)
                    }
                    2 => {
                        let plane = block / dims.terms;
                        let term = block % dims.terms;
                        let pbase = (plane as u64) * tile_cells * (2 * dims.terms as u64);
                        if term < 2 {
                            let s0 = (term * 2 + 1) as u32;
                            (pbase, [(4 << 8) | s0, (4 << 8) | (s0 + 1)], 2)
                        } else {
                            let s0 = ((term - 2) * 2 + 1) as u32;
                            (
                                pbase + 4 * tile_cells,
                                [(6 << 8) | s0, (6 << 8) | (s0 + 1)],
                                2,
                            )
                        }
                    }
                    _ => ((block as u64) * block_stride, [0, 0], 1),
                };
                for &ilv_slot in &pair[..slot_count] {
                    let params = BlockRectParams {
                        comp,
                        block_offset: plane_offset,
                        row_stride,
                        x0: low[0],
                        y0: low[1],
                        width,
                        height,
                        delta,
                        inv_scale,
                        ilv_slot,
                    };
                    // SAFETY: command retains `grid.buffer`, offsets are 8-byte aligned
                    // disjoint `[pub|lo|hi]` spans, and Metal copies `params`.
                    unsafe {
                        if to_twosum {
                            encoder.setBuffer_offset_atIndex(Some(&grid.buffer.raw), 0, 0);
                            encoder.setBuffer_offset_atIndex(Some(&grid.buffer.raw), comp_bytes, 1);
                            encoder.setBuffer_offset_atIndex(
                                Some(&grid.buffer.raw),
                                2 * comp_bytes,
                                2,
                            );
                            encoder.setBytes_length_atIndex(
                                std::ptr::NonNull::from(&params).cast(),
                                size_of::<BlockRectParams>(),
                                3,
                            );
                        } else {
                            encoder.setBuffer_offset_atIndex(Some(&grid.buffer.raw), comp_bytes, 0);
                            encoder.setBuffer_offset_atIndex(
                                Some(&grid.buffer.raw),
                                2 * comp_bytes,
                                1,
                            );
                            encoder.setBytes_length_atIndex(
                                std::ptr::NonNull::from(&params).cast(),
                                size_of::<BlockRectParams>(),
                                2,
                            );
                        }
                    }
                    encoder.dispatchThreadgroups_threadsPerThreadgroup(
                        MTLSize {
                            width: (width as usize).div_ceil(pipeline.threads),
                            height: height as usize,
                            depth: 1,
                        },
                        MTLSize {
                            width: pipeline.threads,
                            height: 1,
                            depth: 1,
                        },
                    );
                }
            }
            encoder.endEncoding();
            command.commit();
            Ok::<_, OperatorError>(Command(command))
        })?;
        self.last_committed = Some(command.clone());
        self.fold_commands.push(command);
        Ok(())
    }

    fn exit_interleaved_to_twosum(
        &mut self,
        grid: &Arc<MetalGrid>,
        inv_scales: &[f32],
        is_ilv46: bool,
    ) -> Result<(), OperatorError> {
        let dims = grid.dims;
        let comp = dims.comp_floats();
        let comp_bytes = comp * size_of::<f32>();
        let scratch = self.device.buffer(2 * comp_bytes)?;
        let scales_buf = self.device.buffer(std::mem::size_of_val(inv_scales))?;
        let mut scales_buf = scales_buf;
        scales_buf
            .slice_mut::<f32>(inv_scales.len())
            .copy_from_slice(inv_scales);
        let params = FoldParams {
            count: comp as u64,
            row_stride: dims.tile_shape[0],
            block_stride: dims.tile_cells() as u32,
            gpols: dims.gpols as u32,
            terms: dims.terms as u32,
            term_base: 0,
            active_terms: dims.planes as u32,
            tile_count: 0,
            ilv28: if is_ilv46 { 2 } else { 1 },
        };
        let pipeline = if is_ilv46 {
            &self.device.ilv46_to_twosum
        } else {
            &self.device.ilv28_to_twosum
        };
        let failed = OperatorError::Device(DeviceFailure::CommandFailed { code: -1 });
        let command = objc2::rc::autoreleasepool(|_| {
            let command = self.device.queue.commandBuffer().ok_or(failed.clone())?;
            let encoder = command.computeCommandEncoder().ok_or(failed.clone())?;
            encoder.setComputePipelineState(&pipeline.state);
            // SAFETY: command retains all bound buffers; disjoint spans.
            unsafe {
                encoder.setBuffer_offset_atIndex(Some(&grid.buffer.raw), 0, 0);
                encoder.setBuffer_offset_atIndex(Some(&grid.buffer.raw), comp_bytes, 1);
                encoder.setBuffer_offset_atIndex(Some(&grid.buffer.raw), 2 * comp_bytes, 2);
                encoder.setBuffer_offset_atIndex(Some(&scratch.raw), 0, 3);
                encoder.setBuffer_offset_atIndex(Some(&scratch.raw), comp_bytes, 4);
                encoder.setBuffer_offset_atIndex(Some(&scales_buf.raw), 0, 5);
                encoder.setBytes_length_atIndex(
                    std::ptr::NonNull::from(&params).cast(),
                    size_of::<FoldParams>(),
                    6,
                );
            }
            encoder.dispatchThreadgroups_threadsPerThreadgroup(
                MTLSize {
                    width: (dims.tile_shape[0] as usize).div_ceil(pipeline.threads),
                    height: dims.tile_shape[1] as usize,
                    depth: dims.planes,
                },
                MTLSize {
                    width: pipeline.threads,
                    height: 1,
                    depth: 1,
                },
            );
            encoder.endEncoding();
            let blit = command.blitCommandEncoder().ok_or(failed)?;
            // SAFETY: `scratch` holds `2 * comp_bytes`, `grid.buffer` holds `3 * comp_bytes`,
            // the command retains both buffers, and the copy lands in `[comp_bytes..3*comp_bytes]`.
            unsafe {
                blit.copyFromBuffer_sourceOffset_toBuffer_destinationOffset_size(
                    &scratch.raw,
                    0,
                    &grid.buffer.raw,
                    comp_bytes,
                    2 * comp_bytes,
                );
            }
            blit.endEncoding();
            command.commit();
            Ok::<_, OperatorError>(command)
        })?;
        let started = std::time::Instant::now();
        command.waitUntilCompleted();
        self.usage.wait += started.elapsed();
        if self.stage_timing {
            self.usage.completed(&command, true);
        }
        if command.status() == MTLCommandBufferStatus::Error {
            let code = command.error().map_or(-1, |e| e.code() as i64);
            return Err(OperatorError::Device(DeviceFailure::CommandFailed { code }));
        }
        Ok(())
    }

    /// Encode `publish_fixed_to_f32` for all dirty `Fixed` blocks of the
    /// tracked accumulator (without waiting unless the staging buffer is in
    /// flight); returns the published `(grid, target_gen)` for wait completion.
    pub(super) fn flush_fixed_publishes(&mut self) -> Result<(), OperatorError> {
        let Some(grid) = self.publish_tracker.grid.take() else {
            return Ok(());
        };
        if grid.lock_meta().svd.is_some() {
            return self.flush_svd_publish(grid);
        }
        let dims = grid.dims;
        let num_blocks = dims.num_blocks();
        let mut tiles = Vec::new();
        let (target_gen, inv_scales, layout_code) = {
            let mut meta = grid.lock_meta();
            if !meta.has_dirty() {
                return Ok(());
            }
            let any = meta.collect_tiles(&mut tiles);
            if !any {
                return Ok(());
            }
            let inv_scales: Vec<f32> = meta
                .blocks
                .iter()
                .map(|s| match s.mode {
                    BlockMode::Fixed { exp } if s.pending_publish => inv_scale_for_exp(exp),
                    _ => 0.0,
                })
                .collect();
            for s in &mut meta.blocks {
                if matches!(s.mode, BlockMode::Fixed { .. }) {
                    s.pending_publish = false;
                }
            }
            (meta.write_gen, inv_scales, meta.layout_code())
        };
        if inv_scales.iter().all(|&v| v == 0.0) {
            return Ok(());
        }
        // Ensure prior publish finished before rewriting `self.publish_scales`.
        self.wait_publish()?;
        let active_blocks = inv_scales.iter().filter(|&&v| v != 0.0).count() as u64;
        let tile_cells_sum: u64 = tiles
            .iter()
            .map(|t| u64::from((t.wh & 0xffff) / 2) * u64::from(t.wh >> 16))
            .sum();
        let needed_bytes = num_blocks * size_of::<f32>();
        if self.publish_scales.bytes < needed_bytes {
            self.publish_scales = self.device.buffer(needed_bytes)?;
        }
        self.publish_scales
            .slice_mut::<f32>(num_blocks)
            .copy_from_slice(&inv_scales);

        let comp = dims.comp_floats() as u64;
        let comp_bytes = comp as usize * size_of::<f32>();
        let row_stride = 2 * dims.tile_shape[0];
        let block_stride = 2 * dims.tile_cells() as u32;
        let pipeline = &self.device.publish_fp;
        let slices_per_tile = dims.gpols * dims.terms;
        let failed = OperatorError::Device(DeviceFailure::CommandFailed { code: -1 });
        let command = objc2::rc::autoreleasepool(|_| {
            let command = self.device.queue.commandBuffer().ok_or(failed.clone())?;
            let encoder = command.computeCommandEncoder().ok_or(failed)?;
            encoder.setComputePipelineState(&pipeline.state);
            // SAFETY: command retains `grid.buffer` and `self.publish_scales`;
            // offsets match disjoint `[pub | lo | hi]` spans.
            unsafe {
                encoder.setBuffer_offset_atIndex(Some(&grid.buffer.raw), 0, 0);
                encoder.setBuffer_offset_atIndex(Some(&self.publish_scales.raw), 0, 3);
                encoder.setBuffer_offset_atIndex(Some(&grid.buffer.raw), comp_bytes, 4);
                encoder.setBuffer_offset_atIndex(Some(&grid.buffer.raw), 2 * comp_bytes, 5);
            }
            for chunk in tiles.chunks(MAX_TILES_PER_DISPATCH) {
                let mut max_w = 0_usize;
                let mut max_h = 0_usize;
                for tile in chunk {
                    max_w = max_w.max((tile.wh & 0xffff) as usize);
                    max_h = max_h.max((tile.wh >> 16) as usize);
                }
                let params = FoldParams {
                    count: comp,
                    row_stride,
                    block_stride,
                    gpols: dims.gpols as u32,
                    terms: dims.terms as u32,
                    term_base: 0,
                    active_terms: dims.terms as u32,
                    tile_count: chunk.len() as u32,
                    ilv28: layout_code,
                };
                // SAFETY: Metal copies both `params` and `chunk` bytes during call.
                unsafe {
                    encoder.setBytes_length_atIndex(
                        std::ptr::NonNull::from(&params).cast(),
                        size_of::<FoldParams>(),
                        1,
                    );
                    encoder.setBytes_length_atIndex(
                        std::ptr::NonNull::new(chunk.as_ptr().cast_mut())
                            .expect("non-empty chunk")
                            .cast(),
                        size_of_val(chunk),
                        2,
                    );
                }
                encoder.dispatchThreadgroups_threadsPerThreadgroup(
                    MTLSize {
                        width: max_w.div_ceil(pipeline.threads),
                        height: max_h,
                        depth: chunk.len() * slices_per_tile,
                    },
                    MTLSize {
                        width: pipeline.threads,
                        height: 1,
                        depth: 1,
                    },
                );
            }
            encoder.endEncoding();
            command.commit();
            Ok::<_, OperatorError>(Command(command))
        })?;
        self.usage.fold_cells += tile_cells_sum * active_blocks;
        self.last_committed = Some(command.clone());
        self.pending_publish = Some((command, grid, None, target_gen));
        Ok(())
    }
}
