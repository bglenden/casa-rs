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
    MTLCommandBuffer, MTLCommandBufferStatus, MTLCommandEncoder, MTLCommandQueue,
    MTLComputeCommandEncoder, MTLSize,
};

use super::compensation::{FoldParams, FoldTile, MAX_TILES_PER_DISPATCH};
use super::state::Command;
use super::{Kernel, MetalBackend};
use crate::FOLD_TILE_SIDE;
use crate::device::Buffer;
use crate::records::{
    DirtyBatch, KnownTables, LinearPairRecord, P1_PREDICTS, PREDICTS, PlaneDirty, RouteTable,
    SampleRecord,
};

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
const RESIDUAL_HEADROOM: f32 = 4.0;
/// Ramp factor upper bound for unit-magnitude complex phase ramp `cmul`.
const SQRT2_BOUND: f32 = std::f32::consts::SQRT_2;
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
    _pad: u32,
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

    fn has_ever_dirty(self) -> bool {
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
    pub(super) write_gen: u64,
    pub(super) published_gen: u64,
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
            write_gen: 0,
            published_gen: 0,
            nonzero_sumwt_idx: None,
        }
    }

    pub(super) fn reset(&mut self) {
        self.blocks.fill(BlockState::EMPTY);
        self.planes.fill(PlaneDirty::EMPTY);
        self.tile_bits.fill(0);
        self.write_gen = 0;
        self.published_gen = 0;
        self.nonzero_sumwt_idx = None;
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
        let mut tiles = Vec::new();
        if !meta.collect_tiles(&mut tiles) {
            meta.published_gen = meta.published_gen.max(target_gen);
            return;
        }
        let comp = self.dims.comp_floats();
        let row_stride = 2 * (self.dims.tile_shape[0] as usize);
        let block_stride = 2 * self.dims.tile_cells();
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
                        let row =
                            base + (tile.y0 as usize + dy) * row_stride + 2 * (tile.x0 as usize);
                        for dx in 0..width {
                            let idx = row + dx;
                            let lo = lo_slice[idx].to_bits() as u64;
                            let hi = hi_slice[idx].to_bits() as i32 as i64;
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
    fn new(num_blocks: usize) -> Self {
        if num_blocks <= DENSE_BOUNDS_LIMIT {
            Self::Dense(vec![0.0_f32; num_blocks])
        } else {
            Self::Sparse(HashMap::new())
        }
    }

    fn record(&mut self, block: usize, value: f32) {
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

/// Compact per-table `(max_tap_abs, max_tap_l1, dense)` lookup built once per
/// sub-block from `KnownTables` so inner loops avoid hashing.
pub(super) fn table_bound_lut(known: &KnownTables) -> Vec<(f32, f32, bool)> {
    let len = known
        .values()
        .map(|t| t.index as usize + 1)
        .max()
        .unwrap_or(0);
    let mut lut = vec![(0.0_f32, 0.0_f32, false); len];
    for t in known.values() {
        lut[t.index as usize] = (t.max_tap_abs, t.max_tap_l1, t.dense);
    }
    lut
}

/// Dispatch layout facts needed by [`scan_segment_bounds`].
#[derive(Clone, Copy)]
pub(super) struct ScanSpec<'a> {
    pub(super) kernel: Kernel,
    pub(super) npol: usize,
    pub(super) gpols: usize,
    pub(super) terms: usize,
    pub(super) term_base: usize,
    pub(super) term_count: usize,
    pub(super) psf_term_base: usize,
    pub(super) psf_term_count: usize,
    pub(super) model_terms: usize,
    pub(super) weighted: bool,
    pub(super) num_blocks: usize,
    pub(super) adjoint: &'a [RouteTable; 2],
    pub(super) model_info: Option<(f32, bool)>,
    pub(super) lut: &'a [(f32, f32, bool)],
}

/// Scan one prepared segment's records, values, weights, norms, and linear
/// pairs to compute sound per-`(plane, gpol, term)` contribution bounds and
/// detect any non-finite input.
#[allow(clippy::too_many_arguments)]
pub(super) fn scan_segment_bounds(
    spec: ScanSpec<'_>,
    records: &[SampleRecord],
    norms: Option<&[Complex32]>,
    values: &[Complex32],
    weights: &[f32],
    pair_out: Option<&[LinearPairRecord]>,
) -> BlockBounds {
    let mut out = BlockBounds {
        has_nonfinite: false,
        storage: BoundsStorage::new(spec.num_blocks),
        safety: BoundsStorage::new(spec.num_blocks),
    };
    if matches!(spec.kernel, Kernel::NativeResidual) {
        out.has_nonfinite = true;
        return out;
    }
    let (model_max, is_residual) = match spec.model_info {
        Some((m, nonfin)) => {
            if nonfin || !m.is_finite() {
                out.has_nonfinite = true;
                return out;
            }
            (
                m,
                matches!(
                    spec.kernel,
                    Kernel::Residual | Kernel::PredictAndGridResidual | Kernel::LinearCubeResidual
                ),
            )
        }
        None => (0.0, false),
    };
    let is_linear_cube = spec.kernel == Kernel::LinearCubeResidual;
    let is_data_psf = spec.kernel == Kernel::SpreadDataPsf;
    let npol = spec.npol;
    for (local, rec) in records.iter().enumerate() {
        if rec.clip_low[0] >= rec.clip_high[0] || rec.clip_low[1] >= rec.clip_high[1] {
            continue;
        }
        if !is_linear_cube && !rec.spectral.is_finite() {
            out.has_nonfinite = true;
            return out;
        }
        let (tap_abs, _, adj_dense) = spec.lut[rec.table as usize];
        if !tap_abs.is_finite() {
            out.has_nonfinite = true;
            return out;
        }
        let base_idx = local * npol;
        let w_slice = &weights[base_idx..base_idx + npol];
        let v_slice = &values[base_idx..base_idx + npol];
        let mut max_norm = 0.0_f32;
        for vpol in 0..npol {
            let w = w_slice[vpol];
            if !w.is_finite() {
                out.has_nonfinite = true;
                return out;
            }
            if w != 0.0 {
                if (!spec.weighted || is_data_psf)
                    && !(v_slice[vpol].re.is_finite() && v_slice[vpol].im.is_finite())
                {
                    out.has_nonfinite = true;
                    return out;
                }
                if let Some(n_all) = norms {
                    let n = n_all[base_idx + vpol];
                    if !(n.re.is_finite() && n.im.is_finite()) {
                        out.has_nonfinite = true;
                        return out;
                    }
                    max_norm = max_norm.max(n.re.abs()).max(n.im.abs());
                }
            }
        }
        let (pred_amp, pred_est) = if is_residual && model_max > 0.0 {
            if is_linear_cube {
                let lp = pair_out.expect("linear cube pair bounds")[local];
                let mut amp = 0.0_f32;
                let mut est = 0.0_f32;
                if (rec.flags & PREDICTS) != 0 {
                    let (_, l1, d) = spec.lut[rec.prediction_table as usize];
                    let ramp = if d && rec.gradient != [0.0; 2] {
                        SQRT2_BOUND
                    } else {
                        1.0
                    };
                    let a = lp.p0_alpha[0].abs() + lp.p0_alpha[1].abs();
                    amp += model_max * l1 * ramp * a;
                    est += model_max * a;
                }
                if (rec.flags & P1_PREDICTS) != 0 {
                    let t1 = rec.spectral.to_bits() as usize;
                    let (_, l1, d) = spec.lut[t1];
                    let ramp = if d && rec.gradient != [0.0; 2] {
                        SQRT2_BOUND
                    } else {
                        1.0
                    };
                    let a = lp.p1_alpha[0].abs() + lp.p1_alpha[1].abs();
                    amp += model_max * l1 * ramp * a;
                    est += model_max * a;
                }
                (amp * 2.0, est)
            } else if (rec.flags & PREDICTS) != 0 {
                let (_, l1, d) = spec.lut[rec.prediction_table as usize];
                let ramp = if d && rec.gradient != [0.0; 2] {
                    SQRT2_BOUND
                } else {
                    1.0
                };
                let mut taylor = 1.0_f32;
                let mut p = rec.spectral.abs();
                for _ in 1..spec.model_terms {
                    taylor += p;
                    p *= rec.spectral.abs();
                }
                (
                    model_max * l1 * ramp * 2.0 * max_norm * 2.0 * taylor,
                    model_max * max_norm * taylor,
                )
            } else {
                (0.0, 0.0)
            }
        } else {
            (0.0, 0.0)
        };
        if !pred_amp.is_finite() || !pred_est.is_finite() {
            out.has_nonfinite = true;
            return out;
        }
        let ramp_factor = if adj_dense && rec.gradient != [0.0; 2] {
            SQRT2_BOUND
        } else {
            1.0
        };
        let cmul_data = if adj_dense || is_residual { 2.0 } else { 1.0 };
        let cmul_psf = if adj_dense { 2.0 } else { 1.0 };
        let routes = &spec.adjoint[(rec.flags & 1) as usize];
        let plane = rec.plane as usize;
        for r in 0..(routes.count as usize) {
            let mask = routes.vpols[r];
            let mut data_sum = 0.0_f32;
            let mut psf_sum = 0.0_f32;
            for vpol in 0..npol {
                let w = w_slice[vpol];
                if ((mask >> vpol) & 1) != 0 && w != 0.0 {
                    psf_sum += w.abs();
                    if !spec.weighted || is_data_psf {
                        data_sum += v_slice[vpol].re.abs().max(v_slice[vpol].im.abs());
                    }
                }
            }
            if psf_sum == 0.0 {
                continue;
            }
            let pol_base = (plane * spec.gpols + usize::from(routes.gpol[r])) * spec.terms;
            if spec.weighted {
                let base_val = psf_sum * tap_abs * ramp_factor * cmul_psf;
                record_terms(
                    &mut out,
                    pol_base + spec.term_base,
                    spec.term_count,
                    base_val,
                    base_val,
                    rec.spectral,
                );
            } else {
                let (carried, safety_carried) = if is_residual {
                    // Size `block_exp` tightly to the typical residual scale so
                    // residuals keep full ~29-bit precision; track the sound
                    // upper bound separately to guard the 2^54 GPU limit.
                    (
                        data_sum.max(pred_est * psf_sum),
                        (data_sum + pred_amp * psf_sum) * RESIDUAL_HEADROOM,
                    )
                } else {
                    (data_sum, data_sum)
                };
                let base_val = carried * tap_abs * ramp_factor * cmul_data;
                let safety_val = safety_carried * tap_abs * ramp_factor * cmul_data;
                let spec_arg = if is_linear_cube { 0.0 } else { rec.spectral };
                record_terms(
                    &mut out,
                    pol_base + spec.term_base,
                    spec.term_count,
                    base_val,
                    safety_val,
                    spec_arg,
                );
                if is_data_psf {
                    let psf_val = psf_sum * tap_abs * ramp_factor * cmul_psf;
                    record_terms(
                        &mut out,
                        pol_base + spec.psf_term_base,
                        spec.psf_term_count,
                        psf_val,
                        psf_val,
                        rec.spectral,
                    );
                }
            }
        }
    }
    out
}

#[inline]
fn record_terms(
    out: &mut BlockBounds,
    block_base: usize,
    count: usize,
    base: f32,
    safety: f32,
    spectral: f32,
) {
    if !base.is_finite() || !safety.is_finite() {
        out.has_nonfinite = true;
        return;
    }
    let mut power = 1.0_f32;
    let abs_s = spectral.abs();
    for t in 0..count {
        let v = base * power;
        let sv = safety * power;
        if !v.is_finite() || !sv.is_finite() {
            out.has_nonfinite = true;
            return;
        }
        out.storage.record(block_base + t, v);
        out.safety.record(block_base + t, sv);
        power *= abs_s;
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
enum BlockOp {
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
    /// Returns `true` when the sub-block dispatches with `FC_FIXED_POINT == true`.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn prepare_fixed_for_dispatch(
        &mut self,
        slot: usize,
        grid: &Arc<MetalGrid>,
        dirty: &DirtyBatch,
        bounds: &BlockBounds,
        params: &crate::records::Params,
    ) -> Result<bool, OperatorError> {
        let dims = grid.dims;
        let num_blocks = dims.num_blocks();
        let active_data =
            params.term_base as usize..(params.term_base + params.term_count) as usize;
        let active_psf = if params.psf_term_count > 0 {
            Some(
                params.psf_term_base as usize
                    ..(params.psf_term_base + params.psf_term_count) as usize,
            )
        } else {
            None
        };
        let mut needed_exps: Vec<(usize, i32)> = Vec::new();
        let mut fallback = bounds.has_nonfinite;
        if !fallback {
            for (block, bound) in bounds.storage.iter_nonzero() {
                match exp_for_bound(bound) {
                    Some(e) if e != i32::MIN => needed_exps.push((block, e)),
                    Some(_) => {}
                    None => {
                        fallback = true;
                        break;
                    }
                }
            }
        }
        // Guard the 2^54 GPU fast-path limit using the sound upper bound.
        if !fallback {
            let max_safe_scaled = 1_u64.wrapping_shl(52) as f32;
            for (block, sv) in bounds.safety.iter_nonzero() {
                if let Some(&(_, exp)) = needed_exps.iter().find(|&&(b, _)| b == block) {
                    let scaled = sv * scale_for_exp(exp);
                    if !scaled.is_finite() || scaled >= max_safe_scaled {
                        fallback = true;
                        break;
                    }
                }
            }
        }

        let mut meta = grid.lock_meta();
        if !fallback {
            for &plane_u32 in &dirty.touched {
                let p = plane_u32 as usize;
                for gpol in 0..dims.gpols {
                    let base = (p * dims.gpols + gpol) * dims.terms;
                    for t in active_data.clone() {
                        if meta.blocks[base + t].mode == BlockMode::TwoSum {
                            fallback = true;
                            break;
                        }
                    }
                    if let Some(ref psf_r) = active_psf {
                        for t in psf_r.clone() {
                            if meta.blocks[base + t].mode == BlockMode::TwoSum {
                                fallback = true;
                                break;
                            }
                        }
                    }
                    if fallback {
                        break;
                    }
                }
                if fallback {
                    break;
                }
            }
        }

        if fallback {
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
                                convert_jobs.push((
                                    b,
                                    meta.blocks[b].ever_low,
                                    meta.blocks[b].ever_high,
                                    BlockOp::ToTwoSum(inv_scale_for_exp(exp)),
                                ));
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
                self.dispatch_block_ops(grid, &convert_jobs)?;
            }
            return Ok(false);
        }

        // Fixed-point path: initialize Empty blocks, rescale Fixed blocks whose exp increased.
        let mut rescale_jobs = Vec::new();
        for (b, new_exp) in needed_exps {
            let state = &mut meta.blocks[b];
            match state.mode {
                BlockMode::Empty => state.mode = BlockMode::Fixed { exp: new_exp },
                BlockMode::Fixed { exp: old_exp } if new_exp > old_exp => {
                    let delta = (new_exp - old_exp) as u32;
                    if state.has_ever_dirty() {
                        rescale_jobs.push((
                            b,
                            state.ever_low,
                            state.ever_high,
                            BlockOp::Rescale(delta),
                        ));
                    }
                    state.mode = BlockMode::Fixed { exp: new_exp };
                }
                BlockMode::Fixed { .. } => {}
                BlockMode::TwoSum => unreachable!("checked above"),
            }
        }
        // Record touched blocks as pending publish and update cumulative dirty bounds.
        let mut touched_any = false;
        for &plane_u32 in &dirty.touched {
            let p = plane_u32 as usize;
            let pd = dirty.planes[p];
            if pd.is_empty() {
                continue;
            }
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
        drop(meta);
        if !rescale_jobs.is_empty() {
            self.dispatch_block_ops(grid, &rescale_jobs)?;
        }
        self.publish_tracker.track(grid);
        Ok(true)
    }

    fn dispatch_block_ops(
        &mut self,
        grid: &Arc<MetalGrid>,
        jobs: &[(usize, [u32; 2], [u32; 2], BlockOp)],
    ) -> Result<(), OperatorError> {
        let to_twosum = matches!(jobs[0].3, BlockOp::ToTwoSum(_));
        let dims = grid.dims;
        let comp = dims.comp_floats() as u64;
        let comp_bytes = comp as usize * size_of::<f32>();
        let row_stride = 2 * dims.tile_shape[0];
        let block_stride = 2 * dims.tile_cells() as u64;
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
                let width = 2 * (high[0] - low[0]);
                let height = high[1] - low[1];
                if width == 0 || height == 0 {
                    continue;
                }
                let (delta, inv_scale) = match op {
                    BlockOp::Rescale(d) => (d, 0.0),
                    BlockOp::ToTwoSum(inv) => (0, inv),
                };
                let params = BlockRectParams {
                    comp,
                    block_offset: (block as u64) * block_stride,
                    row_stride,
                    x0: low[0],
                    y0: low[1],
                    width,
                    height,
                    delta,
                    inv_scale,
                    _pad: 0,
                };
                // SAFETY: command retains `grid.buffer`, offsets are 8-byte aligned
                // disjoint `[pub|lo|hi]` spans, and Metal copies `params`.
                unsafe {
                    if to_twosum {
                        encoder.setBuffer_offset_atIndex(Some(&grid.buffer.raw), 0, 0);
                        encoder.setBuffer_offset_atIndex(Some(&grid.buffer.raw), comp_bytes, 1);
                        encoder.setBuffer_offset_atIndex(Some(&grid.buffer.raw), 2 * comp_bytes, 2);
                        encoder.setBytes_length_atIndex(
                            std::ptr::NonNull::from(&params).cast(),
                            size_of::<BlockRectParams>(),
                            3,
                        );
                    } else {
                        encoder.setBuffer_offset_atIndex(Some(&grid.buffer.raw), comp_bytes, 0);
                        encoder.setBuffer_offset_atIndex(Some(&grid.buffer.raw), 2 * comp_bytes, 1);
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
            encoder.endEncoding();
            command.commit();
            Ok::<_, OperatorError>(Command(command))
        })?;
        self.last_committed = Some(command.clone());
        self.fold_commands.push(command);
        Ok(())
    }

    /// Encode `publish_fixed_to_f32` for all dirty `Fixed` blocks of the
    /// tracked accumulator (without waiting unless the staging buffer is in
    /// flight); returns the published `(grid, target_gen)` for wait completion.
    pub(super) fn flush_fixed_publishes(&mut self) -> Result<(), OperatorError> {
        let Some(grid) = self.publish_tracker.grid.take() else {
            return Ok(());
        };
        let dims = grid.dims;
        let num_blocks = dims.num_blocks();
        let mut tiles = Vec::new();
        let (target_gen, inv_scales) = {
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
            (meta.write_gen, inv_scales)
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
                    _pad: 0,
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
        self.pending_publish = Some((command, grid, target_gen));
        Ok(())
    }

    pub(super) fn wait_publish(&mut self) -> Result<(), OperatorError> {
        let Some((Command(cmd), grid, target_gen)) = self.pending_publish.take() else {
            return Ok(());
        };
        let started = std::time::Instant::now();
        cmd.waitUntilCompleted();
        self.usage.wait += started.elapsed();
        if self.stage_timing {
            self.usage.completed(&cmd, true);
        }
        if cmd.status() == MTLCommandBufferStatus::Error {
            let code = cmd.error().map_or(-1, |e| e.code() as i64);
            return Err(OperatorError::Device(DeviceFailure::CommandFailed { code }));
        }
        let mut meta = grid.lock_meta();
        meta.published_gen = meta.published_gen.max(target_gen);
        Ok(())
    }

    pub(super) fn check_overflow_flag(&mut self) -> Result<(), OperatorError> {
        let flag = &mut self.overflow_flag;
        if flag.slice::<u32>(1)[0] != 0 {
            flag.slice_mut::<u32>(1)[0] = 0;
            return Err(OperatorError::Device(DeviceFailure::CommandFailed {
                code: -2,
            }));
        }
        Ok(())
    }
}
