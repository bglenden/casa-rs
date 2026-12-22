// SPDX-License-Identifier: LGPL-3.0-or-later
//! SLC-resident UV-tiling planner, 25-way `(table, fine)` sub-bucketing, and
//! runtime [`MetalTuning`] controls for [`super::MetalBackend`].

use super::THREAD_TAPS;
use super::state::Bucket;
use crate::records::{P1_PREDICTS, PREDICTS, SampleRecord, TableRecord};

/// Maximum `fine_rows` supported by `(table, fine)` sub-bucketing (`5 × 5 = 25` bins).
const MAX_FINE_ROWS: usize = 5;
const MAX_FINE_BINS: usize = MAX_FINE_ROWS * MAX_FINE_ROWS;

/// Default square UV-tile side length in complex cells (`0` disables UV-tiling
/// by default; set via [`MetalTuning::tile_dim`] to experiment).
///
/// Real `159_3c129` tracks regressed `MC1` (`spread_data_psf`) `71.3/73.2s →
/// 92.6/91.4s` (`+39.5s`) with `tile_dim = 256`, while untiled `uint_addr` +
/// `ilv46` beat M13 on `MC6` (`50.0/46.9s` vs `54.2/51.1s`) and `-10% to -11%`
/// on `m14_ab_probe`. Keep `FC_TILED` implemented behind [`MetalTuning`].
pub const DEFAULT_TILE_DIM: u32 = 0;

/// Default per-plane active `lo` accumulator byte threshold (`32 MiB`) used to
/// keep UV-tiling gated on large grids and `FC_CACHE_TAP` gated on
/// SLC-resident grids.
pub const DEFAULT_TILE_THRESHOLD_BYTES: u64 = 32 * 1024 * 1024;

/// Default active grid byte budget per concurrent UV-tile wave (`u64::MAX` =
/// zero inter-tile barriers).
///
/// Spatially disjoint UV tiles never touch the same grid cell, so barriers
/// between tile waves are only an SLC hint. Gate 0 M14 Wave 2A on Apple M4
/// measured `t256_wMAX` (`0` barriers) `-17.5% to -18.6%` faster on `MC1`
/// (`SpreadDataPsf`) and `-5.9% to -7.0%` faster on `MC2` (`Residual`) vs
/// `5 MiB` (`wave_tiles = 2`) while preserving tile-ordered SLC locality.
pub const DEFAULT_SLC_WAVE_BYTES: u64 = u64::MAX;

/// Default minimum sample count in a large-support table bucket before
/// splitting into up to 25 `(table, oy * fine_rows + ox)` sub-buckets.
pub const DEFAULT_FINE_BUCKET_MIN_LEN: usize = 4096;

/// Runtime specialization and UV-tiling knobs for [`super::MetalBackend`].
///
/// Defaults match the M14 Wave 2B configuration. Callers (such as Gate 0
/// probes) may override fields via [`super::MetalBackend::with_tuning`] to A/B
/// test each optimization independently without environment variables.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MetalTuning {
    /// Square UV-tile side length in complex cells (`0` disables UV-tiling).
    pub tile_dim: u32,
    /// Minimum per-plane active `lo` byte size before UV-tiling activates.
    /// Setting `0` also permits UV-tiling on separable grids in tests.
    pub tile_threshold_bytes: u64,
    /// Target active `lo` bytes per concurrent UV-tile wave in SLC.
    pub slc_wave_bytes: u64,
    /// Minimum samples in a large-support table bucket before `(table, fine)`
    /// sub-bucketing (`usize::MAX` disables sub-bucketing).
    pub fine_bucket_min_len: usize,
    /// Enable `threadgroup float2` CF-tap caching in `residual` and
    /// `predict_and_grid_residual` (`FC_CACHE_TAP`).
    pub enable_cache_tap: bool,
    /// Enable split `ilv4` (`data`) + `ilv6` (`psf`) cell-interleaved layout
    /// for `gpols == 1`, `2(+3)`-term fixed-point grids (`FC_ILV46`).
    pub enable_ilv46: bool,
    /// Enable 32-bit `uint` grid addressing when `grid_floats < 2^31`
    /// (`FC_UINT_ADDR`).
    pub enable_uint_addr: bool,
}

impl Default for MetalTuning {
    fn default() -> Self {
        Self {
            tile_dim: DEFAULT_TILE_DIM,
            tile_threshold_bytes: DEFAULT_TILE_THRESHOLD_BYTES,
            slc_wave_bytes: DEFAULT_SLC_WAVE_BYTES,
            fine_bucket_min_len: DEFAULT_FINE_BUCKET_MIN_LEN,
            enable_cache_tap: true,
            enable_ilv46: true,
            enable_uint_addr: true,
        }
    }
}

/// One UV-tile dispatch bucket referencing `slot.tile_order[offset..offset + len]`.
#[derive(Clone, Copy, Debug)]
pub(super) struct TileBucket {
    pub(super) tile_id: u32,
    pub(super) clip_low: [u32; 2],
    pub(super) clip_high: [u32; 2],
    pub(super) bucket: Bucket,
}

/// Planned UV-tiled dispatch list for one ring slot.
#[derive(Default)]
pub(super) struct TilePlan {
    pub(super) active: bool,
    pub(super) wave_tiles: usize,
    pub(super) total_indices: usize,
    pub(super) buckets: Vec<TileBucket>,
}

impl TilePlan {
    pub(super) fn clear(&mut self) {
        self.active = false;
        self.wave_tiles = 1;
        self.total_indices = 0;
        self.buckets.clear();
    }
}

/// Reusable host scratch for `(table, fine)` sub-bucketing and UV-tiling.
pub(super) struct TileScratch {
    fine_counts: [usize; MAX_FINE_BINS],
    fine_offsets: [usize; MAX_FINE_BINS],
    fine_write: [usize; MAX_FINE_BINS],
    fine_tmp: Vec<u32>,
    tile_counts: Vec<usize>,
    tile_offsets: Vec<usize>,
    tile_write: Vec<usize>,
    pub(super) tile_indices: Vec<u32>,
    sub_counts: Vec<usize>,
    sub_offsets: Vec<usize>,
    sub_write: Vec<usize>,
    sub_bins: Vec<u32>,
    sub_ramp: Vec<usize>,
    tmp_buckets: Vec<Bucket>,
}

impl TileScratch {
    pub(super) fn new() -> Self {
        Self {
            fine_counts: [0; MAX_FINE_BINS],
            fine_offsets: [0; MAX_FINE_BINS],
            fine_write: [0; MAX_FINE_BINS],
            fine_tmp: Vec::new(),
            tile_counts: Vec::new(),
            tile_offsets: Vec::new(),
            tile_write: Vec::new(),
            tile_indices: Vec::new(),
            sub_counts: Vec::new(),
            sub_offsets: Vec::new(),
            sub_write: Vec::new(),
            sub_bins: Vec::new(),
            sub_ramp: Vec::new(),
            tmp_buckets: Vec::new(),
        }
    }
}

#[inline]
pub(super) fn fine_rows_for_table(t: TableRecord) -> usize {
    if t.dense == 0 {
        return 0;
    }
    let centre = usize::from(t.oversampling).div_ceil(2);
    2 * centre + 1
}

/// Maximum `threadgroup` bytes needed to cache `t`'s dense complex taps for one
/// SIMD group (`16`-byte aligned), or `None` when caching is ineligible.
///
/// Caps total per-SIMD-group TG memory at `max_tg_bytes / 8` (`4 KiB` per
/// SIMD group / `16 KiB` per 4-SIMD-group threadgroup on Apple M4's `32 KiB`
/// limit), preserving `samples_per_group == 4` and enabling `19²` (`2.83 KiB`
/// taps + `304 B` ramp = `3.13 KiB` on `sunspot`, `-11.6% to -18.0%` in M4
/// micro-probes and `34.4s` vs `48.1s` `acc` on `148` vs `157_sunspot`).
#[inline]
pub(super) fn tap_cache_bytes(
    t: TableRecord,
    single_route: bool,
    ramped: bool,
    max_tg_bytes: usize,
) -> Option<(usize, usize)> {
    if t.dense == 0 {
        return None;
    }
    if !single_route && t.mueller_planes != 1 {
        return None;
    }
    let sx = usize::from(t.support[0]);
    let sy = usize::from(t.support[1]);
    let taps = sx.checked_mul(sy)?;
    if taps == 0 {
        return None;
    }
    // Keep each SIMD group's slice 16-byte aligned (even number of `float2`).
    let stride_elems = taps.next_multiple_of(2);
    let tap_bytes = stride_elems.checked_mul(size_of::<[f32; 2]>())?;
    let ramp_bytes = if ramped {
        ((sx + sy) * size_of::<[f32; 2]>())
            .max(16)
            .next_multiple_of(16)
    } else {
        0
    };
    let state_bytes = if single_route {
        0
    } else {
        super::SIMD_SPREAD_STATE_BYTES
    };
    let per_simd_budget = max_tg_bytes / 8;
    if tap_bytes + ramp_bytes + state_bytes > per_simd_budget {
        return None;
    }
    Some((stride_elems, tap_bytes))
}

/// Per-plane active `lo` accumulator byte footprint (`cells * gpols * terms * 8`).
#[inline]
pub(super) fn per_plane_lo_bytes(
    tile_shape: [u32; 2],
    gpols: u32,
    active_terms: u32,
    psf_active_terms: u32,
) -> u64 {
    let tile_cells = u64::from(tile_shape[0]).saturating_mul(u64::from(tile_shape[1]));
    let total_active_terms = u64::from(active_terms).saturating_add(u64::from(psf_active_terms));
    tile_cells
        .saturating_mul(u64::from(gpols))
        .saturating_mul(total_active_terms)
        .saturating_mul(8)
}

/// Compute `cache_tap` and aligned `tap_stride` for one large-support table bucket.
///
/// Restricted to SLC-resident grids (`per_plane_lo_bytes <=
/// DEFAULT_TILE_THRESHOLD_BYTES`) so `sunspot` (`~2–4 MiB`) and `3c391`
/// (`~1–2 MiB`) keep CF-tap caching enabled while DRAM-bound grids like
/// `3c129` (`~267 MiB`) stay uncached.
#[allow(clippy::too_many_arguments)]
#[inline]
pub(super) fn bucket_tap_cache(
    kernel: super::Kernel,
    table: TableRecord,
    single_route: bool,
    ramped: bool,
    enable_cache_tap: bool,
    per_plane_lo_bytes: u64,
    max_tg_bytes: usize,
) -> (bool, usize) {
    if !enable_cache_tap
        || per_plane_lo_bytes > DEFAULT_TILE_THRESHOLD_BYTES
        || !matches!(
            kernel,
            super::Kernel::Residual | super::Kernel::PredictAndGridResidual
        )
    {
        return (false, 0);
    }
    match tap_cache_bytes(table, single_route, ramped, max_tg_bytes) {
        Some((stride, _)) => (true, stride),
        None => (false, 0),
    }
}

/// Sub-sort `order[offset..offset + len]` in place by `oy * fine_rows + ox`
/// when `len >= min_len` and `table` is a dense CF with `2 <= fine_rows <= 5`.
/// Emits one `Bucket` per non-empty fine bin (or one combined bucket when
/// ineligible or only one fine bin is populated).
#[allow(clippy::too_many_arguments)]
pub(super) fn push_table_buckets_with_fine(
    records: &[SampleRecord],
    order: &mut [u32],
    offset: usize,
    len: usize,
    table: TableRecord,
    separable: bool,
    ramp_stride: usize,
    cache_tap: bool,
    tap_stride: usize,
    min_len: usize,
    buckets: &mut Vec<Bucket>,
    scratch: &mut TileScratch,
) {
    let fine_rows = fine_rows_for_table(table);
    let can_split = len >= min_len && table.dense != 0 && (2..=MAX_FINE_ROWS).contains(&fine_rows);
    if !can_split {
        buckets.push(Bucket {
            offset,
            len,
            single: false,
            separable,
            ramp_stride,
            use_order: true,
            hot_tile: None,
            cache_tap,
            tap_stride,
        });
        return;
    }
    let fine_bins = fine_rows * fine_rows;
    scratch.fine_counts[..fine_bins].fill(0);
    let slice = &order[offset..offset + len];
    for &idx in slice {
        let fine = records[idx as usize].fine;
        let bin = (usize::from(fine[1]) * fine_rows + usize::from(fine[0])).min(fine_bins - 1);
        scratch.fine_counts[bin] += 1;
    }
    let nonempty = scratch.fine_counts[..fine_bins]
        .iter()
        .filter(|&&c| c > 0)
        .count();
    if nonempty <= 1 {
        buckets.push(Bucket {
            offset,
            len,
            single: false,
            separable,
            ramp_stride,
            use_order: true,
            hot_tile: None,
            cache_tap,
            tap_stride,
        });
        return;
    }
    let mut cursor = 0_usize;
    for b in 0..fine_bins {
        scratch.fine_offsets[b] = cursor;
        scratch.fine_write[b] = cursor;
        cursor += scratch.fine_counts[b];
    }
    if scratch.fine_tmp.len() < len {
        scratch.fine_tmp.resize(len, 0);
    }
    let tmp = &mut scratch.fine_tmp[..len];
    for &idx in slice {
        let fine = records[idx as usize].fine;
        let bin = (usize::from(fine[1]) * fine_rows + usize::from(fine[0])).min(fine_bins - 1);
        tmp[scratch.fine_write[bin]] = idx;
        scratch.fine_write[bin] += 1;
    }
    order[offset..offset + len].copy_from_slice(tmp);
    for b in 0..fine_bins {
        let blen = scratch.fine_counts[b];
        if blen > 0 {
            buckets.push(Bucket {
                offset: offset + scratch.fine_offsets[b],
                len: blen,
                single: false,
                separable,
                ramp_stride,
                use_order: true,
                hot_tile: None,
                cache_tap,
                tap_stride,
            });
        }
    }
}

/// Parameters controlling whether and how UV-tiling activates for one slot.
#[derive(Clone, Copy)]
pub(super) struct TileConfig {
    pub(super) kernel: super::Kernel,
    pub(super) tile_shape: [u32; 2],
    pub(super) planes: usize,
    pub(super) gpols: u32,
    pub(super) active_terms: u32,
    pub(super) psf_active_terms: u32,
    pub(super) all_separable: bool,
    pub(super) is_ilv46: bool,
    pub(super) tuning: MetalTuning,
    pub(super) write_residual: bool,
}

impl TileConfig {
    /// Per-plane active `lo` accumulator byte footprint for this config.
    pub(super) fn lo_bytes(self) -> u64 {
        per_plane_lo_bytes(
            self.tile_shape,
            self.gpols,
            self.active_terms,
            self.psf_active_terms,
        )
    }

    /// Returns `true` when this dispatch should run through the UV-tiled path.
    pub(super) fn should_tile(self) -> bool {
        if self.tuning.tile_dim == 0
            || self.planes != 1
            || self.write_residual
            || !matches!(
                self.kernel,
                super::Kernel::Spread
                    | super::Kernel::SpreadDataPsf
                    | super::Kernel::NativeResidual
                    | super::Kernel::Residual
            )
        {
            return false;
        }
        if self.tile_shape[0] <= self.tuning.tile_dim && self.tile_shape[1] <= self.tuning.tile_dim
        {
            return false;
        }
        if self.tuning.tile_threshold_bytes > 0 && self.all_separable {
            return false;
        }
        self.lo_bytes() > self.tuning.tile_threshold_bytes
    }

    fn wave_tiles(self) -> usize {
        let side = u64::from(self.tuning.tile_dim);
        let tile_cells = side * side;
        let lo_bytes = if self.is_ilv46 {
            let data_u32 = u64::from(self.active_terms) * 2;
            let psf_u32 = u64::from(self.psf_active_terms) * 2;
            tile_cells * (data_u32 + psf_u32) * 4
        } else {
            let terms = u64::from(self.active_terms + self.psf_active_terms);
            tile_cells * u64::from(self.gpols) * terms * 8
        };
        if self.tuning.slc_wave_bytes == u64::MAX {
            return usize::MAX;
        }
        self.tuning
            .slc_wave_bytes
            .checked_div(lo_bytes)
            .map_or(1, |n| n.max(1).min(usize::MAX as u64) as usize)
    }
}

/// Build the UV-tiled scatter list (`scratch.tile_indices`) and per-`(tile,
/// bucket)` dispatch metadata inside `plan` without duplicating `SampleRecord`s.
#[allow(clippy::too_many_arguments)]
pub(super) fn build_tile_plan(
    cfg: TileConfig,
    records: &[SampleRecord],
    tables: &[TableRecord],
    global_ramp_stride: usize,
    plan: &mut TilePlan,
    scratch: &mut TileScratch,
) {
    plan.clear();
    if !cfg.should_tile() || records.is_empty() {
        return;
    }
    let tile_dim = cfg.tuning.tile_dim;
    let [nx, ny] = cfg.tile_shape;
    let tiles_x = nx.div_ceil(tile_dim) as usize;
    let tiles_y = ny.div_ceil(tile_dim) as usize;
    let num_tiles = tiles_x * tiles_y;
    scratch.tile_counts.clear();
    scratch.tile_counts.resize(num_tiles, 0);

    let mut total_overlaps = 0_usize;
    for rec in records {
        let t = tables[rec.table as usize];
        let sx = i32::from(t.support[0]);
        let sy = if t.dense == 0 {
            sx
        } else {
            i32::from(t.support[1])
        };
        let x_lo = rec.clip_low[0].max(rec.origin[0]);
        let x_hi = rec.clip_high[0].min(rec.origin[0] + sx);
        let y_lo = rec.clip_low[1].max(rec.origin[1]);
        let y_hi = rec.clip_high[1].min(rec.origin[1] + sy);
        if x_lo >= x_hi || y_lo >= y_hi {
            continue;
        }
        let tx0 = (x_lo as u32 / tile_dim) as usize;
        let tx1 = ((x_hi - 1) as u32 / tile_dim) as usize;
        let ty0 = (y_lo as u32 / tile_dim) as usize;
        let ty1 = ((y_hi - 1) as u32 / tile_dim) as usize;
        for ty in ty0..=ty1 {
            let row = ty * tiles_x;
            for tx in tx0..=tx1 {
                scratch.tile_counts[row + tx] += 1;
                total_overlaps += 1;
            }
        }
    }
    if total_overlaps == 0 {
        return;
    }
    scratch.tile_offsets.clear();
    scratch.tile_offsets.resize(num_tiles, 0);
    let mut cursor = 0_usize;
    for (off, &c) in scratch.tile_offsets.iter_mut().zip(&scratch.tile_counts) {
        *off = cursor;
        cursor += c;
    }
    scratch.tile_write.clear();
    scratch.tile_write.extend_from_slice(&scratch.tile_offsets);
    scratch.tile_indices.clear();
    scratch.tile_indices.resize(total_overlaps, 0);

    for (i, rec) in records.iter().enumerate() {
        let t = tables[rec.table as usize];
        let sx = i32::from(t.support[0]);
        let sy = if t.dense == 0 {
            sx
        } else {
            i32::from(t.support[1])
        };
        let x_lo = rec.clip_low[0].max(rec.origin[0]);
        let x_hi = rec.clip_high[0].min(rec.origin[0] + sx);
        let y_lo = rec.clip_low[1].max(rec.origin[1]);
        let y_hi = rec.clip_high[1].min(rec.origin[1] + sy);
        if x_lo >= x_hi || y_lo >= y_hi {
            continue;
        }
        let tx0 = (x_lo as u32 / tile_dim) as usize;
        let tx1 = ((x_hi - 1) as u32 / tile_dim) as usize;
        let ty0 = (y_lo as u32 / tile_dim) as usize;
        let ty1 = ((y_hi - 1) as u32 / tile_dim) as usize;
        for ty in ty0..=ty1 {
            let row = ty * tiles_x;
            for tx in tx0..=tx1 {
                let tid = row + tx;
                scratch.tile_indices[scratch.tile_write[tid]] = i as u32;
                scratch.tile_write[tid] += 1;
            }
        }
    }

    // For Pass 2 of Residual we dispatch `Spread`, so single/SIMD depends only on adjoint table.
    let is_sep_fast = |t: TableRecord| t.dense == 0 && t.support[0] <= 16;
    let table_taps = |t: TableRecord| usize::from(t.support[0]) * usize::from(t.support[1]);
    let table_ramp = |t: TableRecord| {
        if t.dense != 0 {
            usize::from(t.support[0]) + usize::from(t.support[1])
        } else {
            0
        }
    };
    let num_tables = tables.len();
    let total_bins = 2 + num_tables;
    let mut tmp_buckets = std::mem::take(&mut scratch.tmp_buckets);
    let mut tile_indices = std::mem::take(&mut scratch.tile_indices);
    for tid in 0..num_tiles {
        let len = scratch.tile_counts[tid];
        if len == 0 {
            continue;
        }
        let off = scratch.tile_offsets[tid];
        let tx = (tid % tiles_x) as u32;
        let ty = (tid / tiles_x) as u32;
        let clip_low = [tx * tile_dim, ty * tile_dim];
        let clip_high = [((tx + 1) * tile_dim).min(nx), ((ty + 1) * tile_dim).min(ny)];
        tmp_buckets.clear();
        sub_bucket_tile(
            records,
            tables,
            &mut tile_indices[off..off + len],
            off,
            global_ramp_stride,
            cfg.tuning.fine_bucket_min_len,
            is_sep_fast,
            table_taps,
            table_ramp,
            total_bins,
            &mut tmp_buckets,
            scratch,
        );
        for b in tmp_buckets.drain(..) {
            plan.buckets.push(TileBucket {
                tile_id: tid as u32,
                clip_low,
                clip_high,
                bucket: b,
            });
        }
    }
    scratch.tmp_buckets = tmp_buckets;
    scratch.tile_indices = tile_indices;
    plan.active = !plan.buckets.is_empty();
    plan.wave_tiles = cfg.wave_tiles();
    plan.total_indices = total_overlaps;
}

/// Group `slice` (representing `tile_indices[base_off..base_off + len]`) by
/// `(small_sep, small_dense, large_table[, fine])`.
#[allow(clippy::too_many_arguments)]
fn sub_bucket_tile(
    records: &[SampleRecord],
    tables: &[TableRecord],
    slice: &mut [u32],
    base_off: usize,
    global_ramp_stride: usize,
    fine_min_len: usize,
    is_sep_fast: impl Fn(TableRecord) -> bool,
    table_taps: impl Fn(TableRecord) -> usize,
    table_ramp: impl Fn(TableRecord) -> usize,
    total_bins: usize,
    out: &mut Vec<Bucket>,
    scratch: &mut TileScratch,
) {
    let len = slice.len();
    scratch.sub_counts.clear();
    scratch.sub_counts.resize(total_bins, 0);
    scratch.sub_ramp.clear();
    scratch.sub_ramp.resize(tables.len(), 0);
    if scratch.sub_bins.len() < len {
        scratch.sub_bins.resize(len, 0);
    }
    for (pos, &idx) in slice.iter().enumerate() {
        let rec = &records[idx as usize];
        let t = tables[rec.table as usize];
        let bin = if table_taps(t) <= THREAD_TAPS {
            if is_sep_fast(t) { 0 } else { 1 }
        } else {
            let tidx = rec.table as usize;
            scratch.sub_ramp[tidx] = scratch.sub_ramp[tidx].max(table_ramp(t));
            2 + tidx
        };
        scratch.sub_bins[pos] = bin as u32;
        scratch.sub_counts[bin] += 1;
    }
    scratch.sub_offsets.clear();
    scratch.sub_offsets.resize(total_bins, 0);
    let mut cursor = 0_usize;
    for (o, &c) in scratch.sub_offsets.iter_mut().zip(&scratch.sub_counts) {
        *o = cursor;
        cursor += c;
    }
    scratch.sub_write.clear();
    scratch.sub_write.extend_from_slice(&scratch.sub_offsets);
    if scratch.fine_tmp.len() < len {
        scratch.fine_tmp.resize(len, 0);
    }
    for (pos, &idx) in slice.iter().enumerate() {
        let b = scratch.sub_bins[pos] as usize;
        scratch.fine_tmp[scratch.sub_write[b]] = idx;
        scratch.sub_write[b] += 1;
    }
    slice.copy_from_slice(&scratch.fine_tmp[..len]);
    for (bin, separable) in [(0usize, true), (1usize, false)] {
        let c = scratch.sub_counts[bin];
        if c > 0 {
            out.push(Bucket {
                offset: base_off + scratch.sub_offsets[bin],
                len: c,
                single: true,
                separable,
                ramp_stride: 0,
                use_order: true,
                hot_tile: None,
                cache_tap: false,
                tap_stride: 0,
            });
        }
    }
    let start = out.len();
    for (tidx, &table) in tables.iter().enumerate() {
        let c = scratch.sub_counts[2 + tidx];
        if c > 0 {
            let bstart = out.len();
            push_table_buckets_with_fine(
                records,
                slice,
                scratch.sub_offsets[2 + tidx],
                c,
                table,
                is_sep_fast(table) && scratch.sub_ramp[tidx] == 0,
                scratch.sub_ramp[tidx].min(global_ramp_stride),
                false,
                0,
                fine_min_len,
                out,
                scratch,
            );
            for b in &mut out[bstart..] {
                b.offset += base_off;
            }
        }
    }
    let _ = start;
}

/// Sort `order` by `(anchor_tile, table[, fine])` for Pass 1
/// (`ResidualPredictOnly`) so `model` reads stay SLC-resident without
/// duplicating straddlers.
#[allow(clippy::too_many_arguments)]
pub(super) fn build_anchor_predict_buckets(
    records: &[SampleRecord],
    tables: &[TableRecord],
    tile_shape: [u32; 2],
    tile_dim: u32,
    global_ramp_stride: usize,
    fine_min_len: usize,
    order: &mut [u32],
    buckets: &mut Vec<Bucket>,
    scratch: &mut TileScratch,
) {
    buckets.clear();
    let count = records.len();
    if count == 0 {
        return;
    }
    let [nx, ny] = tile_shape;
    let tiles_x = nx.div_ceil(tile_dim) as usize;
    let tiles_y = ny.div_ceil(tile_dim) as usize;
    let num_tiles = tiles_x * tiles_y;
    scratch.tile_counts.clear();
    scratch.tile_counts.resize(num_tiles, 0);
    if scratch.sub_bins.len() < count {
        scratch.sub_bins.resize(count, 0);
    }
    for (i, rec) in records.iter().enumerate() {
        let t = tables[rec.prediction_table as usize];
        let sx = i32::from(t.support[0]);
        let sy = if t.dense == 0 {
            sx
        } else {
            i32::from(t.support[1])
        };
        let cx = (rec.origin[0] + sx / 2).clamp(0, nx as i32 - 1) as u32;
        let cy = (rec.origin[1] + sy / 2).clamp(0, ny as i32 - 1) as u32;
        let tid = (cy / tile_dim) as usize * tiles_x + (cx / tile_dim) as usize;
        scratch.sub_bins[i] = tid as u32;
        scratch.tile_counts[tid] += 1;
    }
    scratch.tile_offsets.clear();
    scratch.tile_offsets.resize(num_tiles, 0);
    let mut cursor = 0_usize;
    for (o, &c) in scratch.tile_offsets.iter_mut().zip(&scratch.tile_counts) {
        *o = cursor;
        cursor += c;
    }
    scratch.tile_write.clear();
    scratch.tile_write.extend_from_slice(&scratch.tile_offsets);
    for (i, &tid) in scratch.sub_bins[..count].iter().enumerate() {
        let t = tid as usize;
        order[scratch.tile_write[t]] = i as u32;
        scratch.tile_write[t] += 1;
    }

    let is_sep_fast = |t: TableRecord| t.dense == 0 && t.support[0] <= 16;
    let table_taps = |t: TableRecord| usize::from(t.support[0]) * usize::from(t.support[1]);
    let table_ramp = |t: TableRecord| {
        if t.dense != 0 {
            usize::from(t.support[0]) + usize::from(t.support[1])
        } else {
            0
        }
    };
    let num_tables = tables.len();
    let total_bins = 2 + num_tables;
    // Wait: `sub_bins` holds `tid` for `0..count`; copy out slice range before sub-bucketing.
    for tid in 0..num_tiles {
        let len = scratch.tile_counts[tid];
        if len == 0 {
            continue;
        }
        let off = scratch.tile_offsets[tid];
        let slice = &mut order[off..off + len];
        scratch.sub_counts.clear();
        scratch.sub_counts.resize(total_bins, 0);
        scratch.sub_ramp.clear();
        scratch.sub_ramp.resize(num_tables, 0);
        if scratch.fine_tmp.len() < 2 * len {
            scratch.fine_tmp.resize(2 * len, 0);
        }
        // First half of `fine_tmp` holds per-sample bin; second half holds sorted output.
        for (pos, &idx) in slice.iter().enumerate() {
            let rec = &records[idx as usize];
            let adj_t = tables[rec.table as usize];
            let mut max_taps = table_taps(adj_t);
            let mut r_stride = table_ramp(adj_t);
            if (rec.flags & PREDICTS) != 0 && rec.prediction_table != rec.table {
                let fwd = tables[rec.prediction_table as usize];
                max_taps = max_taps.max(table_taps(fwd));
                r_stride = r_stride.max(table_ramp(fwd));
            }
            if (rec.flags & P1_PREDICTS) != 0 {
                let fwd = tables[rec.prediction_table as usize];
                max_taps = max_taps.max(table_taps(fwd));
                r_stride = r_stride.max(table_ramp(fwd));
            }
            let bin = if max_taps <= THREAD_TAPS {
                if is_sep_fast(adj_t) { 0 } else { 1 }
            } else {
                let pt = rec.prediction_table as usize;
                scratch.sub_ramp[pt] = scratch.sub_ramp[pt].max(r_stride);
                2 + pt
            };
            scratch.fine_tmp[pos] = bin as u32;
            scratch.sub_counts[bin] += 1;
        }
        scratch.sub_offsets.clear();
        scratch.sub_offsets.resize(total_bins, 0);
        let mut c_off = 0_usize;
        for (o, &c) in scratch.sub_offsets.iter_mut().zip(&scratch.sub_counts) {
            *o = c_off;
            c_off += c;
        }
        scratch.sub_write.clear();
        scratch.sub_write.extend_from_slice(&scratch.sub_offsets);
        for (pos, &idx) in slice.iter().enumerate() {
            let b = scratch.fine_tmp[pos] as usize;
            scratch.fine_tmp[len + scratch.sub_write[b]] = idx;
            scratch.sub_write[b] += 1;
        }
        slice.copy_from_slice(&scratch.fine_tmp[len..2 * len]);
        for (bin, separable) in [(0usize, true), (1usize, false)] {
            let c = scratch.sub_counts[bin];
            if c > 0 {
                buckets.push(Bucket {
                    offset: off + scratch.sub_offsets[bin],
                    len: c,
                    single: true,
                    separable,
                    ramp_stride: 0,
                    use_order: true,
                    hot_tile: None,
                    cache_tap: false,
                    tap_stride: 0,
                });
            }
        }
        for (tidx, &table) in tables.iter().enumerate() {
            let c = scratch.sub_counts[2 + tidx];
            if c > 0 {
                let bstart = buckets.len();
                push_table_buckets_with_fine(
                    records,
                    slice,
                    scratch.sub_offsets[2 + tidx],
                    c,
                    table,
                    is_sep_fast(table) && scratch.sub_ramp[tidx] == 0,
                    scratch.sub_ramp[tidx].min(global_ramp_stride),
                    false,
                    0,
                    fine_min_len,
                    buckets,
                    scratch,
                );
                for b in &mut buckets[bstart..] {
                    b.offset += off;
                }
            }
        }
    }
}

/// Exact worst-case extra device bytes allocated for `slot.tile_order` across
/// all ring slots when UV-tiling is active on supports `<= tile_dim`.
///
/// Each sample overlapping at most `4` tiles (`2 × 2` corner straddler) emits
/// at most `4` `u32` indices per slot (`RING * 4 * MAX_SUB * 4 B = 4.00 MiB`).
/// Non-tiled grids allocate no `tile_order` buffer (`16 B` placeholder/slot).
#[must_use]
pub const fn uv_tile_order_max_bytes() -> u64 {
    (crate::RING * crate::MAX_SUB * 4 * size_of::<u32>()) as u64
}

#[cfg(test)]
mod tests {
    use super::*;

    fn dense_table(support: u16) -> TableRecord {
        TableRecord {
            offset: 0,
            support: [support, support],
            oversampling: 4,
            mueller_planes: 1,
            dense: 1,
        }
    }

    #[test]
    fn tap_cache_bytes_enforces_eighth_tg_occupancy_cap() {
        let max_tg = 32 * 1024;
        for sup in [11, 15, 19] {
            assert!(tap_cache_bytes(dense_table(sup), true, false, max_tg).is_some());
            assert!(tap_cache_bytes(dense_table(sup), true, true, max_tg).is_some());
            assert!(tap_cache_bytes(dense_table(sup), false, true, max_tg).is_some());
        }
        // 21^2 fits single-route (3872 B <= 4096 B) but exceeds cap with SimdSpreadState (4112 B).
        assert!(tap_cache_bytes(dense_table(21), true, false, max_tg).is_some());
        assert!(tap_cache_bytes(dense_table(21), true, true, max_tg).is_some());
        assert!(tap_cache_bytes(dense_table(21), false, true, max_tg).is_none());
        for sup in [23, 25, 31, 33, 45, 47, 63, 65] {
            assert!(
                tap_cache_bytes(dense_table(sup), true, false, max_tg).is_none(),
                "sup={sup} must stay uncached to preserve spg=4 occupancy"
            );
        }
    }

    #[test]
    fn default_tile_dim_disabled_and_bucket_tap_cache_gates_slc() {
        assert_eq!(DEFAULT_TILE_DIM, 0);
        assert_eq!(MetalTuning::default().tile_dim, 0);
        let max_tg = 32 * 1024;
        let sunspot_lo = per_plane_lo_bytes([270, 513], 1, 2, 0);
        let c391_lo = per_plane_lo_bytes([247, 481], 1, 2, 0);
        let c129_lo = per_plane_lo_bytes([3004, 5833], 1, 2, 0);
        assert!(sunspot_lo <= DEFAULT_TILE_THRESHOLD_BYTES);
        assert!(c391_lo <= DEFAULT_TILE_THRESHOLD_BYTES);
        assert!(c129_lo > DEFAULT_TILE_THRESHOLD_BYTES);
        for kernel in [
            super::super::Kernel::Residual,
            super::super::Kernel::PredictAndGridResidual,
        ] {
            assert!(
                bucket_tap_cache(
                    kernel,
                    dense_table(19),
                    true,
                    true,
                    true,
                    sunspot_lo,
                    max_tg
                )
                .0
            );
            assert!(bucket_tap_cache(kernel, dense_table(11), true, true, true, c391_lo, max_tg).0);
            for sup in [11, 15, 19] {
                assert!(
                    !bucket_tap_cache(kernel, dense_table(sup), true, false, true, c129_lo, max_tg)
                        .0,
                    "DRAM-bound 3c129 grid must disable cache_tap for sup={sup}"
                );
            }
            assert!(
                bucket_tap_cache(
                    kernel,
                    dense_table(19),
                    true,
                    false,
                    true,
                    DEFAULT_TILE_THRESHOLD_BYTES,
                    max_tg
                )
                .0
            );
            assert!(
                !bucket_tap_cache(
                    kernel,
                    dense_table(19),
                    true,
                    false,
                    true,
                    DEFAULT_TILE_THRESHOLD_BYTES + 1,
                    max_tg
                )
                .0
            );
        }
    }

    #[test]
    fn wave_tiles_unbounded_when_slc_wave_bytes_is_max() {
        let cfg = TileConfig {
            kernel: super::super::Kernel::SpreadDataPsf,
            tile_shape: [2971, 5833],
            planes: 1,
            gpols: 1,
            active_terms: 2,
            psf_active_terms: 3,
            all_separable: false,
            is_ilv46: true,
            tuning: MetalTuning {
                tile_dim: 256,
                ..MetalTuning::default()
            },
            write_residual: false,
        };
        assert_eq!(cfg.wave_tiles(), usize::MAX);
        let limited = TileConfig {
            tuning: MetalTuning {
                slc_wave_bytes: 5 * 1024 * 1024,
                ..cfg.tuning
            },
            ..cfg
        };
        assert_eq!(limited.wave_tiles(), 2);
    }
}
