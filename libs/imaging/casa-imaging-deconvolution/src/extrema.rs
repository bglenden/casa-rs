// SPDX-License-Identifier: LGPL-3.0-or-later
//! Generic 2D tiled extrema cache ([`TileExtrema`]) preserving exact casacore
//! `scans_before` tie-breaking for both `f64` (`64×64`) and `f32` (`32×32`,
//! with optional per-column summaries) solvers.

use crate::plane::{PlaneShape, Support};

/// Side length (pixels) of one tile in [`TileExtremaF64`].
pub(crate) const TILE_SIDE: usize = 64;

/// Number of `64×64` tiles processed per vertical band during fused `f64`
/// updates (`16 * 64 = 1024` contiguous `f64`s = `8 KiB` per column segment).
pub(crate) const BAND_TILES: usize = 16;

/// Side length (pixels) of one tile in [`TaylorExtremaF32`].
///
/// Tighter than [`TILE_SIDE`] (`64`) to cut dead border scans on beam patches
/// (e.g. `604×604` drops worst-case border overhead from `+36%` to `+12%`;
/// `214×214` from `+124%` to `+43%`) while keeping a single tile column
/// segment within one 128-byte cache line.
pub(crate) const TAYLOR_TILE_SIDE: usize = 32;

/// Number of `TAYLOR_TILE_SIDE` tiles processed per vertical band in fused
/// Taylor updates (`32 × 32 = 1024` pixels, covering a `604`-pixel patch in a
/// single vertical sweep without banding overhead).
pub(crate) const TAYLOR_BAND_TILES: usize = 32;

/// Sentinel storage index marking a tile with no supported non-NaN pixel.
const EMPTY_TILE_INDEX: usize = usize::MAX;

mod sealed {
    pub trait Sealed {}
    impl Sealed for f32 {}
    impl Sealed for f64 {}
}

/// Floating-point scalar supported by [`TileExtrema`] (`f32` and `f64`).
pub(crate) trait ExtremaFloat:
    Copy + PartialOrd + sealed::Sealed + Send + Sync + 'static
{
    const ZERO: Self;
    const INFINITY: Self;
    const NEG_INFINITY: Self;

    fn abs(self) -> Self;
}

impl ExtremaFloat for f32 {
    const ZERO: Self = 0.0;
    const INFINITY: Self = f32::INFINITY;
    const NEG_INFINITY: Self = f32::NEG_INFINITY;

    #[inline]
    fn abs(self) -> Self {
        Self::abs(self)
    }
}

impl ExtremaFloat for f64 {
    const ZERO: Self = 0.0;
    const INFINITY: Self = f64::INFINITY;
    const NEG_INFINITY: Self = f64::NEG_INFINITY;

    #[inline]
    fn abs(self) -> Self {
        Self::abs(self)
    }
}

/// Associative monoid summary of one `TILE²` tile over supported non-NaN
/// pixels, breaking ties in casacore's x-fastest (`scans_before`) order.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct TileSummary<T> {
    min_idx: usize,
    max_idx: usize,
    min_val: T,
    max_val: T,
}

#[cfg(target_pointer_width = "64")]
const _: () = assert!(size_of::<TileSummary<f64>>() == 32);
#[cfg(target_pointer_width = "64")]
const _: () = assert!(size_of::<TileSummary<f32>>() == 24);

impl<T: ExtremaFloat> TileSummary<T> {
    pub(crate) const EMPTY: Self = Self {
        min_idx: EMPTY_TILE_INDEX,
        max_idx: EMPTY_TILE_INDEX,
        min_val: T::INFINITY,
        max_val: T::NEG_INFINITY,
    };

    #[inline]
    pub(crate) const fn is_empty(self) -> bool {
        self.max_idx == EMPTY_TILE_INDEX
    }

    #[inline]
    fn merge_into(&mut self, shape: PlaneShape, tile: Self) {
        if tile.is_empty() {
            return;
        }
        if self.is_empty() {
            *self = tile;
            return;
        }
        if tile.max_val > self.max_val
            || (tile.max_val == self.max_val && shape.scans_before(tile.max_idx, self.max_idx))
        {
            self.max_idx = tile.max_idx;
            self.max_val = tile.max_val;
        }
        if tile.min_val < self.min_val
            || (tile.min_val == self.min_val && shape.scans_before(tile.min_idx, self.min_idx))
        {
            self.min_idx = tile.min_idx;
            self.min_val = tile.min_val;
        }
    }
}

/// Earliest unsupported pixel of `support` in casacore's x-fastest scan order,
/// or `None` when every pixel is supported.
fn first_unsupported_pixel(support: &Support) -> Option<usize> {
    let shape = support.shape();
    if support.count() == shape.len() {
        return None;
    }
    let pixels = support.as_slice();
    for y in 0..shape.ny {
        for x in 0..shape.nx {
            let index = shape.index(x, y);
            if !pixels[index] {
                return Some(index);
            }
        }
    }
    None
}

/// Branchless, auto-vectorizable column min/max scan over all pixels in `row`.
///
/// Uses strict IEEE comparisons (`>` / `<`) so `NaN` values are ignored and
/// ties keep the earliest value in `row`.
#[inline]
pub(crate) fn scan_col_minmax_unmasked<T: ExtremaFloat>(
    row: &[T],
    col_max: &mut T,
    col_min: &mut T,
) {
    let mut mx = *col_max;
    let mut mn = *col_min;
    for &value in row {
        if value > mx {
            mx = value;
        }
        if value < mn {
            mn = value;
        }
    }
    *col_max = mx;
    *col_min = mn;
}

/// Branchless, auto-vectorizable column min/max scan over supported pixels.
#[inline]
pub(crate) fn scan_col_minmax_masked<T: ExtremaFloat>(
    row_vals: &[T],
    row_sup: &[bool],
    col_max: &mut T,
    col_min: &mut T,
) {
    let mut mx = *col_max;
    let mut mn = *col_min;
    for (&value, &supported) in row_vals.iter().zip(row_sup) {
        let max_cand = if supported { value } else { T::NEG_INFINITY };
        let min_cand = if supported { value } else { T::INFINITY };
        if max_cand > mx {
            mx = max_cand;
        }
        if min_cand < mn {
            mn = min_cand;
        }
    }
    *col_max = mx;
    *col_min = mn;
}

/// Running extrema for one `TILE²` tile scanned with `x` outer and `y` inner.
///
/// Because `x >= best_x` for every previously seen pixel, `scans_before((x, y),
/// (best_x, best_y))` simplifies to `y < best_y` with zero integer divisions.
#[derive(Clone, Copy)]
pub(crate) struct TileAccumulator<T> {
    min_x: usize,
    min_y: usize,
    min_val: T,
    max_x: usize,
    max_y: usize,
    max_val: T,
}

impl<T: ExtremaFloat> TileAccumulator<T> {
    pub(crate) const EMPTY: Self = Self {
        min_x: 0,
        min_y: usize::MAX,
        min_val: T::INFINITY,
        max_x: 0,
        max_y: usize::MAX,
        max_val: T::NEG_INFINITY,
    };

    #[inline]
    fn max_limit(&self, y0: usize, len: usize, col_max: T) -> usize {
        if col_max > self.max_val {
            len
        } else if col_max == self.max_val && y0 < self.max_y {
            (self.max_y - y0).min(len)
        } else {
            0
        }
    }

    #[inline]
    fn min_limit(&self, y0: usize, len: usize, col_min: T) -> usize {
        if col_min < self.min_val {
            len
        } else if col_min == self.min_val && y0 < self.min_y {
            (self.min_y - y0).min(len)
        } else {
            0
        }
    }

    /// Fold one unmasked column segment `[y0..y0 + row.len()]` at global `x`
    /// using its precomputed `(col_max, col_min)`.
    #[inline]
    pub(crate) fn merge_col_unmasked(
        &mut self,
        x: usize,
        y0: usize,
        row: &[T],
        col_max: T,
        col_min: T,
    ) {
        if col_max == T::NEG_INFINITY && col_min == T::INFINITY {
            return;
        }
        let max_limit = self.max_limit(y0, row.len(), col_max);
        if max_limit > 0
            && let Some((dy, &value)) = row[..max_limit]
                .iter()
                .enumerate()
                .find(|&(_, &v)| v == col_max)
        {
            self.max_x = x;
            self.max_y = y0 + dy;
            self.max_val = value;
        }
        let min_limit = self.min_limit(y0, row.len(), col_min);
        if min_limit > 0
            && let Some((dy, &value)) = row[..min_limit]
                .iter()
                .enumerate()
                .find(|&(_, &v)| v == col_min)
        {
            self.min_x = x;
            self.min_y = y0 + dy;
            self.min_val = value;
        }
    }

    /// Fold one masked column segment `[y0..y0 + row_vals.len()]` at global `x`
    /// using its precomputed `(col_max, col_min)`.
    #[inline]
    pub(crate) fn merge_col_masked(
        &mut self,
        x: usize,
        y0: usize,
        row_vals: &[T],
        row_sup: &[bool],
        col_max: T,
        col_min: T,
    ) {
        if col_max == T::NEG_INFINITY && col_min == T::INFINITY {
            return;
        }
        let max_limit = self.max_limit(y0, row_vals.len(), col_max);
        if max_limit > 0
            && let Some((dy, (&value, _))) = row_vals[..max_limit]
                .iter()
                .zip(&row_sup[..max_limit])
                .enumerate()
                .find(|&(_, (&v, &s))| s && v == col_max)
        {
            self.max_x = x;
            self.max_y = y0 + dy;
            self.max_val = value;
        }
        let min_limit = self.min_limit(y0, row_vals.len(), col_min);
        if min_limit > 0
            && let Some((dy, (&value, _))) = row_vals[..min_limit]
                .iter()
                .zip(&row_sup[..min_limit])
                .enumerate()
                .find(|&(_, (&v, &s))| s && v == col_min)
        {
            self.min_x = x;
            self.min_y = y0 + dy;
            self.min_val = value;
        }
    }

    #[inline]
    pub(crate) fn finish(self, shape: PlaneShape) -> TileSummary<T> {
        if self.max_y == usize::MAX {
            TileSummary::EMPTY
        } else {
            TileSummary {
                min_idx: shape.index(self.min_x, self.min_y),
                max_idx: shape.index(self.max_x, self.max_y),
                min_val: self.min_val,
                max_val: self.max_val,
            }
        }
    }
}

/// Fold untouched unmasked columns `lx_range` (relative to `x_base`) across
/// vertical tile band `band_ty0..band_ty0 + accs.len()`.
pub(crate) fn scan_band_cols_unmasked<const TILE: usize, T: ExtremaFloat>(
    accs: &mut [TileAccumulator<T>],
    values: &[T],
    ny: usize,
    x_base: usize,
    lx_range: std::ops::Range<usize>,
    band_ty0: usize,
) {
    for lx in lx_range {
        let x = x_base + lx;
        let col = &values[lx * ny..];
        for (k, acc) in accs.iter_mut().enumerate() {
            let y0 = (band_ty0 + k) * TILE;
            let y1 = (y0 + TILE).min(ny);
            let row = &col[y0..y1];
            let mut col_max = T::NEG_INFINITY;
            let mut col_min = T::INFINITY;
            scan_col_minmax_unmasked(row, &mut col_max, &mut col_min);
            acc.merge_col_unmasked(x, y0, row, col_max, col_min);
        }
    }
}

/// Fold untouched masked columns `lx_range` (relative to `x_base`) across
/// vertical tile band `band_ty0..band_ty0 + accs.len()`.
pub(crate) fn scan_band_cols_masked<const TILE: usize, T: ExtremaFloat>(
    accs: &mut [TileAccumulator<T>],
    values: &[T],
    support: &[bool],
    ny: usize,
    x_base: usize,
    lx_range: std::ops::Range<usize>,
    band_ty0: usize,
) {
    for lx in lx_range {
        let x = x_base + lx;
        let col_vals = &values[lx * ny..];
        let col_sup = &support[lx * ny..];
        for (k, acc) in accs.iter_mut().enumerate() {
            let y0 = (band_ty0 + k) * TILE;
            let y1 = (y0 + TILE).min(ny);
            let row_vals = &col_vals[y0..y1];
            let row_sup = &col_sup[y0..y1];
            let mut col_max = T::NEG_INFINITY;
            let mut col_min = T::INFINITY;
            scan_col_minmax_masked(row_vals, row_sup, &mut col_max, &mut col_min);
            acc.merge_col_masked(x, y0, row_vals, row_sup, col_max, col_min);
        }
    }
}

/// Write finished band summaries into one tile-column slice `row_tiles`.
#[inline]
pub(crate) fn flush_band<T: ExtremaFloat>(
    accs: &[TileAccumulator<T>],
    row_tiles: &mut [TileSummary<T>],
    shape: PlaneShape,
    band_ty0: usize,
) {
    for (k, acc) in accs.iter().enumerate() {
        row_tiles[band_ty0 + k] = acc.finish(shape);
    }
}

/// Scan one `TILE²` tile when every pixel in the plane is supported.
fn scan_tile_unmasked<T: ExtremaFloat, const TILE: usize>(
    shape: PlaneShape,
    values: &[T],
    tx: usize,
    ty: usize,
) -> TileSummary<T> {
    let x0 = tx * TILE;
    let x1 = (x0 + TILE).min(shape.nx);
    let y0 = ty * TILE;
    let y1 = (y0 + TILE).min(shape.ny);
    let ny = shape.ny;
    let mut acc = TileAccumulator::EMPTY;
    for x in x0..x1 {
        let row = &values[x * ny + y0..x * ny + y1];
        let mut col_max = T::NEG_INFINITY;
        let mut col_min = T::INFINITY;
        scan_col_minmax_unmasked(row, &mut col_max, &mut col_min);
        acc.merge_col_unmasked(x, y0, row, col_max, col_min);
    }
    acc.finish(shape)
}

/// Scan one `TILE²` tile over supported non-NaN pixels.
fn scan_tile_masked<T: ExtremaFloat, const TILE: usize>(
    shape: PlaneShape,
    values: &[T],
    support: &[bool],
    tx: usize,
    ty: usize,
) -> TileSummary<T> {
    let x0 = tx * TILE;
    let x1 = (x0 + TILE).min(shape.nx);
    let y0 = ty * TILE;
    let y1 = (y0 + TILE).min(shape.ny);
    let ny = shape.ny;
    let mut acc = TileAccumulator::EMPTY;
    for x in x0..x1 {
        let base = x * ny;
        let row_vals = &values[base + y0..base + y1];
        let row_sup = &support[base + y0..base + y1];
        let mut col_max = T::NEG_INFINITY;
        let mut col_min = T::INFINITY;
        scan_col_minmax_masked(row_vals, row_sup, &mut col_max, &mut col_min);
        acc.merge_col_masked(x, y0, row_vals, row_sup, col_max, col_min);
    }
    acc.finish(shape)
}

#[allow(clippy::too_many_arguments)]
fn scan_row_tiles<T: ExtremaFloat, const TILE: usize>(
    shape: PlaneShape,
    values: &[T],
    support_slice: &[bool],
    unmasked: bool,
    tx: usize,
    ty0: usize,
    ty1: usize,
    row_tiles: &mut [TileSummary<T>],
) {
    for (offset, slot) in row_tiles[ty0..=ty1].iter_mut().enumerate() {
        let ty = ty0 + offset;
        *slot = if unmasked {
            scan_tile_unmasked::<T, TILE>(shape, values, tx, ty)
        } else {
            scan_tile_masked::<T, TILE>(shape, values, support_slice, tx, ty)
        };
    }
}

/// Update one tile column's summary after modifying `row_tiles[ty0..=ty1]`.
///
/// Only rescans the untouched rows outside `ty0..=ty1` when the previous
/// column winner sat inside the modified range; otherwise folds the updated
/// band directly into `prev`.
#[inline]
fn refresh_col_best_range_inner<T: ExtremaFloat, const TILE: usize>(
    shape: PlaneShape,
    prev: TileSummary<T>,
    row_tiles: &[TileSummary<T>],
    ty0: usize,
    ty1: usize,
) -> TileSummary<T> {
    let mut need_full = prev.is_empty();
    if !need_full {
        let min_ty = shape.pixel(prev.min_idx)[1] / TILE;
        let max_ty = shape.pixel(prev.max_idx)[1] / TILE;
        need_full = (min_ty >= ty0 && min_ty <= ty1) || (max_ty >= ty0 && max_ty <= ty1);
    }
    let mut best = if need_full {
        let mut acc = TileSummary::EMPTY;
        for &tile in row_tiles {
            acc.merge_into(shape, tile);
        }
        return acc;
    } else {
        prev
    };
    for &tile in &row_tiles[ty0..=ty1] {
        best.merge_into(shape, tile);
    }
    best
}

/// 2D `TILE²` tiled extrema cache over one plane, maintaining an exact
/// associative monoid under `PlaneShape::scans_before` that reproduces
/// [`crate::plane::casacore_max_abs`] and [`crate::plane::first_peak`]
/// bit-for-bit while rescanning only tiles overlapping each mutated window.
///
/// When `COL_BEST` is `true`, an auxiliary `tiles_x`-element per-column
/// summary vector is maintained for `O(tiles_x)` global peak reductions; when
/// `false`, `col_best` stays an empty `Vec::new()` with zero heap allocation.
pub(crate) struct TileExtrema<T, const TILE: usize, const COL_BEST: bool> {
    shape: PlaneShape,
    tiles_x: usize,
    tiles_y: usize,
    first_unsupported: Option<usize>,
    tiles: Vec<TileSummary<T>>,
    col_best: Vec<TileSummary<T>>,
}

/// Standard `64×64` `f64` tiled extrema cache (`32 B/tile`, no per-column summary).
pub(crate) type TileExtremaF64 = TileExtrema<f64, TILE_SIDE, false>;

/// Compact `32×32` `f32` tiled extrema cache (`24 B/tile`, with per-column summaries)
/// for [`crate::Taylor`].
pub(crate) type TaylorExtremaF32 = TileExtrema<f32, TAYLOR_TILE_SIDE, true>;

/// Heap bytes retained by one [`TileExtremaF64`] cache for a plane of `shape`:
/// `ceil(nx / 64) * ceil(ny / 64) * size_of::<TileSummary<f64>>()` (`32 B/tile`
/// on 64-bit targets).
#[must_use]
pub(crate) fn tile_extrema_bytes(shape: PlaneShape) -> u64 {
    TileExtremaF64::heap_bytes(shape)
}

/// Heap bytes retained by one [`TaylorExtremaF32`] cache on `shape`, including
/// its per-column summary vector (`24 B/entry` on 64-bit targets).
#[must_use]
pub(crate) fn taylor_extrema_bytes(shape: PlaneShape) -> u64 {
    TaylorExtremaF32::heap_bytes(shape)
}

impl<T: ExtremaFloat, const TILE: usize, const COL_BEST: bool> TileExtrema<T, TILE, COL_BEST> {
    /// Heap bytes retained by one cache of this configuration on `shape`.
    #[must_use]
    pub(crate) fn heap_bytes(shape: PlaneShape) -> u64 {
        let tiles_x = shape.nx.div_ceil(TILE) as u64;
        let tiles_y = shape.ny.div_ceil(TILE) as u64;
        let entries = if COL_BEST {
            tiles_x * tiles_y + tiles_x
        } else {
            tiles_x * tiles_y
        };
        entries * size_of::<TileSummary<T>>() as u64
    }

    /// Allocate an unpopulated cache sized for `shape` and `support`; callers
    /// must populate it (e.g. via [`Self::update_window`] over the full plane)
    /// before querying.
    #[must_use]
    pub(crate) fn unpopulated(shape: PlaneShape, support: &Support) -> Self {
        assert_eq!(support.shape(), shape, "support covers plane");
        let tiles_x = shape.nx.div_ceil(TILE);
        let tiles_y = shape.ny.div_ceil(TILE);
        let col_best = if COL_BEST {
            vec![TileSummary::EMPTY; tiles_x]
        } else {
            Vec::new()
        };
        Self {
            shape,
            tiles_x,
            tiles_y,
            first_unsupported: first_unsupported_pixel(support),
            tiles: vec![TileSummary::EMPTY; tiles_x * tiles_y],
            col_best,
        }
    }

    /// Build a populated cache over `values` and `support`, parallelizing
    /// across up to `lanes` workers in the active rayon pool for large planes.
    #[must_use]
    pub(crate) fn new(values: &[T], support: &Support, lanes: usize) -> Self {
        let shape = support.shape();
        let mut cache = Self::unpopulated(shape, support);
        if !shape.is_empty() {
            cache.update_window(values, support, [0, 0], [shape.nx - 1, shape.ny - 1], lanes);
        }
        cache
    }

    #[inline]
    pub(crate) const fn tiles_y(&self) -> usize {
        self.tiles_y
    }

    pub(crate) fn fill_empty_window(&mut self, low: [usize; 2], high: [usize; 2]) {
        if self.shape.is_empty() || low[0] > high[0] || low[1] > high[1] {
            return;
        }
        let tx0 = (low[0] / TILE).min(self.tiles_x - 1);
        let tx1 = (high[0].min(self.shape.nx - 1)) / TILE;
        let ty0 = (low[1] / TILE).min(self.tiles_y - 1);
        let ty1 = (high[1].min(self.shape.ny - 1)) / TILE;
        for tx in tx0..=tx1 {
            let row = &mut self.tiles[tx * self.tiles_y..(tx + 1) * self.tiles_y];
            row[ty0..=ty1].fill(TileSummary::EMPTY);
            if COL_BEST && !self.col_best[tx].is_empty() {
                self.col_best[tx] = if ty0 == 0 && ty1 + 1 == self.tiles_y {
                    TileSummary::EMPTY
                } else {
                    refresh_col_best_range_inner::<T, TILE>(
                        self.shape,
                        self.col_best[tx],
                        row,
                        ty0,
                        ty1,
                    )
                };
            }
        }
    }

    /// Rescan only the tiles overlapping the inclusive pixel window
    /// `[low..=high]`, parallelizing across up to `lanes` workers when the
    /// window spans at least 16 tiles.
    pub(crate) fn update_window(
        &mut self,
        values: &[T],
        support: &Support,
        low: [usize; 2],
        high: [usize; 2],
        lanes: usize,
    ) {
        let shape = self.shape;
        debug_assert_eq!(values.len(), shape.len());
        debug_assert_eq!(support.shape(), shape);
        if shape.is_empty() || low[0] > high[0] || low[1] > high[1] {
            return;
        }
        if support.is_empty() {
            self.fill_empty_window(low, high);
            return;
        }
        let tx0 = (low[0] / TILE).min(self.tiles_x - 1);
        let tx1 = (high[0].min(shape.nx - 1)) / TILE;
        let ty0 = (low[1] / TILE).min(self.tiles_y - 1);
        let ty1 = (high[1].min(shape.ny - 1)) / TILE;
        let unmasked = support.count() == shape.len();
        let support_slice = support.as_slice();
        let tx_count = tx1 - tx0 + 1;
        let ty_count = ty1 - ty0 + 1;
        let tiles_y = self.tiles_y;
        let scan_strip = |strip_start: usize,
                          chunk: &mut [TileSummary<T>],
                          mut cb: Option<&mut [TileSummary<T>]>| {
            for (row, row_tiles) in chunk.chunks_exact_mut(tiles_y).enumerate() {
                let tx = strip_start + row;
                scan_row_tiles::<T, TILE>(
                    shape,
                    values,
                    support_slice,
                    unmasked,
                    tx,
                    ty0,
                    ty1,
                    row_tiles,
                );
                if let Some(cb_chunk) = cb.as_deref_mut() {
                    cb_chunk[row] = refresh_col_best_range_inner::<T, TILE>(
                        shape,
                        cb_chunk[row],
                        row_tiles,
                        ty0,
                        ty1,
                    );
                }
            }
        };
        let active = crate::scales::active_lanes(lanes, tx_count);
        if tx_count * ty_count >= 16 && active > 1 {
            use rayon::prelude::*;
            let strip_tx = tx_count.div_ceil(active);
            let tile_slice = &mut self.tiles[tx0 * tiles_y..(tx1 + 1) * tiles_y];
            if COL_BEST {
                tile_slice
                    .par_chunks_mut(strip_tx * tiles_y)
                    .zip(self.col_best[tx0..=tx1].par_chunks_mut(strip_tx))
                    .enumerate()
                    .for_each(|(strip, (chunk, cb_chunk))| {
                        scan_strip(tx0 + strip * strip_tx, chunk, Some(cb_chunk));
                    });
            } else {
                tile_slice
                    .par_chunks_mut(strip_tx * tiles_y)
                    .enumerate()
                    .for_each(|(strip, chunk)| {
                        scan_strip(tx0 + strip * strip_tx, chunk, None);
                    });
            }
        } else {
            let cb = COL_BEST.then(|| &mut self.col_best[tx0..=tx1]);
            scan_strip(tx0, &mut self.tiles[tx0 * tiles_y..(tx1 + 1) * tiles_y], cb);
        }
    }

    /// Refresh the cache after a mask change confined to `[low..=high]`.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn update_support_window(
        &mut self,
        values: &[T],
        support: &Support,
        low: [usize; 2],
        high: [usize; 2],
        lanes: usize,
    ) {
        assert_eq!(support.shape(), self.shape, "support covers plane");
        self.first_unsupported = first_unsupported_pixel(support);
        self.update_window(values, support, low, high, lanes);
    }

    /// Rebuild every tile after a global mask or plane change.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn rebuild(&mut self, values: &[T], support: &Support, lanes: usize) {
        assert_eq!(support.shape(), self.shape, "support covers plane");
        self.first_unsupported = first_unsupported_pixel(support);
        if !self.shape.is_empty() {
            self.update_window(
                values,
                support,
                [0, 0],
                [self.shape.nx - 1, self.shape.ny - 1],
                lanes,
            );
        }
    }

    fn reduce_all(&self) -> TileSummary<T> {
        let shape = self.shape;
        let mut best = TileSummary::EMPTY;
        let slice = if COL_BEST {
            self.col_best.as_slice()
        } else {
            self.tiles.as_slice()
        };
        for &tile in slice {
            best.merge_into(shape, tile);
        }
        best
    }

    /// Exact bit-for-bit equivalent of [`crate::plane::first_peak`].
    #[must_use]
    pub(crate) fn first_peak(&self) -> Option<(usize, T)> {
        let global = self.reduce_all();
        if global.is_empty() {
            return None;
        }
        let max_abs = global.max_val.abs();
        let min_abs = global.min_val.abs();
        if min_abs > max_abs
            || (min_abs == max_abs && self.shape.scans_before(global.min_idx, global.max_idx))
        {
            Some((global.min_idx, global.min_val))
        } else {
            Some((global.max_idx, global.max_val))
        }
    }

    /// Exact bit-for-bit equivalent of [`crate::plane::casacore_max_abs`].
    #[must_use]
    pub(crate) fn casacore_max_abs(&self) -> (usize, T) {
        let shape = self.shape;
        let global = self.reduce_all();
        let mut maximum = (0, T::NEG_INFINITY);
        let mut minimum = (0, T::INFINITY);
        if !global.is_empty() {
            if global.max_val > maximum.1
                || (global.max_val == maximum.1 && shape.scans_before(global.max_idx, maximum.0))
            {
                maximum = (global.max_idx, global.max_val);
            }
            if global.min_val < minimum.1
                || (global.min_val == minimum.1 && shape.scans_before(global.min_idx, minimum.0))
            {
                minimum = (global.min_idx, global.min_val);
            }
        }
        if let Some(unsupported) = self.first_unsupported {
            if T::ZERO > maximum.1
                || (T::ZERO == maximum.1 && shape.scans_before(unsupported, maximum.0))
            {
                maximum = (unsupported, T::ZERO);
            }
            if T::ZERO < minimum.1
                || (T::ZERO == minimum.1 && shape.scans_before(unsupported, minimum.0))
            {
                minimum = (unsupported, T::ZERO);
            }
        }
        if minimum.1.abs() > maximum.1.abs() {
            minimum
        } else {
            maximum
        }
    }
}

impl<T: ExtremaFloat, const TILE: usize> TileExtrema<T, TILE, false> {
    pub(crate) fn tile_strip_mut(&mut self, tx0: usize, tx1: usize) -> &mut [TileSummary<T>] {
        &mut self.tiles[tx0 * self.tiles_y..(tx1 + 1) * self.tiles_y]
    }
}

/// Mutable `(tiles, col_best)` strip slice returned by [`TileExtrema::strip_mut`].
pub(crate) type ExtremaStripMut<'a, T> = (&'a mut [TileSummary<T>], &'a mut [TileSummary<T>]);

impl<T: ExtremaFloat, const TILE: usize> TileExtrema<T, TILE, true> {
    pub(crate) fn strip_mut(&mut self, tx0: usize, tx1: usize) -> ExtremaStripMut<'_, T> {
        (
            &mut self.tiles[tx0 * self.tiles_y..(tx1 + 1) * self.tiles_y],
            &mut self.col_best[tx0..=tx1],
        )
    }

    /// Update one tile column's summary after modifying `row_tiles[ty0..=ty1]`.
    #[inline]
    pub(crate) fn refresh_col_best_range(
        shape: PlaneShape,
        prev: TileSummary<T>,
        row_tiles: &[TileSummary<T>],
        ty0: usize,
        ty1: usize,
    ) -> TileSummary<T> {
        refresh_col_best_range_inner::<T, TILE>(shape, prev, row_tiles, ty0, ty1)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plane::{casacore_max_abs, first_peak};

    fn next_u64(state: &mut u64) -> u64 {
        let mut x = *state;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        *state = x;
        x
    }

    fn assert_extrema_bit_identical(
        cache: &TileExtremaF64,
        values: &[f64],
        support: &Support,
        label: &str,
    ) {
        let got_cc = cache.casacore_max_abs();
        let exp_cc = casacore_max_abs(values, support);
        assert_eq!(
            (got_cc.0, got_cc.1.to_bits()),
            (exp_cc.0, exp_cc.1.to_bits()),
            "casacore_max_abs mismatch ({label}): got {got_cc:?}, expected {exp_cc:?}"
        );
        let got_fp = cache.first_peak();
        let exp_fp = first_peak(values, support);
        assert_eq!(
            got_fp.map(|(i, v)| (i, v.to_bits())),
            exp_fp.map(|(i, v)| (i, v.to_bits())),
            "first_peak mismatch ({label}): got {got_fp:?}, expected {exp_fp:?}"
        );
    }

    #[test]
    fn tile_extrema_matches_exact_scans_across_dimensions_masks_ties_and_windows() {
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(4)
            .build()
            .unwrap();
        let mut rng = 0x9e37_79b9_7f4a_7c15_u64;

        for shape in [
            PlaneShape::new(0, 0),
            PlaneShape::new(0, 5),
            PlaneShape::new(5, 0),
            PlaneShape::new(1, 1),
            PlaneShape::new(1, 65),
            PlaneShape::new(65, 1),
            PlaneShape::new(64, 64),
            PlaneShape::new(65, 65),
            PlaneShape::new(127, 129),
            PlaneShape::new(130, 63),
            PlaneShape::new(193, 191),
        ] {
            let len = shape.len();
            // Quantized values force frequent magnitude and signed ties across tiles.
            let base_values: Vec<f64> = (0..len)
                .map(|_| {
                    let r = next_u64(&mut rng);
                    match r % 37 {
                        0 => 0.0,
                        1 => -0.0,
                        2 => 4.5,
                        3 => -4.5,
                        k => ((k as i64) - 18) as f64 * 0.25,
                    }
                })
                .collect();

            let supports = [
                ("full", Support::full(shape)),
                ("empty", Support::new(shape, vec![false; len])),
                (
                    "random",
                    Support::new(
                        shape,
                        (0..len).map(|_| next_u64(&mut rng) & 1 == 0).collect(),
                    ),
                ),
                (
                    "edges_only",
                    Support::new(
                        shape,
                        (0..len)
                            .map(|idx| {
                                let [x, y] = shape.pixel(idx);
                                x == 0 || y == 0 || x + 1 == shape.nx || y + 1 == shape.ny
                            })
                            .collect(),
                    ),
                ),
            ];

            for (mask_label, support) in &supports {
                let mut values = base_values.clone();
                let mut serial = TileExtremaF64::new(&values, support, 1);
                let mut parallel = pool.install(|| TileExtremaF64::new(&values, support, 4));
                assert_eq!(serial.col_best.capacity(), 0);
                assert_eq!(parallel.col_best.capacity(), 0);
                assert_extrema_bit_identical(&serial, &values, support, mask_label);
                assert_extrema_bit_identical(&parallel, &values, support, mask_label);

                if shape.is_empty() {
                    continue;
                }
                let max_x = shape.nx - 1;
                let max_y = shape.ny - 1;
                let mut windows = vec![
                    ([0, 0], [0, 0]),
                    ([max_x, max_y], [max_x, max_y]),
                    ([0, 0], [max_x.min(5), max_y.min(5)]),
                    (
                        [max_x.saturating_sub(5), max_y.saturating_sub(5)],
                        [max_x, max_y],
                    ),
                    ([0, max_y.saturating_sub(5)], [max_x.min(5), max_y]),
                    ([max_x.saturating_sub(5), 0], [max_x, max_y.min(5)]),
                    ([0, 0], [max_x, max_y]),
                ];
                if shape.nx > 64 {
                    windows.push(([62, 0], [66.min(max_x), max_y.min(66)]));
                }
                if shape.ny > 64 {
                    windows.push(([0, 62], [max_x.min(66), 66.min(max_y)]));
                }
                if shape.nx > 128 && shape.ny > 128 {
                    windows.push(([63, 63], [128, 128]));
                }

                for (step, &(low, high)) in windows.iter().enumerate() {
                    // Mutate current peak down or raise ties inside the window.
                    for x in low[0]..=high[0] {
                        for y in low[1]..=high[1] {
                            let r = next_u64(&mut rng);
                            values[shape.index(x, y)] = match (step + (r as usize)) % 11 {
                                0 => 0.0,
                                1 => -0.0,
                                2 => 5.0,
                                3 => -5.0,
                                _ => ((r % 19) as f64 - 9.0) * 0.5,
                            };
                        }
                    }
                    serial.update_window(&values, support, low, high, 1);
                    pool.install(|| parallel.update_window(&values, support, low, high, 4));
                    let tag = format!("{}x{} {mask_label} step={step}", shape.nx, shape.ny);
                    assert_extrema_bit_identical(&serial, &values, support, &tag);
                    assert_extrema_bit_identical(&parallel, &values, support, &tag);
                }
            }
        }
    }

    #[test]
    fn tile_extrema_handles_nans_infinities_and_signed_zeros_bit_for_bit() {
        let shape = PlaneShape::new(67, 65);
        let full = Support::full(shape);
        let empty = Support::new(shape, vec![false; shape.len()]);
        let partial = Support::new(
            shape,
            (0..shape.len())
                .map(|idx| {
                    let [x, y] = shape.pixel(idx);
                    (x + y) % 3 != 0
                })
                .collect(),
        );

        // 1. All-NaN plane across full, partial, and empty masks.
        let all_nan = vec![f64::NAN; shape.len()];
        for (label, sup) in [("full", &full), ("partial", &partial), ("empty", &empty)] {
            let cache = TileExtremaF64::new(&all_nan, sup, 1);
            assert_extrema_bit_identical(&cache, &all_nan, sup, &format!("all_nan/{label}"));
        }

        // 2. Leading NaN at (0, 0) followed by finite values across tile boundaries.
        let mut leading_nan = vec![f64::NAN; shape.len()];
        leading_nan[shape.index(64, 2)] = -3.0;
        leading_nan[shape.index(1, 64)] = 3.0;
        assert_eq!(
            first_peak(&leading_nan, &full),
            Some((shape.index(64, 2), -3.0))
        );
        let mut cache = TileExtremaF64::new(&leading_nan, &full, 1);
        assert_extrema_bit_identical(&cache, &leading_nan, &full, "leading_nan");
        // Mutating the finite peak to NaN promotes the remaining finite pixel.
        leading_nan[shape.index(64, 2)] = f64::NAN;
        cache.update_window(&leading_nan, &full, [64, 2], [64, 2], 1);
        assert_extrema_bit_identical(&cache, &leading_nan, &full, "peak_to_nan");

        // 3. Infinities: single -inf among NaNs, single +inf among NaNs, and +/-inf tie.
        let mut only_neg_inf = vec![f64::NAN; shape.len()];
        only_neg_inf[shape.index(65, 64)] = f64::NEG_INFINITY;
        assert_extrema_bit_identical(
            &TileExtremaF64::new(&only_neg_inf, &full, 1),
            &only_neg_inf,
            &full,
            "only_neg_inf",
        );

        let mut only_pos_inf = vec![f64::NAN; shape.len()];
        only_pos_inf[shape.index(65, 64)] = f64::INFINITY;
        assert_extrema_bit_identical(
            &TileExtremaF64::new(&only_pos_inf, &full, 1),
            &only_pos_inf,
            &full,
            "only_pos_inf",
        );

        let mut inf_tie = vec![0.0; shape.len()];
        inf_tie[shape.index(64, 1)] = f64::NEG_INFINITY;
        inf_tie[shape.index(2, 64)] = f64::INFINITY;
        assert_extrema_bit_identical(
            &TileExtremaF64::new(&inf_tie, &full, 1),
            &inf_tie,
            &full,
            "inf_tie",
        );

        // 4. Signed zeros vs masked zeros in both scan orders.
        let mut zeros = vec![0.0; shape.len()];
        zeros[shape.index(64, 0)] = -0.0;
        let mut mask_flags = vec![true; shape.len()];
        mask_flags[shape.index(0, 64)] = false;
        let mask_later = Support::new(shape, mask_flags);
        assert_extrema_bit_identical(
            &TileExtremaF64::new(&zeros, &mask_later, 1),
            &zeros,
            &mask_later,
            "signed_zero_before_masked",
        );
        let mut mask_earlier_flags = vec![true; shape.len()];
        mask_earlier_flags[shape.index(0, 0)] = false;
        let mask_earlier = Support::new(shape, mask_earlier_flags);
        assert_extrema_bit_identical(
            &TileExtremaF64::new(&zeros, &mask_earlier, 1),
            &zeros,
            &mask_earlier,
            "masked_before_signed_zero",
        );
    }

    #[test]
    fn tile_extrema_handles_mask_updates_and_rebuilds() {
        let shape = PlaneShape::new(129, 70);
        let mut values = (0..shape.len())
            .map(|i| ((i % 41) as f64 - 20.0) * 0.5)
            .collect::<Vec<_>>();
        values[shape.index(64, 64)] = -25.0;
        values[shape.index(128, 69)] = 25.0;
        values[shape.index(0, 0)] = -0.0;

        let mut flags = vec![true; shape.len()];
        let support = Support::new(shape, flags.clone());
        let mut cache = TileExtremaF64::new(&values, &support, 1);
        assert_extrema_bit_identical(&cache, &values, &support, "initial_full");

        // Mask out both 25.0 peaks via update_support_window.
        flags[shape.index(64, 64)] = false;
        let sup1 = Support::new(shape, flags.clone());
        cache.update_support_window(&values, &sup1, [64, 64], [64, 64], 1);
        assert_extrema_bit_identical(&cache, &values, &sup1, "mask_peak_1");

        flags[shape.index(128, 69)] = false;
        let sup2 = Support::new(shape, flags.clone());
        cache.update_support_window(&values, &sup2, [120, 60], [128, 69], 1);
        assert_extrema_bit_identical(&cache, &values, &sup2, "mask_peak_2");

        // Flip (0, 0) unsupported so first_unsupported moves to 0.
        flags[shape.index(0, 0)] = false;
        let sup3 = Support::new(shape, flags.clone());
        cache.update_support_window(&values, &sup3, [0, 0], [0, 0], 1);
        assert_extrema_bit_identical(&cache, &values, &sup3, "mask_origin");

        // Rebuild to empty mask, then back to full mask.
        let empty = Support::new(shape, vec![false; shape.len()]);
        cache.rebuild(&values, &empty, 1);
        assert_extrema_bit_identical(&cache, &values, &empty, "rebuild_empty");

        let full = Support::full(shape);
        cache.rebuild(&values, &full, 1);
        assert_extrema_bit_identical(&cache, &values, &full, "rebuild_full");
    }

    #[test]
    fn taylor_extrema_f32_col_best_matches_exact_scans_and_counting_law() {
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(4)
            .build()
            .unwrap();
        // 4860^2 counting law: (ceil(4860/32)^2 + ceil(4860/32)) * 24 B = (152^2 + 152) * 24 B.
        let large = PlaneShape::new(4860, 4860);
        assert_eq!(taylor_extrema_bytes(large), (152 * 152 + 152) * 24);

        let shape = PlaneShape::new(131, 97);
        let mut values: Vec<f32> = (0..shape.len())
            .map(|i| (((i % 31) as i32) - 15) as f32 * 0.25)
            .collect();
        values[shape.index(32, 64)] = -12.0;
        values[shape.index(96, 33)] = 12.0;
        let support = Support::new(shape, (0..shape.len()).map(|i| i % 5 != 0).collect());
        let values_f64: Vec<f64> = values.iter().map(|&v| f64::from(v)).collect();

        let mut serial = TaylorExtremaF32::new(&values, &support, 1);
        let mut parallel = pool.install(|| TaylorExtremaF32::new(&values, &support, 4));
        assert_eq!(serial.col_best.len(), shape.nx.div_ceil(TAYLOR_TILE_SIDE));

        let check = |cache: &TaylorExtremaF32, vals: &[f64], sup: &Support| {
            let got = cache.casacore_max_abs();
            let exp = casacore_max_abs(vals, sup);
            assert_eq!(
                (got.0, f64::from(got.1).to_bits()),
                (exp.0, exp.1.to_bits())
            );
            let got_fp = cache.first_peak();
            let exp_fp = first_peak(vals, sup);
            assert_eq!(
                got_fp.map(|(i, v)| (i, f64::from(v).to_bits())),
                exp_fp.map(|(i, v)| (i, v.to_bits()))
            );
        };
        check(&serial, &values_f64, &support);
        check(&parallel, &values_f64, &support);

        // Mutate the column winner down inside a partial vertical window to test full-column rescan,
        // and mutate a non-winner tile to test incremental col_best fold.
        values[shape.index(32, 64)] = 0.25;
        values[shape.index(64, 10)] = -15.5;
        let values_f64: Vec<f64> = values.iter().map(|&v| f64::from(v)).collect();
        serial.update_window(&values, &support, [30, 60], [66, 68], 1);
        pool.install(|| parallel.update_window(&values, &support, [30, 60], [66, 68], 4));
        serial.update_window(&values, &support, [60, 0], [66, 31], 1);
        pool.install(|| parallel.update_window(&values, &support, [60, 0], [66, 31], 4));
        check(&serial, &values_f64, &support);
        check(&parallel, &values_f64, &support);
    }

    #[test]
    fn tile_extrema_handles_4860_dimension_and_adr0016_counting_law() {
        use crate::{Hogbom, Multiscale, Solver, Taylor};

        // 4860^2 counting law: ceil(4860/64)^2 * 32 B = 76^2 * 32 B = 184,832 B/plane.
        let large = PlaneShape::new(4860, 4860);
        assert_eq!(tile_extrema_bytes(large), 76 * 76 * 32);
        // 3C129 MT-MFS (3 scales => 1 rhs0 + 3 work = 4 cached planes): < 750 KB total.
        assert_eq!(4 * tile_extrema_bytes(large), 739_328);
        assert!(4 * tile_extrema_bytes(large) < 750_000);
        assert_eq!(
            Hogbom::new(false).working_bytes_prepared(large, 1),
            tile_extrema_bytes(large)
        );
        assert!(
            Multiscale::new(vec![0.0, 20.0, 30.0], 0.6).working_bytes_prepared(large, 1)
                >= 3 * tile_extrema_bytes(large)
        );
        assert!(
            Taylor::new(2, vec![0.0, 20.0, 30.0], 0.6).working_bytes_prepared(large, 2)
                >= 4 * tile_extrema_bytes(large)
        );

        // Non-multiple-of-64 strip with nx = 4860 exercising edge tiles [4800..4860].
        let strip = PlaneShape::new(4860, 65);
        let mut values = (0..strip.len())
            .map(|i| ((i % 83) as f64 - 41.0) * 0.125)
            .collect::<Vec<_>>();
        values[strip.index(4859, 64)] = -12.5;
        values[strip.index(63, 64)] = 12.5;
        let support = Support::new(strip, (0..strip.len()).map(|i| i % 7 != 0).collect());
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(4)
            .build()
            .unwrap();
        let mut cache = pool.install(|| TileExtremaF64::new(&values, &support, 4));
        assert_extrema_bit_identical(&cache, &values, &support, "4860x65_init");

        // Update corner tile at far edge and tile-boundary patch.
        values[strip.index(4859, 64)] = 0.0;
        values[strip.index(4858, 63)] = -15.0;
        pool.install(|| cache.update_window(&values, &support, [4855, 60], [4859, 64], 4));
        assert_extrema_bit_identical(&cache, &values, &support, "4860x65_corner");

        values[strip.index(64, 64)] = 15.0;
        cache.update_window(&values, &support, [60, 60], [68, 64], 1);
        assert_extrema_bit_identical(&cache, &values, &support, "4860x65_boundary");
    }
}
