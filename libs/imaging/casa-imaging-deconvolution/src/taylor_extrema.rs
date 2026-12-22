// SPDX-License-Identifier: LGPL-3.0-or-later
//! Compact `f32` tiled extrema cache for [`crate::Taylor`] with tighter tile
//! borders (`TAYLOR_TILE_SIDE = 32`) and per-column summaries for O(tiles_x)
//! peak reductions.

use crate::plane::{PlaneShape, Support};

/// Side length (pixels) of one tile in [`TaylorExtremaF32`].
///
/// Tighter than `crate::plane::TILE_SIDE` (`64`) to cut dead border scans on
/// beam patches (e.g. `604×604` drops worst-case border overhead from `+36%`
/// to `+12%`; `214×214` from `+124%` to `+43%`) while keeping a single tile
/// column segment within one 128-byte cache line.
pub(crate) const TAYLOR_TILE_SIDE: usize = 32;

/// Number of `TAYLOR_TILE_SIDE` tiles processed per vertical band in fused
/// Taylor updates (`32 × 32 = 1024` pixels, covering a `604`-pixel patch in a
/// single vertical sweep without banding overhead).
pub(crate) const TAYLOR_BAND_TILES: usize = 32;

const EMPTY_TILE_INDEX: usize = usize::MAX;

/// Associative monoid summary of one `TAYLOR_TILE_SIDE²` tile of `f32` values
/// over supported non-NaN pixels, breaking ties in casacore's x-fastest order.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct TileSummaryF32 {
    min_idx: usize,
    max_idx: usize,
    min_val: f32,
    max_val: f32,
}

#[cfg(target_pointer_width = "64")]
const _: () = assert!(size_of::<TileSummaryF32>() == 24);

impl TileSummaryF32 {
    pub(crate) const EMPTY: Self = Self {
        min_idx: EMPTY_TILE_INDEX,
        max_idx: EMPTY_TILE_INDEX,
        min_val: f32::INFINITY,
        max_val: f32::NEG_INFINITY,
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

/// Heap bytes retained by one [`TaylorExtremaF32`] cache on `shape`, including
/// its per-column summary vector.
#[must_use]
pub(crate) fn taylor_extrema_bytes(shape: PlaneShape) -> u64 {
    let tiles_x = shape.nx.div_ceil(TAYLOR_TILE_SIDE) as u64;
    let tiles_y = shape.ny.div_ceil(TAYLOR_TILE_SIDE) as u64;
    (tiles_x * tiles_y + tiles_x) * size_of::<TileSummaryF32>() as u64
}

/// Earliest unsupported pixel of `support` in casacore's x-fastest scan order.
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

/// Running `f32` extrema for one tile scanned with `x` outer and `y` inner.
#[derive(Clone, Copy)]
pub(crate) struct TileAccumulatorF32 {
    min_x: usize,
    min_y: usize,
    min_val: f32,
    max_x: usize,
    max_y: usize,
    max_val: f32,
}

impl TileAccumulatorF32 {
    pub(crate) const EMPTY: Self = Self {
        min_x: 0,
        min_y: usize::MAX,
        min_val: f32::INFINITY,
        max_x: 0,
        max_y: usize::MAX,
        max_val: f32::NEG_INFINITY,
    };

    #[inline]
    pub(crate) fn merge_col_unmasked(
        &mut self,
        x: usize,
        y0: usize,
        row: &[f32],
        col_max: f32,
        col_min: f32,
    ) {
        if col_max == f32::NEG_INFINITY && col_min == f32::INFINITY {
            return;
        }
        let max_limit = if col_max > self.max_val {
            row.len()
        } else if col_max == self.max_val && y0 < self.max_y {
            (self.max_y - y0).min(row.len())
        } else {
            0
        };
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
        let min_limit = if col_min < self.min_val {
            row.len()
        } else if col_min == self.min_val && y0 < self.min_y {
            (self.min_y - y0).min(row.len())
        } else {
            0
        };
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

    #[inline]
    pub(crate) fn merge_col_masked(
        &mut self,
        x: usize,
        y0: usize,
        row_vals: &[f32],
        row_sup: &[bool],
        col_max: f32,
        col_min: f32,
    ) {
        if col_max == f32::NEG_INFINITY && col_min == f32::INFINITY {
            return;
        }
        let max_limit = if col_max > self.max_val {
            row_vals.len()
        } else if col_max == self.max_val && y0 < self.max_y {
            (self.max_y - y0).min(row_vals.len())
        } else {
            0
        };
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
        let min_limit = if col_min < self.min_val {
            row_vals.len()
        } else if col_min == self.min_val && y0 < self.min_y {
            (self.min_y - y0).min(row_vals.len())
        } else {
            0
        };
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
    pub(crate) fn finish(self, shape: PlaneShape) -> TileSummaryF32 {
        if self.max_y == usize::MAX {
            TileSummaryF32::EMPTY
        } else {
            TileSummaryF32 {
                min_idx: shape.index(self.min_x, self.min_y),
                max_idx: shape.index(self.max_x, self.max_y),
                min_val: self.min_val,
                max_val: self.max_val,
            }
        }
    }
}

/// Update one tile column's summary after modifying `row_tiles[ty0..=ty1]`.
///
/// Only rescans the untouched rows outside `ty0..=ty1` when the previous
/// column winner sat inside the modified range; otherwise folds the updated
/// band directly into `prev`.
#[inline]
pub(crate) fn refresh_col_best_range(
    shape: PlaneShape,
    prev: TileSummaryF32,
    row_tiles: &[TileSummaryF32],
    ty0: usize,
    ty1: usize,
) -> TileSummaryF32 {
    let mut need_full = prev.is_empty();
    if !need_full {
        let min_ty = shape.pixel(prev.min_idx)[1] / TAYLOR_TILE_SIDE;
        let max_ty = shape.pixel(prev.max_idx)[1] / TAYLOR_TILE_SIDE;
        need_full = (min_ty >= ty0 && min_ty <= ty1) || (max_ty >= ty0 && max_ty <= ty1);
    }
    let mut best = if need_full {
        let mut acc = TileSummaryF32::EMPTY;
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

/// 2D `TAYLOR_TILE_SIDE²` tiled `f32` extrema cache with per-column summaries.
pub(crate) struct TaylorExtremaF32 {
    shape: PlaneShape,
    tiles_x: usize,
    tiles_y: usize,
    first_unsupported: Option<usize>,
    tiles: Vec<TileSummaryF32>,
    col_best: Vec<TileSummaryF32>,
}

impl TaylorExtremaF32 {
    #[must_use]
    pub(crate) fn unpopulated(shape: PlaneShape, support: &Support) -> Self {
        assert_eq!(support.shape(), shape, "support covers plane");
        let tiles_x = shape.nx.div_ceil(TAYLOR_TILE_SIDE);
        let tiles_y = shape.ny.div_ceil(TAYLOR_TILE_SIDE);
        Self {
            shape,
            tiles_x,
            tiles_y,
            first_unsupported: first_unsupported_pixel(support),
            tiles: vec![TileSummaryF32::EMPTY; tiles_x * tiles_y],
            col_best: vec![TileSummaryF32::EMPTY; tiles_x],
        }
    }

    #[inline]
    pub(crate) const fn tiles_y(&self) -> usize {
        self.tiles_y
    }

    pub(crate) fn strip_mut(
        &mut self,
        tx0: usize,
        tx1: usize,
    ) -> (&mut [TileSummaryF32], &mut [TileSummaryF32]) {
        (
            &mut self.tiles[tx0 * self.tiles_y..(tx1 + 1) * self.tiles_y],
            &mut self.col_best[tx0..=tx1],
        )
    }

    pub(crate) fn fill_empty_window(&mut self, low: [usize; 2], high: [usize; 2]) {
        if self.shape.is_empty() || low[0] > high[0] || low[1] > high[1] {
            return;
        }
        let tx0 = (low[0] / TAYLOR_TILE_SIDE).min(self.tiles_x - 1);
        let tx1 = (high[0].min(self.shape.nx - 1)) / TAYLOR_TILE_SIDE;
        let ty0 = (low[1] / TAYLOR_TILE_SIDE).min(self.tiles_y - 1);
        let ty1 = (high[1].min(self.shape.ny - 1)) / TAYLOR_TILE_SIDE;
        for tx in tx0..=tx1 {
            let row = &mut self.tiles[tx * self.tiles_y..(tx + 1) * self.tiles_y];
            row[ty0..=ty1].fill(TileSummaryF32::EMPTY);
            self.col_best[tx] = TileSummaryF32::EMPTY;
        }
    }

    /// Exact `f32` equivalent of `crate::plane::casacore_max_abs`.
    #[must_use]
    pub(crate) fn casacore_max_abs(&self) -> (usize, f32) {
        let shape = self.shape;
        let mut global = TileSummaryF32::EMPTY;
        for &col in &self.col_best {
            global.merge_into(shape, col);
        }
        let mut maximum = (0, f32::NEG_INFINITY);
        let mut minimum = (0, f32::INFINITY);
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
            if 0.0 > maximum.1 || (0.0 == maximum.1 && shape.scans_before(unsupported, maximum.0)) {
                maximum = (unsupported, 0.0);
            }
            if 0.0 < minimum.1 || (0.0 == minimum.1 && shape.scans_before(unsupported, minimum.0)) {
                minimum = (unsupported, 0.0);
            }
        }
        if minimum.1.abs() > maximum.1.abs() {
            minimum
        } else {
            maximum
        }
    }
}
