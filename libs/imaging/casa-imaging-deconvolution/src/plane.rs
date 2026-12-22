// SPDX-License-Identifier: LGPL-3.0-or-later
//! Plane layout, the cleanable support, and CASA's peak searches.

/// The shape of one image plane.
///
/// Pixels are stored x-major: pixel `(x, y)` is at `x * ny + y`. That is the
/// layout of the normal state, masks and model the minor cycle is fed from,
/// so no plane is transposed on the way in or out. casacore scans arrays
/// x fastest; the peak searches below reproduce its tie order explicitly.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PlaneShape {
    /// Pixels along x (the first image axis).
    pub nx: usize,
    /// Pixels along y (the second image axis).
    pub ny: usize,
}

impl PlaneShape {
    /// A plane of `nx` by `ny` pixels.
    #[must_use]
    pub const fn new(nx: usize, ny: usize) -> Self {
        Self { nx, ny }
    }

    /// Number of pixels.
    #[must_use]
    pub const fn len(self) -> usize {
        self.nx * self.ny
    }

    /// Whether the plane has no pixels.
    #[must_use]
    pub const fn is_empty(self) -> bool {
        self.len() == 0
    }

    /// Storage index of pixel `(x, y)`.
    #[must_use]
    pub const fn index(self, x: usize, y: usize) -> usize {
        x * self.ny + y
    }

    /// Pixel `[x, y]` of a storage index.
    #[must_use]
    pub const fn pixel(self, index: usize) -> [usize; 2] {
        [index / self.ny, index % self.ny]
    }

    /// The image centre `(nx/2, ny/2)`, where CASA centres PSFs and scale
    /// functions.
    #[must_use]
    pub const fn centre(self) -> [usize; 2] {
        [self.nx / 2, self.ny / 2]
    }

    /// Whether storage index `a` comes before `b` in casacore's x-fastest
    /// scan order.
    #[must_use]
    pub const fn scans_before(self, a: usize, b: usize) -> bool {
        let [ax, ay] = self.pixel(a);
        let [bx, by] = self.pixel(b);
        ay < by || (ay == by && ax < bx)
    }
}

/// The pixels a component may be placed on: the clean mask and the valid
/// model support (the primary-beam limit) together.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Support {
    shape: PlaneShape,
    pixels: Vec<bool>,
    count: usize,
}

impl Support {
    /// Support from one flag per pixel, in storage order.
    ///
    /// # Panics
    ///
    /// When the flags do not cover the plane.
    #[must_use]
    pub fn new(shape: PlaneShape, pixels: Vec<bool>) -> Self {
        assert_eq!(pixels.len(), shape.len(), "support covers its plane");
        let count = pixels.iter().filter(|pixel| **pixel).count();
        Self {
            shape,
            pixels,
            count,
        }
    }

    /// Every pixel of the plane.
    #[must_use]
    pub fn full(shape: PlaneShape) -> Self {
        Self::new(shape, vec![true; shape.len()])
    }

    /// The plane this support covers.
    #[must_use]
    pub const fn shape(&self) -> PlaneShape {
        self.shape
    }

    /// Whether storage index `index` is supported.
    #[must_use]
    pub fn contains(&self, index: usize) -> bool {
        self.pixels[index]
    }

    /// The flags in storage order.
    #[must_use]
    pub fn as_slice(&self) -> &[bool] {
        &self.pixels
    }

    /// Number of supported pixels (CASA's mask sum).
    #[must_use]
    pub const fn count(&self) -> usize {
        self.count
    }

    /// Whether no pixel is supported.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.count == 0
    }
}

/// The supported pixel of largest absolute value, as the Fortran `hclean`
/// peak search finds it: a pixel replaces the best only when strictly
/// larger, so among equal magnitudes the first in x-fastest order wins.
/// NaN values are skipped ([`crate::run_plane`] refuses a nonfinite plane).
/// Returns the index and the signed value; `None` when nothing is supported.
#[must_use]
pub fn first_peak(values: &[f64], support: &Support) -> Option<(usize, f64)> {
    let shape = support.shape();
    let mut best: Option<(usize, f64)> = None;
    for (index, (&value, &supported)) in values.iter().zip(support.as_slice()).enumerate() {
        if !supported || value.is_nan() {
            continue;
        }
        let magnitude = value.abs();
        if best.is_none_or(|(at, peak)| {
            magnitude > peak.abs() || (magnitude == peak.abs() && shape.scans_before(index, at))
        }) {
            best = Some((index, value));
        }
    }
    best
}

/// casacore's `findMaxAbsMask`: the signed extreme of largest magnitude
/// over the supported pixels, taken from `minMax`. The maximum and the
/// minimum are each the first occurrence in x-fastest order, and the
/// minimum wins only when strictly larger in magnitude.
///
/// Unsupported pixels take part as zeros (casacore multiplies by the mask),
/// so with no supported pixel the result is `(0, 0.0)`.
#[must_use]
pub fn casacore_max_abs(values: &[f64], support: &Support) -> (usize, f64) {
    let shape = support.shape();
    let mut maximum = (0, f64::NEG_INFINITY);
    let mut minimum = (0, f64::INFINITY);
    for (index, (&value, &supported)) in values.iter().zip(support.as_slice()).enumerate() {
        let value = if supported { value } else { 0.0 };
        if value > maximum.1 || (value == maximum.1 && shape.scans_before(index, maximum.0)) {
            maximum = (index, value);
        }
        if value < minimum.1 || (value == minimum.1 && shape.scans_before(index, minimum.0)) {
            minimum = (index, value);
        }
    }
    if minimum.1.abs() > maximum.1.abs() {
        minimum
    } else {
        maximum
    }
}

/// Parallel version of [`casacore_max_abs`] across column strips inside the
/// current rayon pool when `lanes > 1` and `values` has at least `65_536`
/// elements, preserving the exact `scans_before` tie order.
pub(crate) fn casacore_max_abs_parallel(
    values: &[f64],
    support: &Support,
    lanes: usize,
) -> (usize, f64) {
    use rayon::prelude::*;

    let shape = support.shape();
    let active = crate::scales::active_lanes(lanes, shape.nx);
    if values.len() < 65_536 || active == 1 || shape.ny == 0 {
        return casacore_max_abs(values, support);
    }
    let block_cols = shape.nx.div_ceil(active);
    let block_len = block_cols * shape.ny;
    let block_count = shape.nx.div_ceil(block_cols);
    let support_slice = support.as_slice();
    let (maximum, minimum) = (0..block_count)
        .into_par_iter()
        .map(|block| {
            let start = block * block_len;
            let end = (start + block_len).min(values.len());
            let mut local_max = (0, f64::NEG_INFINITY);
            let mut local_min = (0, f64::INFINITY);
            for (offset, (&value, &supported)) in values[start..end]
                .iter()
                .zip(&support_slice[start..end])
                .enumerate()
            {
                let index = start + offset;
                let value = if supported { value } else { 0.0 };
                if value > local_max.1
                    || (value == local_max.1 && shape.scans_before(index, local_max.0))
                {
                    local_max = (index, value);
                }
                if value < local_min.1
                    || (value == local_min.1 && shape.scans_before(index, local_min.0))
                {
                    local_min = (index, value);
                }
            }
            (local_max, local_min)
        })
        .reduce(
            || ((0, f64::NEG_INFINITY), (0, f64::INFINITY)),
            |(max_a, min_a), (max_b, min_b)| {
                let maximum = if max_b.1 > max_a.1
                    || (max_b.1 == max_a.1 && shape.scans_before(max_b.0, max_a.0))
                {
                    max_b
                } else {
                    max_a
                };
                let minimum = if min_b.1 < min_a.1
                    || (min_b.1 == min_a.1 && shape.scans_before(min_b.0, min_a.0))
                {
                    min_b
                } else {
                    min_a
                };
                (maximum, minimum)
            },
        );
    if minimum.1.abs() > maximum.1.abs() {
        minimum
    } else {
        maximum
    }
}

/// Side length (pixels) of one tile in [`TileExtrema`].
pub(crate) const TILE_SIDE: usize = 64;

/// Sentinel storage index marking a tile with no supported non-NaN pixel.
const EMPTY_TILE_INDEX: usize = usize::MAX;

/// Associative monoid summary of one `64×64` tile over supported non-NaN
/// pixels, breaking ties in casacore's x-fastest (`scans_before`) order.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct TileSummary {
    min_idx: usize,
    min_val: f64,
    max_idx: usize,
    max_val: f64,
}

#[cfg(target_pointer_width = "64")]
const _: () = assert!(size_of::<TileSummary>() == 32);

impl TileSummary {
    const EMPTY: Self = Self {
        min_idx: EMPTY_TILE_INDEX,
        min_val: f64::INFINITY,
        max_idx: EMPTY_TILE_INDEX,
        max_val: f64::NEG_INFINITY,
    };

    const fn is_empty(self) -> bool {
        self.max_idx == EMPTY_TILE_INDEX
    }
}

/// Heap bytes retained by one [`TileExtrema`] cache for a plane of `shape`:
/// `ceil(nx / 64) * ceil(ny / 64) * size_of::<TileSummary>()` (`32 B/tile` on
/// 64-bit targets).
#[must_use]
pub(crate) fn tile_extrema_bytes(shape: PlaneShape) -> u64 {
    let tiles_x = shape.nx.div_ceil(TILE_SIDE) as u64;
    let tiles_y = shape.ny.div_ceil(TILE_SIDE) as u64;
    tiles_x * tiles_y * size_of::<TileSummary>() as u64
}

/// Inclusive `[low, high]` target pixel bounds modified by
/// `crate::patch::subtract_window` for `target_shape`, `source_shape`,
/// `centre`, `at`, and `half`, or `None` when the clipped box is empty.
#[must_use]
pub(crate) fn subtract_window_bounds(
    target_shape: PlaneShape,
    source_shape: PlaneShape,
    centre: [usize; 2],
    at: [usize; 2],
    half: [usize; 2],
) -> Option<([usize; 2], [usize; 2])> {
    let axis = |at: usize, centre: usize, half: usize, target: usize, source: usize| {
        let low = at.min(half).min(centre);
        let high = target
            .saturating_sub(at)
            .min(half)
            .min(source.saturating_sub(centre));
        if low == 0 && high == 0 {
            None
        } else {
            Some((at - low, at + high - 1))
        }
    };
    let (x0, x1) = axis(at[0], centre[0], half[0], target_shape.nx, source_shape.nx)?;
    let (y0, y1) = axis(at[1], centre[1], half[1], target_shape.ny, source_shape.ny)?;
    Some(([x0, y0], [x1, y1]))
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

/// Number of `64×64` tiles processed per vertical band during fused updates
/// (`16 * 64 = 1024` contiguous `f64`s = `8 KiB` per column segment).
pub(crate) const BAND_TILES: usize = 16;

/// Branchless, auto-vectorizable column min/max scan over all pixels in `row`.
///
/// Uses strict IEEE comparisons (`>` / `<`) so `NaN` values are ignored and
/// ties keep the earliest value in `row`.
#[inline]
pub(crate) fn scan_col_minmax_unmasked(row: &[f64], col_max: &mut f64, col_min: &mut f64) {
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
pub(crate) fn scan_col_minmax_masked(
    row_vals: &[f64],
    row_sup: &[bool],
    col_max: &mut f64,
    col_min: &mut f64,
) {
    let mut mx = *col_max;
    let mut mn = *col_min;
    for (&value, &supported) in row_vals.iter().zip(row_sup) {
        let max_cand = if supported { value } else { f64::NEG_INFINITY };
        let min_cand = if supported { value } else { f64::INFINITY };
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

/// Running extrema for one `64×64` tile scanned with `x` outer and `y` inner.
///
/// Because `x >= best_x` for every previously seen pixel, `scans_before((x, y),
/// (best_x, best_y))` simplifies to `y < best_y` with zero integer divisions.
#[derive(Clone, Copy)]
pub(crate) struct TileAccumulator {
    min_x: usize,
    min_y: usize,
    min_val: f64,
    max_x: usize,
    max_y: usize,
    max_val: f64,
}

impl TileAccumulator {
    pub(crate) const EMPTY: Self = Self {
        min_x: 0,
        min_y: usize::MAX,
        min_val: f64::INFINITY,
        max_x: 0,
        max_y: usize::MAX,
        max_val: f64::NEG_INFINITY,
    };

    /// Fold one unmasked column segment `[y0..y0 + row.len()]` at global `x`
    /// using its precomputed `(col_max, col_min)`.
    #[inline]
    pub(crate) fn merge_col_unmasked(
        &mut self,
        x: usize,
        y0: usize,
        row: &[f64],
        col_max: f64,
        col_min: f64,
    ) {
        if col_max == f64::NEG_INFINITY && col_min == f64::INFINITY {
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

    /// Fold one masked column segment `[y0..y0 + row_vals.len()]` at global `x`
    /// using its precomputed `(col_max, col_min)`.
    #[inline]
    pub(crate) fn merge_col_masked(
        &mut self,
        x: usize,
        y0: usize,
        row_vals: &[f64],
        row_sup: &[bool],
        col_max: f64,
        col_min: f64,
    ) {
        if col_max == f64::NEG_INFINITY && col_min == f64::INFINITY {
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
    pub(crate) fn finish(self, shape: PlaneShape) -> TileSummary {
        if self.max_y == usize::MAX {
            TileSummary::EMPTY
        } else {
            TileSummary {
                min_idx: shape.index(self.min_x, self.min_y),
                min_val: self.min_val,
                max_idx: shape.index(self.max_x, self.max_y),
                max_val: self.max_val,
            }
        }
    }
}

/// Fold untouched unmasked columns `lx_range` (relative to `x_base`) across
/// vertical tile band `band_ty0..band_ty0 + accs.len()`.
pub(crate) fn scan_band_cols_unmasked(
    accs: &mut [TileAccumulator],
    values: &[f64],
    ny: usize,
    x_base: usize,
    lx_range: std::ops::Range<usize>,
    band_ty0: usize,
) {
    for lx in lx_range {
        let x = x_base + lx;
        let col = &values[lx * ny..];
        for (k, acc) in accs.iter_mut().enumerate() {
            let y0 = (band_ty0 + k) * TILE_SIDE;
            let y1 = (y0 + TILE_SIDE).min(ny);
            let row = &col[y0..y1];
            let mut col_max = f64::NEG_INFINITY;
            let mut col_min = f64::INFINITY;
            scan_col_minmax_unmasked(row, &mut col_max, &mut col_min);
            acc.merge_col_unmasked(x, y0, row, col_max, col_min);
        }
    }
}

/// Fold untouched masked columns `lx_range` (relative to `x_base`) across
/// vertical tile band `band_ty0..band_ty0 + accs.len()`.
pub(crate) fn scan_band_cols_masked(
    accs: &mut [TileAccumulator],
    values: &[f64],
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
            let y0 = (band_ty0 + k) * TILE_SIDE;
            let y1 = (y0 + TILE_SIDE).min(ny);
            let row_vals = &col_vals[y0..y1];
            let row_sup = &col_sup[y0..y1];
            let mut col_max = f64::NEG_INFINITY;
            let mut col_min = f64::INFINITY;
            scan_col_minmax_masked(row_vals, row_sup, &mut col_max, &mut col_min);
            acc.merge_col_masked(x, y0, row_vals, row_sup, col_max, col_min);
        }
    }
}

/// Write finished band summaries into one tile-column slice `row_tiles`.
#[inline]
pub(crate) fn flush_band(
    accs: &[TileAccumulator],
    row_tiles: &mut [TileSummary],
    shape: PlaneShape,
    band_ty0: usize,
) {
    for (k, acc) in accs.iter().enumerate() {
        row_tiles[band_ty0 + k] = acc.finish(shape);
    }
}

/// Scan one `64×64` tile when every pixel in the plane is supported.
fn scan_tile_unmasked(shape: PlaneShape, values: &[f64], tx: usize, ty: usize) -> TileSummary {
    let x0 = tx * TILE_SIDE;
    let x1 = (x0 + TILE_SIDE).min(shape.nx);
    let y0 = ty * TILE_SIDE;
    let y1 = (y0 + TILE_SIDE).min(shape.ny);
    let ny = shape.ny;
    let mut acc = TileAccumulator::EMPTY;
    for x in x0..x1 {
        let row = &values[x * ny + y0..x * ny + y1];
        let mut col_max = f64::NEG_INFINITY;
        let mut col_min = f64::INFINITY;
        scan_col_minmax_unmasked(row, &mut col_max, &mut col_min);
        acc.merge_col_unmasked(x, y0, row, col_max, col_min);
    }
    acc.finish(shape)
}

/// Scan one `64×64` tile over supported non-NaN pixels.
fn scan_tile_masked(
    shape: PlaneShape,
    values: &[f64],
    support: &[bool],
    tx: usize,
    ty: usize,
) -> TileSummary {
    let x0 = tx * TILE_SIDE;
    let x1 = (x0 + TILE_SIDE).min(shape.nx);
    let y0 = ty * TILE_SIDE;
    let y1 = (y0 + TILE_SIDE).min(shape.ny);
    let ny = shape.ny;
    let mut acc = TileAccumulator::EMPTY;
    for x in x0..x1 {
        let base = x * ny;
        let row_vals = &values[base + y0..base + y1];
        let row_sup = &support[base + y0..base + y1];
        let mut col_max = f64::NEG_INFINITY;
        let mut col_min = f64::INFINITY;
        scan_col_minmax_masked(row_vals, row_sup, &mut col_max, &mut col_min);
        acc.merge_col_masked(x, y0, row_vals, row_sup, col_max, col_min);
    }
    acc.finish(shape)
}

/// 2D `64×64` tiled extrema cache over one plane, maintaining an exact
/// associative monoid under `PlaneShape::scans_before` that reproduces
/// [`casacore_max_abs`] and [`first_peak`] bit-for-bit while rescanning only
/// tiles overlapping each mutated patch window.
pub(crate) struct TileExtrema {
    shape: PlaneShape,
    tiles_x: usize,
    tiles_y: usize,
    first_unsupported: Option<usize>,
    tiles: Vec<TileSummary>,
}

impl TileExtrema {
    /// Allocate an unpopulated cache sized for `shape` and `support`; callers
    /// must populate it (e.g. via [`Self::update_window`] over the full plane)
    /// before querying.
    #[must_use]
    pub(crate) fn unpopulated(shape: PlaneShape, support: &Support) -> Self {
        assert_eq!(support.shape(), shape, "support covers plane");
        let tiles_x = shape.nx.div_ceil(TILE_SIDE);
        let tiles_y = shape.ny.div_ceil(TILE_SIDE);
        Self {
            shape,
            tiles_x,
            tiles_y,
            first_unsupported: first_unsupported_pixel(support),
            tiles: vec![TileSummary::EMPTY; tiles_x * tiles_y],
        }
    }

    /// Build a populated cache over `values` and `support`, parallelizing
    /// across up to `lanes` workers in the active rayon pool for large planes.
    #[must_use]
    pub(crate) fn new(values: &[f64], support: &Support, lanes: usize) -> Self {
        let shape = support.shape();
        let mut cache = Self::unpopulated(shape, support);
        if !shape.is_empty() {
            cache.update_window(values, support, [0, 0], [shape.nx - 1, shape.ny - 1], lanes);
        }
        cache
    }

    pub(crate) const fn tiles_y(&self) -> usize {
        self.tiles_y
    }

    pub(crate) fn tile_strip_mut(&mut self, tx0: usize, tx1: usize) -> &mut [TileSummary] {
        &mut self.tiles[tx0 * self.tiles_y..(tx1 + 1) * self.tiles_y]
    }

    pub(crate) fn fill_empty_window(&mut self, low: [usize; 2], high: [usize; 2]) {
        if self.shape.is_empty() || low[0] > high[0] || low[1] > high[1] {
            return;
        }
        let tx0 = (low[0] / TILE_SIDE).min(self.tiles_x - 1);
        let tx1 = (high[0].min(self.shape.nx - 1)) / TILE_SIDE;
        let ty0 = (low[1] / TILE_SIDE).min(self.tiles_y - 1);
        let ty1 = (high[1].min(self.shape.ny - 1)) / TILE_SIDE;
        for tx in tx0..=tx1 {
            let row = &mut self.tiles[tx * self.tiles_y..(tx + 1) * self.tiles_y];
            row[ty0..=ty1].fill(TileSummary::EMPTY);
        }
    }

    /// Rescan only the tiles overlapping the inclusive pixel window
    /// `[low..=high]`, parallelizing across up to `lanes` workers when the
    /// window spans at least 16 tiles.
    pub(crate) fn update_window(
        &mut self,
        values: &[f64],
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
        let tx0 = (low[0] / TILE_SIDE).min(self.tiles_x - 1);
        let tx1 = (high[0].min(shape.nx - 1)) / TILE_SIDE;
        let ty0 = (low[1] / TILE_SIDE).min(self.tiles_y - 1);
        let ty1 = (high[1].min(shape.ny - 1)) / TILE_SIDE;
        if support.is_empty() {
            for tx in tx0..=tx1 {
                let row = &mut self.tiles[tx * self.tiles_y..(tx + 1) * self.tiles_y];
                row[ty0..=ty1].fill(TileSummary::EMPTY);
            }
            return;
        }
        let unmasked = support.count() == shape.len();
        let support_slice = support.as_slice();
        let tx_count = tx1 - tx0 + 1;
        let ty_count = ty1 - ty0 + 1;
        let active = crate::scales::active_lanes(lanes, tx_count);
        if tx_count * ty_count >= 16 && active > 1 {
            use rayon::prelude::*;
            let strip_tx = tx_count.div_ceil(active);
            let tiles_y = self.tiles_y;
            self.tiles[tx0 * tiles_y..(tx1 + 1) * tiles_y]
                .par_chunks_mut(strip_tx * tiles_y)
                .enumerate()
                .for_each(|(strip, chunk)| {
                    let strip_start = tx0 + strip * strip_tx;
                    let rows = chunk.len() / tiles_y;
                    for row in 0..rows {
                        let tx = strip_start + row;
                        let row_tiles = &mut chunk[row * tiles_y..(row + 1) * tiles_y];
                        for (offset, slot) in row_tiles[ty0..=ty1].iter_mut().enumerate() {
                            let ty = ty0 + offset;
                            *slot = if unmasked {
                                scan_tile_unmasked(shape, values, tx, ty)
                            } else {
                                scan_tile_masked(shape, values, support_slice, tx, ty)
                            };
                        }
                    }
                });
        } else {
            for tx in tx0..=tx1 {
                let row_tiles = &mut self.tiles[tx * self.tiles_y..(tx + 1) * self.tiles_y];
                for (offset, slot) in row_tiles[ty0..=ty1].iter_mut().enumerate() {
                    let ty = ty0 + offset;
                    *slot = if unmasked {
                        scan_tile_unmasked(shape, values, tx, ty)
                    } else {
                        scan_tile_masked(shape, values, support_slice, tx, ty)
                    };
                }
            }
        }
    }

    /// Refresh the cache after a mask change confined to `[low..=high]`.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn update_support_window(
        &mut self,
        values: &[f64],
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
    pub(crate) fn rebuild(&mut self, values: &[f64], support: &Support, lanes: usize) {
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

    fn reduce_all(&self) -> TileSummary {
        let shape = self.shape;
        let mut best = TileSummary::EMPTY;
        for &tile in &self.tiles {
            if tile.is_empty() {
                continue;
            }
            if best.is_empty() {
                best = tile;
                continue;
            }
            if tile.max_val > best.max_val
                || (tile.max_val == best.max_val && shape.scans_before(tile.max_idx, best.max_idx))
            {
                best.max_idx = tile.max_idx;
                best.max_val = tile.max_val;
            }
            if tile.min_val < best.min_val
                || (tile.min_val == best.min_val && shape.scans_before(tile.min_idx, best.min_idx))
            {
                best.min_idx = tile.min_idx;
                best.min_val = tile.min_val;
            }
        }
        best
    }

    /// Exact bit-for-bit equivalent of [`first_peak`].
    #[must_use]
    pub(crate) fn first_peak(&self) -> Option<(usize, f64)> {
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

    /// Exact bit-for-bit equivalent of [`casacore_max_abs`].
    #[must_use]
    pub(crate) fn casacore_max_abs(&self) -> (usize, f64) {
        let shape = self.shape;
        let global = self.reduce_all();
        let mut maximum = (0, f64::NEG_INFINITY);
        let mut minimum = (0, f64::INFINITY);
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

/// The largest absolute value over the supported pixels; zero when none is.
#[must_use]
pub fn peak_magnitude(values: &[f64], support: &Support) -> f64 {
    values
        .iter()
        .zip(support.as_slice())
        .filter(|(_, supported)| **supported)
        .fold(0.0_f64, |peak, (value, _)| peak.max(value.abs()))
}

/// The PSF peak as CASA's `MatrixCleaner::findPSFMaxAbs` finds it: the
/// largest magnitude inside the central `findBeamPatch(0, nx, ny, 4, 20)`
/// box, scanned x fastest with strictly-greater replacement. The box's
/// upper bounds are exclusive, as in casacore, and an axis no longer than
/// the patch is searched from 0 to its last pixel exclusive.
#[must_use]
pub fn psf_peak<T: Copy + Into<f64>>(psf: &[T], shape: PlaneShape) -> Option<usize> {
    let support = beam_patch(0.0, shape);
    let bounds = |extent: usize| {
        if extent > support {
            (extent / 2 - support / 2, extent / 2 + support / 2)
        } else {
            (0, extent.saturating_sub(1))
        }
    };
    let (x0, x1) = bounds(shape.nx);
    let (y0, y1) = bounds(shape.ny);
    let mut best: Option<(usize, f64)> = None;
    for y in y0..y1 {
        for x in x0..x1 {
            let index = shape.index(x, y);
            let magnitude = psf[index].into().abs();
            if best.is_none_or(|(_, peak)| magnitude > peak) {
                best = Some((index, magnitude));
            }
        }
    }
    best.map(|(index, _)| index)
}

/// `MatrixCleaner::findBeamPatch(maxScaleSize, nx, ny, 4, 20)`: the even
/// side of the PSF patch the multi-term cleaner updates within, at least
/// 80 pixels and at most the smaller image axis.
#[must_use]
pub fn beam_patch(maximum_scale_px: f64, shape: PlaneShape) -> usize {
    const PSF_BEAM: f64 = 4.0;
    const BEAMS: f64 = 20.0;
    let mut support =
        ((PSF_BEAM * PSF_BEAM + maximum_scale_px * maximum_scale_px).sqrt() * BEAMS) as usize;
    if (support as f64) < PSF_BEAM * BEAMS {
        support = (PSF_BEAM * BEAMS) as usize;
    }
    if support > shape.nx || support > shape.ny {
        support = shape.nx.min(shape.ny);
    }
    if !support.is_multiple_of(2) {
        support -= 1;
    }
    support
}

/// CASA's robust noise of one plane (`SIImageStore::calcRobustRMS` with
/// `fastnoise=True`): casacore's classical median of the supported values
/// and 1.4826 times their median absolute deviation. `None` when nothing
/// is supported.
#[must_use]
pub fn robust_noise(values: &[f64], support: &Support) -> Option<RobustNoise> {
    let mut samples = values
        .iter()
        .zip(support.as_slice())
        .filter(|(_, supported)| **supported)
        .map(|(value, _)| *value)
        .collect::<Vec<_>>();
    crate::noise::classical_noise(&mut samples)
}

/// The robust statistics of one residual plane.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct RobustNoise {
    /// Median of the supported values.
    pub median: f64,
    /// 1.4826 times the median absolute deviation
    /// ([`crate::noise::CASA_MAD_TO_RMS`]).
    pub rms: f64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hclean_ties_go_to_the_first_pixel_in_x_fastest_order() {
        let shape = PlaneShape::new(3, 4);
        let mut values = vec![0.0; shape.len()];
        // (2, 1) precedes (0, 3) in x-fastest order although it is stored later.
        values[shape.index(0, 3)] = -2.0;
        values[shape.index(2, 1)] = 2.0;
        let support = Support::full(shape);
        assert_eq!(
            first_peak(&values, &support),
            Some((shape.index(2, 1), 2.0))
        );
        values[shape.index(1, 0)] = -2.0;
        assert_eq!(
            first_peak(&values, &support),
            Some((shape.index(1, 0), -2.0))
        );
        let masked = Support::new(
            shape,
            (0..shape.len()).map(|i| i != shape.index(1, 0)).collect(),
        );
        assert_eq!(first_peak(&values, &masked), Some((shape.index(2, 1), 2.0)));
        assert_eq!(
            first_peak(&values, &Support::new(shape, vec![false; 12])),
            None
        );
    }

    #[test]
    fn casacore_max_abs_prefers_the_maximum_on_equal_magnitude() {
        let shape = PlaneShape::new(4, 3);
        let mut values = vec![0.5; shape.len()];
        values[shape.index(0, 0)] = -3.0;
        values[shape.index(3, 2)] = 3.0;
        let support = Support::full(shape);
        assert_eq!(
            casacore_max_abs(&values, &support),
            (shape.index(3, 2), 3.0)
        );
        values[shape.index(1, 1)] = -3.5;
        assert_eq!(
            casacore_max_abs(&values, &support),
            (shape.index(1, 1), -3.5)
        );
        // Masked pixels count as zeros.
        let only_low = Support::new(shape, (0..12).map(|i| values[i] == 0.5).collect());
        assert_eq!(casacore_max_abs(&values, &only_low).1, 0.5);
        let none = Support::new(shape, vec![false; 12]);
        assert_eq!(casacore_max_abs(&values, &none), (0, 0.0));
    }

    #[test]
    fn the_psf_peak_is_searched_in_the_central_patch_with_exclusive_bounds() {
        // 100 pixels: patch 80, box 10..90 on both axes.
        let shape = PlaneShape::new(100, 100);
        let mut psf = vec![0.0; shape.len()];
        psf[shape.index(50, 50)] = 1.0;
        psf[shape.index(5, 50)] = 2.0;
        psf[shape.index(50, 90)] = 2.0;
        assert_eq!(psf_peak(&psf, shape), Some(shape.index(50, 50)));
        // An axis no longer than the patch ends one short of its last pixel.
        let small = PlaneShape::new(9, 7);
        let mut psf = vec![0.0; small.len()];
        psf[small.index(8, 3)] = 5.0;
        psf[small.index(4, 3)] = 1.0;
        assert_eq!(psf_peak(&psf, small), Some(small.index(4, 3)));
    }

    #[test]
    fn beam_patch_is_even_and_bounded_by_the_image() {
        assert_eq!(beam_patch(0.0, PlaneShape::new(512, 512)), 80);
        assert_eq!(beam_patch(10.0, PlaneShape::new(512, 512)), 214);
        assert_eq!(beam_patch(0.0, PlaneShape::new(100, 75)), 74);
        assert_eq!(beam_patch(0.0, PlaneShape::new(64, 64)), 64);
    }

    #[test]
    fn robust_noise_is_the_scaled_median_absolute_deviation_of_the_support() {
        let shape = PlaneShape::new(1, 5);
        let values = [1.0, 2.0, 3.0, 100.0, -50.0];
        let support = Support::new(shape, vec![true, true, true, false, false]);
        let noise = robust_noise(&values, &support).expect("support");
        assert_eq!(noise.median, 2.0);
        assert_eq!(noise.rms, crate::noise::CASA_MAD_TO_RMS);
        assert_eq!(
            robust_noise(&values, &Support::new(shape, vec![false; 5])),
            None
        );
    }

    #[test]
    fn casacore_max_abs_parallel_matches_serial_with_ties_and_masks() {
        let shape = PlaneShape::new(257, 260);
        let values = (0..shape.len())
            .map(|i| ((i % 97) as f64 - 48.0) * 0.25)
            .collect::<Vec<_>>();
        let support = Support::new(shape, (0..shape.len()).map(|i| i % 5 != 0).collect());
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(4)
            .build()
            .unwrap();
        let serial = casacore_max_abs(&values, &support);
        let parallel = pool.install(|| casacore_max_abs_parallel(&values, &support, 4));
        assert_eq!(parallel, serial);

        let all_masked = Support::new(shape, vec![false; shape.len()]);
        assert_eq!(
            pool.install(|| casacore_max_abs_parallel(&values, &all_masked, 4)),
            casacore_max_abs(&values, &all_masked)
        );
    }

    fn next_u64(state: &mut u64) -> u64 {
        let mut x = *state;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        *state = x;
        x
    }

    fn assert_extrema_bit_identical(
        cache: &TileExtrema,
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
                let mut serial = TileExtrema::new(&values, support, 1);
                let mut parallel = pool.install(|| TileExtrema::new(&values, support, 4));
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
            let cache = TileExtrema::new(&all_nan, sup, 1);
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
        let mut cache = TileExtrema::new(&leading_nan, &full, 1);
        assert_extrema_bit_identical(&cache, &leading_nan, &full, "leading_nan");
        // Mutating the finite peak to NaN promotes the remaining finite pixel.
        leading_nan[shape.index(64, 2)] = f64::NAN;
        cache.update_window(&leading_nan, &full, [64, 2], [64, 2], 1);
        assert_extrema_bit_identical(&cache, &leading_nan, &full, "peak_to_nan");

        // 3. Infinities: single -inf among NaNs, single +inf among NaNs, and +/-inf tie.
        let mut only_neg_inf = vec![f64::NAN; shape.len()];
        only_neg_inf[shape.index(65, 64)] = f64::NEG_INFINITY;
        assert_extrema_bit_identical(
            &TileExtrema::new(&only_neg_inf, &full, 1),
            &only_neg_inf,
            &full,
            "only_neg_inf",
        );

        let mut only_pos_inf = vec![f64::NAN; shape.len()];
        only_pos_inf[shape.index(65, 64)] = f64::INFINITY;
        assert_extrema_bit_identical(
            &TileExtrema::new(&only_pos_inf, &full, 1),
            &only_pos_inf,
            &full,
            "only_pos_inf",
        );

        let mut inf_tie = vec![0.0; shape.len()];
        inf_tie[shape.index(64, 1)] = f64::NEG_INFINITY;
        inf_tie[shape.index(2, 64)] = f64::INFINITY;
        assert_extrema_bit_identical(
            &TileExtrema::new(&inf_tie, &full, 1),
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
            &TileExtrema::new(&zeros, &mask_later, 1),
            &zeros,
            &mask_later,
            "signed_zero_before_masked",
        );
        let mut mask_earlier_flags = vec![true; shape.len()];
        mask_earlier_flags[shape.index(0, 0)] = false;
        let mask_earlier = Support::new(shape, mask_earlier_flags);
        assert_extrema_bit_identical(
            &TileExtrema::new(&zeros, &mask_earlier, 1),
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
        let mut cache = TileExtrema::new(&values, &support, 1);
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
        let mut cache = pool.install(|| TileExtrema::new(&values, &support, 4));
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

    #[test]
    fn subtract_window_bounds_matches_mutated_pixels_exhaustively() {
        for (target_shape, source_shape, centre, half) in [
            (PlaneShape::new(1, 1), PlaneShape::new(1, 1), [0, 0], [0, 0]),
            (PlaneShape::new(7, 5), PlaneShape::new(6, 9), [2, 5], [3, 2]),
            (
                PlaneShape::new(13, 9),
                PlaneShape::new(13, 9),
                [10, 1],
                [6, 4],
            ),
        ] {
            let source = vec![1.0; source_shape.len()];
            for at in 0..target_shape.len() {
                let at_px = target_shape.pixel(at);
                let mut target = vec![0.0; target_shape.len()];
                crate::patch::subtract_window(
                    &mut target,
                    target_shape,
                    &source,
                    source_shape,
                    centre,
                    at_px,
                    half,
                    1.0,
                )
                .unwrap();
                let bounds =
                    subtract_window_bounds(target_shape, source_shape, centre, at_px, half);
                for x in 0..target_shape.nx {
                    for y in 0..target_shape.ny {
                        let changed = target[target_shape.index(x, y)] != 0.0;
                        let inside = bounds.is_some_and(|(lo, hi)| {
                            x >= lo[0] && x <= hi[0] && y >= lo[1] && y <= hi[1]
                        });
                        assert_eq!(
                            changed, inside,
                            "mismatch at ({x}, {y}) for target={target_shape:?} at={at_px:?}"
                        );
                    }
                }
            }
        }
    }
}
