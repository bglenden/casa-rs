// SPDX-License-Identifier: LGPL-3.0-or-later
//! Tap loops over one `[y][x]` block: spread (adjoint), gather (forward)
//! and the kernel norm.
//!
//! `tap' = (conjugate ? conj(t) : t) · e^{i(k_x g_x + k_y g_y)}`. The norm
//! is `Σ (conjugate ? conj(t) : t)` over the same taps without the pointing
//! ramp, which is how CASA's `AWVisResampler` accumulates it
//! (`faccumulateFromGrid`: `norm += wt` before the phase gradient).
//!
//! Every function takes the location the shared rounding rule produced and
//! trusts that the support lies inside the tile; the debug assertions name
//! that invariant.

use num_complex::{Complex, Complex32, Complex64};

use super::dense::{
    self, DenseGridScalar, PreparedRamp, RampCache, dense_tile, dense_tile_index, fine_fraction,
    oriented,
};
use crate::accumulator::{GridScalar, Tile};
use crate::convolution::TapLayout;
use crate::edge::CellBox;
use crate::geometry::CellLocation;

/// Add `value · tap'` over the support into `grid` through Mueller plane
/// `mueller`.
#[cfg_attr(not(test), allow(dead_code))]
#[allow(clippy::too_many_arguments)]
pub(super) fn spread<T: DenseGridScalar, const COMPENSATED: bool>(
    grid: &mut [Complex<T>],
    correction: &mut [Complex32],
    tile: Tile,
    location: CellLocation,
    taps: &TapLayout<'_>,
    mueller: u8,
    conjugate: bool,
    gradient: [f32; 2],
    origin_shift: u8,
    value: Complex<T>,
) {
    let mut cache = RampCache::default();
    let ramp = cache.prepare(gradient, location, taps, origin_shift);
    spread_prepared::<T, COMPENSATED>(
        grid, correction, tile, location, taps, mueller, conjugate, ramp, value,
    );
}

/// [`spread`] using a caller-prepared pointing ramp.
#[allow(clippy::too_many_arguments)]
pub(super) fn spread_prepared<T: DenseGridScalar, const COMPENSATED: bool>(
    grid: &mut [Complex<T>],
    correction: &mut [Complex32],
    tile: Tile,
    location: CellLocation,
    taps: &TapLayout<'_>,
    mueller: u8,
    conjugate: bool,
    ramp: Option<PreparedRamp<'_>>,
    value: Complex<T>,
) {
    match *taps {
        TapLayout::SeparableReal {
            rows,
            support,
            oversampling: _,
        } => {
            debug_assert_eq!(mueller, 0, "separable kernels have one Mueller plane");
            debug_assert!(ramp.is_none(), "separable kernels carry no phase ramp");
            let support = usize::from(support);
            let rx = &rows[usize::from(location.ox) * support..][..support];
            let ry = &rows[usize::from(location.oy) * support..][..support];
            let (x0, y0) = block_origin(tile, location, [support / 2, support / 2]);
            match support {
                7 => spread_separable::<T, 7, COMPENSATED>(
                    grid,
                    correction,
                    tile.shape[0],
                    x0,
                    y0,
                    rx,
                    ry,
                    value,
                ),
                _ => spread_separable_dyn::<T, COMPENSATED>(
                    grid,
                    correction,
                    tile.shape[0],
                    x0,
                    y0,
                    rx,
                    ry,
                    value,
                ),
            }
        }
        TapLayout::Dense {
            data,
            support,
            oversampling,
            mueller_planes,
            ..
        } => {
            let tile_taps = dense_tile(
                data,
                support,
                oversampling,
                mueller_planes,
                location,
                mueller,
            );
            let [sx, sy] = [usize::from(support[0]), usize::from(support[1])];
            let (x0, y0) = block_origin(tile, location, [sx / 2, sy / 2]);
            let block = dense::DenseBlock {
                nx: tile.shape[0],
                origin: [x0, y0],
                support: [sx, sy],
                taps: tile_taps,
                conjugate,
            };
            dense::spread_dense::<T, COMPENSATED>(grid, correction, &block, ramp, value);
        }
    }
}

/// Spread two uncompensated Taylor-term grids `(grid0, grid1)` over dense taps
/// using one pass over taps and a caller-prepared pointing ramp.
#[allow(clippy::too_many_arguments)]
pub(super) fn spread_pair_prepared<T: DenseGridScalar>(
    grid0: &mut [Complex<T>],
    grid1: &mut [Complex<T>],
    tile: Tile,
    location: CellLocation,
    taps: &TapLayout<'_>,
    mueller: u8,
    conjugate: bool,
    ramp: Option<PreparedRamp<'_>>,
    value0: Complex64,
    scale1: f64,
) {
    let TapLayout::Dense {
        data,
        support,
        oversampling,
        mueller_planes,
        ..
    } = *taps
    else {
        unreachable!("pair spread expects dense taps");
    };
    let tile_taps = dense_tile(
        data,
        support,
        oversampling,
        mueller_planes,
        location,
        mueller,
    );
    let [sx, sy] = [usize::from(support[0]), usize::from(support[1])];
    let (x0, y0) = block_origin(tile, location, [sx / 2, sy / 2]);
    let block = dense::DenseBlock {
        nx: tile.shape[0],
        origin: [x0, y0],
        support: [sx, sy],
        taps: tile_taps,
        conjugate,
    };
    dense::spread_dense_pair::<T>(grid0, grid1, &block, ramp, value0, scale1);
}

/// Inline buffer size for reversed dense tap tiles `(sx * sy <= 256)`.
pub(super) const REV_TAP_INLINE: usize = 256;

/// Reverse dense taps `(ix, iy) -> (sx - 1 - ix, sy - 1 - iy)` into `inline`
/// when `src.len() <= REV_TAP_INLINE`, or into `spill` (allocated once to
/// `max_taps`).
pub(super) fn reverse_taps<'a>(
    src: &[Complex32],
    max_taps: usize,
    inline: &'a mut [Complex32; REV_TAP_INLINE],
    spill: &'a mut Vec<Complex32>,
) -> &'a [Complex32] {
    let n = src.len();
    let dst = if n <= REV_TAP_INLINE {
        &mut inline[..n]
    } else {
        // Keep the initialized prefix so repeated spills use the same slice copy as inline taps.
        if spill.len() < n {
            spill.reserve_exact(max_taps.max(n) - spill.len());
            spill.resize(n, Complex32::default());
        }
        &mut spill[..n]
    };
    for (dst, &tap) in dst.iter_mut().zip(src.iter().rev()) {
        *dst = tap;
    }
    dst
}

/// Spread pre-extracted dense `tile_taps` (`support = [sx, sy]`) into `grid`.
#[allow(clippy::too_many_arguments)]
pub(super) fn spread_dense_taps_prepared<T: DenseGridScalar, const COMPENSATED: bool>(
    grid: &mut [Complex<T>],
    correction: &mut [Complex32],
    tile: Tile,
    location: CellLocation,
    tile_taps: &[Complex32],
    support: [u16; 2],
    conjugate: bool,
    ramp: Option<PreparedRamp<'_>>,
    value: Complex<T>,
) {
    let [sx, sy] = support.map(usize::from);
    let (x0, y0) = block_origin(tile, location, [sx / 2, sy / 2]);
    let block = dense::DenseBlock {
        nx: tile.shape[0],
        origin: [x0, y0],
        support: [sx, sy],
        taps: tile_taps,
        conjugate,
    };
    dense::spread_dense::<T, COMPENSATED>(grid, correction, &block, ramp, value);
}

/// Spread two Taylor-term grids with pre-extracted dense `tile_taps`.
#[allow(clippy::too_many_arguments)]
pub(super) fn spread_dense_taps_pair_prepared<T: DenseGridScalar>(
    grid0: &mut [Complex<T>],
    grid1: &mut [Complex<T>],
    tile: Tile,
    location: CellLocation,
    tile_taps: &[Complex32],
    support: [u16; 2],
    conjugate: bool,
    ramp: Option<PreparedRamp<'_>>,
    value0: Complex64,
    scale1: f64,
) {
    let [sx, sy] = support.map(usize::from);
    let (x0, y0) = block_origin(tile, location, [sx / 2, sy / 2]);
    let block = dense::DenseBlock {
        nx: tile.shape[0],
        origin: [x0, y0],
        support: [sx, sy],
        taps: tile_taps,
        conjugate,
    };
    dense::spread_dense_pair::<T>(grid0, grid1, &block, ramp, value0, scale1);
}

/// Spread three uncompensated Taylor-term grids `(grid0, grid1, grid2)` in one
/// pass over dense taps (`scales = [power1, power2]`).
#[allow(clippy::too_many_arguments)]
pub(super) fn spread_triple_prepared<T: DenseGridScalar>(
    grid0: &mut [Complex<T>],
    grid1: &mut [Complex<T>],
    grid2: &mut [Complex<T>],
    tile: Tile,
    location: CellLocation,
    taps: &TapLayout<'_>,
    mueller: u8,
    conjugate: bool,
    ramp: Option<PreparedRamp<'_>>,
    value0: Complex64,
    scales: [f64; 2],
) {
    let TapLayout::Dense {
        data,
        support,
        oversampling,
        mueller_planes,
        ..
    } = *taps
    else {
        unreachable!("triple spread expects dense taps");
    };
    let tile_taps = dense_tile(
        data,
        support,
        oversampling,
        mueller_planes,
        location,
        mueller,
    );
    spread_dense_taps_triple_prepared::<T>(
        grid0, grid1, grid2, tile, location, tile_taps, support, conjugate, ramp, value0, scales,
    );
}

/// Spread three uncompensated Taylor-term grids with pre-extracted dense taps.
#[allow(clippy::too_many_arguments)]
pub(super) fn spread_dense_taps_triple_prepared<T: DenseGridScalar>(
    grid0: &mut [Complex<T>],
    grid1: &mut [Complex<T>],
    grid2: &mut [Complex<T>],
    tile: Tile,
    location: CellLocation,
    tile_taps: &[Complex32],
    support: [u16; 2],
    conjugate: bool,
    ramp: Option<PreparedRamp<'_>>,
    value0: Complex64,
    scales: [f64; 2],
) {
    let [sx, sy] = support.map(usize::from);
    let (x0, y0) = block_origin(tile, location, [sx / 2, sy / 2]);
    let block = dense::DenseBlock {
        nx: tile.shape[0],
        origin: [x0, y0],
        support: [sx, sy],
        taps: tile_taps,
        conjugate,
    };
    if let (Some(g0), Some(g1), Some(g2)) = (
        T::as_f64_slice_mut(grid0),
        T::as_f64_slice_mut(grid1),
        T::as_f64_slice_mut(grid2),
    ) {
        let dispatched = match (ramp, conjugate) {
            (Some(ramp), false) => super::simd::try_spread_triple_f64::<true, false>(
                g0, g1, g2, &block, ramp, value0, scales,
            ),
            (Some(ramp), true) => super::simd::try_spread_triple_f64::<true, true>(
                g0, g1, g2, &block, ramp, value0, scales,
            ),
            (None, false) => super::simd::try_spread_triple_f64::<false, false>(
                g0,
                g1,
                g2,
                &block,
                PreparedRamp::NONE,
                value0,
                scales,
            ),
            (None, true) => super::simd::try_spread_triple_f64::<false, true>(
                g0,
                g1,
                g2,
                &block,
                PreparedRamp::NONE,
                value0,
                scales,
            ),
        };
        if dispatched {
            return;
        }
    }
    spread_dense_triple_scalar::<T>(grid0, grid1, grid2, &block, ramp, value0, scales);
}

fn spread_dense_triple_scalar<T: GridScalar>(
    grid0: &mut [Complex<T>],
    grid1: &mut [Complex<T>],
    grid2: &mut [Complex<T>],
    block: &dense::DenseBlock<'_>,
    ramp: Option<PreparedRamp<'_>>,
    value0: Complex64,
    [scale1, scale2]: [f64; 2],
) {
    let ([x0, y0], [sx, sy]) = (block.origin, block.support);
    let r = ramp.unwrap_or(PreparedRamp::NONE);
    let mut row_phasor = r.row_start;
    for iy in 0..sy {
        let base = (y0 + iy) * block.nx + x0;
        let row0 = &mut grid0[base..base + sx];
        let row1 = &mut grid1[base..base + sx];
        let row2 = &mut grid2[base..base + sx];
        let taps = &block.taps[iy * sx..iy * sx + sx];
        let mut start = if ramp.is_some() {
            value0 * row_phasor
        } else {
            value0
        };
        for (((c0, c1), c2), seg_taps) in row0
            .chunks_mut(dense::RAMP_SEGMENT)
            .zip(row1.chunks_mut(dense::RAMP_SEGMENT))
            .zip(row2.chunks_mut(dense::RAMP_SEGMENT))
            .zip(taps.chunks(dense::RAMP_SEGMENT))
        {
            for (ix, &tap) in seg_taps.iter().enumerate() {
                let oriented_tap = oriented(tap, block.conjugate);
                let added0 = if ramp.is_some() {
                    start * (oriented_tap * r.factors[ix])
                } else {
                    start * oriented_tap
                };
                let added1 = added0 * scale1;
                let added2 = added0 * scale2;
                c0[ix] = c0[ix] + Complex::new(T::from_f64(added0.re), T::from_f64(added0.im));
                c1[ix] = c1[ix] + Complex::new(T::from_f64(added1.re), T::from_f64(added1.im));
                c2[ix] = c2[ix] + Complex::new(T::from_f64(added2.re), T::from_f64(added2.im));
            }
            if ramp.is_some() {
                start *= r.segment;
            }
        }
        if ramp.is_some() {
            row_phasor *= r.step_y;
        }
    }
}

/// Spread two uncompensated Taylor-term grids over 7×7 separable real taps.
#[allow(clippy::too_many_arguments)]
pub(super) fn spread_separable_pair_prepared<T: DenseGridScalar>(
    grid0: &mut [Complex<T>],
    grid1: &mut [Complex<T>],
    tile: Tile,
    location: CellLocation,
    rows: &[f32],
    value0: Complex64,
    scale1: f64,
) {
    let rx = &rows[usize::from(location.ox) * 7..][..7];
    let ry = &rows[usize::from(location.oy) * 7..][..7];
    let (x0, y0) = block_origin(tile, location, [3, 3]);
    let nx = tile.shape[0];
    if let (Some(g0), Some(g1)) = (T::as_f64_slice_mut(grid0), T::as_f64_slice_mut(grid1))
        && super::simd::try_spread_separable_7_pair_f64(g0, g1, nx, x0, y0, rx, ry, value0, scale1)
    {
        return;
    }
    let v0 = Complex::new(T::from_f64(value0.re), T::from_f64(value0.im));
    let v1 = Complex::new(
        T::from_f64(value0.re * scale1),
        T::from_f64(value0.im * scale1),
    );
    spread_separable::<T, 7, false>(grid0, &mut [], nx, x0, y0, rx, ry, v0);
    spread_separable::<T, 7, false>(grid1, &mut [], nx, x0, y0, rx, ry, v1);
}

/// Spread three purely real Taylor-term grids over 7×7 separable real taps.
#[allow(clippy::too_many_arguments)]
pub(super) fn spread_separable_triple_real_prepared<T: DenseGridScalar>(
    grid0: &mut [Complex<T>],
    grid1: &mut [Complex<T>],
    grid2: &mut [Complex<T>],
    tile: Tile,
    location: CellLocation,
    rows: &[f32],
    value0_re: f64,
    scales: [f64; 2],
) {
    let rx = &rows[usize::from(location.ox) * 7..][..7];
    let ry = &rows[usize::from(location.oy) * 7..][..7];
    let (x0, y0) = block_origin(tile, location, [3, 3]);
    let nx = tile.shape[0];
    if let (Some(g0), Some(g1), Some(g2)) = (
        T::as_f64_slice_mut(grid0),
        T::as_f64_slice_mut(grid1),
        T::as_f64_slice_mut(grid2),
    ) && super::simd::try_spread_separable_7_triple_real_f64(
        g0, g1, g2, nx, x0, y0, rx, ry, value0_re, scales[0], scales[1],
    ) {
        return;
    }
    let v0 = Complex::new(T::from_f64(value0_re), T::zero());
    let v1 = Complex::new(T::from_f64(value0_re * scales[0]), T::zero());
    let v2 = Complex::new(T::from_f64(value0_re * scales[1]), T::zero());
    spread_separable::<T, 7, false>(grid0, &mut [], nx, x0, y0, rx, ry, v0);
    spread_separable::<T, 7, false>(grid1, &mut [], nx, x0, y0, rx, ry, v1);
    spread_separable::<T, 7, false>(grid2, &mut [], nx, x0, y0, rx, ry, v2);
}

/// Gather and combine two Taylor-term planes over 7×7 separable real taps.
#[allow(clippy::too_many_arguments)]
pub(super) fn gather_separable_pair_prepared<T: DenseGridScalar>(
    grid0: &[Complex<T>],
    grid1: &[Complex<T>],
    tile: Tile,
    location: CellLocation,
    rows: &[f32],
    powers: [f64; 2],
) -> Complex64 {
    let rx = &rows[usize::from(location.ox) * 7..][..7];
    let ry = &rows[usize::from(location.oy) * 7..][..7];
    let (x0, y0) = block_origin(tile, location, [3, 3]);
    let nx = tile.shape[0];
    if let (Some(g0), Some(g1)) = (T::as_f64_slice(grid0), T::as_f64_slice(grid1))
        && let Some(sum) =
            super::simd::try_gather_separable_7_pair_f64(g0, g1, nx, x0, y0, rx, ry, powers)
    {
        return sum;
    }
    let s0 = gather_separable::<T, 7>(grid0, nx, x0, y0, rx, ry);
    let s1 = gather_separable::<T, 7>(grid1, nx, x0, y0, rx, ry);
    Complex64::new(s0.re.into_f64(), s0.im.into_f64()) * powers[0]
        + Complex64::new(s1.re.into_f64(), s1.im.into_f64()) * powers[1]
}

/// [`spread_clipped_prepared`] for pre-extracted dense `tile_taps`.
#[allow(clippy::too_many_arguments)]
pub(super) fn spread_clipped_dense_taps_prepared<T: DenseGridScalar, const COMPENSATED: bool>(
    grid: &mut [Complex<T>],
    correction: &mut [Complex32],
    (tile, cells): (Tile, CellBox),
    location: CellLocation,
    tile_taps: &[Complex32],
    support: [u16; 2],
    conjugate: bool,
    ramp: Option<PreparedRamp<'_>>,
    value: Complex<T>,
    scratch: &mut Vec<Complex<T>>,
) {
    let [hx, hy] = support.map(|s| usize::from(s) / 2);
    let block = Tile::full([2 * hx + 1, 2 * hy + 1]);
    scratch.clear();
    scratch.resize(block.cells(), Complex::default());
    let centred = CellLocation {
        x: hx as i64,
        y: hy as i64,
        ..location
    };
    spread_dense_taps_prepared::<T, false>(
        scratch,
        &mut [],
        block,
        centred,
        tile_taps,
        support,
        conjugate,
        ramp,
        value,
    );
    accumulate_clipped::<T, COMPENSATED>(
        grid,
        correction,
        (tile, cells),
        location,
        [hx, hy],
        scratch,
        block.shape[0],
    );
}

/// [`spread`] of a sample of which only the taps on `cells` (grid
/// coordinates) are gridded ([`Reach::Clipped`](crate::Reach::Clipped)):
/// the taps are spread into `scratch`, a block of the support alone, and
/// its cells that fall on both `cells` and `tile` are added to the tile as
/// [`spread`] adds each tap, so they take the values a whole support would
/// give them.
#[allow(clippy::too_many_arguments)]
pub(super) fn spread_clipped_prepared<T: DenseGridScalar, const COMPENSATED: bool>(
    grid: &mut [Complex<T>],
    correction: &mut [Complex32],
    (tile, cells): (Tile, CellBox),
    location: CellLocation,
    taps: &TapLayout<'_>,
    (mueller, conjugate): (u8, bool),
    ramp: Option<PreparedRamp<'_>>,
    value: Complex<T>,
    scratch: &mut Vec<Complex<T>>,
) {
    let [hx, hy] = taps.half_support().map(usize::from);
    let block = Tile::full([2 * hx + 1, 2 * hy + 1]);
    scratch.clear();
    scratch.resize(block.cells(), Complex::default());
    let centred = CellLocation {
        x: hx as i64,
        y: hy as i64,
        ..location
    };
    spread_prepared::<T, false>(
        scratch,
        &mut [],
        block,
        centred,
        taps,
        mueller,
        conjugate,
        ramp,
        value,
    );
    accumulate_clipped::<T, COMPENSATED>(
        grid,
        correction,
        (tile, cells),
        location,
        [hx, hy],
        scratch,
        block.shape[0],
    );
}

fn accumulate_clipped<T: GridScalar, const COMPENSATED: bool>(
    grid: &mut [Complex<T>],
    correction: &mut [Complex32],
    (tile, cells): (Tile, CellBox),
    location: CellLocation,
    [hx, hy]: [usize; 2],
    scratch: &[Complex<T>],
    block_nx: usize,
) {
    // The cells taps may land on, tile-relative.
    let [[x0, x1], [y0, y1]] = [0, 1].map(|axis| {
        let origin = tile.origin[axis] as i64;
        [
            (cells[axis][0] - origin).max(0),
            (cells[axis][1] - origin).min(tile.shape[axis] as i64),
        ]
    });
    let first_x = location.x - hx as i64 - tile.origin[0] as i64;
    let first_y = location.y - hy as i64 - tile.origin[1] as i64;
    for (iy, row) in scratch.chunks_exact(block_nx).enumerate() {
        let y = first_y + iy as i64;
        if !(y0..y1).contains(&y) {
            continue;
        }
        for (ix, added) in row.iter().enumerate() {
            let x = first_x + ix as i64;
            if (x0..x1).contains(&x) {
                let index = y as usize * tile.shape[0] + x as usize;
                crate::compensation::add::<T, COMPENSATED>(
                    &mut grid[index],
                    correction,
                    index,
                    *added,
                );
            }
        }
    }
}

/// `Σ conj(tap') · grid` over the support through Mueller plane `mueller`.
#[cfg_attr(not(test), allow(dead_code))]
pub(super) fn gather<T: DenseGridScalar>(
    grid: &[Complex<T>],
    tile: Tile,
    location: CellLocation,
    taps: &TapLayout<'_>,
    mueller: u8,
    conjugate: bool,
    (gradient, origin_shift): ([f32; 2], u8),
) -> Complex64 {
    let mut cache = RampCache::default();
    let ramp = cache.prepare(gradient, location, taps, origin_shift);
    gather_prepared::<T>(grid, tile, location, taps, mueller, conjugate, ramp)
}

/// [`gather`] using a caller-prepared pointing ramp.
#[allow(clippy::too_many_arguments)]
pub(super) fn gather_prepared<T: DenseGridScalar>(
    grid: &[Complex<T>],
    tile: Tile,
    location: CellLocation,
    taps: &TapLayout<'_>,
    mueller: u8,
    conjugate: bool,
    ramp: Option<PreparedRamp<'_>>,
) -> Complex64 {
    match *taps {
        TapLayout::SeparableReal {
            rows,
            support,
            oversampling: _,
        } => {
            debug_assert_eq!(mueller, 0, "separable kernels have one Mueller plane");
            let support = usize::from(support);
            let rx = &rows[usize::from(location.ox) * support..][..support];
            let ry = &rows[usize::from(location.oy) * support..][..support];
            let (x0, y0) = block_origin(tile, location, [support / 2, support / 2]);
            let sum = match support {
                7 => gather_separable::<T, 7>(grid, tile.shape[0], x0, y0, rx, ry),
                _ => gather_separable_dyn(grid, tile.shape[0], x0, y0, rx, ry),
            };
            Complex64::new(sum.re.into_f64(), sum.im.into_f64())
        }
        TapLayout::Dense {
            data,
            support,
            oversampling,
            mueller_planes,
            ..
        } => {
            let tile_taps = dense_tile(
                data,
                support,
                oversampling,
                mueller_planes,
                location,
                mueller,
            );
            let [sx, sy] = [usize::from(support[0]), usize::from(support[1])];
            let (x0, y0) = block_origin(tile, location, [sx / 2, sy / 2]);
            let block = dense::DenseBlock {
                nx: tile.shape[0],
                origin: [x0, y0],
                support: [sx, sy],
                taps: tile_taps,
                conjugate,
            };
            dense::gather_dense::<T>(grid, &block, ramp)
        }
    }
}

/// Gather and combine two Taylor-term planes `(grid0, grid1)` in one pass
/// over dense taps using a caller-prepared pointing ramp.
#[allow(clippy::too_many_arguments)]
pub(super) fn gather_pair_prepared<T: DenseGridScalar>(
    grid0: &[Complex<T>],
    grid1: &[Complex<T>],
    tile: Tile,
    location: CellLocation,
    taps: &TapLayout<'_>,
    mueller: u8,
    conjugate: bool,
    ramp: Option<PreparedRamp<'_>>,
    powers: [f64; 2],
) -> Complex64 {
    let TapLayout::Dense {
        data,
        support,
        oversampling,
        mueller_planes,
        ..
    } = *taps
    else {
        unreachable!("pair gather expects dense taps");
    };
    let tile_taps = dense_tile(
        data,
        support,
        oversampling,
        mueller_planes,
        location,
        mueller,
    );
    let [sx, sy] = [usize::from(support[0]), usize::from(support[1])];
    let (x0, y0) = block_origin(tile, location, [sx / 2, sy / 2]);
    let block = dense::DenseBlock {
        nx: tile.shape[0],
        origin: [x0, y0],
        support: [sx, sy],
        taps: tile_taps,
        conjugate,
    };
    dense::gather_dense_pair::<T>(grid0, grid1, &block, ramp, powers)
}

/// Gather from pre-extracted dense `tile_taps` (`support = [sx, sy]`).
#[allow(clippy::too_many_arguments)]
pub(super) fn gather_dense_taps_prepared<T: DenseGridScalar>(
    grid: &[Complex<T>],
    tile: Tile,
    location: CellLocation,
    tile_taps: &[Complex32],
    support: [u16; 2],
    conjugate: bool,
    ramp: Option<PreparedRamp<'_>>,
) -> Complex64 {
    let [sx, sy] = support.map(usize::from);
    let (x0, y0) = block_origin(tile, location, [sx / 2, sy / 2]);
    let block = dense::DenseBlock {
        nx: tile.shape[0],
        origin: [x0, y0],
        support: [sx, sy],
        taps: tile_taps,
        conjugate,
    };
    dense::gather_dense::<T>(grid, &block, ramp)
}

/// Gather and combine two Taylor-term planes with pre-extracted dense `tile_taps`.
#[allow(clippy::too_many_arguments)]
pub(super) fn gather_dense_taps_pair_prepared<T: DenseGridScalar>(
    grid0: &[Complex<T>],
    grid1: &[Complex<T>],
    tile: Tile,
    location: CellLocation,
    tile_taps: &[Complex32],
    support: [u16; 2],
    conjugate: bool,
    ramp: Option<PreparedRamp<'_>>,
    powers: [f64; 2],
) -> Complex64 {
    let [sx, sy] = support.map(usize::from);
    let (x0, y0) = block_origin(tile, location, [sx / 2, sy / 2]);
    let block = dense::DenseBlock {
        nx: tile.shape[0],
        origin: [x0, y0],
        support: [sx, sy],
        taps: tile_taps,
        conjugate,
    };
    dense::gather_dense_pair::<T>(grid0, grid1, &block, ramp, powers)
}

/// `Σ (conjugate ? conj(t) : t)` over the support of Mueller plane
/// `mueller` at the sample's fine offset, without the pointing ramp. The
/// adjoint passes its own conjugation (`w > 0`) and `sumwt` accumulates
/// the magnitude; the forward passes the opposite
/// (`accumulateFromGrid.inc` conjugates for `w ≤ 0` and sums the taps it
/// multiplies the grid by) and divides the gather by the result.
pub(crate) fn norm(
    taps: &TapLayout<'_>,
    location: CellLocation,
    mueller: u8,
    conjugate: bool,
) -> Complex64 {
    match *taps {
        TapLayout::SeparableReal {
            rows,
            support,
            oversampling: _,
        } => {
            debug_assert_eq!(mueller, 0, "separable kernels have one Mueller plane");
            let support = usize::from(support);
            let axis_sum = |offset: u16| {
                rows[usize::from(offset) * support..][..support]
                    .iter()
                    .map(|tap| f64::from(*tap))
                    .sum::<f64>()
            };
            Complex64::new(axis_sum(location.ox) * axis_sum(location.oy), 0.0)
        }
        TapLayout::Dense {
            norms,
            oversampling,
            mueller_planes,
            ..
        } => {
            let sum = norms[dense_tile_index(oversampling, mueller_planes, location, mueller)];
            if conjugate { sum.conj() } else { sum }
        }
    }
}

/// Gather and normalize the legacy `dpbwproj` prediction using the same
/// phase on the rounded, rotated fine coordinates for both sums.
pub(super) fn gather_rotated_pointing<T: GridScalar>(
    grid: &[Complex<T>],
    tile: Tile,
    location: CellLocation,
    taps: &TapLayout<'_>,
    mueller: u8,
    conjugate: bool,
    pointing: ([f32; 2], (f64, f64)),
) -> (Complex64, Complex64) {
    let TapLayout::Dense {
        data,
        support,
        oversampling,
        mueller_planes,
        ..
    } = *taps
    else {
        unreachable!("a rotated pointing uses dense taps");
    };
    let (gradient, (sin, cos)) = pointing;
    let [sx, sy] = support.map(usize::from);
    let (x0, y0) = block_origin(tile, location, [sx / 2, sy / 2]);
    let weights = dense_tile(
        data,
        support,
        oversampling,
        mueller_planes,
        location,
        mueller,
    );
    let [fraction_x, fraction_y] = fine_fraction(location, oversampling, 0);
    let sampling = f64::from(oversampling);
    let [gx, gy] = gradient.map(|gradient| -f64::from(gradient) / sampling);
    let mut sum = Complex64::default();
    let mut norm = Complex64::default();
    for (iy, weights) in weights.chunks_exact(sx).enumerate() {
        let y = (iy as f64 - (sy / 2) as f64 + fraction_y) * sampling;
        let row = &grid[(y0 + iy) * tile.shape[0] + x0..][..sx];
        for (ix, (&cell, &tap)) in row.iter().zip(weights).enumerate() {
            let x = (ix as f64 - (sx / 2) as f64 + fraction_x) * sampling;
            // Fortran's reindex adds one before the phase coordinates are
            // measured from the convolution origin.
            let fx = (cos * x + sin * y).round() + 1.;
            let fy = (-sin * x + cos * y).round() + 1.;
            let angle = (gx * fx + gy * fy) as f32;
            let (sin, cos) = f64::from(angle).sin_cos();
            let phase = Complex64::new(f64::from(cos as f32), f64::from(sin as f32));
            let weight = oriented(tap, conjugate).conj() * phase;
            sum += weight * Complex64::new(cell.re.into_f64(), cell.im.into_f64());
            norm += weight;
        }
    }
    (sum, norm)
}

/// [`norm`] over the taps landing on `cells` alone (grid coordinates): the
/// kernel sum `WProjectFT`'s sectioned gridder weighs a support it clips
/// by ([`GridEdge::Sectioned`](crate::GridEdge::Sectioned)).
pub(crate) fn clipped_norm(
    taps: &TapLayout<'_>,
    location: CellLocation,
    cells: CellBox,
    mueller: u8,
    conjugate: bool,
) -> Complex64 {
    let [hx, hy] = taps.half_support().map(i64::from);
    let first = [location.x - hx, location.y - hy];
    let kept = |axis: usize, index: usize| {
        (cells[axis][0]..cells[axis][1]).contains(&(first[axis] + index as i64))
    };
    match *taps {
        TapLayout::SeparableReal {
            rows,
            support,
            oversampling: _,
        } => {
            debug_assert_eq!(mueller, 0, "separable kernels have one Mueller plane");
            let support = usize::from(support);
            let axis_sum = |axis: usize, offset: u16| {
                rows[usize::from(offset) * support..][..support]
                    .iter()
                    .enumerate()
                    .filter(|(index, _)| kept(axis, *index))
                    .map(|(_, tap)| f64::from(*tap))
                    .sum::<f64>()
            };
            Complex64::new(axis_sum(0, location.ox) * axis_sum(1, location.oy), 0.0)
        }
        TapLayout::Dense {
            data,
            support,
            oversampling,
            mueller_planes,
            ..
        } => {
            let tile = dense_tile(
                data,
                support,
                oversampling,
                mueller_planes,
                location,
                mueller,
            );
            let [sx, sy] = support.map(usize::from);
            let mut sum = Complex64::default();
            for (iy, row) in tile.chunks_exact(sx).enumerate().take(sy) {
                if !kept(1, iy) {
                    continue;
                }
                for (ix, tap) in row.iter().enumerate() {
                    if kept(0, ix) {
                        sum += oriented(*tap, conjugate);
                    }
                }
            }
            sum
        }
    }
}

/// Block-local `(x0, y0)` of the first tap.
pub(super) fn block_origin(tile: Tile, location: CellLocation, half: [usize; 2]) -> (usize, usize) {
    let x0 = location.x - half[0] as i64 - tile.origin[0] as i64;
    let y0 = location.y - half[1] as i64 - tile.origin[1] as i64;
    debug_assert!(
        x0 >= 0
            && y0 >= 0
            && x0 as usize + 2 * half[0] < tile.shape[0]
            && y0 as usize + 2 * half[1] < tile.shape[1],
        "sample support lies outside the accumulator tile"
    );
    (x0 as usize, y0 as usize)
}

#[allow(clippy::too_many_arguments)]
fn spread_separable<T: DenseGridScalar, const S: usize, const COMPENSATED: bool>(
    grid: &mut [Complex<T>],
    correction: &mut [Complex32],
    nx: usize,
    x0: usize,
    y0: usize,
    rx: &[f32],
    ry: &[f32],
    value: Complex<T>,
) {
    if !COMPENSATED
        && S == 7
        && let Some(grid_f64) = T::as_f64_slice_mut(grid)
        && super::simd::try_spread_separable_7_f64(
            grid_f64,
            nx,
            x0,
            y0,
            rx,
            ry,
            Complex64::new(value.re.into_f64(), value.im.into_f64()),
        )
    {
        return;
    }
    let mut taps_x = [T::zero(); S];
    for (target, tap) in taps_x.iter_mut().zip(rx) {
        *target = T::from_f32(*tap);
    }
    for (iy, wy) in ry.iter().enumerate() {
        let scaled = value * T::from_f32(*wy);
        let row: &mut [Complex<T>; S] = (&mut grid[(y0 + iy) * nx + x0..][..S])
            .try_into()
            .expect("row has S cells");
        for (ix, (cell, tap)) in row.iter_mut().zip(&taps_x).enumerate() {
            crate::compensation::add::<T, COMPENSATED>(
                cell,
                correction,
                (y0 + iy) * nx + x0 + ix,
                scaled * *tap,
            );
        }
    }
}

/// `Σ_y ry[y] · Σ_x rx[x] · grid[y][x]` over an `S × S` support, each row
/// summed in `x` order and the rows in `y` order, as
/// [`gather_separable_dyn`] sums them.
fn gather_separable<T: DenseGridScalar, const S: usize>(
    grid: &[Complex<T>],
    nx: usize,
    x0: usize,
    y0: usize,
    rx: &[f32],
    ry: &[f32],
) -> Complex<T> {
    if S == 7
        && let Some(grid_f64) = T::as_f64_slice(grid)
        && let Some(sum) = super::simd::try_gather_separable_7_f64(grid_f64, nx, x0, y0, rx, ry)
    {
        return Complex::new(T::from_f64(sum.re), T::from_f64(sum.im));
    }
    let mut taps_x = [T::zero(); S];
    for (target, tap) in taps_x.iter_mut().zip(rx) {
        *target = T::from_f32(*tap);
    }
    let mut sum = Complex::<T>::default();
    for (iy, wy) in ry.iter().enumerate() {
        let row: &[Complex<T>; S] = (&grid[(y0 + iy) * nx + x0..][..S])
            .try_into()
            .expect("row has S cells");
        let mut row_sum = Complex::<T>::default();
        for (cell, tap) in row.iter().zip(&taps_x) {
            row_sum = row_sum + *cell * *tap;
        }
        sum = sum + row_sum * T::from_f32(*wy);
    }
    sum
}

fn gather_separable_dyn<T: GridScalar>(
    grid: &[Complex<T>],
    nx: usize,
    x0: usize,
    y0: usize,
    rx: &[f32],
    ry: &[f32],
) -> Complex<T> {
    let support = rx.len();
    let mut sum = Complex::<T>::default();
    for (iy, wy) in ry.iter().enumerate() {
        let row = &grid[(y0 + iy) * nx + x0..][..support];
        let mut row_sum = Complex::<T>::default();
        for (cell, wx) in row.iter().zip(rx) {
            row_sum = row_sum + *cell * T::from_f32(*wx);
        }
        sum = sum + row_sum * T::from_f32(*wy);
    }
    sum
}

#[allow(clippy::too_many_arguments)]
fn spread_separable_dyn<T: GridScalar, const COMPENSATED: bool>(
    grid: &mut [Complex<T>],
    correction: &mut [Complex32],
    nx: usize,
    x0: usize,
    y0: usize,
    rx: &[f32],
    ry: &[f32],
    value: Complex<T>,
) {
    let support = rx.len();
    for (iy, wy) in ry.iter().enumerate() {
        let scaled = value * T::from_f32(*wy);
        let row = &mut grid[(y0 + iy) * nx + x0..][..support];
        for (ix, (cell, tap)) in row.iter_mut().zip(rx).enumerate() {
            crate::compensation::add::<T, COMPENSATED>(
                cell,
                correction,
                (y0 + iy) * nx + x0 + ix,
                scaled * T::from_f32(*tap),
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::convolution::DenseCell;

    /// A deterministic pseudo-random value in `[-1, 1)` for index `i`.
    fn noise(i: usize) -> f64 {
        let mixed = (i as u64 ^ 0x9e37_79b9_7f4a_7c15).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        (mixed >> 11) as f64 / (1_u64 << 52) as f64 - 1.0
    }

    /// The seven-tap separable gather sums in the general gather's order,
    /// so it equals it bit for bit, in both precisions and at every offset
    /// of a block row.
    fn seven_taps_gather_as_the_general_gather<T: DenseGridScalar>() {
        let nx = 13;
        let grid = (0..nx * nx)
            .map(|i| Complex::new(T::from_f64(noise(2 * i)), T::from_f64(noise(2 * i + 1))))
            .collect::<Vec<_>>();
        let taps = (0..14).map(|i| noise(1000 + i) as f32).collect::<Vec<_>>();
        let (rx, ry) = taps.split_at(7);
        for (x0, y0) in [(0, 0), (3, 5), (6, 6)] {
            let seven = gather_separable::<T, 7>(&grid, nx, x0, y0, rx, ry);
            let general = gather_separable_dyn(&grid, nx, x0, y0, rx, ry);
            let seven_c = Complex64::new(seven.re.into_f64(), seven.im.into_f64());
            let gen_c = Complex64::new(general.re.into_f64(), general.im.into_f64());
            let ok = if T::PRECISION == crate::GridPrecision::F64 {
                (seven_c - gen_c).norm() <= 1e-14 * gen_c.norm().max(1.0)
            } else {
                (seven_c.re.to_bits(), seven_c.im.to_bits())
                    == (gen_c.re.to_bits(), gen_c.im.to_bits())
            };
            assert!(ok, "offset ({x0}, {y0}): {seven_c} vs {gen_c}");
        }
    }

    #[test]
    fn the_seven_tap_gather_equals_the_general_gather() {
        seven_taps_gather_as_the_general_gather::<f32>();
        seven_taps_gather_as_the_general_gather::<f64>();
    }

    /// One case of [`the_tabulated_pointing_ramp_equals_the_ramp_at_each_tap`]:
    /// a dense kernel of `support` taps spread and gathered through
    /// [`spread`] and [`gather`] at fine offsets `offsets`, against the ramp
    /// evaluated at each tap, the conjugation applied by sign rather than
    /// through [`oriented`]. A zero gradient must be the unramped arithmetic
    /// exactly; otherwise each spread cell is within `spread_tolerance`
    /// and the gather within 1e-12 per tap.
    fn ramp_case<T: DenseGridScalar>(
        (support, gradient, offsets, conjugate): ([usize; 2], [f32; 2], [u16; 2], bool),
        spread_tolerance: f64,
        origin_shift: u8,
    ) {
        let oversampling = 4_u16;
        let [sx, sy] = support;
        let tiles = (usize::from(oversampling) + 1).pow(2);
        let data = (0..tiles * sx * sy)
            .map(|i| Complex32::new(noise(3 * i) as f32, noise(3 * i + 1) as f32))
            .collect::<Vec<_>>();
        let dense = DenseCell::new(
            data.clone().into_boxed_slice(),
            support.map(|s| u16::try_from(s).expect("support fits u16")),
            oversampling,
            1,
        );
        let taps = dense.layout();
        let tile = Tile {
            origin: [0, 0],
            shape: [sx + 4, sy + 6],
        };
        let location = CellLocation {
            x: (sx / 2 + 1) as i64,
            y: (sy / 2 + 2) as i64,
            ox: offsets[0],
            oy: offsets[1],
        };
        let cell = |ix: usize, iy: usize| (2 + iy) * tile.shape[0] + 1 + ix;
        // The offset's tile, x fastest, and its fractions (o − s/2)/s.
        let first = (usize::from(offsets[1]) * (usize::from(oversampling) + 1)
            + usize::from(offsets[0]))
            * sx
            * sy;
        let [fx, fy] = offsets.map(|o| {
            (f64::from(o) - f64::from(oversampling) / 2.0 - f64::from(origin_shift))
                / f64::from(oversampling)
        });
        let direct = |ix: usize, iy: usize| {
            let stored = data[first + iy * sx + ix];
            let sign = if conjugate { -1.0 } else { 1.0 };
            let tap = Complex64::new(f64::from(stored.re), sign * f64::from(stored.im));
            let kx = ix as f64 - (sx / 2) as f64 + fx;
            let ky = iy as f64 - (sy / 2) as f64 + fy;
            let phase = kx * f64::from(gradient[0]) + ky * f64::from(gradient[1]);
            if gradient == [0.0, 0.0] {
                tap
            } else {
                tap * Complex64::from_polar(1.0, phase)
            }
        };
        let label = format!("{support:?} {gradient:?} {offsets:?} {conjugate}");

        let value = Complex::new(T::from_f64(0.6), T::from_f64(-1.3));
        let mut spread_grid = vec![Complex::<T>::default(); tile.shape[0] * tile.shape[1]];
        spread::<T, false>(
            &mut spread_grid,
            &mut [],
            tile,
            location,
            &taps,
            0,
            conjugate,
            gradient,
            origin_shift,
            value,
        );
        for (ix, iy) in (0..sy).flat_map(|iy| (0..sx).map(move |ix| (ix, iy))) {
            let got = spread_grid[cell(ix, iy)];
            let tap = direct(ix, iy);
            if gradient == [0.0, 0.0] {
                let unramped = value * Complex::new(T::from_f64(tap.re), T::from_f64(tap.im));
                let got64 = Complex64::new(got.re.into_f64(), got.im.into_f64());
                let exp64 = Complex64::new(unramped.re.into_f64(), unramped.im.into_f64());
                let ok = if T::PRECISION == crate::GridPrecision::F64 {
                    (got64 - exp64).norm() <= 1e-14 * exp64.norm().max(1.0)
                } else {
                    got == unramped
                };
                assert!(ok, "{label}: spread tap ({ix}, {iy}) changed");
            } else {
                let value = Complex64::new(value.re.into_f64(), value.im.into_f64());
                let got = Complex64::new(got.re.into_f64(), got.im.into_f64());
                let error = (got - value * tap).norm();
                assert!(
                    error <= spread_tolerance,
                    "{label}: spread tap ({ix}, {iy}) off by {error}"
                );
            }
        }

        let grid = (0..tile.shape[0] * tile.shape[1])
            .map(|i| Complex::new(T::from_f64(noise(7 * i)), T::from_f64(noise(7 * i + 1))))
            .collect::<Vec<_>>();
        let expected = (0..sy)
            .flat_map(|iy| (0..sx).map(move |ix| (ix, iy)))
            .map(|(ix, iy)| {
                let cell = grid[cell(ix, iy)];
                direct(ix, iy).conj() * Complex64::new(cell.re.into_f64(), cell.im.into_f64())
            })
            .fold(Complex64::default(), |sum, term| sum + term);
        let got = gather::<T>(
            &grid,
            tile,
            location,
            &taps,
            0,
            conjugate,
            (gradient, origin_shift),
        );
        if gradient == [0.0, 0.0] {
            let ok = if T::PRECISION == crate::GridPrecision::F64 {
                (got - expected).norm() <= 1e-14 * expected.norm().max(1.0)
            } else {
                got == expected
            };
            assert!(ok, "{label}: gather changed");
        } else {
            let error = (got - expected).norm();
            assert!(
                error <= 1e-12 * (sx * sy) as f64,
                "{label}: gather off by {error}"
            );
        }
    }

    /// The tabulated pointing ramp spreads and gathers what the ramp
    /// evaluated at each tap does, through [`spread`] and [`gather`] (#732,
    /// #449): odd supports of unequal sides up to 129 × 65, rows of one
    /// segment, one tap past it, and several segments
    /// ([`RAMP_SEGMENT`]), gradients beyond π per cell and zero on one
    /// axis, fine fractions either side of the cell, both conjugations and
    /// both grid precisions. A zero gradient takes the unramped loop, bit
    /// for bit.
    #[test]
    fn the_tabulated_pointing_ramp_equals_the_ramp_at_each_tap() {
        let cases = [
            ([7, 7], [0.37_f32, -0.21], [1_u16, 3], false),
            ([5, 11], [2.9, 4.6], [0, 4], true),
            ([31, 23], [-3.7, 0.05], [4, 1], false),
            ([33, 3], [1.7, -0.4], [3, 2], true),
            ([65, 9], [-2.6, 3.3], [0, 1], false),
            ([129, 65], [0.9, -2.2], [2, 2], true),
            ([9, 5], [0.0, 1.3], [3, 0], true),
            ([9, 5], [0.0, 0.0], [3, 0], true),
            ([9, 5], [0.0, 0.0], [1, 4], false),
        ];
        for case in cases {
            ramp_case::<f64>(case, 1e-12, 0);
            ramp_case::<f32>(case, 1e-6, 0);
        }
        let sample_taps = DenseCell::new(
            vec![Complex32::new(1.0, 0.0); 49 * 25].into_boxed_slice(),
            [7, 7],
            4,
            1,
        );
        let mut cache = RampCache::default();
        let loc = CellLocation {
            x: 0,
            y: 0,
            ox: 1,
            oy: 1,
        };
        assert!(
            cache
                .prepare([0.0, 0.0], loc, &sample_taps.layout(), 0)
                .is_none()
        );
        assert!(
            cache
                .prepare([-0.0, 0.0], loc, &sample_taps.layout(), 0)
                .is_none()
        );
    }

    /// Odd CASA AW phase arrays are read one fine pixel before their
    /// construction origin, in both spreading and prediction (#1070).
    #[test]
    fn odd_aw_phase_origin_is_used_by_spread_and_gather() {
        let case = ([7, 5], [0.37_f32, -0.21], [1_u16, 3], true);
        ramp_case::<f64>(case, 1e-12, 1);
        ramp_case::<f32>(case, 1e-6, 1);
    }

    /// A dense cell's norm read from its tiles' sums (#449) is the sum of
    /// the sample's tile in `f64` and tap order, conjugated or not, bit
    /// for bit: at every fine offset of two Mueller planes of an unequal
    /// support, the tile found from the layout's index rule.
    #[test]
    fn a_stored_dense_norm_is_the_sum_of_its_tile() {
        let (oversampling, mueller_planes, support) = (4_u16, 2_u8, [3_u16, 5]);
        let taps = usize::from(support[0]) * usize::from(support[1]);
        let rows = CellLocation::fine_rows(oversampling);
        let data = (0..rows * rows * usize::from(mueller_planes) * taps)
            .map(|i| Complex32::new(noise(5 * i) as f32, noise(5 * i + 2) as f32))
            .collect::<Vec<_>>();
        let dense = DenseCell::new(
            data.clone().into_boxed_slice(),
            support,
            oversampling,
            mueller_planes,
        );
        let layout = dense.layout();
        for (oy, ox) in (0..rows).flat_map(|oy| (0..rows).map(move |ox| (oy, ox))) {
            let location = CellLocation {
                x: 0,
                y: 0,
                ox: ox as u16,
                oy: oy as u16,
            };
            for mueller in 0..mueller_planes {
                let first =
                    ((oy * rows + ox) * usize::from(mueller_planes) + usize::from(mueller)) * taps;
                let summed = data[first..][..taps]
                    .iter()
                    .map(|tap| Complex64::new(f64::from(tap.re), f64::from(tap.im)))
                    .sum::<Complex64>();
                for conjugate in [false, true] {
                    let expected = if conjugate { summed.conj() } else { summed };
                    let stored = norm(&layout, location, mueller, conjugate);
                    assert_eq!(
                        (stored.re.to_bits(), stored.im.to_bits()),
                        (expected.re.to_bits(), expected.im.to_bits()),
                        "offset ({ox}, {oy}), plane {mueller}, conjugate {conjugate}"
                    );
                }
            }
        }
    }

    #[test]
    fn reflected_dense_spread_and_gather_match_conjugated_full_plane() {
        let oversampling = 4_u16;
        let support = [7_u16, 9];
        let [sx, sy] = support.map(usize::from);
        let [hx, hy] = [sx / 2, sy / 2];
        let rows = CellLocation::fine_rows(oversampling);
        let taps_per_tile = sx * sy;
        let data = (0..rows * rows * taps_per_tile)
            .map(|i| Complex32::new(noise(3 * i) as f32, noise(3 * i + 1) as f32))
            .collect::<Vec<_>>();
        let dense = DenseCell::new(data.into_boxed_slice(), support, oversampling, 1);
        let taps = dense.layout();
        let grid_shape = [32_usize, 32];
        let [nx, ny] = grid_shape;
        let full_tile = Tile::full(grid_shape);
        let half_tile = Tile::half_plane(grid_shape, hx);
        let location = CellLocation {
            x: 11,
            y: 13,
            ox: 1,
            oy: 3,
        };
        let reflected_loc = CellLocation {
            x: nx as i64 - location.x,
            y: ny as i64 - location.y,
            ..location
        };
        let TapLayout::Dense { data, .. } = taps else {
            unreachable!();
        };
        let raw_taps = dense_tile(data, support, oversampling, 1, location, 0);
        let mut inline = [Complex32::default(); REV_TAP_INLINE];
        let mut spill = Vec::new();
        let rev = reverse_taps(raw_taps, taps_per_tile, &mut inline, &mut spill);

        let mut full_cache = RampCache::default();
        let mut ref_cache = RampCache::default();
        let gradient = [0.37_f32, -0.21];
        for origin_shift in [0_u8, 1] {
            for conjugate in [false, true] {
                let ramp = full_cache.prepare(gradient, location, &taps, origin_shift);
                let ref_ramp = ref_cache.prepare_reflected(gradient, location, &taps, origin_shift);
                let value = Complex64::new(0.6, -1.3);
                let mut full_grid = vec![Complex64::default(); full_tile.cells()];
                let mut half_grid = vec![Complex64::default(); half_tile.cells()];
                spread_prepared::<f64, false>(
                    &mut full_grid,
                    &mut [],
                    full_tile,
                    location,
                    &taps,
                    0,
                    conjugate,
                    ramp,
                    value,
                );
                spread_dense_taps_prepared::<f64, false>(
                    &mut half_grid,
                    &mut [],
                    half_tile,
                    reflected_loc,
                    rev,
                    support,
                    !conjugate,
                    ref_ramp,
                    value.conj(),
                );
                for gy in (location.y as usize - hy)..=(location.y as usize + hy) {
                    for gx in (location.x as usize - hx)..=(location.x as usize + hx) {
                        let full_v = full_grid[gy * nx + gx];
                        let rx = (nx - gx) - half_tile.origin[0];
                        let ry = (ny - gy) - half_tile.origin[1];
                        let half_v = half_grid[ry * half_tile.shape[0] + rx];
                        assert!(
                            (half_v - full_v.conj()).norm() < 1e-12,
                            "spread mismatch at ({gx}, {gy}), shift={origin_shift}, conj={conjugate}"
                        );
                    }
                }

                let mut full_model = vec![Complex64::default(); full_tile.cells()];
                let mut half_model = vec![Complex64::default(); half_tile.cells()];
                for (i, v) in full_model.iter_mut().enumerate() {
                    *v = Complex64::new(noise(11 * i), noise(11 * i + 1));
                }
                for gy in 0..ny {
                    for gx in 0..nx {
                        let rx = nx - gx;
                        let ry = ny - gy;
                        if rx >= half_tile.origin[0] && rx <= nx {
                            half_model[ry * half_tile.shape[0] + (rx - half_tile.origin[0])] =
                                full_model[gy * nx + gx].conj();
                        }
                    }
                }
                let expected = gather_prepared::<f64>(
                    &full_model,
                    full_tile,
                    location,
                    &taps,
                    0,
                    conjugate,
                    ramp,
                );
                let got = gather_dense_taps_prepared::<f64>(
                    &half_model,
                    half_tile,
                    reflected_loc,
                    rev,
                    support,
                    !conjugate,
                    ref_ramp,
                )
                .conj();
                assert!(
                    (got - expected).norm() < 1e-12,
                    "gather mismatch shift={origin_shift}, conj={conjugate}: got={got}, expected={expected}"
                );
            }
        }
    }
}

#[cfg(test)]
#[path = "correction_laws.rs"]
mod correction_laws;
