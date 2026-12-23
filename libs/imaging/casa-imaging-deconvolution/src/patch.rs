// SPDX-License-Identifier: LGPL-3.0-or-later
//! Shifted subtraction of a PSF or scale patch from a residual plane.

use crate::Error;
use crate::extrema::{
    BAND_TILES, TILE_SIDE, TileAccumulator, TileExtremaF64, TileSummary, flush_band,
    scan_band_cols_masked, scan_band_cols_unmasked, scan_col_minmax_masked,
    scan_col_minmax_unmasked,
};
use crate::plane::{PlaneShape, Support, subtract_window_bounds};

/// Minimum window area before engaging rayon workers in the active pool.
pub(crate) const PARALLEL_AREA_THRESHOLD: usize = 16_384;

fn current_pool_lanes() -> usize {
    if rayon::current_thread_index().is_some() {
        rayon::current_num_threads()
    } else {
        1
    }
}

/// Subtract `scale × source`, shifted so that `centre` of the source lands
/// on `at` of the target, over CASA's update box: offsets `−h ..= h − 1`
/// from `at` on each axis, clipped to both planes.
///
/// This is the box of `hclean` (`x1 = px − nx/2`, `x2 = px + nx/2 − 1`), of
/// `MatrixCleaner::clean` (a full-image box) and of the multi-term cleaner's
/// PSF patch (`buildImagePatches`). Their image and patch boxes stay
/// aligned because the source centre sits `h` from its low edge.
#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub(crate) fn subtract_window(
    target: &mut [f64],
    target_shape: PlaneShape,
    source: &[f64],
    source_shape: PlaneShape,
    centre: [usize; 2],
    at: [usize; 2],
    half: [usize; 2],
    scale: f64,
) -> Result<(), Error> {
    subtract_window_parallel(
        target,
        target_shape,
        source,
        source_shape,
        centre,
        at,
        half,
        scale,
        1,
    )
}

/// Parallel version of [`subtract_window`] across disjoint column strips of
/// `target` inside the current rayon pool when `lanes > 1` and the updated
/// box covers at least [`PARALLEL_AREA_THRESHOLD`] elements.
#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub(crate) fn subtract_window_parallel(
    target: &mut [f64],
    target_shape: PlaneShape,
    source: &[f64],
    source_shape: PlaneShape,
    centre: [usize; 2],
    at: [usize; 2],
    half: [usize; 2],
    scale: f64,
    lanes: usize,
) -> Result<(), Error> {
    subtract_multi_window_extrema(
        target,
        target_shape,
        &[(source, scale)],
        source_shape,
        centre,
        at,
        half,
        None,
        lanes,
    )
    .map(|_| ())
}

#[inline]
pub(crate) fn subtract_segment_only(row: &mut [f64], sources: &[(&[f64], f64)], src_offset: usize) {
    let len = row.len();
    match *sources {
        [(k0, s0)] => {
            let k0 = &k0[src_offset..src_offset + len];
            #[cfg(target_arch = "aarch64")]
            {
                crate::neon::sub1_f64(row, k0, s0);
                return;
            }
            #[cfg(target_arch = "x86_64")]
            if crate::avx2::has_avx2_fma() {
                // SAFETY: AVX2+FMA verified immediately above.
                unsafe { crate::avx2::sub1_f64(row, k0, s0) };
                return;
            }
            #[allow(unreachable_code)]
            for (dst, &a) in row.iter_mut().zip(k0) {
                *dst -= s0 * a;
            }
        }
        [(k0, s0), (k1, s1)] => {
            let k0 = &k0[src_offset..src_offset + len];
            let k1 = &k1[src_offset..src_offset + len];
            #[cfg(target_arch = "aarch64")]
            {
                crate::neon::sub2_f64(row, k0, s0, k1, s1);
                return;
            }
            #[cfg(target_arch = "x86_64")]
            if crate::avx2::has_avx2_fma() {
                // SAFETY: AVX2+FMA verified immediately above.
                unsafe { crate::avx2::sub2_f64(row, k0, s0, k1, s1) };
                return;
            }
            #[allow(unreachable_code)]
            for ((dst, &a), &b) in row.iter_mut().zip(k0).zip(k1) {
                *dst = *dst - s0 * a - s1 * b;
            }
        }
        [(k0, s0), (k1, s1), (k2, s2)] => {
            let k0 = &k0[src_offset..src_offset + len];
            let k1 = &k1[src_offset..src_offset + len];
            let k2 = &k2[src_offset..src_offset + len];
            #[cfg(target_arch = "aarch64")]
            {
                crate::neon::sub3_f64(row, k0, s0, k1, s1, k2, s2);
                return;
            }
            #[cfg(target_arch = "x86_64")]
            if crate::avx2::has_avx2_fma() {
                // SAFETY: AVX2+FMA verified immediately above.
                unsafe { crate::avx2::sub3_f64(row, k0, s0, k1, s1, k2, s2) };
                return;
            }
            #[allow(unreachable_code)]
            for (((dst, &a), &b), &c) in row.iter_mut().zip(k0).zip(k1).zip(k2) {
                *dst = *dst - s0 * a - s1 * b - s2 * c;
            }
        }
        _ => {
            for (i, dst) in row.iter_mut().enumerate() {
                let mut value = *dst;
                for &(k, s) in sources {
                    value -= s * k[src_offset + i];
                }
                *dst = value;
            }
        }
    }
}

#[inline]
fn subtract_segment_minmax_unmasked(
    row: &mut [f64],
    sources: &[(&[f64], f64)],
    src_offset: usize,
    col_max: &mut f64,
    col_min: &mut f64,
) {
    let len = row.len();
    match *sources {
        [(k0, s0)] => {
            let k0 = &k0[src_offset..src_offset + len];
            #[cfg(target_arch = "aarch64")]
            {
                crate::neon::sub1_minmax_unmasked_f64(row, k0, s0, col_max, col_min);
                return;
            }
            #[cfg(target_arch = "x86_64")]
            if crate::avx2::has_avx2_fma() {
                // SAFETY: AVX2+FMA verified immediately above.
                unsafe { crate::avx2::sub1_minmax_unmasked_f64(row, k0, s0, col_max, col_min) };
                return;
            }
            #[allow(unreachable_code)]
            {
                let (mut mx, mut mn) = (*col_max, *col_min);
                for (dst, &a) in row.iter_mut().zip(k0) {
                    let value = *dst - s0 * a;
                    *dst = value;
                    if value > mx {
                        mx = value;
                    }
                    if value < mn {
                        mn = value;
                    }
                }
                (*col_max, *col_min) = (mx, mn);
            }
        }
        [(k0, s0), (k1, s1)] => {
            let k0 = &k0[src_offset..src_offset + len];
            let k1 = &k1[src_offset..src_offset + len];
            #[cfg(target_arch = "aarch64")]
            {
                crate::neon::sub2_minmax_unmasked_f64(row, k0, s0, k1, s1, col_max, col_min);
                return;
            }
            #[cfg(target_arch = "x86_64")]
            if crate::avx2::has_avx2_fma() {
                // SAFETY: AVX2+FMA verified immediately above.
                unsafe {
                    crate::avx2::sub2_minmax_unmasked_f64(row, k0, s0, k1, s1, col_max, col_min);
                }
                return;
            }
            #[allow(unreachable_code)]
            {
                let (mut mx, mut mn) = (*col_max, *col_min);
                for ((dst, &a), &b) in row.iter_mut().zip(k0).zip(k1) {
                    let value = *dst - s0 * a - s1 * b;
                    *dst = value;
                    if value > mx {
                        mx = value;
                    }
                    if value < mn {
                        mn = value;
                    }
                }
                (*col_max, *col_min) = (mx, mn);
            }
        }
        [(k0, s0), (k1, s1), (k2, s2)] => {
            let k0 = &k0[src_offset..src_offset + len];
            let k1 = &k1[src_offset..src_offset + len];
            let k2 = &k2[src_offset..src_offset + len];
            #[cfg(target_arch = "aarch64")]
            {
                crate::neon::sub3_minmax_unmasked_f64(
                    row, k0, s0, k1, s1, k2, s2, col_max, col_min,
                );
                return;
            }
            #[cfg(target_arch = "x86_64")]
            if crate::avx2::has_avx2_fma() {
                // SAFETY: AVX2+FMA verified immediately above.
                unsafe {
                    crate::avx2::sub3_minmax_unmasked_f64(
                        row, k0, s0, k1, s1, k2, s2, col_max, col_min,
                    );
                }
                return;
            }
            #[allow(unreachable_code)]
            {
                let (mut mx, mut mn) = (*col_max, *col_min);
                for (((dst, &a), &b), &c) in row.iter_mut().zip(k0).zip(k1).zip(k2) {
                    let value = *dst - s0 * a - s1 * b - s2 * c;
                    *dst = value;
                    if value > mx {
                        mx = value;
                    }
                    if value < mn {
                        mn = value;
                    }
                }
                (*col_max, *col_min) = (mx, mn);
            }
        }
        _ => {
            let (mut mx, mut mn) = (*col_max, *col_min);
            for (i, dst) in row.iter_mut().enumerate() {
                let mut value = *dst;
                for &(k, s) in sources {
                    value -= s * k[src_offset + i];
                }
                *dst = value;
                if value > mx {
                    mx = value;
                }
                if value < mn {
                    mn = value;
                }
            }
            (*col_max, *col_min) = (mx, mn);
        }
    }
}

#[inline]
fn subtract_segment_minmax_masked(
    row: &mut [f64],
    row_sup: &[bool],
    sources: &[(&[f64], f64)],
    src_offset: usize,
    col_max: &mut f64,
    col_min: &mut f64,
) {
    let len = row.len();
    match *sources {
        [(k0, s0)] => {
            let k0 = &k0[src_offset..src_offset + len];
            #[cfg(target_arch = "aarch64")]
            {
                crate::neon::sub1_minmax_masked_f64(row, row_sup, k0, s0, col_max, col_min);
                return;
            }
            #[cfg(target_arch = "x86_64")]
            if crate::avx2::has_avx2_fma() {
                // SAFETY: AVX2+FMA verified immediately above.
                unsafe {
                    crate::avx2::sub1_minmax_masked_f64(row, row_sup, k0, s0, col_max, col_min);
                }
                return;
            }
            #[allow(unreachable_code)]
            {
                let (mut mx, mut mn) = (*col_max, *col_min);
                for ((dst, &supported), &a) in row.iter_mut().zip(row_sup).zip(k0) {
                    let value = *dst - s0 * a;
                    *dst = value;
                    let max_cand = if supported { value } else { f64::NEG_INFINITY };
                    let min_cand = if supported { value } else { f64::INFINITY };
                    if max_cand > mx {
                        mx = max_cand;
                    }
                    if min_cand < mn {
                        mn = min_cand;
                    }
                }
                (*col_max, *col_min) = (mx, mn);
            }
        }
        [(k0, s0), (k1, s1)] => {
            let k0 = &k0[src_offset..src_offset + len];
            let k1 = &k1[src_offset..src_offset + len];
            #[cfg(target_arch = "aarch64")]
            {
                crate::neon::sub2_minmax_masked_f64(row, row_sup, k0, s0, k1, s1, col_max, col_min);
                return;
            }
            #[cfg(target_arch = "x86_64")]
            if crate::avx2::has_avx2_fma() {
                // SAFETY: AVX2+FMA verified immediately above.
                unsafe {
                    crate::avx2::sub2_minmax_masked_f64(
                        row, row_sup, k0, s0, k1, s1, col_max, col_min,
                    );
                }
                return;
            }
            #[allow(unreachable_code)]
            {
                let (mut mx, mut mn) = (*col_max, *col_min);
                for (((dst, &supported), &a), &b) in row.iter_mut().zip(row_sup).zip(k0).zip(k1) {
                    let value = *dst - s0 * a - s1 * b;
                    *dst = value;
                    let max_cand = if supported { value } else { f64::NEG_INFINITY };
                    let min_cand = if supported { value } else { f64::INFINITY };
                    if max_cand > mx {
                        mx = max_cand;
                    }
                    if min_cand < mn {
                        mn = min_cand;
                    }
                }
                (*col_max, *col_min) = (mx, mn);
            }
        }
        [(k0, s0), (k1, s1), (k2, s2)] => {
            let k0 = &k0[src_offset..src_offset + len];
            let k1 = &k1[src_offset..src_offset + len];
            let k2 = &k2[src_offset..src_offset + len];
            #[cfg(target_arch = "aarch64")]
            {
                crate::neon::sub3_minmax_masked_f64(
                    row, row_sup, k0, s0, k1, s1, k2, s2, col_max, col_min,
                );
                return;
            }
            #[cfg(target_arch = "x86_64")]
            if crate::avx2::has_avx2_fma() {
                // SAFETY: AVX2+FMA verified immediately above.
                unsafe {
                    crate::avx2::sub3_minmax_masked_f64(
                        row, row_sup, k0, s0, k1, s1, k2, s2, col_max, col_min,
                    );
                }
                return;
            }
            #[allow(unreachable_code)]
            {
                let (mut mx, mut mn) = (*col_max, *col_min);
                for ((((dst, &supported), &a), &b), &c) in
                    row.iter_mut().zip(row_sup).zip(k0).zip(k1).zip(k2)
                {
                    let value = *dst - s0 * a - s1 * b - s2 * c;
                    *dst = value;
                    let max_cand = if supported { value } else { f64::NEG_INFINITY };
                    let min_cand = if supported { value } else { f64::INFINITY };
                    if max_cand > mx {
                        mx = max_cand;
                    }
                    if min_cand < mn {
                        mn = min_cand;
                    }
                }
                (*col_max, *col_min) = (mx, mn);
            }
        }
        _ => {
            let (mut mx, mut mn) = (*col_max, *col_min);
            for (i, (dst, &supported)) in row.iter_mut().zip(row_sup).enumerate() {
                let mut value = *dst;
                for &(k, s) in sources {
                    value -= s * k[src_offset + i];
                }
                *dst = value;
                let max_cand = if supported { value } else { f64::NEG_INFINITY };
                let min_cand = if supported { value } else { f64::INFINITY };
                if max_cand > mx {
                    mx = max_cand;
                }
                if min_cand < mn {
                    mn = min_cand;
                }
            }
            (*col_max, *col_min) = (mx, mn);
        }
    }
}

/// Subtract `sources` across columns `col_start..col_start + cols` of `target_block`
/// (which starts at target column `col_start`, aligned to `target_shape.ny`).
#[allow(clippy::too_many_arguments)]
pub(crate) fn subtract_cols_only(
    target_block: &mut [f64],
    col_stride: usize,
    src_stride: usize,
    low: [usize; 2],
    y_len: usize,
    sx0: usize,
    sy0: usize,
    col_start: usize,
    sources: &[(&[f64], f64)],
) {
    let cols = target_block.len() / col_stride;
    let ty = low[1];
    let sx_base = sx0 + (col_start - low[0]);
    for col in 0..cols {
        let row = &mut target_block[col * col_stride + ty..][..y_len];
        subtract_segment_only(row, sources, (sx_base + col) * src_stride + sy0);
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn subtract_strip_extrema(
    target_shape: PlaneShape,
    source_shape: PlaneShape,
    sources: &[(&[f64], f64)],
    low: [usize; 2],
    high: [usize; 2],
    sx0: usize,
    sy0: usize,
    strip_tx0: usize,
    strip_tx1: usize,
    target_chunk: &mut [f64],
    support_chunk: Option<&[bool]>,
    tile_chunk: &mut [TileSummary<f64>],
    tiles_y: usize,
) {
    let ny = target_shape.ny;
    let src_ny = source_shape.ny;
    let strip_x0 = strip_tx0 * TILE_SIDE;
    let ty0 = low[1] / TILE_SIDE;
    let ty1 = high[1] / TILE_SIDE;
    let mut accs = [TileAccumulator::EMPTY; BAND_TILES];
    for tx in strip_tx0..=strip_tx1 {
        let tx_x0 = tx * TILE_SIDE;
        let tx_x1 = (tx_x0 + TILE_SIDE).min(target_shape.nx);
        let x_lo = low[0].max(tx_x0);
        let x_hi = (high[0] + 1).min(tx_x1);
        let row_tiles = &mut tile_chunk[(tx - strip_tx0) * tiles_y..(tx - strip_tx0 + 1) * tiles_y];
        let mut band_ty0 = ty0;
        while band_ty0 <= ty1 {
            let band_len = (ty1 - band_ty0 + 1).min(BAND_TILES);
            let band = &mut accs[..band_len];
            band.fill(TileAccumulator::EMPTY);
            match support_chunk {
                None => {
                    scan_band_cols_unmasked::<TILE_SIDE, _>(
                        band,
                        target_chunk,
                        ny,
                        strip_x0,
                        (tx_x0 - strip_x0)..(x_lo - strip_x0),
                        band_ty0,
                    );
                    for x in x_lo..x_hi {
                        let lx = x - strip_x0;
                        let sx = sx0 + (x - low[0]);
                        let col = &mut target_chunk[lx * ny..];
                        for (k, acc) in band.iter_mut().enumerate() {
                            let tile_y0 = (band_ty0 + k) * TILE_SIDE;
                            let tile_y1 = (tile_y0 + TILE_SIDE).min(ny);
                            let sub_y0 = low[1].max(tile_y0);
                            let sub_y1 = (high[1] + 1).min(tile_y1);
                            let mut col_max = f64::NEG_INFINITY;
                            let mut col_min = f64::INFINITY;
                            if sub_y0 > tile_y0 {
                                scan_col_minmax_unmasked(
                                    &col[tile_y0..sub_y0],
                                    &mut col_max,
                                    &mut col_min,
                                );
                            }
                            let src_offset = sx * src_ny + sy0 + (sub_y0 - low[1]);
                            subtract_segment_minmax_unmasked(
                                &mut col[sub_y0..sub_y1],
                                sources,
                                src_offset,
                                &mut col_max,
                                &mut col_min,
                            );
                            if sub_y1 < tile_y1 {
                                scan_col_minmax_unmasked(
                                    &col[sub_y1..tile_y1],
                                    &mut col_max,
                                    &mut col_min,
                                );
                            }
                            acc.merge_col_unmasked(
                                x,
                                tile_y0,
                                &col[tile_y0..tile_y1],
                                col_max,
                                col_min,
                            );
                        }
                    }
                    scan_band_cols_unmasked::<TILE_SIDE, _>(
                        band,
                        target_chunk,
                        ny,
                        strip_x0,
                        (x_hi - strip_x0)..(tx_x1 - strip_x0),
                        band_ty0,
                    );
                }
                Some(sup_chunk) => {
                    scan_band_cols_masked::<TILE_SIDE, _>(
                        band,
                        target_chunk,
                        sup_chunk,
                        ny,
                        strip_x0,
                        (tx_x0 - strip_x0)..(x_lo - strip_x0),
                        band_ty0,
                    );
                    for x in x_lo..x_hi {
                        let lx = x - strip_x0;
                        let sx = sx0 + (x - low[0]);
                        let col = &mut target_chunk[lx * ny..];
                        let col_sup = &sup_chunk[lx * ny..];
                        for (k, acc) in band.iter_mut().enumerate() {
                            let tile_y0 = (band_ty0 + k) * TILE_SIDE;
                            let tile_y1 = (tile_y0 + TILE_SIDE).min(ny);
                            let sub_y0 = low[1].max(tile_y0);
                            let sub_y1 = (high[1] + 1).min(tile_y1);
                            let mut col_max = f64::NEG_INFINITY;
                            let mut col_min = f64::INFINITY;
                            if sub_y0 > tile_y0 {
                                scan_col_minmax_masked(
                                    &col[tile_y0..sub_y0],
                                    &col_sup[tile_y0..sub_y0],
                                    &mut col_max,
                                    &mut col_min,
                                );
                            }
                            let src_offset = sx * src_ny + sy0 + (sub_y0 - low[1]);
                            subtract_segment_minmax_masked(
                                &mut col[sub_y0..sub_y1],
                                &col_sup[sub_y0..sub_y1],
                                sources,
                                src_offset,
                                &mut col_max,
                                &mut col_min,
                            );
                            if sub_y1 < tile_y1 {
                                scan_col_minmax_masked(
                                    &col[sub_y1..tile_y1],
                                    &col_sup[sub_y1..tile_y1],
                                    &mut col_max,
                                    &mut col_min,
                                );
                            }
                            acc.merge_col_masked(
                                x,
                                tile_y0,
                                &col[tile_y0..tile_y1],
                                &col_sup[tile_y0..tile_y1],
                                col_max,
                                col_min,
                            );
                        }
                    }
                    scan_band_cols_masked::<TILE_SIDE, _>(
                        band,
                        target_chunk,
                        sup_chunk,
                        ny,
                        strip_x0,
                        (x_hi - strip_x0)..(tx_x1 - strip_x0),
                        band_ty0,
                    );
                }
            }
            flush_band(band, row_tiles, target_shape, band_ty0);
            band_ty0 += band_len;
        }
    }
}

/// Inclusive `[low, high]` target pixel bounds.
pub(crate) type WindowBounds = ([usize; 2], [usize; 2]);

/// Subtract `Σ_k scale_k × source_k` from `target` in one pass over CASA's
/// clipped update box, optionally updating `extrema` inline for every
/// overlapping `64×64` tile without re-reading modified pixels.
///
/// Returns the inclusive modified target bounds, or `None` when empty.
#[allow(clippy::too_many_arguments)]
pub(crate) fn subtract_multi_window_extrema(
    target: &mut [f64],
    target_shape: PlaneShape,
    sources: &[(&[f64], f64)],
    source_shape: PlaneShape,
    centre: [usize; 2],
    at: [usize; 2],
    half: [usize; 2],
    extrema: Option<(&mut TileExtremaF64, &Support)>,
    lanes: usize,
) -> Result<Option<WindowBounds>, Error> {
    use rayon::prelude::*;

    if sources.iter().any(|&(_, scale)| !scale.is_finite()) {
        return Err(Error::NonFinite);
    }
    let Some((low, high)) = subtract_window_bounds(target_shape, source_shape, centre, at, half)
    else {
        return Ok(None);
    };
    if sources.is_empty() {
        return Ok(Some((low, high)));
    }
    let x_count = high[0] - low[0] + 1;
    let y_len = high[1] - low[1] + 1;
    let sx0 = centre[0] - (at[0] - low[0]);
    let sy0 = centre[1] - (at[1] - low[1]);
    let area = x_count.saturating_mul(y_len);
    let col_stride = target_shape.ny;
    let src_stride = source_shape.ny;

    let empty_extrema = match extrema {
        Some((cache, support)) if !support.is_empty() => {
            let tx0 = low[0] / TILE_SIDE;
            let tx1 = high[0] / TILE_SIDE;
            let tx_count = tx1 - tx0 + 1;
            let active = crate::scales::active_lanes(lanes, tx_count);
            let unmasked = support.count() == target_shape.len();
            let support_slice = support.as_slice();
            let tiles_y = cache.tiles_y();
            if area < PARALLEL_AREA_THRESHOLD || active == 1 {
                let x_start = tx0 * TILE_SIDE;
                let x_end = ((tx1 + 1) * TILE_SIDE).min(target_shape.nx);
                let sup =
                    (!unmasked).then_some(&support_slice[x_start * col_stride..x_end * col_stride]);
                subtract_strip_extrema(
                    target_shape,
                    source_shape,
                    sources,
                    low,
                    high,
                    sx0,
                    sy0,
                    tx0,
                    tx1,
                    &mut target[x_start * col_stride..x_end * col_stride],
                    sup,
                    cache.tile_strip_mut(tx0, tx1),
                    tiles_y,
                );
            } else {
                let strip_tx = tx_count.div_ceil(active);
                let x_start = tx0 * TILE_SIDE;
                let x_end = ((tx1 + 1) * TILE_SIDE).min(target_shape.nx);
                let target_window = &mut target[x_start * col_stride..x_end * col_stride];
                let tile_window = cache.tile_strip_mut(tx0, tx1);
                target_window
                    .par_chunks_mut(strip_tx * TILE_SIDE * col_stride)
                    .zip(tile_window.par_chunks_mut(strip_tx * tiles_y))
                    .enumerate()
                    .for_each(|(strip, (t_chunk, tile_chunk))| {
                        let s_tx0 = tx0 + strip * strip_tx;
                        let s_tx1 = (s_tx0 + strip_tx - 1).min(tx1);
                        let sx_byte_start = s_tx0 * TILE_SIDE * col_stride;
                        let sx_byte_end =
                            ((s_tx1 + 1) * TILE_SIDE).min(target_shape.nx) * col_stride;
                        let sup = (!unmasked).then_some(&support_slice[sx_byte_start..sx_byte_end]);
                        subtract_strip_extrema(
                            target_shape,
                            source_shape,
                            sources,
                            low,
                            high,
                            sx0,
                            sy0,
                            s_tx0,
                            s_tx1,
                            t_chunk,
                            sup,
                            tile_chunk,
                            tiles_y,
                        );
                    });
            }
            return Ok(Some((low, high)));
        }
        Some((cache, _)) => Some(cache),
        None => None,
    };

    let active = crate::scales::active_lanes(lanes, x_count);
    let ty = low[1];
    if area < PARALLEL_AREA_THRESHOLD || active == 1 {
        for dx in 0..x_count {
            let tx = low[0] + dx;
            let sx = sx0 + dx;
            let row = &mut target[tx * col_stride + ty..][..y_len];
            subtract_segment_only(row, sources, sx * src_stride + sy0);
        }
    } else {
        let block_cols = x_count.div_ceil(active);
        target[low[0] * col_stride..(low[0] + x_count) * col_stride]
            .par_chunks_mut(block_cols * col_stride)
            .enumerate()
            .for_each(|(chunk, target_block)| {
                let cols = target_block.len() / col_stride;
                let sx_base = sx0 + chunk * block_cols;
                for col in 0..cols {
                    let row = &mut target_block[col * col_stride + ty..][..y_len];
                    subtract_segment_only(row, sources, (sx_base + col) * src_stride + sy0);
                }
            });
    }
    if let Some(cache) = empty_extrema {
        cache.fill_empty_window(low, high);
    }
    Ok(Some((low, high)))
}

/// Subtract `flux ×` the PSF shifted from its peak to `at`, over `hclean`'s
/// box of half the plane on each side, parallelizing across the active rayon
/// pool when the updated box covers at least [`PARALLEL_AREA_THRESHOLD`] elements.
#[cfg(test)]
pub(crate) fn subtract_shifted(
    residual: &mut [f64],
    psf: &[f64],
    shape: PlaneShape,
    psf_peak: usize,
    at: usize,
    flux: f64,
) -> Result<(), Error> {
    subtract_window_parallel(
        residual,
        shape,
        psf,
        shape,
        shape.pixel(psf_peak),
        shape.pixel(at),
        shape.centre(),
        flux,
        current_pool_lanes(),
    )
}

/// Subtract `flux ×` the shifted PSF and fuse per-tile `extrema` updates into
/// the same pass over `residual`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn subtract_shifted_extrema(
    residual: &mut [f64],
    psf: &[f64],
    shape: PlaneShape,
    psf_peak: usize,
    at: usize,
    flux: f64,
    extrema: &mut TileExtremaF64,
    support: &Support,
) -> Result<(), Error> {
    subtract_multi_window_extrema(
        residual,
        shape,
        &[(psf, flux)],
        shape,
        shape.pixel(psf_peak),
        shape.pixel(at),
        shape.centre(),
        Some((extrema, support)),
        current_pool_lanes(),
    )
    .map(|_| ())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The window subtraction equals a direct sum over the CASA box for
    /// every target position, on an odd non-square plane with an
    /// off-centre source centre.
    #[test]
    fn the_window_is_the_clipped_casa_box() {
        let target_shape = PlaneShape::new(7, 5);
        let source_shape = PlaneShape::new(6, 9);
        let source = (0..source_shape.len())
            .map(|i| (i as f64 * 0.37).sin())
            .collect::<Vec<_>>();
        let centre = [2, 5];
        let half = [3, 2];
        for at in 0..target_shape.len() {
            let mut actual = vec![1.0; target_shape.len()];
            let at_pixel = target_shape.pixel(at);
            subtract_window(
                &mut actual,
                target_shape,
                &source,
                source_shape,
                centre,
                at_pixel,
                half,
                0.5,
            )
            .unwrap();
            let mut expected = vec![1.0; target_shape.len()];
            for dx in -(half[0] as isize)..half[0] as isize {
                for dy in -(half[1] as isize)..half[1] as isize {
                    let t = [at_pixel[0] as isize + dx, at_pixel[1] as isize + dy];
                    let s = [centre[0] as isize + dx, centre[1] as isize + dy];
                    if (0..7).contains(&t[0])
                        && (0..5).contains(&t[1])
                        && (0..6).contains(&s[0])
                        && (0..9).contains(&s[1])
                    {
                        expected[target_shape.index(t[0] as usize, t[1] as usize)] -=
                            0.5 * source[source_shape.index(s[0] as usize, s[1] as usize)];
                    }
                }
            }
            assert_eq!(actual, expected, "at {at_pixel:?}");
        }
    }

    #[test]
    fn a_nonfinite_scale_is_refused() {
        let shape = PlaneShape::new(4, 4);
        let mut target = vec![0.0; 16];
        assert_eq!(
            subtract_shifted(&mut target, &[1.0; 16], shape, 10, 5, f64::NAN),
            Err(Error::NonFinite)
        );
    }

    #[test]
    fn subtract_window_parallel_matches_serial_on_large_non_square_plane() {
        let target_shape = PlaneShape::new(257, 260);
        let source_shape = PlaneShape::new(257, 260);
        let source = (0..source_shape.len())
            .map(|i| (i as f64 * 0.13).sin())
            .collect::<Vec<_>>();
        let mut serial = (0..target_shape.len())
            .map(|i| (i as f64 * 0.07).cos())
            .collect::<Vec<_>>();
        let mut parallel = serial.clone();
        subtract_window(
            &mut serial,
            target_shape,
            &source,
            source_shape,
            [128, 130],
            [130, 129],
            [128, 130],
            0.35,
        )
        .unwrap();
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(4)
            .build()
            .unwrap();
        pool.install(|| {
            subtract_window_parallel(
                &mut parallel,
                target_shape,
                &source,
                source_shape,
                [128, 130],
                [130, 129],
                [128, 130],
                0.35,
                4,
            )
        })
        .unwrap();
        assert_eq!(parallel, serial);
    }

    #[test]
    fn subtract_multi_window_extrema_matches_serial_bit_for_bit() {
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(4)
            .build()
            .unwrap();
        let target_shape = PlaneShape::new(260, 259);
        let source_shape = PlaneShape::new(193, 195);
        let make_plane = |seed: f64, len: usize| -> Vec<f64> {
            (0..len)
                .map(|i| (((i as f64 * seed).sin() * 16.0).round()) * 0.125)
                .collect()
        };
        let kernels = [
            make_plane(0.11, source_shape.len()),
            make_plane(0.23, source_shape.len()),
            make_plane(0.37, source_shape.len()),
            make_plane(0.53, source_shape.len()),
            make_plane(0.71, source_shape.len()),
        ];
        let scales = [0.5, -0.25, 0.75, -0.125, 0.375];
        let full = Support::full(target_shape);
        let partial = Support::new(
            target_shape,
            (0..target_shape.len())
                .map(|i| {
                    let [x, y] = target_shape.pixel(i);
                    (x + 2 * y) % 5 != 0
                })
                .collect(),
        );
        let empty = Support::new(target_shape, vec![false; target_shape.len()]);
        // Test 1, 2, 3, and 5 sources across full/partial/empty masks and border windows.
        for count in [1_usize, 2, 3, 5] {
            for (mask_name, support) in [("full", &full), ("partial", &partial), ("empty", &empty)]
            {
                for &(centre, at, half) in &[
                    ([96, 97], [130, 129], [96, 97]),
                    ([96, 97], [10, 250], [96, 97]),
                    ([96, 97], [65, 65], [30, 30]),
                ] {
                    let base = make_plane(0.07, target_shape.len());
                    let mut ref_target = base.clone();
                    let mut fused_serial = base.clone();
                    let mut fused_par = base;
                    let mut ref_cache = TileExtremaF64::new(&ref_target, support, 1);
                    let mut ser_cache = TileExtremaF64::new(&fused_serial, support, 1);
                    let mut par_cache = TileExtremaF64::new(&fused_par, support, 1);
                    for k in 0..count {
                        subtract_window(
                            &mut ref_target,
                            target_shape,
                            &kernels[k],
                            source_shape,
                            centre,
                            at,
                            half,
                            scales[k],
                        )
                        .unwrap();
                    }
                    let bounds =
                        subtract_window_bounds(target_shape, source_shape, centre, at, half);
                    if let Some((low, high)) = bounds {
                        ref_cache.update_window(&ref_target, support, low, high, 1);
                    }
                    let sources: Vec<(&[f64], f64)> = (0..count)
                        .map(|k| (kernels[k].as_slice(), scales[k]))
                        .collect();
                    let ser_bounds = subtract_multi_window_extrema(
                        &mut fused_serial,
                        target_shape,
                        &sources,
                        source_shape,
                        centre,
                        at,
                        half,
                        Some((&mut ser_cache, support)),
                        1,
                    )
                    .unwrap();
                    let par_bounds = pool
                        .install(|| {
                            subtract_multi_window_extrema(
                                &mut fused_par,
                                target_shape,
                                &sources,
                                source_shape,
                                centre,
                                at,
                                half,
                                Some((&mut par_cache, support)),
                                4,
                            )
                        })
                        .unwrap();
                    assert_eq!(ser_bounds, bounds, "count={count} mask={mask_name}");
                    assert_eq!(par_bounds, bounds, "count={count} mask={mask_name}");
                    assert!(
                        fused_serial
                            .iter()
                            .zip(&ref_target)
                            .all(|(a, b)| a.to_bits() == b.to_bits()),
                        "serial target mismatch count={count} mask={mask_name}"
                    );
                    assert!(
                        fused_par
                            .iter()
                            .zip(&ref_target)
                            .all(|(a, b)| a.to_bits() == b.to_bits()),
                        "par target mismatch count={count} mask={mask_name}"
                    );
                    assert_eq!(
                        ser_cache.casacore_max_abs(),
                        ref_cache.casacore_max_abs(),
                        "serial casacore_max_abs count={count} mask={mask_name}"
                    );
                    assert_eq!(
                        par_cache.casacore_max_abs(),
                        ref_cache.casacore_max_abs(),
                        "par casacore_max_abs count={count} mask={mask_name}"
                    );
                    assert_eq!(ser_cache.first_peak(), ref_cache.first_peak());
                    assert_eq!(par_cache.first_peak(), ref_cache.first_peak());
                }
            }
        }
    }

    #[test]
    fn subtract_shifted_extrema_matches_unfused_on_large_plane() {
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(4)
            .build()
            .unwrap();
        let shape = PlaneShape::new(257, 260);
        let psf: Vec<f64> = (0..shape.len())
            .map(|i| (((i as f64 * 0.17).cos() * 8.0).round()) * 0.25)
            .collect();
        let base: Vec<f64> = (0..shape.len())
            .map(|i| (((i as f64 * 0.05).sin() * 8.0).round()) * 0.25)
            .collect();
        let support = Support::new(shape, (0..shape.len()).map(|i| i % 7 != 0).collect());
        let centre = shape.centre();
        let peak = shape.index(centre[0], centre[1]);
        let at = shape.index(131, 127);
        let mut ref_res = base.clone();
        let mut fused_res = base;
        let mut ref_ext = TileExtremaF64::new(&ref_res, &support, 1);
        let mut fused_ext = TileExtremaF64::new(&fused_res, &support, 1);
        subtract_shifted(&mut ref_res, &psf, shape, peak, at, 0.4).unwrap();
        if let Some((low, high)) =
            subtract_window_bounds(shape, shape, centre, shape.pixel(at), centre)
        {
            ref_ext.update_window(&ref_res, &support, low, high, 1);
        }
        pool.install(|| {
            subtract_shifted_extrema(
                &mut fused_res,
                &psf,
                shape,
                peak,
                at,
                0.4,
                &mut fused_ext,
                &support,
            )
        })
        .unwrap();
        assert!(
            fused_res
                .iter()
                .zip(&ref_res)
                .all(|(a, b)| a.to_bits() == b.to_bits())
        );
        assert_eq!(fused_ext.first_peak(), ref_ext.first_peak());
        assert_eq!(fused_ext.casacore_max_abs(), ref_ext.casacore_max_abs());
    }

    #[test]
    fn subtract_segment_kernels_match_scalar_bit_for_bit_on_edge_values() {
        let specials = [
            0.0_f64,
            -0.0,
            1.25,
            -3.5,
            f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
            1.0e-300,
            -1.0e150,
            0.333_333_333_333_333_3,
            -0.125,
            42.0,
            -7.75,
            3.25,
            0.0,
            -0.0,
            9.5,
        ];
        let k0: Vec<f64> = (0..17)
            .map(|i| specials[(i * 3) % specials.len()])
            .collect();
        let k1: Vec<f64> = (0..17)
            .map(|i| specials[(i * 5 + 1) % specials.len()])
            .collect();
        let k2: Vec<f64> = (0..17)
            .map(|i| specials[(i * 7 + 2) % specials.len()])
            .collect();
        let sup: Vec<bool> = (0..17).map(|i| i % 3 != 1).collect();
        let scalars = [0.7_f64, -0.3, 1.1];
        for len in 0..=17 {
            for count in 1..=3 {
                let srcs: Vec<(&[f64], f64)> = match count {
                    1 => vec![(&k0[..len], scalars[0])],
                    2 => vec![(&k0[..len], scalars[0]), (&k1[..len], scalars[1])],
                    _ => vec![
                        (&k0[..len], scalars[0]),
                        (&k1[..len], scalars[1]),
                        (&k2[..len], scalars[2]),
                    ],
                };
                let mut ref_only = specials[..len].to_vec();
                let mut got_only = ref_only.clone();
                let mut ref_unm = ref_only.clone();
                let mut got_unm = ref_only.clone();
                let mut ref_msk = ref_only.clone();
                let mut got_msk = ref_only.clone();
                let (mut r_ux, mut r_un) = (f64::NEG_INFINITY, f64::INFINITY);
                let (mut g_ux, mut g_un) = (f64::NEG_INFINITY, f64::INFINITY);
                let (mut r_mx, mut r_mn) = (f64::NEG_INFINITY, f64::INFINITY);
                let (mut g_mx, mut g_mn) = (f64::NEG_INFINITY, f64::INFINITY);
                for i in 0..len {
                    let mut v = ref_only[i];
                    for &(k, s) in &srcs {
                        v -= s * k[i];
                    }
                    ref_only[i] = v;
                    ref_unm[i] = v;
                    ref_msk[i] = v;
                    if v > r_ux {
                        r_ux = v;
                    }
                    if v < r_un {
                        r_un = v;
                    }
                    let mx_c = if sup[i] { v } else { f64::NEG_INFINITY };
                    let mn_c = if sup[i] { v } else { f64::INFINITY };
                    if mx_c > r_mx {
                        r_mx = mx_c;
                    }
                    if mn_c < r_mn {
                        r_mn = mn_c;
                    }
                }
                subtract_segment_only(&mut got_only, &srcs, 0);
                subtract_segment_minmax_unmasked(&mut got_unm, &srcs, 0, &mut g_ux, &mut g_un);
                subtract_segment_minmax_masked(
                    &mut got_msk,
                    &sup[..len],
                    &srcs,
                    0,
                    &mut g_mx,
                    &mut g_mn,
                );
                for i in 0..len {
                    assert_eq!(got_only[i].to_bits(), ref_only[i].to_bits());
                    assert_eq!(got_unm[i].to_bits(), ref_unm[i].to_bits());
                    assert_eq!(got_msk[i].to_bits(), ref_msk[i].to_bits());
                }
                assert_eq!(g_ux.to_bits(), r_ux.to_bits());
                assert_eq!(g_un.to_bits(), r_un.to_bits());
                assert_eq!(g_mx.to_bits(), r_mx.to_bits());
                assert_eq!(g_mn.to_bits(), r_mn.to_bits());
            }
        }
    }
}
