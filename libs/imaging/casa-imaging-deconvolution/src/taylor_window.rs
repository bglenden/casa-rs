// SPDX-License-Identifier: LGPL-3.0-or-later
//! Windowed per-pixel solve and fused Hessian patch subtraction helpers for
//! [`crate::Taylor`].

use crate::patch::{subtract_cols_only, subtract_strip_extrema};
use crate::plane::{
    BAND_TILES, PlaneShape, Support, TILE_SIDE, TileAccumulator, TileExtrema, TileSummary,
    flush_band, scan_band_cols_masked, scan_band_cols_unmasked, scan_col_minmax_masked,
    scan_col_minmax_unmasked,
};
use crate::taylor::TaylorPrepared;

#[inline]
pub(crate) fn solve_term_coeff(
    terms: usize,
    inverse: &[f64],
    rhs_all: &[Vec<f64>],
    scales: usize,
    scale: usize,
    rhs_idx: usize,
    t1: usize,
) -> f64 {
    if terms == 1 {
        // The scalar solve preserves the point-scale Högbom law.
        inverse[0] * rhs_all[scale][rhs_idx]
    } else {
        // MultiTermMatrixCleaner forms each coefficient with Float
        // products and sums after inverting the Hessian in Double.
        f64::from(
            (0..terms)
                .map(|t2| {
                    inverse[t1 * terms + t2] as f32 * rhs_all[t2 * scales + scale][rhs_idx] as f32
                })
                .sum::<f32>(),
        )
    }
}

#[inline]
fn solve_pixel_work(
    terms: usize,
    inverse: &[f64],
    rhs_all: &[Vec<f64>],
    scales: usize,
    scale: usize,
    rhs_idx: usize,
) -> f64 {
    let mut work = 0.0;
    for t1 in 0..terms {
        let coefficient = solve_term_coeff(terms, inverse, rhs_all, scales, scale, rhs_idx, t1);
        work += coefficient * rhs_all[t1 * scales + scale][rhs_idx];
    }
    work
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn subtract_hessian_cols(
    prepared: &TaylorPrepared,
    target_block: &mut [f64],
    col_stride: usize,
    src_stride: usize,
    low: [usize; 2],
    y_len: usize,
    sx0: usize,
    sy0: usize,
    col_start: usize,
    t1: usize,
    other: usize,
    scale: usize,
    gain: f64,
    coefficients: &[f64],
) {
    let terms = coefficients.len();
    if terms <= 4 {
        let mut inline_sources: [(&[f64], f64); 4] = [(&[], 0.0); 4];
        for (t2, &coeff) in coefficients.iter().enumerate() {
            let source = prepared.hessian_index(t1, t2, other, scale);
            inline_sources[t2] = (&prepared.hessian[source], gain * coeff);
        }
        subtract_cols_only(
            target_block,
            col_stride,
            src_stride,
            low,
            y_len,
            sx0,
            sy0,
            col_start,
            &inline_sources[..terms],
        );
    } else {
        let cols = target_block.len() / col_stride;
        let ty = low[1];
        let sx_base = sx0 + (col_start - low[0]);
        for col in 0..cols {
            let row = &mut target_block[col * col_stride + ty..][..y_len];
            let src_offset = (sx_base + col) * src_stride + sy0;
            for (i, dst) in row.iter_mut().enumerate() {
                let mut value = *dst;
                for (t2, &coeff) in coefficients.iter().enumerate() {
                    let source = prepared.hessian_index(t1, t2, other, scale);
                    value -= (gain * coeff) * prepared.hessian[source][src_offset + i];
                }
                *dst = value;
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn subtract_hessian_strip_extrema(
    prepared: &TaylorPrepared,
    shape: PlaneShape,
    patch_shape: PlaneShape,
    low: [usize; 2],
    high: [usize; 2],
    sx0: usize,
    sy0: usize,
    s_tx0: usize,
    s_tx1: usize,
    target_chunk: &mut [f64],
    sup: Option<&[bool]>,
    tile_chunk: &mut [TileSummary],
    tiles_y: usize,
    scale: usize,
    gain: f64,
    coefficients: &[f64],
) {
    let terms = coefficients.len();
    if terms <= 4 {
        let mut inline_sources: [(&[f64], f64); 4] = [(&[], 0.0); 4];
        for (t2, &coeff) in coefficients.iter().enumerate() {
            let source = prepared.hessian_index(0, t2, 0, scale);
            inline_sources[t2] = (&prepared.hessian[source], gain * coeff);
        }
        subtract_strip_extrema(
            shape,
            patch_shape,
            &inline_sources[..terms],
            low,
            high,
            sx0,
            sy0,
            s_tx0,
            s_tx1,
            target_chunk,
            sup,
            tile_chunk,
            tiles_y,
        );
    } else {
        let sources: Vec<(&[f64], f64)> = coefficients
            .iter()
            .enumerate()
            .map(|(t2, &coeff)| {
                let source = prepared.hessian_index(0, t2, 0, scale);
                (prepared.hessian[source].as_slice(), gain * coeff)
            })
            .collect();
        subtract_strip_extrema(
            shape,
            patch_shape,
            &sources,
            low,
            high,
            sx0,
            sy0,
            s_tx0,
            s_tx1,
            target_chunk,
            sup,
            tile_chunk,
            tiles_y,
        );
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn spawn_rhs0_subtract<'scope>(
    scope: &rayon::Scope<'scope>,
    prepared: &'scope TaylorPrepared,
    rhs0: &'scope mut [f64],
    extrema: &'scope mut TileExtrema,
    mask0: &'scope Support,
    shape: PlaneShape,
    patch_shape: PlaneShape,
    low: [usize; 2],
    high: [usize; 2],
    sx0: usize,
    sy0: usize,
    scale: usize,
    gain: f64,
    coefficients: &'scope [f64],
    strips: usize,
) {
    let ny = shape.ny;
    let x_count = high[0] - low[0] + 1;
    let y_len = high[1] - low[1] + 1;
    if mask0.is_empty() {
        let block_cols = x_count.div_ceil(strips);
        let mut rem = &mut rhs0[low[0] * ny..(low[0] + x_count) * ny];
        let mut c = low[0];
        while !rem.is_empty() {
            let take_cols = block_cols.min(rem.len() / ny);
            let (chunk, rest) = rem.split_at_mut(take_cols * ny);
            rem = rest;
            let cs = c;
            c += take_cols;
            scope.spawn(move |_| {
                subtract_hessian_cols(
                    prepared,
                    chunk,
                    ny,
                    patch_shape.ny,
                    low,
                    y_len,
                    sx0,
                    sy0,
                    cs,
                    0,
                    0,
                    scale,
                    gain,
                    coefficients,
                );
            });
        }
        extrema.fill_empty_window(low, high);
        return;
    }
    let tx0 = low[0] / TILE_SIDE;
    let tx1 = high[0] / TILE_SIDE;
    let tx_count = tx1 - tx0 + 1;
    let strip_tx = tx_count.div_ceil(strips);
    let x_start = tx0 * TILE_SIDE;
    let x_end = ((tx1 + 1) * TILE_SIDE).min(shape.nx);
    let unmasked = mask0.count() == shape.len();
    let sup_slice = mask0.as_slice();
    let tiles_y = extrema.tiles_y();
    let mut rem_target = &mut rhs0[x_start * ny..x_end * ny];
    let mut rem_tiles = extrema.tile_strip_mut(tx0, tx1);
    let mut s_tx0 = tx0;
    while s_tx0 <= tx1 {
        let s_tx1 = (s_tx0 + strip_tx - 1).min(tx1);
        let s_x_start = s_tx0 * TILE_SIDE;
        let s_x_end = ((s_tx1 + 1) * TILE_SIDE).min(shape.nx);
        let t_len = (s_x_end - s_x_start) * ny;
        let tile_len = (s_tx1 - s_tx0 + 1) * tiles_y;
        let (target_chunk, target_rest) = rem_target.split_at_mut(t_len);
        let (tile_chunk, tile_rest) = rem_tiles.split_at_mut(tile_len);
        rem_target = target_rest;
        rem_tiles = tile_rest;
        let sup = (!unmasked).then_some(&sup_slice[s_x_start * ny..s_x_end * ny]);
        let stx0 = s_tx0;
        scope.spawn(move |_| {
            subtract_hessian_strip_extrema(
                prepared,
                shape,
                patch_shape,
                low,
                high,
                sx0,
                sy0,
                stx0,
                s_tx1,
                target_chunk,
                sup,
                tile_chunk,
                tiles_y,
                scale,
                gain,
                coefficients,
            );
        });
        s_tx0 = s_tx1 + 1;
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn subtract_rhs0_serial(
    prepared: &TaylorPrepared,
    rhs0: &mut [f64],
    extrema: &mut TileExtrema,
    mask0: &Support,
    shape: PlaneShape,
    patch_shape: PlaneShape,
    low: [usize; 2],
    high: [usize; 2],
    sx0: usize,
    sy0: usize,
    scale: usize,
    gain: f64,
    coefficients: &[f64],
) {
    let ny = shape.ny;
    let x_count = high[0] - low[0] + 1;
    let y_len = high[1] - low[1] + 1;
    if mask0.is_empty() {
        subtract_hessian_cols(
            prepared,
            &mut rhs0[low[0] * ny..(low[0] + x_count) * ny],
            ny,
            patch_shape.ny,
            low,
            y_len,
            sx0,
            sy0,
            low[0],
            0,
            0,
            scale,
            gain,
            coefficients,
        );
        extrema.fill_empty_window(low, high);
        return;
    }
    let tx0 = low[0] / TILE_SIDE;
    let tx1 = high[0] / TILE_SIDE;
    let x_start = tx0 * TILE_SIDE;
    let x_end = ((tx1 + 1) * TILE_SIDE).min(shape.nx);
    let unmasked = mask0.count() == shape.len();
    let sup = (!unmasked).then_some(&mask0.as_slice()[x_start * ny..x_end * ny]);
    let tiles_y = extrema.tiles_y();
    subtract_hessian_strip_extrema(
        prepared,
        shape,
        patch_shape,
        low,
        high,
        sx0,
        sy0,
        tx0,
        tx1,
        &mut rhs0[x_start * ny..x_end * ny],
        sup,
        extrema.tile_strip_mut(tx0, tx1),
        tiles_y,
        scale,
        gain,
        coefficients,
    );
}

#[inline]
#[allow(clippy::too_many_arguments)]
fn solve_col_unmasked(
    terms: usize,
    scales: usize,
    scale: usize,
    inverse: &[f64],
    rhs_all: &[Vec<f64>],
    dst: &mut [f64],
    rhs_start: usize,
    col_max: &mut f64,
    col_min: &mut f64,
) {
    let len = dst.len();
    match terms {
        1 => {
            let r0 = &rhs_all[scale][rhs_start..rhs_start + len];
            #[cfg(target_arch = "aarch64")]
            crate::neon::solve1_unmasked_col(dst, r0, inverse[0], col_max, col_min);
            #[cfg(not(target_arch = "aarch64"))]
            for (out, &a0) in dst.iter_mut().zip(r0) {
                let value = 0.0 + (inverse[0] * a0) * a0;
                *out = value;
                if value > *col_max {
                    *col_max = value;
                }
                if value < *col_min {
                    *col_min = value;
                }
            }
        }
        2 => {
            let inv_f = [
                inverse[0] as f32,
                inverse[1] as f32,
                inverse[2] as f32,
                inverse[3] as f32,
            ];
            let r0 = &rhs_all[scale][rhs_start..rhs_start + len];
            let r1 = &rhs_all[scales + scale][rhs_start..rhs_start + len];
            #[cfg(target_arch = "aarch64")]
            crate::neon::solve2_unmasked_col(dst, r0, r1, inv_f, col_max, col_min);
            #[cfg(not(target_arch = "aarch64"))]
            for ((out, &a0), &a1) in dst.iter_mut().zip(r0).zip(r1) {
                let r0_f = a0 as f32;
                let r1_f = a1 as f32;
                let c0 = f64::from((0.0_f32 + inv_f[0] * r0_f) + inv_f[1] * r1_f);
                let c1 = f64::from((0.0_f32 + inv_f[2] * r0_f) + inv_f[3] * r1_f);
                let value = (0.0 + c0 * a0) + c1 * a1;
                *out = value;
                if value > *col_max {
                    *col_max = value;
                }
                if value < *col_min {
                    *col_min = value;
                }
            }
        }
        3 => {
            let inv_f = [
                inverse[0] as f32,
                inverse[1] as f32,
                inverse[2] as f32,
                inverse[3] as f32,
                inverse[4] as f32,
                inverse[5] as f32,
                inverse[6] as f32,
                inverse[7] as f32,
                inverse[8] as f32,
            ];
            let r0 = &rhs_all[scale][rhs_start..rhs_start + len];
            let r1 = &rhs_all[scales + scale][rhs_start..rhs_start + len];
            let r2 = &rhs_all[2 * scales + scale][rhs_start..rhs_start + len];
            #[cfg(target_arch = "aarch64")]
            crate::neon::solve3_unmasked_col(dst, r0, r1, r2, inv_f, col_max, col_min);
            #[cfg(not(target_arch = "aarch64"))]
            for (((out, &a0), &a1), &a2) in dst.iter_mut().zip(r0).zip(r1).zip(r2) {
                let r0_f = a0 as f32;
                let r1_f = a1 as f32;
                let r2_f = a2 as f32;
                let c0 =
                    f64::from(((0.0_f32 + inv_f[0] * r0_f) + inv_f[1] * r1_f) + inv_f[2] * r2_f);
                let c1 =
                    f64::from(((0.0_f32 + inv_f[3] * r0_f) + inv_f[4] * r1_f) + inv_f[5] * r2_f);
                let c2 =
                    f64::from(((0.0_f32 + inv_f[6] * r0_f) + inv_f[7] * r1_f) + inv_f[8] * r2_f);
                let value = ((0.0 + c0 * a0) + c1 * a1) + c2 * a2;
                *out = value;
                if value > *col_max {
                    *col_max = value;
                }
                if value < *col_min {
                    *col_min = value;
                }
            }
        }
        _ => {
            for (offset, out) in dst.iter_mut().enumerate() {
                let value =
                    solve_pixel_work(terms, inverse, rhs_all, scales, scale, rhs_start + offset);
                *out = value;
                if value > *col_max {
                    *col_max = value;
                }
                if value < *col_min {
                    *col_min = value;
                }
            }
        }
    }
}

#[inline]
#[allow(clippy::too_many_arguments)]
fn solve_col_masked(
    terms: usize,
    scales: usize,
    scale: usize,
    inverse: &[f64],
    rhs_all: &[Vec<f64>],
    dst: &mut [f64],
    sup: &[bool],
    rhs_start: usize,
    col_max: &mut f64,
    col_min: &mut f64,
) {
    let len = dst.len();
    match terms {
        1 => {
            let r0 = &rhs_all[scale][rhs_start..rhs_start + len];
            #[cfg(target_arch = "aarch64")]
            crate::neon::solve1_masked_col(dst, sup, r0, inverse[0], col_max, col_min);
            #[cfg(not(target_arch = "aarch64"))]
            for ((out, &supported), &a0) in dst.iter_mut().zip(sup).zip(r0) {
                if !supported {
                    continue;
                }
                let value = 0.0 + (inverse[0] * a0) * a0;
                *out = value;
                if value > *col_max {
                    *col_max = value;
                }
                if value < *col_min {
                    *col_min = value;
                }
            }
        }
        2 => {
            let inv_f = [
                inverse[0] as f32,
                inverse[1] as f32,
                inverse[2] as f32,
                inverse[3] as f32,
            ];
            let r0 = &rhs_all[scale][rhs_start..rhs_start + len];
            let r1 = &rhs_all[scales + scale][rhs_start..rhs_start + len];
            #[cfg(target_arch = "aarch64")]
            crate::neon::solve2_masked_col(dst, sup, r0, r1, inv_f, col_max, col_min);
            #[cfg(not(target_arch = "aarch64"))]
            for (((out, &supported), &a0), &a1) in dst.iter_mut().zip(sup).zip(r0).zip(r1) {
                if !supported {
                    continue;
                }
                let r0_f = a0 as f32;
                let r1_f = a1 as f32;
                let c0 = f64::from((0.0_f32 + inv_f[0] * r0_f) + inv_f[1] * r1_f);
                let c1 = f64::from((0.0_f32 + inv_f[2] * r0_f) + inv_f[3] * r1_f);
                let value = (0.0 + c0 * a0) + c1 * a1;
                *out = value;
                if value > *col_max {
                    *col_max = value;
                }
                if value < *col_min {
                    *col_min = value;
                }
            }
        }
        3 => {
            let inv_f = [
                inverse[0] as f32,
                inverse[1] as f32,
                inverse[2] as f32,
                inverse[3] as f32,
                inverse[4] as f32,
                inverse[5] as f32,
                inverse[6] as f32,
                inverse[7] as f32,
                inverse[8] as f32,
            ];
            let r0 = &rhs_all[scale][rhs_start..rhs_start + len];
            let r1 = &rhs_all[scales + scale][rhs_start..rhs_start + len];
            let r2 = &rhs_all[2 * scales + scale][rhs_start..rhs_start + len];
            #[cfg(target_arch = "aarch64")]
            crate::neon::solve3_masked_col(dst, sup, r0, r1, r2, inv_f, col_max, col_min);
            #[cfg(not(target_arch = "aarch64"))]
            for ((((out, &supported), &a0), &a1), &a2) in
                dst.iter_mut().zip(sup).zip(r0).zip(r1).zip(r2)
            {
                if !supported {
                    continue;
                }
                let r0_f = a0 as f32;
                let r1_f = a1 as f32;
                let r2_f = a2 as f32;
                let c0 =
                    f64::from(((0.0_f32 + inv_f[0] * r0_f) + inv_f[1] * r1_f) + inv_f[2] * r2_f);
                let c1 =
                    f64::from(((0.0_f32 + inv_f[3] * r0_f) + inv_f[4] * r1_f) + inv_f[5] * r2_f);
                let c2 =
                    f64::from(((0.0_f32 + inv_f[6] * r0_f) + inv_f[7] * r1_f) + inv_f[8] * r2_f);
                let value = ((0.0 + c0 * a0) + c1 * a1) + c2 * a2;
                *out = value;
                if value > *col_max {
                    *col_max = value;
                }
                if value < *col_min {
                    *col_min = value;
                }
            }
        }
        _ => {
            for (offset, (out, &supported)) in dst.iter_mut().zip(sup).enumerate() {
                if !supported {
                    continue;
                }
                let value =
                    solve_pixel_work(terms, inverse, rhs_all, scales, scale, rhs_start + offset);
                *out = value;
                if value > *col_max {
                    *col_max = value;
                }
                if value < *col_min {
                    *col_min = value;
                }
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn solve_tile_strip(
    shape: PlaneShape,
    terms: usize,
    scales: usize,
    scale: usize,
    inverse: &[f64],
    rhs_all: &[Vec<f64>],
    low: [usize; 2],
    high: [usize; 2],
    strip_tx0: usize,
    strip_tx1: usize,
    work_chunk: &mut [f64],
    support_chunk: Option<&[bool]>,
    tile_chunk: &mut [TileSummary],
    tiles_y: usize,
) {
    let ny = shape.ny;
    let strip_x0 = strip_tx0 * TILE_SIDE;
    let ty0 = low[1] / TILE_SIDE;
    let ty1 = high[1] / TILE_SIDE;
    let mut accs = [TileAccumulator::EMPTY; BAND_TILES];
    for tx in strip_tx0..=strip_tx1 {
        let tx_x0 = tx * TILE_SIDE;
        let tx_x1 = (tx_x0 + TILE_SIDE).min(shape.nx);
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
                    scan_band_cols_unmasked(
                        band,
                        work_chunk,
                        ny,
                        strip_x0,
                        (tx_x0 - strip_x0)..(x_lo - strip_x0),
                        band_ty0,
                    );
                    for x in x_lo..x_hi {
                        let lx = x - strip_x0;
                        let rhs_base = x * ny;
                        let col = &mut work_chunk[lx * ny..];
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
                            solve_col_unmasked(
                                terms,
                                scales,
                                scale,
                                inverse,
                                rhs_all,
                                &mut col[sub_y0..sub_y1],
                                rhs_base + sub_y0,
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
                    scan_band_cols_unmasked(
                        band,
                        work_chunk,
                        ny,
                        strip_x0,
                        (x_hi - strip_x0)..(tx_x1 - strip_x0),
                        band_ty0,
                    );
                }
                Some(sup_chunk) => {
                    scan_band_cols_masked(
                        band,
                        work_chunk,
                        sup_chunk,
                        ny,
                        strip_x0,
                        (tx_x0 - strip_x0)..(x_lo - strip_x0),
                        band_ty0,
                    );
                    for x in x_lo..x_hi {
                        let lx = x - strip_x0;
                        let rhs_base = x * ny;
                        let local_base = lx * ny;
                        let col = &mut work_chunk[local_base..];
                        let col_sup = &sup_chunk[local_base..];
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
                            solve_col_masked(
                                terms,
                                scales,
                                scale,
                                inverse,
                                rhs_all,
                                &mut col[sub_y0..sub_y1],
                                &col_sup[sub_y0..sub_y1],
                                rhs_base + sub_y0,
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
                    scan_band_cols_masked(
                        band,
                        work_chunk,
                        sup_chunk,
                        ny,
                        strip_x0,
                        (x_hi - strip_x0)..(tx_x1 - strip_x0),
                        band_ty0,
                    );
                }
            }
            flush_band(band, row_tiles, shape, band_ty0);
            band_ty0 += band_len;
        }
    }
}
