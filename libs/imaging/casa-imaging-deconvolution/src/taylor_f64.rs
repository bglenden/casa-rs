// SPDX-License-Identifier: LGPL-3.0-or-later
//! Exact `f64` 1-term tile strip helpers for [`crate::Taylor`] preserving the
//! point-scale Högbom law.

use crate::extrema::{
    BAND_TILES, TILE_SIDE, TileAccumulator, TileSummary, flush_band, scan_col_minmax_masked,
    scan_col_minmax_unmasked,
};
use crate::plane::PlaneShape;

/// Subtract Hessian patches from one `f64` term plane strip without updating extrema.
#[allow(clippy::too_many_arguments)]
pub(crate) fn sub_only_scale_cols_f64(
    dst_block: &mut [f64],
    col_stride: usize,
    src_stride: usize,
    low: [usize; 2],
    y_len: usize,
    sx0: usize,
    sy0: usize,
    col_start: usize,
    k00: &[f64],
    s0: f64,
) {
    crate::patch::subtract_cols_only(
        dst_block,
        col_stride,
        src_stride,
        low,
        y_len,
        sx0,
        sy0,
        col_start,
        &[(k00, s0)],
    );
}

/// Evaluate `f64` 1-term work extrema over a full-tile strip without writing `work`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn eval_scale_strip_f64(
    shape: PlaneShape,
    strip_tx0: usize,
    strip_tx1: usize,
    r0: &[f64],
    sup_slice: Option<&[bool]>,
    inv0: f64,
    w_tiles: &mut [TileSummary<f64>],
    tiles_y: usize,
) {
    let ny = shape.ny;
    let ty1 = shape.ny.div_ceil(TILE_SIDE) - 1;
    let mut accs = [TileAccumulator::EMPTY; BAND_TILES];
    let mut tile_work = [0.0_f64; TILE_SIDE];
    for tx in strip_tx0..=strip_tx1 {
        let tx_local = tx - strip_tx0;
        let tx_x0 = tx * TILE_SIDE;
        let tx_x1 = (tx_x0 + TILE_SIDE).min(shape.nx);
        let row_tiles = &mut w_tiles[tx_local * tiles_y..(tx_local + 1) * tiles_y];
        let mut band_ty0 = 0;
        while band_ty0 <= ty1 {
            let band_len = (ty1 - band_ty0 + 1).min(BAND_TILES);
            let band = &mut accs[..band_len];
            band.fill(TileAccumulator::EMPTY);
            for x in tx_x0..tx_x1 {
                let base = x * ny;
                for (k, acc) in band.iter_mut().enumerate() {
                    let tile_y0 = (band_ty0 + k) * TILE_SIDE;
                    let tile_y1 = (tile_y0 + TILE_SIDE).min(ny);
                    let tw = &mut tile_work[..tile_y1 - tile_y0];
                    let row = &r0[base + tile_y0..base + tile_y1];
                    let (mut mx, mut mn) = (f64::NEG_INFINITY, f64::INFINITY);
                    match sup_slice {
                        None => {
                            for (dst, &a0) in tw.iter_mut().zip(row) {
                                let w = (inv0 * a0) * a0;
                                *dst = w;
                                if w > mx {
                                    mx = w;
                                }
                                if w < mn {
                                    mn = w;
                                }
                            }
                            acc.merge_col_unmasked(x, tile_y0, tw, mx, mn);
                        }
                        Some(sup) => {
                            let row_sup = &sup[base + tile_y0..base + tile_y1];
                            for ((dst, &a0), &s) in tw.iter_mut().zip(row).zip(row_sup) {
                                if !s {
                                    continue;
                                }
                                let w = (inv0 * a0) * a0;
                                *dst = w;
                                if w > mx {
                                    mx = w;
                                }
                                if w < mn {
                                    mn = w;
                                }
                            }
                            acc.merge_col_masked(x, tile_y0, tw, row_sup, mx, mn);
                        }
                    }
                }
            }
            flush_band(band, row_tiles, shape, band_ty0);
            band_ty0 += band_len;
        }
    }
}

/// Fused subtract + evaluate + extrema update for a 1-term `f64` tile strip,
/// preserving exact Högbom parity on `terms == 1`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn sub_solve_strip1_f64<const TRACK_R0: bool>(
    shape: PlaneShape,
    patch_ny: usize,
    low: [usize; 2],
    high: [usize; 2],
    sx0: usize,
    sy0: usize,
    strip_tx0: usize,
    strip_tx1: usize,
    r0_chunk: &mut [f64],
    sup_chunk: Option<&[bool]>,
    k00: &[f64],
    s0: f64,
    inv0: f64,
    w_tiles: &mut [TileSummary<f64>],
    mut r0_tiles: Option<&mut [TileSummary<f64>]>,
    tiles_y: usize,
) {
    let ny = shape.ny;
    let strip_x0 = strip_tx0 * TILE_SIDE;
    let ty0 = low[1] / TILE_SIDE;
    let ty1 = high[1] / TILE_SIDE;
    let mut w_accs = [TileAccumulator::EMPTY; BAND_TILES];
    let mut r0_accs = [TileAccumulator::EMPTY; BAND_TILES];
    let mut tile_work = [0.0_f64; TILE_SIDE];
    for tx in strip_tx0..=strip_tx1 {
        let tx_local = tx - strip_tx0;
        let tx_x0 = tx * TILE_SIDE;
        let tx_x1 = (tx_x0 + TILE_SIDE).min(shape.nx);
        let x_lo = low[0].max(tx_x0);
        let x_hi = (high[0] + 1).min(tx_x1);
        let mut band_ty0 = ty0;
        while band_ty0 <= ty1 {
            let band_len = (ty1 - band_ty0 + 1).min(BAND_TILES);
            let wb = &mut w_accs[..band_len];
            let rb = &mut r0_accs[..band_len];
            wb.fill(TileAccumulator::EMPTY);
            if TRACK_R0 {
                rb.fill(TileAccumulator::EMPTY);
            }
            for x in tx_x0..tx_x1 {
                let base = (x - strip_x0) * ny;
                let active_x = x >= x_lo && x < x_hi;
                let src_row = if active_x {
                    (sx0 + (x - low[0])) * patch_ny + sy0
                } else {
                    0
                };
                for k in 0..band_len {
                    let tile_y0 = (band_ty0 + k) * TILE_SIDE;
                    let tile_y1 = (tile_y0 + TILE_SIDE).min(ny);
                    let tw = &mut tile_work[..tile_y1 - tile_y0];
                    let row = &mut r0_chunk[base + tile_y0..base + tile_y1];
                    let sup_tile = sup_chunk.map(|s| &s[base + tile_y0..base + tile_y1]);
                    let (mut w_mx, mut w_mn) = (f64::NEG_INFINITY, f64::INFINITY);
                    let (mut r0_mx, mut r0_mn) = (f64::NEG_INFINITY, f64::INFINITY);
                    let sub_y0 = low[1].max(tile_y0);
                    let sub_y1 = (high[1] + 1).min(tile_y1);
                    if active_x {
                        let pre = sub_y0 - tile_y0;
                        let mid = sub_y1 - tile_y0;
                        let src_off = src_row + (sub_y0 - low[1]);
                        for (dst, &kv) in row[pre..mid].iter_mut().zip(&k00[src_off..]) {
                            *dst -= s0 * kv;
                        }
                    }
                    match sup_tile {
                        None => {
                            if TRACK_R0 {
                                scan_col_minmax_unmasked(row, &mut r0_mx, &mut r0_mn);
                                rb[k].merge_col_unmasked(x, tile_y0, row, r0_mx, r0_mn);
                            }
                            for (dst, &a0) in tw.iter_mut().zip(row.iter()) {
                                let w = (inv0 * a0) * a0;
                                *dst = w;
                                if w > w_mx {
                                    w_mx = w;
                                }
                                if w < w_mn {
                                    w_mn = w;
                                }
                            }
                            wb[k].merge_col_unmasked(x, tile_y0, tw, w_mx, w_mn);
                        }
                        Some(sup) => {
                            if TRACK_R0 {
                                scan_col_minmax_masked(row, sup, &mut r0_mx, &mut r0_mn);
                                rb[k].merge_col_masked(x, tile_y0, row, sup, r0_mx, r0_mn);
                            }
                            for ((dst, &a0), &s) in tw.iter_mut().zip(row.iter()).zip(sup) {
                                if !s {
                                    continue;
                                }
                                let w = (inv0 * a0) * a0;
                                *dst = w;
                                if w > w_mx {
                                    w_mx = w;
                                }
                                if w < w_mn {
                                    w_mn = w;
                                }
                            }
                            wb[k].merge_col_masked(x, tile_y0, tw, sup, w_mx, w_mn);
                        }
                    }
                }
            }
            let row_tiles = &mut w_tiles[tx_local * tiles_y..(tx_local + 1) * tiles_y];
            flush_band(wb, row_tiles, shape, band_ty0);
            if TRACK_R0 && let Some(ref mut rt) = r0_tiles {
                let r0_row = &mut rt[tx_local * tiles_y..(tx_local + 1) * tiles_y];
                flush_band(rb, r0_row, shape, band_ty0);
            }
            band_ty0 += band_len;
        }
    }
}
