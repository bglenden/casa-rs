// SPDX-License-Identifier: LGPL-3.0-or-later
//! Single-scope Rayon strip dispatch for [`crate::Taylor`] fused
//! subtract+solve+extrema and initial evaluation passes.

use crate::patch::PARALLEL_AREA_THRESHOLD;
use crate::plane::{PlaneShape, Support, TILE_SIDE, TileExtrema};
use crate::scales::active_lanes;
use crate::taylor::TaylorPrepared;
use crate::taylor_extrema::{TAYLOR_TILE_SIDE, TaylorExtremaF32};
use crate::taylor_f64::{eval_scale_strip_f64, sub_only_scale_cols_f64, sub_solve_strip1_f64};
use crate::taylor_window::{
    eval_rhs0_strip_f32, eval_scale_strip_f32, sub_only_scale_cols_f32,
    sub_solve_strip_generic_f32, sub_solve_strip2_f32, sub_solve_strip3_f32,
};

pub(crate) fn build_rhs0_extrema_f32(
    shape: PlaneShape,
    r0: &[f32],
    mask0: &Support,
    lanes: usize,
) -> TaylorExtremaF32 {
    let mut cache = TaylorExtremaF32::unpopulated(shape, mask0);
    if shape.is_empty() || mask0.is_empty() {
        return cache;
    }
    let tx_count = shape.nx.div_ceil(TAYLOR_TILE_SIDE);
    let unmasked = mask0.count() == shape.len();
    let sup_slice = (!unmasked).then_some(mask0.as_slice());
    let tiles_y = cache.tiles_y();
    let active = active_lanes(lanes, tx_count);
    if shape.len() >= PARALLEL_AREA_THRESHOLD && active > 1 {
        let strip_tx = tx_count.div_ceil(active);
        let (mut rem_tiles, mut rem_cb) = cache.strip_mut(0, tx_count - 1);
        rayon::in_place_scope(|scope| {
            let mut s_tx0 = 0;
            while s_tx0 < tx_count {
                let s_tx1 = (s_tx0 + strip_tx - 1).min(tx_count - 1);
                let col_len = s_tx1 - s_tx0 + 1;
                let (t_chunk, t_rest) = rem_tiles.split_at_mut(col_len * tiles_y);
                let (cb_chunk, cb_rest) = rem_cb.split_at_mut(col_len);
                rem_tiles = t_rest;
                rem_cb = cb_rest;
                let stx0 = s_tx0;
                scope.spawn(move |_| {
                    eval_rhs0_strip_f32(
                        shape, stx0, s_tx1, r0, sup_slice, t_chunk, cb_chunk, tiles_y,
                    );
                });
                s_tx0 = s_tx1 + 1;
            }
        });
    } else {
        let (tiles, col_best) = cache.strip_mut(0, tx_count - 1);
        eval_rhs0_strip_f32(
            shape,
            0,
            tx_count - 1,
            r0,
            sup_slice,
            tiles,
            col_best,
            tiles_y,
        );
    }
    cache
}

pub(crate) fn eval_all_f32(
    shape: PlaneShape,
    terms: usize,
    prepared: &TaylorPrepared,
    rhs: &[Vec<f32>],
    work: &mut [TaylorExtremaF32],
    masks: &[Support],
    lanes: usize,
) {
    let scales = prepared.scales();
    let tx_count = shape.nx.div_ceil(TAYLOR_TILE_SIDE);
    let active = active_lanes(lanes, scales.saturating_mul(tx_count));
    if scales.saturating_mul(shape.len()) >= PARALLEL_AREA_THRESHOLD && active > 1 {
        let strips = (2 * active).div_ceil(scales).clamp(1, tx_count);
        let strip_tx = tx_count.div_ceil(strips);
        rayon::in_place_scope(|scope| {
            for (scale, (scale_rhs, extrema)) in
                rhs.chunks_exact(terms).zip(work.iter_mut()).enumerate()
            {
                let support = &masks[scale];
                if support.is_empty() {
                    extrema.fill_empty_window([0, 0], [shape.nx - 1, shape.ny - 1]);
                    continue;
                }
                let unmasked = support.count() == shape.len();
                let sup_slice = (!unmasked).then_some(support.as_slice());
                let inv_f = prepared.inverse_f32[scale].as_slice();
                let tiles_y = extrema.tiles_y();
                let (mut rem_tiles, mut rem_col_best) = extrema.strip_mut(0, tx_count - 1);
                let mut s_tx0 = 0;
                while s_tx0 < tx_count {
                    let s_tx1 = (s_tx0 + strip_tx - 1).min(tx_count - 1);
                    let col_len = s_tx1 - s_tx0 + 1;
                    let (t_chunk, t_rest) = rem_tiles.split_at_mut(col_len * tiles_y);
                    let (cb_chunk, cb_rest) = rem_col_best.split_at_mut(col_len);
                    rem_tiles = t_rest;
                    rem_col_best = cb_rest;
                    let stx0 = s_tx0;
                    scope.spawn(move |_| {
                        eval_scale_strip_f32::<false>(
                            shape, terms, stx0, s_tx1, scale_rhs, sup_slice, inv_f, t_chunk,
                            cb_chunk, None, tiles_y,
                        );
                    });
                    s_tx0 = s_tx1 + 1;
                }
            }
        });
    } else {
        for (scale, (scale_rhs, extrema)) in
            rhs.chunks_exact(terms).zip(work.iter_mut()).enumerate()
        {
            let support = &masks[scale];
            if support.is_empty() {
                extrema.fill_empty_window([0, 0], [shape.nx - 1, shape.ny - 1]);
                continue;
            }
            let unmasked = support.count() == shape.len();
            let sup_slice = (!unmasked).then_some(support.as_slice());
            let inv_f = prepared.inverse_f32[scale].as_slice();
            let tiles_y = extrema.tiles_y();
            let (tiles, col_best) = extrema.strip_mut(0, tx_count - 1);
            eval_scale_strip_f32::<false>(
                shape,
                terms,
                0,
                tx_count - 1,
                scale_rhs,
                sup_slice,
                inv_f,
                tiles,
                col_best,
                None,
                tiles_y,
            );
        }
    }
}

pub(crate) fn eval_all_f64(
    shape: PlaneShape,
    prepared: &TaylorPrepared,
    rhs: &[Vec<f64>],
    work: &mut [TileExtrema],
    masks: &[Support],
    lanes: usize,
) {
    let scales = prepared.scales();
    let tx_count = shape.nx.div_ceil(TILE_SIDE);
    let active = active_lanes(lanes, scales.saturating_mul(tx_count));
    if scales.saturating_mul(shape.len()) >= PARALLEL_AREA_THRESHOLD && active > 1 {
        let strips = (2 * active).div_ceil(scales).clamp(1, tx_count);
        let strip_tx = tx_count.div_ceil(strips);
        rayon::in_place_scope(|scope| {
            for (scale, (r0, extrema)) in rhs.iter().zip(work.iter_mut()).enumerate() {
                let support = &masks[scale];
                if support.is_empty() {
                    extrema.fill_empty_window([0, 0], [shape.nx - 1, shape.ny - 1]);
                    continue;
                }
                let unmasked = support.count() == shape.len();
                let sup_slice = (!unmasked).then_some(support.as_slice());
                let inv0 = prepared.inverse[scale][0];
                let tiles_y = extrema.tiles_y();
                let mut rem_tiles = extrema.tile_strip_mut(0, tx_count - 1);
                let mut s_tx0 = 0;
                while s_tx0 < tx_count {
                    let s_tx1 = (s_tx0 + strip_tx - 1).min(tx_count - 1);
                    let (t_chunk, t_rest) = rem_tiles.split_at_mut((s_tx1 - s_tx0 + 1) * tiles_y);
                    rem_tiles = t_rest;
                    let stx0 = s_tx0;
                    scope.spawn(move |_| {
                        eval_scale_strip_f64(
                            shape, stx0, s_tx1, r0, sup_slice, inv0, t_chunk, tiles_y,
                        );
                    });
                    s_tx0 = s_tx1 + 1;
                }
            }
        });
    } else {
        for (scale, (r0, extrema)) in rhs.iter().zip(work.iter_mut()).enumerate() {
            let support = &masks[scale];
            if support.is_empty() {
                extrema.fill_empty_window([0, 0], [shape.nx - 1, shape.ny - 1]);
                continue;
            }
            let unmasked = support.count() == shape.len();
            let sup_slice = (!unmasked).then_some(support.as_slice());
            let tiles_y = extrema.tiles_y();
            eval_scale_strip_f64(
                shape,
                0,
                tx_count - 1,
                r0,
                sup_slice,
                prepared.inverse[scale][0],
                extrema.tile_strip_mut(0, tx_count - 1),
                tiles_y,
            );
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn sub_solve_scale_f32<'scope>(
    scope: Option<&rayon::Scope<'scope>>,
    shape: PlaneShape,
    terms: usize,
    prepared: &'scope TaylorPrepared,
    hessian: &'scope [Vec<f32>],
    scale_rhs: &'scope mut [Vec<f32>],
    extrema: &'scope mut TaylorExtremaF32,
    r0_ext_slot: Option<&'scope mut TaylorExtremaF32>,
    support: &'scope Support,
    generic_rows: &'scope [Vec<&'scope [f32]>],
    scaled_coeffs: &'scope [f32],
    other: usize,
    win_scale: usize,
    low: [usize; 2],
    high: [usize; 2],
    sx0: usize,
    sy0: usize,
    tx0: usize,
    tx1: usize,
    strip_tx: usize,
    strips: usize,
    use_par: bool,
) {
    let ny = shape.ny;
    let x_count = high[0] - low[0] + 1;
    let y_len = high[1] - low[1] + 1;
    let patch_ny = prepared.patch;
    let inv_f = prepared.inverse_f32[other].as_slice();
    if support.is_empty() {
        extrema.fill_empty_window(low, high);
        if let Some(r0e) = r0_ext_slot {
            r0e.fill_empty_window(low, high);
        }
        let block_cols = if use_par {
            x_count.div_ceil(strips)
        } else {
            x_count
        };
        for (t1, plane) in scale_rhs.iter_mut().enumerate() {
            let srcs: Vec<(&[f32], f32)> = (0..terms)
                .map(|t2| {
                    (
                        hessian[prepared.hessian_index(t1, t2, other, win_scale)].as_slice(),
                        scaled_coeffs[t2],
                    )
                })
                .collect();
            let mut rem = &mut plane[low[0] * ny..(low[0] + x_count) * ny];
            let mut c = low[0];
            while !rem.is_empty() {
                let take_cols = block_cols.min(rem.len() / ny);
                let (chunk, rest) = rem.split_at_mut(take_cols * ny);
                rem = rest;
                let cs = c;
                c += take_cols;
                if let Some(sc) = scope {
                    let s = srcs.clone();
                    sc.spawn(move |_| {
                        sub_only_scale_cols_f32(chunk, ny, patch_ny, low, y_len, sx0, sy0, cs, &s);
                    });
                } else {
                    sub_only_scale_cols_f32(chunk, ny, patch_ny, low, y_len, sx0, sy0, cs, &srcs);
                }
            }
        }
        return;
    }
    let unmasked = support.count() == shape.len();
    let sup_slice = support.as_slice();
    let tiles_y = extrema.tiles_y();
    let (rem_wt, rem_wcb) = extrema.strip_mut(tx0, tx1);
    let rem_r0 = r0_ext_slot.map(|e| e.strip_mut(tx0, tx1));
    match terms {
        2 => sub_solve_scale_2_f32(
            scope,
            shape,
            prepared,
            hessian,
            scale_rhs,
            sup_slice,
            unmasked,
            inv_f,
            scaled_coeffs,
            other,
            win_scale,
            low,
            high,
            sx0,
            sy0,
            tx0,
            tx1,
            strip_tx,
            tiles_y,
            rem_wt,
            rem_wcb,
            rem_r0,
        ),
        3 => sub_solve_scale_3_f32(
            scope,
            shape,
            prepared,
            hessian,
            scale_rhs,
            sup_slice,
            unmasked,
            inv_f,
            scaled_coeffs,
            other,
            win_scale,
            low,
            high,
            sx0,
            sy0,
            tx0,
            tx1,
            strip_tx,
            tiles_y,
            rem_wt,
            rem_wcb,
            rem_r0,
        ),
        _ => sub_solve_scale_generic_f32(
            scope,
            shape,
            terms,
            patch_ny,
            scale_rhs,
            sup_slice,
            unmasked,
            generic_rows,
            scaled_coeffs,
            inv_f,
            low,
            high,
            sx0,
            sy0,
            tx0,
            tx1,
            strip_tx,
            tiles_y,
            rem_wt,
            rem_wcb,
            rem_r0,
        ),
    }
}

#[allow(clippy::too_many_arguments)]
fn sub_solve_scale_2_f32<'scope>(
    scope: Option<&rayon::Scope<'scope>>,
    shape: PlaneShape,
    prepared: &'scope TaylorPrepared,
    hessian: &'scope [Vec<f32>],
    scale_rhs: &'scope mut [Vec<f32>],
    sup_slice: &'scope [bool],
    unmasked: bool,
    inv_f: &'scope [f32],
    scaled_coeffs: &'scope [f32],
    other: usize,
    win_scale: usize,
    low: [usize; 2],
    high: [usize; 2],
    sx0: usize,
    sy0: usize,
    tx0: usize,
    tx1: usize,
    strip_tx: usize,
    tiles_y: usize,
    mut rem_wt: &'scope mut [crate::taylor_extrema::TileSummaryF32],
    mut rem_wcb: &'scope mut [crate::taylor_extrema::TileSummaryF32],
    mut rem_r0: Option<(
        &'scope mut [crate::taylor_extrema::TileSummaryF32],
        &'scope mut [crate::taylor_extrema::TileSummaryF32],
    )>,
) {
    let ny = shape.ny;
    let x_start = tx0 * TAYLOR_TILE_SIDE;
    let x_end = ((tx1 + 1) * TAYLOR_TILE_SIDE).min(shape.nx);
    let patch_ny = prepared.patch;
    let k00 = hessian[prepared.hessian_index(0, 0, other, win_scale)].as_slice();
    let k01 = hessian[prepared.hessian_index(0, 1, other, win_scale)].as_slice();
    let k11 = hessian[prepared.hessian_index(1, 1, other, win_scale)].as_slice();
    let inv = [inv_f[0], inv_f[1], inv_f[2], inv_f[3]];
    let (s0, s1) = (scaled_coeffs[0], scaled_coeffs[1]);
    let [r0, r1] = scale_rhs else { unreachable!() };
    let mut rem_r0_p = &mut r0[x_start * ny..x_end * ny];
    let mut rem_r1_p = &mut r1[x_start * ny..x_end * ny];
    let mut s_tx0 = tx0;
    while s_tx0 <= tx1 {
        let s_tx1 = (s_tx0 + strip_tx - 1).min(tx1);
        let s_x_start = s_tx0 * TAYLOR_TILE_SIDE;
        let s_x_end = ((s_tx1 + 1) * TAYLOR_TILE_SIDE).min(shape.nx);
        let p_len = (s_x_end - s_x_start) * ny;
        let col_len = s_tx1 - s_tx0 + 1;
        let (c0, rest0) = rem_r0_p.split_at_mut(p_len);
        let (c1, rest1) = rem_r1_p.split_at_mut(p_len);
        rem_r0_p = rest0;
        rem_r1_p = rest1;
        let (wt, wt_rest) = rem_wt.split_at_mut(col_len * tiles_y);
        let (wcb, wcb_rest) = rem_wcb.split_at_mut(col_len);
        rem_wt = wt_rest;
        rem_wcb = wcb_rest;
        let r0_out = rem_r0.take().map(|(rt, rcb)| {
            let (rt_c, rt_r) = rt.split_at_mut(col_len * tiles_y);
            let (rcb_c, rcb_r) = rcb.split_at_mut(col_len);
            rem_r0 = Some((rt_r, rcb_r));
            (rt_c, rcb_c)
        });
        let sup = (!unmasked).then_some(&sup_slice[s_x_start * ny..s_x_end * ny]);
        let stx0 = s_tx0;
        let f = move || {
            if other == 0 {
                sub_solve_strip2_f32::<true>(
                    shape, patch_ny, low, high, sx0, sy0, stx0, s_tx1, c0, c1, sup, k00, k01, k11,
                    s0, s1, inv, wt, wcb, r0_out, tiles_y,
                );
            } else {
                sub_solve_strip2_f32::<false>(
                    shape, patch_ny, low, high, sx0, sy0, stx0, s_tx1, c0, c1, sup, k00, k01, k11,
                    s0, s1, inv, wt, wcb, None, tiles_y,
                );
            }
        };
        if let Some(sc) = scope {
            sc.spawn(move |_| f());
        } else {
            f();
        }
        s_tx0 = s_tx1 + 1;
    }
}

#[allow(clippy::too_many_arguments)]
fn sub_solve_scale_3_f32<'scope>(
    scope: Option<&rayon::Scope<'scope>>,
    shape: PlaneShape,
    prepared: &'scope TaylorPrepared,
    hessian: &'scope [Vec<f32>],
    scale_rhs: &'scope mut [Vec<f32>],
    sup_slice: &'scope [bool],
    unmasked: bool,
    inv_f: &'scope [f32],
    scaled_coeffs: &'scope [f32],
    other: usize,
    win_scale: usize,
    low: [usize; 2],
    high: [usize; 2],
    sx0: usize,
    sy0: usize,
    tx0: usize,
    tx1: usize,
    strip_tx: usize,
    tiles_y: usize,
    mut rem_wt: &'scope mut [crate::taylor_extrema::TileSummaryF32],
    mut rem_wcb: &'scope mut [crate::taylor_extrema::TileSummaryF32],
    mut rem_r0: Option<(
        &'scope mut [crate::taylor_extrema::TileSummaryF32],
        &'scope mut [crate::taylor_extrema::TileSummaryF32],
    )>,
) {
    let ny = shape.ny;
    let x_start = tx0 * TAYLOR_TILE_SIDE;
    let x_end = ((tx1 + 1) * TAYLOR_TILE_SIDE).min(shape.nx);
    let patch_ny = prepared.patch;
    let k = [
        hessian[prepared.hessian_index(0, 0, other, win_scale)].as_slice(),
        hessian[prepared.hessian_index(0, 1, other, win_scale)].as_slice(),
        hessian[prepared.hessian_index(0, 2, other, win_scale)].as_slice(),
        hessian[prepared.hessian_index(1, 1, other, win_scale)].as_slice(),
        hessian[prepared.hessian_index(1, 2, other, win_scale)].as_slice(),
        hessian[prepared.hessian_index(2, 2, other, win_scale)].as_slice(),
    ];
    let inv = [
        inv_f[0], inv_f[1], inv_f[2], inv_f[3], inv_f[4], inv_f[5], inv_f[6], inv_f[7], inv_f[8],
    ];
    let s = [scaled_coeffs[0], scaled_coeffs[1], scaled_coeffs[2]];
    let [r0, r1, r2] = scale_rhs else {
        unreachable!()
    };
    let mut rem_r0_p = &mut r0[x_start * ny..x_end * ny];
    let mut rem_r1_p = &mut r1[x_start * ny..x_end * ny];
    let mut rem_r2_p = &mut r2[x_start * ny..x_end * ny];
    let mut s_tx0 = tx0;
    while s_tx0 <= tx1 {
        let s_tx1 = (s_tx0 + strip_tx - 1).min(tx1);
        let s_x_start = s_tx0 * TAYLOR_TILE_SIDE;
        let s_x_end = ((s_tx1 + 1) * TAYLOR_TILE_SIDE).min(shape.nx);
        let p_len = (s_x_end - s_x_start) * ny;
        let col_len = s_tx1 - s_tx0 + 1;
        let (c0, rest0) = rem_r0_p.split_at_mut(p_len);
        let (c1, rest1) = rem_r1_p.split_at_mut(p_len);
        let (c2, rest2) = rem_r2_p.split_at_mut(p_len);
        rem_r0_p = rest0;
        rem_r1_p = rest1;
        rem_r2_p = rest2;
        let (wt, wt_rest) = rem_wt.split_at_mut(col_len * tiles_y);
        let (wcb, wcb_rest) = rem_wcb.split_at_mut(col_len);
        rem_wt = wt_rest;
        rem_wcb = wcb_rest;
        let r0_out = rem_r0.take().map(|(rt, rcb)| {
            let (rt_c, rt_r) = rt.split_at_mut(col_len * tiles_y);
            let (rcb_c, rcb_r) = rcb.split_at_mut(col_len);
            rem_r0 = Some((rt_r, rcb_r));
            (rt_c, rcb_c)
        });
        let sup = (!unmasked).then_some(&sup_slice[s_x_start * ny..s_x_end * ny]);
        let stx0 = s_tx0;
        let f = move || {
            if other == 0 {
                sub_solve_strip3_f32::<true>(
                    shape, patch_ny, low, high, sx0, sy0, stx0, s_tx1, c0, c1, c2, sup, k, s, inv,
                    wt, wcb, r0_out, tiles_y,
                );
            } else {
                sub_solve_strip3_f32::<false>(
                    shape, patch_ny, low, high, sx0, sy0, stx0, s_tx1, c0, c1, c2, sup, k, s, inv,
                    wt, wcb, None, tiles_y,
                );
            }
        };
        if let Some(sc) = scope {
            sc.spawn(move |_| f());
        } else {
            f();
        }
        s_tx0 = s_tx1 + 1;
    }
}

#[allow(clippy::too_many_arguments)]
fn sub_solve_scale_generic_f32<'scope>(
    scope: Option<&rayon::Scope<'scope>>,
    shape: PlaneShape,
    terms: usize,
    patch_ny: usize,
    scale_rhs: &'scope mut [Vec<f32>],
    sup_slice: &'scope [bool],
    unmasked: bool,
    generic_rows: &'scope [Vec<&'scope [f32]>],
    scaled_coeffs: &'scope [f32],
    inv_f: &'scope [f32],
    low: [usize; 2],
    high: [usize; 2],
    sx0: usize,
    sy0: usize,
    tx0: usize,
    tx1: usize,
    strip_tx: usize,
    tiles_y: usize,
    mut rem_wt: &'scope mut [crate::taylor_extrema::TileSummaryF32],
    mut rem_wcb: &'scope mut [crate::taylor_extrema::TileSummaryF32],
    mut rem_r0: Option<(
        &'scope mut [crate::taylor_extrema::TileSummaryF32],
        &'scope mut [crate::taylor_extrema::TileSummaryF32],
    )>,
) {
    let ny = shape.ny;
    let x_start = tx0 * TAYLOR_TILE_SIDE;
    let x_end = ((tx1 + 1) * TAYLOR_TILE_SIDE).min(shape.nx);
    let mut rem_rhs: Vec<&mut [f32]> = scale_rhs
        .iter_mut()
        .map(|p| &mut p[x_start * ny..x_end * ny])
        .collect();
    let mut s_tx0 = tx0;
    while s_tx0 <= tx1 {
        let s_tx1 = (s_tx0 + strip_tx - 1).min(tx1);
        let s_x_start = s_tx0 * TAYLOR_TILE_SIDE;
        let s_x_end = ((s_tx1 + 1) * TAYLOR_TILE_SIDE).min(shape.nx);
        let p_len = (s_x_end - s_x_start) * ny;
        let col_len = s_tx1 - s_tx0 + 1;
        let mut chunk_rhs = Vec::with_capacity(terms);
        for slot in &mut rem_rhs {
            let full = std::mem::take(slot);
            let (head, tail) = full.split_at_mut(p_len);
            *slot = tail;
            chunk_rhs.push(head);
        }
        let (wt, wt_rest) = rem_wt.split_at_mut(col_len * tiles_y);
        let (wcb, wcb_rest) = rem_wcb.split_at_mut(col_len);
        rem_wt = wt_rest;
        rem_wcb = wcb_rest;
        let r0_out = rem_r0.take().map(|(rt, rcb)| {
            let (rt_c, rt_r) = rt.split_at_mut(col_len * tiles_y);
            let (rcb_c, rcb_r) = rcb.split_at_mut(col_len);
            rem_r0 = Some((rt_r, rcb_r));
            (rt_c, rcb_c)
        });
        let sup = (!unmasked).then_some(&sup_slice[s_x_start * ny..s_x_end * ny]);
        let stx0 = s_tx0;
        let f = move || {
            let mut cr = chunk_rhs;
            sub_solve_strip_generic_f32(
                shape,
                terms,
                patch_ny,
                low,
                high,
                sx0,
                sy0,
                stx0,
                s_tx1,
                &mut cr,
                sup,
                generic_rows,
                scaled_coeffs,
                inv_f,
                wt,
                wcb,
                r0_out,
                tiles_y,
            );
        };
        if let Some(sc) = scope {
            sc.spawn(move |_| f());
        } else {
            f();
        }
        s_tx0 = s_tx1 + 1;
    }
}

#[allow(clippy::too_many_arguments)]
fn dispatch_all_f32<'scope>(
    scope: Option<&rayon::Scope<'scope>>,
    shape: PlaneShape,
    terms: usize,
    prepared: &'scope TaylorPrepared,
    hessian: &'scope [Vec<f32>],
    rhs: &'scope mut [Vec<f32>],
    rhs0_ext: &'scope mut TaylorExtremaF32,
    work_ext: &'scope mut [TaylorExtremaF32],
    masks: &'scope [Support],
    generic_tables: &'scope [Vec<Vec<&'scope [f32]>>],
    scaled_coeffs: &'scope [f32],
    win_scale: usize,
    low: [usize; 2],
    high: [usize; 2],
    sx0: usize,
    sy0: usize,
    tx0: usize,
    tx1: usize,
    strip_tx: usize,
    strips: usize,
    use_par: bool,
) {
    let mut rhs0_opt = Some(rhs0_ext);
    for (other, (scale_rhs, extrema)) in rhs
        .chunks_exact_mut(terms)
        .zip(work_ext.iter_mut())
        .enumerate()
    {
        let r0_slot = if other == 0 { rhs0_opt.take() } else { None };
        let generic_rows = if terms >= 4 {
            generic_tables[other].as_slice()
        } else {
            &[]
        };
        sub_solve_scale_f32(
            scope,
            shape,
            terms,
            prepared,
            hessian,
            scale_rhs,
            extrema,
            r0_slot,
            &masks[other],
            generic_rows,
            scaled_coeffs,
            other,
            win_scale,
            low,
            high,
            sx0,
            sy0,
            tx0,
            tx1,
            strip_tx,
            strips,
            use_par,
        );
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn sub_solve_window_f32(
    shape: PlaneShape,
    terms: usize,
    prepared: &TaylorPrepared,
    hessian: &[Vec<f32>],
    rhs: &mut [Vec<f32>],
    rhs0_ext: &mut TaylorExtremaF32,
    work_ext: &mut [TaylorExtremaF32],
    masks: &[Support],
    coefficients: &[f64],
    low: [usize; 2],
    high: [usize; 2],
    sx0: usize,
    sy0: usize,
    win_scale: usize,
    gain: f64,
    lanes: usize,
) {
    let scales = prepared.scales();
    let x_count = high[0] - low[0] + 1;
    let y_len = high[1] - low[1] + 1;
    let area = x_count.saturating_mul(y_len);
    let tx0 = low[0] / TAYLOR_TILE_SIDE;
    let tx1 = high[0] / TAYLOR_TILE_SIDE;
    let tx_count = tx1 - tx0 + 1;
    let active = active_lanes(lanes, scales.saturating_mul(tx_count));
    let use_par = scales.saturating_mul(area) >= PARALLEL_AREA_THRESHOLD && active > 1;
    let strips = if use_par && tx_count > 1 && area >= 32_768 {
        (2 * active).div_ceil(scales).clamp(1, tx_count)
    } else if use_par && scales < active {
        active.div_ceil(scales).clamp(1, tx_count)
    } else {
        1
    };
    let strip_tx = tx_count.div_ceil(strips);
    let scaled_coeffs: Vec<f32> = coefficients.iter().map(|&c| (gain * c) as f32).collect();
    let generic_tables: Vec<Vec<Vec<&[f32]>>> = if terms >= 4 {
        (0..scales)
            .map(|other| {
                (0..terms)
                    .map(|t1| {
                        (0..terms)
                            .map(|t2| {
                                hessian[prepared.hessian_index(t1, t2, other, win_scale)].as_slice()
                            })
                            .collect()
                    })
                    .collect()
            })
            .collect()
    } else {
        Vec::new()
    };
    if use_par {
        rayon::in_place_scope(|scope| {
            dispatch_all_f32(
                Some(scope),
                shape,
                terms,
                prepared,
                hessian,
                rhs,
                rhs0_ext,
                work_ext,
                masks,
                &generic_tables,
                &scaled_coeffs,
                win_scale,
                low,
                high,
                sx0,
                sy0,
                tx0,
                tx1,
                strip_tx,
                strips,
                true,
            );
        });
    } else {
        dispatch_all_f32(
            None,
            shape,
            terms,
            prepared,
            hessian,
            rhs,
            rhs0_ext,
            work_ext,
            masks,
            &generic_tables,
            &scaled_coeffs,
            win_scale,
            low,
            high,
            sx0,
            sy0,
            tx0,
            tx1,
            strip_tx,
            strips,
            false,
        );
    }
}

#[allow(clippy::too_many_arguments)]
fn dispatch_all_f64<'scope>(
    scope: Option<&rayon::Scope<'scope>>,
    shape: PlaneShape,
    prepared: &'scope TaylorPrepared,
    hessian: &'scope [Vec<f64>],
    rhs: &'scope mut [Vec<f64>],
    rhs0_ext: &'scope mut TileExtrema,
    work_ext: &'scope mut [TileExtrema],
    masks: &'scope [Support],
    s0: f64,
    win_scale: usize,
    low: [usize; 2],
    high: [usize; 2],
    sx0: usize,
    sy0: usize,
    tx0: usize,
    tx1: usize,
    strip_tx: usize,
) {
    let ny = shape.ny;
    let x_count = high[0] - low[0] + 1;
    let y_len = high[1] - low[1] + 1;
    let x_start = tx0 * TILE_SIDE;
    let x_end = ((tx1 + 1) * TILE_SIDE).min(shape.nx);
    let patch_ny = prepared.patch;
    let mut rhs0_opt = Some(rhs0_ext);
    for (other, (r0, extrema)) in rhs.iter_mut().zip(work_ext.iter_mut()).enumerate() {
        let r0_ext_slot = if other == 0 { rhs0_opt.take() } else { None };
        let k00 = hessian[prepared.hessian_index(0, 0, other, win_scale)].as_slice();
        let support = &masks[other];
        if support.is_empty() {
            extrema.fill_empty_window(low, high);
            if let Some(r0e) = r0_ext_slot {
                r0e.fill_empty_window(low, high);
            }
            sub_only_scale_cols_f64(
                &mut r0[low[0] * ny..(low[0] + x_count) * ny],
                ny,
                patch_ny,
                low,
                y_len,
                sx0,
                sy0,
                low[0],
                k00,
                s0,
            );
            continue;
        }
        let inv0 = prepared.inverse[other][0];
        let unmasked = support.count() == shape.len();
        let sup_slice = support.as_slice();
        let tiles_y = extrema.tiles_y();
        let mut rem_r0_p = &mut r0[x_start * ny..x_end * ny];
        let mut rem_wt = extrema.tile_strip_mut(tx0, tx1);
        let mut rem_rt = r0_ext_slot.map(|e| e.tile_strip_mut(tx0, tx1));
        let mut s_tx0 = tx0;
        while s_tx0 <= tx1 {
            let s_tx1 = (s_tx0 + strip_tx - 1).min(tx1);
            let s_x_start = s_tx0 * TILE_SIDE;
            let s_x_end = ((s_tx1 + 1) * TILE_SIDE).min(shape.nx);
            let p_len = (s_x_end - s_x_start) * ny;
            let t_len = (s_tx1 - s_tx0 + 1) * tiles_y;
            let (c0, rest0) = rem_r0_p.split_at_mut(p_len);
            rem_r0_p = rest0;
            let (wt, wt_rest) = rem_wt.split_at_mut(t_len);
            rem_wt = wt_rest;
            let rt = rem_rt.take().map(|r| {
                let (rt_c, rt_r) = r.split_at_mut(t_len);
                rem_rt = Some(rt_r);
                rt_c
            });
            let sup = (!unmasked).then_some(&sup_slice[s_x_start * ny..s_x_end * ny]);
            let stx0 = s_tx0;
            let f = move || {
                if other == 0 {
                    sub_solve_strip1_f64::<true>(
                        shape, patch_ny, low, high, sx0, sy0, stx0, s_tx1, c0, sup, k00, s0, inv0,
                        wt, rt, tiles_y,
                    );
                } else {
                    sub_solve_strip1_f64::<false>(
                        shape, patch_ny, low, high, sx0, sy0, stx0, s_tx1, c0, sup, k00, s0, inv0,
                        wt, None, tiles_y,
                    );
                }
            };
            if let Some(sc) = scope {
                sc.spawn(move |_| f());
            } else {
                f();
            }
            s_tx0 = s_tx1 + 1;
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn sub_solve_window_f64(
    shape: PlaneShape,
    prepared: &TaylorPrepared,
    hessian: &[Vec<f64>],
    rhs: &mut [Vec<f64>],
    rhs0_ext: &mut TileExtrema,
    work_ext: &mut [TileExtrema],
    masks: &[Support],
    s0: f64,
    low: [usize; 2],
    high: [usize; 2],
    sx0: usize,
    sy0: usize,
    win_scale: usize,
    lanes: usize,
) {
    let scales = prepared.scales();
    let x_count = high[0] - low[0] + 1;
    let y_len = high[1] - low[1] + 1;
    let area = x_count.saturating_mul(y_len);
    let tx0 = low[0] / TILE_SIDE;
    let tx1 = high[0] / TILE_SIDE;
    let tx_count = tx1 - tx0 + 1;
    let active = active_lanes(lanes, scales.saturating_mul(tx_count));
    let use_par = scales.saturating_mul(area) >= PARALLEL_AREA_THRESHOLD && active > 1;
    let strips = if use_par && tx_count > 1 && area >= 32_768 {
        (2 * active).div_ceil(scales).clamp(1, tx_count)
    } else {
        1
    };
    let strip_tx = tx_count.div_ceil(strips);
    if use_par {
        rayon::in_place_scope(|scope| {
            dispatch_all_f64(
                Some(scope),
                shape,
                prepared,
                hessian,
                rhs,
                rhs0_ext,
                work_ext,
                masks,
                s0,
                win_scale,
                low,
                high,
                sx0,
                sy0,
                tx0,
                tx1,
                strip_tx,
            );
        });
    } else {
        dispatch_all_f64(
            None, shape, prepared, hessian, rhs, rhs0_ext, work_ext, masks, s0, win_scale, low,
            high, sx0, sy0, tx0, tx1, strip_tx,
        );
    }
}

#[cfg(test)]
mod tests {
    use crate::PsfSummary;
    use crate::plane::PlaneShape;
    use crate::plane::Support;
    use crate::solver::{Candidate, Delta, MinorCycleView, Next, Solver};
    use crate::taylor::{ExtremaState, HessianPlanes, RhsPlanes, Taylor, TaylorState};

    fn check_f64_parity(
        pool: &rayon::ThreadPool,
        view: &MinorCycleView<'_>,
        residuals: &[Vec<f64>],
        mask_name: &str,
    ) {
        let shape = view.shape;
        let solver = Taylor::new(1, vec![0.0, 4.0], 0.6).with_convolution_lanes(4);
        let serial = Taylor::new(1, vec![0.0, 4.0], 0.6);
        let mut ser_p = serial.prepare(view).unwrap();
        let mut par_p = solver.prepare(view).unwrap();
        let mut ser_s = serial.initialize(&mut ser_p, view, residuals, 0.0).unwrap();
        let mut par_s = solver.initialize(&mut par_p, view, residuals, 0.0).unwrap();
        let mut r1 = residuals.to_vec();
        let mut r2 = residuals.to_vec();
        let mut d1 = Delta::for_plane(1, shape.len());
        let mut d2 = Delta::for_plane(1, shape.len());
        for _ in 0..4 {
            let Next::Clean(c1) = serial.next(&mut ser_p, &mut ser_s, view, &mut r1).unwrap()
            else {
                break;
            };
            let Next::Clean(c2) = pool
                .install(|| solver.next(&mut par_p, &mut par_s, view, &mut r2))
                .unwrap()
            else {
                break;
            };
            assert_eq!(c1, c2, "terms=1 mask={mask_name}");
            serial
                .accept(&mut ser_p, &mut ser_s, view, &mut r1, c1, 0.1, &mut d1)
                .unwrap();
            pool.install(|| solver.accept(&mut par_p, &mut par_s, view, &mut r2, c2, 0.1, &mut d2))
                .unwrap();
        }
    }

    #[test]
    fn fused_f32_taylor_matches_scalar_reference_and_extrema_bit_for_bit() {
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(4)
            .build()
            .unwrap();
        let shape = PlaneShape::new(258, 259);
        let center = shape.index(129, 129);
        let full = Support::full(shape);
        let partial = Support::new(
            shape,
            (0..shape.len())
                .map(|i| {
                    let [x, y] = shape.pixel(i);
                    (x * 3 + y) % 11 != 0
                })
                .collect(),
        );
        let empty = Support::new(shape, vec![false; shape.len()]);
        for terms in [1_usize, 2, 3, 5] {
            let psfs: Vec<Vec<f64>> = (0..(2 * terms - 1))
                .map(|m| {
                    let mut p = vec![0.0; shape.len()];
                    for x in 0..shape.nx {
                        for y in 0..shape.ny {
                            let dx = x as f64 - 129.0;
                            let dy = y as f64 - 129.0;
                            let scale = 1.0 + 0.1 * m as f64;
                            p[shape.index(x, y)] = (-(dx * dx + dy * dy) / (4.0 * scale)).exp()
                                * (0.5_f64).powi(m as i32);
                        }
                    }
                    p[center] = 1.0 / (m as f64 + 1.0);
                    p
                })
                .collect();
            let summary = PsfSummary::new(&psfs[0], shape).unwrap();
            let residuals: Vec<Vec<f64>> = (0..terms)
                .map(|t| {
                    (0..shape.len())
                        .map(|i| {
                            ((((i as f64 * (0.13 + 0.07 * t as f64)).sin()) * 8.0).round()) * 0.25
                        })
                        .collect()
                })
                .collect();
            for (mask_name, support) in [("full", &full), ("partial", &partial), ("empty", &empty)]
            {
                let view = MinorCycleView {
                    shape,
                    residual: &residuals,
                    psf: &psfs,
                    summary: &summary,
                    support,
                };
                if terms == 1 {
                    check_f64_parity(&pool, &view, &residuals, mask_name);
                    continue;
                }
                let scales_vec = if terms <= 3 {
                    vec![0.0, 4.0]
                } else {
                    vec![0.0]
                };
                let solver = Taylor::new(terms, scales_vec, 0.6).with_convolution_lanes(4);
                let mut prepared = solver.prepare(&view).unwrap();
                let mut state: TaylorState = solver
                    .initialize(&mut prepared, &view, &residuals, 0.0)
                    .unwrap();
                let scales = prepared.scales();
                let mut ref_rhs = match &state.rhs {
                    RhsPlanes::F32(v) => v.clone(),
                    RhsPlanes::F64(_) => unreachable!(),
                };
                let mut res_mut = residuals.clone();
                let mut delta = Delta::for_plane(terms, shape.len());
                for it in 0..4 {
                    let Next::Clean(cand) = pool
                        .install(|| solver.next(&mut prepared, &mut state, &view, &mut res_mut))
                        .unwrap()
                    else {
                        break;
                    };
                    let Candidate::Pixel {
                        index: win_idx,
                        scale: win_scale,
                        ..
                    } = cand;
                    let coeffs = state.peak_coeffs.clone();
                    pool.install(|| {
                        solver.accept(
                            &mut prepared,
                            &mut state,
                            &view,
                            &mut res_mut,
                            cand,
                            0.1,
                            &mut delta,
                        )
                    })
                    .unwrap();
                    let half = prepared.patch / 2;
                    let patch_shape = PlaneShape::new(prepared.patch, prepared.patch);
                    if let Some((low, high)) = crate::plane::subtract_window_bounds(
                        shape,
                        patch_shape,
                        [half, half],
                        shape.pixel(win_idx),
                        [half, half],
                    ) {
                        let sx0 = half - (shape.pixel(win_idx)[0] - low[0]);
                        let sy0 = half - (shape.pixel(win_idx)[1] - low[1]);
                        let scaled: Vec<f32> = coeffs.iter().map(|&c| (0.1 * c) as f32).collect();
                        let HessianPlanes::F32(h) = &prepared.hessian else {
                            unreachable!()
                        };
                        for other in 0..scales {
                            for x in low[0]..=high[0] {
                                for y in low[1]..=high[1] {
                                    let idx = shape.index(x, y);
                                    let p_idx = (sx0 + (x - low[0])) * prepared.patch
                                        + (sy0 + (y - low[1]));
                                    for t1 in 0..terms {
                                        let mut v = ref_rhs[other * terms + t1][idx];
                                        for (t2, &sc) in scaled.iter().enumerate().take(terms) {
                                            let hi =
                                                prepared.hessian_index(t1, t2, other, win_scale);
                                            v -= sc * h[hi][p_idx];
                                        }
                                        ref_rhs[other * terms + t1][idx] = v;
                                    }
                                }
                            }
                        }
                    }
                    let got_rhs = match &state.rhs {
                        RhsPlanes::F32(v) => v,
                        RhsPlanes::F64(_) => unreachable!(),
                    };
                    for p in 0..got_rhs.len() {
                        assert!(
                            got_rhs[p]
                                .iter()
                                .zip(&ref_rhs[p])
                                .all(|(a, b)| a.to_bits() == b.to_bits()),
                            "rhs mismatch terms={terms} mask={mask_name} it={it} plane={p}"
                        );
                    }
                    let ExtremaState::F32 { rhs0, work } = &state.extrema else {
                        unreachable!()
                    };
                    let ref_r0_max = casacore_max_abs_f32(&ref_rhs[0], &state.masks[0]);
                    assert_eq!(
                        rhs0.casacore_max_abs().0,
                        ref_r0_max.0,
                        "rhs0 idx mismatch terms={terms} mask={mask_name} it={it}"
                    );
                    assert_eq!(
                        rhs0.casacore_max_abs().1.to_bits(),
                        ref_r0_max.1.to_bits(),
                        "rhs0 val mismatch terms={terms} mask={mask_name} it={it}"
                    );
                    for s in 0..scales {
                        let inv_f = &prepared.inverse_f32[s];
                        let ref_w: Vec<f32> = (0..shape.len())
                            .map(|idx| {
                                let mut w = 0.0_f32;
                                for t1 in 0..terms {
                                    let mut c = 0.0_f32;
                                    for t2 in 0..terms {
                                        c += inv_f[t1 * terms + t2] * ref_rhs[s * terms + t2][idx];
                                    }
                                    w += c * ref_rhs[s * terms + t1][idx];
                                }
                                w
                            })
                            .collect();
                        let ref_ext = casacore_max_abs_f32(&ref_w, &state.masks[s]);
                        assert_eq!(
                            work[s].casacore_max_abs().0,
                            ref_ext.0,
                            "work idx mismatch terms={terms} mask={mask_name} it={it} s={s}"
                        );
                        assert_eq!(
                            work[s].casacore_max_abs().1.to_bits(),
                            ref_ext.1.to_bits(),
                            "work val mismatch terms={terms} mask={mask_name} it={it} s={s}"
                        );
                    }
                }
            }
        }
    }

    fn casacore_max_abs_f32(values: &[f32], support: &crate::plane::Support) -> (usize, f32) {
        let shape = support.shape();
        let mut maximum = (0, f32::NEG_INFINITY);
        let mut minimum = (0, f32::INFINITY);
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
}
