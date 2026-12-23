// SPDX-License-Identifier: LGPL-3.0-or-later
//! Fused tiled Hessian subtraction, per-pixel work evaluation, and extrema
//! maintenance for [`crate::Taylor`].

use crate::extrema::{
    ExtremaStripMut, TAYLOR_BAND_TILES, TAYLOR_TILE_SIDE, TaylorExtremaF32, TileAccumulator,
    TileSummary, flush_band, scan_col_minmax_masked,
};
use crate::plane::PlaneShape;

/// Compute Taylor coefficient `t1` from one scale's RHS planes in `f32`
/// (matching CASA's `MultiTermMatrixCleaner` after inverting the Hessian in `f64`).
#[inline]
pub(crate) fn solve_term_coeff_f32(
    terms: usize,
    inverse: &[f64],
    scale_rhs: &[Vec<f32>],
    rhs_idx: usize,
    t1: usize,
) -> f64 {
    f64::from(
        (0..terms)
            .map(|t2| inverse[t1 * terms + t2] as f32 * scale_rhs[t2][rhs_idx])
            .sum::<f32>(),
    )
}

#[inline]
fn eval_work_generic_f32(terms: usize, inv: &[f32], cols: &[&mut [f32]], offset: usize) -> f32 {
    let mut work = 0.0_f32;
    for t1 in 0..terms {
        let mut coeff = 0.0_f32;
        for t2 in 0..terms {
            coeff += inv[t1 * terms + t2] * cols[t2][offset];
        }
        work += coeff * cols[t1][offset];
    }
    work
}

#[inline]
fn eval_work_generic_f32_ro(terms: usize, inv: &[f32], cols: &[&[f32]], offset: usize) -> f32 {
    let mut work = 0.0_f32;
    for t1 in 0..terms {
        let mut coeff = 0.0_f32;
        for t2 in 0..terms {
            coeff += inv[t1 * terms + t2] * cols[t2][offset];
        }
        work += coeff * cols[t1][offset];
    }
    work
}

#[inline(always)]
fn fold_minmax_f32(v: f32, mx: &mut f32, mn: &mut f32) {
    if v > *mx {
        *mx = v;
    }
    if v < *mn {
        *mn = v;
    }
}

#[cfg(not(target_arch = "aarch64"))]
#[inline(always)]
fn eval_work2_f32(r0: f32, r1: f32, inv: [f32; 4]) -> f32 {
    let c0 = (0.0_f32 + inv[0] * r0) + inv[1] * r1;
    let c1 = (0.0_f32 + inv[2] * r0) + inv[3] * r1;
    (0.0_f32 + c0 * r0) + c1 * r1
}

#[cfg(not(target_arch = "aarch64"))]
#[inline(always)]
fn eval_work3_f32(r0: f32, r1: f32, r2: f32, inv: [f32; 9]) -> f32 {
    let c0 = ((0.0_f32 + inv[0] * r0) + inv[1] * r1) + inv[2] * r2;
    let c1 = ((0.0_f32 + inv[3] * r0) + inv[4] * r1) + inv[5] * r2;
    let c2 = ((0.0_f32 + inv[6] * r0) + inv[7] * r1) + inv[8] * r2;
    ((0.0_f32 + c0 * r0) + c1 * r1) + c2 * r2
}

#[inline]
fn scan_col_minmax_unmasked_f32(row: &[f32], mx: &mut f32, mn: &mut f32) {
    #[cfg(target_arch = "aarch64")]
    crate::neon_taylor::scan_col_minmax_unmasked_f32(row, mx, mn);
    #[cfg(target_arch = "x86_64")]
    if crate::avx2_taylor::has_avx2_fma() {
        // SAFETY: AVX2+FMA verified immediately above.
        unsafe { crate::avx2_taylor::scan_col_minmax_unmasked_f32(row, mx, mn) };
        return;
    }
    #[cfg(not(target_arch = "aarch64"))]
    for &value in row {
        fold_minmax_f32(value, mx, mn);
    }
}

#[inline]
fn sub_only_segment_f32(dst: &mut [f32], sources: &[(&[f32], f32)], src_offset: usize) {
    let len = dst.len();
    match *sources {
        [(k0, s0)] => {
            let k0 = &k0[src_offset..src_offset + len];
            #[cfg(target_arch = "aarch64")]
            crate::neon_taylor::sub1_f32(dst, k0, s0);
            #[cfg(target_arch = "x86_64")]
            if crate::avx2_taylor::has_avx2_fma() {
                // SAFETY: AVX2+FMA verified immediately above.
                unsafe { crate::avx2_taylor::sub1_f32(dst, k0, s0) };
                return;
            }
            #[cfg(not(target_arch = "aarch64"))]
            for (d, &a) in dst.iter_mut().zip(k0) {
                *d -= s0 * a;
            }
        }
        [(k0, s0), (k1, s1)] => {
            let k0 = &k0[src_offset..src_offset + len];
            let k1 = &k1[src_offset..src_offset + len];
            #[cfg(target_arch = "aarch64")]
            crate::neon_taylor::sub2_f32(dst, k0, s0, k1, s1);
            #[cfg(target_arch = "x86_64")]
            if crate::avx2_taylor::has_avx2_fma() {
                // SAFETY: AVX2+FMA verified immediately above.
                unsafe { crate::avx2_taylor::sub2_f32(dst, k0, s0, k1, s1) };
                return;
            }
            #[cfg(not(target_arch = "aarch64"))]
            for ((d, &a), &b) in dst.iter_mut().zip(k0).zip(k1) {
                *d = *d - s0 * a - s1 * b;
            }
        }
        [(k0, s0), (k1, s1), (k2, s2)] => {
            let k0 = &k0[src_offset..src_offset + len];
            let k1 = &k1[src_offset..src_offset + len];
            let k2 = &k2[src_offset..src_offset + len];
            #[cfg(target_arch = "aarch64")]
            crate::neon_taylor::sub3_f32(dst, k0, s0, k1, s1, k2, s2);
            #[cfg(target_arch = "x86_64")]
            if crate::avx2_taylor::has_avx2_fma() {
                // SAFETY: AVX2+FMA verified immediately above.
                unsafe { crate::avx2_taylor::sub3_f32(dst, k0, s0, k1, s1, k2, s2) };
                return;
            }
            #[cfg(not(target_arch = "aarch64"))]
            for (((d, &a), &b), &c) in dst.iter_mut().zip(k0).zip(k1).zip(k2) {
                *d = *d - s0 * a - s1 * b - s2 * c;
            }
        }
        _ => {
            for (i, d) in dst.iter_mut().enumerate() {
                let mut val = *d;
                for &(k, s) in sources {
                    val -= s * k[src_offset + i];
                }
                *d = val;
            }
        }
    }
}

/// Subtract Hessian patches from one `f32` term plane strip without updating extrema.
#[allow(clippy::too_many_arguments)]
pub(crate) fn sub_only_scale_cols_f32(
    dst_block: &mut [f32],
    col_stride: usize,
    src_stride: usize,
    low: [usize; 2],
    y_len: usize,
    sx0: usize,
    sy0: usize,
    col_start: usize,
    sources: &[(&[f32], f32)],
) {
    let cols = dst_block.len() / col_stride;
    let ty = low[1];
    let sx_base = sx0 + (col_start - low[0]);
    for col in 0..cols {
        let row = &mut dst_block[col * col_stride + ty..][..y_len];
        sub_only_segment_f32(row, sources, (sx_base + col) * src_stride + sy0);
    }
}

#[inline]
#[allow(clippy::too_many_arguments)]
fn eval_2_col_f32<const TRACK_R0: bool>(
    r0: &[f32],
    r1: &[f32],
    sup: Option<&[bool]>,
    inv: [f32; 4],
    work_out: &mut [f32],
    w_mx: &mut f32,
    w_mn: &mut f32,
    r0_mx: &mut f32,
    r0_mn: &mut f32,
) {
    match sup {
        None => {
            #[cfg(target_arch = "aarch64")]
            crate::neon_taylor::taylor2_eval_unmasked_col::<TRACK_R0>(
                r0, r1, inv, work_out, w_mx, w_mn, r0_mx, r0_mn,
            );
            #[cfg(target_arch = "x86_64")]
            if crate::avx2_taylor::has_avx2_fma() {
                // SAFETY: AVX2+FMA verified immediately above.
                unsafe {
                    crate::avx2_taylor::taylor2_eval_unmasked_col::<TRACK_R0>(
                        r0, r1, inv, work_out, w_mx, w_mn, r0_mx, r0_mn,
                    );
                }
                return;
            }
            #[cfg(not(target_arch = "aarch64"))]
            for i in 0..work_out.len() {
                if TRACK_R0 {
                    fold_minmax_f32(r0[i], r0_mx, r0_mn);
                }
                let w = eval_work2_f32(r0[i], r1[i], inv);
                work_out[i] = w;
                fold_minmax_f32(w, w_mx, w_mn);
            }
        }
        Some(s) => {
            #[cfg(target_arch = "aarch64")]
            crate::neon_taylor::taylor2_eval_masked_col::<TRACK_R0>(
                r0, r1, s, inv, work_out, w_mx, w_mn, r0_mx, r0_mn,
            );
            #[cfg(target_arch = "x86_64")]
            if crate::avx2_taylor::has_avx2_fma() {
                // SAFETY: AVX2+FMA verified immediately above.
                unsafe {
                    crate::avx2_taylor::taylor2_eval_masked_col::<TRACK_R0>(
                        r0, r1, s, inv, work_out, w_mx, w_mn, r0_mx, r0_mn,
                    );
                }
                return;
            }
            #[cfg(not(target_arch = "aarch64"))]
            for i in 0..work_out.len() {
                if !s[i] {
                    continue;
                }
                if TRACK_R0 {
                    fold_minmax_f32(r0[i], r0_mx, r0_mn);
                }
                let w = eval_work2_f32(r0[i], r1[i], inv);
                work_out[i] = w;
                fold_minmax_f32(w, w_mx, w_mn);
            }
        }
    }
}

#[inline]
#[allow(clippy::too_many_arguments)]
fn sub_solve_2_col_f32<const TRACK_R0: bool>(
    r0: &mut [f32],
    r1: &mut [f32],
    sup: Option<&[bool]>,
    k00: &[f32],
    k01: &[f32],
    k11: &[f32],
    s0: f32,
    s1: f32,
    inv: [f32; 4],
    work_out: &mut [f32],
    w_mx: &mut f32,
    w_mn: &mut f32,
    r0_mx: &mut f32,
    r0_mn: &mut f32,
) {
    match sup {
        None => {
            #[cfg(target_arch = "aarch64")]
            crate::neon_taylor::taylor2_sub_solve_unmasked_col::<TRACK_R0>(
                r0, r1, k00, k01, k11, s0, s1, inv, work_out, w_mx, w_mn, r0_mx, r0_mn,
            );
            #[cfg(target_arch = "x86_64")]
            if crate::avx2_taylor::has_avx2_fma() {
                // SAFETY: AVX2+FMA verified immediately above.
                unsafe {
                    crate::avx2_taylor::taylor2_sub_solve_unmasked_col::<TRACK_R0>(
                        r0, r1, k00, k01, k11, s0, s1, inv, work_out, w_mx, w_mn, r0_mx, r0_mn,
                    );
                }
                return;
            }
            #[cfg(not(target_arch = "aarch64"))]
            for i in 0..work_out.len() {
                let nr0 = r0[i] - s0 * k00[i] - s1 * k01[i];
                let nr1 = r1[i] - s0 * k01[i] - s1 * k11[i];
                r0[i] = nr0;
                r1[i] = nr1;
                if TRACK_R0 {
                    fold_minmax_f32(nr0, r0_mx, r0_mn);
                }
                let w = eval_work2_f32(nr0, nr1, inv);
                work_out[i] = w;
                fold_minmax_f32(w, w_mx, w_mn);
            }
        }
        Some(s) => {
            #[cfg(target_arch = "aarch64")]
            crate::neon_taylor::taylor2_sub_solve_masked_col::<TRACK_R0>(
                r0, r1, s, k00, k01, k11, s0, s1, inv, work_out, w_mx, w_mn, r0_mx, r0_mn,
            );
            #[cfg(target_arch = "x86_64")]
            if crate::avx2_taylor::has_avx2_fma() {
                // SAFETY: AVX2+FMA verified immediately above.
                unsafe {
                    crate::avx2_taylor::taylor2_sub_solve_masked_col::<TRACK_R0>(
                        r0, r1, s, k00, k01, k11, s0, s1, inv, work_out, w_mx, w_mn, r0_mx, r0_mn,
                    );
                }
                return;
            }
            #[cfg(not(target_arch = "aarch64"))]
            for i in 0..work_out.len() {
                let nr0 = r0[i] - s0 * k00[i] - s1 * k01[i];
                let nr1 = r1[i] - s0 * k01[i] - s1 * k11[i];
                r0[i] = nr0;
                r1[i] = nr1;
                if !s[i] {
                    continue;
                }
                if TRACK_R0 {
                    fold_minmax_f32(nr0, r0_mx, r0_mn);
                }
                let w = eval_work2_f32(nr0, nr1, inv);
                work_out[i] = w;
                fold_minmax_f32(w, w_mx, w_mn);
            }
        }
    }
}

#[inline]
#[allow(clippy::too_many_arguments)]
fn eval_3_col_f32<const TRACK_R0: bool>(
    r0: &[f32],
    r1: &[f32],
    r2: &[f32],
    sup: Option<&[bool]>,
    inv: [f32; 9],
    work_out: &mut [f32],
    w_mx: &mut f32,
    w_mn: &mut f32,
    r0_mx: &mut f32,
    r0_mn: &mut f32,
) {
    match sup {
        None => {
            #[cfg(target_arch = "aarch64")]
            crate::neon_taylor::taylor3_eval_unmasked_col::<TRACK_R0>(
                r0, r1, r2, inv, work_out, w_mx, w_mn, r0_mx, r0_mn,
            );
            #[cfg(target_arch = "x86_64")]
            if crate::avx2_taylor::has_avx2_fma() {
                // SAFETY: AVX2+FMA verified immediately above.
                unsafe {
                    crate::avx2_taylor::taylor3_eval_unmasked_col::<TRACK_R0>(
                        r0, r1, r2, inv, work_out, w_mx, w_mn, r0_mx, r0_mn,
                    );
                }
                return;
            }
            #[cfg(not(target_arch = "aarch64"))]
            for i in 0..work_out.len() {
                if TRACK_R0 {
                    fold_minmax_f32(r0[i], r0_mx, r0_mn);
                }
                let w = eval_work3_f32(r0[i], r1[i], r2[i], inv);
                work_out[i] = w;
                fold_minmax_f32(w, w_mx, w_mn);
            }
        }
        Some(s) => {
            #[cfg(target_arch = "aarch64")]
            crate::neon_taylor::taylor3_eval_masked_col::<TRACK_R0>(
                r0, r1, r2, s, inv, work_out, w_mx, w_mn, r0_mx, r0_mn,
            );
            #[cfg(target_arch = "x86_64")]
            if crate::avx2_taylor::has_avx2_fma() {
                // SAFETY: AVX2+FMA verified immediately above.
                unsafe {
                    crate::avx2_taylor::taylor3_eval_masked_col::<TRACK_R0>(
                        r0, r1, r2, s, inv, work_out, w_mx, w_mn, r0_mx, r0_mn,
                    );
                }
                return;
            }
            #[cfg(not(target_arch = "aarch64"))]
            for i in 0..work_out.len() {
                if !s[i] {
                    continue;
                }
                if TRACK_R0 {
                    fold_minmax_f32(r0[i], r0_mx, r0_mn);
                }
                let w = eval_work3_f32(r0[i], r1[i], r2[i], inv);
                work_out[i] = w;
                fold_minmax_f32(w, w_mx, w_mn);
            }
        }
    }
}

#[inline]
#[allow(clippy::too_many_arguments)]
fn sub_solve_3_col_f32<const TRACK_R0: bool>(
    r0: &mut [f32],
    r1: &mut [f32],
    r2: &mut [f32],
    sup: Option<&[bool]>,
    k: [&[f32]; 6],
    s: [f32; 3],
    inv: [f32; 9],
    work_out: &mut [f32],
    w_mx: &mut f32,
    w_mn: &mut f32,
    r0_mx: &mut f32,
    r0_mn: &mut f32,
) {
    match sup {
        None => {
            #[cfg(target_arch = "aarch64")]
            crate::neon_taylor::taylor3_sub_solve_unmasked_col::<TRACK_R0>(
                r0, r1, r2, k, s, inv, work_out, w_mx, w_mn, r0_mx, r0_mn,
            );
            #[cfg(target_arch = "x86_64")]
            if crate::avx2_taylor::has_avx2_fma() {
                // SAFETY: AVX2+FMA verified immediately above.
                unsafe {
                    crate::avx2_taylor::taylor3_sub_solve_unmasked_col::<TRACK_R0>(
                        r0, r1, r2, k, s, inv, work_out, w_mx, w_mn, r0_mx, r0_mn,
                    );
                }
                return;
            }
            #[cfg(not(target_arch = "aarch64"))]
            for i in 0..work_out.len() {
                let nr0 = r0[i] - s[0] * k[0][i] - s[1] * k[1][i] - s[2] * k[2][i];
                let nr1 = r1[i] - s[0] * k[1][i] - s[1] * k[3][i] - s[2] * k[4][i];
                let nr2 = r2[i] - s[0] * k[2][i] - s[1] * k[4][i] - s[2] * k[5][i];
                r0[i] = nr0;
                r1[i] = nr1;
                r2[i] = nr2;
                if TRACK_R0 {
                    fold_minmax_f32(nr0, r0_mx, r0_mn);
                }
                let w = eval_work3_f32(nr0, nr1, nr2, inv);
                work_out[i] = w;
                fold_minmax_f32(w, w_mx, w_mn);
            }
        }
        Some(ms) => {
            #[cfg(target_arch = "aarch64")]
            crate::neon_taylor::taylor3_sub_solve_masked_col::<TRACK_R0>(
                r0, r1, r2, ms, k, s, inv, work_out, w_mx, w_mn, r0_mx, r0_mn,
            );
            #[cfg(target_arch = "x86_64")]
            if crate::avx2_taylor::has_avx2_fma() {
                // SAFETY: AVX2+FMA verified immediately above.
                unsafe {
                    crate::avx2_taylor::taylor3_sub_solve_masked_col::<TRACK_R0>(
                        r0, r1, r2, ms, k, s, inv, work_out, w_mx, w_mn, r0_mx, r0_mn,
                    );
                }
                return;
            }
            #[cfg(not(target_arch = "aarch64"))]
            for i in 0..work_out.len() {
                let nr0 = r0[i] - s[0] * k[0][i] - s[1] * k[1][i] - s[2] * k[2][i];
                let nr1 = r1[i] - s[0] * k[1][i] - s[1] * k[3][i] - s[2] * k[4][i];
                let nr2 = r2[i] - s[0] * k[2][i] - s[1] * k[4][i] - s[2] * k[5][i];
                r0[i] = nr0;
                r1[i] = nr1;
                r2[i] = nr2;
                if !ms[i] {
                    continue;
                }
                if TRACK_R0 {
                    fold_minmax_f32(nr0, r0_mx, r0_mn);
                }
                let w = eval_work3_f32(nr0, nr1, nr2, inv);
                work_out[i] = w;
                fold_minmax_f32(w, w_mx, w_mn);
            }
        }
    }
}

#[inline]
#[allow(clippy::too_many_arguments)]
fn merge_tile_col_f32<const TRACK_R0: bool>(
    w_acc: &mut TileAccumulator<f32>,
    r0_acc: &mut TileAccumulator<f32>,
    x: usize,
    tile_y0: usize,
    tile_work: &[f32],
    r0_tile: &[f32],
    sup_tile: Option<&[bool]>,
    w_mx: f32,
    w_mn: f32,
    r0_mx: f32,
    r0_mn: f32,
) {
    match sup_tile {
        None => {
            w_acc.merge_col_unmasked(x, tile_y0, tile_work, w_mx, w_mn);
            if TRACK_R0 {
                r0_acc.merge_col_unmasked(x, tile_y0, r0_tile, r0_mx, r0_mn);
            }
        }
        Some(sup) => {
            w_acc.merge_col_masked(x, tile_y0, tile_work, sup, w_mx, w_mn);
            if TRACK_R0 {
                r0_acc.merge_col_masked(x, tile_y0, r0_tile, sup, r0_mx, r0_mn);
            }
        }
    }
}

#[cfg(target_arch = "aarch64")]
#[inline(always)]
#[allow(clippy::too_many_arguments)]
fn try_tile32_sub_solve2_f32<const TRACK_R0: bool>(
    consts: &crate::neon_taylor::Taylor2Consts,
    w_acc: &mut TileAccumulator<f32>,
    r0_acc: &mut TileAccumulator<f32>,
    x: usize,
    tile_y0: usize,
    r0: &mut [f32],
    r1: &mut [f32],
    sup_tile: Option<&[bool]>,
    k00: &[f32],
    k01: &[f32],
    k11: &[f32],
    tw: &mut [f32],
) -> bool {
    let r0a: &mut [f32; 32] = r0.try_into().unwrap();
    let r1a: &mut [f32; 32] = r1.try_into().unwrap();
    let k00a: &[f32; 32] = k00.try_into().unwrap();
    let k01a: &[f32; 32] = k01.try_into().unwrap();
    let k11a: &[f32; 32] = k11.try_into().unwrap();
    if let Some(sup) = sup_tile {
        let supa: &[bool; 32] = sup.try_into().unwrap();
        match crate::neon_taylor::mask32_class(supa) {
            crate::neon_taylor::Mask32::AllOff => {
                crate::neon_taylor::taylor2_sub_only_tile32(consts, r0a, r1a, k00a, k01a, k11a);
                return true;
            }
            crate::neon_taylor::Mask32::AllOn => {}
            crate::neon_taylor::Mask32::Mixed => return false,
        }
    }
    let (mut w_mx, mut w_mn) = (f32::NEG_INFINITY, f32::INFINITY);
    let (mut r0_mx, mut r0_mn) = (f32::NEG_INFINITY, f32::INFINITY);
    crate::neon_taylor::taylor2_sub_solve_tile32_unmasked::<TRACK_R0>(
        consts,
        r0a,
        r1a,
        k00a,
        k01a,
        k11a,
        tw.try_into().unwrap(),
        &mut w_mx,
        &mut w_mn,
        &mut r0_mx,
        &mut r0_mn,
    );
    w_acc.merge_col_unmasked(x, tile_y0, tw, w_mx, w_mn);
    if TRACK_R0 {
        r0_acc.merge_col_unmasked(x, tile_y0, r0a, r0_mx, r0_mn);
    }
    true
}

#[cfg(target_arch = "aarch64")]
#[inline(always)]
#[allow(clippy::too_many_arguments)]
fn try_tile32_eval2_f32<const TRACK_R0: bool>(
    c: &crate::neon_taylor::Taylor2Consts,
    w_acc: &mut TileAccumulator<f32>,
    r0_acc: &mut TileAccumulator<f32>,
    x: usize,
    tile_y0: usize,
    r0: &[f32],
    r1: &[f32],
    sup_tile: Option<&[bool]>,
    tw: &mut [f32],
) -> bool {
    let r0a: &[f32; 32] = r0.try_into().unwrap();
    let r1a: &[f32; 32] = r1.try_into().unwrap();
    if let Some(sup) = sup_tile {
        match crate::neon_taylor::mask32_class(sup.try_into().unwrap()) {
            crate::neon_taylor::Mask32::AllOff => return true,
            crate::neon_taylor::Mask32::AllOn => {}
            crate::neon_taylor::Mask32::Mixed => return false,
        }
    }
    let (mut w_mx, mut w_mn) = (f32::NEG_INFINITY, f32::INFINITY);
    let (mut r0_mx, mut r0_mn) = (f32::NEG_INFINITY, f32::INFINITY);
    crate::neon_taylor::taylor2_eval_tile32_unmasked::<TRACK_R0>(
        c,
        r0a,
        r1a,
        tw.try_into().unwrap(),
        &mut w_mx,
        &mut w_mn,
        &mut r0_mx,
        &mut r0_mn,
    );
    w_acc.merge_col_unmasked(x, tile_y0, tw, w_mx, w_mn);
    if TRACK_R0 {
        r0_acc.merge_col_unmasked(x, tile_y0, r0a, r0_mx, r0_mn);
    }
    true
}

#[inline]
#[allow(clippy::too_many_arguments)]
fn flush_taylor_band<const TRACK_R0: bool>(
    shape: PlaneShape,
    tx_local: usize,
    tiles_y: usize,
    band_ty0: usize,
    wb: &[TileAccumulator<f32>],
    rb: &[TileAccumulator<f32>],
    w_tiles: &mut [TileSummary<f32>],
    r0_out: &mut Option<ExtremaStripMut<'_, f32>>,
) {
    let row_tiles = &mut w_tiles[tx_local * tiles_y..(tx_local + 1) * tiles_y];
    flush_band(wb, row_tiles, shape, band_ty0);
    if TRACK_R0 && let Some((r0_tiles, _)) = r0_out.as_mut() {
        let r0_row = &mut r0_tiles[tx_local * tiles_y..(tx_local + 1) * tiles_y];
        flush_band(rb, r0_row, shape, band_ty0);
    }
}

#[inline]
#[allow(clippy::too_many_arguments)]
fn refresh_taylor_col_best<const TRACK_R0: bool>(
    shape: PlaneShape,
    tx_local: usize,
    tiles_y: usize,
    ty0: usize,
    ty1: usize,
    w_tiles: &[TileSummary<f32>],
    w_col_best: &mut [TileSummary<f32>],
    r0_out: &mut Option<ExtremaStripMut<'_, f32>>,
) {
    w_col_best[tx_local] = TaylorExtremaF32::refresh_col_best_range(
        shape,
        w_col_best[tx_local],
        &w_tiles[tx_local * tiles_y..(tx_local + 1) * tiles_y],
        ty0,
        ty1,
    );
    if TRACK_R0 && let Some((r0_tiles, r0_col_best)) = r0_out.as_mut() {
        r0_col_best[tx_local] = TaylorExtremaF32::refresh_col_best_range(
            shape,
            r0_col_best[tx_local],
            &r0_tiles[tx_local * tiles_y..(tx_local + 1) * tiles_y],
            ty0,
            ty1,
        );
    }
}

/// Fused subtract + evaluate + extrema update for a 2-term `f32` tile strip.
#[allow(clippy::too_many_arguments)]
pub(crate) fn sub_solve_strip2_f32<const TRACK_R0: bool>(
    shape: PlaneShape,
    patch_ny: usize,
    low: [usize; 2],
    high: [usize; 2],
    sx0: usize,
    sy0: usize,
    strip_tx0: usize,
    strip_tx1: usize,
    r0_chunk: &mut [f32],
    r1_chunk: &mut [f32],
    sup_chunk: Option<&[bool]>,
    k00: &[f32],
    k01: &[f32],
    k11: &[f32],
    s0: f32,
    s1: f32,
    inv: [f32; 4],
    w_tiles: &mut [TileSummary<f32>],
    w_col_best: &mut [TileSummary<f32>],
    mut r0_out: Option<ExtremaStripMut<'_, f32>>,
    tiles_y: usize,
) {
    let ny = shape.ny;
    let strip_x0 = strip_tx0 * TAYLOR_TILE_SIDE;
    let ty0 = low[1] / TAYLOR_TILE_SIDE;
    let ty1 = high[1] / TAYLOR_TILE_SIDE;
    let mut w_accs = [TileAccumulator::EMPTY; TAYLOR_BAND_TILES];
    let mut r0_accs = [TileAccumulator::EMPTY; TAYLOR_BAND_TILES];
    let mut tile_work = [0.0_f32; TAYLOR_TILE_SIDE];
    #[cfg(target_arch = "aarch64")]
    let consts = crate::neon_taylor::Taylor2Consts::new(s0, s1, inv);
    #[cfg(target_arch = "x86_64")]
    let use_avx2 = crate::avx2_taylor::has_avx2_fma();
    for tx in strip_tx0..=strip_tx1 {
        let tx_local = tx - strip_tx0;
        let tx_x0 = tx * TAYLOR_TILE_SIDE;
        let tx_x1 = (tx_x0 + TAYLOR_TILE_SIDE).min(shape.nx);
        let x_lo = low[0].max(tx_x0);
        let x_hi = (high[0] + 1).min(tx_x1);
        let mut band_ty0 = ty0;
        while band_ty0 <= ty1 {
            let band_len = (ty1 - band_ty0 + 1).min(TAYLOR_BAND_TILES);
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
                    let tile_y0 = (band_ty0 + k) * TAYLOR_TILE_SIDE;
                    let tile_y1 = (tile_y0 + TAYLOR_TILE_SIDE).min(ny);
                    let tile_len = tile_y1 - tile_y0;
                    let tw = &mut tile_work[..tile_len];
                    let sup_tile = sup_chunk.map(|s| &s[base + tile_y0..base + tile_y1]);
                    let (mut w_mx, mut w_mn) = (f32::NEG_INFINITY, f32::INFINITY);
                    let (mut r0_mx, mut r0_mn) = (f32::NEG_INFINITY, f32::INFINITY);
                    #[cfg(target_arch = "aarch64")]
                    if active_x && tile_len == 32 && tile_y0 >= low[1] && tile_y1 <= high[1] + 1 {
                        let src_off = src_row + (tile_y0 - low[1]);
                        if try_tile32_sub_solve2_f32::<TRACK_R0>(
                            &consts,
                            &mut wb[k],
                            &mut rb[k],
                            x,
                            tile_y0,
                            &mut r0_chunk[base + tile_y0..base + tile_y1],
                            &mut r1_chunk[base + tile_y0..base + tile_y1],
                            sup_tile,
                            &k00[src_off..src_off + 32],
                            &k01[src_off..src_off + 32],
                            &k11[src_off..src_off + 32],
                            tw,
                        ) {
                            continue;
                        }
                    }
                    #[cfg(target_arch = "x86_64")]
                    if use_avx2
                        && active_x
                        && tile_len == 32
                        && tile_y0 >= low[1]
                        && tile_y1 <= high[1] + 1
                    {
                        let src_off = src_row + (tile_y0 - low[1]);
                        // SAFETY: `use_avx2` verified AVX2+FMA at the top of this strip.
                        if unsafe {
                            crate::avx2_taylor::try_tile32_sub_solve2_f32::<TRACK_R0>(
                                s0,
                                s1,
                                inv,
                                &mut wb[k],
                                &mut rb[k],
                                x,
                                tile_y0,
                                &mut r0_chunk[base + tile_y0..base + tile_y1],
                                &mut r1_chunk[base + tile_y0..base + tile_y1],
                                sup_tile,
                                &k00[src_off..src_off + 32],
                                &k01[src_off..src_off + 32],
                                &k11[src_off..src_off + 32],
                                tw,
                            )
                        } {
                            continue;
                        }
                    }
                    if !active_x {
                        eval_2_col_f32::<TRACK_R0>(
                            &r0_chunk[base + tile_y0..base + tile_y1],
                            &r1_chunk[base + tile_y0..base + tile_y1],
                            sup_tile,
                            inv,
                            tw,
                            &mut w_mx,
                            &mut w_mn,
                            &mut r0_mx,
                            &mut r0_mn,
                        );
                    } else {
                        let sub_y0 = low[1].max(tile_y0);
                        let sub_y1 = (high[1] + 1).min(tile_y1);
                        let pre = sub_y0 - tile_y0;
                        let mid = sub_y1 - tile_y0;
                        if pre > 0 {
                            eval_2_col_f32::<TRACK_R0>(
                                &r0_chunk[base + tile_y0..base + sub_y0],
                                &r1_chunk[base + tile_y0..base + sub_y0],
                                sup_tile.map(|s| &s[..pre]),
                                inv,
                                &mut tw[..pre],
                                &mut w_mx,
                                &mut w_mn,
                                &mut r0_mx,
                                &mut r0_mn,
                            );
                        }
                        let src_off = src_row + (sub_y0 - low[1]);
                        let seg = mid - pre;
                        sub_solve_2_col_f32::<TRACK_R0>(
                            &mut r0_chunk[base + sub_y0..base + sub_y1],
                            &mut r1_chunk[base + sub_y0..base + sub_y1],
                            sup_tile.map(|s| &s[pre..mid]),
                            &k00[src_off..src_off + seg],
                            &k01[src_off..src_off + seg],
                            &k11[src_off..src_off + seg],
                            s0,
                            s1,
                            inv,
                            &mut tw[pre..mid],
                            &mut w_mx,
                            &mut w_mn,
                            &mut r0_mx,
                            &mut r0_mn,
                        );
                        if sub_y1 < tile_y1 {
                            eval_2_col_f32::<TRACK_R0>(
                                &r0_chunk[base + sub_y1..base + tile_y1],
                                &r1_chunk[base + sub_y1..base + tile_y1],
                                sup_tile.map(|s| &s[mid..]),
                                inv,
                                &mut tw[mid..],
                                &mut w_mx,
                                &mut w_mn,
                                &mut r0_mx,
                                &mut r0_mn,
                            );
                        }
                    }
                    merge_tile_col_f32::<TRACK_R0>(
                        &mut wb[k],
                        &mut rb[k],
                        x,
                        tile_y0,
                        tw,
                        &r0_chunk[base + tile_y0..base + tile_y1],
                        sup_tile,
                        w_mx,
                        w_mn,
                        r0_mx,
                        r0_mn,
                    );
                }
            }
            flush_taylor_band::<TRACK_R0>(
                shape,
                tx_local,
                tiles_y,
                band_ty0,
                wb,
                rb,
                w_tiles,
                &mut r0_out,
            );
            band_ty0 += band_len;
        }
        refresh_taylor_col_best::<TRACK_R0>(
            shape,
            tx_local,
            tiles_y,
            ty0,
            ty1,
            w_tiles,
            w_col_best,
            &mut r0_out,
        );
    }
}

/// Fused subtract + evaluate + extrema update for a 3-term `f32` tile strip.
#[allow(clippy::too_many_arguments)]
pub(crate) fn sub_solve_strip3_f32<const TRACK_R0: bool>(
    shape: PlaneShape,
    patch_ny: usize,
    low: [usize; 2],
    high: [usize; 2],
    sx0: usize,
    sy0: usize,
    strip_tx0: usize,
    strip_tx1: usize,
    r0_chunk: &mut [f32],
    r1_chunk: &mut [f32],
    r2_chunk: &mut [f32],
    sup_chunk: Option<&[bool]>,
    k: [&[f32]; 6],
    s: [f32; 3],
    inv: [f32; 9],
    w_tiles: &mut [TileSummary<f32>],
    w_col_best: &mut [TileSummary<f32>],
    mut r0_out: Option<ExtremaStripMut<'_, f32>>,
    tiles_y: usize,
) {
    let ny = shape.ny;
    let strip_x0 = strip_tx0 * TAYLOR_TILE_SIDE;
    let ty0 = low[1] / TAYLOR_TILE_SIDE;
    let ty1 = high[1] / TAYLOR_TILE_SIDE;
    let mut w_accs = [TileAccumulator::EMPTY; TAYLOR_BAND_TILES];
    let mut r0_accs = [TileAccumulator::EMPTY; TAYLOR_BAND_TILES];
    let mut tile_work = [0.0_f32; TAYLOR_TILE_SIDE];
    for tx in strip_tx0..=strip_tx1 {
        let tx_local = tx - strip_tx0;
        let tx_x0 = tx * TAYLOR_TILE_SIDE;
        let tx_x1 = (tx_x0 + TAYLOR_TILE_SIDE).min(shape.nx);
        let x_lo = low[0].max(tx_x0);
        let x_hi = (high[0] + 1).min(tx_x1);
        let mut band_ty0 = ty0;
        while band_ty0 <= ty1 {
            let band_len = (ty1 - band_ty0 + 1).min(TAYLOR_BAND_TILES);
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
                for k_idx in 0..band_len {
                    let tile_y0 = (band_ty0 + k_idx) * TAYLOR_TILE_SIDE;
                    let tile_y1 = (tile_y0 + TAYLOR_TILE_SIDE).min(ny);
                    let tile_len = tile_y1 - tile_y0;
                    let tw = &mut tile_work[..tile_len];
                    let sup_tile = sup_chunk.map(|ms| &ms[base + tile_y0..base + tile_y1]);
                    let (mut w_mx, mut w_mn) = (f32::NEG_INFINITY, f32::INFINITY);
                    let (mut r0_mx, mut r0_mn) = (f32::NEG_INFINITY, f32::INFINITY);
                    if !active_x {
                        eval_3_col_f32::<TRACK_R0>(
                            &r0_chunk[base + tile_y0..base + tile_y1],
                            &r1_chunk[base + tile_y0..base + tile_y1],
                            &r2_chunk[base + tile_y0..base + tile_y1],
                            sup_tile,
                            inv,
                            tw,
                            &mut w_mx,
                            &mut w_mn,
                            &mut r0_mx,
                            &mut r0_mn,
                        );
                    } else {
                        let sub_y0 = low[1].max(tile_y0);
                        let sub_y1 = (high[1] + 1).min(tile_y1);
                        let pre = sub_y0 - tile_y0;
                        let mid = sub_y1 - tile_y0;
                        if pre > 0 {
                            eval_3_col_f32::<TRACK_R0>(
                                &r0_chunk[base + tile_y0..base + sub_y0],
                                &r1_chunk[base + tile_y0..base + sub_y0],
                                &r2_chunk[base + tile_y0..base + sub_y0],
                                sup_tile.map(|ms| &ms[..pre]),
                                inv,
                                &mut tw[..pre],
                                &mut w_mx,
                                &mut w_mn,
                                &mut r0_mx,
                                &mut r0_mn,
                            );
                        }
                        let src_off = src_row + (sub_y0 - low[1]);
                        let seg = mid - pre;
                        let ks = [
                            &k[0][src_off..src_off + seg],
                            &k[1][src_off..src_off + seg],
                            &k[2][src_off..src_off + seg],
                            &k[3][src_off..src_off + seg],
                            &k[4][src_off..src_off + seg],
                            &k[5][src_off..src_off + seg],
                        ];
                        sub_solve_3_col_f32::<TRACK_R0>(
                            &mut r0_chunk[base + sub_y0..base + sub_y1],
                            &mut r1_chunk[base + sub_y0..base + sub_y1],
                            &mut r2_chunk[base + sub_y0..base + sub_y1],
                            sup_tile.map(|ms| &ms[pre..mid]),
                            ks,
                            s,
                            inv,
                            &mut tw[pre..mid],
                            &mut w_mx,
                            &mut w_mn,
                            &mut r0_mx,
                            &mut r0_mn,
                        );
                        if sub_y1 < tile_y1 {
                            eval_3_col_f32::<TRACK_R0>(
                                &r0_chunk[base + sub_y1..base + tile_y1],
                                &r1_chunk[base + sub_y1..base + tile_y1],
                                &r2_chunk[base + sub_y1..base + tile_y1],
                                sup_tile.map(|ms| &ms[mid..]),
                                inv,
                                &mut tw[mid..],
                                &mut w_mx,
                                &mut w_mn,
                                &mut r0_mx,
                                &mut r0_mn,
                            );
                        }
                    }
                    merge_tile_col_f32::<TRACK_R0>(
                        &mut wb[k_idx],
                        &mut rb[k_idx],
                        x,
                        tile_y0,
                        tw,
                        &r0_chunk[base + tile_y0..base + tile_y1],
                        sup_tile,
                        w_mx,
                        w_mn,
                        r0_mx,
                        r0_mn,
                    );
                }
            }
            flush_taylor_band::<TRACK_R0>(
                shape,
                tx_local,
                tiles_y,
                band_ty0,
                wb,
                rb,
                w_tiles,
                &mut r0_out,
            );
            band_ty0 += band_len;
        }
        refresh_taylor_col_best::<TRACK_R0>(
            shape,
            tx_local,
            tiles_y,
            ty0,
            ty1,
            w_tiles,
            w_col_best,
            &mut r0_out,
        );
    }
}

/// Fused subtract + evaluate + extrema update for arbitrary `terms >= 4` `f32` strip.
#[allow(clippy::too_many_arguments)]
pub(crate) fn sub_solve_strip_generic_f32(
    shape: PlaneShape,
    terms: usize,
    patch_ny: usize,
    low: [usize; 2],
    high: [usize; 2],
    sx0: usize,
    sy0: usize,
    strip_tx0: usize,
    strip_tx1: usize,
    rhs_chunks: &mut [&mut [f32]],
    sup_chunk: Option<&[bool]>,
    hessian_rows: &[Vec<&[f32]>],
    scaled_coeffs: &[f32],
    inv_f: &[f32],
    w_tiles: &mut [TileSummary<f32>],
    w_col_best: &mut [TileSummary<f32>],
    mut r0_out: Option<ExtremaStripMut<'_, f32>>,
    tiles_y: usize,
) {
    let ny = shape.ny;
    let strip_x0 = strip_tx0 * TAYLOR_TILE_SIDE;
    let ty0 = low[1] / TAYLOR_TILE_SIDE;
    let ty1 = high[1] / TAYLOR_TILE_SIDE;
    let mut w_accs = [TileAccumulator::EMPTY; TAYLOR_BAND_TILES];
    let mut r0_accs = [TileAccumulator::EMPTY; TAYLOR_BAND_TILES];
    let mut tile_work = [0.0_f32; TAYLOR_TILE_SIDE];
    let track_r0 = r0_out.is_some();
    for tx in strip_tx0..=strip_tx1 {
        let tx_local = tx - strip_tx0;
        let tx_x0 = tx * TAYLOR_TILE_SIDE;
        let tx_x1 = (tx_x0 + TAYLOR_TILE_SIDE).min(shape.nx);
        let x_lo = low[0].max(tx_x0);
        let x_hi = (high[0] + 1).min(tx_x1);
        let mut band_ty0 = ty0;
        while band_ty0 <= ty1 {
            let band_len = (ty1 - band_ty0 + 1).min(TAYLOR_BAND_TILES);
            let wb = &mut w_accs[..band_len];
            let rb = &mut r0_accs[..band_len];
            wb.fill(TileAccumulator::EMPTY);
            if track_r0 {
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
                for k_idx in 0..band_len {
                    let tile_y0 = (band_ty0 + k_idx) * TAYLOR_TILE_SIDE;
                    let tile_y1 = (tile_y0 + TAYLOR_TILE_SIDE).min(ny);
                    let tile_len = tile_y1 - tile_y0;
                    let tw = &mut tile_work[..tile_len];
                    let sup_tile = sup_chunk.map(|ms| &ms[base + tile_y0..base + tile_y1]);
                    let (mut w_mx, mut w_mn) = (f32::NEG_INFINITY, f32::INFINITY);
                    let (mut r0_mx, mut r0_mn) = (f32::NEG_INFINITY, f32::INFINITY);
                    let sub_y0 = low[1].max(tile_y0);
                    let sub_y1 = (high[1] + 1).min(tile_y1);
                    for dy in 0..tile_len {
                        let y = tile_y0 + dy;
                        if active_x && y >= sub_y0 && y < sub_y1 {
                            let src_idx = src_row + (y - low[1]);
                            let p_idx = base + y;
                            for t1 in 0..terms {
                                let mut v = rhs_chunks[t1][p_idx];
                                for t2 in 0..terms {
                                    v -= scaled_coeffs[t2] * hessian_rows[t1][t2][src_idx];
                                }
                                rhs_chunks[t1][p_idx] = v;
                            }
                        }
                        if sup_tile.is_none_or(|ms| ms[dy]) {
                            let p_idx = base + y;
                            if track_r0 {
                                fold_minmax_f32(rhs_chunks[0][p_idx], &mut r0_mx, &mut r0_mn);
                            }
                            let w = eval_work_generic_f32(terms, inv_f, rhs_chunks, p_idx);
                            tw[dy] = w;
                            fold_minmax_f32(w, &mut w_mx, &mut w_mn);
                        }
                    }
                    if track_r0 {
                        merge_tile_col_f32::<true>(
                            &mut wb[k_idx],
                            &mut rb[k_idx],
                            x,
                            tile_y0,
                            tw,
                            &rhs_chunks[0][base + tile_y0..base + tile_y1],
                            sup_tile,
                            w_mx,
                            w_mn,
                            r0_mx,
                            r0_mn,
                        );
                    } else {
                        merge_tile_col_f32::<false>(
                            &mut wb[k_idx],
                            &mut rb[k_idx],
                            x,
                            tile_y0,
                            tw,
                            &[],
                            sup_tile,
                            w_mx,
                            w_mn,
                            r0_mx,
                            r0_mn,
                        );
                    }
                }
            }
            flush_taylor_band::<true>(
                shape,
                tx_local,
                tiles_y,
                band_ty0,
                wb,
                rb,
                w_tiles,
                &mut r0_out,
            );
            band_ty0 += band_len;
        }
        refresh_taylor_col_best::<true>(
            shape,
            tx_local,
            tiles_y,
            ty0,
            ty1,
            w_tiles,
            w_col_best,
            &mut r0_out,
        );
    }
}

/// Evaluate `f32` work extrema (and `rhs0` extrema when `r0_out` is `Some`)
/// over a full-tile strip without modifying `rhs` or allocating `work` planes.
#[allow(clippy::too_many_arguments)]
pub(crate) fn eval_scale_strip_f32<const TRACK_R0: bool>(
    shape: PlaneShape,
    terms: usize,
    strip_tx0: usize,
    strip_tx1: usize,
    scale_rhs: &[Vec<f32>],
    sup_slice: Option<&[bool]>,
    inv_f: &[f32],
    w_tiles: &mut [TileSummary<f32>],
    w_col_best: &mut [TileSummary<f32>],
    mut r0_out: Option<ExtremaStripMut<'_, f32>>,
    tiles_y: usize,
) {
    let ny = shape.ny;
    let ty1 = shape.ny.div_ceil(TAYLOR_TILE_SIDE) - 1;
    let mut w_accs = [TileAccumulator::EMPTY; TAYLOR_BAND_TILES];
    let mut r0_accs = [TileAccumulator::EMPTY; TAYLOR_BAND_TILES];
    let mut tile_work = [0.0_f32; TAYLOR_TILE_SIDE];
    let mut ro_refs: Vec<&[f32]> = if terms >= 4 {
        Vec::with_capacity(terms)
    } else {
        Vec::new()
    };
    #[cfg(target_arch = "aarch64")]
    let consts2 = (terms == 2).then(|| {
        crate::neon_taylor::Taylor2Consts::new(0.0, 0.0, [inv_f[0], inv_f[1], inv_f[2], inv_f[3]])
    });
    #[cfg(target_arch = "x86_64")]
    let inv2_avx2 = (terms == 2 && crate::avx2_taylor::has_avx2_fma())
        .then(|| [inv_f[0], inv_f[1], inv_f[2], inv_f[3]]);
    for tx in strip_tx0..=strip_tx1 {
        let tx_local = tx - strip_tx0;
        let tx_x0 = tx * TAYLOR_TILE_SIDE;
        let tx_x1 = (tx_x0 + TAYLOR_TILE_SIDE).min(shape.nx);
        let mut band_ty0 = 0;
        while band_ty0 <= ty1 {
            let band_len = (ty1 - band_ty0 + 1).min(TAYLOR_BAND_TILES);
            let wb = &mut w_accs[..band_len];
            let rb = &mut r0_accs[..band_len];
            wb.fill(TileAccumulator::EMPTY);
            if TRACK_R0 {
                rb.fill(TileAccumulator::EMPTY);
            }
            for x in tx_x0..tx_x1 {
                let base = x * ny;
                for k_idx in 0..band_len {
                    let tile_y0 = (band_ty0 + k_idx) * TAYLOR_TILE_SIDE;
                    let tile_y1 = (tile_y0 + TAYLOR_TILE_SIDE).min(ny);
                    let tw = &mut tile_work[..tile_y1 - tile_y0];
                    let sup_tile = sup_slice.map(|ms| &ms[base + tile_y0..base + tile_y1]);
                    let (mut w_mx, mut w_mn) = (f32::NEG_INFINITY, f32::INFINITY);
                    let (mut r0_mx, mut r0_mn) = (f32::NEG_INFINITY, f32::INFINITY);
                    #[cfg(target_arch = "aarch64")]
                    if let Some(ref c) = consts2
                        && tw.len() == 32
                        && try_tile32_eval2_f32::<TRACK_R0>(
                            c,
                            &mut wb[k_idx],
                            &mut rb[k_idx],
                            x,
                            tile_y0,
                            &scale_rhs[0][base + tile_y0..base + tile_y1],
                            &scale_rhs[1][base + tile_y0..base + tile_y1],
                            sup_tile,
                            tw,
                        )
                    {
                        continue;
                    }
                    #[cfg(target_arch = "x86_64")]
                    if let Some(inv2) = inv2_avx2
                        && tw.len() == 32
                        // SAFETY: `inv2_avx2` verified AVX2+FMA at the top of this strip.
                        && unsafe {
                            crate::avx2_taylor::try_tile32_eval2_f32::<TRACK_R0>(
                                inv2,
                                &mut wb[k_idx],
                                &mut rb[k_idx],
                                x,
                                tile_y0,
                                &scale_rhs[0][base + tile_y0..base + tile_y1],
                                &scale_rhs[1][base + tile_y0..base + tile_y1],
                                sup_tile,
                                tw,
                            )
                        }
                    {
                        continue;
                    }
                    match terms {
                        2 => eval_2_col_f32::<TRACK_R0>(
                            &scale_rhs[0][base + tile_y0..base + tile_y1],
                            &scale_rhs[1][base + tile_y0..base + tile_y1],
                            sup_tile,
                            [inv_f[0], inv_f[1], inv_f[2], inv_f[3]],
                            tw,
                            &mut w_mx,
                            &mut w_mn,
                            &mut r0_mx,
                            &mut r0_mn,
                        ),
                        3 => eval_3_col_f32::<TRACK_R0>(
                            &scale_rhs[0][base + tile_y0..base + tile_y1],
                            &scale_rhs[1][base + tile_y0..base + tile_y1],
                            &scale_rhs[2][base + tile_y0..base + tile_y1],
                            sup_tile,
                            [
                                inv_f[0], inv_f[1], inv_f[2], inv_f[3], inv_f[4], inv_f[5],
                                inv_f[6], inv_f[7], inv_f[8],
                            ],
                            tw,
                            &mut w_mx,
                            &mut w_mn,
                            &mut r0_mx,
                            &mut r0_mn,
                        ),
                        _ => {
                            ro_refs.clear();
                            for plane in scale_rhs {
                                ro_refs.push(&plane[base + tile_y0..base + tile_y1]);
                            }
                            for dy in 0..tw.len() {
                                if sup_tile.is_none_or(|ms| ms[dy]) {
                                    if TRACK_R0 {
                                        fold_minmax_f32(ro_refs[0][dy], &mut r0_mx, &mut r0_mn);
                                    }
                                    let w = eval_work_generic_f32_ro(terms, inv_f, &ro_refs, dy);
                                    tw[dy] = w;
                                    fold_minmax_f32(w, &mut w_mx, &mut w_mn);
                                }
                            }
                        }
                    }
                    merge_tile_col_f32::<TRACK_R0>(
                        &mut wb[k_idx],
                        &mut rb[k_idx],
                        x,
                        tile_y0,
                        tw,
                        &scale_rhs[0][base + tile_y0..base + tile_y1],
                        sup_tile,
                        w_mx,
                        w_mn,
                        r0_mx,
                        r0_mn,
                    );
                }
            }
            flush_taylor_band::<TRACK_R0>(
                shape,
                tx_local,
                tiles_y,
                band_ty0,
                wb,
                rb,
                w_tiles,
                &mut r0_out,
            );
            band_ty0 += band_len;
        }
        refresh_taylor_col_best::<TRACK_R0>(
            shape,
            tx_local,
            tiles_y,
            0,
            ty1,
            w_tiles,
            w_col_best,
            &mut r0_out,
        );
    }
}

/// Evaluate `rhs0` extrema alone over a full-tile strip (used on `initialize`).
#[allow(clippy::too_many_arguments)]
pub(crate) fn eval_rhs0_strip_f32(
    shape: PlaneShape,
    strip_tx0: usize,
    strip_tx1: usize,
    r0: &[f32],
    sup_slice: Option<&[bool]>,
    tiles: &mut [TileSummary<f32>],
    col_best: &mut [TileSummary<f32>],
    tiles_y: usize,
) {
    let ny = shape.ny;
    let ty1 = shape.ny.div_ceil(TAYLOR_TILE_SIDE) - 1;
    let mut accs = [TileAccumulator::EMPTY; TAYLOR_BAND_TILES];
    for tx in strip_tx0..=strip_tx1 {
        let tx_local = tx - strip_tx0;
        let tx_x0 = tx * TAYLOR_TILE_SIDE;
        let tx_x1 = (tx_x0 + TAYLOR_TILE_SIDE).min(shape.nx);
        let mut band_ty0 = 0;
        while band_ty0 <= ty1 {
            let band_len = (ty1 - band_ty0 + 1).min(TAYLOR_BAND_TILES);
            let band = &mut accs[..band_len];
            band.fill(TileAccumulator::EMPTY);
            for x in tx_x0..tx_x1 {
                let base = x * ny;
                for (k, acc) in band.iter_mut().enumerate() {
                    let tile_y0 = (band_ty0 + k) * TAYLOR_TILE_SIDE;
                    let tile_y1 = (tile_y0 + TAYLOR_TILE_SIDE).min(ny);
                    let row = &r0[base + tile_y0..base + tile_y1];
                    let (mut mx, mut mn) = (f32::NEG_INFINITY, f32::INFINITY);
                    match sup_slice {
                        None => {
                            scan_col_minmax_unmasked_f32(row, &mut mx, &mut mn);
                            acc.merge_col_unmasked(x, tile_y0, row, mx, mn);
                        }
                        Some(sup) => {
                            let row_sup = &sup[base + tile_y0..base + tile_y1];
                            scan_col_minmax_masked(row, row_sup, &mut mx, &mut mn);
                            acc.merge_col_masked(x, tile_y0, row, row_sup, mx, mn);
                        }
                    }
                }
            }
            let row_tiles = &mut tiles[tx_local * tiles_y..(tx_local + 1) * tiles_y];
            flush_band(band, row_tiles, shape, band_ty0);
            band_ty0 += band_len;
        }
        col_best[tx_local] = TaylorExtremaF32::refresh_col_best_range(
            shape,
            col_best[tx_local],
            &tiles[tx_local * tiles_y..(tx_local + 1) * tiles_y],
            0,
            ty1,
        );
    }
}
