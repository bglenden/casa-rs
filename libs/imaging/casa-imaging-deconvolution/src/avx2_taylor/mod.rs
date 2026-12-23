// SPDX-License-Identifier: LGPL-3.0-or-later
//! Runtime-dispatched x86_64 AVX2 `f32x8` inner loops for multi-term Taylor
//! patch subtraction and fused per-pixel work evaluation.
//!
//! Every kernel avoids fused multiply-add instructions (`vfmadd*`/`vfnmadd*`)
//! so results match portable IEEE-754 scalar `f32` arithmetic bit-for-bit,
//! including NaN handling and signed-zero semantics used by casacore
//! tie-breaking.

mod taylor3;
#[cfg(test)]
mod tests;

use std::arch::x86_64::*;

use crate::extrema::TileAccumulator;

pub(crate) use self::taylor3::{
    taylor3_eval_masked_col, taylor3_eval_unmasked_col, taylor3_sub_solve_masked_col,
    taylor3_sub_solve_unmasked_col,
};

#[inline]
pub(crate) fn has_avx2_fma() -> bool {
    std::arch::is_x86_feature_detected!("avx2") && std::arch::is_x86_feature_detected!("fma")
}

#[inline(always)]
fn mask8_bits(sup: &[bool], i: usize) -> u64 {
    u64::from_ne_bytes([
        u8::from(sup[i]),
        u8::from(sup[i + 1]),
        u8::from(sup[i + 2]),
        u8::from(sup[i + 3]),
        u8::from(sup[i + 4]),
        u8::from(sup[i + 5]),
        u8::from(sup[i + 6]),
        u8::from(sup[i + 7]),
    ])
}

/// Classification of a 32-pixel support segment (`TAYLOR_TILE_SIDE == 32`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Mask32 {
    AllOff,
    AllOn,
    Mixed,
}

/// Classify 32 contiguous `bool` support flags in four `u64` word ops.
#[inline(always)]
pub(crate) fn mask32_class(sup: &[bool; 32]) -> Mask32 {
    let (w0, w1, w2, w3) = (
        mask8_bits(sup, 0),
        mask8_bits(sup, 8),
        mask8_bits(sup, 16),
        mask8_bits(sup, 24),
    );
    if (w0 | w1 | w2 | w3) == 0 {
        Mask32::AllOff
    } else if (w0 & w1 & w2 & w3) == 0x0101_0101_0101_0101 {
        Mask32::AllOn
    } else {
        Mask32::Mixed
    }
}

#[target_feature(enable = "avx2,fma")]
#[inline]
fn mask8_ps(bits: u64) -> __m256 {
    let bytes = _mm_cvtsi64_si128(bits as i64);
    let ints = _mm256_cvtepu8_epi32(bytes);
    _mm256_castsi256_ps(_mm256_slli_epi32::<31>(ints))
}

#[target_feature(enable = "avx2,fma")]
#[inline]
fn update_minmax_f32x8(val: __m256, vmax: &mut __m256, vmin: &mut __m256) {
    // Intel `VMAXPS(src1, src2)` returns `(src1 > src2) ? src1 : src2`, matching
    // strict `if val > *mx` for NaN and signed zero; `VMINPS` matches `<`.
    *vmax = _mm256_max_ps(val, *vmax);
    *vmin = _mm256_min_ps(val, *vmin);
}

#[target_feature(enable = "avx2,fma")]
#[inline]
fn update_minmax_masked_f32x8(
    val: __m256,
    sup_mask: __m256,
    neg_inf: __m256,
    pos_inf: __m256,
    vmax: &mut __m256,
    vmin: &mut __m256,
) {
    let max_cand = _mm256_blendv_ps(neg_inf, val, sup_mask);
    let min_cand = _mm256_blendv_ps(pos_inf, val, sup_mask);
    *vmax = _mm256_max_ps(max_cand, *vmax);
    *vmin = _mm256_min_ps(min_cand, *vmin);
}

#[target_feature(enable = "avx2,fma")]
#[inline]
fn fold_minmax_f32x8(vmax: __m256, vmin: __m256, mx: &mut f32, mn: &mut f32) {
    let mut hi = [0.0_f32; 8];
    let mut lo = [0.0_f32; 8];
    // SAFETY: stack buffers hold 8 writable `f32` lanes.
    unsafe {
        _mm256_storeu_ps(hi.as_mut_ptr(), vmax);
        _mm256_storeu_ps(lo.as_mut_ptr(), vmin);
    }
    for h in hi {
        if h > *mx {
            *mx = h;
        }
    }
    for l in lo {
        if l < *mn {
            *mn = l;
        }
    }
}

#[inline(always)]
fn fold_scalar_minmax_f32(value: f32, mx: &mut f32, mn: &mut f32) {
    if value > *mx {
        *mx = value;
    }
    if value < *mn {
        *mn = value;
    }
}

#[inline(always)]
fn eval_work2_f32_scalar(r0: f32, r1: f32, inv: [f32; 4]) -> f32 {
    let c0 = (0.0_f32 + inv[0] * r0) + inv[1] * r1;
    let c1 = (0.0_f32 + inv[2] * r0) + inv[3] * r1;
    (0.0_f32 + c0 * r0) + c1 * r1
}

#[target_feature(enable = "avx2,fma")]
#[inline]
#[allow(clippy::too_many_arguments)]
fn eval_work2_f32x8(
    r0: __m256,
    r1: __m256,
    i00: __m256,
    i01: __m256,
    i10: __m256,
    i11: __m256,
    zero: __m256,
) -> __m256 {
    let c0 = _mm256_add_ps(
        _mm256_add_ps(zero, _mm256_mul_ps(i00, r0)),
        _mm256_mul_ps(i01, r1),
    );
    let c1 = _mm256_add_ps(
        _mm256_add_ps(zero, _mm256_mul_ps(i10, r0)),
        _mm256_mul_ps(i11, r1),
    );
    _mm256_add_ps(
        _mm256_add_ps(zero, _mm256_mul_ps(c0, r0)),
        _mm256_mul_ps(c1, r1),
    )
}

/// Unrolled 32-pixel unmasked 2-term fused Hessian subtract + work eval + extrema.
#[target_feature(enable = "avx2,fma")]
#[allow(clippy::too_many_arguments)]
pub(crate) fn taylor2_sub_solve_tile32_unmasked<const TRACK_R0: bool>(
    s0: f32,
    s1: f32,
    inv: [f32; 4],
    r0: &mut [f32; 32],
    r1: &mut [f32; 32],
    k00: &[f32; 32],
    k01: &[f32; 32],
    k11: &[f32; 32],
    work_out: &mut [f32; 32],
    w_mx: &mut f32,
    w_mn: &mut f32,
    r0_mx: &mut f32,
    r0_mn: &mut f32,
) {
    let (p0, p1, wp) = (r0.as_mut_ptr(), r1.as_mut_ptr(), work_out.as_mut_ptr());
    let (pk00, pk01, pk11) = (k00.as_ptr(), k01.as_ptr(), k11.as_ptr());
    let (vs0, vs1, zero) = (_mm256_set1_ps(s0), _mm256_set1_ps(s1), _mm256_setzero_ps());
    let (i00, i01, i10, i11) = (
        _mm256_set1_ps(inv[0]),
        _mm256_set1_ps(inv[1]),
        _mm256_set1_ps(inv[2]),
        _mm256_set1_ps(inv[3]),
    );
    let (mut vwmax, mut vwmin) = (_mm256_set1_ps(*w_mx), _mm256_set1_ps(*w_mn));
    let (mut vrmax, mut vrmin) = (_mm256_set1_ps(*r0_mx), _mm256_set1_ps(*r0_mn));
    let mut i = 0;
    while i < 32 {
        // SAFETY: fixed-size `[f32; 32]` arrays guarantee `0..32` loads/stores in bounds.
        unsafe {
            let a01_0 = _mm256_loadu_ps(pk01.add(i));
            let a01_1 = _mm256_loadu_ps(pk01.add(i + 8));
            let nr0_0 = _mm256_sub_ps(
                _mm256_sub_ps(
                    _mm256_loadu_ps(p0.add(i)),
                    _mm256_mul_ps(vs0, _mm256_loadu_ps(pk00.add(i))),
                ),
                _mm256_mul_ps(vs1, a01_0),
            );
            let nr1_0 = _mm256_sub_ps(
                _mm256_sub_ps(_mm256_loadu_ps(p1.add(i)), _mm256_mul_ps(vs0, a01_0)),
                _mm256_mul_ps(vs1, _mm256_loadu_ps(pk11.add(i))),
            );
            let nr0_1 = _mm256_sub_ps(
                _mm256_sub_ps(
                    _mm256_loadu_ps(p0.add(i + 8)),
                    _mm256_mul_ps(vs0, _mm256_loadu_ps(pk00.add(i + 8))),
                ),
                _mm256_mul_ps(vs1, a01_1),
            );
            let nr1_1 = _mm256_sub_ps(
                _mm256_sub_ps(_mm256_loadu_ps(p1.add(i + 8)), _mm256_mul_ps(vs0, a01_1)),
                _mm256_mul_ps(vs1, _mm256_loadu_ps(pk11.add(i + 8))),
            );
            _mm256_storeu_ps(p0.add(i), nr0_0);
            _mm256_storeu_ps(p1.add(i), nr1_0);
            _mm256_storeu_ps(p0.add(i + 8), nr0_1);
            _mm256_storeu_ps(p1.add(i + 8), nr1_1);
            if TRACK_R0 {
                update_minmax_f32x8(nr0_0, &mut vrmax, &mut vrmin);
                update_minmax_f32x8(nr0_1, &mut vrmax, &mut vrmin);
            }
            let w0 = eval_work2_f32x8(nr0_0, nr1_0, i00, i01, i10, i11, zero);
            let w1 = eval_work2_f32x8(nr0_1, nr1_1, i00, i01, i10, i11, zero);
            _mm256_storeu_ps(wp.add(i), w0);
            _mm256_storeu_ps(wp.add(i + 8), w1);
            update_minmax_f32x8(w0, &mut vwmax, &mut vwmin);
            update_minmax_f32x8(w1, &mut vwmax, &mut vwmin);
        }
        i += 16;
    }
    fold_minmax_f32x8(vwmax, vwmin, w_mx, w_mn);
    if TRACK_R0 {
        fold_minmax_f32x8(vrmax, vrmin, r0_mx, r0_mn);
    }
}

/// Unrolled 32-pixel unmasked 2-term work evaluation + extrema.
#[target_feature(enable = "avx2,fma")]
#[allow(clippy::too_many_arguments)]
pub(crate) fn taylor2_eval_tile32_unmasked<const TRACK_R0: bool>(
    inv: [f32; 4],
    r0: &[f32; 32],
    r1: &[f32; 32],
    work_out: &mut [f32; 32],
    w_mx: &mut f32,
    w_mn: &mut f32,
    r0_mx: &mut f32,
    r0_mn: &mut f32,
) {
    let (p0, p1, wp) = (r0.as_ptr(), r1.as_ptr(), work_out.as_mut_ptr());
    let zero = _mm256_setzero_ps();
    let (i00, i01, i10, i11) = (
        _mm256_set1_ps(inv[0]),
        _mm256_set1_ps(inv[1]),
        _mm256_set1_ps(inv[2]),
        _mm256_set1_ps(inv[3]),
    );
    let (mut vwmax, mut vwmin) = (_mm256_set1_ps(*w_mx), _mm256_set1_ps(*w_mn));
    let (mut vrmax, mut vrmin) = (_mm256_set1_ps(*r0_mx), _mm256_set1_ps(*r0_mn));
    let mut i = 0;
    while i < 32 {
        // SAFETY: fixed-size `[f32; 32]` arrays guarantee `0..32` loads/stores in bounds.
        unsafe {
            let a0_0 = _mm256_loadu_ps(p0.add(i));
            let a1_0 = _mm256_loadu_ps(p1.add(i));
            let a0_1 = _mm256_loadu_ps(p0.add(i + 8));
            let a1_1 = _mm256_loadu_ps(p1.add(i + 8));
            if TRACK_R0 {
                update_minmax_f32x8(a0_0, &mut vrmax, &mut vrmin);
                update_minmax_f32x8(a0_1, &mut vrmax, &mut vrmin);
            }
            let w0 = eval_work2_f32x8(a0_0, a1_0, i00, i01, i10, i11, zero);
            let w1 = eval_work2_f32x8(a0_1, a1_1, i00, i01, i10, i11, zero);
            _mm256_storeu_ps(wp.add(i), w0);
            _mm256_storeu_ps(wp.add(i + 8), w1);
            update_minmax_f32x8(w0, &mut vwmax, &mut vwmin);
            update_minmax_f32x8(w1, &mut vwmax, &mut vwmin);
        }
        i += 16;
    }
    fold_minmax_f32x8(vwmax, vwmin, w_mx, w_mn);
    if TRACK_R0 {
        fold_minmax_f32x8(vrmax, vrmin, r0_mx, r0_mn);
    }
}

/// Unrolled 32-pixel subtract-only kernel for fully masked-out 2-term tiles.
#[target_feature(enable = "avx2,fma")]
pub(crate) fn taylor2_sub_only_tile32(
    s0: f32,
    s1: f32,
    r0: &mut [f32; 32],
    r1: &mut [f32; 32],
    k00: &[f32; 32],
    k01: &[f32; 32],
    k11: &[f32; 32],
) {
    let (p0, p1) = (r0.as_mut_ptr(), r1.as_mut_ptr());
    let (pk00, pk01, pk11) = (k00.as_ptr(), k01.as_ptr(), k11.as_ptr());
    let (vs0, vs1) = (_mm256_set1_ps(s0), _mm256_set1_ps(s1));
    let mut i = 0;
    while i < 32 {
        // SAFETY: fixed-size `[f32; 32]` arrays guarantee `0..32` loads/stores in bounds.
        unsafe {
            let a01_0 = _mm256_loadu_ps(pk01.add(i));
            let a01_1 = _mm256_loadu_ps(pk01.add(i + 8));
            let nr0_0 = _mm256_sub_ps(
                _mm256_sub_ps(
                    _mm256_loadu_ps(p0.add(i)),
                    _mm256_mul_ps(vs0, _mm256_loadu_ps(pk00.add(i))),
                ),
                _mm256_mul_ps(vs1, a01_0),
            );
            let nr1_0 = _mm256_sub_ps(
                _mm256_sub_ps(_mm256_loadu_ps(p1.add(i)), _mm256_mul_ps(vs0, a01_0)),
                _mm256_mul_ps(vs1, _mm256_loadu_ps(pk11.add(i))),
            );
            let nr0_1 = _mm256_sub_ps(
                _mm256_sub_ps(
                    _mm256_loadu_ps(p0.add(i + 8)),
                    _mm256_mul_ps(vs0, _mm256_loadu_ps(pk00.add(i + 8))),
                ),
                _mm256_mul_ps(vs1, a01_1),
            );
            let nr1_1 = _mm256_sub_ps(
                _mm256_sub_ps(_mm256_loadu_ps(p1.add(i + 8)), _mm256_mul_ps(vs0, a01_1)),
                _mm256_mul_ps(vs1, _mm256_loadu_ps(pk11.add(i + 8))),
            );
            _mm256_storeu_ps(p0.add(i), nr0_0);
            _mm256_storeu_ps(p1.add(i), nr1_0);
            _mm256_storeu_ps(p0.add(i + 8), nr0_1);
            _mm256_storeu_ps(p1.add(i + 8), nr1_1);
        }
        i += 16;
    }
}

/// Try to run a 32-pixel 2-term tile subtract+solve+extrema via AVX2.
///
/// # Safety
/// Caller must verify `has_avx2_fma()` before calling.
#[inline(always)]
#[allow(clippy::too_many_arguments)]
pub(crate) unsafe fn try_tile32_sub_solve2_f32<const TRACK_R0: bool>(
    s0: f32,
    s1: f32,
    inv: [f32; 4],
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
        match mask32_class(sup.try_into().unwrap()) {
            Mask32::AllOff => {
                // SAFETY: caller verified AVX2+FMA.
                unsafe { taylor2_sub_only_tile32(s0, s1, r0a, r1a, k00a, k01a, k11a) };
                return true;
            }
            Mask32::AllOn => {}
            Mask32::Mixed => return false,
        }
    }
    let (mut w_mx, mut w_mn) = (f32::NEG_INFINITY, f32::INFINITY);
    let (mut r0_mx, mut r0_mn) = (f32::NEG_INFINITY, f32::INFINITY);
    // SAFETY: caller verified AVX2+FMA.
    unsafe {
        taylor2_sub_solve_tile32_unmasked::<TRACK_R0>(
            s0,
            s1,
            inv,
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
    }
    w_acc.merge_col_unmasked(x, tile_y0, tw, w_mx, w_mn);
    if TRACK_R0 {
        r0_acc.merge_col_unmasked(x, tile_y0, r0a, r0_mx, r0_mn);
    }
    true
}

/// Try to run a 32-pixel 2-term tile eval+extrema via AVX2.
///
/// # Safety
/// Caller must verify `has_avx2_fma()` before calling.
#[inline(always)]
#[allow(clippy::too_many_arguments)]
pub(crate) unsafe fn try_tile32_eval2_f32<const TRACK_R0: bool>(
    inv: [f32; 4],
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
        match mask32_class(sup.try_into().unwrap()) {
            Mask32::AllOff => return true,
            Mask32::AllOn => {}
            Mask32::Mixed => return false,
        }
    }
    let (mut w_mx, mut w_mn) = (f32::NEG_INFINITY, f32::INFINITY);
    let (mut r0_mx, mut r0_mn) = (f32::NEG_INFINITY, f32::INFINITY);
    // SAFETY: caller verified AVX2+FMA.
    unsafe {
        taylor2_eval_tile32_unmasked::<TRACK_R0>(
            inv,
            r0a,
            r1a,
            tw.try_into().unwrap(),
            &mut w_mx,
            &mut w_mn,
            &mut r0_mx,
            &mut r0_mn,
        );
    }
    w_acc.merge_col_unmasked(x, tile_y0, tw, w_mx, w_mn);
    if TRACK_R0 {
        r0_acc.merge_col_unmasked(x, tile_y0, r0a, r0_mx, r0_mn);
    }
    true
}

/// Subtract `s0 * k0` from `dst` using non-FMA AVX2 `f32x8`.
#[target_feature(enable = "avx2,fma")]
pub(crate) fn sub1_f32(dst: &mut [f32], k0: &[f32], s0: f32) {
    let len = dst.len();
    assert!(k0.len() >= len);
    let (dp, kp0) = (dst.as_mut_ptr(), k0.as_ptr());
    let vs0 = _mm256_set1_ps(s0);
    let mut i = 0;
    while i + 16 <= len {
        // SAFETY: `i + 16 <= len` and slice lengths asserted above.
        unsafe {
            let d0 = _mm256_loadu_ps(dp.add(i));
            let a0 = _mm256_loadu_ps(kp0.add(i));
            let d1 = _mm256_loadu_ps(dp.add(i + 8));
            let a1 = _mm256_loadu_ps(kp0.add(i + 8));
            _mm256_storeu_ps(dp.add(i), _mm256_sub_ps(d0, _mm256_mul_ps(vs0, a0)));
            _mm256_storeu_ps(dp.add(i + 8), _mm256_sub_ps(d1, _mm256_mul_ps(vs0, a1)));
        }
        i += 16;
    }
    if i + 8 <= len {
        // SAFETY: `i + 8 <= len` and slice lengths asserted above.
        unsafe {
            let d0 = _mm256_loadu_ps(dp.add(i));
            let a0 = _mm256_loadu_ps(kp0.add(i));
            _mm256_storeu_ps(dp.add(i), _mm256_sub_ps(d0, _mm256_mul_ps(vs0, a0)));
        }
        i += 8;
    }
    while i < len {
        dst[i] -= s0 * k0[i];
        i += 1;
    }
}

/// Subtract `s0 * k0` then `s1 * k1` from `dst` using non-FMA AVX2 `f32x8`.
#[target_feature(enable = "avx2,fma")]
pub(crate) fn sub2_f32(dst: &mut [f32], k0: &[f32], s0: f32, k1: &[f32], s1: f32) {
    let len = dst.len();
    assert!(k0.len() >= len && k1.len() >= len);
    let (dp, kp0, kp1) = (dst.as_mut_ptr(), k0.as_ptr(), k1.as_ptr());
    let (vs0, vs1) = (_mm256_set1_ps(s0), _mm256_set1_ps(s1));
    let mut i = 0;
    while i + 8 <= len {
        // SAFETY: `i + 8 <= len` and slice lengths asserted above.
        unsafe {
            let d = _mm256_loadu_ps(dp.add(i));
            let a = _mm256_loadu_ps(kp0.add(i));
            let b = _mm256_loadu_ps(kp1.add(i));
            let out = _mm256_sub_ps(
                _mm256_sub_ps(d, _mm256_mul_ps(vs0, a)),
                _mm256_mul_ps(vs1, b),
            );
            _mm256_storeu_ps(dp.add(i), out);
        }
        i += 8;
    }
    while i < len {
        dst[i] = dst[i] - s0 * k0[i] - s1 * k1[i];
        i += 1;
    }
}

/// Subtract `s0 * k0`, `s1 * k1`, then `s2 * k2` from `dst` using non-FMA AVX2 `f32x8`.
#[target_feature(enable = "avx2,fma")]
pub(crate) fn sub3_f32(
    dst: &mut [f32],
    k0: &[f32],
    s0: f32,
    k1: &[f32],
    s1: f32,
    k2: &[f32],
    s2: f32,
) {
    let len = dst.len();
    assert!(k0.len() >= len && k1.len() >= len && k2.len() >= len);
    let (dp, kp0, kp1, kp2) = (dst.as_mut_ptr(), k0.as_ptr(), k1.as_ptr(), k2.as_ptr());
    let (vs0, vs1, vs2) = (_mm256_set1_ps(s0), _mm256_set1_ps(s1), _mm256_set1_ps(s2));
    let mut i = 0;
    while i + 8 <= len {
        // SAFETY: `i + 8 <= len` and slice lengths asserted above.
        unsafe {
            let d = _mm256_loadu_ps(dp.add(i));
            let a = _mm256_loadu_ps(kp0.add(i));
            let b = _mm256_loadu_ps(kp1.add(i));
            let c = _mm256_loadu_ps(kp2.add(i));
            let out = _mm256_sub_ps(
                _mm256_sub_ps(
                    _mm256_sub_ps(d, _mm256_mul_ps(vs0, a)),
                    _mm256_mul_ps(vs1, b),
                ),
                _mm256_mul_ps(vs2, c),
            );
            _mm256_storeu_ps(dp.add(i), out);
        }
        i += 8;
    }
    while i < len {
        dst[i] = dst[i] - s0 * k0[i] - s1 * k1[i] - s2 * k2[i];
        i += 1;
    }
}

/// Branchless unmasked `f32x8` column min/max scan.
#[target_feature(enable = "avx2,fma")]
pub(crate) fn scan_col_minmax_unmasked_f32(row: &[f32], mx: &mut f32, mn: &mut f32) {
    let len = row.len();
    let p = row.as_ptr();
    let (mut vmax, mut vmin) = (_mm256_set1_ps(*mx), _mm256_set1_ps(*mn));
    let mut i = 0;
    while i + 8 <= len {
        // SAFETY: `i + 8 <= len`.
        let v = unsafe { _mm256_loadu_ps(p.add(i)) };
        update_minmax_f32x8(v, &mut vmax, &mut vmin);
        i += 8;
    }
    fold_minmax_f32x8(vmax, vmin, mx, mn);
    while i < len {
        fold_scalar_minmax_f32(row[i], mx, mn);
        i += 1;
    }
}

/// Fused 2-term unmasked `f32x8` Hessian subtraction, work evaluation, and extrema tracking.
#[target_feature(enable = "avx2,fma")]
#[allow(clippy::too_many_arguments)]
pub(crate) fn taylor2_sub_solve_unmasked_col<const TRACK_R0: bool>(
    r0: &mut [f32],
    r1: &mut [f32],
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
    let len = work_out.len();
    assert!(
        r0.len() >= len
            && r1.len() >= len
            && k00.len() >= len
            && k01.len() >= len
            && k11.len() >= len
    );
    let (p0, p1, wp) = (r0.as_mut_ptr(), r1.as_mut_ptr(), work_out.as_mut_ptr());
    let (pk00, pk01, pk11) = (k00.as_ptr(), k01.as_ptr(), k11.as_ptr());
    let (vs0, vs1, zero) = (_mm256_set1_ps(s0), _mm256_set1_ps(s1), _mm256_setzero_ps());
    let (i00, i01, i10, i11) = (
        _mm256_set1_ps(inv[0]),
        _mm256_set1_ps(inv[1]),
        _mm256_set1_ps(inv[2]),
        _mm256_set1_ps(inv[3]),
    );
    let (mut vwmax, mut vwmin) = (_mm256_set1_ps(*w_mx), _mm256_set1_ps(*w_mn));
    let (mut vrmax, mut vrmin) = (_mm256_set1_ps(*r0_mx), _mm256_set1_ps(*r0_mn));
    let mut i = 0;
    while i + 8 <= len {
        // SAFETY: `i + 8 <= len` and slice lengths asserted above.
        unsafe {
            let a01 = _mm256_loadu_ps(pk01.add(i));
            let nr0 = _mm256_sub_ps(
                _mm256_sub_ps(
                    _mm256_loadu_ps(p0.add(i)),
                    _mm256_mul_ps(vs0, _mm256_loadu_ps(pk00.add(i))),
                ),
                _mm256_mul_ps(vs1, a01),
            );
            let nr1 = _mm256_sub_ps(
                _mm256_sub_ps(_mm256_loadu_ps(p1.add(i)), _mm256_mul_ps(vs0, a01)),
                _mm256_mul_ps(vs1, _mm256_loadu_ps(pk11.add(i))),
            );
            _mm256_storeu_ps(p0.add(i), nr0);
            _mm256_storeu_ps(p1.add(i), nr1);
            if TRACK_R0 {
                update_minmax_f32x8(nr0, &mut vrmax, &mut vrmin);
            }
            let w = eval_work2_f32x8(nr0, nr1, i00, i01, i10, i11, zero);
            _mm256_storeu_ps(wp.add(i), w);
            update_minmax_f32x8(w, &mut vwmax, &mut vwmin);
        }
        i += 8;
    }
    fold_minmax_f32x8(vwmax, vwmin, w_mx, w_mn);
    if TRACK_R0 {
        fold_minmax_f32x8(vrmax, vrmin, r0_mx, r0_mn);
    }
    while i < len {
        let nr0 = r0[i] - s0 * k00[i] - s1 * k01[i];
        let nr1 = r1[i] - s0 * k01[i] - s1 * k11[i];
        r0[i] = nr0;
        r1[i] = nr1;
        if TRACK_R0 {
            fold_scalar_minmax_f32(nr0, r0_mx, r0_mn);
        }
        let w = eval_work2_f32_scalar(nr0, nr1, inv);
        work_out[i] = w;
        fold_scalar_minmax_f32(w, w_mx, w_mn);
        i += 1;
    }
}

/// Fused 2-term masked `f32x8` Hessian subtraction, work evaluation, and extrema tracking.
#[target_feature(enable = "avx2,fma")]
#[allow(clippy::too_many_arguments)]
pub(crate) fn taylor2_sub_solve_masked_col<const TRACK_R0: bool>(
    r0: &mut [f32],
    r1: &mut [f32],
    sup: &[bool],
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
    let len = work_out.len();
    assert!(
        r0.len() >= len
            && r1.len() >= len
            && sup.len() >= len
            && k00.len() >= len
            && k01.len() >= len
            && k11.len() >= len
    );
    let (p0, p1, wp) = (r0.as_mut_ptr(), r1.as_mut_ptr(), work_out.as_mut_ptr());
    let (pk00, pk01, pk11) = (k00.as_ptr(), k01.as_ptr(), k11.as_ptr());
    let (vs0, vs1, zero) = (_mm256_set1_ps(s0), _mm256_set1_ps(s1), _mm256_setzero_ps());
    let (neg_inf, pos_inf) = (
        _mm256_set1_ps(f32::NEG_INFINITY),
        _mm256_set1_ps(f32::INFINITY),
    );
    let (i00, i01, i10, i11) = (
        _mm256_set1_ps(inv[0]),
        _mm256_set1_ps(inv[1]),
        _mm256_set1_ps(inv[2]),
        _mm256_set1_ps(inv[3]),
    );
    let (mut vwmax, mut vwmin) = (_mm256_set1_ps(*w_mx), _mm256_set1_ps(*w_mn));
    let (mut vrmax, mut vrmin) = (_mm256_set1_ps(*r0_mx), _mm256_set1_ps(*r0_mn));
    let mut i = 0;
    while i + 8 <= len {
        // SAFETY: `i + 8 <= len` and slice lengths asserted above.
        let (nr0, nr1) = unsafe {
            let a01 = _mm256_loadu_ps(pk01.add(i));
            let nr0 = _mm256_sub_ps(
                _mm256_sub_ps(
                    _mm256_loadu_ps(p0.add(i)),
                    _mm256_mul_ps(vs0, _mm256_loadu_ps(pk00.add(i))),
                ),
                _mm256_mul_ps(vs1, a01),
            );
            let nr1 = _mm256_sub_ps(
                _mm256_sub_ps(_mm256_loadu_ps(p1.add(i)), _mm256_mul_ps(vs0, a01)),
                _mm256_mul_ps(vs1, _mm256_loadu_ps(pk11.add(i))),
            );
            _mm256_storeu_ps(p0.add(i), nr0);
            _mm256_storeu_ps(p1.add(i), nr1);
            (nr0, nr1)
        };
        let mask = mask8_bits(sup, i);
        if mask != 0 {
            let w = eval_work2_f32x8(nr0, nr1, i00, i01, i10, i11, zero);
            // SAFETY: `i + 8 <= len`.
            unsafe { _mm256_storeu_ps(wp.add(i), w) };
            if mask == 0x0101_0101_0101_0101 {
                if TRACK_R0 {
                    update_minmax_f32x8(nr0, &mut vrmax, &mut vrmin);
                }
                update_minmax_f32x8(w, &mut vwmax, &mut vwmin);
            } else {
                let m = mask8_ps(mask);
                if TRACK_R0 {
                    update_minmax_masked_f32x8(nr0, m, neg_inf, pos_inf, &mut vrmax, &mut vrmin);
                }
                update_minmax_masked_f32x8(w, m, neg_inf, pos_inf, &mut vwmax, &mut vwmin);
            }
        }
        i += 8;
    }
    fold_minmax_f32x8(vwmax, vwmin, w_mx, w_mn);
    if TRACK_R0 {
        fold_minmax_f32x8(vrmax, vrmin, r0_mx, r0_mn);
    }
    while i < len {
        let nr0 = r0[i] - s0 * k00[i] - s1 * k01[i];
        let nr1 = r1[i] - s0 * k01[i] - s1 * k11[i];
        r0[i] = nr0;
        r1[i] = nr1;
        if sup[i] {
            if TRACK_R0 {
                fold_scalar_minmax_f32(nr0, r0_mx, r0_mn);
            }
            let w = eval_work2_f32_scalar(nr0, nr1, inv);
            work_out[i] = w;
            fold_scalar_minmax_f32(w, w_mx, w_mn);
        }
        i += 1;
    }
}

/// Evaluate 2-term `f32x8` work values and extrema on an unmasked column segment.
#[target_feature(enable = "avx2,fma")]
#[allow(clippy::too_many_arguments)]
pub(crate) fn taylor2_eval_unmasked_col<const TRACK_R0: bool>(
    r0: &[f32],
    r1: &[f32],
    inv: [f32; 4],
    work_out: &mut [f32],
    w_mx: &mut f32,
    w_mn: &mut f32,
    r0_mx: &mut f32,
    r0_mn: &mut f32,
) {
    let len = work_out.len();
    assert!(r0.len() >= len && r1.len() >= len);
    let (p0, p1, wp) = (r0.as_ptr(), r1.as_ptr(), work_out.as_mut_ptr());
    let zero = _mm256_setzero_ps();
    let (i00, i01, i10, i11) = (
        _mm256_set1_ps(inv[0]),
        _mm256_set1_ps(inv[1]),
        _mm256_set1_ps(inv[2]),
        _mm256_set1_ps(inv[3]),
    );
    let (mut vwmax, mut vwmin) = (_mm256_set1_ps(*w_mx), _mm256_set1_ps(*w_mn));
    let (mut vrmax, mut vrmin) = (_mm256_set1_ps(*r0_mx), _mm256_set1_ps(*r0_mn));
    let mut i = 0;
    while i + 8 <= len {
        // SAFETY: `i + 8 <= len` and slice lengths asserted above.
        unsafe {
            let a0 = _mm256_loadu_ps(p0.add(i));
            let a1 = _mm256_loadu_ps(p1.add(i));
            if TRACK_R0 {
                update_minmax_f32x8(a0, &mut vrmax, &mut vrmin);
            }
            let w = eval_work2_f32x8(a0, a1, i00, i01, i10, i11, zero);
            _mm256_storeu_ps(wp.add(i), w);
            update_minmax_f32x8(w, &mut vwmax, &mut vwmin);
        }
        i += 8;
    }
    fold_minmax_f32x8(vwmax, vwmin, w_mx, w_mn);
    if TRACK_R0 {
        fold_minmax_f32x8(vrmax, vrmin, r0_mx, r0_mn);
    }
    while i < len {
        if TRACK_R0 {
            fold_scalar_minmax_f32(r0[i], r0_mx, r0_mn);
        }
        let w = eval_work2_f32_scalar(r0[i], r1[i], inv);
        work_out[i] = w;
        fold_scalar_minmax_f32(w, w_mx, w_mn);
        i += 1;
    }
}

/// Evaluate 2-term `f32x8` work values and extrema on a masked column segment.
#[target_feature(enable = "avx2,fma")]
#[allow(clippy::too_many_arguments)]
pub(crate) fn taylor2_eval_masked_col<const TRACK_R0: bool>(
    r0: &[f32],
    r1: &[f32],
    sup: &[bool],
    inv: [f32; 4],
    work_out: &mut [f32],
    w_mx: &mut f32,
    w_mn: &mut f32,
    r0_mx: &mut f32,
    r0_mn: &mut f32,
) {
    let len = work_out.len();
    assert!(r0.len() >= len && r1.len() >= len && sup.len() >= len);
    let (p0, p1, wp) = (r0.as_ptr(), r1.as_ptr(), work_out.as_mut_ptr());
    let zero = _mm256_setzero_ps();
    let (neg_inf, pos_inf) = (
        _mm256_set1_ps(f32::NEG_INFINITY),
        _mm256_set1_ps(f32::INFINITY),
    );
    let (i00, i01, i10, i11) = (
        _mm256_set1_ps(inv[0]),
        _mm256_set1_ps(inv[1]),
        _mm256_set1_ps(inv[2]),
        _mm256_set1_ps(inv[3]),
    );
    let (mut vwmax, mut vwmin) = (_mm256_set1_ps(*w_mx), _mm256_set1_ps(*w_mn));
    let (mut vrmax, mut vrmin) = (_mm256_set1_ps(*r0_mx), _mm256_set1_ps(*r0_mn));
    let mut i = 0;
    while i + 8 <= len {
        let mask = mask8_bits(sup, i);
        if mask == 0 {
            i += 8;
            continue;
        }
        // SAFETY: `i + 8 <= len` and slice lengths asserted above.
        let (a0, w) = unsafe {
            let a0 = _mm256_loadu_ps(p0.add(i));
            let a1 = _mm256_loadu_ps(p1.add(i));
            let w = eval_work2_f32x8(a0, a1, i00, i01, i10, i11, zero);
            _mm256_storeu_ps(wp.add(i), w);
            (a0, w)
        };
        if mask == 0x0101_0101_0101_0101 {
            if TRACK_R0 {
                update_minmax_f32x8(a0, &mut vrmax, &mut vrmin);
            }
            update_minmax_f32x8(w, &mut vwmax, &mut vwmin);
        } else {
            let m = mask8_ps(mask);
            if TRACK_R0 {
                update_minmax_masked_f32x8(a0, m, neg_inf, pos_inf, &mut vrmax, &mut vrmin);
            }
            update_minmax_masked_f32x8(w, m, neg_inf, pos_inf, &mut vwmax, &mut vwmin);
        }
        i += 8;
    }
    fold_minmax_f32x8(vwmax, vwmin, w_mx, w_mn);
    if TRACK_R0 {
        fold_minmax_f32x8(vrmax, vrmin, r0_mx, r0_mn);
    }
    while i < len {
        if sup[i] {
            if TRACK_R0 {
                fold_scalar_minmax_f32(r0[i], r0_mx, r0_mn);
            }
            let w = eval_work2_f32_scalar(r0[i], r1[i], inv);
            work_out[i] = w;
            fold_scalar_minmax_f32(w, w_mx, w_mn);
        }
        i += 1;
    }
}
