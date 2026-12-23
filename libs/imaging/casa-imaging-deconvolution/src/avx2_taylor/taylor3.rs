// SPDX-License-Identifier: LGPL-3.0-or-later
//! 3-term non-FMA x86_64 AVX2 `f32x8` Taylor kernels.

use std::arch::x86_64::*;

use super::{
    fold_minmax_f32x8, fold_scalar_minmax_f32, mask8_bits, mask8_ps, update_minmax_f32x8,
    update_minmax_masked_f32x8,
};

#[inline(always)]
pub(super) fn eval_work3_f32_scalar(r0: f32, r1: f32, r2: f32, inv: [f32; 9]) -> f32 {
    let c0 = ((0.0_f32 + inv[0] * r0) + inv[1] * r1) + inv[2] * r2;
    let c1 = ((0.0_f32 + inv[3] * r0) + inv[4] * r1) + inv[5] * r2;
    let c2 = ((0.0_f32 + inv[6] * r0) + inv[7] * r1) + inv[8] * r2;
    ((0.0_f32 + c0 * r0) + c1 * r1) + c2 * r2
}

#[target_feature(enable = "avx2,fma")]
#[inline]
fn splat_inv9(inv: [f32; 9]) -> [__m256; 9] {
    [
        _mm256_set1_ps(inv[0]),
        _mm256_set1_ps(inv[1]),
        _mm256_set1_ps(inv[2]),
        _mm256_set1_ps(inv[3]),
        _mm256_set1_ps(inv[4]),
        _mm256_set1_ps(inv[5]),
        _mm256_set1_ps(inv[6]),
        _mm256_set1_ps(inv[7]),
        _mm256_set1_ps(inv[8]),
    ]
}

#[target_feature(enable = "avx2,fma")]
#[inline]
fn eval_work3_f32x8(r0: __m256, r1: __m256, r2: __m256, inv: &[__m256; 9], zero: __m256) -> __m256 {
    let c0 = _mm256_add_ps(
        _mm256_add_ps(
            _mm256_add_ps(zero, _mm256_mul_ps(inv[0], r0)),
            _mm256_mul_ps(inv[1], r1),
        ),
        _mm256_mul_ps(inv[2], r2),
    );
    let c1 = _mm256_add_ps(
        _mm256_add_ps(
            _mm256_add_ps(zero, _mm256_mul_ps(inv[3], r0)),
            _mm256_mul_ps(inv[4], r1),
        ),
        _mm256_mul_ps(inv[5], r2),
    );
    let c2 = _mm256_add_ps(
        _mm256_add_ps(
            _mm256_add_ps(zero, _mm256_mul_ps(inv[6], r0)),
            _mm256_mul_ps(inv[7], r1),
        ),
        _mm256_mul_ps(inv[8], r2),
    );
    _mm256_add_ps(
        _mm256_add_ps(
            _mm256_add_ps(zero, _mm256_mul_ps(c0, r0)),
            _mm256_mul_ps(c1, r1),
        ),
        _mm256_mul_ps(c2, r2),
    )
}

/// Fused 3-term unmasked `f32x8` Hessian subtraction, work evaluation, and extrema tracking.
#[target_feature(enable = "avx2,fma")]
#[allow(clippy::too_many_arguments)]
pub(crate) fn taylor3_sub_solve_unmasked_col<const TRACK_R0: bool>(
    r0: &mut [f32],
    r1: &mut [f32],
    r2: &mut [f32],
    k: [&[f32]; 6],
    s: [f32; 3],
    inv: [f32; 9],
    work_out: &mut [f32],
    w_mx: &mut f32,
    w_mn: &mut f32,
    r0_mx: &mut f32,
    r0_mn: &mut f32,
) {
    let len = work_out.len();
    assert!(
        r0.len() >= len && r1.len() >= len && r2.len() >= len && k.iter().all(|x| x.len() >= len)
    );
    let (p0, p1, p2, wp) = (
        r0.as_mut_ptr(),
        r1.as_mut_ptr(),
        r2.as_mut_ptr(),
        work_out.as_mut_ptr(),
    );
    let (vs0, vs1, vs2, zero) = (
        _mm256_set1_ps(s[0]),
        _mm256_set1_ps(s[1]),
        _mm256_set1_ps(s[2]),
        _mm256_setzero_ps(),
    );
    let vinv = splat_inv9(inv);
    let (mut vwmax, mut vwmin) = (_mm256_set1_ps(*w_mx), _mm256_set1_ps(*w_mn));
    let (mut vrmax, mut vrmin) = (_mm256_set1_ps(*r0_mx), _mm256_set1_ps(*r0_mn));
    let mut i = 0;
    while i + 8 <= len {
        // SAFETY: `i + 8 <= len` and slice lengths asserted above.
        unsafe {
            let (k00, k01, k02) = (
                _mm256_loadu_ps(k[0].as_ptr().add(i)),
                _mm256_loadu_ps(k[1].as_ptr().add(i)),
                _mm256_loadu_ps(k[2].as_ptr().add(i)),
            );
            let (k11, k12, k22) = (
                _mm256_loadu_ps(k[3].as_ptr().add(i)),
                _mm256_loadu_ps(k[4].as_ptr().add(i)),
                _mm256_loadu_ps(k[5].as_ptr().add(i)),
            );
            let nr0 = _mm256_sub_ps(
                _mm256_sub_ps(
                    _mm256_sub_ps(_mm256_loadu_ps(p0.add(i)), _mm256_mul_ps(vs0, k00)),
                    _mm256_mul_ps(vs1, k01),
                ),
                _mm256_mul_ps(vs2, k02),
            );
            let nr1 = _mm256_sub_ps(
                _mm256_sub_ps(
                    _mm256_sub_ps(_mm256_loadu_ps(p1.add(i)), _mm256_mul_ps(vs0, k01)),
                    _mm256_mul_ps(vs1, k11),
                ),
                _mm256_mul_ps(vs2, k12),
            );
            let nr2 = _mm256_sub_ps(
                _mm256_sub_ps(
                    _mm256_sub_ps(_mm256_loadu_ps(p2.add(i)), _mm256_mul_ps(vs0, k02)),
                    _mm256_mul_ps(vs1, k12),
                ),
                _mm256_mul_ps(vs2, k22),
            );
            _mm256_storeu_ps(p0.add(i), nr0);
            _mm256_storeu_ps(p1.add(i), nr1);
            _mm256_storeu_ps(p2.add(i), nr2);
            if TRACK_R0 {
                update_minmax_f32x8(nr0, &mut vrmax, &mut vrmin);
            }
            let w = eval_work3_f32x8(nr0, nr1, nr2, &vinv, zero);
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
        let nr0 = r0[i] - s[0] * k[0][i] - s[1] * k[1][i] - s[2] * k[2][i];
        let nr1 = r1[i] - s[0] * k[1][i] - s[1] * k[3][i] - s[2] * k[4][i];
        let nr2 = r2[i] - s[0] * k[2][i] - s[1] * k[4][i] - s[2] * k[5][i];
        r0[i] = nr0;
        r1[i] = nr1;
        r2[i] = nr2;
        if TRACK_R0 {
            fold_scalar_minmax_f32(nr0, r0_mx, r0_mn);
        }
        let w = eval_work3_f32_scalar(nr0, nr1, nr2, inv);
        work_out[i] = w;
        fold_scalar_minmax_f32(w, w_mx, w_mn);
        i += 1;
    }
}

/// Fused 3-term masked `f32x8` Hessian subtraction, work evaluation, and extrema tracking.
#[target_feature(enable = "avx2,fma")]
#[allow(clippy::too_many_arguments)]
pub(crate) fn taylor3_sub_solve_masked_col<const TRACK_R0: bool>(
    r0: &mut [f32],
    r1: &mut [f32],
    r2: &mut [f32],
    sup: &[bool],
    k: [&[f32]; 6],
    s: [f32; 3],
    inv: [f32; 9],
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
            && r2.len() >= len
            && sup.len() >= len
            && k.iter().all(|x| x.len() >= len)
    );
    let (p0, p1, p2, wp) = (
        r0.as_mut_ptr(),
        r1.as_mut_ptr(),
        r2.as_mut_ptr(),
        work_out.as_mut_ptr(),
    );
    let (vs0, vs1, vs2, zero) = (
        _mm256_set1_ps(s[0]),
        _mm256_set1_ps(s[1]),
        _mm256_set1_ps(s[2]),
        _mm256_setzero_ps(),
    );
    let (neg_inf, pos_inf) = (
        _mm256_set1_ps(f32::NEG_INFINITY),
        _mm256_set1_ps(f32::INFINITY),
    );
    let vinv = splat_inv9(inv);
    let (mut vwmax, mut vwmin) = (_mm256_set1_ps(*w_mx), _mm256_set1_ps(*w_mn));
    let (mut vrmax, mut vrmin) = (_mm256_set1_ps(*r0_mx), _mm256_set1_ps(*r0_mn));
    let mut i = 0;
    while i + 8 <= len {
        // SAFETY: `i + 8 <= len` and slice lengths asserted above.
        let (nr0, nr1, nr2) = unsafe {
            let (k00, k01, k02) = (
                _mm256_loadu_ps(k[0].as_ptr().add(i)),
                _mm256_loadu_ps(k[1].as_ptr().add(i)),
                _mm256_loadu_ps(k[2].as_ptr().add(i)),
            );
            let (k11, k12, k22) = (
                _mm256_loadu_ps(k[3].as_ptr().add(i)),
                _mm256_loadu_ps(k[4].as_ptr().add(i)),
                _mm256_loadu_ps(k[5].as_ptr().add(i)),
            );
            let nr0 = _mm256_sub_ps(
                _mm256_sub_ps(
                    _mm256_sub_ps(_mm256_loadu_ps(p0.add(i)), _mm256_mul_ps(vs0, k00)),
                    _mm256_mul_ps(vs1, k01),
                ),
                _mm256_mul_ps(vs2, k02),
            );
            let nr1 = _mm256_sub_ps(
                _mm256_sub_ps(
                    _mm256_sub_ps(_mm256_loadu_ps(p1.add(i)), _mm256_mul_ps(vs0, k01)),
                    _mm256_mul_ps(vs1, k11),
                ),
                _mm256_mul_ps(vs2, k12),
            );
            let nr2 = _mm256_sub_ps(
                _mm256_sub_ps(
                    _mm256_sub_ps(_mm256_loadu_ps(p2.add(i)), _mm256_mul_ps(vs0, k02)),
                    _mm256_mul_ps(vs1, k12),
                ),
                _mm256_mul_ps(vs2, k22),
            );
            _mm256_storeu_ps(p0.add(i), nr0);
            _mm256_storeu_ps(p1.add(i), nr1);
            _mm256_storeu_ps(p2.add(i), nr2);
            (nr0, nr1, nr2)
        };
        let mask = mask8_bits(sup, i);
        if mask != 0 {
            let w = eval_work3_f32x8(nr0, nr1, nr2, &vinv, zero);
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
        let nr0 = r0[i] - s[0] * k[0][i] - s[1] * k[1][i] - s[2] * k[2][i];
        let nr1 = r1[i] - s[0] * k[1][i] - s[1] * k[3][i] - s[2] * k[4][i];
        let nr2 = r2[i] - s[0] * k[2][i] - s[1] * k[4][i] - s[2] * k[5][i];
        r0[i] = nr0;
        r1[i] = nr1;
        r2[i] = nr2;
        if sup[i] {
            if TRACK_R0 {
                fold_scalar_minmax_f32(nr0, r0_mx, r0_mn);
            }
            let w = eval_work3_f32_scalar(nr0, nr1, nr2, inv);
            work_out[i] = w;
            fold_scalar_minmax_f32(w, w_mx, w_mn);
        }
        i += 1;
    }
}

/// Evaluate 3-term `f32x8` work values and extrema on an unmasked column segment.
#[target_feature(enable = "avx2,fma")]
#[allow(clippy::too_many_arguments)]
pub(crate) fn taylor3_eval_unmasked_col<const TRACK_R0: bool>(
    r0: &[f32],
    r1: &[f32],
    r2: &[f32],
    inv: [f32; 9],
    work_out: &mut [f32],
    w_mx: &mut f32,
    w_mn: &mut f32,
    r0_mx: &mut f32,
    r0_mn: &mut f32,
) {
    let len = work_out.len();
    assert!(r0.len() >= len && r1.len() >= len && r2.len() >= len);
    let (p0, p1, p2, wp) = (r0.as_ptr(), r1.as_ptr(), r2.as_ptr(), work_out.as_mut_ptr());
    let zero = _mm256_setzero_ps();
    let vinv = splat_inv9(inv);
    let (mut vwmax, mut vwmin) = (_mm256_set1_ps(*w_mx), _mm256_set1_ps(*w_mn));
    let (mut vrmax, mut vrmin) = (_mm256_set1_ps(*r0_mx), _mm256_set1_ps(*r0_mn));
    let mut i = 0;
    while i + 8 <= len {
        // SAFETY: `i + 8 <= len` and slice lengths asserted above.
        unsafe {
            let a0 = _mm256_loadu_ps(p0.add(i));
            let a1 = _mm256_loadu_ps(p1.add(i));
            let a2 = _mm256_loadu_ps(p2.add(i));
            if TRACK_R0 {
                update_minmax_f32x8(a0, &mut vrmax, &mut vrmin);
            }
            let w = eval_work3_f32x8(a0, a1, a2, &vinv, zero);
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
        let w = eval_work3_f32_scalar(r0[i], r1[i], r2[i], inv);
        work_out[i] = w;
        fold_scalar_minmax_f32(w, w_mx, w_mn);
        i += 1;
    }
}

/// Evaluate 3-term `f32x8` work values and extrema on a masked column segment.
#[target_feature(enable = "avx2,fma")]
#[allow(clippy::too_many_arguments)]
pub(crate) fn taylor3_eval_masked_col<const TRACK_R0: bool>(
    r0: &[f32],
    r1: &[f32],
    r2: &[f32],
    sup: &[bool],
    inv: [f32; 9],
    work_out: &mut [f32],
    w_mx: &mut f32,
    w_mn: &mut f32,
    r0_mx: &mut f32,
    r0_mn: &mut f32,
) {
    let len = work_out.len();
    assert!(r0.len() >= len && r1.len() >= len && r2.len() >= len && sup.len() >= len);
    let (p0, p1, p2, wp) = (r0.as_ptr(), r1.as_ptr(), r2.as_ptr(), work_out.as_mut_ptr());
    let zero = _mm256_setzero_ps();
    let (neg_inf, pos_inf) = (
        _mm256_set1_ps(f32::NEG_INFINITY),
        _mm256_set1_ps(f32::INFINITY),
    );
    let vinv = splat_inv9(inv);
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
            let a2 = _mm256_loadu_ps(p2.add(i));
            let w = eval_work3_f32x8(a0, a1, a2, &vinv, zero);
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
            let w = eval_work3_f32_scalar(r0[i], r1[i], r2[i], inv);
            work_out[i] = w;
            fold_scalar_minmax_f32(w, w_mx, w_mn);
        }
        i += 1;
    }
}
