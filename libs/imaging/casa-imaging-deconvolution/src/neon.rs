// SPDX-License-Identifier: LGPL-3.0-or-later
//! AArch64 NEON inner loops for patch subtraction and multi-term pixel solves.
//!
//! Every kernel avoids fused multiply-add instructions (`vfmaq`/`vfmsq`) so
//! results match portable IEEE-754 scalar arithmetic bit-for-bit, including
//! NaN handling and signed-zero semantics used by casacore tie-breaking.

use std::arch::aarch64::{
    float32x4_t, float64x2_t, uint64x2_t, vaddq_f32, vaddq_f64, vbslq_f64, vcgtq_f64, vcltq_f64,
    vcombine_f32, vcvt_f32_f64, vcvt_f64_f32, vcvt_high_f64_f32, vdupq_n_f32, vdupq_n_f64,
    vdupq_n_u64, vget_low_f32, vgetq_lane_f64, vld1q_f64, vmulq_f32, vmulq_f64, vsetq_lane_u64,
    vst1q_f64, vsubq_f64,
};

#[inline(always)]
fn mask2_u64(s0: bool, s1: bool) -> uint64x2_t {
    let m0 = 0_u64.wrapping_sub(u64::from(s0));
    let m1 = 0_u64.wrapping_sub(u64::from(s1));
    // SAFETY: pure register NEON construct with no memory access.
    unsafe { vsetq_lane_u64::<1>(m1, vdupq_n_u64(m0)) }
}

#[inline(always)]
fn mask4_bits(sup: &[bool], i: usize) -> u32 {
    u32::from_ne_bytes([
        u8::from(sup[i]),
        u8::from(sup[i + 1]),
        u8::from(sup[i + 2]),
        u8::from(sup[i + 3]),
    ])
}

#[inline(always)]
fn update_minmax_f64x2(val: float64x2_t, vmax: &mut float64x2_t, vmin: &mut float64x2_t) {
    // SAFETY: pure register NEON comparisons and selects matching strict `>` / `<`.
    unsafe {
        *vmax = vbslq_f64(vcgtq_f64(val, *vmax), val, *vmax);
        *vmin = vbslq_f64(vcltq_f64(val, *vmin), val, *vmin);
    }
}

#[inline(always)]
fn update_minmax_masked_f64x2(
    val: float64x2_t,
    sup_mask: uint64x2_t,
    neg_inf: float64x2_t,
    pos_inf: float64x2_t,
    vmax: &mut float64x2_t,
    vmin: &mut float64x2_t,
) {
    // SAFETY: pure register NEON selects and comparisons matching strict `>` / `<`.
    unsafe {
        let max_cand = vbslq_f64(sup_mask, val, neg_inf);
        let min_cand = vbslq_f64(sup_mask, val, pos_inf);
        *vmax = vbslq_f64(vcgtq_f64(max_cand, *vmax), max_cand, *vmax);
        *vmin = vbslq_f64(vcltq_f64(min_cand, *vmin), min_cand, *vmin);
    }
}

#[inline(always)]
fn fold_minmax_1(vmax: float64x2_t, vmin: float64x2_t, mx: &mut f64, mn: &mut f64) {
    // SAFETY: pure register lane extracts.
    let (hi0, hi1, lo0, lo1) = unsafe {
        (
            vgetq_lane_f64::<0>(vmax),
            vgetq_lane_f64::<1>(vmax),
            vgetq_lane_f64::<0>(vmin),
            vgetq_lane_f64::<1>(vmin),
        )
    };
    if hi0 > *mx {
        *mx = hi0;
    }
    if hi1 > *mx {
        *mx = hi1;
    }
    if lo0 < *mn {
        *mn = lo0;
    }
    if lo1 < *mn {
        *mn = lo1;
    }
}

#[inline(always)]
fn fold_minmax_2(
    vmax_lo: float64x2_t,
    vmax_hi: float64x2_t,
    vmin_lo: float64x2_t,
    vmin_hi: float64x2_t,
    mx: &mut f64,
    mn: &mut f64,
) {
    fold_minmax_1(vmax_lo, vmin_lo, mx, mn);
    fold_minmax_1(vmax_hi, vmin_hi, mx, mn);
}

#[inline(always)]
fn fold_scalar_minmax(value: f64, mx: &mut f64, mn: &mut f64) {
    if value > *mx {
        *mx = value;
    }
    if value < *mn {
        *mn = value;
    }
}

/// Subtract `s0 * k0` from `dst` using non-FMA NEON `f64x2`.
pub(crate) fn sub1_f64(dst: &mut [f64], k0: &[f64], s0: f64) {
    let len = dst.len();
    assert!(k0.len() >= len);
    let dp = dst.as_mut_ptr();
    let kp0 = k0.as_ptr();
    let mut i = 0;
    // SAFETY: bounds checked by `assert!` and loop conditions; non-FMA AArch64 NEON.
    unsafe {
        let vs0 = vdupq_n_f64(s0);
        while i + 4 <= len {
            let d0 = vld1q_f64(dp.add(i));
            let a0 = vld1q_f64(kp0.add(i));
            let d1 = vld1q_f64(dp.add(i + 2));
            let a1 = vld1q_f64(kp0.add(i + 2));
            vst1q_f64(dp.add(i), vsubq_f64(d0, vmulq_f64(vs0, a0)));
            vst1q_f64(dp.add(i + 2), vsubq_f64(d1, vmulq_f64(vs0, a1)));
            i += 4;
        }
        if i + 2 <= len {
            let d0 = vld1q_f64(dp.add(i));
            let a0 = vld1q_f64(kp0.add(i));
            vst1q_f64(dp.add(i), vsubq_f64(d0, vmulq_f64(vs0, a0)));
            i += 2;
        }
    }
    if i < len {
        dst[i] -= s0 * k0[i];
    }
}

/// Subtract `s0 * k0` then `s1 * k1` from `dst` using non-FMA NEON `f64x2`.
pub(crate) fn sub2_f64(dst: &mut [f64], k0: &[f64], s0: f64, k1: &[f64], s1: f64) {
    let len = dst.len();
    assert!(k0.len() >= len && k1.len() >= len);
    let dp = dst.as_mut_ptr();
    let kp0 = k0.as_ptr();
    let kp1 = k1.as_ptr();
    let mut i = 0;
    // SAFETY: bounds checked by `assert!` and loop conditions; non-FMA AArch64 NEON.
    unsafe {
        let vs0 = vdupq_n_f64(s0);
        let vs1 = vdupq_n_f64(s1);
        while i + 2 <= len {
            let d = vld1q_f64(dp.add(i));
            let a = vld1q_f64(kp0.add(i));
            let b = vld1q_f64(kp1.add(i));
            let out = vsubq_f64(vsubq_f64(d, vmulq_f64(vs0, a)), vmulq_f64(vs1, b));
            vst1q_f64(dp.add(i), out);
            i += 2;
        }
    }
    if i < len {
        dst[i] = dst[i] - s0 * k0[i] - s1 * k1[i];
    }
}

/// Subtract `s0 * k0`, `s1 * k1`, then `s2 * k2` from `dst` using non-FMA NEON `f64x2`.
pub(crate) fn sub3_f64(
    dst: &mut [f64],
    k0: &[f64],
    s0: f64,
    k1: &[f64],
    s1: f64,
    k2: &[f64],
    s2: f64,
) {
    let len = dst.len();
    assert!(k0.len() >= len && k1.len() >= len && k2.len() >= len);
    let dp = dst.as_mut_ptr();
    let kp0 = k0.as_ptr();
    let kp1 = k1.as_ptr();
    let kp2 = k2.as_ptr();
    let mut i = 0;
    // SAFETY: bounds checked by `assert!` and loop conditions; non-FMA AArch64 NEON.
    unsafe {
        let vs0 = vdupq_n_f64(s0);
        let vs1 = vdupq_n_f64(s1);
        let vs2 = vdupq_n_f64(s2);
        while i + 2 <= len {
            let d = vld1q_f64(dp.add(i));
            let a = vld1q_f64(kp0.add(i));
            let b = vld1q_f64(kp1.add(i));
            let c = vld1q_f64(kp2.add(i));
            let out = vsubq_f64(
                vsubq_f64(vsubq_f64(d, vmulq_f64(vs0, a)), vmulq_f64(vs1, b)),
                vmulq_f64(vs2, c),
            );
            vst1q_f64(dp.add(i), out);
            i += 2;
        }
    }
    if i < len {
        dst[i] = dst[i] - s0 * k0[i] - s1 * k1[i] - s2 * k2[i];
    }
}

/// Subtract `s0 * k0` from `dst` and track exact unmasked min/max.
pub(crate) fn sub1_minmax_unmasked_f64(
    dst: &mut [f64],
    k0: &[f64],
    s0: f64,
    mx: &mut f64,
    mn: &mut f64,
) {
    let len = dst.len();
    assert!(k0.len() >= len);
    let dp = dst.as_mut_ptr();
    let kp0 = k0.as_ptr();
    let mut i = 0;
    // SAFETY: bounds checked by `assert!` and loop conditions; non-FMA AArch64 NEON.
    let (mut vmax, mut vmin) = unsafe { (vdupq_n_f64(*mx), vdupq_n_f64(*mn)) };
    unsafe {
        let vs0 = vdupq_n_f64(s0);
        while i + 2 <= len {
            let val = vsubq_f64(vld1q_f64(dp.add(i)), vmulq_f64(vs0, vld1q_f64(kp0.add(i))));
            vst1q_f64(dp.add(i), val);
            update_minmax_f64x2(val, &mut vmax, &mut vmin);
            i += 2;
        }
    }
    fold_minmax_1(vmax, vmin, mx, mn);
    if i < len {
        let val = dst[i] - s0 * k0[i];
        dst[i] = val;
        fold_scalar_minmax(val, mx, mn);
    }
}

/// Subtract `s0 * k0` then `s1 * k1` from `dst` and track exact unmasked min/max.
pub(crate) fn sub2_minmax_unmasked_f64(
    dst: &mut [f64],
    k0: &[f64],
    s0: f64,
    k1: &[f64],
    s1: f64,
    mx: &mut f64,
    mn: &mut f64,
) {
    let len = dst.len();
    assert!(k0.len() >= len && k1.len() >= len);
    let dp = dst.as_mut_ptr();
    let kp0 = k0.as_ptr();
    let kp1 = k1.as_ptr();
    let mut i = 0;
    // SAFETY: bounds checked by `assert!` and loop conditions; non-FMA AArch64 NEON.
    let (mut vmax, mut vmin) = unsafe { (vdupq_n_f64(*mx), vdupq_n_f64(*mn)) };
    unsafe {
        let vs0 = vdupq_n_f64(s0);
        let vs1 = vdupq_n_f64(s1);
        while i + 2 <= len {
            let d = vld1q_f64(dp.add(i));
            let val = vsubq_f64(
                vsubq_f64(d, vmulq_f64(vs0, vld1q_f64(kp0.add(i)))),
                vmulq_f64(vs1, vld1q_f64(kp1.add(i))),
            );
            vst1q_f64(dp.add(i), val);
            update_minmax_f64x2(val, &mut vmax, &mut vmin);
            i += 2;
        }
    }
    fold_minmax_1(vmax, vmin, mx, mn);
    if i < len {
        let val = dst[i] - s0 * k0[i] - s1 * k1[i];
        dst[i] = val;
        fold_scalar_minmax(val, mx, mn);
    }
}

/// Subtract `s0 * k0`, `s1 * k1`, then `s2 * k2` from `dst` and track exact unmasked min/max.
#[allow(clippy::too_many_arguments)]
pub(crate) fn sub3_minmax_unmasked_f64(
    dst: &mut [f64],
    k0: &[f64],
    s0: f64,
    k1: &[f64],
    s1: f64,
    k2: &[f64],
    s2: f64,
    mx: &mut f64,
    mn: &mut f64,
) {
    let len = dst.len();
    assert!(k0.len() >= len && k1.len() >= len && k2.len() >= len);
    let dp = dst.as_mut_ptr();
    let kp0 = k0.as_ptr();
    let kp1 = k1.as_ptr();
    let kp2 = k2.as_ptr();
    let mut i = 0;
    // SAFETY: bounds checked by `assert!` and loop conditions; non-FMA AArch64 NEON.
    let (mut vmax, mut vmin) = unsafe { (vdupq_n_f64(*mx), vdupq_n_f64(*mn)) };
    unsafe {
        let vs0 = vdupq_n_f64(s0);
        let vs1 = vdupq_n_f64(s1);
        let vs2 = vdupq_n_f64(s2);
        while i + 2 <= len {
            let d = vld1q_f64(dp.add(i));
            let val = vsubq_f64(
                vsubq_f64(
                    vsubq_f64(d, vmulq_f64(vs0, vld1q_f64(kp0.add(i)))),
                    vmulq_f64(vs1, vld1q_f64(kp1.add(i))),
                ),
                vmulq_f64(vs2, vld1q_f64(kp2.add(i))),
            );
            vst1q_f64(dp.add(i), val);
            update_minmax_f64x2(val, &mut vmax, &mut vmin);
            i += 2;
        }
    }
    fold_minmax_1(vmax, vmin, mx, mn);
    if i < len {
        let val = dst[i] - s0 * k0[i] - s1 * k1[i] - s2 * k2[i];
        dst[i] = val;
        fold_scalar_minmax(val, mx, mn);
    }
}

/// Subtract `s0 * k0` from `dst` and track exact masked min/max.
pub(crate) fn sub1_minmax_masked_f64(
    dst: &mut [f64],
    sup: &[bool],
    k0: &[f64],
    s0: f64,
    mx: &mut f64,
    mn: &mut f64,
) {
    let len = dst.len();
    assert!(sup.len() >= len && k0.len() >= len);
    let dp = dst.as_mut_ptr();
    let kp0 = k0.as_ptr();
    let mut i = 0;
    // SAFETY: bounds checked by `assert!` and loop conditions; non-FMA AArch64 NEON.
    let (mut vmax, mut vmin, neg_inf, pos_inf) = unsafe {
        (
            vdupq_n_f64(*mx),
            vdupq_n_f64(*mn),
            vdupq_n_f64(f64::NEG_INFINITY),
            vdupq_n_f64(f64::INFINITY),
        )
    };
    unsafe {
        let vs0 = vdupq_n_f64(s0);
        while i + 2 <= len {
            let val = vsubq_f64(vld1q_f64(dp.add(i)), vmulq_f64(vs0, vld1q_f64(kp0.add(i))));
            vst1q_f64(dp.add(i), val);
            let m = mask2_u64(sup[i], sup[i + 1]);
            update_minmax_masked_f64x2(val, m, neg_inf, pos_inf, &mut vmax, &mut vmin);
            i += 2;
        }
    }
    fold_minmax_1(vmax, vmin, mx, mn);
    if i < len {
        let val = dst[i] - s0 * k0[i];
        dst[i] = val;
        if sup[i] {
            fold_scalar_minmax(val, mx, mn);
        }
    }
}

/// Subtract `s0 * k0` then `s1 * k1` from `dst` and track exact masked min/max.
#[allow(clippy::too_many_arguments)]
pub(crate) fn sub2_minmax_masked_f64(
    dst: &mut [f64],
    sup: &[bool],
    k0: &[f64],
    s0: f64,
    k1: &[f64],
    s1: f64,
    mx: &mut f64,
    mn: &mut f64,
) {
    let len = dst.len();
    assert!(sup.len() >= len && k0.len() >= len && k1.len() >= len);
    let dp = dst.as_mut_ptr();
    let kp0 = k0.as_ptr();
    let kp1 = k1.as_ptr();
    let mut i = 0;
    // SAFETY: bounds checked by `assert!` and loop conditions; non-FMA AArch64 NEON.
    let (mut vmax, mut vmin, neg_inf, pos_inf) = unsafe {
        (
            vdupq_n_f64(*mx),
            vdupq_n_f64(*mn),
            vdupq_n_f64(f64::NEG_INFINITY),
            vdupq_n_f64(f64::INFINITY),
        )
    };
    unsafe {
        let vs0 = vdupq_n_f64(s0);
        let vs1 = vdupq_n_f64(s1);
        while i + 2 <= len {
            let d = vld1q_f64(dp.add(i));
            let val = vsubq_f64(
                vsubq_f64(d, vmulq_f64(vs0, vld1q_f64(kp0.add(i)))),
                vmulq_f64(vs1, vld1q_f64(kp1.add(i))),
            );
            vst1q_f64(dp.add(i), val);
            let m = mask2_u64(sup[i], sup[i + 1]);
            update_minmax_masked_f64x2(val, m, neg_inf, pos_inf, &mut vmax, &mut vmin);
            i += 2;
        }
    }
    fold_minmax_1(vmax, vmin, mx, mn);
    if i < len {
        let val = dst[i] - s0 * k0[i] - s1 * k1[i];
        dst[i] = val;
        if sup[i] {
            fold_scalar_minmax(val, mx, mn);
        }
    }
}

/// Subtract `s0 * k0`, `s1 * k1`, then `s2 * k2` from `dst` and track exact masked min/max.
#[allow(clippy::too_many_arguments)]
pub(crate) fn sub3_minmax_masked_f64(
    dst: &mut [f64],
    sup: &[bool],
    k0: &[f64],
    s0: f64,
    k1: &[f64],
    s1: f64,
    k2: &[f64],
    s2: f64,
    mx: &mut f64,
    mn: &mut f64,
) {
    let len = dst.len();
    assert!(sup.len() >= len && k0.len() >= len && k1.len() >= len && k2.len() >= len);
    let dp = dst.as_mut_ptr();
    let kp0 = k0.as_ptr();
    let kp1 = k1.as_ptr();
    let kp2 = k2.as_ptr();
    let mut i = 0;
    // SAFETY: bounds checked by `assert!` and loop conditions; non-FMA AArch64 NEON.
    let (mut vmax, mut vmin, neg_inf, pos_inf) = unsafe {
        (
            vdupq_n_f64(*mx),
            vdupq_n_f64(*mn),
            vdupq_n_f64(f64::NEG_INFINITY),
            vdupq_n_f64(f64::INFINITY),
        )
    };
    unsafe {
        let vs0 = vdupq_n_f64(s0);
        let vs1 = vdupq_n_f64(s1);
        let vs2 = vdupq_n_f64(s2);
        while i + 2 <= len {
            let d = vld1q_f64(dp.add(i));
            let val = vsubq_f64(
                vsubq_f64(
                    vsubq_f64(d, vmulq_f64(vs0, vld1q_f64(kp0.add(i)))),
                    vmulq_f64(vs1, vld1q_f64(kp1.add(i))),
                ),
                vmulq_f64(vs2, vld1q_f64(kp2.add(i))),
            );
            vst1q_f64(dp.add(i), val);
            let m = mask2_u64(sup[i], sup[i + 1]);
            update_minmax_masked_f64x2(val, m, neg_inf, pos_inf, &mut vmax, &mut vmin);
            i += 2;
        }
    }
    fold_minmax_1(vmax, vmin, mx, mn);
    if i < len {
        let val = dst[i] - s0 * k0[i] - s1 * k1[i] - s2 * k2[i];
        dst[i] = val;
        if sup[i] {
            fold_scalar_minmax(val, mx, mn);
        }
    }
}

#[inline(always)]
#[allow(clippy::too_many_arguments)]
fn eval_term2_4(
    r0_lo: float64x2_t,
    r0_hi: float64x2_t,
    r1_lo: float64x2_t,
    r1_hi: float64x2_t,
    i00: float32x4_t,
    i01: float32x4_t,
    i10: float32x4_t,
    i11: float32x4_t,
    zero_f: float32x4_t,
    zero_d: float64x2_t,
) -> (float64x2_t, float64x2_t) {
    // SAFETY: pure register non-FMA NEON ops matching `sum::<f32>()` seeded at `+0.0`.
    unsafe {
        let r0_f = vcombine_f32(vcvt_f32_f64(r0_lo), vcvt_f32_f64(r0_hi));
        let r1_f = vcombine_f32(vcvt_f32_f64(r1_lo), vcvt_f32_f64(r1_hi));
        let c0_f = vaddq_f32(
            vaddq_f32(zero_f, vmulq_f32(i00, r0_f)),
            vmulq_f32(i01, r1_f),
        );
        let c1_f = vaddq_f32(
            vaddq_f32(zero_f, vmulq_f32(i10, r0_f)),
            vmulq_f32(i11, r1_f),
        );
        let c0_lo = vcvt_f64_f32(vget_low_f32(c0_f));
        let c0_hi = vcvt_high_f64_f32(c0_f);
        let c1_lo = vcvt_f64_f32(vget_low_f32(c1_f));
        let c1_hi = vcvt_high_f64_f32(c1_f);
        let w_lo = vaddq_f64(
            vaddq_f64(zero_d, vmulq_f64(c0_lo, r0_lo)),
            vmulq_f64(c1_lo, r1_lo),
        );
        let w_hi = vaddq_f64(
            vaddq_f64(zero_d, vmulq_f64(c0_hi, r0_hi)),
            vmulq_f64(c1_hi, r1_hi),
        );
        (w_lo, w_hi)
    }
}

#[inline(always)]
#[allow(clippy::too_many_arguments)]
fn eval_term3_4(
    r0_lo: float64x2_t,
    r0_hi: float64x2_t,
    r1_lo: float64x2_t,
    r1_hi: float64x2_t,
    r2_lo: float64x2_t,
    r2_hi: float64x2_t,
    inv: &[float32x4_t; 9],
    zero_f: float32x4_t,
    zero_d: float64x2_t,
) -> (float64x2_t, float64x2_t) {
    // SAFETY: pure register non-FMA NEON ops matching `sum::<f32>()` seeded at `+0.0`.
    unsafe {
        let r0_f = vcombine_f32(vcvt_f32_f64(r0_lo), vcvt_f32_f64(r0_hi));
        let r1_f = vcombine_f32(vcvt_f32_f64(r1_lo), vcvt_f32_f64(r1_hi));
        let r2_f = vcombine_f32(vcvt_f32_f64(r2_lo), vcvt_f32_f64(r2_hi));
        let c0_f = vaddq_f32(
            vaddq_f32(
                vaddq_f32(zero_f, vmulq_f32(inv[0], r0_f)),
                vmulq_f32(inv[1], r1_f),
            ),
            vmulq_f32(inv[2], r2_f),
        );
        let c1_f = vaddq_f32(
            vaddq_f32(
                vaddq_f32(zero_f, vmulq_f32(inv[3], r0_f)),
                vmulq_f32(inv[4], r1_f),
            ),
            vmulq_f32(inv[5], r2_f),
        );
        let c2_f = vaddq_f32(
            vaddq_f32(
                vaddq_f32(zero_f, vmulq_f32(inv[6], r0_f)),
                vmulq_f32(inv[7], r1_f),
            ),
            vmulq_f32(inv[8], r2_f),
        );
        let c0_lo = vcvt_f64_f32(vget_low_f32(c0_f));
        let c0_hi = vcvt_high_f64_f32(c0_f);
        let c1_lo = vcvt_f64_f32(vget_low_f32(c1_f));
        let c1_hi = vcvt_high_f64_f32(c1_f);
        let c2_lo = vcvt_f64_f32(vget_low_f32(c2_f));
        let c2_hi = vcvt_high_f64_f32(c2_f);
        let w_lo = vaddq_f64(
            vaddq_f64(
                vaddq_f64(zero_d, vmulq_f64(c0_lo, r0_lo)),
                vmulq_f64(c1_lo, r1_lo),
            ),
            vmulq_f64(c2_lo, r2_lo),
        );
        let w_hi = vaddq_f64(
            vaddq_f64(
                vaddq_f64(zero_d, vmulq_f64(c0_hi, r0_hi)),
                vmulq_f64(c1_hi, r1_hi),
            ),
            vmulq_f64(c2_hi, r2_hi),
        );
        (w_lo, w_hi)
    }
}

#[inline(always)]
fn solve2_scalar(r0: f64, r1: f64, inv_f: [f32; 4]) -> f64 {
    let r0_f = r0 as f32;
    let r1_f = r1 as f32;
    let c0 = f64::from((0.0_f32 + inv_f[0] * r0_f) + inv_f[1] * r1_f);
    let c1 = f64::from((0.0_f32 + inv_f[2] * r0_f) + inv_f[3] * r1_f);
    (0.0 + c0 * r0) + c1 * r1
}

#[inline(always)]
fn solve3_scalar(r0: f64, r1: f64, r2: f64, inv_f: [f32; 9]) -> f64 {
    let r0_f = r0 as f32;
    let r1_f = r1 as f32;
    let r2_f = r2 as f32;
    let c0 = f64::from(((0.0_f32 + inv_f[0] * r0_f) + inv_f[1] * r1_f) + inv_f[2] * r2_f);
    let c1 = f64::from(((0.0_f32 + inv_f[3] * r0_f) + inv_f[4] * r1_f) + inv_f[5] * r2_f);
    let c2 = f64::from(((0.0_f32 + inv_f[6] * r0_f) + inv_f[7] * r1_f) + inv_f[8] * r2_f);
    ((0.0 + c0 * r0) + c1 * r1) + c2 * r2
}

/// Solve 1-term Taylor work values over an unmasked column segment using non-FMA NEON.
pub(crate) fn solve1_unmasked_col(
    dst: &mut [f64],
    r0: &[f64],
    inv0: f64,
    mx: &mut f64,
    mn: &mut f64,
) {
    let len = dst.len();
    assert!(r0.len() >= len);
    let dp = dst.as_mut_ptr();
    let p0 = r0.as_ptr();
    let mut i = 0;
    // SAFETY: bounds checked by `assert!` and loop conditions; non-FMA AArch64 NEON.
    let (mut vmax, mut vmin, zero_d, vinv0) = unsafe {
        (
            vdupq_n_f64(*mx),
            vdupq_n_f64(*mn),
            vdupq_n_f64(0.0),
            vdupq_n_f64(inv0),
        )
    };
    unsafe {
        while i + 2 <= len {
            let a = vld1q_f64(p0.add(i));
            let val = vaddq_f64(zero_d, vmulq_f64(vmulq_f64(vinv0, a), a));
            vst1q_f64(dp.add(i), val);
            update_minmax_f64x2(val, &mut vmax, &mut vmin);
            i += 2;
        }
    }
    fold_minmax_1(vmax, vmin, mx, mn);
    if i < len {
        let val = 0.0 + (inv0 * r0[i]) * r0[i];
        dst[i] = val;
        fold_scalar_minmax(val, mx, mn);
    }
}

/// Solve 1-term Taylor work values over a masked column segment, skipping unsupported pixels.
pub(crate) fn solve1_masked_col(
    dst: &mut [f64],
    sup: &[bool],
    r0: &[f64],
    inv0: f64,
    mx: &mut f64,
    mn: &mut f64,
) {
    let len = dst.len();
    assert!(sup.len() >= len && r0.len() >= len);
    let dp = dst.as_mut_ptr();
    let p0 = r0.as_ptr();
    let mut i = 0;
    // SAFETY: bounds checked by `assert!` and loop conditions; non-FMA AArch64 NEON.
    let (mut vmax_lo, mut vmax_hi, mut vmin_lo, mut vmin_hi, zero_d, vinv0) = unsafe {
        (
            vdupq_n_f64(*mx),
            vdupq_n_f64(*mx),
            vdupq_n_f64(*mn),
            vdupq_n_f64(*mn),
            vdupq_n_f64(0.0),
            vdupq_n_f64(inv0),
        )
    };
    while i + 4 <= len {
        let mask = mask4_bits(sup, i);
        if mask == 0 {
            i += 4;
            continue;
        }
        if mask == 0x0101_0101 {
            // SAFETY: `i + 4 <= len` and `assert!` guarantees valid slices.
            unsafe {
                let a_lo = vld1q_f64(p0.add(i));
                let a_hi = vld1q_f64(p0.add(i + 2));
                let w_lo = vaddq_f64(zero_d, vmulq_f64(vmulq_f64(vinv0, a_lo), a_lo));
                let w_hi = vaddq_f64(zero_d, vmulq_f64(vmulq_f64(vinv0, a_hi), a_hi));
                vst1q_f64(dp.add(i), w_lo);
                vst1q_f64(dp.add(i + 2), w_hi);
                update_minmax_f64x2(w_lo, &mut vmax_lo, &mut vmin_lo);
                update_minmax_f64x2(w_hi, &mut vmax_hi, &mut vmin_hi);
            }
        } else {
            for j in i..i + 4 {
                if sup[j] {
                    let val = 0.0 + (inv0 * r0[j]) * r0[j];
                    dst[j] = val;
                    fold_scalar_minmax(val, mx, mn);
                }
            }
        }
        i += 4;
    }
    fold_minmax_2(vmax_lo, vmax_hi, vmin_lo, vmin_hi, mx, mn);
    while i < len {
        if sup[i] {
            let val = 0.0 + (inv0 * r0[i]) * r0[i];
            dst[i] = val;
            fold_scalar_minmax(val, mx, mn);
        }
        i += 1;
    }
}

/// Solve 2-term Taylor work values over an unmasked column segment using non-FMA `f32x4`/`f64x2`.
pub(crate) fn solve2_unmasked_col(
    dst: &mut [f64],
    r0: &[f64],
    r1: &[f64],
    inv_f: [f32; 4],
    mx: &mut f64,
    mn: &mut f64,
) {
    let len = dst.len();
    assert!(r0.len() >= len && r1.len() >= len);
    let dp = dst.as_mut_ptr();
    let p0 = r0.as_ptr();
    let p1 = r1.as_ptr();
    let mut i = 0;
    // SAFETY: bounds checked by `assert!` and loop conditions; non-FMA AArch64 NEON.
    let (mut vmax_lo, mut vmax_hi, mut vmin_lo, mut vmin_hi, i00, i01, i10, i11, zero_f, zero_d) = unsafe {
        (
            vdupq_n_f64(*mx),
            vdupq_n_f64(*mx),
            vdupq_n_f64(*mn),
            vdupq_n_f64(*mn),
            vdupq_n_f32(inv_f[0]),
            vdupq_n_f32(inv_f[1]),
            vdupq_n_f32(inv_f[2]),
            vdupq_n_f32(inv_f[3]),
            vdupq_n_f32(0.0),
            vdupq_n_f64(0.0),
        )
    };
    while i + 4 <= len {
        // SAFETY: `i + 4 <= len` and `assert!` guarantees valid slices.
        unsafe {
            let (w_lo, w_hi) = eval_term2_4(
                vld1q_f64(p0.add(i)),
                vld1q_f64(p0.add(i + 2)),
                vld1q_f64(p1.add(i)),
                vld1q_f64(p1.add(i + 2)),
                i00,
                i01,
                i10,
                i11,
                zero_f,
                zero_d,
            );
            vst1q_f64(dp.add(i), w_lo);
            vst1q_f64(dp.add(i + 2), w_hi);
            update_minmax_f64x2(w_lo, &mut vmax_lo, &mut vmin_lo);
            update_minmax_f64x2(w_hi, &mut vmax_hi, &mut vmin_hi);
        }
        i += 4;
    }
    fold_minmax_2(vmax_lo, vmax_hi, vmin_lo, vmin_hi, mx, mn);
    while i < len {
        let val = solve2_scalar(r0[i], r1[i], inv_f);
        dst[i] = val;
        fold_scalar_minmax(val, mx, mn);
        i += 1;
    }
}

/// Solve 2-term Taylor work values over a masked column segment, skipping unsupported pixels.
#[allow(clippy::too_many_arguments)]
pub(crate) fn solve2_masked_col(
    dst: &mut [f64],
    sup: &[bool],
    r0: &[f64],
    r1: &[f64],
    inv_f: [f32; 4],
    mx: &mut f64,
    mn: &mut f64,
) {
    let len = dst.len();
    assert!(sup.len() >= len && r0.len() >= len && r1.len() >= len);
    let dp = dst.as_mut_ptr();
    let p0 = r0.as_ptr();
    let p1 = r1.as_ptr();
    let mut i = 0;
    // SAFETY: bounds checked by `assert!` and loop conditions; non-FMA AArch64 NEON.
    let (mut vmax_lo, mut vmax_hi, mut vmin_lo, mut vmin_hi, i00, i01, i10, i11, zero_f, zero_d) = unsafe {
        (
            vdupq_n_f64(*mx),
            vdupq_n_f64(*mx),
            vdupq_n_f64(*mn),
            vdupq_n_f64(*mn),
            vdupq_n_f32(inv_f[0]),
            vdupq_n_f32(inv_f[1]),
            vdupq_n_f32(inv_f[2]),
            vdupq_n_f32(inv_f[3]),
            vdupq_n_f32(0.0),
            vdupq_n_f64(0.0),
        )
    };
    while i + 4 <= len {
        let mask = mask4_bits(sup, i);
        if mask == 0 {
            i += 4;
            continue;
        }
        if mask == 0x0101_0101 {
            // SAFETY: `i + 4 <= len` and `assert!` guarantees valid slices.
            unsafe {
                let (w_lo, w_hi) = eval_term2_4(
                    vld1q_f64(p0.add(i)),
                    vld1q_f64(p0.add(i + 2)),
                    vld1q_f64(p1.add(i)),
                    vld1q_f64(p1.add(i + 2)),
                    i00,
                    i01,
                    i10,
                    i11,
                    zero_f,
                    zero_d,
                );
                vst1q_f64(dp.add(i), w_lo);
                vst1q_f64(dp.add(i + 2), w_hi);
                update_minmax_f64x2(w_lo, &mut vmax_lo, &mut vmin_lo);
                update_minmax_f64x2(w_hi, &mut vmax_hi, &mut vmin_hi);
            }
        } else {
            for j in i..i + 4 {
                if sup[j] {
                    let val = solve2_scalar(r0[j], r1[j], inv_f);
                    dst[j] = val;
                    fold_scalar_minmax(val, mx, mn);
                }
            }
        }
        i += 4;
    }
    fold_minmax_2(vmax_lo, vmax_hi, vmin_lo, vmin_hi, mx, mn);
    while i < len {
        if sup[i] {
            let val = solve2_scalar(r0[i], r1[i], inv_f);
            dst[i] = val;
            fold_scalar_minmax(val, mx, mn);
        }
        i += 1;
    }
}

/// Solve 3-term Taylor work values over an unmasked column segment using non-FMA `f32x4`/`f64x2`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn solve3_unmasked_col(
    dst: &mut [f64],
    r0: &[f64],
    r1: &[f64],
    r2: &[f64],
    inv_f: [f32; 9],
    mx: &mut f64,
    mn: &mut f64,
) {
    let len = dst.len();
    assert!(r0.len() >= len && r1.len() >= len && r2.len() >= len);
    let dp = dst.as_mut_ptr();
    let p0 = r0.as_ptr();
    let p1 = r1.as_ptr();
    let p2 = r2.as_ptr();
    let mut i = 0;
    // SAFETY: bounds checked by `assert!` and loop conditions; non-FMA AArch64 NEON.
    let (mut vmax_lo, mut vmax_hi, mut vmin_lo, mut vmin_hi, inv, zero_f, zero_d) = unsafe {
        (
            vdupq_n_f64(*mx),
            vdupq_n_f64(*mx),
            vdupq_n_f64(*mn),
            vdupq_n_f64(*mn),
            inv_f.map(|v| vdupq_n_f32(v)),
            vdupq_n_f32(0.0),
            vdupq_n_f64(0.0),
        )
    };
    while i + 4 <= len {
        // SAFETY: `i + 4 <= len` and `assert!` guarantees valid slices.
        unsafe {
            let (w_lo, w_hi) = eval_term3_4(
                vld1q_f64(p0.add(i)),
                vld1q_f64(p0.add(i + 2)),
                vld1q_f64(p1.add(i)),
                vld1q_f64(p1.add(i + 2)),
                vld1q_f64(p2.add(i)),
                vld1q_f64(p2.add(i + 2)),
                &inv,
                zero_f,
                zero_d,
            );
            vst1q_f64(dp.add(i), w_lo);
            vst1q_f64(dp.add(i + 2), w_hi);
            update_minmax_f64x2(w_lo, &mut vmax_lo, &mut vmin_lo);
            update_minmax_f64x2(w_hi, &mut vmax_hi, &mut vmin_hi);
        }
        i += 4;
    }
    fold_minmax_2(vmax_lo, vmax_hi, vmin_lo, vmin_hi, mx, mn);
    while i < len {
        let val = solve3_scalar(r0[i], r1[i], r2[i], inv_f);
        dst[i] = val;
        fold_scalar_minmax(val, mx, mn);
        i += 1;
    }
}

/// Solve 3-term Taylor work values over a masked column segment, skipping unsupported pixels.
#[allow(clippy::too_many_arguments)]
pub(crate) fn solve3_masked_col(
    dst: &mut [f64],
    sup: &[bool],
    r0: &[f64],
    r1: &[f64],
    r2: &[f64],
    inv_f: [f32; 9],
    mx: &mut f64,
    mn: &mut f64,
) {
    let len = dst.len();
    assert!(sup.len() >= len && r0.len() >= len && r1.len() >= len && r2.len() >= len);
    let dp = dst.as_mut_ptr();
    let p0 = r0.as_ptr();
    let p1 = r1.as_ptr();
    let p2 = r2.as_ptr();
    let mut i = 0;
    // SAFETY: bounds checked by `assert!` and loop conditions; non-FMA AArch64 NEON.
    let (mut vmax_lo, mut vmax_hi, mut vmin_lo, mut vmin_hi, inv, zero_f, zero_d) = unsafe {
        (
            vdupq_n_f64(*mx),
            vdupq_n_f64(*mx),
            vdupq_n_f64(*mn),
            vdupq_n_f64(*mn),
            inv_f.map(|v| vdupq_n_f32(v)),
            vdupq_n_f32(0.0),
            vdupq_n_f64(0.0),
        )
    };
    while i + 4 <= len {
        let mask = mask4_bits(sup, i);
        if mask == 0 {
            i += 4;
            continue;
        }
        if mask == 0x0101_0101 {
            // SAFETY: `i + 4 <= len` and `assert!` guarantees valid slices.
            unsafe {
                let (w_lo, w_hi) = eval_term3_4(
                    vld1q_f64(p0.add(i)),
                    vld1q_f64(p0.add(i + 2)),
                    vld1q_f64(p1.add(i)),
                    vld1q_f64(p1.add(i + 2)),
                    vld1q_f64(p2.add(i)),
                    vld1q_f64(p2.add(i + 2)),
                    &inv,
                    zero_f,
                    zero_d,
                );
                vst1q_f64(dp.add(i), w_lo);
                vst1q_f64(dp.add(i + 2), w_hi);
                update_minmax_f64x2(w_lo, &mut vmax_lo, &mut vmin_lo);
                update_minmax_f64x2(w_hi, &mut vmax_hi, &mut vmin_hi);
            }
        } else {
            for j in i..i + 4 {
                if sup[j] {
                    let val = solve3_scalar(r0[j], r1[j], r2[j], inv_f);
                    dst[j] = val;
                    fold_scalar_minmax(val, mx, mn);
                }
            }
        }
        i += 4;
    }
    fold_minmax_2(vmax_lo, vmax_hi, vmin_lo, vmin_hi, mx, mn);
    while i < len {
        if sup[i] {
            let val = solve3_scalar(r0[i], r1[i], r2[i], inv_f);
            dst[i] = val;
            fold_scalar_minmax(val, mx, mn);
        }
        i += 1;
    }
}
