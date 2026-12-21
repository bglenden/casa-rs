// SPDX-License-Identifier: LGPL-3.0-or-later
//! AArch64 NEON inner loops for patch subtraction and multi-term pixel solves.
//!
//! Every kernel avoids fused multiply-add instructions (`vfmaq`/`vfmsq`) so
//! results match portable IEEE-754 scalar arithmetic bit-for-bit, including
//! NaN handling and signed-zero semantics used by casacore tie-breaking.

use std::arch::aarch64::{
    float64x2_t, uint64x2_t, vbslq_f64, vcgtq_f64, vcltq_f64, vdupq_n_f64, vdupq_n_u64,
    vgetq_lane_f64, vld1q_f64, vmulq_f64, vsetq_lane_u64, vst1q_f64, vsubq_f64,
};

#[inline(always)]
fn mask2_u64(s0: bool, s1: bool) -> uint64x2_t {
    let m0 = 0_u64.wrapping_sub(u64::from(s0));
    let m1 = 0_u64.wrapping_sub(u64::from(s1));
    // SAFETY: pure register NEON construct with no memory access.
    unsafe { vsetq_lane_u64::<1>(m1, vdupq_n_u64(m0)) }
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
