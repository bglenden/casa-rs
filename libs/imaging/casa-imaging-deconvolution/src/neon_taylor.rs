// SPDX-License-Identifier: LGPL-3.0-or-later
//! AArch64 NEON `f32x4` inner loops for multi-term Taylor patch subtraction
//! and fused per-pixel work evaluation.
//!
//! Every kernel avoids fused multiply-add instructions (`vfmaq`/`vfmsq`) so
//! results match portable IEEE-754 scalar `f32` arithmetic bit-for-bit,
//! including NaN handling and signed-zero semantics used by casacore
//! tie-breaking.

use std::arch::aarch64::{
    float32x4_t, uint32x4_t, vaddq_f32, vbslq_f32, vcgtq_f32, vcltq_f32, vdupq_n_f32, vdupq_n_u32,
    vgetq_lane_f32, vld1q_f32, vmulq_f32, vsetq_lane_u32, vst1q_f32, vsubq_f32,
};

#[inline(always)]
fn mask4_bits(sup: &[bool], i: usize) -> u32 {
    u32::from_ne_bytes([
        u8::from(sup[i]),
        u8::from(sup[i + 1]),
        u8::from(sup[i + 2]),
        u8::from(sup[i + 3]),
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
    let w = |off: usize| -> u64 {
        u64::from_ne_bytes([
            u8::from(sup[off]),
            u8::from(sup[off + 1]),
            u8::from(sup[off + 2]),
            u8::from(sup[off + 3]),
            u8::from(sup[off + 4]),
            u8::from(sup[off + 5]),
            u8::from(sup[off + 6]),
            u8::from(sup[off + 7]),
        ])
    };
    let (w0, w1, w2, w3) = (w(0), w(8), w(16), w(24));
    if (w0 | w1 | w2 | w3) == 0 {
        Mask32::AllOff
    } else if (w0 & w1 & w2 & w3) == 0x0101_0101_0101_0101 {
        Mask32::AllOn
    } else {
        Mask32::Mixed
    }
}

/// Hoisted NEON broadcast constants for 2-term `f32` Taylor tile strips.
#[derive(Clone, Copy)]
pub(crate) struct Taylor2Consts {
    vs0: float32x4_t,
    vs1: float32x4_t,
    i00: float32x4_t,
    i01: float32x4_t,
    i10: float32x4_t,
    i11: float32x4_t,
    zero: float32x4_t,
}

impl Taylor2Consts {
    #[inline(always)]
    pub(crate) fn new(s0: f32, s1: f32, inv: [f32; 4]) -> Self {
        // SAFETY: pure register NEON splats with no memory access.
        unsafe {
            Self {
                vs0: vdupq_n_f32(s0),
                vs1: vdupq_n_f32(s1),
                i00: vdupq_n_f32(inv[0]),
                i01: vdupq_n_f32(inv[1]),
                i10: vdupq_n_f32(inv[2]),
                i11: vdupq_n_f32(inv[3]),
                zero: vdupq_n_f32(0.0),
            }
        }
    }
}

/// Unrolled 32-pixel unmasked 2-term fused Hessian subtract + work eval + extrema.
#[inline(always)]
#[allow(clippy::too_many_arguments)]
pub(crate) fn taylor2_sub_solve_tile32_unmasked<const TRACK_R0: bool>(
    c: &Taylor2Consts,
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
    // SAFETY: fixed-size `[_; 32]` arrays guarantee all `0..32` loads/stores in bounds.
    unsafe {
        let (mut vwmax, mut vwmin) = (vdupq_n_f32(*w_mx), vdupq_n_f32(*w_mn));
        let (mut vrmax, mut vrmin) = (vdupq_n_f32(*r0_mx), vdupq_n_f32(*r0_mn));
        let mut i = 0;
        while i < 32 {
            let a01_0 = vld1q_f32(pk01.add(i));
            let a01_1 = vld1q_f32(pk01.add(i + 4));
            let nr0_0 = vsubq_f32(
                vsubq_f32(
                    vld1q_f32(p0.add(i)),
                    vmulq_f32(c.vs0, vld1q_f32(pk00.add(i))),
                ),
                vmulq_f32(c.vs1, a01_0),
            );
            let nr1_0 = vsubq_f32(
                vsubq_f32(vld1q_f32(p1.add(i)), vmulq_f32(c.vs0, a01_0)),
                vmulq_f32(c.vs1, vld1q_f32(pk11.add(i))),
            );
            let nr0_1 = vsubq_f32(
                vsubq_f32(
                    vld1q_f32(p0.add(i + 4)),
                    vmulq_f32(c.vs0, vld1q_f32(pk00.add(i + 4))),
                ),
                vmulq_f32(c.vs1, a01_1),
            );
            let nr1_1 = vsubq_f32(
                vsubq_f32(vld1q_f32(p1.add(i + 4)), vmulq_f32(c.vs0, a01_1)),
                vmulq_f32(c.vs1, vld1q_f32(pk11.add(i + 4))),
            );
            vst1q_f32(p0.add(i), nr0_0);
            vst1q_f32(p1.add(i), nr1_0);
            vst1q_f32(p0.add(i + 4), nr0_1);
            vst1q_f32(p1.add(i + 4), nr1_1);
            if TRACK_R0 {
                update_minmax_f32x4(nr0_0, &mut vrmax, &mut vrmin);
                update_minmax_f32x4(nr0_1, &mut vrmax, &mut vrmin);
            }
            let w0 = eval_work2_f32x4(nr0_0, nr1_0, c.i00, c.i01, c.i10, c.i11, c.zero);
            let w1 = eval_work2_f32x4(nr0_1, nr1_1, c.i00, c.i01, c.i10, c.i11, c.zero);
            vst1q_f32(wp.add(i), w0);
            vst1q_f32(wp.add(i + 4), w1);
            update_minmax_f32x4(w0, &mut vwmax, &mut vwmin);
            update_minmax_f32x4(w1, &mut vwmax, &mut vwmin);
            i += 8;
        }
        fold_minmax_f32x4(vwmax, vwmin, w_mx, w_mn);
        if TRACK_R0 {
            fold_minmax_f32x4(vrmax, vrmin, r0_mx, r0_mn);
        }
    }
}

/// Unrolled 32-pixel unmasked 2-term work evaluation + extrema.
#[inline(always)]
#[allow(clippy::too_many_arguments)]
pub(crate) fn taylor2_eval_tile32_unmasked<const TRACK_R0: bool>(
    c: &Taylor2Consts,
    r0: &[f32; 32],
    r1: &[f32; 32],
    work_out: &mut [f32; 32],
    w_mx: &mut f32,
    w_mn: &mut f32,
    r0_mx: &mut f32,
    r0_mn: &mut f32,
) {
    let (p0, p1, wp) = (r0.as_ptr(), r1.as_ptr(), work_out.as_mut_ptr());
    // SAFETY: fixed-size `[_; 32]` arrays guarantee all `0..32` loads/stores in bounds.
    unsafe {
        let (mut vwmax, mut vwmin) = (vdupq_n_f32(*w_mx), vdupq_n_f32(*w_mn));
        let (mut vrmax, mut vrmin) = (vdupq_n_f32(*r0_mx), vdupq_n_f32(*r0_mn));
        let mut i = 0;
        while i < 32 {
            let a0_0 = vld1q_f32(p0.add(i));
            let a1_0 = vld1q_f32(p1.add(i));
            let a0_1 = vld1q_f32(p0.add(i + 4));
            let a1_1 = vld1q_f32(p1.add(i + 4));
            if TRACK_R0 {
                update_minmax_f32x4(a0_0, &mut vrmax, &mut vrmin);
                update_minmax_f32x4(a0_1, &mut vrmax, &mut vrmin);
            }
            let w0 = eval_work2_f32x4(a0_0, a1_0, c.i00, c.i01, c.i10, c.i11, c.zero);
            let w1 = eval_work2_f32x4(a0_1, a1_1, c.i00, c.i01, c.i10, c.i11, c.zero);
            vst1q_f32(wp.add(i), w0);
            vst1q_f32(wp.add(i + 4), w1);
            update_minmax_f32x4(w0, &mut vwmax, &mut vwmin);
            update_minmax_f32x4(w1, &mut vwmax, &mut vwmin);
            i += 8;
        }
        fold_minmax_f32x4(vwmax, vwmin, w_mx, w_mn);
        if TRACK_R0 {
            fold_minmax_f32x4(vrmax, vrmin, r0_mx, r0_mn);
        }
    }
}

/// Unrolled 32-pixel subtract-only kernel for fully masked-out 2-term tiles.
#[inline(always)]
pub(crate) fn taylor2_sub_only_tile32(
    c: &Taylor2Consts,
    r0: &mut [f32; 32],
    r1: &mut [f32; 32],
    k00: &[f32; 32],
    k01: &[f32; 32],
    k11: &[f32; 32],
) {
    let (p0, p1) = (r0.as_mut_ptr(), r1.as_mut_ptr());
    let (pk00, pk01, pk11) = (k00.as_ptr(), k01.as_ptr(), k11.as_ptr());
    // SAFETY: fixed-size `[_; 32]` arrays guarantee all `0..32` loads/stores in bounds.
    unsafe {
        let mut i = 0;
        while i < 32 {
            let a01_0 = vld1q_f32(pk01.add(i));
            let a01_1 = vld1q_f32(pk01.add(i + 4));
            let nr0_0 = vsubq_f32(
                vsubq_f32(
                    vld1q_f32(p0.add(i)),
                    vmulq_f32(c.vs0, vld1q_f32(pk00.add(i))),
                ),
                vmulq_f32(c.vs1, a01_0),
            );
            let nr1_0 = vsubq_f32(
                vsubq_f32(vld1q_f32(p1.add(i)), vmulq_f32(c.vs0, a01_0)),
                vmulq_f32(c.vs1, vld1q_f32(pk11.add(i))),
            );
            let nr0_1 = vsubq_f32(
                vsubq_f32(
                    vld1q_f32(p0.add(i + 4)),
                    vmulq_f32(c.vs0, vld1q_f32(pk00.add(i + 4))),
                ),
                vmulq_f32(c.vs1, a01_1),
            );
            let nr1_1 = vsubq_f32(
                vsubq_f32(vld1q_f32(p1.add(i + 4)), vmulq_f32(c.vs0, a01_1)),
                vmulq_f32(c.vs1, vld1q_f32(pk11.add(i + 4))),
            );
            vst1q_f32(p0.add(i), nr0_0);
            vst1q_f32(p1.add(i), nr1_0);
            vst1q_f32(p0.add(i + 4), nr0_1);
            vst1q_f32(p1.add(i + 4), nr1_1);
            i += 8;
        }
    }
}

#[inline(always)]
fn mask4_u32(s0: bool, s1: bool, s2: bool, s3: bool) -> uint32x4_t {
    // SAFETY: pure register NEON construct with no memory access.
    unsafe {
        let mut m = vdupq_n_u32(0_u32.wrapping_sub(u32::from(s0)));
        m = vsetq_lane_u32::<1>(0_u32.wrapping_sub(u32::from(s1)), m);
        m = vsetq_lane_u32::<2>(0_u32.wrapping_sub(u32::from(s2)), m);
        vsetq_lane_u32::<3>(0_u32.wrapping_sub(u32::from(s3)), m)
    }
}

#[inline(always)]
fn update_minmax_f32x4(val: float32x4_t, vmax: &mut float32x4_t, vmin: &mut float32x4_t) {
    // SAFETY: pure register NEON comparisons and selects matching strict `>` / `<`.
    unsafe {
        *vmax = vbslq_f32(vcgtq_f32(val, *vmax), val, *vmax);
        *vmin = vbslq_f32(vcltq_f32(val, *vmin), val, *vmin);
    }
}

#[inline(always)]
fn update_minmax_masked_f32x4(
    val: float32x4_t,
    sup_mask: uint32x4_t,
    neg_inf: float32x4_t,
    pos_inf: float32x4_t,
    vmax: &mut float32x4_t,
    vmin: &mut float32x4_t,
) {
    // SAFETY: pure register NEON selects and comparisons matching strict `>` / `<`.
    unsafe {
        let max_cand = vbslq_f32(sup_mask, val, neg_inf);
        let min_cand = vbslq_f32(sup_mask, val, pos_inf);
        *vmax = vbslq_f32(vcgtq_f32(max_cand, *vmax), max_cand, *vmax);
        *vmin = vbslq_f32(vcltq_f32(min_cand, *vmin), min_cand, *vmin);
    }
}

#[inline(always)]
fn fold_minmax_f32x4(vmax: float32x4_t, vmin: float32x4_t, mx: &mut f32, mn: &mut f32) {
    // SAFETY: pure register lane extracts.
    let (h0, h1, h2, h3, l0, l1, l2, l3) = unsafe {
        (
            vgetq_lane_f32::<0>(vmax),
            vgetq_lane_f32::<1>(vmax),
            vgetq_lane_f32::<2>(vmax),
            vgetq_lane_f32::<3>(vmax),
            vgetq_lane_f32::<0>(vmin),
            vgetq_lane_f32::<1>(vmin),
            vgetq_lane_f32::<2>(vmin),
            vgetq_lane_f32::<3>(vmin),
        )
    };
    for h in [h0, h1, h2, h3] {
        if h > *mx {
            *mx = h;
        }
    }
    for l in [l0, l1, l2, l3] {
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
pub(crate) fn eval_work2_f32_scalar(r0: f32, r1: f32, inv: [f32; 4]) -> f32 {
    let c0 = (0.0_f32 + inv[0] * r0) + inv[1] * r1;
    let c1 = (0.0_f32 + inv[2] * r0) + inv[3] * r1;
    (0.0_f32 + c0 * r0) + c1 * r1
}

#[inline(always)]
pub(crate) fn eval_work3_f32_scalar(r0: f32, r1: f32, r2: f32, inv: [f32; 9]) -> f32 {
    let c0 = ((0.0_f32 + inv[0] * r0) + inv[1] * r1) + inv[2] * r2;
    let c1 = ((0.0_f32 + inv[3] * r0) + inv[4] * r1) + inv[5] * r2;
    let c2 = ((0.0_f32 + inv[6] * r0) + inv[7] * r1) + inv[8] * r2;
    ((0.0_f32 + c0 * r0) + c1 * r1) + c2 * r2
}

#[inline(always)]
#[allow(clippy::too_many_arguments)]
fn eval_work2_f32x4(
    r0: float32x4_t,
    r1: float32x4_t,
    i00: float32x4_t,
    i01: float32x4_t,
    i10: float32x4_t,
    i11: float32x4_t,
    zero: float32x4_t,
) -> float32x4_t {
    // SAFETY: pure register non-FMA NEON ops matching scalar `eval_work2_f32_scalar`.
    unsafe {
        let c0 = vaddq_f32(vaddq_f32(zero, vmulq_f32(i00, r0)), vmulq_f32(i01, r1));
        let c1 = vaddq_f32(vaddq_f32(zero, vmulq_f32(i10, r0)), vmulq_f32(i11, r1));
        vaddq_f32(vaddq_f32(zero, vmulq_f32(c0, r0)), vmulq_f32(c1, r1))
    }
}

#[inline(always)]
fn eval_work3_f32x4(
    r0: float32x4_t,
    r1: float32x4_t,
    r2: float32x4_t,
    inv: &[float32x4_t; 9],
    zero: float32x4_t,
) -> float32x4_t {
    // SAFETY: pure register non-FMA NEON ops matching scalar `eval_work3_f32_scalar`.
    unsafe {
        let c0 = vaddq_f32(
            vaddq_f32(
                vaddq_f32(zero, vmulq_f32(inv[0], r0)),
                vmulq_f32(inv[1], r1),
            ),
            vmulq_f32(inv[2], r2),
        );
        let c1 = vaddq_f32(
            vaddq_f32(
                vaddq_f32(zero, vmulq_f32(inv[3], r0)),
                vmulq_f32(inv[4], r1),
            ),
            vmulq_f32(inv[5], r2),
        );
        let c2 = vaddq_f32(
            vaddq_f32(
                vaddq_f32(zero, vmulq_f32(inv[6], r0)),
                vmulq_f32(inv[7], r1),
            ),
            vmulq_f32(inv[8], r2),
        );
        vaddq_f32(
            vaddq_f32(vaddq_f32(zero, vmulq_f32(c0, r0)), vmulq_f32(c1, r1)),
            vmulq_f32(c2, r2),
        )
    }
}

/// Subtract `s0 * k0` from `dst` using non-FMA NEON `f32x4`.
pub(crate) fn sub1_f32(dst: &mut [f32], k0: &[f32], s0: f32) {
    let len = dst.len();
    assert!(k0.len() >= len);
    let dp = dst.as_mut_ptr();
    let kp0 = k0.as_ptr();
    let mut i = 0;
    // SAFETY: bounds checked by `assert!` and loop conditions; non-FMA AArch64 NEON.
    unsafe {
        let vs0 = vdupq_n_f32(s0);
        while i + 8 <= len {
            let d0 = vld1q_f32(dp.add(i));
            let a0 = vld1q_f32(kp0.add(i));
            let d1 = vld1q_f32(dp.add(i + 4));
            let a1 = vld1q_f32(kp0.add(i + 4));
            vst1q_f32(dp.add(i), vsubq_f32(d0, vmulq_f32(vs0, a0)));
            vst1q_f32(dp.add(i + 4), vsubq_f32(d1, vmulq_f32(vs0, a1)));
            i += 8;
        }
        if i + 4 <= len {
            let d0 = vld1q_f32(dp.add(i));
            let a0 = vld1q_f32(kp0.add(i));
            vst1q_f32(dp.add(i), vsubq_f32(d0, vmulq_f32(vs0, a0)));
            i += 4;
        }
    }
    while i < len {
        dst[i] -= s0 * k0[i];
        i += 1;
    }
}

/// Subtract `s0 * k0` then `s1 * k1` from `dst` using non-FMA NEON `f32x4`.
pub(crate) fn sub2_f32(dst: &mut [f32], k0: &[f32], s0: f32, k1: &[f32], s1: f32) {
    let len = dst.len();
    assert!(k0.len() >= len && k1.len() >= len);
    let dp = dst.as_mut_ptr();
    let kp0 = k0.as_ptr();
    let kp1 = k1.as_ptr();
    let mut i = 0;
    // SAFETY: bounds checked by `assert!` and loop conditions; non-FMA AArch64 NEON.
    unsafe {
        let vs0 = vdupq_n_f32(s0);
        let vs1 = vdupq_n_f32(s1);
        while i + 4 <= len {
            let d = vld1q_f32(dp.add(i));
            let a = vld1q_f32(kp0.add(i));
            let b = vld1q_f32(kp1.add(i));
            let out = vsubq_f32(vsubq_f32(d, vmulq_f32(vs0, a)), vmulq_f32(vs1, b));
            vst1q_f32(dp.add(i), out);
            i += 4;
        }
    }
    while i < len {
        dst[i] = dst[i] - s0 * k0[i] - s1 * k1[i];
        i += 1;
    }
}

/// Subtract `s0 * k0`, `s1 * k1`, then `s2 * k2` from `dst` using non-FMA NEON `f32x4`.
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
    let dp = dst.as_mut_ptr();
    let kp0 = k0.as_ptr();
    let kp1 = k1.as_ptr();
    let kp2 = k2.as_ptr();
    let mut i = 0;
    // SAFETY: bounds checked by `assert!` and loop conditions; non-FMA AArch64 NEON.
    unsafe {
        let vs0 = vdupq_n_f32(s0);
        let vs1 = vdupq_n_f32(s1);
        let vs2 = vdupq_n_f32(s2);
        while i + 4 <= len {
            let d = vld1q_f32(dp.add(i));
            let a = vld1q_f32(kp0.add(i));
            let b = vld1q_f32(kp1.add(i));
            let c = vld1q_f32(kp2.add(i));
            let out = vsubq_f32(
                vsubq_f32(vsubq_f32(d, vmulq_f32(vs0, a)), vmulq_f32(vs1, b)),
                vmulq_f32(vs2, c),
            );
            vst1q_f32(dp.add(i), out);
            i += 4;
        }
    }
    while i < len {
        dst[i] = dst[i] - s0 * k0[i] - s1 * k1[i] - s2 * k2[i];
        i += 1;
    }
}

/// Branchless unmasked `f32x4` column min/max scan.
pub(crate) fn scan_col_minmax_unmasked_f32(row: &[f32], mx: &mut f32, mn: &mut f32) {
    let len = row.len();
    let p = row.as_ptr();
    let mut i = 0;
    // SAFETY: bounds checked by loop condition; pure register NEON comparisons.
    let (mut vmax, mut vmin) = unsafe { (vdupq_n_f32(*mx), vdupq_n_f32(*mn)) };
    unsafe {
        while i + 4 <= len {
            update_minmax_f32x4(vld1q_f32(p.add(i)), &mut vmax, &mut vmin);
            i += 4;
        }
    }
    fold_minmax_f32x4(vmax, vmin, mx, mn);
    while i < len {
        fold_scalar_minmax_f32(row[i], mx, mn);
        i += 1;
    }
}

/// Fused 2-term unmasked `f32x4` Hessian subtraction, work evaluation, and extrema tracking.
#[inline]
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
    let mut i = 0;
    // SAFETY: slice lengths asserted above; loop guards `i + 4 <= len`.
    unsafe {
        let (vs0, vs1, zero) = (vdupq_n_f32(s0), vdupq_n_f32(s1), vdupq_n_f32(0.0));
        let (i00, i01, i10, i11) = (
            vdupq_n_f32(inv[0]),
            vdupq_n_f32(inv[1]),
            vdupq_n_f32(inv[2]),
            vdupq_n_f32(inv[3]),
        );
        let (mut vwmax, mut vwmin) = (vdupq_n_f32(*w_mx), vdupq_n_f32(*w_mn));
        let (mut vrmax, mut vrmin) = (vdupq_n_f32(*r0_mx), vdupq_n_f32(*r0_mn));
        while i + 4 <= len {
            let a01 = vld1q_f32(pk01.add(i));
            let nr0 = vsubq_f32(
                vsubq_f32(vld1q_f32(p0.add(i)), vmulq_f32(vs0, vld1q_f32(pk00.add(i)))),
                vmulq_f32(vs1, a01),
            );
            let nr1 = vsubq_f32(
                vsubq_f32(vld1q_f32(p1.add(i)), vmulq_f32(vs0, a01)),
                vmulq_f32(vs1, vld1q_f32(pk11.add(i))),
            );
            vst1q_f32(p0.add(i), nr0);
            vst1q_f32(p1.add(i), nr1);
            if TRACK_R0 {
                update_minmax_f32x4(nr0, &mut vrmax, &mut vrmin);
            }
            let w = eval_work2_f32x4(nr0, nr1, i00, i01, i10, i11, zero);
            vst1q_f32(wp.add(i), w);
            update_minmax_f32x4(w, &mut vwmax, &mut vwmin);
            i += 4;
        }
        fold_minmax_f32x4(vwmax, vwmin, w_mx, w_mn);
        if TRACK_R0 {
            fold_minmax_f32x4(vrmax, vrmin, r0_mx, r0_mn);
        }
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

/// Fused 2-term masked `f32x4` Hessian subtraction, work evaluation, and extrema tracking.
#[inline]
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
    let mut i = 0;
    // SAFETY: slice lengths asserted above; loop guards `i + 4 <= len`.
    unsafe {
        let (vs0, vs1, zero) = (vdupq_n_f32(s0), vdupq_n_f32(s1), vdupq_n_f32(0.0));
        let (neg_inf, pos_inf) = (vdupq_n_f32(f32::NEG_INFINITY), vdupq_n_f32(f32::INFINITY));
        let (i00, i01, i10, i11) = (
            vdupq_n_f32(inv[0]),
            vdupq_n_f32(inv[1]),
            vdupq_n_f32(inv[2]),
            vdupq_n_f32(inv[3]),
        );
        let (mut vwmax, mut vwmin) = (vdupq_n_f32(*w_mx), vdupq_n_f32(*w_mn));
        let (mut vrmax, mut vrmin) = (vdupq_n_f32(*r0_mx), vdupq_n_f32(*r0_mn));
        while i + 4 <= len {
            let a01 = vld1q_f32(pk01.add(i));
            let nr0 = vsubq_f32(
                vsubq_f32(vld1q_f32(p0.add(i)), vmulq_f32(vs0, vld1q_f32(pk00.add(i)))),
                vmulq_f32(vs1, a01),
            );
            let nr1 = vsubq_f32(
                vsubq_f32(vld1q_f32(p1.add(i)), vmulq_f32(vs0, a01)),
                vmulq_f32(vs1, vld1q_f32(pk11.add(i))),
            );
            vst1q_f32(p0.add(i), nr0);
            vst1q_f32(p1.add(i), nr1);
            let mask = mask4_bits(sup, i);
            if mask != 0 {
                let w = eval_work2_f32x4(nr0, nr1, i00, i01, i10, i11, zero);
                vst1q_f32(wp.add(i), w);
                if mask == 0x0101_0101 {
                    if TRACK_R0 {
                        update_minmax_f32x4(nr0, &mut vrmax, &mut vrmin);
                    }
                    update_minmax_f32x4(w, &mut vwmax, &mut vwmin);
                } else {
                    let m = mask4_u32(sup[i], sup[i + 1], sup[i + 2], sup[i + 3]);
                    if TRACK_R0 {
                        update_minmax_masked_f32x4(
                            nr0, m, neg_inf, pos_inf, &mut vrmax, &mut vrmin,
                        );
                    }
                    update_minmax_masked_f32x4(w, m, neg_inf, pos_inf, &mut vwmax, &mut vwmin);
                }
            }
            i += 4;
        }
        fold_minmax_f32x4(vwmax, vwmin, w_mx, w_mn);
        if TRACK_R0 {
            fold_minmax_f32x4(vrmax, vrmin, r0_mx, r0_mn);
        }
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

/// Evaluate 2-term `f32x4` work values and extrema on an unmasked column segment.
#[inline]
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
    let mut i = 0;
    // SAFETY: slice lengths asserted above; loop guards `i + 4 <= len`.
    unsafe {
        let zero = vdupq_n_f32(0.0);
        let (i00, i01, i10, i11) = (
            vdupq_n_f32(inv[0]),
            vdupq_n_f32(inv[1]),
            vdupq_n_f32(inv[2]),
            vdupq_n_f32(inv[3]),
        );
        let (mut vwmax, mut vwmin) = (vdupq_n_f32(*w_mx), vdupq_n_f32(*w_mn));
        let (mut vrmax, mut vrmin) = (vdupq_n_f32(*r0_mx), vdupq_n_f32(*r0_mn));
        while i + 4 <= len {
            let a0 = vld1q_f32(p0.add(i));
            let a1 = vld1q_f32(p1.add(i));
            if TRACK_R0 {
                update_minmax_f32x4(a0, &mut vrmax, &mut vrmin);
            }
            let w = eval_work2_f32x4(a0, a1, i00, i01, i10, i11, zero);
            vst1q_f32(wp.add(i), w);
            update_minmax_f32x4(w, &mut vwmax, &mut vwmin);
            i += 4;
        }
        fold_minmax_f32x4(vwmax, vwmin, w_mx, w_mn);
        if TRACK_R0 {
            fold_minmax_f32x4(vrmax, vrmin, r0_mx, r0_mn);
        }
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

/// Evaluate 2-term `f32x4` work values and extrema on a masked column segment.
#[inline]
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
    let mut i = 0;
    // SAFETY: slice lengths asserted above; loop guards `i + 4 <= len`.
    unsafe {
        let zero = vdupq_n_f32(0.0);
        let (neg_inf, pos_inf) = (vdupq_n_f32(f32::NEG_INFINITY), vdupq_n_f32(f32::INFINITY));
        let (i00, i01, i10, i11) = (
            vdupq_n_f32(inv[0]),
            vdupq_n_f32(inv[1]),
            vdupq_n_f32(inv[2]),
            vdupq_n_f32(inv[3]),
        );
        let (mut vwmax, mut vwmin) = (vdupq_n_f32(*w_mx), vdupq_n_f32(*w_mn));
        let (mut vrmax, mut vrmin) = (vdupq_n_f32(*r0_mx), vdupq_n_f32(*r0_mn));
        while i + 4 <= len {
            let mask = mask4_bits(sup, i);
            if mask == 0 {
                i += 4;
                continue;
            }
            let a0 = vld1q_f32(p0.add(i));
            let a1 = vld1q_f32(p1.add(i));
            let w = eval_work2_f32x4(a0, a1, i00, i01, i10, i11, zero);
            vst1q_f32(wp.add(i), w);
            if mask == 0x0101_0101 {
                if TRACK_R0 {
                    update_minmax_f32x4(a0, &mut vrmax, &mut vrmin);
                }
                update_minmax_f32x4(w, &mut vwmax, &mut vwmin);
            } else {
                let m = mask4_u32(sup[i], sup[i + 1], sup[i + 2], sup[i + 3]);
                if TRACK_R0 {
                    update_minmax_masked_f32x4(a0, m, neg_inf, pos_inf, &mut vrmax, &mut vrmin);
                }
                update_minmax_masked_f32x4(w, m, neg_inf, pos_inf, &mut vwmax, &mut vwmin);
            }
            i += 4;
        }
        fold_minmax_f32x4(vwmax, vwmin, w_mx, w_mn);
        if TRACK_R0 {
            fold_minmax_f32x4(vrmax, vrmin, r0_mx, r0_mn);
        }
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

/// Fused 3-term unmasked `f32x4` Hessian subtraction, work evaluation, and extrema tracking.
#[inline]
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
        r0.len() >= len && r1.len() >= len && r2.len() >= len && k.iter().all(|s| s.len() >= len)
    );
    let (p0, p1, p2, wp) = (
        r0.as_mut_ptr(),
        r1.as_mut_ptr(),
        r2.as_mut_ptr(),
        work_out.as_mut_ptr(),
    );
    let mut i = 0;
    // SAFETY: slice lengths asserted above; loop guards `i + 4 <= len`.
    unsafe {
        let (vs0, vs1, vs2, zero) = (
            vdupq_n_f32(s[0]),
            vdupq_n_f32(s[1]),
            vdupq_n_f32(s[2]),
            vdupq_n_f32(0.0),
        );
        let vinv = inv.map(|v| vdupq_n_f32(v));
        let (mut vwmax, mut vwmin) = (vdupq_n_f32(*w_mx), vdupq_n_f32(*w_mn));
        let (mut vrmax, mut vrmin) = (vdupq_n_f32(*r0_mx), vdupq_n_f32(*r0_mn));
        while i + 4 <= len {
            let (k00, k01, k02) = (
                vld1q_f32(k[0].as_ptr().add(i)),
                vld1q_f32(k[1].as_ptr().add(i)),
                vld1q_f32(k[2].as_ptr().add(i)),
            );
            let (k11, k12, k22) = (
                vld1q_f32(k[3].as_ptr().add(i)),
                vld1q_f32(k[4].as_ptr().add(i)),
                vld1q_f32(k[5].as_ptr().add(i)),
            );
            let nr0 = vsubq_f32(
                vsubq_f32(
                    vsubq_f32(vld1q_f32(p0.add(i)), vmulq_f32(vs0, k00)),
                    vmulq_f32(vs1, k01),
                ),
                vmulq_f32(vs2, k02),
            );
            let nr1 = vsubq_f32(
                vsubq_f32(
                    vsubq_f32(vld1q_f32(p1.add(i)), vmulq_f32(vs0, k01)),
                    vmulq_f32(vs1, k11),
                ),
                vmulq_f32(vs2, k12),
            );
            let nr2 = vsubq_f32(
                vsubq_f32(
                    vsubq_f32(vld1q_f32(p2.add(i)), vmulq_f32(vs0, k02)),
                    vmulq_f32(vs1, k12),
                ),
                vmulq_f32(vs2, k22),
            );
            vst1q_f32(p0.add(i), nr0);
            vst1q_f32(p1.add(i), nr1);
            vst1q_f32(p2.add(i), nr2);
            if TRACK_R0 {
                update_minmax_f32x4(nr0, &mut vrmax, &mut vrmin);
            }
            let w = eval_work3_f32x4(nr0, nr1, nr2, &vinv, zero);
            vst1q_f32(wp.add(i), w);
            update_minmax_f32x4(w, &mut vwmax, &mut vwmin);
            i += 4;
        }
        fold_minmax_f32x4(vwmax, vwmin, w_mx, w_mn);
        if TRACK_R0 {
            fold_minmax_f32x4(vrmax, vrmin, r0_mx, r0_mn);
        }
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

/// Fused 3-term masked `f32x4` Hessian subtraction, work evaluation, and extrema tracking.
#[inline]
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
            && k.iter().all(|s| s.len() >= len)
    );
    let (p0, p1, p2, wp) = (
        r0.as_mut_ptr(),
        r1.as_mut_ptr(),
        r2.as_mut_ptr(),
        work_out.as_mut_ptr(),
    );
    let mut i = 0;
    // SAFETY: slice lengths asserted above; loop guards `i + 4 <= len`.
    unsafe {
        let (vs0, vs1, vs2, zero) = (
            vdupq_n_f32(s[0]),
            vdupq_n_f32(s[1]),
            vdupq_n_f32(s[2]),
            vdupq_n_f32(0.0),
        );
        let (neg_inf, pos_inf) = (vdupq_n_f32(f32::NEG_INFINITY), vdupq_n_f32(f32::INFINITY));
        let vinv = inv.map(|v| vdupq_n_f32(v));
        let (mut vwmax, mut vwmin) = (vdupq_n_f32(*w_mx), vdupq_n_f32(*w_mn));
        let (mut vrmax, mut vrmin) = (vdupq_n_f32(*r0_mx), vdupq_n_f32(*r0_mn));
        while i + 4 <= len {
            let (k00, k01, k02) = (
                vld1q_f32(k[0].as_ptr().add(i)),
                vld1q_f32(k[1].as_ptr().add(i)),
                vld1q_f32(k[2].as_ptr().add(i)),
            );
            let (k11, k12, k22) = (
                vld1q_f32(k[3].as_ptr().add(i)),
                vld1q_f32(k[4].as_ptr().add(i)),
                vld1q_f32(k[5].as_ptr().add(i)),
            );
            let nr0 = vsubq_f32(
                vsubq_f32(
                    vsubq_f32(vld1q_f32(p0.add(i)), vmulq_f32(vs0, k00)),
                    vmulq_f32(vs1, k01),
                ),
                vmulq_f32(vs2, k02),
            );
            let nr1 = vsubq_f32(
                vsubq_f32(
                    vsubq_f32(vld1q_f32(p1.add(i)), vmulq_f32(vs0, k01)),
                    vmulq_f32(vs1, k11),
                ),
                vmulq_f32(vs2, k12),
            );
            let nr2 = vsubq_f32(
                vsubq_f32(
                    vsubq_f32(vld1q_f32(p2.add(i)), vmulq_f32(vs0, k02)),
                    vmulq_f32(vs1, k12),
                ),
                vmulq_f32(vs2, k22),
            );
            vst1q_f32(p0.add(i), nr0);
            vst1q_f32(p1.add(i), nr1);
            vst1q_f32(p2.add(i), nr2);
            let mask = mask4_bits(sup, i);
            if mask != 0 {
                let w = eval_work3_f32x4(nr0, nr1, nr2, &vinv, zero);
                vst1q_f32(wp.add(i), w);
                if mask == 0x0101_0101 {
                    if TRACK_R0 {
                        update_minmax_f32x4(nr0, &mut vrmax, &mut vrmin);
                    }
                    update_minmax_f32x4(w, &mut vwmax, &mut vwmin);
                } else {
                    let m = mask4_u32(sup[i], sup[i + 1], sup[i + 2], sup[i + 3]);
                    if TRACK_R0 {
                        update_minmax_masked_f32x4(
                            nr0, m, neg_inf, pos_inf, &mut vrmax, &mut vrmin,
                        );
                    }
                    update_minmax_masked_f32x4(w, m, neg_inf, pos_inf, &mut vwmax, &mut vwmin);
                }
            }
            i += 4;
        }
        fold_minmax_f32x4(vwmax, vwmin, w_mx, w_mn);
        if TRACK_R0 {
            fold_minmax_f32x4(vrmax, vrmin, r0_mx, r0_mn);
        }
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

/// Evaluate 3-term `f32x4` work values and extrema on an unmasked column segment.
#[inline]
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
    let mut i = 0;
    // SAFETY: slice lengths asserted above; loop guards `i + 4 <= len`.
    unsafe {
        let zero = vdupq_n_f32(0.0);
        let vinv = inv.map(|v| vdupq_n_f32(v));
        let (mut vwmax, mut vwmin) = (vdupq_n_f32(*w_mx), vdupq_n_f32(*w_mn));
        let (mut vrmax, mut vrmin) = (vdupq_n_f32(*r0_mx), vdupq_n_f32(*r0_mn));
        while i + 4 <= len {
            let a0 = vld1q_f32(p0.add(i));
            let a1 = vld1q_f32(p1.add(i));
            let a2 = vld1q_f32(p2.add(i));
            if TRACK_R0 {
                update_minmax_f32x4(a0, &mut vrmax, &mut vrmin);
            }
            let w = eval_work3_f32x4(a0, a1, a2, &vinv, zero);
            vst1q_f32(wp.add(i), w);
            update_minmax_f32x4(w, &mut vwmax, &mut vwmin);
            i += 4;
        }
        fold_minmax_f32x4(vwmax, vwmin, w_mx, w_mn);
        if TRACK_R0 {
            fold_minmax_f32x4(vrmax, vrmin, r0_mx, r0_mn);
        }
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

/// Evaluate 3-term `f32x4` work values and extrema on a masked column segment.
#[inline]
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
    let mut i = 0;
    // SAFETY: slice lengths asserted above; loop guards `i + 4 <= len`.
    unsafe {
        let zero = vdupq_n_f32(0.0);
        let (neg_inf, pos_inf) = (vdupq_n_f32(f32::NEG_INFINITY), vdupq_n_f32(f32::INFINITY));
        let vinv = inv.map(|v| vdupq_n_f32(v));
        let (mut vwmax, mut vwmin) = (vdupq_n_f32(*w_mx), vdupq_n_f32(*w_mn));
        let (mut vrmax, mut vrmin) = (vdupq_n_f32(*r0_mx), vdupq_n_f32(*r0_mn));
        while i + 4 <= len {
            let mask = mask4_bits(sup, i);
            if mask == 0 {
                i += 4;
                continue;
            }
            let a0 = vld1q_f32(p0.add(i));
            let a1 = vld1q_f32(p1.add(i));
            let a2 = vld1q_f32(p2.add(i));
            let w = eval_work3_f32x4(a0, a1, a2, &vinv, zero);
            vst1q_f32(wp.add(i), w);
            if mask == 0x0101_0101 {
                if TRACK_R0 {
                    update_minmax_f32x4(a0, &mut vrmax, &mut vrmin);
                }
                update_minmax_f32x4(w, &mut vwmax, &mut vwmin);
            } else {
                let m = mask4_u32(sup[i], sup[i + 1], sup[i + 2], sup[i + 3]);
                if TRACK_R0 {
                    update_minmax_masked_f32x4(a0, m, neg_inf, pos_inf, &mut vrmax, &mut vrmin);
                }
                update_minmax_masked_f32x4(w, m, neg_inf, pos_inf, &mut vwmax, &mut vwmin);
            }
            i += 4;
        }
        fold_minmax_f32x4(vwmax, vwmin, w_mx, w_mn);
        if TRACK_R0 {
            fold_minmax_f32x4(vrmax, vrmin, r0_mx, r0_mn);
        }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn f32_neon_sub_and_fused_kernels_match_scalar_bit_for_bit() {
        let specials = [
            0.0_f32,
            -0.0,
            1.25,
            -3.5,
            f32::NAN,
            f32::INFINITY,
            f32::NEG_INFINITY,
            1.0e-20,
            -1.0e10,
            0.333_333_34,
            -0.125,
            42.0,
            -7.75,
            3.25,
            9.5,
        ];
        let sup: Vec<bool> = (0..35).map(|i| i % 5 != 2 && i % 7 != 0).collect();
        let inv2 = [1.1_f32, -0.25, -0.25, 2.3];
        let inv3 = [1.1_f32, -0.2, 0.05, -0.2, 2.1, -0.15, 0.05, -0.15, 3.2];
        let s = [0.7_f32, -0.3, 0.45];
        for len in 0..=35 {
            let mk = |off: usize| -> Vec<f32> {
                (0..len)
                    .map(|i| specials[(i * 3 + off) % specials.len()])
                    .collect()
            };
            let (base0, base1, base2) = (mk(0), mk(2), mk(4));
            let (k00, k01, k02) = (mk(1), mk(3), mk(5));
            let (k11, k12, k22) = (mk(6), mk(7), mk(8));
            let ms = &sup[..len];

            // sub1/2/3_f32
            let (mut g1, mut g2, mut g3) = (base0.clone(), base0.clone(), base0.clone());
            sub1_f32(&mut g1, &k00, s[0]);
            sub2_f32(&mut g2, &k00, s[0], &k01, s[1]);
            sub3_f32(&mut g3, &k00, s[0], &k01, s[1], &k02, s[2]);
            for i in 0..len {
                assert_eq!(g1[i].to_bits(), (base0[i] - s[0] * k00[i]).to_bits());
                assert_eq!(
                    g2[i].to_bits(),
                    (base0[i] - s[0] * k00[i] - s[1] * k01[i]).to_bits()
                );
                assert_eq!(
                    g3[i].to_bits(),
                    (base0[i] - s[0] * k00[i] - s[1] * k01[i] - s[2] * k02[i]).to_bits()
                );
            }

            // taylor2 masked & unmasked fused sub+solve
            let (mut r0u, mut r1u, mut wu) = (base0.clone(), base1.clone(), vec![0.0_f32; len]);
            let (mut r0m, mut r1m, mut wm) = (base0.clone(), base1.clone(), vec![0.0_f32; len]);
            let (mut wux, mut wun, mut rux, mut run) = (
                f32::NEG_INFINITY,
                f32::INFINITY,
                f32::NEG_INFINITY,
                f32::INFINITY,
            );
            let (mut wmx, mut wmn, mut rmx, mut rmn) = (
                f32::NEG_INFINITY,
                f32::INFINITY,
                f32::NEG_INFINITY,
                f32::INFINITY,
            );
            taylor2_sub_solve_unmasked_col::<true>(
                &mut r0u, &mut r1u, &k00, &k01, &k11, s[0], s[1], inv2, &mut wu, &mut wux,
                &mut wun, &mut rux, &mut run,
            );
            taylor2_sub_solve_masked_col::<true>(
                &mut r0m, &mut r1m, ms, &k00, &k01, &k11, s[0], s[1], inv2, &mut wm, &mut wmx,
                &mut wmn, &mut rmx, &mut rmn,
            );
            let (mut ewux, mut ewun, mut erux, mut erun) = (
                f32::NEG_INFINITY,
                f32::INFINITY,
                f32::NEG_INFINITY,
                f32::INFINITY,
            );
            let (mut ewmx, mut ewmn, mut ermx, mut ermn) = (
                f32::NEG_INFINITY,
                f32::INFINITY,
                f32::NEG_INFINITY,
                f32::INFINITY,
            );
            for i in 0..len {
                let nr0 = base0[i] - s[0] * k00[i] - s[1] * k01[i];
                let nr1 = base1[i] - s[0] * k01[i] - s[1] * k11[i];
                let w = eval_work2_f32_scalar(nr0, nr1, inv2);
                assert_eq!(r0u[i].to_bits(), nr0.to_bits());
                assert_eq!(r1u[i].to_bits(), nr1.to_bits());
                assert_eq!(r0m[i].to_bits(), nr0.to_bits());
                assert_eq!(r1m[i].to_bits(), nr1.to_bits());
                assert_eq!(wu[i].to_bits(), w.to_bits());
                fold_scalar_minmax_f32(w, &mut ewux, &mut ewun);
                fold_scalar_minmax_f32(nr0, &mut erux, &mut erun);
                if ms[i] {
                    assert_eq!(wm[i].to_bits(), w.to_bits());
                    fold_scalar_minmax_f32(w, &mut ewmx, &mut ewmn);
                    fold_scalar_minmax_f32(nr0, &mut ermx, &mut ermn);
                }
            }
            assert_eq!(wux.to_bits(), ewux.to_bits());
            assert_eq!(wun.to_bits(), ewun.to_bits());
            assert_eq!(rux.to_bits(), erux.to_bits());
            assert_eq!(run.to_bits(), erun.to_bits());
            assert_eq!(wmx.to_bits(), ewmx.to_bits());
            assert_eq!(wmn.to_bits(), ewmn.to_bits());
            assert_eq!(rmx.to_bits(), ermx.to_bits());
            assert_eq!(rmn.to_bits(), ermn.to_bits());

            // taylor3 unmasked & masked fused sub+solve
            let ks: [&[f32]; 6] = [&k00, &k01, &k02, &k11, &k12, &k22];
            let (mut a0, mut a1, mut a2, mut aw) = (
                base0.clone(),
                base1.clone(),
                base2.clone(),
                vec![0.0_f32; len],
            );
            let (mut b0, mut b1, mut b2, mut bw) = (
                base0.clone(),
                base1.clone(),
                base2.clone(),
                vec![0.0_f32; len],
            );
            let (mut awx, mut awn, mut arx, mut arn) = (
                f32::NEG_INFINITY,
                f32::INFINITY,
                f32::NEG_INFINITY,
                f32::INFINITY,
            );
            let (mut bwx, mut bwn, mut brx, mut brn) = (
                f32::NEG_INFINITY,
                f32::INFINITY,
                f32::NEG_INFINITY,
                f32::INFINITY,
            );
            taylor3_sub_solve_unmasked_col::<true>(
                &mut a0, &mut a1, &mut a2, ks, s, inv3, &mut aw, &mut awx, &mut awn, &mut arx,
                &mut arn,
            );
            taylor3_sub_solve_masked_col::<true>(
                &mut b0, &mut b1, &mut b2, ms, ks, s, inv3, &mut bw, &mut bwx, &mut bwn, &mut brx,
                &mut brn,
            );
            let (mut eawx, mut eawn, mut earx, mut earn) = (
                f32::NEG_INFINITY,
                f32::INFINITY,
                f32::NEG_INFINITY,
                f32::INFINITY,
            );
            let (mut ebwx, mut ebwn, mut ebrx, mut ebrn) = (
                f32::NEG_INFINITY,
                f32::INFINITY,
                f32::NEG_INFINITY,
                f32::INFINITY,
            );
            for i in 0..len {
                let nr0 = base0[i] - s[0] * k00[i] - s[1] * k01[i] - s[2] * k02[i];
                let nr1 = base1[i] - s[0] * k01[i] - s[1] * k11[i] - s[2] * k12[i];
                let nr2 = base2[i] - s[0] * k02[i] - s[1] * k12[i] - s[2] * k22[i];
                let w = eval_work3_f32_scalar(nr0, nr1, nr2, inv3);
                assert_eq!(a0[i].to_bits(), nr0.to_bits());
                assert_eq!(a1[i].to_bits(), nr1.to_bits());
                assert_eq!(a2[i].to_bits(), nr2.to_bits());
                assert_eq!(b0[i].to_bits(), nr0.to_bits());
                assert_eq!(b1[i].to_bits(), nr1.to_bits());
                assert_eq!(b2[i].to_bits(), nr2.to_bits());
                assert_eq!(aw[i].to_bits(), w.to_bits());
                fold_scalar_minmax_f32(w, &mut eawx, &mut eawn);
                fold_scalar_minmax_f32(nr0, &mut earx, &mut earn);
                if ms[i] {
                    assert_eq!(bw[i].to_bits(), w.to_bits());
                    fold_scalar_minmax_f32(w, &mut ebwx, &mut ebwn);
                    fold_scalar_minmax_f32(nr0, &mut ebrx, &mut ebrn);
                }
            }
            assert_eq!(awx.to_bits(), eawx.to_bits());
            assert_eq!(awn.to_bits(), eawn.to_bits());
            assert_eq!(arx.to_bits(), earx.to_bits());
            assert_eq!(arn.to_bits(), earn.to_bits());
            assert_eq!(bwx.to_bits(), ebwx.to_bits());
            assert_eq!(bwn.to_bits(), ebwn.to_bits());
            assert_eq!(brx.to_bits(), ebrx.to_bits());
            assert_eq!(brn.to_bits(), ebrn.to_bits());
        }
    }

    #[test]
    fn tile32_unmasked_and_mask32_class_match_scalar() {
        assert_eq!(mask32_class(&[false; 32]), Mask32::AllOff);
        assert_eq!(mask32_class(&[true; 32]), Mask32::AllOn);
        let mut mixed = [true; 32];
        mixed[17] = false;
        assert_eq!(mask32_class(&mixed), Mask32::Mixed);
        let inv2 = [1.2_f32, -0.3, -0.3, 2.4];
        let c = Taylor2Consts::new(0.6, -0.25, inv2);
        let mut r0: [f32; 32] = std::array::from_fn(|i| ((i as f32) * 0.37).sin() * 4.0);
        let mut r1: [f32; 32] = std::array::from_fn(|i| ((i as f32) * 0.53).cos() * 3.0);
        let k00: [f32; 32] = std::array::from_fn(|i| (i as f32) * 0.03 + 0.1);
        let k01: [f32; 32] = std::array::from_fn(|i| (i as f32) * -0.02 + 0.05);
        let k11: [f32; 32] = std::array::from_fn(|i| (i as f32) * 0.04 + 0.2);
        let (mut er0, mut er1) = (r0, r1);
        let (mut w_ev, mut w_ss) = ([0.0_f32; 32], [0.0_f32; 32]);
        let (mut emx, mut emn, mut erx, mut ern) = (
            f32::NEG_INFINITY,
            f32::INFINITY,
            f32::NEG_INFINITY,
            f32::INFINITY,
        );
        taylor2_eval_tile32_unmasked::<true>(
            &c, &r0, &r1, &mut w_ev, &mut emx, &mut emn, &mut erx, &mut ern,
        );
        for i in 0..32 {
            assert_eq!(
                w_ev[i].to_bits(),
                eval_work2_f32_scalar(r0[i], r1[i], inv2).to_bits()
            );
        }
        let (mut smx, mut smn, mut srx, mut srn) = (
            f32::NEG_INFINITY,
            f32::INFINITY,
            f32::NEG_INFINITY,
            f32::INFINITY,
        );
        taylor2_sub_solve_tile32_unmasked::<true>(
            &c, &mut r0, &mut r1, &k00, &k01, &k11, &mut w_ss, &mut smx, &mut smn, &mut srx,
            &mut srn,
        );
        let (mut omx, mut omn, mut orx, mut orn) = (
            f32::NEG_INFINITY,
            f32::INFINITY,
            f32::NEG_INFINITY,
            f32::INFINITY,
        );
        for i in 0..32 {
            let nr0 = er0[i] - 0.6 * k00[i] - (-0.25) * k01[i];
            let nr1 = er1[i] - 0.6 * k01[i] - (-0.25) * k11[i];
            assert_eq!(r0[i].to_bits(), nr0.to_bits());
            assert_eq!(r1[i].to_bits(), nr1.to_bits());
            let w = eval_work2_f32_scalar(nr0, nr1, inv2);
            assert_eq!(w_ss[i].to_bits(), w.to_bits());
            fold_scalar_minmax_f32(w, &mut omx, &mut omn);
            fold_scalar_minmax_f32(nr0, &mut orx, &mut orn);
        }
        assert_eq!(
            (smx.to_bits(), smn.to_bits()),
            (omx.to_bits(), omn.to_bits())
        );
        assert_eq!(
            (srx.to_bits(), srn.to_bits()),
            (orx.to_bits(), orn.to_bits())
        );
        taylor2_sub_only_tile32(&c, &mut er0, &mut er1, &k00, &k01, &k11);
        for i in 0..32 {
            assert_eq!(er0[i].to_bits(), r0[i].to_bits());
            assert_eq!(er1[i].to_bits(), r1[i].to_bits());
        }
    }
}
