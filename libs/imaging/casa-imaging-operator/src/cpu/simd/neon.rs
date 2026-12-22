// SPDX-License-Identifier: LGPL-3.0-or-later
//! AArch64 NEON `f64` dense spread and gather tap kernels (`#798`).

use std::arch::aarch64::*;

use num_complex::{Complex32, Complex64};

use super::super::dense::{
    DenseBlock, PreparedRamp, RAMP_SEGMENT, oriented_conj_const, oriented_const,
};

#[target_feature(enable = "neon")]
#[inline]
fn hi_sign_mask() -> uint64x2_t {
    vsetq_lane_u64::<1>(0x8000_0000_0000_0000_u64, vdupq_n_u64(0))
}

#[target_feature(enable = "neon")]
#[inline]
fn lo_sign_mask() -> uint64x2_t {
    vsetq_lane_u64::<0>(0x8000_0000_0000_0000_u64, vdupq_n_u64(0))
}

#[target_feature(enable = "neon")]
#[inline]
fn xor_mask(v: float64x2_t, mask: uint64x2_t) -> float64x2_t {
    vreinterpretq_f64_u64(veorq_u64(vreinterpretq_u64_f64(v), mask))
}

#[target_feature(enable = "neon")]
#[inline]
fn orient_spread<const CONJ: bool>(tap: float64x2_t, mask: uint64x2_t) -> float64x2_t {
    if CONJ { xor_mask(tap, mask) } else { tap }
}

#[target_feature(enable = "neon")]
#[inline]
fn orient_gather<const CONJ: bool>(tap: float64x2_t, mask: uint64x2_t) -> float64x2_t {
    if CONJ { tap } else { xor_mask(tap, mask) }
}

/// Load two contiguous `Complex32` taps via one 128-bit `vld1q_f32` load.
#[target_feature(enable = "neon")]
#[inline]
unsafe fn load_tap2(ptr: *const Complex32) -> (float64x2_t, float64x2_t) {
    // SAFETY: caller guarantees `ptr..ptr.add(2)` is readable.
    let raw = unsafe { vld1q_f32(ptr.cast::<f32>()) };
    (
        vcvt_f64_f32(vget_low_f32(raw)),
        vcvt_f64_f32(vget_high_f32(raw)),
    )
}

#[target_feature(enable = "neon")]
#[inline]
unsafe fn load_c64(ptr: *const Complex64) -> float64x2_t {
    // SAFETY: caller guarantees `ptr` points to a readable `Complex64`.
    unsafe { vld1q_f64(ptr.cast::<f64>()) }
}

#[target_feature(enable = "neon")]
#[inline]
unsafe fn store_c64(ptr: *mut Complex64, v: float64x2_t) {
    // SAFETY: caller guarantees `ptr` points to a writable `Complex64`.
    unsafe { vst1q_f64(ptr.cast::<f64>(), v) }
}

#[target_feature(enable = "neon")]
#[inline]
fn cmul_fma(a: float64x2_t, b: float64x2_t, lo_mask: uint64x2_t) -> float64x2_t {
    let a_re = vdupq_laneq_f64::<0>(a);
    let a_im = vdupq_laneq_f64::<1>(a);
    let b_swap_signed = xor_mask(vextq_f64::<1>(b, b), lo_mask);
    vfmaq_f64(vmulq_f64(a_re, b), a_im, b_swap_signed)
}

#[target_feature(enable = "neon")]
#[inline]
fn cmul_fma_splat(
    a_re: float64x2_t,
    a_im: float64x2_t,
    b: float64x2_t,
    lo_mask: uint64x2_t,
) -> float64x2_t {
    let b_swap_signed = xor_mask(vextq_f64::<1>(b, b), lo_mask);
    vfmaq_f64(vmulq_f64(a_re, b), a_im, b_swap_signed)
}

#[target_feature(enable = "neon")]
#[inline]
unsafe fn fma_accum_c64(
    dst: *mut Complex64,
    s_re: float64x2_t,
    s_im: float64x2_t,
    w: float64x2_t,
    lo_mask: uint64x2_t,
) {
    let w_swap = xor_mask(vextq_f64::<1>(w, w), lo_mask);
    // SAFETY: caller guarantees `dst` is writable.
    unsafe {
        let c = vfmaq_f64(vfmaq_f64(load_c64(dst), s_re, w), s_im, w_swap);
        store_c64(dst, c);
    }
}

#[target_feature(enable = "neon")]
#[inline]
fn finish_acc(acc_a: float64x2_t, acc_b: float64x2_t, lo_mask: uint64x2_t) -> Complex64 {
    let sum = vaddq_f64(acc_a, xor_mask(acc_b, lo_mask));
    Complex64::new(vgetq_lane_f64::<0>(sum), vgetq_lane_f64::<1>(sum))
}

#[target_feature(enable = "neon")]
pub(super) fn spread_f64<const RAMPED: bool, const CONJ: bool>(
    grid: &mut [Complex64],
    block: &DenseBlock<'_>,
    ramp: PreparedRamp<'_>,
    value: Complex64,
) {
    let ([x0, y0], [sx, sy]) = (block.origin, block.support);
    let mut row_phasor = ramp.row_start;
    for iy in 0..sy {
        let base = (y0 + iy) * block.nx + x0;
        let row = &mut grid[base..base + sx];
        let taps = &block.taps[iy * sx..iy * sx + sx];
        if !RAMPED {
            spread_row_unramped::<CONJ>(row, taps, value);
            continue;
        }
        let mut start = value * row_phasor;
        for (cells, seg_taps) in row.chunks_mut(RAMP_SEGMENT).zip(taps.chunks(RAMP_SEGMENT)) {
            spread_segment_ramped::<CONJ>(cells, seg_taps, &ramp.factors[..cells.len()], start);
            start *= ramp.segment;
        }
        row_phasor *= ramp.step_y;
    }
}

#[target_feature(enable = "neon")]
fn spread_row_unramped<const CONJ: bool>(
    row: &mut [Complex64],
    taps: &[Complex32],
    value: Complex64,
) {
    let len = row.len();
    assert_eq!(taps.len(), len);
    let hi_mask = hi_sign_mask();
    let lo_mask = lo_sign_mask();
    let v_re = vdupq_n_f64(value.re);
    let v_im = vdupq_n_f64(value.im);
    let r_ptr = row.as_mut_ptr();
    let t_ptr = taps.as_ptr();
    let mut i = 0;
    while i + 4 <= len {
        // SAFETY: `i + 4 <= len`, and both slices have `len` elements.
        unsafe {
            let (r0, r1) = load_tap2(t_ptr.add(i));
            let (r2, r3) = load_tap2(t_ptr.add(i + 2));
            let t0 = orient_spread::<CONJ>(r0, hi_mask);
            let t1 = orient_spread::<CONJ>(r1, hi_mask);
            let t2 = orient_spread::<CONJ>(r2, hi_mask);
            let t3 = orient_spread::<CONJ>(r3, hi_mask);
            fma_accum_c64(r_ptr.add(i), v_re, v_im, t0, lo_mask);
            fma_accum_c64(r_ptr.add(i + 1), v_re, v_im, t1, lo_mask);
            fma_accum_c64(r_ptr.add(i + 2), v_re, v_im, t2, lo_mask);
            fma_accum_c64(r_ptr.add(i + 3), v_re, v_im, t3, lo_mask);
        }
        i += 4;
    }
    if i + 2 <= len {
        // SAFETY: `i + 2 <= len`, and both slices have `len` elements.
        unsafe {
            let (r0, r1) = load_tap2(t_ptr.add(i));
            let t0 = orient_spread::<CONJ>(r0, hi_mask);
            let t1 = orient_spread::<CONJ>(r1, hi_mask);
            fma_accum_c64(r_ptr.add(i), v_re, v_im, t0, lo_mask);
            fma_accum_c64(r_ptr.add(i + 1), v_re, v_im, t1, lo_mask);
        }
        i += 2;
    }
    if i < len {
        row[i] += value * oriented_const::<CONJ>(taps[i]);
    }
}

#[target_feature(enable = "neon")]
fn spread_segment_ramped<const CONJ: bool>(
    cells: &mut [Complex64],
    taps: &[Complex32],
    factors: &[Complex64],
    start: Complex64,
) {
    let len = cells.len();
    assert!(taps.len() == len && factors.len() == len);
    let hi_mask = hi_sign_mask();
    let lo_mask = lo_sign_mask();
    let s_re = vdupq_n_f64(start.re);
    let s_im = vdupq_n_f64(start.im);
    let c_ptr = cells.as_mut_ptr();
    let t_ptr = taps.as_ptr();
    let f_ptr = factors.as_ptr();
    let mut i = 0;
    while i + 4 <= len {
        // SAFETY: `i + 4 <= len`, and all three slices have `len` elements.
        unsafe {
            let (r0, r1) = load_tap2(t_ptr.add(i));
            let (r2, r3) = load_tap2(t_ptr.add(i + 2));
            let w0 = cmul_fma(
                orient_spread::<CONJ>(r0, hi_mask),
                load_c64(f_ptr.add(i)),
                lo_mask,
            );
            let w1 = cmul_fma(
                orient_spread::<CONJ>(r1, hi_mask),
                load_c64(f_ptr.add(i + 1)),
                lo_mask,
            );
            let w2 = cmul_fma(
                orient_spread::<CONJ>(r2, hi_mask),
                load_c64(f_ptr.add(i + 2)),
                lo_mask,
            );
            let w3 = cmul_fma(
                orient_spread::<CONJ>(r3, hi_mask),
                load_c64(f_ptr.add(i + 3)),
                lo_mask,
            );
            fma_accum_c64(c_ptr.add(i), s_re, s_im, w0, lo_mask);
            fma_accum_c64(c_ptr.add(i + 1), s_re, s_im, w1, lo_mask);
            fma_accum_c64(c_ptr.add(i + 2), s_re, s_im, w2, lo_mask);
            fma_accum_c64(c_ptr.add(i + 3), s_re, s_im, w3, lo_mask);
        }
        i += 4;
    }
    if i + 2 <= len {
        // SAFETY: `i + 2 <= len`, and all three slices have `len` elements.
        unsafe {
            let (r0, r1) = load_tap2(t_ptr.add(i));
            let w0 = cmul_fma(
                orient_spread::<CONJ>(r0, hi_mask),
                load_c64(f_ptr.add(i)),
                lo_mask,
            );
            let w1 = cmul_fma(
                orient_spread::<CONJ>(r1, hi_mask),
                load_c64(f_ptr.add(i + 1)),
                lo_mask,
            );
            fma_accum_c64(c_ptr.add(i), s_re, s_im, w0, lo_mask);
            fma_accum_c64(c_ptr.add(i + 1), s_re, s_im, w1, lo_mask);
        }
        i += 2;
    }
    if i < len {
        cells[i] += start * (oriented_const::<CONJ>(taps[i]) * factors[i]);
    }
}

#[target_feature(enable = "neon")]
pub(super) fn spread_pair_f64<const RAMPED: bool, const CONJ: bool>(
    grid0: &mut [Complex64],
    grid1: &mut [Complex64],
    block: &DenseBlock<'_>,
    ramp: PreparedRamp<'_>,
    value0: Complex64,
    scale1: f64,
) {
    let ([x0, y0], [sx, sy]) = (block.origin, block.support);
    let mut row_phasor = ramp.row_start;
    for iy in 0..sy {
        let base = (y0 + iy) * block.nx + x0;
        let row0 = &mut grid0[base..base + sx];
        let row1 = &mut grid1[base..base + sx];
        let taps = &block.taps[iy * sx..iy * sx + sx];
        if !RAMPED {
            spread_pair_row_unramped::<CONJ>(row0, row1, taps, value0, scale1);
            continue;
        }
        let mut start = value0 * row_phasor;
        for ((c0, c1), seg_taps) in row0
            .chunks_mut(RAMP_SEGMENT)
            .zip(row1.chunks_mut(RAMP_SEGMENT))
            .zip(taps.chunks(RAMP_SEGMENT))
        {
            spread_pair_segment_ramped::<CONJ>(
                c0,
                c1,
                seg_taps,
                &ramp.factors[..c0.len()],
                start,
                scale1,
            );
            start *= ramp.segment;
        }
        row_phasor *= ramp.step_y;
    }
}

#[target_feature(enable = "neon")]
fn spread_pair_row_unramped<const CONJ: bool>(
    row0: &mut [Complex64],
    row1: &mut [Complex64],
    taps: &[Complex32],
    value0: Complex64,
    scale1: f64,
) {
    let len = row0.len();
    assert!(row1.len() == len && taps.len() == len);
    let hi_mask = hi_sign_mask();
    let lo_mask = lo_sign_mask();
    let v_re = vdupq_n_f64(value0.re);
    let v_im = vdupq_n_f64(value0.im);
    let s1_v = vdupq_n_f64(scale1);
    let g0_ptr = row0.as_mut_ptr();
    let g1_ptr = row1.as_mut_ptr();
    let t_ptr = taps.as_ptr();
    let mut i = 0;
    while i + 2 <= len {
        // SAFETY: `i + 2 <= len`, and all three slices have `len` elements.
        unsafe {
            let (r0, r1) = load_tap2(t_ptr.add(i));
            let t0 = orient_spread::<CONJ>(r0, hi_mask);
            let t1 = orient_spread::<CONJ>(r1, hi_mask);
            let a0 = cmul_fma_splat(v_re, v_im, t0, lo_mask);
            let a1 = cmul_fma_splat(v_re, v_im, t1, lo_mask);
            store_c64(g0_ptr.add(i), vaddq_f64(load_c64(g0_ptr.add(i)), a0));
            store_c64(
                g0_ptr.add(i + 1),
                vaddq_f64(load_c64(g0_ptr.add(i + 1)), a1),
            );
            store_c64(g1_ptr.add(i), vfmaq_f64(load_c64(g1_ptr.add(i)), a0, s1_v));
            store_c64(
                g1_ptr.add(i + 1),
                vfmaq_f64(load_c64(g1_ptr.add(i + 1)), a1, s1_v),
            );
        }
        i += 2;
    }
    if i < len {
        let added0 = value0 * oriented_const::<CONJ>(taps[i]);
        row0[i] += added0;
        row1[i] += added0 * scale1;
    }
}

#[target_feature(enable = "neon")]
fn spread_pair_segment_ramped<const CONJ: bool>(
    row0: &mut [Complex64],
    row1: &mut [Complex64],
    taps: &[Complex32],
    factors: &[Complex64],
    start: Complex64,
    scale1: f64,
) {
    let len = row0.len();
    assert!(row1.len() == len && taps.len() == len && factors.len() == len);
    let hi_mask = hi_sign_mask();
    let lo_mask = lo_sign_mask();
    let s_re = vdupq_n_f64(start.re);
    let s_im = vdupq_n_f64(start.im);
    let s1_v = vdupq_n_f64(scale1);
    let g0_ptr = row0.as_mut_ptr();
    let g1_ptr = row1.as_mut_ptr();
    let t_ptr = taps.as_ptr();
    let f_ptr = factors.as_ptr();
    let mut i = 0;
    while i + 2 <= len {
        // SAFETY: `i + 2 <= len`, and all four slices have `len` elements.
        unsafe {
            let (r0, r1) = load_tap2(t_ptr.add(i));
            let t0 = orient_spread::<CONJ>(r0, hi_mask);
            let t1 = orient_spread::<CONJ>(r1, hi_mask);
            let w0 = cmul_fma(t0, load_c64(f_ptr.add(i)), lo_mask);
            let w1 = cmul_fma(t1, load_c64(f_ptr.add(i + 1)), lo_mask);
            let a0 = cmul_fma_splat(s_re, s_im, w0, lo_mask);
            let a1 = cmul_fma_splat(s_re, s_im, w1, lo_mask);
            store_c64(g0_ptr.add(i), vaddq_f64(load_c64(g0_ptr.add(i)), a0));
            store_c64(
                g0_ptr.add(i + 1),
                vaddq_f64(load_c64(g0_ptr.add(i + 1)), a1),
            );
            store_c64(g1_ptr.add(i), vfmaq_f64(load_c64(g1_ptr.add(i)), a0, s1_v));
            store_c64(
                g1_ptr.add(i + 1),
                vfmaq_f64(load_c64(g1_ptr.add(i + 1)), a1, s1_v),
            );
        }
        i += 2;
    }
    if i < len {
        let added0 = start * (oriented_const::<CONJ>(taps[i]) * factors[i]);
        row0[i] += added0;
        row1[i] += added0 * scale1;
    }
}

#[target_feature(enable = "neon")]
#[allow(clippy::too_many_arguments)]
pub(super) fn spread_triple_f64<const RAMPED: bool, const CONJ: bool>(
    grid0: &mut [Complex64],
    grid1: &mut [Complex64],
    grid2: &mut [Complex64],
    block: &DenseBlock<'_>,
    ramp: PreparedRamp<'_>,
    value0: Complex64,
    scales: [f64; 2],
) {
    let ([x0, y0], [sx, sy]) = (block.origin, block.support);
    let mut row_phasor = ramp.row_start;
    for iy in 0..sy {
        let base = (y0 + iy) * block.nx + x0;
        let row0 = &mut grid0[base..base + sx];
        let row1 = &mut grid1[base..base + sx];
        let row2 = &mut grid2[base..base + sx];
        let taps = &block.taps[iy * sx..iy * sx + sx];
        if !RAMPED {
            spread_triple_row_unramped::<CONJ>(row0, row1, row2, taps, value0, scales);
            continue;
        }
        let mut start = value0 * row_phasor;
        for (((c0, c1), c2), seg_taps) in row0
            .chunks_mut(RAMP_SEGMENT)
            .zip(row1.chunks_mut(RAMP_SEGMENT))
            .zip(row2.chunks_mut(RAMP_SEGMENT))
            .zip(taps.chunks(RAMP_SEGMENT))
        {
            spread_triple_segment_ramped::<CONJ>(
                c0,
                c1,
                c2,
                seg_taps,
                &ramp.factors[..c0.len()],
                start,
                scales,
            );
            start *= ramp.segment;
        }
        row_phasor *= ramp.step_y;
    }
}

#[target_feature(enable = "neon")]
fn spread_triple_row_unramped<const CONJ: bool>(
    row0: &mut [Complex64],
    row1: &mut [Complex64],
    row2: &mut [Complex64],
    taps: &[Complex32],
    value0: Complex64,
    [scale1, scale2]: [f64; 2],
) {
    let len = row0.len();
    assert!(row1.len() == len && row2.len() == len && taps.len() == len);
    let hi_mask = hi_sign_mask();
    let lo_mask = lo_sign_mask();
    let v_re = vdupq_n_f64(value0.re);
    let v_im = vdupq_n_f64(value0.im);
    let s1_v = vdupq_n_f64(scale1);
    let s2_v = vdupq_n_f64(scale2);
    let g0_ptr = row0.as_mut_ptr();
    let g1_ptr = row1.as_mut_ptr();
    let g2_ptr = row2.as_mut_ptr();
    let t_ptr = taps.as_ptr();
    let mut i = 0;
    while i + 2 <= len {
        // SAFETY: `i + 2 <= len`, and all four slices have `len` elements.
        unsafe {
            let (r0, r1) = load_tap2(t_ptr.add(i));
            let t0 = orient_spread::<CONJ>(r0, hi_mask);
            let t1 = orient_spread::<CONJ>(r1, hi_mask);
            let a0 = cmul_fma_splat(v_re, v_im, t0, lo_mask);
            let a1 = cmul_fma_splat(v_re, v_im, t1, lo_mask);
            store_c64(g0_ptr.add(i), vaddq_f64(load_c64(g0_ptr.add(i)), a0));
            store_c64(
                g0_ptr.add(i + 1),
                vaddq_f64(load_c64(g0_ptr.add(i + 1)), a1),
            );
            store_c64(g1_ptr.add(i), vfmaq_f64(load_c64(g1_ptr.add(i)), a0, s1_v));
            store_c64(
                g1_ptr.add(i + 1),
                vfmaq_f64(load_c64(g1_ptr.add(i + 1)), a1, s1_v),
            );
            store_c64(g2_ptr.add(i), vfmaq_f64(load_c64(g2_ptr.add(i)), a0, s2_v));
            store_c64(
                g2_ptr.add(i + 1),
                vfmaq_f64(load_c64(g2_ptr.add(i + 1)), a1, s2_v),
            );
        }
        i += 2;
    }
    if i < len {
        let added0 = value0 * oriented_const::<CONJ>(taps[i]);
        row0[i] += added0;
        row1[i] += added0 * scale1;
        row2[i] += added0 * scale2;
    }
}

#[target_feature(enable = "neon")]
fn spread_triple_segment_ramped<const CONJ: bool>(
    row0: &mut [Complex64],
    row1: &mut [Complex64],
    row2: &mut [Complex64],
    taps: &[Complex32],
    factors: &[Complex64],
    start: Complex64,
    [scale1, scale2]: [f64; 2],
) {
    let len = row0.len();
    assert!(row1.len() == len && row2.len() == len && taps.len() == len && factors.len() == len);
    let hi_mask = hi_sign_mask();
    let lo_mask = lo_sign_mask();
    let s_re = vdupq_n_f64(start.re);
    let s_im = vdupq_n_f64(start.im);
    let s1_v = vdupq_n_f64(scale1);
    let s2_v = vdupq_n_f64(scale2);
    let g0_ptr = row0.as_mut_ptr();
    let g1_ptr = row1.as_mut_ptr();
    let g2_ptr = row2.as_mut_ptr();
    let t_ptr = taps.as_ptr();
    let f_ptr = factors.as_ptr();
    let mut i = 0;
    while i + 2 <= len {
        // SAFETY: `i + 2 <= len`, and all five slices have `len` elements.
        unsafe {
            let (r0, r1) = load_tap2(t_ptr.add(i));
            let t0 = orient_spread::<CONJ>(r0, hi_mask);
            let t1 = orient_spread::<CONJ>(r1, hi_mask);
            let w0 = cmul_fma(t0, load_c64(f_ptr.add(i)), lo_mask);
            let w1 = cmul_fma(t1, load_c64(f_ptr.add(i + 1)), lo_mask);
            let a0 = cmul_fma_splat(s_re, s_im, w0, lo_mask);
            let a1 = cmul_fma_splat(s_re, s_im, w1, lo_mask);
            store_c64(g0_ptr.add(i), vaddq_f64(load_c64(g0_ptr.add(i)), a0));
            store_c64(
                g0_ptr.add(i + 1),
                vaddq_f64(load_c64(g0_ptr.add(i + 1)), a1),
            );
            store_c64(g1_ptr.add(i), vfmaq_f64(load_c64(g1_ptr.add(i)), a0, s1_v));
            store_c64(
                g1_ptr.add(i + 1),
                vfmaq_f64(load_c64(g1_ptr.add(i + 1)), a1, s1_v),
            );
            store_c64(g2_ptr.add(i), vfmaq_f64(load_c64(g2_ptr.add(i)), a0, s2_v));
            store_c64(
                g2_ptr.add(i + 1),
                vfmaq_f64(load_c64(g2_ptr.add(i + 1)), a1, s2_v),
            );
        }
        i += 2;
    }
    if i < len {
        let added0 = start * (oriented_const::<CONJ>(taps[i]) * factors[i]);
        row0[i] += added0;
        row1[i] += added0 * scale1;
        row2[i] += added0 * scale2;
    }
}

/// Spread Data and PSF Taylor-term grids in one pass over a dense CF tile,
/// loading each pair of `Complex32` taps once via `vld1q_f32`.
///
/// Caller guarantees `data_powers[0] == 1.0`, `psf_powers[0] == 1.0`,
/// `data_grids.len() == data_powers.len()`, and `psf_grids.len() == psf_powers.len()`.
#[target_feature(enable = "neon")]
#[allow(clippy::too_many_arguments)]
pub(super) fn spread_dense_data_psf_f64<const RAMPED: bool, const CONJ: bool>(
    data_grids: &mut [&mut [Complex64]],
    psf_grids: &mut [&mut [Complex64]],
    block: &DenseBlock<'_>,
    ramp: PreparedRamp<'_>,
    data_value: Complex64,
    psf_value_re: f64,
    data_powers: &[f64],
    psf_powers: &[f64],
) {
    debug_assert_eq!(data_grids.len(), data_powers.len());
    debug_assert_eq!(psf_grids.len(), psf_powers.len());
    match (data_grids.len(), psf_grids.len()) {
        (1, 1) => spread_dense_dp_fixed::<1, 1, RAMPED, CONJ>(
            data_grids,
            psf_grids,
            block,
            ramp,
            data_value,
            psf_value_re,
            data_powers,
            psf_powers,
        ),
        (2, 3) => spread_dense_dp_fixed::<2, 3, RAMPED, CONJ>(
            data_grids,
            psf_grids,
            block,
            ramp,
            data_value,
            psf_value_re,
            data_powers,
            psf_powers,
        ),
        _ => spread_dense_dp_dynamic::<RAMPED, CONJ>(
            data_grids,
            psf_grids,
            block,
            ramp,
            data_value,
            psf_value_re,
            data_powers,
            psf_powers,
        ),
    }
}

#[target_feature(enable = "neon")]
#[allow(clippy::too_many_arguments)]
fn spread_dense_dp_fixed<const ND: usize, const NP: usize, const RAMPED: bool, const CONJ: bool>(
    data_grids: &mut [&mut [Complex64]],
    psf_grids: &mut [&mut [Complex64]],
    block: &DenseBlock<'_>,
    ramp: PreparedRamp<'_>,
    data_value: Complex64,
    psf_value_re: f64,
    data_powers: &[f64],
    psf_powers: &[f64],
) {
    let ([x0, y0], [sx, sy]) = (block.origin, block.support);
    let hi_mask = hi_sign_mask();
    let lo_mask = lo_sign_mask();
    let d_scales: [float64x2_t; ND] = std::array::from_fn(|t| vdupq_n_f64(data_powers[t]));
    let p_scales: [float64x2_t; NP] = std::array::from_fn(|t| vdupq_n_f64(psf_powers[t]));
    let mut row_phasor = ramp.row_start;
    let psf_base = Complex64::new(psf_value_re, 0.0);
    for iy in 0..sy {
        let base = (y0 + iy) * block.nx + x0;
        let taps = &block.taps[iy * sx..iy * sx + sx];
        let mut d_ptrs: [*mut Complex64; ND] = std::array::from_fn(|t| {
            let row = &mut data_grids[t][base..base + sx];
            row.as_mut_ptr()
        });
        let mut p_ptrs: [*mut Complex64; NP] = std::array::from_fn(|t| {
            let row = &mut psf_grids[t][base..base + sx];
            row.as_mut_ptr()
        });
        let mut d_start = if RAMPED {
            data_value * row_phasor
        } else {
            data_value
        };
        let mut p_start = if RAMPED {
            psf_base * row_phasor
        } else {
            psf_base
        };
        let mut offset = 0usize;
        for seg_taps in taps.chunks(RAMP_SEGMENT) {
            let seg_len = seg_taps.len();
            let t_ptr = seg_taps.as_ptr();
            let f_ptr = ramp.factors.as_ptr();
            let d_re = vdupq_n_f64(d_start.re);
            let d_im = vdupq_n_f64(d_start.im);
            let p_re = vdupq_n_f64(p_start.re);
            let p_im = vdupq_n_f64(p_start.im);
            let mut i = 0;
            while i + 2 <= seg_len {
                // SAFETY: `offset + i + 2 <= sx` and every row slice has length `sx`.
                unsafe {
                    let (r0, r1) = load_tap2(t_ptr.add(i));
                    let (w0, w1) = if RAMPED {
                        (
                            cmul_fma(
                                orient_spread::<CONJ>(r0, hi_mask),
                                load_c64(f_ptr.add(i)),
                                lo_mask,
                            ),
                            cmul_fma(
                                orient_spread::<CONJ>(r1, hi_mask),
                                load_c64(f_ptr.add(i + 1)),
                                lo_mask,
                            ),
                        )
                    } else {
                        (
                            orient_spread::<CONJ>(r0, hi_mask),
                            orient_spread::<CONJ>(r1, hi_mask),
                        )
                    };
                    if ND == 1 {
                        fma_accum_c64(d_ptrs[0].add(i), d_re, d_im, w0, lo_mask);
                        fma_accum_c64(d_ptrs[0].add(i + 1), d_re, d_im, w1, lo_mask);
                    } else {
                        let a_d0 = cmul_fma_splat(d_re, d_im, w0, lo_mask);
                        let a_d1 = cmul_fma_splat(d_re, d_im, w1, lo_mask);
                        store_c64(
                            d_ptrs[0].add(i),
                            vaddq_f64(load_c64(d_ptrs[0].add(i)), a_d0),
                        );
                        store_c64(
                            d_ptrs[0].add(i + 1),
                            vaddq_f64(load_c64(d_ptrs[0].add(i + 1)), a_d1),
                        );
                        for t in 1..ND {
                            store_c64(
                                d_ptrs[t].add(i),
                                vfmaq_f64(load_c64(d_ptrs[t].add(i)), a_d0, d_scales[t]),
                            );
                            store_c64(
                                d_ptrs[t].add(i + 1),
                                vfmaq_f64(load_c64(d_ptrs[t].add(i + 1)), a_d1, d_scales[t]),
                            );
                        }
                    }
                    if NP == 1 {
                        fma_accum_c64(p_ptrs[0].add(i), p_re, p_im, w0, lo_mask);
                        fma_accum_c64(p_ptrs[0].add(i + 1), p_re, p_im, w1, lo_mask);
                    } else {
                        let (a_p0, a_p1) = if RAMPED {
                            (
                                cmul_fma_splat(p_re, p_im, w0, lo_mask),
                                cmul_fma_splat(p_re, p_im, w1, lo_mask),
                            )
                        } else {
                            (vmulq_f64(p_re, w0), vmulq_f64(p_re, w1))
                        };
                        store_c64(
                            p_ptrs[0].add(i),
                            vaddq_f64(load_c64(p_ptrs[0].add(i)), a_p0),
                        );
                        store_c64(
                            p_ptrs[0].add(i + 1),
                            vaddq_f64(load_c64(p_ptrs[0].add(i + 1)), a_p1),
                        );
                        for t in 1..NP {
                            store_c64(
                                p_ptrs[t].add(i),
                                vfmaq_f64(load_c64(p_ptrs[t].add(i)), a_p0, p_scales[t]),
                            );
                            store_c64(
                                p_ptrs[t].add(i + 1),
                                vfmaq_f64(load_c64(p_ptrs[t].add(i + 1)), a_p1, p_scales[t]),
                            );
                        }
                    }
                }
                i += 2;
            }
            if i < seg_len {
                let w = if RAMPED {
                    oriented_const::<CONJ>(seg_taps[i]) * ramp.factors[i]
                } else {
                    oriented_const::<CONJ>(seg_taps[i])
                };
                let d0 = d_start * w;
                let p0 = p_start * w;
                data_grids[0][base + offset + i] += d0;
                for t in 1..ND {
                    data_grids[t][base + offset + i] += d0 * data_powers[t];
                }
                psf_grids[0][base + offset + i] += p0;
                for t in 1..NP {
                    psf_grids[t][base + offset + i] += p0 * psf_powers[t];
                }
            }
            offset += seg_len;
            for ptr in &mut d_ptrs {
                // SAFETY: advances within the validated `sx`-element row.
                *ptr = unsafe { ptr.add(seg_len) };
            }
            for ptr in &mut p_ptrs {
                // SAFETY: advances within the validated `sx`-element row.
                *ptr = unsafe { ptr.add(seg_len) };
            }
            if RAMPED {
                d_start *= ramp.segment;
                p_start *= ramp.segment;
            }
        }
        if RAMPED {
            row_phasor *= ramp.step_y;
        }
    }
}

#[target_feature(enable = "neon")]
#[allow(clippy::too_many_arguments)]
fn spread_dense_dp_dynamic<const RAMPED: bool, const CONJ: bool>(
    data_grids: &mut [&mut [Complex64]],
    psf_grids: &mut [&mut [Complex64]],
    block: &DenseBlock<'_>,
    ramp: PreparedRamp<'_>,
    data_value: Complex64,
    psf_value_re: f64,
    data_powers: &[f64],
    psf_powers: &[f64],
) {
    let ([x0, y0], [sx, sy]) = (block.origin, block.support);
    let hi_mask = hi_sign_mask();
    let lo_mask = lo_sign_mask();
    let psf_base = Complex64::new(psf_value_re, 0.0);
    let mut row_phasor = ramp.row_start;
    for iy in 0..sy {
        let base = (y0 + iy) * block.nx + x0;
        let taps = &block.taps[iy * sx..iy * sx + sx];
        let mut d_start = if RAMPED {
            data_value * row_phasor
        } else {
            data_value
        };
        let mut p_start = if RAMPED {
            psf_base * row_phasor
        } else {
            psf_base
        };
        let mut offset = 0usize;
        for seg_taps in taps.chunks(RAMP_SEGMENT) {
            let seg_len = seg_taps.len();
            let t_ptr = seg_taps.as_ptr();
            let f_ptr = ramp.factors.as_ptr();
            let d_re = vdupq_n_f64(d_start.re);
            let d_im = vdupq_n_f64(d_start.im);
            let p_re = vdupq_n_f64(p_start.re);
            let p_im = vdupq_n_f64(p_start.im);
            let mut i = 0;
            while i + 2 <= seg_len {
                let col = base + offset + i;
                // SAFETY: `i + 2 <= seg_len` and `col + 2 <= grid.len()` validated below.
                unsafe {
                    let (r0, r1) = load_tap2(t_ptr.add(i));
                    let (w0, w1) = if RAMPED {
                        (
                            cmul_fma(
                                orient_spread::<CONJ>(r0, hi_mask),
                                load_c64(f_ptr.add(i)),
                                lo_mask,
                            ),
                            cmul_fma(
                                orient_spread::<CONJ>(r1, hi_mask),
                                load_c64(f_ptr.add(i + 1)),
                                lo_mask,
                            ),
                        )
                    } else {
                        (
                            orient_spread::<CONJ>(r0, hi_mask),
                            orient_spread::<CONJ>(r1, hi_mask),
                        )
                    };
                    let a_d0 = cmul_fma_splat(d_re, d_im, w0, lo_mask);
                    let a_d1 = cmul_fma_splat(d_re, d_im, w1, lo_mask);
                    for (grid, &pow) in data_grids.iter_mut().zip(data_powers) {
                        let ptr = grid[col..col + 2].as_mut_ptr();
                        let s = vdupq_n_f64(pow);
                        store_c64(ptr, vfmaq_f64(load_c64(ptr), a_d0, s));
                        store_c64(ptr.add(1), vfmaq_f64(load_c64(ptr.add(1)), a_d1, s));
                    }
                    let (a_p0, a_p1) = if RAMPED {
                        (
                            cmul_fma_splat(p_re, p_im, w0, lo_mask),
                            cmul_fma_splat(p_re, p_im, w1, lo_mask),
                        )
                    } else {
                        (vmulq_f64(p_re, w0), vmulq_f64(p_re, w1))
                    };
                    for (grid, &pow) in psf_grids.iter_mut().zip(psf_powers) {
                        let ptr = grid[col..col + 2].as_mut_ptr();
                        let s = vdupq_n_f64(pow);
                        store_c64(ptr, vfmaq_f64(load_c64(ptr), a_p0, s));
                        store_c64(ptr.add(1), vfmaq_f64(load_c64(ptr.add(1)), a_p1, s));
                    }
                }
                i += 2;
            }
            if i < seg_len {
                let w = if RAMPED {
                    oriented_const::<CONJ>(seg_taps[i]) * ramp.factors[i]
                } else {
                    oriented_const::<CONJ>(seg_taps[i])
                };
                let d0 = d_start * w;
                let p0 = p_start * w;
                let col = base + offset + i;
                for (grid, &pow) in data_grids.iter_mut().zip(data_powers) {
                    grid[col] += d0 * pow;
                }
                for (grid, &pow) in psf_grids.iter_mut().zip(psf_powers) {
                    grid[col] += p0 * pow;
                }
            }
            offset += seg_len;
            if RAMPED {
                d_start *= ramp.segment;
                p_start *= ramp.segment;
            }
        }
        if RAMPED {
            row_phasor *= ramp.step_y;
        }
    }
}

#[target_feature(enable = "neon")]
pub(super) fn gather_f64<const RAMPED: bool, const CONJ: bool>(
    grid: &[Complex64],
    block: &DenseBlock<'_>,
    ramp: PreparedRamp<'_>,
) -> Complex64 {
    let ([x0, y0], [sx, sy]) = (block.origin, block.support);
    let lo_mask = lo_sign_mask();
    if !RAMPED {
        let mut acc_a = vdupq_n_f64(0.0);
        let mut acc_b = vdupq_n_f64(0.0);
        let mut tail = Complex64::default();
        for iy in 0..sy {
            let base = (y0 + iy) * block.nx + x0;
            gather_row_unramped::<CONJ>(
                &grid[base..base + sx],
                &block.taps[iy * sx..iy * sx + sx],
                (&mut acc_a, &mut acc_b),
                &mut tail,
            );
        }
        return finish_acc(acc_a, acc_b, lo_mask) + tail;
    }
    let mut sum = Complex64::default();
    let mut row_conj = ramp.row_start.conj();
    let step_y_conj = ramp.step_y.conj();
    let segment_conj = ramp.segment.conj();
    for iy in 0..sy {
        let base = (y0 + iy) * block.nx + x0;
        let row = &grid[base..base + sx];
        let taps = &block.taps[iy * sx..iy * sx + sx];
        let mut start_conj = row_conj;
        for (cells, seg_taps) in row.chunks(RAMP_SEGMENT).zip(taps.chunks(RAMP_SEGMENT)) {
            let seg_sum =
                gather_segment_ramped::<CONJ>(cells, seg_taps, &ramp.conj_factors[..cells.len()]);
            sum += start_conj * seg_sum;
            start_conj *= segment_conj;
        }
        row_conj *= step_y_conj;
    }
    sum
}

#[target_feature(enable = "neon")]
fn gather_row_unramped<const CONJ: bool>(
    row: &[Complex64],
    taps: &[Complex32],
    (acc_a, acc_b): (&mut float64x2_t, &mut float64x2_t),
    tail: &mut Complex64,
) {
    let len = row.len();
    assert_eq!(taps.len(), len);
    let hi_mask = hi_sign_mask();
    let mut a0 = *acc_a;
    let mut b0 = *acc_b;
    let mut a1 = vdupq_n_f64(0.0);
    let mut b1 = vdupq_n_f64(0.0);
    let r_ptr = row.as_ptr();
    let t_ptr = taps.as_ptr();
    let mut i = 0;
    while i + 4 <= len {
        // SAFETY: `i + 4 <= len`, and both slices have `len` elements.
        unsafe {
            let (r0, r1) = load_tap2(t_ptr.add(i));
            let (r2, r3) = load_tap2(t_ptr.add(i + 2));
            let w0 = orient_gather::<CONJ>(r0, hi_mask);
            let w1 = orient_gather::<CONJ>(r1, hi_mask);
            let w2 = orient_gather::<CONJ>(r2, hi_mask);
            let w3 = orient_gather::<CONJ>(r3, hi_mask);
            let c0 = load_c64(r_ptr.add(i));
            let c1 = load_c64(r_ptr.add(i + 1));
            let c2 = load_c64(r_ptr.add(i + 2));
            let c3 = load_c64(r_ptr.add(i + 3));
            a0 = vfmaq_f64(a0, vdupq_laneq_f64::<0>(w0), c0);
            b0 = vfmaq_f64(b0, vdupq_laneq_f64::<1>(w0), vextq_f64::<1>(c0, c0));
            a1 = vfmaq_f64(a1, vdupq_laneq_f64::<0>(w1), c1);
            b1 = vfmaq_f64(b1, vdupq_laneq_f64::<1>(w1), vextq_f64::<1>(c1, c1));
            a0 = vfmaq_f64(a0, vdupq_laneq_f64::<0>(w2), c2);
            b0 = vfmaq_f64(b0, vdupq_laneq_f64::<1>(w2), vextq_f64::<1>(c2, c2));
            a1 = vfmaq_f64(a1, vdupq_laneq_f64::<0>(w3), c3);
            b1 = vfmaq_f64(b1, vdupq_laneq_f64::<1>(w3), vextq_f64::<1>(c3, c3));
        }
        i += 4;
    }
    if i + 2 <= len {
        // SAFETY: `i + 2 <= len`, and both slices have `len` elements.
        unsafe {
            let (r0, r1) = load_tap2(t_ptr.add(i));
            let w0 = orient_gather::<CONJ>(r0, hi_mask);
            let w1 = orient_gather::<CONJ>(r1, hi_mask);
            let c0 = load_c64(r_ptr.add(i));
            let c1 = load_c64(r_ptr.add(i + 1));
            a0 = vfmaq_f64(a0, vdupq_laneq_f64::<0>(w0), c0);
            b0 = vfmaq_f64(b0, vdupq_laneq_f64::<1>(w0), vextq_f64::<1>(c0, c0));
            a1 = vfmaq_f64(a1, vdupq_laneq_f64::<0>(w1), c1);
            b1 = vfmaq_f64(b1, vdupq_laneq_f64::<1>(w1), vextq_f64::<1>(c1, c1));
        }
        i += 2;
    }
    *acc_a = vaddq_f64(a0, a1);
    *acc_b = vaddq_f64(b0, b1);
    if i < len {
        *tail += oriented_conj_const::<CONJ>(taps[i]) * row[i];
    }
}

#[target_feature(enable = "neon")]
fn gather_segment_ramped<const CONJ: bool>(
    cells: &[Complex64],
    taps: &[Complex32],
    conj_factors: &[Complex64],
) -> Complex64 {
    let len = cells.len();
    assert!(taps.len() == len && conj_factors.len() == len);
    let hi_mask = hi_sign_mask();
    let lo_mask = lo_sign_mask();
    let mut a0 = vdupq_n_f64(0.0);
    let mut b0 = vdupq_n_f64(0.0);
    let mut a1 = vdupq_n_f64(0.0);
    let mut b1 = vdupq_n_f64(0.0);
    let c_ptr = cells.as_ptr();
    let t_ptr = taps.as_ptr();
    let f_ptr = conj_factors.as_ptr();
    let mut i = 0;
    while i + 2 <= len {
        // SAFETY: `i + 2 <= len`, and all three slices have `len` elements.
        unsafe {
            let (r0, r1) = load_tap2(t_ptr.add(i));
            let t0 = orient_gather::<CONJ>(r0, hi_mask);
            let t1 = orient_gather::<CONJ>(r1, hi_mask);
            let w0 = cmul_fma(t0, load_c64(f_ptr.add(i)), lo_mask);
            let w1 = cmul_fma(t1, load_c64(f_ptr.add(i + 1)), lo_mask);
            let g0 = load_c64(c_ptr.add(i));
            let g1 = load_c64(c_ptr.add(i + 1));
            a0 = vfmaq_f64(a0, vdupq_laneq_f64::<0>(w0), g0);
            b0 = vfmaq_f64(b0, vdupq_laneq_f64::<1>(w0), vextq_f64::<1>(g0, g0));
            a1 = vfmaq_f64(a1, vdupq_laneq_f64::<0>(w1), g1);
            b1 = vfmaq_f64(b1, vdupq_laneq_f64::<1>(w1), vextq_f64::<1>(g1, g1));
        }
        i += 2;
    }
    let mut total = finish_acc(vaddq_f64(a0, a1), vaddq_f64(b0, b1), lo_mask);
    if i < len {
        total += (oriented_conj_const::<CONJ>(taps[i]) * conj_factors[i]) * cells[i];
    }
    total
}

#[target_feature(enable = "neon")]
pub(super) fn gather_pair_f64<const RAMPED: bool, const CONJ: bool>(
    grid0: &[Complex64],
    grid1: &[Complex64],
    block: &DenseBlock<'_>,
    ramp: PreparedRamp<'_>,
    powers: [f64; 2],
) -> Complex64 {
    let ([x0, y0], [sx, sy]) = (block.origin, block.support);
    let lo_mask = lo_sign_mask();
    if !RAMPED {
        let mut acc_a = vdupq_n_f64(0.0);
        let mut acc_b = vdupq_n_f64(0.0);
        let mut tail = Complex64::default();
        for iy in 0..sy {
            let base = (y0 + iy) * block.nx + x0;
            gather_pair_row_unramped::<CONJ>(
                &grid0[base..base + sx],
                &grid1[base..base + sx],
                &block.taps[iy * sx..iy * sx + sx],
                powers,
                (&mut acc_a, &mut acc_b),
                &mut tail,
            );
        }
        return finish_acc(acc_a, acc_b, lo_mask) + tail;
    }
    let mut sum = Complex64::default();
    let mut row_conj = ramp.row_start.conj();
    let step_y_conj = ramp.step_y.conj();
    let segment_conj = ramp.segment.conj();
    for iy in 0..sy {
        let base = (y0 + iy) * block.nx + x0;
        let row0 = &grid0[base..base + sx];
        let row1 = &grid1[base..base + sx];
        let taps = &block.taps[iy * sx..iy * sx + sx];
        let mut start_conj = row_conj;
        for ((c0, c1), seg_taps) in row0
            .chunks(RAMP_SEGMENT)
            .zip(row1.chunks(RAMP_SEGMENT))
            .zip(taps.chunks(RAMP_SEGMENT))
        {
            let seg_sum = gather_pair_segment_ramped::<CONJ>(
                c0,
                c1,
                seg_taps,
                &ramp.conj_factors[..c0.len()],
                powers,
            );
            sum += start_conj * seg_sum;
            start_conj *= segment_conj;
        }
        row_conj *= step_y_conj;
    }
    sum
}

#[target_feature(enable = "neon")]
fn gather_pair_row_unramped<const CONJ: bool>(
    row0: &[Complex64],
    row1: &[Complex64],
    taps: &[Complex32],
    [p0, p1]: [f64; 2],
    (acc_a, acc_b): (&mut float64x2_t, &mut float64x2_t),
    tail: &mut Complex64,
) {
    let len = row0.len();
    assert!(row1.len() == len && taps.len() == len);
    let hi_mask = hi_sign_mask();
    let p0_v = vdupq_n_f64(p0);
    let p1_v = vdupq_n_f64(p1);
    let mut a0 = *acc_a;
    let mut b0 = *acc_b;
    let mut a1 = vdupq_n_f64(0.0);
    let mut b1 = vdupq_n_f64(0.0);
    let g0_ptr = row0.as_ptr();
    let g1_ptr = row1.as_ptr();
    let t_ptr = taps.as_ptr();
    let mut i = 0;
    while i + 2 <= len {
        // SAFETY: `i + 2 <= len`, and all three slices have `len` elements.
        unsafe {
            let (r0, r1) = load_tap2(t_ptr.add(i));
            let w0 = orient_gather::<CONJ>(r0, hi_mask);
            let w1 = orient_gather::<CONJ>(r1, hi_mask);
            let c0 = vfmaq_f64(
                vmulq_f64(load_c64(g0_ptr.add(i)), p0_v),
                load_c64(g1_ptr.add(i)),
                p1_v,
            );
            let c1 = vfmaq_f64(
                vmulq_f64(load_c64(g0_ptr.add(i + 1)), p0_v),
                load_c64(g1_ptr.add(i + 1)),
                p1_v,
            );
            a0 = vfmaq_f64(a0, vdupq_laneq_f64::<0>(w0), c0);
            b0 = vfmaq_f64(b0, vdupq_laneq_f64::<1>(w0), vextq_f64::<1>(c0, c0));
            a1 = vfmaq_f64(a1, vdupq_laneq_f64::<0>(w1), c1);
            b1 = vfmaq_f64(b1, vdupq_laneq_f64::<1>(w1), vextq_f64::<1>(c1, c1));
        }
        i += 2;
    }
    *acc_a = vaddq_f64(a0, a1);
    *acc_b = vaddq_f64(b0, b1);
    if i < len {
        let cell = row0[i] * p0 + row1[i] * p1;
        *tail += oriented_conj_const::<CONJ>(taps[i]) * cell;
    }
}

#[target_feature(enable = "neon")]
fn gather_pair_segment_ramped<const CONJ: bool>(
    row0: &[Complex64],
    row1: &[Complex64],
    taps: &[Complex32],
    conj_factors: &[Complex64],
    [p0, p1]: [f64; 2],
) -> Complex64 {
    let len = row0.len();
    assert!(row1.len() == len && taps.len() == len && conj_factors.len() == len);
    let hi_mask = hi_sign_mask();
    let lo_mask = lo_sign_mask();
    let p0_v = vdupq_n_f64(p0);
    let p1_v = vdupq_n_f64(p1);
    let mut a0 = vdupq_n_f64(0.0);
    let mut b0 = vdupq_n_f64(0.0);
    let mut a1 = vdupq_n_f64(0.0);
    let mut b1 = vdupq_n_f64(0.0);
    let g0_ptr = row0.as_ptr();
    let g1_ptr = row1.as_ptr();
    let t_ptr = taps.as_ptr();
    let f_ptr = conj_factors.as_ptr();
    let mut i = 0;
    while i + 2 <= len {
        // SAFETY: `i + 2 <= len`, and all four slices have `len` elements.
        unsafe {
            let (r0, r1) = load_tap2(t_ptr.add(i));
            let t0 = orient_gather::<CONJ>(r0, hi_mask);
            let t1 = orient_gather::<CONJ>(r1, hi_mask);
            let w0 = cmul_fma(t0, load_c64(f_ptr.add(i)), lo_mask);
            let w1 = cmul_fma(t1, load_c64(f_ptr.add(i + 1)), lo_mask);
            let c0 = vfmaq_f64(
                vmulq_f64(load_c64(g0_ptr.add(i)), p0_v),
                load_c64(g1_ptr.add(i)),
                p1_v,
            );
            let c1 = vfmaq_f64(
                vmulq_f64(load_c64(g0_ptr.add(i + 1)), p0_v),
                load_c64(g1_ptr.add(i + 1)),
                p1_v,
            );
            a0 = vfmaq_f64(a0, vdupq_laneq_f64::<0>(w0), c0);
            b0 = vfmaq_f64(b0, vdupq_laneq_f64::<1>(w0), vextq_f64::<1>(c0, c0));
            a1 = vfmaq_f64(a1, vdupq_laneq_f64::<0>(w1), c1);
            b1 = vfmaq_f64(b1, vdupq_laneq_f64::<1>(w1), vextq_f64::<1>(c1, c1));
        }
        i += 2;
    }
    let mut total = finish_acc(vaddq_f64(a0, a1), vaddq_f64(b0, b1), lo_mask);
    if i < len {
        let cell = row0[i] * p0 + row1[i] * p1;
        total += (oriented_conj_const::<CONJ>(taps[i]) * conj_factors[i]) * cell;
    }
    total
}
