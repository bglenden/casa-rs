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

#[target_feature(enable = "neon")]
#[inline]
unsafe fn load_tap1(ptr: *const Complex32) -> float64x2_t {
    // SAFETY: caller guarantees `ptr` points to a readable `Complex32`.
    vcvt_f64_f32(unsafe { vld1_f32(ptr.cast::<f32>()) })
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
fn cmul_nofma_splat(
    a_re: float64x2_t,
    a_im: float64x2_t,
    b: float64x2_t,
    lo_mask: uint64x2_t,
) -> float64x2_t {
    let b_swap_signed = xor_mask(vextq_f64::<1>(b, b), lo_mask);
    vaddq_f64(vmulq_f64(a_re, b), vmulq_f64(a_im, b_swap_signed))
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
    while i + 2 <= len {
        // SAFETY: `i + 2 <= len`, and both slices have `len` elements.
        unsafe {
            let t0 = orient_spread::<CONJ>(load_tap1(t_ptr.add(i)), hi_mask);
            let t1 = orient_spread::<CONJ>(load_tap1(t_ptr.add(i + 1)), hi_mask);
            let c0 = vaddq_f64(
                load_c64(r_ptr.add(i)),
                cmul_nofma_splat(v_re, v_im, t0, lo_mask),
            );
            let c1 = vaddq_f64(
                load_c64(r_ptr.add(i + 1)),
                cmul_nofma_splat(v_re, v_im, t1, lo_mask),
            );
            store_c64(r_ptr.add(i), c0);
            store_c64(r_ptr.add(i + 1), c1);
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
    while i + 2 <= len {
        // SAFETY: `i + 2 <= len`, and all three slices have `len` elements.
        unsafe {
            let t0 = orient_spread::<CONJ>(load_tap1(t_ptr.add(i)), hi_mask);
            let t1 = orient_spread::<CONJ>(load_tap1(t_ptr.add(i + 1)), hi_mask);
            let w0 = cmul_fma(t0, load_c64(f_ptr.add(i)), lo_mask);
            let w1 = cmul_fma(t1, load_c64(f_ptr.add(i + 1)), lo_mask);
            let w0_swap = xor_mask(vextq_f64::<1>(w0, w0), lo_mask);
            let w1_swap = xor_mask(vextq_f64::<1>(w1, w1), lo_mask);
            let c0 = vfmaq_f64(vfmaq_f64(load_c64(c_ptr.add(i)), s_re, w0), s_im, w0_swap);
            let c1 = vfmaq_f64(
                vfmaq_f64(load_c64(c_ptr.add(i + 1)), s_re, w1),
                s_im,
                w1_swap,
            );
            store_c64(c_ptr.add(i), c0);
            store_c64(c_ptr.add(i + 1), c1);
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
            let t0 = orient_spread::<CONJ>(load_tap1(t_ptr.add(i)), hi_mask);
            let t1 = orient_spread::<CONJ>(load_tap1(t_ptr.add(i + 1)), hi_mask);
            let a0 = cmul_nofma_splat(v_re, v_im, t0, lo_mask);
            let a1 = cmul_nofma_splat(v_re, v_im, t1, lo_mask);
            store_c64(g0_ptr.add(i), vaddq_f64(load_c64(g0_ptr.add(i)), a0));
            store_c64(
                g0_ptr.add(i + 1),
                vaddq_f64(load_c64(g0_ptr.add(i + 1)), a1),
            );
            store_c64(
                g1_ptr.add(i),
                vaddq_f64(load_c64(g1_ptr.add(i)), vmulq_f64(a0, s1_v)),
            );
            store_c64(
                g1_ptr.add(i + 1),
                vaddq_f64(load_c64(g1_ptr.add(i + 1)), vmulq_f64(a1, s1_v)),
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
            let t0 = orient_spread::<CONJ>(load_tap1(t_ptr.add(i)), hi_mask);
            let t1 = orient_spread::<CONJ>(load_tap1(t_ptr.add(i + 1)), hi_mask);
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
            let t0 = orient_spread::<CONJ>(load_tap1(t_ptr.add(i)), hi_mask);
            let t1 = orient_spread::<CONJ>(load_tap1(t_ptr.add(i + 1)), hi_mask);
            let a0 = cmul_nofma_splat(v_re, v_im, t0, lo_mask);
            let a1 = cmul_nofma_splat(v_re, v_im, t1, lo_mask);
            store_c64(g0_ptr.add(i), vaddq_f64(load_c64(g0_ptr.add(i)), a0));
            store_c64(
                g0_ptr.add(i + 1),
                vaddq_f64(load_c64(g0_ptr.add(i + 1)), a1),
            );
            store_c64(
                g1_ptr.add(i),
                vaddq_f64(load_c64(g1_ptr.add(i)), vmulq_f64(a0, s1_v)),
            );
            store_c64(
                g1_ptr.add(i + 1),
                vaddq_f64(load_c64(g1_ptr.add(i + 1)), vmulq_f64(a1, s1_v)),
            );
            store_c64(
                g2_ptr.add(i),
                vaddq_f64(load_c64(g2_ptr.add(i)), vmulq_f64(a0, s2_v)),
            );
            store_c64(
                g2_ptr.add(i + 1),
                vaddq_f64(load_c64(g2_ptr.add(i + 1)), vmulq_f64(a1, s2_v)),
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
    assert!(
        row1.len() == len && row2.len() == len && taps.len() == len && factors.len() == len
    );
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
            let t0 = orient_spread::<CONJ>(load_tap1(t_ptr.add(i)), hi_mask);
            let t1 = orient_spread::<CONJ>(load_tap1(t_ptr.add(i + 1)), hi_mask);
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
    while i + 2 <= len {
        // SAFETY: `i + 2 <= len`, and both slices have `len` elements.
        unsafe {
            let w0 = orient_gather::<CONJ>(load_tap1(t_ptr.add(i)), hi_mask);
            let w1 = orient_gather::<CONJ>(load_tap1(t_ptr.add(i + 1)), hi_mask);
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
            let t0 = orient_gather::<CONJ>(load_tap1(t_ptr.add(i)), hi_mask);
            let t1 = orient_gather::<CONJ>(load_tap1(t_ptr.add(i + 1)), hi_mask);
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
            let w0 = orient_gather::<CONJ>(load_tap1(t_ptr.add(i)), hi_mask);
            let w1 = orient_gather::<CONJ>(load_tap1(t_ptr.add(i + 1)), hi_mask);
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
            let t0 = orient_gather::<CONJ>(load_tap1(t_ptr.add(i)), hi_mask);
            let t1 = orient_gather::<CONJ>(load_tap1(t_ptr.add(i + 1)), hi_mask);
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
