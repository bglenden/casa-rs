// SPDX-License-Identifier: LGPL-3.0-or-later
//! AVX2+FMA `f64` dense spread and gather tap kernels (`#798`).

use std::arch::x86_64::*;

use num_complex::{Complex32, Complex64};

use super::super::dense::{
    DenseBlock, PreparedRamp, RAMP_SEGMENT, oriented_conj_const, oriented_const,
};

#[target_feature(enable = "avx2,fma")]
#[inline]
fn conj_mask() -> __m256d {
    _mm256_set_pd(-0.0, 0.0, -0.0, 0.0)
}

#[target_feature(enable = "avx2,fma")]
#[inline]
unsafe fn load_taps2(ptr: *const Complex32) -> __m256d {
    // SAFETY: caller guarantees at least two readable `Complex32` items at `ptr`.
    _mm256_cvtps_pd(unsafe { _mm_loadu_ps(ptr.cast::<f32>()) })
}

#[target_feature(enable = "avx2,fma")]
#[inline]
unsafe fn load_c64x2(ptr: *const Complex64) -> __m256d {
    // SAFETY: caller guarantees at least two readable `Complex64` items at `ptr`.
    unsafe { _mm256_loadu_pd(ptr.cast::<f64>()) }
}

#[target_feature(enable = "avx2,fma")]
#[inline]
unsafe fn store_c64x2(ptr: *mut Complex64, v: __m256d) {
    // SAFETY: caller guarantees at least two writable `Complex64` items at `ptr`.
    unsafe { _mm256_storeu_pd(ptr.cast::<f64>(), v) }
}

#[target_feature(enable = "avx2,fma")]
#[inline]
fn cmul_fma(a: __m256d, b: __m256d) -> __m256d {
    let a_re = _mm256_movedup_pd(a);
    let a_im = _mm256_unpackhi_pd(a, a);
    let b_swap = _mm256_permute_pd::<0b0101>(b);
    _mm256_fmaddsub_pd(a_re, b, _mm256_mul_pd(a_im, b_swap))
}

#[target_feature(enable = "avx2,fma")]
#[inline]
fn cmul_nofma_splat(a_re: __m256d, a_im: __m256d, b: __m256d) -> __m256d {
    let b_swap = _mm256_permute_pd::<0b0101>(b);
    _mm256_addsub_pd(_mm256_mul_pd(a_re, b), _mm256_mul_pd(a_im, b_swap))
}

#[target_feature(enable = "avx2,fma")]
#[inline]
fn orient_spread<const CONJ: bool>(taps: __m256d, mask: __m256d) -> __m256d {
    if CONJ {
        _mm256_xor_pd(taps, mask)
    } else {
        taps
    }
}

#[target_feature(enable = "avx2,fma")]
#[inline]
fn orient_gather<const CONJ: bool>(taps: __m256d, mask: __m256d) -> __m256d {
    if CONJ {
        taps
    } else {
        _mm256_xor_pd(taps, mask)
    }
}

#[target_feature(enable = "avx2,fma")]
#[inline]
fn hsum_acc(acc_a: __m256d, acc_b: __m256d) -> Complex64 {
    let v = _mm256_addsub_pd(acc_a, acc_b);
    let lo = _mm256_castpd256_pd128(v);
    let hi = _mm256_extractf128_pd::<1>(v);
    let sum = _mm_add_pd(lo, hi);
    let mut out = [0.0_f64; 2];
    // SAFETY: `out` holds two `f64` elements aligned to 8 bytes; `_mm_storeu_pd` is unaligned.
    unsafe { _mm_storeu_pd(out.as_mut_ptr(), sum) };
    Complex64::new(out[0], out[1])
}

#[target_feature(enable = "avx2,fma")]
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
            spread_segment_ramped_false::<CONJ>(row, taps, value);
            continue;
        }
        let mut start = value * row_phasor;
        for (cells, seg_taps) in row.chunks_mut(RAMP_SEGMENT).zip(taps.chunks(RAMP_SEGMENT)) {
            spread_segment_ramped_true::<CONJ>(
                cells,
                seg_taps,
                &ramp.factors[..cells.len()],
                start,
            );
            start *= ramp.segment;
        }
        row_phasor *= ramp.step_y;
    }
}

#[target_feature(enable = "avx2,fma")]
fn spread_segment_ramped_false<const CONJ: bool>(
    row: &mut [Complex64],
    taps: &[Complex32],
    value: Complex64,
) {
    let len = row.len();
    assert_eq!(taps.len(), len);
    let mask = conj_mask();
    let v_re = _mm256_set1_pd(value.re);
    let v_im = _mm256_set1_pd(value.im);
    let r_ptr = row.as_mut_ptr();
    let t_ptr = taps.as_ptr();
    let mut i = 0;
    while i + 4 <= len {
        // SAFETY: `i + 4 <= len`, and `row` / `taps` both have `len` elements.
        unsafe {
            let t0 = orient_spread::<CONJ>(load_taps2(t_ptr.add(i)), mask);
            let t1 = orient_spread::<CONJ>(load_taps2(t_ptr.add(i + 2)), mask);
            let c0 = _mm256_add_pd(load_c64x2(r_ptr.add(i)), cmul_nofma_splat(v_re, v_im, t0));
            let c1 = _mm256_add_pd(
                load_c64x2(r_ptr.add(i + 2)),
                cmul_nofma_splat(v_re, v_im, t1),
            );
            store_c64x2(r_ptr.add(i), c0);
            store_c64x2(r_ptr.add(i + 2), c1);
        }
        i += 4;
    }
    if i + 2 <= len {
        // SAFETY: `i + 2 <= len`, and `row` / `taps` both have `len` elements.
        unsafe {
            let t0 = orient_spread::<CONJ>(load_taps2(t_ptr.add(i)), mask);
            let c0 = _mm256_add_pd(load_c64x2(r_ptr.add(i)), cmul_nofma_splat(v_re, v_im, t0));
            store_c64x2(r_ptr.add(i), c0);
        }
        i += 2;
    }
    if i < len {
        row[i] += value * oriented_const::<CONJ>(taps[i]);
    }
}

#[target_feature(enable = "avx2,fma")]
#[inline]
unsafe fn accum_ramped_single(ptr: *mut Complex64, s_re: __m256d, s_im_alt: __m256d, w: __m256d) {
    // SAFETY: caller guarantees at least two readable/writable `Complex64` items at `ptr`.
    unsafe {
        let mut c = _mm256_fmadd_pd(s_re, w, load_c64x2(ptr));
        c = _mm256_fmadd_pd(s_im_alt, _mm256_permute_pd::<0b0101>(w), c);
        store_c64x2(ptr, c);
    }
}

#[target_feature(enable = "avx2,fma")]
fn spread_segment_ramped_true<const CONJ: bool>(
    cells: &mut [Complex64],
    taps: &[Complex32],
    factors: &[Complex64],
    start: Complex64,
) {
    let len = cells.len();
    assert!(taps.len() == len && factors.len() == len);
    let mask = conj_mask();
    let s_re = _mm256_set1_pd(start.re);
    let s_im_alt = _mm256_set_pd(start.im, -start.im, start.im, -start.im);
    let c_ptr = cells.as_mut_ptr();
    let t_ptr = taps.as_ptr();
    let f_ptr = factors.as_ptr();
    let mut i = 0;
    while i + 4 <= len {
        // SAFETY: `i + 4 <= len`, and all three slices have `len` elements.
        unsafe {
            let t0 = orient_spread::<CONJ>(load_taps2(t_ptr.add(i)), mask);
            let t1 = orient_spread::<CONJ>(load_taps2(t_ptr.add(i + 2)), mask);
            let w0 = cmul_fma(t0, load_c64x2(f_ptr.add(i)));
            let w1 = cmul_fma(t1, load_c64x2(f_ptr.add(i + 2)));
            accum_ramped_single(c_ptr.add(i), s_re, s_im_alt, w0);
            accum_ramped_single(c_ptr.add(i + 2), s_re, s_im_alt, w1);
        }
        i += 4;
    }
    if i + 2 <= len {
        // SAFETY: `i + 2 <= len`, and all three slices have `len` elements.
        unsafe {
            let t0 = orient_spread::<CONJ>(load_taps2(t_ptr.add(i)), mask);
            let w0 = cmul_fma(t0, load_c64x2(f_ptr.add(i)));
            accum_ramped_single(c_ptr.add(i), s_re, s_im_alt, w0);
        }
        i += 2;
    }
    if i < len {
        cells[i] += start * (oriented_const::<CONJ>(taps[i]) * factors[i]);
    }
}

#[target_feature(enable = "avx2,fma")]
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
            spread_pair_segment_ramped_false::<CONJ>(row0, row1, taps, value0, scale1);
            continue;
        }
        let mut start = value0 * row_phasor;
        for ((c0, c1), seg_taps) in row0
            .chunks_mut(RAMP_SEGMENT)
            .zip(row1.chunks_mut(RAMP_SEGMENT))
            .zip(taps.chunks(RAMP_SEGMENT))
        {
            spread_pair_segment_ramped_true::<CONJ>(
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

#[target_feature(enable = "avx2,fma")]
fn spread_pair_segment_ramped_false<const CONJ: bool>(
    row0: &mut [Complex64],
    row1: &mut [Complex64],
    taps: &[Complex32],
    value0: Complex64,
    scale1: f64,
) {
    let len = row0.len();
    assert!(row1.len() == len && taps.len() == len);
    let mask = conj_mask();
    let v_re = _mm256_set1_pd(value0.re);
    let v_im = _mm256_set1_pd(value0.im);
    let s1_v = _mm256_set1_pd(scale1);
    let g0_ptr = row0.as_mut_ptr();
    let g1_ptr = row1.as_mut_ptr();
    let t_ptr = taps.as_ptr();
    let mut i = 0;
    while i + 4 <= len {
        // SAFETY: `i + 4 <= len`, and all three slices have `len` elements.
        unsafe {
            let t0 = orient_spread::<CONJ>(load_taps2(t_ptr.add(i)), mask);
            let t1 = orient_spread::<CONJ>(load_taps2(t_ptr.add(i + 2)), mask);
            let a0 = cmul_nofma_splat(v_re, v_im, t0);
            let a1 = cmul_nofma_splat(v_re, v_im, t1);
            store_c64x2(g0_ptr.add(i), _mm256_add_pd(load_c64x2(g0_ptr.add(i)), a0));
            store_c64x2(
                g0_ptr.add(i + 2),
                _mm256_add_pd(load_c64x2(g0_ptr.add(i + 2)), a1),
            );
            store_c64x2(
                g1_ptr.add(i),
                _mm256_add_pd(load_c64x2(g1_ptr.add(i)), _mm256_mul_pd(a0, s1_v)),
            );
            store_c64x2(
                g1_ptr.add(i + 2),
                _mm256_add_pd(load_c64x2(g1_ptr.add(i + 2)), _mm256_mul_pd(a1, s1_v)),
            );
        }
        i += 4;
    }
    if i + 2 <= len {
        // SAFETY: `i + 2 <= len`, and all three slices have `len` elements.
        unsafe {
            let t0 = orient_spread::<CONJ>(load_taps2(t_ptr.add(i)), mask);
            let a0 = cmul_nofma_splat(v_re, v_im, t0);
            store_c64x2(g0_ptr.add(i), _mm256_add_pd(load_c64x2(g0_ptr.add(i)), a0));
            store_c64x2(
                g1_ptr.add(i),
                _mm256_add_pd(load_c64x2(g1_ptr.add(i)), _mm256_mul_pd(a0, s1_v)),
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

#[target_feature(enable = "avx2,fma")]
fn spread_pair_segment_ramped_true<const CONJ: bool>(
    row0: &mut [Complex64],
    row1: &mut [Complex64],
    taps: &[Complex32],
    factors: &[Complex64],
    start: Complex64,
    scale1: f64,
) {
    let len = row0.len();
    assert!(row1.len() == len && taps.len() == len && factors.len() == len);
    let mask = conj_mask();
    let s_re = _mm256_set1_pd(start.re);
    let s_im = _mm256_set1_pd(start.im);
    let s1_v = _mm256_set1_pd(scale1);
    let g0_ptr = row0.as_mut_ptr();
    let g1_ptr = row1.as_mut_ptr();
    let t_ptr = taps.as_ptr();
    let f_ptr = factors.as_ptr();
    let mut i = 0;
    while i + 4 <= len {
        // SAFETY: `i + 4 <= len`, and all four slices have `len` elements.
        unsafe {
            let t0 = orient_spread::<CONJ>(load_taps2(t_ptr.add(i)), mask);
            let t1 = orient_spread::<CONJ>(load_taps2(t_ptr.add(i + 2)), mask);
            let w0 = cmul_fma(t0, load_c64x2(f_ptr.add(i)));
            let w1 = cmul_fma(t1, load_c64x2(f_ptr.add(i + 2)));
            let a0 = _mm256_fmaddsub_pd(
                s_re,
                w0,
                _mm256_mul_pd(s_im, _mm256_permute_pd::<0b0101>(w0)),
            );
            let a1 = _mm256_fmaddsub_pd(
                s_re,
                w1,
                _mm256_mul_pd(s_im, _mm256_permute_pd::<0b0101>(w1)),
            );
            store_c64x2(g0_ptr.add(i), _mm256_add_pd(load_c64x2(g0_ptr.add(i)), a0));
            store_c64x2(
                g0_ptr.add(i + 2),
                _mm256_add_pd(load_c64x2(g0_ptr.add(i + 2)), a1),
            );
            store_c64x2(
                g1_ptr.add(i),
                _mm256_fmadd_pd(a0, s1_v, load_c64x2(g1_ptr.add(i))),
            );
            store_c64x2(
                g1_ptr.add(i + 2),
                _mm256_fmadd_pd(a1, s1_v, load_c64x2(g1_ptr.add(i + 2))),
            );
        }
        i += 4;
    }
    if i + 2 <= len {
        // SAFETY: `i + 2 <= len`, and all four slices have `len` elements.
        unsafe {
            let t0 = orient_spread::<CONJ>(load_taps2(t_ptr.add(i)), mask);
            let w0 = cmul_fma(t0, load_c64x2(f_ptr.add(i)));
            let a0 = _mm256_fmaddsub_pd(
                s_re,
                w0,
                _mm256_mul_pd(s_im, _mm256_permute_pd::<0b0101>(w0)),
            );
            store_c64x2(g0_ptr.add(i), _mm256_add_pd(load_c64x2(g0_ptr.add(i)), a0));
            store_c64x2(
                g1_ptr.add(i),
                _mm256_fmadd_pd(a0, s1_v, load_c64x2(g1_ptr.add(i))),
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

#[target_feature(enable = "avx2,fma")]
pub(super) fn gather_f64<const RAMPED: bool, const CONJ: bool>(
    grid: &[Complex64],
    block: &DenseBlock<'_>,
    ramp: PreparedRamp<'_>,
) -> Complex64 {
    let ([x0, y0], [sx, sy]) = (block.origin, block.support);
    if !RAMPED {
        let mut acc_a = _mm256_setzero_pd();
        let mut acc_b = _mm256_setzero_pd();
        let mut tail = Complex64::default();
        for iy in 0..sy {
            let base = (y0 + iy) * block.nx + x0;
            gather_row_ramped_false::<CONJ>(
                &grid[base..base + sx],
                &block.taps[iy * sx..iy * sx + sx],
                (&mut acc_a, &mut acc_b),
                &mut tail,
            );
        }
        return hsum_acc(acc_a, acc_b) + tail;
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
            let seg_sum = gather_segment_ramped_true::<CONJ>(
                cells,
                seg_taps,
                &ramp.conj_factors[..cells.len()],
            );
            sum += start_conj * seg_sum;
            start_conj *= segment_conj;
        }
        row_conj *= step_y_conj;
    }
    sum
}

#[target_feature(enable = "avx2,fma")]
fn gather_row_ramped_false<const CONJ: bool>(
    row: &[Complex64],
    taps: &[Complex32],
    (acc_a, acc_b): (&mut __m256d, &mut __m256d),
    tail: &mut Complex64,
) {
    let len = row.len();
    assert_eq!(taps.len(), len);
    let mask = conj_mask();
    let mut a0 = *acc_a;
    let mut b0 = *acc_b;
    let mut a1 = _mm256_setzero_pd();
    let mut b1 = _mm256_setzero_pd();
    let r_ptr = row.as_ptr();
    let t_ptr = taps.as_ptr();
    let mut i = 0;
    while i + 4 <= len {
        // SAFETY: `i + 4 <= len`, and both slices have `len` elements.
        unsafe {
            let w0 = orient_gather::<CONJ>(load_taps2(t_ptr.add(i)), mask);
            let w1 = orient_gather::<CONJ>(load_taps2(t_ptr.add(i + 2)), mask);
            let c0 = load_c64x2(r_ptr.add(i));
            let c1 = load_c64x2(r_ptr.add(i + 2));
            a0 = _mm256_fmadd_pd(_mm256_movedup_pd(w0), c0, a0);
            b0 = _mm256_fmadd_pd(
                _mm256_unpackhi_pd(w0, w0),
                _mm256_permute_pd::<0b0101>(c0),
                b0,
            );
            a1 = _mm256_fmadd_pd(_mm256_movedup_pd(w1), c1, a1);
            b1 = _mm256_fmadd_pd(
                _mm256_unpackhi_pd(w1, w1),
                _mm256_permute_pd::<0b0101>(c1),
                b1,
            );
        }
        i += 4;
    }
    *acc_a = _mm256_add_pd(a0, a1);
    *acc_b = _mm256_add_pd(b0, b1);
    if i + 2 <= len {
        // SAFETY: `i + 2 <= len`, and both slices have `len` elements.
        unsafe {
            let w0 = orient_gather::<CONJ>(load_taps2(t_ptr.add(i)), mask);
            let c0 = load_c64x2(r_ptr.add(i));
            *acc_a = _mm256_fmadd_pd(_mm256_movedup_pd(w0), c0, *acc_a);
            *acc_b = _mm256_fmadd_pd(
                _mm256_unpackhi_pd(w0, w0),
                _mm256_permute_pd::<0b0101>(c0),
                *acc_b,
            );
        }
        i += 2;
    }
    if i < len {
        *tail += oriented_conj_const::<CONJ>(taps[i]) * row[i];
    }
}

#[target_feature(enable = "avx2,fma")]
fn gather_segment_ramped_true<const CONJ: bool>(
    cells: &[Complex64],
    taps: &[Complex32],
    conj_factors: &[Complex64],
) -> Complex64 {
    let len = cells.len();
    assert!(taps.len() == len && conj_factors.len() == len);
    let mask = conj_mask();
    let mut a0 = _mm256_setzero_pd();
    let mut b0 = _mm256_setzero_pd();
    let mut a1 = _mm256_setzero_pd();
    let mut b1 = _mm256_setzero_pd();
    let c_ptr = cells.as_ptr();
    let t_ptr = taps.as_ptr();
    let f_ptr = conj_factors.as_ptr();
    let mut i = 0;
    while i + 4 <= len {
        // SAFETY: `i + 4 <= len`, and all three slices have `len` elements.
        unsafe {
            let t0 = orient_gather::<CONJ>(load_taps2(t_ptr.add(i)), mask);
            let t1 = orient_gather::<CONJ>(load_taps2(t_ptr.add(i + 2)), mask);
            let w0 = cmul_fma(t0, load_c64x2(f_ptr.add(i)));
            let w1 = cmul_fma(t1, load_c64x2(f_ptr.add(i + 2)));
            let g0 = load_c64x2(c_ptr.add(i));
            let g1 = load_c64x2(c_ptr.add(i + 2));
            a0 = _mm256_fmadd_pd(_mm256_movedup_pd(w0), g0, a0);
            b0 = _mm256_fmadd_pd(
                _mm256_unpackhi_pd(w0, w0),
                _mm256_permute_pd::<0b0101>(g0),
                b0,
            );
            a1 = _mm256_fmadd_pd(_mm256_movedup_pd(w1), g1, a1);
            b1 = _mm256_fmadd_pd(
                _mm256_unpackhi_pd(w1, w1),
                _mm256_permute_pd::<0b0101>(g1),
                b1,
            );
        }
        i += 4;
    }
    let mut acc_a = _mm256_add_pd(a0, a1);
    let mut acc_b = _mm256_add_pd(b0, b1);
    if i + 2 <= len {
        // SAFETY: `i + 2 <= len`, and all three slices have `len` elements.
        unsafe {
            let t0 = orient_gather::<CONJ>(load_taps2(t_ptr.add(i)), mask);
            let w0 = cmul_fma(t0, load_c64x2(f_ptr.add(i)));
            let g0 = load_c64x2(c_ptr.add(i));
            acc_a = _mm256_fmadd_pd(_mm256_movedup_pd(w0), g0, acc_a);
            acc_b = _mm256_fmadd_pd(
                _mm256_unpackhi_pd(w0, w0),
                _mm256_permute_pd::<0b0101>(g0),
                acc_b,
            );
        }
        i += 2;
    }
    let mut total = hsum_acc(acc_a, acc_b);
    if i < len {
        total += (oriented_conj_const::<CONJ>(taps[i]) * conj_factors[i]) * cells[i];
    }
    total
}

#[target_feature(enable = "avx2,fma")]
pub(super) fn gather_pair_f64<const RAMPED: bool, const CONJ: bool>(
    grid0: &[Complex64],
    grid1: &[Complex64],
    block: &DenseBlock<'_>,
    ramp: PreparedRamp<'_>,
    powers: [f64; 2],
) -> Complex64 {
    let ([x0, y0], [sx, sy]) = (block.origin, block.support);
    if !RAMPED {
        let mut acc_a = _mm256_setzero_pd();
        let mut acc_b = _mm256_setzero_pd();
        let mut tail = Complex64::default();
        for iy in 0..sy {
            let base = (y0 + iy) * block.nx + x0;
            gather_pair_row_ramped_false::<CONJ>(
                &grid0[base..base + sx],
                &grid1[base..base + sx],
                &block.taps[iy * sx..iy * sx + sx],
                powers,
                (&mut acc_a, &mut acc_b),
                &mut tail,
            );
        }
        return hsum_acc(acc_a, acc_b) + tail;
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
            let seg_sum = gather_pair_segment_ramped_true::<CONJ>(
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

#[target_feature(enable = "avx2,fma")]
fn gather_pair_row_ramped_false<const CONJ: bool>(
    row0: &[Complex64],
    row1: &[Complex64],
    taps: &[Complex32],
    [p0, p1]: [f64; 2],
    (acc_a, acc_b): (&mut __m256d, &mut __m256d),
    tail: &mut Complex64,
) {
    let len = row0.len();
    assert!(row1.len() == len && taps.len() == len);
    let mask = conj_mask();
    let p0_v = _mm256_set1_pd(p0);
    let p1_v = _mm256_set1_pd(p1);
    let mut a0 = *acc_a;
    let mut b0 = *acc_b;
    let mut a1 = _mm256_setzero_pd();
    let mut b1 = _mm256_setzero_pd();
    let g0_ptr = row0.as_ptr();
    let g1_ptr = row1.as_ptr();
    let t_ptr = taps.as_ptr();
    let mut i = 0;
    while i + 4 <= len {
        // SAFETY: `i + 4 <= len`, and all three slices have `len` elements.
        unsafe {
            let w0 = orient_gather::<CONJ>(load_taps2(t_ptr.add(i)), mask);
            let w1 = orient_gather::<CONJ>(load_taps2(t_ptr.add(i + 2)), mask);
            let c0 = _mm256_fmadd_pd(
                load_c64x2(g1_ptr.add(i)),
                p1_v,
                _mm256_mul_pd(load_c64x2(g0_ptr.add(i)), p0_v),
            );
            let c1 = _mm256_fmadd_pd(
                load_c64x2(g1_ptr.add(i + 2)),
                p1_v,
                _mm256_mul_pd(load_c64x2(g0_ptr.add(i + 2)), p0_v),
            );
            a0 = _mm256_fmadd_pd(_mm256_movedup_pd(w0), c0, a0);
            b0 = _mm256_fmadd_pd(
                _mm256_unpackhi_pd(w0, w0),
                _mm256_permute_pd::<0b0101>(c0),
                b0,
            );
            a1 = _mm256_fmadd_pd(_mm256_movedup_pd(w1), c1, a1);
            b1 = _mm256_fmadd_pd(
                _mm256_unpackhi_pd(w1, w1),
                _mm256_permute_pd::<0b0101>(c1),
                b1,
            );
        }
        i += 4;
    }
    *acc_a = _mm256_add_pd(a0, a1);
    *acc_b = _mm256_add_pd(b0, b1);
    if i + 2 <= len {
        // SAFETY: `i + 2 <= len`, and all three slices have `len` elements.
        unsafe {
            let w0 = orient_gather::<CONJ>(load_taps2(t_ptr.add(i)), mask);
            let c0 = _mm256_fmadd_pd(
                load_c64x2(g1_ptr.add(i)),
                p1_v,
                _mm256_mul_pd(load_c64x2(g0_ptr.add(i)), p0_v),
            );
            *acc_a = _mm256_fmadd_pd(_mm256_movedup_pd(w0), c0, *acc_a);
            *acc_b = _mm256_fmadd_pd(
                _mm256_unpackhi_pd(w0, w0),
                _mm256_permute_pd::<0b0101>(c0),
                *acc_b,
            );
        }
        i += 2;
    }
    if i < len {
        let cell = row0[i] * p0 + row1[i] * p1;
        *tail += oriented_conj_const::<CONJ>(taps[i]) * cell;
    }
}

#[target_feature(enable = "avx2,fma")]
fn gather_pair_segment_ramped_true<const CONJ: bool>(
    row0: &[Complex64],
    row1: &[Complex64],
    taps: &[Complex32],
    conj_factors: &[Complex64],
    [p0, p1]: [f64; 2],
) -> Complex64 {
    let len = row0.len();
    assert!(row1.len() == len && taps.len() == len && conj_factors.len() == len);
    let mask = conj_mask();
    let p0_v = _mm256_set1_pd(p0);
    let p1_v = _mm256_set1_pd(p1);
    let mut a0 = _mm256_setzero_pd();
    let mut b0 = _mm256_setzero_pd();
    let mut a1 = _mm256_setzero_pd();
    let mut b1 = _mm256_setzero_pd();
    let g0_ptr = row0.as_ptr();
    let g1_ptr = row1.as_ptr();
    let t_ptr = taps.as_ptr();
    let f_ptr = conj_factors.as_ptr();
    let mut i = 0;
    while i + 4 <= len {
        // SAFETY: `i + 4 <= len`, and all four slices have `len` elements.
        unsafe {
            let t0 = orient_gather::<CONJ>(load_taps2(t_ptr.add(i)), mask);
            let t1 = orient_gather::<CONJ>(load_taps2(t_ptr.add(i + 2)), mask);
            let w0 = cmul_fma(t0, load_c64x2(f_ptr.add(i)));
            let w1 = cmul_fma(t1, load_c64x2(f_ptr.add(i + 2)));
            let c0 = _mm256_fmadd_pd(
                load_c64x2(g1_ptr.add(i)),
                p1_v,
                _mm256_mul_pd(load_c64x2(g0_ptr.add(i)), p0_v),
            );
            let c1 = _mm256_fmadd_pd(
                load_c64x2(g1_ptr.add(i + 2)),
                p1_v,
                _mm256_mul_pd(load_c64x2(g0_ptr.add(i + 2)), p0_v),
            );
            a0 = _mm256_fmadd_pd(_mm256_movedup_pd(w0), c0, a0);
            b0 = _mm256_fmadd_pd(
                _mm256_unpackhi_pd(w0, w0),
                _mm256_permute_pd::<0b0101>(c0),
                b0,
            );
            a1 = _mm256_fmadd_pd(_mm256_movedup_pd(w1), c1, a1);
            b1 = _mm256_fmadd_pd(
                _mm256_unpackhi_pd(w1, w1),
                _mm256_permute_pd::<0b0101>(c1),
                b1,
            );
        }
        i += 4;
    }
    let mut acc_a = _mm256_add_pd(a0, a1);
    let mut acc_b = _mm256_add_pd(b0, b1);
    if i + 2 <= len {
        // SAFETY: `i + 2 <= len`, and all four slices have `len` elements.
        unsafe {
            let t0 = orient_gather::<CONJ>(load_taps2(t_ptr.add(i)), mask);
            let w0 = cmul_fma(t0, load_c64x2(f_ptr.add(i)));
            let c0 = _mm256_fmadd_pd(
                load_c64x2(g1_ptr.add(i)),
                p1_v,
                _mm256_mul_pd(load_c64x2(g0_ptr.add(i)), p0_v),
            );
            acc_a = _mm256_fmadd_pd(_mm256_movedup_pd(w0), c0, acc_a);
            acc_b = _mm256_fmadd_pd(
                _mm256_unpackhi_pd(w0, w0),
                _mm256_permute_pd::<0b0101>(c0),
                acc_b,
            );
        }
        i += 2;
    }
    let mut total = hsum_acc(acc_a, acc_b);
    if i < len {
        let cell = row0[i] * p0 + row1[i] * p1;
        total += (oriented_conj_const::<CONJ>(taps[i]) * conj_factors[i]) * cell;
    }
    total
}

#[target_feature(enable = "avx2,fma")]
#[inline]
fn cmul_fma_splat(a_re: __m256d, a_im: __m256d, b: __m256d) -> __m256d {
    let b_swap = _mm256_permute_pd::<0b0101>(b);
    _mm256_fmaddsub_pd(a_re, b, _mm256_mul_pd(a_im, b_swap))
}

#[target_feature(enable = "avx2,fma")]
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
            spread_triple_segment_ramped_false::<CONJ>(row0, row1, row2, taps, value0, scales);
            continue;
        }
        let mut start = value0 * row_phasor;
        for (((c0, c1), c2), seg_taps) in row0
            .chunks_mut(RAMP_SEGMENT)
            .zip(row1.chunks_mut(RAMP_SEGMENT))
            .zip(row2.chunks_mut(RAMP_SEGMENT))
            .zip(taps.chunks(RAMP_SEGMENT))
        {
            spread_triple_segment_ramped_true::<CONJ>(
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

#[target_feature(enable = "avx2,fma")]
fn spread_triple_segment_ramped_false<const CONJ: bool>(
    row0: &mut [Complex64],
    row1: &mut [Complex64],
    row2: &mut [Complex64],
    taps: &[Complex32],
    value0: Complex64,
    [scale1, scale2]: [f64; 2],
) {
    let len = row0.len();
    assert!(row1.len() == len && row2.len() == len && taps.len() == len);
    let mask = conj_mask();
    let v_re = _mm256_set1_pd(value0.re);
    let v_im = _mm256_set1_pd(value0.im);
    let s1_v = _mm256_set1_pd(scale1);
    let s2_v = _mm256_set1_pd(scale2);
    let (g0, g1, g2) = (row0.as_mut_ptr(), row1.as_mut_ptr(), row2.as_mut_ptr());
    let t_ptr = taps.as_ptr();
    let mut i = 0;
    while i + 2 <= len {
        // SAFETY: `i + 2 <= len`, and all four slices have `len` elements.
        unsafe {
            let t0 = orient_spread::<CONJ>(load_taps2(t_ptr.add(i)), mask);
            let a0 = cmul_nofma_splat(v_re, v_im, t0);
            store_c64x2(g0.add(i), _mm256_add_pd(load_c64x2(g0.add(i)), a0));
            store_c64x2(
                g1.add(i),
                _mm256_add_pd(load_c64x2(g1.add(i)), _mm256_mul_pd(a0, s1_v)),
            );
            store_c64x2(
                g2.add(i),
                _mm256_add_pd(load_c64x2(g2.add(i)), _mm256_mul_pd(a0, s2_v)),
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

#[target_feature(enable = "avx2,fma")]
fn spread_triple_segment_ramped_true<const CONJ: bool>(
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
    let mask = conj_mask();
    let s_re = _mm256_set1_pd(start.re);
    let s_im = _mm256_set1_pd(start.im);
    let s1_v = _mm256_set1_pd(scale1);
    let s2_v = _mm256_set1_pd(scale2);
    let (g0, g1, g2) = (row0.as_mut_ptr(), row1.as_mut_ptr(), row2.as_mut_ptr());
    let (t_ptr, f_ptr) = (taps.as_ptr(), factors.as_ptr());
    let mut i = 0;
    while i + 2 <= len {
        // SAFETY: `i + 2 <= len`, and all five slices have `len` elements.
        unsafe {
            let t0 = orient_spread::<CONJ>(load_taps2(t_ptr.add(i)), mask);
            let w0 = cmul_fma(t0, load_c64x2(f_ptr.add(i)));
            let a0 = cmul_fma_splat(s_re, s_im, w0);
            store_c64x2(g0.add(i), _mm256_add_pd(load_c64x2(g0.add(i)), a0));
            store_c64x2(g1.add(i), _mm256_fmadd_pd(a0, s1_v, load_c64x2(g1.add(i))));
            store_c64x2(g2.add(i), _mm256_fmadd_pd(a0, s2_v, load_c64x2(g2.add(i))));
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
/// loading each pair of `Complex32` taps once via `_mm_loadu_ps` + `_mm256_cvtps_pd`.
#[target_feature(enable = "avx2,fma")]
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

#[target_feature(enable = "avx2,fma")]
#[inline]
#[allow(clippy::too_many_arguments)]
unsafe fn spread_group_fixed<const N: usize, const RAMPED: bool>(
    ptrs: &[*mut Complex64; N],
    i: usize,
    re: __m256d,
    im: __m256d,
    im_alt: __m256d,
    w0: __m256d,
    scales: &[__m256d; N],
) {
    // SAFETY: caller guarantees `ptrs[t].add(i)` has at least 2 readable/writable `Complex64` items.
    unsafe {
        if N == 1 {
            if RAMPED {
                accum_ramped_single(ptrs[0].add(i), re, im_alt, w0);
            } else {
                let a = cmul_nofma_splat(re, im, w0);
                store_c64x2(ptrs[0].add(i), _mm256_add_pd(load_c64x2(ptrs[0].add(i)), a));
            }
        } else if RAMPED {
            let a = cmul_fma_splat(re, im, w0);
            store_c64x2(ptrs[0].add(i), _mm256_add_pd(load_c64x2(ptrs[0].add(i)), a));
            for t in 1..N {
                store_c64x2(
                    ptrs[t].add(i),
                    _mm256_fmadd_pd(a, scales[t], load_c64x2(ptrs[t].add(i))),
                );
            }
        } else {
            let a = cmul_nofma_splat(re, im, w0);
            store_c64x2(ptrs[0].add(i), _mm256_add_pd(load_c64x2(ptrs[0].add(i)), a));
            for t in 1..N {
                store_c64x2(
                    ptrs[t].add(i),
                    _mm256_add_pd(load_c64x2(ptrs[t].add(i)), _mm256_mul_pd(a, scales[t])),
                );
            }
        }
    }
}

#[target_feature(enable = "avx2,fma")]
#[inline]
#[allow(clippy::too_many_arguments)]
unsafe fn spread_group_dynamic<const RAMPED: bool>(
    grids: &mut [&mut [Complex64]],
    powers: &[f64],
    col: usize,
    re: __m256d,
    im: __m256d,
    im_alt: __m256d,
    w0: __m256d,
) {
    // SAFETY: caller guarantees `col + 2 <= grid.len()` for every slice in `grids`.
    unsafe {
        if grids.len() == 1 && powers[0] == 1.0 {
            let ptr = grids[0][col..col + 2].as_mut_ptr();
            if RAMPED {
                accum_ramped_single(ptr, re, im_alt, w0);
            } else {
                let a = cmul_nofma_splat(re, im, w0);
                store_c64x2(ptr, _mm256_add_pd(load_c64x2(ptr), a));
            }
        } else if RAMPED {
            let a = cmul_fma_splat(re, im, w0);
            for (t, (grid, &pow)) in grids.iter_mut().zip(powers).enumerate() {
                let ptr = grid[col..col + 2].as_mut_ptr();
                if t == 0 && pow == 1.0 {
                    store_c64x2(ptr, _mm256_add_pd(load_c64x2(ptr), a));
                } else {
                    store_c64x2(
                        ptr,
                        _mm256_fmadd_pd(a, _mm256_set1_pd(pow), load_c64x2(ptr)),
                    );
                }
            }
        } else {
            let a = cmul_nofma_splat(re, im, w0);
            for (t, (grid, &pow)) in grids.iter_mut().zip(powers).enumerate() {
                let ptr = grid[col..col + 2].as_mut_ptr();
                if t == 0 && pow == 1.0 {
                    store_c64x2(ptr, _mm256_add_pd(load_c64x2(ptr), a));
                } else {
                    store_c64x2(
                        ptr,
                        _mm256_add_pd(load_c64x2(ptr), _mm256_mul_pd(a, _mm256_set1_pd(pow))),
                    );
                }
            }
        }
    }
}

#[target_feature(enable = "avx2,fma")]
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
    let mask = conj_mask();
    let mut d_scales = [_mm256_setzero_pd(); ND];
    for t in 0..ND {
        d_scales[t] = _mm256_set1_pd(data_powers[t]);
    }
    let mut p_scales = [_mm256_setzero_pd(); NP];
    for t in 0..NP {
        p_scales[t] = _mm256_set1_pd(psf_powers[t]);
    }
    let mut row_phasor = ramp.row_start;
    let psf_base = Complex64::new(psf_value_re, 0.0);
    for iy in 0..sy {
        let base = (y0 + iy) * block.nx + x0;
        let taps = &block.taps[iy * sx..iy * sx + sx];
        let mut d_ptrs: [*mut Complex64; ND] =
            std::array::from_fn(|t| data_grids[t][base..base + sx].as_mut_ptr());
        let mut p_ptrs: [*mut Complex64; NP] =
            std::array::from_fn(|t| psf_grids[t][base..base + sx].as_mut_ptr());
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
            let (t_ptr, f_ptr) = (seg_taps.as_ptr(), ramp.factors.as_ptr());
            let (d_re, d_im) = (_mm256_set1_pd(d_start.re), _mm256_set1_pd(d_start.im));
            let d_im_alt = _mm256_set_pd(d_start.im, -d_start.im, d_start.im, -d_start.im);
            let (p_re, p_im) = (_mm256_set1_pd(p_start.re), _mm256_set1_pd(p_start.im));
            let p_im_alt = _mm256_set_pd(p_start.im, -p_start.im, p_start.im, -p_start.im);
            let mut i = 0;
            while i + 2 <= seg_len {
                // SAFETY: `offset + i + 2 <= sx` and every row slice has length `sx`.
                unsafe {
                    let t0 = orient_spread::<CONJ>(load_taps2(t_ptr.add(i)), mask);
                    let w0 = if RAMPED {
                        cmul_fma(t0, load_c64x2(f_ptr.add(i)))
                    } else {
                        t0
                    };
                    spread_group_fixed::<ND, RAMPED>(
                        &d_ptrs, i, d_re, d_im, d_im_alt, w0, &d_scales,
                    );
                    spread_group_fixed::<NP, RAMPED>(
                        &p_ptrs, i, p_re, p_im, p_im_alt, w0, &p_scales,
                    );
                }
                i += 2;
            }
            if i < seg_len {
                let w = if RAMPED {
                    oriented_const::<CONJ>(seg_taps[i]) * ramp.factors[i]
                } else {
                    oriented_const::<CONJ>(seg_taps[i])
                };
                let (d0, p0) = (d_start * w, p_start * w);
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

#[target_feature(enable = "avx2,fma")]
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
    let mask = conj_mask();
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
            let (t_ptr, f_ptr) = (seg_taps.as_ptr(), ramp.factors.as_ptr());
            let (d_re, d_im) = (_mm256_set1_pd(d_start.re), _mm256_set1_pd(d_start.im));
            let d_im_alt = _mm256_set_pd(d_start.im, -d_start.im, d_start.im, -d_start.im);
            let (p_re, p_im) = (_mm256_set1_pd(p_start.re), _mm256_set1_pd(p_start.im));
            let p_im_alt = _mm256_set_pd(p_start.im, -p_start.im, p_start.im, -p_start.im);
            let mut i = 0;
            while i + 2 <= seg_len {
                let col = base + offset + i;
                // SAFETY: `i + 2 <= seg_len` and `col + 2 <= grid.len()` validated by slice indexing.
                unsafe {
                    let t0 = orient_spread::<CONJ>(load_taps2(t_ptr.add(i)), mask);
                    let w0 = if RAMPED {
                        cmul_fma(t0, load_c64x2(f_ptr.add(i)))
                    } else {
                        t0
                    };
                    spread_group_dynamic::<RAMPED>(
                        data_grids,
                        data_powers,
                        col,
                        d_re,
                        d_im,
                        d_im_alt,
                        w0,
                    );
                    spread_group_dynamic::<RAMPED>(
                        psf_grids, psf_powers, col, p_re, p_im, p_im_alt, w0,
                    );
                }
                i += 2;
            }
            if i < seg_len {
                let w = if RAMPED {
                    oriented_const::<CONJ>(seg_taps[i]) * ramp.factors[i]
                } else {
                    oriented_const::<CONJ>(seg_taps[i])
                };
                let (d0, p0) = (d_start * w, p_start * w);
                let col = base + offset + i;
                for (t, (grid, &pow)) in data_grids.iter_mut().zip(data_powers).enumerate() {
                    grid[col] += if t == 0 && pow == 1.0 { d0 } else { d0 * pow };
                }
                for (t, (grid, &pow)) in psf_grids.iter_mut().zip(psf_powers).enumerate() {
                    grid[col] += if t == 0 && pow == 1.0 { p0 } else { p0 * pow };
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
