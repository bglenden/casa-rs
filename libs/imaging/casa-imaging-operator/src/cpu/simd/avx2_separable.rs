// SPDX-License-Identifier: LGPL-3.0-or-later
//! x86_64 AVX2+FMA `f64` 7×7 separable spread and gather kernels.

use std::arch::x86_64::*;

use num_complex::Complex64;

struct Taps7 {
    pairs: [__m256d; 3],
    tail_v: __m128d,
    tail_s: f64,
}

#[target_feature(enable = "avx2,fma")]
#[inline]
unsafe fn load_c64x2(ptr: *const Complex64) -> __m256d {
    // SAFETY: caller guarantees at least two readable `Complex64` elements at `ptr`.
    unsafe { _mm256_loadu_pd(ptr.cast::<f64>()) }
}

#[target_feature(enable = "avx2,fma")]
#[inline]
unsafe fn store_c64x2(ptr: *mut Complex64, v: __m256d) {
    // SAFETY: caller guarantees at least two writable `Complex64` elements at `ptr`.
    unsafe { _mm256_storeu_pd(ptr.cast::<f64>(), v) }
}

#[target_feature(enable = "avx2,fma")]
#[inline]
unsafe fn load_c64x1(ptr: *const Complex64) -> __m128d {
    // SAFETY: caller guarantees a readable `Complex64` element at `ptr`.
    unsafe { _mm_loadu_pd(ptr.cast::<f64>()) }
}

#[target_feature(enable = "avx2,fma")]
#[inline]
unsafe fn store_c64x1(ptr: *mut Complex64, v: __m128d) {
    // SAFETY: caller guarantees a writable `Complex64` element at `ptr`.
    unsafe { _mm_storeu_pd(ptr.cast::<f64>(), v) }
}

#[target_feature(enable = "avx2,fma")]
#[inline]
fn load_taps_x7(rx: &[f32]) -> Taps7 {
    debug_assert_eq!(rx.len(), 7);
    // SAFETY: `rx.len() == 7`, so `0..4` (`16` bytes) and `4..6` (`8` bytes) are readable.
    let (lo4, hi2) = unsafe {
        let lo4 = _mm256_cvtps_pd(_mm_loadu_ps(rx.as_ptr()));
        let hi2 = _mm_cvtps_pd(_mm_castsi128_ps(_mm_loadu_si64(
            rx.as_ptr().add(4).cast::<u8>(),
        )));
        (lo4, hi2)
    };
    let t01 = _mm256_permute4x64_pd::<0b01_01_00_00>(lo4);
    let t23 = _mm256_permute4x64_pd::<0b11_11_10_10>(lo4);
    let r4 = _mm_unpacklo_pd(hi2, hi2);
    let r5 = _mm_unpackhi_pd(hi2, hi2);
    let t45 = _mm256_insertf128_pd::<1>(_mm256_castpd128_pd256(r4), r5);
    let tail_s = f64::from(rx[6]);
    Taps7 {
        pairs: [t01, t23, t45],
        tail_v: _mm_set1_pd(tail_s),
        tail_s,
    }
}

#[target_feature(enable = "avx2,fma")]
#[inline]
fn load_ry_7(ry: &[f32]) -> [f64; 7] {
    debug_assert_eq!(ry.len(), 7);
    [
        f64::from(ry[0]),
        f64::from(ry[1]),
        f64::from(ry[2]),
        f64::from(ry[3]),
        f64::from(ry[4]),
        f64::from(ry[5]),
        f64::from(ry[6]),
    ]
}

#[target_feature(enable = "avx2,fma")]
#[inline]
unsafe fn spread_row_7(row: *mut Complex64, scaled2: __m256d, scaled1: __m128d, tx: &Taps7) {
    // SAFETY: caller guarantees `row..row.add(7)` is writable and in-bounds.
    unsafe {
        let c01 = load_c64x2(row);
        let c23 = load_c64x2(row.add(2));
        let c45 = load_c64x2(row.add(4));
        let c6 = load_c64x1(row.add(6));
        store_c64x2(row, _mm256_fmadd_pd(scaled2, tx.pairs[0], c01));
        store_c64x2(row.add(2), _mm256_fmadd_pd(scaled2, tx.pairs[1], c23));
        store_c64x2(row.add(4), _mm256_fmadd_pd(scaled2, tx.pairs[2], c45));
        store_c64x1(row.add(6), _mm_fmadd_pd(scaled1, tx.tail_v, c6));
    }
}

#[target_feature(enable = "avx2,fma")]
#[inline]
unsafe fn spread_row_7_real(row: *mut Complex64, scaled: f64, tx: &Taps7) {
    let s_re = _mm256_set_pd(0.0, scaled, 0.0, scaled);
    // SAFETY: caller guarantees `row..row.add(7)` is writable and in-bounds.
    unsafe {
        let c01 = load_c64x2(row);
        let c23 = load_c64x2(row.add(2));
        let c45 = load_c64x2(row.add(4));
        store_c64x2(row, _mm256_fmadd_pd(s_re, tx.pairs[0], c01));
        store_c64x2(row.add(2), _mm256_fmadd_pd(s_re, tx.pairs[1], c23));
        store_c64x2(row.add(4), _mm256_fmadd_pd(s_re, tx.pairs[2], c45));
        let tail = &mut (*row.add(6)).re;
        *tail = scaled.mul_add(tx.tail_s, *tail);
    }
}

#[target_feature(enable = "avx2,fma")]
#[inline]
unsafe fn spread_row_7_triple_real(
    row0: *mut Complex64,
    row1: *mut Complex64,
    row2: *mut Complex64,
    s: [f64; 3],
    tx: &Taps7,
) {
    let sv0 = _mm256_set_pd(0.0, s[0], 0.0, s[0]);
    let sv1 = _mm256_set_pd(0.0, s[1], 0.0, s[1]);
    let sv2 = _mm256_set_pd(0.0, s[2], 0.0, s[2]);
    // SAFETY: caller guarantees all three rows have 7 writable elements.
    unsafe {
        for (idx, off) in [0usize, 2, 4].into_iter().enumerate() {
            let t = tx.pairs[idx];
            let c0 = load_c64x2(row0.add(off));
            let c1 = load_c64x2(row1.add(off));
            let c2 = load_c64x2(row2.add(off));
            store_c64x2(row0.add(off), _mm256_fmadd_pd(sv0, t, c0));
            store_c64x2(row1.add(off), _mm256_fmadd_pd(sv1, t, c1));
            store_c64x2(row2.add(off), _mm256_fmadd_pd(sv2, t, c2));
        }
        let r0 = &mut (*row0.add(6)).re;
        let r1 = &mut (*row1.add(6)).re;
        let r2 = &mut (*row2.add(6)).re;
        *r0 = s[0].mul_add(tx.tail_s, *r0);
        *r1 = s[1].mul_add(tx.tail_s, *r1);
        *r2 = s[2].mul_add(tx.tail_s, *r2);
    }
}

#[target_feature(enable = "avx2,fma")]
#[inline]
fn spread_7_with_taps(
    grid: &mut [Complex64],
    nx: usize,
    x0: usize,
    y0: usize,
    ry: &[f64; 7],
    tx: &Taps7,
    value: Complex64,
) {
    let val2 = _mm256_set_pd(value.im, value.re, value.im, value.re);
    let val1 = _mm_set_pd(value.im, value.re);
    for (iy, &wy) in ry.iter().enumerate() {
        let base = (y0 + iy) * nx + x0;
        let row = &mut grid[base..base + 7];
        let s2 = _mm256_mul_pd(val2, _mm256_set1_pd(wy));
        let s1 = _mm_mul_pd(val1, _mm_set1_pd(wy));
        // SAFETY: `row` has exactly 7 writable elements.
        unsafe { spread_row_7(row.as_mut_ptr(), s2, s1, tx) };
    }
}

#[target_feature(enable = "avx2,fma")]
#[inline]
fn spread_7_real_with_taps(
    grid: &mut [Complex64],
    nx: usize,
    x0: usize,
    y0: usize,
    ry: &[f64; 7],
    tx: &Taps7,
    value_re: f64,
) {
    for (iy, &wy) in ry.iter().enumerate() {
        let base = (y0 + iy) * nx + x0;
        let row = &mut grid[base..base + 7];
        // SAFETY: `row` has exactly 7 writable elements.
        unsafe { spread_row_7_real(row.as_mut_ptr(), value_re * wy, tx) };
    }
}

#[target_feature(enable = "avx2,fma")]
#[inline]
#[allow(clippy::too_many_arguments)]
fn spread_7_pair_with_taps(
    grid0: &mut [Complex64],
    grid1: &mut [Complex64],
    nx: usize,
    x0: usize,
    y0: usize,
    ry: &[f64; 7],
    tx: &Taps7,
    value0: Complex64,
    scale1: f64,
) {
    let v0_2 = _mm256_set_pd(value0.im, value0.re, value0.im, value0.re);
    let v0_1 = _mm_set_pd(value0.im, value0.re);
    let (v1_re, v1_im) = (value0.re * scale1, value0.im * scale1);
    let v1_2 = _mm256_set_pd(v1_im, v1_re, v1_im, v1_re);
    let v1_1 = _mm_set_pd(v1_im, v1_re);
    for (iy, &wy) in ry.iter().enumerate() {
        let base = (y0 + iy) * nx + x0;
        let row0 = &mut grid0[base..base + 7];
        let row1 = &mut grid1[base..base + 7];
        let wy2 = _mm256_set1_pd(wy);
        let wy1 = _mm_set1_pd(wy);
        // SAFETY: both slices have exactly 7 writable elements.
        unsafe {
            spread_row_7(
                row0.as_mut_ptr(),
                _mm256_mul_pd(v0_2, wy2),
                _mm_mul_pd(v0_1, wy1),
                tx,
            );
            spread_row_7(
                row1.as_mut_ptr(),
                _mm256_mul_pd(v1_2, wy2),
                _mm_mul_pd(v1_1, wy1),
                tx,
            );
        }
    }
}

#[target_feature(enable = "avx2,fma")]
#[inline]
#[allow(clippy::too_many_arguments)]
fn spread_7_triple_real_with_taps(
    grid0: &mut [Complex64],
    grid1: &mut [Complex64],
    grid2: &mut [Complex64],
    nx: usize,
    x0: usize,
    y0: usize,
    ry: &[f64; 7],
    tx: &Taps7,
    value0_re: f64,
    scale1: f64,
    scale2: f64,
) {
    let v1 = value0_re * scale1;
    let v2 = value0_re * scale2;
    for (iy, &wy) in ry.iter().enumerate() {
        let base = (y0 + iy) * nx + x0;
        let s = [value0_re * wy, v1 * wy, v2 * wy];
        let row0 = &mut grid0[base..base + 7];
        let row1 = &mut grid1[base..base + 7];
        let row2 = &mut grid2[base..base + 7];
        // SAFETY: all three slices have exactly 7 writable elements.
        unsafe {
            spread_row_7_triple_real(
                row0.as_mut_ptr(),
                row1.as_mut_ptr(),
                row2.as_mut_ptr(),
                s,
                tx,
            );
        }
    }
}

/// Spread one uncompensated `f64` 7×7 separable placement with AVX2+FMA.
#[target_feature(enable = "avx2,fma")]
pub(super) fn spread_7_f64(
    grid: &mut [Complex64],
    nx: usize,
    x0: usize,
    y0: usize,
    rx: &[f32],
    ry: &[f32],
    value: Complex64,
) {
    assert!(rx.len() == 7 && ry.len() == 7);
    let tx = load_taps_x7(rx);
    let ry = load_ry_7(ry);
    spread_7_with_taps(grid, nx, x0, y0, &ry, &tx, value);
}

/// Spread one purely real `f64` 7×7 separable placement (single-term PSF) with AVX2+FMA.
#[target_feature(enable = "avx2,fma")]
pub(super) fn spread_7_real_f64(
    grid: &mut [Complex64],
    nx: usize,
    x0: usize,
    y0: usize,
    rx: &[f32],
    ry: &[f32],
    value_re: f64,
) {
    assert!(rx.len() == 7 && ry.len() == 7);
    let tx = load_taps_x7(rx);
    let ry = load_ry_7(ry);
    spread_7_real_with_taps(grid, nx, x0, y0, &ry, &tx, value_re);
}

/// Spread two uncompensated `f64` 7×7 separable Taylor-term planes in one pass.
#[target_feature(enable = "avx2,fma")]
#[allow(clippy::too_many_arguments)]
pub(super) fn spread_7_pair_f64(
    grid0: &mut [Complex64],
    grid1: &mut [Complex64],
    nx: usize,
    x0: usize,
    y0: usize,
    rx: &[f32],
    ry: &[f32],
    value0: Complex64,
    scale1: f64,
) {
    assert!(rx.len() == 7 && ry.len() == 7);
    let tx = load_taps_x7(rx);
    let ry = load_ry_7(ry);
    spread_7_pair_with_taps(grid0, grid1, nx, x0, y0, &ry, &tx, value0, scale1);
}

/// Spread three purely real `f64` 7×7 separable Taylor-term planes (MT-MFS PSF) with AVX2+FMA.
#[target_feature(enable = "avx2,fma")]
#[allow(clippy::too_many_arguments)]
pub(super) fn spread_7_triple_real_f64(
    grid0: &mut [Complex64],
    grid1: &mut [Complex64],
    grid2: &mut [Complex64],
    nx: usize,
    x0: usize,
    y0: usize,
    rx: &[f32],
    ry: &[f32],
    value0_re: f64,
    scale1: f64,
    scale2: f64,
) {
    assert!(rx.len() == 7 && ry.len() == 7);
    let tx = load_taps_x7(rx);
    let ry = load_ry_7(ry);
    spread_7_triple_real_with_taps(
        grid0, grid1, grid2, nx, x0, y0, &ry, &tx, value0_re, scale1, scale2,
    );
}

#[target_feature(enable = "avx2,fma")]
#[inline]
#[allow(clippy::too_many_arguments)]
fn spread_7_data_psf_2_3_with_taps(
    data: [&mut [Complex64]; 2],
    psf: [&mut [Complex64]; 3],
    nx: usize,
    x0: usize,
    y0: usize,
    ry: &[f64; 7],
    tx: &Taps7,
    data_val: Complex64,
    psf_val_re: f64,
    data_scale1: f64,
    psf_scales: [f64; 2],
) {
    let [d0, d1] = data;
    let [p0, p1, p2] = psf;
    let do_data = data_val != Complex64::default();
    let do_psf = psf_val_re != 0.0;
    if !do_data && !do_psf {
        return;
    }
    let v0_2 = _mm256_set_pd(data_val.im, data_val.re, data_val.im, data_val.re);
    let v0_1 = _mm_set_pd(data_val.im, data_val.re);
    let (v1_re, v1_im) = (data_val.re * data_scale1, data_val.im * data_scale1);
    let v1_2 = _mm256_set_pd(v1_im, v1_re, v1_im, v1_re);
    let v1_1 = _mm_set_pd(v1_im, v1_re);
    let pv1 = psf_val_re * psf_scales[0];
    let pv2 = psf_val_re * psf_scales[1];
    for (iy, &wy) in ry.iter().enumerate() {
        let base = (y0 + iy) * nx + x0;
        if do_data {
            let row0 = &mut d0[base..base + 7];
            let row1 = &mut d1[base..base + 7];
            let wy2 = _mm256_set1_pd(wy);
            let wy1 = _mm_set1_pd(wy);
            // SAFETY: both slices have exactly 7 writable elements.
            unsafe {
                spread_row_7(
                    row0.as_mut_ptr(),
                    _mm256_mul_pd(v0_2, wy2),
                    _mm_mul_pd(v0_1, wy1),
                    tx,
                );
                spread_row_7(
                    row1.as_mut_ptr(),
                    _mm256_mul_pd(v1_2, wy2),
                    _mm_mul_pd(v1_1, wy1),
                    tx,
                );
            }
        }
        if do_psf {
            let s = [psf_val_re * wy, pv1 * wy, pv2 * wy];
            let row0 = &mut p0[base..base + 7];
            let row1 = &mut p1[base..base + 7];
            let row2 = &mut p2[base..base + 7];
            // SAFETY: all three slices have exactly 7 writable elements.
            unsafe {
                spread_row_7_triple_real(
                    row0.as_mut_ptr(),
                    row1.as_mut_ptr(),
                    row2.as_mut_ptr(),
                    s,
                    tx,
                );
            }
        }
    }
}

/// Fused 1-pol `7×7` separable `f64` Data (2 complex terms) + PSF (3 real terms).
#[target_feature(enable = "avx2,fma")]
#[allow(clippy::too_many_arguments)]
pub(super) fn spread_7_data_psf_2_3_f64(
    data: [&mut [Complex64]; 2],
    psf: [&mut [Complex64]; 3],
    nx: usize,
    x0: usize,
    y0: usize,
    rx: &[f32],
    ry: &[f32],
    data_val: Complex64,
    psf_val_re: f64,
    data_scale1: f64,
    psf_scales: [f64; 2],
) {
    assert!(rx.len() == 7 && ry.len() == 7);
    let tx = load_taps_x7(rx);
    let ry = load_ry_7(ry);
    spread_7_data_psf_2_3_with_taps(
        data,
        psf,
        nx,
        x0,
        y0,
        &ry,
        &tx,
        data_val,
        psf_val_re,
        data_scale1,
        psf_scales,
    );
}

/// Fused 4-pol `IQUV` `7×7` separable `f64` Data (2 complex terms) + PSF (3 real terms).
#[target_feature(enable = "avx2,fma")]
#[allow(clippy::too_many_arguments)]
pub(super) fn spread_7_4pol_data_psf_2_3_f64(
    data: [[&mut [Complex64]; 2]; 4],
    psf: [[&mut [Complex64]; 3]; 4],
    nx: usize,
    x0: usize,
    y0: usize,
    rx: &[f32],
    ry: &[f32],
    data_vals: [Complex64; 4],
    psf_vals_re: [f64; 4],
    data_scale1: f64,
    psf_scales: [f64; 2],
) {
    assert!(rx.len() == 7 && ry.len() == 7);
    let tx = load_taps_x7(rx);
    let ry = load_ry_7(ry);
    for ((d, p), (dv, pv)) in data
        .into_iter()
        .zip(psf)
        .zip(data_vals.into_iter().zip(psf_vals_re))
    {
        spread_7_data_psf_2_3_with_taps(
            d,
            p,
            nx,
            x0,
            y0,
            &ry,
            &tx,
            dv,
            pv,
            data_scale1,
            psf_scales,
        );
    }
}

/// Fused 4-pol `IQUV` `7×7` separable `f64` two-term spread.
#[target_feature(enable = "avx2,fma")]
#[allow(clippy::too_many_arguments)]
pub(super) fn spread_7_4pol_pair_f64(
    grids: [[&mut [Complex64]; 2]; 4],
    nx: usize,
    x0: usize,
    y0: usize,
    rx: &[f32],
    ry: &[f32],
    vals: [Complex64; 4],
    scale1: f64,
) {
    assert!(rx.len() == 7 && ry.len() == 7);
    let tx = load_taps_x7(rx);
    let ry = load_ry_7(ry);
    for ([g0, g1], val) in grids.into_iter().zip(vals) {
        if val != Complex64::default() {
            spread_7_pair_with_taps(g0, g1, nx, x0, y0, &ry, &tx, val, scale1);
        }
    }
}

/// Fused 4-pol `IQUV` `7×7` separable `f64` single-term spread.
#[target_feature(enable = "avx2,fma")]
#[allow(clippy::too_many_arguments)]
pub(super) fn spread_7_4pol_single_f64(
    grids: [&mut [Complex64]; 4],
    nx: usize,
    x0: usize,
    y0: usize,
    rx: &[f32],
    ry: &[f32],
    vals: [Complex64; 4],
) {
    assert!(rx.len() == 7 && ry.len() == 7);
    let tx = load_taps_x7(rx);
    let ry = load_ry_7(ry);
    for (grid, val) in grids.into_iter().zip(vals) {
        if val == Complex64::default() {
            continue;
        }
        if val.im == 0.0 {
            spread_7_real_with_taps(grid, nx, x0, y0, &ry, &tx, val.re);
        } else {
            spread_7_with_taps(grid, nx, x0, y0, &ry, &tx, val);
        }
    }
}

/// Fused 4-pol `IQUV` `7×7` separable `f64` three-term purely real spread (PSF).
#[target_feature(enable = "avx2,fma")]
#[allow(clippy::too_many_arguments)]
pub(super) fn spread_7_4pol_triple_real_f64(
    grids: [[&mut [Complex64]; 3]; 4],
    nx: usize,
    x0: usize,
    y0: usize,
    rx: &[f32],
    ry: &[f32],
    vals_re: [f64; 4],
    scales: [f64; 2],
) {
    assert!(rx.len() == 7 && ry.len() == 7);
    let tx = load_taps_x7(rx);
    let ry = load_ry_7(ry);
    for ([g0, g1, g2], val_re) in grids.into_iter().zip(vals_re) {
        if val_re != 0.0 {
            spread_7_triple_real_with_taps(
                g0, g1, g2, nx, x0, y0, &ry, &tx, val_re, scales[0], scales[1],
            );
        }
    }
}

#[target_feature(enable = "avx2,fma")]
#[inline]
fn finish_c64_sum(sum2: __m256d, sum1: __m128d) -> Complex64 {
    let lo = _mm256_castpd256_pd128(sum2);
    let hi = _mm256_extractf128_pd::<1>(sum2);
    let total = _mm_add_pd(_mm_add_pd(lo, hi), sum1);
    let mut out = [0.0_f64; 2];
    // SAFETY: `out` holds 2 writable `f64` elements.
    unsafe { _mm_storeu_pd(out.as_mut_ptr(), total) };
    Complex64::new(out[0], out[1])
}

#[target_feature(enable = "avx2,fma")]
#[inline]
fn gather_7_with_taps(
    grid: &[Complex64],
    nx: usize,
    x0: usize,
    y0: usize,
    ry: &[f64; 7],
    tx: &Taps7,
) -> Complex64 {
    let mut sum2 = _mm256_setzero_pd();
    let mut sum1 = _mm_setzero_pd();
    for (iy, &wy) in ry.iter().enumerate() {
        let base = (y0 + iy) * nx + x0;
        let ptr = grid[base..base + 7].as_ptr();
        // SAFETY: `grid[base..base + 7]` has 7 readable `Complex64` elements.
        let (r2, r1) = unsafe {
            let mut r2 = _mm256_mul_pd(load_c64x2(ptr), tx.pairs[0]);
            r2 = _mm256_fmadd_pd(load_c64x2(ptr.add(2)), tx.pairs[1], r2);
            r2 = _mm256_fmadd_pd(load_c64x2(ptr.add(4)), tx.pairs[2], r2);
            let r1 = _mm_mul_pd(load_c64x1(ptr.add(6)), tx.tail_v);
            (r2, r1)
        };
        sum2 = _mm256_fmadd_pd(r2, _mm256_set1_pd(wy), sum2);
        sum1 = _mm_fmadd_pd(r1, _mm_set1_pd(wy), sum1);
    }
    finish_c64_sum(sum2, sum1)
}

#[target_feature(enable = "avx2,fma")]
#[inline]
#[allow(clippy::too_many_arguments)]
fn gather_7_pair_with_taps(
    grid0: &[Complex64],
    grid1: &[Complex64],
    nx: usize,
    x0: usize,
    y0: usize,
    ry: &[f64; 7],
    tx: &Taps7,
    [p0, p1]: [f64; 2],
) -> Complex64 {
    let mut sum0_2 = _mm256_setzero_pd();
    let mut sum0_1 = _mm_setzero_pd();
    let mut sum1_2 = _mm256_setzero_pd();
    let mut sum1_1 = _mm_setzero_pd();
    for (iy, &wy) in ry.iter().enumerate() {
        let base = (y0 + iy) * nx + x0;
        let ptr0 = grid0[base..base + 7].as_ptr();
        let ptr1 = grid1[base..base + 7].as_ptr();
        // SAFETY: both slices have 7 readable `Complex64` elements.
        let (r0_2, r0_1, r1_2, r1_1) = unsafe {
            let mut r0_2 = _mm256_mul_pd(load_c64x2(ptr0), tx.pairs[0]);
            let mut r1_2 = _mm256_mul_pd(load_c64x2(ptr1), tx.pairs[0]);
            r0_2 = _mm256_fmadd_pd(load_c64x2(ptr0.add(2)), tx.pairs[1], r0_2);
            r1_2 = _mm256_fmadd_pd(load_c64x2(ptr1.add(2)), tx.pairs[1], r1_2);
            r0_2 = _mm256_fmadd_pd(load_c64x2(ptr0.add(4)), tx.pairs[2], r0_2);
            r1_2 = _mm256_fmadd_pd(load_c64x2(ptr1.add(4)), tx.pairs[2], r1_2);
            let r0_1 = _mm_mul_pd(load_c64x1(ptr0.add(6)), tx.tail_v);
            let r1_1 = _mm_mul_pd(load_c64x1(ptr1.add(6)), tx.tail_v);
            (r0_2, r0_1, r1_2, r1_1)
        };
        let wy2 = _mm256_set1_pd(wy);
        let wy1 = _mm_set1_pd(wy);
        sum0_2 = _mm256_fmadd_pd(r0_2, wy2, sum0_2);
        sum0_1 = _mm_fmadd_pd(r0_1, wy1, sum0_1);
        sum1_2 = _mm256_fmadd_pd(r1_2, wy2, sum1_2);
        sum1_1 = _mm_fmadd_pd(r1_1, wy1, sum1_1);
    }
    let total2 = _mm256_fmadd_pd(
        sum1_2,
        _mm256_set1_pd(p1),
        _mm256_mul_pd(sum0_2, _mm256_set1_pd(p0)),
    );
    let total1 = _mm_fmadd_pd(sum1_1, _mm_set1_pd(p1), _mm_mul_pd(sum0_1, _mm_set1_pd(p0)));
    finish_c64_sum(total2, total1)
}

/// Gather one `f64` 7×7 separable placement with AVX2+FMA.
#[target_feature(enable = "avx2,fma")]
pub(super) fn gather_7_f64(
    grid: &[Complex64],
    nx: usize,
    x0: usize,
    y0: usize,
    rx: &[f32],
    ry: &[f32],
) -> Complex64 {
    assert!(rx.len() == 7 && ry.len() == 7);
    let tx = load_taps_x7(rx);
    let ry = load_ry_7(ry);
    gather_7_with_taps(grid, nx, x0, y0, &ry, &tx)
}

/// Gather and combine two `f64` 7×7 separable Taylor-term planes in one pass.
#[target_feature(enable = "avx2,fma")]
#[allow(clippy::too_many_arguments)]
pub(super) fn gather_7_pair_f64(
    grid0: &[Complex64],
    grid1: &[Complex64],
    nx: usize,
    x0: usize,
    y0: usize,
    rx: &[f32],
    ry: &[f32],
    powers: [f64; 2],
) -> Complex64 {
    assert!(rx.len() == 7 && ry.len() == 7);
    let tx = load_taps_x7(rx);
    let ry = load_ry_7(ry);
    gather_7_pair_with_taps(grid0, grid1, nx, x0, y0, &ry, &tx, powers)
}

/// Gather four `IQUV` polarizations × 2 Taylor-term planes with shared `tx`/`ry`.
#[target_feature(enable = "avx2,fma")]
#[allow(clippy::too_many_arguments)]
pub(super) fn gather_7_4pol_pair_f64(
    grids: [[&[Complex64]; 2]; 4],
    nx: usize,
    x0: usize,
    y0: usize,
    rx: &[f32],
    ry: &[f32],
    powers: [f64; 2],
) -> [Complex64; 4] {
    assert!(rx.len() == 7 && ry.len() == 7);
    let tx = load_taps_x7(rx);
    let ry = load_ry_7(ry);
    [
        gather_7_pair_with_taps(grids[0][0], grids[0][1], nx, x0, y0, &ry, &tx, powers),
        gather_7_pair_with_taps(grids[1][0], grids[1][1], nx, x0, y0, &ry, &tx, powers),
        gather_7_pair_with_taps(grids[2][0], grids[2][1], nx, x0, y0, &ry, &tx, powers),
        gather_7_pair_with_taps(grids[3][0], grids[3][1], nx, x0, y0, &ry, &tx, powers),
    ]
}

/// Gather four `IQUV` polarizations × 1 term plane with shared `tx`/`ry`.
#[target_feature(enable = "avx2,fma")]
pub(super) fn gather_7_4pol_single_f64(
    grids: [&[Complex64]; 4],
    nx: usize,
    x0: usize,
    y0: usize,
    rx: &[f32],
    ry: &[f32],
) -> [Complex64; 4] {
    assert!(rx.len() == 7 && ry.len() == 7);
    let tx = load_taps_x7(rx);
    let ry = load_ry_7(ry);
    [
        gather_7_with_taps(grids[0], nx, x0, y0, &ry, &tx),
        gather_7_with_taps(grids[1], nx, x0, y0, &ry, &tx),
        gather_7_with_taps(grids[2], nx, x0, y0, &ry, &tx),
        gather_7_with_taps(grids[3], nx, x0, y0, &ry, &tx),
    ]
}
