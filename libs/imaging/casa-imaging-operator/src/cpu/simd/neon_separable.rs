// SPDX-License-Identifier: LGPL-3.0-or-later
//! AArch64 NEON `f64` 7×7 separable spread and gather kernels.

use std::arch::aarch64::*;

use num_complex::Complex64;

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
fn load_taps_x7(rx: &[f32]) -> [float64x2_t; 7] {
    [
        vdupq_n_f64(f64::from(rx[0])),
        vdupq_n_f64(f64::from(rx[1])),
        vdupq_n_f64(f64::from(rx[2])),
        vdupq_n_f64(f64::from(rx[3])),
        vdupq_n_f64(f64::from(rx[4])),
        vdupq_n_f64(f64::from(rx[5])),
        vdupq_n_f64(f64::from(rx[6])),
    ]
}

#[target_feature(enable = "neon")]
#[inline]
unsafe fn spread_row_7(row: *mut Complex64, scaled: float64x2_t, tx: &[float64x2_t; 7]) {
    // SAFETY: caller guarantees `row..row.add(7)` is writable and in-bounds.
    unsafe {
        let c0 = load_c64(row);
        let c1 = load_c64(row.add(1));
        let c2 = load_c64(row.add(2));
        let c3 = load_c64(row.add(3));
        let c4 = load_c64(row.add(4));
        let c5 = load_c64(row.add(5));
        let c6 = load_c64(row.add(6));
        store_c64(row, vaddq_f64(c0, vmulq_f64(scaled, tx[0])));
        store_c64(row.add(1), vaddq_f64(c1, vmulq_f64(scaled, tx[1])));
        store_c64(row.add(2), vaddq_f64(c2, vmulq_f64(scaled, tx[2])));
        store_c64(row.add(3), vaddq_f64(c3, vmulq_f64(scaled, tx[3])));
        store_c64(row.add(4), vaddq_f64(c4, vmulq_f64(scaled, tx[4])));
        store_c64(row.add(5), vaddq_f64(c5, vmulq_f64(scaled, tx[5])));
        store_c64(row.add(6), vaddq_f64(c6, vmulq_f64(scaled, tx[6])));
    }
}

/// Spread one uncompensated `f64` 7×7 separable placement, bit-exact with scalar.
#[target_feature(enable = "neon")]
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
    let val = vcombine_f64(vdup_n_f64(value.re), vdup_n_f64(value.im));
    for (iy, &wy) in ry.iter().enumerate() {
        let base = (y0 + iy) * nx + x0;
        let row = &mut grid[base..base + 7];
        let scaled = vmulq_f64(val, vdupq_n_f64(f64::from(wy)));
        // SAFETY: `row` has exactly 7 writable elements.
        unsafe { spread_row_7(row.as_mut_ptr(), scaled, &tx) };
    }
}

/// Spread one purely real `f64` 7×7 separable placement (single-term PSF).
#[target_feature(enable = "neon")]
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
    let tx = [
        f64::from(rx[0]),
        f64::from(rx[1]),
        f64::from(rx[2]),
        f64::from(rx[3]),
        f64::from(rx[4]),
        f64::from(rx[5]),
        f64::from(rx[6]),
    ];
    for (iy, &wy) in ry.iter().enumerate() {
        let base = (y0 + iy) * nx + x0;
        let row = &mut grid[base..base + 7];
        let scaled = value_re * f64::from(wy);
        row[0].re += scaled * tx[0];
        row[1].re += scaled * tx[1];
        row[2].re += scaled * tx[2];
        row[3].re += scaled * tx[3];
        row[4].re += scaled * tx[4];
        row[5].re += scaled * tx[5];
        row[6].re += scaled * tx[6];
    }
}

/// Spread two uncompensated `f64` 7×7 separable Taylor-term planes in one pass.
#[target_feature(enable = "neon")]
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
    let val0 = vcombine_f64(vdup_n_f64(value0.re), vdup_n_f64(value0.im));
    let val1 = vcombine_f64(
        vdup_n_f64(value0.re * scale1),
        vdup_n_f64(value0.im * scale1),
    );
    for (iy, &wy) in ry.iter().enumerate() {
        let base = (y0 + iy) * nx + x0;
        let row0 = &mut grid0[base..base + 7];
        let row1 = &mut grid1[base..base + 7];
        let wy_v = vdupq_n_f64(f64::from(wy));
        let scaled0 = vmulq_f64(val0, wy_v);
        let scaled1 = vmulq_f64(val1, wy_v);
        // SAFETY: both slices have exactly 7 writable elements.
        unsafe {
            spread_row_7(row0.as_mut_ptr(), scaled0, &tx);
            spread_row_7(row1.as_mut_ptr(), scaled1, &tx);
        }
    }
}

/// Spread three purely real `f64` 7×7 separable Taylor-term planes (MT-MFS PSF).
#[target_feature(enable = "neon")]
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
    let tx = [
        f64::from(rx[0]),
        f64::from(rx[1]),
        f64::from(rx[2]),
        f64::from(rx[3]),
        f64::from(rx[4]),
        f64::from(rx[5]),
        f64::from(rx[6]),
    ];
    let v1 = value0_re * scale1;
    let v2 = value0_re * scale2;
    for (iy, &wy) in ry.iter().enumerate() {
        let base = (y0 + iy) * nx + x0;
        let wy = f64::from(wy);
        let s0 = value0_re * wy;
        let s1 = v1 * wy;
        let s2 = v2 * wy;
        let row0 = &mut grid0[base..base + 7];
        let row1 = &mut grid1[base..base + 7];
        let row2 = &mut grid2[base..base + 7];
        for ix in 0..7 {
            let t = tx[ix];
            row0[ix].re += s0 * t;
            row1[ix].re += s1 * t;
            row2[ix].re += s2 * t;
        }
    }
}

/// Gather one `f64` 7×7 separable placement, bit-exact with scalar row order.
#[target_feature(enable = "neon")]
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
    let mut sum = vdupq_n_f64(0.0);
    for (iy, &wy) in ry.iter().enumerate() {
        let base = (y0 + iy) * nx + x0;
        let ptr = grid[base..base + 7].as_ptr();
        // SAFETY: `grid[base..base + 7]` has 7 readable elements.
        let mut row_sum = unsafe { vmulq_f64(load_c64(ptr), tx[0]) };
        for (ix, &t) in tx[1..].iter().enumerate() {
            // SAFETY: `ix + 1` is in `1..7`.
            row_sum = vaddq_f64(row_sum, vmulq_f64(unsafe { load_c64(ptr.add(ix + 1)) }, t));
        }
        sum = vaddq_f64(sum, vmulq_f64(row_sum, vdupq_n_f64(f64::from(wy))));
    }
    Complex64::new(vgetq_lane_f64::<0>(sum), vgetq_lane_f64::<1>(sum))
}

/// Gather and combine two `f64` 7×7 separable Taylor-term planes in one pass.
#[target_feature(enable = "neon")]
#[allow(clippy::too_many_arguments)]
pub(super) fn gather_7_pair_f64(
    grid0: &[Complex64],
    grid1: &[Complex64],
    nx: usize,
    x0: usize,
    y0: usize,
    rx: &[f32],
    ry: &[f32],
    [p0, p1]: [f64; 2],
) -> Complex64 {
    assert!(rx.len() == 7 && ry.len() == 7);
    let tx = load_taps_x7(rx);
    let p0_v = vdupq_n_f64(p0);
    let p1_v = vdupq_n_f64(p1);
    let mut sum0 = vdupq_n_f64(0.0);
    let mut sum1 = vdupq_n_f64(0.0);
    for (iy, &wy) in ry.iter().enumerate() {
        let base = (y0 + iy) * nx + x0;
        let ptr0 = grid0[base..base + 7].as_ptr();
        let ptr1 = grid1[base..base + 7].as_ptr();
        let mut r0 = vdupq_n_f64(0.0);
        let mut r1 = vdupq_n_f64(0.0);
        for (ix, &t) in tx.iter().enumerate() {
            // SAFETY: both rows have 7 readable elements.
            unsafe {
                r0 = vaddq_f64(r0, vmulq_f64(load_c64(ptr0.add(ix)), t));
                r1 = vaddq_f64(r1, vmulq_f64(load_c64(ptr1.add(ix)), t));
            }
        }
        let wy_v = vdupq_n_f64(f64::from(wy));
        sum0 = vaddq_f64(sum0, vmulq_f64(r0, wy_v));
        sum1 = vaddq_f64(sum1, vmulq_f64(r1, wy_v));
    }
    let total = vaddq_f64(vmulq_f64(sum0, p0_v), vmulq_f64(sum1, p1_v));
    Complex64::new(vgetq_lane_f64::<0>(total), vgetq_lane_f64::<1>(total))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cpu::dense::{DenseBlock, PreparedRamp};
    use crate::cpu::simd::neon;
    use num_complex::Complex32;

    fn val(i: usize) -> f64 {
        let m = (i as u64 ^ 0x9e37_79b9_7f4a_7c15).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        (m >> 11) as f64 / (1_u64 << 52) as f64 - 0.5
    }

    fn max_diff(a: &[Complex64], b: &[Complex64]) -> f64 {
        a.iter()
            .zip(b)
            .fold(0.0_f64, |acc, (x, y)| acc.max((x - y).norm()))
    }

    #[test]
    fn separable_7_neon_matches_scalar_for_spread_real_pair_triple_and_gather() {
        let nx = 13;
        let rx: Vec<f32> = (0..7).map(|i| val(10 + i) as f32).collect();
        let ry: Vec<f32> = (0..7).map(|i| val(30 + i) as f32).collect();
        let base: Vec<Complex64> = (0..nx * nx)
            .map(|i| Complex64::new(val(2 * i), val(2 * i + 1)))
            .collect();
        let (x0, y0) = (2, 4);

        let v = Complex64::new(0.75, -0.35);
        let (p1, p2) = (-0.25, 0.0625);

        let mut g_neon = base.clone();
        let mut g_ref = base.clone();
        unsafe { spread_7_f64(&mut g_neon, nx, x0, y0, &rx, &ry, v) };
        for (iy, &wy) in ry.iter().enumerate() {
            let s = v * f64::from(wy);
            for (ix, &wx) in rx.iter().enumerate() {
                g_ref[(y0 + iy) * nx + x0 + ix] += s * f64::from(wx);
            }
        }
        assert_eq!(g_neon, g_ref, "spread_7_f64 must be bit-exact");

        let mut gr_neon = base.clone();
        let mut gr_ref = base.clone();
        unsafe { spread_7_real_f64(&mut gr_neon, nx, x0, y0, &rx, &ry, v.re) };
        for (iy, &wy) in ry.iter().enumerate() {
            let s = v.re * f64::from(wy);
            for (ix, &wx) in rx.iter().enumerate() {
                gr_ref[(y0 + iy) * nx + x0 + ix].re += s * f64::from(wx);
            }
        }
        assert_eq!(gr_neon, gr_ref, "spread_7_real_f64 must be bit-exact");

        let (mut p0_n, mut p1_n) = (base.clone(), base.clone());
        let (mut p0_r, mut p1_r) = (base.clone(), base.clone());
        unsafe { spread_7_pair_f64(&mut p0_n, &mut p1_n, nx, x0, y0, &rx, &ry, v, p1) };
        unsafe { spread_7_f64(&mut p0_r, nx, x0, y0, &rx, &ry, v) };
        unsafe {
            spread_7_f64(
                &mut p1_r,
                nx,
                x0,
                y0,
                &rx,
                &ry,
                Complex64::new(v.re * p1, v.im * p1),
            )
        };
        assert!(max_diff(&p0_n, &p0_r) <= 1e-15);
        assert!(max_diff(&p1_n, &p1_r) <= 1e-15);

        let (mut t0_n, mut t1_n, mut t2_n) = (base.clone(), base.clone(), base.clone());
        let (mut t0_r, mut t1_r, mut t2_r) = (base.clone(), base.clone(), base.clone());
        unsafe {
            spread_7_triple_real_f64(
                &mut t0_n, &mut t1_n, &mut t2_n, nx, x0, y0, &rx, &ry, v.re, p1, p2,
            );
            spread_7_real_f64(&mut t0_r, nx, x0, y0, &rx, &ry, v.re);
            spread_7_real_f64(&mut t1_r, nx, x0, y0, &rx, &ry, v.re * p1);
            spread_7_real_f64(&mut t2_r, nx, x0, y0, &rx, &ry, v.re * p2);
        }
        assert!(max_diff(&t0_n, &t0_r) <= 1e-15);
        assert!(max_diff(&t1_n, &t1_r) <= 1e-15);
        assert!(max_diff(&t2_n, &t2_r) <= 1e-15);

        let got = unsafe { gather_7_f64(&base, nx, x0, y0, &rx, &ry) };
        let mut expected = Complex64::default();
        for (iy, &wy) in ry.iter().enumerate() {
            let mut row_sum = Complex64::default();
            for (ix, &wx) in rx.iter().enumerate() {
                row_sum += base[(y0 + iy) * nx + x0 + ix] * f64::from(wx);
            }
            expected += row_sum * f64::from(wy);
        }
        assert_eq!(got, expected, "gather_7_f64 must be bit-exact");

        let got_pair = unsafe { gather_7_pair_f64(&p0_n, &p1_n, nx, x0, y0, &rx, &ry, [1.0, p1]) };
        let exp_pair = unsafe {
            gather_7_f64(&p0_n, nx, x0, y0, &rx, &ry)
                + gather_7_f64(&p1_n, nx, x0, y0, &rx, &ry) * p1
        };
        assert!((got_pair - exp_pair).norm() <= 1e-14);
    }

    #[test]
    fn dense_triple_neon_matches_three_single_spreads() {
        let nx = 15;
        let support = [7, 7];
        let taps: Vec<Complex32> = (0..49)
            .map(|i| Complex32::new(val(200 + 2 * i) as f32, val(201 + 2 * i) as f32))
            .collect();
        let base: Vec<Complex64> = (0..nx * nx)
            .map(|i| Complex64::new(val(400 + 2 * i), val(401 + 2 * i)))
            .collect();
        let v = Complex64::new(1.2, -0.4);
        let scales = [-0.3, 0.09];
        for conj in [false, true] {
            let block = DenseBlock {
                nx,
                origin: [2, 3],
                support,
                taps: &taps,
                conjugate: conj,
            };
            let (mut g0, mut g1, mut g2) = (base.clone(), base.clone(), base.clone());
            let (mut r0, mut r1, mut r2) = (base.clone(), base.clone(), base.clone());
            unsafe {
                if conj {
                    neon::spread_triple_f64::<false, true>(
                        &mut g0,
                        &mut g1,
                        &mut g2,
                        &block,
                        PreparedRamp::NONE,
                        v,
                        scales,
                    );
                    neon::spread_f64::<false, true>(&mut r0, &block, PreparedRamp::NONE, v);
                    neon::spread_f64::<false, true>(
                        &mut r1,
                        &block,
                        PreparedRamp::NONE,
                        v * scales[0],
                    );
                    neon::spread_f64::<false, true>(
                        &mut r2,
                        &block,
                        PreparedRamp::NONE,
                        v * scales[1],
                    );
                } else {
                    neon::spread_triple_f64::<false, false>(
                        &mut g0,
                        &mut g1,
                        &mut g2,
                        &block,
                        PreparedRamp::NONE,
                        v,
                        scales,
                    );
                    neon::spread_f64::<false, false>(&mut r0, &block, PreparedRamp::NONE, v);
                    neon::spread_f64::<false, false>(
                        &mut r1,
                        &block,
                        PreparedRamp::NONE,
                        v * scales[0],
                    );
                    neon::spread_f64::<false, false>(
                        &mut r2,
                        &block,
                        PreparedRamp::NONE,
                        v * scales[1],
                    );
                }
            }
            assert!(max_diff(&g0, &r0) <= 1e-14);
            assert!(max_diff(&g1, &r1) <= 1e-14);
            assert!(max_diff(&g2, &r2) <= 1e-14);
        }
    }
}
