// SPDX-License-Identifier: LGPL-3.0-or-later
//! AArch64 NEON `f64` 7×7 separable spread and gather kernels.

use std::arch::aarch64::*;

use num_complex::Complex64;

type TapPairs7 = ([float64x2_t; 3], f64);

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
fn load_taps_x7_pairs(rx: &[f32]) -> TapPairs7 {
    debug_assert_eq!(rx.len(), 7);
    // SAFETY: `rx.len() == 7`, so `0..4` and `4..6` are readable.
    unsafe {
        let lo4 = vld1q_f32(rx.as_ptr());
        let hi2 = vld1_f32(rx.as_ptr().add(4));
        (
            [
                vcvt_f64_f32(vget_low_f32(lo4)),
                vcvt_f64_f32(vget_high_f32(lo4)),
                vcvt_f64_f32(hi2),
            ],
            f64::from(rx[6]),
        )
    }
}

#[target_feature(enable = "neon")]
#[inline]
fn expand_taps_x7(&(pairs, tail): &TapPairs7) -> [float64x2_t; 7] {
    [
        vdupq_laneq_f64::<0>(pairs[0]),
        vdupq_laneq_f64::<1>(pairs[0]),
        vdupq_laneq_f64::<0>(pairs[1]),
        vdupq_laneq_f64::<1>(pairs[1]),
        vdupq_laneq_f64::<0>(pairs[2]),
        vdupq_laneq_f64::<1>(pairs[2]),
        vdupq_n_f64(tail),
    ]
}

#[target_feature(enable = "neon")]
#[inline]
fn load_taps_x7(rx: &[f32]) -> [float64x2_t; 7] {
    expand_taps_x7(&load_taps_x7_pairs(rx))
}

#[target_feature(enable = "neon")]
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
        store_c64(row, vfmaq_f64(c0, scaled, tx[0]));
        store_c64(row.add(1), vfmaq_f64(c1, scaled, tx[1]));
        store_c64(row.add(2), vfmaq_f64(c2, scaled, tx[2]));
        store_c64(row.add(3), vfmaq_f64(c3, scaled, tx[3]));
        store_c64(row.add(4), vfmaq_f64(c4, scaled, tx[4]));
        store_c64(row.add(5), vfmaq_f64(c5, scaled, tx[5]));
        store_c64(row.add(6), vfmaq_f64(c6, scaled, tx[6]));
    }
}

#[target_feature(enable = "neon")]
#[inline]
unsafe fn spread_row_7_real(
    row: *mut Complex64,
    scaled_v: float64x2_t,
    scaled: f64,
    tx: &TapPairs7,
) {
    // SAFETY: caller guarantees `row..row.add(7)` is writable and in-bounds.
    unsafe {
        let ptr = row.cast::<f64>();
        let mut p0 = vld2q_f64(ptr);
        let mut p1 = vld2q_f64(ptr.add(4));
        let mut p2 = vld2q_f64(ptr.add(8));
        p0.0 = vfmaq_f64(p0.0, scaled_v, tx.0[0]);
        p1.0 = vfmaq_f64(p1.0, scaled_v, tx.0[1]);
        p2.0 = vfmaq_f64(p2.0, scaled_v, tx.0[2]);
        vst2q_f64(ptr, p0);
        vst2q_f64(ptr.add(4), p1);
        vst2q_f64(ptr.add(8), p2);
        let tail = &mut (*row.add(6)).re;
        *tail = scaled.mul_add(tx.1, *tail);
    }
}

#[target_feature(enable = "neon")]
#[inline]
unsafe fn spread_row_7_triple_real(
    row0: *mut Complex64,
    row1: *mut Complex64,
    row2: *mut Complex64,
    s: [f64; 3],
    sv: [float64x2_t; 3],
    tx: &TapPairs7,
) {
    // SAFETY: caller guarantees all three rows have 7 writable elements.
    unsafe {
        let p0 = row0.cast::<f64>();
        let p1 = row1.cast::<f64>();
        let p2 = row2.cast::<f64>();
        for off in [0usize, 4, 8] {
            let t = tx.0[off / 4];
            let mut c0 = vld2q_f64(p0.add(off));
            let mut c1 = vld2q_f64(p1.add(off));
            let mut c2 = vld2q_f64(p2.add(off));
            c0.0 = vfmaq_f64(c0.0, sv[0], t);
            c1.0 = vfmaq_f64(c1.0, sv[1], t);
            c2.0 = vfmaq_f64(c2.0, sv[2], t);
            vst2q_f64(p0.add(off), c0);
            vst2q_f64(p1.add(off), c1);
            vst2q_f64(p2.add(off), c2);
        }
        let t6 = tx.1;
        let r0 = &mut (*row0.add(6)).re;
        let r1 = &mut (*row1.add(6)).re;
        let r2 = &mut (*row2.add(6)).re;
        *r0 = s[0].mul_add(t6, *r0);
        *r1 = s[1].mul_add(t6, *r1);
        *r2 = s[2].mul_add(t6, *r2);
    }
}

#[target_feature(enable = "neon")]
#[inline]
fn spread_7_with_taps(
    grid: &mut [Complex64],
    nx: usize,
    x0: usize,
    y0: usize,
    ry: &[f64; 7],
    tx: &[float64x2_t; 7],
    value: Complex64,
) {
    let val = vcombine_f64(vdup_n_f64(value.re), vdup_n_f64(value.im));
    for (iy, &wy) in ry.iter().enumerate() {
        let base = (y0 + iy) * nx + x0;
        let row = &mut grid[base..base + 7];
        let scaled = vmulq_f64(val, vdupq_n_f64(wy));
        // SAFETY: `row` has exactly 7 writable elements.
        unsafe { spread_row_7(row.as_mut_ptr(), scaled, tx) };
    }
}

#[target_feature(enable = "neon")]
#[inline]
fn spread_7_real_with_taps(
    grid: &mut [Complex64],
    nx: usize,
    x0: usize,
    y0: usize,
    ry: &[f64; 7],
    tx: &TapPairs7,
    value_re: f64,
) {
    for (iy, &wy) in ry.iter().enumerate() {
        let base = (y0 + iy) * nx + x0;
        let row = &mut grid[base..base + 7];
        let scaled = value_re * wy;
        // SAFETY: `row` has exactly 7 writable elements.
        unsafe { spread_row_7_real(row.as_mut_ptr(), vdupq_n_f64(scaled), scaled, tx) };
    }
}

#[target_feature(enable = "neon")]
#[inline]
#[allow(clippy::too_many_arguments)]
fn spread_7_pair_with_taps(
    grid0: &mut [Complex64],
    grid1: &mut [Complex64],
    nx: usize,
    x0: usize,
    y0: usize,
    ry: &[f64; 7],
    tx: &[float64x2_t; 7],
    value0: Complex64,
    scale1: f64,
) {
    let val0 = vcombine_f64(vdup_n_f64(value0.re), vdup_n_f64(value0.im));
    let val1 = vcombine_f64(
        vdup_n_f64(value0.re * scale1),
        vdup_n_f64(value0.im * scale1),
    );
    for (iy, &wy) in ry.iter().enumerate() {
        let base = (y0 + iy) * nx + x0;
        let row0 = &mut grid0[base..base + 7];
        let row1 = &mut grid1[base..base + 7];
        let wy_v = vdupq_n_f64(wy);
        let scaled0 = vmulq_f64(val0, wy_v);
        let scaled1 = vmulq_f64(val1, wy_v);
        // SAFETY: both slices have exactly 7 writable elements.
        unsafe {
            spread_row_7(row0.as_mut_ptr(), scaled0, tx);
            spread_row_7(row1.as_mut_ptr(), scaled1, tx);
        }
    }
}

#[target_feature(enable = "neon")]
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
    tx: &TapPairs7,
    value0_re: f64,
    scale1: f64,
    scale2: f64,
) {
    let v1 = value0_re * scale1;
    let v2 = value0_re * scale2;
    for (iy, &wy) in ry.iter().enumerate() {
        let base = (y0 + iy) * nx + x0;
        let s = [value0_re * wy, v1 * wy, v2 * wy];
        let sv = [vdupq_n_f64(s[0]), vdupq_n_f64(s[1]), vdupq_n_f64(s[2])];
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
                sv,
                tx,
            );
        }
    }
}

/// Spread one uncompensated `f64` 7×7 separable placement with NEON FMA.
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
    let ry = load_ry_7(ry);
    spread_7_with_taps(grid, nx, x0, y0, &ry, &tx, value);
}

/// Spread one purely real `f64` 7×7 separable placement (single-term PSF) with NEON.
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
    let tx = load_taps_x7_pairs(rx);
    let ry = load_ry_7(ry);
    spread_7_real_with_taps(grid, nx, x0, y0, &ry, &tx, value_re);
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
    let ry = load_ry_7(ry);
    spread_7_pair_with_taps(grid0, grid1, nx, x0, y0, &ry, &tx, value0, scale1);
}

/// Spread three purely real `f64` 7×7 separable Taylor-term planes (MT-MFS PSF) with NEON.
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
    let tx = load_taps_x7_pairs(rx);
    let ry = load_ry_7(ry);
    spread_7_triple_real_with_taps(
        grid0, grid1, grid2, nx, x0, y0, &ry, &tx, value0_re, scale1, scale2,
    );
}

#[target_feature(enable = "neon")]
#[inline]
#[allow(clippy::too_many_arguments)]
fn spread_7_data_psf_2_3_with_taps(
    data: [&mut [Complex64]; 2],
    psf: [&mut [Complex64]; 3],
    nx: usize,
    x0: usize,
    y0: usize,
    ry: &[f64; 7],
    tx: &[float64x2_t; 7],
    tx_pairs: &TapPairs7,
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
    let val0 = vcombine_f64(vdup_n_f64(data_val.re), vdup_n_f64(data_val.im));
    let val1 = vcombine_f64(
        vdup_n_f64(data_val.re * data_scale1),
        vdup_n_f64(data_val.im * data_scale1),
    );
    let pv1 = psf_val_re * psf_scales[0];
    let pv2 = psf_val_re * psf_scales[1];
    for (iy, &wy) in ry.iter().enumerate() {
        let base = (y0 + iy) * nx + x0;
        if do_data {
            let row0 = &mut d0[base..base + 7];
            let row1 = &mut d1[base..base + 7];
            let wy_v = vdupq_n_f64(wy);
            let scaled0 = vmulq_f64(val0, wy_v);
            let scaled1 = vmulq_f64(val1, wy_v);
            // SAFETY: both slices have exactly 7 writable elements.
            unsafe {
                spread_row_7(row0.as_mut_ptr(), scaled0, tx);
                spread_row_7(row1.as_mut_ptr(), scaled1, tx);
            }
        }
        if do_psf {
            let s = [psf_val_re * wy, pv1 * wy, pv2 * wy];
            let sv = [vdupq_n_f64(s[0]), vdupq_n_f64(s[1]), vdupq_n_f64(s[2])];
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
                    sv,
                    tx_pairs,
                );
            }
        }
    }
}

/// Fused 1-pol `7×7` separable `f64` Data (2 complex terms) + PSF (3 real terms).
#[target_feature(enable = "neon")]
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
    let tx_pairs = load_taps_x7_pairs(rx);
    let tx = expand_taps_x7(&tx_pairs);
    let ry = load_ry_7(ry);
    spread_7_data_psf_2_3_with_taps(
        data,
        psf,
        nx,
        x0,
        y0,
        &ry,
        &tx,
        &tx_pairs,
        data_val,
        psf_val_re,
        data_scale1,
        psf_scales,
    );
}

/// Fused 4-pol `IQUV` `7×7` separable `f64` Data (2 complex terms) + PSF (3 real terms).
#[target_feature(enable = "neon")]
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
    let tx_pairs = load_taps_x7_pairs(rx);
    let tx = expand_taps_x7(&tx_pairs);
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
            &tx_pairs,
            dv,
            pv,
            data_scale1,
            psf_scales,
        );
    }
}

/// Fused 4-pol `IQUV` `7×7` separable `f64` two-term spread.
#[target_feature(enable = "neon")]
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
#[target_feature(enable = "neon")]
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
    let tx_pairs = load_taps_x7_pairs(rx);
    let tx = expand_taps_x7(&tx_pairs);
    let ry = load_ry_7(ry);
    for (grid, val) in grids.into_iter().zip(vals) {
        if val == Complex64::default() {
            continue;
        }
        if val.im == 0.0 {
            spread_7_real_with_taps(grid, nx, x0, y0, &ry, &tx_pairs, val.re);
        } else {
            spread_7_with_taps(grid, nx, x0, y0, &ry, &tx, val);
        }
    }
}

/// Fused 4-pol `IQUV` `7×7` separable `f64` three-term purely real spread (PSF).
#[target_feature(enable = "neon")]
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
    let tx_pairs = load_taps_x7_pairs(rx);
    let ry = load_ry_7(ry);
    for ([g0, g1, g2], val_re) in grids.into_iter().zip(vals_re) {
        if val_re != 0.0 {
            spread_7_triple_real_with_taps(
                g0, g1, g2, nx, x0, y0, &ry, &tx_pairs, val_re, scales[0], scales[1],
            );
        }
    }
}

#[target_feature(enable = "neon")]
#[inline]
fn gather_7_with_taps(
    grid: &[Complex64],
    nx: usize,
    x0: usize,
    y0: usize,
    ry: &[f64; 7],
    tx: &[float64x2_t; 7],
) -> Complex64 {
    let mut sum = vdupq_n_f64(0.0);
    for (iy, &wy) in ry.iter().enumerate() {
        let base = (y0 + iy) * nx + x0;
        let ptr = grid[base..base + 7].as_ptr();
        // SAFETY: `grid[base..base + 7]` has 7 readable elements.
        let mut row_sum = unsafe { vmulq_f64(load_c64(ptr), tx[0]) };
        for (ix, &t) in tx[1..].iter().enumerate() {
            // SAFETY: `ix + 1` is in `1..7`.
            row_sum = vfmaq_f64(row_sum, unsafe { load_c64(ptr.add(ix + 1)) }, t);
        }
        sum = vfmaq_f64(sum, row_sum, vdupq_n_f64(wy));
    }
    Complex64::new(vgetq_lane_f64::<0>(sum), vgetq_lane_f64::<1>(sum))
}

#[target_feature(enable = "neon")]
#[inline]
#[allow(clippy::too_many_arguments)]
fn gather_7_pair_with_taps(
    grid0: &[Complex64],
    grid1: &[Complex64],
    nx: usize,
    x0: usize,
    y0: usize,
    ry: &[f64; 7],
    tx: &[float64x2_t; 7],
    [p0, p1]: [f64; 2],
) -> Complex64 {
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
                r0 = vfmaq_f64(r0, load_c64(ptr0.add(ix)), t);
                r1 = vfmaq_f64(r1, load_c64(ptr1.add(ix)), t);
            }
        }
        let wy_v = vdupq_n_f64(wy);
        sum0 = vfmaq_f64(sum0, r0, wy_v);
        sum1 = vfmaq_f64(sum1, r1, wy_v);
    }
    let total = vfmaq_f64(vmulq_f64(sum0, p0_v), sum1, p1_v);
    Complex64::new(vgetq_lane_f64::<0>(total), vgetq_lane_f64::<1>(total))
}

/// Gather one `f64` 7×7 separable placement with NEON FMA.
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
    let ry = load_ry_7(ry);
    gather_7_with_taps(grid, nx, x0, y0, &ry, &tx)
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
    powers: [f64; 2],
) -> Complex64 {
    assert!(rx.len() == 7 && ry.len() == 7);
    let tx = load_taps_x7(rx);
    let ry = load_ry_7(ry);
    gather_7_pair_with_taps(grid0, grid1, nx, x0, y0, &ry, &tx, powers)
}

/// Gather four `IQUV` polarizations × 2 Taylor-term planes with shared `tx`/`ry`.
#[target_feature(enable = "neon")]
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
#[target_feature(enable = "neon")]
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

    fn max_rel_diff(a: &[Complex64], b: &[Complex64]) -> f64 {
        a.iter().zip(b).fold(0.0_f64, |acc, (x, y)| {
            acc.max((x - y).norm() / y.norm().max(1.0))
        })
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
        assert!(
            max_rel_diff(&g_neon, &g_ref) <= 1e-14,
            "spread_7_f64 rel diff {}",
            max_rel_diff(&g_neon, &g_ref)
        );

        let mut gr_neon = base.clone();
        let mut gr_ref = base.clone();
        unsafe { spread_7_real_f64(&mut gr_neon, nx, x0, y0, &rx, &ry, v.re) };
        for (iy, &wy) in ry.iter().enumerate() {
            let s = v.re * f64::from(wy);
            for (ix, &wx) in rx.iter().enumerate() {
                gr_ref[(y0 + iy) * nx + x0 + ix].re += s * f64::from(wx);
            }
        }
        assert!(
            max_rel_diff(&gr_neon, &gr_ref) <= 1e-14,
            "spread_7_real_f64 rel diff {}",
            max_rel_diff(&gr_neon, &gr_ref)
        );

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
        assert!(
            (got - expected).norm() <= 1e-14 * expected.norm().max(1.0),
            "gather_7_f64 rel diff {}",
            (got - expected).norm() / expected.norm().max(1.0)
        );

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
