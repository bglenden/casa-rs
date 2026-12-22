// SPDX-License-Identifier: LGPL-3.0-or-later
//! SIMD vectorization for `f64` dense tap loops (`#798`): AVX2+FMA on `x86_64`
//! and NEON on `aarch64`, with runtime feature dispatch on `x86_64`.

use num_complex::Complex64;

use super::dense::{DenseBlock, PreparedRamp};

/// Try to spread a single uncompensated `f64` placement via SIMD.
pub(super) fn try_spread_f64<const RAMPED: bool, const CONJ: bool>(
    grid: &mut [Complex64],
    block: &DenseBlock<'_>,
    ramp: PreparedRamp<'_>,
    value: Complex64,
) -> bool {
    if block.support[0] < 4 {
        return false;
    }
    #[cfg(target_arch = "x86_64")]
    if std::arch::is_x86_feature_detected!("avx2") && std::arch::is_x86_feature_detected!("fma") {
        // SAFETY: AVX2 and FMA support was verified immediately above.
        unsafe { avx2::spread_f64::<RAMPED, CONJ>(grid, block, ramp, value) };
        return true;
    }
    #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
    {
        // SAFETY: this branch compiles only under target_feature = "neon".
        unsafe { neon::spread_f64::<RAMPED, CONJ>(grid, block, ramp, value) };
        return true;
    }
    #[allow(unreachable_code)]
    false
}

/// Try to spread two MT-MFS Taylor-term `f64` planes in one pass via SIMD.
pub(super) fn try_spread_pair_f64<const RAMPED: bool, const CONJ: bool>(
    grid0: &mut [Complex64],
    grid1: &mut [Complex64],
    block: &DenseBlock<'_>,
    ramp: PreparedRamp<'_>,
    value0: Complex64,
    scale1: f64,
) -> bool {
    if block.support[0] < 4 {
        return false;
    }
    #[cfg(target_arch = "x86_64")]
    if std::arch::is_x86_feature_detected!("avx2") && std::arch::is_x86_feature_detected!("fma") {
        // SAFETY: AVX2 and FMA support was verified immediately above.
        unsafe { avx2::spread_pair_f64::<RAMPED, CONJ>(grid0, grid1, block, ramp, value0, scale1) };
        return true;
    }
    #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
    {
        // SAFETY: this branch compiles only under target_feature = "neon".
        unsafe { neon::spread_pair_f64::<RAMPED, CONJ>(grid0, grid1, block, ramp, value0, scale1) };
        return true;
    }
    #[allow(unreachable_code)]
    false
}

/// Try to gather a single `f64` placement via SIMD.
pub(super) fn try_gather_f64<const RAMPED: bool, const CONJ: bool>(
    grid: &[Complex64],
    block: &DenseBlock<'_>,
    ramp: PreparedRamp<'_>,
) -> Option<Complex64> {
    if block.support[0] < 4 {
        return None;
    }
    #[cfg(target_arch = "x86_64")]
    if std::arch::is_x86_feature_detected!("avx2") && std::arch::is_x86_feature_detected!("fma") {
        // SAFETY: AVX2 and FMA support was verified immediately above.
        return Some(unsafe { avx2::gather_f64::<RAMPED, CONJ>(grid, block, ramp) });
    }
    #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
    {
        // SAFETY: this branch compiles only under target_feature = "neon".
        return Some(unsafe { neon::gather_f64::<RAMPED, CONJ>(grid, block, ramp) });
    }
    #[allow(unreachable_code)]
    None
}

/// Try to gather and combine two MT-MFS `f64` planes in one pass via SIMD.
pub(super) fn try_gather_pair_f64<const RAMPED: bool, const CONJ: bool>(
    grid0: &[Complex64],
    grid1: &[Complex64],
    block: &DenseBlock<'_>,
    ramp: PreparedRamp<'_>,
    powers: [f64; 2],
) -> Option<Complex64> {
    if block.support[0] < 4 {
        return None;
    }
    #[cfg(target_arch = "x86_64")]
    if std::arch::is_x86_feature_detected!("avx2") && std::arch::is_x86_feature_detected!("fma") {
        // SAFETY: AVX2 and FMA support was verified immediately above.
        return Some(unsafe {
            avx2::gather_pair_f64::<RAMPED, CONJ>(grid0, grid1, block, ramp, powers)
        });
    }
    #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
    {
        // SAFETY: this branch compiles only under target_feature = "neon".
        return Some(unsafe {
            neon::gather_pair_f64::<RAMPED, CONJ>(grid0, grid1, block, ramp, powers)
        });
    }
    #[allow(unreachable_code)]
    None
}

/// Try to spread three MT-MFS Taylor-term `f64` planes in one pass via SIMD.
#[allow(clippy::too_many_arguments)]
pub(super) fn try_spread_triple_f64<const RAMPED: bool, const CONJ: bool>(
    grid0: &mut [Complex64],
    grid1: &mut [Complex64],
    grid2: &mut [Complex64],
    block: &DenseBlock<'_>,
    ramp: PreparedRamp<'_>,
    value0: Complex64,
    scales: [f64; 2],
) -> bool {
    if block.support[0] < 4 {
        return false;
    }
    #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
    {
        // SAFETY: this branch compiles only under target_feature = "neon".
        unsafe {
            neon::spread_triple_f64::<RAMPED, CONJ>(
                grid0, grid1, grid2, block, ramp, value0, scales,
            );
        };
        return true;
    }
    #[allow(unreachable_code)]
    false
}

/// Try to spread one uncompensated 7×7 separable `f64` placement via NEON.
pub(super) fn try_spread_separable_7_f64(
    grid: &mut [Complex64],
    nx: usize,
    x0: usize,
    y0: usize,
    rx: &[f32],
    ry: &[f32],
    value: Complex64,
) -> bool {
    #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
    {
        // SAFETY: this branch compiles only under target_feature = "neon".
        unsafe {
            if value.im == 0.0 {
                neon_separable::spread_7_real_f64(grid, nx, x0, y0, rx, ry, value.re);
            } else {
                neon_separable::spread_7_f64(grid, nx, x0, y0, rx, ry, value);
            }
        }
        return true;
    }
    #[allow(unreachable_code)]
    false
}

/// Try to spread two uncompensated 7×7 separable `f64` Taylor planes via NEON.
#[allow(clippy::too_many_arguments)]
pub(super) fn try_spread_separable_7_pair_f64(
    grid0: &mut [Complex64],
    grid1: &mut [Complex64],
    nx: usize,
    x0: usize,
    y0: usize,
    rx: &[f32],
    ry: &[f32],
    value0: Complex64,
    scale1: f64,
) -> bool {
    #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
    {
        // SAFETY: this branch compiles only under target_feature = "neon".
        unsafe {
            neon_separable::spread_7_pair_f64(grid0, grid1, nx, x0, y0, rx, ry, value0, scale1);
        }
        return true;
    }
    #[allow(unreachable_code)]
    false
}

/// Try to spread three purely real 7×7 separable `f64` Taylor planes via NEON.
#[allow(clippy::too_many_arguments)]
pub(super) fn try_spread_separable_7_triple_real_f64(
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
) -> bool {
    #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
    {
        // SAFETY: this branch compiles only under target_feature = "neon".
        unsafe {
            neon_separable::spread_7_triple_real_f64(
                grid0, grid1, grid2, nx, x0, y0, rx, ry, value0_re, scale1, scale2,
            );
        }
        return true;
    }
    #[allow(unreachable_code)]
    false
}

/// Try to gather one 7×7 separable `f64` placement via NEON.
pub(super) fn try_gather_separable_7_f64(
    grid: &[Complex64],
    nx: usize,
    x0: usize,
    y0: usize,
    rx: &[f32],
    ry: &[f32],
) -> Option<Complex64> {
    #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
    {
        // SAFETY: this branch compiles only under target_feature = "neon".
        return Some(unsafe { neon_separable::gather_7_f64(grid, nx, x0, y0, rx, ry) });
    }
    #[allow(unreachable_code)]
    None
}

/// Try to spread Data and PSF Taylor-term `f64` planes in one pass over a
/// dense CF tile via NEON.
#[allow(clippy::too_many_arguments)]
pub(super) fn try_spread_dense_data_psf_f64<const RAMPED: bool, const CONJ: bool>(
    data_grids: &mut [&mut [Complex64]],
    psf_grids: &mut [&mut [Complex64]],
    block: &DenseBlock<'_>,
    ramp: PreparedRamp<'_>,
    data_value: Complex64,
    psf_value_re: f64,
    data_powers: &[f64],
    psf_powers: &[f64],
) -> bool {
    if block.support[0] < 4 {
        return false;
    }
    #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
    {
        // SAFETY: this branch compiles only under target_feature = "neon".
        unsafe {
            neon::spread_dense_data_psf_f64::<RAMPED, CONJ>(
                data_grids,
                psf_grids,
                block,
                ramp,
                data_value,
                psf_value_re,
                data_powers,
                psf_powers,
            );
        };
        return true;
    }
    #[allow(unreachable_code)]
    false
}

/// Try to spread 1-pol `7×7` separable `f64` Data (2 terms) + PSF (3 real terms).
#[allow(clippy::too_many_arguments)]
pub(super) fn try_spread_separable_7_data_psf_2_3_f64(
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
) -> bool {
    #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
    {
        // SAFETY: this branch compiles only under target_feature = "neon".
        unsafe {
            neon_separable::spread_7_data_psf_2_3_f64(
                data,
                psf,
                nx,
                x0,
                y0,
                rx,
                ry,
                data_val,
                psf_val_re,
                data_scale1,
                psf_scales,
            );
        }
        return true;
    }
    #[allow(unreachable_code)]
    false
}

/// Try to spread 4-pol `IQUV` `7×7` separable `f64` Data (2 terms) + PSF (3 real terms).
#[allow(clippy::too_many_arguments)]
pub(super) fn try_spread_separable_7_4pol_data_psf_2_3_f64(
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
) -> bool {
    #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
    {
        // SAFETY: this branch compiles only under target_feature = "neon".
        unsafe {
            neon_separable::spread_7_4pol_data_psf_2_3_f64(
                data,
                psf,
                nx,
                x0,
                y0,
                rx,
                ry,
                data_vals,
                psf_vals_re,
                data_scale1,
                psf_scales,
            );
        }
        return true;
    }
    #[allow(unreachable_code)]
    false
}

/// Try to spread 4-pol `IQUV` `7×7` separable `f64` two-term planes via NEON.
#[allow(clippy::too_many_arguments)]
pub(super) fn try_spread_separable_7_4pol_pair_f64(
    grids: [[&mut [Complex64]; 2]; 4],
    nx: usize,
    x0: usize,
    y0: usize,
    rx: &[f32],
    ry: &[f32],
    vals: [Complex64; 4],
    scale1: f64,
) -> bool {
    #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
    {
        // SAFETY: this branch compiles only under target_feature = "neon".
        unsafe {
            neon_separable::spread_7_4pol_pair_f64(grids, nx, x0, y0, rx, ry, vals, scale1);
        }
        return true;
    }
    #[allow(unreachable_code)]
    false
}

/// Try to spread 4-pol `IQUV` `7×7` separable `f64` single-term planes via NEON.
#[allow(clippy::too_many_arguments)]
pub(super) fn try_spread_separable_7_4pol_single_f64(
    grids: [&mut [Complex64]; 4],
    nx: usize,
    x0: usize,
    y0: usize,
    rx: &[f32],
    ry: &[f32],
    vals: [Complex64; 4],
) -> bool {
    #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
    {
        // SAFETY: this branch compiles only under target_feature = "neon".
        unsafe {
            neon_separable::spread_7_4pol_single_f64(grids, nx, x0, y0, rx, ry, vals);
        }
        return true;
    }
    #[allow(unreachable_code)]
    false
}

/// Try to spread 4-pol `IQUV` `7×7` separable `f64` three real planes via NEON.
#[allow(clippy::too_many_arguments)]
pub(super) fn try_spread_separable_7_4pol_triple_real_f64(
    grids: [[&mut [Complex64]; 3]; 4],
    nx: usize,
    x0: usize,
    y0: usize,
    rx: &[f32],
    ry: &[f32],
    vals_re: [f64; 4],
    scales: [f64; 2],
) -> bool {
    #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
    {
        // SAFETY: this branch compiles only under target_feature = "neon".
        unsafe {
            neon_separable::spread_7_4pol_triple_real_f64(
                grids, nx, x0, y0, rx, ry, vals_re, scales,
            );
        }
        return true;
    }
    #[allow(unreachable_code)]
    false
}

/// Try to gather 4-pol `IQUV` `7×7` separable `f64` two-term planes via NEON.
#[allow(clippy::too_many_arguments)]
pub(super) fn try_gather_separable_7_4pol_pair_f64(
    grids: [[&[Complex64]; 2]; 4],
    nx: usize,
    x0: usize,
    y0: usize,
    rx: &[f32],
    ry: &[f32],
    powers: [f64; 2],
) -> Option<[Complex64; 4]> {
    #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
    {
        // SAFETY: this branch compiles only under target_feature = "neon".
        return Some(unsafe {
            neon_separable::gather_7_4pol_pair_f64(grids, nx, x0, y0, rx, ry, powers)
        });
    }
    #[allow(unreachable_code)]
    None
}

/// Try to gather 4-pol `IQUV` `7×7` separable `f64` single-term planes via NEON.
pub(super) fn try_gather_separable_7_4pol_single_f64(
    grids: [&[Complex64]; 4],
    nx: usize,
    x0: usize,
    y0: usize,
    rx: &[f32],
    ry: &[f32],
) -> Option<[Complex64; 4]> {
    #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
    {
        // SAFETY: this branch compiles only under target_feature = "neon".
        return Some(unsafe {
            neon_separable::gather_7_4pol_single_f64(grids, nx, x0, y0, rx, ry)
        });
    }
    #[allow(unreachable_code)]
    None
}

/// Try to gather two 7×7 separable `f64` Taylor planes in one pass via NEON.
#[allow(clippy::too_many_arguments)]
pub(super) fn try_gather_separable_7_pair_f64(
    grid0: &[Complex64],
    grid1: &[Complex64],
    nx: usize,
    x0: usize,
    y0: usize,
    rx: &[f32],
    ry: &[f32],
    powers: [f64; 2],
) -> Option<Complex64> {
    #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
    {
        // SAFETY: this branch compiles only under target_feature = "neon".
        return Some(unsafe {
            neon_separable::gather_7_pair_f64(grid0, grid1, nx, x0, y0, rx, ry, powers)
        });
    }
    #[allow(unreachable_code)]
    None
}

#[cfg(target_arch = "x86_64")]
mod avx2;
#[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
mod neon;
#[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
mod neon_separable;

#[cfg(test)]
mod tests {
    use num_complex::{Complex32, Complex64};

    use super::*;
    use crate::convolution::DenseCell;
    use crate::geometry::CellLocation;

    fn noise(i: usize) -> f64 {
        let mixed = (i as u64 ^ 0x9e37_79b9_7f4a_7c15).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        (mixed >> 11) as f64 / (1_u64 << 52) as f64 - 1.0
    }

    #[test]
    fn simd_matches_scalar_across_widths_and_conjugations() {
        use super::super::dense::{
            RampCache, gather_dense_pair_scalar, gather_dense_scalar, spread_dense_pair_scalar,
            spread_dense_scalar,
        };

        let mut cache = RampCache::default();
        let widths = [3_usize, 5, 7, 9, 11, 13, 15, 17, 29, 31, 32, 33, 65, 101];
        let oversampling = 4_u16;
        let tiles = (usize::from(oversampling) + 1).pow(2);
        for sx in widths {
            let sy = if sx > 17 { 5 } else { sx };
            let nx = sx + 4;
            let cells_per_plane = nx * (sy + 4);
            let taps_data = (0..tiles * sx * sy)
                .map(|i| Complex32::new(noise(3 * i) as f32, noise(3 * i + 1) as f32))
                .collect::<Vec<_>>();
            let dense_cell = DenseCell::new(
                taps_data.clone().into_boxed_slice(),
                [
                    u16::try_from(sx).expect("sx"),
                    u16::try_from(sy).expect("sy"),
                ],
                oversampling,
                1,
            );
            let layout = dense_cell.layout();
            let loc = CellLocation {
                x: (sx / 2 + 1) as i64,
                y: (sy / 2 + 2) as i64,
                ox: 0,
                oy: 0,
            };
            let grid0 = (0..cells_per_plane)
                .map(|i| Complex64::new(noise(7 * i), noise(7 * i + 1)))
                .collect::<Vec<_>>();
            let grid1 = (0..cells_per_plane)
                .map(|i| Complex64::new(noise(11 * i), noise(11 * i + 1)))
                .collect::<Vec<_>>();
            let value0 = Complex64::new(0.75, -0.45);
            let scale1 = -0.18;
            let powers = [1.0, 0.23];

            for (gradient, conjugate) in [
                ([0.0_f32, 0.0], false),
                ([0.0_f32, 0.0], true),
                ([0.31_f32, -0.17], false),
                ([0.31_f32, -0.17], true),
            ] {
                let ramp = cache.prepare(gradient, loc, &layout, 0);
                let block = DenseBlock {
                    nx,
                    origin: [1, 2],
                    support: [sx, sy],
                    taps: &taps_data[..sx * sy],
                    conjugate,
                };
                let ramped = ramp.is_some();
                let prep = ramp.unwrap_or(PreparedRamp::NONE);

                fn host_has_simd() -> bool {
                    #[cfg(target_arch = "x86_64")]
                    {
                        return std::arch::is_x86_feature_detected!("avx2")
                            && std::arch::is_x86_feature_detected!("fma");
                    }
                    #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
                    {
                        return true;
                    }
                    #[allow(unreachable_code)]
                    false
                }

                let has_simd = host_has_simd();

                let mut ref_g = vec![Complex64::default(); cells_per_plane];
                let mut simd_g = vec![Complex64::default(); cells_per_plane];
                spread_dense_scalar::<f64, false>(&mut ref_g, &mut [], &block, ramp, value0);
                let dispatched = match (ramped, conjugate) {
                    (false, false) => {
                        try_spread_f64::<false, false>(&mut simd_g, &block, prep, value0)
                    }
                    (false, true) => {
                        try_spread_f64::<false, true>(&mut simd_g, &block, prep, value0)
                    }
                    (true, false) => {
                        try_spread_f64::<true, false>(&mut simd_g, &block, prep, value0)
                    }
                    (true, true) => try_spread_f64::<true, true>(&mut simd_g, &block, prep, value0),
                };
                assert_eq!(dispatched, has_simd && sx >= 4);
                if dispatched {
                    for (a, b) in ref_g.iter().zip(&simd_g) {
                        if !ramped {
                            let tol = 1e-14 * a.norm().max(1.0);
                            assert!(
                                (a - b).norm() <= tol,
                                "sx={sx} conj={conjugate} unramped spread diff {}",
                                (a - b).norm()
                            );
                        } else {
                            assert!(
                                (a - b).norm() <= 1e-12,
                                "sx={sx} spread diff {}",
                                (a - b).norm()
                            );
                        }
                    }
                }

                let mut ref0 = vec![Complex64::default(); cells_per_plane];
                let mut ref1 = vec![Complex64::default(); cells_per_plane];
                let mut simd0 = vec![Complex64::default(); cells_per_plane];
                let mut simd1 = vec![Complex64::default(); cells_per_plane];
                spread_dense_pair_scalar::<f64>(&mut ref0, &mut ref1, &block, ramp, value0, scale1);
                let pair_ok = match (ramped, conjugate) {
                    (false, false) => try_spread_pair_f64::<false, false>(
                        &mut simd0, &mut simd1, &block, prep, value0, scale1,
                    ),
                    (false, true) => try_spread_pair_f64::<false, true>(
                        &mut simd0, &mut simd1, &block, prep, value0, scale1,
                    ),
                    (true, false) => try_spread_pair_f64::<true, false>(
                        &mut simd0, &mut simd1, &block, prep, value0, scale1,
                    ),
                    (true, true) => try_spread_pair_f64::<true, true>(
                        &mut simd0, &mut simd1, &block, prep, value0, scale1,
                    ),
                };
                assert_eq!(pair_ok, sx >= 4);
                if pair_ok {
                    for ((a, b), (c, d)) in ref0.iter().zip(&simd0).zip(ref1.iter().zip(&simd1)) {
                        if !ramped {
                            let tol0 = 1e-14 * a.norm().max(1.0);
                            let tol1 = 1e-14 * c.norm().max(1.0);
                            assert!(
                                (a - b).norm() <= tol0,
                                "sx={sx} unramped pair0 diff {}",
                                (a - b).norm()
                            );
                            assert!(
                                (c - d).norm() <= tol1,
                                "sx={sx} unramped pair1 diff {}",
                                (c - d).norm()
                            );
                        } else {
                            assert!(
                                (a - b).norm() <= 1e-12,
                                "sx={sx} pair0 diff {}",
                                (a - b).norm()
                            );
                            assert!(
                                (c - d).norm() <= 1e-12,
                                "sx={sx} pair1 diff {}",
                                (c - d).norm()
                            );
                        }
                    }
                }

                let ref_gather = gather_dense_scalar::<f64>(&grid0, &block, ramp);
                let simd_gather = match (ramped, conjugate) {
                    (false, false) => try_gather_f64::<false, false>(&grid0, &block, prep),
                    (false, true) => try_gather_f64::<false, true>(&grid0, &block, prep),
                    (true, false) => try_gather_f64::<true, false>(&grid0, &block, prep),
                    (true, true) => try_gather_f64::<true, true>(&grid0, &block, prep),
                };
                if sx >= 4 {
                    let got = simd_gather.expect("simd gather");
                    let tol = 1e-12 * (sx * sy) as f64;
                    assert!(
                        (ref_gather - got).norm() <= tol,
                        "sx={sx} ramped={ramped} conj={conjugate} gather diff {}",
                        (ref_gather - got).norm()
                    );
                }

                let ref_gp = gather_dense_pair_scalar::<f64>(&grid0, &grid1, &block, ramp, powers);
                let simd_gp = match (ramped, conjugate) {
                    (false, false) => {
                        try_gather_pair_f64::<false, false>(&grid0, &grid1, &block, prep, powers)
                    }
                    (false, true) => {
                        try_gather_pair_f64::<false, true>(&grid0, &grid1, &block, prep, powers)
                    }
                    (true, false) => {
                        try_gather_pair_f64::<true, false>(&grid0, &grid1, &block, prep, powers)
                    }
                    (true, true) => {
                        try_gather_pair_f64::<true, true>(&grid0, &grid1, &block, prep, powers)
                    }
                };
                if sx >= 4 {
                    let got = simd_gp.expect("simd pair gather");
                    let tol = 1e-12 * (sx * sy) as f64;
                    assert!(
                        (ref_gp - got).norm() <= tol,
                        "sx={sx} ramped={ramped} conj={conjugate} pair gather diff {}",
                        (ref_gp - got).norm()
                    );
                }
            }
        }
    }
}
