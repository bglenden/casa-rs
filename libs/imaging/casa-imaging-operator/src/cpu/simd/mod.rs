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
    #[cfg(target_arch = "x86_64")]
    if std::arch::is_x86_feature_detected!("avx2") && std::arch::is_x86_feature_detected!("fma") {
        // SAFETY: AVX2 and FMA support was verified immediately above.
        unsafe {
            avx2::spread_triple_f64::<RAMPED, CONJ>(
                grid0, grid1, grid2, block, ramp, value0, scales,
            );
        };
        return true;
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

/// Try to spread one uncompensated 7×7 separable `f64` placement via SIMD.
pub(super) fn try_spread_separable_7_f64(
    grid: &mut [Complex64],
    nx: usize,
    x0: usize,
    y0: usize,
    rx: &[f32],
    ry: &[f32],
    value: Complex64,
) -> bool {
    #[cfg(target_arch = "x86_64")]
    if std::arch::is_x86_feature_detected!("avx2") && std::arch::is_x86_feature_detected!("fma") {
        // SAFETY: AVX2 and FMA support was verified immediately above.
        unsafe {
            if value.im == 0.0 {
                avx2_separable::spread_7_real_f64(grid, nx, x0, y0, rx, ry, value.re);
            } else {
                avx2_separable::spread_7_f64(grid, nx, x0, y0, rx, ry, value);
            }
        }
        return true;
    }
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

/// Try to spread two uncompensated 7×7 separable `f64` Taylor planes via SIMD.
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
    #[cfg(target_arch = "x86_64")]
    if std::arch::is_x86_feature_detected!("avx2") && std::arch::is_x86_feature_detected!("fma") {
        // SAFETY: AVX2 and FMA support was verified immediately above.
        unsafe {
            avx2_separable::spread_7_pair_f64(grid0, grid1, nx, x0, y0, rx, ry, value0, scale1);
        }
        return true;
    }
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

/// Try to spread three purely real 7×7 separable `f64` Taylor planes via SIMD.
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
    #[cfg(target_arch = "x86_64")]
    if std::arch::is_x86_feature_detected!("avx2") && std::arch::is_x86_feature_detected!("fma") {
        // SAFETY: AVX2 and FMA support was verified immediately above.
        unsafe {
            avx2_separable::spread_7_triple_real_f64(
                grid0, grid1, grid2, nx, x0, y0, rx, ry, value0_re, scale1, scale2,
            );
        }
        return true;
    }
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

/// Try to gather one 7×7 separable `f64` placement via SIMD.
pub(super) fn try_gather_separable_7_f64(
    grid: &[Complex64],
    nx: usize,
    x0: usize,
    y0: usize,
    rx: &[f32],
    ry: &[f32],
) -> Option<Complex64> {
    #[cfg(target_arch = "x86_64")]
    if std::arch::is_x86_feature_detected!("avx2") && std::arch::is_x86_feature_detected!("fma") {
        // SAFETY: AVX2 and FMA support was verified immediately above.
        return Some(unsafe { avx2_separable::gather_7_f64(grid, nx, x0, y0, rx, ry) });
    }
    #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
    {
        // SAFETY: this branch compiles only under target_feature = "neon".
        return Some(unsafe { neon_separable::gather_7_f64(grid, nx, x0, y0, rx, ry) });
    }
    #[allow(unreachable_code)]
    None
}

/// Try to spread Data and PSF Taylor-term `f64` planes in one pass over a
/// dense CF tile via SIMD.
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
    #[cfg(target_arch = "x86_64")]
    if std::arch::is_x86_feature_detected!("avx2") && std::arch::is_x86_feature_detected!("fma") {
        // SAFETY: AVX2 and FMA support was verified immediately above.
        unsafe {
            avx2::spread_dense_data_psf_f64::<RAMPED, CONJ>(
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
    #[cfg(target_arch = "x86_64")]
    if std::arch::is_x86_feature_detected!("avx2") && std::arch::is_x86_feature_detected!("fma") {
        // SAFETY: AVX2 and FMA support was verified immediately above.
        unsafe {
            avx2_separable::spread_7_data_psf_2_3_f64(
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
    #[cfg(target_arch = "x86_64")]
    if std::arch::is_x86_feature_detected!("avx2") && std::arch::is_x86_feature_detected!("fma") {
        // SAFETY: AVX2 and FMA support was verified immediately above.
        unsafe {
            avx2_separable::spread_7_4pol_data_psf_2_3_f64(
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

/// Try to spread 4-pol `IQUV` `7×7` separable `f64` two-term planes via SIMD.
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
    #[cfg(target_arch = "x86_64")]
    if std::arch::is_x86_feature_detected!("avx2") && std::arch::is_x86_feature_detected!("fma") {
        // SAFETY: AVX2 and FMA support was verified immediately above.
        unsafe {
            avx2_separable::spread_7_4pol_pair_f64(grids, nx, x0, y0, rx, ry, vals, scale1);
        }
        return true;
    }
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

/// Try to spread 4-pol `IQUV` `7×7` separable `f64` single-term planes via SIMD.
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
    #[cfg(target_arch = "x86_64")]
    if std::arch::is_x86_feature_detected!("avx2") && std::arch::is_x86_feature_detected!("fma") {
        // SAFETY: AVX2 and FMA support was verified immediately above.
        unsafe {
            avx2_separable::spread_7_4pol_single_f64(grids, nx, x0, y0, rx, ry, vals);
        }
        return true;
    }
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

/// Try to spread 4-pol `IQUV` `7×7` separable `f64` three real planes via SIMD.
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
    #[cfg(target_arch = "x86_64")]
    if std::arch::is_x86_feature_detected!("avx2") && std::arch::is_x86_feature_detected!("fma") {
        // SAFETY: AVX2 and FMA support was verified immediately above.
        unsafe {
            avx2_separable::spread_7_4pol_triple_real_f64(
                grids, nx, x0, y0, rx, ry, vals_re, scales,
            );
        }
        return true;
    }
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

/// Try to gather 4-pol `IQUV` `7×7` separable `f64` two-term planes via SIMD.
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
    #[cfg(target_arch = "x86_64")]
    if std::arch::is_x86_feature_detected!("avx2") && std::arch::is_x86_feature_detected!("fma") {
        // SAFETY: AVX2 and FMA support was verified immediately above.
        return Some(unsafe {
            avx2_separable::gather_7_4pol_pair_f64(grids, nx, x0, y0, rx, ry, powers)
        });
    }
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

/// Try to gather 4-pol `IQUV` `7×7` separable `f64` single-term planes via SIMD.
pub(super) fn try_gather_separable_7_4pol_single_f64(
    grids: [&[Complex64]; 4],
    nx: usize,
    x0: usize,
    y0: usize,
    rx: &[f32],
    ry: &[f32],
) -> Option<[Complex64; 4]> {
    #[cfg(target_arch = "x86_64")]
    if std::arch::is_x86_feature_detected!("avx2") && std::arch::is_x86_feature_detected!("fma") {
        // SAFETY: AVX2 and FMA support was verified immediately above.
        return Some(unsafe {
            avx2_separable::gather_7_4pol_single_f64(grids, nx, x0, y0, rx, ry)
        });
    }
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

/// Try to gather two 7×7 separable `f64` Taylor planes in one pass via SIMD.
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
    #[cfg(target_arch = "x86_64")]
    if std::arch::is_x86_feature_detected!("avx2") && std::arch::is_x86_feature_detected!("fma") {
        // SAFETY: AVX2 and FMA support was verified immediately above.
        return Some(unsafe {
            avx2_separable::gather_7_pair_f64(grid0, grid1, nx, x0, y0, rx, ry, powers)
        });
    }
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
#[cfg(target_arch = "x86_64")]
mod avx2_separable;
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
                assert_eq!(pair_ok, has_simd && sx >= 4);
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
                assert_eq!(simd_gather.is_some(), has_simd && sx >= 4);
                if let Some(got) = simd_gather {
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
                assert_eq!(simd_gp.is_some(), has_simd && sx >= 4);
                if let Some(got) = simd_gp {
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

    fn host_has_simd_for_tests() -> bool {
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

    fn max_rel_diff(a: &[Complex64], b: &[Complex64]) -> f64 {
        a.iter().zip(b).fold(0.0_f64, |acc, (x, y)| {
            acc.max((x - y).norm() / y.norm().max(1.0))
        })
    }

    #[test]
    fn dense_triple_and_data_psf_simd_match_scalar() {
        use super::super::dense::{RampCache, spread_dense_scalar};

        let has_simd = host_has_simd_for_tests();
        let mut cache = RampCache::default();
        let oversampling = 4_u16;
        let tiles = (usize::from(oversampling) + 1).pow(2);
        for sx in [5usize, 7, 13] {
            let sy = 5usize;
            let nx = sx + 4;
            let cells = nx * (sy + 4);
            let taps_data: Vec<Complex32> = (0..tiles * sx * sy)
                .map(|i| Complex32::new(noise(5 * i) as f32, noise(5 * i + 1) as f32))
                .collect();
            let dense_cell = DenseCell::new(
                taps_data.clone().into_boxed_slice(),
                [sx as u16, sy as u16],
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
            let base: Vec<Complex64> = (0..cells)
                .map(|i| Complex64::new(noise(9 * i), noise(9 * i + 1)))
                .collect();
            let dv = Complex64::new(0.85, -0.4);
            let pv = 0.65_f64;
            let p_pow = [1.0, -0.22, 0.0484];
            for (gradient, conjugate) in [
                ([0.0_f32, 0.0], false),
                ([0.0_f32, 0.0], true),
                ([0.27_f32, -0.19], false),
                ([0.27_f32, -0.19], true),
            ] {
                let ramp = cache.prepare(gradient, loc, &layout, 0);
                let ramped = ramp.is_some();
                let prep = ramp.unwrap_or(PreparedRamp::NONE);
                let block = DenseBlock {
                    nx,
                    origin: [1, 2],
                    support: [sx, sy],
                    taps: &taps_data[..sx * sy],
                    conjugate,
                };
                // Dense triple
                let (mut g0, mut g1, mut g2) = (base.clone(), base.clone(), base.clone());
                let (mut r0, mut r1, mut r2) = (base.clone(), base.clone(), base.clone());
                spread_dense_scalar::<f64, false>(&mut r0, &mut [], &block, ramp, dv);
                spread_dense_scalar::<f64, false>(&mut r1, &mut [], &block, ramp, dv * p_pow[1]);
                spread_dense_scalar::<f64, false>(&mut r2, &mut [], &block, ramp, dv * p_pow[2]);
                let ok = match (ramped, conjugate) {
                    (false, false) => try_spread_triple_f64::<false, false>(
                        &mut g0,
                        &mut g1,
                        &mut g2,
                        &block,
                        prep,
                        dv,
                        [p_pow[1], p_pow[2]],
                    ),
                    (false, true) => try_spread_triple_f64::<false, true>(
                        &mut g0,
                        &mut g1,
                        &mut g2,
                        &block,
                        prep,
                        dv,
                        [p_pow[1], p_pow[2]],
                    ),
                    (true, false) => try_spread_triple_f64::<true, false>(
                        &mut g0,
                        &mut g1,
                        &mut g2,
                        &block,
                        prep,
                        dv,
                        [p_pow[1], p_pow[2]],
                    ),
                    (true, true) => try_spread_triple_f64::<true, true>(
                        &mut g0,
                        &mut g1,
                        &mut g2,
                        &block,
                        prep,
                        dv,
                        [p_pow[1], p_pow[2]],
                    ),
                };
                assert_eq!(ok, has_simd);
                if ok {
                    let tol = if ramped { 1e-12 } else { 1e-14 };
                    assert!(max_rel_diff(&g0, &r0) <= tol);
                    assert!(max_rel_diff(&g1, &r1) <= tol);
                    assert!(max_rel_diff(&g2, &r2) <= tol);
                }

                // Dense fused Data+PSF across (1,1), (2,3), and (3,2) dynamic cases.
                for (nd, np) in [(1usize, 1usize), (2, 3), (3, 2)] {
                    let dp_slice: Vec<f64> = (0..nd).map(|t| (-0.22_f64).powi(t as i32)).collect();
                    let pp_slice: Vec<f64> = (0..np).map(|t| (-0.22_f64).powi(t as i32)).collect();
                    let mut dg: Vec<Vec<Complex64>> = (0..nd).map(|_| base.clone()).collect();
                    let mut pg: Vec<Vec<Complex64>> = (0..np).map(|_| base.clone()).collect();
                    let mut dr: Vec<Vec<Complex64>> = (0..nd).map(|_| base.clone()).collect();
                    let mut pr: Vec<Vec<Complex64>> = (0..np).map(|_| base.clone()).collect();
                    for t in 0..nd {
                        spread_dense_scalar::<f64, false>(
                            &mut dr[t],
                            &mut [],
                            &block,
                            ramp,
                            dv * dp_slice[t],
                        );
                    }
                    for t in 0..np {
                        spread_dense_scalar::<f64, false>(
                            &mut pr[t],
                            &mut [],
                            &block,
                            ramp,
                            Complex64::new(pv * pp_slice[t], 0.0),
                        );
                    }
                    let mut d_refs: Vec<&mut [Complex64]> =
                        dg.iter_mut().map(Vec::as_mut_slice).collect();
                    let mut p_refs: Vec<&mut [Complex64]> =
                        pg.iter_mut().map(Vec::as_mut_slice).collect();
                    let dp_ok = match (ramped, conjugate) {
                        (false, false) => try_spread_dense_data_psf_f64::<false, false>(
                            &mut d_refs,
                            &mut p_refs,
                            &block,
                            prep,
                            dv,
                            pv,
                            &dp_slice,
                            &pp_slice,
                        ),
                        (false, true) => try_spread_dense_data_psf_f64::<false, true>(
                            &mut d_refs,
                            &mut p_refs,
                            &block,
                            prep,
                            dv,
                            pv,
                            &dp_slice,
                            &pp_slice,
                        ),
                        (true, false) => try_spread_dense_data_psf_f64::<true, false>(
                            &mut d_refs,
                            &mut p_refs,
                            &block,
                            prep,
                            dv,
                            pv,
                            &dp_slice,
                            &pp_slice,
                        ),
                        (true, true) => try_spread_dense_data_psf_f64::<true, true>(
                            &mut d_refs,
                            &mut p_refs,
                            &block,
                            prep,
                            dv,
                            pv,
                            &dp_slice,
                            &pp_slice,
                        ),
                    };
                    assert_eq!(dp_ok, has_simd);
                    if dp_ok {
                        let tol = if ramped { 1e-12 } else { 1e-14 };
                        for t in 0..nd {
                            assert!(max_rel_diff(&dg[t], &dr[t]) <= tol);
                        }
                        for t in 0..np {
                            assert!(max_rel_diff(&pg[t], &pr[t]) <= tol);
                        }
                    }
                }
            }
        }
    }

    fn separable_7_fixture() -> (usize, usize, usize, Vec<f32>, Vec<f32>, Vec<Complex64>) {
        let nx = 13usize;
        let rx: Vec<f32> = (0..7).map(|i| noise(10 + i) as f32).collect();
        let ry: Vec<f32> = (0..7).map(|i| noise(30 + i) as f32).collect();
        let base: Vec<Complex64> = (0..nx * nx)
            .map(|i| Complex64::new(noise(2 * i), noise(2 * i + 1)))
            .collect();
        (nx, 2, 4, rx, ry, base)
    }

    fn scalar_sep7_spread(
        g: &mut [Complex64],
        nx: usize,
        x0: usize,
        y0: usize,
        rx: &[f32],
        ry: &[f32],
        v: Complex64,
    ) {
        for (iy, &wy) in ry.iter().enumerate() {
            let s = v * f64::from(wy);
            for (ix, &wx) in rx.iter().enumerate() {
                g[(y0 + iy) * nx + x0 + ix] += s * f64::from(wx);
            }
        }
    }

    fn scalar_sep7_gather(
        g: &[Complex64],
        nx: usize,
        x0: usize,
        y0: usize,
        rx: &[f32],
        ry: &[f32],
    ) -> Complex64 {
        let mut sum = Complex64::default();
        for (iy, &wy) in ry.iter().enumerate() {
            let mut r = Complex64::default();
            for (ix, &wx) in rx.iter().enumerate() {
                r += g[(y0 + iy) * nx + x0 + ix] * f64::from(wx);
            }
            sum += r * f64::from(wy);
        }
        sum
    }

    #[test]
    fn separable_7_1pol_simd_matches_scalar() {
        let has_simd = host_has_simd_for_tests();
        let (nx, x0, y0, rx, ry, base) = separable_7_fixture();
        let val = Complex64::new(0.75, -0.35);
        let val_real = Complex64::new(-0.5, 0.0);
        let psf_re = 0.8_f64;
        let (s1, s2) = (-0.25_f64, 0.0625_f64);

        for v in [val, val_real] {
            let (mut g, mut r) = (base.clone(), base.clone());
            scalar_sep7_spread(&mut r, nx, x0, y0, &rx, &ry, v);
            let ok = try_spread_separable_7_f64(&mut g, nx, x0, y0, &rx, &ry, v);
            assert_eq!(ok, has_simd);
            if ok {
                assert!(max_rel_diff(&g, &r) <= 1e-14);
            }
        }
        let (mut p0, mut p1) = (base.clone(), base.clone());
        let (mut r0, mut r1) = (base.clone(), base.clone());
        scalar_sep7_spread(&mut r0, nx, x0, y0, &rx, &ry, val);
        scalar_sep7_spread(&mut r1, nx, x0, y0, &rx, &ry, val * s1);
        assert_eq!(
            try_spread_separable_7_pair_f64(&mut p0, &mut p1, nx, x0, y0, &rx, &ry, val, s1),
            has_simd
        );
        if has_simd {
            assert!(max_rel_diff(&p0, &r0) <= 1e-14);
            assert!(max_rel_diff(&p1, &r1) <= 1e-14);
        }
        let (mut t0, mut t1, mut t2) = (base.clone(), base.clone(), base.clone());
        let (mut e0, mut e1, mut e2) = (base.clone(), base.clone(), base.clone());
        scalar_sep7_spread(&mut e0, nx, x0, y0, &rx, &ry, Complex64::new(psf_re, 0.0));
        scalar_sep7_spread(
            &mut e1,
            nx,
            x0,
            y0,
            &rx,
            &ry,
            Complex64::new(psf_re * s1, 0.0),
        );
        scalar_sep7_spread(
            &mut e2,
            nx,
            x0,
            y0,
            &rx,
            &ry,
            Complex64::new(psf_re * s2, 0.0),
        );
        assert_eq!(
            try_spread_separable_7_triple_real_f64(
                &mut t0, &mut t1, &mut t2, nx, x0, y0, &rx, &ry, psf_re, s1, s2,
            ),
            has_simd
        );
        if has_simd {
            assert!(max_rel_diff(&t0, &e0) <= 1e-14);
            assert!(max_rel_diff(&t1, &e1) <= 1e-14);
            assert!(max_rel_diff(&t2, &e2) <= 1e-14);
        }
        let (mut fd0, mut fd1) = (base.clone(), base.clone());
        let (mut fp0, mut fp1, mut fp2) = (base.clone(), base.clone(), base.clone());
        assert_eq!(
            try_spread_separable_7_data_psf_2_3_f64(
                [&mut fd0, &mut fd1],
                [&mut fp0, &mut fp1, &mut fp2],
                nx,
                x0,
                y0,
                &rx,
                &ry,
                val,
                psf_re,
                s1,
                [s1, s2],
            ),
            has_simd
        );
        if has_simd {
            assert!(max_rel_diff(&fd0, &r0) <= 1e-14);
            assert!(max_rel_diff(&fd1, &r1) <= 1e-14);
            assert!(max_rel_diff(&fp0, &e0) <= 1e-14);
            assert!(max_rel_diff(&fp1, &e1) <= 1e-14);
            assert!(max_rel_diff(&fp2, &e2) <= 1e-14);
        }
        let g1 = try_gather_separable_7_f64(&base, nx, x0, y0, &rx, &ry);
        assert_eq!(g1.is_some(), has_simd);
        if let Some(got) = g1 {
            let exp = scalar_sep7_gather(&base, nx, x0, y0, &rx, &ry);
            assert!((got - exp).norm() <= 1e-14 * exp.norm().max(1.0));
        }
        let gp = try_gather_separable_7_pair_f64(&p0, &p1, nx, x0, y0, &rx, &ry, [1.0, s1]);
        assert_eq!(gp.is_some(), has_simd);
        if let Some(got) = gp {
            let exp = scalar_sep7_gather(&p0, nx, x0, y0, &rx, &ry)
                + scalar_sep7_gather(&p1, nx, x0, y0, &rx, &ry) * s1;
            assert!((got - exp).norm() <= 1e-14 * exp.norm().max(1.0));
        }
    }

    #[test]
    fn separable_7_4pol_simd_matches_scalar() {
        let has_simd = host_has_simd_for_tests();
        let (nx, x0, y0, rx, ry, base) = separable_7_fixture();
        let vals = [
            Complex64::new(0.75, -0.35),
            Complex64::new(-0.5, 0.0),
            Complex64::new(0.0, 0.0),
            Complex64::new(-0.25, 0.9),
        ];
        let psf_vals = [0.8_f64, 0.0, -0.4, 0.25];
        let (s1, s2) = (-0.25_f64, 0.0625_f64);

        let mut s4: [Vec<Complex64>; 4] = std::array::from_fn(|_| base.clone());
        let s4_ref: [Vec<Complex64>; 4] = std::array::from_fn(|p| {
            let mut g = base.clone();
            scalar_sep7_spread(&mut g, nx, x0, y0, &rx, &ry, vals[p]);
            g
        });
        let [s4_0, s4_1, s4_2, s4_3] = &mut s4;
        assert_eq!(
            try_spread_separable_7_4pol_single_f64(
                [s4_0, s4_1, s4_2, s4_3],
                nx,
                x0,
                y0,
                &rx,
                &ry,
                vals,
            ),
            has_simd
        );
        if has_simd {
            for p in 0..4 {
                assert!(max_rel_diff(&s4[p], &s4_ref[p]) <= 1e-14);
            }
        }

        let mut p4: [[Vec<Complex64>; 2]; 4] =
            std::array::from_fn(|_| [base.clone(), base.clone()]);
        let [p4_0, p4_1, p4_2, p4_3] = &mut p4;
        let ([p4_00, p4_01], [p4_10, p4_11], [p4_20, p4_21], [p4_30, p4_31]) =
            (p4_0, p4_1, p4_2, p4_3);
        assert_eq!(
            try_spread_separable_7_4pol_pair_f64(
                [
                    [p4_00, p4_01],
                    [p4_10, p4_11],
                    [p4_20, p4_21],
                    [p4_30, p4_31],
                ],
                nx,
                x0,
                y0,
                &rx,
                &ry,
                vals,
                s1,
            ),
            has_simd
        );
        let mut t4: [[Vec<Complex64>; 3]; 4] =
            std::array::from_fn(|_| [base.clone(), base.clone(), base.clone()]);
        let [t4_0, t4_1, t4_2, t4_3] = &mut t4;
        let (
            [t4_00, t4_01, t4_02],
            [t4_10, t4_11, t4_12],
            [t4_20, t4_21, t4_22],
            [t4_30, t4_31, t4_32],
        ) = (t4_0, t4_1, t4_2, t4_3);
        assert_eq!(
            try_spread_separable_7_4pol_triple_real_f64(
                [
                    [t4_00, t4_01, t4_02],
                    [t4_10, t4_11, t4_12],
                    [t4_20, t4_21, t4_22],
                    [t4_30, t4_31, t4_32],
                ],
                nx,
                x0,
                y0,
                &rx,
                &ry,
                psf_vals,
                [s1, s2],
            ),
            has_simd
        );
        let mut dp_d: [[Vec<Complex64>; 2]; 4] =
            std::array::from_fn(|_| [base.clone(), base.clone()]);
        let mut dp_p: [[Vec<Complex64>; 3]; 4] =
            std::array::from_fn(|_| [base.clone(), base.clone(), base.clone()]);
        let [dp_d0, dp_d1, dp_d2, dp_d3] = &mut dp_d;
        let [dp_p0, dp_p1, dp_p2, dp_p3] = &mut dp_p;
        let ([dd00, dd01], [dd10, dd11], [dd20, dd21], [dd30, dd31]) = (dp_d0, dp_d1, dp_d2, dp_d3);
        let ([pp00, pp01, pp02], [pp10, pp11, pp12], [pp20, pp21, pp22], [pp30, pp31, pp32]) =
            (dp_p0, dp_p1, dp_p2, dp_p3);
        assert_eq!(
            try_spread_separable_7_4pol_data_psf_2_3_f64(
                [[dd00, dd01], [dd10, dd11], [dd20, dd21], [dd30, dd31]],
                [
                    [pp00, pp01, pp02],
                    [pp10, pp11, pp12],
                    [pp20, pp21, pp22],
                    [pp30, pp31, pp32],
                ],
                nx,
                x0,
                y0,
                &rx,
                &ry,
                vals,
                psf_vals,
                s1,
                [s1, s2],
            ),
            has_simd
        );
        if has_simd {
            for p in 0..4 {
                let mut ref_d0 = base.clone();
                let mut ref_d1 = base.clone();
                scalar_sep7_spread(&mut ref_d0, nx, x0, y0, &rx, &ry, vals[p]);
                scalar_sep7_spread(&mut ref_d1, nx, x0, y0, &rx, &ry, vals[p] * s1);
                assert!(max_rel_diff(&p4[p][0], &ref_d0) <= 1e-14);
                assert!(max_rel_diff(&p4[p][1], &ref_d1) <= 1e-14);
                assert!(max_rel_diff(&dp_d[p][0], &ref_d0) <= 1e-14);
                assert!(max_rel_diff(&dp_d[p][1], &ref_d1) <= 1e-14);
                for (t, scale) in [(0usize, 1.0_f64), (1, s1), (2, s2)] {
                    let mut ref_p = base.clone();
                    scalar_sep7_spread(
                        &mut ref_p,
                        nx,
                        x0,
                        y0,
                        &rx,
                        &ry,
                        Complex64::new(psf_vals[p] * scale, 0.0),
                    );
                    assert!(max_rel_diff(&t4[p][t], &ref_p) <= 1e-14);
                    assert!(max_rel_diff(&dp_p[p][t], &ref_p) <= 1e-14);
                }
            }
        }

        let g4s = try_gather_separable_7_4pol_single_f64(
            [&s4_ref[0], &s4_ref[1], &s4_ref[2], &s4_ref[3]],
            nx,
            x0,
            y0,
            &rx,
            &ry,
        );
        assert_eq!(g4s.is_some(), has_simd);
        if let Some(got) = g4s {
            for p in 0..4 {
                let exp = scalar_sep7_gather(&s4_ref[p], nx, x0, y0, &rx, &ry);
                assert!((got[p] - exp).norm() <= 1e-14 * exp.norm().max(1.0));
            }
        }
        let g4p = try_gather_separable_7_4pol_pair_f64(
            [
                [&p4[0][0], &p4[0][1]],
                [&p4[1][0], &p4[1][1]],
                [&p4[2][0], &p4[2][1]],
                [&p4[3][0], &p4[3][1]],
            ],
            nx,
            x0,
            y0,
            &rx,
            &ry,
            [1.0, s1],
        );
        assert_eq!(g4p.is_some(), has_simd);
        if let Some(got) = g4p {
            for p in 0..4 {
                let exp = scalar_sep7_gather(&p4[p][0], nx, x0, y0, &rx, &ry)
                    + scalar_sep7_gather(&p4[p][1], nx, x0, y0, &rx, &ry) * s1;
                assert!((got[p] - exp).norm() <= 1e-14 * exp.norm().max(1.0));
            }
        }
    }
}
