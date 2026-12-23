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
mod tests;
