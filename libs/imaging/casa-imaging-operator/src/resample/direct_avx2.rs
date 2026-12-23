// SPDX-License-Identifier: LGPL-3.0-or-later
//! Runtime-dispatched x86_64 AVX2+FMA 4-channel `locate`, `nearest`,
//! `spectral`, and zero-phase polarization scaling helpers for [`super::direct`].
//!
//! Every kernel avoids fused multiply-add contraction (`vfmadd*`) and uses
//! exact ties-away-from-zero rounding so results match portable scalar
//! IEEE-754 arithmetic bit-for-bit, including exact `.5` half-ties, `0.5 - 1 ULP`,
//! signed zero, subnormals, and ±W signs.

use std::arch::x86_64::*;

use num_complex::Complex32;

use super::direct::{Locate4, UniformBounds};
use crate::geometry::CellLocation;
use crate::weighting::SPEED_OF_LIGHT_M_PER_S;

const TRUNC_NO_EXC: i32 = _MM_FROUND_TO_ZERO | _MM_FROUND_NO_EXC;
/// Largest `f64` strictly less than `0.5` (`0.5 - 2^-54`).
///
/// For every IEEE-754 `f64` `x`, `trunc(x + copysign(HALF_MINUS_ULP, x))`
/// equals `x.round()` (ties away from zero) bit-for-bit, including `±0.0`,
/// `±(0.5 - 2^-54)`, `±(n + 0.5)`, `|x| >= 2^52`, subnormals, `±inf`, and `NaN`.
const HALF_MINUS_ULP_F64: f64 = f64::from_bits(0x3fdf_ffff_ffff_ffff);

#[inline]
pub(super) fn has_avx2_fma() -> bool {
    std::arch::is_x86_feature_detected!("avx2") && std::arch::is_x86_feature_detected!("fma")
}

/// Bit-exact 4-lane `f64::round()` (halfway ties away from zero).
#[target_feature(enable = "avx2,fma")]
#[inline]
pub(super) fn round_ties_away_pd(x: __m256d) -> __m256d {
    let sign_mask = _mm256_set1_pd(-0.0);
    let offset = _mm256_set1_pd(HALF_MINUS_ULP_F64);
    let signed_offset = _mm256_or_pd(_mm256_and_pd(x, sign_mask), offset);
    _mm256_round_pd::<TRUNC_NO_EXC>(_mm256_add_pd(x, signed_offset))
}

/// Bit-exact non-FMA AVX2 4-channel `locate` and optional `CellLocation`
/// fine-offset rounding.
#[target_feature(enable = "avx2,fma")]
#[inline]
pub(super) fn locate_4<const WITH_LOC: bool>(
    bounds: UniformBounds,
    uvw: [f64; 3],
    freqs: &[f64; 4],
    oversampling: u16,
) -> Locate4 {
    let (mut us, mut vs, mut ws) = ([0.0; 4], [0.0; 4], [0.0; 4]);
    let (mut xs, mut ys) = ([0i64; 4], [0i64; 4]);
    let (mut oxs, mut oys) = ([0u16; 4], [0u16; 4]);

    let c_v = _mm256_set1_pd(SPEED_OF_LIGHT_M_PER_S);
    // SAFETY: `freqs` holds 4 contiguous `f64` lanes; `_mm256_loadu_pd` is unaligned.
    let f_v = unsafe { _mm256_loadu_pd(freqs.as_ptr()) };
    let s = _mm256_div_pd(f_v, c_v);
    let u = _mm256_mul_pd(_mm256_set1_pd(uvw[0]), s);
    let v = _mm256_mul_pd(_mm256_set1_pd(uvw[1]), s);
    let w = _mm256_mul_pd(_mm256_set1_pd(uvw[2]), s);

    // Non-FMA mul then add and exact ties-away-from-zero rounding match scalar
    // `f64 * f64 + f64` and `f64::round()` bit-for-bit.
    let cx = _mm256_add_pd(
        _mm256_mul_pd(u, _mm256_set1_pd(bounds.sx)),
        _mm256_set1_pd(bounds.hnx),
    );
    let cy = _mm256_add_pd(
        _mm256_mul_pd(v, _mm256_set1_pd(bounds.sy)),
        _mm256_set1_pd(bounds.hny),
    );
    let rx = round_ties_away_pd(cx);
    let ry = round_ties_away_pd(cy);

    let ok_x = _mm256_and_pd(
        _mm256_cmp_pd::<_CMP_GE_OQ>(rx, _mm256_set1_pd(bounds.min_x)),
        _mm256_cmp_pd::<_CMP_LT_OQ>(rx, _mm256_set1_pd(bounds.max_x)),
    );
    let ok_y = _mm256_and_pd(
        _mm256_cmp_pd::<_CMP_GE_OQ>(ry, _mm256_set1_pd(bounds.min_y)),
        _mm256_cmp_pd::<_CMP_LT_OQ>(ry, _mm256_set1_pd(bounds.max_y)),
    );
    let ok = _mm256_and_pd(ok_x, ok_y);
    let mask = _mm256_movemask_pd(ok) as u8;

    // SAFETY: `us`, `vs`, `ws` each hold 4 writable `f64` lanes.
    unsafe {
        _mm256_storeu_pd(us.as_mut_ptr(), u);
        _mm256_storeu_pd(vs.as_mut_ptr(), v);
        _mm256_storeu_pd(ws.as_mut_ptr(), w);
    }

    if WITH_LOC && mask != 0 {
        let ov_v = _mm256_set1_pd(f64::from(oversampling));
        let fc_v = _mm256_set1_pd(f64::from(CellLocation::fine_centre(oversampling)));
        let ox = _mm256_add_pd(
            round_ties_away_pd(_mm256_mul_pd(_mm256_sub_pd(rx, cx), ov_v)),
            fc_v,
        );
        let oy = _mm256_add_pd(
            round_ties_away_pd(_mm256_mul_pd(_mm256_sub_pd(ry, cy), ov_v)),
            fc_v,
        );
        let (mut rx_a, mut ry_a, mut ox_a, mut oy_a) =
            ([0.0_f64; 4], [0.0_f64; 4], [0.0_f64; 4], [0.0_f64; 4]);
        // SAFETY: each stack buffer holds 4 writable `f64` lanes.
        unsafe {
            _mm256_storeu_pd(rx_a.as_mut_ptr(), rx);
            _mm256_storeu_pd(ry_a.as_mut_ptr(), ry);
            _mm256_storeu_pd(ox_a.as_mut_ptr(), ox);
            _mm256_storeu_pd(oy_a.as_mut_ptr(), oy);
        }
        for k in 0..4 {
            if (mask & (1u8 << k)) != 0 {
                xs[k] = rx_a[k] as i64;
                ys[k] = ry_a[k] as i64;
                oxs[k] = ox_a[k] as u16;
                oys[k] = oy_a[k] as u16;
            }
        }
    }

    Locate4 {
        mask,
        us,
        vs,
        ws,
        xs,
        ys,
        oxs,
        oys,
    }
}

/// Bit-exact non-FMA AVX2 4-lane equivalent of
/// `Basis::Taylor { reference_hz, .. }.spectral(freq_hz)`.
#[target_feature(enable = "avx2,fma")]
#[inline]
pub(super) fn spectral_4(reference_hz: f64, freqs: &[f64; 4]) -> [f32; 4] {
    let mut out = [0.0_f32; 4];
    let ref_v = _mm256_set1_pd(reference_hz);
    // SAFETY: `freqs` holds 4 readable `f64` lanes.
    let f_v = unsafe { _mm256_loadu_pd(freqs.as_ptr()) };
    let f64_v = _mm256_cvtps_pd(_mm256_cvtpd_ps(f_v));
    let s = _mm256_cvtpd_ps(_mm256_div_pd(_mm256_sub_pd(f64_v, ref_v), ref_v));
    // SAFETY: `out` holds 4 writable `f32` lanes.
    unsafe { _mm_storeu_ps(out.as_mut_ptr(), s) };
    out
}

/// Bit-exact non-FMA AVX2 4-lane `((f - first_hz) / inc_hz + 0.5).floor()`
/// range check against `0..channels`.
#[target_feature(enable = "avx2,fma")]
#[inline]
pub(super) fn nearest_4(
    first_hz: f64,
    inc_hz: f64,
    channels: u32,
    freqs: &[f64; 4],
) -> (u8, [u32; 4]) {
    let mut planes = [0u32; 4];
    let f0_v = _mm256_set1_pd(first_hz);
    let inc_v = _mm256_set1_pd(inc_hz);
    let half_v = _mm256_set1_pd(0.5);
    let zero_v = _mm256_setzero_pd();
    let ch_v = _mm256_set1_pd(f64::from(channels));
    // SAFETY: `freqs` holds 4 readable `f64` lanes.
    let f = unsafe { _mm256_loadu_pd(freqs.as_ptr()) };
    let px = _mm256_floor_pd(_mm256_add_pd(
        _mm256_div_pd(_mm256_sub_pd(f, f0_v), inc_v),
        half_v,
    ));
    let ok = _mm256_and_pd(
        _mm256_cmp_pd::<_CMP_GE_OQ>(px, zero_v),
        _mm256_cmp_pd::<_CMP_LT_OQ>(px, ch_v),
    );
    let mask = _mm256_movemask_pd(ok) as u8;
    if mask != 0 {
        let mut px_arr = [0.0_f64; 4];
        // SAFETY: `px_arr` holds 4 writable `f64` lanes.
        unsafe { _mm256_storeu_pd(px_arr.as_mut_ptr(), px) };
        for k in 0..4 {
            if (mask & (1u8 << k)) != 0 {
                planes[k] = px_arr[k] as u32;
            }
        }
    }
    (mask, planes)
}

/// Bit-exact non-FMA AVX2 zero-phase scaling for `src.len() == 4` or `2`.
#[target_feature(enable = "avx2,fma")]
#[inline]
pub(super) fn scale_values_zero_phase(
    src: &[Complex32],
    dst: &mut [Complex32],
    weight: f32,
    narrow_scale: bool,
) -> bool {
    if src.len() == 4 && dst.len() >= 4 {
        let sp = src.as_ptr().cast::<f32>();
        let dp = dst.as_mut_ptr().cast::<f32>();
        // SAFETY: `Complex32` is `#[repr(C)]` two `f32`s; `src` and `dst` hold at least 4 items (8 `f32`s).
        unsafe {
            if narrow_scale {
                let wv = _mm256_set1_ps(weight);
                _mm256_storeu_ps(dp, _mm256_mul_ps(_mm256_loadu_ps(sp), wv));
            } else {
                let wv = _mm256_set1_pd(f64::from(weight));
                let lo = _mm256_cvtps_pd(_mm_loadu_ps(sp));
                let hi = _mm256_cvtps_pd(_mm_loadu_ps(sp.add(4)));
                _mm_storeu_ps(dp, _mm256_cvtpd_ps(_mm256_mul_pd(lo, wv)));
                _mm_storeu_ps(dp.add(4), _mm256_cvtpd_ps(_mm256_mul_pd(hi, wv)));
            }
        }
        return true;
    }
    if src.len() == 2 && dst.len() >= 2 {
        let sp = src.as_ptr().cast::<f32>();
        let dp = dst.as_mut_ptr().cast::<f32>();
        // SAFETY: `Complex32` is `#[repr(C)]` two `f32`s; `src` and `dst` hold at least 2 items (4 `f32`s).
        unsafe {
            if narrow_scale {
                _mm_storeu_ps(dp, _mm_mul_ps(_mm_loadu_ps(sp), _mm_set1_ps(weight)));
            } else {
                let wv = _mm256_set1_pd(f64::from(weight));
                let v64 = _mm256_cvtps_pd(_mm_loadu_ps(sp));
                _mm_storeu_ps(dp, _mm256_cvtpd_ps(_mm256_mul_pd(v64, wv)));
            }
        }
        return true;
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_ties_away_pd_matches_f64_round_bit_for_bit() {
        if !has_avx2_fma() {
            return;
        }
        let samples = [
            0.0_f64,
            -0.0,
            f64::from_bits(1),
            -f64::from_bits(1),
            f64::MIN_POSITIVE,
            -f64::MIN_POSITIVE,
            HALF_MINUS_ULP_F64,
            -HALF_MINUS_ULP_F64,
            0.5,
            -0.5,
            f64::from_bits(0.5_f64.to_bits() + 1),
            -f64::from_bits(0.5_f64.to_bits() + 1),
            1.0 - f64::EPSILON / 2.0,
            -(1.0 - f64::EPSILON / 2.0),
            1.0,
            -1.0,
            f64::from_bits(1.5_f64.to_bits() - 1),
            -f64::from_bits(1.5_f64.to_bits() - 1),
            1.5,
            -1.5,
            2.5,
            -2.5,
            3.5,
            -3.5,
            127.5,
            -127.5,
            128.5,
            -128.5,
            (1u64 << 51) as f64,
            -((1u64 << 51) as f64),
            (1u64 << 51) as f64 + 0.5,
            -((1u64 << 51) as f64 + 0.5),
            (1u64 << 52) as f64 - 0.5,
            -((1u64 << 52) as f64 - 0.5),
            (1u64 << 52) as f64,
            -((1u64 << 52) as f64),
            (1u64 << 52) as f64 + 1.0,
            -((1u64 << 52) as f64 + 1.0),
            f64::MAX,
            f64::MIN,
            f64::INFINITY,
            f64::NEG_INFINITY,
            f64::NAN,
            -f64::NAN,
        ];
        #[target_feature(enable = "avx2,fma")]
        fn eval_chunk(chunk: [f64; 4]) -> [f64; 4] {
            let mut out = [0.0_f64; 4];
            // SAFETY: stack arrays hold 4 `f64` lanes.
            unsafe {
                let v = _mm256_loadu_pd(chunk.as_ptr());
                _mm256_storeu_pd(out.as_mut_ptr(), round_ties_away_pd(v));
            }
            out
        }
        for chunk in samples.chunks(4) {
            let mut inp = [0.0_f64; 4];
            inp[..chunk.len()].copy_from_slice(chunk);
            // SAFETY: AVX2+FMA checked above.
            let got = unsafe { eval_chunk(inp) };
            for (k, &x) in chunk.iter().enumerate() {
                let exp = x.round();
                if exp.is_nan() {
                    assert!(got[k].is_nan(), "x={x:?} got={:?}", got[k]);
                } else {
                    assert_eq!(
                        got[k].to_bits(),
                        exp.to_bits(),
                        "x={x:?} (0x{:016x}) got={:?} (0x{:016x}) exp={exp:?} (0x{:016x})",
                        x.to_bits(),
                        got[k],
                        got[k].to_bits(),
                        exp.to_bits(),
                    );
                }
            }
        }
    }
}
