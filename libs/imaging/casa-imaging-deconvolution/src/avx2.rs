// SPDX-License-Identifier: LGPL-3.0-or-later
//! Runtime-dispatched x86_64 AVX2 `f64x4` inner loops for patch subtraction
//! and extrema tracking.
//!
//! Every kernel avoids fused multiply-add instructions (`vfmadd*`/`vfnmadd*`)
//! so results match portable IEEE-754 scalar arithmetic bit-for-bit, including
//! NaN handling and signed-zero semantics used by casacore tie-breaking.

use std::arch::x86_64::*;

#[inline]
pub(crate) fn has_avx2_fma() -> bool {
    std::arch::is_x86_feature_detected!("avx2") && std::arch::is_x86_feature_detected!("fma")
}

#[inline(always)]
fn mask4_bits(sup: &[bool], i: usize) -> u32 {
    u32::from_ne_bytes([
        u8::from(sup[i]),
        u8::from(sup[i + 1]),
        u8::from(sup[i + 2]),
        u8::from(sup[i + 3]),
    ])
}

#[target_feature(enable = "avx2,fma")]
#[inline]
fn mask4_pd(bits: u32) -> __m256d {
    let bytes = _mm_cvtsi32_si128(bits as i32);
    let ints = _mm256_cvtepu8_epi64(bytes);
    _mm256_castsi256_pd(_mm256_slli_epi64::<63>(ints))
}

#[target_feature(enable = "avx2,fma")]
#[inline]
fn update_minmax_f64x4(val: __m256d, vmax: &mut __m256d, vmin: &mut __m256d) {
    // Intel `VMAXPD(src1, src2)` returns `(src1 > src2) ? src1 : src2`, matching
    // strict `if val > *mx` for NaN and signed zero; `VMINPD` matches `<`.
    *vmax = _mm256_max_pd(val, *vmax);
    *vmin = _mm256_min_pd(val, *vmin);
}

#[target_feature(enable = "avx2,fma")]
#[inline]
fn update_minmax_masked_f64x4(
    val: __m256d,
    sup_mask: __m256d,
    neg_inf: __m256d,
    pos_inf: __m256d,
    vmax: &mut __m256d,
    vmin: &mut __m256d,
) {
    let max_cand = _mm256_blendv_pd(neg_inf, val, sup_mask);
    let min_cand = _mm256_blendv_pd(pos_inf, val, sup_mask);
    *vmax = _mm256_max_pd(max_cand, *vmax);
    *vmin = _mm256_min_pd(min_cand, *vmin);
}

#[target_feature(enable = "avx2,fma")]
#[inline]
fn fold_minmax_f64x4(vmax: __m256d, vmin: __m256d, mx: &mut f64, mn: &mut f64) {
    let mut hi = [0.0_f64; 4];
    let mut lo = [0.0_f64; 4];
    // SAFETY: stack buffers hold 4 writable `f64` lanes.
    unsafe {
        _mm256_storeu_pd(hi.as_mut_ptr(), vmax);
        _mm256_storeu_pd(lo.as_mut_ptr(), vmin);
    }
    for h in hi {
        if h > *mx {
            *mx = h;
        }
    }
    for l in lo {
        if l < *mn {
            *mn = l;
        }
    }
}

#[inline(always)]
fn fold_scalar_minmax(value: f64, mx: &mut f64, mn: &mut f64) {
    if value > *mx {
        *mx = value;
    }
    if value < *mn {
        *mn = value;
    }
}

/// Subtract `s0 * k0` from `dst` using non-FMA AVX2 `f64x4`.
#[target_feature(enable = "avx2,fma")]
pub(crate) fn sub1_f64(dst: &mut [f64], k0: &[f64], s0: f64) {
    let len = dst.len();
    assert!(k0.len() >= len);
    let dp = dst.as_mut_ptr();
    let kp0 = k0.as_ptr();
    let vs0 = _mm256_set1_pd(s0);
    let mut i = 0;
    while i + 8 <= len {
        // SAFETY: `i + 8 <= len` and slice lengths asserted above.
        unsafe {
            let d0 = _mm256_loadu_pd(dp.add(i));
            let a0 = _mm256_loadu_pd(kp0.add(i));
            let d1 = _mm256_loadu_pd(dp.add(i + 4));
            let a1 = _mm256_loadu_pd(kp0.add(i + 4));
            _mm256_storeu_pd(dp.add(i), _mm256_sub_pd(d0, _mm256_mul_pd(vs0, a0)));
            _mm256_storeu_pd(dp.add(i + 4), _mm256_sub_pd(d1, _mm256_mul_pd(vs0, a1)));
        }
        i += 8;
    }
    if i + 4 <= len {
        // SAFETY: `i + 4 <= len` and slice lengths asserted above.
        unsafe {
            let d0 = _mm256_loadu_pd(dp.add(i));
            let a0 = _mm256_loadu_pd(kp0.add(i));
            _mm256_storeu_pd(dp.add(i), _mm256_sub_pd(d0, _mm256_mul_pd(vs0, a0)));
        }
        i += 4;
    }
    while i < len {
        dst[i] -= s0 * k0[i];
        i += 1;
    }
}

/// Subtract `s0 * k0` then `s1 * k1` from `dst` using non-FMA AVX2 `f64x4`.
#[target_feature(enable = "avx2,fma")]
pub(crate) fn sub2_f64(dst: &mut [f64], k0: &[f64], s0: f64, k1: &[f64], s1: f64) {
    let len = dst.len();
    assert!(k0.len() >= len && k1.len() >= len);
    let dp = dst.as_mut_ptr();
    let kp0 = k0.as_ptr();
    let kp1 = k1.as_ptr();
    let vs0 = _mm256_set1_pd(s0);
    let vs1 = _mm256_set1_pd(s1);
    let mut i = 0;
    while i + 4 <= len {
        // SAFETY: `i + 4 <= len` and slice lengths asserted above.
        unsafe {
            let d = _mm256_loadu_pd(dp.add(i));
            let a = _mm256_loadu_pd(kp0.add(i));
            let b = _mm256_loadu_pd(kp1.add(i));
            let out = _mm256_sub_pd(
                _mm256_sub_pd(d, _mm256_mul_pd(vs0, a)),
                _mm256_mul_pd(vs1, b),
            );
            _mm256_storeu_pd(dp.add(i), out);
        }
        i += 4;
    }
    while i < len {
        dst[i] = dst[i] - s0 * k0[i] - s1 * k1[i];
        i += 1;
    }
}

/// Subtract `s0 * k0`, `s1 * k1`, then `s2 * k2` from `dst` using non-FMA AVX2 `f64x4`.
#[target_feature(enable = "avx2,fma")]
pub(crate) fn sub3_f64(
    dst: &mut [f64],
    k0: &[f64],
    s0: f64,
    k1: &[f64],
    s1: f64,
    k2: &[f64],
    s2: f64,
) {
    let len = dst.len();
    assert!(k0.len() >= len && k1.len() >= len && k2.len() >= len);
    let dp = dst.as_mut_ptr();
    let kp0 = k0.as_ptr();
    let kp1 = k1.as_ptr();
    let kp2 = k2.as_ptr();
    let vs0 = _mm256_set1_pd(s0);
    let vs1 = _mm256_set1_pd(s1);
    let vs2 = _mm256_set1_pd(s2);
    let mut i = 0;
    while i + 4 <= len {
        // SAFETY: `i + 4 <= len` and slice lengths asserted above.
        unsafe {
            let d = _mm256_loadu_pd(dp.add(i));
            let a = _mm256_loadu_pd(kp0.add(i));
            let b = _mm256_loadu_pd(kp1.add(i));
            let c = _mm256_loadu_pd(kp2.add(i));
            let out = _mm256_sub_pd(
                _mm256_sub_pd(
                    _mm256_sub_pd(d, _mm256_mul_pd(vs0, a)),
                    _mm256_mul_pd(vs1, b),
                ),
                _mm256_mul_pd(vs2, c),
            );
            _mm256_storeu_pd(dp.add(i), out);
        }
        i += 4;
    }
    while i < len {
        dst[i] = dst[i] - s0 * k0[i] - s1 * k1[i] - s2 * k2[i];
        i += 1;
    }
}

/// Subtract `s0 * k0` from `dst` and track exact unmasked min/max.
#[target_feature(enable = "avx2,fma")]
pub(crate) fn sub1_minmax_unmasked_f64(
    dst: &mut [f64],
    k0: &[f64],
    s0: f64,
    mx: &mut f64,
    mn: &mut f64,
) {
    let len = dst.len();
    assert!(k0.len() >= len);
    let dp = dst.as_mut_ptr();
    let kp0 = k0.as_ptr();
    let vs0 = _mm256_set1_pd(s0);
    let (mut vmax, mut vmin) = (_mm256_set1_pd(*mx), _mm256_set1_pd(*mn));
    let mut i = 0;
    while i + 4 <= len {
        // SAFETY: `i + 4 <= len` and slice lengths asserted above.
        unsafe {
            let val = _mm256_sub_pd(
                _mm256_loadu_pd(dp.add(i)),
                _mm256_mul_pd(vs0, _mm256_loadu_pd(kp0.add(i))),
            );
            _mm256_storeu_pd(dp.add(i), val);
            update_minmax_f64x4(val, &mut vmax, &mut vmin);
        }
        i += 4;
    }
    fold_minmax_f64x4(vmax, vmin, mx, mn);
    while i < len {
        let val = dst[i] - s0 * k0[i];
        dst[i] = val;
        fold_scalar_minmax(val, mx, mn);
        i += 1;
    }
}

/// Subtract `s0 * k0` then `s1 * k1` from `dst` and track exact unmasked min/max.
#[target_feature(enable = "avx2,fma")]
pub(crate) fn sub2_minmax_unmasked_f64(
    dst: &mut [f64],
    k0: &[f64],
    s0: f64,
    k1: &[f64],
    s1: f64,
    mx: &mut f64,
    mn: &mut f64,
) {
    let len = dst.len();
    assert!(k0.len() >= len && k1.len() >= len);
    let dp = dst.as_mut_ptr();
    let kp0 = k0.as_ptr();
    let kp1 = k1.as_ptr();
    let (vs0, vs1) = (_mm256_set1_pd(s0), _mm256_set1_pd(s1));
    let (mut vmax, mut vmin) = (_mm256_set1_pd(*mx), _mm256_set1_pd(*mn));
    let mut i = 0;
    while i + 4 <= len {
        // SAFETY: `i + 4 <= len` and slice lengths asserted above.
        unsafe {
            let d = _mm256_loadu_pd(dp.add(i));
            let val = _mm256_sub_pd(
                _mm256_sub_pd(d, _mm256_mul_pd(vs0, _mm256_loadu_pd(kp0.add(i)))),
                _mm256_mul_pd(vs1, _mm256_loadu_pd(kp1.add(i))),
            );
            _mm256_storeu_pd(dp.add(i), val);
            update_minmax_f64x4(val, &mut vmax, &mut vmin);
        }
        i += 4;
    }
    fold_minmax_f64x4(vmax, vmin, mx, mn);
    while i < len {
        let val = dst[i] - s0 * k0[i] - s1 * k1[i];
        dst[i] = val;
        fold_scalar_minmax(val, mx, mn);
        i += 1;
    }
}

/// Subtract `s0 * k0`, `s1 * k1`, then `s2 * k2` from `dst` and track exact unmasked min/max.
#[target_feature(enable = "avx2,fma")]
#[allow(clippy::too_many_arguments)]
pub(crate) fn sub3_minmax_unmasked_f64(
    dst: &mut [f64],
    k0: &[f64],
    s0: f64,
    k1: &[f64],
    s1: f64,
    k2: &[f64],
    s2: f64,
    mx: &mut f64,
    mn: &mut f64,
) {
    let len = dst.len();
    assert!(k0.len() >= len && k1.len() >= len && k2.len() >= len);
    let dp = dst.as_mut_ptr();
    let kp0 = k0.as_ptr();
    let kp1 = k1.as_ptr();
    let kp2 = k2.as_ptr();
    let (vs0, vs1, vs2) = (_mm256_set1_pd(s0), _mm256_set1_pd(s1), _mm256_set1_pd(s2));
    let (mut vmax, mut vmin) = (_mm256_set1_pd(*mx), _mm256_set1_pd(*mn));
    let mut i = 0;
    while i + 4 <= len {
        // SAFETY: `i + 4 <= len` and slice lengths asserted above.
        unsafe {
            let d = _mm256_loadu_pd(dp.add(i));
            let val = _mm256_sub_pd(
                _mm256_sub_pd(
                    _mm256_sub_pd(d, _mm256_mul_pd(vs0, _mm256_loadu_pd(kp0.add(i)))),
                    _mm256_mul_pd(vs1, _mm256_loadu_pd(kp1.add(i))),
                ),
                _mm256_mul_pd(vs2, _mm256_loadu_pd(kp2.add(i))),
            );
            _mm256_storeu_pd(dp.add(i), val);
            update_minmax_f64x4(val, &mut vmax, &mut vmin);
        }
        i += 4;
    }
    fold_minmax_f64x4(vmax, vmin, mx, mn);
    while i < len {
        let val = dst[i] - s0 * k0[i] - s1 * k1[i] - s2 * k2[i];
        dst[i] = val;
        fold_scalar_minmax(val, mx, mn);
        i += 1;
    }
}

/// Subtract `s0 * k0` from `dst` and track exact masked min/max.
#[target_feature(enable = "avx2,fma")]
pub(crate) fn sub1_minmax_masked_f64(
    dst: &mut [f64],
    sup: &[bool],
    k0: &[f64],
    s0: f64,
    mx: &mut f64,
    mn: &mut f64,
) {
    let len = dst.len();
    assert!(sup.len() >= len && k0.len() >= len);
    let dp = dst.as_mut_ptr();
    let kp0 = k0.as_ptr();
    let vs0 = _mm256_set1_pd(s0);
    let (mut vmax, mut vmin) = (_mm256_set1_pd(*mx), _mm256_set1_pd(*mn));
    let (neg_inf, pos_inf) = (
        _mm256_set1_pd(f64::NEG_INFINITY),
        _mm256_set1_pd(f64::INFINITY),
    );
    let mut i = 0;
    while i + 4 <= len {
        // SAFETY: `i + 4 <= len` and slice lengths asserted above.
        let val = unsafe {
            let v = _mm256_sub_pd(
                _mm256_loadu_pd(dp.add(i)),
                _mm256_mul_pd(vs0, _mm256_loadu_pd(kp0.add(i))),
            );
            _mm256_storeu_pd(dp.add(i), v);
            v
        };
        let bits = mask4_bits(sup, i);
        if bits == 0x0101_0101 {
            update_minmax_f64x4(val, &mut vmax, &mut vmin);
        } else if bits != 0 {
            update_minmax_masked_f64x4(val, mask4_pd(bits), neg_inf, pos_inf, &mut vmax, &mut vmin);
        }
        i += 4;
    }
    fold_minmax_f64x4(vmax, vmin, mx, mn);
    while i < len {
        let val = dst[i] - s0 * k0[i];
        dst[i] = val;
        if sup[i] {
            fold_scalar_minmax(val, mx, mn);
        }
        i += 1;
    }
}

/// Subtract `s0 * k0` then `s1 * k1` from `dst` and track exact masked min/max.
#[target_feature(enable = "avx2,fma")]
#[allow(clippy::too_many_arguments)]
pub(crate) fn sub2_minmax_masked_f64(
    dst: &mut [f64],
    sup: &[bool],
    k0: &[f64],
    s0: f64,
    k1: &[f64],
    s1: f64,
    mx: &mut f64,
    mn: &mut f64,
) {
    let len = dst.len();
    assert!(sup.len() >= len && k0.len() >= len && k1.len() >= len);
    let dp = dst.as_mut_ptr();
    let (kp0, kp1) = (k0.as_ptr(), k1.as_ptr());
    let (vs0, vs1) = (_mm256_set1_pd(s0), _mm256_set1_pd(s1));
    let (mut vmax, mut vmin) = (_mm256_set1_pd(*mx), _mm256_set1_pd(*mn));
    let (neg_inf, pos_inf) = (
        _mm256_set1_pd(f64::NEG_INFINITY),
        _mm256_set1_pd(f64::INFINITY),
    );
    let mut i = 0;
    while i + 4 <= len {
        // SAFETY: `i + 4 <= len` and slice lengths asserted above.
        let val = unsafe {
            let d = _mm256_loadu_pd(dp.add(i));
            let v = _mm256_sub_pd(
                _mm256_sub_pd(d, _mm256_mul_pd(vs0, _mm256_loadu_pd(kp0.add(i)))),
                _mm256_mul_pd(vs1, _mm256_loadu_pd(kp1.add(i))),
            );
            _mm256_storeu_pd(dp.add(i), v);
            v
        };
        let bits = mask4_bits(sup, i);
        if bits == 0x0101_0101 {
            update_minmax_f64x4(val, &mut vmax, &mut vmin);
        } else if bits != 0 {
            update_minmax_masked_f64x4(val, mask4_pd(bits), neg_inf, pos_inf, &mut vmax, &mut vmin);
        }
        i += 4;
    }
    fold_minmax_f64x4(vmax, vmin, mx, mn);
    while i < len {
        let val = dst[i] - s0 * k0[i] - s1 * k1[i];
        dst[i] = val;
        if sup[i] {
            fold_scalar_minmax(val, mx, mn);
        }
        i += 1;
    }
}

/// Subtract `s0 * k0`, `s1 * k1`, then `s2 * k2` from `dst` and track exact masked min/max.
#[target_feature(enable = "avx2,fma")]
#[allow(clippy::too_many_arguments)]
pub(crate) fn sub3_minmax_masked_f64(
    dst: &mut [f64],
    sup: &[bool],
    k0: &[f64],
    s0: f64,
    k1: &[f64],
    s1: f64,
    k2: &[f64],
    s2: f64,
    mx: &mut f64,
    mn: &mut f64,
) {
    let len = dst.len();
    assert!(sup.len() >= len && k0.len() >= len && k1.len() >= len && k2.len() >= len);
    let dp = dst.as_mut_ptr();
    let (kp0, kp1, kp2) = (k0.as_ptr(), k1.as_ptr(), k2.as_ptr());
    let (vs0, vs1, vs2) = (_mm256_set1_pd(s0), _mm256_set1_pd(s1), _mm256_set1_pd(s2));
    let (mut vmax, mut vmin) = (_mm256_set1_pd(*mx), _mm256_set1_pd(*mn));
    let (neg_inf, pos_inf) = (
        _mm256_set1_pd(f64::NEG_INFINITY),
        _mm256_set1_pd(f64::INFINITY),
    );
    let mut i = 0;
    while i + 4 <= len {
        // SAFETY: `i + 4 <= len` and slice lengths asserted above.
        let val = unsafe {
            let d = _mm256_loadu_pd(dp.add(i));
            let v = _mm256_sub_pd(
                _mm256_sub_pd(
                    _mm256_sub_pd(d, _mm256_mul_pd(vs0, _mm256_loadu_pd(kp0.add(i)))),
                    _mm256_mul_pd(vs1, _mm256_loadu_pd(kp1.add(i))),
                ),
                _mm256_mul_pd(vs2, _mm256_loadu_pd(kp2.add(i))),
            );
            _mm256_storeu_pd(dp.add(i), v);
            v
        };
        let bits = mask4_bits(sup, i);
        if bits == 0x0101_0101 {
            update_minmax_f64x4(val, &mut vmax, &mut vmin);
        } else if bits != 0 {
            update_minmax_masked_f64x4(val, mask4_pd(bits), neg_inf, pos_inf, &mut vmax, &mut vmin);
        }
        i += 4;
    }
    fold_minmax_f64x4(vmax, vmin, mx, mn);
    while i < len {
        let val = dst[i] - s0 * k0[i] - s1 * k1[i] - s2 * k2[i];
        dst[i] = val;
        if sup[i] {
            fold_scalar_minmax(val, mx, mn);
        }
        i += 1;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn f64_avx2_sub_and_minmax_match_scalar_bit_for_bit() {
        if !has_avx2_fma() {
            return;
        }
        let specials = [
            0.0_f64,
            -0.0,
            1.25,
            -3.5,
            f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
            1.0e-300,
            -1.0e100,
            1.0 + f64::from_bits(0x3e50_0000_0000_0000),
            -0.125,
            42.0,
            -7.75,
        ];
        let sup: Vec<bool> = (0..35).map(|i| i % 5 != 2 && i % 7 != 0).collect();
        let (s0, s1, s2) = (1.0 + f64::from_bits(0x3e50_0000_0000_0000), -0.3, 0.45);
        for len in 0..=35 {
            let mk = |off: usize| -> Vec<f64> {
                (0..len)
                    .map(|i| specials[(i * 3 + off) % specials.len()])
                    .collect()
            };
            let (base, k0, k1, k2) = (mk(0), mk(1), mk(2), mk(3));
            let ms = &sup[..len];

            let (mut g1, mut g2, mut g3) = (base.clone(), base.clone(), base.clone());
            // SAFETY: AVX2+FMA verified above.
            unsafe {
                sub1_f64(&mut g1, &k0, s0);
                sub2_f64(&mut g2, &k0, s0, &k1, s1);
                sub3_f64(&mut g3, &k0, s0, &k1, s1, &k2, s2);
            }
            for i in 0..len {
                assert_eq!(g1[i].to_bits(), (base[i] - s0 * k0[i]).to_bits());
                assert_eq!(
                    g2[i].to_bits(),
                    (base[i] - s0 * k0[i] - s1 * k1[i]).to_bits()
                );
                assert_eq!(
                    g3[i].to_bits(),
                    (base[i] - s0 * k0[i] - s1 * k1[i] - s2 * k2[i]).to_bits()
                );
            }

            let (mut u1, mut u2, mut u3) = (base.clone(), base.clone(), base.clone());
            let (mut m1, mut m2, mut m3) = (base.clone(), base.clone(), base.clone());
            let (mut ux1, mut un1) = (f64::NEG_INFINITY, f64::INFINITY);
            let (mut ux2, mut un2) = (f64::NEG_INFINITY, f64::INFINITY);
            let (mut ux3, mut un3) = (f64::NEG_INFINITY, f64::INFINITY);
            let (mut mx1, mut mn1) = (f64::NEG_INFINITY, f64::INFINITY);
            let (mut mx2, mut mn2) = (f64::NEG_INFINITY, f64::INFINITY);
            let (mut mx3, mut mn3) = (f64::NEG_INFINITY, f64::INFINITY);
            // SAFETY: AVX2+FMA verified above.
            unsafe {
                sub1_minmax_unmasked_f64(&mut u1, &k0, s0, &mut ux1, &mut un1);
                sub2_minmax_unmasked_f64(&mut u2, &k0, s0, &k1, s1, &mut ux2, &mut un2);
                sub3_minmax_unmasked_f64(&mut u3, &k0, s0, &k1, s1, &k2, s2, &mut ux3, &mut un3);
                sub1_minmax_masked_f64(&mut m1, ms, &k0, s0, &mut mx1, &mut mn1);
                sub2_minmax_masked_f64(&mut m2, ms, &k0, s0, &k1, s1, &mut mx2, &mut mn2);
                sub3_minmax_masked_f64(&mut m3, ms, &k0, s0, &k1, s1, &k2, s2, &mut mx3, &mut mn3);
            }
            let (mut eux1, mut eun1) = (f64::NEG_INFINITY, f64::INFINITY);
            let (mut eux2, mut eun2) = (f64::NEG_INFINITY, f64::INFINITY);
            let (mut eux3, mut eun3) = (f64::NEG_INFINITY, f64::INFINITY);
            let (mut emx1, mut emn1) = (f64::NEG_INFINITY, f64::INFINITY);
            let (mut emx2, mut emn2) = (f64::NEG_INFINITY, f64::INFINITY);
            let (mut emx3, mut emn3) = (f64::NEG_INFINITY, f64::INFINITY);
            for i in 0..len {
                let v1 = base[i] - s0 * k0[i];
                let v2 = v1 - s1 * k1[i];
                let v3 = v2 - s2 * k2[i];
                assert_eq!(u1[i].to_bits(), v1.to_bits());
                assert_eq!(u2[i].to_bits(), v2.to_bits());
                assert_eq!(u3[i].to_bits(), v3.to_bits());
                assert_eq!(m1[i].to_bits(), v1.to_bits());
                assert_eq!(m2[i].to_bits(), v2.to_bits());
                assert_eq!(m3[i].to_bits(), v3.to_bits());
                fold_scalar_minmax(v1, &mut eux1, &mut eun1);
                fold_scalar_minmax(v2, &mut eux2, &mut eun2);
                fold_scalar_minmax(v3, &mut eux3, &mut eun3);
                if ms[i] {
                    fold_scalar_minmax(v1, &mut emx1, &mut emn1);
                    fold_scalar_minmax(v2, &mut emx2, &mut emn2);
                    fold_scalar_minmax(v3, &mut emx3, &mut emn3);
                }
            }
            assert_eq!(
                (ux1.to_bits(), un1.to_bits()),
                (eux1.to_bits(), eun1.to_bits())
            );
            assert_eq!(
                (ux2.to_bits(), un2.to_bits()),
                (eux2.to_bits(), eun2.to_bits())
            );
            assert_eq!(
                (ux3.to_bits(), un3.to_bits()),
                (eux3.to_bits(), eun3.to_bits())
            );
            assert_eq!(
                (mx1.to_bits(), mn1.to_bits()),
                (emx1.to_bits(), emn1.to_bits())
            );
            assert_eq!(
                (mx2.to_bits(), mn2.to_bits()),
                (emx2.to_bits(), emn2.to_bits())
            );
            assert_eq!(
                (mx3.to_bits(), mn3.to_bits()),
                (emx3.to_bits(), emn3.to_bits())
            );
        }
    }
}
