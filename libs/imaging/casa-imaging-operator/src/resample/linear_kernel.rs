// SPDX-License-Identifier: LGPL-3.0-or-later
//! Shared linear-cube resampling primitives (`FineCursor`, `PhaseTracker`,
//! channel flag/weight helpers, cube-slot promotion, and `const NPOL ∈ {1, 2, 4}`
//! bit-exact non-FMA NEON/AVX2/scalar interpolation and scaling).

use num_complex::{Complex32, Complex64};

use super::SpectralAxis;
use super::row_views::{RowFlags, RowWeights};
use super::weights::{WeightSlots, ZERO_WEIGHT_BITS};
use crate::weighting::SPEED_OF_LIGHT_M_PER_S;

const PHASE_RESYNC_STEPS: u32 = 64;
const PHASE_RECURRENCE_LIMIT_RAD: f64 = 1.0e4;

pub(super) struct PhaseTracker {
    resync: u32,
    step: (f64, f64),
    cur: (f64, f64),
    prev: usize,
    steps: u32,
}

impl PhaseTracker {
    #[inline]
    pub(super) fn new(shift_m: f64, f0: f64, inc: f64, n: usize) -> Self {
        let k = std::f64::consts::TAU * shift_m / SPEED_OF_LIGHT_M_PER_S;
        let mp = (k * (f0.abs() + n as f64 * inc.abs())).abs();
        let rec = shift_m != 0.0 && mp.is_finite() && mp < PHASE_RECURRENCE_LIMIT_RAD;
        let (step, resync) = if shift_m == 0.0 {
            ((1.0, 0.0), 0)
        } else if rec {
            let (s, c) = (k * inc).sin_cos();
            ((c, s), PHASE_RESYNC_STEPS)
        } else {
            ((1.0, 0.0), 1)
        };
        Self {
            resync,
            step,
            cur: (1.0, 0.0),
            prev: usize::MAX,
            steps: resync,
        }
    }

    #[inline]
    pub(super) fn phasor(&mut self, next: usize, rad: f64) -> (f64, f64) {
        if self.resync == 0 {
            return (1.0, 0.0);
        }
        let cs = if self.prev.wrapping_add(1) == next && self.steps < self.resync {
            self.steps += 1;
            let ((cr, ci), (sr, si)) = (self.cur, self.step);
            (cr * sr - ci * si, ci * sr + cr * si)
        } else {
            self.steps = 1;
            let (s, c) = rad.sin_cos();
            (c, s)
        };
        (self.cur, self.prev) = (cs, next);
        cs
    }
}

pub(super) struct FineCursor {
    pub(super) start: f64,
    pub(super) inc: f64,
    per_out: usize,
    pub(super) count: usize,
    pub(super) asc: bool,
    same: bool,
    pub(super) next: usize,
    in_p: usize,
    pub(super) plane: u32,
}

impl FineCursor {
    pub(super) fn compile(ax: &SpectralAxis, pair: [f64; 2], f0: f64) -> Option<(Self, usize)> {
        let ni = pair[1] - pair[0];
        if ni == 0.0 || !ni.is_finite() {
            return None;
        }
        let w = ax.increment_hz.abs() / ni.abs();
        let (start, inc, per_out) = if w <= 1.0 {
            let i = ax.increment_hz.abs().copysign(ni);
            (
                if i.signum() == ax.increment_hz.signum() {
                    ax.first_hz
                } else {
                    ax.last_hz()
                },
                i,
                1,
            )
        } else {
            let po = ax.fine_samples_per_plane(w, ni, pair);
            let (fa, e0, e1) = (
                ax.increment_hz.abs() / po as f64,
                ax.first_hz - ax.increment_hz / 2.0,
                ax.last_hz() + ax.increment_hz / 2.0,
            );
            let i = fa.copysign(ni);
            (
                if i > 0.0 {
                    e0.min(e1) + fa / 2.0
                } else {
                    e0.max(e1) - fa / 2.0
                },
                i,
                po,
            )
        };
        let (asc, same) = (
            inc.is_sign_positive(),
            inc.signum() == ax.increment_hz.signum(),
        );
        let mut cur = Self {
            start,
            inc,
            per_out,
            count: per_out * ax.channels as usize,
            asc,
            same,
            next: 0,
            in_p: 0,
            plane: if same { 0 } else { ax.channels - 1 },
        };
        if (asc && f0 > start) || (!asc && f0 < start) {
            cur.seek(f0, false, ax.channels);
        }
        Some((
            cur,
            if w <= 1.0 && w.is_finite() {
                ax.fine_samples_per_plane(w, ni, pair)
            } else {
                per_out
            },
        ))
    }

    #[inline]
    pub(super) fn freq(&self) -> f64 {
        self.start + self.next as f64 * self.inc
    }

    pub(super) fn seek(&mut self, tgt: f64, strict: bool, nc: u32) {
        let est = ((tgt - self.start) / self.inc).floor();
        let mut n = if est > self.next as f64 + 1.0 {
            (est as usize).saturating_sub(1).min(self.count)
        } else {
            self.next
        };
        while n < self.count {
            let f = self.start + n as f64 * self.inc;
            let past = if self.asc {
                if strict { f > tgt } else { f >= tgt }
            } else if strict {
                f < tgt
            } else {
                f <= tgt
            };
            if past {
                break;
            }
            n += 1;
        }
        if n != self.next {
            (self.next, self.in_p) = (n, n % self.per_out);
            let o = (n / self.per_out) as u32;
            self.plane = if self.same {
                o
            } else {
                nc.saturating_sub(1).saturating_sub(o)
            };
        }
    }

    #[inline]
    pub(super) fn advance(&mut self) {
        self.next += 1;
        self.in_p += 1;
        if self.in_p == self.per_out {
            self.in_p = 0;
            self.plane = if self.same {
                self.plane.wrapping_add(1)
            } else {
                self.plane.wrapping_sub(1)
            };
        }
    }
}

#[inline]
pub(super) fn ch_flagged<const NPOL: usize>(fl: RowFlags<'_>, ch: usize) -> bool {
    fl.channel_flagged::<NPOL>(ch)
}

#[inline]
pub(super) fn ch_flagged_dyn(fl: RowFlags<'_>, npol: usize, ch: usize) -> bool {
    fl.channel_any_flagged(npol, ch)
}

#[inline]
pub(super) fn nat_wt<const NPOL: usize>(ws: RowWeights<'_>, ch: usize) -> f32 {
    let w = ws.unpolarized_channel_const::<NPOL>(ch);
    if !w.is_finite() || w <= 0.0 { 0.0 } else { w }
}

#[inline]
pub(super) fn nat_wt_dyn(ws: RowWeights<'_>, npol: usize, ch: usize) -> f32 {
    let w = ws.unpolarized_channel(npol, ch);
    if !w.is_finite() || w <= 0.0 { 0.0 } else { w }
}

/// Promote a filled cube-density `DirectCache` into `cache_buf` so linear fast
/// paths run on cube passes even when isolated or edge channels were never
/// visited on pass 1 (`bits == 0` while unflagged). Uncached unflagged slots
/// are marked `f32::NAN` and `cube_slots` stays `Some(slot)` so only those
/// individual samples compute their weight on demand.
#[inline]
pub(super) fn promote_cube_slots<'a>(
    stored: Option<&'a [f32]>,
    has_density_axis: bool,
    slots: Option<WeightSlots<'a>>,
    flags: RowFlags<'_>,
    npol: usize,
    nat_len: usize,
    cache_buf: &'a mut [f32; 512],
) -> (Option<&'a [f32]>, Option<WeightSlots<'a>>) {
    match (stored, has_density_axis, slots) {
        (Some(s), _, _) => (Some(s), None),
        (
            None,
            true,
            Some(
                slot @ WeightSlots::DirectCache {
                    slots: dc,
                    filled: true,
                },
            ),
        ) if nat_len <= cache_buf.len() => {
            let mut has_missing = false;
            for (ch, cell) in dc.iter().enumerate() {
                let bits = cell.load(std::sync::atomic::Ordering::Relaxed);
                if bits == 0 {
                    if ch_flagged_dyn(flags, npol, ch) {
                        cache_buf[ch] = 0.0;
                    } else {
                        cache_buf[ch] = f32::NAN;
                        has_missing = true;
                    }
                } else if bits == ZERO_WEIGHT_BITS {
                    cache_buf[ch] = 0.0;
                } else {
                    cache_buf[ch] = f32::from_bits(bits);
                }
            }
            (Some(&cache_buf[..nat_len]), has_missing.then_some(slot))
        }
        (None, true, Some(slot @ WeightSlots::DirectCache { .. })) => (None, Some(slot)),
        _ => (None, None),
    }
}

/// Bit-exact non-FMA NEON `NPOL == 4` interpolation and scaling (`8` `f32`s =
/// 2 `float32x4_t` registers).
///
/// # Safety
/// Caller guarantees `b + 8 <= rv_all_complex_len` and `dp` points to at least
/// 8 writable `f32`s (`4` `Complex32`s).
#[cfg(target_arch = "aarch64")]
#[inline]
unsafe fn interp_and_scale_neon4<const HAS_PHASE: bool, const NARROW_SCALE: bool>(
    sp: *const f32,
    b: usize,
    (el, er, rf, wt): (bool, bool, f64, f32),
    phasor: Complex64,
    dp: *mut f32,
) {
    use std::arch::aarch64::{
        vaddq_f32, vaddq_f64, vcombine_f32, vcvt_f32_f64, vcvt_f64_f32, vdupq_n_f32, vdupq_n_f64,
        vget_high_f32, vget_low_f32, vld1q_f32, vmulq_f32, vmulq_f64, vst1_f32, vst1q_f32,
        vsubq_f32, vsubq_f64, vuzp1q_f32, vuzp2q_f32, vzip1q_f32, vzip2q_f32,
    };
    // SAFETY: Caller upholds slice bounds; NEON is mandatory on AArch64.
    unsafe {
        let (v0, v1) = if el {
            let lp = sp.add(b * 2);
            (vld1q_f32(lp), vld1q_f32(lp.add(4)))
        } else if er {
            let rp = sp.add((b + 4) * 2);
            (vld1q_f32(rp), vld1q_f32(rp.add(4)))
        } else {
            let lp = sp.add(b * 2);
            let rp = lp.add(8);
            let lf_v = vdupq_n_f32((1.0 - rf) as f32);
            let rf_v = vdupq_n_f32(rf as f32);
            (
                vaddq_f32(
                    vmulq_f32(vld1q_f32(lp), lf_v),
                    vmulq_f32(vld1q_f32(rp), rf_v),
                ),
                vaddq_f32(
                    vmulq_f32(vld1q_f32(lp.add(4)), lf_v),
                    vmulq_f32(vld1q_f32(rp.add(4)), rf_v),
                ),
            )
        };
        match (HAS_PHASE, NARROW_SCALE) {
            (false, true) => {
                let wv = vdupq_n_f32(wt);
                vst1q_f32(dp, vmulq_f32(v0, wv));
                vst1q_f32(dp.add(4), vmulq_f32(v1, wv));
            }
            (true, true) => {
                let re = vuzp1q_f32(v0, v1);
                let im = vuzp2q_f32(v0, v1);
                let sr = vdupq_n_f32(phasor.re as f32);
                let si = vdupq_n_f32(phasor.im as f32);
                let ore = vsubq_f32(vmulq_f32(re, sr), vmulq_f32(im, si));
                let oim = vaddq_f32(vmulq_f32(re, si), vmulq_f32(im, sr));
                vst1q_f32(dp, vzip1q_f32(ore, oim));
                vst1q_f32(dp.add(4), vzip2q_f32(ore, oim));
            }
            (false, false) => {
                let wv = vdupq_n_f64(f64::from(wt));
                vst1_f32(
                    dp,
                    vcvt_f32_f64(vmulq_f64(vcvt_f64_f32(vget_low_f32(v0)), wv)),
                );
                vst1_f32(
                    dp.add(2),
                    vcvt_f32_f64(vmulq_f64(vcvt_f64_f32(vget_high_f32(v0)), wv)),
                );
                vst1_f32(
                    dp.add(4),
                    vcvt_f32_f64(vmulq_f64(vcvt_f64_f32(vget_low_f32(v1)), wv)),
                );
                vst1_f32(
                    dp.add(6),
                    vcvt_f32_f64(vmulq_f64(vcvt_f64_f32(vget_high_f32(v1)), wv)),
                );
            }
            (true, false) => {
                let re = vuzp1q_f32(v0, v1);
                let im = vuzp2q_f32(v0, v1);
                let sr = vdupq_n_f64(phasor.re);
                let si = vdupq_n_f64(phasor.im);
                let re0 = vcvt_f64_f32(vget_low_f32(re));
                let im0 = vcvt_f64_f32(vget_low_f32(im));
                let ore0 = vcvt_f32_f64(vsubq_f64(vmulq_f64(re0, sr), vmulq_f64(im0, si)));
                let oim0 = vcvt_f32_f64(vaddq_f64(vmulq_f64(re0, si), vmulq_f64(im0, sr)));
                let re1 = vcvt_f64_f32(vget_high_f32(re));
                let im1 = vcvt_f64_f32(vget_high_f32(im));
                let ore1 = vcvt_f32_f64(vsubq_f64(vmulq_f64(re1, sr), vmulq_f64(im1, si)));
                let oim1 = vcvt_f32_f64(vaddq_f64(vmulq_f64(re1, si), vmulq_f64(im1, sr)));
                let ore = vcombine_f32(ore0, ore1);
                let oim = vcombine_f32(oim0, oim1);
                vst1q_f32(dp, vzip1q_f32(ore, oim));
                vst1q_f32(dp.add(4), vzip2q_f32(ore, oim));
            }
        }
    }
}

/// Bit-exact non-FMA NEON `NPOL == 2` interpolation and scaling (`4` `f32`s =
/// 1 `float32x4_t` register).
///
/// # Safety
/// Caller guarantees `b + 4 <= rv_all_complex_len` and `dp` points to at least
/// 4 writable `f32`s (`2` `Complex32`s).
#[cfg(target_arch = "aarch64")]
#[inline]
unsafe fn interp_and_scale_neon2<const HAS_PHASE: bool, const NARROW_SCALE: bool>(
    sp: *const f32,
    b: usize,
    (el, er, rf, wt): (bool, bool, f64, f32),
    phasor: Complex64,
    dp: *mut f32,
) {
    use std::arch::aarch64::{
        vaddq_f32, vaddq_f64, vcombine_f32, vcvt_f32_f64, vcvt_f64_f32, vdupq_n_f32, vdupq_n_f64,
        vget_high_f32, vget_low_f32, vld1q_f32, vmulq_f32, vmulq_f64, vst1_f32, vst1q_f32,
        vsubq_f32, vsubq_f64, vuzp1q_f32, vuzp2q_f32, vzip1q_f32,
    };
    // SAFETY: Caller upholds slice bounds; NEON is mandatory on AArch64.
    unsafe {
        let v0 = if el {
            vld1q_f32(sp.add(b * 2))
        } else if er {
            vld1q_f32(sp.add((b + 2) * 2))
        } else {
            let lp = sp.add(b * 2);
            let rp = lp.add(4);
            let lf_v = vdupq_n_f32((1.0 - rf) as f32);
            let rf_v = vdupq_n_f32(rf as f32);
            vaddq_f32(
                vmulq_f32(vld1q_f32(lp), lf_v),
                vmulq_f32(vld1q_f32(rp), rf_v),
            )
        };
        match (HAS_PHASE, NARROW_SCALE) {
            (false, true) => {
                vst1q_f32(dp, vmulq_f32(v0, vdupq_n_f32(wt)));
            }
            (true, true) => {
                let re = vuzp1q_f32(v0, v0);
                let im = vuzp2q_f32(v0, v0);
                let sr = vdupq_n_f32(phasor.re as f32);
                let si = vdupq_n_f32(phasor.im as f32);
                let ore = vsubq_f32(vmulq_f32(re, sr), vmulq_f32(im, si));
                let oim = vaddq_f32(vmulq_f32(re, si), vmulq_f32(im, sr));
                vst1q_f32(dp, vzip1q_f32(ore, oim));
            }
            (false, false) => {
                let wv = vdupq_n_f64(f64::from(wt));
                vst1_f32(
                    dp,
                    vcvt_f32_f64(vmulq_f64(vcvt_f64_f32(vget_low_f32(v0)), wv)),
                );
                vst1_f32(
                    dp.add(2),
                    vcvt_f32_f64(vmulq_f64(vcvt_f64_f32(vget_high_f32(v0)), wv)),
                );
            }
            (true, false) => {
                let re = vcvt_f64_f32(vget_low_f32(vuzp1q_f32(v0, v0)));
                let im = vcvt_f64_f32(vget_low_f32(vuzp2q_f32(v0, v0)));
                let sr = vdupq_n_f64(phasor.re);
                let si = vdupq_n_f64(phasor.im);
                let ore = vcvt_f32_f64(vsubq_f64(vmulq_f64(re, sr), vmulq_f64(im, si)));
                let oim = vcvt_f32_f64(vaddq_f64(vmulq_f64(re, si), vmulq_f64(im, sr)));
                vst1q_f32(
                    dp,
                    vzip1q_f32(vcombine_f32(ore, ore), vcombine_f32(oim, oim)),
                );
            }
        }
    }
}

/// Bit-exact non-FMA x86_64 AVX2 `NPOL == 4` interpolation and scaling (`8` `f32`s = 1 `__m256`).
///
/// # Safety
/// Caller guarantees `b + 8 <= rv_all_complex_len`, `dp` points to at least 8
/// writable `f32`s (`4` `Complex32`s), and the host CPU supports AVX2 and FMA.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2,fma")]
#[inline]
unsafe fn interp_and_scale_avx2_4<const HAS_PHASE: bool, const NARROW_SCALE: bool>(
    sp: *const f32,
    b: usize,
    (el, er, rf, wt): (bool, bool, f64, f32),
    phasor: Complex64,
    dp: *mut f32,
) {
    use std::arch::x86_64::*;

    // SAFETY: caller upholds slice bounds (`b + 8` Complex32 = 16 f32s; `dp` holds 8 f32s).
    let v = unsafe {
        if el {
            _mm256_loadu_ps(sp.add(b * 2))
        } else if er {
            _mm256_loadu_ps(sp.add((b + 4) * 2))
        } else {
            let lp = sp.add(b * 2);
            let rp = lp.add(8);
            let lf_v = _mm256_set1_ps((1.0 - rf) as f32);
            let rf_v = _mm256_set1_ps(rf as f32);
            _mm256_add_ps(
                _mm256_mul_ps(_mm256_loadu_ps(lp), lf_v),
                _mm256_mul_ps(_mm256_loadu_ps(rp), rf_v),
            )
        }
    };
    match (HAS_PHASE, NARROW_SCALE) {
        (false, true) => {
            let out = _mm256_mul_ps(v, _mm256_set1_ps(wt));
            // SAFETY: `dp` holds 8 writable `f32`s.
            unsafe { _mm256_storeu_ps(dp, out) };
        }
        (true, true) => {
            let sr = _mm256_set1_ps(phasor.re as f32);
            let si = _mm256_set1_ps(phasor.im as f32);
            let v_swap = _mm256_permute_ps::<0b10_11_00_01>(v);
            let out = _mm256_addsub_ps(_mm256_mul_ps(v, sr), _mm256_mul_ps(v_swap, si));
            // SAFETY: `dp` holds 8 writable `f32`s.
            unsafe { _mm256_storeu_ps(dp, out) };
        }
        (false, false) => {
            let wv = _mm256_set1_pd(f64::from(wt));
            let lo = _mm256_cvtps_pd(_mm256_castps256_ps128(v));
            let hi = _mm256_cvtps_pd(_mm256_extractf128_ps::<1>(v));
            let lo_out = _mm256_cvtpd_ps(_mm256_mul_pd(lo, wv));
            let hi_out = _mm256_cvtpd_ps(_mm256_mul_pd(hi, wv));
            // SAFETY: `dp` holds 8 writable `f32`s.
            unsafe {
                _mm_storeu_ps(dp, lo_out);
                _mm_storeu_ps(dp.add(4), hi_out);
            }
        }
        (true, false) => {
            let sr = _mm256_set1_pd(phasor.re);
            let si = _mm256_set1_pd(phasor.im);
            let lo = _mm256_cvtps_pd(_mm256_castps256_ps128(v));
            let hi = _mm256_cvtps_pd(_mm256_extractf128_ps::<1>(v));
            let lo_out = _mm256_cvtpd_ps(_mm256_addsub_pd(
                _mm256_mul_pd(lo, sr),
                _mm256_mul_pd(_mm256_permute_pd::<0b0101>(lo), si),
            ));
            let hi_out = _mm256_cvtpd_ps(_mm256_addsub_pd(
                _mm256_mul_pd(hi, sr),
                _mm256_mul_pd(_mm256_permute_pd::<0b0101>(hi), si),
            ));
            // SAFETY: `dp` holds 8 writable `f32`s.
            unsafe {
                _mm_storeu_ps(dp, lo_out);
                _mm_storeu_ps(dp.add(4), hi_out);
            }
        }
    }
}

/// Bit-exact non-FMA x86_64 AVX2 `NPOL == 2` interpolation and scaling (`4` `f32`s = 1 `__m128`).
///
/// # Safety
/// Caller guarantees `b + 4 <= rv_all_complex_len`, `dp` points to at least 4
/// writable `f32`s (`2` `Complex32`s), and the host CPU supports AVX2 and FMA.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2,fma")]
#[inline]
unsafe fn interp_and_scale_avx2_2<const HAS_PHASE: bool, const NARROW_SCALE: bool>(
    sp: *const f32,
    b: usize,
    (el, er, rf, wt): (bool, bool, f64, f32),
    phasor: Complex64,
    dp: *mut f32,
) {
    use std::arch::x86_64::*;

    // SAFETY: caller upholds slice bounds (`b + 4` Complex32 = 8 f32s; `dp` holds 4 f32s).
    let v0 = unsafe {
        if el {
            _mm_loadu_ps(sp.add(b * 2))
        } else if er {
            _mm_loadu_ps(sp.add((b + 2) * 2))
        } else {
            let lp = sp.add(b * 2);
            let rp = lp.add(4);
            let lf_v = _mm_set1_ps((1.0 - rf) as f32);
            let rf_v = _mm_set1_ps(rf as f32);
            _mm_add_ps(
                _mm_mul_ps(_mm_loadu_ps(lp), lf_v),
                _mm_mul_ps(_mm_loadu_ps(rp), rf_v),
            )
        }
    };
    let out = match (HAS_PHASE, NARROW_SCALE) {
        (false, true) => _mm_mul_ps(v0, _mm_set1_ps(wt)),
        (true, true) => {
            let sr = _mm_set1_ps(phasor.re as f32);
            let si = _mm_set1_ps(phasor.im as f32);
            let v_swap = _mm_permute_ps::<0b10_11_00_01>(v0);
            _mm_addsub_ps(_mm_mul_ps(v0, sr), _mm_mul_ps(v_swap, si))
        }
        (false, false) => {
            let wv = _mm256_set1_pd(f64::from(wt));
            _mm256_cvtpd_ps(_mm256_mul_pd(_mm256_cvtps_pd(v0), wv))
        }
        (true, false) => {
            let sr = _mm256_set1_pd(phasor.re);
            let si = _mm256_set1_pd(phasor.im);
            let v64 = _mm256_cvtps_pd(v0);
            _mm256_cvtpd_ps(_mm256_addsub_pd(
                _mm256_mul_pd(v64, sr),
                _mm256_mul_pd(_mm256_permute_pd::<0b0101>(v64), si),
            ))
        }
    };
    // SAFETY: `dp` holds 4 writable `f32`s.
    unsafe { _mm_storeu_ps(dp, out) };
}

/// Bit-exact non-FMA x86_64 AVX2 `NPOL == 1` interpolation and scaling (`2` `f32`s).
///
/// # Safety
/// Caller guarantees `b + 2 <= rv_all_complex_len`, `dp` points to at least 2
/// writable `f32`s (`1` `Complex32`), and the host CPU supports AVX2 and FMA.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2,fma")]
#[inline]
unsafe fn interp_and_scale_avx2_1<const HAS_PHASE: bool, const NARROW_SCALE: bool>(
    sp: *const f32,
    b: usize,
    (el, er, rf, wt): (bool, bool, f64, f32),
    phasor: Complex64,
    dp: *mut f32,
) {
    use std::arch::x86_64::*;

    // SAFETY: caller upholds slice bounds (`b + 2` Complex32 = 4 f32s; `dp` holds 2 f32s).
    let v0 = unsafe {
        if el {
            _mm_castsi128_ps(_mm_loadu_si64(sp.add(b * 2).cast::<u8>()))
        } else if er {
            _mm_castsi128_ps(_mm_loadu_si64(sp.add((b + 1) * 2).cast::<u8>()))
        } else {
            let lp = sp.add(b * 2);
            let rp = lp.add(2);
            let lv = _mm_castsi128_ps(_mm_loadu_si64(lp.cast::<u8>()));
            let rv = _mm_castsi128_ps(_mm_loadu_si64(rp.cast::<u8>()));
            _mm_add_ps(
                _mm_mul_ps(lv, _mm_set1_ps((1.0 - rf) as f32)),
                _mm_mul_ps(rv, _mm_set1_ps(rf as f32)),
            )
        }
    };
    let out = match (HAS_PHASE, NARROW_SCALE) {
        (false, true) => _mm_mul_ps(v0, _mm_set1_ps(wt)),
        (true, true) => {
            let sr = _mm_set1_ps(phasor.re as f32);
            let si = _mm_set1_ps(phasor.im as f32);
            let v_swap = _mm_permute_ps::<0b10_11_00_01>(v0);
            _mm_addsub_ps(_mm_mul_ps(v0, sr), _mm_mul_ps(v_swap, si))
        }
        (false, false) => {
            let wv = _mm_set1_pd(f64::from(wt));
            _mm_cvtpd_ps(_mm_mul_pd(_mm_cvtps_pd(v0), wv))
        }
        (true, false) => {
            let sr = _mm_set1_pd(phasor.re);
            let si = _mm_set1_pd(phasor.im);
            let v64 = _mm_cvtps_pd(v0);
            _mm_cvtpd_ps(_mm_addsub_pd(
                _mm_mul_pd(v64, sr),
                _mm_mul_pd(_mm_permute_pd::<0b01>(v64), si),
            ))
        }
    };
    // SAFETY: `dp` holds 2 writable `f32`s (`8` bytes).
    unsafe { _mm_storeu_si64(dp.cast::<u8>(), _mm_castps_si128(out)) };
}

/// Interpolate `NPOL ∈ {1, 2, 4}` complex polarizations linearly between
/// channels `left` (`b = left * NPOL`) and `left + 1`, then multiply by `wt`
/// (or `phasor` when `HAS_PHASE`) in `f32` (`NARROW_SCALE`) or `f64`
/// (`!NARROW_SCALE`), bit-exact with the scalar resampler.
#[inline]
pub(super) fn interp_and_scale<
    const NPOL: usize,
    const HAS_PHASE: bool,
    const NARROW_SCALE: bool,
>(
    rv_all: &[Complex32],
    b: usize,
    (el, er, rf, wt): (bool, bool, f64, f32),
    phasor: Complex64,
    out: &mut [Complex32; NPOL],
) {
    debug_assert!(b + 2 * NPOL <= rv_all.len());
    #[cfg(target_arch = "x86_64")]
    if std::arch::is_x86_feature_detected!("avx2") && std::arch::is_x86_feature_detected!("fma") {
        let sp = rv_all.as_ptr().cast::<f32>();
        let dp = out.as_mut_ptr().cast::<f32>();
        if NPOL == 4 {
            // SAFETY: `b + 8 <= rv_all.len()`, `out` has 4 `Complex32`s, AVX2+FMA checked above.
            unsafe {
                interp_and_scale_avx2_4::<HAS_PHASE, NARROW_SCALE>(
                    sp,
                    b,
                    (el, er, rf, wt),
                    phasor,
                    dp,
                );
            }
            return;
        }
        if NPOL == 2 {
            // SAFETY: `b + 4 <= rv_all.len()`, `out` has 2 `Complex32`s, AVX2+FMA checked above.
            unsafe {
                interp_and_scale_avx2_2::<HAS_PHASE, NARROW_SCALE>(
                    sp,
                    b,
                    (el, er, rf, wt),
                    phasor,
                    dp,
                );
            }
            return;
        }
        if NPOL == 1 {
            // SAFETY: `b + 2 <= rv_all.len()`, `out` has 1 `Complex32`, AVX2+FMA checked above.
            unsafe {
                interp_and_scale_avx2_1::<HAS_PHASE, NARROW_SCALE>(
                    sp,
                    b,
                    (el, er, rf, wt),
                    phasor,
                    dp,
                );
            }
            return;
        }
    }
    #[cfg(target_arch = "aarch64")]
    {
        if NPOL == 4 {
            // SAFETY: `Complex32` is `#[repr(C)]` two `f32`s; `b + 8 <= rv_all.len()`
            // and `out` has 4 `Complex32`s (`8` `f32`s).
            unsafe {
                interp_and_scale_neon4::<HAS_PHASE, NARROW_SCALE>(
                    rv_all.as_ptr().cast::<f32>(),
                    b,
                    (el, er, rf, wt),
                    phasor,
                    out.as_mut_ptr().cast::<f32>(),
                );
            }
            return;
        }
        if NPOL == 2 {
            // SAFETY: `Complex32` is `#[repr(C)]` two `f32`s; `b + 4 <= rv_all.len()`
            // and `out` has 2 `Complex32`s (`4` `f32`s).
            unsafe {
                interp_and_scale_neon2::<HAS_PHASE, NARROW_SCALE>(
                    rv_all.as_ptr().cast::<f32>(),
                    b,
                    (el, er, rf, wt),
                    phasor,
                    out.as_mut_ptr().cast::<f32>(),
                );
            }
            return;
        }
    }
    let (lf, rff) = ((1.0 - rf) as f32, rf as f32);
    let sc = Complex32::new(phasor.re as f32, phasor.im as f32);
    let w64 = f64::from(wt);
    for (p, dst) in out.iter_mut().enumerate() {
        let v = if el {
            rv_all[b + p]
        } else if er {
            rv_all[b + NPOL + p]
        } else {
            rv_all[b + p] * lf + rv_all[b + NPOL + p] * rff
        };
        *dst = match (HAS_PHASE, NARROW_SCALE) {
            (false, true) => Complex32::new(v.re * wt, v.im * wt),
            (true, true) => v * sc,
            (false, false) => Complex32::new(
                (f64::from(v.re) * w64) as f32,
                (f64::from(v.im) * w64) as f32,
            ),
            (true, false) => {
                let z = Complex64::new(f64::from(v.re), f64::from(v.im)) * phasor;
                Complex32::new(z.re as f32, z.im as f32)
            }
        };
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scalar_oracle(
        rv_all: &[Complex32],
        npol: usize,
        b: usize,
        (el, er, rf, wt): (bool, bool, f64, f32),
        phasor: Complex64,
        has_phase: bool,
        narrow_scale: bool,
    ) -> Vec<Complex32> {
        let (lf, rff) = ((1.0 - rf) as f32, rf as f32);
        let sc = Complex32::new(phasor.re as f32, phasor.im as f32);
        let w64 = f64::from(wt);
        (0..npol)
            .map(|p| {
                let v = if el {
                    rv_all[b + p]
                } else if er {
                    rv_all[b + npol + p]
                } else {
                    rv_all[b + p] * lf + rv_all[b + npol + p] * rff
                };
                match (has_phase, narrow_scale) {
                    (false, true) => Complex32::new(v.re * wt, v.im * wt),
                    (true, true) => v * sc,
                    (false, false) => Complex32::new(
                        (f64::from(v.re) * w64) as f32,
                        (f64::from(v.im) * w64) as f32,
                    ),
                    (true, false) => {
                        let z = Complex64::new(f64::from(v.re), f64::from(v.im)) * phasor;
                        Complex32::new(z.re as f32, z.im as f32)
                    }
                }
            })
            .collect()
    }

    fn check_npol<const NPOL: usize>() {
        let mut rv: Vec<Complex32> = (0..6 * NPOL)
            .map(|i| {
                Complex32::new(
                    (i as f32 * 0.37).sin() * 3.5,
                    -(i as f32 * 0.29).cos() * 2.1,
                )
            })
            .collect();
        rv[0] = Complex32::new(f32::from_bits(1), -0.0);
        rv[NPOL] = Complex32::new(1.0e-38, -1.0e-38);
        // Include inputs where FMA contraction would differ from non-contracted
        // mul + add (`1 + 2^-12` squared cancels leading bits) and exact `.5` ties.
        if rv.len() >= 4 * NPOL {
            rv[2 * NPOL] = Complex32::new(1.0 + f32::from_bits(0x3980_0000), -0.5);
            rv[3 * NPOL] = Complex32::new(-(1.0 + f32::from_bits(0x3980_0000)), 0.5);
        }
        let cases = [
            (true, false, 0.0, 1.375_f32, 0.0_f64),
            (false, true, 1.0, 0.625_f32, 0.73_f64),
            (false, false, 0.5, 1.0_f32, 0.0_f64),
            (false, false, 0.5, -0.0_f32, -std::f64::consts::FRAC_PI_2),
            (false, false, 0.3125, 2.125_f32, -1.17_f64),
            (false, false, 0.777, 1.0e-12_f32, 2.5_f64),
            (false, false, 1.0 / 3.0, 1.0 + 2.0_f32.powi(-12), 1.0 / 7.0),
        ];
        for (el, er, rf, wt, phase) in cases {
            let phasor = Complex64::from_polar(f64::from(wt), phase);
            for b in [0, NPOL, 2 * NPOL] {
                let mut out = [Complex32::default(); NPOL];
                interp_and_scale::<NPOL, false, false>(&rv, b, (el, er, rf, wt), phasor, &mut out);
                assert_bits(
                    &out,
                    &scalar_oracle(&rv, NPOL, b, (el, er, rf, wt), phasor, false, false),
                );

                interp_and_scale::<NPOL, false, true>(&rv, b, (el, er, rf, wt), phasor, &mut out);
                assert_bits(
                    &out,
                    &scalar_oracle(&rv, NPOL, b, (el, er, rf, wt), phasor, false, true),
                );

                interp_and_scale::<NPOL, true, false>(&rv, b, (el, er, rf, wt), phasor, &mut out);
                assert_bits(
                    &out,
                    &scalar_oracle(&rv, NPOL, b, (el, er, rf, wt), phasor, true, false),
                );

                interp_and_scale::<NPOL, true, true>(&rv, b, (el, er, rf, wt), phasor, &mut out);
                assert_bits(
                    &out,
                    &scalar_oracle(&rv, NPOL, b, (el, er, rf, wt), phasor, true, true),
                );
            }
        }
    }

    fn assert_bits(got: &[Complex32], exp: &[Complex32]) {
        assert_eq!(got.len(), exp.len());
        for (a, b) in got.iter().zip(exp) {
            assert_eq!(
                (a.re.to_bits(), a.im.to_bits()),
                (b.re.to_bits(), b.im.to_bits())
            );
        }
    }

    #[test]
    fn interp_and_scale_matches_scalar_bitwise_for_npol_1_2_4() {
        check_npol::<1>();
        check_npol::<2>();
        check_npol::<4>();
    }

    #[test]
    fn nat_wt_handles_npol_1_no_overflow_and_invalid_weights() {
        let ws1 = RowWeights::Full(&[f32::MAX, -1.0, 0.0, f32::NAN, 1.5]);
        assert_eq!(nat_wt::<1>(ws1, 0).to_bits(), f32::MAX.to_bits());
        assert_eq!(nat_wt::<1>(ws1, 1), 0.0);
        assert_eq!(nat_wt::<1>(ws1, 2), 0.0);
        assert_eq!(nat_wt::<1>(ws1, 3), 0.0);
        assert_eq!(nat_wt::<1>(ws1, 4), 1.5);

        let ws2 = RowWeights::Full(&[1.0, 3.0, f32::NAN, 2.0]);
        assert_eq!(nat_wt::<2>(ws2, 0), 2.0);
        assert_eq!(nat_wt::<2>(ws2, 1), 0.0);

        let ws4 = RowWeights::Full(&[2.0, 99.0, 99.0, 6.0, -4.0, 1.0, 1.0, 4.0]);
        assert_eq!(nat_wt::<4>(ws4, 0), 4.0);
        assert_eq!(nat_wt::<4>(ws4, 1), 0.0);
    }
}
