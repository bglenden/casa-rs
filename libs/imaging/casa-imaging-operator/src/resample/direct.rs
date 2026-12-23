// SPDX-License-Identifier: LGPL-3.0-or-later
//! Hoisted uniform-CF direct- and nearest-sampling placement fast paths with
//! bit-exact non-FMA 4-channel `locate`, `nearest_channel`, `spectral`, and
//! scaling on AArch64 (NEON) and `x86_64` (runtime-dispatched AVX2+FMA).

use std::sync::atomic::{AtomicU32, Ordering};

use num_complex::Complex32;

use super::weights::{
    ZERO_WEIGHT_BITS, cube_channel_weight_with_plane, sample_weight, unpolarized_channel_weight,
};
use super::{
    NativeRow, PlaceStats, RowFlags, RowPlacing, Sampling, Source, SpectralAxis, SpectralResampler,
    WeightSlots,
};
use crate::convolution::{ConvolutionFunctionSet, GridEdge};
use crate::error::OperatorError;
use crate::geometry::CellLocation;
use crate::operator::MeasurementOperator;
use crate::sample::Placement;
use crate::weighting::{SPEED_OF_LIGHT_M_PER_S, WeightingGeneration};

pub(super) struct Locate4 {
    pub(super) mask: u8,
    pub(super) us: [f64; 4],
    pub(super) vs: [f64; 4],
    pub(super) ws: [f64; 4],
    pub(super) xs: [i64; 4],
    pub(super) ys: [i64; 4],
    pub(super) oxs: [u16; 4],
    pub(super) oys: [u16; 4],
}

#[derive(Clone, Copy)]
pub(super) struct UniformBounds {
    pub(super) sx: f64,
    pub(super) sy: f64,
    pub(super) hnx: f64,
    pub(super) hny: f64,
    pub(super) min_x: f64,
    pub(super) max_x: f64,
    pub(super) min_y: f64,
    pub(super) max_y: f64,
}

impl UniformBounds {
    pub(super) fn from_grid(
        dims: [usize; 2],
        [sx, sy]: [f64; 2],
        [hx, hy]: [u16; 2],
    ) -> Option<Self> {
        let (hx, hy) = (usize::from(hx), usize::from(hy));
        if hx >= dims[0] || hy >= dims[1] {
            return None;
        }
        Some(Self {
            sx,
            sy,
            hnx: (dims[0] / 2) as f64,
            hny: (dims[1] / 2) as f64,
            min_x: hx as f64,
            max_x: (dims[0] - hx) as f64,
            min_y: hy as f64,
            max_y: (dims[1] - hy) as f64,
        })
    }

    pub(super) fn from_i64(dims: [i64; 2], [sx, sy]: [f64; 2], [hx, hy]: [i64; 2]) -> Self {
        Self {
            sx,
            sy,
            hnx: (dims[0] / 2) as f64,
            hny: (dims[1] / 2) as f64,
            min_x: hx as f64,
            max_x: (dims[0] - hx) as f64,
            min_y: hy as f64,
            max_y: (dims[1] - hy) as f64,
        }
    }

    #[inline]
    pub(super) fn locate_one(self, uvw: [f64; 3], freq_hz: f64) -> Option<(f64, f64, f64)> {
        self.locate_one_xy(uvw, freq_hz)
            .map(|(u, v, w, _, _)| (u, v, w))
    }

    /// Like [`Self::locate_one`], retaining the rounded grid anchor `(x, y)`
    /// so callers can derive [`crate::geometry::CellLocation`] without calling
    /// [`crate::geometry::GridGeometry::locate`] a second time.
    #[inline]
    pub(super) fn locate_one_xy(
        self,
        uvw: [f64; 3],
        freq_hz: f64,
    ) -> Option<(f64, f64, f64, i64, i64)> {
        let scale = freq_hz / SPEED_OF_LIGHT_M_PER_S;
        let u = uvw[0] * scale;
        let v = uvw[1] * scale;
        let rx = (u * self.sx + self.hnx).round();
        let ry = (v * self.sy + self.hny).round();
        if rx >= self.min_x && rx < self.max_x && ry >= self.min_y && ry < self.max_y {
            Some((u, v, uvw[2] * scale, rx as i64, ry as i64))
        } else {
            None
        }
    }

    /// Like [`Self::locate_one_xy`], completing [`CellLocation`] in one pass
    /// without recomputing `u * sx + hnx` and `v * sy + hny`.
    #[inline]
    pub(super) fn locate_one_loc(
        self,
        uvw: [f64; 3],
        freq_hz: f64,
        oversampling: u16,
    ) -> Option<(f64, f64, f64, CellLocation)> {
        let scale = freq_hz / SPEED_OF_LIGHT_M_PER_S;
        let u = uvw[0] * scale;
        let v = uvw[1] * scale;
        let cx = u * self.sx + self.hnx;
        let cy = v * self.sy + self.hny;
        let rx = cx.round();
        let ry = cy.round();
        if rx >= self.min_x && rx < self.max_x && ry >= self.min_y && ry < self.max_y {
            let fine_centre = f64::from(CellLocation::fine_centre(oversampling));
            let ov = f64::from(oversampling);
            let ox = ((rx - cx) * ov).round() + fine_centre;
            let oy = ((ry - cy) * ov).round() + fine_centre;
            Some((
                u,
                v,
                uvw[2] * scale,
                CellLocation {
                    x: rx as i64,
                    y: ry as i64,
                    ox: ox as u16,
                    oy: oy as u16,
                },
            ))
        } else {
            None
        }
    }

    #[cfg(target_arch = "aarch64")]
    #[inline]
    unsafe fn locate_4_inner<const WITH_LOC: bool, const USE_AVX2: bool>(
        self,
        uvw: [f64; 3],
        freqs: &[f64; 4],
        oversampling: u16,
    ) -> Locate4 {
        use std::arch::aarch64::{
            vaddq_f64, vandq_u64, vcgeq_f64, vcltq_f64, vdivq_f64, vdupq_n_f64, vgetq_lane_f64,
            vgetq_lane_u64, vld1q_f64, vmulq_f64, vrndaq_f64, vst1q_f64, vsubq_f64,
        };
        let (mut us, mut vs, mut ws) = ([0.0; 4], [0.0; 4], [0.0; 4]);
        let (mut xs, mut ys) = ([0i64; 4], [0i64; 4]);
        let (mut oxs, mut oys) = ([0u16; 4], [0u16; 4]);
        let mut mask = 0u8;
        // SAFETY: NEON is mandatory on AArch64; input/output arrays hold 4 f64 lanes.
        unsafe {
            let c_v = vdupq_n_f64(SPEED_OF_LIGHT_M_PER_S);
            let ux_v = vdupq_n_f64(uvw[0]);
            let vy_v = vdupq_n_f64(uvw[1]);
            let wz_v = vdupq_n_f64(uvw[2]);
            let sx_v = vdupq_n_f64(self.sx);
            let sy_v = vdupq_n_f64(self.sy);
            let hnx_v = vdupq_n_f64(self.hnx);
            let hny_v = vdupq_n_f64(self.hny);
            let min_x_v = vdupq_n_f64(self.min_x);
            let max_x_v = vdupq_n_f64(self.max_x);
            let min_y_v = vdupq_n_f64(self.min_y);
            let max_y_v = vdupq_n_f64(self.max_y);
            let ov_v = vdupq_n_f64(f64::from(oversampling));
            let fc_v = vdupq_n_f64(f64::from(CellLocation::fine_centre(oversampling)));
            for half in 0..2 {
                let off = half * 2;
                let s = vdivq_f64(vld1q_f64(freqs.as_ptr().add(off)), c_v);
                let u = vmulq_f64(ux_v, s);
                let v = vmulq_f64(vy_v, s);
                let w = vmulq_f64(wz_v, s);
                // Non-FMA mul then add and FRINTA (`vrndaq_f64`, ties away from zero)
                // match scalar `f64 * f64 + f64` and `f64::round()` bit-for-bit.
                let cx = vaddq_f64(vmulq_f64(u, sx_v), hnx_v);
                let cy = vaddq_f64(vmulq_f64(v, sy_v), hny_v);
                let rx = vrndaq_f64(cx);
                let ry = vrndaq_f64(cy);
                let ok_x = vandq_u64(vcgeq_f64(rx, min_x_v), vcltq_f64(rx, max_x_v));
                let ok_y = vandq_u64(vcgeq_f64(ry, min_y_v), vcltq_f64(ry, max_y_v));
                let ok = vandq_u64(ok_x, ok_y);
                vst1q_f64(us.as_mut_ptr().add(off), u);
                vst1q_f64(vs.as_mut_ptr().add(off), v);
                vst1q_f64(ws.as_mut_ptr().add(off), w);
                let (m0, m1) = (vgetq_lane_u64::<0>(ok) != 0, vgetq_lane_u64::<1>(ok) != 0);
                if m0 || m1 {
                    if WITH_LOC {
                        let ox = vaddq_f64(vrndaq_f64(vmulq_f64(vsubq_f64(rx, cx), ov_v)), fc_v);
                        let oy = vaddq_f64(vrndaq_f64(vmulq_f64(vsubq_f64(ry, cy), ov_v)), fc_v);
                        if m0 {
                            xs[off] = vgetq_lane_f64::<0>(rx) as i64;
                            ys[off] = vgetq_lane_f64::<0>(ry) as i64;
                            oxs[off] = vgetq_lane_f64::<0>(ox) as u16;
                            oys[off] = vgetq_lane_f64::<0>(oy) as u16;
                        }
                        if m1 {
                            xs[off + 1] = vgetq_lane_f64::<1>(rx) as i64;
                            ys[off + 1] = vgetq_lane_f64::<1>(ry) as i64;
                            oxs[off + 1] = vgetq_lane_f64::<1>(ox) as u16;
                            oys[off + 1] = vgetq_lane_f64::<1>(oy) as u16;
                        }
                    }
                    if m0 {
                        mask |= 1u8 << off;
                    }
                    if m1 {
                        mask |= 1u8 << (off + 1);
                    }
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

    #[cfg(any(test, not(target_arch = "aarch64")))]
    #[inline]
    fn locate_4_scalar<const WITH_LOC: bool>(
        self,
        uvw: [f64; 3],
        freqs: &[f64; 4],
        oversampling: u16,
    ) -> Locate4 {
        let (mut us, mut vs, mut ws) = ([0.0; 4], [0.0; 4], [0.0; 4]);
        let (mut xs, mut ys) = ([0i64; 4], [0i64; 4]);
        let (mut oxs, mut oys) = ([0u16; 4], [0u16; 4]);
        let mut mask = 0u8;
        for i in 0..4 {
            if let Some((u, v, w, loc)) = self.locate_one_loc(uvw, freqs[i], oversampling) {
                us[i] = u;
                vs[i] = v;
                ws[i] = w;
                if WITH_LOC {
                    xs[i] = loc.x;
                    ys[i] = loc.y;
                    oxs[i] = loc.ox;
                    oys[i] = loc.oy;
                }
                mask |= 1u8 << i;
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

    #[cfg(not(target_arch = "aarch64"))]
    #[inline(always)]
    unsafe fn locate_4_inner<const WITH_LOC: bool, const USE_AVX2: bool>(
        self,
        uvw: [f64; 3],
        freqs: &[f64; 4],
        oversampling: u16,
    ) -> Locate4 {
        #[cfg(target_arch = "x86_64")]
        if USE_AVX2 {
            // SAFETY: caller guarantees AVX2+FMA availability when `USE_AVX2` is true.
            return unsafe {
                super::direct_avx2::locate_4::<WITH_LOC>(self, uvw, freqs, oversampling)
            };
        }
        self.locate_4_scalar::<WITH_LOC>(uvw, freqs, oversampling)
    }
}

/// Bit-exact non-FMA NEON 4-lane equivalent of
/// `Basis::Taylor { reference_hz, .. }.spectral(freq_hz)`.
#[cfg(target_arch = "aarch64")]
#[inline]
unsafe fn spectral_4<const USE_AVX2: bool>(reference_hz: f64, freqs: &[f64; 4]) -> [f32; 4] {
    use std::arch::aarch64::{
        vcvt_f32_f64, vcvt_f64_f32, vdivq_f64, vdupq_n_f64, vld1q_f64, vst1_f32, vsubq_f64,
    };
    let mut out = [0.0_f32; 4];
    // SAFETY: NEON is mandatory on AArch64; `freqs` and `out` hold 4 lanes.
    unsafe {
        let ref_v = vdupq_n_f64(reference_hz);
        for half in 0..2 {
            let off = half * 2;
            let f32_v = vcvt_f32_f64(vld1q_f64(freqs.as_ptr().add(off)));
            let f64_v = vcvt_f64_f32(f32_v);
            let s = vcvt_f32_f64(vdivq_f64(vsubq_f64(f64_v, ref_v), ref_v));
            vst1_f32(out.as_mut_ptr().add(off), s);
        }
    }
    out
}

#[cfg(any(test, not(target_arch = "aarch64")))]
#[inline]
fn spectral_4_scalar(reference_hz: f64, freqs: &[f64; 4]) -> [f32; 4] {
    std::array::from_fn(|i| {
        let f = f64::from(freqs[i] as f32);
        ((f - reference_hz) / reference_hz) as f32
    })
}

#[cfg(not(target_arch = "aarch64"))]
#[inline(always)]
unsafe fn spectral_4<const USE_AVX2: bool>(reference_hz: f64, freqs: &[f64; 4]) -> [f32; 4] {
    #[cfg(target_arch = "x86_64")]
    if USE_AVX2 {
        // SAFETY: caller guarantees AVX2+FMA availability when `USE_AVX2` is true.
        return unsafe { super::direct_avx2::spectral_4(reference_hz, freqs) };
    }
    spectral_4_scalar(reference_hz, freqs)
}

/// Bit-exact non-FMA NEON 4-lane `((f - first_hz) / inc_hz + 0.5).floor()`
/// range check against `0..channels`.
#[cfg(target_arch = "aarch64")]
#[inline]
unsafe fn nearest_4<const USE_AVX2: bool>(
    first_hz: f64,
    inc_hz: f64,
    channels: u32,
    freqs: &[f64; 4],
) -> (u8, [u32; 4]) {
    use std::arch::aarch64::{
        vaddq_f64, vandq_u64, vcgeq_f64, vcltq_f64, vdivq_f64, vdupq_n_f64, vgetq_lane_f64,
        vgetq_lane_u64, vld1q_f64, vrndmq_f64, vsubq_f64,
    };
    let mut planes = [0u32; 4];
    let mut mask = 0u8;
    // SAFETY: NEON is mandatory on AArch64; `freqs` holds 4 f64 lanes.
    unsafe {
        let f0_v = vdupq_n_f64(first_hz);
        let inc_v = vdupq_n_f64(inc_hz);
        let half_v = vdupq_n_f64(0.5);
        let zero_v = vdupq_n_f64(0.0);
        let ch_v = vdupq_n_f64(f64::from(channels));
        for half in 0..2 {
            let off = half * 2;
            let f = vld1q_f64(freqs.as_ptr().add(off));
            // Non-FMA IEEE ops + FRINTM (`vrndmq_f64`) match scalar
            // `((f - first_hz) / inc_hz + 0.5).floor()` bit-for-bit.
            let px = vrndmq_f64(vaddq_f64(vdivq_f64(vsubq_f64(f, f0_v), inc_v), half_v));
            let ok = vandq_u64(vcgeq_f64(px, zero_v), vcltq_f64(px, ch_v));
            if vgetq_lane_u64::<0>(ok) != 0 {
                planes[off] = vgetq_lane_f64::<0>(px) as u32;
                mask |= 1u8 << off;
            }
            if vgetq_lane_u64::<1>(ok) != 0 {
                planes[off + 1] = vgetq_lane_f64::<1>(px) as u32;
                mask |= 1u8 << (off + 1);
            }
        }
    }
    (mask, planes)
}

#[cfg(any(test, not(target_arch = "aarch64")))]
#[inline]
fn nearest_4_scalar(first_hz: f64, inc_hz: f64, channels: u32, freqs: &[f64; 4]) -> (u8, [u32; 4]) {
    let mut planes = [0u32; 4];
    let mut mask = 0u8;
    for i in 0..4 {
        let px = ((freqs[i] - first_hz) / inc_hz + 0.5).floor();
        if px >= 0.0 && px < f64::from(channels) {
            planes[i] = px as u32;
            mask |= 1u8 << i;
        }
    }
    (mask, planes)
}

#[cfg(not(target_arch = "aarch64"))]
#[inline(always)]
unsafe fn nearest_4<const USE_AVX2: bool>(
    first_hz: f64,
    inc_hz: f64,
    channels: u32,
    freqs: &[f64; 4],
) -> (u8, [u32; 4]) {
    #[cfg(target_arch = "x86_64")]
    if USE_AVX2 {
        // SAFETY: caller guarantees AVX2+FMA availability when `USE_AVX2` is true.
        return unsafe { super::direct_avx2::nearest_4(first_hz, inc_hz, channels, freqs) };
    }
    nearest_4_scalar(first_hz, inc_hz, channels, freqs)
}

#[inline]
fn channel_flagged(flags: RowFlags<'_>, npol: usize, ch: usize) -> bool {
    flags.channel_any_flagged(npol, ch)
}

#[inline(always)]
unsafe fn scale_values_zero_phase<const USE_AVX2: bool>(
    src: &[Complex32],
    dst: &mut [Complex32],
    weight: f32,
    narrow_scale: bool,
) {
    #[cfg(target_arch = "x86_64")]
    if USE_AVX2 {
        // SAFETY: caller guarantees AVX2+FMA availability when `USE_AVX2` is true.
        if unsafe { super::direct_avx2::scale_values_zero_phase(src, dst, weight, narrow_scale) } {
            return;
        }
    }
    #[cfg(target_arch = "aarch64")]
    if src.len() == 4 {
        use std::arch::aarch64::{
            vcvt_f32_f64, vcvt_f64_f32, vdupq_n_f32, vdupq_n_f64, vld1q_f32, vmulq_f32, vmulq_f64,
            vst1_f32, vst1q_f32,
        };
        let sp = src.as_ptr().cast::<f32>();
        let dp = dst.as_mut_ptr().cast::<f32>();
        // SAFETY: NEON is mandatory on AArch64; `Complex32` is `#[repr(C)]` two `f32`s.
        unsafe {
            if narrow_scale {
                let wv = vdupq_n_f32(weight);
                vst1q_f32(dp, vmulq_f32(vld1q_f32(sp), wv));
                vst1q_f32(dp.add(4), vmulq_f32(vld1q_f32(sp.add(4)), wv));
            } else {
                let wv = vdupq_n_f64(f64::from(weight));
                for k in 0..4 {
                    let v64 = vcvt_f64_f32(std::arch::aarch64::vld1_f32(sp.add(k * 2)));
                    vst1_f32(dp.add(k * 2), vcvt_f32_f64(vmulq_f64(v64, wv)));
                }
            }
        }
        return;
    }
    #[cfg(target_arch = "aarch64")]
    if src.len() == 2 {
        use std::arch::aarch64::{
            vcvt_f32_f64, vcvt_f64_f32, vdupq_n_f32, vdupq_n_f64, vld1_f32, vld1q_f32, vmulq_f32,
            vmulq_f64, vst1_f32, vst1q_f32,
        };
        let sp = src.as_ptr().cast::<f32>();
        let dp = dst.as_mut_ptr().cast::<f32>();
        // SAFETY: NEON is mandatory on AArch64; 2 `Complex32` values hold 4 `f32`s.
        unsafe {
            if narrow_scale {
                vst1q_f32(dp, vmulq_f32(vld1q_f32(sp), vdupq_n_f32(weight)));
            } else {
                let wv = vdupq_n_f64(f64::from(weight));
                for k in 0..2 {
                    let v64 = vcvt_f64_f32(vld1_f32(sp.add(k * 2)));
                    vst1_f32(dp.add(k * 2), vcvt_f32_f64(vmulq_f64(v64, wv)));
                }
            }
        }
        return;
    }
    if narrow_scale {
        for (out, &val) in dst.iter_mut().zip(src) {
            *out = Complex32::new(val.re * weight, val.im * weight);
        }
    } else {
        let w = f64::from(weight);
        for (out, &val) in dst.iter_mut().zip(src) {
            *out = Complex32::new(
                (f64::from(val.re) * w) as f32,
                (f64::from(val.im) * w) as f32,
            );
        }
    }
}

#[derive(Clone, Copy)]
enum UniformCache<'a> {
    None,
    Direct {
        slots: &'a [AtomicU32],
        filled: bool,
    },
    Cube {
        slots: &'a [AtomicU32],
        filled: bool,
    },
}

/// Read the cached status of 4 channels into `(skip_mask, uncached_mask, weights)`.
#[inline]
fn load_cache_4(
    cache: UniformCache<'_>,
    flags: RowFlags<'_>,
    npol: usize,
    base: usize,
) -> (u8, u8, [f32; 4]) {
    let mut active_weights = [0.0_f32; 4];
    let (mut skip_mask, mut uncached_mask) = (0u8, 0u8);
    match cache {
        UniformCache::Direct {
            slots,
            filled: true,
        } => {
            for k in 0..4 {
                let wt = f32::from_bits(slots[base + k].load(Ordering::Relaxed));
                active_weights[k] = wt;
                if wt <= 0.0 {
                    skip_mask |= 1u8 << k;
                }
            }
        }
        UniformCache::Cube {
            slots,
            filled: true,
        } => {
            for k in 0..4 {
                match slots[base + k].load(Ordering::Relaxed) {
                    ZERO_WEIGHT_BITS => skip_mask |= 1u8 << k,
                    0 if channel_flagged(flags, npol, base + k) => skip_mask |= 1u8 << k,
                    0 => uncached_mask |= 1u8 << k,
                    bits => active_weights[k] = f32::from_bits(bits),
                }
            }
        }
        UniformCache::None
        | UniformCache::Direct { filled: false, .. }
        | UniformCache::Cube { filled: false, .. } => {
            for k in 0..4 {
                if channel_flagged(flags, npol, base + k) {
                    skip_mask |= 1u8 << k;
                } else {
                    uncached_mask |= 1u8 << k;
                }
            }
        }
    }
    (skip_mask, uncached_mask, active_weights)
}

#[derive(Clone, Copy)]
struct UniformAxes<'a> {
    out: Option<&'a SpectralAxis>,
    density: Option<&'a SpectralAxis>,
    same_density_axis: bool,
}

impl UniformAxes<'_> {
    #[inline(always)]
    unsafe fn nearest_chunk<const USE_AVX2: bool>(self, freqs: &[f64; 4]) -> (u8, [u32; 4]) {
        match self.out {
            // SAFETY: caller guarantees AVX2+FMA availability when `USE_AVX2` is true.
            Some(ax) => unsafe {
                nearest_4::<USE_AVX2>(ax.first_hz, ax.increment_hz, ax.channels, freqs)
            },
            None => (0x0f, [0; 4]),
        }
    }

    #[inline(always)]
    unsafe fn density_chunk<const USE_AVX2: bool>(
        self,
        freqs: &[f64; 4],
        out_mask: u8,
        out_planes: [u32; 4],
    ) -> (u8, [u32; 4]) {
        match self.density {
            Some(_) if self.same_density_axis => (out_mask, out_planes),
            // SAFETY: caller guarantees AVX2+FMA availability when `USE_AVX2` is true.
            Some(dax) => unsafe {
                nearest_4::<USE_AVX2>(dax.first_hz, dax.increment_hz, dax.channels, freqs)
            },
            None => (0, [0; 4]),
        }
    }
}

#[inline]
fn uniform_cache_for<'a>(
    is_nearest: bool,
    has_density: bool,
    slots: Option<WeightSlots<'a>>,
) -> UniformCache<'a> {
    match (is_nearest, has_density, slots) {
        (false, _, Some(WeightSlots::DirectCache { slots, filled })) => {
            UniformCache::Direct { slots, filled }
        }
        (true, true, Some(WeightSlots::DirectCache { slots, filled })) => {
            UniformCache::Cube { slots, filled }
        }
        _ => UniformCache::None,
    }
}

#[inline]
fn load_cache_one(
    cache: UniformCache<'_>,
    flags: RowFlags<'_>,
    npol: usize,
    ch: usize,
) -> (bool, Option<f32>) {
    match cache {
        UniformCache::Direct {
            slots,
            filled: true,
        } => {
            let wt = f32::from_bits(slots[ch].load(Ordering::Relaxed));
            (wt > 0.0, (wt > 0.0).then_some(wt))
        }
        UniformCache::Cube {
            slots,
            filled: true,
        } => match slots[ch].load(Ordering::Relaxed) {
            ZERO_WEIGHT_BITS => (false, None),
            0 if channel_flagged(flags, npol, ch) => (false, None),
            0 => (true, None),
            bits => (true, Some(f32::from_bits(bits))),
        },
        _ if channel_flagged(flags, npol, ch) => (false, None),
        _ => (true, None),
    }
}

#[inline]
fn store_cache_weight(cache: UniformCache<'_>, ch: usize, weight: f32) {
    match cache {
        UniformCache::Direct {
            slots,
            filled: false,
        } if weight > 0.0 => {
            slots[ch].store(weight.to_bits(), Ordering::Relaxed);
        }
        UniformCache::Cube {
            slots,
            filled: false,
        } => {
            let bits = if weight > 0.0 {
                weight.to_bits()
            } else {
                ZERO_WEIGHT_BITS
            };
            slots[ch].store(bits, Ordering::Relaxed);
        }
        _ => {}
    }
}

#[allow(clippy::too_many_arguments)]
#[inline]
fn compute_uniform_weight(
    weighting: &WeightingGeneration,
    row: &NativeRow<'_>,
    npol: usize,
    ch: usize,
    placement: &Placement,
    d_plane: Option<u32>,
    has_density: bool,
    wt_ctx: (f64, bool),
    cache: UniformCache<'_>,
) -> f32 {
    let weight = if has_density {
        cube_channel_weight_with_plane(
            weighting,
            row,
            ch,
            unpolarized_channel_weight(row, npol, ch),
            d_plane,
            wt_ctx,
        )
    } else {
        sample_weight(
            weighting,
            row,
            npol,
            Source::Channel(ch),
            placement,
            None,
            wt_ctx,
        )
    };
    store_cache_weight(cache, ch, weight);
    weight
}

/// Hoisted inner loop specialized on `(IS_NEAREST, HAS_DENSITY, WITH_LOC)` so
/// `Sampling::Direct` compiles with zero `nearest_4`, cube-cache, or
/// `finish_cell` overhead when unused. Dispatches once per row to AVX2+FMA on
/// `x86_64` when available.
#[allow(clippy::too_many_arguments)]
#[inline]
fn run_uniform_loop<const IS_NEAREST: bool, const HAS_DENSITY: bool, const WITH_LOC: bool>(
    basis: crate::operator::Basis,
    weighting: &WeightingGeneration,
    row: &NativeRow<'_>,
    npol: usize,
    narrow_scale: bool,
    key: crate::sample::CfKey,
    oversampling: u16,
    gradient: [f32; 2],
    bounds: UniformBounds,
    axes: UniformAxes<'_>,
    cache: UniformCache<'_>,
    wt_ctx: (f64, bool),
    sample: &mut impl FnMut(
        Placement,
        Option<CellLocation>,
        &[Complex32],
        &[f32],
        Source,
        Complex32,
        f64,
    ),
) {
    #[cfg(target_arch = "x86_64")]
    if super::direct_avx2::has_avx2_fma() {
        // SAFETY: AVX2 and FMA support was verified immediately above.
        unsafe {
            run_uniform_loop_avx2::<IS_NEAREST, HAS_DENSITY, WITH_LOC>(
                basis,
                weighting,
                row,
                npol,
                narrow_scale,
                key,
                oversampling,
                gradient,
                bounds,
                axes,
                cache,
                wt_ctx,
                sample,
            );
        }
        return;
    }
    // SAFETY: `USE_AVX2` is `false`, so no AVX2 instructions are executed.
    unsafe {
        run_uniform_loop_body::<IS_NEAREST, HAS_DENSITY, WITH_LOC, false>(
            basis,
            weighting,
            row,
            npol,
            narrow_scale,
            key,
            oversampling,
            gradient,
            bounds,
            axes,
            cache,
            wt_ctx,
            sample,
        );
    }
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2,fma")]
#[allow(clippy::too_many_arguments)]
fn run_uniform_loop_avx2<const IS_NEAREST: bool, const HAS_DENSITY: bool, const WITH_LOC: bool>(
    basis: crate::operator::Basis,
    weighting: &WeightingGeneration,
    row: &NativeRow<'_>,
    npol: usize,
    narrow_scale: bool,
    key: crate::sample::CfKey,
    oversampling: u16,
    gradient: [f32; 2],
    bounds: UniformBounds,
    axes: UniformAxes<'_>,
    cache: UniformCache<'_>,
    wt_ctx: (f64, bool),
    sample: &mut impl FnMut(
        Placement,
        Option<CellLocation>,
        &[Complex32],
        &[f32],
        Source,
        Complex32,
        f64,
    ),
) {
    // SAFETY: this function is compiled with `avx2,fma` enabled.
    unsafe {
        run_uniform_loop_body::<IS_NEAREST, HAS_DENSITY, WITH_LOC, true>(
            basis,
            weighting,
            row,
            npol,
            narrow_scale,
            key,
            oversampling,
            gradient,
            bounds,
            axes,
            cache,
            wt_ctx,
            sample,
        );
    }
}

#[allow(clippy::too_many_arguments)]
#[inline(always)]
unsafe fn run_uniform_loop_body<
    const IS_NEAREST: bool,
    const HAS_DENSITY: bool,
    const WITH_LOC: bool,
    const USE_AVX2: bool,
>(
    basis: crate::operator::Basis,
    weighting: &WeightingGeneration,
    row: &NativeRow<'_>,
    npol: usize,
    narrow_scale: bool,
    key: crate::sample::CfKey,
    oversampling: u16,
    gradient: [f32; 2],
    bounds: UniformBounds,
    axes: UniformAxes<'_>,
    cache: UniformCache<'_>,
    wt_ctx: (f64, bool),
    sample: &mut impl FnMut(
        Placement,
        Option<CellLocation>,
        &[Complex32],
        &[f32],
        Source,
        Complex32,
        f64,
    ),
) {
    let freqs = row.frequencies_hz;
    let taylor_ref = match basis {
        crate::operator::Basis::Taylor { reference_hz, .. } => Some(reference_hz),
        crate::operator::Basis::Constant | crate::operator::Basis::ChannelLocal { .. } => None,
    };
    let filled_direct = matches!(cache, UniformCache::Direct { filled: true, .. });
    let mut values = [Complex32::default(); 4];
    let mut weights = [0.0_f32; 4];
    let (values, weights) = (&mut values[..npol], &mut weights[..npol]);
    let mut emit_channel = |ch: usize,
                            plane: u32,
                            d_plane: Option<u32>,
                            (u, v, w): (f64, f64, f64),
                            loc: Option<CellLocation>,
                            spectral: f32,
                            cached: Option<f32>| {
        let freq_hz = freqs[ch];
        let placement = Placement {
            u,
            v,
            w,
            prediction_w_positive: w > 0.0,
            phase: 0.0,
            plane,
            spectral,
            cf: key,
            gradient,
        };
        let weight = cached.unwrap_or_else(|| {
            compute_uniform_weight(
                weighting,
                row,
                npol,
                ch,
                &placement,
                d_plane,
                HAS_DENSITY,
                wt_ctx,
                cache,
            )
        });
        if weight <= 0.0 {
            return;
        }
        let src = &row.values[ch * npol..(ch + 1) * npol];
        // SAFETY: caller guarantees AVX2+FMA availability when `USE_AVX2` is true.
        unsafe { scale_values_zero_phase::<USE_AVX2>(src, values, weight, narrow_scale) };
        weights.fill(weight);
        sample(
            placement,
            loc,
            values,
            weights,
            Source::Channel(ch),
            Complex32::new(weight, 0.0),
            freq_hz,
        );
    };

    let (chunks, rem_start) = (freqs.len() / 4, (freqs.len() / 4) * 4);
    for chunk in 0..chunks {
        let base = chunk * 4;
        let (skip_mask, uncached_mask, active_weights) = if HAS_DENSITY {
            load_cache_4(cache, row.flags, npol, base)
        } else {
            let mut active = [0.0_f32; 4];
            let mut skip = 0u8;
            if let UniformCache::Direct {
                slots,
                filled: true,
            } = cache
            {
                for k in 0..4 {
                    let wt = f32::from_bits(slots[base + k].load(Ordering::Relaxed));
                    active[k] = wt;
                    if wt <= 0.0 {
                        skip |= 1u8 << k;
                    }
                }
            } else {
                for k in 0..4 {
                    if channel_flagged(row.flags, npol, base + k) {
                        skip |= 1u8 << k;
                    }
                }
            }
            (skip, if filled_direct { 0 } else { 0x0f }, active)
        };
        if skip_mask == 0x0f {
            continue;
        }
        let f4 = [
            freqs[base],
            freqs[base + 1],
            freqs[base + 2],
            freqs[base + 3],
        ];
        // SAFETY: caller guarantees AVX2+FMA availability when `USE_AVX2` is true.
        let loc4 =
            unsafe { bounds.locate_4_inner::<WITH_LOC, USE_AVX2>(row.uvw_m, &f4, oversampling) };
        let mut live = loc4.mask & !skip_mask;
        if live == 0 {
            continue;
        }
        let (plane_mask, planes) = if IS_NEAREST {
            // SAFETY: caller guarantees AVX2+FMA availability when `USE_AVX2` is true.
            unsafe { axes.nearest_chunk::<USE_AVX2>(&f4) }
        } else {
            (0x0f, [0; 4])
        };
        if IS_NEAREST {
            live &= plane_mask;
            if live == 0 {
                continue;
            }
        }
        let spectrals = match taylor_ref {
            // SAFETY: caller guarantees AVX2+FMA availability when `USE_AVX2` is true.
            Some(ref_hz) => unsafe { spectral_4::<USE_AVX2>(ref_hz, &f4) },
            None => [0.0; 4],
        };
        let (d_mask, d_planes) = if HAS_DENSITY && (live & uncached_mask) != 0 {
            // SAFETY: caller guarantees AVX2+FMA availability when `USE_AVX2` is true.
            unsafe { axes.density_chunk::<USE_AVX2>(&f4, plane_mask, planes) }
        } else {
            (0, [0; 4])
        };
        while live != 0 {
            let k = live.trailing_zeros() as usize;
            live &= live - 1;
            let cached = if HAS_DENSITY {
                (uncached_mask & (1u8 << k) == 0).then_some(active_weights[k])
            } else {
                filled_direct.then_some(active_weights[k])
            };
            let d_plane = if HAS_DENSITY && (d_mask & (1u8 << k) != 0) {
                Some(d_planes[k])
            } else {
                None
            };
            let loc = WITH_LOC.then_some(CellLocation {
                x: loc4.xs[k],
                y: loc4.ys[k],
                ox: loc4.oxs[k],
                oy: loc4.oys[k],
            });
            emit_channel(
                base + k,
                if IS_NEAREST { planes[k] } else { 0 },
                d_plane,
                (loc4.us[k], loc4.vs[k], loc4.ws[k]),
                loc,
                spectrals[k],
                cached,
            );
        }
    }
    for (offset, &freq) in freqs[rem_start..].iter().enumerate() {
        let ch = rem_start + offset;
        let (keep, cached) = load_cache_one(cache, row.flags, npol, ch);
        if !keep {
            continue;
        }
        let plane = if IS_NEAREST {
            let Some(p) = axes.out.and_then(|ax| ax.nearest_channel(freq)) else {
                continue;
            };
            p
        } else {
            0
        };
        let (uvw, loc) = if WITH_LOC {
            let Some((u, v, w, l)) = bounds.locate_one_loc(row.uvw_m, freq, oversampling) else {
                continue;
            };
            ((u, v, w), Some(l))
        } else {
            let Some(uvw) = bounds.locate_one(row.uvw_m, freq) else {
                continue;
            };
            (uvw, None)
        };
        let d_plane = if HAS_DENSITY && cached.is_none() {
            match axes.density {
                Some(_) if axes.same_density_axis => Some(plane),
                Some(dax) => dax.nearest_channel(freq),
                None => None,
            }
        } else {
            None
        };
        emit_channel(ch, plane, d_plane, uvw, loc, basis.spectral(freq), cached);
    }
}

impl SpectralResampler {
    /// [`Self::place_each_counted`], also yielding each placed sample's
    /// precomputed [`CellLocation`] (at `cf.gridding_oversampling(placement.cf)`)
    /// so callers avoid allocating a [`SampleBuffer`](crate::SampleBuffer) or
    /// calling [`GridGeometry::locate`](crate::GridGeometry::locate) a second time.
    ///
    /// # Errors
    ///
    /// Any row-validation or weighting error [`Self::place_each`] returns.
    pub fn place_each_located_counted(
        &self,
        operator: &MeasurementOperator,
        weighting: &WeightingGeneration,
        row: &NativeRow<'_>,
        slots: Option<WeightSlots<'_>>,
        stats: Option<&mut PlaceStats>,
        mut sample: impl FnMut(Placement, CellLocation, &[Complex32], &[f32]),
    ) -> Result<(), OperatorError> {
        self.place_with::<true>(
            operator,
            weighting,
            row,
            (false, slots),
            stats,
            |placement, loc, values, weights, _, _, _| {
                if let Some(loc) = loc {
                    sample(placement, loc, values, weights);
                }
            },
        )
    }

    /// Hoisted fast path for direct-sampling rows with a uniform whole-edge
    /// CF and zero phase shift: skips `ox`/`oy` fine-offset rounding, avoids
    /// per-channel CF vtable calls, and processes 4 channels per step with
    /// non-FMA NEON `locate` and scaling on AArch64.
    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(super) fn try_place_direct_uniform(
        &self,
        cf: &dyn ConvolutionFunctionSet,
        operator: &MeasurementOperator,
        weighting: &WeightingGeneration,
        row: &NativeRow<'_>,
        npol: usize,
        (narrow_scale, slots): (bool, Option<WeightSlots<'_>>),
        placing: &mut RowPlacing,
        sample: &mut impl FnMut(Placement, &[Complex32], &[f32], Source, Complex32, f64),
    ) -> bool {
        self.try_place_uniform::<false>(
            cf,
            operator,
            weighting,
            row,
            npol,
            (narrow_scale, slots, None),
            placing,
            &mut |p, _, v, w, src, sc, f| sample(p, v, w, src, sc, f),
        )
    }

    /// Hoisted fast path for `Sampling::Direct` and uniform (non-tabular,
    /// non-converted) `Sampling::Nearest` rows with a uniform whole-edge CF
    /// and zero phase shift. Eliminates the redundant `nearest_channel` lookup
    /// on cube-density nearest rows and processes 4 channels per step with
    /// bit-exact non-FMA NEON `locate_4_inner`, `nearest_4`, and scaling on AArch64.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn try_place_uniform<const WITH_LOC: bool>(
        &self,
        cf: &dyn ConvolutionFunctionSet,
        operator: &MeasurementOperator,
        weighting: &WeightingGeneration,
        row: &NativeRow<'_>,
        npol: usize,
        (narrow_scale, slots, density_axis): (bool, Option<WeightSlots<'_>>, Option<&SpectralAxis>),
        placing: &mut RowPlacing,
        sample: &mut impl FnMut(
            Placement,
            Option<CellLocation>,
            &[Complex32],
            &[f32],
            Source,
            Complex32,
            f64,
        ),
    ) -> bool {
        let out_axis = match &self.sampling {
            Sampling::Direct => None,
            Sampling::Nearest(ax)
                if ax.reporting_axis.is_none()
                    && ax.tabular.is_none()
                    && density_axis
                        .is_none_or(|d| d.reporting_axis.is_none() && d.tabular.is_none()) =>
            {
                Some(ax)
            }
            _ => return false,
        };
        if row.phase_shift_m != 0.0 {
            return false;
        }
        let Some(key) = placing.uniform else {
            return false;
        };
        if cf.grid_edge() != GridEdge::Whole || cf.weighs_samples_off_the_grid() {
            return false;
        }
        if placing.key != Some(key) {
            placing.key = Some(key);
            placing.oversampling = cf.gridding_oversampling(key);
            placing.half_support = cf.placement_half_support(key, &mut placing.hold);
        }
        let geo = operator.geometry();
        let Some(bounds) =
            UniformBounds::from_grid(geo.grid_shape(), geo.scale(), placing.half_support)
        else {
            return true;
        };
        let same_density_axis = match (out_axis, density_axis) {
            (Some(out), Some(dax)) => {
                out.first_hz.to_bits() == dax.first_hz.to_bits()
                    && out.increment_hz.to_bits() == dax.increment_hz.to_bits()
                    && out.channels == dax.channels
            }
            _ => false,
        };
        let axes = UniformAxes {
            out: out_axis,
            density: density_axis,
            same_density_axis,
        };
        let cache = uniform_cache_for(out_axis.is_some(), density_axis.is_some(), slots);
        let wt_ctx = (self.density_wavelength_scale, self.rest_aw_density);
        let (ov, gradient) = (placing.oversampling, placing.gradient);
        match (out_axis.is_some(), density_axis.is_some()) {
            (false, false) => run_uniform_loop::<false, false, WITH_LOC>(
                self.basis,
                weighting,
                row,
                npol,
                narrow_scale,
                key,
                ov,
                gradient,
                bounds,
                axes,
                cache,
                wt_ctx,
                sample,
            ),
            (true, false) => run_uniform_loop::<true, false, WITH_LOC>(
                self.basis,
                weighting,
                row,
                npol,
                narrow_scale,
                key,
                ov,
                gradient,
                bounds,
                axes,
                cache,
                wt_ctx,
                sample,
            ),
            (true, true) => run_uniform_loop::<true, true, WITH_LOC>(
                self.basis,
                weighting,
                row,
                npol,
                narrow_scale,
                key,
                ov,
                gradient,
                bounds,
                axes,
                cache,
                wt_ctx,
                sample,
            ),
            (false, true) => run_uniform_loop::<false, true, WITH_LOC>(
                self.basis,
                weighting,
                row,
                npol,
                narrow_scale,
                key,
                ov,
                gradient,
                bounds,
                axes,
                cache,
                wt_ctx,
                sample,
            ),
        }
        true
    }

    /// The value of a sample: its channel's, or the linear interpolation of
    /// a pair, which takes the single end at an end point as casacore
    /// `InterpolateArray1D` does, so the other channel's value (unchecked
    /// there by [`sample_flagged`]) cannot reach the sample.
    pub(super) fn value(
        &self,
        row: &NativeRow<'_>,
        npol: usize,
        source: Source,
        pol: usize,
    ) -> Complex32 {
        match source {
            Source::Channel(channel) => row.values[channel * npol + pol],
            Source::Pair { left, right_factor } if right_factor <= f64::EPSILON => {
                row.values[left * npol + pol]
            }
            Source::Pair { left, right_factor } if right_factor >= 1.0 - f64::EPSILON => {
                row.values[(left + 1) * npol + pol]
            }
            Source::Pair { left, right_factor } => {
                let left_value = row.values[left * npol + pol];
                let right_value = row.values[(left + 1) * npol + pol];
                let left_factor = (1.0 - right_factor) as f32;
                left_value * left_factor + right_value * right_factor as f32
            }
            // casacore fits every point, flagged or not; a non-finite
            // flagged value, which would make the sample NaN, counts zero.
            Source::Cubic { stencil, .. } => stencil
                .terms()
                .map(|(channel, factor)| (row.values[channel * npol + pol], factor))
                .filter(|(value, _)| value.re.is_finite() && value.im.is_finite())
                .fold(Complex32::default(), |sum, (value, factor)| {
                    sum + value * factor as f32
                }),
        }
    }
}

#[cfg(test)]
#[path = "direct_tests.rs"]
mod tests;
