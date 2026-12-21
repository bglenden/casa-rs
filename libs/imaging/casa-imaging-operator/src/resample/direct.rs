// SPDX-License-Identifier: LGPL-3.0-or-later
//! Hoisted uniform-CF direct-sampling placement fast path with bit-exact
//! non-FMA NEON 4-channel `locate` and scaling on AArch64.

use std::sync::atomic::Ordering;

use num_complex::Complex32;

use super::weights::sample_weight;
use super::{NativeRow, RowPlacing, Sampling, Source, SpectralResampler, WeightSlots};
use crate::convolution::{ConvolutionFunctionSet, GridEdge};
use crate::operator::MeasurementOperator;
use crate::sample::Placement;
use crate::weighting::{SPEED_OF_LIGHT_M_PER_S, WeightingGeneration};

#[derive(Clone, Copy)]
struct UniformBounds {
    sx: f64,
    sy: f64,
    hnx: f64,
    hny: f64,
    min_x: f64,
    max_x: f64,
    min_y: f64,
    max_y: f64,
}

impl UniformBounds {
    fn from_grid(dims: [usize; 2], [sx, sy]: [f64; 2], [hx, hy]: [u16; 2]) -> Option<Self> {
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

    #[inline]
    fn locate_one(self, uvw: [f64; 3], freq_hz: f64) -> Option<(f64, f64, f64)> {
        let scale = freq_hz / SPEED_OF_LIGHT_M_PER_S;
        let u = uvw[0] * scale;
        let v = uvw[1] * scale;
        let rx = (u * self.sx + self.hnx).round();
        let ry = (v * self.sy + self.hny).round();
        if rx >= self.min_x && rx < self.max_x && ry >= self.min_y && ry < self.max_y {
            Some((u, v, uvw[2] * scale))
        } else {
            None
        }
    }

    #[cfg(target_arch = "aarch64")]
    #[inline]
    fn locate_4(self, uvw: [f64; 3], freqs: &[f64; 4]) -> (u8, [f64; 4], [f64; 4], [f64; 4]) {
        use std::arch::aarch64::{
            vaddq_f64, vandq_u64, vcgeq_f64, vcltq_f64, vdivq_f64, vdupq_n_f64, vgetq_lane_u64,
            vld1q_f64, vmulq_f64, vrndaq_f64, vst1q_f64,
        };
        let (mut us, mut vs, mut ws) = ([0.0; 4], [0.0; 4], [0.0; 4]);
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
            for half in 0..2 {
                let off = half * 2;
                let s = vdivq_f64(vld1q_f64(freqs.as_ptr().add(off)), c_v);
                let u = vmulq_f64(ux_v, s);
                let v = vmulq_f64(vy_v, s);
                let w = vmulq_f64(wz_v, s);
                // Non-FMA mul then add and FRINTA (`vrndaq_f64`, ties away from zero)
                // match scalar `f64 * f64 + f64` and `f64::round()` bit-for-bit.
                let rx = vrndaq_f64(vaddq_f64(vmulq_f64(u, sx_v), hnx_v));
                let ry = vrndaq_f64(vaddq_f64(vmulq_f64(v, sy_v), hny_v));
                let ok_x = vandq_u64(vcgeq_f64(rx, min_x_v), vcltq_f64(rx, max_x_v));
                let ok_y = vandq_u64(vcgeq_f64(ry, min_y_v), vcltq_f64(ry, max_y_v));
                let ok = vandq_u64(ok_x, ok_y);
                vst1q_f64(us.as_mut_ptr().add(off), u);
                vst1q_f64(vs.as_mut_ptr().add(off), v);
                vst1q_f64(ws.as_mut_ptr().add(off), w);
                if vgetq_lane_u64::<0>(ok) != 0 {
                    mask |= 1u8 << off;
                }
                if vgetq_lane_u64::<1>(ok) != 0 {
                    mask |= 1u8 << (off + 1);
                }
            }
        }
        (mask, us, vs, ws)
    }

    #[cfg(not(target_arch = "aarch64"))]
    #[inline]
    fn locate_4(self, uvw: [f64; 3], freqs: &[f64; 4]) -> (u8, [f64; 4], [f64; 4], [f64; 4]) {
        let (mut us, mut vs, mut ws) = ([0.0; 4], [0.0; 4], [0.0; 4]);
        let mut mask = 0u8;
        for i in 0..4 {
            if let Some((u, v, w)) = self.locate_one(uvw, freqs[i]) {
                us[i] = u;
                vs[i] = v;
                ws[i] = w;
                mask |= 1u8 << i;
            }
        }
        (mask, us, vs, ws)
    }
}

#[inline]
fn channel_flagged(flags: &[bool], npol: usize, ch: usize) -> bool {
    let b = ch * npol;
    match npol {
        1 => flags[b],
        2 => flags[b] | flags[b + 1],
        4 => (flags[b] | flags[b + 1]) | (flags[b + 2] | flags[b + 3]),
        _ => flags[b..b + npol].iter().any(|&f| f),
    }
}

#[inline]
fn scale_values_zero_phase(
    src: &[Complex32],
    dst: &mut [Complex32],
    weight: f32,
    narrow_scale: bool,
) {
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

impl SpectralResampler {
    /// Hoisted fast path for direct-sampling rows with a uniform whole-edge
    /// CF and zero phase shift: skips `ox`/`oy` fine-offset rounding, avoids
    /// per-channel CF vtable calls, and processes 4 channels per step with
    /// non-FMA NEON `locate` and scaling on AArch64.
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
        if self.sampling != Sampling::Direct || row.phase_shift_m != 0.0 {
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
        let cache = match slots {
            Some(WeightSlots::DirectCache {
                slots,
                filled: true,
            }) => Some((slots, true)),
            Some(WeightSlots::DirectCache {
                slots,
                filled: false,
            }) => Some((slots, false)),
            _ => None,
        };
        let freqs = row.frequencies_hz;
        let gradient = placing.gradient;
        let mut values = [Complex32::default(); 4];
        let mut weights = [0.0_f32; 4];
        let (values, weights) = (&mut values[..npol], &mut weights[..npol]);
        let mut emit_channel = |ch: usize, u: f64, v: f64, w: f64, cached: Option<f32>| {
            let freq_hz = freqs[ch];
            let placement = Placement {
                u,
                v,
                w,
                prediction_w_positive: w > 0.0,
                phase: 0.0,
                plane: 0,
                spectral: self.basis.spectral(freq_hz),
                cf: key,
                gradient,
            };
            let weight = if let Some(cached) = cached {
                cached
            } else {
                let weight = sample_weight(
                    weighting,
                    row,
                    npol,
                    Source::Channel(ch),
                    &placement,
                    None,
                    (self.density_wavelength_scale, self.rest_aw_density),
                );
                if let Some((slots, false)) = cache
                    && weight > 0.0
                {
                    slots[ch].store(weight.to_bits(), Ordering::Relaxed);
                }
                weight
            };
            if weight <= 0.0 {
                return;
            }
            let src = &row.values[ch * npol..(ch + 1) * npol];
            scale_values_zero_phase(src, values, weight, narrow_scale);
            weights.fill(weight);
            sample(
                placement,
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
            let mut active_weights = [0.0_f32; 4];
            let mut skip_mask = 0u8;
            if let Some((slots, true)) = cache {
                for k in 0..4 {
                    let wt = f32::from_bits(slots[base + k].load(Ordering::Relaxed));
                    active_weights[k] = wt;
                    if wt <= 0.0 {
                        skip_mask |= 1u8 << k;
                    }
                }
            } else {
                for k in 0..4 {
                    if channel_flagged(row.flags, npol, base + k) {
                        skip_mask |= 1u8 << k;
                    }
                }
            }
            if skip_mask == 0x0f {
                continue;
            }
            let f4: [f64; 4] = [
                freqs[base],
                freqs[base + 1],
                freqs[base + 2],
                freqs[base + 3],
            ];
            let (fit_mask, us, vs, ws) = bounds.locate_4(row.uvw_m, &f4);
            let mut live = fit_mask & !skip_mask;
            while live != 0 {
                let k = live.trailing_zeros() as usize;
                live &= live - 1;
                let cached = matches!(cache, Some((_, true))).then_some(active_weights[k]);
                emit_channel(base + k, us[k], vs[k], ws[k], cached);
            }
        }
        for ch in rem_start..freqs.len() {
            let cached = match cache {
                Some((slots, true)) => {
                    let wt = f32::from_bits(slots[ch].load(Ordering::Relaxed));
                    if wt <= 0.0 {
                        continue;
                    }
                    Some(wt)
                }
                _ if channel_flagged(row.flags, npol, ch) => continue,
                _ => None,
            };
            let Some((u, v, w)) = bounds.locate_one(row.uvw_m, freqs[ch]) else {
                continue;
            };
            emit_channel(ch, u, v, w, cached);
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use casa_core::Correlation::{XX, XY, YX, YY};
    use casa_imaging_model::PolarizationCoordinate::{StokesI, StokesQ, StokesU, StokesV};
    use num_complex::Complex64;
    use std::hint::black_box;
    use std::sync::atomic::AtomicU32;
    use std::time::Instant;

    use super::*;
    use crate::convolution::RowContext;
    use crate::geometry::{GridGeometry, GridPadding, ImageExtent, PaddingFactor};
    use crate::operator::Basis;
    use crate::polarization::PolarizationRouting;
    use crate::spheroidal::Spheroidal;
    use crate::{GridPrecision, WeightSlots};

    fn test_op(npol: usize) -> MeasurementOperator {
        let g = GridGeometry::new(
            ImageExtent {
                shape: [256; 2],
                increment_rad: [-1.6e-5, 1.6e-5],
                reference_pixel: [128; 2],
            },
            GridPadding::CasaComposite(PaddingFactor::TCLEAN),
        )
        .unwrap();
        let (c, r): (&[_], &[_]) = match npol {
            1 => (&[XX], &[StokesI]),
            2 => (&[XX, YY], &[StokesI, StokesQ]),
            _ => (&[XX, XY, YX, YY], &[StokesI, StokesQ, StokesU, StokesV]),
        };
        let pol = PolarizationRouting::compile(c, r).unwrap();
        let cf = Box::new(Spheroidal::new(&g, &pol));
        MeasurementOperator::new(
            g,
            Basis::Taylor {
                reference_hz: 3.0e9,
                terms: 2,
            },
            pol,
            cf,
            GridPrecision::F32,
        )
    }

    #[test]
    fn direct_uniform_matches_scalar_bitwise_including_edge_cases() {
        let op = test_op(4);
        let res = SpectralResampler::direct(op.basis()).unwrap();
        let channels = 67usize;
        let freqs: Vec<f64> = (0..channels).map(|c| 2.0e9 + c as f64 * 2.0e7).collect();
        let mut values: Vec<Complex32> = (0..channels * 4)
            .map(|i| Complex32::new((i as f32 * 0.17).sin(), -(i as f32 * 0.23).cos()))
            .collect();
        // Exercise subnormals, negative zero, and boundary magnitudes.
        values[0] = Complex32::new(f32::from_bits(1), -0.0);
        values[1] = Complex32::new(1.0e-38, -1.0e-38);
        let weights = vec![0.37_f32; channels * 4];
        let mut flags = vec![false; channels * 4];
        flags[4] = true;
        flags[13 * 4 + 3] = true;
        flags[65 * 4] = true;
        let context = RowContext {
            antennas: [0, 1],
            antenna_types: [0, 0],
            time_s: 0.0,
            field: 0,
            spectral_window: 0,
            parallactic_angle_rad: [0.0; 2],
            native_frequency_ratio: 1.0,
            original_uvw_m: None,
        };
        let row = NativeRow {
            uvw_m: [185.25, -240.75, 33.5],
            phase_shift_m: 0.0,
            pointing_offset_rad: [0.0; 2],
            frequencies_hz: &freqs,
            selection_centres_hz: None,
            values: &values,
            weights: &weights,
            flags: &flags,
            row_flag: false,
            context,
        };
        let weighting = WeightingGeneration::Natural { taper: None };
        for narrow_scale in [false, true] {
            let slots_a: Vec<AtomicU32> = (0..channels).map(|_| AtomicU32::new(0)).collect();
            let slots_b: Vec<AtomicU32> = (0..channels).map(|_| AtomicU32::new(0)).collect();
            for filled in [false, true] {
                let mut fast = Vec::new();
                let mut slow = Vec::new();
                let mut placing = RowPlacing::new(op.cf(), op.geometry(), &row)
                    .unwrap()
                    .unwrap();
                let used = res.try_place_direct_uniform(
                    op.cf(),
                    &op,
                    &weighting,
                    &row,
                    4,
                    (
                        narrow_scale,
                        Some(WeightSlots::DirectCache {
                            slots: &slots_a,
                            filled,
                        }),
                    ),
                    &mut placing,
                    &mut |p, v, w, _, s, f| {
                        fast.push((
                            p.u.to_bits(),
                            p.v.to_bits(),
                            p.w.to_bits(),
                            p.spectral.to_bits(),
                            p.cf,
                            p.prediction_w_positive,
                            v.iter()
                                .map(|z| (z.re.to_bits(), z.im.to_bits()))
                                .collect::<Vec<_>>(),
                            w.iter().map(|x| x.to_bits()).collect::<Vec<_>>(),
                            (s.re.to_bits(), s.im.to_bits()),
                            f.to_bits(),
                        ));
                    },
                );
                assert!(used);
                // Compare against the exact scalar formula in `place_with`.
                let mut placing_s = RowPlacing::new(op.cf(), op.geometry(), &row)
                    .unwrap()
                    .unwrap();
                for ch in 0..channels {
                    let cached =
                        filled.then(|| f32::from_bits(slots_b[ch].load(Ordering::Relaxed)));
                    match cached {
                        Some(w) if w <= 0.0 => continue,
                        Some(_) => {}
                        None if channel_flagged(row.flags, 4, ch) => continue,
                        None => {}
                    }
                    let Some((p, _)) = super::super::locate_sample(
                        op.cf(),
                        op.geometry(),
                        res.basis,
                        &row,
                        0,
                        (freqs[ch], None),
                        &mut placing_s,
                    ) else {
                        continue;
                    };
                    let weight = cached.unwrap_or_else(|| {
                        let w = sample_weight(
                            &weighting,
                            &row,
                            4,
                            Source::Channel(ch),
                            &p,
                            None,
                            (1.0, false),
                        );
                        if !filled && w > 0.0 {
                            slots_b[ch].store(w.to_bits(), Ordering::Relaxed);
                        }
                        w
                    });
                    if weight <= 0.0 {
                        continue;
                    }
                    let scale = Complex32::new(weight, 0.0);
                    let w64 = f64::from(weight);
                    let vals = (0..4)
                        .map(|pol| {
                            let val = row.values[ch * 4 + pol];
                            if narrow_scale {
                                ((val.re * weight).to_bits(), (val.im * weight).to_bits())
                            } else {
                                let z = Complex64::new(
                                    f64::from(val.re) * w64,
                                    f64::from(val.im) * w64,
                                );
                                ((z.re as f32).to_bits(), (z.im as f32).to_bits())
                            }
                        })
                        .collect::<Vec<_>>();
                    slow.push((
                        p.u.to_bits(),
                        p.v.to_bits(),
                        p.w.to_bits(),
                        p.spectral.to_bits(),
                        p.cf,
                        p.prediction_w_positive,
                        vals,
                        vec![weight.to_bits(); 4],
                        (scale.re.to_bits(), scale.im.to_bits()),
                        freqs[ch].to_bits(),
                    ));
                }
                assert_eq!(fast, slow, "narrow={narrow_scale} filled={filled}");
            }
        }
    }

    #[test]
    fn micro_bench_direct_uniform_3c75_like() {
        let op = test_op(4);
        let res = SpectralResampler::direct(op.basis()).unwrap();
        let channels = 64usize;
        let rows = 2000usize;
        let freqs: Vec<f64> = (0..channels).map(|c| 2.0e9 + c as f64 * 1.0e6).collect();
        let values: Vec<Complex32> = (0..channels * 4)
            .map(|i| Complex32::new((i as f32 * 0.1).sin(), (i as f32 * 0.13).cos()))
            .collect();
        let weights = vec![1.25_f32; channels * 4];
        let flags = vec![false; channels * 4];
        let slots: Vec<AtomicU32> = (0..rows * channels)
            .map(|_| AtomicU32::new(0.85_f32.to_bits()))
            .collect();
        let weighting = WeightingGeneration::Natural { taper: None };
        let uvws: Vec<[f64; 3]> = (0..rows)
            .map(|r| {
                let t = r as f64;
                [
                    100.0 + (t * 0.7).sin() * 300.0,
                    -80.0 + (t * 0.5).cos() * 250.0,
                    15.0,
                ]
            })
            .collect();
        let mk = |uvw| NativeRow {
            uvw_m: uvw,
            phase_shift_m: 0.0,
            pointing_offset_rad: [0.0; 2],
            frequencies_hz: &freqs,
            selection_centres_hz: None,
            values: &values,
            weights: &weights,
            flags: &flags,
            row_flag: false,
            context: RowContext {
                antennas: [0, 1],
                antenna_types: [0, 0],
                time_s: 0.0,
                field: 0,
                spectral_window: 0,
                parallactic_angle_rad: [0.0; 2],
                native_frequency_ratio: 1.0,
                original_uvw_m: None,
            },
        };
        let (mut fast_ms, mut scalar_ms, mut cnt) = (f64::INFINITY, f64::INFINITY, 0usize);
        for pass in 0..5 {
            let t0 = Instant::now();
            let mut acc_f = 0usize;
            for (r, &uvw) in uvws.iter().enumerate() {
                let row = mk(uvw);
                let sl = WeightSlots::DirectCache {
                    slots: &slots[r * channels..(r + 1) * channels],
                    filled: true,
                };
                res.place_each(&op, &weighting, &row, Some(sl), |p, v, w| {
                    acc_f += 1;
                    black_box((p.u, v[0], w[0]));
                })
                .unwrap();
            }
            let fm = t0.elapsed().as_secs_f64() * 1e3;

            let t1 = Instant::now();
            let mut acc_s = 0usize;
            for (r, &uvw) in uvws.iter().enumerate() {
                let row = mk(uvw);
                let mut placing = RowPlacing::new(op.cf(), op.geometry(), &row)
                    .unwrap()
                    .unwrap();
                let sl = WeightSlots::DirectCache {
                    slots: &slots[r * channels..(r + 1) * channels],
                    filled: true,
                };
                let mut vals = [Complex32::default(); 4];
                let mut wts = [0.0_f32; 4];
                for (ch, &freq_hz) in freqs.iter().enumerate() {
                    let wt = sl.cached_weight(ch).unwrap();
                    if wt <= 0.0 {
                        continue;
                    }
                    let Some((p, _)) = super::super::locate_sample(
                        op.cf(),
                        op.geometry(),
                        res.basis,
                        &row,
                        0,
                        (freq_hz, None),
                        &mut placing,
                    ) else {
                        continue;
                    };
                    let w64 = f64::from(wt);
                    for pol in 0..4 {
                        let z = row.values[ch * 4 + pol];
                        vals[pol] = Complex32::new(
                            (f64::from(z.re) * w64) as f32,
                            (f64::from(z.im) * w64) as f32,
                        );
                        wts[pol] = wt;
                    }
                    acc_s += 1;
                    black_box((p.u, vals[0], wts[0]));
                }
            }
            let sm = t1.elapsed().as_secs_f64() * 1e3;
            assert_eq!(acc_f, acc_s);
            if pass > 0 {
                fast_ms = fast_ms.min(fm);
                scalar_ms = scalar_ms.min(sm);
                cnt = acc_f;
            }
        }
        eprintln!(
            "direct_uniform 3c75_like ({cnt}): fast={fast_ms:.2}ms ({:.1}ns) scalar={scalar_ms:.2}ms ({:.1}ns) {:.2}x",
            fast_ms * 1e6 / cnt as f64,
            scalar_ms * 1e6 / cnt as f64,
            scalar_ms / fast_ms.max(1e-9),
        );
    }
}
