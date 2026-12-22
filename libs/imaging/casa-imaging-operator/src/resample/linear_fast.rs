// SPDX-License-Identifier: LGPL-3.0-or-later
//! Hoisted uniform-CF linear-cube placement fast path for single-pass
//! `place_each` / `place_each_located_counted` (e.g., `DataPsf` MC1 passes
//! with `StoredCube` or `Natural { taper: None }` weights and zero phase shift),
//! avoiding the scalar `for_each_sample` / `FineGrid` / `locate_sample` fallback.

use num_complex::Complex32;

use super::direct::UniformBounds;
use super::linear_pair::{FineCursor, ch_flagged, interp_and_scale_iquv, nat_wt};
use super::{NativeRow, PlaceStats, RowPlacing, Source, SpectralResampler};
use crate::convolution::{ConvolutionFunctionSet, GridEdge};
use crate::geometry::CellLocation;
use crate::operator::MeasurementOperator;
use crate::sample::{CfKey, Placement};
use crate::weighting::WeightingGeneration;

/// Interpolate 4 complex polarizations linearly between channels `left` and
/// `left + 1`, then multiply by `wt` in `f64` (matching `place_with` when
/// `narrow_scale == false && phase == 0.0` bit-for-bit).
#[inline]
fn interp_and_scale_iquv_f64(
    rv_all: &[Complex32],
    b: usize,
    (el, er, rf, wt): (bool, bool, f64, f32),
    out: &mut [Complex32; 4],
) {
    #[cfg(target_arch = "aarch64")]
    {
        use std::arch::aarch64::{
            vaddq_f32, vcvt_f32_f64, vcvt_f64_f32, vdupq_n_f32, vdupq_n_f64, vget_high_f32,
            vget_low_f32, vld1q_f32, vmulq_f32, vmulq_f64, vst1_f32,
        };
        let sp = rv_all.as_ptr().cast::<f32>();
        let dp = out.as_mut_ptr().cast::<f32>();
        // SAFETY: NEON is mandatory on AArch64; `Complex32` is `#[repr(C)]` two `f32`s
        // and callers guarantee `b + 8 <= rv_all.len()`.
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
    }
    #[cfg(not(target_arch = "aarch64"))]
    {
        let (lf, rff, w64) = ((1.0 - rf) as f32, rf as f32, f64::from(wt));
        for p in 0..4 {
            let v = if el {
                rv_all[b + p]
            } else if er {
                rv_all[b + 4 + p]
            } else {
                rv_all[b + p] * lf + rv_all[b + 4 + p] * rff
            };
            out[p] = Complex32::new(
                (f64::from(v.re) * w64) as f32,
                (f64::from(v.im) * w64) as f32,
            );
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn run_linear_iquv<const USE_STORED: bool, const WITH_LOC: bool, const NARROW_SCALE: bool>(
    row: &NativeRow<'_>,
    stored: &[f32],
    key: CfKey,
    bounds: UniformBounds,
    ov: u16,
    grad: [f32; 2],
    mut cur: FineCursor,
    nc: u32,
    mut sample: impl FnMut(
        Placement,
        Option<CellLocation>,
        &[Complex32],
        &[f32],
        Source,
        Complex32,
        f64,
    ),
) -> u64 {
    let (nat, fl, rv_all, rw_all, uvw) = (
        row.frequencies_hz,
        row.flags,
        row.values,
        row.weights,
        row.uvw_m,
    );
    let (f0, inc, count) = (cur.start, cur.inc, cur.count);
    let mut vals = [Complex32::default(); 4];
    let mut emitted = 0u64;
    let mut lf_ch = ch_flagged(fl, 4, 0);
    for left in 0..nat.len() - 1 {
        if cur.next >= count {
            break;
        }
        let (rf_ch, lhz, rhz) = (ch_flagged(fl, 4, left + 1), nat[left], nat[left + 1]);
        if lf_ch && rf_ch {
            cur.seek(rhz, true, nc);
            lf_ch = true;
            continue;
        }
        let (span, b) = (rhz - lhz, left * 4);
        let (wl, wr) = if USE_STORED {
            (stored[left], stored[left + 1])
        } else {
            (nat_wt(rw_all, 4, left), nat_wt(rw_all, 4, left + 1))
        };
        if !lf_ch && !rf_ch && wl <= 0.0 && wr <= 0.0 {
            cur.seek(rhz, true, nc);
            lf_ch = rf_ch;
            continue;
        }
        while cur.next < count {
            let f = f0 + cur.next as f64 * inc;
            if f < lhz {
                cur.advance();
                continue;
            }
            if f > rhz {
                break;
            }
            let rf = ((f - lhz) / span).clamp(0.0, 1.0);
            let (el, er) = (rf <= f64::EPSILON, rf >= 1.0 - f64::EPSILON);
            let flagged = (el && lf_ch) || (er && rf_ch) || (!el && !er && (lf_ch || rf_ch));
            if !flagged {
                let wt = if USE_STORED {
                    if el {
                        wl
                    } else if er || rf > 0.5 {
                        wr
                    } else {
                        wl
                    }
                } else if el {
                    wl
                } else if er {
                    wr
                } else {
                    wl + (wr - wl) * rf as f32
                };
                if wt > 0.0 {
                    let located = if WITH_LOC {
                        bounds
                            .locate_one_loc(uvw, f, ov)
                            .map(|(u, v, w, l)| (u, v, w, Some(l)))
                    } else {
                        bounds.locate_one(uvw, f).map(|(u, v, w)| (u, v, w, None))
                    };
                    if let Some((u, v, w, loc)) = located {
                        if NARROW_SCALE {
                            interp_and_scale_iquv::<false>(
                                rv_all,
                                b,
                                (el, er, rf, wt),
                                Complex32::new(wt, 0.0),
                                &mut vals,
                            );
                        } else {
                            interp_and_scale_iquv_f64(rv_all, b, (el, er, rf, wt), &mut vals);
                        }
                        let wts = [wt; 4];
                        emitted += 1;
                        sample(
                            Placement {
                                u,
                                v,
                                w,
                                prediction_w_positive: w > 0.0,
                                phase: 0.0,
                                plane: cur.plane,
                                spectral: 0.0,
                                cf: key,
                                gradient: grad,
                            },
                            loc,
                            &vals,
                            &wts,
                            Source::Pair {
                                left,
                                right_factor: rf,
                            },
                            Complex32::new(wt, 0.0),
                            f,
                        );
                    }
                }
            }
            cur.advance();
        }
        lf_ch = rf_ch;
    }
    emitted
}

impl SpectralResampler {
    /// Hoisted fast path for ascending, uniform-CF, whole-edge, zero-phase,
    /// 4-polarization linear-cube rows with `StoredCube` or
    /// `Natural { taper: None }` weights (e.g., `DataPsf` MC1 passes).
    #[allow(clippy::too_many_arguments)]
    pub(super) fn try_place_linear_uniform<const WITH_LOC: bool>(
        &self,
        cf: &dyn ConvolutionFunctionSet,
        operator: &MeasurementOperator,
        weighting: &WeightingGeneration,
        row: &NativeRow<'_>,
        npol: usize,
        (narrow_scale, stored): (bool, Option<&[f32]>),
        placing: &mut RowPlacing,
        stats: Option<&mut PlaceStats>,
        sample: impl FnMut(
            Placement,
            Option<CellLocation>,
            &[Complex32],
            &[f32],
            Source,
            Complex32,
            f64,
        ),
    ) -> bool {
        let Some(ax) = self.linear_axis() else {
            return false;
        };
        let nat_fast =
            stored.is_none() && matches!(weighting, WeightingGeneration::Natural { taper: None });
        if npol != 4
            || row.frequencies_hz.len() <= 1
            || row.phase_shift_m != 0.0
            || (stored.is_none() && !nat_fast)
            || cf.grid_edge() != GridEdge::Whole
            || cf.weighs_samples_off_the_grid()
        {
            return false;
        }
        let Some(key) = placing.uniform else {
            return false;
        };
        let pair = self.prediction_pair(row.frequencies_hz, row.selection_centres_hz);
        let Some((cur, _)) = FineCursor::compile(ax, pair, row.frequencies_hz[0]) else {
            return true;
        };
        if !cur.asc {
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
        let (ov, grad, nc) = (placing.oversampling, placing.gradient, ax.channels);
        let emitted = match (stored, narrow_scale) {
            (Some(s), false) => run_linear_iquv::<true, WITH_LOC, false>(
                row, s, key, bounds, ov, grad, cur, nc, sample,
            ),
            (Some(s), true) => run_linear_iquv::<true, WITH_LOC, true>(
                row, s, key, bounds, ov, grad, cur, nc, sample,
            ),
            (None, false) => run_linear_iquv::<false, WITH_LOC, false>(
                row,
                &[],
                key,
                bounds,
                ov,
                grad,
                cur,
                nc,
                sample,
            ),
            (None, true) => run_linear_iquv::<false, WITH_LOC, true>(
                row,
                &[],
                key,
                bounds,
                ov,
                grad,
                cur,
                nc,
                sample,
            ),
        };
        if let Some(stats) = stats {
            stats.iquv_fast_rows += 1;
            stats.iquv_fast += emitted;
        }
        true
    }
}

#[cfg(test)]
#[path = "linear_fast_tests.rs"]
mod tests;
