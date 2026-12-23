// SPDX-License-Identifier: LGPL-3.0-or-later
//! Hoisted uniform-CF linear-cube placement fast path for single-pass
//! `place_each` / `place_each_located_counted` (e.g., `DataPsf` MC1 passes and
//! MC2+ cube-density `DirectCache` passes with `StoredCube`, promoted
//! `DirectCache`, or `Natural { taper: None }` weights and zero phase shift),
//! avoiding the scalar `for_each_sample` / `FineGrid` / `locate_sample` fallback.

use num_complex::{Complex32, Complex64};

use super::direct::UniformBounds;
use super::linear_kernel::{FineCursor, ch_flagged, interp_and_scale, nat_wt, promote_cube_slots};
use super::weights::cube_channel_weight;
use super::{NativeRow, PlaceStats, RowPlacing, Source, SpectralAxis, SpectralResampler};
use crate::WeightSlots;
use crate::convolution::{ConvolutionFunctionSet, GridEdge};
use crate::geometry::CellLocation;
use crate::operator::MeasurementOperator;
use crate::sample::{CfKey, Placement};
use crate::weighting::WeightingGeneration;

struct LinearRunCtx<'a> {
    weighting: &'a WeightingGeneration,
    d_axis: Option<&'a SpectralAxis>,
    wt_ctx: (f64, bool),
    partial_cache: bool,
    fill_slots: Option<WeightSlots<'a>>,
    key: CfKey,
    bounds: UniformBounds,
    ov: u16,
    grad: [f32; 2],
    nc: u32,
}

#[cold]
#[inline(never)]
fn eval_missing_cube_weight(
    ctx: &LinearRunCtx<'_>,
    row: &NativeRow<'_>,
    npol: usize,
    ch: usize,
) -> f32 {
    ctx.d_axis.map_or(0.0, |d_ax| {
        cube_channel_weight(ctx.weighting, row, npol, ch, d_ax, ctx.wt_ctx)
    })
}

fn run_linear<
    const NPOL: usize,
    const USE_STORED: bool,
    const WITH_LOC: bool,
    const NARROW_SCALE: bool,
>(
    row: &NativeRow<'_>,
    stored: &[f32],
    mut cache_buf: Option<&mut [f32]>,
    ctx: &LinearRunCtx<'_>,
    mut cur: FineCursor,
    mut sample: impl FnMut(
        Placement,
        Option<CellLocation>,
        &[Complex32],
        &[f32],
        Source,
        Complex32,
        f64,
    ),
) -> (u64, u64) {
    let (nat, fl, rv_all, rw_all, uvw) = (
        row.frequencies_hz,
        row.flags,
        row.values,
        row.weights,
        row.uvw_m,
    );
    let (f0, inc, count) = (cur.start, cur.inc, cur.count);
    let (bounds, key, ov, grad, nc) = (ctx.bounds, ctx.key, ctx.ov, ctx.grad, ctx.nc);
    let mut vals = [Complex32::default(); NPOL];
    let mut emitted = 0u64;
    let mut partial = 0u64;
    let mut lf_ch = ch_flagged::<NPOL>(fl, 0);
    for left in 0..nat.len() - 1 {
        if cur.next >= count {
            break;
        }
        let (rf_ch, lhz, rhz) = (ch_flagged::<NPOL>(fl, left + 1), nat[left], nat[left + 1]);
        if lf_ch && rf_ch {
            cur.seek(rhz, true, nc);
            lf_ch = true;
            continue;
        }
        let (span, b) = (rhz - lhz, left * NPOL);
        let (mut wl, mut wr) = if USE_STORED {
            if let Some(buf) = cache_buf.as_deref() {
                (buf[left], buf[left + 1])
            } else {
                (stored[left], stored[left + 1])
            }
        } else {
            (
                nat_wt::<NPOL>(rw_all, left),
                nat_wt::<NPOL>(rw_all, left + 1),
            )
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
                let mut wt = if USE_STORED {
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
                if USE_STORED && ctx.partial_cache && wt.is_nan() {
                    let located = if WITH_LOC {
                        bounds
                            .locate_one_loc(uvw, f, ov)
                            .map(|(u, v, w, l)| (u, v, w, Some(l)))
                    } else {
                        bounds.locate_one(uvw, f).map(|(u, v, w)| (u, v, w, None))
                    };
                    if let Some((u, v, w, loc)) = located {
                        let ch = if !el && (er || rf > 0.5) {
                            left + 1
                        } else {
                            left
                        };
                        wt = eval_missing_cube_weight(ctx, row, NPOL, ch);
                        if let Some(buf) = cache_buf.as_deref_mut() {
                            buf[ch] = wt;
                        }
                        if ch == left {
                            wl = wt;
                        } else {
                            wr = wt;
                        }
                        if let Some(slot) = ctx.fill_slots {
                            slot.keep_cached_cube(ch, wt);
                        }
                        partial += 1;
                        if wt > 0.0 {
                            interp_and_scale::<NPOL, false, NARROW_SCALE>(
                                rv_all,
                                b,
                                (el, er, rf, wt),
                                Complex64::default(),
                                &mut vals,
                            );
                            let wts = [wt; NPOL];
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
                } else if wt > 0.0 {
                    let located = if WITH_LOC {
                        bounds
                            .locate_one_loc(uvw, f, ov)
                            .map(|(u, v, w, l)| (u, v, w, Some(l)))
                    } else {
                        bounds.locate_one(uvw, f).map(|(u, v, w)| (u, v, w, None))
                    };
                    if let Some((u, v, w, loc)) = located {
                        interp_and_scale::<NPOL, false, NARROW_SCALE>(
                            rv_all,
                            b,
                            (el, er, rf, wt),
                            Complex64::default(),
                            &mut vals,
                        );
                        let wts = [wt; NPOL];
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
    (emitted, partial)
}

fn dispatch_npol<const NPOL: usize, const WITH_LOC: bool>(
    row: &NativeRow<'_>,
    stored: Option<&[f32]>,
    cache_buf: Option<&mut [f32]>,
    narrow_scale: bool,
    ctx: &LinearRunCtx<'_>,
    cur: FineCursor,
    sample: impl FnMut(Placement, Option<CellLocation>, &[Complex32], &[f32], Source, Complex32, f64),
) -> (u64, u64) {
    let use_stored = stored.is_some() || cache_buf.is_some();
    let stored_slice = stored.unwrap_or(&[]);
    match (use_stored, narrow_scale) {
        (true, false) => run_linear::<NPOL, true, WITH_LOC, false>(
            row,
            stored_slice,
            cache_buf,
            ctx,
            cur,
            sample,
        ),
        (true, true) => {
            run_linear::<NPOL, true, WITH_LOC, true>(row, stored_slice, cache_buf, ctx, cur, sample)
        }
        (false, false) => {
            run_linear::<NPOL, false, WITH_LOC, false>(row, &[], None, ctx, cur, sample)
        }
        (false, true) => {
            run_linear::<NPOL, false, WITH_LOC, true>(row, &[], None, ctx, cur, sample)
        }
    }
}

impl SpectralResampler {
    /// Hoisted fast path for ascending, uniform-CF, whole-edge, zero-phase,
    /// `NPOL ∈ {1, 2, 4}` linear-cube rows with `StoredCube`, promoted
    /// cube-density `DirectCache`, or `Natural { taper: None }` weights.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn try_place_linear_uniform<const WITH_LOC: bool>(
        &self,
        cf: &dyn ConvolutionFunctionSet,
        operator: &MeasurementOperator,
        weighting: &WeightingGeneration,
        row: &NativeRow<'_>,
        npol: usize,
        (narrow_scale, stored, slots, density_axis): (
            bool,
            Option<&[f32]>,
            Option<WeightSlots<'_>>,
            Option<&SpectralAxis>,
        ),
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
        let nat_len = row.frequencies_hz.len();
        let can_promote = density_axis.is_some()
            && matches!(slots, Some(WeightSlots::DirectCache { filled: true, .. }));
        let can_fill_cube = density_axis.is_some()
            && stored.is_none()
            && nat_len <= 512
            && matches!(
                slots,
                Some(WeightSlots::DirectCache { filled: false, .. }) | None
            );
        let nat_ok =
            stored.is_none() && matches!(weighting, WeightingGeneration::Natural { taper: None });
        if !matches!(npol, 1 | 2 | 4)
            || nat_len <= 1
            || row.phase_shift_m != 0.0
            || (stored.is_none() && !can_promote && !can_fill_cube && !nat_ok)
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
        let mut cache_buf = [0.0_f32; 512];
        let (stored, cache_mut, partial_cache, fill_slots) = if can_fill_cube {
            cache_buf[..nat_len].fill(f32::NAN);
            (
                None,
                Some(&mut cache_buf[..nat_len]),
                true,
                match slots {
                    Some(slot @ WeightSlots::DirectCache { filled: false, .. }) => Some(slot),
                    _ => None,
                },
            )
        } else {
            let (s, cube_slots) = promote_cube_slots(
                stored,
                density_axis.is_some(),
                slots,
                row.flags,
                npol,
                nat_len,
                &mut cache_buf,
            );
            (s, None, cube_slots.is_some(), None)
        };
        let nat_fast = stored.is_none()
            && cache_mut.is_none()
            && matches!(weighting, WeightingGeneration::Natural { taper: None });
        if stored.is_none() && cache_mut.is_none() && !nat_fast {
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
        let ctx = LinearRunCtx {
            weighting,
            d_axis: density_axis,
            wt_ctx: (self.density_wavelength_scale, self.rest_aw_density),
            partial_cache,
            fill_slots,
            key,
            bounds,
            ov: placing.oversampling,
            grad: placing.gradient,
            nc: ax.channels,
        };
        let (emitted, partial) = match npol {
            1 => dispatch_npol::<1, WITH_LOC>(
                row,
                stored,
                cache_mut,
                narrow_scale,
                &ctx,
                cur,
                sample,
            ),
            2 => dispatch_npol::<2, WITH_LOC>(
                row,
                stored,
                cache_mut,
                narrow_scale,
                &ctx,
                cur,
                sample,
            ),
            4 => dispatch_npol::<4, WITH_LOC>(
                row,
                stored,
                cache_mut,
                narrow_scale,
                &ctx,
                cur,
                sample,
            ),
            _ => return false,
        };
        if let Some(stats) = stats {
            stats.iquv_fast_rows += 1;
            stats.iquv_fast += emitted;
            stats.linear_partial_cache_samples += partial;
        }
        true
    }
}

#[cfg(test)]
#[path = "linear_fast_tests.rs"]
mod tests;
