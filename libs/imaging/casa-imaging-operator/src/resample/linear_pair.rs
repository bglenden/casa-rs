// SPDX-License-Identifier: LGPL-3.0-or-later
//! Fast per-row planner for fused two-plane linear-cube residual placement
//! ([`SpectralResampler::place_each_linear_pair`]).

use num_complex::Complex32;

use super::direct::UniformBounds;
use super::fine_grid::IntegralWidths;
use super::weights::{ZERO_WEIGHT_BITS, cube_source_channel, sample_weight};
use super::{
    NativeRow, Order, PlaceStats, RowPlacing, Sampling, Source as SampleSource, SpectralAxis,
    SpectralResampler, WeightSlots, is_autocorrelation, locate_sample,
};
use crate::accumulator::PlaneRange;
use crate::convolution::{ConvolutionFunctionSet, GridEdge};
use crate::error::OperatorError;
use crate::geometry::{CellLocation, GridGeometry};
use crate::native::NO_CELL;
use crate::operator::{Basis, MeasurementOperator};
use crate::sample::{CfKey, Placement};
use crate::weighting::{SPEED_OF_LIGHT_M_PER_S, WeightingGeneration};

const PLANE_CACHE_SLOTS: usize = 4;
const PHASE_RESYNC_STEPS: u32 = 64;
const PHASE_RECURRENCE_LIMIT_RAD: f64 = 1.0e4;

type LinearLeg = Option<(u32, f64, Complex32, CfKey, bool)>;

#[derive(Clone, Copy)]
struct NativeLegs {
    planes: [u32; 2],
    weights: [f64; 2],
}

impl NativeLegs {
    const EMPTY: Self = Self {
        planes: [NO_CELL; 2],
        weights: [0.0; 2],
    };

    #[inline]
    fn push(&mut self, plane: u32, weight: f64) -> bool {
        if weight == 0.0 {
            return true;
        }
        for s in 0..2 {
            if self.planes[s] == plane {
                self.weights[s] += weight;
                return true;
            }
            if self.planes[s] == NO_CELL {
                (self.planes[s], self.weights[s]) = (plane, weight);
                return true;
            }
        }
        false
    }

    #[inline]
    fn merge(l: Self, ls: f64, r: Self, rs: f64) -> Option<Self> {
        let mut out = Self::EMPTY;
        for (legs, k) in [(l, ls), (r, rs)] {
            for s in 0..2 {
                if legs.planes[s] != NO_CELL && !out.push(legs.planes[s], legs.weights[s] * k) {
                    return None;
                }
            }
        }
        Some(out)
    }
}

#[derive(Clone, Copy)]
struct CachedPlane {
    plane: u32,
    hit: bool,
    w_pos: bool,
    cf: CfKey,
    hz: f64,
    conj: (f64, f64),
}

impl CachedPlane {
    const EMPTY: Self = Self {
        plane: NO_CELL,
        hit: false,
        w_pos: false,
        cf: CfKey::new(0, 0),
        hz: 0.0,
        conj: (1.0, 0.0),
    };
}

#[derive(Clone, Copy)]
struct ResolvedLegs {
    raw: NativeLegs,
    planes: [CachedPlane; 2],
}

struct PhaseTracker {
    resync: u32,
    step: (f64, f64),
    cur: (f64, f64),
    prev: usize,
    steps: u32,
}

impl PhaseTracker {
    #[inline]
    fn new(shift_m: f64, f0: f64, inc: f64, n: usize) -> Self {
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
    fn phasor(&mut self, next: usize, rad: f64) -> (f64, f64) {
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
    fn freq(&self) -> f64 {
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

struct RowPlanner<'a> {
    cf: &'a dyn ConvolutionFunctionSet,
    geo: &'a GridGeometry,
    basis: Basis,
    row: &'a NativeRow<'a>,
    edge: GridEdge,
    weighs_off: bool,
    uniform: Option<CfKey>,
    hs: [i64; 2],
    dims: [i64; 2],
    half: [f64; 2],
    scale: [f64; 2],
    grad: [f32; 2],
    pfac: f64,
    ax: &'a SpectralAxis,
    nw: f64,
    active: PlaneRange,
    per_ch: usize,
    fstart: f64,
    finc: f64,
    pts: usize,
    cache: [CachedPlane; PLANE_CACHE_SLOTS],
    int_b: (f64, f64),
    int_p: CachedPlane,
}

impl<'a> RowPlanner<'a> {
    #[allow(clippy::too_many_arguments)]
    fn new(
        cf: &'a dyn ConvolutionFunctionSet,
        geo: &'a GridGeometry,
        basis: Basis,
        row: &'a NativeRow<'a>,
        pl: &mut RowPlacing,
        ax: &'a SpectralAxis,
        nw: f64,
        active: PlaneRange,
        per_ch: usize,
    ) -> Self {
        let (edge, weighs_off, uniform) =
            (cf.grid_edge(), cf.weighs_samples_off_the_grid(), pl.uniform);
        let h = uniform.map_or([0, 0], |k| {
            let (ov, h) = (
                cf.gridding_oversampling(k),
                if weighs_off {
                    [0, 0]
                } else {
                    cf.placement_half_support(k, &mut pl.hold)
                },
            );
            (pl.key, pl.oversampling, pl.half_support) = (Some(k), ov, h);
            h
        });
        let ([nx, ny], finc) = (geo.grid_shape(), ax.increment_hz / per_ch as f64);
        let fstart = if per_ch > 1 {
            ax.first_hz - ax.increment_hz / 2.0 + finc / 2.0
        } else {
            ax.first_hz
        };
        Self {
            cf,
            geo,
            basis,
            row,
            edge,
            weighs_off,
            uniform,
            hs: [i64::from(h[0]), i64::from(h[1])],
            dims: [nx as i64, ny as i64],
            half: [(nx / 2) as f64, (ny / 2) as f64],
            scale: geo.scale(),
            grad: pl.gradient,
            pfac: std::f64::consts::TAU * row.phase_shift_m,
            ax,
            nw,
            active,
            per_ch,
            fstart,
            finc,
            pts: ax.channels as usize * per_ch,
            cache: [CachedPlane::EMPTY; PLANE_CACHE_SLOTS],
            int_b: (f64::INFINITY, f64::NEG_INFINITY),
            int_p: CachedPlane::EMPTY,
        }
    }

    #[inline]
    fn in_int(&self, f: f64) -> bool {
        f >= self.int_b.0 && f <= self.int_b.1
    }

    #[inline]
    fn coords_u(&self, f: f64) -> Option<(f64, f64, f64, f64, i64, i64)> {
        let s = f / SPEED_OF_LIGHT_M_PER_S;
        let (u, v) = (self.row.uvw_m[0] * s, self.row.uvw_m[1] * s);
        let (x, y) = (
            (u * self.scale[0] + self.half[0]).round() as i64,
            (v * self.scale[1] + self.half[1]).round() as i64,
        );
        let ok = match self.edge {
            GridEdge::Whole => {
                self.weighs_off
                    || (x - self.hs[0] >= 0
                        && x + self.hs[0] < self.dims[0]
                        && y - self.hs[1] >= 0
                        && y + self.hs[1] < self.dims[1])
            }
            GridEdge::Clipped | GridEdge::Sectioned => {
                x + self.hs[0] >= 0
                    && x - self.hs[0] < self.dims[0]
                    && y + self.hs[1] >= 0
                    && y - self.hs[1] < self.dims[1]
            }
        };
        ok.then(|| (u, v, self.row.uvw_m[2] * s, s, x, y))
    }

    #[inline]
    fn locate(&self, plane: u32, f: f64, pl: &mut RowPlacing) -> Option<(Placement, CellLocation)> {
        let Some(cf) = self.uniform else {
            return locate_sample(
                self.cf,
                self.geo,
                self.basis,
                self.row,
                plane,
                (f, None),
                pl,
            );
        };
        let (u, v, w, s, x, y) = self.coords_u(f)?;
        let ov = pl.oversampling;
        let fine_centre = f64::from(CellLocation::fine_centre(ov));
        let ov_f = f64::from(ov);
        let ox = ((x as f64 - (u * self.scale[0] + self.half[0])) * ov_f).round() + fine_centre;
        let oy = ((y as f64 - (v * self.scale[1] + self.half[1])) * ov_f).round() + fine_centre;
        Some((
            Placement {
                u,
                v,
                w,
                prediction_w_positive: w > 0.0,
                phase: self.pfac * s,
                plane,
                spectral: 0.0,
                cf,
                gradient: self.grad,
            },
            CellLocation {
                x,
                y,
                ox: ox as u16,
                oy: oy as u16,
            },
        ))
    }

    #[inline]
    fn resolve_plane(&mut self, pl: &mut RowPlacing, plane: u32) -> CachedPlane {
        let sl = (plane as usize) & (PLANE_CACHE_SLOTS - 1);
        if self.cache[sl].plane == plane {
            return self.cache[sl];
        }
        let hz = self.ax.centre_hz(plane);
        let hit = if let Some(cf) = self.uniform {
            self.coords_u(hz)
                .map(|(_, _, w, s, _, _)| (w > 0.0, cf, self.pfac * s))
        } else {
            locate_sample(
                self.cf,
                self.geo,
                self.basis,
                self.row,
                plane,
                (hz, None),
                pl,
            )
            .map(|(p, _)| (p.prediction_w_positive, p.cf, p.phase))
        }
        .map(|(w_pos, cf, ph)| {
            let conj = if self.pfac == 0.0 {
                (1.0, 0.0)
            } else {
                let (s, c) = ph.sin_cos();
                (c, -s)
            };
            CachedPlane {
                plane,
                hit: true,
                w_pos,
                cf,
                hz,
                conj,
            }
        });
        self.cache[sl] = hit.unwrap_or(CachedPlane {
            plane,
            ..CachedPlane::EMPTY
        });
        self.cache[sl]
    }

    fn native_legs(&mut self, pl: &mut RowPlacing, f: f64) -> ResolvedLegs {
        if self.in_int(f) {
            return ResolvedLegs {
                raw: NativeLegs {
                    planes: [self.int_p.plane, NO_CELL],
                    weights: [1.0, 0.0],
                },
                planes: [self.int_p, CachedPlane::EMPTY],
            };
        }
        let mut raw = NativeLegs::EMPTY;
        if self.ax.nearest_channel(f).is_some() || self.ax.in_halo(f, self.nw, Order::Linear) {
            let pos = (f - self.fstart) / self.finc;
            let l = (pos.floor().max(0.0) as usize).min(self.pts - 2);
            let (p0, p1) = ((l / self.per_ch) as u32, ((l + 1) / self.per_ch) as u32);
            if p0 == p1 && pos >= 0.0 && pos < (self.pts - 1) as f64 {
                if self.active.contains(p0) {
                    raw = NativeLegs {
                        planes: [p0, NO_CELL],
                        weights: [1.0, 0.0],
                    };
                }
            } else {
                let f0 = self.fstart + l as f64 * self.finc;
                let fr = (f - f0) / ((self.fstart + (l + 1) as f64 * self.finc) - f0);
                if self.active.contains(p0) {
                    raw.push(p0, 1.0 - fr);
                }
                if self.active.contains(p1) {
                    raw.push(p1, fr);
                }
            }
        }
        let mut res = ResolvedLegs {
            raw,
            planes: [CachedPlane::EMPTY; 2],
        };
        if raw.planes[0] != NO_CELL {
            res.planes[0] = self.resolve_plane(pl, raw.planes[0]);
            if raw.planes[1] != NO_CELL {
                res.planes[1] = self.resolve_plane(pl, raw.planes[1]);
            } else if self.per_ch >= 2 && raw.weights[0] == 1.0 {
                let b = raw.planes[0] as usize * self.per_ch;
                let (a, z) = (
                    self.fstart + b as f64 * self.finc,
                    self.fstart + (b + self.per_ch - 1) as f64 * self.finc,
                );
                let (lo, hi) = (a.min(z), a.max(z));
                let g = 16.0
                    * (self.fstart.abs().max(lo.abs()).max(hi.abs()) * f64::EPSILON
                        + self.finc.abs() * f64::EPSILON);
                if lo + g < hi - g {
                    (self.int_b, self.int_p) = ((lo + g, hi - g), res.planes[0]);
                }
            }
        }
        res
    }
}

#[inline]
fn build_leg(c: &CachedPlane, beta: f64, f: f64, has_p: bool, (cr, ci): (f64, f64)) -> LinearLeg {
    if !c.hit {
        return None;
    }
    let fs = if c.hz == f { 1.0 } else { c.hz / f };
    let a = if !has_p || c.hz == f {
        Complex32::new(beta as f32, 0.0)
    } else {
        Complex32::new(
            (beta * (cr * c.conj.0 - ci * c.conj.1)) as f32,
            (beta * (ci * c.conj.0 + cr * c.conj.1)) as f32,
        )
    };
    Some((c.plane, fs, a, c.cf, c.w_pos))
}

fn resolve_pair(
    l: &ResolvedLegs,
    r: &ResolvedLegs,
    rf: f64,
    f: f64,
    has_p: bool,
    ph: (f64, f64),
) -> Option<[LinearLeg; 2]> {
    let m = if rf <= f64::EPSILON {
        l.raw
    } else if rf >= 1.0 - f64::EPSILON {
        r.raw
    } else {
        NativeLegs::merge(l.raw, 1.0 - rf, r.raw, rf)?
    };
    let (mut out, mut n) = ([None, None], 0);
    for s in 0..2 {
        let p = m.planes[s];
        if p == NO_CELL {
            break;
        }
        let c = [(l, 0), (l, 1), (r, 0), (r, 1)]
            .into_iter()
            .find(|(x, i)| x.raw.planes[*i] == p)
            .map(|(x, i)| &x.planes[i])?;
        if let Some(leg) = build_leg(c, m.weights[s], f, has_p, ph) {
            out[n] = Some(leg);
            n += 1;
        }
    }
    Some(out)
}

/// O(1) / O(log N) exact equivalent of `interpolated_planes` for uniform
/// non-tabular, non-reporting linear axes over a monotonic `native` slice.
fn fast_planes(ax: &SpectralAxis, nat: &[f64], nw: f64) -> Option<std::ops::RangeInclusive<u32>> {
    let n = nat.len();
    if n == 0 {
        return None;
    }
    if let (Some(c0), Some(c1)) = (ax.nearest_channel(nat[0]), ax.nearest_channel(nat[n - 1])) {
        return Some((if c0 == c1 { 0 } else { c0.min(c1) })..=c0.max(c1));
    }
    let (asc, f0, inc, cf) = (
        nat[n - 1] >= nat[0],
        ax.first_hz,
        ax.increment_hz,
        f64::from(ax.channels),
    );
    let rnd = |f: f64| ((f - f0) / inc + 0.5).floor();
    let (lo_i, hi_i) = if asc == (inc > 0.0) {
        (
            nat.partition_point(|&f| rnd(f) < 0.0),
            nat.partition_point(|&f| rnd(f) < cf),
        )
    } else {
        (
            nat.partition_point(|&f| rnd(f) >= cf),
            nat.partition_point(|&f| rnd(f) >= 0.0),
        )
    };
    let (beyond, w, lim) = (f0 + cf * inc, nw.abs(), Order::Linear.halo() * nw.abs());
    let (al, ah) = (f0.min(beyond), f0.max(beyond));
    if lo_i >= hi_i {
        let (x, y) = (nat[0], nat[n - 1]);
        let ok = (x > al - lim && x < al + 0.5 * w && y > al - lim && y < al + 0.5 * w)
            || (x > ah - 0.5 * w && x < ah + lim && y > ah - 0.5 * w && y < ah + lim)
            || (ax.in_halo(x, nw, Order::Linear)
                && ax.in_halo(y, nw, Order::Linear)
                && !nat.iter().any(|&f| !ax.in_halo(f, nw, Order::Linear)));
        return ok.then_some(0..=ax.channels - 1);
    }
    let open = |s: &[f64], lo: f64, hi: f64| {
        if lo >= hi || s.is_empty() {
            return false;
        }
        let i = if asc {
            s.partition_point(|&f| f <= lo)
        } else {
            s.partition_point(|&f| f >= hi)
        };
        i < s.len() && if asc { s[i] < hi } else { s[i] > lo }
    };
    let (ca, cb) = (
        ax.nearest_channel(nat[lo_i])?,
        ax.nearest_channel(nat[hi_i - 1])?,
    );
    let h = |s: &[f64]| open(s, al - lim, al + 0.5 * w) || open(s, ah - 0.5 * w, ah + lim);
    Some(
        (if h(&nat[..lo_i]) || h(&nat[hi_i..]) || ca == cb {
            0
        } else {
            ca.min(cb)
        })..=ca.max(cb),
    )
}

#[inline]
pub(super) fn ch_flagged(fl: &[bool], npol: usize, ch: usize) -> bool {
    let b = ch * npol;
    match npol {
        1 => fl[b],
        2 => fl[b] | fl[b + 1],
        4 => (fl[b] | fl[b + 1]) | (fl[b + 2] | fl[b + 3]),
        _ => fl[b..b + npol].iter().any(|&f| f),
    }
}

#[inline]
pub(super) fn nat_wt(ws: &[f32], npol: usize, ch: usize) -> f32 {
    let w = (ws[ch * npol] + ws[ch * npol + npol - 1]) / 2.0;
    if !w.is_finite() || w <= 0.0 { 0.0 } else { w }
}

struct EmitState<'a> {
    cur: FineCursor,
    placing: RowPlacing,
    ph: PhaseTracker,
    ll: Option<ResolvedLegs>,
    rl: Option<ResolvedLegs>,
    vals: [Complex32; 4],
    wts: [f32; 4],
    stored: Option<&'a [f32]>,
    cube_slots: Option<WeightSlots<'a>>,
    d_axis: Option<&'a SpectralAxis>,
    weighting: &'a WeightingGeneration,
    nat_fast: bool,
    wt_ctx: (f64, bool),
    has_p: bool,
    emit_gen_count: u64,
    iquv_fast_count: u64,
    partial_cache_count: u64,
}

fn emit_gen<const WITH_LOC: bool>(
    st: &mut EmitState<'_>,
    pl: &mut RowPlanner<'_>,
    npol: usize,
    (left, lhz, rhz, f, rf): (usize, f64, f64, f64, f64),
    (lf_ch, rf_ch): (bool, bool),
    sample: &mut impl FnMut(Placement, Option<CellLocation>, &[Complex32], &[f32], [LinearLeg; 2]),
) -> bool {
    let (el, er) = (rf <= f64::EPSILON, rf >= 1.0 - f64::EPSILON);
    if (el && lf_ch) || (er && rf_ch) || (!el && !er && (lf_ch || rf_ch)) {
        return true;
    }
    let Some((p, loc)) = pl.locate(st.cur.plane, f, &mut st.placing) else {
        return true;
    };
    let src = SampleSource::Pair {
        left,
        right_factor: rf,
    };
    // Only trust `st.stored` directly when it is not a partial promoted
    // `DirectCache` (when `st.cube_slots` is `Some`, uncached slots hold NaN).
    let wt = if let Some(s) = st.stored
        && st.cube_slots.is_none()
    {
        s[cube_source_channel(src)]
    } else if let Some(slot) = st.cube_slots
        && let Some(cached) = slot.cached_cube_weight(cube_source_channel(src))
    {
        cached
    } else if st.nat_fast {
        if el {
            nat_wt(pl.row.weights, npol, left)
        } else if er {
            nat_wt(pl.row.weights, npol, left + 1)
        } else {
            let l = nat_wt(pl.row.weights, npol, left);
            l + (nat_wt(pl.row.weights, npol, left + 1) - l) * rf as f32
        }
    } else {
        let w = sample_weight(st.weighting, pl.row, npol, src, &p, st.d_axis, st.wt_ctx);
        if let Some(slot) = st.cube_slots {
            slot.keep_cached_cube(cube_source_channel(src), w);
        }
        w
    };
    if wt <= 0.0 {
        return true;
    }
    let ph = st.ph.phasor(st.cur.next, p.phase);
    let legs = if el {
        let l = st
            .ll
            .get_or_insert_with(|| pl.native_legs(&mut st.placing, lhz));
        resolve_pair(l, l, 0.0, f, st.has_p, ph)
    } else if er {
        let r = st
            .rl
            .get_or_insert_with(|| pl.native_legs(&mut st.placing, rhz));
        resolve_pair(r, r, 1.0, f, st.has_p, ph)
    } else {
        let (l, r) = (
            st.ll
                .get_or_insert_with(|| pl.native_legs(&mut st.placing, lhz)),
            st.rl
                .get_or_insert_with(|| pl.native_legs(&mut st.placing, rhz)),
        );
        resolve_pair(l, r, rf, f, st.has_p, ph)
    };
    let Some(legs) = legs else {
        return false;
    };
    let (pz, wf, lb, rb) = (
        p.phase == 0.0,
        f64::from(wt),
        left * npol,
        (left + 1) * npol,
    );
    let (sc, lf, rff) = (
        if pz {
            Complex32::new(wt, 0.0)
        } else {
            Complex32::new((wf * ph.0) as f32, (wf * ph.1) as f32)
        },
        (1.0 - rf) as f32,
        rf as f32,
    );
    for c in 0..npol {
        let v = if el {
            pl.row.values[lb + c]
        } else if er {
            pl.row.values[rb + c]
        } else {
            pl.row.values[lb + c] * lf + pl.row.values[rb + c] * rff
        };
        (st.vals[c], st.wts[c]) = (
            if pz {
                Complex32::new(v.re * wt, v.im * wt)
            } else {
                v * sc
            },
            wt,
        );
    }
    st.emit_gen_count += 1;
    sample(
        p,
        WITH_LOC.then_some(loc),
        &st.vals[..npol],
        &st.wts[..npol],
        legs,
    );
    true
}

/// Bit-exact non-FMA NEON interpolation and weight/phasor scaling for `npol=4`
/// (`8` `f32` values = 2 `float32x4_t` registers).
#[inline]
pub(super) fn interp_and_scale_iquv<const HAS_PHASE: bool>(
    rv_all: &[Complex32],
    b: usize,
    (el, er, rf, wt): (bool, bool, f64, f32),
    sc: Complex32,
    out: &mut [Complex32; 4],
) {
    #[cfg(target_arch = "aarch64")]
    {
        use std::arch::aarch64::{
            vaddq_f32, vdupq_n_f32, vld1q_f32, vmulq_f32, vst1q_f32, vsubq_f32, vuzp1q_f32,
            vuzp2q_f32, vzip1q_f32, vzip2q_f32,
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
            if HAS_PHASE {
                let re = vuzp1q_f32(v0, v1);
                let im = vuzp2q_f32(v0, v1);
                let sr = vdupq_n_f32(sc.re);
                let si = vdupq_n_f32(sc.im);
                let ore = vsubq_f32(vmulq_f32(re, sr), vmulq_f32(im, si));
                let oim = vaddq_f32(vmulq_f32(re, si), vmulq_f32(im, sr));
                vst1q_f32(dp, vzip1q_f32(ore, oim));
                vst1q_f32(dp.add(4), vzip2q_f32(ore, oim));
            } else {
                let wv = vdupq_n_f32(wt);
                vst1q_f32(dp, vmulq_f32(v0, wv));
                vst1q_f32(dp.add(4), vmulq_f32(v1, wv));
            }
        }
    }
    #[cfg(not(target_arch = "aarch64"))]
    {
        let (lf, rff) = ((1.0 - rf) as f32, rf as f32);
        for p in 0..4 {
            let v = if el {
                rv_all[b + p]
            } else if er {
                rv_all[b + 4 + p]
            } else {
                rv_all[b + p] * lf + rv_all[b + 4 + p] * rff
            };
            out[p] = if HAS_PHASE {
                v * sc
            } else {
                Complex32::new(v.re * wt, v.im * wt)
            };
        }
    }
}

/// Register-resident fast loop for ascending uniform-CF whole-edge `npol=4`
/// rows with `StoredCube` or `Natural { taper: None }` weights, using
/// zero-spill register `locate` and bit-exact non-FMA NEON interp/scaling.
fn place_iquv_fast<const USE_STORED: bool, const HAS_PHASE: bool, const WITH_LOC: bool>(
    stored: &[f32],
    key: CfKey,
    st: &mut EmitState<'_>,
    pl: &mut RowPlanner<'_>,
    mut sample: impl FnMut(Placement, Option<CellLocation>, &[Complex32], &[f32], [LinearLeg; 2]),
) -> bool {
    let (nat, fl, rv_all, rw_all, uvw) = (
        pl.row.frequencies_hz,
        pl.row.flags,
        pl.row.values,
        pl.row.weights,
        pl.row.uvw_m,
    );
    let bounds = UniformBounds::from_i64(pl.dims, pl.scale, pl.hs);
    let ov = st.placing.oversampling;
    let (grad, pfac, f0, inc, count, nc) = (
        pl.grad,
        pl.pfac,
        st.cur.start,
        st.cur.inc,
        st.cur.count,
        pl.ax.channels,
    );
    let mut lf_ch = ch_flagged(fl, 4, 0);
    st.ll = None;
    for left in 0..nat.len() - 1 {
        if st.cur.next >= count {
            break;
        }
        let (rf_ch, lhz, rhz) = (ch_flagged(fl, 4, left + 1), nat[left], nat[left + 1]);
        if lf_ch && rf_ch {
            st.cur.seek(rhz, true, nc);
            (lf_ch, st.ll) = (true, None);
            continue;
        }
        let (span, int_ok, ip, b) = (
            rhz - lhz,
            !lf_ch && !rf_ch && pl.in_int(lhz) && pl.in_int(rhz) && pl.int_p.hit,
            pl.int_p,
            left * 4,
        );
        let (wl, wr) = if int_ok {
            if USE_STORED {
                (stored[left], stored[left + 1])
            } else {
                (nat_wt(rw_all, 4, left), nat_wt(rw_all, 4, left + 1))
            }
        } else {
            (0.0, 0.0)
        };
        if int_ok && wl <= 0.0 && wr <= 0.0 {
            st.cur.seek(rhz, true, nc);
            (lf_ch, st.ll) = (rf_ch, None);
            continue;
        }
        st.rl = None;
        while st.cur.next < count {
            let f = f0 + st.cur.next as f64 * inc;
            if f < lhz {
                st.cur.advance();
                continue;
            }
            if f > rhz {
                break;
            }
            let rf = ((f - lhz) / span).clamp(0.0, 1.0);
            if int_ok {
                let ((u, v, w), loc) = if WITH_LOC {
                    let Some((u, v, w, l)) = bounds.locate_one_loc(uvw, f, ov) else {
                        st.cur.advance();
                        continue;
                    };
                    ((u, v, w), Some(l))
                } else {
                    let Some((u, v, w)) = bounds.locate_one(uvw, f) else {
                        st.cur.advance();
                        continue;
                    };
                    ((u, v, w), None)
                };
                let (el, er) = (rf <= f64::EPSILON, rf >= 1.0 - f64::EPSILON);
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
                    let (phase, a, sc) = if HAS_PHASE {
                        let s = f / SPEED_OF_LIGHT_M_PER_S;
                        let phase = pfac * s;
                        let ((cr, ci), wf) = (st.ph.phasor(st.cur.next, phase), f64::from(wt));
                        let a = if ip.hz == f {
                            Complex32::new(1.0, 0.0)
                        } else {
                            Complex32::new(
                                (cr * ip.conj.0 - ci * ip.conj.1) as f32,
                                (ci * ip.conj.0 + cr * ip.conj.1) as f32,
                            )
                        };
                        (phase, a, Complex32::new((wf * cr) as f32, (wf * ci) as f32))
                    } else {
                        (0.0, Complex32::new(1.0, 0.0), Complex32::new(wt, 0.0))
                    };
                    interp_and_scale_iquv::<HAS_PHASE>(
                        rv_all,
                        b,
                        (el, er, rf, wt),
                        sc,
                        &mut st.vals,
                    );
                    st.wts = [wt; 4];
                    let fs = if ip.hz == f { 1.0 } else { ip.hz / f };
                    st.iquv_fast_count += 1;
                    sample(
                        Placement {
                            u,
                            v,
                            w,
                            prediction_w_positive: w > 0.0,
                            phase,
                            plane: st.cur.plane,
                            spectral: 0.0,
                            cf: key,
                            gradient: grad,
                        },
                        loc,
                        &st.vals,
                        &st.wts,
                        [Some((ip.plane, fs, a, ip.cf, ip.w_pos)), None],
                    );
                } else if USE_STORED && st.cube_slots.is_some() && wt.is_nan() {
                    st.partial_cache_count += 1;
                    if !emit_gen::<WITH_LOC>(
                        st,
                        pl,
                        4,
                        (left, lhz, rhz, f, rf),
                        (lf_ch, rf_ch),
                        &mut sample,
                    ) {
                        return false;
                    }
                }
            } else if !emit_gen::<WITH_LOC>(
                st,
                pl,
                4,
                (left, lhz, rhz, f, rf),
                (lf_ch, rf_ch),
                &mut sample,
            ) {
                return false;
            }
            st.cur.advance();
        }
        (lf_ch, st.ll) = (rf_ch, st.rl);
    }
    true
}

/// Promote a filled cube-density `DirectCache` into `cache_buf` so
/// `place_iquv_fast` runs on cube passes even when isolated or edge channels
/// were never visited on pass 1 (`bits == 0` while unflagged). Uncached
/// unflagged slots are marked `f32::NAN` and `cube_slots` stays `Some(slot)`
/// so only those individual samples drop to `emit_gen`.
#[inline]
fn promote_cube_slots<'a>(
    stored: Option<&'a [f32]>,
    has_density_axis: bool,
    slots: Option<WeightSlots<'a>>,
    flags: &[bool],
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
                    if ch_flagged(flags, npol, ch) {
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

fn run_gen_loop<const WITH_LOC: bool>(
    st: &mut EmitState<'_>,
    pl: &mut RowPlanner<'_>,
    npol: usize,
    channels: u32,
    mut sample: impl FnMut(Placement, Option<CellLocation>, &[Complex32], &[f32], [LinearLeg; 2]),
) -> bool {
    let nat = pl.row.frequencies_hz;
    let mut lf_ch = ch_flagged(pl.row.flags, npol, 0);
    for left in 0..nat.len() - 1 {
        if st.cur.next >= st.cur.count {
            break;
        }
        let (rf_ch, lhz, rhz) = (
            ch_flagged(pl.row.flags, npol, left + 1),
            nat[left],
            nat[left + 1],
        );
        if lf_ch && rf_ch {
            st.cur.seek(rhz, true, channels);
            (lf_ch, st.ll) = (true, None);
            continue;
        }
        st.rl = None;
        while st.cur.next < st.cur.count {
            let f = st.cur.freq();
            if (st.cur.asc && f < lhz) || (!st.cur.asc && f > lhz) {
                st.cur.advance();
                continue;
            }
            if (st.cur.asc && f > rhz) || (!st.cur.asc && f < rhz) {
                break;
            }
            let rf = ((f - lhz) / (rhz - lhz)).clamp(0.0, 1.0);
            if !emit_gen::<WITH_LOC>(
                st,
                pl,
                npol,
                (left, lhz, rhz, f, rf),
                (lf_ch, rf_ch),
                &mut sample,
            ) {
                return false;
            }
            st.cur.advance();
        }
        (lf_ch, st.ll) = (rf_ch, st.rl);
    }
    true
}

/// Record why a linear-pair row missed `place_iquv_fast`.
fn record_fallback_reason(
    stats: &mut PlaceStats,
    pl: &RowPlanner<'_>,
    npol: usize,
    asc: bool,
    has_stored: bool,
    nat_fast: bool,
) {
    stats.linear_fallback_rows += 1;
    if pl.uniform.is_none() {
        stats.fallback_non_uniform += 1;
    } else if pl.edge != GridEdge::Whole || pl.weighs_off {
        stats.fallback_edge += 1;
    } else if npol != 4 {
        stats.fallback_npol += 1;
    } else if !asc {
        stats.fallback_desc += 1;
    } else if !has_stored && !nat_fast {
        stats.fallback_no_stored += 1;
    }
}

impl SpectralResampler {
    pub(super) fn linear_axis(&self) -> Option<&SpectralAxis> {
        let Sampling::Interpolated(ax, Order::Linear) = &self.sampling else {
            return None;
        };
        (ax.channels > 1
            && self.legacy_prediction_map.is_none()
            && !self.omit_terminal_plane
            && ax.reporting_axis.is_none()
            && ax.tabular.is_none())
        .then_some(ax)
    }

    /// Whether this resampler is a uniform, non-tabular, non-converted
    /// multi-channel linear cube whose adjacent native channels separated by
    /// at most `native_spacing_hz` can reference at most two distinct output
    /// planes per placed residual sample.
    #[must_use]
    pub fn supports_fused_linear_residual(&self, native_spacing_hz: f64) -> bool {
        let Some(ax) = self.linear_axis() else {
            return false;
        };
        if !native_spacing_hz.is_finite() || native_spacing_hz <= 0.0 {
            return false;
        }
        let w = ax.increment_hz.abs() / native_spacing_hz.abs();
        let min_w = match ax.integral_widths {
            IntegralWidths::FromBelow => 3.0,
            IntegralWidths::Floor | IntegralWidths::AtCoordinatePrecision => 2.0,
        };
        w.is_finite() && w >= min_w && w.floor() >= 2.0
    }

    /// Place `row` like [`Self::place_each`], also computing up to two
    /// output-plane forward gathers `(plane, freq_scale, alpha, cf, w_positive)`
    /// for planes in `model_planes`. Returns `Ok(false)` (emitting no sample
    /// past the offender) if ineligible or a sample needs more than two planes.
    ///
    /// # Errors
    ///
    /// Any row-validation or weighting error [`Self::place_each`] returns.
    #[allow(clippy::type_complexity)]
    pub fn place_each_linear_pair(
        &self,
        operator: &MeasurementOperator,
        weighting: &WeightingGeneration,
        row: &NativeRow<'_>,
        model_planes: PlaneRange,
        slots: Option<WeightSlots<'_>>,
        sample: impl FnMut(Placement, &[Complex32], &[f32], [LinearLeg; 2]),
    ) -> Result<bool, OperatorError> {
        self.place_each_linear_pair_counted(
            operator,
            weighting,
            row,
            model_planes,
            slots,
            None,
            sample,
        )
    }

    /// [`Self::place_each_linear_pair`], adding per-path sample and fallback
    /// counts into `stats` when given.
    ///
    /// # Errors
    ///
    /// Any row-validation or weighting error [`Self::place_each`] returns.
    #[allow(clippy::type_complexity, clippy::too_many_arguments)]
    pub fn place_each_linear_pair_counted(
        &self,
        operator: &MeasurementOperator,
        weighting: &WeightingGeneration,
        row: &NativeRow<'_>,
        model_planes: PlaneRange,
        slots: Option<WeightSlots<'_>>,
        stats: Option<&mut PlaceStats>,
        mut sample: impl FnMut(Placement, &[Complex32], &[f32], [LinearLeg; 2]),
    ) -> Result<bool, OperatorError> {
        self.place_each_linear_pair_impl::<false>(
            operator,
            weighting,
            row,
            model_planes,
            slots,
            stats,
            |p, _, v, w, l| sample(p, v, w, l),
        )
    }

    /// [`Self::place_each_linear_pair_counted`], also yielding each placed
    /// sample's precomputed [`CellLocation`] (computed at
    /// `cf.gridding_oversampling(placement.cf)`) alongside `[LinearLeg; 2]` so
    /// direct Metal ring fills skip a duplicate `geometry.locate` when
    /// oversampling matches.
    ///
    /// # Errors
    ///
    /// Any row-validation or weighting error [`Self::place_each`] returns.
    #[allow(clippy::type_complexity, clippy::too_many_arguments)]
    pub fn place_each_linear_pair_located_counted(
        &self,
        operator: &MeasurementOperator,
        weighting: &WeightingGeneration,
        row: &NativeRow<'_>,
        model_planes: PlaneRange,
        slots: Option<WeightSlots<'_>>,
        stats: Option<&mut PlaceStats>,
        sample: impl FnMut(Placement, Option<CellLocation>, &[Complex32], &[f32], [LinearLeg; 2]),
    ) -> Result<bool, OperatorError> {
        self.place_each_linear_pair_impl::<true>(
            operator,
            weighting,
            row,
            model_planes,
            slots,
            stats,
            sample,
        )
    }

    #[allow(clippy::type_complexity, clippy::too_many_arguments)]
    fn place_each_linear_pair_impl<const WITH_LOC: bool>(
        &self,
        operator: &MeasurementOperator,
        weighting: &WeightingGeneration,
        row: &NativeRow<'_>,
        model_planes: PlaneRange,
        slots: Option<WeightSlots<'_>>,
        mut stats: Option<&mut PlaceStats>,
        mut sample: impl FnMut(Placement, Option<CellLocation>, &[Complex32], &[f32], [LinearLeg; 2]),
    ) -> Result<bool, OperatorError> {
        let Some(ax) = self.linear_axis() else {
            return Ok(false);
        };
        let npol = operator.polarization().correlations().len();
        self.validate_row(operator, row, npol)?;
        let stored = match slots {
            Some(WeightSlots::StoredCube(s)) if s.len() != row.frequencies_hz.len() => {
                return Err(OperatorError::Weighting {
                    reason: "stored cube weights must match row channels",
                });
            }
            Some(WeightSlots::StoredCube(s)) => Some(s),
            _ => None,
        };
        if matches!(weighting, WeightingGeneration::StoredCube) && stored.is_none() {
            return Err(OperatorError::Weighting {
                reason: "stored cube weighting requires per-row stored weights",
            });
        }
        if row.row_flag || is_autocorrelation(row) {
            return Ok(true);
        }
        let (cf, geo, nat) = (operator.cf(), operator.geometry(), row.frequencies_hz);
        let Some(mut placing) = RowPlacing::new(cf, geo, row)? else {
            return Ok(true);
        };
        let pair = self.prediction_pair(nat, row.selection_centres_hz);
        let active = (nat.len() > 1 && model_planes.end > 0)
            .then(|| fast_planes(ax, nat, pair[1] - pair[0]))
            .flatten()
            .and_then(|d| {
                let (s, e) = (
                    (*d.start()).max(model_planes.start),
                    (*d.end()).min(model_planes.end - 1),
                );
                (s <= e).then(|| PlaneRange::new(s, e + 1))
            });
        let Some(active) = active else {
            let basis = self.basis;
            let one = |p: Placement, f: f64, pl: &mut RowPlacing| -> LinearLeg {
                if nat.len() != 1 || !model_planes.contains(p.plane) {
                    return None;
                }
                if let Some(key) = pl.uniform {
                    return Some((
                        p.plane,
                        1.0,
                        Complex32::new(1.0, 0.0),
                        key,
                        p.prediction_w_positive,
                    ));
                }
                let (q, _) = locate_sample(cf, geo, basis, row, p.plane, (f, Some(0)), pl)?;
                Some((
                    p.plane,
                    1.0,
                    Complex32::new(1.0, 0.0),
                    q.cf,
                    q.prediction_w_positive,
                ))
            };
            self.place_with::<WITH_LOC>(
                operator,
                weighting,
                row,
                (true, slots),
                stats,
                |p, loc, v, w, _, _, f| {
                    sample(p, loc, v, w, [one(p, f, &mut placing), None]);
                },
            )?;
            return Ok(true);
        };
        let d_axis = stored
            .is_none()
            .then(|| weighting.cube_padding().map(|p| self.density_axis(p)))
            .flatten()
            .transpose()?;
        let mut cache_buf = [0.0_f32; 512];
        let (stored, cube_slots) = promote_cube_slots(
            stored,
            d_axis.is_some(),
            slots,
            row.flags,
            npol,
            nat.len(),
            &mut cache_buf,
        );
        let Some((cur, per_ch)) = FineCursor::compile(ax, pair, nat[0]) else {
            return Ok(true);
        };
        let nw = pair[1] - pair[0];
        let mut pl = RowPlanner::new(
            cf,
            geo,
            self.basis,
            row,
            &mut placing,
            ax,
            nw,
            active,
            per_ch,
        );
        let (has_p, nat_fast) = (
            row.phase_shift_m != 0.0,
            stored.is_none() && matches!(weighting, WeightingGeneration::Natural { taper: None }),
        );
        let ph = PhaseTracker::new(row.phase_shift_m, cur.start, cur.inc, cur.count);
        let wt_ctx = (self.density_wavelength_scale, self.rest_aw_density);
        let mut st = EmitState {
            cur,
            placing,
            ph,
            ll: None,
            rl: None,
            vals: [Complex32::default(); 4],
            wts: [0.0; 4],
            stored,
            cube_slots,
            d_axis: d_axis.as_ref(),
            weighting,
            nat_fast,
            wt_ctx,
            has_p,
            emit_gen_count: 0,
            iquv_fast_count: 0,
            partial_cache_count: 0,
        };
        if let Some(k) = pl.uniform
            && pl.edge == GridEdge::Whole
            && !pl.weighs_off
            && npol == 4
            && st.cur.asc
            && (stored.is_some() || nat_fast)
        {
            let ok = match (stored, has_p) {
                (Some(s), false) => {
                    place_iquv_fast::<true, false, WITH_LOC>(s, k, &mut st, &mut pl, sample)
                }
                (Some(s), true) => {
                    place_iquv_fast::<true, true, WITH_LOC>(s, k, &mut st, &mut pl, sample)
                }
                (None, false) => {
                    place_iquv_fast::<false, false, WITH_LOC>(&[], k, &mut st, &mut pl, sample)
                }
                (None, true) => {
                    place_iquv_fast::<false, true, WITH_LOC>(&[], k, &mut st, &mut pl, sample)
                }
            };
            if let Some(stats) = stats {
                stats.iquv_fast_rows += 1;
                stats.iquv_fast += st.iquv_fast_count;
                stats.emit_gen += st.emit_gen_count;
                stats.linear_partial_cache_samples += st.partial_cache_count;
            }
            return Ok(ok);
        }
        if let Some(stats) = stats.as_deref_mut() {
            record_fallback_reason(stats, &pl, npol, st.cur.asc, stored.is_some(), nat_fast);
        }
        let ok = run_gen_loop::<WITH_LOC>(&mut st, &mut pl, npol, ax.channels, sample);
        if let Some(stats) = stats {
            stats.emit_gen += st.emit_gen_count;
        }
        Ok(ok)
    }
}

#[cfg(test)]
#[path = "linear_pair_tests.rs"]
mod tests;
