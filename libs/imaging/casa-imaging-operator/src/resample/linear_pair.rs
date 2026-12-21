// SPDX-License-Identifier: LGPL-3.0-or-later
//! Fast per-row planner for fused two-plane linear-cube residual placement
//! ([`SpectralResampler::place_each_linear_pair`]).

use num_complex::Complex32;

use super::fine_grid::IntegralWidths;
use super::weights::{cube_source_channel, sample_weight};
use super::{
    NativeRow, Order, RowPlacing, Sampling, Source as SampleSource, SpectralAxis,
    SpectralResampler, WeightSlots, is_autocorrelation, locate_sample,
};
use crate::accumulator::PlaneRange;
use crate::convolution::{ConvolutionFunctionSet, GridEdge};
use crate::error::OperatorError;
use crate::geometry::GridGeometry;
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

struct FineCursor {
    start: f64,
    inc: f64,
    per_out: usize,
    count: usize,
    asc: bool,
    same: bool,
    next: usize,
    in_p: usize,
    plane: u32,
}

impl FineCursor {
    fn compile(ax: &SpectralAxis, pair: [f64; 2], f0: f64) -> Option<(Self, usize)> {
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

    fn seek(&mut self, tgt: f64, strict: bool, nc: u32) {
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
    fn advance(&mut self) {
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
    fn coords_u(&self, f: f64) -> Option<(f64, f64, f64, f64)> {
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
        ok.then(|| (u, v, self.row.uvw_m[2] * s, s))
    }

    #[inline]
    fn locate(&self, plane: u32, f: f64, pl: &mut RowPlacing) -> Option<Placement> {
        let Some(cf) = self.uniform else {
            return locate_sample(
                self.cf,
                self.geo,
                self.basis,
                self.row,
                plane,
                (f, None),
                pl,
            )
            .map(|(p, _)| p);
        };
        let (u, v, w, s) = self.coords_u(f)?;
        Some(Placement {
            u,
            v,
            w,
            prediction_w_positive: w > 0.0,
            phase: self.pfac * s,
            plane,
            spectral: 0.0,
            cf,
            gradient: self.grad,
        })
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
                .map(|(_, _, w, s)| (w > 0.0, cf, self.pfac * s))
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
fn ch_flagged(fl: &[bool], npol: usize, ch: usize) -> bool {
    let b = ch * npol;
    match npol {
        1 => fl[b],
        2 => fl[b] | fl[b + 1],
        4 => (fl[b] | fl[b + 1]) | (fl[b + 2] | fl[b + 3]),
        _ => fl[b..b + npol].iter().any(|&f| f),
    }
}

#[inline]
fn nat_wt(ws: &[f32], npol: usize, ch: usize) -> f32 {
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
    d_axis: Option<&'a SpectralAxis>,
    weighting: &'a WeightingGeneration,
    nat_fast: bool,
    wt_ctx: (f64, bool),
    has_p: bool,
}

fn emit_gen(
    st: &mut EmitState<'_>,
    pl: &mut RowPlanner<'_>,
    npol: usize,
    (left, lhz, rhz, f, rf): (usize, f64, f64, f64, f64),
    (lf_ch, rf_ch): (bool, bool),
    sample: &mut impl FnMut(Placement, &[Complex32], &[f32], [LinearLeg; 2]),
) -> bool {
    let (el, er) = (rf <= f64::EPSILON, rf >= 1.0 - f64::EPSILON);
    if (el && lf_ch) || (er && rf_ch) || (!el && !er && (lf_ch || rf_ch)) {
        return true;
    }
    let Some(p) = pl.locate(st.cur.plane, f, &mut st.placing) else {
        return true;
    };
    let src = SampleSource::Pair {
        left,
        right_factor: rf,
    };
    let wt = if let Some(s) = st.stored {
        s[cube_source_channel(src)]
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
        sample_weight(st.weighting, pl.row, npol, src, &p, st.d_axis, st.wt_ctx)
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
    sample(p, &st.vals[..npol], &st.wts[..npol], legs);
    true
}

/// Register-resident fast loop for ascending uniform-CF whole-edge `npol=4`
/// rows with `StoredCube` or `Natural { taper: None }` weights.
fn place_iquv_fast<const USE_STORED: bool, const HAS_PHASE: bool>(
    stored: &[f32],
    key: CfKey,
    st: &mut EmitState<'_>,
    pl: &mut RowPlanner<'_>,
    mut sample: impl FnMut(Placement, &[Complex32], &[f32], [LinearLeg; 2]),
) -> bool {
    let (nat, fl, rv_all, rw_all, uvw) = (
        pl.row.frequencies_hz,
        pl.row.flags,
        pl.row.values,
        pl.row.weights,
        pl.row.uvw_m,
    );
    let ([sx, sy], [hnx, hny], [hx, hy], [nx, ny]) = (pl.scale, pl.half, pl.hs, pl.dims);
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
        let (lv, rv) = (
            [rv_all[b], rv_all[b + 1], rv_all[b + 2], rv_all[b + 3]],
            [rv_all[b + 4], rv_all[b + 5], rv_all[b + 6], rv_all[b + 7]],
        );
        let (wl, wr) = if USE_STORED {
            (stored[left], stored[left + 1])
        } else {
            (nat_wt(rw_all, 4, left), nat_wt(rw_all, 4, left + 1))
        };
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
            if int_ok && rf > f64::EPSILON && rf < 1.0 - f64::EPSILON {
                let s = f / SPEED_OF_LIGHT_M_PER_S;
                let (u, v) = (uvw[0] * s, uvw[1] * s);
                let (x, y) = ((u * sx + hnx).round() as i64, (v * sy + hny).round() as i64);
                if x - hx >= 0 && x + hx < nx && y - hy >= 0 && y + hy < ny {
                    let wt = if USE_STORED {
                        if rf > 0.5 { wr } else { wl }
                    } else {
                        wl + (wr - wl) * rf as f32
                    };
                    if wt > 0.0 {
                        let (w, lf, rff) = (uvw[2] * s, (1.0 - rf) as f32, rf as f32);
                        let (phase, a, sc) = if HAS_PHASE {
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
                        for p in 0..4 {
                            let v = lv[p] * lf + rv[p] * rff;
                            st.vals[p] = if HAS_PHASE {
                                v * sc
                            } else {
                                Complex32::new(v.re * wt, v.im * wt)
                            };
                        }
                        st.wts = [wt; 4];
                        let fs = if ip.hz == f { 1.0 } else { ip.hz / f };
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
                            &st.vals,
                            &st.wts,
                            [Some((ip.plane, fs, a, ip.cf, ip.w_pos)), None],
                        );
                    }
                }
            } else if !emit_gen(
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

impl SpectralResampler {
    fn linear_axis(&self) -> Option<&SpectralAxis> {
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
        mut sample: impl FnMut(Placement, &[Complex32], &[f32], [LinearLeg; 2]),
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
                let (q, _) = locate_sample(cf, geo, basis, row, p.plane, (f, Some(0)), pl)?;
                Some((
                    p.plane,
                    1.0,
                    Complex32::new(1.0, 0.0),
                    q.cf,
                    q.prediction_w_positive,
                ))
            };
            self.place_with(
                operator,
                weighting,
                row,
                (true, slots),
                |p, v, w, _, _, f| {
                    sample(p, v, w, [one(p, f, &mut placing), None]);
                },
            )?;
            return Ok(true);
        };
        let d_axis = stored
            .is_none()
            .then(|| weighting.cube_padding().map(|p| self.density_axis(p)))
            .flatten()
            .transpose()?;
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
            d_axis: d_axis.as_ref(),
            weighting,
            nat_fast,
            wt_ctx,
            has_p,
        };
        if let Some(k) = pl.uniform
            && pl.edge == GridEdge::Whole
            && !pl.weighs_off
            && npol == 4
            && st.cur.asc
            && (stored.is_some() || nat_fast)
        {
            return Ok(match (stored, has_p) {
                (Some(s), false) => place_iquv_fast::<true, false>(s, k, &mut st, &mut pl, sample),
                (Some(s), true) => place_iquv_fast::<true, true>(s, k, &mut st, &mut pl, sample),
                (None, false) => place_iquv_fast::<false, false>(&[], k, &mut st, &mut pl, sample),
                (None, true) => place_iquv_fast::<false, true>(&[], k, &mut st, &mut pl, sample),
            });
        }
        let mut lf_ch = ch_flagged(row.flags, npol, 0);
        for left in 0..nat.len() - 1 {
            if st.cur.next >= st.cur.count {
                break;
            }
            let (rf_ch, lhz, rhz) = (
                ch_flagged(row.flags, npol, left + 1),
                nat[left],
                nat[left + 1],
            );
            if lf_ch && rf_ch {
                st.cur.seek(rhz, true, ax.channels);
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
                if !emit_gen(
                    &mut st,
                    &mut pl,
                    npol,
                    (left, lhz, rhz, f, rf),
                    (lf_ch, rf_ch),
                    &mut sample,
                ) {
                    return Ok(false);
                }
                st.cur.advance();
            }
            (lf_ch, st.ll) = (rf_ch, st.rl);
        }
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use std::hint::black_box;
    use std::time::Instant;

    use casa_core::Correlation::{XX, XY, YX, YY};
    use casa_imaging_model::PolarizationCoordinate::{
        LinearXx, StokesI, StokesQ, StokesU, StokesV,
    };
    use num_complex::Complex64;

    use super::*;
    use crate::convolution::RowContext;
    use crate::geometry::{GridPadding, ImageExtent, PaddingFactor};
    use crate::polarization::PolarizationRouting;
    use crate::spheroidal::Spheroidal;
    use crate::{GridPrecision, SpectralKernel};

    fn make_op(nc: u32, npol: usize) -> MeasurementOperator {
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
            1 => (&[XX], &[LinearXx]),
            2 => (&[XX, YY], &[StokesI, StokesQ]),
            _ => (&[XX, XY, YX, YY], &[StokesI, StokesQ, StokesU, StokesV]),
        };
        let pol = PolarizationRouting::compile(c, r).unwrap();
        let cf = Box::new(Spheroidal::new(&g, &pol));
        MeasurementOperator::new(
            g,
            Basis::ChannelLocal { planes: nc },
            pol,
            cf,
            GridPrecision::F32,
        )
    }

    fn mk_row<'a>(
        (uvw_m, phase_shift_m): ([f64; 3], f64),
        (f, v, w, fl): (&'a [f64], &'a [Complex32], &'a [f32], &'a [bool]),
    ) -> NativeRow<'a> {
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
        NativeRow {
            uvw_m,
            phase_shift_m,
            pointing_offset_rad: [0.0; 2],
            frequencies_hz: f,
            selection_centres_hz: None,
            values: v,
            weights: w,
            flags: fl,
            row_flag: false,
            context,
        }
    }

    fn ref_place(
        r: &SpectralResampler,
        op: &MeasurementOperator,
        wt: &WeightingGeneration,
        row: &NativeRow<'_>,
        win: PlaneRange,
        slots: Option<WeightSlots<'_>>,
        mut emit: impl FnMut(Placement, &[Complex32], &[f32], [LinearLeg; 2]),
    ) -> bool {
        let Some(ax) = r.linear_axis() else {
            return false;
        };
        let nat = row.frequencies_hz;
        let pair = r.prediction_pair(nat, row.selection_centres_hz);
        let act = if nat.len() > 1 && win.end > 0 {
            r.interpolated_planes(ax, Order::Linear, nat, row.selection_centres_hz)
                .and_then(|d| {
                    let (s, e) = ((*d.start()).max(win.start), (*d.end()).min(win.end - 1));
                    (s <= e).then(|| PlaneRange::new(s, e + 1))
                })
        } else {
            None
        };
        let nw = pair[1] - pair[0];
        let pc = if nw != 0.0 && (ax.increment_hz / nw).is_finite() {
            ax.fine_samples_per_plane((ax.increment_hz / nw).abs(), nw, pair)
        } else {
            1
        };
        let fi = ax.increment_hz / pc as f64;
        let fs = if pc > 1 {
            ax.first_hz - ax.increment_hz / 2.0 + fi / 2.0
        } else {
            ax.first_hz
        };
        let (cf, geo, basis, hp) = (op.cf(), op.geometry(), r.basis, row.phase_shift_m != 0.0);
        let (mut pred, mut bad) = (RowPlacing::new(cf, geo, row).unwrap(), false);
        let mut pcache =
            vec![None::<Option<(f64, f64, CfKey, bool)>>; act.map_or(0, PlaneRange::len)];
        let leg = |ch: usize, a: PlaneRange| {
            let mut o = NativeLegs::EMPTY;
            if r.prediction_channel(ax, Order::Linear, nat[ch], nw) != -1 {
                let l = (((nat[ch] - fs) / fi).floor().max(0.0) as usize)
                    .min(ax.channels as usize * pc - 2);
                let fr = (nat[ch] - (fs + l as f64 * fi))
                    / ((fs + (l + 1) as f64 * fi) - (fs + l as f64 * fi));
                if a.contains((l / pc) as u32) {
                    o.push((l / pc) as u32, 1.0 - fr);
                }
                if a.contains(((l + 1) / pc) as u32) {
                    o.push(((l + 1) / pc) as u32, fr);
                }
            }
            o
        };
        r.place_with(op, wt, row, (true, slots), |p, v, ws, src, _, f| {
            if bad {
                return;
            }
            let Some(pl) = pred.as_mut() else {
                return emit(p, v, ws, [None, None]);
            };
            if nat.len() == 1 {
                let leg = win
                    .contains(p.plane)
                    .then(|| locate_sample(cf, geo, basis, row, p.plane, (f, Some(0)), pl))
                    .flatten()
                    .map(|(q, _)| {
                        (
                            p.plane,
                            1.0,
                            Complex32::new(1.0, 0.0),
                            q.cf,
                            q.prediction_w_positive,
                        )
                    });
                return emit(p, v, ws, [leg, None]);
            }
            let Some(a) = act else {
                return emit(p, v, ws, [None, None]);
            };
            let m = match src {
                SampleSource::Channel(c) => Some(leg(c, a)),
                SampleSource::Pair {
                    left: l,
                    right_factor: rf,
                } if rf <= f64::EPSILON => Some(leg(l, a)),
                SampleSource::Pair {
                    left: l,
                    right_factor: rf,
                } if rf >= 1.0 - f64::EPSILON => Some(leg(l + 1, a)),
                SampleSource::Pair {
                    left: l,
                    right_factor: rf,
                } => NativeLegs::merge(leg(l, a), 1.0 - rf, leg(l + 1, a), rf),
                SampleSource::Cubic { .. } => None,
            };
            let Some(m) = m else {
                bad = true;
                return;
            };
            let (mut legs, mut n) = ([None, None], 0);
            for s in 0..2 {
                let pln = m.planes[s];
                if pln == NO_CELL {
                    break;
                }
                let idx = (pln - a.start) as usize;
                let h = pcache[idx].unwrap_or_else(|| {
                    let pz = ax.centre_hz(pln);
                    let x = locate_sample(cf, geo, basis, row, pln, (pz, None), pl)
                        .map(|(q, _)| (pz, q.phase, q.cf, q.prediction_w_positive));
                    pcache[idx] = Some(x);
                    x
                });
                if let Some((pz, pp, pcf, pw)) = h {
                    let al = if !hp || p.phase - pp == 0.0 {
                        Complex32::new(m.weights[s] as f32, 0.0)
                    } else {
                        let c = Complex64::from_polar(m.weights[s], p.phase - pp);
                        Complex32::new(c.re as f32, c.im as f32)
                    };
                    legs[n] = Some((pln, if pz == f { 1.0 } else { pz / f }, al, pcf, pw));
                    n += 1;
                }
            }
            emit(p, v, ws, legs);
        })
        .unwrap();
        !bad
    }

    #[test]
    fn fast_planes_matches_reference() {
        for inc in [1.0e6, -1.0e6] {
            let ax = SpectralAxis::new(if inc > 0.0 { 1e9 } else { 1.007e9 }, inc, 8).unwrap();
            let res = SpectralResampler::channel_local(ax.clone(), SpectralKernel::Linear);
            let cases = [
                (1.001e9, 1e5, 32),
                (1.005e9, -1e5, 32),
                (0.999e9, 2e5, 80),
                (1.01e9, -2e5, 80),
                (0.998e9, 5e5, 3),
                (1.0085e9, -5e5, 3),
                (0.95e9, 1e5, 10),
                (1.05e9, 1e5, 10),
                (0.99e9, 5e7, 4),
                (1.002e9, 1e5, 2),
                (1.0002e9, -1e5, 2),
            ];
            for (s, st, n) in cases {
                let nat: Vec<f64> = (0..n).map(|i| s + i as f64 * st).collect();
                assert_eq!(
                    fast_planes(&ax, &nat, nat[1] - nat[0]),
                    res.interpolated_planes(&ax, Order::Linear, &nat, None)
                );
            }
        }
    }

    #[test]
    fn parity_covers_signs_flags_windows_and_overflow() {
        let c = |nc, npol, f0, inc, nf, ns, cnt, sh, us, (w0, w1), uvw| {
            let f: Vec<f64> = (0..cnt).map(|i| nf + i as f64 * ns).collect();
            let v: Vec<Complex32> = (0..cnt * npol)
                .map(|i| Complex32::new((i as f32 * 0.1).sin(), (i as f32 * 0.13).cos()))
                .collect();
            let (w, mut fl, st) = (
                vec![1.25; cnt * npol],
                vec![false; cnt * npol],
                vec![0.85; cnt],
            );
            if cnt >= 10 {
                fl[npol] = true;
                fl[3 * npol..5 * npol].fill(true);
            }
            let (op, res, row, win) = (
                make_op(nc, npol),
                SpectralResampler::channel_local(
                    SpectralAxis::new(f0, inc, nc).unwrap(),
                    SpectralKernel::Linear,
                ),
                mk_row((uvw, sh), (&f, &v, &w, &fl)),
                PlaneRange::new(w0, w1),
            );
            let (wt, sl) = (
                if us {
                    WeightingGeneration::StoredCube
                } else {
                    WeightingGeneration::Natural { taper: None }
                },
                us.then_some(WeightSlots::StoredCube(&st)),
            );
            let (mut fv, mut rv) = (Vec::new(), Vec::new());
            let ok_f = res
                .place_each_linear_pair(&op, &wt, &row, win, sl, |p, x, y, l| {
                    fv.push((p, x.to_vec(), y.to_vec(), l))
                })
                .unwrap();
            let ok_r = ref_place(&res, &op, &wt, &row, win, sl, |p, x, y, l| {
                rv.push((p, x.to_vec(), y.to_vec(), l))
            });
            assert_eq!((ok_f, fv.len()), (ok_r, rv.len()));
            for (a, b) in fv.iter().zip(&rv) {
                assert_eq!((a.0, a.1.len()), (b.0, b.1.len()));
                for k in 0..a.1.len() {
                    assert!(
                        (a.1[k] - b.1[k]).norm() <= 1e-5 && a.2[k].to_bits() == b.2[k].to_bits()
                    );
                }
                for s in 0..2 {
                    if let (Some(x), Some(y)) = (a.3[s], b.3[s]) {
                        assert!(
                            (x.0, x.1.to_bits(), x.3, x.4) == (y.0, y.1.to_bits(), y.3, y.4)
                                && (x.2 - y.2).norm() <= 1e-5
                        );
                    } else {
                        assert_eq!(a.3[s], b.3[s]);
                    }
                }
            }
        };
        let (u, u2, u3) = ([150., -90., 20.], [120., -80., 10.], [2.5e4, 0., 0.]);
        let (u4, u5, f, g) = ([100., 50., 5.], [100., -50., 0.], 1e9, 1.1e9);
        let (w08, w04) = ((0, 8), (0, 4));
        c(8, 4, f, 6.4e6, 0.996e9, 1e5, 520, 0.0, true, w08, u);
        c(8, 4, f, 6.4e6, 0.996e9, 1e5, 520, 0.025, true, w08, u);
        c(4, 4, f, 6.4e6, 0.996e9, 1e5, 260, 1e4, true, w04, u);
        c(8, 4, f, 6.4e6, 0.996e9, 1e5, 520, 0.025, false, w08, u);
        c(8, 4, f, 6.4e6, 0.996e9, 1e5, 520, 0.02, true, (2, 5), u);
        c(8, 4, f, 6.4e6, 0.996e9, 1e5, 100, 0.02, true, (6, 8), u);
        c(4, 4, f, 6.4e6, 0.996e9, 1e5, 100, 0.0, true, (0, 0), u);
        c(4, 4, f, 6.4e6, 0.996e9, 1e5, 260, 0.01, true, w04, u3);
        c(4, 2, f, 2.5e7, 1.12e9, -1e7, 16, 0.03, true, w04, u2);
        c(4, 1, g, -2.5e7, 0.98e9, 1e7, 16, 0.03, true, w04, u2);
        c(4, 4, g, -2.5e7, 1.15e9, -1e7, 16, 0.03, false, w04, u2);
        c(4, 2, f, 2e7, 1.02e9, 1e7, 1, 0.02, true, w04, u4);
        c(4, 1, f, 0.5e7, 0.993e9, 1e7, 6, 0.0, false, w04, u5);
    }

    #[test]
    fn micro_bench_linear_pair_3c75_like() {
        let (op, res, win) = (
            make_op(8, 4),
            SpectralResampler::channel_local(
                SpectralAxis::new(1e9, 6.4e6, 8).unwrap(),
                SpectralKernel::Linear,
            ),
            PlaneRange::new(0, 8),
        );
        let f: Vec<f64> = (0..512).map(|c| 0.9968e9 + c as f64 * 1e5).collect();
        let u: Vec<[f64; 3]> = (0..1000)
            .map(|r| {
                let t = r as f64;
                [
                    120. + (t * 0.7).sin() * 400.,
                    -80. + (t * 0.5).cos() * 350.,
                    (t * 0.3).sin() * 40.,
                ]
            })
            .collect();
        let v: Vec<Complex32> = (0..2048)
            .map(|i| Complex32::new((i as f32 * 0.1).sin(), (i as f32 * 0.13).cos()))
            .collect();
        let (w, fl, st) = (vec![1.25; 2048], vec![false; 2048], vec![0.85; 512]);
        let (mut fb, mut rb, mut ns);
        for (lbl, sh, us) in [
            ("w64_iquv_stored_nophase", 0.0, true),
            ("w64_iquv_stored_phase", 0.025, true),
            ("w64_iquv_natural_nophase", 0.0, false),
        ] {
            let wt = if us {
                WeightingGeneration::StoredCube
            } else {
                WeightingGeneration::Natural { taper: None }
            };
            let sl = us.then_some(WeightSlots::StoredCube(&st));
            let run = |is_ref: bool| {
                let (t, mut acc, mut cnt) = (Instant::now(), 0u64, 0usize);
                let mut cb = |p: Placement, x: &[Complex32], y: &[f32], l: [LinearLeg; 2]| {
                    cnt += 1;
                    acc = acc.wrapping_add(u64::from(p.plane));
                    black_box((p.u, x[0], y[0], l[0]));
                };
                for &uvw in &u {
                    let row = mk_row((uvw, sh), (&f, &v, &w, &fl));
                    let ok = if is_ref {
                        ref_place(&res, &op, &wt, &row, win, sl, &mut cb)
                    } else {
                        res.place_each_linear_pair(&op, &wt, &row, win, sl, &mut cb)
                            .unwrap()
                    };
                    assert!(ok);
                }
                (t.elapsed().as_secs_f64() * 1e3, acc, cnt)
            };
            (fb, rb, ns) = (f64::INFINITY, f64::INFINITY, 0);
            for pass in 0..6 {
                let ((fm, af, cf), (rm, ar, _)) = (run(false), run(true));
                assert_eq!(af, ar);
                if pass > 0 {
                    (fb, rb, ns) = (fb.min(fm), rb.min(rm), cf);
                }
            }
            let (fn_, rn_) = (fb * 1e6 / ns as f64, rb * 1e6 / ns as f64);
            eprintln!(
                "linear_pair {lbl} ({ns}): fast={fb:.2}ms ({fn_:.1}ns) ref={rb:.2}ms ({rn_:.1}ns) {:.2}x",
                rb / fb.max(1e-9)
            );
        }
    }
}
