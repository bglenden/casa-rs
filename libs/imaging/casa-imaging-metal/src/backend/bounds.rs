// SPDX-License-Identifier: LGPL-3.0-or-later
//! Single-pass host bound tracking for fixed-point accumulation (#991).
//!
//! Accumulates per-visibility-polarization magnitude/weight maxima and factor
//! bounds in registers across each `(plane, w_positive)` run inside `prepare`,
//! flushing through `adjoint_routes` once per run into a single chunk-local
//! [`BlockBounds`].

use std::collections::HashMap;

use num_complex::Complex32;

use super::Kernel;
use super::fixed::{RESIDUAL_HEADROOM, SQRT2_BOUND};
use crate::records::{MAX_POLS, RouteTable};

use crate::DENSE_BOUNDS_LIMIT;

/// Per-block maximum contribution bounds gathered in `fill.rs` without
/// `unsafe` or `rayon`.
#[derive(Clone, Debug)]
pub(super) enum BoundsStorage {
    Dense(Vec<f32>),
    Sparse(HashMap<usize, f32>),
}

impl BoundsStorage {
    #[cfg(test)]
    pub(super) fn new(num_blocks: usize) -> Self {
        if num_blocks <= DENSE_BOUNDS_LIMIT {
            Self::Dense(vec![0.0_f32; num_blocks])
        } else {
            Self::Sparse(HashMap::new())
        }
    }

    fn reset_for(&mut self, num_blocks: usize) {
        if num_blocks <= DENSE_BOUNDS_LIMIT {
            match self {
                Self::Dense(vec) => {
                    if vec.len() != num_blocks {
                        vec.clear();
                        vec.resize(num_blocks, 0.0_f32);
                    } else {
                        vec.fill(0.0_f32);
                    }
                }
                Self::Sparse(_) => *self = Self::Dense(vec![0.0_f32; num_blocks]),
            }
        } else {
            match self {
                Self::Sparse(map) => map.clear(),
                Self::Dense(_) => *self = Self::Sparse(HashMap::new()),
            }
        }
    }

    pub(super) fn record(&mut self, block: usize, value: f32) {
        if value <= 0.0 {
            return;
        }
        match self {
            Self::Dense(vec) => {
                if value > vec[block] {
                    vec[block] = value;
                }
            }
            Self::Sparse(map) => {
                let entry = map.entry(block).or_insert(0.0);
                if value > *entry {
                    *entry = value;
                }
            }
        }
    }

    fn merge(&mut self, other: &Self) {
        match (self, other) {
            (Self::Dense(dst), Self::Dense(src)) => {
                for (d, &s) in dst.iter_mut().zip(src) {
                    if s > *d {
                        *d = s;
                    }
                }
            }
            (Self::Sparse(dst), Self::Sparse(src)) => {
                for (&k, &v) in src {
                    let entry = dst.entry(k).or_insert(0.0);
                    if v > *entry {
                        *entry = v;
                    }
                }
            }
            _ => unreachable!("all chunks share the accumulator block count"),
        }
    }

    pub(super) fn iter_nonzero(&self) -> Vec<(usize, f32)> {
        match self {
            Self::Dense(vec) => vec
                .iter()
                .enumerate()
                .filter_map(|(i, &v)| (v > 0.0).then_some((i, v)))
                .collect(),
            Self::Sparse(map) => map
                .iter()
                .filter_map(|(&i, &v)| (v > 0.0).then_some((i, v)))
                .collect(),
        }
    }
}

/// Host-scanned finiteness and per-block contribution bounds for one sub-block.
#[derive(Clone, Debug)]
pub(super) struct BlockBounds {
    pub(super) has_nonfinite: bool,
    pub(super) storage: BoundsStorage,
    /// Sound upper bound on peak residual/sample contribution magnitude for
    /// overflow-safety checks against the `2^54` 64-bit fast-path limit.
    pub(super) safety: BoundsStorage,
}

impl BlockBounds {
    pub(super) fn empty() -> Self {
        Self {
            has_nonfinite: false,
            storage: BoundsStorage::Dense(Vec::new()),
            safety: BoundsStorage::Dense(Vec::new()),
        }
    }

    #[cfg(test)]
    pub(super) fn new(num_blocks: usize) -> Self {
        Self {
            has_nonfinite: false,
            storage: BoundsStorage::new(num_blocks),
            safety: BoundsStorage::new(num_blocks),
        }
    }

    pub(super) fn reset_for(&mut self, num_blocks: usize) {
        self.has_nonfinite = false;
        self.storage.reset_for(num_blocks);
        self.safety.reset_for(num_blocks);
    }

    pub(super) fn merge(&mut self, other: &Self) {
        if self.has_nonfinite {
            return;
        }
        if other.has_nonfinite {
            self.has_nonfinite = true;
            return;
        }
        if matches!(&self.storage, BoundsStorage::Dense(v) if v.is_empty()) {
            self.storage = other.storage.clone();
            self.safety = other.safety.clone();
            return;
        }
        if matches!(&other.storage, BoundsStorage::Dense(v) if v.is_empty()) {
            return;
        }
        self.storage.merge(&other.storage);
        self.safety.merge(&other.safety);
    }
}

/// Immutable dispatch layout parameters needed by [`BoundsTracker`].
#[derive(Clone, Copy)]
pub(crate) struct BoundsSpec<'a> {
    pub(crate) kernel: Kernel,
    pub(crate) npol: usize,
    pub(crate) gpols: usize,
    pub(crate) terms: usize,
    pub(crate) term_base: usize,
    pub(crate) term_count: usize,
    pub(crate) psf_term_base: usize,
    pub(crate) psf_term_count: usize,
    pub(crate) model_terms: usize,
    pub(crate) weighted: bool,
    pub(crate) adjoint: &'a [RouteTable; 2],
    pub(crate) conj_gpol: [u8; 4],
    pub(crate) model_info: Option<(f32, bool)>,
    pub(crate) lut: &'a [(f32, f32, bool)],
}

/// Active `(plane, w_positive)` run state held in registers / stack scalars.
#[derive(Clone, Copy)]
struct RunBounds {
    valid: bool,
    plane: usize,
    v_max: [f32; MAX_POLS],
    w_max: [f32; MAX_POLS],
    max_data_factor: f32,
    max_psf_factor: f32,
    max_pred_est_factor: f32,
    max_pred_amp_factor: f32,
    max_abs_spectral: f32,
}

impl RunBounds {
    const EMPTY: Self = Self {
        valid: false,
        plane: 0,
        v_max: [0.0; MAX_POLS],
        w_max: [0.0; MAX_POLS],
        max_data_factor: 0.0,
        max_psf_factor: 0.0,
        max_pred_est_factor: 0.0,
        max_pred_amp_factor: 0.0,
        max_abs_spectral: 0.0,
    };
}

/// Register-buffered fixed-point contribution bound accumulator updated
/// inline during record preparation (zero unified-memory re-reads and zero
/// per-sample `routes × npol` inner loops).
///
/// Keeps separate active slots for `w_positive = false` and `true` so
/// oscillating `w` signs within a plane never trigger premature flushes.
pub(crate) struct BoundsTracker<'a> {
    active: bool,
    npol: usize,
    gpols: usize,
    terms: usize,
    term_base: usize,
    term_count: usize,
    psf_term_base: usize,
    psf_term_count: usize,
    model_terms: usize,
    weighted: bool,
    need_values: bool,
    is_residual: bool,
    is_linear_cube: bool,
    is_data_psf: bool,
    model_max: f32,
    adjoint: &'a [RouteTable; 2],
    conj_gpol: [u8; 4],
    lut: &'a [(f32, f32, bool)],
    bounds: &'a mut BlockBounds,
    runs: [RunBounds; 2],
}

impl<'a> BoundsTracker<'a> {
    pub(super) fn new(spec: BoundsSpec<'a>, bounds: &'a mut BlockBounds) -> Self {
        let mut active = !matches!(spec.kernel, Kernel::NativeResidual);
        if !active {
            bounds.has_nonfinite = true;
        }
        let (model_max, is_residual) = match spec.model_info {
            Some((m, nonfin)) => {
                if nonfin || !m.is_finite() {
                    bounds.has_nonfinite = true;
                    active = false;
                    (0.0, false)
                } else {
                    (
                        m,
                        matches!(
                            spec.kernel,
                            Kernel::Residual
                                | Kernel::PredictAndGridResidual
                                | Kernel::LinearCubeResidual
                        ),
                    )
                }
            }
            None => (0.0, false),
        };
        let is_linear_cube = spec.kernel == Kernel::LinearCubeResidual;
        let is_data_psf = spec.kernel == Kernel::SpreadDataPsf;
        Self {
            active,
            npol: spec.npol,
            gpols: spec.gpols,
            terms: spec.terms,
            term_base: spec.term_base,
            term_count: spec.term_count,
            psf_term_base: spec.psf_term_base,
            psf_term_count: spec.psf_term_count,
            model_terms: spec.model_terms,
            weighted: spec.weighted,
            need_values: !spec.weighted || is_data_psf,
            is_residual,
            is_linear_cube,
            is_data_psf,
            model_max,
            adjoint: spec.adjoint,
            conj_gpol: spec.conj_gpol,
            lut: spec.lut,
            bounds,
            runs: [RunBounds::EMPTY; 2],
        }
    }

    #[inline]
    pub(crate) fn is_active(&self) -> bool {
        self.active
    }

    #[inline]
    fn fail_nonfinite(&mut self) {
        self.bounds.has_nonfinite = true;
        self.active = false;
        self.runs[0].valid = false;
        self.runs[1].valid = false;
    }

    /// Record one non-clipped standard/general sample using `values` and
    /// `weights` from the source `SampleBlock`.
    ///
    /// When `norms` is `None`, unit inverse norm (`1.0`) is assumed if
    /// `has_unit_norm` is true (standard / non-`KernelSum` rules).
    #[inline]
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn record_sample(
        &mut self,
        plane: usize,
        w_positive: bool,
        adj_table: u32,
        pred_table: u32,
        predicts: bool,
        gradient: [f32; 2],
        spectral: f32,
        has_unit_norm: bool,
        norms: Option<&[Complex32]>,
        values: &[Complex32],
        weights: &[f32],
    ) {
        if !self.active {
            return;
        }
        if !spectral.is_finite() {
            self.fail_nonfinite();
            return;
        }
        let (tap_abs, _, adj_dense) = self.lut[adj_table as usize];
        if !tap_abs.is_finite() {
            self.fail_nonfinite();
            return;
        }
        let Some(max_norm) = self.scan_pols(has_unit_norm, norms, weights) else {
            return;
        };
        let (pred_amp, pred_est) = if self.is_residual && self.model_max > 0.0 && predicts {
            let (_, l1, d) = self.lut[pred_table as usize];
            let ramp = if d && gradient != [0.0; 2] {
                SQRT2_BOUND
            } else {
                1.0
            };
            let mut taylor = 1.0_f32;
            let abs_s = spectral.abs();
            let mut p = abs_s;
            for _ in 1..self.model_terms {
                taylor += p;
                p *= abs_s;
            }
            (
                self.model_max * l1 * ramp * 2.0 * max_norm * 2.0 * taylor,
                self.model_max * max_norm * taylor,
            )
        } else {
            (0.0, 0.0)
        };
        if !pred_amp.is_finite() || !pred_est.is_finite() {
            self.fail_nonfinite();
            return;
        }
        self.accumulate_sample(
            plane,
            w_positive,
            adj_dense,
            gradient,
            tap_abs,
            pred_amp,
            pred_est,
            spectral.abs(),
            values,
            weights,
        );
    }

    /// Record one non-clipped linear-cube residual sample directly from
    /// resolved leg parameters in registers.
    #[inline]
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn record_linear_cube(
        &mut self,
        plane: usize,
        w_positive: bool,
        adj_table: u32,
        gradient: [f32; 2],
        p0: (bool, u32, [f32; 2]),
        p1: (bool, u32, [f32; 2]),
        values: &[Complex32],
        weights: &[f32],
    ) {
        if !self.active {
            return;
        }
        let (tap_abs, _, adj_dense) = self.lut[adj_table as usize];
        if !tap_abs.is_finite() {
            self.fail_nonfinite();
            return;
        }
        if self.scan_pols(false, None, weights).is_none() {
            return;
        }
        let (pred_amp, pred_est) = if self.is_residual && self.model_max > 0.0 {
            let has_grad = gradient != [0.0; 2];
            let mut amp = 0.0_f32;
            let mut est = 0.0_f32;
            for (predicts, table, alpha) in [p0, p1] {
                if predicts {
                    let (_, l1, d) = self.lut[table as usize];
                    let ramp = if d && has_grad { SQRT2_BOUND } else { 1.0 };
                    let a = alpha[0].abs() + alpha[1].abs();
                    amp += self.model_max * l1 * ramp * a;
                    est += self.model_max * a;
                }
            }
            (amp * 2.0, est)
        } else {
            (0.0, 0.0)
        };
        if !pred_amp.is_finite() || !pred_est.is_finite() {
            self.fail_nonfinite();
            return;
        }
        self.accumulate_sample(
            plane, w_positive, adj_dense, gradient, tap_abs, pred_amp, pred_est, 0.0, values,
            weights,
        );
    }

    /// Single-pass fast path for uniform-table `DirectSlice::push_linear_cube`,
    /// avoiding repeated `lut` indexing and double `0..npol` loops.
    #[inline]
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn record_linear_cube_uniform(
        &mut self,
        plane: usize,
        w_positive: bool,
        adj_tap_abs: f32,
        adj_dense: bool,
        fwd_l1: f32,
        fwd_dense: bool,
        gradient: [f32; 2],
        p0: (bool, [f32; 2]),
        p1: (bool, [f32; 2]),
        values: &[Complex32],
        weights: &[f32],
    ) {
        if !self.active {
            return;
        }
        let slot = usize::from(w_positive);
        if self.runs[slot].valid && self.runs[slot].plane != plane {
            self.flush_slot(slot);
            if !self.active {
                return;
            }
        }
        let mut any_nonzero = false;
        let run = &mut self.runs[slot];
        for vpol in 0..self.npol {
            let w = weights[vpol];
            if !w.is_finite() {
                self.fail_nonfinite();
                return;
            }
            if w != 0.0 {
                let v = values[vpol];
                if !(v.re.is_finite() && v.im.is_finite()) {
                    self.fail_nonfinite();
                    return;
                }
                let vm = v.re.abs().max(v.im.abs());
                if vm > run.v_max[vpol] {
                    run.v_max[vpol] = vm;
                }
                let wa = w.abs();
                if wa > run.w_max[vpol] {
                    run.w_max[vpol] = wa;
                }
                any_nonzero = true;
            }
        }
        if !any_nonzero {
            return;
        }
        if !run.valid {
            run.valid = true;
            run.plane = plane;
        }
        let (pred_amp, pred_est) = if self.is_residual && self.model_max > 0.0 {
            let ramp = if fwd_dense && gradient != [0.0; 2] {
                SQRT2_BOUND
            } else {
                1.0
            };
            let mut a_sum = 0.0_f32;
            if p0.0 {
                a_sum += p0.1[0].abs() + p0.1[1].abs();
            }
            if p1.0 {
                a_sum += p1.1[0].abs() + p1.1[1].abs();
            }
            let est = self.model_max * a_sum;
            let amp = est * fwd_l1 * ramp * 2.0;
            if !amp.is_finite() || !est.is_finite() {
                self.fail_nonfinite();
                return;
            }
            (amp, est)
        } else {
            (0.0, 0.0)
        };
        let ramp_factor = if adj_dense && gradient != [0.0; 2] {
            SQRT2_BOUND
        } else {
            1.0
        };
        let f_data = adj_tap_abs * ramp_factor * 2.0;
        let est_f = pred_est * f_data;
        let amp_f = pred_amp * f_data;
        if f_data > run.max_data_factor {
            run.max_data_factor = f_data;
        }
        if est_f > run.max_pred_est_factor {
            run.max_pred_est_factor = est_f;
        }
        if amp_f > run.max_pred_amp_factor {
            run.max_pred_amp_factor = amp_f;
        }
    }

    /// Single-pass fast path for uniform-table `DirectSlice::push_standard`,
    /// avoiding repeated `lut` indexing and double `0..npol` loops.
    #[inline]
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn record_sample_uniform(
        &mut self,
        plane: usize,
        w_positive: bool,
        adj_tap_abs: f32,
        adj_dense: bool,
        fwd_l1: f32,
        fwd_dense: bool,
        predicts: bool,
        gradient: [f32; 2],
        spectral: f32,
        has_unit_norm: bool,
        values: &[Complex32],
        weights: &[f32],
    ) {
        if !self.active {
            return;
        }
        if !spectral.is_finite() {
            self.fail_nonfinite();
            return;
        }
        let slot = usize::from(w_positive);
        if self.runs[slot].valid && self.runs[slot].plane != plane {
            self.flush_slot(slot);
            if !self.active {
                return;
            }
        }
        let mut any_nonzero = false;
        let need_values = self.need_values;
        let run = &mut self.runs[slot];
        for vpol in 0..self.npol {
            let w = weights[vpol];
            if !w.is_finite() {
                self.fail_nonfinite();
                return;
            }
            if w != 0.0 {
                if need_values {
                    let v = values[vpol];
                    if !(v.re.is_finite() && v.im.is_finite()) {
                        self.fail_nonfinite();
                        return;
                    }
                    let vm = v.re.abs().max(v.im.abs());
                    if vm > run.v_max[vpol] {
                        run.v_max[vpol] = vm;
                    }
                }
                let wa = w.abs();
                if wa > run.w_max[vpol] {
                    run.w_max[vpol] = wa;
                }
                any_nonzero = true;
            }
        }
        if !any_nonzero {
            return;
        }
        if !run.valid {
            run.valid = true;
            run.plane = plane;
        }
        let abs_s = spectral.abs();
        let (pred_amp, pred_est) = if self.is_residual && self.model_max > 0.0 && predicts {
            let max_norm = if has_unit_norm { 1.0_f32 } else { 0.0_f32 };
            let ramp = if fwd_dense && gradient != [0.0; 2] {
                SQRT2_BOUND
            } else {
                1.0
            };
            let mut taylor = 1.0_f32;
            let mut p = abs_s;
            for _ in 1..self.model_terms {
                taylor += p;
                p *= abs_s;
            }
            let amp = self.model_max * fwd_l1 * ramp * 2.0 * max_norm * 2.0 * taylor;
            let est = self.model_max * max_norm * taylor;
            if !amp.is_finite() || !est.is_finite() {
                self.fail_nonfinite();
                return;
            }
            (amp, est)
        } else {
            (0.0, 0.0)
        };
        let ramp_factor = if adj_dense && gradient != [0.0; 2] {
            SQRT2_BOUND
        } else {
            1.0
        };
        let cmul_data = if adj_dense || self.is_residual {
            2.0
        } else {
            1.0
        };
        let cmul_psf = if adj_dense { 2.0 } else { 1.0 };
        let f_data = adj_tap_abs * ramp_factor * cmul_data;
        let f_psf = adj_tap_abs * ramp_factor * cmul_psf;
        let est_f = pred_est * f_data;
        let amp_f = pred_amp * f_data;
        if f_data > run.max_data_factor {
            run.max_data_factor = f_data;
        }
        if f_psf > run.max_psf_factor {
            run.max_psf_factor = f_psf;
        }
        if est_f > run.max_pred_est_factor {
            run.max_pred_est_factor = est_f;
        }
        if amp_f > run.max_pred_amp_factor {
            run.max_pred_amp_factor = amp_f;
        }
        if abs_s > run.max_abs_spectral {
            run.max_abs_spectral = abs_s;
        }
    }

    #[inline]
    fn scan_pols(
        &mut self,
        has_unit_norm: bool,
        norms: Option<&[Complex32]>,
        weights: &[f32],
    ) -> Option<f32> {
        let mut max_norm = 0.0_f32;
        for vpol in 0..self.npol {
            let w = weights[vpol];
            if !w.is_finite() {
                self.fail_nonfinite();
                return None;
            }
            if w != 0.0 {
                if let Some(n_all) = norms {
                    let n = n_all[vpol];
                    if !(n.re.is_finite() && n.im.is_finite()) {
                        self.fail_nonfinite();
                        return None;
                    }
                    let nm = n.re.abs().max(n.im.abs());
                    if nm > max_norm {
                        max_norm = nm;
                    }
                } else if has_unit_norm {
                    max_norm = 1.0;
                }
            }
        }
        Some(max_norm)
    }

    #[inline]
    #[allow(clippy::too_many_arguments)]
    fn accumulate_sample(
        &mut self,
        plane: usize,
        w_positive: bool,
        adj_dense: bool,
        gradient: [f32; 2],
        tap_abs: f32,
        pred_amp: f32,
        pred_est: f32,
        abs_spectral: f32,
        values: &[Complex32],
        weights: &[f32],
    ) {
        let slot = usize::from(w_positive);
        if self.runs[slot].valid && self.runs[slot].plane != plane {
            self.flush_slot(slot);
            if !self.active {
                return;
            }
        }
        let mut any_nonzero = false;
        let need_values = self.need_values;
        for vpol in 0..self.npol {
            let w = weights[vpol];
            if w != 0.0 {
                if need_values {
                    let v = values[vpol];
                    if !(v.re.is_finite() && v.im.is_finite()) {
                        self.fail_nonfinite();
                        return;
                    }
                    let vm = v.re.abs().max(v.im.abs());
                    if vm > self.runs[slot].v_max[vpol] {
                        self.runs[slot].v_max[vpol] = vm;
                    }
                }
                let wa = w.abs();
                if wa > self.runs[slot].w_max[vpol] {
                    self.runs[slot].w_max[vpol] = wa;
                }
                any_nonzero = true;
            }
        }
        if !any_nonzero {
            return;
        }
        let run = &mut self.runs[slot];
        if !run.valid {
            run.valid = true;
            run.plane = plane;
        }
        let ramp_factor = if adj_dense && gradient != [0.0; 2] {
            SQRT2_BOUND
        } else {
            1.0
        };
        let cmul_data = if adj_dense || self.is_residual {
            2.0
        } else {
            1.0
        };
        let cmul_psf = if adj_dense { 2.0 } else { 1.0 };
        let f_data = tap_abs * ramp_factor * cmul_data;
        let f_psf = tap_abs * ramp_factor * cmul_psf;
        let est_f = pred_est * f_data;
        let amp_f = pred_amp * f_data;
        if f_data > run.max_data_factor {
            run.max_data_factor = f_data;
        }
        if f_psf > run.max_psf_factor {
            run.max_psf_factor = f_psf;
        }
        if est_f > run.max_pred_est_factor {
            run.max_pred_est_factor = est_f;
        }
        if amp_f > run.max_pred_amp_factor {
            run.max_pred_amp_factor = amp_f;
        }
        if abs_spectral > run.max_abs_spectral {
            run.max_abs_spectral = abs_spectral;
        }
    }

    /// Flush both `w_positive` run slots into [`BlockBounds`].
    pub(crate) fn flush(&mut self) {
        self.flush_slot(0);
        self.flush_slot(1);
    }

    /// Flush one `w_positive` run slot into [`BlockBounds`].
    fn flush_slot(&mut self, slot: usize) {
        if !self.active || !self.runs[slot].valid {
            self.runs[slot] = RunBounds::EMPTY;
            return;
        }
        let run = self.runs[slot];
        self.runs[slot] = RunBounds::EMPTY;
        let routes = &self.adjoint[slot];
        let spec_arg = if self.is_linear_cube {
            0.0
        } else {
            run.max_abs_spectral
        };
        for r in 0..(routes.count as usize) {
            let mask = routes.vpols[r];
            let mut data_sum = 0.0_f32;
            let mut psf_sum = 0.0_f32;
            for vpol in 0..self.npol {
                if ((mask >> vpol) & 1) != 0 {
                    psf_sum += run.w_max[vpol];
                    if self.need_values {
                        data_sum += run.v_max[vpol];
                    }
                }
            }
            if psf_sum == 0.0 {
                continue;
            }
            let g = usize::from(routes.gpol[r]);
            let partner = usize::from(self.conj_gpol[g]);
            let targets = if partner != g && partner < self.gpols {
                [Some(g), Some(partner)]
            } else {
                [Some(g), None]
            };
            for target_gpol in targets.into_iter().flatten() {
                let pol_base = (run.plane * self.gpols + target_gpol) * self.terms;
                if self.weighted {
                    let base_val = psf_sum * run.max_psf_factor;
                    if !record_terms(
                        self.bounds,
                        pol_base + self.term_base,
                        self.term_count,
                        base_val,
                        base_val,
                        spec_arg,
                    ) {
                        self.active = false;
                        return;
                    }
                } else {
                    let (base_val, safety_val) = if self.is_residual {
                        // Size `block_exp` tightly to the typical residual scale so
                        // residuals keep full ~29-bit precision; track the sound
                        // upper bound separately to guard the 2^54 GPU limit.
                        let data_term = data_sum * run.max_data_factor;
                        let base = data_term.max(psf_sum * run.max_pred_est_factor);
                        let safety =
                            (data_term + psf_sum * run.max_pred_amp_factor) * RESIDUAL_HEADROOM;
                        (base, safety)
                    } else {
                        let v = data_sum * run.max_data_factor;
                        (v, v)
                    };
                    if !record_terms(
                        self.bounds,
                        pol_base + self.term_base,
                        self.term_count,
                        base_val,
                        safety_val,
                        spec_arg,
                    ) {
                        self.active = false;
                        return;
                    }
                    if self.is_data_psf {
                        let psf_val = psf_sum * run.max_psf_factor;
                        if !record_terms(
                            self.bounds,
                            pol_base + self.psf_term_base,
                            self.psf_term_count,
                            psf_val,
                            psf_val,
                            spec_arg,
                        ) {
                            self.active = false;
                            return;
                        }
                    }
                }
            }
        }
    }

    /// Flush any remaining run state at chunk completion.
    pub(crate) fn finish(mut self) {
        self.flush();
    }
}

#[inline]
fn record_terms(
    out: &mut BlockBounds,
    block_base: usize,
    count: usize,
    base: f32,
    safety: f32,
    abs_spectral: f32,
) -> bool {
    if !base.is_finite() || !safety.is_finite() {
        out.has_nonfinite = true;
        return false;
    }
    let mut power = 1.0_f32;
    for t in 0..count {
        let v = base * power;
        let sv = safety * power;
        if !v.is_finite() || !sv.is_finite() {
            out.has_nonfinite = true;
            return false;
        }
        out.storage.record(block_base + t, v);
        out.safety.record(block_base + t, sv);
        power *= abs_spectral;
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    fn iquv_routes() -> [RouteTable; 2] {
        let mut r = RouteTable {
            count: 4,
            ..RouteTable::default()
        };
        // gpol 0,1 read vpols 0,3 (XX, YY); gpol 2,3 read vpols 1,2 (XY, YX)
        r.gpol[..4].copy_from_slice(&[0, 1, 2, 3]);
        r.vpols[..4].copy_from_slice(&[0b1001, 0b1001, 0b0110, 0b0110]);
        [r, r]
    }

    #[test]
    fn tracker_ignores_flagged_nans_and_keeps_per_pol_bounds_tight() {
        let routes = iquv_routes();
        let lut = [(0.5_f32, 1.0_f32, false)];
        let mut bounds = BlockBounds::new(8);
        let spec = BoundsSpec {
            kernel: Kernel::Spread,
            npol: 4,
            gpols: 4,
            terms: 1,
            term_base: 0,
            term_count: 1,
            psf_term_base: 0,
            psf_term_count: 0,
            model_terms: 0,
            weighted: false,
            adjoint: &routes,
            conj_gpol: [0, 1, 2, 3],
            model_info: None,
            lut: &lut,
        };
        let mut tracker = BoundsTracker::new(spec, &mut bounds);
        let vals = [
            Complex32::new(100.0, 0.0),
            Complex32::new(f32::NAN, f32::INFINITY),
            Complex32::new(0.25, -0.5),
            Complex32::new(2.0, -4.0),
        ];
        // Flagged NaN on vpol 1 must be ignored.
        let wts = [1.0, 0.0, 2.0, 3.0];
        tracker.record_sample(
            1, false, 0, 0, false, [0.0; 2], 0.0, false, None, &vals, &wts,
        );
        tracker.finish();
        assert!(!bounds.has_nonfinite);
        let entries: std::collections::HashMap<_, _> =
            bounds.storage.iter_nonzero().into_iter().collect();
        // Plane 1, gpol 0/1: (100 + 4) * 0.5 = 52.0; gpol 2/3: 0.5 * 0.5 = 0.25.
        assert_eq!(entries.get(&4), Some(&52.0));
        assert_eq!(entries.get(&5), Some(&52.0));
        assert_eq!(entries.get(&6), Some(&0.25));
        assert_eq!(entries.get(&7), Some(&0.25));

        // Unflagged NaN must mark nonfinite and deactivate the tracker.
        let mut bounds2 = BlockBounds::new(8);
        let mut tracker2 = BoundsTracker::new(spec, &mut bounds2);
        tracker2.record_sample(
            0, false, 0, 0, false, [0.0; 2], 0.0, false, None, &vals, &[1.0; 4],
        );
        tracker2.finish();
        assert!(bounds2.has_nonfinite);
    }

    #[test]
    fn tracker_flushes_runs_and_bounds_linear_cube_residual_soundly() {
        let routes = iquv_routes();
        let lut = [(0.5_f32, 2.0_f32, false), (0.25_f32, 1.5_f32, true)];
        let mut bounds = BlockBounds::new(16);
        let spec = BoundsSpec {
            kernel: Kernel::LinearCubeResidual,
            npol: 4,
            gpols: 4,
            terms: 1,
            term_base: 0,
            term_count: 1,
            psf_term_base: 0,
            psf_term_count: 0,
            model_terms: 1,
            weighted: false,
            adjoint: &routes,
            conj_gpol: [0, 1, 2, 3],
            model_info: Some((10.0, false)),
            lut: &lut,
        };
        let mut tracker = BoundsTracker::new(spec, &mut bounds);
        let vals = [Complex32::new(1.0, 0.0); 4];
        let wts = [2.0, 0.0, 0.0, 0.0];
        // Plane 0, w_positive=false, then plane 1, w_positive=true.
        tracker.record_linear_cube(
            0,
            false,
            0,
            [0.0; 2],
            (true, 0, [0.5, 0.0]),
            (false, 0, [0.0; 2]),
            &vals,
            &wts,
        );
        tracker.record_linear_cube(
            1,
            true,
            1,
            [1.0, 0.0],
            (true, 1, [0.25, 0.25]),
            (false, 0, [0.0; 2]),
            &vals,
            &wts,
        );
        tracker.finish();
        assert!(!bounds.has_nonfinite);
        let storage: std::collections::HashMap<_, _> =
            bounds.storage.iter_nonzero().into_iter().collect();
        let safety: std::collections::HashMap<_, _> =
            bounds.safety.iter_nonzero().into_iter().collect();
        // Plane 0 gpol 0: est=10*0.5=5, est*psf_sum=10 > data_sum=1, f_data=0.5*2=1 => 10.0.
        assert_eq!(storage.get(&0), Some(&10.0));
        // Plane 0 gpol 0 safety: amp=2*(10*2*1*0.5)=20, (1 + 20*2)*4*1 = 164.0.
        assert_eq!(safety.get(&0), Some(&164.0));
        assert!(storage.contains_key(&4));
        assert!(safety[&4] >= storage[&4]);
    }

    #[test]
    fn tracker_buffers_both_w_signs_on_same_plane_without_losing_bounds() {
        let mut r_neg = RouteTable {
            count: 1,
            ..RouteTable::default()
        };
        r_neg.gpol[0] = 0;
        r_neg.vpols[0] = 0b0001;
        let mut r_pos = RouteTable {
            count: 1,
            ..RouteTable::default()
        };
        r_pos.gpol[0] = 1;
        r_pos.vpols[0] = 0b0001;
        let routes = [r_neg, r_pos];
        let lut = [(0.5_f32, 1.0_f32, false)];
        let mut bounds = BlockBounds::new(4);
        let spec = BoundsSpec {
            kernel: Kernel::Spread,
            npol: 1,
            gpols: 2,
            terms: 1,
            term_base: 0,
            term_count: 1,
            psf_term_base: 0,
            psf_term_count: 0,
            model_terms: 0,
            weighted: false,
            adjoint: &routes,
            conj_gpol: [0, 1, 2, 3],
            model_info: None,
            lut: &lut,
        };
        let mut tracker = BoundsTracker::new(spec, &mut bounds);
        for (w_pos, amp) in [(false, 1.0_f32), (true, 4.0), (false, 3.0), (true, 2.0)] {
            tracker.record_sample(
                0,
                w_pos,
                0,
                0,
                false,
                [0.0; 2],
                0.0,
                false,
                None,
                &[Complex32::new(amp, 0.0)],
                &[1.0],
            );
        }
        assert!(tracker.runs[0].valid && tracker.runs[1].valid);
        tracker.finish();
        let entries: std::collections::HashMap<_, _> =
            bounds.storage.iter_nonzero().into_iter().collect();
        assert_eq!(entries.get(&0), Some(&1.5));
        assert_eq!(entries.get(&1), Some(&2.0));
    }

    #[test]
    fn tracker_propagates_cross_hand_bounds_to_conjugate_partner() {
        let mut r = RouteTable {
            count: 4,
            ..RouteTable::default()
        };
        r.gpol[..4].copy_from_slice(&[0, 1, 2, 3]);
        r.vpols[..4].copy_from_slice(&[0b0001, 0b0010, 0b0100, 0b1000]);
        let routes = [r, r];
        let lut = [(1.0_f32, 1.0_f32, false)];
        let mut bounds = BlockBounds::new(4);
        let spec = BoundsSpec {
            kernel: Kernel::Spread,
            npol: 4,
            gpols: 4,
            terms: 1,
            term_base: 0,
            term_count: 1,
            psf_term_base: 0,
            psf_term_count: 0,
            model_terms: 0,
            weighted: false,
            adjoint: &routes,
            conj_gpol: [0, 2, 1, 3],
            model_info: None,
            lut: &lut,
        };
        let mut tracker = BoundsTracker::new(spec, &mut bounds);
        // RL (vpol 1 -> gpol 1) is huge; LR (vpol 2 -> gpol 2) is flagged.
        let vals = [
            Complex32::new(1.0, 0.0),
            Complex32::new(100.0, 0.0),
            Complex32::new(0.0, 0.0),
            Complex32::new(2.0, 0.0),
        ];
        let wts = [1.0, 1.0, 0.0, 1.0];
        tracker.record_sample(
            0, false, 0, 0, false, [0.0; 2], 0.0, false, None, &vals, &wts,
        );
        tracker.finish();
        let entries: std::collections::HashMap<_, _> =
            bounds.storage.iter_nonzero().into_iter().collect();
        assert_eq!(entries.get(&0), Some(&1.0));
        assert_eq!(entries.get(&1), Some(&100.0));
        assert_eq!(entries.get(&2), Some(&100.0));
        assert_eq!(entries.get(&3), Some(&2.0));
    }
}
