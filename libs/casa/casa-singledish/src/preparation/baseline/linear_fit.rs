// SPDX-License-Identifier: LGPL-3.0-or-later
//! Least-squares fitting and residual clipping shared by the baseline families.

use casa_numerics::LeastSquaresDesign;

/// Maximum Frobenius condition-number upper bound (`||R||_F * ||R^{-1}||_F`)
/// for using the fast orthonormal QR / affine solver instead of SVD.
const MAX_QR_CONDITION_BOUND: f64 = 1.0e6;
/// Minimum lower bound on the smallest singular value (`1 / ||R^{-1}||_F`) so
/// the SVD `1e-12` rank cutoff cannot drop any singular value.
const MIN_QR_SINGULAR_BOUND: f64 = 1.0e-8;

#[cfg(test)]
pub(super) struct Fit {
    pub(super) coefficients: Vec<f64>,
    #[allow(dead_code)]
    pub(super) residuals: Vec<f32>,
    #[allow(dead_code)]
    pub(super) included: Vec<bool>,
    #[allow(dead_code)]
    pub(super) rms: f32,
    #[allow(dead_code)]
    pub(super) boundaries: Vec<usize>,
}

/// Reusable scratch buffers for allocation-free per-spectrum baseline fitting.
#[derive(Default)]
pub(super) struct FitScratch {
    pub(super) included: Vec<bool>,
    pub(super) residuals: Vec<f32>,
    pub(super) coefficients: Vec<f64>,
    rhs: Vec<f64>,
    observed: Vec<f64>,
}

/// Factored design cached across spectra sharing the same basis and channel mask.
pub(super) enum PreparedDesign {
    /// Single constant term (`basis[0][ch] == 1.0` for every channel).
    Constant {
        runs: Vec<(usize, usize)>,
        count: usize,
    },
    /// Two terms with `basis[0][ch] == 1.0` (e.g. linear polynomial or Chebyshev).
    /// Equivalent to exact QR with `u0 = 1/sqrt(m)`, `u1 = (x - mean_x)/sqrt(s_xx)`.
    Affine {
        runs: Vec<(usize, usize)>,
        count: usize,
        mean_x: f64,
        inv_s_xx: f64,
    },
    /// Orthonormal QR factorization (`A = Q R`) computed via twice-orthogonalized MGS.
    /// `q` is stored term-major over the `count` included samples (`terms * count`);
    /// `r` is row-major upper triangular (`terms * terms`).
    Qr {
        runs: Vec<(usize, usize)>,
        count: usize,
        terms: usize,
        q: Vec<f64>,
        r: Vec<f64>,
    },
    /// Exact SVD fallback for singular, rank-deficient, or ill-conditioned systems.
    Svd {
        runs: Vec<(usize, usize)>,
        count: usize,
        design: LeastSquaresDesign,
    },
}

impl PreparedDesign {
    fn runs(&self) -> &[(usize, usize)] {
        match self {
            Self::Constant { runs, .. }
            | Self::Affine { runs, .. }
            | Self::Qr { runs, .. }
            | Self::Svd { runs, .. } => runs,
        }
    }

    fn count(&self) -> usize {
        match self {
            Self::Constant { count, .. }
            | Self::Affine { count, .. }
            | Self::Qr { count, .. }
            | Self::Svd { count, .. } => *count,
        }
    }

    fn solve(
        &self,
        spectrum: &[f32],
        basis: &[f64],
        channels: usize,
        coefficients: &mut Vec<f64>,
        rhs: &mut Vec<f64>,
        observed: &mut Vec<f64>,
    ) -> bool {
        match self {
            Self::Constant { runs, count } => {
                let (mut s0, mut s1, mut s2, mut s3) = (0.0_f64, 0.0_f64, 0.0_f64, 0.0_f64);
                let mut all_finite = true;
                for &(start, end) in runs {
                    let slice = &spectrum[start..end];
                    let (chunks, tail) = slice.as_chunks::<4>();
                    for &[y0, y1, y2, y3] in chunks {
                        all_finite &=
                            y0.is_finite() & y1.is_finite() & y2.is_finite() & y3.is_finite();
                        s0 += f64::from(y0);
                        s1 += f64::from(y1);
                        s2 += f64::from(y2);
                        s3 += f64::from(y3);
                    }
                    for &y in tail {
                        all_finite &= y.is_finite();
                        s0 += f64::from(y);
                    }
                }
                if !all_finite {
                    return false;
                }
                let c0 = ((s0 + s1) + (s2 + s3)) / (*count as f64);
                if !c0.is_finite() {
                    return false;
                }
                coefficients.clear();
                coefficients.push(c0);
                true
            }
            Self::Affine {
                runs,
                count,
                mean_x,
                inv_s_xx,
            } => {
                let x_col = &basis[channels..2 * channels];
                let mean_x = *mean_x;
                let (mut y0_sum, mut y1_sum, mut y2_sum, mut y3_sum) = (0.0_f64, 0.0, 0.0, 0.0);
                let (mut d0_sum, mut d1_sum, mut d2_sum, mut d3_sum) = (0.0_f64, 0.0, 0.0, 0.0);
                let mut all_finite = true;
                for &(start, end) in runs {
                    let ys = &spectrum[start..end];
                    let xs = &x_col[start..end];
                    let (ychunks, ytail) = ys.as_chunks::<4>();
                    let (xchunks, xtail) = xs.as_chunks::<4>();
                    for (&[y0, y1, y2, y3], &[x0, x1, x2, x3]) in ychunks.iter().zip(xchunks) {
                        all_finite &=
                            y0.is_finite() & y1.is_finite() & y2.is_finite() & y3.is_finite();
                        let (fy0, fy1, fy2, fy3) =
                            (f64::from(y0), f64::from(y1), f64::from(y2), f64::from(y3));
                        y0_sum += fy0;
                        y1_sum += fy1;
                        y2_sum += fy2;
                        y3_sum += fy3;
                        d0_sum += (x0 - mean_x) * fy0;
                        d1_sum += (x1 - mean_x) * fy1;
                        d2_sum += (x2 - mean_x) * fy2;
                        d3_sum += (x3 - mean_x) * fy3;
                    }
                    for (&y, &x) in ytail.iter().zip(xtail) {
                        all_finite &= y.is_finite();
                        let yf = f64::from(y);
                        y0_sum += yf;
                        d0_sum += (x - mean_x) * yf;
                    }
                }
                if !all_finite {
                    return false;
                }
                let sum_y = (y0_sum + y1_sum) + (y2_sum + y3_sum);
                let sum_dx_y = (d0_sum + d1_sum) + (d2_sum + d3_sum);
                let c1 = sum_dx_y * (*inv_s_xx);
                let c0 = sum_y / (*count as f64) - c1 * mean_x;
                if !c0.is_finite() || !c1.is_finite() {
                    return false;
                }
                coefficients.clear();
                coefficients.push(c0);
                coefficients.push(c1);
                true
            }
            Self::Qr {
                runs,
                count,
                terms,
                q,
                r,
            } => solve_qr(spectrum, runs, *count, *terms, q, r, coefficients, rhs),
            Self::Svd {
                runs,
                count,
                design,
            } => {
                observed.clear();
                observed.reserve(count.saturating_sub(observed.capacity()));
                let mut all_finite = true;
                for &(start, end) in runs {
                    for &y in &spectrum[start..end] {
                        all_finite &= y.is_finite();
                        observed.push(f64::from(y));
                    }
                }
                if !all_finite {
                    return false;
                }
                let Some(solution) = design.solve(observed) else {
                    return false;
                };
                coefficients.clear();
                coefficients.extend_from_slice(&solution);
                true
            }
        }
    }
}

pub(super) struct LinearFit {
    /// Term-major basis values: `basis[term * channels + channel]`.
    pub(super) basis: Vec<f64>,
    pub(super) channels: usize,
    pub(super) terms: usize,
    /// True when `basis[0..channels]` is identically `1.0`.
    pub(super) unit_first_term: bool,
    // First endpoint after each segment. The sample immediately before
    // this index stays eligible in Sakura's clipping pass.
    pub(super) segment_ends: Vec<usize>,
    pub(super) failure: &'static str,
}

impl LinearFit {
    pub(super) fn prepare(&self, included: &[bool]) -> Option<PreparedDesign> {
        if self.terms == 0 || included.len() < self.channels {
            return None;
        }
        let (runs, count) = included_runs(&included[..self.channels]);
        if count < self.terms {
            return None;
        }
        for term in 0..self.terms {
            let col = &self.basis[term * self.channels..(term + 1) * self.channels];
            for &(start, end) in &runs {
                if col[start..end].iter().any(|value| !value.is_finite()) {
                    return None;
                }
            }
        }
        if self.terms == 1 && self.unit_first_term {
            return Some(PreparedDesign::Constant { runs, count });
        }
        if self.terms == 2 && self.unit_first_term {
            if let Some(design) = prepare_affine(&self.basis, self.channels, &runs, count) {
                return Some(design);
            }
        } else if let Some(design) =
            prepare_qr(&self.basis, self.channels, self.terms, &runs, count)
        {
            return Some(design);
        }
        prepare_svd(&self.basis, self.channels, self.terms, runs, count)
    }

    #[cfg(test)]
    pub(super) fn channel_basis(&self, channel: usize) -> Vec<f64> {
        (0..self.terms)
            .map(|term| self.basis[term * self.channels + channel])
            .collect()
    }

    /// Solve and subtract the fitted baseline in place on `spectrum`.
    ///
    /// On `Ok(Some((rms, clipped_used)))`:
    /// - `spectrum` has been overwritten with the residuals.
    /// - `scratch.coefficients` holds the fitted coefficients.
    /// - If `clipped_used` is `true`, the final included mask is in `scratch.included`;
    ///   otherwise the final included mask equals the input `included`.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn solve_in_place(
        &self,
        spectrum: &mut [f32],
        included: &[bool],
        clip_sigma: f64,
        max_fits: usize,
        need_rms: bool,
        mut first_design: Option<&mut Option<PreparedDesign>>,
        scratch: &mut FitScratch,
    ) -> Result<Option<(f32, bool)>, String> {
        if max_fits == 1 {
            return self.solve_single_pass_in_place(
                spectrum,
                included,
                need_rms,
                first_design,
                scratch,
            );
        }
        scratch.included.clear();
        scratch.included.extend_from_slice(included);
        scratch.residuals.resize(self.channels, 0.0);
        for iteration in 0..max_fits {
            let mut uncached = None;
            let design_slot = first_design.take().unwrap_or(&mut uncached);
            if design_slot.is_none() {
                let Some(finite) = count_and_check_finite(spectrum, &scratch.included, self.terms)
                else {
                    return if iteration == 0 {
                        Ok(None)
                    } else {
                        Err(self.failure.into())
                    };
                };
                if !finite {
                    return Err(self.failure.into());
                }
                *design_slot = self.prepare(&scratch.included);
            }
            let Some(design) = design_slot.as_ref() else {
                return Err(self.failure.into());
            };
            if !design.solve(
                spectrum,
                &self.basis,
                self.channels,
                &mut scratch.coefficients,
                &mut scratch.rhs,
                &mut scratch.observed,
            ) {
                return Err(self.failure.into());
            }
            self.subtract_into(spectrum, &scratch.coefficients, &mut scratch.residuals);
            let is_last = iteration + 1 >= max_fits;
            let (mean, rms) = if !is_last || need_rms {
                residual_stats(&scratch.residuals, design.runs(), design.count())
            } else {
                (0.0, 0.0)
            };
            if !is_last
                && self.clip(
                    &scratch.residuals,
                    &mut scratch.included,
                    mean,
                    clip_sigma * rms,
                )
            {
                continue;
            }
            spectrum.copy_from_slice(&scratch.residuals);
            return Ok(Some((rms as f32, true)));
        }
        Err(self.failure.into())
    }

    fn solve_single_pass_in_place(
        &self,
        spectrum: &mut [f32],
        included: &[bool],
        need_rms: bool,
        first_design: Option<&mut Option<PreparedDesign>>,
        scratch: &mut FitScratch,
    ) -> Result<Option<(f32, bool)>, String> {
        let mut uncached = None;
        let design_slot = first_design.unwrap_or(&mut uncached);
        if design_slot.is_none() {
            let Some(finite) = count_and_check_finite(spectrum, included, self.terms) else {
                return Ok(None);
            };
            if !finite {
                return Err(self.failure.into());
            }
            *design_slot = self.prepare(included);
        }
        let Some(design) = design_slot.as_ref() else {
            return Err(self.failure.into());
        };
        if !design.solve(
            spectrum,
            &self.basis,
            self.channels,
            &mut scratch.coefficients,
            &mut scratch.rhs,
            &mut scratch.observed,
        ) {
            return Err(self.failure.into());
        }
        self.subtract_in_place(spectrum, &scratch.coefficients);
        let rms = if need_rms {
            residual_stats(spectrum, design.runs(), design.count()).1 as f32
        } else {
            0.0
        };
        Ok(Some((rms, false)))
    }

    /// Solve and subtract using an immutable shared design for iteration 0.
    ///
    /// Subsequent clipping iterations (`iteration >= 1`) prepare an uncached
    /// design on the clipped mask without mutating the shared cache.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn solve_in_place_with_shared_design(
        &self,
        spectrum: &mut [f32],
        included: &[bool],
        clip_sigma: f64,
        max_fits: usize,
        need_rms: bool,
        shared_design: &PreparedDesign,
        scratch: &mut FitScratch,
    ) -> Result<Option<(f32, bool)>, String> {
        if max_fits == 1 {
            if !shared_design.solve(
                spectrum,
                &self.basis,
                self.channels,
                &mut scratch.coefficients,
                &mut scratch.rhs,
                &mut scratch.observed,
            ) {
                return Err(self.failure.into());
            }
            self.subtract_in_place(spectrum, &scratch.coefficients);
            let rms = if need_rms {
                residual_stats(spectrum, shared_design.runs(), shared_design.count()).1 as f32
            } else {
                0.0
            };
            return Ok(Some((rms, false)));
        }
        scratch.included.clear();
        scratch.included.extend_from_slice(included);
        scratch.residuals.resize(self.channels, 0.0);
        for iteration in 0..max_fits {
            let uncached;
            let design = if iteration == 0 {
                shared_design
            } else {
                let Some(finite) = count_and_check_finite(spectrum, &scratch.included, self.terms)
                else {
                    return Err(self.failure.into());
                };
                if !finite {
                    return Err(self.failure.into());
                }
                uncached = self.prepare(&scratch.included);
                let Some(design) = uncached.as_ref() else {
                    return Err(self.failure.into());
                };
                design
            };
            if !design.solve(
                spectrum,
                &self.basis,
                self.channels,
                &mut scratch.coefficients,
                &mut scratch.rhs,
                &mut scratch.observed,
            ) {
                return Err(self.failure.into());
            }
            self.subtract_into(spectrum, &scratch.coefficients, &mut scratch.residuals);
            let is_last = iteration + 1 >= max_fits;
            let (mean, rms) = if !is_last || need_rms {
                residual_stats(&scratch.residuals, design.runs(), design.count())
            } else {
                (0.0, 0.0)
            };
            if !is_last
                && self.clip(
                    &scratch.residuals,
                    &mut scratch.included,
                    mean,
                    clip_sigma * rms,
                )
            {
                continue;
            }
            spectrum.copy_from_slice(&scratch.residuals);
            return Ok(Some((rms as f32, true)));
        }
        Err(self.failure.into())
    }

    #[cfg(test)]
    pub(super) fn solve(
        &self,
        spectrum: &[f32],
        included: &[bool],
        clip_sigma: f64,
        max_fits: usize,
        first_design: Option<&mut Option<PreparedDesign>>,
    ) -> Result<Option<Fit>, String> {
        let mut scratch = FitScratch::default();
        let mut residuals = spectrum.to_vec();
        let Some((rms, clipped_used)) = self.solve_in_place(
            &mut residuals,
            included,
            clip_sigma,
            max_fits,
            true,
            first_design,
            &mut scratch,
        )?
        else {
            return Ok(None);
        };
        let final_included = if clipped_used {
            scratch.included
        } else {
            included.to_vec()
        };
        Ok(Some(Fit {
            coefficients: scratch.coefficients,
            residuals,
            included: final_included,
            rms,
            boundaries: Vec::new(),
        }))
    }

    fn subtract_in_place(&self, spectrum: &mut [f32], coefficients: &[f64]) {
        let n = self.channels;
        match (self.terms, self.unit_first_term) {
            (1, true) => {
                let fit = coefficients[0] as f32;
                for sample in &mut spectrum[..n] {
                    *sample -= fit;
                }
            }
            (1, false) => {
                let c0 = coefficients[0];
                let b0 = &self.basis[..n];
                for (sample, &v0) in spectrum[..n].iter_mut().zip(b0) {
                    *sample -= (c0 * v0) as f32;
                }
            }
            (2, true) => {
                let (c0, c1) = (coefficients[0], coefficients[1]);
                let b1 = &self.basis[n..2 * n];
                for (sample, &v1) in spectrum[..n].iter_mut().zip(b1) {
                    *sample -= (c0 + c1 * v1) as f32;
                }
            }
            (2, false) => {
                let (c0, c1) = (coefficients[0], coefficients[1]);
                let b0 = &self.basis[..n];
                let b1 = &self.basis[n..2 * n];
                for i in 0..n {
                    spectrum[i] -= (c0 * b0[i] + c1 * b1[i]) as f32;
                }
            }
            (3, true) => {
                let (c0, c1, c2) = (coefficients[0], coefficients[1], coefficients[2]);
                let b1 = &self.basis[n..2 * n];
                let b2 = &self.basis[2 * n..3 * n];
                for i in 0..n {
                    spectrum[i] -= (c0 + c1 * b1[i] + c2 * b2[i]) as f32;
                }
            }
            (4, true) => {
                let (c0, c1, c2, c3) = (
                    coefficients[0],
                    coefficients[1],
                    coefficients[2],
                    coefficients[3],
                );
                let b1 = &self.basis[n..2 * n];
                let b2 = &self.basis[2 * n..3 * n];
                let b3 = &self.basis[3 * n..4 * n];
                for i in 0..n {
                    spectrum[i] -= (c0 + c1 * b1[i] + c2 * b2[i] + c3 * b3[i]) as f32;
                }
            }
            _ => {
                const TILE: usize = 64;
                let mut acc_buf = [0.0_f64; TILE];
                let mut start = 0;
                while start < n {
                    let len = (n - start).min(TILE);
                    let acc = &mut acc_buf[..len];
                    if self.unit_first_term {
                        acc.fill(coefficients[0]);
                    } else {
                        let c0 = coefficients[0];
                        let b0 = &self.basis[start..start + len];
                        for i in 0..len {
                            acc[i] = c0 * b0[i];
                        }
                    }
                    for (term, &coeff) in coefficients.iter().enumerate().skip(1) {
                        let bt = &self.basis[term * n + start..term * n + start + len];
                        for i in 0..len {
                            acc[i] += coeff * bt[i];
                        }
                    }
                    let out = &mut spectrum[start..start + len];
                    for i in 0..len {
                        out[i] -= acc[i] as f32;
                    }
                    start += len;
                }
            }
        }
    }

    fn subtract_into(&self, spectrum: &[f32], coefficients: &[f64], residuals: &mut [f32]) {
        let n = self.channels;
        residuals[..n].copy_from_slice(&spectrum[..n]);
        self.subtract_in_place(&mut residuals[..n], coefficients);
    }

    fn clip(&self, residuals: &[f32], included: &mut [bool], mean: f64, radius: f64) -> bool {
        let radius = f64::from(radius as f32);
        let lower = (mean - radius) as f32;
        let upper = (mean + radius) as f32;
        let mut changed = false;
        let mut endpoints = self.segment_ends.iter().copied();
        let mut next = endpoints.next();
        for (channel, (&value, use_channel)) in residuals.iter().zip(included).enumerate() {
            if next == Some(channel + 1) {
                next = endpoints.next();
            } else if *use_channel && (value - lower) * (upper - value) < 0. {
                *use_channel = false;
                changed = true;
            }
        }
        changed
    }
}

fn included_runs(included: &[bool]) -> (Vec<(usize, usize)>, usize) {
    let mut runs = Vec::new();
    let mut count = 0usize;
    let mut start = None;
    for (channel, &use_channel) in included.iter().enumerate() {
        if use_channel {
            start.get_or_insert(channel);
        } else if let Some(first) = start.take() {
            runs.push((first, channel));
            count += channel - first;
        }
    }
    if let Some(first) = start {
        runs.push((first, included.len()));
        count += included.len() - first;
    }
    (runs, count)
}

/// Returns `None` if fewer than `min_terms` channels are included; otherwise
/// `Some(all_finite)` indicating whether every included sample is finite.
fn count_and_check_finite(spectrum: &[f32], included: &[bool], min_terms: usize) -> Option<bool> {
    let mut count = 0usize;
    let mut all_finite = true;
    for (&value, &use_channel) in spectrum.iter().zip(included) {
        if use_channel {
            count += 1;
            all_finite &= value.is_finite();
        }
    }
    (count >= min_terms).then_some(all_finite)
}

fn residual_stats(residuals: &[f32], runs: &[(usize, usize)], count: usize) -> (f64, f64) {
    let mut sum = 0.0_f64;
    let mut power = 0.0_f64;
    for &(start, end) in runs {
        for &value in &residuals[start..end] {
            let value = f64::from(value);
            sum += value;
            power += value * value;
        }
    }
    let count = count as f64;
    let mean = sum / count;
    let rms = (power / count - mean * mean).abs().sqrt();
    (mean, rms)
}

fn prepare_affine(
    basis: &[f64],
    channels: usize,
    runs: &[(usize, usize)],
    count: usize,
) -> Option<PreparedDesign> {
    let x_col = &basis[channels..2 * channels];
    let mut sum_x = 0.0_f64;
    for &(start, end) in runs {
        for &x in &x_col[start..end] {
            sum_x += x;
        }
    }
    let c = count as f64;
    let mean_x = sum_x / c;
    let mut s_xx = 0.0_f64;
    for &(start, end) in runs {
        for &x in &x_col[start..end] {
            let dx = x - mean_x;
            s_xx += dx * dx;
        }
    }
    if s_xx <= 0.0 || !s_xx.is_finite() {
        return None;
    }
    let m2 = 1.0 + mean_x * mean_x;
    let norm_r = (c * m2 + s_xx).sqrt();
    let norm_r_inv = (1.0 / c + m2 / s_xx).sqrt();
    if norm_r_inv.is_finite()
        && (1.0 / norm_r_inv) > MIN_QR_SINGULAR_BOUND
        && norm_r * norm_r_inv < MAX_QR_CONDITION_BOUND
    {
        Some(PreparedDesign::Affine {
            runs: runs.to_vec(),
            count,
            mean_x,
            inv_s_xx: 1.0 / s_xx,
        })
    } else {
        None
    }
}

fn prepare_qr(
    basis: &[f64],
    channels: usize,
    terms: usize,
    runs: &[(usize, usize)],
    count: usize,
) -> Option<PreparedDesign> {
    let mut q = vec![0.0_f64; terms * count];
    for term in 0..terms {
        let src = &basis[term * channels..(term + 1) * channels];
        let dst = &mut q[term * count..(term + 1) * count];
        let mut offset = 0;
        for &(start, end) in runs {
            let len = end - start;
            dst[offset..offset + len].copy_from_slice(&src[start..end]);
            offset += len;
        }
    }
    let mut r = vec![0.0_f64; terms * terms];
    for j in 0..terms {
        let (prev_q, rest_q) = q.split_at_mut(j * count);
        let q_j = &mut rest_q[..count];
        for _pass in 0..2 {
            for i in 0..j {
                let q_i = &prev_q[i * count..(i + 1) * count];
                let mut dot = 0.0_f64;
                for p in 0..count {
                    dot += q_i[p] * q_j[p];
                }
                r[i * terms + j] += dot;
                for p in 0..count {
                    q_j[p] -= dot * q_i[p];
                }
            }
        }
        let mut norm_sq = 0.0_f64;
        for &v in q_j.iter() {
            norm_sq += v * v;
        }
        let norm = norm_sq.sqrt();
        if !norm.is_finite() || norm <= MIN_QR_SINGULAR_BOUND {
            return None;
        }
        r[j * terms + j] = norm;
        let inv_norm = 1.0 / norm;
        for v in q_j.iter_mut() {
            *v *= inv_norm;
        }
    }
    let mut r_inv = vec![0.0_f64; terms * terms];
    for col in 0..terms {
        let diag = r[col * terms + col];
        if !diag.is_finite() || diag == 0.0 {
            return None;
        }
        r_inv[col * terms + col] = 1.0 / diag;
        for row in (0..col).rev() {
            let mut sum = 0.0_f64;
            for p in (row + 1)..=col {
                sum += r[row * terms + p] * r_inv[p * terms + col];
            }
            r_inv[row * terms + col] = -sum / r[row * terms + row];
        }
    }
    let norm_r = r.iter().map(|&v| v * v).sum::<f64>().sqrt();
    let norm_r_inv = r_inv.iter().map(|&v| v * v).sum::<f64>().sqrt();
    if norm_r_inv.is_finite()
        && (1.0 / norm_r_inv) > MIN_QR_SINGULAR_BOUND
        && norm_r * norm_r_inv < MAX_QR_CONDITION_BOUND
    {
        Some(PreparedDesign::Qr {
            runs: runs.to_vec(),
            count,
            terms,
            q,
            r,
        })
    } else {
        None
    }
}

fn prepare_svd(
    basis: &[f64],
    channels: usize,
    terms: usize,
    runs: Vec<(usize, usize)>,
    count: usize,
) -> Option<PreparedDesign> {
    let mut rows_flat = vec![0.0_f64; count * terms];
    let mut row_idx = 0;
    for &(start, end) in &runs {
        for ch in start..end {
            let dst = &mut rows_flat[row_idx * terms..(row_idx + 1) * terms];
            for (term, slot) in dst.iter_mut().enumerate() {
                *slot = basis[term * channels + ch];
            }
            row_idx += 1;
        }
    }
    let design = LeastSquaresDesign::unweighted(rows_flat.chunks_exact(terms), terms)?;
    Some(PreparedDesign::Svd {
        runs,
        count,
        design,
    })
}

#[allow(clippy::too_many_arguments)]
fn solve_qr(
    spectrum: &[f32],
    runs: &[(usize, usize)],
    count: usize,
    terms: usize,
    q: &[f64],
    r: &[f64],
    coefficients: &mut Vec<f64>,
    rhs: &mut Vec<f64>,
) -> bool {
    rhs.resize(terms, 0.0);
    let mut all_finite = true;
    let mut t = 0;
    while t + 4 <= terms {
        let q0 = &q[t * count..(t + 1) * count];
        let q1 = &q[(t + 1) * count..(t + 2) * count];
        let q2 = &q[(t + 2) * count..(t + 3) * count];
        let q3 = &q[(t + 3) * count..(t + 4) * count];
        let (mut s0, mut s1, mut s2, mut s3) = (0.0, 0.0, 0.0, 0.0);
        let mut offset = 0;
        for &(start, end) in runs {
            let len = end - start;
            let ys = &spectrum[start..end];
            let r0 = &q0[offset..offset + len];
            let r1 = &q1[offset..offset + len];
            let r2 = &q2[offset..offset + len];
            let r3 = &q3[offset..offset + len];
            if t == 0 {
                for i in 0..len {
                    let y = ys[i];
                    all_finite &= y.is_finite();
                    let yf = f64::from(y);
                    s0 += r0[i] * yf;
                    s1 += r1[i] * yf;
                    s2 += r2[i] * yf;
                    s3 += r3[i] * yf;
                }
            } else {
                for i in 0..len {
                    let yf = f64::from(ys[i]);
                    s0 += r0[i] * yf;
                    s1 += r1[i] * yf;
                    s2 += r2[i] * yf;
                    s3 += r3[i] * yf;
                }
            }
            offset += len;
        }
        if t == 0 && !all_finite {
            return false;
        }
        rhs[t] = s0;
        rhs[t + 1] = s1;
        rhs[t + 2] = s2;
        rhs[t + 3] = s3;
        t += 4;
    }
    match terms - t {
        3 => {
            let q0 = &q[t * count..(t + 1) * count];
            let q1 = &q[(t + 1) * count..(t + 2) * count];
            let q2 = &q[(t + 2) * count..(t + 3) * count];
            let (mut s0, mut s1, mut s2) = (0.0, 0.0, 0.0);
            let mut offset = 0;
            for &(start, end) in runs {
                let len = end - start;
                let ys = &spectrum[start..end];
                let r0 = &q0[offset..offset + len];
                let r1 = &q1[offset..offset + len];
                let r2 = &q2[offset..offset + len];
                for i in 0..len {
                    let y = ys[i];
                    if t == 0 {
                        all_finite &= y.is_finite();
                    }
                    let yf = f64::from(y);
                    s0 += r0[i] * yf;
                    s1 += r1[i] * yf;
                    s2 += r2[i] * yf;
                }
                offset += len;
            }
            rhs[t] = s0;
            rhs[t + 1] = s1;
            rhs[t + 2] = s2;
        }
        2 => {
            let q0 = &q[t * count..(t + 1) * count];
            let q1 = &q[(t + 1) * count..(t + 2) * count];
            let (mut s0, mut s1) = (0.0, 0.0);
            let mut offset = 0;
            for &(start, end) in runs {
                let len = end - start;
                let ys = &spectrum[start..end];
                let r0 = &q0[offset..offset + len];
                let r1 = &q1[offset..offset + len];
                for i in 0..len {
                    let y = ys[i];
                    if t == 0 {
                        all_finite &= y.is_finite();
                    }
                    let yf = f64::from(y);
                    s0 += r0[i] * yf;
                    s1 += r1[i] * yf;
                }
                offset += len;
            }
            rhs[t] = s0;
            rhs[t + 1] = s1;
        }
        1 => {
            let q0 = &q[t * count..(t + 1) * count];
            let mut s0 = 0.0;
            let mut offset = 0;
            for &(start, end) in runs {
                let len = end - start;
                let ys = &spectrum[start..end];
                let r0 = &q0[offset..offset + len];
                for i in 0..len {
                    let y = ys[i];
                    if t == 0 {
                        all_finite &= y.is_finite();
                    }
                    s0 += r0[i] * f64::from(y);
                }
                offset += len;
            }
            rhs[t] = s0;
        }
        _ => {}
    }
    if !all_finite {
        return false;
    }
    coefficients.resize(terms, 0.0);
    for i in (0..terms).rev() {
        let mut sum = rhs[i];
        let row = &r[i * terms..];
        for j in (i + 1)..terms {
            sum -= row[j] * coefficients[j];
        }
        let value = sum / row[i];
        if !value.is_finite() {
            return false;
        }
        coefficients[i] = value;
    }
    true
}
