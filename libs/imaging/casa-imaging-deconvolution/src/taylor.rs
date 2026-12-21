// SPDX-License-Identifier: LGPL-3.0-or-later
//! Multi-term multi-frequency CLEAN, as CASA's `SDAlgorithmMSMFS` runs
//! `MultiTermMatrixCleaner::mtclean`
//! (`synthesis/MeasurementEquations/MultiTermMatrixCleaner.cc`).

use casa_numerics::invert_symmetric_positive_definite;

use crate::Error;
use crate::patch::subtract_multi_window_extrema;
use crate::plane::{
    BAND_TILES, PlaneShape, Support, TILE_SIDE, TileAccumulator, TileExtrema, TileSummary,
    beam_patch, flush_band, scan_band_cols_masked, scan_band_cols_unmasked, scan_col_minmax_masked,
    scan_col_minmax_unmasked, tile_extrema_bytes,
};
use crate::scales::{
    LANE_OVERHEAD_BYTES, PlaneFft, ScaleBank, active_lanes, owned_plan_bytes, plane_bytes,
    planning_bytes, run_lanes, spectrum_bytes,
};
use crate::solver::{Candidate, Delta, MinorCycleView, Next, Solver, StepEnd};

/// The scale-mask threshold of the multi-term cleaner (`setupUserMask`).
const SCALE_MASK_THRESHOLD: f64 = 0.1;
/// Mean ratio difference below which two Hessian rows count as dependent.
const DEPENDENT_ROWS: f64 = 1.0e-4;

/// Multi-term CLEAN of `terms` Taylor coefficients on one plane.
///
/// Each iteration solves the per-scale Hessian at every pixel for the
/// Taylor coefficients, picks the pixel and scale of largest
/// `bias · Σ_t c_t R_t`, and subtracts the Hessian-weighted PSF patches. The
/// update is confined to the `findBeamPatch` patch of the PSF (at least 80
/// pixels), and the step stops when the principal residual, the point-scale
/// residual over the Hessian's first entry, falls below the threshold.
/// tclean's positive loop gain disables the cleaner's adaptive-gain
/// divergence checks, so there are none.
#[derive(Clone, Debug, PartialEq)]
pub struct Taylor {
    terms: usize,
    scales: Vec<f64>,
    small_scale_bias: f64,
    fft_threads: usize,
    convolution_lanes: usize,
}

impl Taylor {
    /// Multi-term CLEAN of `terms` coefficients on scales `scales` (pixels,
    /// ascending) with CASA's small-scale bias, its scale transforms on one
    /// thread.
    #[must_use]
    pub fn new(terms: usize, scales: Vec<f64>, small_scale_bias: f64) -> Self {
        Self {
            terms,
            scales,
            small_scale_bias,
            fft_threads: 1,
            convolution_lanes: 1,
        }
    }

    /// The solver with its scale transforms on `threads` FFTW threads: a
    /// plane cleaned alone may take its team's threads (#449).
    #[must_use]
    pub const fn with_fft_threads(mut self, threads: usize) -> Self {
        self.fft_threads = threads;
        self
    }

    /// Bound the concurrent `(term, scale)` Hessian, right-hand-side, and mask
    /// convolutions and plane scans executed on the active rayon worker pool
    /// for a lone plane (#799).
    #[must_use]
    pub const fn with_convolution_lanes(mut self, lanes: usize) -> Self {
        self.convolution_lanes = if lanes == 0 { 1 } else { lanes };
        self
    }

    /// The scales a plane of `shape` cleans with: those larger than half the
    /// image are dropped (`verifyScaleSizes`).
    fn sizes(&self, shape: PlaneShape) -> Vec<f64> {
        self.scales
            .iter()
            .copied()
            .filter(|size| *size <= (shape.nx / 2) as f64 && *size <= (shape.ny / 2) as f64)
            .collect()
    }
}

/// PSF-dependent products built once per PSF for [`Taylor`].
pub struct TaylorPrepared {
    shape: PlaneShape,
    terms: usize,
    scales: Vec<f64>,
    small_scale_bias: f64,
    fft_threads: usize,
    psf_peak: [usize; 2],
    bank: ScaleBank,
    patch: usize,
    /// `PSF_{t1+t2} ⊛ scale_s1 ⊛ scale_s2` patches, `patch × patch`.
    hessian: Vec<Vec<f64>>,
    /// Per scale, the inverse Hessian (row-major `terms × terms`).
    inverse: Vec<Vec<f64>>,
    /// First entry of the point-scale normal matrix.
    principal: f64,
}

impl TaylorPrepared {
    /// Heap bytes retained by these prepared multi-term PSF products.
    #[must_use]
    pub fn bytes(&self) -> u64 {
        taylor_prepared_bytes(&self.scales, self.shape, self.terms, self.fft_threads)
    }

    fn scales(&self) -> usize {
        self.bank.len()
    }

    /// `IND4`: the packed Hessian patch of term pair `(t1, t2)` and scale
    /// pair `(s1, s2)`.
    fn hessian_index(&self, t1: usize, t2: usize, s1: usize, s2: usize) -> usize {
        let (t1, t2) = (t1.max(t2), t1.min(t2));
        let (s1, s2) = (s1.max(s2), s1.min(s2));
        let scale_pairs = self.scales() * (self.scales() + 1) / 2;
        (t1 * (t1 + 1) / 2 + t2) * scale_pairs + s1 * (s1 + 1) / 2 + s2
    }
}

fn filtered_scales(scales: &[f64], shape: PlaneShape) -> Vec<f64> {
    scales
        .iter()
        .copied()
        .filter(|size| *size <= (shape.nx / 2) as f64 && *size <= (shape.ny / 2) as f64)
        .collect()
}

fn taylor_prepared_bytes(
    scales: &[f64],
    shape: PlaneShape,
    terms: usize,
    fft_threads: usize,
) -> u64 {
    let sizes = filtered_scales(scales, shape);
    let scales_count = sizes.len() as u64;
    let terms_u64 = terms as u64;
    let patch = sizes
        .last()
        .map_or(0, |largest| beam_patch(*largest, shape)) as u64;
    let patches = terms_u64 * (terms_u64 + 1) / 2 * scales_count * (scales_count + 1) / 2;
    let hessian =
        patches * (patch * patch * size_of::<f64>() as u64 + size_of::<Vec<f64>>() as u64);
    let inverse = scales_count
        * (terms_u64 * terms_u64 * size_of::<f64>() as u64 + size_of::<Vec<f64>>() as u64);
    let bank = ScaleBank::resident_bytes(&sizes, shape) + owned_plan_bytes(shape, fft_threads);
    bank + hessian + inverse + size_of_val(scales) as u64
}

/// Working state of one multi-term step.
pub struct TaylorState {
    shape: PlaneShape,
    terms: usize,
    threshold: f64,
    /// Residual term `t` convolved with scale `s`, at `t · scales + s`.
    rhs: Vec<Vec<f64>>,
    /// The coefficients at every pixel, at `t · scales + s`.
    coefficients: Vec<Vec<f64>>,
    /// `Σ_t c_t R_t` per scale.
    work: Vec<Vec<f64>>,
    masks: Vec<Support>,
    /// Tiled extrema cache for `rhs[0]` under `masks[0]` (`principal_peak`).
    rhs0_extrema: TileExtrema,
    /// Tiled extrema cache for each `work[scale]` under `masks[scale]`.
    work_extrema: Vec<TileExtrema>,
    /// The region whose right-hand sides changed since `work` was last solved.
    window: Option<([usize; 2], [usize; 2])>,
}

impl TaylorState {
    /// `checkConvergence`'s principal residual: the point-scale residual's
    /// masked peak over the Hessian's first entry.
    fn principal_peak(&self, prepared: &TaylorPrepared) -> f64 {
        (self.rhs0_extrema.casacore_max_abs().1 / prepared.principal).abs()
    }

    /// Recompute coefficients, work, and `work_extrema` over `[low, high]`
    /// (inclusive) in one fused pass per scale.
    fn solve_window(
        &mut self,
        prepared: &TaylorPrepared,
        low: [usize; 2],
        high: [usize; 2],
        lanes: usize,
    ) {
        use rayon::prelude::*;

        let shape = self.shape;
        if shape.is_empty() || low[0] > high[0] || low[1] > high[1] {
            return;
        }
        let scales = prepared.scales();
        let terms = self.terms;
        let ny = shape.ny;
        let x_len = high[0] - low[0] + 1;
        let y_len = high[1] - low[1] + 1;
        let area = x_len.saturating_mul(y_len);
        let tx0 = low[0] / TILE_SIDE;
        let tx1 = high[0] / TILE_SIDE;
        let tx_count = tx1 - tx0 + 1;
        let active = active_lanes(lanes, tx_count);
        let x_start = tx0 * TILE_SIDE;
        let x_end = ((tx1 + 1) * TILE_SIDE).min(shape.nx);
        let start = x_start * ny;
        let end = x_end * ny;
        let mut inline_rhs: [&[f64]; 4] = [&[]; 4];
        let mut heap_rhs = Vec::new();
        for scale in 0..scales {
            let inverse = &prepared.inverse[scale];
            let support = &self.masks[scale];
            let empty_support = support.is_empty();
            let unmasked = support.count() == shape.len();
            let support_slice = support.as_slice();
            let rhs_terms: &[&[f64]] = if terms <= 4 {
                for (t, slot) in inline_rhs.iter_mut().enumerate().take(terms) {
                    *slot = &self.rhs[t * scales + scale];
                }
                &inline_rhs[..terms]
            } else {
                heap_rhs.clear();
                for t in 0..terms {
                    heap_rhs.push(self.rhs[t * scales + scale].as_slice());
                }
                &heap_rhs
            };
            let tiles_y = self.work_extrema[scale].tiles_y();
            if area >= 65_536 && active > 1 {
                let strip_tx = tx_count.div_ceil(active);
                let block_len = strip_tx * TILE_SIDE * ny;
                let mut coeff_iters: Vec<_> = self
                    .coefficients
                    .iter_mut()
                    .skip(scale)
                    .step_by(scales)
                    .take(terms)
                    .map(|vec| vec[start..end].chunks_mut(block_len))
                    .collect();
                let block_count = tx_count.div_ceil(strip_tx);
                let mut chunks = Vec::with_capacity(block_count);
                for (strip, (work_chunk, tile_chunk)) in self.work[scale][start..end]
                    .chunks_mut(block_len)
                    .zip(
                        self.work_extrema[scale]
                            .tile_strip_mut(tx0, tx1)
                            .chunks_mut(strip_tx * tiles_y),
                    )
                    .enumerate()
                {
                    let mut coeffs = Vec::with_capacity(terms);
                    for iter in &mut coeff_iters {
                        coeffs.push(iter.next().expect("matching block count"));
                    }
                    chunks.push((strip, work_chunk, tile_chunk, coeffs));
                }
                chunks
                    .into_par_iter()
                    .for_each(|(strip, work_chunk, tile_chunk, mut coeffs)| {
                        let s_tx0 = tx0 + strip * strip_tx;
                        let s_tx1 = (s_tx0 + strip_tx - 1).min(tx1);
                        let sx_start = s_tx0 * TILE_SIDE * ny;
                        let sx_end = ((s_tx1 + 1) * TILE_SIDE).min(shape.nx) * ny;
                        let sup = (!unmasked && !empty_support)
                            .then_some(&support_slice[sx_start..sx_end]);
                        solve_tile_strip(
                            shape,
                            terms,
                            inverse,
                            rhs_terms,
                            low,
                            high,
                            s_tx0,
                            s_tx1,
                            work_chunk,
                            &mut coeffs,
                            sup,
                            empty_support,
                            tile_chunk,
                            tiles_y,
                        );
                    });
            } else {
                let mut inline_coeffs: [&mut [f64]; 4] = [&mut [], &mut [], &mut [], &mut []];
                let mut heap_coeffs = Vec::new();
                let mut iter = self
                    .coefficients
                    .iter_mut()
                    .skip(scale)
                    .step_by(scales)
                    .take(terms);
                let coeff_slices: &mut [&mut [f64]] = if terms <= 4 {
                    for slot in &mut inline_coeffs[..terms] {
                        *slot = &mut iter.next().expect("matching term count")[start..end];
                    }
                    &mut inline_coeffs[..terms]
                } else {
                    for vec in iter {
                        heap_coeffs.push(&mut vec[start..end]);
                    }
                    &mut heap_coeffs
                };
                let sup = (!unmasked && !empty_support).then_some(&support_slice[start..end]);
                solve_tile_strip(
                    shape,
                    terms,
                    inverse,
                    rhs_terms,
                    low,
                    high,
                    tx0,
                    tx1,
                    &mut self.work[scale][start..end],
                    coeff_slices,
                    sup,
                    empty_support,
                    self.work_extrema[scale].tile_strip_mut(tx0, tx1),
                    tiles_y,
                );
            }
            if empty_support {
                self.work_extrema[scale].fill_empty_window(low, high);
            }
        }
    }
}

impl Solver for Taylor {
    type Prepared = TaylorPrepared;
    type State = TaylorState;

    fn prepare(&self, view: &MinorCycleView<'_>) -> Result<TaylorPrepared, Error> {
        let shape = view.shape;
        let terms = self.terms;
        let sizes = self.sizes(shape);
        if sizes.is_empty() {
            return Err(Error::NoScale);
        }
        let mut bank = ScaleBank::new(
            &sizes,
            self.small_scale_bias,
            shape,
            self.fft_threads,
            self.convolution_lanes,
        )?;
        let scales = bank.len();
        let patch = beam_patch(sizes[scales - 1], shape);
        if patch == 0 {
            return Err(Error::PlaneTooSmall);
        }
        let psf_peak = shape.pixel(view.summary.peak());
        let [px, py] = psf_peak;
        let psf_spectra = if active_lanes(self.convolution_lanes, view.psf.len()) > 1 {
            run_lanes(
                self.convolution_lanes,
                view.psf.len(),
                || PlaneFft::new(shape, 1),
                |lane_fft, idx| lane_fft.forward(&view.psf[idx]),
            )?
        } else {
            view.psf
                .iter()
                .map(|psf| bank.fft.forward(psf))
                .collect::<Result<Vec<_>, _>>()?
        };
        let patch_shape = PlaneShape::new(patch, patch);
        let job_count = terms * (terms + 1) / 2 * scales * (scales + 1) / 2;
        let mut jobs = Vec::with_capacity(job_count);
        for t1 in 0..terms {
            for t2 in 0..=t1 {
                for s1 in 0..scales {
                    for s2 in 0..=s1 {
                        jobs.push((t1 + t2, s1, s2));
                    }
                }
            }
        }
        let cut_patch = |real: &[f64], stride: usize, norm: f64| {
            let mut cut = vec![0.0; patch_shape.len()];
            for x in 0..patch {
                let sx = (px + shape.nx + x - patch / 2) % shape.nx;
                let real_row = &real[sx * stride..];
                let dst = &mut cut[x * patch..][..patch];
                for (y, out) in dst.iter_mut().enumerate() {
                    let sy = (py + shape.ny + y - patch / 2) % shape.ny;
                    *out = real_row[sy] * norm;
                }
            }
            cut
        };
        let hessian = if active_lanes(self.convolution_lanes, jobs.len()) > 1 {
            run_lanes(
                self.convolution_lanes,
                jobs.len(),
                || PlaneFft::new(shape, 1),
                |lane_fft, job| {
                    let (psf_idx, s1, s2) = jobs[job];
                    bank.convolve_real(lane_fft, &psf_spectra[psf_idx], &[s1, s2], cut_patch)
                },
            )?
        } else {
            let mut hessian = Vec::with_capacity(jobs.len());
            for (psf_idx, s1, s2) in jobs {
                let cut = bank.convolve_self_real(&psf_spectra[psf_idx], &[s1, s2], cut_patch)?;
                hessian.push(cut);
            }
            hessian
        };
        // The spectra served only the Hessian ([`Solver::working_bytes`]).
        drop(psf_spectra);
        let mut prepared = TaylorPrepared {
            shape,
            terms,
            scales: self.scales.clone(),
            small_scale_bias: self.small_scale_bias,
            fft_threads: self.fft_threads,
            psf_peak,
            bank,
            patch,
            hessian,
            inverse: Vec::with_capacity(scales),
            principal: 0.0,
        };
        let centre = patch_shape.index(patch / 2, patch / 2);
        for scale in 0..scales {
            let mut normal = vec![0.0; terms * terms];
            for t1 in 0..terms {
                for t2 in 0..terms {
                    normal[t1 * terms + t2] =
                        prepared.hessian[prepared.hessian_index(t1, t2, scale, scale)][centre];
                }
            }
            prepared
                .inverse
                .push(invert_taylor_hessian(&normal, terms)?);
            if scale == 0 {
                prepared.principal = normal[0];
            }
        }
        Ok(prepared)
    }

    fn prepared_matches(&self, prepared: &TaylorPrepared, view: &MinorCycleView<'_>) -> bool {
        prepared.shape == view.shape
            && prepared.terms == self.terms
            && prepared.scales == self.scales
            && prepared.small_scale_bias.to_bits() == self.small_scale_bias.to_bits()
            && prepared.fft_threads == self.fft_threads
            && prepared.psf_peak == view.shape.pixel(view.summary.peak())
    }

    fn prepared_bytes(&self, shape: PlaneShape, terms: usize) -> u64 {
        taylor_prepared_bytes(&self.scales, shape, terms, self.fft_threads)
    }

    fn initialize(
        &self,
        prepared: &mut TaylorPrepared,
        view: &MinorCycleView<'_>,
        residual: &[Vec<f64>],
        threshold: f64,
    ) -> Result<TaylorState, Error> {
        let shape = view.shape;
        let terms = self.terms;
        let scales = prepared.scales();
        let rhs_jobs = terms * scales;
        let rhs = if active_lanes(self.convolution_lanes, rhs_jobs) > 1 {
            let residual_spectra = if active_lanes(self.convolution_lanes, terms) > 1 {
                run_lanes(
                    self.convolution_lanes,
                    terms,
                    || PlaneFft::new(shape, 1),
                    |lane_fft, t| lane_fft.forward(&residual[t]),
                )?
            } else {
                residual
                    .iter()
                    .map(|term| prepared.bank.fft.forward(term))
                    .collect::<Result<Vec<_>, _>>()?
            };
            let rhs = run_lanes(
                self.convolution_lanes,
                rhs_jobs,
                || PlaneFft::new(shape, 1),
                |lane_fft, job| {
                    let term = job / scales;
                    let scale = job % scales;
                    prepared
                        .bank
                        .convolve_with(lane_fft, &residual_spectra[term], &[scale])
                },
            )?;
            drop(residual_spectra);
            rhs
        } else {
            residual
                .iter()
                .map(|term| {
                    let spectrum = prepared.bank.fft.forward(term)?;
                    (0..scales)
                        .map(|scale| prepared.bank.convolve(&spectrum, &[scale]))
                        .collect::<Result<Vec<_>, Error>>()
                })
                .collect::<Result<Vec<_>, _>>()?
                .into_iter()
                .flatten()
                .collect::<Vec<_>>()
        };
        let masks = prepared.bank.masks(
            view.support,
            SCALE_MASK_THRESHOLD,
            true,
            self.convolution_lanes,
        )?;
        let rhs0_extrema = TileExtrema::new(&rhs[0], &masks[0], self.convolution_lanes);
        let work_extrema = masks
            .iter()
            .map(|mask| TileExtrema::unpopulated(shape, mask))
            .collect();
        let window = (!shape.is_empty()).then_some(([0, 0], [shape.nx - 1, shape.ny - 1]));
        Ok(TaylorState {
            shape,
            terms,
            threshold,
            rhs,
            coefficients: vec![vec![0.0; shape.len()]; terms * scales],
            work: vec![vec![0.0; shape.len()]; scales],
            masks,
            rhs0_extrema,
            work_extrema,
            window,
        })
    }

    fn next(
        &self,
        prepared: &mut TaylorPrepared,
        state: &mut TaylorState,
        _: &MinorCycleView<'_>,
        _: &mut [Vec<f64>],
    ) -> Result<Next, Error> {
        let peak = state.principal_peak(prepared);
        if !peak.is_finite() {
            return Err(Error::NonFinite);
        }
        if peak < state.threshold {
            return Ok(Next::Stop);
        }
        if let Some((low, high)) = state.window.take() {
            state.solve_window(prepared, low, high, self.convolution_lanes);
        }
        let mut best = (-1.0e10_f64, 0_usize, 0_usize);
        for scale in 0..prepared.scales() {
            let (index, value) = state.work_extrema[scale].casacore_max_abs();
            if value * prepared.bank.bias[scale] > best.0 {
                best = (value * prepared.bank.bias[scale], scale, index);
            }
        }
        let (_, scale, index) = best;
        let strength = state.coefficients[scale][index];
        if !strength.is_finite() {
            return Err(Error::NonFinite);
        }
        Ok(Next::Clean(Candidate::Pixel {
            index,
            scale,
            strength,
        }))
    }

    fn component_fluxes(
        &self,
        state: &TaylorState,
        candidate: Candidate,
        gain: f64,
        fluxes: &mut Vec<f64>,
    ) {
        let Candidate::Pixel { index, scale, .. } = candidate;
        let scales = state.work.len();
        fluxes.extend(
            (0..state.terms).map(|term| gain * state.coefficients[term * scales + scale][index]),
        );
    }

    fn accept(
        &self,
        prepared: &mut TaylorPrepared,
        state: &mut TaylorState,
        _: &MinorCycleView<'_>,
        _: &mut [Vec<f64>],
        candidate: Candidate,
        gain: f64,
        delta: &mut Delta,
    ) -> Result<(), Error> {
        let Candidate::Pixel { index, scale, .. } = candidate;
        let shape = state.shape;
        let scales = prepared.scales();
        let half = prepared.patch / 2;
        let [x, y] = shape.pixel(index);
        let coefficients =
            collect_coefficients(&state.coefficients, state.terms, scales, scale, index);
        let in_patch = |at: usize, d: isize, extent: usize| {
            d >= -(half as isize)
                && d < half as isize
                && (0..extent as isize).contains(&(at as isize + d))
        };
        for (term, coefficient) in coefficients.as_slice().iter().enumerate() {
            for &(dx, dy, value) in &prepared.bank.functions[scale].samples {
                if in_patch(x, dx, shape.nx) && in_patch(y, dy, shape.ny) {
                    let target =
                        shape.index((x as isize + dx) as usize, (y as isize + dy) as usize);
                    delta.add(term, target, gain * coefficient * value);
                }
            }
        }
        let patch_shape = PlaneShape::new(prepared.patch, prepared.patch);
        let mut updated = None;
        let mut heap_sources = Vec::new();
        for t1 in 0..state.terms {
            for other in 0..scales {
                let mut inline_sources: [(&[f64], f64); 4] = [(&[], 0.0); 4];
                let sources: &[(&[f64], f64)] = if state.terms <= 4 {
                    for (t2, &coefficient) in coefficients.as_slice().iter().enumerate() {
                        let source = prepared.hessian_index(t1, t2, other, scale);
                        inline_sources[t2] = (&prepared.hessian[source], gain * coefficient);
                    }
                    &inline_sources[..state.terms]
                } else {
                    heap_sources.clear();
                    for (t2, &coefficient) in coefficients.as_slice().iter().enumerate() {
                        let source = prepared.hessian_index(t1, t2, other, scale);
                        heap_sources
                            .push((prepared.hessian[source].as_slice(), gain * coefficient));
                    }
                    &heap_sources
                };
                let extrema = if t1 == 0 && other == 0 {
                    Some((&mut state.rhs0_extrema, &state.masks[0]))
                } else {
                    None
                };
                updated = subtract_multi_window_extrema(
                    &mut state.rhs[t1 * scales + other],
                    shape,
                    sources,
                    patch_shape,
                    [half, half],
                    [x, y],
                    [half, half],
                    extrema,
                    self.convolution_lanes,
                )?;
            }
        }
        if let Some(bounds) = updated {
            state.window = Some(bounds);
        }
        Ok(())
    }

    fn finalize(
        &self,
        prepared: &mut TaylorPrepared,
        state: TaylorState,
        _: &MinorCycleView<'_>,
        residual: &mut [Vec<f64>],
        _: &Delta,
    ) -> Result<StepEnd, Error> {
        let peak = state.principal_peak(prepared);
        let scales = prepared.scales();
        // The point-scale right-hand sides are the residuals the cleaner
        // leaves (`mtclean` copies them back).
        for (term, plane) in residual.iter_mut().enumerate() {
            plane.clone_from(&state.rhs[term * scales]);
        }
        Ok(StepEnd { peak, refreshes: 0 })
    }

    /// The largest of building [`TaylorPrepared`] and running a step beside
    /// it (#738).
    fn working_bytes(&self, shape: PlaneShape, terms: usize) -> u64 {
        let sizes = self.sizes(shape);
        let (scales, terms_u64) = (sizes.len() as u64, terms as u64);
        let patch = sizes
            .last()
            .map_or(0, |largest| beam_patch(*largest, shape)) as u64;
        let patches = terms_u64 * (terms_u64 + 1) / 2 * scales * (scales + 1) / 2;
        let hessian =
            patches * (patch * patch * size_of::<f64>() as u64 + size_of::<Vec<f64>>() as u64);
        let spectrum = spectrum_bytes(shape);
        let bank =
            ScaleBank::resident_bytes(&sizes, shape) + owned_plan_bytes(shape, self.fft_threads);
        let lanes = self.convolution_lanes.max(1);
        let active_hessian = (lanes as u64).min(patches).max(1);
        let lane_extra = if lanes > 1 && patches > 1 {
            active_hessian * LANE_OVERHEAD_BYTES
        } else {
            0
        };
        let psf_count = (2 * terms_u64).saturating_sub(1);
        [
            ScaleBank::bytes(&sizes, shape, self.fft_threads, lanes),
            bank + psf_count * spectrum + planning_bytes(shape) + lane_extra,
            bank + psf_count * spectrum + hessian + active_hessian * spectrum + lane_extra,
            self.prepared_bytes(shape, terms) + self.working_bytes_prepared(shape, terms),
        ]
        .into_iter()
        .max()
        .unwrap_or(0)
    }

    /// Peak per-step working state beyond an already-built `TaylorPrepared`:
    /// - building `T·S` right-hand sides beside the residual spectra and active
    ///   lane product spectra;
    /// - building `S` masks beside the right-hand sides;
    /// - the step: masks plus `2·T·S + S` right-hand-side, coefficient and
    ///   work planes, plus `1 + S` tiled extrema caches.
    fn working_bytes_prepared(&self, shape: PlaneShape, terms: usize) -> u64 {
        let sizes = self.sizes(shape);
        let (scales, terms_u64) = (sizes.len() as u64, terms as u64);
        let (plane, spectrum) = (plane_bytes(shape), spectrum_bytes(shape));
        let masks = scales * shape.len() as u64;
        let extrema = (1 + scales) * tile_extrema_bytes(shape);
        let vec_headers = 2 * terms_u64 * scales * size_of::<Vec<f64>>() as u64
            + scales
                * (size_of::<Vec<f64>>() + size_of::<Support>() + size_of::<TileExtrema>()) as u64;
        let lanes = self.convolution_lanes.max(1);
        let rhs_jobs = terms_u64 * scales;
        let active_rhs = (lanes as u64).min(rhs_jobs).max(1);
        let rhs_spectra = if lanes > 1 && rhs_jobs > 1 {
            terms_u64 + active_rhs
        } else {
            2
        };
        let lane_extra = if lanes > 1 {
            (lanes as u64) * LANE_OVERHEAD_BYTES
        } else {
            0
        };
        [
            terms_u64 * scales * plane + rhs_spectra * spectrum + lane_extra,
            terms_u64 * scales * plane + ScaleBank::masks_bytes(shape, sizes.len(), lanes) + masks,
            masks + (2 * terms_u64 * scales + scales) * plane + extrema + lane_extra,
        ]
        .into_iter()
        .max()
        .unwrap_or(0)
            + vec_headers
    }

    /// The largest scale's support.
    fn component_cells(&self, shape: PlaneShape) -> usize {
        ScaleBank::support_cells(&self.sizes(shape), shape)
    }

    /// Twice the largest active scale radius, wrapping across edges when scale 0
    /// has nonzero extent and skips border pruning.
    fn dilation_radius(&self, shape: PlaneShape) -> (usize, bool) {
        let sizes = self.sizes(shape);
        let max_scale = sizes
            .iter()
            .copied()
            .filter(|scale| scale.is_finite())
            .fold(0.0_f64, f64::max)
            .max(0.0);
        let wrap = sizes.first().is_some_and(|&scale| scale > 0.0);
        (2 * (max_scale.ceil() as usize), wrap)
    }
}

enum Coeffs {
    Inline { data: [f64; 4], len: usize },
    Heap(Vec<f64>),
}

impl Coeffs {
    fn as_slice(&self) -> &[f64] {
        match self {
            Self::Inline { data, len } => &data[..*len],
            Self::Heap(vec) => vec.as_slice(),
        }
    }
}

fn collect_coefficients(
    coefficients: &[Vec<f64>],
    terms: usize,
    scales: usize,
    scale: usize,
    index: usize,
) -> Coeffs {
    if terms <= 4 {
        let mut data = [0.0; 4];
        for (term, slot) in data[..terms].iter_mut().enumerate() {
            *slot = coefficients[term * scales + scale][index];
        }
        Coeffs::Inline { data, len: terms }
    } else {
        Coeffs::Heap(
            (0..terms)
                .map(|term| coefficients[term * scales + scale][index])
                .collect(),
        )
    }
}

#[inline]
fn solve_pixel(
    terms: usize,
    inverse: &[f64],
    rhs_terms: &[&[f64]],
    rhs_idx: usize,
    local_idx: usize,
    coeff_chunks: &mut [&mut [f64]],
) -> f64 {
    let mut work = 0.0;
    for t1 in 0..terms {
        let coefficient = if terms == 1 {
            // The scalar solve preserves the point-scale Högbom law.
            inverse[0] * rhs_terms[0][rhs_idx]
        } else {
            // MultiTermMatrixCleaner forms each coefficient with Float
            // products and sums after inverting the Hessian in Double.
            f64::from(
                (0..terms)
                    .map(|t2| inverse[t1 * terms + t2] as f32 * rhs_terms[t2][rhs_idx] as f32)
                    .sum::<f32>(),
            )
        };
        coeff_chunks[t1][local_idx] = coefficient;
        work += coefficient * rhs_terms[t1][rhs_idx];
    }
    work
}

#[allow(clippy::too_many_arguments)]
fn solve_tile_strip(
    shape: PlaneShape,
    terms: usize,
    inverse: &[f64],
    rhs_terms: &[&[f64]],
    low: [usize; 2],
    high: [usize; 2],
    strip_tx0: usize,
    strip_tx1: usize,
    work_chunk: &mut [f64],
    coeff_chunks: &mut [&mut [f64]],
    support_chunk: Option<&[bool]>,
    empty_support: bool,
    tile_chunk: &mut [TileSummary],
    tiles_y: usize,
) {
    let ny = shape.ny;
    let strip_x0 = strip_tx0 * TILE_SIDE;
    let ty0 = low[1] / TILE_SIDE;
    let ty1 = high[1] / TILE_SIDE;
    if empty_support {
        for x in low[0].max(strip_x0)..((strip_tx1 + 1) * TILE_SIDE).min(high[0] + 1) {
            let rhs_base = x * ny;
            let local_base = (x - strip_x0) * ny;
            for y in low[1]..=high[1] {
                work_chunk[local_base + y] = solve_pixel(
                    terms,
                    inverse,
                    rhs_terms,
                    rhs_base + y,
                    local_base + y,
                    coeff_chunks,
                );
            }
        }
        return;
    }
    let mut accs = [TileAccumulator::EMPTY; BAND_TILES];
    for tx in strip_tx0..=strip_tx1 {
        let tx_x0 = tx * TILE_SIDE;
        let tx_x1 = (tx_x0 + TILE_SIDE).min(shape.nx);
        let x_lo = low[0].max(tx_x0);
        let x_hi = (high[0] + 1).min(tx_x1);
        let row_tiles = &mut tile_chunk[(tx - strip_tx0) * tiles_y..(tx - strip_tx0 + 1) * tiles_y];
        let mut band_ty0 = ty0;
        while band_ty0 <= ty1 {
            let band_len = (ty1 - band_ty0 + 1).min(BAND_TILES);
            let band = &mut accs[..band_len];
            band.fill(TileAccumulator::EMPTY);
            match support_chunk {
                None => {
                    scan_band_cols_unmasked(
                        band,
                        work_chunk,
                        ny,
                        strip_x0,
                        (tx_x0 - strip_x0)..(x_lo - strip_x0),
                        band_ty0,
                    );
                    for x in x_lo..x_hi {
                        let lx = x - strip_x0;
                        let rhs_base = x * ny;
                        let local_base = lx * ny;
                        let col = &mut work_chunk[local_base..];
                        for (k, acc) in band.iter_mut().enumerate() {
                            let tile_y0 = (band_ty0 + k) * TILE_SIDE;
                            let tile_y1 = (tile_y0 + TILE_SIDE).min(ny);
                            let sub_y0 = low[1].max(tile_y0);
                            let sub_y1 = (high[1] + 1).min(tile_y1);
                            let mut col_max = f64::NEG_INFINITY;
                            let mut col_min = f64::INFINITY;
                            if sub_y0 > tile_y0 {
                                scan_col_minmax_unmasked(
                                    &col[tile_y0..sub_y0],
                                    &mut col_max,
                                    &mut col_min,
                                );
                            }
                            for (y, dst) in col.iter_mut().enumerate().take(sub_y1).skip(sub_y0) {
                                let value = solve_pixel(
                                    terms,
                                    inverse,
                                    rhs_terms,
                                    rhs_base + y,
                                    local_base + y,
                                    coeff_chunks,
                                );
                                *dst = value;
                                if value > col_max {
                                    col_max = value;
                                }
                                if value < col_min {
                                    col_min = value;
                                }
                            }
                            if sub_y1 < tile_y1 {
                                scan_col_minmax_unmasked(
                                    &col[sub_y1..tile_y1],
                                    &mut col_max,
                                    &mut col_min,
                                );
                            }
                            acc.merge_col_unmasked(
                                x,
                                tile_y0,
                                &col[tile_y0..tile_y1],
                                col_max,
                                col_min,
                            );
                        }
                    }
                    scan_band_cols_unmasked(
                        band,
                        work_chunk,
                        ny,
                        strip_x0,
                        (x_hi - strip_x0)..(tx_x1 - strip_x0),
                        band_ty0,
                    );
                }
                Some(sup_chunk) => {
                    scan_band_cols_masked(
                        band,
                        work_chunk,
                        sup_chunk,
                        ny,
                        strip_x0,
                        (tx_x0 - strip_x0)..(x_lo - strip_x0),
                        band_ty0,
                    );
                    for x in x_lo..x_hi {
                        let lx = x - strip_x0;
                        let rhs_base = x * ny;
                        let local_base = lx * ny;
                        let col = &mut work_chunk[local_base..];
                        let col_sup = &sup_chunk[local_base..];
                        for (k, acc) in band.iter_mut().enumerate() {
                            let tile_y0 = (band_ty0 + k) * TILE_SIDE;
                            let tile_y1 = (tile_y0 + TILE_SIDE).min(ny);
                            let sub_y0 = low[1].max(tile_y0);
                            let sub_y1 = (high[1] + 1).min(tile_y1);
                            let mut col_max = f64::NEG_INFINITY;
                            let mut col_min = f64::INFINITY;
                            if sub_y0 > tile_y0 {
                                scan_col_minmax_masked(
                                    &col[tile_y0..sub_y0],
                                    &col_sup[tile_y0..sub_y0],
                                    &mut col_max,
                                    &mut col_min,
                                );
                            }
                            for y in sub_y0..sub_y1 {
                                let value = solve_pixel(
                                    terms,
                                    inverse,
                                    rhs_terms,
                                    rhs_base + y,
                                    local_base + y,
                                    coeff_chunks,
                                );
                                col[y] = value;
                                let supported = col_sup[y];
                                let max_cand = if supported { value } else { f64::NEG_INFINITY };
                                let min_cand = if supported { value } else { f64::INFINITY };
                                if max_cand > col_max {
                                    col_max = max_cand;
                                }
                                if min_cand < col_min {
                                    col_min = min_cand;
                                }
                            }
                            if sub_y1 < tile_y1 {
                                scan_col_minmax_masked(
                                    &col[sub_y1..tile_y1],
                                    &col_sup[sub_y1..tile_y1],
                                    &mut col_max,
                                    &mut col_min,
                                );
                            }
                            acc.merge_col_masked(
                                x,
                                tile_y0,
                                &col[tile_y0..tile_y1],
                                &col_sup[tile_y0..tile_y1],
                                col_max,
                                col_min,
                            );
                        }
                    }
                    scan_band_cols_masked(
                        band,
                        work_chunk,
                        sup_chunk,
                        ny,
                        strip_x0,
                        (x_hi - strip_x0)..(tx_x1 - strip_x0),
                        band_ty0,
                    );
                }
            }
            flush_band(band, row_tiles, shape, band_ty0);
            band_ty0 += band_len;
        }
    }
}

/// Invert the row-major Taylor Hessian at a PSF peak. The minor cycle
/// and restoration both use CASA's `computeHessianPeak` admission
/// checks before applying the positive-definite inverse.
///
/// # Errors
///
/// Returns [`Error::SingularHessian`] for malformed dimensions, zero
/// diagonal entries, nearly dependent rows or a failed Cholesky solve.
pub fn invert_taylor_hessian(normal: &[f64], terms: usize) -> Result<Vec<f64>, Error> {
    if terms == 0 || terms.checked_mul(terms) != Some(normal.len()) {
        return Err(Error::SingularHessian);
    }
    if (0..terms).any(|term| normal[term * terms + term] == 0.0) {
        return Err(Error::SingularHessian);
    }
    for row in 0..terms.saturating_sub(1) {
        let ratios = (0..terms)
            .map(|column| normal[row * terms + column] / normal[(row + 1) * terms + column])
            .collect::<Vec<_>>();
        let spread = ratios
            .windows(2)
            .map(|pair| (pair[0] - pair[1]).abs())
            .sum::<f64>()
            / (terms - 1) as f64;
        if spread < DEPENDENT_ROWS {
            return Err(Error::SingularHessian);
        }
    }
    invert_symmetric_positive_definite(normal, terms).ok_or(Error::SingularHessian)
}

/// Recompute full-plane multi-term residuals after a minor cycle:
/// `dirty[t] - sum_q convolve(psf[t + q], delta[q])`, matching CASA's
/// `MultiTermMatrixCleaner::mtclean` end-of-cycle full-plane update with each
/// PSF centered around `psf_peak`.
///
/// `residuals` holds `terms` dirty planes, `psfs` holds `2 * terms - 1` Taylor
/// PSF moments, and `deltas` holds `terms` accumulated model delta planes, all
/// in x-major `[x * ny + y]` order.
///
/// # Errors
///
/// Returns [`Error::NoScale`] for invalid plane/slice counts,
/// [`Error::NonFinite`] if an input is non-finite, or [`Error::Fft`] if an
/// FFT transform fails.
pub fn refresh_taylor_residuals(
    shape: PlaneShape,
    terms: usize,
    psf_peak: [usize; 2],
    residuals: &[&[f64]],
    psfs: &[&[f64]],
    deltas: &[&[f64]],
    fft_threads: usize,
) -> Result<Vec<Vec<f64>>, Error> {
    let cells = shape.len();
    let moments = 2 * terms - 1;
    if cells == 0
        || terms == 0
        || residuals.len() != terms
        || deltas.len() != terms
        || psfs.len() != moments
        || psf_peak[0] >= shape.nx
        || psf_peak[1] >= shape.ny
        || residuals.iter().any(|plane| plane.len() != cells)
        || psfs.iter().any(|plane| plane.len() != cells)
        || deltas.iter().any(|plane| plane.len() != cells)
    {
        return Err(Error::NoScale);
    }
    if residuals.iter().any(|p| p.iter().any(|v| !v.is_finite()))
        || psfs.iter().any(|p| p.iter().any(|v| !v.is_finite()))
        || deltas.iter().any(|p| p.iter().any(|v| !v.is_finite()))
    {
        return Err(Error::NonFinite);
    }

    let mut out = residuals
        .iter()
        .map(|plane| (*plane).to_vec())
        .collect::<Vec<_>>();
    let nonzero = deltas
        .iter()
        .map(|plane| plane.iter().any(|&v| v != 0.0))
        .collect::<Vec<_>>();
    if !nonzero.iter().any(|&b| b) {
        return Ok(out);
    }

    let mut fft = PlaneFft::new(shape, fft_threads.max(1))?;
    let mut delta_spectra = Vec::with_capacity(terms);
    for (q, delta) in deltas.iter().enumerate() {
        delta_spectra.push(if nonzero[q] {
            Some(fft.forward(delta)?)
        } else {
            None
        });
    }

    // Center each PSF moment at [0, 0] before transforming so circular
    // convolution shifts components centered at delta pixels by psf_peak.
    let [px, py] = psf_peak;
    let mut centered = vec![0.0_f64; cells];
    for (moment, psf) in psfs.iter().enumerate() {
        let needed = (0..terms).any(|t| {
            moment >= t && {
                let q = moment - t;
                q < terms && delta_spectra[q].is_some()
            }
        });
        if !needed {
            continue;
        }
        for dx in 0..shape.nx {
            let sx = (px + dx) % shape.nx;
            let src_row = &psf[sx * shape.ny..][..shape.ny];
            let dst_row = &mut centered[dx * shape.ny..][..shape.ny];
            for (dy, dst) in dst_row.iter_mut().enumerate() {
                let sy = (py + dy) % shape.ny;
                *dst = src_row[sy];
            }
        }
        let psf_spec = fft.forward(&centered)?;
        for (t, out_plane) in out.iter_mut().enumerate() {
            if moment < t {
                continue;
            }
            let q = moment - t;
            let Some(delta_spec) = delta_spectra.get(q).and_then(Option::as_ref) else {
                continue;
            };
            let product = psf_spec
                .iter()
                .zip(delta_spec.iter())
                .map(|(a, b)| a * b)
                .collect::<Vec<_>>();
            fft.inverse_real(product, |real, stride, norm| {
                for x in 0..shape.nx {
                    let out_row = &mut out_plane[x * shape.ny..][..shape.ny];
                    let real_row = &real[x * stride..][..shape.ny];
                    for (dst, &sample) in out_row.iter_mut().zip(real_row) {
                        *dst -= sample * norm;
                    }
                }
            })?;
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::refresh_taylor_residuals;
    use crate::plane::PlaneShape;

    #[test]
    fn refresh_taylor_residuals_matches_direct_full_plane_convolution() {
        let shape = PlaneShape::new(16, 14);
        let terms = 2;
        let psf_peak = [7, 6];
        let mut residuals = (0..terms)
            .map(|t| {
                (0..shape.len())
                    .map(|i| 0.05 * (t as f64 + 1.0) * ((i % 11) as f64 - 5.0))
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        let psfs = (0..(2 * terms - 1))
            .map(|m| {
                let mut plane = vec![0.0; shape.len()];
                for x in 0..shape.nx {
                    for y in 0..shape.ny {
                        let dx = (x as isize - psf_peak[0] as isize) as f64;
                        let dy = (y as isize - psf_peak[1] as isize) as f64;
                        let r2 = dx * dx + dy * dy;
                        plane[shape.index(x, y)] =
                            (1.0 + 0.15 * m as f64) * (-r2 / 6.0).exp() * (0.8_f64).powi(m as i32);
                    }
                }
                plane
            })
            .collect::<Vec<_>>();
        let mut deltas = vec![vec![0.0; shape.len()]; terms];
        deltas[0][shape.index(3, 11)] = 0.75;
        deltas[0][shape.index(14, 2)] = -0.3;
        deltas[1][shape.index(3, 11)] = -0.25;

        let res_refs = residuals.iter().map(Vec::as_slice).collect::<Vec<_>>();
        let psf_refs = psfs.iter().map(Vec::as_slice).collect::<Vec<_>>();
        let del_refs = deltas.iter().map(Vec::as_slice).collect::<Vec<_>>();
        let refreshed =
            refresh_taylor_residuals(shape, terms, psf_peak, &res_refs, &psf_refs, &del_refs, 1)
                .expect("refresh should succeed");

        for t in 0..terms {
            for q in 0..terms {
                for x0 in 0..shape.nx {
                    for y0 in 0..shape.ny {
                        let d = deltas[q][shape.index(x0, y0)];
                        if d == 0.0 {
                            continue;
                        }
                        for x in 0..shape.nx {
                            for y in 0..shape.ny {
                                let px = (psf_peak[0] + x + shape.nx - x0) % shape.nx;
                                let py = (psf_peak[1] + y + shape.ny - y0) % shape.ny;
                                residuals[t][shape.index(x, y)] -=
                                    d * psfs[t + q][shape.index(px, py)];
                            }
                        }
                    }
                }
            }
            for (got, expected) in refreshed[t].iter().zip(&residuals[t]) {
                assert!(
                    (got - expected).abs() < 1e-12,
                    "got {got}, expected {expected}"
                );
            }
        }
    }

    #[test]
    fn fused_solve_window_matches_f32_reference_and_extrema_bit_for_bit() {
        use super::{Taylor, TaylorState};
        use crate::PsfSummary;
        use crate::plane::{Support, TileExtrema};
        use crate::solver::{MinorCycleView, Solver};

        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(4)
            .build()
            .unwrap();
        let shape = PlaneShape::new(258, 259);
        let center = shape.index(129, 129);
        let full = Support::full(shape);
        let partial = Support::new(
            shape,
            (0..shape.len())
                .map(|i| {
                    let [x, y] = shape.pixel(i);
                    (x * 3 + y) % 11 != 0
                })
                .collect(),
        );
        let empty = Support::new(shape, vec![false; shape.len()]);
        // Verify 1, 2, and 5 terms across full/partial/empty masks and border windows.
        for terms in [1_usize, 2, 5] {
            let psfs: Vec<Vec<f64>> = (0..(2 * terms - 1))
                .map(|m| {
                    let mut p = vec![0.0; shape.len()];
                    for x in 0..shape.nx {
                        for y in 0..shape.ny {
                            let dx = x as f64 - 129.0;
                            let dy = y as f64 - 129.0;
                            let scale = 1.0 + 0.1 * m as f64;
                            p[shape.index(x, y)] = (-(dx * dx + dy * dy) / (4.0 * scale)).exp()
                                * (0.5_f64).powi(m as i32);
                        }
                    }
                    p[center] = 1.0 / (m as f64 + 1.0);
                    p
                })
                .collect();
            let summary = PsfSummary::new(&psfs[0], shape).unwrap();
            let residuals: Vec<Vec<f64>> = (0..terms)
                .map(|t| {
                    (0..shape.len())
                        .map(|i| {
                            ((((i as f64 * (0.13 + 0.07 * t as f64)).sin()) * 8.0).round()) * 0.25
                        })
                        .collect()
                })
                .collect();
            for (mask_name, support) in [("full", &full), ("partial", &partial), ("empty", &empty)]
            {
                let view = MinorCycleView {
                    shape,
                    residual: &residuals,
                    psf: &psfs,
                    summary: &summary,
                    support,
                };
                let solver = Taylor::new(terms, vec![0.0], 0.6).with_convolution_lanes(4);
                let mut prepared = solver.prepare(&view).unwrap();
                let mut state: TaylorState = solver
                    .initialize(&mut prepared, &view, &residuals, 0.0)
                    .unwrap();
                let scales = prepared.scales();
                let mut ref_coeffs = state.coefficients.clone();
                let mut ref_work = state.work.clone();
                let mut ref_extrema: Vec<TileExtrema> = state
                    .masks
                    .iter()
                    .map(|m| TileExtrema::unpopulated(shape, m))
                    .collect();
                for &(low, high) in &[
                    ([0, 0], [shape.nx - 1, shape.ny - 1]),
                    ([62, 62], [195, 195]),
                    ([0, 200], [50, 258]),
                ] {
                    pool.install(|| state.solve_window(&prepared, low, high, 4));
                    for scale in 0..scales {
                        let inv = &prepared.inverse[scale];
                        for x in low[0]..=high[0] {
                            for y in low[1]..=high[1] {
                                let idx = shape.index(x, y);
                                let mut work = 0.0;
                                for t1 in 0..terms {
                                    let coeff = if terms == 1 {
                                        inv[0] * state.rhs[scale][idx]
                                    } else {
                                        f64::from(
                                            (0..terms)
                                                .map(|t2| {
                                                    inv[t1 * terms + t2] as f32
                                                        * state.rhs[t2 * scales + scale][idx] as f32
                                                })
                                                .sum::<f32>(),
                                        )
                                    };
                                    ref_coeffs[t1 * scales + scale][idx] = coeff;
                                    work += coeff * state.rhs[t1 * scales + scale][idx];
                                }
                                ref_work[scale][idx] = work;
                            }
                        }
                        ref_extrema[scale].update_window(
                            &ref_work[scale],
                            &state.masks[scale],
                            low,
                            high,
                            1,
                        );
                        assert!(
                            state.work[scale]
                                .iter()
                                .zip(&ref_work[scale])
                                .all(|(a, b)| a.to_bits() == b.to_bits()),
                            "work mismatch terms={terms} mask={mask_name}"
                        );
                        assert_eq!(
                            state.work_extrema[scale].casacore_max_abs(),
                            ref_extrema[scale].casacore_max_abs(),
                            "extrema mismatch terms={terms} mask={mask_name}"
                        );
                        assert_eq!(
                            state.work_extrema[scale].first_peak(),
                            ref_extrema[scale].first_peak(),
                            "first_peak mismatch terms={terms} mask={mask_name}"
                        );
                    }
                    for (t, expected) in ref_coeffs.iter().enumerate().take(terms * scales) {
                        assert!(
                            state.coefficients[t]
                                .iter()
                                .zip(expected)
                                .all(|(a, b)| a.to_bits() == b.to_bits()),
                            "coeff mismatch terms={terms} mask={mask_name}"
                        );
                    }
                }
            }
        }
    }
}
