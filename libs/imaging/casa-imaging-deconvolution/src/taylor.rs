// SPDX-License-Identifier: LGPL-3.0-or-later
//! Multi-term multi-frequency CLEAN, as CASA's `SDAlgorithmMSMFS` runs
//! `MultiTermMatrixCleaner::mtclean`
//! (`synthesis/MeasurementEquations/MultiTermMatrixCleaner.cc`).

use casa_numerics::invert_symmetric_positive_definite;

use crate::Error;
use crate::patch::subtract_window;
use crate::plane::{PlaneShape, Support, beam_patch, casacore_max_abs};
use crate::scales::{ScaleBank, convolve_bytes, owned_plan_bytes, plane_bytes, spectrum_bytes};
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
        }
    }

    /// The solver with its scale transforms on `threads` FFTW threads: a
    /// plane cleaned alone may take its team's threads (#449).
    #[must_use]
    pub const fn with_fft_threads(mut self, threads: usize) -> Self {
        self.fft_threads = threads;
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
    let bank = ScaleBank::resident_bytes(&sizes, shape) + owned_plan_bytes(fft_threads);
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
    /// The region whose right-hand sides changed in the last update.
    window: Option<([usize; 2], [usize; 2])>,
}

impl TaylorState {
    /// `checkConvergence`'s principal residual: the point-scale residual's
    /// masked peak over the Hessian's first entry.
    fn principal_peak(&self, prepared: &TaylorPrepared) -> f64 {
        (casacore_max_abs(&self.rhs[0], &self.masks[0]).1 / prepared.principal).abs()
    }

    /// Recompute coefficients and work over `[low, high]` (inclusive).
    fn solve_window(&mut self, prepared: &TaylorPrepared, low: [usize; 2], high: [usize; 2]) {
        let scales = prepared.scales();
        let shape = self.shape;
        for scale in 0..scales {
            let inverse = &prepared.inverse[scale];
            for x in low[0]..=high[0] {
                for y in low[1]..=high[1] {
                    let index = shape.index(x, y);
                    let mut work = 0.0;
                    for t1 in 0..self.terms {
                        let coefficient = if self.terms == 1 {
                            // The scalar solve preserves the point-scale Högbom law.
                            inverse[0] * self.rhs[scale][index]
                        } else {
                            // MultiTermMatrixCleaner forms each coefficient with Float
                            // products and sums after inverting the Hessian in Double.
                            f64::from(
                                (0..self.terms)
                                    .map(|t2| {
                                        inverse[t1 * self.terms + t2] as f32
                                            * self.rhs[t2 * scales + scale][index] as f32
                                    })
                                    .sum::<f32>(),
                            )
                        };
                        self.coefficients[t1 * scales + scale][index] = coefficient;
                        work += coefficient * self.rhs[t1 * scales + scale][index];
                    }
                    self.work[scale][index] = work;
                }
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
        let mut bank = ScaleBank::new(&sizes, self.small_scale_bias, shape, self.fft_threads)?;
        let scales = bank.len();
        let patch = beam_patch(sizes[scales - 1], shape);
        if patch == 0 {
            return Err(Error::PlaneTooSmall);
        }
        let psf_peak = shape.pixel(view.summary.peak());
        let [px, py] = psf_peak;
        let psf_spectra = view
            .psf
            .iter()
            .map(|psf| bank.fft.forward(psf))
            .collect::<Result<Vec<_>, _>>()?;
        let patch_shape = PlaneShape::new(patch, patch);
        let mut hessian = Vec::new();
        for t1 in 0..terms {
            for t2 in 0..=t1 {
                for s1 in 0..scales {
                    for s2 in 0..=s1 {
                        let full = bank.convolve(&psf_spectra[t1 + t2], &[s1, s2])?;
                        let mut cut = vec![0.0; patch_shape.len()];
                        for x in 0..patch {
                            for y in 0..patch {
                                let sx = (px + shape.nx + x - patch / 2) % shape.nx;
                                let sy = (py + shape.ny + y - patch / 2) % shape.ny;
                                cut[patch_shape.index(x, y)] = full[shape.index(sx, sy)];
                            }
                        }
                        hessian.push(cut);
                    }
                }
            }
        }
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
        let rhs = residual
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
            .collect::<Vec<_>>();
        let masks = prepared
            .bank
            .masks(view.support, SCALE_MASK_THRESHOLD, true)?;
        Ok(TaylorState {
            shape,
            terms,
            threshold,
            rhs,
            coefficients: vec![vec![0.0; shape.len()]; terms * scales],
            work: vec![vec![0.0; shape.len()]; scales],
            masks,
            window: None,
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
        let shape = state.shape;
        let (low, high) = state
            .window
            .unwrap_or(([0, 0], [shape.nx - 1, shape.ny - 1]));
        state.solve_window(prepared, low, high);
        let mut best = (-1.0e10_f64, 0_usize, 0_usize);
        for scale in 0..prepared.scales() {
            let (index, value) = casacore_max_abs(&state.work[scale], &state.masks[scale]);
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
        let coefficients = (0..state.terms)
            .map(|term| state.coefficients[term * scales + scale][index])
            .collect::<Vec<_>>();
        let in_patch = |at: usize, d: isize, extent: usize| {
            d >= -(half as isize)
                && d < half as isize
                && (0..extent as isize).contains(&(at as isize + d))
        };
        for (term, coefficient) in coefficients.iter().enumerate() {
            for &(dx, dy, value) in &prepared.bank.functions[scale].samples {
                if in_patch(x, dx, shape.nx) && in_patch(y, dy, shape.ny) {
                    let target =
                        shape.index((x as isize + dx) as usize, (y as isize + dy) as usize);
                    delta.add(term, target, gain * coefficient * value);
                }
            }
        }
        let patch_shape = PlaneShape::new(prepared.patch, prepared.patch);
        for t1 in 0..state.terms {
            for other in 0..scales {
                for (t2, coefficient) in coefficients.iter().enumerate() {
                    let source = prepared.hessian_index(t1, t2, other, scale);
                    subtract_window(
                        &mut state.rhs[t1 * scales + other],
                        shape,
                        &prepared.hessian[source],
                        patch_shape,
                        [half, half],
                        [x, y],
                        [half, half],
                        gain * coefficient,
                    )?;
                }
            }
        }
        let low = [x.saturating_sub(half), y.saturating_sub(half)];
        let high = [
            (x + half).saturating_sub(1).min(shape.nx - 1),
            (y + half).saturating_sub(1).min(shape.ny - 1),
        ];
        state.window = Some((low, high));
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
        let bank = ScaleBank::resident_bytes(&sizes, shape) + owned_plan_bytes(self.fft_threads);
        [
            ScaleBank::bytes(&sizes, shape, self.fft_threads),
            bank + (2 * terms_u64).saturating_sub(1) * spectrum + hessian + convolve_bytes(shape),
            self.prepared_bytes(shape, terms) + self.working_bytes_prepared(shape, terms),
        ]
        .into_iter()
        .max()
        .unwrap_or(0)
    }

    /// Peak per-step working state beyond an already-built `TaylorPrepared`:
    /// - building `T·S` right-hand sides beside the last term's spectrum and
    ///   its convolution product;
    /// - building `S` masks beside the right-hand sides;
    /// - the step: masks plus `2·T·S + S` right-hand-side, coefficient and
    ///   work planes.
    fn working_bytes_prepared(&self, shape: PlaneShape, terms: usize) -> u64 {
        let sizes = self.sizes(shape);
        let (scales, terms_u64) = (sizes.len() as u64, terms as u64);
        let (plane, spectrum) = (plane_bytes(shape), spectrum_bytes(shape));
        let masks = scales * shape.len() as u64;
        let vec_headers = 2 * terms_u64 * scales * size_of::<Vec<f64>>() as u64
            + scales * (size_of::<Vec<f64>>() + size_of::<Support>()) as u64;
        [
            terms_u64 * scales * plane + 2 * spectrum,
            terms_u64 * scales * plane + ScaleBank::masks_bytes(shape) + masks,
            masks + (2 * terms_u64 * scales + scales) * plane,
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
