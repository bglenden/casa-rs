// SPDX-License-Identifier: LGPL-3.0-or-later
//! Multi-term multi-frequency CLEAN, as CASA's `SDAlgorithmMSMFS` runs
//! `MultiTermMatrixCleaner::mtclean`
//! (`synthesis/MeasurementEquations/MultiTermMatrixCleaner.cc`).

use casa_numerics::invert_symmetric_positive_definite;
use num_complex::Complex64;

use crate::Error;
use crate::extrema::{TaylorExtremaF32, TileExtremaF64, taylor_extrema_bytes, tile_extrema_bytes};
use crate::plane::{PlaneShape, Support, beam_patch, peak_magnitude, subtract_window_bounds};
use crate::scales::{
    LANE_OVERHEAD_BYTES, PlaneFft, ScaleBank, active_lanes, owned_plan_bytes, planning_bytes,
    run_lanes, spectrum_bytes,
};
use crate::solver::{Candidate, Delta, MinorCycleView, Next, Solver, StepEnd};
use crate::taylor_dispatch::{
    build_rhs0_extrema_f32, eval_all_f32, eval_all_f64, sub_solve_window_f32, sub_solve_window_f64,
};
use crate::taylor_window::solve_term_coeff_f32;

/// The scale-mask threshold of the multi-term cleaner (`setupUserMask`).
const SCALE_MASK_THRESHOLD: f64 = 0.1;
/// Mean ratio difference below which two Hessian rows count as dependent.
const DEPENDENT_ROWS: f64 = 1.0e-4;

/// Multi-term Hessian storage: `f32` for `terms >= 2` (matching CASA's
/// `Matrix<Float>` `cubeA_p`) and `f64` for `terms == 1` (preserving the exact
/// point-scale Högbom law).
pub(crate) enum HessianPlanes {
    F32(Vec<Vec<f32>>),
    F64(Vec<Vec<f64>>),
}

impl HessianPlanes {
    fn element_at(&self, index: usize, offset: usize) -> f64 {
        match self {
            Self::F32(v) => f64::from(v[index][offset]),
            Self::F64(v) => v[index][offset],
        }
    }
}

/// Right-hand-side convolved residuals in scale-major order (`scale * terms + term`).
pub(crate) enum RhsPlanes {
    F32(Vec<Vec<f32>>),
    F64(Vec<Vec<f64>>),
}

/// Tiled extrema state paired with [`RhsPlanes`] (with no retained `work` planes).
pub(crate) enum ExtremaState {
    F32 {
        rhs0: TaylorExtremaF32,
        work: Vec<TaylorExtremaF32>,
    },
    F64 {
        rhs0: TileExtremaF64,
        work: Vec<TileExtremaF64>,
    },
}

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
    pub(crate) patch: usize,
    /// `PSF_{t1+t2} ⊛ scale_s1 ⊛ scale_s2` patches, `patch × patch`.
    pub(crate) hessian: HessianPlanes,
    /// Per scale, the inverse Hessian (row-major `terms × terms`, kept in `f64`).
    pub(crate) inverse: Vec<Vec<f64>>,
    /// Per scale, `inverse[scale]` pre-cast to `f32` for multi-term solves.
    pub(crate) inverse_f32: Vec<Vec<f32>>,
    /// First entry of the point-scale normal matrix.
    principal: f64,
}

impl TaylorPrepared {
    /// Heap bytes retained by these prepared multi-term PSF products.
    #[must_use]
    pub fn bytes(&self) -> u64 {
        taylor_prepared_bytes(&self.scales, self.shape, self.terms, self.fft_threads)
    }

    pub(crate) fn scales(&self) -> usize {
        self.bank.len()
    }

    /// `IND4`: the packed Hessian patch of term pair `(t1, t2)` and scale
    /// pair `(s1, s2)`.
    pub(crate) fn hessian_index(&self, t1: usize, t2: usize, s1: usize, s2: usize) -> usize {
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

fn rhs_elem_bytes(terms: usize) -> u64 {
    if terms == 1 {
        size_of::<f64>() as u64
    } else {
        size_of::<f32>() as u64
    }
}

fn rhs_vec_header_bytes(terms: usize) -> u64 {
    if terms == 1 {
        size_of::<Vec<f64>>() as u64
    } else {
        size_of::<Vec<f32>>() as u64
    }
}

fn extrema_struct_bytes(terms: usize) -> u64 {
    if terms == 1 {
        size_of::<TileExtremaF64>() as u64
    } else {
        size_of::<TaylorExtremaF32>() as u64
    }
}

fn hessian_bytes(patches: u64, patch: u64, terms: usize) -> u64 {
    patches * (patch * patch * rhs_elem_bytes(terms) + rhs_vec_header_bytes(terms))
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
    let hessian = hessian_bytes(patches, patch, terms);
    let inverse = scales_count
        * (terms_u64 * terms_u64 * (size_of::<f64>() + size_of::<f32>()) as u64
            + (size_of::<Vec<f64>>() + size_of::<Vec<f32>>()) as u64);
    let bank = ScaleBank::resident_bytes(&sizes, shape) + owned_plan_bytes(shape, fft_threads);
    bank + hessian + inverse + size_of_val(scales) as u64
}

/// Working state of one multi-term step (with no retained `work` planes).
pub struct TaylorState {
    shape: PlaneShape,
    terms: usize,
    threshold: f64,
    /// Residual term `t` convolved with scale `s`, stored scale-major at `s · terms + t`.
    pub(crate) rhs: RhsPlanes,
    /// Taylor coefficients for the winning `(scale, index)` chosen by `next`.
    pub(crate) peak_coeffs: Vec<f64>,
    /// `(scale, index)` corresponding to `peak_coeffs` for debug checks.
    peak_key: Option<(usize, usize)>,
    pub(crate) masks: Vec<Support>,
    /// Tiled extrema caches for `rhs[0]` and per-scale work values.
    pub(crate) extrema: ExtremaState,
    /// True until the first `next()` populates `work` extrema after passing the threshold check.
    needs_initial_eval: bool,
}

impl TaylorState {
    /// `checkConvergence`'s principal residual: the point-scale residual's
    /// masked peak over the Hessian's first entry.
    fn principal_peak(&self, prepared: &TaylorPrepared) -> f64 {
        let val = match &self.extrema {
            ExtremaState::F32 { rhs0, .. } => f64::from(rhs0.casacore_max_abs().1),
            ExtremaState::F64 { rhs0, .. } => rhs0.casacore_max_abs().1,
        };
        (val / prepared.principal).abs()
    }

    /// Populate all per-scale work extrema directly from `rhs` in one scope.
    fn eval_all(&mut self, prepared: &TaylorPrepared, lanes: usize) {
        if self.shape.is_empty() {
            return;
        }
        match (&self.rhs, &mut self.extrema) {
            (RhsPlanes::F32(rhs), ExtremaState::F32 { work, .. }) => {
                eval_all_f32(
                    self.shape,
                    self.terms,
                    prepared,
                    rhs,
                    work,
                    &self.masks,
                    lanes,
                );
            }
            (RhsPlanes::F64(rhs), ExtremaState::F64 { work, .. }) => {
                eval_all_f64(self.shape, prepared, rhs, work, &self.masks, lanes);
            }
            _ => unreachable!("rhs and extrema precision always match"),
        }
    }

    /// Fused Hessian subtraction + in-register work evaluation + extrema
    /// update for all scales in a single rayon scope (zero `work` traffic).
    #[allow(clippy::too_many_arguments)]
    fn sub_solve_window(
        &mut self,
        prepared: &TaylorPrepared,
        low: [usize; 2],
        high: [usize; 2],
        win_scale: usize,
        gain: f64,
        lanes: usize,
    ) {
        let shape = self.shape;
        let peak_xy = shape.pixel(self.peak_key.expect("peak set").1);
        let half = prepared.patch / 2;
        let sx0 = half - (peak_xy[0] - low[0]);
        let sy0 = half - (peak_xy[1] - low[1]);
        match (&mut self.rhs, &mut self.extrema, &prepared.hessian) {
            (
                RhsPlanes::F32(rhs),
                ExtremaState::F32 {
                    rhs0: rhs0_ext,
                    work: work_ext,
                },
                HessianPlanes::F32(hessian),
            ) => {
                sub_solve_window_f32(
                    shape,
                    self.terms,
                    prepared,
                    hessian,
                    rhs,
                    rhs0_ext,
                    work_ext,
                    &self.masks,
                    &self.peak_coeffs,
                    low,
                    high,
                    sx0,
                    sy0,
                    win_scale,
                    gain,
                    lanes,
                );
            }
            (
                RhsPlanes::F64(rhs),
                ExtremaState::F64 {
                    rhs0: rhs0_ext,
                    work: work_ext,
                },
                HessianPlanes::F64(hessian),
            ) => {
                sub_solve_window_f64(
                    shape,
                    prepared,
                    hessian,
                    rhs,
                    rhs0_ext,
                    work_ext,
                    &self.masks,
                    gain * self.peak_coeffs[0],
                    low,
                    high,
                    sx0,
                    sy0,
                    win_scale,
                    lanes,
                );
            }
            _ => unreachable!("rhs, extrema, and hessian precision always match"),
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
        let hessian = if terms == 1 {
            let cut_patch = |real: &[f64], stride: usize, norm: f64| {
                let mut cut = vec![0.0_f64; patch_shape.len()];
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
            let patches = if active_lanes(self.convolution_lanes, jobs.len()) > 1 {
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
                let mut patches = Vec::with_capacity(jobs.len());
                for (psf_idx, s1, s2) in jobs {
                    patches.push(bank.convolve_self_real(
                        &psf_spectra[psf_idx],
                        &[s1, s2],
                        cut_patch,
                    )?);
                }
                patches
            };
            HessianPlanes::F64(patches)
        } else {
            let cut_patch = |real: &[f64], stride: usize, norm: f64| {
                let mut cut = vec![0.0_f32; patch_shape.len()];
                for x in 0..patch {
                    let sx = (px + shape.nx + x - patch / 2) % shape.nx;
                    let real_row = &real[sx * stride..];
                    let dst = &mut cut[x * patch..][..patch];
                    for (y, out) in dst.iter_mut().enumerate() {
                        let sy = (py + shape.ny + y - patch / 2) % shape.ny;
                        *out = (real_row[sy] * norm) as f32;
                    }
                }
                cut
            };
            let patches = if active_lanes(self.convolution_lanes, jobs.len()) > 1 {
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
                let mut patches = Vec::with_capacity(jobs.len());
                for (psf_idx, s1, s2) in jobs {
                    patches.push(bank.convolve_self_real(
                        &psf_spectra[psf_idx],
                        &[s1, s2],
                        cut_patch,
                    )?);
                }
                patches
            };
            HessianPlanes::F32(patches)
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
            inverse_f32: Vec::with_capacity(scales),
            principal: 0.0,
        };
        let centre = patch_shape.index(patch / 2, patch / 2);
        for scale in 0..scales {
            let mut normal = vec![0.0; terms * terms];
            for t1 in 0..terms {
                for t2 in 0..terms {
                    normal[t1 * terms + t2] = prepared
                        .hessian
                        .element_at(prepared.hessian_index(t1, t2, scale, scale), centre);
                }
            }
            let inv = invert_taylor_hessian(&normal, terms)?;
            prepared
                .inverse_f32
                .push(inv.iter().map(|&v| v as f32).collect());
            prepared.inverse.push(inv);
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
        let rhs = if terms == 1 {
            let planes = if active_lanes(self.convolution_lanes, rhs_jobs) > 1 {
                let residual_spectrum = prepared.bank.fft.forward(&residual[0])?;
                let out = run_lanes(
                    self.convolution_lanes,
                    scales,
                    || PlaneFft::new(shape, 1),
                    |lane_fft, scale| {
                        prepared
                            .bank
                            .convolve_with(lane_fft, &residual_spectrum, &[scale])
                    },
                )?;
                drop(residual_spectrum);
                out
            } else {
                let spectrum = prepared.bank.fft.forward(&residual[0])?;
                (0..scales)
                    .map(|scale| prepared.bank.convolve(&spectrum, &[scale]))
                    .collect::<Result<Vec<_>, _>>()?
            };
            RhsPlanes::F64(planes)
        } else {
            let copy_f32 = |real: &[f64], stride: usize, norm: f64| {
                let mut plane = vec![0.0_f32; shape.len()];
                for x in 0..shape.nx {
                    let dst_row = &mut plane[x * shape.ny..][..shape.ny];
                    let src_row = &real[x * stride..][..shape.ny];
                    for (dst, &sample) in dst_row.iter_mut().zip(src_row) {
                        *dst = (sample * norm) as f32;
                    }
                }
                plane
            };
            let planes = if active_lanes(self.convolution_lanes, rhs_jobs) > 1 {
                let residual_spectra = run_lanes(
                    self.convolution_lanes,
                    terms,
                    || PlaneFft::new(shape, 1),
                    |lane_fft, t| lane_fft.forward(&residual[t]),
                )?;
                // Scale-major order: `scale * terms + term`.
                let out = run_lanes(
                    self.convolution_lanes,
                    rhs_jobs,
                    || PlaneFft::new(shape, 1),
                    |lane_fft, job| {
                        let scale = job / terms;
                        let term = job % terms;
                        prepared.bank.convolve_real(
                            lane_fft,
                            &residual_spectra[term],
                            &[scale],
                            copy_f32,
                        )
                    },
                )?;
                drop(residual_spectra);
                out
            } else {
                let mut spectra = Vec::with_capacity(terms);
                for term in residual {
                    spectra.push(prepared.bank.fft.forward(term)?);
                }
                let mut out = Vec::with_capacity(rhs_jobs);
                for scale in 0..scales {
                    for spectrum in &spectra {
                        out.push(
                            prepared
                                .bank
                                .convolve_self_real(spectrum, &[scale], copy_f32)?,
                        );
                    }
                }
                out
            };
            RhsPlanes::F32(planes)
        };
        let masks = prepared.bank.masks(
            view.support,
            SCALE_MASK_THRESHOLD,
            true,
            self.convolution_lanes,
        )?;
        let extrema = match &rhs {
            RhsPlanes::F32(planes) => ExtremaState::F32 {
                rhs0: build_rhs0_extrema_f32(shape, &planes[0], &masks[0], self.convolution_lanes),
                work: masks
                    .iter()
                    .map(|mask| TaylorExtremaF32::unpopulated(shape, mask))
                    .collect(),
            },
            RhsPlanes::F64(planes) => ExtremaState::F64 {
                rhs0: TileExtremaF64::new(&planes[0], &masks[0], self.convolution_lanes),
                work: masks
                    .iter()
                    .map(|mask| TileExtremaF64::unpopulated(shape, mask))
                    .collect(),
            },
        };
        Ok(TaylorState {
            shape,
            terms,
            threshold,
            rhs,
            peak_coeffs: vec![0.0; terms],
            peak_key: None,
            masks,
            extrema,
            needs_initial_eval: !shape.is_empty(),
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
        if state.needs_initial_eval {
            state.needs_initial_eval = false;
            state.eval_all(prepared, self.convolution_lanes);
        }
        let mut best = (-1.0e10_f64, 0_usize, 0_usize);
        match &state.extrema {
            ExtremaState::F32 { work, .. } => {
                for (scale, ext) in work.iter().enumerate() {
                    let (index, value) = ext.casacore_max_abs();
                    let weighted = f64::from(value) * prepared.bank.bias[scale];
                    if weighted > best.0 {
                        best = (weighted, scale, index);
                    }
                }
            }
            ExtremaState::F64 { work, .. } => {
                for (scale, ext) in work.iter().enumerate() {
                    let (index, value) = ext.casacore_max_abs();
                    let weighted = value * prepared.bank.bias[scale];
                    if weighted > best.0 {
                        best = (weighted, scale, index);
                    }
                }
            }
        }
        let (_, scale, index) = best;
        let inverse = &prepared.inverse[scale];
        state.peak_coeffs.clear();
        match &state.rhs {
            RhsPlanes::F32(rhs) => {
                let scale_rhs = &rhs[scale * state.terms..(scale + 1) * state.terms];
                for t1 in 0..state.terms {
                    state.peak_coeffs.push(solve_term_coeff_f32(
                        state.terms,
                        inverse,
                        scale_rhs,
                        index,
                        t1,
                    ));
                }
            }
            RhsPlanes::F64(rhs) => {
                state.peak_coeffs.push(inverse[0] * rhs[scale][index]);
            }
        }
        state.peak_key = Some((scale, index));
        let strength = state.peak_coeffs[0];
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
        debug_assert_eq!(state.peak_key, Some((scale, index)));
        fluxes.extend(state.peak_coeffs.iter().map(|&coeff| gain * coeff));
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
        debug_assert_eq!(state.peak_key, Some((scale, index)));
        let shape = state.shape;
        let half = prepared.patch / 2;
        let [x, y] = shape.pixel(index);
        let coefficients = state.peak_coeffs.as_slice();
        if coefficients.iter().any(|&c| {
            let scaled = gain * c;
            !scaled.is_finite() || (state.terms > 1 && !(scaled as f32).is_finite())
        }) {
            return Err(Error::NonFinite);
        }
        let in_patch = |at: usize, d: isize, extent: usize| {
            d >= -(half as isize)
                && d < half as isize
                && (0..extent as isize).contains(&(at as isize + d))
        };
        for (term, &coefficient) in coefficients.iter().enumerate() {
            for &(dx, dy, value) in &prepared.bank.functions[scale].samples {
                if in_patch(x, dx, shape.nx) && in_patch(y, dy, shape.ny) {
                    let target =
                        shape.index((x as isize + dx) as usize, (y as isize + dy) as usize);
                    delta.add(term, target, gain * coefficient * value);
                }
            }
        }
        let patch_shape = PlaneShape::new(prepared.patch, prepared.patch);
        let Some((low, high)) =
            subtract_window_bounds(shape, patch_shape, [half, half], [x, y], [half, half])
        else {
            return Ok(());
        };
        state.sub_solve_window(prepared, low, high, scale, gain, self.convolution_lanes);
        Ok(())
    }

    fn finalize(
        &self,
        prepared: &mut TaylorPrepared,
        state: TaylorState,
        view: &MinorCycleView<'_>,
        residual: &mut [Vec<f64>],
        delta: &Delta,
    ) -> Result<StepEnd, Error> {
        let shape = state.shape;
        let terms = state.terms;
        // Drop step working state (rhs planes, masks, extrema) before
        // allocating full-plane refresh spectra so the two peaks do not
        // overlap (#171).
        drop(state);
        let active_terms: Vec<usize> = (0..terms)
            .filter(|&term| delta.non_zero_count(term) > 0)
            .collect();
        if active_terms.is_empty() {
            return Ok(StepEnd {
                peak: peak_magnitude(&residual[0], view.support),
                refreshes: 0,
            });
        }
        // Full-plane circular FFT residual refresh matching the evident intent
        // of CASA's `MultiTermMatrixCleaner::mtclean` end-of-step update
        // (`residual[t] -= sum_q (PSF_{t+q} ⊛ delta_q)`) without CASA's
        // multi-step `vecInitialModel_p` double-subtraction defect (#171).
        let psf_peak = prepared.psf_peak;
        if terms == 1 {
            let delta_spec = prepared.bank.fft.forward_delta(delta, 0)?;
            let mut psf_spec = prepared.bank.fft.forward_centered(&view.psf[0], psf_peak)?;
            for (p, &d) in psf_spec.iter_mut().zip(&delta_spec) {
                *p *= d;
            }
            drop(delta_spec);
            prepared
                .bank
                .fft
                .inverse_real(psf_spec, |real, stride, norm| {
                    subtract_real_plane(&mut residual[0], real, shape, stride, norm);
                })?;
            return Ok(StepEnd {
                peak: peak_magnitude(&residual[0], view.support),
                refreshes: 1,
            });
        }

        let raw_deltas = if active_lanes(self.convolution_lanes, active_terms.len()) > 1 {
            run_lanes(
                self.convolution_lanes,
                active_terms.len(),
                || PlaneFft::new(shape, 1),
                |lane_fft, idx| lane_fft.forward_delta(delta, active_terms[idx]),
            )?
        } else {
            active_terms
                .iter()
                .map(|&term| prepared.bank.fft.forward_delta(delta, term))
                .collect::<Result<Vec<_>, _>>()?
        };
        let mut delta_spectra: Vec<Option<Vec<Complex64>>> = vec![None; terms];
        for (term, spec) in active_terms.into_iter().zip(raw_deltas) {
            delta_spectra[term] = Some(spec);
        }

        let moments = 2 * terms - 1;
        let needed_moments: Vec<usize> = (0..moments)
            .filter(|&moment| {
                (0..terms).any(|t| {
                    moment >= t && {
                        let q = moment - t;
                        q < terms && delta_spectra[q].is_some()
                    }
                })
            })
            .collect();
        let storage_len = prepared.bank.fft.storage_len();
        let mut acc: Vec<Vec<Complex64>> = (0..terms)
            .map(|_| vec![Complex64::default(); storage_len])
            .collect();
        let chunk_size = if active_lanes(self.convolution_lanes, needed_moments.len()) > 1 {
            active_lanes(self.convolution_lanes, needed_moments.len())
                .min(terms)
                .max(1)
        } else {
            1
        };
        for chunk in needed_moments.chunks(chunk_size) {
            let psf_specs = if active_lanes(self.convolution_lanes, chunk.len()) > 1 {
                run_lanes(
                    self.convolution_lanes,
                    chunk.len(),
                    || PlaneFft::new(shape, 1),
                    |lane_fft, idx| lane_fft.forward_centered(&view.psf[chunk[idx]], psf_peak),
                )?
            } else {
                chunk
                    .iter()
                    .map(|&moment| {
                        prepared
                            .bank
                            .fft
                            .forward_centered(&view.psf[moment], psf_peak)
                    })
                    .collect::<Result<Vec<_>, _>>()?
            };
            for (&moment, psf_spec) in chunk.iter().zip(&psf_specs) {
                for (t, acc_t) in acc.iter_mut().enumerate() {
                    if moment < t {
                        continue;
                    }
                    let q = moment - t;
                    let Some(delta_spec) = delta_spectra.get(q).and_then(Option::as_ref) else {
                        continue;
                    };
                    for ((dst, &p), &d) in acc_t.iter_mut().zip(psf_spec).zip(delta_spec) {
                        *dst += p * d;
                    }
                }
            }
        }
        drop(delta_spectra);

        let inv_lanes = active_lanes(self.convolution_lanes, terms);
        if inv_lanes > 1 {
            let mut acc_iter = acc.into_iter();
            for res_chunk in residual.chunks_mut(inv_lanes) {
                let acc_chunk: Vec<Vec<Complex64>> =
                    acc_iter.by_ref().take(res_chunk.len()).collect();
                let mut results: Vec<Result<(), Error>> =
                    (0..res_chunk.len()).map(|_| Ok(())).collect();
                rayon::in_place_scope(|scope| {
                    for ((acc_t, res_t), slot) in acc_chunk
                        .into_iter()
                        .zip(res_chunk.iter_mut())
                        .zip(&mut results)
                    {
                        scope.spawn(move |_| {
                            *slot = (|| -> Result<(), Error> {
                                let mut lane_fft = PlaneFft::new(shape, 1)?;
                                lane_fft.inverse_real(acc_t, |real, stride, norm| {
                                    subtract_real_plane(res_t, real, shape, stride, norm);
                                })
                            })();
                        });
                    }
                });
                for result in results {
                    result?;
                }
            }
        } else {
            for (acc_t, res_t) in acc.into_iter().zip(residual.iter_mut()) {
                prepared
                    .bank
                    .fft
                    .inverse_real(acc_t, |real, stride, norm| {
                        subtract_real_plane(res_t, real, shape, stride, norm);
                    })?;
            }
        }
        Ok(StepEnd {
            peak: peak_magnitude(&residual[0], view.support),
            refreshes: 1,
        })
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
        let hessian = hessian_bytes(patches, patch, terms);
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
    /// - building `T·S` right-hand sides (`f32` for `T >= 2`, `f64` for `T == 1`)
    ///   beside the residual spectra and active lane product spectra;
    /// - building `S` masks beside the right-hand sides;
    /// - the step: masks plus `T·S` right-hand-side planes (zero `work` planes),
    ///   `peak_coeffs` (`T` entries), and `1 + S` tiled extrema caches;
    /// - finalizing after dropping `TaylorState`: `2` spectra for `T == 1`, or
    ///   `T` delta spectra, `T` accumulated product spectra, and up to
    ///   `min(lanes, 2·T − 1, T)` PSF moment spectra (all without intermediate
    ///   dense `f64` planes).
    fn working_bytes_prepared(&self, shape: PlaneShape, terms: usize) -> u64 {
        let sizes = self.sizes(shape);
        let (scales, terms_u64) = (sizes.len() as u64, terms as u64);
        let rhs_plane = shape.len() as u64 * rhs_elem_bytes(terms);
        let spectrum = spectrum_bytes(shape);
        let masks = scales * shape.len() as u64;
        let extrema = if terms == 1 {
            (1 + scales) * tile_extrema_bytes(shape)
        } else {
            (1 + scales) * taylor_extrema_bytes(shape)
        };
        let vec_headers = terms_u64 * scales * rhs_vec_header_bytes(terms)
            + scales * size_of::<Support>() as u64
            + (1 + scales) * extrema_struct_bytes(terms)
            + terms_u64 * size_of::<f64>() as u64;
        let lanes = self.convolution_lanes.max(1);
        let rhs_jobs = terms_u64 * scales;
        let active_rhs = (lanes as u64).min(rhs_jobs).max(1);
        let rhs_spectra = if lanes > 1 && rhs_jobs > 1 {
            terms_u64 + active_rhs
        } else {
            terms_u64 + 1
        };
        let lane_extra = if lanes > 1 {
            (lanes as u64) * LANE_OVERHEAD_BYTES
        } else {
            0
        };
        let finalize_bytes = if terms <= 1 {
            2 * spectrum
        } else {
            let moments = 2 * terms_u64 - 1;
            let psf_chunk = if lanes > 1 {
                (lanes as u64).min(moments).min(terms_u64).max(1)
            } else {
                1
            };
            let spectra_count = 2 * terms_u64 + psf_chunk;
            spectra_count * spectrum
                + spectra_count * size_of::<Vec<Complex64>>() as u64
                + lane_extra
        };
        [
            terms_u64 * scales * rhs_plane + rhs_spectra * spectrum + lane_extra,
            terms_u64 * scales * rhs_plane
                + ScaleBank::masks_bytes(shape, sizes.len(), lanes)
                + masks,
            masks + terms_u64 * scales * rhs_plane + extrema + lane_extra,
            finalize_bytes,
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

fn subtract_real_plane(dst: &mut [f64], real: &[f64], shape: PlaneShape, stride: usize, norm: f64) {
    for x in 0..shape.nx {
        let out_row = &mut dst[x * shape.ny..][..shape.ny];
        let real_row = &real[x * stride..][..shape.ny];
        for (value, &sample) in out_row.iter_mut().zip(real_row) {
            *value -= sample * norm;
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

/// Upper bound on heap bytes transiently held by [`refresh_taylor_residuals`]
/// for one polarization plane of `shape` and `terms` Taylor coefficients.
#[must_use]
pub fn refresh_taylor_residuals_bytes(shape: PlaneShape, terms: usize, fft_threads: usize) -> u64 {
    let plane = crate::scales::plane_bytes(shape);
    let spectrum = crate::scales::spectrum_bytes(shape);
    let owned_plan = crate::scales::owned_plan_bytes(shape, fft_threads.max(1));
    let planning = crate::scales::planning_bytes(shape);
    let output = (terms as u64).saturating_mul(plane);
    let spectra = (terms as u64)
        .saturating_mul(spectrum.saturating_add(size_of::<Option<Vec<Complex64>>>() as u64));
    let work = plane
        .saturating_add(spectrum.saturating_mul(2))
        .saturating_add(owned_plan)
        .saturating_add(planning)
        .saturating_add((terms as u64).saturating_mul(size_of::<bool>() as u64));
    output.saturating_add(spectra).saturating_add(work)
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
    fn taylor_parallel_step_matches_serial_and_uses_f32_without_work_planes() {
        use super::{Taylor, taylor_extrema_bytes};
        use crate::PsfSummary;
        use crate::plane::{Support, beam_patch};
        use crate::scales::{plane_bytes, spectrum_bytes};
        use crate::solver::{Delta, MinorCycleView, Next, Solver};

        let large = PlaneShape::new(4860, 4860);
        let scales = vec![0.0, 5.0, 10.0];
        let terms = 2_usize;
        let t_one = Taylor::new(terms, scales.clone(), 0.6);
        let scales_u64 = scales.len() as u64;
        let terms_u64 = terms as u64;
        let plane_f64 = plane_bytes(large);
        let plane_f32 = (large.len() * size_of::<f32>()) as u64;
        let masks = scales_u64 * large.len() as u64;
        let extrema = (1 + scales_u64) * taylor_extrema_bytes(large);
        let old_step = masks + (terms_u64 * scales_u64 + scales_u64) * plane_f64 + extrema;
        let new_step = masks + terms_u64 * scales_u64 * plane_f32 + extrema;
        assert_eq!(
            old_step - new_step,
            (terms_u64 * scales_u64 + scales_u64) * plane_f32 + scales_u64 * plane_f32
        );
        let masks_peak = terms_u64 * scales_u64 * plane_f32
            + crate::scales::ScaleBank::masks_bytes(large, scales.len(), 1)
            + masks;
        assert_eq!(
            t_one.working_bytes_prepared(large, terms),
            new_step
                .max(terms_u64 * scales_u64 * plane_f32 + (terms_u64 + 1) * spectrum_bytes(large))
                .max(masks_peak)
                + terms_u64 * scales_u64 * size_of::<Vec<f32>>() as u64
                + scales_u64 * size_of::<Support>() as u64
                + (1 + scales_u64) * size_of::<crate::extrema::TaylorExtremaF32>() as u64
                + terms_u64 * size_of::<f64>() as u64
        );
        assert_eq!(beam_patch(10.0, large), 214);
        assert_eq!(beam_patch(30.0, large), 604);

        // End-to-end step parity (lanes=1 vs lanes=4) for 1, 2, 3, and 5 terms.
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(4)
            .build()
            .unwrap();
        let shape = PlaneShape::new(194, 193);
        let center = shape.index(97, 96);
        let support = Support::new(
            shape,
            (0..shape.len())
                .map(|i| {
                    let [x, y] = shape.pixel(i);
                    (10..184).contains(&x) && (10..183).contains(&y) && (x + y) % 13 != 0
                })
                .collect(),
        );
        for terms in [1_usize, 2, 3, 5] {
            let psfs: Vec<Vec<f64>> = (0..(2 * terms - 1))
                .map(|m| {
                    let mut p = vec![0.0; shape.len()];
                    let amp = if m % 2 == 0 {
                        1.0 / (m as f64 + 1.0)
                    } else {
                        0.05 / (m as f64 + 1.0)
                    };
                    for x in 0..shape.nx {
                        for y in 0..shape.ny {
                            let dx = x as f64 - 97.0;
                            let dy = y as f64 - 96.0;
                            p[shape.index(x, y)] = amp * (-(dx * dx + dy * dy) / 4.0).exp();
                        }
                    }
                    p[center] = amp;
                    p
                })
                .collect();
            let summary = PsfSummary::new(&psfs[0], shape).unwrap();
            let residuals: Vec<Vec<f64>> = (0..terms)
                .map(|t| {
                    let mut r = vec![0.0; shape.len()];
                    for k in 0..6 {
                        r[shape.index(60 + k * 14, 70 + (k % 3) * 20)] =
                            (1.0 - 0.1 * k as f64) * 0.5_f64.powi(t as i32);
                    }
                    r
                })
                .collect();
            let view = MinorCycleView {
                shape,
                residual: &residuals,
                psf: &psfs,
                summary: &summary,
                support: &support,
            };
            let run_once = |lanes: usize| {
                let solver = Taylor::new(terms, vec![0.0, 5.0], 0.6).with_convolution_lanes(lanes);
                let mut prepared = solver.prepare(&view).unwrap();
                let mut state = solver
                    .initialize(&mut prepared, &view, &residuals, 0.0)
                    .unwrap();
                let mut res = residuals.clone();
                let mut delta = Delta::for_plane(terms, shape.len());
                let mut trace = Vec::new();
                let mut fluxes = Vec::new();
                for _ in 0..8 {
                    let Next::Clean(cand) = solver
                        .next(&mut prepared, &mut state, &view, &mut res)
                        .unwrap()
                    else {
                        break;
                    };
                    fluxes.clear();
                    solver.component_fluxes(&state, cand, 0.1, &mut fluxes);
                    solver
                        .accept(
                            &mut prepared,
                            &mut state,
                            &view,
                            &mut res,
                            cand,
                            0.1,
                            &mut delta,
                        )
                        .unwrap();
                    trace.push((cand, fluxes.clone()));
                }
                let end = solver
                    .finalize(&mut prepared, state, &view, &mut res, &delta)
                    .unwrap();
                (trace, delta, end, res)
            };
            let (t_ser, d_ser, e_ser, r_ser) = run_once(1);
            let (t_par, d_par, e_par, r_par) = pool.install(|| run_once(4));
            assert_eq!(t_par, t_ser, "trace mismatch terms={terms}");
            assert_eq!(d_par, d_ser, "delta mismatch terms={terms}");
            assert_eq!(e_par, e_ser, "end mismatch terms={terms}");
            for t in 0..terms {
                assert!(
                    r_par[t]
                        .iter()
                        .zip(&r_ser[t])
                        .all(|(a, b)| a.to_bits() == b.to_bits()),
                    "residual mismatch terms={terms} term={t}"
                );
            }
        }
    }
}
