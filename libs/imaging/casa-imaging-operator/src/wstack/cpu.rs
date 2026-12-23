// SPDX-License-Identifier: LGPL-3.0-or-later
//! CPU reference implementation of improved W-stacking (`wgridder`), streaming
//! one `w`-layer at a time in `f64` or `f32` via FFTW.

use std::f64::consts::TAU;

use ndarray::Array2;
use num_complex::{Complex, Complex32, Complex64};

use crate::accumulator::{GridPrecision, GridScalar, Mode, ModeSet};
use crate::error::OperatorError;
use crate::fft::PlaneFft;
use crate::operator::{
    Basis, ModelImages, ModelPlanePrescale, ModelPrescale, NormalImages, NormalPlane,
    plane_prescale,
};
use crate::polarization::SumwtSource;
use crate::runner::{SerialRunner, TaskRunner};

use super::plan::{MAX_W_UV, WStackPlan};
use super::samples::WStackSampleStore;

/// Reusable centered 2D `f32` FFTW executor for W-stacking fallback when a
/// GPU backend encounters an unusual non-2-3-5 grid radix.
pub struct WStackCpuFft {
    inner: PlaneFft<f32>,
}

impl WStackCpuFft {
    /// Plan an estimated centered 2D `f32` FFT for `shape = [nx, ny]`.
    ///
    /// # Errors
    ///
    /// Returns [`OperatorError::Fft`] on FFTW planning failure.
    pub fn new(shape: [usize; 2], threads: usize) -> Result<Self, OperatorError> {
        Ok(Self {
            inner: PlaneFft::<f32>::with_threads(shape, false, threads.max(1))?,
        })
    }

    /// Execute centered in-place forward (`inverse = false`) or backward
    /// (`inverse = true`) 2D transform.
    ///
    /// # Errors
    ///
    /// Returns [`OperatorError::Fft`] on transform failure.
    pub fn transform(
        &mut self,
        plane: &mut [Complex32],
        inverse: bool,
    ) -> Result<(), OperatorError> {
        self.inner.transform(plane, inverse)
    }
}

/// CPU improved W-stacking (`wgridder`) executor supporting `f64` and `f32`
/// streaming 1 `w`-layer at a time.
pub struct CpuWStacker {
    plan: WStackPlan,
    precision: GridPrecision,
}

impl CpuWStacker {
    /// Construct a CPU W-stacker for `plan` at `precision`.
    #[must_use]
    pub const fn new(plan: WStackPlan, precision: GridPrecision) -> Self {
        Self { plan, precision }
    }

    /// Underlying plan.
    #[must_use]
    pub const fn plan(&self) -> &WStackPlan {
        &self.plan
    }

    /// Grid `Data` and/or `Psf` from `store` into [`NormalImages`].
    ///
    /// # Errors
    ///
    /// Returns [`OperatorError::Fft`] on transform failure.
    pub fn grid_data_psf(
        &self,
        store: &WStackSampleStore,
        modes: ModeSet,
        runner: &impl TaskRunner,
    ) -> Result<NormalImages, OperatorError> {
        match self.precision {
            GridPrecision::F32 => self.grid_adjoint_typed::<f32>(store, modes, None, runner),
            GridPrecision::F64 => self.grid_adjoint_typed::<f64>(store, modes, None, runner),
        }
    }

    /// Predict model visibilities in the shifted `n - n_mid` folded frame into a
    /// vector indexed by `[orig_index * gpols + gpol]`.
    ///
    /// # Errors
    ///
    /// Returns [`OperatorError::ModelShape`] or [`OperatorError::Fft`].
    pub fn predict_shifted(
        &self,
        store: &WStackSampleStore,
        model: &ModelImages,
        prescale: ModelPrescale<'_>,
        runner: &impl TaskRunner,
    ) -> Result<Vec<Complex32>, OperatorError> {
        match self.precision {
            GridPrecision::F32 => self.predict_typed::<f32>(store, model, prescale, runner),
            GridPrecision::F64 => self.predict_typed::<f64>(store, model, prescale, runner),
        }
    }

    /// Predict model visibilities (`Pass A`) and grid residual visibilities
    /// (`Pass B`), optionally returning the shifted folded predictions for
    /// `savemodel='modelcolumn'`.
    ///
    /// # Errors
    ///
    /// Returns [`OperatorError::ModelShape`] or [`OperatorError::Fft`].
    pub fn predict_and_grid_residual(
        &self,
        store: &WStackSampleStore,
        model: &ModelImages,
        prescale: ModelPrescale<'_>,
        modes: ModeSet,
        return_predictions: bool,
        runner: &impl TaskRunner,
    ) -> Result<(NormalImages, Option<Vec<Complex32>>), OperatorError> {
        let predicted = self.predict_shifted(store, model, prescale, runner)?;
        let images = match self.precision {
            GridPrecision::F32 => {
                self.grid_adjoint_typed::<f32>(store, modes, Some(&predicted), runner)?
            }
            GridPrecision::F64 => {
                self.grid_adjoint_typed::<f64>(store, modes, Some(&predicted), runner)?
            }
        };
        Ok((images, return_predictions.then_some(predicted)))
    }

    /// Convenience single-threaded wrapper for [`Self::grid_data_psf`].
    ///
    /// # Errors
    ///
    /// As [`Self::grid_data_psf`].
    pub fn grid_data_psf_serial(
        &self,
        store: &WStackSampleStore,
        modes: ModeSet,
    ) -> Result<NormalImages, OperatorError> {
        self.grid_data_psf(store, modes, &SerialRunner)
    }

    fn predict_typed<T: GridScalar>(
        &self,
        store: &WStackSampleStore,
        model: &ModelImages,
        prescale: ModelPrescale<'_>,
        runner: &impl TaskRunner,
    ) -> Result<Vec<Complex32>, OperatorError> {
        let gpols = self.plan.polarization().grid_pols();
        let data_terms = self.plan.basis().data_terms();
        let [img_nx, img_ny] = self.plan.geometry().image().shape;
        let [grid_nx, grid_ny] = self.plan.geometry().grid_shape();
        let [ox, oy] = self.plan.geometry().image_origin();
        let grid_cells = grid_nx * grid_ny;
        let img_cells = img_nx * img_ny;

        let Some(model_plane) = model.planes.first() else {
            return Err(OperatorError::ModelShape {
                reason: "W-stacking model requires plane 0",
            });
        };
        let prescale_plane = plane_prescale(prescale, 0, gpols);
        let expanded = expand_model_to_grid_pols(&self.plan, model_plane, prescale_plane)?;
        let (n_shifted, corr) = precompute_pixel_geom(&self.plan);

        let mut predicted = vec![Complex32::default(); store.total_samples() * gpols];
        if store.is_empty() {
            return Ok(predicted);
        }

        let w_uv = self.plan.uv_kernel();
        let w_w = self.plan.w_kernel();
        let uv_width = w_uv.width as usize;
        let fft_threads = runner.parallelism().max(1);
        let mut fft = PlaneFft::<T>::with_threads([grid_nx, grid_ny], false, fft_threads)?;
        let mut layer_grids = vec![Complex::<T>::default(); gpols * data_terms * grid_cells];

        for k in 0..self.plan.n_w() {
            let bucket_range = store.layer_bucket_range(k);
            let active_samples: usize = store.buckets()[bucket_range.clone()]
                .iter()
                .map(|b| b.samples.len())
                .sum();
            if active_samples == 0 {
                continue;
            }
            let wk = self.plan.layer_w(k);
            let two_pi_wk = TAU * wk;

            // Populate and forward-FFT one streaming w-layer (all gpols × data_terms).
            layer_grids.fill(Complex::default());
            for gpol in 0..gpols {
                for term in 0..data_terms {
                    let src = &expanded[(gpol * data_terms + term) * img_cells..][..img_cells];
                    let dst =
                        &mut layer_grids[(gpol * data_terms + term) * grid_cells..][..grid_cells];
                    for y in 0..img_ny {
                        let dst_row = &mut dst[(oy + y) * grid_nx + ox..][..img_nx];
                        let src_row = &src[y * img_nx..][..img_nx];
                        let n_row = &n_shifted[y * img_nx..][..img_nx];
                        let c_row = &corr[y * img_nx..][..img_nx];
                        for x in 0..img_nx {
                            let m = src_row[x];
                            if m.re == 0.0 && m.im == 0.0 {
                                continue;
                            }
                            let (s, c) = (two_pi_wk * n_row[x]).sin_cos();
                            let factor = Complex64::new(c, s) * c_row[x];
                            let v = m * factor;
                            dst_row[x] = Complex::new(T::from_f64(v.re), T::from_f64(v.im));
                        }
                    }
                    fft.transform(dst, false)?;
                }
            }

            // Degrid every bucket touching layer `k` into `predicted`.
            for bucket in &store.buckets()[bucket_range] {
                let mut ku = [0.0_f64; MAX_W_UV as usize];
                let mut kv = [0.0_f64; MAX_W_UV as usize];
                for &s in &bucket.samples {
                    let kw = w_w.eval(k as f64 - f64::from(s.w_coord));
                    if kw == 0.0 {
                        continue;
                    }
                    let iu0 = w_uv.eval_taps(s.u_grid(), &mut ku) as usize;
                    let iv0 = w_uv.eval_taps(s.v_grid(), &mut kv) as usize;
                    let orig = s.orig_index();
                    let spec = f64::from(s.spectral);
                    for gpol in 0..gpols {
                        let mut acc = Complex64::default();
                        for (ty, &wy) in kv.iter().take(uv_width).enumerate() {
                            let row_base = (iv0 + ty) * grid_nx + iu0;
                            let mut row_acc = Complex64::default();
                            for (tx, &wx) in ku.iter().take(uv_width).enumerate() {
                                let cell = row_base + tx;
                                let mut g_sum = Complex64::default();
                                let mut power = 1.0;
                                for term in 0..data_terms {
                                    let val =
                                        layer_grids[(gpol * data_terms + term) * grid_cells + cell];
                                    g_sum += Complex64::new(val.re.into_f64(), val.im.into_f64())
                                        * power;
                                    power *= spec;
                                }
                                row_acc += g_sum * wx;
                            }
                            acc += row_acc * wy;
                        }
                        let delta = acc * kw;
                        let slot = &mut predicted[orig * gpols + gpol];
                        slot.re += delta.re as f32;
                        slot.im += delta.im as f32;
                    }
                }
            }
        }
        Ok(predicted)
    }

    fn grid_adjoint_typed<T: GridScalar>(
        &self,
        store: &WStackSampleStore,
        modes: ModeSet,
        predicted: Option<&[Complex32]>,
        runner: &impl TaskRunner,
    ) -> Result<NormalImages, OperatorError> {
        let gpols = self.plan.polarization().grid_pols();
        let data_terms = if modes.data {
            self.plan.basis().data_terms()
        } else {
            0
        };
        let psf_terms = if modes.psf {
            self.plan.basis().psf_terms()
        } else {
            0
        };
        let total_terms = data_terms + psf_terms;
        let [img_nx, img_ny] = self.plan.geometry().image().shape;
        let [grid_nx, grid_ny] = self.plan.geometry().grid_shape();
        let [ox, oy] = self.plan.geometry().image_origin();
        let grid_cells = grid_nx * grid_ny;
        let img_cells = img_nx * img_ny;

        let (n_shifted, corr) = precompute_pixel_geom(&self.plan);
        // Complex image accumulators handle both real Stokes I and complex cross-hands.
        let mut sky_accum = vec![Complex64::default(); total_terms * gpols * img_cells];
        if !store.is_empty() && total_terms > 0 {
            let w_uv = self.plan.uv_kernel();
            let w_w = self.plan.w_kernel();
            let uv_width = w_uv.width as usize;
            let fft_threads = runner.parallelism().max(1);
            let mut fft = PlaneFft::<T>::with_threads([grid_nx, grid_ny], false, fft_threads)?;
            let mut layer_grids = vec![Complex::<T>::default(); total_terms * gpols * grid_cells];

            for k in 0..self.plan.n_w() {
                let bucket_range = store.layer_bucket_range(k);
                let active_samples: usize = store.buckets()[bucket_range.clone()]
                    .iter()
                    .map(|b| b.samples.len())
                    .sum();
                if active_samples == 0 {
                    continue;
                }
                layer_grids.fill(Complex::default());
                let mut ku = [0.0_f64; MAX_W_UV as usize];
                let mut kv = [0.0_f64; MAX_W_UV as usize];

                for bucket in &store.buckets()[bucket_range] {
                    for (local_idx, &s) in bucket.samples.iter().enumerate() {
                        let kw = w_w.eval(k as f64 - f64::from(s.w_coord));
                        if kw == 0.0 {
                            continue;
                        }
                        let iu0 = w_uv.eval_taps(s.u_grid(), &mut ku) as usize;
                        let iv0 = w_uv.eval_taps(s.v_grid(), &mut kv) as usize;
                        let orig = s.orig_index();
                        let spec = f64::from(s.spectral);
                        let shift_conj = if modes.psf {
                            let w_abs = self.plan.w0() + f64::from(s.w_coord) * self.plan.dw();
                            self.plan.shift_phasor(w_abs).conj()
                        } else {
                            Complex64::new(1.0, 0.0)
                        };

                        for gpol in 0..gpols {
                            let (wt_f32, vis_f32) = store.sample_gpol(bucket, local_idx, gpol);
                            if wt_f32 == 0.0 {
                                continue;
                            }
                            let wt = f64::from(wt_f32);
                            let mut term_vals = [Complex64::default(); 8];
                            if modes.data {
                                let raw_vis =
                                    Complex64::new(f64::from(vis_f32.re), f64::from(vis_f32.im));
                                let base_data = match predicted {
                                    Some(preds) => {
                                        let pr = preds[orig * gpols + gpol];
                                        raw_vis
                                            - Complex64::new(f64::from(pr.re), f64::from(pr.im))
                                                * wt
                                    }
                                    None => raw_vis,
                                } * kw;
                                let mut power = 1.0;
                                for slot in term_vals.iter_mut().take(data_terms) {
                                    *slot = base_data * power;
                                    power *= spec;
                                }
                            }
                            if modes.psf {
                                // `V = 1` shifted into `n - n_mid` frame: `W * conj(shift_phasor) * kw`.
                                let base_psf = shift_conj * (wt * kw);
                                let mut power = 1.0;
                                for slot in &mut term_vals[data_terms..data_terms + psf_terms] {
                                    *slot = base_psf * power;
                                    power *= spec;
                                }
                            }

                            for (ty, &wy) in kv.iter().take(uv_width).enumerate() {
                                let row_base = (iv0 + ty) * grid_nx + iu0;
                                for (tx, &wx) in ku.iter().take(uv_width).enumerate() {
                                    let w2 = wx * wy;
                                    let cell = row_base + tx;
                                    for (t_slot, &tv) in
                                        term_vals.iter().take(total_terms).enumerate()
                                    {
                                        let slot = &mut layer_grids
                                            [(t_slot * gpols + gpol) * grid_cells + cell];
                                        let add = tv * w2;
                                        slot.re = T::from_f64(slot.re.into_f64() + add.re);
                                        slot.im = T::from_f64(slot.im.into_f64() + add.im);
                                    }
                                }
                            }
                        }
                    }
                }

                // Inverse-FFT each `(term_slot, gpol)` and apply `exp(-2πi w_k n')`.
                let wk = self.plan.layer_w(k);
                let neg_two_pi_wk = -TAU * wk;
                for t_slot in 0..total_terms {
                    for gpol in 0..gpols {
                        let g_idx = t_slot * gpols + gpol;
                        let plane = &mut layer_grids[g_idx * grid_cells..][..grid_cells];
                        fft.transform(plane, true)?;
                        let acc = &mut sky_accum[g_idx * img_cells..][..img_cells];
                        for y in 0..img_ny {
                            let src_row = &plane[(oy + y) * grid_nx + ox..][..img_nx];
                            let dst_row = &mut acc[y * img_nx..][..img_nx];
                            let n_row = &n_shifted[y * img_nx..][..img_nx];
                            for x in 0..img_nx {
                                let (s, c) = (neg_two_pi_wk * n_row[x]).sin_cos();
                                let v = Complex64::new(
                                    src_row[x].re.into_f64(),
                                    src_row[x].im.into_f64(),
                                );
                                dst_row[x] += v * Complex64::new(c, s);
                            }
                        }
                    }
                }
            }
        }

        finalize_normal_images(&self.plan, store, modes, &sky_accum, &corr)
    }
}

/// Precompute `(n_shifted, total_corr)` over the `[ny, nx]` image extent.
pub(crate) fn precompute_pixel_geom(plan: &WStackPlan) -> (Vec<f64>, Vec<f64>) {
    let [nx, ny] = plan.geometry().image().shape;
    let mut n_shifted = vec![0.0_f64; nx * ny];
    let mut corr = vec![0.0_f64; nx * ny];
    for y in 0..ny {
        for x in 0..nx {
            let (n_sh, c) = plan.pixel_n_shifted_and_corr(x, y);
            n_shifted[y * nx + x] = n_sh;
            corr[y * nx + x] = c;
        }
    }
    (n_shifted, corr)
}

/// Expand requested polarization model images to complex grid-polarization
/// planes `[gpol][term][y][x]` with `prescale` applied.
///
/// # Errors
///
/// Returns [`OperatorError::ModelShape`] on mismatched plane count or shape.
pub(crate) fn expand_model_to_grid_pols(
    plan: &WStackPlan,
    plane: &crate::operator::ModelPlane,
    prescale: ModelPlanePrescale<'_>,
) -> Result<Vec<Complex64>, OperatorError> {
    let gpols = plan.polarization().grid_pols();
    let req_pols = plan.polarization().requested().len();
    let terms = plan.basis().data_terms();
    let [nx, ny] = plan.geometry().image().shape;
    let expected = [ny, nx];
    if plane.images.len() != terms * req_pols {
        return Err(OperatorError::ModelShape {
            reason: "W-stacking model images must match terms × requested polarizations",
        });
    }
    if plane.images.iter().any(|img| img.shape() != expected) {
        return Err(OperatorError::ModelShape {
            reason: "W-stacking model image shape does not match image extent",
        });
    }
    let cells = nx * ny;
    let mut out = vec![Complex64::default(); gpols * terms * cells];
    for gpol in 0..gpols {
        let factor_img = match prescale {
            ModelPlanePrescale::Shared(f) => f,
            ModelPlanePrescale::ByGridPol(fs) => fs.get(gpol),
        };
        let factor_slice = factor_img.and_then(|img| img.as_slice());
        for term in 0..terms {
            let dst = &mut out[(gpol * terms + term) * cells..][..cells];
            for pol in 0..req_pols {
                let coeff = plan.polarization().from_requested(gpol, pol);
                if coeff.re == 0.0 && coeff.im == 0.0 {
                    continue;
                }
                let src = plane.images[term * req_pols + pol]
                    .as_slice()
                    .expect("standard layout model image");
                if let Some(factors) = factor_slice {
                    for i in 0..cells {
                        dst[i] += coeff * (f64::from(src[i]) * f64::from(factors[i]));
                    }
                } else {
                    for i in 0..cells {
                        dst[i] += coeff * f64::from(src[i]);
                    }
                }
            }
        }
    }
    Ok(out)
}

/// Apply image de-apodization and convert complex grid-polarization sky
/// accumulators into [`NormalImages`] matching [`crate::MeasurementOperator::finish`].
pub fn finalize_normal_images(
    plan: &WStackPlan,
    store: &WStackSampleStore,
    modes: ModeSet,
    sky_accum: &[Complex64],
    corr: &[f64],
) -> Result<NormalImages, OperatorError> {
    let [nx, ny] = plan.geometry().image().shape;
    let cells = nx * ny;
    let gpols = plan.polarization().grid_pols();
    let req_pols = plan.polarization().requested().len();
    let data_terms = if modes.data {
        plan.basis().data_terms()
    } else {
        0
    };
    let psf_terms = if modes.psf {
        plan.basis().psf_terms()
    } else {
        0
    };
    let mut data_imgs = Vec::with_capacity(data_terms * req_pols);
    let mut psf_imgs = Vec::with_capacity(psf_terms * req_pols);
    let mut sumwt = Vec::with_capacity((data_terms + psf_terms) * req_pols);

    let sumwt_for = |pol: usize, term: usize| -> f64 {
        let source = match plan.basis() {
            Basis::Taylor { .. } => SumwtSource::Plane(0),
            Basis::Constant | Basis::ChannelLocal { .. } => plan.polarization().sumwt_source(pol),
        };
        source.sumwt(|g| store.sumwt_at(g, term))
    };

    let convert_slot = |t_slot: usize, mode: Mode, pol: usize| -> Array2<f32> {
        let mut buf = vec![0.0_f32; cells];
        for gpol in 0..gpols {
            let coeff = match mode {
                Mode::Data => plan.polarization().to_requested(pol, gpol),
                Mode::Psf | Mode::Weight => plan.polarization().to_requested_psf(pol, gpol),
            };
            if coeff.re == 0.0 && coeff.im == 0.0 {
                continue;
            }
            let src = &sky_accum[(t_slot * gpols + gpol) * cells..][..cells];
            for i in 0..cells {
                let v = (coeff * src[i]).re * corr[i];
                buf[i] += v as f32;
            }
        }
        Array2::from_shape_vec((ny, nx), buf).expect("normal image shape matches [ny, nx]")
    };

    for term in 0..data_terms {
        for pol in 0..req_pols {
            data_imgs.push(convert_slot(term, Mode::Data, pol));
            sumwt.push(sumwt_for(pol, term));
        }
    }
    for term in 0..psf_terms {
        for pol in 0..req_pols {
            psf_imgs.push(convert_slot(data_terms + term, Mode::Psf, pol));
            sumwt.push(sumwt_for(pol, term));
        }
    }

    Ok(NormalImages {
        first_plane: 0,
        pols: req_pols,
        data_terms,
        psf_terms,
        planes: vec![NormalPlane {
            data: data_imgs,
            psf: psf_imgs,
            weight: Vec::new(),
            sumwt,
        }],
    })
}

/// Expand plane 0 of `model` with `prescale` into `f32` grid-polarization
/// planes (`[gpol][term][y][x]`): real `f32` when `plan.is_real_sky()`, or
/// complex `Complex32` otherwise.
///
/// # Errors
///
/// Returns [`OperatorError::ModelShape`] if `model` lacks plane 0 or has
/// mismatched shapes.
pub fn expand_model_to_grid_pols_f32(
    plan: &WStackPlan,
    model: &ModelImages,
    prescale: ModelPrescale<'_>,
) -> Result<(Vec<f32>, Vec<Complex32>), OperatorError> {
    let gpols = plan.polarization().grid_pols();
    let Some(plane) = model.planes.first() else {
        return Err(OperatorError::ModelShape {
            reason: "W-stacking model requires plane 0",
        });
    };
    let prescale_plane = plane_prescale(prescale, 0, gpols);
    let expanded = expand_model_to_grid_pols(plan, plane, prescale_plane)?;
    if plan.polarization().is_hermitian_real() {
        let real = expanded.into_iter().map(|c| c.re as f32).collect();
        Ok((real, Vec::new()))
    } else {
        let cplx = expanded
            .into_iter()
            .map(|c| Complex32::new(c.re as f32, c.im as f32))
            .collect();
        Ok((Vec::new(), cplx))
    }
}

/// Apply image de-apodization (`corr_x * corr_y * corr_w`) and polarization
/// conversion to `f32` sky accumulators produced by a GPU W-stacker.
///
/// When `plan.polarization().is_hermitian_real()`, `sky_real` holds
/// `total_terms * gpols * img_cells` real `f32` values (and `sky_cplx` is
/// ignored); otherwise `sky_cplx` holds `total_terms * gpols * img_cells`
/// complex `Complex32` values.
///
/// # Errors
///
/// Returns [`OperatorError::ModelShape`] if accumulator slice length mismatches.
pub fn finalize_normal_images_f32(
    plan: &WStackPlan,
    store: &WStackSampleStore,
    modes: ModeSet,
    sky_real: &[f32],
    sky_cplx: &[Complex32],
) -> Result<NormalImages, OperatorError> {
    let [nx, ny] = plan.geometry().image().shape;
    let cells = nx * ny;
    let gpols = plan.polarization().grid_pols();
    let req_pols = plan.polarization().requested().len();
    let data_terms = if modes.data {
        plan.basis().data_terms()
    } else {
        0
    };
    let psf_terms = if modes.psf {
        plan.basis().psf_terms()
    } else {
        0
    };
    let total_terms = data_terms + psf_terms;
    let real_sky = plan.polarization().is_hermitian_real();
    let expected = total_terms * gpols * cells;
    if (real_sky && sky_real.len() != expected) || (!real_sky && sky_cplx.len() != expected) {
        return Err(OperatorError::ModelShape {
            reason: "W-stacking f32 sky accumulator length mismatch",
        });
    }
    let (_, corr) = precompute_pixel_geom(plan);

    let sumwt_for = |pol: usize, term: usize| -> f64 {
        let source = match plan.basis() {
            Basis::Taylor { .. } => SumwtSource::Plane(0),
            Basis::Constant | Basis::ChannelLocal { .. } => plan.polarization().sumwt_source(pol),
        };
        source.sumwt(|g| store.sumwt_at(g, term))
    };

    let convert_slot = |t_slot: usize, mode: Mode, pol: usize| -> Array2<f32> {
        let mut buf = vec![0.0_f32; cells];
        for gpol in 0..gpols {
            let coeff = match mode {
                Mode::Data => plan.polarization().to_requested(pol, gpol),
                Mode::Psf | Mode::Weight => plan.polarization().to_requested_psf(pol, gpol),
            };
            if coeff.re == 0.0 && coeff.im == 0.0 {
                continue;
            }
            let base = (t_slot * gpols + gpol) * cells;
            if real_sky {
                let src = &sky_real[base..base + cells];
                for i in 0..cells {
                    buf[i] += (coeff.re * f64::from(src[i]) * corr[i]) as f32;
                }
            } else {
                let src = &sky_cplx[base..base + cells];
                for i in 0..cells {
                    let s = Complex64::new(f64::from(src[i].re), f64::from(src[i].im));
                    buf[i] += ((coeff * s).re * corr[i]) as f32;
                }
            }
        }
        Array2::from_shape_vec((ny, nx), buf).expect("normal image shape matches [ny, nx]")
    };

    let mut data_imgs = Vec::with_capacity(data_terms * req_pols);
    let mut psf_imgs = Vec::with_capacity(psf_terms * req_pols);
    let mut sumwt = Vec::with_capacity(total_terms * req_pols);
    for term in 0..data_terms {
        for pol in 0..req_pols {
            data_imgs.push(convert_slot(term, Mode::Data, pol));
            sumwt.push(sumwt_for(pol, term));
        }
    }
    for term in 0..psf_terms {
        for pol in 0..req_pols {
            psf_imgs.push(convert_slot(data_terms + term, Mode::Psf, pol));
            sumwt.push(sumwt_for(pol, term));
        }
    }

    Ok(NormalImages {
        first_plane: 0,
        pols: req_pols,
        data_terms,
        psf_terms,
        planes: vec![NormalPlane {
            data: data_imgs,
            psf: psf_imgs,
            weight: Vec::new(),
            sumwt,
        }],
    })
}

/// Linearly accumulate `src` (`NormalImages` from one streaming chunk) into
/// `dst`, summing both pixel arrays and `sumwt` weights.
pub fn accumulate_normal_images(dst: &mut NormalImages, src: &NormalImages) {
    debug_assert_eq!(dst.planes.len(), src.planes.len());
    for (dp, sp) in dst.planes.iter_mut().zip(&src.planes) {
        for (da, sa) in dp.data.iter_mut().zip(&sp.data) {
            *da += sa;
        }
        for (da, sa) in dp.psf.iter_mut().zip(&sp.psf) {
            *da += sa;
        }
        for (dw, sw) in dp.sumwt.iter_mut().zip(&sp.sumwt) {
            *dw += *sw;
        }
    }
}
