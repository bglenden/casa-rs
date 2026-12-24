// SPDX-License-Identifier: LGPL-3.0-or-later
//! Apple Silicon Metal widefield W-stacking (`wgridder`) executor implementing
//! [`casa_imaging_operator::DeviceWStacker`]: fused 4-step Stockham 2D `f32`
//! FFT + `24×24` threadgroup-tiled ES gridding/degridding streaming one
//! `w`-layer at a time.

mod fft2d;
mod grid;

use std::sync::OnceLock;
use std::time::Instant;

use casa_imaging_operator::{
    DEVICE_STAGE_TIMING, DeviceWStacker, ModeSet, ModelImages, ModelPrescale, NormalImages,
    OperatorError, WStackBucket, WStackCpuFft, WStackPlan, WStackSampleStore,
    expand_model_to_grid_pols_f32, finalize_normal_images_f32,
};
use num_complex::Complex32;
use objc2_foundation::NSString;
use objc2_metal::{MTLCompileOptions, MTLDevice, MTLLanguageVersion, MTLLibrary};

use crate::device::{Buffer, Device, Pipeline, build_pipeline_for_device};
use crate::wstack_budget::wstack_terms_per_batch;

use fft2d::{
    Fft2dParamsGpu, base_fft_params, encode_forward_2d, encode_inverse_2d,
    run_forward_cpu_fft_fallback, run_inverse_cpu_fft_fallback, run_single_cmd,
};
use grid::{
    LayerStager, dispatch_clear_grid, dispatch_degrid_batch, dispatch_grid_batch,
    layer_active_samples, make_grid_params,
};

const WSTACK_SHADER_SOURCE: &str = concat!(
    include_str!("../kernels/fft2d.metal"),
    "\n",
    include_str!("../kernels/wstack.metal"),
);

/// Process-singleton compiled pipelines for W-stacking Metal shaders, compiled
/// lazily on first widefield W-stacking run.
pub(crate) struct WStackPipelines {
    pub fft_fwd_x1: Pipeline,
    pub fft_fwd_x2: Pipeline,
    pub fft_fwd_y1: Pipeline,
    pub fft_fwd_y2: Pipeline,
    pub fft_inv_y1: Pipeline,
    pub fft_inv_y2: Pipeline,
    pub fft_inv_x1: Pipeline,
    pub fft_inv_x2_screen: Pipeline,
    pub prep_screen_full: Pipeline,
    pub accum_screen_full: Pipeline,
    pub clear_grid: Pipeline,
    pub degrid_tg: Pipeline,
    pub grid_tg: Pipeline,
}

fn wstack_pipelines(device: &'static Device) -> &'static WStackPipelines {
    static PIPES: OnceLock<WStackPipelines> = OnceLock::new();
    PIPES.get_or_init(|| {
        objc2::rc::autoreleasepool(|_| {
            let options = MTLCompileOptions::new();
            if options.languageVersion() < MTLLanguageVersion::Version3_0 {
                options.setLanguageVersion(MTLLanguageVersion::Version3_0);
            }
            #[allow(deprecated, reason = "setMathMode requires macOS 15")]
            options.setFastMathEnabled(false);
            let library = device
                .device
                .newLibraryWithSource_options_error(
                    &NSString::from_str(WSTACK_SHADER_SOURCE),
                    Some(&options),
                )
                .unwrap_or_else(|error| {
                    panic!("bundled W-stacking Metal kernels must compile: {error}")
                });
            let load = |name: &str| {
                let func = library
                    .newFunctionWithName(&NSString::from_str(name))
                    .unwrap_or_else(|| panic!("W-stacking Metal kernel missing: {name}"));
                build_pipeline_for_device(&device.device, name, &func)
            };
            WStackPipelines {
                fft_fwd_x1: load("fft2d_fwd_x1_screen"),
                fft_fwd_x2: load("fft2d_fwd_x2"),
                fft_fwd_y1: load("fft2d_fwd_y1"),
                fft_fwd_y2: load("fft2d_fwd_y2"),
                fft_inv_y1: load("fft2d_inv_y1"),
                fft_inv_y2: load("fft2d_inv_y2"),
                fft_inv_x1: load("fft2d_inv_x1"),
                fft_inv_x2_screen: load("fft2d_inv_x2_screen"),
                prep_screen_full: load("wstack_prep_screen_full"),
                accum_screen_full: load("wstack_accum_screen_full"),
                clear_grid: load("wstack_clear_grid"),
                degrid_tg: load("wstack_degrid_tg"),
                grid_tg: load("wstack_grid_tg"),
            }
        })
    })
}

/// Apple Silicon Metal widefield W-stacking (`wgridder`) executor.
///
/// Allocates streaming 1-layer GPU buffers for its lifetime and frees all GPU
/// buffers cleanly on drop before minor cycles execute.
pub struct MetalWStacker {
    device: &'static Device,
    pipes: &'static WStackPipelines,
    plan: WStackPlan,
    fft_params: Fft2dParamsGpu,
    gpu_fft_enabled: bool,
    cpu_fft_fallback: Option<WStackCpuFft>,
    fft_threads: usize,
    stage_timing: bool,
    corr_x: Buffer,
    corr_y: Buffer,
    corr_w_lut: Buffer,
    layer_grids: Buffer,
    layer_grid_terms: usize,
    fft_tmp: Buffer,
    dummy_buf: Buffer,
    stager: LayerStager,
}

impl MetalWStacker {
    /// Construct a Metal W-stacker for `plan`, allocating 1-layer streaming
    /// scratch buffers and lazily compiling W-stacking Metal pipelines.
    ///
    /// # Errors
    ///
    /// Returns [`OperatorError::Device`] when no qualifying Metal device is
    /// available or buffer allocation fails.
    pub fn new(
        plan: WStackPlan,
        fft_threads: usize,
        stage_timing: bool,
    ) -> Result<Self, OperatorError> {
        let device = Device::shared()?;
        let pipes = wstack_pipelines(device);
        let (fft_params, gpu_fft_enabled) = base_fft_params(&plan);
        let grid_cells = plan.geometry().cells();
        let gpols = plan.polarization().grid_pols();

        let init_terms = wstack_terms_per_batch(&plan, ModeSet::DATA);
        let mut corr_x = device.buffer(plan.corr_x().len() * size_of::<f32>())?;
        for (dst, &src) in corr_x
            .slice_mut::<f32>(plan.corr_x().len())
            .iter_mut()
            .zip(plan.corr_x())
        {
            *dst = src as f32;
        }
        let mut corr_y = device.buffer(plan.corr_y().len() * size_of::<f32>())?;
        for (dst, &src) in corr_y
            .slice_mut::<f32>(plan.corr_y().len())
            .iter_mut()
            .zip(plan.corr_y())
        {
            *dst = src as f32;
        }
        let mut corr_w_lut = device.buffer(plan.corr_w_lut().len() * size_of::<f32>())?;
        for (dst, &src) in corr_w_lut
            .slice_mut::<f32>(plan.corr_w_lut().len())
            .iter_mut()
            .zip(plan.corr_w_lut())
        {
            *dst = src as f32;
        }

        let layer_grids = device.buffer(init_terms * grid_cells * size_of::<Complex32>())?;
        let fft_tmp = if gpu_fft_enabled {
            device.buffer(grid_cells * size_of::<Complex32>())?
        } else {
            device.buffer(16)?
        };
        let dummy_buf = device.buffer(16)?;
        let stager = LayerStager::new(device, gpols)?;

        let cpu_fft_fallback = if gpu_fft_enabled {
            None
        } else {
            Some(WStackCpuFft::new(
                plan.geometry().grid_shape(),
                fft_threads,
            )?)
        };

        Ok(Self {
            device,
            pipes,
            plan,
            fft_params,
            gpu_fft_enabled,
            cpu_fft_fallback,
            fft_threads,
            stage_timing,
            corr_x,
            corr_y,
            corr_w_lut,
            layer_grids,
            layer_grid_terms: init_terms,
            fft_tmp,
            dummy_buf,
            stager,
        })
    }

    /// Whether the Metal 4-step Stockham 2D FFT path is active (`false` means
    /// smooth CPU-FFTW fallback for non-2-3-5 grid sizes).
    #[must_use]
    pub const fn uses_gpu_fft(&self) -> bool {
        self.gpu_fft_enabled
    }

    /// Force CPU-FFTW fallback even on smooth 2-3-5 sizes (for testing fallback
    /// parity against the GPU 4-step 2D FFT path).
    ///
    /// # Errors
    ///
    /// Returns [`OperatorError::Fft`] on FFTW planning failure.
    pub fn force_cpu_fft_fallback(&mut self) -> Result<(), OperatorError> {
        if self.cpu_fft_fallback.is_none() {
            self.cpu_fft_fallback = Some(WStackCpuFft::new(
                self.plan.geometry().grid_shape(),
                self.fft_threads,
            )?);
        }
        self.gpu_fft_enabled = false;
        Ok(())
    }

    fn ensure_layer_grid_terms(&mut self, needed: usize) -> Result<(), OperatorError> {
        let grid_cells = self.plan.geometry().cells();
        if needed > self.layer_grid_terms {
            self.layer_grids = self
                .device
                .buffer(needed * grid_cells * size_of::<Complex32>())?;
            self.layer_grid_terms = needed;
        }
        if self.gpu_fft_enabled {
            let needed_tmp = grid_cells * size_of::<Complex32>();
            if self.fft_tmp.bytes < needed_tmp {
                self.fft_tmp = self.device.buffer(needed_tmp)?;
            }
        }
        Ok(())
    }

    fn run_predict_into_buffer(
        &mut self,
        store: &WStackSampleStore,
        model: &ModelImages,
        prescale: ModelPrescale<'_>,
    ) -> Result<Buffer, OperatorError> {
        let t0 = Instant::now();
        let gpols = self.plan.polarization().grid_pols();
        let data_terms = self.plan.basis().data_terms();
        let real_sky = self.plan.polarization().is_hermitian_real();
        let [img_nx, img_ny] = self.plan.geometry().image().shape;
        let img_cells = img_nx * img_ny;
        let grid_cells = self.plan.geometry().cells();
        let [ntx, _] = self.plan.tile_grid_dims();

        let (m_real_vec, m_cplx_vec) = expand_model_to_grid_pols_f32(&self.plan, model, prescale)?;
        let model_buf = if real_sky {
            let mut b = self.device.buffer(m_real_vec.len() * size_of::<f32>())?;
            b.slice_mut::<f32>(m_real_vec.len())
                .copy_from_slice(&m_real_vec);
            b
        } else {
            let mut b = self
                .device
                .buffer(m_cplx_vec.len() * size_of::<Complex32>())?;
            b.slice_mut::<Complex32>(m_cplx_vec.len())
                .copy_from_slice(&m_cplx_vec);
            b
        };

        let pred_len = store.total_samples() * gpols;
        let pred_buf = self
            .device
            .buffer((pred_len * size_of::<Complex32>()).max(16))?;
        if store.is_empty() {
            return Ok(pred_buf);
        }

        let batch_cap = wstack_terms_per_batch(&self.plan, ModeSet::DATA);
        self.ensure_layer_grid_terms(batch_cap)?;
        let model_elem_bytes = if real_sky {
            size_of::<f32>()
        } else {
            size_of::<Complex32>()
        };
        let (model_real_ref, model_cplx_ref) = if real_sky {
            (&model_buf, &self.dummy_buf)
        } else {
            (&self.dummy_buf, &model_buf)
        };

        let mut fft_ms = 0.0_f64;
        let mut degrid_ms = 0.0_f64;

        for k in 0..self.plan.n_w() {
            if layer_active_samples(store, k) == 0 {
                continue;
            }
            let mut fft_p = self.fft_params;
            fft_p.wk = self.plan.layer_w(k) as f32;
            let active_buckets = &store.buckets()[store.layer_bucket_range(k)];

            for gpol in 0..gpols {
                let mut t_start = 0_usize;
                while t_start < data_terms {
                    let t_count = (data_terms - t_start).min(batch_cap);
                    let tf = Instant::now();
                    if self.gpu_fft_enabled {
                        run_single_cmd(self.device, |encoder| {
                            for t in 0..t_count {
                                let m_off = ((gpol * data_terms + t_start + t) * img_cells)
                                    * model_elem_bytes;
                                let g_off = t * grid_cells * size_of::<Complex32>();
                                encode_forward_2d(
                                    encoder,
                                    self.pipes,
                                    &fft_p,
                                    model_real_ref,
                                    model_cplx_ref,
                                    m_off,
                                    &self.corr_x,
                                    &self.corr_y,
                                    &self.corr_w_lut,
                                    &self.fft_tmp,
                                    &self.layer_grids,
                                    g_off,
                                );
                            }
                        })?;
                    } else {
                        let cpu_fft = self
                            .cpu_fft_fallback
                            .as_mut()
                            .expect("cpu fft initialized when gpu_fft_enabled is false");
                        for t in 0..t_count {
                            let m_off =
                                ((gpol * data_terms + t_start + t) * img_cells) * model_elem_bytes;
                            run_forward_cpu_fft_fallback(
                                self.device,
                                self.pipes,
                                cpu_fft,
                                &fft_p,
                                model_real_ref,
                                model_cplx_ref,
                                m_off,
                                &self.corr_x,
                                &self.corr_y,
                                &self.corr_w_lut,
                                &mut self.layer_grids,
                                t * grid_cells,
                                grid_cells,
                            )?;
                        }
                    }
                    fft_ms += tf.elapsed().as_secs_f64() * 1000.0;

                    let td = Instant::now();
                    let plan_ref = &self.plan;
                    let device = self.device;
                    let pipes = self.pipes;
                    let layer_grids = &self.layer_grids;
                    self.stager.for_each_staged_batch(
                        device,
                        active_buckets,
                        ntx,
                        |sample_buf, _extra_buf, work_buf, work_count| {
                            let gp = make_grid_params(
                                plan_ref, k, gpol, t_start, t_count, false, false, work_count,
                            );
                            dispatch_degrid_batch(
                                device,
                                pipes,
                                &gp,
                                layer_grids,
                                sample_buf,
                                work_buf,
                                &pred_buf,
                            )
                        },
                    )?;
                    degrid_ms += td.elapsed().as_secs_f64() * 1000.0;
                    t_start += t_count;
                }
            }
        }

        if self.stage_timing {
            tracing::info!(
                target: DEVICE_STAGE_TIMING,
                layers = self.plan.n_w(),
                samples = store.total_samples(),
                gpu_fft = self.gpu_fft_enabled,
                fft_ms = format_args!("{fft_ms:.1}"),
                degrid_ms = format_args!("{degrid_ms:.1}"),
                total_ms = format_args!("{:.1}", t0.elapsed().as_secs_f64() * 1000.0),
                "wstack_metal predict"
            );
        }
        Ok(pred_buf)
    }

    #[allow(clippy::too_many_arguments)]
    fn grid_and_fft_term_batch(
        &mut self,
        k: usize,
        gpol: usize,
        slot_base: usize,
        t_start: usize,
        t_count: usize,
        mode_psf: bool,
        subtract_pred: bool,
        active_buckets: &[WStackBucket],
        pred_buf_opt: Option<&Buffer>,
        sky_buf: &Buffer,
        fft_p: &Fft2dParamsGpu,
        grid_ms: &mut f64,
        fft_ms: &mut f64,
    ) -> Result<(), OperatorError> {
        let gpols = self.plan.polarization().grid_pols();
        let real_sky = self.plan.polarization().is_hermitian_real();
        let [img_nx, img_ny] = self.plan.geometry().image().shape;
        let img_cells = img_nx * img_ny;
        let grid_cells = self.plan.geometry().cells();
        let [ntx, _] = self.plan.tile_grid_dims();
        let sky_elem_bytes = if real_sky {
            size_of::<f32>()
        } else {
            size_of::<Complex32>()
        };
        let (sky_real_ref, sky_cplx_ref) = if real_sky {
            (sky_buf, &self.dummy_buf)
        } else {
            (&self.dummy_buf, sky_buf)
        };
        let pred_buf_ref = pred_buf_opt.unwrap_or(&self.dummy_buf);

        let tg = Instant::now();
        let base_gp = make_grid_params(
            &self.plan,
            k,
            gpol,
            t_start,
            t_count,
            mode_psf,
            subtract_pred,
            0,
        );
        dispatch_clear_grid(self.device, self.pipes, &base_gp, &self.layer_grids)?;

        let plan_ref = &self.plan;
        let device = self.device;
        let pipes = self.pipes;
        let layer_grids = &self.layer_grids;
        self.stager.for_each_staged_batch(
            device,
            active_buckets,
            ntx,
            |sample_buf, extra_buf, work_buf, work_count| {
                let gp = make_grid_params(
                    plan_ref,
                    k,
                    gpol,
                    t_start,
                    t_count,
                    mode_psf,
                    subtract_pred,
                    work_count,
                );
                dispatch_grid_batch(
                    device,
                    pipes,
                    &gp,
                    sample_buf,
                    extra_buf,
                    work_buf,
                    pred_buf_ref,
                    layer_grids,
                )
            },
        )?;
        *grid_ms += tg.elapsed().as_secs_f64() * 1000.0;

        let tf = Instant::now();
        if self.gpu_fft_enabled {
            run_single_cmd(self.device, |encoder| {
                for t in 0..t_count {
                    let g_off = t * grid_cells * size_of::<Complex32>();
                    let s_off =
                        (((slot_base + t_start + t) * gpols + gpol) * img_cells) * sky_elem_bytes;
                    encode_inverse_2d(
                        encoder,
                        self.pipes,
                        fft_p,
                        &self.layer_grids,
                        g_off,
                        &self.fft_tmp,
                        sky_real_ref,
                        sky_cplx_ref,
                        s_off,
                    );
                }
            })?;
        } else {
            let cpu_fft = self
                .cpu_fft_fallback
                .as_mut()
                .expect("cpu fft initialized when gpu_fft_enabled is false");
            for t in 0..t_count {
                let s_off =
                    (((slot_base + t_start + t) * gpols + gpol) * img_cells) * sky_elem_bytes;
                run_inverse_cpu_fft_fallback(
                    self.device,
                    self.pipes,
                    cpu_fft,
                    fft_p,
                    &mut self.layer_grids,
                    t * grid_cells,
                    grid_cells,
                    sky_real_ref,
                    sky_cplx_ref,
                    s_off,
                )?;
            }
        }
        *fft_ms += tf.elapsed().as_secs_f64() * 1000.0;
        Ok(())
    }

    fn run_grid_adjoint(
        &mut self,
        store: &WStackSampleStore,
        modes: ModeSet,
        pred_buf_opt: Option<&Buffer>,
    ) -> Result<NormalImages, OperatorError> {
        let t0 = Instant::now();
        let gpols = self.plan.polarization().grid_pols();
        let real_sky = self.plan.polarization().is_hermitian_real();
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
        let sky_elems = total_terms * gpols * img_nx * img_ny;
        let sky_elem_bytes = if real_sky {
            size_of::<f32>()
        } else {
            size_of::<Complex32>()
        };
        let sky_buf = self.device.buffer((sky_elems * sky_elem_bytes).max(16))?;

        let mut grid_ms = 0.0_f64;
        let mut fft_ms = 0.0_f64;

        if !store.is_empty() && total_terms > 0 {
            let batch_cap = wstack_terms_per_batch(&self.plan, modes);
            self.ensure_layer_grid_terms(batch_cap)?;
            let subtract_pred = pred_buf_opt.is_some();
            let mode_passes: [(bool, usize, usize); 2] =
                [(false, 0, data_terms), (true, data_terms, psf_terms)];

            for k in 0..self.plan.n_w() {
                if layer_active_samples(store, k) == 0 {
                    continue;
                }
                let mut fft_p = self.fft_params;
                fft_p.wk = self.plan.layer_w(k) as f32;
                let active_buckets = &store.buckets()[store.layer_bucket_range(k)];

                for &(mode_psf, slot_base, mode_terms) in &mode_passes {
                    if mode_terms == 0 {
                        continue;
                    }
                    for gpol in 0..gpols {
                        let mut t_start = 0_usize;
                        while t_start < mode_terms {
                            let t_count = (mode_terms - t_start).min(batch_cap);
                            self.grid_and_fft_term_batch(
                                k,
                                gpol,
                                slot_base,
                                t_start,
                                t_count,
                                mode_psf,
                                !mode_psf && subtract_pred,
                                active_buckets,
                                pred_buf_opt,
                                &sky_buf,
                                &fft_p,
                                &mut grid_ms,
                                &mut fft_ms,
                            )?;
                            t_start += t_count;
                        }
                    }
                }
            }
        }

        if self.stage_timing {
            tracing::info!(
                target: DEVICE_STAGE_TIMING,
                layers = self.plan.n_w(),
                samples = store.total_samples(),
                data = modes.data,
                psf = modes.psf,
                residual = pred_buf_opt.is_some(),
                gpu_fft = self.gpu_fft_enabled,
                grid_ms = format_args!("{grid_ms:.1}"),
                fft_ms = format_args!("{fft_ms:.1}"),
                total_ms = format_args!("{:.1}", t0.elapsed().as_secs_f64() * 1000.0),
                "wstack_metal adjoint"
            );
        }

        if real_sky {
            finalize_normal_images_f32(
                &self.plan,
                store,
                modes,
                sky_buf.slice::<f32>(sky_elems),
                &[],
            )
        } else {
            finalize_normal_images_f32(
                &self.plan,
                store,
                modes,
                &[],
                sky_buf.slice::<Complex32>(sky_elems),
            )
        }
    }
}

impl DeviceWStacker for MetalWStacker {
    fn grid_data_psf(
        &mut self,
        store: &WStackSampleStore,
        modes: ModeSet,
    ) -> Result<NormalImages, OperatorError> {
        self.run_grid_adjoint(store, modes, None)
    }

    fn predict_shifted(
        &mut self,
        store: &WStackSampleStore,
        model: &ModelImages,
        prescale: ModelPrescale<'_>,
    ) -> Result<Vec<Complex32>, OperatorError> {
        let pred_buf = self.run_predict_into_buffer(store, model, prescale)?;
        let len = store.total_samples() * self.plan.polarization().grid_pols();
        Ok(pred_buf.slice::<Complex32>(len).to_vec())
    }

    fn predict_and_grid_residual(
        &mut self,
        store: &WStackSampleStore,
        model: &ModelImages,
        prescale: ModelPrescale<'_>,
        modes: ModeSet,
        return_predictions: bool,
    ) -> Result<(NormalImages, Option<Vec<Complex32>>), OperatorError> {
        let pred_buf = self.run_predict_into_buffer(store, model, prescale)?;
        let images = self.run_grid_adjoint(store, modes, Some(&pred_buf))?;
        let preds = if return_predictions {
            // Release streaming layer grids + FFT scratch before allocating the
            // host copy of `pred_buf` so peak memory never overlaps both.
            self.layer_grids = self.device.buffer(16)?;
            self.layer_grid_terms = 0;
            self.fft_tmp = self.device.buffer(16)?;
            let len = store.total_samples() * self.plan.polarization().grid_pols();
            Some(pred_buf.slice::<Complex32>(len).to_vec())
        } else {
            None
        };
        Ok((images, preds))
    }

    fn device_bytes(&self) -> u64 {
        (self.corr_x.bytes
            + self.corr_y.bytes
            + self.corr_w_lut.bytes
            + self.layer_grids.bytes
            + self.fft_tmp.bytes
            + self.dummy_buf.bytes) as u64
            + self.stager.device_bytes()
    }
}
