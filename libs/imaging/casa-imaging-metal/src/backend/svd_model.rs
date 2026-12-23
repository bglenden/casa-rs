// SPDX-License-Identifier: LGPL-3.0-or-later
//! Once-per-model-generation `M = 22` separable Spheroidal pre-convolution
//! (`pre_convolve_svd22_model`) backing coalesced single-cell forward model
//! gathers in `residual_svd22` and `predict_and_grid_residual_svd22`.

use std::sync::{Arc, PoisonError};

use casa_imaging_operator::{DeviceFailure, OperatorError, SPHEROIDAL_SUPPORT};
use objc2_metal::{
    MTLCommandBuffer, MTLCommandBufferStatus, MTLCommandEncoder, MTLCommandQueue,
    MTLComputeCommandEncoder, MTLDevice, MTLSize,
};

use super::fixed::ModelCopy;
use super::state::Command;
use super::svd_grid::SVD22_MODES;
use super::{Kernel, MetalBackend};
use crate::device::Buffer;
use crate::records::Params;
use crate::svd_budget::SVD22_MODEL_MAX_GRID_Z;

const TAPS: u32 = SPHEROIDAL_SUPPORT as u32;
/// Output tile dimensions of `pre_convolve_svd22_model` in `kernels.metal`.
const PRECONV_TILE_W: u32 = 32;
const PRECONV_TILE_H: u32 = 32;
const PRECONV_TG_THREADS: usize = 64;

/// Matches `struct SvdModelParams` in `kernels.metal` (`24 B`).
#[repr(C)]
#[derive(Clone, Copy)]
struct SvdModelParams {
    model_cells: u64,
    nx: u32,
    ny: u32,
    ncomp: u32,
    planes: u32,
}

const _: () = assert!(size_of::<SvdModelParams>() == 24);

/// Pre-convolved `[plane, y, x, gpol * model_terms + term, 22]` `float2` model
/// copy cached lazily inside [`ModelCopy`] and dropped with its
/// [`casa_imaging_operator::PreparedModelGrids`].
pub(super) struct SvdModelCopy {
    pub(super) buffer: Buffer,
    pub(super) shape: [u32; 2],
    pub(super) terms: u32,
    pub(super) planes: u32,
}

/// Cached lazy result on [`ModelCopy`], distinguishing clean preflight budget
/// skips from sticky runtime GPU failures (`docs/architecture.md` Rule 3).
pub(super) enum SvdModelCache {
    Ready(Arc<SvdModelCopy>),
    Skipped,
    Failed(OperatorError),
}

/// Exact device bytes required for a pre-convolved `M = 22` `float2` model:
/// `planes * nx * ny * (gpols * model_terms) * 22 * sizeof(float2)`.
pub(super) fn svd22_model_bytes_for(
    planes: u32,
    shape: [u32; 2],
    gpols: u32,
    model_terms: u32,
) -> Option<u64> {
    let cells = u64::from(shape[0]).checked_mul(u64::from(shape[1]))?;
    let ncomp = u64::from(gpols).checked_mul(u64::from(model_terms))?;
    u64::from(planes)
        .checked_mul(cells)?
        .checked_mul(ncomp)?
        .checked_mul(SVD22_MODES as u64)?
        .checked_mul(size_of::<[f32; 2]>() as u64)
}

impl MetalBackend {
    /// Return (building once per [`ModelCopy`] generation on the shared queue)
    /// the pre-convolved `M = 22` forward model for `residual_svd22` /
    /// `predict_and_grid_residual_svd22`.
    ///
    /// Clean preflight ineligibility or budget declines return `Ok(None)`; any
    /// runtime device allocation, command encoding, or GPU execution error
    /// propagates as `Err(OperatorError)` without storing `Ready` or falling
    /// back silently.
    pub(super) fn ensure_svd_model(
        &mut self,
        kernel: Kernel,
        model: &ModelCopy,
        params: &Params,
        active_svd_grid_bytes: u64,
    ) -> Result<Option<Arc<SvdModelCopy>>, OperatorError> {
        if !self.kernels.is_canonical_spheroidal()
            || !model.is_full_grid
            || !matches!(
                kernel,
                Kernel::Residual | Kernel::PredictAndGridResidual | Kernel::LinearCubeResidual
            )
            || params.gpols != 4
            || params.model_terms == 0
            || params.model_terms != params.term_count
            || params.model_shape[0] < TAPS
            || params.model_shape[1] < TAPS
        {
            return Ok(None);
        }
        let Some(ncomp) = params.gpols.checked_mul(params.model_terms) else {
            return Ok(None);
        };
        let Some(model_cells) = usize::try_from(params.model_shape[0])
            .ok()
            .and_then(|w| usize::try_from(params.model_shape[1]).ok()?.checked_mul(w))
        else {
            return Ok(None);
        };
        let Some(per_plane) = model_cells.checked_mul(ncomp as usize) else {
            return Ok(None);
        };
        if per_plane == 0 || !model.cell_count.is_multiple_of(per_plane) {
            return Ok(None);
        }
        let Ok(planes) = u32::try_from(model.cell_count / per_plane) else {
            return Ok(None);
        };
        let Some(slices_z) = planes
            .checked_mul(ncomp)
            .and_then(|v| usize::try_from(v).ok())
        else {
            return Ok(None);
        };
        if planes == 0 || slices_z > SVD22_MODEL_MAX_GRID_Z {
            return Ok(None);
        }
        let model_ptr = std::ptr::from_ref(model) as usize;
        if self.svd_model_declined_for == Some(model_ptr) {
            return Ok(None);
        }
        let mut cache = model
            .svd_model
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(cached) = cache.as_ref() {
            return match cached {
                SvdModelCache::Ready(m)
                    if m.shape == params.model_shape
                        && m.terms == params.model_terms
                        && m.planes == planes =>
                {
                    self.active_svd_model_bytes =
                        self.active_svd_model_bytes.max(m.buffer.bytes as u64);
                    Ok(Some(Arc::clone(m)))
                }
                SvdModelCache::Ready(_) | SvdModelCache::Skipped => Ok(None),
                SvdModelCache::Failed(err) => Err(err.clone()),
            };
        }
        let Some(bytes) =
            svd22_model_bytes_for(planes, params.model_shape, params.gpols, params.model_terms)
        else {
            *cache = Some(SvdModelCache::Skipped);
            return Ok(None);
        };
        let working_set = self.device.device.recommendedMaxWorkingSetSize();
        let allocated = self.device.device.currentAllocatedSize() as u64;
        let max_buf = self.device.device.maxBufferLength() as u64;
        let over_ws = working_set > 0 && allocated.saturating_add(bytes) > (working_set * 3) / 4;
        let over_admitted = self
            .svd_budget
            .is_some_and(|budget| active_svd_grid_bytes.saturating_add(bytes) > budget);
        let model_cap = self.device.capabilities.svd_memory_caps().model_cap;
        if bytes > model_cap || bytes > max_buf || over_ws || over_admitted {
            tracing::info!(
                planes,
                model_shape = ?params.model_shape,
                model_terms = params.model_terms,
                bytes,
                allocated,
                working_set,
                max_buf,
                admitted_svd_budget = self.svd_budget,
                active_svd_grid_bytes,
                reason = if over_admitted {
                    "admitted_budget"
                } else {
                    "memory_budget"
                },
                "metal svd22 model preconv skipped"
            );
            if over_admitted {
                // Keep the skip local to this backend so another backend with
                // a larger admitted budget sharing `model` may still build it.
                self.svd_model_declined_for = Some(model_ptr);
            } else {
                *cache = Some(SvdModelCache::Skipped);
            }
            return Ok(None);
        }
        let out_buf = match self.device.buffer(bytes as usize) {
            Ok(buf) => buf,
            Err(err) => {
                *cache = Some(SvdModelCache::Failed(err.clone()));
                return Err(err);
            }
        };
        let (table_buf, _) = match self.device.svd_tables() {
            Ok(tables) => tables,
            Err(err) => {
                *cache = Some(SvdModelCache::Failed(err.clone()));
                return Err(err);
            }
        };
        let cmd = match self.encode_svd_model_preconv(
            &out_buf,
            &model.buffer,
            table_buf,
            planes,
            params.model_shape,
            ncomp,
        ) {
            Ok(cmd) => cmd,
            Err(err) => {
                *cache = Some(SvdModelCache::Failed(err.clone()));
                return Err(err);
            }
        };
        // Verify preconvolution completed cleanly once per model generation
        // before publishing `Ready` to any dispatch or reader.
        let started = std::time::Instant::now();
        cmd.wait_until_completed();
        self.usage.wait += started.elapsed();
        if self.stage_timing {
            self.usage.completed(&cmd.0, false);
        }
        if cmd.0.status() == MTLCommandBufferStatus::Error {
            let code = cmd.0.error().map_or(-1, |e| e.code() as i64);
            let err = OperatorError::Device(DeviceFailure::CommandFailed { code });
            *cache = Some(SvdModelCache::Failed(err.clone()));
            return Err(err);
        }
        tracing::info!(
            planes,
            model_shape = ?params.model_shape,
            model_terms = params.model_terms,
            ncomp,
            bytes,
            allocated,
            working_set,
            "metal svd22 model preconv activated"
        );
        self.active_svd_model_bytes = self.active_svd_model_bytes.max(out_buf.bytes as u64);
        let ready = Arc::new(SvdModelCopy {
            buffer: out_buf,
            shape: params.model_shape,
            terms: params.model_terms,
            planes,
        });
        *cache = Some(SvdModelCache::Ready(Arc::clone(&ready)));
        Ok(Some(ready))
    }

    fn encode_svd_model_preconv(
        &self,
        out_buf: &Buffer,
        model_buf: &Buffer,
        table_buf: &Buffer,
        planes: u32,
        shape: [u32; 2],
        ncomp: u32,
    ) -> Result<Command, OperatorError> {
        let pipeline = &self.device.svd_pre_convolve;
        let failed = OperatorError::Device(DeviceFailure::CommandFailed { code: -1 });
        let params = SvdModelParams {
            model_cells: u64::from(shape[0]) * u64::from(shape[1]),
            nx: shape[0],
            ny: shape[1],
            ncomp,
            planes,
        };
        objc2::rc::autoreleasepool(|_| {
            let command = self.device.queue.commandBuffer().ok_or(failed.clone())?;
            let encoder = command.computeCommandEncoder().ok_or(failed)?;
            encoder.setComputePipelineState(&pipeline.state);
            // SAFETY: command retains `out_buf`, `model_buf`, and `table_buf`;
            // indices match `pre_convolve_svd22_model` in `kernels.metal`.
            unsafe {
                encoder.setBuffer_offset_atIndex(Some(&out_buf.raw), 0, 0);
                encoder.setBuffer_offset_atIndex(Some(&model_buf.raw), 0, 1);
                encoder.setBuffer_offset_atIndex(Some(&table_buf.raw), 0, 2);
                encoder.setBytes_length_atIndex(
                    std::ptr::NonNull::from(&params).cast(),
                    size_of::<SvdModelParams>(),
                    3,
                );
            }
            let tg_x = shape[0].div_ceil(PRECONV_TILE_W) as usize;
            let tg_y = shape[1].div_ceil(PRECONV_TILE_H) as usize;
            let tg_z = (planes * ncomp) as usize;
            encoder.dispatchThreadgroups_threadsPerThreadgroup(
                MTLSize {
                    width: tg_x,
                    height: tg_y,
                    depth: tg_z,
                },
                MTLSize {
                    width: PRECONV_TG_THREADS,
                    height: 1,
                    depth: 1,
                },
            );
            encoder.endEncoding();
            command.commit();
            Ok::<_, OperatorError>(Command(command))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use casa_core::Correlation;
    use casa_imaging_model::PolarizationCoordinate;
    use casa_imaging_operator::{
        Basis, GridGeometry, GridPadding, GridPrecision, ImageExtent, MeasurementOperator, ModeSet,
        PlaneRange, PolarizationRouting, Spheroidal,
    };
    use num_complex::Complex32;

    #[test]
    fn svd22_model_allocation_tracks_device_bytes_and_respects_admitted_budget() {
        if !crate::available() {
            return;
        }
        let geom = GridGeometry::new(
            ImageExtent {
                shape: [32, 32],
                increment_rad: [-1e-4, 1e-4],
                reference_pixel: [16, 16],
            },
            GridPadding::None,
        )
        .unwrap();
        let routing = PolarizationRouting::compile(
            &[
                Correlation::RR,
                Correlation::RL,
                Correlation::LR,
                Correlation::LL,
            ],
            &[
                PolarizationCoordinate::StokesI,
                PolarizationCoordinate::StokesQ,
                PolarizationCoordinate::StokesU,
                PolarizationCoordinate::StokesV,
            ],
        )
        .unwrap();
        let cf = Spheroidal::new(&geom, &routing);
        let op = MeasurementOperator::new(
            geom,
            Basis::Taylor {
                terms: 2,
                reference_hz: 1.0e9,
            },
            routing,
            Box::new(cf),
            GridPrecision::F32,
        );
        let acc_layout = op.accumulator_layout(PlaneRange::single(0), None, ModeSet::DATA);
        let model_layout = op.accumulator_layout(PlaneRange::single(0), None, ModeSet::DATA);
        let tuning = super::super::MetalTuning {
            svd_min_cells: 0,
            ..super::super::MetalTuning::default()
        };
        let expected_model =
            crate::svd22_model_extra_bytes(op.cf(), &acc_layout, &model_layout, tuning);
        assert_eq!(expected_model, 32 * 32 * 8 * 22 * 8);

        let device = crate::device::Device::shared().unwrap();
        let model = ModelCopy::scan_and_upload(
            device,
            &vec![Complex32::new(0.25, -0.5); model_layout.cells()],
            true,
        )
        .unwrap();
        let params = Params {
            gpols: 4,
            term_count: 2,
            model_terms: 2,
            model_shape: [32, 32],
            ..Params::default()
        };

        // Tight admitted budget below `grid + model` cleanly declines without allocating.
        let mut tight = MetalBackend::new(op.cf(), false)
            .unwrap()
            .with_svd_budget(Some(expected_model - 1));
        let before_tight = crate::device_bytes();
        let declined = tight
            .ensure_svd_model(Kernel::Residual, &model, &params, 0)
            .unwrap();
        assert!(declined.is_none());
        assert_eq!(crate::device_bytes(), before_tight);
        drop(tight);

        // Exact admitted budget activates and allocates exactly `expected_model` bytes.
        let mut admitted = MetalBackend::new(op.cf(), false)
            .unwrap()
            .with_svd_budget(Some(expected_model));
        let _ = device.svd_tables().unwrap();
        let before = crate::device_bytes();
        let built = admitted
            .ensure_svd_model(Kernel::Residual, &model, &params, 0)
            .unwrap()
            .expect("svd model must activate at exact budget");
        let after = crate::device_bytes();
        assert_eq!(after - before, expected_model);
        drop(built);
        drop(admitted);
        let before_drop = crate::device_bytes();
        drop(model);
        assert!(before_drop - crate::device_bytes() >= expected_model);
    }
}
