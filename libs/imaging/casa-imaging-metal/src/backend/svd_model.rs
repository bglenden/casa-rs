// SPDX-License-Identifier: LGPL-3.0-or-later
//! Once-per-model-generation `M = 22` separable Spheroidal pre-convolution
//! (`pre_convolve_svd22_model`) backing coalesced single-cell forward model
//! gathers in `residual_svd22` and `predict_and_grid_residual_svd22`.

use std::sync::Arc;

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

const TAPS: u32 = SPHEROIDAL_SUPPORT as u32;
/// Output tile dimensions of `pre_convolve_svd22_model` in `kernels.metal`.
const PRECONV_TILE_W: u32 = 32;
const PRECONV_TILE_H: u32 = 32;
const PRECONV_TG_THREADS: usize = 64;
/// Maximum device bytes allocated for one pre-convolved `M = 22` `float2` model (`2.0 GiB`).
pub(super) const SVD22_MODEL_BYTES_CAP: u64 = 2 * 1024 * 1024 * 1024;
/// Metal `dispatchThreadgroups` grid Z limit.
const MAX_GRID_Z: usize = 65_535;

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

/// Cached lazy result on [`ModelCopy`], avoiding repeated budget-skip retries.
pub(super) enum SvdModelCache {
    Ready(Arc<SvdModelCopy>),
    Skipped,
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
    /// `predict_and_grid_residual_svd22`, or `None` to fall back cleanly to
    /// standard `7×7` `gather_simd`.
    pub(super) fn ensure_svd_model(
        &mut self,
        kernel: Kernel,
        model: &ModelCopy,
        params: &Params,
    ) -> Option<Arc<SvdModelCopy>> {
        if !matches!(kernel, Kernel::Residual | Kernel::PredictAndGridResidual)
            || params.gpols != 4
            || params.model_terms == 0
            || params.model_terms != params.term_count
            || params.model_shape[0] < TAPS
            || params.model_shape[1] < TAPS
        {
            return None;
        }
        let ncomp = params.gpols.checked_mul(params.model_terms)?;
        let model_cells = usize::try_from(params.model_shape[0])
            .ok()?
            .checked_mul(usize::try_from(params.model_shape[1]).ok()?)?;
        let per_plane = model_cells.checked_mul(ncomp as usize)?;
        if per_plane == 0 || !model.cell_count.is_multiple_of(per_plane) {
            return None;
        }
        let planes = u32::try_from(model.cell_count / per_plane).ok()?;
        let slices_z = usize::try_from(planes.checked_mul(ncomp)?).ok()?;
        if planes == 0 || slices_z > MAX_GRID_Z {
            return None;
        }
        if let Some(cached) = model.svd_model.lock().ok()?.as_ref() {
            return match cached {
                SvdModelCache::Ready(m)
                    if m.shape == params.model_shape
                        && m.terms == params.model_terms
                        && m.planes == planes =>
                {
                    Some(Arc::clone(m))
                }
                _ => None,
            };
        }
        let mut cache = model.svd_model.lock().ok()?;
        if let Some(cached) = cache.as_ref() {
            return match cached {
                SvdModelCache::Ready(m)
                    if m.shape == params.model_shape
                        && m.terms == params.model_terms
                        && m.planes == planes =>
                {
                    Some(Arc::clone(m))
                }
                _ => None,
            };
        }
        let Some(bytes) =
            svd22_model_bytes_for(planes, params.model_shape, params.gpols, params.model_terms)
        else {
            *cache = Some(SvdModelCache::Skipped);
            return None;
        };
        let working_set = self.device.device.recommendedMaxWorkingSetSize();
        let allocated = self.device.device.currentAllocatedSize() as u64;
        let max_buf = self.device.device.maxBufferLength() as u64;
        let over_ws = working_set > 0 && allocated.saturating_add(bytes) > (working_set * 3) / 4;
        if bytes > SVD22_MODEL_BYTES_CAP || bytes > max_buf || over_ws {
            tracing::info!(
                planes,
                model_shape = ?params.model_shape,
                model_terms = params.model_terms,
                bytes,
                allocated,
                working_set,
                max_buf,
                reason = "memory_budget",
                "metal svd22 model preconv skipped"
            );
            *cache = Some(SvdModelCache::Skipped);
            return None;
        }
        let Ok(out_buf) = self.device.buffer(bytes as usize) else {
            tracing::info!(
                planes,
                model_shape = ?params.model_shape,
                model_terms = params.model_terms,
                bytes,
                reason = "alloc_failed",
                "metal svd22 model preconv skipped"
            );
            *cache = Some(SvdModelCache::Skipped);
            return None;
        };
        let Ok((table_buf, _)) = self.device.svd_tables() else {
            *cache = Some(SvdModelCache::Skipped);
            return None;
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
                tracing::warn!(error = ?err, "metal svd22 model preconv dispatch failed; falling back to 7x7 gather");
                *cache = Some(SvdModelCache::Skipped);
                return None;
            }
        };
        // Track as auxiliary command on the shared queue: no host wait needed
        // because subsequent residual commands on the same queue execute after it.
        if let Some(prev) = self.aux_command.replace(cmd)
            && prev.0.status() == MTLCommandBufferStatus::Error
        {
            tracing::warn!("prior metal aux command failed before svd22 model preconv");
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
        let ready = Arc::new(SvdModelCopy {
            buffer: out_buf,
            shape: params.model_shape,
            terms: params.model_terms,
            planes,
        });
        *cache = Some(SvdModelCache::Ready(Arc::clone(&ready)));
        Some(ready)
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

    #[test]
    fn svd22_model_byte_counting_law() {
        // 3c75 #39 hp 289x576 (4 gpols, 2 terms, float2): 234,381,312 B
        assert_eq!(
            svd22_model_bytes_for(1, [289, 576], 4, 2),
            Some(289 * 576 * 8 * 22 * 8)
        );
        // 3c75 #39 full 576x576: 467,140,608 B
        let b39 = svd22_model_bytes_for(1, [576, 576], 4, 2).unwrap();
        assert_eq!(b39, 576 * 576 * 8 * 22 * 8);
        assert!(b39 <= SVD22_MODEL_BYTES_CAP);
        // 3c75 #54 hp 481x960: 650,158,080 B
        assert_eq!(
            svd22_model_bytes_for(1, [481, 960], 4, 2),
            Some(481 * 960 * 8 * 22 * 8)
        );
        // 3c75 #54 full 960x960: 1,297,612,800 B (~1.21 GiB <= 2.0 GiB cap)
        let b54 = svd22_model_bytes_for(1, [960, 960], 4, 2).unwrap();
        assert_eq!(b54, 960 * 960 * 8 * 22 * 8);
        assert!(b54 <= SVD22_MODEL_BYTES_CAP);
        // 2x 960x960 exceeds 2.0 GiB cap cleanly.
        let b_big = svd22_model_bytes_for(2, [960, 960], 4, 2).unwrap();
        assert!(b_big > SVD22_MODEL_BYTES_CAP);
    }
}
