// SPDX-License-Identifier: LGPL-3.0-or-later
//! Specialized PSO selection and single-encoder multi-bucket GPU command
//! dispatch for [`MetalBackend`].

use std::ops::Range;
use std::sync::Arc;

use casa_imaging_operator::{DeviceFailure, OperatorError};
use objc2::runtime::ProtocolObject;
use objc2_metal::{
    MTLCommandBuffer, MTLCommandBufferStatus, MTLCommandEncoder, MTLCommandQueue,
    MTLComputeCommandEncoder, MTLDispatchType, MTLSize,
};

use super::bin_tile::{bin_tile_kernel_eligible, encode_bin_tile, plan_sample_buffer_bins};
use super::fixed::MetalGrid;
use super::state::{Bucket, Command};
use super::{Kernel, MetalBackend, SIMD_SPREAD_DATA_PSF_STATE_BYTES, SIMD_SPREAD_STATE_BYTES};
use crate::device::{Buffer, KernelKind, PsoKey};
use crate::records::{Params, permutation_stride};

type SvdBinding = (Arc<super::svd_grid::SvdBuffers>, usize, &'static Buffer);

impl MetalBackend {
    /// Prepare fixed-point state, commit `slot`, and queue TwoSum folds when
    /// needed; returns `true` when TwoSum fallback ran.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn dispatch_prepared_slot(
        &mut self,
        slot: usize,
        kernel: Kernel,
        grid: Option<&std::sync::Arc<MetalGrid>>,
        model: Option<&super::fixed::ModelCopy>,
        native: Option<&Buffer>,
        dirty: &crate::records::DirtyBatch,
        bounds: &super::fixed::BlockBounds,
        params: &Params,
        range: Range<usize>,
        half_plane: bool,
        model_aligned: bool,
        reads_back: bool,
    ) -> Result<bool, OperatorError> {
        let (use_fixed, layout_code) = if let Some(grid) = grid {
            self.prepare_fixed_for_dispatch(slot, kernel, grid, dirty, bounds, params)?
        } else {
            (false, 0)
        };
        if use_fixed
            && layout_code == 0
            && !self.ring[slot].bin_plan.active
            && !self.ring[slot].bin_plan.direct_fill
            && let Some(g) = grid
            && bin_tile_kernel_eligible(
                kernel,
                g.dims,
                params,
                self.ring[slot].all_spheroidal7,
                self.bin_tile_enabled,
                model_aligned,
            )
            && !self.ring[slot].tile_plan.active
        {
            plan_sample_buffer_bins(
                self.device,
                &mut self.ring[slot],
                &mut self.sample_binner,
                kernel,
                range.len(),
                params.npol as usize,
                params.tile_shape,
                model_aligned,
            )?;
        }
        let mut dispatch_params = *params;
        dispatch_params.ilv28 = layout_code;
        let svd_model = if use_fixed
            && layout_code >= super::svd_grid::SVD22_CODE_ILV28
            && matches!(
                kernel,
                Kernel::Residual | Kernel::PredictAndGridResidual | Kernel::LinearCubeResidual
            ) {
            let active_grid_bytes = grid.map_or(0, |g| {
                g.lock_meta()
                    .svd
                    .as_ref()
                    .map_or(0, super::svd_grid::SvdGridState::device_bytes)
            });
            match model {
                Some(m) => self.ensure_svd_model(kernel, m, &dispatch_params, active_grid_bytes)?,
                None => None,
            }
        } else {
            None
        };
        self.commit(
            slot,
            kernel,
            grid.map(std::sync::Arc::as_ref),
            model.map(|m| &m.buffer),
            svd_model,
            native,
            dispatch_params,
            range,
            dirty.has_ramp,
            half_plane,
            use_fixed,
        )?;
        self.ring[slot].reads_back = reads_back;
        let used_twosum = grid.is_some() && !use_fixed;
        if used_twosum {
            self.record_and_maybe_fold(dirty)?;
        }
        Ok(used_twosum)
    }

    /// Retire every ring slot, wait on pending folds/publishes, drain any
    /// sparse `svd22` `hi_hash`, check the fixed-point overflow guard, and
    /// poison `grid` if any error occurred.
    pub(super) fn drain_run_slots(
        &mut self,
        block: &casa_imaging_operator::SampleBlock<'_>,
        readback: &mut super::Readback<'_>,
        grid: Option<&Arc<MetalGrid>>,
    ) -> Result<(), OperatorError> {
        let mut drained = Ok(());
        for slot in 0..crate::RING {
            let retired = self.retire(slot, block, readback);
            if drained.is_ok() {
                drained = retired;
            }
        }
        let folds = self.wait_folds();
        if drained.is_ok() {
            drained = folds;
        }
        let published = self.wait_publish_with(drained.is_ok());
        if drained.is_ok() {
            drained = published;
        }
        if let Some(g) = grid {
            let hi = self.drain_grid_svd_hi(g);
            if drained.is_ok() {
                drained = hi;
            }
        }
        let overflow = self.check_overflow_flag();
        if drained.is_ok() {
            drained = overflow;
        }
        if let Err(err) = &drained
            && let Some(g) = grid
        {
            g.poison(err.clone());
        }
        drained
    }

    /// Flush any deferred compensated folds, wait for every dispatch still
    /// running, drain sparse `svd22` `hi_hash` / check overflow, poison any
    /// failed grid generation, and report the first error.
    ///
    /// # Errors
    ///
    /// [`OperatorError::Device`] when a dispatch failed on the device.
    pub fn complete(&mut self) -> Result<(), OperatorError> {
        let tracked_grid = self.publish_tracker.grid.clone().or_else(|| {
            self.pending_publish
                .as_ref()
                .map(|(_, g, _, _)| Arc::clone(g))
        });
        let mut result = self.flush_folds(true).map(|_| ());
        if result.is_ok() {
            result = self.flush_fixed_publishes();
        }
        for slot in 0..crate::RING {
            let waited = self.wait(slot).map(|_| ());
            if result.is_ok() {
                result = waited;
            }
        }
        let folds = self.wait_folds();
        if result.is_ok() {
            result = folds;
        }
        let aux = self.wait_aux();
        if result.is_ok() {
            result = aux;
        }
        let noise = self.wait_noise();
        if result.is_ok() {
            result = noise;
        }
        let published = self.wait_publish_with(result.is_ok());
        if result.is_ok() {
            result = published;
        }
        if let Some(grid) = &tracked_grid {
            let hi = self.drain_grid_svd_hi(grid);
            if result.is_ok() {
                result = hi;
            }
        }
        let overflow = self.check_overflow_flag();
        if result.is_ok() {
            result = overflow;
        }
        if let Err(err) = &result
            && let Some(grid) = &tracked_grid
        {
            grid.poison(err.clone());
        }
        self.last_committed = None;
        self.active_svd_model_bytes = 0;
        self.usage.failed |= result.is_err();
        result
    }

    pub(super) fn wait_aux(&mut self) -> Result<(), OperatorError> {
        let Some(Command(command)) = self.aux_command.take() else {
            return Ok(());
        };
        let started = std::time::Instant::now();
        command.waitUntilCompleted();
        self.usage.wait += started.elapsed();
        if self.stage_timing {
            self.usage.completed(&command, false);
        }
        if command.status() == MTLCommandBufferStatus::Error {
            let code = command.error().map_or(-1, |error| error.code() as i64);
            return Err(OperatorError::Device(DeviceFailure::CommandFailed { code }));
        }
        Ok(())
    }

    /// Wait for the last cell noise's command, if any.
    pub(super) fn wait_noise(&mut self) -> Result<(), OperatorError> {
        let Some(Command(command)) = self.noise_command.take() else {
            return Ok(());
        };
        let started = std::time::Instant::now();
        command.waitUntilCompleted();
        self.usage.wait += started.elapsed();
        if self.stage_timing {
            self.usage.completed(&command, false);
        }
        if command.status() == MTLCommandBufferStatus::Error {
            let code = command.error().map_or(-1, |error| error.code() as i64);
            return Err(OperatorError::Device(DeviceFailure::CommandFailed { code }));
        }
        Ok(())
    }

    fn resolve_svd_binding(
        &mut self,
        grid: Option<&MetalGrid>,
        svd_active: bool,
    ) -> Result<Option<SvdBinding>, OperatorError> {
        if !svd_active {
            return Ok(None);
        }
        let g = grid.expect("svd22 dispatch has a grid");
        if self
            .pending_publish
            .as_ref()
            .is_some_and(|(_, pg, info, _)| {
                pg.ptr_id() == g.ptr_id() && info.as_ref().is_some_and(|i| !i.used_dense_hi)
            })
        {
            self.wait_publish()?;
        }
        let meta = g.lock_meta();
        let s = meta.svd.as_ref().expect("svd22 state present");
        let (table_buf, _) = self.device.svd_tables()?;
        Ok(Some((Arc::clone(&s.buffers), s.lo_elems, table_buf)))
    }

    /// Encode and commit `kernel` over all W-plane support buckets (or native
    /// terms for [`Kernel::NativeModel`]) in slot `slot_index` using a single
    /// command buffer and compute encoder.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn commit(
        &mut self,
        slot_index: usize,
        kernel: Kernel,
        grid: Option<&MetalGrid>,
        model: Option<&Buffer>,
        svd_model: Option<std::sync::Arc<super::svd_model::SvdModelCopy>>,
        native: Option<&Buffer>,
        mut params: Params,
        range: Range<usize>,
        has_ramp: bool,
        half_plane: bool,
        fixed_point: bool,
    ) -> Result<(), OperatorError> {
        let failed = OperatorError::Device(DeviceFailure::CommandFailed { code: -1 });
        let svd_active = fixed_point && params.ilv28 >= super::svd_grid::SVD22_CODE_ILV28;
        let svd_binding = self.resolve_svd_binding(grid, svd_active)?;
        let device = self.device;
        let kernel_state = self.kernels.read_state();
        params.native = u32::from(matches!(
            kernel,
            Kernel::PredictNative | Kernel::NativeResidual
        ));
        if kernel == Kernel::PredictNative {
            params.batch_offset = u32::try_from(range.start).expect("a batch fits u32 indices");
        }
        let batch = &self.batch;
        let overflow_flag = self.overflow_flag.as_ref();
        let tuning = self.tuning;
        let slot = &mut self.ring[slot_index];
        let grid_floats_ok = if let Some((_, lo_elems, _)) = &svd_binding {
            *lo_elems < (1usize << 31)
        } else {
            grid.is_none_or(|g| g.dims.comp_floats() < (1usize << 31))
        };
        let model_ok =
            model.is_none_or(|m| m.bytes / size_of::<num_complex::Complex32>() < (1usize << 31));
        let uint_addr = tuning.enable_uint_addr && grid_floats_ok && model_ok;
        let svd_has_hi = svd_binding
            .as_ref()
            .is_some_and(|(b, _, _)| b.has_dense_hi());
        let svd_model_active = svd_active && svd_model.is_some();
        let quadrant_cf = self.kernels.all_quadrant_cf() && !svd_active;
        let use_tiled = !svd_active && slot.tile_plan.active && kernel != Kernel::NativeModel;
        let use_bin_tile = fixed_point
            && params.ilv28 == 0
            && !svd_active
            && !use_tiled
            && slot.bin_plan.active
            && grid.is_some_and(|g| {
                bin_tile_kernel_eligible(
                    kernel,
                    g.dims,
                    &params,
                    slot.all_spheroidal7,
                    self.bin_tile_enabled,
                    slot.bin_plan.model_aligned,
                )
            });
        let any_cache_tap = !use_tiled
            && !svd_active
            && !use_bin_tile
            && matches!(kernel, Kernel::Residual | Kernel::PredictAndGridResidual)
            && slot.buckets.iter().any(|b| b.cache_tap && !b.single);
        if use_bin_tile {
            self.usage.bin_slots += 1;
            self.usage.bin_chunks += slot.bin_plan.chunks as u64;
            self.usage.bin_unique_legs += slot.bin_plan.unique_legs as u64;
            self.usage.bin_leg_overflows += slot.bin_plan.overflowed_legs;
        }
        log_dispatch_mode(
            &mut self.logged_dispatch_mask,
            kernel,
            &params,
            tuning,
            use_tiled,
            use_bin_tile,
            svd_active,
            svd_has_hi,
            svd_model_active,
            quadrant_cf,
            uint_addr,
            any_cache_tap,
        );

        let result = objc2::rc::autoreleasepool(|_| {
            let command = device.queue.commandBuffer().ok_or(failed.clone())?;
            let encoder = if use_tiled {
                command.computeCommandEncoderWithDispatchType(MTLDispatchType::Concurrent)
            } else {
                command.computeCommandEncoder()
            }
            .ok_or(failed)?;

            if kernel == Kernel::NativeModel {
                let pipeline = &device.native;
                params.samples = range.len() as u32;
                params.lanes = 1;
                params.stride = 0;
                params.bucket_offset = 0;
                params.use_order = 0;
                encoder.setComputePipelineState(&pipeline.state);
                bind_buffer(&encoder, &slot.sources, 0);
                bind_buffer(&encoder, batch, 8);
                bind_buffer(&encoder, native.expect("the native model has cells"), 9);
                set_params(&encoder, &params);
                encoder.dispatchThreadgroups_threadsPerThreadgroup(
                    MTLSize {
                        width: range.len().div_ceil(pipeline.threads),
                        height: 1,
                        depth: 1,
                    },
                    MTLSize {
                        width: pipeline.threads,
                        height: 1,
                        depth: 1,
                    },
                );
            } else {
                bind_common_buffers(
                    &encoder,
                    kernel,
                    slot,
                    &kernel_state,
                    grid,
                    model,
                    native,
                    batch,
                    overflow_flag,
                    svd_binding
                        .as_ref()
                        .map(|(b, _, t)| (b.as_ref(), *t, svd_model.as_deref())),
                );
                let single_route = params.gpols == 1
                    && params.adjoint[0].count <= 1
                    && params.adjoint[1].count <= 1;
                let accumulating = matches!(
                    kernel,
                    Kernel::Spread
                        | Kernel::SpreadDataPsf
                        | Kernel::NativeResidual
                        | Kernel::Residual
                        | Kernel::PredictAndGridResidual
                        | Kernel::LinearCubeResidual
                );
                if use_tiled {
                    dispatch_tiled_waves(
                        device,
                        &encoder,
                        kernel,
                        slot,
                        params,
                        has_ramp,
                        half_plane,
                        single_route,
                        fixed_point && accumulating,
                        uint_addr,
                        quadrant_cf,
                    )?;
                } else if use_bin_tile {
                    encode_bin_tile(
                        device,
                        &encoder,
                        kernel,
                        slot,
                        params,
                        half_plane,
                        single_route,
                        uint_addr,
                    )?;
                } else {
                    for &bucket in &slot.buckets {
                        encode_bucket(
                            device,
                            &encoder,
                            kernel,
                            bucket,
                            params,
                            has_ramp,
                            half_plane,
                            single_route,
                            fixed_point && accumulating,
                            accumulating,
                            uint_addr,
                            false,
                            svd_has_hi,
                            svd_model_active,
                            quadrant_cf,
                        )?;
                    }
                }
            }

            encoder.endEncoding();
            command.commit();
            let committed = Command(command);
            slot.command = Some(committed.clone());
            slot.range = range;
            Ok::<_, OperatorError>(committed)
        });
        drop(kernel_state);
        let committed = result?;
        self.last_committed = Some(committed);
        Ok(())
    }
}

#[allow(clippy::too_many_arguments)]
fn log_dispatch_mode(
    mask: &mut [[u128; super::KERNEL_COUNT]; 4],
    kernel: Kernel,
    params: &Params,
    tuning: super::MetalTuning,
    use_tiled: bool,
    use_bin_tile: bool,
    svd_active: bool,
    svd_has_hi: bool,
    svd_model_active: bool,
    quadrant_cf: bool,
    uint_addr: bool,
    any_cache_tap: bool,
) {
    if kernel == Kernel::NativeModel {
        return;
    }
    let layout_tag = if use_bin_tile {
        5u32
    } else {
        params.ilv28.min(4)
    };
    let log_bit = 1_u128
        << ((u32::from(use_tiled))
            | (u32::from(any_cache_tap) << 1)
            | (layout_tag << 2)
            | (u32::from(uint_addr) << 5)
            | (u32::from(params.write_residual != 0) << 6));
    let kidx = kernel as usize;
    let midx = (usize::from(svd_model_active) << 1) | usize::from(svd_has_hi);
    if (mask[midx][kidx] & log_bit) == 0 {
        mask[midx][kidx] |= log_bit;
        tracing::info!(
            kernel = kernel_name(kernel),
            tile_shape = ?params.tile_shape,
            tiled = use_tiled,
            tile_dim = tuning.tile_dim,
            bin_tile = use_bin_tile,
            ilv28 = params.ilv28 == 1,
            ilv46 = params.ilv28 == 2,
            svd22 = svd_active,
            svd22_has_hi = svd_has_hi,
            svd22_model = svd_model_active,
            quadrant_cf,
            uint_addr,
            cache_tap = any_cache_tap,
            write_residual = params.write_residual != 0,
            fine_bucket_min_len = tuning.fine_bucket_min_len,
            "metal dispatch mode"
        );
    }
}

const fn kernel_name(kernel: Kernel) -> &'static str {
    match kernel {
        Kernel::Spread => "spread",
        Kernel::SpreadDataPsf => "spread_data_psf",
        Kernel::Predict => "predict",
        Kernel::Residual => "residual",
        Kernel::PredictAndGridResidual => "predict_and_grid_residual",
        Kernel::LinearCubeResidual => "linear_cube_residual",
        Kernel::PredictNative => "predict_native",
        Kernel::NativeModel => "native_model",
        Kernel::NativeResidual => "native_residual",
    }
}

#[inline]
fn bind_buffer(
    encoder: &ProtocolObject<dyn MTLComputeCommandEncoder>,
    buffer: &Buffer,
    index: usize,
) {
    // SAFETY: the command buffer retains every buffer it binds, so each
    // outlives the command; the host reaches slot buffers only after `wait`,
    // and grid cells only through their deferred wait. Indices match kernels.
    unsafe { encoder.setBuffer_offset_atIndex(Some(&buffer.raw), 0, index) };
}

#[inline]
fn bind_buffer_offset(
    encoder: &ProtocolObject<dyn MTLComputeCommandEncoder>,
    buffer: &Buffer,
    offset: usize,
    index: usize,
) {
    // SAFETY: as for `bind_buffer`; caller guarantees offset alignment and bounds.
    unsafe { encoder.setBuffer_offset_atIndex(Some(&buffer.raw), offset, index) };
}

#[inline]
fn set_params(encoder: &ProtocolObject<dyn MTLComputeCommandEncoder>, params: &Params) {
    let pointer = std::ptr::NonNull::from(params).cast();
    // SAFETY: Metal copies the `Params` bytes during the call.
    unsafe { encoder.setBytes_length_atIndex(pointer, size_of::<Params>(), 7) };
}

#[allow(clippy::too_many_arguments)]
fn bind_common_buffers(
    encoder: &ProtocolObject<dyn MTLComputeCommandEncoder>,
    kernel: Kernel,
    slot: &super::state::Slot,
    kernel_state: &super::kernels::KernelState,
    grid: Option<&MetalGrid>,
    model: Option<&Buffer>,
    native: Option<&Buffer>,
    batch: &Buffer,
    overflow_flag: &Buffer,
    svd_binding: Option<(
        &super::svd_grid::SvdBuffers,
        &Buffer,
        Option<&super::svd_model::SvdModelCopy>,
    )>,
) {
    bind_buffer(encoder, &kernel_state.table_buffer, 3);
    bind_buffer(encoder, &kernel_state.rows.buffer, 4);
    bind_buffer(encoder, &kernel_state.dense.buffer, 5);
    bind_buffer(encoder, &slot.order, 11);
    if let Some(grid) = grid {
        if let Some((svd_bufs, table_buf, svd_model)) = svd_binding {
            bind_buffer(encoder, &svd_bufs.lo, 13);
            match &svd_bufs.hi {
                super::svd_hi::SvdHiBuffers::Dense { hi } => {
                    bind_buffer(encoder, hi, 14);
                    bind_buffer(encoder, overflow_flag, 19);
                    bind_buffer(encoder, overflow_flag, 20);
                    bind_buffer(encoder, overflow_flag, 21);
                }
                super::svd_hi::SvdHiBuffers::Sparse { keys, vals, meta } => {
                    bind_buffer(encoder, meta, 14);
                    bind_buffer(encoder, keys, 19);
                    bind_buffer(encoder, vals, 20);
                    bind_buffer(encoder, meta, 21);
                }
            }
            bind_buffer(encoder, table_buf, 18);
            if let Some(msvd) = svd_model {
                bind_buffer(encoder, &msvd.buffer, 22);
            } else {
                bind_buffer(encoder, overflow_flag, 22);
            }
        } else {
            let comp_bytes = grid.dims.comp_floats() * size_of::<f32>();
            bind_buffer_offset(encoder, &grid.buffer, comp_bytes, 13);
            bind_buffer_offset(encoder, &grid.buffer, 2 * comp_bytes, 14);
        }
        bind_buffer(encoder, &slot.scales, 15);
        bind_buffer(encoder, overflow_flag, 16);
    }
    match kernel {
        Kernel::Spread | Kernel::SpreadDataPsf | Kernel::NativeResidual => {
            bind_buffer(encoder, &slot.records, 0);
            bind_buffer(encoder, &slot.values, 1);
            bind_buffer(encoder, &slot.weights, 2);
            bind_buffer(encoder, &grid.expect("spreading has a grid").buffer, 6);
            bind_buffer(encoder, &slot.sources, 8);
            bind_buffer(encoder, native.unwrap_or(&slot.out), 9);
        }
        Kernel::Predict | Kernel::PredictNative => {
            bind_buffer(encoder, &slot.records, 0);
            bind_buffer(encoder, &slot.norms, 1);
            bind_buffer(encoder, &slot.values, 2);
            bind_buffer(encoder, model.expect("prediction has a model"), 6);
            let out = if kernel == Kernel::Predict {
                &slot.out
            } else {
                batch
            };
            bind_buffer(encoder, out, 8);
        }
        Kernel::Residual => {
            bind_buffer(encoder, &slot.records, 0);
            bind_buffer(encoder, &slot.values, 1);
            bind_buffer(encoder, &slot.weights, 2);
            bind_buffer(encoder, &grid.expect("the residual has a grid").buffer, 6);
            bind_buffer(encoder, &slot.out, 8);
            bind_buffer(encoder, model.expect("the residual has a model"), 9);
            bind_buffer(encoder, &slot.norms, 10);
        }
        Kernel::PredictAndGridResidual => {
            bind_buffer(encoder, &slot.records, 0);
            bind_buffer(encoder, &slot.values, 1);
            bind_buffer(encoder, &slot.weights, 2);
            bind_buffer(
                encoder,
                &grid.expect("predict+residual has a grid").buffer,
                6,
            );
            bind_buffer(encoder, &slot.sources, 8);
            bind_buffer(encoder, model.expect("predict+residual has a model"), 9);
            bind_buffer(encoder, &slot.norms, 10);
            bind_buffer(
                encoder,
                native.expect("predict+residual has native output cells"),
                12,
            );
        }
        Kernel::LinearCubeResidual => {
            bind_buffer(encoder, &slot.records, 0);
            bind_buffer(encoder, &slot.values, 1);
            bind_buffer(encoder, &slot.weights, 2);
            bind_buffer(
                encoder,
                &grid.expect("linear cube residual has a grid").buffer,
                6,
            );
            bind_buffer(encoder, &slot.sources, 8);
            bind_buffer(encoder, model.expect("linear cube residual has a model"), 9);
        }
        Kernel::NativeModel => unreachable!("handled by caller"),
    }
}

/// Per-threadgroup hotspot tile coordinates passed via `setBytes(..., 17)`.
#[repr(C)]
#[derive(Clone, Copy)]
struct HotTileParams {
    tile_x0: u32,
    tile_y0: u32,
    chunk_iters: u32,
    _pad: u32,
}

const HOT_TILE_CHUNK_ITERS: u32 = 4;
const TG40_BYTES: usize = 40 * 40 * 2 * size_of::<u32>();
const TG32_BYTES: usize = 32 * 32 * 2 * size_of::<u32>();

#[allow(clippy::too_many_arguments)]
fn dispatch_tiled_waves(
    device: &crate::device::Device,
    encoder: &ProtocolObject<dyn MTLComputeCommandEncoder>,
    kernel: Kernel,
    slot: &super::state::Slot,
    params: Params,
    has_ramp: bool,
    half_plane: bool,
    single_route: bool,
    fixed_point: bool,
    uint_addr: bool,
    quadrant_cf: bool,
) -> Result<(), OperatorError> {
    bind_buffer(encoder, &slot.tile_order, 11);
    for tb in &slot.tile_plan.buckets {
        let mut tparams = params;
        tparams.uv_clip_low = tb.clip_low;
        tparams.uv_clip_high = tb.clip_high;
        encode_bucket(
            device,
            encoder,
            kernel,
            tb.bucket,
            tparams,
            has_ramp,
            half_plane,
            single_route,
            fixed_point,
            true,
            uint_addr,
            true,
            false,
            false,
            quadrant_cf,
        )?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn select_kernel_kind(
    device: &crate::device::Device,
    kernel: Kernel,
    bucket: Bucket,
    params: Params,
    single_route: bool,
    fixed_point: bool,
    tiled: bool,
    is_svd22: bool,
) -> (Option<[u32; 2]>, Option<KernelKind>, KernelKind) {
    let hot_tile = bucket.hot_tile.filter(|_| {
        !tiled
            && !is_svd22
            && fixed_point
            && single_route
            && params.term_count == 1
            && params.native == 0
            && (kernel == Kernel::Spread
                || (kernel == Kernel::SpreadDataPsf && params.psf_term_count == 1))
    });
    let hot_kind = hot_tile.and(match (kernel, bucket.single) {
        (Kernel::Spread, true) if TG40_BYTES <= device.max_tg_bytes => {
            Some(KernelKind::SpreadSingleTg40)
        }
        (Kernel::SpreadDataPsf, true) if 2 * TG32_BYTES <= device.max_tg_bytes => {
            Some(KernelKind::SpreadSingleDenseDataPsfTg32)
        }
        _ => None,
    });
    let kind = if is_svd22 {
        match kernel {
            Kernel::Spread => KernelKind::SpreadSvd22,
            Kernel::SpreadDataPsf => KernelKind::SpreadDataPsfSvd22,
            Kernel::Residual => KernelKind::ResidualSvd22,
            Kernel::PredictAndGridResidual => KernelKind::PredictAndGridResidualSvd22,
            Kernel::LinearCubeResidual => KernelKind::LinearCubeResidualSvd22,
            _ => unreachable!(
                "svd22 gated to Spread/SpreadDataPsf/Residual/PredictAndGridResidual/LinearCubeResidual"
            ),
        }
    } else {
        hot_kind.unwrap_or(match (kernel, bucket.single, bucket.separable) {
            (Kernel::Spread | Kernel::NativeResidual, true, _) => KernelKind::SpreadSingle,
            (Kernel::Spread | Kernel::NativeResidual, false, _) => KernelKind::Spread,
            (Kernel::SpreadDataPsf, true, true) => KernelKind::SpreadSingleDataPsf,
            (Kernel::SpreadDataPsf, true, false) => KernelKind::SpreadSingleDenseDataPsf,
            (Kernel::SpreadDataPsf, false, _) => KernelKind::SpreadSimdDataPsf,
            (Kernel::Predict | Kernel::PredictNative, true, _) => KernelKind::PredictSingle,
            (Kernel::Predict | Kernel::PredictNative, false, _) => KernelKind::Predict,
            (Kernel::Residual, true, _) => KernelKind::ResidualSingle,
            (Kernel::Residual, false, _) => KernelKind::Residual,
            (Kernel::PredictAndGridResidual, true, _) => KernelKind::PredictAndGridResidualSingle,
            (Kernel::PredictAndGridResidual, false, _) => KernelKind::PredictAndGridResidual,
            (Kernel::LinearCubeResidual, true, _) => KernelKind::LinearCubeResidualSingle,
            (Kernel::LinearCubeResidual, false, _) => KernelKind::LinearCubeResidual,
            (Kernel::NativeModel, _, _) => unreachable!("handled by caller"),
        })
    };
    (hot_tile, hot_kind, kind)
}

#[allow(clippy::too_many_arguments)]
fn encode_bucket(
    device: &crate::device::Device,
    encoder: &ProtocolObject<dyn MTLComputeCommandEncoder>,
    kernel: Kernel,
    bucket: Bucket,
    mut params: Params,
    has_ramp: bool,
    half_plane: bool,
    single_route: bool,
    fixed_point: bool,
    accumulating: bool,
    uint_addr: bool,
    tiled: bool,
    svd22_has_hi: bool,
    svd22_model: bool,
    quadrant_cf: bool,
) -> Result<(), OperatorError> {
    let is_svd22 = fixed_point && params.ilv28 >= super::svd_grid::SVD22_CODE_ILV28;
    let (hot_tile, hot_kind, kind) = select_kernel_kind(
        device,
        kernel,
        bucket,
        params,
        single_route,
        fixed_point,
        tiled,
        is_svd22,
    );
    let bucket_ramped = has_ramp && !bucket.separable && !is_svd22;
    let use_cache_tap = bucket.cache_tap
        && !bucket.single
        && !tiled
        && !is_svd22
        && matches!(kernel, Kernel::Residual | Kernel::PredictAndGridResidual);
    let key = PsoKey::new(
        kind,
        params.gpols,
        params.term_count,
        bucket_ramped,
        half_plane,
        single_route,
        fixed_point,
        params.ilv28 == 1,
        use_cache_tap,
        params.ilv28 == 2,
        uint_addr,
        tiled,
        is_svd22,
        svd22_has_hi,
        svd22_model,
        quadrant_cf,
    );
    let pipeline = device.pipeline(key);
    params.samples = bucket.len as u32;
    params.bucket_offset = bucket.offset as u32;
    params.use_order = u32::from(bucket.use_order);
    params.tap_cache_stride = if key.cache_tap {
        bucket.tap_stride as u32
    } else {
        0
    };
    params.stride = if accumulating {
        permutation_stride(bucket.len)
    } else {
        0
    };

    let (lanes, samples_per_group, threads, ramp_bytes, state_bytes, tap_bytes) = if bucket.single
        && !is_svd22
    {
        params.ramp_stride = 0;
        let (spg, b0, b1) = match hot_kind {
            Some(KernelKind::SpreadSingleTg40) => (
                pipeline.threads * HOT_TILE_CHUNK_ITERS as usize,
                Some(TG40_BYTES),
                None,
            ),
            Some(KernelKind::SpreadSingleDenseDataPsfTg32) => (
                pipeline.threads * HOT_TILE_CHUNK_ITERS as usize,
                Some(TG32_BYTES),
                Some(TG32_BYTES),
            ),
            _ => (pipeline.threads, None, None),
        };
        (1, spg, pipeline.threads, b0, b1, None)
    } else {
        let stride = if bucket_ramped {
            bucket.ramp_stride.max(1)
        } else {
            0
        };
        let state_per_sample = if key.single_route {
            0
        } else {
            match kernel {
                Kernel::Spread
                | Kernel::NativeResidual
                | Kernel::Residual
                | Kernel::PredictAndGridResidual
                | Kernel::LinearCubeResidual => SIMD_SPREAD_STATE_BYTES,
                Kernel::SpreadDataPsf => SIMD_SPREAD_DATA_PSF_STATE_BYTES,
                Kernel::Predict | Kernel::PredictNative | Kernel::NativeModel => 0,
            }
        };
        let ramp_per_sample = stride * size_of::<[f32; 2]>();
        let tap_per_sample = if key.cache_tap {
            bucket.tap_stride * size_of::<[f32; 2]>()
        } else {
            0
        };
        let tg_triple = |n: usize| -> (Option<usize>, Option<usize>, Option<usize>, usize) {
            let ramp = bucket_ramped.then(|| (n * ramp_per_sample).max(16).next_multiple_of(16));
            let state = (state_per_sample > 0).then(|| n * state_per_sample);
            let tap =
                (tap_per_sample > 0).then(|| (n * tap_per_sample).max(16).next_multiple_of(16));
            let total = ramp.unwrap_or(0) + state.unwrap_or(0) + tap.unwrap_or(0);
            (ramp, state, tap, total)
        };
        let min_tg = tg_triple(1).3;
        if min_tg > device.max_tg_bytes {
            return Err(OperatorError::Device(DeviceFailure::Allocation {
                bytes: min_tg as u64,
            }));
        }
        let samples_per_group = (1..=pipeline.samples_per_group)
            .rev()
            .find(|&n| tg_triple(n).3 <= device.max_tg_bytes)
            .unwrap_or(1);
        let (ramp_bytes, state_bytes, tap_bytes, _) = tg_triple(samples_per_group);
        let threads = samples_per_group * pipeline.width;
        params.ramp_stride = stride as u32;
        (
            pipeline.width,
            samples_per_group,
            threads,
            ramp_bytes,
            state_bytes,
            tap_bytes,
        )
    };
    params.lanes = lanes as u32;

    encoder.setComputePipelineState(&pipeline.state);
    set_params(encoder, &params);
    if let (Some(kind), Some([tx0, ty0])) = (hot_kind, hot_tile) {
        let shift = if kind == KernelKind::SpreadSingleDenseDataPsfTg32 {
            4
        } else {
            0
        };
        let ht = HotTileParams {
            tile_x0: tx0 + shift,
            tile_y0: ty0 + shift,
            chunk_iters: HOT_TILE_CHUNK_ITERS,
            _pad: 0,
        };
        // SAFETY: Metal copies the 16-byte `HotTileParams` during the call.
        unsafe {
            encoder.setBytes_length_atIndex(
                std::ptr::NonNull::from(&ht).cast(),
                size_of::<HotTileParams>(),
                17,
            );
        }
    }
    if let Some(bytes) = ramp_bytes {
        // SAFETY: multi-lane ramped PSOs use `[[threadgroup(0)]]`, and `bytes`
        // is nonzero and 16-byte aligned.
        unsafe { encoder.setThreadgroupMemoryLength_atIndex(bytes, 0) };
    }
    if let Some(bytes) = state_bytes {
        // SAFETY: multi-lane multi-route spread PSOs use `[[threadgroup(1)]]`,
        // and `bytes` is nonzero and 16-byte aligned.
        unsafe { encoder.setThreadgroupMemoryLength_atIndex(bytes, 1) };
    }
    if let Some(bytes) = tap_bytes {
        // SAFETY: `FC_CACHE_TAP` PSOs use `[[threadgroup(2)]]`, and `bytes`
        // is nonzero and 16-byte aligned.
        unsafe { encoder.setThreadgroupMemoryLength_atIndex(bytes, 2) };
    }
    encoder.dispatchThreadgroups_threadsPerThreadgroup(
        MTLSize {
            width: bucket.len.div_ceil(samples_per_group),
            height: 1,
            depth: 1,
        },
        MTLSize {
            width: threads,
            height: 1,
            depth: 1,
        },
    );
    Ok(())
}

impl MetalBackend {
    pub(super) fn wait_publish(&mut self) -> Result<(), OperatorError> {
        self.wait_publish_with(true)
    }

    pub(super) fn wait_publish_with(&mut self, prior_ok: bool) -> Result<(), OperatorError> {
        let Some((Command(cmd), grid, svd_publish, target_gen)) = self.pending_publish.take()
        else {
            return Ok(());
        };
        let started = std::time::Instant::now();
        cmd.waitUntilCompleted();
        self.usage.wait += started.elapsed();
        if self.stage_timing {
            self.usage.completed(&cmd, true);
        }
        if cmd.status() == MTLCommandBufferStatus::Error {
            let code = cmd.error().map_or(-1, |e| e.code() as i64);
            let err = OperatorError::Device(DeviceFailure::CommandFailed { code });
            grid.poison(err.clone());
            return Err(err);
        }
        if let Err(err) = self.check_overflow_flag() {
            grid.poison(err.clone());
            return Err(err);
        }
        let svd_result = if let Some(info) = svd_publish {
            super::svd_hi::finish_svd_publish(
                self.device,
                &grid,
                info,
                self.svd_budget,
                self.active_svd_model_bytes,
            )
        } else {
            Ok(())
        };
        let mut meta = grid.lock_meta();
        if let Err(err) = svd_result {
            meta.poisoned.get_or_insert(err.clone());
            return Err(err);
        }
        if prior_ok && meta.poisoned.is_none() {
            meta.published_gen = meta.published_gen.max(target_gen);
        }
        Ok(())
    }

    pub(super) fn drain_grid_svd_hi(&self, grid: &Arc<MetalGrid>) -> Result<(), OperatorError> {
        let mut meta = grid.lock_meta();
        let Some(svd_state) = meta.svd.as_mut() else {
            return Ok(());
        };
        if let Err(err) = super::svd_hi::drain_hi_log(svd_state) {
            meta.poisoned.get_or_insert(err.clone());
            return Err(err);
        }
        Ok(())
    }

    pub(super) fn check_overflow_flag(&mut self) -> Result<(), OperatorError> {
        let flag = self.overflow_flag.as_ref();
        if flag.slice::<u32>(1)[0] != 0 {
            // SAFETY: callers have waited for all GPU commands writing `overflow_flag`,
            // and `self` owns the backend exclusively; any cloned `Arc` held by a
            // `defer_cells_wait` closure only reads after `complete` or on a deferred path.
            unsafe {
                *flag.contents().cast::<u32>().as_ptr() = 0;
            }
            return Err(OperatorError::Device(DeviceFailure::CommandFailed {
                code: -2,
            }));
        }
        Ok(())
    }
}
