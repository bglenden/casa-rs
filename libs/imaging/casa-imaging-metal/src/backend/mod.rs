// SPDX-License-Identifier: LGPL-3.0-or-later
//! [`MetalBackend`]: one dispatch path (prepare on the host, map, commit,
//! complete) over a ring of slots.

use std::ops::Range;

use std::sync::Arc;

mod bounds;
mod compensation;
mod dispatch;
mod fill;
mod fixed;
mod kernels;
mod linear_cube;
mod state;
#[cfg(test)]
mod tests_ilv28;
mod tile;
pub use self::tile::{MetalTuning, uv_tile_order_max_bytes};

use casa_imaging_operator::{
    AccumulatorLayout, ConvolutionFunctionSet, DeviceCells, DeviceFailure, DeviceNativeCells,
    GridAccumulator, GridBackend, GridScalar, GridStorage, HermitianSymmetry, Mode, NativeModel,
    NativeTarget, NativeTerm, OperatorError, PreparedModelGrids, SampleBlock, Work,
};
use casa_numerics::cell_noise::{MetalNoiseParams, MetalNoiseRow, MetalNoiseTerm};
use num_complex::{Complex32, Complex64};
use objc2_foundation::NSRange;
use objc2_metal::{
    MTLBlitCommandEncoder, MTLCommandBuffer, MTLCommandBufferStatus, MTLCommandEncoder,
    MTLCommandQueue, MTLComputeCommandEncoder, MTLSize,
};

pub(super) use self::bounds::BoundsTracker;
use self::compensation::FoldTracker;
use self::fixed::{MetalGrid, ModelCopy, PublishTracker};
pub use self::kernels::DeviceKernels;
pub(super) use self::state::{Command, ring_host_bytes};
use self::state::{Slot, Usage};

use crate::device::{Buffer, Device};
use crate::records::{MAX_POLS, MAX_TERMS, Params, Targets};
use crate::{MAX_SUB, RING, SPLIT};

/// The fewest samples in one sub-block: an `apply` is cut into at least
/// [`SPLIT`] sub-blocks once it exceeds [`NO_SPLIT_MAX_SAMPLES`].
const MIN_SUB: usize = 512;
/// Small blocks stay in a single command buffer instead of splitting into
/// [`SPLIT`] sub-blocks (cross-apply `defer_grid` still overlaps host prepare
/// with GPU work; Gate 0 M4 measured `1.23–7.16×` faster for `<= 32K` samples).
const NO_SPLIT_MAX_SAMPLES: usize = 32_768;

/// The most taps per kernel cell for which one thread serves a whole
/// sample; wider supports give each sample a SIMD group, bucketed by W-plane
/// table.
pub(super) const THREAD_TAPS: usize = 81;

/// Per-SIMD-group `SimdSpreadState` byte size in `threadgroup(1)`.
pub(super) const SIMD_SPREAD_STATE_BYTES: usize = 240;

/// Per-SIMD-group `SimdSpreadDataPsfState` byte size in `threadgroup(1)`.
pub(super) const SIMD_SPREAD_DATA_PSF_STATE_BYTES: usize = 304;

/// The Metal implementation of [`GridBackend`] for one kernel set.
///
/// Every dispatch is complete when [`GridBackend::apply`] returns, unless
/// the backend defers grid completion
/// ([`Self::with_deferred_grid_completion`]).
/// Inside one `apply` the block is cut into sub-blocks over a ring of
/// slots, so the host locates the samples of one sub-block while the
/// device grids the previous ones. Accumulators must come from
/// [`MetalBackend::accumulator`] (full-plane or Hermitian half-plane);
/// model grids are copied to the device once and the copy is kept in the
/// grids. Grids are `f32` (ADR-0016 decision 6): an `f64` accumulator or
/// model is a programmer error and panics.
///
/// The backend uploads each kernel cell it meets once (sharing uploaded
/// cells across every backend constructed from the same [`DeviceKernels`])
/// and serves only the kernel set it was made for, which outlives it.
pub struct MetalBackend {
    device: &'static Device,
    kernels: DeviceKernels,
    ring: Vec<Slot>,
    next: usize,
    usage: Usage,
    stage_timing: bool,
    /// Whether grid-only work may still run when `apply` returns.
    defer_grid: bool,
    tuning: MetalTuning,
    /// The predictions of a [`Work::PredictNative`] batch, which stay on
    /// the device for the native model.
    batch: Buffer,
    /// Per-plane dirty rectangles and `128×128` tile bitsets for deferred
    /// compensated folds (#991) on TwoSum fallback blocks.
    fold_tracker: FoldTracker,
    /// Reusable host preparation and bucketing scratch buffers.
    fill_scratch: fill::FillScratch,
    /// Committed `fold_grid_tiles` / rescale / conversion commands pending completion.
    fold_commands: Vec<Command>,
    /// Active fixed-point accumulator pending GPU `publish_fixed_to_f32` (#991).
    publish_tracker: PublishTracker,
    /// Staging buffer holding per-block `inv_scale` values for `publish_fixed_to_f32`.
    publish_scales: Buffer,
    /// In-flight GPU publish command and target generation.
    pending_publish: Option<(Command, Arc<MetalGrid>, u64)>,
    /// Single 16-byte `atomic_uint` guard trapping unexpected GPU fixed-point overflow.
    overflow_flag: Buffer,
    /// Chronologically latest grid-writing command committed to the shared
    /// queue (spread, rescale, fold, or publish), used by `DeviceCells::defer`.
    last_committed: Option<Command>,
    /// Last auxiliary command (e.g., `zero_native_cells` blit).
    aux_command: Option<Command>,
    /// The rows and terms of the last cell noise added
    /// ([`Self::add_cell_noise`]), made at the first and grown to the
    /// largest ([`crate::noise_bytes`]), and its command: the buffers are
    /// rewritten only once it has completed.
    noise_rows: Option<Buffer>,
    noise_terms: Option<Buffer>,
    noise_command: Option<Command>,
}

/// Opaque handle to a committed GPU command buffer returned by
/// [`MetalBackend::last_command_token`], used to wait for that specific
/// command (and everything committed before it on the shared queue) via
/// [`MetalBackend::wait_command_token`] without waiting for later commands.
#[derive(Clone)]
pub struct CommandToken(Command);

/// Host parallel loop callback: invokes `body(index)` for each `0..count`.
pub type ParallelFor<'a> = &'a (dyn Fn(usize, &(dyn Fn(usize) + Sync)) + Sync);

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Kernel {
    Spread,
    /// Fused Data and PSF weight spread (separable single-lane, dense
    /// single-lane, or dense/wide SIMD-group).
    SpreadDataPsf,
    Predict,
    Residual,
    /// Pass 1 of UV-tiled `residual`: gather and write residuals to `slot.out`.
    ResidualPredictOnly,
    /// Single-pass gather -> `DeviceNativeCells` + residual spread.
    PredictAndGridResidual,
    /// Fused 2-plane linear-cube residual spread (bypasses `BlockPrediction`).
    LinearCubeResidual,
    /// [`Kernel::Predict`] into the backend's batch buffer, phasor applied.
    PredictNative,
    /// The model at native cells from the batch buffer.
    NativeModel,
    /// [`Kernel::Spread`] of values less the model at native cells.
    NativeResidual,
}

/// What the host does with a slot's output once its command completes.
pub(super) enum Readback<'o> {
    None,
    /// `out = P · e^{−iφ}`.
    Prediction(&'o mut [Complex32]),
    /// `out = r · e^{−iφ} / W`, zero for a zero weight.
    Residual(&'o mut [Complex32]),
}

impl MetalBackend {
    /// A backend on the system's Metal device with its own kernel copy for
    /// `kernels`; with `stage_timing` it logs its usage when it drops
    /// ([`crate::METAL_STAGE_TIMING`]).
    pub fn new(
        kernels: &dyn ConvolutionFunctionSet,
        stage_timing: bool,
    ) -> Result<Self, OperatorError> {
        let shared = DeviceKernels::new(kernels)?;
        Self::with_kernels(&shared, stage_timing)
    }

    /// A backend on the system's Metal device sharing `kernels` across
    /// owners and predictors in a pass (#794); with `stage_timing` it logs
    /// its usage when it drops ([`crate::METAL_STAGE_TIMING`]).
    pub fn with_kernels(
        kernels: &DeviceKernels,
        stage_timing: bool,
    ) -> Result<Self, OperatorError> {
        let device = kernels.device();
        let mut ring = Vec::with_capacity(RING);
        for _ in 0..RING {
            ring.push(Slot {
                command: None,
                fold_command: None,
                reads_back: false,
                range: 0..0,
                capacity: 0,
                npol: 0,
                all_separable: false,
                records: device.buffer(0)?,
                values: device.buffer(0)?,
                weights: device.buffer(0)?,
                norms: device.buffer(0)?,
                out: device.buffer(0)?,
                sources: device.buffer(0)?,
                order: device.buffer(0)?,
                tile_order: device.buffer(0)?,
                scales: device.buffer(0)?,
                buckets: Vec::new(),
                tile_plan: tile::TilePlan::default(),
            });
        }
        Ok(Self {
            device,
            kernels: kernels.clone(),
            ring,
            next: 0,
            usage: Usage::default(),
            stage_timing,
            defer_grid: false,
            tuning: MetalTuning::default(),
            batch: device.buffer(0)?,
            fold_tracker: FoldTracker::new(),
            fill_scratch: fill::FillScratch::new(),
            fold_commands: Vec::new(),
            publish_tracker: PublishTracker::new(),
            publish_scales: device.buffer(0)?,
            pending_publish: None,
            overflow_flag: device.buffer(0)?,
            last_committed: None,
            aux_command: None,
            noise_rows: None,
            noise_terms: None,
            noise_command: None,
        })
    }

    /// Total device bytes of an accumulator for `layout`: primary `Complex32`
    /// grid plus two compensated rounding-loss grids (full-plane or
    /// Hermitian half-plane).
    #[must_use]
    pub const fn grid_bytes(layout: &AccumulatorLayout) -> u64 {
        let cells = layout.cells() as u64;
        cells
            .saturating_mul(size_of::<Complex32>() as u64)
            .saturating_add(crate::accumulator_extra_bytes(cells))
    }

    /// This backend, leaving grid-only work ([`Work::Grid`],
    /// [`Work::ResidualGrid`] without residual samples, and
    /// [`Self::predict_and_grid_residual`]) running on the device when
    /// `apply` returns, so the host can prepare the next work meanwhile.
    #[must_use]
    pub fn with_deferred_grid_completion(mut self) -> Self {
        self.defer_grid = true;
        self
    }

    /// Override runtime specialization and UV-tiling knobs ([`MetalTuning`]).
    #[must_use]
    pub fn with_tuning(mut self, tuning: MetalTuning) -> Self {
        self.tuning = tuning;
        self
    }

    /// Handle to the chronologically latest command committed to this
    /// backend's queue (compute, fold, or [`Self::zero_native_cells`] blit),
    /// if any command is still tracked since the last [`Self::complete`] or
    /// [`Self::reset_accumulators`].
    #[must_use]
    pub fn last_command_token(&self) -> Option<CommandToken> {
        self.last_committed.clone().map(CommandToken)
    }

    /// Wait for `token` (and all earlier commands on the shared queue) to
    /// finish without waiting for commands committed after `token`.
    ///
    /// GPU time is recorded once when the backend later retires the command
    /// through [`Self::complete`] or ring slot reuse.
    ///
    /// # Errors
    ///
    /// [`OperatorError::Device`] when `token` failed on the device.
    pub fn wait_command_token(&mut self, token: CommandToken) -> Result<(), OperatorError> {
        let Command(command) = token.0;
        let started = std::time::Instant::now();
        command.waitUntilCompleted();
        self.usage.wait += started.elapsed();
        if command.status() == MTLCommandBufferStatus::Error {
            let code = command.error().map_or(-1, |error| error.code() as i64);
            self.usage.failed = true;
            return Err(OperatorError::Device(DeviceFailure::CommandFailed { code }));
        }
        Ok(())
    }

    /// Flush any deferred compensated folds, wait for every dispatch still
    /// running, and report the first that failed.
    ///
    /// # Errors
    ///
    /// [`OperatorError::Device`] when a dispatch failed on the device.
    pub fn complete(&mut self) -> Result<(), OperatorError> {
        let mut result = self.flush_folds(true).map(|_| ());
        if result.is_ok() {
            result = self.flush_fixed_publishes();
        }
        for slot in 0..RING {
            let waited = self.wait(slot).map(|_| ());
            if result.is_ok() {
                result = waited;
            }
        }
        let folds = self.wait_folds();
        if result.is_ok() {
            result = folds;
        }
        let published = self.wait_publish();
        if result.is_ok() {
            result = published;
        }
        let aux = self.wait_aux();
        if result.is_ok() {
            result = aux;
        }
        let noise = self.wait_noise();
        if result.is_ok() {
            result = noise;
        }
        let overflow = self.check_overflow_flag();
        if result.is_ok() {
            result = overflow;
        }
        self.last_committed = None;
        self.usage.failed |= result.is_err();
        result
    }

    /// Drain pending GPU work, clear deferred fold-tracking state (skipping
    /// redundant final folds on grids being zeroed), and zero every
    /// accumulator in `accumulators` (cells, compensation tails, and `sumwt`)
    /// so this backend and its accumulators can be reused across major cycles
    /// without buffer reallocation churn.
    ///
    /// Passing an empty slice drains pending work and clears deferred fold
    /// state.
    ///
    /// # Errors
    ///
    /// [`OperatorError::Device`] when an earlier deferred dispatch failed.
    pub fn reset_accumulators(
        &mut self,
        accumulators: &mut [GridAccumulator],
    ) -> Result<(), OperatorError> {
        let tracked_ptr = self
            .fold_tracker
            .tracked_grid_ptr()
            .or_else(|| self.publish_tracker.tracked_ptr());
        let clearing_tracked = accumulators.is_empty()
            || tracked_ptr.is_some_and(|ptr| {
                accumulators.iter().any(|acc| {
                    acc.storage()
                        .device()
                        .and_then(|c| c.owner().downcast_ref::<Arc<MetalGrid>>())
                        .is_some_and(|g| g.ptr_id() == ptr)
                })
            });
        let mut result = if clearing_tracked {
            self.fold_tracker.clear();
            self.publish_tracker.clear();
            Ok(())
        } else {
            self.flush_folds(true)
                .map(|_| ())
                .and_then(|()| self.flush_fixed_publishes())
        };
        for slot in 0..RING {
            let waited = self.wait(slot).map(|_| ());
            if result.is_ok() {
                result = waited;
            }
        }
        let folds = self.wait_folds();
        if result.is_ok() {
            result = folds;
        }
        let published = self.wait_publish();
        if result.is_ok() {
            result = published;
        }
        let aux = self.wait_aux();
        if result.is_ok() {
            result = aux;
        }
        let noise = self.wait_noise();
        if result.is_ok() {
            result = noise;
        }
        self.overflow_flag.slice_mut::<u32>(1)[0] = 0;
        for acc in accumulators {
            acc.reset();
            if let Some(grid) = acc
                .storage()
                .device()
                .and_then(|c| c.owner().downcast_ref::<Arc<MetalGrid>>())
            {
                grid.lock_meta().reset();
            }
        }
        self.last_committed = None;
        self.usage.failed |= result.is_err();
        result
    }

    /// Zero the first `len` `Complex32` elements of `cells` on the GPU using
    /// a blit command on the shared queue (no host sync; ordered before later
    /// compute commands).
    ///
    /// # Errors
    ///
    /// [`OperatorError::Device`] if command encoding fails.
    ///
    /// # Panics
    ///
    /// When `cells` are not from [`Self::native_cells`] or `len > cells.len()`.
    pub fn zero_native_cells(
        &mut self,
        cells: &DeviceNativeCells,
        len: usize,
    ) -> Result<(), OperatorError> {
        assert!(
            len <= cells.len(),
            "zero_native_cells length exceeds buffer"
        );
        if len == 0 {
            return Ok(());
        }
        let native = cells
            .owner()
            .downcast_ref::<Buffer>()
            .expect("zero_native_cells requires cells from MetalBackend::native_cells");
        let bytes = len * size_of::<Complex32>();
        let failed = OperatorError::Device(DeviceFailure::CommandFailed { code: -1 });
        let device = self.device;
        let command = objc2::rc::autoreleasepool(|_| {
            let command = device.queue.commandBuffer().ok_or(failed.clone())?;
            let encoder = command.blitCommandEncoder().ok_or(failed)?;
            encoder.fillBuffer_range_value(&native.raw, NSRange::new(0, bytes), 0);
            encoder.endEncoding();
            command.commit();
            Ok::<_, OperatorError>(Command(command))
        })?;
        self.last_committed = Some(command.clone());
        // Retire a previous aux command if already done; wait only if needed
        // in complete().
        if let Some(prev) = self.aux_command.replace(command) {
            let status = prev.0.status();
            if status == MTLCommandBufferStatus::Error {
                let code = prev.0.error().map_or(-1, |e| e.code() as i64);
                return Err(OperatorError::Device(DeviceFailure::CommandFailed { code }));
            }
        }
        Ok(())
    }

    fn wait_aux(&mut self) -> Result<(), OperatorError> {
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
    fn wait_noise(&mut self) -> Result<(), OperatorError> {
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

    /// Add the noise of `terms`, in order, to every sample of the first
    /// `rows.len()` rows of `cells`, `channels × correlations` complex
    /// samples a row, on the device.
    ///
    /// # Errors
    ///
    /// A device failure.
    ///
    /// # Panics
    ///
    /// When `cells` are not from [`Self::native_cells`] or hold fewer than
    /// the rows' samples.
    pub fn add_cell_noise(
        &mut self,
        cells: &DeviceNativeCells,
        rows: &[MetalNoiseRow],
        terms: &[MetalNoiseTerm],
        (channels, correlations): (usize, usize),
    ) -> Result<(), OperatorError> {
        let samples = rows.len() * channels * correlations;
        assert!(samples <= cells.len(), "the cells hold every row's samples");
        if samples == 0 || terms.is_empty() {
            return Ok(());
        }
        let native = cells
            .owner()
            .downcast_ref::<Buffer>()
            .expect("the Metal backend adds noise to cells from MetalBackend::native_cells");
        self.wait_noise()?;
        let device = self.device;
        let noise_rows = holding(&mut self.noise_rows, device, size_of_val(rows))?;
        noise_rows
            .slice_mut::<MetalNoiseRow>(rows.len())
            .copy_from_slice(rows);
        let noise_terms = holding(&mut self.noise_terms, device, size_of_val(terms))?;
        noise_terms
            .slice_mut::<MetalNoiseTerm>(terms.len())
            .copy_from_slice(terms);
        let count = |value: usize| u32::try_from(value).expect("noise shapes fit u32");
        let params = MetalNoiseParams {
            rows: count(rows.len()),
            channels: count(channels),
            correlations: count(correlations),
            terms: count(terms.len()),
        };
        let threads = rows.len() * channels * correlations.div_ceil(2);
        let failed = OperatorError::Device(DeviceFailure::CommandFailed { code: -1 });
        let pipeline = &device.noise;
        let (noise_rows, noise_terms) = (&*noise_rows, &*noise_terms);
        let command = objc2::rc::autoreleasepool(|_| {
            let command = device.queue.commandBuffer().ok_or(failed.clone())?;
            let encoder = command.computeCommandEncoder().ok_or(failed)?;
            encoder.setComputePipelineState(&pipeline.state);
            for (buffer, index) in [(native, 0), (noise_rows, 1), (noise_terms, 2)] {
                // SAFETY: the command buffer retains every buffer it binds;
                // the host rewrites the rows and terms only after this
                // command completes (`wait_noise`), and only device
                // commands write the cells. Indices match the kernel.
                unsafe { encoder.setBuffer_offset_atIndex(Some(&buffer.raw), 0, index) };
            }
            let pointer = std::ptr::NonNull::from(&params).cast();
            // SAFETY: Metal copies the params' bytes during the call.
            unsafe { encoder.setBytes_length_atIndex(pointer, size_of::<MetalNoiseParams>(), 3) };
            encoder.dispatchThreadgroups_threadsPerThreadgroup(
                MTLSize {
                    width: threads.div_ceil(pipeline.threads),
                    height: 1,
                    depth: 1,
                },
                MTLSize {
                    width: pipeline.threads,
                    height: 1,
                    depth: 1,
                },
            );
            encoder.endEncoding();
            command.commit();
            Ok::<_, OperatorError>(command)
        })?;
        self.noise_command = Some(Command(command));
        Ok(())
    }

    /// `len` zeroed model values at native cells (`npol` per cell) in memory
    /// the device addresses, for [`Work::PredictNative`],
    /// [`Work::NativeResidualGrid`], or [`Self::predict_and_grid_residual`].
    pub fn native_cells(len: usize) -> Result<DeviceNativeCells, OperatorError> {
        let device = Device::shared()?;
        let buffer = device.buffer(len * size_of::<Complex32>())?;
        let pointer = buffer.contents().cast::<Complex32>();
        // SAFETY: the buffer holds `len` zeroed, aligned complex values and
        // lives as long as its owner box (and as long as any command that
        // binds it, which Metal retains); only device commands write it.
        Ok(unsafe { DeviceNativeCells::new(pointer, len, Box::new(buffer)) })
    }

    /// A zeroed accumulator for `layout` (full-plane or Hermitian half-plane)
    /// whose cells live in memory the device addresses ([`GridStorage::Device`]).
    pub fn accumulator(layout: AccumulatorLayout) -> Result<GridAccumulator, OperatorError> {
        let device = Device::shared()?;
        let cells = layout.cells();
        let extra = crate::accumulator_extra_bytes(cells as u64) as usize;
        if cells > u32::MAX as usize / 2 {
            return Err(OperatorError::Device(DeviceFailure::Allocation {
                bytes: Self::grid_bytes(&layout),
            }));
        }
        let buffer = device.buffer(cells * size_of::<Complex32>() + extra)?;
        let pointer = buffer.contents().cast::<Complex32>();
        let clear_len = cells + extra / size_of::<Complex32>();
        let grid = MetalGrid::new(buffer, &layout);
        // SAFETY: the buffer holds `cells` zeroed, 16-byte aligned complex
        // values plus `extra` bytes of zeroed fixed-point/TwoSum scratch and
        // lives as long as its `Arc<MetalGrid>` owner.
        let cells = unsafe { DeviceCells::new(pointer, cells, clear_len, Box::new(grid)) };
        Ok(GridAccumulator::with_storage(
            layout,
            GridStorage::Device(cells),
        ))
    }

    /// Bytes the shared kernel store holds for uploaded kernel copies.
    #[must_use]
    pub fn kernel_bytes_held(&self) -> u64 {
        self.kernels.bytes_held()
    }

    /// The constants of one dispatch over `targets`; `weighted` spreads the
    /// weights (PSF and weight image) instead of the values.
    pub(super) fn params(
        &self,
        cf: &dyn ConvolutionFunctionSet,
        block: &SampleBlock<'_>,
        targets: &Targets<'_>,
        weighted: bool,
    ) -> Params {
        let mueller = cf.mueller();
        let gpols = mueller.grid_pols();
        assert!(
            gpols <= MAX_POLS && block.npol <= MAX_POLS,
            "the Metal kernels serve at most {MAX_POLS} polarizations"
        );
        let adjoint_hp = targets
            .adjoint
            .as_ref()
            .is_some_and(|(layout, _)| layout.is_half_plane());
        let model_hp = targets.model.is_some_and(AccumulatorLayout::is_half_plane);
        assert!(
            !(adjoint_hp || model_hp) || cf.hermitian_symmetry() != HermitianSymmetry::None,
            "half-plane Metal grids require Hermitian symmetry"
        );
        let table = |forward: bool| {
            [false, true].map(|w_positive| {
                crate::records::RouteTable::of(mueller.table(w_positive, forward))
            })
        };
        let shape =
            |extent: [usize; 2]| extent.map(|n| u32::try_from(n).expect("grid extent fits u32"));
        let model_terms = targets.model.map_or(0, AccumulatorLayout::terms);
        let (terms, term_base, term_count, tile) = match &targets.adjoint {
            Some((layout, range)) => (layout.terms(), range.start, range.len(), layout.tile()),
            None => {
                let model = targets.model.expect("a prediction has model grids");
                (model_terms, 0, model_terms, model.tile())
            }
        };
        let model_tile = targets.model.map_or(tile, AccumulatorLayout::tile);
        let grid_shape = targets.adjoint.as_ref().map_or_else(
            || targets.model.expect("a target").geometry().grid_shape(),
            |(layout, _)| layout.geometry().grid_shape(),
        );
        assert!(
            term_count <= MAX_TERMS,
            "the Metal kernels serve at most {MAX_TERMS} terms"
        );
        Params {
            samples: 0,
            npol: block.npol as u32,
            gpols: gpols as u32,
            terms: terms as u32,
            term_base: term_base as u32,
            term_count: term_count as u32,
            model_terms: model_terms as u32,
            weighted: u32::from(weighted),
            write_residual: 0,
            lanes: 0,
            batch_offset: 0,
            native: 0,
            add: 0,
            stride: 0,
            tile_shape: shape(tile.shape),
            tile_origin: shape(tile.origin),
            grid_shape: shape(grid_shape),
            model_shape: shape(model_tile.shape),
            model_origin: shape(model_tile.origin),
            adjoint: table(false),
            forward: table(true),
            compensation: targets
                .adjoint
                .as_ref()
                .map_or(0, |(layout, _)| 2 * layout.cells() as u64),
            ramp_stride: 0,
            psf_term_base: 0,
            psf_term_count: 0,
            bucket_offset: 0,
            use_order: 0,
            ilv28: 0,
            uv_clip_low: [0; 2],
            uv_clip_high: [0; 2],
            tap_cache_stride: 0,
            _pad_tile: 0,
        }
    }

    /// Prepare, commit and complete `kernel` over every sample of `parts`.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn run(
        &mut self,
        kernel: Kernel,
        cf: &dyn ConvolutionFunctionSet,
        parts: &[SampleBlock<'_>],
        cell_indices: Option<&[&[u32]]>,
        linear_pairs: Option<&[&[crate::LinearCubePair]]>,
        targets: &Targets<'_>,
        mut sumwt: Option<&mut [f64]>,
        cells: Option<&DeviceCells>,
        model: Option<&ModelCopy>,
        native: Option<&Buffer>,
        mut readback: Readback<'_>,
        leave_running: bool,
        params: Params,
        parallel: Option<ParallelFor<'_>>,
    ) -> Result<(), OperatorError> {
        let grid = cells.map(|cells| {
            cells
                .owner()
                .downcast_ref::<Arc<MetalGrid>>()
                .expect("the Metal backend grids into accumulators from MetalBackend::accumulator")
        });
        let model_buf = model.map(|m| &m.buffer);
        let model_info = model.map(|m| (m.max_abs, m.has_nonfinite));
        let half_plane = targets
            .adjoint
            .as_ref()
            .is_some_and(|(l, _)| l.is_half_plane())
            || targets.model.is_some_and(AccumulatorLayout::is_half_plane);
        let plane_count = targets
            .adjoint
            .as_ref()
            .map_or(0, |(layout, _)| layout.planes().len());
        let reads_back = !matches!(readback, Readback::None);
        assert!(
            !reads_back || parts.len() == 1,
            "work read back is one block's"
        );
        let defer = self.defer_grid && !reads_back && cells.is_some();
        let samples = parts.iter().map(SampleBlock::len).sum::<usize>();
        let sub = if samples <= NO_SPLIT_MAX_SAMPLES {
            MAX_SUB
        } else {
            samples.div_ceil(SPLIT).clamp(MIN_SUB, MAX_SUB)
        };
        self.usage.applies += 1;
        self.usage.samples += samples as u64;
        if matches!(
            kernel,
            Kernel::Predict
                | Kernel::PredictNative
                | Kernel::Residual
                | Kernel::PredictAndGridResidual
                | Kernel::LinearCubeResidual
        ) {
            self.usage.predicted += samples as u64;
        }
        self.usage.sub_blocks += samples.div_ceil(sub) as u64;
        if let Some(grid) = grid {
            self.detect_direct_reset(grid, sumwt.as_deref());
            self.ensure_publish_target(grid)?;
            self.prepare_fold_target(&grid.buffer, &params, plane_count)?;
        }

        let mut used_twosum = false;
        let dispatched = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let mut segments = Vec::new();
            let (mut part, mut offset, mut start) = (0, 0, 0);
            while start < samples {
                segments.clear();
                let mut count = 0;
                while count < sub && part < parts.len() {
                    let take = (parts[part].len() - offset).min(sub - count);
                    if take > 0 {
                        segments.push((part, offset..offset + take));
                    }
                    count += take;
                    offset += take;
                    if offset == parts[part].len() {
                        (part, offset) = (part + 1, 0);
                    }
                }
                let slot = self.next;
                self.next = (self.next + 1) % RING;
                self.retire(slot, &parts[0], &mut readback)?;
                let started = std::time::Instant::now();
                for (part, range) in &segments {
                    self.usage.uploaded_cells +=
                        self.kernels
                            .learn(cf, &parts[*part], range.clone(), targets)?;
                    if let Some(pairs) = linear_pairs {
                        self.usage.uploaded_cells +=
                            self.kernels
                                .learn_linear_pairs(cf, pairs[*part], range.clone())?;
                    }
                }
                let scan = grid.map(|g| fill::FillScan {
                    params: &params,
                    model_info,
                    num_blocks: g.dims.num_blocks(),
                });
                let filled = self.fill(
                    slot,
                    kernel,
                    cf,
                    parts,
                    cell_indices,
                    linear_pairs,
                    &segments,
                    targets,
                    sumwt.as_deref_mut(),
                    scan,
                    parallel,
                );
                self.usage.prepare += started.elapsed();
                filled?;
                let dirty = std::mem::replace(
                    &mut self.fill_scratch.merged_dirty,
                    crate::records::DirtyBatch::empty(),
                );
                let bounds = std::mem::replace(
                    &mut self.fill_scratch.merged_bounds,
                    fixed::BlockBounds::empty(),
                );
                if let (Some(grid), Some(sw)) = (grid, sumwt.as_deref()) {
                    grid.lock_meta().record_sumwt(sw);
                }
                let step = (|| -> Result<bool, OperatorError> {
                    let (use_fixed, layout_code) = if let Some(grid) = grid {
                        self.prepare_fixed_for_dispatch(
                            slot, kernel, grid, &dirty, &bounds, &params,
                        )?
                    } else {
                        (false, 0)
                    };
                    let mut dispatch_params = params;
                    dispatch_params.ilv28 = layout_code;
                    self.commit(
                        slot,
                        kernel,
                        grid.map(Arc::as_ref),
                        model_buf,
                        native,
                        dispatch_params,
                        start..start + count,
                        dirty.has_ramp,
                        half_plane,
                        use_fixed,
                    )?;
                    self.ring[slot].reads_back = reads_back;
                    if grid.is_some() && !use_fixed {
                        used_twosum = true;
                        self.record_and_maybe_fold(&dirty)?;
                    }
                    Ok(use_fixed)
                })();
                self.fill_scratch.merged_dirty = dirty;
                self.fill_scratch.merged_bounds = bounds;
                step?;
                start += count;
            }
            if grid.is_some() && !defer {
                if used_twosum || self.fold_tracker.has_dirty() {
                    self.flush_folds(true)?;
                }
                self.flush_fixed_publishes()?;
            }
            Ok::<_, OperatorError>(())
        }));
        if leave_running && matches!(dispatched, Ok(Ok(()))) {
            return Ok(());
        }
        if defer && matches!(dispatched, Ok(Ok(()))) {
            if let Some(command) = self.last_committed.clone() {
                let cells = cells.expect("deferred work has cells");
                let grid_arc = Arc::clone(grid.expect("deferred work has grid"));
                let target_gen = grid_arc.lock_meta().write_gen;
                // SAFETY: every command that writes these cells goes to the
                // shared queue in commit order; waiting on the latest
                // committed command ensures all prior writes completed, and
                // `publish_cpu_if_needed` publishes any deferred fixed-point
                // tiles if the caller reads cells without `complete()`.
                unsafe {
                    cells.defer(Box::new(move || {
                        command.wait_until_completed();
                        grid_arc.publish_cpu_if_needed(target_gen);
                    }));
                }
            }
            return Ok(());
        }
        if dispatched.is_err() {
            self.fold_tracker.clear();
            let _ = self.flush_fixed_publishes();
        }
        let mut drained = Ok(());
        for slot in 0..RING {
            let retired = self.retire(slot, &parts[0], &mut readback);
            if drained.is_ok() {
                drained = retired;
            }
        }
        let folds = self.wait_folds();
        if drained.is_ok() {
            drained = folds;
        }
        let published = self.wait_publish();
        if drained.is_ok() {
            drained = published;
        }
        let overflow = self.check_overflow_flag();
        if drained.is_ok() {
            drained = overflow;
        }
        let result = match dispatched {
            Ok(outcome) => outcome.and(drained),
            Err(panic) => {
                self.usage.failed = true;
                std::panic::resume_unwind(panic)
            }
        };
        self.usage.failed |= result.is_err();
        result
    }

    /// Wait for slot `slot`'s command, if any: the samples whose output it
    /// reads back, when it reads any.
    fn wait(&mut self, slot: usize) -> Result<Option<Range<usize>>, OperatorError> {
        let slot = &mut self.ring[slot];
        let Some(command) = slot.command.take() else {
            return Ok(None);
        };
        let fold = slot.fold_command.take();
        let commands = [(Some(command), false), (fold, true)];
        let started = std::time::Instant::now();
        let mut failure = None;
        for (command, is_fold) in commands {
            let Some(Command(command)) = command else {
                continue;
            };
            command.waitUntilCompleted();
            if self.stage_timing {
                self.usage.completed(&command, is_fold);
            }
            if command.status() == MTLCommandBufferStatus::Error {
                let code = command.error().map_or(-1, |error| error.code() as i64);
                failure.get_or_insert(OperatorError::Device(DeviceFailure::CommandFailed { code }));
            }
        }
        self.usage.wait += started.elapsed();
        if let Some(error) = failure {
            return Err(error);
        }
        Ok(slot.reads_back.then(|| slot.range.clone()))
    }

    /// Wait for slot `slot`'s command, if any, and read its output back.
    fn retire(
        &mut self,
        slot: usize,
        block: &SampleBlock<'_>,
        readback: &mut Readback<'_>,
    ) -> Result<(), OperatorError> {
        let Some(range) = self.wait(slot)? else {
            return Ok(());
        };
        let slot = &self.ring[slot];
        let npol = block.npol;
        let device = slot.out.slice::<Complex32>(range.len() * npol);
        let (out, residual) = match readback {
            Readback::None => return Ok(()),
            Readback::Prediction(out) => (out, false),
            Readback::Residual(out) => (out, true),
        };
        for (local, index) in range.enumerate() {
            let phase = block.placements[index].phase;
            let phasor = if phase == 0.0 {
                Complex64::new(1.0, 0.0)
            } else {
                Complex64::from_polar(1.0, -phase)
            };
            for vpol in 0..npol {
                let value = device[local * npol + vpol];
                let value = Complex64::new(f64::from(value.re), f64::from(value.im));
                let value = if phase == 0.0 { value } else { value * phasor };
                let value = if residual {
                    let weight = f64::from(block.weights[index * npol + vpol]);
                    if weight == 0.0 {
                        Complex64::default()
                    } else {
                        value / weight
                    }
                } else {
                    value
                };
                out[index * npol + vpol] = Complex32::new(value.re as f32, value.im as f32);
            }
        }
        Ok(())
    }

    /// The device copy of `model` (and its magnitude/finiteness summary),
    /// made once and kept in the grids.
    pub(super) fn model_copy<'m>(
        &self,
        model: &'m PreparedModelGrids,
    ) -> Result<&'m ModelCopy, OperatorError> {
        let device = self.device;
        model
            .device_copy(|storage| {
                ModelCopy::scan_and_upload(device, <f32 as GridScalar>::cells(storage))
            })
            .as_ref()
            .map_err(Clone::clone)
    }
}

impl Drop for MetalBackend {
    fn drop(&mut self) {
        let _ = self.complete();
        if self.stage_timing {
            self.usage.log();
        }
    }
}

/// `buffer`, made, or remade when it holds fewer than `bytes`; the old one
/// is released first, so the two are never held at once.
fn holding<'b>(
    buffer: &'b mut Option<Buffer>,
    device: &Device,
    bytes: usize,
) -> Result<&'b mut Buffer, OperatorError> {
    if buffer.as_ref().is_none_or(|held| held.bytes < bytes) {
        *buffer = None;
        *buffer = Some(device.buffer(bytes)?);
    }
    Ok(buffer.as_mut().expect("made above"))
}

/// The device cells of an accumulator from [`MetalBackend::accumulator`].
pub(super) fn device_cells(storage: &GridStorage) -> &DeviceCells {
    storage
        .device()
        .expect("the Metal backend grids into accumulators from MetalBackend::accumulator")
}

impl GridBackend for MetalBackend {
    fn apply(
        &mut self,
        block: &SampleBlock<'_>,
        cf: &dyn ConvolutionFunctionSet,
        work: Work<'_>,
    ) -> Result<(), OperatorError> {
        self.apply_parts(std::slice::from_ref(block), cf, work)
    }
}

impl MetalBackend {
    /// [`GridBackend::apply`] over `parts` taken as one block in order.
    ///
    /// # Errors
    ///
    /// As [`GridBackend::apply`].
    pub fn apply_parts(
        &mut self,
        parts: &[SampleBlock<'_>],
        cf: &dyn ConvolutionFunctionSet,
        work: Work<'_>,
    ) -> Result<(), OperatorError> {
        self.apply_parts_parallel(parts, cf, work, None)
    }

    /// As [`Self::apply_parts`], optionally fanning host-side record
    /// preparation across `parallel`.
    ///
    /// # Errors
    ///
    /// As [`GridBackend::apply`].
    pub fn apply_parts_parallel(
        &mut self,
        parts: &[SampleBlock<'_>],
        cf: &dyn ConvolutionFunctionSet,
        work: Work<'_>,
        parallel: Option<ParallelFor<'_>>,
    ) -> Result<(), OperatorError> {
        assert!(
            self.kernels.matches_cf(cf),
            "a Metal backend serves the kernel set it was made for"
        );
        for part in parts {
            assert_eq!(
                part.npol,
                cf.mueller().visibility_pols(),
                "block polarizations must match the kernel set routing"
            );
        }
        if let Work::PredictNative {
            grids,
            terms,
            model,
            add,
        } = work
        {
            let [block] = parts else {
                panic!("a native prediction is one block");
            };
            let NativeTarget::Device(cells) = model else {
                panic!(
                    "the Metal backend forms the model in cells from MetalBackend::native_cells"
                );
            };
            return self.predict_native(cf, block, grids, terms, cells, add, parallel);
        }
        if parts.iter().all(SampleBlock::is_empty) {
            return Ok(());
        }
        match work {
            Work::Grid { mode, acc } => self.grid(cf, parts, mode, acc, parallel),
            Work::Predict { model, out } => {
                let [block] = parts else {
                    panic!("a prediction read back is one block");
                };
                self.predict(cf, block, model, out, parallel)
            }
            Work::ResidualGrid {
                model,
                acc,
                residual_out,
            } => self.residual(cf, parts, model, acc, residual_out, parallel),
            Work::NativeResidualGrid { model, acc } => {
                let NativeModel::Device(cells) = model else {
                    panic!(
                        "the Metal backend reads the model from cells from MetalBackend::native_cells"
                    );
                };
                self.native_residual(cf, parts, cells, acc, parallel)
            }
            Work::PredictNative { .. } => unreachable!("dispatched above"),
        }
    }

    /// Single-pass predict-and-grid-residual for single-domain direct/nearest
    /// `savemodel`: gathers `P_shifted` from `model`, writes
    /// `P_shifted · e^{−iφ}` into `predicted_out` at `cell_indices[p][i]`
    /// (skipping [`casa_imaging_operator::NO_CELL`], even when a sample's
    /// imaging weight is zero), and spreads `values − P_shifted · weights`
    /// into `acc` in one GPU pass.
    ///
    /// Call [`Self::complete`] before reading `predicted_out.host_cells()`.
    ///
    /// # Errors
    ///
    /// As [`GridBackend::apply`].
    #[allow(clippy::too_many_arguments)]
    pub fn predict_and_grid_residual(
        &mut self,
        parts: &[SampleBlock<'_>],
        cell_indices: &[&[u32]],
        cf: &dyn ConvolutionFunctionSet,
        model: &PreparedModelGrids,
        acc: &mut GridAccumulator,
        predicted_out: &DeviceNativeCells,
        parallel: Option<ParallelFor<'_>>,
    ) -> Result<(), OperatorError> {
        assert!(
            self.kernels.matches_cf(cf),
            "a Metal backend serves the kernel set it was made for"
        );
        assert_eq!(
            parts.len(),
            cell_indices.len(),
            "cell_indices must have one slice per SampleBlock"
        );
        for (part, indices) in parts.iter().zip(cell_indices) {
            assert_eq!(
                part.npol,
                cf.mueller().visibility_pols(),
                "block polarizations must match the kernel set routing"
            );
            assert_eq!(
                part.len(),
                indices.len(),
                "cell_indices slice length must match SampleBlock length"
            );
        }
        if parts.iter().all(SampleBlock::is_empty) {
            return Ok(());
        }
        let native = predicted_out
            .owner()
            .downcast_ref::<Buffer>()
            .expect("predict_and_grid_residual requires cells from MetalBackend::native_cells");
        let model_buf = self.model_copy(model)?;
        let (layout, storage, sumwt) = acc.backend_parts();
        let terms = layout
            .term_range(Mode::Data)
            .expect("residual gridding needs the data terms");
        let targets = Targets {
            mode: Mode::Data,
            adjoint: Some((layout, terms)),
            psf_terms: None,
            model: Some(model.layout()),
        };
        let params = self.params(cf, &parts[0], &targets, false);
        self.run(
            Kernel::PredictAndGridResidual,
            cf,
            parts,
            Some(cell_indices),
            None,
            &targets,
            sumwt,
            Some(device_cells(storage)),
            Some(model_buf),
            Some(native),
            Readback::None,
            false,
            params,
            parallel,
        )
    }

    /// [`Work::Grid`]: spread values (data) or weights (PSF, weight image).
    fn grid(
        &mut self,
        cf: &dyn ConvolutionFunctionSet,
        parts: &[SampleBlock<'_>],
        mode: Mode,
        acc: &mut GridAccumulator,
        parallel: Option<ParallelFor<'_>>,
    ) -> Result<(), OperatorError> {
        let (layout, storage, sumwt) = acc.backend_parts();
        let terms = layout
            .term_range(mode)
            .unwrap_or_else(|| panic!("accumulator holds no {mode:?} terms"));
        let targets = Targets {
            mode,
            adjoint: Some((layout, terms)),
            psf_terms: None,
            model: None,
        };
        let params = self.params(cf, &parts[0], &targets, mode != Mode::Data);
        self.run(
            Kernel::Spread,
            cf,
            parts,
            None,
            None,
            &targets,
            sumwt,
            Some(device_cells(storage)),
            None,
            None,
            Readback::None,
            false,
            params,
            parallel,
        )
    }

    /// [`Work::Predict`]: gather and normalise, phasor applied on read-back.
    fn predict(
        &mut self,
        cf: &dyn ConvolutionFunctionSet,
        block: &SampleBlock<'_>,
        model: &PreparedModelGrids,
        out: &mut [Complex32],
        parallel: Option<ParallelFor<'_>>,
    ) -> Result<(), OperatorError> {
        assert_eq!(
            out.len(),
            block.len() * block.npol,
            "prediction output length"
        );
        let buffer = self.model_copy(model)?;
        let targets = Targets {
            mode: Mode::Data,
            adjoint: None,
            psf_terms: None,
            model: Some(model.layout()),
        };
        let params = self.params(cf, block, &targets, false);
        self.run(
            Kernel::Predict,
            cf,
            std::slice::from_ref(block),
            None,
            None,
            &targets,
            None,
            None,
            Some(buffer),
            None,
            Readback::Prediction(out),
            false,
            params,
            parallel,
        )
    }

    /// [`Work::PredictNative`]: predict the batch into the backend's batch
    /// buffer, then form the model at each term's cell, leaving both running.
    #[allow(clippy::too_many_arguments)]
    fn predict_native(
        &mut self,
        cf: &dyn ConvolutionFunctionSet,
        block: &SampleBlock<'_>,
        grids: &PreparedModelGrids,
        terms: &[NativeTerm],
        cells: &DeviceNativeCells,
        add: bool,
        parallel: Option<ParallelFor<'_>>,
    ) -> Result<(), OperatorError> {
        let native = cells
            .owner()
            .downcast_ref::<Buffer>()
            .expect("the Metal backend forms the model in cells from MetalBackend::native_cells");
        let bytes = block.len() * block.npol * size_of::<Complex32>();
        if self.batch.bytes < bytes {
            self.batch = self.device.buffer(bytes)?;
        }
        let targets = Targets {
            mode: Mode::Data,
            adjoint: None,
            psf_terms: None,
            model: Some(grids.layout()),
        };
        let mut params = self.params(cf, block, &targets, false);
        if !block.is_empty() {
            let buffer = self.model_copy(grids)?;
            self.run(
                Kernel::PredictNative,
                cf,
                std::slice::from_ref(block),
                None,
                None,
                &targets,
                None,
                None,
                Some(buffer),
                None,
                Readback::None,
                true,
                params,
                parallel,
            )?;
        }
        params.add = u32::from(add);
        for part in terms.chunks(MAX_SUB) {
            let slot = self.next;
            self.next = (self.next + 1) % RING;
            self.retire(slot, block, &mut Readback::None)?;
            let started = std::time::Instant::now();
            let ring_slot = &mut self.ring[slot];
            if ring_slot.sources.bytes < size_of_val(part) {
                ring_slot.sources = self.device.buffer(size_of_val(part))?;
            }
            ring_slot
                .sources
                .slice_mut::<NativeTerm>(part.len())
                .copy_from_slice(part);
            self.usage.prepare += started.elapsed();
            self.usage.sub_blocks += 1;
            self.commit(
                slot,
                Kernel::NativeModel,
                None,
                None,
                Some(native),
                params,
                0..part.len(),
                false,
                false,
                false,
            )?;
            self.ring[slot].reads_back = false;
        }
        Ok(())
    }

    /// [`Work::NativeResidualGrid`]: spread each sample's values less the
    /// model at its native endpoints.
    fn native_residual(
        &mut self,
        cf: &dyn ConvolutionFunctionSet,
        parts: &[SampleBlock<'_>],
        cells: &DeviceNativeCells,
        acc: &mut GridAccumulator,
        parallel: Option<ParallelFor<'_>>,
    ) -> Result<(), OperatorError> {
        assert!(
            parts.iter().all(|part| part.sources.len() == part.len()),
            "a native residual block holds every placement's endpoints"
        );
        let native = cells
            .owner()
            .downcast_ref::<Buffer>()
            .expect("the Metal backend reads the model from cells from MetalBackend::native_cells");
        let (layout, storage, sumwt) = acc.backend_parts();
        let terms = layout
            .term_range(Mode::Data)
            .expect("residual gridding needs the data terms");
        let targets = Targets {
            mode: Mode::Data,
            adjoint: Some((layout, terms)),
            psf_terms: None,
            model: None,
        };
        let params = self.params(cf, &parts[0], &targets, false);
        self.run(
            Kernel::NativeResidual,
            cf,
            parts,
            None,
            None,
            &targets,
            sumwt,
            Some(device_cells(storage)),
            None,
            Some(native),
            Readback::None,
            false,
            params,
            parallel,
        )
    }

    /// [`Work::ResidualGrid`]: predict, subtract and spread the residual in
    /// one dispatch, handing the residual samples back when asked.
    fn residual(
        &mut self,
        cf: &dyn ConvolutionFunctionSet,
        parts: &[SampleBlock<'_>],
        model: &PreparedModelGrids,
        acc: &mut GridAccumulator,
        residual_out: Option<&mut [Complex32]>,
        parallel: Option<ParallelFor<'_>>,
    ) -> Result<(), OperatorError> {
        let buffer = self.model_copy(model)?;
        let (layout, storage, sumwt) = acc.backend_parts();
        let terms = layout
            .term_range(Mode::Data)
            .expect("residual gridding needs the data terms");
        let targets = Targets {
            mode: Mode::Data,
            adjoint: Some((layout, terms)),
            psf_terms: None,
            model: Some(model.layout()),
        };
        let mut params = self.params(cf, &parts[0], &targets, false);
        let readback = match residual_out {
            Some(out) => {
                let [block] = parts else {
                    panic!("residual samples read back are one block's");
                };
                assert_eq!(
                    out.len(),
                    block.len() * block.npol,
                    "residual output length"
                );
                params.write_residual = 1;
                Readback::Residual(out)
            }
            None => Readback::None,
        };
        self.run(
            Kernel::Residual,
            cf,
            parts,
            None,
            None,
            &targets,
            sumwt,
            Some(device_cells(storage)),
            Some(buffer),
            None,
            readback,
            false,
            params,
            parallel,
        )
    }
}
