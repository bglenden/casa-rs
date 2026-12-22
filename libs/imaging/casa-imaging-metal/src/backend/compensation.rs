// SPDX-License-Identifier: LGPL-3.0-or-later
//! #991: per-plane dirty-bounds + `128×128` tile-dirty bitset + sample-budgeted
//! (`262_144`) GPU rounding-loss folds (`fold_grid_tiles`), without host I/O.
//! Unrepresented remainders survive until the accumulator is reset.

use objc2::rc::Retained;
use objc2::runtime::ProtocolObject;
use objc2_metal::{
    MTLBuffer, MTLCommandBuffer, MTLCommandBufferStatus, MTLCommandEncoder, MTLCommandQueue,
    MTLComputeCommandEncoder, MTLSize,
};

use super::{Command, DeviceFailure, MetalBackend, OperatorError};
use crate::FOLD_TILE_SIDE;
use crate::device::Buffer;
use crate::records::{DirtyBatch, Params, PlaneDirty};

/// Per-plane sample budget before a dirty plane is folded automatically.
/// Matches the tested `1 << 18` single-apply invariant in `tests/accumulation.rs`.
pub(super) const FOLD_SAMPLE_BUDGET: u32 = 262_144;

/// Maximum `FoldTile` entries passed inline via Metal `setBytes` (4,096 B limit).
pub(super) const MAX_TILES_PER_DISPATCH: usize = 256;

/// Matches `FoldTile` in `kernels.metal` (16 bytes).
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub(super) struct FoldTile {
    pub(super) plane: u32,
    pub(super) x0: u32,
    pub(super) y0: u32,
    /// Low 16 bits: width in floats (`<= 256`); high 16 bits: height in rows (`<= 128`).
    pub(super) wh: u32,
}

/// Matches `FoldParams` in `kernels.metal` (40 bytes).
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub(super) struct FoldParams {
    pub(super) count: u64,
    pub(super) row_stride: u32,
    pub(super) block_stride: u32,
    pub(super) gpols: u32,
    pub(super) terms: u32,
    pub(super) term_base: u32,
    pub(super) active_terms: u32,
    pub(super) tile_count: u32,
    /// `1` when reading `lo`/`hi` from the `ilv28` cell-interleaved layout.
    pub(super) ilv28: u32,
}

const _: () = {
    assert!(size_of::<FoldTile>() == 16);
    assert!(size_of::<FoldParams>() == 40);
    assert!(MAX_TILES_PER_DISPATCH * size_of::<FoldTile>() == 4096);
};

/// Active target geometry and term slice tracked by [`FoldTracker`].
#[derive(Clone, Copy, PartialEq, Eq)]
struct FoldTargetKey {
    grid_ptr: usize,
    tile_shape: [u32; 2],
    planes: usize,
    gpols: u32,
    terms: u32,
    term_base: u32,
    active_terms: u32,
    compensation: u64,
}

/// Tracks per-plane dirty rectangles, `128×128` tile bitsets, and sample
/// counts across deferred `apply` calls so `fold_grid_tiles` runs only on
/// dirty tiles of planes that reach [`FOLD_SAMPLE_BUDGET`], on mode/target
/// switches, and at [`MetalBackend::complete`].
pub(super) struct FoldTracker {
    key: Option<FoldTargetKey>,
    grid: Option<Retained<ProtocolObject<dyn MTLBuffer>>>,
    tiles_x: u32,
    words_per_plane: usize,
    planes: Vec<PlaneDirty>,
    tile_bits: Vec<u64>,
    /// Reusable staging list of dirty tiles for one `fold_grid_tiles` commit.
    staging: Vec<FoldTile>,
}

// SAFETY: Metal documents `MTLBuffer` as thread-safe, and `FoldTracker` is
// owned exclusively by one `MetalBackend` (`Send`, not `Sync`); the retained
// buffer is only bound to commands on the shared queue.
unsafe impl Send for FoldTracker {}

impl FoldTracker {
    pub(super) fn new() -> Self {
        Self {
            key: None,
            grid: None,
            tiles_x: 0,
            words_per_plane: 0,
            planes: Vec::new(),
            tile_bits: Vec::new(),
            staging: Vec::new(),
        }
    }

    /// True if any plane currently has unfolded dirty samples.
    pub(super) fn has_dirty(&self) -> bool {
        self.planes.iter().any(|p| !p.is_empty())
    }

    /// Raw pointer identity of the currently tracked grid buffer, if any.
    pub(super) fn tracked_grid_ptr(&self) -> Option<usize> {
        self.key.map(|k| k.grid_ptr)
    }

    /// Discard all tracked dirty state (used when the tracked accumulator is
    /// being zeroed by `reset_accumulators`).
    pub(super) fn clear(&mut self) {
        self.key = None;
        self.grid = None;
        self.planes.clear();
        self.tile_bits.clear();
        self.tiles_x = 0;
        self.words_per_plane = 0;
    }

    fn key_for(grid: &Buffer, params: &Params, plane_count: usize) -> FoldTargetKey {
        let active_terms = if params.psf_term_count > 0 {
            assert_eq!(
                params.psf_term_base,
                params.term_base + params.term_count,
                "fused data+PSF fold requires contiguous data and PSF term ranges"
            );
            params.term_count + params.psf_term_count
        } else {
            params.term_count
        };
        FoldTargetKey {
            grid_ptr: grid.contents().as_ptr() as usize,
            tile_shape: params.tile_shape,
            planes: plane_count,
            gpols: params.gpols,
            terms: params.terms,
            term_base: params.term_base,
            active_terms,
            compensation: params.compensation,
        }
    }

    fn bind_target(&mut self, grid: &Buffer, key: FoldTargetKey) {
        let tile_side = FOLD_TILE_SIDE as u32;
        let tiles_x = key.tile_shape[0].div_ceil(tile_side);
        let tiles_y = key.tile_shape[1].div_ceil(tile_side);
        let words_per_plane = ((tiles_x as usize) * (tiles_y as usize)).div_ceil(64);
        self.key = Some(key);
        self.grid = Some(grid.raw.clone());
        self.tiles_x = tiles_x;
        self.words_per_plane = words_per_plane;
        self.planes.clear();
        self.planes.resize(key.planes, PlaneDirty::EMPTY);
        self.tile_bits.clear();
        self.tile_bits.resize(key.planes * words_per_plane, 0);
    }

    fn merge_batch(&mut self, batch: &DirtyBatch) {
        for &plane_u32 in &batch.touched {
            let p = plane_u32 as usize;
            let src = batch.planes[p];
            if src.is_empty() {
                continue;
            }
            let dst = &mut self.planes[p];
            dst.samples = dst.samples.saturating_add(src.samples);
            dst.low[0] = dst.low[0].min(src.low[0]);
            dst.low[1] = dst.low[1].min(src.low[1]);
            dst.high[0] = dst.high[0].max(src.high[0]);
            dst.high[1] = dst.high[1].max(src.high[1]);
            let base = p * self.words_per_plane;
            for w in 0..self.words_per_plane {
                self.tile_bits[base + w] |= batch.tile_bits[base + w];
            }
        }
    }

    /// Collect dirty [`FoldTile`] entries for all planes matching `predicate`
    /// and reset those planes' dirty state.
    fn collect_tiles(&mut self, mut predicate: impl FnMut(&PlaneDirty) -> bool) -> (u64, bool) {
        self.staging.clear();
        let Some(key) = self.key else {
            return (0, false);
        };
        let tile_side = FOLD_TILE_SIDE as u32;
        let tiles_x = self.tiles_x;
        let words = self.words_per_plane;
        let mut cell_sum = 0_u64;
        for (plane_idx, plane) in self.planes.iter_mut().enumerate() {
            if plane.is_empty() || !predicate(plane) {
                continue;
            }
            let [low_x, low_y] = plane.low;
            let [high_x, high_y] = plane.high;
            let base = plane_idx * words;
            for w in 0..words {
                let mut bits = self.tile_bits[base + w];
                if bits == 0 {
                    continue;
                }
                self.tile_bits[base + w] = 0;
                while bits != 0 {
                    let tz = bits.trailing_zeros();
                    bits &= bits - 1;
                    let tile_id = (w as u32) * 64 + tz;
                    let tx = tile_id % tiles_x;
                    let ty = tile_id / tiles_x;
                    let x0 = (tx * tile_side).max(low_x);
                    let x1 = ((tx + 1) * tile_side).min(high_x);
                    let y0 = (ty * tile_side).max(low_y);
                    let y1 = ((ty + 1) * tile_side).min(high_y);
                    if x0 < x1 && y0 < y1 {
                        let width_cells = x1 - x0;
                        let height = y1 - y0;
                        let width_floats = 2 * width_cells;
                        self.staging.push(FoldTile {
                            plane: plane_idx as u32,
                            x0,
                            y0,
                            wh: width_floats | (height << 16),
                        });
                        cell_sum += u64::from(width_cells) * u64::from(height);
                    }
                }
            }
            *plane = PlaneDirty::EMPTY;
        }
        let fold_cells = cell_sum * u64::from(key.gpols) * u64::from(key.active_terms);
        (fold_cells, !self.staging.is_empty())
    }
}

impl MetalBackend {
    /// Ensure the fold tracker matches `(grid, params, plane_count)`, flushing
    /// any dirty planes from a previous accumulator or mode before switching.
    pub(super) fn prepare_fold_target(
        &mut self,
        grid: &Buffer,
        params: &Params,
        plane_count: usize,
    ) -> Result<(), OperatorError> {
        let key = FoldTracker::key_for(grid, params, plane_count);
        if self.fold_tracker.key == Some(key) {
            return Ok(());
        }
        if self.fold_tracker.has_dirty() {
            self.flush_folds(true)?;
        }
        self.fold_tracker.bind_target(grid, key);
        Ok(())
    }

    /// Record a sub-block's dirty planes and flush any planes that reached
    /// [`FOLD_SAMPLE_BUDGET`].
    pub(super) fn record_and_maybe_fold(
        &mut self,
        batch: &DirtyBatch,
    ) -> Result<(), OperatorError> {
        if batch.touched.is_empty() {
            return Ok(());
        }
        self.fold_tracker.merge_batch(batch);
        let any_over_budget = batch
            .touched
            .iter()
            .any(|&p| self.fold_tracker.planes[p as usize].samples >= FOLD_SAMPLE_BUDGET);
        if any_over_budget {
            self.flush_folds(false)?;
        }
        Ok(())
    }

    /// Dispatch `fold_grid_tiles` for all dirty planes (`flush_all == true`) or
    /// only planes with `samples >= FOLD_SAMPLE_BUDGET` (`flush_all == false`).
    pub(super) fn flush_folds(
        &mut self,
        flush_all: bool,
    ) -> Result<Option<Command>, OperatorError> {
        let Some(key) = self.fold_tracker.key else {
            return Ok(None);
        };
        let (fold_cells, any) = self
            .fold_tracker
            .collect_tiles(|plane| flush_all || plane.samples >= FOLD_SAMPLE_BUDGET);
        if !any {
            if flush_all {
                self.fold_tracker.clear();
            }
            return Ok(None);
        }
        let grid = self
            .fold_tracker
            .grid
            .clone()
            .expect("tracked fold target retains its grid buffer");
        let [nx, ny] = key.tile_shape;
        let row_stride = 2 * nx;
        let block_stride = 2 * nx * ny;
        let failed = OperatorError::Device(DeviceFailure::CommandFailed { code: -1 });
        let device = self.device;
        let pipeline = &device.fold;
        let slices_per_tile = (key.gpols as usize) * (key.active_terms as usize);
        let command = objc2::rc::autoreleasepool(|_| {
            let command = device.queue.commandBuffer().ok_or(failed.clone())?;
            let encoder = command.computeCommandEncoder().ok_or(failed)?;
            encoder.setComputePipelineState(&pipeline.state);
            // SAFETY: the command retains `grid`, whose high/low/tail spans are
            // disjoint; Metal executes after all earlier spread commands on
            // this queue.
            unsafe { encoder.setBuffer_offset_atIndex(Some(&grid), 0, 0) };
            for chunk in self.fold_tracker.staging.chunks(MAX_TILES_PER_DISPATCH) {
                let mut max_w = 0_usize;
                let mut max_h = 0_usize;
                for tile in chunk {
                    max_w = max_w.max((tile.wh & 0xffff) as usize);
                    max_h = max_h.max((tile.wh >> 16) as usize);
                }
                let params = FoldParams {
                    count: key.compensation,
                    row_stride,
                    block_stride,
                    gpols: key.gpols,
                    terms: key.terms,
                    term_base: key.term_base,
                    active_terms: key.active_terms,
                    tile_count: chunk.len() as u32,
                    ilv28: 0,
                };
                // SAFETY: Metal copies both `params` and `chunk` bytes during
                // the call (`chunk` <= 256 * 16 = 4,096 B).
                unsafe {
                    encoder.setBytes_length_atIndex(
                        std::ptr::NonNull::from(&params).cast(),
                        size_of::<FoldParams>(),
                        1,
                    );
                    encoder.setBytes_length_atIndex(
                        std::ptr::NonNull::new(chunk.as_ptr().cast_mut())
                            .expect("non-empty chunk")
                            .cast(),
                        size_of_val(chunk),
                        2,
                    );
                }
                encoder.dispatchThreadgroups_threadsPerThreadgroup(
                    MTLSize {
                        width: max_w.div_ceil(pipeline.threads),
                        height: max_h,
                        depth: chunk.len() * slices_per_tile,
                    },
                    MTLSize {
                        width: pipeline.threads,
                        height: 1,
                        depth: 1,
                    },
                );
            }
            encoder.endEncoding();
            command.commit();
            Ok::<_, OperatorError>(Command(command))
        })?;
        self.usage.fold_cells += fold_cells;
        self.retire_completed_folds()?;
        self.last_committed = Some(command.clone());
        self.fold_commands.push(command.clone());
        if flush_all {
            self.fold_tracker.clear();
        }
        Ok(Some(command))
    }

    /// Reap any already-finished fold commands without blocking.
    fn retire_completed_folds(&mut self) -> Result<(), OperatorError> {
        let mut idx = 0;
        let mut failure = None;
        while idx < self.fold_commands.len() {
            let status = self.fold_commands[idx].0.status();
            if status == MTLCommandBufferStatus::Completed
                || status == MTLCommandBufferStatus::Error
            {
                let Command(cmd) = self.fold_commands.remove(idx);
                if self.stage_timing {
                    self.usage.completed(&cmd, true);
                }
                if status == MTLCommandBufferStatus::Error {
                    let code = cmd.error().map_or(-1, |e| e.code() as i64);
                    failure.get_or_insert(OperatorError::Device(DeviceFailure::CommandFailed {
                        code,
                    }));
                }
            } else {
                idx += 1;
            }
        }
        if let Some(err) = failure {
            return Err(err);
        }
        Ok(())
    }

    /// Wait for every outstanding fold command and report the first error.
    pub(super) fn wait_folds(&mut self) -> Result<(), OperatorError> {
        if self.fold_commands.is_empty() {
            return Ok(());
        }
        let started = std::time::Instant::now();
        let mut failure = None;
        for Command(cmd) in self.fold_commands.drain(..) {
            cmd.waitUntilCompleted();
            if self.stage_timing {
                self.usage.completed(&cmd, true);
            }
            if cmd.status() == MTLCommandBufferStatus::Error {
                let code = cmd.error().map_or(-1, |e| e.code() as i64);
                failure.get_or_insert(OperatorError::Device(DeviceFailure::CommandFailed { code }));
            }
        }
        self.usage.wait += started.elapsed();
        if let Some(err) = failure {
            return Err(err);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use casa_core::Correlation;
    use casa_imaging_model::PolarizationCoordinate;
    use casa_imaging_operator::{
        Basis, CfKey, GridBackend, GridGeometry, GridPadding, GridPrecision, ImageExtent,
        MeasurementOperator, Mode, ModeSet, Placement, PlaneRange, PolarizationRouting,
        SampleBuffer, Spheroidal, Work,
    };
    use num_complex::Complex32;
    use objc2_metal::MTLCommandBufferStatus;

    #[test]
    fn dropping_a_deferred_backend_completes_spread_and_fold_before_returning() {
        if !crate::available() {
            return;
        }
        let geometry = GridGeometry::new(
            ImageExtent {
                shape: [32, 32],
                increment_rad: [-1e-5, 1e-5],
                reference_pixel: [16, 16],
            },
            GridPadding::None,
        )
        .unwrap();
        let routing = PolarizationRouting::compile(
            &[Correlation::XX, Correlation::YY],
            &[PolarizationCoordinate::StokesI],
        )
        .unwrap();
        let cf = Spheroidal::new(&geometry, &routing);
        let operator = MeasurementOperator::new(
            geometry,
            Basis::Constant,
            routing,
            Box::new(cf),
            GridPrecision::F32,
        );
        let mut backend = MetalBackend::new(operator.cf(), false)
            .unwrap()
            .with_deferred_grid_completion();
        let mut acc = MetalBackend::accumulator(operator.accumulator_layout(
            PlaneRange::single(0),
            None,
            ModeSet::DATA_PSF,
        ))
        .unwrap();
        let mut samples = SampleBuffer::new(2);
        for _ in 0..100_000 {
            samples.push(
                Placement {
                    u: 0.0,
                    v: 0.0,
                    w: 0.0,
                    phase: 0.0,
                    plane: 0,
                    spectral: 0.0,
                    cf: CfKey::new(0, 0),
                    gradient: [0.0; 2],
                    prediction_w_positive: false,
                },
                &[Complex32::new(1.1, -0.7); 2],
                &[0.7; 2],
            );
        }
        backend
            .apply(
                &samples.block(),
                operator.cf(),
                Work::Grid {
                    mode: Mode::Psf,
                    acc: &mut acc,
                },
            )
            .unwrap();
        // Fixed-point accumulation keeps exact `(lo, hi)` state with zero
        // mid-pass `fold_grid_tiles`; publishing runs once at `complete()`
        // over only the touched 7x7 support (49 cells).
        assert_eq!(backend.usage.fold_cells, 0);
        assert!(!backend.fold_tracker.has_dirty());
        let slot = &backend.ring[(backend.next + super::super::RING - 1) % super::super::RING];
        let spread = slot.command.clone().unwrap();
        backend.complete().unwrap();
        assert_eq!(backend.usage.fold_cells, 49);
        assert!(!backend.fold_tracker.has_dirty());
        assert_eq!(spread.0.status(), MTLCommandBufferStatus::Completed);
        drop(backend);
    }

    #[test]
    fn sample_budget_triggers_per_plane_fold_and_skips_untouched_planes() {
        if !crate::available() {
            return;
        }
        let geometry = GridGeometry::new(
            ImageExtent {
                shape: [32, 32],
                increment_rad: [-1e-5, 1e-5],
                reference_pixel: [16, 16],
            },
            GridPadding::None,
        )
        .unwrap();
        let routing = PolarizationRouting::compile(
            &[Correlation::XX, Correlation::YY],
            &[PolarizationCoordinate::StokesI],
        )
        .unwrap();
        let cf = Spheroidal::new(&geometry, &routing);
        let operator = MeasurementOperator::new(
            geometry,
            Basis::ChannelLocal { planes: 4 },
            routing,
            Box::new(cf),
            GridPrecision::F32,
        );
        let mut backend = MetalBackend::new(operator.cf(), false)
            .unwrap()
            .with_deferred_grid_completion();
        let mut acc = MetalBackend::accumulator(operator.accumulator_layout(
            PlaneRange::new(0, 4),
            None,
            ModeSet::DATA,
        ))
        .unwrap();
        let mut samples = SampleBuffer::new(2);
        for _ in 0..(FOLD_SAMPLE_BUDGET as usize) {
            samples.push(
                Placement {
                    u: 0.0,
                    v: 0.0,
                    w: 0.0,
                    phase: 0.0,
                    plane: 2,
                    spectral: 0.0,
                    cf: CfKey::new(0, 0),
                    gradient: [0.0; 2],
                    prediction_w_positive: false,
                },
                &[Complex32::new(1.0, -0.5); 2],
                &[1.0; 2],
            );
        }
        backend
            .apply(
                &samples.block(),
                operator.cf(),
                Work::Grid {
                    mode: Mode::Data,
                    acc: &mut acc,
                },
            )
            .unwrap();
        // Fixed-point mode eliminates mid-pass `fold_grid_tiles` even at 262,144
        // samples; `complete()` publishes only plane 2's 7x7 = 49 cells once
        // (planes 0, 1, 3 untouched -> 0 published cells).
        assert_eq!(backend.usage.fold_cells, 0);
        assert!(!backend.fold_tracker.has_dirty());
        backend.complete().unwrap();
        assert_eq!(backend.usage.fold_cells, 49);
    }
}
