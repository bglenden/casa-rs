// SPDX-License-Identifier: LGPL-3.0-or-later
//! #991: per-plane dirty-bounds + `128×128` tile-dirty bitset + sample-budgeted
//! (`262_144`) GPU rounding-loss folds (`fold_grid_tiles`), without host I/O.
//! Unrepresented remainders survive until the accumulator is reset.

use std::sync::{Arc, Mutex};

use objc2::rc::Retained;
use objc2::runtime::ProtocolObject;
use objc2_foundation::NSRange;
use objc2_metal::{
    MTLBlitCommandEncoder, MTLBuffer, MTLCommandBuffer, MTLCommandBufferStatus, MTLCommandEncoder,
    MTLCommandQueue, MTLComputeCommandEncoder, MTLSize,
};

use super::{Command, DeviceFailure, MetalBackend, OperatorError};
use crate::FOLD_TILE_SIDE;
use crate::device::{Buffer, Device};
use crate::records::{DirtyBatch, Params, PlaneDirty};

/// Per-plane sample budget before a dirty plane is folded automatically.
/// Matches the tested `1 << 18` single-apply invariant in `tests/accumulation.rs`.
pub(super) const FOLD_SAMPLE_BUDGET: u32 = 262_144;

/// Maximum `FoldTile` entries passed inline via Metal `setBytes` (4,096 B limit).
const MAX_TILES_PER_DISPATCH: usize = 256;

/// Matches `FoldTile` in `kernels.metal` (16 bytes).
#[repr(C)]
#[derive(Clone, Copy, Debug)]
struct FoldTile {
    plane: u32,
    x0: u32,
    y0: u32,
    /// Low 16 bits: width in floats (`<= 256`); high 16 bits: height in rows (`<= 128`).
    wh: u32,
}

/// Matches `FoldParams` in `kernels.metal` (40 bytes).
#[repr(C)]
#[derive(Clone, Copy, Debug)]
struct FoldParams {
    count: u64,
    row_stride: u32,
    block_stride: u32,
    gpols: u32,
    terms: u32,
    term_base: u32,
    active_terms: u32,
    tile_count: u32,
    publish: u32,
}

const _: () = {
    assert!(size_of::<FoldTile>() == 16);
    assert!(size_of::<FoldParams>() == 40);
    assert!(MAX_TILES_PER_DISPATCH * size_of::<FoldTile>() == 4096);
};

/// Fixed grid geometry shared by all modes writing one accumulator buffer.
#[derive(Clone, Copy, PartialEq, Eq)]
struct GridShapeKey {
    tile_shape: [u32; 2],
    planes: usize,
    gpols: u32,
    terms: u32,
    compensation: u64,
}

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

impl FoldTargetKey {
    const fn shape(self) -> GridShapeKey {
        GridShapeKey {
            tile_shape: self.tile_shape,
            planes: self.planes,
            gpols: self.gpols,
            terms: self.terms,
            compensation: self.compensation,
        }
    }
}

/// Per-term dirty planes and `128×128` tile bitsets retained across mode
/// switches until `reset_accumulators()`.
struct TermDirty {
    planes: Vec<PlaneDirty>,
    tile_bits: Vec<u64>,
}

/// Shared publish state stored on a grid [`Buffer`] so both [`MetalBackend`]
/// and `DeviceCells::defer` closures agree on whether `grid[0..count]` holds
/// the published `[Complex32; cells]` snapshot and never double-fold it.
pub(crate) struct GridPublishState {
    /// True once `grid[0..count]` holds the published `[Complex32; cells]`
    /// snapshot (false after a blit-zero of `0..count`).
    published: bool,
    /// True when `ever` has tiles whose published copy in `grid[0..count]` is
    /// missing or stale (new writes or `0..count` was just blit-zeroed).
    needs_publish: bool,
    shape: Option<GridShapeKey>,
    tiles_x: u32,
    words_per_plane: usize,
    /// Disjoint per-term dirty state across all modes since the last reset.
    ever: Vec<Option<TermDirty>>,
    /// Monotonic publish sequence paired with the in-flight publish command so
    /// a concurrent host read waits for GPU completion before releasing.
    publish_seq: u64,
    in_flight: Option<(u64, Command)>,
}

// SAFETY: `Command` holds an `MTLCommandBuffer`, which Metal documents as
// thread-safe and is only waited on or dropped.
unsafe impl Send for GridPublishState {}

impl GridPublishState {
    pub(crate) const fn new() -> Self {
        Self {
            published: false,
            needs_publish: false,
            shape: None,
            tiles_x: 0,
            words_per_plane: 0,
            ever: Vec::new(),
            publish_seq: 0,
            in_flight: None,
        }
    }

    pub(super) fn clear(&mut self) {
        self.published = false;
        self.needs_publish = false;
        self.shape = None;
        self.tiles_x = 0;
        self.words_per_plane = 0;
        self.ever.clear();
        self.in_flight = None;
    }

    fn has_ever(&self) -> bool {
        self.ever.iter().any(Option::is_some)
    }

    fn ensure_shape(&mut self, shape: GridShapeKey) {
        if let Some(existing) = self.shape {
            assert!(
                existing == shape,
                "grid buffer reused with mismatched layout"
            );
            return;
        }
        let tile_side = FOLD_TILE_SIDE as u32;
        let tiles_x = shape.tile_shape[0].div_ceil(tile_side);
        let tiles_y = shape.tile_shape[1].div_ceil(tile_side);
        let words_per_plane = ((tiles_x as usize) * (tiles_y as usize)).div_ceil(64);
        self.shape = Some(shape);
        self.tiles_x = tiles_x;
        self.words_per_plane = words_per_plane;
        self.ever.resize_with(shape.terms as usize, || None);
    }

    fn record_batch(&mut self, key: FoldTargetKey, batch: &DirtyBatch) {
        self.ensure_shape(key.shape());
        let words = self.words_per_plane;
        let start = key.term_base as usize;
        let end = start + key.active_terms as usize;
        for slot in &mut self.ever[start..end] {
            let entry = slot.get_or_insert_with(|| TermDirty {
                planes: vec![PlaneDirty::EMPTY; key.planes],
                tile_bits: vec![0; key.planes * words],
            });
            merge_dirty_batch(&mut entry.planes, &mut entry.tile_bits, words, batch);
        }
        self.needs_publish = true;
    }

    fn collect_publish_batches(&self) -> (Vec<(u32, Vec<FoldTile>)>, u64) {
        let Some(shape) = self.shape else {
            return (Vec::new(), 0);
        };
        let tile_side = FOLD_TILE_SIDE as u32;
        let tiles_x = self.tiles_x;
        let words = self.words_per_plane;
        let mut batches = Vec::new();
        let mut cell_sum = 0_u64;
        for (term_idx, slot) in self.ever.iter().enumerate() {
            let Some(entry) = slot else {
                continue;
            };
            let mut tiles = Vec::new();
            for (plane_idx, plane) in entry.planes.iter().enumerate() {
                if plane.is_empty() {
                    continue;
                }
                let base = plane_idx * words;
                let mut plane_bits = &entry.tile_bits[base..base + words];
                let mut w = 0_usize;
                while let Some((&word, rest)) = plane_bits.split_first() {
                    plane_bits = rest;
                    let mut bits = word;
                    while bits != 0 {
                        let tz = bits.trailing_zeros();
                        bits &= bits - 1;
                        let tile_id = (w as u32) * 64 + tz;
                        let tx = tile_id % tiles_x;
                        let ty = tile_id / tiles_x;
                        let x0 = (tx * tile_side).max(plane.low[0]);
                        let x1 = ((tx + 1) * tile_side).min(plane.high[0]);
                        let y0 = (ty * tile_side).max(plane.low[1]);
                        let y1 = ((ty + 1) * tile_side).min(plane.high[1]);
                        if x0 < x1 && y0 < y1 {
                            let width_cells = x1 - x0;
                            let height = y1 - y0;
                            tiles.push(FoldTile {
                                plane: plane_idx as u32,
                                x0,
                                y0,
                                wh: (2 * width_cells) | (height << 16),
                            });
                            cell_sum += u64::from(width_cells) * u64::from(height);
                        }
                    }
                    w += 1;
                }
            }
            if !tiles.is_empty() {
                batches.push((term_idx as u32, tiles));
            }
        }
        (batches, cell_sum * u64::from(shape.gpols))
    }
}

/// Merge one sub-block's dirty planes and tile bitsets into `dst`.
fn merge_dirty_batch(
    planes: &mut [PlaneDirty],
    tile_bits: &mut [u64],
    words_per_plane: usize,
    batch: &DirtyBatch,
) {
    for &plane_u32 in &batch.touched {
        let p = plane_u32 as usize;
        let src = batch.planes[p];
        if src.is_empty() {
            continue;
        }
        let dst = &mut planes[p];
        dst.samples = dst.samples.saturating_add(src.samples);
        dst.low[0] = dst.low[0].min(src.low[0]);
        dst.low[1] = dst.low[1].min(src.low[1]);
        dst.high[0] = dst.high[0].max(src.high[0]);
        dst.high[1] = dst.high[1].max(src.high[1]);
        let base = p * words_per_plane;
        for w in 0..words_per_plane {
            tile_bits[base + w] |= batch.tile_bits[base + w];
        }
    }
}

/// Encode and commit `fold_grid_tiles` for one or more `(term_base, active_terms, tiles)`
/// batches into a single command buffer.
fn encode_fold_batches(
    device: &'static Device,
    grid: &ProtocolObject<dyn MTLBuffer>,
    shape: GridShapeKey,
    batches: &[(u32, u32, &[FoldTile])],
    publish: bool,
) -> Result<Command, OperatorError> {
    let [nx, ny] = shape.tile_shape;
    let row_stride = 2 * nx;
    let block_stride = 2 * nx * ny;
    let failed = OperatorError::Device(DeviceFailure::CommandFailed { code: -1 });
    let pipeline = &device.fold;
    objc2::rc::autoreleasepool(|_| {
        let command = device.queue.commandBuffer().ok_or(failed.clone())?;
        let encoder = command.computeCommandEncoder().ok_or(failed)?;
        encoder.setComputePipelineState(&pipeline.state);
        // SAFETY: the command retains `grid`, whose `tail`/`primary` and
        // interleaved `[re_h, im_h, re_l, im_l]` spans are disjoint; Metal
        // executes after all earlier spread/blit commands on this queue.
        unsafe { encoder.setBuffer_offset_atIndex(Some(grid), 0, 0) };
        for &(term_base, active_terms, tiles) in batches {
            let slices_per_tile = (shape.gpols as usize) * (active_terms as usize);
            for chunk in tiles.chunks(MAX_TILES_PER_DISPATCH) {
                let mut max_w = 0_usize;
                let mut max_h = 0_usize;
                for tile in chunk {
                    max_w = max_w.max((tile.wh & 0xffff) as usize);
                    max_h = max_h.max((tile.wh >> 16) as usize);
                }
                let params = FoldParams {
                    count: shape.compensation,
                    row_stride,
                    block_stride,
                    gpols: shape.gpols,
                    terms: shape.terms,
                    term_base,
                    active_terms,
                    tile_count: chunk.len() as u32,
                    publish: u32::from(publish),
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
        }
        encoder.endEncoding();
        command.commit();
        Ok::<_, OperatorError>(Command(command))
    })
}

/// If `state` still needs publishing, commit `fold_grid_tiles(publish = 1)`
/// across all disjoint touched terms, mark `state.published = true`, and
/// return `(command, fold_cells, publish_seq)`.
fn publish_state_locked(
    device: &'static Device,
    grid: &ProtocolObject<dyn MTLBuffer>,
    state: &mut GridPublishState,
) -> Result<Option<(Command, u64, u64)>, OperatorError> {
    if state.published || !state.needs_publish {
        return Ok(None);
    }
    let Some(shape) = state.shape else {
        state.needs_publish = false;
        return Ok(None);
    };
    let (term_tiles, fold_cells) = state.collect_publish_batches();
    if term_tiles.is_empty() {
        state.needs_publish = false;
        return Ok(None);
    }
    let refs: Vec<(u32, u32, &[FoldTile])> = term_tiles
        .iter()
        .map(|(term, tiles)| (*term, 1_u32, tiles.as_slice()))
        .collect();
    let command = encode_fold_batches(device, grid, shape, &refs, true)?;
    state.publish_seq = state.publish_seq.wrapping_add(1);
    let seq = state.publish_seq;
    state.in_flight = Some((seq, command.clone()));
    state.published = true;
    state.needs_publish = false;
    Ok(Some((command, fold_cells, seq)))
}

/// `Send` wrapper for retaining an `MTLBuffer` inside a `DeviceCells::defer`
/// closure (mirroring `Command` for `MTLCommandBuffer`).
struct SendBuffer(Retained<ProtocolObject<dyn MTLBuffer>>);

// SAFETY: Metal documents `MTLBuffer` as thread-safe; the closure only binds
// this buffer to a `fold_grid_tiles` command on the shared queue or drops it.
unsafe impl Send for SendBuffer {}

/// Build the `DeviceCells::defer` closure that waits for `command` and, if the
/// host reads before `MetalBackend::complete()`, publishes all touched `ever`
/// tiles once onto the shared queue.
pub(super) fn deferred_wait(
    device: &'static Device,
    grid: &Retained<ProtocolObject<dyn MTLBuffer>>,
    publish: &Arc<Mutex<GridPublishState>>,
    command: Command,
) -> Box<dyn FnOnce() + Send> {
    let raw = SendBuffer(grid.clone());
    let publish = Arc::clone(publish);
    Box::new(move || {
        let raw = raw;
        command.wait_until_completed();
        publish_on_demand(device, &raw.0, &publish);
    })
}

/// Called from `DeviceCells::defer` after the latest spread/fold command has
/// completed. On the normal `complete()` path `published` is already `true`
/// and this returns immediately with zero GPU dispatches; when the host reads
/// cells without calling `complete()` first, it publishes all touched `ever`
/// tiles once and marks `published = true` so a later `complete()` skips them.
fn publish_on_demand(
    device: &'static Device,
    grid: &ProtocolObject<dyn MTLBuffer>,
    publish: &Mutex<GridPublishState>,
) {
    let (command, seq) = {
        let mut state = publish.lock().expect("grid publish state poisoned");
        if state.published {
            let in_flight = state.in_flight.clone();
            drop(state);
            if let Some((_, cmd)) = in_flight {
                cmd.wait_until_completed();
            }
            return;
        }
        let Some((cmd, _, seq)) =
            publish_state_locked(device, grid, &mut state).expect("deferred grid publish failed")
        else {
            return;
        };
        (cmd, seq)
    };
    command.wait_until_completed();
    let status = command.0.status();
    let mut state = publish.lock().expect("grid publish state poisoned");
    if state.in_flight.as_ref().is_some_and(|(s, _)| *s == seq) {
        state.in_flight = None;
    }
    drop(state);
    if status == MTLCommandBufferStatus::Error {
        let code = command.0.error().map_or(-1, |e| e.code() as i64);
        panic!("deferred grid publish failed on Metal device (code {code})");
    }
}

/// Tracks per-plane dirty rectangles, `128×128` tile bitsets, and sample
/// counts across deferred `apply` calls so `fold_grid_tiles` runs only on
/// dirty tiles of planes that reach [`FOLD_SAMPLE_BUDGET`] or on mode switches
/// (`publish = 0`), and publishes all touched terms into `grid[0..count]`
/// (`publish = 1`) at [`MetalBackend::complete`] or non-deferred `run()` end.
pub(super) struct FoldTracker {
    key: Option<FoldTargetKey>,
    grid: Option<Retained<ProtocolObject<dyn MTLBuffer>>>,
    publish: Option<Arc<Mutex<GridPublishState>>>,
    tiles_x: u32,
    words_per_plane: usize,
    planes: Vec<PlaneDirty>,
    tile_bits: Vec<u64>,
    /// Reusable staging list of dirty tiles for one `fold_grid_tiles` commit.
    staging: Vec<FoldTile>,
    /// In-flight publish states whose `in_flight` handle is cleared by `wait_folds`.
    pending_publish: Vec<(u64, Arc<Mutex<GridPublishState>>)>,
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
            publish: None,
            tiles_x: 0,
            words_per_plane: 0,
            planes: Vec::new(),
            tile_bits: Vec::new(),
            staging: Vec::new(),
            pending_publish: Vec::new(),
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

    /// Clear `in_flight` command handles once `wait_folds()` has waited for
    /// all committed fold/publish commands.
    pub(super) fn clear_pending_publish(&mut self) {
        for (seq, publish) in self.pending_publish.drain(..) {
            let mut state = publish.lock().expect("grid publish state poisoned");
            if state.in_flight.as_ref().is_some_and(|(s, _)| *s == seq) {
                state.in_flight = None;
            }
        }
    }

    /// Discard all tracked dirty state for the active target (used when the
    /// tracked accumulator is being zeroed by `reset_accumulators`, or after
    /// publishing it).
    pub(super) fn clear(&mut self) {
        self.key = None;
        self.grid = None;
        self.publish = None;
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
        self.publish = Some(Arc::clone(grid.grid_publish()));
        self.tiles_x = tiles_x;
        self.words_per_plane = words_per_plane;
        self.planes.clear();
        self.planes.resize(key.planes, PlaneDirty::EMPTY);
        self.tile_bits.clear();
        self.tile_bits.resize(key.planes * words_per_plane, 0);
    }

    fn merge_batch(&mut self, batch: &DirtyBatch) {
        merge_dirty_batch(
            &mut self.planes,
            &mut self.tile_bits,
            self.words_per_plane,
            batch,
        );
        if let (Some(key), Some(publish)) = (self.key, &self.publish) {
            publish
                .lock()
                .expect("grid publish state poisoned")
                .record_batch(key, batch);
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
    /// intermediate folds (`publish = 0`) on mode switches within the same
    /// accumulator or publishing when switching to a different accumulator.
    /// Before accumulating into a previously published grid, blit-zero only
    /// `[0..count)` (`tail` region) while preserving `[count..3*count)` (`hl`).
    pub(super) fn prepare_fold_target(
        &mut self,
        grid: &Buffer,
        params: &Params,
        plane_count: usize,
    ) -> Result<(), OperatorError> {
        let key = FoldTracker::key_for(grid, params, plane_count);
        if self.fold_tracker.key != Some(key) {
            if let Some(old_key) = self.fold_tracker.key {
                if old_key.grid_ptr != key.grid_ptr {
                    self.publish_tracked_grid()?;
                } else if self.fold_tracker.has_dirty() {
                    self.flush_folds(true)?;
                }
            }
            self.fold_tracker.bind_target(grid, key);
        }
        let publish = grid.grid_publish();
        let needs_blit = {
            let mut state = publish.lock().expect("grid publish state poisoned");
            if state.published {
                let has_ever = state.has_ever();
                state.ensure_shape(key.shape());
                has_ever
            } else {
                false
            }
        };
        if needs_blit {
            let bytes = (key.compensation as usize) * size_of::<f32>();
            let failed = OperatorError::Device(DeviceFailure::CommandFailed { code: -1 });
            let device = self.device;
            let command = objc2::rc::autoreleasepool(|_| {
                let command = device.queue.commandBuffer().ok_or(failed.clone())?;
                let encoder = command.blitCommandEncoder().ok_or(failed)?;
                encoder.fillBuffer_range_value(&grid.raw, NSRange::new(0, bytes), 0);
                encoder.endEncoding();
                command.commit();
                Ok::<_, OperatorError>(Command(command))
            })?;
            self.retire_completed_folds()?;
            self.last_committed = Some(command.clone());
            self.fold_commands.push(command);
        }
        let mut state = publish.lock().expect("grid publish state poisoned");
        if state.published {
            state.published = false;
            state.in_flight = None;
            if state.has_ever() {
                state.needs_publish = true;
            }
            drop(state);
            self.fold_tracker.planes.fill(PlaneDirty::EMPTY);
            self.fold_tracker.tile_bits.fill(0);
        }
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

    /// Dispatch intermediate `fold_grid_tiles(publish = 0)` for all dirty
    /// planes (`flush_all == true`) or only planes with
    /// `samples >= FOLD_SAMPLE_BUDGET` (`flush_all == false`). Skips if a
    /// `DeviceCells::defer` host read already published the grid.
    pub(super) fn flush_folds(
        &mut self,
        flush_all: bool,
    ) -> Result<Option<Command>, OperatorError> {
        let Some(key) = self.fold_tracker.key else {
            return Ok(None);
        };
        if let Some(publish) = &self.fold_tracker.publish
            && publish
                .lock()
                .expect("grid publish state poisoned")
                .published
        {
            self.fold_tracker.clear();
            return Ok(None);
        }
        let (fold_cells, any) = self
            .fold_tracker
            .collect_tiles(|plane| flush_all || plane.samples >= FOLD_SAMPLE_BUDGET);
        if !any {
            return Ok(None);
        }
        let grid = self
            .fold_tracker
            .grid
            .clone()
            .expect("tracked fold target retains its grid buffer");
        let batches = [(
            key.term_base,
            key.active_terms,
            self.fold_tracker.staging.as_slice(),
        )];
        let command = encode_fold_batches(self.device, &grid, key.shape(), &batches, false)?;
        self.usage.fold_cells += fold_cells;
        self.retire_completed_folds()?;
        self.last_committed = Some(command.clone());
        self.fold_commands.push(command.clone());
        Ok(Some(command))
    }

    /// Fold and publish (`publish = 1`) every term/tile ever dirtied on the
    /// tracked accumulator into `grid[0..count]` and clear the tracker's
    /// active dirty state. Safe and zero-cost if already published by a
    /// `DeviceCells::defer` host read.
    pub(super) fn publish_tracked_grid(&mut self) -> Result<Option<Command>, OperatorError> {
        let Some(publish) = self.fold_tracker.publish.clone() else {
            self.fold_tracker.clear();
            return Ok(None);
        };
        let Some(grid) = self.fold_tracker.grid.clone() else {
            self.fold_tracker.clear();
            return Ok(None);
        };
        let outcome = {
            let mut state = publish.lock().expect("grid publish state poisoned");
            publish_state_locked(self.device, &grid, &mut state)?
        };
        self.fold_tracker.clear();
        let Some((command, fold_cells, seq)) = outcome else {
            return Ok(None);
        };
        self.usage.fold_cells += fold_cells;
        self.retire_completed_folds()?;
        self.last_committed = Some(command.clone());
        self.fold_commands.push(command.clone());
        self.fold_tracker.pending_publish.push((seq, publish));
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
            self.fold_tracker.clear_pending_publish();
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
        self.fold_tracker.clear_pending_publish();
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
        // Below the 262,144-sample budget on a deferred backend, fold_grid is
        // deferred until budget, mode switch, complete(), or drop().
        assert_eq!(backend.usage.fold_cells, 0);
        assert!(backend.fold_tracker.has_dirty());
        let slot = &backend.ring[(backend.next + super::super::RING - 1) % super::super::RING];
        let spread = slot.command.clone().unwrap();
        // Flushing via complete() folds only the touched 7x7 support on the
        // active PSF mode and completes all commands.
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
        // Exactly plane 2 reached 262,144 samples -> intermediate fold visited
        // its 7x7 = 49 cells ONLY (planes 0, 1, 3 untouched -> 0 fold cells!).
        assert_eq!(backend.usage.fold_cells, 49);
        assert!(!backend.fold_tracker.has_dirty());
        // complete() publishes plane 2's 49 touched cells into grid[0..count]
        // (49 + 49 = 98 total fold/publish cell visits; untouched planes still 0).
        backend.complete().unwrap();
        assert_eq!(backend.usage.fold_cells, 98);
    }
}
