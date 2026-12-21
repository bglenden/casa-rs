// SPDX-License-Identifier: LGPL-3.0-or-later
//! Double-buffered single-pass Metal `predict_and_grid_residual` streaming
//! for direct/nearest single-domain `savemodel`.
//!
//! Overlaps GPU execution of block `N` (writing `direct_predictions[N & 1]`)
//! with synchronous `(sink.write)(&pending_block, host_preds_{N-1})` (reading
//! `direct_predictions[(N - 1) & 1]` after waiting only on `cmd_{N-1}`), using
//! a 3-slot owned source stream so holding 1 pending [`NativeBlock`] never
//! clones, deadlocks, or stalls the producer.

use casa_imaging_metal::CommandToken;
use casa_imaging_operator::{CpuBackend, PredictionScratch, PreparedModelGrids};
use num_complex::Complex32;

use super::{PlaceContext, Wave};
use crate::pass::stream::stream_blocks_owned;
use crate::pass::{
    BoundedSource, Cancel, NativeBlock, PassDomain, PassError, VisibilitySink, WorkerTeam,
};

/// Stream slots used by [`Wave::stream_direct_metal_savemodel`]: one filled by
/// the producer, one submitted to the GPU, and one retained across `sink.write`.
pub(in crate::pass) const DIRECT_SAVEMODEL_SLOTS: usize = 3;

struct PendingDirect {
    block: NativeBlock,
    slot: usize,
    token: Option<CommandToken>,
    total_cells: usize,
    missed_rows: Vec<usize>,
    has_partial_flags: bool,
}

impl<'w, 'm, 'p> Wave<'w, 'm, 'p>
where
    'p: 'm,
{
    /// Stream `source` through single-pass double-buffered Metal
    /// `predict_and_grid_residual`, overlapping block `N`'s GPU dispatch with
    /// block `N - 1`'s synchronous `sink.write`, and flushing the final
    /// pending block plus `owner.complete()` at EOF.
    ///
    /// On any error or cancellation, drains `owner.complete()` before dropping
    /// any retained block or device buffer.
    pub(in crate::pass) fn stream_direct_metal_savemodel(
        &mut self,
        source: &mut dyn BoundedSource,
        cancel: &Cancel,
        timing: bool,
        team: &WorkerTeam,
        sink: &mut VisibilitySink<'_>,
    ) -> Result<u64, PassError> {
        let mut pending: Option<PendingDirect> = None;
        let mut block_idx = 0usize;
        let mut missed_rows_total = 0u64;
        let mut partial_flag_blocks = 0u64;
        let streamed = stream_blocks_owned(
            source,
            cancel,
            timing,
            Some(team),
            DIRECT_SAVEMODEL_SLOTS,
            |block, release| {
                self.prepare_block(&block)?;
                let slot = block_idx & 1;
                block_idx += 1;
                let next = self.submit_direct_block(block, slot, team)?;
                missed_rows_total += next.missed_rows.len() as u64;
                if next.has_partial_flags {
                    partial_flag_blocks += 1;
                }
                if let Some(prev) = pending.take() {
                    self.flush_pending_direct(prev, team, sink, release)?;
                }
                pending = Some(next);
                Ok(())
            },
        );
        match streamed {
            Ok(blocks) => {
                let flushed = pending.take().map_or(Ok(()), |last| {
                    self.flush_pending_direct(last, team, sink, &mut |_| {})
                });
                let completed = self.domains[0].owners[0].complete();
                tracing::info!(
                    blocks,
                    missed_rows = missed_rows_total,
                    partial_flag_blocks,
                    "direct Metal savemodel"
                );
                flushed.and(completed).map(|()| blocks)
            }
            Err(error) => {
                let _ = self.domains[0].owners[0].complete();
                drop(pending);
                Err(error)
            }
        }
    }

    /// Synchronous single-block entry point for callers invoking
    /// [`Wave::consume`] directly.
    pub(super) fn consume_direct_metal_savemodel(
        &mut self,
        block: &NativeBlock,
        team: &WorkerTeam,
        sink: &mut VisibilitySink<'_>,
    ) -> Result<(), PassError> {
        let (token, total_cells, missed_rows, has_partial_flags) =
            self.dispatch_direct_block(block, 0, team)?;
        let result = self.write_direct_slot(
            block,
            0,
            token,
            total_cells,
            missed_rows,
            has_partial_flags,
            team,
            sink,
        );
        let completed = self.domains[0].owners[0].complete();
        result.and(completed)
    }

    fn submit_direct_block(
        &mut self,
        block: NativeBlock,
        slot: usize,
        team: &WorkerTeam,
    ) -> Result<PendingDirect, PassError> {
        let (token, total_cells, missed_rows, has_partial_flags) =
            self.dispatch_direct_block(&block, slot, team)?;
        Ok(PendingDirect {
            block,
            slot,
            token,
            total_cells,
            missed_rows,
            has_partial_flags,
        })
    }

    fn dispatch_direct_block(
        &mut self,
        block: &NativeBlock,
        slot: usize,
        team: &WorkerTeam,
    ) -> Result<(Option<CommandToken>, usize, Vec<usize>, bool), PassError> {
        let rows = block.len();
        let total_cells = rows * block.channels() * block.correlations();
        if total_cells == 0 {
            self.weight_base += rows * block.channels();
            return Ok((None, 0, Vec::new(), false));
        }
        {
            let direct_pair = self
                .direct_predictions
                .as_ref()
                .expect("direct_predictions checked above");
            self.domains[0].owners[0].zero_native_cells(&direct_pair[slot], total_cells)?;
        }
        let Wave {
            pass,
            planes,
            domains,
            native_residuals,
            direct_predictions,
            shape,
            chunks,
            samples,
            weights,
            cube_block_weights,
            cube_channel_map,
            cube_mapping,
            weight_base,
            stages,
            ..
        } = self;
        let direct_pair = direct_predictions
            .as_ref()
            .expect("direct_predictions checked above");
        let mut ctx = PlaceContext {
            pass,
            planes: *planes,
            native_residuals: *native_residuals,
            direct_predictions: Some(&direct_pair[slot]),
            fused_linear_metal: false,
            shape: *shape,
            domains,
            chunks,
            samples,
            weights: *weights,
            cube_block_weights,
            cube_channel_map,
            cube_mapping: *cube_mapping,
            weight_base: *weight_base,
            stages,
            native_model: None,
            missed_rows: Vec::new(),
            has_partial_flags: false,
        };
        ctx.place_slices(block, team, false)?;
        let missed_rows = std::mem::take(&mut ctx.missed_rows);
        let has_partial_flags = ctx.has_partial_flags;
        let token = self.domains[0].owners[0].last_command_token();
        self.weight_base += rows * block.channels();
        Ok((token, total_cells, missed_rows, has_partial_flags))
    }

    fn flush_pending_direct(
        &mut self,
        pending: PendingDirect,
        team: &WorkerTeam,
        sink: &mut VisibilitySink<'_>,
        release: &mut dyn FnMut(NativeBlock),
    ) -> Result<(), PassError> {
        let PendingDirect {
            block,
            slot,
            token,
            total_cells,
            missed_rows,
            has_partial_flags,
        } = pending;
        self.write_direct_slot(
            &block,
            slot,
            token,
            total_cells,
            missed_rows,
            has_partial_flags,
            team,
            sink,
        )?;
        release(block);
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn write_direct_slot(
        &mut self,
        block: &NativeBlock,
        slot: usize,
        token: Option<CommandToken>,
        total_cells: usize,
        missed_rows: Vec<usize>,
        has_partial_flags: bool,
        team: &WorkerTeam,
        sink: &mut VisibilitySink<'_>,
    ) -> Result<(), PassError> {
        if let Some(token) = token {
            self.domains[0].owners[0].wait_command_token(token)?;
        }
        if total_cells == 0 {
            return (sink.write)(block, &[]).map_err(PassError::VisibilityWrite);
        }
        let direct_pair = self
            .direct_predictions
            .as_mut()
            .expect("direct_predictions checked above");
        if missed_rows.is_empty() && !has_partial_flags {
            // SAFETY: `wait_command_token(token)` waited for `zero_native_cells` and
            // every `predict_and_grid_residual` command writing `direct_pair[slot]`.
            // The next block runs against `direct_pair[slot ^ 1]`, and `direct_pair[slot]`
            // is not touched again until after `sink.write` returns.
            let host_preds = unsafe { &direct_pair[slot].host_cells()[..total_cells] };
            return (sink.write)(block, host_preds).map_err(PassError::VisibilityWrite);
        }
        // SAFETY: `MetalBackend::native_cells` allocates `StorageModeShared`
        // unified memory; `wait_command_token(token)` waited for every command
        // accessing `direct_pair[slot]`; the next block targets `slot ^ 1`; and
        // `direct_pair[slot]` is not submitted again until `sink.write` returns.
        let cells = unsafe { &mut direct_pair[slot].host_cells_mut()[..total_cells] };
        if !missed_rows.is_empty() {
            let target = &self.pass.domains[0];
            let model = self.domains[0]
                .model
                .expect("direct Metal savemodel has a prepared model");
            predict_missed_rows(target, model, block, missed_rows, cells, team)?;
        }
        if has_partial_flags {
            zero_flagged_cells(block, cells, team);
        }
        (sink.write)(block, &*cells).map_err(PassError::VisibilityWrite)
    }
}

fn predict_missed_rows(
    target: &PassDomain<'_>,
    model: &PreparedModelGrids,
    block: &NativeBlock,
    mut missed_rows: Vec<usize>,
    cells: &mut [Complex32],
    team: &WorkerTeam,
) -> Result<(), PassError> {
    missed_rows.sort_unstable();
    missed_rows.dedup();
    let row_cells = block.channels() * block.correlations();
    let mut targets: Vec<(usize, &mut [Complex32])> = Vec::with_capacity(missed_rows.len());
    let mut cursor = 0usize;
    let mut rest = cells;
    for row_index in missed_rows {
        let offset = (row_index - cursor) * row_cells;
        let (_, tail) = rest.split_at_mut(offset);
        let (row_slice, next_rest) = tail.split_at_mut(row_cells);
        targets.push((row_index, row_slice));
        rest = next_rest;
        cursor = row_index + 1;
    }
    let lane_count = team.workers().min(targets.len()).max(1);
    let lane_len = targets.len().div_ceil(lane_count);
    let mut lanes: Vec<&mut [(usize, &mut [Complex32])]> = targets.chunks_mut(lane_len).collect();
    team.for_each_mut(&mut lanes, |_, lane| -> Result<(), PassError> {
        let mut cpu = CpuBackend::new();
        let mut scratch = PredictionScratch::default();
        for (row_index, row_slice) in lane.iter_mut() {
            let pred_row = block.prediction_row(0, *row_index);
            row_slice.fill(Complex32::default());
            target.resampler.predict_row(
                target.operator,
                &mut cpu,
                model,
                &pred_row,
                &mut scratch,
                row_slice,
            )?;
        }
        Ok(())
    })
}

fn zero_flagged_cells(block: &NativeBlock, cells: &mut [Complex32], team: &WorkerTeam) {
    let rows = block.len();
    let row_cells = block.channels() * block.correlations();
    let lane_rows = rows.div_ceil(team.workers().max(1)).max(1);
    let mut lanes: Vec<&mut [Complex32]> = cells.chunks_mut(lane_rows * row_cells).collect();
    let _ = team.for_each_mut(&mut lanes, |lane_idx, lane| -> Result<(), PassError> {
        let row_start = lane_idx * lane_rows;
        for (local_row, row_slice) in lane.chunks_exact_mut(row_cells).enumerate() {
            let native = block.row(0, row_start + local_row);
            if native.row_flag {
                continue;
            }
            for (dst, &flag) in row_slice.iter_mut().zip(native.flags) {
                if flag {
                    *dst = Complex32::default();
                }
            }
        }
        Ok(())
    });
}
