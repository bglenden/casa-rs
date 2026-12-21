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
    partial_flag_cells: Vec<(u32, u8)>,
    partial_flag_overflow: bool,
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
        let mut partial_flag_scans = 0u64;
        let mut zero_flagged_elapsed = std::time::Duration::ZERO;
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
                    if next.partial_flag_overflow {
                        partial_flag_scans += 1;
                    }
                }
                if let Some(prev) = pending.take() {
                    zero_flagged_elapsed += self.flush_pending_direct(prev, team, sink, release)?;
                }
                pending = Some(next);
                Ok(())
            },
        );
        match streamed {
            Ok(blocks) => {
                let flushed = pending.take().map_or(Ok(()), |last| {
                    let elapsed = self.flush_pending_direct(last, team, sink, &mut |_| {})?;
                    zero_flagged_elapsed += elapsed;
                    Ok(())
                });
                let completed = self.domains[0].owners[0].complete();
                tracing::info!(
                    blocks,
                    missed_rows = missed_rows_total,
                    partial_flag_blocks,
                    partial_flag_scans,
                    zero_flagged_seconds = zero_flagged_elapsed.as_secs_f64(),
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
        let dispatched = self.dispatch_direct_block(block, 0, team)?;
        let result = self
            .write_direct_slot(
                block,
                0,
                dispatched.token,
                dispatched.total_cells,
                dispatched.missed_rows,
                dispatched.has_partial_flags,
                dispatched.partial_flag_cells,
                dispatched.partial_flag_overflow,
                team,
                sink,
            )
            .map(|_| ());
        let completed = self.domains[0].owners[0].complete();
        result.and(completed)
    }

    fn submit_direct_block(
        &mut self,
        block: NativeBlock,
        slot: usize,
        team: &WorkerTeam,
    ) -> Result<PendingDirect, PassError> {
        let dispatched = self.dispatch_direct_block(&block, slot, team)?;
        Ok(PendingDirect {
            block,
            slot,
            token: dispatched.token,
            total_cells: dispatched.total_cells,
            missed_rows: dispatched.missed_rows,
            has_partial_flags: dispatched.has_partial_flags,
            partial_flag_cells: dispatched.partial_flag_cells,
            partial_flag_overflow: dispatched.partial_flag_overflow,
        })
    }

    fn dispatch_direct_block(
        &mut self,
        block: &NativeBlock,
        slot: usize,
        team: &WorkerTeam,
    ) -> Result<DispatchedDirect, PassError> {
        let rows = block.len();
        let total_cells = rows * block.channels() * block.correlations();
        if total_cells == 0 {
            self.weight_base += rows * block.channels();
            return Ok(DispatchedDirect::empty());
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
            partial_flag_cells: Vec::new(),
            partial_flag_overflow: false,
        };
        ctx.place_slices(block, team, false)?;
        let missed_rows = std::mem::take(&mut ctx.missed_rows);
        let has_partial_flags = ctx.has_partial_flags;
        let partial_flag_cells = std::mem::take(&mut ctx.partial_flag_cells);
        let partial_flag_overflow = ctx.partial_flag_overflow;
        let token = self.domains[0].owners[0].last_command_token();
        self.weight_base += rows * block.channels();
        Ok(DispatchedDirect {
            token,
            total_cells,
            missed_rows,
            has_partial_flags,
            partial_flag_cells,
            partial_flag_overflow,
        })
    }

    fn flush_pending_direct(
        &mut self,
        pending: PendingDirect,
        team: &WorkerTeam,
        sink: &mut VisibilitySink<'_>,
        release: &mut dyn FnMut(NativeBlock),
    ) -> Result<std::time::Duration, PassError> {
        let PendingDirect {
            block,
            slot,
            token,
            total_cells,
            missed_rows,
            has_partial_flags,
            partial_flag_cells,
            partial_flag_overflow,
        } = pending;
        let elapsed = self.write_direct_slot(
            &block,
            slot,
            token,
            total_cells,
            missed_rows,
            has_partial_flags,
            partial_flag_cells,
            partial_flag_overflow,
            team,
            sink,
        )?;
        release(block);
        Ok(elapsed)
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
        partial_flag_cells: Vec<(u32, u8)>,
        partial_flag_overflow: bool,
        team: &WorkerTeam,
        sink: &mut VisibilitySink<'_>,
    ) -> Result<std::time::Duration, PassError> {
        if let Some(token) = token {
            self.domains[0].owners[0].wait_command_token(token)?;
        }
        if total_cells == 0 {
            (sink.write)(block, &[]).map_err(PassError::VisibilityWrite)?;
            return Ok(std::time::Duration::ZERO);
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
            (sink.write)(block, host_preds).map_err(PassError::VisibilityWrite)?;
            return Ok(std::time::Duration::ZERO);
        }
        // SAFETY: `MetalBackend::native_cells` allocates `StorageModeShared`
        // unified memory; `wait_command_token(token)` waited for every command
        // accessing `direct_pair[slot]`; the next block targets `slot ^ 1`; and
        // `direct_pair[slot]` is not submitted again until `sink.write` returns.
        let cells = unsafe { &mut direct_pair[slot].host_cells_mut()[..total_cells] };
        let missed_empty = missed_rows.is_empty();
        if !missed_empty {
            let target = &self.pass.domains[0];
            let model = self.domains[0]
                .model
                .expect("direct Metal savemodel has a prepared model");
            predict_missed_rows(target, model, block, missed_rows, cells, team)?;
        }
        let zero_elapsed = if has_partial_flags {
            let started = std::time::Instant::now();
            if missed_empty && !partial_flag_overflow {
                zero_partial_flag_cells(block.correlations(), &partial_flag_cells, cells);
            } else {
                zero_flagged_cells(block, cells, team, missed_empty);
            }
            started.elapsed()
        } else {
            std::time::Duration::ZERO
        };
        (sink.write)(block, &*cells).map_err(PassError::VisibilityWrite)?;
        Ok(zero_elapsed)
    }
}

struct DispatchedDirect {
    token: Option<CommandToken>,
    total_cells: usize,
    missed_rows: Vec<usize>,
    has_partial_flags: bool,
    partial_flag_cells: Vec<(u32, u8)>,
    partial_flag_overflow: bool,
}

impl DispatchedDirect {
    fn empty() -> Self {
        Self {
            token: None,
            total_cells: 0,
            missed_rows: Vec::new(),
            has_partial_flags: false,
            partial_flag_cells: Vec::new(),
            partial_flag_overflow: false,
        }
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

fn zero_partial_flag_cells(npol: usize, partial_cells: &[(u32, u8)], cells: &mut [Complex32]) {
    for &(cell, mut mask) in partial_cells {
        let base = cell as usize * npol;
        while mask != 0 {
            let pol = mask.trailing_zeros() as usize;
            mask &= mask - 1;
            cells[base + pol] = Complex32::default();
        }
    }
}

fn zero_flagged_cells(
    block: &NativeBlock,
    cells: &mut [Complex32],
    team: &WorkerTeam,
    skip_all_flagged: bool,
) {
    let rows = block.len();
    let npol = block.correlations();
    let row_cells = block.channels() * npol;
    let lane_rows = rows.div_ceil(team.workers().max(1)).max(1);
    let mut lanes: Vec<&mut [Complex32]> = cells.chunks_mut(lane_rows * row_cells).collect();
    let _ = team.for_each_mut(&mut lanes, |lane_idx, lane| -> Result<(), PassError> {
        let row_start = lane_idx * lane_rows;
        for (local_row, row_slice) in lane.chunks_exact_mut(row_cells).enumerate() {
            let native = block.row(0, row_start + local_row);
            if native.row_flag {
                continue;
            }
            match npol {
                4 => {
                    for (dst, fl) in row_slice
                        .as_chunks_mut::<4>()
                        .0
                        .iter_mut()
                        .zip(native.flags.as_chunks::<4>().0)
                    {
                        let word = u32::from_ne_bytes([
                            fl[0] as u8,
                            fl[1] as u8,
                            fl[2] as u8,
                            fl[3] as u8,
                        ]);
                        if word == 0 || (skip_all_flagged && word == 0x0101_0101) {
                            continue;
                        }
                        for (cell, &flag) in dst.iter_mut().zip(fl) {
                            if flag {
                                *cell = Complex32::default();
                            }
                        }
                    }
                }
                2 => {
                    for (dst, fl) in row_slice
                        .as_chunks_mut::<2>()
                        .0
                        .iter_mut()
                        .zip(native.flags.as_chunks::<2>().0)
                    {
                        let word = u16::from_ne_bytes([fl[0] as u8, fl[1] as u8]);
                        if word == 0 || (skip_all_flagged && word == 0x0101) {
                            continue;
                        }
                        if fl[0] {
                            dst[0] = Complex32::default();
                        }
                        if fl[1] {
                            dst[1] = Complex32::default();
                        }
                    }
                }
                _ => {
                    for (dst, &flag) in row_slice.iter_mut().zip(native.flags) {
                        if flag {
                            *dst = Complex32::default();
                        }
                    }
                }
            }
        }
        Ok(())
    });
}

#[cfg(test)]
mod tests {
    use casa_imaging_operator::RowContext;

    use super::*;
    use crate::pass::{BlockShape, DomainProjection, NativeRowHeader, RowAddress};

    fn make_block(rows: usize, channels: usize, npol: usize, flags: &[bool]) -> NativeBlock {
        let shape = BlockShape {
            rows,
            spectrum: casa_imaging_operator::RowSpectrum::evenly_spaced(channels),
            correlations: npol,
            domains: 1,
        };
        let mut block = NativeBlock::with_capacity(shape);
        let ch_idx: Vec<u32> = (0..channels as u32).collect();
        let corr_idx: Vec<u32> = (0..npol as u32).collect();
        block.reset(1, &ch_idx, &corr_idx);
        let row_cells = channels * npol;
        let freqs = vec![1.0e9; channels];
        let vals = vec![Complex32::new(1.0, 2.0); row_cells];
        let wts = vec![1.0_f32; row_cells];
        let proj = [DomainProjection {
            row_flag: false,
            uvw_m: [1.0, 2.0, 3.0],
            phase_shift_m: 0.0,
            pointing_offset_rad: [0.0; 2],
        }];
        for r in 0..rows {
            let header = NativeRowHeader {
                selection_centres_hz: None,
                row_flag: false,
                context: RowContext {
                    antennas: [0, 1],
                    antenna_types: [0, 0],
                    time_s: r as f64,
                    field: 0,
                    spectral_window: 0,
                    parallactic_angle_rad: [0.0; 2],
                    native_frequency_ratio: 1.0,
                    original_uvw_m: None,
                },
                field_row: r as u64,
                address: RowAddress::UNADDRESSED,
            };
            block.push_row(
                header,
                &proj,
                &freqs,
                &vals,
                &wts,
                &flags[r * row_cells..(r + 1) * row_cells],
            );
        }
        block
    }

    #[test]
    fn zero_partial_and_word_skip_match_cell_semantics() {
        let team = WorkerTeam::new(2).unwrap();
        // 4 pols: ch0 unflagged, ch1 partially flagged, ch2 all flagged.
        let flags = [
            false, false, false, false, true, false, false, true, true, true, true, true,
        ];
        let block = make_block(1, 3, 4, &flags);
        let sentinel = Complex32::new(7.0, -3.0);
        let mut cells_partial = vec![sentinel; 12];
        zero_partial_flag_cells(4, &[(1, 0b1001)], &mut cells_partial);
        assert_eq!(&cells_partial[0..4], &[sentinel; 4]);
        assert_eq!(
            &cells_partial[4..8],
            &[
                Complex32::default(),
                sentinel,
                sentinel,
                Complex32::default()
            ]
        );
        assert_eq!(&cells_partial[8..12], &[sentinel; 4]);

        let mut cells_skip = vec![sentinel; 12];
        zero_flagged_cells(&block, &mut cells_skip, &team, true);
        assert_eq!(cells_skip, cells_partial);

        let mut cells_full = vec![sentinel; 12];
        zero_flagged_cells(&block, &mut cells_full, &team, false);
        assert_eq!(&cells_full[8..12], &[Complex32::default(); 4]);
    }
}
