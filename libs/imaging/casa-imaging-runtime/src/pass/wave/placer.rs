// SPDX-License-Identifier: LGPL-3.0-or-later
//! Parallel row placement into per-owner chunks for a major-cycle wave.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use casa_imaging_metal::LinearCubePair;
use casa_imaging_operator::{NO_CELL, Placement, PlaneRange, SampleBuffer, WeightSlots};
use num_complex::Complex32;

use super::PlacingStages;
use super::chunk::{Chunk, ChunkShape};
use crate::pass::block::{cell_of, row_at};
use crate::pass::cube_weights::{BlockChannelMapping, CubeWeightStore};
use crate::pass::partition::Router;
use crate::pass::{MajorCyclePass, NativeBlock, PassDomain, PassError, WeightCache, WorkerTeam};

/// What placing one block's rows on one domain reads ([`super::Wave::placer`]).
pub(super) struct Placer<'b, 'w, 'p> {
    pub(super) pass: &'w MajorCyclePass<'p>,
    pub(super) target: &'p PassDomain<'p>,
    pub(super) router: &'b Router,
    pub(super) owners: usize,
    pub(super) planes: PlaneRange,
    pub(super) native_residuals: bool,
    pub(super) direct_metal_savemodel: bool,
    pub(super) fused_linear_metal: bool,
    pub(super) shape: ChunkShape,
    /// The pass's kept weights, for the first domain.
    pub(super) weights: Option<(&'w WeightCache, bool)>,
    /// Precomputed per-(row, native channel) cube weights, if active.
    pub(super) cube_weights: Option<&'w CubeWeightStore>,
    pub(super) cube_block_weights: &'b [f32],
    pub(super) cube_channel_map: &'b [usize],
    pub(super) cube_mapping: BlockChannelMapping,
    /// The slot of the block's first sample.
    pub(super) weight_base: usize,
    /// Rows of the domain's work histogram, when it is region-split.
    pub(super) grid_rows: Option<usize>,
    pub(super) block: &'b NativeBlock,
    pub(super) index: usize,
    pub(super) ordered: bool,
}

impl Placer<'_, '_, '_> {
    /// Place the rows `chunks` hold on `team`: each placement into its
    /// owner's buffer, and every placement into the weight owner's when the
    /// pass grids the weight image on one owner; each chunk's gridding work
    /// by anchor row beside them.
    pub(super) fn place(&self, team: &WorkerTeam, chunks: &mut [Chunk]) -> Result<(), PassError> {
        let route_weight = self.pass.modes.weight && self.router.weight_owner().is_some();
        team.for_each_mut(chunks, |_, chunk| self.place_chunk(route_weight, chunk))
    }

    /// Place `chunks` using detached scoped tasks so placement returns as soon
    /// as all chunks finish without stalling behind stolen outer owner drains,
    /// returning the [`PlacingStages`] wall-time split (#811).
    pub(super) fn place_pipelined(
        &self,
        team: &WorkerTeam,
        chunks: &mut [Chunk],
    ) -> Result<PlacingStages, PassError> {
        let route_weight = self.pass.modes.weight && self.router.weight_owner().is_some();
        let dispatched = Instant::now();
        let first_start_ns = AtomicU64::new(u64::MAX);
        let last_end_ns = AtomicU64::new(0);
        team.for_each_mut_detached(chunks, |_, chunk| {
            let start_ns = elapsed_ns(dispatched);
            first_start_ns.fetch_min(start_ns, Ordering::Relaxed);
            let result = self.place_chunk(route_weight, chunk);
            let end_ns = elapsed_ns(dispatched);
            last_end_ns.fetch_max(end_ns, Ordering::Relaxed);
            result
        })?;
        let total_ns = elapsed_ns(dispatched);
        Ok(placing_stages(
            first_start_ns.load(Ordering::Relaxed),
            last_end_ns.load(Ordering::Relaxed),
            total_ns,
        ))
    }

    fn place_chunk(&self, route_weight: bool, chunk: &mut Chunk) -> Result<(), PassError> {
        let Self {
            pass,
            target,
            router,
            owners,
            planes,
            native_residuals,
            direct_metal_savemodel,
            fused_linear_metal,
            shape,
            weights,
            cube_weights,
            cube_block_weights,
            cube_channel_map,
            cube_mapping,
            weight_base,
            grid_rows,
            block,
            index,
            ordered,
        } = *self;
        let channels = block.channels();
        chunk.placed = 0;
        chunk.owned[..owners]
            .iter_mut()
            .for_each(SampleBuffer::clear);
        chunk.weight_owned.clear();
        chunk.cell_indices.clear();
        chunk.linear_pairs[..owners].iter_mut().for_each(Vec::clear);
        chunk.has_partial_flags = false;
        chunk.missed_rows.clear();
        chunk.row_work.clear();
        if let Some(rows) = grid_rows {
            chunk.row_work.resize(rows, 0);
        }
        let model_planes = fused_linear_metal.then(|| {
            target
                .resampler
                .model_planes(planes, pass.native_spacing_hz)
        });
        for position in chunk.rows.clone() {
            let row_index = row_at(block, ordered, position);
            let native = block.row(index, row_index);
            let header = block.header(row_index);
            let (
                owned,
                weight_owned,
                cell_indices,
                linear_pairs,
                placed,
                row_work,
                row_weights,
                has_partial_flags,
                missed_rows,
            ) = (
                &mut chunk.owned,
                &mut chunk.weight_owned,
                &mut chunk.cell_indices,
                &mut chunk.linear_pairs,
                &mut chunk.placed,
                &mut chunk.row_work,
                &mut chunk.row_weights,
                &mut chunk.has_partial_flags,
                &mut chunk.missed_rows,
            );
            let slots = if let Some(store) = cube_weights {
                let row_slice = if store.is_spilled() {
                    &cube_block_weights[row_index * channels..(row_index + 1) * channels]
                } else {
                    store.row_in_memory(
                        (block.partition(), header.context.field, header.field_row),
                        cube_mapping,
                        cube_channel_map,
                        channels,
                        row_weights,
                    )
                };
                Some(WeightSlots::StoredCube(row_slice))
            } else {
                weights.and_then(|(cache, filled)| {
                    cache.row(weight_base + row_index * channels, channels, filled)
                })
            };
            let mut row_samples = 0;
            let mut keep = |placement: &Placement, values: &[Complex32], weights: &[f32]| {
                row_samples += 1;
                if !planes.contains(placement.plane) {
                    return None;
                }
                if route_weight {
                    weight_owned.push(*placement, values, weights);
                }
                *placed += 1;
                let (owner, work) = router.owner_and_work(target.operator, placement);
                if let Some((row, work)) = work
                    && let Some(total) = row_work.get_mut(row)
                {
                    *total += work;
                }
                Some(owner)
            };
            if direct_metal_savemodel {
                target.resampler.place_each_sourced(
                    target.operator,
                    pass.weighting,
                    &native,
                    cell_of(position, channels),
                    slots,
                    |placement, values, weights, source| {
                        if let Some(owner) = keep(&placement, values, weights) {
                            owned[owner].push(placement, values, weights);
                            cell_indices.push(source.cells[0]);
                        }
                    },
                )?;
                if !native.row_flag && native.context.antennas[0] != native.context.antennas[1] {
                    let npol = shape.npol;
                    let mut unflagged_ch = 0usize;
                    for ch in 0..channels {
                        let flagged = native.flags[ch * npol..(ch + 1) * npol]
                            .iter()
                            .filter(|&&flag| flag)
                            .count();
                        if flagged > 0 && flagged < npol {
                            *has_partial_flags = true;
                        }
                        if flagged < npol {
                            unflagged_ch += 1;
                        }
                    }
                    if row_samples < unflagged_ch {
                        missed_rows.push(row_index);
                    }
                }
            } else if fused_linear_metal {
                let model_planes = model_planes.expect("fused linear metal computes model planes");
                let ok = target.resampler.place_each_linear_pair(
                    target.operator,
                    pass.weighting,
                    &native,
                    model_planes,
                    slots,
                    |placement, values, weights, legs| {
                        if let Some(owner) = keep(&placement, values, weights) {
                            owned[owner].push(placement, values, weights);
                            linear_pairs[owner].push(pack_linear_pair(legs));
                        }
                    },
                )?;
                if !ok {
                    let observed_hz = native
                        .frequencies_hz
                        .windows(2)
                        .fold(0.0_f64, |widest, pair| {
                            widest.max((pair[1] - pair[0]).abs())
                        });
                    return Err(PassError::NativeSpacing {
                        observed_hz,
                        bound_hz: pass.native_spacing_hz,
                    });
                }
            } else if native_residuals {
                target.resampler.place_each_sourced(
                    target.operator,
                    pass.weighting,
                    &native,
                    cell_of(position, channels),
                    slots,
                    |placement, values, weights, source| {
                        if let Some(owner) = keep(&placement, values, weights) {
                            owned[owner].push_sourced(placement, values, weights, source);
                        }
                    },
                )?;
            } else {
                target.resampler.place_each(
                    target.operator,
                    pass.weighting,
                    &native,
                    slots,
                    |placement, values, weights| {
                        if let Some(owner) = keep(&placement, values, weights) {
                            owned[owner].push(placement, values, weights);
                        }
                    },
                )?;
            }
            debug_assert!(
                row_samples <= shape.row,
                "a row places within the chunk's per-row bound"
            );
        }
        debug_assert!(
            chunk.placed as usize <= shape.placements && chunk.capacity_bytes() == shape.bytes(),
            "a chunk places within the placements it was allocated for"
        );
        Ok(())
    }
}

type LinearLeg = Option<(u32, f64, Complex32, casa_imaging_operator::CfKey, bool)>;

#[inline]
fn pack_linear_pair(legs: [LinearLeg; 2]) -> LinearCubePair {
    let mut pair = LinearCubePair {
        plane: [NO_CELL; 2],
        ..LinearCubePair::default()
    };
    if let Some((plane, freq_scale, alpha, cf, w_positive)) = legs[0] {
        pair.freq_scale[0] = freq_scale;
        pair.alpha[0] = [alpha.re, alpha.im];
        pair.plane[0] = plane;
        pair.cf[0] = cf;
        pair.flags[0] = u16::from(w_positive);
    }
    if let Some((plane, freq_scale, alpha, cf, w_positive)) = legs[1] {
        pair.freq_scale[1] = freq_scale;
        pair.alpha[1] = [alpha.re, alpha.im];
        pair.plane[1] = plane;
        pair.cf[1] = cf;
        pair.flags[1] = u16::from(w_positive);
    }
    pair
}

fn elapsed_ns(since: Instant) -> u64 {
    since.elapsed().as_nanos().min(u64::MAX as u128) as u64
}

fn placing_stages(first_start_ns: u64, last_end_ns: u64, total_ns: u64) -> PlacingStages {
    if first_start_ns == u64::MAX {
        return PlacingStages {
            thread_wait: Duration::from_nanos(total_ns),
            ..PlacingStages::default()
        };
    }
    let start = first_start_ns.min(total_ns);
    let end = last_end_ns.clamp(start, total_ns);
    PlacingStages {
        thread_wait: Duration::from_nanos(start),
        work_span: Duration::from_nanos(end - start),
        join_stall: Duration::from_nanos(total_ns - end),
    }
}
