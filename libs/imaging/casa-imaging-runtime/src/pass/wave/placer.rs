// SPDX-License-Identifier: LGPL-3.0-or-later
//! Parallel row placement into per-owner chunks for a major-cycle wave.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use casa_imaging_metal::LinearCubePair;
use casa_imaging_operator::{
    Basis, CellHold, CellLocation, CfKey, ConvolutionFunctionSet, GridEdge, GridGeometry,
    NativeRow, Placement, PlaneRange, SampleBuffer, WeightSlots,
};
use num_complex::Complex32;

const SPEED_OF_LIGHT_M_PER_S: f64 = 299_792_458.0;
const ZERO_VALUES: [Complex32; 4] = [Complex32::new(0.0, 0.0); 4];
const ZERO_WEIGHTS: [f32; 4] = [0.0; 4];

use super::PlacingStages;
use super::chunk::{Chunk, ChunkShape, MAX_PARTIAL_FLAG_CELLS};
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
        chunk.partial_flag_cells.clear();
        chunk.partial_flag_overflow = false;
        chunk.missed_rows.clear();
        chunk.row_work.clear();
        if let Some(rows) = grid_rows {
            chunk.row_work.resize(rows, 0);
        }
        let all_planes = planes.start == 0 && planes.end >= target.operator.basis().planes();
        let trivial_single_owner =
            owners == 1 && !route_weight && grid_rows.is_none() && all_planes;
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
                partial_flag_cells,
                partial_flag_overflow,
                missed_rows,
                place_stats,
            ) = (
                &mut chunk.owned,
                &mut chunk.weight_owned,
                &mut chunk.cell_indices,
                &mut chunk.linear_pairs,
                &mut chunk.placed,
                &mut chunk.row_work,
                &mut chunk.row_weights,
                &mut chunk.has_partial_flags,
                &mut chunk.partial_flag_cells,
                &mut chunk.partial_flag_overflow,
                &mut chunk.missed_rows,
                &mut chunk.place_stats,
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
                if trivial_single_owner {
                    *placed += 1;
                    return Some(0);
                }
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
                debug_assert_eq!(owners, 1, "direct Metal savemodel is single-owner");
                self.place_direct_metal_row(
                    &native,
                    slots,
                    position,
                    row_index,
                    channels,
                    &mut keep,
                    owned,
                    cell_indices,
                    has_partial_flags,
                    partial_flag_cells,
                    partial_flag_overflow,
                    missed_rows,
                    place_stats,
                )?;
            } else if fused_linear_metal {
                let model_planes = model_planes.expect("fused linear metal computes model planes");
                let ok = target.resampler.place_each_linear_pair_counted(
                    target.operator,
                    pass.weighting,
                    &native,
                    model_planes,
                    slots,
                    Some(place_stats),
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
                target.resampler.place_each_sourced_counted(
                    target.operator,
                    pass.weighting,
                    &native,
                    cell_of(position, channels),
                    slots,
                    Some(place_stats),
                    |placement, values, weights, source| {
                        if let Some(owner) = keep(&placement, values, weights) {
                            owned[owner].push_sourced(placement, values, weights, source);
                        }
                    },
                )?;
            } else {
                target.resampler.place_each_counted(
                    target.operator,
                    pass.weighting,
                    &native,
                    slots,
                    Some(place_stats),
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

    #[allow(clippy::too_many_arguments)]
    fn place_direct_metal_row(
        &self,
        native: &NativeRow<'_>,
        slots: Option<WeightSlots<'_>>,
        position: usize,
        row_index: usize,
        channels: usize,
        keep: &mut impl FnMut(&Placement, &[Complex32], &[f32]) -> Option<usize>,
        owned: &mut [SampleBuffer],
        cell_indices: &mut Vec<u32>,
        has_partial_flags: &mut bool,
        partial_flag_cells: &mut Vec<(u32, u8)>,
        partial_flag_overflow: &mut bool,
        missed_rows: &mut Vec<usize>,
        place_stats: &mut casa_imaging_operator::PlaceStats,
    ) -> Result<(), PassError> {
        let first_cell = cell_of(position, channels);
        if self.target.resampler.is_direct() {
            let active_row =
                !native.row_flag && native.context.antennas[0] != native.context.antennas[1];
            let mut next_ch = 0usize;
            let mut miss_placer: Option<Option<DirectMissPlacer>> = None;
            let mut fell_back = false;
            let mut miss_ctx = DirectMissContext {
                target: self.target,
                native,
                planes: self.planes,
                npol: self.shape.npol,
                row_index,
                first_cell,
                active_row,
                miss_placer: &mut miss_placer,
                fell_back: &mut fell_back,
            };
            self.target.resampler.place_each_sourced_counted(
                self.target.operator,
                self.pass.weighting,
                native,
                first_cell,
                slots,
                Some(place_stats),
                |placement, values, weights, source| {
                    let ch = (source.cells[0] - first_cell) as usize;
                    miss_ctx.emit_skipped(
                        next_ch..ch,
                        owned,
                        cell_indices,
                        has_partial_flags,
                        partial_flag_cells,
                        partial_flag_overflow,
                        missed_rows,
                    );
                    next_ch = ch + 1;
                    if let Some(owner) = keep(&placement, values, weights) {
                        owned[owner].push(placement, values, weights);
                        cell_indices.push(source.cells[0]);
                    }
                },
            )?;
            miss_ctx.emit_skipped(
                next_ch..channels,
                owned,
                cell_indices,
                has_partial_flags,
                partial_flag_cells,
                partial_flag_overflow,
                missed_rows,
            );
            return Ok(());
        }
        let mut placed_here = 0usize;
        self.target.resampler.place_each_sourced_counted(
            self.target.operator,
            self.pass.weighting,
            native,
            first_cell,
            slots,
            Some(place_stats),
            |placement, values, weights, source| {
                placed_here += 1;
                if let Some(owner) = keep(&placement, values, weights) {
                    owned[owner].push(placement, values, weights);
                    cell_indices.push(source.cells[0]);
                }
            },
        )?;
        if !native.row_flag && native.context.antennas[0] != native.context.antennas[1] {
            let npol = self.shape.npol;
            let mut unflagged_ch = 0usize;
            for ch in 0..channels {
                let flagged = if npol <= 32 {
                    native.flags.channel_flag_bits(npol, ch).count_ones() as usize
                } else {
                    (0..npol)
                        .filter(|&p| native.flags.get(ch * npol + p))
                        .count()
                };
                if flagged > 0 && flagged < npol {
                    *has_partial_flags = true;
                    *partial_flag_overflow = true;
                }
                if flagged < npol {
                    unflagged_ch += 1;
                }
            }
            if placed_here < unflagged_ch {
                missed_rows.push(row_index);
            }
        }
        Ok(())
    }
}

struct DirectMissContext<'a, 'p> {
    target: &'p PassDomain<'p>,
    native: &'a NativeRow<'a>,
    planes: PlaneRange,
    npol: usize,
    row_index: usize,
    first_cell: u32,
    active_row: bool,
    miss_placer: &'a mut Option<Option<DirectMissPlacer>>,
    fell_back: &'a mut bool,
}

impl DirectMissContext<'_, '_> {
    #[allow(clippy::too_many_arguments)]
    fn emit_skipped(
        &mut self,
        range: std::ops::Range<usize>,
        owned: &mut [SampleBuffer],
        cell_indices: &mut Vec<u32>,
        has_partial_flags: &mut bool,
        partial_flag_cells: &mut Vec<(u32, u8)>,
        partial_flag_overflow: &mut bool,
        missed_rows: &mut Vec<usize>,
    ) {
        if !self.active_row || *self.fell_back || !self.planes.contains(0) || range.is_empty() {
            return;
        }
        let cf = self.target.operator.cf();
        let geometry = self.target.operator.geometry();
        let basis = self.target.operator.basis();
        let npol = self.npol;
        for skip_ch in range {
            let (flagged, mask) = if npol <= 32 {
                let bits = self.native.flags.channel_flag_bits(npol, skip_ch);
                (bits.count_ones() as usize, bits as u8)
            } else {
                let mut f = 0usize;
                let mut m = 0u8;
                for pol in 0..npol {
                    if self.native.flags.get(skip_ch * npol + pol) {
                        f += 1;
                        if pol < 8 {
                            m |= 1u8 << pol;
                        }
                    }
                }
                (f, m)
            };
            if flagged == npol {
                continue;
            }
            let placer = self
                .miss_placer
                .get_or_insert_with(|| DirectMissPlacer::new(cf, geometry, self.native));
            let Some(placer) = placer.as_mut() else {
                *self.fell_back = true;
                return;
            };
            match placer.locate(cf, geometry, basis, self.native, skip_ch) {
                DirectMiss::Place(placement, _location) => {
                    let cell = self.first_cell + skip_ch as u32;
                    if flagged > 0 {
                        *has_partial_flags = true;
                        if npol <= 8 && !*partial_flag_overflow {
                            if partial_flag_cells.len() < MAX_PARTIAL_FLAG_CELLS {
                                partial_flag_cells.push((cell, mask));
                            } else {
                                *partial_flag_overflow = true;
                            }
                        } else {
                            *partial_flag_overflow = true;
                        }
                    }
                    owned[0].push(placement, &ZERO_VALUES[..npol], &ZERO_WEIGHTS[..npol]);
                    cell_indices.push(cell);
                }
                DirectMiss::Skip => {}
                DirectMiss::Fallback => {
                    missed_rows.push(self.row_index);
                    *self.fell_back = true;
                    return;
                }
            }
        }
    }
}

enum DirectMiss {
    Place(Placement, CellLocation),
    Skip,
    Fallback,
}

/// Lazily matches `casa-imaging-operator`'s `locate_sample` rules for direct
/// single-domain Metal `savemodel` channels skipped by `place_each_sourced`
/// (partial-pol flags or zero imaging weight), emitting zero-weight
/// prediction-only placements so the GPU predicts them in-pass without falling
/// back to CPU `predict_row`.
struct DirectMissPlacer {
    hold: CellHold,
    gradient: [f32; 2],
    uniform: Option<CfKey>,
    key: Option<CfKey>,
    oversampling: u16,
    half_support: [u16; 2],
}

impl DirectMissPlacer {
    fn new(
        cf: &dyn ConvolutionFunctionSet,
        geometry: &GridGeometry,
        row: &NativeRow<'_>,
    ) -> Option<Self> {
        let gradient = if cf.pointing_ramp() {
            if !cf.admits_pointing(geometry, row.pointing_offset_rad) {
                return None;
            }
            geometry.pointing_gradient(row.pointing_offset_rad)
        } else {
            [0.0, 0.0]
        };
        Some(Self {
            hold: CellHold::new(),
            gradient,
            uniform: cf.uniform_key(),
            key: None,
            oversampling: 0,
            half_support: [0, 0],
        })
    }

    fn locate(
        &mut self,
        cf: &dyn ConvolutionFunctionSet,
        geometry: &GridGeometry,
        basis: Basis,
        row: &NativeRow<'_>,
        channel: usize,
    ) -> DirectMiss {
        let frequency_hz = row.frequencies_hz[channel];
        let scale = frequency_hz / SPEED_OF_LIGHT_M_PER_S;
        let w = row.uvw_m[2] * scale;
        let key = match self.uniform {
            Some(key) => key,
            None if cf.admits(w) => {
                let key = cf.key(&row.context, frequency_hz, w);
                if cf.prediction_key(&row.context, frequency_hz, w, channel) != key {
                    return DirectMiss::Fallback;
                }
                key
            }
            None => return DirectMiss::Skip,
        };
        if self.key != Some(key) {
            self.key = Some(key);
            self.oversampling = cf.gridding_oversampling(key);
            if !cf.weighs_samples_off_the_grid() {
                self.half_support = cf.placement_half_support(key, &mut self.hold);
            }
        }
        let (u, v) = (row.uvw_m[0] * scale, row.uvw_m[1] * scale);
        let location = geometry.locate(u, v, self.oversampling);
        let gridded = match cf.grid_edge() {
            GridEdge::Whole => {
                cf.weighs_samples_off_the_grid() || geometry.fits(location, self.half_support)
            }
            GridEdge::Clipped | GridEdge::Sectioned => {
                geometry.reaches(location, self.half_support)
            }
        };
        if !gridded {
            return DirectMiss::Skip;
        }
        let phase = std::f64::consts::TAU * row.phase_shift_m * scale;
        DirectMiss::Place(
            Placement {
                u,
                v,
                w,
                prediction_w_positive: if self.uniform.is_some() {
                    w > 0.0
                } else {
                    cf.prediction_w(&row.context, frequency_hz, w) > 0.0
                },
                phase,
                plane: 0,
                spectral: basis.spectral(frequency_hz),
                cf: key,
                gradient: self.gradient,
            },
            location,
        )
    }
}

pub(super) type LinearLeg = Option<(u32, f64, Complex32, casa_imaging_operator::CfKey, bool)>;

#[inline]
pub(super) fn pack_linear_pair(legs: [LinearLeg; 2]) -> LinearCubePair {
    let mut pair = LinearCubePair::default();
    for (slot, leg) in legs.into_iter().enumerate() {
        if let Some((plane, freq_scale, alpha, cf, w_positive)) = leg {
            let (delta, alpha, plane, cf_word) =
                LinearCubePair::pack_leg(plane, freq_scale, [alpha.re, alpha.im], cf, w_positive)
                    .expect(
                        "fused linear cube leg fits packed LinearCubePair (plane < u16::MAX, cube == 0, w_plane == 0, group < 32768)",
                    );
            pair.freq_delta[slot] = delta;
            pair.alpha[slot] = alpha;
            pair.plane[slot] = plane;
            pair.cf_group[slot] = cf_word;
        }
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
