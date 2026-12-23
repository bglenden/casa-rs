// SPDX-License-Identifier: LGPL-3.0-or-later
//! Direct-to-ring-slot placement for eligible single-owner GPU waves via
//! [`casa_imaging_operator::DirectRingLease`], bypassing intermediate
//! `SampleBuffer` and `LinearCubePair` allocations and duplicate
//! `GridGeometry::locate` calls.

use std::ops::Range;
use std::time::Instant;

use casa_imaging_operator::{
    DeviceDriver, DeviceGridBackend, DirectFillSlice, DirectFillWork, DirectRingLease, Mode,
    ParallelFor, PlaceStats, SampleBuffer, WeightSlots, Work,
};

use super::placer::pack_linear_pair;
use super::{OwnerBackend, Wave};
use crate::pass::block::row_at;
use crate::pass::{NativeBlock, PassError, WorkerTeam};

/// Per-wave state and hit-rate counters for direct-to-ring placement.
pub(super) struct DirectFillState<D: DeviceDriver> {
    pub(super) scratch: Option<D::DirectScratch>,
    /// Maximum samples per ring slot / staged DMA lease for this backend.
    pub(super) max_sub: usize,
    /// Per-worker channel-gather buffers used only when reading an in-memory
    /// `CubeWeightStore` during direct fill.
    pub(super) row_weights: Vec<Vec<f32>>,
    pub(super) place_stats: PlaceStats,
    pub(super) samples: u64,
    pub(super) sample_buffer_samples: u64,
    pub(super) slices: u64,
    pub(super) skip_reason: Option<&'static str>,
}

impl<D: DeviceDriver> DirectFillState<D> {
    pub(super) fn new(
        skip_reason: Option<&'static str>,
        workers: usize,
        in_memory_cube_channels: usize,
        max_sub: usize,
    ) -> Self {
        let active = skip_reason.is_none();
        let row_weights = if active && in_memory_cube_channels > 0 {
            (0..workers.max(1))
                .map(|_| vec![0.0_f32; in_memory_cube_channels])
                .collect()
        } else {
            Vec::new()
        };
        Self {
            scratch: active.then(D::DirectScratch::default),
            max_sub,
            row_weights,
            place_stats: PlaceStats::default(),
            samples: 0,
            sample_buffer_samples: 0,
            slices: 0,
            skip_reason,
        }
    }

    pub(super) const fn active(&self) -> bool {
        self.scratch.is_some()
    }

    /// Log the one-time-per-wave direct-fill hit-rate summary for M4 checks.
    pub(super) fn log_wave(&self) {
        tracing::info!(
            direct_fill_samples = self.samples,
            sample_buffer_samples = self.sample_buffer_samples,
            direct_fill_slices = self.slices,
            direct_fill_skip_reason = self.skip_reason.unwrap_or("none"),
            "direct fill wave counts"
        );
    }
}

/// Partition `remaining` rows into one direct-fill ring batch bounded by
/// `max_sub`, returning `(batch_rows, slice_count, capacity)` such that every
/// slice receives at most `capacity / slice_count` worst-case placements
/// (`rows_per_slice * row_cap`).
pub(super) fn direct_fill_batch_plan(
    remaining: usize,
    workers: usize,
    row_cap: usize,
    max_sub: usize,
) -> (usize, usize, usize) {
    debug_assert!(remaining > 0 && workers > 0 && row_cap > 0 && max_sub >= row_cap);
    let max_slices = (max_sub / row_cap).clamp(1, workers).min(remaining);
    let rows_per_slice_cap = (max_sub / max_slices) / row_cap;
    let batch_rows = remaining.min(max_slices * rows_per_slice_cap);
    let slice_count = max_slices.min(batch_rows);
    let rows_per_slice = batch_rows.div_ceil(slice_count);
    let capacity = slice_count * rows_per_slice * row_cap;
    debug_assert!(capacity <= max_sub);
    debug_assert!(batch_rows > 0 && slice_count > 0);
    (batch_rows, slice_count, capacity)
}

struct SliceTask<'w, S: DirectFillSlice> {
    slice: S,
    row_weights: Option<&'w mut Vec<f32>>,
    range: Range<usize>,
    result: Result<(u64, u64, PlaceStats), PassError>,
}

struct DirectSliceContext<'a, 'p> {
    block: &'a NativeBlock,
    target: &'p crate::pass::PassDomain<'p>,
    pass: &'a crate::pass::MajorCyclePass<'p>,
    planes: casa_imaging_operator::PlaneRange,
    fused_linear_metal: bool,
    model_planes: Option<casa_imaging_operator::PlaneRange>,
    weights: Option<(&'a crate::pass::WeightCache, bool)>,
    cube_weights: Option<&'a crate::pass::CubeWeightStore>,
    cube_block_weights: &'a [f32],
    cube_channel_map: &'a [usize],
    cube_mapping: crate::pass::cube_weights::BlockChannelMapping,
    weight_base: usize,
    channels: usize,
}

fn fill_slice_task<S: DirectFillSlice>(
    ctx: &DirectSliceContext<'_, '_>,
    task: &mut SliceTask<'_, S>,
) {
    let mut local_stats = PlaceStats::default();
    let mut local_placed = 0_u64;
    let mut local_written = 0_u64;
    let mut empty_row_weights = Vec::new();
    for position in task.range.clone() {
        let row_index = row_at(ctx.block, true, position);
        let native = ctx.block.row(0, row_index);
        let header = ctx.block.header(row_index);
        let slots = if let Some(store) = ctx.cube_weights {
            let row_slice = if store.is_spilled() {
                &ctx.cube_block_weights[row_index * ctx.channels..(row_index + 1) * ctx.channels]
            } else {
                let buf = task
                    .row_weights
                    .as_deref_mut()
                    .unwrap_or(&mut empty_row_weights);
                store.row_in_memory(
                    (
                        ctx.block.partition(),
                        header.context.field,
                        header.field_row,
                    ),
                    ctx.cube_mapping,
                    ctx.cube_channel_map,
                    ctx.channels,
                    buf,
                )
            };
            Some(WeightSlots::StoredCube(row_slice))
        } else {
            ctx.weights.and_then(|(cache, filled)| {
                cache.row(
                    ctx.weight_base + row_index * ctx.channels,
                    ctx.channels,
                    filled,
                )
            })
        };
        let res = if ctx.fused_linear_metal {
            let model_planes = ctx
                .model_planes
                .expect("fused linear metal computes model planes");
            task.slice.begin_linear_row();
            ctx.target
                .resampler
                .place_each_linear_pair_located_counted(
                    ctx.target.operator,
                    ctx.pass.weighting,
                    &native,
                    model_planes,
                    slots,
                    Some(&mut local_stats),
                    |placement, loc, values, weights, legs| {
                        if !ctx.planes.contains(placement.plane) {
                            return;
                        }
                        local_placed += 1;
                        let pair = pack_linear_pair(legs);
                        if task
                            .slice
                            .push_linear_cube(&placement, loc, &pair, values, weights)
                        {
                            local_written += 1;
                        }
                    },
                )
                .map_err(PassError::from)
                .and_then(|ok| {
                    if ok {
                        Ok(())
                    } else {
                        let observed_hz = native
                            .frequencies_hz
                            .windows(2)
                            .fold(0.0_f64, |widest, pair| {
                                widest.max((pair[1] - pair[0]).abs())
                            });
                        Err(PassError::NativeSpacing {
                            observed_hz,
                            bound_hz: ctx.pass.native_spacing_hz,
                        })
                    }
                })
        } else {
            ctx.target
                .resampler
                .place_each_located_counted(
                    ctx.target.operator,
                    ctx.pass.weighting,
                    &native,
                    slots,
                    Some(&mut local_stats),
                    |placement, loc, values, weights| {
                        if !ctx.planes.contains(placement.plane) {
                            return;
                        }
                        local_placed += 1;
                        if task
                            .slice
                            .push_standard(&placement, Some(loc), values, weights)
                        {
                            local_written += 1;
                        }
                    },
                )
                .map_err(PassError::from)
        };
        if let Err(err) = res {
            task.result = Err(err);
            return;
        }
    }
    task.result = Ok((local_placed, local_written, local_stats));
}

enum BatchOutcome {
    Committed { placed: u64, written: u64 },
    Declined,
}

impl<'w, 'm, 'p, D: DeviceDriver> Wave<'w, 'm, 'p, D>
where
    'p: 'm,
{
    /// Place and dispatch `block` straight into device ring slots or staged
    /// DMA leases using [`DirectRingLease`], falling back transparently if the
    /// backend declines a batch.
    pub(super) fn consume_direct_fill(
        &mut self,
        block: &NativeBlock,
        team: &WorkerTeam,
    ) -> Result<(), PassError> {
        let rows = block.len();
        self.prepare_block(block)?;
        if rows == 0 {
            return Ok(());
        }
        let channels = block.channels();
        let workers = team.workers().max(1);
        let model_planes = self.fused_linear_metal.then(|| {
            self.pass.domains[0]
                .resampler
                .model_planes(self.planes, self.pass.native_spacing_hz)
        });
        let max_sub = self.direct_fill.max_sub;
        let mut start = 0usize;
        while start < rows {
            let (batch_rows, slice_count, capacity) =
                direct_fill_batch_plan(rows - start, workers, self.shape.row, max_sub);
            let end = start + batch_rows;
            let outcome = self.fill_direct_batch(
                block,
                start..end,
                slice_count,
                capacity,
                model_planes,
                team,
            )?;
            match outcome {
                BatchOutcome::Committed { placed, written } => {
                    self.samples += placed;
                    self.direct_fill.samples += written;
                    self.direct_fill.slices += 1;
                }
                BatchOutcome::Declined => {
                    if self.direct_fill.skip_reason.is_none() {
                        tracing::warn!(
                            "Metal backend declined direct fill; falling back to SampleBuffer"
                        );
                        self.direct_fill.skip_reason = Some("backend_declined");
                    }
                    let placed =
                        self.fallback_direct_batch(block, start..end, model_planes, team)?;
                    self.samples += placed;
                    self.direct_fill.sample_buffer_samples += placed;
                }
            }
            start = end;
        }
        self.weight_base += rows * channels;
        Ok(())
    }

    fn fill_direct_batch(
        &mut self,
        block: &NativeBlock,
        rows: Range<usize>,
        slice_count: usize,
        capacity: usize,
        model_planes: Option<casa_imaging_operator::PlaneRange>,
        team: &WorkerTeam,
    ) -> Result<BatchOutcome, PassError> {
        let pass = self.pass;
        let target = &pass.domains[0];
        let cf = target.operator.cf();
        let planes = self.planes;
        let fused_linear_metal = self.fused_linear_metal;
        let weights = self.weights;
        let cube_weights = pass.cube_weights;
        let cube_block_weights = &self.cube_block_weights;
        let cube_channel_map = &self.cube_channel_map;
        let cube_mapping = self.cube_mapping;
        let weight_base = self.weight_base;
        let channels = block.channels();
        let mut scratch = self.direct_fill.scratch.take().expect("direct fill active");
        let domain = &mut self.domains[0];
        let model = domain.model;
        let owner = &mut domain.owners[0];
        let acc = owner
            .acc
            .as_mut()
            .expect("owners accumulate until finished");
        let OwnerBackend::Metal(metal) = &mut owner.backend else {
            unreachable!("direct fill is Metal-only");
        };
        let work = match (fused_linear_metal, model, pass.modes.data, pass.modes.psf) {
            (true, Some(model), true, false) => DirectFillWork::LinearCubeResidual { model, acc },
            (false, Some(model), true, false) => DirectFillWork::Residual { model, acc },
            (false, None, true, true) => DirectFillWork::DataPsf { acc },
            (false, None, true, false) => DirectFillWork::Grid {
                mode: Mode::Data,
                acc,
            },
            (false, None, false, true) => DirectFillWork::Grid {
                mode: Mode::Psf,
                acc,
            },
            _ => {
                self.direct_fill.scratch = Some(scratch);
                return Ok(BatchOutcome::Declined);
            }
        };
        let filler = match metal.begin_direct_fill(cf, work, capacity) {
            Ok(Some(filler)) => filler,
            Ok(None) => {
                self.direct_fill.scratch = Some(scratch);
                return Ok(BatchOutcome::Declined);
            }
            Err(err) => {
                self.direct_fill.scratch = Some(scratch);
                return Err(err.into());
            }
        };
        let mut filler = filler;
        let placing_started = Instant::now();
        let row_len = rows.len();
        let slice_range = |i: usize| {
            let lo = rows.start + i * row_len / slice_count;
            let hi = rows.start + (i + 1) * row_len / slice_count;
            lo..hi
        };
        let slices = filler.slices_mut(slice_count, &mut scratch);
        let row_weights_pool = &mut self.direct_fill.row_weights;
        let mut tasks: Vec<SliceTask<'_, _>> = if row_weights_pool.len() >= slice_count {
            slices
                .into_iter()
                .zip(row_weights_pool[..slice_count].iter_mut())
                .enumerate()
                .map(|(i, (slice, row_weights))| SliceTask {
                    slice,
                    row_weights: Some(row_weights),
                    range: slice_range(i),
                    result: Ok((0, 0, PlaceStats::default())),
                })
                .collect()
        } else {
            slices
                .into_iter()
                .enumerate()
                .map(|(i, slice)| SliceTask {
                    slice,
                    row_weights: None,
                    range: slice_range(i),
                    result: Ok((0, 0, PlaceStats::default())),
                })
                .collect()
        };
        let ctx = DirectSliceContext {
            block,
            target,
            pass,
            planes,
            fused_linear_metal,
            model_planes,
            weights,
            cube_weights,
            cube_block_weights,
            cube_channel_map,
            cube_mapping,
            weight_base,
            channels,
        };
        // Run slice 0 inline on the calling thread and spawn 1..slice_count on
        // the team scope without `pool.install`, saving one worker wakeup and
        // per-batch `Vec`/mutex churn across thousands of 65K-sample slots.
        if slice_count > 1 && team.waits_off_team() {
            if let Some((first, rest)) = tasks.split_first_mut() {
                team.in_place_scope(|scope| {
                    for task in rest.iter_mut() {
                        scope.spawn(|_| fill_slice_task(&ctx, task));
                    }
                    fill_slice_task(&ctx, first);
                });
            }
        } else {
            for task in &mut tasks {
                fill_slice_task(&ctx, task);
            }
        }
        let mut placed_total = 0_u64;
        let mut written_total = 0_u64;
        let mut merged_stats = PlaceStats::default();
        let mut first_err: Option<PassError> = None;
        for task in tasks {
            match task.result {
                Ok((placed, written, stats)) => {
                    placed_total += placed;
                    written_total += written;
                    merged_stats.merge(stats);
                }
                Err(err) => {
                    if first_err.is_none() {
                        first_err = Some(err);
                    }
                }
            }
        }
        self.stages.placing += placing_started.elapsed();
        if let Some(err) = first_err {
            drop(filler);
            self.direct_fill.scratch = Some(scratch);
            return Err(err);
        }
        let committing = Instant::now();
        let commit_res = filler.commit(&mut scratch);
        self.stages.accumulating += committing.elapsed();
        self.direct_fill.scratch = Some(scratch);
        commit_res?;
        self.direct_fill.place_stats.merge(merged_stats);
        Ok(BatchOutcome::Committed {
            placed: placed_total,
            written: written_total,
        })
    }

    fn fallback_direct_batch(
        &mut self,
        block: &NativeBlock,
        rows: Range<usize>,
        model_planes: Option<casa_imaging_operator::PlaneRange>,
        team: &WorkerTeam,
    ) -> Result<u64, PassError> {
        let pass = self.pass;
        let target = &pass.domains[0];
        let channels = block.channels();
        let cap = rows.len() * self.shape.row;
        let mut buffer = SampleBuffer::with_capacity(self.shape.npol, cap);
        let mut pairs = if self.fused_linear_metal {
            Vec::with_capacity(cap)
        } else {
            Vec::new()
        };
        let mut row_weights = if pass.cube_weights.is_some_and(|s| !s.is_spilled()) {
            vec![0.0_f32; channels]
        } else {
            Vec::new()
        };
        let mut placed = 0_u64;
        let mut local_stats = PlaceStats::default();
        let placing = Instant::now();
        for position in rows {
            let row_index = row_at(block, true, position);
            let native = block.row(0, row_index);
            let header = block.header(row_index);
            let slots = if let Some(store) = pass.cube_weights {
                let row_slice = if store.is_spilled() {
                    &self.cube_block_weights[row_index * channels..(row_index + 1) * channels]
                } else {
                    store.row_in_memory(
                        (block.partition(), header.context.field, header.field_row),
                        self.cube_mapping,
                        &self.cube_channel_map,
                        channels,
                        &mut row_weights,
                    )
                };
                Some(WeightSlots::StoredCube(row_slice))
            } else {
                self.weights.and_then(|(cache, filled)| {
                    cache.row(self.weight_base + row_index * channels, channels, filled)
                })
            };
            if self.fused_linear_metal {
                let model_planes = model_planes.expect("fused linear metal computes model planes");
                let ok = target.resampler.place_each_linear_pair_counted(
                    target.operator,
                    pass.weighting,
                    &native,
                    model_planes,
                    slots,
                    Some(&mut local_stats),
                    |placement, values, weights, legs| {
                        if !self.planes.contains(placement.plane) {
                            return;
                        }
                        placed += 1;
                        buffer.push(placement, values, weights);
                        pairs.push(pack_linear_pair(legs));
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
            } else {
                target.resampler.place_each_counted(
                    target.operator,
                    pass.weighting,
                    &native,
                    slots,
                    Some(&mut local_stats),
                    |placement, values, weights| {
                        if !self.planes.contains(placement.plane) {
                            return;
                        }
                        placed += 1;
                        buffer.push(placement, values, weights);
                    },
                )?;
            }
        }
        self.stages.placing += placing.elapsed();
        self.direct_fill.place_stats.merge(local_stats);
        let sample_block = buffer.block();
        if sample_block.is_empty() {
            return Ok(placed);
        }
        let accumulating = Instant::now();
        let cf = target.operator.cf();
        let domain = &mut self.domains[0];
        let model = domain.model;
        let owner = &mut domain.owners[0];
        let acc = owner
            .acc
            .as_mut()
            .expect("owners accumulate until finished");
        let OwnerBackend::Metal(metal) = &mut owner.backend else {
            unreachable!("direct fill fallback is Metal-only");
        };
        let parallel_body = |count: usize, body: &(dyn Fn(usize) + Sync)| {
            let _ = team.run_indexed_bounded(count, team.workers(), |idx| {
                body(idx);
                Ok::<_, ()>(())
            });
        };
        let parallel: Option<ParallelFor<'_>> =
            (team.workers() > 1 && team.waits_off_team()).then_some(&parallel_body);
        let parts = [sample_block];
        match (
            self.fused_linear_metal,
            model,
            pass.modes.data,
            pass.modes.psf,
        ) {
            (true, Some(model), true, false) => {
                metal.linear_cube_residual(
                    &parts,
                    &[pairs.as_slice()],
                    cf,
                    model,
                    acc,
                    parallel,
                )?;
            }
            (false, Some(model), true, false) => {
                metal.apply_parts_parallel(
                    &parts,
                    cf,
                    Work::ResidualGrid {
                        model,
                        acc,
                        residual_out: None,
                    },
                    parallel,
                )?;
            }
            (false, None, true, true) => {
                metal.apply_data_and_psf_parts(&parts, cf, acc, parallel)?;
            }
            (false, None, true, false) => {
                metal.apply_parts_parallel(
                    &parts,
                    cf,
                    Work::Grid {
                        mode: Mode::Data,
                        acc,
                    },
                    parallel,
                )?;
            }
            (false, None, false, true) => {
                metal.apply_parts_parallel(
                    &parts,
                    cf,
                    Work::Grid {
                        mode: Mode::Psf,
                        acc,
                    },
                    parallel,
                )?;
            }
            _ => unreachable!("fallback only runs for eligible direct-fill modes"),
        }
        self.stages.accumulating += accumulating.elapsed();
        Ok(placed)
    }
}

#[cfg(test)]
mod tests {
    use casa_core::Correlation;
    use casa_imaging_model::PolarizationCoordinate;
    use casa_imaging_operator::{
        AccumulatorLayout, Basis, ConvolutionFunctionSet, DeviceAccounting, DeviceCapabilities,
        GridGeometry, GridPadding, GridPrecision, ImageExtent, MeasurementOperator, ModeSet,
        PaddingFactor, PolarizationRouting, RowSpectrum, SpectralAxis, SpectralKernel,
        SpectralResampler, Spheroidal,
    };

    use super::direct_fill_batch_plan;
    use crate::pass::wave::chunk::{ChunkShape, chunks};
    use crate::pass::wave::{chunk_bytes, direct_fill_skip_reason};
    use crate::pass::{BackendChoice, BlockShape, CHUNK_PLACEMENTS, Partition, PassDomain};

    const M4_MAX_SUB: usize = DeviceCapabilities::APPLE_M4_REFERENCE.max_sub_samples;

    struct M4TestAccounting;

    impl DeviceAccounting for M4TestAccounting {
        fn capabilities(&self) -> Option<DeviceCapabilities> {
            Some(DeviceCapabilities::APPLE_M4_REFERENCE)
        }
        fn kernel_bytes(&self, _: &dyn ConvolutionFunctionSet) -> u64 {
            0
        }
        fn ring_bytes(&self, _: usize) -> u64 {
            0
        }
        fn batch_bytes(&self, _: usize, _: usize) -> u64 {
            0
        }
        fn accumulator_extra_bytes(&self, _: &AccumulatorLayout) -> u64 {
            0
        }
        fn svd_extra_bytes(&self, _: &dyn ConvolutionFunctionSet, _: &AccumulatorLayout) -> u64 {
            0
        }
        fn svd_model_extra_bytes(
            &self,
            _: &dyn ConvolutionFunctionSet,
            _: &AccumulatorLayout,
            _: &AccumulatorLayout,
        ) -> u64 {
            0
        }
        fn noise_bytes(&self, _: usize, _: usize) -> u64 {
            0
        }
        fn direct_fill_scratch_bytes(
            &self,
            grid_shape: [usize; 2],
            planes: usize,
            gpols: usize,
            terms: usize,
            workers: usize,
        ) -> u64 {
            let [nx, ny] = grid_shape;
            let words = (nx.div_ceil(128) * (ny + 1).div_ceil(128)).div_ceil(64);
            let blocks = planes.max(1) * gpols * terms;
            let per_state = planes.max(1) * (24 + words * 8 + 4) + blocks * 16;
            ((workers.max(1) + 1) * per_state + 2048) as u64
        }
    }

    fn iquv_op(image: usize, planes: u32) -> (MeasurementOperator, SpectralResampler) {
        let axis = SpectralAxis::new(1.0e9 + 3.0e5, 4.0e5, planes).expect("axis");
        let resampler = SpectralResampler::channel_local(axis, SpectralKernel::Linear);
        let geom = GridGeometry::new(
            ImageExtent {
                shape: [image, image],
                increment_rad: [-2.0e-5, 2.0e-5],
                reference_pixel: [image / 2, image / 2],
            },
            GridPadding::CasaComposite(PaddingFactor::TCLEAN),
        )
        .expect("geometry");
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
        .expect("routing");
        let cf = Spheroidal::new(&geom, &routing);
        let op = MeasurementOperator::new(
            geom,
            resampler.basis(),
            routing,
            Box::new(cf),
            GridPrecision::F32,
        );
        (op, resampler)
    }

    #[test]
    fn direct_fill_batch_plan_never_exceeds_max_sub_or_slice_capacity() {
        for workers in [1, 2, 4, 8, 10, 16] {
            for row_cap in [1, 3, 16, 64, 128, 1024, 4096, 16_384, 32_768, 65_536] {
                for remaining in [1, 2, 5, workers, workers + 1, 1000, 1001] {
                    let (batch_rows, slice_count, capacity) =
                        direct_fill_batch_plan(remaining, workers, row_cap, M4_MAX_SUB);
                    assert!(batch_rows >= 1 && batch_rows <= remaining);
                    assert!(slice_count >= 1 && slice_count <= workers.min(batch_rows));
                    assert!(capacity <= M4_MAX_SUB);
                    assert_eq!(capacity % slice_count, 0);
                    let slice_cap = capacity / slice_count;
                    for i in 0..slice_count {
                        let lo = i * batch_rows / slice_count;
                        let hi = (i + 1) * batch_rows / slice_count;
                        assert!(
                            (hi - lo) * row_cap <= slice_cap,
                            "workers={workers} row_cap={row_cap} remaining={remaining}: slice {i} rows {} * {row_cap} > {slice_cap}",
                            hi - lo
                        );
                    }
                }
            }
        }
    }

    fn stokes_i_op(image: usize, terms: usize) -> (MeasurementOperator, SpectralResampler) {
        let basis = if terms == 2 {
            Basis::Taylor {
                terms: 2,
                reference_hz: 1.0e9,
            }
        } else {
            Basis::Constant
        };
        let resampler = SpectralResampler::direct(basis).expect("direct");
        let geom = GridGeometry::new(
            ImageExtent {
                shape: [image, image],
                increment_rad: [-2.0e-5, 2.0e-5],
                reference_pixel: [image / 2, image / 2],
            },
            GridPadding::CasaComposite(PaddingFactor::TCLEAN),
        )
        .expect("geometry");
        let routing = PolarizationRouting::compile(
            &[Correlation::XX, Correlation::YY],
            &[PolarizationCoordinate::StokesI],
        )
        .expect("routing");
        let cf = Spheroidal::new(&geom, &routing);
        let op = MeasurementOperator::new(geom, basis, routing, Box::new(cf), GridPrecision::F32);
        (op, resampler)
    }

    #[test]
    fn direct_fill_skip_reason_and_chunk_bytes_3c75_60_delta() {
        let (op, resampler) = iquv_op(800, 8);
        let single = [PassDomain {
            operator: &op,
            resampler: &resampler,
            partition: Partition::Planes { owners: 1 },
        }];
        let multi = [PassDomain {
            operator: &op,
            resampler: &resampler,
            partition: Partition::Planes { owners: 2 },
        }];
        let block = BlockShape {
            rows: 4096,
            spectrum: RowSpectrum::evenly_spaced(64),
            correlations: 4,
            domains: 1,
        };
        let d = ModeSet::DATA;
        let no_modes = ModeSet {
            data: false,
            psf: false,
            weight: false,
        };
        let huge_block = BlockShape {
            spectrum: RowSpectrum::evenly_spaced(M4_MAX_SUB + 1),
            ..block
        };
        let empty_block = BlockShape {
            spectrum: RowSpectrum::evenly_spaced(0),
            ..block
        };
        let m4: &dyn DeviceAccounting = &M4TestAccounting;
        let check =
            |domains, backend, modes, with_model, native_res, writes_pred, fused, blk, expected| {
                assert_eq!(
                    direct_fill_skip_reason(
                        domains,
                        backend,
                        modes,
                        8,
                        with_model,
                        native_res,
                        writes_pred,
                        fused,
                        blk,
                        Some(m4),
                    ),
                    expected
                );
            };
        check(
            &single,
            BackendChoice::Metal,
            d,
            true,
            false,
            false,
            true,
            block,
            None,
        );
        check(
            &single,
            BackendChoice::Cpu,
            d,
            true,
            false,
            false,
            true,
            block,
            Some("cpu_backend"),
        );
        check(
            &multi,
            BackendChoice::Metal,
            d,
            true,
            false,
            false,
            true,
            block,
            Some("multi_owner"),
        );
        check(
            &single,
            BackendChoice::Metal,
            ModeSet::ALL,
            false,
            false,
            false,
            false,
            block,
            Some("weight_mode"),
        );
        check(
            &single,
            BackendChoice::Metal,
            d,
            true,
            false,
            true,
            false,
            block,
            Some("writes_predictions"),
        );
        check(
            &single,
            BackendChoice::Metal,
            d,
            true,
            true,
            false,
            false,
            block,
            Some("native_residuals"),
        );
        check(
            &single,
            BackendChoice::Metal,
            ModeSet::DATA_PSF,
            true,
            false,
            false,
            true,
            block,
            Some("model_with_psf"),
        );
        check(
            &single,
            BackendChoice::Metal,
            no_modes,
            false,
            false,
            false,
            false,
            block,
            Some("no_modes"),
        );
        check(
            &single,
            BackendChoice::Metal,
            d,
            true,
            false,
            false,
            true,
            huge_block,
            Some("row_gt_max_sub"),
        );
        check(
            &single,
            BackendChoice::Metal,
            d,
            true,
            false,
            false,
            true,
            empty_block,
            Some("empty_row"),
        );

        let full_block = BlockShape {
            rows: 8192,
            ..block
        };
        let dir_bytes = chunk_bytes(
            &single,
            BackendChoice::Metal,
            full_block,
            4,
            ModeSet::DATA,
            8,
            true,
            false,
            1.0e5,
            CHUNK_PLACEMENTS,
            Some(m4),
        );
        // Compare against exact single-owner SampleBuffer + LinearCubePair chunk pool.
        let count = chunks(4);
        let fallback_shape = ChunkShape::new(
            &single,
            full_block,
            false,
            false,
            false,
            true,
            false,
            count,
            CHUNK_PLACEMENTS,
        );
        let fallback_pool_bytes = count as u64 * fallback_shape.bytes();
        let saved_bytes = fallback_pool_bytes.saturating_sub(dir_bytes);
        assert!(
            dir_bytes < 64 * 1024,
            "direct-fill chunk_bytes ({dir_bytes}) should be tiny"
        );
        assert!(
            fallback_pool_bytes > 65 * 1024 * 1024 && saved_bytes > 65 * 1024 * 1024,
            "expected >65 MiB saved on 3c75 #60 shape, got fallback={fallback_pool_bytes} dir={dir_bytes} saved={saved_bytes}"
        );
    }

    #[test]
    fn direct_fill_skips_small_accumulators_and_keeps_large_and_linear_cube() {
        // mg0414 #39-51: 341-ch Stokes I half-plane [161, 321], 2 terms (< 16 MiB).
        let (mg_op, mg_resampler) = stokes_i_op(256, 2);
        let mg_domain = [PassDomain {
            operator: &mg_op,
            resampler: &mg_resampler,
            partition: Partition::regions(&mg_op, 1),
        }];
        let mg_block = BlockShape {
            rows: 4096,
            spectrum: RowSpectrum::evenly_spaced(341),
            correlations: 2,
            domains: 1,
        };
        let m4: &dyn DeviceAccounting = &M4TestAccounting;
        for modes in [ModeSet::DATA_PSF, ModeSet::DATA] {
            assert_eq!(
                direct_fill_skip_reason(
                    &mg_domain,
                    BackendChoice::Metal,
                    modes,
                    1,
                    modes == ModeSet::DATA,
                    false,
                    false,
                    false,
                    mg_block,
                    Some(m4),
                ),
                Some("small_accumulator"),
                "mg0414-like 341-ch direct_uniform {modes:?} must fall back to SampleBuffer"
            );
        }

        // 3c75 #48/#52: 64-ch Stokes I half-plane ~[289, 577], 2 terms (< 16 MiB).
        let (i_op, i_resampler) = stokes_i_op(480, 2);
        let i_domain = [PassDomain {
            operator: &i_op,
            resampler: &i_resampler,
            partition: Partition::regions(&i_op, 1),
        }];
        let c64_block = BlockShape {
            rows: 4096,
            spectrum: RowSpectrum::evenly_spaced(64),
            correlations: 2,
            domains: 1,
        };
        for modes in [ModeSet::DATA_PSF, ModeSet::DATA] {
            assert_eq!(
                direct_fill_skip_reason(
                    &i_domain,
                    BackendChoice::Metal,
                    modes,
                    1,
                    modes == ModeSet::DATA,
                    false,
                    false,
                    false,
                    c64_block,
                    Some(m4),
                ),
                Some("small_accumulator"),
                "3c75 #48/#52-like Stokes I {modes:?} must fall back to SampleBuffer"
            );
        }

        // 3c286: 300x300 Stokes IQUV, 1 term (< 16 MiB).
        let (small_iquv_op, small_iquv_resampler) = iquv_op(250, 1);
        let small_iquv_domain = [PassDomain {
            operator: &small_iquv_op,
            resampler: &small_iquv_resampler,
            partition: Partition::regions(&small_iquv_op, 1),
        }];
        assert_eq!(
            direct_fill_skip_reason(
                &small_iquv_domain,
                BackendChoice::Metal,
                ModeSet::DATA,
                1,
                true,
                false,
                false,
                false,
                BlockShape {
                    correlations: 4,
                    ..c64_block
                },
                Some(m4),
            ),
            Some("small_accumulator")
        );

        // 3c75 #39/#54-like: 576x576 Stokes IQUV, 2 Taylor terms (>= 16 MiB).
        let basis_t2 = Basis::Taylor {
            terms: 2,
            reference_hz: 1.0e9,
        };
        let resampler_t2 = SpectralResampler::direct(basis_t2).expect("direct");
        let geom_576 = GridGeometry::new(
            ImageExtent {
                shape: [480, 480],
                increment_rad: [-2.0e-5, 2.0e-5],
                reference_pixel: [240, 240],
            },
            GridPadding::CasaComposite(PaddingFactor::TCLEAN),
        )
        .expect("geometry");
        let routing_iquv = PolarizationRouting::compile(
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
        .expect("routing");
        let cf_576 = Spheroidal::new(&geom_576, &routing_iquv);
        let op_576 = MeasurementOperator::new(
            geom_576,
            basis_t2,
            routing_iquv,
            Box::new(cf_576),
            GridPrecision::F32,
        );
        let domain_576 = [PassDomain {
            operator: &op_576,
            resampler: &resampler_t2,
            partition: Partition::regions(&op_576, 1),
        }];
        assert_eq!(
            direct_fill_skip_reason(
                &domain_576,
                BackendChoice::Metal,
                ModeSet::DATA,
                1,
                true,
                false,
                false,
                false,
                BlockShape {
                    correlations: 4,
                    ..c64_block
                },
                Some(m4),
            ),
            None,
            "large Stokes IQUV Taylor accumulator stays on DirectRingFiller"
        );
    }
}
