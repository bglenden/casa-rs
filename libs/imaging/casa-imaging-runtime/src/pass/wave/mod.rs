// SPDX-License-Identifier: LGPL-3.0-or-later
//! One wave of a major-cycle pass: prediction and placement on row chunks,
//! accumulation by owner for each image domain, and the per-plane
//! transforms.

mod chunk;
mod device_cache;
mod direct_fill;
mod direct_savemodel;
mod pipeline;
mod placer;
mod weight_sums;

use chunk::{Chunk, ChunkShape};
pub(super) use chunk::{
    chunk_bytes, chunks, direct_fill_skip_reason, prediction_bytes,
    uses_direct_metal_predict_and_residual, uses_fused_linear_metal_residual,
};
pub use device_cache::DevicePassCache;
pub(super) use pipeline::pipeline_bytes;
use placer::Placer;
use weight_sums::WeightSums;
pub(super) use weight_sums::{GroupCount, WEIGHT_GROUPS};

/// Bytes the weight-image table of one owner holds ([`WeightSums`]) over
/// placements of `npol` correlations.
pub(super) fn weight_sums_bytes(npol: usize) -> u64 {
    WeightSums::bytes(npol, WEIGHT_GROUPS)
}

use std::sync::PoisonError;
use std::time::Duration;

use casa_imaging_operator::{
    ConvolutionFunctionSet, CpuBackend, DeviceCapabilities, DeviceDriver, DeviceFailure,
    DeviceGridBackend, DeviceNativeCells, GridAccumulator, GridBackend, GridPrecision, Mode,
    NativeModel, NormalImages, OperatorError, ParallelFor, PlaneRange, PreparedModelGrids,
    SampleBlock, Work,
};
use num_complex::Complex32;

use super::cube_weights::BlockChannelMapping;
use super::partition::{MetalSvdAdmission, Router};
use super::prediction::{BlockPrediction, PredictionDomain};
use super::{
    BackendChoice, BlockShape, MajorCyclePass, NativeBlock, Partition, PassDomain, PassError,
    VisibilitySink, WeightCache, WorkerTeam, chunk_ranges, slices,
};

/// Row chunks per worker in the placement stage; enough to balance rows
/// whose channel counts differ after flagging and the support test.
const CHUNKS_PER_WORKER: usize = 4;

/// One owner's accumulator and backend.
struct Owner<D: DeviceDriver> {
    acc: Option<GridAccumulator>,
    backend: OwnerBackend<D>,
    images: Option<NormalImages>,
    /// Time the owner spent accumulating in the wave, which a region pass
    /// reports beside its strips (#736).
    busy: std::time::Duration,
    /// The weight image's contributions, summed before they are gridded
    /// ([`WeightSums`], #787), when this owner grids the weight image: the
    /// weight owner of a region pass, every owner of a plane pass.
    weights: Option<WeightSums>,
}

impl<D: DeviceDriver> Owner<D> {
    /// Wait for the owner's grid work still on the device, reporting
    /// whether it failed.
    fn complete(&mut self) -> Result<(), PassError> {
        match &mut self.backend {
            OwnerBackend::Cpu(_) => Ok(()),
            OwnerBackend::Metal(backend) => Ok(backend.complete()?),
        }
    }

    /// Handle to the chronologically latest device command committed by this
    /// owner, if any command is tracked.
    fn last_command_token(&self) -> Option<D::CommandToken> {
        match &self.backend {
            OwnerBackend::Cpu(_) => None,
            OwnerBackend::Metal(backend) => backend.last_command_token(),
        }
    }

    /// Wait for `token` (and earlier commands on the shared queue) without
    /// waiting for later commands.
    fn wait_command_token(&mut self, token: D::CommandToken) -> Result<(), PassError> {
        match &mut self.backend {
            OwnerBackend::Cpu(_) => unreachable!("wait_command_token is device-only"),
            OwnerBackend::Metal(backend) => Ok(backend.wait_command_token(token)?),
        }
    }

    /// Blit-zero the first `len` complex cells of `cells` on the device queue.
    fn zero_native_cells(
        &mut self,
        cells: &DeviceNativeCells,
        len: usize,
    ) -> Result<(), PassError> {
        match &mut self.backend {
            OwnerBackend::Cpu(_) => unreachable!("zero_native_cells is device-only"),
            OwnerBackend::Metal(backend) => Ok(backend.zero_native_cells(cells, len)?),
        }
    }

    /// Host-readable view of the first `len` complex cells of `cells` (zero-copy
    /// on unified memory; explicit D2H staging on non-mappable discrete GPUs).
    fn read_native_cells<'s>(
        &self,
        cells: &'s DeviceNativeCells,
        len: usize,
        staging: &'s mut Vec<Complex32>,
    ) -> Result<&'s [Complex32], PassError> {
        match &self.backend {
            OwnerBackend::Cpu(_) => unreachable!("read_native_cells is device-only"),
            OwnerBackend::Metal(backend) => Ok(backend.read_native_cells(cells, len, staging)?),
        }
    }

    /// Host-mutable view of the first `len` complex cells of `cells` (zero-copy
    /// on unified memory; explicit D2H staging on non-mappable discrete GPUs).
    fn read_native_cells_mut<'s>(
        &self,
        cells: &'s mut DeviceNativeCells,
        len: usize,
        staging: &'s mut Vec<Complex32>,
    ) -> Result<&'s mut [Complex32], PassError> {
        match &self.backend {
            OwnerBackend::Cpu(_) => unreachable!("read_native_cells_mut is device-only"),
            OwnerBackend::Metal(backend) => Ok(backend.read_native_cells_mut(cells, len, staging)?),
        }
    }

    /// Grid owner `index`'s placements in `chunks`, of `target`'s domain,
    /// in every mode `pass` holds, less what `subtract` names; and sum the
    /// weight image's contributions over every placement when this owner
    /// holds it (`weight_owner`; otherwise each owner sums its own
    /// placements'). The sums are gridded when the table fills and at
    /// [`Self::flush_weights`].
    fn accumulate(
        &mut self,
        pass: &MajorCyclePass<'_>,
        target: &PassDomain<'_>,
        (index, weight_owner): (usize, Option<usize>),
        subtract: Subtract<'_>,
        chunks: &[Chunk],
        parallel: Option<ParallelFor<'_>>,
    ) -> Result<(), PassError> {
        let started = std::time::Instant::now();
        let Self {
            acc,
            backend,
            weights,
            busy,
            ..
        } = self;
        let acc = acc.as_mut().expect("owners accumulate until finished");
        let cf = target.operator.cf();
        let own_weights = if weight_owner.is_none() {
            weights.as_mut()
        } else {
            None
        };
        match &mut *backend {
            OwnerBackend::Cpu(cpu) => {
                for chunk in chunks {
                    let block = chunk.owned[index].block();
                    if !block.is_empty() {
                        if pass.modes.data
                            && pass.modes.psf
                            && subtract.model.is_none()
                            && subtract.native.is_none()
                        {
                            cpu.apply_data_and_psf(&block, cf, acc)?;
                        } else {
                            let mut apply = |work: Work<'_>| cpu.apply(&block, cf, work);
                            accumulate(pass, &mut apply, subtract, acc)?;
                        }
                    }
                }
            }
            OwnerBackend::Metal(metal) => {
                let parts = chunks
                    .iter()
                    .map(|chunk| chunk.owned[index].block())
                    .collect::<Vec<_>>();
                if parts.iter().any(|part| !part.is_empty()) {
                    if let (Some(direct_cells), Some(model)) =
                        (subtract.direct_predictions, subtract.model)
                    {
                        let cell_indices = chunks
                            .iter()
                            .map(|chunk| chunk.cell_indices.as_slice())
                            .collect::<Vec<_>>();
                        metal.predict_and_grid_residual(
                            &parts,
                            &cell_indices,
                            cf,
                            model,
                            acc,
                            direct_cells,
                            parallel,
                        )?;
                        if pass.modes.psf {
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
                    } else if subtract.fused_linear_metal
                        && let Some(model) = subtract.model
                    {
                        let linear_pairs = chunks
                            .iter()
                            .map(|chunk| chunk.linear_pairs[index].as_slice())
                            .collect::<Vec<_>>();
                        metal.linear_cube_residual(
                            &parts,
                            &linear_pairs,
                            cf,
                            model,
                            acc,
                            parallel,
                        )?;
                        if pass.modes.psf {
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
                    } else if pass.modes.data
                        && pass.modes.psf
                        && subtract.model.is_none()
                        && subtract.native.is_none()
                    {
                        metal.apply_data_and_psf_parts(&parts, cf, acc, parallel)?;
                    } else {
                        let mut apply =
                            |work: Work<'_>| metal.apply_parts_parallel(&parts, cf, work, parallel);
                        accumulate(pass, &mut apply, subtract, acc)?;
                    }
                }
            }
        }
        if let Some(sums) = own_weights {
            for chunk in chunks {
                let geometry = target.operator.geometry();
                let mut grid = weight_grid(backend, cf, acc);
                sums.add(&chunk.owned[index].block(), (cf, geometry), &mut grid)?;
            }
        }
        if weight_owner == Some(index)
            && let Some(sums) = weights
        {
            for chunk in chunks {
                let geometry = target.operator.geometry();
                let mut grid = weight_grid(backend, cf, acc);
                sums.add(&chunk.weight_owned.block(), (cf, geometry), &mut grid)?;
            }
        }
        *busy += started.elapsed();
        Ok(())
    }

    /// Grid the weight image's summed contributions still in the owner's
    /// table, of `target`'s domain ([`WeightSums::flush`]), and drop the
    /// table: the wave's last placement is accumulated.
    ///
    /// The flush's time is the owner's ([`Self::busy`]). Its placements,
    /// group grids and grids are returned for the wave's log. A panic while
    /// gridding fails the pass with [`PassError::OwnerPanicked`], as an
    /// owner's panic does in a pipelined pass.
    fn flush_weights(&mut self, target: &PassDomain<'_>) -> Result<[u64; 3], PassError> {
        let Some(mut sums) = self.weights.take() else {
            return Ok([0; 3]);
        };
        let started = std::time::Instant::now();
        let acc = self.acc.as_mut().expect("owners flush before they finish");
        let backend = &mut self.backend;
        let flushed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let mut grid = weight_grid(backend, target.operator.cf(), acc);
            sums.flush(&mut grid)
        }))
        .unwrap_or(Err(PassError::OwnerPanicked));
        self.busy += started.elapsed();
        flushed?;
        Ok(sums.totals())
    }
}

/// Grid a block of summed weight-image contributions on `backend` into
/// `acc` ([`WeightSums`]).
fn weight_grid<'a, D: DeviceDriver>(
    backend: &'a mut OwnerBackend<D>,
    cf: &'a dyn ConvolutionFunctionSet,
    acc: &'a mut GridAccumulator,
) -> impl FnMut(&SampleBlock<'_>) -> Result<(), PassError> + 'a {
    move |groups: &SampleBlock<'_>| {
        let work = Work::Grid {
            mode: Mode::Weight,
            acc: &mut *acc,
        };
        match backend {
            OwnerBackend::Cpu(cpu) => Ok(cpu.apply(groups, cf, work)?),
            OwnerBackend::Metal(metal) => Ok(metal.apply(groups, cf, work)?),
        }
    }
}

/// The backend an owner dispatches to. The CPU grids each placement chunk
/// as it comes; a device owner dispatches its share of every chunk of a slice
/// at once, read from the chunks' buffers, so each device dispatch is a
/// slice's worth of samples rather than one chunk's, and leaves it running
/// while the workers place the next slice.
#[allow(
    clippy::large_enum_variant,
    reason = "each pass uses one backend throughout; keeping CpuBackend inline avoids extra heap allocations"
)]
enum OwnerBackend<D: DeviceDriver> {
    Cpu(CpuBackend),
    Metal(Box<D::Backend>),
}

/// One image domain's share of a wave.
struct Domain<'m, D: DeviceDriver> {
    router: Router,
    owners: Vec<Owner<D>>,
    model: Option<&'m PreparedModelGrids>,
    /// The wave's gridding work by anchor row when the domain is split into
    /// regions ([`Router::owner_and_work`]), for later passes' boundaries
    /// ([`Partition::regions_balanced`]).
    row_work: Option<Vec<u64>>,
}

impl<D: DeviceDriver> Domain<'_, D> {
    /// Add the gridding work by anchor row `chunks` placed.
    fn add_row_work(&mut self, chunks: &[Chunk]) {
        if let Some(total) = &mut self.row_work {
            for chunk in chunks {
                for (total, work) in total.iter_mut().zip(&chunk.row_work) {
                    *total += work;
                }
            }
        }
    }
}

pub(super) struct Wave<'w, 'm, 'p, D: DeviceDriver> {
    pass: &'w MajorCyclePass<'p>,
    planes: PlaneRange,
    domains: Vec<Domain<'m, D>>,
    native_residuals: bool,
    /// Double-buffered single-pass device `predict_and_grid_residual` output
    /// cells when bypassing `BlockPrediction` for direct/nearest single-domain
    /// `savemodel`.
    direct_predictions: Option<[DeviceNativeCells; 2]>,
    /// Reusable host readback staging buffer for `direct_predictions` on
    /// non-mappable discrete GPUs (remains empty on unified memory).
    direct_readback_staging: Vec<Complex32>,
    /// True when bypassing `BlockPrediction`, `NativeSource`, and
    /// `DeviceNativeCells` via fused 2-plane device `linear_cube_residual`.
    fused_linear_metal: bool,
    /// Direct-to-ring-slot placement state and per-wave counters when active.
    direct_fill: direct_fill::DirectFillState<D>,
    check_spacing: bool,
    /// What each chunk was allocated for.
    shape: ChunkShape,
    chunks: Vec<Chunk>,
    /// Each domain's operator, resampler and model, when the pass has a
    /// model.
    predicted: Vec<PredictionDomain<'m>>,
    /// The model at the block's native cells, which the wave forms on the
    /// same slices of chunks as it places.
    prediction: BlockPrediction<D>,
    /// Predicted samples per chunk for updating [`DevicePassCache`] admission.
    predicted_samples: usize,
    samples: u64,
    /// The pass's kept weights and whether an earlier pass filled them.
    weights: Option<(&'w WeightCache, bool)>,
    /// Preloaded per-block weights when `pass.cube_weights` is spilled (#1085).
    cube_block_weights: Vec<f32>,
    /// Channel mapping buffer when reading from `pass.cube_weights`.
    cube_channel_map: Vec<usize>,
    /// Channel mapping for the active block.
    cube_mapping: BlockChannelMapping,
    /// The slot of the next block's first sample.
    weight_base: usize,
    /// Wall time in the wave's stages: predicting the native model,
    /// placing samples on the chunks, and accumulating them by owner;
    /// reported beside a region pass's strips (#736).
    stages: WaveStages,
}

/// A wave after gridding, prediction and weight-image flushing have completed
/// and dropped their scratch buffers and model grids, leaving only each
/// domain's accumulators to merge, transform and log (#728).
pub(super) struct GriddedWave<'w, 'p, D: DeviceDriver> {
    pass: &'w MajorCyclePass<'p>,
    planes: PlaneRange,
    domains: Vec<Vec<Owner<D>>>,
    predicted_samples: usize,
    stages: WaveStages,
}

/// Wall-time breakdown of placing slices across a pipelined team (#811):
/// `thread_wait` (dispatch to first chunk start), `work_span` (first chunk
/// start to last chunk finish), and `join_stall` (last chunk finish to
/// placement return).
#[derive(Clone, Copy, Default)]
pub(super) struct PlacingStages {
    pub(super) thread_wait: Duration,
    pub(super) work_span: Duration,
    pub(super) join_stall: Duration,
}

impl PlacingStages {
    pub(super) fn add(&mut self, other: Self) {
        self.thread_wait += other.thread_wait;
        self.work_span += other.work_span;
        self.join_stall += other.join_stall;
    }
}

/// Wall time of a wave's stages ([`Wave::stages`]), as the placing thread
/// sees them. With one set of chunks, `placing` is the placement and
/// `accumulating` the owners' accumulation, slice by slice. When the owners
/// are pipelined (`pipelined`), they accumulate while the placer places
/// and reads; `placing_parts` breaks down thread waits before chunk work,
/// the chunk work span, and any post-work join stall (#811). `accumulating`
/// is only the placer's wait for a free set and for the last sets. The
/// owners' own accumulation times are in the region owners' log line.
#[derive(Clone, Copy, Default)]
struct WaveStages {
    predicting: std::time::Duration,
    placing: std::time::Duration,
    placing_parts: PlacingStages,
    accumulating: std::time::Duration,
    pipelined: bool,
}

impl<'w, 'm, 'p, D: DeviceDriver> Wave<'w, 'm, 'p, D>
where
    'p: 'm,
{
    /// A wave over `planes` with each domain's prepared `models`, forming
    /// residuals at native channels when `native_residuals`, on `workers`
    /// workers over blocks of at most `block`. It places with
    /// [`chunk_bytes`] and predicts into [`prediction_bytes`].
    #[allow(clippy::too_many_arguments)]
    pub(super) fn new(
        pass: &'w MajorCyclePass<'p>,
        planes: PlaneRange,
        models: Option<&'m [PreparedModelGrids]>,
        native_residuals: bool,
        direct_metal_savemodel: bool,
        fused_linear_metal: bool,
        direct_fill_skip_reason: Option<&'static str>,
        driver: Option<&D>,
        mut device_cache: Option<&mut DevicePassCache<D>>,
        block: BlockShape,
        workers: usize,
    ) -> Result<Self, PassError> {
        let direct_fill_active = direct_fill_skip_reason.is_none();
        let count = chunks(workers);
        let shape = ChunkShape::new(
            pass.domains,
            block,
            pass.modes.weight,
            native_residuals,
            direct_metal_savemodel,
            fused_linear_metal,
            direct_fill_active,
            count,
            pass.chunk_placements,
        );
        let active_driver = (pass.backend == BackendChoice::Metal)
            .then(|| {
                driver.ok_or(PassError::Operator(OperatorError::Device(
                    DeviceFailure::Unavailable,
                )))
            })
            .transpose()?;
        let device_kernels = active_driver
            .map(|drv| resolve_device_kernels(pass.domains, drv, device_cache.as_deref_mut()))
            .transpose()?;
        let domains = pass
            .domains
            .iter()
            .enumerate()
            .map(|(index, domain)| {
                let operator = domain.operator;
                let half_plane =
                    super::partition::domain_uses_half_plane(operator, pass.modes, pass.backend);
                let router = Router::new(&domain.partition, planes, half_plane);
                let weight_owner = router.weight_owner();
                let domain_kernels = device_kernels.as_ref().map(|kernels| &kernels[index]);
                let single_owner = router.owners() == 1;
                let owners = (0..router.owners())
                    .map(|owner| {
                        let (range, tile) =
                            router.target(operator, &domain.partition, planes, owner);
                        let weights = (pass.modes.weight
                            && weight_owner.is_none_or(|holder| holder == owner))
                        .then(|| WeightSums::new(block.correlations, WEIGHT_GROUPS));
                        Ok(match pass.backend {
                            BackendChoice::Cpu => build_cpu_owner(
                                pass,
                                operator,
                                (range, tile, half_plane),
                                native_residuals && pass.model.is_some(),
                                shape.placements,
                                weights,
                            ),
                            BackendChoice::Metal => build_device_owner(
                                pass,
                                operator,
                                index,
                                (range, tile, half_plane),
                                single_owner,
                                active_driver.expect("device waves checked active_driver"),
                                domain_kernels.expect("device waves create shared kernels"),
                                device_cache.as_deref_mut(),
                                models.map(|m| m[index].layout()),
                                weights,
                            )?,
                        })
                    })
                    .collect::<Result<_, PassError>>()?;
                let row_work = domain
                    .partition
                    .splits_rows()
                    .then(|| vec![0; operator.geometry().grid_shape()[1]]);
                Ok(Domain {
                    router,
                    owners,
                    model: models.map(|models| &models[index]),
                    row_work,
                })
            })
            .collect::<Result<_, PassError>>()?;
        // A pass with a model predicts each block, for its native residuals or
        // for a visibility writer.
        let predicted = models.map_or_else(Vec::new, |models| {
            pass.domains
                .iter()
                .zip(models)
                .map(|(domain, model)| PredictionDomain {
                    operator: domain.operator,
                    resampler: domain.resampler,
                    model: model.into(),
                })
                .collect()
        });
        let prediction_shape = shape.prediction(if native_residuals { count } else { 0 });
        let predicted_samples =
            prediction_shape.predicted(pass.domains.iter().map(|domain| domain.resampler));
        let prediction = BlockPrediction::new(
            pass.domains
                .iter()
                .map(|domain| (domain.operator, domain.resampler)),
            pass.backend,
            native_residuals && pass.model.is_some(),
            active_driver,
            device_kernels.as_deref(),
            device_cache,
            pass.metal_stage_timing,
            prediction_shape,
            native_residuals && pass.model.is_some(),
            if native_residuals {
                block.rows * shape.cells
            } else {
                0
            },
        )?;
        let direct_predictions = direct_metal_savemodel
            .then(|| -> Result<_, PassError> {
                let drv = active_driver.expect("direct savemodel requires device driver");
                let cells = block.rows * shape.cells;
                Ok([
                    drv.create_native_cells(cells)?,
                    drv.create_native_cells(cells)?,
                ])
            })
            .transpose()?;
        drop(device_kernels);
        let (cube_row_channels, cube_block_weights, cube_channel_map) = match pass.cube_weights {
            Some(store) if store.is_spilled() => (
                0,
                vec![0.0_f32; block.rows * block.channels()],
                Vec::with_capacity(block.channels()),
            ),
            Some(_) => (
                block.channels(),
                Vec::new(),
                Vec::with_capacity(block.channels()),
            ),
            None => (0, Vec::new(), Vec::new()),
        };
        let max_sub = active_driver.map_or(
            DeviceCapabilities::APPLE_M4_REFERENCE.max_sub_samples,
            |drv| drv.planning_capabilities().max_sub_samples,
        );
        let direct_fill = direct_fill::DirectFillState::new(
            direct_fill_skip_reason,
            workers,
            cube_row_channels,
            max_sub,
        );
        let wave_chunks = if direct_fill_active {
            Vec::new()
        } else {
            (0..count)
                .map(|_| Chunk::with_cube_weights(shape, cube_row_channels))
                .collect()
        };
        Ok(Self {
            pass,
            planes,
            domains,
            native_residuals,
            direct_predictions,
            direct_readback_staging: Vec::new(),
            fused_linear_metal,
            direct_fill,
            check_spacing: false,
            shape,
            chunks: wave_chunks,
            predicted,
            prediction,
            predicted_samples,
            samples: 0,
            weights: pass.weight_cache().map(|cache| (cache, cache.filled())),
            cube_block_weights,
            cube_channel_map,
            cube_mapping: BlockChannelMapping::Empty,
            weight_base: 0,
            stages: WaveStages::default(),
        })
    }

    /// Check every row's native spacing against the pass's
    /// `native_spacing_hz`, which sized this wave's model halo.
    pub(super) fn checking_spacing(mut self, check: bool) -> Self {
        self.check_spacing = check;
        self
    }

    /// Samples placed on the first domain so far.
    pub(super) const fn samples(&self) -> u64 {
        self.samples
    }

    /// Place every row of `block` on every domain and accumulate the
    /// placements; with a visibility sink, first hand it the block, with
    /// every selected sample's prediction when it asks for them.
    ///
    /// When the wave forms residuals at native channels, the predictors
    /// first form `Σ_d A_d·m_d` at every row's native cells, and each placed
    /// sample's observed value is gridded less that model at its native
    /// endpoints ([`Work::NativeResidualGrid`]); otherwise the domain's model
    /// is subtracted at each placed sample.
    /// Load spilled cube weights (if any) and validate native spacing bounds
    /// for `block`.
    fn prepare_block(&mut self, block: &NativeBlock) -> Result<(), PassError> {
        let rows = block.len();
        if let Some(store) = self.pass.cube_weights {
            self.cube_mapping = store.prepare_block_mapping(block, &mut self.cube_channel_map);
            if store.is_spilled() {
                store.load_spilled_block(
                    block,
                    self.cube_mapping,
                    &self.cube_channel_map,
                    &mut self.cube_block_weights,
                )?;
            }
        }
        if self.check_spacing {
            let bound_hz = self.pass.native_spacing_hz;
            for row in 0..rows {
                let observed_hz = block
                    .row(0, row)
                    .frequencies_hz
                    .windows(2)
                    .fold(0.0_f64, |widest, pair| {
                        widest.max((pair[1] - pair[0]).abs())
                    });
                if observed_hz > bound_hz {
                    return Err(PassError::NativeSpacing {
                        observed_hz,
                        bound_hz,
                    });
                }
            }
        }
        Ok(())
    }

    pub(super) fn consume(
        &mut self,
        block: &NativeBlock,
        team: &WorkerTeam,
        visibilities: Option<&mut VisibilitySink<'_>>,
    ) -> Result<(), PassError> {
        let rows = block.len();
        let sink_predictions = visibilities.as_ref().is_some_and(|sink| sink.predictions);
        if self.direct_fill.active() && !sink_predictions {
            return if let Some(sink) = visibilities {
                let (write_result, fill_result) = std::thread::scope(|scope| {
                    let write_handle = scope.spawn(move || {
                        (sink.write)(block, &[]).map_err(PassError::VisibilityWrite)
                    });
                    let fill_result = self.consume_direct_fill(block, team);
                    let write_result = write_handle.join().unwrap_or_else(|_| {
                        Err(PassError::VisibilityWrite(
                            "visibility writer panicked".into(),
                        ))
                    });
                    (write_result, fill_result)
                });
                write_result?;
                fill_result
            } else {
                self.consume_direct_fill(block, team)
            };
        }
        self.prepare_block(block)?;
        // Chunks take rows by position in the block's locality order, and
        // predictions are stored by position, unless the sink reads them in
        // the block's row order.
        let ordered = !sink_predictions;
        let cells = block.channels() * block.correlations();
        if self.direct_predictions.is_some() && sink_predictions {
            let sink = visibilities.expect("sink_predictions requires visibility sink");
            return self.consume_direct_metal_savemodel(block, team, sink);
        }
        if self.native_residuals || sink_predictions {
            // The same slices of chunks as placement.
            let started = std::time::Instant::now();
            self.prediction
                .predict(block, team, &self.predicted, ordered)?;
            self.stages.predicting += started.elapsed();
        }
        let (native_model, mut pending_sink) = if sink_predictions {
            let (model, pending) = self.prediction.split_for_pipelined_sink();
            (self.native_residuals.then_some(model), Some(pending))
        } else {
            (
                self.native_residuals
                    .then(|| self.prediction.native_model()),
                None,
            )
        };
        let Wave {
            pass,
            planes,
            domains,
            native_residuals,
            fused_linear_metal,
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
        let mut ctx = PlaceContext {
            pass,
            planes: *planes,
            native_residuals: *native_residuals,
            direct_predictions: None,
            fused_linear_metal: *fused_linear_metal,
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
            native_model,
            missed_rows: Vec::new(),
            has_partial_flags: false,
            partial_flag_cells: Vec::new(),
            partial_flag_overflow: false,
        };
        if let Some(sink) = visibilities {
            let (write_result, place_result) = std::thread::scope(|scope| {
                let write_handle = scope.spawn(move || -> Result<(), PassError> {
                    let predictions: &[Complex32] = match pending_sink.as_mut() {
                        Some(pending) => pending.wait_and_read(rows * cells)?,
                        None => &[],
                    };
                    (sink.write)(block, predictions).map_err(PassError::VisibilityWrite)
                });
                let place_result = ctx.place_slices(block, team, ordered);
                let write_result = write_handle.join().unwrap_or_else(|_| {
                    Err(PassError::VisibilityWrite(
                        "visibility writer panicked".into(),
                    ))
                });
                (write_result, place_result)
            });
            write_result?;
            place_result?;
        } else {
            ctx.place_slices(block, team, ordered)?;
        }
        self.weight_base += rows * block.channels();
        Ok(())
    }
}

struct PlaceContext<'a, 'w, 'm, 'p, D: DeviceDriver> {
    pass: &'w MajorCyclePass<'p>,
    planes: PlaneRange,
    native_residuals: bool,
    direct_predictions: Option<&'a DeviceNativeCells>,
    fused_linear_metal: bool,
    shape: ChunkShape,
    domains: &'a mut [Domain<'m, D>],
    chunks: &'a mut Vec<Chunk>,
    samples: &'a mut u64,
    weights: Option<(&'w WeightCache, bool)>,
    cube_block_weights: &'a [f32],
    cube_channel_map: &'a [usize],
    cube_mapping: BlockChannelMapping,
    weight_base: usize,
    stages: &'a mut WaveStages,
    native_model: Option<NativeModel<'a>>,
    missed_rows: Vec<usize>,
    has_partial_flags: bool,
    partial_flag_cells: Vec<(u32, u8)>,
    partial_flag_overflow: bool,
}

impl<'w, 'm, 'p, D: DeviceDriver> PlaceContext<'_, 'w, 'm, 'p, D> {
    fn place_slices(
        &mut self,
        block: &NativeBlock,
        team: &WorkerTeam,
        ordered: bool,
    ) -> Result<(), PassError> {
        let rows = block.len();
        let chunk_count = self.chunks.len();
        for slice in slices(rows, chunk_count, self.shape.rows) {
            let mut count = 0;
            for (chunk, rows) in self.chunks.iter_mut().zip(chunk_ranges(slice, chunk_count)) {
                chunk.rows = rows;
                count += 1;
            }
            for index in 0..self.domains.len() {
                let placed = self.place(block, team, count, index, ordered)?;
                if index == 0 {
                    *self.samples += placed;
                }
            }
        }
        Ok(())
    }

    fn placer<'b>(
        &'b self,
        block: &'b NativeBlock,
        index: usize,
        ordered: bool,
    ) -> Placer<'b, 'w, 'p> {
        let domain = &self.domains[index];
        Placer {
            pass: self.pass,
            target: &self.pass.domains[index],
            router: &domain.router,
            owners: domain.router.owners(),
            planes: self.planes,
            native_residuals: self.native_residuals,
            direct_metal_savemodel: self.direct_predictions.is_some(),
            fused_linear_metal: self.fused_linear_metal,
            shape: self.shape,
            weights: self.weights.filter(|_| index == 0),
            cube_weights: self.pass.cube_weights,
            cube_block_weights: self.cube_block_weights,
            cube_channel_map: self.cube_channel_map,
            cube_mapping: self.cube_mapping,
            weight_base: self.weight_base,
            grid_rows: domain.row_work.as_ref().map(Vec::len),
            block,
            index,
            ordered,
        }
    }

    fn place(
        &mut self,
        block: &NativeBlock,
        team: &WorkerTeam,
        count: usize,
        index: usize,
        ordered: bool,
    ) -> Result<u64, PassError> {
        let placing = std::time::Instant::now();
        let mut chunks = std::mem::take(self.chunks);
        let placed = self
            .placer(block, index, ordered)
            .place(team, &mut chunks[..count]);
        *self.chunks = chunks;
        placed?;
        let pass = self.pass;
        let target = &pass.domains[index];
        let domain = &mut self.domains[index];
        let chunks = &self.chunks[..count];
        domain.add_row_work(chunks);
        if self.direct_predictions.is_some() {
            for chunk in chunks {
                self.has_partial_flags |= chunk.has_partial_flags;
                if chunk.partial_flag_overflow {
                    self.partial_flag_overflow = true;
                } else if !self.partial_flag_overflow && !chunk.partial_flag_cells.is_empty() {
                    if self.partial_flag_cells.len() + chunk.partial_flag_cells.len()
                        <= chunk::MAX_PARTIAL_FLAG_CELLS
                    {
                        self.partial_flag_cells
                            .extend_from_slice(&chunk.partial_flag_cells);
                    } else {
                        self.partial_flag_overflow = true;
                    }
                }
                if !chunk.missed_rows.is_empty() {
                    self.missed_rows.extend_from_slice(&chunk.missed_rows);
                }
            }
        }
        self.stages.placing += placing.elapsed();
        let accumulating = std::time::Instant::now();
        let model = domain.model.filter(|_| !self.native_residuals);
        let native = self.native_model;
        let weight_owner = domain.router.weight_owner();
        let subtract = Subtract {
            model,
            native,
            direct_predictions: self.direct_predictions,
            fused_linear_metal: self.fused_linear_metal,
        };
        if let [owner] = domain.owners.as_mut_slice()
            && matches!(owner.backend, OwnerBackend::Metal(_))
        {
            if team.workers() > 1 && team.waits_off_team() {
                let parallel = |count: usize, body: &(dyn Fn(usize) + Sync)| {
                    let _ = team.run_indexed_bounded(count, team.workers(), |idx| {
                        body(idx);
                        Ok::<_, ()>(())
                    });
                };
                owner.accumulate(
                    pass,
                    target,
                    (0, weight_owner),
                    subtract,
                    chunks,
                    Some(&parallel),
                )?;
            } else {
                owner.accumulate(pass, target, (0, weight_owner), subtract, chunks, None)?;
            }
        } else {
            team.for_each_mut(&mut domain.owners, |owner_index, owner| {
                owner.accumulate(
                    pass,
                    target,
                    (owner_index, weight_owner),
                    subtract,
                    chunks,
                    None,
                )
            })?;
        }
        self.stages.accumulating += accumulating.elapsed();
        Ok(chunks.iter().map(|chunk| chunk.placed).sum())
    }
}

impl<'w, 'm, 'p, D: DeviceDriver> Wave<'w, 'm, 'p, D>
where
    'p: 'm,
{
    /// What placing `block`'s rows on domain `index` reads: the wave's
    /// state at this block. Chunks hold positions in the block's locality
    /// order when `ordered`, else row indices ([`row_at`]).
    fn placer<'b>(
        &'b self,
        block: &'b NativeBlock,
        index: usize,
        ordered: bool,
    ) -> Placer<'b, 'w, 'p> {
        let domain = &self.domains[index];
        Placer {
            pass: self.pass,
            target: &self.pass.domains[index],
            router: &domain.router,
            owners: domain.router.owners(),
            planes: self.planes,
            native_residuals: self.native_residuals,
            direct_metal_savemodel: self.direct_predictions.is_some(),
            fused_linear_metal: self.fused_linear_metal,
            shape: self.shape,
            weights: self.weights.filter(|_| index == 0),
            cube_weights: self.pass.cube_weights,
            cube_block_weights: &self.cube_block_weights,
            cube_channel_map: &self.cube_channel_map,
            cube_mapping: self.cube_mapping,
            weight_base: self.weight_base,
            grid_rows: domain.row_work.as_ref().map(Vec::len),
            block,
            index,
            ordered,
        }
    }

    /// Each domain's gridding work by anchor row, when it is split into
    /// regions; taken once, before [`Self::finish_gridding`].
    pub(super) fn take_row_work(&mut self) -> Vec<Option<Vec<u64>>> {
        self.domains
            .iter_mut()
            .map(|domain| domain.row_work.take())
            .collect()
    }

    /// Complete pending prediction and device work, release chunk and
    /// prediction buffers, flush each owner's weight sums, and strip the
    /// borrowed prepared model grids so the caller can free them before
    /// merging and transforming ([`GriddedWave::finish`]).
    pub(super) fn finish_gridding(
        self,
        team: &WorkerTeam,
        device_cache: Option<&mut DevicePassCache<D>>,
    ) -> Result<GriddedWave<'w, 'p, D>, PassError> {
        let Self {
            pass,
            planes,
            mut domains,
            mut prediction,
            direct_predictions,
            direct_readback_staging,
            mut direct_fill,
            samples,
            chunks,
            predicted,
            predicted_samples,
            cube_block_weights,
            cube_channel_map,
            mut stages,
            ..
        } = self;
        // Device owners leave their last grid work running on the device, and
        // device predictors their native models: complete both, and learn
        // whether any failed, before freeing gridding scratch or reading any
        // accumulator.
        prediction.complete()?;
        if let Some(cache) = device_cache {
            for (index, backend) in prediction.take_metal_predictors().into_iter().enumerate() {
                cache.put_predictor(index, backend)?;
            }
        }
        let mut place_stats = direct_fill.place_stats;
        for chunk in &chunks {
            place_stats.merge(chunk.place_stats);
        }
        if place_stats.total_samples() > 0 {
            tracing::info!(
                iquv_fast = place_stats.iquv_fast,
                iquv_fast_rows = place_stats.iquv_fast_rows,
                linear_fallback_rows = place_stats.linear_fallback_rows,
                linear_partial_cache_samples = place_stats.linear_partial_cache_samples,
                emit_gen = place_stats.emit_gen,
                direct_uniform = place_stats.direct_uniform,
                nearest_uniform = place_stats.nearest_uniform,
                scalar_fallback = place_stats.scalar_fallback,
                fallback_desc = place_stats.fallback_desc,
                fallback_non_uniform = place_stats.fallback_non_uniform,
                fallback_edge = place_stats.fallback_edge,
                fallback_npol = place_stats.fallback_npol,
                fallback_no_stored = place_stats.fallback_no_stored,
                "placement path counts"
            );
        }
        if !direct_fill.active() {
            direct_fill.sample_buffer_samples = samples;
        }
        direct_fill.log_wave();
        drop((
            chunks,
            direct_fill,
            prediction,
            direct_predictions,
            direct_readback_staging,
            predicted,
            cube_block_weights,
            cube_channel_map,
        ));
        // The weight image's last summed contributions go to the grid first:
        // accumulation, which the stages count as such.
        let flushing = std::time::Instant::now();
        for (domain, target) in domains.iter_mut().zip(pass.domains) {
            let summed = std::sync::Mutex::new([0_u64; 3]);
            team.for_each_mut(&mut domain.owners, |_, owner| {
                let totals = owner.flush_weights(target)?;
                let mut summed = summed.lock().unwrap_or_else(PoisonError::into_inner);
                for (sum, total) in summed.iter_mut().zip(totals) {
                    *sum += total;
                }
                drop(summed);
                owner.complete()
            })?;
            let [placements, groups, grids] =
                summed.into_inner().unwrap_or_else(PoisonError::into_inner);
            if placements > 0 {
                tracing::info!(
                    "weight image summed: {placements} placements as {groups} group grids in \
                     {grids} grids"
                );
            }
        }
        stages.accumulating += flushing.elapsed();
        Ok(GriddedWave {
            pass,
            planes,
            domains: domains.into_iter().map(|domain| domain.owners).collect(),
            predicted_samples,
            stages,
        })
    }
}

impl<'w, 'p, D: DeviceDriver> GriddedWave<'w, 'p, D> {
    /// Merge region owners and transform the accumulated grids into this wave's
    /// normal images, one per domain, dropping (or returning to `device_cache`)
    /// owners before their transforms.
    pub(super) fn finish(
        self,
        team: &WorkerTeam,
        driver: Option<&D>,
        mut device_cache: Option<&mut DevicePassCache<D>>,
    ) -> Result<Vec<NormalImages>, PassError> {
        let pass = self.pass;
        let planes = self.planes;
        let predicted_samples = self.predicted_samples;
        let stages = self.stages;
        let transforming = std::time::Instant::now();
        let images = self
            .domains
            .into_iter()
            .enumerate()
            .zip(pass.domains)
            .map(|((domain_index, mut owners), target)| {
                let operator = target.operator;
                let return_single_device = |owners: Vec<Owner<D>>,
                                            cache: &mut Option<&mut DevicePassCache<D>>|
                 -> Result<(), PassError> {
                    if let Some(cache) = cache.as_deref_mut()
                        && let Ok([owner]) = <[Owner<D>; 1]>::try_from(owners)
                        && let OwnerBackend::Metal(backend) = owner.backend
                    {
                        cache.put_owner(domain_index, *backend)?;
                    }
                    Ok(())
                };
                match &target.partition {
                    Partition::Planes { .. } => {
                        if let [owner] = owners.as_mut_slice() {
                            let acc = owner.acc.take().expect("each owner finishes once");
                            return_single_device(owners, &mut device_cache)?;
                            return Ok(operator.finish_with(acc, team)?);
                        }
                        team.for_each_mut(&mut owners, |_, owner| {
                            let acc = owner.acc.take().expect("each owner finishes once");
                            owner.images = Some(operator.finish(acc)?);
                            Ok::<_, PassError>(())
                        })?;
                        Ok(concatenate(
                            owners
                                .into_iter()
                                .map(|owner| owner.images.expect("every owner finished")),
                        ))
                    }
                    Partition::Regions { regions, .. } => {
                        // One owner's tile is the whole grid (`Partition::regions`
                        // gives a lone region every row): it is the sum, and
                        // `finish` refuses a tile. The charge keys on the same
                        // count (`DomainDemand`).
                        if let [owner] = owners.as_mut_slice() {
                            let acc = owner.acc.take().expect("each owner finishes once");
                            return_single_device(owners, &mut device_cache)?;
                            return Ok(operator.finish_with(acc, team)?);
                        }
                        // How evenly the strips shared the gridding (#736).
                        tracing::info!(
                            "region owners: rows {:?}, accumulating {:?} s",
                            regions
                                .iter()
                                .map(|region| region.rows.clone())
                                .collect::<Vec<_>>(),
                            owners
                                .iter()
                                .map(|owner| (owner.busy.as_secs_f64() * 10.0).round() / 10.0)
                                .collect::<Vec<_>>(),
                        );
                        let mut merged = pass.summing(
                            if super::partition::domain_uses_half_plane(
                                operator,
                                pass.modes,
                                pass.backend,
                            ) {
                                operator.accumulator_half_plane(planes, None, pass.modes)
                            } else {
                                operator.accumulator(planes, None, pass.modes)
                            },
                        );
                        let sources: Vec<&GridAccumulator> = owners
                            .iter()
                            .map(|owner| owner.acc.as_ref().expect("owners hold their tiles"))
                            .collect();
                        merged.merge_from_all_with(&sources, team)?;
                        drop(sources);
                        drop(owners);
                        Ok(operator.finish_with(merged, team)?)
                    }
                }
            })
            .collect::<Result<Vec<_>, PassError>>()?;
        if let (Some(cache), Some(drv)) = (device_cache, driver) {
            let cfs: Vec<&dyn ConvolutionFunctionSet> = pass
                .domains
                .iter()
                .map(|domain| domain.operator.cf())
                .collect();
            let npol = pass.domains.first().map_or(1, |domain| {
                domain.operator.polarization().correlations().len()
            });
            cache.update_admitted_bytes(drv, &cfs, npol, predicted_samples);
        }
        if stages.pipelined {
            tracing::info!(
                "wave stages (owners pipelined): predicting {:.1} s, placing {:.1} s \
                 (thread wait {:.1} s, work {:.1} s, join stall {:.1} s), waiting for owners \
                 {:.1} s, transforming {:.1} s",
                stages.predicting.as_secs_f64(),
                stages.placing.as_secs_f64(),
                stages.placing_parts.thread_wait.as_secs_f64(),
                stages.placing_parts.work_span.as_secs_f64(),
                stages.placing_parts.join_stall.as_secs_f64(),
                stages.accumulating.as_secs_f64(),
                transforming.elapsed().as_secs_f64(),
            );
        } else {
            tracing::info!(
                "wave stages: predicting {:.1} s, placing {:.1} s, accumulating {:.1} s, \
                 transforming {:.1} s",
                stages.predicting.as_secs_f64(),
                stages.placing.as_secs_f64(),
                stages.accumulating.as_secs_f64(),
                transforming.elapsed().as_secs_f64(),
            );
        }
        Ok(images)
    }
}

/// What an owner subtracts from its data terms: the domain's model at each
/// placed sample, the model at the samples' native endpoints, or nothing.
#[derive(Clone, Copy)]
struct Subtract<'a> {
    model: Option<&'a PreparedModelGrids>,
    native: Option<NativeModel<'a>>,
    direct_predictions: Option<&'a DeviceNativeCells>,
    fused_linear_metal: bool,
}

/// Grid one owner's share of a slice, through `apply`, in the data and PSF
/// modes the pass holds; the data terms receive the residual of what
/// `subtract` names. The weight image is summed apart ([`WeightSums`]).
fn accumulate(
    pass: &MajorCyclePass<'_>,
    apply: &mut dyn FnMut(Work<'_>) -> Result<(), casa_imaging_operator::OperatorError>,
    subtract: Subtract<'_>,
    acc: &mut GridAccumulator,
) -> Result<(), PassError> {
    if pass.modes.data {
        let work = match subtract {
            Subtract {
                native: Some(model),
                ..
            } => Work::NativeResidualGrid { model, acc },
            Subtract {
                model: Some(model), ..
            } => Work::ResidualGrid {
                model,
                acc,
                residual_out: None,
            },
            Subtract { .. } => Work::Grid {
                mode: Mode::Data,
                acc,
            },
        };
        apply(work)?;
    }
    if pass.modes.psf {
        apply(Work::Grid {
            mode: Mode::Psf,
            acc,
        })?;
    }
    Ok(())
}

/// Fetch or allocate shared per-domain device kernel stores for `domains`.
fn resolve_device_kernels<D: DeviceDriver>(
    domains: &[PassDomain<'_>],
    driver: &D,
    cache: Option<&mut DevicePassCache<D>>,
) -> Result<Vec<D::Kernels>, PassError> {
    let cfs: Vec<&dyn ConvolutionFunctionSet> = domains.iter().map(|d| d.operator.cf()).collect();
    match cache {
        Some(cache) => cache.kernels_for(driver, &cfs),
        None => cfs
            .iter()
            .map(|cf| driver.create_kernels(*cf))
            .collect::<Result<Vec<_>, _>>()
            .map_err(PassError::from),
    }
}

/// Construct a CPU owner accumulator and backend for one domain owner.
fn build_cpu_owner<D: DeviceDriver>(
    pass: &MajorCyclePass<'_>,
    operator: &casa_imaging_operator::MeasurementOperator,
    (range, tile, half_plane): (PlaneRange, Option<casa_imaging_operator::Tile>, bool),
    predict_native: bool,
    placements: usize,
    weights: Option<WeightSums>,
) -> Owner<D> {
    let acc = if half_plane {
        operator.accumulator_half_plane(range, tile, pass.modes)
    } else {
        operator.accumulator(range, tile, pass.modes)
    };
    let cpu = if predict_native {
        CpuBackend::for_prediction(
            operator.polarization().correlations().len(),
            operator.basis().data_terms(),
            placements,
        )
    } else {
        CpuBackend::new()
    };
    Owner {
        acc: Some(pass.summing(acc)),
        backend: OwnerBackend::Cpu(cpu),
        images: None,
        busy: std::time::Duration::ZERO,
        weights,
    }
}

/// Construct or check out a device owner backend and accumulator for one
/// domain owner with its admitted `svd22` budget configured.
#[allow(clippy::too_many_arguments)]
fn build_device_owner<D: DeviceDriver>(
    pass: &MajorCyclePass<'_>,
    operator: &casa_imaging_operator::MeasurementOperator,
    domain_index: usize,
    (range, tile, half_plane): (PlaneRange, Option<casa_imaging_operator::Tile>, bool),
    single_owner: bool,
    driver: &D,
    kernels: &D::Kernels,
    device_cache: Option<&mut DevicePassCache<D>>,
    model_layout: Option<&casa_imaging_operator::AccumulatorLayout>,
    weights: Option<WeightSums>,
) -> Result<Owner<D>, PassError> {
    assert_eq!(
        operator.precision(),
        GridPrecision::F32,
        "device grids are f32 (D2)"
    );
    let mut backend = match (single_owner, device_cache) {
        (true, Some(cache)) => match cache.take_owner(domain_index)? {
            Some(cached) => cached,
            None => driver.create_backend(kernels, pass.metal_stage_timing, true)?,
        },
        _ => driver.create_backend(kernels, pass.metal_stage_timing, true)?,
    };
    let acc_layout = if half_plane {
        operator.accumulator_layout_half_plane(range, tile, pass.modes)
    } else {
        operator.accumulator_layout(range, tile, pass.modes)
    };
    let svd_budget = owner_svd_budget(
        pass.metal_svd,
        driver,
        operator.cf(),
        &acc_layout,
        model_layout,
    );
    backend.set_svd_budget(Some(svd_budget));
    Ok(Owner {
        acc: Some(pass.summing(driver.create_accumulator(acc_layout)?)),
        backend: OwnerBackend::Metal(Box::new(backend)),
        images: None,
        busy: std::time::Duration::ZERO,
        weights,
    })
}

/// Admitted device `svd22` byte cap for one owner accumulator and optional
/// prepared model under `admission`.
fn owner_svd_budget<D: DeviceDriver>(
    admission: MetalSvdAdmission,
    driver: &D,
    cf: &dyn ConvolutionFunctionSet,
    acc_layout: &casa_imaging_operator::AccumulatorLayout,
    model_layout: Option<&casa_imaging_operator::AccumulatorLayout>,
) -> u64 {
    match admission {
        MetalSvdAdmission::None => 0,
        MetalSvdAdmission::GridOnly => driver.svd_extra_bytes(cf, acc_layout),
        MetalSvdAdmission::GridAndModel => {
            let grid = driver.svd_extra_bytes(cf, acc_layout);
            let model =
                model_layout.map_or(0, |ml| driver.svd_model_extra_bytes(cf, acc_layout, ml));
            grid.saturating_add(model)
        }
    }
}

/// Join per-owner images of consecutive plane ranges.
pub(super) fn concatenate(parts: impl IntoIterator<Item = NormalImages>) -> NormalImages {
    let mut parts = parts.into_iter();
    let mut joined = parts.next().expect("a wave has at least one owner");
    for part in parts {
        assert!(
            part.pols == joined.pols
                && part.data_terms == joined.data_terms
                && part.psf_terms == joined.psf_terms
                && part.first_plane == joined.first_plane + joined.planes.len() as u32,
            "owner images must continue the plane sequence with the same layout"
        );
        joined.planes.extend(part.planes);
    }
    joined
}

#[cfg(test)]
mod tests {
    use super::super::{CHUNK_PLACEMENTS, REGION_CHUNK_PLACEMENTS, chunk_placements};
    use super::{CHUNKS_PER_WORKER, chunks};

    /// Every owner's buffer in a chunk can take all of the chunk's
    /// placements, and a pass has four chunks per worker and up to one
    /// owner per worker; past four owners a chunk takes proportionally
    /// fewer, so the chunks' storage grows linearly with the workers, and up
    /// to four a chunk takes the full cap, whatever the cap.
    #[test]
    fn chunk_storage_grows_linearly_with_workers() {
        for full in std::iter::once(CHUNK_PLACEMENTS).chain(REGION_CHUNK_PLACEMENTS) {
            for workers in 1..=128 {
                let owners = workers;
                let storage = chunks(workers) * owners * chunk_placements(full, owners);
                assert!(
                    storage <= CHUNKS_PER_WORKER * 4 * full * workers,
                    "{workers} workers place into {storage} placements of storage"
                );
            }
            assert_eq!(chunk_placements(full, 4), full);
        }
    }
}
