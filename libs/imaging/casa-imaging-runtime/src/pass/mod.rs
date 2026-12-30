// SPDX-License-Identifier: LGPL-3.0-or-later
//! The major-cycle pass: one traversal of the selected
//! visibilities that accumulates the dirty or residual image terms, and the
//! PSF on the initial pass, of every image domain, for every capability.
//!
//! A pass reads blocks of native rows, projected on every image domain, from
//! a [`BoundedSource`] through a two-slot stream, places each row with each
//! domain's spectral resampler and the imaging weights on the CPU worker
//! team, routes the placements to the owners of the domain's [`Partition`]
//! and accumulates them with each owner's backend ([`BackendChoice`]): the
//! residual `V − Σ_d A_d·m_d` of every
//! domain's model when a model is present (CASA `SIMapperCollection::degrid`
//! sums every mapper's prediction before `grid` forms the residual), `V`
//! otherwise. Each wave of planes ([`Residency`]) ends with the per-plane
//! transforms, single-threaded per worker, and hands each domain's
//! [`NormalImages`] to the caller before the next wave starts.
//!
//! A caller that only predicts, such as the simulator, uses the pass's
//! block prediction through [`BlockPredictor`].

mod block;
mod compact;
mod cube_weights;
mod partition;
mod prediction;
mod row_work;
mod stream;
mod team;
mod wave;
mod weights;
mod wstack;

pub use casa_core::cancellation::Cancellation as Cancel;
use casa_imaging_operator::{
    DensityGrid, DensityGridShape, DeviceAccounting, DeviceDriver, GridAccumulator,
    MeasurementOperator, ModeSet, NoDeviceDriver, NormalImages, OperatorError, PlacedRow,
    PlaneRange, PredictionScratch, PreparedModelGrids, SampleBuffer, SpectralResampler,
    WeightingGeneration,
};

/// Whether `backend` prepares and degrids Hermitian half-plane model grids for `operator`.
#[must_use]
pub fn model_uses_half_plane(operator: &MeasurementOperator, backend: BackendChoice) -> bool {
    partition::domain_uses_half_plane(operator, ModeSet::DATA, backend)
}

pub use block::{
    BlockShape, CompactBlockLayout, DomainProjection, NativeBlock, NativeRowHeader, RowAddress,
};
pub use casa_imaging_operator::{
    DeviceNoiseRow, DeviceNoiseRow as MetalNoiseRow, DeviceNoiseTerm,
    DeviceNoiseTerm as MetalNoiseTerm,
};
pub use compact::{CompactBlockPayload, CompactWeights, WeightPlan, pack_bits};
pub use cube_weights::{
    CubeDensityRule, CubeWeightBacking, CubeWeightStore, per_field_cube_weight_pass_bytes,
    run_per_field_cube_weight_pass,
};
pub use partition::{
    MetalSvdAdmission, PLACEMENT_WORK, Partition, Region, Residency, WEIGHT_SUM_WORK, WaveDemand,
};
pub use prediction::{BlockPredictor, DeviceNoise, DomainModel, PredictionDomain};
pub use row_work::{
    MeasuredRowWork, ModeWork, needs_row_work, row_work_pass_bytes, run_row_work_pass,
};
pub use team::{WORKER_STACK_BYTES, WorkerTeam, WorkerTeams};
pub use wave::DevicePassCache;
pub use weights::WeightCache;
pub use wstack::{
    WStackPass, WStackResidency, WStackStoreState, WStackWriteQueue, plan_wstack_residency,
    run_wstack_major_cycle, run_wstack_predict_to_sink, scan_wstack_max_abs_w,
    wstack_ingest_scratch_bytes, wstack_layer_working_bytes, wstack_pass_owners,
    wstack_store_estimated_bytes, wstack_write_chunk_block_bytes, wstack_write_values_bytes,
};

use stream::stream_blocks;
pub use stream::{OVERLAPPED_BLOCKS, SLOTS as STREAM_SLOTS};
use wave::Wave;

/// A failure reported by a [`BoundedSource`] or a pass callback.
pub type SourceError = Box<dyn std::error::Error + Send + Sync>;

/// Prepares the model grids of image domain `domain` over a plane range for
/// prediction.
pub type ModelPreparation<'a> =
    dyn Fn(usize, PlaneRange) -> Result<PreparedModelGrids, PassError> + Sync + 'a;

/// Receives one block and its model visibilities.
pub type VisibilityWrite<'a> =
    dyn FnMut(&NativeBlock, &[num_complex::Complex32]) -> Result<(), SourceError> + Send + 'a;

/// Writes visibilities back to the source during a final pass: each block
/// in source order, with the model visibility of every selected sample,
/// `[row][channel][correlation]`, when `predictions` asks for it and an
/// empty slice otherwise.
pub struct VisibilitySink<'a> {
    /// Whether `write` needs the model visibilities.
    pub predictions: bool,
    /// Receives each block.
    pub write: &'a mut VisibilityWrite<'a>,
}

/// A failure of a major-cycle or density pass.
#[derive(Debug, thiserror::Error)]
pub enum PassError {
    /// A worker team was asked for no workers.
    #[error("a worker team needs at least one worker")]
    Workers,
    /// A pass was given no image domain.
    #[error("a pass needs at least one image domain")]
    NoDomains,
    /// The image domains of a pass do not share one plane axis.
    #[error("the image domains of a pass must have the same planes")]
    PlaneAxes,
    /// A row's native channels lie further apart than the spacing that
    /// sized the waves' model halo.
    #[error("native channels {observed_hz} Hz apart exceed the planned spacing {bound_hz} Hz")]
    NativeSpacing {
        /// The widest spacing in the row.
        observed_hz: f64,
        /// The pass's `native_spacing_hz`.
        bound_hz: f64,
    },
    /// The measurement operator rejected a row, model or accumulator.
    #[error("measurement operator: {0}")]
    Operator(#[from] OperatorError),
    /// The visibility source failed.
    #[error("visibility source: {0}")]
    Source(#[source] SourceError),
    /// The model grids of a wave could not be prepared.
    #[error("model preparation: {0}")]
    Model(#[source] SourceError),
    /// The consumer of a wave's images failed.
    #[error("wave images: {0}")]
    Images(#[source] SourceError),
    /// The visibility writer failed.
    #[error("visibility write: {0}")]
    VisibilityWrite(#[source] SourceError),
    /// A writing pass must hold every plane at once: a native sample's
    /// prediction can draw on any output channel, and each row is written
    /// once.
    #[error("writing visibilities needs every plane resident")]
    VisibilityWriteWaves,
    /// The pass was cancelled at a block boundary.
    #[error("the pass was cancelled")]
    Cancelled,
    /// The source thread panicked or could not start.
    #[error("the visibility source thread failed")]
    ProducerPanicked,
    /// An owner's accumulation panicked in a pipelined pass
    /// ([`MajorCyclePass::chunk_sets`]), or, in any pass, while gridding
    /// the weight image's last summed contributions at the wave's end
    /// (#787). The pass caught the panic, stopped placing, released every
    /// set its owners held, and joined their tasks. A pass on one set lets
    /// a panic during accumulation propagate instead.
    #[error("an owner's accumulation panicked")]
    OwnerPanicked,
    /// Spilled cube weight storage failed.
    #[error("cube weight storage: {0}")]
    WeightStore(#[from] std::io::Error),
}

/// What one traversal of a [`BoundedSource`] reads of each sample.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SampleContent {
    /// Values, flags and weights: every gridding, prediction and write pass.
    Visibilities,
    /// Flags and geometry for a separate final model prediction on the
    /// parent selection; stored visibility values are not read.
    Prediction,
    /// Flags and weights only, which is all density weighting reads, as
    /// CASA's does. Every value is zero; a stored value is checked when an
    /// imaging pass reads it.
    FlagsAndWeights,
}

/// A re-traversable source of native rows.
///
/// Each wave of a pass begins one traversal. Rows are delivered in a fixed
/// order, so repeated traversals see the same samples.
///
/// The trait is a dependency boundary (imaging code rule 7 in
/// `docs/architecture.md`): the pass, here,
/// traverses the MeasurementSet source of `casa-imaging`, its
/// one production implementation, which this crate cannot name.
pub trait BoundedSource: Send {
    /// Start a traversal for a wave over `planes`, reading `content` of each
    /// sample. With `restrict`, the source may deliver only the native
    /// channels whose samples reach `planes`, with both interpolation
    /// partners of each; without it, it delivers every selected channel of
    /// each row.
    fn begin(
        &mut self,
        planes: PlaneRange,
        restrict: bool,
        content: SampleContent,
    ) -> Result<(), SourceError>;

    /// Start a traversal restricted to rows of global field key `field`,
    /// preserving each partition's row order and per-field row numbering
    /// (#1085).
    fn begin_for_field(
        &mut self,
        planes: PlaneRange,
        restrict: bool,
        content: SampleContent,
        _field: u32,
    ) -> Result<(), SourceError> {
        self.begin(planes, restrict, content)
    }

    /// Number of selected partitions in this source (`1` by default).
    fn partition_count(&self) -> usize {
        1
    }

    /// Sorted native channel indices stored for `partition`, if known before
    /// blocks are streamed.
    fn partition_channels(&self, _partition: u32) -> Option<&[u32]> {
        None
    }

    /// Fill `block` with the next rows of the traversal; `Ok(false)` once
    /// the traversal is exhausted.
    fn fill(&mut self, block: &mut NativeBlock) -> Result<bool, SourceError>;

    /// Fill `block`, optionally using `team` to parallelize independent
    /// storage decode work. Defaults to [`Self::fill`].
    fn fill_with(
        &mut self,
        block: &mut NativeBlock,
        _team: Option<&WorkerTeam>,
    ) -> Result<bool, SourceError> {
        self.fill(block)
    }

    /// The largest block any traversal fills, known before one begins: a
    /// pass allocates its per-block storage for it and admits that storage
    /// first ([`WaveDemand::bytes`], [`density_pass_bytes`]).
    fn maximum_block(&self) -> BlockShape;

    /// Compact allocation layout of the largest block any traversal fills
    /// (tighter distinct-spectra, `WEIGHT`, and prediction-flag bounds).
    /// Defaults to the conservative worst case for [`Self::maximum_block`].
    fn maximum_block_layout(&self) -> CompactBlockLayout {
        CompactBlockLayout::from_shape(self.maximum_block())
    }
}

/// One image domain of a pass: its operator, the resampler that places rows
/// on its planes, and the division of its accumulation among workers.
/// Every domain of a pass shares one plane axis.
pub struct PassDomain<'a> {
    /// The measurement operator.
    pub operator: &'a MeasurementOperator,
    /// Places native rows on the operator's planes.
    pub resampler: &'a SpectralResampler,
    /// Division of the accumulation among workers.
    pub partition: Partition,
}

/// The gridding backend every owner of a pass dispatches to.
///
/// With [`BackendChoice::Metal`] each owner grids on the shared Metal
/// device into an `f32` accumulator in device memory (ADR-0016 decision 6), so every
/// operator of the pass must be `f32`. The model is degridded on the device
/// too: fused into the residual, or, for the native-channel residual of a
/// multi-domain or linearly interpolated pass, in each row chunk's
/// prediction batch, which the device interpolates to native cells and
/// subtracts from each placed sample without handing it back.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum BackendChoice {
    /// [`casa_imaging_operator::CpuBackend`].
    #[default]
    Cpu,
    /// GPU backend implementing [`casa_imaging_operator::DeviceGridBackend`]
    /// (Metal in production via `casa-imaging`, or any custom [`DeviceDriver`]).
    Metal,
}

/// One major-cycle pass over the selected visibilities.
pub struct MajorCyclePass<'a> {
    /// The image domains; rows arrive projected on each, in this order.
    pub domains: &'a [PassDomain<'a>],
    /// The run's imaging weights.
    pub weighting: &'a WeightingGeneration,
    /// Modes accumulated: data and PSF on the initial pass, data later.
    pub modes: ModeSet,
    /// Sum data-gridding weights on a restart with an unfilled scalar
    /// field even though this pass forms no PSF.
    pub refill_scalar_sum_weight: bool,
    /// Model grids of a domain's planes; `None` grids the data themselves
    /// (an initial pass without a start model).
    pub model: Option<&'a ModelPreparation<'a>>,
    /// Planes held at once.
    pub residency: Residency,
    /// The widest spacing between adjacent selected native channels; with
    /// a model it sizes each wave's model halo
    /// ([`SpectralResampler::model_planes`]).
    pub native_spacing_hz: f64,
    /// Where the owners grid.
    pub backend: BackendChoice,
    /// Whether each Metal owner logs its timing when the pass ends
    /// ([`crate::Diagnostics::metal_stage_timing`]).
    pub metal_stage_timing: bool,
    /// Admitted Metal `svd22` / `FC_SVD22_MODEL` budget tier for this pass.
    pub metal_svd: MetalSvdAdmission,
    /// The run's kept imaging weights, which a single-wave pass over one
    /// image domain fills or reads ([`WeightCache`]).
    pub weights: Option<&'a WeightCache>,
    /// Precomputed per-(row, native channel) imaging weights of a per-field
    /// cube density run ([`CubeWeightStore`], #1085).
    pub cube_weights: Option<&'a CubeWeightStore>,
    /// Placements a row chunk takes at once: [`CHUNK_PLACEMENTS`], or what
    /// the pass's admission planned ([`WaveDemand::plan_chunks`]).
    pub chunk_placements: usize,
    /// Sets of row chunks a pass on the CPU whose one domain is split among
    /// region owners places into while its owners accumulate the others, so
    /// that each owner moves on to the next slice rather than wait for the
    /// slowest at every slice (#449): 1, or what the pass's admission
    /// planned ([`WaveDemand::plan_chunks`]). One set waits for every owner
    /// at every slice, as any other pass does. A pass called on a team of
    /// one, from the team's own work, or with a visibility sink uses only
    /// the first set.
    pub chunk_sets: usize,
}

impl MajorCyclePass<'_> {
    /// The kept weights this pass fills or reads: one wave over one image
    /// domain meets every row of every block, so its slots line up pass to
    /// pass.
    fn weight_cache(&self) -> Option<&WeightCache> {
        self.weights
            .filter(|_| self.residency == Residency::All && self.domains.len() == 1)
    }
}

/// Whether a pass over `domains` on `backend` can pipeline its owners over
/// sets of row chunks ([`MajorCyclePass::chunk_sets`]): on the CPU, over one
/// domain split among region owners, whose accumulation reads only its
/// chunks and the pass's prepared model. A pass that forms residuals at
/// native channels reads each block's predictions as it accumulates, and a
/// GPU owner already overlaps its grid work with the next slice's placement.
fn pipelines_owners(domains: &[PassDomain<'_>], backend: BackendChoice, with_model: bool) -> bool {
    backend == BackendChoice::Cpu
        && matches!(domains, [domain] if domain.partition.splits_rows())
        && !native_residuals(domains, with_model)
}

/// Whether a pass over `domains` forms its residual at native channels: with
/// a model, when several domains' predictions must be summed before
/// subtracting, or when the resampler interpolates onto the output channels
/// ([`SpectralResampler::forms_native_residuals`]).
fn native_residuals(domains: &[PassDomain<'_>], with_model: bool) -> bool {
    with_model
        && (domains.len() > 1
            || domains
                .iter()
                .any(|domain| domain.resampler.forms_native_residuals()))
}

impl MajorCyclePass<'_> {
    fn native_residuals(&self) -> bool {
        native_residuals(self.domains, self.model.is_some())
    }

    /// Whether the pass sums `sumwt`: without a model, or when it forms the
    /// PSF, as the initial pass from a start model does. A residual pass's
    /// sums are not read, since CASA keeps the PSF gridding's `.sumwt`
    /// through the data passes (`FTMachine::finalizeToSkyNew`), unless an
    /// earlier run left a field with an unfilled sum.
    fn sums_weights(&self) -> bool {
        self.model.is_none() || self.modes.psf || self.refill_scalar_sum_weight
    }

    /// `acc`, summing `sumwt` only when the pass does.
    fn summing(&self, acc: GridAccumulator) -> GridAccumulator {
        if self.sums_weights() {
            acc
        } else {
            acc.without_weight_sums()
        }
    }

    /// Whether a wave must read whole rows: a native-channel prediction under
    /// linear interpolation depends on the whole row's channel map
    /// ([`SpectralResampler::predict_row`]), not only the channels that
    /// reach the wave. Eligible single-domain Metal linear-cube passes bypass
    /// `BlockPrediction` and read restricted waves instead.
    fn whole_rows(&self) -> bool {
        self.model.is_some()
            && self
                .domains
                .iter()
                .any(|domain| domain.resampler.forms_native_residuals())
    }
}

/// What a pass traversed.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PassSummary {
    /// Samples placed on the first image domain, over every wave: the same
    /// count for every pass over the same selection and weights.
    pub samples: u64,
    /// Source blocks consumed, over every wave.
    pub blocks: u64,
    /// Each image domain's gridding work by anchor grid row, over every
    /// wave, when the pass split it into regions (`None` for plane owners):
    /// what [`Partition::regions_balanced`] balances in later passes.
    pub row_work: Vec<Option<Vec<u64>>>,
}

/// Run `pass` on the CPU, handing each wave's normal images of each domain to
/// `images` (domain, images) in plane order and, on a final pass that
/// writes visibilities, every block to `visibilities`.
///
/// For GPU execution (`BackendChoice::Metal`), call
/// [`run_major_cycle_with_device`] with a concrete [`DeviceDriver`].
pub fn run_major_cycle(
    pass: &MajorCyclePass<'_>,
    source: &mut dyn BoundedSource,
    team: &WorkerTeam,
    cancel: &Cancel,
    images: &mut dyn FnMut(usize, NormalImages) -> Result<(), PassError>,
    visibilities: Option<&mut VisibilitySink<'_>>,
) -> Result<PassSummary, PassError> {
    run_major_cycle_with_device::<NoDeviceDriver>(
        pass,
        source,
        team,
        cancel,
        images,
        visibilities,
        None,
        None,
    )
}

/// As [`run_major_cycle`], wired to a concrete GPU [`DeviceDriver`] and
/// optional [`DevicePassCache`] reusing device kernels and backends across
/// waves and major cycles of one imaging run (#802).
#[allow(clippy::too_many_arguments)]
pub fn run_major_cycle_with_device<D: DeviceDriver>(
    pass: &MajorCyclePass<'_>,
    source: &mut dyn BoundedSource,
    team: &WorkerTeam,
    cancel: &Cancel,
    images: &mut dyn FnMut(usize, NormalImages) -> Result<(), PassError>,
    mut visibilities: Option<&mut VisibilitySink<'_>>,
    driver: Option<&D>,
    mut device_cache: Option<&mut DevicePassCache<D>>,
) -> Result<PassSummary, PassError> {
    if visibilities.is_some() && pass.residency != Residency::All {
        return Err(PassError::VisibilityWriteWaves);
    }
    let Some(main) = pass.domains.first() else {
        return Err(PassError::NoDomains);
    };
    let total = main.operator.basis().planes();
    if pass
        .domains
        .iter()
        .any(|domain| domain.operator.basis().planes() != total)
    {
        return Err(PassError::PlaneAxes);
    }
    let sink_predictions = visibilities.as_ref().is_some_and(|sink| sink.predictions);
    let direct_metal_savemodel = wave::uses_direct_metal_predict_and_residual(
        pass.domains,
        pass.backend,
        pass.modes.data,
        pass.model.is_some(),
        sink_predictions,
    );
    let fused_linear_metal = wave::uses_fused_linear_metal_residual(
        pass.domains,
        pass.backend,
        pass.modes.data,
        pass.model.is_some(),
        sink_predictions,
        pass.native_spacing_hz,
    );
    let restrict = fused_linear_metal || !pass.whole_rows();
    // Reuse native predictions already computed for `VisibilitySink` instead
    // of degridding the model a second time in `Work::ResidualGrid`, unless
    // single-pass device `predict_and_grid_residual` or fused 2-plane device
    // `linear_cube_residual` handles it directly.
    let native_residuals = !direct_metal_savemodel
        && !fused_linear_metal
        && (pass.native_residuals() || (pass.model.is_some() && sink_predictions));
    let max_block = source.maximum_block();
    let accounting = driver.map(|d| d as &dyn DeviceAccounting);
    let mut summary = PassSummary::default();
    for planes in pass.residency.waves(total) {
        let direct_fill_skip_reason = wave::direct_fill_skip_reason(
            pass.domains,
            pass.backend,
            pass.modes,
            planes.len() as u32,
            pass.model.is_some(),
            native_residuals,
            sink_predictions,
            fused_linear_metal,
            max_block,
            accounting,
        );
        source
            .begin(planes, restrict, SampleContent::Visibilities)
            .map_err(PassError::Source)?;
        let models = pass
            .model
            .map(|prepare| {
                pass.domains
                    .iter()
                    .enumerate()
                    .map(|(index, domain)| {
                        prepare(
                            index,
                            domain
                                .resampler
                                .model_planes(planes, pass.native_spacing_hz),
                        )
                    })
                    .collect::<Result<Vec<_>, _>>()
            })
            .transpose()?;
        let mut wave = Wave::new(
            pass,
            planes,
            models.as_deref(),
            native_residuals,
            direct_metal_savemodel,
            fused_linear_metal,
            direct_fill_skip_reason,
            driver,
            device_cache.as_deref_mut(),
            max_block,
            team.workers(),
        )?
        .checking_spacing((!restrict || fused_linear_metal) && pass.residency != Residency::All);
        let timing = pass.metal_stage_timing && pass.backend == BackendChoice::Metal;
        summary.blocks += if wave.pipelines(visibilities.is_some(), team) {
            wave.stream_pipelined(source, cancel, timing, team)?
        } else if direct_metal_savemodel && sink_predictions {
            let sink = visibilities
                .as_deref_mut()
                .expect("sink_predictions requires visibility sink");
            wave.stream_direct_metal_savemodel(source, cancel, timing, team, sink)?
        } else {
            stream_blocks(source, cancel, timing, Some(team), |block| {
                wave.consume(block, team, visibilities.as_deref_mut())
            })?
        };
        summary.samples += wave.samples();
        let row_work = wave.take_row_work();
        if summary.row_work.is_empty() {
            summary.row_work = row_work;
        } else {
            for (total, wave_work) in summary.row_work.iter_mut().zip(row_work) {
                if let (Some(total), Some(wave_work)) = (total, wave_work) {
                    for (total, work) in total.iter_mut().zip(wave_work) {
                        *total += work;
                    }
                }
            }
        }
        let gridded = wave.finish_gridding(team, device_cache.as_deref_mut())?;
        drop(models);
        for (domain, domain_images) in gridded
            .finish(team, driver, device_cache.as_deref_mut())?
            .into_iter()
            .enumerate()
        {
            images(domain, domain_images)?;
        }
    }
    if let Some(cache) = pass.weight_cache() {
        cache.mark_filled();
    }
    Ok(summary)
}

/// Bytes the passes hold for a source whose largest block is `block`: the
/// native blocks a pass's stream double-buffers and the model visibilities
/// of one block, which a pass with a model predicts. They grow with the
/// source's block, so the source's admission holds them.
#[must_use]
pub const fn source_block_bytes(block: BlockShape) -> u64 {
    source_block_bytes_for_layout(CompactBlockLayout::from_shape(block))
}

/// Compact variant of [`source_block_bytes`] when the source knows tighter
/// bounds on distinct frequency spectra, channel-constant weights, and
/// separate prediction flags ([`CompactBlockLayout`]).
#[must_use]
pub const fn source_block_bytes_for_layout(layout: CompactBlockLayout) -> u64 {
    stream::bytes_for_layout(layout) + wave::prediction_bytes(layout.shape)
}

/// Row chunks per worker of a density pass.
const DENSITY_CHUNKS_PER_WORKER: usize = 4;

/// Placements a row chunk takes at once by default. A pass places each
/// block in slices of chunks this size, so its sample buffers have one bound
/// whatever rows the source puts in a block, while a slice still spans most
/// of a large block and its workers meet once per slice.
pub const CHUNK_PLACEMENTS: usize = 1 << 15;

/// The larger chunks a pass whose grid is split among several region
/// owners takes when memory allows, largest first
/// ([`WaveDemand::plan_chunks`]). The owners grid each slice and
/// then meet, and a block's rows run baseline by baseline, so a slice of a
/// few baselines' tracks falls mostly on one owner's strip while the others
/// wait. Larger slices hold more baselines, so the owners wait less; past
/// 2^18 they cost memory and gain nothing (#736 records the measurement).
const REGION_CHUNK_PLACEMENTS: [usize; 3] = [1 << 18, 1 << 17, 1 << 16];

/// Placements a row chunk of a major-cycle pass takes at once, from a cap of
/// `placements`, when each image domain has at most `owners` owners. Each
/// owner's buffer in a chunk can take every placement of the chunk, and a
/// pass has four chunks per worker, so past four owners a chunk takes
/// proportionally fewer: the chunks' storage then grows linearly with the
/// workers rather than as their square, and a slice places as many samples
/// whatever the workers.
const fn chunk_placements(placements: usize, owners: usize) -> usize {
    if owners <= 4 {
        placements
    } else {
        4 * placements / owners
    }
}

/// Rows a row chunk places at once, for rows of `row` placements each in
/// blocks of at most `block_rows` rows split among `chunks` chunks taking
/// `placements` placements each: as many as fit, at least one, and no more
/// than a block's share.
const fn chunk_rows(row: usize, block_rows: usize, chunks: usize, placements: usize) -> usize {
    let fitting = placements / if row == 0 { 1 } else { row };
    let share = block_rows.div_ceil(if chunks == 0 { 1 } else { chunks });
    let rows = if fitting < share { fitting } else { share };
    if rows == 0 { 1 } else { rows }
}

/// The most samples one native row produces in a major-cycle pass.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RowSamples {
    /// Samples it places on the grid
    /// ([`SpectralResampler::samples_per_row`]).
    pub placed: usize,
    /// Samples its model prediction degrids
    /// ([`SpectralResampler::prediction_samples_per_row`]).
    pub predicted: usize,
}

/// An upper bound of the bytes a pass's row chunks hold per row of the
/// source's block, for rows of `layout` that each produce at most `row`
/// samples on `workers` workers, while a chunk's rows are a block's share
/// rather than its placement cap: each owner's buffer and the weight
/// owner's can take every placement of a row with its native endpoints, and
/// the chunk's prediction batch every degridded sample and the row's native
/// terms. The source sizes its blocks with it; [`WaveDemand::bytes`]
/// charges the chunks exactly.
#[must_use]
pub const fn chunk_bytes_per_row(layout: BlockShape, row: RowSamples, workers: usize) -> u64 {
    (workers as u64 + 1) * SampleBuffer::sourced_bytes(layout.correlations, row.placed)
        + PredictionScratch::bytes(layout.correlations, row.predicted, 0, layout.channels())
        + size_of::<PlacedRow>() as u64
}

/// The slices of a block of `rows` rows split among `chunks` chunks of at
/// most `chunk_rows` rows each, in row order.
fn slices(
    rows: usize,
    chunks: usize,
    chunk_rows: usize,
) -> impl Iterator<Item = std::ops::Range<usize>> {
    let step = chunks * chunk_rows;
    (0..rows)
        .step_by(step)
        .map(move |start| start..(start + step).min(rows))
}

/// The chunks of `slice` among at most `chunks` chunks, in row order.
fn chunk_ranges(
    slice: std::ops::Range<usize>,
    chunks: usize,
) -> impl Iterator<Item = std::ops::Range<usize>> {
    let rows = slice.len();
    let count = chunks.min(rows.max(1));
    (0..count).map(move |index| {
        slice.start + index * rows / count..slice.start + (index + 1) * rows / count
    })
}

/// Bytes a density pass over blocks of `block` on `workers` workers holds:
/// its grid of `shape` ([`DensityGridShape::bytes`]), which it returns, and
/// its row chunks, which it frees: each chunk's row range and sample buffer
/// and the team's result for it on each call
/// ([`WorkerTeam::for_each_mut`]). The stream's native blocks are the
/// source's ([`source_block_bytes`]).
#[must_use]
pub fn density_pass_bytes(
    resampler: &SpectralResampler,
    shape: &DensityGridShape,
    block: BlockShape,
    workers: usize,
) -> u64 {
    let chunks = workers * DENSITY_CHUNKS_PER_WORKER;
    let row = resampler.density_samples_per_row(shape, block.spectrum);
    let placements = chunk_rows(row, block.rows, chunks, CHUNK_PLACEMENTS) * row;
    let containers =
        size_of::<(std::ops::Range<usize>, SampleBuffer)>() + size_of::<Result<(), PassError>>();
    shape.bytes() + chunks as u64 * (SampleBuffer::bytes(1, placements) + containers as u64)
}

/// Accumulate the weight-density grid of `shape` over one traversal of the
/// first image domain's projection: each row is placed with
/// [`SpectralResampler::place_density`] on row chunks and the chunks are
/// added in row order. It holds [`density_pass_bytes`] while it runs.
///
/// The traversal reads flags and weights only
/// ([`SampleContent::FlagsAndWeights`]): a density placement carries the
/// sample's weight and no value.
pub fn run_density_pass(
    operator: &MeasurementOperator,
    resampler: &SpectralResampler,
    shape: DensityGridShape,
    source: &mut dyn BoundedSource,
    team: &WorkerTeam,
    cancel: &Cancel,
) -> Result<DensityGrid, PassError> {
    source
        .begin(
            PlaneRange::new(0, operator.basis().planes()),
            false,
            SampleContent::FlagsAndWeights,
        )
        .map_err(PassError::Source)?;
    let mut grid = DensityGrid::new(shape.clone());
    let maximum = source.maximum_block();
    let count = team.workers() * DENSITY_CHUNKS_PER_WORKER;
    let row = resampler.density_samples_per_row(&shape, maximum.spectrum);
    let rows_per_chunk = chunk_rows(row, maximum.rows, count, CHUNK_PLACEMENTS);
    let placements = rows_per_chunk * row;
    let mut chunks = (0..count)
        .map(|_| (0..0, SampleBuffer::with_capacity(1, placements)))
        .collect::<Vec<_>>();
    stream_blocks(source, cancel, false, Some(team), |block| {
        for slice in slices(block.len(), count, rows_per_chunk) {
            let mut used = 0;
            for ((range, _), rows) in chunks.iter_mut().zip(chunk_ranges(slice, count)) {
                *range = rows;
                used += 1;
            }
            team.for_each_mut(&mut chunks[..used], |_, (range, buffer)| {
                buffer.clear();
                for row in range.clone() {
                    resampler.place_density(operator, &block.row(0, row), &shape, buffer)?;
                }
                debug_assert!(
                    buffer.capacity_bytes() == SampleBuffer::bytes(1, placements),
                    "a density chunk places within the placements it was allocated for"
                );
                Ok::<_, PassError>(())
            })?;
            for (_, buffer) in &chunks[..used] {
                grid.accumulate(&buffer.block());
            }
        }
        Ok(())
    })?;
    Ok(grid)
}
