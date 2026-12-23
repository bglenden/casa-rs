// SPDX-License-Identifier: LGPL-3.0-or-later
//! Row chunk allocation, shape bounds, and memory accounting for a major-cycle
//! wave.

use std::ops::Range;

use casa_imaging_metal::{DirectFillScratch, LinearCubePair};
use casa_imaging_operator::{
    CpuBackend, GridEdge, HermitianSymmetry, KernelNormalisation, Mode, ModeSet, PlaceStats,
    SampleBuffer, TapUse,
};
use num_complex::Complex32;

use super::CHUNKS_PER_WORKER;
use crate::pass::prediction::{BlockPrediction, PredictionShape};
use crate::pass::{
    BackendChoice, BlockShape, PassDomain, chunk_placements, chunk_rows, native_residuals,
};

/// Maximum exact partially-flagged `(cell_index, flag_mask)` entries retained
/// per chunk for direct Metal `savemodel`; blocks exceeding this cap fall back
/// to the fast word-skipping `zero_flagged_cells` scan.
pub(super) const MAX_PARTIAL_FLAG_CELLS: usize = 4096;

/// Maximum kernel taps per cell supported by `casa-imaging-metal`'s direct-fill
/// thread kernel (`THREAD_TAPS` in `casa-imaging-metal/src/backend/mod.rs`).
pub(super) const DIRECT_FILL_MAX_TAPS: usize = 81;
/// Maximum visibility/grid polarizations supported by `casa-imaging-metal` (`MAX_POLS`).
const DIRECT_FILL_MAX_POLS: usize = 4;
/// Maximum terms per mode supported by `casa-imaging-metal` (`MAX_TERMS`).
const DIRECT_FILL_MAX_TERMS: usize = 16;
/// Minimum accumulated complex-grid bytes (`2M` `Complex32` cells = `16 MiB`)
/// for non-fused `DirectRingFiller` waves. Below this working-set size, Metal
/// finishes fast enough in M15 Wave 1 measurements (`3c75 #48/#52`,
/// `mg0414 #39-51`, `selfcal #5/#27`, `3c286`) that `SampleBuffer` beats
/// `DirectRingFiller`'s higher per-sample CPU fill cost and `65K`-slice
/// barrier rate.
const DIRECT_FILL_MIN_ACC_BYTES: u64 = 16 * 1024 * 1024;
/// Maximum samples in one `DirectRingFiller` ring slot (`MAX_SUB`).
pub(super) const DIRECT_FILL_MAX_SUB: usize = 65_536;
/// `128×128` dirty-tracking tile side matching `casa-imaging-metal::FOLD_TILE_SIDE`.
const FOLD_TILE_SIDE: usize = 128;
/// `BlockBounds` dense-to-sparse threshold matching `casa-imaging-metal/src/backend/fixed.rs`.
const DENSE_BOUNDS_LIMIT: usize = 1024;

/// One row chunk's placements on the wave's planes, by owner.
///
/// Every buffer is allocated once, for a chunk's rows of the source's widest
/// row ([`ChunkShape`]), and each owner's can take every placement of the
/// chunk, so a chunk holds [`ChunkShape::bytes`] however its placements fall
/// among the owners. The chunk's rows are predicted apart, in the same
/// slices ([`BlockPrediction`]).
pub(super) struct Chunk {
    pub(super) rows: Range<usize>,
    /// Each owner's placements, in row order, with their native endpoints
    /// when the wave forms residuals at native channels.
    pub(super) owned: Vec<SampleBuffer>,
    /// Every placement of the chunk, in row order, when the weight image has
    /// one owner ([`super::Router::weight_owner`]): that owner grids
    /// `Mode::Weight` over it.
    pub(super) weight_owned: SampleBuffer,
    pub(super) placed: u64,
    /// The gridding work of the chunk's placements by anchor row, on a
    /// region-partitioned domain ([`super::Router::owner_and_work`]); merged
    /// into the domain's after each slice.
    pub(super) row_work: Vec<u64>,
    /// Per-channel gather scratch when reading gathered channels from an
    /// in-memory [`crate::pass::CubeWeightStore`] (#1085).
    pub(super) row_weights: Vec<f32>,
    /// Flat native cell indices (`row * channels + chan`, or `u32::MAX`) per
    /// placed sample for single-pass Metal `predict_and_grid_residual`.
    pub(super) cell_indices: Vec<u32>,
    /// Per-owner 2-plane forward gathers for fused Metal
    /// `linear_cube_residual` passes (empty otherwise).
    pub(super) linear_pairs: Vec<Vec<LinearCubePair>>,
    /// Whether any row placed into this chunk had partially flagged
    /// correlations (some correlations flagged, others unflagged), which
    /// requires masking flagged entries in host predictions before writing.
    pub(super) has_partial_flags: bool,
    /// Exact `(cell_index, flag_mask)` entries for partially flagged channels
    /// emitted on direct Metal `savemodel`, bounded by
    /// [`MAX_PARTIAL_FLAG_CELLS`].
    pub(super) partial_flag_cells: Vec<(u32, u8)>,
    /// True when partially flagged channels exceeded [`MAX_PARTIAL_FLAG_CELLS`]
    /// or used a non-direct resampler, triggering the full-block scan fallback.
    pub(super) partial_flag_overflow: bool,
    /// Block row indices in this chunk that require CPU `predict_row` fallback
    /// during single-pass Metal `savemodel` (non-direct resamplers with fewer
    /// placed samples than unflagged channels, or direct rows whose
    /// `prediction_key` differs from `key`).
    pub(super) missed_rows: Vec<usize>,
    /// Cumulative placement path counts across the wave for this chunk.
    pub(super) place_stats: PlaceStats,
}

/// The largest chunk of a wave over blocks of `block`: at most
/// [`chunk_placements`] placements, whatever rows the source puts in a
/// block.
#[derive(Clone, Copy)]
pub(super) struct ChunkShape {
    /// Placements one native row places on any domain.
    pub(super) row: usize,
    /// Rows a chunk places at once.
    pub(super) rows: usize,
    /// Placements the chunk's rows place.
    pub(super) placements: usize,
    /// Correlations per placement.
    pub(super) npol: usize,
    /// Channels of one row.
    pub(super) channels: usize,
    /// Correlations and channels of one row.
    pub(super) cells: usize,
    /// Owners of the domain with the most.
    pub(super) owners: usize,
    /// Whether the pass grids the weight image.
    pub(super) weight: bool,
    /// Whether placements carry native endpoints (a residual at native
    /// channels).
    pub(super) sourced: bool,
    /// Whether chunks store per-placement `u32` native cell indices for
    /// single-pass Metal `predict_and_grid_residual`.
    pub(super) direct_cell_indices: bool,
    /// Whether chunks store per-owner [`LinearCubePair`] sidecars for fused
    /// 2-plane Metal `linear_cube_residual`.
    pub(super) linear_pairs: bool,
    /// Grid rows of the region-partitioned domain with the most: the
    /// length of the chunk's work histogram ([`Chunk::row_work`]).
    pub(super) grid_rows: usize,
}

impl ChunkShape {
    /// The chunk of `chunks` chunks over blocks of `block`, each taking at
    /// most `placements` placements before the owner scaling of
    /// [`chunk_placements`].
    #[allow(clippy::too_many_arguments)]
    pub(super) fn new(
        domains: &[PassDomain<'_>],
        block: BlockShape,
        weight: bool,
        sourced: bool,
        direct_cell_indices: bool,
        linear_pairs: bool,
        direct_fill: bool,
        chunks: usize,
        placements: usize,
    ) -> Self {
        let row = domains
            .iter()
            .map(|domain| domain.resampler.samples_per_row(block.spectrum))
            .max()
            .unwrap_or(0);
        let owners = domains
            .iter()
            .map(|domain| domain.partition.owners())
            .max()
            .unwrap_or(1);
        let rows = if direct_fill {
            0
        } else {
            chunk_rows(
                row,
                block.rows,
                chunks,
                chunk_placements(placements, owners),
            )
        };
        Self {
            row,
            rows,
            placements: if direct_fill { 0 } else { rows * row },
            npol: block.correlations,
            channels: block.channels(),
            cells: block.channels() * block.correlations,
            owners,
            weight: weight && !direct_fill,
            sourced: sourced && !direct_fill,
            direct_cell_indices: direct_cell_indices && !direct_fill,
            linear_pairs: linear_pairs && !direct_fill,
            grid_rows: if direct_fill {
                0
            } else {
                domains
                    .iter()
                    .filter(|domain| domain.partition.splits_rows())
                    .map(|domain| domain.operator.geometry().grid_shape()[1])
                    .max()
                    .unwrap_or(0)
            },
        }
    }

    /// An empty buffer for `placements` placements of this shape, with room
    /// for their native endpoints when they carry them.
    fn buffer(self, placements: usize) -> SampleBuffer {
        if self.sourced {
            SampleBuffer::with_source_capacity(self.npol, placements)
        } else {
            SampleBuffer::with_capacity(self.npol, placements)
        }
    }

    /// Bytes [`Self::buffer`] holds.
    const fn buffer_bytes(self, placements: usize) -> u64 {
        if self.sourced {
            SampleBuffer::sourced_bytes(self.npol, placements)
        } else {
            SampleBuffer::bytes(self.npol, placements)
        }
    }

    /// Placements the weight-owner buffer takes.
    const fn weight_placements(self) -> usize {
        if self.weight { self.placements } else { 0 }
    }

    /// Placements the single-pass cell-index buffer takes.
    const fn cell_index_placements(self) -> usize {
        if self.direct_cell_indices {
            self.placements
        } else {
            0
        }
    }

    /// Placements each owner's fused linear-cube sidecar takes.
    const fn linear_pair_placements(self) -> usize {
        if self.linear_pairs {
            self.placements
        } else {
            0
        }
    }

    const fn partial_flag_capacity(self) -> usize {
        if self.direct_cell_indices {
            MAX_PARTIAL_FLAG_CELLS
        } else {
            0
        }
    }

    /// Bytes a chunk of this shape holds: each owner's and the weight
    /// owner's placements, its cell-index or linear-pair sidecar (when
    /// active), and its work histogram.
    pub(super) const fn bytes(self) -> u64 {
        self.owners as u64
            * (self.buffer_bytes(self.placements)
                + (self.linear_pair_placements() * size_of::<LinearCubePair>()) as u64)
            + SampleBuffer::bytes(self.npol, self.weight_placements())
            + (self.cell_index_placements() * size_of::<u32>()) as u64
            + (self.partial_flag_capacity() * size_of::<(u32, u8)>()) as u64
            + (self.grid_rows * size_of::<u64>()) as u64
    }

    /// What the wave's [`BlockPrediction`] predicts this shape's rows
    /// with: the same chunks, of the same rows.
    pub(super) const fn prediction(self, chunks: usize) -> PredictionShape {
        PredictionShape {
            npol: self.npol,
            channels: self.channels,
            rows: self.rows,
            chunks,
        }
    }
}

impl Chunk {
    pub(super) fn new(shape: ChunkShape) -> Self {
        Self::with_cube_weights(shape, 0)
    }

    pub(super) fn with_cube_weights(shape: ChunkShape, cube_channels: usize) -> Self {
        Self {
            rows: 0..0,
            owned: (0..shape.owners)
                .map(|_| shape.buffer(shape.placements))
                .collect(),
            weight_owned: SampleBuffer::with_capacity(shape.npol, shape.weight_placements()),
            placed: 0,
            row_work: Vec::with_capacity(shape.grid_rows),
            row_weights: vec![0.0_f32; cube_channels],
            cell_indices: Vec::with_capacity(shape.cell_index_placements()),
            linear_pairs: (0..shape.owners)
                .map(|_| Vec::with_capacity(shape.linear_pair_placements()))
                .collect(),
            has_partial_flags: false,
            partial_flag_cells: Vec::with_capacity(shape.partial_flag_capacity()),
            partial_flag_overflow: false,
            missed_rows: Vec::new(),
            place_stats: PlaceStats::default(),
        }
    }

    /// Bytes the chunk holds now, from its buffers' capacities: at most
    /// [`ChunkShape::bytes`] while every buffer is within the shape.
    pub(super) fn capacity_bytes(&self) -> u64 {
        self.owned
            .iter()
            .map(SampleBuffer::capacity_bytes)
            .sum::<u64>()
            + self.weight_owned.capacity_bytes()
            + (self.cell_indices.capacity() * size_of::<u32>()) as u64
            + (self.partial_flag_cells.capacity() * size_of::<(u32, u8)>()) as u64
            + self
                .linear_pairs
                .iter()
                .map(|v| (v.capacity() * size_of::<LinearCubePair>()) as u64)
                .sum::<u64>()
            + (self.row_work.capacity() * size_of::<u64>()) as u64
    }
}

/// Row chunks of a wave on `workers` workers, and of a
/// [`crate::pass::BlockPredictor`]'s.
pub(in crate::pass) const fn chunks(workers: usize) -> usize {
    workers * CHUNKS_PER_WORKER
}

/// Whether a single-domain direct/nearest Metal pass with `writes_predictions`
/// can fuse prediction and residual gridding in one GPU pass instead of
/// running `BlockPrediction` + `NativeResidualGrid`.
pub(in crate::pass) fn uses_direct_metal_predict_and_residual(
    domains: &[PassDomain<'_>],
    backend: BackendChoice,
    data_mode: bool,
    with_model: bool,
    writes_predictions: bool,
) -> bool {
    backend == BackendChoice::Metal
        && data_mode
        && with_model
        && writes_predictions
        && !native_residuals(domains, with_model)
        && matches!(domains, [domain] if domain.partition.owners() == 1)
}

/// Whether a single-domain Metal linear-cube residual pass without
/// `savemodel` can fuse its 2-plane forward gather directly into the residual
/// spread kernel, bypassing `BlockPrediction`, `NativeSource`, and
/// `DeviceNativeCells`.
pub(in crate::pass) fn uses_fused_linear_metal_residual(
    domains: &[PassDomain<'_>],
    backend: BackendChoice,
    data_mode: bool,
    with_model: bool,
    writes_predictions: bool,
    native_spacing_hz: f64,
) -> bool {
    backend == BackendChoice::Metal
        && data_mode
        && with_model
        && !writes_predictions
        && matches!(
            domains,
            [domain]
                if domain.operator.cf().normalisation() != KernelNormalisation::KernelSum
                    && !domain.operator.cf().pointing_ramp()
                    && domain.operator.cf().hermitian_symmetry() == HermitianSymmetry::Even
                    && domain.operator.basis().planes() < u32::from(LinearCubePair::UNUSED_PLANE)
                    && domain
                        .resampler
                        .supports_fused_linear_residual(native_spacing_hz)
        )
}

/// Return `None` when a wave satisfies every Phase 1
/// `MetalBackend::begin_direct_fill` gate so placement writes straight into
/// mapped ring slots without allocating `SampleBuffer` or `LinearCubePair`,
/// or `Some(reason)` naming the first gate that falls back to `SampleBuffer`.
#[allow(clippy::too_many_arguments)]
pub(in crate::pass) fn direct_fill_skip_reason(
    domains: &[PassDomain<'_>],
    backend: BackendChoice,
    modes: ModeSet,
    planes: u32,
    with_model: bool,
    native_residuals: bool,
    writes_predictions: bool,
    fused_linear_metal: bool,
    block: BlockShape,
) -> Option<&'static str> {
    if backend != BackendChoice::Metal {
        return Some("cpu_backend");
    }
    let [domain] = domains else {
        return Some("multi_domain");
    };
    if domain.partition.owners() != 1 {
        return Some("multi_owner");
    }
    if modes.weight {
        return Some("weight_mode");
    }
    if writes_predictions {
        return Some("writes_predictions");
    }
    if native_residuals {
        return Some("native_residuals");
    }
    if with_model && modes.psf {
        return Some("model_with_psf");
    }
    if !modes.data && !modes.psf {
        return Some("no_modes");
    }
    let cf = domain.operator.cf();
    let Some(key) = cf.uniform_key() else {
        return Some("non_uniform_cf");
    };
    if cf.grid_edge() != GridEdge::Whole {
        return Some("grid_edge");
    }
    if cf.hermitian_symmetry() != HermitianSymmetry::Even {
        return Some("hermitian_symmetry");
    }
    if cf.normalisation() != KernelNormalisation::UnitSum {
        return Some("normalisation");
    }
    let mueller = cf.mueller();
    if mueller.visibility_pols() > DIRECT_FILL_MAX_POLS
        || mueller.grid_pols() > DIRECT_FILL_MAX_POLS
    {
        return Some("pol_count");
    }
    let basis = domain.operator.basis();
    if (modes.data && basis.data_terms() == 0) || (modes.psf && basis.psf_terms() == 0) {
        return Some("zero_terms");
    }
    if (modes.data && basis.data_terms() > DIRECT_FILL_MAX_TERMS)
        || (modes.psf && basis.psf_terms() > DIRECT_FILL_MAX_TERMS)
    {
        return Some("term_count");
    }
    if modes.data && modes.psf {
        let unfused = cf.tap_id(key, TapUse::Grid(Mode::Data))
            != cf.tap_id(key, TapUse::Grid(Mode::Psf))
            || cf.adjoint_conjugates(key, Mode::Data, false)
                != cf.adjoint_conjugates(key, Mode::Psf, false)
            || cf.adjoint_conjugates(key, Mode::Data, true)
                != cf.adjoint_conjugates(key, Mode::Psf, true)
            || cf.pointing_origin_shift(key, false) != cf.pointing_origin_shift(key, true);
        if unfused {
            return Some("data_psf_unfused");
        }
    }
    if fused_linear_metal && basis.data_terms() != 1 {
        return Some("linear_multi_term");
    }
    if !fused_linear_metal {
        // Measure full-plane-equivalent accumulator bytes against
        // `DIRECT_FILL_MIN_ACC_BYTES` so half-plane `IQUV` passes such as
        // `3C75 #39` (`576^2 nterms=2 DATA`, `21.2 MiB` full-equiv vs `10.7 MiB`
        // half-plane) stay on `DirectRingFiller`, while smaller Stokes-I and
        // `300^2` passes (`< 16 MiB` full-equiv) remain on `SampleBuffer`.
        let grid_shape = domain.operator.geometry().grid_shape();
        let active_terms = usize::from(modes.data) * basis.data_terms()
            + usize::from(modes.psf) * basis.psf_terms();
        let acc_bytes = (grid_shape[0] as u64)
            .saturating_mul(grid_shape[1] as u64)
            .saturating_mul(mueller.grid_pols() as u64)
            .saturating_mul(active_terms as u64)
            .saturating_mul(planes.max(1) as u64)
            .saturating_mul(size_of::<Complex32>() as u64);
        if acc_bytes < DIRECT_FILL_MIN_ACC_BYTES {
            return Some("small_accumulator");
        }
    }
    let [hx, hy] = cf.max_half_support();
    let taps = (usize::from(hx) * 2 + 1) * (usize::from(hy) * 2 + 1);
    if taps > DIRECT_FILL_MAX_TAPS {
        return Some("support_gt_thread_taps");
    }
    let row = domain.resampler.samples_per_row(block.spectrum);
    if row == 0 {
        return Some("empty_row");
    }
    if row > DIRECT_FILL_MAX_SUB {
        return Some("row_gt_max_sub");
    }
    None
}

/// Conservative heap bytes held by `DirectFillScratch` and per-batch slice
/// descriptors for a single-owner direct-fill wave over `planes` planes.
pub(super) fn direct_fill_scratch_bytes(
    domain: &PassDomain<'_>,
    modes: ModeSet,
    planes: u32,
    workers: usize,
) -> u64 {
    const CHUNK_STATE_HEADER_BYTES: usize = 256;
    const BASE_SLACK_BYTES: usize = 1024;
    let [nx, ny] = domain.operator.geometry().grid_shape();
    let tiles_x = nx.div_ceil(FOLD_TILE_SIDE);
    let tiles_y = (ny + 1).div_ceil(FOLD_TILE_SIDE);
    let words_per_plane = (tiles_x * tiles_y).div_ceil(64);
    let planes_n = (planes as usize).max(1);
    let gpols = domain.operator.polarization().grid_pols();
    let basis = domain.operator.basis();
    let terms =
        usize::from(modes.data) * basis.data_terms() + usize::from(modes.psf) * basis.psf_terms();
    let num_blocks = planes_n * gpols * terms;
    let dirty_bytes = planes_n * (24 + words_per_plane * size_of::<u64>() + size_of::<u32>());
    let bounds_bytes = if num_blocks <= DENSE_BOUNDS_LIMIT {
        2 * num_blocks * size_of::<f32>()
    } else {
        2 * num_blocks * 32
    };
    let sumwt_bytes = num_blocks * size_of::<f64>();
    let per_state = dirty_bytes + bounds_bytes + sumwt_bytes;
    let cap_workers = workers.max(1).next_power_of_two();
    let vec_headers = cap_workers * (2 * size_of::<usize>() + CHUNK_STATE_HEADER_BYTES);
    (size_of::<DirectFillScratch>()
        + vec_headers
        + (workers.max(1) + 1) * per_state
        + BASE_SLACK_BYTES) as u64
}

/// Bytes a wave places with on `workers` workers over blocks of `block`,
/// gridding the weight image when `modes.weight`: its row chunks (or
/// [`DirectFillScratch`] when direct fill bypasses `SampleBuffer` and
/// `LinearCubePair`), their prediction ([`BlockPrediction::bytes`]) and, on
/// the CPU, each owner's clipped-support block ([`CpuBackend::clip_bytes`])
/// and, with a model, its batch when the pass forms residuals at native
/// channels: the residual values of a chunk's placements
/// ([`CpuBackend::batch_bytes`]). They grow with the source's block only up
/// to `placements` a chunk.
#[allow(clippy::too_many_arguments)]
pub(in crate::pass) fn chunk_bytes(
    domains: &[PassDomain<'_>],
    backend: BackendChoice,
    block: BlockShape,
    workers: usize,
    modes: ModeSet,
    planes: u32,
    with_model: bool,
    writes_predictions: bool,
    native_spacing_hz: f64,
    placements: usize,
) -> u64 {
    let count = chunks(workers);
    let direct_metal_savemodel = uses_direct_metal_predict_and_residual(
        domains,
        backend,
        modes.data,
        with_model,
        writes_predictions,
    );
    let fused_linear_metal = uses_fused_linear_metal_residual(
        domains,
        backend,
        modes.data,
        with_model,
        writes_predictions,
        native_spacing_hz,
    );
    let sourced = !direct_metal_savemodel
        && !fused_linear_metal
        && (native_residuals(domains, with_model) || (with_model && writes_predictions));
    let total_owners: u64 = domains
        .iter()
        .map(|domain| domain.partition.owners() as u64)
        .sum();
    let owner_records = total_owners * size_of::<super::Owner>() as u64;
    if direct_fill_skip_reason(
        domains,
        backend,
        modes,
        planes,
        with_model,
        sourced,
        writes_predictions,
        fused_linear_metal,
        block,
    )
    .is_none()
    {
        return owner_records + direct_fill_scratch_bytes(&domains[0], modes, planes, workers);
    }
    let shape = ChunkShape::new(
        domains,
        block,
        modes.weight,
        sourced,
        direct_metal_savemodel,
        fused_linear_metal,
        false,
        count,
        placements,
    );
    let owners = match backend {
        BackendChoice::Cpu if with_model && sourced => domains
            .iter()
            .map(|domain| domain.partition.owners())
            .sum::<usize>(),
        BackendChoice::Cpu | BackendChoice::Metal => 0,
    };
    let clips = match backend {
        BackendChoice::Cpu => domains
            .iter()
            .map(|domain| {
                domain.partition.owners() as u64
                    * CpuBackend::clip_bytes(domain.operator.cf(), domain.operator.precision())
            })
            .sum::<u64>(),
        BackendChoice::Metal => 0,
    };
    let owner_samples = match backend {
        BackendChoice::Cpu if with_model => domains
            .iter()
            .map(|domain| {
                domain.partition.owners() as u64
                    * CpuBackend::prediction_sample_bytes(
                        domain.operator.polarization().correlations().len(),
                        domain.operator.basis().data_terms(),
                    )
            })
            .sum::<u64>(),
        BackendChoice::Cpu | BackendChoice::Metal => 0,
    };
    let chunk_records = size_of::<Chunk>() as u64
        + shape.owners as u64
            * (size_of::<SampleBuffer>() + size_of::<Vec<LinearCubePair>>()) as u64;
    count as u64 * (shape.bytes() + chunk_records)
        + owner_records
        + clips
        + owner_samples
        + owners as u64 * CpuBackend::batch_bytes(shape.npol, shape.placements)
        + if sourced {
            BlockPrediction::bytes(
                domains
                    .iter()
                    .map(|domain| (domain.operator, domain.resampler)),
                backend,
                with_model,
                shape.prediction(count),
            ) + if with_model {
                BlockPrediction::record_bytes(
                    domains
                        .iter()
                        .map(|domain| (domain.operator, domain.resampler)),
                    backend,
                    count,
                )
            } else {
                0
            }
        } else {
            0
        }
}

/// Bytes the model at native cells of one block of `block` holds, which a
/// wave with a model forms for every row of the block: in host memory, or
/// on Metal in the device's.
pub(in crate::pass) const fn prediction_bytes(block: BlockShape) -> u64 {
    (block.rows * block.channels() * block.correlations * size_of::<Complex32>()) as u64
}
