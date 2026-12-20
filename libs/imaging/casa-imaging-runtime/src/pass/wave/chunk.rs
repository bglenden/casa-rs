// SPDX-License-Identifier: LGPL-3.0-or-later
//! Row chunk allocation, shape bounds, and memory accounting for a major-cycle
//! wave.

use std::ops::Range;

use casa_imaging_operator::{CpuBackend, SampleBuffer};
use num_complex::Complex32;

use super::CHUNKS_PER_WORKER;
use crate::pass::prediction::{BlockPrediction, PredictionShape};
use crate::pass::{
    BackendChoice, BlockShape, PassDomain, chunk_placements, chunk_rows, native_residuals,
};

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
    /// Whether any row placed into this chunk had partially flagged
    /// correlations (some correlations flagged, others unflagged), which
    /// requires masking flagged entries in host predictions before writing.
    pub(super) has_partial_flags: bool,
    /// Block row indices in this chunk whose unflagged channel count exceeded
    /// placed gridding samples (partial-pol flags, zero-weight unflagged
    /// channels, or off-grid channels) during single-pass Metal `savemodel`.
    pub(super) missed_rows: Vec<usize>,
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
    /// Grid rows of the region-partitioned domain with the most: the
    /// length of the chunk's work histogram ([`Chunk::row_work`]).
    pub(super) grid_rows: usize,
}

impl ChunkShape {
    /// The chunk of `chunks` chunks over blocks of `block`, each taking at
    /// most `placements` placements before the owner scaling of
    /// [`chunk_placements`].
    pub(super) fn new(
        domains: &[PassDomain<'_>],
        block: BlockShape,
        weight: bool,
        sourced: bool,
        direct_cell_indices: bool,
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
        let rows = chunk_rows(
            row,
            block.rows,
            chunks,
            chunk_placements(placements, owners),
        );
        Self {
            row,
            rows,
            placements: rows * row,
            npol: block.correlations,
            channels: block.channels(),
            cells: block.channels() * block.correlations,
            owners,
            weight,
            sourced,
            direct_cell_indices,
            grid_rows: domains
                .iter()
                .filter(|domain| domain.partition.splits_rows())
                .map(|domain| domain.operator.geometry().grid_shape()[1])
                .max()
                .unwrap_or(0),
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

    /// Bytes a chunk of this shape holds: each owner's and the weight
    /// owner's placements, its cell-index buffer (when active), and its work
    /// histogram.
    pub(super) const fn bytes(self) -> u64 {
        self.owners as u64 * self.buffer_bytes(self.placements)
            + SampleBuffer::bytes(self.npol, self.weight_placements())
            + (self.cell_index_placements() * size_of::<u32>()) as u64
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
            has_partial_flags: false,
            missed_rows: Vec::new(),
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

/// Bytes a wave places with on `workers` workers over blocks of `block`,
/// gridding the weight image when `weight`: its row chunks, their
/// prediction ([`BlockPrediction::bytes`]) and, on the CPU, each owner's
/// clipped-support block ([`CpuBackend::clip_bytes`]) and, with a model,
/// its batch when the pass forms residuals at native channels: the residual
/// values of a chunk's placements ([`CpuBackend::batch_bytes`]).
/// They grow with the source's block only up to `placements` a chunk.
#[allow(clippy::too_many_arguments)]
pub(in crate::pass) fn chunk_bytes(
    domains: &[PassDomain<'_>],
    backend: BackendChoice,
    block: BlockShape,
    workers: usize,
    data_mode: bool,
    weight: bool,
    with_model: bool,
    writes_predictions: bool,
    placements: usize,
) -> u64 {
    let count = chunks(workers);
    let direct_metal_savemodel = uses_direct_metal_predict_and_residual(
        domains,
        backend,
        data_mode,
        with_model,
        writes_predictions,
    );
    let sourced = !direct_metal_savemodel
        && (native_residuals(domains, with_model) || (with_model && writes_predictions));
    let shape = ChunkShape::new(
        domains,
        block,
        weight,
        sourced,
        direct_metal_savemodel,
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
    let total_owners: u64 = domains
        .iter()
        .map(|domain| domain.partition.owners() as u64)
        .sum();
    let owner_records = total_owners * size_of::<super::Owner>() as u64;
    let chunk_records =
        size_of::<Chunk>() as u64 + shape.owners as u64 * size_of::<SampleBuffer>() as u64;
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
            )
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
