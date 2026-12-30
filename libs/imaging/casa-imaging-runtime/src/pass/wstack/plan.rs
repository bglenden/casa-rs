// SPDX-License-Identifier: LGPL-3.0-or-later
//! Residency planning and [`OwnerBytes`] admission accounting for widefield
//! improved W-stacking (`wgridder`).

use casa_imaging_operator::{
    DeviceAccounting, GridPrecision, ModeSet, SampleBuffer, WStackPlan, WStackSampleStore,
};
use num_complex::Complex32;

use crate::OwnerBytes;

use super::super::{
    BackendChoice, BlockShape, CHUNK_PLACEMENTS, CompactBlockLayout, NativeBlock, STREAM_SLOTS,
    chunk_rows,
};

/// Minimum chunk size in samples for bounded streaming fallback mode.
pub(super) const MIN_STREAMING_CHUNK_SAMPLES: usize = 65_536;

/// Row chunks per worker while placing native blocks into
/// [`casa_imaging_operator::WStackStoreBuilder`].
pub(super) const INGEST_CHUNKS_PER_WORKER: usize = 4;

/// How a W-stacking pass holds its `(i0_w, uv_tile)` visibility sample store.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WStackResidency {
    /// Keep the full sorted [`WStackSampleStore`] resident across major cycles
    /// (zero MeasurementSet I/O and zero row placement on major cycles `2..=N`).
    Resident {
        /// Upper-bound sample count used to size `store_bytes`.
        max_samples: usize,
        /// Admitted upper-bound bytes for the resident sample store.
        store_bytes: u64,
    },
    /// Bounded streaming fallback when the full store exceeds available memory:
    /// ingest and process at most `chunk_samples` samples at a time, linearly
    /// summing [`casa_imaging_operator::NormalImages`] across chunks.
    StreamingChunks {
        /// Maximum admitted samples per streaming chunk.
        chunk_samples: usize,
        /// Admitted bytes for one chunk store.
        chunk_bytes: u64,
    },
}

/// Persistent resident state carried across major cycles of one widefield
/// W-stacking run.
pub struct WStackStoreState {
    /// Sorted visibility store (`None` until populated on the first pass or
    /// when running in [`WStackResidency::StreamingChunks`] mode).
    pub store: Option<WStackSampleStore>,
    /// Whether `store` includes zero-weight entries for partially-flagged /
    /// zero-weight channels so `savemodel` maps 1-to-1 via sequential cursor.
    pub includes_prediction_only: bool,
    /// Total samples ingested on the initial traversal (reported on reuse).
    pub samples: u64,
    /// Total source blocks consumed on the initial traversal.
    pub blocks: u64,
}

impl WStackStoreState {
    /// Create an empty state prior to the initial major-cycle pass.
    #[must_use]
    pub const fn empty(includes_prediction_only: bool) -> Self {
        Self {
            store: None,
            includes_prediction_only,
            samples: 0,
            blocks: 0,
        }
    }

    /// Exact heap bytes currently retained by the resident store (`0` if empty).
    #[must_use]
    pub fn resident_bytes(&self) -> u64 {
        self.store
            .as_ref()
            .map_or(0, WStackSampleStore::resident_bytes)
    }
}

/// Peak streaming 1-layer working-set bytes for `plan` and `modes` on `backend`.
#[must_use]
pub fn wstack_layer_working_bytes(
    plan: &WStackPlan,
    modes: ModeSet,
    precision: GridPrecision,
    backend: BackendChoice,
    accounting: Option<&dyn DeviceAccounting>,
) -> u64 {
    if backend == BackendChoice::Metal
        && let Some(device) = accounting.filter(|d| d.is_available())
    {
        return device.wstack_layer_bytes(plan, modes);
    }
    plan.cpu_layer_bytes(modes, precision)
}

/// Conservative placement-chunk scratch bytes held while ingesting blocks into
/// [`casa_imaging_operator::WStackStoreBuilder`].
#[must_use]
pub fn wstack_ingest_scratch_bytes(block: BlockShape, workers: usize) -> u64 {
    let chunks = workers.max(1) * INGEST_CHUNKS_PER_WORKER;
    let row = block.channels().max(1);
    let placements = chunk_rows(row, block.rows, chunks, CHUNK_PLACEMENTS) * row;
    (chunks as u64) * SampleBuffer::bytes(block.correlations.max(1), placements)
}

/// Upper-bound resident bytes for a [`WStackSampleStore`] holding up to
/// `samples` samples under `plan`.
#[must_use]
pub fn wstack_store_estimated_bytes(plan: &WStackPlan, samples: usize) -> u64 {
    WStackSampleStore::estimated_bytes(samples, plan.n_buckets(), plan.polarization().grid_pols())
        .saturating_add(plan.resident_bytes())
}

/// Maximum buffered [`super::super::NativeBlock`]s held in `pending_blocks`
/// during one fused streaming-and-writeback chunk of up to `chunk_samples`
/// samples.
#[must_use]
pub(super) fn max_pending_blocks(layout: CompactBlockLayout, chunk_samples: usize) -> usize {
    let block_samples = layout
        .shape
        .rows
        .saturating_mul(layout.shape.channels())
        .max(1);
    chunk_samples.div_ceil(block_samples).max(1)
}

/// Upper-bound write-back provenance queue costs for one traversal.
///
/// The visibility source supplies the per-block and per-partition heap costs
/// before collapsing them into a scalar so W-stacking chunk sizing and
/// admission use the same pending-block bound.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WStackWriteQueue {
    /// Size in bytes of one queued ring-buffer slot (`size_of::<Delivered>()`).
    pub entry_slot_bytes: u64,
    /// Owned heap bytes held per queued block provenance record.
    pub block_bytes: u64,
    /// Total owned heap bytes held across all partition-transition entries in
    /// one traversal (including empty partitions).
    pub partition_bytes: u64,
    /// Maximum partition-transition entries queued in one traversal.
    pub partition_count: usize,
}

impl WStackWriteQueue {
    /// Heap bytes for a `VecDeque` holding up to `pending_blocks` block
    /// provenance records plus all partition transitions (rounded to its
    /// power-of-two ring capacity).
    #[must_use]
    pub fn bytes(self, pending_blocks: usize) -> u64 {
        let entries = pending_blocks.saturating_add(self.partition_count);
        let slots = if entries == 0 {
            0
        } else {
            entries
                .checked_next_power_of_two()
                .map_or(u64::MAX, |n| n as u64)
        };
        slots
            .saturating_mul(self.entry_slot_bytes)
            .saturating_add((pending_blocks as u64).saturating_mul(self.block_bytes))
            .saturating_add(self.partition_bytes)
    }
}

/// Heap bytes of the single-block unshifted prediction output buffer.
#[must_use]
pub const fn wstack_write_values_bytes(layout: CompactBlockLayout) -> u64 {
    (layout.shape.rows as u64)
        .saturating_mul(layout.shape.channels() as u64)
        .saturating_mul(layout.shape.correlations as u64)
        .saturating_mul(size_of::<Complex32>() as u64)
}

/// Upper-bound heap bytes held by `pending_blocks` (including vector headers)
/// plus the single-block unshifted prediction output buffer during one fused
/// streaming-and-writeback or fresh chunked prediction pass
/// (`writes && with_model && !store_already_reserved`).
#[must_use]
pub fn wstack_write_chunk_block_bytes(layout: CompactBlockLayout, chunk_samples: usize) -> u64 {
    let blocks = max_pending_blocks(layout, chunk_samples) as u64;
    let per_block = layout
        .bytes()
        .saturating_add(size_of::<NativeBlock>() as u64);
    blocks
        .saturating_mul(per_block)
        .saturating_add(wstack_write_values_bytes(layout))
}

/// Binary-search the largest `chunk_samples` in `[min_cap, max_cap]` whose
/// exact [`wstack_pass_owners`] total fits inside `available_bytes`.
#[allow(clippy::too_many_arguments)]
fn largest_fitting_chunk(
    plan: &WStackPlan,
    min_cap: usize,
    max_cap: usize,
    available_bytes: u64,
    modes: ModeSet,
    with_model: bool,
    writes_inline_blocks: bool,
    write_queue: Option<WStackWriteQueue>,
    precision: GridPrecision,
    backend: BackendChoice,
    accounting: Option<&dyn DeviceAccounting>,
    block_layout: CompactBlockLayout,
    workers: usize,
) -> usize {
    let fits = |samples: usize| {
        let residency = WStackResidency::StreamingChunks {
            chunk_samples: samples,
            chunk_bytes: wstack_store_estimated_bytes(plan, samples),
        };
        wstack_pass_owners(
            plan,
            residency,
            false,
            modes,
            with_model,
            writes_inline_blocks,
            write_queue,
            precision,
            backend,
            accounting,
            block_layout,
            workers,
        )
        .total()
            <= available_bytes
    };
    if max_cap <= min_cap || !fits(min_cap) {
        return min_cap;
    }
    if fits(max_cap) {
        return max_cap;
    }
    let mut lo = min_cap;
    let mut hi = max_cap;
    while lo + 1 < hi {
        let mid = lo + (hi - lo) / 2;
        if fits(mid) {
            lo = mid;
        } else {
            hi = mid;
        }
    }
    lo
}

/// Choose [`WStackResidency::Resident`] if the full sample store plus 1-layer
/// working set and predictions fit inside `available_bytes` (and no inline
/// block buffering is needed), or [`WStackResidency::StreamingChunks`] bounded
/// to fit `available_bytes`.
///
/// When `writes_inline_blocks` is true (an uncached final pass or mandatory
/// fresh prediction writing model visibilities in a single `source.begin`
/// traversal), the pass always returns [`WStackResidency::StreamingChunks`]
/// whose chunk cap accounts for the buffered `pending_blocks` (with vector
/// headers), provenance queue (`write_queue`), and output buffer alongside the
/// chunk store and prediction vector.
#[must_use]
#[allow(clippy::too_many_arguments)]
pub fn plan_wstack_residency(
    plan: &WStackPlan,
    max_samples: usize,
    available_bytes: u64,
    modes: ModeSet,
    with_model: bool,
    writes_inline_blocks: bool,
    write_queue: Option<WStackWriteQueue>,
    precision: GridPrecision,
    backend: BackendChoice,
    accounting: Option<&dyn DeviceAccounting>,
    block_layout: CompactBlockLayout,
    workers: usize,
) -> WStackResidency {
    let block = block_layout.shape;
    let single_cap = max_samples.max(1);
    if writes_inline_blocks {
        let block_samples = block.rows.saturating_mul(block.channels()).max(1);
        let min_cap = MIN_STREAMING_CHUNK_SAMPLES
            .max(block_samples)
            .min(single_cap);
        let chunk_samples = if max_samples == 0 {
            single_cap
        } else {
            largest_fitting_chunk(
                plan,
                min_cap,
                single_cap,
                available_bytes,
                modes,
                with_model,
                true,
                write_queue,
                precision,
                backend,
                accounting,
                block_layout,
                workers,
            )
        };
        let chunk_bytes = wstack_store_estimated_bytes(plan, chunk_samples);
        return WStackResidency::StreamingChunks {
            chunk_samples,
            chunk_bytes,
        };
    }

    let store_bytes = wstack_store_estimated_bytes(plan, max_samples);
    let resident = WStackResidency::Resident {
        max_samples,
        store_bytes,
    };
    let full_need = wstack_pass_owners(
        plan,
        resident,
        false,
        modes,
        with_model,
        false,
        write_queue,
        precision,
        backend,
        accounting,
        block_layout,
        workers,
    )
    .total();
    if max_samples == 0 || full_need <= available_bytes {
        return resident;
    }

    let min_cap = MIN_STREAMING_CHUNK_SAMPLES.min(single_cap);
    let chunk_samples = largest_fitting_chunk(
        plan,
        min_cap,
        single_cap,
        available_bytes,
        modes,
        with_model,
        false,
        write_queue,
        precision,
        backend,
        accounting,
        block_layout,
        workers,
    );
    let chunk_bytes = wstack_store_estimated_bytes(plan, chunk_samples);
    WStackResidency::StreamingChunks {
        chunk_samples,
        chunk_bytes,
    }
}

/// Exact [`OwnerBytes`] demand of one W-stacking pass for `residency`.
#[must_use]
#[allow(clippy::too_many_arguments)]
pub fn wstack_pass_owners(
    plan: &WStackPlan,
    residency: WStackResidency,
    store_already_reserved: bool,
    modes: ModeSet,
    with_model: bool,
    writes_inline_blocks: bool,
    write_queue: Option<WStackWriteQueue>,
    precision: GridPrecision,
    backend: BackendChoice,
    accounting: Option<&dyn DeviceAccounting>,
    block_layout: CompactBlockLayout,
    workers: usize,
) -> OwnerBytes {
    let block = block_layout.shape;
    let layer = wstack_layer_working_bytes(plan, modes, precision, backend, accounting);
    let ingest = if store_already_reserved {
        0
    } else {
        wstack_ingest_scratch_bytes(block, workers)
    };
    let (store_extra, active_samples) = match residency {
        WStackResidency::Resident {
            max_samples,
            store_bytes,
        } => (
            if store_already_reserved {
                0
            } else {
                store_bytes
            },
            max_samples,
        ),
        WStackResidency::StreamingChunks {
            chunk_samples,
            chunk_bytes,
        } => (chunk_bytes, chunk_samples),
    };
    let pred = if with_model {
        plan.predicted_bytes(active_samples)
    } else {
        0
    };
    let write_blocks = if writes_inline_blocks {
        let pending = max_pending_blocks(block_layout, active_samples);
        wstack_write_chunk_block_bytes(block_layout, active_samples)
            .saturating_add(write_queue.map_or(0, |q| q.bytes(pending)))
    } else if let Some(q) = write_queue {
        wstack_write_values_bytes(block_layout).saturating_add(q.bytes(STREAM_SLOTS + 1))
    } else {
        0
    };
    OwnerBytes {
        grids: layer,
        visibilities: store_extra
            .saturating_add(pred)
            .saturating_add(write_blocks),
        scratch: ingest,
        ..OwnerBytes::default()
    }
}
