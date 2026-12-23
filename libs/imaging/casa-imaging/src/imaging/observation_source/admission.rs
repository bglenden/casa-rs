// SPDX-License-Identifier: LGPL-3.0-or-later
//! The batch route's memory: how many times each partition's batches hold,
//! and the charge of everything the source and the passes' blocks hold,
//! admitted before the run opens the source.

use std::sync::Arc;

use casa_imaging_model::{
    CompiledProblem, GeometryPlan, MsColumnKind, SpectralKernel, WeightColumn,
};
use casa_imaging_runtime::pass::{
    BlockShape, CompactBlockLayout, CompactBlockPayload, DomainProjection, NativeRowHeader,
    OVERLAPPED_BLOCKS, RowSamples, chunk_bytes_per_row, source_block_bytes_for_layout,
};
use casa_imaging_runtime::{
    Admitted, BOOTSTRAP_SOURCE_BYTES, Demand, HostResources, ResourcePolicy, admit_owned,
    free_memory, row_layout,
};
use casa_observation::{AccessRequest, Observation, PartitionEstimate};
use num_complex::Complex32;

use super::cache::CACHE_ENTRIES_OVERHEAD;
use super::pack::PackScratch;
use super::requests;
use super::selection::PartitionSelection;
use super::survey;
use crate::imaging::ImagingError;

/// An upper bound of the bytes the survey's conversion table holds per
/// (time, field) it converts at: its key, its factor and the table's share.
const SURVEY_ENTRY_BYTES: usize = 64;

/// The bytes a survey batch holds beyond one time, when one time holds
/// less: the survey reads no payload, so its batches stay small.
const SURVEY_BATCH_BYTES: usize = 1 << 18;

/// Minimum headroom required before admitting a bounded partial-traversal cache.
const MIN_PARTIAL_CACHE_BYTES: u64 = 256 << 20;

/// Planned visibility-block cache parameters deferred until worker selection
/// reports post-worker spare memory.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct CachePlan {
    /// Conservative upper bound on a full traversal in compact form (`0` when disabled).
    pub(crate) estimated_bytes: u64,
    /// Whether bounded partial-prefix caching is safe for the route's geometry.
    pub(crate) partial_allowed: bool,
    /// Reserved bytes per partial cache entry for its `field_rows` resume vector.
    pub(crate) max_resume_bytes: usize,
}

/// How the batch route's traversals divide each partition: whole times
/// per batch, and the most samples one batch holds.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Batching {
    /// Per store, per selected partition.
    times_per_batch: Vec<Vec<usize>>,
    block_layout: CompactBlockLayout,
    survey_bytes: usize,
    decode_lanes: usize,
    cache_plan: CachePlan,
}

impl Batching {
    /// Whole times each batch of selected partition `index` of store
    /// `store` holds.
    pub(super) fn times_per_batch(&self, store: usize, index: usize) -> usize {
        self.times_per_batch[store][index]
    }

    /// Exact compact allocation layout admitted for this route's streaming
    /// blocks.
    pub(super) fn block_layout(&self) -> CompactBlockLayout {
        self.block_layout
    }

    /// The most bytes one batch of the payload-free survey and its decode
    /// scratch hold, in buffers of the survey's own: at least one time of
    /// every partition.
    pub(super) fn survey_bytes(&self) -> usize {
        self.survey_bytes
    }

    /// Admitted parallel chunk-decode lanes per batch for MSv4 observations.
    pub(crate) fn decode_lanes(&self) -> usize {
        self.decode_lanes
    }

    /// Planned visibility-block cache parameters admitted after worker selection.
    pub(crate) fn cache_plan(&self) -> CachePlan {
        self.cache_plan
    }
}

/// One store whose batches are admitted: its observation, selection,
/// compiled geometry, and the bytes its pointing answers may hold.
pub(crate) struct StoreBatches<'a> {
    pub(crate) observation: &'a dyn Observation,
    pub(crate) selection: &'a PartitionSelection,
    pub(crate) plan: &'a GeometryPlan,
    pub(crate) pointing_budget: usize,
}

/// One selected partition's traversal of its whole selection, from its
/// estimate.
struct PartitionCost {
    /// Bytes one time holds in a batch and the cursor's scratch.
    held_per_time: usize,
    /// Bytes one time of its survey holds.
    survey_per_time: usize,
    /// The table layer's largest transient allocation in either traversal.
    io_staging_bytes: usize,
    /// Marginal transient staging memory per extra parallel chunk-decode lane.
    decode_lane_bytes: usize,
    /// Natural time-chunk period of the store (`1` for row-based MSv2).
    natural_times: usize,
    baselines: usize,
    /// Native channels a batch delivers: its selected channels' span.
    channels: usize,
    /// Times the traversal delivers.
    times: usize,
    /// Fraction of grid cells without a physical row (`0.0` when dense).
    padded_fraction: f64,
}

/// `observation`'s estimate of `request`'s one partition.
fn estimate(
    observation: &dyn Observation,
    request: &AccessRequest,
) -> Result<PartitionEstimate, ImagingError> {
    observation
        .estimate(request)
        .map_err(|error| ImagingError::Observation(Box::new(error)))?
        .partitions
        .into_iter()
        .next()
        .ok_or(ImagingError::Unsupported {
            reason: "an estimate without its partition",
        })
}

/// The cost of each of `store`'s selected partitions.
fn partition_costs(store: &StoreBatches<'_>) -> Result<Vec<PartitionCost>, ImagingError> {
    let StoreBatches {
        observation,
        selection,
        plan,
        ..
    } = *store;
    selection
        .partitions
        .iter()
        .map(|partition| {
            let entry = observation.catalogue().partition(partition.id);
            let prediction = partition
                .prediction_channels
                .as_deref()
                .filter(|channels| !channels.is_empty())
                .unwrap_or(&partition.channels);
            let first = (partition.channels[0].min(prediction[0])) as usize;
            let last = (*partition.channels.last().expect("a selected channel"))
                .max(*prediction.last().expect("a selected channel"))
                as usize;
            let payload = estimate(
                observation,
                &requests::payload(
                    (selection, plan),
                    entry,
                    partition,
                    first..last + 1,
                    true,
                    usize::MAX,
                ),
            )?;
            let survey = estimate(
                observation,
                &requests::survey((selection, plan), entry, partition, usize::MAX),
            )?;
            Ok(PartitionCost {
                held_per_time: payload.held_bytes_per_time(),
                survey_per_time: survey.held_bytes_per_time(),
                io_staging_bytes: payload.io_staging_bytes.max(survey.io_staging_bytes),
                decode_lane_bytes: payload.decode_lane_bytes.max(survey.decode_lane_bytes),
                natural_times: payload.natural_blocks.times.max(1),
                baselines: payload.baselines.max(1),
                channels: last + 1 - first,
                times: payload.times,
                padded_fraction: payload.padded_fraction,
            })
        })
        .collect()
}

/// The batches of every store of `stores` for `problem`, and the admitted
/// charge of what the source holds for them beside the passes' blocks.
///
/// The batches hold at least one time of each partition, and grow beyond
/// one time by at most the bootstrap budget ([`BOOTSTRAP_SOURCE_BYTES`])
/// or the source's share of a quarter of what `policy` leaves free on
/// `host`, shared with the passes' per-row storage in proportion to their
/// bytes per sample. They
/// hold at most one part in [`OVERLAPPED_BLOCKS`] of a partition's selected
/// times, so a pass streams in several batches and reads the next while it
/// grids one. A row of [`row_layout`] produces at most `row` samples. The
/// source reads one store at a time into the same buffers, so the charge
/// holds the largest batch's buffers and geometry over every store; each
/// store's plan keeps its parallactic cache at every selected (time, field)
/// and its selection its predicates, and the source keeps each store's
/// pointing answers within its `pointing_budget` bytes when its geometry
/// reads pointing; with the survey's buffers and conversions, and the
/// passes' blocks. The run keeps the charge while the source is open. What
/// opening the stores holds is the caller's to charge.
///
/// # Errors
///
/// When an estimate fails, or the charge does not fit the policy.
pub(crate) fn admit_batches(
    problem: &CompiledProblem,
    stores: &[StoreBatches<'_>],
    row: RowSamples,
    (host, policy): (&HostResources, &ResourcePolicy),
) -> Result<Admitted<Batching>, ImagingError> {
    let store_costs = stores
        .iter()
        .map(partition_costs)
        .collect::<Result<Vec<_>, ImagingError>>()?;
    let costs = store_costs.iter().flatten().collect::<Vec<_>>();
    let layout = row_layout(problem);
    // Per sample: the batch's share and the cursor's scratch, its
    // geometry, and the flag that keeps it.
    let geometry_per_row = stores
        .iter()
        .map(|store| store.plan.geometry_bytes(1, 0, 0))
        .max()
        .unwrap_or(0);
    let source_per_row = costs
        .iter()
        .map(|cost| cost.held_per_time.div_ceil(cost.baselines))
        .max()
        .unwrap_or(0)
        + geometry_per_row
        + 1;
    let (channel_constant_weights, separate_prediction_flags) = block_layout_flags(problem, stores);
    let min_baselines = costs
        .iter()
        .map(|cost| cost.baselines)
        .min()
        .unwrap_or(1)
        .max(1);
    let passes_for = |rows: usize, max_spectra: usize| {
        source_block_bytes_for_layout(CompactBlockLayout {
            shape: BlockShape { rows, ..layout },
            max_spectra,
            channel_constant_weights,
            separate_prediction_flags,
        })
    };
    let workers = policy.cores(host).streaming_workers;
    let minimum_rows = costs.iter().map(|cost| cost.baselines).max().unwrap_or(1);
    let passes_per_row = (passes_for(minimum_rows, minimum_rows.div_ceil(min_baselines))
        - passes_for(0, 0))
    .div_ceil(minimum_rows as u64)
        + chunk_bytes_per_row(layout, row, workers);
    let io_staging_bytes = costs
        .iter()
        .map(|cost| cost.io_staging_bytes)
        .max()
        .unwrap_or(0);
    let minimum = (minimum_rows as u64 * (source_per_row as u64 + passes_per_row))
        .saturating_add(io_staging_bytes as u64);
    let free = free_memory(host, policy);
    let quarter = free.saturating_sub(minimum) / 4;
    let share = u128::from(source_per_row as u64) * u128::from(quarter)
        / u128::from((source_per_row as u64 + passes_per_row).max(1));
    let growth = BOOTSTRAP_SOURCE_BYTES.min(usize::try_from(share).unwrap_or(usize::MAX));
    let target = (minimum_rows * source_per_row + growth) / source_per_row.max(1);
    // A batch holds at most one part in OVERLAPPED_BLOCKS of its
    // partition's selected times, and at least one time. For MSv4 chunked
    // stores, align down to whole time chunks when at least one chunk fits
    // so adjacent batches do not straddle chunks.
    let times_per_batch = store_costs
        .iter()
        .map(|costs| {
            costs
                .iter()
                .map(|cost| {
                    let raw = (target / cost.baselines)
                        .min(cost.times.div_ceil(OVERLAPPED_BLOCKS))
                        .max(1);
                    align_times_per_batch(raw, cost.natural_times, cost.decode_lane_bytes)
                })
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    let batches = costs
        .iter()
        .copied()
        .zip(times_per_batch.iter().flatten().copied())
        .collect::<Vec<_>>();
    let rows = batches
        .iter()
        .map(|(cost, times)| times * cost.baselines)
        .max()
        .unwrap_or(0);
    let longest = batches.iter().map(|(_, times)| *times).max().unwrap_or(0);
    let widest = costs.iter().map(|cost| cost.channels).max().unwrap_or(0);
    let buffers = batches
        .iter()
        .map(|(cost, times)| times * cost.held_per_time)
        .max()
        .unwrap_or(0);
    let survey_bytes = costs
        .iter()
        .map(|cost| cost.survey_per_time)
        .max()
        .unwrap_or(0)
        .max(SURVEY_BATCH_BYTES);
    let linear = problem.science().spectral().sampling().kernel() == SpectralKernel::Linear;
    let (keys, kept, pointing, max_fields) = retained_store_state(stores, &store_costs, linear);
    let geometry = stores
        .iter()
        .map(|store| store.plan.geometry_bytes(rows, longest, widest))
        .max()
        .unwrap_or(0);
    let base_source = (buffers
        + geometry
        + rows
        + kept
        + pointing
        + survey_bytes
        + keys * SURVEY_ENTRY_BYTES
        + PackScratch::bound(layout))
    .saturating_add(io_staging_bytes);
    let lane_bytes = costs
        .iter()
        .map(|cost| cost.decode_lane_bytes)
        .max()
        .unwrap_or(0);
    let max_chunks = batches
        .iter()
        .filter(|(cost, _)| cost.decode_lane_bytes > 0)
        .map(|(cost, times)| max_chunks_in_batch(*times, cost.natural_times, cost.times))
        .max()
        .unwrap_or(1);
    let block_layout = CompactBlockLayout {
        shape: BlockShape { rows, ..layout },
        max_spectra: if rows == 0 {
            0
        } else {
            longest.min(rows).max(1)
        },
        channel_constant_weights,
        separate_prediction_flags,
    };
    let pass_bytes = source_block_bytes_for_layout(block_layout);
    let remaining = free.saturating_sub((base_source as u64).saturating_add(pass_bytes));
    let (decode_lanes, extra_decode_staging) =
        select_decode_lanes(lane_bytes, workers, max_chunks, quarter, remaining);
    let estimated_cache_bytes = estimate_cache_bytes(problem, stores, &batches, layout.domains);
    let max_resume_bytes = max_fields.saturating_mul(size_of::<u64>());
    // AW projection carries mutable epoch state across batches of a partition.
    let partial_allowed = !stores.iter().any(|store| store.plan.reads_aw_pointing());
    let cache_plan = CachePlan {
        estimated_bytes: estimated_cache_bytes,
        partial_allowed,
        max_resume_bytes,
    };
    let source = base_source.saturating_add(extra_decode_staging);
    tracing::info!(
        rows_per_block = rows,
        source_bytes = source,
        pass_bytes,
        pointing_bytes = pointing,
        survey_bytes,
        io_staging_bytes,
        decode_lane_bytes = lane_bytes,
        max_decode_chunks = max_chunks,
        decode_lanes,
        extra_decode_staging,
        estimated_cache_bytes,
        partial_cache_allowed = partial_allowed,
        "observation-batch source plan"
    );
    let memory = (source as u64).saturating_add(pass_bytes);
    let reservation = admit_owned(
        host,
        policy,
        &Demand {
            phase: "observation-batch source",
            memory,
        },
        0,
        casa_imaging_runtime::OwnerBytes {
            visibilities: source as u64,
            scratch: memory - source as u64,
            ..Default::default()
        },
    )?;
    #[cfg(test)]
    super::aggregation_probe::record_grant(reservation.memory(), rows, &times_per_batch);
    Ok(Admitted {
        value: Batching {
            times_per_batch,
            block_layout,
            survey_bytes,
            decode_lanes,
            cache_plan,
        },
        reservation,
    })
}

fn block_layout_flags(problem: &CompiledProblem, stores: &[StoreBatches<'_>]) -> (bool, bool) {
    let channel_constant_weights = !stores.is_empty()
        && (0..stores.len()).all(|store_index| {
            problem
                .observation()
                .sources()
                .get(store_index)
                .is_some_and(|src| src.columns().weights() == WeightColumn::Weight)
        });
    let separate_prediction_flags = stores.iter().any(|store| {
        store
            .selection
            .partitions
            .iter()
            .any(|partition| partition.prediction_channels.is_some())
    });
    (channel_constant_weights, separate_prediction_flags)
}

fn retained_store_state(
    stores: &[StoreBatches<'_>],
    store_costs: &[Vec<PartitionCost>],
    linear: bool,
) -> (usize, usize, usize, usize) {
    let (mut keys, mut kept, mut pointing, mut max_fields) = (0, 0, 0, 0);
    for (store, costs) in stores.iter().zip(store_costs) {
        let store_keys = costs.iter().map(|cost| cost.times).sum::<usize>();
        keys += store_keys;
        max_fields = max_fields.max(store.observation.catalogue().fields.len());
        kept += store.plan.cache_bound(store_keys)
            + store.selection.predicate_bytes()
            + survey::retained_bytes(store.selection, linear);
        if store.plan.reads_pointing() {
            pointing += store.pointing_budget;
        }
    }
    kept += max_fields * size_of::<u64>();
    (keys, kept, pointing, max_fields)
}

fn align_times_per_batch(raw: usize, natural_times: usize, decode_lane_bytes: usize) -> usize {
    if decode_lane_bytes > 0 && natural_times > 1 && raw >= natural_times {
        (raw / natural_times) * natural_times
    } else {
        raw
    }
}

fn max_chunks_in_batch(times_per_batch: usize, natural_times: usize, total_times: usize) -> usize {
    let t = times_per_batch.min(total_times);
    if t <= 1 {
        return t.max(1);
    }
    let chunk = natural_times.max(1);
    if chunk == 1 {
        return t;
    }
    ((t - 2) / chunk + 2).min(total_times)
}

fn select_decode_lanes(
    lane_bytes: usize,
    workers: usize,
    max_chunks: usize,
    quarter: u64,
    remaining: u64,
) -> (usize, usize) {
    let max_lanes = workers.min(max_chunks);
    if lane_bytes == 0 || max_lanes <= 1 {
        return (1, 0);
    }
    let extra_budget = usize::try_from(quarter.min(remaining)).unwrap_or(usize::MAX);
    let extra_lanes = (extra_budget / lane_bytes).min(max_lanes - 1);
    (1 + extra_lanes, extra_lanes.saturating_mul(lane_bytes))
}

fn write_set_conflicts_with_stores(problem: &CompiledProblem, stores: &[StoreBatches<'_>]) -> bool {
    let writes = problem
        .observation_transaction()
        .write_set()
        .visibility_columns();
    let writes_model = writes
        .iter()
        .any(|entry| entry.column() == MsColumnKind::ModelData);
    let writes_corrected = writes
        .iter()
        .any(|entry| entry.column() == MsColumnKind::CorrectedData);
    stores.iter().any(|store| {
        let group = store.selection.data_group.as_str();
        (super::group_is_model(group) && writes_model)
            || (super::group_is_corrected(group) && writes_corrected)
    })
}

fn estimate_cache_bytes(
    problem: &CompiledProblem,
    stores: &[StoreBatches<'_>],
    batches: &[(&PartitionCost, usize)],
    domains: usize,
) -> u64 {
    let controls = problem.reconstruction().controls();
    if controls.max_minor_iterations() == 0
        || matches!(controls.maximum_major_cycles(), Some(0 | 1))
    {
        return 0;
    }
    if write_set_conflicts_with_stores(problem, stores) {
        return 0;
    }
    let transform = problem.visibility_transform().is_some();
    let reporting_freq = problem
        .geometry()
        .spectral()
        .reporting_conversions()
        .is_some();
    let mut total = CACHE_ENTRIES_OVERHEAD;
    let mut any_rows = false;
    let mut batch_iter = batches.iter().copied();
    for (store_index, store) in stores.iter().enumerate() {
        let extra_splits = store.observation.catalogue().fields.len();
        let channel_constant_weights = problem
            .observation()
            .sources()
            .get(store_index)
            .is_some_and(|src| src.columns().weights() == WeightColumn::Weight);
        for partition in &store.selection.partitions {
            let Some((cost, times_per_batch)) = batch_iter.next() else {
                return 0;
            };
            if cost.times == 0 || partition.channels.is_empty() || partition.correlations.is_empty()
            {
                continue;
            }
            let single_time = transform || partition.frequency_bands.is_some();
            let effective_tpb = if single_time {
                1
            } else {
                times_per_batch.max(1)
            };
            any_rows = true;
            total = total.saturating_add(compact_partition_upper_bound(
                cost.times,
                cost.baselines,
                partition.channels.len(),
                partition.correlations.len(),
                domains,
                effective_tpb,
                cost.padded_fraction,
                extra_splits,
                single_time || reporting_freq,
                channel_constant_weights,
            ));
        }
    }
    if any_rows { total } else { 0 }
}

pub(super) fn select_cache_budget(
    estimated_cache_bytes: u64,
    headroom_budget: u64,
) -> (usize, bool) {
    if estimated_cache_bytes == 0 || headroom_budget == 0 {
        (0, false)
    } else if estimated_cache_bytes <= headroom_budget {
        let slack = estimated_cache_bytes / 64;
        let budget = estimated_cache_bytes
            .saturating_add(slack)
            .min(headroom_budget);
        (usize::try_from(budget).unwrap_or(0), false)
    } else if headroom_budget >= MIN_PARTIAL_CACHE_BYTES {
        (usize::try_from(headroom_budget).unwrap_or(0), true)
    } else {
        (0, false)
    }
}

/// Whether a store data group selects `MODEL_DATA`.
pub(super) fn group_is_model(group: &str) -> bool {
    group.eq_ignore_ascii_case("model") || group.eq_ignore_ascii_case("model_data")
}

/// Whether a store data group selects `CORRECTED_DATA`.
pub(super) fn group_is_corrected(group: &str) -> bool {
    group.eq_ignore_ascii_case("corrected") || group.eq_ignore_ascii_case("corrected_data")
}

/// Conservative heap upper bound for one partition's compact cached blocks.
#[allow(clippy::too_many_arguments)]
pub(super) fn compact_partition_upper_bound(
    times: usize,
    baselines: usize,
    channels: usize,
    correlations: usize,
    domains: usize,
    times_per_batch: usize,
    padded_fraction: f64,
    extra_split_blocks: usize,
    time_varying_freq: bool,
    channel_constant_weights: bool,
) -> u64 {
    let ch = channels as u64;
    let corr = correlations as u64;
    let cells_per_row = ch.saturating_mul(corr);
    let base_blocks = (times.div_ceil(times_per_batch.max(1)) as u64).max(1);
    let blocks = base_blocks
        .saturating_add(extra_split_blocks as u64)
        .min(times.max(1) as u64)
        .max(1);
    let grid_rows = (times as u64).saturating_mul(baselines as u64);
    let rows = if padded_fraction.is_finite() && padded_fraction > 0.0 && padded_fraction <= 1.0 {
        let filled = ((grid_rows as f64) * (1.0 - padded_fraction)).ceil();
        (filled.max(0.0) as u64).saturating_add(1).min(grid_rows)
    } else {
        grid_rows
    };
    let weight_bytes_per_row = if channel_constant_weights {
        corr.saturating_mul(size_of::<f32>() as u64)
    } else {
        cells_per_row.saturating_mul(size_of::<f32>() as u64)
    };
    let per_row = (size_of::<NativeRowHeader>() as u64)
        .saturating_add(2 * size_of::<u32>() as u64)
        .saturating_add((domains as u64).saturating_mul(size_of::<DomainProjection>() as u64))
        .saturating_add(cells_per_row.saturating_mul(size_of::<Complex32>() as u64))
        .saturating_add(weight_bytes_per_row);
    let flag_bytes = rows
        .saturating_mul(cells_per_row)
        .div_ceil(8)
        .saturating_add(blocks.saturating_mul(8));
    let freq_runs = if time_varying_freq {
        times as u64
    } else {
        blocks
    };
    let freq_bytes = freq_runs.saturating_mul(ch.saturating_mul(size_of::<f64>() as u64));
    let block_meta = blocks.saturating_mul(
        (CompactBlockPayload::arc_overhead() as u64)
            .saturating_add(2 * size_of::<Arc<CompactBlockPayload>>() as u64)
            .saturating_add(ch.saturating_mul(size_of::<u32>() as u64))
            .saturating_add(corr.saturating_mul(size_of::<u32>() as u64)),
    );
    rows.saturating_mul(per_row)
        .saturating_add(flag_bytes)
        .saturating_add(freq_bytes)
        .saturating_add(block_meta)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn align_times_per_batch_rounds_down_msv4_chunks_when_at_least_one_fits() {
        assert_eq!(align_times_per_batch(47, 10, 4096), 40);
        assert_eq!(align_times_per_batch(20, 10, 4096), 20);
        assert_eq!(align_times_per_batch(2, 3, 4096), 2);
        assert_eq!(align_times_per_batch(47, 10, 0), 47);
        assert_eq!(align_times_per_batch(47, 1, 4096), 47);
    }

    #[test]
    fn max_chunks_in_batch_bounds_spanned_time_chunks() {
        assert_eq!(max_chunks_in_batch(1, 4, 10), 1);
        assert_eq!(max_chunks_in_batch(2, 2, 10), 2);
        assert_eq!(max_chunks_in_batch(3, 2, 10), 2);
        assert_eq!(max_chunks_in_batch(4, 2, 10), 3);
        assert_eq!(max_chunks_in_batch(5, 1, 10), 5);
        assert_eq!(max_chunks_in_batch(20, 2, 3), 2);
    }

    #[test]
    fn select_decode_lanes_respects_worker_count_chunks_and_headroom() {
        assert_eq!(select_decode_lanes(0, 8, 8, 1 << 30, 1 << 30), (1, 0));
        assert_eq!(select_decode_lanes(1024, 1, 8, 1 << 30, 1 << 30), (1, 0));
        assert_eq!(select_decode_lanes(1024, 4, 1, 1 << 30, 1 << 30), (1, 0));
        assert_eq!(select_decode_lanes(1024, 4, 4, 1 << 30, 512), (1, 0));
        assert_eq!(select_decode_lanes(1024, 4, 4, 1024, 1 << 30), (2, 1024));
        assert_eq!(select_decode_lanes(1024, 4, 2, 1 << 30, 1 << 30), (2, 1024));
        assert_eq!(select_decode_lanes(1024, 4, 4, 2048, 10_000), (3, 2048));
        assert_eq!(select_decode_lanes(1024, 4, 4, 1 << 30, 1 << 30), (4, 3072));
    }

    #[test]
    fn select_cache_budget_admits_partial_above_threshold_and_zero_below() {
        assert_eq!(select_cache_budget(0, 1 << 30), (0, false));
        let est = 600_u64 << 20;
        assert_eq!(
            select_cache_budget(est, 4 << 30),
            ((est + est / 64) as usize, false)
        );
        assert_eq!(select_cache_budget(4 << 30, 4 << 30), (4 << 30, false));
        assert_eq!(select_cache_budget(13 << 30, 4 << 30), (4 << 30, true));
        assert_eq!(select_cache_budget(512 << 20, 128 << 20), (0, false));
    }

    #[test]
    fn compact_bound_uses_padding_and_block_splits() {
        let dense = compact_partition_upper_bound(100, 100, 64, 4, 1, 20, 0.0, 0, false, false);
        let sparse = compact_partition_upper_bound(100, 100, 64, 4, 1, 20, 0.75, 0, false, false);
        let row_wt = compact_partition_upper_bound(100, 100, 64, 4, 1, 20, 0.0, 0, false, true);
        assert!(sparse * 3 < dense);
        assert!(sparse * 5 > dense);
        assert_eq!(dense - row_wt, 10_000 * 63 * 4 * size_of::<f32>() as u64);
    }
}
