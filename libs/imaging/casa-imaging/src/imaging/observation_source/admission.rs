// SPDX-License-Identifier: LGPL-3.0-or-later
//! The batch route's memory: how many times each partition's batches hold,
//! and the charge of everything the source and the passes' blocks hold,
//! admitted before the run opens the source.

use casa_imaging_model::{CompiledProblem, GeometryPlan, SpectralKernel};
use casa_imaging_runtime::pass::{
    BlockShape, OVERLAPPED_BLOCKS, RowSamples, chunk_bytes_per_row, source_block_bytes,
};
use casa_imaging_runtime::{
    Admitted, BOOTSTRAP_SOURCE_BYTES, Demand, HostResources, ResourcePolicy, admit_owned,
    free_memory, row_layout,
};
use casa_observation::{AccessRequest, Observation, PartitionEstimate};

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

/// How the batch route's traversals divide each partition: whole times
/// per batch, and the most samples one batch holds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Batching {
    /// Per store, per selected partition.
    times_per_batch: Vec<Vec<usize>>,
    rows: usize,
    survey_bytes: usize,
    decode_lanes: usize,
}

impl Batching {
    /// Whole times each batch of selected partition `index` of store
    /// `store` holds.
    pub(super) fn times_per_batch(&self, store: usize, index: usize) -> usize {
        self.times_per_batch[store][index]
    }

    /// The most samples (padding included) one batch holds: the passes'
    /// block rows.
    pub(super) fn rows(&self) -> usize {
        self.rows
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
    let passes = |rows: usize| source_block_bytes(BlockShape { rows, ..layout });
    let workers = policy.cores(host).streaming_workers;
    let passes_per_row = passes(1) - passes(0) + chunk_bytes_per_row(layout, row, workers);
    let minimum_rows = costs.iter().map(|cost| cost.baselines).max().unwrap_or(1);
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
    let mut keys = 0;
    let mut kept = 0;
    let mut pointing = 0;
    let mut max_fields = 0;
    for (store, costs) in stores.iter().zip(&store_costs) {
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
    let remaining = free.saturating_sub((base_source as u64).saturating_add(passes(rows)));
    let (decode_lanes, extra_decode_staging) =
        select_decode_lanes(lane_bytes, workers, quarter, remaining);
    let source = base_source.saturating_add(extra_decode_staging);
    tracing::info!(
        rows_per_block = rows,
        source_bytes = source,
        pass_bytes = passes(rows),
        pointing_bytes = pointing,
        survey_bytes,
        io_staging_bytes,
        decode_lanes,
        extra_decode_staging,
        "observation-batch source plan"
    );
    let memory = (source as u64).saturating_add(passes(rows));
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
            rows,
            survey_bytes,
            decode_lanes,
        },
        reservation,
    })
}

fn align_times_per_batch(raw: usize, natural_times: usize, decode_lane_bytes: usize) -> usize {
    if decode_lane_bytes > 0 && natural_times > 1 && raw >= natural_times {
        (raw / natural_times) * natural_times
    } else {
        raw
    }
}

fn select_decode_lanes(
    lane_bytes: usize,
    workers: usize,
    quarter: u64,
    remaining: u64,
) -> (usize, usize) {
    if lane_bytes == 0 || workers <= 1 {
        return (1, 0);
    }
    let extra_budget = usize::try_from((quarter / 2).min(remaining)).unwrap_or(usize::MAX);
    let extra_lanes = (extra_budget / lane_bytes).min(workers - 1);
    (1 + extra_lanes, extra_lanes.saturating_mul(lane_bytes))
}

#[cfg(test)]
mod tests {
    use super::{align_times_per_batch, select_decode_lanes};

    #[test]
    fn align_times_per_batch_rounds_down_msv4_chunks_when_at_least_one_fits() {
        assert_eq!(align_times_per_batch(47, 10, 4096), 40);
        assert_eq!(align_times_per_batch(20, 10, 4096), 20);
        assert_eq!(align_times_per_batch(2, 3, 4096), 2);
        assert_eq!(align_times_per_batch(47, 10, 0), 47);
        assert_eq!(align_times_per_batch(47, 1, 4096), 47);
    }

    #[test]
    fn select_decode_lanes_respects_worker_count_and_remaining_headroom() {
        assert_eq!(select_decode_lanes(0, 8, 1 << 30, 1 << 30), (1, 0));
        assert_eq!(select_decode_lanes(1024, 1, 1 << 30, 1 << 30), (1, 0));
        assert_eq!(select_decode_lanes(1024, 4, 1 << 30, 512), (1, 0));
        assert_eq!(select_decode_lanes(1024, 4, 1024, 1 << 30), (1, 0));
        assert_eq!(select_decode_lanes(1024, 4, 4096, 10_000), (3, 2048));
        assert_eq!(select_decode_lanes(1024, 4, 1 << 30, 1 << 30), (4, 3072));
    }
}
