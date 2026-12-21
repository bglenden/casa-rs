// SPDX-License-Identifier: LGPL-3.0-or-later
//! The batch route's memory: how many times each partition's batches hold,
//! and the charge of everything the source and the passes' blocks hold,
//! admitted before the run opens the source.

use casa_imaging_model::{CompiledProblem, GeometryPlan, MsColumnKind, SpectralKernel};
use casa_imaging_operator::PlaneRange;
use casa_imaging_runtime::pass::{
    BlockShape, DomainProjection, NativeBlock, NativeRowHeader, OVERLAPPED_BLOCKS, RowSamples,
    chunk_bytes_per_row, source_block_bytes,
};
use casa_imaging_runtime::{
    Admitted, BOOTSTRAP_SOURCE_BYTES, Demand, HostResources, ResourcePolicy, admit_owned,
    free_memory, row_layout,
};
use casa_observation::{AccessRequest, Observation, PartitionEstimate};
use num_complex::Complex32;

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
    cache_budget: usize,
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

    /// Admitted compact in-memory visibility-block cache budget in bytes.
    pub(crate) fn cache_budget(&self) -> usize {
        self.cache_budget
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
    let max_chunks = batches
        .iter()
        .filter(|(cost, _)| cost.decode_lane_bytes > 0)
        .map(|(cost, times)| max_chunks_in_batch(*times, cost.natural_times, cost.times))
        .max()
        .unwrap_or(1);
    let remaining = free.saturating_sub((base_source as u64).saturating_add(passes(rows)));
    let (decode_lanes, extra_decode_staging) =
        select_decode_lanes(lane_bytes, workers, max_chunks, quarter, remaining);
    let remaining_after_decode = remaining.saturating_sub(extra_decode_staging as u64);
    let cache_headroom = remaining_after_decode / 4;
    let estimated_cache_bytes = estimate_cache_bytes(problem, stores, &batches, layout.domains);
    let cache_budget = select_cache_budget(estimated_cache_bytes, cache_headroom);
    let source = base_source
        .saturating_add(extra_decode_staging)
        .saturating_add(cache_budget);
    tracing::info!(
        rows_per_block = rows,
        source_bytes = source,
        pass_bytes = passes(rows),
        pointing_bytes = pointing,
        survey_bytes,
        io_staging_bytes,
        decode_lane_bytes = lane_bytes,
        max_decode_chunks = max_chunks,
        decode_lanes,
        extra_decode_staging,
        estimated_cache_bytes,
        cache_headroom_bytes = cache_headroom,
        cache_budget_bytes = cache_budget,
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
            cache_budget,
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
    if controls.max_minor_iterations() == 0 || controls.maximum_major_cycles() == Some(0) {
        return 0;
    }
    if write_set_conflicts_with_stores(problem, stores) {
        return 0;
    }
    let transform = problem.visibility_transform().is_some();
    let mut total = CACHE_ENTRIES_OVERHEAD;
    let mut any_rows = false;
    let mut batch_iter = batches.iter().copied();
    for store in stores {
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
            ));
        }
    }
    if any_rows { total } else { 0 }
}

fn select_cache_budget(estimated_cache_bytes: u64, headroom_budget: u64) -> usize {
    if estimated_cache_bytes == 0 || estimated_cache_bytes > headroom_budget {
        0
    } else {
        let slack = estimated_cache_bytes / 64;
        let budget = estimated_cache_bytes
            .saturating_add(slack)
            .min(headroom_budget);
        usize::try_from(budget).unwrap_or(0)
    }
}

/// Reserved bytes for [`BlockCache`]'s traversal directory (covers resident
/// runs and typical waved cube passes without reallocating past admission).
pub(super) const CACHE_ENTRIES_OVERHEAD: u64 = 32 * size_of::<CachedTraversal>() as u64;

/// Whether a store data group selects `MODEL_DATA`.
pub(super) fn group_is_model(group: &str) -> bool {
    group.eq_ignore_ascii_case("model") || group.eq_ignore_ascii_case("model_data")
}

/// Whether a store data group selects `CORRECTED_DATA`.
pub(super) fn group_is_corrected(group: &str) -> bool {
    group.eq_ignore_ascii_case("corrected") || group.eq_ignore_ascii_case("corrected_data")
}

/// Conservative heap upper bound for one partition's compact cached blocks.
pub(super) fn compact_partition_upper_bound(
    times: usize,
    baselines: usize,
    channels: usize,
    correlations: usize,
    domains: usize,
    times_per_batch: usize,
) -> u64 {
    let ch = channels as u64;
    let corr = correlations as u64;
    let cells_per_row = ch.saturating_mul(corr);
    let blocks = (times as u64).max(times.div_ceil(times_per_batch.max(1)) as u64);
    let rows = (times as u64).saturating_mul(baselines as u64);
    let per_row = (size_of::<NativeRowHeader>() as u64)
        .saturating_add((domains as u64).saturating_mul(size_of::<DomainProjection>() as u64))
        .saturating_add(
            cells_per_row.saturating_mul((size_of::<Complex32>() + size_of::<f32>()) as u64),
        );
    let flag_bytes = rows
        .saturating_mul(cells_per_row)
        .div_ceil(8)
        .saturating_add(blocks.saturating_mul(8));
    let freq_bytes = (times as u64).saturating_mul(
        ch.saturating_mul(size_of::<f64>() as u64)
            .saturating_add(size_of::<u32>() as u64),
    );
    let block_meta = blocks.saturating_mul(
        (2 * size_of::<CompactBlock>() as u64)
            .saturating_add(ch.saturating_mul(size_of::<u32>() as u64))
            .saturating_add(corr.saturating_mul(size_of::<u32>() as u64)),
    );
    rows.saturating_mul(per_row)
        .saturating_add(flag_bytes)
        .saturating_add(freq_bytes)
        .saturating_add(block_meta)
}

/// Key identifying a complete read-only visibility traversal in [`BlockCache`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct CacheKey {
    pub(super) planes: PlaneRange,
    pub(super) restrict: bool,
    pub(super) field_filter: Option<u32>,
}

/// Per-stream cache state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum CacheMode {
    Bypass,
    Record,
    Hit { entry: usize, next: usize },
}

/// Snapshot of [`super::ObservationSource`]'s single-run compact block cache.
#[cfg(test)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct CacheStats {
    pub(crate) budget_bytes: usize,
    pub(crate) cached_bytes: usize,
    pub(crate) cached_blocks: usize,
    pub(crate) entries: usize,
    pub(crate) hits: usize,
    pub(crate) misses: usize,
    pub(crate) ms_blocks_packed: usize,
    pub(crate) spills: usize,
}

/// Exact-sized compact representation of a read-only [`NativeBlock`].
pub(super) struct CompactBlock {
    partition: u32,
    domains: usize,
    channel_indices: Box<[u32]>,
    correlation_indices: Box<[u32]>,
    rows: Box<[NativeRowHeader]>,
    projections: Box<[DomainProjection]>,
    freq_spectra: Box<[f64]>,
    freq_run_lens: Box<[u32]>,
    values: Box<[Complex32]>,
    weights: Box<[f32]>,
    flags_bits: Box<[u64]>,
}

impl CompactBlock {
    fn count_freq_runs(block: &NativeBlock) -> usize {
        let mut runs = 0usize;
        let mut prev: Option<&[f64]> = None;
        for row in 0..block.len() {
            let freqs = block.row(0, row).frequencies_hz;
            if prev != Some(freqs) {
                runs += 1;
                prev = Some(freqs);
            }
        }
        runs
    }

    fn estimate_bytes(block: &NativeBlock) -> usize {
        let rows = block.len();
        let domains = block.domains();
        let channels = block.channels();
        let correlations = block.correlations();
        let total_cells = rows * channels * correlations;
        let runs = Self::count_freq_runs(block);
        channels * size_of::<u32>()
            + correlations * size_of::<u32>()
            + rows * size_of::<NativeRowHeader>()
            + rows * domains * size_of::<DomainProjection>()
            + runs * channels * size_of::<f64>()
            + runs * size_of::<u32>()
            + total_cells * (size_of::<Complex32>() + size_of::<f32>())
            + total_cells.div_ceil(64) * size_of::<u64>()
    }

    fn heap_bytes(&self) -> usize {
        self.channel_indices.len() * size_of::<u32>()
            + self.correlation_indices.len() * size_of::<u32>()
            + self.rows.len() * size_of::<NativeRowHeader>()
            + self.projections.len() * size_of::<DomainProjection>()
            + self.freq_spectra.len() * size_of::<f64>()
            + self.freq_run_lens.len() * size_of::<u32>()
            + self.values.len() * size_of::<Complex32>()
            + self.weights.len() * size_of::<f32>()
            + self.flags_bits.len() * size_of::<u64>()
    }

    fn from_block(block: &NativeBlock) -> Self {
        let rows_len = block.len();
        let domains = block.domains();
        let channels = block.channels();
        let correlations = block.correlations();
        let cells_per_row = channels * correlations;
        let total_cells = rows_len * cells_per_row;
        let runs = Self::count_freq_runs(block);
        let mut rows = Vec::with_capacity(rows_len);
        let mut projections = Vec::with_capacity(rows_len * domains);
        let mut freq_spectra = Vec::with_capacity(runs * channels);
        let mut freq_run_lens = Vec::with_capacity(runs);
        let mut values = Vec::with_capacity(total_cells);
        let mut weights = Vec::with_capacity(total_cells);
        let mut flags_bits = vec![0u64; total_cells.div_ceil(64)];
        let mut prev_freqs: Option<&[f64]> = None;
        for row_idx in 0..rows_len {
            let header = *block.header(row_idx);
            let row0 = block.row(0, row_idx);
            if prev_freqs == Some(row0.frequencies_hz) {
                *freq_run_lens.last_mut().expect("active frequency run") += 1;
            } else {
                freq_spectra.extend_from_slice(row0.frequencies_hz);
                freq_run_lens.push(1);
                prev_freqs = Some(row0.frequencies_hz);
            }
            for domain in 0..domains {
                let projected = block.row(domain, row_idx);
                projections.push(DomainProjection {
                    row_flag: false,
                    uvw_m: projected.uvw_m,
                    phase_shift_m: projected.phase_shift_m,
                    pointing_offset_rad: projected.pointing_offset_rad,
                });
            }
            rows.push(header);
            values.extend_from_slice(row0.values);
            weights.extend_from_slice(row0.weights);
            pack_bits(row0.flags, &mut flags_bits, row_idx * cells_per_row);
        }
        Self {
            partition: block.partition(),
            domains,
            channel_indices: block.channel_indices().to_vec().into_boxed_slice(),
            correlation_indices: block.correlation_indices().to_vec().into_boxed_slice(),
            rows: rows.into_boxed_slice(),
            projections: projections.into_boxed_slice(),
            freq_spectra: freq_spectra.into_boxed_slice(),
            freq_run_lens: freq_run_lens.into_boxed_slice(),
            values: values.into_boxed_slice(),
            weights: weights.into_boxed_slice(),
            flags_bits: flags_bits.into_boxed_slice(),
        }
    }

    pub(super) fn replay_into(&self, out: &mut NativeBlock) {
        out.reset(
            self.domains,
            &self.channel_indices,
            &self.correlation_indices,
        );
        out.set_partition(self.partition);
        out.extend_rows_bulk(
            &self.rows,
            &self.projections,
            (&self.freq_spectra, &self.freq_run_lens),
            (&self.values, &self.weights),
            |flags| unpack_bits_onto_zeroed(&self.flags_bits, flags),
        );
    }
}

const BYTE_FLAGS: [[bool; 8]; 256] = {
    let mut table = [[false; 8]; 256];
    let mut byte = 0usize;
    while byte < 256 {
        let mut bit = 0usize;
        while bit < 8 {
            table[byte][bit] = (byte & (1 << bit)) != 0;
            bit += 1;
        }
        byte += 1;
    }
    table
};

fn pack_bits(flags: &[bool], words: &mut [u64], start_bit: usize) {
    let mut bit = start_bit;
    let mut remaining = flags;
    while !remaining.is_empty() {
        let word_index = bit >> 6;
        let shift = bit & 63;
        let take = (64 - shift).min(remaining.len());
        let mut mask = 0u64;
        for (offset, &flag) in remaining[..take].iter().enumerate() {
            if flag {
                mask |= 1u64 << offset;
            }
        }
        words[word_index] |= mask << shift;
        bit += take;
        remaining = &remaining[take..];
    }
}

/// Unpack `out.len()` LSB-first flag bits starting at bit 0 of `words` into
/// `out`, which the caller guarantees is initialized to `false`.
fn unpack_bits_onto_zeroed(words: &[u64], out: &mut [bool]) {
    let (full_out, tail_out) = out.as_chunks_mut::<64>();
    for (&word, dst) in words[..full_out.len()].iter().zip(full_out.iter_mut()) {
        if word == 0 {
            continue;
        }
        if word == u64::MAX {
            dst.fill(true);
        } else {
            let bytes = word.to_le_bytes();
            let (dst8s, _) = dst.as_chunks_mut::<8>();
            for (byte, dst8) in bytes.into_iter().zip(dst8s.iter_mut()) {
                *dst8 = BYTE_FLAGS[byte as usize];
            }
        }
    }
    if !tail_out.is_empty() {
        let tail = words[full_out.len()];
        if tail == 0 {
            return;
        }
        if tail == u64::MAX {
            tail_out.fill(true);
            return;
        }
        let bytes = tail.to_le_bytes();
        let mut rem = tail_out;
        for byte in bytes {
            if rem.is_empty() {
                break;
            }
            let take = rem.len().min(8);
            rem[..take].copy_from_slice(&BYTE_FLAGS[byte as usize][..take]);
            rem = &mut rem[take..];
        }
    }
}

struct CachedTraversal {
    key: CacheKey,
    blocks: Vec<CompactBlock>,
    bytes: usize,
}

/// Strictly budget-bounded single-run cache of packed read-only [`CompactBlock`]s.
pub(super) struct BlockCache {
    budget_bytes: usize,
    entries: Vec<CachedTraversal>,
    recording: Option<CachedTraversal>,
    pub(super) hits: usize,
    pub(super) misses: usize,
    pub(super) ms_blocks_packed: usize,
    spills: usize,
    replay_time: std::time::Duration,
}

impl BlockCache {
    pub(super) fn new(budget_bytes: usize) -> Self {
        Self {
            budget_bytes,
            entries: Vec::new(),
            recording: None,
            hits: 0,
            misses: 0,
            ms_blocks_packed: 0,
            spills: 0,
            replay_time: std::time::Duration::ZERO,
        }
    }

    pub(super) fn note_replay(&mut self, elapsed: std::time::Duration) {
        self.replay_time += elapsed;
    }

    fn note_spill(&mut self, reason: &'static str, projected_bytes: usize) {
        self.spills += 1;
        tracing::trace!(
            reason,
            projected_bytes,
            budget_bytes = self.budget_bytes,
            cached_bytes = self.used_bytes(),
            spills = self.spills,
            "visibility block cache spill"
        );
    }

    fn entries_bytes(&self) -> usize {
        self.entries.capacity() * size_of::<CachedTraversal>()
            + self.entries.iter().map(|entry| entry.bytes).sum::<usize>()
    }

    fn used_bytes(&self) -> usize {
        self.entries_bytes() + self.recording.as_ref().map_or(0, |rec| rec.bytes)
    }

    pub(super) fn find(&self, key: CacheKey) -> Option<usize> {
        self.entries.iter().position(|entry| entry.key == key)
    }

    pub(super) fn get_block(&self, entry: usize, index: usize) -> Option<&CompactBlock> {
        self.entries.get(entry)?.blocks.get(index)
    }

    fn entries_commit_peak(&self) -> usize {
        if self.entries.len() == self.entries.capacity() {
            (self.entries.capacity() + 1) * size_of::<CachedTraversal>()
        } else {
            0
        }
    }

    pub(super) fn begin_recording(&mut self, key: CacheKey) -> bool {
        self.abort_recording();
        if self.budget_bytes == 0 {
            return false;
        }
        let entries_peak = self.entries_commit_peak();
        let projected = self.entries_bytes().saturating_add(entries_peak);
        if projected > self.budget_bytes {
            self.note_spill("entries_capacity", projected);
            return false;
        }
        self.recording = Some(CachedTraversal {
            key,
            blocks: Vec::new(),
            bytes: 0,
        });
        true
    }

    pub(super) fn record_block(&mut self, block: &NativeBlock) -> bool {
        let Some(rec) = self.recording.as_ref() else {
            return false;
        };
        if block.len() > u32::MAX as usize {
            self.abort_recording();
            self.note_spill("row_count_overflow", 0);
            return false;
        }
        let need = CompactBlock::estimate_bytes(block);
        let needs_grow = rec.blocks.len() == rec.blocks.capacity();
        let vec_peak = if needs_grow {
            (rec.blocks.capacity() + 1) * size_of::<CompactBlock>()
        } else {
            0
        };
        let projected = self
            .entries_bytes()
            .saturating_add(self.entries_commit_peak())
            .saturating_add(rec.bytes)
            .saturating_add(need)
            .saturating_add(vec_peak);
        if projected > self.budget_bytes {
            self.abort_recording();
            self.note_spill("block_budget", projected);
            return false;
        }
        let rec = self.recording.as_mut().expect("checked recording");
        if needs_grow {
            let before = rec.blocks.capacity();
            rec.blocks.reserve_exact(1);
            let added = rec.blocks.capacity().saturating_sub(before) * size_of::<CompactBlock>();
            rec.bytes = rec.bytes.saturating_add(added);
        }
        let compact = CompactBlock::from_block(block);
        let actual = compact.heap_bytes();
        debug_assert_eq!(actual, need);
        rec.blocks.push(compact);
        rec.bytes = rec.bytes.saturating_add(actual);
        true
    }

    pub(super) fn finish_recording(&mut self) {
        let Some(rec) = self.recording.take() else {
            return;
        };
        if self.entries.len() == self.entries.capacity() {
            let peak = self.entries_commit_peak();
            let projected = self
                .entries_bytes()
                .saturating_add(rec.bytes)
                .saturating_add(peak);
            if projected > self.budget_bytes {
                self.note_spill("commit_entries_capacity", projected);
                return;
            }
            self.entries.reserve_exact(1);
        }
        let cached_blocks = rec.blocks.len();
        let cached_bytes = rec.bytes;
        self.entries.push(rec);
        tracing::trace!(
            cached_blocks,
            cached_bytes,
            total_cached_bytes = self.used_bytes(),
            budget_bytes = self.budget_bytes,
            entries = self.entries.len(),
            hits = self.hits,
            misses = self.misses,
            spills = self.spills,
            ms_blocks_packed = self.ms_blocks_packed,
            "visibility block cache populated"
        );
    }

    pub(super) fn abort_recording(&mut self) {
        self.recording = None;
    }

    pub(super) fn clear(&mut self) {
        if !self.entries.is_empty() || self.recording.is_some() {
            tracing::trace!(
                cleared_entries = self.entries.len(),
                cleared_bytes = self.used_bytes(),
                "visibility block cache cleared"
            );
        }
        self.recording = None;
        self.entries.clear();
    }

    pub(super) fn log_summary(&self) {
        if self.budget_bytes == 0 && self.hits == 0 && self.misses == 0 && self.spills == 0 {
            return;
        }
        let cached_blocks: usize = self.entries.iter().map(|entry| entry.blocks.len()).sum();
        tracing::info!(
            budget_bytes = self.budget_bytes,
            cached_bytes = self.used_bytes(),
            cached_blocks,
            entries = self.entries.len(),
            hits = self.hits,
            misses = self.misses,
            spills = self.spills,
            ms_blocks_packed = self.ms_blocks_packed,
            replay_seconds = self.replay_time.as_secs_f64(),
            "visibility block cache summary"
        );
    }

    #[cfg(test)]
    pub(super) fn stats(&self) -> CacheStats {
        CacheStats {
            budget_bytes: self.budget_bytes,
            cached_bytes: self.used_bytes(),
            cached_blocks: self.entries.iter().map(|entry| entry.blocks.len()).sum(),
            entries: self.entries.len(),
            hits: self.hits,
            misses: self.misses,
            ms_blocks_packed: self.ms_blocks_packed,
            spills: self.spills,
        }
    }
}

#[cfg(test)]
mod tests {
    use casa_imaging_operator::RowContext;
    use casa_imaging_runtime::pass::RowAddress;

    use super::*;

    fn sample_block(
        rows: usize,
        channels: usize,
        correlations: usize,
        domains: usize,
    ) -> NativeBlock {
        let shape = BlockShape {
            rows,
            spectrum: casa_imaging_operator::RowSpectrum::evenly_spaced(channels),
            correlations,
            domains,
        };
        let mut block = NativeBlock::with_capacity(shape);
        let chan_idx = (0..channels as u32).collect::<Vec<_>>();
        let corr_idx = (0..correlations as u32).collect::<Vec<_>>();
        block.reset(domains, &chan_idx, &corr_idx);
        block.set_partition(3);
        let cells = channels * correlations;
        for row in 0..rows {
            let time_group = row / 2;
            let freqs = (0..channels)
                .map(|c| 1.0e9 + time_group as f64 * 1.0e6 + c as f64 * 1.0e4)
                .collect::<Vec<_>>();
            let values = (0..cells)
                .map(|c| Complex32::new((row * cells + c) as f32, -(c as f32)))
                .collect::<Vec<_>>();
            let weights = (0..cells)
                .map(|c| 0.5 + (row + c) as f32)
                .collect::<Vec<_>>();
            let flags = (0..cells)
                .map(|c| (row * 7 + c) % 5 == 0)
                .collect::<Vec<_>>();
            let projs = (0..domains)
                .map(|d| DomainProjection {
                    row_flag: false,
                    uvw_m: [row as f64, d as f64 + 0.5, -1.25],
                    phase_shift_m: 0.125 * d as f64,
                    pointing_offset_rad: [0.01 * row as f64, -0.02 * d as f64],
                })
                .collect::<Vec<_>>();
            let header = NativeRowHeader {
                selection_centres_hz: Some([freqs[0], freqs[channels.min(2) - 1]]),
                row_flag: row % 3 == 0,
                context: RowContext {
                    native_frequency_ratio: 1.0 + row as f64 * 1e-5,
                    original_uvw_m: Some([row as f64, 2.0, 3.0]),
                    time_s: time_group as f64,
                    antennas: [0, row as u32 + 1],
                    antenna_types: [0, 1],
                    parallactic_angle_rad: [0.1, 0.2],
                    field: 1,
                    spectral_window: 2,
                },
                field_row: row as u64,
                address: RowAddress::UNADDRESSED,
            };
            block.push_row(header, &projs, &freqs, &values, &weights, &flags);
        }
        block
    }

    fn assert_block_bitwise_equal(original: &NativeBlock, replayed: &NativeBlock) {
        assert_eq!(replayed.partition(), original.partition());
        assert_eq!(replayed.len(), original.len());
        assert_eq!(replayed.domains(), original.domains());
        assert_eq!(replayed.channel_indices(), original.channel_indices());
        assert_eq!(
            replayed.correlation_indices(),
            original.correlation_indices()
        );
        for row in 0..original.len() {
            let (oh, rh) = (original.header(row), replayed.header(row));
            assert_eq!(rh.field_row, oh.field_row);
            assert_eq!(rh.row_flag, oh.row_flag);
            assert_eq!(rh.address, oh.address);
            assert_eq!(
                rh.selection_centres_hz.map(|s| s.map(f64::to_bits)),
                oh.selection_centres_hz.map(|s| s.map(f64::to_bits))
            );
            assert_eq!(rh.context.time_s.to_bits(), oh.context.time_s.to_bits());
            assert_eq!(rh.context.antennas, oh.context.antennas);
            assert_eq!(rh.context.antenna_types, oh.context.antenna_types);
            assert_eq!(
                rh.context.native_frequency_ratio.to_bits(),
                oh.context.native_frequency_ratio.to_bits()
            );
            assert_eq!(
                rh.context.original_uvw_m.map(|v| v.map(f64::to_bits)),
                oh.context.original_uvw_m.map(|v| v.map(f64::to_bits))
            );
            assert_eq!(
                rh.context.parallactic_angle_rad.map(f64::to_bits),
                oh.context.parallactic_angle_rad.map(f64::to_bits)
            );
            assert_eq!(rh.context.field, oh.context.field);
            assert_eq!(rh.context.spectral_window, oh.context.spectral_window);
            for domain in 0..original.domains() {
                let (a, b) = (original.row(domain, row), replayed.row(domain, row));
                assert_eq!(
                    a.uvw_m.map(f64::to_bits),
                    b.uvw_m.map(f64::to_bits),
                    "row {row} domain {domain}"
                );
                assert_eq!(a.phase_shift_m.to_bits(), b.phase_shift_m.to_bits());
                assert_eq!(
                    a.pointing_offset_rad.map(f64::to_bits),
                    b.pointing_offset_rad.map(f64::to_bits)
                );
                assert_eq!(
                    a.frequencies_hz
                        .iter()
                        .copied()
                        .map(f64::to_bits)
                        .collect::<Vec<_>>(),
                    b.frequencies_hz
                        .iter()
                        .copied()
                        .map(f64::to_bits)
                        .collect::<Vec<_>>()
                );
                assert_eq!(
                    a.values
                        .iter()
                        .map(|v| (v.re.to_bits(), v.im.to_bits()))
                        .collect::<Vec<_>>(),
                    b.values
                        .iter()
                        .map(|v| (v.re.to_bits(), v.im.to_bits()))
                        .collect::<Vec<_>>()
                );
                assert_eq!(
                    a.weights
                        .iter()
                        .copied()
                        .map(f32::to_bits)
                        .collect::<Vec<_>>(),
                    b.weights
                        .iter()
                        .copied()
                        .map(f32::to_bits)
                        .collect::<Vec<_>>()
                );
                assert_eq!(a.flags, b.flags);
                assert_eq!(a.row_flag, b.row_flag);
            }
        }
    }

    fn build_run_pattern_block(
        run_lengths: &[usize],
        channels: usize,
        correlations: usize,
    ) -> (NativeBlock, BlockShape) {
        let total_rows: usize = run_lengths.iter().sum();
        let cells = channels * correlations;
        let shape = BlockShape {
            rows: total_rows,
            spectrum: casa_imaging_operator::RowSpectrum::evenly_spaced(channels),
            correlations,
            domains: 2,
        };
        let mut block = NativeBlock::with_capacity(shape);
        let chan_idx = (0..channels as u32).collect::<Vec<_>>();
        let corr_idx = (0..correlations as u32).collect::<Vec<_>>();
        block.reset(2, &chan_idx, &corr_idx);
        block.set_partition(7);
        let mut row_idx = 0usize;
        for (run_idx, &run_len) in run_lengths.iter().enumerate() {
            let freqs = (0..channels)
                .map(|c| 2.0e9 + run_idx as f64 * 5.0e6 + c as f64 * 1.25e4)
                .collect::<Vec<_>>();
            for local in 0..run_len {
                let values = (0..cells)
                    .map(|c| {
                        if row_idx == 0 && c == 0 {
                            Complex32::new(f32::from_bits(0x7fc0_1234), -0.0)
                        } else {
                            Complex32::new((row_idx * cells + c) as f32, -(c as f32))
                        }
                    })
                    .collect::<Vec<_>>();
                let weights = (0..cells)
                    .map(|c| {
                        if c % 11 == 0 {
                            -0.0
                        } else {
                            0.25 + (row_idx + c) as f32
                        }
                    })
                    .collect::<Vec<_>>();
                let flags = (0..cells)
                    .map(|c| match (row_idx * cells + c) / 64 {
                        0 => false,
                        1 => true,
                        2 => false,
                        3 => true,
                        _ => ((row_idx * 13 + c * 7) & 3) == 1,
                    })
                    .collect::<Vec<_>>();
                let projs = (0..2)
                    .map(|d| DomainProjection {
                        row_flag: false,
                        uvw_m: [row_idx as f64, d as f64 + 0.5, -1.25],
                        phase_shift_m: 0.125 * d as f64,
                        pointing_offset_rad: [0.01 * row_idx as f64, -0.02 * d as f64],
                    })
                    .collect::<Vec<_>>();
                let header = NativeRowHeader {
                    selection_centres_hz: Some([freqs[0], freqs[channels.min(2) - 1]]),
                    row_flag: local % 4 == 0,
                    context: RowContext {
                        native_frequency_ratio: 1.0 + row_idx as f64 * 1e-6,
                        original_uvw_m: Some([row_idx as f64, 2.0, 3.0]),
                        time_s: run_idx as f64,
                        antennas: [0, (total_rows - row_idx) as u32],
                        antenna_types: [0, 1],
                        parallactic_angle_rad: [0.1, 0.2],
                        field: run_idx as u32,
                        spectral_window: 2,
                    },
                    field_row: row_idx as u64,
                    address: RowAddress {
                        physical_row: row_idx as u64,
                        data_description: 1,
                    },
                };
                block.push_row(header, &projs, &freqs, &values, &weights, &flags);
                row_idx += 1;
            }
        }
        (block, shape)
    }

    fn dirty_block_like(template: &NativeBlock, shape: BlockShape) -> NativeBlock {
        let mut dst = NativeBlock::with_capacity(shape);
        let channels = template.channels();
        let cells = channels * template.correlations();
        dst.reset(
            template.domains(),
            template.channel_indices(),
            template.correlation_indices(),
        );
        dst.set_partition(99);
        let dirty_projs = vec![
            DomainProjection {
                row_flag: false,
                uvw_m: [9.0; 3],
                phase_shift_m: 9.0,
                pointing_offset_rad: [9.0; 2],
            };
            template.domains()
        ];
        for r in 0..template.len() {
            dst.push_row(
                *template.header(r),
                &dirty_projs,
                &vec![9.0; channels],
                &vec![Complex32::new(9.0, 9.0); cells],
                &vec![9.0; cells],
                &vec![true; cells],
            );
        }
        dst.order_rows_by_baseline();
        dst
    }

    #[test]
    fn compact_block_round_trips_unaligned_flags_and_counts_exact_bytes() {
        let original = sample_block(5, 17, 2, 2);
        let compact = CompactBlock::from_block(&original);
        assert_eq!(
            compact.heap_bytes(),
            CompactBlock::estimate_bytes(&original)
        );
        assert_eq!(compact.freq_run_lens.as_ref(), &[2, 2, 1]);
        let shape = BlockShape {
            rows: 5,
            spectrum: casa_imaging_operator::RowSpectrum::evenly_spaced(17),
            correlations: 2,
            domains: 2,
        };
        let mut replayed = NativeBlock::with_capacity(shape);
        compact.replay_into(&mut replayed);
        assert_block_bitwise_equal(&original, &replayed);
        assert!(replayed.capacity_bytes() <= shape.bytes());
        assert!(compact.heap_bytes() as u64 <= compact_partition_upper_bound(3, 2, 17, 2, 2, 3));

        // Cover aligned/unaligned flag words (all-zero, all-ones, mixed),
        // multiple frequency runs (1, 5, 2, 11), flagged NaN payloads, and
        // replay into a dirty pre-ordered block.
        let run_lengths = [1usize, 5, 2, 11];
        for &(channels, correlations) in &[(16usize, 4usize), (17, 2), (7, 3), (3, 1)] {
            let (block, case_shape) = build_run_pattern_block(&run_lengths, channels, correlations);
            let compact = CompactBlock::from_block(&block);
            assert_eq!(compact.heap_bytes(), CompactBlock::estimate_bytes(&block));
            assert_eq!(compact.freq_run_lens.as_ref(), &[1, 5, 2, 11]);
            let mut dst = dirty_block_like(&block, case_shape);
            compact.replay_into(&mut dst);
            assert_eq!(dst.ordered_row(1), 1, "replay clears locality order");
            assert_block_bitwise_equal(&block, &dst);
            assert!(dst.capacity_bytes() <= case_shape.bytes());
        }
    }

    #[test]
    fn unpack_bits_onto_zeroed_matches_pack_across_word_boundaries() {
        for len in [0usize, 1, 7, 8, 9, 63, 64, 65, 127, 128, 129, 255] {
            for pattern in 0..3 {
                let flags: Vec<bool> = (0..len)
                    .map(|i| match pattern {
                        0 => false,
                        1 => true,
                        _ => (i * 5 + i / 7) % 3 == 0,
                    })
                    .collect();
                let mut words = vec![0u64; len.div_ceil(64)];
                pack_bits(&flags, &mut words, 0);
                let mut unpacked = vec![false; len];
                unpack_bits_onto_zeroed(&words, &mut unpacked);
                assert_eq!(unpacked, flags, "len={len} pattern={pattern}");
            }
        }
    }

    #[test]
    fn block_cache_spills_cleanly_when_over_budget_without_partial_entry() {
        let block = sample_block(4, 9, 2, 1);
        let one_block = CompactBlock::estimate_bytes(&block);
        let key = CacheKey {
            planes: PlaneRange::new(0, 1),
            restrict: false,
            field_filter: None,
        };
        let tight = CACHE_ENTRIES_OVERHEAD as usize + one_block + size_of::<CompactBlock>() * 2;
        let mut cache = BlockCache::new(tight);
        assert!(cache.begin_recording(key));
        assert!(cache.record_block(&block));
        assert!(cache.used_bytes() <= tight);
        assert!(!cache.record_block(&block));
        assert_eq!(cache.stats().spills, 1);
        assert_eq!(cache.stats().entries, 0);
        assert_eq!(cache.stats().cached_blocks, 0);
        assert!(cache.find(key).is_none());
    }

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
    fn select_cache_budget_spills_when_estimate_exceeds_headroom() {
        assert_eq!(select_cache_budget(0, 1 << 30), 0);
        let est = 600_u64 << 20;
        assert_eq!(select_cache_budget(est, 4 << 30), (est + est / 64) as usize);
        assert_eq!(select_cache_budget(4 << 30, 4 << 30), 4 << 30);
        // 3C75-class dataset (~13 GiB raw beside 9.2 GiB peak footprint) spills cleanly.
        assert_eq!(select_cache_budget(13 << 30, 4 << 30), 0);
    }

    #[test]
    fn block_cache_handles_many_small_split_blocks_without_spilling() {
        let block = sample_block(1, 16, 4, 1);
        let est = CACHE_ENTRIES_OVERHEAD + compact_partition_upper_bound(64, 1, 16, 4, 1, 16);
        let budget = select_cache_budget(est, est * 2);
        let key = CacheKey {
            planes: PlaneRange::new(0, 1),
            restrict: false,
            field_filter: None,
        };
        let mut cache = BlockCache::new(budget);
        assert!(cache.begin_recording(key));
        for _ in 0..64 {
            assert!(cache.record_block(&block));
        }
        cache.finish_recording();
        assert_eq!(cache.stats().spills, 0);
        assert_eq!(cache.stats().entries, 1);
        assert_eq!(cache.stats().cached_blocks, 64);
        assert!(cache.used_bytes() <= budget);
        assert!(cache.find(key).is_some());
    }
}
