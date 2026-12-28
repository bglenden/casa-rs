// SPDX-License-Identifier: LGPL-3.0-or-later
//! Traversals of an MSv4 dataset: whole times decoded straight into the
//! caller's buffers.

use std::ops::Range;
use std::sync::Arc;

use casa_observation::TimeRuns;
use casa_observation::{
    AccessRequest, BatchArrays, BatchBuffers, BatchHeader, Catalogue, IoCounters, NaturalBlocks,
    ObservationError, PartitionEstimate, PartitionId, ReadExecutor, ResolvedRequest, Roles,
    Sharing, SigmaFallback, Step, VisibilityCursor, WeightRequest, WeightRule, WeightSource,
    times_per_batch,
};
#[cfg(unix)]
use casa_observation::{Estimate, Traversal};
use num_complex::Complex32;
use zarrs::array::{Array, ArraySubset, CodecOptions};
use zarrs::storage::ReadableStorageTraits;

use super::metadata::{invalid, storage};
use super::read::{Dataset, GroupArrays, Msv4Observation};
use super::read_store::ReadStore;
#[cfg(unix)]
use super::store::ReplacingStore;
use crate::observation_io::grouping::GroupIndex;

mod chunk_rows;
mod decode;
mod stream_decode;
use chunk_rows::{BatchDecoder, CachedRows, Variable, cache_layouts};
use decode::{ArrayTarget, IntoDecodeArray, push_time_chunk_jobs, run_decode_jobs};

impl Msv4Observation {
    /// The transient codec memory needed by the largest chunk a payload
    /// request can read, in addition to the packed batch and cursor scratch.
    ///
    /// # Errors
    /// An unknown partition or data group, or an unsupported chunk grid.
    pub fn payload_decode_bytes(&self, request: &AccessRequest) -> Result<usize, ObservationError> {
        let mut most = 0;
        for &id in &request.partitions {
            let (dataset, partition) = self.dataset(id)?;
            let (index, _) = partition.data_group(&request.data_group).ok_or_else(|| {
                ObservationError::InvalidRequest {
                    reason: format!("partition {id:?} has no {} data group", request.data_group),
                }
            })?;
            for (_, array, _) in requested(dataset, &dataset.groups[index], request.roles) {
                most = most.max(chunk_staging_bytes(array)?);
            }
        }
        Ok(most)
    }

    /// A UVW chunk's transient codec storage and the held array handle.
    pub(in crate::observation_io) fn stored_uvw_workspace_bytes(
        &self,
        id: PartitionId,
    ) -> Result<usize, ObservationError> {
        let (dataset, partition) = self.dataset(id)?;
        let (group, _) =
            partition
                .data_group("base")
                .ok_or_else(|| ObservationError::InvalidRequest {
                    reason: format!("partition {id:?} has no base data group"),
                })?;
        let array = &dataset.groups[group].uvw;
        let bytes = chunk_staging_bytes(array)?;
        #[cfg(unix)]
        let bytes = bytes
            .saturating_add(super::opening::handle_bytes_from_document(
                super::bound_root::array_metadata_bytes(&self.directory, array.path().as_str())?,
            ))
            .saturating_add(ReplacingStore::read_handle_bytes());
        Ok(bytes)
    }

    #[cfg(unix)]
    pub(in crate::observation_io) fn bind_held_uvw(
        &self,
        request: &AccessRequest,
    ) -> Result<Traversal<'_>, ObservationError> {
        let (estimate, resolved) = estimate(self, request, request.partitions[0])?;
        let mut cursor = Msv4Cursor::bind(self, request, estimate.clone(), resolved)?;
        let storage = Arc::new(ReplacingStore::new(self.directory.clone()).map_err(storage)?);
        cursor.held_uvw = Some(Box::new(cursor.arrays.uvw.with_storage(storage)));
        Ok(Traversal::new(
            vec![Box::new(cursor)],
            Estimate {
                partitions: vec![estimate],
            },
        ))
    }

    #[cfg(unix)]
    pub(in crate::observation_io) fn summary_workspace_bytes(
        &self,
        request: &AccessRequest,
    ) -> Result<usize, ObservationError> {
        let (dataset, entry) = self.dataset(request.partitions[0])?;
        let group = entry
            .data_group(&request.data_group)
            .ok_or_else(|| invalid("the summary requires a base data group"))?
            .0;
        let mut bytes = self
            .payload_decode_bytes(request)?
            .saturating_add(ReplacingStore::read_handle_bytes());
        for (_, array, _) in requested(dataset, &dataset.groups[group], request.roles) {
            let encoded =
                super::bound_root::array_metadata_bytes(&self.directory, array.path().as_str())?;
            bytes = bytes.saturating_add(super::opening::handle_bytes_from_document(encoded));
        }
        Ok(bytes)
    }

    #[cfg(unix)]
    pub(in crate::observation_io) fn bind_held_summary(
        &self,
        request: &AccessRequest,
        selected_times: Option<TimeRuns>,
    ) -> Result<Traversal<'_>, ObservationError> {
        let cursor = self.held_summary_cursor(request, selected_times)?;
        let estimate = cursor.estimate.clone();
        Ok(Traversal::new(
            vec![Box::new(cursor)],
            Estimate {
                partitions: vec![estimate],
            },
        ))
    }

    #[cfg(unix)]
    pub(in crate::observation_io) fn visit_stored_flag_batches(
        &self,
        request: &AccessRequest,
        selected_times: Option<TimeRuns>,
        mut visit: impl FnMut(
            &casa_observation::VisibilityBatch<'_>,
            &[u8],
        ) -> Result<bool, ObservationError>,
    ) -> Result<(), ObservationError> {
        let mut cursor = self.held_summary_cursor(request, selected_times)?;
        let estimate = Estimate {
            partitions: vec![cursor.estimate.clone()],
        };
        let mut buffers = BatchBuffers::with_envelope(estimate.peak_buffer_bytes());
        while matches!(cursor.step(), Step::Batch) {
            cursor.fill(&mut buffers)?;
            let batch = buffers
                .batch()
                .ok_or_else(|| invalid("the flag summary filled no batch"))?;
            // The ordinary visibility flags include absence from WEIGHT.
            // Flag reporting needs the separately decoded stored booleans.
            if !visit(&batch, &cursor.scratch.flag_bytes)? {
                break;
            }
        }
        Ok(())
    }

    #[cfg(unix)]
    fn held_summary_cursor(
        &self,
        request: &AccessRequest,
        selected_times: Option<TimeRuns>,
    ) -> Result<Msv4Cursor<'_>, ObservationError> {
        let (estimate, resolved) =
            estimate_with_times(self, request, request.partitions[0], selected_times)?;
        let mut cursor = Msv4Cursor::bind(self, request, estimate, resolved)?;
        let storage = Arc::new(ReplacingStore::new(self.directory.clone()).map_err(storage)?);
        if request.roles.uvw {
            cursor.held_uvw = Some(Box::new(cursor.arrays.uvw.with_storage(storage.clone())));
        }
        cursor.held_summary = Some(Box::new(HeldSummaryArrays {
            weights: cursor.arrays.weights.with_storage(storage.clone()),
            flags: request
                .roles
                .flags
                .then(|| cursor.arrays.flags.with_storage(storage.clone())),
            exposure: cursor
                .dataset
                .exposure
                .as_ref()
                .filter(|_| request.roles.exposure)
                .map(|array| array.with_storage(storage)),
        }));
        Ok(cursor)
    }
}

#[cfg(unix)]
struct HeldSummaryArrays {
    weights: Array<ReplacingStore>,
    flags: Option<Array<ReplacingStore>>,
    exposure: Option<Array<ReplacingStore>>,
}

/// Reusable decode storage for what cannot be decoded in place: the flag
/// bytes before their conversion to `bool`, the stored weights the flags
/// read when weights are not delivered, and the full correlation axis when
/// a subset is delivered.
#[derive(Default)]
struct Scratch {
    flag_bytes: Vec<u8>,
    values: Vec<Complex32>,
    weights: Vec<f32>,
}

impl Scratch {
    fn bytes(&self) -> usize {
        self.flag_bytes.capacity()
            + self.values.capacity() * size_of::<Complex32>()
            + self.weights.capacity() * size_of::<f32>()
    }
}

/// A bound traversal of one MSv4 dataset: whole times in time order.
pub struct Msv4Cursor<'o> {
    observation: &'o Msv4Observation,
    dataset: &'o Dataset,
    arrays: &'o GroupArrays,
    #[cfg(unix)]
    held_uvw: Option<Box<Array<ReplacingStore>>>,
    #[cfg(unix)]
    held_summary: Option<Box<HeldSummaryArrays>>,
    partition: PartitionId,
    roles: Roles,
    channels: Range<usize>,
    resolved: ResolvedRequest,
    /// The next dataset time to deliver, within `resolved.times`.
    next_time: usize,
    groups: Option<GroupIndex>,
    estimate: PartitionEstimate,
    counters: IoCounters,
    scratch: Scratch,
    chunk_rows: CachedRows,
}

impl<'o> Msv4Cursor<'o> {
    pub(super) fn bind(
        observation: &'o Msv4Observation,
        request: &AccessRequest,
        estimate: PartitionEstimate,
        resolved: ResolvedRequest,
    ) -> Result<Self, ObservationError> {
        let (dataset, _) = observation.dataset(estimate.partition)?;
        let arrays = &dataset.groups[resolved.data_group];
        let groups = GroupIndex::new(
            estimate.partition,
            request,
            observation.open.group_closure,
            &dataset.times,
            &arrays.fields,
            dataset.scans.as_deref(),
            &resolved.times,
        )?;
        let chunk_rows = if estimate.chunk_row_cache_bytes == 0 {
            CachedRows::default()
        } else {
            CachedRows::new(cache_layouts(
                &requested(dataset, arrays, request.roles),
                &request.channels,
                &resolved.times,
            )?)
        };
        Ok(Self {
            observation,
            dataset,
            arrays,
            #[cfg(unix)]
            held_uvw: None,
            #[cfg(unix)]
            held_summary: None,
            partition: estimate.partition,
            roles: request.roles,
            channels: request.channels.clone(),
            next_time: resolved.times.first().unwrap_or(0),
            resolved,
            groups,
            estimate,
            counters: IoCounters::default(),
            scratch: Scratch::default(),
            chunk_rows,
        })
    }
}

/// What a request reads: each variable decoded, whether it spans
/// frequency, or is UVW (its last axis whole), or is `[time, baseline]`, and
/// whether it is delivered (`WEIGHT` is decoded for the flags alone when
/// flags are read without weights).
#[derive(Clone, Copy)]
enum Extent {
    Cube,
    Uvw,
    TimeBaseline,
}

fn requested<'a>(
    dataset: &'a Dataset,
    arrays: &'a GroupArrays,
    roles: Roles,
) -> Vec<(Variable, &'a Array<ReadStore>, bool)> {
    let mut read = Vec::new();
    for (decoded, delivered, array, variable) in [
        (roles.values, true, Some(&arrays.values), Variable::Values),
        (roles.flags, true, Some(&arrays.flags), Variable::Flags),
        (
            roles.weights || roles.flags,
            roles.weights,
            Some(&arrays.weights),
            Variable::Weights,
        ),
        (roles.uvw, true, Some(&arrays.uvw), Variable::Uvw),
        (
            roles.time_centroid,
            true,
            dataset.centroid.as_ref(),
            Variable::Centroid,
        ),
        (
            roles.exposure,
            true,
            dataset.exposure.as_ref(),
            Variable::Exposure,
        ),
    ] {
        if let (true, Some(array)) = (decoded, array) {
            read.push((variable, array, delivered));
        }
    }
    read
}

/// What `request` costs on partition `id`: the chunks the traversal
/// touches and the elements they hold, modelled from the chunk grid, and
/// the grid's shape.
///
/// # Errors
///
/// When the request names an unknown partition, data group, channel or
/// product, asks for a role the dataset does not hold (`TIME_CENTROID`,
/// `EFFECTIVE_INTEGRATION_TIME`, `time.integration_time` or `scan_name`),
/// or budgets less than one time; unsupported when it asks for centroids
/// the dataset splits with `TIME_CENTROID_EXTRA_PRECISION`.
pub(super) fn estimate(
    observation: &Msv4Observation,
    request: &AccessRequest,
    id: PartitionId,
) -> Result<(PartitionEstimate, ResolvedRequest), ObservationError> {
    estimate_with_times(observation, request, id, None)
}

fn estimate_with_times(
    observation: &Msv4Observation,
    request: &AccessRequest,
    id: PartitionId,
    selected_times: Option<TimeRuns>,
) -> Result<(PartitionEstimate, ResolvedRequest), ObservationError> {
    let (dataset, entry) = observation.dataset(id)?;
    // The requested group's field at each time; a request naming no group
    // of the partition is refused by the resolution.
    let fields = entry
        .data_group(&request.data_group)
        .map_or(&[][..], |(index, _)| &dataset.groups[index].fields);
    let mut resolved = request.resolve(entry, &dataset.times, fields)?;
    if let Some(times) = selected_times {
        debug_assert_eq!(request.times, casa_observation::TimeSelection::All);
        debug_assert_eq!(request.fields, casa_observation::FieldSelection::All);
        resolved.times = times;
    }
    let arrays = &dataset.groups[resolved.data_group];
    let roles = request.roles;
    if roles.time_centroid && dataset.centroid_extra_precision {
        return Err(ObservationError::Unsupported {
            what: "an MSv4 TIME_CENTROID split with TIME_CENTROID_EXTRA_PRECISION: \
                   the profile carries one f64 offset per centroid",
        });
    }
    for (wanted, present, variable) in [
        (
            roles.time_centroid,
            dataset.centroid.is_some(),
            "TIME_CENTROID",
        ),
        (
            roles.exposure,
            dataset.exposure.is_some(),
            "EFFECTIVE_INTEGRATION_TIME",
        ),
        (
            roles.interval,
            dataset.interval_s.is_some(),
            "time.integration_time",
        ),
        (roles.scan, dataset.scans.is_some(), "scan_name"),
    ] {
        if wanted && !present {
            return Err(ObservationError::InvalidRequest {
                reason: format!("the dataset has no {variable}, which the request reads"),
            });
        }
    }
    // An MSv4 dataset holds weights and no sigmas: the sigma rule takes
    // its fallback, recorded, or is refused.
    let weights = match request.weights {
        WeightRequest::InverseSigmaSquared {
            fallback: SigmaFallback::Refuse,
        }
        | WeightRequest::Observed {
            fallback: SigmaFallback::Refuse,
        } if roles.weights => {
            return Err(ObservationError::InvalidRequest {
                reason: "an MSv4 dataset holds no sigmas for 1/sigma^2 weights, and the request \
                         names no fallback"
                    .to_string(),
            });
        }
        _ => WeightSource {
            rule: WeightRule::Stored,
            variable: entry.data_groups[resolved.data_group].weights.clone(),
            per_channel: true,
        },
    };
    let (times, baselines) = (resolved.times.len(), entry.baselines.len());
    let channels = request.channels.len();
    let scalars = [roles.time_centroid, roles.exposure]
        .into_iter()
        .filter(|wanted| *wanted)
        .count();
    let delivered = resolved.correlations.products(entry).len();
    let bytes_per_sample = roles.sample_bytes(channels, delivered, true, scalars);
    // The cursor's scratch: the flag bytes before their conversion; the
    // values of every stored product when a subset is delivered; and the
    // stored weights, unless they are decoded straight into the batch (the
    // flags read them too).
    let stored = channels * entry.correlations.len();
    let gathered = resolved.correlations.indices().is_some();
    let weights_in_scratch = (roles.flags && !roles.weights) || (roles.weights && gathered);
    let scratch_bytes_per_sample = stored
        * (usize::from(roles.flags)
            + usize::from(roles.values && gathered) * 8
            + usize::from(weights_in_scratch) * 4);
    // `time.integration_time` is one constant: no interval array.
    let bytes_per_time = roles.time_bytes(0);
    let held_per_time = baselines * (bytes_per_sample + scratch_bytes_per_sample) + bytes_per_time;
    let variables = requested(dataset, arrays, roles);
    let mut layouts = cache_layouts(&variables, &request.channels, &resolved.times)?;
    let mut cache_bytes = layouts
        .iter()
        .map(|layout| layout.capacity())
        .fold(0, usize::saturating_add);
    if request.batch_bytes.saturating_sub(held_per_time) < cache_bytes {
        // Existing small-budget requests still deliver batches, decoding the
        // shared chunks again when there is no room to keep a decoded row.
        layouts.fill(Default::default());
        cache_bytes = 0;
    }
    let times_per_batch = times_per_batch(request.batch_bytes - cache_bytes, held_per_time, times)?;
    let (mut batches, mut decode_units, mut decoded, mut selected) = (0, 0, 0, 0);
    let mut last_row_end = [0; chunk_rows::VARIABLES];
    for rows in resolved.times.blocks(times_per_batch) {
        batches += 1;
        for &(variable, array, delivered) in &variables {
            let extent = variable.extent();
            let index = variable as usize;
            let selection = subset(array, rows.clone(), &request.channels, extent);
            let read_start = rows.start.max(last_row_end[index]);
            if read_start < rows.end {
                let (units, elements) = if read_start == rows.start {
                    chunk_cost(array, &selection)?
                } else {
                    chunk_cost(
                        array,
                        &subset(array, read_start..rows.end, &request.channels, extent),
                    )?
                };
                decode_units += units;
                decoded += elements;
                last_row_end[index] = layouts[index].row_end(rows.end - 1);
            }
            selected += match (delivered, extent, resolved.correlations.indices()) {
                (false, ..) => 0,
                (true, Extent::Cube, Some(indices)) => {
                    selection.num_elements_usize() / entry.correlations.len() * indices.len()
                }
                (true, ..) => selection.num_elements_usize(),
            };
        }
    }
    let io_staging_bytes = if resolved.times.is_empty() {
        0
    } else {
        variables.iter().try_fold(0_usize, |most, &(_, array, _)| {
            Ok::<_, ObservationError>(most.max(chunk_staging_bytes(array)?))
        })?
    };
    let chunk = arrays.values.chunk_shape(&[0, 0, 0, 0]).map_err(storage)?;
    let estimate = PartitionEstimate {
        partition: id,
        times,
        time_runs: resolved.times.clone(),
        weights: roles.weights.then_some(weights),
        baselines,
        bytes_per_sample,
        bytes_per_time,
        scratch_bytes_per_sample,
        chunk_row_cache_bytes: cache_bytes,
        io_staging_bytes,
        decode_lane_bytes: io_staging_bytes,
        times_per_batch,
        batches,
        decode_units,
        decoded_elements: decoded,
        selected_elements: selected,
        natural_blocks: NaturalBlocks {
            times: chunk[0].get() as usize,
            channels: chunk[2].get() as usize,
        },
        padded_fraction: 0.0,
    };
    Ok((estimate, resolved))
}

fn chunk_staging_bytes<S>(array: &Array<S>) -> Result<usize, ObservationError> {
    stream_decode::chunk_staging_bytes(array)
}

/// The array subset of times `rows` and, for a cube, channels `channels`.
fn subset<S: ?Sized>(
    array: &Array<S>,
    rows: Range<usize>,
    channels: &Range<usize>,
    extent: Extent,
) -> ArraySubset {
    let shape = array.shape();
    let rows = rows.start as u64..rows.end as u64;
    match extent {
        Extent::Cube => ArraySubset::new_with_ranges(&[
            rows,
            0..shape[1],
            channels.start as u64..channels.end as u64,
            0..shape[3],
        ]),
        Extent::Uvw => ArraySubset::new_with_ranges(&[rows, 0..shape[1], 0..3]),
        Extent::TimeBaseline => ArraySubset::new_with_ranges(&[rows, 0..shape[1]]),
    }
}

/// The chunks `subset` touches and the elements those chunks hold.
fn chunk_cost<S: ?Sized>(
    array: &Array<S>,
    subset: &ArraySubset,
) -> Result<(usize, usize), ObservationError> {
    let chunks = array
        .chunks_in_array_subset(subset)
        .map_err(storage)?
        .ok_or_else(|| invalid("the chunk grid cannot be indexed"))?;
    let mut units = 0;
    let mut elements = 0;
    for indices in &chunks.indices() {
        let shape = array.chunk_shape(&indices).map_err(storage)?;
        units += 1;
        elements += shape.iter().map(|n| n.get() as usize).product::<usize>();
    }
    Ok((units, elements))
}

/// Keep products `keep` of every `[channel][stored]` cell of `source`.
fn gather<T: Copy>(source: &[T], stored: usize, keep: &[usize], target: &mut Vec<T>) {
    target.clear();
    target.reserve(source.len() / stored * keep.len());
    for cell in source.chunks_exact(stored) {
        target.extend(keep.iter().map(|&product| cell[product]));
    }
}

/// Fold stored flags and non-finite weights into the delivered flags.
/// Validate the external boolean bytes with a SIMD-friendly bitwise-OR sweep
/// before the straight-line fill.
fn fold_full_flags(
    bytes: &[u8],
    weights: &[f32],
    target: &mut Vec<bool>,
) -> Result<(), ObservationError> {
    if bytes.len() != weights.len() {
        return Err(invalid("FLAG and WEIGHT lengths differ"));
    }
    if bytes.iter().fold(0u8, |acc, &b| acc | b) > 1 {
        let byte = bytes
            .iter()
            .copied()
            .find(|&b| b > 1)
            .expect("bitwise OR > 1 implies some byte > 1");
        return Err(invalid(format!("FLAG byte {byte} is not a boolean")));
    }
    target.extend(
        bytes
            .iter()
            .zip(weights)
            .map(|(&byte, &weight)| byte != 0 || !weight.is_finite()),
    );
    Ok(())
}

impl Msv4Cursor<'_> {
    fn header(&self, times: usize) -> BatchHeader {
        BatchHeader {
            partition: self.partition,
            data_group: self.resolved.data_group,
            times,
            first_channel: self.channels.start,
            channels: self.channels.len(),
            correlations: self.resolved.correlations.clone(),
            roles: self.roles,
            weights_per_channel: true,
            // An MSv4 holds no sigmas: its weights are always the stored ones.
            weight_rule: WeightRule::Stored,
            interval: Sharing::Constant(self.dataset.interval_s.unwrap_or(f64::NAN)),
            exposure: Sharing::PerSample,
        }
    }

    fn fill_batch(
        &mut self,
        buffers: &mut BatchBuffers,
        rows: Range<usize>,
        executor: Option<&dyn ReadExecutor>,
    ) -> Result<(), ObservationError> {
        let dataset = self.dataset;
        let arrays = self.arrays;
        let catalogue = &self.observation.catalogue;
        let capacity = buffers.capacity_bytes();
        let header = self.header(rows.len());
        let mut fill = if self.estimate.chunk_row_cache_bytes == 0 {
            buffers.begin(header, catalogue)?
        } else {
            buffers.begin_with_limit(header, catalogue, self.estimate.buffer_bytes())?
        };
        let batch = fill.arrays();
        batch
            .time_offsets_s
            .extend_from_slice(&dataset.times[rows.clone()]);
        batch.field.extend_from_slice(&arrays.fields[rows.clone()]);
        if self.roles.scan {
            let scans = dataset.scans.as_ref().expect("checked at binding");
            batch.scan.extend_from_slice(&scans[rows.clone()]);
        }
        let decoded = self.decode_batch(batch, &rows, executor);
        let allocated = self.chunk_rows.bytes();
        debug_assert!(allocated <= self.estimate.chunk_row_cache_bytes);
        self.counters.peak_chunk_row_cache_bytes =
            self.counters.peak_chunk_row_cache_bytes.max(allocated);
        decoded?;
        if let Some(groups) = self.groups.as_mut() {
            groups.fragments(
                rows,
                catalogue.partition(self.partition).baselines.len(),
                &mut batch.fragments,
            );
        }
        self.counters.delivered_bytes += batch.values.len() * size_of::<Complex32>()
            + batch.flags.len()
            + batch.weights.len() * size_of::<f32>()
            + (batch.uvw.len() + batch.centroid_offsets_s.len() + batch.exposure_s.len())
                * size_of::<f64>();
        fill.finish()?;
        if self.estimate.chunk_row_cache_bytes != 0 {
            debug_assert!(
                buffers.capacity_bytes() + self.scratch.bytes() + allocated
                    <= self.estimate.held_bytes()
            );
        }
        if buffers.capacity_bytes() > capacity {
            self.counters.buffer_growths += 1;
        }
        Ok(())
    }

    /// Decode each requested variable's subset of times `rows` into
    /// `batch`: in place when every product is delivered, else the whole
    /// correlation axis into scratch and the delivered products gathered.
    fn decode_batch(
        &mut self,
        batch: &mut BatchArrays,
        rows: &Range<usize>,
        executor: Option<&dyn ReadExecutor>,
    ) -> Result<(), ObservationError> {
        if self.estimate.chunk_row_cache_bytes == 0 {
            self.decode_direct(batch, rows, executor)?;
        } else {
            self.decode_cached(batch, rows, executor)?;
        }
        self.finish_decoded_batch(batch)
    }

    fn decode_direct(
        &mut self,
        batch: &mut BatchArrays,
        rows: &Range<usize>,
        executor: Option<&dyn ReadExecutor>,
    ) -> Result<(), ObservationError> {
        let (dataset, arrays) = (self.dataset, self.arrays);
        let roles = self.roles;
        let keep = self.resolved.correlations.indices();
        let scratch = &mut self.scratch;
        let mut scheduler = JobScheduler {
            channels: &self.channels,
            rows,
            counters: &mut self.counters,
            jobs: Vec::new(),
        };
        if roles.values {
            let target = match keep {
                None => &mut batch.values,
                Some(_) => &mut scratch.values,
            };
            scheduler.push(Variable::Values, &arrays.values, target)?;
        }
        let weights_in_place = roles.weights && keep.is_none();
        if roles.weights || roles.flags {
            let target = if weights_in_place {
                &mut batch.weights
            } else {
                &mut scratch.weights
            };
            #[cfg(unix)]
            let held = self.held_summary.as_ref().map(|held| &held.weights);
            #[cfg(not(unix))]
            let held = None::<&Array<ReadStore>>;
            match held {
                Some(array) => scheduler.push(Variable::Weights, array, target)?,
                None => scheduler.push(Variable::Weights, &arrays.weights, target)?,
            }
        }
        if roles.flags {
            #[cfg(unix)]
            let held = self
                .held_summary
                .as_ref()
                .and_then(|held| held.flags.as_ref());
            #[cfg(not(unix))]
            let held = None::<&Array<ReadStore>>;
            match held {
                Some(array) => scheduler.push(Variable::Flags, array, &mut scratch.flag_bytes)?,
                None => scheduler.push(Variable::Flags, &arrays.flags, &mut scratch.flag_bytes)?,
            }
        }
        if roles.uvw {
            #[cfg(unix)]
            let held = self.held_uvw.as_deref();
            #[cfg(not(unix))]
            let held = None::<&Array<ReadStore>>;
            match held {
                Some(array) => scheduler.push(Variable::Uvw, array, &mut batch.uvw)?,
                None => scheduler.push(Variable::Uvw, &arrays.uvw, &mut batch.uvw)?,
            }
        }
        #[cfg(unix)]
        let held_exposure = self
            .held_summary
            .as_ref()
            .and_then(|held| held.exposure.as_ref());
        #[cfg(not(unix))]
        let held_exposure = None::<&Array<ReadStore>>;
        for (wanted, array, held, variable, target) in [
            (
                roles.time_centroid,
                dataset.centroid.as_ref(),
                None,
                Variable::Centroid,
                &mut batch.centroid_offsets_s,
            ),
            (
                roles.exposure,
                dataset.exposure.as_ref(),
                held_exposure,
                Variable::Exposure,
                &mut batch.exposure_s,
            ),
        ] {
            if let (true, Some(array)) = (wanted, array) {
                match held {
                    Some(array) => scheduler.push(variable, array, target)?,
                    None => scheduler.push(variable, array, target)?,
                }
            }
        }
        run_decode_jobs(scheduler.jobs, &self.observation.options, executor)
    }

    fn decode_cached(
        &mut self,
        batch: &mut BatchArrays,
        rows: &Range<usize>,
        executor: Option<&dyn ReadExecutor>,
    ) -> Result<(), ObservationError> {
        let (dataset, arrays) = (self.dataset, self.arrays);
        let roles = self.roles;
        let keep = self.resolved.correlations.indices();
        let scratch = &mut self.scratch;
        let mut decoder = BatchDecoder {
            options: &self.observation.options,
            executor,
            channels: &self.channels,
            rows,
            next_time: self.resolved.times.next_from(rows.end),
            cache: &mut self.chunk_rows,
            counters: &mut self.counters,
        };
        if roles.values {
            let target = match keep {
                None => &mut batch.values,
                Some(_) => &mut scratch.values,
            };
            decoder.read(Variable::Values, &arrays.values, target)?;
        }
        let weights_in_place = roles.weights && keep.is_none();
        if roles.weights || roles.flags {
            let target = if weights_in_place {
                &mut batch.weights
            } else {
                &mut scratch.weights
            };
            #[cfg(unix)]
            let held = self.held_summary.as_ref().map(|held| &held.weights);
            #[cfg(not(unix))]
            let held = None::<&Array<ReadStore>>;
            match held {
                Some(array) => decoder.read(Variable::Weights, array, target)?,
                None => decoder.read(Variable::Weights, &arrays.weights, target)?,
            }
        }
        if roles.flags {
            #[cfg(unix)]
            let held = self
                .held_summary
                .as_ref()
                .and_then(|held| held.flags.as_ref());
            #[cfg(not(unix))]
            let held = None::<&Array<ReadStore>>;
            match held {
                Some(array) => decoder.read(Variable::Flags, array, &mut scratch.flag_bytes)?,
                None => decoder.read(Variable::Flags, &arrays.flags, &mut scratch.flag_bytes)?,
            }
        }
        if roles.uvw {
            #[cfg(unix)]
            let held = self.held_uvw.as_deref();
            #[cfg(not(unix))]
            let held = None::<&Array<ReadStore>>;
            match held {
                Some(array) => decoder.read(Variable::Uvw, array, &mut batch.uvw)?,
                None => decoder.read(Variable::Uvw, &arrays.uvw, &mut batch.uvw)?,
            }
        }
        #[cfg(unix)]
        let held_exposure = self
            .held_summary
            .as_ref()
            .and_then(|held| held.exposure.as_ref());
        #[cfg(not(unix))]
        let held_exposure = None::<&Array<ReadStore>>;
        for (wanted, array, held, variable, target) in [
            (
                roles.time_centroid,
                dataset.centroid.as_ref(),
                None,
                Variable::Centroid,
                &mut batch.centroid_offsets_s,
            ),
            (
                roles.exposure,
                dataset.exposure.as_ref(),
                held_exposure,
                Variable::Exposure,
                &mut batch.exposure_s,
            ),
        ] {
            if let (true, Some(array)) = (wanted, array) {
                match held {
                    Some(array) => decoder.read(variable, array, target)?,
                    None => decoder.read(variable, array, target)?,
                }
            }
        }
        Ok(())
    }

    fn finish_decoded_batch(&mut self, batch: &mut BatchArrays) -> Result<(), ObservationError> {
        let roles = self.roles;
        let stored = self.arrays.values.shape()[3] as usize;
        let keep = self.resolved.correlations.indices();
        let scratch = &mut self.scratch;
        // Both decoders deliver storage order. Reorder only the output
        // triples, leaving any cached chunk in its original order.
        if roles.uvw && self.dataset.uvw_axes != [0, 1, 2] {
            let [u, v, w] = self.dataset.uvw_axes;
            for row in batch.uvw.as_chunks_mut::<3>().0 {
                *row = [row[u], row[v], row[w]];
            }
            self.counters.copied_elements += batch.uvw.len();
        }
        if let (true, Some(keep)) = (roles.values, keep) {
            gather(&scratch.values, stored, keep, &mut batch.values);
            self.counters.copied_elements += batch.values.len();
        }
        // The stored weights come first whenever flags are read: XRADIO pads
        // a cell no row filled with NaN and leaves its FLAG false, so a
        // non-finite stored weight marks an absent acquisition, and every
        // delivered flag carries it.
        let weights_in_place = roles.weights && keep.is_none();
        if roles.flags {
            let weights: &[f32] = if weights_in_place {
                &batch.weights
            } else {
                &scratch.weights
            };
            let flag = |byte: u8, weight: f32| match byte {
                0 => Ok(!weight.is_finite()),
                1 => Ok(true),
                _ => Err(invalid(format!("FLAG byte {byte} is not a boolean"))),
            };
            let cells = scratch
                .flag_bytes
                .chunks_exact(stored)
                .zip(weights.chunks_exact(stored));
            match keep {
                None => fold_full_flags(&scratch.flag_bytes, weights, &mut batch.flags)?,
                Some(keep) if self.resolved.flags_from_all => {
                    for (bytes, weights) in cells {
                        let mut any = false;
                        for (&byte, &weight) in bytes.iter().zip(weights) {
                            any |= flag(byte, weight)?;
                        }
                        batch.flags.extend(std::iter::repeat_n(any, keep.len()));
                    }
                }
                Some(keep) => {
                    for (bytes, weights) in cells {
                        for &product in keep {
                            batch.flags.push(flag(bytes[product], weights[product])?);
                        }
                    }
                }
            }
            self.counters.copied_elements += scratch.flag_bytes.len();
        }
        if let (true, Some(keep)) = (roles.weights, keep) {
            gather(&scratch.weights, stored, keep, &mut batch.weights);
            self.counters.copied_elements += batch.weights.len();
        }
        Ok(())
    }
}

struct JobScheduler<'a, 'b> {
    channels: &'b Range<usize>,
    rows: &'b Range<usize>,
    counters: &'b mut IoCounters,
    jobs: Vec<decode::ChunkSliceJob<'a>>,
}

impl<'a> JobScheduler<'a, '_> {
    fn push<T, S>(
        &mut self,
        variable: Variable,
        array: &'a Array<S>,
        target: &'a mut Vec<T>,
    ) -> Result<(), ObservationError>
    where
        T: bytemuck::Pod + Default,
        S: ReadableStorageTraits + ?Sized,
        Array<S>: IntoDecodeArray,
    {
        let width = size_of::<T>();
        let selected = subset(array, self.rows.clone(), self.channels, variable.extent());
        let elements = selected.num_elements_usize();
        self.counters.read_calls += 1;
        self.counters.decode_units += chunk_cost(array, &selected)?.0;
        if target.capacity() < elements {
            *target = Vec::new();
            target.reserve_exact(elements);
        }
        target.resize(elements, T::default());
        let destination = bytemuck::cast_slice_mut(target.as_mut_slice());
        push_time_chunk_jobs(
            ArrayTarget {
                array: array.as_decode_array(),
                data_type: variable.data_type(),
                element_bytes: width,
                extent: variable.extent(),
            },
            self.rows,
            self.channels,
            destination,
            &mut self.jobs,
        )
    }
}

impl VisibilityCursor for Msv4Cursor<'_> {
    fn catalogue(&self) -> &Arc<Catalogue> {
        &self.observation.catalogue
    }

    fn estimate(&self) -> &PartitionEstimate {
        &self.estimate
    }

    fn step(&mut self) -> Step {
        if let Some(key) = self.groups.as_mut().and_then(GroupIndex::pop_end) {
            return Step::GroupEnd(key);
        }
        if self.resolved.times.next_from(self.next_time).is_none() {
            self.chunk_rows = CachedRows::default();
            self.scratch = Scratch::default();
            Step::End
        } else {
            Step::Batch
        }
    }

    fn fill(&mut self, buffers: &mut BatchBuffers) -> Result<(), ObservationError> {
        self.fill_with(buffers, None)
    }

    fn fill_with(
        &mut self,
        buffers: &mut BatchBuffers,
        executor: Option<&dyn ReadExecutor>,
    ) -> Result<(), ObservationError> {
        let Some(rows) = self
            .resolved
            .times
            .block_at(self.next_time, self.estimate.times_per_batch)
        else {
            return Err(ObservationError::InvalidRequest {
                reason: "fill after the end of the traversal".to_string(),
            });
        };
        self.fill_batch(buffers, rows.clone(), executor)?;
        self.next_time = rows.end;
        self.counters.batches += 1;
        Ok(())
    }

    fn counters(&self) -> IoCounters {
        self.counters
    }
}

#[cfg(test)]
mod tests {
    use super::fold_full_flags;

    #[test]
    fn full_flags_validate_bytes_and_include_nonfinite_weights() {
        let mut flags = Vec::new();
        fold_full_flags(
            &[0, 1, 0, 0, 1, 0],
            &[1.0, 1.0, f32::NAN, f32::INFINITY, f32::NAN, -1.0],
            &mut flags,
        )
        .expect("valid flags");
        assert_eq!(flags, [false, true, true, true, true, false]);

        let error = fold_full_flags(&[0, 2], &[1.0, 1.0], &mut Vec::new())
            .expect_err("invalid boolean byte");
        assert!(error.to_string().contains("FLAG byte 2 is not a boolean"));
    }
}
