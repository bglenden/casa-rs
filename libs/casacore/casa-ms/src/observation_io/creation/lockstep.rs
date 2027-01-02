// SPDX-License-Identifier: LGPL-3.0-or-later
//! One partition read as one batch per selected data group for each range
//! of times: a traversal per group, each sized to the same whole times per
//! batch, the first with `first` roles and every other with its
//! visibilities only.

use casa_observation::{
    AccessRequest, BatchBuffers, CorrelationRequest, Grouping, Observation, ObservationError,
    PartitionId, ReadEvent, Roles, TimeSelection, VisibilityBatch, WeightRequest,
};

use crate::observation_io::update::request_error;

/// A further group's roles: its visibilities, beside the first group's
/// flags, weights, UVW and time auxiliaries.
const VISIBILITIES: Roles = Roles {
    values: true,
    flags: false,
    weights: false,
    uvw: false,
    time_centroid: false,
    interval: false,
    exposure: false,
    scan: false,
};

/// The weights alone, whose non-finite values are padding's one mark.
pub(crate) const WEIGHTS: Roles = Roles {
    values: false,
    flags: false,
    weights: true,
    uvw: false,
    time_centroid: false,
    interval: false,
    exposure: false,
    scan: false,
};

/// What a lockstep read delivered.
#[derive(Clone, Copy, Debug, Default)]
pub struct Read {
    /// Batches of each group.
    pub batches: usize,
    /// Samples of each group.
    pub samples: usize,
}

/// The reads of one partition in lockstep: a request per group, and what
/// each holds per time.
pub struct Sizing {
    requests: Vec<AccessRequest>,
    per_time: Vec<usize>,
    per_group_cache: Vec<usize>,
    staging: usize,
    max_staging: usize,
    chunk_row_cache: usize,
    weights_per_channel: bool,
    /// The partition's times.
    pub(crate) times: usize,
    /// The source's natural time block.
    natural: usize,
    /// The samples (baselines) of one time.
    pub(crate) samples_per_time: usize,
}

impl Sizing {
    /// The reads of partition `id` of `observation`, every channel and
    /// product of each of `groups`, the first with `first` roles and every
    /// other with its visibilities only.
    ///
    /// # Errors
    ///
    /// Any error estimating a group's traversal.
    pub fn of(
        observation: &dyn Observation,
        id: PartitionId,
        groups: &[String],
        first: Roles,
    ) -> Result<Self, ObservationError> {
        Self::with_weights(observation, id, groups, first, WeightRequest::Stored)
    }

    fn with_weights(
        observation: &dyn Observation,
        id: PartitionId,
        groups: &[String],
        first: Roles,
        weights: WeightRequest,
    ) -> Result<Self, ObservationError> {
        if groups.is_empty() {
            return Err(request_error(
                "a lockstep read selects at least one data group",
            ));
        }
        let catalogue = observation.catalogue();
        let entry = catalogue
            .partitions
            .get(id.0 as usize)
            .ok_or_else(|| request_error(format!("partition {} is out of range", id.0)))?;
        let channels = entry.frequencies_hz.len();
        let requests: Vec<AccessRequest> = groups
            .iter()
            .enumerate()
            .map(|(index, group)| AccessRequest {
                partitions: vec![id],
                data_group: group.clone(),
                roles: if index == 0 { first } else { VISIBILITIES },
                channels: 0..channels,
                times: TimeSelection::All,
                fields: casa_observation::FieldSelection::All,
                weights,
                correlations: CorrelationRequest::ALL,
                grouping: Grouping::None,
                batch_bytes: usize::MAX,
            })
            .collect();
        let mut sizing = Self {
            per_time: Vec::with_capacity(requests.len()),
            per_group_cache: Vec::with_capacity(requests.len()),
            staging: 0,
            max_staging: 0,
            chunk_row_cache: 0,
            weights_per_channel: true,
            requests: Vec::new(),
            times: 0,
            natural: 1,
            samples_per_time: entry.baselines.len(),
        };
        for (index, request) in requests.iter().enumerate() {
            let estimated = observation.estimate(request)?;
            let estimate = estimated
                .partitions
                .first()
                .ok_or_else(|| request_error("an estimate returned no partition"))?;
            sizing.per_time.push(estimate.held_bytes_per_time());
            sizing.per_group_cache.push(estimate.chunk_row_cache_bytes);
            sizing.staging = sizing.staging.saturating_add(estimate.io_staging_bytes);
            sizing.max_staging = sizing.max_staging.max(estimate.io_staging_bytes);
            sizing.chunk_row_cache = sizing
                .chunk_row_cache
                .saturating_add(estimate.chunk_row_cache_bytes);
            if index == 0 {
                if let Some(weight_source) = &estimate.weights {
                    sizing.weights_per_channel = weight_source.per_channel;
                }
                sizing.times = estimate.times;
                sizing.natural = estimate.natural_blocks.times;
            } else if estimate.times != sizing.times {
                return Err(request_error(format!(
                    "data group {} has {} times, expected {} for lockstep reading",
                    request.data_group, estimate.times, sizing.times
                )));
            }
        }
        sizing.requests = requests;
        Ok(sizing)
    }

    /// One integration: what one time of every group's batches holds.
    #[must_use]
    pub fn integration(&self) -> usize {
        self.per_time
            .iter()
            .copied()
            .fold(0usize, usize::saturating_add)
    }

    /// Transient read-session staging held concurrently across every group's traversal.
    #[must_use]
    pub fn staging(&self) -> usize {
        self.staging
    }

    /// Largest single-group transient decode staging (for sequential cursors
    /// that drop scratch between groups).
    #[must_use]
    pub fn max_staging(&self) -> usize {
        self.max_staging
    }

    /// Retained chunk-row cache bytes across all groups' traversals.
    #[must_use]
    pub fn chunk_row_cache(&self) -> usize {
        self.chunk_row_cache
    }

    /// Whether the first group's weights vary by channel.
    #[must_use]
    pub fn weights_per_channel(&self) -> bool {
        self.weights_per_channel
    }

    /// Number of times in the partition.
    #[must_use]
    pub fn times(&self) -> usize {
        self.times
    }

    /// Number of baselines (samples) per time.
    #[must_use]
    pub fn samples_per_time(&self) -> usize {
        self.samples_per_time
    }

    /// Whole times per batch within `budget`, a multiple of `chunk` times
    /// where that fits (with `None` the source's natural block).
    #[must_use]
    pub fn times_per_batch(&self, budget: usize, chunk: Option<usize>) -> usize {
        let chunk = chunk.unwrap_or(self.natural).max(1);
        times_per_batch(budget, self.integration(), chunk, self.times)
    }
}

/// Read partition `id` of `observation`, every channel and product of
/// each of `groups`, handing `each` one batch per group for each range of
/// times, in time order. The batches hold whole times, `budget` bytes of
/// them for all groups together, and a multiple of `chunk` times where
/// that fits: the destination's chunk, or with `None` the source's natural
/// time block, so that no unit is decoded twice.
pub fn read(
    observation: &dyn Observation,
    id: PartitionId,
    groups: &[String],
    first: Roles,
    batching: (usize, Option<usize>),
    each: impl FnMut(&[VisibilityBatch<'_>]) -> Result<(), ObservationError>,
) -> Result<Read, ObservationError> {
    read_with_weights(
        observation,
        id,
        groups,
        (first, WeightRequest::Stored),
        batching,
        each,
    )
}

/// Read in lockstep with an explicit rule for the first data group's weights.
///
/// # Errors
/// As [`read`], including an unavailable requested weight source.
pub fn read_with_weights(
    observation: &dyn Observation,
    id: PartitionId,
    groups: &[String],
    (first, weights): (Roles, WeightRequest),
    (budget, chunk): (usize, Option<usize>),
    mut each: impl FnMut(&[VisibilityBatch<'_>]) -> Result<(), ObservationError>,
) -> Result<Read, ObservationError> {
    let mut sizing = Sizing::with_weights(observation, id, groups, first, weights)?;
    let times = sizing.times_per_batch(budget, chunk);
    let mut requests = std::mem::take(&mut sizing.requests);
    for ((request, &bytes), &cache) in requests
        .iter_mut()
        .zip(&sizing.per_time)
        .zip(&sizing.per_group_cache)
    {
        request.batch_bytes = bytes.saturating_mul(times).saturating_add(cache);
    }
    let mut traversals = requests
        .iter()
        .map(|request| observation.bind_read(request))
        .collect::<Result<Vec<_>, _>>()?;
    let mut buffers: Vec<BatchBuffers> = groups.iter().map(|_| BatchBuffers::default()).collect();
    let mut read = Read::default();
    loop {
        let mut lockstep = Vec::with_capacity(groups.len());
        let mut ended = 0;
        for (traversal, buffer) in traversals.iter_mut().zip(buffers.iter_mut()) {
            match traversal.next(buffer)? {
                Some(ReadEvent::Batch(batch)) => lockstep.push(batch),
                Some(ReadEvent::GroupEnd(_)) => {
                    return Err(request_error(
                        "a conversion traversal delivered a group end",
                    ));
                }
                None => ended += 1,
            }
        }
        if ended == groups.len() {
            return Ok(read);
        }
        if ended > 0 {
            return Err(request_error("the data groups' traversals ended apart"));
        }
        verify_lockstep(&lockstep)?;
        read.batches = read
            .batches
            .checked_add(1)
            .ok_or_else(|| request_error("lockstep batch count overflows usize"))?;
        read.samples = read
            .samples
            .checked_add(lockstep[0].samples())
            .ok_or_else(|| request_error("lockstep sample count overflows usize"))?;
        each(&lockstep)?;
    }
}

fn same_time(a: f64, b: f64) -> bool {
    (a.is_nan() && b.is_nan()) || a == b
}

fn verify_lockstep(batches: &[VisibilityBatch<'_>]) -> Result<(), ObservationError> {
    let Some((first, rest)) = batches.split_first() else {
        return Err(request_error("a lockstep read delivered no batch"));
    };
    let first_offsets = first.time.offsets_s();
    for other in rest {
        let aligned = other.partition == first.partition
            && other.times() == first.times()
            && other.baselines == first.baselines
            && other.channels() == first.channels()
            && other.correlations == first.correlations
            && other.time.reference() == first.time.reference()
            && other.time.origin() == first.time.origin()
            && other.time.offsets_s().len() == first_offsets.len()
            && other
                .time
                .offsets_s()
                .iter()
                .zip(first_offsets)
                .all(|(&a, &b)| same_time(a, b));
        if !aligned {
            return Err(request_error(
                "the data groups' traversals delivered misaligned batches",
            ));
        }
    }
    Ok(())
}

/// Whole times per batch for `budget` bytes of `bytes_per_time` each: a
/// multiple of `chunk` times where that fits, so that no chunk is held,
/// and never more than the partition's `total`. A budget below one time
/// still reads one (a plan refuses it first: `CreationPlan::new`).
fn times_per_batch(budget: usize, bytes_per_time: usize, chunk: usize, total: usize) -> usize {
    let chunk = chunk.max(1);
    let fit = (budget / bytes_per_time.max(1)).max(1);
    let aligned = if fit >= chunk { fit - fit % chunk } else { fit };
    aligned.min(total.max(1))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::{Arc, Mutex};

    use casa_core::Correlation;
    use casa_core::measures::direction::{DirectionRef, MDirection};
    use casa_core::measures::frequency::FrequencyRef;
    use casa_core::measures::position::MPosition;
    use casa_core::measures::{EpochRef, MjdHighPrec};
    use casa_core::quanta::Quantity;
    use casa_observation::{
        AccessRequest, AntennaEntry, AntennaId, BatchBuffers, BatchHeader, Catalogue,
        CorrelationAxis, DataGroupEntry, Estimate, FieldEntry, FieldId, FieldSelection,
        FragmentPosition, GroupFragment, GroupKey, Grouping, IoCounters, NaturalBlocks,
        Observation, ObservationEntry, ObservationError, ObservationId, OrderedBaseline,
        PartitionEntry, PartitionEstimate, PartitionId, PointingRequest, PointingSeries, Roles,
        Sharing, Step, TimeBaselineGrid, TimeRuns, Traversal, UvwFrame, VisibilityCursor,
        VisibilityUnits, WeightRule, WindowEntry, WindowId,
    };
    use num_complex::Complex32;

    use super::{Sizing, read, times_per_batch};

    #[test]
    fn batches_hold_whole_chunks_of_times_where_the_budget_allows() {
        assert_eq!(times_per_batch(1000, 10, 5, 100), 100, "the partition fits");
        assert_eq!(times_per_batch(470, 10, 5, 100), 45, "whole chunks");
        assert_eq!(times_per_batch(30, 10, 5, 100), 3, "less than a chunk");
        assert_eq!(times_per_batch(5, 10, 5, 100), 1, "at least one time");
        assert_eq!(times_per_batch(100, 0, 0, 0), 1, "zero chunk/bytes/total");
    }

    struct StubCursor {
        catalogue: Arc<Catalogue>,
        estimate: PartitionEstimate,
        data_group: usize,
        roles: Roles,
        times: Vec<f64>,
        done: bool,
    }

    impl VisibilityCursor for StubCursor {
        fn catalogue(&self) -> &Arc<Catalogue> {
            &self.catalogue
        }

        fn estimate(&self) -> &PartitionEstimate {
            &self.estimate
        }

        fn step(&mut self) -> Step {
            if self.done {
                Step::End
            } else {
                self.done = true;
                Step::Batch
            }
        }

        fn fill(&mut self, buffers: &mut BatchBuffers) -> Result<(), ObservationError> {
            let header = BatchHeader {
                partition: PartitionId(0),
                data_group: self.data_group,
                times: self.times.len(),
                first_channel: 0,
                channels: 1,
                correlations: CorrelationAxis::All,
                roles: self.roles,
                weights_per_channel: false,
                weight_rule: WeightRule::Stored,
                interval: Sharing::Constant(1.0),
                exposure: Sharing::Constant(1.0),
            };
            let mut fill = buffers.begin(header, &self.catalogue)?;
            let arrays = fill.arrays();
            arrays.time_offsets_s.extend_from_slice(&self.times);
            arrays
                .field
                .extend(std::iter::repeat_n(FieldId(0), self.times.len()));
            if self.roles.values {
                arrays.values.extend(std::iter::repeat_n(
                    Complex32::new(1.0, 0.0),
                    self.times.len(),
                ));
            }
            arrays.fragments.push(GroupFragment {
                key: GroupKey {
                    partition: PartitionId(0),
                    field: None,
                    scan: None,
                    bin: 0,
                },
                samples: 0..self.times.len(),
                position: FragmentPosition::Whole,
                clipped: false,
            });
            fill.finish()
        }

        fn counters(&self) -> IoCounters {
            IoCounters::default()
        }
    }

    struct StubObservation {
        catalogue: Arc<Catalogue>,
        group_times: BTreeMap<String, Vec<f64>>,
        estimate_times: BTreeMap<String, usize>,
        cache_bytes: BTreeMap<String, usize>,
        bound_budgets: Mutex<Vec<(String, usize)>>,
    }

    impl StubObservation {
        fn new(
            group_times: BTreeMap<String, Vec<f64>>,
            estimate_times: BTreeMap<String, usize>,
            cache_bytes: BTreeMap<String, usize>,
        ) -> Self {
            let data_groups = group_times
                .keys()
                .map(|name| DataGroupEntry {
                    name: name.clone(),
                    visibilities: name.clone(),
                    flags: "FLAG".into(),
                    weights: "WEIGHT".into(),
                    uvw: "UVW".into(),
                    units: VisibilityUnits::Undeclared,
                    uvw_frame: UvwFrame {
                        effective: DirectionRef::J2000,
                        stored_label: Some(DirectionRef::J2000),
                    },
                })
                .collect();
            let antenna = |name: &str| AntennaEntry {
                name: name.into(),
                station: String::new(),
                mount: String::new(),
                position: MPosition::new_itrf(0.0, 0.0, 0.0),
                dish_diameter: Quantity::new(12.0, "m").expect("m"),
                flagged: Some(false),
            };
            let partition = PartitionEntry {
                spectral_window: "SPW0".into(),
                window: WindowId(0),
                frequencies_hz: vec![1.0e9],
                frequency_frame: FrequencyRef::TOPO,
                channel_widths_hz: vec![1.0e6],
                correlations: vec![Correlation::XX],
                intents: Vec::new(),
                observation: ObservationId(0),
                feeds: Some([0, 0]),
                fields: vec![FieldId(0)],
                scans: Vec::new(),
                baselines: vec![OrderedBaseline {
                    antenna1: AntennaId(0),
                    antenna2: AntennaId(1),
                }],
                time_scale: EpochRef::UTC,
                time_origin: MjdHighPrec::new(60_000.0, 0.0),
                data_groups,
                receptors: BTreeMap::new(),
                states: Vec::new(),
                processor: None,
            };
            Self {
                catalogue: Arc::new(Catalogue {
                    antennas: vec![antenna("A0"), antenna("A1")],
                    fields: vec![FieldEntry {
                        name: "F0".into(),
                        code: Some(String::new()),
                        phase_centre: MDirection::from_angles(0.0, 0.0, DirectionRef::J2000),
                        delay_centre: None,
                        reference_centre: None,
                        reference_epoch: None,
                        source: None,
                        source_name: None,
                        flagged: Some(false),
                        ephemeris: None,
                    }],
                    observations: vec![ObservationEntry {
                        telescope: "TEST".into(),
                        observers: Vec::new(),
                        project: String::new(),
                        execution_block: None,
                        session_reference: None,
                        scheduling_block: None,
                        time_range: None,
                        release_date: None,
                        flagged: Some(false),
                    }],
                    windows: vec![WindowEntry {
                        name: "SPW0".into(),
                        reference_frequency: None,
                        total_bandwidth_hz: Some(1.0e6),
                        effective_bandwidths_hz: None,
                        resolutions_hz: None,
                        net_sideband: None,
                        if_chain: None,
                        frequency_group: None,
                        frequency_group_name: None,
                        flagged: Some(false),
                    }],
                    partitions: vec![partition],
                    ..Catalogue::default()
                }),
                group_times,
                estimate_times,
                cache_bytes,
                bound_budgets: Mutex::new(Vec::new()),
            }
        }
    }

    impl Observation for StubObservation {
        fn catalogue(&self) -> &Arc<Catalogue> {
            &self.catalogue
        }

        fn grid(
            &self,
            _partition: PartitionId,
            _data_group: &str,
        ) -> Result<TimeBaselineGrid, ObservationError> {
            unreachable!("not used by lockstep tests")
        }

        fn group_keys(
            &self,
            _partition: PartitionId,
            _data_group: &str,
            _grouping: Grouping,
            _fields: &FieldSelection,
        ) -> Result<Option<Vec<Option<GroupKey>>>, ObservationError> {
            Ok(None)
        }

        fn pointing(&self, _request: &PointingRequest) -> Result<PointingSeries, ObservationError> {
            unreachable!("not used by lockstep tests")
        }

        fn pointing_bytes(&self) -> Result<usize, ObservationError> {
            Ok(0)
        }

        fn estimate(&self, request: &AccessRequest) -> Result<Estimate, ObservationError> {
            let times = *self
                .estimate_times
                .get(&request.data_group)
                .expect("group estimate");
            let cache = self
                .cache_bytes
                .get(&request.data_group)
                .copied()
                .unwrap_or(0);
            Ok(Estimate {
                partitions: vec![PartitionEstimate {
                    partition: PartitionId(0),
                    times,
                    time_runs: TimeRuns::whole(0..times),
                    weights: None,
                    baselines: 1,
                    bytes_per_sample: 64,
                    bytes_per_time: 16,
                    scratch_bytes_per_sample: 0,
                    chunk_row_cache_bytes: cache,
                    io_staging_bytes: 0,
                    decode_lane_bytes: 0,
                    times_per_batch: times.max(1),
                    batches: usize::from(times > 0),
                    decode_units: 1,
                    decoded_elements: times,
                    selected_elements: times,
                    natural_blocks: NaturalBlocks {
                        times: 1,
                        channels: 1,
                    },
                    padded_fraction: 0.0,
                }],
            })
        }

        fn bind_read(&self, request: &AccessRequest) -> Result<Traversal<'_>, ObservationError> {
            self.bound_budgets
                .lock()
                .expect("lock")
                .push((request.data_group.clone(), request.batch_bytes));
            let estimate = self.estimate(request)?;
            let part_estimate = estimate.partitions[0].clone();
            let data_group = self.catalogue.partitions[0]
                .data_group(&request.data_group)
                .expect("group index")
                .0;
            let cursor = StubCursor {
                catalogue: Arc::clone(&self.catalogue),
                estimate: part_estimate,
                data_group,
                roles: request.roles,
                times: self
                    .group_times
                    .get(&request.data_group)
                    .expect("group times")
                    .clone(),
                done: false,
            };
            Ok(Traversal::new(vec![Box::new(cursor)], estimate))
        }
    }

    #[test]
    fn lockstep_rejects_empty_groups_and_time_count_mismatches() {
        let obs = StubObservation::new(
            BTreeMap::from([
                ("base".into(), vec![1.0, 2.0]),
                ("corrected".into(), vec![1.0]),
            ]),
            BTreeMap::from([("base".into(), 2), ("corrected".into(), 1)]),
            BTreeMap::new(),
        );
        assert!(Sizing::of(&obs, PartitionId(0), &[], Roles::ALL).is_err());
        let groups = ["base".to_string(), "corrected".to_string()];
        let err = Sizing::of(&obs, PartitionId(0), &groups, Roles::ALL)
            .err()
            .expect("mismatched times");
        assert!(
            matches!(err, ObservationError::InvalidRequest { .. }),
            "{err:?}"
        );
    }

    #[test]
    fn lockstep_rejects_misaligned_batches_and_adds_chunk_row_cache_to_budget() {
        let obs = StubObservation::new(
            BTreeMap::from([
                ("base".into(), vec![1.0, 2.0]),
                ("corrected".into(), vec![1.0, 3.0]),
            ]),
            BTreeMap::from([("base".into(), 2), ("corrected".into(), 2)]),
            BTreeMap::from([("base".into(), 500), ("corrected".into(), 100)]),
        );
        let groups = ["base".to_string(), "corrected".to_string()];
        let mut called = false;
        let err = read(
            &obs,
            PartitionId(0),
            &groups,
            super::VISIBILITIES,
            (10_000, None),
            |_| {
                called = true;
                Ok(())
            },
        )
        .expect_err("misaligned timestamps must fail");
        assert!(!called, "callback must not run on misaligned batches");
        assert!(
            matches!(err, ObservationError::InvalidRequest { .. }),
            "{err:?}"
        );
        let budgets = obs.bound_budgets.lock().expect("lock");
        assert_eq!(
            *budgets,
            vec![
                ("base".to_string(), 80 * 2 + 500),
                ("corrected".to_string(), 80 * 2 + 100),
            ]
        );
    }
}
