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
        let entry = observation.catalogue().partition(id);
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
            let estimate = &observation.estimate(request)?.partitions[0];
            sizing.per_time.push(estimate.held_bytes_per_time());
            sizing.staging = sizing.staging.saturating_add(estimate.io_staging_bytes);
            sizing.max_staging = sizing.max_staging.max(estimate.io_staging_bytes);
            sizing.chunk_row_cache = sizing
                .chunk_row_cache
                .saturating_add(estimate.chunk_row_cache_bytes);
            if index == 0
                && let Some(weight_source) = &estimate.weights
            {
                sizing.weights_per_channel = weight_source.per_channel;
            }
            sizing.times = estimate.times;
            sizing.natural = estimate.natural_blocks.times;
        }
        sizing.requests = requests;
        Ok(sizing)
    }

    /// One integration: what one time of every group's batches holds.
    #[must_use]
    pub fn integration(&self) -> usize {
        self.per_time.iter().sum()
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
    for (request, bytes) in requests.iter_mut().zip(&sizing.per_time) {
        request.batch_bytes = bytes * times;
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
        read.batches += 1;
        read.samples += lockstep[0].samples();
        each(&lockstep)?;
    }
}

/// Whole times per batch for `budget` bytes of `bytes_per_time` each: a
/// multiple of `chunk` times where that fits, so that no chunk is held,
/// and never more than the partition's `total`. A budget below one time
/// still reads one (a plan refuses it first: `CreationPlan::new`).
fn times_per_batch(budget: usize, bytes_per_time: usize, chunk: usize, total: usize) -> usize {
    let fit = (budget / bytes_per_time.max(1)).max(1);
    let aligned = if fit >= chunk { fit - fit % chunk } else { fit };
    aligned.min(total.max(1))
}

#[cfg(test)]
mod tests {
    use super::times_per_batch;

    #[test]
    fn batches_hold_whole_chunks_of_times_where_the_budget_allows() {
        assert_eq!(times_per_batch(1000, 10, 5, 100), 100, "the partition fits");
        assert_eq!(times_per_batch(470, 10, 5, 100), 45, "whole chunks");
        assert_eq!(times_per_batch(30, 10, 5, 100), 3, "less than a chunk");
        assert_eq!(times_per_batch(5, 10, 5, 100), 1, "at least one time");
    }
}
