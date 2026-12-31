// SPDX-License-Identifier: LGPL-3.0-or-later
//! The observation boundary: an opened observation estimates and binds
//! traversals, and a traversal's cursors fill batches.

use std::sync::Arc;

use crate::ObservationError;
use crate::buffers::BatchBuffers;
use crate::catalogue::{Catalogue, PartitionId};
use crate::creation::TimeBaselineGrid;
use crate::grouping::{GroupKey, ReadEvent};
use crate::pointing::{PointingRequest, PointingSeries};
use crate::pool::{BufferPool, FilledBatch};
use crate::request::{AccessRequest, Estimate, Grouping, IoCounters, PartitionEstimate};
use crate::selection::FieldSelection;

/// An opened observation, whatever stores it.
///
/// This is the one interface algorithm code sees: the catalogue to plan
/// from, [`Self::estimate`] to cost a batch shape before reading anything,
/// and [`Self::bind_read`] for each traversal it needs. Choosing a backend
/// and its storage options happens when the observation is opened, outside
/// the algorithm; afterwards the algorithm handles only the [`Catalogue`],
/// [`AccessRequest`]s, the bound [`Traversal`] and [`VisibilityBatch`]
/// views. Dispatch to the store happens once per bind and once per batch,
/// never per element.
///
/// [`VisibilityBatch`]: crate::VisibilityBatch
pub trait Observation: Sync {
    /// The observation's catalogue, shared with every batch it delivers.
    fn catalogue(&self) -> &Arc<Catalogue>;

    /// What `request` would cost, from the catalogue and the store's
    /// geometry alone: no payload is read. Binding the same request
    /// returns the same estimate.
    ///
    /// # Errors
    ///
    /// As [`Self::bind_read`].
    fn estimate(&self, request: &AccessRequest) -> Result<Estimate, ObservationError>;

    /// Bind a traversal of `request`: one cursor per requested partition,
    /// each `Send`, so threads can share the observation by reference and
    /// run partitions in parallel.
    ///
    /// # Errors
    ///
    /// When the request names something the observation does not have,
    /// asks for a role the store does not hold, needs a profile the
    /// store's adapter does not implement, or budgets less than one time.
    /// Nothing has been read.
    fn bind_read(&self, request: &AccessRequest) -> Result<Traversal<'_>, ObservationError>;

    /// The sample grid of partition `id` as data group `data_group` places
    /// it (its fields), for a producer to declare when it writes the
    /// partition elsewhere: from the store's index, reading no payload.
    ///
    /// # Errors
    ///
    /// When the observation has no such partition or data group, or the
    /// partition is not one grid: no scan at each time, or acquisitions of
    /// more than one integration interval.
    fn grid(&self, id: PartitionId, data_group: &str)
    -> Result<TimeBaselineGrid, ObservationError>;

    /// The scientific group of each of partition `id`'s grid times that
    /// `fields` holds under `grouping`, as data group `data_group` places
    /// them (its fields), keyed as a traversal keys them (over the grid's
    /// field-selected times, whatever its time selection: bins count from
    /// the first such time of their key, [`GroupKey`]); `None` for a time
    /// `fields` excludes, and `None` overall when
    /// `grouping` asks for no groups. From the store's index, reading no
    /// payload. A [`TimeSplit`](crate::TimeSplit) counts the groups its
    /// cuts divide from these.
    ///
    /// # Errors
    ///
    /// When the observation has no such partition or data group, or
    /// `grouping` cannot key its times (by scan, when the store names none;
    /// by a time bin that is not positive).
    fn group_keys(
        &self,
        id: PartitionId,
        data_group: &str,
        grouping: Grouping,
        fields: &FieldSelection,
    ) -> Result<Option<Vec<Option<GroupKey>>>, ObservationError>;

    /// Partition `request.partition`'s pointing samples for
    /// `request.antennas` over `request.times`, reading no visibility
    /// payload ([`PointingSeries::bracket`] answers queries). A store
    /// without pointing gives no samples.
    ///
    /// An antenna's pointing is a property of the antenna and the time: the
    /// partition names the time system `request.times` are in and the
    /// antennas a store may answer for, so two partitions of one time
    /// system give the same samples for the same antennas and times, and a
    /// caller may keep one answer for both.
    ///
    /// # Errors
    ///
    /// [`ObservationError::OverBudget`] for pointing beyond the request's
    /// budget; [`ObservationError::InvalidRequest`] for an unknown
    /// partition or antenna, or times that are not a finite span;
    /// [`ObservationError::Unsupported`] for pointing the
    /// boundary does not carry (an MSv4 target, samples in several frames,
    /// an MSv4 frame or polynomial its reader does not take);
    /// [`ObservationError::InvalidStore`] for malformed pointing, including
    /// an MSv2 row of more polynomial terms than its reader takes.
    fn pointing(&self, request: &PointingRequest) -> Result<PointingSeries, ObservationError>;

    /// Pointing samples for A/W projection at the visibility time. MSv2
    /// defines coverage using the order and intervals of its POINTING rows.
    /// Stores without that information use their ordinary pointing samples.
    ///
    /// # Errors
    ///
    /// The same read and budget errors as [`Self::pointing`].
    fn aw_pointing(&self, request: &PointingRequest) -> Result<PointingSeries, ObservationError> {
        self.pointing(request)
    }

    /// The most bytes one pointing query ([`Self::pointing`]) reads and
    /// holds, whatever its partition, antennas and times: a
    /// [`PointingRequest::budget_bytes`] no query is refused for. Zero for
    /// a store without pointing.
    ///
    /// # Errors
    ///
    /// When the store's pointing cannot be read.
    fn pointing_bytes(&self) -> Result<usize, ObservationError>;
}

/// A bound traversal of one partition of an [`Observation`].
pub type BoundCursor<'o> = Box<dyn VisibilityCursor + Send + 'o>;

/// A bound traversal: one cursor per requested partition, in request order,
/// and the estimate binding confirmed.
///
/// A sequential consumer reads the partitions one after another through
/// [`Self::next`] or [`Self::next_owned`]; a parallel consumer takes the
/// cursors and gives each a thread.
pub struct Traversal<'o> {
    /// The cursors, one per partition.
    pub cursors: Vec<BoundCursor<'o>>,
    /// What the traversal will cost.
    pub estimate: Estimate,
    current: usize,
}

/// Whose turn it is in a traversal.
enum Turn {
    /// Cursor `index` has a batch to fill.
    Batch(usize),
    /// A group's input is complete.
    GroupEnd(GroupKey),
    /// Every cursor is exhausted.
    End,
}

impl<'o> Traversal<'o> {
    /// A traversal of `cursors` with `estimate`.
    #[must_use]
    pub fn new(cursors: Vec<BoundCursor<'o>>, estimate: Estimate) -> Self {
        Self {
            cursors,
            estimate,
            current: 0,
        }
    }

    /// The next turn, after moving past exhausted cursors.
    fn turn(&mut self) -> Turn {
        while let Some(cursor) = self.cursors.get_mut(self.current) {
            match cursor.step() {
                Step::End => self.current += 1,
                Step::GroupEnd(key) => return Turn::GroupEnd(key),
                Step::Batch => return Turn::Batch(self.current),
            }
        }
        Turn::End
    }

    /// The next event of the partitions in order, borrowing `buffers`.
    ///
    /// # Errors
    ///
    /// As [`VisibilityCursor::fill`].
    pub fn next<'b>(
        &'b mut self,
        buffers: &'b mut BatchBuffers,
    ) -> Result<Option<ReadEvent<'b>>, ObservationError> {
        self.next_with(buffers, None)
    }

    /// The next event of the partitions in order, borrowing `buffers`,
    /// decoding parallelizable chunk work on `executor` when given.
    ///
    /// # Errors
    ///
    /// As [`VisibilityCursor::fill_with`].
    pub fn next_with<'b>(
        &'b mut self,
        buffers: &'b mut BatchBuffers,
        executor: Option<&dyn ReadExecutor>,
    ) -> Result<Option<ReadEvent<'b>>, ObservationError> {
        match self.turn() {
            Turn::End => Ok(None),
            Turn::GroupEnd(key) => Ok(Some(ReadEvent::GroupEnd(key))),
            Turn::Batch(index) => {
                buffers.clear();
                self.cursors[index].fill_with(buffers, executor)?;
                let buffers: &'b BatchBuffers = buffers;
                buffers
                    .batch()
                    .map(|batch| Some(ReadEvent::Batch(batch)))
                    .ok_or_else(unfinished)
            }
        }
    }

    /// The next event of the partitions in order, a batch filled into a
    /// buffer of `pool` ([`VisibilityCursor::next_owned`]).
    ///
    /// # Errors
    ///
    /// As [`VisibilityCursor::fill`]; the buffer goes back to the pool.
    pub fn next_owned(&mut self, pool: &BufferPool) -> Result<OwnedEvent, ObservationError> {
        match self.turn() {
            Turn::End => Ok(OwnedEvent::End),
            Turn::GroupEnd(key) => Ok(OwnedEvent::GroupEnd(key)),
            Turn::Batch(index) => {
                let cursor = &mut self.cursors[index];
                pool.fill(|buffers| cursor.fill(buffers))
                    .map(OwnedEvent::Batch)
            }
        }
    }

    /// What every cursor has read so far, summed.
    #[must_use]
    pub fn counters(&self) -> IoCounters {
        let mut total = IoCounters::default();
        for cursor in &self.cursors {
            total.add(cursor.counters());
        }
        total
    }
}

/// Bounded worker executor provided by a consumer so storage cursors can
/// decode independent chunk subsets in parallel without falling back to an
/// unbudgeted global thread pool.
pub trait ReadExecutor: Send + Sync {
    /// Maximum number of concurrent jobs (including the calling thread).
    fn concurrency(&self) -> usize;

    /// Run `operation` for every index in `0..count`, returning the first
    /// error in index order.
    ///
    /// # Errors
    ///
    /// Returns the first error reported by `operation`.
    fn run_indexed(
        &self,
        count: usize,
        operation: &(dyn Fn(usize) -> Result<(), ObservationError> + Sync),
    ) -> Result<(), ObservationError>;
}

/// What a cursor will do next.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Step {
    /// A batch: [`VisibilityCursor::fill`] it.
    Batch,
    /// No further samples of this group will arrive. Announced once; the
    /// cursor has moved past it.
    GroupEnd(GroupKey),
    /// The traversal is over.
    End,
}

/// What [`VisibilityCursor::next_owned`] delivers.
#[derive(Debug)]
#[expect(
    clippy::large_enum_variant,
    reason = "a filled batch is moved once per batch; boxing it would allocate per batch"
)]
pub enum OwnedEvent {
    /// The next batch, in a buffer of the pool.
    Batch(FilledBatch),
    /// No further samples of this group will arrive.
    GroupEnd(GroupKey),
    /// The traversal is over.
    End,
}

/// A bound traversal of one partition of an [`AccessRequest`].
///
/// An adapter implements [`Self::step`] and [`Self::fill`]; consumers call
/// [`Self::next`], which lends the filled buffers as a [`VisibilityBatch`],
/// or [`Self::next_owned`], which fills a pooled buffer and hands it over
/// as a [`FilledBatch`].
///
/// [`VisibilityBatch`]: crate::VisibilityBatch
pub trait VisibilityCursor {
    /// The observation's catalogue: what the batches' views refer to.
    fn catalogue(&self) -> &Arc<Catalogue>;

    /// What this partition's traversal costs.
    fn estimate(&self) -> &PartitionEstimate;

    /// What comes next. A group end is consumed by this call; a batch is
    /// not, so asking twice before filling is harmless.
    fn step(&mut self) -> Step;

    /// Fill `buffers` with the next batch, through [`BatchBuffers::begin`]
    /// and [`crate::BatchFill::finish`]. Only valid after [`Self::step`]
    /// answered [`Step::Batch`].
    ///
    /// # Errors
    ///
    /// When the store cannot be read or holds data the bound profile does
    /// not admit.
    fn fill(&mut self, buffers: &mut BatchBuffers) -> Result<(), ObservationError>;

    /// Fill `buffers` with the next batch, decoding independent chunks on
    /// `executor` when given. Defaults to [`Self::fill`].
    ///
    /// # Errors
    ///
    /// As [`Self::fill`].
    fn fill_with(
        &mut self,
        buffers: &mut BatchBuffers,
        _executor: Option<&dyn ReadExecutor>,
    ) -> Result<(), ObservationError> {
        self.fill(buffers)
    }

    /// What the traversal has read so far.
    fn counters(&self) -> IoCounters;

    /// The next event, borrowing `buffers`: they cannot be refilled or
    /// mutated until the event is dropped.
    ///
    /// # Errors
    ///
    /// As [`Self::fill`].
    fn next<'b>(
        &'b mut self,
        buffers: &'b mut BatchBuffers,
    ) -> Result<Option<ReadEvent<'b>>, ObservationError> {
        self.next_with(buffers, None)
    }

    /// The next event, borrowing `buffers` and passing `executor` to
    /// [`Self::fill_with`].
    ///
    /// # Errors
    ///
    /// As [`Self::fill_with`].
    fn next_with<'b>(
        &'b mut self,
        buffers: &'b mut BatchBuffers,
        executor: Option<&dyn ReadExecutor>,
    ) -> Result<Option<ReadEvent<'b>>, ObservationError> {
        match self.step() {
            Step::End => Ok(None),
            Step::GroupEnd(key) => Ok(Some(ReadEvent::GroupEnd(key))),
            Step::Batch => {
                buffers.clear();
                self.fill_with(buffers, executor)?;
                let buffers: &'b BatchBuffers = buffers;
                buffers
                    .batch()
                    .map(|batch| Some(ReadEvent::Batch(batch)))
                    .ok_or_else(unfinished)
            }
        }
    }

    /// The next event, a batch filled into a buffer of `pool`. A buffer is
    /// taken only for a batch, and the call waits while the pool has none
    /// free: the pool's bound is the traversal's.
    ///
    /// # Errors
    ///
    /// As [`Self::fill`]; the buffer goes back to the pool.
    fn next_owned(&mut self, pool: &BufferPool) -> Result<OwnedEvent, ObservationError> {
        match self.step() {
            Step::End => Ok(OwnedEvent::End),
            Step::GroupEnd(key) => Ok(OwnedEvent::GroupEnd(key)),
            Step::Batch => pool
                .fill(|buffers| self.fill(buffers))
                .map(OwnedEvent::Batch),
        }
    }
}

fn unfinished() -> ObservationError {
    ObservationError::InvalidBatch {
        reason: "the cursor reported a batch it did not finish".to_string(),
    }
}

impl<C: VisibilityCursor + ?Sized> VisibilityCursor for Box<C> {
    fn catalogue(&self) -> &Arc<Catalogue> {
        (**self).catalogue()
    }

    fn estimate(&self) -> &PartitionEstimate {
        (**self).estimate()
    }

    fn step(&mut self) -> Step {
        (**self).step()
    }

    fn fill(&mut self, buffers: &mut BatchBuffers) -> Result<(), ObservationError> {
        (**self).fill(buffers)
    }

    fn fill_with(
        &mut self,
        buffers: &mut BatchBuffers,
        executor: Option<&dyn ReadExecutor>,
    ) -> Result<(), ObservationError> {
        (**self).fill_with(buffers, executor)
    }

    fn counters(&self) -> IoCounters {
        (**self).counters()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::time::Duration;

    use super::*;
    use crate::buffers::tests::{catalogue, fill};
    use crate::request::{NaturalBlocks, PartitionEstimate};
    use crate::selection::TimeRuns;

    enum Action {
        Batch { finish: bool },
        GroupEnd(GroupKey),
    }

    struct StubCursor {
        catalogue: Arc<Catalogue>,
        estimate: PartitionEstimate,
        actions: VecDeque<Action>,
        counters: IoCounters,
    }

    impl StubCursor {
        fn new(actions: Vec<Action>, batches_read: usize) -> Self {
            Self {
                catalogue: catalogue(),
                estimate: PartitionEstimate {
                    partition: PartitionId(0),
                    times: 2,
                    time_runs: TimeRuns::whole(0..2),
                    weights: None,
                    baselines: 2,
                    bytes_per_sample: 0,
                    bytes_per_time: 0,
                    scratch_bytes_per_sample: 0,
                    chunk_row_cache_bytes: 0,
                    io_staging_bytes: 0,
                    decode_lane_bytes: 0,
                    times_per_batch: 2,
                    batches: 1,
                    decode_units: 0,
                    decoded_elements: 0,
                    selected_elements: 0,
                    natural_blocks: NaturalBlocks::default(),
                    padded_fraction: 0.0,
                },
                actions: actions.into(),
                counters: IoCounters {
                    batches: batches_read,
                    ..IoCounters::default()
                },
            }
        }
    }

    impl VisibilityCursor for StubCursor {
        fn catalogue(&self) -> &Arc<Catalogue> {
            &self.catalogue
        }

        fn estimate(&self) -> &PartitionEstimate {
            &self.estimate
        }

        fn step(&mut self) -> Step {
            match self.actions.front() {
                None => Step::End,
                Some(Action::Batch { .. }) => Step::Batch,
                Some(Action::GroupEnd(_)) => {
                    let Some(Action::GroupEnd(key)) = self.actions.pop_front() else {
                        unreachable!()
                    };
                    Step::GroupEnd(key)
                }
            }
        }

        fn fill(&mut self, buffers: &mut BatchBuffers) -> Result<(), ObservationError> {
            let Some(Action::Batch { finish }) = self.actions.pop_front() else {
                panic!("fill without Step::Batch");
            };
            self.counters.batches += 1;
            if finish {
                fill(buffers, |_, _| {})
            } else {
                Ok(())
            }
        }

        fn counters(&self) -> IoCounters {
            self.counters
        }
    }

    #[test]
    fn next_clears_stale_buffers_and_rejects_unfinished_fill() {
        let mut cursor = StubCursor::new(
            vec![
                Action::Batch { finish: true },
                Action::Batch { finish: false },
            ],
            0,
        );
        let mut buffers = BatchBuffers::default();
        assert!(matches!(
            cursor.next(&mut buffers).expect("first batch"),
            Some(ReadEvent::Batch(_))
        ));
        assert!(matches!(
            cursor.next(&mut buffers),
            Err(ObservationError::InvalidBatch { .. })
        ));
        assert!(buffers.batch().is_none(), "stale batch must not linger");

        let mut traversal = Traversal::new(
            vec![Box::new(StubCursor::new(
                vec![
                    Action::Batch { finish: true },
                    Action::Batch { finish: false },
                ],
                0,
            ))],
            Estimate::default(),
        );
        assert!(matches!(
            traversal.next(&mut buffers).expect("first batch"),
            Some(ReadEvent::Batch(_))
        ));
        assert!(matches!(
            traversal.next(&mut buffers),
            Err(ObservationError::InvalidBatch { .. })
        ));
    }

    #[test]
    fn traversal_advances_cursors_retries_after_pool_exhausted_and_sums_counters() {
        let key = GroupKey {
            partition: PartitionId(0),
            field: None,
            scan: None,
            bin: 7,
        };
        let mut traversal = Traversal::new(
            vec![
                Box::new(StubCursor::new(
                    vec![Action::Batch { finish: true }, Action::GroupEnd(key)],
                    1,
                )),
                Box::new(StubCursor::new(vec![Action::Batch { finish: true }], 2)),
            ],
            Estimate::default(),
        );
        let pool = BufferPool::new(1, usize::MAX);
        let limited = pool.waiting_at_most(Duration::ZERO);
        let first = match traversal.next_owned(&limited).expect("first") {
            OwnedEvent::Batch(batch) => batch,
            other => panic!("expected batch, got {other:?}"),
        };
        // GroupEnd does not require a pool buffer.
        assert!(matches!(
            traversal.next_owned(&limited).expect("group end"),
            OwnedEvent::GroupEnd(seen) if seen == key
        ));
        // Second cursor's batch hits PoolExhausted without consuming Step::Batch.
        assert!(matches!(
            traversal.next_owned(&limited),
            Err(ObservationError::PoolExhausted { capacity: 1 })
        ));
        drop(first);
        assert!(matches!(
            traversal.next_owned(&limited).expect("retry second"),
            OwnedEvent::Batch(_)
        ));
        assert!(matches!(
            traversal.next_owned(&limited).expect("end"),
            OwnedEvent::End
        ));
        assert_eq!(traversal.counters().batches, 5);
    }
}
