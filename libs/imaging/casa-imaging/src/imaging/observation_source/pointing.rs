// SPDX-License-Identifier: LGPL-3.0-or-later
//! Pointing samples used by batch geometry. The source caches answers
//! across partitions and passes. On a shared AW pointing table the survey
//! can combine the time spans, avoiding a full table scan per field.
//! Stores with partition-local pointing retain the individual spans.

use casa_core::measures::EpochRef;
use casa_imaging_model::{CompiledProblem, PointingCentreLaw, PointingDirectionColumn};
use casa_imaging_runtime::pass::SourceError;
use casa_observation::{
    AntennaId, Observation, ObservationError, PartitionId, PointingDirection, PointingRequest,
    PointingSeries,
};

/// What a pointing query asked for, but the partition: its direction,
/// antennas and span (as bits), and the time system the span is in (the
/// partition's time origin, as bits, and scale).
#[derive(Debug, PartialEq)]
struct Query {
    direction: PointingDirection,
    aw_coverage: bool,
    antennas: Vec<AntennaId>,
    span: [u64; 2],
    origin: [u64; 2],
    scale: EpochRef,
}

/// One answer kept, with the bytes it holds.
#[derive(Debug)]
struct Held {
    query: Query,
    series: PointingSeries,
    bytes: usize,
}

/// The pointing answers the source keeps, least recently read first.
#[derive(Debug, Default)]
pub(super) struct PointingCache {
    held: Vec<Held>,
    /// Whether the last kept answer is the partition being read's: not
    /// after [`Self::release`].
    active: bool,
    /// Time range for compatible partitions of one store, in their common scale.
    shared_span: Option<[f64; 2]>,
}

impl PointingCache {
    /// The samples of the partition being read; `None` when it was not
    /// given any ([`Self::release`]).
    pub(super) fn series(&self) -> Option<&PointingSeries> {
        self.active
            .then(|| self.held.last().map(|held| &held.series))
            .flatten()
    }

    /// The partition being read asks for no samples (it has no selected
    /// times); the answers stay kept.
    pub(super) fn release(&mut self) {
        self.active = false;
    }

    /// One AW scan suffices for compatible partitions. The store derives
    /// intervals in physical row order before filtering to a span and
    /// includes the nearest endpoints. Every time inside the union thus
    /// keeps its covering row and both neighbours. Identical baselines
    /// guarantee identical antennas without allocating a second index.
    pub(super) fn share_span(
        &mut self,
        observation: &dyn Observation,
        mut spans: impl Iterator<Item = (PartitionId, [f64; 2])>,
    ) {
        self.shared_span = None;
        let Some((first, mut span)) = spans.next() else {
            return;
        };
        let catalogue = observation.catalogue();
        let base = catalogue.partition(first);
        for (partition, [start, end]) in spans {
            let entry = catalogue.partition(partition);
            if entry.time_origin != base.time_origin
                || entry.time_scale != base.time_scale
                || entry.baselines != base.baselines
            {
                return;
            }
            span = [span[0].min(start), span[1].max(end)];
        }
        self.shared_span = Some(span);
    }

    /// A wider scan can encounter an unsupported direction in a gap
    /// between fields. In that case revert to the individual requests,
    /// which still report any failure affecting a requested sample.
    pub(super) fn hold(
        &mut self,
        observation: &dyn Observation,
        budget: usize,
        aw_coverage: bool,
        (direction, partition, span): (PointingDirection, PartitionId, [f64; 2]),
    ) -> Result<(), SourceError> {
        if aw_coverage
            && let Some(shared) = self.shared_span
            && shared != span
        {
            match self.read(observation, budget, true, (direction, partition, shared)) {
                Ok(()) => return Ok(()),
                Err(error) => {
                    tracing::debug!(%error, "reading POINTING separately for each field");
                    self.shared_span = None;
                }
            }
        }
        self.read(
            observation,
            budget,
            aw_coverage,
            (direction, partition, span),
        )
    }

    /// Read once per distinct query, within the charge remaining after
    /// cached answers. On a budget refusal clear the cache and retry
    /// with the whole store budget.
    fn read(
        &mut self,
        observation: &dyn Observation,
        budget: usize,
        aw_coverage: bool,
        (direction, partition, span): (PointingDirection, PartitionId, [f64; 2]),
    ) -> Result<(), SourceError> {
        let entry = observation.catalogue().partition(partition);
        let mut antennas: Vec<AntennaId> = entry
            .baselines
            .iter()
            .flat_map(|baseline| [baseline.antenna1, baseline.antenna2])
            .collect();
        antennas.sort_unstable();
        antennas.dedup();
        let query = Query {
            direction,
            aw_coverage,
            antennas,
            span: span.map(f64::to_bits),
            origin: [
                entry.time_origin.day().to_bits(),
                entry.time_origin.frac().to_bits(),
            ],
            scale: entry.time_scale,
        };
        self.active = true;
        if let Some(index) = self.held.iter().position(|held| held.query == query) {
            let held = self.held.remove(index);
            self.held.push(held);
            return Ok(());
        }
        let request = |budget_bytes| PointingRequest {
            partition,
            direction,
            antennas: query.antennas.clone(),
            times: span[0]..=span[1],
            budget_bytes,
        };
        let read = |budget_bytes| {
            let request = request(budget_bytes);
            if aw_coverage {
                observation.aw_pointing(&request)
            } else {
                observation.pointing(&request)
            }
        };
        let series = if self.held.is_empty() {
            read(budget)?
        } else {
            let free = budget.saturating_sub(self.held_bytes());
            match read(free) {
                Ok(series) => series,
                Err(ObservationError::OverBudget { .. }) => {
                    self.held.clear();
                    read(budget)?
                }
                Err(error) => return Err(error.into()),
            }
        };
        let bytes = series.held_bytes();
        // The store bounds an answer within what it was given, by its own
        // count; by the series' count the answers kept stay within the
        // budget too.
        while !self.held.is_empty() && self.held_bytes() + bytes > budget {
            self.held.remove(0);
        }
        self.held.push(Held {
            query,
            series,
            bytes,
        });
        Ok(())
    }

    /// Bytes the answers kept hold.
    fn held_bytes(&self) -> usize {
        self.held.iter().map(|held| held.bytes).sum()
    }
}

/// The pointing direction `problem`'s pointing law reads.
pub(crate) fn pointing_direction(problem: &CompiledProblem) -> PointingDirection {
    match problem.geometry().centres().pointing() {
        PointingCentreLaw::Observation(law)
            if law.direction_column() == PointingDirectionColumn::Target =>
        {
            PointingDirection::Target
        }
        _ => PointingDirection::Beam,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::{Arc, Mutex};

    use casa_core::Correlation;
    use casa_core::measures::MjdHighPrec;
    use casa_core::measures::direction::DirectionRef;
    use casa_core::measures::frequency::FrequencyRef;
    use casa_observation::{
        AccessRequest, AntennaPointing, Catalogue, Estimate, FieldSelection, GroupKey, Grouping,
        OrderedBaseline, PartitionEntry, TimeBaselineGrid, Traversal,
    };

    use super::*;

    /// An observation whose pointing answers are counted: each holds one
    /// sample an antenna and needs `need` bytes of budget, or the query is
    /// refused for its size; `fail` makes every query fail otherwise.
    struct Counted {
        catalogue: Arc<Catalogue>,
        need: usize,
        fail: bool,
        refuse_span: Option<[f64; 2]>,
        budgets: Mutex<Vec<usize>>,
    }

    impl Observation for Counted {
        fn catalogue(&self) -> &Arc<Catalogue> {
            &self.catalogue
        }
        fn estimate(&self, _: &AccessRequest) -> Result<Estimate, ObservationError> {
            unimplemented!("a pointing-only observation")
        }
        fn bind_read(&self, _: &AccessRequest) -> Result<Traversal<'_>, ObservationError> {
            unimplemented!("a pointing-only observation")
        }
        fn grid(&self, _: PartitionId, _: &str) -> Result<TimeBaselineGrid, ObservationError> {
            unimplemented!("a pointing-only observation")
        }
        fn group_keys(
            &self,
            _: PartitionId,
            _: &str,
            _: Grouping,
            _: &FieldSelection,
        ) -> Result<Option<Vec<Option<GroupKey>>>, ObservationError> {
            unimplemented!("a pointing-only observation")
        }
        fn pointing(&self, request: &PointingRequest) -> Result<PointingSeries, ObservationError> {
            self.budgets
                .lock()
                .expect("budgets")
                .push(request.budget_bytes);
            if self.fail || self.refuse_span == Some([*request.times.start(), *request.times.end()])
            {
                return Err(ObservationError::InvalidStore {
                    reason: "unreadable POINTING".to_string(),
                });
            }
            if request.budget_bytes < self.need {
                return Err(ObservationError::OverBudget {
                    what: "a pointing query",
                    required: self.need,
                    budget: request.budget_bytes,
                });
            }
            let mut series = PointingSeries::empty(DirectionRef::J2000);
            for antenna in &request.antennas {
                let samples = AntennaPointing::new(
                    vec![*request.times.start()],
                    None,
                    vec![*request.times.start()],
                    1,
                    vec![0.0, 0.0],
                )?;
                series.antennas.insert(*antenna, samples);
            }
            Ok(series)
        }
        fn pointing_bytes(&self) -> Result<usize, ObservationError> {
            Ok(self.need)
        }
    }

    /// A partition of antennas 0 and 1 whose times count from `origin`.
    fn partition(origin: f64) -> PartitionEntry {
        PartitionEntry {
            spectral_window: "spw".to_string(),
            frequencies_hz: vec![1.0e9],
            frequency_frame: FrequencyRef::LSRK,
            channel_widths_hz: vec![1.0e6],
            correlations: vec![Correlation::XX],
            intents: Vec::new(),
            observation: casa_observation::ObservationId(0),
            feeds: None,
            fields: Vec::new(),
            scans: Vec::new(),
            baselines: vec![OrderedBaseline {
                antenna1: AntennaId(0),
                antenna2: AntennaId(1),
            }],
            time_scale: EpochRef::UTC,
            time_origin: MjdHighPrec::new(origin, 0.0),
            data_groups: Vec::new(),
            receptors: BTreeMap::new(),
            window: casa_observation::WindowId(0),
            states: Vec::new(),
            processor: None,
        }
    }

    /// Partitions 0 and 1 in one time system, 2 in another.
    fn observation(need: usize, fail: bool) -> Counted {
        Counted {
            catalogue: Arc::new(Catalogue {
                partitions: vec![partition(0.0), partition(0.0), partition(1.0)],
                ..Catalogue::default()
            }),
            need,
            fail,
            refuse_span: None,
            budgets: Mutex::new(Vec::new()),
        }
    }

    fn ask(
        cache: &mut PointingCache,
        observation: &Counted,
        budget: usize,
        partition: u32,
        span: [f64; 2],
    ) -> Result<(), SourceError> {
        cache.hold(
            observation,
            budget,
            false,
            (PointingDirection::Beam, PartitionId(partition), span),
        )
    }

    /// Partitions of one time system share an answer, also when another
    /// span was read between them; a partition in another time system does
    /// not.
    #[test]
    fn answers_are_shared_by_query_and_time_system() {
        let observation = observation(1, false);
        let mut cache = PointingCache::default();
        let budget = 1 << 20;
        for (partition, span) in [(0, [0.0, 10.0]), (1, [20.0, 30.0]), (1, [0.0, 10.0])] {
            ask(&mut cache, &observation, budget, partition, span).expect("pointing");
        }
        assert_eq!(observation.budgets.lock().expect("budgets").len(), 2);
        ask(&mut cache, &observation, budget, 2, [0.0, 10.0]).expect("pointing");
        assert_eq!(observation.budgets.lock().expect("budgets").len(), 3);
        assert!(cache.series().is_some());
        assert!(cache.held_bytes() <= budget);
    }

    #[test]
    fn one_aw_query_covers_compatible_fields_and_repeated_passes() {
        let observation = observation(1, false);
        let mut cache = PointingCache::default();
        let spans = [(PartitionId(0), [20., 30.]), (PartitionId(1), [0., 5.])];
        cache.share_span(&observation, spans.into_iter());
        assert_eq!(cache.shared_span, Some([0., 30.]));
        for (id, span) in spans.into_iter().cycle().take(6) {
            cache
                .hold(
                    &observation,
                    1 << 20,
                    true,
                    (PointingDirection::Beam, id, span),
                )
                .unwrap();
            assert_eq!(
                cache.series().unwrap().antennas[&AntennaId(0)].times_s(),
                &[0.]
            );
        }
        assert_eq!(observation.budgets.lock().unwrap().len(), 1);
        assert!(cache.held_bytes() <= 1 << 20);
    }

    #[test]
    fn separate_scans_preserve_field_errors_and_ignore_unsupported_gaps() {
        let mut observation = observation(1, false);
        let mut cache = PointingCache::default();
        let spans = [(PartitionId(0), [0., 5.]), (PartitionId(1), [20., 30.])];
        observation.refuse_span = Some([0., 30.]);
        cache.share_span(&observation, spans.into_iter());
        for (id, span) in spans {
            cache
                .hold(
                    &observation,
                    1 << 20,
                    true,
                    (PointingDirection::Beam, id, span),
                )
                .unwrap();
            assert_eq!(
                cache.series().unwrap().antennas[&AntennaId(0)].times_s(),
                &[span[0]]
            );
        }
        assert_eq!(observation.budgets.lock().unwrap().len(), 3);
        assert_eq!(cache.shared_span, None);
        observation.fail = true;
        assert!(
            cache
                .hold(
                    &observation,
                    1 << 20,
                    true,
                    (PointingDirection::Beam, PartitionId(0), [40., 45.])
                )
                .is_err()
        );
    }

    #[test]
    fn incompatible_time_systems_or_antennas_keep_individual_spans() {
        let mut observation = observation(1, false);
        let mut cache = PointingCache::default();
        let spans = |id| [(PartitionId(0), [0., 5.]), (PartitionId(id), [20., 30.])].into_iter();
        cache.share_span(&observation, spans(2));
        assert_eq!(cache.shared_span, None);
        Arc::get_mut(&mut observation.catalogue).unwrap().partitions[1].baselines[0].antenna2 =
            AntennaId(2);
        cache.share_span(&observation, spans(1));
        assert_eq!(cache.shared_span, None);
        let entry = &mut Arc::get_mut(&mut observation.catalogue).unwrap().partitions[1];
        entry.baselines[0].antenna2 = AntennaId(1);
        entry.time_scale = EpochRef::TAI;
        cache.share_span(&observation, spans(1));
        assert_eq!(cache.shared_span, None);
    }

    /// A query the answers kept leave too little for is refused, and asked
    /// again with the whole budget once they go; every query holds at most
    /// what the answers kept leave.
    #[test]
    fn a_refused_query_is_asked_again_with_the_whole_budget() {
        let probe = observation(1, false);
        let mut cache = PointingCache::default();
        ask(&mut cache, &probe, 1 << 20, 0, [0.0, 10.0]).expect("pointing");
        let answer = cache.held_bytes();
        // Room for one answer and the store's need beside it, not two.
        let need = 2 * answer;
        let budget = answer + need - 1;
        let observation = observation(need, false);
        let mut cache = PointingCache::default();
        ask(&mut cache, &observation, budget, 0, [0.0, 10.0]).expect("first");
        ask(&mut cache, &observation, budget, 0, [20.0, 30.0]).expect("second");
        let budgets = observation.budgets.lock().expect("budgets").clone();
        assert_eq!(budgets, [budget, budget - answer, budget]);
        assert_eq!(cache.held.len(), 1, "the first answer went");
        assert!(cache.held_bytes() <= budget);
    }

    /// A store error other than a refusal for size is not asked again.
    #[test]
    fn a_store_error_is_not_asked_again() {
        let observation = observation(1, true);
        let mut cache = PointingCache::default();
        assert!(ask(&mut cache, &observation, 1 << 20, 0, [0.0, 10.0]).is_err());
        assert_eq!(observation.budgets.lock().expect("budgets").len(), 1);
    }

    /// A partition without selected times gives the geometry no samples,
    /// and the answers kept stay for the next.
    #[test]
    fn a_released_partition_reads_no_samples() {
        let observation = observation(1, false);
        let mut cache = PointingCache::default();
        ask(&mut cache, &observation, 1 << 20, 0, [0.0, 10.0]).expect("pointing");
        cache.release();
        assert!(cache.series().is_none());
        ask(&mut cache, &observation, 1 << 20, 1, [0.0, 10.0]).expect("pointing");
        assert!(cache.series().is_some());
        assert_eq!(observation.budgets.lock().expect("budgets").len(), 1);
    }
}
