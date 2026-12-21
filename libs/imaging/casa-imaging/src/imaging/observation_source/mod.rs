// SPDX-License-Identifier: LGPL-3.0-or-later
//! The observation's batches as a [`BoundedSource`] of native rows: the
//! route every pass reads (#932).
//!
//! An observation is one or several stores (CASA's tclean images a list of
//! MeasurementSets as one), each with its own partitions, selection and
//! [`GeometryPlan`]. Each wave reads every store in turn, in the snapshot's
//! order, and binds one [`AccessRequest`] per selected partition of each:
//! the partition's selected channels that reach the wave's planes, the
//! selected fields, and the roles the wave reads. Each batch is packed
//! into a [`NativeBlock`] in one copy: its padding and the samples the UV
//! selection excludes are dropped, and each kept sample's geometry comes
//! from its store's plan. A block holds whole times of one partition.
//! Samples the store flags (MSv2 `FLAG_ROW` included) are kept: geometry
//! is formed for them, and the passes skip their flagged values.
//!
//! This module sees only the shared [`Observation`] interface; the
//! selection was resolved against each store when the run was prepared
//! (`compile::partitions`).

mod admission;
#[cfg(test)]
mod aggregation_probe;
mod cache;
mod keys;
mod pack;
mod pointing;
mod requests;
mod selection;
mod survey;
mod window;
mod write;

use std::ops::Range;

use casa_imaging_model::{
    BatchGeometry, CompiledProblem, FrequencyBands, GeometryPlan, GeometryTraversal, SpectralKernel,
};
use casa_imaging_operator::PlaneRange;
use casa_imaging_runtime::pass::{
    BlockShape, BoundedSource, NativeBlock, SampleContent, SourceError, WorkerTeam,
};
use casa_imaging_runtime::{
    Demand, HostResources, OwnerBytes, Reservation, ResourcePolicy, admit_owned, row_layout,
};
use casa_ms::observation_io::UpdateSession;
use casa_observation::{
    AccessRequest, BatchBuffers, FieldId, FieldSelection, Observation, ObservationError, ReadEvent,
    ReadExecutor, TimeRange, TimeSelection, Traversal,
};

use crate::imaging::ImagingError;
pub(crate) use admission::{Batching, StoreBatches, admit_batches};
use admission::{group_is_corrected, group_is_model};
#[cfg(test)]
use cache::CacheStats;
use cache::{BlockCache, CacheKey, CacheMode};
pub(crate) use keys::StoreKeys;
use pack::{Layout, PackInput, PackScratch, Packer, select_samples};
use pointing::PointingCache;
pub(crate) use pointing::pointing_direction;
pub(crate) use selection::{PartitionSelection, SelectedPartition};
use survey::{PartitionSurvey, survey};
use window::{density_runs, wave_window};
pub(crate) use write::{BatchWriter, WriteBack};
use write::{Delivered, Provenance, WriteCharge};

/// Output-frame frequency bounds of a plane range, for windowed traversals
/// of a cube: the low edge of the first plane to the high edge of the last.
pub(crate) type PlaneBounds = Box<dyn Fn(PlaneRange) -> [f64; 2] + Send + Sync>;

/// What the batch route holds open for a run: each store's route, in the
/// snapshot's order, the admitted batches, and the write-back of a run that
/// writes visibilities.
pub(crate) struct BatchRoute {
    /// Supplied voltage definition for the mosaic's one dish class.
    pub(crate) mosaic_voltage_pattern: Option<casa_numerics::PrimaryBeam>,
    pub(crate) stores: Vec<StoreRoute>,
    pub(crate) batching: Batching,
    pub(crate) write_back: Option<WriteBack>,
}

/// One store's route: the store, its selection resolved to its partitions
/// and its compiled geometry.
pub(crate) struct StoreRoute {
    pub(crate) store: RouteStore,
    pub(crate) selection: PartitionSelection,
    pub(crate) plan: GeometryPlan,
    /// The bytes the pointing answers the source keeps may hold, under
    /// which the store refuses no query for its size; zero when geometry
    /// reads no pointing.
    pub(crate) pointing_budget: usize,
    /// All partitions query one physical pointing table.
    pub(crate) shared_pointing_table: bool,
}

/// What a store's route reads from: an observation, or the update session
/// of a run that writes visibilities back.
pub(crate) enum RouteStore {
    Read(Box<dyn Observation>),
    Write(Box<UpdateSession>),
}

impl StoreRoute {
    /// The observation the route reads.
    pub(crate) fn observation(&self) -> &dyn Observation {
        match &self.store {
            RouteStore::Read(observation) => observation.as_ref(),
            RouteStore::Write(session) => session.observation(),
        }
    }

    /// The update session of a run that writes visibilities.
    fn session(&self) -> Option<&UpdateSession> {
        match &self.store {
            RouteStore::Read(_) => None,
            RouteStore::Write(session) => Some(session),
        }
    }
}

/// One selected partition of the route: its store's and its own place.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct PartitionKey {
    store: usize,
    partition: usize,
}

/// A partition's global ordinal across stores, its key, and the ordinals of
/// its selected channels a wave reads; `None` when none reaches the wave.
type PartitionWindow = (u32, PartitionKey, Option<Range<usize>>);

impl BatchRoute {
    /// The keys of the route's stores ([`StoreKeys`]): every store's
    /// aperture classes ([`GeometryPlan::aperture_classes`]) and where its
    /// windows and fields start.
    pub(crate) fn keys(&self) -> StoreKeys {
        let mut keys = StoreKeys::new(
            self.stores
                .iter()
                .map(|store| store.observation().catalogue().as_ref()),
            self.stores
                .iter()
                .flat_map(|store| store.plan.aperture_classes())
                .collect(),
        );
        keys.mosaic_voltage_pattern = self.mosaic_voltage_pattern;
        keys
    }

    /// The write-back of a run that writes visibilities.
    pub(crate) fn write_back(&self) -> Option<&WriteBack> {
        self.write_back.as_ref()
    }

    /// Every selected partition, store by store.
    fn partitions(&self) -> impl Iterator<Item = PartitionKey> + '_ {
        self.stores.iter().enumerate().flat_map(|(store, route)| {
            (0..route.selection.partitions.len())
                .map(move |partition| PartitionKey { store, partition })
        })
    }

    /// The request reading partition `key`'s channels `window`, optionally
    /// restricted to `field`; returns `Ok(None)` when `field` has no times in
    /// the partition.
    fn request_for_field(
        &self,
        key: PartitionKey,
        window: Range<usize>,
        (values, prediction, single_time): (bool, bool, bool),
        field: Option<FieldId>,
        resume_after: Option<f64>,
    ) -> Result<Option<(AccessRequest, Layout)>, SourceError> {
        let route = &self.stores[key.store];
        let partition = &route.selection.partitions[key.partition];
        let entry = route.observation().catalogue().partition(partition.id);
        let channels = partition.channels_for(values, prediction);
        let layout = Layout::new(partition, entry, &channels[window])?;
        let mut probe = requests::payload(
            (&route.selection, &route.plan),
            entry,
            partition,
            layout.native_channels(),
            values,
            usize::MAX,
        );
        if let Some(field_id) = field {
            probe.fields = FieldSelection::Only(vec![field_id]);
        }
        if let Some(after_s) = resume_after.filter(|t| t.is_finite()) {
            probe.times = TimeSelection::Within(TimeRange {
                scale: entry.time_scale,
                origin: entry.time_origin,
                start_s: after_s.next_up(),
                end_s: f64::INFINITY,
            });
        }
        let estimate = route.observation().estimate(&probe)?;
        if (field.is_some() || resume_after.is_some())
            && estimate.partitions.first().is_none_or(|p| p.times == 0)
        {
            return Ok(None);
        }
        let held = estimate
            .partitions
            .first()
            .ok_or("an estimate without its partition")?
            .held_bytes_per_time();
        // A native block has one channel layout. Compacting a time-varying
        // selection needs one integration per batch.
        let times = if single_time {
            1
        } else {
            self.batching.times_per_batch(key.store, key.partition)
        };
        let request = AccessRequest {
            batch_bytes: held.saturating_mul(times),
            ..probe
        };
        Ok(Some((request, layout)))
    }

    /// The request reading partition `key`'s channels `window` (ordinals of
    /// its selected channels, or of those its density counts when it counts
    /// others and doesn't read `values`), with the visibilities when `values`,
    /// its batches holding the admitted times; and the layout of its blocks.
    fn request(
        &self,
        key: PartitionKey,
        window: Range<usize>,
        values: bool,
        prediction: bool,
        single_time: bool,
    ) -> Result<(AccessRequest, Layout), SourceError> {
        Ok(self
            .request_for_field(key, window, (values, prediction, single_time), None, None)?
            .expect("an unfiltered field request always returns a request"))
    }

    /// The most bytes the write-back of a writing pass holds beside the
    /// passes', over every partition's traversal of its selected channels
    /// ([`WriteBack::write_bytes`]): the largest updater's, the largest
    /// patch's and the largest provenance's, since the sink's buffers keep
    /// one partition's capacity while another's updater writes; zero when
    /// the run writes nothing.
    pub(crate) fn write_bytes(&self) -> Result<u64, SourceError> {
        let Some(write_back) = self.write_back() else {
            return Ok(0);
        };
        let charge = self
            .partitions()
            .try_fold(WriteCharge::default(), |most, key| {
                let route = &self.stores[key.store];
                let partition = &route.selection.partitions[key.partition];
                let session = route
                    .session()
                    .ok_or("a writing run's store was opened to read only")?;
                let mut most = most;
                // A split write may visit the tuned fit/output union and
                // the parent selection separately. Bound both traversals.
                for prediction in [false, true] {
                    if prediction
                        && (write_back.by_band() || partition.prediction_channels.is_none())
                    {
                        continue;
                    }
                    let channels = if prediction {
                        partition
                            .prediction_channels
                            .as_ref()
                            .expect("prediction selection")
                            .len()
                    } else {
                        partition.channels.len()
                    };
                    if channels == 0 {
                        continue;
                    }
                    let bands = if prediction {
                        partition.prediction_bands.is_some()
                    } else {
                        partition.frequency_bands.is_some()
                    };
                    let (request, _) = self.request(key, 0..channels, true, prediction, bands)?;
                    most = most.most(write_back.write_bytes(session, &request, bands)?);
                }
                Ok::<_, SourceError>(most)
            })?;
        Ok(charge.bytes())
    }
}

/// Whether the route's write-back mutates any store data group being read.
fn write_back_mutates_read_group(route: &BatchRoute) -> bool {
    let Some(write_back) = route.write_back() else {
        return false;
    };
    route.stores.iter().any(|store| {
        let group = store.selection.data_group.as_str();
        (write_back.writes_model() && group_is_model(group))
            || (write_back.writes_corrected() && group_is_corrected(group))
    })
}

/// The traversal of one wave.
struct Stream<'a> {
    content: SampleContent,
    /// Whether the traversal's blocks are written back: each partition it
    /// binds and each block it fills is queued for the sink.
    writing: bool,
    /// Whether a final write reads the parent imager's untuned selection.
    prediction: bool,
    /// Optional single-field filter within a store (used for field-ordered
    /// cube density weighting, #1085).
    field_filter: Option<FieldId>,
    key: CacheKey,
    restrict_arg: bool,
    resume_after_time: Option<f64>,
    resume_field_rows: Option<Vec<u64>>,
    cache_mode: CacheMode,
    /// Each partition's selected channels the wave reads, as ordinals of
    /// its selected channels, store by store; `None` when none reaches the
    /// wave.
    windows: Vec<PartitionWindow>,
    /// The next partition to bind.
    next: usize,
    /// The partition being read: its ordinal, key, traversal and block layout.
    current: Option<(u32, PartitionKey, Traversal<'a>, Layout)>,
    /// The geometry state carried from batch to batch of one store, and
    /// that store.
    geometry: (GeometryTraversal, Option<usize>),
}

enum State<'a> {
    Idle,
    Streaming(Box<Stream<'a>>),
    Failed,
}

/// The observation's selected samples, projected onto every chart.
///
/// A restricted cube wave reads only the selected channels whose
/// output-frame frequencies reach its planes at some selected time, with
/// both interpolation partners at each edge (`window`); a compiled
/// continuum transform fits each whole row, so its traversals are never
/// restricted. A flags-and-weights traversal does not read the
/// visibilities: its values are zero, and a continuum transform only flags
/// the channels it keeps out of the output. A non-finite input in an
/// unflagged sample fails the run with the sample named; one in a flagged
/// sample is ignored.
pub(crate) struct ObservationSource<'a> {
    route: &'a BatchRoute,
    packer: Packer<'a>,
    planes: u32,
    bounds: Option<PlaneBounds>,
    /// Each store's partitions surveyed: at the first traversal when
    /// geometry reads pointing, with the conversion factors at the first
    /// restricted wave.
    surveys: Option<Vec<Vec<PartitionSurvey>>>,
    /// Each store's pointing answers.
    pointing: Vec<PointingCache>,
    maximum: BlockShape,
    state: State<'a>,
    buffers: BatchBuffers,
    geometry: BatchGeometry,
    keep: Vec<bool>,
    field_rows: Vec<u64>,
    scratch: PackScratch,
    cache: BlockCache,
    cache_reservation: Reservation,
}

impl<'a> ObservationSource<'a> {
    /// A source over `route` for `problem`, delivering rows projected on
    /// every chart. `bounds` enables restricted traversals for a basis of
    /// `planes` planes; `pointing_ramp` carries each row's pointing offset
    /// for a kernel set that ramps to it.
    pub(crate) fn new(
        problem: &'a CompiledProblem,
        route: &'a BatchRoute,
        planes: u32,
        bounds: Option<PlaneBounds>,
        pointing_ramp: bool,
    ) -> Self {
        let layout = row_layout(problem);
        let max_fields = route
            .stores
            .iter()
            .map(|store| store.observation().catalogue().fields.len())
            .max()
            .unwrap_or(0);
        let pointing = if pointing_ramp {
            problem
                .geometry()
                .domains()
                .iter()
                .flat_map(|domain| std::iter::repeat_n(domain.direction(), domain.facets().len()))
                .map(|direction| (direction, direction.coordinate()))
                .collect()
        } else {
            Vec::new()
        };
        Self {
            route,
            packer: Packer {
                problem,
                plans: route.stores.iter().map(|store| &store.plan).collect(),
                charts: layout.domains,
                pointing,
                keys: route.keys(),
            },
            planes,
            bounds,
            surveys: None,
            pointing: route
                .stores
                .iter()
                .map(|_| PointingCache::default())
                .collect(),
            maximum: BlockShape {
                rows: route.batching.rows(),
                ..layout
            },
            state: State::Idle,
            buffers: BatchBuffers::default(),
            geometry: BatchGeometry::default(),
            keep: Vec::new(),
            field_rows: vec![0; max_fields],
            scratch: PackScratch::default(),
            cache: BlockCache::with_policy(0, false, 0),
            cache_reservation: Reservation::none(),
        }
    }

    /// Admit the visibility block cache from post-worker `spare` bytes,
    /// capped by `headroom`. Deducts the admitted bytes from `spare`.
    pub(crate) fn admit_cache(
        &mut self,
        host: &HostResources,
        policy: &ResourcePolicy,
        headroom: u64,
        spare: &mut u64,
    ) -> Result<usize, ImagingError> {
        let plan = self.route.batching.cache_plan();
        let spare_before = *spare;
        let budget_cap = spare_before.min(headroom);
        let (raw_budget, partial_eligible) =
            admission::select_cache_budget(plan.estimated_bytes, budget_cap);
        let partial_cache = partial_eligible && plan.partial_allowed;
        let cache_budget = if partial_eligible && !partial_cache {
            0
        } else {
            raw_budget
        };
        if cache_budget > 0 {
            let reservation = admit_owned(
                host,
                policy,
                &Demand {
                    phase: "visibility block cache",
                    memory: cache_budget as u64,
                },
                cache_budget as u64,
                OwnerBytes {
                    visibilities: cache_budget as u64,
                    ..Default::default()
                },
            )?;
            *spare = spare.saturating_sub(reservation.memory());
            self.cache_reservation = reservation;
            self.cache =
                BlockCache::with_policy(cache_budget, partial_cache, plan.max_resume_bytes);
        }
        tracing::info!(
            estimated_cache_bytes = plan.estimated_bytes,
            spare_before_bytes = spare_before,
            headroom_bytes = headroom,
            cache_budget_bytes = cache_budget,
            partial_cache,
            "visibility block cache plan"
        );
        Ok(cache_budget)
    }

    /// Bytes currently reserved for this source's visibility block cache.
    #[cfg(test)]
    pub(crate) fn cache_reservation_bytes(&self) -> u64 {
        self.cache_reservation.memory()
    }

    #[cfg(test)]
    pub(crate) fn set_cache_for_test(
        &mut self,
        budget_bytes: usize,
        partial: bool,
        max_resume: usize,
    ) {
        self.cache = BlockCache::with_policy(budget_bytes, partial, max_resume);
    }

    /// Snapshot of this source's single-run visibility block cache counters.
    #[cfg(test)]
    pub(crate) fn cache_stats(&self) -> CacheStats {
        self.cache.stats()
    }

    /// Each partition's selected channels the wave over `planes` reads.
    fn windows(
        &mut self,
        planes: PlaneRange,
        restrict: bool,
    ) -> Result<Vec<PartitionWindow>, SourceError> {
        let problem = self.packer.problem;
        let route: &'a BatchRoute = self.route;
        // A converted AW density axis chooses its fine-grid branch from
        // the first two iterator channels. Keep that spacing in every wave.
        let rest_aw_density = super::rest_aw_uses_native_wavelengths(problem)
            && problem.weighting().casa_cube_density_padding().is_some();
        let bounds = (restrict
            && !rest_aw_density
            && problem
                .geometry()
                .spectral()
                .reporting_conversions()
                .is_none()
            && problem.visibility_transform().is_none()
            && planes != PlaneRange::new(0, self.planes))
        .then(|| self.bounds.as_ref().map(|bounds| bounds(planes)))
        .flatten();
        let Some(bounds) = bounds else {
            return Ok(route
                .partitions()
                .enumerate()
                .map(|(ordinal, key)| {
                    let partition = &route.stores[key.store].selection.partitions[key.partition];
                    let ordinal = u32::try_from(ordinal).expect("partitions fit u32");
                    (ordinal, key, Some(0..partition.channels.len()))
                })
                .collect());
        };
        if !(bounds[0].is_finite() && bounds[1].is_finite() && bounds[0] != bounds[1]) {
            return Err("a wave's frequency bounds are empty or not finite".into());
        }
        #[cfg(test)]
        aggregation_probe::record_restriction(planes, bounds);
        let surveys = self.surveyed(true)?;
        Ok(route
            .partitions()
            .enumerate()
            .map(|(ordinal, key)| {
                let ordinal = u32::try_from(ordinal).expect("partitions fit u32");
                let store = &route.stores[key.store];
                let partition = &store.selection.partitions[key.partition];
                let survey = &surveys[key.store][key.partition];
                let factors = survey.factors.expect("factors surveyed");
                let entry = store.observation().catalogue().partition(partition.id);
                let native = partition
                    .channels
                    .iter()
                    .map(|channel| entry.frequencies_hz[*channel as usize])
                    .collect::<Vec<_>>();
                let window = (!factors.is_empty())
                    .then(|| wave_window(&native, factors, bounds))
                    .flatten()
                    .map(|window| match &survey.partners {
                        Some(partners) => partners.extend(window),
                        None => window,
                    });
                (ordinal, key, window)
            })
            .collect())
    }

    /// `windows` with each partition whose density counts other channels than
    /// it selects read over those, a traversal per run of channels no wider
    /// than it selects, which is what its block and batches are charged for.
    /// The density places each channel as a sample of its own, so splitting
    /// them changes nothing.
    fn density_windows(&self, windows: Vec<PartitionWindow>) -> Vec<PartitionWindow> {
        let stores = &self.route.stores;
        windows
            .into_iter()
            .flat_map(|(ordinal, key, window)| {
                let partition = &stores[key.store].selection.partitions[key.partition];
                match &partition.density_channels {
                    Some(channels) => density_runs(channels, &partition.channels)
                        .into_iter()
                        .map(|run| (ordinal, key, Some(run)))
                        .collect(),
                    None => vec![(ordinal, key, window)],
                }
            })
            .collect()
    }

    /// Leave out of a traversal that images each partition compile marked
    /// density-only and whose selected channels reach no plane, under the
    /// conversion factors of its selected (field, time)s. Compile's mark is
    /// a test at a few epochs of the whole window's channels, which a row's
    /// own conversion or a pair of selected channels across a gap can beat,
    /// so it only spares a run with no such window this survey.
    fn skip_density_only(&mut self, windows: &mut [PartitionWindow]) -> Result<(), SourceError> {
        let route: &'a BatchRoute = self.route;
        let marked = |key: PartitionKey| {
            route.stores[key.store].selection.partitions[key.partition].density_only
        };
        if !windows.iter().any(|(_, key, _)| marked(*key)) {
            return Ok(());
        }
        let Some(bounds) = self
            .bounds
            .as_ref()
            .map(|bounds| bounds(PlaneRange::new(0, self.planes)))
        else {
            return Ok(());
        };
        let surveys = self.surveyed(true)?;
        for (_, key, window) in windows.iter_mut().filter(|(_, key, _)| marked(*key)) {
            let store = &route.stores[key.store];
            let partition = &store.selection.partitions[key.partition];
            let factors = surveys[key.store][key.partition]
                .factors
                .expect("factors surveyed");
            let entry = store.observation().catalogue().partition(partition.id);
            let native = partition
                .channels
                .iter()
                .map(|channel| entry.frequencies_hz[*channel as usize])
                .collect::<Vec<_>>();
            if factors.is_empty() || wave_window(&native, factors, bounds).is_none() {
                *window = None;
            }
        }
        Ok(())
    }

    /// Each store's partitions surveyed, with their conversion factors
    /// when `factors`: surveyed again only when factors are first needed.
    fn surveyed(&mut self, factors: bool) -> Result<&[Vec<PartitionSurvey>], SourceError> {
        let current = self.surveys.as_ref().is_some_and(|surveys| {
            !factors
                || surveys
                    .iter()
                    .flatten()
                    .all(|survey| survey.factors.is_some())
        });
        if !current {
            self.surveys = None;
            let survey_bytes = self.route.batching.survey_bytes();
            let linear = self.packer.problem.science().spectral().sampling().kernel()
                == SpectralKernel::Linear;
            let surveys = self
                .route
                .stores
                .iter()
                .map(|store| survey(store, survey_bytes, factors, linear))
                .collect::<Result<Vec<_>, _>>()?;
            for ((store, entries), cache) in self
                .route
                .stores
                .iter()
                .zip(&surveys)
                .zip(&mut self.pointing)
            {
                if store.shared_pointing_table && store.plan.reads_aw_pointing() {
                    let spans = store
                        .selection
                        .partitions
                        .iter()
                        .zip(entries)
                        .filter_map(|(part, entry)| Some((part.id, entry.span?)));
                    cache.share_span(store.observation(), spans);
                }
            }
            self.surveys = Some(surveys);
        }
        Ok(self.surveys.as_deref().expect("partitions surveyed"))
    }

    /// Bind partition `key`'s traversal of the wave's channels `window`,
    /// its batches holding the admitted times; a writing traversal queues
    /// the request for its sink. Returns `Ok(None)` when `field_filter` has
    /// no times in the partition.
    fn bind(
        &self,
        key: PartitionKey,
        window: Range<usize>,
        (content, writing, prediction): (SampleContent, bool, bool),
        field_filter: Option<FieldId>,
        resume_after: Option<f64>,
    ) -> Result<Option<(Traversal<'a>, Layout)>, SourceError> {
        let route: &'a BatchRoute = self.route;
        let partition = &route.stores[key.store].selection.partitions[key.partition];
        let single_time = self.packer.problem.visibility_transform().is_some()
            || self.compact_bands(partition, content, prediction).is_some();
        #[cfg(test)]
        let production_single_time = single_time;
        #[cfg(test)]
        let single_time = single_time || aggregation_probe::one_integration();
        let values = content == SampleContent::Visibilities;
        let Some((request, layout)) = route.request_for_field(
            key,
            window,
            (values, prediction, single_time),
            field_filter,
            resume_after,
        )?
        else {
            return Ok(None);
        };
        #[cfg(test)]
        aggregation_probe::read_begin(
            key,
            &request,
            partition.channels_for(values, prediction),
            route.batching.times_per_batch(key.store, key.partition),
            production_single_time,
            single_time,
        );
        let traversal = route.stores[key.store].observation().bind_read(&request)?;
        if writing && let Some(write_back) = route.write_back() {
            write_back.deliver(Delivered::Partition {
                store: key.store,
                request,
            });
        }
        Ok(Some((traversal, layout)))
    }

    /// The frequency bands that physically compact a row before resampling.
    /// CASA's per-channel cube density grids an interpolated PSF from the
    /// same per-time channel selection as the cube (`BriggsCubeWeightor`).
    /// The whole-selection density visits native channels independently
    /// and applies its own untuned bands when packing their flags.
    fn compact_bands<'p>(
        &self,
        partition: &'p SelectedPartition,
        content: SampleContent,
        prediction: bool,
    ) -> Option<&'p FrequencyBands> {
        if prediction && partition.prediction_channels.is_some() {
            partition.prediction_bands.as_ref()
        } else if content == SampleContent::Visibilities
            || (content == SampleContent::FlagsAndWeights
                && self
                    .packer
                    .problem
                    .weighting()
                    .density_scope()
                    .is_per_channel())
        {
            partition.frequency_bands.as_ref()
        } else {
            None
        }
    }

    /// Hold partition `key`'s pointing over its selected times, when its
    /// store's geometry reads pointing.
    fn hold_pointing(&mut self, key: PartitionKey) -> Result<(), SourceError> {
        let route: &'a BatchRoute = self.route;
        let store = &route.stores[key.store];
        if !store.plan.reads_pointing() {
            return Ok(());
        }
        let Some(span) = self.surveyed(false)?[key.store][key.partition].span else {
            self.pointing[key.store].release();
            return Ok(());
        };
        self.pointing[key.store].hold(
            store.observation(),
            store.pointing_budget,
            store.plan.reads_aw_pointing(),
            (
                pointing_direction(self.packer.problem),
                store.selection.partitions[key.partition].id,
                span,
            ),
        )
    }

    /// Read on until a batch packs a row into `out`; `Ok(false)` once every
    /// partition is read.
    fn advance(
        &mut self,
        stream: &mut Stream<'a>,
        out: &mut NativeBlock,
        executor: Option<&dyn ReadExecutor>,
    ) -> Result<bool, SourceError> {
        if let CacheMode::Hit { entry, next } = &mut stream.cache_mode {
            if let Some(block) = self.cache.get_block(*entry, *next) {
                let started = std::time::Instant::now();
                block.replay_into(out);
                self.cache.note_replay(started.elapsed());
                *next += 1;
                return Ok(true);
            }
            let Some(resume) = self.cache.entry_resume(*entry).cloned() else {
                return Ok(false);
            };
            stream.cache_mode = CacheMode::Bypass;
            let mut windows = self.windows(stream.key.planes, stream.restrict_arg)?;
            if stream.content == SampleContent::Visibilities
                && !stream.writing
                && stream.field_filter.is_none()
            {
                self.skip_density_only(&mut windows)?;
            }
            if let Some(field_id) = stream.field_filter
                && let Some((target_store, _)) = self.packer.keys.resolve_field(field_id.0)
            {
                windows.retain(|(_, key, _)| key.store == target_store);
            }
            stream.windows = windows;
            stream.next = resume.window_index;
            stream.resume_after_time = resume.after_time_s;
            stream.resume_field_rows = Some(resume.field_rows);
        }
        loop {
            if stream.current.is_none() {
                let Some(next) = (stream.next..stream.windows.len())
                    .find(|index| stream.windows[*index].2.is_some())
                else {
                    return Ok(false);
                };
                let (ordinal, key, window) = stream.windows[next].clone();
                let window = window.expect("a window");
                stream.next = next + 1;
                let resume_after = stream.resume_after_time.take();
                let resume_field_rows = stream.resume_field_rows.take();
                let Some((traversal, layout)) = self.bind(
                    key,
                    window,
                    (stream.content, stream.writing, stream.prediction),
                    stream.field_filter,
                    resume_after,
                )?
                else {
                    continue;
                };
                if stream.geometry.1 != Some(key.store) {
                    // Each store's plan carries its own geometry state.
                    stream.geometry = (GeometryTraversal::default(), Some(key.store));
                }
                if let Some(saved) = resume_field_rows {
                    self.field_rows[..saved.len()].copy_from_slice(&saved);
                    self.field_rows[saved.len()..].fill(0);
                } else {
                    self.field_rows.fill(0);
                }
                stream.current = Some((ordinal, key, traversal, layout));
                self.hold_pointing(key)?;
            }
            let (ordinal, key, traversal, layout) =
                stream.current.as_mut().expect("a bound partition");
            let (ordinal, key) = (*ordinal, *key);
            let route: &'a BatchRoute = self.route;
            let store = &route.stores[key.store];
            let partition = &store.selection.partitions[key.partition];
            // CASA omits channels outside a time's bands before interpolation.
            let bands = self.compact_bands(partition, stream.content, stream.prediction);
            let Some(event) = traversal.next_with(&mut self.buffers, executor)? else {
                #[cfg(test)]
                aggregation_probe::read_end(key, traversal.counters());
                stream.current = None;
                continue;
            };
            let ReadEvent::Batch(batch) = event else {
                continue;
            };
            select_samples(&batch, &store.selection, partition, &mut self.keep)?;
            if !self.keep.iter().any(|keep| *keep) {
                continue;
            }
            store.plan.apply(
                &batch,
                &self.keep,
                self.pointing[key.store].series(),
                &mut stream.geometry.0,
                &mut self.geometry,
            )?;
            let rule = self
                .packer
                .problem
                .visibility_transform()
                .and_then(|transform| {
                    transform.rule(batch.field[0].0 as i32, partition.spectral_window)
                });
            let compact = if bands.is_some() || rule.is_some() {
                let Some(compact) = self.packer.time_layout(
                    (&batch, key.store, layout),
                    &self.geometry,
                    bands,
                    rule,
                    &mut self.scratch,
                )?
                else {
                    if !stream.prediction
                        && layout.channel_count() < partition.channels.len()
                        && self.packer.any_selected_partition_channel(
                            (&batch, key.store, partition),
                            (bands, rule),
                            0,
                        )?
                    {
                        let per_time = batch.samples_per_time();
                        for sample in (0..batch.samples()).filter(|sample| self.keep[*sample]) {
                            self.field_rows[batch.field[sample / per_time].0 as usize] += 1;
                        }
                    }
                    continue;
                };
                Some(compact)
            } else {
                None
            };
            let input_layout = &*layout;
            let layout = compact.as_ref().unwrap_or(input_layout);
            self.packer.pack(
                PackInput {
                    batch: &batch,
                    store: key.store,
                    partition,
                    partition_ordinal: ordinal,
                    layout,
                    input_layout,
                    selection_bands: bands,
                    selection_rule: rule,
                },
                &self.geometry,
                &self.keep,
                (
                    stream.content == SampleContent::Visibilities,
                    stream.writing,
                    stream.prediction,
                ),
                &mut self.field_rows,
                &mut self.scratch,
                out,
            )?;
            let batch_end_time_s = batch.time.offsets_s().last().copied();
            if stream.writing
                && let Some(write_back) = route.write_back()
            {
                // The block's rows are the kept samples, in order.
                let mut samples = Vec::with_capacity(batch.samples());
                samples.extend(
                    (0..batch.samples())
                        .filter(|sample| self.keep[*sample])
                        .map(|sample| u32::try_from(sample).expect("a batch's samples fit u32")),
                );
                write_back.deliver(Delivered::Block(Provenance {
                    address: batch.address(),
                    samples,
                    in_band: std::mem::take(&mut self.scratch.in_band_by_time),
                    spectral_window: self
                        .packer
                        .keys
                        .window(key.store, partition.spectral_window),
                }));
            }
            self.cache.ms_blocks_packed += 1;
            if matches!(stream.cache_mode, CacheMode::Record) {
                if self.cache.record_block(out) {
                    self.cache.set_recording_resume(
                        stream.next.saturating_sub(1),
                        batch_end_time_s,
                        &self.field_rows,
                    );
                } else {
                    stream.cache_mode = CacheMode::Bypass;
                }
            }
            return Ok(true);
        }
    }
}

impl Drop for ObservationSource<'_> {
    fn drop(&mut self) {
        self.cache.log_summary();
    }
}

impl BoundedSource for ObservationSource<'_> {
    fn begin(
        &mut self,
        planes: PlaneRange,
        restrict: bool,
        content: SampleContent,
    ) -> Result<(), SourceError> {
        if !matches!(self.state, State::Idle) {
            return Err("a traversal began before the previous one finished".into());
        }
        self.state = State::Failed;
        let values = content == SampleContent::Visibilities;
        let prediction_only = content == SampleContent::Prediction;
        let writing = match self.route.write_back() {
            Some(write_back) if values || prediction_only => write_back.writing()?,
            _ => false,
        };
        let prediction = writing
            && self
                .route
                .write_back()
                .is_some_and(WriteBack::parent_prediction);
        let mutates_read = write_back_mutates_read_group(self.route);
        if mutates_read || (prediction_only && writing) {
            self.cache.clear();
        }
        let effective_restrict = restrict && planes != PlaneRange::new(0, self.planes);
        let key = CacheKey {
            planes,
            restrict: effective_restrict,
            field_filter: None,
        };
        if values && !writing && !prediction && !mutates_read {
            if let Some(entry) = self.cache.find(key) {
                self.cache.hits += 1;
                self.state = State::Streaming(Box::new(Stream {
                    content,
                    writing: false,
                    prediction: false,
                    field_filter: None,
                    key,
                    restrict_arg: restrict,
                    resume_after_time: None,
                    resume_field_rows: None,
                    cache_mode: CacheMode::Hit { entry, next: 0 },
                    windows: Vec::new(),
                    next: 0,
                    current: None,
                    geometry: (GeometryTraversal::default(), None),
                }));
                return Ok(());
            }
            self.cache.misses += 1;
        }
        let mut windows = self.windows(planes, restrict)?;
        if prediction {
            for (_, key, window) in &mut windows {
                let partition = &self.route.stores[key.store].selection.partitions[key.partition];
                if let Some(channels) = &partition.prediction_channels {
                    *window = (!channels.is_empty()).then_some(0..channels.len());
                }
            }
        }
        if values && !writing {
            self.skip_density_only(&mut windows)?;
        }
        if content == SampleContent::FlagsAndWeights {
            windows = self.density_windows(windows);
        }
        let cache_mode = if values
            && !writing
            && !prediction
            && !mutates_read
            && self.cache.begin_recording(key)
        {
            CacheMode::Record
        } else {
            CacheMode::Bypass
        };
        self.state = State::Streaming(Box::new(Stream {
            content,
            writing,
            prediction,
            field_filter: None,
            key,
            restrict_arg: restrict,
            resume_after_time: None,
            resume_field_rows: None,
            cache_mode,
            windows,
            next: 0,
            current: None,
            geometry: (GeometryTraversal::default(), None),
        }));
        Ok(())
    }

    fn begin_for_field(
        &mut self,
        planes: PlaneRange,
        restrict: bool,
        content: SampleContent,
        field_key: u32,
    ) -> Result<(), SourceError> {
        if !matches!(self.state, State::Idle) {
            return Err("a traversal began before the previous one finished".into());
        }
        self.state = State::Failed;
        let empty_key = CacheKey {
            planes,
            restrict: false,
            field_filter: None,
        };
        let Some((target_store, local_field)) = self.packer.keys.resolve_field(field_key) else {
            self.state = State::Streaming(Box::new(Stream {
                content,
                writing: false,
                prediction: false,
                field_filter: None,
                key: empty_key,
                restrict_arg: restrict,
                resume_after_time: None,
                resume_field_rows: None,
                cache_mode: CacheMode::Bypass,
                windows: Vec::new(),
                next: 0,
                current: None,
                geometry: (GeometryTraversal::default(), None),
            }));
            return Ok(());
        };
        let field_id = FieldId(local_field);
        let selected = match &self.route.stores[target_store].selection.fields {
            FieldSelection::All => true,
            FieldSelection::Only(fields) => fields.contains(&field_id),
        };
        if !selected {
            self.state = State::Streaming(Box::new(Stream {
                content,
                writing: false,
                prediction: false,
                field_filter: None,
                key: empty_key,
                restrict_arg: restrict,
                resume_after_time: None,
                resume_field_rows: None,
                cache_mode: CacheMode::Bypass,
                windows: Vec::new(),
                next: 0,
                current: None,
                geometry: (GeometryTraversal::default(), None),
            }));
            return Ok(());
        }
        let mutates_read = write_back_mutates_read_group(self.route);
        if mutates_read {
            self.cache.clear();
        }
        let effective_restrict = restrict && planes != PlaneRange::new(0, self.planes);
        let key = CacheKey {
            planes,
            restrict: effective_restrict,
            field_filter: Some(field_id.0),
        };
        if content == SampleContent::Visibilities && !mutates_read {
            if let Some(entry) = self.cache.find(key) {
                self.cache.hits += 1;
                self.state = State::Streaming(Box::new(Stream {
                    content,
                    writing: false,
                    prediction: false,
                    field_filter: Some(field_id),
                    key,
                    restrict_arg: restrict,
                    resume_after_time: None,
                    resume_field_rows: None,
                    cache_mode: CacheMode::Hit { entry, next: 0 },
                    windows: Vec::new(),
                    next: 0,
                    current: None,
                    geometry: (GeometryTraversal::default(), None),
                }));
                return Ok(());
            }
            self.cache.misses += 1;
        }
        let mut windows = self.windows(planes, restrict)?;
        windows.retain(|(_, key, _)| key.store == target_store);
        let cache_mode = if content == SampleContent::Visibilities
            && !mutates_read
            && self.cache.begin_recording(key)
        {
            CacheMode::Record
        } else {
            CacheMode::Bypass
        };
        self.state = State::Streaming(Box::new(Stream {
            content,
            writing: false,
            prediction: false,
            field_filter: Some(field_id),
            key,
            restrict_arg: restrict,
            resume_after_time: None,
            resume_field_rows: None,
            cache_mode,
            windows,
            next: 0,
            current: None,
            geometry: (GeometryTraversal::default(), None),
        }));
        Ok(())
    }

    fn fill(&mut self, out: &mut NativeBlock) -> Result<bool, SourceError> {
        self.fill_with(out, None)
    }

    fn fill_with(
        &mut self,
        out: &mut NativeBlock,
        team: Option<&WorkerTeam>,
    ) -> Result<bool, SourceError> {
        let State::Streaming(mut stream) = std::mem::replace(&mut self.state, State::Failed) else {
            return Err("no traversal is in progress".into());
        };
        let lanes = self.route.batching.decode_lanes();
        let executor = team.filter(|_| lanes > 1).map(|team| TeamReadExecutor {
            team,
            max_lanes: lanes,
        });
        let filled = match self.advance(
            &mut stream,
            out,
            executor.as_ref().map(|exec| exec as &dyn ReadExecutor),
        ) {
            Ok(filled) => filled,
            Err(error) => {
                self.cache.abort_recording();
                return Err(error);
            }
        };
        self.state = if filled {
            State::Streaming(stream)
        } else {
            if matches!(stream.cache_mode, CacheMode::Record) || self.cache.has_pending_recording()
            {
                self.cache.finish_recording();
            }
            State::Idle
        };
        Ok(filled)
    }

    fn maximum_block(&self) -> BlockShape {
        self.maximum
    }

    fn partition_count(&self) -> usize {
        self.route
            .stores
            .iter()
            .map(|store| store.selection.partitions.len())
            .sum()
    }

    fn partition_channels(&self, partition: u32) -> Option<&[u32]> {
        let mut remaining = partition as usize;
        for store in &self.route.stores {
            let parts = &store.selection.partitions;
            if let Some(selected) = parts.get(remaining) {
                return Some(&selected.channels);
            }
            remaining -= parts.len();
        }
        None
    }
}

pub(crate) struct TeamReadExecutor<'a> {
    team: &'a WorkerTeam,
    max_lanes: usize,
}

impl<'a> TeamReadExecutor<'a> {
    pub(crate) const fn new(team: &'a WorkerTeam, max_lanes: usize) -> Self {
        Self { team, max_lanes }
    }
}

impl ReadExecutor for TeamReadExecutor<'_> {
    fn concurrency(&self) -> usize {
        self.max_lanes.min(self.team.workers()).max(1)
    }

    fn run_indexed(
        &self,
        count: usize,
        operation: &(dyn Fn(usize) -> Result<(), ObservationError> + Sync),
    ) -> Result<(), ObservationError> {
        self.team
            .run_indexed_bounded(count, self.max_lanes, operation)
    }
}

#[cfg(test)]
mod partial_cache_tests {
    use serde_json::json;

    use super::*;
    use crate::ResourcePolicy;
    use crate::counting_heap::{
        HOST, context, request as base_request,
        synthetic_observation::{CELL_ARCSEC, observation},
    };
    use crate::imaging::VisibilityWriteTarget;
    use casa_imaging_runtime::pass::NativeBlock;

    #[test]
    fn partial_prefix_replays_cached_head_streams_tail_and_clears_on_prediction() {
        let root = tempfile::tempdir().expect("tempdir");
        let ms = observation(root.path(), 16);
        let req = base_request(json!({
            "vis": ms,
            "imagename": root.path().join("partial"),
            "imsize": 256,
            "cell": format!("{CELL_ARCSEC}arcsec"),
            "weighting": "natural",
            "niter": 10,
            "savemodel": "modelcolumn",
        }));
        let ctx = crate::RunContext {
            host: HOST,
            ..context(ResourcePolicy::Explicit {
                workers: 2,
                memory: 4 << 30,
            })
        };
        let resolved = std::cell::Cell::new(None);
        let (problem, input, native, _resident) =
            crate::compile_run(&req, &ctx, &resolved).expect("compile");
        let admitted = crate::native::batch_route(
            &problem,
            input.observation,
            (
                input.write_model_column,
                input.write_corrected_data,
                input.predicts_final_model,
            ),
            &native.runtime,
        )
        .expect("route");
        let count = match problem.reconstruction().basis() {
            casa_imaging_model::ReconstructionBasis::ChannelLocal { channels } => channels as u32,
            _ => 1,
        };
        let all = PlaneRange::new(0, count);

        // First probe how many blocks and bytes the full traversal takes.
        let (total_blocks, full_cached_bytes, first_block_bytes) = {
            let mut probe = ObservationSource::new(
                &problem,
                &admitted.value,
                count,
                crate::imaging::plane_bounds(&problem),
                false,
            );
            let mut spare = casa_imaging_runtime::free_memory(
                &native.runtime.host,
                &native.runtime.resource_policy,
            );
            probe
                .admit_cache(
                    &native.runtime.host,
                    &native.runtime.resource_policy,
                    spare / 2,
                    &mut spare,
                )
                .expect("probe cache");
            let mut block = NativeBlock::with_capacity(probe.maximum_block());
            let mut blocks = 0usize;
            let mut first = 0usize;
            probe
                .begin(all, false, SampleContent::Visibilities)
                .expect("probe begin");
            while probe.fill(&mut block).expect("probe fill") {
                if blocks == 0 {
                    first = cache::CompactBlock::estimate_bytes(&block);
                }
                blocks += 1;
            }
            let stats = probe.cache_stats();
            (blocks, stats.cached_bytes, first)
        };
        assert!(
            total_blocks >= 2,
            "expected multiple blocks: {total_blocks}"
        );

        // Configure a tight partial budget that holds a non-empty prefix (< full).
        let resume_bytes = admitted
            .value
            .stores
            .iter()
            .map(|s| s.observation().catalogue().fields.len())
            .max()
            .unwrap_or(0)
            * size_of::<u64>();
        let prefix_budget = (full_cached_bytes / 2).max(first_block_bytes + 4096 + resume_bytes);
        assert!(prefix_budget < full_cached_bytes);

        let mut source = ObservationSource::new(
            &problem,
            &admitted.value,
            count,
            crate::imaging::plane_bounds(&problem),
            false,
        );
        source.set_cache_for_test(prefix_budget, true, resume_bytes);
        let mut block = NativeBlock::with_capacity(source.maximum_block());
        let snapshot_block = |blk: &NativeBlock, dst: &mut Vec<_>| {
            for row in 0..blk.len() {
                let h = blk.header(row);
                let r = blk.row(0, row);
                dst.push((
                    h.field_row,
                    h.context.time_s.to_bits(),
                    r.uvw_m.map(f64::to_bits),
                    r.frequencies_hz
                        .iter()
                        .copied()
                        .map(f64::to_bits)
                        .collect::<Vec<_>>(),
                    r.values
                        .iter()
                        .map(|v| (v.re.to_bits(), v.im.to_bits()))
                        .collect::<Vec<_>>(),
                    r.weights
                        .iter()
                        .copied()
                        .map(f32::to_bits)
                        .collect::<Vec<_>>(),
                    r.flags.to_vec(),
                ));
            }
        };

        // Pass 1: populates prefix, streams tail, commits partial entry with spills=0.
        let mut pass1 = Vec::new();
        source
            .begin(all, false, SampleContent::Visibilities)
            .expect("pass 1 begin");
        while source.fill(&mut block).expect("pass 1 fill") {
            snapshot_block(&block, &mut pass1);
        }
        let after_pass1 = source.cache_stats();
        assert_eq!(after_pass1.spills, 0);
        assert_eq!(after_pass1.entries, 1);
        assert!(after_pass1.cached_blocks > 0);
        assert!(after_pass1.cached_blocks < total_blocks);
        assert!(after_pass1.cached_bytes <= prefix_budget);
        assert_eq!(after_pass1.ms_blocks_packed, total_blocks);

        // Pass 2: hits cached prefix, streams ONLY the uncached tail, bit-identical!
        let mut pass2 = Vec::new();
        source
            .begin(all, false, SampleContent::Visibilities)
            .expect("pass 2 begin");
        while source.fill(&mut block).expect("pass 2 fill") {
            snapshot_block(&block, &mut pass2);
        }
        let after_pass2 = source.cache_stats();
        assert_eq!(after_pass2.hits, 1);
        assert_eq!(after_pass2.spills, 0);
        assert_eq!(
            after_pass2.ms_blocks_packed,
            total_blocks + (total_blocks - after_pass1.cached_blocks)
        );
        assert_eq!(pass2, pass1);

        // Entering a Prediction write pass clears the cache immediately.
        let target = VisibilityWriteTarget(&admitted.value);
        let _writer = target
            .begin(problem.visibility_transform())
            .expect("begin write_back");
        source
            .begin(all, false, SampleContent::Prediction)
            .expect("prediction begin");
        let after_pred = source.cache_stats();
        assert_eq!(after_pred.cached_blocks, 0);
        assert_eq!(after_pred.cached_bytes, 0);
    }
}
