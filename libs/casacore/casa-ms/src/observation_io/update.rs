// SPDX-License-Identifier: LGPL-3.0-or-later
//! Update sessions: one owner that reads a store and writes its declared
//! targets back.
//!
//! [`open_update`] takes this process's write intent on the store, opens it
//! once for reading, and resolves the declared targets before any payload:
//! each names an existing variable (or one the store can create), and one
//! that other data groups share is refused unless its target accepts those
//! aliases. The session lends the same observation for reading
//! ([`UpdateSession::observation`]) and updaters for writing
//! ([`UpdateSession::updater`]), so a pass that reads `DATA` and writes
//! `MODEL_DATA` is one planned owner, not a reader racing a writer.
//!
//! Several updaters of a session may be live at once, each writing its own
//! time slice of a split traversal on its own worker: an updater claims the
//! times of each variable and partition it writes, widened to the store's
//! whole write units (an MSv4 chunk row), and an updater whose claim meets
//! a live one's is refused ([`ObservationError::Conflict`]). MSv4 updaters
//! then write disjoint chunks at once; MSv2 updaters write one batch at a
//! time, each under casacore's table lock.
//!
//! Within the process, a second update session on the same store is
//! refused ([`ObservationError::Conflict`]); independent read-only
//! observations may coexist with it and read what was published. Across
//! processes MSv2 relies on casacore's table lock, held from the session's
//! first live updater to its last; MSv4 has no lock protocol
//! ([`UpdateGuarantees`]).

use std::collections::{BTreeMap, HashSet};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock, PoisonError};

use casa_observation::{
    AccessRequest, Catalogue, Observation, ObservationError, PartitionId, ResolvedTarget,
    UpdateGuarantees, UpdateTarget, Updater, WeightRequest, WeightRule, WritableRole,
};

use super::OpenOptions;
use super::msv2::update::Msv2Update;
#[cfg(feature = "msv4")]
use super::msv4::update::Msv4Update;

/// The stores this process holds write intent on.
fn intents() -> &'static Mutex<HashSet<PathBuf>> {
    static INTENTS: OnceLock<Mutex<HashSet<PathBuf>>> = OnceLock::new();
    INTENTS.get_or_init(|| Mutex::new(HashSet::new()))
}

/// This process's write intent on one store, released when dropped.
#[derive(Debug)]
pub(super) struct Intent(PathBuf);

impl Intent {
    pub(super) fn take(path: &Path) -> Result<Self, ObservationError> {
        let path = path.canonicalize().map_err(storage)?;
        let mut held = intents()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !held.insert(path.clone()) {
            return Err(ObservationError::Conflict {
                reason: format!("an update session already holds {}", path.display()),
            });
        }
        Ok(Self(path))
    }
}

impl Drop for Intent {
    fn drop(&mut self) {
        intents()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&self.0);
    }
}

/// What one updater may write: variable `variable` of partition
/// `partition` at grid times `times`, widened to the store's whole write
/// units.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Unit {
    pub(super) partition: PartitionId,
    pub(super) variable: String,
    pub(super) times: Range<usize>,
}

/// The grid times the session's live updaters claim: for each partition
/// and variable, disjoint ranges by their first time, each with the
/// updater that holds it.
#[derive(Debug, Default)]
struct Claims {
    next: u64,
    held: BTreeMap<(PartitionId, String), BTreeMap<usize, (usize, u64)>>,
}

impl Claims {
    /// The held range of `key` that meets `times`, if any. The held ranges
    /// are disjoint, so only the last to start before `times` ends can.
    fn meeting(&self, key: &(PartitionId, String), times: &Range<usize>) -> Option<Range<usize>> {
        if times.is_empty() {
            return None;
        }
        let (&start, &(end, _)) = self.held.get(key)?.range(..times.end).next_back()?;
        (end > times.start).then_some(start..end)
    }

    /// Claim `units` for a new updater, by the id that releases them,
    /// unless a live updater claims some of the same times. A unit of no
    /// times claims nothing.
    fn claim(&mut self, units: Vec<Unit>) -> Result<u64, ObservationError> {
        let wanted = merged(units);
        for (key, ranges) in &wanted {
            for times in ranges {
                if let Some(held) = self.meeting(key, times) {
                    return Err(ObservationError::Conflict {
                        reason: format!(
                            "a live updater of this session writes {} of {:?} at grid times \
                             {held:?}, which this one's {times:?} meet: concurrent updaters \
                             write disjoint times, on MSv4 whole chunk rows (cut at the \
                             natural time blocks)",
                            key.1, key.0
                        ),
                    });
                }
            }
        }
        let id = self.next;
        self.next = self
            .next
            .checked_add(1)
            .ok_or_else(|| request_error("updater claim counter exhausted"))?;
        for (key, ranges) in wanted {
            let held = self.held.entry(key).or_default();
            for times in ranges {
                held.insert(times.start, (times.end, id));
            }
        }
        Ok(id)
    }

    /// Release updater `id`'s claims.
    fn release(&mut self, id: u64) {
        self.held.retain(|_, ranges| {
            ranges.retain(|_, (_, holder)| *holder != id);
            !ranges.is_empty()
        });
    }
}

/// `units` as each partition and variable's times, ascending, with ranges
/// that overlap or touch merged and empty ones dropped: an updater of many
/// short runs (a field selection), or of runs sharing an MSv4 chunk row,
/// claims each time once.
fn merged(units: Vec<Unit>) -> BTreeMap<(PartitionId, String), Vec<Range<usize>>> {
    let mut merged = BTreeMap::<_, Vec<Range<usize>>>::new();
    for unit in units.into_iter().filter(|unit| !unit.times.is_empty()) {
        merged
            .entry((unit.partition, unit.variable))
            .or_default()
            .push(unit.times);
    }
    for ranges in merged.values_mut() {
        ranges.sort_by_key(|times| times.start);
        ranges.dedup_by(|next, kept| {
            let joins = next.start <= kept.end;
            if joins {
                kept.end = kept.end.max(next.end);
            }
            joins
        });
    }
    merged
}

/// A live updater's claim on its units, released when the updater drops.
pub(super) struct Claim<'s> {
    claims: &'s Mutex<Claims>,
    id: u64,
}

impl Drop for Claim<'_> {
    fn drop(&mut self) {
        self.claims
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .release(self.id);
    }
}

enum Store {
    V2(Box<Msv2Update>),
    #[cfg(feature = "msv4")]
    V4(Msv4Update),
}

/// A store opened for update: one owner that reads it and writes its
/// declared targets.
pub struct UpdateSession {
    store: Store,
    targets: Vec<ResolvedTarget>,
    claims: Mutex<Claims>,
    _intent: Intent,
}

/// Open the store at `path` for update, as [`super::open`] chooses its
/// adapter, writing `targets`.
///
/// # Errors
///
/// [`ObservationError::Conflict`] when another update session of this
/// process holds the store; [`ObservationError::InvalidRequest`] when a
/// target names a group or variable the store lacks and cannot create, or a
/// variable other groups share without accepting them; as [`super::open`]
/// otherwise. Nothing is written.
#[cfg(unix)]
pub fn open_update(
    path: impl AsRef<Path>,
    options: &OpenOptions,
    targets: &[UpdateTarget],
) -> Result<UpdateSession, ObservationError> {
    let path = path.as_ref();
    let intent = Intent::take(path)?;
    let store = if super::is_msv4_store(path) {
        #[cfg(feature = "msv4")]
        {
            Store::V4(Msv4Update::open(path, options)?)
        }
        #[cfg(not(feature = "msv4"))]
        return Err(ObservationError::Unsupported {
            what: "an MSv4 store without casa-ms's msv4 feature",
        });
    } else {
        Store::V2(Box::new(Msv2Update::open(path, options)?))
    };
    UpdateSession::with(store, targets, intent)
}

impl UpdateSession {
    /// An update session over `observation`, a MeasurementSet v2 opened
    /// already (with a grant for its index,
    /// [`Msv2Observation::open_granted`](super::Msv2Observation::open_granted)),
    /// writing `targets`: [`open_update`]'s session, without opening and
    /// indexing the MeasurementSet a second time.
    ///
    /// # Errors
    ///
    /// As [`open_update`], and when MAIN's rows changed since `observation`
    /// opened.
    #[cfg(unix)]
    pub fn over_msv2(
        observation: super::Msv2Observation,
        targets: &[UpdateTarget],
    ) -> Result<Self, ObservationError> {
        let intent = Intent::take(observation.path()?)?;
        let store = Store::V2(Box::new(Msv2Update::over(observation)?));
        Self::with(store, targets, intent)
    }

    /// An update session over `observation`, an MSv4 processing set opened
    /// already, writing `targets`: [`open_update`]'s session, without
    /// opening the processing set a second time.
    ///
    /// # Errors
    ///
    /// As [`open_update`].
    #[cfg(all(unix, feature = "msv4"))]
    pub fn over_msv4(
        observation: super::Msv4Observation,
        targets: &[UpdateTarget],
    ) -> Result<Self, ObservationError> {
        let intent = Intent::take(observation.path())?;
        let store = Store::V4(Msv4Update::over(observation));
        Self::with(store, targets, intent)
    }

    /// The session of `store`, its `targets` resolved, under `intent`.
    fn with(
        store: Store,
        targets: &[UpdateTarget],
        intent: Intent,
    ) -> Result<Self, ObservationError> {
        let catalogue = match &store {
            Store::V2(update) => update.observation().catalogue(),
            #[cfg(feature = "msv4")]
            Store::V4(update) => update.observation().catalogue(),
        };
        let is_msv4 = !matches!(store, Store::V2(_));
        // A derived visibility group the session creates inherits each missing
        // partition's initialization-group flags and weights, so it aliases
        // targets writing those variables before it exists.
        let creating: Vec<String> = targets
            .iter()
            .filter(|target| {
                target.create
                    && created_variable_name(target.role, &target.data_group, is_msv4).is_some()
                    && catalogue
                        .partitions
                        .iter()
                        .any(|entry| entry.data_group(&target.data_group).is_none())
            })
            .map(|target| target.data_group.clone())
            .collect();
        let targets = targets
            .iter()
            .map(|target| resolve(catalogue, target, is_msv4, &creating))
            .collect::<Result<Vec<_>, _>>()?;
        match &store {
            Store::V2(update) => update.preflight(&targets)?,
            #[cfg(feature = "msv4")]
            Store::V4(_) => {}
        }
        Ok(UpdateSession {
            store,
            targets,
            claims: Mutex::default(),
            _intent: intent,
        })
    }

    /// The observation, for reading: the same store the updaters write.
    /// On MSv4, its catalogue reflects the groups present when the session
    /// opened. Open a fresh observation to read groups created by this session.
    #[must_use]
    pub fn observation(&self) -> &dyn Observation {
        match &self.store {
            Store::V2(update) => update.observation(),
            #[cfg(feature = "msv4")]
            Store::V4(update) => update.observation(),
        }
    }

    /// Whether the held update session writes an MSv4 processing set.
    #[must_use]
    pub fn is_msv4(&self) -> bool {
        !matches!(self.store, Store::V2(_))
    }

    /// The declared targets as the store resolved them.
    #[must_use]
    pub fn targets(&self) -> &[ResolvedTarget] {
        &self.targets
    }

    #[cfg(test)]
    pub(super) fn clear_lock_for_test(&self) {
        if let Store::V2(update) = &self.store {
            update.clear_lock_for_test();
        }
    }

    /// Save the MSv4 active flags as the next unused `<prefix>_N` version.
    /// The selected partition and target indices must refer to the physical
    /// flag arrays restored by the public flag-version operation.
    ///
    /// The session's intent covers both backup and subsequent updates.
    /// Exclusive access to the session keeps live updaters out of the backup.
    ///
    /// # Errors
    /// For an MSv2 store, an invalid or unrestorable target, insufficient
    /// backup workspace, or a storage failure. Active flags are not changed.
    #[cfg(unix)]
    pub fn save_flag_backup(
        &mut self,
        selected: impl IntoIterator<Item = (PartitionId, usize)>,
        prefix: &str,
        comment: &str,
        budget: usize,
    ) -> Result<String, ObservationError> {
        match &self.store {
            #[cfg(feature = "msv4")]
            Store::V4(update) => {
                let targets = selected
                    .into_iter()
                    .map(|(partition, index)| {
                        self.targets
                            .get(index)
                            .filter(|target| target.target.role == WritableRole::Flags)
                            .map(|target| (partition, target.variable.as_str()))
                            .ok_or_else(|| {
                                request_error(format!(
                                    "session target {index} is not a flag target"
                                ))
                            })
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                update.save_flag_backup(targets, prefix, comment, budget)
            }
            Store::V2(_) => {
                let _ = (selected, prefix, comment, budget);
                Err(ObservationError::Unsupported {
                    what: "observation-session flag backups on MSv2",
                })
            }
        }
    }

    /// Initialize declared MSv4 destinations for an operation whose result
    /// includes the newly seeded groups even when it writes no batches.
    ///
    /// # Errors
    /// On an MSv2 store, or when the MSv4 store cannot publish the groups.
    pub fn initialize_msv4_targets(&self) -> Result<(), ObservationError> {
        match &self.store {
            Store::V2(_) => Err(request_error(
                "initializing data groups requires an MSv4 store",
            )),
            #[cfg(feature = "msv4")]
            Store::V4(update) => update.prepare_targets(&self.targets),
        }
    }

    /// What this store's updates guarantee on failure.
    #[must_use]
    pub fn guarantees(&self) -> UpdateGuarantees {
        match &self.store {
            Store::V2(_) => UpdateGuarantees {
                atomic_units: false,
                cross_process_lock: true,
            },
            #[cfg(feature = "msv4")]
            Store::V4(_) => UpdateGuarantees {
                atomic_units: true,
                cross_process_lock: false,
            },
        }
    }

    /// An updater for the traversal `request` binds, writing the targets
    /// numbered `targets` (positions in [`Self::targets`]) batch for batch.
    ///
    /// Several may be live at once, each for its own times: a time split's
    /// slices ([`casa_observation::TimeSplit`]), each on its own worker. An
    /// updater claims the grid times of each variable and partition it
    /// writes, widened on MSv4 to whole chunk rows, so slices cut at the
    /// store's natural time blocks write at once there; MSv2 updaters write
    /// one batch at a time.
    ///
    /// # Errors
    ///
    /// [`ObservationError::Conflict`] while a live updater of this session
    /// claims some of the same times of a variable and partition (on MSv4,
    /// the same chunk rows); [`ObservationError::InvalidRequest`] for an
    /// unknown target,
    /// two targets writing one variable (whichever wrote last would win), or
    /// a request the observation cannot bind; a storage error when the
    /// store cannot be prepared for writing (MSv2: casacore's write lock,
    /// a column to create).
    pub fn updater(
        &self,
        request: &AccessRequest,
        targets: &[usize],
    ) -> Result<Box<dyn Updater + '_>, ObservationError> {
        let bound = self.resolve_bound_targets(targets)?;
        // A weight write replaces stored weights: patches made from 1/σ²
        // weights would write sigmas as weights unannounced. Refused here
        // when the request would make them (an MSv4's fallback reads the
        // stored weights), and batch for batch by the patch check, which
        // reads each batch's weight rule.
        if request.weights != WeightRequest::Stored
            && bound
                .iter()
                .any(|target| target.target.role == WritableRole::Weights)
            && self
                .observation()
                .estimate(request)?
                .partitions
                .iter()
                .filter_map(|partition| partition.weights.as_ref())
                .any(|source| source.rule != WeightRule::Stored)
        {
            return Err(request_error(
                "a weight write is bound to a traversal of the stored weights \
                 (WeightRequest::Stored), not of weights made from the sigmas",
            ));
        }
        let claim = |units| self.claim(units);
        match &self.store {
            Store::V2(update) => update.updater(request, &bound, claim),
            #[cfg(feature = "msv4")]
            Store::V4(update) => update.updater(request, &bound, &self.targets, claim),
        }
    }

    /// The most bytes an updater bound to `request` and the targets
    /// numbered `targets` holds while it writes a batch, besides the values
    /// it is given: what a pass that writes admits for it. On MSv2, the
    /// cells of the largest batch's rows, built or read and merged, and the
    /// mutation that writes them, or the seeding of a `MODEL_DATA` the
    /// session creates. On MSv4 it covers all bindings and claims plus
    /// the larger of group initialization and writing (one partition's
    /// windows, one chunk replacement and pending directory syncs).
    ///
    /// # Errors
    ///
    /// As [`Self::updater`] for an unknown or duplicate target or a request
    /// the observation cannot estimate; a storage error when the store's
    /// layout cannot be read.
    pub fn write_bytes(
        &self,
        request: &AccessRequest,
        targets: &[usize],
    ) -> Result<usize, ObservationError> {
        let bound = self.resolve_bound_targets(targets)?;
        match &self.store {
            Store::V2(update) => update.write_bytes(request, &bound),
            #[cfg(feature = "msv4")]
            Store::V4(update) => update.write_bytes(request, &bound, &self.targets),
        }
    }

    fn resolve_bound_targets(
        &self,
        targets: &[usize],
    ) -> Result<Vec<&ResolvedTarget>, ObservationError> {
        let bound = targets
            .iter()
            .map(|&index| {
                self.targets
                    .get(index)
                    .ok_or_else(|| request_error(format!("the session has no target {index}")))
            })
            .collect::<Result<Vec<_>, _>>()?;
        for (index, target) in bound.iter().enumerate() {
            if bound[..index]
                .iter()
                .any(|earlier| earlier.variable == target.variable)
            {
                return Err(request_error(format!(
                    "two bound targets write {}; bind it once",
                    target.variable
                )));
            }
        }
        Ok(bound)
    }

    /// Claim `units` for a new updater ([`Claims::claim`]).
    fn claim(&self, units: Vec<Unit>) -> Result<Claim<'_>, ObservationError> {
        let id = self
            .claims
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .claim(units)?;
        Ok(Claim {
            claims: &self.claims,
            id,
        })
    }
}

fn role_variable(group: &casa_observation::DataGroupEntry, role: WritableRole) -> &str {
    match role {
        WritableRole::Visibilities => &group.visibilities,
        WritableRole::Flags => &group.flags,
        WritableRole::Weights => &group.weights,
    }
}

/// `target` resolved against `catalogue`: the variable it writes in every
/// partition that has its group, and the other groups reading it, those
/// the session is `creating` included.
fn resolve(
    catalogue: &Catalogue,
    target: &UpdateTarget,
    is_msv4: bool,
    creating: &[String],
) -> Result<ResolvedTarget, ObservationError> {
    let mut variable: Option<String> = None;
    let mut aliases: Vec<String> = Vec::new();
    let mut missing_partition = false;
    for entry in &catalogue.partitions {
        let Some((_, group)) = entry.data_group(&target.data_group) else {
            missing_partition = true;
            continue;
        };
        let name = role_variable(group, target.role);
        if variable.as_deref().is_some_and(|known| known != name) {
            return Err(ObservationError::Unsupported {
                what: "a target whose variable differs between partitions",
            });
        }
        for other in &entry.data_groups {
            if other.name != target.data_group
                && role_variable(other, target.role) == name
                && !aliases.contains(&other.name)
            {
                aliases.push(other.name.clone());
            }
        }
        if variable.is_none() {
            variable = Some(name.to_owned());
        }
    }
    let (variable, created) = match variable {
        Some(existing)
            if missing_partition && target.create && target.role == WritableRole::Visibilities =>
        {
            let expected = created_variable(target, is_msv4)?;
            if existing != expected {
                return Err(ObservationError::Unsupported {
                    what: "a target whose variable differs between partitions",
                });
            }
            (existing, true)
        }
        Some(existing) => (existing, false),
        None => (created_variable(target, is_msv4)?, true),
    };
    if target.role != WritableRole::Visibilities {
        for group in creating {
            if *group == target.data_group || aliases.contains(group) {
                continue;
            }
            let shares_variable = catalogue.partitions.iter().any(|entry| {
                entry.data_group(group).is_none()
                    && entry.initialization_group().is_some_and(|(_, template)| {
                        role_variable(template, target.role) == variable
                    })
            });
            if shares_variable {
                aliases.push(group.clone());
            }
        }
    }
    if !aliases.is_empty() && target.aliases == casa_observation::AliasScope::Refuse {
        return Err(request_error(format!(
            "{:?} of group {} is {variable}, which group(s) {} also read; accept the aliases \
             to write it for all of them",
            target.role,
            target.data_group,
            aliases.join(", ")
        )));
    }
    Ok(ResolvedTarget {
        target: target.clone(),
        variable,
        aliases,
        created,
    })
}

fn created_variable_name(
    role: WritableRole,
    data_group: &str,
    is_msv4: bool,
) -> Option<&'static str> {
    match (role, data_group, is_msv4) {
        (WritableRole::Visibilities, "corrected", false) => Some("CORRECTED_DATA"),
        (WritableRole::Visibilities, "model", false) => Some("MODEL_DATA"),
        (WritableRole::Visibilities, "corrected", true) => Some("VISIBILITY_CORRECTED"),
        (WritableRole::Visibilities, "model", true) => Some("VISIBILITY_MODEL"),
        _ => None,
    }
}

/// The column a target creates, where the store can add one: the
/// visibilities of `corrected` or `model` (the MSv2 updater says how each
/// is seeded).
fn created_variable(target: &UpdateTarget, is_msv4: bool) -> Result<String, ObservationError> {
    let Some(column) = created_variable_name(target.role, &target.data_group, is_msv4) else {
        return Err(request_error(format!(
            "no partition has data group {}",
            target.data_group
        )));
    };
    if !target.create {
        return Err(request_error(format!(
            "no partition has data group {}; declare the target with create to add {column}",
            target.data_group
        )));
    }
    Ok(column.to_string())
}

pub(super) fn request_error(reason: impl Into<String>) -> ObservationError {
    ObservationError::InvalidRequest {
        reason: reason.into(),
    }
}

pub(super) fn storage(error: impl std::error::Error + Send + Sync + 'static) -> ObservationError {
    ObservationError::Storage(Box::new(error))
}

#[cfg(test)]
mod claim_tests {
    use super::*;

    fn unit(variable: &str, times: Range<usize>) -> Unit {
        Unit {
            partition: PartitionId(0),
            variable: variable.to_string(),
            times,
        }
    }

    /// An updater's runs are claimed merged; a claim meets only times a
    /// live updater holds, of the same partition and variable, and the
    /// times are free again once that updater drops.
    #[test]
    fn claims_merge_runs_and_meet_only_held_times() {
        let key = |variable: &str| (PartitionId(0), variable.to_string());
        let runs = merged(vec![
            unit("DATA", 4..6),
            unit("DATA", 0..2),
            unit("DATA", 2..3),
            unit("DATA", 5..8),
            unit("DATA", 9..9),
            unit("FLAG", 1..2),
        ]);
        assert_eq!(runs[&key("DATA")], [0..3, 4..8]);
        assert_eq!(runs[&key("FLAG")].as_slice(), std::slice::from_ref(&(1..2)));

        let mut claims = Claims::default();
        let first = claims
            .claim(vec![unit("DATA", 0..3), unit("DATA", 6..8)])
            .expect("first");
        // Gaps and neighbours, another variable and no times are free.
        let second = claims
            .claim(vec![
                unit("DATA", 3..6),
                unit("DATA", 8..9),
                unit("FLAG", 0..9),
                unit("DATA", 1..1),
            ])
            .expect("second");
        for taken in [0..1, 2..4, 5..7, 7..20] {
            let refused = claims.claim(vec![unit("DATA", 20..21), unit("DATA", taken.clone())]);
            assert!(
                matches!(refused, Err(ObservationError::Conflict { .. })),
                "{taken:?}"
            );
        }
        assert_eq!(
            claims.held[&key("DATA")].len(),
            4,
            "a refused claim holds nothing"
        );
        claims.release(first);
        claims.claim(vec![unit("DATA", 0..3)]).expect("released");
        claims.release(second);
        assert!(claims.meeting(&key("FLAG"), &(0..9)).is_none());
        // An empty query range inside a held range must not report a conflict.
        assert!(claims.meeting(&key("DATA"), &(1..1)).is_none());
    }

    #[test]
    fn partial_partition_creation_marks_created_and_limits_aliases_to_shared_variables() {
        use casa_core::measures::direction::DirectionRef;
        use casa_core::measures::frequency::FrequencyRef;
        use casa_core::measures::{EpochRef, MjdHighPrec};
        use casa_observation::{
            AliasScope, DataGroupEntry, ObservationId, PartitionEntry, UvwFrame, VisibilityUnits,
            WindowId,
        };

        let make_group = |name: &str, vis: &str, flags: &str, weights: &str| DataGroupEntry {
            name: name.to_owned(),
            visibilities: vis.to_owned(),
            flags: flags.to_owned(),
            weights: weights.to_owned(),
            uvw: "UVW".to_owned(),
            units: VisibilityUnits::Undeclared,
            uvw_frame: UvwFrame {
                effective: DirectionRef::J2000,
                stored_label: Some(DirectionRef::J2000),
            },
        };
        let make_partition = |groups: Vec<DataGroupEntry>| PartitionEntry {
            spectral_window: "spw0".to_owned(),
            window: WindowId(0),
            frequencies_hz: vec![1.0e9],
            frequency_frame: FrequencyRef::TOPO,
            channel_widths_hz: vec![1.0e6],
            correlations: vec![],
            intents: vec![],
            observation: ObservationId(0),
            feeds: None,
            fields: vec![],
            scans: vec![],
            baselines: vec![],
            time_scale: EpochRef::UTC,
            time_origin: MjdHighPrec::new(0.0, 0.0),
            data_groups: groups,
            receptors: BTreeMap::new(),
            states: vec![],
            processor: None,
        };

        let catalogue = Catalogue {
            partitions: vec![
                make_partition(vec![
                    make_group("base", "VISIBILITY", "FLAG", "WEIGHT"),
                    make_group("model", "VISIBILITY_MODEL", "FLAG", "WEIGHT"),
                    make_group(
                        "custom",
                        "VISIBILITY_CUSTOM",
                        "FLAG_CUSTOM",
                        "WEIGHT_CUSTOM",
                    ),
                ]),
                make_partition(vec![
                    make_group("base", "VISIBILITY", "FLAG", "WEIGHT"),
                    make_group(
                        "custom",
                        "VISIBILITY_CUSTOM",
                        "FLAG_CUSTOM",
                        "WEIGHT_CUSTOM",
                    ),
                ]),
            ],
            ..Catalogue::default()
        };

        // Partial-partition creation of "model" must report created = true.
        let model_create = UpdateTarget {
            create: true,
            ..UpdateTarget::new("model", WritableRole::Visibilities)
        };
        let creating = vec!["model".to_owned()];
        let resolved_model = resolve(&catalogue, &model_create, true, &creating).unwrap();
        assert!(resolved_model.created);
        assert_eq!(resolved_model.variable, "VISIBILITY_MODEL");

        // Unsupported group name with create: true missing in partition 1 must fail.
        let bad_create = UpdateTarget {
            create: true,
            ..UpdateTarget::new("custom", WritableRole::Visibilities)
        };
        let bad_catalogue = Catalogue {
            partitions: vec![
                make_partition(vec![
                    make_group("base", "VISIBILITY", "FLAG", "WEIGHT"),
                    make_group(
                        "custom",
                        "VISIBILITY_CUSTOM",
                        "FLAG_CUSTOM",
                        "WEIGHT_CUSTOM",
                    ),
                ]),
                make_partition(vec![make_group("base", "VISIBILITY", "FLAG", "WEIGHT")]),
            ],
            ..Catalogue::default()
        };
        assert!(matches!(
            resolve(&bad_catalogue, &bad_create, true, &[]),
            Err(ObservationError::InvalidRequest { .. })
        ));

        // Creating "model" inherits base's FLAG, NOT custom's independent FLAG_CUSTOM.
        let custom_flags = UpdateTarget {
            aliases: AliasScope::Refuse,
            ..UpdateTarget::new("custom", WritableRole::Flags)
        };
        let resolved_custom_flags = resolve(&catalogue, &custom_flags, true, &creating).unwrap();
        assert!(resolved_custom_flags.aliases.is_empty());

        // Writing base's FLAG does alias the existing/creating "model" group and is refused under Refuse.
        let base_flags = UpdateTarget {
            aliases: AliasScope::Refuse,
            ..UpdateTarget::new("base", WritableRole::Flags)
        };
        assert!(matches!(
            resolve(&catalogue, &base_flags, true, &creating),
            Err(ObservationError::InvalidRequest { .. })
        ));
    }
}

#[cfg(all(test, feature = "msv4", unix))]
mod tests {
    use std::path::Path;

    use casa_observation::{
        BatchBuffers, CorrelationRequest, Grouping, PartitionId, PatchValues, ReadEvent, Roles,
        TimeSelection,
    };
    use num_complex::Complex32;

    use super::super::msv4::store::FailurePoint;
    use super::*;

    /// The MSv4 fixture, unpacked under `root`.
    fn fixture(root: &Path) -> std::path::PathBuf {
        let archive = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/ms_trial/ms_trial.ps.zarr.tgz");
        tar::Archive::new(flate2::read::GzDecoder::new(
            std::fs::File::open(archive).expect("fixture"),
        ))
        .unpack(root)
        .expect("unpack");
        root.join("ms_trial.ps.zarr")
    }

    /// Every channel and product of four whole times per batch.
    fn request(observation: &dyn Observation) -> AccessRequest {
        let all = AccessRequest {
            partitions: vec![PartitionId(0)],
            data_group: "base".to_string(),
            roles: Roles::ALL,
            channels: 0..8,
            times: TimeSelection::All,
            fields: casa_observation::FieldSelection::All,
            weights: WeightRequest::Stored,
            correlations: CorrelationRequest::ALL,
            grouping: Grouping::None,
            batch_bytes: usize::MAX,
        };
        let held =
            observation.estimate(&all).expect("estimate").partitions[0].held_bytes_per_time();
        AccessRequest {
            batch_bytes: 4 * held,
            ..all
        }
    }

    /// The store's visibilities and flags, `[time, baseline, channel,
    /// product]` in order, read afresh.
    fn contents(path: &Path) -> (Vec<Complex32>, Vec<bool>) {
        let observation = super::super::open(path, &OpenOptions::default()).expect("open");
        let request = request(observation.as_ref());
        let mut traversal = observation.bind_read(&request).expect("bind");
        let mut buffers = BatchBuffers::default();
        let (mut values, mut flags) = (Vec::new(), Vec::new());
        while let Some(ReadEvent::Batch(batch)) = traversal.next(&mut buffers).expect("read") {
            values.extend(batch.group.values.expect("values").iter().copied());
            flags.extend(batch.group.flags.expect("flags").iter().copied());
        }
        (values, flags)
    }

    /// One batch's values, owned.
    enum Owned {
        Visibilities(ndarray::Array3<Complex32>),
        SetFlags(ndarray::Array3<bool>),
    }

    impl Owned {
        fn view(&self) -> PatchValues<'_> {
            match self {
                Self::Visibilities(values) => PatchValues::visibilities(values.view()),
                Self::SetFlags(set) => PatchValues::Flags {
                    set: Some(set.view()),
                    clear: None,
                },
            }
        }
    }

    fn doubled(batch: &casa_observation::VisibilityBatch<'_>) -> Owned {
        Owned::Visibilities(batch.group.values.expect("values").mapv(|v| v * 2.0))
    }

    /// Open `path` for `target`, fail the replacement after `completed`
    /// ones at `point`, and write every batch with `values`.
    fn failing_pass(
        path: &Path,
        target: WritableRole,
        (completed, point): (usize, FailurePoint),
        values: impl Fn(&casa_observation::VisibilityBatch<'_>) -> Owned,
    ) -> Result<UpdateReport, ObservationError> {
        let session = open_update(
            path,
            &OpenOptions::default(),
            &[UpdateTarget::new("base", target)],
        )?;
        let Store::V4(update) = &session.store else {
            panic!("an MSv4 session");
        };
        update.fail_after(completed, point);
        let request = request(session.observation());
        let mut traversal = session.observation().bind_read(&request)?;
        let mut updater = session.updater(&request, &[0])?;
        let mut buffers = BatchBuffers::default();
        while let Some(event) = traversal.next(&mut buffers)? {
            let ReadEvent::Batch(batch) = event else {
                continue;
            };
            updater.write(&batch, &[values(&batch).view()])?;
        }
        updater.finish()
    }

    use casa_observation::UpdateReport;

    /// A replacement that fails after its temporary file is written, as a
    /// process killed there leaves it, publishes nothing of that chunk:
    /// every chunk reads back whole, old or new. The fixture's six
    /// `[5, 10, 4, 4]` chunks are replaced row by row, so failing the
    /// third leaves times 0..5 new and times 5..12 old, with the temporary
    /// file beside the old chunk.
    #[test]
    fn a_failed_replacement_leaves_each_chunk_old_or_new() {
        let root = tempfile::tempdir().expect("root");
        let path = fixture(root.path());
        let (before, _) = contents(&path);
        let failed = failing_pass(
            &path,
            WritableRole::Visibilities,
            (2, FailurePoint::BeforeRename),
            doubled,
        );
        assert!(
            matches!(failed, Err(ObservationError::Storage(_))),
            "{failed:?}"
        );
        let (after, _) = contents(&path);
        let per_time = 10 * 8 * 4;
        for (index, (old, new)) in before.iter().zip(&after).enumerate() {
            let expected = if index / per_time < 5 {
                *old * 2.0
            } else {
                *old
            };
            assert_eq!(*new, expected, "element {index}, time {}", index / per_time);
        }
        let stray = std::fs::read_dir(path.join("ms_trial_0/VISIBILITY/c/1/0/0"))
            .expect("chunk directory")
            .filter_map(Result::ok)
            .any(|entry| entry.file_name().to_string_lossy().contains(".replacing-"));
        assert!(
            stray,
            "the killed replacement's temporary file stays, unread"
        );
    }

    #[test]
    fn a_whole_msv4_replacement_shares_the_live_update_intent() {
        use crate::observation_io::creation::Msv4Replacement;

        let root = tempfile::tempdir().unwrap();
        let path = fixture(root.path());
        let before = contents(&path);
        let observation = super::super::Msv4Observation::open(&path).unwrap();
        let request = [UpdateTarget::new("base", WritableRole::Visibilities)];
        let update = open_update(&path, &OpenOptions::default(), &request).unwrap();
        for result in [
            Msv4Replacement::hold(&path),
            Msv4Replacement::hold_opened(&observation),
        ] {
            assert!(matches!(result, Err(ObservationError::Conflict { .. })));
        }
        assert_eq!(contents(&path), before);
        drop(update);
        let replacement = Msv4Replacement::hold_opened(&observation).unwrap();
        assert!(matches!(
            open_update(&path, &OpenOptions::default(), &request),
            Err(ObservationError::Conflict { .. })
        ));
        drop(replacement);
        assert!(open_update(&path, &OpenOptions::default(), &request).is_ok());
    }

    /// A late path substitution cannot redirect an already bound write.
    #[test]
    fn late_directory_replacement_does_not_redirect_a_bound_update() {
        let root = tempfile::tempdir().expect("root");
        let other = tempfile::tempdir_in(root.path()).expect("other");
        let path = fixture(root.path());
        let replacement = fixture(other.path());
        let relocated = root.path().join("relocated.ps.zarr");
        let before = contents(&replacement);
        let observation = super::super::Msv4Observation::open(&path).unwrap();
        let session = UpdateSession::over_msv4(
            observation,
            &[UpdateTarget::new("base", WritableRole::Visibilities)],
        )
        .unwrap();
        let request = request(session.observation());
        let mut traversal = session.observation().bind_read(&request).unwrap();
        let mut updater = session.updater(&request, &[0]).unwrap();
        let mut buffers = BatchBuffers::default();
        let Some(ReadEvent::Batch(batch)) = traversal.next(&mut buffers).unwrap() else {
            panic!("fixture has a visibility batch");
        };
        std::fs::rename(&path, &relocated).unwrap();
        std::fs::rename(&replacement, &path).unwrap();
        let patched = batch.shape().iter().product::<usize>();
        updater.write(&batch, &[doubled(&batch).view()]).unwrap();
        updater
            .finish()
            .expect("the captured store stays addressable");
        assert!(
            contents(&path) == before,
            "the replacement store must stay unchanged"
        );
        let (values, flags) = contents(&relocated);
        assert_eq!(flags, before.1);
        for (index, (&actual, &original)) in values.iter().zip(&before.0).enumerate() {
            let expected = if index < patched {
                original * 2.0
            } else {
                original
            };
            assert_eq!(actual, expected, "element {index} of the captured store");
        }
    }

    /// An absent chunk (one equal to the fill value is never stored) is
    /// first written by an update; when that write fails it stays absent
    /// and reads as the fill value. `FLAG`'s chunk `c/2/0/0/0` is absent in
    /// the fixture and is the fifth replaced.
    #[test]
    fn a_failed_first_write_leaves_an_absent_chunk_absent() {
        let root = tempfile::tempdir().expect("root");
        let path = fixture(root.path());
        let absent = path.join("ms_trial_0/FLAG/c/2/0/0/0");
        assert!(!absent.exists());
        let (_, before) = contents(&path);
        let set_all = |batch: &casa_observation::VisibilityBatch<'_>| {
            Owned::SetFlags(ndarray::Array3::from_elem(batch.shape(), true))
        };
        let failed = failing_pass(
            &path,
            WritableRole::Flags,
            (4, FailurePoint::BeforeRename),
            set_all,
        );
        assert!(
            matches!(failed, Err(ObservationError::Storage(_))),
            "{failed:?}"
        );
        assert!(!absent.exists(), "still absent");
        let (_, after) = contents(&path);
        let per_time = 10 * 8 * 4;
        for (index, (old, new)) in before.iter().zip(&after).enumerate() {
            let time = index / per_time;
            let channel = index / 4 % 8;
            let replaced = time < 10;
            let expected = replaced || *old;
            assert_eq!(
                *new, expected,
                "element {index} (time {time}, channel {channel})"
            );
        }
    }

    /// A failure before any byte of a replacement is written changes
    /// nothing.
    #[test]
    fn a_failure_before_writing_changes_nothing() {
        let root = tempfile::tempdir().expect("root");
        let path = fixture(root.path());
        let before = contents(&path);
        let failed = failing_pass(
            &path,
            WritableRole::Visibilities,
            (0, FailurePoint::BeforeWrite),
            doubled,
        );
        assert!(
            matches!(failed, Err(ObservationError::Storage(_))),
            "{failed:?}"
        );
        assert_eq!(contents(&path), before);
    }

    #[test]
    fn write_bytes_rejects_duplicate_target_binding() {
        let root = tempfile::tempdir().expect("root");
        let path = fixture(root.path());
        let session = open_update(
            &path,
            &OpenOptions::default(),
            &[UpdateTarget::new("base", WritableRole::Visibilities)],
        )
        .expect("session");
        let req = request(session.observation());
        let err = session
            .write_bytes(&req, &[0, 0])
            .expect_err("duplicate targets writing the same variable must fail");
        assert!(
            matches!(err, ObservationError::InvalidRequest { ref reason } if reason.contains("bind it once")),
            "{err:?}"
        );
    }
}
