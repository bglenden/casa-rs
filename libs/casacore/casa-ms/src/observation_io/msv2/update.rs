// SPDX-License-Identifier: LGPL-3.0-or-later
//! Writing back to a MeasurementSet v2 through production's bounded
//! selected-row mutation (`MeasurementSetWriteSession`).
//!
//! The session holds casacore's write lock on MAIN while any of its
//! updaters is live, so another process waits for a pass, not for each
//! batch, and it reopens its handle each time it takes the lock, so what
//! an updater reads and merges is never older than the lock it writes
//! under. Each batch is written by a mutation session of its own under that
//! lock; the session's updaters write one batch at a time whatever their
//! number. A batch's samples are their grid cells' rows; a padded cell has
//! no row and receives nothing. A cell the patch supplies whole (every
//! channel and product, and for flags every element set or cleared) is
//! written without reading it; any other is read and merged. Writes are in
//! place, as casacore's are: a failure leaves the rows already written.
//!
//! A `CORRECTED_DATA` the session creates starts as `DATA`'s copy and a
//! `MODEL_DATA` as CASA's initial model (1, 0 in the cross hands), as CASA
//! initializes them, so rows and channels a pass does not reach read as
//! uncorrected data and a unit point source.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};

use casa_tables::TableWriteLock;

use casa_core::ArrayValue;
use casa_core::measures::MjdHighPrec;
use casa_observation::{
    AccessRequest, BatchAddress, ObservationError, PartitionEntry, PatchValues, ResolvedTarget,
    TimeRuns, UpdateReport, Updater, VisibilityBatch, WritableRole, check_values,
    refuse_payload_checks,
};

use super::index::NO_ROW;
use super::standard_scratch::{
    STANDARD_SCRATCH_COLUMNS, StandardScratch, bounded_standard_scratch_workspace,
    is_standard_scratch, standard_scratch_workspace,
};
use super::tiled_update::{
    self, Column, Window, column_cells, covers_whole, product_indices, refuse_unaddressable,
};
use super::{Msv2Observation, OpenOptions};
use crate::column_def::build_table_schema;
use crate::observation_io::update::{Claim, Unit, request_error, storage};
use crate::schema::main_table::VisibilityDataColumn;
use crate::{
    MeasurementSet, MeasurementSetColumnStorage, MeasurementSetColumnWriteMode,
    MeasurementSetMutationBatch, MeasurementSetMutationColumnBatch,
    MeasurementSetMutationColumnValues, MeasurementSetWriteColumnPlan, MeasurementSetWritePlan,
    MeasurementSetWriteResources, MeasurementSetWriteSession,
};

#[cfg(unix)]
type DirIdentity = (u64, u64);
#[cfg(not(unix))]
type DirIdentity = ();

fn dir_identity(path: &Path) -> Result<DirIdentity, ObservationError> {
    let metadata = std::fs::symlink_metadata(path).map_err(storage)?;
    if !metadata.file_type().is_dir() {
        return Err(request_error(format!(
            "MAIN path {} is no longer a regular directory",
            path.display()
        )));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt as _;
        Ok((metadata.dev(), metadata.ino()))
    }
    #[cfg(not(unix))]
    {
        Ok(())
    }
}

fn verify_dir_identity(path: &Path, expected: DirIdentity) -> Result<(), ObservationError> {
    if dir_identity(path)? != expected {
        return Err(request_error(format!(
            "MAIN directory {} was replaced since the update session opened",
            path.display()
        )));
    }
    Ok(())
}

/// An MSv2 opened for update: the observation it reads and the
/// MeasurementSet handle its updaters write through.
pub(in crate::observation_io) struct Msv2Update {
    observation: Msv2Observation,
    path: PathBuf,
    identity: DirIdentity,
    /// MAIN's rows, each of which one grid cell addresses.
    rows: usize,
    writer: Mutex<Writer>,
    /// Fixed sparse workspace of scratch columns present at session start.
    /// Preparation checks this again on the reopened and locked handles.
    standard_scratch_limits: [Option<usize>; STANDARD_SCRATCH_COLUMNS.len()],
}

/// The handle the updaters write through, and casacore's write lock on
/// MAIN while any of them is live.
struct Writer {
    ms: MeasurementSet,
    /// Taken for the first live updater and released, publishing the
    /// session's writes, when the last goes; taken again, with `ms`
    /// reopened under it, after a failed write released it.
    lock: Option<TableWriteLock>,
    live: usize,
}

impl Writer {
    /// Hold MAIN's write lock: take it, waiting as casacore does, when it
    /// is not held, and reopen the handle under it.
    fn hold(
        &mut self,
        path: &Path,
        rows: usize,
        identity: DirIdentity,
    ) -> Result<(), ObservationError> {
        if let Some(lock) = &self.lock {
            if !lock.matches_table_path(path) {
                return Err(request_error(format!(
                    "MAIN directory or lock at {} was replaced while locked",
                    path.display()
                )));
            }
            return Ok(());
        }
        verify_dir_identity(path, identity)?;
        let lock = TableWriteLock::acquire_to_reread(path, 0).map_err(storage)?;
        self.reopen(path, rows, identity)?;
        if !lock.matches_table_path(path) {
            return Err(request_error(format!(
                "MAIN directory or lock at {} was replaced while acquiring the write lock",
                path.display()
            )));
        }
        self.lock = Some(lock);
        Ok(())
    }

    /// Open the handle afresh, refusing a MAIN whose rows or directory
    /// identity no longer match what the session opened.
    fn reopen(
        &mut self,
        path: &Path,
        rows: usize,
        identity: DirIdentity,
    ) -> Result<(), ObservationError> {
        self.ms = open_addressed(path, rows, identity)?;
        Ok(())
    }
}

/// The MeasurementSet at `path`, refused when MAIN was replaced or no
/// longer has the `rows` the session's grids address.
fn open_addressed(
    path: &Path,
    rows: usize,
    identity: DirIdentity,
) -> Result<MeasurementSet, ObservationError> {
    verify_dir_identity(path, identity)?;
    let ms = MeasurementSet::open(path).map_err(storage)?;
    verify_dir_identity(path, identity)?;
    if ms.main_table().row_count() != rows {
        return Err(request_error(format!(
            "MAIN has {} rows and had {rows} when the session opened: another process \
             changed it, so the session's grids no longer address its rows",
            ms.main_table().row_count()
        )));
    }
    Ok(ms)
}

/// A live updater's share of the session's lock on MAIN: the last to go
/// releases it, publishing what the session wrote.
struct Lease<'s> {
    update: &'s Msv2Update,
    ended: bool,
}

impl Lease<'_> {
    /// Leave, releasing the lock if this was the last live updater.
    fn end(mut self) -> Result<(), ObservationError> {
        self.ended = true;
        self.update.leave()
    }
}

impl Drop for Lease<'_> {
    fn drop(&mut self) {
        if !self.ended {
            let _ = self.update.leave();
        }
    }
}

/// Writes one traversal through production's selected-row mutation, a
/// mutation session per batch under the update session's lock on MAIN.
struct Msv2Updater<'s> {
    update: &'s Msv2Update,
    // Drop `lease` before `_claim` so MAIN's lock release completes before
    // the updater's time-range claims become available to concurrent updaters.
    lease: Lease<'s>,
    _claim: Claim<'s>,
    columns: Vec<Column>,
    /// The bound targets, which plan each batch's columns.
    targets: Vec<ResolvedTarget>,
    request: AccessRequest,
    /// Each requested partition's selected grid times.
    selections: Vec<TimeRuns>,
    report: UpdateReport,
}

impl Msv2Update {
    #[cfg(unix)]
    pub(in crate::observation_io) fn open(
        path: &std::path::Path,
        options: &OpenOptions,
    ) -> Result<Self, ObservationError> {
        Self::over(Msv2Observation::open_with(path, options)?)
    }

    /// The update of `observation`, opened already: a second handle to its
    /// MeasurementSet for the updaters to write through, refused when MAIN
    /// no longer has the rows its grids address.
    pub(in crate::observation_io) fn over(
        observation: Msv2Observation,
    ) -> Result<Self, ObservationError> {
        let path = observation.path()?.canonicalize().map_err(storage)?;
        let identity = dir_identity(&path)?;
        let rows = observation.main_rows();
        let writer = Writer {
            ms: open_addressed(&path, rows, identity)?,
            lock: None,
            live: 0,
        };
        let standard_scratch_limits = STANDARD_SCRATCH_COLUMNS.map(|column| {
            standard_scratch_workspace(writer.ms.main_table(), column, 0)
                .ok()
                .flatten()
        });
        Ok(Self {
            observation,
            path,
            identity,
            rows,
            writer: Mutex::new(writer),
            standard_scratch_limits,
        })
    }

    pub(in crate::observation_io) fn observation(&self) -> &Msv2Observation {
        &self.observation
    }

    #[cfg(test)]
    pub(in crate::observation_io) fn clear_lock_for_test(&self) {
        if let Ok(mut writer) = self.writer() {
            drop(writer.lock.take());
        }
    }

    #[cfg(test)]
    pub(super) fn hold_and_poison_for_test(&self) {
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let mut guard = self.writer.lock().expect("lock before poison");
            guard
                .hold(&self.path, self.rows, self.identity)
                .expect("hold lock");
            guard.live = 1;
            panic!("intentional writer mutex poison for test");
        }));
    }

    #[cfg(test)]
    pub(super) fn leave_for_test(&self) -> Result<(), ObservationError> {
        self.leave()
    }

    /// Refuse, when the session opens and before anything is cleared or
    /// written, what its updaters could not carry out within their bound: a
    /// target whose column cannot be written in place in bounded memory
    /// ([`refuse_unbounded`]), or a `MODEL_DATA` to create whose rows the
    /// session's grids do not all place ([`require_placed`]).
    pub(in crate::observation_io) fn preflight(
        &self,
        targets: &[ResolvedTarget],
    ) -> Result<(), ObservationError> {
        let writer = self.writer()?;
        let main = writer.ms.main_table();
        refuse_unbounded(
            main,
            &self.observation,
            &self.standard_scratch_limits,
            targets,
        )?;
        if seeds_model(main, targets) {
            require_placed(&writer.ms, &self.observation)?;
        }
        Ok(())
    }

    fn writer(&self) -> Result<MutexGuard<'_, Writer>, ObservationError> {
        self.writer.lock().map_err(|_| {
            request_error("the MSv2 update writer state was poisoned by a prior panic")
        })
    }

    /// Hold MAIN's lock, clear what CASA clears before `targets` are
    /// written, and create and seed the columns the session creates;
    /// returns the cells seeded.
    fn prepare(
        &self,
        writer: &mut Writer,
        request: &AccessRequest,
        targets: &[ResolvedTarget],
    ) -> Result<usize, ObservationError> {
        let scratch_targets = targets
            .iter()
            .map(|target| scratch(&writer.ms, target).map(|column| column.is_some()))
            .collect::<Result<Vec<_>, _>>()?;
        if writer.lock.is_none() && scratch_targets.contains(&true) {
            // Cleared before MAIN's lock is taken, from a handle opened
            // now, so SOURCE's lock is waited for as casacore waits; under
            // the lock, below, there is then nothing left to clear. While
            // another updater is live the lock is held, and SOURCE's is
            // tried once, as while any holder of MAIN's lock clears.
            writer.reopen(&self.path, self.rows, self.identity)?;
            // A column another writer has made unbounded since the session
            // opened is refused before the clear, as under the lock below.
            refuse_unbounded(
                writer.ms.main_table(),
                &self.observation,
                &self.standard_scratch_limits,
                targets,
            )?;
            if seeds_model(writer.ms.main_table(), targets) {
                require_placed(&writer.ms, &self.observation)?;
            }
            // The independent corrected seed can reject a physical DATA row
            // that was outside the requested selection. Stage it under the
            // write lock before clearing metadata for any target.
            if self
                .independent_scratch(writer.ms.main_table(), targets, "CORRECTED_DATA")?
                .is_none()
            {
                for target in targets {
                    clear(&mut writer.ms, target, None)?;
                }
            }
        }
        writer.hold(&self.path, self.rows, self.identity)?;
        let Writer { ms, lock, .. } = writer;
        // Again under MAIN's lock: another writer may have changed columns
        // since the session opened.
        refuse_unbounded(
            ms.main_table(),
            &self.observation,
            &self.standard_scratch_limits,
            targets,
        )?;
        if seeds_model(ms.main_table(), targets) {
            require_placed(ms, &self.observation)?;
        }
        // Stage independent scratch columns before clearing metadata or
        // mutating MAIN's in-memory schema (CORRECTED_DATA first so its
        // working buffers drop before MODEL_DATA stages).
        let mut corrected = self
            .independent_scratch(ms.main_table(), targets, "CORRECTED_DATA")?
            .map(|scratch| scratch.stage(ms.main_table()))
            .transpose()?;
        let mut model = self
            .independent_scratch(ms.main_table(), targets, "MODEL_DATA")?
            .map(|scratch| scratch.stage(ms.main_table()))
            .transpose()?;
        let result = (|| -> Result<usize, ObservationError> {
            let mut seeded = 0usize;
            for target in targets {
                let independent = match target.variable.as_str() {
                    "CORRECTED_DATA" => corrected.take(),
                    "MODEL_DATA" => model.take(),
                    _ => None,
                };
                clear(ms, target, lock.as_mut())?;
                add_column(ms, target)?;
                if let Some(scratch) = independent {
                    let held = lock
                        .as_mut()
                        .ok_or_else(|| request_error("MAIN's write lock is not held"))?;
                    seeded = seeded.saturating_add(scratch.install(ms.main_table_mut(), held)?);
                } else if target.variable == "MODEL_DATA" && creates(ms.main_table(), target) {
                    let held = lock
                        .as_mut()
                        .ok_or_else(|| request_error("MAIN's write lock is not held"))?;
                    seeded = seeded.saturating_add(tiled_update::install_seeded_tiled_model(
                        ms.main_table_mut(),
                        held,
                        &self.observation,
                    )?);
                }
            }
            // Install any remaining created columns whose values start from DATA
            // (such as tiled CORRECTED_DATA) with a session of no rows.
            mutate(
                ms,
                lock,
                &self.observation,
                request,
                targets,
                &[],
                |_, _| Ok(()),
            )?;
            Ok(seeded)
        })();
        if result.is_err() {
            let _ = ms.main_table_mut().resync_or_discard();
        }
        result
    }

    fn independent_scratch(
        &self,
        main: &casa_tables::Table,
        targets: &[ResolvedTarget],
        variable: &str,
    ) -> Result<Option<StandardScratch<'_>>, ObservationError> {
        let Some(target) = targets.iter().find(|target| target.variable == variable) else {
            return Ok(None);
        };
        StandardScratch::for_target(main, &self.observation, target, creates(main, target))
    }

    /// The most bytes an updater of `targets` over `request` holds while it
    /// writes a batch, besides the values it is given: for each present row
    /// of the largest batch, its cell of each target as many as
    /// [`CELL_COPIES`] times over and the row lists of the batch and its
    /// mutation, and two of each column's tiles; or, when it creates and
    /// seeds `MODEL_DATA`, the staged tiles and any mixed-partition row map;
    /// whichever is more; and the staging every write holds
    /// ([`WRITE_STAGING_BYTES`]).
    pub(in crate::observation_io) fn write_bytes(
        &self,
        request: &AccessRequest,
        targets: &[&ResolvedTarget],
    ) -> Result<usize, ObservationError> {
        let rows = self
            .observation
            .estimate(request)?
            .partitions
            .iter()
            .map(casa_observation::PartitionEstimate::samples_per_batch)
            .max()
            .unwrap_or(0);
        let catalogue = self.observation.catalogue();
        let entries: Vec<&PartitionEntry> = request
            .partitions
            .iter()
            .map(|id| catalogue.partition(*id))
            .collect();
        let writer = self.writer()?;
        let main = writer.ms.main_table();
        let mut per_row = 6 * size_of::<usize>();
        let mut io_workspace = 0usize;
        let mut seeding = 0usize;
        let mut corrected_seeding = 0usize;
        let mut retained_corrected = 0usize;
        let mut model_seeding = 0usize;
        let mut headers = StandardScratch::stored_header_bytes(main, &self.observation)?;
        for target in targets {
            let cell = column_plan(target, &entries, main).bytes_per_row;
            per_row = per_row.saturating_add(
                CELL_COPIES.saturating_mul(cell.saturating_add(size_of::<ArrayValue>())),
            );
            if let Some(scratch) =
                StandardScratch::for_target(main, &self.observation, target, creates(main, target))?
            {
                io_workspace = io_workspace.saturating_add(scratch.tile_bytes().saturating_mul(2));
                headers = headers.saturating_add(scratch.installed_header_bytes());
                if target.variable == "CORRECTED_DATA" {
                    corrected_seeding = scratch.seeding_bytes();
                    retained_corrected = scratch.retained_output_bytes();
                } else {
                    model_seeding = scratch.seeding_bytes();
                }
                continue;
            }
            // A column the session creates is cloned from DATA's storage.
            let stored = if persisted(main, &target.variable) {
                target.variable.as_str()
            } else {
                "DATA"
            };
            if let Some(workspace) = bounded_standard_scratch_workspace(
                main,
                stored,
                &self.standard_scratch_limits,
                rows,
            )? {
                io_workspace = io_workspace.saturating_add(workspace);
                continue;
            }
            let staged = main
                .array_column_tile_bytes(stored)
                .map_err(|error| super::storage(crate::MsError::from(error)))?
                .unwrap_or(0)
                .saturating_mul(2);
            io_workspace = io_workspace.saturating_add(staged);
            if target.variable == "MODEL_DATA" && creates(main, target) {
                seeding = staged
                    .saturating_add(tiled_update::mixed_model_seed_map_bytes(&self.observation));
            }
        }
        // The corrected reader and scratch writer release their working
        // buffers before the model is seeded. The completed corrected
        // payload and any installed headers may remain live.
        let independent_seeding =
            corrected_seeding.max(model_seeding.saturating_add(retained_corrected));
        Ok(rows
            .saturating_mul(per_row)
            .saturating_add(io_workspace)
            .max(seeding.max(independent_seeding))
            .saturating_add(headers)
            .saturating_add(WRITE_STAGING_BYTES))
    }

    /// An updater has gone: the last releases MAIN's lock.
    fn leave(&self) -> Result<(), ObservationError> {
        let (mut writer, poisoned) = match self.writer.lock() {
            Ok(guard) => (guard, false),
            Err(poisoned) => (poisoned.into_inner(), true),
        };
        writer.live = writer.live.saturating_sub(1);
        let released = match writer.lock.take() {
            Some(lock) if writer.live == 0 => lock.release().map_err(storage),
            held => {
                writer.lock = held;
                Ok(())
            }
        };
        released?;
        if poisoned {
            return Err(request_error(
                "the MSv2 update writer state was poisoned by a prior panic",
            ));
        }
        Ok(())
    }

    /// Claim `request`'s times of `targets`' columns, hold MAIN's lock,
    /// create and seed the columns the session creates, and bind an updater
    /// that writes each batch through production's selected-row mutation.
    ///
    /// What CASA clears before the targets' columns are written is cleared
    /// first ([`clear`]), before any batch: a write then refused
    /// leaves it cleared with nothing written, as CASA's imager clears it
    /// when it selects the data. The destination rule ([`refuse_unbounded`])
    /// is applied again on the handle the clear opens and under the lock,
    /// so a column another writer has changed since the session opened is
    /// refused.
    pub(in crate::observation_io) fn updater<'s>(
        &'s self,
        request: &AccessRequest,
        targets: &[&ResolvedTarget],
        claim: impl FnOnce(Vec<Unit>) -> Result<Claim<'s>, ObservationError>,
    ) -> Result<Box<dyn Updater + 's>, ObservationError> {
        let estimate = self.observation.estimate(request)?;
        let selections: Vec<TimeRuns> = estimate
            .partitions
            .into_iter()
            .map(|partition| partition.time_runs)
            .collect();
        let claim = claim(
            request
                .partitions
                .iter()
                .zip(&selections)
                .flat_map(|(partition, runs)| {
                    runs.runs().iter().flat_map(|times| {
                        targets.iter().map(|target| Unit {
                            partition: *partition,
                            variable: target.variable.clone(),
                            times: times.clone(),
                        })
                    })
                })
                .collect(),
        )?;
        let targets: Vec<ResolvedTarget> = targets.iter().map(|target| (*target).clone()).collect();
        let mut writer = self.writer()?;
        let next_live = writer
            .live
            .checked_add(1)
            .ok_or_else(|| request_error("too many live updaters"))?;
        let seeded = match self.prepare(&mut writer, request, &targets) {
            Ok(seeded) => seeded,
            Err(error) => {
                if writer.live == 0 {
                    // Released, publishing what reached MAIN.
                    drop(writer.lock.take());
                }
                return Err(error);
            }
        };
        writer.live = next_live;
        drop(writer);
        Ok(Box::new(Msv2Updater {
            update: self,
            lease: Lease {
                update: self,
                ended: false,
            },
            _claim: claim,
            columns: targets
                .iter()
                .map(|target| Column {
                    role: target.target.role,
                    name: target.variable.clone(),
                })
                .collect(),
            targets,
            request: request.clone(),
            selections,
            report: UpdateReport {
                units_written: seeded,
                ..UpdateReport::default()
            },
        }))
    }
}

/// One session of production's selected-row mutation of `targets`' columns
/// over MAIN rows `rows`, which `write` writes in the session's batches
/// ([`MeasurementSetWriteSession::next_mutation_rows`]), under `lock`,
/// casacore's write lock on MAIN, held: it is handed back once every row
/// is written, and released, publishing what was written, if the session
/// fails. Columns the session creates and MAIN lacks are installed as it
/// starts, so a session of no rows only installs them.
fn mutate(
    writer: &mut MeasurementSet,
    lock: &mut Option<TableWriteLock>,
    observation: &Msv2Observation,
    request: &AccessRequest,
    targets: &[ResolvedTarget],
    rows: &[usize],
    write: impl FnOnce(
        &mut MeasurementSetWriteSession,
        &mut MeasurementSet,
    ) -> Result<(), ObservationError>,
) -> Result<(), ObservationError> {
    let catalogue = observation.catalogue();
    let entries: Vec<&PartitionEntry> = request
        .partitions
        .iter()
        .map(|id| catalogue.partition(*id))
        .collect();
    let plans: Vec<MeasurementSetWriteColumnPlan> = targets
        .iter()
        .map(|target| column_plan(target, &entries, writer.main_table()))
        .collect();
    if rows.is_empty()
        && !plans
            .iter()
            .any(|plan| plan.mode == MeasurementSetColumnWriteMode::Create)
    {
        return Ok(());
    }
    let bytes_per_row: usize = plans
        .iter()
        .map(|plan| plan.bytes_per_row)
        .fold(0usize, usize::saturating_add);
    let plan = MeasurementSetWritePlan::selected_row_mutation(
        rows.to_vec(),
        plans,
        MeasurementSetWriteResources {
            available_bytes: rows.len().max(1).saturating_mul(bytes_per_row.max(1)),
            maximum_live_batches: 1,
            // `mutate()` sizes `available_bytes` strictly for one batch of rows
            // and accounts for write staging separately in `UpdateEstimate`.
            tiled_column_buffer_bytes: 0,
        },
    )
    .map_err(storage)?;
    let held = lock
        .take()
        .ok_or_else(|| request_error("MAIN's write lock is not held"))?;
    let mut session =
        match MeasurementSetWriteSession::start_selected_row_mutation_holding(writer, plan, held) {
            Ok(session) => session,
            Err(error) => {
                let _ = writer.main_table_mut().resync_or_discard();
                return Err(storage(error));
            }
        };
    if let Err(error) = write(&mut session, writer) {
        drop(session);
        let _ = writer.main_table_mut().resync_or_discard();
        return Err(error);
    }
    let (_, held) = match session.finish_mutation_holding() {
        Ok(done) => done,
        Err(error) => {
            let _ = writer.main_table_mut().resync_or_discard();
            return Err(storage(error));
        }
    };
    *lock = Some(held);
    Ok(())
}

/// Whether the session creates `target`'s column: one it resolved as
/// created that no data manager stores yet.
fn creates(main: &casa_tables::Table, target: &ResolvedTarget) -> bool {
    target.created && !persisted(main, &target.variable)
}

/// Whether the session creates, and so seeds, `MODEL_DATA`.
fn seeds_model(main: &casa_tables::Table, targets: &[ResolvedTarget]) -> bool {
    targets
        .iter()
        .any(|target| target.variable == "MODEL_DATA" && creates(main, target))
}

/// Refuse a target whose column cannot be written in place in bounded
/// memory. Untiled DATA can seed an independent tiled model. Seeding
/// corrected data requires a bounded reader. Existing StandardStMan scratch
/// columns can use the selected-row writer.
fn refuse_unbounded(
    main: &casa_tables::Table,
    observation: &Msv2Observation,
    standard_scratch_limits: &[Option<usize>; STANDARD_SCRATCH_COLUMNS.len()],
    targets: &[ResolvedTarget],
) -> Result<(), ObservationError> {
    for target in targets {
        let created = creates(main, target);
        if StandardScratch::for_target(main, observation, target, created)?.is_some()
            || (!created
                && bounded_standard_scratch_workspace(
                    main,
                    &target.variable,
                    standard_scratch_limits,
                    0,
                )?
                .is_some())
        {
            continue;
        }
        if let Some(reason) =
            crate::scratch_columns::unbounded_destination(main, &target.variable, created)
        {
            return Err(request_error(format!(
                "{} cannot be written in place: {reason}",
                target.variable
            )));
        }
    }
    Ok(())
}

/// Whether a data manager stores MAIN's `column`.
fn persisted(main: &casa_tables::Table, column: &str) -> bool {
    main.data_manager_info()
        .iter()
        .any(|manager| manager.columns.iter().any(|name| name == column))
}

/// Copies of a written cell, with its entry, a batch's write may hold at
/// once: the updater's (built, or read and merged), moved into the table's
/// row, and what reading a cell to merge decodes beside it.
/// `msv2_update_memory` measures about 2.2 for cells written whole and 2.9
/// for cells merged; the bound keeps a copy's headroom over that.
const CELL_COPIES: usize = 4;

/// Bytes every write holds whatever its batch: the write handle reopened
/// under MAIN's lock and the table descriptions a mutation session reads.
const WRITE_STAGING_BYTES: usize = 1 << 20;

/// Refuse a MAIN whose rows the session's grids do not all place: a
/// `MODEL_DATA` the session creates is seeded in every row its grids place,
/// and a row outside them would keep the `DATA` it was cloned from.
fn require_placed(
    ms: &MeasurementSet,
    observation: &Msv2Observation,
) -> Result<(), ObservationError> {
    let placed: usize = observation
        .partitions
        .iter()
        .map(|partition| {
            partition
                .grid
                .cells
                .iter()
                .filter(|row| **row != NO_ROW)
                .count()
        })
        .fold(0usize, usize::saturating_add);
    let main_rows = ms.main_table().row_count();
    if placed != main_rows {
        return Err(request_error(format!(
            "MAIN has {main_rows} rows and the session's grids place {placed}, so MODEL_DATA \
             cannot be seeded in every row"
        )));
    }
    Ok(())
}

/// The scratch column `target` writes, if any, and whether the session
/// adds it to MAIN's schema.
fn scratch(
    ms: &MeasurementSet,
    target: &ResolvedTarget,
) -> Result<Option<(VisibilityDataColumn, bool)>, ObservationError> {
    let name = target.variable.as_str();
    let column = match name {
        "MODEL_DATA" => VisibilityDataColumn::ModelData,
        "CORRECTED_DATA" => VisibilityDataColumn::CorrectedData,
        _ if target.created => {
            return Err(request_error(format!(
                "{name} is not a column the session creates"
            )));
        }
        _ => return Ok(None),
    };
    let adds = target.created
        && !ms
            .main_table()
            .schema()
            .is_some_and(|schema| schema.contains_column(name));
    Ok(Some((column, adds)))
}

/// Clear what CASA clears before `target`'s column is written
/// ([`crate::scratch_columns`]): every field's virtual model before a
/// `MODEL_DATA` write, created or not, and the cached sort keywords before
/// a column is added; under `lock`, MAIN's write lock held, when given.
fn clear(
    ms: &mut MeasurementSet,
    target: &ResolvedTarget,
    lock: Option<&mut TableWriteLock>,
) -> Result<(), ObservationError> {
    let Some((column, adds)) = scratch(ms, target)? else {
        return Ok(());
    };
    if adds || column == VisibilityDataColumn::ModelData {
        match lock {
            Some(lock) => crate::scratch_columns::prepare_write_holding(ms, column, adds, lock),
            None => crate::scratch_columns::prepare_write(ms, column, adds),
        }
        .map_err(storage)?;
    }
    Ok(())
}

/// Add a created column MAIN's schema lacks, with `DATA`'s keywords, as
/// applycal adds `CORRECTED_DATA`. `CORRECTED_DATA`'s storage is installed
/// by the updater's mutation, cloned from `DATA` values included, as CASA
/// seeds it, so rows a pass skips read as uncorrected; `MODEL_DATA` is
/// installed and seeded directly with CASA's initial model by
/// [`tiled_update::install_seeded_tiled_model`] (or [`StandardScratch`] when
/// `DATA` uses a supported untiled manager).
fn add_column(ms: &mut MeasurementSet, target: &ResolvedTarget) -> Result<(), ObservationError> {
    let Some((column, true)) = scratch(ms, target)? else {
        return Ok(());
    };
    let name = target.variable.as_str();
    let schema = build_table_schema(&[*column.optional_column().column_def()]).map_err(storage)?;
    let definition = schema
        .column(name)
        .ok_or_else(|| request_error(format!("no schema for {name}")))?
        .clone();
    ms.main_table_mut()
        .add_column(definition, None)
        .map_err(storage)?;
    if let Some(keywords) = ms.main_table().column_keywords("DATA").cloned() {
        ms.main_table_mut().set_column_keywords(name, keywords);
    }
    Ok(())
}

/// Production's plan for `target`'s column: replace an existing one, or
/// create `CORRECTED_DATA` seeded from `DATA`, as applycal does.
fn column_plan(
    target: &ResolvedTarget,
    entries: &[&PartitionEntry],
    main: &casa_tables::Table,
) -> MeasurementSetWriteColumnPlan {
    let cell = entries
        .iter()
        .map(|entry| {
            entry
                .correlations
                .len()
                .saturating_mul(entry.frequencies_hz.len())
        })
        .max()
        .unwrap_or(0);
    let correlations = entries
        .iter()
        .map(|entry| entry.correlations.len())
        .max()
        .unwrap_or(0);
    let bytes_per_row = match (target.target.role, target.variable.as_str()) {
        (WritableRole::Visibilities, _) => cell.saturating_mul(8),
        (WritableRole::Flags, _) => cell,
        (WritableRole::Weights, "WEIGHT") => correlations.saturating_mul(4),
        (WritableRole::Weights, _) => cell.saturating_mul(4),
    };
    let create = creates(main, target);
    MeasurementSetWriteColumnPlan {
        name: target.variable.clone(),
        bytes_per_row,
        mode: if create {
            MeasurementSetColumnWriteMode::Create
        } else {
            MeasurementSetColumnWriteMode::Replace
        },
        storage_manager: if create {
            MeasurementSetColumnStorage::TiledShape
        } else {
            MeasurementSetColumnStorage::Persisted
        },
        tile_shape: None,
        create_source_column: create.then(|| "DATA".to_string()),
    }
}

impl Updater for Msv2Updater<'_> {
    fn write(
        &mut self,
        batch: &VisibilityBatch<'_>,
        values: &[PatchValues<'_>],
    ) -> Result<(), ObservationError> {
        // The grid knows the padding, so no check reads the payload.
        self.write_address(&batch.address(), values)
    }

    fn write_at(
        &mut self,
        address: &BatchAddress,
        values: &[PatchValues<'_>],
    ) -> Result<(), ObservationError> {
        refuse_payload_checks(values)?;
        self.write_address(address, values)
    }

    fn finish(self: Box<Self>) -> Result<UpdateReport, ObservationError> {
        let report = self.report;
        self.lease.end()?;
        Ok(report)
    }
}

impl Msv2Updater<'_> {
    /// Write `values` for the samples of the batch at `address`: each row
    /// a patch writes, through one mutation session under MAIN's lock.
    fn write_address(
        &mut self,
        address: &BatchAddress,
        values: &[PatchValues<'_>],
    ) -> Result<(), ObservationError> {
        let roles: Vec<WritableRole> = self.columns.iter().map(|column| column.role).collect();
        check_values(address, &roles, values)?;
        let observation = &self.update.observation;
        if !Arc::ptr_eq(address.catalogue(), observation.catalogue()) {
            return Err(request_error(
                "the batch was not delivered by this session's observation",
            ));
        }
        let first = self.place(address)?;
        let end_time = first
            .checked_add(address.times())
            .ok_or_else(|| request_error("the batch's time span overflows usize"))?;
        let grid = &observation.partitions[address.partition().0 as usize].grid;
        let cells = grid.cells(first..end_time);
        let entry = address.catalogue().partition(address.partition());
        let products = product_indices(address.correlations(), entry)?;
        let window = Window {
            first_channel: address.channels().start,
            channels: entry.frequencies_hz.len(),
            products: &products,
            correlations: entry.correlations.len(),
            whole: address.channels() == (0..entry.frequencies_hz.len())
                && products.len() == entry.correlations.len(),
        };
        for (column, value) in self.columns.iter().zip(values) {
            refuse_unaddressable(column, value, cells, &window)?;
        }
        // A row no patch writes (a sample a visibility mask leaves) is
        // neither read nor written.
        let present: Vec<(usize, usize)> = cells
            .iter()
            .enumerate()
            .filter(|(sample, row)| {
                **row != NO_ROW && values.iter().any(|value| value.writes_sample(*sample))
            })
            .map(|(sample, row)| (sample, *row as usize))
            .collect();
        let unaddressed = cells.iter().filter(|row| **row == NO_ROW).count();
        let mut writer = self.update.writer()?;
        let reacquired = writer.lock.is_none();
        writer.hold(&self.update.path, self.update.rows, self.update.identity)?;
        if reacquired {
            let main = writer.ms.main_table();
            let missing = self
                .targets
                .iter()
                .find(|target| !persisted(main, &target.variable));
            if let Some(target) = missing {
                drop(writer.lock.take());
                return Err(request_error(format!(
                    "{} was removed from MAIN while the write lock was released",
                    target.variable
                )));
            }
            if let Err(error) = refuse_unbounded(
                main,
                &self.update.observation,
                &self.update.standard_scratch_limits,
                &self.targets,
            ) {
                drop(writer.lock.take());
                return Err(error);
            }
        }
        let Writer { ms, lock, .. } = &mut *writer;
        let mut batch_units_read = 0usize;
        if !present.is_empty() {
            let mut fallbacks: Vec<(&Column, &PatchValues<'_>)> = Vec::new();
            let mut fallback_targets: Vec<ResolvedTarget> = Vec::new();
            for ((column, target), value) in self.columns.iter().zip(&self.targets).zip(values) {
                if matches!(value, PatchValues::Visibilities { .. }) {
                    let held = lock
                        .as_mut()
                        .ok_or_else(|| request_error("MAIN's write lock is not held"))?;
                    let applied = match tiled_update::try_patch_tiled_visibilities(
                        ms.main_table_mut(),
                        held,
                        &column.name,
                        value,
                        &present,
                        &window,
                    ) {
                        Ok(applied) => applied,
                        Err(error) => {
                            drop(lock.take());
                            return Err(error);
                        }
                    };
                    if applied {
                        let read = present
                            .iter()
                            .filter(|(sample, _)| !covers_whole(column, value, *sample, &window))
                            .count();
                        batch_units_read = batch_units_read.saturating_add(read);
                        continue;
                    }
                }
                fallbacks.push((column, value));
                fallback_targets.push(target.clone());
            }
            if !fallbacks.is_empty() {
                let mut columns = Vec::with_capacity(fallbacks.len());
                for &(column, value) in &fallbacks {
                    let (cells, read) = column_cells(ms, column, value, &present, &window)?;
                    batch_units_read = batch_units_read.saturating_add(read);
                    columns.push(cells);
                }
                let rows: Vec<usize> = present.iter().map(|(_, row)| *row).collect();
                let standard_scratch = fallbacks
                    .iter()
                    .any(|(column, _)| is_standard_scratch(ms.main_table(), &column.name));
                mutate(
                    ms,
                    lock,
                    observation,
                    &self.request,
                    &fallback_targets,
                    &rows,
                    |session, writer| {
                        let mut written = 0;
                        while written < rows.len() {
                            let count = session.next_mutation_rows().map_err(storage)?.len();
                            if count == 0 {
                                return Err(request_error(
                                    "selected-row mutation returned an empty row batch",
                                ));
                            }
                            let end = written
                                .checked_add(count)
                                .filter(|&end| end <= rows.len())
                                .ok_or_else(|| {
                                    request_error("selected-row mutation batch exceeds row count")
                                })?;
                            let batch_columns = fallbacks
                                .iter()
                                .zip(&mut columns)
                                .map(|((column, _), cells)| MeasurementSetMutationColumnBatch {
                                    name: column.name.clone(),
                                    values: MeasurementSetMutationColumnValues::Arrays(
                                        cells.drain(..count).collect(),
                                    ),
                                })
                                .collect();
                            let batch = MeasurementSetMutationBatch {
                                row_indices: rows[written..end].to_vec(),
                                columns: batch_columns,
                            };
                            if standard_scratch {
                                session.write_bounded_mutation_batch(writer, batch)
                            } else {
                                session.write_mutation_batch(writer, batch)
                            }
                            .map_err(storage)?;
                            written = end;
                        }
                        Ok(())
                    },
                )?;
            }
        }
        self.report.batches = self.report.batches.saturating_add(1);
        self.report.samples = self.report.samples.saturating_add(present.len());
        self.report.unaddressed = self.report.unaddressed.saturating_add(unaddressed);
        self.report.units_read = self.report.units_read.saturating_add(batch_units_read);
        self.report.units_written = self
            .report
            .units_written
            .saturating_add(present.len().saturating_mul(self.columns.len()));
        Ok(())
    }

    /// The first grid time of the batch at `address`, after checking it is
    /// of the traversal: a requested partition, the traversal's channels,
    /// and times its selection holds. Batches come in any order.
    fn place(&self, address: &BatchAddress) -> Result<usize, ObservationError> {
        let index = self
            .request
            .partitions
            .iter()
            .position(|partition| *partition == address.partition())
            .ok_or_else(|| request_error("the batch's partition is not the traversal's"))?;
        if address.channels() != self.request.channels {
            return Err(request_error(
                "the batch's channels are not the traversal's the updater was bound to",
            ));
        }
        if address.times() == 0 {
            return Err(request_error("the batch has no times"));
        }
        let grid = &self.update.observation.partitions[address.partition().0 as usize].grid;
        let epoch_origin = MjdHighPrec::new(0.0, 0.0);
        let time = address.time().seconds_since(0, epoch_origin);
        let first = grid
            .times_s
            .binary_search_by(|known| known.total_cmp(&time))
            .map_err(|_| request_error("the batch's first time is not on the partition's grid"))?;
        let end = first
            .checked_add(address.times())
            .filter(|&end| end <= grid.times_s.len())
            .ok_or_else(|| request_error("the batch's times extend beyond the partition's grid"))?;
        let batch_times = address.time();
        for (offset, expected) in grid.times_s[first..end].iter().enumerate().skip(1) {
            let actual = batch_times.seconds_since(offset, epoch_origin);
            if actual.total_cmp(expected).is_ne() {
                return Err(request_error(
                    "the batch's times do not match contiguous rows on the partition's grid",
                ));
            }
        }
        if !self.selections[index].holds(first..end) {
            return Err(request_error(
                "the batch's times are outside the traversal's time and field selection",
            ));
        }
        Ok(first)
    }
}
