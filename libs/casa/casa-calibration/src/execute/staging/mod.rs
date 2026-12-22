// SPDX-License-Identifier: LGPL-3.0-or-later
//! Stage calculated applycal rows before any MAIN or flag-version changes.

use casa_ms::MeasurementSetWriteError;

use super::*;

mod spool;
use spool::ReplayRows;
#[cfg(test)]
pub(super) use spool::StagedRows;
#[cfg(not(test))]
use spool::StagedRows;
mod partition;
mod plan_memory;
pub use partition::{ApplyPartitionScratch, PreparedApplyPartition, prepare_apply_partition};

/// A native task checks this before each batch. Keep the existing write
/// session's memory bound as well; either bound may require fewer rows.
pub(super) const CANCELLABLE_BATCH_ROWS: usize = 256;
pub(super) const APPLY_STREAM_BATCH_ROWS: usize = 4_096;

pub(super) fn check(cancellation: Option<&Cancellation>) -> Result<(), ApplyExecutionError> {
    if cancellation.is_some_and(Cancellation::is_cancelled) {
        return Err(ApplyExecutionError::Interrupted);
    }
    Ok(())
}

/// The identity and generation of a MAIN read during preparation.
pub struct MainSnapshot {
    #[cfg(unix)]
    directory: File,
    generation: Option<u32>,
}

impl MainSnapshot {
    /// Capture the identity that a writer must validate before publication.
    pub fn capture(path: &Path) -> Result<Self, ApplyExecutionError> {
        Ok(Self {
            #[cfg(unix)]
            directory: File::open(path).map_err(|source| mutation_error(path, source))?,
            generation: TableWriteLock::read_modify_counter(path)
                .map_err(|source| mutation_error(path, source))?,
        })
    }

    pub(super) fn accept(
        &self,
        path: &Path,
        cancellation: &Cancellation,
    ) -> Result<TableWriteLock, ApplyExecutionError> {
        #[cfg(feature = "solve-test-hooks")]
        crate::solve_test_hooks::observe(crate::solve_test_hooks::Checkpoint::ApplyBeforeCommit);

        self.lock(path, cancellation)
    }

    /// Acquire MAIN interruptibly and refuse a replaced or changed table.
    /// This permits callers to acquire several locks before accepting a commit.
    pub fn lock(
        &self,
        path: &Path,
        cancellation: &Cancellation,
    ) -> Result<TableWriteLock, ApplyExecutionError> {
        check(Some(cancellation))?;
        #[cfg(unix)]
        let lock = TableWriteLock::acquire_interruptibly(path, &|| cancellation.is_cancelled());
        #[cfg(not(unix))]
        let lock = TableWriteLock::acquire(path, 0);
        let lock = lock.map_err(|source| {
            if cancellation.is_cancelled() {
                ApplyExecutionError::Interrupted
            } else {
                mutation_error(path, source)
            }
        })?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            let current = std::fs::metadata(path).map_err(|source| mutation_error(path, source))?;
            let initial = self
                .directory
                .metadata()
                .map_err(|source| mutation_error(path, source))?;
            if (current.dev(), current.ino()) != (initial.dev(), initial.ino()) {
                return Err(mutation_error(
                    path,
                    "MAIN was replaced during applycal calculation",
                ));
            }
        }
        if lock
            .modify_counter()
            .map_err(|source| mutation_error(path, source))?
            != self.generation
        {
            return Err(mutation_error(
                path,
                "MAIN changed during applycal calculation",
            ));
        }
        check(Some(cancellation))?;
        Ok(lock)
    }
}

fn mutation_error(path: &Path, source: impl std::fmt::Display) -> ApplyExecutionError {
    ApplyExecutionError::MutateMeasurementSet {
        path: path.display().to_string(),
        source: MsError::InvalidInput(source.to_string()),
    }
}

pub(super) struct ApplyStaging<'a> {
    cancellation: &'a Cancellation,
    mutations: Vec<StagedMutation>,
    initialize_corrected_data_on_error: bool,
}

struct StagedMutation {
    plan: MeasurementSetWritePlan,
    batch_rows: usize,
    rows: ReplayRows,
}

pub(super) enum ApplyMutation<'a, 'c> {
    Direct(Option<&'a mut TableWriteLock>),
    Staged(
        &'a mut ApplyStaging<'c>,
        Option<&'a mut ApplyPartitionScratch>,
    ),
}

impl ApplyMutation<'_, '_> {
    pub(super) fn tool_holds_lock(&self) -> bool {
        matches!(self, Self::Direct(Some(_)))
    }

    pub(super) fn is_staged(&self) -> bool {
        matches!(self, Self::Staged(..))
    }

    pub(super) fn cancellation(&self) -> Option<&Cancellation> {
        match self {
            Self::Direct(_) => None,
            Self::Staged(stage, _) => Some(stage.cancellation),
        }
    }

    pub(super) fn write<T>(
        &mut self,
        ms: &mut MeasurementSet,
        plan: MeasurementSetWritePlan,
        write_error: impl Fn(MeasurementSetWriteError) -> ApplyExecutionError,
        calculate: impl FnOnce(
            &mut BatchOutput<'_, '_>,
            &mut MeasurementSet,
        ) -> Result<T, ApplyExecutionError>,
    ) -> Result<T, ApplyExecutionError> {
        let batch_rows = plan.batch_rows().max(1);
        match self {
            Self::Direct(lock) => {
                if let Some(lock) = lock.as_deref_mut() {
                    return MeasurementSetWriteSession::mutate_selected_rows(
                        ms,
                        plan,
                        Some(lock),
                        &write_error,
                        |writer, ms| {
                            calculate(
                                &mut BatchOutput::Direct {
                                    writer,
                                    read_table: None,
                                    batch_rows,
                                    write_error: &write_error,
                                },
                                ms,
                            )
                        },
                    )
                    .map(|(output, _)| output);
                }
                let default_locking = ms
                    .main_table()
                    .lock_options()
                    .is_none_or(|opts| opts.mode == casa_tables::LockMode::DefaultLocking);
                let direct_path = default_locking
                    .then(|| ms.path().map(Path::to_path_buf))
                    .flatten();
                let mut owned_lock = if let Some(path) = direct_path.as_deref() {
                    TableWriteLock::acquire(path, 0).ok()
                } else {
                    None
                };
                let read_table = owned_lock
                    .as_ref()
                    .zip(direct_path.as_deref())
                    .and_then(|(guard, path)| guard.open_table(TableOptions::new(path)).ok());
                let result = MeasurementSetWriteSession::mutate_selected_rows(
                    ms,
                    plan,
                    owned_lock.as_mut(),
                    &write_error,
                    |writer, ms| {
                        calculate(
                            &mut BatchOutput::Direct {
                                writer,
                                read_table: read_table.as_ref(),
                                batch_rows,
                                write_error: &write_error,
                            },
                            ms,
                        )
                    },
                )
                .map(|(output, _)| output);
                drop(read_table);
                if let Some(guard) = owned_lock {
                    let path = guard.path().to_path_buf();
                    let release_res = guard.release();
                    if result.is_ok() {
                        release_res.map_err(|source| mutation_error(&path, source))?;
                    }
                }
                result
            }
            Self::Staged(stage, scratch) => {
                stage.initialize_corrected_data_on_error |= plan.columns().iter().any(|column| {
                    column.name == VisibilityDataColumn::CorrectedData.name()
                        && column.mode == MeasurementSetColumnWriteMode::Create
                });
                let cap = if scratch.is_some() {
                    CANCELLABLE_BATCH_ROWS
                } else {
                    #[cfg(feature = "solve-test-hooks")]
                    let observing = crate::solve_test_hooks::is_observing()
                        || crate::solve_test_hooks::small_batches();
                    #[cfg(not(feature = "solve-test-hooks"))]
                    let observing = false;
                    if observing {
                        CANCELLABLE_BATCH_ROWS
                    } else {
                        APPLY_STREAM_BATCH_ROWS
                    }
                };
                let batch_rows = batch_rows.min(cap);
                if let Some(scratch) = scratch {
                    scratch.reserve(&plan, batch_rows)?;
                }
                let mut rows =
                    StagedRows::new(scratch.as_deref().map(|s| s.spill_dir().to_path_buf()));
                let output = calculate(
                    &mut BatchOutput::Staged {
                        rows: &mut rows,
                        batch_rows,
                        cancellation: stage.cancellation,
                        _mutation: stage.mutations.len(),
                        admitted: scratch.is_some().then_some(&plan),
                    },
                    ms,
                )?;
                let rows = rows
                    .finish()
                    .map_err(ApplyExecutionError::StageSelectedRows)?;
                stage.mutations.push(StagedMutation {
                    plan,
                    batch_rows,
                    rows,
                });
                Ok(output)
            }
        }
    }
}

pub(super) enum BatchOutput<'a, 'lock> {
    Direct {
        writer: &'a mut MeasurementSetWriteSession<'lock>,
        read_table: Option<&'a Table>,
        batch_rows: usize,
        write_error: &'a dyn Fn(MeasurementSetWriteError) -> ApplyExecutionError,
    },
    Staged {
        rows: &'a mut StagedRows,
        batch_rows: usize,
        cancellation: &'a Cancellation,
        _mutation: usize,
        admitted: Option<&'a MeasurementSetWritePlan>,
    },
}

pub(super) struct DirectSplit<'a, 'lock> {
    pub(super) writer: &'a mut MeasurementSetWriteSession<'lock>,
    pub(super) read_table: Option<&'a Table>,
    pub(super) write_error: &'a dyn Fn(MeasurementSetWriteError) -> ApplyExecutionError,
}

impl<'lock> BatchOutput<'_, 'lock> {
    pub(super) fn is_direct(&self) -> bool {
        matches!(self, Self::Direct { .. })
    }

    pub(super) fn direct_read_table(&self) -> Option<&Table> {
        match self {
            Self::Direct { read_table, .. } => *read_table,
            Self::Staged { .. } => None,
        }
    }

    pub(super) fn split_direct(&mut self) -> Option<DirectSplit<'_, 'lock>> {
        match self {
            Self::Direct {
                writer,
                read_table,
                write_error,
                ..
            } => Some(DirectSplit {
                writer,
                read_table: *read_table,
                write_error: *write_error,
            }),
            Self::Staged { .. } => None,
        }
    }

    pub(super) fn observing_hooks(&self) -> bool {
        #[cfg(feature = "solve-test-hooks")]
        {
            crate::solve_test_hooks::is_observing()
        }
        #[cfg(not(feature = "solve-test-hooks"))]
        {
            false
        }
    }

    pub(super) fn batch_rows(&self) -> usize {
        match self {
            Self::Direct { batch_rows, .. } | Self::Staged { batch_rows, .. } => *batch_rows,
        }
    }

    pub(super) fn begin(&self, _batch_index: usize) -> Result<(), ApplyExecutionError> {
        if let Self::Staged {
            cancellation,
            _mutation,
            ..
        } = self
        {
            check(Some(cancellation))?;
            #[cfg(feature = "solve-test-hooks")]
            crate::solve_test_hooks::observe(
                crate::solve_test_hooks::Checkpoint::ApplyBatchStarted(*_mutation, _batch_index),
            );
        }
        Ok(())
    }

    pub(super) fn write(
        &mut self,
        ms: &mut MeasurementSet,
        batch: MeasurementSetMutationBatch,
        _batch_index: usize,
    ) -> Result<(), ApplyExecutionError> {
        match self {
            Self::Direct {
                writer,
                write_error,
                ..
            } => writer.write_mutation_batch(ms, batch).map_err(write_error),
            Self::Staged { .. } => self.write_staged(batch, _batch_index),
        }
    }

    pub(super) fn write_staged(
        &mut self,
        batch: MeasurementSetMutationBatch,
        _batch_index: usize,
    ) -> Result<(), ApplyExecutionError> {
        match self {
            Self::Staged {
                rows,
                _mutation,
                admitted,
                ..
            } => {
                if let Some(plan) = admitted {
                    partition::check_payload(plan, &batch)?;
                }
                rows.push(batch)
                    .map_err(ApplyExecutionError::StageSelectedRows)?;
                #[cfg(feature = "solve-test-hooks")]
                crate::solve_test_hooks::observe(
                    crate::solve_test_hooks::Checkpoint::ApplyBatchFinished(
                        *_mutation,
                        _batch_index,
                    ),
                );
                Ok(())
            }
            Self::Direct { .. } => unreachable!("write_staged called on direct output"),
        }
    }
}

/// Cap per-write replay batch size during publish so `TileRunWriter` still
/// coalesces full contiguous runs (8 MiB) without holding gigabytes in RAM.
const MAX_PUBLISH_BATCH_BYTES: usize = 128 * 1024 * 1024;

impl StagedMutation {
    fn publish(
        self,
        ms: &mut MeasurementSet,
        lock: &mut TableWriteLock,
    ) -> Result<(), ApplyExecutionError> {
        let Self {
            plan,
            batch_rows,
            mut rows,
        } = self;
        let bytes_per_row = plan
            .columns()
            .iter()
            .map(|c| c.bytes_per_row)
            .sum::<usize>()
            .max(1);
        let max_publish_rows = ((MAX_PUBLISH_BATCH_BYTES / 2) / bytes_per_row).max(batch_rows);
        let all_rows = plan.selected_rows().to_vec();
        let path = lock.path().to_path_buf();
        let write_error = |source| mutation_error(&path, source);
        MeasurementSetWriteSession::mutate_selected_rows(
            ms,
            plan,
            Some(lock),
            write_error,
            |writer, ms| {
                let mut offset = 0usize;
                let next_count = |start: usize| -> usize {
                    let remaining = all_rows.len().saturating_sub(start);
                    if remaining == 0 {
                        return 0;
                    }
                    let limit = remaining.min(max_publish_rows);
                    let complete_batches = limit / batch_rows;
                    if complete_batches == 0 {
                        limit
                    } else {
                        complete_batches * batch_rows
                    }
                };
                let first_count = next_count(offset);
                if first_count == 0 {
                    return Ok(());
                }
                let mut current = rows
                    .read(&all_rows[offset..offset + first_count], batch_rows)
                    .map_err(ApplyExecutionError::StageSelectedRows)?;
                offset += first_count;
                loop {
                    let next_len = next_count(offset);
                    if next_len == 0 {
                        return writer
                            .write_mutation_batch(ms, current)
                            .map_err(write_error);
                    }
                    let next_slice = &all_rows[offset..offset + next_len];
                    let (write_res, read_res) = std::thread::scope(|scope| {
                        let reader = scope.spawn(|| rows.read(next_slice, batch_rows));
                        let write_res = writer.write_mutation_batch(ms, current);
                        let read_res = reader.join().expect("publish reader thread panicked");
                        (write_res, read_res)
                    });
                    write_res.map_err(write_error)?;
                    current = read_res.map_err(ApplyExecutionError::StageSelectedRows)?;
                    offset += next_len;
                }
            },
        )
        .map(|((), _)| ())
    }
}

/// Stage both normal corrections and strict flags before the same boundary.
/// Once accepted, finish backup, new-column setup and all MAIN mutations.
pub(super) fn execute(
    ms: &mut MeasurementSet,
    plan: ApplyPlan,
    input: ApplyInput<'_>,
    tracer: &mut CalibrationPerfTracer,
    options: &ApplyExecutionOptions,
    (snapshot, cancellation): (MainSnapshot, &Cancellation),
) -> Result<(ApplyExecutionReport, ExecuteApplyPlanTraceSummary), ApplyExecutionError> {
    let path = ms
        .path()
        .expect("path apply uses a disk-backed MS")
        .to_path_buf();
    let mut stage = ApplyStaging {
        cancellation,
        mutations: Vec::new(),
        initialize_corrected_data_on_error: false,
    };
    let mode = plan.apply_mode;
    let result = execute_apply_plan(
        ms,
        plan,
        input,
        None,
        ApplyMutation::Staged(&mut stage, None),
        None,
    );
    let (mut report, mut trace) = match result {
        Ok(result) => result,
        Err(
            error @ (ApplyExecutionError::Interrupted | ApplyExecutionError::StageSelectedRows(_)),
        ) => return Err(error),
        Err(error) => {
            check(Some(cancellation))?;
            // CASA may already have backed up the flags and initialized the
            // new column before a calculation rejects the data. Keep those
            // setup effects, with no partially calculated rows.
            if stage.initialize_corrected_data_on_error
                || (options.flag_backup && mode.writes_flags())
            {
                let mut lock = snapshot.accept(&path, cancellation)?;
                save_apply_flag_backup(ms, mode, options, Some(&lock))?;
                if stage.initialize_corrected_data_on_error {
                    initialization::corrected_data(ms, input.observed_column, Some(&mut lock))?;
                }
            }
            return Err(error);
        }
    };
    let save_started_at = Instant::now();
    {
        let mut lock = snapshot.accept(&path, cancellation)?;
        report.flag_backup_version = save_apply_flag_backup(ms, mode, options, Some(&lock))?;
        publish_rows(
            ms,
            input.observed_column,
            &report,
            stage.mutations,
            &mut lock,
        )?;
        lock.release()
            .map_err(|source| mutation_error(&path, source))?;
    }
    let save_ns = save_started_at.elapsed().as_nanos() as u64;
    report.timings.save_ns += save_ns;
    trace.save_ns += save_ns;
    trace.execute_apply_plan_ns += save_ns;
    tracer.emit_apply_plan_summary(&display_ms_path(ms), &report.plan, trace);
    #[cfg(feature = "solve-test-hooks")]
    crate::solve_test_hooks::observe(crate::solve_test_hooks::Checkpoint::ApplyMainCommitted);
    Ok((report, trace))
}

fn publish_rows(
    ms: &mut MeasurementSet,
    observed_column: &str,
    report: &ApplyExecutionReport,
    mutations: Vec<StagedMutation>,
    lock: &mut TableWriteLock,
) -> Result<(), ApplyExecutionError> {
    if report.created_corrected_data_column {
        ensure_corrected_data_column_holding(ms, observed_column, Some(lock)).map_err(
            |source| ApplyExecutionError::CreateCorrectedData {
                path: display_ms_path(ms),
                source,
            },
        )?;
    }
    for mutation in mutations {
        mutation.publish(ms, lock)?;
    }
    Ok(())
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    fn write_main(path: &Path) {
        let schema = casa_tables::TableSchema::new(vec![ColumnSchema::scalar(
            "ID",
            casa_core::PrimitiveType::Int32,
        )])
        .unwrap();
        Table::with_schema(schema)
            .save(TableOptions::new(path))
            .unwrap();
    }

    #[test]
    fn staged_apply_refuses_a_generation_published_after_reading() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("MAIN");
        write_main(&path);
        let snapshot = MainSnapshot::capture(&path).unwrap();
        let mut writer = TableWriteLock::acquire(&path, 1).unwrap();
        writer.record_write();
        writer.release().unwrap();

        let Err(error) = snapshot.accept(&path, &Cancellation::new()) else {
            panic!("staged changes accepted against a different generation");
        };
        assert!(error.to_string().contains("MAIN changed during applycal"));
        MainSnapshot::capture(&path)
            .unwrap()
            .accept(&path, &Cancellation::new())
            .unwrap();
    }

    #[test]
    fn staged_apply_refuses_replacement_at_the_same_path() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("MAIN");
        write_main(&path);
        let snapshot = MainSnapshot::capture(&path).unwrap();
        std::fs::rename(&path, root.path().join("old")).unwrap();
        write_main(&path);
        let Err(error) = snapshot.accept(&path, &Cancellation::new()) else {
            panic!("staged changes accepted against a different table");
        };
        assert!(
            error
                .to_string()
                .contains("MAIN was replaced during applycal")
        );
    }
}
