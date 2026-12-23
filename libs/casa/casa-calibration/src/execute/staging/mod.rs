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
pub(super) use spool::pack_bool_grid_rows;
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
    plan: Option<MeasurementSetWritePlan>,
    rows: ReplayRows,
    staged_corrected: Option<casa_tables::StagedTiledComplex32Column>,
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
                let mut staged_corrected = if scratch.is_none()
                    && plan.skip_create_source_copy()
                    && plan.selected_rows().len() == ms.row_count()
                    && plan.columns().iter().any(|col| {
                        col.name == VisibilityDataColumn::CorrectedData.name()
                            && col.mode == MeasurementSetColumnWriteMode::Create
                            && col.create_source_column.as_deref()
                                == Some(VisibilityDataColumn::Data.name())
                    }) {
                    ms.main_table()
                        .prepare_staged_tiled_complex32_column(
                            VisibilityDataColumn::Data.name(),
                            VisibilityDataColumn::CorrectedData.name(),
                            "TiledCORRECTED_DATA",
                            plan.tiled_column_buffer_bytes(),
                        )
                        .map_err(|source| ApplyExecutionError::CreateCorrectedData {
                            path: display_ms_path(ms),
                            source,
                        })?
                } else {
                    None
                };
                let mut rows =
                    StagedRows::new(scratch.as_deref().map(|s| s.spill_dir().to_path_buf()));
                let output = calculate(
                    &mut BatchOutput::Staged {
                        rows: &mut rows,
                        staged_corrected: staged_corrected.as_mut(),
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
                let spool_plan = if staged_corrected.is_some() {
                    plan.without_column(VisibilityDataColumn::CorrectedData.name())
                } else {
                    Some(plan)
                };
                stage.mutations.push(StagedMutation {
                    plan: spool_plan,
                    rows,
                    staged_corrected,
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
        staged_corrected: Option<&'a mut casa_tables::StagedTiledComplex32Column>,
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

pub(super) struct StagedSplit<'a> {
    rows: &'a mut StagedRows,
    staged_corrected: Option<&'a mut casa_tables::StagedTiledComplex32Column>,
    _mutation: usize,
    admitted: Option<&'a MeasurementSetWritePlan>,
}

impl StagedSplit<'_> {
    pub(super) fn write_staged(
        &mut self,
        batch: MeasurementSetMutationBatch,
        batch_index: usize,
    ) -> Result<(), ApplyExecutionError> {
        write_staged_payload(
            self.rows,
            self.staged_corrected.as_deref_mut(),
            self.admitted,
            self._mutation,
            batch,
            batch_index,
        )
    }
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

    pub(super) fn split_staged(&mut self) -> Option<StagedSplit<'_>> {
        match self {
            Self::Staged {
                rows,
                staged_corrected,
                _mutation,
                admitted,
                ..
            } => Some(StagedSplit {
                rows,
                staged_corrected: staged_corrected.as_deref_mut(),
                _mutation: *_mutation,
                admitted: *admitted,
            }),
            Self::Direct { .. } => None,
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
        batch_index: usize,
    ) -> Result<(), ApplyExecutionError> {
        match self {
            Self::Staged {
                rows,
                staged_corrected,
                _mutation,
                admitted,
                ..
            } => write_staged_payload(
                rows,
                staged_corrected.as_deref_mut(),
                *admitted,
                *_mutation,
                batch,
                batch_index,
            ),
            Self::Direct { .. } => unreachable!("write_staged called on direct output"),
        }
    }
}

fn write_staged_payload(
    rows: &mut StagedRows,
    staged_corrected: Option<&mut casa_tables::StagedTiledComplex32Column>,
    admitted: Option<&MeasurementSetWritePlan>,
    _mutation: usize,
    mut batch: MeasurementSetMutationBatch,
    _batch_index: usize,
) -> Result<(), ApplyExecutionError> {
    if let Some(plan) = admitted {
        partition::check_payload(plan, &batch)?;
    }
    if let Some(staged) = staged_corrected {
        let corr_name = VisibilityDataColumn::CorrectedData.name();
        if let Some(pos) = batch.columns.iter().position(|col| col.name == corr_name) {
            let corr_col = batch.columns.remove(pos);
            write_staged_corrected_column(staged, &batch.row_indices, corr_col.values)?;
        }
    }
    if !batch.columns.is_empty() {
        rows.push(batch)
            .map_err(ApplyExecutionError::StageSelectedRows)?;
    }
    #[cfg(feature = "solve-test-hooks")]
    crate::solve_test_hooks::observe(crate::solve_test_hooks::Checkpoint::ApplyBatchFinished(
        _mutation,
        _batch_index,
    ));
    Ok(())
}

fn write_staged_corrected_column(
    staged: &mut casa_tables::StagedTiledComplex32Column,
    row_indices: &[usize],
    values: MeasurementSetMutationColumnValues,
) -> Result<(), ApplyExecutionError> {
    let stage_err =
        |msg: String| ApplyExecutionError::StageSelectedRows(std::io::Error::other(msg));
    let wrote = match values {
        MeasurementSetMutationColumnValues::Complex32Grid { cell_shape, values } => staged
            .write_rows(row_indices, cell_shape, &values)
            .map_err(|err| stage_err(err.to_string()))?,
        MeasurementSetMutationColumnValues::Complex32Constant {
            cell_shape,
            value,
            row_count,
        } => {
            if row_count != row_indices.len() {
                return Err(stage_err(
                    "staged CORRECTED_DATA constant row count mismatch".to_string(),
                ));
            }
            staged
                .write_constant(row_indices, cell_shape, value)
                .map_err(|err| stage_err(err.to_string()))?
        }
        MeasurementSetMutationColumnValues::Arrays(arrays) => {
            if arrays.len() != row_indices.len() {
                return Err(stage_err(
                    "staged CORRECTED_DATA array row count mismatch".to_string(),
                ));
            }
            let mut idx = 0usize;
            while idx < arrays.len() {
                let ArrayValue::Complex32(first) = &arrays[idx] else {
                    return Err(stage_err(
                        "staged CORRECTED_DATA requires Complex32".to_string(),
                    ));
                };
                let &[n_corr, n_chan] = first.shape() else {
                    return Err(stage_err(
                        "staged CORRECTED_DATA requires 2-D array cells".to_string(),
                    ));
                };
                let shape = [n_corr, n_chan];
                let start = idx;
                while idx < arrays.len() {
                    let ArrayValue::Complex32(cell) = &arrays[idx] else {
                        break;
                    };
                    if cell.shape() != shape {
                        break;
                    }
                    idx += 1;
                }
                let group_len = idx - start;
                let mut packed = Vec::with_capacity(group_len * n_corr * n_chan);
                for cell in &arrays[start..idx] {
                    let ArrayValue::Complex32(arr) = cell else {
                        unreachable!("validated Complex32 group");
                    };
                    if let Some(slice) = arr.as_slice_memory_order()
                        && fortran_2d_shape(arr) == Some(shape)
                    {
                        packed.extend_from_slice(slice);
                    } else {
                        let rev = arr.view().reversed_axes();
                        if let Some(slice) = rev.as_slice() {
                            packed.extend_from_slice(slice);
                        } else {
                            packed.extend(rev.iter().copied());
                        }
                    }
                }
                let ok = staged
                    .write_rows(&row_indices[start..idx], shape, &packed)
                    .map_err(|err| stage_err(err.to_string()))?;
                if !ok {
                    return Err(stage_err(
                        "staged CORRECTED_DATA row layout did not match DATA".to_string(),
                    ));
                }
            }
            true
        }
        _ => {
            return Err(stage_err(
                "unsupported payload variant for staged CORRECTED_DATA".to_string(),
            ));
        }
    };
    if !wrote {
        return Err(stage_err(
            "staged CORRECTED_DATA row layout did not match DATA".to_string(),
        ));
    }
    Ok(())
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
            mut rows,
            staged_corrected,
        } = self;
        if let Some(staged) = staged_corrected {
            ms.main_table_mut()
                .publish_staged_tiled_complex32_column(staged, Some(lock))
                .map_err(|source| ApplyExecutionError::CreateCorrectedData {
                    path: display_ms_path(ms),
                    source,
                })?;
        }
        let Some(plan) = plan else {
            return Ok(());
        };
        let needs_column_create = plan
            .columns()
            .iter()
            .any(|column| column.mode == MeasurementSetColumnWriteMode::Create);
        if !rows.has_any_changed_columns() && !needs_column_create {
            return Ok(());
        }
        let all_rows = plan.selected_rows().to_vec();
        let skip_unchanged = !needs_column_create;
        let plan = if skip_unchanged {
            let changed_rows = rows.changed_selected_rows(&all_rows);
            let Some(narrowed) = plan.with_selected_rows(changed_rows) else {
                return Ok(());
            };
            narrowed
        } else {
            plan
        };
        let bytes_per_row = plan
            .columns()
            .iter()
            .map(|c| c.bytes_per_row)
            .sum::<usize>()
            .max(1);
        let max_publish_rows = ((MAX_PUBLISH_BATCH_BYTES / 2) / bytes_per_row)
            .max(1)
            .min(plan.batch_rows().max(1));
        let path = lock.path().to_path_buf();
        let write_error = |source| mutation_error(&path, source);
        MeasurementSetWriteSession::mutate_selected_rows(
            ms,
            plan,
            Some(lock),
            write_error,
            |writer, ms| {
                let mut offset = 0usize;
                let Some(mut current) = rows
                    .next_coalesced_batch(&all_rows, &mut offset, max_publish_rows, skip_unchanged)
                    .map_err(ApplyExecutionError::StageSelectedRows)?
                else {
                    return Ok(());
                };
                loop {
                    let (write_res, read_res) = std::thread::scope(|scope| {
                        let reader = scope.spawn(|| {
                            rows.next_coalesced_batch(
                                &all_rows,
                                &mut offset,
                                max_publish_rows,
                                skip_unchanged,
                            )
                        });
                        let write_res = writer.write_mutation_batch(ms, current);
                        let read_res = reader.join().expect("publish reader thread panicked");
                        (write_res, read_res)
                    });
                    write_res.map_err(write_error)?;
                    match read_res.map_err(ApplyExecutionError::StageSelectedRows)? {
                        Some(next) => current = next,
                        None => return Ok(()),
                    }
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

    #[test]
    fn staged_tier2_corrected_data_commits_and_rolls_back_cleanly_on_cancel_and_snapshot_mismatch()
    {
        use casa_core::PrimitiveType;
        use casa_ms::schema::main_table::VisibilityDataColumn;
        use casa_tables::{ColumnBinding, DataManagerKind, TableSchema};

        let make_tiled_table = |path: &Path| {
            let schema = TableSchema::new(vec![ColumnSchema::array_variable(
                "DATA",
                PrimitiveType::Complex32,
                Some(2),
            )])
            .unwrap();
            let mut table = Table::with_schema(schema);
            for r in 0..4usize {
                let vals: Vec<Complex32> = (0..8)
                    .map(|k| Complex32::new((r * 10 + k) as f32, -(k as f32)))
                    .collect();
                let arr = ArrayD::from_shape_vec(IxDyn(&[2, 4]).f(), vals).unwrap();
                table
                    .add_row(casa_core::RecordValue::new(vec![
                        casa_core::RecordField::new(
                            "DATA",
                            Value::Array(ArrayValue::Complex32(arr)),
                        ),
                    ]))
                    .unwrap();
            }
            let bindings = HashMap::from([(
                "DATA".to_string(),
                ColumnBinding {
                    data_manager: DataManagerKind::TiledShapeStMan,
                    tile_shape: Some(vec![2, 4, 2]),
                },
            )]);
            table
                .save_with_bindings(
                    TableOptions::new(path).with_data_manager(DataManagerKind::StandardStMan),
                    &bindings,
                )
                .unwrap();
        };

        let list_entries = |dir: &Path| -> Vec<String> {
            let mut names: Vec<String> = std::fs::read_dir(dir)
                .unwrap()
                .filter_map(|e| {
                    let name = e.ok()?.file_name().to_string_lossy().into_owned();
                    (name != "table.lock").then_some(name)
                })
                .collect();
            names.sort();
            names
        };

        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("MAIN");
        make_tiled_table(&path);
        let before = list_entries(&path);

        // 1. Mid-run drop (cancel/error) leaves zero staged directories or table.f* files.
        {
            let table = Table::open(TableOptions::new(&path)).unwrap();
            let mut staged = table
                .prepare_staged_tiled_complex32_column(
                    "DATA",
                    "CORRECTED_DATA",
                    "TiledCORRECTED_DATA",
                    0,
                )
                .unwrap()
                .expect("eligible tiled DATA");
            assert!(
                staged
                    .write_rows(&[0, 1], [2, 4], &[Complex32::new(77.0, 1.0); 16])
                    .unwrap()
            );
            drop(staged);
        }
        assert_eq!(list_entries(&path), before);

        // 2. Concurrent snapshot mismatch before publish drops staged dir with zero leftovers.
        {
            let snapshot = MainSnapshot::capture(&path).unwrap();
            let table = Table::open(TableOptions::new(&path)).unwrap();
            let mut staged = table
                .prepare_staged_tiled_complex32_column(
                    "DATA",
                    "CORRECTED_DATA",
                    "TiledCORRECTED_DATA",
                    0,
                )
                .unwrap()
                .expect("eligible tiled DATA");
            assert!(
                staged
                    .write_rows(&[0, 1, 2, 3], [2, 4], &[Complex32::new(88.0, 2.0); 32])
                    .unwrap()
            );
            let mut other = TableWriteLock::acquire(&path, 1).unwrap();
            other.record_write();
            other.release().unwrap();
            assert!(snapshot.accept(&path, &Cancellation::new()).is_err());
            drop(staged);
        }
        assert_eq!(list_entries(&path), before);
        assert!(
            !Table::open(TableOptions::new(&path))
                .unwrap()
                .schema()
                .unwrap()
                .contains_column(VisibilityDataColumn::CorrectedData.name())
        );

        // 3. Happy path publish commits exact values and removes the staging directory.
        let expected: Vec<Complex32> = (0..32)
            .map(|k| Complex32::new(100.0 + k as f32, -(k as f32) * 0.5))
            .collect();
        {
            let snapshot = MainSnapshot::capture(&path).unwrap();
            let mut table = Table::open(TableOptions::new(&path)).unwrap();
            let mut staged = table
                .prepare_staged_tiled_complex32_column(
                    "DATA",
                    "CORRECTED_DATA",
                    "TiledCORRECTED_DATA",
                    0,
                )
                .unwrap()
                .expect("eligible tiled DATA");
            assert!(staged.write_rows(&[0, 1], [2, 4], &expected[..16]).unwrap());
            assert!(staged.write_rows(&[2, 3], [2, 4], &expected[16..]).unwrap());
            let mut lock = snapshot.accept(&path, &Cancellation::new()).unwrap();
            table
                .add_column(
                    ColumnSchema::array_variable(
                        "CORRECTED_DATA",
                        PrimitiveType::Complex32,
                        Some(2),
                    ),
                    None,
                )
                .unwrap();
            table
                .publish_staged_tiled_complex32_column(staged, Some(&mut lock))
                .unwrap();
            lock.release().unwrap();
        }
        for name in list_entries(&path) {
            assert!(
                !name.starts_with(".casa-rs-staged-tsm"),
                "leftover staged dir {name}"
            );
        }
        let reopened = Table::open(TableOptions::new(&path)).unwrap();
        let ArrayValue::Complex32(got) = reopened
            .column_accessor("CORRECTED_DATA")
            .unwrap()
            .packed_2d_cells_uncached(&[0, 1, 2, 3])
            .unwrap()
            .unwrap()
        else {
            panic!("expected Complex32");
        };
        assert_eq!(got.as_slice_memory_order().unwrap(), expected.as_slice());
    }
}
