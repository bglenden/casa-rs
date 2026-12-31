// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

impl<'lock> MeasurementSetWriteSession<'lock> {
    /// Start the physical column writers described by `plan`.
    pub fn start(
        output: impl AsRef<Path>,
        plan: MeasurementSetWritePlan,
    ) -> Result<Self, MeasurementSetWriteError> {
        if plan.operation != MeasurementSetWriteOperation::Create {
            return Err(MeasurementSetWriteError::InvalidPlan(
                "background creation session requires a create plan".to_string(),
            ));
        }
        let output = output.as_ref().to_path_buf();
        if !plan.array_columns.is_empty()
            || (plan.correlation_count == 0 && plan.channel_count == 0)
        {
            let writers = ArrayWriters::create(&output, &plan)?;
            let scalar_writers =
                ScalarWriters::create(&output, plan.row_count, &plan.scalar_columns)?;
            return Ok(Self {
                plan,
                state: MeasurementSetWriteSessionState::VariableArrayCreation {
                    output,
                    writers,
                    scalar_writers,
                    started_at: Instant::now(),
                },
            });
        }
        let row_count = plan.row_count;
        let correlation_count = plan.correlation_count;
        let channel_count = plan.channel_count;
        let visibility_tile_shape = plan.visibility_tile_shape.clone();
        // Declared before writers so partial startup errors close file handles before unlinking.
        let mut temp_guard = TempFilesGuard::new(visibility_temp_paths(&output));
        let create_data_writer = if plan.data_bands > 1 {
            StreamingTiledShapeComplex32Writer::create_overlapped
        } else {
            StreamingTiledShapeComplex32Writer::create
        };
        let data_writer = create_data_writer(
            output.join(".casa-rs.DATA.table.f.tmp"),
            row_count,
            vec![correlation_count, channel_count],
            visibility_tile_shape.clone(),
            plan.tiled_column_buffer_bytes,
            false,
        )
        .map_err(|error| MeasurementSetWriteError::Column(error.to_string()))?;
        let flag_writer = StreamingTiledPrimitiveWriter::create_shape(
            output.join(".casa-rs.FLAG.table.f.tmp"),
            row_count,
            vec![correlation_count, channel_count],
            visibility_tile_shape,
            StreamedTiledPrimitiveType::Bool,
            plan.tiled_column_buffer_bytes,
            false,
        )
        .map_err(|error| MeasurementSetWriteError::Column(error.to_string()))?;
        let uvw_writer = StreamingTiledPrimitiveWriter::create_column(
            output.join(".casa-rs.UVW.table.f.tmp"),
            row_count,
            vec![3],
            plan.uvw_tile_shape.clone(),
            StreamedTiledPrimitiveType::Float64,
            plan.tiled_column_buffer_bytes,
            false,
        )
        .map_err(|error| MeasurementSetWriteError::Column(error.to_string()))?;
        let weight_writer = StreamingTiledPrimitiveWriter::create_shape(
            output.join(".casa-rs.WEIGHT.table.f.tmp"),
            row_count,
            vec![correlation_count],
            plan.weight_tile_shape.clone(),
            StreamedTiledPrimitiveType::Float32,
            plan.tiled_column_buffer_bytes,
            false,
        )
        .map_err(|error| MeasurementSetWriteError::Column(error.to_string()))?;
        let sigma_writer = StreamingTiledPrimitiveWriter::create_shape(
            output.join(".casa-rs.SIGMA.table.f.tmp"),
            row_count,
            vec![correlation_count],
            plan.weight_tile_shape.clone(),
            StreamedTiledPrimitiveType::Float32,
            plan.tiled_column_buffer_bytes,
            false,
        )
        .map_err(|error| MeasurementSetWriteError::Column(error.to_string()))?;
        let scalar_writers = ScalarWriters::create(&output, plan.row_count, &plan.scalar_columns)?;
        let (sender, receiver) = mpsc::sync_channel(plan.queue_capacity);
        let (returns, recycled) = mpsc::sync_channel(1);
        let dispatch = tracing::dispatcher::get_default(Clone::clone);
        let handle = thread::spawn(move || {
            tracing::dispatcher::with_default(&dispatch, || {
                write_visibility_batches(
                    receiver,
                    &returns,
                    data_writer,
                    flag_writer,
                    uvw_writer,
                    weight_writer,
                    sigma_writer,
                    correlation_count,
                )
            })
        });
        temp_guard.disarm();
        Ok(Self {
            plan,
            state: MeasurementSetWriteSessionState::Creation {
                output,
                sender,
                handle,
                sent_rows: AtomicUsize::new(0),
                scalar_writers,
                queue_wait_nanos: AtomicU64::new(0),
                started_at: Instant::now(),
                recycled,
            },
        })
    }

    /// Append one boolean variable-array cell in output row order.
    #[doc(hidden)]
    pub fn push_bool_row(
        &mut self,
        column: &str,
        cell_shape: &[usize],
        values: &[bool],
    ) -> Result<(), MeasurementSetWriteError> {
        self.variable_array_writer_mut(column)?
            .push_bool_row(cell_shape, values)
            .map_err(|error| MeasurementSetWriteError::Column(error.to_string()))
    }

    /// Append one float32 variable-array cell in output row order.
    #[doc(hidden)]
    pub fn push_f32_row(
        &mut self,
        column: &str,
        cell_shape: &[usize],
        values: &[f32],
    ) -> Result<(), MeasurementSetWriteError> {
        self.variable_array_writer_mut(column)?
            .push_f32_row(cell_shape, values)
            .map_err(|error| MeasurementSetWriteError::Column(error.to_string()))
    }

    /// Append one float64 variable-array cell in output row order.
    #[doc(hidden)]
    pub fn push_f64_row(
        &mut self,
        column: &str,
        cell_shape: &[usize],
        values: &[f64],
    ) -> Result<(), MeasurementSetWriteError> {
        self.variable_array_writer_mut(column)?
            .push_f64_row(cell_shape, values)
            .map_err(|error| MeasurementSetWriteError::Column(error.to_string()))
    }

    /// Append one complex32 variable-array cell in output row order.
    #[doc(hidden)]
    pub fn push_complex32_row(
        &mut self,
        column: &str,
        cell_shape: &[usize],
        values: &[Complex32],
    ) -> Result<(), MeasurementSetWriteError> {
        self.variable_array_writer_mut(column)?
            .push_complex32_row(cell_shape, values)
            .map_err(|error| MeasurementSetWriteError::Column(error.to_string()))
    }

    /// Append one undefined variable-array cell in output row order.
    #[doc(hidden)]
    pub fn push_undefined_row(&mut self, column: &str) -> Result<(), MeasurementSetWriteError> {
        self.variable_array_writer_mut(column)?
            .push_undefined_row()
            .map_err(|error| MeasurementSetWriteError::Column(error.to_string()))
    }

    /// Accept a typed batch, splitting it at the immutable plan boundary.
    pub(crate) fn send_batch(
        &self,
        batch: MeasurementSetWriteBatch,
    ) -> Result<(), MeasurementSetWriteError> {
        let MeasurementSetWriteSessionState::Creation {
            sender,
            sent_rows,
            queue_wait_nanos,
            ..
        } = &self.state
        else {
            return Err(MeasurementSetWriteError::InvalidPlan(
                "visibility batches require a creation session".to_string(),
            ));
        };
        let sample_count = self
            .plan
            .correlation_count
            .checked_mul(self.plan.channel_count)
            .ok_or(MeasurementSetWriteError::ByteOverflow)?;
        match &batch {
            MeasurementSetWriteBatch::Columns(columns) => columns.validate(sample_count)?,
            #[cfg(test)]
            MeasurementSetWriteBatch::Repeated { data_row, .. } => {
                if data_row.len() != sample_count {
                    return Err(MeasurementSetWriteError::InvalidPlan(format!(
                        "repeated DATA row has {} samples; plan requires {sample_count}",
                        data_row.len()
                    )));
                }
            }
        }
        let batch_rows = batch.row_count();
        if batch_rows > self.plan.batch_rows {
            return Err(MeasurementSetWriteError::InvalidPlan(format!(
                "visibility batch has {batch_rows} rows; plan permits at most {}",
                self.plan.batch_rows
            )));
        }
        sent_rows
            .try_update(Ordering::AcqRel, Ordering::Acquire, |sent| {
                sent.checked_add(batch_rows)
                    .filter(|total| *total <= self.plan.row_count)
            })
            .map_err(|sent| {
                MeasurementSetWriteError::InvalidPlan(format!(
                    "write would exceed planned row count {} (already sent {sent}, batch {batch_rows})",
                    self.plan.row_count
                ))
            })?;
        let queue_wait_started = Instant::now();
        let result = sender.send(batch);
        queue_wait_nanos.fetch_add(
            duration_nanos_u64(queue_wait_started.elapsed()),
            Ordering::Relaxed,
        );
        result.map_err(|error| {
            sent_rows.fetch_sub(batch_rows, Ordering::AcqRel);
            MeasurementSetWriteError::Background(error.to_string())
        })
    }

    /// Finalize and install all columns into an already-saved MAIN descriptor.
    pub fn finish(
        mut self,
        main: &casa_tables::Table,
    ) -> Result<MeasurementSetWriteTelemetry, MeasurementSetWriteError> {
        match &self.state {
            MeasurementSetWriteSessionState::Creation { scalar_writers, .. }
            | MeasurementSetWriteSessionState::VariableArrayCreation { scalar_writers, .. }
                if !scalar_writers.is_empty() =>
            {
                return Err(MeasurementSetWriteError::InvalidPlan(
                    "scalar creation columns must be finalized with the MAIN descriptor"
                        .to_string(),
                ));
            }
            MeasurementSetWriteSessionState::Mutation { .. }
            | MeasurementSetWriteSessionState::Finalized => {
                return Err(MeasurementSetWriteError::InvalidPlan(
                    "creation finalization requires a creation session".to_string(),
                ));
            }
            _ => {}
        }
        let state = std::mem::replace(&mut self.state, MeasurementSetWriteSessionState::Finalized);
        let plan = &self.plan;
        match state {
            MeasurementSetWriteSessionState::Creation {
                output,
                sender,
                handle,
                sent_rows,
                scalar_writers: _,
                queue_wait_nanos,
                started_at,
                recycled: _,
            } => {
                let mut temp_guard = TempFilesGuard::new(visibility_temp_paths(&output));
                let producer_window_seconds = started_at.elapsed().as_secs_f64();
                let finalize_started = Instant::now();
                drop(sender);
                let streamed = handle.join().map_err(|_| {
                    MeasurementSetWriteError::Background("writer thread panicked".to_string())
                })??;
                let actual_rows = sent_rows.load(Ordering::Acquire);
                if actual_rows != plan.row_count {
                    return Err(MeasurementSetWriteError::InvalidPlan(format!(
                        "writer received {actual_rows} rows; plan requires {}",
                        plan.row_count
                    )));
                }
                let telemetry = telemetry(&streamed);
                install_streamed_columns(main, &output, plan, streamed)?;
                temp_guard.disarm();
                Ok(complete_telemetry(
                    telemetry,
                    plan,
                    producer_window_seconds,
                    queue_wait_nanos.load(Ordering::Relaxed) as f64 / 1_000_000_000.0,
                    finalize_started.elapsed().as_secs_f64(),
                ))
            }
            MeasurementSetWriteSessionState::VariableArrayCreation {
                output,
                mut writers,
                scalar_writers: _,
                started_at,
            } => {
                let producer_window_seconds = started_at.elapsed().as_secs_f64();
                let finalize_started = Instant::now();
                // Pre-resolve every sequence and storage manager before finishing or moving files.
                let mut planned_installs = Vec::with_capacity(plan.array_columns.len());
                for column in &plan.array_columns {
                    if !matches!(
                        column.storage_manager,
                        MeasurementSetColumnStorage::TiledColumn
                            | MeasurementSetColumnStorage::TiledShape
                    ) {
                        return Err(install_error(
                            &column.name,
                            casa_tables::StorageError::FormatMismatch(format!(
                                "array creation column {} has unsupported storage manager {:?}",
                                column.name, column.storage_manager
                            )),
                        ));
                    }
                    let sequence =
                        crate::ms::measurement_set_main_data_manager_sequence(main, &column.name)
                            .ok_or_else(|| MeasurementSetWriteError::Install {
                            column: column.name.clone(),
                            reason: "data-manager sequence is absent".to_string(),
                        })?;
                    planned_installs.push((column, sequence));
                }
                let mut columns = Vec::with_capacity(plan.array_columns.len());
                for (column, sequence) in planned_installs {
                    let (writer, temp_paths) = writers.take(&column.name).ok_or_else(|| {
                        MeasurementSetWriteError::InvalidPlan(format!(
                            "missing variable-array writer for {}",
                            column.name
                        ))
                    })?;
                    let mut col_guard = TempFilesGuard::new(temp_paths);
                    let streamed = writer
                        .finish()
                        .map_err(|error| MeasurementSetWriteError::Column(error.to_string()))?;
                    let column_telemetry = column_telemetry(
                        &column.name,
                        streamed.assemble_seconds(),
                        streamed.write_seconds(),
                        streamed.bytes_written(),
                    );
                    match column.storage_manager {
                        MeasurementSetColumnStorage::TiledColumn => {
                            install_streamed_tiled_column(&output, sequence, &column.name, streamed)
                        }
                        MeasurementSetColumnStorage::TiledShape => {
                            install_streamed_tiled_shape_column(
                                &output,
                                sequence,
                                &column.name,
                                streamed,
                            )
                        }
                        other => Err(casa_tables::StorageError::FormatMismatch(format!(
                            "array creation column {} has unsupported storage manager {other:?}",
                            column.name
                        ))),
                    }
                    .map_err(|error| install_error(&column.name, error))?;
                    col_guard.disarm();
                    columns.push(column_telemetry);
                }
                Ok(complete_telemetry(
                    MeasurementSetWriteTelemetry {
                        assemble_seconds: columns
                            .iter()
                            .map(|column| column.assemble_seconds)
                            .sum(),
                        write_seconds: columns.iter().map(|column| column.write_seconds).sum(),
                        bytes_written: columns.iter().fold(0usize, |total, column| {
                            total.saturating_add(column.bytes_written)
                        }),
                        columns,
                        rows_written: 0,
                        maximum_resident_bytes: 0,
                        producer_seconds: 0.0,
                        queue_wait_seconds: 0.0,
                        finalize_seconds: 0.0,
                    },
                    plan,
                    producer_window_seconds,
                    0.0,
                    finalize_started.elapsed().as_secs_f64(),
                ))
            }
            MeasurementSetWriteSessionState::Mutation { .. }
            | MeasurementSetWriteSessionState::Finalized => {
                unreachable!("validated creation state above")
            }
        }
    }

    /// Save a prepared descriptor and install all session-owned creation columns.
    #[doc(hidden)]
    pub fn save_and_finish(
        self,
        measurement_set: &mut MeasurementSet,
        column_overrides: &ColumnOverrides,
    ) -> Result<MeasurementSetWriteTelemetry, MeasurementSetWriteError> {
        self.save_and_finish_with_subtables(
            measurement_set,
            column_overrides,
            &SubtableColumnOverrides::new(),
        )
    }

    /// [`save_and_finish`](Self::save_and_finish), also writing the
    /// subtable columns `subtables` overrides, as
    /// [`MeasurementSet::save_with_column_overrides`] does: a creator's
    /// generated subtable, such as a simulator's POINTING, is written in the
    /// same save as MAIN without its rows held in memory.
    #[doc(hidden)]
    pub fn save_and_finish_with_subtables(
        mut self,
        measurement_set: &mut MeasurementSet,
        column_overrides: &ColumnOverrides,
        subtables: &SubtableColumnOverrides,
    ) -> Result<MeasurementSetWriteTelemetry, MeasurementSetWriteError> {
        let scalar_finalize_started = Instant::now();
        let scalar_columns = self.finish_scalar_columns(column_overrides)?;
        let scalar_finalize_seconds = scalar_finalize_started.elapsed().as_secs_f64();
        let save_started = Instant::now();
        measurement_set
            .save_with_column_overrides(&scalar_columns.overrides, subtables)
            .map_err(|error| MeasurementSetWriteError::Column(error.to_string()))?;
        let save_seconds = save_started.elapsed().as_secs_f64();
        let telemetry = self.finish(measurement_set.main_table())?;
        complete_scalar_finalization(
            telemetry,
            scalar_columns,
            scalar_finalize_seconds,
            save_seconds,
        )
    }

    /// Flush staged scalar columns, save MAIN with its storage bindings and return the final writer telemetry.
    pub fn save_table_and_finish(
        mut self,
        main: &mut Table,
        options: TableOptions,
        bindings: &HashMap<String, ColumnBinding>,
        column_overrides: &ColumnOverrides,
    ) -> Result<MeasurementSetWriteTelemetry, MeasurementSetWriteError> {
        let scalar_finalize_started = Instant::now();
        let scalar_columns = self.finish_scalar_columns(column_overrides)?;
        let scalar_finalize_seconds = scalar_finalize_started.elapsed().as_secs_f64();
        let save_started = Instant::now();
        main.prepare_write()
            .save_with_column_overrides(options, bindings, &scalar_columns.overrides)
            .map_err(|error| MeasurementSetWriteError::Column(error.to_string()))?;
        let save_seconds = save_started.elapsed().as_secs_f64();
        let telemetry = self.finish(main)?;
        complete_scalar_finalization(
            telemetry,
            scalar_columns,
            scalar_finalize_seconds,
            save_seconds,
        )
    }

    fn finish_scalar_columns(
        &mut self,
        column_overrides: &ColumnOverrides,
    ) -> Result<ScalarColumnFinalization, MeasurementSetWriteError> {
        let scalar_writers = match &mut self.state {
            MeasurementSetWriteSessionState::Creation { scalar_writers, .. }
            | MeasurementSetWriteSessionState::VariableArrayCreation { scalar_writers, .. } => {
                scalar_writers
            }
            MeasurementSetWriteSessionState::Mutation { .. }
            | MeasurementSetWriteSessionState::Finalized => {
                return Err(MeasurementSetWriteError::InvalidPlan(
                    "creation finalization requires a creation session".to_string(),
                ));
            }
        };
        let mut writers = std::mem::take(scalar_writers);
        let mut finalization = ScalarColumnFinalization::empty(column_overrides.clone());
        finalization.paths.reserve(self.plan.scalar_columns.len());
        finalization
            .telemetry
            .reserve(self.plan.scalar_columns.len());
        for column in &self.plan.scalar_columns {
            if finalization.overrides.contains_key(&column.name) {
                return Err(MeasurementSetWriteError::InvalidPlan(format!(
                    "scalar creation column {} also has an external override",
                    column.name
                )));
            }
            let (writer, path) = writers.take(&column.name).ok_or_else(|| {
                MeasurementSetWriteError::InvalidPlan(format!(
                    "missing scalar writer for {}",
                    column.name
                ))
            })?;
            let mut file_guard = TempFilesGuard::new(vec![path]);
            let streamed = writer
                .finish()
                .map_err(|error| MeasurementSetWriteError::Column(error.to_string()))?;
            let column_bytes = self
                .plan
                .row_count
                .checked_mul(column.bytes_per_row())
                .ok_or(MeasurementSetWriteError::ByteOverflow)?;
            finalization.bytes_written = finalization
                .bytes_written
                .checked_add(column_bytes)
                .ok_or(MeasurementSetWriteError::ByteOverflow)?;
            finalization.paths.push(streamed.path().to_path_buf());
            file_guard.disarm();
            finalization
                .overrides
                .insert_streamed_scalar(&column.name, streamed);
            finalization
                .telemetry
                .push(column_telemetry(&column.name, 0.0, 0.0, column_bytes));
        }
        Ok(finalization)
    }

    fn variable_array_writer_mut(
        &mut self,
        column: &str,
    ) -> Result<&mut StreamingTiledShapeWriter, MeasurementSetWriteError> {
        let writers = self.array_writers_mut()?;
        let id = writers.id(column)?;
        writers.writer_mut(id)
    }

    /// Start a bounded selected-row mutation of `measurement_set` in place.
    ///
    /// The session takes casacore's write lock on MAIN before it changes
    /// anything, and holds it until [`finish_mutation`](Self::finish_mutation)
    /// or until the session is dropped. When another process holds a lock on
    /// MAIN, read or write, the session waits for it as casacore does,
    /// registered in the lock file's request list so that a casacore holder
    /// using `AutoLocking` releases it at its next inspection; the wait is
    /// logged. Another writer is excluded while the session lives: a casacore
    /// or casa-rs process waits, and another handle in this process and a
    /// [`MeasurementSet::save`] of any handle, this one included, are refused
    /// at once. The session uses its guard when persisting each batch,
    /// including when `measurement_set` was opened with default locking.
    ///
    /// # Errors
    ///
    /// [`MeasurementSetWriteError::WriteLock`] when another handle in this
    /// process holds the lock, when another process wrote MAIN while the
    /// session waited for it, or when the lock cannot be taken.
    /// [`MeasurementSetWriteError::Install`] when a column to create, or the
    /// column it clones, is not in MAIN's schema, found before the lock is
    /// taken so nothing is published, or when an installation fails; MAIN is
    /// then published as persisted, with the columns installed before it.
    #[doc(hidden)]
    pub fn start_selected_row_mutation(
        measurement_set: &mut MeasurementSet,
        plan: MeasurementSetWritePlan,
    ) -> Result<Self, MeasurementSetWriteError> {
        Self::start_mutation(measurement_set, plan, None, None)
    }

    /// Start a selected-row mutation, as
    /// [`start_selected_row_mutation`](Self::start_selected_row_mutation)
    /// does, under `write_lock`, casacore's write lock on MAIN the caller
    /// already holds: a writer of several sessions in turn keeps other
    /// processes out between them. The caller takes the lock back with
    /// [`finish_mutation_holding`](Self::finish_mutation_holding); a session
    /// that fails or is dropped releases it, publishing what was written.
    ///
    /// # Errors
    ///
    /// As [`start_selected_row_mutation`](Self::start_selected_row_mutation),
    /// and [`MeasurementSetWriteError::InvalidPlan`] when `write_lock` is not
    /// on `measurement_set`'s MAIN.
    #[doc(hidden)]
    pub fn start_selected_row_mutation_holding(
        measurement_set: &mut MeasurementSet,
        plan: MeasurementSetWritePlan,
        write_lock: TableWriteLock,
    ) -> Result<Self, MeasurementSetWriteError> {
        Self::start_mutation(measurement_set, plan, Some(write_lock), None)
    }

    /// Use a write lock retained by a tool, and leave it held even on error.
    #[doc(hidden)]
    pub fn mutate_selected_rows_with_lock(
        measurement_set: &mut MeasurementSet,
        plan: MeasurementSetWritePlan,
        lock: &'lock mut TableWriteLock,
        mutate: impl FnOnce(&mut Self, &mut MeasurementSet) -> Result<(), MeasurementSetWriteError>,
    ) -> Result<MeasurementSetWriteTelemetry, MeasurementSetWriteError> {
        Self::mutate_selected_rows(measurement_set, plan, Some(lock), |error| error, mutate)
            .map(|((), telemetry)| telemetry)
    }

    /// Write selected rows with a retained MAIN lock or acquire the lock for
    /// this session. The caller's lock remains held even if a batch fails.
    #[doc(hidden)]
    pub fn mutate_selected_rows<T, E>(
        measurement_set: &mut MeasurementSet,
        plan: MeasurementSetWritePlan,
        lock: Option<&'lock mut TableWriteLock>,
        write_error: impl Fn(MeasurementSetWriteError) -> E,
        mutate: impl FnOnce(&mut Self, &mut MeasurementSet) -> Result<T, E>,
    ) -> Result<(T, MeasurementSetWriteTelemetry), E> {
        let retained = lock.is_some();
        let mut session =
            Self::start_mutation(measurement_set, plan, None, lock).map_err(&write_error)?;
        let had_staged_sparse = session.has_staged_sparse_columns();
        let output = match mutate(&mut session, measurement_set) {
            Ok(output) => output,
            Err(error) => {
                drop(session);
                if had_staged_sparse {
                    let _ = measurement_set.main_table_mut().resync_or_discard();
                }
                return Err(error);
            }
        };
        let telemetry = if retained {
            session.complete_mutation().map(|(telemetry, _)| telemetry)
        } else {
            session.finish_mutation()
        };
        match telemetry {
            Ok(telemetry) => Ok((output, telemetry)),
            Err(error) => {
                if had_staged_sparse {
                    let _ = measurement_set.main_table_mut().resync_or_discard();
                }
                Err(write_error(error))
            }
        }
    }

    fn has_staged_sparse_columns(&self) -> bool {
        matches!(
            &self.state,
            MeasurementSetWriteSessionState::Mutation {
                staged_sparse_columns,
                ..
            } if !staged_sparse_columns.is_empty()
        )
    }

    fn start_mutation(
        measurement_set: &mut MeasurementSet,
        plan: MeasurementSetWritePlan,
        held: Option<TableWriteLock>,
        mut borrowed: Option<&'lock mut TableWriteLock>,
    ) -> Result<Self, MeasurementSetWriteError> {
        if plan.operation != MeasurementSetWriteOperation::SelectedRowMutation {
            return Err(MeasurementSetWriteError::InvalidPlan(
                "selected-row session requires a mutation plan".to_string(),
            ));
        }
        if plan.selected_rows.len() != plan.row_count {
            return Err(MeasurementSetWriteError::InvalidPlan(
                "selected-row mapping does not match planned row count".to_string(),
            ));
        }
        if plan::has_duplicate_rows(&plan.selected_rows) {
            return Err(MeasurementSetWriteError::InvalidPlan(
                "selected-row mutation contains duplicate rows".to_string(),
            ));
        }
        if plan
            .selected_rows
            .iter()
            .any(|row| *row >= measurement_set.row_count())
        {
            return Err(MeasurementSetWriteError::InvalidPlan(
                "selected-row mapping contains a row outside MAIN".to_string(),
            ));
        }
        let Some(path) = measurement_set.path() else {
            return Err(MeasurementSetWriteError::InvalidPlan(
                "selected-row mutation requires a disk-backed MeasurementSet".to_string(),
            ));
        };
        #[cfg(unix)]
        if measurement_set
            .main_table()
            .lock_options()
            .is_some_and(|options| options.mode != casa_tables::LockMode::DefaultLocking)
        {
            return Err(MeasurementSetWriteError::InvalidPlan(
                "selected-row mutation needs a MeasurementSet opened with the default \
                 locking policy or with its caller's write guard"
                    .to_string(),
            ));
        }
        // Check what can be checked before the lock is taken, so that a plan
        // whose columns cannot be installed or replaced publishes nothing.
        let main = measurement_set.main_table();
        let in_schema = |name: &str| {
            main.schema()
                .is_some_and(|schema| schema.contains_column(name))
        };
        for column in &plan.columns {
            if column.mode == MeasurementSetColumnWriteMode::Replace {
                if !in_schema(&column.name) {
                    return Err(MeasurementSetWriteError::Install {
                        column: column.name.clone(),
                        reason: format!("column \"{}\" does not exist in schema", column.name),
                    });
                }
                continue;
            }
            let persisted = main
                .data_manager_info()
                .iter()
                .any(|manager| manager.columns.iter().any(|name| name == &column.name));
            if persisted {
                continue;
            }
            let missing = std::iter::once(column.name.as_str())
                .chain(column.create_source_column.as_deref())
                .find(|name| !in_schema(name));
            if let Some(missing) = missing {
                return Err(MeasurementSetWriteError::Install {
                    column: column.name.clone(),
                    reason: format!("column \"{missing}\" does not exist in schema"),
                });
            }
        }
        let target = canonical_measurement_set_path(path)?;
        let mut write_lock = held;
        if write_lock.is_none() && borrowed.is_none() {
            write_lock = Some(TableWriteLock::acquire(path, 0).map_err(|source| {
                MeasurementSetWriteError::WriteLock {
                    path: path.display().to_string(),
                    source,
                }
            })?);
        }
        let active_lock = borrowed
            .as_deref_mut()
            .or(write_lock.as_mut())
            .expect("mutation holds MAIN");
        if canonical_measurement_set_path(active_lock.path())? != target {
            return Err(MeasurementSetWriteError::InvalidPlan(format!(
                "the write lock held on {} is not on MAIN of {}",
                active_lock.path().display(),
                path.display()
            )));
        }
        measurement_set
            .main_table()
            .validate_write_snapshot(active_lock)
            .map_err(|source| MeasurementSetWriteError::WriteLock {
                path: target.display().to_string(),
                source,
            })?;
        let staged_sparse_columns =
            install_mutation_create_columns(measurement_set, &plan, active_lock)?;
        let write_lock = match borrowed {
            Some(guard) => MutationWriteLock::Borrowed(guard),
            None => MutationWriteLock::Owned(write_lock.expect("mutation owns MAIN")),
        };
        Ok(Self {
            plan,
            state: MeasurementSetWriteSessionState::Mutation {
                write_lock,
                target,
                next_selected_row: 0,
                write_seconds: 0.0,
                bytes_written: 0,
                column_bytes_written: HashMap::new(),
                started_at: Instant::now(),
                staged_sparse_columns,
                column_file_caches: HashMap::new(),
            },
        })
    }

    /// Persist one typed mutation batch and release it from the table cache.
    ///
    /// `measurement_set` must be the MeasurementSet the session was started
    /// on, the one whose write lock it holds: a handle on another
    /// MeasurementSet is refused with
    /// [`MeasurementSetWriteError::ForeignMeasurementSet`] before anything is
    /// written.
    #[doc(hidden)]
    pub fn write_mutation_batch(
        &mut self,
        measurement_set: &mut MeasurementSet,
        batch: MeasurementSetMutationBatch,
    ) -> Result<(), MeasurementSetWriteError> {
        self.write_mutation_batch_with_standard_rewrite(measurement_set, batch, true)
    }

    pub(crate) fn write_bounded_mutation_batch(
        &mut self,
        measurement_set: &mut MeasurementSet,
        batch: MeasurementSetMutationBatch,
    ) -> Result<(), MeasurementSetWriteError> {
        self.write_mutation_batch_with_standard_rewrite(measurement_set, batch, false)
    }

    fn write_mutation_batch_with_standard_rewrite(
        &mut self,
        measurement_set: &mut MeasurementSet,
        batch: MeasurementSetMutationBatch,
        allow_standard_rewrite: bool,
    ) -> Result<(), MeasurementSetWriteError> {
        let MeasurementSetWriteSessionState::Mutation {
            write_lock,
            target,
            next_selected_row,
            write_seconds,
            bytes_written,
            column_bytes_written,
            staged_sparse_columns,
            column_file_caches,
            ..
        } = &mut self.state
        else {
            return Err(MeasurementSetWriteError::InvalidPlan(
                "mutation batches require a selected-row session".to_string(),
            ));
        };
        let given = measurement_set
            .path()
            .map(canonical_measurement_set_path)
            .transpose()?;
        if given.as_ref() != Some(target) {
            return Err(MeasurementSetWriteError::ForeignMeasurementSet {
                session: target.display().to_string(),
                batch: given.map_or_else(
                    || "without a path".to_string(),
                    |path| path.display().to_string(),
                ),
            });
        }
        if batch.row_indices.is_empty() {
            return Err(MeasurementSetWriteError::InvalidPlan(
                "mutation batch must contain at least one row".to_string(),
            ));
        }
        if batch.row_indices.len() > self.plan.batch_rows {
            return Err(MeasurementSetWriteError::InvalidPlan(format!(
                "mutation batch has {} rows; plan permits {}",
                batch.row_indices.len(),
                self.plan.batch_rows
            )));
        }
        let end = next_selected_row
            .checked_add(batch.row_indices.len())
            .ok_or(MeasurementSetWriteError::ByteOverflow)?;
        if self.plan.selected_rows.get(*next_selected_row..end) != Some(&batch.row_indices) {
            return Err(MeasurementSetWriteError::InvalidPlan(format!(
                "mutation batch rows do not match planned rows [{}..{end})",
                *next_selected_row
            )));
        }
        if batch.columns.len() != self.plan.columns.len() {
            return Err(MeasurementSetWriteError::InvalidPlan(format!(
                "mutation batch has {} columns; plan requires {}",
                batch.columns.len(),
                self.plan.columns.len()
            )));
        }

        let mut seen = vec![false; self.plan.columns.len()];
        let mut batch_bytes = 0usize;
        let mut columns_bytes = Vec::with_capacity(batch.columns.len());
        let mut any_changed = false;
        for column in &batch.columns {
            let plan_index = self
                .plan
                .columns
                .iter()
                .position(|planned| planned.name == column.name)
                .ok_or_else(|| {
                    MeasurementSetWriteError::InvalidPlan(format!(
                        "mutation batch column {} is absent from the plan",
                        column.name
                    ))
                })?;
            if seen[plan_index] {
                return Err(MeasurementSetWriteError::InvalidPlan(format!(
                    "mutation batch repeats column {}",
                    column.name
                )));
            }
            seen[plan_index] = true;
            let plan_column = &self.plan.columns[plan_index];
            if matches!(column.values, MeasurementSetMutationColumnValues::Unchanged) {
                if plan_column.mode != MeasurementSetColumnWriteMode::Replace {
                    return Err(MeasurementSetWriteError::InvalidPlan(format!(
                        "mutation column {} cannot skip writing a newly created column",
                        column.name
                    )));
                }
            } else {
                any_changed = true;
            }
            column
                .values
                .validate_shape(&column.name, batch.row_indices.len())?;
            let column_bytes = mutation_values_bytes(&column.values)?;
            let maximum_column_bytes = plan_column
                .bytes_per_row
                .checked_mul(batch.row_indices.len())
                .ok_or(MeasurementSetWriteError::ByteOverflow)?;
            if column_bytes > maximum_column_bytes {
                return Err(MeasurementSetWriteError::InvalidPlan(format!(
                    "mutation column {} requires {column_bytes} bytes; batch plan permits {maximum_column_bytes}",
                    column.name
                )));
            }
            batch_bytes = batch_bytes
                .checked_add(column_bytes)
                .ok_or(MeasurementSetWriteError::ByteOverflow)?;
            let next_col_total = column_bytes_written
                .get(&plan_column.name)
                .copied()
                .unwrap_or(0)
                .checked_add(column_bytes)
                .ok_or(MeasurementSetWriteError::ByteOverflow)?;
            columns_bytes.push((plan_index, next_col_total));
        }
        if batch_bytes > self.plan.batch_bytes {
            return Err(MeasurementSetWriteError::InvalidPlan(format!(
                "mutation batch requires {batch_bytes} bytes; plan permits {}",
                self.plan.batch_bytes
            )));
        }
        let next_bytes_written = bytes_written
            .checked_add(batch_bytes)
            .ok_or(MeasurementSetWriteError::ByteOverflow)?;

        if any_changed {
            let write_started = Instant::now();
            let guard = write_lock.guard();
            let fallback_columns = write_direct_tiled_mutation_columns(
                measurement_set,
                guard,
                &batch.row_indices,
                batch.columns,
                self.plan.tiled_column_buffer_bytes(),
                column_file_caches,
            )?;
            if !fallback_columns.is_empty() {
                for col in &fallback_columns {
                    column_file_caches.remove(&col.name);
                    if let Some(staged) = staged_sparse_columns
                        .iter_mut()
                        .find(|s| s.column_name() == col.name)
                    {
                        guard.record_write();
                        staged
                            .publish(guard)
                            .map_err(|error| install_error(&col.name, error))?;
                    }
                }
                write_fallback_mutation_columns(
                    measurement_set,
                    guard,
                    &batch.row_indices,
                    fallback_columns,
                    allow_standard_rewrite,
                )?;
                casa_tables::StagedTiledColumnClone::attach_all_to_table_metadata(
                    staged_sparse_columns,
                    measurement_set.main_table_mut(),
                )
                .map_err(|error| MeasurementSetWriteError::Column(error.to_string()))?;
            }
            *write_seconds += write_started.elapsed().as_secs_f64();
        }
        *bytes_written = next_bytes_written;
        for (plan_index, next_col_total) in columns_bytes {
            let name = &self.plan.columns[plan_index].name;
            if let Some(total) = column_bytes_written.get_mut(name) {
                *total = next_col_total;
            } else {
                column_bytes_written.insert(name.clone(), next_col_total);
            }
        }
        *next_selected_row = end;
        Ok(())
    }

    /// Planned row slice for the next selected-row batch.
    #[doc(hidden)]
    pub fn next_mutation_rows(&self) -> Result<&[usize], MeasurementSetWriteError> {
        let MeasurementSetWriteSessionState::Mutation {
            next_selected_row, ..
        } = &self.state
        else {
            return Err(MeasurementSetWriteError::InvalidPlan(
                "next mutation rows require a selected-row session".to_string(),
            ));
        };
        let end = next_selected_row
            .saturating_add(self.plan.batch_rows)
            .min(self.plan.selected_rows.len());
        Ok(&self.plan.selected_rows[*next_selected_row..end])
    }

    /// Complete a selected-row session after every planned row was written,
    /// and release casacore's MAIN write lock.
    #[doc(hidden)]
    pub fn finish_mutation(self) -> Result<MeasurementSetWriteTelemetry, MeasurementSetWriteError> {
        let finalize_started = Instant::now();
        let (mut telemetry, write_lock) = self.finish_mutation_holding()?;
        let path = write_lock.path().display().to_string();
        write_lock
            .release()
            .map_err(|source| MeasurementSetWriteError::WriteLock { path, source })?;
        telemetry.finalize_seconds = finalize_started.elapsed().as_secs_f64();
        Ok(telemetry)
    }

    /// Complete a selected-row session after every planned row was written,
    /// handing back casacore's MAIN write lock still held, with its write
    /// recorded: the caller's release publishes it.
    #[doc(hidden)]
    pub fn finish_mutation_holding(
        self,
    ) -> Result<(MeasurementSetWriteTelemetry, TableWriteLock), MeasurementSetWriteError> {
        let (telemetry, lock) = self.complete_mutation()?;
        let lock = lock.ok_or_else(|| {
            MeasurementSetWriteError::InvalidPlan(
                "borrowed mutation lock remains with caller".to_owned(),
            )
        })?;
        Ok((telemetry, lock))
    }

    fn complete_mutation(
        mut self,
    ) -> Result<(MeasurementSetWriteTelemetry, Option<TableWriteLock>), MeasurementSetWriteError>
    {
        match &mut self.state {
            MeasurementSetWriteSessionState::Mutation {
                write_lock,
                next_selected_row,
                staged_sparse_columns,
                column_file_caches,
                ..
            } => {
                if *next_selected_row != self.plan.row_count {
                    return Err(MeasurementSetWriteError::InvalidPlan(format!(
                        "mutation session wrote {next_selected_row} rows; plan requires {}",
                        self.plan.row_count
                    )));
                }
                column_file_caches.clear();
                if !staged_sparse_columns.is_empty() {
                    let first_column = staged_sparse_columns[0].column_name().to_string();
                    casa_tables::StagedTiledColumnClone::publish_all(
                        staged_sparse_columns,
                        write_lock.guard(),
                    )
                    .map_err(|error| install_error(&first_column, error))?;
                }
            }
            _ => {
                return Err(MeasurementSetWriteError::InvalidPlan(
                    "mutation finalization requires a selected-row session".to_string(),
                ));
            }
        }
        let state = std::mem::replace(&mut self.state, MeasurementSetWriteSessionState::Finalized);
        let MeasurementSetWriteSessionState::Mutation {
            write_lock,
            write_seconds,
            bytes_written,
            column_bytes_written,
            started_at,
            ..
        } = state
        else {
            unreachable!("validated mutation state above");
        };
        let producer_window_seconds = started_at.elapsed().as_secs_f64();
        let columns = self
            .plan
            .columns
            .iter()
            .map(|column| MeasurementSetColumnWriteTelemetry {
                column: column.name.clone(),
                assemble_seconds: 0.0,
                write_seconds,
                bytes_written: column_bytes_written.get(&column.name).copied().unwrap_or(0),
            })
            .collect();
        let telemetry = complete_telemetry(
            MeasurementSetWriteTelemetry {
                columns,
                assemble_seconds: 0.0,
                write_seconds,
                bytes_written,
                rows_written: 0,
                maximum_resident_bytes: 0,
                producer_seconds: 0.0,
                queue_wait_seconds: 0.0,
                finalize_seconds: 0.0,
            },
            &self.plan,
            producer_window_seconds,
            0.0,
            0.0,
        );
        let owned = match write_lock {
            MutationWriteLock::Owned(guard) => Some(guard),
            MutationWriteLock::Borrowed(_) => None,
        };
        Ok((telemetry, owned))
    }
}

/// Install newly created mutation columns in two passes:
/// 1) Non-sparse columns first (persisted directly into `table.dat` with increasing `seq_nr`),
/// 2) Full-overwrite sparse clones second (reading updated `table.dat` so `seq_nr` never collides
///    and staged in-memory metadata is never clobbered by a subsequent `table.dat` refresh).
fn install_mutation_create_columns(
    measurement_set: &mut MeasurementSet,
    plan: &MeasurementSetWritePlan,
    active_lock: &mut TableWriteLock,
) -> Result<Vec<casa_tables::StagedTiledColumnClone>, MeasurementSetWriteError> {
    let full_overwrite =
        plan.skip_create_source_copy && plan.selected_rows.len() == measurement_set.row_count();
    let is_persisted = |ms: &MeasurementSet, name: &str| {
        ms.main_table()
            .data_manager_info()
            .iter()
            .any(|manager| manager.columns.iter().any(|col| col == name))
    };
    let mut sparse_to_stage = Vec::new();
    for column in &plan.columns {
        if column.mode != MeasurementSetColumnWriteMode::Create
            || is_persisted(measurement_set, &column.name)
        {
            continue;
        }
        if full_overwrite && let Some(source) = &column.create_source_column {
            sparse_to_stage.push((column, source.as_str()));
            continue;
        }
        // Each non-sparse installation is persisted at once. Recording a write
        // before each one ensures the lock publishes prior installations on error.
        active_lock.record_write();
        measurement_set
            .main_table_mut()
            .prepare_patch()
            .and_then(|patch| {
                let mut patch = patch.using_write_lock(Some(active_lock));
                if let Some(source) = &column.create_source_column {
                    patch.add_tiled_column_clone(
                        source,
                        &column.name,
                        &format!("Tiled{}", column.name),
                    )
                } else {
                    patch.add_tiled_shape_column(&column.name, &[], column.tile_shape.as_deref())
                }
            })
            .map_err(|error| MeasurementSetWriteError::Install {
                column: column.name.clone(),
                reason: error.to_string(),
            })?;
    }
    let mut staged_sparse_columns = Vec::with_capacity(sparse_to_stage.len());
    for (column, source) in sparse_to_stage {
        let stage_res = measurement_set
            .main_table_mut()
            .prepare_patch()
            .and_then(|patch| {
                patch
                    .using_write_lock(Some(active_lock))
                    .stage_tiled_column_clone_sparse(
                        source,
                        &column.name,
                        &format!("Tiled{}", column.name),
                    )
            })
            .map_err(|error| MeasurementSetWriteError::Install {
                column: column.name.clone(),
                reason: error.to_string(),
            });
        match stage_res {
            Ok(staged) => staged_sparse_columns.push(staged),
            Err(error) => {
                for staged in staged_sparse_columns.iter_mut().rev() {
                    let _ = staged.rollback();
                }
                let _ = measurement_set.main_table_mut().resync_or_discard();
                return Err(error);
            }
        }
    }
    Ok(staged_sparse_columns)
}

impl Drop for MeasurementSetWriteSession<'_> {
    fn drop(&mut self) {
        match std::mem::replace(&mut self.state, MeasurementSetWriteSessionState::Finalized) {
            MeasurementSetWriteSessionState::Creation {
                output,
                sender,
                handle,
                scalar_writers,
                ..
            } => {
                drop(sender);
                let _ = handle.join();
                for path in visibility_temp_paths(&output) {
                    let _ = fs::remove_file(path);
                }
                drop(scalar_writers);
            }
            MeasurementSetWriteSessionState::VariableArrayCreation {
                writers,
                scalar_writers,
                ..
            } => {
                drop(writers);
                drop(scalar_writers);
            }
            MeasurementSetWriteSessionState::Mutation {
                mut staged_sparse_columns,
                mut column_file_caches,
                ..
            } => {
                column_file_caches.clear();
                for staged in staged_sparse_columns.iter_mut().rev() {
                    let _ = staged.rollback();
                }
                staged_sparse_columns.clear();
            }
            MeasurementSetWriteSessionState::Finalized => {}
        }
    }
}

fn configure_direct_patch<'a>(
    patch: casa_tables::TablePatch<'a>,
    guard: &'a TableWriteLock,
    tiled_column_buffer_bytes: usize,
) -> casa_tables::TablePatch<'a> {
    let patch = patch.using_write_lock(Some(guard));
    if tiled_column_buffer_bytes > 0 {
        patch.with_max_run_bytes(tiled_column_buffer_bytes)
    } else {
        patch
    }
}

fn push_fallback_arrays(
    fallback: &mut Vec<MeasurementSetMutationColumnBatch>,
    name: String,
    values: MeasurementSetMutationColumnValues,
) {
    let arrays = values
        .into_values()
        .into_iter()
        .map(|value| match value {
            Value::Array(array) => array,
            _ => unreachable!("packed array fallback produces array values"),
        })
        .collect();
    fallback.push(MeasurementSetMutationColumnBatch {
        name,
        values: MeasurementSetMutationColumnValues::Arrays(arrays),
    });
}

fn direct_patch_values(
    values: &MeasurementSetMutationColumnValues,
) -> Option<casa_tables::TiledColumnPatchValues<'_>> {
    Some(match values {
        MeasurementSetMutationColumnValues::Complex32Grid { cell_shape, values } => {
            casa_tables::TiledColumnPatchValues::Complex32Slice {
                cell_shape: *cell_shape,
                values,
            }
        }
        MeasurementSetMutationColumnValues::Complex32Constant {
            cell_shape, value, ..
        } => casa_tables::TiledColumnPatchValues::Complex32Constant {
            cell_shape: *cell_shape,
            value: *value,
        },
        MeasurementSetMutationColumnValues::Float32Grid { cell_shape, values } => {
            casa_tables::TiledColumnPatchValues::Float32Slice {
                cell_shape: *cell_shape,
                values,
            }
        }
        MeasurementSetMutationColumnValues::BoolGrid { cell_shape, values } => {
            casa_tables::TiledColumnPatchValues::BoolSlice {
                cell_shape: *cell_shape,
                values,
            }
        }
        MeasurementSetMutationColumnValues::BoolConstant {
            cell_shape, value, ..
        } => casa_tables::TiledColumnPatchValues::BoolConstant {
            cell_shape: *cell_shape,
            value: *value,
        },
        MeasurementSetMutationColumnValues::BoolRowConstants {
            cell_shape,
            row_values,
        } => casa_tables::TiledColumnPatchValues::BoolRowConstants {
            cell_shape: *cell_shape,
            row_values,
        },
        MeasurementSetMutationColumnValues::BoolPackedGrid {
            cell_shape,
            row_bytes,
            bytes,
        } => casa_tables::TiledColumnPatchValues::BoolPackedBits {
            cell_shape: *cell_shape,
            row_bytes: *row_bytes,
            bytes,
        },
        MeasurementSetMutationColumnValues::Float32Vec1D { cell_len, values } => {
            casa_tables::TiledColumnPatchValues::Float32Vec1DSlice {
                cell_len: *cell_len,
                values,
            }
        }
        MeasurementSetMutationColumnValues::Scalars(_)
        | MeasurementSetMutationColumnValues::Arrays(_)
        | MeasurementSetMutationColumnValues::Unchanged => return None,
    })
}

fn write_direct_tiled_mutation_columns(
    measurement_set: &mut MeasurementSet,
    guard: &mut TableWriteLock,
    row_indices: &[usize],
    columns: Vec<MeasurementSetMutationColumnBatch>,
    tiled_column_buffer_bytes: usize,
    column_file_caches: &mut HashMap<String, casa_tables::TiledPatchFileCache>,
) -> Result<Vec<MeasurementSetMutationColumnBatch>, MeasurementSetWriteError> {
    let mut direct_candidates = Vec::new();
    let mut fallback = Vec::new();
    for column in columns {
        match &column.values {
            MeasurementSetMutationColumnValues::Unchanged => continue,
            MeasurementSetMutationColumnValues::Scalars(_)
            | MeasurementSetMutationColumnValues::Arrays(_) => fallback.push(column),
            _ => direct_candidates.push(column),
        }
    }
    if direct_candidates.is_empty() {
        return Ok(fallback);
    }
    let specs: Vec<casa_tables::TiledColumnPatchSpec<'_>> = direct_candidates
        .iter()
        .map(|column| casa_tables::TiledColumnPatchSpec {
            column: column.name.as_str(),
            values: direct_patch_values(&column.values).expect("direct tiled column"),
        })
        .collect();
    guard.record_write();
    let applied = measurement_set
        .main_table_mut()
        .prepare_patch()
        .and_then(|patch| {
            configure_direct_patch(patch, &*guard, tiled_column_buffer_bytes)
                .patch_tiled_columns_batch(row_indices, &specs, column_file_caches)
        })
        .map_err(|error| MeasurementSetWriteError::Column(error.to_string()))?;
    if applied.len() != direct_candidates.len() {
        return Err(MeasurementSetWriteError::Column(format!(
            "direct tiled patch returned {} statuses for {} columns",
            applied.len(),
            direct_candidates.len()
        )));
    }
    for (column, was_applied) in direct_candidates.into_iter().zip(applied) {
        if !was_applied {
            push_fallback_arrays(&mut fallback, column.name, column.values);
        }
    }
    Ok(fallback)
}

fn write_fallback_mutation_columns(
    measurement_set: &mut MeasurementSet,
    guard: &mut TableWriteLock,
    row_indices: &[usize],
    fallback: Vec<MeasurementSetMutationColumnBatch>,
    allow_standard_rewrite: bool,
) -> Result<(), MeasurementSetWriteError> {
    let column_names: Vec<String> = fallback.iter().map(|col| col.name.clone()).collect();
    let column_refs: Vec<&str> = column_names.iter().map(String::as_str).collect();
    let result = (|| {
        for column in &fallback {
            if matches!(column.values, MeasurementSetMutationColumnValues::Arrays(_)) {
                measurement_set
                    .main_table_mut()
                    .reserve_array_cell_updates(&column.name, row_indices.len());
            }
        }
        let mut writer = measurement_set
            .main_table_mut()
            .row_accessor_mut()
            .prepare(&column_refs)
            .map_err(|error| MeasurementSetWriteError::Column(error.to_string()))?;
        for column in fallback {
            let slot = writer.column_index(&column.name).ok_or_else(|| {
                MeasurementSetWriteError::Column(format!(
                    "prepared mutation slot missing for {}",
                    column.name
                ))
            })?;
            match column.values {
                MeasurementSetMutationColumnValues::Scalars(values) => {
                    for (&row, value) in row_indices.iter().zip(values) {
                        writer
                            .seek(row)
                            .and_then(|()| writer.set_value_at(slot, Value::Scalar(value)))
                            .map_err(|error| MeasurementSetWriteError::Column(error.to_string()))?;
                    }
                }
                MeasurementSetMutationColumnValues::Arrays(values) => {
                    for (&row, value) in row_indices.iter().zip(values) {
                        writer
                            .seek(row)
                            .and_then(|()| writer.set_value_at(slot, Value::Array(value)))
                            .map_err(|error| MeasurementSetWriteError::Column(error.to_string()))?;
                    }
                }
                MeasurementSetMutationColumnValues::Complex32Grid { .. }
                | MeasurementSetMutationColumnValues::Complex32Constant { .. }
                | MeasurementSetMutationColumnValues::Float32Grid { .. }
                | MeasurementSetMutationColumnValues::BoolGrid { .. }
                | MeasurementSetMutationColumnValues::BoolConstant { .. }
                | MeasurementSetMutationColumnValues::BoolRowConstants { .. }
                | MeasurementSetMutationColumnValues::BoolPackedGrid { .. }
                | MeasurementSetMutationColumnValues::Float32Vec1D { .. }
                | MeasurementSetMutationColumnValues::Unchanged => {
                    unreachable!("direct packed tiled columns already resolved")
                }
            }
        }
        writer
            .flush()
            .map_err(|error| MeasurementSetWriteError::Column(error.to_string()))?;
        drop(writer);
        guard.record_write();
        let mut writer = measurement_set
            .main_table_mut()
            .prepare_patch()
            .map_err(|error| MeasurementSetWriteError::Column(error.to_string()))?
            .using_write_lock(Some(&*guard));
        let saved = if allow_standard_rewrite {
            writer.save_selected_rows(&column_refs, row_indices)
        } else {
            writer.save_selected_rows_without_standard_rewrite(&column_refs, row_indices)
        };
        saved.map_err(|error| MeasurementSetWriteError::Column(error.to_string()))
    })();
    measurement_set
        .main_table_mut()
        .discard_persisted_cell_updates(&column_refs, row_indices);
    result
}
