// SPDX-License-Identifier: LGPL-3.0-or-later
//! A creation session's scalar column writers.
//!
//! A producer resolves each column once ([`MeasurementSetWriteSession::scalar_column`])
//! and appends whole runs of cells per batch
//! ([`MeasurementSetWriteSession::push_scalar_column`],
//! [`MeasurementSetWriteSession::push_repeated_scalar`]). Pushing one cell
//! at a time by column name ([`MeasurementSetWriteSession::push_scalar_row`])
//! stays for callers that produce row by row, at the price of a name lookup
//! and a validation per cell.

use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Instant;

use casa_core::ScalarValue;
use casa_tables::{ColumnOverrides, StreamedScalarValues, StreamingScalarColumnWriter};

use super::{
    MeasurementSetColumnWriteTelemetry, MeasurementSetScalarColumnPlan, MeasurementSetWriteError,
    MeasurementSetWriteSession, MeasurementSetWriteSessionState, MeasurementSetWriteTelemetry,
};

/// A scalar column of a creation session, resolved once by name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScalarColumnId(usize);

/// The scalar column writers of one creation session, in plan order.
#[derive(Default)]
pub(super) struct ScalarWriters {
    writers: Vec<Option<StreamingScalarColumnWriter>>,
    paths: Vec<Option<PathBuf>>,
    index: HashMap<String, usize>,
}

impl ScalarWriters {
    /// One temporary construction source per planned column in `output`.
    pub(super) fn create(
        output: &Path,
        row_count: usize,
        columns: &[MeasurementSetScalarColumnPlan],
    ) -> Result<Self, MeasurementSetWriteError> {
        let mut writers = Self::default();
        for column in columns {
            let path = output.join(format!(".casa-rs.{}.scalar.tmp", column.name));
            let writer =
                StreamingScalarColumnWriter::create(path.clone(), row_count, column.value_type)
                    .map_err(|error| MeasurementSetWriteError::Column(error.to_string()))?;
            writers
                .index
                .insert(column.name.clone(), writers.writers.len());
            writers.writers.push(Some(writer));
            writers.paths.push(Some(path));
        }
        Ok(writers)
    }

    /// Whether every writer has been taken for finalization.
    pub(super) fn is_empty(&self) -> bool {
        self.writers.iter().all(Option::is_none)
    }

    /// Take a column's writer to finish it, disarming its drop cleanup.
    pub(super) fn take(&mut self, column: &str) -> Option<(StreamingScalarColumnWriter, PathBuf)> {
        let index = *self.index.get(column)?;
        let writer = self.writers[index].take()?;
        let path = self.paths[index].take()?;
        Some((writer, path))
    }

    fn id(&self, column: &str) -> Result<ScalarColumnId, MeasurementSetWriteError> {
        self.index
            .get(column)
            .map(|&index| ScalarColumnId(index))
            .ok_or_else(|| {
                MeasurementSetWriteError::InvalidPlan(format!(
                    "column {column} is not owned by this scalar creation session"
                ))
            })
    }

    fn writer_mut(
        &mut self,
        column: ScalarColumnId,
    ) -> Result<&mut StreamingScalarColumnWriter, MeasurementSetWriteError> {
        self.writers
            .get_mut(column.0)
            .and_then(Option::as_mut)
            .ok_or_else(|| {
                MeasurementSetWriteError::InvalidPlan(
                    "scalar column is not open in this creation session".to_string(),
                )
            })
    }
}

impl Drop for ScalarWriters {
    fn drop(&mut self) {
        self.writers.clear();
        for path in self.paths.drain(..).flatten() {
            let _ = fs::remove_file(path);
        }
    }
}

/// Finished temporary scalar construction files awaiting save and cleanup.
pub(super) struct ScalarColumnFinalization {
    pub(super) overrides: ColumnOverrides,
    pub(super) paths: Vec<PathBuf>,
    pub(super) telemetry: Vec<MeasurementSetColumnWriteTelemetry>,
    pub(super) bytes_written: usize,
}

impl ScalarColumnFinalization {
    pub(super) fn empty(overrides: ColumnOverrides) -> Self {
        Self {
            overrides,
            paths: Vec::new(),
            telemetry: Vec::new(),
            bytes_written: 0,
        }
    }
}

impl Drop for ScalarColumnFinalization {
    fn drop(&mut self) {
        for path in self.paths.drain(..) {
            let _ = fs::remove_file(path);
        }
    }
}

pub(super) fn complete_scalar_finalization(
    mut telemetry: MeasurementSetWriteTelemetry,
    mut scalar_columns: ScalarColumnFinalization,
    scalar_finalize_seconds: f64,
    save_seconds: f64,
) -> Result<MeasurementSetWriteTelemetry, MeasurementSetWriteError> {
    telemetry.bytes_written = telemetry
        .bytes_written
        .checked_add(scalar_columns.bytes_written)
        .ok_or(MeasurementSetWriteError::ByteOverflow)?;
    telemetry.columns.append(&mut scalar_columns.telemetry);
    telemetry.write_seconds += save_seconds;
    telemetry.finalize_seconds += scalar_finalize_seconds + save_seconds;
    telemetry.producer_seconds =
        (telemetry.producer_seconds - scalar_finalize_seconds - save_seconds).max(0.0);
    let cleanup_started = Instant::now();
    let mut first_error = None;
    for path in scalar_columns.paths.drain(..) {
        if let Err(error) = fs::remove_file(&path)
            && first_error.is_none()
        {
            first_error = Some(MeasurementSetWriteError::Column(format!(
                "remove scalar construction file {}: {error}",
                path.display()
            )));
        }
    }
    if let Some(error) = first_error {
        return Err(error);
    }
    telemetry.finalize_seconds += cleanup_started.elapsed().as_secs_f64();
    Ok(telemetry)
}

fn column_error(error: casa_tables::TableError) -> MeasurementSetWriteError {
    MeasurementSetWriteError::Column(error.to_string())
}

impl MeasurementSetWriteSession<'_> {
    /// Resolve a scalar column of this creation session, once, for the
    /// columnar pushes.
    ///
    /// # Errors
    ///
    /// A mutation session, or a column the plan does not create.
    pub fn scalar_column(&self, column: &str) -> Result<ScalarColumnId, MeasurementSetWriteError> {
        match &self.state {
            MeasurementSetWriteSessionState::Creation { scalar_writers, .. }
            | MeasurementSetWriteSessionState::VariableArrayCreation { scalar_writers, .. } => {
                scalar_writers.id(column)
            }
            MeasurementSetWriteSessionState::Mutation { .. }
            | MeasurementSetWriteSessionState::Finalized => Err(not_creation()),
        }
    }

    /// Append a run of defined cells to one scalar column, in output row
    /// order.
    ///
    /// # Errors
    ///
    /// Values of another type than the column's, more rows than planned, or
    /// a write failure.
    pub fn push_scalar_column(
        &mut self,
        column: ScalarColumnId,
        values: StreamedScalarValues<'_>,
    ) -> Result<(), MeasurementSetWriteError> {
        self.scalar_writers_mut()?
            .writer_mut(column)?
            .push_values(values)
            .map_err(column_error)
    }

    /// Append `count` copies of one cell (`None` for undefined cells) to a
    /// scalar column, as for a column that is constant over a batch.
    ///
    /// # Errors
    ///
    /// A value of another type than the column's, more rows than planned, or
    /// a write failure.
    pub fn push_repeated_scalar(
        &mut self,
        column: ScalarColumnId,
        value: Option<ScalarValue>,
        count: usize,
    ) -> Result<(), MeasurementSetWriteError> {
        self.scalar_writers_mut()?
            .writer_mut(column)?
            .push_repeated(value, count)
            .map_err(column_error)
    }

    /// Append one fixed-width scalar cell in output row order.
    #[doc(hidden)]
    pub fn push_scalar_row(
        &mut self,
        column: &str,
        value: Option<ScalarValue>,
    ) -> Result<(), MeasurementSetWriteError> {
        let writers = self.scalar_writers_mut()?;
        let id = writers.id(column)?;
        writers.writer_mut(id)?.push(value).map_err(column_error)
    }

    fn scalar_writers_mut(&mut self) -> Result<&mut ScalarWriters, MeasurementSetWriteError> {
        match &mut self.state {
            MeasurementSetWriteSessionState::Creation { scalar_writers, .. }
            | MeasurementSetWriteSessionState::VariableArrayCreation { scalar_writers, .. } => {
                Ok(scalar_writers)
            }
            MeasurementSetWriteSessionState::Mutation { .. }
            | MeasurementSetWriteSessionState::Finalized => Err(not_creation()),
        }
    }
}

fn not_creation() -> MeasurementSetWriteError {
    MeasurementSetWriteError::InvalidPlan("scalar cells require a creation session".to_string())
}

#[cfg(test)]
mod review_tests {
    use casa_tables::StreamedScalarType;

    use super::*;

    #[test]
    fn scalar_writers_drop_and_partial_create_clean_up_temp_files() {
        let dir = tempfile::tempdir().expect("tempdir");
        let cols = vec![
            MeasurementSetScalarColumnPlan {
                name: "TIME".to_string(),
                value_type: StreamedScalarType::Float64,
            },
            MeasurementSetScalarColumnPlan {
                name: "FLAG_ROW".to_string(),
                value_type: StreamedScalarType::Bool,
            },
        ];
        {
            let _writers = ScalarWriters::create(dir.path(), 4, &cols).expect("create");
            assert!(dir.path().join(".casa-rs.TIME.scalar.tmp").exists());
            assert!(dir.path().join(".casa-rs.FLAG_ROW.scalar.tmp").exists());
        }
        assert!(!dir.path().join(".casa-rs.TIME.scalar.tmp").exists());
        assert!(!dir.path().join(".casa-rs.FLAG_ROW.scalar.tmp").exists());

        // Partial create failure (duplicate second column collides with create_new) cleans up first.
        let dup = vec![cols[0].clone(), cols[0].clone()];
        assert!(ScalarWriters::create(dir.path(), 4, &dup).is_err());
        assert!(!dir.path().join(".casa-rs.TIME.scalar.tmp").exists());

        // Retry in same directory succeeds cleanly.
        let _retry = ScalarWriters::create(dir.path(), 4, &cols).expect("retry create");
    }

    #[test]
    fn scalar_finalization_drop_and_complete_remove_all_temp_files() {
        let dir = tempfile::tempdir().expect("tempdir");
        let p0 = dir.path().join(".casa-rs.A.scalar.tmp");
        let p1 = dir.path().join(".casa-rs.B.scalar.tmp");
        fs::write(&p0, b"a").expect("write a");
        fs::write(&p1, b"b").expect("write b");
        {
            let mut fin = ScalarColumnFinalization::empty(ColumnOverrides::default());
            fin.paths.extend([p0.clone(), p1.clone()]);
        }
        assert!(!p0.exists());
        assert!(!p1.exists());

        // complete_scalar_finalization removes later files even when an earlier file is missing.
        let missing = dir.path().join(".casa-rs.MISSING.scalar.tmp");
        fs::write(&p1, b"b").expect("write b");
        let mut fin = ScalarColumnFinalization::empty(ColumnOverrides::default());
        fin.paths.extend([missing, p1.clone()]);
        assert!(
            complete_scalar_finalization(MeasurementSetWriteTelemetry::default(), fin, 0.0, 0.0)
                .is_err()
        );
        assert!(!p1.exists(), "later temp file must still be removed");
    }

    fn create_test_ms_4x2x4(dir: &Path, name: &str) -> PathBuf {
        use crate::MeasurementSetBuilder;
        use crate::write_session::{
            MeasurementSetCreateTarget, MeasurementSetWritePlan, MeasurementSetWriteResources,
            VisibilityColumns,
        };

        let path = dir.join(name);
        let plan = MeasurementSetWritePlan::visibility_creation(
            4,
            2,
            4,
            "VLA",
            MeasurementSetWriteResources {
                available_bytes: 32 * 1024 * 1024,
                maximum_live_batches: 2,
                tiled_column_buffer_bytes: 4096,
            },
        )
        .expect("plan");
        let target = MeasurementSetCreateTarget::prepare(&path, false).expect("target");
        let mut ms = crate::MeasurementSet::create(
            target.staging_path(),
            MeasurementSetBuilder::new()
                .with_main_column(crate::schema::main_table::OptionalMainColumn::Data),
        )
        .expect("ms");
        fs::create_dir_all(target.staging_path()).expect("staging dir");
        let mut session =
            MeasurementSetWriteSession::start(target.staging_path(), plan).expect("start");
        for (column, value) in [
            ("ANTENNA1", ScalarValue::Int32(0)),
            ("ANTENNA2", ScalarValue::Int32(1)),
            ("ARRAY_ID", ScalarValue::Int32(0)),
            ("DATA_DESC_ID", ScalarValue::Int32(0)),
            ("EXPOSURE", ScalarValue::Float64(1.0)),
            ("FEED1", ScalarValue::Int32(0)),
            ("FEED2", ScalarValue::Int32(0)),
            ("FIELD_ID", ScalarValue::Int32(0)),
            ("FLAG_ROW", ScalarValue::Bool(false)),
            ("INTERVAL", ScalarValue::Float64(1.0)),
            ("OBSERVATION_ID", ScalarValue::Int32(0)),
            ("PROCESSOR_ID", ScalarValue::Int32(0)),
            ("SCAN_NUMBER", ScalarValue::Int32(1)),
            ("STATE_ID", ScalarValue::Int32(0)),
            ("TIME", ScalarValue::Float64(10.0)),
            ("TIME_CENTROID", ScalarValue::Float64(10.0)),
        ] {
            let id = session.scalar_column(column).expect("scalar");
            session
                .push_repeated_scalar(id, Some(value), 4)
                .expect("push scalar");
        }
        session
            .send_visibility_columns(VisibilityColumns {
                data: (0..32)
                    .map(|i| num_complex::Complex32::new(i as f32, -(i as f32)))
                    .collect(),
                flag_row: vec![false; 4],
                uvw: vec![[0.0; 3]; 4],
                ..VisibilityColumns::default()
            })
            .expect("send");
        let mut overrides = ColumnOverrides::for_row_count(4);
        for column in ["DATA", "FLAG", "FLAG_CATEGORY", "UVW", "WEIGHT", "SIGMA"] {
            overrides.insert_deferred(column);
        }
        session.save_and_finish(&mut ms, &overrides).expect("save");
        target.commit().expect("commit");
        path
    }

    fn add_optional_main_col(
        ms: &mut crate::MeasurementSet,
        opt: crate::schema::main_table::OptionalMainColumn,
    ) {
        let def = *opt.column_def();
        let schema = crate::build_table_schema(&[def]).expect("schema");
        let col = schema.column(def.name).expect("col").clone();
        ms.main_table_mut().add_column(col, None).expect("add col");
    }

    #[test]
    fn mixed_sparse_and_non_sparse_create_columns_have_distinct_seq_nrs_and_valid_data() {
        use std::collections::HashSet;
        use std::sync::Arc;

        use casa_core::ArrayValue;
        use num_complex::Complex32;

        use crate::schema::main_table::OptionalMainColumn;
        use crate::write_session::{
            MeasurementSetColumnStorage, MeasurementSetColumnWriteMode,
            MeasurementSetMutationBatch, MeasurementSetMutationColumnBatch,
            MeasurementSetMutationColumnValues, MeasurementSetWriteColumnPlan,
            MeasurementSetWritePlan, MeasurementSetWriteResources,
        };

        let dir = tempfile::tempdir().expect("tempdir");
        let ms_path = create_test_ms_4x2x4(dir.path(), "mixed_create.ms");
        let mut ms = crate::MeasurementSet::open(&ms_path).expect("open");
        add_optional_main_col(&mut ms, OptionalMainColumn::CorrectedData);
        add_optional_main_col(&mut ms, OptionalMainColumn::WeightSpectrum);

        // Sparse-staged CORRECTED_DATA precedes non-sparse WEIGHT_SPECTRUM in plan order!
        // Previously this collided on dm_seq_nr and overwrote table.f{seq_nr}.
        let plan = MeasurementSetWritePlan::selected_row_mutation(
            vec![0, 1, 2, 3],
            vec![
                MeasurementSetWriteColumnPlan {
                    name: "CORRECTED_DATA".to_string(),
                    bytes_per_row: 64,
                    mode: MeasurementSetColumnWriteMode::Create,
                    storage_manager: MeasurementSetColumnStorage::TiledShape,
                    tile_shape: None,
                    create_source_column: Some("DATA".to_string()),
                },
                MeasurementSetWriteColumnPlan {
                    name: "WEIGHT_SPECTRUM".to_string(),
                    bytes_per_row: 32,
                    mode: MeasurementSetColumnWriteMode::Create,
                    storage_manager: MeasurementSetColumnStorage::TiledShape,
                    tile_shape: Some(vec![2, 4, 4]),
                    create_source_column: None,
                },
            ],
            MeasurementSetWriteResources {
                available_bytes: 16 * 1024 * 1024,
                maximum_live_batches: 2,
                tiled_column_buffer_bytes: 4096,
            },
        )
        .expect("plan")
        .with_skip_create_source_copy(true);

        let expected_corr: Vec<Complex32> = (0..32)
            .map(|i| Complex32::new(100.0 + i as f32, -(i as f32)))
            .collect();
        let expected_ws: Vec<f32> = (0..32).map(|i| 1.0 + i as f32 * 0.25).collect();

        MeasurementSetWriteSession::mutate_selected_rows(
            &mut ms,
            plan,
            None,
            |e| e,
            |session, ms| {
                session.write_mutation_batch(
                    ms,
                    MeasurementSetMutationBatch {
                        row_indices: vec![0, 1, 2, 3],
                        columns: vec![
                            MeasurementSetMutationColumnBatch {
                                name: "CORRECTED_DATA".to_string(),
                                values: MeasurementSetMutationColumnValues::Complex32Grid {
                                    cell_shape: [2, 4],
                                    values: Arc::new(expected_corr.clone()),
                                },
                            },
                            MeasurementSetMutationColumnBatch {
                                name: "WEIGHT_SPECTRUM".to_string(),
                                values: MeasurementSetMutationColumnValues::Float32Grid {
                                    cell_shape: [2, 4],
                                    values: Arc::new(expected_ws.clone()),
                                },
                            },
                        ],
                    },
                )
            },
        )
        .expect("mixed sparse + non-sparse create must succeed");

        let reopened = crate::MeasurementSet::open(&ms_path).expect("reopen");
        let seqs: Vec<u32> = reopened
            .main_table()
            .data_manager_info()
            .iter()
            .map(|dm| dm.seq_nr)
            .collect();
        let unique_seqs: HashSet<u32> = seqs.iter().copied().collect();
        assert_eq!(
            seqs.len(),
            unique_seqs.len(),
            "all data managers must have strictly distinct seq_nr: {seqs:?}"
        );

        let ArrayValue::Complex32(corr) = reopened
            .main_table()
            .column_accessor("CORRECTED_DATA")
            .unwrap()
            .packed_2d_cells_uncached(&[0, 1, 2, 3])
            .unwrap()
            .unwrap()
        else {
            panic!("expected Complex32");
        };
        assert_eq!(
            corr.as_slice_memory_order().unwrap(),
            expected_corr.as_slice()
        );

        let ArrayValue::Float32(ws) = reopened
            .main_table()
            .column_accessor("WEIGHT_SPECTRUM")
            .unwrap()
            .packed_2d_cells_uncached(&[0, 1, 2, 3])
            .unwrap()
            .unwrap()
        else {
            panic!("expected Float32");
        };
        assert_eq!(ws.as_slice_memory_order().unwrap(), expected_ws.as_slice());
    }

    #[test]
    fn creation_session_drop_and_finish_errors_clean_all_temp_files() {
        use crate::write_session::{MeasurementSetWritePlan, MeasurementSetWriteResources};

        let dir = tempfile::tempdir().expect("tempdir");
        let plan = MeasurementSetWritePlan::visibility_creation(
            4,
            2,
            4,
            "VLA",
            MeasurementSetWriteResources {
                available_bytes: 32 * 1024 * 1024,
                maximum_live_batches: 2,
                tiled_column_buffer_bytes: 4096,
            },
        )
        .expect("plan");

        // Dropping an unfinalized visibility creation session joins the writer thread and removes all .tmp files.
        {
            let _session = MeasurementSetWriteSession::start(dir.path(), plan.clone())
                .expect("start creation");
            assert!(dir.path().join(".casa-rs.DATA.table.f.tmp").exists());
            assert!(dir.path().join(".casa-rs.TIME.scalar.tmp").exists());
        }
        let leftover: Vec<_> = fs::read_dir(dir.path())
            .expect("read_dir")
            .filter_map(|e| e.ok())
            .collect();
        assert!(
            leftover.is_empty(),
            "aborted creation session leaked files: {leftover:?}"
        );

        // Calling finish() directly while scalar writers are still open must fail AND clean up all temp files.
        let ms_path = create_test_ms_4x2x4(dir.path(), "dummy.ms");
        let ms = crate::MeasurementSet::open(&ms_path).expect("open");
        let stage_dir = dir.path().join("stage_err");
        fs::create_dir(&stage_dir).expect("mkdir");
        let session = MeasurementSetWriteSession::start(&stage_dir, plan).expect("start");
        assert!(session.finish(ms.main_table()).is_err());
        let leftover_stage: Vec<_> = fs::read_dir(&stage_dir)
            .expect("read_dir")
            .filter_map(|e| e.ok())
            .collect();
        assert!(
            leftover_stage.is_empty(),
            "failed finish() leaked files: {leftover_stage:?}"
        );
    }

    #[test]
    fn mutation_guards_reject_save_and_finish_missing_replace_and_clean_fallback_errors() {
        use crate::schema::main_table::OptionalMainColumn;
        use crate::write_session::{
            MeasurementSetColumnStorage, MeasurementSetColumnWriteMode,
            MeasurementSetMutationBatch, MeasurementSetMutationColumnBatch,
            MeasurementSetMutationColumnValues, MeasurementSetWriteColumnPlan,
            MeasurementSetWritePlan, MeasurementSetWriteResources,
        };

        let dir = tempfile::tempdir().expect("tempdir");
        let ms_path = create_test_ms_4x2x4(dir.path(), "guards.ms");
        let mut ms = crate::MeasurementSet::open(&ms_path).expect("open");

        // F9: Missing Replace column fails BEFORE acquiring lock or installing Create column.
        add_optional_main_col(&mut ms, OptionalMainColumn::CorrectedData);
        let missing_replace_plan = MeasurementSetWritePlan::selected_row_mutation(
            vec![0],
            vec![
                MeasurementSetWriteColumnPlan {
                    name: "CORRECTED_DATA".to_string(),
                    bytes_per_row: 64,
                    mode: MeasurementSetColumnWriteMode::Create,
                    storage_manager: MeasurementSetColumnStorage::TiledShape,
                    tile_shape: None,
                    create_source_column: Some("DATA".to_string()),
                },
                MeasurementSetWriteColumnPlan {
                    name: "NO_SUCH_COLUMN".to_string(),
                    bytes_per_row: 8,
                    mode: MeasurementSetColumnWriteMode::Replace,
                    storage_manager: MeasurementSetColumnStorage::Persisted,
                    tile_shape: None,
                    create_source_column: None,
                },
            ],
            MeasurementSetWriteResources {
                available_bytes: 16 * 1024 * 1024,
                maximum_live_batches: 2,
                tiled_column_buffer_bytes: 4096,
            },
        )
        .expect("plan");
        assert!(
            MeasurementSetWriteSession::start_selected_row_mutation(&mut ms, missing_replace_plan)
                .is_err()
        );
        let reopened = crate::MeasurementSet::open(&ms_path).expect("reopen");
        assert!(
            !reopened
                .main_table()
                .schema()
                .expect("schema")
                .contains_column("CORRECTED_DATA"),
            "Create column must not be published when a Replace column is missing"
        );

        // F7: save_and_finish on a Mutation session must fail immediately without touching disk.
        let mut ms = crate::MeasurementSet::open(&ms_path).expect("reopen");
        let flag_row_plan = MeasurementSetWritePlan::selected_row_mutation(
            vec![0],
            vec![MeasurementSetWriteColumnPlan {
                name: "FLAG_ROW".to_string(),
                bytes_per_row: 1,
                mode: MeasurementSetColumnWriteMode::Replace,
                storage_manager: MeasurementSetColumnStorage::Persisted,
                tile_shape: None,
                create_source_column: None,
            }],
            MeasurementSetWriteResources {
                available_bytes: 16 * 1024 * 1024,
                maximum_live_batches: 2,
                tiled_column_buffer_bytes: 0,
            },
        )
        .expect("flag_row plan");
        let session =
            MeasurementSetWriteSession::start_selected_row_mutation(&mut ms, flag_row_plan.clone())
                .expect("start");
        let mut other_ms = crate::MeasurementSet::open(&ms_path).expect("open other");
        let err = session
            .save_and_finish(&mut other_ms, &ColumnOverrides::default())
            .expect_err("save_and_finish must reject Mutation session");
        assert!(
            err.to_string().contains("creation session"),
            "unexpected error: {err}"
        );

        // F8: Failed fallback mutation mid-batch (row 0 flushed to pending cache, row 1 type error)
        // must discard row 0's unpersisted pending cell update from Table.
        let two_row_flag_plan = MeasurementSetWritePlan::selected_row_mutation(
            vec![0, 1],
            vec![MeasurementSetWriteColumnPlan {
                name: "FLAG_ROW".to_string(),
                bytes_per_row: 8,
                mode: MeasurementSetColumnWriteMode::Replace,
                storage_manager: MeasurementSetColumnStorage::Persisted,
                tile_shape: None,
                create_source_column: None,
            }],
            MeasurementSetWriteResources {
                available_bytes: 16 * 1024 * 1024,
                maximum_live_batches: 2,
                tiled_column_buffer_bytes: 0,
            },
        )
        .expect("two-row plan");
        let mut session =
            MeasurementSetWriteSession::start_selected_row_mutation(&mut ms, two_row_flag_plan)
                .expect("start two-row");
        let err = session
            .write_mutation_batch(
                &mut ms,
                MeasurementSetMutationBatch {
                    row_indices: vec![0, 1],
                    columns: vec![MeasurementSetMutationColumnBatch {
                        name: "FLAG_ROW".to_string(),
                        values: MeasurementSetMutationColumnValues::Scalars(vec![
                            ScalarValue::Bool(true),
                            ScalarValue::Int32(99),
                        ]),
                    }],
                },
            )
            .expect_err("type mismatch on row 1 must fail fallback write");
        assert!(err.to_string().contains("column write failed"), "{err}");
        drop(session);
        assert_eq!(
            ms.main_table()
                .column_accessor("FLAG_ROW")
                .expect("FLAG_ROW accessor")
                .scalar_cells_owned_for_rows(&[0])
                .expect("read FLAG_ROW"),
            vec![Some(ScalarValue::Bool(false))],
            "failed fallback write must not leave dirty pending cell update in Table"
        );

        // F12: Unchanged-only mutation batch succeeds without writing disk.
        let telemetry = MeasurementSetWriteSession::mutate_selected_rows(
            &mut ms,
            flag_row_plan,
            None,
            |e| e,
            |session, ms| {
                session.write_mutation_batch(
                    ms,
                    MeasurementSetMutationBatch {
                        row_indices: vec![0],
                        columns: vec![MeasurementSetMutationColumnBatch {
                            name: "FLAG_ROW".to_string(),
                            values: MeasurementSetMutationColumnValues::Unchanged,
                        }],
                    },
                )
            },
        )
        .expect("unchanged batch")
        .1;
        assert_eq!(telemetry.bytes_written, 0);
        assert_eq!(telemetry.rows_written, 1);
    }

    #[test]
    fn mutation_values_reject_overflowing_packed_bools_and_into_values_never_panics() {
        use std::sync::Arc;

        use crate::write_session::MeasurementSetMutationColumnValues;

        let overflow_packed = MeasurementSetMutationColumnValues::BoolPackedGrid {
            cell_shape: [usize::MAX, 2],
            row_bytes: usize::MAX.div_ceil(8),
            bytes: Arc::new(Vec::new()),
        };
        assert!(overflow_packed.validate_shape("FLAG", 0).is_err());
        assert!(overflow_packed.into_values().is_empty());

        let zero_row_bytes = MeasurementSetMutationColumnValues::BoolPackedGrid {
            cell_shape: [2, 4],
            row_bytes: 0,
            bytes: Arc::new(vec![0u8; 4]),
        };
        assert!(zero_row_bytes.validate_shape("FLAG", 1).is_err());
        assert!(zero_row_bytes.into_values().is_empty());

        let truncated_row_bytes = MeasurementSetMutationColumnValues::BoolPackedGrid {
            cell_shape: [2, 8],
            row_bytes: 1, // needs 2 bytes for 16 bits
            bytes: Arc::new(vec![0u8; 1]),
        };
        assert!(truncated_row_bytes.validate_shape("FLAG", 1).is_err());
        assert!(truncated_row_bytes.into_values().is_empty());

        let overflow_const = MeasurementSetMutationColumnValues::BoolConstant {
            cell_shape: [usize::MAX, 2],
            value: true,
            row_count: 1,
        };
        assert!(overflow_const.validate_shape("FLAG", 1).is_err());
        assert!(overflow_const.into_values().is_empty());
    }
}
