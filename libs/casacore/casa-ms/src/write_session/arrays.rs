// SPDX-License-Identifier: LGPL-3.0-or-later
//! A creation session's variable-shape tiled array column writers.
//!
//! A producer resolves each column once ([`MeasurementSetWriteSession::array_column`])
//! and appends whole homogeneous-shape runs per batch
//! ([`MeasurementSetWriteSession::push_bool_rows`],
//! [`MeasurementSetWriteSession::push_f32_rows`],
//! [`MeasurementSetWriteSession::push_f64_rows`],
//! [`MeasurementSetWriteSession::push_complex32_rows`],
//! [`MeasurementSetWriteSession::push_undefined_rows`]). Pushing one cell
//! at a time by column name remains for row-wise callers.

use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};

use casa_tables::streamed_tiled::StreamingTiledShapeWriter;
use num_complex::Complex32;

use super::{
    MeasurementSetWriteError, MeasurementSetWritePlan, MeasurementSetWriteSession,
    MeasurementSetWriteSessionState, TempFilesGuard,
};

/// An array column of a variable-array creation session, resolved once by name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ArrayColumnId(usize);

/// The variable-shape tiled array column writers of one creation session, in plan order.
#[derive(Default)]
pub(super) struct ArrayWriters {
    writers: Vec<Option<StreamingTiledShapeWriter>>,
    temp_paths: Vec<Vec<PathBuf>>,
    index: HashMap<String, usize>,
}

fn cube_temp_paths(base: &Path, cube_count: usize) -> Vec<PathBuf> {
    (0..cube_count)
        .map(|cube_index| {
            let mut path = base.as_os_str().to_os_string();
            path.push(format!(".cube{cube_index}"));
            PathBuf::from(path)
        })
        .collect()
}

impl ArrayWriters {
    /// One streamed tiled-shape writer per planned array column in `output`.
    pub(super) fn create(
        output: &Path,
        plan: &MeasurementSetWritePlan,
    ) -> Result<Self, MeasurementSetWriteError> {
        let mut writers = Self {
            writers: Vec::with_capacity(plan.array_columns.len()),
            temp_paths: Vec::with_capacity(plan.array_columns.len()),
            index: HashMap::with_capacity(plan.array_columns.len()),
        };
        for column in &plan.array_columns {
            let base = output.join(format!(".casa-rs.{}.table.f.tmp", column.name));
            let mut guard = TempFilesGuard::new(cube_temp_paths(&base, column.shapes.len()));
            let mut writer = StreamingTiledShapeWriter::create(
                base,
                column.value_type,
                column.layouts(),
                plan.array_column_memory_budget_bytes,
                false,
            )
            .map_err(|error| MeasurementSetWriteError::Column(error.to_string()))?;
            if let Some(default) = plan
                .columns
                .iter()
                .find(|entry| entry.name == column.name)
                .and_then(|entry| entry.tile_shape.as_ref())
                && let Err(error) = writer.set_default_tile_shape(default.clone())
            {
                drop(writer);
                return Err(MeasurementSetWriteError::Column(error.to_string()));
            }
            writers
                .index
                .insert(column.name.clone(), writers.writers.len());
            writers.writers.push(Some(writer));
            writers.temp_paths.push(guard.take_paths());
        }
        Ok(writers)
    }

    /// Take a column's writer and its temporary cube file paths to finish it.
    pub(super) fn take(
        &mut self,
        column: &str,
    ) -> Option<(StreamingTiledShapeWriter, Vec<PathBuf>)> {
        let index = *self.index.get(column)?;
        let writer = self.writers[index].take()?;
        let paths = std::mem::take(&mut self.temp_paths[index]);
        Some((writer, paths))
    }

    pub(super) fn id(&self, column: &str) -> Result<ArrayColumnId, MeasurementSetWriteError> {
        self.index
            .get(column)
            .map(|&index| ArrayColumnId(index))
            .ok_or_else(|| {
                MeasurementSetWriteError::InvalidPlan(format!(
                    "column {column} is not owned by this variable-array session"
                ))
            })
    }

    pub(super) fn writer_mut(
        &mut self,
        column: ArrayColumnId,
    ) -> Result<&mut StreamingTiledShapeWriter, MeasurementSetWriteError> {
        self.writers
            .get_mut(column.0)
            .and_then(Option::as_mut)
            .ok_or_else(|| {
                MeasurementSetWriteError::InvalidPlan(
                    "array column is not open in this variable-array session".to_string(),
                )
            })
    }
}

impl Drop for ArrayWriters {
    fn drop(&mut self) {
        self.writers.clear();
        for paths in self.temp_paths.drain(..) {
            for path in paths {
                let _ = fs::remove_file(path);
            }
        }
    }
}

fn column_error(error: casa_tables::StorageError) -> MeasurementSetWriteError {
    MeasurementSetWriteError::Column(error.to_string())
}

impl MeasurementSetWriteSession<'_> {
    /// Resolve a variable-array column of this creation session, once, for batched pushes.
    ///
    /// # Errors
    ///
    /// Returns an error if the session is not a variable-array creation session
    /// or `column` is absent from the plan.
    pub fn array_column(&self, column: &str) -> Result<ArrayColumnId, MeasurementSetWriteError> {
        let MeasurementSetWriteSessionState::VariableArrayCreation { writers, .. } = &self.state
        else {
            return Err(not_variable_array());
        };
        writers.id(column)
    }

    /// Append `row_count` boolean array cells packed `[row][cell...]` in casacore axis order.
    ///
    /// # Errors
    ///
    /// Returns an error on wrong type, undeclared cell shape, row overflow, or I/O failure.
    pub fn push_bool_rows(
        &mut self,
        column: ArrayColumnId,
        cell_shape: &[usize],
        row_count: usize,
        values: &[bool],
    ) -> Result<(), MeasurementSetWriteError> {
        self.array_writers_mut()?
            .writer_mut(column)?
            .push_bool_rows(cell_shape, row_count, values)
            .map_err(column_error)
    }

    /// Append `row_count` float32 array cells packed `[row][cell...]` in casacore axis order.
    ///
    /// # Errors
    ///
    /// Returns an error on wrong type, undeclared cell shape, row overflow, or I/O failure.
    pub fn push_f32_rows(
        &mut self,
        column: ArrayColumnId,
        cell_shape: &[usize],
        row_count: usize,
        values: &[f32],
    ) -> Result<(), MeasurementSetWriteError> {
        self.array_writers_mut()?
            .writer_mut(column)?
            .push_f32_rows(cell_shape, row_count, values)
            .map_err(column_error)
    }

    /// Append `row_count` float64 array cells packed `[row][cell...]` in casacore axis order.
    ///
    /// # Errors
    ///
    /// Returns an error on wrong type, undeclared cell shape, row overflow, or I/O failure.
    pub fn push_f64_rows(
        &mut self,
        column: ArrayColumnId,
        cell_shape: &[usize],
        row_count: usize,
        values: &[f64],
    ) -> Result<(), MeasurementSetWriteError> {
        self.array_writers_mut()?
            .writer_mut(column)?
            .push_f64_rows(cell_shape, row_count, values)
            .map_err(column_error)
    }

    /// Append `row_count` complex32 array cells packed `[row][cell...]` in casacore axis order.
    ///
    /// # Errors
    ///
    /// Returns an error on wrong type, undeclared cell shape, row overflow, or I/O failure.
    pub fn push_complex32_rows(
        &mut self,
        column: ArrayColumnId,
        cell_shape: &[usize],
        row_count: usize,
        values: &[Complex32],
    ) -> Result<(), MeasurementSetWriteError> {
        self.array_writers_mut()?
            .writer_mut(column)?
            .push_complex32_rows(cell_shape, row_count, values)
            .map_err(column_error)
    }

    /// Append `row_count` undefined array cells in output row order.
    ///
    /// # Errors
    ///
    /// Returns an error on row overflow or I/O failure.
    pub fn push_undefined_rows(
        &mut self,
        column: ArrayColumnId,
        row_count: usize,
    ) -> Result<(), MeasurementSetWriteError> {
        self.array_writers_mut()?
            .writer_mut(column)?
            .push_undefined_rows(row_count)
            .map_err(column_error)
    }

    pub(super) fn array_writers_mut(
        &mut self,
    ) -> Result<&mut ArrayWriters, MeasurementSetWriteError> {
        let MeasurementSetWriteSessionState::VariableArrayCreation { writers, .. } =
            &mut self.state
        else {
            return Err(not_variable_array());
        };
        Ok(writers)
    }
}

fn not_variable_array() -> MeasurementSetWriteError {
    MeasurementSetWriteError::InvalidPlan(
        "variable-array cells require a variable-array creation session".to_string(),
    )
}

#[cfg(test)]
mod review_tests {
    use std::collections::HashSet;
    use std::thread;

    use casa_tables::streamed_tiled::StreamedTiledShapeValueType;

    use super::*;
    use crate::write_session::{
        MeasurementSetArrayColumnPlan, MeasurementSetArrayShapePlan, MeasurementSetColumnStorage,
        MeasurementSetCreateTarget, MeasurementSetWriteResources,
    };

    #[test]
    fn array_writers_drop_and_failed_create_remove_cube_temp_files() {
        let dir = tempfile::tempdir().expect("tempdir");
        let plan = MeasurementSetWritePlan::variable_array_creation(
            4,
            vec![MeasurementSetArrayColumnPlan {
                name: "DATA".to_string(),
                value_type: StreamedTiledShapeValueType::Complex32,
                shapes: vec![MeasurementSetArrayShapePlan {
                    cell_shape: vec![2, 4],
                    row_count: 4,
                    tile_shape: vec![2, 4, 4],
                }],
                storage_manager: MeasurementSetColumnStorage::TiledShape,
            }],
            Vec::new(),
            MeasurementSetWriteResources {
                available_bytes: 1024 * 1024,
                maximum_live_batches: 2,
                tiled_column_buffer_bytes: 0,
            },
        )
        .expect("plan");
        let cube0 = dir.path().join(".casa-rs.DATA.table.f.tmp.cube0");
        {
            let _session = MeasurementSetWriteSession::start(dir.path(), plan.clone())
                .expect("start variable array session");
            assert!(cube0.exists());
        }
        assert!(
            !cube0.exists(),
            "dropping aborted variable-array session must remove cube temp files"
        );

        // set_default_tile_shape failure (wrong rank) must also clean up cube0.
        let bad_default = plan.with_array_default_tiles(|_| vec![1, 1]);
        assert!(MeasurementSetWriteSession::start(dir.path(), bad_default).is_err());
        assert!(!cube0.exists());
    }

    #[test]
    fn create_target_drop_cleans_up_and_concurrent_threads_never_collide() {
        let dir = tempfile::tempdir().expect("tempdir");
        let final_path = dir.path().join("concurrent.ms");

        // Drop without commit removes staging directory.
        let leaked_stage = {
            let target = MeasurementSetCreateTarget::prepare(&final_path, false).expect("prepare");
            let stage = target.staging_path().to_path_buf();
            fs::create_dir(&stage).expect("mkdir");
            fs::write(stage.join("partial"), b"incomplete").expect("write");
            stage
        };
        assert!(!leaked_stage.exists(), "Drop must remove staging directory");

        // Concurrent threads targeting the same final_path receive strictly distinct staging paths.
        let handles: Vec<_> = (0..8)
            .map(|_| {
                let p = final_path.clone();
                thread::spawn(move || {
                    let target = MeasurementSetCreateTarget::prepare(&p, false).expect("prepare");
                    let stage = target.staging_path().to_path_buf();
                    fs::create_dir(&stage).expect("disjoint mkdir must succeed");
                    stage
                })
            })
            .collect();
        let stages: HashSet<PathBuf> = handles
            .into_iter()
            .map(|h| h.join().expect("thread"))
            .collect();
        assert_eq!(stages.len(), 8);
        for stage in stages {
            assert!(
                !stage.exists(),
                "each thread's target dropped and cleaned up"
            );
        }
    }

    #[test]
    fn create_target_commit_preserves_existing_output_on_failure_and_rejects_dangling_symlink() {
        let dir = tempfile::tempdir().expect("tempdir");
        let final_path = dir.path().join("existing.ms");
        fs::create_dir(&final_path).expect("existing");
        fs::write(final_path.join("keep"), b"precious").expect("sentinel");

        // Committing when staging_path was never created must NOT destroy final_path.
        let target = MeasurementSetCreateTarget::prepare(&final_path, true).expect("prepare");
        assert!(target.commit().is_err());
        assert_eq!(
            fs::read(final_path.join("keep")).expect("existing output preserved"),
            b"precious"
        );

        // Failed commit with overwrite=false when final_path appeared cleans up staging_path.
        let race_path = dir.path().join("race.ms");
        let target = MeasurementSetCreateTarget::prepare(&race_path, false).expect("prepare");
        let stage = target.staging_path().to_path_buf();
        fs::create_dir(&stage).expect("stage");
        fs::create_dir(&race_path).expect("appeared concurrently");
        assert!(target.commit().is_err());
        assert!(!stage.exists(), "failed commit must clean up staging_path");

        #[cfg(unix)]
        {
            let link_path = dir.path().join("dangling.ms");
            std::os::unix::fs::symlink(dir.path().join("nowhere"), &link_path).expect("symlink");
            assert!(
                MeasurementSetCreateTarget::prepare(&link_path, false).is_err(),
                "dangling symlink must be rejected when overwrite=false"
            );
            let target = MeasurementSetCreateTarget::prepare(&link_path, true).expect("overwrite");
            fs::create_dir(target.staging_path()).expect("stage");
            target.commit().expect("replace dangling symlink");
            assert!(link_path.is_dir());
        }
    }
}
