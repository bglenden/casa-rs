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
use std::path::Path;

use casa_tables::streamed_tiled::StreamingTiledShapeWriter;
use num_complex::Complex32;

use super::{
    MeasurementSetWriteError, MeasurementSetWritePlan, MeasurementSetWriteSession,
    MeasurementSetWriteSessionState,
};

/// An array column of a variable-array creation session, resolved once by name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ArrayColumnId(usize);

/// The variable-shape tiled array column writers of one creation session, in plan order.
#[derive(Default)]
pub(super) struct ArrayWriters {
    writers: Vec<Option<StreamingTiledShapeWriter>>,
    index: HashMap<String, usize>,
}

impl ArrayWriters {
    /// One streamed tiled-shape writer per planned array column in `output`.
    pub(super) fn create(
        output: &Path,
        plan: &MeasurementSetWritePlan,
    ) -> Result<Self, MeasurementSetWriteError> {
        let mut writers = Self {
            writers: Vec::with_capacity(plan.array_columns.len()),
            index: HashMap::with_capacity(plan.array_columns.len()),
        };
        for column in &plan.array_columns {
            let mut writer = StreamingTiledShapeWriter::create(
                output.join(format!(".casa-rs.{}.table.f.tmp", column.name)),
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
            {
                writer
                    .set_default_tile_shape(default.clone())
                    .map_err(|error| MeasurementSetWriteError::Column(error.to_string()))?;
            }
            writers
                .index
                .insert(column.name.clone(), writers.writers.len());
            writers.writers.push(Some(writer));
        }
        Ok(writers)
    }

    /// Take a column's writer to finish it.
    pub(super) fn take(&mut self, column: &str) -> Option<StreamingTiledShapeWriter> {
        let index = *self.index.get(column)?;
        self.writers[index].take()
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

    fn array_writers_mut(&mut self) -> Result<&mut ArrayWriters, MeasurementSetWriteError> {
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
