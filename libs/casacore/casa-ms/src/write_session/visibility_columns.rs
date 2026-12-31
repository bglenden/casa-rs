// SPDX-License-Identifier: LGPL-3.0-or-later
//! Column-shaped batches of standard visibility rows.
//!
//! A producer fills one [`VisibilityColumns`] per batch, a column at a time,
//! and hands it to the creation session's background writer. The writer
//! hands each batch's buffers back once it has written them, so a producer
//! that takes its batches from [`MeasurementSetWriteSession::visibility_columns`]
//! allocates them once for the whole write. Then at most the writer's queue
//! and two batches are live: the producer's, and the one being written or
//! handed back. A producer that builds its own batches leaves one handed-back
//! batch waiting, one more.

use std::sync::mpsc;

use casa_tables::streamed_tiled::{
    StreamingTiledPrimitiveWriter, StreamingTiledShapeComplex32Writer,
};
use num_complex::Complex32;

use super::{
    MeasurementSetWriteBatch, MeasurementSetWriteError, MeasurementSetWriteSession,
    MeasurementSetWriteSessionState, StreamedVisibilityColumns,
};

/// One batch of standard visibility rows, column by column, for
/// [`MeasurementSetWriteSession::send_visibility_columns`].
///
/// FLAG_CATEGORY is empty in every row.
#[derive(Debug, Default)]
pub struct VisibilityColumns {
    /// Each row's DATA cell, `correlations × channels` samples with the
    /// correlation fastest (casacore's cell order), rows back to back.
    pub data: Vec<Complex32>,
    /// One value per row, which every sample of the row's FLAG cell takes,
    /// as a simulator flags whole rows.
    pub flag_row: Vec<bool>,
    /// One coordinate triple per row, in metres.
    pub uvw: Vec<[f64; 3]>,
    /// One value per row, which every correlation of the row's WEIGHT cell
    /// takes; empty for a weight of 1 in every row.
    pub weight: Vec<f32>,
    /// One value per row, which every correlation of the row's SIGMA cell
    /// takes; empty for a sigma of 1 in every row.
    pub sigma: Vec<f32>,
}

impl VisibilityColumns {
    /// Rows in the batch, one per `flag_row` entry.
    pub fn row_count(&self) -> usize {
        self.flag_row.len()
    }

    /// An empty batch that holds `rows` rows of `samples`-sample cells
    /// without reallocating.
    fn with_capacity(rows: usize, samples: usize) -> Self {
        Self {
            data: Vec::with_capacity(rows.saturating_mul(samples)),
            flag_row: Vec::with_capacity(rows),
            uvw: Vec::with_capacity(rows),
            weight: Vec::with_capacity(rows),
            sigma: Vec::with_capacity(rows),
        }
    }

    fn clear(&mut self) {
        self.data.clear();
        self.flag_row.clear();
        self.uvw.clear();
        self.weight.clear();
        self.sigma.clear();
    }

    /// Check that every column holds the batch's rows of `samples`-sample
    /// cells.
    pub(super) fn validate(&self, samples: usize) -> Result<(), MeasurementSetWriteError> {
        let rows = self.row_count();
        let per_row_or_empty = |len: usize| len == rows || len == 0;
        if self.uvw.len() != rows
            || Some(self.data.len()) != rows.checked_mul(samples)
            || !per_row_or_empty(self.weight.len())
            || !per_row_or_empty(self.sigma.len())
        {
            return Err(MeasurementSetWriteError::InvalidPlan(format!(
                "batch columns differ: FLAG_ROW has {rows} rows, UVW {}, WEIGHT {}, SIGMA {}, \
                 and DATA {} samples where {rows} rows of {samples} need {}",
                self.uvw.len(),
                self.weight.len(),
                self.sigma.len(),
                self.data.len(),
                (rows as u128) * (samples as u128)
            )));
        }
        Ok(())
    }
}

impl MeasurementSetWriteSession<'_> {
    /// An empty batch for [`Self::send_visibility_columns`], with room for
    /// the plan's batch rows. It holds the buffers of a batch the writer has
    /// finished with, when there is one.
    pub fn visibility_columns(&self) -> VisibilityColumns {
        if let MeasurementSetWriteSessionState::Creation { recycled, .. } = &self.state
            && let Ok(batch) = recycled.try_recv()
        {
            return batch;
        }
        let samples = self
            .plan
            .correlation_count
            .saturating_mul(self.plan.channel_count);
        VisibilityColumns::with_capacity(self.plan.batch_rows, samples)
    }

    /// Queue a batch of whole rows, in output row order, for the background
    /// writer. Blocks while the writer's queue is full.
    ///
    /// # Errors
    ///
    /// A session that is not a visibility creation session, columns of
    /// different lengths or the wrong cell size, more rows than a batch or
    /// the plan allows, or a writer that has stopped.
    pub fn send_visibility_columns(
        &self,
        batch: VisibilityColumns,
    ) -> Result<(), MeasurementSetWriteError> {
        self.send_batch(MeasurementSetWriteBatch::Columns(batch))
    }
}

/// Write `row_count` WEIGHT or SIGMA cells: each row's value in every
/// correlation, or `unit` (every correlation 1) in every row when `per_row`
/// is empty. Reuses `scratch` (length `unit.len()`) and collapses equal runs.
pub(super) fn push_per_row_cells(
    writer: &mut StreamingTiledPrimitiveWriter,
    per_row: &[f32],
    unit: &[f32],
    scratch: &mut [f32],
    row_count: usize,
) -> Result<(), MeasurementSetWriteError> {
    let column_error =
        |error: casa_tables::StorageError| MeasurementSetWriteError::Column(error.to_string());
    if per_row.is_empty() {
        return writer
            .push_repeated_f32_row(unit, row_count)
            .map_err(column_error);
    }
    let mut index = 0usize;
    while index < per_row.len() {
        let value = per_row[index];
        let bits = value.to_bits();
        let mut end = index + 1;
        while end < per_row.len() && per_row[end].to_bits() == bits {
            end += 1;
        }
        let run = end - index;
        scratch.fill(value);
        if run == 1 {
            writer.push_f32_row(scratch).map_err(column_error)?;
        } else {
            writer
                .push_repeated_f32_row(scratch, run)
                .map_err(column_error)?;
        }
        index = end;
    }
    Ok(())
}

/// Hand a written batch's buffers back to the producer, unless one is
/// already waiting there or the producer has gone; then they are freed.
fn recycle(returns: &mpsc::SyncSender<VisibilityColumns>, mut batch: VisibilityColumns) {
    batch.clear();
    let _ = returns.try_send(batch);
}

#[allow(clippy::too_many_arguments)]
pub(super) fn write_visibility_batches(
    receiver: mpsc::Receiver<MeasurementSetWriteBatch>,
    returns: &mpsc::SyncSender<VisibilityColumns>,
    mut data_writer: StreamingTiledShapeComplex32Writer,
    mut flag_writer: StreamingTiledPrimitiveWriter,
    mut uvw_writer: StreamingTiledPrimitiveWriter,
    mut weight_writer: StreamingTiledPrimitiveWriter,
    mut sigma_writer: StreamingTiledPrimitiveWriter,
    correlation_count: usize,
) -> Result<StreamedVisibilityColumns, MeasurementSetWriteError> {
    let unit_row = vec![1.0f32; correlation_count];
    let mut cell_scratch = vec![0.0f32; correlation_count];
    for batch in receiver {
        match batch {
            MeasurementSetWriteBatch::Columns(columns) => {
                let row_count = columns.row_count();
                data_writer
                    .push_rows(&columns.data)
                    .map_err(|error| MeasurementSetWriteError::Column(error.to_string()))?;
                flag_writer
                    .push_bool_fill_rows(&columns.flag_row)
                    .map_err(|error| MeasurementSetWriteError::Column(error.to_string()))?;
                uvw_writer
                    .push_f64_rows(&columns.uvw)
                    .map_err(|error| MeasurementSetWriteError::Column(error.to_string()))?;
                push_per_row_cells(
                    &mut weight_writer,
                    &columns.weight,
                    &unit_row,
                    &mut cell_scratch,
                    row_count,
                )?;
                push_per_row_cells(
                    &mut sigma_writer,
                    &columns.sigma,
                    &unit_row,
                    &mut cell_scratch,
                    row_count,
                )?;
                recycle(returns, columns);
            }
            #[cfg(test)]
            MeasurementSetWriteBatch::Repeated {
                data_row,
                flag_row,
                uvw_row,
                row_count,
            } => {
                data_writer
                    .push_repeated_row(&data_row, row_count)
                    .map_err(|error| MeasurementSetWriteError::Column(error.to_string()))?;
                flag_writer
                    .push_repeated_bool_fill_row(flag_row, row_count)
                    .map_err(|error| MeasurementSetWriteError::Column(error.to_string()))?;
                uvw_writer
                    .push_repeated_f64_row(&uvw_row, row_count)
                    .map_err(|error| MeasurementSetWriteError::Column(error.to_string()))?;
                weight_writer
                    .push_repeated_f32_row(&unit_row, row_count)
                    .map_err(|error| MeasurementSetWriteError::Column(error.to_string()))?;
                sigma_writer
                    .push_repeated_f32_row(&unit_row, row_count)
                    .map_err(|error| MeasurementSetWriteError::Column(error.to_string()))?;
            }
        }
    }
    Ok(StreamedVisibilityColumns {
        data: data_writer
            .finish()
            .map_err(|error| MeasurementSetWriteError::Column(error.to_string()))?,
        flag: flag_writer
            .finish()
            .map_err(|error| MeasurementSetWriteError::Column(error.to_string()))?,
        uvw: uvw_writer
            .finish()
            .map_err(|error| MeasurementSetWriteError::Column(error.to_string()))?,
        weight: weight_writer
            .finish()
            .map_err(|error| MeasurementSetWriteError::Column(error.to_string()))?,
        sigma: sigma_writer
            .finish()
            .map_err(|error| MeasurementSetWriteError::Column(error.to_string()))?,
    })
}

#[cfg(test)]
mod review_tests {
    use casa_tables::streamed_tiled::{
        StreamedTiledPrimitiveType, install_streamed_tiled_shape_primitive_column,
    };

    use super::*;

    #[test]
    fn validate_reports_exact_product_on_overflow() {
        let batch = VisibilityColumns {
            flag_row: vec![false; 2],
            uvw: vec![[0.0; 3]; 2],
            ..VisibilityColumns::default()
        };
        let err = batch.validate(usize::MAX).expect_err("overflow must fail");
        let expected = (2u128 * usize::MAX as u128).to_string();
        assert!(err.to_string().contains(&expected), "{err}");
    }

    #[test]
    fn push_per_row_cells_collapses_runs_and_preserves_distinct_bits() {
        let dir = tempfile::tempdir().expect("tempdir");
        let tmp = dir.path().join(".casa-rs.WEIGHT.table.f.tmp");
        let per_row = [2.0f32, 2.0, 2.0, -0.0, 0.0, 5.0];
        let mut writer = StreamingTiledPrimitiveWriter::create_shape(
            &tmp,
            per_row.len(),
            vec![2],
            vec![2, 4],
            StreamedTiledPrimitiveType::Float32,
            4096,
            false,
        )
        .expect("writer");
        let unit = [1.0f32; 2];
        let mut scratch = [0.0f32; 2];
        push_per_row_cells(&mut writer, &per_row, &unit, &mut scratch, per_row.len())
            .expect("push runs");
        let streamed = writer.finish().expect("finish");
        assert_eq!(streamed.row_count(), per_row.len());
        install_streamed_tiled_shape_primitive_column(dir.path(), 0, "WEIGHT", streamed)
            .expect("install");
        let raw = std::fs::read(dir.path().join("table.f0_TSM0")).expect("read tsm");
        let floats: Vec<u32> = raw
            .as_chunks::<4>()
            .0
            .iter()
            .map(|chunk| u32::from_le_bytes(*chunk))
            .collect();
        // Tile 0 holds rows 0..4 (2 correlations each); tile 1 holds rows 4..6 (padded to 4 rows).
        assert_eq!(floats[0..6], [2.0f32.to_bits(); 6]);
        assert_eq!(floats[6..8], [(-0.0f32).to_bits(); 2]);
        assert_eq!(floats[8..10], [0.0f32.to_bits(); 2]);
        assert_eq!(floats[10..12], [5.0f32.to_bits(); 2]);
    }
}
