// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

impl MeasurementSetWritePlan {
    pub(crate) const fn row_count(&self) -> usize {
        self.row_count
    }

    /// Return the ordered MAIN row numbers admitted by this mutation plan.
    pub fn selected_rows(&self) -> &[usize] {
        &self.selected_rows
    }

    /// Maximum rows accepted in one producer batch.
    pub const fn batch_rows(&self) -> usize {
        self.batch_rows
    }

    /// Exact bytes in a full queued batch.
    pub const fn batch_bytes(&self) -> usize {
        self.batch_bytes
    }

    /// Explicit I/O buffer capacity reserved for tiled column operations.
    pub const fn tiled_column_buffer_bytes(&self) -> usize {
        self.tiled_column_buffer_bytes
    }

    /// Maximum modeled writer-owned resident bytes.
    pub const fn maximum_resident_bytes(&self) -> usize {
        self.maximum_resident_bytes
    }

    /// Exact planned MAIN columns and their storage strategies.
    pub fn columns(&self) -> &[MeasurementSetWriteColumnPlan] {
        &self.columns
    }

    /// Plan the standard simulation/import visibility column family.
    pub fn visibility_creation(
        row_count: usize,
        correlation_count: usize,
        channel_count: usize,
        telescope_name: &str,
        resources: MeasurementSetWriteResources,
    ) -> Result<Self, MeasurementSetWriteError> {
        if correlation_count == 0 || channel_count == 0 {
            return Err(MeasurementSetWriteError::InvalidPlan(
                "correlation_count and channel_count must be positive".to_string(),
            ));
        }
        if resources.maximum_live_batches == 0 {
            return Err(MeasurementSetWriteError::InvalidPlan(
                "maximum_live_batches must be positive".to_string(),
            ));
        }
        let sample_count = correlation_count
            .checked_mul(channel_count)
            .ok_or(MeasurementSetWriteError::ByteOverflow)?;
        let visibility_tile_shape =
            crate::ms::casa_visibility_tile_shape(correlation_count, channel_count, telescope_name);
        let weight_tile_shape = crate::ms::casa_weight_tile_shape(&visibility_tile_shape);
        let uvw_tile_shape = crate::ms::casa_uvw_tile_shape(&visibility_tile_shape);
        let scalar_columns = standard_main_scalar_column_plans();
        let scalar_bytes_per_row = scalar_columns.iter().try_fold(0usize, |total, column| {
            total
                .checked_add(column.bytes_per_row())
                .ok_or(MeasurementSetWriteError::ByteOverflow)
        })?;
        // The scalar writers' buffers while rows stream, and the save's
        // finalization scratch after them.
        let scalar_buffer_bytes = streamed_scalar_columns_resident_bytes(scalar_columns.len())
            .ok_or(MeasurementSetWriteError::ByteOverflow)?;
        // DATA complex32 + FLAG + one possible writer-owned FLAG copy,
        // UVW f64[3], WEIGHT f32[ncorr], SIGMA f32[ncorr], and fixed-width scalars.
        let bytes_per_row = sample_count
            .checked_mul(8 + 1 + 1)
            .and_then(|bytes| bytes.checked_add(3 * 8))
            .and_then(|bytes| bytes.checked_add(correlation_count.checked_mul(4 + 4)?))
            .and_then(|bytes| bytes.checked_add(scalar_bytes_per_row))
            .ok_or(MeasurementSetWriteError::ByteOverflow)?;
        let tile_rows = visibility_tile_shape.get(2).copied().unwrap_or(1).max(1);
        let fixed_bytes = |data_bands: usize| {
            visibility_writer_resident_bytes(
                (correlation_count, channel_count),
                [&visibility_tile_shape, &uvw_tile_shape, &weight_tile_shape],
                data_bands,
                resources.tiled_column_buffer_bytes,
            )?
            .checked_add(scalar_buffer_bytes)
            .ok_or(MeasurementSetWriteError::ByteOverflow)
        };
        // DATA's writer holds a second band of tiles, which it fills while
        // the first is written, when the budget still leaves each batch a
        // whole band of rows beside it.
        let band_fits = |fixed: usize| {
            let band_rows = tile_rows.min(row_count.max(1));
            let Some(one_band_bytes) = bytes_per_row.checked_mul(band_rows) else {
                return false;
            };
            resources
                .available_bytes
                .checked_sub(fixed)
                .is_some_and(|left| left / resources.maximum_live_batches >= one_band_bytes)
        };
        let data_bands = match fixed_bytes(2) {
            Ok(fixed) if band_fits(fixed) => 2,
            _ => 1,
        };
        let fixed_writer_bytes = fixed_bytes(data_bands)?;
        if fixed_writer_bytes > resources.available_bytes {
            return Err(MeasurementSetWriteError::InvalidPlan(format!(
                "fixed scalar and tiled column buffers require {fixed_writer_bytes} bytes; writer budget is {} bytes",
                resources.available_bytes
            )));
        }
        let streaming_budget = resources.available_bytes - fixed_writer_bytes;
        let per_batch_budget = streaming_budget / resources.maximum_live_batches;
        if row_count > 0 && per_batch_budget < bytes_per_row {
            return Err(MeasurementSetWriteError::InsufficientBudget {
                bytes_per_row,
                per_batch_budget,
            });
        }
        // Batches hold whole bands of tiles (one tile along the row axis,
        // every tile across the cell), so each batch completes its tiles; as
        // many bands as fit the target, and at least one when the budget
        // allows. The budget is a ceiling, not a target: a few tens of MB
        // keep the producer and the writer overlapping with little resident
        // memory.
        let budget_rows = per_batch_budget / bytes_per_row;
        let mut batch_rows = if budget_rows >= tile_rows {
            (TARGET_BATCH_BYTES / bytes_per_row / tile_rows).clamp(1, budget_rows / tile_rows)
                * tile_rows
        } else {
            budget_rows
        };
        batch_rows = batch_rows.min(row_count.max(1));
        let batch_bytes = batch_rows
            .checked_mul(bytes_per_row)
            .ok_or(MeasurementSetWriteError::ByteOverflow)?;
        let queue_budget = streaming_budget.saturating_sub(batch_bytes);
        let queue_capacity = queue_budget
            .checked_div(batch_bytes)
            .unwrap_or(0)
            .min(resources.maximum_live_batches.saturating_sub(1));
        let maximum_resident_bytes = batch_bytes
            .checked_mul(queue_capacity.saturating_add(1))
            .and_then(|bytes| bytes.checked_add(fixed_writer_bytes))
            .ok_or(MeasurementSetWriteError::ByteOverflow)?;
        let mut columns = vec![
            MeasurementSetWriteColumnPlan {
                name: "DATA".to_string(),
                bytes_per_row: sample_count * 8,
                mode: MeasurementSetColumnWriteMode::Create,
                storage_manager: MeasurementSetColumnStorage::TiledShape,
                tile_shape: Some(visibility_tile_shape.clone()),
                create_source_column: None,
            },
            MeasurementSetWriteColumnPlan {
                name: "FLAG".to_string(),
                bytes_per_row: sample_count,
                mode: MeasurementSetColumnWriteMode::Create,
                storage_manager: MeasurementSetColumnStorage::TiledShape,
                tile_shape: Some(visibility_tile_shape.clone()),
                create_source_column: None,
            },
            // Every FLAG_CATEGORY cell is left undefined, as CASA's simulator
            // leaves it, so the column holds no payload.
            MeasurementSetWriteColumnPlan {
                name: "FLAG_CATEGORY".to_string(),
                bytes_per_row: 0,
                mode: MeasurementSetColumnWriteMode::Create,
                storage_manager: MeasurementSetColumnStorage::TiledShape,
                tile_shape: None,
                create_source_column: None,
            },
            MeasurementSetWriteColumnPlan {
                name: "UVW".to_string(),
                bytes_per_row: 3 * 8,
                mode: MeasurementSetColumnWriteMode::Create,
                storage_manager: MeasurementSetColumnStorage::TiledColumn,
                tile_shape: Some(uvw_tile_shape.clone()),
                create_source_column: None,
            },
            MeasurementSetWriteColumnPlan {
                name: "WEIGHT".to_string(),
                bytes_per_row: correlation_count * 4,
                mode: MeasurementSetColumnWriteMode::Create,
                storage_manager: MeasurementSetColumnStorage::TiledShape,
                tile_shape: Some(weight_tile_shape.clone()),
                create_source_column: None,
            },
            MeasurementSetWriteColumnPlan {
                name: "SIGMA".to_string(),
                bytes_per_row: correlation_count * 4,
                mode: MeasurementSetColumnWriteMode::Create,
                storage_manager: MeasurementSetColumnStorage::TiledShape,
                tile_shape: Some(weight_tile_shape.clone()),
                create_source_column: None,
            },
        ];
        columns.extend(
            scalar_columns
                .iter()
                .map(|column| MeasurementSetWriteColumnPlan {
                    name: column.name.clone(),
                    bytes_per_row: column.bytes_per_row(),
                    mode: MeasurementSetColumnWriteMode::Create,
                    storage_manager: MeasurementSetColumnStorage::Standard,
                    tile_shape: None,
                    create_source_column: None,
                }),
        );
        Ok(Self {
            operation: MeasurementSetWriteOperation::Create,
            row_count,
            correlation_count,
            channel_count,
            bytes_per_row,
            batch_rows,
            batch_bytes,
            queue_capacity,
            maximum_resident_bytes,
            visibility_tile_shape: visibility_tile_shape.clone(),
            weight_tile_shape: weight_tile_shape.clone(),
            uvw_tile_shape: uvw_tile_shape.clone(),
            tiled_column_buffer_bytes: resources.tiled_column_buffer_bytes,
            data_bands,
            selected_rows: Vec::new(),
            skip_create_source_copy: false,
            columns,
            array_columns: Vec::new(),
            array_column_memory_budget_bytes: 0,
            scalar_columns,
        })
    }

    /// Plan a bounded mutation of explicit existing MAIN rows.
    pub fn selected_row_mutation(
        selected_rows: Vec<usize>,
        columns: Vec<MeasurementSetWriteColumnPlan>,
        resources: MeasurementSetWriteResources,
    ) -> Result<Self, MeasurementSetWriteError> {
        if resources.maximum_live_batches == 0 {
            return Err(MeasurementSetWriteError::InvalidPlan(
                "maximum_live_batches must be positive".to_string(),
            ));
        }
        if columns.is_empty() && !selected_rows.is_empty() {
            return Err(MeasurementSetWriteError::InvalidPlan(
                "selected-row mutation requires at least one column".to_string(),
            ));
        }
        let mut seen_columns = HashSet::with_capacity(columns.len());
        for column in &columns {
            validate_column_name(&column.name)?;
            if !seen_columns.insert(column.name.as_str()) {
                return Err(MeasurementSetWriteError::InvalidPlan(format!(
                    "duplicate mutation column {}",
                    column.name
                )));
            }
            if column.create_source_column.is_some()
                && column.mode != MeasurementSetColumnWriteMode::Create
            {
                return Err(MeasurementSetWriteError::InvalidPlan(format!(
                    "column {} can clone a source only in create mode",
                    column.name
                )));
            }
            if column.mode == MeasurementSetColumnWriteMode::Create
                && column.create_source_column.as_deref() == Some(column.name.as_str())
            {
                return Err(MeasurementSetWriteError::InvalidPlan(format!(
                    "column {} cannot clone itself",
                    column.name
                )));
            }
            if (column.mode == MeasurementSetColumnWriteMode::Replace
                && column.storage_manager != MeasurementSetColumnStorage::Persisted)
                || (column.mode == MeasurementSetColumnWriteMode::Create
                    && column.storage_manager != MeasurementSetColumnStorage::TiledShape)
            {
                return Err(MeasurementSetWriteError::InvalidPlan(format!(
                    "column {} has storage strategy {:?} for {:?} mode",
                    column.name, column.storage_manager, column.mode
                )));
            }
            if column.mode == MeasurementSetColumnWriteMode::Create
                && column
                    .tile_shape
                    .as_ref()
                    .is_some_and(|shape| shape.is_empty() || shape.contains(&0))
            {
                return Err(MeasurementSetWriteError::InvalidPlan(format!(
                    "create column {} tile shape must be non-empty with positive extents",
                    column.name
                )));
            }
        }
        if has_duplicate_rows(&selected_rows) {
            return Err(MeasurementSetWriteError::InvalidPlan(
                "selected-row mutation contains duplicate rows".to_string(),
            ));
        }
        let bytes_per_row = columns.iter().try_fold(0usize, |total, column| {
            total
                .checked_add(column.bytes_per_row)
                .ok_or(MeasurementSetWriteError::ByteOverflow)
        })?;
        if !selected_rows.is_empty() && bytes_per_row == 0 {
            return Err(MeasurementSetWriteError::InvalidPlan(
                "selected-row mutation bytes_per_row must be positive".to_string(),
            ));
        }
        let fixed_io_bytes = if selected_rows.is_empty() {
            0
        } else {
            resources.tiled_column_buffer_bytes
        };
        if fixed_io_bytes > resources.available_bytes {
            return Err(MeasurementSetWriteError::InvalidPlan(format!(
                "tiled column buffers require {fixed_io_bytes} bytes; writer budget is {} bytes",
                resources.available_bytes
            )));
        }
        let streaming_budget = resources.available_bytes - fixed_io_bytes;
        let per_batch_budget = streaming_budget / resources.maximum_live_batches;
        let mut batch_rows = per_batch_budget.checked_div(bytes_per_row).unwrap_or(0);
        if !selected_rows.is_empty() && batch_rows == 0 {
            return Err(MeasurementSetWriteError::InsufficientBudget {
                bytes_per_row,
                per_batch_budget,
            });
        }
        let tile_rows = columns
            .iter()
            .filter_map(|column| column.tile_shape.as_ref()?.last().copied())
            .filter(|rows| *rows > 0)
            .min()
            .unwrap_or(1);
        if batch_rows >= tile_rows {
            batch_rows -= batch_rows % tile_rows;
        }
        batch_rows = batch_rows.min(selected_rows.len().max(1));
        let batch_bytes = batch_rows
            .checked_mul(bytes_per_row)
            .ok_or(MeasurementSetWriteError::ByteOverflow)?;
        let queue_capacity = streaming_budget
            .saturating_sub(batch_bytes)
            .checked_div(batch_bytes)
            .unwrap_or(0)
            .min(resources.maximum_live_batches.saturating_sub(1));
        let maximum_resident_bytes = batch_bytes
            .checked_mul(queue_capacity.saturating_add(1))
            .and_then(|bytes| bytes.checked_add(fixed_io_bytes))
            .ok_or(MeasurementSetWriteError::ByteOverflow)?;
        Ok(Self {
            operation: MeasurementSetWriteOperation::SelectedRowMutation,
            row_count: selected_rows.len(),
            correlation_count: 0,
            channel_count: 0,
            bytes_per_row,
            batch_rows,
            batch_bytes,
            queue_capacity,
            maximum_resident_bytes,
            visibility_tile_shape: Vec::new(),
            weight_tile_shape: Vec::new(),
            uvw_tile_shape: Vec::new(),
            tiled_column_buffer_bytes: fixed_io_bytes,
            data_bands: 1,
            selected_rows,
            skip_create_source_copy: false,
            columns,
            array_columns: Vec::new(),
            array_column_memory_budget_bytes: 0,
            scalar_columns: Vec::new(),
        })
    }

    /// Plan canonical variable-shape MAIN columns for a new MeasurementSet.
    #[doc(hidden)]
    pub fn variable_array_creation(
        row_count: usize,
        array_columns: Vec<MeasurementSetArrayColumnPlan>,
        scalar_columns: Vec<MeasurementSetScalarColumnPlan>,
        resources: MeasurementSetWriteResources,
    ) -> Result<Self, MeasurementSetWriteError> {
        if resources.maximum_live_batches == 0 {
            return Err(MeasurementSetWriteError::InvalidPlan(
                "maximum_live_batches must be positive".to_string(),
            ));
        }
        if array_columns.is_empty() && scalar_columns.is_empty() && row_count > 0 {
            return Err(MeasurementSetWriteError::InvalidPlan(
                "creation write requires at least one column".to_string(),
            ));
        }
        let validated_arrays =
            validate_variable_array_columns(row_count, &array_columns, &scalar_columns)?;
        let array_bytes_per_row = validated_arrays.iter().try_fold(0usize, |total, col| {
            total
                .checked_add(col.max_row_bytes)
                .ok_or(MeasurementSetWriteError::ByteOverflow)
        })?;
        let scalar_bytes_per_row = scalar_columns.iter().try_fold(0usize, |total, column| {
            total
                .checked_add(column.bytes_per_row())
                .ok_or(MeasurementSetWriteError::ByteOverflow)
        })?;
        let bytes_per_row = array_bytes_per_row
            .checked_add(scalar_bytes_per_row)
            .ok_or(MeasurementSetWriteError::ByteOverflow)?;
        // The scalar writers' buffers while rows stream, and the save's
        // finalization scratch after them.
        let scalar_buffer_bytes = streamed_scalar_columns_resident_bytes(scalar_columns.len())
            .ok_or(MeasurementSetWriteError::ByteOverflow)?;
        if scalar_buffer_bytes > resources.available_bytes {
            return Err(MeasurementSetWriteError::InvalidPlan(format!(
                "scalar column buffers require {scalar_buffer_bytes} bytes; writer budget is {} bytes",
                resources.available_bytes
            )));
        }
        let streaming_budget = resources.available_bytes - scalar_buffer_bytes;
        let min_column_budget = validated_arrays
            .iter()
            .map(|col| col.min_working_bytes.max(1))
            .max()
            .unwrap_or(0);
        let min_array_writer_budget = min_column_budget
            .checked_mul(array_columns.len())
            .ok_or(MeasurementSetWriteError::ByteOverflow)?;
        if streaming_budget < min_array_writer_budget {
            return Err(MeasurementSetWriteError::InsufficientBudget {
                bytes_per_row: min_array_writer_budget,
                per_batch_budget: streaming_budget,
            });
        }
        let batch_budget = (streaming_budget - min_array_writer_budget)
            .min(streaming_budget / resources.maximum_live_batches);
        let budget_rows = batch_budget.checked_div(bytes_per_row).unwrap_or(0);
        if row_count > 0 && budget_rows == 0 {
            return Err(MeasurementSetWriteError::InsufficientBudget {
                bytes_per_row,
                per_batch_budget: batch_budget,
            });
        }
        let tile_rows = variable_array_tile_rows(&array_columns);
        let target_rows = TARGET_BATCH_BYTES
            .checked_div(bytes_per_row)
            .unwrap_or(0)
            .max(1);
        let mut batch_rows = if budget_rows >= tile_rows {
            (target_rows / tile_rows).clamp(1, budget_rows / tile_rows) * tile_rows
        } else {
            budget_rows.min(target_rows)
        };
        batch_rows = batch_rows.min(row_count.max(1));
        let batch_bytes = batch_rows
            .checked_mul(bytes_per_row)
            .ok_or(MeasurementSetWriteError::ByteOverflow)?;
        let writer_budget = streaming_budget.saturating_sub(batch_bytes);
        let array_column_memory_budget_bytes = if array_columns.is_empty() {
            0
        } else {
            writer_budget / array_columns.len()
        };
        let modeled_array_resident = variable_array_modeled_resident_bytes(
            &array_columns,
            &validated_arrays,
            row_count,
            array_column_memory_budget_bytes,
        )?;
        let maximum_resident_bytes = modeled_array_resident
            .checked_add(batch_bytes)
            .and_then(|bytes| bytes.checked_add(scalar_buffer_bytes))
            .ok_or(MeasurementSetWriteError::ByteOverflow)?;
        let columns =
            variable_array_column_plans(&array_columns, &validated_arrays, &scalar_columns);
        Ok(Self {
            operation: MeasurementSetWriteOperation::Create,
            row_count,
            correlation_count: 0,
            channel_count: 0,
            bytes_per_row,
            batch_rows,
            batch_bytes,
            queue_capacity: 0,
            maximum_resident_bytes,
            visibility_tile_shape: Vec::new(),
            weight_tile_shape: Vec::new(),
            uvw_tile_shape: Vec::new(),
            tiled_column_buffer_bytes: 0,
            data_bands: 1,
            selected_rows: Vec::new(),
            skip_create_source_copy: false,
            columns,
            array_columns,
            array_column_memory_budget_bytes,
            scalar_columns,
        })
    }
    /// Set default tile extents for the planned tiled columns, by column name.
    pub fn with_array_default_tiles(
        mut self,
        shape_for_column: impl Fn(&str) -> Vec<usize>,
    ) -> Self {
        for column in &mut self.columns {
            if column.tile_shape.is_some() {
                column.tile_shape = Some(shape_for_column(&column.name));
            }
        }
        self
    }

    /// Skip copying `create_source_column` payload when the session overwrites
    /// every row and channel of the newly created column.
    ///
    /// Partial-row selections always preserve source-column cloning.
    #[doc(hidden)]
    pub fn with_skip_create_source_copy(mut self, skip: bool) -> Self {
        self.skip_create_source_copy = skip;
        self
    }

    /// Whether newly created columns skip pre-cloning `create_source_column`.
    #[doc(hidden)]
    pub const fn skip_create_source_copy(&self) -> bool {
        self.skip_create_source_copy
    }

    /// Return a copy of this selected-row mutation plan with `column` removed,
    /// or `None` if this is not a mutation plan or no planned columns remain.
    #[doc(hidden)]
    pub fn without_column(&self, column: &str) -> Option<Self> {
        if self.operation != MeasurementSetWriteOperation::SelectedRowMutation {
            return None;
        }
        let mut next = self.clone();
        next.columns.retain(|col| col.name != column);
        if next.columns.is_empty() {
            return None;
        }
        next.bytes_per_row = next
            .columns
            .iter()
            .fold(0usize, |acc, col| acc.saturating_add(col.bytes_per_row))
            .max(1);
        next.batch_bytes = next.batch_rows.saturating_mul(next.bytes_per_row);
        next.maximum_resident_bytes = next
            .batch_bytes
            .saturating_mul(next.queue_capacity.saturating_add(1))
            .saturating_add(next.tiled_column_buffer_bytes);
        Some(next)
    }

    /// Return a copy of this selected-row mutation plan narrowed to
    /// `selected_rows`, or `None` if this is not an executable mutation plan,
    /// `selected_rows` or planned columns are empty, or `selected_rows`
    /// contains duplicates.
    #[doc(hidden)]
    pub fn with_selected_rows(&self, selected_rows: Vec<usize>) -> Option<Self> {
        if self.operation != MeasurementSetWriteOperation::SelectedRowMutation
            || selected_rows.is_empty()
            || self.columns.is_empty()
            || self.batch_rows == 0
            || has_duplicate_rows(&selected_rows)
        {
            return None;
        }
        let mut next = self.clone();
        let row_count = selected_rows.len();
        next.skip_create_source_copy &= row_count == self.row_count;
        next.row_count = row_count;
        next.selected_rows = selected_rows;
        next.batch_rows = next.batch_rows.min(row_count);
        next.batch_bytes = next.batch_rows.saturating_mul(next.bytes_per_row);
        next.maximum_resident_bytes = next
            .batch_bytes
            .saturating_mul(next.queue_capacity.saturating_add(1))
            .saturating_add(next.tiled_column_buffer_bytes);
        Some(next)
    }
}

pub(super) fn has_duplicate_rows(rows: &[usize]) -> bool {
    let mut seen = HashSet::with_capacity(rows.len());
    rows.iter().any(|&row| !seen.insert(row))
}

fn validate_column_name(name: &str) -> Result<(), MeasurementSetWriteError> {
    if name.is_empty() || name.contains('/') || name.contains('\\') || name.contains('\0') {
        return Err(MeasurementSetWriteError::InvalidPlan(format!(
            "invalid column name {name:?}"
        )));
    }
    Ok(())
}

struct ValidatedArrayColumn {
    max_row_bytes: usize,
    min_working_bytes: usize,
    banded_bytes: usize,
}

fn validate_variable_array_columns(
    row_count: usize,
    array_columns: &[MeasurementSetArrayColumnPlan],
    scalar_columns: &[MeasurementSetScalarColumnPlan],
) -> Result<Vec<ValidatedArrayColumn>, MeasurementSetWriteError> {
    let mut names = HashSet::with_capacity(array_columns.len() + scalar_columns.len());
    let mut validated = Vec::with_capacity(array_columns.len());
    let min_runs = usize::from(row_count > 0);
    for column in array_columns {
        validate_column_name(&column.name)?;
        if !names.insert(column.name.as_str()) {
            return Err(MeasurementSetWriteError::InvalidPlan(format!(
                "duplicate variable-array column {}",
                column.name
            )));
        }
        if !matches!(
            column.storage_manager,
            MeasurementSetColumnStorage::TiledColumn | MeasurementSetColumnStorage::TiledShape
        ) {
            return Err(MeasurementSetWriteError::InvalidPlan(format!(
                "array creation column {} requires a tiled creation manager, found {:?}",
                column.name, column.storage_manager
            )));
        }
        let mut seen_shapes = HashSet::with_capacity(column.shapes.len());
        let mut expected_rank = None;
        let mut planned_rows = 0usize;
        let mut max_elements = 0usize;
        for shape in &column.shapes {
            match expected_rank {
                Some(rank) if rank != shape.cell_shape.len() => {
                    return Err(MeasurementSetWriteError::InvalidPlan(format!(
                        "column {} shapes must share one cell rank",
                        column.name
                    )));
                }
                None => expected_rank = Some(shape.cell_shape.len()),
                _ => {}
            }
            if !seen_shapes.insert(shape.cell_shape.as_slice()) {
                return Err(MeasurementSetWriteError::InvalidPlan(format!(
                    "column {} repeats cell shape {:?}",
                    column.name, shape.cell_shape
                )));
            }
            planned_rows = planned_rows
                .checked_add(shape.row_count)
                .ok_or(MeasurementSetWriteError::ByteOverflow)?;
            let elements = shape.cell_shape.iter().try_fold(1usize, |total, extent| {
                total
                    .checked_mul(*extent)
                    .ok_or(MeasurementSetWriteError::ByteOverflow)
            })?;
            max_elements = max_elements.max(elements);
        }
        if planned_rows != row_count {
            return Err(MeasurementSetWriteError::InvalidPlan(format!(
                "column {} shape histogram has {planned_rows} rows; plan requires {row_count}",
                column.name
            )));
        }
        if column.storage_manager == MeasurementSetColumnStorage::TiledColumn
            && (column.shapes.len() != 1
                || column.shapes[0].row_count != row_count
                || row_count == 0)
        {
            return Err(MeasurementSetWriteError::InvalidPlan(format!(
                "TiledColumnStMan column {} requires one defined shape for every row",
                column.name
            )));
        }
        let layouts = column.layouts();
        let (min_working_bytes, banded_bytes) =
            StreamingTiledShapeWriter::resident_bytes(column.value_type, &layouts, min_runs)
                .map_err(|error| MeasurementSetWriteError::InvalidPlan(error.to_string()))?;
        let max_row_bytes = max_elements
            .checked_mul(streamed_shape_element_bytes(column.value_type))
            .ok_or(MeasurementSetWriteError::ByteOverflow)?;
        validated.push(ValidatedArrayColumn {
            max_row_bytes,
            min_working_bytes,
            banded_bytes,
        });
    }
    for column in scalar_columns {
        validate_column_name(&column.name)?;
        if !names.insert(column.name.as_str()) {
            return Err(MeasurementSetWriteError::InvalidPlan(format!(
                "duplicate creation column {}",
                column.name
            )));
        }
    }
    Ok(validated)
}

fn streamed_shape_element_bytes(value_type: StreamedTiledShapeValueType) -> usize {
    match value_type {
        StreamedTiledShapeValueType::Bool => 1,
        StreamedTiledShapeValueType::Float32 | StreamedTiledShapeValueType::Int32 => 4,
        StreamedTiledShapeValueType::Float64 | StreamedTiledShapeValueType::Complex32 => 8,
    }
}

fn shape_band_and_planned_bytes(
    value_type: StreamedTiledShapeValueType,
    shape: &MeasurementSetArrayShapePlan,
) -> (bool, usize, usize) {
    let cell_rank = shape.cell_shape.len();
    let non_row_tiles = shape
        .cell_shape
        .iter()
        .zip(&shape.tile_shape[..cell_rank])
        .fold(1usize, |acc, (&cell, &tile)| {
            acc.saturating_mul(cell.div_ceil(tile))
        });
    let tile_nelem = shape
        .tile_shape
        .iter()
        .copied()
        .fold(1usize, usize::saturating_mul);
    let bucket_size = if value_type == StreamedTiledShapeValueType::Bool {
        tile_nelem.div_ceil(8)
    } else {
        tile_nelem.saturating_mul(streamed_shape_element_bytes(value_type))
    };
    let band_bytes = non_row_tiles.saturating_mul(bucket_size);
    let rows_per_tile = shape.tile_shape.last().copied().unwrap_or(1).max(1);
    let is_multi_band = shape.row_count > rows_per_tile && band_bytes > 0;
    let planned_bytes = shape
        .row_count
        .div_ceil(rows_per_tile)
        .saturating_mul(band_bytes);
    (is_multi_band, band_bytes, planned_bytes)
}

fn variable_array_tile_rows(array_columns: &[MeasurementSetArrayColumnPlan]) -> usize {
    array_columns
        .iter()
        .flat_map(|column| {
            let element_bytes = streamed_shape_element_bytes(column.value_type);
            column.shapes.iter().map(move |shape| {
                let row_bytes = shape
                    .cell_shape
                    .iter()
                    .copied()
                    .fold(1usize, usize::saturating_mul)
                    .saturating_mul(element_bytes);
                let tile = shape.tile_shape.last().copied().unwrap_or(1).max(1);
                (row_bytes, tile)
            })
        })
        .max_by_key(|&(row_bytes, _)| row_bytes)
        .map_or(1, |(_, tile)| tile)
}

fn variable_array_modeled_resident_bytes(
    array_columns: &[MeasurementSetArrayColumnPlan],
    validated: &[ValidatedArrayColumn],
    row_count: usize,
    array_column_memory_budget_bytes: usize,
) -> Result<usize, MeasurementSetWriteError> {
    let extra_row_map = row_count
        .saturating_sub(1)
        .saturating_mul(3 * std::mem::size_of::<u32>());
    array_columns
        .iter()
        .zip(validated)
        .try_fold(0usize, |total, (column, stats)| {
            let column_resident = if stats.banded_bytes <= array_column_memory_budget_bytes {
                // Mirror StreamingTiledShapeWriter::create double-buffering of multi-band cubes.
                let mut resident = stats.banded_bytes;
                let mut candidates: Vec<(usize, usize)> = column
                    .shapes
                    .iter()
                    .filter_map(|shape| {
                        let (multi, band, planned) =
                            shape_band_and_planned_bytes(column.value_type, shape);
                        multi.then_some((planned, band))
                    })
                    .collect();
                candidates.sort_by_key(|&(planned, _)| std::cmp::Reverse(planned));
                for (_, spare_bytes) in candidates {
                    if let Some(with_spare) = resident.checked_add(spare_bytes)
                        && with_spare <= array_column_memory_budget_bytes
                    {
                        resident = with_spare;
                    }
                }
                resident
            } else {
                stats
                    .min_working_bytes
                    .saturating_add(extra_row_map)
                    .min(array_column_memory_budget_bytes)
            };
            total
                .checked_add(column_resident)
                .ok_or(MeasurementSetWriteError::ByteOverflow)
        })
}

fn variable_array_column_plans(
    array_columns: &[MeasurementSetArrayColumnPlan],
    validated: &[ValidatedArrayColumn],
    scalar_columns: &[MeasurementSetScalarColumnPlan],
) -> Vec<MeasurementSetWriteColumnPlan> {
    let mut columns = array_columns
        .iter()
        .zip(validated)
        .map(|(column, stats)| MeasurementSetWriteColumnPlan {
            name: column.name.clone(),
            bytes_per_row: stats.max_row_bytes,
            mode: MeasurementSetColumnWriteMode::Create,
            storage_manager: column.storage_manager,
            tile_shape: column.shapes.first().map(|shape| shape.tile_shape.clone()),
            create_source_column: None,
        })
        .collect::<Vec<_>>();
    columns.extend(
        scalar_columns
            .iter()
            .map(|column| MeasurementSetWriteColumnPlan {
                name: column.name.clone(),
                bytes_per_row: column.bytes_per_row(),
                mode: MeasurementSetColumnWriteMode::Create,
                storage_manager: MeasurementSetColumnStorage::Standard,
                tile_shape: None,
                create_source_column: None,
            }),
    );
    columns
}

#[cfg(test)]
mod review_tests {
    use super::*;

    #[test]
    fn with_selected_rows_rejects_duplicates_and_without_column_updates_resident_bytes() {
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
                    name: "FLAG".to_string(),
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
        .expect("plan")
        .with_skip_create_source_copy(true);

        assert!(
            plan.with_selected_rows(vec![0, 1, 0, 1]).is_none(),
            "duplicate rows must be rejected to prevent silent sparse-clone corruption"
        );

        let flag_only = plan.without_column("CORRECTED_DATA").expect("flag-only");
        assert_eq!(flag_only.batch_bytes(), 4 * 8);
        assert_eq!(
            flag_only.maximum_resident_bytes(),
            flag_only.batch_bytes() * (flag_only.queue_capacity + 1)
                + flag_only.tiled_column_buffer_bytes()
        );

        // Empty selection plan with batch_rows == 0 must not produce a 0-batch non-empty plan.
        let empty = MeasurementSetWritePlan::selected_row_mutation(
            Vec::new(),
            vec![MeasurementSetWriteColumnPlan {
                name: "FLAG".to_string(),
                bytes_per_row: 8,
                mode: MeasurementSetColumnWriteMode::Replace,
                storage_manager: MeasurementSetColumnStorage::Persisted,
                tile_shape: None,
                create_source_column: None,
            }],
            MeasurementSetWriteResources {
                available_bytes: 4,
                maximum_live_batches: 1,
                tiled_column_buffer_bytes: 0,
            },
        )
        .expect("empty selection plan");
        assert_eq!(empty.batch_rows(), 0);
        assert!(empty.with_selected_rows(vec![0]).is_none());

        // Create plans must not be mutated via without_column / with_selected_rows.
        let create = MeasurementSetWritePlan::visibility_creation(
            4,
            2,
            4,
            "VLA",
            MeasurementSetWriteResources {
                available_bytes: 64 * 1024 * 1024,
                maximum_live_batches: 2,
                tiled_column_buffer_bytes: 0,
            },
        )
        .expect("create plan");
        assert!(create.without_column("DATA").is_none());
        assert!(create.with_selected_rows(vec![0]).is_none());
    }

    #[test]
    fn selected_row_mutation_rejects_duplicate_self_clone_and_invalid_tile_shapes() {
        let resources = MeasurementSetWriteResources {
            available_bytes: 1024 * 1024,
            maximum_live_batches: 2,
            tiled_column_buffer_bytes: 0,
        };
        let col = |name: &str| MeasurementSetWriteColumnPlan {
            name: name.to_string(),
            bytes_per_row: 8,
            mode: MeasurementSetColumnWriteMode::Replace,
            storage_manager: MeasurementSetColumnStorage::Persisted,
            tile_shape: None,
            create_source_column: None,
        };
        assert!(
            MeasurementSetWritePlan::selected_row_mutation(
                vec![0],
                vec![col("FLAG"), col("FLAG")],
                resources,
            )
            .is_err()
        );
        assert!(
            MeasurementSetWritePlan::selected_row_mutation(vec![0], vec![col("")], resources)
                .is_err()
        );
        let self_clone = MeasurementSetWriteColumnPlan {
            name: "DATA".to_string(),
            bytes_per_row: 8,
            mode: MeasurementSetColumnWriteMode::Create,
            storage_manager: MeasurementSetColumnStorage::TiledShape,
            tile_shape: None,
            create_source_column: Some("DATA".to_string()),
        };
        assert!(
            MeasurementSetWritePlan::selected_row_mutation(vec![0], vec![self_clone], resources)
                .is_err()
        );
        let zero_tile = MeasurementSetWriteColumnPlan {
            name: "MODEL_DATA".to_string(),
            bytes_per_row: 8,
            mode: MeasurementSetColumnWriteMode::Create,
            storage_manager: MeasurementSetColumnStorage::TiledShape,
            tile_shape: Some(vec![2, 0, 4]),
            create_source_column: None,
        };
        assert!(
            MeasurementSetWritePlan::selected_row_mutation(vec![0], vec![zero_tile], resources)
                .is_err()
        );
    }

    #[test]
    fn variable_array_creation_validates_shapes_is_monotone_and_models_double_buffering() {
        let resources = MeasurementSetWriteResources {
            available_bytes: 64 * 1024 * 1024,
            maximum_live_batches: 2,
            tiled_column_buffer_bytes: 0,
        };
        // Rejects invalid tile rank (previously swallowed by variable_array_modeled_resident_bytes).
        let bad_tile = MeasurementSetArrayColumnPlan {
            name: "DATA".to_string(),
            value_type: StreamedTiledShapeValueType::Complex32,
            shapes: vec![MeasurementSetArrayShapePlan {
                cell_shape: vec![2, 4],
                row_count: 4,
                tile_shape: vec![2, 4], // missing row axis!
            }],
            storage_manager: MeasurementSetColumnStorage::TiledShape,
        };
        assert!(
            MeasurementSetWritePlan::variable_array_creation(
                4,
                vec![bad_tile],
                Vec::new(),
                resources,
            )
            .is_err()
        );

        // Rejects duplicate cell_shape, mismatched ranks, and path-separator names.
        let dup_shape = MeasurementSetArrayColumnPlan {
            name: "DATA".to_string(),
            value_type: StreamedTiledShapeValueType::Complex32,
            shapes: vec![
                MeasurementSetArrayShapePlan {
                    cell_shape: vec![2, 4],
                    row_count: 2,
                    tile_shape: vec![2, 4, 2],
                },
                MeasurementSetArrayShapePlan {
                    cell_shape: vec![2, 4],
                    row_count: 2,
                    tile_shape: vec![2, 4, 2],
                },
            ],
            storage_manager: MeasurementSetColumnStorage::TiledShape,
        };
        assert!(
            MeasurementSetWritePlan::variable_array_creation(
                4,
                vec![dup_shape],
                Vec::new(),
                resources,
            )
            .is_err()
        );

        let traversal = MeasurementSetArrayColumnPlan {
            name: "../evil".to_string(),
            value_type: StreamedTiledShapeValueType::Complex32,
            shapes: vec![MeasurementSetArrayShapePlan {
                cell_shape: vec![2, 4],
                row_count: 4,
                tile_shape: vec![2, 4, 4],
            }],
            storage_manager: MeasurementSetColumnStorage::TiledShape,
        };
        assert!(
            MeasurementSetWritePlan::variable_array_creation(
                4,
                vec![traversal],
                Vec::new(),
                resources,
            )
            .is_err()
        );

        // Monotonicity sweep under tight budgets + working-set guarantee.
        let col = MeasurementSetArrayColumnPlan {
            name: "DATA".to_string(),
            value_type: StreamedTiledShapeValueType::Complex32,
            shapes: vec![MeasurementSetArrayShapePlan {
                cell_shape: vec![2, 8],
                row_count: 64,
                tile_shape: vec![2, 8, 8],
            }],
            storage_manager: MeasurementSetColumnStorage::TiledShape,
        };
        let mut ever_ok = false;
        for avail in (0..=4096).step_by(32) {
            let res = MeasurementSetWritePlan::variable_array_creation(
                64,
                vec![col.clone()],
                Vec::new(),
                MeasurementSetWriteResources {
                    available_bytes: avail,
                    maximum_live_batches: 2,
                    tiled_column_buffer_bytes: 0,
                },
            );
            if let Ok(plan) = res {
                ever_ok = true;
                assert!(plan.maximum_resident_bytes() <= avail);
                // Must actually be accepted by StreamingTiledShapeWriter::create!
                let dir = tempfile::tempdir().expect("tempdir");
                let session =
                    MeasurementSetWriteSession::start(dir.path(), plan).expect("must start");
                drop(session);
            } else {
                assert!(
                    !ever_ok,
                    "variable_array_creation became non-monotone at available_bytes={avail}"
                );
            }
        }
        assert!(ever_ok);

        // Double-buffering: modeled resident bytes must cover StreamingTiledShapeWriter's spare band.
        let (_, single_banded) =
            StreamingTiledShapeWriter::resident_bytes(col.value_type, &col.layouts(), 64)
                .expect("resident_bytes");
        let plan = MeasurementSetWritePlan::variable_array_creation(
            64,
            vec![col.clone()],
            Vec::new(),
            resources,
        )
        .expect("large budget plan");
        let one_band_bytes = 2 * 8 * 8 * 8; // 1024 bytes
        assert!(
            plan.maximum_resident_bytes() >= single_banded + one_band_bytes + plan.batch_bytes(),
            "modeled resident {} must cover double-buffered spare band ({} + {} + {})",
            plan.maximum_resident_bytes(),
            single_banded,
            one_band_bytes,
            plan.batch_bytes()
        );
    }
}
