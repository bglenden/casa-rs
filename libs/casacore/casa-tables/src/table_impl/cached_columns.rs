// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

impl TableImpl {
    pub(crate) fn scalar_columns_owned(
        &self,
        columns: &[&str],
    ) -> Result<Option<ScalarColumnValueMap>, TableError> {
        if columns.is_empty() {
            return Ok(Some(HashMap::new()));
        }

        if let Some(loaded) = self.loaded_rows.get() {
            let mut values_by_column = std::collections::HashMap::with_capacity(columns.len());
            for &column in columns {
                let values = loaded
                    .rows
                    .iter()
                    .map(|row| match row.get(column) {
                        Some(Value::Scalar(scalar)) => Some(scalar.clone()),
                        _ => None,
                    })
                    .collect();
                values_by_column.insert(column.to_string(), values);
            }
            return Ok(Some(values_by_column));
        }

        let Some(source) = &self.lazy_rows else {
            return Ok(None);
        };

        let mut values_by_column = std::collections::HashMap::with_capacity(columns.len());
        let mut cold_requested = std::collections::HashSet::new();
        for &column in columns {
            if values_by_column.contains_key(column) || cold_requested.contains(column) {
                continue;
            }
            if self.is_unpersisted_added_column(column) {
                values_by_column.insert(
                    column.to_string(),
                    self.unpersisted_scalar_column_values(column),
                );
            } else if let Some(cached) = self
                .loaded_scalar_columns
                .get(column)
                .and_then(OnceLock::get)
            {
                values_by_column.insert(column.to_string(), cached.clone());
            } else {
                cold_requested.insert(column);
            }
        }
        if cold_requested.is_empty() {
            return Ok(Some(values_by_column));
        }

        let mut profiler = StorageProfiler::start(format!(
            "table_impl::load_scalar_columns_now path={} columns={cold_requested:?}",
            source.path.display()
        ));
        let row_hint = Some(source.row_count_hint as u64);
        let mut snapshot = match source.read_metadata.get() {
            Some(metadata) => CompositeStorage.load_plain_scalar_columns_filtered(
                &source.path,
                &metadata.table_dat,
                row_hint,
                Some(&cold_requested),
            ),
            None => CompositeStorage.load_named_scalar_columns_with_row_hint(
                &source.path,
                &cold_requested,
                row_hint,
            ),
        }
        .map_err(|err| {
            TableError::Storage(format!(
                "failed to load scalar columns {:?} for table {}: {err}",
                columns,
                source.path.display()
            ))
        })?;
        if let Some(profiler) = profiler.as_mut() {
            profiler.mark_with_detail(
                "storage_load_complete",
                Some(format!(
                    "row_count_hint={} requested_columns={} loaded_columns={}",
                    source.row_count_hint,
                    cold_requested.len(),
                    snapshot.columns.len(),
                )),
            );
        }
        for column in cold_requested {
            let mut values = snapshot
                .columns
                .remove(column)
                .unwrap_or_else(|| vec![None; source.row_count_hint]);
            if let Some(overrides) = self.scalar_edits(column) {
                for (row_index, value) in overrides.iter() {
                    if let Some(cell) = values.get_mut(row_index) {
                        *cell = Some(value.clone());
                    }
                }
            }
            if let Some(cached_column) = self.loaded_scalar_columns.get(column)
                && cached_column.get().is_none()
            {
                let _ = cached_column.set(values.clone());
            }
            values_by_column.insert(column.to_string(), values);
        }
        Ok(Some(values_by_column))
    }

    pub(crate) fn required_scalar_columns_owned(
        &self,
        columns: &[&str],
    ) -> Result<Option<RequiredScalarColumnValueMap>, TableError> {
        if columns.is_empty() {
            return Ok(Some(HashMap::new()));
        }

        if let Some(loaded) = self.loaded_rows.get() {
            let mut values_by_column = HashMap::with_capacity(columns.len());
            for &column in columns {
                let values = loaded
                    .rows
                    .iter()
                    .enumerate()
                    .map(|(row, row_value)| match row_value.get(column) {
                        Some(Value::Scalar(scalar)) => Ok(Some(scalar.clone())),
                        _ => Err(TableError::Storage(format!(
                            "required scalar column {column} row {row} is missing"
                        ))),
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                values_by_column.insert(
                    column.to_string(),
                    required_scalar_column_data_from_optional_scalars(
                        &values,
                        column,
                        self.schema.as_ref(),
                    )?,
                );
            }
            return Ok(Some(values_by_column));
        }

        let Some(source) = &self.lazy_rows else {
            return Ok(None);
        };

        let mut profiler = StorageProfiler::start(format!(
            "table_impl::load_required_scalar_columns_now path={} columns={columns:?}",
            source.path.display()
        ));
        let requested = columns
            .iter()
            .copied()
            .collect::<std::collections::HashSet<_>>();
        let row_hint = Some(source.row_count_hint as u64);
        let snapshot = match source.read_metadata.get() {
            Some(metadata) => CompositeStorage.load_plain_required_scalar_columns_filtered(
                &source.path,
                &metadata.table_dat,
                row_hint,
                &requested,
            ),
            None => CompositeStorage.load_named_required_scalar_columns_with_row_hint(
                &source.path,
                &requested,
                row_hint,
            ),
        }
        .map_err(|err| {
            TableError::Storage(format!(
                "failed to load required scalar columns {:?} for table {}: {err}",
                columns,
                source.path.display()
            ))
        })?;
        if let Some(profiler) = profiler.as_mut() {
            profiler.mark_with_detail(
                "storage_load_complete",
                Some(format!(
                    "row_count_hint={} requested_columns={} loaded_columns={}",
                    source.row_count_hint,
                    columns.len(),
                    snapshot.columns.len(),
                )),
            );
        }
        let mut values_by_column = snapshot.columns;
        for &column in columns {
            let Some(values) = values_by_column.get_mut(column) else {
                return Err(TableError::Storage(format!(
                    "required scalar column {column} was not loaded"
                )));
            };
            if required_scalar_column_data_len(values) != source.row_count_hint {
                return Err(TableError::Storage(format!(
                    "required scalar column {column} length {} does not match row count {}",
                    required_scalar_column_data_len(values),
                    source.row_count_hint
                )));
            }
            if let Some(overrides) = self.scalar_edits(column) {
                for (row_index, value) in overrides.iter() {
                    set_required_scalar_column_value(values, row_index, value, column)?;
                }
            }
        }
        Ok(Some(values_by_column))
    }

    pub(crate) fn scalar_cells_owned_for_rows(
        &self,
        row_indices: &[usize],
        column: &str,
    ) -> Result<Option<Vec<Option<ScalarValue>>>, TableError> {
        self.selected_scalar_cells(row_indices, column, false)
    }

    pub(crate) fn retained_copy_descriptor(&self) -> Option<&TableDatContents> {
        Some(&self.lazy_rows.as_ref()?.read_metadata.get()?.table_dat)
    }

    pub(crate) fn selected_scalar_cells(
        &self,
        row_indices: &[usize],
        column: &str,
        preserve_ism_defaults: bool,
    ) -> Result<Option<Vec<Option<ScalarValue>>>, TableError> {
        if let Some(loaded) = self.loaded_rows.get() {
            let values = row_indices
                .iter()
                .map(|&row_index| {
                    loaded
                        .rows
                        .get(row_index)
                        .and_then(|row| match row.get(column) {
                            Some(Value::Scalar(scalar)) => Some(scalar.clone()),
                            _ => None,
                        })
                })
                .collect();
            return Ok(Some(values));
        }

        if !preserve_ism_defaults
            && let Some(cached_column) = self.loaded_scalar_columns.get(column)
            && let Some(values) = cached_column.get()
        {
            let selected = row_indices
                .iter()
                .map(|&row_index| values.get(row_index).cloned().unwrap_or(None))
                .collect();
            return Ok(Some(selected));
        }

        let Some(source) = &self.lazy_rows else {
            return Ok(None);
        };
        if self.is_unpersisted_added_column(column) {
            let overrides = self.pending_scalar_cells.by_column.get(column);
            return Ok(Some(
                row_indices
                    .iter()
                    .map(|&row_index| overrides.and_then(|map| map.get(&row_index)).cloned())
                    .collect(),
            ));
        }

        let mut values =
            Self::load_scalar_column_rows_now(source, column, row_indices, preserve_ism_defaults)?;
        if let Some(overrides) = self.scalar_edits(column) {
            for (out_idx, &row_index) in row_indices.iter().enumerate() {
                if let Some(value) = overrides.get(row_index)
                    && let Some(cell) = values.get_mut(out_idx)
                {
                    *cell = Some(value.clone());
                }
            }
        }
        Ok(Some(values))
    }

    pub(crate) fn required_scalar_columns_owned_for_rows(
        &self,
        row_indices: &[usize],
        columns: &[&str],
    ) -> Result<Option<RequiredScalarColumnValueMap>, TableError> {
        if columns.is_empty() {
            return Ok(Some(HashMap::new()));
        }
        if self.loaded_rows.get().is_some() || self.lazy_rows.is_none() {
            let mut values_by_column = HashMap::with_capacity(columns.len());
            for &column in columns {
                let Some(values) = self.scalar_cells_owned_for_rows(row_indices, column)? else {
                    return Ok(None);
                };
                values_by_column.insert(
                    column.to_string(),
                    required_scalar_column_data_from_optional_scalars(
                        &values,
                        column,
                        self.schema.as_ref(),
                    )?,
                );
            }
            return Ok(Some(values_by_column));
        }

        let source = self
            .lazy_rows
            .as_ref()
            .expect("lazy source checked before selected scalar load");
        let Some(metadata) = source.try_read_plain_metadata()? else {
            if row_indices.is_empty() && self.schema.is_some() {
                let mut values_by_column = HashMap::with_capacity(columns.len());
                for &column in columns {
                    values_by_column.insert(
                        column.to_string(),
                        required_scalar_column_data_from_optional_scalars(
                            &[],
                            column,
                            self.schema.as_ref(),
                        )?,
                    );
                }
                return Ok(Some(values_by_column));
            }
            // Let the logical column reader resolve view and concatenation
            // rows. The manager fast path below uses plain-table indices.
            return Ok(None);
        };
        let requested = columns.iter().copied().collect::<HashSet<_>>();
        let mut values_by_column = CompositeStorage
            .load_named_required_scalar_column_rows_from_plain(
                &source.path,
                &metadata.table_dat,
                &requested,
                row_indices,
                Some(source.row_count_hint as u64),
            )
            .map_err(|err| {
                TableError::Storage(format!(
                    "failed to load required selected scalar columns {columns:?} from table {}: {err}",
                    source.path.display()
                ))
            })?
            .columns;
        for &column in columns {
            let values = values_by_column.get_mut(column).ok_or_else(|| {
                TableError::Storage(format!(
                    "required selected scalar column {column} was not loaded"
                ))
            })?;
            if required_scalar_column_data_len(values) != row_indices.len() {
                return Err(TableError::Storage(format!(
                    "required selected scalar column {column} length {} did not match selection length {}",
                    required_scalar_column_data_len(values),
                    row_indices.len()
                )));
            }
            if let Some(overrides) = self.scalar_edits(column) {
                for (out_idx, &row_index) in row_indices.iter().enumerate() {
                    if let Some(value) = overrides.get(row_index) {
                        set_required_scalar_column_value(values, out_idx, value, column)?;
                    }
                }
            }
        }
        Ok(Some(values_by_column))
    }

    pub(crate) fn try_required_scalar_columns_for_rows_into(
        &self,
        row_indices: &[usize],
        destinations: &mut [RequiredScalarColumnDestination<'_>],
    ) -> Result<bool, TableError> {
        if self.loaded_rows.get().is_some()
            || self.lazy_rows.is_none()
            || destinations
                .iter()
                .any(|destination| self.has_pending_scalar_cells(destination.column()))
            || (self.generation() != 0
                && destinations
                    .iter()
                    .any(|destination| self.has_loaded_scalar_column(destination.column())))
        {
            return Ok(false);
        }
        let source = self
            .lazy_rows
            .as_ref()
            .expect("lazy source checked before reusable selected scalar load");
        let Some(metadata) = source.try_read_plain_metadata()? else {
            return Ok(false);
        };
        CompositeStorage
            .fill_named_required_scalar_column_rows_from_plain(
                &source.path,
                &metadata.table_dat,
                row_indices,
                destinations,
            )
            .map_err(|err| {
                TableError::Storage(format!(
                    "failed to fill required selected scalar columns from table {}: {err}",
                    source.path.display()
                ))
            })?;
        Ok(true)
    }

    pub(crate) fn array_cell(
        &self,
        row_index: usize,
        column: &str,
    ) -> Result<LazyArrayLookup<'_>, TableError> {
        if let Some(loaded) = self.loaded_rows.get() {
            let Some(row) = loaded.rows.get(row_index) else {
                return Ok(LazyArrayLookup::Missing);
            };
            return Ok(match row.get(column) {
                Some(Value::Array(array)) => LazyArrayLookup::Hit(array),
                Some(_) => LazyArrayLookup::Unknown,
                None => LazyArrayLookup::Missing,
            });
        }

        let Some(source) = &self.lazy_rows else {
            return Ok(LazyArrayLookup::Unknown);
        };
        if let Some(overrides) = self.pending_array_cells.by_column.get(column)
            && let Some(value) = overrides.get(row_index)
        {
            return Ok(LazyArrayLookup::Hit(value));
        }
        if self.is_unpersisted_added_column(column) {
            return Ok(LazyArrayLookup::Missing);
        }

        let Some(buffered_column) = self.buffered_array_cells.get(column) else {
            return Ok(LazyArrayLookup::Unknown);
        };
        if buffered_column.get().is_none() {
            let _ = buffered_column.set(new_buffered_array_column(self.row_count()));
        }
        let buffered = buffered_column
            .get()
            .expect("buffered array column initialized before access");
        let Some(buffered_cell) = buffered.get(row_index) else {
            return Ok(LazyArrayLookup::Missing);
        };
        if buffered_cell.get().is_none() {
            let loaded = Self::load_array_column_rows_now(source, column, &[row_index])?;
            let value = loaded.into_iter().next().unwrap_or(None);
            let _ = buffered_cell.set(value);
        }
        match buffered_cell
            .get()
            .expect("buffered array cell initialized before access")
        {
            Some(value) => Ok(LazyArrayLookup::Hit(value)),
            None => Ok(LazyArrayLookup::Missing),
        }
    }

    pub(crate) fn array_cells_owned(
        &self,
        row_indices: &[usize],
        column: &str,
    ) -> Result<Option<Vec<Option<ArrayValue>>>, TableError> {
        if let Some(loaded) = self.loaded_rows.get() {
            let values = row_indices
                .iter()
                .map(|&row_index| {
                    loaded
                        .rows
                        .get(row_index)
                        .and_then(|row| match row.get(column) {
                            Some(Value::Array(array)) => Some(array.clone()),
                            _ => None,
                        })
                })
                .collect();
            return Ok(Some(values));
        }

        let Some(source) = &self.lazy_rows else {
            return Ok(None);
        };
        let overrides = self.pending_array_cells.by_column.get(column);
        if self.is_unpersisted_added_column(column) {
            return Ok(Some(
                row_indices
                    .iter()
                    .map(|&row_index| {
                        overrides
                            .and_then(|pending| pending.get(row_index))
                            .cloned()
                    })
                    .collect(),
            ));
        }
        if let Some(buffered_column) = self.buffered_array_cells.get(column) {
            if buffered_column.get().is_none() {
                let _ = buffered_column.set(new_buffered_array_column(self.row_count()));
            }
            let buffered = buffered_column
                .get()
                .expect("buffered array column initialized before selected-row access");
            let mut missing_rows = Vec::new();
            let mut seen_missing = HashSet::new();
            for &row_index in row_indices {
                if overrides.is_some_and(|pending| pending.get(row_index).is_some()) {
                    continue;
                }
                let Some(buffered_cell) = buffered.get(row_index) else {
                    continue;
                };
                if buffered_cell.get().is_none() && seen_missing.insert(row_index) {
                    missing_rows.push(row_index);
                }
            }
            if !missing_rows.is_empty() {
                let loaded = Self::load_array_column_rows_now(source, column, &missing_rows)?;
                for (row_index, value) in missing_rows.into_iter().zip(loaded) {
                    if let Some(buffered_cell) = buffered.get(row_index) {
                        let _ = buffered_cell.set(value);
                    }
                }
            }
            let values = row_indices
                .iter()
                .map(|&row_index| {
                    if let Some(value) = overrides.and_then(|pending| pending.get(row_index)) {
                        return Some(value.clone());
                    }
                    buffered
                        .get(row_index)
                        .and_then(|cell| cell.get())
                        .cloned()
                        .unwrap_or(None)
                })
                .collect();
            return Ok(Some(values));
        }
        let mut values = Self::load_array_column_rows_now(source, column, row_indices)?;
        if let Some(overrides) = overrides {
            for (out_idx, &row_index) in row_indices.iter().enumerate() {
                if let Some(value) = overrides.get(row_index)
                    && let Some(cell) = values.get_mut(out_idx)
                {
                    *cell = Some(value.clone());
                }
            }
        }

        Ok(Some(values))
    }

    pub(crate) fn array_cells_owned_uncached(
        &self,
        row_indices: &[usize],
        column: &str,
    ) -> Result<Option<Vec<Option<ArrayValue>>>, TableError> {
        if let Some(loaded) = self.loaded_rows.get() {
            let values = row_indices
                .iter()
                .map(|&row_index| {
                    loaded
                        .rows
                        .get(row_index)
                        .and_then(|row| match row.get(column) {
                            Some(Value::Array(array)) => Some(array.clone()),
                            _ => None,
                        })
                })
                .collect();
            return Ok(Some(values));
        }

        let Some(source) = &self.lazy_rows else {
            return Ok(None);
        };

        let overrides = self.pending_array_cells.by_column.get(column);
        if self.is_unpersisted_added_column(column) {
            return Ok(Some(
                row_indices
                    .iter()
                    .map(|&row_index| {
                        overrides
                            .and_then(|pending| pending.get(row_index))
                            .cloned()
                    })
                    .collect(),
            ));
        }

        let mut values = Self::load_array_column_rows_now(source, column, row_indices)?;
        if let Some(overrides) = overrides {
            for (out_idx, &row_index) in row_indices.iter().enumerate() {
                if let Some(value) = overrides.get(row_index)
                    && let Some(cell) = values.get_mut(out_idx)
                {
                    *cell = Some(value.clone());
                }
            }
        }

        Ok(Some(values))
    }

    fn lazy_typed_array_source(
        &self,
        column: &str,
        kind: &str,
    ) -> Result<&LazyRowsSource, TableError> {
        if self.loaded_rows.get().is_some() || self.rows_reshaped() {
            return Err(TableError::Storage(format!(
                "{column} {kind} require a lazy disk-backed table"
            )));
        }
        if self.has_pending_array_cells(column) {
            return Err(TableError::Storage(format!(
                "{column} {kind} do not support pending array-cell overrides"
            )));
        }
        self.lazy_rows.as_ref().ok_or_else(|| {
            TableError::Storage(format!("{column} {kind} require a lazy disk-backed table"))
        })
    }

    pub(crate) fn array_cells_2d_channel_range_typed_uncached(
        &self,
        row_indices: &[usize],
        column: &str,
        channel_start: usize,
        channel_count: usize,
    ) -> Result<Option<SelectedArray2DCells>, TableError> {
        let source = self.lazy_typed_array_source(column, "typed selected channel reads")?;
        Self::load_array_column_rows_2d_channel_range_typed_now(
            source,
            column,
            row_indices,
            channel_start,
            channel_count,
        )
    }

    pub(crate) fn array_cells_2d_channel_range_typed_uncached_into_with_session(
        &self,
        row_indices: &[usize],
        column: &str,
        channel_start: usize,
        channel_count: usize,
        destination: SelectedArray2DCellsMut<'_>,
        session: &mut crate::storage::TileReadSession,
    ) -> Result<Option<SelectedArray2DShape>, TableError> {
        let source = self.lazy_typed_array_source(column, "typed selected channel reads")?;
        Self::fill_array_column_rows_2d_channel_range_typed_now_with_session(
            source,
            column,
            row_indices,
            channel_start,
            channel_count,
            destination,
            session,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn array_cells_2d_channel_range_slice_uncached_into_with_session(
        &self,
        row_indices: &[usize],
        column: &str,
        channel_start: usize,
        channel_count: usize,
        destination: crate::storage::RowChannelSliceMut<'_>,
        session: &mut crate::storage::TileReadSession,
    ) -> Result<Option<SelectedArray2DShape>, TableError> {
        let source = self.lazy_typed_array_source(column, "typed selected channel reads")?;
        Self::fill_array_column_rows_2d_channel_range_slice_now_with_session(
            source,
            column,
            row_indices,
            channel_start,
            channel_count,
            destination,
            session,
        )
    }

    pub(crate) fn array_cells_1d_typed_uncached(
        &self,
        row_indices: &[usize],
        column: &str,
    ) -> Result<SelectedArray1DCells, TableError> {
        let source = self.lazy_typed_array_source(column, "typed selected 1-D reads")?;
        Self::load_array_column_rows_1d_typed_now(source, column, row_indices)
    }

    pub(crate) fn array_cells_1d_typed_uncached_into_with_session(
        &self,
        row_indices: &[usize],
        column: &str,
        destination: SelectedArray1DCellsMut<'_>,
        session: &mut crate::storage::TileReadSession,
    ) -> Result<SelectedArray1DShape, TableError> {
        let source = self.lazy_typed_array_source(column, "typed selected 1-D reads")?;
        Self::fill_array_column_rows_1d_typed_now_with_session(
            source,
            column,
            row_indices,
            destination,
            session,
        )
    }
}

fn required_scalar_column_data_len(values: &RequiredScalarColumnData) -> usize {
    match values {
        RequiredScalarColumnData::Bool(values) => values.len(),
        RequiredScalarColumnData::Int32(values) => values.len(),
        RequiredScalarColumnData::Float32(values) => values.len(),
        RequiredScalarColumnData::Float64(values) => values.len(),
    }
}

fn set_required_scalar_column_value(
    values: &mut RequiredScalarColumnData,
    row_index: usize,
    value: &ScalarValue,
    column: &str,
) -> Result<(), TableError> {
    match (values, value) {
        (RequiredScalarColumnData::Bool(values), ScalarValue::Bool(value)) => {
            let Some(slot) = values.get_mut(row_index) else {
                return Err(TableError::Storage(format!(
                    "required scalar column {column} override row {row_index} is out of bounds"
                )));
            };
            *slot = *value;
        }
        (RequiredScalarColumnData::Int32(values), ScalarValue::Int32(value)) => {
            let Some(slot) = values.get_mut(row_index) else {
                return Err(TableError::Storage(format!(
                    "required scalar column {column} override row {row_index} is out of bounds"
                )));
            };
            *slot = *value;
        }
        (RequiredScalarColumnData::Float32(values), ScalarValue::Float32(value)) => {
            let Some(slot) = values.get_mut(row_index) else {
                return Err(TableError::Storage(format!(
                    "required scalar column {column} override row {row_index} is out of bounds"
                )));
            };
            *slot = *value;
        }
        (RequiredScalarColumnData::Float64(values), ScalarValue::Float64(value)) => {
            let Some(slot) = values.get_mut(row_index) else {
                return Err(TableError::Storage(format!(
                    "required scalar column {column} override row {row_index} is out of bounds"
                )));
            };
            *slot = *value;
        }
        (_, other) => {
            return Err(TableError::Storage(format!(
                "required scalar column {column} override has incompatible type {:?}",
                other.primitive_type()
            )));
        }
    }
    Ok(())
}

fn required_scalar_column_data_from_optional_scalars(
    values: &[Option<ScalarValue>],
    column: &str,
    schema: Option<&TableSchema>,
) -> Result<RequiredScalarColumnData, TableError> {
    let Some(first) = values.iter().find_map(|value| value.as_ref()) else {
        if values.is_empty()
            && let Some(schema_column) = schema.and_then(|schema| schema.column(column))
            && matches!(schema_column.column_type(), ColumnType::Scalar)
        {
            return match schema_column.data_type() {
                Some(casa_core::PrimitiveType::Bool) => {
                    Ok(RequiredScalarColumnData::Bool(Vec::new()))
                }
                Some(casa_core::PrimitiveType::Int32) => {
                    Ok(RequiredScalarColumnData::Int32(Vec::new()))
                }
                Some(casa_core::PrimitiveType::Float32) => {
                    Ok(RequiredScalarColumnData::Float32(Vec::new()))
                }
                Some(casa_core::PrimitiveType::Float64) => {
                    Ok(RequiredScalarColumnData::Float64(Vec::new()))
                }
                Some(other) => Err(TableError::Storage(format!(
                    "required scalar column {column} has unsupported type {other:?}"
                ))),
                None => Err(TableError::Storage(format!(
                    "required scalar column {column} has no values"
                ))),
            };
        }
        return Err(TableError::Storage(format!(
            "required scalar column {column} has no values"
        )));
    };
    match first {
        ScalarValue::Bool(_) => values
            .iter()
            .enumerate()
            .map(|(row, value)| match value {
                Some(ScalarValue::Bool(value)) => Ok(*value),
                _ => Err(TableError::Storage(format!(
                    "required scalar column {column} row {row} is not Bool"
                ))),
            })
            .collect::<Result<Vec<_>, _>>()
            .map(RequiredScalarColumnData::Bool),
        ScalarValue::Int32(_) => values
            .iter()
            .enumerate()
            .map(|(row, value)| match value {
                Some(ScalarValue::Int32(value)) => Ok(*value),
                _ => Err(TableError::Storage(format!(
                    "required scalar column {column} row {row} is not Int32"
                ))),
            })
            .collect::<Result<Vec<_>, _>>()
            .map(RequiredScalarColumnData::Int32),
        ScalarValue::Float32(_) => values
            .iter()
            .enumerate()
            .map(|(row, value)| match value {
                Some(ScalarValue::Float32(value)) => Ok(*value),
                _ => Err(TableError::Storage(format!(
                    "required scalar column {column} row {row} is not Float32"
                ))),
            })
            .collect::<Result<Vec<_>, _>>()
            .map(RequiredScalarColumnData::Float32),
        ScalarValue::Float64(_) => values
            .iter()
            .enumerate()
            .map(|(row, value)| match value {
                Some(ScalarValue::Float64(value)) => Ok(*value),
                _ => Err(TableError::Storage(format!(
                    "required scalar column {column} row {row} is not Float64"
                ))),
            })
            .collect::<Result<Vec<_>, _>>()
            .map(RequiredScalarColumnData::Float64),
        other => Err(TableError::Storage(format!(
            "required scalar column {column} has unsupported type {:?}",
            other.primitive_type()
        ))),
    }
}

#[cfg(test)]
mod tests {
    use casa_core::{ArrayValue, PrimitiveType, RecordField, RecordValue, ScalarValue, Value};
    use ndarray::ArrayD;

    use crate::{
        ColumnOptions, ColumnSchema, DataManagerKind, RequiredScalarColumnValues, Table,
        TableOptions, TableSchema,
    };

    fn typed_scalar_schema() -> TableSchema {
        TableSchema::new(vec![
            ColumnSchema::scalar("b", PrimitiveType::Bool),
            ColumnSchema::scalar("i", PrimitiveType::Int32),
            ColumnSchema::scalar("f", PrimitiveType::Float32),
            ColumnSchema::scalar("d", PrimitiveType::Float64),
        ])
        .unwrap()
    }

    #[test]
    fn required_scalar_columns_empty_table_and_selection_match_lazy_and_resident() {
        let empty = Table::with_schema(typed_scalar_schema());
        let cols = empty
            .required_scalar_columns_owned(&["b", "i", "f", "d"])
            .unwrap();
        assert_eq!(cols["b"], RequiredScalarColumnValues::Bool(vec![]));
        assert_eq!(cols["i"], RequiredScalarColumnValues::Int32(vec![]));
        assert_eq!(cols["f"], RequiredScalarColumnValues::Float32(vec![]));
        assert_eq!(cols["d"], RequiredScalarColumnValues::Float64(vec![]));

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("req_empty_sel");
        let mut src = Table::with_schema(typed_scalar_schema());
        src.add_row(RecordValue::new(vec![
            RecordField::new("b", Value::Scalar(ScalarValue::Bool(true))),
            RecordField::new("i", Value::Scalar(ScalarValue::Int32(7))),
            RecordField::new("f", Value::Scalar(ScalarValue::Float32(1.5))),
            RecordField::new("d", Value::Scalar(ScalarValue::Float64(2.5))),
        ]))
        .unwrap();
        src.save(TableOptions::new(&path).with_data_manager(DataManagerKind::StandardStMan))
            .unwrap();

        let lazy = Table::open(TableOptions::new(&path)).unwrap();
        let lazy_empty = lazy
            .required_scalar_columns_owned_for_rows(&["b", "i", "f", "d"], &[])
            .unwrap();
        assert_eq!(
            lazy.required_scalar_columns_owned_for_rows(&[], &[])
                .unwrap()
                .len(),
            0
        );
        let _ = lazy.rows().unwrap();
        let resident_empty = lazy
            .required_scalar_columns_owned_for_rows(&["b", "i", "f", "d"], &[])
            .unwrap();
        assert_eq!(lazy_empty, resident_empty);
        assert_eq!(
            resident_empty["d"],
            RequiredScalarColumnValues::Float64(vec![])
        );
    }

    #[test]
    fn reserve_array_updates_does_not_block_typed_reads_or_loaded_sparse_save() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("reserve_ssm");
        let schema = TableSchema::new(vec![
            ColumnSchema::scalar("id", PrimitiveType::Int32),
            ColumnSchema::array_fixed("uvw", PrimitiveType::Float64, vec![3]),
        ])
        .unwrap();
        let mut table = Table::with_schema(schema);
        for row in 0..2 {
            table
                .add_row(RecordValue::new(vec![
                    RecordField::new("id", Value::Scalar(ScalarValue::Int32(row))),
                    RecordField::new(
                        "uvw",
                        Value::Array(ArrayValue::Float64(
                            ArrayD::from_shape_vec(vec![3], vec![row as f64, 1.0, 2.0]).unwrap(),
                        )),
                    ),
                ]))
                .unwrap();
        }
        table
            .save(TableOptions::new(&path).with_data_manager(DataManagerKind::StandardStMan))
            .unwrap();

        let mut reopened = Table::open(TableOptions::new(&path)).unwrap();
        reopened.reserve_array_cell_updates("uvw", 0);
        reopened.reserve_array_cell_updates("uvw", 4);
        assert!(
            reopened
                .column_accessor("uvw")
                .unwrap()
                .array_cells_1d_typed_uncached(&[0])
                .is_ok()
        );

        let updated =
            ArrayValue::Float64(ArrayD::from_shape_vec(vec![3], vec![9.0, 8.0, 7.0]).unwrap());
        reopened
            .set_cell(0, "uvw", Value::Array(updated.clone()))
            .unwrap();
        // Reserving after rows are resident must not inject an empty pending
        // slice that turns save_selected_rows into a no-op.
        reopened.reserve_array_cell_updates("uvw", 4);
        reopened
            .prepare_patch()
            .unwrap()
            .save_selected_rows(&["uvw"], &[0])
            .unwrap();

        let verified = Table::open(TableOptions::new(&path)).unwrap();
        assert_eq!(
            verified
                .column_accessor("uvw")
                .unwrap()
                .array_cell(0)
                .unwrap(),
            &updated
        );
    }

    #[test]
    fn unpersisted_added_columns_read_consistently_in_lazy_mode() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("added_lazy");
        let schema =
            TableSchema::new(vec![ColumnSchema::scalar("id", PrimitiveType::Int32)]).unwrap();
        let mut src = Table::with_schema(schema);
        for id in [1, 2] {
            src.add_row(RecordValue::new(vec![RecordField::new(
                "id",
                Value::Scalar(ScalarValue::Int32(id)),
            )]))
            .unwrap();
        }
        src.save(TableOptions::new(&path).with_data_manager(DataManagerKind::StandardStMan))
            .unwrap();

        let mut table = Table::open(TableOptions::new(&path)).unwrap();
        table
            .add_column(
                ColumnSchema::array_variable("vis", PrimitiveType::Float32, Some(1)),
                None,
            )
            .unwrap();
        table
            .add_column(
                ColumnSchema::scalar("opt", PrimitiveType::Int32)
                    .with_options(ColumnOptions {
                        undefined: true,
                        ..ColumnOptions::default()
                    })
                    .unwrap(),
                None,
            )
            .unwrap();

        let edited = ArrayValue::Float32(ArrayD::from_shape_vec(vec![2], vec![3.0, 4.0]).unwrap());
        {
            let mut row = table.row_accessor_mut().prepare(&["vis", "opt"]).unwrap();
            row.seek(1).unwrap();
            row.set_value_at(0, Value::Array(edited.clone())).unwrap();
            row.set_value_at(1, Value::Scalar(ScalarValue::Int32(55)))
                .unwrap();
            row.flush().unwrap();
        }

        assert!(!table.is_cell_defined(0, "vis").unwrap());
        assert!(table.is_cell_defined(1, "vis").unwrap());
        assert_eq!(table.array_shape(0, "vis").unwrap(), None);
        assert_eq!(table.array_shape(1, "vis").unwrap(), Some(vec![2]));
        assert_eq!(
            table
                .column_accessor("vis")
                .unwrap()
                .array_cells_owned(&[0, 1, 1])
                .unwrap(),
            vec![None, Some(edited.clone()), Some(edited.clone())]
        );
        assert_eq!(
            table
                .column_accessor("vis")
                .unwrap()
                .array_cells_owned_uncached(&[0, 1])
                .unwrap(),
            vec![None, Some(edited)]
        );
        let scalars = table.scalar_columns_owned(&["id", "opt"]).unwrap();
        assert_eq!(
            scalars["id"],
            vec![Some(ScalarValue::Int32(1)), Some(ScalarValue::Int32(2))]
        );
        assert_eq!(scalars["opt"], vec![None, Some(ScalarValue::Int32(55))]);
        assert_eq!(
            table
                .column_accessor("opt")
                .unwrap()
                .scalar_cells_owned_for_rows(&[0, 1])
                .unwrap(),
            vec![None, Some(ScalarValue::Int32(55))]
        );
        // Prepared read row works across persisted + unpersisted added column
        // without materializing rows.
        let mut prepared = table.row_accessor().prepare(&["id", "opt"]).unwrap();
        prepared.load(1).unwrap();
        assert_eq!(
            prepared.row().unwrap().get("opt"),
            Some(&Value::Scalar(ScalarValue::Int32(55)))
        );
        assert!(table.retained_cell_cache_bytes().is_some());
    }
}
