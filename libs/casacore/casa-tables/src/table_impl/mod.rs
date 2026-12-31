// SPDX-License-Identifier: LGPL-3.0-or-later
mod array_shapes;
mod dirty;
pub(crate) use dirty::DirtyChanges;
mod fixed_arrays;
#[cfg(test)]
mod pending_tests;
mod read_cache;

use std::collections::HashMap;
use std::collections::HashSet;
use std::mem::size_of;
use std::path::PathBuf;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, Ordering};

use casa_core::{ArrayValue, RecordValue, ScalarValue, Value};

use crate::schema::{ColumnType, TableSchema};
use crate::storage::{
    CompositeStorage, RequiredScalarColumnData, RetainedTableReadMetadata, StorageProfiler,
    TABLE_CONTROL_FILE, TableDatContents, TableDatResult, read_table_dat_dispatch,
};
use crate::table::{
    RequiredScalarColumnDestination, SelectedArray1DCells, SelectedArray1DCellsMut,
    SelectedArray1DShape, SelectedArray2DCells, SelectedArray2DCellsMut, SelectedArray2DShape,
    TableError,
};

mod cached_columns;
mod lazy_reads;

pub(crate) type ScalarColumnView<'a> = std::borrow::Cow<'a, [Option<ScalarValue>]>;
type ScalarColumnValueMap = HashMap<String, Vec<Option<ScalarValue>>>;
type RequiredScalarColumnValueMap = HashMap<String, RequiredScalarColumnData>;

#[derive(Debug)]
struct LazyRowsSource {
    path: PathBuf,
    row_count_hint: usize,
    read_metadata: OnceLock<RetainedTableReadMetadata>,
    opened_under_write_lock: Option<(u64, u64)>,
}

impl LazyRowsSource {
    fn read_metadata(&self) -> Result<&RetainedTableReadMetadata, TableError> {
        self.try_read_plain_metadata()?.ok_or_else(|| {
            TableError::Storage(format!(
                "typed selected reads require a plain table at {}",
                self.path.display()
            ))
        })
    }

    fn try_read_plain_metadata(&self) -> Result<Option<&RetainedTableReadMetadata>, TableError> {
        if self.read_metadata.get().is_none() {
            let control_path = self.path.join(TABLE_CONTROL_FILE);
            let parsed = read_table_dat_dispatch(&control_path).map_err(|error| {
                TableError::Storage(format!(
                    "failed to read control metadata for table {}: {error}",
                    self.path.display()
                ))
            })?;
            let table_dat = match parsed {
                TableDatResult::Plain(table_dat) => table_dat,
                TableDatResult::Ref(_) | TableDatResult::Concat(_) => return Ok(None),
            };
            let read_metadata =
                RetainedTableReadMetadata::open(&self.path, table_dat).map_err(|error| {
                    TableError::Storage(format!(
                        "failed to initialize retained read metadata for table {}: {error}",
                        self.path.display()
                    ))
                })?;
            let _ = self.read_metadata.set(read_metadata);
        }
        Ok(self.read_metadata.get())
    }

    fn plain_table_dat(&self) -> Result<&TableDatContents, TableError> {
        Ok(&self.read_metadata()?.table_dat)
    }
}

#[derive(Debug)]
struct LoadedRows {
    rows: Vec<RecordValue>,
    undefined_cells: Vec<HashSet<String>>,
}

#[derive(Debug, Default)]
struct PendingScalarCells {
    by_column: HashMap<String, HashMap<usize, ScalarValue>>,
}

// A full scalar read incorporates earlier sparse writes. Further writes
// update the column in place, so the original sparse values are no longer
// authoritative while that column is resident.
enum ScalarEdits<'a> {
    Cached(&'a [Option<ScalarValue>]),
    Sparse(&'a HashMap<usize, ScalarValue>),
}

impl<'a> ScalarEdits<'a> {
    fn get(&self, row: usize) -> Option<&'a ScalarValue> {
        match self {
            Self::Cached(values) => values.get(row)?.as_ref(),
            Self::Sparse(values) => values.get(&row),
        }
    }

    fn iter(&self) -> impl Iterator<Item = (usize, &ScalarValue)> {
        let (cached, sparse) = match self {
            Self::Cached(values) => (*values, None),
            Self::Sparse(values) => (&[][..], Some(*values)),
        };
        cached
            .iter()
            .enumerate()
            .filter_map(|(i, v)| Some((i, v.as_ref()?)))
            .chain(sparse.into_iter().flatten().map(|(&i, v)| (i, v)))
    }
}

#[derive(Debug, Default)]
struct PendingArrayColumn {
    rows: Vec<(usize, ArrayValue)>,
    // None while writes are ordered. Baseline-grouped edits revisit rows
    // out of order, so index the latest offset instead of searching every
    // preceding edit for each cell in the next read batch.
    latest: Option<HashMap<usize, usize>>,
}

impl PendingArrayColumn {
    fn insert(&mut self, row_index: usize, value: ArrayValue) {
        if let Some((last_row_index, last_value)) = self.rows.last_mut() {
            if *last_row_index == row_index {
                *last_value = value;
                return;
            }
            if self.latest.is_none() && *last_row_index > row_index {
                self.latest = Some(self.index_rows());
            }
        }
        if let Some(latest) = &mut self.latest {
            if let Some(&offset) = latest.get(&row_index) {
                self.rows[offset].1 = value;
                return;
            }
            latest.insert(row_index, self.rows.len());
        }
        self.rows.push((row_index, value));
    }

    fn index_rows(&self) -> HashMap<usize, usize> {
        self.rows
            .iter()
            .enumerate()
            .map(|(offset, (row, _))| (*row, offset))
            .collect()
    }

    fn get(&self, row_index: usize) -> Option<&ArrayValue> {
        if let Some(latest) = &self.latest {
            return Some(&self.rows[*latest.get(&row_index)?].1);
        }
        let index = self
            .rows
            .binary_search_by_key(&row_index, |(row, _)| *row)
            .ok()?;
        Some(&self.rows[index].1)
    }

    fn discard(&mut self, saved: &HashSet<usize>) {
        if saved.is_empty() {
            return;
        }
        let previous = self.rows.len();
        self.rows.retain(|(row, _)| !saved.contains(row));
        if self.latest.is_some() && self.rows.len() != previous {
            // Compaction moves offsets. Re-enable binary search once surviving
            // rows are strictly increasing.
            self.latest =
                (!self.rows.windows(2).all(|w| w[0].0 < w[1].0)).then(|| self.index_rows());
        }
    }

    fn reserve(&mut self, additional: usize) {
        self.rows.reserve(additional);
    }
}

#[derive(Debug, Default)]
struct PendingArrayCells {
    by_column: HashMap<String, PendingArrayColumn>,
}

type BufferedArrayColumn = Vec<OnceLock<Option<ArrayValue>>>;

pub(crate) enum LazyScalarLookup<'a> {
    Hit(&'a ScalarValue),
    Missing,
    Unknown,
}

pub(crate) enum LazyArrayLookup<'a> {
    Hit(&'a ArrayValue),
    Missing,
    Unknown,
}

fn lazy_scalar_column_store(
    schema: Option<&TableSchema>,
) -> HashMap<String, OnceLock<Vec<Option<ScalarValue>>>> {
    schema
        .into_iter()
        .flat_map(|schema| schema.columns())
        .filter(|column| matches!(column.column_type(), ColumnType::Scalar))
        .map(|column| (column.name().to_string(), OnceLock::new()))
        .collect()
}

fn lazy_buffered_array_cell_store(
    schema: Option<&TableSchema>,
) -> HashMap<String, OnceLock<BufferedArrayColumn>> {
    schema
        .into_iter()
        .flat_map(|schema| schema.columns())
        .filter(|column| matches!(column.column_type(), ColumnType::Array(_)))
        .map(|column| (column.name().to_string(), OnceLock::new()))
        .collect()
}

fn new_buffered_array_column(row_count: usize) -> BufferedArrayColumn {
    (0..row_count).map(|_| OnceLock::new()).collect()
}

// The caller validated a nonempty, strictly increasing list of original rows.
// Compact each parallel vector once and move the untouched tail as one block.
fn remove_sorted_indices<T>(values: &mut Vec<T>, indices: &[usize]) {
    let mut row = indices[0];
    let last = indices[indices.len() - 1];
    let mut removed = indices.iter().copied().peekable();
    values
        .extract_if(row..=last, |_| {
            let remove = removed.next_if_eq(&row).is_some();
            row += 1;
            remove
        })
        .for_each(drop);
}

fn eager_loaded_rows(
    rows: Vec<RecordValue>,
    mut undefined_cells: Vec<HashSet<String>>,
) -> LoadedRows {
    if undefined_cells.len() != rows.len() {
        undefined_cells = (0..rows.len()).map(|_| HashSet::new()).collect();
    }
    LoadedRows {
        rows,
        undefined_cells,
    }
}

fn apply_prepared_scalar_column(
    rows: &mut [RecordValue],
    column: &str,
    values: &[Option<ScalarValue>],
) {
    for (row_index, value) in values.iter().enumerate() {
        if let Some(value) = value
            && let Some(row) = rows.get_mut(row_index)
        {
            let value = Value::Scalar(value.clone());
            if let Some(cell) = row.get_mut(column) {
                *cell = value;
            } else {
                row.push(casa_core::RecordField::new(column, value));
            }
        }
    }
}

fn apply_prepared_scalar_overrides(
    rows: &mut [RecordValue],
    column: &str,
    values: &HashMap<usize, ScalarValue>,
) {
    for (&row_index, value) in values {
        if let Some(row) = rows.get_mut(row_index) {
            row.upsert(column.to_string(), Value::Scalar(value.clone()));
        }
    }
}

fn apply_prepared_array_overrides(
    rows: &mut [RecordValue],
    column: &str,
    values: &PendingArrayColumn,
) {
    for (row_index, value) in &values.rows {
        if let Some(row) = rows.get_mut(*row_index) {
            row.upsert(column.to_string(), Value::Array(value.clone()));
        }
    }
}

#[derive(Debug, Default)]
pub(crate) struct TableImpl {
    loaded_rows: OnceLock<LoadedRows>,
    loaded_scalar_columns: HashMap<String, OnceLock<Vec<Option<ScalarValue>>>>,
    pending_scalar_cells: PendingScalarCells,
    buffered_array_cells: HashMap<String, OnceLock<BufferedArrayColumn>>,
    pending_array_cells: PendingArrayCells,
    lazy_rows: Option<LazyRowsSource>,
    persisted_row_count: usize,
    keywords: RecordValue,
    private_keywords: RecordValue,
    column_keywords: HashMap<String, RecordValue>,
    schema: Option<TableSchema>,
    /// Counts the changes made to rows, cells, keywords and the schema
    /// through this value; every mutator advances it. A lock compares it
    /// with the value at the last flush to tell whether there is anything
    /// to write (casacore's `tableChanged`/`dataManChanged` flags).
    generation: u64,
    dirty: Option<std::sync::Mutex<dirty::DirtyChanges>>,
    /// Whether rows were added, inserted or removed since the rows were
    /// loaded or last saved in full, so that they no longer line up with
    /// the rows on disk. A partial in-place save refuses the table then
    /// (#880). It is atomic because a full save, which takes a shared
    /// borrow, clears it.
    rows_reshaped: AtomicBool,
}

impl TableImpl {
    /// The change count; see the `generation` field.
    pub(crate) fn generation(&self) -> u64 {
        self.generation
    }

    /// Whether the rows changed shape since they matched the disk; see the
    /// `rows_reshaped` field.
    pub(crate) fn rows_reshaped(&self) -> bool {
        self.rows_reshaped.load(Ordering::Relaxed)
    }

    /// Record that the rows on disk now match these rows, after a full save.
    pub(crate) fn note_rows_persisted(&self) {
        self.rows_reshaped.store(false, Ordering::Relaxed);
    }

    pub(super) fn is_unloaded_construction(&self) -> bool {
        self.lazy_rows.is_none() && !self.rows_are_loaded()
    }

    fn clear_lazy_column_caches(&mut self) {
        for cells in self.loaded_scalar_columns.values_mut() {
            *cells = OnceLock::new();
        }
        for cells in self.buffered_array_cells.values_mut() {
            *cells = OnceLock::new();
        }
    }

    pub(super) fn has_any_pending_array_cells(&self) -> bool {
        self.pending_array_cells
            .by_column
            .values()
            .any(|cells| !cells.rows.is_empty())
    }

    pub(super) fn unpersisted_scalar_column_values(
        &self,
        column: &str,
    ) -> Vec<Option<ScalarValue>> {
        let mut values = vec![None; self.row_count()];
        if let Some(overrides) = self.pending_scalar_cells.by_column.get(column) {
            for (&row, value) in overrides {
                if let Some(cell) = values.get_mut(row) {
                    *cell = Some(value.clone());
                }
            }
        }
        values
    }

    pub(crate) fn retained_lazy_metadata_heap_bytes(&self) -> Option<usize> {
        if self.loaded_rows.get().is_some() || self.lazy_rows.is_none() {
            return None;
        }
        self.lazy_rows.as_ref()?.read_metadata.get()?;
        self.retained_owned_metadata_heap_bytes()
    }

    pub(crate) fn retained_cell_cache_bytes(&self) -> Option<usize> {
        // Metadata readers have no need to retain a fully materialized row store.
        if self.loaded_rows.get().is_some() {
            return None;
        }
        let mut bytes = 0usize;
        for column in self
            .loaded_scalar_columns
            .values()
            .filter_map(OnceLock::get)
        {
            bytes = bytes.checked_add(
                column
                    .capacity()
                    .checked_mul(size_of::<Option<ScalarValue>>())?,
            )?;
            for value in column.iter().flatten() {
                if let ScalarValue::String(text) = value {
                    bytes = bytes.checked_add(text.capacity())?;
                }
            }
        }
        for column in self.buffered_array_cells.values().filter_map(OnceLock::get) {
            bytes = bytes.checked_add(
                column
                    .capacity()
                    .checked_mul(size_of::<OnceLock<Option<ArrayValue>>>())?,
            )?;
            for array in column.iter().filter_map(OnceLock::get).flatten() {
                bytes = bytes.checked_add(array.retained_heap_bytes()?)?;
            }
        }
        for column in self.pending_scalar_cells.by_column.values() {
            bytes = bytes.checked_add(
                column
                    .capacity()
                    .checked_mul(size_of::<(usize, ScalarValue)>())?,
            )?;
            for value in column.values() {
                if let ScalarValue::String(text) = value {
                    bytes = bytes.checked_add(text.capacity())?;
                }
            }
        }
        for column in self.pending_array_cells.by_column.values() {
            bytes = bytes.checked_add(
                column
                    .rows
                    .capacity()
                    .checked_mul(size_of::<(usize, ArrayValue)>())?,
            )?;
            if let Some(latest) = &column.latest {
                bytes =
                    bytes
                        .checked_add(latest.capacity().checked_mul(size_of::<(usize, usize)>())?)?;
            }
            for (_, array) in &column.rows {
                bytes = bytes.checked_add(array.retained_heap_bytes()?)?;
            }
        }
        Some(bytes)
    }

    pub(crate) fn retained_owned_metadata_heap_bytes(&self) -> Option<usize> {
        if self
            .loaded_scalar_columns
            .values()
            .any(|values| values.get().is_some())
            || self
                .buffered_array_cells
                .values()
                .any(|values| values.get().is_some())
            || !self.pending_scalar_cells.by_column.is_empty()
            || !self.pending_array_cells.by_column.is_empty()
        {
            return None;
        }

        let mut bytes = 0usize;
        if let Some(lazy_rows) = self.lazy_rows.as_ref() {
            bytes = bytes.checked_add(path_heap_bytes(&lazy_rows.path))?;
            if let Some(metadata) = lazy_rows.read_metadata.get() {
                bytes = bytes.checked_add(metadata.retained_heap_bytes()?)?;
            }
        }
        if let Some(rows) = self.loaded_rows.get() {
            bytes = bytes
                .checked_add(rows.rows.capacity().checked_mul(size_of::<RecordValue>())?)?
                .checked_add(
                    rows.undefined_cells
                        .capacity()
                        .checked_mul(size_of::<HashSet<String>>())?,
                )?;
            for row in &rows.rows {
                bytes = bytes.checked_add(row.retained_heap_bytes()?)?;
            }
            for undefined in &rows.undefined_cells {
                bytes =
                    bytes.checked_add(undefined.capacity().checked_mul(size_of::<String>())?)?;
                for name in undefined {
                    bytes = bytes.checked_add(name.capacity())?;
                }
            }
        }
        bytes = bytes
            .checked_add(string_keyed_map_heap_bytes(&self.loaded_scalar_columns)?)?
            .checked_add(string_keyed_map_heap_bytes(&self.buffered_array_cells)?)?
            .checked_add(string_keyed_map_heap_bytes(
                &self.pending_scalar_cells.by_column,
            )?)?
            .checked_add(string_keyed_map_heap_bytes(
                &self.pending_array_cells.by_column,
            )?)?
            .checked_add(self.keywords.retained_heap_bytes()?)?
            .checked_add(
                self.column_keywords
                    .capacity()
                    .checked_mul(size_of::<(String, RecordValue)>())?,
            )?;
        for (column, keywords) in &self.column_keywords {
            bytes = bytes
                .checked_add(column.capacity())?
                .checked_add(keywords.retained_heap_bytes()?)?;
        }
        if let Some(schema) = &self.schema {
            bytes = bytes.checked_add(schema.retained_heap_bytes()?)?;
        }
        bytes = bytes.checked_add(self.private_keywords.retained_heap_bytes()?)?;
        Some(bytes)
    }

    pub(crate) fn new() -> Self {
        let loaded_rows = OnceLock::new();
        loaded_rows
            .set(LoadedRows {
                rows: Vec::new(),
                undefined_cells: Vec::new(),
            })
            .expect("initialize empty row store");
        Self {
            loaded_rows,
            loaded_scalar_columns: HashMap::new(),
            pending_scalar_cells: PendingScalarCells::default(),
            buffered_array_cells: HashMap::new(),
            pending_array_cells: PendingArrayCells::default(),
            lazy_rows: None,
            persisted_row_count: 0,
            keywords: RecordValue::default(),
            private_keywords: RecordValue::default(),
            column_keywords: HashMap::new(),
            schema: None,
            generation: 0,
            dirty: None,
            rows_reshaped: AtomicBool::new(false),
        }
    }

    pub(crate) fn from_rows(rows: Vec<RecordValue>) -> Self {
        let persisted_row_count = rows.len();
        let loaded_rows = OnceLock::new();
        loaded_rows
            .set(eager_loaded_rows(rows, Vec::new()))
            .expect("initialize eager row store");
        Self {
            loaded_rows,
            loaded_scalar_columns: HashMap::new(),
            pending_scalar_cells: PendingScalarCells::default(),
            buffered_array_cells: HashMap::new(),
            pending_array_cells: PendingArrayCells::default(),
            lazy_rows: None,
            persisted_row_count,
            keywords: RecordValue::default(),
            private_keywords: RecordValue::default(),
            column_keywords: HashMap::new(),
            schema: None,
            generation: 0,
            dirty: None,
            rows_reshaped: AtomicBool::new(false),
        }
    }

    pub(crate) fn with_rows_keywords_and_schema(
        rows: Vec<RecordValue>,
        undefined_cells: Vec<HashSet<String>>,
        keywords: RecordValue,
        column_keywords: HashMap<String, RecordValue>,
        schema: Option<TableSchema>,
    ) -> Self {
        let persisted_row_count = rows.len();
        let loaded_rows = OnceLock::new();
        loaded_rows
            .set(eager_loaded_rows(rows, undefined_cells))
            .expect("initialize eager row store");
        Self {
            loaded_rows,
            loaded_scalar_columns: lazy_scalar_column_store(schema.as_ref()),
            pending_scalar_cells: PendingScalarCells::default(),
            buffered_array_cells: lazy_buffered_array_cell_store(schema.as_ref()),
            pending_array_cells: PendingArrayCells::default(),
            lazy_rows: None,
            persisted_row_count,
            keywords,
            private_keywords: RecordValue::default(),
            column_keywords,
            schema,
            generation: 0,
            dirty: None,
            rows_reshaped: AtomicBool::new(false),
        }
    }

    pub(crate) fn with_lazy_rows_keywords_and_schema(
        row_count: usize,
        keywords: RecordValue,
        column_keywords: HashMap<String, RecordValue>,
        schema: Option<TableSchema>,
        path: PathBuf,
        retained_read_metadata: Option<RetainedTableReadMetadata>,
    ) -> Self {
        let read_metadata = OnceLock::new();
        if let Some(retained_read_metadata) = retained_read_metadata {
            read_metadata
                .set(retained_read_metadata)
                .expect("initialize retained table read metadata");
        }
        Self {
            loaded_rows: OnceLock::new(),
            loaded_scalar_columns: lazy_scalar_column_store(schema.as_ref()),
            pending_scalar_cells: PendingScalarCells::default(),
            buffered_array_cells: lazy_buffered_array_cell_store(schema.as_ref()),
            pending_array_cells: PendingArrayCells::default(),
            lazy_rows: Some(LazyRowsSource {
                path,
                row_count_hint: row_count,
                read_metadata,
                opened_under_write_lock: None,
            }),
            persisted_row_count: row_count,
            keywords,
            private_keywords: RecordValue::default(),
            column_keywords,
            schema,
            generation: 0,
            dirty: None,
            rows_reshaped: AtomicBool::new(false),
        }
    }

    pub(crate) fn stamp_write_lock(&mut self, lock_id: u64, write_epoch: u64) {
        if let Some(source) = self.lazy_rows.as_mut() {
            source.opened_under_write_lock = Some((lock_id, write_epoch));
        }
    }

    pub(crate) fn opened_under_write_lock(&self) -> Option<(u64, u64)> {
        self.lazy_rows
            .as_ref()
            .and_then(|source| source.opened_under_write_lock)
    }

    pub(crate) fn with_unloaded_rows_keywords_and_schema(
        row_count: usize,
        keywords: RecordValue,
        column_keywords: HashMap<String, RecordValue>,
        schema: Option<TableSchema>,
    ) -> Self {
        Self {
            loaded_rows: OnceLock::new(),
            loaded_scalar_columns: lazy_scalar_column_store(schema.as_ref()),
            pending_scalar_cells: PendingScalarCells::default(),
            buffered_array_cells: lazy_buffered_array_cell_store(schema.as_ref()),
            pending_array_cells: PendingArrayCells::default(),
            lazy_rows: None,
            persisted_row_count: row_count,
            keywords,
            private_keywords: RecordValue::default(),
            column_keywords,
            schema,
            generation: 0,
            dirty: None,
            rows_reshaped: AtomicBool::new(false),
        }
    }

    pub(crate) fn with_private_keywords(mut self, private_keywords: RecordValue) -> Self {
        self.private_keywords = private_keywords;
        self
    }

    pub(crate) fn private_keywords(&self) -> &RecordValue {
        &self.private_keywords
    }

    pub(crate) fn rename_column_in_hypercolumns(&mut self, old: &str, new: &str) {
        crate::storage::hypercolumn::rename_in_hypercolumns(&mut self.private_keywords, old, new);
    }

    pub(crate) fn remove_column_from_hypercolumns(&mut self, name: &str) {
        crate::storage::hypercolumn::remove_from_hypercolumns(&mut self.private_keywords, &[name]);
    }

    pub(crate) fn add_row(&mut self, row: RecordValue) -> Result<(), TableError> {
        if self.is_unloaded_construction() && self.persisted_row_count > 0 {
            return Err(TableError::Storage(
                "cannot append rows to an unloaded construction descriptor".into(),
            ));
        }
        let loaded = self.ensure_loaded_mut()?;
        let first = loaded.rows.len();
        loaded.rows.push(row);
        loaded.undefined_cells.push(HashSet::new());
        self.persisted_row_count = loaded.rows.len();
        self.lazy_rows = None;
        self.clear_lazy_column_caches();
        *self.rows_reshaped.get_mut() = true;
        self.note_row_append(first);
        Ok(())
    }

    pub(crate) fn rows(&self) -> Result<&[RecordValue], TableError> {
        Ok(self.ensure_loaded()?.rows.as_slice())
    }

    pub(crate) fn prepared_rows(
        &self,
        columns: &[&str],
    ) -> Result<Option<Vec<RecordValue>>, TableError> {
        if self.loaded_rows.get().is_some() {
            return Ok(None);
        }

        let Some(source) = &self.lazy_rows else {
            return Ok(None);
        };
        if columns
            .iter()
            .any(|column| self.is_unpersisted_added_column(column))
        {
            return Ok(None);
        }

        let storage = CompositeStorage;
        let row_hint = Some(source.row_count_hint as u64);
        let mut rows = match source.read_metadata.get() {
            Some(metadata) => storage.load_plain_selected_columns(
                &source.path,
                &metadata.table_dat,
                columns,
                row_hint,
            ),
            None => storage.load_selected_columns_with_row_hint(&source.path, columns, row_hint),
        }
        .map_err(|err| {
            TableError::Storage(format!(
                "failed to load prepared rows for table {}: {err}",
                source.path.display()
            ))
        })?
        .rows;

        if self.generation() != 0 {
            for &column in columns {
                if let Some(cached_column) = self.loaded_scalar_columns.get(column)
                    && let Some(values) = cached_column.get()
                {
                    apply_prepared_scalar_column(&mut rows, column, values);
                } else if let Some(overrides) = self.pending_scalar_cells.by_column.get(column) {
                    apply_prepared_scalar_overrides(&mut rows, column, overrides);
                }
                if let Some(overrides) = self.pending_array_cells.by_column.get(column) {
                    apply_prepared_array_overrides(&mut rows, column, overrides);
                }
            }
        }

        Ok(Some(rows))
    }

    pub(crate) fn undefined_cells(&self) -> Result<&[HashSet<String>], TableError> {
        Ok(self.ensure_loaded()?.undefined_cells.as_slice())
    }

    pub(crate) fn undefined_cells_mut(&mut self) -> Result<&mut [HashSet<String>], TableError> {
        self.ensure_loaded_mut()?;
        self.note_change();
        Ok(self
            .loaded_rows
            .get_mut()
            .expect("row store initialized before mutable access")
            .undefined_cells
            .as_mut_slice())
    }

    pub(crate) fn row_count(&self) -> usize {
        self.loaded_rows
            .get()
            .map_or(self.persisted_row_count, |loaded| loaded.rows.len())
    }

    pub(crate) fn row(&self, row_index: usize) -> Result<Option<&RecordValue>, TableError> {
        Ok(self.ensure_loaded()?.rows.get(row_index))
    }

    pub(crate) fn row_mut(
        &mut self,
        row_index: usize,
    ) -> Result<Option<&mut RecordValue>, TableError> {
        if self.is_unloaded_construction() {
            return Ok(None);
        }
        let row_count = self.ensure_loaded_mut()?.rows.len();
        if row_index >= row_count {
            return Ok(None);
        }
        self.note_row_change(row_index);
        Ok(self
            .loaded_rows
            .get_mut()
            .and_then(|loaded| loaded.rows.get_mut(row_index)))
    }

    pub(crate) fn rows_mut(&mut self) -> Result<&mut [RecordValue], TableError> {
        self.ensure_loaded_mut()?;
        self.note_change();
        Ok(self
            .loaded_rows
            .get_mut()
            .expect("row store initialized before mutable access")
            .rows
            .as_mut_slice())
    }

    pub(crate) fn set_cached_scalar_cell(
        &mut self,
        row_index: usize,
        column: &str,
        value: ScalarValue,
    ) -> Result<Option<ScalarValue>, TableError> {
        if let Some(loaded_rows) = self.loaded_rows.get_mut() {
            // Cells written before the rows were loaded are in them now; an
            // older value must not be saved over this one.
            self.pending_scalar_cells.by_column.clear();
            self.pending_array_cells.by_column.clear();
            let Some(row) = loaded_rows.rows.get_mut(row_index) else {
                return Ok(Some(value));
            };
            row.upsert(column.to_string(), Value::Scalar(value));
            if let Some(undefined) = loaded_rows.undefined_cells.get_mut(row_index) {
                undefined.remove(column);
            }
            self.note_cell_change(row_index, column);
            return Ok(None);
        }

        if self.lazy_rows.is_none() || row_index >= self.row_count() {
            return Ok(Some(value));
        }

        if let Some(cached_column) = self.loaded_scalar_columns.get_mut(column)
            && cached_column.get().is_some()
        {
            let column_values = cached_column
                .get_mut()
                .expect("scalar column initialized before mutable access");
            let Some(cell) = column_values.get_mut(row_index) else {
                return Ok(Some(value));
            };
            *cell = Some(value);
            self.note_cell_change(row_index, column);
            return Ok(None);
        }

        self.pending_scalar_cells
            .by_column
            .entry(column.to_string())
            .or_default()
            .insert(row_index, value);
        self.note_cell_change(row_index, column);
        Ok(None)
    }

    pub(crate) fn set_cached_array_cell(
        &mut self,
        row_index: usize,
        column: &str,
        value: ArrayValue,
    ) -> Result<Option<ArrayValue>, TableError> {
        if let Some(loaded_rows) = self.loaded_rows.get_mut() {
            // As in `set_cached_scalar_cell`.
            self.pending_scalar_cells.by_column.clear();
            self.pending_array_cells.by_column.clear();
            let Some(row) = loaded_rows.rows.get_mut(row_index) else {
                return Ok(Some(value));
            };
            row.upsert(column.to_string(), Value::Array(value));
            if let Some(undefined) = loaded_rows.undefined_cells.get_mut(row_index) {
                undefined.remove(column);
            }
            self.note_cell_change(row_index, column);
            return Ok(None);
        }

        if self.lazy_rows.is_none() || row_index >= self.row_count() {
            return Ok(Some(value));
        }

        if let Some(buffered_slot) = self
            .buffered_array_cells
            .get_mut(column)
            .and_then(OnceLock::get_mut)
            .and_then(|cells| cells.get_mut(row_index))
        {
            buffered_slot.take();
        }
        if let Some(pending) = self.pending_array_cells.by_column.get_mut(column) {
            pending.insert(row_index, value);
        } else {
            self.pending_array_cells
                .by_column
                .entry(column.to_string())
                .or_default()
                .insert(row_index, value);
        }
        self.note_cell_change(row_index, column);
        Ok(None)
    }

    pub(crate) fn reserve_pending_array_cells(&mut self, column: &str, additional: usize) {
        if additional == 0 || self.loaded_rows.get().is_some() {
            return;
        }
        self.pending_array_cells
            .by_column
            .entry(column.to_string())
            .or_default()
            .reserve(additional);
    }

    pub(crate) fn pending_scalar_cells<'a>(
        &'a self,
        column: &'a str,
    ) -> Option<impl Fn(usize) -> Option<&'a ScalarValue>> {
        let edits = self.scalar_edits(column)?;
        // Reading the rows does not prevent a sparse save. After row access
        // the row store owns the current value, even if the cache still exists.
        let loaded = self.loaded_rows.get();
        Some(move |index: usize| match loaded {
            Some(rows) => match rows.rows.get(index)?.get(column)? {
                Value::Scalar(value) => Some(value),
                _ => None,
            },
            None => edits.get(index),
        })
    }

    fn scalar_edits(&self, column: &str) -> Option<ScalarEdits<'_>> {
        if self.generation() != 0
            && let Some(values) = self
                .loaded_scalar_columns
                .get(column)
                .and_then(OnceLock::get)
        {
            return Some(ScalarEdits::Cached(values));
        }
        self.pending_scalar_cells
            .by_column
            .get(column)
            .filter(|cells| !cells.is_empty())
            .map(ScalarEdits::Sparse)
    }

    pub(crate) fn pending_array_cells(&self, column: &str) -> Option<&[(usize, ArrayValue)]> {
        self.pending_array_cells
            .by_column
            .get(column)
            .filter(|cells| !cells.rows.is_empty())
            .map(|cells| cells.rows.as_slice())
    }

    // The dirty set still names every unpublished cell, including edits made
    // directly to the warm column. Move only these cells back to sparse storage.
    fn discard_scalar_cells(&mut self, column: &str, saved: &HashSet<usize>) {
        let pending = &mut self.pending_scalar_cells.by_column;
        let Some(cached) = self
            .loaded_scalar_columns
            .get_mut(column)
            .filter(|c| c.get().is_some())
        else {
            if let Some(values) = pending.get_mut(column) {
                values.retain(|row, _| !saved.contains(row));
                if values.is_empty() {
                    pending.remove(column);
                }
            }
            return;
        };
        let Some(dirty) = self.dirty.as_mut() else {
            if let Some(values) = pending.get_mut(column) {
                values.retain(|row, _| !saved.contains(row));
                if values.is_empty() {
                    pending.remove(column);
                }
            }
            if self.generation == 0 {
                cached.take();
            }
            return;
        };
        let mut sparse = pending.remove(column).unwrap_or_default();
        let Some(rows) = dirty
            .get_mut()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .cells
            .get(column)
        else {
            cached.take();
            return;
        };
        let remaining = rows.iter().filter(|row| !saved.contains(row)).count();
        if remaining == 0 {
            cached.take();
            return;
        }
        let values = cached.get_mut().expect("initialized scalar column");
        // A dense set of outstanding edits can cost more to index by row
        // than to keep in place, even before hash-table overhead.
        if remaining.saturating_mul(size_of::<(usize, ScalarValue)>())
            >= std::mem::size_of_val(values.as_slice())
        {
            return;
        }
        sparse.clear();
        sparse.reserve(remaining);
        for &row in rows {
            if !saved.contains(&row)
                && let Some(value) = values.get_mut(row).and_then(Option::take)
            {
                sparse.insert(row, value);
            }
        }
        if !sparse.is_empty() {
            pending.insert(column.to_owned(), sparse);
        }
        cached.take();
    }

    pub(crate) fn discard_pending_cell_updates(&mut self, columns: &[&str], rows: &[usize]) {
        let rows = rows.iter().copied().collect::<HashSet<_>>();
        for column in columns {
            self.discard_scalar_cells(column, &rows);
            if let Some(values) = self.pending_array_cells.by_column.get_mut(*column) {
                values.discard(&rows);
                if values.rows.is_empty() {
                    self.pending_array_cells.by_column.remove(*column);
                }
            }
            // Persisted values are now authoritative. Drop any lazy read cache
            // populated before the mutation so subsequent access observes the
            // just-written cells and long sessions release completed payloads.
            if let Some(values) = self.buffered_array_cells.get_mut(*column) {
                *values = OnceLock::new();
            }
        }
    }

    pub(crate) fn undefined_for_row_mut(
        &mut self,
        row_index: usize,
    ) -> Result<Option<&mut HashSet<String>>, TableError> {
        if self.is_unloaded_construction() {
            return Ok(None);
        }
        let row_count = self.ensure_loaded_mut()?.rows.len();
        if row_index >= row_count {
            return Ok(None);
        }
        self.note_row_change(row_index);
        Ok(self
            .loaded_rows
            .get_mut()
            .and_then(|loaded| loaded.undefined_cells.get_mut(row_index)))
    }

    pub(crate) fn remove_rows(&mut self, indices: &[usize]) -> Result<(), TableError> {
        let Some(&first) = indices.first() else {
            return Ok(());
        };
        // A construction descriptor has an output count but no source rows.
        if self.is_unloaded_construction() {
            return Err(TableError::RowOutOfBounds {
                row_index: first,
                row_count: 0,
            });
        }
        let loaded = self.ensure_loaded_mut()?;
        let row_count = loaded.rows.len();
        for (pos, &index) in indices.iter().enumerate() {
            if index >= row_count {
                return Err(TableError::RowOutOfBounds {
                    row_index: index,
                    row_count,
                });
            }
            if pos > 0 && index <= indices[pos - 1] {
                return Err(TableError::InvalidRowRange {
                    start: indices[pos - 1],
                    end: index,
                    row_count,
                });
            }
        }
        // Strictly increasing indices filling the suffix only remove tail rows.
        if indices.len() == row_count - first {
            for _ in indices {
                loaded.undefined_cells.pop();
                loaded.rows.pop();
            }
        } else if indices.len() <= 2 {
            // Avoid scanning the gap between two removals.
            for &index in indices.iter().rev() {
                loaded.undefined_cells.remove(index);
                loaded.rows.remove(index);
            }
        } else {
            remove_sorted_indices(&mut loaded.rows, indices);
            remove_sorted_indices(&mut loaded.undefined_cells, indices);
        }
        self.persisted_row_count = loaded.rows.len();
        self.lazy_rows = None;
        self.clear_lazy_column_caches();
        *self.rows_reshaped.get_mut() = true;
        self.note_change();
        Ok(())
    }

    pub(crate) fn insert_row(&mut self, index: usize, row: RecordValue) -> Result<(), TableError> {
        if self.is_unloaded_construction() {
            if index > 0 {
                return Err(TableError::RowOutOfBounds {
                    row_index: index,
                    row_count: 0,
                });
            }
            if self.persisted_row_count > 0 {
                return Err(TableError::Storage(
                    "cannot insert rows into an unloaded construction descriptor".into(),
                ));
            }
        }
        let loaded = self.ensure_loaded_mut()?;
        let row_count = loaded.rows.len();
        if index > row_count {
            return Err(TableError::RowOutOfBounds {
                row_index: index,
                row_count,
            });
        }
        loaded.rows.insert(index, row);
        loaded.undefined_cells.insert(index, HashSet::new());
        self.persisted_row_count = loaded.rows.len();
        self.lazy_rows = None;
        self.clear_lazy_column_caches();
        *self.rows_reshaped.get_mut() = true;
        self.note_change();
        Ok(())
    }

    pub(crate) fn keywords(&self) -> &RecordValue {
        &self.keywords
    }

    pub(crate) fn keywords_mut(&mut self) -> &mut RecordValue {
        self.note_table_keywords_change();
        &mut self.keywords
    }

    pub(crate) fn replace_keyword_records(
        &mut self,
        keywords: RecordValue,
        column_keywords: HashMap<String, RecordValue>,
    ) {
        self.keywords = keywords;
        self.column_keywords = column_keywords;
    }

    pub(crate) fn column_keywords(&self, column: &str) -> Option<&RecordValue> {
        self.column_keywords.get(column)
    }

    pub(crate) fn set_column_keywords(&mut self, column: String, keywords: RecordValue) {
        self.note_metadata_change();
        self.column_keywords.insert(column, keywords);
    }

    pub(crate) fn all_column_keywords(&self) -> &HashMap<String, RecordValue> {
        &self.column_keywords
    }

    pub(crate) fn remove_column_keywords(&mut self, column: &str) -> Option<RecordValue> {
        self.note_metadata_change();
        self.column_keywords.remove(column)
    }

    pub(crate) fn rename_column_keywords(&mut self, old: &str, new: String) {
        self.note_metadata_change();
        if let Some(kw) = self.column_keywords.remove(old) {
            self.column_keywords.insert(new, kw);
        }
    }

    pub(crate) fn schema(&self) -> Option<&TableSchema> {
        self.schema.as_ref()
    }

    pub(crate) fn set_schema(&mut self, schema: Option<TableSchema>) {
        self.note_change();
        self.install_schema(schema);
    }

    pub(crate) fn install_added_column(
        &mut self,
        schema: TableSchema,
        column: &str,
        default: Option<Value>,
    ) -> Result<(), TableError> {
        if default.is_some() {
            if self.is_unloaded_construction() && self.persisted_row_count > 0 {
                return Err(TableError::Storage(
                    "cannot populate default column values on an unloaded construction descriptor"
                        .into(),
                ));
            }
            self.ensure_loaded_mut()?;
        }
        self.note_column_added(column);
        self.install_schema(Some(schema));
        if let Some(value) = default {
            let loaded = self
                .loaded_rows
                .get_mut()
                .expect("row store initialized before adding default column values");
            for row in &mut loaded.rows {
                row.push(casa_core::RecordField::new(column, value.clone()));
            }
        }
        Ok(())
    }

    fn install_schema(&mut self, schema: Option<TableSchema>) {
        // The schema can replace a cache before the rows are loaded. Return
        // warm scalar edits—both earlier sparse slots (even after a flush) and
        // unpersisted in-place edits—to sparse storage before rebuilding caches.
        if !self.rows_are_loaded() {
            let dirty = self.dirty.as_mut().map(|dirty| {
                dirty
                    .get_mut()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
            });
            for (column, cached) in &mut self.loaded_scalar_columns {
                let Some(mut values) = cached.take() else {
                    continue;
                };
                if let Some(edits) = self.pending_scalar_cells.by_column.get_mut(column) {
                    for (&row, edit) in edits {
                        if let Some(value) = values.get_mut(row).and_then(Option::take) {
                            *edit = value;
                        }
                    }
                }
                match dirty.as_deref() {
                    Some(dirty) => {
                        if let Some(rows) = dirty.cells.get(column) {
                            let edits = self
                                .pending_scalar_cells
                                .by_column
                                .entry(column.clone())
                                .or_default();
                            for &row in rows {
                                if let Some(value) = values.get_mut(row).and_then(Option::take) {
                                    edits.insert(row, value);
                                }
                            }
                            if edits.is_empty() {
                                self.pending_scalar_cells.by_column.remove(column);
                            }
                        }
                    }
                    None if self.generation != 0 => {
                        let edits = self
                            .pending_scalar_cells
                            .by_column
                            .entry(column.clone())
                            .or_default();
                        for (row, value) in values.into_iter().enumerate() {
                            if let Some(value) = value {
                                edits.insert(row, value);
                            }
                        }
                        if edits.is_empty() {
                            self.pending_scalar_cells.by_column.remove(column);
                        }
                    }
                    None => {}
                }
            }
        }
        self.loaded_scalar_columns = lazy_scalar_column_store(schema.as_ref());
        self.buffered_array_cells = lazy_buffered_array_cell_store(schema.as_ref());
        self.schema = schema;
    }

    pub(crate) fn refresh_read_metadata(
        &mut self,
        table_dat: TableDatContents,
    ) -> Result<(), TableError> {
        if let Some(source) = self.lazy_rows.as_mut() {
            source.read_metadata.take();
            let metadata =
                RetainedTableReadMetadata::open(&source.path, table_dat).map_err(|error| {
                    TableError::Storage(format!(
                        "failed to refresh read metadata for table {}: {error}",
                        source.path.display()
                    ))
                })?;
            source
                .read_metadata
                .set(metadata)
                .expect("read metadata cleared before refreshing");
        }
        Ok(())
    }

    pub(crate) fn rows_are_loaded(&self) -> bool {
        self.loaded_rows.get().is_some()
    }

    #[cfg(test)]
    pub(crate) fn has_loaded_rows(&self) -> bool {
        self.rows_are_loaded()
    }

    #[cfg(test)]
    pub(crate) fn has_loaded_array_column(&self, _column: &str) -> bool {
        false
    }

    #[cfg(test)]
    pub(crate) fn has_buffered_array_column(&self, column: &str) -> bool {
        self.buffered_array_cells
            .get(column)
            .is_some_and(|cached| cached.get().is_some())
    }

    #[cfg(any(unix, test))]
    pub(crate) fn has_cached_control_metadata(&self) -> bool {
        self.lazy_rows
            .as_ref()
            .is_some_and(|source| source.read_metadata.get().is_some())
    }

    #[cfg(test)]
    pub(crate) fn cached_tiled_header_count(&self) -> usize {
        self.lazy_rows
            .as_ref()
            .and_then(|source| source.read_metadata.get())
            .map_or(0, |metadata| metadata.tiled.cached_header_count())
    }

    #[cfg(test)]
    pub(crate) fn cached_control_metadata_heap_bytes(&self) -> usize {
        self.lazy_rows
            .as_ref()
            .and_then(|source| source.read_metadata.get())
            .and_then(|metadata| metadata.table_dat.retained_heap_bytes())
            .unwrap_or(0)
    }

    #[cfg(test)]
    pub(crate) fn cached_tiled_header_heap_bytes(&self) -> usize {
        self.lazy_rows
            .as_ref()
            .and_then(|source| source.read_metadata.get())
            .and_then(|metadata| metadata.tiled.retained_heap_bytes())
            .unwrap_or(0)
    }

    pub(crate) fn has_loaded_scalar_column(&self, column: &str) -> bool {
        self.loaded_scalar_columns
            .get(column)
            .is_some_and(|cached| cached.get().is_some())
    }

    pub(crate) fn has_pending_array_cells(&self, column: &str) -> bool {
        self.pending_array_cells
            .by_column
            .get(column)
            .is_some_and(|cells| !cells.rows.is_empty())
    }

    pub(crate) fn has_pending_scalar_cells(&self, column: &str) -> bool {
        self.pending_scalar_cells
            .by_column
            .get(column)
            .is_some_and(|cells| !cells.is_empty())
    }
}

pub(crate) fn path_heap_bytes(path: &std::path::Path) -> usize {
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt;
        path.as_os_str().as_bytes().len()
    }
    #[cfg(not(unix))]
    {
        path.as_os_str().to_string_lossy().len()
    }
}

fn string_keyed_map_heap_bytes<V>(map: &HashMap<String, V>) -> Option<usize> {
    map.capacity()
        .checked_mul(size_of::<(String, V)>())?
        .checked_add(
            map.keys()
                .try_fold(0_usize, |bytes, key| bytes.checked_add(key.capacity()))?,
        )
}
