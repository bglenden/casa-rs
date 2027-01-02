// SPDX-License-Identifier: LGPL-3.0-or-later
//! Read and write physical MAIN tables in aggregate row order.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use casa_core::ArrayValue;
use casa_ms::{
    MeasurementSet, MsError, MsResult, MsSelection, MsSelectionError, ResolvedMsSelectionRow,
};
use casa_tables::{
    RequiredScalarColumnValues, RowChannelSliceMut, Table, TablePartNames, TableWriteLock,
    TileReadSession,
};

use crate::solve::grouping::VisibilityModels;
use crate::uvsub::visibility_model_source_paths;
use crate::weight_spectra::has_column;

use super::compute::PackedUpdates;
use super::output::Output;
use super::{
    RowUpdate, StatWtChannelBin, StatWtOptions, StatWtWriteScratch, persist_flag_rows,
    persist_packed_updates, persist_updates,
};

const LEGACY_COLUMNS: [&str; 2] = ["WEIGHT", "SIGMA"];

/// One on-disk MeasurementSet or the physical MAIN tables of a Multi-MS.
pub struct StatWtMs {
    parts: Vec<Part>,
    legacy_reference: Option<LegacyReference>,
}

#[derive(PartialEq, Eq)]
struct LegacyReference {
    path: PathBuf,
    rows: Vec<usize>,
    columns: BTreeMap<String, String>,
    parts: Vec<(PathBuf, usize)>,
}

struct Part {
    offset: usize,
    path: PathBuf,
    ms: MeasurementSet,
}

impl LegacyReference {
    fn capture(view: &MeasurementSet) -> MsResult<(Self, StatWtMs)> {
        let table = view.main_table();
        let names = table
            .schema()
            .ok_or_else(|| invalid("missing oldstatwt MAIN schema"))?
            .columns()
            .iter()
            .map(|column| column.name())
            .collect::<Vec<_>>();
        let rows = (0..view.row_count()).collect::<Vec<_>>();
        let projection = table
            .reference_root_projection(&rows, &names)?
            .ok_or_else(|| invalid("oldstatwt reference layout changed"))?;
        let path = projection.path.canonicalize().map_err(invalid)?;
        let root = StatWtMs::open(&path, false)?;
        let parts = root
            .parts
            .iter()
            .map(|part| (part.path.clone(), part.ms.row_count()))
            .collect();
        let columns = names
            .into_iter()
            .map(str::to_owned)
            .zip(projection.columns)
            .collect();
        Ok((
            Self {
                path,
                rows: projection.rows,
                columns,
                parts,
            },
            root,
        ))
    }
}

#[derive(Clone, Copy, Default)]
pub(super) struct RowMetadata {
    pub(super) array: i32,
    pub(super) scan: i32,
    pub(super) state: i32,
    pub(super) exposure: f64,
    pub(super) flag_row: bool,
}

impl StatWtMs {
    /// Open every physical MAIN table. Task previews can retain read locks.
    pub fn open(path: &Path, retain_read: bool) -> MsResult<Self> {
        let mut parts = Vec::new();
        let mut offset = 0;
        for path in visibility_model_source_paths(path)? {
            #[cfg(unix)]
            let ms = if retain_read {
                MeasurementSet::open_retained_read(&path)?
            } else {
                MeasurementSet::open(&path)?
            };
            #[cfg(not(unix))]
            let ms = {
                let _ = retain_read;
                MeasurementSet::open(&path)?
            };
            let count = ms.main_table().row_count();
            parts.push(Part { offset, path, ms });
            offset += count;
        }
        if parts.is_empty() {
            return Err(MsError::InvalidInput(
                "statwt requires a physical MAIN table".into(),
            ));
        }
        Ok(Self {
            parts,
            legacy_reference: None,
        })
    }

    /// Open the logical saved view for fitting while retaining its map to the
    /// physical table. Ordinary MSs and Multi-MS constituents share the
    /// existing calibration input path.
    #[doc(hidden)]
    pub fn open_legacy(path: &Path) -> MsResult<Self> {
        if !matches!(
            Table::immediate_part_names(path, path)?,
            TablePartNames::Reference(_)
        ) {
            return Self::open(path, false);
        }
        let path = path.canonicalize().map_err(invalid)?;
        let ms = MeasurementSet::open(&path)?;
        let (reference, _) = LegacyReference::capture(&ms)?;
        Ok(Self {
            parts: vec![Part {
                offset: 0,
                path,
                ms,
            }],
            legacy_reference: Some(reference),
        })
    }

    /// Return the tables whose write locks protect a legacy weight update.
    #[doc(hidden)]
    pub fn legacy_sources(&self) -> MsResult<Vec<PathBuf>> {
        if let Some(reference) = &self.legacy_reference {
            Ok(reference
                .parts
                .iter()
                .map(|(path, _)| path.clone())
                .collect())
        } else {
            Ok(self.parts.iter().map(|part| part.path.clone()).collect())
        }
    }

    /// Acquire the write capability for every physical MAIN table in path order.
    pub fn write_locks(paths: &[PathBuf]) -> MsResult<BTreeMap<PathBuf, TableWriteLock>> {
        let mut paths = paths.iter().collect::<Vec<_>>();
        paths.sort_unstable();
        paths.dedup();
        let attempts = if paths.len() == 1 { 0 } else { 1 };
        paths
            .into_iter()
            .map(|path| {
                Ok((
                    path.clone(),
                    TableWriteLock::acquire_to_reread(path, attempts)?,
                ))
            })
            .collect()
    }

    /// Resolve CASA selectors with row IDs in aggregate MAIN order.
    pub fn select(
        &self,
        selection: &MsSelection,
    ) -> Result<Vec<ResolvedMsSelectionRow>, MsSelectionError> {
        let mut rows = Vec::new();
        for part in &self.parts {
            let result = crate::session::resolve_casa_calibration_selection(&part.ms, selection)?;
            rows.extend(result.selected_rows.into_iter().map(|mut row| {
                row.row_index += part.offset;
                row
            }));
        }
        Ok(rows)
    }

    /// Whether the expression names a FIELD in any constituent MS, independent
    /// of whether that field has any MAIN rows matching the other selectors.
    #[doc(hidden)]
    pub fn has_matching_field(&self, expression: &str) -> bool {
        self.parts
            .iter()
            .any(|part| part.ms.resolve_field_selector(expression).is_ok())
    }

    pub(super) fn metadata(&self) -> &MeasurementSet {
        &self.parts[0].ms
    }

    pub(super) fn by_row(&self, row: usize) -> (usize, &MeasurementSet, usize) {
        let index = self.parts.partition_point(|part| part.offset <= row) - 1;
        let part = &self.parts[index];
        (index, &part.ms, row - part.offset)
    }

    fn fragments(&self, rows: &[usize]) -> Vec<Vec<(usize, usize)>> {
        let mut fragments = vec![Vec::new(); self.parts.len()];
        for (position, &row) in rows.iter().enumerate() {
            let (part, _, physical_row) = self.by_row(row);
            fragments[part].push((position, physical_row));
        }
        fragments
    }

    pub(super) fn is_single_part(&self) -> bool {
        self.parts.len() == 1
    }

    pub(super) fn packed_2d_cells(
        &self,
        column: &str,
        rows: &[usize],
    ) -> MsResult<Option<ArrayValue>> {
        let [part] = self.parts.as_slice() else {
            return Ok(None);
        };
        let table = part.ms.main_table();
        if column == "MODEL_DATA" && !has_column(table, column) {
            return Ok(None);
        }
        Ok(table
            .column_accessor(column)?
            .packed_2d_cells_uncached(rows)?)
    }

    pub(super) fn open_parallel_io(
        &self,
        output: &Output,
        data_column: &str,
        read_model: bool,
        single_spw: bool,
        locks: Option<&BTreeMap<PathBuf, TableWriteLock>>,
    ) -> MsResult<Option<super::parallel_io::ParallelIo>> {
        let [part] = self.parts.as_slice() else {
            return Ok(None);
        };
        super::parallel_io::open_if_single_part(
            &part.path,
            part.ms.main_table(),
            output,
            data_column,
            read_model,
            single_spw,
            locks,
        )
    }

    pub(super) fn fill_packed_2d_slice_on_table(
        table: &Table,
        column: &str,
        rows: &[usize],
        shape: [usize; 2],
        dest: RowChannelSliceMut<'_>,
        session: &mut TileReadSession,
    ) -> MsResult<bool> {
        if column == "MODEL_DATA" && !has_column(table, column) {
            return Ok(false);
        }
        let accessor = match table.column_accessor(column) {
            Ok(col) => col,
            Err(_) => return Ok(false),
        };
        match accessor.fill_array_cells_2d_channel_range_slice_uncached_with_session(
            rows, 0, shape[1], dest, session,
        ) {
            Ok(Some(got)) => Ok(got.row_count == rows.len()
                && got.axis0_count == shape[0]
                && got.channel_count == shape[1]),
            Ok(None) | Err(_) => Ok(false),
        }
    }

    pub(super) fn output_row_tile(&self, output: &Output, columns: &[&str]) -> usize {
        const MAX_ALIGNED_ROW_TILE: usize = 8_192;
        let [part] = self.parts.as_slice() else {
            return 1;
        };
        let table = part.ms.main_table();
        let tile_rows = |name: &str| {
            table
                .array_column_tile_shape(name)
                .ok()
                .flatten()
                .and_then(|shape| shape.last().copied())
                .filter(|&rows| rows > 1 && rows <= MAX_ALIGNED_ROW_TILE)
                .unwrap_or(1)
        };
        let primary: Vec<&str> = if output.spectral {
            let mut v = Vec::new();
            if output.has_weight_spectrum() {
                v.push("WEIGHT_SPECTRUM");
            }
            if output.has_sigma_spectrum() {
                v.push("SIGMA_SPECTRUM");
            }
            v
        } else {
            columns.to_vec()
        };
        let max_tile = primary.into_iter().map(tile_rows).max().unwrap_or(1);
        if max_tile > 1 {
            max_tile
        } else {
            ["WEIGHT_SPECTRUM", "SIGMA_SPECTRUM", "FLAG"]
                .into_iter()
                .chain(columns.iter().copied())
                .map(tile_rows)
                .find(|&rows| rows > 1)
                .unwrap_or(1)
        }
    }

    pub(super) fn array_cells(
        &self,
        column: &str,
        rows: &[usize],
    ) -> MsResult<Vec<Option<ArrayValue>>> {
        let read = |ms: &MeasurementSet, rows: &[usize]| {
            if column == "MODEL_DATA" && !has_column(ms.main_table(), column) {
                return Ok(vec![None; rows.len()]);
            }
            Ok(ms
                .main_table()
                .column_accessor(column)?
                .array_cells_owned_uncached(rows)?)
        };
        if self.parts.len() == 1 {
            return read(&self.parts[0].ms, rows);
        }
        let mut values = vec![None; rows.len()];
        for (part, fragment) in self.parts.iter().zip(self.fragments(rows)) {
            if fragment.is_empty() {
                continue;
            }
            let rows = fragment.iter().map(|&(_, row)| row).collect::<Vec<_>>();
            let cells = read(&part.ms, &rows)?;
            for ((position, _), cell) in fragment.into_iter().zip(cells) {
                values[position] = cell;
            }
        }
        Ok(values)
    }

    pub(super) fn row_metadata(
        &self,
        rows: &[ResolvedMsSelectionRow],
    ) -> MsResult<Vec<RowMetadata>> {
        let ids = rows.iter().map(|row| row.row_index).collect::<Vec<_>>();
        if self.parts.len() == 1 {
            return row_metadata(self.parts[0].ms.main_table(), &ids);
        }
        let mut metadata = vec![RowMetadata::default(); rows.len()];
        for (part, fragment) in self.parts.iter().zip(self.fragments(&ids)) {
            if fragment.is_empty() {
                continue;
            }
            let local_ids = fragment.iter().map(|&(_, row)| row).collect::<Vec<_>>();
            for ((position, _), row) in fragment
                .into_iter()
                .zip(row_metadata(part.ms.main_table(), &local_ids)?)
            {
                metadata[position] = row;
            }
        }
        Ok(metadata)
    }

    pub(super) fn legacy_boundaries(
        &self,
        rows: &[ResolvedMsSelectionRow],
    ) -> MsResult<Vec<[i32; 4]>> {
        let ids = rows.iter().map(|row| row.row_index).collect::<Vec<_>>();
        let mut boundaries = vec![[0; 4]; rows.len()];
        for (part, fragment) in self.parts.iter().zip(self.fragments(&ids)) {
            if fragment.is_empty() {
                continue;
            }
            let columns = ["ARRAY_ID", "SCAN_NUMBER", "STATE_ID", "OBSERVATION_ID"];
            let ids = fragment.iter().map(|&(_, row)| row).collect::<Vec<_>>();
            let mut values = part
                .ms
                .main_table()
                .required_scalar_columns_owned_for_rows(&columns, &ids)?;
            for (axis, column) in columns.into_iter().enumerate() {
                let Some(RequiredScalarColumnValues::Int32(values)) = values.remove(column) else {
                    return Err(invalid(format!("{column} must be int32")));
                };
                for (&(slot, _), value) in fragment.iter().zip(values) {
                    boundaries[slot][axis] = value;
                }
            }
        }
        Ok(boundaries)
    }

    pub(super) fn persist_legacy(
        &mut self,
        updates: Vec<super::legacy::LegacyOutputRow>,
        locks: &mut BTreeMap<PathBuf, TableWriteLock>,
    ) -> MsResult<()> {
        if updates.is_empty() {
            return Ok(());
        }
        if let Some(expected) = &self.legacy_reference {
            let view = MeasurementSet::open(&self.parts[0].path)?;
            let (current, mut root) = LegacyReference::capture(&view)?;
            if &current != expected {
                return Err(invalid(
                    "oldstatwt reference layout changed before publication",
                ));
            }
            let updates = updates
                .into_iter()
                .map(|(row, cells)| (current.rows[row], cells))
                .collect::<BTreeMap<_, _>>();
            let [weight, sigma] =
                LEGACY_COLUMNS.map(|name| current.columns.get(name).map(String::as_str));
            let (Some(weight), Some(sigma)) = (weight, sigma) else {
                return Err(invalid("saved reference is missing WEIGHT or SIGMA"));
            };
            return root.write_legacy(updates.into_iter().collect(), &[weight, sigma], locks);
        }
        self.write_legacy(updates, &LEGACY_COLUMNS, locks)
    }

    fn write_legacy(
        &mut self,
        updates: Vec<super::legacy::LegacyOutputRow>,
        columns: &[&str; 2],
        locks: &mut BTreeMap<PathBuf, TableWriteLock>,
    ) -> MsResult<()> {
        for part in &self.parts {
            if !locks
                .get(&part.path)
                .is_some_and(|lock| lock.matches_table_path(&part.path))
            {
                return Err(invalid(format!(
                    "oldstatwt physical table or write lock changed at {}",
                    part.path.display()
                )));
            }
        }
        let total_rows = self
            .parts
            .last()
            .map_or(0, |part| part.offset + part.ms.main_table().row_count());
        if updates.iter().any(|(row, _)| *row >= total_rows) {
            return Err(invalid(
                "oldstatwt physical row count changed before publication",
            ));
        }
        let mut remaining = updates.into_iter().peekable();
        for part in &mut self.parts {
            let table = part.ms.main_table_mut();
            let limit = part.offset + table.row_count();
            if !remaining.peek().is_some_and(|(row, _)| *row < limit) {
                continue;
            }
            let lock = locks
                .get_mut(&part.path)
                .ok_or_else(|| invalid("missing oldstatwt write lock"))?;
            let mut writer = table.row_accessor_mut().prepare(columns)?;
            let mut rows = Vec::new();
            while remaining.peek().is_some_and(|(row, _)| *row < limit) {
                let (row, values) = remaining.next().expect("update inside partition");
                let row = row - part.offset;
                rows.push(row);
                writer.seek(row)?;
                for (index, value) in values.into_iter().enumerate() {
                    writer.set_value_at(index, casa_core::Value::Array(value))?;
                }
            }
            writer.flush()?;
            drop(writer);
            lock.record_write();
            table
                .prepare_patch()?
                .using_write_lock(Some(lock))
                .save_selected_rows(columns, &rows)?;
            table.discard_persisted_cell_updates(columns, &rows);
        }
        Ok(())
    }

    pub(super) fn models(
        &self,
        rows: &[ResolvedMsSelectionRow],
    ) -> MsResult<Vec<VisibilityModels>> {
        if self.parts.len() == 1 {
            return VisibilityModels::new(&self.parts[0].ms, rows)
                .map(|models| vec![models])
                .map_err(invalid);
        }
        let mut by_part = vec![Vec::new(); self.parts.len()];
        for row in rows {
            let (part_idx, _, physical_row) = self.by_row(row.row_index);
            let mut local = row.clone();
            local.row_index = physical_row;
            by_part[part_idx].push(local);
        }
        self.parts
            .iter()
            .zip(by_part)
            .map(|(part, local)| VisibilityModels::new(&part.ms, &local).map_err(invalid))
            .collect()
    }

    pub(super) fn output(
        &mut self,
        rows: &[ResolvedMsSelectionRow],
        options: &StatWtOptions,
        mut locks: Option<&mut BTreeMap<PathBuf, TableWriteLock>>,
    ) -> MsResult<Output> {
        let split = !matches!(options.channel_bin, StatWtChannelBin::Window);
        let persist = locks.is_some();
        let mut selected_by_part = vec![Vec::new(); self.parts.len()];
        for row in rows {
            let (part_idx, _, physical_row) = self.by_row(row.row_index);
            selected_by_part[part_idx].push(physical_row);
        }
        if let Some(locks) = locks.as_deref() {
            for part in &self.parts {
                if !locks.contains_key(&part.path) {
                    return Err(invalid("missing statwt write lock"));
                }
            }
        }
        let mut plans = Vec::with_capacity(self.parts.len());
        let mut non_empty_output: Option<&Output> = None;
        for (part, selected) in self.parts.iter().zip(&selected_by_part) {
            let planned = Output::plan(
                part.ms.main_table(),
                options.data_column,
                split,
                selected,
                persist,
            )?;
            plans.push(planned);
        }
        for plan in &plans {
            if plan.empty_table {
                continue;
            }
            if let Some(previous) = non_empty_output
                && previous != &plan.output
            {
                return Err(invalid(
                    "inconsistent spectrum initialization across Multi-MS partitions",
                ));
            }
            non_empty_output = Some(&plan.output);
        }
        let mut resolved = None;
        for (part, plan) in self.parts.iter_mut().zip(plans) {
            let empty_table = plan.empty_table;
            let output = if let Some(locks) = locks.as_deref_mut() {
                let lock = locks
                    .get_mut(&part.path)
                    .ok_or_else(|| invalid("missing statwt write lock"))?;
                plan.initialize(part.ms.main_table_mut(), lock)?
            } else {
                plan.output
            };
            if !empty_table || resolved.is_none() {
                resolved = Some(output);
            }
        }
        resolved.ok_or_else(|| invalid("statwt requires a physical MAIN table"))
    }

    pub(super) fn persist_packed(
        &mut self,
        output: &Output,
        packed: &mut PackedUpdates,
        scratch: &mut StatWtWriteScratch,
        writers: Option<&mut super::parallel_io::ParallelWriters<'_>>,
        locks: &mut BTreeMap<PathBuf, TableWriteLock>,
    ) -> MsResult<()> {
        if packed.is_empty() {
            return Ok(());
        }
        let [part] = self.parts.as_mut_slice() else {
            return Err(invalid(
                "packed statwt persist requires a single-part table",
            ));
        };
        let lock = locks
            .get_mut(&part.path)
            .ok_or_else(|| invalid("missing statwt write lock"))?;
        persist_packed_updates(
            part.ms.main_table_mut(),
            output,
            packed,
            scratch,
            writers,
            lock,
        )
    }

    pub(super) fn persist_flag_rows(
        &mut self,
        flag_rows: &mut Vec<(usize, bool)>,
        locks: &mut BTreeMap<PathBuf, TableWriteLock>,
    ) -> MsResult<()> {
        if flag_rows.is_empty() {
            return Ok(());
        }
        let [part] = self.parts.as_mut_slice() else {
            return Err(invalid(
                "single-part FLAG_ROW persist requires one partition",
            ));
        };
        let lock = locks
            .get_mut(&part.path)
            .ok_or_else(|| invalid("missing statwt write lock"))?;
        persist_flag_rows(part.ms.main_table_mut(), flag_rows, lock)
    }

    pub(super) fn persist(
        &mut self,
        columns: &[&str],
        updates: &mut Vec<RowUpdate>,
        locks: &mut BTreeMap<PathBuf, TableWriteLock>,
    ) -> MsResult<()> {
        updates.sort_unstable_by_key(|update| update.row);
        if self.parts.len() == 1 {
            let part = &mut self.parts[0];
            let lock = locks
                .get_mut(&part.path)
                .ok_or_else(|| invalid("missing statwt write lock"))?;
            return persist_updates(part.ms.main_table_mut(), columns, updates, lock);
        }
        let mut by_part: Vec<Vec<RowUpdate>> = (0..self.parts.len()).map(|_| Vec::new()).collect();
        for mut update in updates.drain(..) {
            let (part_idx, _, physical_row) = self.by_row(update.row);
            update.row = physical_row;
            by_part[part_idx].push(update);
        }
        for (part, local) in self.parts.iter().zip(&by_part) {
            if !local.is_empty() && !locks.contains_key(&part.path) {
                return Err(invalid("missing statwt write lock"));
            }
        }
        for (part, mut local) in self.parts.iter_mut().zip(by_part) {
            if !local.is_empty() {
                let lock = locks
                    .get_mut(&part.path)
                    .ok_or_else(|| invalid("missing statwt write lock"))?;
                persist_updates(part.ms.main_table_mut(), columns, &mut local, lock)?;
            }
        }
        Ok(())
    }
}

fn row_metadata(table: &Table, rows: &[usize]) -> MsResult<Vec<RowMetadata>> {
    let mut metadata = table.required_scalar_columns_owned_for_rows(
        &[
            "ARRAY_ID",
            "SCAN_NUMBER",
            "STATE_ID",
            "EXPOSURE",
            "FLAG_ROW",
        ],
        rows,
    )?;
    let Some(RequiredScalarColumnValues::Float64(exposures)) = metadata.remove("EXPOSURE") else {
        return Err(invalid("EXPOSURE must be float64"));
    };
    let Some(RequiredScalarColumnValues::Bool(flag_rows)) = metadata.remove("FLAG_ROW") else {
        return Err(invalid("FLAG_ROW must be bool"));
    };
    let mut ints = |name: &str| match metadata.remove(name) {
        Some(RequiredScalarColumnValues::Int32(values)) => Ok(values),
        _ => Err(invalid(format!("{name} must be int32"))),
    };
    let arrays = ints("ARRAY_ID")?;
    let scans = ints("SCAN_NUMBER")?;
    let states = ints("STATE_ID")?;
    Ok(arrays
        .into_iter()
        .zip(scans)
        .zip(states)
        .zip(exposures)
        .zip(flag_rows)
        .map(
            |((((array, scan), state), exposure), flag_row)| RowMetadata {
                array,
                scan,
                state,
                exposure,
                flag_row,
            },
        )
        .collect())
}

fn invalid(error: impl std::fmt::Display) -> MsError {
    MsError::InvalidInput(error.to_string())
}

#[cfg(test)]
mod legacy_tests {
    use super::*;

    use casa_core::{PrimitiveType, RecordField, RecordValue, ScalarValue, Value};
    use casa_ms::ColumnKind;
    use casa_ms::MeasurementSetBuilder;
    use casa_ms::schema::main_table::REQUIRED_COLUMNS;
    use casa_tables::{TableInfo, TableOptions};
    use ndarray::{ArrayD, IxDyn};

    #[test]
    fn rejects_a_changed_concat_order_before_saving_reference_weights() {
        let scratch = tempfile::tempdir().unwrap();
        let paths = ["first.ms", "second.ms"].map(|name| scratch.path().join(name));
        let cell = |value| ArrayValue::Float32(ArrayD::from_elem(IxDyn(&[1]), value));
        for (path, value) in paths.iter().zip([2.0, 3.0]) {
            let mut ms = MeasurementSet::create_memory(MeasurementSetBuilder::new()).unwrap();
            let row = REQUIRED_COLUMNS
                .iter()
                .map(|column| {
                    let value = match (column.data_type, column.column_kind) {
                        (PrimitiveType::Int32, ColumnKind::Scalar) => {
                            Value::Scalar(ScalarValue::Int32(0))
                        }
                        (PrimitiveType::Float64, ColumnKind::Scalar) => {
                            Value::Scalar(ScalarValue::Float64(0.0))
                        }
                        (PrimitiveType::Bool, ColumnKind::Scalar) => {
                            Value::Scalar(ScalarValue::Bool(false))
                        }
                        (PrimitiveType::Bool, ColumnKind::VariableArray { ndim }) => Value::Array(
                            ArrayValue::Bool(ArrayD::from_elem(IxDyn(&vec![1; ndim]), false)),
                        ),
                        (PrimitiveType::Float64, ColumnKind::FixedArray { shape }) => {
                            Value::Array(ArrayValue::Float64(ArrayD::zeros(IxDyn(shape))))
                        }
                        (PrimitiveType::Float32, ColumnKind::VariableArray { ndim: 1 }) => {
                            Value::Array(cell(value))
                        }
                        _ => unreachable!("unexpected MAIN column {}", column.name),
                    };
                    RecordField::new(column.name, value)
                })
                .collect();
            ms.main_table_mut().add_row(RecordValue::new(row)).unwrap();
            ms.save_as(path).unwrap();
        }
        let concat = |path: &Path, order: [usize; 2]| {
            let members =
                order.map(|member| Table::open(TableOptions::new(&paths[member])).unwrap());
            let info = TableInfo {
                table_type: "MeasurementSet".into(),
                sub_type: "CONCATENATED".into(),
                readme: Vec::new(),
            };
            Table::concat(Vec::from(members))
                .unwrap()
                .save_with_info(TableOptions::new(path), &info)
                .unwrap();
        };
        let root = scratch.path().join("members.mms");
        let reversed = scratch.path().join("reversed.mms");
        let reference = scratch.path().join("selection.ms");
        concat(&root, [0, 1]);
        concat(&reversed, [1, 0]);
        let source = Table::open(TableOptions::new(&root)).unwrap();
        source
            .select_rows(&[0])
            .unwrap()
            .save(TableOptions::new(&reference))
            .unwrap();
        let mut view = StatWtMs::open_legacy(&reference).unwrap();
        let mut locks = StatWtMs::write_locks(&paths).unwrap();
        std::fs::copy(reversed.join("table.dat"), root.join("table.dat")).unwrap();
        let failure = view
            .persist_legacy(vec![(0, [cell(20.0), cell(30.0)])], &mut locks)
            .unwrap_err();
        assert!(failure.to_string().contains("reference layout changed"));
        for (path, value) in paths.iter().zip([2.0, 3.0]) {
            let base = StatWtMs::open_legacy(path).unwrap();
            for column in LEGACY_COLUMNS {
                assert_eq!(base.array_cells(column, &[0]).unwrap(), [Some(cell(value))]);
            }
        }
    }

    #[test]
    fn write_locks_deduplicates_duplicate_paths_and_write_legacy_fails_before_mutate() {
        let scratch = tempfile::tempdir().unwrap();
        let path = scratch.path().join("single.ms");
        let cell = |value| ArrayValue::Float32(ArrayD::from_elem(IxDyn(&[1]), value));
        let mut ms = MeasurementSet::create_memory(MeasurementSetBuilder::new()).unwrap();
        let row = REQUIRED_COLUMNS
            .iter()
            .map(|column| {
                let value = match (column.data_type, column.column_kind) {
                    (PrimitiveType::Int32, ColumnKind::Scalar) => {
                        Value::Scalar(ScalarValue::Int32(0))
                    }
                    (PrimitiveType::Float64, ColumnKind::Scalar) => {
                        Value::Scalar(ScalarValue::Float64(0.0))
                    }
                    (PrimitiveType::Bool, ColumnKind::Scalar) => {
                        Value::Scalar(ScalarValue::Bool(false))
                    }
                    (PrimitiveType::Bool, ColumnKind::VariableArray { ndim }) => Value::Array(
                        ArrayValue::Bool(ArrayD::from_elem(IxDyn(&vec![1; ndim]), false)),
                    ),
                    (PrimitiveType::Float64, ColumnKind::FixedArray { shape }) => {
                        Value::Array(ArrayValue::Float64(ArrayD::zeros(IxDyn(shape))))
                    }
                    (PrimitiveType::Float32, ColumnKind::VariableArray { ndim: 1 }) => {
                        Value::Array(cell(2.0))
                    }
                    _ => unreachable!("unexpected MAIN column {}", column.name),
                };
                RecordField::new(column.name, value)
            })
            .collect();
        ms.main_table_mut().add_row(RecordValue::new(row)).unwrap();
        ms.save_as(&path).unwrap();
        let canonical = path.canonicalize().unwrap();

        let mut locks = StatWtMs::write_locks(&[canonical.clone(), canonical.clone()]).unwrap();
        assert_eq!(locks.len(), 1);
        let mut statwt_ms = StatWtMs::open_legacy(&canonical).unwrap();
        let err = statwt_ms
            .persist_legacy(
                vec![(0, [cell(99.0), cell(88.0)]), (5, [cell(99.0), cell(88.0)])],
                &mut locks,
            )
            .unwrap_err();
        assert!(err.to_string().contains("row count changed"), "{err}");
        drop(statwt_ms);
        for lock in locks.into_values() {
            lock.release().unwrap();
        }
        let check = StatWtMs::open_legacy(&canonical).unwrap();
        assert_eq!(
            check.array_cells("WEIGHT", &[0]).unwrap(),
            [Some(cell(2.0))]
        );
    }

    #[test]
    fn residual_without_model_data_subtracts_unity_stokes_i_model() {
        use casa_core::Complex32;
        use casa_lattices::robust_statistics::FitHalfCenter;
        use casa_tables::ColumnSchema;
        use ndarray::ShapeBuilder;

        use crate::statwt::{
            StatWtAlgorithm, StatWtCombine, StatWtDataColumn, StatWtTimeBin, estimate_statwt,
        };

        let scratch = tempfile::tempdir().unwrap();
        let path = scratch.path().join("full_stokes_no_model.ms");
        let mut ms = MeasurementSet::create_memory(MeasurementSetBuilder::new()).unwrap();
        let freqs: Vec<f64> = (0..8).map(|i| 1.0e9 + i as f64 * 1.0e6).collect();
        ms.subtable_mut(casa_ms::SubtableId::SpectralWindow)
            .unwrap()
            .add_row(RecordValue::new(vec![
                RecordField::new("NUM_CHAN", Value::Scalar(ScalarValue::Int32(8))),
                RecordField::new("NAME", Value::Scalar(ScalarValue::String("S0".into()))),
                RecordField::new("REF_FREQUENCY", Value::Scalar(ScalarValue::Float64(1.0e9))),
                RecordField::new(
                    "CHAN_FREQ",
                    Value::Array(ArrayValue::Float64(
                        ArrayD::from_shape_vec(IxDyn(&[8]), freqs).unwrap(),
                    )),
                ),
                RecordField::new(
                    "CHAN_WIDTH",
                    Value::Array(ArrayValue::Float64(ArrayD::from_elem(IxDyn(&[8]), 1e6))),
                ),
                RecordField::new(
                    "EFFECTIVE_BW",
                    Value::Array(ArrayValue::Float64(ArrayD::from_elem(IxDyn(&[8]), 1e6))),
                ),
                RecordField::new(
                    "RESOLUTION",
                    Value::Array(ArrayValue::Float64(ArrayD::from_elem(IxDyn(&[8]), 1e6))),
                ),
                RecordField::new("MEAS_FREQ_REF", Value::Scalar(ScalarValue::Int32(5))),
                RecordField::new("TOTAL_BANDWIDTH", Value::Scalar(ScalarValue::Float64(8e6))),
                RecordField::new("NET_SIDEBAND", Value::Scalar(ScalarValue::Int32(1))),
                RecordField::new("IF_CONV_CHAIN", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new("FREQ_GROUP", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new(
                    "FREQ_GROUP_NAME",
                    Value::Scalar(ScalarValue::String(String::new())),
                ),
                RecordField::new("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
            ]))
            .unwrap();
        // Full-Stokes circular [RR=5, RL=6, LR=7, LL=8].
        ms.subtable_mut(casa_ms::SubtableId::Polarization)
            .unwrap()
            .add_row(RecordValue::new(vec![
                RecordField::new("NUM_CORR", Value::Scalar(ScalarValue::Int32(4))),
                RecordField::new(
                    "CORR_TYPE",
                    Value::Array(ArrayValue::Int32(
                        ArrayD::from_shape_vec(IxDyn(&[4]), vec![5, 6, 7, 8]).unwrap(),
                    )),
                ),
                RecordField::new(
                    "CORR_PRODUCT",
                    Value::Array(ArrayValue::Int32(ArrayD::zeros(IxDyn(&[2, 4])))),
                ),
                RecordField::new("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
            ]))
            .unwrap();
        ms.subtable_mut(casa_ms::SubtableId::DataDescription)
            .unwrap()
            .add_row(RecordValue::new(vec![
                RecordField::new("SPECTRAL_WINDOW_ID", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new("POLARIZATION_ID", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
            ]))
            .unwrap();
        ms.main_table_mut()
            .add_column(
                ColumnSchema::array_variable("DATA", PrimitiveType::Complex32, Some(2)),
                None,
            )
            .unwrap();
        let mut fields: Vec<RecordField> = REQUIRED_COLUMNS
            .iter()
            .map(|column| {
                let value = match (column.name, column.data_type, column.column_kind) {
                    ("ANTENNA2", _, _) => Value::Scalar(ScalarValue::Int32(1)),
                    (_, PrimitiveType::Int32, ColumnKind::Scalar) => {
                        Value::Scalar(ScalarValue::Int32(0))
                    }
                    (_, PrimitiveType::Float64, ColumnKind::Scalar) => {
                        Value::Scalar(ScalarValue::Float64(1.0))
                    }
                    (_, PrimitiveType::Bool, ColumnKind::Scalar) => {
                        Value::Scalar(ScalarValue::Bool(false))
                    }
                    (_, PrimitiveType::Bool, ColumnKind::VariableArray { ndim }) => {
                        let shape = if ndim == 2 { vec![4, 8] } else { vec![1; ndim] };
                        Value::Array(ArrayValue::Bool(ArrayD::from_elem(IxDyn(&shape), false)))
                    }
                    (_, PrimitiveType::Float64, ColumnKind::FixedArray { shape }) => {
                        Value::Array(ArrayValue::Float64(ArrayD::zeros(IxDyn(shape))))
                    }
                    (_, PrimitiveType::Float32, ColumnKind::VariableArray { ndim: 1 }) => {
                        Value::Array(ArrayValue::Float32(ArrayD::from_elem(IxDyn(&[4]), 1.0)))
                    }
                    _ => unreachable!("unexpected MAIN column {}", column.name),
                };
                RecordField::new(column.name, value)
            })
            .collect();
        // RR/LL centered at 1.0, RL/LR centered at 0.0, all with scatter 0.1 * (ch - 3.5).
        let mut vals = Vec::with_capacity(32);
        for ch in 0..8 {
            let d = 0.1 * (ch as f32 - 3.5);
            vals.push(Complex32::new(1.0 + d, d));
            vals.push(Complex32::new(d, d));
            vals.push(Complex32::new(d, d));
            vals.push(Complex32::new(1.0 + d, d));
        }
        fields.push(RecordField::new(
            "DATA",
            Value::Array(ArrayValue::Complex32(
                ArrayD::from_shape_vec(IxDyn(&[4, 8]).f(), vals).unwrap(),
            )),
        ));
        ms.main_table_mut()
            .add_row(RecordValue::new(fields))
            .unwrap();
        ms.save_as(&path).unwrap();
        let canonical = path.canonicalize().unwrap();

        let mut statwt_ms = StatWtMs::open(&canonical, false).unwrap();
        let selection = statwt_ms.select(&MsSelection::default()).unwrap();

        // 1) combine="corr" matches CASA 6.7.7.19: 1 / 0.0525 = 19.047619.
        let combined = StatWtOptions {
            data_column: StatWtDataColumn::ResidualData,
            algorithm: StatWtAlgorithm::Classic,
            minimum_samples: 2,
            combine: StatWtCombine::parse("corr"),
            time_bin: StatWtTimeBin::Timestamps(1),
            sliding: false,
            channel_bin: StatWtChannelBin::Window,
            fit_spw: String::new(),
            exclude_channels: false,
            weight_range: None,
        };
        let summary = estimate_statwt(&mut statwt_ms, &selection, &combined, None).unwrap();
        let expected = 1.0 / 0.0525_f64;
        assert!(
            (summary.mean - expected).abs() <= 1e-5 * expected,
            "combine=corr residual_data mean={} expected={expected}",
            summary.mean
        );

        // 2) fit-half center="zero" lower=true on RR/LL recovers 19.047619 instead of flagging.
        let fit_half = StatWtOptions {
            algorithm: StatWtAlgorithm::FitToHalf {
                center: FitHalfCenter::Zero,
                lower: true,
            },
            combine: StatWtCombine::default(),
            ..combined.clone()
        };
        let fh_summary = estimate_statwt(&mut statwt_ms, &selection, &fit_half, None).unwrap();
        assert!(
            (fh_summary.mean - expected).abs() <= 1e-5 * expected,
            "fit-half center=zero residual_data mean={} expected={expected}",
            fh_summary.mean
        );

        // 3) Invalid weight_range in StatWtOptions is rejected directly by estimate_statwt.
        for bad in [[2.0, 1.0], [1.0, 1.0], [-1.0, 1.0], [f64::NAN, 1.0]] {
            let invalid_opts = StatWtOptions {
                weight_range: Some(bad),
                ..combined.clone()
            };
            assert!(
                estimate_statwt(&mut statwt_ms, &selection, &invalid_opts, None).is_err(),
                "expected rejection of bad weight_range {bad:?}"
            );
        }
    }

    fn make_multi_ms_part(dir: &Path, name: &str, define_first_row_spectrum: bool) -> PathBuf {
        use casa_core::Complex32;
        use casa_tables::ColumnSchema;
        use ndarray::ShapeBuilder;

        let path = dir.join(name);
        let mut ms = MeasurementSet::create_memory(MeasurementSetBuilder::new()).unwrap();
        let freqs = vec![1.0e9, 1.001e9, 1.002e9, 1.003e9];
        ms.subtable_mut(casa_ms::SubtableId::SpectralWindow)
            .unwrap()
            .add_row(RecordValue::new(vec![
                RecordField::new("NUM_CHAN", Value::Scalar(ScalarValue::Int32(4))),
                RecordField::new("NAME", Value::Scalar(ScalarValue::String("S0".into()))),
                RecordField::new("REF_FREQUENCY", Value::Scalar(ScalarValue::Float64(1.0e9))),
                RecordField::new(
                    "CHAN_FREQ",
                    Value::Array(ArrayValue::Float64(
                        ArrayD::from_shape_vec(IxDyn(&[4]), freqs).unwrap(),
                    )),
                ),
                RecordField::new(
                    "CHAN_WIDTH",
                    Value::Array(ArrayValue::Float64(ArrayD::from_elem(IxDyn(&[4]), 1e6))),
                ),
                RecordField::new(
                    "EFFECTIVE_BW",
                    Value::Array(ArrayValue::Float64(ArrayD::from_elem(IxDyn(&[4]), 1e6))),
                ),
                RecordField::new(
                    "RESOLUTION",
                    Value::Array(ArrayValue::Float64(ArrayD::from_elem(IxDyn(&[4]), 1e6))),
                ),
                RecordField::new("MEAS_FREQ_REF", Value::Scalar(ScalarValue::Int32(5))),
                RecordField::new("TOTAL_BANDWIDTH", Value::Scalar(ScalarValue::Float64(4e6))),
                RecordField::new("NET_SIDEBAND", Value::Scalar(ScalarValue::Int32(1))),
                RecordField::new("IF_CONV_CHAIN", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new("FREQ_GROUP", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new(
                    "FREQ_GROUP_NAME",
                    Value::Scalar(ScalarValue::String(String::new())),
                ),
                RecordField::new("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
            ]))
            .unwrap();
        ms.subtable_mut(casa_ms::SubtableId::Polarization)
            .unwrap()
            .add_row(RecordValue::new(vec![
                RecordField::new("NUM_CORR", Value::Scalar(ScalarValue::Int32(2))),
                RecordField::new(
                    "CORR_TYPE",
                    Value::Array(ArrayValue::Int32(
                        ArrayD::from_shape_vec(IxDyn(&[2]), vec![5, 8]).unwrap(),
                    )),
                ),
                RecordField::new(
                    "CORR_PRODUCT",
                    Value::Array(ArrayValue::Int32(ArrayD::zeros(IxDyn(&[2, 2])))),
                ),
                RecordField::new("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
            ]))
            .unwrap();
        ms.subtable_mut(casa_ms::SubtableId::DataDescription)
            .unwrap()
            .add_row(RecordValue::new(vec![
                RecordField::new("SPECTRAL_WINDOW_ID", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new("POLARIZATION_ID", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
            ]))
            .unwrap();
        ms.main_table_mut()
            .add_column(
                ColumnSchema::array_variable("DATA", PrimitiveType::Complex32, Some(2)),
                None,
            )
            .unwrap();
        ms.main_table_mut()
            .add_column(
                ColumnSchema::array_variable("WEIGHT_SPECTRUM", PrimitiveType::Float32, Some(2)),
                None,
            )
            .unwrap();
        for row_idx in 0..2 {
            let mut fields: Vec<RecordField> = REQUIRED_COLUMNS
                .iter()
                .map(|column| {
                    let value = match (column.name, column.data_type, column.column_kind) {
                        ("ANTENNA2", _, _) => Value::Scalar(ScalarValue::Int32(1)),
                        ("TIME" | "TIME_CENTROID", _, _) => {
                            Value::Scalar(ScalarValue::Float64(100.0 + row_idx as f64 * 10.0))
                        }
                        (_, PrimitiveType::Int32, ColumnKind::Scalar) => {
                            Value::Scalar(ScalarValue::Int32(0))
                        }
                        (_, PrimitiveType::Float64, ColumnKind::Scalar) => {
                            Value::Scalar(ScalarValue::Float64(1.0))
                        }
                        (_, PrimitiveType::Bool, ColumnKind::Scalar) => {
                            Value::Scalar(ScalarValue::Bool(false))
                        }
                        (_, PrimitiveType::Bool, ColumnKind::VariableArray { ndim }) => {
                            let shape = if ndim == 2 { vec![2, 4] } else { vec![1; ndim] };
                            Value::Array(ArrayValue::Bool(ArrayD::from_elem(IxDyn(&shape), false)))
                        }
                        (_, PrimitiveType::Float64, ColumnKind::FixedArray { shape }) => {
                            Value::Array(ArrayValue::Float64(ArrayD::zeros(IxDyn(shape))))
                        }
                        (_, PrimitiveType::Float32, ColumnKind::VariableArray { ndim: 1 }) => {
                            Value::Array(ArrayValue::Float32(ArrayD::from_elem(IxDyn(&[2]), 1.0)))
                        }
                        _ => unreachable!("unexpected MAIN column {}", column.name),
                    };
                    RecordField::new(column.name, value)
                })
                .collect();
            let cell = ArrayD::from_shape_vec(
                IxDyn(&[2, 4]).f(),
                (0..8)
                    .map(|i| Complex32::new(i as f32, -(i as f32)))
                    .collect(),
            )
            .unwrap();
            fields.push(RecordField::new(
                "DATA",
                Value::Array(ArrayValue::Complex32(cell)),
            ));
            if define_first_row_spectrum && row_idx == 0 {
                fields.push(RecordField::new(
                    "WEIGHT_SPECTRUM",
                    Value::Array(ArrayValue::Float32(ArrayD::from_elem(IxDyn(&[2, 4]), 1.0))),
                ));
            }
            ms.main_table_mut()
                .add_row(RecordValue::new(fields))
                .unwrap();
        }
        ms.save_as_standard(&path).unwrap();
        path.canonicalize().unwrap()
    }

    #[test]
    fn multi_ms_output_planning_fails_before_initializing_first_partition() {
        use crate::statwt::{
            StatWtAlgorithm, StatWtCombine, StatWtDataColumn, StatWtTimeBin, estimate_statwt,
        };

        let scratch = tempfile::tempdir().unwrap();
        // Part 0 has uninitialized WEIGHT_SPECTRUM (would be initialized on write);
        // Part 1 has row 0 defined and row 1 undefined -> planning must fail before mutating Part 0.
        let p0 = make_multi_ms_part(scratch.path(), "part0.ms", false);
        let p1 = make_multi_ms_part(scratch.path(), "part1.ms", true);
        let mms = scratch.path().join("inconsistent.mms");
        let members = vec![
            Table::open(TableOptions::new(&p0)).unwrap(),
            Table::open(TableOptions::new(&p1)).unwrap(),
        ];
        let info = TableInfo {
            table_type: "MeasurementSet".into(),
            sub_type: "CONCATENATED".into(),
            readme: Vec::new(),
        };
        Table::concat(members)
            .unwrap()
            .save_with_info(TableOptions::new(&mms), &info)
            .unwrap();
        let mut locks = StatWtMs::write_locks(&[p0.clone(), p1.clone()]).unwrap();
        let mut ms = StatWtMs::open(&mms, false).unwrap();
        let selection = ms.select(&MsSelection::default()).unwrap();
        let opts = StatWtOptions {
            data_column: StatWtDataColumn::Data,
            algorithm: StatWtAlgorithm::Classic,
            minimum_samples: 2,
            combine: StatWtCombine::default(),
            time_bin: StatWtTimeBin::Timestamps(1),
            sliding: false,
            channel_bin: StatWtChannelBin::Channels(2),
            fit_spw: String::new(),
            exclude_channels: false,
            weight_range: None,
        };
        let err = estimate_statwt(&mut ms, &selection, &opts, Some(&mut locks)).unwrap_err();
        assert!(
            err.to_string()
                .contains("WEIGHT_SPECTRUM is undefined at row 1"),
            "{err}"
        );
        drop(ms);
        for lock in locks.into_values() {
            lock.release().unwrap();
        }
        // Part 0 must remain completely unmutated (WEIGHT_SPECTRUM row 0 still undefined, no SIGMA_SPECTRUM).
        let after0 = MeasurementSet::open(&p0).unwrap();
        assert!(
            after0
                .main_table()
                .column_accessor("WEIGHT_SPECTRUM")
                .unwrap()
                .array_cells_owned_uncached(&[0])
                .unwrap()[0]
                .is_none()
        );
        assert!(!has_column(after0.main_table(), "SIGMA_SPECTRUM"));
    }
}
