// SPDX-License-Identifier: LGPL-3.0-or-later
//! Validated row-axis writes through the MeasurementSet mutation session.

use std::collections::{BTreeMap, HashMap};

use casa_core::{ArrayValue, RecordValue, ScalarValue};
use casa_tables::{
    ArrayShapeContract, ColumnType, RequiredScalarColumnValues, Table, TableWriteLock,
};
use ndarray::{ArrayD, ArrayViewD, Axis, IxDyn};

use super::polarization_axis::WritePolarization;
use super::write_record::{Column, WriteColumn, write_columns};
use super::{BaselineGrid, VisibilityPolarization, input, rows_by_time};
use casa_ms::{MeasurementSet, MsError, MsResult};
use casa_ms::{
    MeasurementSetColumnStorage, MeasurementSetColumnWriteMode, MeasurementSetMutationBatch,
    MeasurementSetMutationColumnBatch, MeasurementSetMutationColumnValues,
    MeasurementSetWriteColumnPlan, MeasurementSetWriteError, MeasurementSetWritePlan,
    MeasurementSetWriteResources, MeasurementSetWriteSession, TARGET_BATCH_BYTES,
};

mod cell_selection;
mod legacy;
use cell_selection::{patch_cell, patch_converted_flags};
pub use legacy::{LegacyVisibilityWriteGrid, LegacyVisibilityWriteOptions};

/// The baseline-axis layout established by `getdata` for a visibility write.
#[derive(Clone, Copy, Default)]
pub struct VisibilityWriteOptions<'a> {
    /// The number of gap slots between adjacent antenna groups.
    pub baseline_gap: Option<i32>,
    /// Whether the baseline record was read with a stride that omits rows.
    pub sampled_baselines: bool,
    /// The most recent visibility read used a baseline axis. A grid with
    /// one integration then omits its trailing time dimension.
    pub recent_baseline_read: bool,
    /// The declared baselines when a positioned chunk represents a subset.
    pub baseline_pairs: Option<&'a [(i32, i32)]>,
    /// The recorded correlations selected by `selectpolarization`.
    pub polarization: Option<&'a VisibilityPolarization>,
    /// A positioned cursor supplies its own row ordering.
    pub iterator: bool,
}

struct WriteGrid {
    shape: [usize; 2],
    positions: Vec<[usize; 2]>,
    collapsed: bool,
}

#[derive(Clone, Copy)]
struct RecordedLayout<'a> {
    shape: [usize; 2],
    projection: Option<WritePolarization<'a>>,
}

impl<'a> RecordedLayout<'a> {
    fn polarization(&self, field: &WriteColumn) -> Option<WritePolarization<'a>> {
        self.projection.filter(|_| field.select_polarization)
    }

    fn patches(&self, field: &WriteColumn) -> bool {
        self.polarization(field).is_some() || field.channels.is_some()
    }

    fn projected_shape(&self, field: &WriteColumn) -> [usize; 2] {
        let [correlations, channels] = self.shape;
        [
            self.polarization(field)
                .map_or(correlations, WritePolarization::count),
            field
                .channels
                .map_or(channels, |selection| selection.count()),
        ]
    }
}

impl WriteGrid {
    fn new(main: &Table, rows: &[usize], options: VisibilityWriteOptions<'_>) -> MsResult<Self> {
        if options.sampled_baselines {
            return Err(input(
                "putdata cannot write a downsampled baseline-axis record",
            ));
        }
        let gap = options.baseline_gap.ok_or_else(|| {
            input("call getdata with ifraxis=True before writing a baseline-axis record")
        })?;
        let columns =
            main.required_scalar_columns_owned_for_rows(&["TIME", "ANTENNA1", "ANTENNA2"], rows)?;
        let grid = BaselineGrid::new(&columns, options.baseline_pairs, gap)?;
        Ok(Self {
            shape: [grid.baseline_count(), grid.time_count()],
            positions: grid.write_positions(&columns)?,
            collapsed: options.recent_baseline_read && grid.time_count() == 1,
        })
    }
}

/// Normalized visibility arrays and their mapping from the public MS view.
pub struct VisibilityWriteRecord<'a> {
    rows: Vec<usize>,
    columns: Vec<WriteColumn>,
    grid: Option<WriteGrid>,
    polarization: Option<&'a VisibilityPolarization>,
}

/// Validated destination rows for one physical MAIN table.
pub struct VisibilityWritePart<'a> {
    rows: Vec<usize>,
    positions: Vec<usize>,
    names: Vec<String>,
    layouts: Vec<RecordedLayout<'a>>,
    plan: MeasurementSetWritePlan,
}

impl<'a> VisibilityWriteRecord<'a> {
    /// Whether this field can be written by `putdata`.
    pub fn accepts_column(name: &str) -> bool {
        Column::from_name(name).is_some()
    }

    /// Interpret the input record using the same ordering and grid as `getdata`.
    ///
    /// # Errors
    /// A recognized item cannot be converted or its row or baseline axis is invalid.
    pub fn new(
        main: &Table,
        mut rows: Vec<usize>,
        items: RecordValue,
        options: VisibilityWriteOptions<'a>,
    ) -> MsResult<Self> {
        let columns = write_columns(main, items, false)?;
        let full_grid = columns
            .iter()
            .any(|field| field.values.ndim() == field.column.cell_rank() + 2);
        if !options.iterator && options.polarization.is_some() && !columns.is_empty() {
            let ordered = rows_by_time(main, &rows)?;
            if let std::borrow::Cow::Owned(ordered) = ordered {
                rows = ordered;
            }
        }
        let grid = (full_grid || (options.recent_baseline_read && !columns.is_empty()))
            .then(|| WriteGrid::new(main, &rows, options))
            .transpose()?;
        for field in &columns {
            let shape = field.values.shape();
            let axes = shape.get(field.column.cell_rank()..).unwrap_or_default();
            let covers_selection = match axes {
                [count] => {
                    *count
                        >= grid
                            .as_ref()
                            .filter(|grid| grid.collapsed)
                            .map_or(rows.len(), |grid| grid.shape[0])
                }
                [baseline, time] => grid
                    .as_ref()
                    .is_some_and(|grid| *baseline >= grid.shape[0] && *time >= grid.shape[1]),
                _ => false,
            };
            if !covers_selection {
                return Err(input(format!(
                    "putdata {} shape {shape:?} requires {} selected rows",
                    field.column.name(),
                    rows.len()
                )));
            }
        }
        Ok(Self {
            rows,
            columns,
            grid,
            polarization: options.polarization,
        })
    }

    /// Logical rows in the order represented by the record's row axis.
    pub fn rows(&self) -> &[usize] {
        &self.rows
    }

    /// Recognized logical columns, in the normalized record order.
    pub fn column_names(&self) -> impl ExactSizeIterator<Item = &'static str> + '_ {
        self.columns.iter().map(|field| field.column.name())
    }

    /// Validate one physical destination before writing any of the record.
    /// Each pair gives a physical row and its position in the logical record.
    ///
    /// # Errors
    /// A row, column binding, dtype, physical cell shape, or write budget is invalid.
    pub fn prepare_part(
        &self,
        ms: &MeasurementSet,
        targets: Vec<(usize, usize)>,
        names: Vec<String>,
    ) -> MsResult<VisibilityWritePart<'a>> {
        if names.len() != self.columns.len()
            || targets.iter().any(|&(_, source)| source >= self.rows.len())
        {
            return Err(input("invalid visibility write projection"));
        }
        let (rows, positions): (Vec<_>, Vec<_>) = targets.into_iter().unzip();
        if rows.is_empty() || rows.iter().any(|&row| row >= ms.row_count()) {
            return Err(input("putdata row is outside the physical MeasurementSet"));
        }
        if names.iter().collect::<std::collections::HashSet<_>>().len() != names.len() {
            return Err(input(
                "putdata record resolves more than once to the same physical column",
            ));
        }
        let layouts = if self
            .columns
            .iter()
            .any(|field| field.column.cell_rank() > 0)
        {
            let polarization = self
                .polarization
                .filter(|_| self.columns.iter().any(|field| field.select_polarization));
            recorded_cell_layouts(ms, &rows, polarization)?
        } else {
            Vec::new()
        };
        let plans = self
            .columns
            .iter()
            .zip(&names)
            .map(|(field, name)| row_column_plan(ms.main_table(), field, name, &layouts))
            .collect::<MsResult<Vec<_>>>()?;
        let bytes_per_row = plans.iter().try_fold(0usize, |total, field| {
            total
                .checked_add(field.bytes_per_row)
                .ok_or_else(|| input("putdata row size overflow"))
        })?;
        let resources = bounded_write_resources(
            MeasurementSetWriteResources::from_system_memory(1).map_err(write_error)?,
            bytes_per_row,
        )?;
        let plan = MeasurementSetWritePlan::selected_row_mutation(rows.clone(), plans, resources)
            .map_err(write_error)?;
        if self.polarization.is_some() || self.columns.iter().any(|field| field.channels.is_some())
        {
            // Test every original cell needed to preserve recorded hands before
            // publishing any member or batch of the public write.
            for (field, name) in self.columns.iter().zip(&names) {
                let rank = field.column.cell_rank();
                if rank == 0 {
                    continue;
                }
                for (rows, layouts) in rows
                    .chunks(plan.batch_rows())
                    .zip(layouts.chunks(plan.batch_rows()))
                {
                    if layouts.iter().any(|layout| layout.patches(field)) {
                        read_projected_originals(ms.main_table(), name, rows, layouts, field)?;
                    }
                }
            }
        }
        Ok(VisibilityWritePart {
            rows,
            positions,
            names,
            layouts,
            plan,
        })
    }

    /// Apply the same CASA visibility record conversion to a detached
    /// in-memory MeasurementSet. Validate and prepare all requested cells
    /// before changing the active view.
    /// # Errors
    /// A destination cell, source shape, or column value is invalid.
    pub fn write_memory_records(ms: &mut MeasurementSet, records: &[Self]) -> MsResult<()> {
        let mut updates = Vec::new();
        for record in records {
            if record.columns.is_empty() {
                continue;
            }
            let targets = record
                .rows
                .iter()
                .copied()
                .zip(0..)
                .collect::<BTreeMap<_, _>>();
            let names = record.column_names().map(str::to_owned).collect();
            let part = record.prepare_part(ms, targets.into_iter().collect(), names)?;
            for (field, name) in record.columns.iter().zip(&part.names) {
                let layouts = if field.column.cell_rank() == 0 {
                    &[][..]
                } else {
                    &part.layouts
                };
                let values = row_column_batch(
                    ms.main_table(),
                    field,
                    name,
                    &part.rows,
                    &part.positions,
                    layouts,
                    record.grid.as_ref(),
                )?;
                updates.push((part.rows.clone(), values));
            }
        }
        let mut main = ms.main_table_mut().row_accessor_mut();
        for (rows, column) in updates {
            let values = column.values.into_values();
            for (row, value) in rows.into_iter().zip(values) {
                main.set_cell(row, &column.name, value)?;
            }
        }
        Ok(())
    }

    /// Persist a validated part while the caller holds that MAIN table's lock.
    ///
    /// # Errors
    /// The storage manager cannot read or persist one of the selected cells.
    pub fn write_part(
        &self,
        ms: &mut MeasurementSet,
        lock: &mut TableWriteLock,
        part: VisibilityWritePart<'a>,
    ) -> MsResult<()> {
        let VisibilityWritePart {
            rows,
            positions,
            names,
            layouts,
            plan,
        } = part;
        let batch_rows = plan.batch_rows();
        MeasurementSetWriteSession::mutate_selected_rows(
            ms,
            plan,
            Some(lock),
            write_error,
            |writer, ms| {
                for (batch, rows) in rows.chunks(batch_rows).enumerate() {
                    let first = batch * batch_rows;
                    let range = first..first + rows.len();
                    let values = self
                        .columns
                        .iter()
                        .zip(&names)
                        .map(|(field, name)| {
                            let recorded = if field.column.cell_rank() == 0 {
                                &[]
                            } else {
                                &layouts[range.clone()]
                            };
                            row_column_batch(
                                ms.main_table(),
                                field,
                                name,
                                rows,
                                &positions[range.clone()],
                                recorded,
                                self.grid.as_ref(),
                            )
                        })
                        .collect::<MsResult<Vec<_>>>()?;
                    writer
                        .write_mutation_batch(
                            ms,
                            MeasurementSetMutationBatch {
                                row_indices: rows.to_vec(),
                                columns: values,
                            },
                        )
                        .map_err(write_error)?;
                }
                Ok(())
            },
        )?;
        Ok(())
    }
}

fn bounded_write_resources(
    mut resources: MeasurementSetWriteResources,
    bytes_per_row: usize,
) -> MsResult<MeasurementSetWriteResources> {
    let minimum_budget = bytes_per_row
        .checked_add(resources.tiled_column_buffer_bytes)
        .ok_or_else(|| input("putdata row size overflow"))?;
    resources.available_bytes = resources
        .available_bytes
        .min(TARGET_BATCH_BYTES.max(minimum_budget));
    Ok(resources)
}

fn write_error(error: MeasurementSetWriteError) -> MsError {
    input(error.to_string())
}

fn recorded_cell_layouts<'a>(
    ms: &MeasurementSet,
    rows: &[usize],
    requested: Option<&'a VisibilityPolarization>,
) -> MsResult<Vec<RecordedLayout<'a>>> {
    let names = ["DATA_DESC_ID"];
    let ids = ms
        .main_table()
        .required_scalar_columns_owned_for_rows(&names, rows)?;
    let Some(RequiredScalarColumnValues::Int32(ids)) = ids.get(names[0]) else {
        return Err(input("DATA_DESC_ID must contain an integer"));
    };
    let descriptions = ms.data_description()?;
    let windows = ms.spectral_window()?;
    let polarizations = ms.polarization()?;
    let mut layouts = HashMap::new();
    ids.iter()
        .map(|&id| {
            if let Some(&layout) = layouts.get(&id) {
                return Ok(layout);
            }
            let description = nonnegative(id, "DATA_DESC_ID")?;
            let window = nonnegative(
                descriptions.spectral_window_id(description)?,
                "SPECTRAL_WINDOW_ID",
            )?;
            let polarization = nonnegative(
                descriptions.polarization_id(description)?,
                "POLARIZATION_ID",
            )?;
            let shape = [
                nonnegative(polarizations.num_corr(polarization)?, "NUM_CORR")?,
                nonnegative(windows.num_chan(window)?, "NUM_CHAN")?,
            ];
            let projection = requested
                .map(|selected| selected.write_projection(id))
                .transpose()?;
            match projection {
                Some(WritePolarization::Stored(indices))
                    if indices.is_empty() || indices.iter().any(|&index| index >= shape[0]) =>
                {
                    return Err(input(
                        "selected polarization is outside the recorded correlations",
                    ));
                }
                Some(WritePolarization::Converted { plan, .. }) => {
                    let _ = plan.flag_dependencies(shape[0])?;
                }
                _ => {}
            }
            let layout = RecordedLayout { shape, projection };
            layouts.insert(id, layout);
            Ok(layout)
        })
        .collect()
}

fn nonnegative(value: i32, name: &str) -> MsResult<usize> {
    usize::try_from(value).map_err(|_| input(format!("negative {name}")))
}

fn row_column_plan(
    table: &Table,
    field: &WriteColumn,
    name: &str,
    layouts: &[RecordedLayout<'_>],
) -> MsResult<MeasurementSetWriteColumnPlan> {
    let column = field.column;
    let rank = column.cell_rank();
    let shape = field.values.shape();
    let descriptor = table
        .schema()
        .and_then(|schema| schema.column(name))
        .ok_or_else(|| input(format!("putdata physical column {name} is unavailable")))?;
    let valid_shape = match descriptor.column_type() {
        ColumnType::Scalar => rank == 0,
        ColumnType::Array(ArrayShapeContract::Fixed { shape }) => {
            rank != 0 && layouts.iter().all(|layout| layout.shape[..rank] == **shape)
        }
        ColumnType::Array(ArrayShapeContract::Variable { ndim }) => {
            rank != 0 && ndim.is_none_or(|ndim| ndim == rank)
        }
        _ => false,
    };
    if descriptor.data_type() != Some(field.values.primitive_type()) || !valid_shape {
        return Err(input(format!(
            "putdata physical column {name} has an incompatible type or shape"
        )));
    }
    if column != Column::Flag
        && layouts.iter().any(|layout| {
            matches!(
                layout.polarization(field),
                Some(WritePolarization::Converted { .. })
            )
        })
    {
        return Err(input("putdataold can only invert a converted FLAG"));
    }
    if layouts.iter().any(|layout| {
        layout.projected_shape(field)[..rank] != shape[..rank]
            || field.channels.is_some_and(|channels| {
                channels
                    .ranges()
                    .last()
                    .is_some_and(|span| span.end > layout.shape[1])
            })
    }) {
        return Err(input(format!(
            "putdata {name} shape {shape:?} differs from the recorded cell shape"
        )));
    }
    let mut physical_shape = [1, 1];
    physical_shape[..rank].copy_from_slice(&shape[..rank]);
    for (axis, length) in physical_shape[..rank].iter_mut().enumerate() {
        if let Some(maximum) = layouts.iter().map(|layout| layout.shape[axis]).max() {
            *length = maximum;
        }
    }
    let bytes_per_row =
        physical_shape[..rank]
            .iter()
            .try_fold(column.cell_bytes(), |bytes, size| {
                bytes
                    .checked_mul(*size)
                    .ok_or_else(|| input(format!("putdata {name} cell size overflow")))
            })?;
    Ok(MeasurementSetWriteColumnPlan {
        name: name.into(),
        bytes_per_row,
        mode: MeasurementSetColumnWriteMode::Replace,
        storage_manager: MeasurementSetColumnStorage::Persisted,
        tile_shape: None,
        create_source_column: None,
    })
}

fn row_column_batch(
    table: &Table,
    field: &WriteColumn,
    name: &str,
    rows: &[usize],
    positions: &[usize],
    layouts: &[RecordedLayout<'_>],
    grid: Option<&WriteGrid>,
) -> MsResult<MeasurementSetMutationColumnBatch> {
    let rank = field.column.cell_rank();
    macro_rules! cells {
        ($values:ident, $variant:ident) => {{
            let rows = positions
                .iter()
                .map(|&row| ArrayValue::$variant(input_cell($values, rank, row, grid).to_owned()));
            MeasurementSetMutationColumnValues::Arrays(rows.collect())
        }};
    }
    let mut values = match &field.values {
        ArrayValue::Bool(values) if field.column == Column::FlagRow => {
            MeasurementSetMutationColumnValues::Scalars(
                positions
                    .iter()
                    .map(|&row| ScalarValue::Bool(input_cell(values, rank, row, grid)[IxDyn(&[])]))
                    .collect(),
            )
        }
        ArrayValue::Bool(values) => cells!(values, Bool),
        ArrayValue::Float32(values) => cells!(values, Float32),
        ArrayValue::Complex32(values) => cells!(values, Complex32),
        _ => unreachable!("putdata arrays have been normalized to storage precision"),
    };
    if let MeasurementSetMutationColumnValues::Arrays(new) = &mut values {
        patch_recorded_cells(table, name, rows, layouts, field, new)?;
    }
    Ok(MeasurementSetMutationColumnBatch {
        name: name.into(),
        values,
    })
}

fn patch_recorded_cells(
    table: &Table,
    name: &str,
    rows: &[usize],
    layouts: &[RecordedLayout<'_>],
    field: &WriteColumn,
    values: &mut [ArrayValue],
) -> MsResult<()> {
    if layouts.iter().all(|layout| !layout.patches(field)) {
        return Ok(());
    }
    let old = read_projected_originals(table, name, rows, layouts, field)?;
    for ((original, layout), value) in old.into_iter().zip(layouts).zip(values) {
        if !layout.patches(field) {
            continue;
        }
        let mut previous =
            original.ok_or_else(|| input(format!("putdata recorded {name} cell is undefined")))?;
        patch_recorded_cell(
            &mut previous,
            value,
            layout.polarization(field),
            field.channels,
        )?;
        *value = previous;
    }
    Ok(())
}

fn patch_recorded_cell(
    original: &mut ArrayValue,
    selected: &ArrayValue,
    polarization: Option<WritePolarization<'_>>,
    channels: Option<super::VisibilityChannels>,
) -> MsResult<()> {
    let correlations = match polarization {
        Some(WritePolarization::Stored(indices)) => Some(indices),
        Some(WritePolarization::Converted { plan, .. }) => {
            let (ArrayValue::Bool(original), ArrayValue::Bool(selected)) = (original, selected)
            else {
                return Err(input("putdataold can only invert a converted FLAG"));
            };
            let dependencies = plan
                .flag_dependencies(original.shape()[0])?
                .collect::<Vec<_>>();
            patch_converted_flags(original, selected, &dependencies, channels);
            return Ok(());
        }
        None => None,
    };
    match (original, selected) {
        (ArrayValue::Bool(old), ArrayValue::Bool(new)) => {
            patch_cell(old, new, correlations, channels)
        }
        (ArrayValue::Float32(old), ArrayValue::Float32(new)) => {
            patch_cell(old, new, correlations, channels)
        }
        (ArrayValue::Complex32(old), ArrayValue::Complex32(new)) => {
            patch_cell(old, new, correlations, channels)
        }
        _ => return Err(input("putdata recorded cell has an incompatible type")),
    }
    Ok(())
}

fn read_projected_originals(
    table: &Table,
    name: &str,
    rows: &[usize],
    layouts: &[RecordedLayout<'_>],
    field: &WriteColumn,
) -> MsResult<Vec<Option<ArrayValue>>> {
    let originals = table
        .column_accessor(name)?
        .array_cells_owned_uncached(rows)?;
    for (original, layout) in originals.iter().zip(layouts) {
        if !layout.patches(field) {
            continue;
        }
        let original = original.as_ref().ok_or_else(|| {
            let axis = if field.channels.is_some() {
                "samples"
            } else {
                "correlations"
            };
            input(format!(
                "putdata cannot update selected {axis} of undefined {name}"
            ))
        })?;
        if original.shape() != &layout.shape[..field.column.cell_rank()]
            || original.primitive_type() != field.values.primitive_type()
        {
            return Err(input(format!(
                "putdata recorded {name} cell has an incompatible type or shape"
            )));
        }
    }
    Ok(originals)
}

fn input_cell<'a, T>(
    values: &'a ArrayD<T>,
    rank: usize,
    row: usize,
    grid: Option<&WriteGrid>,
) -> ArrayViewD<'a, T> {
    if values.ndim() == rank + 1 {
        let position = grid
            .filter(|grid| grid.collapsed)
            .map_or(row, |grid| grid.positions[row][0]);
        values.index_axis(Axis(rank), position)
    } else {
        let [baseline, time] = grid.expect("validated baseline-axis record").positions[row];
        values
            .index_axis(Axis(rank + 1), time)
            .index_axis_move(Axis(rank), baseline)
    }
}

#[cfg(test)]
mod tests {
    use casa_coordinates::StokesType;
    use casa_core::{Complex32, PrimitiveType, RecordField, Value};
    use casa_ms::{
        ColumnDef, ColumnKind, MeasurementSetBuilder, OptionalMainColumn, SubtableId, schema,
    };
    use ndarray::ShapeBuilder;

    use super::*;

    #[test]
    fn bounded_write_resources_reserves_tiled_buffer_for_large_rows() {
        let tiled = 8 * 1024 * 1024;
        let large_row = 30 * 1024 * 1024;
        let col = MeasurementSetWriteColumnPlan {
            name: "DATA".to_owned(),
            bytes_per_row: large_row,
            mode: MeasurementSetColumnWriteMode::Replace,
            storage_manager: MeasurementSetColumnStorage::Persisted,
            tile_shape: None,
            create_source_column: None,
        };
        let ample = MeasurementSetWriteResources {
            available_bytes: 512 * 1024 * 1024,
            maximum_live_batches: 1,
            tiled_column_buffer_bytes: tiled,
        };
        let bounded = bounded_write_resources(ample, large_row).unwrap();
        assert_eq!(bounded.available_bytes, large_row + tiled);
        let plan =
            MeasurementSetWritePlan::selected_row_mutation(vec![0], vec![col.clone()], bounded)
                .expect("large row should fit with ample RAM");
        assert_eq!(plan.batch_rows(), 1);

        let tight = MeasurementSetWriteResources {
            available_bytes: 32 * 1024 * 1024,
            maximum_live_batches: 1,
            tiled_column_buffer_bytes: tiled,
        };
        let bounded_tight = bounded_write_resources(tight, large_row).unwrap();
        assert!(
            MeasurementSetWritePlan::selected_row_mutation(vec![0], vec![col], bounded_tight)
                .is_err()
        );
        assert!(bounded_write_resources(ample, usize::MAX).is_err());
    }

    fn minimal_two_corr_ms(path: &std::path::Path) -> MeasurementSet {
        let mut ms = MeasurementSet::create(
            path,
            MeasurementSetBuilder::new().with_main_column(OptionalMainColumn::Data),
        )
        .unwrap();
        let freqs = ArrayValue::Float64(
            ArrayD::from_shape_vec(vec![4], vec![1.0e9, 1.001e9, 1.002e9, 1.003e9]).unwrap(),
        );
        let widths = ArrayValue::Float64(ArrayD::from_shape_vec(vec![4], vec![1.0e6; 4]).unwrap());
        ms.subtable_mut(SubtableId::SpectralWindow)
            .unwrap()
            .add_row(RecordValue::new(vec![
                RecordField::new("NUM_CHAN", Value::Scalar(ScalarValue::Int32(4))),
                RecordField::new("NAME", Value::Scalar(ScalarValue::String("SPW0".into()))),
                RecordField::new("REF_FREQUENCY", Value::Scalar(ScalarValue::Float64(1.0e9))),
                RecordField::new(
                    "TOTAL_BANDWIDTH",
                    Value::Scalar(ScalarValue::Float64(4.0e6)),
                ),
                RecordField::new("CHAN_FREQ", Value::Array(freqs)),
                RecordField::new("CHAN_WIDTH", Value::Array(widths.clone())),
                RecordField::new("EFFECTIVE_BW", Value::Array(widths.clone())),
                RecordField::new("RESOLUTION", Value::Array(widths)),
                RecordField::new("MEAS_FREQ_REF", Value::Scalar(ScalarValue::Int32(5))),
                RecordField::new("NET_SIDEBAND", Value::Scalar(ScalarValue::Int32(1))),
                RecordField::new("FREQ_GROUP", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new(
                    "FREQ_GROUP_NAME",
                    Value::Scalar(ScalarValue::String(String::new())),
                ),
                RecordField::new("IF_CONV_CHAIN", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
            ]))
            .unwrap();
        ms.subtable_mut(SubtableId::Polarization)
            .unwrap()
            .add_row(RecordValue::new(vec![
                RecordField::new("NUM_CORR", Value::Scalar(ScalarValue::Int32(2))),
                RecordField::new(
                    "CORR_TYPE",
                    Value::Array(ArrayValue::Int32(
                        ArrayD::from_shape_vec(vec![2], vec![5, 8]).unwrap(),
                    )),
                ),
                RecordField::new(
                    "CORR_PRODUCT",
                    Value::Array(ArrayValue::Int32(
                        ArrayD::from_shape_vec(vec![2, 2], vec![0, 0, 1, 1]).unwrap(),
                    )),
                ),
                RecordField::new("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
            ]))
            .unwrap();
        ms.subtable_mut(SubtableId::DataDescription)
            .unwrap()
            .add_row(RecordValue::new(vec![
                RecordField::new("SPECTRAL_WINDOW_ID", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new("POLARIZATION_ID", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
            ]))
            .unwrap();
        let main_schema = ms.main_table().schema().unwrap().clone();
        let all_cols: Vec<&ColumnDef> = schema::main_table::REQUIRED_COLUMNS
            .iter()
            .chain(schema::main_table::OPTIONAL_COLUMNS.iter())
            .collect();
        let fields: Vec<RecordField> = main_schema
            .columns()
            .iter()
            .map(|col| {
                let value = match col.name() {
                    "ANTENNA1" => Value::Scalar(ScalarValue::Int32(0)),
                    "ANTENNA2" => Value::Scalar(ScalarValue::Int32(1)),
                    "TIME" | "TIME_CENTROID" => Value::Scalar(ScalarValue::Float64(100.0)),
                    "EXPOSURE" | "INTERVAL" => Value::Scalar(ScalarValue::Float64(10.0)),
                    "UVW" => Value::Array(ArrayValue::Float64(
                        ArrayD::from_shape_vec(vec![3], vec![1.0, 2.0, 3.0]).unwrap(),
                    )),
                    "DATA" => Value::Array(ArrayValue::Complex32(
                        ArrayD::from_shape_vec(IxDyn(&[2, 4]).f(), vec![Complex32::ONE; 8])
                            .unwrap(),
                    )),
                    "FLAG" => Value::Array(ArrayValue::Bool(
                        ArrayD::from_shape_vec(IxDyn(&[2, 4]).f(), vec![false; 8]).unwrap(),
                    )),
                    "WEIGHT" | "SIGMA" => Value::Array(ArrayValue::Float32(
                        ArrayD::from_shape_vec(vec![2], vec![1.0, 1.0]).unwrap(),
                    )),
                    "FLAG_CATEGORY" => Value::Array(ArrayValue::Bool(
                        ArrayD::from_shape_vec(vec![1, 4, 2], vec![false; 8]).unwrap(),
                    )),
                    _ => {
                        let def = all_cols.iter().find(|c| c.name == col.name()).unwrap();
                        match def.column_kind {
                            ColumnKind::Scalar => match def.data_type {
                                PrimitiveType::Int32 => Value::Scalar(ScalarValue::Int32(0)),
                                PrimitiveType::Float64 => Value::Scalar(ScalarValue::Float64(0.0)),
                                PrimitiveType::Bool => Value::Scalar(ScalarValue::Bool(false)),
                                _ => Value::Scalar(ScalarValue::Int32(0)),
                            },
                            _ => Value::Array(ArrayValue::Bool(
                                ArrayD::from_shape_vec(vec![0], vec![]).unwrap(),
                            )),
                        }
                    }
                };
                RecordField::new(col.name(), value)
            })
            .collect();
        ms.main_table_mut()
            .add_row(RecordValue::new(fields))
            .unwrap();
        ms.save().unwrap();
        MeasurementSet::open(path).unwrap()
    }

    #[test]
    fn prepare_part_rejects_converted_polarization_on_non_flag_before_write() {
        let dir = tempfile::tempdir().unwrap();
        let ms = minimal_two_corr_ms(&dir.path().join("converted.ms"));
        let pol = VisibilityPolarization::converted(&ms, vec![StokesType::I]).unwrap();
        let stokes_data =
            ArrayD::from_shape_vec(IxDyn(&[1, 4, 1]).f(), vec![Complex32::ONE; 4]).unwrap();
        let items = RecordValue::new(vec![RecordField::new(
            "data",
            Value::Array(ArrayValue::Complex32(stokes_data)),
        )]);
        let record = VisibilityWriteRecord::new(
            ms.main_table(),
            vec![0],
            items,
            VisibilityWriteOptions {
                polarization: Some(&pol),
                ..Default::default()
            },
        )
        .unwrap();
        let err = record
            .prepare_part(&ms, vec![(0, 0)], vec!["DATA".to_owned()])
            .err()
            .expect("Converted DATA must be rejected during prepare_part");
        assert!(err.to_string().contains("converted FLAG"), "{err}");
    }

    #[test]
    fn write_memory_records_skips_empty_column_record() {
        let dir = tempfile::tempdir().unwrap();
        let mut ms = minimal_two_corr_ms(&dir.path().join("empty_cols.ms"));
        let empty = VisibilityWriteRecord::new(
            ms.main_table(),
            vec![0],
            RecordValue::default(),
            VisibilityWriteOptions::default(),
        )
        .unwrap();
        VisibilityWriteRecord::write_memory_records(&mut ms, &[empty]).unwrap();
    }
}
