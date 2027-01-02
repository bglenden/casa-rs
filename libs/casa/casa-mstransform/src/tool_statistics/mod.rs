// SPDX-License-Identifier: LGPL-3.0-or-later
//! Visibility statistics for the public MeasurementSet tool.

use std::collections::BTreeMap;
use std::path::Path;

use casa_core::{RecordField, RecordValue, Value};
use casa_tables::{Table, TableOptions, TablePartNames};

use crate::{PreparedTransformInputView, TransformInputView};
use casa_ms::selection::{
    ResolvedMsSelection, resolve_casa_selection_with_channel_segments,
    resolve_casa_selection_with_system_budget,
};
use casa_ms::{MeasurementSet, MsError, MsResult, MsSelection};

mod cube;
mod packed;
mod record;
mod reduction;
mod rows;
mod scalar;
mod spec;
pub mod task;
mod time_average;

pub use task::{VisStatOptions, visstat, visstat_ms};

use cube::{CubeInput, CubeReduction, SampleAxes};
use packed::{PackedTarget, PhysicalPart};
use record::{legacy_record, modern_record};
use reduction::Moments;
use rows::{Row, read_rows};
use spec::{Axis, Column, Weighting};
use time_average::TimeAverage;

/// Selection, projection and reporting options for a public MS tool reduction.
pub struct ToolStatisticsOptions {
    /// CASA column name or alias.
    pub column: String,
    /// Projection for complex values: real, imaginary, amplitude or phase.
    pub complex_value: String,
    /// Omit flagged values according to the column's mask.
    pub use_flags: bool,
    /// Use per-visibility weights when the selected column supports them.
    pub use_weights: bool,
    /// CASA selection expressions applied to the current logical attachment.
    pub selection: MsSelection,
    /// Comma-separated axes for the returned statistics records.
    pub reporting_axes: String,
    /// Average visibility vectors in time before projecting to real samples.
    pub time_average: bool,
    /// CASA duration quantity for the averaging bins.
    pub time_bin: String,
    /// Whether the bins are allowed to span scan or state boundaries.
    pub time_span: String,
    /// Maximum separation in metres between baselines in the same bin.
    pub max_uvw_distance: f64,
    /// Compute median, median absolute deviation and the requested quartiles.
    pub quantiles: bool,
    /// Use the deprecated statisticsold projection, masking and record format.
    pub legacy: bool,
}

/// Compute statistics for the logical rows and spectral axes seen by the MS tool.
///
/// # Errors
/// Returns an error for invalid selection, shapes or physical column metadata.
pub fn tool_statistics(
    ms: &MeasurementSet,
    options: &ToolStatisticsOptions,
    model_input: &dyn TransformInputView,
) -> MsResult<RecordValue> {
    run_tool_statistics(ms, options, model_input, true)
}

fn run_tool_statistics(
    ms: &MeasurementSet,
    options: &ToolStatisticsOptions,
    model_input: &dyn TransformInputView,
    allow_packed: bool,
) -> MsResult<RecordValue> {
    let selection = if options.selection.has_text_selection() {
        Some(resolve_casa_selection_with_channel_segments(
            ms,
            &options.selection,
        )?)
    } else {
        None
    };
    let (label, column) = Column::parse(&options.column, &options.complex_value, options.legacy)?;
    let Some(column) = column else {
        return Ok(RecordValue::default());
    };
    let column = column.source_for_view(ms.main_table(), options.legacy)?;
    let time_average = options
        .time_average
        .then(|| TimeAverage::new(ms, options, column))
        .transpose()?;
    let selected = selection
        .as_ref()
        .map(|selection| selection.row_indices().collect::<Vec<_>>());
    let mut rows = read_rows(ms.main_table(), selected.as_deref())?;
    if rows.is_empty() {
        return Err(MsError::InvalidInput(if options.legacy {
            "No data could be found!".into()
        } else {
            "MSIter::construct - Input MeasurementSet.has zero selected rows".into()
        }));
    }
    let model = prepare_model(ms, column, options, selection.as_ref(), model_input)?;
    let layout = resolve_table_layout(ms)?;
    let weighting = column.weighting(options.use_weights);
    let packed = allow_packed
        && !options.legacy
        && weighting == Weighting::Unweighted
        && time_average.is_none()
        && model.is_none()
        && (matches!(column, Column::Complex(name, _) if name != "FLOAT_DATA")
            || matches!(column, Column::Flag))
        && layout.supports_packed();
    let mut reporting = Axis::parse_axes(&options.reporting_axes);
    if time_average.is_some() {
        TimeAverage::reporting_axes(&mut reporting, &options.time_span);
    }
    if options.legacy {
        sort_rows(&mut rows, &CHUNK_AXES);
    } else {
        sort_rows(&mut rows, &sort_order(&reporting));
    }
    let mut reducer = Reduction {
        ms,
        selection: selection.as_ref(),
        grid: BTreeMap::new(),
        cube: CubeReduction {
            use_flags: options.use_flags,
            weighting,
            legacy: options.legacy,
        },
        column,
        model,
        layout,
        packed,
    };
    if options.legacy {
        return reducer.legacy(rows, &label);
    }

    let mut record = RecordValue::default();
    let mut remaining = rows.as_slice();
    while let Some(first) = remaining.first() {
        let mut moments = Moments::new(options.quantiles);
        let (count, averaged_start) = if let Some(average) = time_average.as_ref() {
            let chunks = average.report_chunks(remaining, &reporting);
            let range = chunks.iter().map(|chunk| chunk.len()).sum();
            let averaged_start = reducer.reduce_averaged(average, &chunks, &mut moments)?;
            (range, Some(averaged_start))
        } else {
            let range = remaining
                .iter()
                .take_while(|row| same_group(first, row, &reporting))
                .count();
            reducer.reduce(&remaining[..range], &mut moments)?;
            (range, None)
        };
        let key = reporting
            .iter()
            .map(|axis| match averaged_start {
                Some(start) if *axis == Axis::Integration => format!("TIME={start:.6}"),
                _ => first.group_item(*axis),
            })
            .collect::<Vec<_>>()
            .join(",");
        // FLOAT keeps reporting the mask and weights after averaging;
        // CASA's complex providers consume those switches in averaging.
        let report_mask_and_weights =
            !options.time_average || matches!(column, Column::FloatCube("FLOAT_DATA"));
        let stats = modern_record(
            moments,
            options.use_flags && report_mask_and_weights,
            reducer.cube.weighting != Weighting::Unweighted && report_mask_and_weights,
            options.quantiles,
            column.is_boolean(),
        );
        record.upsert(key, Value::Record(stats));
        remaining = &remaining[count..];
    }
    record
        .fields_mut()
        .sort_unstable_by(|a, b| a.name.cmp(&b.name));
    Ok(record)
}

fn prepare_model<'a>(
    ms: &'a MeasurementSet,
    column: Column,
    options: &ToolStatisticsOptions,
    selection: Option<&ResolvedMsSelection>,
    input: &dyn TransformInputView,
) -> MsResult<Option<Box<dyn PreparedTransformInputView + 'a>>> {
    if options.legacy || !matches!(column, Column::Complex("MODEL_DATA", _)) {
        return Ok(None);
    }
    let stored = ms
        .main_table()
        .schema()
        .is_some_and(|schema| schema.column("MODEL_DATA").is_some());
    let virtual_fields = casa_ms::virtual_model_fields(ms);
    if stored && virtual_fields.is_empty() {
        return Ok(None);
    }
    let all_rows;
    let selection = if let Some(selection) = selection {
        selection
    } else {
        all_rows = resolve_casa_selection_with_system_budget(ms, &options.selection)?;
        &all_rows
    };
    if stored
        && !selection
            .selected_rows
            .iter()
            .any(|row| virtual_fields.contains(&row.field_id))
    {
        return Ok(None);
    }
    Ok(Some(input.prepare(
        ms,
        &selection.selected_rows,
        &BTreeMap::new(),
    )?))
}

const CHUNK_AXES: [Axis; 4] = [
    Axis::Array,
    Axis::Field,
    Axis::DataDescription,
    Axis::Integration,
];

fn sort_order(reporting: &[Axis]) -> Vec<Axis> {
    let mut axes = reporting.to_vec();
    // VI sorts by the implicit integration axis before the remaining array,
    // field or data-description keys, even if TIME is hidden in the record.
    if !reporting.contains(&Axis::Integration) {
        axes.push(Axis::Integration);
    }
    axes.extend(
        CHUNK_AXES[..3]
            .iter()
            .copied()
            .filter(|axis| !reporting.contains(axis)),
    );
    axes
}

fn sort_rows(rows: &mut [Row], axes: &[Axis]) {
    rows.sort_by(|left, right| {
        axes.iter()
            .map(|axis| left.compare(right, *axis))
            .find(|order| order.is_ne())
            .unwrap_or(std::cmp::Ordering::Equal)
    });
}

fn same_group(left: &Row, right: &Row, axes: &[Axis]) -> bool {
    axes.iter().all(|axis| left.compare(right, *axis).is_eq())
}

enum TableLayout {
    Plain {
        direct: bool,
    },
    Parts {
        parts: Vec<PhysicalPart>,
        direct: bool,
    },
    Other,
}

impl TableLayout {
    fn supports_packed(&self) -> bool {
        matches!(
            self,
            Self::Plain { direct: true } | Self::Parts { direct: true, .. }
        )
    }

    fn parts(&self) -> Option<&[PhysicalPart]> {
        match self {
            Self::Parts { parts, .. } => Some(parts),
            Self::Plain { .. } | Self::Other => None,
        }
    }

    fn packed_target<'a>(&'a self, table: &'a Table) -> PackedTarget<'a> {
        match self {
            Self::Parts { parts, .. } => PackedTarget::Parts(parts),
            Self::Plain { .. } | Self::Other => PackedTarget::Plain(table),
        }
    }
}

fn table_has_virtual_columns(table: &Table) -> bool {
    table.schema().is_some_and(|schema| {
        schema
            .columns()
            .iter()
            .any(|col| table.is_virtual_column(col.name()))
    })
}

fn collect_plain_parts(
    path: &Path,
    depth: usize,
    out: &mut Vec<PhysicalPart>,
    offset: &mut usize,
) -> MsResult<bool> {
    if depth > 16 {
        return Ok(false);
    }
    match Table::immediate_part_names(path, path)? {
        TablePartNames::Plain(plain_path) => {
            let table = Table::open(TableOptions::new(&plain_path))?;
            let count = table.row_count();
            let end = offset
                .checked_add(count)
                .ok_or_else(|| MsError::InvalidInput("concatenated row count overflow".into()))?;
            out.push(PhysicalPart {
                start_row: *offset,
                end_row: end,
                table,
            });
            *offset = end;
            Ok(true)
        }
        TablePartNames::Concatenation { parts, .. } => {
            for part in parts {
                if !collect_plain_parts(&part, depth + 1, out, offset)? {
                    return Ok(false);
                }
            }
            Ok(true)
        }
        TablePartNames::Reference(_) => Ok(false),
    }
}

fn resolve_table_layout(ms: &MeasurementSet) -> MsResult<TableLayout> {
    let Some(path) = ms.path() else {
        return Ok(TableLayout::Other);
    };
    match Table::immediate_part_names(path, path)? {
        TablePartNames::Plain(_) => Ok(TableLayout::Plain {
            direct: !table_has_virtual_columns(ms.main_table()),
        }),
        TablePartNames::Concatenation { .. } => {
            let mut parts = Vec::new();
            let mut offset = 0usize;
            if collect_plain_parts(path, 0, &mut parts, &mut offset)?
                && !parts.is_empty()
                && offset == ms.main_table().row_count()
            {
                let direct = parts
                    .iter()
                    .all(|part| !table_has_virtual_columns(&part.table));
                Ok(TableLayout::Parts { parts, direct })
            } else {
                Ok(TableLayout::Other)
            }
        }
        TablePartNames::Reference(_) => Ok(TableLayout::Other),
    }
}

struct Reduction<'a> {
    ms: &'a MeasurementSet,
    selection: Option<&'a ResolvedMsSelection>,
    grid: BTreeMap<i32, SampleAxes>,
    cube: CubeReduction,
    column: Column,
    model: Option<Box<dyn PreparedTransformInputView + 'a>>,
    layout: TableLayout,
    packed: bool,
}

impl Reduction<'_> {
    fn reduce(&mut self, rows: &[Row], moments: &mut Moments) -> MsResult<()> {
        let table = self.ms.main_table();
        let parts = self.layout.parts();
        let mut dataset = 0;
        let input = CubeInput {
            table,
            parts,
            model: self.model.as_deref(),
        };
        match self.column {
            Column::Complex(_, _) | Column::FloatCube(_) | Column::Flag => {
                let descriptions = &CHUNK_AXES[..CHUNK_AXES.len() - 1];
                for window in rows.chunk_by(|left, right| same_group(left, right, descriptions)) {
                    let id = window[0].data_description;
                    let axes = cached_sample_axes(&mut self.grid, self.ms, self.selection, id)?;
                    let progress = if self.packed {
                        packed::reduce(
                            &self.cube,
                            self.layout.packed_target(table),
                            window,
                            axes,
                            self.column,
                            dataset,
                            moments,
                        )?
                    } else {
                        packed::PackedProgress::NONE
                    };
                    dataset += progress.consumed_datasets;
                    for chunk in window[progress.consumed_rows..]
                        .chunk_by(|left, right| same_group(left, right, &[Axis::Integration]))
                    {
                        self.cube
                            .reduce(&input, chunk, axes, self.column, dataset, moments)?;
                        dataset += 1;
                    }
                }
            }
            column => {
                for (dataset, chunk) in rows
                    .chunk_by(|left, right| same_group(left, right, &CHUNK_AXES))
                    .enumerate()
                {
                    scalar::reduce(
                        table,
                        parts,
                        chunk,
                        column,
                        self.cube.use_flags,
                        self.cube.legacy,
                        dataset,
                        moments,
                    )?;
                }
            }
        }
        Ok(())
    }

    fn reduce_averaged(
        &mut self,
        average: &TimeAverage,
        chunks: &[&[Row]],
        moments: &mut Moments,
    ) -> MsResult<f64> {
        let input = CubeInput {
            table: self.ms.main_table(),
            parts: self.layout.parts(),
            model: self.model.as_deref(),
        };
        let mut start = None;
        for (dataset, chunk) in chunks.iter().enumerate() {
            let id = chunk[0].data_description;
            let axes = cached_sample_axes(&mut self.grid, self.ms, self.selection, id)?;
            let chunk_start = average.reduce(&input, chunk, axes, self.column, dataset, moments)?;
            start.get_or_insert(chunk_start);
        }
        start.ok_or_else(|| {
            MsError::InvalidInput("time average produced no visibility buffers".into())
        })
    }

    fn legacy(mut self, rows: Vec<Row>, label: &str) -> MsResult<RecordValue> {
        let mut result = RecordValue::default();
        if let Column::RowVector(column) = self.column {
            let moments =
                scalar::reduce_vector(self.ms, self.layout.parts(), self.selection, &rows, column)?;
            for (index, moments) in moments.into_iter().enumerate() {
                result.push(RecordField::new(
                    format!("{label}_{index}"),
                    Value::Record(legacy_record(moments)?),
                ));
            }
        } else {
            let mut moments = Moments::new(true);
            self.reduce(&rows, &mut moments)?;
            result.push(RecordField::new(
                label,
                Value::Record(legacy_record(moments)?),
            ));
        }
        Ok(result)
    }
}

fn cached_sample_axes<'a>(
    grid: &'a mut BTreeMap<i32, SampleAxes>,
    ms: &MeasurementSet,
    selection: Option<&ResolvedMsSelection>,
    id: i32,
) -> MsResult<&'a SampleAxes> {
    use std::collections::btree_map::Entry;
    Ok(match grid.entry(id) {
        Entry::Occupied(entry) => entry.into_mut(),
        Entry::Vacant(entry) => entry.insert(SampleAxes::for_description(ms, selection, id)?),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        MsTransformRequest, MsTransformTaskOptions, TransformDataColumn, mstransform_task,
    };
    use casa_core::{ArrayValue, Complex32, RecordField, RecordValue, ScalarValue, Value};
    use casa_ms::schema::main_table::OptionalMainColumn;
    use casa_ms::schema::{self, SubtableId};
    use casa_ms::{ColumnDef, ColumnKind, MeasurementSetBuilder};
    use casa_tables::TableError;
    use ndarray::{ArrayD, IxDyn, ShapeBuilder};

    #[derive(Debug)]
    struct NoModel;

    #[derive(Debug)]
    struct NoModelPrepared;

    impl PreparedTransformInputView for NoModelPrepared {
        fn read(
            &self,
            _input: &Table,
            _rows: &[usize],
            _columns: &[&str],
        ) -> Result<crate::TransformInputColumns, TableError> {
            Ok(BTreeMap::new())
        }
    }

    impl TransformInputView for NoModel {
        fn prepare<'a>(
            &self,
            _input: &'a MeasurementSet,
            _rows: &[casa_ms::ResolvedMsSelectionRow],
            _channels: &BTreeMap<i32, &[usize]>,
        ) -> Result<Box<dyn PreparedTransformInputView + 'a>, TableError> {
            Ok(Box::new(NoModelPrepared))
        }

        fn additional_bytes_per_sample(&self) -> usize {
            0
        }

        fn provides(&self, _input: &MeasurementSet, _column: &str) -> bool {
            false
        }
    }

    fn populate_two_scan_subtables(ms: &mut MeasurementSet) {
        {
            let mut ant = ms.antenna_mut().unwrap();
            ant.add_antenna(
                "A0",
                "S0",
                "GROUND-BASED",
                "ALT-AZ",
                [0.0, 0.0, 0.0],
                [0.0; 3],
                12.0,
            )
            .unwrap();
            ant.add_antenna(
                "A1",
                "S1",
                "GROUND-BASED",
                "ALT-AZ",
                [10.0, 20.0, 30.0],
                [0.0; 3],
                12.0,
            )
            .unwrap();
        }
        {
            let dir =
                ArrayValue::Float64(ArrayD::from_shape_vec(vec![2, 1], vec![1.0, 0.5]).unwrap());
            let mut row = Vec::new();
            for c in schema::field::REQUIRED_COLUMNS {
                let val = match c.name {
                    "NAME" => Value::Scalar(ScalarValue::String("F0".into())),
                    "CODE" => Value::Scalar(ScalarValue::String("T".into())),
                    "PHASE_DIR" | "DELAY_DIR" | "REFERENCE_DIR" => Value::Array(dir.clone()),
                    _ => match c.data_type {
                        casa_core::PrimitiveType::Int32 => Value::Scalar(ScalarValue::Int32(0)),
                        casa_core::PrimitiveType::Float64 => {
                            Value::Scalar(ScalarValue::Float64(0.0))
                        }
                        casa_core::PrimitiveType::Bool => Value::Scalar(ScalarValue::Bool(false)),
                        casa_core::PrimitiveType::String => {
                            Value::Scalar(ScalarValue::String(String::new()))
                        }
                        _ => Value::Scalar(ScalarValue::Float64(0.0)),
                    },
                };
                row.push(RecordField::new(c.name, val));
            }
            ms.subtable_mut(SubtableId::Field)
                .unwrap()
                .add_row(RecordValue::new(row))
                .unwrap();
        }
        {
            let ct = ArrayValue::Int32(ArrayD::from_shape_vec(vec![2], vec![5, 8]).unwrap());
            let cp =
                ArrayValue::Int32(ArrayD::from_shape_vec(vec![2, 2], vec![0, 0, 1, 1]).unwrap());
            let row = RecordValue::new(vec![
                RecordField::new("NUM_CORR", Value::Scalar(ScalarValue::Int32(2))),
                RecordField::new("CORR_TYPE", Value::Array(ct)),
                RecordField::new("CORR_PRODUCT", Value::Array(cp)),
                RecordField::new("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
            ]);
            ms.subtable_mut(SubtableId::Polarization)
                .unwrap()
                .add_row(row)
                .unwrap();
        }
        {
            let freqs = vec![1.0e9_f64, 1.01e9, 1.02e9, 1.03e9];
            let widths = vec![1.0e7_f64; 4];
            let fa = |v: &[f64]| {
                ArrayValue::Float64(ArrayD::from_shape_vec(vec![v.len()], v.to_vec()).unwrap())
            };
            let row = RecordValue::new(vec![
                RecordField::new("NUM_CHAN", Value::Scalar(ScalarValue::Int32(4))),
                RecordField::new("NAME", Value::Scalar(ScalarValue::String("SPW0".into()))),
                RecordField::new("REF_FREQUENCY", Value::Scalar(ScalarValue::Float64(1.0e9))),
                RecordField::new(
                    "TOTAL_BANDWIDTH",
                    Value::Scalar(ScalarValue::Float64(4.0e7)),
                ),
                RecordField::new("CHAN_FREQ", Value::Array(fa(&freqs))),
                RecordField::new("CHAN_WIDTH", Value::Array(fa(&widths))),
                RecordField::new("EFFECTIVE_BW", Value::Array(fa(&widths))),
                RecordField::new("RESOLUTION", Value::Array(fa(&widths))),
                RecordField::new("MEAS_FREQ_REF", Value::Scalar(ScalarValue::Int32(5))),
                RecordField::new("NET_SIDEBAND", Value::Scalar(ScalarValue::Int32(1))),
                RecordField::new("FREQ_GROUP", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new(
                    "FREQ_GROUP_NAME",
                    Value::Scalar(ScalarValue::String(String::new())),
                ),
                RecordField::new("IF_CONV_CHAIN", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
            ]);
            ms.subtable_mut(SubtableId::SpectralWindow)
                .unwrap()
                .add_row(row)
                .unwrap();
        }
        {
            let row = RecordValue::new(vec![
                RecordField::new("SPECTRAL_WINDOW_ID", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new("POLARIZATION_ID", Value::Scalar(ScalarValue::Int32(0))),
                RecordField::new("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
            ]);
            ms.subtable_mut(SubtableId::DataDescription)
                .unwrap()
                .add_row(row)
                .unwrap();
        }
    }

    fn build_two_scan_ms(root: &Path) -> std::path::PathBuf {
        let path = root.join("two_scan.ms");
        let mut ms = MeasurementSet::create(
            &path,
            MeasurementSetBuilder::new().with_main_column(OptionalMainColumn::Data),
        )
        .unwrap();
        populate_two_scan_subtables(&mut ms);
        let schema = ms.main_table().schema().unwrap().clone();
        let all_cols: Vec<&ColumnDef> = schema::main_table::REQUIRED_COLUMNS
            .iter()
            .chain(schema::main_table::OPTIONAL_COLUMNS.iter())
            .collect();
        for (row_idx, (scan, time_offset)) in [(1_i32, 0.0_f64), (1, 10.0), (2, 20.0), (2, 10.0)]
            .into_iter()
            .enumerate()
        {
            let data = ArrayValue::Complex32(
                ArrayD::from_shape_vec(
                    IxDyn(&[2, 4]).f(),
                    (0..8)
                        .map(|i| Complex32::new((row_idx * 10 + i) as f32 + 1.0, -(i as f32) * 0.5))
                        .collect(),
                )
                .unwrap(),
            );
            let mut flags = vec![false; 8];
            if row_idx == 1 {
                flags[3] = true;
            }
            let flag_arr =
                ArrayValue::Bool(ArrayD::from_shape_vec(IxDyn(&[2, 4]).f(), flags).unwrap());
            let fields: Vec<RecordField> = schema
                .columns()
                .iter()
                .map(|col| {
                    let val = match col.name() {
                        "ANTENNA1" => Value::Scalar(ScalarValue::Int32(0)),
                        "ANTENNA2" => Value::Scalar(ScalarValue::Int32(1)),
                        "TIME" | "TIME_CENTROID" => {
                            Value::Scalar(ScalarValue::Float64(59_000.0 * 86_400.0 + time_offset))
                        }
                        "EXPOSURE" | "INTERVAL" => Value::Scalar(ScalarValue::Float64(10.0)),
                        "SCAN_NUMBER" => Value::Scalar(ScalarValue::Int32(scan)),
                        "UVW" => Value::Array(ArrayValue::Float64(
                            ArrayD::from_shape_vec(vec![3], vec![10.0 + row_idx as f64, 20.0, 5.0])
                                .unwrap(),
                        )),
                        "DATA" => Value::Array(data.clone()),
                        "FLAG" => Value::Array(flag_arr.clone()),
                        "WEIGHT" | "SIGMA" => Value::Array(ArrayValue::Float32(
                            ArrayD::from_shape_vec(vec![2], vec![1.0, 1.0]).unwrap(),
                        )),
                        _ => {
                            let def = all_cols.iter().find(|c| c.name == col.name()).unwrap();
                            match def.column_kind {
                                ColumnKind::Scalar => match def.data_type {
                                    casa_core::PrimitiveType::Int32 => {
                                        Value::Scalar(ScalarValue::Int32(0))
                                    }
                                    casa_core::PrimitiveType::Float64 => {
                                        Value::Scalar(ScalarValue::Float64(0.0))
                                    }
                                    casa_core::PrimitiveType::Bool => {
                                        Value::Scalar(ScalarValue::Bool(false))
                                    }
                                    casa_core::PrimitiveType::String => {
                                        Value::Scalar(ScalarValue::String(String::new()))
                                    }
                                    _ => Value::Scalar(ScalarValue::Float64(0.0)),
                                },
                                ColumnKind::FixedArray { shape } => {
                                    Value::Array(ArrayValue::Float64(
                                        ArrayD::from_shape_vec(
                                            shape.to_vec(),
                                            vec![0.0; shape.iter().product()],
                                        )
                                        .unwrap(),
                                    ))
                                }
                                ColumnKind::VariableArray { ndim } => match def.data_type {
                                    casa_core::PrimitiveType::Bool => {
                                        Value::Array(ArrayValue::Bool(
                                            ArrayD::from_shape_vec(vec![1; ndim], vec![false])
                                                .unwrap(),
                                        ))
                                    }
                                    _ => Value::Array(ArrayValue::Float32(
                                        ArrayD::from_shape_vec(vec![1; ndim], vec![0.0]).unwrap(),
                                    )),
                                },
                            }
                        }
                    };
                    RecordField::new(col.name(), val)
                })
                .collect();
            ms.main_table_mut()
                .add_row(RecordValue::new(fields))
                .unwrap();
        }
        ms.save().unwrap();
        path
    }

    #[test]
    fn concat_table_packed_matches_non_packed_exactly() {
        let dir = tempfile::tempdir().unwrap();
        let src = build_two_scan_ms(dir.path());
        let mms = dir.path().join("split.mms");
        mstransform_task(
            &MsTransformRequest {
                input_ms: src,
                output_ms: mms.clone(),
                spw: String::new(),
                width: 1,
                data_column: TransformDataColumn::Data,
                selection: MsSelection::new(),
                keep_flags: true,
            },
            &MsTransformTaskOptions {
                multi_ms: Some(crate::transform::MsTransformMultiMsOptions {
                    create: true,
                    axis: crate::transform::MsPartitionAxis::Scan,
                    count: None,
                    monolithic: false,
                    scan_span: false,
                    multiple_spws: false,
                }),
                ..Default::default()
            },
        )
        .unwrap();

        let ms = MeasurementSet::open(&mms).unwrap();
        assert!(matches!(
            resolve_table_layout(&ms).unwrap(),
            TableLayout::Parts { direct: true, .. }
        ));

        for (column, complex_value, reporting_axes, use_flags) in [
            ("DATA", "amplitude", "ddid", true),
            ("DATA", "phase", "field", false),
            ("DATA", "real", "integration", true),
            ("DATA", "imag", "ddid", true),
            ("FLAG", "", "ddid", false),
            ("FLAG", "", "ddid", true),
        ] {
            let mut opts = ToolStatisticsOptions {
                column: column.into(),
                complex_value: complex_value.into(),
                use_flags,
                use_weights: false,
                selection: MsSelection::new(),
                reporting_axes: reporting_axes.into(),
                time_average: false,
                time_bin: "0s".into(),
                time_span: String::new(),
                max_uvw_distance: 0.0,
                quantiles: true,
                legacy: false,
            };
            for spw in [None, Some("0:1~3;1~2"), Some("0:0~3;1~2")] {
                opts.selection.spw = spw.map(str::to_owned);
                let packed = run_tool_statistics(&ms, &opts, &NoModel, true).unwrap();
                let non_packed = run_tool_statistics(&ms, &opts, &NoModel, false).unwrap();
                assert_eq!(
                    packed, non_packed,
                    "packed vs non-packed mismatch on {column}:{complex_value} ({reporting_axes}, use_flags={use_flags}, spw={spw:?})"
                );
            }
        }
    }

    fn default_opts(column: &str, complex_value: &str) -> ToolStatisticsOptions {
        ToolStatisticsOptions {
            column: column.into(),
            complex_value: complex_value.into(),
            use_flags: true,
            use_weights: false,
            selection: MsSelection::new(),
            reporting_axes: "ddid".into(),
            time_average: false,
            time_bin: "0s".into(),
            time_span: String::new(),
            max_uvw_distance: 0.0,
            quantiles: true,
            legacy: false,
        }
    }

    fn scalar_f64(record: &RecordValue, group: &str, field: &str) -> f64 {
        let Some(Value::Record(stats)) = record.get(group) else {
            panic!("missing group {group}");
        };
        let Some(Value::Scalar(ScalarValue::Float64(val))) = stats.get(field) else {
            panic!("missing Float64 field {field}");
        };
        *val
    }

    #[test]
    fn uvrange_hypot_and_time_average_validation_end_to_end() {
        let dir = tempfile::tempdir().unwrap();
        let src = build_two_scan_ms(dir.path());
        let mut ms = MeasurementSet::open(&src).unwrap();
        for row in 0..ms.main_table().row_count() {
            ms.main_table_mut()
                .cell_accessor_mut(row, "UVW")
                .unwrap()
                .set(Value::Array(ArrayValue::Float64(
                    ArrayD::from_shape_vec(vec![3], vec![3.0e200, 4.0e200, 0.0]).unwrap(),
                )))
                .unwrap();
        }
        ms.save().unwrap();
        let ms = MeasurementSet::open(&src).unwrap();

        let uv = tool_statistics(&ms, &default_opts("UVRANGE", ""), &NoModel).unwrap();
        let mean = scalar_f64(&uv, "DATA_DESC_ID=0", "mean");
        assert!(mean.is_finite());
        assert!((mean - 5.0e200).abs() / 5.0e200 < 1e-12);

        let mut bad_unit = default_opts("DATA", "real");
        bad_unit.time_average = true;
        bad_unit.time_bin = "10m".into();
        assert!(tool_statistics(&ms, &bad_unit, &NoModel).is_err());

        let mut nan_uvw = default_opts("DATA", "real");
        nan_uvw.time_average = true;
        nan_uvw.time_bin = "10s".into();
        nan_uvw.max_uvw_distance = f64::NAN;
        assert!(tool_statistics(&ms, &nan_uvw, &NoModel).is_err());

        let mut empty_bin = default_opts("DATA", "real");
        empty_bin.time_average = true;
        empty_bin.time_bin = String::new();
        assert!(tool_statistics(&ms, &empty_bin, &NoModel).is_ok());
    }

    #[test]
    fn empty_weight_spectrum_fallback_nan_weights_small_sigma_and_nan_data() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("weights_nan.ms");
        let mut ms = MeasurementSet::create(
            &path,
            MeasurementSetBuilder::new()
                .with_main_column(OptionalMainColumn::Data)
                .with_main_column(OptionalMainColumn::CorrectedData)
                .with_main_column(OptionalMainColumn::WeightSpectrum),
        )
        .unwrap();
        populate_two_scan_subtables(&mut ms);
        let schema = ms.main_table().schema().unwrap().clone();
        let all_cols: Vec<&ColumnDef> = schema::main_table::REQUIRED_COLUMNS
            .iter()
            .chain(schema::main_table::OPTIONAL_COLUMNS.iter())
            .collect();
        for (row_idx, (re_val, weight_val, sigma_val)) in [
            (f32::NAN, f32::NAN, 1e-25_f32),
            (10.0_f32, 1.0_f32, 1.0_f32),
            (20.0_f32, 2.0_f32, 1.0_f32),
        ]
        .into_iter()
        .enumerate()
        {
            let mut data_vals = vec![Complex32::new(re_val, 0.0); 8];
            let mut flags = vec![true; 8];
            flags[0] = false;
            if row_idx == 0 {
                data_vals[0] = Complex32::new(f32::NAN, 0.0);
            }
            let corr_vals = vec![Complex32::new((row_idx + 1) as f32 * 10.0, 0.0); 8];
            let data = ArrayValue::Complex32(
                ArrayD::from_shape_vec(IxDyn(&[2, 4]).f(), data_vals).unwrap(),
            );
            let corr = ArrayValue::Complex32(
                ArrayD::from_shape_vec(IxDyn(&[2, 4]).f(), corr_vals).unwrap(),
            );
            let flag_arr =
                ArrayValue::Bool(ArrayD::from_shape_vec(IxDyn(&[2, 4]).f(), flags).unwrap());
            let empty_ws =
                ArrayValue::Float32(ArrayD::from_shape_vec(IxDyn(&[0, 0]), vec![]).unwrap());
            let fields: Vec<RecordField> = schema
                .columns()
                .iter()
                .map(|col| {
                    let val = match col.name() {
                        "ANTENNA1" => Value::Scalar(ScalarValue::Int32(0)),
                        "ANTENNA2" => Value::Scalar(ScalarValue::Int32(1)),
                        "TIME" | "TIME_CENTROID" => {
                            Value::Scalar(ScalarValue::Float64(59_000.0 * 86_400.0))
                        }
                        "EXPOSURE" | "INTERVAL" => Value::Scalar(ScalarValue::Float64(10.0)),
                        "SCAN_NUMBER" => Value::Scalar(ScalarValue::Int32(1)),
                        "DATA" => Value::Array(data.clone()),
                        "CORRECTED_DATA" => Value::Array(corr.clone()),
                        "FLAG" => Value::Array(flag_arr.clone()),
                        "WEIGHT_SPECTRUM" => Value::Array(empty_ws.clone()),
                        "WEIGHT" => Value::Array(ArrayValue::Float32(
                            ArrayD::from_shape_vec(vec![2], vec![weight_val, 1.0]).unwrap(),
                        )),
                        "SIGMA" => Value::Array(ArrayValue::Float32(
                            ArrayD::from_shape_vec(vec![2], vec![sigma_val, 1.0]).unwrap(),
                        )),
                        _ => {
                            let def = all_cols.iter().find(|c| c.name == col.name()).unwrap();
                            match def.column_kind {
                                ColumnKind::Scalar => match def.data_type {
                                    casa_core::PrimitiveType::Int32 => {
                                        Value::Scalar(ScalarValue::Int32(0))
                                    }
                                    casa_core::PrimitiveType::Float64 => {
                                        Value::Scalar(ScalarValue::Float64(0.0))
                                    }
                                    casa_core::PrimitiveType::Bool => {
                                        Value::Scalar(ScalarValue::Bool(false))
                                    }
                                    casa_core::PrimitiveType::String => {
                                        Value::Scalar(ScalarValue::String(String::new()))
                                    }
                                    _ => Value::Scalar(ScalarValue::Float64(0.0)),
                                },
                                ColumnKind::FixedArray { shape } => {
                                    Value::Array(ArrayValue::Float64(
                                        ArrayD::from_shape_vec(
                                            shape.to_vec(),
                                            vec![0.0; shape.iter().product()],
                                        )
                                        .unwrap(),
                                    ))
                                }
                                ColumnKind::VariableArray { ndim } => match def.data_type {
                                    casa_core::PrimitiveType::Bool => {
                                        Value::Array(ArrayValue::Bool(
                                            ArrayD::from_shape_vec(vec![1; ndim], vec![false])
                                                .unwrap(),
                                        ))
                                    }
                                    _ => Value::Array(ArrayValue::Float32(
                                        ArrayD::from_shape_vec(vec![1; ndim], vec![0.0]).unwrap(),
                                    )),
                                },
                            }
                        }
                    };
                    RecordField::new(col.name(), val)
                })
                .collect();
            ms.main_table_mut()
                .add_row(RecordValue::new(fields))
                .unwrap();
        }
        ms.save().unwrap();
        let ms = MeasurementSet::open(&path).unwrap();

        // Empty WEIGHT_SPECTRUM falls back to WEIGHT and skips NaN weight (matches CASA).
        let mut corr_opts = default_opts("CORRECTED_DATA", "real");
        corr_opts.use_weights = true;
        let corr = tool_statistics(&ms, &corr_opts, &NoModel).unwrap();
        assert_eq!(scalar_f64(&corr, "DATA_DESC_ID=0", "npts"), 2.0);
        assert!((scalar_f64(&corr, "DATA_DESC_ID=0", "sumOfWeights") - 3.0).abs() < 1e-12);
        assert!((scalar_f64(&corr, "DATA_DESC_ID=0", "mean") - 80.0 / 3.0).abs() < 1e-12);

        // DATA with NaN in row 0 has deterministic finite min/max and NaN quantiles.
        let data_opts = default_opts("DATA", "real");
        let packed = run_tool_statistics(&ms, &data_opts, &NoModel, true).unwrap();
        let non_packed = run_tool_statistics(&ms, &data_opts, &NoModel, false).unwrap();
        assert_eq!(scalar_f64(&packed, "DATA_DESC_ID=0", "min"), 10.0);
        assert_eq!(scalar_f64(&packed, "DATA_DESC_ID=0", "max"), 20.0);
        assert!(scalar_f64(&packed, "DATA_DESC_ID=0", "median").is_nan());
        assert_eq!(scalar_f64(&non_packed, "DATA_DESC_ID=0", "min"), 10.0);
        assert_eq!(scalar_f64(&non_packed, "DATA_DESC_ID=0", "max"), 20.0);
        assert!(scalar_f64(&non_packed, "DATA_DESC_ID=0", "median").is_nan());

        // Weighted DATA with sigma=1e-25 stays finite in sumOfWeights (no f32 overflow to inf).
        let mut sig_opts = default_opts("DATA", "real");
        sig_opts.use_weights = true;
        let sig = tool_statistics(&ms, &sig_opts, &NoModel).unwrap();
        assert!(scalar_f64(&sig, "DATA_DESC_ID=0", "sumOfWeights").is_finite());
    }
}
