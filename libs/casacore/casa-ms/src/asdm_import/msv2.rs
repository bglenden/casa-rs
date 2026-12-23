// SPDX-License-Identifier: LGPL-3.0-or-later
//! MSv2 metadata and acquisition encoding through the staged MAIN writer.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::mpsc;

use casa_core::{ArrayValue, Complex32, RecordField, RecordValue, ScalarValue, Value};
use casa_tables::{ColumnOverrides, ColumnSchema, StreamedScalarValues, Table};

use super::archive::{Acquisition, Integration, Plan};
use super::asis;
use super::flags::{Mask, OnlineFlags};
use super::metadata::{ArchiveMetadata, ancillary_table};
use super::{ImportOptions, Result, invalid, storage};
use crate::observation_io::creation::{Stage, msv2_array_columns, msv2_main_plan};
use crate::write_session::{
    ArrayColumnId, MeasurementSetArrayShapePlan, MeasurementSetColumnStorage,
    MeasurementSetColumnWriteMode, MeasurementSetMutationBatch, MeasurementSetMutationColumnBatch,
    MeasurementSetMutationColumnValues, MeasurementSetWriteColumnPlan, MeasurementSetWritePlan,
    MeasurementSetWriteSession, ScalarColumnId,
};
use crate::{
    MeasurementSet, MeasurementSetBuilder, MeasurementSetWriteResources, OptionalMainColumn,
    SubtableId, column_schema, measurement_set_table_options, schema,
};

/// Target payload cap per streaming batch buffer (`32 MiB`, matching
/// `crate::TARGET_BATCH_BYTES`). Double-buffering holds at most two buffers
/// live (`<= 64 MiB`), overlapping BDF read/decode with batched MSv2 column
/// writes while bounding resident memory.
const ASDM_WRITE_BATCH_BYTES: usize = 32 << 20;

pub(super) fn write(
    options: &ImportOptions,
    metadata: &mut ArchiveMetadata,
    archive: &Plan,
    flags: &OnlineFlags,
    apply_flags: bool,
) -> Result<Vec<MeasurementSetArrayShapePlan>> {
    let table_builder = builder(metadata);
    let telescope = &metadata.main[0].telescope;
    let columns = msv2_array_columns(archive.histogram(), &["DATA"], telescope, 1)?;
    let flag_shapes = columns
        .iter()
        .find(|col| col.name == "FLAG")
        .map(|col| col.shapes.clone())
        .unwrap_or_default();
    let mut resources = MeasurementSetWriteResources::from_system_memory(1).map_err(storage)?;
    resources.available_bytes = resources.available_bytes.min(archive.writer_budget());
    // Reserve up to 2 * 32 MiB (and at most 1/8 of available_bytes) for the
    // double-buffered producer/consumer batch pair; zero falls back to single-row flushes.
    let batch_budget = ASDM_WRITE_BATCH_BYTES.min(resources.available_bytes / 16);
    resources.available_bytes = resources
        .available_bytes
        .saturating_sub(batch_budget.saturating_mul(2));
    let write_plan = msv2_main_plan(archive.rows(), columns, resources)?;
    let asis_tables = asis::read_asis_tables(&options.input, &options.asis, options.memory_bytes)?;
    let stage = Stage::reserve(&options.output, "asdm")?;
    let result = (|| {
        let mut ms = MeasurementSet::create(stage.path(), table_builder).map_err(storage)?;
        let mut overrides = ColumnOverrides::for_row_count(write_plan.row_count());
        for column in write_plan
            .columns()
            .iter()
            .filter(|c| c.storage_manager != MeasurementSetColumnStorage::Standard)
        {
            overrides.insert_deferred(&column.name);
        }
        let session =
            MeasurementSetWriteSession::start(stage.path(), write_plan).map_err(storage)?;
        let cols = WriterColumns::resolve(&session)?;
        let mut extras = populate(&mut ms, metadata, flags, apply_flags)?;
        extras.extend(asis_tables);
        write_extras(&mut ms, stage.path(), extras)?;
        let session = stream_acquisitions(
            session,
            &cols,
            archive,
            metadata,
            flags,
            apply_flags,
            batch_budget,
        )?;
        session
            .save_and_finish(&mut ms, &overrides)
            .map_err(storage)?;
        stage.publish_new(&options.output)
    })();
    if result.is_ok() {
        stage.release();
        Ok(flag_shapes)
    } else {
        stage.remove();
        result.map(|()| Vec::new())
    }
}

/// Apply online flag commands to a newly published MS after an initial
/// `flags.Original` snapshot has been saved (CASA `flagbackup=True, applyflags=True` order).
pub(super) fn apply_online_flags_in_place(
    output: &Path,
    metadata: &ArchiveMetadata,
    archive: &Plan,
    flags: &OnlineFlags,
) -> Result<()> {
    let updates = archive.online_flag_rows(metadata, flags);
    let mut ms = MeasurementSet::open(output).map_err(storage)?;
    if !updates.is_empty() {
        let lookup: BTreeMap<usize, Mask> = updates.iter().copied().collect();
        let selected_rows: Vec<usize> = updates.iter().map(|&(row, _)| row).collect();
        let max_samples = archive
            .histogram()
            .keys()
            .map(|&(corr, chan)| corr.saturating_mul(chan))
            .max()
            .unwrap_or(1);
        let resources = MeasurementSetWriteResources::from_system_memory(1).map_err(storage)?;
        let plan = MeasurementSetWritePlan::selected_row_mutation(
            selected_rows,
            vec![
                MeasurementSetWriteColumnPlan {
                    name: "FLAG".to_owned(),
                    bytes_per_row: max_samples.max(1),
                    mode: MeasurementSetColumnWriteMode::Replace,
                    storage_manager: MeasurementSetColumnStorage::Persisted,
                    tile_shape: None,
                    create_source_column: None,
                },
                MeasurementSetWriteColumnPlan {
                    name: "FLAG_ROW".to_owned(),
                    bytes_per_row: size_of::<bool>(),
                    mode: MeasurementSetColumnWriteMode::Replace,
                    storage_manager: MeasurementSetColumnStorage::Persisted,
                    tile_shape: None,
                    create_source_column: None,
                },
            ],
            resources,
        )
        .map_err(storage)?;
        let mut session = MeasurementSetWriteSession::start_selected_row_mutation(&mut ms, plan)
            .map_err(storage)?;
        loop {
            let rows = session.next_mutation_rows().map_err(storage)?.to_vec();
            if rows.is_empty() {
                break;
            }
            let main = ms.main_table();
            let mut flag_cells = Vec::with_capacity(rows.len());
            let mut flag_rows = Vec::with_capacity(rows.len());
            for &row in &rows {
                let mask = lookup[&row];
                let ArrayValue::Bool(existing) = main
                    .cell_accessor(row, "FLAG")
                    .and_then(|c| c.array())
                    .map_err(storage)?
                else {
                    return Err(invalid("MAIN FLAG cell is not Bool array"));
                };
                let mut cell = existing.clone();
                if mask.products != 0 {
                    let products = cell.shape()[0];
                    for ((product, _), value) in
                        cell.indexed_iter_mut().map(|(ix, v)| ((ix[0], ix[1]), v))
                    {
                        if product < 8 && (mask.products & (1_u8 << product)) != 0 {
                            *value = true;
                        }
                    }
                    let _ = products;
                }
                flag_cells.push(ArrayValue::Bool(cell));
                let current_row = match main
                    .cell_accessor(row, "FLAG_ROW")
                    .and_then(|c| c.value())
                    .map_err(storage)?
                {
                    Some(Value::Scalar(ScalarValue::Bool(flagged))) => *flagged,
                    _ => return Err(invalid("MAIN FLAG_ROW cell is not Bool")),
                };
                flag_rows.push(ScalarValue::Bool(current_row || mask.row));
            }
            session
                .write_mutation_batch(
                    &mut ms,
                    MeasurementSetMutationBatch {
                        row_indices: rows,
                        columns: vec![
                            MeasurementSetMutationColumnBatch {
                                name: "FLAG".to_owned(),
                                values: MeasurementSetMutationColumnValues::Arrays(flag_cells),
                            },
                            MeasurementSetMutationColumnBatch {
                                name: "FLAG_ROW".to_owned(),
                                values: MeasurementSetMutationColumnValues::Scalars(flag_rows),
                            },
                        ],
                    },
                )
                .map_err(storage)?;
        }
        session.finish_mutation().map_err(storage)?;
    }
    let flag_cmd_path = output.join("FLAG_CMD");
    if let Some(flag_cmd) = ms.subtable_mut(SubtableId::FlagCmd)
        && flag_cmd.row_count() > 0
    {
        for row in 0..flag_cmd.row_count() {
            flag_cmd
                .cell_accessor_mut(row, "APPLIED")
                .and_then(|mut cell| cell.set(Value::Scalar(ScalarValue::Bool(true))))
                .map_err(storage)?;
        }
        flag_cmd
            .save(measurement_set_table_options(&flag_cmd_path))
            .map_err(storage)?;
    }
    Ok(())
}

pub(super) fn builder(metadata: &ArchiveMetadata) -> MeasurementSetBuilder {
    SubtableId::ALL_OPTIONAL
        .iter()
        .filter(|id| metadata.tables.contains_key(id.name()))
        .fold(
            MeasurementSetBuilder::new().with_main_column(OptionalMainColumn::Data),
            |builder, &id| builder.with_optional_subtable(id),
        )
}

pub(super) fn populate(
    ms: &mut MeasurementSet,
    metadata: &mut ArchiveMetadata,
    flags: &OnlineFlags,
    applied: bool,
) -> Result<Vec<(String, Table)>> {
    let tables = std::mem::take(&mut metadata.tables);
    let mut extras = Vec::new();
    for (name, rows) in tables {
        let id = SubtableId::ALL_REQUIRED
            .iter()
            .chain(SubtableId::ALL_OPTIONAL)
            .copied()
            .find(|id| id.name() == name);
        match id {
            Some(id) => append_rows(
                ms.subtable_mut(id)
                    .ok_or_else(|| invalid(format!("missing output subtable {name}")))?,
                id,
                rows,
            )?,
            None if matches!(name.as_str(), "CALDEVICE" | "SYSPOWER") => {
                let table = ancillary_table(&name, rows).map_err(storage)?;
                extras.push((name, table));
            }
            None => return Err(invalid(format!("unplanned ASDM output table {name}"))),
        }
    }
    append_rows(
        ms.subtable_mut(SubtableId::FlagCmd)
            .expect("FLAG_CMD is required"),
        SubtableId::FlagCmd,
        flags.table_rows(metadata, applied),
    )?;
    let pointing = ms
        .subtable_mut(SubtableId::Pointing)
        .expect("POINTING is required");
    for column in ["DIRECTION", "TARGET", "ENCODER", "POINTING_OFFSET"] {
        if pointing
            .schema()
            .is_some_and(|schema| schema.contains_column(column))
        {
            set_reference(pointing, column, "direction", "AZELGEO");
        }
    }
    // CASA labels its fixed-field UVW ITRF, while the vectors are already
    // projected on the phase centre. The observation adapter resolves it.
    set_reference(ms.main_table_mut(), "UVW", "uvw", "ITRF");
    Ok(extras)
}

fn set_reference(table: &mut Table, column: &str, kind: &str, reference: &str) {
    let mut keywords = table.column_keywords(column).cloned().unwrap_or_default();
    let info = RecordValue::new(vec![
        RecordField::new("type", Value::Scalar(ScalarValue::String(kind.to_owned()))),
        RecordField::new(
            "Ref",
            Value::Scalar(ScalarValue::String(reference.to_owned())),
        ),
    ]);
    keywords.upsert("MEASINFO", Value::from(info));
    table.set_column_keywords(column, keywords);
}

fn append_rows(table: &mut Table, id: SubtableId, rows: Vec<RecordValue>) -> Result<()> {
    let mut extra = BTreeMap::new();
    let existing = table.schema().expect("archive metadata has a schema");
    for row in &rows {
        for cell in row.fields() {
            if !existing.contains_column(&cell.name) {
                let (_, defined) = extra.entry(cell.name.as_str()).or_insert((&cell.value, 0));
                *defined += 1;
            }
        }
    }
    for (name, (sample, defined)) in extra {
        let known = schema::optional_columns(id)
            .iter()
            .find(|column| column.name == name);
        let column = if let Some(known) = known {
            column_schema(known)
        } else {
            // The producer declares extra CASA SDM columns with typed cells.
            // A variable array retains the rank without fixing its extents.
            match sample {
                Value::Scalar(value) => ColumnSchema::scalar(name, value.primitive_type()),
                Value::Array(value) => {
                    ColumnSchema::array_variable(name, value.primitive_type(), Some(value.ndim()))
                }
                _ => {
                    return Err(invalid(format!(
                        "unsupported ASDM metadata column {id}.{name}"
                    )));
                }
            }
        };
        let mut options = column.options();
        options.undefined |= defined != rows.len() && matches!(sample, Value::Scalar(_));
        // The table is still empty. An example scalar satisfies add_column's
        // schema validation and never supplies a value for a missing input.
        let column = column.with_options(options).map_err(storage)?;
        table
            .add_column(column, Some(sample.clone()))
            .map_err(storage)?;
    }
    for row in rows {
        table.add_row(row).map_err(storage)?;
    }
    Ok(())
}

fn write_extras(ms: &mut MeasurementSet, path: &Path, extras: Vec<(String, Table)>) -> Result<()> {
    for (name, table) in extras {
        table
            .save(measurement_set_table_options(&path.join(&name)))
            .map_err(storage)?;
        ms.main_table_mut()
            .keywords_mut()
            .upsert(&name, Value::table_ref(format!("././{name}")));
    }
    Ok(())
}

struct WriterColumns {
    data: ArrayColumnId,
    flag: ArrayColumnId,
    flag_category: ArrayColumnId,
    weight: ArrayColumnId,
    sigma: ArrayColumnId,
    uvw: ArrayColumnId,
    antenna1: ScalarColumnId,
    antenna2: ScalarColumnId,
    array: ScalarColumnId,
    data_description: ScalarColumnId,
    exposure: ScalarColumnId,
    feed1: ScalarColumnId,
    feed2: ScalarColumnId,
    field: ScalarColumnId,
    flag_row: ScalarColumnId,
    interval: ScalarColumnId,
    observation: ScalarColumnId,
    processor: ScalarColumnId,
    scan: ScalarColumnId,
    state: ScalarColumnId,
    time: ScalarColumnId,
    time_centroid: ScalarColumnId,
}

impl WriterColumns {
    fn resolve(session: &MeasurementSetWriteSession<'_>) -> Result<Self> {
        let array = |name| session.array_column(name).map_err(storage);
        let scalar = |name| session.scalar_column(name).map_err(storage);
        Ok(Self {
            data: array("DATA")?,
            flag: array("FLAG")?,
            flag_category: array("FLAG_CATEGORY")?,
            weight: array("WEIGHT")?,
            sigma: array("SIGMA")?,
            uvw: array("UVW")?,
            antenna1: scalar("ANTENNA1")?,
            antenna2: scalar("ANTENNA2")?,
            array: scalar("ARRAY_ID")?,
            data_description: scalar("DATA_DESC_ID")?,
            exposure: scalar("EXPOSURE")?,
            feed1: scalar("FEED1")?,
            feed2: scalar("FEED2")?,
            field: scalar("FIELD_ID")?,
            flag_row: scalar("FLAG_ROW")?,
            interval: scalar("INTERVAL")?,
            observation: scalar("OBSERVATION_ID")?,
            processor: scalar("PROCESSOR_ID")?,
            scan: scalar("SCAN_NUMBER")?,
            state: scalar("STATE_ID")?,
            time: scalar("TIME")?,
            time_centroid: scalar("TIME_CENTROID")?,
        })
    }
}

#[derive(Default)]
struct AcquisitionBatch {
    shape: Option<[usize; 2]>,
    rows: usize,
    byte_len: usize,
    data: Vec<Complex32>,
    flags: Vec<bool>,
    weight: Vec<f32>,
    sigma: Vec<f32>,
    uvw: Vec<f64>,
    antenna1: Vec<i32>,
    antenna2: Vec<i32>,
    data_description: Vec<i32>,
    exposure: Vec<f64>,
    feed1: Vec<i32>,
    feed2: Vec<i32>,
    field: Vec<i32>,
    flag_row: Vec<bool>,
    interval: Vec<f64>,
    observation: Vec<i32>,
    processor: Vec<i32>,
    scan: Vec<i32>,
    state: Vec<i32>,
    time: Vec<f64>,
    time_centroid: Vec<f64>,
}

impl AcquisitionBatch {
    fn row_bytes(shape: [usize; 2]) -> usize {
        let products = shape[0];
        let samples = products.saturating_mul(shape[1]);
        let array = samples
            .saturating_mul(size_of::<Complex32>() + size_of::<bool>())
            .saturating_add(products.saturating_mul(2 * size_of::<f32>()))
            .saturating_add(3 * size_of::<f64>());
        let scalar = 9 * size_of::<i32>() + 4 * size_of::<f64>() + size_of::<bool>();
        array.saturating_add(scalar)
    }

    fn allocated_bytes(&self) -> usize {
        self.data.capacity() * size_of::<Complex32>()
            + self.flags.capacity() * size_of::<bool>()
            + (self.weight.capacity() + self.sigma.capacity()) * size_of::<f32>()
            + (self.uvw.capacity()
                + self.exposure.capacity()
                + self.interval.capacity()
                + self.time.capacity()
                + self.time_centroid.capacity())
                * size_of::<f64>()
            + (self.antenna1.capacity()
                + self.antenna2.capacity()
                + self.data_description.capacity()
                + self.feed1.capacity()
                + self.feed2.capacity()
                + self.field.capacity()
                + self.observation.capacity()
                + self.processor.capacity()
                + self.scan.capacity()
                + self.state.capacity())
                * size_of::<i32>()
            + self.flag_row.capacity() * size_of::<bool>()
    }

    fn needs_flush(&self, shape: [usize; 2], row_bytes: usize, budget: usize) -> bool {
        self.rows > 0
            && (self.shape != Some(shape) || self.byte_len.saturating_add(row_bytes) > budget)
    }

    fn append(
        &mut self,
        integration: &Integration<'_, '_>,
        row: Acquisition<'_>,
        row_bytes: usize,
    ) {
        let shape = [integration.products, integration.channels];
        self.shape = Some(shape);
        let products = shape[0];
        let samples = products * shape[1];
        self.data.extend_from_slice(row.values);
        fill_product_flags(&mut self.flags, products, samples, row.mask.products);
        self.weight.resize(self.weight.len() + products, row.weight);
        self.sigma.resize(self.sigma.len() + products, row.sigma);
        self.uvw.extend_from_slice(&row.uvw);
        let source = integration.entry;
        self.antenna1.push(row.antennas[0] as i32);
        self.antenna2.push(row.antennas[1] as i32);
        self.data_description.push(integration.description as i32);
        self.exposure.push(integration.interval_s);
        self.feed1.push(row.feeds[0]);
        self.feed2.push(row.feeds[1]);
        self.field.push(source.field as i32);
        self.flag_row.push(row.mask.row);
        self.interval.push(integration.interval_s);
        self.observation.push(source.observation as i32);
        self.processor.push(source.processor as i32);
        self.scan.push(source.scan as i32);
        self.state.push(source.state as i32);
        self.time.push(integration.time_s);
        self.time_centroid.push(integration.time_s);
        self.rows += 1;
        self.byte_len = self.byte_len.saturating_add(row_bytes);
    }

    fn flush(
        &self,
        session: &mut MeasurementSetWriteSession<'_>,
        cols: &WriterColumns,
    ) -> Result<()> {
        let Some(shape) = self.shape else {
            return Ok(());
        };
        let rows = self.rows;
        if rows == 0 {
            return Ok(());
        }
        session
            .push_complex32_rows(cols.data, &shape, rows, &self.data)
            .map_err(storage)?;
        session
            .push_bool_rows(cols.flag, &shape, rows, &self.flags)
            .map_err(storage)?;
        session
            .push_undefined_rows(cols.flag_category, rows)
            .map_err(storage)?;
        session
            .push_f32_rows(cols.weight, &[shape[0]], rows, &self.weight)
            .map_err(storage)?;
        session
            .push_f32_rows(cols.sigma, &[shape[0]], rows, &self.sigma)
            .map_err(storage)?;
        session
            .push_f64_rows(cols.uvw, &[3], rows, &self.uvw)
            .map_err(storage)?;
        session
            .push_repeated_scalar(cols.array, Some(ScalarValue::Int32(0)), rows)
            .map_err(storage)?;
        for (id, values) in [
            (cols.antenna1, StreamedScalarValues::Int32(&self.antenna1)),
            (cols.antenna2, StreamedScalarValues::Int32(&self.antenna2)),
            (
                cols.data_description,
                StreamedScalarValues::Int32(&self.data_description),
            ),
            (cols.exposure, StreamedScalarValues::Float64(&self.exposure)),
            (cols.feed1, StreamedScalarValues::Int32(&self.feed1)),
            (cols.feed2, StreamedScalarValues::Int32(&self.feed2)),
            (cols.field, StreamedScalarValues::Int32(&self.field)),
            (cols.flag_row, StreamedScalarValues::Bool(&self.flag_row)),
            (cols.interval, StreamedScalarValues::Float64(&self.interval)),
            (
                cols.observation,
                StreamedScalarValues::Int32(&self.observation),
            ),
            (cols.processor, StreamedScalarValues::Int32(&self.processor)),
            (cols.scan, StreamedScalarValues::Int32(&self.scan)),
            (cols.state, StreamedScalarValues::Int32(&self.state)),
            (cols.time, StreamedScalarValues::Float64(&self.time)),
            (
                cols.time_centroid,
                StreamedScalarValues::Float64(&self.time_centroid),
            ),
        ] {
            session.push_scalar_column(id, values).map_err(storage)?;
        }
        Ok(())
    }

    fn clear_bounded(&mut self, budget: usize) {
        self.shape = None;
        self.rows = 0;
        self.byte_len = 0;
        self.data.clear();
        self.flags.clear();
        self.weight.clear();
        self.sigma.clear();
        self.uvw.clear();
        self.antenna1.clear();
        self.antenna2.clear();
        self.data_description.clear();
        self.exposure.clear();
        self.feed1.clear();
        self.feed2.clear();
        self.field.clear();
        self.flag_row.clear();
        self.interval.clear();
        self.observation.clear();
        self.processor.clear();
        self.scan.clear();
        self.state.clear();
        self.time.clear();
        self.time_centroid.clear();
        if self.allocated_bytes() > budget.saturating_mul(2) {
            self.data.shrink_to_fit();
            self.flags.shrink_to_fit();
            self.weight.shrink_to_fit();
            self.sigma.shrink_to_fit();
            self.uvw.shrink_to_fit();
            self.antenna1.shrink_to_fit();
            self.antenna2.shrink_to_fit();
            self.data_description.shrink_to_fit();
            self.exposure.shrink_to_fit();
            self.feed1.shrink_to_fit();
            self.feed2.shrink_to_fit();
            self.field.shrink_to_fit();
            self.flag_row.shrink_to_fit();
            self.interval.shrink_to_fit();
            self.observation.shrink_to_fit();
            self.processor.shrink_to_fit();
            self.scan.shrink_to_fit();
            self.state.shrink_to_fit();
            self.time.shrink_to_fit();
            self.time_centroid.shrink_to_fit();
        }
    }
}

fn fill_product_flags(flags: &mut Vec<bool>, products: usize, samples: usize, mask: u8) {
    let flag_start = flags.len();
    flags.resize(flag_start + samples, false);
    if mask == 0 || products == 0 {
        return;
    }
    let pattern: [bool; 8] = std::array::from_fn(|product| mask & (1 << product) != 0);
    let width = products.min(pattern.len());
    for dst in flags[flag_start..].chunks_exact_mut(products) {
        dst[..width].copy_from_slice(&pattern[..width]);
    }
}

fn stream_acquisitions(
    mut session: MeasurementSetWriteSession<'static>,
    cols: &WriterColumns,
    archive: &Plan,
    metadata: &ArchiveMetadata,
    flags: &OnlineFlags,
    apply_flags: bool,
    batch_budget: usize,
) -> Result<MeasurementSetWriteSession<'static>> {
    // Strictly two reusable batch buffers: one filled by BDF replay/decode
    // while the other is flushed to the tiled and scalar column writers.
    let (full_tx, full_rx) = mpsc::sync_channel::<AcquisitionBatch>(1);
    let (empty_tx, empty_rx) = mpsc::sync_channel::<AcquisitionBatch>(2);
    empty_tx
        .send(AcquisitionBatch::default())
        .expect("empty buffer channel has capacity 2");
    empty_tx
        .send(AcquisitionBatch::default())
        .expect("empty buffer channel has capacity 2");
    let dispatch = tracing::dispatcher::get_default(Clone::clone);
    std::thread::scope(|scope| {
        let writer = scope.spawn(move || -> Result<MeasurementSetWriteSession<'static>> {
            tracing::dispatcher::with_default(&dispatch, || {
                while let Ok(mut batch) = full_rx.recv() {
                    batch.flush(&mut session, cols)?;
                    batch.clear_bounded(batch_budget);
                    let _ = empty_tx.send(batch);
                }
                Ok(session)
            })
        });
        let mut cell = Vec::new();
        let mut current = empty_rx
            .recv()
            .expect("empty buffer channel seeded with two buffers");
        let mut consumer_stopped = false;
        let replay_result = (|| -> Result<()> {
            archive.replay(metadata, apply_flags.then_some(flags), |integration| {
                let shape = [integration.products, integration.channels];
                let row_bytes = AcquisitionBatch::row_bytes(shape);
                integration.visit(&mut cell, |acquisition| {
                    if current.needs_flush(shape, row_bytes, batch_budget) {
                        let ready = std::mem::take(&mut current);
                        if full_tx.send(ready).is_err() {
                            consumer_stopped = true;
                            return Err(invalid("ASDM MSv2 writer stopped early"));
                        }
                        let Ok(recycled) = empty_rx.recv() else {
                            consumer_stopped = true;
                            return Err(invalid("ASDM MSv2 writer stopped early"));
                        };
                        current = recycled;
                    }
                    current.append(&integration, acquisition, row_bytes);
                    Ok(())
                })
            })?;
            if current.rows > 0 && full_tx.send(current).is_err() {
                consumer_stopped = true;
                return Err(invalid("ASDM MSv2 writer stopped early"));
            }
            Ok(())
        })();
        drop(full_tx);
        let writer_result = writer
            .join()
            .map_err(|_| invalid("ASDM MSv2 writer thread panicked"))?;
        match (consumer_stopped, replay_result, writer_result) {
            (_, _, Err(writer_err)) => Err(writer_err),
            (_, Err(replay_err), Ok(_)) => Err(replay_err),
            (_, Ok(()), Ok(session)) => Ok(session),
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn batch_flags_match_product_bit_layout_and_clear_reclaims_oversized_capacity() {
        let mut batch = AcquisitionBatch::default();
        let shape = [4, 3];
        let mask = 0b1010_u8;
        fill_product_flags(&mut batch.flags, shape[0], shape[0] * shape[1], mask);
        let expected: Vec<bool> = (0..12)
            .map(|index| mask & (1 << (index % shape[0])) != 0)
            .collect();
        assert_eq!(batch.flags, expected);

        let mut wide = Vec::new();
        fill_product_flags(&mut wide, 10, 20, 0b1000_0001);
        assert!(wide[0] && wide[7] && wide[10] && wide[17]);
        assert!(!wide[1] && !wide[8] && !wide[9] && !wide[18] && !wide[19]);

        assert!(!batch.needs_flush(shape, 100, 50));
        batch.rows = 1;
        batch.byte_len = 40;
        assert!(batch.needs_flush(shape, 20, 50));
        assert!(batch.needs_flush([2, 3], 1, 1024));
        batch.data.reserve(1024);
        batch
            .data
            .extend_from_slice(&[Complex32::new(1.0, 2.0); 12]);
        batch.clear_bounded(16);
        assert_eq!(batch.rows, 0);
        assert_eq!(batch.byte_len, 0);
        assert!(batch.shape.is_none());
        assert!(batch.allocated_bytes() < 1024 * size_of::<Complex32>());
    }
}
