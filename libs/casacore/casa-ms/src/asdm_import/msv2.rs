// SPDX-License-Identifier: LGPL-3.0-or-later
//! MSv2 metadata and acquisition encoding through the staged MAIN writer.

use std::collections::BTreeMap;
use std::path::Path;

use casa_core::{ArrayValue, RecordField, RecordValue, ScalarValue, Value};
use casa_tables::{ColumnSchema, Table};
use ndarray::{ArrayD, IxDyn, ShapeBuilder};

use super::archive::{Acquisition, Integration, Plan};
use super::flags::OnlineFlags;
use super::metadata::{ArchiveMetadata, ancillary_table};
use super::{ImportOptions, Result, invalid, storage};
use crate::observation_io::creation::{
    Msv2CreationRow, Msv2MainWriter, Stage, msv2_array_columns, msv2_main_plan,
};
use crate::{
    MeasurementSet, MeasurementSetBuilder, MeasurementSetWriteResources, OptionalMainColumn,
    SubtableId, column_schema, measurement_set_table_options, schema,
};

pub(super) fn write(
    options: &ImportOptions,
    mut metadata: ArchiveMetadata,
    archive: &Plan,
    flags: &OnlineFlags,
) -> Result<()> {
    let table_builder = builder(&metadata);
    let telescope = &metadata.main[0].telescope;
    let columns = msv2_array_columns(archive.histogram(), &["DATA"], telescope, 1)?;
    let mut resources = MeasurementSetWriteResources::from_system_memory(1).map_err(storage)?;
    resources.available_bytes = resources.available_bytes.min(archive.writer_budget());
    let write_plan = msv2_main_plan(archive.rows(), columns, resources)?;
    let stage = Stage::reserve(&options.output, "asdm")?;
    let result = (|| {
        let (mut ms, mut writer) = Msv2MainWriter::create(stage.path(), table_builder, write_plan)?;
        let extras = populate(&mut ms, &mut metadata, flags, options.apply_flags)?;
        write_extras(&mut ms, stage.path(), extras)?;
        let mut cell = Vec::new();
        let mut buffers = None;
        archive.replay(
            &metadata,
            options.apply_flags.then_some(flags),
            |integration| {
                let shape = [integration.products, integration.channels];
                if buffers
                    .as_ref()
                    .is_none_or(|b: &RowBuffers| b.shape != shape)
                {
                    buffers = Some(RowBuffers::new(shape));
                }
                let buffers = buffers
                    .as_mut()
                    .expect("buffer set available for this shape");
                integration.visit(&mut cell, |acquisition| {
                    buffers.append(&mut writer, &integration, acquisition)
                })
            },
        )?;
        writer.finish(&mut ms)?;
        stage.publish_new(&options.output)
    })();
    if result.is_ok() {
        stage.release();
    } else {
        stage.remove();
    }
    result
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

struct RowBuffers {
    shape: [usize; 2],
    data: ArrayValue,
    flags: ArrayValue,
    weight: ArrayValue,
    sigma: ArrayValue,
}

impl RowBuffers {
    fn new(shape: [usize; 2]) -> Self {
        let dims = IxDyn(&shape).f();
        let weight = || ArrayValue::Float32(ArrayD::zeros(IxDyn(&shape[..1])));
        Self {
            shape,
            data: ArrayValue::Complex32(ArrayD::zeros(dims.clone())),
            flags: ArrayValue::Bool(ArrayD::from_elem(dims, false)),
            weight: weight(),
            sigma: weight(),
        }
    }

    fn append(
        &mut self,
        writer: &mut Msv2MainWriter,
        integration: &Integration<'_, '_>,
        row: Acquisition<'_>,
    ) -> Result<()> {
        let (
            ArrayValue::Complex32(data),
            ArrayValue::Bool(flags),
            ArrayValue::Float32(weight),
            ArrayValue::Float32(sigma),
        ) = (
            &mut self.data,
            &mut self.flags,
            &mut self.weight,
            &mut self.sigma,
        )
        else {
            unreachable!("typed acquisition buffers")
        };
        data.as_slice_memory_order_mut()
            .expect("contiguous")
            .copy_from_slice(row.values);
        for (index, flag) in flags
            .as_slice_memory_order_mut()
            .expect("contiguous")
            .iter_mut()
            .enumerate()
        {
            *flag = row.mask.products & (1 << (index % self.shape[0])) != 0;
        }
        weight.fill(row.weight);
        sigma.fill(row.sigma);
        let source = integration.entry;
        writer.push_acquisition(Msv2CreationRow {
            antennas: row.antennas.map(|id| id as i32),
            feeds: row.feeds,
            array: 0,
            data_description: integration.description as i32,
            field: source.field as i32,
            observation: source.observation as i32,
            processor: source.processor as i32,
            scan: source.scan as i32,
            state: source.state as i32,
            time: integration.time_s,
            time_centroid: integration.time_s,
            interval: integration.interval_s,
            exposure: integration.interval_s,
            flagged: row.mask.row,
            uvw: row.uvw,
            visibilities: [Some(&self.data), None, None],
            flags: &self.flags,
            categories: None,
            weight: &self.weight,
            sigma: &self.sigma,
        })
    }
}
