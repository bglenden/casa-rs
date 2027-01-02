// SPDX-License-Identifier: LGPL-3.0-or-later
//! Preserve MSv2-only metadata across concatenation. The catalogue supplies
//! the output IDs. No MAIN data are needed to copy a subtable.

use super::column_blocks::{Failure, RowBlock};
use super::{Loss, combine::Combined, inputs::Input, memory::Ledger, msv2_tables::Layout};
use crate::observation_io::update::{request_error, storage};
use crate::{MeasurementSet, SubtableId};
use casa_core::{RecordValue, ScalarValue, Value};
use casa_observation::ObservationError;
use casa_tables::{
    ColumnOverrides, ColumnType, GeneratedArrayColumn, GeneratedScalarColumn, Table,
};
use std::path::Path;
use std::sync::{Arc, Mutex};

// Raw ASDM tag strings belong to a single input. Never flatten tables
// carrying those local tags into a shared identifier space (#168, #177).
const EXTRA: &[&str] = &["SYSPOWER", "CALDEVICE"];
const STANDARD: &[SubtableId] = &[SubtableId::FlagCmd, SubtableId::Weather];
const BATCH: usize = 4096;

fn applicable(inputs: &[Input]) -> bool {
    inputs.iter().all(|i| i.msv2().is_some())
        && (inputs.len() > 1
            || inputs.first().and_then(Input::msv2).is_some_and(|i| {
                super::msv2_asdm::has_separated_asdm(i.measurement_set().main_table().keywords())
            }))
}

fn has_asdm(ms: &MeasurementSet) -> bool {
    super::msv2_asdm::has_asdm_metadata(ms.main_table().keywords())
}

pub(super) fn empty_like(source: &Table) -> Result<Table, ObservationError> {
    let schema = source
        .schema()
        .ok_or_else(|| request_error("missing subtable schema"))?;
    let mut table = Table::with_schema(schema.clone());
    *table.keywords_mut() = source.keywords().clone();
    table.set_info(source.info().clone());
    for column in schema.columns() {
        if let Some(keywords) = source.column_keywords(column.name()) {
            table.set_column_keywords(column.name(), keywords.clone());
        }
    }
    Ok(table)
}

pub(super) fn plan(
    inputs: &[Input],
    losses: &mut Vec<Loss>,
    ledger: &mut Ledger,
) -> Result<(), ObservationError> {
    if !applicable(inputs) {
        return Ok(());
    }
    let mut bytes = 0usize;
    for input in inputs {
        let ms = input.msv2().expect("MSv2").measurement_set();
        // Each ASDM input retains one pair of observation IDs per partition
        // while writing the output provenance. No visibility-sized buffers.
        if has_asdm(ms) {
            let count = input.observation().catalogue().partitions.len();
            bytes = bytes.saturating_add(count.saturating_mul(size_of::<(i32, i32)>()));
        }
        for id in STANDARD {
            if let Some(table) = ms.subtable(*id).filter(|t| t.row_count() != 0) {
                bytes = bytes.saturating_add(
                    crate::observation_io::msv2::held::loaded_bytes(table).saturating_mul(3),
                );
            }
        }
    }
    if losses
        .iter()
        .any(|loss| matches!(loss, Loss::Table(name) if EXTRA.contains(&name.as_str())))
    {
        // Source column buffers and serialization scratch for one
        // batch of switched power or calibration rows, independent of MAIN.
        bytes = bytes.saturating_add(BATCH * 8192);
    }
    ledger.admit("MSv2 ancillary subtable rows", bytes)?;
    super::msv2_asdm::plan(inputs, losses, ledger)?;
    losses.retain(|loss| match loss {
        Loss::Table(name) => {
            !EXTRA.contains(&name.as_str()) && !STANDARD.iter().any(|id| id.name() == name)
        }
        Loss::Column(name) => !matches!(
            name.as_str(),
            "ANTENNA OFFSET"
                | "SPECTRAL_WINDOW BBC_NO"
                | "SPECTRAL_WINDOW SDM_NUM_BIN (outside the MSv2 schema)"
                | "SPECTRAL_WINDOW SDM_WINDOW_FUNCTION (outside the MSv2 schema)"
                | "FIELD PhaseDir_Ref (outside the MSv2 schema)"
                | "FIELD DelayDir_Ref (outside the MSv2 schema)"
                | "FIELD RefDir_Ref (outside the MSv2 schema)"
        ),
        _ => true,
    });
    Ok(())
}

struct Ids {
    antennas: Vec<i32>,
    windows: Vec<i32>,
}

impl Ids {
    fn remap(&self, key: &str, value: &mut ScalarValue) -> Result<(), ObservationError> {
        let ids = match key {
            "ANTENNA_ID" => &self.antennas,
            "SPECTRAL_WINDOW_ID" => &self.windows,
            _ => return Ok(()),
        };
        let ScalarValue::Int32(id) = value else {
            return Err(request_error(format!("invalid {key} in ancillary table")));
        };
        if *id != -1 {
            *id = usize::try_from(*id)
                .ok()
                .and_then(|index| ids.get(index).copied())
                .filter(|mapped| *mapped >= 0)
                .ok_or_else(|| request_error(format!("unmapped {key} {id} in ancillary table")))?;
        }
        Ok(())
    }
}

pub(super) fn write(
    ms: &mut MeasurementSet,
    stage: &Path,
    inputs: &[Input],
    combined: &Combined,
    layout: &Layout,
) -> Result<(), ObservationError> {
    if !applicable(inputs) {
        return Ok(());
    }
    if inputs.len() != combined.rows.len() {
        return Err(request_error(
            "ancillary input count does not match combined row maps",
        ));
    }
    let mut seen = std::collections::BTreeSet::new();
    let mut mappings = Vec::new();
    for (input, map) in inputs.iter().zip(&combined.rows) {
        let source = input.msv2().expect("MSv2").measurement_set();
        let provenance = has_asdm(source);
        let partitions = &input.observation().catalogue().partitions;
        if partitions.len() != map.partitions.len() {
            return Err(request_error(
                "ancillary partition count does not match row placements",
            ));
        }
        let mut observations =
            Vec::with_capacity(if provenance { map.partitions.len() } else { 0 });
        let mut windows = vec![
            -1;
            source
                .subtable(SubtableId::SpectralWindow)
                .map_or(0, Table::row_count)
        ];
        for (part, placement) in partitions.iter().zip(&map.partitions) {
            if provenance {
                let dest = combined
                    .catalogue
                    .partitions
                    .get(placement.output)
                    .ok_or_else(|| request_error("invalid MSv2 output partition"))?
                    .observation
                    .0;
                let src_obs = i32::try_from(part.observation.0)
                    .map_err(|_| request_error("MSv2 source OBSERVATION_ID overflows i32"))?;
                let dst_obs = i32::try_from(dest)
                    .map_err(|_| request_error("MSv2 output OBSERVATION_ID overflows i32"))?;
                observations.push((src_obs, dst_obs));
            }
            let slot = windows
                .get_mut(part.window.0 as usize)
                .ok_or_else(|| request_error("invalid MSv2 spectral window"))?;
            let mapped = layout
                .spectral_window
                .get(placement.output)
                .copied()
                .filter(|id| *id >= 0)
                .ok_or_else(|| request_error("invalid MSv2 output spectral window"))?;
            if *slot >= 0 && *slot != mapped {
                return Err(request_error("ambiguous MSv2 spectral window"));
            }
            *slot = mapped;
        }
        let ids = Ids {
            antennas: map.antennas.clone(),
            windows,
        };
        for (id, columns, indices) in [
            (SubtableId::Antenna, &["OFFSET"][..], &ids.antennas[..]),
            (
                SubtableId::Field,
                &["PhaseDir_Ref", "DelayDir_Ref", "RefDir_Ref"][..],
                &map.fields[..],
            ),
            (
                SubtableId::SpectralWindow,
                &["BBC_NO", "SDM_NUM_BIN", "SDM_WINDOW_FUNCTION"][..],
                &ids.windows[..],
            ),
        ] {
            let Some(src) = source.subtable(id) else {
                continue;
            };
            let dst = ms.subtable_mut(id).expect("required MSv2 subtable");
            for &key in columns {
                if src.schema().is_some_and(|s| s.contains_column(key)) {
                    copy_column(src, dst, key, indices, &mut seen)?;
                }
            }
        }
        for &id in STANDARD {
            if let Some(src) = source.subtable(id) {
                append_standard(ms, id, src, &ids)?;
            }
        }
        mappings.push(Msv2InputMapping {
            path: &input.path,
            keywords: source.main_table().keywords(),
            ids: Arc::new(ids),
            observations,
        });
    }
    let main = ms.main_table_mut().keywords_mut();
    super::msv2_asdm::write(main, stage, &mappings)?;
    write_segments(main, stage, &mappings, EXTRA, false)
}

/// Source table links and the destination identifiers assigned during an MSv2 merge.
pub struct Msv2InputMapping<'a> {
    pub(super) path: &'a Path,
    pub(super) keywords: &'a RecordValue,
    ids: Arc<Ids>,
    pub(super) observations: Vec<(i32, i32)>,
}

impl<'a> Msv2InputMapping<'a> {
    /// Bind a source MAIN to its output antenna, spectral window and observation
    /// row numbers. Each slice is indexed by the source row number.
    pub fn new(
        path: &'a Path,
        main: &'a Table,
        antennas: Vec<i32>,
        windows: Vec<i32>,
        observations: Vec<i32>,
    ) -> Self {
        Self {
            path,
            keywords: main.keywords(),
            ids: Arc::new(Ids { antennas, windows }),
            observations: observations
                .into_iter()
                .enumerate()
                .map(|(n, id)| (n as i32, id))
                .collect(),
        }
    }

    pub(super) fn from_planning(
        path: &'a Path,
        keywords: &'a RecordValue,
        observations: Vec<(i32, i32)>,
    ) -> Self {
        Self {
            path,
            keywords,
            ids: Arc::new(Ids {
                antennas: Vec::new(),
                windows: Vec::new(),
            }),
            observations,
        }
    }
}

/// Write ancillary tables into an empty private staging directory and add their
/// relative links to MAIN. The caller holds the inputs and publishes the tables
/// with its output after all segments and ASDM namespaces have been written.
///
/// # Errors
/// Reports incompatible schemas, unmapped foreign keys, nonlocal tables or I/O errors.
pub fn write_msv2_ancillary(
    main: &mut RecordValue,
    stage: &Path,
    inputs: &[Msv2InputMapping<'_>],
    copy_pointing: bool,
) -> Result<(), ObservationError> {
    super::msv2_asdm::write(main, stage, inputs)?;
    write_segments(main, stage, inputs, EXTRA, false)?;
    write_segments(main, stage, inputs, &["FLAG_CMD"], false)?;
    write_segments(main, stage, inputs, &["POINTING"], !copy_pointing)
}

fn write_segments(
    main: &mut RecordValue,
    stage: &Path,
    inputs: &[Msv2InputMapping<'_>],
    names: &[&str],
    empty: bool,
) -> Result<(), ObservationError> {
    for &name in names {
        let mut segments = vec![];
        let mut count: usize = 0;
        for input in inputs {
            if let Some(link) = input.keywords.get(name).and_then(Value::as_table_ref) {
                let path = casa_tables::add_directory(link, input.path);
                if path != input.path.join(name)
                    || !path.symlink_metadata().map_err(storage)?.is_dir()
                {
                    return Err(request_error(format!("non-local {name} table (#2782)")));
                }
                let table = crate::held_subtable_reader(&path).map_err(storage)?;
                let rows = table.row_count();
                segments.push(Segment {
                    start: count,
                    ids: input.ids.clone(),
                    table,
                });
                if empty {
                    break;
                }
                count = count
                    .checked_add(rows)
                    .ok_or_else(|| request_error(format!("{name} row count overflow")))?;
            }
        }
        if !segments.is_empty() {
            write_extra(&stage.join(name), name, segments, count)?;
            main.upsert(
                name,
                Value::table_ref(casa_tables::strip_directory(&stage.join(name), stage)),
            );
        }
    }
    Ok(())
}

fn validate_offset_units(src: &Table) -> Result<(), ObservationError> {
    let Some(units) = src
        .column_keywords("OFFSET")
        .and_then(|kw| kw.get("QuantumUnits"))
    else {
        return Ok(());
    };
    let valid = match units {
        Value::Scalar(ScalarValue::String(unit)) => unit == "m",
        Value::Array(casa_core::ArrayValue::String(values)) => {
            !values.is_empty() && values.iter().all(|unit| unit == "m")
        }
        _ => false,
    };
    if !valid {
        return Err(request_error(
            "unsupported non-metre ANTENNA OFFSET units in ancillary table",
        ));
    }
    Ok(())
}

fn validate_offset_value(value: &Value) -> Result<(), ObservationError> {
    match value {
        Value::Array(casa_core::ArrayValue::Float64(values))
            if values.iter().all(|v| v.is_finite()) =>
        {
            Ok(())
        }
        _ => Err(request_error(
            "ANTENNA OFFSET is not finite float64 array in ancillary table",
        )),
    }
}

fn copy_column(
    src: &Table,
    dst: &mut Table,
    key: &'static str,
    indices: &[i32],
    seen: &mut std::collections::BTreeSet<(&'static str, usize)>,
) -> Result<(), ObservationError> {
    let col = src
        .schema()
        .and_then(|s| s.column(key))
        .expect("selected column");
    if key == "OFFSET" {
        validate_offset_units(src)?;
    }
    if let Some(existing) = dst.schema().and_then(|s| s.column(key)) {
        if existing.column_type() != col.column_type() || existing.data_type() != col.data_type() {
            return Err(request_error(format!(
                "incompatible {key} column schema in ancillary table"
            )));
        }
    } else {
        let (expected_type, default) = match key {
            "SDM_WINDOW_FUNCTION" => (
                casa_core::PrimitiveType::String,
                Value::Scalar(ScalarValue::String(String::new())),
            ),
            _ => (
                casa_core::PrimitiveType::Int32,
                Value::Scalar(ScalarValue::Int32(0)),
            ),
        };
        if !matches!(col.column_type(), ColumnType::Scalar)
            || col.data_type() != Some(expected_type)
        {
            return Err(request_error(format!(
                "incompatible {key} column schema in ancillary table"
            )));
        }
        dst.add_column(col.clone(), Some(default))
            .map_err(storage)?;
        if let Some(kw) = src.column_keywords(key) {
            dst.set_column_keywords(key, kw.clone())
        }
        let direction = match key {
            "PhaseDir_Ref" => Some("PHASE_DIR"),
            "DelayDir_Ref" => Some("DELAY_DIR"),
            "RefDir_Ref" => Some("REFERENCE_DIR"),
            _ => None,
        };
        if let Some(dir) = direction
            && let Some(kw) = src.column_keywords(dir)
        {
            dst.set_column_keywords(dir, kw.clone());
        }
    }
    for (row, &target) in indices.iter().enumerate() {
        if target < 0 {
            continue;
        }
        let record = src.row_accessor().row(row).map_err(storage)?;
        if let Some(value) = record.get(key) {
            // msv2_identity::fields emits J2000 radians. Relabeling them
            // with an input frame other than J2000 would corrupt the sky.
            if key.ends_with("_Ref") && !matches!(value, Value::Scalar(ScalarValue::Int32(0))) {
                return Err(request_error(format!(
                    "unsupported non-J2000 FIELD {key} (#168)"
                )));
            }
            if key == "OFFSET" {
                validate_offset_value(value)?;
            }
            if !seen.insert((key, target as usize)) {
                continue;
            }
            dst.row_accessor_mut()
                .set_cell(target as usize, key, value.clone())
                .map_err(storage)?;
        }
    }
    Ok(())
}

fn compatible(a: &Table, b: &Table, name: &str) -> Result<(), ObservationError> {
    let schema = a
        .schema()
        .ok_or_else(|| request_error("missing ancillary schema"))?;
    if b.schema() != Some(schema)
        || schema
            .columns()
            .iter()
            .any(|c| a.column_keywords(c.name()) != b.column_keywords(c.name()))
    {
        return Err(request_error(format!(
            "incompatible {name} subtable schemas or column keywords"
        )));
    }
    Ok(())
}

fn append_standard(
    ms: &mut MeasurementSet,
    id: SubtableId,
    src: &Table,
    ids: &Ids,
) -> Result<(), ObservationError> {
    if ms.subtable(id).is_none() {
        ms.add_optional_subtable(id).map_err(storage)?;
    }
    let dst = ms.subtable_mut(id).expect("created subtable");
    if dst.row_count() == 0 {
        *dst = empty_like(src)?;
    } else {
        compatible(src, dst, id.name())?;
    }
    for row in src.rows().map_err(storage)? {
        let mut row = row.clone();
        if let Some(value) = row.get_mut("ANTENNA_ID") {
            match value {
                Value::Scalar(scalar) => ids.remap("ANTENNA_ID", scalar)?,
                _ => {
                    return Err(request_error("invalid ANTENNA_ID in ancillary table"));
                }
            }
        }
        dst.add_row(row).map_err(storage)?;
    }
    Ok(())
}

struct Segment {
    start: usize,
    ids: Arc<Ids>,
    table: Table,
}

fn generator<T: Send + 'static>(
    segments: &Arc<Vec<Segment>>,
    failure: &Arc<Failure>,
    load: impl Fn(&Segment, &[usize]) -> Result<Vec<Option<T>>, ObservationError>
    + Send
    + Sync
    + 'static,
) -> impl Fn(usize) -> Option<T> + Send + Sync + 'static {
    let sources = segments.clone();
    let error = failure.clone();
    let block = Mutex::new(RowBlock::new());
    move |row| {
        if error.is_failed() {
            return None;
        }
        let index = sources.partition_point(|s| s.start <= row) - 1;
        let src = &sources[index];
        let local = row - src.start;
        let end = src.table.row_count().min(local.saturating_add(BATCH));
        match block
            .lock()
            .expect("ancillary block")
            .take(index, local, || {
                load(src, &(local..end).collect::<Vec<_>>())
            }) {
            Ok(value) => value,
            Err(e) => {
                error.record(e);
                None
            }
        }
    }
}

fn write_extra(
    path: &Path,
    name: &str,
    segments: Vec<Segment>,
    rows: usize,
) -> Result<(), ObservationError> {
    let sources = Arc::new(segments);
    let src = &sources[0].table;
    let mut output = empty_like(src)?;
    for donor in sources.iter().skip(1) {
        compatible(src, &donor.table, name)?;
    }
    let mut columns = ColumnOverrides::for_row_count(rows);
    let failed = Arc::new(Failure::default());
    for col in src.schema().expect("checked schema").columns() {
        let key = col.name().to_string();
        match col.column_type() {
            ColumnType::Scalar => {
                let read = generator(&sources, &failed, move |src, indices| {
                    let mut values = src
                        .table
                        .column_accessor(&key)
                        .map_err(storage)?
                        .scalar_cells_owned_for_rows(indices)
                        .map_err(storage)?;
                    for value in values.iter_mut().flatten() {
                        src.ids.remap(&key, value)?;
                    }
                    Ok(values)
                });
                columns.insert_generated_scalar(col.name(), GeneratedScalarColumn::new(rows, read));
            }
            ColumnType::Array(_) => {
                if matches!(key.as_str(), "ANTENNA_ID" | "SPECTRAL_WINDOW_ID") {
                    return Err(request_error(format!(
                        "invalid {key} column type in ancillary table"
                    )));
                }
                let read = generator(&sources, &failed, move |src, indices| {
                    src.table
                        .column_accessor(&key)
                        .map_err(storage)?
                        .array_cells_owned_uncached(indices)
                        .map_err(storage)
                });
                columns.insert_generated_array(col.name(), GeneratedArrayColumn::new(rows, read));
            }
            ColumnType::Record => {
                return Err(request_error("unexpected record column in ancillary table"));
            }
        }
    }
    let saved = output.prepare_write().save_with_column_overrides(
        crate::ms::measurement_set_table_options(path),
        &Default::default(),
        &columns,
    );
    if let Some(error) = failed.take() {
        return Err(error);
    }
    saved.map_err(storage)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::sync::Arc;

    use casa_core::{ArrayValue, PrimitiveType, RecordField, RecordValue, ScalarValue, Value};
    use casa_tables::{ColumnSchema, Table, TableSchema};
    use ndarray::ArrayD;

    use super::{Ids, Segment, append_standard, copy_column, write_extra};
    use crate::{MeasurementSet, MeasurementSetBuilder, SubtableId};

    #[test]
    fn ids_remap_rejects_negative_and_unmapped_indices() {
        let ids = Ids {
            antennas: vec![2, -1],
            windows: vec![0],
        };
        let mut val = ScalarValue::Int32(-1);
        ids.remap("ANTENNA_ID", &mut val).expect("-1 passes");
        assert_eq!(val, ScalarValue::Int32(-1));

        let mut val = ScalarValue::Int32(0);
        ids.remap("ANTENNA_ID", &mut val).expect("mapped");
        assert_eq!(val, ScalarValue::Int32(2));

        for bad in [-2, 1, 5] {
            let mut val = ScalarValue::Int32(bad);
            assert!(ids.remap("ANTENNA_ID", &mut val).is_err());
        }
        let mut wrong = ScalarValue::Float64(0.0);
        assert!(ids.remap("SPECTRAL_WINDOW_ID", &mut wrong).is_err());
    }

    #[test]
    fn copy_column_rejects_non_finite_or_non_metre_offset() {
        let schema = TableSchema::new(vec![ColumnSchema::array_fixed(
            "OFFSET",
            PrimitiveType::Float64,
            vec![3],
        )])
        .expect("schema");
        let make_table = |vals: [f64; 3], unit: Option<&str>| {
            let mut t = Table::with_schema(schema.clone());
            t.add_row(RecordValue::new(vec![RecordField::new(
                "OFFSET",
                Value::Array(ArrayValue::Float64(
                    ArrayD::from_shape_vec(vec![3], vals.to_vec()).expect("shape"),
                )),
            )]))
            .expect("row");
            if let Some(u) = unit {
                t.set_column_keywords(
                    "OFFSET",
                    RecordValue::new(vec![RecordField::new(
                        "QuantumUnits",
                        Value::Scalar(ScalarValue::String(u.to_string())),
                    )]),
                );
            }
            t
        };
        let mut dst = make_table([0.0, 0.0, 0.0], Some("m"));
        let bad_unit = make_table([1.0, 2.0, 3.0], Some("km"));
        let mut seen = BTreeSet::new();
        assert!(copy_column(&bad_unit, &mut dst, "OFFSET", &[0], &mut seen).is_err());

        let bad_nan = make_table([f64::NAN, 0.0, 0.0], Some("m"));
        assert!(copy_column(&bad_nan, &mut dst, "OFFSET", &[0], &mut seen).is_err());
    }

    #[test]
    fn append_standard_rejects_non_scalar_antenna_id() {
        let mut ms = MeasurementSet::create_memory(MeasurementSetBuilder::new()).expect("ms");
        let schema = TableSchema::new(vec![ColumnSchema::array_fixed(
            "ANTENNA_ID",
            PrimitiveType::Int32,
            vec![1],
        )])
        .expect("schema");
        let mut src = Table::with_schema(schema);
        src.add_row(RecordValue::new(vec![RecordField::new(
            "ANTENNA_ID",
            Value::Array(ArrayValue::Int32(
                ArrayD::from_shape_vec(vec![1], vec![0]).expect("shape"),
            )),
        )]))
        .expect("row");
        let ids = Ids {
            antennas: vec![0],
            windows: vec![],
        };
        assert!(append_standard(&mut ms, SubtableId::Weather, &src, &ids).is_err());
    }

    #[test]
    fn write_extra_rejects_array_foreign_key_columns() {
        let root = tempfile::tempdir().expect("tempdir");
        let schema = TableSchema::new(vec![ColumnSchema::array_fixed(
            "ANTENNA_ID",
            PrimitiveType::Int32,
            vec![1],
        )])
        .expect("schema");
        let mut src = Table::with_schema(schema);
        src.add_row(RecordValue::new(vec![RecordField::new(
            "ANTENNA_ID",
            Value::Array(ArrayValue::Int32(
                ArrayD::from_shape_vec(vec![1], vec![0]).expect("shape"),
            )),
        )]))
        .expect("row");
        let seg = Segment {
            start: 0,
            ids: Arc::new(Ids {
                antennas: vec![0],
                windows: vec![],
            }),
            table: src,
        };
        assert!(write_extra(&root.path().join("SYSPOWER"), "SYSPOWER", vec![seg], 1).is_err());
    }
}
