// SPDX-License-Identifier: LGPL-3.0-or-later
//! Preserve input-local ASDM tag namespaces until a relational merge (#2765).
use super::{Loss, combine::Combined, inputs::Input};
use crate::MeasurementSet;
use crate::observation_io::update::{request_error, storage};
use casa_core::{RecordValue, ScalarValue, Value};
use casa_observation::ObservationError;
use casa_tables::{add_directory, publication::copy_locked_table_tree, strip_directory};
use std::path::Path;

const PROVENANCE: &str = "CASA_RS_ASDM_PROVENANCE";

fn keywords(input: &Input) -> &RecordValue {
    input
        .msv2()
        .expect("MSv2")
        .measurement_set()
        .main_table()
        .keywords()
}

fn raw(name: &str) -> bool {
    name.starts_with("ASDM_")
        && name.len() > 5
        && name
            .bytes()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_')
}

pub(super) fn plan(inputs: &[Input], losses: &mut Vec<Loss>) -> Result<(), ObservationError> {
    for input in inputs {
        if keywords(input)
            .fields()
            .iter()
            .any(|f| f.name == PROVENANCE || f.name.starts_with("CASA_RS_INPUT_"))
        {
            return Err(request_error(
                "cannot concatenate already separated ASDM namespaces (#2765)",
            ));
        }
    }
    losses.retain(|loss| !matches!(loss, Loss::Table(name) if raw(name)));
    Ok(())
}

fn string(value: &str) -> Value {
    Value::Scalar(ScalarValue::String(value.to_owned()))
}

fn copy(
    input: &Input,
    stage: &Path,
    name: &str,
    link: &str,
    output: &str,
) -> Result<Value, ObservationError> {
    let source = add_directory(link, &input.path);
    // Only ordinary standalone physical subtables can move without rewriting
    // other references. Never follow a foreign table through a MAIN keyword.
    if source != input.path.join(name) || !source.symlink_metadata().map_err(storage)?.is_dir() {
        return Err(request_error(format!(
            "non-local ASDM table {name} (#2765)"
        )));
    }
    let table = crate::held_subtable_reader(&source).map_err(storage)?;
    for entry in source.read_dir().map_err(storage)? {
        if !entry
            .map_err(storage)?
            .file_type()
            .map_err(storage)?
            .is_file()
        {
            return Err(request_error(format!("non-flat ASDM table {name} (#2765)")));
        }
    }
    if has_links(table.keywords())
        || table.schema().is_some_and(|s| {
            s.columns()
                .iter()
                .any(|c| table.column_keywords(c.name()).is_some_and(has_links))
        })
    {
        return Err(request_error(format!("linked ASDM table {name} (#2765)")));
    }
    let target = stage.join(output);
    copy_locked_table_tree(&source, &target).map_err(storage)?;
    Ok(Value::table_ref(strip_directory(&target, stage)))
}

fn has_links(record: &RecordValue) -> bool {
    record.fields().iter().any(|field| match &field.value {
        Value::TableRef(_) => true,
        Value::Record(child) => has_links(child),
        _ => false,
    })
}

pub(super) fn write(
    ms: &mut MeasurementSet,
    stage: &Path,
    inputs: &[Input],
    combined: &Combined,
) -> Result<(), ObservationError> {
    let mut provenance = RecordValue::default();
    let main = ms.main_table_mut().keywords_mut();
    for (index, input) in inputs.iter().enumerate() {
        let key = format!("INPUT_{}", index + 1);
        let mut tables = RecordValue::default();
        for field in keywords(input).fields() {
            let name = &field.name;
            let Some(link) = field.value.as_table_ref().filter(|_| raw(name)) else {
                continue;
            };
            let output = if index == 0 {
                name.clone()
            } else {
                format!("CASA_RS_{key}_{name}")
            };
            main.upsert(&output, copy(input, stage, name, link, &output)?);
            tables.upsert(name, string(&output));
        }
        if tables.is_empty() {
            continue;
        }
        let mut observations = RecordValue::default();
        let catalogue = input.observation().catalogue();
        for (part, map) in catalogue
            .partitions
            .iter()
            .zip(&combined.rows[index].partitions)
        {
            let dest = combined.catalogue.partitions[map.output].observation.0;
            observations.upsert(
                format!("OBSERVATION_{}", part.observation.0),
                Value::Scalar(ScalarValue::Int32(dest as i32)),
            );
        }
        let mut entry = RecordValue::default();
        let basename = input
            .path
            .file_name()
            .and_then(|v| v.to_str())
            .ok_or_else(|| request_error("missing UTF-8 MS basename for ASDM provenance"))?;
        entry.upsert("MS", string(basename));
        entry.upsert("OBSERVATIONS", Value::Record(observations));
        entry.upsert("TABLES", Value::Record(tables));
        provenance.upsert(key, Value::Record(entry));
    }
    if !provenance.is_empty() {
        main.upsert(PROVENANCE, Value::Record(provenance));
    }
    Ok(())
}
