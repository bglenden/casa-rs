// SPDX-License-Identifier: LGPL-3.0-or-later
//! Preserve input-local ASDM tag namespaces until a relational merge (#2765).
use super::{Loss, inputs::Input, msv2_ancillary::Msv2InputMapping};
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

/// Whether a keyword denotes a raw, input-local ASDM table.
pub fn is_raw_asdm_table(name: &str) -> bool {
    name.starts_with("ASDM_")
        && name.len() > 5
        && name
            .bytes()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_')
}

pub(super) fn plan(inputs: &[Input], losses: &mut Vec<Loss>) -> Result<(), ObservationError> {
    for input in inputs {
        check(keywords(input))?;
    }
    losses.retain(|loss| !matches!(loss, Loss::Table(name) if is_raw_asdm_table(name)));
    Ok(())
}

fn check(keywords: &RecordValue) -> Result<(), ObservationError> {
    if keywords
        .fields()
        .iter()
        .any(|f| f.name == PROVENANCE || f.name.starts_with("CASA_RS_INPUT_"))
    {
        return Err(request_error(
            "cannot concatenate already separated ASDM namespaces (#2765)",
        ));
    }
    Ok(())
}

fn string(value: &str) -> Value {
    Value::Scalar(ScalarValue::String(value.to_owned()))
}

fn copy(
    input: &Path,
    stage: &Path,
    name: &str,
    link: &str,
    output: &str,
) -> Result<Value, ObservationError> {
    let source = add_directory(link, input);
    // Only ordinary standalone physical subtables can move without rewriting
    // other references. Never follow a foreign table through a MAIN keyword.
    if source != input.join(name) || !source.symlink_metadata().map_err(storage)?.is_dir() {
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
    main: &mut RecordValue,
    stage: &Path,
    inputs: &[Msv2InputMapping<'_>],
) -> Result<(), ObservationError> {
    let mut provenance = RecordValue::default();
    for (index, input) in inputs.iter().enumerate() {
        check(input.keywords)?;
        let key = format!("INPUT_{}", index + 1);
        let mut tables = RecordValue::default();
        for field in input.keywords.fields() {
            let name = &field.name;
            let Some(link) = field
                .value
                .as_table_ref()
                .filter(|_| is_raw_asdm_table(name))
            else {
                continue;
            };
            let output = if index == 0 {
                name.clone()
            } else {
                format!("CASA_RS_{key}_{name}")
            };
            main.upsert(&output, copy(input.path, stage, name, link, &output)?);
            tables.upsert(name, string(&output));
        }
        if tables.is_empty() {
            continue;
        }
        let mut observations = RecordValue::default();
        for &(source, dest) in &input.observations {
            observations.upsert(
                format!("OBSERVATION_{source}"),
                Value::Scalar(ScalarValue::Int32(dest)),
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
