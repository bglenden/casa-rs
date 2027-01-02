// SPDX-License-Identifier: LGPL-3.0-or-later
//! `Calibrater::fluxscale`, `write_history` and `writeResultsHistory` provenance.

use std::path::Path;

use casa_core::{ArrayValue, RecordValue, ScalarValue, Value};
use casa_tables::{Table, TableOptions};

use super::{FluxScaleError, FluxScaleRequest};

pub(super) fn record_failure(request: &FluxScaleRequest, caltype: &str) {
    let _phase = crate::timing::Phase::start("fluxscale_history");
    if let Err(error) = append_messages(request, vec![type_message(request, caltype)], 1) {
        tracing::warn!("updating fluxscale HISTORY: {error}");
    }
}

pub(super) fn record_tool_type(
    path: &Path,
    request: &FluxScaleRequest,
    caltype: &str,
) -> Result<(), FluxScaleError> {
    record_tool_message(path, type_message(request, caltype))
}

pub(super) fn record_tool_output(
    path: &Path,
    request: &FluxScaleRequest,
) -> Result<(), FluxScaleError> {
    record_tool_message(path, output_message(request))
}

fn record_tool_message(path: &Path, message: String) -> Result<(), FluxScaleError> {
    let _phase = crate::timing::Phase::start("fluxscale_history");
    append_to_path(path, vec![message], 1).map_err(|e| FluxScaleError::History(e.to_string()))
}

/// Append preformatted `fluxscale` HISTORY messages to the request's MeasurementSet.
pub fn append_messages(
    request: &FluxScaleRequest,
    messages: Vec<String>,
    calibrater_count: usize,
) -> Result<(), Box<dyn std::error::Error>> {
    let Some(vis) = &request.options.measurement_set else {
        return Ok(());
    };
    if casa_ms::observation_io::is_msv4_store(vis) {
        return Ok(());
    }
    let history_path = Table::open_metadata_only(TableOptions::new(vis))
        .map(|ms| super::resolve_subtable_path(&ms, vis, "HISTORY"))
        .unwrap_or_else(|_| vis.join("HISTORY"));
    append_to_path(&history_path, messages, calibrater_count)
}

fn append_to_path(
    path: &Path,
    messages: Vec<String>,
    calibrater_count: usize,
) -> Result<(), Box<dyn std::error::Error>> {
    #[cfg(unix)]
    let mut table = Table::open_with_lock(
        TableOptions::new(path),
        casa_tables::LockOptions::new(casa_tables::LockMode::PermanentLockingWait),
    )?;
    #[cfg(not(unix))]
    let mut table = Table::open(TableOptions::new(path))?;
    let time = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_secs_f64()
        + 40_587. * 86_400.;
    for (index, message) in messages.into_iter().enumerate() {
        let calibrater = index < calibrater_count;
        let mut row = RecordValue::new(Vec::new());
        for (column, text) in [
            ("APPLICATION", if calibrater { "calibrater" } else { "ms" }),
            (
                "ORIGIN",
                if calibrater {
                    "calibrater::fluxscale()"
                } else {
                    "fluxscale"
                },
            ),
            ("PRIORITY", "INFO"),
            ("MESSAGE", message.as_str()),
        ] {
            row.upsert(column, Value::Scalar(ScalarValue::String(text.into())));
        }
        row.upsert("TIME", Value::Scalar(ScalarValue::Float64(time)));
        row.upsert("OBJECT_ID", Value::Scalar(ScalarValue::Int32(0)));
        row.upsert("OBSERVATION_ID", Value::Scalar(ScalarValue::Int32(-1)));
        for column in ["APP_PARAMS", "CLI_COMMAND"] {
            row.upsert(
                column,
                Value::Array(ArrayValue::from_string_vec(vec![String::new()])),
            );
        }
        table.add_row(row)?;
    }
    table.save(TableOptions::new(path))?;
    Ok(())
}

/// Return the tool header lines written to `HISTORY` for `fluxscale`.
pub fn tool_messages(request: &FluxScaleRequest) -> Vec<String> {
    let caltype = Table::open_metadata_only(TableOptions::new(&request.input_table))
        .ok()
        .map(|table| table.info().sub_type.clone())
        .unwrap_or_default();
    vec![type_message(request, &caltype), output_message(request)]
}

fn type_message(request: &FluxScaleRequest, caltype: &str) -> String {
    format!(
        "Table {} is of type: {caltype}",
        request.input_table.display()
    )
}

fn output_message(request: &FluxScaleRequest) -> String {
    let action = if request.append {
        "Appending result to"
    } else {
        "Storing result in"
    };
    format!("{action} {}", request.output_table.display())
}

#[cfg(test)]
mod tests {
    use super::*;
    use casa_core::PrimitiveType;
    use casa_tables::{ColumnSchema, TableSchema};

    fn make_history_table(path: &Path) {
        let schema = TableSchema::new(vec![
            ColumnSchema::scalar("TIME", PrimitiveType::Float64),
            ColumnSchema::scalar("OBSERVATION_ID", PrimitiveType::Int32),
            ColumnSchema::scalar("MESSAGE", PrimitiveType::String),
            ColumnSchema::scalar("PRIORITY", PrimitiveType::String),
            ColumnSchema::scalar("ORIGIN", PrimitiveType::String),
            ColumnSchema::scalar("OBJECT_ID", PrimitiveType::Int32),
            ColumnSchema::scalar("APPLICATION", PrimitiveType::String),
            ColumnSchema::array_variable("CLI_COMMAND", PrimitiveType::String, None),
            ColumnSchema::array_variable("APP_PARAMS", PrimitiveType::String, None),
        ])
        .unwrap();
        Table::with_schema_memory(schema)
            .save(TableOptions::new(path))
            .unwrap();
    }

    #[test]
    fn append_messages_follows_linked_external_history_subtable() {
        let dir = tempfile::tempdir().unwrap();
        let vis = dir.path().join("linked.ms");
        let external_history = dir.path().join("external_HISTORY");
        make_history_table(&external_history);

        let mut ms = Table::with_schema_memory(
            TableSchema::new(vec![ColumnSchema::scalar("TIME", PrimitiveType::Float64)]).unwrap(),
        );
        ms.keywords_mut().upsert(
            "HISTORY",
            Value::table_ref(external_history.display().to_string()),
        );
        ms.save(TableOptions::new(&vis)).unwrap();
        make_history_table(&vis.join("HISTORY"));

        let request = FluxScaleRequest {
            options: super::super::FluxScaleOptions {
                measurement_set: Some(vis.clone()),
                ..Default::default()
            },
            input_table: dir.path().join("in.gcal"),
            output_table: dir.path().join("out.gcal"),
            reference_fields: vec!["FLUX".into()],
            transfer_fields: Vec::new(),
            refspwmap: Vec::new(),
            gainthreshold: None,
            incremental: false,
            append: false,
        };
        append_messages(&request, vec!["probe-entry".into()], 1).unwrap();

        let ext = Table::open(TableOptions::new(&external_history)).unwrap();
        let local = Table::open(TableOptions::new(vis.join("HISTORY"))).unwrap();
        assert_eq!(ext.row_count(), 1);
        assert_eq!(local.row_count(), 0);
    }
}
