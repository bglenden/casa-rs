// SPDX-License-Identifier: LGPL-3.0-or-later
//! Read and append the standard HISTORY records used by the MS tool.

use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use casa_core::measures::MeasFrame;
use casa_core::measures::epoch::{EpochRef, MEpoch};
use casa_core::quanta::{Quantity, Unit};
use casa_core::{ArrayValue, RecordField, RecordValue, ScalarValue, Value};
use casa_measures::table_measures::{MeasRefDesc, TableMeasDesc};
use casa_tables::table_quantum::TableQuantumDesc;
use casa_tables::{Table, TableOptions, TablePartNames, TableWriteLock};

use crate::column_def::build_table_schema;
use crate::ms::linked_subtables::strict_subtable_path;
use crate::ms::{apply_column_metadata, measurement_set_table_options};
use crate::{MeasurementSet, MsError, MsResult, SubtableId, open_measures_runtime, schema};

/// One entry displayed by `ms.listhistory()`.
pub struct ToolHistoryEntry {
    /// Stored HISTORY.TIME in MJD seconds.
    pub time: f64,
    /// Stored log message priority, such as `INFO` or `WARN`.
    pub priority: String,
    /// Origin stored in HISTORY.ORIGIN.
    pub origin: String,
    /// The message text.
    pub message: String,
}

/// Read HISTORY in row order through the MAIN table's subtable links.
/// For a plain MAIN descriptor already known to be current, callers can
/// pass `main_is_plain` to avoid decoding the descriptor again.
///
/// # Errors
/// The MAIN descriptor, HISTORY table or any of its required cells is unreadable.
pub fn read_tool_history(main: &Table, main_is_plain: bool) -> MsResult<Vec<ToolHistoryEntry>> {
    let mut entries = Vec::new();
    for path in history_paths(main, main_is_plain)? {
        let mut columns = Table::read_scalar_columns_from_disk(
            &path,
            &["TIME", "PRIORITY", "ORIGIN", "MESSAGE"],
        )?;
        let mut column = |name: &str| {
            columns
                .remove(name)
                .ok_or_else(|| MsError::InvalidInput(format!("missing HISTORY.{name}")))
        };
        for (((time, priority), origin), message) in column("TIME")?
            .into_iter()
            .zip(column("PRIORITY")?)
            .zip(column("ORIGIN")?)
            .zip(column("MESSAGE")?)
        {
            let (
                Some(ScalarValue::Float64(time)),
                Some(ScalarValue::String(priority)),
                Some(ScalarValue::String(origin)),
                Some(ScalarValue::String(message)),
            ) = (time, priority, origin, message)
            else {
                return Err(MsError::InvalidInput("invalid HISTORY entry".into()));
            };
            entries.push(ToolHistoryEntry {
                time,
                priority,
                origin,
                message,
            });
        }
    }
    Ok(entries)
}

/// Log severity associated with a formatted HISTORY entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ToolHistoryLogLevel {
    /// Debug-priority history entries.
    Debug,
    /// Informational/normal history entries.
    Info,
    /// Warning history entries.
    Warning,
    /// Severe/error history entries.
    Error,
}

/// One formatted line emitted by `listhistory` / `ms.listhistory()`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ToolHistoryLine {
    /// Log level matching CASA's `HISTORY.PRIORITY` mapping.
    pub level: ToolHistoryLogLevel,
    /// Formatted log message (`History table entries: N`, or `YYYY-MM-DD HH:MM:SS\t::ORIGIN\tMESSAGE`).
    pub message: String,
}

/// Format HISTORY entries into CASA's `listhistory` / `ms.listhistory()` log lines.
pub fn format_tool_history_lines(
    entries: &[ToolHistoryEntry],
    include_debug: bool,
) -> Vec<ToolHistoryLine> {
    let mut lines = Vec::with_capacity(entries.len() + 1);
    let heading = if entries.is_empty() {
        "The HISTORY table is empty".to_string()
    } else {
        format!("History table entries: {}", entries.len())
    };
    lines.push(ToolHistoryLine {
        level: ToolHistoryLogLevel::Info,
        message: heading,
    });
    for entry in entries {
        let level = match entry.priority.as_str() {
            "SEVERE" => ToolHistoryLogLevel::Error,
            "WARN" => ToolHistoryLogLevel::Warning,
            "NORMAL" | "INFO" | "NORMAL1" | "INFO1" | "NORMAL2" | "INFO2" | "NORMAL3" | "INFO3"
            | "NORMAL4" | "INFO4" | "NORMAL5" | "INFO5" => ToolHistoryLogLevel::Info,
            _ => {
                if !include_debug {
                    continue;
                }
                ToolHistoryLogLevel::Debug
            }
        };
        let timestamp = casa_core::quanta::format::format_time(
            entry.time / 86_400.0,
            casa_core::quanta::format::YMD,
            0,
        );
        lines.push(ToolHistoryLine {
            level,
            message: format!("{timestamp}\t::{}\t{}", entry.origin, entry.message),
        });
    }
    lines
}

/// Read HISTORY through an open MeasurementSet and format CASA's `listhistory` lines.
///
/// # Errors
/// Returns an error if MAIN or HISTORY is missing or unreadable.
pub fn list_tool_history(
    ms: &MeasurementSet,
    include_debug: bool,
) -> MsResult<Vec<ToolHistoryLine>> {
    let entries = read_tool_history(ms.main_table(), false)?;
    Ok(format_tool_history_lines(&entries, include_debug))
}

/// Resolve the linked HISTORY of an already verified plain MAIN.
pub fn plain_history_path(main: &Table) -> MsResult<PathBuf> {
    let path = main.path().ok_or_else(|| {
        MsError::InvalidInput("HISTORY requires a persisted MeasurementSet".into())
    })?;
    let id = SubtableId::History;
    strict_subtable_path(main, path, id)?.ok_or_else(|| MsError::MissingSubtable(id.name().into()))
}

fn history_paths(main: &Table, main_is_plain: bool) -> MsResult<Vec<PathBuf>> {
    if main_is_plain {
        return plain_history_path(main).map(|path| vec![path]);
    }
    MeasurementSet::linked_subtable_paths_strict(main, SubtableId::History)
}

/// Append MS tool messages in one write to the linked HISTORY table.
/// An empty message produces a record only when a CLI command was supplied.
///
/// If HISTORY is absent at a plain MS, create and link the standard table
/// together with the first messages.
/// Supply any write locks already held by this attachment, by canonical path.
///
/// # Errors
/// MAIN or HISTORY is missing, unreadable, read-only, has invalid metadata,
/// or cannot be locked for the requested update.
pub fn append_tool_history(
    main: &Table,
    main_is_plain: bool,
    messages: &[String],
    cli_command: &str,
    origin: &str,
    application: &str,
    held_locks: &mut BTreeMap<PathBuf, TableWriteLock>,
) -> MsResult<()> {
    require_measurement_set(main)?;
    let path = main.path().ok_or_else(|| {
        MsError::InvalidInput("HISTORY requires a persisted MeasurementSet".into())
    })?;
    OpenOptions::new()
        .write(true)
        .open(path.join("table.dat"))
        .map_err(|error| {
            MsError::InvalidInput(format!("cannot update {}: {error}", path.display()))
        })?;
    let history = match history_path(main, main_is_plain)? {
        Some(history) => history,
        None => with_history_write_lock(path, held_locks, create_history)?,
    };
    with_history_write_lock(&history, held_locks, |table, lock| {
        let rows = history_rows(&table, messages, cli_command, origin, application)?;
        if rows.is_empty() {
            return Ok(());
        }
        let mut edit = table.prepare_record_append(&rows, lock)?;
        if let Err(error) = edit.publish().and_then(|()| edit.synchronize()) {
            edit.restore()?;
            return Err(error.into());
        }
        Ok(())
    })
}

fn with_history_write_lock<T>(
    path: &Path,
    held_locks: &mut BTreeMap<PathBuf, TableWriteLock>,
    write: impl FnOnce(Table, &mut TableWriteLock) -> MsResult<T>,
) -> MsResult<T> {
    if !held_locks.is_empty() {
        let canonical = path
            .canonicalize()
            .map_err(|error| MsError::InvalidInput(format!("{}: {error}", path.display())))?;
        if let Some(lock) = held_locks.get_mut(&canonical) {
            if !lock.matches_table_path(&canonical) {
                return Err(MsError::InvalidInput(format!(
                    "Original table or its retained write lock was replaced at {}",
                    canonical.display()
                )));
            }
            let table = lock.open_table(TableOptions::new(&canonical))?;
            return write(table, lock);
        }
    }
    let mut lock = TableWriteLock::acquire_to_reread(path, 0)?;
    let table = lock.open_table(TableOptions::new(path))?;
    let result = write(table, &mut lock);
    let released = lock.release();
    let value = result?;
    released?;
    Ok(value)
}

fn history_path(main: &Table, main_is_plain: bool) -> MsResult<Option<PathBuf>> {
    match history_paths(main, main_is_plain) {
        Ok(mut parts) if parts.len() == 1 => Ok(parts.pop()),
        Ok(_) => Err(MsError::InvalidInput(
            "rows cannot be appended to a concatenated HISTORY table".into(),
        )),
        Err(MsError::MissingSubtable(_)) => Ok(None),
        Err(error) => Err(error),
    }
}

fn create_history(mut main: Table, lock: &mut TableWriteLock) -> MsResult<PathBuf> {
    require_measurement_set(&main)?;
    let path = main
        .path()
        .ok_or_else(|| MsError::InvalidInput("HISTORY requires a persisted MeasurementSet".into()))?
        .to_path_buf();
    if !matches!(
        Table::immediate_part_names(&path, &path)?,
        TablePartNames::Plain(_)
    ) {
        return Err(MsError::InvalidInput(
            "HISTORY is missing from the source of this MeasurementSet view".into(),
        ));
    }
    if let Some(history) = history_path(&main, true)? {
        // Another writer may have created HISTORY while MAIN was being locked.
        return Ok(history);
    }
    let name = SubtableId::History.name();
    let history_path = path.join(name);
    let columns = schema::required_columns_in_casacore_order(SubtableId::History);
    let schema = build_table_schema(&columns)?;
    match fs::create_dir(&history_path) {
        Ok(()) => {
            let mut history = Table::with_schema(schema);
            apply_column_metadata(&mut history, &columns);
            history.save(measurement_set_table_options(&history_path))?;
        }
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            let existing = Table::open(TableOptions::new(&history_path))?;
            let matches_schema = existing.schema().is_some_and(|actual| {
                schema.columns().iter().all(|required| {
                    actual.column(required.name()).is_some_and(|column| {
                        column.column_type() == required.column_type()
                            && column.data_type() == required.data_type()
                    })
                })
            });
            if !matches_schema || TableMeasDesc::reconstruct(&existing, "TIME").is_none() {
                return Err(MsError::InvalidInput(format!(
                    "cannot link incompatible table {} as HISTORY",
                    history_path.display()
                )));
            }
        }
        Err(error) => {
            return Err(MsError::InvalidInput(format!(
                "cannot create {}: {error}",
                history_path.display()
            )));
        }
    }
    // Publish the link before any messages are appended, so a failed link
    // update can be retried without duplicating messages.
    lock.record_write();
    main.keywords_mut()
        .upsert(name, Value::table_ref(format!("././{name}")));
    main.save_keywords_atomically(&path)?;
    Ok(history_path)
}

fn require_measurement_set(main: &Table) -> MsResult<()> {
    let compatible = match main.keywords().get("MS_VERSION") {
        Some(Value::Scalar(ScalarValue::Float32(version))) => *version == 2.0,
        Some(Value::Scalar(ScalarValue::Float64(version))) => *version == 2.0,
        _ => false,
    };
    if !compatible || main.schema().is_none() {
        return Err(MsError::InvalidInput(
            "HISTORY requires a MeasurementSet v2 MAIN".into(),
        ));
    }
    if let Some(issue) =
        crate::validate::validate_columns(main, "MAIN", schema::main_table::REQUIRED_COLUMNS)
            .into_iter()
            .next()
    {
        return Err(MsError::InvalidInput(issue.to_string()));
    }
    Ok(())
}

/// Build HISTORY records from the supplied messages, origin, application and command text.
pub fn history_rows(
    table: &Table,
    messages: &[String],
    cli_command: &str,
    origin: &str,
    application: &str,
) -> MsResult<Vec<RecordValue>> {
    let mut messages = messages
        .iter()
        .filter(|message| !message.is_empty() || !cli_command.is_empty())
        .peekable();
    if messages.peek().is_none() {
        return Ok(Vec::new());
    }
    let reference = TableMeasDesc::reconstruct(table, "TIME")
        .and_then(|measure| match measure.ref_desc() {
            MeasRefDesc::Fixed { refer } => Some(refer.clone()),
            _ => None,
        })
        .ok_or_else(|| MsError::InvalidInput("HISTORY.TIME has no fixed epoch reference".into()))?
        .parse::<EpochRef>()?;
    let mut frame = MeasFrame::new();
    if reference != EpochRef::UTC {
        frame = frame.with_measures(open_measures_runtime()?);
    }
    let unit_descriptor = TableQuantumDesc::reconstruct(table, "TIME");
    let unit = unit_descriptor
        .as_ref()
        .and_then(|descriptor| descriptor.units().first())
        .map_or("s", String::as_str);
    let days_to_units = if unit == "s" {
        86_400.0
    } else {
        Unit::new(unit)
            .and_then(|units| Quantity::new(1.0, "d")?.get_value_in(&units))
            .map_err(|error| MsError::InvalidInput(format!("HISTORY.TIME units: {error}")))?
    };
    let origin = if origin.is_empty() {
        "MSHistoryHandler::addMessage()"
    } else {
        origin
    };
    messages
        .map(|message| {
            let unix_seconds = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_err(|error| MsError::InvalidInput(error.to_string()))?
                .as_secs_f64();
            let epoch = MEpoch::from_mjd_seconds(unix_seconds + 40_587.0 * 86_400.0, EpochRef::UTC)
                .convert_to(reference, &frame)?;
            let text = |value: &str| Value::Scalar(ScalarValue::String(value.to_owned()));
            let vector =
                |value: &str| Value::Array(ArrayValue::from_string_vec(vec![value.into()]));
            Ok(RecordValue::new(vec![
                RecordField::new("APPLICATION", text(application)),
                RecordField::new("APP_PARAMS", vector("")),
                RecordField::new("CLI_COMMAND", vector(cli_command)),
                RecordField::new("MESSAGE", text(message)),
                RecordField::new("OBSERVATION_ID", Value::Scalar(ScalarValue::Int32(-1))),
                RecordField::new("ORIGIN", text(origin)),
                RecordField::new("PRIORITY", text("INFO")),
                RecordField::new(
                    "TIME",
                    Value::Scalar(ScalarValue::Float64(epoch.value().as_mjd() * days_to_units)),
                ),
            ]))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn format_tool_history_lines_handles_empty_and_priorities() {
        let empty = format_tool_history_lines(&[], false);
        assert_eq!(empty.len(), 1);
        assert_eq!(empty[0].message, "The HISTORY table is empty");

        let entries = vec![
            ToolHistoryEntry {
                time: 4_800_000_000.0,
                priority: "INFO".into(),
                origin: "ms".into(),
                message: "hello".into(),
            },
            ToolHistoryEntry {
                time: 4_800_000_001.0,
                priority: "DEBUGGING".into(),
                origin: "ms".into(),
                message: "hidden".into(),
            },
            ToolHistoryEntry {
                time: 4_800_000_002.0,
                priority: "WARN".into(),
                origin: "ms".into(),
                message: "careful".into(),
            },
        ];
        let without_debug = format_tool_history_lines(&entries, false);
        assert_eq!(without_debug.len(), 3);
        assert_eq!(without_debug[0].message, "History table entries: 3");
        assert_eq!(without_debug[1].level, ToolHistoryLogLevel::Info);
        assert_eq!(without_debug[2].level, ToolHistoryLogLevel::Warning);

        let with_debug = format_tool_history_lines(&entries, true);
        assert_eq!(with_debug.len(), 4);
        assert_eq!(with_debug[2].level, ToolHistoryLogLevel::Debug);
    }
}
