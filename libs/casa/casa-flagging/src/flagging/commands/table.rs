// SPDX-License-Identifier: LGPL-3.0-or-later
//! Read, update, clear, and write `FLAG_CMD` subtables and command text files.

use std::fs;
use std::path::Path;

use casa_core::{RecordValue, ScalarValue, Value};
use casa_ms::{SubtableId, measurement_set_table_options, open_staged_subtable_for_write};
use casa_tables::{Table, TableError, TableOptions, TableWriteLock};

use super::parser::parse_command_assignments;
use super::{FlagCmdEntry, FlagCmdParam};
use crate::flagging::FlaggingError;

/// Read commands from `ms_path/FLAG_CMD`.
pub fn read_flag_cmd_table(
    ms_path: &Path,
    tablerows: &[usize],
    use_applied: bool,
    reasons: &[String],
) -> Result<Vec<FlagCmdEntry>, FlaggingError> {
    let path = ms_path.join(SubtableId::FlagCmd.name());
    let fail = |source: TableError| FlaggingError::MutateFlags {
        path: path.display().to_string(),
        reason: format!("read FLAG_CMD: {source}"),
    };
    let table = Table::open(TableOptions::new(&path)).map_err(fail)?;
    let nrows = table.row_count();
    if nrows == 0 {
        return Ok(Vec::new());
    }

    let selected: Option<Vec<usize>> = if tablerows.is_empty() {
        None
    } else {
        let rows: Vec<usize> = tablerows.iter().copied().filter(|&r| r < nrows).collect();
        if rows.is_empty() {
            return Ok(Vec::new());
        }
        Some(rows)
    };
    let rows_slice = selected.as_deref();
    let times = read_f64_col(&table, "TIME", &path, rows_slice)?;
    let intervals = read_f64_col(&table, "INTERVAL", &path, rows_slice)?;
    let types = read_string_col(&table, "TYPE", &path, rows_slice)?;
    let col_reasons = read_string_col(&table, "REASON", &path, rows_slice)?;
    let levels = read_i32_col(&table, "LEVEL", &path, rows_slice)?;
    let severities = read_i32_col(&table, "SEVERITY", &path, rows_slice)?;
    let applied_col = read_bool_col(&table, "APPLIED", &path, rows_slice)?;
    let commands = read_string_col(&table, "COMMAND", &path, rows_slice)?;

    let mut entries = Vec::new();
    let count = times.len();
    for slot in 0..count {
        let row = rows_slice.map_or(slot, |rows| rows[slot]);
        if !use_applied && applied_col[slot] {
            continue;
        }
        let reason = col_reasons[slot].clone();
        if !reasons.is_empty() && !reasons.iter().any(|r| r == &reason) {
            continue;
        }
        let command = commands[slot].clone();
        if command.trim().is_empty() {
            tracing::warn!("Ignoring empty COMMAND string at FLAG_CMD row {row}");
            continue;
        }
        let params = parse_command_assignments(&command)?;
        let mode = match params.get("mode") {
            Some(FlagCmdParam::String(m)) => m.clone(),
            _ => String::new(),
        };
        let antenna = match params.get("antenna") {
            Some(FlagCmdParam::String(a)) => a.clone(),
            _ => String::new(),
        };
        let timerange = match params.get("timerange") {
            Some(FlagCmdParam::String(t)) => t.clone(),
            _ => String::new(),
        };
        let id = match params.get("id") {
            Some(FlagCmdParam::String(i)) => i.clone(),
            _ => row.to_string(),
        };
        let cmd_type = if types[slot].eq_ignore_ascii_case("UNFLAG") {
            "UNFLAG".to_owned()
        } else {
            "FLAG".to_owned()
        };
        entries.push(FlagCmdEntry {
            row_index: row,
            id,
            mode,
            antenna,
            timerange,
            time: times[slot],
            interval: intervals[slot],
            cmd_type,
            reason,
            level: levels[slot],
            severity: severities[slot],
            applied: applied_col[slot],
            command,
            params,
        });
    }
    Ok(entries)
}

/// Remove rows (or all rows when `rowlist` is empty) from `ms_path/FLAG_CMD`.
pub fn clear_flag_cmd_table(ms_path: &Path, rowlist: &[usize]) -> Result<(), FlaggingError> {
    let path = ms_path.join(SubtableId::FlagCmd.name());
    let fail = |source: TableError| FlaggingError::MutateFlags {
        path: path.display().to_string(),
        reason: format!("clear FLAG_CMD: {source}"),
    };
    {
        let probe = Table::open(TableOptions::new(&path)).map_err(fail)?;
        if probe.row_count() == 0 {
            return Ok(());
        }
    }
    let mut lock = TableWriteLock::acquire_to_reread(&path, 0).map_err(fail)?;
    let res = (|| {
        let mut table = lock.open_table(TableOptions::new(&path))?;
        let nrows = table.row_count();
        if nrows == 0 {
            return Ok(());
        }
        let mut indices: Vec<usize> = if rowlist.is_empty() {
            (0..nrows).collect()
        } else {
            rowlist.iter().copied().filter(|&r| r < nrows).collect()
        };
        indices.sort_unstable();
        indices.dedup();
        if indices.is_empty() {
            return Ok(());
        }
        table.remove_rows(&indices)?;
        lock.record_write();
        table
            .prepare_write()
            .using_write_lock(Some(&lock))
            .save(measurement_set_table_options(&path))?;
        Ok(())
    })();
    let released = lock.release();
    res.map_err(fail)?;
    released.map_err(fail)?;
    Ok(())
}

/// Update `APPLIED` column on `rows` of `ms_path/FLAG_CMD`.
pub fn update_flag_cmd_applied(
    ms_path: &Path,
    rows: &[usize],
    applied: bool,
) -> Result<(), FlaggingError> {
    if rows.is_empty() {
        return Ok(());
    }
    let path = ms_path.join(SubtableId::FlagCmd.name());
    let fail = |source: TableError| FlaggingError::MutateFlags {
        path: path.display().to_string(),
        reason: format!("update FLAG_CMD APPLIED: {source}"),
    };
    let mut lock = TableWriteLock::acquire_to_reread(&path, 0).map_err(fail)?;
    let res = (|| {
        let mut table = lock.open_table(TableOptions::new(&path))?;
        let nrows = table.row_count();
        let mut valid_rows: Vec<usize> = rows.iter().copied().filter(|&row| row < nrows).collect();
        valid_rows.sort_unstable();
        valid_rows.dedup();
        if valid_rows.is_empty() {
            return Ok(());
        }
        let current = table
            .column_accessor("APPLIED")?
            .scalar_cells_owned_for_rows(&valid_rows)?;
        let changed_rows: Vec<usize> = valid_rows
            .into_iter()
            .zip(current)
            .filter_map(|(row, value)| {
                (!matches!(value, Some(ScalarValue::Bool(v)) if v == applied)).then_some(row)
            })
            .collect();
        if changed_rows.is_empty() {
            return Ok(());
        }
        {
            let mut writer = table.row_accessor_mut().prepare(&["APPLIED"])?;
            let slot = writer.column_index("APPLIED").expect("APPLIED column");
            for &row in &changed_rows {
                writer.seek(row)?;
                writer.set_value_at(slot, Value::Scalar(ScalarValue::Bool(applied)))?;
            }
            writer.flush()?;
        }
        lock.record_write();
        table
            .prepare_patch()?
            .using_write_lock(Some(&lock))
            .save_selected_rows(&["APPLIED"], &changed_rows)?;
        Ok(())
    })();
    let released = lock.release();
    res.map_err(fail)?;
    released.map_err(fail)?;
    Ok(())
}

/// Append parsed [`FlagCmdEntry`] items to `ms_path/FLAG_CMD`.
pub fn write_flag_cmd_table(
    ms_path: &Path,
    entries: &[FlagCmdEntry],
    applied: bool,
) -> Result<(), FlaggingError> {
    if entries.is_empty() {
        return Ok(());
    }
    let path = ms_path.join(SubtableId::FlagCmd.name());
    let fail = |source: TableError| FlaggingError::MutateFlags {
        path: path.display().to_string(),
        reason: format!("write FLAG_CMD: {source}"),
    };
    let table = open_staged_subtable_for_write(&path).map_err(fail)?;
    let records: Vec<RecordValue> = entries
        .iter()
        .map(|entry| {
            let mut row = RecordValue::default();
            for (name, value) in [
                ("APPLIED", ScalarValue::Bool(applied)),
                ("COMMAND", ScalarValue::String(entry.command.clone())),
                ("REASON", ScalarValue::String(entry.reason.clone())),
                ("INTERVAL", ScalarValue::Float64(entry.interval)),
                ("TIME", ScalarValue::Float64(entry.time)),
                ("LEVEL", ScalarValue::Int32(entry.level)),
                ("SEVERITY", ScalarValue::Int32(entry.severity)),
                ("TYPE", ScalarValue::String(entry.cmd_type.clone())),
            ] {
                row.upsert(name, Value::Scalar(value));
            }
            row
        })
        .collect();
    table.append_records_and_close(&records).map_err(fail)
}

/// Write flag commands to a text file (respecting `overwrite`).
pub fn write_flag_cmd_file(
    path: &Path,
    entries: &[FlagCmdEntry],
    overwrite: bool,
) -> Result<(), FlaggingError> {
    if !overwrite && path.exists() {
        return Err(FlaggingError::InvalidFlagCmd(format!(
            "You have set overwrite to False. Remove {} before saving the flag commands",
            path.display()
        )));
    }
    let mut text = String::new();
    for entry in entries {
        text.push_str(entry.command.trim());
        if !entry.reason.is_empty() && !entry.command.contains("reason=") {
            text.push_str(&format!(" reason='{}'", entry.reason));
        }
        text.push('\n');
    }
    fs::write(path, text).map_err(|error| FlaggingError::MutateFlags {
        path: path.display().to_string(),
        reason: format!("write flag commands file: {error}"),
    })
}

fn read_scalar_cells(
    table: &Table,
    name: &str,
    path: &Path,
    rows: Option<&[usize]>,
) -> Result<Vec<Option<ScalarValue>>, FlaggingError> {
    table
        .column_accessor(name)
        .and_then(|c| match rows {
            Some(rows) => c.scalar_cells_owned_for_rows(rows),
            None => c.scalar_cells_owned(),
        })
        .map_err(|source| FlaggingError::MutateFlags {
            path: path.display().to_string(),
            reason: format!("read FLAG_CMD.{name}: {source}"),
        })
}

fn read_f64_col(
    table: &Table,
    name: &str,
    path: &Path,
    rows: Option<&[usize]>,
) -> Result<Vec<f64>, FlaggingError> {
    read_scalar_cells(table, name, path, rows)?
        .into_iter()
        .map(|cell| match cell {
            Some(ScalarValue::Float64(v)) => Ok(v),
            Some(ScalarValue::Float32(v)) => Ok(f64::from(v)),
            _ => Ok(0.0),
        })
        .collect()
}

fn read_i32_col(
    table: &Table,
    name: &str,
    path: &Path,
    rows: Option<&[usize]>,
) -> Result<Vec<i32>, FlaggingError> {
    read_scalar_cells(table, name, path, rows)?
        .into_iter()
        .map(|cell| match cell {
            Some(ScalarValue::Int32(v)) => Ok(v),
            _ => Ok(0),
        })
        .collect()
}

fn read_bool_col(
    table: &Table,
    name: &str,
    path: &Path,
    rows: Option<&[usize]>,
) -> Result<Vec<bool>, FlaggingError> {
    read_scalar_cells(table, name, path, rows)?
        .into_iter()
        .map(|cell| match cell {
            Some(ScalarValue::Bool(v)) => Ok(v),
            _ => Ok(false),
        })
        .collect()
}

fn read_string_col(
    table: &Table,
    name: &str,
    path: &Path,
    rows: Option<&[usize]>,
) -> Result<Vec<String>, FlaggingError> {
    read_scalar_cells(table, name, path, rows)?
        .into_iter()
        .map(|cell| match cell {
            Some(ScalarValue::String(v)) => Ok(v),
            _ => Ok(String::new()),
        })
        .collect()
}
