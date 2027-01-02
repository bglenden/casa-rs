// SPDX-License-Identifier: LGPL-3.0-or-later
//! Read, update, clear, and write `FLAG_CMD` subtables and command text files.

use std::collections::HashSet;
use std::fs::OpenOptions;
use std::io::{ErrorKind, Write};
use std::path::Path;

use casa_core::{RecordValue, ScalarValue, Value};
use casa_ms::{SubtableId, measurement_set_table_options, open_staged_subtable_for_write};
use casa_tables::{Table, TableError, TableOptions, TableWriteLock};
use tempfile::NamedTempFile;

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
        let mut seen = HashSet::with_capacity(tablerows.len());
        let rows: Vec<usize> = tablerows
            .iter()
            .copied()
            .filter(|&r| r < nrows && seen.insert(r))
            .collect();
        if rows.is_empty() {
            return Ok(Vec::new());
        }
        Some(rows)
    };
    let rows_slice = selected.as_deref();
    let expected_len = rows_slice.map_or(nrows, <[usize]>::len);
    let times = read_f64_col(&table, "TIME", &path, rows_slice, expected_len)?;
    let intervals = read_f64_col(&table, "INTERVAL", &path, rows_slice, expected_len)?;
    let types = read_string_col(&table, "TYPE", &path, rows_slice, expected_len)?;
    let col_reasons = read_string_col(&table, "REASON", &path, rows_slice, expected_len)?;
    let levels = read_i32_col(&table, "LEVEL", &path, rows_slice, expected_len)?;
    let severities = read_i32_col(&table, "SEVERITY", &path, rows_slice, expected_len)?;
    let applied_col = read_bool_col(&table, "APPLIED", &path, rows_slice, expected_len)?;
    let commands = read_string_col(&table, "COMMAND", &path, rows_slice, expected_len)?;

    let mut entries = Vec::new();
    for slot in 0..expected_len {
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
            Some(FlagCmdParam::String(m)) if m == "manualflag" => "manual".to_owned(),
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
            Some(FlagCmdParam::Int(i)) => i.to_string(),
            _ => row.to_string(),
        };
        let type_str = types[slot].trim();
        let cmd_type = if type_str.eq_ignore_ascii_case("UNFLAG")
            || (type_str.is_empty()
                && matches!(params.get("unflag"), Some(FlagCmdParam::Bool(true))))
        {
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
    let res: Result<(), FlaggingError> = (|| {
        let mut table = lock.open_table(TableOptions::new(&path)).map_err(fail)?;
        let nrows = table.row_count();
        let mut valid_rows: Vec<usize> = rows.iter().copied().filter(|&row| row < nrows).collect();
        valid_rows.sort_unstable();
        valid_rows.dedup();
        if valid_rows.is_empty() {
            return Ok(());
        }
        let current = table
            .column_accessor("APPLIED")
            .and_then(|c| c.scalar_cells_owned_for_rows(&valid_rows))
            .map_err(fail)?;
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
            let mut writer = table
                .row_accessor_mut()
                .prepare(&["APPLIED"])
                .map_err(fail)?;
            let slot =
                writer
                    .column_index("APPLIED")
                    .ok_or_else(|| FlaggingError::MutateFlags {
                        path: path.display().to_string(),
                        reason: "FLAG_CMD table is missing APPLIED column".to_owned(),
                    })?;
            for &row in &changed_rows {
                writer.seek(row).map_err(fail)?;
                writer
                    .set_value_at(slot, Value::Scalar(ScalarValue::Bool(applied)))
                    .map_err(fail)?;
            }
            writer.flush().map_err(fail)?;
        }
        lock.record_write();
        table
            .prepare_patch()
            .map_err(fail)?
            .using_write_lock(Some(&lock))
            .save_selected_rows(&["APPLIED"], &changed_rows)
            .map_err(fail)?;
        Ok(())
    })();
    let released = lock.release();
    res?;
    released.map_err(fail)?;
    Ok(())
}

/// Append parsed [`FlagCmdEntry`] items to `ms_path/FLAG_CMD`.
pub fn write_flag_cmd_table(
    ms_path: &Path,
    entries: &[FlagCmdEntry],
    applied: bool,
) -> Result<(), FlaggingError> {
    let records: Vec<RecordValue> = entries
        .iter()
        .filter(|entry| {
            let is_summary = entry.mode.eq_ignore_ascii_case("summary")
                || matches!(
                    entry.params.get("mode"),
                    Some(FlagCmdParam::String(m)) if m.eq_ignore_ascii_case("summary")
                );
            if is_summary {
                tracing::warn!(
                    "Commands with mode='summary' are not allowed in the FLAG_CMD table"
                );
            }
            !is_summary
        })
        .map(|entry| {
            let mut row = RecordValue::default();
            let time = if entry.time.is_finite() {
                entry.time
            } else {
                0.0
            };
            let interval = if entry.interval.is_finite() {
                entry.interval
            } else {
                0.0
            };
            for (name, value) in [
                ("APPLIED", ScalarValue::Bool(applied)),
                ("COMMAND", ScalarValue::String(entry.command.clone())),
                ("REASON", ScalarValue::String(entry.reason.clone())),
                ("INTERVAL", ScalarValue::Float64(interval)),
                ("TIME", ScalarValue::Float64(time)),
                ("LEVEL", ScalarValue::Int32(entry.level)),
                ("SEVERITY", ScalarValue::Int32(entry.severity)),
                ("TYPE", ScalarValue::String(entry.cmd_type.clone())),
            ] {
                row.upsert(name, Value::Scalar(value));
            }
            row
        })
        .collect();
    if records.is_empty() {
        return Ok(());
    }
    let path = ms_path.join(SubtableId::FlagCmd.name());
    let fail = |source: TableError| FlaggingError::MutateFlags {
        path: path.display().to_string(),
        reason: format!("write FLAG_CMD: {source}"),
    };
    let table = open_staged_subtable_for_write(&path).map_err(fail)?;
    table.append_records_and_close(&records).map_err(fail)
}

/// Write flag commands to a text file (respecting `overwrite`).
pub fn write_flag_cmd_file(
    path: &Path,
    entries: &[FlagCmdEntry],
    overwrite: bool,
) -> Result<(), FlaggingError> {
    let mut text = String::new();
    for entry in entries {
        let cmd = entry.command.trim();
        if cmd.contains('\n') || cmd.contains('\r') || cmd.contains('\0') {
            return Err(FlaggingError::InvalidFlagCmd(
                "Flag command contains embedded newline or NUL character".to_owned(),
            ));
        }
        if entry.reason.contains('\n') || entry.reason.contains('\r') || entry.reason.contains('\0')
        {
            return Err(FlaggingError::InvalidFlagCmd(
                "Flag command reason contains embedded newline or NUL character".to_owned(),
            ));
        }
        text.push_str(cmd);
        if !entry.reason.is_empty() && !entry.params.contains_key("reason") {
            let quoted = quote_reason(&entry.reason);
            if !cmd.is_empty() {
                text.push(' ');
            }
            text.push_str("reason=");
            text.push_str(&quoted);
        }
        text.push('\n');
    }

    if !overwrite {
        let mut file = match OpenOptions::new().write(true).create_new(true).open(path) {
            Ok(file) => file,
            Err(err) if err.kind() == ErrorKind::AlreadyExists => {
                return Err(FlaggingError::InvalidFlagCmd(format!(
                    "You have set overwrite to False. Remove {} before saving the flag commands",
                    path.display()
                )));
            }
            Err(error) => {
                return Err(FlaggingError::MutateFlags {
                    path: path.display().to_string(),
                    reason: format!("write flag commands file: {error}"),
                });
            }
        };
        file.write_all(text.as_bytes())
            .and_then(|()| file.sync_all())
            .map_err(|error| FlaggingError::MutateFlags {
                path: path.display().to_string(),
                reason: format!("write flag commands file: {error}"),
            })
    } else {
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        let mut tmp =
            NamedTempFile::new_in(parent).map_err(|error| FlaggingError::MutateFlags {
                path: path.display().to_string(),
                reason: format!("write flag commands file: {error}"),
            })?;
        tmp.write_all(text.as_bytes())
            .and_then(|()| tmp.as_file().sync_all())
            .map_err(|error| FlaggingError::MutateFlags {
                path: path.display().to_string(),
                reason: format!("write flag commands file: {error}"),
            })?;
        tmp.persist(path)
            .map_err(|error| FlaggingError::MutateFlags {
                path: path.display().to_string(),
                reason: format!("write flag commands file: {}", error.error),
            })?;
        Ok(())
    }
}

fn quote_reason(reason: &str) -> String {
    if !reason.contains('\'') {
        format!("'{reason}'")
    } else if !reason.contains('"') {
        format!("\"{reason}\"")
    } else {
        let escaped = reason.replace('\\', "\\\\").replace('\'', "\\'");
        format!("'{escaped}'")
    }
}

fn read_scalar_cells(
    table: &Table,
    name: &str,
    path: &Path,
    rows: Option<&[usize]>,
    expected_len: usize,
) -> Result<Vec<Option<ScalarValue>>, FlaggingError> {
    let cells = table
        .column_accessor(name)
        .and_then(|c| match rows {
            Some(rows) => c.scalar_cells_owned_for_rows(rows),
            None => c.scalar_cells_owned(),
        })
        .map_err(|source| FlaggingError::MutateFlags {
            path: path.display().to_string(),
            reason: format!("read FLAG_CMD.{name}: {source}"),
        })?;
    if cells.len() != expected_len {
        return Err(FlaggingError::MutateFlags {
            path: path.display().to_string(),
            reason: format!(
                "FLAG_CMD.{name} returned {} rows, expected {expected_len}",
                cells.len()
            ),
        });
    }
    Ok(cells)
}

fn read_f64_col(
    table: &Table,
    name: &str,
    path: &Path,
    rows: Option<&[usize]>,
    expected_len: usize,
) -> Result<Vec<f64>, FlaggingError> {
    read_scalar_cells(table, name, path, rows, expected_len)?
        .into_iter()
        .map(|cell| match cell {
            Some(ScalarValue::Float64(v)) => Ok(v),
            Some(ScalarValue::Float32(v)) => Ok(f64::from(v)),
            None => Ok(0.0),
            Some(other) => Err(FlaggingError::MutateFlags {
                path: path.display().to_string(),
                reason: format!("FLAG_CMD.{name} unexpected cell type {other:?}"),
            }),
        })
        .collect()
}

fn read_i32_col(
    table: &Table,
    name: &str,
    path: &Path,
    rows: Option<&[usize]>,
    expected_len: usize,
) -> Result<Vec<i32>, FlaggingError> {
    read_scalar_cells(table, name, path, rows, expected_len)?
        .into_iter()
        .map(|cell| match cell {
            Some(ScalarValue::Int32(v)) => Ok(v),
            None => Ok(0),
            Some(other) => Err(FlaggingError::MutateFlags {
                path: path.display().to_string(),
                reason: format!("FLAG_CMD.{name} unexpected cell type {other:?}"),
            }),
        })
        .collect()
}

fn read_bool_col(
    table: &Table,
    name: &str,
    path: &Path,
    rows: Option<&[usize]>,
    expected_len: usize,
) -> Result<Vec<bool>, FlaggingError> {
    read_scalar_cells(table, name, path, rows, expected_len)?
        .into_iter()
        .map(|cell| match cell {
            Some(ScalarValue::Bool(v)) => Ok(v),
            None => Ok(false),
            Some(other) => Err(FlaggingError::MutateFlags {
                path: path.display().to_string(),
                reason: format!("FLAG_CMD.{name} unexpected cell type {other:?}"),
            }),
        })
        .collect()
}

fn read_string_col(
    table: &Table,
    name: &str,
    path: &Path,
    rows: Option<&[usize]>,
    expected_len: usize,
) -> Result<Vec<String>, FlaggingError> {
    read_scalar_cells(table, name, path, rows, expected_len)?
        .into_iter()
        .map(|cell| match cell {
            Some(ScalarValue::String(v)) => Ok(v),
            None => Ok(String::new()),
            Some(other) => Err(FlaggingError::MutateFlags {
                path: path.display().to_string(),
                reason: format!("FLAG_CMD.{name} unexpected cell type {other:?}"),
            }),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::fs;

    use super::*;
    use crate::flagging::commands::FlagCmdListInput;
    use crate::flagging::commands::parser::{parse_flag_cmd_list, parse_single_command_line};
    use tempfile::tempdir;

    #[test]
    fn write_flag_cmd_file_rejects_newline_injection_and_quotes_apostrophes() {
        let dir = tempdir().unwrap();
        let out = dir.path().join("cmds.txt");

        let mut injected = parse_single_command_line(0, "spw='0'", 0.0, 0.0).unwrap();
        injected.reason = "ok\nmode='manual' antenna=''".to_owned();
        let err = write_flag_cmd_file(&out, &[injected], false).unwrap_err();
        assert!(matches!(err, FlaggingError::InvalidFlagCmd(_)), "{err:?}");
        assert!(!out.exists());

        let mut quoted = parse_single_command_line(0, "id='reason=1' spw='0'", 0.0, 0.0).unwrap();
        quoted.reason = "antenna's bad".to_owned();
        write_flag_cmd_file(&out, &[quoted], false).unwrap();
        let written = fs::read_to_string(&out).unwrap();
        assert!(written.contains("reason=\"antenna's bad\""), "{written}");

        let reparsed = parse_flag_cmd_list(
            &FlagCmdListInput::File(out.clone()),
            0.0,
            0.0,
            &[],
            [0.0, 0.0],
        )
        .unwrap();
        assert_eq!(reparsed.len(), 1);
        assert_eq!(reparsed[0].reason, "antenna's bad");
        assert_eq!(reparsed[0].id, "reason=1");

        // overwrite=false atomically rejects existing file without clobbering.
        let dummy = FlagCmdEntry {
            row_index: 0,
            id: "0".into(),
            mode: "manual".into(),
            antenna: String::new(),
            timerange: String::new(),
            time: 0.0,
            interval: 0.0,
            cmd_type: "FLAG".into(),
            reason: String::new(),
            level: 0,
            severity: 0,
            applied: false,
            command: "scan='9'".into(),
            params: BTreeMap::new(),
        };
        assert!(write_flag_cmd_file(&out, std::slice::from_ref(&dummy), false).is_err());
        assert_eq!(fs::read_to_string(&out).unwrap(), written);

        // overwrite=true replaces atomically.
        write_flag_cmd_file(&out, &[dummy], true).unwrap();
        assert_eq!(fs::read_to_string(&out).unwrap(), "scan='9'\n");
    }
}
