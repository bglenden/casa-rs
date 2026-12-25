// SPDX-License-Identifier: LGPL-3.0-or-later
//! The `table` tool's structural writes, as CASA 6.7.6.14's `tb` does them
//! (`tools/casa-compat/table_tool_oracle.py`, scenario `rows_columns`):
//! `renamecol` and `removecols` change `table.dat` in place (rebuilding any
//! shared `StandardStMan` or `StManAipsIO` group from its surviving columns)
//! and delete the files of a storage manager left with no column
//! (`Table::rename_column_in_place`, `Table::remove_columns_preserving_managers`);
//! `addrows` and `removerows` preserve the existing manager bindings on disk.
//! As in casacore, only managers that support row removal admit `removerows`.
//!
//! Departures from CASA 6.7.6.14, recorded in `docs/CASA (C++) bugs.md`:
//! `addrows` of a negative count removes rows there (the count wraps); here
//! it is refused.

use casa_core::{RecordField, RecordValue, Value};
use casa_tables::{ColumnAddition, ColumnSchema, ColumnType, Table, TableOptions};

use super::keyword_value::Incoming;
use super::new_column::parse;
use super::state::{Fail, State};
use super::write::{Persist, Target};
use crate::convert::value::CasaValue;
use crate::tools::LogLine;

type Reply = Result<CasaValue, Fail>;

/// A refusal in casacore's `Invalid Table operation` wording.
fn invalid(message: String) -> Fail {
    Fail::Runtime(format!("Invalid Table operation: {message}"))
}

/// The options that write `table` in full as it is laid out, or the refusal
/// of a layout casa-tables cannot rewrite without changing it.
pub(super) fn whole_table(table: &Table, what: &str) -> Result<TableOptions, Fail> {
    table.single_rewrite_options()?.ok_or_else(|| {
        Fail::Unsupported(format!(
            "table.{what} of a table that is not one StManAipsIO group (or one StandardStMan \
             group) is not yet implemented in casa-rs: casa-tables cannot change the rows or \
             columns of other storage managers in place (#1028)"
        ))
    })
}

/// The Python table tool materializes an empty record for each new record
/// cell. Variable arrays remain undefined until their first write.
fn tool_initial_value(column: &ColumnSchema) -> Option<Value> {
    match column.column_type() {
        ColumnType::Record => Some(Value::Record(RecordValue::default())),
        _ => column.initial_value(),
    }
}

pub(super) fn default_row(table: &Table) -> RecordValue {
    let Some(schema) = table.schema() else {
        return RecordValue::default();
    };
    RecordValue::new(
        schema
            .columns()
            .iter()
            .filter_map(|col| Some(RecordField::new(col.name(), tool_initial_value(col)?)))
            .collect(),
    )
}

impl State {
    /// The open table's path as CASA words it in a message, or empty.
    fn table_path(&self) -> String {
        self.open
            .as_ref()
            .map(|open| open.name.display().to_string())
            .unwrap_or_default()
    }

    /// `renamecol(oldname, newname)`.
    pub(super) fn renamecol(&mut self, old: String, new: String, log: &mut Vec<LogLine>) -> Reply {
        let path = self.table_path();
        let (old_memory, new_memory) = (old.clone(), new.clone());
        let result = self.write_with(
            Target::Structure("Table::renameColumn"),
            log,
            move |table, row_map| {
                if row_map.is_some() {
                    return Err(Fail::Unsupported(
                        "table.renamecol on a selectrows view is not yet implemented in casa-rs (#1028)".into(),
                    ));
                }
                let schema = table.schema();
                if schema.and_then(|schema| schema.column(&old)).is_none() {
                    return Err(invalid(format!(
                        "Table::renameColumn; column {old} does not exist in table {path}"
                    )));
                }
                if schema.and_then(|schema| schema.column(&new)).is_some() {
                    return Err(invalid(format!(
                        "Table::renameColumn; new column {new} already exists in table {path}"
                    )));
                }
                if table.is_memory() {
                    table.rename_column(&old, &new)?;
                } else {
                    table.rename_column_in_place(&old, &new)?;
                }
                Ok(Persist::Done)
            },
        );
        if matches!(&result, Ok(CasaValue::Bool(true)))
            && let Some(open) = self.open.as_ref()
        {
            let mut root = open.root();
            if root.memory_added_columns.remove(&old_memory) {
                root.memory_added_columns.insert(new_memory);
            }
        }
        result
    }

    /// `removecols(columnames)`: all or none of the columns go.
    pub(super) fn removecols(&mut self, columns: Vec<String>, log: &mut Vec<LogLine>) -> Reply {
        let path = self.table_path();
        let result = self.write_with(
            Target::Structure("Table::removeColumn"),
            log,
            move |table, row_map| {
                if row_map.is_some() {
                    return Err(invalid(format!(
                        "Table::removeColumn - cannot remove columns from selection view {path}"
                    )));
                }
                let schema = table.schema();
                if let Some(missing) = columns
                    .iter()
                    .find(|name| schema.and_then(|schema| schema.column(name)).is_none())
                {
                    return Err(invalid(format!(
                        "Table::removeColumn - column {missing} does not exist in table {path}"
                    )));
                }
                let mut distinct: Vec<&str> = Vec::with_capacity(columns.len());
                for name in &columns {
                    if !distinct.contains(&name.as_str()) {
                        distinct.push(name);
                    }
                }
                if distinct.is_empty() {
                    return Ok(Persist::Nothing);
                }
                if table.is_memory() {
                    for name in &distinct {
                        table.remove_column(name)?;
                    }
                    return Ok(Persist::Done);
                }
                table.remove_columns_preserving_managers(&distinct)?;
                Ok(Persist::Done)
            },
        );
        if let Some(open) = self.open.as_ref()
            && open.is_memory
        {
            let mut root = open.root();
            let kept: std::collections::HashSet<String> = root
                .table
                .schema()
                .into_iter()
                .flat_map(|schema| schema.columns())
                .map(|column| column.name().to_string())
                .collect();
            root.memory_added_columns.retain(|name| kept.contains(name));
        }
        result
    }

    /// `addcols(desc, dminfo)`: columns of default values (a cell of an array
    /// of variable shape undefined), all or none of them added (CASA adds the
    /// ones before a column that fails, which casa-rs does not follow:
    /// `docs/CASA (C++) bugs.md`). With `dminfo` the columns go into a
    /// new storage manager.
    pub(super) fn addcols(
        &mut self,
        description: Vec<(String, Incoming)>,
        dminfo: Vec<(String, Incoming)>,
        log: &mut Vec<LogLine>,
    ) -> Reply {
        let before = self
            .open
            .as_ref()
            .filter(|open| open.is_memory)
            .map(|open| {
                open.root()
                    .table
                    .schema()
                    .into_iter()
                    .flat_map(|schema| schema.columns())
                    .map(|column| column.name().to_string())
                    .collect::<std::collections::HashSet<_>>()
            });
        let path = self.table_path();
        let result = self.write_with(
            Target::Structure("Table::addColumn"),
            log,
            move |table, row_map| {
                if row_map.is_some() {
                    return Err(invalid(format!(
                        "RefTable::addColumn; cannot add columns to selection view {path}"
                    )));
                }
                // The description is a record, whose fields casatools sorts by
                // name: the columns are added in that order.
                let mut description = description;
                description.sort_by(|a, b| a.0.cmp(&b.0));
                let columns: Vec<_> = description
                    .iter()
                    .map(|(name, column)| parse(name, column))
                    .collect::<Result<Vec<_>, _>>()?
                    .into_iter()
                    .flatten()
                    .collect();
                let schema = table.schema();
                if let Some(existing) = columns.iter().find(|column| {
                    schema.is_some_and(|schema| schema.column(column.schema.name()).is_some())
                }) {
                    return Err(Fail::Runtime(format!(
                        "Invalid description of column {}: column already exists",
                        existing.schema.name()
                    )));
                }
                if columns.is_empty() {
                    return Ok(Persist::Nothing);
                }
                let manager = super::new_column::add_manager(dminfo)?;
                if !table.is_memory() {
                    let columns = columns
                        .into_iter()
                        .map(|column| ColumnAddition {
                            default: tool_initial_value(&column.schema),
                            schema: column.schema,
                            keywords: column.keywords.unwrap_or_default(),
                            manager_type: column.manager_type,
                            manager_group: column.manager_group,
                        })
                        .collect();
                    table.add_columns_in_place(columns, manager)?;
                } else {
                    if manager.is_some() || columns.iter().any(|column| column.names_manager) {
                        return Err(Fail::Unsupported(
                            "table.addcols cannot add a storage manager to a memory table".into(),
                        ));
                    }
                    for column in columns {
                        let name = column.schema.name().to_string();
                        let default = tool_initial_value(&column.schema);
                        table.add_column(column.schema, default)?;
                        if let Some(keywords) = column.keywords {
                            table.set_column_keywords(&name, keywords);
                        }
                    }
                }
                Ok(Persist::Done)
            },
        );
        if let (Some(before), Some(open)) = (before, self.open.as_ref()) {
            let mut root = open.root();
            let added: Vec<String> = root
                .table
                .schema()
                .into_iter()
                .flat_map(|schema| schema.columns())
                .filter(|column| !before.contains(column.name()))
                .map(|column| column.name().to_string())
                .collect();
            for name in added {
                root.memory_added_columns.insert(name);
            }
        }
        result
    }

    /// `addrows(nrow)`: rows of default values, a cell of an array of
    /// variable shape left undefined.
    pub(super) fn addrows(&mut self, count: i64, log: &mut Vec<LogLine>) -> Reply {
        let path = self.table_path();
        self.write_with(
            Target::Structure("Table::addRow"),
            log,
            move |table, row_map| {
                if row_map.is_some() {
                    return Err(invalid(format!("Table: cannot add a row to table {path}")));
                }
                let count = usize::try_from(count).map_err(|_| {
                    Fail::Runtime(
                        "TableProxy::addRow: the number of rows must not be negative".to_string(),
                    )
                })?;
                if count == 0 {
                    return Ok(Persist::Nothing);
                }
                let row = default_row(table);
                if table.is_memory() {
                    for _ in 0..count {
                        table.add_row(row.clone())?;
                    }
                } else {
                    table.append_rows_in_place(count, &row)?;
                }
                Ok(Persist::Done)
            },
        )
    }

    /// `removerows(rownrs)`, as `Table::removeRow(Vector)` does it: the row
    /// numbers are taken from the highest down, a repeated number removing
    /// the row that has moved into its place, each against the table as it
    /// then is. A number beyond the table refuses the call, naming the
    /// highest. (casacore removes the rows it got to before it fails on a
    /// repeated number past the end; here none is removed.)
    pub(super) fn removerows(&mut self, rows: Vec<i64>, log: &mut Vec<LogLine>) -> Reply {
        let path = self.table_path();
        self.write_with(Target::Structure("Table::rowmoveRow"), log, move |table, row_map| {
            if row_map.is_some() {
                return Err(Fail::Unsupported(
                    "table.removerows on a selectrows view is not yet implemented in casa-rs (#1028)".into(),
                ));
            }
            if rows.is_empty() {
                return Ok(Persist::Nothing);
            }
            // casacore refuses at once when a manager cannot remove rows.
            if table.data_manager_info().iter().any(|manager| {
                manager.dm_type == "IncrementalStMan" || manager.dm_type.starts_with("Tiled")
            }) {
                return Err(invalid(format!(
                    "Rows cannot be removed from table {path}; its storage managers do not \
                     support it"
                )));
            }
            // A negative number is the huge unsigned one casacore sees.
            let mut numbers: Vec<u64> = rows.into_iter().map(|row| row as u64).collect();
            numbers.sort_unstable_by(|a, b| b.cmp(a));
            let nrows = table.row_count();
            let mut left: Vec<usize> = (0..nrows).collect();
            for number in numbers {
                if number >= left.len() as u64 {
                    return Err(invalid(format!(
                        "removeRow: rownr {number} too high in table {path} (#rows={})",
                        left.len()
                    )));
                }
                left.remove(number as usize);
            }
            if !table.is_memory() {
                table.retain_rows_in_place(&left)?;
                return Ok(Persist::Done);
            }
            let mut kept = left.into_iter().peekable();
            let removed: Vec<usize> = (0..nrows)
                .filter(|row| {
                    let stays = kept.peek() == Some(row);
                    if stays {
                        kept.next();
                    }
                    !stays
                })
                .collect();
            table.remove_rows(&removed)?;
            Ok(Persist::Done)
        })
    }
}

#[test]
fn tool_rows_materialize_record_fields_before_storage() {
    let schema = casa_tables::TableSchema::new(vec![
        ColumnSchema::record("meta"),
        ColumnSchema::array_variable("variable", casa_core::PrimitiveType::Float32, Some(2)),
    ])
    .unwrap();
    // Reading through record_cell also yields an empty record for a missing field.
    let row = default_row(&Table::with_schema_memory(schema));
    assert_eq!(
        row.get("meta"),
        Some(&Value::Record(RecordValue::default()))
    );
    assert!(row.get("variable").is_none());
}
