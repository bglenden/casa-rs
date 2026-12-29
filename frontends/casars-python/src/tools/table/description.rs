// SPDX-License-Identifier: LGPL-3.0-or-later
//! CASA table descriptions for saved plain tables (#1028).

use std::path::Path;

use casa_core::{RecordValue, Value};
use casa_tables::{StoredTableDescription, Table, TableOptions};
use pyo3::prelude::*;

use super::state::{Fail, RootOpen, State, no_table, no_table_specified};
use super::{PyTableTool, flag, values};
use crate::convert::value::CasaValue;
use crate::tools::LogLine;

fn hypercolumns(private: &RecordValue, owner: &Path) -> Result<CasaValue, Fail> {
    let mut result = Vec::new();
    for field in private.fields() {
        let Some(name) = field.name.strip_prefix("Hypercolumn_") else {
            continue;
        };
        let Value::Record(description) = &field.value else {
            return Err(Fail::Runtime(format!(
                "Invalid hypercolumn description {name}"
            )));
        };
        let mut fields = Vec::new();
        for (source, output) in [
            ("ndim", "HCndim"),
            ("data", "HCdatanames"),
            ("coord", "HCcoordnames"),
            ("id", "HCidnames"),
        ] {
            let value = description
                .get(source)
                .ok_or_else(|| Fail::Runtime(format!("Missing {source} in hypercolumn {name}")))?;
            fields.push((output, values::value(value, owner)));
        }
        result.push((name.to_string(), CasaValue::record(fields)));
    }
    Ok(CasaValue::record(result))
}

/// Resolve only references whose manager bindings and private keywords
/// can be taken from the physical table without translation.
pub(super) fn reference_root(table: &Table, operation: &str) -> Result<Table, Fail> {
    let path = table.simple_reference_root()?.ok_or_else(|| {
        Fail::Unsupported(format!(
            "table.{operation} for this reference table is not yet implemented in casa-rs (#1028)"
        ))
    })?;
    Ok(Table::open(TableOptions::new(path))?)
}

impl RootOpen {
    pub(super) fn memory_binding(&self, column: &str) -> (String, String) {
        if self.memory_added_columns.contains(column) {
            ("MemoryStMan".into(), "MSMTAB".into())
        } else {
            ("StandardStMan".into(), "StandardStMan".into())
        }
    }
}

impl State {
    fn getdesc(&self, actual: bool, log: &mut Vec<LogLine>) -> Result<CasaValue, Fail> {
        let Some(open) = self.open.as_ref() else {
            no_table(log);
            no_table_specified(log);
            return Ok(CasaValue::empty_record());
        };
        let root = open.root();
        // Resolve a saved reference once for both declarations and actual
        // bindings. The next synchronized call resolves it afresh.
        let reference = if root.table.is_reference_table()? {
            Some(reference_root(&root.table, "getdesc")?)
        } else {
            None
        };
        let source = reference.as_ref().unwrap_or(&root.table);
        let description = match source.stored_table_description()? {
            Some(description) => description,
            None if reference.is_some() => {
                return Err(Fail::Unsupported(
                    "table.getdesc for this reference root is not yet implemented in casa-rs (#1028)".into(),
                ));
            }
            None if root.table.is_memory() => StoredTableDescription {
                declared_managers: root
                    .table
                    .schema()
                    .into_iter()
                    .flat_map(|schema| schema.columns())
                    .map(|column| {
                        let (kind, group) = root.memory_binding(column.name());
                        (column.name().to_string(), kind, group)
                    })
                    .collect(),
                private_keywords: RecordValue::default(),
            },
            None => {
                return Err(Fail::Unsupported(
                    "table.getdesc for concatenated tables is not yet implemented in casa-rs (#1028)"
                        .into(),
                ));
            }
        };
        let mut fields = vec![
            (
                "_define_hypercolumn_".to_string(),
                hypercolumns(&description.private_keywords, &root.name)?,
            ),
            (
                "_keywords_".to_string(),
                values::record(root.table.keywords(), &root.name),
            ),
            (
                "_private_keywords_".to_string(),
                values::record(&description.private_keywords, &root.name),
            ),
        ];
        let managers = match &open.columns {
            Some(order) => order
                .iter()
                .filter_map(|col| {
                    description
                        .declared_managers
                        .iter()
                        .find(|(name, _, _)| name == col)
                        .cloned()
                })
                .collect(),
            None => description.declared_managers,
        };
        for (name, kind, group) in managers {
            let declared = (!actual).then_some((kind, group));
            let column = open.column_description(&root, &name, reference.as_ref(), declared)?;
            fields.push((name, column));
        }
        Ok(CasaValue::record(fields))
    }
}

#[pymethods]
impl PyTableTool {
    /// Return a table description with declared or actual manager bindings.
    #[pyo3(signature = (actual = None), text_signature = "($self, actual=True)")]
    fn getdesc(&self, py: Python<'_>, actual: Option<&Bound<'_, PyAny>>) -> PyResult<Py<PyAny>> {
        let actual = flag(actual, true)?;
        self.read(py, move |state, log| state.getdesc(actual, log))
    }
}
