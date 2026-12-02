// SPDX-License-Identifier: LGPL-3.0-or-later
//! FIELD selector term syntax and the workspace needed to resolve it.

use super::antenna_expr::regex::FieldRegex;
use super::parser::{FieldSelectorRow, resolve_field_selector_rows};
use crate::subtables::{MsField, optional_string};
use crate::{MeasurementSet, MsError, MsResult, SubtableId};
use casa_tables::Table;

/// Scratch for resolving a nonempty FIELD selector. Numeric intervals,
/// matched rows, and decimal aliases grow independently. A NAME/CODE or
/// pattern term can match every row, but it merges into the same row mask.
/// Only one pattern matcher is live at a time.
#[must_use]
pub fn field_selector_workspace_bytes(fields: usize, value: &str) -> usize {
    let mut terms = 0usize;
    let mut matcher = 0usize;
    let list = value
        .strip_prefix('(')
        .and_then(|inside| inside.strip_suffix(')'))
        .unwrap_or(value);
    for raw in field_terms(list) {
        terms += 1;
        let term = raw.trim_matches([' ', '\t', '\n']);
        if let Some(prefix) = term.chars().next() {
            let pattern = matches!(prefix, '"' | '/')
                || (!term.starts_with(['<', '>'])
                    && !term.contains('~')
                    && !term.bytes().all(|byte| byte.is_ascii_digit())
                    && !raw.bytes().all(field_name_byte));
            if pattern {
                matcher = matcher.max(FieldRegex::workspace_bytes(term, prefix == '/'));
            }
        }
    }
    let ranges = terms
        .saturating_mul(2)
        .max(4)
        .saturating_mul(size_of::<(i32, i32)>());
    let rows = fields
        .saturating_mul(size_of::<bool>() + size_of::<i32>())
        .saturating_add(
            fields
                .saturating_mul(2)
                .max(4)
                .saturating_mul(size_of::<i32>()),
        );
    let aliases = casa_core::memory::btree_node_bytes::<i32, i32>(fields.saturating_mul(2));
    ranges
        .saturating_add(rows)
        .saturating_add(aliases)
        .saturating_add(matcher)
}

pub(super) fn field_list(value: &str) -> MsResult<&str> {
    // MSFieldGram permits a single pair of parentheses around the list.
    if let Some(inside) = value.strip_prefix('(') {
        inside
            .strip_suffix(')')
            .ok_or_else(|| MsError::InvalidInput(format!("unclosed FIELD list {value:?}")))
    } else {
        Ok(value)
    }
}

pub(super) fn field_terms(list: &str) -> impl Iterator<Item = &str> {
    let mut delimiter = None;
    list.split(move |character| {
        match delimiter {
            Some(close) if character == close => delimiter = None,
            None if matches!(character, '"' | '/') => delimiter = Some(character),
            _ => {}
        }
        character == ',' && delimiter.is_none()
    })
}

/// MSFieldGram reads the full IDENTIFIER before SIDENTIFIER on a tie.
pub(super) fn field_name_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || b"_.{}+-=;@#%:! ".contains(&byte)
}

pub(crate) fn resolve_field_selector_from_table(table: &Table, value: &str) -> MsResult<Vec<i32>> {
    if value.trim().is_empty() {
        return Ok(Vec::new());
    }
    let rows = field_selector_rows_from_table(table)?;
    resolve_field_selector_rows(&borrow_field_rows(&rows), value)
}

/// The FIELD table's metadata in row order.
pub(super) fn field_selector_rows(
    ms: &MeasurementSet,
) -> MsResult<Vec<(String, Option<String>, bool)>> {
    let table = ms
        .subtable(SubtableId::Field)
        .ok_or_else(|| MsError::MissingSubtable("FIELD".to_string()))?;
    field_selector_rows_from_table(table)
}

fn field_selector_rows_from_table(table: &Table) -> MsResult<Vec<(String, Option<String>, bool)>> {
    let field = MsField::new(table);
    (0..field.row_count())
        .map(|row| {
            Ok((
                field.name(row)?,
                optional_string(table, row, "CODE")?,
                field.flag_row(row)?,
            ))
        })
        .collect()
}

pub(super) fn borrow_field_rows(
    rows: &[(String, Option<String>, bool)],
) -> Vec<FieldSelectorRow<'_>> {
    rows.iter()
        .map(|(name, code, flagged)| FieldSelectorRow {
            name,
            code: code.as_deref(),
            flagged: *flagged,
        })
        .collect()
}
