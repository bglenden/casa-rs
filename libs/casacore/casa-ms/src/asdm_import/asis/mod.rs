// SPDX-License-Identifier: LGPL-3.0-or-later
//! Verbatim `ASDM_<UPPER>` subtables for `importasdm(asis=...)`, matching
//! CASA's `Name2Table.cc` and `ASDMTables.cc` schemas for both XML and binary
//! ASDM tables.

mod binary;
#[cfg(test)]
mod tests;
mod xml;

use std::collections::BTreeSet;
use std::path::Path;

use casa_core::{PrimitiveType, RecordField, RecordValue, ScalarValue, Value};
use casa_tables::{ColumnSchema, Table, TableSchema};

use super::{Result, invalid, storage};

const SCHEMAS: &str = include_str!("schemas.txt");

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum WireKind {
    /// String, ASDM enum name, or Tag string (`S`).
    String,
    /// ASDM `EntityRef` formatted via `EntityRef::toXML()` (`E`).
    EntityRef,
    /// Boolean (`B`).
    Bool,
    /// 32-bit signed integer (`I`).
    Int32,
    /// 64-bit signed integer narrowed to `Int32` in `ASDMTables.cc` (`L`).
    Int64AsInt32,
    /// 32-bit IEEE float (`F`).
    Float32,
    /// 64-bit IEEE float or physical unit scalar (`D`).
    Float64,
    /// `ArrayTime` or `Interval` in nanoseconds, converted to `f64` seconds (`T`).
    TimeNs,
    /// `ArrayTimeInterval` converted to `[start_s, duration_s]` (`W`).
    TimeInterval,
    /// `asdm::Complex` formatted as `"{re} {im}"` string (`C`).
    ComplexAsString,
}

#[derive(Clone, Copy, Debug)]
pub(super) struct FieldSpec<'a> {
    pub(super) name: &'a str,
    pub(super) wire: WireKind,
    /// ASDM array rank (`0` = scalar in ASDM, `1..=3` = 1D..3D array).
    /// Note `WireKind::TimeInterval` adds a trailing length-2 axis in CASA.
    pub(super) asdm_rank: u8,
    pub(super) optional: bool,
}

impl FieldSpec<'_> {
    pub(super) fn is_array(&self) -> bool {
        self.asdm_rank > 0 || self.wire == WireKind::TimeInterval
    }

    pub(super) fn primitive_type(&self) -> PrimitiveType {
        match self.wire {
            WireKind::String | WireKind::EntityRef | WireKind::ComplexAsString => {
                PrimitiveType::String
            }
            WireKind::Bool => PrimitiveType::Bool,
            WireKind::Int32 | WireKind::Int64AsInt32 => PrimitiveType::Int32,
            WireKind::Float32 => PrimitiveType::Float32,
            WireKind::Float64 | WireKind::TimeNs | WireKind::TimeInterval => PrimitiveType::Float64,
        }
    }

    pub(super) fn column_schema(&self) -> ColumnSchema {
        if self.is_array() {
            ColumnSchema::array_variable(self.name, self.primitive_type(), None)
        } else {
            ColumnSchema::scalar(self.name, self.primitive_type())
        }
    }

    pub(super) fn scalar_default(&self) -> Option<Value> {
        if self.is_array() {
            return None;
        }
        use ScalarValue as S;
        Some(Value::Scalar(match self.primitive_type() {
            PrimitiveType::Bool => S::Bool(false),
            PrimitiveType::Int32 => S::Int32(0),
            PrimitiveType::Float32 => S::Float32(0.0),
            PrimitiveType::Float64 => S::Float64(0.0),
            PrimitiveType::String => S::String(String::new()),
            _ => unreachable!("ASDMTables.cc declares no other scalar types"),
        }))
    }
}

#[derive(Clone, Debug)]
pub(super) struct TableSpec<'a> {
    pub(super) name: &'a str,
    pub(super) fields: Vec<FieldSpec<'a>>,
}

impl TableSpec<'_> {
    pub(super) fn casacore_name(&self) -> String {
        format!("ASDM_{}", self.name.to_ascii_uppercase())
    }

    pub(super) fn empty_table(&self) -> Result<Table> {
        let cols = self.fields.iter().map(FieldSpec::column_schema).collect();
        let schema = TableSchema::new(cols).map_err(storage)?;
        Ok(Table::with_schema(schema))
    }

    pub(super) fn row_overhead(&self) -> usize {
        size_of::<RecordValue>()
            .saturating_add(self.fields.len().saturating_mul(size_of::<RecordField>()))
    }
}

pub(super) fn try_vec<T>(cap: usize) -> Result<Vec<T>> {
    let mut v = Vec::new();
    v.try_reserve_exact(cap)
        .map_err(|_| invalid("ASDM asis allocation failed"))?;
    Ok(v)
}

pub(super) struct Budget {
    total: usize,
    remaining: usize,
}

impl Budget {
    pub(super) fn new(total: usize) -> Self {
        Self {
            total,
            remaining: total,
        }
    }

    pub(super) fn remaining(&self) -> usize {
        self.remaining
    }

    pub(super) fn charge(&mut self, bytes: usize) -> Result<()> {
        match self.remaining.checked_sub(bytes) {
            Some(left) => {
                self.remaining = left;
                Ok(())
            }
            None => {
                let required = (self.total - self.remaining).saturating_add(bytes);
                Err(crate::asdm_import::archive::over_budget(
                    "ASDM asis table",
                    required,
                    self.total,
                ))
            }
        }
    }

    pub(super) fn charge_mul(&mut self, count: usize, elem_bytes: usize) -> Result<()> {
        let bytes = count
            .checked_mul(elem_bytes)
            .ok_or_else(|| invalid("ASDM asis allocation size overflows"))?;
        self.charge(bytes)
    }
}

pub(super) fn complete_row(
    fields: &[FieldSpec<'_>],
    mut values: Vec<RecordField>,
    seen: &[bool],
) -> RecordValue {
    for (field, &present) in fields.iter().zip(seen) {
        if !present && let Some(default) = field.scalar_default() {
            values.push(RecordField::new(field.name, default));
        }
    }
    RecordValue::new(values)
}

pub(super) fn format_entity_ref(
    entity_id: &str,
    part_id: &str,
    entity_type_name: &str,
    document_version: &str,
) -> String {
    if part_id.is_empty() {
        format!(
            "<EntityRef entityId=\"{entity_id}\" entityTypeName=\"{entity_type_name}\" documentVersion=\"{document_version}\"/>"
        )
    } else {
        format!(
            "<EntityRef entityId=\"{entity_id}\" partId=\"{part_id}\" entityTypeName=\"{entity_type_name}\" documentVersion=\"{document_version}\"/>"
        )
    }
}

pub(super) fn interval_to_seconds(first: i64, duration: i64, start_duration: bool) -> [f64; 2] {
    let start = if start_duration {
        i128::from(first)
    } else {
        i128::from(first) - i128::from(duration / 2)
    };
    [start as f64 / 1e9, duration as f64 / 1e9]
}

fn parse_table_spec(line: &str) -> Result<TableSpec<'_>> {
    let mut parts = line.split_ascii_whitespace();
    let name = parts
        .next()
        .ok_or_else(|| invalid("empty asis table schema entry"))?;
    let mut fields = Vec::new();
    for spec in parts {
        let (col, code) = spec
            .split_once(':')
            .ok_or_else(|| invalid(format!("malformed asis field schema {spec}")))?;
        let (code, optional) = match code.strip_suffix('?') {
            Some(stripped) => (stripped, true),
            None => (code, false),
        };
        let bytes = code.as_bytes();
        if bytes.len() != 2 || !(b'0'..=b'3').contains(&bytes[1]) {
            return Err(invalid(format!("malformed asis field code {spec}")));
        }
        let wire = match bytes[0] {
            b'S' => WireKind::String,
            b'E' => WireKind::EntityRef,
            b'B' => WireKind::Bool,
            b'I' => WireKind::Int32,
            b'L' => WireKind::Int64AsInt32,
            b'F' => WireKind::Float32,
            b'D' => WireKind::Float64,
            b'T' => WireKind::TimeNs,
            b'W' => WireKind::TimeInterval,
            b'C' => WireKind::ComplexAsString,
            _ => return Err(invalid(format!("unknown asis wire type in {spec}"))),
        };
        fields.push(FieldSpec {
            name: col,
            wire,
            asdm_rank: bytes[1] - b'0',
            optional,
        });
    }
    Ok(TableSpec { name, fields })
}

/// Match `pattern` (where `*` matches zero or more characters) against `text`.
fn wildcard_matches(pattern: &str, text: &str) -> bool {
    let mut p = pattern.as_bytes();
    let mut t = text.as_bytes();
    let mut star: Option<(&[u8], &[u8])> = None;
    loop {
        if let Some((&pc, prest)) = p.split_first() {
            if pc == b'*' {
                star = Some((prest, t));
                p = prest;
                continue;
            }
            if let Some((&tc, trest)) = t.split_first()
                && pc == tc
            {
                p = prest;
                t = trest;
                continue;
            }
        } else if t.is_empty() {
            return true;
        }
        if let Some((sp, st)) = star
            && let Some((_, next_t)) = st.split_first()
        {
            star = Some((sp, next_t));
            p = sp;
            t = next_t;
            continue;
        }
        return false;
    }
}

/// Resolve space-separated table patterns (supporting `*`) against CASA's
/// `Name2Table.cc` catalogue.
pub(super) fn select_tables(spec: &str) -> Result<Vec<TableSpec<'static>>> {
    let tokens: Vec<&str> = spec.split_ascii_whitespace().collect();
    if tokens.is_empty() {
        return Ok(Vec::new());
    }
    let mut selected = BTreeSet::new();
    let mut specs = Vec::new();
    for line in SCHEMAS.lines().filter(|l| !l.trim().is_empty()) {
        let Some((name, _)) = line.split_once(' ') else {
            continue;
        };
        if tokens.iter().any(|pattern| wildcard_matches(pattern, name)) && selected.insert(name) {
            specs.push(parse_table_spec(line)?);
        }
    }
    Ok(specs)
}

/// Read all verbatim ASDM subtables selected by `spec` from `root`.
///
/// Follows CASA's `ASDMVerbatimFiller`: tables matched by `Name2Table` that
/// are absent from the archive are created as empty tables with their full
/// `ASDMTables.cc` schema; tables backed by `<Name>.bin` (such as
/// `CalAtmosphere.bin`) are decoded via the MIME binary reader.
pub(super) fn read_asis_tables(
    root: &Path,
    spec: &str,
    budget: usize,
) -> Result<Vec<(String, Table)>> {
    let specs = select_tables(spec)?;
    let mut remaining = Budget::new(budget);
    let mut out = Vec::with_capacity(specs.len());
    for table_spec in &specs {
        let bin_path = root.join(format!("{}.bin", table_spec.name));
        let xml_path = root.join(format!("{}.xml", table_spec.name));
        let table = if bin_path.is_file() {
            binary::read_binary_table(&bin_path, table_spec, &mut remaining)?
        } else if xml_path.is_file() {
            xml::read_xml_table(&xml_path, table_spec, &mut remaining)?
        } else {
            table_spec.empty_table()?
        };
        out.push((table_spec.casacore_name(), table));
    }
    Ok(out)
}

#[cfg(test)]
mod unit_tests {
    use super::*;

    #[test]
    fn interval_to_seconds_handles_extreme_i64_without_overflow() {
        let [start, dur] = interval_to_seconds(i64::MIN, 10, false);
        assert!(start.is_finite() && dur.is_finite());
        let [start, dur] = interval_to_seconds(i64::MAX, -10, false);
        assert!(start.is_finite() && dur.is_finite());
    }
}
