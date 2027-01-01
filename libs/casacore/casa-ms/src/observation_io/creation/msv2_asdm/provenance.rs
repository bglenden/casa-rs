// SPDX-License-Identifier: LGPL-3.0-or-later
//! ASDM provenance loading, validation, migration (v1 separated -> v2 merged),
//! composition (v2 merged -> v2 merged), and persistence.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Component, Path};

use casa_core::{PrimitiveType, RecordField, RecordValue, ScalarValue, Value};
use casa_observation::ObservationError;
use casa_tables::{ColumnSchema, Table, TableSchema, add_directory, strip_directory};

use super::registry::lookup_table;
use super::{
    ASDM_PROVENANCE_KEYWORD, ASDM_PROVENANCE_ROWS_TABLE, is_raw_asdm_table, is_separated_asdm_table,
};
use crate::observation_io::creation::memory::Ledger;
use crate::observation_io::creation::msv2_ancillary::Msv2InputMapping;
use crate::observation_io::update::{request_error, storage};

const PROVENANCE_VERSION: i32 = 2;
const SEPARATED_PREFIX: &str = "CASA_RS_INPUT_";

/// Provenance metadata for one original leaf MS input.
#[derive(Clone, Debug)]
pub(super) struct LeafInputMeta {
    pub(super) ms_name: String,
    pub(super) observations: BTreeMap<i32, i32>,
    pub(super) table_names: BTreeSet<String>,
}

/// One row read from an input's `CASA_RS_ASDM_PROVENANCE_ROWS` subtable.
#[derive(Clone, Debug)]
pub(super) struct PriorRowMap {
    pub(super) local_leaf_idx: usize,
    pub(super) source_ms: String,
    pub(super) table_name: String,
    pub(super) orig_source_row: i32,
    pub(super) mid_output_row: usize,
    pub(super) orig_source_id: String,
    pub(super) prior_deduplicated: bool,
}

/// One self-consistent ASDM tag namespace participating in a merge.
///
/// - A fresh MS with `ASDM_*` tables produces one `LogicalNamespace`.
/// - An already-separated 1.1 `casa-rs` MS expands into one `LogicalNamespace`
///   per preserved `INPUT_k` namespace so colliding local tags are properly
///   separated before remapping.
/// - An already-merged v2 `casa-rs` MS produces one `LogicalNamespace` carrying
///   its `prior_rows` so leaf provenance composes losslessly across merges.
pub(super) struct LogicalNamespace {
    pub(super) tables: BTreeMap<String, Table>,
    pub(super) leaf_inputs: Vec<LeafInputMeta>,
    pub(super) prior_rows: Option<Vec<PriorRowMap>>,
}

/// Mapping of one row from a [`LogicalNamespace`] to the merged output.
#[derive(Clone, Debug)]
pub(super) struct NamespaceRowMapping {
    pub(super) ns_idx: usize,
    pub(super) table_name: String,
    pub(super) source_row: usize,
    pub(super) output_row: usize,
    pub(super) source_id: String,
    pub(super) output_id: String,
    pub(super) deduplicated: bool,
}

/// Expand all inputs into validated [`LogicalNamespace`]s, admitting working
/// memory to `ledger` (when supplied during planning) before loading row-level
/// provenance.
///
/// Performs no I/O when no input carries ASDM tables or provenance.
pub(super) fn expand_inputs(
    inputs: &[Msv2InputMapping<'_>],
    mut ledger: Option<&mut Ledger>,
) -> Result<Vec<LogicalNamespace>, ObservationError> {
    let mut namespaces = Vec::new();
    for input in inputs {
        let obs_map = build_obs_map(&input.observations)?;
        let expanded =
            expand_one_input(input.path, input.keywords, &obs_map, ledger.as_deref_mut())?;
        namespaces.extend(expanded);
    }
    Ok(namespaces)
}

fn admit_checked(ledger: &mut Ledger, bytes: Option<usize>) -> Result<(), ObservationError> {
    let Some(bytes) = bytes else {
        return Err(ObservationError::OverBudget {
            what: "MSv2 ASDM relational merge",
            required: usize::MAX,
            budget: ledger.budget(),
        });
    };
    if ledger.held().checked_add(bytes).is_none() {
        return Err(ObservationError::OverBudget {
            what: "MSv2 ASDM relational merge",
            required: usize::MAX,
            budget: ledger.budget(),
        });
    }
    ledger.admit("MSv2 ASDM relational merge", bytes)
}

fn admit_table_memory(ledger: Option<&mut Ledger>, table: &Table) -> Result<(), ObservationError> {
    let Some(ledger) = ledger else {
        return Ok(());
    };
    if table.row_count() == 0 {
        return Ok(());
    }
    let bytes = crate::observation_io::msv2::held::loaded_bytes(table).checked_mul(3);
    admit_checked(ledger, bytes)
}

fn admit_prior_rows_memory(
    ledger: Option<&mut Ledger>,
    table: &Table,
) -> Result<(), ObservationError> {
    let Some(ledger) = ledger else {
        return Ok(());
    };
    if table.row_count() == 0 {
        return Ok(());
    }
    let row_bytes = table
        .row_count()
        .checked_mul(size_of::<PriorRowMap>().max(128));
    let bytes = row_bytes
        .and_then(|v| v.checked_add(crate::observation_io::msv2::held::loaded_bytes(table)));
    admit_checked(ledger, bytes)
}

fn expand_one_input(
    path: &Path,
    keywords: &RecordValue,
    obs_map: &BTreeMap<i32, i32>,
    ledger: Option<&mut Ledger>,
) -> Result<Vec<LogicalNamespace>, ObservationError> {
    let prov_count = keywords
        .fields()
        .iter()
        .filter(|f| f.name == ASDM_PROVENANCE_KEYWORD)
        .count();
    if prov_count > 1 {
        return Err(request_error(
            "duplicate CASA_RS_ASDM_PROVENANCE keyword (#2765)",
        ));
    }
    let row_map_count = keywords
        .fields()
        .iter()
        .filter(|f| f.name == ASDM_PROVENANCE_ROWS_TABLE)
        .count();
    if row_map_count > 1 {
        return Err(request_error(
            "duplicate CASA_RS_ASDM_PROVENANCE_ROWS keyword (#2765)",
        ));
    }

    let prov = keywords.get(ASDM_PROVENANCE_KEYWORD);
    let has_sep_kw = keywords
        .fields()
        .iter()
        .any(|f| f.name.starts_with(SEPARATED_PREFIX));
    let has_row_map = row_map_count > 0;

    match prov {
        None => {
            if has_sep_kw || has_row_map {
                return Err(request_error(
                    "malformed ASDM provenance: separated or row-map tables without CASA_RS_ASDM_PROVENANCE (#2765)",
                ));
            }
            expand_fresh(path, keywords, obs_map, ledger)
        }
        Some(Value::Record(record)) => match record.get("VERSION") {
            None => {
                if has_row_map {
                    return Err(request_error(
                        "malformed ASDM provenance: v1 separated provenance cannot carry CASA_RS_ASDM_PROVENANCE_ROWS (#2765)",
                    ));
                }
                expand_v1_separated(path, keywords, record, obs_map, ledger)
            }
            Some(Value::Scalar(ScalarValue::Int32(PROVENANCE_VERSION))) => {
                if has_sep_kw {
                    return Err(request_error(
                        "malformed ASDM provenance: v2 merged MS cannot carry CASA_RS_INPUT_* keywords (#2765)",
                    ));
                }
                expand_v2_merged(path, keywords, record, obs_map, ledger)
            }
            Some(other) => Err(request_error(format!(
                "unsupported CASA_RS_ASDM_PROVENANCE VERSION {other:?} (#2765)"
            ))),
        },
        Some(_) => Err(request_error(
            "invalid CASA_RS_ASDM_PROVENANCE keyword type (#2765)",
        )),
    }
}

fn open_raw_asdm_tables(
    path: &Path,
    keywords: &RecordValue,
    mut ledger: Option<&mut Ledger>,
) -> Result<BTreeMap<String, Table>, ObservationError> {
    let mut tables = BTreeMap::new();
    for field in keywords.fields() {
        if !is_raw_asdm_table(&field.name) {
            continue;
        }
        let Some(link) = field.value.as_table_ref() else {
            return Err(request_error(format!(
                "invalid ASDM table keyword {} (#2765)",
                field.name
            )));
        };
        if lookup_table(&field.name).is_none() {
            return Err(request_error(format!(
                "unsupported ASDM table {} (#2765)",
                field.name
            )));
        }
        if tables.contains_key(&field.name) {
            return Err(request_error(format!(
                "duplicate ASDM table keyword {} (#2765)",
                field.name
            )));
        }
        let table = open_local_asdm_table(path, &field.name, link, &field.name)?;
        admit_table_memory(ledger.as_deref_mut(), &table)?;
        tables.insert(field.name.clone(), table);
    }
    Ok(tables)
}

fn expand_fresh(
    path: &Path,
    keywords: &RecordValue,
    obs_map: &BTreeMap<i32, i32>,
    ledger: Option<&mut Ledger>,
) -> Result<Vec<LogicalNamespace>, ObservationError> {
    let tables = open_raw_asdm_tables(path, keywords, ledger)?;
    if tables.is_empty() {
        return Ok(Vec::new());
    }
    let ms_name = basename(path)?;
    let table_names = tables.keys().cloned().collect();
    Ok(vec![LogicalNamespace {
        tables,
        leaf_inputs: vec![LeafInputMeta {
            ms_name,
            observations: obs_map.clone(),
            table_names,
        }],
        prior_rows: None,
    }])
}

fn expand_v1_separated(
    path: &Path,
    keywords: &RecordValue,
    record: &RecordValue,
    obs_map: &BTreeMap<i32, i32>,
    mut ledger: Option<&mut Ledger>,
) -> Result<Vec<LogicalNamespace>, ObservationError> {
    let entries = parse_numbered_inputs(record)?;
    if entries.is_empty() {
        return Err(request_error(
            "empty CASA_RS_ASDM_PROVENANCE record (#2765)",
        ));
    }
    let mut claimed = BTreeSet::new();
    let mut namespaces = Vec::with_capacity(entries.len());
    for (_, entry) in entries {
        let ms_name = req_string(entry, "MS", "CASA_RS_ASDM_PROVENANCE")?;
        let obs_rec = req_record(entry, "OBSERVATIONS", "CASA_RS_ASDM_PROVENANCE")?;
        let composed_obs = compose_observations(obs_rec, obs_map)?;
        let tables_rec = req_record(entry, "TABLES", "CASA_RS_ASDM_PROVENANCE")?;
        let mut tables = BTreeMap::new();
        for field in tables_rec.fields() {
            let orig_name = &field.name;
            if !is_raw_asdm_table(orig_name) || lookup_table(orig_name).is_none() {
                return Err(request_error(format!(
                    "unsupported ASDM table {orig_name} in CASA_RS_ASDM_PROVENANCE (#2765)"
                )));
            }
            if tables.contains_key(orig_name) {
                return Err(request_error(format!(
                    "duplicate TABLES.{orig_name} entry in CASA_RS_ASDM_PROVENANCE (#2765)"
                )));
            }
            let Value::Scalar(ScalarValue::String(stored_kw)) = &field.value else {
                return Err(request_error(format!(
                    "invalid TABLES.{orig_name} entry in CASA_RS_ASDM_PROVENANCE (#2765)"
                )));
            };
            if !is_valid_v1_stored_kw(stored_kw, orig_name) {
                return Err(request_error(format!(
                    "invalid stored ASDM table keyword {stored_kw:?} for {orig_name} in CASA_RS_ASDM_PROVENANCE (#2765)"
                )));
            }
            if !claimed.insert(stored_kw.clone()) {
                return Err(request_error(format!(
                    "duplicate ASDM table reference {stored_kw} in CASA_RS_ASDM_PROVENANCE (#2765)"
                )));
            }
            if keywords
                .fields()
                .iter()
                .filter(|f| f.name == *stored_kw)
                .count()
                > 1
            {
                return Err(request_error(format!(
                    "duplicate ASDM table keyword {stored_kw} on MAIN (#2765)"
                )));
            }
            let Some(link) = keywords.get(stored_kw).and_then(Value::as_table_ref) else {
                return Err(request_error(format!(
                    "missing table keyword {stored_kw} referenced by CASA_RS_ASDM_PROVENANCE (#2765)"
                )));
            };
            let table = open_local_asdm_table(path, stored_kw, link, orig_name)?;
            admit_table_memory(ledger.as_deref_mut(), &table)?;
            tables.insert(orig_name.clone(), table);
        }
        if tables.is_empty() {
            return Err(request_error(
                "empty TABLES entry in CASA_RS_ASDM_PROVENANCE (#2765)",
            ));
        }
        let table_names = tables.keys().cloned().collect();
        namespaces.push(LogicalNamespace {
            tables,
            leaf_inputs: vec![LeafInputMeta {
                ms_name,
                observations: composed_obs,
                table_names,
            }],
            prior_rows: None,
        });
    }
    // Every ASDM_* and CASA_RS_INPUT_* keyword on MAIN must be claimed by provenance.
    for field in keywords.fields() {
        if (is_raw_asdm_table(&field.name)
            || is_separated_asdm_table(&field.name)
            || field.name.starts_with(SEPARATED_PREFIX))
            && !claimed.contains(&field.name)
        {
            return Err(request_error(format!(
                "untracked ASDM keyword {} outside CASA_RS_ASDM_PROVENANCE (#2765)",
                field.name
            )));
        }
    }
    Ok(namespaces)
}

fn expand_v2_merged(
    path: &Path,
    keywords: &RecordValue,
    record: &RecordValue,
    obs_map: &BTreeMap<i32, i32>,
    mut ledger: Option<&mut Ledger>,
) -> Result<Vec<LogicalNamespace>, ObservationError> {
    let mode = req_string(record, "MODE", ASDM_PROVENANCE_KEYWORD)?;
    if mode != "merged" {
        return Err(request_error(format!(
            "unsupported CASA_RS_ASDM_PROVENANCE MODE {mode:?} (#2765)"
        )));
    }
    let row_map_kw = req_string(record, "ROW_MAP_TABLE", ASDM_PROVENANCE_KEYWORD)?;
    if row_map_kw != ASDM_PROVENANCE_ROWS_TABLE {
        return Err(request_error(format!(
            "unsupported ASDM provenance row-map table {row_map_kw:?} (#2765)"
        )));
    }
    let Some(row_map_link) = keywords
        .get(ASDM_PROVENANCE_ROWS_TABLE)
        .and_then(Value::as_table_ref)
    else {
        return Err(request_error(
            "missing CASA_RS_ASDM_PROVENANCE_ROWS table keyword (#2765)",
        ));
    };
    let row_map_table = open_local_asdm_table(
        path,
        ASDM_PROVENANCE_ROWS_TABLE,
        row_map_link,
        ASDM_PROVENANCE_ROWS_TABLE,
    )?;

    let tables = open_raw_asdm_tables(path, keywords, ledger.as_deref_mut())?;
    if tables.is_empty() {
        return Err(request_error(
            "v2 ASDM provenance has no ASDM_* tables on MAIN (#2765)",
        ));
    }

    let inputs_rec = req_record(record, "INPUTS", ASDM_PROVENANCE_KEYWORD)?;
    let entries = parse_numbered_inputs(inputs_rec)?;
    if entries.is_empty() {
        return Err(request_error(
            "empty CASA_RS_ASDM_PROVENANCE.INPUTS record (#2765)",
        ));
    }
    let mut leaf_inputs = Vec::with_capacity(entries.len());
    let mut declared_tables = BTreeSet::new();
    for (expected_idx, (num, entry)) in entries.into_iter().enumerate() {
        if num != expected_idx + 1 {
            return Err(request_error(
                "non-contiguous INPUT_<n> numbering in CASA_RS_ASDM_PROVENANCE (#2765)",
            ));
        }
        let ms_name = req_string(entry, "MS", "CASA_RS_ASDM_PROVENANCE.INPUTS")?;
        let obs_rec = req_record(entry, "OBSERVATIONS", "CASA_RS_ASDM_PROVENANCE.INPUTS")?;
        let composed_obs = compose_observations(obs_rec, obs_map)?;
        let tables_rec = req_record(entry, "TABLES", "CASA_RS_ASDM_PROVENANCE.INPUTS")?;
        let mut table_names = BTreeSet::new();
        for field in tables_rec.fields() {
            let Value::Scalar(ScalarValue::String(mapped)) = &field.value else {
                return Err(request_error(format!(
                    "invalid TABLES.{} entry in v2 provenance (#2765)",
                    field.name
                )));
            };
            if mapped != &field.name || !tables.contains_key(&field.name) {
                return Err(request_error(format!(
                    "inconsistent TABLES.{} -> {mapped} in v2 provenance (#2765)",
                    field.name
                )));
            }
            if !table_names.insert(field.name.clone()) {
                return Err(request_error(format!(
                    "duplicate TABLES.{} entry in v2 provenance (#2765)",
                    field.name
                )));
            }
            declared_tables.insert(field.name.clone());
        }
        if table_names.is_empty() {
            return Err(request_error(
                "empty TABLES entry in CASA_RS_ASDM_PROVENANCE.INPUTS (#2765)",
            ));
        }
        leaf_inputs.push(LeafInputMeta {
            ms_name,
            observations: composed_obs,
            table_names,
        });
    }
    if declared_tables.len() != tables.len() {
        return Err(request_error(
            "v2 ASDM provenance does not account for all ASDM_* tables on MAIN (#2765)",
        ));
    }

    admit_prior_rows_memory(ledger, &row_map_table)?;
    let prior_rows = read_prior_rows(&row_map_table, &leaf_inputs, &tables)?;
    Ok(vec![LogicalNamespace {
        tables,
        leaf_inputs,
        prior_rows: Some(prior_rows),
    }])
}

fn read_prior_rows(
    table: &Table,
    leaf_inputs: &[LeafInputMeta],
    tables: &BTreeMap<String, Table>,
) -> Result<Vec<PriorRowMap>, ObservationError> {
    let mut table_indices: BTreeMap<&str, usize> = BTreeMap::new();
    let mut covered: Vec<(&str, Vec<bool>)> = Vec::with_capacity(tables.len());
    for (idx, (name, t)) in tables.iter().enumerate() {
        table_indices.insert(name.as_str(), idx);
        let mut flags = Vec::new();
        flags
            .try_reserve_exact(t.row_count())
            .map_err(|_| request_error("ASDM provenance coverage allocation failed (#2765)"))?;
        flags.resize(t.row_count(), false);
        covered.push((name.as_str(), flags));
    }
    let mut rows = Vec::new();
    rows.try_reserve_exact(table.row_count())
        .map_err(|_| request_error("ASDM provenance row allocation failed (#2765)"))?;
    let mut seen_sources: BTreeSet<(usize, usize, i32)> = BTreeSet::new();
    let accessor = table.row_accessor();
    for r in 0..table.row_count() {
        let rec = accessor.row(r).map_err(storage)?;
        let input_index = req_row_i32(rec, "INPUT_INDEX")?;
        let local_leaf_idx = usize::try_from(input_index.checked_sub(1).unwrap_or(-1))
            .ok()
            .filter(|&i| i < leaf_inputs.len())
            .ok_or_else(|| {
                request_error(format!(
                    "out-of-range INPUT_INDEX {input_index} in {ASDM_PROVENANCE_ROWS_TABLE} (#2765)"
                ))
            })?;
        let source_ms = req_row_string(rec, "SOURCE_MS")?;
        if source_ms != leaf_inputs[local_leaf_idx].ms_name {
            return Err(request_error(format!(
                "SOURCE_MS mismatch in {ASDM_PROVENANCE_ROWS_TABLE} row {r} (#2765)"
            )));
        }
        let table_name = req_row_string(rec, "TABLE_NAME")?;
        if !leaf_inputs[local_leaf_idx]
            .table_names
            .contains(&table_name)
        {
            return Err(request_error(format!(
                "undeclared table {table_name} in {ASDM_PROVENANCE_ROWS_TABLE} row {r} (#2765)"
            )));
        }
        let orig_source_row = req_row_i32(rec, "SOURCE_ROW")?;
        let mid_output_row_i32 = req_row_i32(rec, "OUTPUT_ROW")?;
        let mid_output_row = usize::try_from(mid_output_row_i32).map_err(|_| {
            request_error(format!(
                "negative OUTPUT_ROW {mid_output_row_i32} in {ASDM_PROVENANCE_ROWS_TABLE} (#2765)"
            ))
        })?;
        let table_idx = *table_indices.get(table_name.as_str()).ok_or_else(|| {
            request_error(format!(
                "unknown table {table_name} in {ASDM_PROVENANCE_ROWS_TABLE} (#2765)"
            ))
        })?;
        let flags = &mut covered[table_idx].1;
        if orig_source_row < 0 || mid_output_row >= flags.len() {
            return Err(request_error(format!(
                "out-of-bounds row mapping in {ASDM_PROVENANCE_ROWS_TABLE} row {r} (#2765)"
            )));
        }
        if !seen_sources.insert((local_leaf_idx, table_idx, orig_source_row)) {
            return Err(request_error(format!(
                "duplicate source row mapping ({input_index}, {table_name}, {orig_source_row}) in {ASDM_PROVENANCE_ROWS_TABLE} (#2765)"
            )));
        }
        flags[mid_output_row] = true;
        let orig_source_id = req_row_string(rec, "SOURCE_ID")?;
        let _ = req_row_string(rec, "OUTPUT_ID")?;
        let prior_deduplicated = req_row_bool(rec, "DEDUPLICATED")?;
        rows.push(PriorRowMap {
            local_leaf_idx,
            source_ms,
            table_name,
            orig_source_row,
            mid_output_row,
            orig_source_id,
            prior_deduplicated,
        });
    }
    for (name, flags) in covered {
        if flags.iter().any(|seen| !*seen) {
            return Err(request_error(format!(
                "{ASDM_PROVENANCE_ROWS_TABLE} does not cover every row of {name} (#2765)"
            )));
        }
    }
    Ok(rows)
}

/// Write merged v2 provenance (`CASA_RS_ASDM_PROVENANCE_ROWS` subtable +
/// `CASA_RS_ASDM_PROVENANCE` MAIN keyword) into `stage` and `main`.
pub(super) fn write_provenance(
    main: &mut RecordValue,
    stage: &Path,
    namespaces: &[LogicalNamespace],
    mappings: &[NamespaceRowMapping],
) -> Result<(), ObservationError> {
    let mut inputs_rec = RecordValue::default();
    let mut ns_leaf_offsets = Vec::with_capacity(namespaces.len());
    let mut global_idx = 0usize;
    for ns in namespaces {
        ns_leaf_offsets.push(global_idx);
        for leaf in &ns.leaf_inputs {
            global_idx = global_idx
                .checked_add(1)
                .ok_or_else(|| request_error("ASDM provenance input index overflow"))?;
            let key = format!("INPUT_{global_idx}");
            let mut obs_rec = RecordValue::default();
            for (&src, &dst) in &leaf.observations {
                obs_rec.upsert(
                    format!("OBSERVATION_{src}"),
                    Value::Scalar(ScalarValue::Int32(dst)),
                );
            }
            let mut tables_rec = RecordValue::default();
            for name in &leaf.table_names {
                tables_rec.upsert(name, string_val(name));
            }
            let mut entry = RecordValue::default();
            entry.upsert("MS", string_val(&leaf.ms_name));
            entry.upsert("OBSERVATIONS", Value::Record(obs_rec));
            entry.upsert("TABLES", Value::Record(tables_rec));
            inputs_rec.upsert(key, Value::Record(entry));
        }
    }

    let mut row_table = Table::with_schema(provenance_rows_schema()?);
    let has_prior = namespaces.iter().any(|ns| ns.prior_rows.is_some());
    // Index namespace mappings by (ns_idx, table_name, source_row) only when v2 composition runs.
    let mut by_ns_row: BTreeMap<(usize, &str, usize), &NamespaceRowMapping> = BTreeMap::new();
    let mut by_ns: Vec<Vec<&NamespaceRowMapping>> = vec![Vec::new(); namespaces.len()];
    for m in mappings {
        if has_prior && namespaces[m.ns_idx].prior_rows.is_some() {
            by_ns_row.insert((m.ns_idx, m.table_name.as_str(), m.source_row), m);
        } else {
            by_ns[m.ns_idx].push(m);
        }
    }

    // Emit rows in deterministic namespace / table / row order.
    for (ns_idx, ns) in namespaces.iter().enumerate() {
        let base_leaf = ns_leaf_offsets[ns_idx];
        if let Some(prior) = &ns.prior_rows {
            for p in prior {
                let mapped = by_ns_row
                    .get(&(ns_idx, p.table_name.as_str(), p.mid_output_row))
                    .ok_or_else(|| {
                        request_error(format!(
                            "internal provenance composition gap for {} row {} (#2765)",
                            p.table_name, p.mid_output_row
                        ))
                    })?;
                let input_index = base_leaf
                    .checked_add(p.local_leaf_idx)
                    .and_then(|v| v.checked_add(1))
                    .and_then(|v| i32::try_from(v).ok())
                    .ok_or_else(|| request_error("ASDM provenance input index overflow"))?;
                let out_row = i32::try_from(mapped.output_row)
                    .map_err(|_| request_error("ASDM provenance row index overflow"))?;
                append_prov_row(
                    &mut row_table,
                    input_index,
                    &p.source_ms,
                    &p.table_name,
                    p.orig_source_row,
                    out_row,
                    &p.orig_source_id,
                    &mapped.output_id,
                    p.prior_deduplicated || mapped.deduplicated,
                )?;
            }
        } else {
            let input_index = base_leaf
                .checked_add(1)
                .and_then(|v| i32::try_from(v).ok())
                .ok_or_else(|| request_error("ASDM provenance input index overflow"))?;
            let ms_name = &ns.leaf_inputs[0].ms_name;
            for m in &by_ns[ns_idx] {
                let src_row = i32::try_from(m.source_row)
                    .map_err(|_| request_error("ASDM provenance row index overflow"))?;
                let out_row = i32::try_from(m.output_row)
                    .map_err(|_| request_error("ASDM provenance row index overflow"))?;
                append_prov_row(
                    &mut row_table,
                    input_index,
                    ms_name,
                    &m.table_name,
                    src_row,
                    out_row,
                    &m.source_id,
                    &m.output_id,
                    m.deduplicated,
                )?;
            }
        }
    }

    let target = stage.join(ASDM_PROVENANCE_ROWS_TABLE);
    row_table
        .save(crate::ms::measurement_set_table_options(&target))
        .map_err(storage)?;
    main.upsert(
        ASDM_PROVENANCE_ROWS_TABLE,
        Value::table_ref(strip_directory(&target, stage)),
    );

    let mut prov = RecordValue::default();
    prov.upsert(
        "VERSION",
        Value::Scalar(ScalarValue::Int32(PROVENANCE_VERSION)),
    );
    prov.upsert("MODE", string_val("merged"));
    prov.upsert("ROW_MAP_TABLE", string_val(ASDM_PROVENANCE_ROWS_TABLE));
    prov.upsert("INPUTS", Value::Record(inputs_rec));
    main.upsert(ASDM_PROVENANCE_KEYWORD, Value::Record(prov));
    Ok(())
}

fn provenance_rows_schema() -> Result<TableSchema, ObservationError> {
    TableSchema::new(vec![
        ColumnSchema::scalar("INPUT_INDEX", PrimitiveType::Int32),
        ColumnSchema::scalar("SOURCE_MS", PrimitiveType::String),
        ColumnSchema::scalar("TABLE_NAME", PrimitiveType::String),
        ColumnSchema::scalar("SOURCE_ROW", PrimitiveType::Int32),
        ColumnSchema::scalar("OUTPUT_ROW", PrimitiveType::Int32),
        ColumnSchema::scalar("SOURCE_ID", PrimitiveType::String),
        ColumnSchema::scalar("OUTPUT_ID", PrimitiveType::String),
        ColumnSchema::scalar("DEDUPLICATED", PrimitiveType::Bool),
    ])
    .map_err(storage)
}

#[allow(clippy::too_many_arguments)]
fn append_prov_row(
    table: &mut Table,
    input_index: i32,
    source_ms: &str,
    table_name: &str,
    source_row: i32,
    output_row: i32,
    source_id: &str,
    output_id: &str,
    deduplicated: bool,
) -> Result<(), ObservationError> {
    table
        .add_row(RecordValue::new(vec![
            RecordField::new(
                "INPUT_INDEX",
                Value::Scalar(ScalarValue::Int32(input_index)),
            ),
            RecordField::new("SOURCE_MS", string_val(source_ms)),
            RecordField::new("TABLE_NAME", string_val(table_name)),
            RecordField::new("SOURCE_ROW", Value::Scalar(ScalarValue::Int32(source_row))),
            RecordField::new("OUTPUT_ROW", Value::Scalar(ScalarValue::Int32(output_row))),
            RecordField::new("SOURCE_ID", string_val(source_id)),
            RecordField::new("OUTPUT_ID", string_val(output_id)),
            RecordField::new(
                "DEDUPLICATED",
                Value::Scalar(ScalarValue::Bool(deduplicated)),
            ),
        ]))
        .map_err(storage)
}

/// Open a local flat ASDM subtable, rejecting non-local paths, symlinks,
/// nested subdirectories, and embedded table links.
pub(super) fn open_local_asdm_table(
    input_root: &Path,
    stored_dir_name: &str,
    link: &str,
    display_name: &str,
) -> Result<Table, ObservationError> {
    if !is_single_normal_component(stored_dir_name) {
        return Err(request_error(format!(
            "non-local ASDM table {display_name} (#2765)"
        )));
    }
    let source = add_directory(link, input_root);
    if source != input_root.join(stored_dir_name)
        || !source.symlink_metadata().map_err(storage)?.is_dir()
    {
        return Err(request_error(format!(
            "non-local ASDM table {display_name} (#2765)"
        )));
    }
    for entry in source.read_dir().map_err(storage)? {
        if !entry
            .map_err(storage)?
            .file_type()
            .map_err(storage)?
            .is_file()
        {
            return Err(request_error(format!(
                "non-flat ASDM table {display_name} (#2765)"
            )));
        }
    }
    let table = crate::held_subtable_reader(&source).map_err(storage)?;
    if has_links(table.keywords())
        || table.schema().is_some_and(|s| {
            s.columns()
                .iter()
                .any(|c| table.column_keywords(c.name()).is_some_and(has_links))
        })
    {
        return Err(request_error(format!(
            "linked ASDM table {display_name} (#2765)"
        )));
    }
    Ok(table)
}

fn is_single_normal_component(name: &str) -> bool {
    let mut comps = Path::new(name).components();
    matches!(comps.next(), Some(Component::Normal(_))) && comps.next().is_none()
}

fn is_canonical_positive_int(s: &str) -> bool {
    !s.is_empty() && !s.starts_with('0') && s.bytes().all(|b| b.is_ascii_digit())
}

fn is_canonical_non_neg_int(s: &str) -> bool {
    s == "0" || is_canonical_positive_int(s)
}

fn is_valid_v1_stored_kw(stored_kw: &str, orig_name: &str) -> bool {
    if stored_kw == orig_name {
        return true;
    }
    let Some(rest) = stored_kw.strip_prefix(SEPARATED_PREFIX) else {
        return false;
    };
    let Some((digits, suffix)) = rest.split_once('_') else {
        return false;
    };
    is_canonical_positive_int(digits) && suffix == orig_name
}

fn has_links(record: &RecordValue) -> bool {
    record.fields().iter().any(|field| match &field.value {
        Value::TableRef(_) => true,
        Value::Record(child) => has_links(child),
        _ => false,
    })
}

fn build_obs_map(pairs: &[(i32, i32)]) -> Result<BTreeMap<i32, i32>, ObservationError> {
    let mut map = BTreeMap::new();
    for &(src, dst) in pairs {
        if let Some(&prev) = map.get(&src)
            && prev != dst
        {
            return Err(request_error(format!(
                "ambiguous observation mapping {src} -> {prev} vs {dst} (#2765)"
            )));
        }
        map.insert(src, dst);
    }
    Ok(map)
}

fn compose_observations(
    obs_rec: &RecordValue,
    outer: &BTreeMap<i32, i32>,
) -> Result<BTreeMap<i32, i32>, ObservationError> {
    let mut composed = BTreeMap::new();
    for field in obs_rec.fields() {
        let Some(orig_str) = field.name.strip_prefix("OBSERVATION_") else {
            return Err(request_error(format!(
                "invalid OBSERVATIONS key {} in CASA_RS_ASDM_PROVENANCE (#2765)",
                field.name
            )));
        };
        if !is_canonical_non_neg_int(orig_str) {
            return Err(request_error(format!(
                "invalid OBSERVATIONS key {} in CASA_RS_ASDM_PROVENANCE (#2765)",
                field.name
            )));
        }
        let orig: i32 = orig_str.parse().map_err(|_| {
            request_error(format!(
                "invalid OBSERVATIONS key {} in CASA_RS_ASDM_PROVENANCE (#2765)",
                field.name
            ))
        })?;
        let Value::Scalar(ScalarValue::Int32(mid)) = field.value else {
            return Err(request_error(format!(
                "invalid OBSERVATIONS value for {} in CASA_RS_ASDM_PROVENANCE (#2765)",
                field.name
            )));
        };
        let dest = *outer.get(&mid).ok_or_else(|| {
            request_error(format!(
                "unmapped observation {mid} while migrating CASA_RS_ASDM_PROVENANCE (#2765)"
            ))
        })?;
        if composed.insert(orig, dest).is_some() {
            return Err(request_error(format!(
                "duplicate OBSERVATIONS key {} in CASA_RS_ASDM_PROVENANCE (#2765)",
                field.name
            )));
        }
    }
    Ok(composed)
}

fn parse_numbered_inputs(
    record: &RecordValue,
) -> Result<Vec<(usize, &RecordValue)>, ObservationError> {
    let mut entries = Vec::with_capacity(record.fields().len());
    let mut seen = BTreeSet::new();
    for field in record.fields() {
        let Some(num_str) = field.name.strip_prefix("INPUT_") else {
            return Err(request_error(format!(
                "unexpected key {} in CASA_RS_ASDM_PROVENANCE (#2765)",
                field.name
            )));
        };
        let num: usize = is_canonical_positive_int(num_str)
            .then(|| num_str.parse().ok())
            .flatten()
            .filter(|&n| n >= 1)
            .ok_or_else(|| {
                request_error(format!(
                    "invalid input key {} in CASA_RS_ASDM_PROVENANCE (#2765)",
                    field.name
                ))
            })?;
        if !seen.insert(num) {
            return Err(request_error(format!(
                "duplicate input key {} in CASA_RS_ASDM_PROVENANCE (#2765)",
                field.name
            )));
        }
        let Value::Record(child) = &field.value else {
            return Err(request_error(format!(
                "invalid {} record in CASA_RS_ASDM_PROVENANCE (#2765)",
                field.name
            )));
        };
        entries.push((num, child));
    }
    entries.sort_by_key(|(num, _)| *num);
    Ok(entries)
}

fn basename(path: &Path) -> Result<String, ObservationError> {
    path.file_name()
        .and_then(|v| v.to_str())
        .map(ToOwned::to_owned)
        .ok_or_else(|| request_error("missing UTF-8 MS basename for ASDM provenance"))
}

fn string_val(value: &str) -> Value {
    Value::Scalar(ScalarValue::String(value.to_owned()))
}

fn req_string(rec: &RecordValue, key: &str, ctx: &str) -> Result<String, ObservationError> {
    match rec.get(key) {
        Some(Value::Scalar(ScalarValue::String(s))) => Ok(s.clone()),
        _ => Err(request_error(format!(
            "missing or invalid {key} in {ctx} (#2765)"
        ))),
    }
}

fn req_record<'a>(
    rec: &'a RecordValue,
    key: &str,
    ctx: &str,
) -> Result<&'a RecordValue, ObservationError> {
    match rec.get(key) {
        Some(Value::Record(child)) => Ok(child),
        _ => Err(request_error(format!(
            "missing or invalid {key} in {ctx} (#2765)"
        ))),
    }
}

fn req_row_i32(rec: &RecordValue, key: &str) -> Result<i32, ObservationError> {
    match rec.get(key) {
        Some(Value::Scalar(ScalarValue::Int32(v))) => Ok(*v),
        _ => Err(request_error(format!(
            "missing or invalid {key} in {ASDM_PROVENANCE_ROWS_TABLE} (#2765)"
        ))),
    }
}

fn req_row_string(rec: &RecordValue, key: &str) -> Result<String, ObservationError> {
    match rec.get(key) {
        Some(Value::Scalar(ScalarValue::String(s))) => Ok(s.clone()),
        _ => Err(request_error(format!(
            "missing or invalid {key} in {ASDM_PROVENANCE_ROWS_TABLE} (#2765)"
        ))),
    }
}

fn req_row_bool(rec: &RecordValue, key: &str) -> Result<bool, ObservationError> {
    match rec.get(key) {
        Some(Value::Scalar(ScalarValue::Bool(v))) => Ok(*v),
        _ => Err(request_error(format!(
            "missing or invalid {key} in {ASDM_PROVENANCE_ROWS_TABLE} (#2765)"
        ))),
    }
}
