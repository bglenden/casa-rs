// SPDX-License-Identifier: LGPL-3.0-or-later
//! Topological and SCC relational merge engine for MSv2 `ASDM_*` subtables.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use casa_core::{ArrayValue, RecordValue, ScalarValue, Value};
use casa_observation::ObservationError;
use casa_tables::{Table, TableSchema, strip_directory};

use super::canonical::CanonicalBytes;
use super::provenance::{LogicalNamespace, NamespaceRowMapping};
use super::registry::{
    BoundColumn, ColumnRole, Domain, ParsedTag, SCC_LAYERS, TableRule, lookup_table, parse_tag,
};
use crate::observation_io::creation::msv2_ancillary::empty_like;
use crate::observation_io::update::{request_error, storage};

/// Validated metadata shared across all inputs carrying a given `ASDM_*` table.
struct TableMeta<'a> {
    rule: &'static TableRule,
    template: &'a Table,
    schema: &'a TableSchema,
    bound_cols: Vec<BoundColumn>,
    composite_key: Option<Vec<String>>,
}

/// Per-domain numeric ID allocator.
///
/// Preserves the first introducing input's numeric ID whenever unused; on
/// collision allocates strictly above the current maximum so remapped IDs
/// stay deterministic, monotonic, and idempotent across repeated merges.
#[derive(Default)]
struct IdAllocator {
    used: BTreeMap<Domain, BTreeSet<u32>>,
    max_used: BTreeMap<Domain, u32>,
    zero_reserved: BTreeSet<Domain>,
}

impl IdAllocator {
    fn reserve_zero(&mut self, domain: Domain) {
        self.zero_reserved.insert(domain);
    }

    fn allocate(&mut self, domain: Domain, preferred: u32) -> Result<u32, ObservationError> {
        let reserved_zero = self.zero_reserved.contains(&domain);
        let used = self.used.entry(domain).or_default();
        let chosen = if (preferred != 0 || !reserved_zero) && !used.contains(&preferred) {
            preferred
        } else {
            let mut candidate = match self.max_used.get(&domain) {
                Some(&m) => m
                    .checked_add(1)
                    .ok_or_else(|| request_error("ASDM identifier overflow (#2765)"))?,
                None => u32::from(reserved_zero),
            };
            while used.contains(&candidate) || (candidate == 0 && reserved_zero) {
                candidate = candidate
                    .checked_add(1)
                    .ok_or_else(|| request_error("ASDM identifier overflow (#2765)"))?;
            }
            candidate
        };
        if !domain.is_tag_domain() && i32::try_from(chosen).is_err() {
            return Err(request_error(format!(
                "ASDM integer identifier overflow in {} (#2765)",
                domain.table_name()
            )));
        }
        used.insert(chosen);
        let max_slot = self.max_used.entry(domain).or_insert(chosen);
        if chosen > *max_slot {
            *max_slot = chosen;
        }
        Ok(chosen)
    }
}

struct MergeState<'a> {
    namespaces: &'a [LogicalNamespace],
    metas: BTreeMap<String, TableMeta<'a>>,
    backed: BTreeSet<Domain>,
    defined_ids: BTreeMap<(usize, Domain), BTreeSet<u32>>,
    resolved: BTreeMap<(usize, Domain, u32), u32>,
    allocator: IdAllocator,
    provenance_rows: Vec<NamespaceRowMapping>,
}

/// Merge all validated [`LogicalNamespace`]s into conventional `ASDM_*`
/// subtables inside `stage`, updating `main` keywords and returning row-level
/// provenance mappings for every input row.
pub(super) fn merge_namespaces(
    main: &mut RecordValue,
    stage: &Path,
    namespaces: &[LogicalNamespace],
) -> Result<Vec<NamespaceRowMapping>, ObservationError> {
    let metas = validate_schemas(namespaces)?;
    let mut state = MergeState {
        namespaces,
        metas,
        backed: BTreeSet::new(),
        defined_ids: BTreeMap::new(),
        resolved: BTreeMap::new(),
        allocator: IdAllocator::default(),
        provenance_rows: Vec::new(),
    };
    state.collect_defined_ids()?;
    state.detect_unset_optional_zeros()?;
    state.resolve_unbacked_domains()?;
    for &scc in SCC_LAYERS {
        state.solve_scc(scc, main, stage)?;
    }
    state.merge_leaf_tables(main, stage)?;
    Ok(state.provenance_rows)
}

type EntityIndex = BTreeMap<(usize, Domain, u32), usize>;

/// Validate cross-input ASDM schemas during planning without exposing internal metadata.
pub(super) fn check_schemas(namespaces: &[LogicalNamespace]) -> Result<(), ObservationError> {
    validate_schemas(namespaces).map(|_| ())
}

/// Validate that every present `ASDM_*` table is supported and has identical
/// schemas and column keywords across all inputs that carry it.
fn validate_schemas<'a>(
    namespaces: &'a [LogicalNamespace],
) -> Result<BTreeMap<String, TableMeta<'a>>, ObservationError> {
    let mut metas: BTreeMap<String, TableMeta<'a>> = BTreeMap::new();
    for ns in namespaces {
        for (name, table) in &ns.tables {
            let rule = lookup_table(name)
                .ok_or_else(|| request_error(format!("unsupported ASDM table {name} (#2765)")))?;
            let schema = table
                .schema()
                .ok_or_else(|| request_error(format!("missing schema in {name} (#2765)")))?;
            if let Some(existing) = metas.get(name) {
                check_compatible(existing.template, table, name)?;
            } else {
                let bound_cols = rule.bind_schema(schema)?;
                let composite_key = rule.resolve_composite_key(schema);
                metas.insert(
                    name.clone(),
                    TableMeta {
                        rule,
                        template: table,
                        schema,
                        bound_cols,
                        composite_key,
                    },
                );
            }
        }
    }
    Ok(metas)
}

fn check_compatible(a: &Table, b: &Table, name: &str) -> Result<(), ObservationError> {
    let schema = a
        .schema()
        .ok_or_else(|| request_error(format!("missing {name} schema (#2765)")))?;
    if b.schema() != Some(schema)
        || schema
            .columns()
            .iter()
            .any(|c| a.column_keywords(c.name()) != b.column_keywords(c.name()))
    {
        return Err(request_error(format!(
            "incompatible {name} subtable schemas or column keywords (#2765)"
        )));
    }
    Ok(())
}

impl<'a> MergeState<'a> {
    fn collect_defined_ids(&mut self) -> Result<(), ObservationError> {
        for (&_, meta) in &self.metas {
            let Some(domain) = meta.rule.defines else {
                continue;
            };
            self.backed.insert(domain);
            let pk_col = pk_column(&meta.bound_cols)?;
            for (ns_idx, ns) in self.namespaces.iter().enumerate() {
                let Some(table) = ns.tables.get(meta.rule.name) else {
                    continue;
                };
                let entry = self.defined_ids.entry((ns_idx, domain)).or_default();
                let accessor = table.row_accessor();
                for r in 0..table.row_count() {
                    let row = accessor.row(r).map_err(storage)?;
                    let (raw_id, _) = extract_pk(row, pk_col, domain, meta.rule.name, r)?;
                    if !entry.insert(raw_id) && meta.rule.single_row_per_id {
                        return Err(request_error(format!(
                            "duplicate {} primary identifier {} in input {} (#2765)",
                            meta.rule.name,
                            domain.format_id(raw_id),
                            ns_idx + 1
                        )));
                    }
                }
            }
        }
        Ok(())
    }

    fn detect_unset_optional_zeros(&mut self) -> Result<(), ObservationError> {
        let mut to_reserve = Vec::new();
        for (name, meta) in &self.metas {
            for col in &meta.bound_cols {
                let ColumnRole::ForeignKey {
                    targets,
                    optional: true,
                } = col.role
                else {
                    continue;
                };
                if col.is_string || targets.len() != 1 {
                    continue;
                }
                let target = targets[0];
                if !self.backed.contains(&target) {
                    continue;
                }
                for (ns_idx, ns) in self.namespaces.iter().enumerate() {
                    let Some(table) = ns.tables.get(name) else {
                        continue;
                    };
                    if self
                        .defined_ids
                        .get(&(ns_idx, target))
                        .is_some_and(|set| set.contains(&0))
                    {
                        continue;
                    }
                    let accessor = table.row_accessor();
                    for r in 0..table.row_count() {
                        let row = accessor.row(r).map_err(storage)?;
                        if cell_contains_zero(row.get(&col.name), col.is_array)? {
                            to_reserve.push(target);
                            break;
                        }
                    }
                }
            }
        }
        for target in to_reserve {
            self.allocator.reserve_zero(target);
        }
        Ok(())
    }

    fn resolve_unbacked_domains(&mut self) -> Result<(), ObservationError> {
        let table_names: Vec<String> = self.metas.keys().cloned().collect();
        for (ns_idx, ns) in self.namespaces.iter().enumerate() {
            for name in &table_names {
                let Some(table) = ns.tables.get(name) else {
                    continue;
                };
                let bound_cols = self.metas[name].bound_cols.clone();
                let accessor = table.row_accessor();
                for r in 0..table.row_count() {
                    let row = accessor.row(r).map_err(storage)?;
                    for col in &bound_cols {
                        let ColumnRole::ForeignKey { targets, optional } = col.role else {
                            continue;
                        };
                        let refs = extract_fk_refs(
                            row.get(&col.name),
                            col,
                            targets,
                            optional,
                            name,
                            r,
                            &self.backed,
                            &self.defined_ids,
                            ns_idx,
                        )?;
                        for (domain, raw_id) in refs {
                            if !self.backed.contains(&domain)
                                && !self.resolved.contains_key(&(ns_idx, domain, raw_id))
                            {
                                let out_id = self.allocator.allocate(domain, raw_id)?;
                                self.resolved.insert((ns_idx, domain, raw_id), out_id);
                            }
                        }
                    }
                }
            }
        }
        Ok(())
    }

    fn solve_scc(
        &mut self,
        scc: &[Domain],
        main: &mut RecordValue,
        stage: &Path,
    ) -> Result<(), ObservationError> {
        let backed_in_scc: Vec<Domain> = scc
            .iter()
            .copied()
            .filter(|d| self.backed.contains(d))
            .collect();
        if backed_in_scc.is_empty() {
            return Ok(());
        }
        let scc_set: BTreeSet<Domain> = backed_in_scc.iter().copied().collect();
        let (entities, entity_index) = self.build_scc_entities(&backed_in_scc, &scc_set)?;
        let classes = refine_scc_entities(&entities, &entity_index);
        for class in &classes {
            let rep = &entities[class[0]];
            let out_id = self.allocator.allocate(rep.domain, rep.raw_id)?;
            for &idx in class {
                let e = &entities[idx];
                self.resolved.insert((e.ns_idx, e.domain, e.raw_id), out_id);
            }
        }
        for &domain in &backed_in_scc {
            self.write_entity_table(domain, &entities, &classes, main, stage)?;
        }
        Ok(())
    }

    fn build_scc_entities(
        &self,
        backed_in_scc: &[Domain],
        scc_set: &BTreeSet<Domain>,
    ) -> Result<(Vec<EntityRecord>, EntityIndex), ObservationError> {
        let mut grouped: EntityIndex = BTreeMap::new();
        let mut entities: Vec<EntityRecord> = Vec::new();

        for &domain in backed_in_scc {
            let table_name = domain.table_name();
            let meta = &self.metas[table_name];
            let pk_col = pk_column(&meta.bound_cols)?;
            let in_scc_fks: Vec<&BoundColumn> = meta
                .bound_cols
                .iter()
                .filter(|c| match c.role {
                    ColumnRole::ForeignKey { targets, .. } => {
                        targets.iter().any(|t| scc_set.contains(t))
                    }
                    ColumnRole::PrimaryKey(_) => false,
                })
                .collect();
            let mut excluded_names: Vec<&str> = Vec::with_capacity(1 + in_scc_fks.len());
            excluded_names.push(&pk_col.name);
            for fk in &in_scc_fks {
                excluded_names.push(&fk.name);
            }

            for (ns_idx, ns) in self.namespaces.iter().enumerate() {
                let Some(table) = ns.tables.get(table_name) else {
                    continue;
                };
                let accessor = table.row_accessor();
                for r in 0..table.row_count() {
                    let row = accessor.row(r).map_err(storage)?;
                    let (raw_id, src_id_str) = extract_pk(row, pk_col, domain, table_name, r)?;
                    let mut rewritten_outside = row.clone();
                    for col in &meta.bound_cols {
                        let ColumnRole::ForeignKey { targets, optional } = col.role else {
                            continue;
                        };
                        if targets.iter().any(|t| scc_set.contains(t)) {
                            continue;
                        }
                        self.rewrite_fk_cell(
                            &mut rewritten_outside,
                            col,
                            targets,
                            optional,
                            table_name,
                            r,
                            ns_idx,
                        )?;
                    }
                    let (base_sig, payload_cols) = CanonicalBytes::from_row_excluding(
                        &rewritten_outside,
                        meta.schema,
                        &excluded_names,
                    );
                    let mut raw_in_scc_refs = Vec::with_capacity(in_scc_fks.len());
                    let mut any_in_scc_ref = false;
                    for fk in &in_scc_fks {
                        let ColumnRole::ForeignKey { targets, optional } = fk.role else {
                            unreachable!()
                        };
                        let refs = extract_fk_refs(
                            rewritten_outside.get(&fk.name),
                            fk,
                            targets,
                            optional,
                            table_name,
                            r,
                            &self.backed,
                            &self.defined_ids,
                            ns_idx,
                        )?;
                        let mut col_refs = Vec::with_capacity(refs.len());
                        for (tdom, tid) in refs {
                            if scc_set.contains(&tdom) {
                                if !self
                                    .defined_ids
                                    .get(&(ns_idx, tdom))
                                    .is_some_and(|set| set.contains(&tid))
                                {
                                    return Err(request_error(format!(
                                        "unresolved ASDM reference {} in {table_name}.{} row {r} (#2765)",
                                        tdom.format_id(tid),
                                        fk.name
                                    )));
                                }
                                any_in_scc_ref = true;
                                col_refs.push((tdom, tid));
                            }
                        }
                        raw_in_scc_refs.push(col_refs);
                    }
                    let has_payload = payload_cols > 0 || any_in_scc_ref;
                    let key = (ns_idx, domain, raw_id);
                    let entity_idx = if let Some(&idx) = grouped.get(&key) {
                        idx
                    } else {
                        let idx = entities.len();
                        grouped.insert(key, idx);
                        entities.push(EntityRecord {
                            ns_idx,
                            domain,
                            raw_id,
                            src_id_str: src_id_str.clone(),
                            first_src_row: r,
                            has_payload,
                            rows: Vec::new(),
                        });
                        idx
                    };
                    entities[entity_idx].has_payload |= has_payload;
                    entities[entity_idx].rows.push(EntityRow {
                        src_row: r,
                        base_sig,
                        raw_in_scc_refs,
                        raw_row: row.clone(),
                    });
                }
            }
        }
        Ok((entities, grouped))
    }

    fn write_entity_table(
        &mut self,
        domain: Domain,
        entities: &[EntityRecord],
        classes: &[Vec<usize>],
        main: &mut RecordValue,
        stage: &Path,
    ) -> Result<(), ObservationError> {
        let table_name = domain.table_name();
        let meta = &self.metas[table_name];
        let pk_col = pk_column(&meta.bound_cols)?.clone();
        let bound_cols = meta.bound_cols.clone();
        let schema = meta.schema;
        let composite_key = meta.composite_key.clone();
        let mut output = empty_like(meta.template)?;
        let mut seen_pks: BTreeMap<CanonicalBytes, CanonicalBytes> = BTreeMap::new();

        for class in classes {
            let rep = &entities[class[0]];
            if rep.domain != domain {
                continue;
            }
            let out_id = self.resolved[&(rep.ns_idx, domain, rep.raw_id)];
            let out_id_str = domain.format_id(out_id);
            let mut rep_row_map: BTreeMap<CanonicalBytes, Vec<usize>> = BTreeMap::new();
            for erow in &rep.rows {
                let mut row = erow.raw_row.clone();
                rewrite_pk_cell(&mut row, &pk_col, domain, out_id, table_name, erow.src_row)?;
                for col in &bound_cols {
                    if let ColumnRole::ForeignKey { targets, optional } = col.role {
                        self.rewrite_fk_cell(
                            &mut row,
                            col,
                            targets,
                            optional,
                            table_name,
                            erow.src_row,
                            rep.ns_idx,
                        )?;
                    }
                }
                let full_bytes = CanonicalBytes::from_full_row(&row, schema);
                if let Some(pk_cols) = &composite_key {
                    let pk_bytes =
                        CanonicalBytes::from_columns(&row, pk_cols.iter().map(String::as_str));
                    if let Some(prev) = seen_pks.get(&pk_bytes)
                        && prev != &full_bytes
                    {
                        return Err(request_error(format!(
                            "conflicting composite primary key in {table_name} (#2765)"
                        )));
                    }
                    seen_pks.insert(pk_bytes, full_bytes.clone());
                }
                let out_row = output.row_count();
                output.add_row(row).map_err(storage)?;
                rep_row_map.entry(full_bytes).or_default().push(out_row);
                self.provenance_rows.push(NamespaceRowMapping {
                    ns_idx: rep.ns_idx,
                    table_name: table_name.to_owned(),
                    source_row: erow.src_row,
                    output_row: out_row,
                    source_id: rep.src_id_str.clone(),
                    output_id: out_id_str.clone(),
                    deduplicated: false,
                });
            }

            for &dup_idx in &class[1..] {
                let dup = &entities[dup_idx];
                let mut matched_counts: BTreeMap<CanonicalBytes, usize> = BTreeMap::new();
                for erow in &dup.rows {
                    let mut row = erow.raw_row.clone();
                    rewrite_pk_cell(&mut row, &pk_col, domain, out_id, table_name, erow.src_row)?;
                    for col in &bound_cols {
                        if let ColumnRole::ForeignKey { targets, optional } = col.role {
                            self.rewrite_fk_cell(
                                &mut row,
                                col,
                                targets,
                                optional,
                                table_name,
                                erow.src_row,
                                dup.ns_idx,
                            )?;
                        }
                    }
                    let full_bytes = CanonicalBytes::from_full_row(&row, schema);
                    let slot = matched_counts.entry(full_bytes.clone()).or_insert(0);
                    let out_rows = rep_row_map.get(&full_bytes).ok_or_else(|| {
                        request_error(format!(
                            "internal deduplication mismatch in {table_name} (#2765)"
                        ))
                    })?;
                    let out_row = out_rows[(*slot).min(out_rows.len() - 1)];
                    *slot += 1;
                    self.provenance_rows.push(NamespaceRowMapping {
                        ns_idx: dup.ns_idx,
                        table_name: table_name.to_owned(),
                        source_row: erow.src_row,
                        output_row: out_row,
                        source_id: dup.src_id_str.clone(),
                        output_id: out_id_str.clone(),
                        deduplicated: true,
                    });
                }
            }
        }

        let target = stage.join(table_name);
        output
            .save(crate::ms::measurement_set_table_options(&target))
            .map_err(storage)?;
        main.upsert(
            table_name,
            Value::table_ref(strip_directory(&target, stage)),
        );
        Ok(())
    }

    fn merge_leaf_tables(
        &mut self,
        main: &mut RecordValue,
        stage: &Path,
    ) -> Result<(), ObservationError> {
        let leaf_names: Vec<String> = self
            .metas
            .iter()
            .filter(|(_, m)| m.rule.defines.is_none())
            .map(|(n, _)| n.clone())
            .collect();
        for name in leaf_names {
            let meta = &self.metas[&name];
            let bound_cols = meta.bound_cols.clone();
            let schema = meta.schema;
            let composite_key = meta.composite_key.clone();
            let mut output = empty_like(meta.template)?;
            let mut seen_pks: BTreeMap<CanonicalBytes, (BTreeSet<usize>, CanonicalBytes, usize)> =
                BTreeMap::new();
            let mut seen_rows: BTreeMap<CanonicalBytes, Vec<(usize, BTreeSet<usize>)>> =
                BTreeMap::new();

            for (ns_idx, ns) in self.namespaces.iter().enumerate() {
                let Some(table) = ns.tables.get(&name) else {
                    continue;
                };
                let accessor = table.row_accessor();
                for r in 0..table.row_count() {
                    let mut row = accessor.row(r).map_err(storage)?.clone();
                    for col in &bound_cols {
                        if let ColumnRole::ForeignKey { targets, optional } = col.role {
                            self.rewrite_fk_cell(
                                &mut row, col, targets, optional, &name, r, ns_idx,
                            )?;
                        }
                    }
                    let full_bytes = CanonicalBytes::from_full_row(&row, schema);
                    let (out_row, deduplicated) = if let Some(pk_cols) = &composite_key {
                        let pk_bytes =
                            CanonicalBytes::from_columns(&row, pk_cols.iter().map(String::as_str));
                        if let Some((owners, existing_full, existing_row)) =
                            seen_pks.get_mut(&pk_bytes)
                        {
                            if existing_full == &full_bytes && !owners.contains(&ns_idx) {
                                owners.insert(ns_idx);
                                (*existing_row, true)
                            } else {
                                return Err(request_error(format!(
                                    "conflicting composite primary key in {name} (#2765)"
                                )));
                            }
                        } else {
                            let idx = output.row_count();
                            output.add_row(row).map_err(storage)?;
                            let mut owners = BTreeSet::new();
                            owners.insert(ns_idx);
                            seen_pks.insert(pk_bytes, (owners, full_bytes, idx));
                            (idx, false)
                        }
                    } else {
                        let entries = seen_rows.entry(full_bytes).or_default();
                        if let Some((existing_row, owners)) =
                            entries.iter_mut().find(|(_, o)| !o.contains(&ns_idx))
                        {
                            owners.insert(ns_idx);
                            (*existing_row, true)
                        } else {
                            let idx = output.row_count();
                            output.add_row(row).map_err(storage)?;
                            let mut owners = BTreeSet::new();
                            owners.insert(ns_idx);
                            entries.push((idx, owners));
                            (idx, false)
                        }
                    };
                    self.provenance_rows.push(NamespaceRowMapping {
                        ns_idx,
                        table_name: name.clone(),
                        source_row: r,
                        output_row: out_row,
                        source_id: String::new(),
                        output_id: String::new(),
                        deduplicated,
                    });
                }
            }

            let target = stage.join(&name);
            output
                .save(crate::ms::measurement_set_table_options(&target))
                .map_err(storage)?;
            main.upsert(&name, Value::table_ref(strip_directory(&target, stage)));
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn rewrite_fk_cell(
        &self,
        row: &mut RecordValue,
        col: &BoundColumn,
        targets: &[Domain],
        optional: bool,
        table_name: &str,
        row_idx: usize,
        ns_idx: usize,
    ) -> Result<(), ObservationError> {
        let ctx = format!("{table_name}.{} row {row_idx}", col.name);
        let Some(value) = row.get_mut(&col.name) else {
            if optional && col.is_array {
                return Ok(());
            }
            return Err(request_error(format!(
                "missing required ASDM reference column {ctx} (#2765)"
            )));
        };
        let allow_bare = targets.len() == 1 && !targets[0].is_tag_domain();
        match (col.is_array, col.is_string, value) {
            (false, true, Value::Scalar(ScalarValue::String(s))) => {
                if let Some(parsed) = parse_tag(s, targets, optional, allow_bare, &ctx)? {
                    let mapped = self.lookup_resolved(ns_idx, parsed.domain, parsed.id, &ctx)?;
                    *s = parsed.format_with_id(mapped);
                }
            }
            (true, true, Value::Array(ArrayValue::String(arr))) => {
                for s in arr.iter_mut() {
                    if let Some(parsed) = parse_tag(s, targets, optional, allow_bare, &ctx)? {
                        let mapped =
                            self.lookup_resolved(ns_idx, parsed.domain, parsed.id, &ctx)?;
                        *s = parsed.format_with_id(mapped);
                    }
                }
            }
            (false, false, Value::Scalar(ScalarValue::Int32(v))) => {
                *v = self.remap_int_fk(*v, targets[0], optional, ns_idx, &ctx)?;
            }
            (true, false, Value::Array(ArrayValue::Int32(arr))) => {
                for v in arr.iter_mut() {
                    *v = self.remap_int_fk(*v, targets[0], optional, ns_idx, &ctx)?;
                }
            }
            _ => {
                return Err(request_error(format!(
                    "unexpected cell type in {ctx} (#2765)"
                )));
            }
        }
        Ok(())
    }

    fn remap_int_fk(
        &self,
        raw: i32,
        target: Domain,
        optional: bool,
        ns_idx: usize,
        ctx: &str,
    ) -> Result<i32, ObservationError> {
        if raw < 0 {
            if optional {
                return Ok(raw);
            }
            return Err(request_error(format!(
                "negative ASDM identifier {raw} in required column {ctx} (#2765)"
            )));
        }
        let u = raw as u32;
        if u == 0 && optional {
            let defined_zero = self.backed.contains(&target)
                && self
                    .defined_ids
                    .get(&(ns_idx, target))
                    .is_some_and(|set| set.contains(&0));
            if !defined_zero {
                return Ok(0);
            }
        }
        let mapped = self.lookup_resolved(ns_idx, target, u, ctx)?;
        i32::try_from(mapped)
            .map_err(|_| request_error(format!("ASDM integer ID overflow in {ctx} (#2765)")))
    }

    fn lookup_resolved(
        &self,
        ns_idx: usize,
        domain: Domain,
        raw_id: u32,
        ctx: &str,
    ) -> Result<u32, ObservationError> {
        self.resolved
            .get(&(ns_idx, domain, raw_id))
            .copied()
            .ok_or_else(|| {
                request_error(format!(
                    "unresolved ASDM reference {} in {ctx} (#2765)",
                    domain.format_id(raw_id)
                ))
            })
    }
}

struct EntityRow {
    src_row: usize,
    base_sig: CanonicalBytes,
    raw_in_scc_refs: Vec<Vec<(Domain, u32)>>,
    raw_row: RecordValue,
}

struct EntityRecord {
    ns_idx: usize,
    domain: Domain,
    raw_id: u32,
    src_id_str: String,
    first_src_row: usize,
    has_payload: bool,
    rows: Vec<EntityRow>,
}

/// Partition refinement over one strongly connected component of entity tables.
///
/// Groups genuinely identical entities across distinct input namespaces (even
/// under swapped tag numbers or mutual cycles like `imageSpectralWindowId` or
/// `SpectralWindow <-> Doppler <-> Source`), while never collapsing two
/// distinct entities within the same namespace or deduplicating zero-payload
/// opaque tables such as `ASDM_OBSERVATION`.
fn refine_scc_entities(
    entities: &[EntityRecord],
    entity_index: &BTreeMap<(usize, Domain, u32), usize>,
) -> Vec<Vec<usize>> {
    let n = entities.len();
    if n == 0 {
        return Vec::new();
    }

    // Resolve each entity's in-SCC references to entity indices once.
    let resolved_refs: Vec<Vec<Vec<Vec<usize>>>> = entities
        .iter()
        .map(|e| {
            e.rows
                .iter()
                .map(|r| {
                    r.raw_in_scc_refs
                        .iter()
                        .map(|col_refs| {
                            col_refs
                                .iter()
                                .map(|&(d, id)| entity_index[&(e.ns_idx, d, id)])
                                .collect()
                        })
                        .collect()
                })
                .collect()
        })
        .collect();

    // Round 0: initial partition by (domain, sorted row base signatures).
    // Entities with zero non-key payload columns stay uniquely isolated.
    #[derive(PartialEq, Eq, PartialOrd, Ord)]
    enum InitKey<'a> {
        Unique(usize),
        Payload(Domain, Vec<&'a CanonicalBytes>),
    }
    let mut class_of = vec![0usize; n];
    let mut init_map: BTreeMap<InitKey<'_>, usize> = BTreeMap::new();
    let mut num_classes = 0usize;
    for (idx, e) in entities.iter().enumerate() {
        let key = if !e.has_payload {
            InitKey::Unique(idx)
        } else {
            let mut sigs: Vec<&CanonicalBytes> = e.rows.iter().map(|r| &r.base_sig).collect();
            sigs.sort();
            InitKey::Payload(e.domain, sigs)
        };
        let cid = *init_map.entry(key).or_insert_with(|| {
            let id = num_classes;
            num_classes += 1;
            id
        });
        class_of[idx] = cid;
    }

    // Iterative bisimulation refinement until class count converges.
    loop {
        let mut next_map: BTreeMap<_, usize> = BTreeMap::new();
        let mut next_class = vec![0usize; n];
        let mut next_count = 0usize;
        for (idx, e) in entities.iter().enumerate() {
            let mut row_keys: Vec<(&CanonicalBytes, Vec<Vec<usize>>)> = e
                .rows
                .iter()
                .zip(&resolved_refs[idx])
                .map(|(r, col_refs)| {
                    let mapped: Vec<Vec<usize>> = col_refs
                        .iter()
                        .map(|targets| targets.iter().map(|&t| class_of[t]).collect())
                        .collect();
                    (&r.base_sig, mapped)
                })
                .collect();
            row_keys.sort();
            let key = (class_of[idx], row_keys);
            let cid = *next_map.entry(key).or_insert_with(|| {
                let id = next_count;
                next_count += 1;
                id
            });
            next_class[idx] = cid;
        }
        class_of = next_class;
        if next_count == num_classes {
            break;
        }
        num_classes = next_count;
    }

    // Group members by class, rejecting any class where one namespace holds
    // multiple indistinguishable entities (split into singletons to avoid
    // intra-namespace collapse or ambiguous cross-namespace matching).
    let mut buckets: Vec<Vec<usize>> = vec![Vec::new(); num_classes];
    for (idx, &cid) in class_of.iter().enumerate() {
        buckets[cid].push(idx);
    }
    let mut final_classes: Vec<Vec<usize>> = Vec::new();
    for mut members in buckets {
        members.sort_by_key(|&i| (entities[i].ns_idx, entities[i].first_src_row));
        let mut seen_ns = BTreeSet::new();
        let has_intra_dup = members.iter().any(|&i| !seen_ns.insert(entities[i].ns_idx));
        if has_intra_dup {
            for idx in members {
                final_classes.push(vec![idx]);
            }
        } else {
            final_classes.push(members);
        }
    }
    final_classes.sort_by_key(|c| {
        let rep = &entities[c[0]];
        (rep.ns_idx, rep.first_src_row, rep.domain, rep.raw_id)
    });
    final_classes
}

fn pk_column(bound_cols: &[BoundColumn]) -> Result<&BoundColumn, ObservationError> {
    bound_cols
        .iter()
        .find(|c| matches!(c.role, ColumnRole::PrimaryKey(_)))
        .ok_or_else(|| request_error("missing primary key column in ASDM table (#2765)"))
}

fn extract_pk(
    row: &RecordValue,
    pk_col: &BoundColumn,
    domain: Domain,
    table_name: &str,
    row_idx: usize,
) -> Result<(u32, String), ObservationError> {
    let ctx = format!("{table_name}.{} row {row_idx}", pk_col.name);
    let allow_bare = !domain.is_tag_domain();
    match (pk_col.is_string, row.get(&pk_col.name)) {
        (true, Some(Value::Scalar(ScalarValue::String(s)))) => {
            let parsed = parse_tag(s, &[domain], false, allow_bare, &ctx)?
                .expect("non-optional PK returns Some");
            Ok((parsed.id, s.trim().to_owned()))
        }
        (false, Some(Value::Scalar(ScalarValue::Int32(v)))) => {
            let id = u32::try_from(*v).map_err(|_| {
                request_error(format!(
                    "negative ASDM primary identifier {v} in {ctx} (#2765)"
                ))
            })?;
            Ok((id, v.to_string()))
        }
        _ => Err(request_error(format!(
            "missing or invalid primary identifier in {ctx} (#2765)"
        ))),
    }
}

fn rewrite_pk_cell(
    row: &mut RecordValue,
    pk_col: &BoundColumn,
    domain: Domain,
    out_id: u32,
    table_name: &str,
    row_idx: usize,
) -> Result<(), ObservationError> {
    let ctx = format!("{table_name}.{} row {row_idx}", pk_col.name);
    let allow_bare = !domain.is_tag_domain();
    match (pk_col.is_string, row.get_mut(&pk_col.name)) {
        (true, Some(Value::Scalar(ScalarValue::String(s)))) => {
            let parsed: ParsedTag = parse_tag(s, &[domain], false, allow_bare, &ctx)?
                .expect("non-optional PK returns Some");
            *s = parsed.format_with_id(out_id);
            Ok(())
        }
        (false, Some(Value::Scalar(ScalarValue::Int32(v)))) => {
            *v = i32::try_from(out_id)
                .map_err(|_| request_error(format!("ASDM integer ID overflow in {ctx} (#2765)")))?;
            Ok(())
        }
        _ => Err(request_error(format!(
            "missing or invalid primary identifier in {ctx} (#2765)"
        ))),
    }
}

#[allow(clippy::too_many_arguments)]
fn extract_fk_refs(
    cell: Option<&Value>,
    col: &BoundColumn,
    targets: &[Domain],
    optional: bool,
    table_name: &str,
    row_idx: usize,
    backed: &BTreeSet<Domain>,
    defined_ids: &BTreeMap<(usize, Domain), BTreeSet<u32>>,
    ns_idx: usize,
) -> Result<Vec<(Domain, u32)>, ObservationError> {
    let ctx = format!("{table_name}.{} row {row_idx}", col.name);
    let Some(value) = cell else {
        if optional && col.is_array {
            return Ok(Vec::new());
        }
        return Err(request_error(format!(
            "missing required ASDM reference column {ctx} (#2765)"
        )));
    };
    let allow_bare = targets.len() == 1 && !targets[0].is_tag_domain();
    let mut out = Vec::new();
    match (col.is_array, col.is_string, value) {
        (false, true, Value::Scalar(ScalarValue::String(s))) => {
            if let Some(parsed) = parse_tag(s, targets, optional, allow_bare, &ctx)? {
                out.push((parsed.domain, parsed.id));
            }
        }
        (true, true, Value::Array(ArrayValue::String(arr))) => {
            for s in arr.iter() {
                if let Some(parsed) = parse_tag(s, targets, optional, allow_bare, &ctx)? {
                    out.push((parsed.domain, parsed.id));
                }
            }
        }
        (false, false, Value::Scalar(ScalarValue::Int32(v))) => {
            collect_int_fk(
                *v,
                targets[0],
                optional,
                backed,
                defined_ids,
                ns_idx,
                &ctx,
                &mut out,
            )?;
        }
        (true, false, Value::Array(ArrayValue::Int32(arr))) => {
            for &v in arr.iter() {
                collect_int_fk(
                    v,
                    targets[0],
                    optional,
                    backed,
                    defined_ids,
                    ns_idx,
                    &ctx,
                    &mut out,
                )?;
            }
        }
        _ => {
            return Err(request_error(format!(
                "unexpected cell type in {ctx} (#2765)"
            )));
        }
    }
    Ok(out)
}

#[allow(clippy::too_many_arguments)]
fn collect_int_fk(
    raw: i32,
    target: Domain,
    optional: bool,
    backed: &BTreeSet<Domain>,
    defined_ids: &BTreeMap<(usize, Domain), BTreeSet<u32>>,
    ns_idx: usize,
    ctx: &str,
    out: &mut Vec<(Domain, u32)>,
) -> Result<(), ObservationError> {
    if raw < 0 {
        if optional {
            return Ok(());
        }
        return Err(request_error(format!(
            "negative ASDM identifier {raw} in required column {ctx} (#2765)"
        )));
    }
    let u = raw as u32;
    if u == 0 && optional {
        let defined_zero = backed.contains(&target)
            && defined_ids
                .get(&(ns_idx, target))
                .is_some_and(|set| set.contains(&0));
        if !defined_zero {
            return Ok(());
        }
    }
    out.push((target, u));
    Ok(())
}

fn cell_contains_zero(cell: Option<&Value>, is_array: bool) -> Result<bool, ObservationError> {
    match (is_array, cell) {
        (_, None) => Ok(false),
        (false, Some(Value::Scalar(ScalarValue::Int32(v)))) => Ok(*v == 0),
        (true, Some(Value::Array(ArrayValue::Int32(arr)))) => Ok(arr.iter().any(|&v| v == 0)),
        _ => Ok(false),
    }
}
