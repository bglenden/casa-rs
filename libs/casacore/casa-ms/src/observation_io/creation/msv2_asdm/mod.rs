// SPDX-License-Identifier: LGPL-3.0-or-later
//! Relational merge of raw `ASDM_*` subtables across MSv2 inputs (#2765).
//!
//! Produces a single consistent set of conventional `ASDM_*` subtables by:
//! - Inventorying all 74 upstream CASA ASDM tables (71 from `ASDMTables.cc` /
//!   `Name2Table.cc` plus 3 legacy tables and column variants from
//!   `asdmCasaSaxHandler.cc`) across 36 identifier domains (28 `Tag` domains
//!   and 8 integer-ID domains).
//! - Deduplicating genuinely shared entities across distinct input namespaces
//!   via topological ordering and strongly-connected-component partition
//!   refinement (handling self-references, swapped tag numbers, polymorphic
//!   tags, and the `SpectralWindow <-> Doppler <-> Source` cycle), while never
//!   collapsing distinct entities within a single input or opaque zero-payload
//!   tables (`ASDM_OBSERVATION`, legacy `ASDM_BEAM`).
//! - Remapping colliding local tags and integer IDs across all scalar and
//!   array reference columns, preserving cross-table joins even when optional
//!   parent tables (such as `ASDM_SPECTRALWINDOW` in W49A/M100 or
//!   `ASDM_CALDATA`/`ASDM_CALREDUCTION` in M100) are absent from all inputs.
//! - Retaining complete row-level provenance (`CASA_RS_ASDM_PROVENANCE` v2
//!   record on MAIN plus `CASA_RS_ASDM_PROVENANCE_ROWS` subtable) and
//!   losslessly migrating legacy 1.1 separated inputs (`CASA_RS_INPUT_*_ASDM_*`)
//!   and composing repeated merges of v2 outputs.
//! - Rejecting unrecognized `ASDM_*` tables, incompatible schemas, unresolved
//!   references, duplicate/conflicting primary keys, non-local/linked/nested
//!   tables, and malformed provenance before publication.
//! - Doing zero work and allocating zero buffers when no input carries ASDM
//!   tables or provenance.

mod canonical;
mod merge;
mod provenance;
mod registry;

use std::path::Path;

use casa_core::RecordValue;
use casa_observation::ObservationError;

use super::{Loss, inputs::Input, memory::Ledger, msv2_ancillary::Msv2InputMapping};
use crate::SubtableId;

/// MAIN record keyword recording merged ASDM input and provenance metadata.
pub const ASDM_PROVENANCE_KEYWORD: &str = "CASA_RS_ASDM_PROVENANCE";

/// MAIN table-reference keyword and local subtable name holding row-level ASDM provenance.
pub const ASDM_PROVENANCE_ROWS_TABLE: &str = "CASA_RS_ASDM_PROVENANCE_ROWS";

/// Whether a keyword denotes a raw conventional `ASDM_*` subtable.
#[must_use]
pub fn is_raw_asdm_table(name: &str) -> bool {
    name.starts_with("ASDM_")
        && name.len() > 5
        && name
            .bytes()
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_')
}

/// Whether a keyword denotes a legacy 1.1 separated per-input ASDM table
/// (`CASA_RS_INPUT_<n>_ASDM_<NAME>`).
#[must_use]
pub fn is_separated_asdm_table(name: &str) -> bool {
    let Some(rest) = name.strip_prefix("CASA_RS_INPUT_") else {
        return false;
    };
    let Some((digits, suffix)) = rest.split_once('_') else {
        return false;
    };
    !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()) && is_raw_asdm_table(suffix)
}

/// Whether a MAIN subtable keyword is managed by the ASDM relational merger
/// (conventional `ASDM_*`, legacy separated `CASA_RS_INPUT_<n>_ASDM_*`, or
/// the row-level provenance table `CASA_RS_ASDM_PROVENANCE_ROWS`).
#[must_use]
pub fn is_asdm_managed_table(name: &str) -> bool {
    is_raw_asdm_table(name) || is_separated_asdm_table(name) || name == ASDM_PROVENANCE_ROWS_TABLE
}

/// Whether MAIN keywords contain any ASDM tables or ASDM provenance metadata.
#[must_use]
pub(super) fn has_asdm_metadata(keywords: &RecordValue) -> bool {
    keywords.fields().iter().any(|f| {
        is_asdm_managed_table(&f.name)
            || f.name == ASDM_PROVENANCE_KEYWORD
            || f.name.starts_with("CASA_RS_INPUT_")
    })
}

/// Whether MAIN keywords carry legacy 1.1 separated ASDM namespaces awaiting migration.
#[must_use]
pub(super) fn has_separated_asdm(keywords: &RecordValue) -> bool {
    if keywords
        .fields()
        .iter()
        .any(|f| f.name.starts_with("CASA_RS_INPUT_"))
    {
        return true;
    }
    matches!(
        keywords.get(ASDM_PROVENANCE_KEYWORD),
        Some(casa_core::Value::Record(rec)) if rec.get("VERSION").is_none()
    )
}

fn input_keywords(input: &Input) -> &RecordValue {
    input
        .msv2()
        .expect("MSv2")
        .measurement_set()
        .main_table()
        .keywords()
}

/// Validate ASDM inputs during planning, admit estimated working memory, and
/// clear managed ASDM tables from the uncarried-table loss list.
pub(super) fn plan(
    inputs: &[Input],
    losses: &mut Vec<Loss>,
    ledger: &mut Ledger,
) -> Result<(), ObservationError> {
    if !inputs.iter().any(|i| has_asdm_metadata(input_keywords(i))) {
        return Ok(());
    }
    let mut namespaces = Vec::new();
    for input in inputs {
        let ms = input.msv2().expect("MSv2").measurement_set();
        let keywords = ms.main_table().keywords();
        if !has_asdm_metadata(keywords) {
            continue;
        }
        let obs_rows = ms
            .subtable(SubtableId::Observation)
            .map_or(0, |t| t.row_count());
        let obs_pairs: Vec<(i32, i32)> = (0..obs_rows as i32).map(|i| (i, i)).collect();
        let mapping = Msv2InputMapping::from_planning(&input.path, keywords, obs_pairs);
        namespaces.extend(provenance::expand_inputs(&[mapping])?);
    }
    let bytes = provenance::estimate_memory_bytes(&namespaces);
    ledger.admit("MSv2 ASDM relational merge", bytes)?;
    // Validate cross-input schema compatibility early, before MAIN writing begins.
    merge::check_schemas(&namespaces)?;
    losses.retain(|loss| !matches!(loss, Loss::Table(name) if is_asdm_managed_table(name)));
    Ok(())
}

/// Relationally merge ASDM subtables from `inputs` into `stage`, removing any
/// stale separated keywords from `main` and writing merged `ASDM_*` tables and
/// v2 provenance (`CASA_RS_ASDM_PROVENANCE` + `CASA_RS_ASDM_PROVENANCE_ROWS`).
pub(super) fn write(
    main: &mut RecordValue,
    stage: &Path,
    inputs: &[Msv2InputMapping<'_>],
) -> Result<(), ObservationError> {
    if !inputs.iter().any(|i| has_asdm_metadata(i.keywords)) {
        return Ok(());
    }
    let namespaces = provenance::expand_inputs(inputs)?;
    if namespaces.is_empty() {
        return Ok(());
    }
    // Remove stale ASDM / separated / provenance keywords inherited from a
    // copied first input (e.g. physical concat migrating a 1.1 separated MS).
    let stale: Vec<String> = main
        .fields()
        .iter()
        .filter(|f| {
            is_asdm_managed_table(&f.name)
                || f.name == ASDM_PROVENANCE_KEYWORD
                || f.name.starts_with("CASA_RS_INPUT_")
        })
        .map(|f| f.name.clone())
        .collect();
    for key in stale {
        main.remove(&key);
    }
    let row_mappings = merge::merge_namespaces(main, stage, &namespaces)?;
    provenance::write_provenance(main, stage, &namespaces, &row_mappings)?;
    Ok(())
}
