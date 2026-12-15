// SPDX-License-Identifier: LGPL-3.0-or-later
//! Resolve a subtable through casacore's on-disk MAIN descriptors.

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use casa_core::{RecordValue, ScalarValue, Value};
use casa_tables::{Table, TableOptions, TablePartNames};

use super::{MeasurementSet, MsError, MsResult, SubtableId, subtable_path_from_keywords};

impl MeasurementSet {
    pub(crate) fn linked_subtables_at(
        path: &Path,
        ids: &[SubtableId],
        strict: bool,
    ) -> MsResult<HashMap<SubtableId, Vec<PathBuf>>> {
        if let Some(links) =
            Table::with_plain_keywords(path, |keywords| plain_links(keywords, path, ids, strict))?
        {
            return links;
        }
        let main = Table::open(TableOptions::new(path))?;
        collect(&main, ids, strict, 0)
    }

    pub(crate) fn linked_subtable_paths_at(
        path: &Path,
        id: SubtableId,
        strict: bool,
    ) -> MsResult<Vec<PathBuf>> {
        Self::linked_subtables_at(path, &[id], strict)?
            .remove(&id)
            .ok_or_else(|| MsError::MissingSubtable(id.name().into()))
    }

    /// The physical tables making up a subtable linked from an open MAIN.
    /// Reference tables inherit the parent's links. A concatenation uses
    /// the first member's link unless its descriptor names the subtable for
    /// concatenation, in which case members contribute in descriptor order.
    ///
    /// # Errors
    /// A required subtable or a contributing parent is missing or unreadable.
    pub fn linked_subtable_paths(main: &Table, id: SubtableId) -> MsResult<Vec<PathBuf>> {
        collect(main, &[id], false, 0)?
            .remove(&id)
            .ok_or_else(|| MsError::MissingSubtable(id.name().to_string()))
    }

    /// Resolve several subtable links in one traversal of the MAIN descriptor.
    /// A named concatenated subtable must be present in every member.
    ///
    /// # Errors
    /// A contributing MAIN descriptor is unreadable, the chain is too deep,
    /// or a member is missing a requested subtable named for concatenation.
    pub fn linked_subtables(
        main: &Table,
        ids: &[SubtableId],
    ) -> MsResult<HashMap<SubtableId, Vec<PathBuf>>> {
        collect(main, ids, false, 0)
    }

    pub(crate) fn linked_subtable_paths_strict(
        main: &Table,
        id: SubtableId,
    ) -> MsResult<Vec<PathBuf>> {
        collect(main, &[id], true, 0)?
            .remove(&id)
            .ok_or_else(|| MsError::MissingSubtable(id.name().into()))
    }
}

/// Resolve a subtable reference against MAIN, validating the reference before using it.
pub fn strict_subtable_path(
    main: &Table,
    base: &Path,
    id: SubtableId,
) -> MsResult<Option<PathBuf>> {
    strict_link(main.keywords(), base, id)
}

fn strict_link(keywords: &RecordValue, base: &Path, id: SubtableId) -> MsResult<Option<PathBuf>> {
    let Some(value) = keywords.get(id.name()) else {
        return Ok(None);
    };
    let (Value::TableRef(link) | Value::Scalar(ScalarValue::String(link))) = value else {
        return Err(MsError::InvalidInput(format!(
            "Invalid {} table link",
            id.name()
        )));
    };
    let path = casa_tables::add_directory(link, base);
    if !path.join("table.dat").is_file() {
        return Err(MsError::InvalidInput(format!(
            "{} table link is unavailable at {}",
            id.name(),
            path.display()
        )));
    }
    Ok(Some(path))
}

fn plain_links(
    keywords: &RecordValue,
    path: &Path,
    ids: &[SubtableId],
    strict: bool,
) -> MsResult<HashMap<SubtableId, Vec<PathBuf>>> {
    let mut links = HashMap::new();
    for &id in ids {
        let link = if strict {
            strict_link(keywords, path, id)?
        } else {
            subtable_path_from_keywords(keywords, path, id)
        };
        if let Some(link) = link {
            links.insert(id, vec![link]);
        }
    }
    Ok(links)
}

fn collect(
    main: &Table,
    ids: &[SubtableId],
    strict: bool,
    depth: usize,
) -> MsResult<HashMap<SubtableId, Vec<PathBuf>>> {
    if depth >= 128 {
        return Err(MsError::InvalidInput(
            "MeasurementSet subtable link chain is too deep".into(),
        ));
    }
    let Some(path) = main.path() else {
        return Ok(HashMap::new());
    };
    match main.opened_part_names()? {
        TablePartNames::Plain(_) => plain_links(main.keywords(), path, ids, strict),
        TablePartNames::Reference(parent) => {
            let parent = Table::open(TableOptions::new(parent))?;
            collect(&parent, ids, strict, depth + 1)
        }
        TablePartNames::Concatenation {
            parts,
            subtable_names,
        } => {
            let mut parts = parts.into_iter();
            let Some(first) = parts.next() else {
                return Ok(HashMap::new());
            };
            let main = Table::open(TableOptions::new(first))?;
            let mut result = collect(&main, ids, strict, depth + 1)?;
            let member_ids = ids
                .iter()
                .copied()
                .filter(|id| subtable_names.iter().any(|name| name == id.name()))
                .collect::<Vec<_>>();
            if member_ids.is_empty() {
                return Ok(result);
            }
            for id in &member_ids {
                if !result.contains_key(id) {
                    return Err(MsError::MissingSubtable(id.name().into()));
                }
            }
            for path in parts {
                let main = Table::open(TableOptions::new(path))?;
                let mut linked = collect(&main, &member_ids, strict, depth + 1)?;
                for id in &member_ids {
                    let paths = linked
                        .remove(id)
                        .ok_or_else(|| MsError::MissingSubtable(id.name().into()))?;
                    result
                        .get_mut(id)
                        .expect("the first member supplied the named subtable")
                        .extend(paths);
                }
            }
            Ok(result)
        }
    }
}
