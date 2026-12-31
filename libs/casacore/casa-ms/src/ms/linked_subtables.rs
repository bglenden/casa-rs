// SPDX-License-Identifier: LGPL-3.0-or-later
//! Resolve a subtable through casacore's on-disk MAIN descriptors.

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use casa_core::{RecordValue, ScalarValue, Value};
use casa_tables::{Table, TableOptions, TablePartNames};

use super::{
    MeasurementSet, MsError, MsResult, SubtableId, same_table_path, subtable_path_from_keywords,
};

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
        let mut active = Vec::new();
        collect(&main, ids, strict, 0, &mut active)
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
        let mut active = Vec::new();
        collect(main, &[id], false, 0, &mut active)?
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
        let mut active = Vec::new();
        collect(main, ids, false, 0, &mut active)
    }

    pub(crate) fn linked_subtable_paths_strict(
        main: &Table,
        id: SubtableId,
    ) -> MsResult<Vec<PathBuf>> {
        let mut active = Vec::new();
        collect(main, &[id], true, 0, &mut active)?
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
    if link.trim().is_empty() {
        return Err(MsError::InvalidInput(format!(
            "Invalid {} table link",
            id.name()
        )));
    }
    let path = casa_tables::add_directory(link, base);
    if same_table_path(&path, base) {
        return Err(MsError::InvalidInput(format!(
            "Invalid {} table link",
            id.name()
        )));
    }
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
    active: &mut Vec<PathBuf>,
) -> MsResult<HashMap<SubtableId, Vec<PathBuf>>> {
    if depth >= 128 {
        return Err(MsError::InvalidInput(
            "MeasurementSet subtable link chain is too deep".into(),
        ));
    }
    let Some(path) = main.path() else {
        return Ok(HashMap::new());
    };
    let canonical = path
        .canonicalize()
        .unwrap_or_else(|_| casa_tables::lexical_absolute(path));
    if active.iter().any(|ancestor| ancestor == &canonical) {
        return Err(MsError::InvalidInput(
            "MeasurementSet subtable link chain is cyclic".into(),
        ));
    }
    active.push(canonical);
    let outcome = collect_parts(main, path, ids, strict, depth, active);
    active.pop();
    outcome
}

fn collect_parts(
    main: &Table,
    path: &Path,
    ids: &[SubtableId],
    strict: bool,
    depth: usize,
    active: &mut Vec<PathBuf>,
) -> MsResult<HashMap<SubtableId, Vec<PathBuf>>> {
    match main.opened_part_names()? {
        TablePartNames::Plain(_) => plain_links(main.keywords(), path, ids, strict),
        TablePartNames::Reference(parent) => {
            let parent = Table::open(TableOptions::new(parent))?;
            collect(&parent, ids, strict, depth + 1, active)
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
            let mut result = collect(&main, ids, strict, depth + 1, active)?;
            let mut member_ids = Vec::new();
            for &id in ids {
                if subtable_names.iter().any(|name| name == id.name()) && !member_ids.contains(&id)
                {
                    member_ids.push(id);
                }
            }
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
                let mut linked = collect(&main, &member_ids, strict, depth + 1, active)?;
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::builder::MeasurementSetBuilder;
    use crate::ms::subtable_path_from_main;
    use casa_tables::TableInfo;

    #[test]
    fn strict_and_legacy_links_reject_empty_and_self_referential_paths() {
        let dir = tempfile::tempdir().unwrap();
        let ms_path = dir.path().join("self_link.ms");
        MeasurementSet::create(&ms_path, MeasurementSetBuilder::new()).unwrap();
        let mut main = Table::open(TableOptions::new(&ms_path)).unwrap();

        for bad in ["", "   ", ".", "././", "././."] {
            main.keywords_mut()
                .upsert("SOURCE", Value::table_ref(bad.to_string()));
            assert!(
                strict_subtable_path(&main, &ms_path, SubtableId::Source).is_err(),
                "strict_subtable_path must reject {bad:?}"
            );
            assert_eq!(
                subtable_path_from_main(&main, &ms_path, SubtableId::Source),
                None,
                "subtable_path_from_main must ignore {bad:?}"
            );
        }
    }

    #[test]
    fn linked_subtables_handles_duplicate_ids_on_concatenated_subtables() {
        let dir = tempfile::tempdir().unwrap();
        let first = dir.path().join("first.ms");
        let second = dir.path().join("second.ms");
        let concat_path = dir.path().join("concat.ms");
        MeasurementSet::create(&first, MeasurementSetBuilder::new()).unwrap();
        MeasurementSet::create(&second, MeasurementSetBuilder::new()).unwrap();

        let concat = Table::concat(vec![
            Table::open(TableOptions::new(&first)).unwrap(),
            Table::open(TableOptions::new(&second)).unwrap(),
        ])
        .unwrap();
        concat
            .save_with_subtables(
                TableOptions::new(&concat_path),
                &TableInfo::default(),
                &["HISTORY".to_string()],
            )
            .unwrap();

        let main = Table::open(TableOptions::new(&concat_path)).unwrap();
        let links = MeasurementSet::linked_subtables(
            &main,
            &[
                SubtableId::History,
                SubtableId::History,
                SubtableId::Antenna,
            ],
        )
        .unwrap();
        assert_eq!(links[&SubtableId::History].len(), 2);
        assert_eq!(links[&SubtableId::Antenna].len(), 1);
    }

    #[test]
    fn collect_rejects_cyclic_concatenation_immediately() {
        let dir = tempfile::tempdir().unwrap();
        let first = dir.path().join("first.ms");
        let concat_path = dir.path().join("cyclic.ms");
        MeasurementSet::create(&first, MeasurementSetBuilder::new()).unwrap();

        let concat = Table::concat(vec![
            Table::open(TableOptions::new(&first)).unwrap(),
            Table::open(TableOptions::new(&first)).unwrap(),
        ])
        .unwrap();
        concat
            .save_with_subtables(
                TableOptions::new(&concat_path),
                &TableInfo::default(),
                &["HISTORY".to_string()],
            )
            .unwrap();

        // Repoint both parts of the staged ConcatTable to itself, forming a 2-branch cycle.
        Table::set_staged_table_parts(&concat_path, &[concat_path.clone(), concat_path.clone()])
            .unwrap();

        let mut proxy = Table::new();
        proxy.set_path(&concat_path);
        let err = MeasurementSet::linked_subtables(&proxy, &[SubtableId::History]).unwrap_err();
        assert!(
            err.to_string().contains("cyclic"),
            "expected cyclic link error, got {err}"
        );
    }
}
