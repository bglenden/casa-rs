// SPDX-License-Identifier: LGPL-3.0-or-later
//! Table paths referenced by a table's on-disk metadata.

use std::collections::{BTreeSet, HashSet};
use std::path::{Component, Path, PathBuf};

use super::{Table, TableError, TableOptions};
use crate::storage::TABLE_CONTROL_FILE;
use crate::storage::table_control::{
    RefTableDatContents, TableDatResult, TableLink, read_table_dat_dispatch, read_table_link,
    write_concat_table_dat, write_ref_table_dat,
};
use crate::table_path::{add_directory_for_link, strip_directory};

/// Make a table cache name absolute and remove lexical `.` and `..` without
/// resolving symbolic links. casacore caches a link and its target under
/// distinct names. Shell variable and tilde expansion are not performed.
pub fn table_cache_name(path: &Path) -> Result<PathBuf, TableError> {
    let path = if path.as_os_str().is_empty() {
        Path::new(".")
    } else {
        path
    };
    let absolute =
        std::path::absolute(path).map_err(|error| TableError::Storage(error.to_string()))?;
    let mut normalized = PathBuf::new();
    for component in absolute.components() {
        match component {
            Component::CurDir => (),
            Component::ParentDir => {
                normalized.pop();
            }
            other => normalized.push(other.as_os_str()),
        }
    }
    Ok(normalized)
}

fn resolve_link(stored: &str, owner: &Path) -> Result<PathBuf, TableError> {
    let resolved = add_directory_for_link(stored, owner);
    if resolved.as_os_str().is_empty() {
        return Err(TableError::Storage(format!(
            "invalid empty table link '{stored}' in {}",
            owner.display()
        )));
    }
    Ok(resolved)
}

fn visit(
    path: &Path,
    active: &mut HashSet<PathBuf>,
    depth: usize,
    include_descriptors: bool,
    record: &mut impl FnMut(&Path) -> Result<(), TableError>,
) -> Result<(), TableError> {
    if depth >= 128 {
        return Err(TableError::Storage(
            "table reference chain is too deep".into(),
        ));
    }
    let real =
        std::fs::canonicalize(path).map_err(|error| TableError::Storage(error.to_string()))?;
    if !active.insert(real.clone()) {
        return Err(TableError::Storage("table reference cycle".into()));
    }
    if include_descriptors {
        record(path)?;
    }
    match read_table_dat_dispatch(&path.join(crate::storage::TABLE_CONTROL_FILE))? {
        TableDatResult::Plain(_) => {
            if !include_descriptors {
                record(path)?;
            }
        }
        TableDatResult::Ref(reference) => {
            visit(
                &resolve_link(&reference.parent_relative_path, path)?,
                active,
                depth + 1,
                include_descriptors,
                record,
            )?;
        }
        TableDatResult::Concat(concat) => {
            for part in &concat.table_paths {
                visit(
                    &resolve_link(part, path)?,
                    active,
                    depth + 1,
                    include_descriptors,
                    record,
                )?;
            }
        }
    }
    active.remove(&real);
    Ok(())
}

fn immediate_names(path: &Path, parts: &[String]) -> Result<Vec<PathBuf>, TableError> {
    parts
        .iter()
        .map(|part| table_cache_name(&resolve_link(part, path)?))
        .collect()
}

/// A persisted table's immediate parts, as reported by casacore.
pub enum TablePartNames {
    /// A plain table reports its own name.
    Plain(PathBuf),
    /// A reference table reports its directly referenced parent.
    Reference(PathBuf),
    /// A concatenation reports its constituent tables in descriptor order.
    Concatenation {
        /// The immediate member tables.
        parts: Vec<PathBuf>,
        /// Subtable keywords whose values concatenate the same-named
        /// subtables of all members. Other keywords come from the first part.
        subtable_names: Vec<String>,
    },
}

/// The persisted row and column projection of a saved reference onto a plain
/// table. Keep it only while the reference and parent publications are current.
#[doc(hidden)]
pub struct PlainReferenceRead {
    parent: Table,
    reference: RefTableDatContents,
}

impl PlainReferenceRead {
    /// The open physical parent of this view.
    pub fn parent(&self) -> &Table {
        &self.parent
    }

    /// Translate logical rows to parent rows in order, preserving duplicates.
    pub fn parent_rows(&self, rows: &[usize]) -> Result<Vec<usize>, TableError> {
        self.reference.parent_rows(rows).map_err(TableError::from)
    }

    /// Find the physical column when the view exposes the logical column.
    pub fn parent_column<'a>(&'a self, column: &'a str) -> Result<&'a str, TableError> {
        if !self
            .reference
            .column_names
            .iter()
            .any(|name| name == column)
        {
            return Err(TableError::SchemaColumnUnknown {
                column: column.into(),
            });
        }
        Ok(self.reference.parent_column(column))
    }
}

impl Table {
    /// Read the public keywords of a plain table under a waiting read lock.
    /// The callback runs while the descriptor is protected. No row or
    /// storage-manager metadata is loaded. For references and concatenations
    /// return None so the caller can use the ordinary composite open.
    ///
    /// # Errors
    /// Fails if locking or reading the descriptor fails.
    pub fn with_plain_keywords<T>(
        path: &Path,
        read: impl FnOnce(&casa_core::RecordValue) -> T,
    ) -> Result<Option<T>, TableError> {
        let control = path.join(TABLE_CONTROL_FILE);
        if !matches!(read_table_link(&control)?, TableLink::Plain) {
            return Ok(None);
        }
        let guard = crate::TableUseLock::hold_read_waiting(path)?;
        if !guard.matches_directory(path) {
            return Err(TableError::Storage(
                "table directory changed while acquiring the read lock".into(),
            ));
        }
        Ok(
            crate::storage::table_control::read_plain_table_keywords(&control)?
                .map(|keywords| read(&keywords)),
        )
    }

    /// Repoint the immediate member links of a privately staged RefTable or
    /// ConcatTable before publication. The row projection and order stay intact.
    ///
    /// # Errors
    /// The staged descriptor must be readable and have the same number of links.
    /// Only the caller's private copy may be passed to this function.
    pub fn set_staged_table_parts(path: &Path, parts: &[PathBuf]) -> Result<(), TableError> {
        if parts.iter().any(|part| part.as_os_str().is_empty()) {
            return Err(TableError::Storage(
                "staged table part path must not be empty".into(),
            ));
        }
        let control = path.join(TABLE_CONTROL_FILE);
        match (read_table_dat_dispatch(&control)?, parts) {
            (TableDatResult::Ref(mut reference), [parent]) => {
                reference.parent_relative_path = strip_directory(parent, path);
                write_ref_table_dat(&control, &reference)?;
            }
            (TableDatResult::Concat(mut concat), _) if concat.table_paths.len() == parts.len() => {
                concat.table_paths = parts
                    .iter()
                    .map(|part| strip_directory(part, path))
                    .collect();
                write_concat_table_dat(&control, &concat)?;
            }
            _ => {
                return Err(TableError::Storage(
                    "staged table link count changed".into(),
                ));
            }
        }
        Ok(())
    }

    /// Drop cached cells on an unmodified lazy read handle while preserving
    /// the parsed descriptor. The caller must first check that the table
    /// layout and row count are current. When this returns false, reopen the
    /// table to read fresh cells.
    #[doc(hidden)]
    pub fn try_clear_read_cells(&mut self) -> bool {
        // Only plain tables with a retained descriptor carry their physical
        // data-manager bindings in `self.dm_info`. References and
        // concatenations leave `dm_info` empty (or ASDM-only) and must reopen.
        if self.inner.retained_plain_table_dat().is_none() {
            return false;
        }
        // These storage managers read payloads using the current data files
        // and do not retain a separate per-file index in the table handle.
        if !self.dm_info.iter().all(|manager| {
            matches!(
                manager.dm_type.as_str(),
                "StandardStMan" | "IncrementalStMan" | "StManAipsIO"
            )
        }) {
            return false;
        }
        self.inner.try_clear_read_cells()
    }

    /// Read the direct part names reported by casacore's `Table::getPartNames`.
    ///
    /// Read the descriptor at `path` and resolve relative links against the
    /// public `name`. This lets an already captured path remain authoritative
    /// for I/O while preserving symlinks in the reported names.
    ///
    /// # Errors
    ///
    /// The control file cannot be read or its descriptor is malformed.
    pub fn immediate_part_names(path: &Path, name: &Path) -> Result<TablePartNames, TableError> {
        let control = read_table_dat_dispatch(&path.join(crate::storage::TABLE_CONTROL_FILE))?;
        let name = table_cache_name(name)?;
        match control {
            TableDatResult::Plain(_) => Ok(TablePartNames::Plain(name)),
            TableDatResult::Ref(reference) => {
                table_cache_name(&resolve_link(&reference.parent_relative_path, &name)?)
                    .map(TablePartNames::Reference)
            }
            TableDatResult::Concat(concat) => Ok(TablePartNames::Concatenation {
                parts: immediate_names(&name, &concat.table_paths)?,
                subtable_names: concat.sub_table_names,
            }),
        }
    }

    /// Resolve immediate parts for an open, persisted table. A retained
    /// plain descriptor already identifies the table as its only part.
    /// References and concatenations still resolve their on-disk links.
    ///
    /// # Errors
    /// Returns an error for a transient table or unreadable descriptor.
    pub fn opened_part_names(&self) -> Result<TablePartNames, TableError> {
        let path = self
            .path()
            .ok_or_else(|| TableError::Storage("table has no path".into()))?;
        if self.inner.retained_plain_table_dat().is_some() {
            return Ok(TablePartNames::Plain(table_cache_name(path)?));
        }
        Self::immediate_part_names(path, path)
    }

    /// Read a concatenation's immediate table paths in its stored row order.
    /// Plain and reference tables return `None`. No table cells are opened.
    pub fn concatenated_source_paths(path: &Path) -> Result<Option<Vec<PathBuf>>, TableError> {
        let path = table_cache_name(path)?;
        let control = read_table_dat_dispatch(&path.join(crate::storage::TABLE_CONTROL_FILE))?;
        match control {
            TableDatResult::Concat(concat) => immediate_names(&path, &concat.table_paths).map(Some),
            _ => Ok(None),
        }
    }

    /// Whether this persisted table is a concatenation, possibly reached
    /// through references. Reads the type marker and reference path only.
    ///
    /// # Errors
    ///
    /// A required header or reference path is unreadable, or the reference
    /// chain is too deep.
    pub fn has_concatenated_parts(path: &Path) -> Result<bool, TableError> {
        let mut next = table_cache_name(path)?;
        let mut seen = HashSet::new();
        for _ in 0..128 {
            let real = std::fs::canonicalize(&next)
                .map_err(|error| TableError::Storage(error.to_string()))?;
            if !seen.insert(real) {
                return Err(TableError::Storage("table reference cycle".into()));
            }
            match read_table_link(&next.join(TABLE_CONTROL_FILE))? {
                TableLink::Plain => return Ok(false),
                TableLink::Reference { parent, .. } => {
                    next = table_cache_name(&resolve_link(&parent, &next)?)?;
                }
                TableLink::Concatenation => return Ok(true),
            }
        }
        Err(TableError::Storage(
            "table reference chain is too deep".into(),
        ))
    }

    /// Open the physical parent and projection of a direct on-disk reference
    /// whose parent is plain. Other layouts return `None`.
    ///
    /// # Errors
    /// A required descriptor is missing or cannot be decoded.
    #[doc(hidden)]
    pub fn open_plain_reference(path: &Path) -> Result<Option<PlainReferenceRead>, TableError> {
        let control = crate::storage::TABLE_CONTROL_FILE;
        let TableDatResult::Ref(reference) = read_table_dat_dispatch(&path.join(control))? else {
            return Ok(None);
        };
        let parent_path = resolve_link(&reference.parent_relative_path, path)?;
        if !matches!(
            read_table_link(&parent_path.join(control))?,
            TableLink::Plain
        ) {
            return Ok(None);
        }
        let parent = Self::open(TableOptions::new(parent_path))?;
        Ok(Some(PlainReferenceRead { parent, reference }))
    }

    /// Return the absolute plain-table cache names held by this table. A
    /// reference contributes its root and a concatenation contributes its
    /// constituents; memory tables contribute none. Names are sorted and
    /// deduplicated without resolving symlinks. Missing, cyclic, or malformed
    /// references return an error. This reads metadata only, never cells.
    pub fn cache_plain_table_paths(&self) -> Result<Vec<PathBuf>, TableError> {
        if self.is_memory() {
            return Ok(Vec::new());
        }
        let Some(path) = self.source_path.as_ref() else {
            return Ok(Vec::new());
        };
        let mut paths = BTreeSet::new();
        visit(path, &mut HashSet::new(), 0, false, &mut |path| {
            paths.insert(table_cache_name(path)?);
            Ok(())
        })?;
        Ok(paths.into_iter().collect())
    }

    /// Visit the descriptor and every persisted table required to open it.
    /// Relative reference and concatenation paths keep their on-disk meaning.
    #[doc(hidden)]
    pub fn visit_layout_paths(
        path: &Path,
        mut record: impl FnMut(&Path),
    ) -> Result<(), TableError> {
        visit(path, &mut HashSet::new(), 0, true, &mut |path| {
            record(path);
            Ok(())
        })
    }

    /// Resolve the underlying descriptor that supplies a reference's keywords.
    /// A non-reference table returns its own canonical path.
    #[doc(hidden)]
    pub fn keyword_descriptor_path(path: &Path) -> Result<PathBuf, TableError> {
        let canonical = |path: &Path| {
            path.canonicalize()
                .map_err(|error| TableError::Storage(error.to_string()))
        };
        let mut path = canonical(path)?;
        let mut seen = HashSet::new();
        for _ in 0..64 {
            if !seen.insert(path.clone()) {
                return Err(TableError::Storage("table reference cycle".into()));
            }
            let TableLink::Reference { parent, .. } =
                read_table_link(&path.join(TABLE_CONTROL_FILE))?
            else {
                return Ok(path);
            };
            path = canonical(&resolve_link(&parent, &path)?)?;
        }
        Err(TableError::Storage(
            "table reference chain is too deep".into(),
        ))
    }

    /// Open a table and refresh the tile cache across its persisted layout.
    ///
    /// The callback runs before reading each path's descriptor so a caller
    /// can capture publication stamps for the full metadata dependency chain.
    /// Relative links retain their on-disk interpretation and paths shared by
    /// multiple branches can be visited more than once. Cells remain lazy.
    ///
    /// # Errors
    /// A path is missing, cyclic, too deeply nested, or has invalid metadata.
    #[doc(hidden)]
    pub fn open_with_layout_paths(
        options: TableOptions,
        mut record: impl FnMut(&Path),
    ) -> Result<Self, TableError> {
        visit(options.path(), &mut HashSet::new(), 0, true, &mut |path| {
            record(path);
            if path != options.path() {
                crate::storage::tiled_stman::evict_shared_tile_cache_for_table(path);
            }
            Ok(())
        })?;
        Self::open(options)
    }
}

#[cfg(test)]
mod tests {
    use casa_core::{PrimitiveType, RecordField, RecordValue, ScalarValue, Value};
    use tempfile::tempdir;

    use crate::storage::table_control::{
        ConcatTableDatContents, RefTableDatContents, write_concat_table_dat, write_ref_table_dat,
    };
    use crate::{ColumnSchema, Table, TableOptions, TableSchema};

    use super::*;

    #[test]
    fn empty_links_are_rejected_and_never_resolve_to_cwd() {
        let dir = tempdir().unwrap();
        let ref_dir = dir.path().join("bad_ref");
        std::fs::create_dir_all(&ref_dir).unwrap();
        let bad_ref = RefTableDatContents {
            nrrow: 1,
            big_endian: false,
            parent_relative_path: "./".into(),
            column_name_map: Vec::new(),
            column_names: vec!["id".into()],
            parent_nrrow: 1,
            row_order: true,
            row_map: vec![0],
        };
        write_ref_table_dat(&ref_dir.join(TABLE_CONTROL_FILE), &bad_ref).unwrap();

        assert!(Table::immediate_part_names(&ref_dir, &ref_dir).is_err());
        assert!(Table::has_concatenated_parts(&ref_dir).is_err());
        assert!(Table::open_plain_reference(&ref_dir).is_err());
        assert!(Table::keyword_descriptor_path(&ref_dir).is_err());
        assert!(Table::set_staged_table_parts(&ref_dir, &[PathBuf::new()]).is_err());

        let concat_dir = dir.path().join("bad_concat");
        std::fs::create_dir_all(&concat_dir).unwrap();
        let bad_concat = ConcatTableDatContents {
            nrrow: 0,
            big_endian: false,
            table_paths: vec!["".into()],
            sub_table_names: Vec::new(),
        };
        write_concat_table_dat(&concat_dir.join(TABLE_CONTROL_FILE), &bad_concat).unwrap();
        assert!(Table::concatenated_source_paths(&concat_dir).is_err());
        assert!(Table::immediate_part_names(&concat_dir, &concat_dir).is_err());
    }

    #[test]
    fn has_concatenated_parts_and_keyword_descriptor_path_detect_cycles() {
        let dir = tempdir().unwrap();
        let loop_dir = dir.path().join("loop_ref");
        std::fs::create_dir_all(&loop_dir).unwrap();
        let cyclic = RefTableDatContents {
            nrrow: 1,
            big_endian: false,
            parent_relative_path: "./loop_ref".into(),
            column_name_map: Vec::new(),
            column_names: vec!["id".into()],
            parent_nrrow: 1,
            row_order: true,
            row_map: vec![0],
        };
        write_ref_table_dat(&loop_dir.join(TABLE_CONTROL_FILE), &cyclic).unwrap();
        assert!(
            Table::has_concatenated_parts(&loop_dir)
                .unwrap_err()
                .to_string()
                .contains("cycle")
        );
        assert!(
            Table::keyword_descriptor_path(&loop_dir)
                .unwrap_err()
                .to_string()
                .contains("cycle")
        );
    }

    #[test]
    fn try_clear_read_cells_rejects_reference_tables_with_empty_dm_info() {
        let dir = tempdir().unwrap();
        let base_path = dir.path().join("base");
        let view_path = dir.path().join("view");
        let schema =
            TableSchema::new(vec![ColumnSchema::scalar("id", PrimitiveType::Int32)]).unwrap();
        let mut table = Table::with_schema(schema);
        table
            .add_row(RecordValue::new(vec![RecordField::new(
                "id",
                Value::Scalar(ScalarValue::Int32(1)),
            )]))
            .unwrap();
        table.save(TableOptions::new(&base_path)).unwrap();
        let mut plain = Table::open(TableOptions::new(&base_path)).unwrap();
        assert!(plain.try_clear_read_cells());

        plain
            .select_rows(&[0])
            .unwrap()
            .save(TableOptions::new(&view_path))
            .unwrap();
        let mut view = Table::open(TableOptions::new(&view_path)).unwrap();
        assert!(view.data_manager_info().is_empty());
        assert!(!view.try_clear_read_cells());
    }
}
