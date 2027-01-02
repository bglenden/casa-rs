// SPDX-License-Identifier: LGPL-3.0-or-later
//! A saved RefTable's lock and cell storage belong to its base table.

use std::fs::{File, Metadata};

use casa_aipsio::AipsIo;

use super::*;
use crate::TableWriteLock;
use crate::storage::table_control::{read_ref_table_file, write_ref_table_stream};
use crate::storage::{
    RefTableDatContents, TABLE_CONTROL_FILE, TABLE_INFO_FILE, TableDatResult,
    read_table_dat_dispatch,
};
use crate::table_path::rebase_table_keywords;

#[derive(Clone, Copy, PartialEq, Eq)]
enum ReferenceRoot {
    Plain,
    Any,
}

/// Ordered RefTable descriptors from the view to its root. No cells are read
/// and the returned path locates the backing table.
fn reference_chain(
    mut path: PathBuf,
    root: ReferenceRoot,
) -> Result<(PathBuf, Vec<RefTableDatContents>), TableError> {
    use crate::storage::table_control::{TableLink, read_table_link};

    let mut seen = std::collections::HashSet::new();
    let mut chain = Vec::new();
    loop {
        let control = path.join(TABLE_CONTROL_FILE);
        if !control.is_file() {
            if !path.exists() {
                return Err(crate::storage::StorageError::MissingPath(path).into());
            }
            return Err(crate::storage::StorageError::MissingControlFile(control).into());
        }
        match read_table_link(&control)? {
            TableLink::Plain => return Ok((path, chain)),
            TableLink::Concatenation if root == ReferenceRoot::Any || chain.is_empty() => {
                return Ok((path, chain));
            }
            TableLink::Concatenation => {
                return Err(TableError::Storage(
                    "reference base is a concatenated table".into(),
                ));
            }
            TableLink::Reference { .. } => {}
        }
        let real = std::fs::canonicalize(&path).map_err(crate::storage::StorageError::from)?;
        if !seen.insert(real) {
            return Err(TableError::Storage("reference table cycle".into()));
        }
        match read_table_dat_dispatch(&control)? {
            TableDatResult::Ref(reference) => {
                path = crate::table_path::add_directory_for_link(
                    &reference.parent_relative_path,
                    &path,
                );
                chain.push(reference);
            }
            TableDatResult::Plain(_) => return Ok((path, chain)),
            TableDatResult::Concat(_) if root == ReferenceRoot::Any || chain.is_empty() => {
                return Ok((path, chain));
            }
            TableDatResult::Concat(_) => {
                return Err(TableError::Storage(
                    "reference base is a concatenated table".into(),
                ));
            }
        }
    }
}

/// Resolve the backing directory that owns `table.lock` for `path`, reading
/// only the bounded link header of each RefTable hop without loading row maps.
pub(super) fn reference_lock_path(path: &Path) -> Result<PathBuf, TableError> {
    use crate::storage::table_control::{TableLink, read_table_link};

    let mut path = path.to_path_buf();
    let mut seen = std::collections::HashSet::new();
    loop {
        let control = path.join(TABLE_CONTROL_FILE);
        if !control.is_file() {
            if path.join("table.lock").is_file() {
                return Ok(path);
            }
            if !path.exists() {
                return Err(crate::storage::StorageError::MissingPath(path).into());
            }
            return Err(crate::storage::StorageError::MissingControlFile(control).into());
        }
        match read_table_link(&control) {
            Ok(TableLink::Plain | TableLink::Concatenation) => return Ok(path),
            Ok(TableLink::Reference { parent, .. }) => {
                let real =
                    std::fs::canonicalize(&path).map_err(crate::storage::StorageError::from)?;
                if !seen.insert(real) {
                    return Err(TableError::Storage("reference table cycle".into()));
                }
                path = crate::table_path::add_directory_for_link(&parent, &path);
            }
            // The descriptor of a plain base may be absent or incomplete
            // while its writer holds the lock. Wait at that directory and
            // defer validation to the locked open.
            Err(_) if path.join("table.lock").is_file() => return Ok(path),
            Err(error) => return Err(error.into()),
        }
    }
}

/// Resolve the lock directory and whether the pre-lock probe already observed
/// a direct plain table (so `open_automatic_parts` can defer to the locked
/// descriptor check).
pub(super) fn reference_lock_target(path: &Path) -> Result<(PathBuf, bool), TableError> {
    let control = path.join(TABLE_CONTROL_FILE);
    if control.is_file()
        && let Ok(crate::storage::table_control::TableLink::Plain) =
            crate::storage::table_control::read_table_link(&control)
    {
        return Ok((path.to_path_buf(), true));
    }
    reference_lock_path(path).map(|root| (root, false))
}

fn base_name<'a>(chain: &'a [RefTableDatContents], mut name: &'a str) -> &'a str {
    for view in chain {
        name = view.parent_column(name);
    }
    name
}

fn base_row(chain: &[RefTableDatContents], mut row: usize) -> Result<usize, TableError> {
    for view in chain {
        row = view
            .parent_row(row)
            .ok_or_else(|| TableError::Storage(format!("reference row {row} is out of bounds")))?;
    }
    Ok(row)
}

/// The writable physical cells of selected rows in a saved RefTable.
#[doc(hidden)]
pub struct ReferenceWriteProjection {
    /// The root MAIN directory. For a concatenation, the member locks
    /// protect its payloads.
    pub path: PathBuf,
    /// Root row numbers in the requested logical row order.
    pub rows: Vec<usize>,
    /// Physical column names in the requested logical column order.
    pub columns: Vec<String>,
}

/// Root descriptor and resolved physical row/column mapping for staging a `RefTable`.
pub(crate) struct ResolvedReferenceRoot {
    pub path: PathBuf,
    pub rows: Vec<u64>,
    pub columns: Vec<String>,
    pub root_nrrow: u64,
    pub row_order: bool,
    pub info: crate::TableInfo,
}

/// Prepared additions to a saved reference's column projection.
#[doc(hidden)]
pub struct ReferenceColumnPublication {
    root: PathBuf,
    layers: Vec<ReferenceColumnLayer>,
    /// Physical destination for each requested logical column, in order.
    pub columns: Vec<String>,
}

struct ReferenceColumnLayer {
    path: PathBuf,
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    directory: File,
    _descriptor: File,
    before: Metadata,
    contents: RefTableDatContents,
    changed: bool,
}

impl ReferenceColumnLayer {
    fn open(path: PathBuf) -> Result<Self, TableError> {
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        let directory = crate::publication::open_directory_identity(&path)
            .map_err(crate::storage::StorageError::from)?;
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        let descriptor = crate::publication::open_regular_directory_entry(
            &directory,
            std::ffi::OsStr::new(TABLE_CONTROL_FILE),
        )
        .map_err(crate::storage::StorageError::from)?;
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        let descriptor = File::open(path.join(TABLE_CONTROL_FILE))
            .map_err(crate::storage::StorageError::from)?;
        let before = descriptor
            .metadata()
            .map_err(crate::storage::StorageError::from)?;
        let contents = read_ref_table_file(
            descriptor
                .try_clone()
                .map_err(crate::storage::StorageError::from)?,
        )?;
        Ok(Self {
            path,
            #[cfg(any(target_os = "linux", target_os = "macos"))]
            directory,
            _descriptor: descriptor,
            before,
            contents,
            changed: false,
        })
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    fn publish(&self) -> Result<(), TableError> {
        use std::os::unix::fs::MetadataExt;
        let io = crate::storage::StorageError::from;
        let captured = self.directory.metadata().map_err(io)?;
        let current = std::fs::symlink_metadata(&self.path).map_err(io)?;
        if !current.file_type().is_dir()
            || (captured.dev(), captured.ino()) != (current.dev(), current.ino())
        {
            return Err(TableError::Storage(
                "saved reference directory was replaced".into(),
            ));
        }
        let mut staged = crate::publication::StagedDirectoryFile::new(&self.directory, &self.path)
            .map_err(io)?;
        let file = staged.file_mut();
        file.set_permissions(self.before.permissions())
            .map_err(io)?;
        write_ref_table_stream(
            AipsIo::new_read_write(file.try_clone().map_err(io)?),
            &self.contents,
        )?;
        staged
            .replace(std::ffi::OsStr::new(TABLE_CONTROL_FILE), &self.before)
            .map_err(io)?;
        Ok(())
    }

    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    fn publish(&self) -> Result<(), TableError> {
        let io = crate::storage::StorageError::from;
        let path = self.path.join(TABLE_CONTROL_FILE);
        let staged = tempfile::NamedTempFile::new_in(&self.path).map_err(io)?;
        staged
            .as_file()
            .set_permissions(self.before.permissions())
            .map_err(io)?;
        write_ref_table_stream(
            AipsIo::new_read_write(staged.as_file().try_clone().map_err(io)?),
            &self.contents,
        )?;
        let current = std::fs::metadata(&path).map_err(io)?;
        if self.before.len() != current.len()
            || self.before.modified().ok() != current.modified().ok()
        {
            return Err(TableError::Storage(
                "saved reference descriptor changed".into(),
            ));
        }
        staged.persist(path).map_err(|error| io(error.error))?;
        Ok(())
    }
}

impl ReferenceColumnPublication {
    /// Publish the extended column projections after their physical columns
    /// have been installed, under the same verified root write lock.
    pub fn publish(self, root: &Table, lock: &TableWriteLock) -> Result<Vec<PathBuf>, TableError> {
        if !lock.matches_table_path(&self.root)
            || !root
                .path()
                .is_some_and(|path| lock.matches_table_path(path))
        {
            return Err(TableError::NotLocked {
                operation: "publish saved reference columns".into(),
            });
        }
        for column in &self.columns {
            root.require_column(column)?;
        }
        let mut published = Vec::new();
        for layer in self.layers.into_iter().rev().filter(|layer| layer.changed) {
            layer.publish()?;
            published.push(layer.path);
        }
        Ok(published)
    }
}

impl Table {
    /// Plan adding same-name bindings to a saved reference where a logical
    /// column is missing. An existing ancestor binding still supplies its
    /// original physical name. The physical MAIN lock covers every view.
    #[doc(hidden)]
    pub fn prepare_reference_columns_holding(
        &self,
        columns: &[&str],
        lock: &TableWriteLock,
    ) -> Result<Option<ReferenceColumnPublication>, TableError> {
        use crate::storage::table_control::{TableLink, read_table_link};

        if !self.is_reference_table()? {
            return Ok(None);
        }
        let mut path = self.source_path.clone().expect("saved reference");
        let mut layers = Vec::new();
        let mut seen = HashSet::new();
        while crate::storage::table_control::is_reference_descriptor(
            &path.join(TABLE_CONTROL_FILE),
        )? {
            path = path
                .canonicalize()
                .map_err(crate::storage::StorageError::from)?;
            if !seen.insert(path.clone()) {
                return Err(TableError::Storage("reference table cycle".into()));
            }
            let layer = ReferenceColumnLayer::open(path)?;
            path = crate::table_path::add_directory_for_link(
                &layer.contents.parent_relative_path,
                &layer.path,
            );
            layers.push(layer);
        }
        if layers.is_empty() {
            return Err(TableError::Storage(
                "saved reference descriptor changed".into(),
            ));
        }
        match read_table_link(&path.join(TABLE_CONTROL_FILE))? {
            TableLink::Plain => {}
            TableLink::Concatenation => {
                return Err(TableError::Storage(
                    "reference base is a concatenated table".into(),
                ));
            }
            TableLink::Reference { .. } => {
                return Err(TableError::Storage(
                    "saved reference descriptor changed".into(),
                ));
            }
        }
        if !lock.matches_table_path(&path) {
            return Err(TableError::NotLocked {
                operation: "prepare saved reference columns".into(),
            });
        }
        let mut physical = Vec::with_capacity(columns.len());
        for &column in columns {
            let mut name = column.to_owned();
            for layer in &mut layers {
                if layer.contents.column_names.contains(&name) {
                    name = layer.contents.parent_column(&name).to_owned();
                } else {
                    layer.contents.column_names.push(name.clone());
                    layer
                        .contents
                        .column_name_map
                        .push((name.clone(), name.clone()));
                    layer.changed = true;
                }
            }
            physical.push(name);
        }
        Ok(Some(ReferenceColumnPublication {
            root: path,
            layers,
            columns: physical,
        }))
    }

    /// Resolve selected logical rows and columns through their saved references.
    /// Repeated rows remain repeated. The caller must verify the descriptors
    /// after acquiring the returned root's write lock.
    ///
    /// # Errors
    /// A requested cell is outside the view or a descriptor is unreadable.
    #[doc(hidden)]
    pub fn reference_write_projection(
        &self,
        rows: &[usize],
        columns: &[&str],
    ) -> Result<Option<ReferenceWriteProjection>, TableError> {
        self.reference_projection(rows, columns, ReferenceRoot::Plain)
    }

    /// Resolve saved row and column maps through to a plain or concatenated
    /// root. Rows are in logical input order, including any repetitions.
    /// A caller that writes cells must resolve a concatenated root to its
    /// member tables and verify the layout under those members' write locks.
    /// # Errors
    /// A requested cell is outside the view or a descriptor is unreadable.
    #[doc(hidden)]
    pub fn reference_root_projection(
        &self,
        rows: &[usize],
        columns: &[&str],
    ) -> Result<Option<ReferenceWriteProjection>, TableError> {
        self.reference_projection(rows, columns, ReferenceRoot::Any)
    }

    fn reference_projection(
        &self,
        rows: &[usize],
        columns: &[&str],
        root: ReferenceRoot,
    ) -> Result<Option<ReferenceWriteProjection>, TableError> {
        let Some(source) = &self.source_path else {
            return Ok(None);
        };
        let (root, chain) = reference_chain(source.clone(), root)?;
        if chain.is_empty() {
            return Ok(None);
        }
        let rows = rows
            .iter()
            .map(|&row| base_row(&chain, row))
            .collect::<Result<_, _>>()?;
        let columns = columns
            .iter()
            .map(|&column| {
                self.require_column(column)?;
                Ok(base_name(&chain, column).to_owned())
            })
            .collect::<Result<_, TableError>>()?;
        Ok(Some(ReferenceWriteProjection {
            path: root,
            rows,
            columns,
        }))
    }

    /// Whether this handle already retains a parsed plain-table descriptor.
    pub(crate) fn has_retained_plain_table_dat(&self) -> bool {
        self.inner.retained_plain_table_dat().is_some()
    }

    /// Resolve saved reference row and column maps directly to the root
    /// (`PlainTable` or `ConcatTable`) without loading full intermediate row
    /// maps or opening the root `Table`.
    /// Returns `Ok(None)` when `self` is not backed by a saved `RefTable`.
    pub(crate) fn resolve_reference_root_for_save(
        &self,
        rows: &[usize],
        columns: &[String],
    ) -> Result<Option<ResolvedReferenceRoot>, TableError> {
        let Some(mut path) = self.source_path.clone() else {
            return Ok(None);
        };
        let Some(first) = crate::storage::table_control::read_first_ref_chain_step(
            &path.join(TABLE_CONTROL_FILE),
            rows,
            columns,
        )?
        else {
            return Ok(None);
        };
        let (parent_relative_path, mut mapped_rows, mut mapped_columns) =
            (first.parent_relative_path, first.rows, first.columns);
        let mut seen = HashSet::new();
        seen.insert(std::fs::canonicalize(&path).map_err(crate::storage::StorageError::from)?);
        path = crate::table_path::add_directory_for_link(&parent_relative_path, &path);
        let (is_plain, header_nrrow) = loop {
            let real = std::fs::canonicalize(&path).map_err(crate::storage::StorageError::from)?;
            if !seen.insert(real) {
                return Err(TableError::Storage("reference table cycle".into()));
            }
            let control = path.join(TABLE_CONTROL_FILE);
            match crate::storage::table_control::read_ref_chain_step(
                &control,
                &mut mapped_rows,
                &mut mapped_columns,
            )? {
                crate::storage::table_control::RefChainStep::Ref {
                    parent_relative_path,
                } => {
                    path = crate::table_path::add_directory_for_link(&parent_relative_path, &path);
                }
                crate::storage::table_control::RefChainStep::Plain { nrrow } => {
                    break (true, nrrow);
                }
                crate::storage::table_control::RefChainStep::Concat { nrrow } => {
                    break (false, nrrow);
                }
            }
        };
        #[cfg(unix)]
        let root_nrrow = if is_plain {
            crate::lock::read_sync_data_from_table_dir(&path)
                .ok()
                .flatten()
                .map(|sync| sync.nrrow)
                .filter(|&n| n != 0)
                .unwrap_or(header_nrrow)
        } else {
            header_nrrow
        };
        #[cfg(not(unix))]
        let root_nrrow = {
            let _ = is_plain;
            header_nrrow
        };
        let mut row_order = true;
        let mut prev = 0u64;
        for (i, &row) in mapped_rows.iter().enumerate() {
            if row >= root_nrrow {
                return Err(TableError::RowIndexOutOfRange {
                    index: usize::try_from(row).unwrap_or(usize::MAX),
                    count: usize::try_from(root_nrrow).unwrap_or(usize::MAX),
                });
            }
            if i > 0 && row <= prev {
                row_order = false;
            }
            prev = row;
        }
        let info = crate::storage::load_table_info(&path);
        Ok(Some(ResolvedReferenceRoot {
            path,
            rows: mapped_rows,
            columns: mapped_columns,
            root_nrrow,
            row_order,
            info,
        }))
    }

    pub(crate) fn reference_column_manager_type(
        &self,
        column: &str,
    ) -> Result<Option<String>, TableError> {
        let Some(source) = self.source_path.as_ref() else {
            return Ok(None);
        };
        let (root, chain) = reference_chain(source.clone(), ReferenceRoot::Plain)?;
        if chain.is_empty() {
            return Ok(None);
        }
        let root_table = Table::open_metadata_only(TableOptions::new(root))?;
        let name = base_name(&chain, column);
        Ok(root_table
            .data_manager_info()
            .iter()
            .find(|manager| manager.columns.iter().any(|column| column == name))
            .map(|manager| manager.dm_type.clone()))
    }

    /// Apply cell changes through the saved row/column projection under
    /// the view's already-held write lock. Return false for plain tables.
    pub(super) fn try_save_reference_cells(
        &mut self,
        columns: &[&str],
        changed_rows: &[usize],
        allow_rewrite: bool,
    ) -> Result<bool, TableError> {
        let Some(source) = self.source_path.clone() else {
            return Ok(false);
        };
        let (root, chain) = reference_chain(source, ReferenceRoot::Plain)?;
        if chain.is_empty() {
            return Ok(false);
        }
        if columns
            .iter()
            .any(|name| self.virtual_columns.contains(*name))
            || !self.virtual_bindings.is_empty()
        {
            return Err(TableError::Storage(
                "partial in-place save takes physical column values".to_string(),
            ));
        }
        for column in columns {
            self.require_writable_column(column)?;
        }
        self.check_reference_base(&root)?;
        let mut base = Table::open_without_lock(TableOptions::new(&root))?;
        let mut selected_columns: Vec<_> =
            columns.iter().map(|col| base_name(&chain, col)).collect();
        selected_columns.sort_unstable();
        selected_columns.dedup();
        let changed_rows = if changed_rows.is_empty() {
            (0..self.row_count()).collect::<Vec<_>>()
        } else {
            changed_rows.to_vec()
        };
        let mut selected_rows = Vec::new();
        for &row in &changed_rows {
            let index = base_row(&chain, row)?;
            for &column in columns {
                let name = base_name(&chain, column);
                let descriptor = self
                    .schema()
                    .and_then(|schema| schema.column(column))
                    .ok_or_else(|| TableError::SchemaColumnUnknown {
                        column: column.to_string(),
                    })?;
                // Mutated scalar/array cells are in the overlay. Read
                // those directly instead of loading the parent rows.
                match descriptor.column_type() {
                    crate::ColumnType::Scalar => match self.get_scalar_cell(row, column) {
                        Ok(value) => base.write_scalar_cell_bound(index, name, value.clone())?,
                        Err(TableError::ColumnNotFound { .. }) => {}
                        Err(error) => return Err(error),
                    },
                    crate::ColumnType::Array(_) => match self.get_array_cell(row, column) {
                        Ok(value) => base.write_array_cell_bound(index, name, value.clone())?,
                        Err(TableError::ColumnNotFound { .. }) => {}
                        Err(error) => return Err(error),
                    },
                    crate::ColumnType::Record => {
                        base.set_cell(index, name, Value::Record(self.record_cell(row, column)?))?;
                    }
                }
            }
            selected_rows.push(index);
        }
        if selected_rows.is_empty() {
            // Avoid passing an empty row slice to `persist_selected_rows_in_place`,
            // which interprets `&[]` as "rewrite every row of `base`".
            self.inner.note_selected_cells_saved(columns, &[]);
            return Ok(true);
        }
        selected_rows.sort_unstable();
        selected_rows.dedup();
        self.note_persisted_write(&root);
        let result = base.persist_selected_rows_in_place(&selected_columns, &selected_rows);
        if allow_rewrite
            && matches!(&result, Err(TableError::Storage(message)) if message.starts_with("partial in-place save does not support"))
            && let Some(options) = base.single_rewrite_options()?
        {
            self.save_reference_base_under_held_lock(&mut base, options)?;
        } else {
            result?;
        }
        let mut changed_rows = changed_rows;
        changed_rows.sort_unstable();
        self.inner.note_selected_cells_saved(columns, &changed_rows);
        Ok(true)
    }

    /// Save a single-manager reference base using this view's already-held
    /// root lock state so `Table::save` does not attempt a second in-process
    /// write lock acquisition on the same directory.
    fn save_reference_base_under_held_lock(
        &mut self,
        base: &mut Table,
        options: TableOptions,
    ) -> Result<(), TableError> {
        #[cfg(unix)]
        {
            struct RestoreLock<'a> {
                owner: &'a mut Option<LockState>,
                base: &'a mut Table,
            }
            impl Drop for RestoreLock<'_> {
                fn drop(&mut self) {
                    *self.owner = self.base.lock_state.take();
                }
            }
            base.lock_state = self.lock_state.take();
            let guard = RestoreLock {
                owner: &mut self.lock_state,
                base,
            };
            guard.base.save(options)
        }
        #[cfg(not(unix))]
        {
            base.save(options)
        }
    }

    fn check_reference_base(&self, base: &Path) -> Result<(), TableError> {
        #[cfg(unix)]
        if let Some(lock) = &self.lock_state
            && !locking::same_directory(&lock.path, base)
        {
            return Err(TableError::Storage(
                "the saved reference now points to a different base; reopen it".into(),
            ));
        }
        #[cfg(not(unix))]
        let _ = base;
        Ok(())
    }

    /// RefTable keywords (table and column) belong to the base table.
    /// TableInfo is stored beside the view's descriptor.
    pub(super) fn try_save_reference_metadata(
        &self,
        destination: &Path,
    ) -> Result<bool, TableError> {
        if !self
            .source_path
            .as_deref()
            .is_some_and(|path| locking::same_directory(path, destination))
        {
            return Ok(false);
        }
        let (root, chain) = reference_chain(destination.to_path_buf(), ReferenceRoot::Plain)?;
        let Some(top) = chain.first() else {
            return Ok(false);
        };
        self.check_reference_base(&root)?;
        let mut table = Table::open_without_lock(TableOptions::new(&root))?;
        let view = self.source_path.as_deref().expect("saved reference");
        let mut keywords = self.keywords().clone();
        rebase_table_keywords(&mut keywords, view, &root);
        *table.keywords_mut() = keywords;
        for column in &top.column_names {
            let mut keywords = self.column_keywords(column).cloned().unwrap_or_default();
            rebase_table_keywords(&mut keywords, view, &root);
            table.set_column_keywords(base_name(&chain, column), keywords);
        }
        self.note_persisted_write(&root);
        table.save_metadata_under_lock(TableOptions::new(&root))?;
        write_table_info_atomically(destination, self.info())?;
        self.inner.note_metadata_saved();
        Ok(true)
    }
}

fn write_table_info_atomically(
    destination: &Path,
    info: &crate::TableInfo,
) -> Result<(), TableError> {
    use std::io::Write;
    let io = crate::storage::StorageError::from;
    let info_path = destination.join(TABLE_INFO_FILE);
    if let Ok(meta) = std::fs::symlink_metadata(&info_path)
        && meta.file_type().is_symlink()
    {
        return Err(TableError::Storage(
            "refusing to overwrite symlinked table.info".into(),
        ));
    }
    let mut staged = tempfile::Builder::new()
        .prefix("table.info_tmp.")
        .tempfile_in(destination)
        .map_err(io)?;
    staged.write_all(info.to_string().as_bytes()).map_err(io)?;
    crate::publication::sync_publication_file(staged.as_file()).map_err(io)?;
    staged
        .persist(&info_path)
        .map_err(|error| io(error.error))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::{ColumnSchema, TableSchema};
    use crate::{DataManagerKind, LockMode, LockOptions};
    use casa_core::{PrimitiveType, RecordField, RecordValue, ScalarValue, Value};

    fn make_record_table(path: &Path) {
        let schema = TableSchema::new(vec![
            ColumnSchema::scalar("id", PrimitiveType::Int32),
            ColumnSchema::record("meta"),
        ])
        .unwrap();
        let mut table = Table::with_schema(schema);
        for i in 0..3_i32 {
            let meta = RecordValue::new(vec![RecordField::new(
                "tag",
                Value::Scalar(ScalarValue::Int32(i * 10)),
            )]);
            table
                .add_row(RecordValue::new(vec![
                    RecordField::new("id", Value::Scalar(ScalarValue::Int32(i))),
                    RecordField::new("meta", Value::Record(meta)),
                ]))
                .unwrap();
        }
        table
            .save(TableOptions::new(path).with_data_manager(DataManagerKind::StManAipsIO))
            .unwrap();
    }

    #[test]
    fn locked_ref_table_record_rewrite_does_not_self_deadlock() {
        let dir = tempfile::tempdir().unwrap();
        let base_path = dir.path().join("base.tab");
        let ref_path = dir.path().join("ref.tab");
        make_record_table(&base_path);

        let base = Table::open(TableOptions::new(&base_path)).unwrap();
        base.select_rows(&[2, 0])
            .unwrap()
            .save(TableOptions::new(&ref_path))
            .unwrap();
        drop(base);

        let mut view = Table::open_with_lock(
            TableOptions::new(&ref_path),
            LockOptions::new(LockMode::UserLocking),
        )
        .unwrap();
        assert!(view.lock(LockType::Write, 1).unwrap());
        let updated = RecordValue::new(vec![RecordField::new(
            "tag",
            Value::Scalar(ScalarValue::Int32(999)),
        )]);
        view.set_cell(0, "meta", Value::Record(updated)).unwrap();
        view.unlock().unwrap();
        drop(view);

        let reopened = Table::open(TableOptions::new(&base_path)).unwrap();
        assert_eq!(
            reopened.record_cell(2, "meta").unwrap().get("tag"),
            Some(&Value::Scalar(ScalarValue::Int32(999)))
        );
        assert_eq!(
            reopened.record_cell(0, "meta").unwrap().get("tag"),
            Some(&Value::Scalar(ScalarValue::Int32(0)))
        );
    }

    #[test]
    fn empty_ref_table_save_selected_columns_does_not_rewrite_base() {
        let dir = tempfile::tempdir().unwrap();
        let base_path = dir.path().join("base.tab");
        let ref_path = dir.path().join("empty_ref.tab");
        make_record_table(&base_path);

        let base = Table::open(TableOptions::new(&base_path)).unwrap();
        base.select_rows(&[])
            .unwrap()
            .save(TableOptions::new(&ref_path))
            .unwrap();
        drop(base);

        let before = std::fs::read(base_path.join(TABLE_CONTROL_FILE)).unwrap();
        let mut view = Table::open(TableOptions::new(&ref_path)).unwrap();
        assert!(view.try_save_reference_cells(&["id"], &[], false).unwrap());
        let after = std::fs::read(base_path.join(TABLE_CONTROL_FILE)).unwrap();
        assert_eq!(before, after);
    }

    #[test]
    fn try_save_reference_cells_rejects_virtual_columns_before_writing() {
        let dir = tempfile::tempdir().unwrap();
        let base_path = dir.path().join("base.tab");
        let ref_path = dir.path().join("ref.tab");
        make_record_table(&base_path);

        let base = Table::open(TableOptions::new(&base_path)).unwrap();
        base.select_rows(&[0])
            .unwrap()
            .save(TableOptions::new(&ref_path))
            .unwrap();
        drop(base);

        let mut view = Table::open(TableOptions::new(&ref_path)).unwrap();
        view.virtual_columns.insert("id".into());
        let err = view
            .try_save_reference_cells(&["id"], &[0], false)
            .expect_err("virtual columns must be rejected");
        assert!(err.to_string().contains("physical column values"), "{err}");
    }

    #[test]
    fn prepare_reference_columns_rejects_concat_base() {
        let dir = tempfile::tempdir().unwrap();
        let part_a = dir.path().join("part_a.tab");
        let part_b = dir.path().join("part_b.tab");
        let concat_path = dir.path().join("concat.tab");
        let ref_path = dir.path().join("ref_concat.tab");
        make_record_table(&part_a);
        make_record_table(&part_b);

        let a = Table::open(TableOptions::new(&part_a)).unwrap();
        let b = Table::open(TableOptions::new(&part_b)).unwrap();
        let concat = Table::concat(vec![a, b]).unwrap();
        concat.save(TableOptions::new(&concat_path)).unwrap();
        drop(concat);

        let concat_disk = Table::open(TableOptions::new(&concat_path)).unwrap();
        concat_disk
            .select_rows(&[0, 3])
            .unwrap()
            .save(TableOptions::new(&ref_path))
            .unwrap();
        drop(concat_disk);

        let lock = TableWriteLock::acquire(&concat_path, 1).unwrap();
        let view = Table::open(TableOptions::new(&ref_path)).unwrap();
        let err = view
            .prepare_reference_columns_holding(&["scratch"], &lock)
            .err()
            .expect("concat base must be rejected");
        assert!(err.to_string().contains("concatenated table"), "{err}");
        lock.release().unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn try_save_reference_metadata_refuses_symlinked_table_info() {
        use std::os::unix::fs::symlink;

        let dir = tempfile::tempdir().unwrap();
        let base_path = dir.path().join("base.tab");
        let ref_path = dir.path().join("ref.tab");
        let victim = dir.path().join("victim.txt");
        std::fs::write(&victim, "original").unwrap();
        make_record_table(&base_path);

        let base = Table::open(TableOptions::new(&base_path)).unwrap();
        base.select_rows(&[0])
            .unwrap()
            .save(TableOptions::new(&ref_path))
            .unwrap();
        drop(base);

        let info_path = ref_path.join(TABLE_INFO_FILE);
        if info_path.exists() {
            std::fs::remove_file(&info_path).unwrap();
        }
        symlink(&victim, &info_path).unwrap();

        let view = Table::open(TableOptions::new(&ref_path)).unwrap();
        let err = view
            .save_metadata_only(TableOptions::new(&ref_path))
            .expect_err("symlinked table.info must be rejected");
        assert!(err.to_string().contains("symlinked table.info"), "{err}");
        assert_eq!(std::fs::read_to_string(&victim).unwrap(), "original");
    }
}
