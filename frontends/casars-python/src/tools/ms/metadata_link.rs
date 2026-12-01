// SPDX-License-Identifier: LGPL-3.0-or-later
//! Read-only metadata attached to an MS tool's current selection.

use std::borrow::Cow;
use std::collections::HashMap;
use std::fs::{self, Metadata};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use casa_ms::{MeasurementSet, MsError, MsResult, SubtableId};
use casa_tables::{Table, TableOptions, TablePartNames};
use pyo3::prelude::*;
use tempfile::TempDir;

use super::attachment::AttachmentState;
use super::attachment_info::PlainRows;
use super::{AttachedMs, PyMsTool, runtime_error};
use crate::tools::msmetadata::PyMsMetadata;

struct State {
    selected: Option<Arc<[usize]>>,
    plain_rows: Option<PlainRows>,
    view: Option<Arc<MetadataView>>,
}

/// The metadata tools from one MS attachment share its current selection.
pub(in crate::tools) struct MetadataLink {
    path: PathBuf,
    name: PathBuf,
    directory: Metadata,
    original_rows: usize,
    live_concatenation: bool,
    memory: bool,
    state: Mutex<State>,
}

pub(in crate::tools) struct MetadataSnapshot {
    pub(in crate::tools) ms: MeasurementSet,
    // The lazy MS table keeps the selection descriptors alive while reading.
    view: Arc<MetadataView>,
}

type SourceAndRows = (Arc<MetadataSnapshot>, Option<Arc<[usize]>>);

pub(super) fn compose_rows<'a>(
    base: Option<&'a [usize]>,
    relative: Option<&'a [usize]>,
) -> Option<Cow<'a, [usize]>> {
    match (base, relative) {
        (Some(base), Some(relative)) => {
            Some(Cow::Owned(relative.iter().map(|&row| base[row]).collect()))
        }
        (base, relative) => relative.or(base).map(Cow::Borrowed),
    }
}

pub(super) struct MetadataView {
    path: PathBuf,
    links: Option<HashMap<SubtableId, PathBuf>>,
    _scratch: Option<TempDir>,
}

impl MetadataSnapshot {
    pub(in crate::tools) fn open(path: &Path) -> MsResult<Self> {
        let (view, main) = MetadataView::prepare(path, None)?;
        let view = Arc::new(view);
        if let Some(main) = main {
            let links = view.links.as_ref().expect("a concatenated view has links");
            let ms = MeasurementSet::with_open_main(main, view.path.clone(), links)?;
            return Ok(Self { ms, view });
        }
        Self::from_view(view)
    }

    fn from_view(view: Arc<MetadataView>) -> MsResult<Self> {
        let ms = match &view.links {
            Some(links) => MeasurementSet::open_with_subtable_paths(&view.path, links)?,
            None => MeasurementSet::open(&view.path)?,
        };
        Ok(Self { ms, view })
    }
}

impl MetadataLink {
    fn new(attached: &AttachedMs, selected: Option<Arc<[usize]>>) -> Self {
        Self {
            path: attached.path.clone(),
            name: attached.name.clone(),
            directory: attached.directory.clone(),
            original_rows: attached.original_rows,
            live_concatenation: matches!(attached.part_names, TablePartNames::Concatenation { .. }),
            memory: attached.memory_ms.is_some(),
            state: Mutex::new(State {
                selected,
                plain_rows: attached
                    .plain_rows
                    .as_ref()
                    .map(|_| PlainRows::new(&attached.path)),
                view: None,
            }),
        }
    }

    pub(in crate::tools) fn name(&self) -> &Path {
        &self.name
    }

    pub(in crate::tools) fn row_count(&self) -> MsResult<usize> {
        self.verify_directory()?;
        let state = self
            .state
            .lock()
            .map_err(|error| MsError::InvalidInput(error.to_string()))?;
        if let Some(rows) = &state.selected {
            return Ok(rows.len());
        }
        let rows = match &state.plain_rows {
            Some(rows) => rows.count(&self.path)?,
            None if self.live_concatenation => {
                Table::open(TableOptions::new(&self.path))?.row_count()
            }
            None => self.original_rows,
        };
        self.verify_directory()?;
        Ok(rows)
    }

    pub(in crate::tools) fn spectral_window_count(&self) -> MsResult<usize> {
        self.verify_directory()?;
        // A MAIN row selection leaves its linked spectral-window table intact.
        let main = Table::open(TableOptions::new(&self.path))?;
        let paths = MeasurementSet::linked_subtable_paths(&main, SubtableId::SpectralWindow)?;
        let mut count = 0;
        for path in paths {
            count += Table::open(TableOptions::new(path))?.row_count();
        }
        self.verify_directory()?;
        Ok(count)
    }

    pub(in crate::tools) fn verify_directory(&self) -> MsResult<()> {
        if self.memory {
            return Ok(());
        }
        let valid =
            fs::metadata(&self.path).is_ok_and(|current| same_directory(&self.directory, &current));
        if valid {
            return Ok(());
        }
        Err(MsError::InvalidInput(format!(
            "original MeasurementSet attachment at {} is unavailable or has been replaced",
            self.name.display()
        )))
    }

    pub(super) fn set_selected(&self, selected: Option<Arc<[usize]>>) -> MsResult<()> {
        let mut state = self
            .state
            .lock()
            .map_err(|error| MsError::InvalidInput(error.to_string()))?;
        state.selected = selected;
        state.view = None;
        Ok(())
    }

    /// Drop the cached view so current metadata is read with the same rows.
    pub(super) fn invalidate_view(&self) -> MsResult<()> {
        let mut state = self
            .state
            .lock()
            .map_err(|error| MsError::InvalidInput(error.to_string()))?;
        state.view = None;
        Ok(())
    }

    /// Open the source MAIN and its subtables, with the view's row indices
    /// separately for callers that can project selected rows directly.
    pub(super) fn source_and_rows(&self) -> MsResult<SourceAndRows> {
        self.verify_directory()?;
        let rows = self.selected_rows()?;
        let snapshot = if rows.is_some() {
            Arc::new(MetadataSnapshot::open(&self.path)?)
        } else {
            self.snapshot(None)?
        };
        self.verify_directory()?;
        Ok((snapshot, rows))
    }

    pub(super) fn selected_rows(&self) -> MsResult<Option<Arc<[usize]>>> {
        self.state
            .lock()
            .map(|state| state.selected.clone())
            .map_err(|error| MsError::InvalidInput(error.to_string()))
    }

    pub(super) fn snapshot_relative_rows(
        &self,
        rows: Option<&[usize]>,
    ) -> MsResult<Arc<MetadataSnapshot>> {
        let Some(rows) = rows else {
            return self.snapshot(None);
        };
        self.verify_directory()?;
        let working = self.selected_rows()?;
        let rows = compose_rows(working.as_deref(), Some(rows));
        let view = Arc::new(MetadataView::new(&self.path, rows.as_deref())?);
        let snapshot = MetadataSnapshot::from_view(view)?;
        self.verify_directory()?;
        Ok(Arc::new(snapshot))
    }

    pub(in crate::tools) fn snapshot(
        &self,
        cached: Option<&Arc<MetadataSnapshot>>,
    ) -> MsResult<Arc<MetadataSnapshot>> {
        let view = self.working_view()?;
        if let Some(snapshot) = cached
            && Arc::ptr_eq(&snapshot.view, &view)
        {
            return Ok(Arc::clone(snapshot));
        }
        let snapshot = MetadataSnapshot::from_view(view)?;
        self.verify_directory()?;
        Ok(Arc::new(snapshot))
    }

    pub(super) fn working_view(&self) -> MsResult<Arc<MetadataView>> {
        self.verify_directory()?;
        let mut state = self
            .state
            .lock()
            .map_err(|error| MsError::InvalidInput(error.to_string()))?;
        if state.view.is_none() {
            state.view = Some(Arc::new(MetadataView::new(
                &self.path,
                state.selected.as_deref(),
            )?));
        }
        Ok(Arc::clone(
            state.view.as_ref().expect("metadata view exists"),
        ))
    }
}

impl MetadataView {
    pub(super) fn path(&self) -> &Path {
        &self.path
    }

    fn new(main: &Path, selected: Option<&[usize]>) -> MsResult<Self> {
        Self::prepare(main, selected).map(|(view, _)| view)
    }

    fn prepare(main: &Path, selected: Option<&[usize]>) -> MsResult<(Self, Option<Table>)> {
        let concatenated = Table::has_concatenated_parts(main)?;
        if selected.is_none() && !concatenated {
            return Ok((
                Self {
                    path: main.to_path_buf(),
                    links: None,
                    _scratch: None,
                },
                None,
            ));
        }
        let source = Table::open(TableOptions::new(main))?;
        let view = tempfile::Builder::new()
            .prefix("casars-ms-metadata-")
            .tempdir()
            .map_err(|error| MsError::InvalidInput(error.to_string()))?;
        let path = if let Some(rows) = selected {
            let path = view.path().join("selection.ms");
            source.select_rows(rows)?.save(TableOptions::new(&path))?;
            path
        } else {
            main.to_path_buf()
        };
        let links = if concatenated {
            Some(concatenated_subtables(&source, view.path())?)
        } else {
            None
        };
        Ok((
            Self {
                path,
                links,
                _scratch: Some(view),
            },
            selected.is_none().then_some(source),
        ))
    }
}

pub(super) fn same_directory(expected: &Metadata, current: &Metadata) -> bool {
    if !current.is_dir() {
        return false;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        expected.dev() == current.dev() && expected.ino() == current.ino()
    }
    #[cfg(not(unix))]
    {
        expected
            .created()
            .ok()
            .zip(current.created().ok())
            .is_some_and(|(expected, current)| expected == current)
    }
}

fn concatenated_subtables(main: &Table, scratch: &Path) -> MsResult<HashMap<SubtableId, PathBuf>> {
    let ids = SubtableId::ALL_REQUIRED
        .iter()
        .chain(SubtableId::ALL_OPTIONAL)
        .copied()
        .collect::<Vec<_>>();
    let mut linked = MeasurementSet::linked_subtables(main, &ids)?;
    let mut result = HashMap::new();
    for id in ids {
        let Some(paths) = linked.remove(&id) else {
            continue;
        };
        let path = if let [path] = paths.as_slice() {
            path.clone()
        } else {
            let tables = paths
                .into_iter()
                .map(|path| Table::open(TableOptions::new(path)))
                .collect::<Result<Vec<_>, _>>()?;
            let path = scratch.join(id.name());
            Table::concat(tables)?.save(TableOptions::new(&path))?;
            path
        };
        result.insert(id, path);
    }
    Ok(result)
}

impl AttachedMs {
    pub(super) fn reset_visibility_selection(&mut self) -> PyResult<()> {
        self.set_selected_rows(None)?;
        self.selection_state = super::selection_indices::SelectionState::default();
        self.visibility.reset_selection();
        Ok(())
    }

    pub(super) fn set_selected_rows(&mut self, rows: Option<Vec<usize>>) -> PyResult<()> {
        self.publish_selected_rows(rows.map(Arc::from))
    }

    fn publish_selected_rows(&mut self, rows: Option<Arc<[usize]>>) -> PyResult<()> {
        if let Some(metadata) = self.metadata.get() {
            metadata.set_selected(rows.clone()).map_err(runtime_error)?;
        }
        self.selected_rows = rows;
        self.exact_time_metadata = None;
        self.legacy_selection = Default::default();
        Ok(())
    }

    pub(super) fn synchronize_metadata_selection(&mut self) -> PyResult<()> {
        if self.exact_time_metadata.is_some() {
            self.publish_selected_rows(self.selected_rows.clone())?;
        } else {
            // CASA's setNewSel also resets the MSSelector when the same
            // modern row view can be reused.
            self.legacy_selection = Default::default();
        }
        Ok(())
    }

    pub(super) fn set_exact_time_rows(&mut self, rows: Vec<usize>) {
        // CASA updates its selected view for TIMES while leaving the working
        // view used by metadata() at the previous selection.
        drop(self.working_metadata_link());
        let rows = Some(Arc::from(rows));
        self.exact_time_metadata = Some(Arc::new(MetadataLink::new(self, rows.clone())));
        self.selected_rows = rows;
    }

    pub(super) fn metadata_link(&self) -> Arc<MetadataLink> {
        if let Some(link) = &self.exact_time_metadata {
            return Arc::clone(link);
        }
        self.working_metadata_link()
    }

    pub(super) fn working_metadata_link(&self) -> Arc<MetadataLink> {
        Arc::clone(
            self.metadata
                .get_or_init(|| Arc::new(MetadataLink::new(self, self.selected_rows.clone()))),
        )
    }
}

#[pymethods]
impl PyMsTool {
    #[pyo3(signature = (cachesize = None), text_signature = "($self, cachesize=50.0)")]
    fn metadata(
        &self,
        py: Python<'_>,
        cachesize: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyMsMetadata>> {
        // The legacy float binding also accepts nonnumeric inputs. As in
        // CASA, the cache budget affects retained metadata, never results.
        let megabytes = cachesize
            .and_then(|value| value.extract::<f32>().ok())
            .unwrap_or(50.0);
        let metadata = py.detach(|| {
            let attached = self.attached.lock_state()?;
            match &*attached {
                AttachmentState::Native(attached) => {
                    let link = attached.as_ref().map(AttachedMs::working_metadata_link);
                    Ok(PyMsMetadata::from_ms(link, megabytes.into()))
                }
                #[cfg(unix)]
                AttachmentState::Msv4 { name, reader, .. } => reader
                    .catalogue_attachment(name)
                    .map(PyMsMetadata::from_msv4)
                    .map_err(super::attachment::msv4_error),
            }
        })?;
        Py::new(py, metadata)
    }

    #[pyo3(signature = (), text_signature = "($self)")]
    fn reset(&self, py: Python<'_>) -> PyResult<bool> {
        py.detach(|| {
            let mut state = self.attached.lock_state()?;
            match &mut *state {
                AttachmentState::Native(attached) => {
                    if let Some(ms) = attached.as_mut() {
                        ms.reset_visibility_selection()?;
                    }
                    Ok(true)
                }
                #[cfg(unix)]
                AttachmentState::Msv4 { state, .. } => {
                    state.reset();
                    Ok(true)
                }
            }
        })
    }
}
