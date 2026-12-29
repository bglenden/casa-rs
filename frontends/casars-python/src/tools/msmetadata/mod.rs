// SPDX-License-Identifier: LGPL-3.0-or-later
//! CASA's `msmetadata` tool (msmd): every method of CASA 6.7.6.14's binding,
//! with its signature (ADR-0017, #1025).

mod antenna_metadata;
mod catalogue_scans;
mod column_units;
mod data_description;
mod direction_metadata;
mod intents;
mod main_quantities;
mod main_scalar_batches;
mod main_summary;
mod names;
mod observation_metadata;
mod scan_index;
mod scan_queries;
mod source_metadata;
mod spectral;
mod spectral_classes;
mod spw_membership;
pub(crate) mod surface;
mod time_state_queries;

use std::path::Path;
use std::sync::{Arc, Mutex, Weak};

use casa_ms::observation_io::{Msv4CatalogueSource, ObservationError, is_msv4_store};
use casa_ms::{MeasurementSet, MsResult};
use casa_tables::lexical_absolute;
use pyo3::exceptions::{PyNotImplementedError, PyRuntimeError};
use pyo3::prelude::*;

use super::ms::metadata_link::{MetadataLink, MetadataSnapshot};
pub(super) use direction_metadata::direction_record;
use scan_index::ScanIndex;

/// CASA's `msmetadata` tool.
#[pyclass(name = "msmetadata", module = "casars.tools", frozen)]
pub(crate) struct PyMsMetadata {
    attached: Mutex<Option<Binding>>,
}

enum Binding {
    Native(Attachment),
    Msv4(Msv4CatalogueSource),
}

impl Binding {
    fn name(&self) -> &Path {
        match self {
            Self::Native(attachment) => attachment.source.name(),
            Self::Msv4(source) => source.name(),
        }
    }
}

struct Attachment {
    source: Source,
    max_cache_bytes: usize,
    spectral_windows: Option<usize>,
    snapshot: Option<Arc<MetadataSnapshot>>,
    // Reuse the admission estimate for this immutable index on linked queries.
    scans: Option<(ScanIndex, usize)>,
    scan_source: Weak<MetadataSnapshot>,
}

enum Source {
    Open(Arc<MetadataSnapshot>),
    Linked(Arc<MetadataLink>),
}

impl Source {
    fn name(&self) -> &Path {
        match self {
            Self::Open(snapshot) => snapshot.ms.path().expect("an attached MS has a path"),
            Self::Linked(link) => link.name(),
        }
    }
}

impl Attachment {
    fn new(source: Source, maxcache: f64) -> Self {
        Self {
            source,
            // CASA measures its metadata cache in decimal megabytes.
            max_cache_bytes: (maxcache * 1e6) as usize,
            spectral_windows: None,
            snapshot: None,
            scans: None,
            scan_source: Weak::new(),
        }
    }

    fn snapshot(&mut self) -> MsResult<Arc<MetadataSnapshot>> {
        match &self.source {
            Source::Open(snapshot) => Ok(Arc::clone(snapshot)),
            Source::Linked(link) => link.snapshot(self.snapshot.as_ref()),
        }
    }

    fn retain_snapshot(&mut self, snapshot: Arc<MetadataSnapshot>) -> MsResult<()> {
        if let Source::Linked(link) = &self.source {
            link.verify_directory()?;
            let scan_bytes = self.scans.as_ref().map_or(0, |(_, bytes)| *bytes);
            let fits = self.max_cache_bytes > 0
                && snapshot
                    .ms
                    .retained_cell_cache_bytes()
                    .is_some_and(|bytes| {
                        let retained =
                            bytes.saturating_add(std::mem::size_of::<MetadataSnapshot>());
                        retained <= self.max_cache_bytes.saturating_sub(scan_bytes)
                    });
            self.snapshot = fits.then_some(snapshot);
        }
        Ok(())
    }

    fn query_snapshot<T>(
        &mut self,
        query: impl FnOnce(&MeasurementSet) -> MsResult<T>,
    ) -> MsResult<T> {
        let snapshot = self.snapshot()?;
        let result = query(&snapshot.ms);
        self.retain_snapshot(snapshot)?;
        result
    }

    fn query_scan_index<T>(
        &mut self,
        query: impl FnOnce(&MeasurementSet, &ScanIndex) -> MsResult<T>,
    ) -> MsResult<T> {
        let snapshot = self.snapshot()?;
        let ms = &snapshot.ms;
        if self.scan_source.as_ptr() != Arc::as_ptr(&snapshot) {
            self.scans = None;
            self.scan_source = Arc::downgrade(&snapshot);
        }
        let result = if let Some((index, _)) = &self.scans {
            query(ms, index)
        } else {
            let index = ScanIndex::read(ms)?;
            let bytes = index.cached_bytes();
            if bytes <= self.max_cache_bytes {
                let (index, _) = self.scans.insert((index, bytes));
                query(ms, index)
            } else {
                query(ms, &index)
            }
        };
        self.retain_snapshot(snapshot)?;
        result
    }
}

impl PyMsMetadata {
    pub(super) fn from_ms(link: Option<Arc<MetadataLink>>, maxcache: f64) -> Self {
        Self {
            attached: Mutex::new(
                link.map(|link| Binding::Native(Attachment::new(Source::Linked(link), maxcache))),
            ),
        }
    }

    #[cfg(unix)]
    pub(super) fn from_msv4(source: Msv4CatalogueSource) -> Self {
        Self {
            attached: Mutex::new(Some(Binding::Msv4(source))),
        }
    }

    fn with_binding<T: Send>(
        &self,
        py: Python<'_>,
        query: impl FnOnce(&mut Binding) -> PyResult<T> + Send,
    ) -> PyResult<T> {
        py.detach(|| {
            let mut attached = self.attached.lock().map_err(runtime_error)?;
            let attached = attached.as_mut().ok_or_else(|| {
                PyRuntimeError::new_err("Tool is not attached to an MS. Use open()")
            })?;
            query(attached)
        })
    }

    fn with_attachment<T: Send>(
        &self,
        py: Python<'_>,
        query: impl FnOnce(&mut Attachment) -> MsResult<T> + Send,
    ) -> PyResult<T> {
        self.with_binding(py, |binding| match binding {
            Binding::Native(attached) => query(attached).map_err(runtime_error),
            Binding::Msv4(_) => Err(unsupported_msv4("this msmetadata query")),
        })
    }

    fn query_catalogue<T: Send, A: Send>(
        &self,
        py: Python<'_>,
        args: A,
        native: impl FnOnce(&MeasurementSet, A) -> MsResult<T> + Send,
        msv4: impl FnOnce(&Msv4CatalogueSource, A) -> PyResult<T> + Send,
    ) -> PyResult<T> {
        self.with_binding(py, |binding| match binding {
            Binding::Native(attached) => attached
                .query_snapshot(|ms| native(ms, args))
                .map_err(runtime_error),
            Binding::Msv4(source) => msv4(source, args),
        })
    }

    fn with_ms<T: Send>(
        &self,
        py: Python<'_>,
        query: impl FnOnce(&MeasurementSet) -> MsResult<T> + Send,
    ) -> PyResult<T> {
        self.with_attachment(py, |attached| attached.query_snapshot(query))
    }

    fn with_scan_index<T: Send>(
        &self,
        py: Python<'_>,
        query: impl FnOnce(&MeasurementSet, &ScanIndex) -> MsResult<T> + Send,
    ) -> PyResult<T> {
        self.with_attachment(py, |attached| attached.query_scan_index(query))
    }

    fn query_scan_catalogue<T: Send>(
        &self,
        py: Python<'_>,
        native: impl FnOnce(&MeasurementSet, &ScanIndex) -> MsResult<T> + Send,
        msv4: impl FnOnce(&Msv4CatalogueSource) -> PyResult<T> + Send,
    ) -> PyResult<T> {
        self.with_binding(py, |binding| match binding {
            Binding::Native(attached) => attached.query_scan_index(native).map_err(runtime_error),
            Binding::Msv4(source) => msv4(source),
        })
    }
}

fn observation_column(ms: &MeasurementSet, column: &str) -> MsResult<Vec<String>> {
    let observation = ms.observation()?;
    (0..observation.row_count())
        .map(|row| observation.string(row, column))
        .collect()
}

fn unsupported_msv4(what: &str) -> PyErr {
    PyNotImplementedError::new_err(format!(
        "{what} is not yet supported for MSv4 msmetadata attachments (#1055)"
    ))
}

fn msv4_error(error: ObservationError) -> PyErr {
    match error {
        ObservationError::Unsupported { what } => unsupported_msv4(what),
        ObservationError::InvalidRequest { reason } => runtime_error(reason),
        error => runtime_error(error),
    }
}

fn runtime_error(error: impl std::fmt::Display) -> PyErr {
    PyRuntimeError::new_err(error.to_string())
}

#[pymethods]
impl PyMsMetadata {
    #[new]
    fn new() -> Self {
        Self {
            attached: Mutex::new(None),
        }
    }

    #[pyo3(signature = (msfile = "", maxcache = 50.0), text_signature = "($self, msfile='', maxcache=50.0)")]
    fn open(&self, py: Python<'_>, msfile: &str, maxcache: f64) -> PyResult<bool> {
        py.detach(|| {
            let mut attached = self.attached.lock().map_err(runtime_error)?;
            let path = lexical_absolute(Path::new(if msfile.is_empty() { "." } else { msfile }));
            let binding = if is_msv4_store(&path) {
                Binding::Msv4(Msv4CatalogueSource::open(path).map_err(msv4_error)?)
            } else {
                let snapshot = MetadataSnapshot::open(&path).map_err(runtime_error)?;
                snapshot
                    .ms
                    .check_referential_integrity()
                    .map_err(runtime_error)?;
                let source = Source::Open(Arc::new(snapshot));
                Binding::Native(Attachment::new(source, maxcache))
            };
            *attached = Some(binding);
            Ok(true)
        })
    }

    #[pyo3(signature = (), text_signature = "($self)")]
    fn close(&self, py: Python<'_>) -> PyResult<bool> {
        py.detach(|| {
            self.attached.lock().map_err(runtime_error)?.take();
            Ok(true)
        })
    }

    #[pyo3(signature = (), text_signature = "($self)")]
    fn done(&self, py: Python<'_>) -> PyResult<bool> {
        self.close(py)
    }

    #[pyo3(signature = (), text_signature = "($self)")]
    fn name(&self, py: Python<'_>) -> PyResult<String> {
        self.with_binding(py, |binding| Ok(binding.name().display().to_string()))
    }

    #[pyo3(signature = (), text_signature = "($self)")]
    fn nantennas(&self, py: Python<'_>) -> PyResult<usize> {
        self.query_catalogue(
            py,
            (),
            |ms, ()| Ok(ms.antenna()?.row_count()),
            |source, ()| Ok(source.catalogue().map_err(msv4_error)?.antennas.len()),
        )
    }

    #[pyo3(signature = (), text_signature = "($self)")]
    fn nfields(&self, py: Python<'_>) -> PyResult<usize> {
        self.query_catalogue(
            py,
            (),
            |ms, ()| Ok(ms.field()?.row_count()),
            |source, ()| Ok(source.catalogue().map_err(msv4_error)?.fields.len()),
        )
    }

    #[pyo3(signature = (), text_signature = "($self)")]
    fn nobservations(&self, py: Python<'_>) -> PyResult<usize> {
        self.query_catalogue(
            py,
            (),
            |ms, ()| Ok(ms.observation()?.row_count()),
            |source, ()| Ok(source.catalogue().map_err(msv4_error)?.observations.len()),
        )
    }

    #[pyo3(signature = (), text_signature = "($self)")]
    fn nstates(&self, py: Python<'_>) -> PyResult<usize> {
        // CASA counts an empty STATE subtable as one unspecified state.
        self.with_ms(py, |ms| Ok(ms.state()?.row_count().max(1)))
    }

    #[pyo3(signature = (), text_signature = "($self)")]
    fn fieldnames(&self, py: Python<'_>) -> PyResult<Vec<String>> {
        self.query_catalogue(
            py,
            (),
            |ms, ()| {
                let field = ms.field()?;
                (0..field.row_count()).map(|row| field.name(row)).collect()
            },
            |source, ()| {
                Ok(source
                    .catalogue()
                    .map_err(msv4_error)?
                    .fields
                    .iter()
                    .map(|field| field.name.clone())
                    .collect())
            },
        )
    }

    #[pyo3(signature = (), text_signature = "($self)")]
    fn observatorynames(&self, py: Python<'_>) -> PyResult<Vec<String>> {
        self.query_catalogue(py, "TELESCOPE_NAME", observation_column, |source, _| {
            Ok(source.observatory_names().map_err(msv4_error)?.to_vec())
        })
    }

    #[pyo3(signature = (), text_signature = "($self)")]
    fn observers(&self, py: Python<'_>) -> PyResult<Vec<String>> {
        self.query_catalogue(py, "OBSERVER", observation_column, |source, _| {
            Ok(source
                .catalogue()
                .map_err(msv4_error)?
                .observations
                .iter()
                // Same scalar OBSERVER representation as MSv4-to-MSv2 creation.
                .map(|session| session.observers.join(", "))
                .collect())
        })
    }

    #[pyo3(signature = (), text_signature = "($self)")]
    fn projects(&self, py: Python<'_>) -> PyResult<Vec<String>> {
        self.query_catalogue(py, "PROJECT", observation_column, |source, _| {
            Ok(source
                .catalogue()
                .map_err(msv4_error)?
                .observations
                .iter()
                .map(|session| session.project.clone())
                .collect())
        })
    }
}
