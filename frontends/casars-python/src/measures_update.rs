// SPDX-License-Identifier: LGPL-3.0-or-later
//! Python bindings for downloading and refreshing CASA measures runtime data.

use std::path::PathBuf;

use casa_measures::MeasuresDataError;
use casa_measures::update::{
    DEFAULT_CASARUNDATA_SITE, DEFAULT_MEASURES_SITES, default_update_path, refresh_measures_path,
    refresh_measures_path_with_sites,
};
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::PyDict;

fn measures_err(error: MeasuresDataError) -> PyErr {
    PyRuntimeError::new_err(error.to_string())
}

#[pyfunction]
pub(crate) fn default_measures_path() -> PyResult<PathBuf> {
    default_update_path().map_err(measures_err)
}

#[pyfunction]
#[pyo3(signature = (path=None, casarundata_site=None, measures_sites=None))]
pub(crate) fn update_measures(
    py: Python<'_>,
    path: Option<PathBuf>,
    casarundata_site: Option<String>,
    measures_sites: Option<Vec<String>>,
) -> PyResult<Py<PyDict>> {
    if let Some(ref sites) = measures_sites
        && sites.is_empty()
    {
        return Err(PyValueError::new_err(
            "measures_sites must contain at least one URL",
        ));
    }
    let destination = match path {
        Some(path) => path,
        None => default_update_path().map_err(measures_err)?,
    };

    let result = py
        .detach(move || match (casarundata_site, measures_sites) {
            (None, None) => refresh_measures_path(&destination),
            (data_site, m_sites) => {
                let data_site = data_site.as_deref().unwrap_or(DEFAULT_CASARUNDATA_SITE);
                match m_sites {
                    Some(sites) => {
                        let refs: Vec<&str> = sites.iter().map(String::as_str).collect();
                        refresh_measures_path_with_sites(&destination, data_site, &refs)
                    }
                    None => refresh_measures_path_with_sites(
                        &destination,
                        data_site,
                        DEFAULT_MEASURES_SITES,
                    ),
                }
            }
        })
        .map_err(measures_err)?;

    let out = PyDict::new(py);
    out.set_item("path", result.path)?;
    out.set_item("previous_path", result.previous_path)?;
    out.set_item("casarundata_version", result.casarundata_version)?;
    out.set_item("measures_version", result.measures_version)?;
    out.set_item("measures_site", result.measures_site)?;
    Ok(out.unbind())
}
