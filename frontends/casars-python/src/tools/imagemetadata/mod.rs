// SPDX-License-Identifier: LGPL-3.0-or-later
//! CASA's `imagemetadata` tool (`imd`) over [`ImageMetaDataTool`].

pub(crate) mod surface;

use std::sync::{Mutex, PoisonError};

use casa_imageanalysis::{ImageMetaDataTool, ImheadValue};
use pyo3::exceptions::{PyRuntimeError, PyTypeError};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyDict, PyFloat, PyInt, PyList, PyString, PyTuple};

use crate::tools::{LogLine, emit, table};

/// CASA's `imagemetadata` tool.
#[pyclass(name = "imagemetadata", module = "casars.tools", frozen)]
#[derive(Default)]
pub(crate) struct PyImageMetadata {
    inner: Mutex<ImageMetaDataTool>,
}

impl PyImageMetadata {
    fn lock(&self) -> std::sync::MutexGuard<'_, ImageMetaDataTool> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

fn raised(err: impl std::fmt::Display) -> PyErr {
    PyRuntimeError::new_err(err.to_string())
}

fn extract_imhead_value(py: Python<'_>, value: Option<&Bound<'_, PyAny>>) -> PyResult<ImheadValue> {
    let Some(val) = value else {
        return Ok(ImheadValue::String(String::new()));
    };
    if val.is_none() {
        return Ok(ImheadValue::String(String::new()));
    }
    if let Ok(b) = val.cast::<PyBool>() {
        return Ok(ImheadValue::Bool(b.is_true()));
    }
    if let Ok(s) = val.cast::<PyString>() {
        return Ok(ImheadValue::String(s.to_str()?.to_owned()));
    }
    if let Ok(i) = val.cast::<PyInt>() {
        return Ok(ImheadValue::Int(i.extract()?));
    }
    if let Ok(f) = val.cast::<PyFloat>() {
        return Ok(ImheadValue::Float(f.extract()?));
    }
    if let Ok(dict) = val.cast::<PyDict>() {
        return Ok(ImheadValue::Record(table::casa_record(py, Some(dict))?));
    }
    if let Ok(list) = val.cast::<PyList>() {
        if list.is_empty() {
            return Ok(ImheadValue::List(Vec::new()));
        }
        let items = list
            .iter()
            .map(|item| extract_imhead_value(py, Some(&item)))
            .collect::<PyResult<Vec<_>>>()?;
        return Ok(ImheadValue::List(items));
    }
    if let Ok(tup) = val.cast::<PyTuple>() {
        if tup.is_empty() {
            return Ok(ImheadValue::List(Vec::new()));
        }
        let items = tup
            .iter()
            .map(|item| extract_imhead_value(py, Some(&item)))
            .collect::<PyResult<Vec<_>>>()?;
        return Ok(ImheadValue::List(items));
    }
    if let Ok(f) = val.extract::<f64>() {
        return Ok(ImheadValue::Float(f));
    }
    if let Ok(i) = val.extract::<i64>() {
        let narrowed = i32::try_from(i).map_err(|_| raised("integer value out of i32 range"))?;
        return Ok(ImheadValue::Int(narrowed));
    }
    if let Ok(s) = val.extract::<String>() {
        return Ok(ImheadValue::String(s));
    }
    Err(PyTypeError::new_err(
        "unsupported value type for imagemetadata",
    ))
}

#[pymethods]
impl PyImageMetadata {
    #[new]
    fn new() -> Self {
        Self::default()
    }

    #[pyo3(signature = (key="", value=None), text_signature = "($self, key='', value=[])")]
    fn add(&self, py: Python<'_>, key: &str, value: Option<&Bound<'_, PyAny>>) -> PyResult<bool> {
        let imval = extract_imhead_value(py, value)?;
        py.detach(|| self.lock().add(key, &imval).map(|()| true).map_err(raised))
    }

    #[pyo3(signature = (), text_signature = "($self)")]
    fn close(&self, py: Python<'_>) -> bool {
        py.detach(|| {
            self.lock().close();
            true
        })
    }

    #[pyo3(signature = (), text_signature = "($self)")]
    fn done(&self, py: Python<'_>) -> bool {
        py.detach(|| {
            self.lock().done();
            true
        })
    }

    #[pyo3(signature = (key=""), text_signature = "($self, key='')")]
    fn get(&self, py: Python<'_>, key: &str) -> PyResult<Py<PyAny>> {
        let val = py.detach(|| self.lock().get(key).map_err(raised))?;
        table::values::value(&val, std::path::Path::new(".")).into_python(py)
    }

    #[pyo3(signature = (verbose=true), text_signature = "($self, verbose=True)")]
    fn list(&self, py: Python<'_>, verbose: bool) -> PyResult<Py<PyAny>> {
        let outcome = py.detach(|| self.lock().list(verbose).map_err(raised))?;
        if verbose && !outcome.logs.is_empty() {
            let lines: Vec<LogLine> = outcome.logs.into_iter().map(LogLine::info).collect();
            emit(py, "casars.tools.imagemetadata", &lines)?;
        }
        table::values::record(&outcome.record, std::path::Path::new(".")).into_python(py)
    }

    #[pyo3(signature = (infile), text_signature = "($self, infile)")]
    fn open(&self, py: Python<'_>, infile: &str) -> PyResult<bool> {
        py.detach(|| self.lock().open(infile).map(|()| true).map_err(raised))
    }

    #[pyo3(signature = (key="", value=None), text_signature = "($self, key='', value=[])")]
    fn remove(
        &self,
        py: Python<'_>,
        key: &str,
        value: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<bool> {
        let imval = match value {
            None => None,
            Some(v) if v.is_none() => None,
            Some(v) if v.cast::<PyList>().is_ok_and(|l| l.is_empty()) => None,
            Some(v) => Some(extract_imhead_value(py, Some(v))?),
        };
        py.detach(|| {
            self.lock()
                .remove(key, imval.as_ref())
                .map(|()| true)
                .map_err(raised)
        })
    }

    #[pyo3(signature = (key="", value=None), text_signature = "($self, key='', value=[])")]
    fn set(&self, py: Python<'_>, key: &str, value: Option<&Bound<'_, PyAny>>) -> PyResult<bool> {
        let imval = extract_imhead_value(py, value)?;
        py.detach(|| self.lock().set(key, &imval).map(|()| true).map_err(raised))
    }
}
