// SPDX-License-Identifier: LGPL-3.0-or-later
//! CASA's `msuvbinner` tool bindings backed by [`casa_mstransform::MsUvBinner`].

use std::path::PathBuf;
use std::sync::{Mutex, PoisonError};

use casa_mstransform::{MsUvBinMode, MsUvBinOptions, MsUvBinner};
use pyo3::exceptions::{PyRuntimeError, PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyList, PyString, PyTuple};

/// CASA's `msuvbinner` tool.
#[pyclass(name = "msuvbinner", module = "casars.tools.msuvbinner", frozen)]
pub(crate) struct PyMsUvbinner {
    inner: Mutex<MsUvBinner>,
    initial_options: MsUvBinOptions,
}

#[derive(Debug, Clone)]
pub(crate) struct PhasecenterArg(String);

impl PhasecenterArg {
    const fn empty() -> Self {
        Self(String::new())
    }
}

fn quantity_text(value: &Bound<'_, PyAny>) -> PyResult<String> {
    if let Ok(s) = value.extract::<String>() {
        return Ok(s);
    }
    if let Ok(dict) = value.cast::<PyDict>()
        && let (Some(v), Some(u)) = (dict.get_item("value")?, dict.get_item("unit")?)
    {
        let num: f64 = v.extract()?;
        let unit: String = u.extract()?;
        return Ok(format!("{num}{unit}"));
    }
    if let Ok(n) = value.extract::<f64>() {
        return Ok(n.to_string());
    }
    Err(PyTypeError::new_err(
        "expected quantity string or dict with 'value' and 'unit'",
    ))
}

impl<'a, 'py> FromPyObject<'a, 'py> for PhasecenterArg {
    type Error = PyErr;

    fn extract(object: Borrowed<'a, 'py, PyAny>) -> PyResult<Self> {
        if object.is_none() {
            return Ok(Self::empty());
        }
        if let Ok(text) = object.cast::<PyString>() {
            return Ok(Self(text.to_string()));
        }
        if let Ok(list) = object.cast::<PyList>()
            && list.is_empty()
        {
            return Ok(Self::empty());
        }
        if let Ok(tuple) = object.cast::<PyTuple>()
            && tuple.is_empty()
        {
            return Ok(Self::empty());
        }
        if let Ok(dict) = object.cast::<PyDict>() {
            if dict.is_empty() {
                return Ok(Self::empty());
            }
            let refer = dict
                .get_item("refer")?
                .map(|v| v.extract::<String>())
                .transpose()?
                .unwrap_or_else(|| "J2000".to_owned());
            let m0 = dict
                .get_item("m0")?
                .ok_or_else(|| PyValueError::new_err("phasecenter dict missing 'm0'"))?;
            let m1 = dict
                .get_item("m1")?
                .ok_or_else(|| PyValueError::new_err("phasecenter dict missing 'm1'"))?;
            return Ok(Self(format!(
                "{refer} {} {}",
                quantity_text(&m0)?,
                quantity_text(&m1)?
            )));
        }
        Err(PyTypeError::new_err(
            "phasecenter must be a string or direction measure dict",
        ))
    }
}

fn uv_err(error: impl std::fmt::Display) -> PyErr {
    PyRuntimeError::new_err(error.to_string())
}

fn lock_binner(inner: &Mutex<MsUvBinner>) -> std::sync::MutexGuard<'_, MsUvBinner> {
    inner.lock().unwrap_or_else(PoisonError::into_inner)
}

#[pymethods]
impl PyMsUvbinner {
    #[new]
    #[allow(clippy::too_many_arguments)]
    #[pyo3(
        signature = (
            phasecenter = PhasecenterArg::empty(),
            nx = 256,
            ny = 256,
            ncorr = 1,
            nchan = 1,
            cellx = "1arcsec",
            celly = "1arcsec",
            fstart = "1GHz",
            fstep = "1MHz",
            memfrac = 0.5,
            wproject = false,
            doflag = false
        ),
        text_signature = "($self, phasecenter='', nx=256, ny=256, ncorr=1, nchan=1, cellx='1arcsec', celly='1arcsec', fstart='1GHz', fstep='1MHz', memfrac=0.5, wproject=False, doflag=False)"
    )]
    fn new(
        phasecenter: PhasecenterArg,
        nx: i64,
        ny: i64,
        ncorr: i64,
        nchan: i64,
        cellx: &str,
        celly: &str,
        fstart: &str,
        fstep: &str,
        memfrac: f64,
        wproject: bool,
        doflag: bool,
    ) -> PyResult<Self> {
        let nx = usize::try_from(nx).map_err(|_| PyValueError::new_err("nx must be positive"))?;
        let ny = usize::try_from(ny).map_err(|_| PyValueError::new_err("ny must be positive"))?;
        let ncorr =
            usize::try_from(ncorr).map_err(|_| PyValueError::new_err("ncorr must be positive"))?;
        let nchan =
            usize::try_from(nchan).map_err(|_| PyValueError::new_err("nchan must be positive"))?;
        let options = MsUvBinOptions {
            phasecenter: phasecenter.0,
            imsize: [nx, ny],
            cell: [cellx.to_owned(), celly.to_owned()],
            ncorr,
            nchan,
            start: fstart.to_owned(),
            width: fstep.to_owned(),
            wproject,
            memfrac,
            mode: if doflag {
                MsUvBinMode::WriteFlagsBack
            } else {
                MsUvBinMode::Bin
            },
            ..MsUvBinOptions::default()
        };
        Ok(Self {
            inner: Mutex::new(MsUvBinner::new(options.clone())),
            initial_options: options,
        })
    }

    #[allow(clippy::too_many_arguments)]
    #[pyo3(
        signature = (msname="", spw="", field="0", baseline="", scan="", uvrange="", taql=""),
        text_signature = "($self, msname='', spw='', field='0', baseline='', scan='', uvrange='', taql='')"
    )]
    fn selectdata(
        &self,
        py: Python<'_>,
        msname: &str,
        spw: &str,
        field: &str,
        baseline: &str,
        scan: &str,
        uvrange: &str,
        taql: &str,
    ) -> PyResult<bool> {
        if !baseline.trim().is_empty() {
            return Err(uv_err(
                "msuvbinner.selectdata baseline selection is not yet supported (#2699)",
            ));
        }
        if !scan.trim().is_empty() {
            return Err(uv_err(
                "msuvbinner.selectdata scan selection is not yet supported (#2699)",
            ));
        }
        if !uvrange.trim().is_empty() {
            return Err(uv_err(
                "msuvbinner.selectdata uvrange selection is not yet supported (#2699)",
            ));
        }
        let msname = PathBuf::from(msname);
        let spw = spw.to_owned();
        let field = field.to_owned();
        let taql = taql.to_owned();
        py.detach(|| {
            lock_binner(&self.inner).select_data(msname, spw, field, taql);
            Ok(true)
        })
    }

    #[pyo3(signature = (outms=""), text_signature = "($self, outms='')")]
    fn setoutputms(&self, py: Python<'_>, outms: &str) -> PyResult<bool> {
        let outms = PathBuf::from(outms);
        py.detach(|| {
            lock_binner(&self.inner).set_output_ms(outms);
            Ok(true)
        })
    }

    #[pyo3(signature = (), text_signature = "($self)")]
    fn filloutputms(&self, py: Python<'_>) -> PyResult<bool> {
        py.detach(|| {
            let binner = lock_binner(&self.inner).clone();
            binner.fill_output_ms().map_err(uv_err)?;
            Ok(true)
        })
    }

    #[pyo3(signature = (), text_signature = "($self)")]
    fn done(&self, py: Python<'_>) -> PyResult<bool> {
        let reset = self.initial_options.clone();
        py.detach(|| {
            *lock_binner(&self.inner) = MsUvBinner::new(reset);
            Ok(true)
        })
    }
}
