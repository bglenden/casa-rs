// SPDX-License-Identifier: LGPL-3.0-or-later
//! CASA's `mstransformer` tool bindings backed by [`casa_mstransform::MsTransformerSession`].

pub(crate) mod surface;

use std::path::PathBuf;
use std::sync::Mutex;

use casa_mstransform::{MsTransformerConfig, MsTransformerSession};
use pyo3::IntoPyObjectExt;
use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyList};

/// CASA's `mstransformer` tool.
#[pyclass(name = "mstransformer", module = "casars.tools", frozen)]
#[derive(Default)]
pub(crate) struct PyMsTransformer {
    inner: Mutex<MsTransformerSession>,
}

fn mt_err(error: impl std::fmt::Display) -> PyErr {
    PyRuntimeError::new_err(error.to_string())
}

fn lock_mt(
    inner: &Mutex<MsTransformerSession>,
) -> PyResult<std::sync::MutexGuard<'_, MsTransformerSession>> {
    inner
        .lock()
        .map_err(|_| PyRuntimeError::new_err("mstransformer lock poisoned"))
}

fn dict_item<'py>(dict: &Bound<'py, PyDict>, key: &str) -> PyResult<Option<Bound<'py, PyAny>>> {
    dict.get_item(key)
}

fn dict_text(dict: &Bound<'_, PyDict>, key: &str) -> PyResult<Option<String>> {
    let Some(val) = dict_item(dict, key)? else {
        return Ok(None);
    };
    if val.is_none() {
        return Ok(None);
    }
    if let Ok(s) = val.extract::<String>() {
        return Ok(Some(s));
    }
    if let Ok(b) = val.extract::<bool>() {
        return Ok(Some(if b { "true" } else { "false" }.to_string()));
    }
    if let Ok(i) = val.extract::<i64>() {
        return Ok(Some(i.to_string()));
    }
    if let Ok(f) = val.extract::<f64>() {
        return Ok(Some(f.to_string()));
    }
    if let Ok(list) = val.extract::<Vec<String>>() {
        return Ok(Some(list.join(",")));
    }
    if let Ok(list) = val.extract::<Vec<i64>>() {
        return Ok(Some(
            list.into_iter()
                .map(|x| x.to_string())
                .collect::<Vec<_>>()
                .join(","),
        ));
    }
    Ok(Some(val.str()?.extract::<String>()?))
}

fn dict_bool(dict: &Bound<'_, PyDict>, key: &str) -> PyResult<Option<bool>> {
    let Some(val) = dict_item(dict, key)? else {
        return Ok(None);
    };
    if val.is_none() {
        return Ok(None);
    }
    val.extract::<bool>().map(Some)
}

fn dict_usize_vec(dict: &Bound<'_, PyDict>, key: &str) -> PyResult<Option<Vec<usize>>> {
    let Some(val) = dict_item(dict, key)? else {
        return Ok(None);
    };
    if val.is_none() {
        return Ok(None);
    }
    if let Ok(v) = val.extract::<usize>() {
        return Ok(Some(vec![v]));
    }
    val.extract::<Vec<usize>>().map(Some)
}

fn parse_config(pars: Option<&Bound<'_, PyAny>>) -> PyResult<MsTransformerConfig> {
    let mut cfg = MsTransformerConfig::default();
    let Some(val) = pars else {
        return Ok(cfg);
    };
    if val.is_none() {
        return Ok(cfg);
    }
    let dict = val.cast::<PyDict>().map_err(|_| {
        PyRuntimeError::new_err("mstransformer.config(pars) expects a dict configuration")
    })?;

    if let Some(s) = dict_text(dict, "inputms")? {
        cfg.input_ms = PathBuf::from(s);
    }
    if let Some(s) = dict_text(dict, "outputms")? {
        cfg.output_ms = PathBuf::from(s);
    }
    if let Some(s) = dict_text(dict, "datacolumn")? {
        cfg.data_column = s;
    }
    for (key, target) in [
        ("field", &mut cfg.field),
        ("spw", &mut cfg.spw),
        ("array", &mut cfg.array),
        ("scan", &mut cfg.scan),
        ("antenna", &mut cfg.antenna),
        ("correlation", &mut cfg.correlation),
        ("uvrange", &mut cfg.uvrange),
        ("timerange", &mut cfg.timerange),
        ("intent", &mut cfg.intent),
        ("observation", &mut cfg.observation),
        ("feed", &mut cfg.feed),
        ("taql", &mut cfg.taql),
        ("timebin", &mut cfg.time_bin),
        ("timespan", &mut cfg.timespan),
        ("fitspw", &mut cfg.fit_spw),
    ] {
        if let Some(s) = dict_text(dict, key)? {
            *target = s;
        }
    }

    if let Some(b) = dict_bool(dict, "reindex")? {
        cfg.reindex = b;
    }
    if let Some(val) = dict_item(dict, "ddistart")?
        && !val.is_none()
    {
        cfg.ddi_start = val.extract()?;
    }
    if let Some(b) = dict_bool(dict, "keepflags")? {
        cfg.keep_flags = b;
    }
    if let Some(b) = dict_bool(dict, "realmodelcol")? {
        cfg.real_model_col = b;
    }
    if let Some(b) = dict_bool(dict, "usewtspectrum")? {
        cfg.use_wt_spectrum = b;
    }
    if let Some(vec) = dict_usize_vec(dict, "tileshape")? {
        cfg.tileshape = vec;
    }
    if let Some(b) = dict_bool(dict, "combinespws")? {
        cfg.combine_spws = b;
    }
    if let Some(b) = dict_bool(dict, "chanaverage")? {
        cfg.chan_average = b;
    }
    if let Some(vec) = dict_usize_vec(dict, "chanbin")? {
        cfg.chan_bin = vec;
    }
    if let Some(b) = dict_bool(dict, "hanning")? {
        cfg.hanning = b;
    }
    if let Some(b) = dict_bool(dict, "regridms")? {
        cfg.regrid_ms = b;
    }
    if let Some(s) = dict_text(dict, "mode")? {
        cfg.regrid.mode = s;
    }
    if let Some(val) = dict_item(dict, "nchan")?
        && !val.is_none()
    {
        cfg.regrid.nchan = val.extract()?;
    }
    if let Some(s) = dict_text(dict, "start")? {
        cfg.regrid.start = s;
    }
    if let Some(s) = dict_text(dict, "width")? {
        cfg.regrid.width = s;
    }
    if let Some(val) = dict_item(dict, "nspw")?
        && !val.is_none()
    {
        cfg.regrid.nspw = val.extract()?;
    }
    if let Some(s) = dict_text(dict, "interpolation")? {
        cfg.regrid.interpolation = s;
    }
    if let Some(s) = dict_text(dict, "phasecenter")? {
        cfg.regrid.phasecenter = s;
    }
    if let Some(s) = dict_text(dict, "restfreq")? {
        cfg.regrid.restfreq = s;
    }
    if let Some(s) = dict_text(dict, "outframe")? {
        cfg.regrid.outframe = s;
    }
    if let Some(s) = dict_text(dict, "veltype")? {
        cfg.regrid.veltype = s;
    }
    if let Some(b) = dict_bool(dict, "preaverage")? {
        cfg.regrid.preaverage = b;
    }
    if let Some(b) = dict_bool(dict, "timeaverage")? {
        cfg.time_average = b;
    }
    if let Some(val) = dict_item(dict, "maxuvwdistance")?
        && !val.is_none()
    {
        cfg.max_uvw_distance = val.extract()?;
    }
    if let Some(val) = dict_item(dict, "minbaselines")?
        && !val.is_none()
    {
        cfg.min_baselines = val.extract()?;
    }
    if let Some(b) = dict_bool(dict, "uvcontsub")? {
        cfg.uvcontsub = b;
    }
    if let Some(val) = dict_item(dict, "fitorder")?
        && !val.is_none()
    {
        cfg.fit_order = val.extract()?;
    }
    if let Some(b) = dict_bool(dict, "want_cont")? {
        cfg.want_cont = b;
    }
    if let Some(sub) = dict_item(dict, "uvcontsublib")?
        && let Ok(sub_dict) = sub.cast::<PyDict>()
    {
        if let Some(s) = dict_text(sub_dict, "fitspec")? {
            cfg.fit_spw = s;
        }
        if let Some(val) = dict_item(sub_dict, "fitorder")?
            && !val.is_none()
        {
            cfg.fit_order = val.extract()?;
        }
        if let Some(b) = dict_bool(sub_dict, "want_cont")? {
            cfg.want_cont = b;
        }
    }
    if let Some(b) = dict_bool(dict, "keepmms")? {
        cfg.keep_mms = Some(b);
    }

    Ok(cfg)
}

#[pymethods]
impl PyMsTransformer {
    #[new]
    fn new() -> Self {
        Self::default()
    }

    #[pyo3(signature = (pars=None), text_signature = "($self, pars={})")]
    fn config(&self, py: Python<'_>, pars: Option<&Bound<'_, PyAny>>) -> PyResult<bool> {
        let cfg = parse_config(pars)?;
        py.detach(|| {
            lock_mt(&self.inner)?.config(cfg).map_err(mt_err)?;
            Ok(true)
        })
    }

    #[pyo3(signature = (), text_signature = "($self)")]
    fn done(&self, py: Python<'_>) -> PyResult<bool> {
        py.detach(|| {
            lock_mt(&self.inner)?.done();
            Ok(true)
        })
    }

    #[pyo3(signature = (filenames=None), text_signature = "($self, filenames=[])")]
    fn mergespwtables(
        &self,
        py: Python<'_>,
        filenames: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<bool> {
        let paths: Vec<PathBuf> = match filenames {
            None => Vec::new(),
            Some(val) if val.is_none() => Vec::new(),
            Some(val) => {
                if let Ok(single) = val.extract::<String>() {
                    if single.is_empty() {
                        Vec::new()
                    } else {
                        vec![PathBuf::from(single)]
                    }
                } else if let Ok(list) = val.cast::<PyList>() {
                    list.iter()
                        .map(|item| item.extract::<String>().map(PathBuf::from))
                        .collect::<PyResult<Vec<_>>>()?
                } else {
                    val.extract::<Vec<String>>()?
                        .into_iter()
                        .map(PathBuf::from)
                        .collect()
                }
            }
        };
        py.detach(|| {
            MsTransformerSession::mergespwtables(&paths).map_err(mt_err)?;
            Ok(true)
        })
    }

    #[pyo3(signature = (), text_signature = "($self)")]
    fn open(&self, py: Python<'_>) -> PyResult<bool> {
        py.detach(|| {
            lock_mt(&self.inner)?.open().map_err(mt_err)?;
            Ok(true)
        })
    }

    #[pyo3(signature = (), text_signature = "($self)")]
    fn run(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let report = py.detach(|| lock_mt(&self.inner)?.run().map_err(mt_err))?;
        let out = PyDict::new(py);
        out.set_item("inputms", report.input_ms.to_string_lossy().as_ref())?;
        out.set_item("outputms", report.output_ms.to_string_lossy().as_ref())?;
        out.set_item("nrows", report.row_count)?;
        out.set_item("spws", report.spectral_window_ids)?;
        out.into_py_any(py)
    }
}
