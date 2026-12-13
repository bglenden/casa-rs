// SPDX-License-Identifier: LGPL-3.0-or-later
//! CASA's modular deconvolution tool over the native plane solver.

pub(crate) mod surface;
use crate::{convert::value::CasaValue, tools::table::casa_record};
use casa_imaging::synthesis_clean::Clean;
use pyo3::{
    exceptions::{PyNotImplementedError, PyRuntimeError},
    prelude::*,
    types::PyDict,
};

#[pyclass(name = "synthesisdeconvolver", module = "casars.tools")]
pub(crate) struct PySynthesisDeconvolver {
    clean: Option<Clean>,
}

fn error(e: impl ToString) -> PyErr {
    PyRuntimeError::new_err(e.to_string())
}

impl PySynthesisDeconvolver {
    fn get(&mut self) -> PyResult<&mut Clean> {
        self.clean
            .as_mut()
            .ok_or_else(|| error("Call setupdeconvolution first"))
    }
}

#[pymethods]
impl PySynthesisDeconvolver {
    #[new]
    fn new() -> Self {
        Self { clean: None }
    }

    #[pyo3(signature=(decpars=None),text_signature="($self, decpars={})")]
    fn setupdeconvolution(
        &mut self,
        py: Python<'_>,
        decpars: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<bool> {
        let record = casa_record(py, decpars)?;
        self.clean = Some(Clean::new(record).map_err(error)?);
        Ok(false)
    }
    #[pyo3(signature=(imsize=None),text_signature="($self, imsize=[])")]
    fn estimatememory(&self, imsize: Option<Vec<usize>>) -> usize {
        self.clean
            .as_ref()
            .map_or(0, |c| c.estimate(imsize.as_deref().unwrap_or_default()))
    }
    fn initminorcycle(&mut self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let state = self.get()?;
        let record = py.detach(|| state.init()).map_err(error)?;
        CasaValue::from_record(&record).into_python(py)
    }
    fn setupmask(&mut self, py: Python<'_>) -> PyResult<bool> {
        let state = self.get()?;
        py.detach(|| state.setup_mask()).map_err(error)
    }
    #[pyo3(signature=(iterbotrecord=None),text_signature="($self, iterbotrecord={})")]
    fn executeminorcycle(
        &mut self,
        py: Python<'_>,
        iterbotrecord: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<Py<PyAny>> {
        let record = casa_record(py, iterbotrecord)?;
        let state = self.get()?;
        let out = py.detach(|| state.execute(record)).map_err(error)?;
        CasaValue::from_record(&out).into_python(py)
    }
    #[pyo3(signature=(iterbotrecord=None),text_signature="($self, iterbotrecord={})")]
    fn interactivegui(&self, iterbotrecord: Option<&Bound<'_, PyDict>>) -> PyResult<()> {
        let _ = iterbotrecord;
        Err(PyNotImplementedError::new_err(
            "synthesisdeconvolver.interactivegui requires a viewer (#2755)",
        ))
    }
    fn checkrestoringbeam(&mut self, py: Python<'_>) -> PyResult<bool> {
        let c = self.get()?;
        py.detach(|| c.check_beam()).map_err(error)?;
        Ok(false)
    }
    fn restore(&mut self, py: Python<'_>) -> PyResult<bool> {
        let c = self.get()?;
        py.detach(|| c.restore()).map_err(error)?;
        Ok(false)
    }
    fn pbcor(&mut self, py: Python<'_>) -> PyResult<bool> {
        let c = self.get()?;
        py.detach(|| c.pbcor()).map_err(error)?;
        Ok(false)
    }
    fn done(&mut self) -> bool {
        self.clean = None;
        false
    }
}
