// SPDX-License-Identifier: LGPL-3.0-or-later
//! CASA synthesis mask tool over the shared CLEAN mask operator.

pub(crate) mod surface;

use numpy::IntoPyArray;
use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;
use pyo3::types::PyDict;
use std::path::Path;

/// Prune four-connected mask islands in channel order.
#[pyclass(name = "synthesismaskhandler", module = "casars.tools", frozen)]
pub(crate) struct PySynthesisMaskHandler;

#[pymethods]
impl PySynthesisMaskHandler {
    #[new]
    fn new() -> Self {
        Self
    }

    /// Release the handler. Each call owns and closes its own images.
    fn done(&self) -> bool {
        true
    }

    /// Remove regions smaller than prunesize pixels and report counts per channel.
    /// Each nonzero pixel can seed a region. Only neighbors with absolute value one extend it.
    #[pyo3(signature=(inmaskname="",prunesize=0.0,chanflag=None,outmaskname=""),text_signature="($self, inmaskname='', prunesize=0.0, chanflag=[], outmaskname='')")]
    fn pruneregions<'py>(
        &self,
        py: Python<'py>,
        inmaskname: &str,
        prunesize: f64,
        chanflag: Option<Vec<bool>>,
        outmaskname: &str,
    ) -> PyResult<Bound<'py, PyDict>> {
        let output = if outmaskname.is_empty() {
            format!("{inmaskname}.pruned")
        } else {
            outmaskname.to_owned()
        };
        let counts = py
            .detach(|| {
                casa_imaging::mask_pruning::prune_mask_image(
                    Path::new(inmaskname),
                    Path::new(&output),
                    prunesize,
                    chanflag.as_deref().unwrap_or_default(),
                )
            })
            .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
        let result = PyDict::new(py);
        if let Some(counts) = counts {
            result.set_item("N_reg", counts.regions.into_pyarray(py))?;
            result.set_item("N_reg_pruned", counts.pruned.into_pyarray(py))?;
            result.set_item("prunesize", prunesize)?;
        }
        Ok(result)
    }
}
