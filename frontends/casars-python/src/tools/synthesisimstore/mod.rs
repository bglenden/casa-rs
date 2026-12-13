// SPDX-License-Identifier: LGPL-3.0-or-later
//! Shared ownership of the saved products of a modular CLEAN run.

pub(crate) mod surface;
use casa_imaging::normalizer::Store;
use pyo3::prelude::*;
use std::sync::Arc;

#[pyclass(name = "synthesisimstore", module = "casars.tools")]
#[derive(Default)]
pub(crate) struct PySynthesisImStore {
    pub(crate) store: Option<Arc<Store>>,
}

#[pymethods]
impl PySynthesisImStore {
    #[new]
    fn new() -> Self {
        Self::default()
    }
    /// Release this handle without invalidating another owner's reference.
    fn done(&mut self) -> bool {
        self.store = None;
        false
    }
}
