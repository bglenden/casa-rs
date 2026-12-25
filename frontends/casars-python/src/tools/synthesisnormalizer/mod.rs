// SPDX-License-Identifier: LGPL-3.0-or-later
//! CASA record conversion and lifecycle for modular synthesis normalization.

pub(crate) mod surface;
use super::synthesisimstore::PySynthesisImStore;
use casa_imaging::{
    ProductNormalization,
    normalizer::{Gather, Operation, Parameters, Store, StoreKind},
};
use pyo3::{exceptions::PyRuntimeError, prelude::*, types::PyDict};
use std::sync::Arc;

#[pyclass(name = "synthesisnormalizer", module = "casars.tools")]
pub(crate) struct PySynthesisNormalizer {
    store: Option<Arc<Store>>,
    params: Parameters,
}

impl PySynthesisNormalizer {
    fn run<T: Send>(
        &self,
        py: Python<'_>,
        action: impl FnOnce(&Store, Parameters) -> Result<T, String> + Send,
    ) -> PyResult<T> {
        let store = self
            .store
            .clone()
            .ok_or_else(|| PyRuntimeError::new_err("Call setupnormalizer first"))?;
        let params = self.params;
        py.detach(move || action(&store, params))
            .map_err(PyRuntimeError::new_err)
    }

    fn gather(&self, py: Python<'_>, what: Gather) -> PyResult<bool> {
        self.run(py, |s, _| s.gather(what).map_err(|e| e.to_string()))?;
        Ok(true)
    }

    fn normalize(&self, py: Python<'_>, op: Operation) -> PyResult<bool> {
        self.run(py, |s, p| s.normalize(p, op).map_err(|e| e.to_string()))?;
        Ok(true)
    }
}

#[pymethods]
impl PySynthesisNormalizer {
    #[new]
    fn new() -> Self {
        Self {
            store: None,
            params: Parameters {
                limit: 0.2,
                cutoff: 0.35,
                mode: ProductNormalization::FlatNoise,
            },
        }
    }

    #[pyo3(signature=(normpars=None),text_signature="($self, normpars={})")]
    fn setupnormalizer(&mut self, normpars: Option<&Bound<'_, PyDict>>) -> PyResult<bool> {
        let missing = || PyRuntimeError::new_err("imagename not specified");
        let p = normpars.ok_or_else(missing)?;
        let prefix = p
            .get_item("imagename")?
            .ok_or_else(missing)?
            .extract::<String>()?;
        if prefix.is_empty() {
            return Err(missing());
        }
        macro_rules! read {
            ($key:literal,$default:expr) => {
                p.get_item($key)?
                    .map(|v| v.extract())
                    .transpose()?
                    .unwrap_or($default)
            };
        }
        let parts = read!("partimagenames", Vec::<String>::new());
        let mut seen = std::collections::HashSet::new();
        if parts
            .iter()
            .any(|v| v.is_empty() || v == &prefix || !seen.insert(v))
        {
            return Err(PyRuntimeError::new_err("Expected distinct partition names"));
        }
        let facets_raw = read!("facets", 1i32);
        if facets_raw < 1 {
            return Err(PyRuntimeError::new_err("Expected positive facets"));
        }
        let nterms_raw = read!("nterms", 1i32);
        if nterms_raw < 1 {
            return Err(PyRuntimeError::new_err("Expected positive nterms"));
        }
        let deconvolver = read!("deconvolver", String::new());
        let kind = if deconvolver == "mtmfs" {
            StoreKind::MultiTerm {
                terms: nterms_raw as usize,
            }
        } else {
            StoreKind::Single
        };
        let single_dish = read!("makesingledishnormalizer", false);
        let mode = match read!("normtype", "flatnoise".to_owned()).as_str() {
            "flatnoise" => ProductNormalization::FlatNoise,
            "flatsky" => ProductNormalization::FlatSky,
            "pbsquare" => ProductNormalization::PbSquare,
            _ => return Err(PyRuntimeError::new_err("Invalid normtype")),
        };
        let limit = read!("pblimit", 0.2f32);
        let cutoff = read!("psfcutoff", 0.35f32);
        if !limit.is_finite() || !(cutoff > 0. && cutoff < 1.) {
            return Err(PyRuntimeError::new_err("Invalid beam limit or PSF cutoff"));
        }
        self.store = Some(Arc::new(Store {
            prefix: prefix.into(),
            parts: parts.into_iter().map(Into::into).collect(),
            kind,
            facets: facets_raw as usize,
            single_dish,
        }));
        self.params = Parameters {
            limit,
            cutoff,
            mode,
        };
        Ok(false)
    }
    fn getimstore(&self) -> PySynthesisImStore {
        PySynthesisImStore {
            store: self.store.clone(),
        }
    }
    #[pyo3(signature=(imstore=None))]
    fn setimstore(&mut self, imstore: Option<PyRef<'_, PySynthesisImStore>>) -> bool {
        if let Some(store) = imstore.and_then(|h| h.store.clone()) {
            self.store = Some(store);
        }
        true
    }
    fn gatherpsfweight(&self, py: Python<'_>) -> PyResult<bool> {
        self.gather(py, Gather::Psf)
    }
    fn gatherresidual(&self, py: Python<'_>) -> PyResult<bool> {
        self.gather(py, Gather::Residual)
    }
    fn gatherweightdensity(&self, py: Python<'_>) -> PyResult<bool> {
        self.gather(py, Gather::Density)
    }
    fn scattermodel(&self, py: Python<'_>) -> PyResult<bool> {
        self.run(py, |s, _| s.scatter(false).map_err(|e| e.to_string()))?;
        Ok(true)
    }
    fn scatterweightdensity(&self, py: Python<'_>) -> PyResult<String> {
        self.run(py, |s, _| s.scatter(true).map_err(|e| e.to_string()))
    }
    fn dividepsfbyweight(&self, py: Python<'_>) -> PyResult<bool> {
        self.normalize(py, Operation::Psf)
    }
    fn divideweightbysumwt(&self, py: Python<'_>) -> PyResult<bool> {
        self.normalize(py, Operation::Weight)
    }
    fn normalizeprimarybeam(&self, py: Python<'_>) -> PyResult<bool> {
        self.normalize(py, Operation::Beam)
    }
    #[pyo3(signature=(singledish=false))]
    fn divideresidualbyweight(&self, py: Python<'_>, singledish: bool) -> PyResult<bool> {
        self.normalize(py, Operation::Residual(singledish))
    }
    fn dividemodelbyweight(&self, py: Python<'_>) -> PyResult<bool> {
        self.normalize(py, Operation::Divide)
    }
    fn multiplymodelbyweight(&self, py: Python<'_>) -> PyResult<bool> {
        self.normalize(py, Operation::Multiply)
    }
    fn makepsfbeamset(&self, py: Python<'_>) -> PyResult<bool> {
        self.run(py, |s, p| s.fit(p.cutoff).map_err(|e| e.to_string()))?;
        Ok(true)
    }
    /// Every native operation drops all its image locks before returning.
    fn unlockimages(&self) -> bool {
        true
    }
    fn done(&mut self) -> bool {
        *self = Self::new();
        false
    }
}
