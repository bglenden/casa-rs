// SPDX-License-Identifier: LGPL-3.0-or-later
//! Python record conversion for CASA's process-wide iteration manager.

pub(crate) mod surface;
use crate::convert::{Variant, quantity_value};
use casa_imaging::{
    ResidualStatistics,
    iteration::{Iterations, Settings},
};
use numpy::{IntoPyArray, PyReadonlyArray2};
use pyo3::{
    exceptions::{PyNotImplementedError, PyRuntimeError},
    prelude::*,
    types::PyDict,
};
use std::sync::{LazyLock, Mutex, MutexGuard};

#[derive(Clone)]
struct Run {
    active: bool,
    state: Iterations,
    gain: f32,
    nsigma: f32,
    interactive: bool,
    interactive_niter: i32,
    interactive_threshold: f32,
}

static RUN: LazyLock<Mutex<Run>> = LazyLock::new(|| Mutex::new(Run::default()));
fn run() -> MutexGuard<'static, Run> {
    RUN.lock().unwrap_or_else(|e| e.into_inner())
}

// Python allocations can run finalizers that re-enter the shared manager.
fn snapshot() -> Run {
    run().clone()
}

impl Default for Run {
    fn default() -> Self {
        Self {
            active: false,
            state: Iterations::new(Settings {
                niter: 0,
                cycle_niter: 0,
                threshold: 0.,
                cycle_threshold: None,
                mutable: true,
                factor: 1.,
                minimum: 0.05,
                maximum: 0.8,
                full: true,
            }),
            gain: 0.1,
            nsigma: 0.,
            interactive: false,
            interactive_niter: 0,
            interactive_threshold: 0.,
        }
    }
}

fn missing(key: &str) -> PyErr {
    PyRuntimeError::new_err(format!("Missing iteration record field: {key}"))
}

fn flux(p: &Bound<'_, PyDict>, key: &str) -> PyResult<Option<f32>> {
    p.get_item(key)?
        .map(|v| -> PyResult<f32> {
            if let Ok(n) = v.extract::<f32>() {
                return Ok(n);
            }
            Ok(quantity_value(&v.extract::<Variant>()?, "Jy")? as f32)
        })
        .transpose()
}

impl Run {
    fn parse(p: &Bound<'_, PyDict>) -> PyResult<Self> {
        let images = p.get_item("allimages")?.ok_or_else(|| {
            PyRuntimeError::new_err("Need image names and nterms in iteration parameter list")
        })?;
        let mut valid = false;
        for (_, image) in images.cast::<PyDict>()?.iter() {
            if image.contains("imagename")? && image.contains("multiterm")? {
                image.get_item("imagename")?.extract::<String>()?;
                image.get_item("multiterm")?.extract::<bool>()?;
                valid = true;
            }
        }
        if !valid {
            return Err(PyRuntimeError::new_err("Need image names for iteration"));
        }
        macro_rules! read {
            ($key:literal,$default:expr) => {
                p.get_item($key)?
                    .map(|v| v.extract())
                    .transpose()?
                    .unwrap_or($default)
            };
        }
        let niter = read!("niter", 0usize);
        let cycle_niter = match read!("cycleniter", 0i32) {
            n if n <= 0 && p.contains("cycleniter")? => niter,
            n => n as usize,
        };
        let threshold = flux(p, "threshold")?.unwrap_or_default();
        let settings = Settings {
            niter,
            cycle_niter,
            threshold: if threshold == -1.0 { 0.0 } else { threshold },
            cycle_threshold: flux(p, "cyclethreshold")?,
            mutable: read!("cyclethresholdismutable", true),
            factor: read!("cyclefactor", 1.0),
            minimum: read!("minpsffraction", 0.05),
            maximum: read!("maxpsffraction", 0.8),
            full: read!("fullsummary", false),
        };
        Ok(Self {
            active: true,
            state: Iterations::new(settings),
            gain: read!("loopgain", 0.1),
            nsigma: read!("nsigma", 0.0),
            interactive: read!("interactive", false),
            interactive_niter: read!("interactiveniter", 0),
            interactive_threshold: flux(p, "interactivethreshold")?.unwrap_or_default(),
        })
    }

    fn details<'py>(self, py: Python<'py>, initial: bool) -> PyResult<Bound<'py, PyDict>> {
        let d = PyDict::new(py);
        let s = &self.state;
        let p = s.settings();
        d.set_item(
            "cleanstate",
            if s.stopped() { "stopped" } else { "running" },
        )?;
        d.set_item("cyclefactor", p.factor)?;
        d.set_item("cycleiterdone", s.cycle_done())?;
        d.set_item("cycleniter", p.cycle_niter)?;
        d.set_item("cyclethreshold", s.cycle_threshold(initial))?;
        d.set_item("interactiveiterdone", s.interactive_done())?;
        d.set_item("interactivemode", self.interactive)?;
        d.set_item("interactiveniter", self.interactive_niter)?;
        d.set_item("interactivethreshold", self.interactive_threshold)?;
        d.set_item("iterdone", s.done())?;
        d.set_item("loopgain", self.gain)?;
        d.set_item("maxpsffraction", p.maximum)?;
        d.set_item("maxpsfsidelobe", s.sidelobe())?;
        d.set_item("minpsffraction", p.minimum)?;
        d.set_item("niter", p.niter)?;
        d.set_item("nmajordone", s.major().len())?;
        d.set_item("nsigma", self.nsigma)?;
        d.set_item("stopcode", s.code())?;
        let (major, minor) = self.state.into_history();
        d.set_item("summarymajor", major.into_pyarray(py))?;
        d.set_item("summaryminor", minor.into_pyarray(py))?;
        d.set_item("threshold", p.threshold)?;
        Ok(d)
    }
}

fn summary(record: &Bound<'_, PyDict>) -> PyResult<ndarray::Array2<f64>> {
    let array = record
        .get_item("summaryminor")?
        .ok_or_else(|| missing("summaryminor"))?
        .extract::<PyReadonlyArray2<'_, f64>>()?;
    Ok(crate::convert::owned_doubles(array.as_array()))
}

/// Shared modular CLEAN iteration controller.
#[pyclass(name = "iterbotsink", module = "casars.tools", frozen)]
pub(crate) struct PyIterBotSink;

#[pymethods]
impl PyIterBotSink {
    #[new]
    fn new() -> Self {
        Self
    }

    #[pyo3(signature=(iterpars=None),text_signature="($self, iterpars={})")]
    fn setupiteration<'py>(
        &self,
        py: Python<'py>,
        iterpars: Option<&Bound<'py, PyDict>>,
    ) -> PyResult<Bound<'py, PyDict>> {
        if run().active {
            return snapshot().details(py, false);
        }
        let next = Run::parse(iterpars.ok_or_else(|| missing("allimages"))?)?;
        let mut r = run();
        let initial = !r.active;
        if initial {
            *r = next;
        }
        let state = r.clone();
        drop(r);
        state.details(py, initial)
    }
    fn getiterationdetails<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        snapshot().details(py, false)
    }
    fn getiterationsummary<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        snapshot().details(py, false)
    }
    fn pauseforinteraction<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        if run().active {
            return Err(PyNotImplementedError::new_err(
                "Interactive CASA viewer unavailable (#2757)",
            ));
        }
        Ok(PyDict::new(py))
    }
    #[pyo3(signature=(lastcyclecheck=false,reachedMajorLimit=false))]
    #[allow(non_snake_case)]
    fn cleanComplete(&self, lastcyclecheck: bool, reachedMajorLimit: bool) -> i32 {
        run().state.check(lastcyclecheck, reachedMajorLimit)
    }
    fn endmajorcycle(&self) -> bool {
        run().state.end_major();
        false
    }
    fn resetminorcycleinfo(&self) -> bool {
        run().state.reset();
        false
    }
    fn getminorcyclecontrols<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let r = run();
        let threshold = r.state.settings().threshold;
        let cycle = r.state.cycle_threshold(false).max(threshold);
        let (count, gain, nsigma) = (r.state.remaining(), r.gain, r.nsigma);
        drop(r);
        let d = PyDict::new(py);
        d.set_item("cycleniter", count)?;
        d.set_item("cyclethreshold", cycle)?;
        d.set_item("thresholdreached", cycle == threshold)?;
        d.set_item("loopgain", gain)?;
        d.set_item("nsigma", nsigma)?;
        Ok(d)
    }

    #[pyo3(signature=(initrecord=None,immod=0),text_signature="($self, initrecord={}, immod=0)")]
    fn mergeinitrecord(
        &self,
        initrecord: Option<&Bound<'_, PyDict>>,
        immod: i32,
    ) -> PyResult<bool> {
        let r = initrecord.ok_or_else(|| missing("summaryminor"))?;
        let mut data = summary(r)?;
        let read = |key: &str| {
            r.get_item(key)?
                .ok_or_else(|| missing(key))?
                .extract::<f32>()
        };
        let stats = ResidualStatistics {
            peak: read("peakresidual")?.into(),
            peak_no_mask: read("peakresidualnomask")?.into(),
            psf_sidelobe: read("maxpsfsidelobe")?.into(),
            nsigma_threshold: read("nsigmathreshold")?.into(),
            mask_sum: 0,
        };
        read("madrms")?;
        let mask = read("masksum")?;
        run()
            .state
            .initialize(data.view_mut(), immod, stats, mask)
            .map_err(PyRuntimeError::new_err)?;
        Ok(false)
    }

    #[pyo3(signature=(execrecord=None,immod=0),text_signature="($self, execrecord={}, immod=0)")]
    fn mergeexecrecord(
        &self,
        execrecord: Option<&Bound<'_, PyDict>>,
        immod: i32,
    ) -> PyResult<bool> {
        let r = execrecord.ok_or_else(|| missing("summaryminor"))?;
        let mut data = summary(r)?;
        let read = |key: &str| r.get_item(key)?.ok_or_else(|| missing(key));
        let count = read("iterdone")?.extract::<u32>()?;
        let maximum = read("maxcycleiterdone")?.extract::<u32>()?;
        let peak = read("peakresidual")?.extract()?;
        read("updatedmodelflag")?.extract::<bool>()?;
        run()
            .state
            .execute(
                data.view_mut(),
                immod,
                count as usize,
                maximum as usize,
                peak,
            )
            .map_err(PyRuntimeError::new_err)?;
        Ok(false)
    }
    #[pyo3(signature=(stopflag=false))]
    fn changestopflag(&self, stopflag: bool) -> bool {
        run().state.set_stop(stopflag);
        true
    }
    fn done(&self) -> bool {
        *run() = Run::default();
        false
    }
}
