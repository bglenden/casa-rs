// SPDX-License-Identifier: LGPL-3.0-or-later
//! CASA's `vpmanager` tool bindings backed by [`casa_ms::VpManager`].

pub(crate) mod surface;

use std::path::PathBuf;
use std::sync::Mutex;

use casa_ms::{VpManager, VpRadialOptions};
use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyList};

use crate::convert::value::CasaValue;
use crate::tools::{LogLine, emit};

const LOGGER: &str = "casars.tools.vpmanager";

/// CASA's `vpmanager` tool.
#[pyclass(name = "vpmanager", module = "casars.tools", frozen)]
#[derive(Default)]
pub(crate) struct PyVpManager {
    inner: Mutex<VpManager>,
}

fn vp_err(error: impl std::fmt::Display) -> PyErr {
    PyRuntimeError::new_err(error.to_string())
}

fn lock_mgr(inner: &Mutex<VpManager>) -> PyResult<std::sync::MutexGuard<'_, VpManager>> {
    inner
        .lock()
        .map_err(|_| PyRuntimeError::new_err("vpmanager state lock poisoned"))
}

fn opt_text(value: Option<&Bound<'_, PyAny>>) -> PyResult<String> {
    let Some(val) = value else {
        return Ok(String::new());
    };
    if val.is_none() {
        return Ok(String::new());
    }
    if let Ok(s) = val.extract::<String>() {
        return Ok(s);
    }
    if let Ok(list) = val.cast::<PyList>()
        && list.is_empty()
    {
        return Ok(String::new());
    }
    if let Ok(dict) = val.cast::<PyDict>()
        && let (Ok(Some(v)), Ok(Some(u))) = (dict.get_item("value"), dict.get_item("unit"))
    {
        let num: f64 = v.extract()?;
        let unit: String = u.extract()?;
        return Ok(format!("{num}{unit}"));
    }
    if let Ok(n) = val.extract::<f64>() {
        return Ok(n.to_string());
    }
    Err(PyRuntimeError::new_err(format!(
        "expected string, quantity dict, or empty list, got {val:?}"
    )))
}

fn opt_text_or(value: Option<&Bound<'_, PyAny>>, fallback: &str) -> PyResult<String> {
    let text = opt_text(value)?;
    Ok(if text.trim().is_empty() {
        fallback.to_string()
    } else {
        text
    })
}

fn opt_strings(value: Option<&Bound<'_, PyAny>>) -> PyResult<Vec<String>> {
    let Some(val) = value else {
        return Ok(Vec::new());
    };
    if val.is_none() {
        return Ok(Vec::new());
    }
    if let Ok(s) = val.extract::<String>() {
        return Ok(if s.is_empty() { Vec::new() } else { vec![s] });
    }
    val.extract::<Vec<String>>()
}

fn opt_floats(value: Option<&Bound<'_, PyAny>>, fallback: &[f64]) -> PyResult<Vec<f64>> {
    let Some(val) = value else {
        return Ok(fallback.to_vec());
    };
    if val.is_none() {
        return Ok(fallback.to_vec());
    }
    if let Ok(x) = val.extract::<f64>() {
        return Ok(vec![x]);
    }
    let vec = val.extract::<Vec<f64>>()?;
    Ok(if vec.is_empty() {
        fallback.to_vec()
    } else {
        vec
    })
}

#[allow(clippy::too_many_arguments)]
fn radial_options(
    telescope: &str,
    othertelescope: &str,
    dopb: bool,
    maxrad: Option<&Bound<'_, PyAny>>,
    reffreq: Option<&Bound<'_, PyAny>>,
    isthispb: &str,
    squintdir: Option<&Bound<'_, PyAny>>,
    squintreffreq: Option<&Bound<'_, PyAny>>,
    dosquint: bool,
    paincrement: Option<&Bound<'_, PyAny>>,
    usesymmetricbeam: bool,
) -> PyResult<VpRadialOptions> {
    let defaults = VpRadialOptions::default();
    Ok(VpRadialOptions {
        telescope: telescope.to_string(),
        othertelescope: othertelescope.to_string(),
        dopb,
        maxrad: opt_text_or(maxrad, &defaults.maxrad)?,
        reffreq: opt_text_or(reffreq, &defaults.reffreq)?,
        isthispb: isthispb.to_string(),
        squintdir: opt_text(squintdir)?,
        squintreffreq: opt_text_or(squintreffreq, &defaults.squintreffreq)?,
        dosquint,
        paincrement: opt_text_or(paincrement, &defaults.paincrement)?,
        usesymmetricbeam,
    })
}

#[pymethods]
impl PyVpManager {
    #[new]
    fn new() -> Self {
        Self::default()
    }

    #[pyo3(signature = (imdir="", starttime="", bandnames=None, bandminfreq=None, bandmaxfreq=None), text_signature = "($self, imdir='', starttime='', bandnames=[], bandminfreq=[], bandmaxfreq=[])")]
    fn createantresp(
        &self,
        py: Python<'_>,
        imdir: &str,
        starttime: &str,
        bandnames: Option<&Bound<'_, PyAny>>,
        bandminfreq: Option<&Bound<'_, PyAny>>,
        bandmaxfreq: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<bool> {
        let names = opt_strings(bandnames)?;
        let minf = opt_strings(bandminfreq)?;
        let maxf = opt_strings(bandmaxfreq)?;
        let path = PathBuf::from(imdir);
        let outcome = py.detach(|| {
            let mgr = lock_mgr(&self.inner)?;
            Ok::<_, PyErr>(mgr.createantresp(&path, starttime, &names, &minf, &maxf))
        })?;
        match outcome {
            Ok(_) => Ok(true),
            Err(error) => {
                emit(py, LOGGER, &[LogLine::warning(error.to_string())])?;
                Ok(false)
            }
        }
    }

    #[pyo3(signature = (telescope="", obstime=None, freq=None, obsdirection=None), text_signature = "($self, telescope='', obstime=[], freq=[], obsdirection=[])")]
    fn getanttypes(
        &self,
        py: Python<'_>,
        telescope: &str,
        obstime: Option<&Bound<'_, PyAny>>,
        freq: Option<&Bound<'_, PyAny>>,
        obsdirection: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Vec<String>> {
        let t = opt_text(obstime)?;
        let f = opt_text(freq)?;
        let d = opt_text(obsdirection)?;
        py.detach(|| {
            lock_mgr(&self.inner)?
                .getanttypes(telescope, &t, &f, &d)
                .map_err(vp_err)
        })
    }

    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (telescope="", starttime="", frequency="", functype="ANY", anttype="", azimuth="0deg", elevation="45deg", rectype="", beamnumber=0), text_signature = "($self, telescope='', starttime='', frequency='', functype='ANY', anttype='', azimuth='0deg', elevation='45deg', rectype='', beamnumber=0)")]
    fn getrespimagename(
        &self,
        py: Python<'_>,
        telescope: &str,
        starttime: &str,
        frequency: &str,
        functype: &str,
        anttype: &str,
        azimuth: &str,
        elevation: &str,
        rectype: &str,
        beamnumber: i32,
    ) -> PyResult<String> {
        let outcome = py.detach(|| {
            let mgr = lock_mgr(&self.inner)?;
            Ok::<_, PyErr>(mgr.getrespimagename(
                telescope, starttime, frequency, functype, anttype, azimuth, elevation, rectype,
                beamnumber,
            ))
        })?;
        match outcome {
            Ok(name) => Ok(name),
            Err(error) => {
                emit(py, LOGGER, &[LogLine::warning(error.to_string())])?;
                Ok(String::new())
            }
        }
    }

    #[pyo3(signature = (telescope="", anttype=""), text_signature = "($self, telescope='', anttype='')")]
    fn getuserdefault(&self, py: Python<'_>, telescope: &str, anttype: &str) -> PyResult<i32> {
        py.detach(|| Ok(lock_mgr(&self.inner)?.getuserdefault(telescope, anttype)))
    }

    #[pyo3(signature = (telescope="", antennatype="", obstime=None, freq=None, obsdirection="AZEL 0deg 90deg"), text_signature = "($self, telescope='', antennatype='', obstime=[], freq=[], obsdirection='AZEL 0deg 90deg')")]
    fn getvp(
        &self,
        py: Python<'_>,
        telescope: &str,
        antennatype: &str,
        obstime: Option<&Bound<'_, PyAny>>,
        freq: Option<&Bound<'_, PyAny>>,
        obsdirection: &str,
    ) -> PyResult<Py<PyAny>> {
        let t = opt_text(obstime)?;
        let f = opt_text(freq)?;
        let record = py.detach(|| {
            lock_mgr(&self.inner)?
                .getvp(telescope, antennatype, &t, &f, obsdirection)
                .map_err(vp_err)
        })?;
        match record {
            Some(rec) => CasaValue::from_record(&rec).into_python(py),
            None => CasaValue::empty_record().into_python(py),
        }
    }

    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (telescope="", antennas=None, obstimestart="1970/01/01T00:00:00", obstimeend="1970/01/01T00:00:00", minfreq="1GHz", maxfreq="1GHz", obsdirection="AZEL 0deg 90deg"), text_signature = "($self, telescope='', antennas=[], obstimestart='1970/01/01T00:00:00', obstimeend='1970/01/01T00:00:00', minfreq='1GHz', maxfreq='1GHz', obsdirection='AZEL 0deg 90deg')")]
    fn getvps(
        &self,
        py: Python<'_>,
        telescope: &str,
        antennas: Option<&Bound<'_, PyAny>>,
        obstimestart: &str,
        obstimeend: &str,
        minfreq: &str,
        maxfreq: &str,
        obsdirection: &str,
    ) -> PyResult<Py<PyAny>> {
        let ants = opt_strings(antennas)?;
        let record = py.detach(|| {
            lock_mgr(&self.inner)?
                .getvps(
                    telescope,
                    &ants,
                    obstimestart,
                    obstimeend,
                    minfreq,
                    maxfreq,
                    obsdirection,
                )
                .map_err(vp_err)
        })?;
        CasaValue::from_record(&record).into_python(py)
    }

    #[pyo3(signature = (tablename=""), text_signature = "($self, tablename='')")]
    fn loadfromtable(&self, py: Python<'_>, tablename: &str) -> PyResult<bool> {
        let path = PathBuf::from(tablename);
        py.detach(|| lock_mgr(&self.inner)?.loadfromtable(&path).map_err(vp_err))
    }

    #[pyo3(signature = (telescope="", obstime=None, freq=None, obsdirection=None), text_signature = "($self, telescope='', obstime=[], freq=[], obsdirection=[])")]
    fn numvps(
        &self,
        py: Python<'_>,
        telescope: &str,
        obstime: Option<&Bound<'_, PyAny>>,
        freq: Option<&Bound<'_, PyAny>>,
        obsdirection: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<i32> {
        let t = opt_text(obstime)?;
        let f = opt_text(freq)?;
        let d = opt_text(obsdirection)?;
        py.detach(|| {
            lock_mgr(&self.inner)?
                .numvps(telescope, &t, &f, &d)
                .map_err(vp_err)
        })
    }

    #[pyo3(signature = (), text_signature = "($self)")]
    fn reset(&self, py: Python<'_>) -> PyResult<bool> {
        py.detach(|| {
            lock_mgr(&self.inner)?.reset();
            Ok(true)
        })
    }

    #[pyo3(signature = (tablename=""), text_signature = "($self, tablename='')")]
    fn saveastable(&self, py: Python<'_>, tablename: &str) -> PyResult<bool> {
        let path = PathBuf::from(tablename);
        py.detach(|| lock_mgr(&self.inner)?.saveastable(&path).map_err(vp_err))
    }

    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (telescope="VLA", othertelescope="", dopb=true, commonpb="DEFAULT", dosquint=false, paincrement=None, usesymmetricbeam=false), text_signature = "($self, telescope='VLA', othertelescope='', dopb=True, commonpb='DEFAULT', dosquint=False, paincrement=[], usesymmetricbeam=False)")]
    fn setcannedpb(
        &self,
        py: Python<'_>,
        telescope: &str,
        othertelescope: &str,
        dopb: bool,
        commonpb: &str,
        dosquint: bool,
        paincrement: Option<&Bound<'_, PyAny>>,
        usesymmetricbeam: bool,
    ) -> PyResult<Py<PyAny>> {
        let pa = opt_text(paincrement)?;
        let record = py.detach(|| {
            lock_mgr(&self.inner)?
                .setcannedpb(
                    telescope,
                    othertelescope,
                    dopb,
                    commonpb,
                    dosquint,
                    &pa,
                    usesymmetricbeam,
                )
                .map_err(vp_err)
        })?;
        CasaValue::from_record(&record).into_python(py)
    }

    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (telescope="VLA", othertelescope="", dopb=true, dishdiam=None, blockagediam=None, maxrad=None, reffreq=None, squintdir=None, squintreffreq=None, dosquint=false, paincrement=None, usesymmetricbeam=false), text_signature = "($self, telescope='VLA', othertelescope='', dopb=True, dishdiam=[], blockagediam=[], maxrad=[], reffreq=[], squintdir=[], squintreffreq=[], dosquint=False, paincrement=[], usesymmetricbeam=False)")]
    fn setpbairy(
        &self,
        py: Python<'_>,
        telescope: &str,
        othertelescope: &str,
        dopb: bool,
        dishdiam: Option<&Bound<'_, PyAny>>,
        blockagediam: Option<&Bound<'_, PyAny>>,
        maxrad: Option<&Bound<'_, PyAny>>,
        reffreq: Option<&Bound<'_, PyAny>>,
        squintdir: Option<&Bound<'_, PyAny>>,
        squintreffreq: Option<&Bound<'_, PyAny>>,
        dosquint: bool,
        paincrement: Option<&Bound<'_, PyAny>>,
        usesymmetricbeam: bool,
    ) -> PyResult<Py<PyAny>> {
        let opts = radial_options(
            telescope,
            othertelescope,
            dopb,
            maxrad,
            reffreq,
            "PB",
            squintdir,
            squintreffreq,
            dosquint,
            paincrement,
            usesymmetricbeam,
        )?;
        let dish = opt_text_or(dishdiam, "25.0m")?;
        let blockage = opt_text_or(blockagediam, "0.0m")?;
        let record = py.detach(|| {
            lock_mgr(&self.inner)?
                .setpbairy(&opts, &dish, &blockage)
                .map_err(vp_err)
        })?;
        CasaValue::from_record(&record).into_python(py)
    }

    #[pyo3(signature = (telescope="", othertelescope="", dopb=true, antresppath=""), text_signature = "($self, telescope='', othertelescope='', dopb=True, antresppath='')")]
    fn setpbantresptable(
        &self,
        py: Python<'_>,
        telescope: &str,
        othertelescope: &str,
        dopb: bool,
        antresppath: &str,
    ) -> PyResult<bool> {
        let path = PathBuf::from(antresppath);
        py.detach(|| {
            lock_mgr(&self.inner)?
                .setpbantresptable(telescope, othertelescope, dopb, &path)
                .map_err(vp_err)
        })
    }

    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (telescope="VLA", othertelescope="", dopb=true, coeff=None, scale=None, maxrad=None, reffreq=None, isthispb="PB", squintdir=None, squintreffreq=None, dosquint=false, paincrement=None, usesymmetricbeam=false), text_signature = "($self, telescope='VLA', othertelescope='', dopb=True, coeff=[-1.0], scale=[-1.0], maxrad=[], reffreq=[], isthispb='PB', squintdir=[], squintreffreq=[], dosquint=False, paincrement=[], usesymmetricbeam=False)")]
    fn setpbcospoly(
        &self,
        py: Python<'_>,
        telescope: &str,
        othertelescope: &str,
        dopb: bool,
        coeff: Option<&Bound<'_, PyAny>>,
        scale: Option<&Bound<'_, PyAny>>,
        maxrad: Option<&Bound<'_, PyAny>>,
        reffreq: Option<&Bound<'_, PyAny>>,
        isthispb: &str,
        squintdir: Option<&Bound<'_, PyAny>>,
        squintreffreq: Option<&Bound<'_, PyAny>>,
        dosquint: bool,
        paincrement: Option<&Bound<'_, PyAny>>,
        usesymmetricbeam: bool,
    ) -> PyResult<Py<PyAny>> {
        let opts = radial_options(
            telescope,
            othertelescope,
            dopb,
            maxrad,
            reffreq,
            isthispb,
            squintdir,
            squintreffreq,
            dosquint,
            paincrement,
            usesymmetricbeam,
        )?;
        let c = opt_floats(coeff, &[-1.0])?;
        let s = opt_floats(scale, &[-1.0])?;
        let record = py.detach(|| {
            lock_mgr(&self.inner)?
                .setpbcospoly(&opts, &c, &s)
                .map_err(vp_err)
        })?;
        CasaValue::from_record(&record).into_python(py)
    }

    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (telescope="VLA", othertelescope="", dopb=true, halfwidth=None, maxrad=None, reffreq=None, isthispb="PB", squintdir=None, squintreffreq=None, dosquint=false, paincrement=None, usesymmetricbeam=false), text_signature = "($self, telescope='VLA', othertelescope='', dopb=True, halfwidth=[], maxrad=[], reffreq=[], isthispb='PB', squintdir=[], squintreffreq=[], dosquint=False, paincrement=[], usesymmetricbeam=False)")]
    fn setpbgauss(
        &self,
        py: Python<'_>,
        telescope: &str,
        othertelescope: &str,
        dopb: bool,
        halfwidth: Option<&Bound<'_, PyAny>>,
        maxrad: Option<&Bound<'_, PyAny>>,
        reffreq: Option<&Bound<'_, PyAny>>,
        isthispb: &str,
        squintdir: Option<&Bound<'_, PyAny>>,
        squintreffreq: Option<&Bound<'_, PyAny>>,
        dosquint: bool,
        paincrement: Option<&Bound<'_, PyAny>>,
        usesymmetricbeam: bool,
    ) -> PyResult<Py<PyAny>> {
        let opts = radial_options(
            telescope,
            othertelescope,
            dopb,
            maxrad,
            reffreq,
            isthispb,
            squintdir,
            squintreffreq,
            dosquint,
            paincrement,
            usesymmetricbeam,
        )?;
        let hw = opt_text_or(halfwidth, "0.5deg")?;
        let record = py.detach(|| {
            lock_mgr(&self.inner)?
                .setpbgauss(&opts, &hw)
                .map_err(vp_err)
        })?;
        CasaValue::from_record(&record).into_python(py)
    }

    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (telescope="VLA", othertelescope="", dopb=true, realimage="", imagimage="", compleximage="", antnames=None), text_signature = "($self, telescope='VLA', othertelescope='', dopb=True, realimage='', imagimage='', compleximage='', antnames=['*'])")]
    fn setpbimage(
        &self,
        py: Python<'_>,
        telescope: &str,
        othertelescope: &str,
        dopb: bool,
        realimage: &str,
        imagimage: &str,
        compleximage: &str,
        antnames: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        let names = {
            let parsed = opt_strings(antnames)?;
            if parsed.is_empty() {
                vec!["*".to_string()]
            } else {
                parsed
            }
        };
        let record = py.detach(|| {
            lock_mgr(&self.inner)?
                .setpbimage(
                    telescope,
                    othertelescope,
                    dopb,
                    realimage,
                    imagimage,
                    compleximage,
                    &names,
                )
                .map_err(vp_err)
        })?;
        CasaValue::from_record(&record).into_python(py)
    }

    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (telescope="VLA", othertelescope="", dopb=true, coeff=None, maxrad=None, reffreq=None, isthispb="PB", squintdir=None, squintreffreq=None, dosquint=false, paincrement=None, usesymmetricbeam=false), text_signature = "($self, telescope='VLA', othertelescope='', dopb=True, coeff=[-1.0], maxrad=[], reffreq=[], isthispb='PB', squintdir=[], squintreffreq=[], dosquint=False, paincrement=[], usesymmetricbeam=False)")]
    fn setpbinvpoly(
        &self,
        py: Python<'_>,
        telescope: &str,
        othertelescope: &str,
        dopb: bool,
        coeff: Option<&Bound<'_, PyAny>>,
        maxrad: Option<&Bound<'_, PyAny>>,
        reffreq: Option<&Bound<'_, PyAny>>,
        isthispb: &str,
        squintdir: Option<&Bound<'_, PyAny>>,
        squintreffreq: Option<&Bound<'_, PyAny>>,
        dosquint: bool,
        paincrement: Option<&Bound<'_, PyAny>>,
        usesymmetricbeam: bool,
    ) -> PyResult<Py<PyAny>> {
        let opts = radial_options(
            telescope,
            othertelescope,
            dopb,
            maxrad,
            reffreq,
            isthispb,
            squintdir,
            squintreffreq,
            dosquint,
            paincrement,
            usesymmetricbeam,
        )?;
        let c = opt_floats(coeff, &[-1.0])?;
        let record = py.detach(|| {
            lock_mgr(&self.inner)?
                .setpbinvpoly(&opts, &c)
                .map_err(vp_err)
        })?;
        CasaValue::from_record(&record).into_python(py)
    }

    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (telescope="VLA", othertelescope="", dopb=true, vect=None, maxrad=None, reffreq=None, isthispb="PB", squintdir=None, squintreffreq=None, dosquint=false, paincrement=None, usesymmetricbeam=false), text_signature = "($self, telescope='VLA', othertelescope='', dopb=True, vect=[-1.0], maxrad=[], reffreq=[], isthispb='PB', squintdir=[], squintreffreq=[], dosquint=False, paincrement=[], usesymmetricbeam=False)")]
    fn setpbnumeric(
        &self,
        py: Python<'_>,
        telescope: &str,
        othertelescope: &str,
        dopb: bool,
        vect: Option<&Bound<'_, PyAny>>,
        maxrad: Option<&Bound<'_, PyAny>>,
        reffreq: Option<&Bound<'_, PyAny>>,
        isthispb: &str,
        squintdir: Option<&Bound<'_, PyAny>>,
        squintreffreq: Option<&Bound<'_, PyAny>>,
        dosquint: bool,
        paincrement: Option<&Bound<'_, PyAny>>,
        usesymmetricbeam: bool,
    ) -> PyResult<Py<PyAny>> {
        let opts = radial_options(
            telescope,
            othertelescope,
            dopb,
            maxrad,
            reffreq,
            isthispb,
            squintdir,
            squintreffreq,
            dosquint,
            paincrement,
            usesymmetricbeam,
        )?;
        let v = opt_floats(vect, &[-1.0])?;
        let record = py.detach(|| {
            lock_mgr(&self.inner)?
                .setpbnumeric(&opts, &v)
                .map_err(vp_err)
        })?;
        CasaValue::from_record(&record).into_python(py)
    }

    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (telescope="VLA", othertelescope="", dopb=true, coeff=None, maxrad=None, reffreq=None, isthispb="PB", squintdir=None, squintreffreq=None, dosquint=false, paincrement=None, usesymmetricbeam=false), text_signature = "($self, telescope='VLA', othertelescope='', dopb=True, coeff=[-1.0], maxrad=[], reffreq=[], isthispb='PB', squintdir=[], squintreffreq=[], dosquint=False, paincrement=[], usesymmetricbeam=False)")]
    fn setpbpoly(
        &self,
        py: Python<'_>,
        telescope: &str,
        othertelescope: &str,
        dopb: bool,
        coeff: Option<&Bound<'_, PyAny>>,
        maxrad: Option<&Bound<'_, PyAny>>,
        reffreq: Option<&Bound<'_, PyAny>>,
        isthispb: &str,
        squintdir: Option<&Bound<'_, PyAny>>,
        squintreffreq: Option<&Bound<'_, PyAny>>,
        dosquint: bool,
        paincrement: Option<&Bound<'_, PyAny>>,
        usesymmetricbeam: bool,
    ) -> PyResult<Py<PyAny>> {
        let opts = radial_options(
            telescope,
            othertelescope,
            dopb,
            maxrad,
            reffreq,
            isthispb,
            squintdir,
            squintreffreq,
            dosquint,
            paincrement,
            usesymmetricbeam,
        )?;
        let c = opt_floats(coeff, &[-1.0])?;
        let record = py.detach(|| lock_mgr(&self.inner)?.setpbpoly(&opts, &c).map_err(vp_err))?;
        CasaValue::from_record(&record).into_python(py)
    }

    #[pyo3(signature = (vplistnum=-1, telescope="", anttype=""), text_signature = "($self, vplistnum=-1, telescope='', anttype='')")]
    fn setuserdefault(
        &self,
        py: Python<'_>,
        vplistnum: i32,
        telescope: &str,
        anttype: &str,
    ) -> PyResult<bool> {
        py.detach(|| {
            lock_mgr(&self.inner)?
                .setuserdefault(vplistnum, telescope, anttype)
                .map_err(vp_err)
        })
    }

    #[pyo3(signature = (verbose=false), text_signature = "($self, verbose=False)")]
    fn summarizevps(&self, py: Python<'_>, verbose: bool) -> PyResult<bool> {
        let summary = py.detach(|| Ok::<_, PyErr>(lock_mgr(&self.inner)?.summarizevps(verbose)))?;
        let lines: Vec<LogLine> = summary.lines().map(LogLine::info).collect();
        emit(py, LOGGER, &lines)?;
        Ok(true)
    }
}
