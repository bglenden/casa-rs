// SPDX-License-Identifier: LGPL-3.0-or-later
//! CASA synthesis utilities over the native imaging libraries.
pub(crate) mod surface;

use casa_imaging::synthesis_params::partition;
use pyo3::{exceptions::PyRuntimeError, prelude::*, types::PyDict};
use std::path::Path;

pub(super) fn warn_latitude(
    py: Python<'_>,
    record: Option<&Bound<'_, PyDict>>,
    key: &str,
) -> PyResult<()> {
    if let Some(record) = record
        && let Some(value) = record.get_item(key)?
        && let Ok(s) = value.extract::<String>()
        && let Some(lat) = s.split_whitespace().last()
        && lat.contains(':')
    {
        let msg=std::ffi::CString::new(format!("{key} declination/latitude {lat:?} is interpreted as hours by CASA (15 degrees per hour). For degrees use {:?} or explicit d/m/s units.",lat.replace(':',"."))).expect("debug-escaped strings");
        PyErr::warn(
            py,
            py.get_type::<pyo3::exceptions::PyUserWarning>().as_any(),
            &msg,
            1,
        )?;
    }
    Ok(())
}

fn parameters(
    py: Python<'_>,
    record: Option<&Bound<'_, PyDict>>,
    f: impl FnOnce(casa_core::RecordValue) -> Result<casa_core::RecordValue, String> + Send,
) -> PyResult<Py<PyAny>> {
    let input = crate::tools::table::casa_record(py, record)?;
    let output = py.detach(|| f(input)).map_err(PyRuntimeError::new_err)?;
    crate::convert::value::CasaValue::parameter_record(&output).into_python(py)
}

#[pyclass(name = "synthesisutils", module = "casars.tools", frozen)]
pub(crate) struct PySynthesisUtils;

#[pymethods]
impl PySynthesisUtils {
    #[new]
    fn new() -> Self {
        Self
    }
    fn done(&self) -> bool {
        false
    }

    #[pyo3(name="getOptimumSize",signature=(size=100))]
    fn optimum_size(&self, size: u32) -> usize {
        casa_imaging::optimum_image_size(size as usize)
    }

    #[pyo3(name="fitPsfBeam",signature=(imagename="",nterms=1,psfcutoff=0.35),text_signature="($self, imagename='', nterms=1, psfcutoff=0.35)")]
    fn fit_psf_beam(
        &self,
        py: Python<'_>,
        imagename: &str,
        nterms: i32,
        psfcutoff: f32,
    ) -> PyResult<bool> {
        py.detach(|| casa_imaging::psf_fit::refit_psf(Path::new(imagename), nterms, psfcutoff))
            .map_err(|e| PyRuntimeError::new_err(e.to_string()))
    }
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature=(freqstart=None,freqend=None,freqstep=None,freqframe="LSRK",ephemtable="",msname="",fieldid=0,getfreqrange=false,spwselection=""),text_signature="($self, freqstart=[], freqend=[], freqstep=[], freqframe='LSRK', ephemtable='', msname='', fieldid=0, getfreqrange=False, spwselection='')")]
    fn advisechansel<'py>(
        &self,
        py: Python<'py>,
        freqstart: Option<crate::convert::Variant>,
        freqend: Option<crate::convert::Variant>,
        freqstep: Option<crate::convert::Variant>,
        freqframe: &str,
        ephemtable: &str,
        msname: &str,
        fieldid: usize,
        getfreqrange: bool,
        spwselection: &str,
    ) -> PyResult<Option<Bound<'py, PyDict>>> {
        use casa_ms::channel_advice::{Advice, Request, advise};
        use numpy::IntoPyArray;
        if msname.is_empty() {
            return Ok(None);
        }
        let hz = |v: Option<crate::convert::Variant>| -> PyResult<f64> {
            match v {
                None => Ok(0.),
                Some(value) => Ok(crate::convert::quantity_value(&value, "Hz")?),
            }
        };
        let request = if getfreqrange {
            Request::Frequencies(spwselection)
        } else {
            Request::Channels([hz(freqstart)?, hz(freqend)?], hz(freqstep)?)
        };
        let result = py
            .detach(|| advise(Path::new(msname), fieldid, freqframe, ephemtable, request))
            .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
        let d = PyDict::new(py);
        match result {
            Advice::Frequencies(edges) => {
                for (key, value) in ["freqstart", "freqend"].into_iter().zip(edges) {
                    let q = PyDict::new(py);
                    q.set_item("unit", "Hz")?;
                    q.set_item("value", value)?;
                    d.set_item(key, q)?;
                }
            }
            Advice::Channels(ranges) => {
                for (i, key) in ["spw", "start", "nchan"].into_iter().enumerate() {
                    d.set_item(
                        key,
                        ranges
                            .iter()
                            .map(|row| row[i])
                            .collect::<Vec<_>>()
                            .into_pyarray(py),
                    )?;
                }
            }
        }
        Ok(Some(d))
    }
    #[pyo3(signature=(cubename="",mtname="",pblimit=0.2))]
    fn apply_freq_dep_pb(
        &self,
        py: Python<'_>,
        cubename: &str,
        mtname: &str,
        pblimit: f64,
    ) -> PyResult<bool> {
        let (cube, mt) = (Path::new(cubename), Path::new(mtname));

        py.detach(|| casa_imaging::synthesis_store::adjust_beam(cube, mt, pblimit as f32, true))
            .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
        Ok(true)
    }
    #[pyo3(signature=(gridpars=None),text_signature="($self, gridpars={})")]
    fn checkgridparams(
        &self,
        py: Python<'_>,
        gridpars: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<Py<PyAny>> {
        warn_latitude(py, gridpars, "trackdir")?;
        parameters(py, gridpars, casa_imaging::synthesis_params::grid)
    }
    #[pyo3(signature=(impars=None),text_signature="($self, impars={})")]
    fn checkimageparams(
        &self,
        py: Python<'_>,
        impars: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<Py<PyAny>> {
        warn_latitude(py, impars, "phasecenter")?;
        parameters(py, impars, casa_imaging::synthesis_params::image)
    }
    #[pyo3(signature=(selpars=None),text_signature="($self, selpars={})")]
    fn checkselectionparams(
        &self,
        py: Python<'_>,
        selpars: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<Py<PyAny>> {
        parameters(py, selpars, casa_imaging::synthesis_params::selection)
    }
    #[pyo3(signature=(selpars=None,npart=1),text_signature="($self, selpars={}, npart=1)")]
    fn contdatapartition(
        &self,
        py: Python<'_>,
        selpars: Option<&Bound<'_, PyDict>>,
        npart: i32,
    ) -> PyResult<Py<PyAny>> {
        parameters(py, selpars, move |input| partition::continuum(input, npart))
    }
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature=(cubename="",mtname="",nterms=2,reffreq="",imtype=0,pblimit=0.2))]
    fn cube_to_taylor_sum(
        &self,
        py: Python<'_>,
        cubename: &str,
        mtname: &str,
        nterms: i32,
        reffreq: &str,
        imtype: i32,
        pblimit: f64,
    ) -> PyResult<bool> {
        let (cube, mt) = (Path::new(cubename), Path::new(mtname));
        let reference = crate::convert::quantity_value(
            &crate::convert::Variant::Text(reffreq.to_string()),
            "Hz",
        )?;
        py.detach(|| {
            casa_imaging::synthesis_store::reduce(
                cube,
                mt,
                nterms,
                reference,
                imtype,
                pblimit as f32,
            )
        })
        .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
        Ok(true)
    }
    #[pyo3(signature=(selpars=None,incsys=None,npart=1,nchannel=1),text_signature="($self, selpars={}, incsys={}, npart=1, nchannel=1)")]
    fn cubedataimagepartition(
        &self,
        py: Python<'_>,
        selpars: Option<&Bound<'_, PyDict>>,
        incsys: Option<&Bound<'_, PyDict>>,
        npart: i32,
        nchannel: i32,
    ) -> PyResult<Py<PyAny>> {
        let grid = crate::tools::table::casa_record(py, incsys)?;
        if grid.fields().is_empty() {
            return Ok(py.None());
        }
        parameters(py, selpars, move |input| {
            partition::cube_data_image(input, grid, npart, nchannel)
        })
    }
    #[pyo3(signature=(selpars=None,npart=1,fstart=None,fend=None,frame="LSRK"),text_signature="($self, selpars={}, npart=1, fstart=[], fend=[], frame='LSRK')")]
    fn cubedatapartition(
        &self,
        py: Python<'_>,
        selpars: Option<&Bound<'_, PyDict>>,
        npart: i32,
        fstart: Option<crate::convert::Variant>,
        fend: Option<crate::convert::Variant>,
        frame: &str,
    ) -> PyResult<Py<PyAny>> {
        let hz = |v: Option<crate::convert::Variant>, default: f64| -> PyResult<f64> {
            match v {
                Some(q) if !q.is_empty_sequence() => Ok(crate::convert::quantity_value(&q, "Hz")?),
                _ => Ok(default),
            }
        };
        let band = [hz(fstart, 1e9)?, hz(fend, 1.5e9)?];

        parameters(py, selpars, move |input| {
            partition::cube_data(input, npart, band, frame)
        })
    }
    #[pyo3(signature=(impars=None,npart=1),text_signature="($self, impars={}, npart=1)")]
    fn cubeimagepartition(
        &self,
        py: Python<'_>,
        impars: Option<&Bound<'_, PyDict>>,
        npart: i32,
    ) -> PyResult<Py<PyAny>> {
        parameters(py, impars, move |input| partition::images(input, npart))
    }
    #[pyo3(signature=(cubename="",mtname="",pblimit=0.2))]
    fn remove_freq_dep_pb(
        &self,
        py: Python<'_>,
        cubename: &str,
        mtname: &str,
        pblimit: f64,
    ) -> PyResult<bool> {
        let (cube, mt) = (Path::new(cubename), Path::new(mtname));

        py.detach(|| casa_imaging::synthesis_store::adjust_beam(cube, mt, pblimit as f32, false))
            .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
        Ok(true)
    }
    #[pyo3(signature=(cubename="",mtname="",nterms=2,reffreq=""))]
    fn taylor_coeffs_to_cube(
        &self,
        py: Python<'_>,
        cubename: &str,
        mtname: &str,
        nterms: i32,
        reffreq: &str,
    ) -> PyResult<bool> {
        let (cube, mt) = (Path::new(cubename), Path::new(mtname));
        let reference = crate::convert::quantity_value(
            &crate::convert::Variant::Text(reffreq.to_string()),
            "Hz",
        )?;
        py.detach(|| casa_imaging::synthesis_store::expand(cube, mt, nterms, reference))
            .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
        Ok(true)
    }
    #[pyo3(signature=(impars=None),text_signature="($self, impars={})")]
    fn updateimpars(
        &self,
        py: Python<'_>,
        impars: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<Py<PyAny>> {
        parameters(py, impars, casa_imaging::synthesis_params::update)
    }
}
