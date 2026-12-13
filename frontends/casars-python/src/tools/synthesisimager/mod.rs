// SPDX-License-Identifier: LGPL-3.0-or-later
//! CASA synthesisimager over the compiled Rust imaging application.
pub(crate) mod surface;
use super::{synthesisimstore::PySynthesisImStore, table::casa_record};
use crate::convert::{Variant, value::CasaValue};
use casa_imaging::synthesis_imager::{Imager, Product};
use pyo3::{
    exceptions::{PyNotImplementedError, PyRuntimeError},
    prelude::*,
    types::{PyDict, PyTuple},
};

#[pyclass(name = "synthesisimager", module = "casars.tools")]
pub(crate) struct PySynthesisImager(Imager);

#[pymethods]
impl PySynthesisImager {
    #[new]
    fn new() -> Self {
        Self(Imager::default())
    }
    fn done(&mut self) -> bool {
        self.0 = Imager::default();
        false
    }
    fn hpg_enabled(&self) -> bool {
        false
    }
    #[pyo3(signature=(selpars=None),text_signature="($self, selpars={})")]
    fn selectdata(
        &mut self,
        py: Python<'_>,
        selpars: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<bool> {
        let p = casa_record(py, selpars)?;
        py.detach(|| self.0.select(p))
            .map_err(PyRuntimeError::new_err)?;
        Ok(false)
    }
    #[pyo3(signature=(impars=None,gridpars=None),text_signature="($self, impars={}, gridpars={})")]
    fn defineimage(
        &mut self,
        py: Python<'_>,
        impars: Option<&Bound<'_, PyDict>>,
        gridpars: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<bool> {
        super::synthesisutils::warn_latitude(py, impars, "phasecenter")?;
        let im = casa_record(py, impars)?;
        let grid = casa_record(py, gridpars)?;
        py.detach(|| self.0.define(im, grid))
            .map_err(PyRuntimeError::new_err)?;
        Ok(false)
    }
    fn getcsys(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        CasaValue::parameter_record(&self.0.coordinates().map_err(PyRuntimeError::new_err)?)
            .into_python(py)
    }
    fn updatenchan(&self) -> PyResult<i32> {
        self.0.channels().map_err(PyRuntimeError::new_err)
    }
    #[pyo3(signature=(id=0))]
    fn getimstore(&self, id: i32) -> PyResult<PySynthesisImStore> {
        Ok(PySynthesisImStore {
            store: Some(self.0.store(id).map_err(PyRuntimeError::new_err)?),
        })
    }
    #[pyo3(signature=(imagefieldid=0))]
    fn unlockimages(&self, imagefieldid: i32) -> PyResult<bool> {
        self.0
            .store(imagefieldid)
            .map_err(PyRuntimeError::new_err)?;
        Ok(true)
    }
    #[allow(non_snake_case)]
    #[pyo3(name="getImageName",signature=(facetId=0,imageId="IMAGE",taylorTerm=0))]
    fn get_image_name(&self, facetId: i32, imageId: &str, taylorTerm: i32) -> PyResult<String> {
        self.0
            .name(facetId, imageId, taylorTerm)
            .map_err(PyRuntimeError::new_err)
    }
    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature=(r#type="natural",rmode="norm",noise=None,robust=0.0,fieldofview=None,npixels=0,multifield=false,usecubebriggs=false,uvtaper=None),text_signature="($self, type='natural', rmode='norm', noise=[], robust=0.0, fieldofview=[], npixels=0, multifield=False, usecubebriggs=False, uvtaper=[])")]
    fn setweighting(
        &mut self,
        r#type: &str,
        rmode: &str,
        noise: Option<Variant>,
        robust: f64,
        fieldofview: Option<Variant>,
        npixels: i32,
        multifield: bool,
        usecubebriggs: bool,
        uvtaper: Option<Variant>,
    ) -> PyResult<bool> {
        if rmode != "norm"
            || npixels != 0
            || multifield
            || usecubebriggs
            || [noise, fieldofview, uvtaper]
                .into_iter()
                .flatten()
                .any(|x| x != Variant::Empty)
        {
            return Err(PyNotImplementedError::new_err(
                "Extended weighting is not supported (#2751)",
            ));
        }
        self.0
            .weight(r#type, robust)
            .map_err(PyRuntimeError::new_err)?;
        Ok(false)
    }
    fn makepsf(&self, py: Python<'_>) -> PyResult<bool> {
        py.detach(|| self.0.form(Product::Psf))
            .map_err(PyRuntimeError::new_err)?;
        Ok(false)
    }
    fn makepb(&self, py: Python<'_>) -> PyResult<bool> {
        py.detach(|| self.0.form(Product::Pb))
            .map_err(PyRuntimeError::new_err)?;
        Ok(false)
    }
    #[pyo3(signature=(controls=None),text_signature="($self, controls={})")]
    fn executemajorcycle(
        &self,
        py: Python<'_>,
        controls: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<bool> {
        let mut last = false;
        if let Some(c) = controls {
            if let Some(v) = c.get_item("lastcycle")? {
                last = v.extract::<bool>()?;
            }
            for k in c.keys() {
                if k.extract::<String>()? != "lastcycle" {
                    return Err(PyNotImplementedError::new_err(
                        "Extended major cycle controls require #2751",
                    ));
                }
            }
        }
        py.detach(|| {
            self.0.form(if last {
                Product::LastResidual
            } else {
                Product::Residual
            })
        })
        .map_err(PyRuntimeError::new_err)?;
        Ok(false)
    }
    #[pyo3(name="apparentsens", signature=(*args,**kwargs),text_signature="($self)")]
    fn apparentsens(
        &self,
        args: &Bound<'_, PyTuple>,
        kwargs: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<()> {
        let _ = (args, kwargs);
        Err(PyNotImplementedError::new_err(
            "synthesisimager.apparentsens is not supported (#2751)",
        ))
    }
    #[pyo3(name="drygridding", signature=(*args,**kwargs),text_signature="($self, cflist=[''])")]
    fn drygridding(
        &self,
        args: &Bound<'_, PyTuple>,
        kwargs: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<()> {
        let _ = (args, kwargs);
        Err(PyNotImplementedError::new_err(
            "synthesisimager.drygridding is not supported (#2751)",
        ))
    }
    #[pyo3(name="estimatememory", signature=(*args,**kwargs),text_signature="($self)")]
    fn estimatememory(
        &self,
        args: &Bound<'_, PyTuple>,
        kwargs: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<()> {
        let _ = (args, kwargs);
        Err(PyNotImplementedError::new_err(
            "synthesisimager.estimatememory is not supported (#2751)",
        ))
    }
    #[pyo3(name="fillcfcache", signature=(*args,**kwargs),text_signature="($self, cflist=[''], ftmname='', cfcpath='', pstermon=False, atermon=True, conjbeams=False)")]
    fn fillcfcache(
        &self,
        args: &Bound<'_, PyTuple>,
        kwargs: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<()> {
        let _ = (args, kwargs);
        Err(PyNotImplementedError::new_err(
            "synthesisimager.fillcfcache is not supported (#2751)",
        ))
    }
    #[pyo3(name="getweightdensity", signature=(*args,**kwargs),text_signature="($self)")]
    fn getweightdensity(
        &self,
        args: &Bound<'_, PyTuple>,
        kwargs: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<()> {
        let _ = (args, kwargs);
        Err(PyNotImplementedError::new_err(
            "synthesisimager.getweightdensity is not supported (#2751)",
        ))
    }
    #[pyo3(name="inithpg", signature=(*args,**kwargs),text_signature="($self)")]
    fn inithpg(
        &self,
        args: &Bound<'_, PyTuple>,
        kwargs: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<()> {
        let _ = (args, kwargs);
        Err(PyNotImplementedError::new_err(
            "synthesisimager.inithpg is not supported (#2751)",
        ))
    }
    #[pyo3(name="initmpi", signature=(*args,**kwargs),text_signature="($self)")]
    fn initmpi(
        &self,
        args: &Bound<'_, PyTuple>,
        kwargs: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<()> {
        let _ = (args, kwargs);
        Err(PyNotImplementedError::new_err(
            "synthesisimager.initmpi is not supported (#2751)",
        ))
    }
    #[pyo3(name="makeimage", signature=(*args,**kwargs),text_signature="($self, type='observed', image='', compleximage='', model=0)")]
    fn makeimage(
        &self,
        args: &Bound<'_, PyTuple>,
        kwargs: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<()> {
        let _ = (args, kwargs);
        Err(PyNotImplementedError::new_err(
            "synthesisimager.makeimage is not supported (#2751)",
        ))
    }
    #[pyo3(name="makesdimage", signature=(*args,**kwargs),text_signature="($self)")]
    fn makesdimage(
        &self,
        args: &Bound<'_, PyTuple>,
        kwargs: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<()> {
        let _ = (args, kwargs);
        Err(PyNotImplementedError::new_err(
            "synthesisimager.makesdimage is not supported (#2751)",
        ))
    }
    #[pyo3(name="makesdpsf", signature=(*args,**kwargs),text_signature="($self)")]
    fn makesdpsf(
        &self,
        args: &Bound<'_, PyTuple>,
        kwargs: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<()> {
        let _ = (args, kwargs);
        Err(PyNotImplementedError::new_err(
            "synthesisimager.makesdpsf is not supported (#2751)",
        ))
    }
    #[pyo3(signature=(normpars=None),text_signature="($self, normpars={})")]
    fn normalizerinfo(
        &mut self,
        py: Python<'_>,
        normpars: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<bool> {
        self.0
            .normalizer(casa_record(py, normpars)?)
            .map_err(PyRuntimeError::new_err)?;
        Ok(true)
    }
    fn predictmodel(&mut self, py: Python<'_>) -> PyResult<bool> {
        py.detach(|| self.0.form(Product::Predict))
            .map_err(PyRuntimeError::new_err)?;
        Ok(false)
    }
    #[pyo3(name="releasempi", signature=(*args,**kwargs),text_signature="($self)")]
    fn releasempi(
        &self,
        args: &Bound<'_, PyTuple>,
        kwargs: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<()> {
        let _ = (args, kwargs);
        Err(PyNotImplementedError::new_err(
            "synthesisimager.releasempi is not supported (#2751)",
        ))
    }
    #[pyo3(name="reloadcfcache", signature=(*args,**kwargs),text_signature="($self)")]
    fn reloadcfcache(
        &self,
        args: &Bound<'_, PyTuple>,
        kwargs: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<()> {
        let _ = (args, kwargs);
        Err(PyNotImplementedError::new_err(
            "synthesisimager.reloadcfcache is not supported (#2751)",
        ))
    }
    #[pyo3(name="setdata", signature=(*args,**kwargs),text_signature="($self, msname='', spw='', freqbeg='', freqend='', freqframe='LSRK', field='', antenna='', timestr='', scan='', obs='', state='', uvdist='', taql='', usescratch=False, readonly=False, incrmodel=False)")]
    fn setdata(
        &self,
        args: &Bound<'_, PyTuple>,
        kwargs: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<()> {
        let _ = (args, kwargs);
        Err(PyNotImplementedError::new_err(
            "synthesisimager.setdata is not supported (#2751)",
        ))
    }
    #[pyo3(name="setimage", signature=(*args,**kwargs),text_signature="($self, imagename='', nx=128, ny=-1, cellx=[], celly=[], stokes='I', phasecenter=[], nchan=-1, freqstart=[], freqstep=[], restfreq=[], facets=1, ftmachine='gridft', ntaylorterms=1, reffreq=[], projection='SIN', distance=[], freqframe='LSRK', tracksource=False, trackdir=[], overwrite=True, padding=1.0, useautocorr=False, usedoubleprec=True, wprojplanes=1, convfunc='SF', startmodel='', aterm=True, psterm=True, mterm=False, wbawp=True, cfcache='', usepointing=False, pointingoffsetsigdev=[], dopbcorr=True, conjbeams=False, computepastep=360.0, rotatepastep=5.0)")]
    fn setimage(
        &self,
        args: &Bound<'_, PyTuple>,
        kwargs: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<()> {
        let _ = (args, kwargs);
        Err(PyNotImplementedError::new_err(
            "synthesisimager.setimage is not supported (#2751)",
        ))
    }
    #[pyo3(name="setweightdensity", signature=(*args,**kwargs),text_signature="($self, type='')")]
    fn setweightdensity(
        &self,
        args: &Bound<'_, PyTuple>,
        kwargs: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<()> {
        let _ = (args, kwargs);
        Err(PyNotImplementedError::new_err(
            "synthesisimager.setweightdensity is not supported (#2751)",
        ))
    }
    #[pyo3(name="tuneselectdata", signature=(*args,**kwargs),text_signature="($self)")]
    fn tuneselectdata(
        &self,
        args: &Bound<'_, PyTuple>,
        kwargs: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<()> {
        let _ = (args, kwargs);
        Err(PyNotImplementedError::new_err(
            "synthesisimager.tuneselectdata is not supported (#2751)",
        ))
    }
}
