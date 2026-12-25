// SPDX-License-Identifier: LGPL-3.0-or-later
//! CASA synthesisimager over the compiled Rust imaging application.
mod parse;
pub(crate) mod surface;
use super::{synthesisimstore::PySynthesisImStore, table::casa_record};
use crate::convert::{Variant, value::CasaValue};
use casa_imaging::synthesis_imager::{Imager, ImagerError, Product, SetDataInput, SetImageInput};
use pyo3::{
    exceptions::{PyNotImplementedError, PyRuntimeError},
    prelude::*,
    types::{PyDict, PyTuple},
};

fn map_imager_err(error: ImagerError) -> PyErr {
    match error {
        ImagerError::Runtime(msg) => PyRuntimeError::new_err(msg),
        ImagerError::Unsupported(msg) => PyNotImplementedError::new_err(msg),
    }
}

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
    fn apparentsens(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let result = py
            .detach(|| self.0.apparent_sensitivity())
            .map_err(PyRuntimeError::new_err)?;
        CasaValue::parameter_record(&result).into_python(py)
    }
    #[pyo3(signature=(cflist=None),text_signature="($self, cflist=[''])")]
    fn drygridding(&mut self, py: Python<'_>, cflist: Option<&Bound<'_, PyAny>>) -> PyResult<bool> {
        let list = string_list(cflist)?;
        py.detach(|| self.0.dry_gridding(&list))
            .map_err(PyRuntimeError::new_err)?;
        Ok(false)
    }
    fn estimatememory(&self, py: Python<'_>) -> PyResult<i64> {
        let estimate = py
            .detach(|| self.0.estimate_memory())
            .map_err(PyRuntimeError::new_err)?;
        Ok(estimate.kib())
    }
    #[pyo3(
        signature=(cflist=None, ftmname="", cfcpath="", pstermon=false, atermon=true, conjbeams=false),
        text_signature="($self, cflist=[''], ftmname='', cfcpath='', pstermon=False, atermon=True, conjbeams=False)"
    )]
    #[allow(clippy::too_many_arguments)]
    fn fillcfcache(
        &self,
        py: Python<'_>,
        cflist: Option<&Bound<'_, PyAny>>,
        ftmname: &str,
        cfcpath: &str,
        pstermon: bool,
        atermon: bool,
        conjbeams: bool,
    ) -> PyResult<bool> {
        let list = string_list(cflist)?;
        let surface = if atermon {
            casa_measures::discover_vla_surface_file()
        } else {
            None
        };
        py.detach(|| {
            Imager::fill_cf_cache(
                &list,
                ftmname,
                cfcpath,
                pstermon,
                atermon,
                conjbeams,
                surface.as_deref(),
            )
        })
        .map_err(PyRuntimeError::new_err)?;
        Ok(false)
    }
    fn getweightdensity(&self, py: Python<'_>) -> PyResult<String> {
        py.detach(|| self.0.get_density())
            .map_err(PyRuntimeError::new_err)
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
    #[pyo3(signature=(r#type="observed", image="", compleximage="", model=0), text_signature="($self, type='observed', image='', compleximage='', model=0)")]
    fn makeimage(
        &self,
        py: Python<'_>,
        r#type: &str,
        image: &str,
        compleximage: &str,
        model: i32,
    ) -> PyResult<bool> {
        py.detach(|| self.0.make_image(r#type, image, compleximage, model))
            .map_err(map_imager_err)
    }
    fn makesdimage(&self, py: Python<'_>) -> PyResult<bool> {
        py.detach(|| self.0.make_sd_image()).map_err(map_imager_err)
    }
    fn makesdpsf(&self, py: Python<'_>) -> PyResult<bool> {
        py.detach(|| self.0.make_sd_psf()).map_err(map_imager_err)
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
    #[pyo3(signature=(),text_signature="($self)")]
    fn reloadcfcache(&mut self, py: Python<'_>) -> PyResult<bool> {
        py.detach(|| self.0.reload_cf_cache())
            .map_err(PyRuntimeError::new_err)?;
        Ok(false)
    }
    #[allow(clippy::too_many_arguments)]
    #[pyo3(
        signature=(msname="",spw="",freqbeg="",freqend="",freqframe="LSRK",field="",antenna="",timestr="",scan="",obs="",state="",uvdist="",taql="",usescratch=false,readonly=false,incrmodel=false),
        text_signature="($self, msname='', spw='', freqbeg='', freqend='', freqframe='LSRK', field='', antenna='', timestr='', scan='', obs='', state='', uvdist='', taql='', usescratch=False, readonly=False, incrmodel=False)"
    )]
    fn setdata(
        &mut self,
        py: Python<'_>,
        msname: &str,
        spw: &str,
        freqbeg: &str,
        freqend: &str,
        freqframe: &str,
        field: &str,
        antenna: &str,
        timestr: &str,
        scan: &str,
        obs: &str,
        state: &str,
        uvdist: &str,
        taql: &str,
        usescratch: bool,
        readonly: bool,
        incrmodel: bool,
    ) -> PyResult<bool> {
        let input = SetDataInput {
            msname: msname.to_string(),
            spw: spw.to_string(),
            freqbeg: freqbeg.to_string(),
            freqend: freqend.to_string(),
            freqframe: freqframe.to_string(),
            field: field.to_string(),
            antenna: antenna.to_string(),
            timestr: timestr.to_string(),
            scan: scan.to_string(),
            obs: obs.to_string(),
            state: state.to_string(),
            uvdist: uvdist.to_string(),
            taql: taql.to_string(),
            usescratch,
            readonly,
            incrmodel,
        };
        py.detach(|| self.0.set_data(input))
            .map_err(PyRuntimeError::new_err)?;
        Ok(true)
    }
    #[allow(clippy::too_many_arguments)]
    #[pyo3(
        signature=(imagename="",nx=128,ny=-1,cellx=None,celly=None,stokes="I",phasecenter=None,nchan=-1,freqstart=None,freqstep=None,restfreq=None,facets=1,ftmachine="gridft",ntaylorterms=1,reffreq=None,projection="SIN",distance=None,freqframe="LSRK",tracksource=false,trackdir=None,overwrite=true,padding=1.0,useautocorr=false,usedoubleprec=true,wprojplanes=1,convfunc="SF",startmodel="",aterm=true,psterm=true,mterm=false,wbawp=true,cfcache="",usepointing=false,pointingoffsetsigdev=None,dopbcorr=true,conjbeams=false,computepastep=360.0,rotatepastep=5.0),
        text_signature="($self, imagename='', nx=128, ny=-1, cellx=[], celly=[], stokes='I', phasecenter=[], nchan=-1, freqstart=[], freqstep=[], restfreq=[], facets=1, ftmachine='gridft', ntaylorterms=1, reffreq=[], projection='SIN', distance=[], freqframe='LSRK', tracksource=False, trackdir=[], overwrite=True, padding=1.0, useautocorr=False, usedoubleprec=True, wprojplanes=1, convfunc='SF', startmodel='', aterm=True, psterm=True, mterm=False, wbawp=True, cfcache='', usepointing=False, pointingoffsetsigdev=[], dopbcorr=True, conjbeams=False, computepastep=360.0, rotatepastep=5.0)"
    )]
    fn setimage(
        &mut self,
        py: Python<'_>,
        imagename: &str,
        nx: i32,
        ny: i32,
        cellx: Option<Variant>,
        celly: Option<Variant>,
        stokes: &str,
        phasecenter: Option<Variant>,
        nchan: i32,
        freqstart: Option<Variant>,
        freqstep: Option<Variant>,
        restfreq: Option<Variant>,
        facets: i32,
        ftmachine: &str,
        ntaylorterms: i32,
        reffreq: Option<Variant>,
        projection: &str,
        distance: Option<Variant>,
        freqframe: &str,
        tracksource: bool,
        trackdir: Option<Variant>,
        overwrite: bool,
        padding: f32,
        useautocorr: bool,
        usedoubleprec: bool,
        wprojplanes: i32,
        convfunc: &str,
        startmodel: &str,
        aterm: bool,
        psterm: bool,
        mterm: bool,
        wbawp: bool,
        cfcache: &str,
        usepointing: bool,
        pointingoffsetsigdev: Option<Variant>,
        dopbcorr: bool,
        conjbeams: bool,
        computepastep: f32,
        rotatepastep: f32,
    ) -> PyResult<bool> {
        let input = SetImageInput {
            imagename: imagename.to_string(),
            nx,
            ny,
            cellx: parse::parse_cell(cellx.as_ref(), true)?,
            celly: parse::parse_cell(celly.as_ref(), false)?,
            stokes: stokes.to_string(),
            phasecenter: parse::parse_phasecenter(py, phasecenter.as_ref())?,
            nchan,
            freqstart: parse::parse_spectral_axis(freqstart.as_ref(), "freqstart")?,
            freqstep: parse::parse_spectral_axis(freqstep.as_ref(), "freqstep")?,
            restfreq: parse::parse_restfreq(restfreq.as_ref())?,
            facets,
            ftmachine: ftmachine.to_string(),
            ntaylorterms,
            reffreq: parse::parse_optional_quantity(reffreq.as_ref(), "Hz", "reffreq")?,
            projection: projection.to_string(),
            distance: parse::parse_optional_quantity(distance.as_ref(), "m", "distance")?,
            freqframe: freqframe.to_string(),
            tracksource,
            trackdir: parse::parse_trackdir(py, trackdir.as_ref())?,
            overwrite,
            padding,
            useautocorr,
            usedoubleprec,
            wprojplanes,
            convfunc: convfunc.to_string(),
            startmodel: startmodel.to_string(),
            aterm,
            psterm,
            mterm,
            wbawp,
            cfcache: cfcache.to_string(),
            usepointing,
            pointingoffsetsigdev: parse::parse_floats(
                pointingoffsetsigdev.as_ref(),
                "pointingoffsetsigdev",
            )?,
            dopbcorr,
            conjbeams,
            computepastep,
            rotatepastep,
        };
        py.detach(|| self.0.set_image(input))
            .map_err(PyRuntimeError::new_err)?;
        Ok(true)
    }
    #[pyo3(signature=(r#type=""))]
    fn setweightdensity(&mut self, py: Python<'_>, r#type: &str) -> PyResult<bool> {
        py.detach(|| self.0.set_density(r#type))
            .map_err(PyRuntimeError::new_err)?;
        Ok(false)
    }
    fn tuneselectdata(&mut self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let record = py
            .detach(|| self.0.tune_select_data())
            .map_err(PyRuntimeError::new_err)?;
        CasaValue::parameter_record(&record).into_python(py)
    }
}

fn string_list(value: Option<&Bound<'_, PyAny>>) -> PyResult<Vec<String>> {
    let Some(value) = value else {
        return Ok(vec![String::new()]);
    };
    if let Ok(single) = value.extract::<String>() {
        return Ok(vec![single]);
    }
    let iter = value.try_iter()?;
    let mut out = Vec::new();
    for item in iter {
        out.push(item?.extract::<String>()?);
    }
    Ok(out)
}
