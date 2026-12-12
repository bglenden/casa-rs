// SPDX-License-Identifier: LGPL-3.0-or-later
//! CASA's `regionmanager` tool (`rg`) over [`RegionManager`].

pub(crate) mod surface;

use std::path::Path;
use std::sync::{Mutex, PoisonError};

use casa_core::RecordValue;
use casa_core::quanta::Quantity;
use casa_imageanalysis::{FromBcsOptions, RegionManager};
use numpy::IntoPyArray;
use pyo3::exceptions::{PyRuntimeError, PyTypeError};
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyList, PyString, PyTuple};

use crate::convert::{DoubleList, IntList, Variant, quantity};
use crate::tools::table;

/// CASA's `regionmanager` tool.
#[pyclass(name = "regionmanager", module = "casars.tools", frozen)]
#[derive(Default)]
pub(crate) struct PyRegionManager {
    inner: Mutex<RegionManager>,
}

impl PyRegionManager {
    fn lock(&self) -> std::sync::MutexGuard<'_, RegionManager> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

fn raised(err: impl std::fmt::Display) -> PyErr {
    PyRuntimeError::new_err(err.to_string())
}

fn optional_csys(py: Python<'_>, csys: Option<&Bound<'_, PyAny>>) -> PyResult<Option<RecordValue>> {
    let Some(val) = csys else {
        return Ok(None);
    };
    if val.is_none() {
        return Ok(None);
    }
    if let Ok(dict) = val.cast::<PyDict>() {
        if dict.is_empty() {
            return Ok(None);
        }
        return Ok(Some(table::casa_record(py, Some(dict))?));
    }
    if let Ok(list) = val.cast::<PyList>()
        && list.is_empty()
    {
        return Ok(None);
    }
    Err(PyTypeError::new_err(
        "csys must be a coordinate system record",
    ))
}

fn shape_usize(shape: IntList) -> PyResult<Vec<usize>> {
    shape
        .0
        .into_iter()
        .map(|n| usize::try_from(n).map_err(|_| raised("shape dimensions must be non-negative")))
        .collect()
}

fn extract_quantity_item(val: &Bound<'_, PyAny>) -> PyResult<Quantity> {
    let var = val.extract::<Variant>()?;
    match &var {
        Variant::Number(n) => Quantity::new(*n, "pix").map_err(raised),
        _ => quantity(&var).map_err(Into::into),
    }
}

fn extract_quantity_list(val: Option<&Bound<'_, PyAny>>) -> PyResult<Vec<Quantity>> {
    let Some(val) = val else {
        return Ok(Vec::new());
    };
    if val.is_none() {
        return Ok(Vec::new());
    }
    if let Ok(text) = val.cast::<PyString>() {
        let s = text.to_str()?;
        if s.trim().is_empty() {
            return Ok(Vec::new());
        }
        return Ok(vec![extract_quantity_item(val)?]);
    }
    if val.is_instance_of::<PyDict>() {
        return Ok(vec![extract_quantity_item(val)?]);
    }
    if let Ok(iter) = val.try_iter() {
        let mut out = Vec::new();
        for item in iter {
            out.push(extract_quantity_item(&item?)?);
        }
        return Ok(out);
    }
    Ok(vec![extract_quantity_item(val)?])
}

fn extract_absrel_list(val: Option<&Bound<'_, PyAny>>) -> PyResult<Vec<String>> {
    let Some(val) = val else {
        return Ok(vec!["abs".to_owned()]);
    };
    if let Ok(s) = val.cast::<PyString>() {
        return Ok(vec![s.to_str()?.to_owned()]);
    }
    if let Ok(iter) = val.try_iter() {
        let mut out = Vec::new();
        for item in iter {
            out.push(item?.extract::<String>()?);
        }
        if out.is_empty() {
            out.push("abs".to_owned());
        }
        return Ok(out);
    }
    Err(PyTypeError::new_err(
        "absrel must be a string or list of strings",
    ))
}

fn extract_region_record(py: Python<'_>, val: Option<&Bound<'_, PyAny>>) -> PyResult<RecordValue> {
    let Some(val) = val else {
        return Ok(RecordValue::default());
    };
    if val.is_none() {
        return Ok(RecordValue::default());
    }
    if let Ok(dict) = val.cast::<PyDict>() {
        return table::casa_record(py, Some(dict));
    }
    if let Ok(list) = val.cast::<PyList>()
        && list.is_empty()
    {
        return Ok(RecordValue::default());
    }
    Err(PyTypeError::new_err("region must be a dictionary"))
}

fn extract_region_list(
    py: Python<'_>,
    val: Option<&Bound<'_, PyAny>>,
) -> PyResult<Vec<RecordValue>> {
    let Some(val) = val else {
        return Ok(Vec::new());
    };
    if val.is_none() {
        return Ok(Vec::new());
    }
    if let Ok(dict) = val.cast::<PyDict>() {
        if dict.is_empty() {
            return Ok(Vec::new());
        }
        if dict.contains("isRegion")? {
            return Ok(vec![table::casa_record(py, Some(dict))?]);
        }
        let mut keys = dict
            .keys()
            .iter()
            .map(|k| k.extract::<String>())
            .collect::<PyResult<Vec<_>>>()?;
        keys.sort();
        let mut out = Vec::with_capacity(keys.len());
        for key in keys {
            let item = dict
                .get_item(&key)?
                .ok_or_else(|| raised("missing key in region dictionary"))?;
            let sub = item
                .cast::<PyDict>()
                .map_err(|_| PyTypeError::new_err("regions entries must be dictionaries"))?;
            out.push(table::casa_record(py, Some(sub))?);
        }
        return Ok(out);
    }
    if val.is_instance_of::<PyList>() || val.is_instance_of::<PyTuple>() {
        let mut out = Vec::new();
        for item in val.try_iter()? {
            let item = item?;
            let sub = item
                .cast::<PyDict>()
                .map_err(|_| PyTypeError::new_err("regions list entries must be dictionaries"))?;
            out.push(table::casa_record(py, Some(sub))?);
        }
        return Ok(out);
    }
    Err(PyTypeError::new_err(
        "regions must be a dictionary or list of region records",
    ))
}

fn extract_optional_name(val: Option<&Bound<'_, PyAny>>) -> PyResult<String> {
    let Some(val) = val else {
        return Ok(String::new());
    };
    if val.is_none() {
        return Ok(String::new());
    }
    if let Ok(s) = val.cast::<PyString>() {
        return Ok(s.to_str()?.to_owned());
    }
    if let Ok(list) = val.cast::<PyList>() {
        if list.is_empty() {
            return Ok(String::new());
        }
        if list.len() == 1 {
            return list.get_item(0)?.extract::<String>();
        }
    }
    Err(PyTypeError::new_err("regionname must be a string"))
}

#[pymethods]
impl PyRegionManager {
    #[new]
    fn new() -> Self {
        Self::default()
    }

    #[pyo3(signature = (absrelvalue=0), text_signature = "($self, absrelvalue=0)")]
    fn absreltype(&self, absrelvalue: i64) -> &'static str {
        RegionManager::abs_rel_type(absrelvalue as i32)
    }

    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (blc=DoubleList::of(&[0.0]), trc=DoubleList::of(&[-1.0]), inc=DoubleList::of(&[1.0]), absrel="abs", frac=false, comment=""), text_signature = "($self, blc=[0.0], trc=[-1.0], inc=[1.0], absrel='abs', frac=False, comment='')")]
    fn r#box(
        &self,
        py: Python<'_>,
        blc: DoubleList,
        trc: DoubleList,
        inc: DoubleList,
        absrel: &str,
        frac: bool,
        comment: &str,
    ) -> PyResult<Py<PyAny>> {
        let rec = py.detach(|| {
            self.lock()
                .box_region(&blc.0, &trc.0, &inc.0, absrel, frac, comment)
                .map_err(raised)
        })?;
        table::values::record(&rec, Path::new(".")).into_python(py)
    }

    #[pyo3(signature = (region=None, comment=""), text_signature = "($self, region=[], comment='')")]
    fn complement(
        &self,
        py: Python<'_>,
        region: Option<&Bound<'_, PyAny>>,
        comment: &str,
    ) -> PyResult<Py<PyAny>> {
        let reg = extract_region_record(py, region)?;
        let rec = py.detach(|| RegionManager::complement(&reg, comment).map_err(raised))?;
        table::values::record(&rec, Path::new(".")).into_python(py)
    }

    #[pyo3(signature = (r#box=None, regions=None, comment=""), text_signature = "($self, box=[], regions=[], comment='')")]
    fn concatenation(
        &self,
        py: Python<'_>,
        r#box: Option<&Bound<'_, PyAny>>,
        regions: Option<&Bound<'_, PyAny>>,
        comment: &str,
    ) -> PyResult<Py<PyAny>> {
        let box_reg = extract_region_record(py, r#box)?;
        let regs = extract_region_list(py, regions)?;
        let rec =
            py.detach(|| RegionManager::concatenation(&box_reg, &regs, comment).map_err(raised))?;
        table::values::record(&rec, Path::new(".")).into_python(py)
    }

    #[pyo3(signature = (tablename="", regionname=""), text_signature = "($self, tablename='', regionname='')")]
    fn deletefromtable(&self, py: Python<'_>, tablename: &str, regionname: &str) -> PyResult<bool> {
        py.detach(|| {
            RegionManager::delete_from_table(Path::new(tablename), regionname).map_err(raised)
        })
    }

    #[pyo3(signature = (region1=None, region2=None, comment=""), text_signature = "($self, region1={}, region2={}, comment='')")]
    fn difference(
        &self,
        py: Python<'_>,
        region1: Option<&Bound<'_, PyDict>>,
        region2: Option<&Bound<'_, PyDict>>,
        comment: &str,
    ) -> PyResult<Py<PyAny>> {
        let r1 = table::casa_record(py, region1)?;
        let r2 = table::casa_record(py, region2)?;
        let rec = py.detach(|| RegionManager::difference(&r1, &r2, comment).map_err(raised))?;
        table::values::record(&rec, Path::new(".")).into_python(py)
    }

    #[pyo3(signature = (), text_signature = "($self)")]
    fn done(&self, py: Python<'_>) -> bool {
        py.detach(|| {
            self.lock().done();
            true
        })
    }

    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (csys=None, shape=IntList::of(&[0]), r#box="", chans="", stokes="", stokescontrol="a", region=None), text_signature = "($self, csys={}, shape=[0], box='', chans='', stokes='', stokescontrol='a', region=[])")]
    fn frombcs(
        &self,
        py: Python<'_>,
        csys: Option<&Bound<'_, PyAny>>,
        shape: IntList,
        r#box: &str,
        chans: &str,
        stokes: &str,
        stokescontrol: &str,
        region: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        let csys_rec = optional_csys(py, csys)?;
        let shape_u = shape_usize(shape)?;
        let reg_text: Option<String>;
        let reg_record: Option<RecordValue>;
        match region {
            None => {
                reg_text = None;
                reg_record = None;
            }
            Some(v) if v.is_none() => {
                reg_text = None;
                reg_record = None;
            }
            Some(v) if v.is_instance_of::<PyString>() => {
                let s = v.extract::<String>()?;
                reg_text = (!s.trim().is_empty()).then_some(s);
                reg_record = None;
            }
            Some(v) if v.is_instance_of::<PyDict>() => {
                let dict = v.cast::<PyDict>()?;
                reg_text = None;
                reg_record = (!dict.is_empty())
                    .then(|| table::casa_record(py, Some(dict)))
                    .transpose()?;
            }
            Some(v) if v.cast::<PyList>().is_ok_and(|l| l.is_empty()) => {
                reg_text = None;
                reg_record = None;
            }
            Some(_) => return Err(PyTypeError::new_err("unsupported region type in frombcs")),
        }
        let rec = py.detach(|| {
            let bcs_region = if let Some(ref text) = reg_text {
                casa_imageanalysis::BcsRegion::Text(text)
            } else if let Some(ref record) = reg_record {
                casa_imageanalysis::BcsRegion::Record(record)
            } else {
                casa_imageanalysis::BcsRegion::None
            };
            let opts = FromBcsOptions {
                box_pixels: r#box,
                chans,
                stokes,
                stokes_control: stokescontrol,
                region: bcs_region,
            };
            self.lock()
                .from_bcs(csys_rec.as_ref(), &shape_u, &opts)
                .map_err(raised)
        })?;
        table::values::record(&rec, Path::new(".")).into_python(py)
    }

    #[pyo3(signature = (filename="", verbose=true, regionname=""), text_signature = "($self, filename='', verbose=True, regionname='')")]
    fn fromfiletorecord(
        &self,
        py: Python<'_>,
        filename: &str,
        #[allow(unused_variables)] verbose: bool,
        regionname: &str,
    ) -> PyResult<Py<PyAny>> {
        let rec = py.detach(|| {
            RegionManager::from_file_to_record(
                Path::new(filename),
                (!regionname.is_empty()).then_some(regionname),
            )
            .map_err(raised)
        })?;
        table::values::record(&rec, Path::new(".")).into_python(py)
    }

    #[pyo3(signature = (tablename="", regionname=None, regionrec=None, asmask=false, verbose=true), text_signature = "($self, tablename='', regionname=[], regionrec={}, asmask=False, verbose=True)")]
    fn fromrecordtotable(
        &self,
        py: Python<'_>,
        tablename: &str,
        regionname: Option<&Bound<'_, PyAny>>,
        regionrec: Option<&Bound<'_, PyDict>>,
        asmask: bool,
        #[allow(unused_variables)] verbose: bool,
    ) -> PyResult<String> {
        let rname = extract_optional_name(regionname)?;
        let rec = table::casa_record(py, regionrec)?;
        py.detach(|| {
            RegionManager::from_record_to_table(Path::new(tablename), &rname, &rec, asmask)
                .map_err(raised)
        })
    }

    #[pyo3(signature = (tablename="", regionname=None, verbose=true), text_signature = "($self, tablename='', regionname=[], verbose=True)")]
    fn fromtabletorecord(
        &self,
        py: Python<'_>,
        tablename: &str,
        regionname: Option<&Bound<'_, PyAny>>,
        #[allow(unused_variables)] verbose: bool,
    ) -> PyResult<Py<PyAny>> {
        let rname = extract_optional_name(regionname)?;
        let rec = py.detach(|| {
            RegionManager::from_table_to_record(Path::new(tablename), &rname)
                .map(|opt| opt.unwrap_or_default())
                .map_err(raised)
        })?;
        table::values::record(&rec, Path::new(".")).into_python(py)
    }

    #[pyo3(signature = (text="", shape=IntList::of(&[1]), csys=None), text_signature = "($self, text='', shape=[1], csys={})")]
    fn fromtext(
        &self,
        py: Python<'_>,
        text: &str,
        shape: IntList,
        csys: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        let csys_rec = optional_csys(py, csys)?;
        let shape_u = shape_usize(shape)?;
        let rec = py.detach(|| {
            self.lock()
                .from_text(text, &shape_u, csys_rec.as_ref())
                .map_err(raised)
        })?;
        table::values::record(&rec, Path::new(".")).into_python(py)
    }

    #[pyo3(signature = (filename="", shape=IntList::of(&[0]), csys=None), text_signature = "($self, filename='', shape=[0], csys={})")]
    fn fromtextfile(
        &self,
        py: Python<'_>,
        filename: &str,
        shape: IntList,
        csys: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        let csys_rec = optional_csys(py, csys)?;
        let shape_u = shape_usize(shape)?;
        let rec = py.detach(|| {
            self.lock()
                .from_text_file(Path::new(filename), &shape_u, csys_rec.as_ref())
                .map_err(raised)
        })?;
        table::values::record(&rec, Path::new(".")).into_python(py)
    }

    #[pyo3(signature = (regions=None, comment=""), text_signature = "($self, regions=[], comment='')")]
    fn intersection(
        &self,
        py: Python<'_>,
        regions: Option<&Bound<'_, PyAny>>,
        comment: &str,
    ) -> PyResult<Py<PyAny>> {
        let regs = extract_region_list(py, regions)?;
        let rec = py.detach(|| RegionManager::intersection(&regs, comment).map_err(raised))?;
        table::values::record(&rec, Path::new(".")).into_python(py)
    }

    #[pyo3(signature = (region=None), text_signature = "($self, region={})")]
    fn ispixelregion(&self, py: Python<'_>, region: Option<&Bound<'_, PyAny>>) -> PyResult<bool> {
        let Some(val) = region else {
            return Ok(false);
        };
        let Ok(dict) = val.cast::<PyDict>() else {
            return Ok(false);
        };
        if dict.is_empty() {
            return Ok(false);
        }
        let rec = table::casa_record(py, Some(dict))?;
        Ok(py.detach(|| RegionManager::is_pixel_region(&rec).unwrap_or(false)))
    }

    #[pyo3(signature = (region=None), text_signature = "($self, region={})")]
    fn isworldregion(&self, py: Python<'_>, region: Option<&Bound<'_, PyAny>>) -> PyResult<bool> {
        let Some(val) = region else {
            return Ok(false);
        };
        let Ok(dict) = val.cast::<PyDict>() else {
            return Ok(false);
        };
        if dict.is_empty() {
            return Ok(false);
        }
        let rec = table::casa_record(py, Some(dict))?;
        Ok(py.detach(|| RegionManager::is_world_region(&rec).unwrap_or(false)))
    }

    #[pyo3(signature = (regions=None, comment=""), text_signature = "($self, regions=[], comment='')")]
    fn makeunion(
        &self,
        py: Python<'_>,
        regions: Option<&Bound<'_, PyAny>>,
        comment: &str,
    ) -> PyResult<Py<PyAny>> {
        let regs = extract_region_list(py, regions)?;
        let rec = py.detach(|| RegionManager::make_union(&regs, comment).map_err(raised))?;
        table::values::record(&rec, Path::new(".")).into_python(py)
    }

    #[pyo3(signature = (tablename=""), text_signature = "($self, tablename='')")]
    fn namesintable(&self, py: Python<'_>, tablename: &str) -> PyResult<Vec<String>> {
        py.detach(|| RegionManager::names_in_table(Path::new(tablename)).map_err(raised))
    }

    #[pyo3(signature = (specification="", shape=IntList::of(&[0])), text_signature = "($self, specification='', shape=[0])")]
    fn selectedchannels(
        &self,
        py: Python<'_>,
        specification: &str,
        shape: IntList,
    ) -> PyResult<Py<PyAny>> {
        let shape_u = shape_usize(shape)?;
        let chans = py.detach(|| {
            self.lock()
                .selected_channels(specification, &shape_u)
                .map_err(raised)
        })?;
        Ok(chans.into_pyarray(py).into_any().unbind())
    }

    #[pyo3(signature = (csys=None), text_signature = "($self, csys={})")]
    fn setcoordinates(&self, py: Python<'_>, csys: Option<&Bound<'_, PyAny>>) -> PyResult<bool> {
        let rec = optional_csys(py, csys)?.ok_or_else(|| {
            raised("setcoordinates requires a non-empty coordinate system record")
        })?;
        py.detach(|| {
            self.lock()
                .set_coordinates(rec)
                .map(|()| true)
                .map_err(raised)
        })
    }

    #[pyo3(signature = (filename="", region=None), text_signature = "($self, filename='', region={})")]
    fn tofile(
        &self,
        py: Python<'_>,
        filename: &str,
        region: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<bool> {
        let rec = table::casa_record(py, region)?;
        py.detach(|| {
            RegionManager::to_file(Path::new(filename), &rec)
                .map(|()| true)
                .map_err(raised)
        })
    }

    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (blc=None, trc=None, pixelaxes=IntList::of(&[-1]), csys=None, absrel=None, comment=""), text_signature = "($self, blc=[], trc=[], pixelaxes=[-1], csys={}, absrel='abs', comment='')")]
    fn wbox(
        &self,
        py: Python<'_>,
        blc: Option<&Bound<'_, PyAny>>,
        trc: Option<&Bound<'_, PyAny>>,
        pixelaxes: IntList,
        csys: Option<&Bound<'_, PyAny>>,
        absrel: Option<&Bound<'_, PyAny>>,
        comment: &str,
    ) -> PyResult<Py<PyAny>> {
        let blc_q = extract_quantity_list(blc)?;
        let trc_q = extract_quantity_list(trc)?;
        let absrels = extract_absrel_list(absrel)?;
        let csys_rec = optional_csys(py, csys)?;
        let rec = py.detach(|| {
            self.lock()
                .wbox(
                    &blc_q,
                    &trc_q,
                    &pixelaxes.0,
                    csys_rec.as_ref(),
                    &absrels,
                    comment,
                )
                .map_err(raised)
        })?;
        table::values::record(&rec, Path::new(".")).into_python(py)
    }

    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (x=None, y=None, pixelaxes=IntList::of(&[-1]), csys=None, absrel="abs", comment=""), text_signature = "($self, x=[], y=[], pixelaxes=[-1], csys={}, absrel='abs', comment='')")]
    fn wpolygon(
        &self,
        py: Python<'_>,
        x: Option<&Bound<'_, PyAny>>,
        y: Option<&Bound<'_, PyAny>>,
        pixelaxes: IntList,
        csys: Option<&Bound<'_, PyAny>>,
        absrel: &str,
        comment: &str,
    ) -> PyResult<Py<PyAny>> {
        let x_q = extract_quantity_list(x)?;
        let y_q = extract_quantity_list(y)?;
        let csys_rec = optional_csys(py, csys)?;
        let rec = py.detach(|| {
            self.lock()
                .wpolygon(&x_q, &y_q, &pixelaxes.0, csys_rec.as_ref(), absrel, comment)
                .map_err(raised)
        })?;
        table::values::record(&rec, Path::new(".")).into_python(py)
    }
}
