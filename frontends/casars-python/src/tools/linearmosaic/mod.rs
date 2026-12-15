// SPDX-License-Identifier: LGPL-3.0-or-later
//! CASA's `linearmosaic` tool (`lm`) over [`LinearMosaicTool`].

pub(crate) mod surface;

use std::path::PathBuf;
use std::sync::{Mutex, PoisonError};

use casa_core::measures::direction::{DirectionRef, MDirection};
use casa_core::quanta::Quantity;
use casa_imageanalysis::linear_mosaic::{
    cell_quantity_radians, parse_direction_record, parse_direction_string,
};
use casa_imageanalysis::{ImageWeightType, LinearMosaicTool, LinearMosaicType, WeightType};
use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;
use pyo3::types::PyDict;

use crate::convert::{StringList, Variant, quantity};
use crate::tools::table;

/// CASA's `linearmosaic` tool.
#[pyclass(name = "linearmosaic", module = "casars.tools", frozen)]
#[derive(Default)]
pub(crate) struct PyLinearMosaic {
    inner: Mutex<LinearMosaicTool>,
}

impl PyLinearMosaic {
    fn lock(&self) -> std::sync::MutexGuard<'_, LinearMosaicTool> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

fn raised(err: impl std::fmt::Display) -> PyErr {
    PyRuntimeError::new_err(err.to_string())
}

fn parse_cell_arg(val: Option<&Bound<'_, PyAny>>) -> PyResult<Option<f64>> {
    let Some(v) = val else {
        return Ok(None);
    };
    if v.is_none() {
        return Ok(None);
    }
    let var = v.extract::<Variant>()?;
    if var.is_empty_sequence() || matches!(&var, Variant::Text(t) if t.trim().is_empty()) {
        return Ok(None);
    }
    let q = match &var {
        Variant::Number(n) => Quantity::new(*n, "arcsec").map_err(raised)?,
        _ => quantity(&var)?,
    };
    cell_quantity_radians(&q).map(Some).map_err(raised)
}

fn parse_center_arg(py: Python<'_>, val: Option<&Bound<'_, PyAny>>) -> PyResult<MDirection> {
    let Some(v) = val else {
        return Ok(MDirection::from_angles(0.0, 0.0, DirectionRef::J2000));
    };
    if v.is_none() {
        return Ok(MDirection::from_angles(0.0, 0.0, DirectionRef::J2000));
    }
    if let Ok(dict) = v.cast::<PyDict>() {
        if dict.is_empty() {
            return Ok(MDirection::from_angles(0.0, 0.0, DirectionRef::J2000));
        }
        let rec = table::casa_record(py, Some(dict))?;
        return parse_direction_record(&rec).map_err(raised);
    }
    let var = v.extract::<Variant>()?;
    match &var {
        Variant::Empty => Ok(MDirection::from_angles(0.0, 0.0, DirectionRef::J2000)),
        Variant::Text(text) if text.trim().is_empty() => {
            Ok(MDirection::from_angles(0.0, 0.0, DirectionRef::J2000))
        }
        Variant::Text(text) => parse_direction_string(text).map_err(raised),
        Variant::Texts(texts) => parse_direction_string(&texts.join(" ")).map_err(raised),
        _ => Err(raised("unsupported imagecenter argument for linearmosaic")),
    }
}

#[pymethods]
impl PyLinearMosaic {
    #[new]
    fn new() -> Self {
        Self::default()
    }

    #[allow(clippy::too_many_arguments)]
    #[pyo3(signature = (nx=128, ny=-1, cellx=None, celly=None, imagecenter=None, outputimage="", outputweight=""), text_signature = "($self, nx=128, ny=-1, cellx=[], celly=[], imagecenter=[], outputimage='', outputweight='')")]
    fn defineoutputimage(
        &self,
        py: Python<'_>,
        nx: i64,
        ny: i64,
        cellx: Option<&Bound<'_, PyAny>>,
        celly: Option<&Bound<'_, PyAny>>,
        imagecenter: Option<&Bound<'_, PyAny>>,
        outputimage: &str,
        outputweight: &str,
    ) -> PyResult<bool> {
        let nx_usize = usize::try_from(nx).map_err(|_| raised("nx must be positive"))?;
        let ny_opt = if ny < 0 {
            None
        } else {
            Some(usize::try_from(ny).map_err(|_| raised("ny must be positive"))?)
        };
        let cell_x = parse_cell_arg(cellx)?.unwrap_or_else(|| (1.0_f64 / 3600.0).to_radians());
        let cell_y = parse_cell_arg(celly)?;
        let center = parse_center_arg(py, imagecenter)?;
        let out_im = PathBuf::from(outputimage);
        let out_wt = (!outputweight.trim().is_empty()).then(|| PathBuf::from(outputweight));
        py.detach(|| {
            self.lock()
                .define_output_image(nx_usize, ny_opt, cell_x, cell_y, center, out_im, out_wt)
                .map(|()| true)
                .map_err(raised)
        })
    }

    #[pyo3(signature = (images=None, weightimages=None, imageweighttype=1, weighttype=1), text_signature = "($self, images=[], weightimages=[], imageweighttype=1, weighttype=1)")]
    fn makemosaic(
        &self,
        py: Python<'_>,
        images: Option<StringList>,
        weightimages: Option<StringList>,
        imageweighttype: i64,
        weighttype: i64,
    ) -> PyResult<bool> {
        let ims: Vec<PathBuf> = images
            .map_or_else(Vec::new, |l| l.0)
            .into_iter()
            .filter(|s| !s.is_empty())
            .map(PathBuf::from)
            .collect();
        let wts: Vec<PathBuf> = weightimages
            .map_or_else(Vec::new, |l| l.0)
            .into_iter()
            .filter(|s| !s.is_empty())
            .map(PathBuf::from)
            .collect();
        let iwt = ImageWeightType::try_from(imageweighttype).map_err(raised)?;
        let wt = WeightType::try_from(weighttype).map_err(raised)?;
        py.detach(|| {
            self.lock()
                .make_mosaic(&ims, &wts, iwt, wt)
                .map(|()| true)
                .map_err(raised)
        })
    }

    #[pyo3(signature = (outputimage="", fracpeak=0.1), text_signature = "($self, outputimage='', fracpeak=0.1)")]
    fn saultweightimage(&self, py: Python<'_>, outputimage: &str, fracpeak: f64) -> PyResult<bool> {
        let out = PathBuf::from(outputimage);
        py.detach(|| {
            self.lock()
                .sault_weight_image(&out, fracpeak)
                .map(|()| true)
                .map_err(raised)
        })
    }

    #[pyo3(signature = (linmostype="optimal"), text_signature = "($self, linmostype='optimal')")]
    fn setlinmostype(&self, py: Python<'_>, linmostype: &str) -> PyResult<bool> {
        let kind = LinearMosaicType::parse(linmostype).map_err(raised)?;
        py.detach(|| {
            self.lock().set_linmos_type(kind);
            Ok(true)
        })
    }

    #[pyo3(signature = (outputimage="", outputweight="", imageweighttype=1, weighttype=1), text_signature = "($self, outputimage='', outputweight='', imageweighttype=1, weighttype=1)")]
    fn setoutputimage(
        &self,
        py: Python<'_>,
        outputimage: &str,
        outputweight: &str,
        imageweighttype: i64,
        weighttype: i64,
    ) -> PyResult<bool> {
        let out_im = PathBuf::from(outputimage);
        let out_wt = (!outputweight.trim().is_empty()).then(|| PathBuf::from(outputweight));
        let iwt = ImageWeightType::try_from(imageweighttype).map_err(raised)?;
        let wt = WeightType::try_from(weighttype).map_err(raised)?;
        py.detach(|| {
            self.lock()
                .set_output_image(out_im, out_wt, iwt, wt)
                .map(|()| true)
                .map_err(raised)
        })
    }
}
