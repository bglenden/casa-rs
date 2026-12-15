// SPDX-License-Identifier: LGPL-3.0-or-later
//! Two-dimensional Gaussian sky-component fitting task (`imfit`).

use std::path::{Path, PathBuf};

use casa_core::RecordValue;
use casa_core::quanta::Quantity;
use casa_images::ImageError;

use crate::analysis::imsubimage::ComponentFitQuantity;
use crate::tool::AttachedImage;
use crate::tool::ops_fit::{FitComponentsHistory, FitComponentsRequest, fit_components_for_task};

use super::common::{TaskRegion, append_task_history, nonempty, tool_error};

/// Numeric or physical quantity parameter for `imfit` (`rms`, `noisefwhm`).
#[derive(Debug, Clone, Default)]
pub enum ImfitQuantity {
    /// Omitted / automatic.
    #[default]
    None,
    /// Numeric value in image units or pixels.
    Numeric(f64),
    /// Physical quantity string or value.
    Quantity(Quantity),
}

impl ImfitQuantity {
    fn as_fit_quantity(&self) -> Option<ComponentFitQuantity<'_>> {
        match self {
            Self::None => None,
            Self::Numeric(v) => Some(ComponentFitQuantity::Numeric(*v)),
            Self::Quantity(q) => Some(ComponentFitQuantity::Quantity(q)),
        }
    }

    fn history_repr(&self) -> String {
        match self {
            Self::None => "''".into(),
            Self::Numeric(v) => format!("{v}"),
            Self::Quantity(q) => format!("\"{} {}\"", q.value(), q.unit().name()),
        }
    }
}

/// Parameters for the CASA `imfit` task.
#[derive(Debug, Clone, Default)]
pub struct ImfitRequest {
    /// Input image path.
    pub imagename: PathBuf,
    /// Direction pixel box (`"x0,y0,x1,y1"`).
    pub box_selection: String,
    /// Optional region specification.
    pub region: TaskRegion,
    /// Channel range string.
    pub chans: String,
    /// Stokes selection string.
    pub stokes: String,
    /// Boolean LEL mask expression.
    pub mask: String,
    /// Include pixel value range (`[lo, hi]`, or `[-1.0]` for none).
    pub includepix: Vec<f64>,
    /// Exclude pixel value range (`[lo, hi]`, or `[-1.0]` for none).
    pub excludepix: Vec<f64>,
    /// Residual output image path (`""` omits).
    pub residual: String,
    /// Model output image path (`""` omits).
    pub model: String,
    /// Initial estimates file path (`""` omits).
    pub estimates: String,
    /// Logfile output path (`""` omits).
    pub logfile: String,
    /// Append to `logfile` rather than overwriting.
    pub append: bool,
    /// Updated estimates output path (`""` omits).
    pub newestimates: String,
    /// Output component list table path (`""` omits).
    pub complist: String,
    /// Overwrite existing `complist`.
    pub overwrite: bool,
    /// Fit a constant zero-level offset (`dooff`).
    pub dooff: bool,
    /// Initial zero-level offset value (`offset`).
    pub offset: f64,
    /// Hold `offset` fixed during fit (`fixoffset`).
    pub fixoffset: bool,
    /// Stretch compatible mask axes.
    pub stretch: bool,
    /// Explicit RMS noise for error estimation.
    pub rms: ImfitQuantity,
    /// Noise correlation FWHM for error estimation.
    pub noise_fwhm: ImfitQuantity,
    /// Optional text summary file path (`""` omits).
    pub summary: String,
}

/// Fit 2D Gaussian components on selected image planes (`imfit`).
///
/// # Errors
/// Returns an error if the image cannot be opened or component fitting fails.
pub fn imfit(request: &ImfitRequest) -> Result<RecordValue, ImageError> {
    if request.imagename.as_os_str().is_empty() {
        return Err(ImageError::CasaSelection(
            "imagename must be specified".into(),
        ));
    }
    let attached = AttachedImage::open(&request.imagename).map_err(tool_error)?;
    let region_history = request.region.history_repr();
    let chans_history = if request.chans.is_empty() {
        "''".into()
    } else {
        format!("{:?}", request.chans)
    };
    let rms_history = request.rms.history_repr();
    let noise_history = request.noise_fwhm.history_repr();

    let fit_req = FitComponentsRequest {
        box_selection: nonempty(&request.box_selection),
        region: request.region.as_subimage_region(),
        chans: nonempty(&request.chans),
        stokes: nonempty(&request.stokes),
        mask: nonempty(&request.mask),
        stretch: request.stretch,
        includepix: if request.includepix.is_empty() {
            &[-1.0]
        } else {
            &request.includepix
        },
        excludepix: if request.excludepix.is_empty() {
            &[-1.0]
        } else {
            &request.excludepix
        },
        residual: &request.residual,
        model: &request.model,
        estimates: nonempty(&request.estimates).map(Path::new),
        logfile: &request.logfile,
        append: request.append,
        newestimates: &request.newestimates,
        complist: &request.complist,
        summary: &request.summary,
        overwrite: request.overwrite,
        fit_zero_level: request.dooff,
        zero_level: (request.offset, request.fixoffset),
        rms: request.rms.as_fit_quantity(),
        noise_fwhm: request.noise_fwhm.as_fit_quantity(),
        history: FitComponentsHistory {
            region: &region_history,
            channels: &chans_history,
            rms: &rms_history,
            noise_fwhm: &noise_history,
        },
        record_history: false,
    };

    let record = fit_components_for_task(attached, fit_req, &|_| false).map_err(tool_error)?;

    let call = format!(
        "imfit(imagename={:?}, box={:?}, region={}, chans={:?}, stokes={:?}, model={:?}, residual={:?})",
        request.imagename.display().to_string(),
        request.box_selection,
        region_history,
        request.chans,
        request.stokes,
        request.model,
        request.residual,
    );
    for out in [&request.model, &request.residual] {
        if !out.trim().is_empty() {
            append_task_history(Path::new(out.trim()), "imfit", &call)?;
        }
    }
    Ok(record)
}

#[cfg(test)]
mod tests {
    use super::*;
    use casa_coordinates::{CoordinateSystem, DirectionCoordinate, Projection, ProjectionType};
    use casa_core::measures::direction::DirectionRef;
    use casa_images::PagedImage;
    use ndarray::{ArrayD, IxDyn, ShapeBuilder};

    #[test]
    fn imfit_fits_single_gaussian_and_writes_model_history() {
        let dir = tempfile::tempdir().unwrap();
        let im_path = dir.path().join("gauss.im");
        let model_path = dir.path().join("model.im");
        let resid_path = dir.path().join("resid.im");
        let mut coords = CoordinateSystem::new();
        let arcsec = std::f64::consts::PI / 648_000.0;
        coords.add_coordinate(DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::new(ProjectionType::SIN),
            [0.0, 0.0],
            [-arcsec, arcsec],
            [16.0, 16.0],
        ));
        let mut img = PagedImage::<f32>::create(vec![32, 32], coords, &im_path).unwrap();
        let sigma = 3.0_f64;
        let data = ArrayD::from_shape_fn(IxDyn(&[32, 32]).f(), |idx| {
            let dx = idx[0] as f64 - 16.0;
            let dy = idx[1] as f64 - 16.0;
            (5.0 * (-(dx * dx + dy * dy) / (2.0 * sigma * sigma)).exp()) as f32
        });
        img.put_slice(&data, &[0, 0]).unwrap();
        img.set_units("Jy/pixel").unwrap();
        img.save().unwrap();

        let record = imfit(&ImfitRequest {
            imagename: im_path,
            model: model_path.to_string_lossy().into_owned(),
            residual: resid_path.to_string_lossy().into_owned(),
            overwrite: true,
            ..Default::default()
        })
        .unwrap();
        assert!(record.get("converged").is_some());
        let hist = casa_images::image_history_entries(&model_path).unwrap();
        assert!(hist.len() >= 2);
        assert!(hist[hist.len() - 2].message.contains("version"));
        assert!(hist[hist.len() - 1].message.contains("imfit"));
    }

    #[test]
    fn imfit_overwrites_imagename_when_model_matches_input() {
        let dir = tempfile::tempdir().unwrap();
        let im_path = dir.path().join("gauss.im");
        let mut coords = CoordinateSystem::new();
        let arcsec = std::f64::consts::PI / 648_000.0;
        coords.add_coordinate(DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::new(ProjectionType::SIN),
            [0.0, 0.0],
            [-arcsec, arcsec],
            [12.0, 12.0],
        ));
        let mut img = PagedImage::<f32>::create(vec![25, 25], coords, &im_path).unwrap();
        let data = ArrayD::from_shape_fn(IxDyn(&[25, 25]).f(), |idx| {
            let dx = idx[0] as f64 - 12.0;
            let dy = idx[1] as f64 - 12.0;
            (2.0 * (-(dx * dx + dy * dy) / 8.0).exp()) as f32
        });
        img.put_slice(&data, &[0, 0]).unwrap();
        img.set_units("Jy/pixel").unwrap();
        img.save().unwrap();
        drop(img);

        let logfile = dir.path().join("fit.log");
        let estimates = dir.path().join("new_est.txt");
        let record = imfit(&ImfitRequest {
            imagename: im_path.clone(),
            model: im_path.to_string_lossy().into_owned(),
            logfile: logfile.to_string_lossy().into_owned(),
            newestimates: estimates.to_string_lossy().into_owned(),
            append: false,
            overwrite: true,
            ..Default::default()
        })
        .unwrap();
        assert!(record.get("results").is_some());
        let log_txt = std::fs::read_to_string(&logfile).unwrap();
        assert!(log_txt.contains("****** Fit performed at "));
        let est_txt = std::fs::read_to_string(&estimates).unwrap();
        assert!(est_txt.contains("arcsec"), "{est_txt}");
    }

    #[test]
    fn imfit_noiseless_elliptical_and_nonconvergent_noise() {
        let dir = tempfile::tempdir().unwrap();
        let arcsec = std::f64::consts::PI / 648_000.0;
        let mut coords = CoordinateSystem::new();
        coords.add_coordinate(DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::new(ProjectionType::SIN),
            [0.0, 0.0],
            [arcsec, arcsec],
            [25.0, 25.0],
        ));

        // 1. Noiseless elliptical Gaussian with positive RA increment
        let im_ell = dir.path().join("elliptical.im");
        let mod_ell = dir.path().join("ell_model.im");
        let res_ell = dir.path().join("ell_resid.im");
        let mut img = PagedImage::<f32>::create(vec![51, 51], coords.clone(), &im_ell).unwrap();
        let pa = 60.0_f64.to_radians();
        let (sin_pa, cos_pa) = pa.sin_cos();
        let data = ArrayD::from_shape_fn(IxDyn(&[51, 51]).f(), |idx| {
            let dx = idx[0] as f64 - 25.0;
            let dy = idx[1] as f64 - 25.0;
            let u = (-sin_pa * dx + cos_pa * dy) / 12.0;
            let v = (cos_pa * dx + sin_pa * dy) / 7.5;
            (1000.0 * (-4.0 * std::f64::consts::LN_2 * (u * u + v * v)).exp()) as f32
        });
        img.put_slice(&data, &[0, 0]).unwrap();
        img.set_units("Jy/pixel").unwrap();
        img.save().unwrap();
        drop(img);

        let rec = imfit(&ImfitRequest {
            imagename: im_ell,
            model: mod_ell.to_string_lossy().into_owned(),
            residual: res_ell.to_string_lossy().into_owned(),
            ..Default::default()
        })
        .unwrap();
        assert_eq!(
            rec.get("converged"),
            Some(&casa_core::Value::Array(casa_core::ArrayValue::Bool(
                ArrayD::from_elem(IxDyn(&[1]), true)
            )))
        );
        let resid = PagedImage::<f32>::open(&res_ell).unwrap().get().unwrap();
        let max_resid = resid.iter().map(|v| v.abs()).fold(0.0_f32, f32::max);
        assert!(max_resid < 1e-3, "max residual {max_resid}");

        // 2. Corner ramp + noise patch should fail to converge cleanly
        let im_noise = dir.path().join("nonconv.im");
        let mut img_n = PagedImage::<f32>::create(vec![21, 21], coords, &im_noise).unwrap();
        let mut seed = 0x9e37_79b9_7f4a_7c15_u64;
        let noise_data = ArrayD::from_shape_fn(IxDyn(&[21, 21]).f(), |idx| {
            seed = seed
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            let unit = ((seed >> 33) as f64) / (1_u64 << 31) as f64;
            let ramp = 0.05 * (idx[0] + idx[1]) as f64;
            (ramp + 0.2 * (unit - 0.5)) as f32
        });
        img_n.put_slice(&noise_data, &[0, 0]).unwrap();
        img_n.set_units("Jy/pixel").unwrap();
        img_n.save().unwrap();
        drop(img_n);

        let nc = imfit(&ImfitRequest {
            imagename: im_noise,
            ..Default::default()
        })
        .unwrap();
        assert_eq!(
            nc.get("converged"),
            Some(&casa_core::Value::Array(casa_core::ArrayValue::Bool(
                ArrayD::from_elem(IxDyn(&[1]), false)
            )))
        );
    }
}
