// SPDX-License-Identifier: LGPL-3.0-or-later
//! Spectral index and higher-order spectral polynomial fitting task (`spxfit`).

use std::path::{Path, PathBuf};
use std::time::SystemTime;

use casa_core::{ArrayD, RecordValue};
use casa_images::ImageError;

use crate::analysis::imsubimage::{
    ProfileDivisor, ProfileEstimates, ProfileOutputNames, ProfilePeaks,
};
use crate::spatial::common::{
    TaskRegion, append_prefix_task_history, append_task_history, parse_quantity, tool_error,
};
use crate::tool::AttachedImage;
use crate::tool::concatenate::build_paged_concat;
use crate::tool::concatenate::virtual_image::VirtualConcatOptions;
use crate::tool::ops_fit::{FitProfileRequest, ProfileSigmaInput, fit_profile};

use super::specfit::ProfileSigmaSource;

/// Divisor normalization argument for `spxfit`.
#[derive(Debug, Clone, Default)]
pub enum SpxDivisor {
    /// Automatic midpoint/pivot divisor.
    #[default]
    Automatic,
    /// Numeric value in axis native units.
    Number(f64),
    /// Physical quantity string convertible to the fit axis units.
    Quantity(String),
}

/// Parameters for the CASA `spxfit` task.
#[derive(Debug, Clone)]
pub struct SpxfitRequest {
    /// One or more input image paths (concatenated along `axis` when len > 1).
    pub imagenames: Vec<PathBuf>,
    /// Rectangular pixel box string.
    pub box_selection: String,
    /// Optional region specification.
    pub region: TaskRegion,
    /// Channel selection string.
    pub chans: String,
    /// Stokes selection string.
    pub stokes: String,
    /// Profile pixel axis (`< 0` chooses spectral axis).
    pub axis: i64,
    /// LEL mask expression.
    pub mask: String,
    /// Minimum unmasked pixels required per profile.
    pub minpts: i64,
    /// Fit every spatial profile (`true`) vs spatial average (`false`).
    pub multifit: bool,
    /// Spectral law (`"plp"` or `"ltp"`).
    pub spxtype: String,
    /// Initial spectral polynomial guesses.
    pub spxest: Vec<f64>,
    /// Fixed-parameter booleans corresponding to `spxest`.
    pub spxfix: Vec<bool>,
    /// Frequency divisor normalization.
    pub div: SpxDivisor,
    /// Output image base path for fitted solution coefficients.
    pub spxsol: String,
    /// Output image base path for fitted coefficient errors.
    pub spxerr: String,
    /// Output model image path (`""` omits).
    pub model: String,
    /// Output residual image path (`""` omits).
    pub residual: String,
    /// Return fitted results dictionary.
    pub wantreturn: bool,
    /// Stretch compatible mask axes.
    pub stretch: bool,
    /// Log fit results to logger.
    pub logresults: bool,
    /// Text logfile path (`""` omits).
    pub logfile: String,
    /// Append to `logfile`.
    pub append: bool,
    /// Optional per-channel sigma weights (scalar values or 1+ image paths).
    pub sigma: ProfileSigmaSource,
    /// Output normalized sigma image path (`""` omits).
    pub outsigma: String,
}

impl Default for SpxfitRequest {
    fn default() -> Self {
        Self {
            imagenames: Vec::new(),
            box_selection: String::new(),
            region: TaskRegion::None,
            chans: String::new(),
            stokes: String::new(),
            axis: -1,
            mask: String::new(),
            minpts: 1,
            multifit: false,
            spxtype: "plp".into(),
            spxest: Vec::new(),
            spxfix: Vec::new(),
            div: SpxDivisor::Automatic,
            spxsol: String::new(),
            spxerr: String::new(),
            model: String::new(),
            residual: String::new(),
            wantreturn: true,
            stretch: false,
            logresults: true,
            logfile: String::new(),
            append: true,
            sigma: ProfileSigmaSource::None,
            outsigma: String::new(),
        }
    }
}

/// Fit power-log or log-transformed spectral index models across one or more images (`spxfit`).
///
/// # Errors
/// Returns an error if input images cannot be opened/concatenated or fitting fails.
pub fn spxfit(request: &SpxfitRequest) -> Result<Option<RecordValue>, ImageError> {
    if request.imagenames.is_empty() || request.imagenames.iter().any(|p| p.as_os_str().is_empty())
    {
        return Err(ImageError::CasaSelection(
            "imagename must specify at least one image".into(),
        ));
    }
    let started_at = SystemTime::now();

    let attached = if request.imagenames.len() == 1 {
        AttachedImage::open(&request.imagenames[0]).map_err(tool_error)?
    } else {
        let mut logs = Vec::new();
        let concat_opts = VirtualConcatOptions {
            axis: request.axis,
            relax: true,
            tempclose: false,
            reorder: false,
        };
        let handle = build_paged_concat(&request.imagenames, "", &concat_opts, None, &mut logs)
            .map_err(tool_error)?;
        AttachedImage::temporary(handle)
    };

    let sigma_concat_values: Option<ArrayD<f32>>;
    let sigma_single_path: Option<String>;
    let sigma_input = match &request.sigma {
        ProfileSigmaSource::None => ProfileSigmaInput::None,
        ProfileSigmaSource::Values(vals) => ProfileSigmaInput::Values(vals),
        ProfileSigmaSource::Paths(paths) if paths.is_empty() => ProfileSigmaInput::None,
        ProfileSigmaSource::Paths(paths) if paths.len() == 1 => {
            let p = paths[0].to_string_lossy().into_owned();
            if p.is_empty() {
                ProfileSigmaInput::None
            } else {
                sigma_single_path = Some(p);
                ProfileSigmaInput::Path(sigma_single_path.as_deref().expect("stored path"))
            }
        }
        ProfileSigmaSource::Paths(paths) => {
            let mut logs = Vec::new();
            let concat_opts = VirtualConcatOptions {
                axis: request.axis,
                relax: true,
                tempclose: false,
                reorder: false,
            };
            let handle =
                build_paged_concat(paths, "", &concat_opts, None, &mut logs).map_err(tool_error)?;
            let temp = AttachedImage::temporary(handle);
            let mut locked = temp.lock();
            temp.require_pixel_read_lock(&mut locked)
                .map_err(tool_error)?;
            let crate::tool::ImageHandle::Float(storage) = &*locked else {
                return Err(ImageError::CasaSelection(
                    "sigma image must have Float pixel values".into(),
                ));
            };
            let arr = storage.with_float_view(|view| view.get().map_err(ImageError::from))?;
            sigma_concat_values = Some(arr);
            ProfileSigmaInput::Values(sigma_concat_values.as_ref().expect("stored values"))
        }
    };

    let divisor = match &request.div {
        SpxDivisor::Automatic => ProfileDivisor::Automatic,
        SpxDivisor::Number(v) => ProfileDivisor::Number(*v),
        SpxDivisor::Quantity(text) if text.trim().is_empty() => ProfileDivisor::Automatic,
        SpxDivisor::Quantity(text) => ProfileDivisor::Quantity(parse_quantity(text, "")?),
    };
    let region_hist = request.region.history_repr();
    let fit_req = FitProfileRequest {
        selection: [&request.box_selection, &request.chans, &request.stokes],
        region: request.region.as_subimage_region(),
        mask: &request.mask,
        axis: request.axis,
        ngauss: 0,
        poly: -1,
        min_points: request.minpts,
        estimates_file: "",
        multifit: request.multifit,
        stretch: request.stretch,
        estimates: ProfileEstimates {
            singlets: ProfilePeaks::default(),
            functions: &[],
            multiplets: ProfilePeaks::default(),
            multiplet_sizes: &[],
            multiplet_ties: [&[], &[], &[]],
            spectral_kind: &request.spxtype,
            spectral_values: &request.spxest,
            spectral_fixed: &request.spxfix,
        },
        good_ranges: [None, None, None],
        planes: &[],
        divisor,
        sigma: sigma_input,
        outputs: ProfileOutputNames {
            spectra: [&request.model, &request.residual],
            lines: [""; 8],
            coefficients: [&request.spxsol, &request.spxerr],
            sigma: &request.outsigma,
        },
        logfile: &request.logfile,
        append: request.append,
        log_details: request.logresults,
        region_history: &region_hist,
        record_history: false,
    };

    let (record, _logs) = fit_profile(&attached, fit_req, &|_| false).map_err(tool_error)?;
    drop(attached);

    let names: Vec<String> = request
        .imagenames
        .iter()
        .map(|p| p.display().to_string())
        .collect();
    let call = format!(
        "spxfit(imagename={names:?}, box={:?}, region={}, chans={:?}, stokes={:?}, axis={}, multifit={}, spxtype={:?})",
        request.box_selection,
        region_hist,
        request.chans,
        request.stokes,
        request.axis,
        request.multifit,
        request.spxtype,
    );
    for out in [&request.model, &request.residual, &request.outsigma] {
        if !out.trim().is_empty() {
            append_task_history(Path::new(out.trim()), "spxfit", &call)?;
        }
    }
    for prefix in [&request.spxsol, &request.spxerr] {
        append_prefix_task_history(prefix, started_at, "spxfit", &call)?;
    }

    Ok(request.wantreturn.then_some(record))
}

#[cfg(test)]
mod tests {
    use super::*;
    use casa_coordinates::{
        CoordinateSystem, DirectionCoordinate, Projection, ProjectionType, SpectralCoordinate,
    };
    use casa_core::measures::direction::DirectionRef;
    use casa_core::measures::frequency::FrequencyRef;
    use casa_core::{ArrayValue, Value};
    use casa_images::PagedImage;
    use ndarray::{ArrayD, IxDyn, ShapeBuilder};

    #[test]
    fn spxfit_fits_power_log_poly_across_spectral_axis() {
        let dir = tempfile::tempdir().unwrap();
        let im_path = dir.path().join("spx.im");
        let sol_prefix = dir.path().join("sol");
        let mut coords = CoordinateSystem::new();
        coords.add_coordinate(DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::new(ProjectionType::SIN),
            [0.0, 0.0],
            [-1e-4, 1e-4],
            [1.0, 1.0],
        ));
        coords.add_coordinate(SpectralCoordinate::new(
            FrequencyRef::LSRK,
            1.0e9,
            1.0e8,
            0.0,
            1.42e9,
        ));
        let mut img = PagedImage::<f32>::create(vec![2, 2, 6], coords, &im_path).unwrap();
        let data = ArrayD::from_shape_fn(IxDyn(&[2, 2, 6]).f(), |idx| {
            let freq = 1.0e9 + idx[2] as f64 * 1.0e8;
            (0.5 * (freq / 1.0e9).powf(1.5)) as f32
        });
        img.put_slice(&data, &[0, 0, 0]).unwrap();
        img.set_units("Jy").unwrap();
        img.save().unwrap();

        let rec = spxfit(&SpxfitRequest {
            imagenames: vec![im_path],
            spxtype: "plp".into(),
            spxest: vec![0.4, 1.0],
            div: SpxDivisor::Number(1.0e9),
            multifit: true,
            spxsol: sol_prefix.to_string_lossy().into_owned(),
            ..Default::default()
        })
        .unwrap()
        .expect("wantreturn=true");
        let Some(Value::Record(plp)) = rec.get("plp") else {
            panic!("missing plp record");
        };
        let Some(Value::Array(ArrayValue::Float64(sols))) = plp.get("solution") else {
            panic!("missing solution");
        };
        assert!((sols[[0, 0, 0, 0]] - 0.5).abs() < 1e-4);
        assert!((sols[[0, 0, 0, 1]] - 1.5).abs() < 1e-4);
        let sol0 = PathBuf::from(format!("{}_0", sol_prefix.display()));
        assert!(sol0.exists());
        let hist = casa_images::image_history_entries(&sol0).unwrap();
        assert!(hist[hist.len() - 2].message.contains("version"));
        assert!(hist[hist.len() - 1].message.contains("spxfit"));
    }

    #[test]
    fn spxfit_two_channel_ltp_and_overwrite_and_masked_grid() {
        let dir = tempfile::tempdir().unwrap();
        let make_coords = || {
            let mut coords = CoordinateSystem::new();
            coords.add_coordinate(DirectionCoordinate::new(
                DirectionRef::J2000,
                Projection::new(ProjectionType::SIN),
                [0.0, 0.0],
                [-1e-4, 1e-4],
                [1.0, 1.0],
            ));
            coords.add_coordinate(SpectralCoordinate::new(
                FrequencyRef::LSRK,
                1.0e9,
                2.0e8,
                0.0,
                1.42e9,
            ));
            coords
        };

        // 1. Two-channel exact-determined ltp fit + overwrite existing spxsol/spxerr
        let im2 = dir.path().join("two_chan.im");
        let sol2 = dir.path().join("sol2.im");
        let err2 = dir.path().join("err2.im");
        let mut img2 = PagedImage::<f32>::create(vec![2, 2, 2], make_coords(), &im2).unwrap();
        let data2 = ArrayD::from_shape_fn(IxDyn(&[2, 2, 2]).f(), |idx| {
            let freq = 1.0e9 + idx[2] as f64 * 2.0e8;
            (0.5 * (freq / 1.0e9).powf(-1.5)) as f32
        });
        img2.put_slice(&data2, &[0, 0, 0]).unwrap();
        img2.set_units("Jy").unwrap();
        img2.save().unwrap();
        drop(img2);

        for _ in 0..2 {
            let rec = spxfit(&SpxfitRequest {
                imagenames: vec![im2.clone()],
                spxtype: "ltp".into(),
                spxest: vec![0.5_f64.ln(), -1.0],
                div: SpxDivisor::Number(1.0e9),
                multifit: true,
                spxsol: sol2.to_string_lossy().into_owned(),
                spxerr: err2.to_string_lossy().into_owned(),
                ..Default::default()
            })
            .unwrap()
            .expect("wantreturn=true");
            let Some(Value::Record(ltp)) = rec.get("ltp") else {
                panic!("missing ltp record");
            };
            let Some(Value::Array(ArrayValue::Float64(sols))) = ltp.get("solution") else {
                panic!("missing ltp solution");
            };
            assert!((sols[[0, 0, 0, 0]] - 0.5_f64.ln()).abs() < 1e-6);
            assert!((sols[[0, 0, 0, 1]] + 1.5).abs() < 1e-6);
        }
        assert!(dir.path().join("sol2.im_0").exists());
        assert!(dir.path().join("err2.im_1").exists());

        // 2. Masked 4x4x3 grid with 1-channel, 2-channel, and 3-channel fits + buffered model/residual + CASA logfile
        let im_m = dir.path().join("masked_grid.im");
        let mut img_m = PagedImage::<f32>::create(vec![4, 4, 3], make_coords(), &im_m).unwrap();
        let data_m = ArrayD::from_shape_fn(IxDyn(&[4, 4, 3]).f(), |idx| {
            let freq = 1.0e9 + idx[2] as f64 * 2.0e8;
            (0.4 * (freq / 1.0e9).powf(-2.0)) as f32
        });
        let mask_m = ArrayD::from_shape_fn(IxDyn(&[4, 4, 3]).f(), |idx| {
            if idx[0] == 1 && idx[1] == 1 {
                idx[2] == 0 // 1-channel underdetermined fit
            } else if idx[0] == 2 && idx[1] == 2 {
                idx[2] != 1 // 2-channel exact fit
            } else {
                idx[0] == 3 && idx[1] == 3 // 3-channel overdetermined fit
            }
        });
        img_m.put_slice(&data_m, &[0, 0, 0]).unwrap();
        img_m.put_mask("spxmask", &mask_m).unwrap();
        img_m.set_default_mask("spxmask").unwrap();
        img_m.set_units("Jy").unwrap();
        img_m.save().unwrap();
        drop(img_m);

        let sol_m = dir.path().join("grid_sol");
        let mod_m = dir.path().join("grid_model.im");
        let res_m = dir.path().join("grid_resid.im");
        let log_m = dir.path().join("spxfit.log");
        let rec_m = spxfit(&SpxfitRequest {
            imagenames: vec![im_m],
            spxtype: "plp".into(),
            spxest: vec![0.5, 0.0],
            multifit: true,
            spxsol: sol_m.to_string_lossy().into_owned(),
            model: mod_m.to_string_lossy().into_owned(),
            residual: res_m.to_string_lossy().into_owned(),
            logfile: log_m.to_string_lossy().into_owned(),
            logresults: false,
            ..Default::default()
        })
        .unwrap()
        .expect("wantreturn=true");
        let Some(Value::Array(ArrayValue::Bool(conv))) = rec_m.get("converged") else {
            panic!("missing converged");
        };
        assert_eq!(conv.iter().filter(|&&v| v).count(), 3);
        let mod_img = PagedImage::<f32>::open(&mod_m).unwrap().get().unwrap();
        assert!((mod_img[[3, 3, 2]] - data_m[[3, 3, 2]]).abs() < 1e-5);
        let log_txt = std::fs::read_to_string(&log_m).unwrap();
        assert!(log_txt.contains("****** Fit performed at "));
        assert!(log_txt.contains("Input parameters ---"));
        assert!(log_txt.contains("Fit   :"));
        assert!(log_txt.contains("Type         : POWER LOGARITHMIC POLYNOMIAL"));
        assert!(log_txt.contains("Function     : c0*(x/D)**(c1)"));
        assert!(log_txt.contains("D            : 1e+09Hz"));
        assert!(log_txt.contains(" +/- "));
    }
}
