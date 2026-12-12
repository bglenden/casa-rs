// SPDX-License-Identifier: LGPL-3.0-or-later
//! 1D spectral profile fitting task (`specfit`).

use std::path::{Path, PathBuf};
use std::time::SystemTime;

use casa_core::{ArrayD, RecordValue};
use casa_images::ImageError;

use crate::analysis::imsubimage::{
    ProfileDivisor, ProfileEstimates, ProfileOutputNames, ProfilePeaks,
};
use crate::spatial::common::{
    TaskRegion, append_prefix_task_history, append_task_history, tool_error,
};
use crate::tool::AttachedImage;
use crate::tool::ops_fit::{FitProfileRequest, ProfileSigmaInput, fit_profile};

/// Per-channel sigma weights input for `specfit` and `spxfit`.
#[derive(Debug, Clone, Default)]
pub enum ProfileSigmaSource {
    /// Unweighted fit.
    #[default]
    None,
    /// Numeric 1D/N-D sigma array.
    Values(ArrayD<f32>),
    /// Single sigma image path (or multiple paths for `spxfit` concatenation).
    Paths(Vec<PathBuf>),
}

/// Parameters for the CASA `specfit` task.
#[derive(Debug, Clone)]
pub struct SpecfitRequest {
    /// Input image path.
    pub imagename: PathBuf,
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
    /// Number of automatic Gaussian components when `estimates` is empty.
    pub ngauss: i64,
    /// Optional continuum polynomial degree (`< 0` disables).
    pub poly: i64,
    /// Estimates text file path (`""` omits).
    pub estimates: String,
    /// Minimum unmasked pixels required per profile.
    pub minpts: i64,
    /// Fit every spatial profile (`true`) vs spatial average (`false`).
    pub multifit: bool,
    /// Output fitted model image path (`""` omits).
    pub model: String,
    /// Output residual image path (`""` omits).
    pub residual: String,
    /// Base output image path for singlet peak amplitudes.
    pub amp: String,
    /// Base output image path for peak amplitude errors.
    pub amperr: String,
    /// Base output image path for line centers.
    pub center: String,
    /// Base output image path for line center errors.
    pub centererr: String,
    /// Base output image path for FWHM widths.
    pub fwhm: String,
    /// Base output image path for FWHM errors.
    pub fwhmerr: String,
    /// Base output image path for line integrals.
    pub integral: String,
    /// Base output image path for line integral errors.
    pub integralerr: String,
    /// Return fitted results dictionary.
    pub wantreturn: bool,
    /// Stretch compatible mask axes.
    pub stretch: bool,
    /// Log fit results to logger.
    pub logresults: bool,
    /// Singlet initial amplitude guesses.
    pub pampest: Vec<f64>,
    /// Singlet initial center guesses.
    pub pcenterest: Vec<f64>,
    /// Singlet initial FWHM guesses.
    pub pfwhmest: Vec<f64>,
    /// Singlet fixed parameter strings (`"p"`, `"c"`, `"f"` combinations).
    pub pfix: Vec<String>,
    /// Gaussian multiplet component counts.
    pub gmncomps: Vec<i64>,
    /// Multiplet amplitude constraints.
    pub gmampcon: Vec<f64>,
    /// Multiplet center offset constraints.
    pub gmcentercon: Vec<f64>,
    /// Multiplet FWHM ratio constraints.
    pub gmfwhmcon: Vec<f64>,
    /// Multiplet initial amplitude guesses.
    pub gmampest: Vec<f64>,
    /// Multiplet initial center guesses.
    pub gmcenterest: Vec<f64>,
    /// Multiplet initial FWHM guesses.
    pub gmfwhmest: Vec<f64>,
    /// Multiplet fixed parameter strings.
    pub gmfix: Vec<String>,
    /// Text logfile path (`""` omits).
    pub logfile: String,
    /// Append to `logfile` rather than truncating.
    pub append: bool,
    /// Component function kinds (`"gaussian"`, `"lorentzian"`).
    pub pfunc: Vec<String>,
    /// Accepted `[min, max]` amplitude range.
    pub goodamprange: Vec<f64>,
    /// Accepted `[min, max]` center range.
    pub goodcenterrange: Vec<f64>,
    /// Accepted `[min, max]` FWHM range.
    pub goodfwhmrange: Vec<f64>,
    /// Optional per-channel sigma weights.
    pub sigma: ProfileSigmaSource,
    /// Output normalized sigma image path (`""` omits).
    pub outsigma: String,
}

impl Default for SpecfitRequest {
    fn default() -> Self {
        Self {
            imagename: PathBuf::new(),
            box_selection: String::new(),
            region: TaskRegion::None,
            chans: String::new(),
            stokes: String::new(),
            axis: -1,
            mask: String::new(),
            ngauss: 1,
            poly: -1,
            estimates: String::new(),
            minpts: 1,
            multifit: false,
            model: String::new(),
            residual: String::new(),
            amp: String::new(),
            amperr: String::new(),
            center: String::new(),
            centererr: String::new(),
            fwhm: String::new(),
            fwhmerr: String::new(),
            integral: String::new(),
            integralerr: String::new(),
            wantreturn: true,
            stretch: false,
            logresults: true,
            pampest: Vec::new(),
            pcenterest: Vec::new(),
            pfwhmest: Vec::new(),
            pfix: Vec::new(),
            gmncomps: Vec::new(),
            gmampcon: Vec::new(),
            gmcentercon: Vec::new(),
            gmfwhmcon: Vec::new(),
            gmampest: vec![0.0],
            gmcenterest: vec![0.0],
            gmfwhmest: vec![0.0],
            gmfix: Vec::new(),
            logfile: String::new(),
            append: true,
            pfunc: Vec::new(),
            goodamprange: vec![0.0],
            goodcenterrange: vec![0.0],
            goodfwhmrange: vec![0.0],
            sigma: ProfileSigmaSource::None,
            outsigma: String::new(),
        }
    }
}

/// Fit Gaussian/Lorentzian spectral profiles and polynomial continuum (`specfit`).
///
/// # Errors
/// Returns an error if the image cannot be opened, parameter validation fails,
/// or profile fitting fails.
pub fn specfit(request: &SpecfitRequest) -> Result<Option<RecordValue>, ImageError> {
    if request.imagename.as_os_str().is_empty() {
        return Err(ImageError::CasaSelection(
            "imagename must be specified".into(),
        ));
    }
    let started_at = SystemTime::now();
    let attached = AttachedImage::open(&request.imagename).map_err(tool_error)?;
    let pfunc = normalize_string_list(&request.pfunc);
    let pfix = normalize_string_list(&request.pfix);
    let gmfix = normalize_string_list(&request.gmfix);
    let gmncomps = if request.gmncomps == [0] {
        &[][..]
    } else {
        &request.gmncomps
    };
    let good_ranges = [
        parse_good_range("goodamprange", &request.goodamprange)?,
        parse_good_range("goodcenterrange", &request.goodcenterrange)?,
        parse_good_range("goodfwhmrange", &request.goodfwhmrange)?,
    ];
    let sigma_path_str;
    let sigma_input = match &request.sigma {
        ProfileSigmaSource::None => ProfileSigmaInput::None,
        ProfileSigmaSource::Values(vals) => ProfileSigmaInput::Values(vals),
        ProfileSigmaSource::Paths(paths) if paths.is_empty() => ProfileSigmaInput::None,
        ProfileSigmaSource::Paths(paths) => {
            sigma_path_str = paths[0].to_string_lossy().into_owned();
            if sigma_path_str.is_empty() {
                ProfileSigmaInput::None
            } else {
                ProfileSigmaInput::Path(&sigma_path_str)
            }
        }
    };
    let region_hist = request.region.history_repr();
    let fit_req = FitProfileRequest {
        selection: [&request.box_selection, &request.chans, &request.stokes],
        region: request.region.as_subimage_region(),
        mask: &request.mask,
        axis: request.axis,
        ngauss: request.ngauss,
        poly: request.poly,
        min_points: request.minpts,
        estimates_file: &request.estimates,
        multifit: request.multifit,
        stretch: request.stretch,
        estimates: ProfileEstimates {
            singlets: ProfilePeaks {
                amplitudes: &request.pampest,
                centers: &request.pcenterest,
                widths: &request.pfwhmest,
                fixed: pfix,
            },
            functions: pfunc,
            multiplets: ProfilePeaks {
                amplitudes: &request.gmampest,
                centers: &request.gmcenterest,
                widths: &request.gmfwhmest,
                fixed: gmfix,
            },
            multiplet_sizes: gmncomps,
            multiplet_ties: [&request.gmampcon, &request.gmcentercon, &request.gmfwhmcon],
            spectral_kind: "",
            spectral_values: &[],
            spectral_fixed: &[],
        },
        good_ranges,
        planes: &[],
        divisor: ProfileDivisor::Automatic,
        sigma: sigma_input,
        outputs: ProfileOutputNames {
            spectra: [&request.model, &request.residual],
            lines: [
                &request.amp,
                &request.amperr,
                &request.center,
                &request.centererr,
                &request.fwhm,
                &request.fwhmerr,
                &request.integral,
                &request.integralerr,
            ],
            coefficients: ["", ""],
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

    let call = format!(
        "specfit(imagename={:?}, box={:?}, region={}, chans={:?}, stokes={:?}, axis={}, ngauss={}, poly={}, multifit={})",
        request.imagename.display().to_string(),
        request.box_selection,
        region_hist,
        request.chans,
        request.stokes,
        request.axis,
        request.ngauss,
        request.poly,
        request.multifit,
    );
    for out in [&request.model, &request.residual, &request.outsigma] {
        if !out.trim().is_empty() {
            append_task_history(Path::new(out.trim()), "specfit", &call)?;
        }
    }
    for prefix in [
        &request.amp,
        &request.amperr,
        &request.center,
        &request.centererr,
        &request.fwhm,
        &request.fwhmerr,
        &request.integral,
        &request.integralerr,
    ] {
        append_prefix_task_history(prefix, started_at, "specfit", &call)?;
    }

    Ok(request.wantreturn.then_some(record))
}

pub(crate) fn normalize_string_list(values: &[String]) -> &[String] {
    if values.len() == 1 && values[0].is_empty() {
        &[]
    } else {
        values
    }
}

pub(crate) fn parse_good_range(name: &str, values: &[f64]) -> Result<Option<[f64; 2]>, ImageError> {
    match values {
        [first, last] => Ok(Some([*first, *last])),
        [] | [_] => Ok(None),
        _ => Err(ImageError::CasaSelection(format!(
            "Too many elements in {name}"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use casa_coordinates::{
        CoordinateSystem, DirectionCoordinate, Projection, ProjectionType, SpectralCoordinate,
    };
    use casa_core::measures::direction::DirectionRef;
    use casa_core::measures::frequency::FrequencyRef;
    use casa_images::PagedImage;
    use ndarray::{ArrayD, IxDyn, ShapeBuilder};

    #[test]
    fn specfit_recovers_single_gaussian_line() {
        let dir = tempfile::tempdir().unwrap();
        let im_path = dir.path().join("line.im");
        let amp_prefix = dir.path().join("amp");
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
            1.42e9,
            1e5,
            0.0,
            1.42e9,
        ));
        let mut img = PagedImage::<f32>::create(vec![2, 2, 16], coords, &im_path).unwrap();
        let data = ArrayD::from_shape_fn(IxDyn(&[2, 2, 16]).f(), |idx| {
            let dc = idx[2] as f64 - 8.0;
            (3.0 * (-4.0 * std::f64::consts::LN_2 * (dc / 2.5).powi(2)).exp()) as f32
        });
        img.put_slice(&data, &[0, 0, 0]).unwrap();
        img.set_units("Jy").unwrap();
        img.save().unwrap();

        let rec = specfit(&SpecfitRequest {
            imagename: im_path,
            ngauss: 1,
            multifit: true,
            amp: amp_prefix.to_string_lossy().into_owned(),
            ..Default::default()
        })
        .unwrap()
        .expect("wantreturn=true");
        assert!(rec.get("converged").is_some());
        let amp0 = PathBuf::from(format!("{}_0", amp_prefix.display()));
        assert!(amp0.exists());
        let hist = casa_images::image_history_entries(&amp0).unwrap();
        assert!(hist[hist.len() - 2].message.contains("version"));
        assert!(hist[hist.len() - 1].message.contains("specfit"));
    }
}
