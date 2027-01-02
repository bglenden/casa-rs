// SPDX-License-Identifier: LGPL-3.0-or-later

//! CASA `rmfit` task implementation (single or concatenated multi-image Rotation Measure fitting).

use std::path::{Path, PathBuf};

use casa_images::{ImageError, add_image_history};

use super::rm::{RotationMeasureOptions, validate_rm_options};
use super::tool::ImagePolTool;
use crate::tool::concatenate::{build_paged_concat, virtual_image::VirtualConcatOptions};

/// Request parameters for [`rmfit`].
#[derive(Debug, Clone)]
pub struct RmfitRequest {
    /// Input image path(s) (`imagename` string or list of images concatenated along spectral axis).
    pub imagename: Vec<PathBuf>,
    /// Output Rotation Measure image (`rad/m/m`).
    pub rm: Option<PathBuf>,
    /// Output Rotation Measure error image (`rad/m/m`).
    pub rmerr: Option<PathBuf>,
    /// Output intrinsic PA0 image (`deg`).
    pub pa0: Option<PathBuf>,
    /// Output PA0 error image (`deg`).
    pub pa0err: Option<PathBuf>,
    /// Signed number of pi turns added at the longest wavelength.
    pub nturns: Option<PathBuf>,
    /// Output reduced chi-squared image.
    pub chisq: Option<PathBuf>,
    /// Thermal noise estimate (`< 0` estimates from data).
    pub sigma: f64,
    /// Foreground RM (`rad/m/m`) subtracted prior to solving.
    pub rmfg: f64,
    /// Magnitude bound on the residual RM (`rad/m/m`) for the endpoint turn search.
    pub rmmax: f64,
    /// Maximum input PA error (`deg`) allowed per channel.
    pub maxpaerr: f64,
}

impl Default for RmfitRequest {
    fn default() -> Self {
        Self {
            imagename: Vec::new(),
            rm: None,
            rmerr: None,
            pa0: None,
            pa0err: None,
            nturns: None,
            chisq: None,
            sigma: -1.0,
            rmfg: 0.0,
            rmmax: 0.0,
            maxpaerr: 1e30,
        }
    }
}

/// Result summary for [`rmfit`].
#[derive(Debug, Clone)]
pub struct RmfitSummary {
    /// Output image paths written to disk.
    pub outputs: Vec<PathBuf>,
}

/// Execute CASA's `rmfit` task on one image or a list of spectral-cube images.
///
/// # Errors
///
/// Returns an error if `imagename` is empty, concatenation fails, Stokes Q/U or
/// sufficient spectral channels are missing, or output image writing fails.
pub fn rmfit(request: &RmfitRequest) -> Result<RmfitSummary, ImageError> {
    let inputs: Vec<PathBuf> = request
        .imagename
        .iter()
        .filter(|p| !p.as_os_str().is_empty())
        .cloned()
        .collect();
    if inputs.is_empty() {
        return Err(ImageError::InvalidMetadata(
            "imagename must be specified.".into(),
        ));
    }

    let opts = RotationMeasureOptions {
        rm: request.rm.clone(),
        rmerr: request.rmerr.clone(),
        pa0: request.pa0.clone(),
        pa0err: request.pa0err.clone(),
        nturns: request.nturns.clone(),
        chisq: request.chisq.clone(),
        sigma: request.sigma,
        rmfg: request.rmfg,
        rmmax: request.rmmax,
        maxpaerr: request.maxpaerr,
    };
    let input_refs: Vec<&Path> = inputs.iter().map(PathBuf::as_path).collect();
    validate_rm_options(&opts, &input_refs)?;

    let mut po = ImagePolTool::new();
    if inputs.len() == 1 {
        po.open_path(&inputs[0])?;
    } else {
        let mut logs = Vec::new();
        let concat_handle = build_paged_concat(
            &inputs,
            "",
            &VirtualConcatOptions {
                axis: -1,
                relax: true,
                tempclose: false,
                reorder: false,
            },
            None,
            &mut logs,
        )
        .map_err(|e| ImageError::InvalidMetadata(format!("Unable to concatenate images: {e}")))?;
        po.open_handle(concat_handle)?;
    }

    po.rotation_measure(&opts)?;

    let mut outputs = Vec::new();
    let history_msg = format!(
        "Ran rmfit(sigma={}, rmfg={}, rmmax={}, maxpaerr={})",
        request.sigma, request.rmfg, request.rmmax, request.maxpaerr
    );
    for out_opt in [
        &request.rm,
        &request.rmerr,
        &request.pa0,
        &request.pa0err,
        &request.nturns,
        &request.chisq,
    ] {
        if let Some(path) = out_opt.as_ref().filter(|p| !p.as_os_str().is_empty()) {
            let _ = add_image_history(path, "rmfit", std::slice::from_ref(&history_msg));
            outputs.push(path.clone());
        }
    }
    Ok(RmfitSummary { outputs })
}
