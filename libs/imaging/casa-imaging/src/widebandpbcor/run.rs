// SPDX-License-Identifier: LGPL-3.0-or-later

//! Execution engine for CASA's `widebandpbcor` task.

use std::fs;
use std::path::{Path, PathBuf};

use casa_coordinates::{CoordinateModel, CoordinateSystem, CoordinateType};
use casa_core::measures::MeasureError;
use casa_images::{ImageError, ImageInfo, PagedImage};
use casa_imaging_model::{
    CompileObservationError, CompileProblemError, ModelContractError, ProductValidityPolicyError,
};
use casa_imaging_products::ProductsError;
use casa_imaging_runtime::{
    Admission, Cancelled, HostResources, ResourcePolicy, charge_process_caches,
};
use ndarray::{ArrayD, IxDyn};
use thiserror::Error;

use crate::compile::domains::direction_model_spec;
use crate::{PrepareError, RunContext, TcleanRefusal};

use super::pb_cube::build_pb_cube_and_taylor;
use super::{WidebandPbcorAction, WidebandPbcorRequest};

pub(super) const CACHE_BYTES: usize = 64 * 1024;

/// Failure executing [`wideband_pbcor`].
#[derive(Debug, Error)]
pub enum WidebandPbcorError {
    /// Invalid request parameter.
    #[error(transparent)]
    InvalidRequest(#[from] TcleanRefusal),
    /// Required input `.image.tt*` or `.residual.tt*` image does not exist.
    #[error("input image {path:?} does not exist")]
    MissingInputImage {
        /// Missing image path.
        path: PathBuf,
    },
    /// Input image headers, shapes, or coordinates are invalid.
    #[error("invalid widebandpbcor image metadata: {reason}")]
    InvalidImage {
        /// Explanation of the invalid image metadata.
        reason: String,
    },
    /// Invalid spectral window or channel index in `spwlist`/`chanlist`.
    #[error("invalid spectral window {spw} or channel {channel} for primary beam calculation")]
    InvalidSpwOrChannel {
        /// Spectral window index.
        spw: usize,
        /// Channel index.
        channel: usize,
    },
    /// Telescope primary beam is not available.
    #[error("no analytic primary beam available for telescope {telescope:?}")]
    UnsupportedTelescope {
        /// Telescope name.
        telescope: String,
    },
    /// Frequency polynomial normal matrix is singular (e.g. duplicate frequencies for nterms > 1).
    #[error(
        "cannot solve primary-beam Taylor frequency polynomial: singular frequency normal matrix"
    )]
    SingularFrequencySystem,
    /// Underlying CASA image I/O error.
    #[error(transparent)]
    Image(#[from] ImageError),
    /// MeasurementSet or compile preparation error.
    #[error(transparent)]
    Prepare(#[from] PrepareError),
    /// MeasurementSet read error.
    #[error(transparent)]
    Ms(#[from] casa_ms::MsError),
    /// Coordinate error.
    #[error(transparent)]
    Coordinate(#[from] casa_coordinates::CoordinateError),
    /// Measure conversion error.
    #[error(transparent)]
    Measure(#[from] MeasureError),
    /// Problem compilation error.
    #[error(transparent)]
    Compile(#[from] CompileProblemError),
    /// Observation compilation error.
    #[error(transparent)]
    CompileObservation(#[from] CompileObservationError),
    /// Model contract error.
    #[error(transparent)]
    ModelContract(#[from] ModelContractError),
    /// Product validity policy error.
    #[error(transparent)]
    ProductValidity(#[from] ProductValidityPolicyError),
    /// Product generation error.
    #[error(transparent)]
    Products(#[from] ProductsError),
    /// Memory admission failure.
    #[error(transparent)]
    Admission(#[from] Admission),
    /// Filesystem I/O failure.
    #[error("widebandpbcor filesystem error while {operation} {path:?}: {source}")]
    Io {
        /// Operation description.
        operation: &'static str,
        /// Target path.
        path: PathBuf,
        /// Underlying OS error.
        source: std::io::Error,
    },
    /// Cancelled before completion.
    #[error("widebandpbcor was cancelled")]
    Cancelled,
}

impl From<Cancelled> for WidebandPbcorError {
    fn from(_: Cancelled) -> Self {
        Self::Cancelled
    }
}

/// Output paths and metadata produced by [`wideband_pbcor`].
#[derive(Clone, Debug, PartialEq)]
pub struct WidebandPbcorOutcome {
    /// Paths of primary-beam-corrected Taylor images written (`.pbcor.image.tt*`).
    pub pbcor_images: Vec<PathBuf>,
    /// Path of the output spectral index image (`.pbcor.image.alpha` or `.image.alpha`), if generated.
    pub alpha_image: Option<PathBuf>,
    /// Path of the output spectral index error image (`.pbcor.image.alpha.error` or `.image.alpha.error`), if generated.
    pub alpha_error_image: Option<PathBuf>,
    /// Path of the output spectral curvature image (`.pbcor.image.beta` or `.image.beta`), if generated.
    pub beta_image: Option<PathBuf>,
    /// Path of the PB workdirectory (`<imagename>.pbcor.workdirectory`), if created (`action="pbcor"`).
    pub workdirectory: Option<PathBuf>,
    /// Paths of PB Taylor term images inside `workdirectory`.
    pub pb_taylor_images: Vec<PathBuf>,
    /// Path of `.pb.alpha` inside `workdirectory`, if generated.
    pub pb_alpha_image: Option<PathBuf>,
    /// Path of `.pb.cube` inside `workdirectory`, if generated.
    pub pb_cube_image: Option<PathBuf>,
    /// Reference frequency in Hz used for the Taylor expansion.
    pub reffreq_hz: f64,
}

/// Run CASA `widebandpbcor` with default host resources and one worker.
///
/// # Errors
///
/// Returns [`WidebandPbcorError`] if parameters are invalid, required input
/// images or MS metadata are missing/inconsistent, or writing outputs fails.
pub fn wideband_pbcor(
    request: &WidebandPbcorRequest,
) -> Result<WidebandPbcorOutcome, WidebandPbcorError> {
    let host = HostResources::detect().map_err(|e| WidebandPbcorError::InvalidImage {
        reason: e.to_string(),
    })?;
    let context = RunContext {
        host,
        policy: ResourcePolicy::Explicit {
            workers: 1,
            memory: u64::MAX,
        },
        cancel: crate::Cancel::new(),
        summary: None,
    };
    wideband_pbcor_with_context(request, &context)
}

/// Run CASA `widebandpbcor` with an explicit [`RunContext`].
///
/// # Errors
///
/// Returns [`WidebandPbcorError`] on validation, input inspection, admission,
/// cancellation, or I/O failure.
pub fn wideband_pbcor_with_context(
    request: &WidebandPbcorRequest,
    context: &RunContext,
) -> Result<WidebandPbcorOutcome, WidebandPbcorError> {
    if context.cancel.is_cancelled() {
        return Err(WidebandPbcorError::Cancelled);
    }
    request.validate()?;
    charge_process_caches(&context.host, &context.policy)?;
    let _measures = casa_imaging_runtime::admit(
        &context.host,
        &context.policy,
        &casa_imaging_runtime::Demand {
            phase: "measures",
            memory: casa_ms::MEASURES_RUNTIME_BYTES as u64,
        },
    )?;

    let prefix = request.imagename.display().to_string();
    let inputs = inspect_taylor_inputs(request, &prefix)?;
    let inp_images: Vec<Vec<f32>> = inputs
        .image_paths
        .iter()
        .map(|path| read_plane_x_major(path, inputs.shape[0], inputs.shape[1]))
        .collect::<Result<_, _>>()?;

    match request.action {
        WidebandPbcorAction::Pbcor => {
            execute_pbcor_action(request, context, &prefix, &inputs, &inp_images)
        }
        WidebandPbcorAction::Calcalpha => {
            execute_calcalpha_action(request, &prefix, &inputs, &inp_images)
        }
    }
}

struct TaylorInputs {
    image_paths: Vec<PathBuf>,
    residual_paths: Vec<PathBuf>,
    shape: [usize; 2],
    coordinates: CoordinateSystem,
    direction_spec: casa_imaging_model::DirectionCoordinateSpec,
    template_info: ImageInfo,
    template_units: String,
    template_mask: Option<Vec<bool>>,
    reffreq_hz: f64,
}

fn inspect_taylor_inputs(
    request: &WidebandPbcorRequest,
    prefix: &str,
) -> Result<TaylorInputs, WidebandPbcorError> {
    let image_paths: Vec<PathBuf> = (0..request.nterms)
        .map(|t| PathBuf::from(format!("{prefix}.image.tt{t}")))
        .collect();
    let mut residual_paths: Vec<PathBuf> = (0..request.nterms)
        .map(|t| PathBuf::from(format!("{prefix}.residual.tt{t}")))
        .collect();
    if request.action == WidebandPbcorAction::Calcalpha
        && let Some(base_prefix) = prefix.strip_suffix(".pbcor")
        && residual_paths.iter().any(|p| !p.exists())
    {
        let fallback: Vec<PathBuf> = (0..request.nterms)
            .map(|t| PathBuf::from(format!("{base_prefix}.residual.tt{t}")))
            .collect();
        if fallback.iter().all(|p| p.exists()) {
            residual_paths = fallback;
        }
    }

    for path in image_paths.iter().chain(&residual_paths) {
        if !path.exists() {
            return Err(WidebandPbcorError::MissingInputImage { path: path.clone() });
        }
    }

    let img0 = PagedImage::<f32>::open_with_cache(&image_paths[0], CACHE_BYTES)?;
    let &[nx, ny, npol, nchan] = img0.shape() else {
        return Err(WidebandPbcorError::InvalidImage {
            reason: format!(
                "{:?} must be 4-dimensional, found shape {:?}",
                image_paths[0],
                img0.shape()
            ),
        });
    };
    if npol != 1 || nchan != 1 {
        return Err(WidebandPbcorError::InvalidImage {
            reason: format!(
                "widebandpbcor requires single-Stokes single-channel Taylor images; {:?} has shape {:?}",
                image_paths[0],
                img0.shape()
            ),
        });
    }
    let expected_shape = [nx, ny, 1, 1];
    let coordinates = img0.coordinates().clone();
    let template_info = img0.image_info()?;
    let template_units = img0.units().to_string();
    let template_mask = if img0.default_mask_name().is_some() {
        img0.get_mask_slice(&[0, 0, 0, 0], &expected_shape, &[1; 4])?
            .map(|arr| {
                let mut mask = vec![false; nx * ny];
                for x in 0..nx {
                    for y in 0..ny {
                        mask[x * ny + y] = arr[&[x, y, 0, 0][..]];
                    }
                }
                mask
            })
    } else {
        None
    };
    drop(img0);

    for path in image_paths.iter().skip(1).chain(&residual_paths) {
        let img = PagedImage::<f32>::open_with_cache(path, CACHE_BYTES)?;
        if img.shape() != expected_shape {
            return Err(WidebandPbcorError::InvalidImage {
                reason: format!(
                    "{path:?} has shape {:?}, expected {expected_shape:?}",
                    img.shape()
                ),
            });
        }
    }

    let dir_idx = coordinates
        .find_coordinate(CoordinateType::Direction)
        .ok_or_else(|| WidebandPbcorError::InvalidImage {
            reason: format!("{:?} has no direction coordinate", image_paths[0]),
        })?;
    let direction_spec = direction_model_spec(coordinates.coordinate(dir_idx))?;

    let reffreq_hz = match request.reffreq_hz {
        Some(hz) => hz,
        None => {
            extract_reffreq_hz(&coordinates).ok_or_else(|| WidebandPbcorError::InvalidImage {
                reason: format!(
                    "{:?} has no valid spectral reference frequency",
                    image_paths[0]
                ),
            })?
        }
    };

    Ok(TaylorInputs {
        image_paths,
        residual_paths,
        shape: [nx, ny],
        coordinates,
        direction_spec,
        template_info,
        template_units,
        template_mask,
        reffreq_hz,
    })
}

fn execute_pbcor_action(
    request: &WidebandPbcorRequest,
    context: &RunContext,
    prefix: &str,
    inputs: &TaylorInputs,
    inp_images: &[Vec<f32>],
) -> Result<WidebandPbcorOutcome, WidebandPbcorError> {
    let [nx, ny] = inputs.shape;
    let pb = build_pb_cube_and_taylor(
        request,
        context,
        inputs.shape,
        &inputs.coordinates,
        inputs.direction_spec,
        &inputs.template_info,
        &inputs.template_units,
        inputs.template_mask.as_deref(),
        inputs.reffreq_hz,
    )?;

    let corrected = divide_pb_polynomial(request.nterms, &pb.pb_taylor, inp_images);
    let pb_mask: Vec<bool> = pb.pb_taylor[0]
        .iter()
        .map(|&v| v > request.pbmin as f32)
        .collect();

    let mut pbcor_images = Vec::with_capacity(request.nterms);
    for (term, plane) in corrected.iter().enumerate() {
        let out_path = PathBuf::from(format!("{prefix}.pbcor.image.tt{term}"));
        write_staged_image(
            &out_path,
            [nx, ny],
            &inputs.coordinates,
            &inputs.template_info,
            &inputs.template_units,
            plane,
            Some(&pb_mask),
        )?;
        pbcor_images.push(out_path);
    }

    let (alpha_image, alpha_error_image, beta_image) = if request.nterms > 1 {
        let res_images: Vec<Vec<f32>> = inputs
            .residual_paths
            .iter()
            .map(|path| read_plane_x_major(path, nx, ny))
            .collect::<Result<_, _>>()?;
        let out = compute_and_write_alpha_beta(
            &format!("{prefix}.pbcor"),
            [nx, ny],
            &inputs.coordinates,
            &inputs.template_info,
            request.nterms,
            &corrected,
            &res_images,
            request.threshold_jy as f32,
        )?;
        (Some(out.alpha), Some(out.alpha_error), out.beta)
    } else {
        (None, None, None)
    };

    let workdirectory = pb.pb_cube_path.parent().map(Path::to_path_buf);
    Ok(WidebandPbcorOutcome {
        pbcor_images,
        alpha_image,
        alpha_error_image,
        beta_image,
        workdirectory,
        pb_taylor_images: pb.pb_taylor_paths,
        pb_alpha_image: pb.pb_alpha_path,
        pb_cube_image: Some(pb.pb_cube_path),
        reffreq_hz: inputs.reffreq_hz,
    })
}

fn execute_calcalpha_action(
    request: &WidebandPbcorRequest,
    prefix: &str,
    inputs: &TaylorInputs,
    inp_images: &[Vec<f32>],
) -> Result<WidebandPbcorOutcome, WidebandPbcorError> {
    let [nx, ny] = inputs.shape;
    let (alpha_image, alpha_error_image, beta_image) = if request.nterms > 1 {
        let res_images: Vec<Vec<f32>> = inputs
            .residual_paths
            .iter()
            .map(|path| read_plane_x_major(path, nx, ny))
            .collect::<Result<_, _>>()?;
        let out = compute_and_write_alpha_beta(
            prefix,
            [nx, ny],
            &inputs.coordinates,
            &inputs.template_info,
            request.nterms,
            inp_images,
            &res_images,
            request.threshold_jy as f32,
        )?;
        (Some(out.alpha), Some(out.alpha_error), out.beta)
    } else {
        (None, None, None)
    };

    Ok(WidebandPbcorOutcome {
        pbcor_images: Vec::new(),
        alpha_image,
        alpha_error_image,
        beta_image,
        workdirectory: None,
        pb_taylor_images: Vec::new(),
        pb_alpha_image: None,
        pb_cube_image: None,
        reffreq_hz: inputs.reffreq_hz,
    })
}

fn extract_reffreq_hz(coordinates: &CoordinateSystem) -> Option<f64> {
    let idx = coordinates.find_coordinate(CoordinateType::Spectral)?;
    let CoordinateModel::Spectral(spec) = coordinates.coordinate(idx) else {
        return None;
    };
    spec.world_frequency_hz(0.0)
        .ok()
        .filter(|hz| hz.is_finite() && *hz > 0.0)
}

fn read_plane_x_major(path: &Path, nx: usize, ny: usize) -> Result<Vec<f32>, ImageError> {
    let img = PagedImage::<f32>::open_with_cache(path, CACHE_BYTES)?;
    let data = img.get_slice(&[0, 0, 0, 0], &[nx, ny, 1, 1])?;
    let mut out = vec![0.0_f32; nx * ny];
    for x in 0..nx {
        for y in 0..ny {
            out[x * ny + y] = data[&[x, y, 0, 0][..]];
        }
    }
    Ok(out)
}

fn divide_pb_polynomial(nterms: usize, pb: &[Vec<f32>], img: &[Vec<f32>]) -> Vec<Vec<f32>> {
    let cells = img[0].len();
    let mut out = vec![vec![0.0_f32; cells]; nterms];
    match nterms {
        1 => {
            for c in 0..cells {
                let p0 = pb[0][c];
                let det = if p0.abs() == 0.0 { 1.0 } else { p0 };
                out[0][c] = img[0][c] / det;
            }
        }
        2 => {
            for c in 0..cells {
                let (p0, p1) = (pb[0][c], pb[1][c]);
                let (i0, i1) = (img[0][c], img[1][c]);
                let p0_sq = p0 * p0;
                let det = if p0_sq.abs() == 0.0 { 1.0 } else { p0_sq };
                out[0][c] = (p0 * i0) / det;
                out[1][c] = (-p1 * i0 + p0 * i1) / det;
            }
        }
        3 => {
            for c in 0..cells {
                let (p0, p1, p2) = (pb[0][c], pb[1][c], pb[2][c]);
                let (i0, i1, i2) = (img[0][c], img[1][c], img[2][c]);
                let p0_sq = p0 * p0;
                let p0_cu = p0_sq * p0;
                let det = if p0_cu.abs() == 0.0 { 1.0 } else { p0_cu };
                out[0][c] = (p0_sq * i0) / det;
                out[1][c] = (-p0 * p1 * i0 + p0_sq * i1) / det;
                out[2][c] = ((p1 * p1 - p0 * p2) * i0 - p0 * p1 * i1 + p0_sq * i2) / det;
            }
        }
        _ => {
            for c in 0..cells {
                let p0 = pb[0][c];
                if p0.abs() == 0.0 {
                    continue;
                }
                for k in 0..nterms {
                    let mut sum = img[k][c];
                    for j in 1..=k {
                        sum -= pb[j][c] * out[k - j][c];
                    }
                    out[k][c] = sum / p0;
                }
            }
        }
    }
    out
}

struct SpectralProductPaths {
    alpha: PathBuf,
    alpha_error: PathBuf,
    beta: Option<PathBuf>,
}

#[allow(clippy::too_many_arguments)]
fn compute_and_write_alpha_beta(
    out_prefix: &str,
    shape: [usize; 2],
    coordinates: &CoordinateSystem,
    template_info: &ImageInfo,
    nterms: usize,
    taylor: &[Vec<f32>],
    residual: &[Vec<f32>],
    threshold: f32,
) -> Result<SpectralProductPaths, WidebandPbcorError> {
    let [nx, ny] = shape;
    let cells = nx * ny;
    let mut alpha = vec![0.0_f32; cells];
    let mut alpha_error = vec![0.0_f32; cells];
    let mut beta = (nterms > 2).then(|| vec![0.0_f32; cells]);
    let mut mask = vec![false; cells];

    for c in 0..cells {
        let orig_i0 = taylor[0][c];
        mask[c] = orig_i0 > threshold;

        // Match CASA's _compute_alpha_beta clamping sequence.
        let mut t0 = orig_i0;
        if t0 < 1.0e-6 {
            t0 = 1.0;
        }
        if t0 < threshold {
            t0 = 1.0;
        }
        let mut t1 = if t0 < threshold { 0.0 } else { taylor[1][c] };
        let a = t1 / t0;
        alpha[c] = a;

        if let Some(beta_plane) = &mut beta {
            let t2 = if t0 < threshold { 0.0 } else { taylor[2][c] };
            beta_plane[c] = (t2 / t0) - 0.5 * a * (a - 1.0);
        }

        let r0 = residual[0][c];
        let mut r1 = residual[1][c];
        if t1 == 0.0 {
            r1 = 0.0;
        }
        if r1 == 0.0 {
            t1 = 1.0;
        }
        alpha_error[c] = a.abs() * ((r0 / t0).powi(2) + (r1 / t1).powi(2)).sqrt();
    }

    let alpha_path = PathBuf::from(format!("{out_prefix}.image.alpha"));
    write_staged_image(
        &alpha_path,
        shape,
        coordinates,
        template_info,
        "",
        &alpha,
        Some(&mask),
    )?;

    let error_path = PathBuf::from(format!("{out_prefix}.image.alpha.error"));
    write_staged_image(
        &error_path,
        shape,
        coordinates,
        template_info,
        "",
        &alpha_error,
        Some(&mask),
    )?;

    let beta_path = if let Some(beta_plane) = &beta {
        let path = PathBuf::from(format!("{out_prefix}.image.beta"));
        write_staged_image(
            &path,
            shape,
            coordinates,
            template_info,
            "",
            beta_plane,
            Some(&mask),
        )?;
        Some(path)
    } else {
        None
    };

    Ok(SpectralProductPaths {
        alpha: alpha_path,
        alpha_error: error_path,
        beta: beta_path,
    })
}

pub(super) fn write_staged_image(
    target: &Path,
    shape: [usize; 2],
    coordinates: &CoordinateSystem,
    info: &ImageInfo,
    units: &str,
    payload_x_major: &[f32],
    mask_x_major: Option<&[bool]>,
) -> Result<(), WidebandPbcorError> {
    let [nx, ny] = shape;
    let parent = target
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent).map_err(|source| WidebandPbcorError::Io {
        operation: "creating parent directory",
        path: parent.to_path_buf(),
        source,
    })?;
    let file_name = target
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("image");
    let stage_dir = tempfile::Builder::new()
        .prefix(&format!(".{file_name}.casa-rs-stage-"))
        .tempdir_in(parent)
        .map_err(|source| WidebandPbcorError::Io {
            operation: "creating staging directory",
            path: parent.to_path_buf(),
            source,
        })?;
    let staged_path = stage_dir.path().join("image");

    let mut data = ArrayD::zeros(IxDyn(&[nx, ny, 1, 1]));
    for x in 0..nx {
        for y in 0..ny {
            data[[x, y, 0, 0]] = payload_x_major[x * ny + y];
        }
    }

    let mut img = PagedImage::<f32>::create_with_tile_shape_and_cache(
        vec![nx, ny, 1, 1],
        vec![nx, ny, 1, 1],
        coordinates.clone(),
        &staged_path,
        CACHE_BYTES,
    )?;
    img.put_slice(&data, &[0, 0, 0, 0])?;
    if let Some(mask_vals) = mask_x_major {
        let mut mask = ArrayD::from_elem(IxDyn(&[nx, ny, 1, 1]), false);
        for x in 0..nx {
            for y in 0..ny {
                mask[[x, y, 0, 0]] = mask_vals[x * ny + y];
            }
        }
        img.put_mask_slice("mask0", &mask, &[0, 0, 0, 0])?;
        img.set_default_mask("mask0")?;
    }
    img.set_units(units)?;
    img.set_image_info(info)?;
    img.save()?;
    drop(img);

    if target.exists() {
        fs::remove_dir_all(target).map_err(|source| WidebandPbcorError::Io {
            operation: "removing existing target image",
            path: target.to_path_buf(),
            source,
        })?;
    }
    fs::rename(&staged_path, target).map_err(|source| WidebandPbcorError::Io {
        operation: "publishing staged image",
        path: target.to_path_buf(),
        source,
    })?;
    Ok(())
}
