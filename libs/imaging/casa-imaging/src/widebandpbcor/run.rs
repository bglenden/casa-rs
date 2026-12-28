// SPDX-License-Identifier: LGPL-3.0-or-later

//! Execution engine for CASA's `widebandpbcor` task.

use std::fs;
use std::path::{Path, PathBuf};

use casa_coordinates::{Coordinate, CoordinateModel, CoordinateSystem, CoordinateType};
use casa_core::measures::MeasureError;
use casa_images::{ImageError, ImageInfo, MutableImageInterface, PagedImage};
use casa_imaging_model::{
    CompileObservationError, CompileProblemError, ModelContractError, ProductValidityPolicyError,
};
use casa_imaging_products::{ProductsError, publish_staged_image};
use casa_imaging_runtime::{Admission, Cancelled, charge_process_caches};
use ndarray::{ArrayD, ArrayViewD, IxDyn};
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

/// Run CASA `widebandpbcor` with the caller's host and resource policy.
///
/// A pre-cancelled [`RunContext`] returns [`WidebandPbcorError::Cancelled`]
/// before inspecting the input images or publishing any products.
///
/// # Errors
///
/// Returns [`WidebandPbcorError`] on validation, input inspection, admission,
/// cancellation, or I/O failure.
pub fn wideband_pbcor(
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
    template_mask: Option<(String, ArrayD<bool>)>,
    mask_names: Vec<String>,
    derived_names: [String; 2],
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
    let template_mask = img0
        .default_mask_name()
        .map(|name| img0.get_named_mask(&name).map(|mask| (name, mask)))
        .transpose()?;
    let mask_names = img0.mask_names();
    let regions = img0.region_names();
    // CASA's calcmask appends the first free name, including gaps.
    let mut free = (0..)
        .map(|i| format!("mask{i}"))
        .filter(|name| !mask_names.contains(name) && !regions.contains(name));
    let derived_names = std::array::from_fn(|_| free.next().expect("a free mask name"));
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
        mask_names,
        derived_names,
        reffreq_hz,
    })
}

impl TaylorInputs {
    // CASA copies TT0 for every term. Its corrected TT0 is itself the
    // template for the spectral products, which keep the PB mask as well.
    fn write_masks(
        &self,
        image: &mut PagedImage<f32>,
        beam: Option<&ArrayD<bool>>,
        active: &ArrayD<bool>,
    ) -> Result<(), ImageError> {
        for name in &self.mask_names {
            image.create_filled_mask(name, false)?;
            let stored;
            let pixels = if let Some((default, mask)) = &self.template_mask
                && default == name
            {
                mask
            } else {
                // A PagedImage caches each named mask. Limit extra resident
                // storage to one inactive mask, regardless of the catalogue.
                stored = PagedImage::<f32>::open_with_cache(&self.image_paths[0], CACHE_BYTES)?
                    .get_named_mask(name)?;
                &stored
            };
            image.put_mask_slice(name, pixels, &[0; 4])?;
        }
        let [first, second] = &self.derived_names;
        let name = if let Some(pb) = beam {
            image.put_mask_slice(first, pb, &[0; 4])?;
            second
        } else {
            first
        };
        image.put_mask_slice(name, active, &[0; 4])?;
        image.set_default_mask(name)
    }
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
        inputs.template_mask.as_ref().map(|(_, mask)| mask),
        inputs.reffreq_hz,
    )?;

    let corrected = divide_pb_polynomial(request.nterms, &pb.pb_taylor, inp_images);
    let mut pb_mask = ArrayD::from_elem(IxDyn(&[nx, ny, 1, 1]), false);
    for (valid, &value) in pb_mask.iter_mut().zip(&pb.pb_taylor[0]) {
        *valid = value > request.pbmin as f32;
    }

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
            |img| inputs.write_masks(img, None, &pb_mask),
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
            inputs,
            Some(&pb_mask),
            &corrected,
            &res_images,
            request.threshold_jy,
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
            inputs,
            None,
            inp_images,
            &res_images,
            request.threshold_jy,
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
    // CASA uses ia.summary()["refval"] even when the spectral reference
    // pixel lies outside the single-channel image.
    spec.value_in_hz(spec.reference_value()[0])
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

fn compute_and_write_alpha_beta(
    out_prefix: &str,
    inputs: &TaylorInputs,
    beam: Option<&ArrayD<bool>>,
    taylor: &[Vec<f32>],
    residual: &[Vec<f32>],
    threshold: f64,
) -> Result<SpectralProductPaths, WidebandPbcorError> {
    let [nx, ny] = inputs.shape;
    let cells = nx * ny;
    let mut alpha = vec![0.0_f32; cells];
    let mut alpha_error = vec![0.0_f32; cells];
    let mut beta = (taylor.len() > 2).then(|| vec![0.0_f32; cells]);
    let mut mask = ArrayD::from_elem(IxDyn(&[nx, ny, 1, 1]), false);

    let validity = mask.as_slice_mut().expect("new mask has standard layout");
    for (c, valid) in validity.iter_mut().enumerate() {
        // CASA getchunk promotes Float pixels before _compute_alpha_beta
        // compares them with the Jy threshold and the 1 µJy divisor floor.
        let intensity = f64::from(taylor[0][c]);
        *valid = intensity > threshold;
        let t0 = if intensity < 1.0e-6 || intensity < threshold {
            1.0
        } else {
            taylor[0][c]
        };
        let below = f64::from(t0) < threshold;
        let t1 = if below { 0.0 } else { taylor[1][c] };
        let inv = 1.0 / f64::from(t0);
        let a = f64::from(t1) * inv;
        alpha[c] = a as f32;

        if let Some(beta_plane) = &mut beta {
            let t2 = if below { 0.0 } else { taylor[2][c] };
            let a = alpha[c];
            beta_plane[c] = (t2 / t0) - 0.5 * a * (a - 1.0);
        }

        // Cancel TT1 before squaring: sigma = sqrt((alpha R0)^2 + R1^2) / TT0.
        // CASA uses double intermediates and drops R1 only at exact zero.
        let r0 = a * f64::from(residual[0][c]);
        let r1 = if t1 == 0.0 {
            0.0
        } else if !t1.is_finite() {
            // Preserve CASA's indeterminate ratio for infinite R1 and TT1.
            f64::from(residual[1][c] / t1)
        } else {
            f64::from(residual[1][c])
        };
        alpha_error[c] = ((r0 * r0 + r1 * r1).sqrt() * inv) as f32;
    }

    let write = |suffix: &str, values: &[f32]| -> Result<_, WidebandPbcorError> {
        let path = PathBuf::from(format!("{out_prefix}.image.{suffix}"));
        write_staged_image(
            &path,
            inputs.shape,
            &inputs.coordinates,
            &inputs.template_info,
            "",
            values,
            |img| inputs.write_masks(img, beam, &mask),
        )?;
        Ok(path)
    };
    Ok(SpectralProductPaths {
        alpha: write("alpha", &alpha)?,
        alpha_error: write("alpha.error", &alpha_error)?,
        beta: beta
            .as_deref()
            .map(|values| write("beta", values))
            .transpose()?,
    })
}

pub(super) fn write_staged_image(
    target: &Path,
    shape: [usize; 2],
    coordinates: &CoordinateSystem,
    info: &ImageInfo,
    units: &str,
    payload_x_major: &[f32],
    write_masks: impl FnOnce(&mut PagedImage<f32>) -> Result<(), ImageError>,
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

    let data = ArrayViewD::from_shape(IxDyn(&[nx, ny, 1, 1]), payload_x_major)
        .map_err(|err| ImageError::InvalidMetadata(err.to_string()))?;
    let mut img = PagedImage::<f32>::create_with_tile_shape_and_cache(
        vec![nx, ny, 1, 1],
        vec![nx, ny, 1, 1],
        coordinates.clone(),
        &staged_path,
        CACHE_BYTES,
    )?;
    img.put_slice_view(data, &[0; 4])?;
    write_masks(&mut img)?;
    img.set_units(units)?;
    img.set_image_info(info)?;
    img.save()?;
    drop(img);

    // tempfile makes the staging path absolute even for a relative image stem.
    std::path::absolute(target)
        .and_then(|absolute| publish_staged_image(&staged_path, &absolute))
        .map_err(|source| WidebandPbcorError::Io {
            operation: "publishing staged image",
            path: target.to_path_buf(),
            source,
        })
}
