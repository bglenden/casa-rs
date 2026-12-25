// SPDX-License-Identifier: LGPL-3.0-or-later
//! Standalone `synthesisimager.makeimage` execution and atomic target publication.

use super::{ActiveField, Field, ImagerError, err, request_with_padding};
use crate::synthesis_store::{finite, open_path, open_product, plane};
use casa_coordinates::CoordinateSystem;
use casa_core::{ArrayD, RecordValue as Record};
use casa_images::PagedImage;
use casa_imaging_deconvolution::casa_divides_plane;
use casa_imaging_model::VisibilityColumn;
use ndarray::IxDyn;
use serde_json::json;
use std::path::{Path, PathBuf};

/// Parsed CASA `synthesisimager.makeimage(type=...)` product selector.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum MakeImageKind {
    Observed,
    Corrected,
    Model,
    Residual,
    Psf,
    SingleDish,
    SingleDishObserved,
    Coverage,
}

impl MakeImageKind {
    fn parse(text: &str) -> Result<Self, ImagerError> {
        match text {
            "observed" => Ok(Self::Observed),
            "corrected" => Ok(Self::Corrected),
            "model" => Ok(Self::Model),
            "residual" => Ok(Self::Residual),
            "psf" => Ok(Self::Psf),
            "singledish" => Ok(Self::SingleDish),
            "singledish-observed" => Ok(Self::SingleDishObserved),
            "coverage" => Ok(Self::Coverage),
            "holography" | "holography-observed" => Err(ImagerError::Unsupported(format!(
                "synthesisimager.makeimage type={text:?} is not supported (#2792)"
            ))),
            other => Err(ImagerError::Runtime(format!(
                "Unsupported makeimage type {other:?}"
            ))),
        }
    }
}

/// Dispatch `synthesisimager.makeimage` after validating arguments and target path.
pub(super) fn make_image(
    active: &ActiveField,
    image_type: &str,
    image: &str,
    complex_image: &str,
    model: i32,
) -> Result<(), ImagerError> {
    if model != 0 {
        return Err(ImagerError::Runtime(format!("No such image field {model}")));
    }
    let kind = MakeImageKind::parse(image_type)?;
    if !complex_image.is_empty() {
        return Err(ImagerError::Unsupported(
            "synthesisimager.makeimage compleximage output is not supported (#2792)".into(),
        ));
    }
    if image.trim().is_empty() {
        return Err(ImagerError::Runtime("Missing output image name".into()));
    }
    let target = std::path::absolute(Path::new(image)).map_err(|e| ImagerError::Runtime(err(e)))?;
    match active {
        ActiveField::Interferometer(field) => make_interferometer_image(field, kind, &target),
        ActiveField::SingleDish(field) => {
            super::single_dish::make_single_dish_image(field, kind, &target)
        }
    }
}

fn make_interferometer_image(
    field: &Field,
    kind: MakeImageKind,
    target: &Path,
) -> Result<(), ImagerError> {
    if kind == MakeImageKind::Coverage {
        return Err(ImagerError::Runtime(
            "Type COVERAGE not defined for Fourier transforms".into(),
        ));
    }
    if matches!(
        kind,
        MakeImageKind::SingleDish | MakeImageKind::SingleDishObserved
    ) {
        return Err(ImagerError::Runtime(
            "Single-dish image type requires gridder='singledish'".into(),
        ));
    }
    let [nx, ny, npol, nchan] = field.shape;
    if npol != 1 || field.facets != 1 {
        return Err(ImagerError::Unsupported(
            "Polarized or faceted standalone makeimage is not supported (#2751)".into(),
        ));
    }
    if kind == MakeImageKind::Psf && (nx < 32 || ny < 32) {
        return Err(ImagerError::Runtime(
            "Will not normalize images less than 32 pixels".into(),
        ));
    }
    let expected_shape = [nx, ny, npol, nchan];
    let locked = lock_image_target(target, expected_shape, &field.coordinates)?;
    let parent = parent_dir(target)?;

    let scratch = tempfile::Builder::new()
        .prefix(".makeimage-")
        .tempdir_in(parent)
        .map_err(|e| ImagerError::Runtime(err(e)))?;

    match kind {
        MakeImageKind::Psf => {
            let run_prefix = scratch.path().join("psf");
            let calc_res = field.gridder == super::InterferometerGridder::Mosaic;
            run_raw_pass(field, &run_prefix, None, calc_res)?;
            publish_normalized_psf(
                &run_prefix,
                target,
                locked,
                expected_shape,
                &field.coordinates,
            )
        }
        MakeImageKind::Observed | MakeImageKind::Corrected | MakeImageKind::Model => {
            let column = match kind {
                MakeImageKind::Observed => VisibilityColumn::Data,
                MakeImageKind::Corrected => VisibilityColumn::CorrectedData,
                MakeImageKind::Model => VisibilityColumn::ModelData,
                _ => unreachable!(),
            };
            let run_prefix = scratch.path().join("img");
            run_raw_pass(field, &run_prefix, Some(column), true)?;
            publish_normalized_dirty(
                &run_prefix,
                None,
                target,
                locked,
                expected_shape,
                &field.coordinates,
            )
        }
        MakeImageKind::Residual => {
            let corr_prefix = scratch.path().join("corr");
            let model_prefix = scratch.path().join("model");
            run_raw_pass(
                field,
                &corr_prefix,
                Some(VisibilityColumn::CorrectedData),
                true,
            )?;
            run_raw_pass(
                field,
                &model_prefix,
                Some(VisibilityColumn::ModelData),
                true,
            )?;
            publish_normalized_dirty(
                &corr_prefix,
                Some(&model_prefix),
                target,
                locked,
                expected_shape,
                &field.coordinates,
            )
        }
        MakeImageKind::SingleDish | MakeImageKind::SingleDishObserved | MakeImageKind::Coverage => {
            unreachable!()
        }
    }
}

fn run_raw_pass(
    field: &Field,
    prefix: &Path,
    strict_column: Option<VisibilityColumn>,
    calc_residual: bool,
) -> Result<(), ImagerError> {
    let mut options = field.options.clone();
    options.insert("imagename".into(), json!(prefix));
    options.insert("niter".into(), json!(0));
    options.insert("calcpsf".into(), json!(true));
    options.insert("calcres".into(), json!(calc_residual));
    options.insert("restoration".into(), json!(false));
    options.insert("pblimit".into(), json!(-0.2_f32));
    options.remove("startmodel");
    options.remove("savemodel");
    let (mut req, context) =
        request_with_padding(&options, field.padding).map_err(ImagerError::Runtime)?;
    req.saved_density = field.density.clone();
    req.strict_visibility_column = strict_column;
    crate::execute_with_input(&req, context, None, true)
        .map_err(|e| ImagerError::Runtime(err(e)))?;
    Ok(())
}

fn publish_normalized_psf(
    run_prefix: &Path,
    target: &Path,
    locked: Option<PagedImage<f32>>,
    shape: [usize; 4],
    coords: &CoordinateSystem,
) -> Result<(), ImagerError> {
    let psf_img =
        open_product(run_prefix, "psf", false).map_err(|e| ImagerError::Runtime(err(e)))?;
    let mut planes = Vec::with_capacity(shape[3]);
    for c in 0..shape[3] {
        let mut p = plane(&psf_img, c).map_err(|e| ImagerError::Runtime(err(e)))?;
        normalize_psf_slice(&mut p)?;
        finite(&p).map_err(|e| ImagerError::Runtime(err(e)))?;
        planes.push(p);
    }
    write_planes_atomically(target, locked, shape, coords, &planes, None)
}

fn publish_normalized_dirty(
    primary_prefix: &Path,
    subtract_prefix: Option<&Path>,
    target: &Path,
    locked: Option<PagedImage<f32>>,
    shape: [usize; 4],
    coords: &CoordinateSystem,
) -> Result<(), ImagerError> {
    let primary = open_product(primary_prefix, "residual", false)
        .map_err(|e| ImagerError::Runtime(err(e)))?;
    let sumwt =
        open_product(primary_prefix, "sumwt", false).map_err(|e| ImagerError::Runtime(err(e)))?;
    let subtract = match subtract_prefix {
        Some(prefix) => Some(
            open_product(prefix, "residual", false).map_err(|e| ImagerError::Runtime(err(e)))?,
        ),
        None => None,
    };
    let mut planes = Vec::with_capacity(shape[3]);
    for c in 0..shape[3] {
        let mut p = plane(&primary, c).map_err(|e| ImagerError::Runtime(err(e)))?;
        if let Some(sub) = &subtract {
            let sub_plane = plane(sub, c).map_err(|e| ImagerError::Runtime(err(e)))?;
            p.zip_mut_with(&sub_plane, |a, &b| *a -= b);
        }
        let w = plane(&sumwt, c).map_err(|e| ImagerError::Runtime(err(e)))?[[0, 0, 0, 0]];
        if casa_divides_plane(f64::from(w)) {
            p.mapv_inplace(|v| v / w);
        } else {
            p.fill(0.0);
        }
        finite(&p).map_err(|e| ImagerError::Runtime(err(e)))?;
        planes.push(p);
    }
    write_planes_atomically(target, locked, shape, coords, &planes, None)
}

/// Normalize one 4D `[nx, ny, 1, 1]` PSF plane using CASA's exact
/// `StokesImageUtil::normalizePSF` inner-1/8 window rule.
pub(super) fn normalize_psf_slice(plane: &mut ArrayD<f32>) -> Result<(), ImagerError> {
    let shape = plane.shape();
    let (nx, ny) = (shape[0], shape[1]);
    if nx < 32 || ny < 32 {
        return Err(ImagerError::Runtime(
            "Will not normalize images less than 32 pixels".into(),
        ));
    }
    let x0 = nx / 2 - nx / 16;
    let x1 = nx / 2 + nx / 16;
    let y0 = ny / 2 - ny / 16;
    let y1 = ny / 2 + ny / 16;
    let mut max_center = f32::NEG_INFINITY;
    for y in y0..=y1 {
        for x in x0..=x1 {
            let v = plane[[x, y, 0, 0]];
            if v > max_center {
                max_center = v;
            }
        }
    }
    if max_center.is_finite() && max_center != 0.0 {
        plane.mapv_inplace(|v| v / max_center);
    } else {
        plane.fill(0.0);
    }
    Ok(())
}

/// Normalize a 4D `[nx, ny, npol, nchan]` PSF cube per `(pol, chan)` plane
/// using CASA's `StokesImageUtil::normalizePSF` rule.
pub(super) fn normalize_psf_cube(cube: &mut ArrayD<f32>) -> Result<(), ImagerError> {
    let shape = cube.shape().to_vec();
    let (nx, ny, npol, nchan) = (shape[0], shape[1], shape[2], shape[3]);
    if nx < 32 || ny < 32 {
        return Err(ImagerError::Runtime(
            "Will not normalize images less than 32 pixels".into(),
        ));
    }
    let x0 = nx / 2 - nx / 16;
    let x1 = nx / 2 + nx / 16;
    let y0 = ny / 2 - ny / 16;
    let y1 = ny / 2 + ny / 16;
    for c in 0..nchan {
        for p in 0..npol {
            let mut max_center = f32::NEG_INFINITY;
            for y in y0..=y1 {
                for x in x0..=x1 {
                    let v = cube[[x, y, p, c]];
                    if v > max_center {
                        max_center = v;
                    }
                }
            }
            if max_center.is_finite() && max_center != 0.0 {
                for y in 0..ny {
                    for x in 0..nx {
                        cube[[x, y, p, c]] /= max_center;
                    }
                }
            } else {
                for y in 0..ny {
                    for x in 0..nx {
                        cube[[x, y, p, c]] = 0.0;
                    }
                }
            }
        }
    }
    Ok(())
}

pub(super) fn parent_dir(path: &Path) -> Result<&Path, ImagerError> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    if !parent.is_dir() {
        return Err(ImagerError::Runtime(format!(
            "Output parent directory does not exist: {}",
            parent.display()
        )));
    }
    Ok(parent)
}

/// Lock and validate an existing destination image BEFORE gridding, or confirm
/// that a new path can be staged safely.
pub(super) fn lock_image_target(
    path: &Path,
    expected_shape: [usize; 4],
    expected_coords: &CoordinateSystem,
) -> Result<Option<PagedImage<f32>>, ImagerError> {
    if path.is_symlink() {
        return Err(ImagerError::Runtime(format!(
            "Refusing linked product {}",
            path.display()
        )));
    }
    parent_dir(path)?;
    if !path.exists() {
        return Ok(None);
    }
    let dest = open_path(path, true).map_err(|e| ImagerError::Runtime(err(e)))?;
    if dest.shape() != expected_shape {
        return Err(ImagerError::Runtime(format!(
            "Product shape mismatch in {}: expected {:?}, found {:?}",
            path.display(),
            expected_shape,
            dest.shape()
        )));
    }
    crate::restart::check_coordinates(dest.coordinates(), expected_coords)
        .map_err(ImagerError::Runtime)?;
    if dest.default_mask_name().is_some_and(|n| n != "mask0") {
        return Err(ImagerError::Runtime(format!(
            "Refusing to overwrite a custom product mask in {}",
            path.display()
        )));
    }
    Ok(Some(dest))
}

fn write_planes_atomically(
    target: &Path,
    locked: Option<PagedImage<f32>>,
    shape: [usize; 4],
    coords: &CoordinateSystem,
    planes: &[ArrayD<f32>],
    misc_info: Option<&Record>,
) -> Result<(), ImagerError> {
    let populate = |dest: &mut PagedImage<f32>| -> Result<(), ImagerError> {
        dest.unset_default_mask()
            .map_err(|e| ImagerError::Runtime(err(e)))?;
        dest.remove_restoring_beams()
            .map_err(|e| ImagerError::Runtime(err(e)))?;
        dest.set_units("")
            .map_err(|e| ImagerError::Runtime(err(e)))?;
        dest.set_misc_info(misc_info.cloned().unwrap_or_default())
            .map_err(|e| ImagerError::Runtime(err(e)))?;
        for (c, slice) in planes.iter().enumerate() {
            dest.put_slice(slice, &[0, 0, 0, c])
                .map_err(|e| ImagerError::Runtime(err(e)))?;
        }
        dest.save().map_err(|e| ImagerError::Runtime(err(e)))
    };
    if let Some(mut dest) = locked {
        return populate(&mut dest);
    }
    let parent = parent_dir(target)?;
    let staging = tempfile::Builder::new()
        .prefix(".synthesis-")
        .tempdir_in(parent)
        .map_err(|e| ImagerError::Runtime(err(e)))?;
    let staged_path: PathBuf = staging.path().join("image");
    let mut staged = PagedImage::<f32>::create(shape.to_vec(), coords.clone(), &staged_path)
        .map_err(|e| ImagerError::Runtime(err(e)))?;
    populate(&mut staged)?;
    drop(staged);
    casa_images::ImageReplacementLock::default()
        .publish_directory(&staged_path, target)
        .map_err(|e| ImagerError::Runtime(err(e)))
}

/// Write a full 4D array atomically to `target`, updating `locked` in place when
/// it already existed, or staging in a sibling temporary directory otherwise.
pub(super) fn publish_array_atomically(
    target: &Path,
    locked: Option<PagedImage<f32>>,
    array: &ArrayD<f32>,
    coords: &CoordinateSystem,
    misc_info: Option<&Record>,
) -> Result<(), ImagerError> {
    finite(array).map_err(|e| ImagerError::Runtime(err(e)))?;
    let shape = array.shape();
    let dims = [shape[0], shape[1], shape[2], shape[3]];
    let populate = |dest: &mut PagedImage<f32>| -> Result<(), ImagerError> {
        dest.unset_default_mask()
            .map_err(|e| ImagerError::Runtime(err(e)))?;
        dest.remove_restoring_beams()
            .map_err(|e| ImagerError::Runtime(err(e)))?;
        dest.set_units("")
            .map_err(|e| ImagerError::Runtime(err(e)))?;
        dest.set_misc_info(misc_info.cloned().unwrap_or_default())
            .map_err(|e| ImagerError::Runtime(err(e)))?;
        for c in 0..dims[3] {
            let mut slice = ArrayD::<f32>::zeros(IxDyn(&[dims[0], dims[1], dims[2], 1]));
            for p in 0..dims[2] {
                for y in 0..dims[1] {
                    for x in 0..dims[0] {
                        slice[[x, y, p, 0]] = array[[x, y, p, c]];
                    }
                }
            }
            dest.put_slice(&slice, &[0, 0, 0, c])
                .map_err(|e| ImagerError::Runtime(err(e)))?;
        }
        dest.save().map_err(|e| ImagerError::Runtime(err(e)))
    };
    if let Some(mut dest) = locked {
        return populate(&mut dest);
    }
    let parent = parent_dir(target)?;
    let staging = tempfile::Builder::new()
        .prefix(".synthesis-")
        .tempdir_in(parent)
        .map_err(|e| ImagerError::Runtime(err(e)))?;
    let staged_path = staging.path().join("image");
    let mut staged = PagedImage::<f32>::create(dims.to_vec(), coords.clone(), &staged_path)
        .map_err(|e| ImagerError::Runtime(err(e)))?;
    populate(&mut staged)?;
    drop(staged);
    casa_images::ImageReplacementLock::default()
        .publish_directory(&staged_path, target)
        .map_err(|e| ImagerError::Runtime(err(e)))
}
