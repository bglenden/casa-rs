// SPDX-License-Identifier: LGPL-3.0-or-later

//! Mask regridding and 1/0 boolean normalization helpers for `makemask`.

use std::path::Path;

use casa_coordinates::{CoordinateSystem, CoordinateType};
use casa_core::ArrayD;
use casa_images::resample::RegridMethod;
use casa_images::{AnyPagedImage, ImageError, PagedImage, TempImage, TempStoragePolicy};
use ndarray::{IxDyn, ShapeBuilder};

use crate::RegridTemplate;
use crate::regrid::{ImageToolSampling, TaskRegridOptions, regrid_task};

/// Read an internal Boolean mask from `parent:mask_name` as a float `1.0` (`true`/unmasked)
/// and `0.0` (`false`/masked) array alongside its coordinate system.
pub(super) fn extract_bool_mask_as_f32(
    parent: &Path,
    mask_name: &str,
) -> Result<(ArrayD<f32>, CoordinateSystem), ImageError> {
    let img = AnyPagedImage::open(parent)?;
    let (coords, mask, names) = match &img {
        AnyPagedImage::Float32(i) => (
            i.coordinates().clone(),
            i.get_named_mask(mask_name),
            i.mask_names(),
        ),
        AnyPagedImage::Float64(i) => (
            i.coordinates().clone(),
            i.get_named_mask(mask_name),
            i.mask_names(),
        ),
        AnyPagedImage::Complex32(i) => (
            i.coordinates().clone(),
            i.get_named_mask(mask_name),
            i.mask_names(),
        ),
        AnyPagedImage::Complex64(i) => (
            i.coordinates().clone(),
            i.get_named_mask(mask_name),
            i.mask_names(),
        ),
    };
    let mask = mask.map_err(|_| {
        ImageError::InvalidMetadata(format!(
            "{mask_name} does not exist in {} - available masks: {names:?}",
            parent.display()
        ))
    })?;
    let data = mask.mapv(|b| if b { 1.0_f32 } else { 0.0_f32 });
    Ok((data, coords))
}

/// Float mask pixels, optional validity mask, and coordinates read from disk.
pub(super) struct ImageMaskData {
    pub data: ArrayD<f32>,
    pub mask: Option<ArrayD<bool>>,
    pub coords: CoordinateSystem,
}

/// Read an image mask (or real-valued image) as `f32` pixels alongside its coordinate system.
pub(super) fn read_image_mask_as_f32(path: &Path) -> Result<ImageMaskData, ImageError> {
    let img = AnyPagedImage::open(path)?;
    match &img {
        AnyPagedImage::Float32(i) => Ok(ImageMaskData {
            data: i.get()?,
            mask: i.get_mask()?,
            coords: i.coordinates().clone(),
        }),
        AnyPagedImage::Float64(i) => Ok(ImageMaskData {
            data: i.get()?.mapv(|v| v as f32),
            mask: i.get_mask()?,
            coords: i.coordinates().clone(),
        }),
        AnyPagedImage::Complex32(_) | AnyPagedImage::Complex64(_) => Err(
            ImageError::InvalidMetadata("complex mask images are not supported".into()),
        ),
    }
}

/// Regrid a float mask array from `src_coords` onto `(target_coords, target_shape)`.
///
/// Mirrors CASA `regridmask`:
/// - Patches `UNKNOWN` input telescope from `target_coords` (refusing if both are `UNKNOWN`).
/// - Regrids `[spec, dir_x, dir_y]` when `regrid_spectral && target_spec > 1 && src_spec > 1`,
///   or direction `[dir_x, dir_y]` alone otherwise.
/// - Normalizes every output pixel via `if valid && val.abs() > 0.0 { 1.0 } else { 0.0 }`.
pub(super) fn regrid_mask_array(
    src_data: &ArrayD<f32>,
    src_mask: Option<&ArrayD<bool>>,
    src_coords: &CoordinateSystem,
    target_coords: &CoordinateSystem,
    target_shape: &[usize],
    regrid_spectral: bool,
    method: RegridMethod,
) -> Result<ArrayD<f32>, ImageError> {
    let mut patched_coords = src_coords.clone();
    if patched_coords
        .obs_info()
        .telescope
        .eq_ignore_ascii_case("UNKNOWN")
    {
        let target_tel = &target_coords.obs_info().telescope;
        if target_tel.eq_ignore_ascii_case("UNKNOWN") {
            return Err(ImageError::InvalidMetadata(
                "UNKNOWN Telescope for input mask and template".into(),
            ));
        }
        patched_coords.obs_info_mut().telescope = target_tel.clone();
    }

    let src_shape = src_data.shape().to_vec();
    let mut temp = TempImage::<f32>::new(
        src_shape.clone(),
        patched_coords.clone(),
        TempStoragePolicy::Memory,
    )?;
    temp.put_slice(src_data, &vec![0; src_shape.len()])?;
    if let Some(m) = src_mask {
        temp.make_mask("mask0", true, true)?;
        temp.put_mask("mask0", m)?;
    }

    let dir_axes = direction_axes(&patched_coords)?;
    let src_spec = find_pixel_axis(&patched_coords, CoordinateType::Spectral);
    let tgt_spec = find_pixel_axis(target_coords, CoordinateType::Spectral);
    let mut axes: Vec<i64> = Vec::new();
    let do_spec = regrid_spectral
        && src_spec.is_some_and(|a| src_shape[a] > 1)
        && tgt_spec.is_some_and(|a| target_shape[a] > 1);
    if do_spec && let Some(sp) = src_spec {
        axes.push(sp as i64);
    }
    axes.push(dir_axes[0] as i64);
    axes.push(dir_axes[1] as i64);

    let mut effective_shape = src_shape.clone();
    effective_shape[dir_axes[0]] = target_shape[dir_axes[0]];
    effective_shape[dir_axes[1]] = target_shape[dir_axes[1]];
    if do_spec && let (Some(sa), Some(ta)) = (src_spec, tgt_spec) {
        effective_shape[sa] = target_shape[ta];
    }

    // Check fast identity case (same grid, same axes, same shape, no mask holes).
    let template = RegridTemplate {
        coordinates: target_coords.clone(),
        shape: effective_shape.clone(),
    };
    let shape_i64: Vec<i64> = effective_shape.iter().map(|&n| n as i64).collect();
    let decimate = {
        let min_xy = effective_shape[dir_axes[0]].min(effective_shape[dir_axes[1]]);
        if min_xy < 30 {
            (min_xy / 3).max(1) as i64
        } else {
            10
        }
    };

    let regridded = regrid_task(
        &temp,
        &template,
        TaskRegridOptions {
            axes: &axes,
            shape: &shape_i64,
            as_velocity: false,
            decimate,
            replicate: false,
            method,
            image_tool: Some(ImageToolSampling {
                force: false,
                convert_reference: true,
                shape_specified: true,
                half_turn: false,
            }),
            cancellation: None,
        },
    )?;

    let mut out = ArrayD::zeros(IxDyn(&effective_shape).f());
    for ((dst, &val), &ok) in out
        .iter_mut()
        .zip(regridded.data.iter())
        .zip(regridded.mask.iter())
    {
        *dst = if ok && val.abs() > 0.0 { 1.0 } else { 0.0 };
    }
    Ok(out)
}

pub(super) fn find_pixel_axis(coords: &CoordinateSystem, kind: CoordinateType) -> Option<usize> {
    let idx = coords.find_coordinate(kind)?;
    coords
        .coordinate_pixel_axes(idx)?
        .into_iter()
        .flatten()
        .next()
}

pub(super) fn direction_axes(coords: &CoordinateSystem) -> Result<[usize; 2], ImageError> {
    if let Some(idx) = coords.find_coordinate(CoordinateType::Direction) {
        let axes = coords.coordinate_pixel_axes(idx).unwrap_or_default();
        if let [Some(x), Some(y)] = axes.as_slice() {
            return Ok([*x, *y]);
        }
    }
    if coords.n_pixel_axes() >= 2 {
        Ok([0, 1])
    } else {
        Err(ImageError::InvalidMetadata(
            "image has fewer than 2 direction axes".into(),
        ))
    }
}

/// Write a `1.0`/`0.0` float mask image to `path`, overwriting if `path` exists.
pub(super) fn write_float_mask_image(
    path: &Path,
    coords: &CoordinateSystem,
    data: &ArrayD<f32>,
) -> Result<(), ImageError> {
    if path.exists() {
        std::fs::remove_dir_all(path)
            .map_err(|e| ImageError::Io(format!("{}: {e}", path.display())))?;
    }
    let mut image = PagedImage::<f32>::create(data.shape().to_vec(), coords.clone(), path)?;
    image.put_slice(data, &vec![0; data.ndim()])?;
    image.save()
}

/// Install a Boolean mask inside an existing image (or a copy of `template_image`),
/// preserving pixel values and setting `bmask` as the default mask.
pub(super) fn write_internal_bool_mask(
    template_image: &Path,
    out_parent: &Path,
    out_bmask: &str,
    mask_values: &ArrayD<f32>,
    is_new_parent: bool,
    overwrite: bool,
) -> Result<(), ImageError> {
    if is_new_parent {
        copy_image_dir(template_image, out_parent)?;
    }
    let bool_mask = mask_values.mapv(|v| v != 0.0);
    let mut img = AnyPagedImage::open(out_parent)?;
    let existing = match &img {
        AnyPagedImage::Float32(i) => i.mask_names(),
        AnyPagedImage::Float64(i) => i.mask_names(),
        AnyPagedImage::Complex32(i) => i.mask_names(),
        AnyPagedImage::Complex64(i) => i.mask_names(),
    };
    if existing.iter().any(|m| m == out_bmask) {
        if !is_new_parent && !overwrite {
            return Err(ImageError::InvalidMetadata(format!(
                "Internal mask,{out_bmask} exists. Please set overwrite=True."
            )));
        }
        match &mut img {
            AnyPagedImage::Float32(i) => i.remove_mask(out_bmask)?,
            AnyPagedImage::Float64(i) => i.remove_mask(out_bmask)?,
            AnyPagedImage::Complex32(i) => i.remove_mask(out_bmask)?,
            AnyPagedImage::Complex64(i) => i.remove_mask(out_bmask)?,
        }
    }
    match &mut img {
        AnyPagedImage::Float32(i) => {
            i.put_mask(out_bmask, &bool_mask)?;
            i.set_default_mask(out_bmask)?;
        }
        AnyPagedImage::Float64(i) => {
            i.put_mask(out_bmask, &bool_mask)?;
            i.set_default_mask(out_bmask)?;
        }
        AnyPagedImage::Complex32(i) => {
            i.put_mask(out_bmask, &bool_mask)?;
            i.set_default_mask(out_bmask)?;
        }
        AnyPagedImage::Complex64(i) => {
            i.put_mask(out_bmask, &bool_mask)?;
            i.set_default_mask(out_bmask)?;
        }
    }
    img.save()
}

pub(super) fn copy_image_dir(src: &Path, dst: &Path) -> Result<(), ImageError> {
    if dst.exists() {
        std::fs::remove_dir_all(dst)
            .map_err(|e| ImageError::Io(format!("{}: {e}", dst.display())))?;
    }
    copy_dir_recursive(src, dst)
}

fn copy_dir_recursive(src: &Path, dst: &Path) -> Result<(), ImageError> {
    std::fs::create_dir_all(dst).map_err(|e| ImageError::Io(format!("{}: {e}", dst.display())))?;
    for entry in
        std::fs::read_dir(src).map_err(|e| ImageError::Io(format!("{}: {e}", src.display())))?
    {
        let entry = entry.map_err(|e| ImageError::Io(e.to_string()))?;
        let ty = entry
            .file_type()
            .map_err(|e| ImageError::Io(e.to_string()))?;
        let to = dst.join(entry.file_name());
        if ty.is_dir() {
            copy_dir_recursive(&entry.path(), &to)?;
        } else {
            std::fs::copy(entry.path(), &to)
                .map_err(|e| ImageError::Io(format!("{}: {e}", to.display())))?;
        }
    }
    Ok(())
}
