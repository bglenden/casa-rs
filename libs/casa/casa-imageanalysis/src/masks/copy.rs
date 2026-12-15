// SPDX-License-Identifier: LGPL-3.0-or-later

//! `makemask(mode='copy')`: copying and merging 1/0 mask images, internal T/F masks,
//! CRTF region files, and inline CRTF expressions.

use std::path::Path;

use casa_coordinates::CoordinateSystem;
use casa_core::ArrayD;
use casa_images::resample::RegridMethod;
use casa_images::{AnyPagedImage, ImageError, TempImage, TempStoragePolicy};
use ndarray::{IxDyn, ShapeBuilder, SliceInfoElem, Zip};

use super::parse::{
    MakemaskMode, MakemaskRequest, MakemaskSummary, classify_inpmasks, read_internal_mask_names,
    split_mask_target,
};
use super::regrid::{
    extract_bool_mask_as_f32, read_image_mask_as_f32, regrid_mask_array, write_float_mask_image,
    write_internal_bool_mask,
};
use crate::analysis::imsubimage::{ImageRegionSection, SubimageRegion};
use crate::regions::{from_text, from_text_file};

pub(super) fn run_copy(request: &MakemaskRequest) -> Result<MakemaskSummary, ImageError> {
    let inpimage = request
        .inpimage
        .first()
        .filter(|p| !p.as_os_str().is_empty())
        .ok_or_else(|| ImageError::InvalidMetadata("inpimage is empty".into()))?;
    if !inpimage.is_dir() {
        return Err(ImageError::Io(format!(
            "inpimage={} does not exist",
            inpimage.display()
        )));
    }
    let classified = classify_inpmasks(&request.inpmask)?;
    let (out_spec, out_parent, out_bmask, is_new_parent) =
        resolve_copy_output(inpimage, &request.output, request.overwrite)?;

    let template_path = if !is_new_parent && out_parent.is_dir() {
        out_parent.as_path()
    } else {
        inpimage.as_path()
    };
    let (target_coords, target_shape) = read_grid(template_path)?;
    let mut sum_mask = ArrayD::<f32>::zeros(IxDyn(&target_shape).f());
    let mut logs = Vec::new();

    // 1. OR all 1/0 mask images.
    for img_path in &classified.image_masks {
        let loaded = read_image_mask_as_f32(img_path)?;
        let regridded = regrid_mask_array(
            &loaded.data,
            loaded.mask.as_ref(),
            &loaded.coords,
            &target_coords,
            &target_shape,
            true,
            RegridMethod::Linear,
        )?;
        or_into(&mut sum_mask, &regridded);
    }

    // 2. OR all CRTF region files and inline CRTF expressions (rasterized on inpimage's grid).
    if !classified.region_files.is_empty() || !classified.region_texts.is_empty() {
        let (inp_coords, inp_shape) = read_grid(inpimage)?;
        let mut reg_accum = ArrayD::<f32>::zeros(IxDyn(&inp_shape).f());
        for rg_file in &classified.region_files {
            let rec = from_text_file(rg_file, &inp_shape, &inp_coords, None)?;
            let raster = rasterize_region_record(&inp_coords, &inp_shape, &rec)?;
            or_into(&mut reg_accum, &raster);
        }
        for rg_text in &classified.region_texts {
            let rec = from_text(rg_text, &inp_shape, &inp_coords, None)?;
            let raster = rasterize_region_record(&inp_coords, &inp_shape, &rec)?;
            or_into(&mut reg_accum, &raster);
        }
        let regridded = regrid_mask_array(
            &reg_accum,
            None,
            &inp_coords,
            &target_coords,
            &target_shape,
            true,
            RegridMethod::Linear,
        )?;
        or_into(&mut sum_mask, &regridded);
    }

    // 3. Merge T/F internal masks: AND with non-zero OR-combined masks, or OR if none yet.
    for (parent, bmask) in &classified.bool_masks {
        let (data, coords) = extract_bool_mask_as_f32(parent, bmask)?;
        let regridded = regrid_mask_array(
            &data,
            None,
            &coords,
            &target_coords,
            &target_shape,
            true,
            RegridMethod::Linear,
        )?;
        let any_nonzero = sum_mask.iter().any(|&v| v != 0.0);
        if any_nonzero {
            and_into(&mut sum_mask, &regridded);
        } else {
            or_into(&mut sum_mask, &regridded);
        }
        if out_parent == *inpimage && parent == inpimage && out_bmask.is_empty() {
            let mut img = AnyPagedImage::open(inpimage)?;
            match &mut img {
                AnyPagedImage::Float32(i) => i.remove_mask(bmask)?,
                AnyPagedImage::Float64(i) => i.remove_mask(bmask)?,
                AnyPagedImage::Complex32(i) => i.remove_mask(bmask)?,
                AnyPagedImage::Complex64(i) => i.remove_mask(bmask)?,
            }
            img.save()?;
        }
    }

    if out_bmask.is_empty() {
        write_float_mask_image(&out_parent, &target_coords, &sum_mask)?;
        logs.push(format!(
            "to create an output mask: {}",
            out_parent.display()
        ));
    } else {
        write_internal_bool_mask(
            inpimage,
            &out_parent,
            &out_bmask,
            &sum_mask,
            is_new_parent,
            request.overwrite,
        )?;
        logs.push(format!(
            "to create an output mask: {out_bmask} in {}",
            out_parent.display()
        ));
    }

    let (masks, default_mask) = if out_bmask.is_empty() {
        (Vec::new(), None)
    } else {
        read_internal_mask_names(&out_parent)?
    };
    Ok(MakemaskSummary {
        mode: MakemaskMode::Copy,
        output: Some(out_spec),
        masks,
        default_mask,
        logs,
    })
}

pub(super) fn resolve_copy_output(
    inpimage: &Path,
    output: &str,
    overwrite: bool,
) -> Result<(String, std::path::PathBuf, String, bool), ImageError> {
    let out_str = if output.trim().is_empty() {
        if overwrite {
            inpimage.to_string_lossy().into_owned()
        } else {
            return Err(ImageError::InvalidMetadata(
                "output is not specified. If you want to overwrite inpimage, please set overwrite=True".into(),
            ));
        }
    } else {
        output.trim().to_owned()
    };

    if Path::new(&out_str) == inpimage && !overwrite {
        return Err(ImageError::InvalidMetadata(
            "output=inpimage. If you want to overwrite inpimage, please set overwrite=True".into(),
        ));
    }

    let out_path = Path::new(&out_str);
    if out_path.is_dir() {
        if !overwrite {
            return Err(ImageError::InvalidMetadata(format!(
                "output={out_str} exists. If you want to overwrite it, please set overwrite=True"
            )));
        }
        return Ok((
            out_str.clone(),
            out_path.to_path_buf(),
            String::new(),
            false,
        ));
    }

    let (parent_s, bmask) = split_mask_target(&out_str);
    if bmask.is_empty() {
        return Ok((out_str.clone(), out_path.to_path_buf(), String::new(), true));
    }
    let bmask_owned = bmask.to_owned();
    let parent_path = Path::new(parent_s).to_path_buf();
    let parent_exists = parent_path.is_dir();
    if parent_exists {
        let (masks, _) = read_internal_mask_names(&parent_path)?;
        if masks.iter().any(|m| m == &bmask_owned) && !overwrite {
            return Err(ImageError::InvalidMetadata(format!(
                "output={out_str} exists. If you want to overwrite it, please set overwrite=True"
            )));
        }
    }
    Ok((out_str, parent_path, bmask_owned, !parent_exists))
}

pub(super) fn read_grid(path: &Path) -> Result<(CoordinateSystem, Vec<usize>), ImageError> {
    let img = AnyPagedImage::open(path)?;
    Ok((img.coordinates().clone(), img.shape().to_vec()))
}

pub(super) fn rasterize_region_record(
    coords: &CoordinateSystem,
    shape: &[usize],
    region_rec: &casa_core::RecordValue,
) -> Result<ArrayD<f32>, ImageError> {
    let temp = TempImage::<f32>::new(shape.to_vec(), coords.clone(), TempStoragePolicy::Memory)?;
    let section =
        ImageRegionSection::resolve(&temp, Some(SubimageRegion::Record(region_rec)), true)?;
    let mut out = ArrayD::<f32>::zeros(IxDyn(shape).f());
    let slices: Vec<SliceInfoElem> = section
        .start
        .iter()
        .zip(&section.count)
        .map(|(&s, &n)| SliceInfoElem::Slice {
            start: s as isize,
            end: Some((s + n) as isize),
            step: 1,
        })
        .collect();
    match section.membership {
        Some(mask) => {
            let mut view = out.slice_mut(slices.as_slice());
            Zip::from(&mut view).and(&mask).for_each(|dst, &m| {
                *dst = if m { 1.0 } else { 0.0 };
            });
        }
        None => out.slice_mut(slices.as_slice()).fill(1.0),
    }
    Ok(out)
}

pub(super) fn or_into(dst: &mut ArrayD<f32>, src: &ArrayD<f32>) {
    Zip::from(dst).and(src).for_each(|d, &s| {
        if *d > 0.0 || s > 0.0 {
            *d = 1.0;
        }
    });
}

fn and_into(dst: &mut ArrayD<f32>, src: &ArrayD<f32>) {
    Zip::from(dst).and(src).for_each(|d, &s| {
        *d = if *d != 0.0 && s != 0.0 { 1.0 } else { 0.0 };
    });
}
