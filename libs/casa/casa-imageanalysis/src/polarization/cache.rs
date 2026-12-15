// SPDX-License-Identifier: LGPL-3.0-or-later

//! Cached single-pass Stokes plane extraction and direct slice access for `imagepol`.

use std::sync::{Arc, Mutex};
use std::time::SystemTime;

use casa_coordinates::{CoordinateSystem, StokesCoordinate, StokesType};
use casa_core::ArrayD;
use ndarray::{Axis, IxDyn, ShapeBuilder};

use super::stokes::{
    ExtractedStokes, PolComponent, check_beams_equal_across_stokes, handle_image_info,
    into_fortran_array, read_handle_f32_and_info, single_stokes_image_info, stokes_axis_and_types,
};
use crate::analysis::imsubimage::{
    ImageRegionSection, SubimageOptions, SubimagePlan, SubimageRegion,
};
use crate::tool::{ImageHandle, Storage};
use crate::with_image_storage as with_storage;
use casa_images::{ImageError, ImageInfo, ImageInterface, TempImage, TempStoragePolicy};

const MAX_FULL_CACHE_ELEMS: usize = 32_000_000;

#[derive(Default)]
pub(super) struct PolCache {
    stamp: Option<Option<SystemTime>>,
    info: Option<ImageInfo>,
    planes: [Option<Arc<ExtractedStokes>>; 4],
    sigmas: [Option<(f64, f64)>; 4],
}

impl PolCache {
    pub(super) fn clear(&mut self) {
        *self = Self::default();
    }

    fn sync_stamp(&mut self, handle: &ImageHandle) {
        let current = Some(source_mtime(handle));
        if self.stamp != current {
            self.clear();
            self.stamp = current;
        }
    }
}

pub(super) struct PolSource<'a> {
    pub handle: &'a ImageHandle,
    cache: Option<&'a Mutex<PolCache>>,
}

impl<'a> PolSource<'a> {
    pub(super) fn with_cache(handle: &'a ImageHandle, cache: &'a Mutex<PolCache>) -> Self {
        Self {
            handle,
            cache: Some(cache),
        }
    }

    pub(super) fn uncached(handle: &'a ImageHandle) -> Self {
        Self {
            handle,
            cache: None,
        }
    }

    pub(super) fn info(&self) -> Result<ImageInfo, ImageError> {
        if let Some(cache_mtx) = self.cache {
            let mut guard = cache_mtx.lock().unwrap();
            guard.sync_stamp(self.handle);
            if let Some(info) = &guard.info {
                return Ok(info.clone());
            }
            let info = handle_image_info(self.handle)?;
            guard.info = Some(info.clone());
            return Ok(info);
        }
        handle_image_info(self.handle)
    }

    pub(super) fn cached_sigma(
        &self,
        which: PolComponent,
        clip: f64,
        compute: impl FnOnce(&ExtractedStokes) -> Result<f64, ImageError>,
    ) -> Result<f64, ImageError> {
        let slot = which.slot();
        if let Some(cache_mtx) = self.cache {
            let guard = cache_mtx.lock().unwrap();
            if let Some((c, sig)) = guard.sigmas[slot]
                && guard.stamp == Some(source_mtime(self.handle))
                && (c - clip).abs() == 0.0
            {
                return Ok(sig);
            }
        }
        let (plane, _, _, _) = self.get_plane(which, None, None, false)?;
        let sig = compute(&plane)?;
        if let Some(cache_mtx) = self.cache {
            let mut guard = cache_mtx.lock().unwrap();
            guard.sync_stamp(self.handle);
            guard.sigmas[slot] = Some((clip, sig));
        }
        Ok(sig)
    }

    pub(super) fn get_plane(
        &self,
        which: PolComponent,
        region: Option<&str>,
        mask_expr: Option<&str>,
        stretch: bool,
    ) -> Result<(Arc<ExtractedStokes>, CoordinateSystem, String, ImageInfo), ImageError> {
        let has_region = region.is_some_and(|r| !r.trim().is_empty());
        if !has_region && let Some(cache_mtx) = self.cache {
            let mut guard = cache_mtx.lock().unwrap();
            guard.sync_stamp(self.handle);
            if let Some(plane) = guard.planes[which.slot()].clone() {
                let coords = self.handle.coordinates().clone();
                let (coord_idx, _, _) = stokes_axis_and_types(&coords)?;
                let mut out_coords = coords;
                out_coords.replace_coordinate(
                    coord_idx,
                    StokesCoordinate::new(vec![which.stokes_type()]),
                );
                let info = if let Some(info) = &guard.info {
                    info.clone()
                } else {
                    let info = handle_image_info(self.handle)?;
                    guard.info = Some(info.clone());
                    info
                };
                let out_info = single_stokes_image_info(&info, plane.stokes_idx_in_source);
                return Ok((plane, out_coords, self.handle.units().to_owned(), out_info));
            }
        }

        if has_region {
            return extract_stokes_plane_uncached(self.handle, which, region, mask_expr, stretch);
        }

        let (plane, out_coords, units, out_info, src_info) =
            extract_single_stokes_direct(self.handle, which)?;
        let arc = Arc::new(plane);
        if let Some(cache_mtx) = self.cache {
            let mut guard = cache_mtx.lock().unwrap();
            guard.sync_stamp(self.handle);
            guard.info = Some(src_info);
            guard.planes[which.slot()] = Some(Arc::clone(&arc));
        }
        Ok((arc, out_coords, units, out_info))
    }

    pub(super) fn warm_planes(&self, comps: &[PolComponent]) -> Result<(), ImageError> {
        let Some(cache_mtx) = self.cache else {
            return Ok(());
        };
        let nelems: usize = self.handle.shape().iter().product();
        if nelems > MAX_FULL_CACHE_ELEMS {
            return Ok(());
        }
        let mut guard = cache_mtx.lock().unwrap();
        guard.sync_stamp(self.handle);
        let (_, stokes_axis, types) = stokes_axis_and_types(self.handle.coordinates())?;
        let missing_present = comps
            .iter()
            .filter(|c| types.contains(&c.stokes_type()) && guard.planes[c.slot()].is_none())
            .count();
        if missing_present < 2 {
            return Ok(());
        }
        drop(guard);

        let (data, mask, info) = read_handle_f32_and_info(self.handle)?;
        let mut extracted: [Option<Arc<ExtractedStokes>>; 4] = Default::default();
        for comp in [
            PolComponent::I,
            PolComponent::Q,
            PolComponent::U,
            PolComponent::V,
        ] {
            if let Some(pos) = types.iter().position(|&t| t == comp.stokes_type())
                && pos < self.handle.shape()[stokes_axis]
            {
                let p_data = slice_stokes_axis(&data, stokes_axis, pos);
                let p_mask = mask
                    .as_ref()
                    .map(|m| slice_stokes_axis(m, stokes_axis, pos));
                extracted[comp.slot()] = Some(Arc::new(ExtractedStokes {
                    data: p_data,
                    mask: p_mask,
                    stokes_idx_in_source: pos,
                }));
            }
        }
        let mut guard = cache_mtx.lock().unwrap();
        guard.sync_stamp(self.handle);
        guard.info = Some(info);
        for (slot, item) in extracted.into_iter().enumerate() {
            if guard.planes[slot].is_none() {
                guard.planes[slot] = item;
            }
        }
        Ok(())
    }
}

fn slice_stokes_axis<T: Copy + Default>(
    arr: &ArrayD<T>,
    stokes_axis: usize,
    pos: usize,
) -> ArrayD<T> {
    let view = arr.slice_axis(Axis(stokes_axis), ndarray::Slice::from(pos..=pos));
    let mut out = ArrayD::from_elem(IxDyn(view.shape()).f(), T::default());
    out.assign(&view);
    out
}

fn source_mtime(handle: &ImageHandle) -> Option<SystemTime> {
    let path = handle.path()?;
    let target = if path.is_file() {
        path.to_path_buf()
    } else {
        path.join("table.dat")
    };
    std::fs::metadata(target).and_then(|m| m.modified()).ok()
}

fn extract_single_stokes_direct(
    handle: &ImageHandle,
    which: PolComponent,
) -> Result<
    (
        ExtractedStokes,
        CoordinateSystem,
        String,
        ImageInfo,
        ImageInfo,
    ),
    ImageError,
> {
    let full_coords = handle.coordinates().clone();
    let (coord_idx, stokes_axis, types) = stokes_axis_and_types(&full_coords)?;
    let target_stokes = which.stokes_type();
    let stokes_pos = types
        .iter()
        .position(|&t| t == target_stokes)
        .ok_or_else(|| {
            ImageError::InvalidMetadata(format!(
                "Image does not contain Stokes {}",
                target_stokes.name()
            ))
        })?;
    let shape = handle.shape();
    if stokes_pos >= shape[stokes_axis] {
        return Err(ImageError::InvalidMetadata(format!(
            "Stokes index {stokes_pos} out of bounds"
        )));
    }
    let mut start = vec![0; shape.len()];
    start[stokes_axis] = stokes_pos;
    let mut count = shape.to_vec();
    count[stokes_axis] = 1;
    let stride = vec![1; shape.len()];

    let (data, mask, info) = match handle {
        ImageHandle::Float(s) => s.with_float_view(|img| {
            Ok::<_, ImageError>((
                img.get_slice(&start, &count, &stride)?,
                img.get_mask_slice(&start, &count, &stride)?,
                img.image_info()?,
            ))
        })?,
        ImageHandle::Double(s) => with_storage!(s, img => {
            Ok::<_, ImageError>((
                img.get_slice(&start, &count)?.mapv(|v| v as f32),
                img.get_mask_slice(&start, &count, &stride)?,
                img.image_info()?,
            ))
        })?,
        ImageHandle::Complex(_) | ImageHandle::DComplex(_) => {
            return Err(ImageError::InvalidMetadata(
                "imagepol requires real-valued pixel images".into(),
            ));
        }
    };

    let mut out_coords = full_coords;
    out_coords.replace_coordinate(coord_idx, StokesCoordinate::new(vec![target_stokes]));
    let out_info = single_stokes_image_info(&info, stokes_pos);
    Ok((
        ExtractedStokes {
            data: into_fortran_array(data),
            mask: mask.map(into_fortran_array),
            stokes_idx_in_source: stokes_pos,
        },
        out_coords,
        handle.units().to_owned(),
        out_info,
        info,
    ))
}

fn extract_stokes_plane_uncached(
    handle: &ImageHandle,
    which: PolComponent,
    region: Option<&str>,
    _mask_expr: Option<&str>,
    _stretch: bool,
) -> Result<(Arc<ExtractedStokes>, CoordinateSystem, String, ImageInfo), ImageError> {
    let reg_str = region.map(str::trim).unwrap_or("");
    if reg_str.is_empty() {
        let (plane, coords, units, info, _) = extract_single_stokes_direct(handle, which)?;
        return Ok((Arc::new(plane), coords, units, info));
    }

    match handle {
        ImageHandle::Float(Storage::Paged(img)) => {
            extract_region_from_image(img.as_ref(), which, reg_str)
        }
        ImageHandle::Float(Storage::Temp {
            image, fits: None, ..
        }) => extract_region_from_image(image.as_ref(), which, reg_str),
        _ => {
            let f32_img = as_f32_temp_image(handle)?;
            extract_region_from_image(&f32_img, which, reg_str)
        }
    }
}

fn extract_region_from_image<I: ImageInterface<f32>>(
    img: &I,
    which: PolComponent,
    reg_str: &str,
) -> Result<(Arc<ExtractedStokes>, CoordinateSystem, String, ImageInfo), ImageError> {
    let full_coords = img.coordinates().clone();
    let (coord_idx, stokes_axis, types) = stokes_axis_and_types(&full_coords)?;
    let target_stokes = which.stokes_type();
    let stokes_pos = types
        .iter()
        .position(|&t| t == target_stokes)
        .ok_or_else(|| {
            ImageError::InvalidMetadata(format!(
                "Image does not contain Stokes {}",
                target_stokes.name()
            ))
        })?;
    let info = img.image_info()?;
    if stokes_pos >= img.shape()[stokes_axis] {
        return Err(ImageError::InvalidMetadata(format!(
            "Stokes index {stokes_pos} out of bounds"
        )));
    }
    let plan = SubimagePlan::new(
        img,
        None,
        SubimageOptions {
            region: Some(SubimageRegion::Text(reg_str)),
            dropdeg: false,
            keepaxes: &[],
        },
    )?;
    let section = ImageRegionSection::resolve(img, Some(SubimageRegion::Text(reg_str)), true)?;
    let slice_data = img.get_slice(&section.start, &section.count, &section.stride)?;
    let slice_mask = super::stokes::combine_masks(
        img.get_mask_slice(&section.start, &section.count, &section.stride)?,
        section.membership,
    );
    let plane_data = slice_stokes_axis(&slice_data, stokes_axis, stokes_pos);
    let plane_mask = slice_mask.map(|m| slice_stokes_axis(&m, stokes_axis, stokes_pos));
    let mut out_coords = plan.coordinates.clone();
    out_coords.replace_coordinate(coord_idx, StokesCoordinate::new(vec![target_stokes]));
    let out_info = single_stokes_image_info(&info, stokes_pos);
    Ok((
        Arc::new(ExtractedStokes {
            data: plane_data,
            mask: plane_mask,
            stokes_idx_in_source: stokes_pos,
        }),
        out_coords,
        img.units().to_owned(),
        out_info,
    ))
}

fn as_f32_temp_image(handle: &ImageHandle) -> Result<TempImage<f32>, ImageError> {
    let shape = handle.shape().to_vec();
    let coords = handle.coordinates().clone();
    let units = handle.units().to_owned();
    let (data, mask, info) = read_handle_f32_and_info(handle)?;
    let mut tmp = TempImage::<f32>::new(shape.clone(), coords, TempStoragePolicy::Memory)?;
    tmp.put_slice(&data, &vec![0; shape.len()])?;
    if let Some(m) = mask {
        tmp.make_mask("mask0", true, true)?;
        tmp.put_mask("mask0", &m)?;
    }
    tmp.set_units(&units)?;
    tmp.set_image_info(&info)?;
    Ok(tmp)
}

pub(super) fn precheck_stokes_beams(
    source: &PolSource<'_>,
    required: &[PolComponent],
) -> Result<(), ImageError> {
    let (_, _, types) = stokes_axis_and_types(source.handle.coordinates())?;
    let mut indices = Vec::with_capacity(required.len());
    for comp in required {
        if let Some(pos) = types.iter().position(|&t| t == comp.stokes_type()) {
            indices.push(pos);
        } else {
            return Err(ImageError::InvalidMetadata(format!(
                "Image does not contain Stokes {}",
                comp.stokes_type().name()
            )));
        }
    }
    check_beams_equal_across_stokes(&source.info()?, &indices)
}

pub(super) fn precheck_stokes_beams_with_optional_v(
    source: &PolSource<'_>,
    required: &[PolComponent],
) -> Result<(), ImageError> {
    let (_, _, types) = stokes_axis_and_types(source.handle.coordinates())?;
    let mut indices = Vec::with_capacity(required.len() + 1);
    for comp in required {
        if let Some(pos) = types.iter().position(|&t| t == comp.stokes_type()) {
            indices.push(pos);
        } else {
            return Err(ImageError::InvalidMetadata(format!(
                "Image does not contain Stokes {}",
                comp.stokes_type().name()
            )));
        }
    }
    if let Some(pos) = types.iter().position(|&t| t == StokesType::V) {
        indices.push(pos);
    }
    check_beams_equal_across_stokes(&source.info()?, &indices)
}
