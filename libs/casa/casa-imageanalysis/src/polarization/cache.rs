// SPDX-License-Identifier: LGPL-3.0-or-later

//! Cached single-pass Stokes plane extraction and direct slice access for `imagepol`.

use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::SystemTime;

use casa_coordinates::{CoordinateSystem, StokesCoordinate};
use casa_core::ArrayD;
use ndarray::{Axis, IxDyn, ShapeBuilder};

use super::sigma::normalize_clip;
use super::stokes::{
    ExtractedStokes, PolComponent, check_beams_equal_across_stokes, combine_masks,
    handle_image_info, into_fortran_array, read_handle_f32_and_info, single_stokes_image_info,
    stokes_axis_and_types, subset_single_stokes_image_info, total_pol_presence,
};
use crate::analysis::evaluate_image_tool_mask_section;
use crate::analysis::imsubimage::{
    ImageRegionSection, SubimageOptions, SubimagePlan, SubimageRegion,
};
use crate::tool::{ImageHandle, Storage};
use crate::with_image_storage as with_storage;
use casa_images::{ImageError, ImageInfo, ImageInterface, TempImage, TempStoragePolicy};

const MAX_FULL_CACHE_ELEMS: usize = 32_000_000;

#[derive(Clone, Copy, PartialEq, Eq)]
struct SourceStamp {
    file_count: usize,
    total_bytes: u64,
    latest_mtime: Option<SystemTime>,
}

#[derive(Default)]
pub(super) struct PolCache {
    stamp: Option<Option<SourceStamp>>,
    info: Option<ImageInfo>,
    planes: [Option<Arc<ExtractedStokes>>; 4],
    sigmas: [Option<(f64, f64)>; 4],
}

impl PolCache {
    pub(super) fn clear(&mut self) {
        *self = Self::default();
    }

    fn sync_stamp(&mut self, handle: &ImageHandle) {
        let current = Some(source_stamp(handle));
        if self.stamp != current {
            if self.stamp.is_some() {
                discard_paged_pixel_cache(handle);
            }
            self.clear();
            self.stamp = current;
        }
    }
}

fn discard_paged_pixel_cache(handle: &ImageHandle) {
    match handle {
        ImageHandle::Float(Storage::Paged(img)) => img.discard_clean_pixel_cache(),
        ImageHandle::Double(Storage::Paged(img)) => img.discard_clean_pixel_cache(),
        _ => {}
    }
}

pub(super) fn lock_cache(mutex: &Mutex<PolCache>) -> MutexGuard<'_, PolCache> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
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

    pub(super) fn info(&self) -> Result<ImageInfo, ImageError> {
        if let Some(cache_mtx) = self.cache {
            let mut guard = lock_cache(cache_mtx);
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
        let eff_clip = normalize_clip(clip)?;
        let slot = which.slot();
        if let Some(cache_mtx) = self.cache {
            let mut guard = lock_cache(cache_mtx);
            guard.sync_stamp(self.handle);
            if let Some((c, sig)) = guard.sigmas[slot]
                && c.to_bits() == eff_clip.to_bits()
            {
                return Ok(sig);
            }
        }
        let (plane, _, _, _) = self.get_plane(which, None, None, false)?;
        let sig = compute(&plane)?;
        if let Some(cache_mtx) = self.cache {
            let mut guard = lock_cache(cache_mtx);
            guard.sync_stamp(self.handle);
            guard.sigmas[slot] = Some((eff_clip, sig));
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
        let has_mask = mask_expr.is_some_and(|m| !m.trim().is_empty());
        if has_region {
            return extract_stokes_plane_region(self.handle, which, region, mask_expr, stretch);
        }
        let (plane, coords, units, info) = self.get_full_plane(which)?;
        if !has_mask {
            return Ok((plane, coords, units, info));
        }
        let shape = self.handle.shape();
        let (_, stokes_axis, _) = stokes_axis_and_types(self.handle.coordinates())?;
        let mut start = vec![0; shape.len()];
        start[stokes_axis] = plane.stokes_idx_in_source;
        let mut count = shape.to_vec();
        count[stokes_axis] = 1;
        let stride = vec![1; shape.len()];
        let expr_mask = evaluate_mask_section(
            mask_expr,
            shape,
            self.handle.coordinates(),
            &start,
            &count,
            &stride,
            stretch,
        )?;
        let combined = combine_masks(plane.mask.clone(), expr_mask).map(into_fortran_array);
        let masked_plane = Arc::new(ExtractedStokes {
            data: plane.data.clone(),
            mask: combined,
            stokes_idx_in_source: plane.stokes_idx_in_source,
        });
        Ok((masked_plane, coords, units, info))
    }

    fn get_full_plane(
        &self,
        which: PolComponent,
    ) -> Result<(Arc<ExtractedStokes>, CoordinateSystem, String, ImageInfo), ImageError> {
        if let Some(cache_mtx) = self.cache {
            let mut guard = lock_cache(cache_mtx);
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
                let out_info = single_stokes_image_info(&info, plane.stokes_idx_in_source)?;
                return Ok((plane, out_coords, self.handle.units().to_owned(), out_info));
            }
        }

        let (plane, out_coords, units, out_info, src_info) =
            extract_single_stokes_direct(self.handle, which)?;
        let arc = Arc::new(plane);
        if let Some(cache_mtx) = self.cache {
            let mut guard = lock_cache(cache_mtx);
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
        let Some(nelems) = self
            .handle
            .shape()
            .iter()
            .try_fold(1usize, |acc, &dim| acc.checked_mul(dim))
        else {
            return Ok(());
        };
        if nelems > MAX_FULL_CACHE_ELEMS {
            return Ok(());
        }
        let mut guard = lock_cache(cache_mtx);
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
        let mut guard = lock_cache(cache_mtx);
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

fn fold_file_meta(stamp: &mut SourceStamp, path: &Path) {
    let Ok(meta) = std::fs::metadata(path) else {
        return;
    };
    if !meta.is_file() {
        return;
    }
    stamp.file_count += 1;
    stamp.total_bytes = stamp.total_bytes.saturating_add(meta.len());
    if let Ok(mtime) = meta.modified() {
        stamp.latest_mtime = Some(match stamp.latest_mtime {
            Some(prev) => prev.max(mtime),
            None => mtime,
        });
    }
}

fn fold_table_dir(stamp: &mut SourceStamp, dir: &Path) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        if name_str == "table.dat" || name_str.starts_with("table.f") {
            fold_file_meta(stamp, &entry.path());
        }
    }
}

fn source_stamp(handle: &ImageHandle) -> Option<SourceStamp> {
    let path = handle.path()?;
    let mut stamp = SourceStamp {
        file_count: 0,
        total_bytes: 0,
        latest_mtime: None,
    };
    if path.is_file() {
        fold_file_meta(&mut stamp, path);
    } else if path.is_dir() {
        fold_table_dir(&mut stamp, path);
        if let Ok(entries) = std::fs::read_dir(path) {
            for entry in entries.flatten() {
                let p = entry.path();
                if p.is_dir() && p.join("table.dat").is_file() {
                    fold_table_dir(&mut stamp, &p);
                }
            }
        }
    }
    (stamp.file_count > 0).then_some(stamp)
}

fn normalize_mask_expr(raw: &str) -> String {
    let trimmed = raw.trim();
    if Path::new(trimmed).exists() {
        format!("\"{trimmed}\"")
    } else if let Some((left, _)) = trimmed.split_once(':')
        && !trimmed.contains([' ', '>', '<', '=', '!', '&', '|', '(', ')'])
        && Path::new(left).exists()
    {
        format!("mask(\"{trimmed}\")")
    } else if let Some(operator) = trimmed.find(['<', '>', '=', '!'])
        && let (name, suffix) = trimmed.split_at(operator)
        && Path::new(name.trim()).exists()
    {
        format!("\"{}\"{suffix}", name.trim())
    } else {
        trimmed.to_string()
    }
}

fn evaluate_mask_section(
    mask_expr: Option<&str>,
    shape: &[usize],
    coords: &CoordinateSystem,
    start: &[usize],
    count: &[usize],
    stride: &[usize],
    stretch: bool,
) -> Result<Option<ArrayD<bool>>, ImageError> {
    let Some(raw) = mask_expr.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    let expr = normalize_mask_expr(raw);
    let evaluated =
        evaluate_image_tool_mask_section(&expr, shape, coords, (start, count, stride), stretch)?;
    Ok(Some(into_fortran_array(evaluated)))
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
    let out_info = single_stokes_image_info(&info, stokes_pos)?;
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

fn extract_stokes_plane_region(
    handle: &ImageHandle,
    which: PolComponent,
    region: Option<&str>,
    mask_expr: Option<&str>,
    stretch: bool,
) -> Result<(Arc<ExtractedStokes>, CoordinateSystem, String, ImageInfo), ImageError> {
    let reg_str = region.map(str::trim).unwrap_or("");
    match handle {
        ImageHandle::Float(Storage::Paged(img)) => {
            extract_region_from_image(img.as_ref(), which, reg_str, mask_expr, stretch)
        }
        ImageHandle::Float(Storage::Temp {
            image, fits: None, ..
        }) => extract_region_from_image(image.as_ref(), which, reg_str, mask_expr, stretch),
        _ => {
            let f32_img = as_f32_temp_image(handle)?;
            extract_region_from_image(&f32_img, which, reg_str, mask_expr, stretch)
        }
    }
}

fn extract_region_from_image<I: ImageInterface<f32>>(
    img: &I,
    which: PolComponent,
    reg_str: &str,
    mask_expr: Option<&str>,
    stretch: bool,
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
    let s_start = section.start[stokes_axis];
    let s_count = section.count[stokes_axis];
    let s_stride = section.stride[stokes_axis];
    let Some(local_stokes_pos) = stokes_pos
        .checked_sub(s_start)
        .filter(|&d| s_stride > 0 && d % s_stride == 0)
        .map(|d| d / s_stride)
        .filter(|&idx| idx < s_count)
    else {
        return Err(ImageError::InvalidMetadata(format!(
            "Selected region does not contain Stokes {}",
            target_stokes.name()
        )));
    };

    let mut plane_start = section.start.clone();
    plane_start[stokes_axis] = stokes_pos;
    let mut plane_count = section.count.clone();
    plane_count[stokes_axis] = 1;
    let mut plane_stride = section.stride.clone();
    plane_stride[stokes_axis] = 1;

    let plane_data =
        into_fortran_array(img.get_slice(&plane_start, &plane_count, &plane_stride)?);
    let img_mask = img
        .get_mask_slice(&plane_start, &plane_count, &plane_stride)?
        .map(into_fortran_array);
    let reg_mask = section
        .membership
        .map(|m| slice_stokes_axis(&m, stokes_axis, local_stokes_pos));
    let expr_mask = evaluate_mask_section(
        mask_expr,
        img.shape(),
        &full_coords,
        &plane_start,
        &plane_count,
        &plane_stride,
        stretch,
    )?;
    let plane_mask =
        combine_masks(combine_masks(img_mask, reg_mask), expr_mask).map(into_fortran_array);

    let mut out_coords = plan.coordinates.clone();
    out_coords.replace_coordinate(coord_idx, StokesCoordinate::new(vec![target_stokes]));
    let out_info = subset_single_stokes_image_info(
        &info,
        &full_coords,
        &section.start,
        &section.count,
        &section.stride,
        stokes_pos,
    )?;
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

pub(super) fn precheck_total_pol_beams(
    source: &PolSource<'_>,
    include_i: bool,
) -> Result<(), ImageError> {
    let (_, _, types) = stokes_axis_and_types(source.handle.coordinates())?;
    let (has_qu, has_v) = total_pol_presence(&types)?;
    let mut required = Vec::with_capacity(4);
    if include_i {
        required.push(PolComponent::I);
    }
    if has_qu {
        required.extend([PolComponent::Q, PolComponent::U]);
    }
    if has_v {
        required.push(PolComponent::V);
    }
    precheck_stokes_beams(source, &required)
}
