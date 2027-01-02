// SPDX-License-Identifier: LGPL-3.0-or-later

//! Stokes extraction, linear/total polarized products, complex polarization,
//! and synthetic `imagepoltestimage` generation.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};

use casa_coordinates::{
    CoordinateModel, CoordinateSystem, CoordinateType, DirectionCoordinate, Projection,
    ProjectionType, SpectralCoordinate, StokesCoordinate, StokesType,
};
use casa_core::ArrayD;
use casa_core::measures::direction::DirectionRef;
use casa_core::measures::frequency::FrequencyRef;
use casa_core::quanta::{Quantity, Unit};
use ndarray::{IxDyn, ShapeBuilder, Zip};
use num_complex::Complex32;
use rayon::prelude::*;

use super::cache::{PolSource, precheck_stokes_beams, precheck_total_pol_beams};
use super::sigma::{normalize_clip, resolve_sigma};
use crate::tool::{ImageHandle, Storage};
use crate::with_image_storage as with_storage;
use casa_images::{ImageBeamSet, ImageError, ImageInfo, ImagePixel};

pub(super) const SPEED_OF_LIGHT_M_S: f64 = 299_792_458.0;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum PolComponent {
    I,
    Q,
    U,
    V,
}

impl PolComponent {
    pub(super) fn parse(which: &str) -> Result<Self, ImageError> {
        match which.trim().to_ascii_uppercase().as_str() {
            "I" => Ok(Self::I),
            "Q" => Ok(Self::Q),
            "U" => Ok(Self::U),
            "V" => Ok(Self::V),
            _ => Err(ImageError::InvalidMetadata(format!(
                "invalid Stokes parameter {which:?}; expected I, Q, U, or V"
            ))),
        }
    }

    pub(super) fn stokes_type(self) -> StokesType {
        match self {
            Self::I => StokesType::I,
            Self::Q => StokesType::Q,
            Self::U => StokesType::U,
            Self::V => StokesType::V,
        }
    }

    pub(super) const fn slot(self) -> usize {
        match self {
            Self::I => 0,
            Self::Q => 1,
            Self::U => 2,
            Self::V => 3,
        }
    }
}

/// Extracted single-Stokes cube (Stokes axis collapsed to length 1).
pub(super) struct ExtractedStokes {
    pub data: ArrayD<f32>,
    pub mask: Option<ArrayD<bool>>,
    pub stokes_idx_in_source: usize,
}

/// Inspect Stokes axis index and coordinates.
pub(super) fn stokes_axis_and_types(
    coords: &CoordinateSystem,
) -> Result<(usize, usize, Vec<StokesType>), ImageError> {
    let coord_idx = coords
        .find_coordinate(CoordinateType::Stokes)
        .ok_or_else(|| ImageError::InvalidMetadata("Image has no Stokes axis".into()))?;
    let axes = coords.coordinate_pixel_axes(coord_idx).unwrap_or_default();
    let Some(Some(pixel_axis)) = axes.first().copied() else {
        return Err(ImageError::InvalidMetadata(
            "Stokes coordinate has no pixel axis".into(),
        ));
    };
    let CoordinateModel::Stokes(stokes) = coords.coordinate(coord_idx) else {
        return Err(ImageError::InvalidMetadata(
            "Expected Stokes coordinate".into(),
        ));
    };
    Ok((coord_idx, pixel_axis, stokes.stokes().to_vec()))
}

/// Validate that a coordinate system has a usable Stokes axis for `imagepol`.
pub(super) fn validate_stokes_for_imagepol(coords: &CoordinateSystem) -> Result<(), ImageError> {
    let (_, _, types) = stokes_axis_and_types(coords)?;
    let _ = total_pol_presence(&types)?;
    Ok(())
}

/// Return `(has_q_and_u, has_v)` or error if Stokes has only one of Q/U or none of Q/U/V.
pub(super) fn total_pol_presence(types: &[StokesType]) -> Result<(bool, bool), ImageError> {
    let has_q = types.contains(&StokesType::Q);
    let has_u = types.contains(&StokesType::U);
    let has_v = types.contains(&StokesType::V);
    if has_q ^ has_u {
        return Err(ImageError::InvalidMetadata(
            "This Stokes coordinate has only one of Q and U. This is not useful".into(),
        ));
    }
    if !has_q && !has_v {
        return Err(ImageError::InvalidMetadata(
            "This image has no Stokes Q, U, nor V. This is not useful".into(),
        ));
    }
    Ok((has_q && has_u, has_v))
}

/// Verify that all required Stokes planes have identical restoring beams per channel.
pub(super) fn check_beams_equal_across_stokes(
    info: &ImageInfo,
    stokes_indices: &[usize],
) -> Result<(), ImageError> {
    let beams = &info.beam_set;
    if !beams.is_multi() || beams.n_stokes() <= 1 {
        return Ok(());
    }
    let Some(&first_s) = stokes_indices.first() else {
        return Ok(());
    };
    if stokes_indices.iter().any(|&s| s >= beams.n_stokes()) {
        return Err(ImageError::InvalidMetadata(
            "beam set Stokes dimension is smaller than required Stokes index".into(),
        ));
    }
    for chan in 0..beams.n_channels() {
        let ref_beam = beams.beam(chan, first_s);
        for &s in &stokes_indices[1..] {
            if beams.beam(chan, s) != ref_beam {
                return Err(ImageError::InvalidMetadata(
                    "This image has different beams for the different Stokes planes".into(),
                ));
            }
        }
    }
    Ok(())
}

pub(super) fn single_stokes_image_info(
    info: &ImageInfo,
    stokes_pos: usize,
) -> Result<ImageInfo, ImageError> {
    let mut out = info.clone();
    if out.beam_set.is_multi() {
        let channels: Vec<usize> = (0..out.beam_set.n_channels()).collect();
        let stokes_sel = [if out.beam_set.n_stokes() == 1 {
            0
        } else {
            stokes_pos
        }];
        out.beam_set = out.beam_set.subset(&channels, &stokes_sel)?;
    }
    Ok(out)
}

pub(super) fn subset_single_stokes_image_info(
    info: &ImageInfo,
    coords: &CoordinateSystem,
    start: &[usize],
    count: &[usize],
    stride: &[usize],
    stokes_pos: usize,
) -> Result<ImageInfo, ImageError> {
    let mut out = info.clone();
    if !out.beam_set.is_multi() {
        return Ok(out);
    }
    let nchan = out.beam_set.n_channels();
    let channels: Vec<usize> = if nchan > 1
        && let Some(spec_idx) = coords.find_coordinate(CoordinateType::Spectral)
        && let Some(Some(spec_axis)) = coords
            .coordinate_pixel_axes(spec_idx)
            .and_then(|axes| axes.first().copied())
    {
        (0..count[spec_axis])
            .map(|k| start[spec_axis] + k * stride[spec_axis])
            .collect()
    } else {
        (0..nchan).collect()
    };
    let stokes_sel = [if out.beam_set.n_stokes() == 1 {
        0
    } else {
        stokes_pos
    }];
    out.beam_set = out.beam_set.subset(&channels, &stokes_sel)?;
    Ok(out)
}

pub(super) fn replace_stokes_label(
    coords: &mut CoordinateSystem,
    stokes_type: StokesType,
) -> Result<(), ImageError> {
    let (coord_idx, _, _) = stokes_axis_and_types(coords)?;
    coords.replace_coordinate(coord_idx, StokesCoordinate::new(vec![stokes_type]));
    Ok(())
}

pub(super) fn same_contiguous_layout<A, B>(a: &ArrayD<A>, b: &ArrayD<B>) -> bool {
    a.shape() == b.shape()
        && a.strides() == b.strides()
        && a.as_slice_memory_order().is_some()
        && b.as_slice_memory_order().is_some()
}

fn is_fortran_contiguous<T>(arr: &ArrayD<T>) -> bool {
    if arr.as_slice_memory_order().is_none() {
        return false;
    }
    let mut expected = 1isize;
    for (&len, &stride) in arr.shape().iter().zip(arr.strides()) {
        if len > 1 && stride != expected {
            return false;
        }
        expected = expected.saturating_mul(len as isize);
    }
    true
}

pub(super) fn into_fortran_array<T: Copy + Default>(arr: ArrayD<T>) -> ArrayD<T> {
    if is_fortran_contiguous(&arr) {
        return arr;
    }
    let mut out = ArrayD::from_elem(IxDyn(arr.shape()).f(), T::default());
    out.assign(&arr);
    out
}

pub(super) type HandleF32Data = (ArrayD<f32>, Option<ArrayD<bool>>, ImageInfo);

pub(super) fn read_handle_f32_and_info(handle: &ImageHandle) -> Result<HandleF32Data, ImageError> {
    match handle {
        ImageHandle::Float(storage) => {
            storage.with_float_view(|img| Ok((img.get()?, img.get_mask()?, img.image_info()?)))
        }
        ImageHandle::Double(storage) => with_storage!(storage, img => {
            Ok((img.get()?.mapv(|v| v as f32), img.get_mask()?, img.image_info()?))
        }),
        ImageHandle::Complex(_) | ImageHandle::DComplex(_) => Err(ImageError::InvalidMetadata(
            "imagepol requires real-valued pixel images".into(),
        )),
    }
}

pub(super) fn handle_image_info(handle: &ImageHandle) -> Result<ImageInfo, ImageError> {
    match handle {
        ImageHandle::Float(s) => s.with_float_view(|img| img.image_info()),
        ImageHandle::Double(s) => with_storage!(s, img => img.image_info()),
        ImageHandle::Complex(s) => with_storage!(s, img => img.image_info()),
        ImageHandle::DComplex(s) => with_storage!(s, img => img.image_info()),
    }
}

fn normalized_path_key(path: &Path) -> PathBuf {
    if let Ok(canon) = std::fs::canonicalize(path) {
        return canon;
    }
    let abs = if path.is_absolute() {
        path.to_path_buf()
    } else if let Ok(cwd) = std::env::current_dir() {
        cwd.join(path)
    } else {
        path.to_path_buf()
    };
    if let (Some(parent), Some(name)) = (abs.parent(), abs.file_name())
        && let Ok(canon_parent) = std::fs::canonicalize(parent)
    {
        return canon_parent.join(name);
    }
    abs
}

pub(super) fn ensure_output_paths_valid(
    outputs: &[&Path],
    inputs: &[&Path],
) -> Result<(), ImageError> {
    let input_keys: Vec<PathBuf> = inputs
        .iter()
        .filter(|p| !p.as_os_str().is_empty())
        .map(|p| normalized_path_key(p))
        .collect();
    let mut output_keys: Vec<PathBuf> = Vec::with_capacity(outputs.len());
    for out in outputs {
        if out.as_os_str().is_empty() {
            continue;
        }
        let key = normalized_path_key(out);
        if input_keys.iter().any(|inp| inp == &key) {
            return Err(ImageError::InvalidMetadata(format!(
                "output path {} cannot overwrite an open input image",
                out.display()
            )));
        }
        if output_keys.iter().any(|prev| prev == &key) {
            return Err(ImageError::InvalidMetadata(format!(
                "duplicate output image path {}",
                out.display()
            )));
        }
        output_keys.push(key);
    }
    Ok(())
}

fn remove_existing_destination(path: &Path) -> Result<(), ImageError> {
    let Ok(meta) = std::fs::symlink_metadata(path) else {
        return Ok(());
    };
    let result = if meta.is_dir() {
        std::fs::remove_dir_all(path)
    } else {
        std::fs::remove_file(path)
    };
    result.map_err(|e| ImageError::Io(format!("{}: {e}", path.display())))
}

fn has_any_false(mask: &ArrayD<bool>) -> bool {
    match mask.as_slice_memory_order() {
        Some(slice) => slice.par_iter().any(|&v| !v),
        None => mask.iter().any(|&v| !v),
    }
}

fn finalize_storage_product<T: ImagePixel>(
    data: ArrayD<T>,
    mask: Option<ArrayD<bool>>,
    coords: CoordinateSystem,
    units: &str,
    info: &ImageInfo,
    dest: Option<&Path>,
) -> Result<Storage<T>, ImageError> {
    let shape = data.shape().to_vec();
    if let Some(path) = dest {
        remove_existing_destination(path)?;
    }
    let mut storage = Storage::<T>::create(shape, coords, dest, Some(&data))?;
    if let Some(m) = mask
        && has_any_false(&m)
    {
        with_storage!(&mut storage, img => {
            img.make_mask("mask0", true, true)?;
            img.put_mask("mask0", &m)?;
            Ok::<_, ImageError>(())
        })?;
    }
    with_storage!(&mut storage, img => {
        img.set_units(units)?;
        img.set_image_info(info)?;
        Ok::<_, ImageError>(())
    })?;
    storage.save()?;
    Ok(storage)
}

pub(super) fn finalize_f32_product(
    data: ArrayD<f32>,
    mask: Option<ArrayD<bool>>,
    coords: CoordinateSystem,
    units: &str,
    info: &ImageInfo,
    outfile: Option<&Path>,
) -> Result<ImageHandle, ImageError> {
    let dest = outfile.filter(|p| !p.as_os_str().is_empty());
    finalize_storage_product(data, mask, coords, units, info, dest).map(ImageHandle::Float)
}

pub(super) fn finalize_c32_product(
    data: ArrayD<Complex32>,
    mask: Option<ArrayD<bool>>,
    coords: CoordinateSystem,
    units: &str,
    info: &ImageInfo,
    outfile: &Path,
) -> Result<(), ImageError> {
    if outfile.as_os_str().is_empty() {
        return Err(ImageError::InvalidMetadata(
            "outfile must be specified for complex image product".into(),
        ));
    }
    finalize_storage_product(data, mask, coords, units, info, Some(outfile)).map(|_| ())
}

pub(super) fn combine_masks(
    a: Option<ArrayD<bool>>,
    b: Option<ArrayD<bool>>,
) -> Option<ArrayD<bool>> {
    match (a, b) {
        (Some(mut m1), Some(m2)) => {
            if same_contiguous_layout(&m1, &m2)
                && let (Some(s1), Some(s2)) =
                    (m1.as_slice_memory_order_mut(), m2.as_slice_memory_order())
            {
                s1.par_iter_mut().zip(s2.par_iter()).for_each(|(x, &y)| {
                    *x &= y;
                });
            } else {
                Zip::from(&mut m1).and(&m2).for_each(|x, &y| *x &= y);
            }
            Some(m1)
        }
        (m, None) | (None, m) => m,
    }
}

pub(super) fn combine_opt_masks(masks: &[Option<&ArrayD<bool>>]) -> Option<ArrayD<bool>> {
    let mut present = masks.iter().flatten().copied();
    let first = present.next()?;
    let mut out = into_fortran_array(first.clone());
    for m in present {
        if same_contiguous_layout(&out, m)
            && let (Some(out_s), Some(ms)) =
                (out.as_slice_memory_order_mut(), m.as_slice_memory_order())
        {
            out_s.par_iter_mut().zip(ms.par_iter()).for_each(|(a, &b)| {
                *a &= b;
            });
        } else {
            Zip::from(&mut out).and(m).for_each(|a, &b| *a &= b);
        }
    }
    Some(out)
}

pub(super) fn check_source_outfile(
    source: &PolSource<'_>,
    outfile: Option<&Path>,
) -> Result<(), ImageError> {
    if let (Some(out), Some(inp)) = (outfile, source.handle.path()) {
        ensure_output_paths_valid(&[out], &[inp])?;
    }
    Ok(())
}

/// Linearly polarized intensity `sqrt(Q^2 + U^2)` (optionally Ricean-debiased with `sigma`).
#[allow(clippy::too_many_arguments)]
pub(super) fn compute_linpolint(
    source: &PolSource<'_>,
    debias: bool,
    clip: f64,
    sigma: f64,
    region: Option<&str>,
    mask_expr: Option<&str>,
    stretch: bool,
    outfile: Option<&Path>,
) -> Result<ImageHandle, ImageError> {
    check_source_outfile(source, outfile)?;
    if debias {
        normalize_clip(clip)?;
    }
    let has_region = region.is_some_and(|r| !r.trim().is_empty());
    if !has_region {
        precheck_stokes_beams(source, &[PolComponent::Q, PolComponent::U])?;
        source.warm_planes(&[PolComponent::Q, PolComponent::U])?;
    }
    let (q, mut coords, units, info) =
        source.get_plane(PolComponent::Q, region, mask_expr, stretch)?;
    let (u, _, _, u_info) = source.get_plane(PolComponent::U, region, mask_expr, stretch)?;
    if has_region && !info.beam_set.equivalent(&u_info.beam_set) {
        return Err(ImageError::InvalidMetadata(
            "This image has different beams for the different Stokes planes".into(),
        ));
    }
    let sig = if debias {
        resolve_sigma(source, clip, sigma)?
    } else {
        0.0
    };
    replace_stokes_label(&mut coords, StokesType::Plinear)?;
    let (out, mask) = eval_polint(Some(&q), Some(&u), None, debias, sig);
    finalize_f32_product(out, mask, coords, &units, &info, outfile)
}

fn eval_polint(
    q: Option<&ExtractedStokes>,
    u: Option<&ExtractedStokes>,
    v: Option<&ExtractedStokes>,
    debias: bool,
    sigma: f64,
) -> (ArrayD<f32>, Option<ArrayD<bool>>) {
    let shape = q.or(u).or(v).expect("at least one plane").data.shape();
    let q_s = q.map(|p| p.data.as_slice_memory_order().expect("contiguous"));
    let u_s = u.map(|p| p.data.as_slice_memory_order().expect("contiguous"));
    let v_s = v.map(|p| p.data.as_slice_memory_order().expect("contiguous"));
    let len = q_s.or(u_s).or(v_s).expect("at least one slice").len();
    let mut out = ArrayD::<f32>::zeros(IxDyn(shape).f());
    let out_s = out.as_slice_memory_order_mut().expect("contiguous");
    let base_mask = combine_opt_masks(&[
        q.and_then(|p| p.mask.as_ref()),
        u.and_then(|p| p.mask.as_ref()),
        v.and_then(|p| p.mask.as_ref()),
    ]);
    let pixel_p2 = |idx: usize| -> Option<f64> {
        let mut p2 = 0.0_f64;
        for slice in [q_s, u_s, v_s].into_iter().flatten() {
            let val = slice[idx];
            if !val.is_finite() {
                return None;
            }
            let x = f64::from(val);
            p2 += x * x;
        }
        p2.is_finite().then_some(p2)
    };
    if !debias && base_mask.is_none() {
        let any_invalid = AtomicBool::new(false);
        out_s.par_iter_mut().enumerate().for_each(|(idx, dst)| {
            if let Some(val) = pixel_p2(idx)
                .map(|p2| p2.sqrt() as f32)
                .filter(|v| v.is_finite())
            {
                *dst = val;
            } else {
                *dst = 0.0;
                any_invalid.store(true, Ordering::Relaxed);
            }
        });
        if !any_invalid.load(Ordering::Relaxed) {
            return (out, None);
        }
        let mut mask = ArrayD::from_elem(IxDyn(shape).f(), true);
        let m_s = mask.as_slice_memory_order_mut().expect("contiguous");
        m_s.par_iter_mut().enumerate().for_each(|(idx, ok)| {
            *ok = pixel_p2(idx)
                .map(|p2| p2.sqrt() as f32)
                .is_some_and(f32::is_finite);
        });
        return (out, Some(mask));
    }
    let sigma2 = if debias { sigma * sigma } else { 0.0 };
    let mut mask = base_mask.unwrap_or_else(|| ArrayD::from_elem(IxDyn(shape).f(), true));
    let m_s = mask.as_slice_memory_order_mut().expect("contiguous");
    (0..len)
        .into_par_iter()
        .zip(out_s.par_iter_mut())
        .zip(m_s.par_iter_mut())
        .for_each(|((idx, dst), ok)| {
            if !*ok {
                *dst = 0.0;
                return;
            }
            let Some(p2) = pixel_p2(idx) else {
                *dst = 0.0;
                *ok = false;
                return;
            };
            let val = if debias {
                let d2 = p2 - sigma2;
                if d2 >= 0.0 {
                    d2.sqrt() as f32
                } else {
                    *dst = 0.0;
                    *ok = false;
                    return;
                }
            } else {
                p2.sqrt() as f32
            };
            if val.is_finite() {
                *dst = val;
            } else {
                *dst = 0.0;
                *ok = false;
            }
        });
    (out, Some(mask))
}

/// Total polarized intensity `sqrt(Q^2 + U^2 + V^2)` (or `sqrt(Q^2 + U^2)` / `|V|` if subset present).
#[allow(clippy::too_many_arguments)]
pub(super) fn compute_totpolint(
    source: &PolSource<'_>,
    debias: bool,
    clip: f64,
    sigma: f64,
    region: Option<&str>,
    mask_expr: Option<&str>,
    stretch: bool,
    outfile: Option<&Path>,
) -> Result<ImageHandle, ImageError> {
    check_source_outfile(source, outfile)?;
    if debias {
        normalize_clip(clip)?;
    }
    let (_, _, types) = stokes_axis_and_types(source.handle.coordinates())?;
    let (has_qu, has_v) = total_pol_presence(&types)?;
    let has_region = region.is_some_and(|r| !r.trim().is_empty());
    if !has_region {
        precheck_total_pol_beams(source, false)?;
        let mut to_warm = Vec::with_capacity(3);
        if has_qu {
            to_warm.extend([PolComponent::Q, PolComponent::U]);
        }
        if has_v {
            to_warm.push(PolComponent::V);
        }
        source.warm_planes(&to_warm)?;
    }
    let q_res = if has_qu {
        Some(source.get_plane(PolComponent::Q, region, mask_expr, stretch)?)
    } else {
        None
    };
    let u_res = if has_qu {
        Some(source.get_plane(PolComponent::U, region, mask_expr, stretch)?)
    } else {
        None
    };
    let v_res = if has_v {
        match source.get_plane(PolComponent::V, region, mask_expr, stretch) {
            Ok(v) => Some(v),
            Err(_) if has_qu && has_region => None,
            Err(e) => return Err(e),
        }
    } else {
        None
    };
    let (_, mut coords, units, info) = match (&q_res, &v_res) {
        (Some((_, c, un, inf)), _) => ((), c.clone(), un.clone(), inf.clone()),
        (None, Some((_, c, un, inf))) => ((), c.clone(), un.clone(), inf.clone()),
        (None, None) => {
            return Err(ImageError::InvalidMetadata(
                "This image has no Stokes Q, U, nor V. This is not useful".into(),
            ));
        }
    };
    if has_region {
        let mut infos = Vec::with_capacity(3);
        if let Some((_, _, _, qi)) = &q_res {
            infos.push(qi);
        }
        if let Some((_, _, _, ui)) = &u_res {
            infos.push(ui);
        }
        if let Some((_, _, _, vi)) = &v_res {
            infos.push(vi);
        }
        if let Some(first) = infos.first()
            && infos[1..]
                .iter()
                .any(|b| !first.beam_set.equivalent(&b.beam_set))
        {
            return Err(ImageError::InvalidMetadata(
                "This image has different beams for the different Stokes planes".into(),
            ));
        }
    }
    let sig = if debias {
        resolve_sigma(source, clip, sigma)?
    } else {
        0.0
    };
    replace_stokes_label(
        &mut coords,
        if v_res.is_some() {
            StokesType::Ptotal
        } else {
            StokesType::Plinear
        },
    )?;
    let (out, mask) = eval_polint(
        q_res.as_ref().map(|(p, _, _, _)| p.as_ref()),
        u_res.as_ref().map(|(p, _, _, _)| p.as_ref()),
        v_res.as_ref().map(|(p, _, _, _)| p.as_ref()),
        debias,
        sig,
    );
    finalize_f32_product(out, mask, coords, &units, &info, outfile)
}

/// Linear polarization position angle `0.5 * atan2(U, Q)` in degrees.
pub(super) fn compute_linpolposang(
    source: &PolSource<'_>,
    region: Option<&str>,
    mask_expr: Option<&str>,
    stretch: bool,
    outfile: Option<&Path>,
) -> Result<ImageHandle, ImageError> {
    check_source_outfile(source, outfile)?;
    let has_region = region.is_some_and(|r| !r.trim().is_empty());
    if !has_region {
        precheck_stokes_beams(source, &[PolComponent::Q, PolComponent::U])?;
        source.warm_planes(&[PolComponent::Q, PolComponent::U])?;
    }
    let (q, mut coords, _, info) = source.get_plane(PolComponent::Q, region, mask_expr, stretch)?;
    let (u, _, _, u_info) = source.get_plane(PolComponent::U, region, mask_expr, stretch)?;
    if has_region && !info.beam_set.equivalent(&u_info.beam_set) {
        return Err(ImageError::InvalidMetadata(
            "This image has different beams for the different Stokes planes".into(),
        ));
    }
    replace_stokes_label(&mut coords, StokesType::Pangle)?;
    let mut out = ArrayD::<f32>::zeros(IxDyn(q.data.shape()).f());
    let base_mask = combine_opt_masks(&[q.mask.as_ref(), u.mask.as_ref()]);
    let mut clean_info = info;
    if clean_info.beam_set.is_multi() {
        clean_info.beam_set = ImageBeamSet::default();
    }
    let q_s = q.data.as_slice_memory_order().expect("contiguous");
    let u_s = u.data.as_slice_memory_order().expect("contiguous");
    let out_s = out.as_slice_memory_order_mut().expect("contiguous");
    let mask = if let Some(mut m) = base_mask {
        let m_s = m.as_slice_memory_order_mut().expect("contiguous");
        (0..q_s.len())
            .into_par_iter()
            .zip(out_s.par_iter_mut())
            .zip(m_s.par_iter_mut())
            .for_each(|((idx, dst), ok)| {
                let (qv, uv) = (q_s[idx], u_s[idx]);
                if !*ok || !qv.is_finite() || !uv.is_finite() {
                    *dst = 0.0;
                    *ok = false;
                } else {
                    *dst = (0.5 * f64::from(uv).atan2(f64::from(qv))).to_degrees() as f32;
                }
            });
        Some(m)
    } else {
        let any_invalid = AtomicBool::new(false);
        out_s
            .par_iter_mut()
            .zip(q_s.par_iter())
            .zip(u_s.par_iter())
            .for_each(|((dst, &qv), &uv)| {
                if !qv.is_finite() || !uv.is_finite() {
                    *dst = 0.0;
                    any_invalid.store(true, Ordering::Relaxed);
                } else {
                    *dst = (0.5 * f64::from(uv).atan2(f64::from(qv))).to_degrees() as f32;
                }
            });
        if any_invalid.load(Ordering::Relaxed) {
            let mut m = ArrayD::from_elem(IxDyn(q.data.shape()).f(), true);
            let m_s = m.as_slice_memory_order_mut().expect("contiguous");
            m_s.par_iter_mut()
                .zip(q_s.par_iter())
                .zip(u_s.par_iter())
                .for_each(|((ok, &qv), &uv)| {
                    *ok = qv.is_finite() && uv.is_finite();
                });
            Some(m)
        } else {
            None
        }
    };
    finalize_f32_product(out, mask, coords, "deg", &clean_info, outfile)
}

pub(super) type FracPolArrays = (
    ArrayD<f32>,
    Option<ArrayD<bool>>,
    CoordinateSystem,
    ImageInfo,
);

pub(super) fn eval_frac_pol_arrays(
    source: &PolSource<'_>,
    total: bool,
    debias: bool,
    clip: f64,
    sigma: f64,
) -> Result<FracPolArrays, ImageError> {
    if debias {
        normalize_clip(clip)?;
    }
    let (_, _, types) = stokes_axis_and_types(source.handle.coordinates())?;
    let (has_qu, has_v) = if total {
        precheck_total_pol_beams(source, true)?;
        total_pol_presence(&types)?
    } else {
        precheck_stokes_beams(source, &[PolComponent::I, PolComponent::Q, PolComponent::U])?;
        (true, false)
    };
    let mut to_warm = vec![PolComponent::I];
    if has_qu {
        to_warm.extend([PolComponent::Q, PolComponent::U]);
    }
    if total && has_v {
        to_warm.push(PolComponent::V);
    }
    source.warm_planes(&to_warm)?;
    let sig = if debias {
        resolve_sigma(source, clip, sigma)?
    } else {
        0.0
    };
    let (i_plane, mut coords, _, _) = source.get_plane(PolComponent::I, None, None, false)?;
    let q_opt = if has_qu {
        Some(source.get_plane(PolComponent::Q, None, None, false)?.0)
    } else {
        None
    };
    let u_opt = if has_qu {
        Some(source.get_plane(PolComponent::U, None, None, false)?.0)
    } else {
        None
    };
    let v_opt = if total && has_v {
        Some(source.get_plane(PolComponent::V, None, None, false)?.0)
    } else {
        None
    };
    replace_stokes_label(
        &mut coords,
        if total {
            StokesType::PFtotal
        } else {
            StokesType::PFlinear
        },
    )?;

    let sigma2 = if debias { sig * sig } else { 0.0 };
    let q_s = q_opt
        .as_ref()
        .map(|p| p.data.as_slice_memory_order().expect("contiguous"));
    let u_s = u_opt
        .as_ref()
        .map(|p| p.data.as_slice_memory_order().expect("contiguous"));
    let v_s = v_opt
        .as_ref()
        .map(|p| p.data.as_slice_memory_order().expect("contiguous"));
    let i_s = i_plane.data.as_slice_memory_order().expect("contiguous");
    let shape = i_plane.data.shape();
    let mut mask = combine_opt_masks(&[
        q_opt.as_ref().and_then(|p| p.mask.as_ref()),
        u_opt.as_ref().and_then(|p| p.mask.as_ref()),
        v_opt.as_ref().and_then(|p| p.mask.as_ref()),
        i_plane.mask.as_ref(),
    ])
    .unwrap_or_else(|| ArrayD::from_elem(IxDyn(shape).f(), true));
    let mut out = ArrayD::<f32>::zeros(IxDyn(shape).f());
    let out_s = out.as_slice_memory_order_mut().expect("contiguous");
    let m_s = mask.as_slice_memory_order_mut().expect("contiguous");
    (0..i_s.len())
        .into_par_iter()
        .zip(out_s.par_iter_mut())
        .zip(m_s.par_iter_mut())
        .for_each(|((idx, dst), ok)| {
            let iv = i_s[idx];
            if !*ok || !iv.is_finite() || iv == 0.0 {
                *dst = 0.0;
                *ok = false;
                return;
            }
            let mut p2 = 0.0_f64;
            for slice in [q_s, u_s, v_s].into_iter().flatten() {
                let val = slice[idx];
                if !val.is_finite() {
                    *dst = 0.0;
                    *ok = false;
                    return;
                }
                let x = f64::from(val);
                p2 += x * x;
            }
            let p = if debias {
                let d2 = p2 - sigma2;
                if d2 >= 0.0 {
                    d2.sqrt()
                } else {
                    *dst = 0.0;
                    *ok = false;
                    return;
                }
            } else {
                p2.sqrt()
            };
            let ratio = (p / f64::from(iv)) as f32;
            if ratio.is_finite() {
                *dst = ratio;
            } else {
                *dst = 0.0;
                *ok = false;
            }
        });
    Ok((out, Some(mask), coords, ImageInfo::default()))
}

/// Fractional linear polarization `linpolint / I` or fractional total polarization `totpolint / I`.
pub(super) fn compute_frac_pol(
    source: &PolSource<'_>,
    total: bool,
    debias: bool,
    clip: f64,
    sigma: f64,
    outfile: Option<&Path>,
) -> Result<ImageHandle, ImageError> {
    check_source_outfile(source, outfile)?;
    let (out, mask, coords, info) = eval_frac_pol_arrays(source, total, debias, clip, sigma)?;
    finalize_f32_product(out, mask, coords, "", &info, outfile)
}

/// Write `Q + i U` or `(Q + i U) / I` as a `Complex32` paged image.
pub(super) fn write_complex_linpol(
    source: &PolSource<'_>,
    fractional: bool,
    outfile: &Path,
) -> Result<(), ImageError> {
    if outfile.as_os_str().is_empty() {
        return Err(ImageError::InvalidMetadata(
            "outfile must be specified for complex image product".into(),
        ));
    }
    check_source_outfile(source, Some(outfile))?;
    if fractional {
        precheck_stokes_beams(source, &[PolComponent::I, PolComponent::Q, PolComponent::U])?;
        source.warm_planes(&[PolComponent::I, PolComponent::Q, PolComponent::U])?;
    } else {
        precheck_stokes_beams(source, &[PolComponent::Q, PolComponent::U])?;
        source.warm_planes(&[PolComponent::Q, PolComponent::U])?;
    }
    let (q, mut coords, units, info) = source.get_plane(PolComponent::Q, None, None, false)?;
    let (u, _, _, _) = source.get_plane(PolComponent::U, None, None, false)?;
    let i_opt = if fractional {
        Some(source.get_plane(PolComponent::I, None, None, false)?.0)
    } else {
        None
    };
    replace_stokes_label(
        &mut coords,
        if fractional {
            StokesType::PFlinear
        } else {
            StokesType::Plinear
        },
    )?;

    let q_s = q.data.as_slice_memory_order().expect("contiguous");
    let u_s = u.data.as_slice_memory_order().expect("contiguous");
    let mut out = ArrayD::<Complex32>::zeros(IxDyn(q.data.shape()).f());
    let out_s = out.as_slice_memory_order_mut().expect("contiguous");
    let base_mask = combine_opt_masks(&[
        q.mask.as_ref(),
        u.mask.as_ref(),
        i_opt.as_ref().and_then(|ip| ip.mask.as_ref()),
    ]);
    if let Some(ip) = i_opt {
        let i_s = ip.data.as_slice_memory_order().expect("contiguous");
        let mut mask =
            base_mask.unwrap_or_else(|| ArrayD::from_elem(IxDyn(q.data.shape()).f(), true));
        let m_s = mask.as_slice_memory_order_mut().expect("contiguous");
        (0..q_s.len())
            .into_par_iter()
            .zip(out_s.par_iter_mut())
            .zip(m_s.par_iter_mut())
            .for_each(|((idx, dst), ok)| {
                let (qv, uv, iv) = (q_s[idx], u_s[idx], i_s[idx]);
                if !*ok || !qv.is_finite() || !uv.is_finite() || !iv.is_finite() || iv == 0.0 {
                    *dst = Complex32::default();
                    *ok = false;
                } else {
                    let re = (f64::from(qv) / f64::from(iv)) as f32;
                    let im = (f64::from(uv) / f64::from(iv)) as f32;
                    if re.is_finite() && im.is_finite() {
                        *dst = Complex32::new(re, im);
                    } else {
                        *dst = Complex32::default();
                        *ok = false;
                    }
                }
            });
        return finalize_c32_product(out, Some(mask), coords, "", &ImageInfo::default(), outfile);
    }
    let mut mask = base_mask;
    let any_invalid = AtomicBool::new(false);
    if let Some(m) = mask.as_mut() {
        let m_s = m.as_slice_memory_order_mut().expect("contiguous");
        (0..q_s.len())
            .into_par_iter()
            .zip(out_s.par_iter_mut())
            .zip(m_s.par_iter_mut())
            .for_each(|((idx, dst), ok)| {
                let (qv, uv) = (q_s[idx], u_s[idx]);
                if !*ok || !qv.is_finite() || !uv.is_finite() {
                    *dst = Complex32::default();
                    *ok = false;
                } else {
                    *dst = Complex32::new(qv, uv);
                }
            });
    } else {
        out_s
            .par_iter_mut()
            .zip(q_s.par_iter())
            .zip(u_s.par_iter())
            .for_each(|((dst, &qv), &uv)| {
                if !qv.is_finite() || !uv.is_finite() {
                    *dst = Complex32::default();
                    any_invalid.store(true, Ordering::Relaxed);
                } else {
                    *dst = Complex32::new(qv, uv);
                }
            });
        if any_invalid.load(Ordering::Relaxed) {
            let mut m = ArrayD::from_elem(IxDyn(q.data.shape()).f(), true);
            let m_s = m.as_slice_memory_order_mut().expect("contiguous");
            m_s.par_iter_mut()
                .zip(q_s.par_iter())
                .zip(u_s.par_iter())
                .for_each(|((ok, &qv), &uv)| {
                    *ok = qv.is_finite() && uv.is_finite();
                });
            mask = Some(m);
        }
    }
    finalize_c32_product(out, mask, coords, &units, &info, outfile)
}

/// Build a `Complex32` image from either `(real, imag)` or `(amp, phase)` images.
pub(super) fn make_complex_image(
    outfile: &Path,
    real_path: Option<&Path>,
    imag_path: Option<&Path>,
    amp_path: Option<&Path>,
    phase_path: Option<&Path>,
) -> Result<(), ImageError> {
    if outfile.as_os_str().is_empty() {
        return Err(ImageError::InvalidMetadata(
            "outfile must be specified for complex image product".into(),
        ));
    }
    fn clean(p: Option<&Path>) -> Option<&Path> {
        p.filter(|p| !p.as_os_str().is_empty())
    }
    let (real, imag, amp, phase) = (
        clean(real_path),
        clean(imag_path),
        clean(amp_path),
        clean(phase_path),
    );
    let has_ri = real.is_some() || imag.is_some();
    let has_ap = amp.is_some() || phase.is_some();
    if has_ri && has_ap {
        return Err(ImageError::InvalidMetadata(
            "You must give either real and imaginary, or amplitude and phase; Not all four of them"
                .into(),
        ));
    }
    match (real, imag, amp, phase) {
        (Some(rp), Some(ip), None, None) => make_complex_real_imag(outfile, rp, ip),
        (None, None, Some(ap), Some(pp)) => make_complex_amp_phase(outfile, ap, pp),
        _ => Err(ImageError::InvalidMetadata(
            "makecomplex requires either (real, imag) or (amp, phase)".into(),
        )),
    }
}

fn make_complex_real_imag(outfile: &Path, rp: &Path, ip: &Path) -> Result<(), ImageError> {
    ensure_output_paths_valid(&[outfile], &[rp, ip])?;
    let re_h = ImageHandle::open(rp).map_err(|e| ImageError::Io(e.to_string()))?;
    let im_h = ImageHandle::open(ip).map_err(|e| ImageError::Io(e.to_string()))?;
    if re_h.shape() != im_h.shape() {
        return Err(ImageError::ShapeMismatch {
            expected: re_h.shape().to_vec(),
            got: im_h.shape().to_vec(),
        });
    }
    let mut coords = re_h.coordinates().clone();
    if let Ok((_, _, re_st)) = stokes_axis_and_types(&coords) {
        let im_st = stokes_axis_and_types(im_h.coordinates())
            .map(|(_, _, st)| st)
            .unwrap_or_default();
        if re_st != [StokesType::Q] || im_st != [StokesType::U] {
            return Err(ImageError::InvalidMetadata(
                "The real and imaginary components must be Q and U, respectively".into(),
            ));
        }
        replace_stokes_label(&mut coords, StokesType::Plinear)?;
    }
    let (re, re_mask, re_info) = read_handle_f32_and_info(&re_h)?;
    let (im, im_mask, _) = read_handle_f32_and_info(&im_h)?;
    let mut mask = combine_masks(re_mask, im_mask)
        .unwrap_or_else(|| ArrayD::from_elem(IxDyn(re.shape()).f(), true));
    let mut out = ArrayD::<Complex32>::zeros(IxDyn(re.shape()).f());
    Zip::from(&mut out)
        .and(&mut mask)
        .and(&re)
        .and(&im)
        .for_each(|dst, ok, &r, &i| {
            if !*ok || !r.is_finite() || !i.is_finite() {
                *dst = Complex32::default();
                *ok = false;
            } else {
                *dst = Complex32::new(r, i);
            }
        });
    finalize_c32_product(out, Some(mask), coords, re_h.units(), &re_info, outfile)
}

fn make_complex_amp_phase(outfile: &Path, ap: &Path, pp: &Path) -> Result<(), ImageError> {
    ensure_output_paths_valid(&[outfile], &[ap, pp])?;
    let amp_h = ImageHandle::open(ap).map_err(|e| ImageError::Io(e.to_string()))?;
    let phase_h = ImageHandle::open(pp).map_err(|e| ImageError::Io(e.to_string()))?;
    if amp_h.shape() != phase_h.shape() {
        return Err(ImageError::ShapeMismatch {
            expected: amp_h.shape().to_vec(),
            got: phase_h.shape().to_vec(),
        });
    }
    let is_pangle = stokes_axis_and_types(phase_h.coordinates())
        .is_ok_and(|(_, _, st)| st == [StokesType::Pangle]);
    if !is_pangle {
        return Err(ImageError::InvalidMetadata(
            "The phase must be of Stokes type position angle (Pangle)".into(),
        ));
    }
    let rad = Unit::new("rad").expect("built-in rad");
    let unit_scale = if phase_h.units().is_empty() {
        1.0
    } else {
        let u =
            Unit::new(phase_h.units()).map_err(|e| ImageError::InvalidMetadata(e.to_string()))?;
        Quantity::with_unit(1.0, u)
            .get_value_in(&rad)
            .map_err(|e| ImageError::InvalidMetadata(e.to_string()))?
    };
    let factor = 2.0 * unit_scale;
    let (amp, amp_mask, amp_info) = read_handle_f32_and_info(&amp_h)?;
    let (phase, phase_mask, _) = read_handle_f32_and_info(&phase_h)?;
    let mut mask = combine_masks(amp_mask, phase_mask)
        .unwrap_or_else(|| ArrayD::from_elem(IxDyn(amp.shape()).f(), true));
    let mut out = ArrayD::<Complex32>::zeros(IxDyn(amp.shape()).f());
    Zip::from(&mut out)
        .and(&mut mask)
        .and(&amp)
        .and(&phase)
        .for_each(|dst, ok, &a, &ph| {
            if !*ok || !a.is_finite() || !ph.is_finite() {
                *dst = Complex32::default();
                *ok = false;
                return;
            }
            let ang = f64::from(ph) * factor;
            let (s, c) = ang.sin_cos();
            let re = (f64::from(a) * c) as f32;
            let im = (f64::from(a) * s) as f32;
            if re.is_finite() && im.is_finite() {
                *dst = Complex32::new(re, im);
            } else {
                *dst = Complex32::default();
                *ok = false;
            }
        });
    let mut coords = amp_h.coordinates().clone();
    if coords.find_coordinate(CoordinateType::Stokes).is_some() {
        replace_stokes_label(&mut coords, StokesType::Plinear)?;
    }
    finalize_c32_product(out, Some(mask), coords, amp_h.units(), &amp_info, outfile)
}

/// Generate a synthetic 4D `[nx, ny, 4, nf]` IQUV test cube with specified RMs and PA0.
#[allow(clippy::too_many_arguments)]
pub(super) fn generate_test_image(
    outfile: &Path,
    rm: &[f64],
    pa0_deg: f64,
    sigma: f64,
    nx: usize,
    ny: usize,
    nf: usize,
    f0_hz: f64,
    bw_hz: f64,
) -> Result<ImageHandle, ImageError> {
    if outfile.as_os_str().is_empty() {
        return Err(ImageError::InvalidMetadata(
            "imagepoltestimage requires a non-empty outfile".into(),
        ));
    }
    if nx == 0 || ny == 0 || nf == 0 {
        return Err(ImageError::InvalidMetadata(
            "imagepoltestimage dimensions must be positive".into(),
        ));
    }
    let _total_elems = nx
        .checked_mul(ny)
        .and_then(|v| v.checked_mul(4))
        .and_then(|v| v.checked_mul(nf))
        .ok_or_else(|| {
            ImageError::InvalidMetadata("imagepoltestimage shape overflows usize".into())
        })?;
    if !sigma.is_finite() || sigma < 0.0 {
        return Err(ImageError::InvalidMetadata(
            "sigma must be finite and non-negative".into(),
        ));
    }
    if !pa0_deg.is_finite() || rm.iter().any(|r| !r.is_finite()) {
        return Err(ImageError::InvalidMetadata(
            "rm and pa0 must be finite".into(),
        ));
    }
    if !f0_hz.is_finite() || f0_hz <= 0.0 || !bw_hz.is_finite() || bw_hz == 0.0 {
        return Err(ImageError::InvalidMetadata(
            "f0 must be positive and bw must be finite and non-zero".into(),
        ));
    }
    let rm_list = if rm.is_empty() { &[0.0][..] } else { rm };
    let df = bw_hz / nf as f64;
    let mut coords = CoordinateSystem::new();
    coords.add_coordinate(DirectionCoordinate::new(
        DirectionRef::J2000,
        Projection::new(ProjectionType::SIN),
        [0.0, 0.0],
        [-1.0_f64.to_radians() / 60.0, 1.0_f64.to_radians() / 60.0],
        [nx as f64 / 2.0, ny as f64 / 2.0],
    ));
    coords.add_coordinate(StokesCoordinate::new(vec![
        StokesType::I,
        StokesType::Q,
        StokesType::U,
        StokesType::V,
    ]));
    coords.add_coordinate(SpectralCoordinate::new(
        FrequencyRef::LSRK,
        f0_hz,
        df,
        nf as f64 / 2.0,
        1_420_405_751.786,
    ));

    let shape = vec![nx, ny, 4, nf];
    let mut data = ArrayD::<f32>::zeros(IxDyn(&shape).f());
    let pa0 = pa0_deg.to_radians();
    let spec_idx = coords.find_coordinate(CoordinateType::Spectral).unwrap();
    let CoordinateModel::Spectral(spec) = coords.coordinate(spec_idx) else {
        unreachable!()
    };

    let mut q_ch = vec![0.0_f64; nf];
    let mut u_ch = vec![0.0_f64; nf];
    for ch in 0..nf {
        let freq = spec.world_frequency_hz(ch as f64)?;
        if !freq.is_finite() || freq <= 0.0 {
            return Err(ImageError::InvalidMetadata(
                "imagepoltestimage channel frequency must be positive".into(),
            ));
        }
        let lam2 = (SPEED_OF_LIGHT_M_S / freq).powi(2);
        let mut q_sum = 0.0;
        let mut u_sum = 0.0;
        for &r in rm_list {
            let ang = 2.0 * (pa0 + r * lam2);
            let (s, c) = ang.sin_cos();
            q_sum += c;
            u_sum += s;
        }
        q_ch[ch] = q_sum / rm_list.len() as f64;
        u_ch[ch] = u_sum / rm_list.len() as f64;
    }

    // Deterministic Box-Muller Gaussian noise using SplitMix64 PRNG (zero extra crate deps).
    let mut rng_state = 0x9E37_79B9_7F4A_7C15_u64;
    let mut next_gauss = || -> f32 {
        if sigma == 0.0 {
            return 0.0;
        }
        let mut next_u = || -> f64 {
            rng_state = rng_state.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = rng_state;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            z ^= z >> 31;
            ((z >> 11) as f64 + 1.0) / ((1u64 << 53) as f64 + 1.0)
        };
        let u1 = next_u().max(1e-12);
        let u2 = next_u();
        (sigma * (-2.0 * u1.ln()).sqrt() * (std::f64::consts::TAU * u2).cos()) as f32
    };

    for ch in 0..nf {
        for y in 0..ny {
            for x in 0..nx {
                data[[x, y, 0, ch]] = 1.0 + next_gauss();
                data[[x, y, 1, ch]] = q_ch[ch] as f32 + next_gauss();
                data[[x, y, 2, ch]] = u_ch[ch] as f32 + next_gauss();
                data[[x, y, 3, ch]] = next_gauss();
            }
        }
    }

    let info = ImageInfo::default();
    finalize_f32_product(data, None, coords, "Jy/beam", &info, Some(outfile))
}
