// SPDX-License-Identifier: LGPL-3.0-or-later

//! Stokes extraction, linear/total polarized products, complex polarization,
//! and synthetic `imagepoltestimage` generation.

use std::path::Path;

use casa_coordinates::{
    Coordinate, CoordinateModel, CoordinateSystem, CoordinateType, DirectionCoordinate, Projection,
    ProjectionType, SpectralCoordinate, StokesCoordinate, StokesType,
};
use casa_core::ArrayD;
use casa_core::measures::direction::DirectionRef;
use casa_core::measures::frequency::FrequencyRef;
use casa_core::quanta::{Quantity, Unit};
use ndarray::{IxDyn, ShapeBuilder, Zip};
use num_complex::Complex32;
use rayon::prelude::*;

use crate::tool::{ImageHandle, Storage};
use crate::with_image_storage as with_storage;
use casa_images::{ImageBeamSet, ImageError, ImageInfo};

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
    for chan in 0..beams.n_channels() {
        let ref_beam = beams.beam(chan, first_s);
        for &s in &stokes_indices[1..] {
            if s < beams.n_stokes() && beams.beam(chan, s) != ref_beam {
                return Err(ImageError::InvalidMetadata(
                    "This image has different beams for the different Stokes planes".into(),
                ));
            }
        }
    }
    Ok(())
}

pub(super) fn single_stokes_image_info(info: &ImageInfo, stokes_pos: usize) -> ImageInfo {
    let mut out = info.clone();
    if out.beam_set.is_multi() {
        let nchan = out.beam_set.n_channels();
        let mut grid = Vec::with_capacity(nchan);
        for c in 0..nchan {
            grid.push(vec![*out.beam_set.beam(c, stokes_pos)]);
        }
        out.beam_set = ImageBeamSet::from_grid(grid);
    }
    out
}

pub(super) fn replace_stokes_label(
    coords: &mut CoordinateSystem,
    stokes_type: StokesType,
) -> Result<(), ImageError> {
    let (coord_idx, _, _) = stokes_axis_and_types(coords)?;
    coords.replace_coordinate(coord_idx, StokesCoordinate::new(vec![stokes_type]));
    Ok(())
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

fn has_any_false(mask: &ArrayD<bool>) -> bool {
    match mask.as_slice_memory_order() {
        Some(slice) => slice.par_iter().any(|&v| !v),
        None => mask.iter().any(|&v| !v),
    }
}

pub(super) fn finalize_f32_product(
    data: ArrayD<f32>,
    mask: Option<ArrayD<bool>>,
    coords: CoordinateSystem,
    units: &str,
    info: &ImageInfo,
    outfile: Option<&Path>,
) -> Result<ImageHandle, ImageError> {
    let shape = data.shape().to_vec();
    let dest = outfile.filter(|p| !p.as_os_str().is_empty());
    if let Some(path) = dest
        && path.exists()
    {
        std::fs::remove_dir_all(path)
            .map_err(|e| ImageError::Io(format!("{}: {e}", path.display())))?;
    }
    let mut storage = Storage::<f32>::create(shape, coords, dest, Some(&data))?;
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
    Ok(ImageHandle::Float(storage))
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
    if outfile.exists() {
        std::fs::remove_dir_all(outfile)
            .map_err(|e| ImageError::Io(format!("{}: {e}", outfile.display())))?;
    }
    let shape = data.shape().to_vec();
    let mut storage = Storage::<Complex32>::create(shape, coords, Some(outfile), Some(&data))?;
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
    storage.save()
}

pub(super) fn combine_masks(
    a: Option<ArrayD<bool>>,
    b: Option<ArrayD<bool>>,
) -> Option<ArrayD<bool>> {
    match (a, b) {
        (Some(mut m1), Some(m2)) => {
            if let (Some(s1), Some(s2)) =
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
    let mut out = first.clone();
    let out_s = out.as_slice_memory_order_mut().expect("contiguous");
    for m in present {
        let ms = m.as_slice_memory_order().expect("contiguous");
        out_s.par_iter_mut().zip(ms.par_iter()).for_each(|(a, &b)| {
            *a &= b;
        });
    }
    Some(out)
}

/// Linearly polarized intensity `sqrt(Q^2 + U^2)` (optionally Ricean-debiased with `sigma`).
pub(super) fn compute_linpolint(
    source: &super::cache::PolSource<'_>,
    debias: bool,
    sigma: f64,
    region: Option<&str>,
    mask_expr: Option<&str>,
    stretch: bool,
    outfile: Option<&Path>,
) -> Result<ImageHandle, ImageError> {
    let has_region = region.is_some_and(|r| !r.trim().is_empty());
    if !has_region {
        super::cache::precheck_stokes_beams(source, &[PolComponent::Q, PolComponent::U])?;
        source.warm_planes(&[PolComponent::Q, PolComponent::U])?;
    }
    let (q, mut coords, units, info) =
        source.get_plane(PolComponent::Q, region, mask_expr, stretch)?;
    let (u, _, _, _) = source.get_plane(PolComponent::U, region, mask_expr, stretch)?;
    if has_region {
        check_beams_equal_across_stokes(
            &source.info()?,
            &[q.stokes_idx_in_source, u.stokes_idx_in_source],
        )?;
    }
    replace_stokes_label(&mut coords, StokesType::Plinear)?;
    let (out, mask) = eval_linpolint(&q, &u, debias, sigma);
    finalize_f32_product(out, mask, coords, &units, &info, outfile)
}

fn eval_linpolint(
    q: &ExtractedStokes,
    u: &ExtractedStokes,
    debias: bool,
    sigma: f64,
) -> (ArrayD<f32>, Option<ArrayD<bool>>) {
    let sigma2 = if debias { (sigma * sigma) as f32 } else { 0.0 };
    let q_s = q.data.as_slice_memory_order().expect("contiguous");
    let u_s = u.data.as_slice_memory_order().expect("contiguous");
    let mut out = ArrayD::<f32>::zeros(IxDyn(q.data.shape()).f());
    let out_s = out.as_slice_memory_order_mut().expect("contiguous");
    let base_mask = combine_opt_masks(&[q.mask.as_ref(), u.mask.as_ref()]);
    if !debias && base_mask.is_none() {
        out_s
            .par_iter_mut()
            .zip(q_s.par_iter())
            .zip(u_s.par_iter())
            .for_each(|((dst, &qv), &uv)| {
                *dst = (qv * qv + uv * uv).sqrt();
            });
        return (out, None);
    }
    let mut mask = base_mask.unwrap_or_else(|| ArrayD::from_elem(IxDyn(q.data.shape()).f(), true));
    let m_s = mask.as_slice_memory_order_mut().expect("contiguous");
    (0..q_s.len())
        .into_par_iter()
        .zip(out_s.par_iter_mut())
        .zip(m_s.par_iter_mut())
        .for_each(|((idx, dst), ok)| {
            if !*ok {
                *dst = 0.0;
                return;
            }
            let p2 = q_s[idx] * q_s[idx] + u_s[idx] * u_s[idx];
            if debias {
                let d2 = p2 - sigma2;
                if d2 > 0.0 {
                    *dst = d2.sqrt();
                } else {
                    *dst = 0.0;
                    *ok = false;
                }
            } else {
                *dst = p2.sqrt();
            }
        });
    (out, Some(mask))
}

/// Total polarized intensity `sqrt(Q^2 + U^2 + V^2)` (or `sqrt(Q^2 + U^2)` if V absent).
pub(super) fn compute_totpolint(
    source: &super::cache::PolSource<'_>,
    debias: bool,
    sigma: f64,
    region: Option<&str>,
    mask_expr: Option<&str>,
    stretch: bool,
    outfile: Option<&Path>,
) -> Result<ImageHandle, ImageError> {
    let has_region = region.is_some_and(|r| !r.trim().is_empty());
    if !has_region {
        super::cache::precheck_stokes_beams_with_optional_v(
            source,
            &[PolComponent::Q, PolComponent::U],
        )?;
        source.warm_planes(&[PolComponent::Q, PolComponent::U, PolComponent::V])?;
    }
    let (q, mut coords, units, info) =
        source.get_plane(PolComponent::Q, region, mask_expr, stretch)?;
    let (u, _, _, _) = source.get_plane(PolComponent::U, region, mask_expr, stretch)?;
    let v_opt = source
        .get_plane(PolComponent::V, region, mask_expr, stretch)
        .ok();
    if has_region {
        let mut indices = vec![q.stokes_idx_in_source, u.stokes_idx_in_source];
        if let Some((v, _, _, _)) = &v_opt {
            indices.push(v.stokes_idx_in_source);
        }
        check_beams_equal_across_stokes(&source.info()?, &indices)?;
    }
    replace_stokes_label(&mut coords, StokesType::Ptotal)?;
    let v_ref = v_opt.as_ref().map(|(v, _, _, _)| v.as_ref());
    let (out, mask) = eval_totpolint(&q, &u, v_ref, debias, sigma);
    finalize_f32_product(out, mask, coords, &units, &info, outfile)
}

fn eval_totpolint(
    q: &ExtractedStokes,
    u: &ExtractedStokes,
    v: Option<&ExtractedStokes>,
    debias: bool,
    sigma: f64,
) -> (ArrayD<f32>, Option<ArrayD<bool>>) {
    let sigma2 = if debias { (sigma * sigma) as f32 } else { 0.0 };
    let q_s = q.data.as_slice_memory_order().expect("contiguous");
    let u_s = u.data.as_slice_memory_order().expect("contiguous");
    let v_s = v.map(|vp| vp.data.as_slice_memory_order().expect("contiguous"));
    let mut out = ArrayD::<f32>::zeros(IxDyn(q.data.shape()).f());
    let out_s = out.as_slice_memory_order_mut().expect("contiguous");
    let base_mask = combine_opt_masks(&[
        q.mask.as_ref(),
        u.mask.as_ref(),
        v.and_then(|vp| vp.mask.as_ref()),
    ]);
    if !debias && base_mask.is_none() {
        out_s.par_iter_mut().enumerate().for_each(|(idx, dst)| {
            let vv = v_s.map_or(0.0, |vs| vs[idx]);
            *dst = (q_s[idx] * q_s[idx] + u_s[idx] * u_s[idx] + vv * vv).sqrt();
        });
        return (out, None);
    }
    let mut mask = base_mask.unwrap_or_else(|| ArrayD::from_elem(IxDyn(q.data.shape()).f(), true));
    let m_s = mask.as_slice_memory_order_mut().expect("contiguous");
    (0..q_s.len())
        .into_par_iter()
        .zip(out_s.par_iter_mut())
        .zip(m_s.par_iter_mut())
        .for_each(|((idx, dst), ok)| {
            if !*ok {
                *dst = 0.0;
                return;
            }
            let vv = v_s.map_or(0.0, |vs| vs[idx]);
            let p2 = q_s[idx] * q_s[idx] + u_s[idx] * u_s[idx] + vv * vv;
            if debias {
                let d2 = p2 - sigma2;
                if d2 > 0.0 {
                    *dst = d2.sqrt();
                } else {
                    *dst = 0.0;
                    *ok = false;
                }
            } else {
                *dst = p2.sqrt();
            }
        });
    (out, Some(mask))
}

/// Linear polarization position angle `0.5 * atan2(U, Q)` in degrees.
pub(super) fn compute_linpolposang(
    source: &super::cache::PolSource<'_>,
    region: Option<&str>,
    mask_expr: Option<&str>,
    stretch: bool,
    outfile: Option<&Path>,
) -> Result<ImageHandle, ImageError> {
    let has_region = region.is_some_and(|r| !r.trim().is_empty());
    if !has_region {
        super::cache::precheck_stokes_beams(source, &[PolComponent::Q, PolComponent::U])?;
        source.warm_planes(&[PolComponent::Q, PolComponent::U])?;
    }
    let (q, mut coords, _, info) = source.get_plane(PolComponent::Q, region, mask_expr, stretch)?;
    let (u, _, _, _) = source.get_plane(PolComponent::U, region, mask_expr, stretch)?;
    if has_region {
        check_beams_equal_across_stokes(
            &source.info()?,
            &[q.stokes_idx_in_source, u.stokes_idx_in_source],
        )?;
    }
    replace_stokes_label(&mut coords, StokesType::Pangle)?;
    let mut out = ArrayD::<f32>::zeros(IxDyn(q.data.shape()).f());
    let mask = combine_opt_masks(&[q.mask.as_ref(), u.mask.as_ref()]);
    let mut clean_info = info;
    if clean_info.beam_set.is_multi() {
        clean_info.beam_set = ImageBeamSet::default();
    }
    let q_s = q.data.as_slice_memory_order().expect("contiguous");
    let u_s = u.data.as_slice_memory_order().expect("contiguous");
    let out_s = out.as_slice_memory_order_mut().expect("contiguous");
    out_s
        .par_iter_mut()
        .zip(q_s.par_iter())
        .zip(u_s.par_iter())
        .for_each(|((dst, &qv), &uv)| {
            *dst = (0.5 * f64::from(uv).atan2(f64::from(qv))).to_degrees() as f32;
        });
    finalize_f32_product(out, mask, coords, "deg", &clean_info, outfile)
}

pub(super) type FracPolArrays = (
    ArrayD<f32>,
    Option<ArrayD<bool>>,
    CoordinateSystem,
    ImageInfo,
);

pub(super) fn eval_frac_pol_arrays(
    source: &super::cache::PolSource<'_>,
    total: bool,
    debias: bool,
    sigma: f64,
) -> Result<FracPolArrays, ImageError> {
    if total {
        super::cache::precheck_stokes_beams_with_optional_v(
            source,
            &[PolComponent::I, PolComponent::Q, PolComponent::U],
        )?;
        source.warm_planes(&[
            PolComponent::I,
            PolComponent::Q,
            PolComponent::U,
            PolComponent::V,
        ])?;
    } else {
        super::cache::precheck_stokes_beams(
            source,
            &[PolComponent::I, PolComponent::Q, PolComponent::U],
        )?;
        source.warm_planes(&[PolComponent::I, PolComponent::Q, PolComponent::U])?;
    }
    let (q, mut coords, _, info) = source.get_plane(PolComponent::Q, None, None, false)?;
    let (u, _, _, _) = source.get_plane(PolComponent::U, None, None, false)?;
    let v_opt = if total {
        source.get_plane(PolComponent::V, None, None, false).ok()
    } else {
        None
    };
    let (i_plane, _, _, _) = source.get_plane(PolComponent::I, None, None, false)?;
    replace_stokes_label(
        &mut coords,
        if total {
            StokesType::PFtotal
        } else {
            StokesType::PFlinear
        },
    )?;

    let sigma2 = if debias { (sigma * sigma) as f32 } else { 0.0 };
    let q_s = q.data.as_slice_memory_order().expect("contiguous");
    let u_s = u.data.as_slice_memory_order().expect("contiguous");
    let v_s = v_opt
        .as_ref()
        .map(|(v, _, _, _)| v.data.as_slice_memory_order().expect("contiguous"));
    let i_s = i_plane.data.as_slice_memory_order().expect("contiguous");
    let mut mask = combine_opt_masks(&[
        q.mask.as_ref(),
        u.mask.as_ref(),
        v_opt.as_ref().and_then(|(v, _, _, _)| v.mask.as_ref()),
        i_plane.mask.as_ref(),
    ])
    .unwrap_or_else(|| ArrayD::from_elem(IxDyn(q.data.shape()).f(), true));
    let mut out = ArrayD::<f32>::zeros(IxDyn(q.data.shape()).f());
    let out_s = out.as_slice_memory_order_mut().expect("contiguous");
    let m_s = mask.as_slice_memory_order_mut().expect("contiguous");
    (0..q_s.len())
        .into_par_iter()
        .zip(out_s.par_iter_mut())
        .zip(m_s.par_iter_mut())
        .for_each(|((idx, dst), ok)| {
            let iv = i_s[idx];
            if !*ok || iv == 0.0 {
                *dst = 0.0;
                *ok = false;
                return;
            }
            let vv = v_s.map_or(0.0, |vs| vs[idx]);
            let p2 = q_s[idx] * q_s[idx] + u_s[idx] * u_s[idx] + vv * vv;
            let p = if debias {
                let d2 = p2 - sigma2;
                if d2 > 0.0 {
                    d2.sqrt()
                } else {
                    *dst = 0.0;
                    *ok = false;
                    return;
                }
            } else {
                p2.sqrt()
            };
            *dst = p / iv;
        });
    Ok((out, Some(mask), coords, info))
}

/// Fractional linear polarization `linpolint / I` or fractional total polarization `totpolint / I`.
pub(super) fn compute_frac_pol(
    source: &super::cache::PolSource<'_>,
    total: bool,
    debias: bool,
    sigma: f64,
    outfile: Option<&Path>,
) -> Result<ImageHandle, ImageError> {
    let (out, mask, coords, info) = eval_frac_pol_arrays(source, total, debias, sigma)?;
    finalize_f32_product(out, mask, coords, "", &info, outfile)
}

/// Write `Q + i U` or `(Q + i U) / I` as a `Complex32` paged image.
pub(super) fn write_complex_linpol(
    source: &super::cache::PolSource<'_>,
    fractional: bool,
    outfile: &Path,
) -> Result<(), ImageError> {
    if fractional {
        super::cache::precheck_stokes_beams(
            source,
            &[PolComponent::I, PolComponent::Q, PolComponent::U],
        )?;
        source.warm_planes(&[PolComponent::I, PolComponent::Q, PolComponent::U])?;
    } else {
        super::cache::precheck_stokes_beams(source, &[PolComponent::Q, PolComponent::U])?;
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
                let iv = i_s[idx];
                if !*ok || iv == 0.0 {
                    *dst = Complex32::default();
                    *ok = false;
                } else {
                    *dst = Complex32::new(q_s[idx] / iv, u_s[idx] / iv);
                }
            });
        return finalize_c32_product(out, Some(mask), coords, "", &info, outfile);
    }
    out_s
        .par_iter_mut()
        .zip(q_s.par_iter())
        .zip(u_s.par_iter())
        .for_each(|((dst, &qv), &uv)| {
            *dst = Complex32::new(qv, uv);
        });
    finalize_c32_product(out, base_mask, coords, &units, &info, outfile)
}

/// Build a `Complex32` image from either `(real, imag)` or `(amp, phase)` images.
pub(super) fn make_complex_image(
    outfile: &Path,
    real_path: Option<&Path>,
    imag_path: Option<&Path>,
    amp_path: Option<&Path>,
    phase_path: Option<&Path>,
) -> Result<(), ImageError> {
    if let (Some(rp), Some(ip)) = (
        real_path.filter(|p| !p.as_os_str().is_empty()),
        imag_path.filter(|p| !p.as_os_str().is_empty()),
    ) {
        let re_h = ImageHandle::open(rp).map_err(|e| ImageError::Io(e.to_string()))?;
        let im_h = ImageHandle::open(ip).map_err(|e| ImageError::Io(e.to_string()))?;
        if re_h.shape() != im_h.shape() {
            return Err(ImageError::ShapeMismatch {
                expected: re_h.shape().to_vec(),
                got: im_h.shape().to_vec(),
            });
        }
        let (re, re_mask, re_info) = read_handle_f32_and_info(&re_h)?;
        let (im, im_mask, _) = read_handle_f32_and_info(&im_h)?;
        let mask = combine_masks(re_mask, im_mask);
        let mut out = ArrayD::<Complex32>::zeros(IxDyn(re.shape()).f());
        Zip::from(&mut out)
            .and(&re)
            .and(&im)
            .for_each(|dst, &r, &i| {
                *dst = Complex32::new(r, i);
            });
        return finalize_c32_product(
            out,
            mask,
            re_h.coordinates().clone(),
            re_h.units(),
            &re_info,
            outfile,
        );
    }
    if let (Some(ap), Some(pp)) = (
        amp_path.filter(|p| !p.as_os_str().is_empty()),
        phase_path.filter(|p| !p.as_os_str().is_empty()),
    ) {
        let amp_h = ImageHandle::open(ap).map_err(|e| ImageError::Io(e.to_string()))?;
        let phase_h = ImageHandle::open(pp).map_err(|e| ImageError::Io(e.to_string()))?;
        if amp_h.shape() != phase_h.shape() {
            return Err(ImageError::ShapeMismatch {
                expected: amp_h.shape().to_vec(),
                got: phase_h.shape().to_vec(),
            });
        }
        let (amp, amp_mask, amp_info) = read_handle_f32_and_info(&amp_h)?;
        let (phase, phase_mask, _) = read_handle_f32_and_info(&phase_h)?;
        let mask = combine_masks(amp_mask, phase_mask);
        let rad = Unit::new("rad").expect("built-in rad");
        let unit_scale = if phase_h.units().is_empty() {
            1.0
        } else {
            let u = Unit::new(phase_h.units())
                .map_err(|e| ImageError::InvalidMetadata(e.to_string()))?;
            Quantity::with_unit(1.0, u)
                .get_value_in(&rad)
                .map_err(|e| ImageError::InvalidMetadata(e.to_string()))?
        };
        let is_pangle = stokes_axis_and_types(phase_h.coordinates())
            .is_ok_and(|(_, _, st)| st.contains(&StokesType::Pangle));
        let factor = if is_pangle {
            2.0 * unit_scale
        } else {
            unit_scale
        };
        let mut out = ArrayD::<Complex32>::zeros(IxDyn(amp.shape()).f());
        Zip::from(&mut out)
            .and(&amp)
            .and(&phase)
            .for_each(|dst, &a, &ph| {
                let ang = f64::from(ph) * factor;
                let (s, c) = ang.sin_cos();
                *dst = Complex32::new((f64::from(a) * c) as f32, (f64::from(a) * s) as f32);
            });
        return finalize_c32_product(
            out,
            mask,
            amp_h.coordinates().clone(),
            amp_h.units(),
            &amp_info,
            outfile,
        );
    }
    Err(ImageError::InvalidMetadata(
        "makecomplex requires either (real, imag) or (amp, phase)".into(),
    ))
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
    if nx == 0 || ny == 0 || nf == 0 {
        return Err(ImageError::InvalidMetadata(
            "imagepoltestimage dimensions must be positive".into(),
        ));
    }
    if sigma < 0.0 || !sigma.is_finite() {
        return Err(ImageError::InvalidMetadata(
            "sigma must be non-negative".into(),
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
        let freq = spec.to_world(&[ch as f64])?[0];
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
