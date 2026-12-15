// SPDX-License-Identifier: LGPL-3.0-or-later

//! Noise estimation and analytical uncertainty propagation for `imagepol`.

use std::path::Path;

use casa_coordinates::StokesType;
use casa_core::ArrayD;
use ndarray::{IxDyn, ShapeBuilder};
use rayon::prelude::*;

use super::cache::{PolSource, precheck_stokes_beams, precheck_stokes_beams_with_optional_v};
use super::stokes::{
    PolComponent, check_beams_equal_across_stokes, combine_opt_masks, eval_frac_pol_arrays,
    finalize_f32_product, replace_stokes_label, stokes_axis_and_types,
};
use crate::tool::ImageHandle;
use casa_images::ImageError;

fn accumulate_moments(
    values: &ArrayD<f32>,
    mask: Option<&ArrayD<bool>>,
    filter: Option<(f64, f64)>,
) -> (f64, f64, usize) {
    let val_slice = values.as_slice_memory_order();
    let mask_slice = mask.and_then(|m| m.as_slice_memory_order());
    let keep = |v: f32| -> Option<f64> {
        if !v.is_finite() {
            return None;
        }
        let x = f64::from(v);
        if let Some((mean, limit)) = filter
            && (x - mean).abs() > limit
        {
            return None;
        }
        Some(x)
    };
    match (val_slice, mask_slice) {
        (Some(vs), Some(ms)) => vs
            .par_chunks(16_384)
            .zip(ms.par_chunks(16_384))
            .map(|(vc, mc)| {
                let (mut s, mut ss, mut c) = (0.0_f64, 0.0_f64, 0_usize);
                for (&v, &ok) in vc.iter().zip(mc) {
                    if ok && let Some(x) = keep(v) {
                        s += x;
                        ss += x * x;
                        c += 1;
                    }
                }
                (s, ss, c)
            })
            .reduce(|| (0.0, 0.0, 0), |a, b| (a.0 + b.0, a.1 + b.1, a.2 + b.2)),
        (Some(vs), None) => vs
            .par_chunks(16_384)
            .map(|vc| {
                let (mut s, mut ss, mut c) = (0.0_f64, 0.0_f64, 0_usize);
                for &v in vc {
                    if let Some(x) = keep(v) {
                        s += x;
                        ss += x * x;
                        c += 1;
                    }
                }
                (s, ss, c)
            })
            .reduce(|| (0.0, 0.0, 0), |a, b| (a.0 + b.0, a.1 + b.1, a.2 + b.2)),
        _ => {
            let (mut s, mut ss, mut c) = (0.0_f64, 0.0_f64, 0_usize);
            if let Some(m) = mask {
                for (&v, &ok) in values.iter().zip(m.iter()) {
                    if ok && let Some(x) = keep(v) {
                        s += x;
                        ss += x * x;
                        c += 1;
                    }
                }
            } else {
                for &v in values.iter() {
                    if let Some(x) = keep(v) {
                        s += x;
                        ss += x * x;
                        c += 1;
                    }
                }
            }
            (s, ss, c)
        }
    }
}

/// Compute the 1-pass sigma-clipped sample standard deviation over valid finite pixels.
pub(super) fn clipped_stddev(
    values: &ArrayD<f32>,
    mask: Option<&ArrayD<bool>>,
    clip: f64,
) -> Result<f64, ImageError> {
    let (sum, sumsq, count) = accumulate_moments(values, mask, None);
    if count < 2 {
        return Err(ImageError::InvalidMetadata(
            "insufficient unmasked pixels to compute sigma".into(),
        ));
    }
    let mean = sum / count as f64;
    let var = ((sumsq - sum * mean) / (count as f64 - 1.0)).max(0.0);
    let sd0 = var.sqrt();
    if clip <= 0.0 || sd0 == 0.0 {
        return Ok(sd0);
    }

    let limit = clip * sd0;
    let (c_sum, c_sumsq, c_count) = accumulate_moments(values, mask, Some((mean, limit)));
    if c_count < 2 {
        return Ok(sd0);
    }
    let c_mean = c_sum / c_count as f64;
    let c_var = ((c_sumsq - c_sum * c_mean) / (c_count as f64 - 1.0)).max(0.0);
    Ok(c_var.sqrt())
}

pub(super) fn sigma_stokes(
    source: &PolSource<'_>,
    which: PolComponent,
    clip: f64,
) -> Result<f64, ImageError> {
    source.cached_sigma(which, clip, |plane| {
        clipped_stddev(&plane.data, plane.mask.as_ref(), clip)
    })
}

pub(super) fn sigma_linpolint(
    source: &PolSource<'_>,
    clip: f64,
    sigma: f64,
) -> Result<f64, ImageError> {
    if sigma > 0.0 {
        return Ok(sigma);
    }
    let (_, _, types) = stokes_axis_and_types(source.handle.coordinates())?;
    let q_idx = types
        .iter()
        .position(|&t| t == StokesType::Q)
        .ok_or_else(|| ImageError::InvalidMetadata("Image has no Stokes Q plane".into()))?;
    let u_idx = types
        .iter()
        .position(|&t| t == StokesType::U)
        .ok_or_else(|| ImageError::InvalidMetadata("Image has no Stokes U plane".into()))?;
    check_beams_equal_across_stokes(&source.info()?, &[q_idx, u_idx])?;
    let sq = sigma_stokes(source, PolComponent::Q, clip)?;
    let su = sigma_stokes(source, PolComponent::U, clip)?;
    Ok(0.5 * (sq + su))
}

pub(super) fn sigma_default(source: &PolSource<'_>, clip: f64) -> Result<f64, ImageError> {
    let (_, _, types) = stokes_axis_and_types(source.handle.coordinates())?;
    if types.contains(&StokesType::V) {
        return sigma_stokes(source, PolComponent::V, clip);
    }
    if types.contains(&StokesType::Q) && types.contains(&StokesType::U) {
        let sq = sigma_stokes(source, PolComponent::Q, clip)?;
        let su = sigma_stokes(source, PolComponent::U, clip)?;
        return Ok(0.5 * (sq + su));
    }
    if types.contains(&StokesType::I) {
        return sigma_stokes(source, PolComponent::I, clip);
    }
    Err(ImageError::InvalidMetadata(
        "Image has no V, Q+U, or I Stokes planes to estimate noise".into(),
    ))
}

pub(super) fn resolve_sigma(
    source: &PolSource<'_>,
    clip: f64,
    sigma: f64,
) -> Result<f64, ImageError> {
    if sigma > 0.0 {
        Ok(sigma)
    } else {
        sigma_default(source, clip)
    }
}

/// CASA forms a Float error image in the desired angle units before
/// filtering channels or constructing inverse-variance weights.
pub(super) fn position_angle_error(q: f32, u: f32, half_sigma: f32) -> Option<f32> {
    let amplitude = q.hypot(u);
    if !amplitude.is_finite() || amplitude == 0.0 {
        return None;
    }
    let error = half_sigma / amplitude;
    error.is_finite().then_some(error)
}

pub(super) fn compute_sigma_linpolposang(
    source: &PolSource<'_>,
    clip: f64,
    sigma: f64,
    outfile: Option<&Path>,
) -> Result<ImageHandle, ImageError> {
    precheck_stokes_beams(source, &[PolComponent::Q, PolComponent::U])?;
    let sig = resolve_sigma(source, clip, sigma)?;
    source.warm_planes(&[PolComponent::Q, PolComponent::U])?;
    let (q, mut coords, _, mut info) = source.get_plane(PolComponent::Q, None, None, false)?;
    let (u, _, _, _) = source.get_plane(PolComponent::U, None, None, false)?;
    replace_stokes_label(&mut coords, StokesType::Pangle)?;
    let mut mask = combine_opt_masks(&[q.mask.as_ref(), u.mask.as_ref()])
        .unwrap_or_else(|| ArrayD::from_elem(IxDyn(q.data.shape()).f(), true));
    let mut out = ArrayD::<f32>::zeros(IxDyn(q.data.shape()).f());
    let factor = (0.5 * sig).to_degrees() as f32;
    let q_s = q.data.as_slice_memory_order().expect("contiguous");
    let u_s = u.data.as_slice_memory_order().expect("contiguous");
    let out_s = out.as_slice_memory_order_mut().expect("contiguous");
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
            if let Some(error) = position_angle_error(q_s[idx], u_s[idx], factor) {
                *dst = error;
            } else {
                *dst = 0.0;
                *ok = false;
            }
        });
    if info.beam_set.is_multi() {
        info.beam_set = Default::default();
    }
    finalize_f32_product(out, Some(mask), coords, "deg", &info, outfile)
}

fn eval_sigma_frac_pol_arrays(
    source: &PolSource<'_>,
    total: bool,
    clip: f64,
    sigma: f64,
) -> Result<
    (
        ArrayD<f32>,
        ArrayD<bool>,
        casa_coordinates::CoordinateSystem,
        casa_images::ImageInfo,
    ),
    ImageError,
> {
    if total {
        precheck_stokes_beams_with_optional_v(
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
        precheck_stokes_beams(source, &[PolComponent::I, PolComponent::Q, PolComponent::U])?;
        source.warm_planes(&[PolComponent::I, PolComponent::Q, PolComponent::U])?;
    }
    let sig_pol = if sigma > 0.0 {
        sigma
    } else if total {
        sigma_default(source, clip)?
    } else {
        sigma_linpolint(source, clip, -1.0)?
    };
    let sig_i = if sigma > 0.0 {
        sigma
    } else {
        sigma_stokes(source, PolComponent::I, clip)?
    };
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

    let mut mask = combine_opt_masks(&[
        q.mask.as_ref(),
        u.mask.as_ref(),
        v_opt.as_ref().and_then(|(v, _, _, _)| v.mask.as_ref()),
        i_plane.mask.as_ref(),
    ])
    .unwrap_or_else(|| ArrayD::from_elem(IxDyn(q.data.shape()).f(), true));
    let mut out = ArrayD::<f32>::zeros(IxDyn(q.data.shape()).f());
    let sp2 = sig_pol * sig_pol;
    let si2 = sig_i * sig_i;
    let q_s = q.data.as_slice_memory_order().expect("contiguous");
    let u_s = u.data.as_slice_memory_order().expect("contiguous");
    let v_s = v_opt
        .as_ref()
        .map(|(v, _, _, _)| v.data.as_slice_memory_order().expect("contiguous"));
    let i_s = i_plane.data.as_slice_memory_order().expect("contiguous");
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
            let p = f64::from((q_s[idx] * q_s[idx] + u_s[idx] * u_s[idx] + vv * vv).sqrt());
            if p <= 0.0 {
                *dst = 0.0;
                *ok = false;
            } else {
                let i = f64::from(iv);
                let f = p / i;
                *dst = (f.abs() * (sp2 / (p * p) + si2 / (i * i)).sqrt()) as f32;
            }
        });
    Ok((out, mask, coords, info))
}

pub(super) fn compute_sigma_frac_pol(
    source: &PolSource<'_>,
    total: bool,
    clip: f64,
    sigma: f64,
    outfile: Option<&Path>,
) -> Result<ImageHandle, ImageError> {
    let (out, mask, coords, info) = eval_sigma_frac_pol_arrays(source, total, clip, sigma)?;
    finalize_f32_product(out, Some(mask), coords, "", &info, outfile)
}

pub(super) fn compute_depolratio(
    source1: &PolSource<'_>,
    other_path: &Path,
    debias: bool,
    clip: f64,
    sigma: f64,
    outfile: Option<&Path>,
) -> Result<ImageHandle, ImageError> {
    let handle2 = ImageHandle::open(other_path).map_err(|e| ImageError::Io(e.to_string()))?;
    let source2 = PolSource::uncached(&handle2);
    let sig1 = resolve_sigma(source1, clip, sigma)?;
    let sig2 = resolve_sigma(&source2, clip, sigma)?;
    let (d1, m1, coords1, info1) = eval_frac_pol_arrays(source1, false, debias, sig1)?;
    let (d2, m2, _, _) = eval_frac_pol_arrays(&source2, false, debias, sig2)?;
    if d1.shape() != d2.shape() {
        return Err(ImageError::ShapeMismatch {
            expected: d1.shape().to_vec(),
            got: d2.shape().to_vec(),
        });
    }
    let mut mask = combine_opt_masks(&[m1.as_ref(), m2.as_ref()])
        .unwrap_or_else(|| ArrayD::from_elem(IxDyn(d1.shape()).f(), true));
    let mut out = ArrayD::<f32>::zeros(IxDyn(d1.shape()).f());
    let d1_s = d1.as_slice_memory_order().expect("contiguous");
    let d2_s = d2.as_slice_memory_order().expect("contiguous");
    let out_s = out.as_slice_memory_order_mut().expect("contiguous");
    let m_s = mask.as_slice_memory_order_mut().expect("contiguous");
    (0..d1_s.len())
        .into_par_iter()
        .zip(out_s.par_iter_mut())
        .zip(m_s.par_iter_mut())
        .for_each(|((idx, dst), ok)| {
            if !*ok || d2_s[idx] == 0.0 {
                *dst = 0.0;
                *ok = false;
            } else {
                *dst = d1_s[idx] / d2_s[idx];
            }
        });
    finalize_f32_product(out, Some(mask), coords1, "", &info1, outfile)
}

pub(super) fn compute_sigma_depolratio(
    source1: &PolSource<'_>,
    other_path: &Path,
    debias: bool,
    clip: f64,
    sigma: f64,
    outfile: Option<&Path>,
) -> Result<ImageHandle, ImageError> {
    let handle2 = ImageHandle::open(other_path).map_err(|e| ImageError::Io(e.to_string()))?;
    let cache2 = std::sync::Mutex::new(super::cache::PolCache::default());
    let source2 = PolSource::with_cache(&handle2, &cache2);
    let sig1 = resolve_sigma(source1, clip, sigma)?;
    let sig2 = resolve_sigma(&source2, clip, sigma)?;
    let (d1, m1, coords1, info1) = eval_frac_pol_arrays(source1, false, debias, sig1)?;
    let (d2, m2, _, _) = eval_frac_pol_arrays(&source2, false, debias, sig2)?;
    let (sd1, _, _, _) = eval_sigma_frac_pol_arrays(source1, false, clip, sigma)?;
    let (sd2, _, _, _) = eval_sigma_frac_pol_arrays(&source2, false, clip, sigma)?;
    if d1.shape() != d2.shape() {
        return Err(ImageError::ShapeMismatch {
            expected: d1.shape().to_vec(),
            got: d2.shape().to_vec(),
        });
    }
    let mut mask = combine_opt_masks(&[m1.as_ref(), m2.as_ref()])
        .unwrap_or_else(|| ArrayD::from_elem(IxDyn(d1.shape()).f(), true));
    let mut out = ArrayD::<f32>::zeros(IxDyn(d1.shape()).f());
    let d1_s = d1.as_slice_memory_order().expect("contiguous");
    let d2_s = d2.as_slice_memory_order().expect("contiguous");
    let sd1_s = sd1.as_slice_memory_order().expect("contiguous");
    let sd2_s = sd2.as_slice_memory_order().expect("contiguous");
    let out_s = out.as_slice_memory_order_mut().expect("contiguous");
    let m_s = mask.as_slice_memory_order_mut().expect("contiguous");
    (0..d1_s.len())
        .into_par_iter()
        .zip(out_s.par_iter_mut())
        .zip(m_s.par_iter_mut())
        .for_each(|((idx, dst), ok)| {
            let v1 = d1_s[idx];
            let v2 = d2_s[idx];
            if !*ok || v1 == 0.0 || v2 == 0.0 {
                *dst = 0.0;
                *ok = false;
            } else {
                let r = f64::from(v1) / f64::from(v2);
                let rel1 = f64::from(sd1_s[idx]) / f64::from(v1);
                let rel2 = f64::from(sd2_s[idx]) / f64::from(v2);
                *dst = (r.abs() * (rel1 * rel1 + rel2 * rel2).sqrt()) as f32;
            }
        });
    finalize_f32_product(out, Some(mask), coords1, "", &info1, outfile)
}
