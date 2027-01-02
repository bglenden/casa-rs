// SPDX-License-Identifier: LGPL-3.0-or-later

//! Noise estimation and analytical uncertainty propagation for `imagepol`.

use std::path::Path;
use std::sync::Mutex;

use casa_coordinates::StokesType;
use casa_core::ArrayD;
use ndarray::{IxDyn, ShapeBuilder, Zip};
use rayon::prelude::*;

use super::cache::{PolCache, PolSource, precheck_stokes_beams, precheck_total_pol_beams};
use super::stokes::{
    PolComponent, check_beams_equal_across_stokes, check_source_outfile, combine_opt_masks,
    ensure_output_paths_valid, eval_frac_pol_arrays, finalize_f32_product, replace_stokes_label,
    same_contiguous_layout, stokes_axis_and_types, total_pol_presence,
};
use crate::tool::ImageHandle;
use casa_images::{ImageError, ImageInfo};

#[derive(Clone, Copy, Default)]
struct Moments {
    count: usize,
    mean: f64,
    m2: f64,
}

impl Moments {
    #[inline]
    fn push(&mut self, x: f64) {
        self.count += 1;
        let delta = x - self.mean;
        self.mean += delta / self.count as f64;
        let delta2 = x - self.mean;
        self.m2 += delta * delta2;
    }

    #[inline]
    fn merge(self, other: Self) -> Self {
        if self.count == 0 {
            return other;
        }
        if other.count == 0 {
            return self;
        }
        let total = self.count + other.count;
        let delta = other.mean - self.mean;
        let mean = self.mean + delta * (other.count as f64 / total as f64);
        let m2 = self.m2
            + other.m2
            + delta * delta * (self.count as f64) * (other.count as f64) / (total as f64);
        Self {
            count: total,
            mean,
            m2,
        }
    }
}

/// Normalize CASA's `clip` parameter (`0.0` defaults to `10.0`, negative uses magnitude).
pub(super) fn normalize_clip(clip: f64) -> Result<f64, ImageError> {
    if !clip.is_finite() {
        return Err(ImageError::InvalidMetadata("clip must be finite".into()));
    }
    Ok(if clip == 0.0 { 10.0 } else { clip.abs() })
}

/// Validate that a caller-supplied `sigma` parameter is finite.
pub(super) fn validate_sigma(sigma: f64) -> Result<(), ImageError> {
    if !sigma.is_finite() {
        return Err(ImageError::InvalidMetadata("sigma must be finite".into()));
    }
    Ok(())
}

fn accumulate_moments(
    values: &ArrayD<f32>,
    mask: Option<&ArrayD<bool>>,
    filter: Option<(f64, f64)>,
) -> Moments {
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
    if let Some(m) = mask {
        if same_contiguous_layout(values, m)
            && let (Some(vs), Some(ms)) =
                (values.as_slice_memory_order(), m.as_slice_memory_order())
        {
            return vs
                .par_chunks(16_384)
                .zip(ms.par_chunks(16_384))
                .map(|(vc, mc)| {
                    let mut acc = Moments::default();
                    for (&v, &ok) in vc.iter().zip(mc) {
                        if ok && let Some(x) = keep(v) {
                            acc.push(x);
                        }
                    }
                    acc
                })
                .reduce(Moments::default, Moments::merge);
        }
        let mut acc = Moments::default();
        Zip::from(values).and(m).for_each(|&v, &ok| {
            if ok && let Some(x) = keep(v) {
                acc.push(x);
            }
        });
        return acc;
    }
    if let Some(vs) = values.as_slice_memory_order() {
        return vs
            .par_chunks(16_384)
            .map(|vc| {
                let mut acc = Moments::default();
                for &v in vc {
                    if let Some(x) = keep(v) {
                        acc.push(x);
                    }
                }
                acc
            })
            .reduce(Moments::default, Moments::merge);
    }
    let mut acc = Moments::default();
    for &v in values {
        if let Some(x) = keep(v) {
            acc.push(x);
        }
    }
    acc
}

/// Compute the 1-pass sigma-clipped sample standard deviation over valid finite pixels.
pub(super) fn clipped_stddev(
    values: &ArrayD<f32>,
    mask: Option<&ArrayD<bool>>,
    clip: f64,
) -> Result<f64, ImageError> {
    let eff_clip = normalize_clip(clip)?;
    let raw = accumulate_moments(values, mask, None);
    if raw.count < 2 {
        return Err(ImageError::InvalidMetadata(
            "insufficient unmasked pixels to compute sigma".into(),
        ));
    }
    let sd0 = (raw.m2 / (raw.count as f64 - 1.0)).max(0.0).sqrt();
    if sd0 == 0.0 {
        return Ok(0.0);
    }

    let limit = eff_clip * sd0;
    let clipped = accumulate_moments(values, mask, Some((raw.mean, limit)));
    if clipped.count < 2 {
        return Ok(sd0);
    }
    Ok((clipped.m2 / (clipped.count as f64 - 1.0)).max(0.0).sqrt())
}

pub(super) fn sigma_stokes(
    source: &PolSource<'_>,
    which: PolComponent,
    clip: f64,
) -> Result<f64, ImageError> {
    let eff_clip = normalize_clip(clip)?;
    source.cached_sigma(which, eff_clip, |plane| {
        clipped_stddev(&plane.data, plane.mask.as_ref(), eff_clip)
    })
}

pub(super) fn sigma_linpolint(
    source: &PolSource<'_>,
    clip: f64,
    sigma: f64,
) -> Result<f64, ImageError> {
    validate_sigma(sigma)?;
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
    if sigma > 0.0 {
        return Ok(sigma);
    }
    let sq = sigma_stokes(source, PolComponent::Q, clip)?;
    let su = sigma_stokes(source, PolComponent::U, clip)?;
    Ok(0.5 * (sq + su))
}

pub(super) fn sigma_totpolint(
    source: &PolSource<'_>,
    clip: f64,
    sigma: f64,
) -> Result<f64, ImageError> {
    validate_sigma(sigma)?;
    precheck_total_pol_beams(source, false)?;
    resolve_sigma(source, clip, sigma)
}

pub(super) fn sigma_default(source: &PolSource<'_>, clip: f64) -> Result<f64, ImageError> {
    let eff_clip = normalize_clip(clip)?;
    let (_, _, types) = stokes_axis_and_types(source.handle.coordinates())?;
    if types.contains(&StokesType::V) {
        return sigma_stokes(source, PolComponent::V, eff_clip);
    }
    if types.contains(&StokesType::Q) && types.contains(&StokesType::U) {
        let sq = sigma_stokes(source, PolComponent::Q, eff_clip)?;
        let su = sigma_stokes(source, PolComponent::U, eff_clip)?;
        return Ok(0.5 * (sq + su));
    }
    if types.contains(&StokesType::I) {
        return sigma_stokes(source, PolComponent::I, eff_clip);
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
    validate_sigma(sigma)?;
    if sigma > 0.0 {
        Ok(sigma)
    } else {
        sigma_default(source, clip)
    }
}

/// CASA forms a Float error image in the desired angle units before
/// filtering channels or constructing inverse-variance weights.
pub(super) fn position_angle_error(q: f32, u: f32, half_sigma: f32) -> Option<f32> {
    if !q.is_finite() || !u.is_finite() || !half_sigma.is_finite() {
        return None;
    }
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
    check_source_outfile(source, outfile)?;
    validate_sigma(sigma)?;
    precheck_stokes_beams(source, &[PolComponent::Q, PolComponent::U])?;
    let sig = resolve_sigma(source, clip, sigma)?;
    source.warm_planes(&[PolComponent::Q, PolComponent::U])?;
    let (q, mut coords, _, _) = source.get_plane(PolComponent::Q, None, None, false)?;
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
    finalize_f32_product(
        out,
        Some(mask),
        coords,
        "deg",
        &ImageInfo::default(),
        outfile,
    )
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
        ImageInfo,
    ),
    ImageError,
> {
    validate_sigma(sigma)?;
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
    // CASA propagates the same thermal noise estimate for both P and I
    // (avoiding Stokes-I source-flux variance).
    let sig = if sigma > 0.0 {
        sigma
    } else if total {
        sigma_default(source, clip)?
    } else {
        sigma_linpolint(source, clip, -1.0)?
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

    let shape = i_plane.data.shape();
    let mut mask = combine_opt_masks(&[
        q_opt.as_ref().and_then(|p| p.mask.as_ref()),
        u_opt.as_ref().and_then(|p| p.mask.as_ref()),
        v_opt.as_ref().and_then(|p| p.mask.as_ref()),
        i_plane.mask.as_ref(),
    ])
    .unwrap_or_else(|| ArrayD::from_elem(IxDyn(shape).f(), true));
    let mut out = ArrayD::<f32>::zeros(IxDyn(shape).f());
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
            let i_abs = f64::from(iv).abs();
            // Equivalent to |P/I| * sqrt((sig/P)^2 + (sig/I)^2) without dividing by P == 0.
            let frac = p2.sqrt() / i_abs;
            let err = ((sig / i_abs) * (1.0 + frac * frac).sqrt()) as f32;
            if err.is_finite() {
                *dst = err;
            } else {
                *dst = 0.0;
                *ok = false;
            }
        });
    Ok((out, mask, coords, ImageInfo::default()))
}

pub(super) fn compute_sigma_frac_pol(
    source: &PolSource<'_>,
    total: bool,
    clip: f64,
    sigma: f64,
    outfile: Option<&Path>,
) -> Result<ImageHandle, ImageError> {
    check_source_outfile(source, outfile)?;
    let (out, mask, coords, info) = eval_sigma_frac_pol_arrays(source, total, clip, sigma)?;
    finalize_f32_product(out, Some(mask), coords, "", &info, outfile)
}

fn check_depol_shapes(h1: &ImageHandle, h2: &ImageHandle) -> Result<(), ImageError> {
    let (_, ax1, _) = stokes_axis_and_types(h1.coordinates())?;
    let (_, ax2, _) = stokes_axis_and_types(h2.coordinates())?;
    let mut s1 = h1.shape().to_vec();
    let mut s2 = h2.shape().to_vec();
    s1[ax1] = 1;
    s2[ax2] = 1;
    if s1 != s2 {
        return Err(ImageError::ShapeMismatch {
            expected: s1,
            got: s2,
        });
    }
    Ok(())
}

pub(super) fn compute_depolratio(
    source1: &PolSource<'_>,
    other_path: &Path,
    debias: bool,
    clip: f64,
    sigma: f64,
    outfile: Option<&Path>,
) -> Result<ImageHandle, ImageError> {
    if let Some(out) = outfile {
        let mut inputs = vec![other_path];
        if let Some(p1) = source1.handle.path() {
            inputs.push(p1);
        }
        ensure_output_paths_valid(&[out], &inputs)?;
    }
    if debias {
        validate_sigma(sigma)?;
        normalize_clip(clip)?;
    }
    let handle2 = ImageHandle::open(other_path).map_err(|e| ImageError::Io(e.to_string()))?;
    check_depol_shapes(source1.handle, &handle2)?;
    let cache2 = Mutex::new(PolCache::default());
    let source2 = PolSource::with_cache(&handle2, &cache2);
    let (d1, m1, coords1, info1) = eval_frac_pol_arrays(source1, false, debias, clip, sigma)?;
    let (d2, m2, _, _) = eval_frac_pol_arrays(&source2, false, debias, clip, sigma)?;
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
            let (v1, v2) = (d1_s[idx], d2_s[idx]);
            if !*ok || !v1.is_finite() || !v2.is_finite() || v2 == 0.0 {
                *dst = 0.0;
                *ok = false;
            } else {
                let ratio = (f64::from(v1) / f64::from(v2)) as f32;
                if ratio.is_finite() {
                    *dst = ratio;
                } else {
                    *dst = 0.0;
                    *ok = false;
                }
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
    if let Some(out) = outfile {
        let mut inputs = vec![other_path];
        if let Some(p1) = source1.handle.path() {
            inputs.push(p1);
        }
        ensure_output_paths_valid(&[out], &inputs)?;
    }
    validate_sigma(sigma)?;
    let handle2 = ImageHandle::open(other_path).map_err(|e| ImageError::Io(e.to_string()))?;
    check_depol_shapes(source1.handle, &handle2)?;
    let cache2 = Mutex::new(PolCache::default());
    let source2 = PolSource::with_cache(&handle2, &cache2);
    let (d1, m1, coords1, info1) = eval_frac_pol_arrays(source1, false, debias, clip, sigma)?;
    let (d2, m2, _, _) = eval_frac_pol_arrays(&source2, false, debias, clip, sigma)?;
    let (sd1, msd1, _, _) = eval_sigma_frac_pol_arrays(source1, false, clip, sigma)?;
    let (sd2, msd2, _, _) = eval_sigma_frac_pol_arrays(&source2, false, clip, sigma)?;
    let mut mask = combine_opt_masks(&[m1.as_ref(), m2.as_ref(), Some(&msd1), Some(&msd2)])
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
            let (v1, v2, s1, s2) = (d1_s[idx], d2_s[idx], sd1_s[idx], sd2_s[idx]);
            if !*ok
                || !v1.is_finite()
                || !v2.is_finite()
                || !s1.is_finite()
                || !s2.is_finite()
                || v2 == 0.0
            {
                *dst = 0.0;
                *ok = false;
                return;
            }
            let r = f64::from(v1) / f64::from(v2);
            // Equivalent to |r| * sqrt((s1/v1)^2 + (s2/v2)^2) without dividing by v1 == 0.
            let err = (f64::from(s1).hypot(r * f64::from(s2)) / f64::from(v2).abs()) as f32;
            if err.is_finite() {
                *dst = err;
            } else {
                *dst = 0.0;
                *ok = false;
            }
        });
    finalize_f32_product(out, Some(mask), coords1, "", &info1, outfile)
}
