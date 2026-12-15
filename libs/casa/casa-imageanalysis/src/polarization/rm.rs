// SPDX-License-Identifier: LGPL-3.0-or-later

//! Weighted linear least-squares Rotation Measure solver (Leahy et al. 1986 Appendix A.1).

use std::f64::consts::PI;
use std::path::PathBuf;

use casa_coordinates::{
    Coordinate, CoordinateModel, CoordinateSystem, CoordinateType, StokesCoordinate, StokesType,
};
use casa_core::ArrayD;
use ndarray::{IxDyn, ShapeBuilder};
use rayon::prelude::*;

use super::cache::{PolSource, precheck_stokes_beams};
use super::sigma::resolve_sigma;
use super::stokes::{
    PolComponent, SPEED_OF_LIGHT_M_S, combine_opt_masks, finalize_f32_product,
    stokes_axis_and_types,
};
use casa_images::{ImageError, ImageInfo};

/// Options for [`ImagePolTool::rotation_measure`](crate::ImagePolTool::rotation_measure).
#[derive(Debug, Clone)]
pub struct RotationMeasureOptions {
    /// Output Rotation Measure image path (`rad/m^2`). Empty skips writing.
    pub rm: Option<PathBuf>,
    /// Output Rotation Measure error image path (`rad/m^2`).
    pub rmerr: Option<PathBuf>,
    /// Output intrinsic PA at zero wavelength image path (`deg`).
    pub pa0: Option<PathBuf>,
    /// Output PA0 error image path (`deg`).
    pub pa0err: Option<PathBuf>,
    /// Output number-of-pi-turns image path.
    pub nturns: Option<PathBuf>,
    /// Output reduced chi-squared image path.
    pub chisq: Option<PathBuf>,
    /// Thermal noise estimate in Q/U; `< 0` triggers automatic estimation.
    pub sigma: f64,
    /// Foreground RM (`rad/m^2`) subtracted before fitting and added back to `rm`.
    pub rmfg: f64,
    /// Maximum `|RM|` (`rad/m^2`) for n-pi ambiguity resolution (`<= 0` skips grid search).
    pub rmmax: f64,
    /// Maximum position-angle uncertainty (`deg`) per channel allowed in fit.
    pub maxpaerr: f64,
}

impl Default for RotationMeasureOptions {
    fn default() -> Self {
        Self {
            rm: None,
            rmerr: None,
            pa0: None,
            pa0err: None,
            nturns: None,
            chisq: None,
            sigma: -1.0,
            rmfg: 0.0,
            rmmax: 0.0,
            maxpaerr: 1e30,
        }
    }
}

struct RmPixelScratch {
    t_pts: Vec<f64>,
    y_pts: Vec<f64>,
    w_pts: Vec<f64>,
    unwrapped: Vec<f64>,
    turns: Vec<f64>,
    trial_y: Vec<f64>,
}

/// Solve per-pixel Rotation Measure and intrinsic PA0 across frequency channels.
pub(super) fn run_rotation_measure(
    source: &PolSource<'_>,
    opts: &RotationMeasureOptions,
) -> Result<(), ImageError> {
    precheck_stokes_beams(source, &[PolComponent::Q, PolComponent::U])?;
    let coords = source.handle.coordinates().clone();
    let spec_coord_idx = coords
        .find_coordinate(CoordinateType::Spectral)
        .ok_or_else(|| ImageError::InvalidMetadata("Image has no spectral axis".into()))?;
    let spec_axis = coords
        .coordinate_pixel_axes(spec_coord_idx)
        .and_then(|v| v.into_iter().flatten().next())
        .ok_or_else(|| {
            ImageError::InvalidMetadata("Spectral coordinate has no pixel axis".into())
        })?;
    let nchan = source.handle.shape()[spec_axis];
    if nchan <= 2 {
        return Err(ImageError::InvalidMetadata(format!(
            "rotationmeasure requires > 2 frequency channels, got {nchan}"
        )));
    }
    let CoordinateModel::Spectral(spec_coord) = coords.coordinate(spec_coord_idx) else {
        return Err(ImageError::InvalidMetadata(
            "Expected spectral coordinate".into(),
        ));
    };
    let sigma = resolve_sigma(source, 10.0, opts.sigma)?;
    source.warm_planes(&[PolComponent::Q, PolComponent::U])?;
    let (q, _, _, _) = source.get_plane(PolComponent::Q, None, None, false)?;
    let (u, _, _, _) = source.get_plane(PolComponent::U, None, None, false)?;

    let lam2: Vec<f64> = (0..nchan)
        .map(|c| {
            let f_hz = spec_coord.to_world(&[c as f64])?[0];
            let lam = SPEED_OF_LIGHT_M_S / f_hz;
            Ok(lam * lam)
        })
        .collect::<Result<_, ImageError>>()?;

    let q_shape = q.data.shape().to_vec();
    let (_, stokes_axis, _) = stokes_axis_and_types(&coords)?;
    let out_shape_no_stokes: Vec<usize> = q_shape
        .iter()
        .enumerate()
        .filter(|&(ax, _)| ax != stokes_axis && ax != spec_axis)
        .map(|(_, &len)| len)
        .collect();
    let out_shape_pa0: Vec<usize> = q_shape
        .iter()
        .enumerate()
        .filter(|&(ax, _)| ax != spec_axis)
        .map(|(_, &len)| len)
        .collect();

    let n_spatial: usize = out_shape_no_stokes.iter().product();
    let q_s = q.data.as_slice_memory_order().expect("contiguous");
    let u_s = u.data.as_slice_memory_order().expect("contiguous");
    let combined_mask = combine_opt_masks(&[q.mask.as_ref(), u.mask.as_ref()]);
    let m_s = combined_mask
        .as_ref()
        .map(|m| m.as_slice_memory_order().expect("contiguous"));

    let (spatial_strides, spec_stride) = axis_strides(&q_shape, stokes_axis, spec_axis);
    let mut chan_order: Vec<usize> = (0..nchan).collect();
    chan_order.sort_by(|&a, &b| lam2[a].total_cmp(&lam2[b]));

    let want = |p: &Option<PathBuf>| p.as_ref().is_some_and(|b| !b.as_os_str().is_empty());
    let mut rm_out = want(&opts.rm).then(|| vec![0.0_f32; n_spatial]);
    let mut rmerr_out = want(&opts.rmerr).then(|| vec![0.0_f32; n_spatial]);
    let mut pa0_out = want(&opts.pa0).then(|| vec![0.0_f32; n_spatial]);
    let mut pa0err_out = want(&opts.pa0err).then(|| vec![0.0_f32; n_spatial]);
    let mut nturns_out = want(&opts.nturns).then(|| vec![0.0_f32; n_spatial]);
    let mut chisq_out = want(&opts.chisq).then(|| vec![0.0_f32; n_spatial]);
    let mut mask_out = vec![true; n_spatial];

    let maxpaerr_rad = opts.maxpaerr.to_radians();
    let spatial_dims = out_shape_no_stokes.clone();

    let rm_ptr = rm_out.as_deref_mut().map(|s| s.as_mut_ptr() as usize);
    let rme_ptr = rmerr_out.as_deref_mut().map(|s| s.as_mut_ptr() as usize);
    let pa_ptr = pa0_out.as_deref_mut().map(|s| s.as_mut_ptr() as usize);
    let pae_ptr = pa0err_out.as_deref_mut().map(|s| s.as_mut_ptr() as usize);
    let nt_ptr = nturns_out.as_deref_mut().map(|s| s.as_mut_ptr() as usize);
    let csq_ptr = chisq_out.as_deref_mut().map(|s| s.as_mut_ptr() as usize);

    mask_out.par_iter_mut().enumerate().for_each_init(
        || RmPixelScratch {
            t_pts: Vec::with_capacity(nchan),
            y_pts: Vec::with_capacity(nchan),
            w_pts: Vec::with_capacity(nchan),
            unwrapped: Vec::with_capacity(nchan),
            turns: Vec::with_capacity(nchan),
            trial_y: Vec::with_capacity(nchan),
        },
        |scratch, (idx, ok_dst)| {
            let base = spatial_base_offset(idx, &spatial_dims, &spatial_strides);
            scratch.t_pts.clear();
            scratch.y_pts.clear();
            scratch.w_pts.clear();
            for &ch in &chan_order {
                let off = base + ch * spec_stride;
                if let Some(ms) = m_s
                    && !ms[off]
                {
                    continue;
                }
                let qv = f64::from(q_s[off]);
                let uv = f64::from(u_s[off]);
                if !qv.is_finite() || !uv.is_finite() {
                    continue;
                }
                let amp = qv.hypot(uv);
                if amp <= 0.0 {
                    continue;
                }
                let pa_err = 0.5 * sigma / amp;
                if pa_err > maxpaerr_rad {
                    continue;
                }
                let chi = 0.5 * uv.atan2(qv) - opts.rmfg * lam2[ch];
                scratch.t_pts.push(lam2[ch]);
                scratch.y_pts.push(chi);
                let err_safe = pa_err.max(1e-12);
                scratch.w_pts.push(1.0 / (err_safe * err_safe));
            }
            if scratch.t_pts.len() < 2 {
                *ok_dst = false;
                return;
            }
            let fit = fit_rm_pixel(
                &scratch.t_pts,
                &scratch.y_pts,
                &scratch.w_pts,
                opts.rmmax,
                opts.rmfg,
                &mut scratch.unwrapped,
                &mut scratch.turns,
                &mut scratch.trial_y,
            );
            // SAFETY: each index `idx` in `0..n_spatial` is visited by at most one rayon iteration.
            unsafe {
                if let Some(p) = rm_ptr {
                    *(p as *mut f32).add(idx) = fit.rm as f32;
                }
                if let Some(p) = rme_ptr {
                    *(p as *mut f32).add(idx) = fit.rm_err as f32;
                }
                if let Some(p) = pa_ptr {
                    *(p as *mut f32).add(idx) = fit.pa0_deg as f32;
                }
                if let Some(p) = pae_ptr {
                    *(p as *mut f32).add(idx) = fit.pa0_err_deg as f32;
                }
                if let Some(p) = nt_ptr {
                    *(p as *mut f32).add(idx) = fit.nturns as f32;
                }
                if let Some(p) = csq_ptr {
                    *(p as *mut f32).add(idx) = fit.chisq as f32;
                }
            }
        },
    );

    let coords_no_stokes = drop_axes_from_coords(&coords, &[spec_axis, stokes_axis])?;
    let coords_pa0 = drop_spec_set_pangle(&coords, spec_axis)?;
    let has_mask = mask_out.par_iter().any(|&v| !v);
    let mask_no_stokes = has_mask.then(|| {
        ArrayD::from_shape_vec(IxDyn(&out_shape_no_stokes).f(), mask_out.clone()).unwrap()
    });
    let mask_pa0 =
        has_mask.then(|| ArrayD::from_shape_vec(IxDyn(&out_shape_pa0).f(), mask_out).unwrap());
    let empty_info = ImageInfo::default();

    let write_2d =
        |target: Option<&PathBuf>, buf: Option<Vec<f32>>, unit: &str| -> Result<(), ImageError> {
            if let (Some(p), Some(buf)) = (target.filter(|p| !p.as_os_str().is_empty()), buf) {
                let arr = ArrayD::from_shape_vec(IxDyn(&out_shape_no_stokes).f(), buf).unwrap();
                finalize_f32_product(
                    arr,
                    mask_no_stokes.clone(),
                    coords_no_stokes.clone(),
                    unit,
                    &empty_info,
                    Some(p),
                )?;
            }
            Ok(())
        };
    let write_pa0 = |target: Option<&PathBuf>, buf: Option<Vec<f32>>| -> Result<(), ImageError> {
        if let (Some(p), Some(buf)) = (target.filter(|p| !p.as_os_str().is_empty()), buf) {
            let arr = ArrayD::from_shape_vec(IxDyn(&out_shape_pa0).f(), buf).unwrap();
            finalize_f32_product(
                arr,
                mask_pa0.clone(),
                coords_pa0.clone(),
                "deg",
                &empty_info,
                Some(p),
            )?;
        }
        Ok(())
    };

    write_2d(opts.rm.as_ref(), rm_out, "rad/m/m")?;
    write_2d(opts.rmerr.as_ref(), rmerr_out, "rad/m/m")?;
    write_pa0(opts.pa0.as_ref(), pa0_out)?;
    write_pa0(opts.pa0err.as_ref(), pa0err_out)?;
    write_2d(opts.nturns.as_ref(), nturns_out, "")?;
    write_2d(opts.chisq.as_ref(), chisq_out, "")?;
    Ok(())
}

struct RmFitSolution {
    rm: f64,
    rm_err: f64,
    pa0_deg: f64,
    pa0_err_deg: f64,
    nturns: f64,
    chisq: f64,
}

struct FitCandidate {
    fit: (f64, f64, f64, f64, f64),
    turns: f64,
}

#[allow(clippy::too_many_arguments)]
fn fit_rm_pixel(
    t: &[f64],
    y: &[f64],
    w: &[f64],
    rmmax: f64,
    rmfg: f64,
    unwrapped: &mut Vec<f64>,
    turns: &mut Vec<f64>,
    trial_y: &mut Vec<f64>,
) -> RmFitSolution {
    let n = t.len();
    unwrapped.clear();
    turns.resize(n, 0.0);
    turns[0] = 0.0;

    // Sequential minimum-jump unwrapping across sorted lambda^2.
    unwrapped.push(y[0]);
    for i in 1..n {
        let diff = y[i] - unwrapped[i - 1];
        let k = (-diff / PI).round();
        turns[i] = k;
        unwrapped.push(y[i] + k * PI);
    }

    let mut best = weighted_linear_fit(t, unwrapped, w);
    let mut best_turns = turns.iter().map(|v| v.abs()).sum::<f64>();

    if rmmax > 0.0 {
        let dt_span = (t[n - 1] - t[0]).abs().max(1e-12);
        let step = (PI / (4.0 * dt_span)).max(rmmax / 500.0);
        let n_steps = ((2.0 * rmmax) / step).ceil().clamp(16.0, 2000.0) as usize;
        trial_y.resize(n, 0.0);
        let mut best_grid: Option<FitCandidate> = None;
        for s in 0..=n_steps {
            let rm_cand = -rmmax + (2.0 * rmmax) * (s as f64 / n_steps as f64);
            let mut sum_w = 0.0;
            let mut sum_d = 0.0;
            for i in 0..n {
                let d = y[i] - rm_cand * t[i];
                let d_wrap = d - (d / PI).round() * PI;
                sum_w += w[i];
                sum_d += w[i] * d_wrap;
            }
            let pa0_cand = sum_d / sum_w;
            let mut n_sum = 0.0;
            for i in 0..n {
                let pred = pa0_cand + rm_cand * t[i];
                let k = ((pred - y[i]) / PI).round();
                trial_y[i] = y[i] + k * PI;
                n_sum += k.abs();
            }
            let cand = weighted_linear_fit(t, trial_y, w);
            if best_grid.as_ref().is_none_or(|b| cand.4 < b.fit.4) {
                best_grid = Some(FitCandidate {
                    fit: cand,
                    turns: n_sum,
                });
            }
        }
        if let Some(grid_best) = best_grid
            && (best.0.abs() > rmmax || grid_best.fit.4 < best.4)
        {
            best = grid_best.fit;
            best_turns = grid_best.turns;
        }
    }

    let (rm_fit, rm_err, mut pa0_rad, pa0_err_rad, chisq) = best;
    pa0_rad = wrap_pa_rad(pa0_rad);
    RmFitSolution {
        rm: rm_fit + rmfg,
        rm_err,
        pa0_deg: pa0_rad.to_degrees(),
        pa0_err_deg: pa0_err_rad.to_degrees(),
        nturns: best_turns,
        chisq,
    }
}

/// Exact weighted least squares `y = c0 + m * t`, returning `(m, sigma_m, c0, sigma_c0, red_chisq)`.
fn weighted_linear_fit(t: &[f64], y: &[f64], w: &[f64]) -> (f64, f64, f64, f64, f64) {
    let mut sw = 0.0;
    let mut st = 0.0;
    let mut sy = 0.0;
    let mut stt = 0.0;
    let mut sty = 0.0;
    for ((&ti, &yi), &wi) in t.iter().zip(y).zip(w) {
        sw += wi;
        st += wi * ti;
        sy += wi * yi;
        stt += wi * ti * ti;
        sty += wi * ti * yi;
    }
    let delta = sw * stt - st * st;
    if delta.abs() <= 1e-30 {
        return (0.0, 0.0, sy / sw.max(1e-30), 0.0, 0.0);
    }
    let m = (sw * sty - st * sy) / delta;
    let c0 = (stt * sy - st * sty) / delta;
    let sigma_m = (sw / delta).max(0.0).sqrt();
    let sigma_c0 = (stt / delta).max(0.0).sqrt();
    let mut chi2 = 0.0;
    for ((&ti, &yi), &wi) in t.iter().zip(y).zip(w) {
        let r = yi - (c0 + m * ti);
        chi2 += wi * r * r;
    }
    let dof = (t.len().saturating_sub(2)).max(1) as f64;
    (m, sigma_m, c0, sigma_c0, chi2 / dof)
}

fn wrap_pa_rad(mut angle: f64) -> f64 {
    angle = angle.rem_euclid(PI);
    if angle >= 0.5 * PI {
        angle -= PI;
    }
    angle
}

fn axis_strides(shape: &[usize], stokes_axis: usize, spec_axis: usize) -> (Vec<usize>, usize) {
    let mut stride = 1usize;
    let mut spatial_strides = Vec::with_capacity(shape.len());
    let mut spec_stride = 1usize;
    for (ax, &len) in shape.iter().enumerate() {
        if ax == spec_axis {
            spec_stride = stride;
        } else if ax != stokes_axis {
            spatial_strides.push(stride);
        }
        stride *= len;
    }
    (spatial_strides, spec_stride)
}

fn spatial_base_offset(mut idx: usize, dims: &[usize], strides: &[usize]) -> usize {
    let mut off = 0;
    for (&len, &st) in dims.iter().zip(strides) {
        off += (idx % len) * st;
        idx /= len;
    }
    off
}

fn drop_axes_from_coords(
    coords: &CoordinateSystem,
    drop: &[usize],
) -> Result<CoordinateSystem, ImageError> {
    let ndim = coords.n_pixel_axes();
    let kept: Vec<usize> = (0..ndim).filter(|ax| !drop.contains(ax)).collect();
    let reduced =
        crate::analysis::reduce_subimage_coordinate_record(&coords.to_record(), ndim, &kept)?;
    Ok(CoordinateSystem::from_record(&reduced)?)
}

fn drop_spec_set_pangle(
    coords: &CoordinateSystem,
    spec_axis: usize,
) -> Result<CoordinateSystem, ImageError> {
    let mut out = drop_axes_from_coords(coords, &[spec_axis])?;
    if let Some(idx) = out.find_coordinate(CoordinateType::Stokes) {
        out.replace_coordinate(idx, StokesCoordinate::new(vec![StokesType::Pangle]));
    }
    Ok(out)
}
