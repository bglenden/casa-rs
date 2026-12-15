// SPDX-License-Identifier: LGPL-3.0-or-later

//! Weighted linear least-squares Rotation Measure solver (Leahy et al. 1986 Appendix A.1).

use std::f64::consts::PI;
use std::path::PathBuf;

use casa_coordinates::{
    Coordinate, CoordinateModel, CoordinateSystem, CoordinateType, StokesCoordinate, StokesType,
};
use casa_core::ArrayD;
use casa_numerics::fit_weighted_line;
use ndarray::{IxDyn, ShapeBuilder};
use rayon::prelude::*;

use super::cache::{PolSource, precheck_stokes_beams};
use super::sigma::{position_angle_error, resolve_sigma};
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
    /// Signed number of pi turns added at the longest wavelength.
    pub nturns: Option<PathBuf>,
    /// Output reduced chi-squared image path.
    pub chisq: Option<PathBuf>,
    /// Thermal noise estimate in Q/U; `< 0` triggers automatic estimation.
    pub sigma: f64,
    /// Foreground RM (`rad/m^2`) subtracted before fitting and added back to `rm`.
    pub rmfg: f64,
    /// Magnitude bound on residual RM (`rad/m^2`) for the endpoint turn search.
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
    let half_sigma = (0.5 * resolve_sigma(source, 10.0, opts.sigma)?) as f32;
    source.warm_planes(&[PolComponent::Q, PolComponent::U])?;
    let (q, _, _, _) = source.get_plane(PolComponent::Q, None, None, false)?;
    let (u, _, _, _) = source.get_plane(PolComponent::U, None, None, false)?;

    let lam2: Vec<f64> = (0..nchan)
        .map(|c| {
            let f_hz = spec_coord.to_world(&[c as f64])?[0];
            // ImagePolarimetry stores the wavelength grid in Float before
            // sorting and taking the discrete nπ decisions. Keep the sums f64.
            let lambda_sq = (SPEED_OF_LIGHT_M_S / f_hz).powi(2) as f32;
            if !lambda_sq.is_finite() || lambda_sq <= 0.0 {
                return Err(ImageError::InvalidMetadata(
                    "rotationmeasure requires finite, nonzero wavelengths".into(),
                ));
            }
            Ok(f64::from(lambda_sq))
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
    chan_order.dedup_by(|a, b| lam2[*a] == lam2[*b]);
    let span = lam2[*chan_order.last().unwrap()] - lam2[chan_order[0]];
    if !opts.rmfg.is_finite()
        || !opts.rmmax.is_finite()
        || (opts.rmmax.abs() + opts.rmfg.abs()) * span / PI >= f64::from(i32::MAX - 1)
    {
        return Err(ImageError::InvalidMetadata(
            "rotationmeasure requires finite bounds with representable turn counts".into(),
        ));
    }

    let want = |p: &Option<PathBuf>| p.as_ref().is_some_and(|b| !b.as_os_str().is_empty());
    let mut rm_out = want(&opts.rm).then(|| vec![0.0_f32; n_spatial]);
    let mut rmerr_out = want(&opts.rmerr).then(|| vec![0.0_f32; n_spatial]);
    let mut pa0_out = want(&opts.pa0).then(|| vec![0.0_f32; n_spatial]);
    let mut pa0err_out = want(&opts.pa0err).then(|| vec![0.0_f32; n_spatial]);
    let mut nturns_out = want(&opts.nturns).then(|| vec![0.0_f32; n_spatial]);
    let mut chisq_out = want(&opts.chisq).then(|| vec![0.0_f32; n_spatial]);
    let mut mask_out = vec![true; n_spatial];

    let maxpaerr_rad = opts.maxpaerr.abs().to_radians() as f32;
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
                let (qv, uv) = (q_s[off], u_s[off]);
                let Some(pa_err) = position_angle_error(qv, uv, half_sigma) else {
                    continue;
                };
                if pa_err >= maxpaerr_rad {
                    continue;
                }
                let chi = 0.5 * f64::from(uv).atan2(f64::from(qv)) - opts.rmfg * lam2[ch];
                scratch.t_pts.push(lam2[ch]);
                scratch.y_pts.push(chi);
                let err_safe = f64::from(pa_err).max(1e-12);
                scratch.w_pts.push(1.0 / (err_safe * err_safe));
            }
            let Some(fit) = fit_rm_pixel(
                &scratch.t_pts,
                &scratch.y_pts,
                &scratch.w_pts,
                opts.rmmax,
                opts.rmfg,
                &mut scratch.unwrapped,
            ) else {
                *ok_dst = false;
                return;
            };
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

/// Fit the signed end-to-end ambiguity in increasing wavelength order.
/// The foreground is absent from `y` and is restored only to the selected RM.
fn fit_rm_pixel(
    t: &[f64],
    y: &[f64],
    w: &[f64],
    rmmax: f64,
    rmfg: f64,
    unwrapped: &mut Vec<f64>,
) -> Option<RmFitSolution> {
    let n = t.len();
    if n < 2 {
        return None;
    }
    let span = t[n - 1] - t[0];
    let residual = y[0] - y[n - 1];
    let bound = rmmax.abs() * span;
    let turns = if n == 2 {
        // Leahy's supplementary fit minimizes residual |RM| over five wraps.
        -2..=2
    } else {
        let first = ((residual - bound) / PI).round() as i32;
        let last = ((residual + bound) / PI).round() as i32;
        first..=last
    };
    unwrapped.resize(n, 0.);
    unwrapped[0] = y[0];
    let mut best = None;
    let mut minimum = f64::INFINITY;
    for h in turns {
        unwrapped[n - 1] = y[n - 1] + f64::from(h) * PI;
        let slope = (unwrapped[n - 1] - y[0]) / span;
        for k in 1..n - 1 {
            let predicted = y[0] + slope * (t[k] - t[0]);
            unwrapped[k] = y[k] + PI * ((predicted - y[k]) / PI).round();
        }
        let fit = fit_weighted_line(t, unwrapped, w)?;
        let score = if n == 2 {
            fit.slope.abs()
        } else {
            fit.chi_squared
        };
        if score < minimum {
            minimum = score;
            best = Some((fit, h));
        }
    }
    let (fit, turns) = best?;
    Some(RmFitSolution {
        rm: fit.slope + rmfg,
        rm_err: fit.slope_error,
        pa0_deg: fit.intercept.rem_euclid(PI).to_degrees(),
        pa0_err_deg: fit.intercept_error.to_degrees(),
        nturns: f64::from(turns),
        // The two-point supplementary fit has no residual degrees of freedom.
        chisq: if n == 2 {
            0.0
        } else {
            fit.chi_squared / (n - 2) as f64
        },
    })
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn endpoint_turns_are_signed_and_restore_the_foreground() {
        let t = [0.01, 0.017, 0.023, 0.04, 0.055];
        let pa = -0.4_f64;
        let mut scratch = Vec::new();
        for rm in [-270., 270.] {
            let wrap = |angle: f64| (angle + 0.5 * PI).rem_euclid(PI) - 0.5 * PI;
            let endpoints = t.map(|x| (pa + rm * x + 0.5 * PI).div_euclid(PI));
            let expected = endpoints[4] - endpoints[0];
            let observed = t.map(|x| wrap(pa + rm * x));
            for (foreground, limit) in [(0., 300.), (rm, 0.)] {
                let y = std::array::from_fn::<_, 5, _>(|i| observed[i] - foreground * t[i]);
                let fit = fit_rm_pixel(&t, &y, &[1.; 5], limit, foreground, &mut scratch).unwrap();
                assert_eq!(fit.nturns, expected);
                assert!((fit.rm - rm).abs() < 1e-10);
                assert!((fit.pa0_deg - (pa + PI).to_degrees()).abs() < 1e-10);
                assert!(fit.chisq < 1e-24);
            }
        }
    }

    #[test]
    fn two_valid_angles_select_the_smallest_residual_rotation() {
        let mut scratch = Vec::new();
        let t = [0.01, 0.05];
        let y = [1.5, 1.6 - PI];
        let fit = fit_rm_pixel(&t, &y, &[4., 4.], 0., 30., &mut scratch).unwrap();
        assert!((fit.rm - 32.5).abs() < 1e-10);
        assert_eq!(fit.nturns, 1.);
        assert_eq!(fit.chisq, 0.);
        assert!(fit_rm_pixel(&t[..1], &y[..1], &[4.], 0., 30., &mut scratch).is_none());
    }
}
