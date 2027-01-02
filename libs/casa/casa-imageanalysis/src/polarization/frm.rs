// SPDX-License-Identifier: LGPL-3.0-or-later

//! Fourier Rotation Measure synthesis (`po.fourierrotationmeasure`) via `casa_fft`.

use std::f64::consts::PI;
use std::path::{Path, PathBuf};

use casa_coordinates::{CoordinateModel, CoordinateType, LinearCoordinate, StokesType};
use casa_core::ArrayD;
use casa_fft::Fft2;
use ndarray::{IxDyn, ShapeBuilder};
use num_complex::Complex32;
use rayon::prelude::*;

use super::cache::{PolSource, precheck_stokes_beams};
use super::stokes::{
    PolComponent, SPEED_OF_LIGHT_M_S, combine_opt_masks, ensure_output_paths_valid,
    finalize_c32_product, finalize_f32_product, replace_stokes_label,
};
use casa_images::{ImageError, ImageInfo};

/// Options for [`ImagePolTool::fourier_rotation_measure`](crate::ImagePolTool::fourier_rotation_measure).
#[derive(Debug, Clone, Default)]
pub struct FourierRmOptions {
    /// Output complex (`Q + i U` transformed) image path.
    pub complex: Option<PathBuf>,
    /// Output polarized amplitude `|FRM|` image path.
    pub amp: Option<PathBuf>,
    /// Output position angle `0.5 * atan2(im, re)` (`deg`) image path.
    pub pa: Option<PathBuf>,
    /// Output real part image path.
    pub real: Option<PathBuf>,
    /// Output imaginary part image path.
    pub imag: Option<PathBuf>,
    /// Subtract per-pixel channel mean of Q and U prior to FFT (`zerolag0`).
    pub zerolag0: bool,
}

/// Compute 1D Fourier Rotation Measure synthesis along the spectral axis.
pub(super) fn run_fourier_rm(
    source: &PolSource<'_>,
    opts: &FourierRmOptions,
) -> Result<(), ImageError> {
    let requested_outputs: Vec<&Path> =
        [&opts.complex, &opts.amp, &opts.pa, &opts.real, &opts.imag]
            .into_iter()
            .filter_map(|p| p.as_deref().filter(|b| !b.as_os_str().is_empty()))
            .collect();
    let inputs: Vec<&Path> = source.handle.path().into_iter().collect();
    ensure_output_paths_valid(&requested_outputs, &inputs)?;

    let info = source.info()?;
    if info.beam_set.is_multi() {
        return Err(ImageError::InvalidMetadata(
            "Cannot run fourierRotationMeasure on an image with multiple beams".into(),
        ));
    }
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
    let nf = source.handle.shape()[spec_axis];
    if nf < 2 {
        return Err(ImageError::InvalidMetadata(
            "fourierrotationmeasure requires at least 2 spectral channels".into(),
        ));
    }
    let CoordinateModel::Spectral(spec_coord) = coords.coordinate(spec_coord_idx) else {
        return Err(ImageError::InvalidMetadata(
            "Expected spectral coordinate".into(),
        ));
    };
    let f0 = spec_coord.world_frequency_hz(0.0)?;
    let f_last = spec_coord.world_frequency_hz((nf - 1) as f64)?;
    let f_mid = 0.5 * (f0 + f_last);
    if !f0.is_finite()
        || f0 <= 0.0
        || !f_last.is_finite()
        || f_last <= 0.0
        || !f_mid.is_finite()
        || f_mid <= 0.0
    {
        return Err(ImageError::InvalidMetadata(
            "fourierrotationmeasure requires finite, positive channel frequencies".into(),
        ));
    }
    let df = (f_last - f0) / (nf - 1) as f64;
    let dlam2 = 2.0 * SPEED_OF_LIGHT_M_S * SPEED_OF_LIGHT_M_S * df / f_mid.powi(3);
    if !dlam2.is_finite() || dlam2 == 0.0 {
        return Err(ImageError::InvalidMetadata(
            "fourierrotationmeasure requires non-zero frequency spacing".into(),
        ));
    }
    let rm_cdelt = -PI / (nf as f64 * dlam2);
    if !rm_cdelt.is_finite() {
        return Err(ImageError::InvalidMetadata(
            "fourierrotationmeasure produced non-finite RM increment".into(),
        ));
    }
    if requested_outputs.is_empty() {
        return Ok(());
    }

    source.warm_planes(&[PolComponent::Q, PolComponent::U])?;
    let (q, mut base_coords, units, out_info) =
        source.get_plane(PolComponent::Q, None, None, false)?;
    let (u, _, _, _) = source.get_plane(PolComponent::U, None, None, false)?;

    let rm_linear =
        LinearCoordinate::new(1, vec!["RotationMeasure".into()], vec!["rad/m/m".into()])
            .with_reference_pixel(vec![(nf / 2) as f64])
            .with_reference_value(vec![0.0])
            .with_increment(vec![rm_cdelt]);
    base_coords.replace_coordinate(spec_coord_idx, rm_linear);
    replace_stokes_label(&mut base_coords, StokesType::Plinear)?;

    let out_shape = q.data.shape().to_vec();
    let n_lanes = q.data.len() / nf;
    let q_s = q.data.as_slice_memory_order().expect("contiguous");
    let u_s = u.data.as_slice_memory_order().expect("contiguous");
    let mask = combine_opt_masks(&[q.mask.as_ref(), u.mask.as_ref()]);
    let m_s = mask
        .as_ref()
        .map(|m| m.as_slice_memory_order().expect("contiguous"));

    let (spatial_dims, spatial_strides, spec_stride) = frm_axis_strides(&out_shape, spec_axis);
    let base_plan = Fft2::<f32>::with_threads([nf, 1], 1)
        .map_err(|e| ImageError::InvalidMetadata(e.to_string()))?;
    drop(base_plan);

    let transposed = transform_lanes(
        q_s,
        u_s,
        m_s,
        nf,
        n_lanes,
        &spatial_dims,
        &spatial_strides,
        spec_stride,
        opts.zerolag0,
    );
    let c_buf = scatter_lanes(
        &transposed,
        q.data.len(),
        nf,
        n_lanes,
        &spatial_dims,
        &spatial_strides,
        spec_stride,
    );

    if let Some(p) = opts.complex.as_ref().filter(|p| !p.as_os_str().is_empty()) {
        let arr = ArrayD::from_shape_vec(IxDyn(&out_shape).f(), c_buf.clone()).unwrap();
        finalize_c32_product(arr, mask.clone(), base_coords.clone(), &units, &out_info, p)?;
    }

    let write_real_projection = |target: Option<&PathBuf>,
                                 proj: fn(Complex32) -> f32,
                                 stokes: StokesType,
                                 unit: &str|
     -> Result<(), ImageError> {
        let Some(p) = target.filter(|p| !p.as_os_str().is_empty()) else {
            return Ok(());
        };
        let mut c = base_coords.clone();
        replace_stokes_label(&mut c, stokes)?;
        let vals: Vec<f32> = c_buf.par_iter().map(|&z| proj(z)).collect();
        let arr = ArrayD::from_shape_vec(IxDyn(&out_shape).f(), vals).unwrap();
        finalize_f32_product(arr, mask.clone(), c, unit, &ImageInfo::default(), Some(p))?;
        Ok(())
    };

    write_real_projection(opts.amp.as_ref(), |z| z.norm(), StokesType::Plinear, &units)?;
    write_real_projection(
        opts.pa.as_ref(),
        |z| (0.5 * f64::from(z.im).atan2(f64::from(z.re))).to_degrees() as f32,
        StokesType::Pangle,
        "deg",
    )?;
    write_real_projection(opts.real.as_ref(), |z| z.re, StokesType::Plinear, &units)?;
    write_real_projection(opts.imag.as_ref(), |z| z.im, StokesType::Plinear, &units)?;
    Ok(())
}

fn frm_axis_strides(out_shape: &[usize], spec_axis: usize) -> (Vec<usize>, Vec<usize>, usize) {
    let mut spatial_dims = Vec::new();
    let mut spatial_strides = Vec::new();
    let mut stride = 1usize;
    let mut spec_stride = 1usize;
    for (ax, &len) in out_shape.iter().enumerate() {
        if ax == spec_axis {
            spec_stride = stride;
        } else {
            spatial_dims.push(len);
            spatial_strides.push(stride);
        }
        stride *= len;
    }
    (spatial_dims, spatial_strides, spec_stride)
}

#[allow(clippy::too_many_arguments)]
fn transform_lanes(
    q_s: &[f32],
    u_s: &[f32],
    m_s: Option<&[bool]>,
    nf: usize,
    n_lanes: usize,
    spatial_dims: &[usize],
    spatial_strides: &[usize],
    spec_stride: usize,
    zerolag0: bool,
) -> Vec<Complex32> {
    let mut transposed = vec![Complex32::default(); n_lanes * nf];
    let half = nf / 2;
    let shift_out = nf.div_ceil(2);
    transposed.par_chunks_mut(nf).enumerate().for_each_init(
        || {
            (
                Fft2::<f32>::with_threads([nf, 1], 1)
                    .expect("validated fftw plan")
                    .with_estimated_plan(),
                vec![Complex32::default(); nf],
                vec![Complex32::default(); nf],
            )
        },
        |(local_plan, raw, buf), (lane_idx, out_lane)| {
            let mut base = 0;
            let mut rem = lane_idx;
            for (&len, &st) in spatial_dims.iter().zip(spatial_strides) {
                base += (rem % len) * st;
                rem /= len;
            }
            raw.fill(Complex32::default());
            let mut q_sum = 0.0_f64;
            let mut u_sum = 0.0_f64;
            let mut valid_n = 0usize;
            for (ch, slot) in raw.iter_mut().enumerate().take(nf) {
                let off = base + ch * spec_stride;
                let ok = m_s.is_none_or(|ms| ms[off]);
                if ok && q_s[off].is_finite() && u_s[off].is_finite() {
                    *slot = Complex32::new(q_s[off], u_s[off]);
                    q_sum += f64::from(q_s[off]);
                    u_sum += f64::from(u_s[off]);
                    valid_n += 1;
                }
            }
            if zerolag0 && valid_n > 0 {
                let mean = Complex32::new(
                    (q_sum / valid_n as f64) as f32,
                    (u_sum / valid_n as f64) as f32,
                );
                for (ch, slot) in raw.iter_mut().enumerate().take(nf) {
                    let off = base + ch * spec_stride;
                    let ok = m_s.is_none_or(|ms| ms[off]);
                    if ok && q_s[off].is_finite() && u_s[off].is_finite() {
                        *slot -= mean;
                    }
                }
            }
            for (i, dst) in buf.iter_mut().enumerate() {
                *dst = raw[(i + half) % nf];
            }
            local_plan.transform(buf, false).expect("1d fft");
            for (i, dst) in out_lane.iter_mut().enumerate() {
                *dst = buf[(i + shift_out) % nf];
            }
        },
    );
    transposed
}

fn scatter_lanes(
    transposed: &[Complex32],
    total_len: usize,
    nf: usize,
    n_lanes: usize,
    spatial_dims: &[usize],
    spatial_strides: &[usize],
    spec_stride: usize,
) -> Vec<Complex32> {
    let mut c_buf = vec![Complex32::default(); total_len];
    if spec_stride == n_lanes {
        c_buf
            .par_chunks_mut(n_lanes)
            .enumerate()
            .for_each(|(ch, plane)| {
                for (lane, dst) in plane.iter_mut().enumerate() {
                    *dst = transposed[lane * nf + ch];
                }
            });
    } else {
        for lane_idx in 0..n_lanes {
            let mut base = 0;
            let mut rem = lane_idx;
            for (&len, &st) in spatial_dims.iter().zip(spatial_strides) {
                base += (rem % len) * st;
                rem /= len;
            }
            let src_lane = &transposed[lane_idx * nf..(lane_idx + 1) * nf];
            for (ch, &val) in src_lane.iter().enumerate() {
                c_buf[base + ch * spec_stride] = val;
            }
        }
    }
    c_buf
}
