// SPDX-License-Identifier: LGPL-3.0-or-later
//! Emerson & Grave (1988) FFT-based Basket-Weaving (`sdfixscan` `mode='fft_mask'`).

use std::f64::consts::PI;
use std::path::Path;

use casa_core::Complex64;
use casa_fft::Fft2;
use casa_imageanalysis::tool::AttachedImage;
use casa_images::AnyPagedImage;
use casa_tables::DEFAULT_TILED_ARRAY_CACHE_BYTES;
use ndarray::{Array2, ArrayD, IxDyn, ShapeBuilder};

use super::pressed_out::reshape_plane_to_image;
use super::{
    FixScanReport, StagedImageOutput, Threshold, for_each_plane, inspect_image_layout,
    read_mask_plane, read_pixel_plane,
};

const MASK: &str = "basketweaving";

pub(super) fn run(
    infiles: &[&Path],
    direction: &[f64],
    maskwidth: &[f64],
    threshold: Threshold,
    outfile: &Path,
    overwrite: bool,
) -> Result<FixScanReport, String> {
    let mask_widths = resolve_mask_widths(infiles.len(), maskwidth)?;
    let layouts: Vec<_> = infiles
        .iter()
        .map(|path| inspect_image_layout(path))
        .collect::<Result<_, _>>()?;
    let primary = &layouts[0];
    for (idx, layout) in layouts.iter().enumerate().skip(1) {
        if layout.shape != primary.shape || layout.dir_axes != primary.dir_axes {
            return Err(format!(
                "Input image '{}' shape {:?} or direction axes {:?} do not match primary image shape {:?} / axes {:?}.",
                infiles[idx].display(),
                layout.shape,
                layout.dir_axes,
                primary.shape,
                primary.dir_axes
            ));
        }
    }

    let [nx, ny] = [
        primary.shape[primary.dir_axes[0]],
        primary.shape[primary.dir_axes[1]],
    ];
    let mut fft = Fft2::<f64>::with_threads([nx, ny], 1)
        .map_err(|error| error.to_string())?
        .with_estimated_plan();
    let weights = compute_fourier_weights(infiles.len(), nx, ny, direction, &mask_widths);
    let denom: Vec<f64> = (0..nx * ny)
        .map(|k| weights.iter().map(|w| w[k]).sum())
        .collect();

    let inputs: Vec<_> = infiles
        .iter()
        .map(|path| AttachedImage::open(path).map_err(|error| error.to_string()))
        .collect::<Result<_, _>>()?;

    let staged = StagedImageOutput::prepare(infiles[0], outfile, overwrite)?;
    // The private staged image is written one plane at a time. Limit the
    // tile cache to a working plane so a mask slice need not load the cube.
    let cache_bytes = (nx * ny)
        .saturating_mul(size_of::<f64>())
        .min(DEFAULT_TILED_ARRAY_CACHE_BYTES);
    let mut output = AnyPagedImage::open_with_cache(&staged.product, cache_bytes)
        .map_err(|error| error.to_string())?;

    let mut plane_fft = vec![Complex64::ZERO; nx * ny];
    let mut accum_fft = vec![Complex64::ZERO; nx * ny];
    let mut masked_sum = if threshold.min.is_some() || threshold.max.is_some() {
        vec![0.0; nx * ny]
    } else {
        Vec::new()
    };
    let norm = (nx * ny) as f64;

    for_each_plane(
        &primary.shape,
        primary.dir_axes,
        &primary.non_dir_axes,
        |blc, trc| {
            accum_fft.fill(Complex64::ZERO);
            masked_sum.fill(0.0);
            let mut any_thresholded = false;
            let mut plane_or_mask = Array2::from_elem((nx, ny).f(), false);

            for (file_idx, (input, layout)) in inputs.iter().zip(&layouts).enumerate() {
                let plane = read_pixel_plane(input, blc, trc, nx, ny)?;
                let mask = layout
                    .has_mask
                    .then(|| read_mask_plane(input, blc, trc, nx, ny))
                    .transpose()?;

                let mut k = 0;
                for ix in 0..nx {
                    for iy in 0..ny {
                        let valid = mask.as_ref().is_none_or(|m| m[[ix, iy]]);
                        let mut val = if valid { plane[[ix, iy]] } else { 0.0 };
                        plane_or_mask[[ix, iy]] |= valid;
                        if !masked_sum.is_empty() && !threshold.accepts(val) {
                            masked_sum[k] += val;
                            val = 0.0;
                            any_thresholded = true;
                        }
                        plane_fft[k] = Complex64::new(val, 0.0);
                        k += 1;
                    }
                }

                fft.transform(&mut plane_fft, false)
                    .map_err(|error| error.to_string())?;
                let w = &weights[file_idx];
                for (acc, (&spec, &wi)) in accum_fft.iter_mut().zip(plane_fft.iter().zip(w.iter()))
                {
                    *acc += spec * wi;
                }
            }

            for (acc, &d) in accum_fft.iter_mut().zip(&denom) {
                *acc /= d;
            }
            fft.transform(&mut accum_fft, true)
                .map_err(|error| error.to_string())?;

            let nfile_f = infiles.len() as f64;
            let mut out_plane = ArrayD::zeros(IxDyn(&[nx, ny]).f());
            let mut k = 0;
            for ix in 0..nx {
                for iy in 0..ny {
                    let mut val = accum_fft[k].re / norm;
                    if any_thresholded {
                        val += masked_sum[k] / nfile_f;
                    }
                    out_plane[[ix, iy]] = val;
                    k += 1;
                }
            }

            let pixels = reshape_plane_to_image(&primary.shape, primary.dir_axes, out_plane);
            let mask =
                reshape_plane_to_image(&primary.shape, primary.dir_axes, plane_or_mask.into_dyn());
            let start: Vec<_> = blc.iter().map(|&i| i as usize).collect();
            match &mut output {
                AnyPagedImage::Float32(image) => image
                    .put_slice(&pixels.mapv(|v| v as f32), &start)
                    .and_then(|()| image.put_mask_slice(MASK, &mask, &start)),
                AnyPagedImage::Float64(image) => image
                    .put_slice(&pixels, &start)
                    .and_then(|()| image.put_mask_slice(MASK, &mask, &start)),
                _ => return Err("Expected a real paged output image.".into()),
            }
            .map_err(|error| error.to_string())
        },
    )?;
    // Keep the first scan's copied mask0 available alongside the union.
    output
        .set_default_mask(MASK)
        .map_err(|error| error.to_string())?;
    output.save().map_err(|error| error.to_string())?;
    drop(output);
    drop(inputs);

    let in_strs: Vec<String> = infiles
        .iter()
        .map(|path| path.display().to_string())
        .collect();
    let history = format!(
        "sdfixscan(infiles={in_strs:?}, mode='fft_mask', direction={direction:?}, maskwidth={maskwidth:?}, tmax={}, tmin={}, outfile={:?}, overwrite={})",
        threshold.max.unwrap_or(0.0),
        threshold.min.unwrap_or(0.0),
        outfile.display().to_string(),
        overwrite,
    );
    staged.publish(&history)?;

    Ok(FixScanReport {
        outfile: outfile.to_path_buf(),
        shape: primary.shape.clone(),
    })
}

fn resolve_mask_widths(nfiles: usize, maskwidth: &[f64]) -> Result<Vec<f64>, String> {
    if maskwidth.is_empty() {
        return Err("maskwidth must not be empty.".into());
    }
    for &width in maskwidth {
        if !width.is_finite() || width < 0.0 {
            return Err("maskwidth values must be finite and non-negative.".into());
        }
    }
    Ok((0..nfiles)
        .map(|i| 0.01 * maskwidth[i % maskwidth.len()])
        .collect())
}

fn compute_fourier_weights(
    nfiles: usize,
    nx: usize,
    ny: usize,
    direction: &[f64],
    mask_fracs: &[f64],
) -> Vec<Vec<f64>> {
    const EPS: f64 = 1.0e-5;
    let dtor = PI / 180.0;
    // CASA rolls by floor((n - 1) / 2), so the Nyquist bin is positive
    // on even axes. Evaluate these coordinates directly in FFT order.
    let frequency = |i: usize, n: usize| {
        if i <= n / 2 {
            i as f64
        } else {
            i as f64 - n as f64
        }
    };

    (0..nfiles)
        .map(|i| {
            let dir = direction[i % direction.len()];
            let frac = mask_fracs[i];
            let angle = dir * dtor;
            let (horizontal, vertical) = (angle.sin().abs() < EPS, angle.cos().abs() < EPS);
            let maskw = if horizontal {
                0.5 * (nx as f64) * frac
            } else if vertical {
                0.5 * (ny as f64) * frac
            } else {
                0.5 * ((nx * ny) as f64).sqrt() * frac
            };
            let tand = ((dir - 90.0) * dtor).tan();
            let norm_tan = (1.0 + tand * tand).sqrt();

            let mut weights = vec![1.0_f64; nx * ny];
            for ix in 0..nx {
                let x = frequency(ix, nx);
                for iy in 0..ny {
                    let y = frequency(iy, ny);
                    let dd = if horizontal {
                        x.abs()
                    } else if vertical {
                        y.abs()
                    } else {
                        (x * tand - y).abs() / norm_tan
                    };
                    let mut w = if dd < maskw {
                        let cosd = (0.5 * PI * dd / maskw).cos();
                        1.0 - cosd * cosd
                    } else {
                        1.0
                    };
                    if w == 0.0 {
                        w += EPS * 0.01;
                    }
                    weights[ix * ny + iy] = w;
                }
            }

            weights
        })
        .collect()
}
