// SPDX-License-Identifier: LGPL-3.0-or-later
//! Emerson & Grave (1988) FFT-based Basket-Weaving (`sdfixscan` `mode='fft_mask'`).

use std::f64::consts::PI;
use std::path::Path;

use casa_core::Complex64;
use casa_fft::Fft2;
use casa_imageanalysis::tool::AttachedImage;
use casa_imageanalysis::tool::masks::mask_handler_casa;
use casa_imageanalysis::tool::ops_edit::put_region;
use casa_imageanalysis::tool::pixels::{PixelChunk, write_chunk_casa};
use ndarray::{ArrayD, IxDyn, ShapeBuilder};

use super::pressed_out::reshape_plane_to_image;
use super::{
    FixScanReport, StagedImageOutput, Threshold, for_each_plane, inspect_image_layout,
    read_mask_plane, read_pixel_plane,
};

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
    let weights = compute_fourier_weights(infiles.len(), nx, ny, direction, &mask_widths);
    let denom: Vec<f64> = (0..nx * ny)
        .map(|k| weights.iter().map(|w| w[k]).sum())
        .collect();

    let mut fft = Fft2::<f64>::with_threads([nx, ny], 1)
        .map_err(|error| error.to_string())?
        .with_estimated_plan();
    let inputs: Vec<_> = infiles
        .iter()
        .map(|path| AttachedImage::open(path).map_err(|error| error.to_string()))
        .collect::<Result<_, _>>()?;

    let staged = StagedImageOutput::prepare(infiles[0], outfile, overwrite)?;
    let output = AttachedImage::open(&staged.product).map_err(|error| error.to_string())?;
    let mut or_mask = ArrayD::from_elem(IxDyn(&primary.shape).f(), false);

    let has_thresh = threshold.min.is_some() || threshold.max.is_some();
    let mut plane_fft = vec![Complex64::ZERO; nx * ny];
    let mut accum_fft = vec![Complex64::ZERO; nx * ny];
    let mut masked_sum = vec![0.0_f64; nx * ny];
    let norm = (nx * ny) as f64;

    for_each_plane(
        &primary.shape,
        primary.dir_axes,
        &primary.non_dir_axes,
        |blc, trc| {
            accum_fft.fill(Complex64::ZERO);
            masked_sum.fill(0.0);
            let mut any_thresholded = false;
            let mut plane_or_mask = vec![false; nx * ny];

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
                        plane_or_mask[k] |= valid;
                        if has_thresh && !threshold.accepts(val) {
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
                    let mut full_idx: Vec<usize> = blc.iter().map(|&v| v as usize).collect();
                    full_idx[primary.dir_axes[0]] = ix;
                    full_idx[primary.dir_axes[1]] = iy;
                    or_mask[full_idx.as_slice()] = plane_or_mask[k];
                    k += 1;
                }
            }

            let shaped = reshape_plane_to_image(&primary.shape, primary.dir_axes, out_plane)?;
            write_chunk_casa(
                &output,
                PixelChunk::Double(shaped),
                blc,
                &[],
                false,
                false,
                None,
            )
            .map_err(|error| error.to_string())?;
            Ok(())
        },
    )?;

    apply_basketweaving_mask(&output, &or_mask, primary.default_mask.as_deref())?;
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
    let half_wx = (nx - 1) / 2;
    let half_wy = (ny - 1) / 2;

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

            let mut unshifted = vec![1.0_f64; nx * ny];
            for ix in 0..nx {
                for iy in 0..ny {
                    let dd = if horizontal {
                        (ix as f64 - half_wx as f64).abs()
                    } else if vertical {
                        (iy as f64 - half_wy as f64).abs()
                    } else {
                        ((ix as f64 - half_wx as f64) * tand - (iy as f64 - half_wy as f64)).abs()
                            / norm_tan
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
                    unshifted[ix * ny + iy] = w;
                }
            }

            let mut shifted = vec![0.0_f64; nx * ny];
            for ix in 0..nx {
                let src_x = (ix + half_wx) % nx;
                for iy in 0..ny {
                    let src_y = (iy + half_wy) % ny;
                    shifted[ix * ny + iy] = unshifted[src_x * ny + src_y];
                }
            }
            shifted
        })
        .collect()
}

fn apply_basketweaving_mask(
    output: &AttachedImage,
    or_mask: &ArrayD<bool>,
    existing_default_mask: Option<&str>,
) -> Result<(), String> {
    put_region(output, None, Some(or_mask), None, false, false, false, None)
        .map_err(|error| error.to_string())?;
    let active_name = existing_default_mask
        .map(ToOwned::to_owned)
        .unwrap_or_else(|| {
            mask_handler_casa(output, "default", &[], false)
                .ok()
                .and_then(|names| names.into_iter().next())
                .filter(|name| !name.is_empty())
                .unwrap_or_else(|| "mask0".into())
        });
    if active_name != "basketweaving" {
        if let Ok(existing) = mask_handler_casa(output, "get", &[], false)
            && existing.iter().any(|name| name == "basketweaving")
        {
            mask_handler_casa(output, "delete", &["basketweaving".into()], false)
                .map_err(|error| error.to_string())?;
        }
        mask_handler_casa(
            output,
            "rename",
            &[active_name, "basketweaving".into()],
            false,
        )
        .map_err(|error| error.to_string())?;
    }
    mask_handler_casa(output, "set", &["basketweaving".into()], false)
        .map_err(|error| error.to_string())?;
    Ok(())
}
