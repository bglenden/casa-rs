// SPDX-License-Identifier: LGPL-3.0-or-later

//! Sault-weighted mosaic image creation (`lm.saultweightimage`).

use std::path::Path;

use rayon::prelude::*;

use casa_images::{Image, ImageError};

use super::types::{WeightType, invalid};
use super::write_image_overwriting;
use crate::RegridTemplate;

/// Apply CASA's Sault primary-beam tapering to a flat-sky mosaic image.
///
/// Pixels whose weight exceeds `frac_peak * max(weight)` are left unchanged;
/// lower-weight pixels are tapered by `weight` (when `weight_type` stores
/// `PB^2`) or `weight^2` (when `weight_type` stores `PB`), matching CASA's
/// `LinearMosaic::saultWeightImage`.
pub(super) fn write_sault_weight_image(
    image_path: &Path,
    weight_path: &Path,
    output_path: &Path,
    frac_peak: f64,
    weight_type: WeightType,
) -> Result<(), ImageError> {
    if output_path.as_os_str().is_empty() {
        return Err(invalid("saultweightimage requires an output image path"));
    }
    if !frac_peak.is_finite() {
        return Err(invalid("fracpeak must be finite"));
    }
    let (im_res, wt_res) = rayon::join(
        || -> Result<_, ImageError> {
            let im = Image::open(image_path)?;
            let grid = RegridTemplate::of(&im);
            let units = im.units().to_owned();
            let info = im.image_info()?;
            Ok((grid, units, info, im.get()?, im.get_mask()?))
        },
        || -> Result<_, ImageError> {
            let wt = Image::open(weight_path)?;
            Ok((wt.shape().to_vec(), wt.get()?, wt.get_mask()?))
        },
    );
    let (grid, units, info, mut pixels, image_mask) = im_res?;
    let (weight_shape, weights, weight_mask) = wt_res?;
    if grid.shape != weight_shape {
        return Err(ImageError::ShapeMismatch {
            expected: grid.shape,
            got: weight_shape,
        });
    }
    let combined_mask = match (image_mask, weight_mask) {
        (Some(mut a), Some(b)) => {
            if let (Some(sa), Some(sb)) = (a.as_slice_memory_order_mut(), b.as_slice_memory_order())
            {
                sa.par_iter_mut().zip(sb.par_iter()).for_each(|(p, &q)| {
                    *p &= q;
                });
            } else {
                ndarray::Zip::from(&mut a).and(&b).for_each(|p, &q| *p &= q);
            }
            Some(a)
        }
        (mask, None) | (None, mask) => mask,
    };

    let ws = weights.as_slice_memory_order().expect("contiguous");
    let ps = pixels.as_slice_memory_order_mut().expect("contiguous");
    let ms = combined_mask
        .as_ref()
        .and_then(|m| m.as_slice_memory_order());

    let peak_weight = match ms {
        Some(mask) => ws
            .par_chunks(16_384)
            .zip(mask.par_chunks(16_384))
            .map(|(wc, mc)| {
                let mut acc = 0.0_f32;
                for (&w, &ok) in wc.iter().zip(mc) {
                    if ok && w.is_finite() {
                        acc = acc.max(w);
                    }
                }
                acc
            })
            .reduce(|| 0.0_f32, f32::max),
        None => ws
            .par_chunks(16_384)
            .map(|wc| {
                let mut acc = 0.0_f32;
                for &w in wc {
                    if w.is_finite() {
                        acc = acc.max(w);
                    }
                }
                acc
            })
            .reduce(|| 0.0_f32, f32::max),
    };
    let cutoff = (frac_peak as f32) * peak_weight;

    match ms {
        Some(mask) => {
            ps.par_chunks_mut(16_384)
                .zip(ws.par_chunks(16_384))
                .zip(mask.par_chunks(16_384))
                .for_each(|((pc, wc), mc)| {
                    for ((pixel, &w), &ok) in pc.iter_mut().zip(wc).zip(mc) {
                        if !ok || w <= 0.0 || !w.is_finite() {
                            *pixel = 0.0;
                        } else if w <= cutoff {
                            *pixel *= match weight_type {
                                WeightType::PbSquared => w,
                                WeightType::Pb => w * w,
                            };
                        }
                    }
                });
        }
        None => {
            ps.par_chunks_mut(16_384)
                .zip(ws.par_chunks(16_384))
                .for_each(|(pc, wc)| {
                    for (pixel, &w) in pc.iter_mut().zip(wc) {
                        if w <= 0.0 || !w.is_finite() {
                            *pixel = 0.0;
                        } else if w <= cutoff {
                            *pixel *= match weight_type {
                                WeightType::PbSquared => w,
                                WeightType::Pb => w * w,
                            };
                        }
                    }
                });
        }
    }

    write_image_overwriting(
        output_path,
        &grid,
        &pixels,
        combined_mask.as_ref(),
        &units,
        &info,
    )
}
