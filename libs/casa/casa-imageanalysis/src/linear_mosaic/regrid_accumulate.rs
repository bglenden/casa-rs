// SPDX-License-Identifier: LGPL-3.0-or-later

//! Fused parallel direction-plane regridding and mosaic accumulation directly into
//! `numerator` and `weight` arrays, eliminating intermediate `TempImage` and duplicate
//! coordinate/mask passes.

use casa_coordinates::{
    Coordinate, CoordinateModel, CoordinateSystem, CoordinateType, DirectionCoordinate,
};
use casa_core::ArrayD;
use casa_images::{Image, ImageError, TempImage, TempStoragePolicy};
use rayon::prelude::*;

use super::tool::transform_weighted_pixels;
use super::types::{ImageWeightType, LinearMosaicType, WeightType, invalid};
use crate::RegridTemplate;
use crate::regrid::regrid_mosaic_pointing;

type MosaicDirectionPair<'a> = (
    &'a DirectionCoordinate,
    [usize; 2],
    &'a DirectionCoordinate,
    [usize; 2],
);

#[allow(clippy::too_many_arguments)]
pub(super) fn accumulate_pointing_fused(
    image: &Image,
    beam: &Image,
    grid: &RegridTemplate,
    image_weight_type: ImageWeightType,
    weight_type: WeightType,
    linmos_type: LinearMosaicType,
    numerator: &mut ArrayD<f32>,
    weight: &mut ArrayD<f32>,
) -> Result<(), ImageError> {
    let coords = image.coordinates();
    if image.shape() != beam.shape()
        || coords.n_coordinates() != beam.coordinates().n_coordinates()
        || (0..coords.n_coordinates()).any(|k| {
            coords.coordinate(k).to_record() != beam.coordinates().coordinate(k).to_record()
        })
    {
        return Err(invalid(
            "each restored image and primary beam must share a grid",
        ));
    }

    let in_shape = image.shape();
    let (in_dir, in_axis, out_dir, out_axis) = check_mosaic_axes(coords, in_shape, grid)?;
    let scale = jy_per_pixel_scale(image.units(), in_dir, out_dir);

    let mut weighted_pixels = image.get()?;
    let im_mask = image.get_mask()?;
    let mut weighted_beam = beam.get()?;
    let pb_mask = beam.get_mask()?;
    let mask = combine_masks(im_mask, pb_mask);

    transform_weighted_pixels(
        &mut weighted_pixels,
        &mut weighted_beam,
        mask.as_ref(),
        image_weight_type,
        weight_type,
        linmos_type,
    )?;

    if in_axis != [0, 1] || out_axis != [0, 1] {
        return accumulate_via_temp_regrid(
            image,
            weighted_pixels,
            weighted_beam,
            mask,
            grid,
            numerator,
            weight,
        );
    }

    let in_plane = in_axis.map(|ax| in_shape[ax]);
    let out_plane = out_axis.map(|ax| grid.shape[ax]);

    // Identical full-grid fast path (matching regrid's no-interpolation identity check).
    if in_shape == grid.shape.as_slice()
        && in_axis == out_axis
        && same_direction_axes(in_dir, out_dir, &in_plane)
    {
        accumulate_identical_grid(
            &weighted_pixels,
            &weighted_beam,
            mask.as_ref(),
            scale,
            numerator,
            weight,
        );
        return Ok(());
    }

    let (start, end, is_nearest) = clip_pointing_bounds(in_dir, out_dir, in_plane, out_plane);
    let box_w = end[0] - start[0] + 1;
    let box_h = end[1] - start[1] + 1;
    let positions = compute_box_positions(in_dir, out_dir, start, [box_w, box_h], is_nearest);

    accumulate_fast_xy(
        &weighted_pixels,
        &weighted_beam,
        mask.as_ref(),
        in_plane,
        out_plane,
        start,
        [box_w, box_h],
        &positions,
        is_nearest,
        scale,
        numerator,
        weight,
    );
    Ok(())
}

fn combine_masks(a: Option<ArrayD<bool>>, b: Option<ArrayD<bool>>) -> Option<ArrayD<bool>> {
    match (a, b) {
        (Some(mut m1), Some(m2)) => {
            if let (Some(s1), Some(s2)) =
                (m1.as_slice_memory_order_mut(), m2.as_slice_memory_order())
            {
                s1.par_iter_mut().zip(s2.par_iter()).for_each(|(p, &q)| {
                    *p &= q;
                });
            } else {
                ndarray::Zip::from(&mut m1)
                    .and(&m2)
                    .for_each(|p, &q| *p &= q);
            }
            Some(m1)
        }
        (m, None) | (None, m) => m,
    }
}

fn direction_of(coords: &CoordinateSystem) -> Option<(usize, [usize; 2])> {
    let idx = coords.find_coordinate(CoordinateType::Direction)?;
    let axes = coords.coordinate_pixel_axes(idx)?;
    let [Some(lon), Some(lat)] = axes.as_slice() else {
        return None;
    };
    Some((idx, [*lon, *lat]))
}

fn check_mosaic_axes<'a>(
    input: &'a CoordinateSystem,
    input_shape: &[usize],
    grid: &'a RegridTemplate,
) -> Result<MosaicDirectionPair<'a>, ImageError> {
    let refuse = |why: String| ImageError::InvalidMetadata(format!("regrid: {why}"));
    if input_shape.len() != grid.shape.len()
        || input.n_coordinates() != grid.coordinates.n_coordinates()
    {
        return Err(refuse(format!(
            "the input has shape {input_shape:?} and the template {:?}; casa-rs regrids images \
             with the same axes",
            grid.shape
        )));
    }
    let (Some((in_index, in_axis)), Some((out_index, out_axis))) =
        (direction_of(input), direction_of(&grid.coordinates))
    else {
        return Err(refuse("both images need a direction coordinate".into()));
    };
    let mut in_sorted = in_axis;
    let mut out_sorted = out_axis;
    in_sorted.sort_unstable();
    out_sorted.sort_unstable();
    if in_index != out_index || in_sorted != out_sorted {
        return Err(refuse(
            "the direction coordinates are in different places".into(),
        ));
    }

    for k in 0..input.n_coordinates() {
        if k == in_index {
            continue;
        }
        let ours = input.coordinate(k);
        let theirs = grid.coordinates.coordinate(k);
        let axes = input.coordinate_pixel_axes(k).expect("existing coordinate");
        if grid.coordinates.coordinate_pixel_axes(k).as_ref() != Some(&axes) {
            return Err(refuse(
                "non-direction pixel axes occupy different positions".into(),
            ));
        }
        let visible: Vec<_> = axes.iter().copied().flatten().collect();
        if visible.is_empty() {
            continue;
        }
        let in_sub: Vec<_> = visible.iter().map(|&ax| input_shape[ax]).collect();
        let out_sub: Vec<_> = visible.iter().map(|&ax| grid.shape[ax]).collect();
        if in_sub != out_sub {
            return Err(refuse(format!(
                "the {} axes differ between the input and the template; casa-rs regrids the \
                 direction axes only",
                ours.coordinate_type()
            )));
        }
        let eq = if visible.len() == axes.len() {
            same_non_dir_axes(ours, theirs, &in_sub)
        } else {
            same_sliced_non_dir_axes(input, &grid.coordinates, k, &axes, &in_sub)
        };
        if !eq {
            if let (CoordinateModel::Spectral(in_spec), CoordinateModel::Spectral(out_spec)) =
                (ours, theirs)
                && spectral_within_tolerance(in_spec, out_spec, in_sub[0])
            {
                continue;
            }
            return Err(invalid(
                "all spectral and Stokes coordinates must match the template",
            ));
        }
    }

    let (CoordinateModel::Direction(in_dir), CoordinateModel::Direction(out_dir)) = (
        input.coordinate(in_index),
        grid.coordinates.coordinate(out_index),
    ) else {
        unreachable!()
    };
    if in_dir.direction_ref() != out_dir.direction_ref() {
        return Err(refuse(format!(
            "cannot regrid from {} to {}; casa-rs regrids within the input direction frame",
            in_dir.direction_ref(),
            out_dir.direction_ref()
        )));
    }
    Ok((in_dir, in_axis, out_dir, out_axis))
}

fn close_rel(x: f64, y: f64) -> bool {
    (x - y).abs() <= 1e-12 * x.abs().max(y.abs())
}

fn same_non_dir_axes(a: &CoordinateModel, b: &CoordinateModel, shape: &[usize]) -> bool {
    let identity = match (a, b) {
        (CoordinateModel::Spectral(a), CoordinateModel::Spectral(b)) => {
            a.frequency_ref() == b.frequency_ref()
                && close_rel(a.rest_frequency(), b.rest_frequency())
        }
        (CoordinateModel::Stokes(a), CoordinateModel::Stokes(b)) => a.stokes() == b.stokes(),
        _ => true,
    };
    if !(identity
        && a.coordinate_type() == b.coordinate_type()
        && a.axis_names() == b.axis_names()
        && a.axis_units() == b.axis_units())
    {
        return false;
    }
    let pixels: usize = shape.iter().product();
    (0..pixels).all(|k| {
        let mut rest = k;
        let pixel: Vec<f64> = shape
            .iter()
            .map(|n| {
                let p = rest % n;
                rest /= n;
                p as f64
            })
            .collect();
        a.to_world(&pixel)
            .ok()
            .zip(b.to_world(&pixel).ok())
            .is_some_and(|(x, y)| x.iter().zip(&y).all(|(&p, &q)| close_rel(p, q)))
    })
}

fn same_sliced_non_dir_axes(
    input: &CoordinateSystem,
    output: &CoordinateSystem,
    k: usize,
    axes: &[Option<usize>],
    shape: &[usize],
) -> bool {
    let a = input.coordinate(k);
    let b = output.coordinate(k);
    if !(a.coordinate_type() == b.coordinate_type()
        && a.axis_names() == b.axis_names()
        && a.axis_units() == b.axis_units())
    {
        return false;
    }
    let mut in_pix = input.local_reference_pixel(k);
    let mut out_pix = output.local_reference_pixel(k);
    let local: Vec<usize> = axes
        .iter()
        .enumerate()
        .filter_map(|(l, ax)| ax.map(|_| l))
        .collect();
    let pixels: usize = shape.iter().product();
    (0..pixels).all(|m| {
        let mut rest = m;
        for (&l, &n) in local.iter().zip(shape) {
            let p = rest % n;
            rest /= n;
            in_pix[l] = p as f64;
            out_pix[l] = p as f64;
        }
        a.to_world(&in_pix)
            .ok()
            .zip(b.to_world(&out_pix).ok())
            .is_some_and(|(x, y)| x.iter().zip(&y).all(|(&p, &q)| close_rel(p, q)))
    })
}

fn spectral_within_tolerance(
    in_spec: &casa_coordinates::SpectralCoordinate,
    out_spec: &casa_coordinates::SpectralCoordinate,
    nchan: usize,
) -> bool {
    if in_spec.world_frequency_ref() != out_spec.world_frequency_ref() {
        return false;
    }
    let chan_step = out_spec
        .increment()
        .first()
        .copied()
        .map_or(1.0, f64::abs)
        .max(1.0);
    for ch in 0..nchan {
        let (Ok(f_in), Ok(f_out)) = (
            in_spec.to_world(&[ch as f64]),
            out_spec.to_world(&[ch as f64]),
        ) else {
            return false;
        };
        let tol = (1e-4 * chan_step).max(1e-5 * f_out[0].abs());
        if (f_in[0] - f_out[0]).abs() > tol {
            return false;
        }
    }
    true
}

fn jy_per_pixel_scale(
    units: &str,
    in_dir: &DirectionCoordinate,
    out_dir: &DirectionCoordinate,
) -> f64 {
    if !units.eq_ignore_ascii_case("Jy/pixel") {
        return 1.0;
    }
    let in_inc = in_dir.increment();
    let out_inc = out_dir.increment();
    let in_area = (in_inc[0] * in_inc[1]).abs();
    let out_area = (out_inc[0] * out_inc[1]).abs();
    if in_area > 0.0 && out_area.is_finite() {
        out_area / in_area
    } else {
        1.0
    }
}

fn same_direction_axes(
    a: &DirectionCoordinate,
    b: &DirectionCoordinate,
    shape: &[usize; 2],
) -> bool {
    if a.axis_names() != b.axis_names()
        || a.axis_units() != b.axis_units()
        || a.direction_ref() != b.direction_ref()
    {
        return false;
    }
    let [nx, ny] = *shape;
    if (a.pixel_to_world([0.0, 0.0]).is_ok() && b.pixel_to_world([0.0, 0.0]).is_ok())
        && a.projection() == b.projection()
        && a.increment()
            .iter()
            .zip(b.increment())
            .all(|(&x, y)| close_rel(x, y))
        && a.reference_pixel()
            .iter()
            .zip(b.reference_pixel())
            .all(|(&x, y)| close_rel(x, y))
        && a.reference_value()
            .iter()
            .zip(b.reference_value())
            .all(|(&x, y)| close_rel(x, y))
    {
        return true;
    }
    (0..ny).into_par_iter().all(|j| {
        (0..nx).all(|i| {
            let px = [i as f64, j as f64];
            a.pixel_to_world(px)
                .ok()
                .zip(b.pixel_to_world(px).ok())
                .is_some_and(|(w1, w2)| close_rel(w1[0], w2[0]) && close_rel(w1[1], w2[1]))
        })
    })
}

fn clip_pointing_bounds(
    input: &DirectionCoordinate,
    output: &DirectionCoordinate,
    in_plane: [usize; 2],
    out_plane: [usize; 2],
) -> ([usize; 2], [usize; 2], bool) {
    let project = |pt: [f64; 2]| -> Option<[isize; 2]> {
        let world = input.pixel_to_world(pt).ok()?;
        let px = output.world_to_pixel(world).ok()?;
        px.iter()
            .all(|v| v.is_finite())
            .then(|| [(px[0] + 0.5) as isize, (px[1] + 0.5) as isize])
    };
    let full = ([0, 0], [out_plane[0] - 1, out_plane[1] - 1], false);
    let Some(start) = project([0.0, 0.0]) else {
        return full;
    };
    let Some(end) = project(in_plane.map(|n| n as f64 - 1.0)) else {
        return full;
    };
    let start = start.map(|p| p.max(0));
    let end = [
        end[0].min(out_plane[0] as isize - 1),
        end[1].min(out_plane[1] as isize - 1),
    ];
    if start[0] > end[0] || start[1] > end[1] {
        return full;
    }
    let start_u = [start[0] as usize, start[1] as usize];
    let end_u = [end[0] as usize, end[1] as usize];
    let region_shape = [end_u[0] - start_u[0] + 1, end_u[1] - start_u[1] + 1];
    let centre = output.reference_pixel();
    let shifted = output
        .clone()
        .with_reference_pixel([centre[0] - start[0] as f64, centre[1] - start[1] as f64]);
    let is_nearest = region_shape == in_plane && same_direction_axes(input, &shifted, &in_plane);
    (start_u, end_u, is_nearest)
}

fn compute_box_positions(
    in_dir: &DirectionCoordinate,
    out_dir: &DirectionCoordinate,
    start: [usize; 2],
    [box_w, box_h]: [usize; 2],
    is_nearest: bool,
) -> Vec<Option<[f64; 2]>> {
    let mut positions = vec![None; box_w * box_h];
    if is_nearest {
        positions
            .par_chunks_mut(box_w)
            .enumerate()
            .for_each(|(dy, row)| {
                for (dx, slot) in row.iter_mut().enumerate() {
                    *slot = Some([dx as f64, dy as f64]);
                }
            });
        return positions;
    }
    positions
        .par_chunks_mut(box_w)
        .enumerate()
        .for_each(|(dy, row)| {
            let y = (start[1] + dy) as f64;
            for (dx, slot) in row.iter_mut().enumerate() {
                let x = (start[0] + dx) as f64;
                *slot = out_dir
                    .pixel_to_world([x, y])
                    .and_then(|w| in_dir.world_to_pixel(w))
                    .ok()
                    .filter(|p| p[0].is_finite() && p[1].is_finite());
            }
        });
    positions
}

fn accumulate_identical_grid(
    weighted_pixels: &ArrayD<f32>,
    weighted_beam: &ArrayD<f32>,
    mask: Option<&ArrayD<bool>>,
    scale: f64,
    numerator: &mut ArrayD<f32>,
    weight: &mut ArrayD<f32>,
) {
    let ps = weighted_pixels.as_slice_memory_order().expect("contiguous");
    let bs = weighted_beam.as_slice_memory_order().expect("contiguous");
    let ns = numerator.as_slice_memory_order_mut().expect("contiguous");
    let ws = weight.as_slice_memory_order_mut().expect("contiguous");
    let ms = mask.and_then(|m| m.as_slice_memory_order());
    let scale32 = scale as f32;
    ns.par_chunks_mut(16_384)
        .zip(ws.par_chunks_mut(16_384))
        .enumerate()
        .for_each(|(chunk_idx, (nc, wc))| {
            let off = chunk_idx * 16_384;
            let pc = &ps[off..off + nc.len()];
            let bc = &bs[off..off + nc.len()];
            if let Some(ms) = ms {
                let mc = &ms[off..off + nc.len()];
                for i in 0..nc.len() {
                    if mc[i] {
                        nc[i] += scale32 * pc[i];
                        wc[i] += bc[i];
                    }
                }
            } else {
                for i in 0..nc.len() {
                    nc[i] += scale32 * pc[i];
                    wc[i] += bc[i];
                }
            }
        });
}

#[inline]
fn linear_weights(in_plane: [usize; 2], [wi, wj]: [f64; 2]) -> Option<(usize, usize, f64, f64)> {
    let start = |w: f64, n: usize| -> Option<usize> {
        let truncated = w as i64;
        if truncated < 0 || n < 2 {
            return None;
        }
        let last = n - 1;
        let mut i = usize::try_from(truncated).ok()?;
        if i == last {
            i -= 1;
        }
        (i < last).then_some(i)
    };
    let i = start(wi, in_plane[0])?;
    let j = start(wj, in_plane[1])?;
    Some((i, j, wi - i as f64, wj - j as f64))
}

#[inline]
fn nearest_cell(in_plane: [usize; 2], [wi, wj]: [f64; 2]) -> Option<(usize, usize)> {
    const HALF: f64 = 0.5001;
    let nearest = |w: f64, n: usize| -> Option<usize> {
        let max = n as f64 - 1.0;
        if n == 0 || w < -HALF || w > max + HALF {
            return None;
        }
        Some(if w <= 0.0 {
            0
        } else if w >= max {
            n - 1
        } else {
            (w + 0.5) as usize
        })
    };
    Some((nearest(wi, in_plane[0])?, nearest(wj, in_plane[1])?))
}

#[inline]
fn sample_pair(
    pix_p: &[f32],
    pb_p: &[f32],
    mask_p: Option<&[bool]>,
    in_plane: [usize; 2],
    at: [f64; 2],
    is_nearest: bool,
    scale: f64,
) -> Option<(f32, f32)> {
    let nx = in_plane[0];
    if is_nearest {
        let (i, j) = nearest_cell(in_plane, at)?;
        let idx = i + j * nx;
        if mask_p.is_some_and(|m| !m[idx]) {
            return None;
        }
        return Some(((scale * f64::from(pix_p[idx])) as f32, pb_p[idx]));
    }
    let (i, j, tt, uu) = linear_weights(in_plane, at)?;
    let i00 = i + j * nx;
    let i10 = i00 + 1;
    let i01 = i00 + nx;
    let i11 = i01 + 1;
    if let Some(m) = mask_p
        && (!m[i00] || !m[i10] || !m[i11] || !m[i01])
    {
        return None;
    }
    let omt = 1.0 - tt;
    let omu = 1.0 - uu;
    let w00 = omt * omu;
    let w10 = tt * omu;
    let w11 = tt * uu;
    let w01 = omt * uu;
    let pv = w00 * f64::from(pix_p[i00])
        + w10 * f64::from(pix_p[i10])
        + w11 * f64::from(pix_p[i11])
        + w01 * f64::from(pix_p[i01]);
    let bv = w00 * f64::from(pb_p[i00])
        + w10 * f64::from(pb_p[i10])
        + w11 * f64::from(pb_p[i11])
        + w01 * f64::from(pb_p[i01]);
    Some(((scale * pv) as f32, bv as f32))
}

#[allow(clippy::too_many_arguments)]
fn accumulate_fast_xy(
    weighted_pixels: &ArrayD<f32>,
    weighted_beam: &ArrayD<f32>,
    mask: Option<&ArrayD<bool>>,
    in_plane: [usize; 2],
    out_plane: [usize; 2],
    start: [usize; 2],
    [box_w, box_h]: [usize; 2],
    positions: &[Option<[f64; 2]>],
    is_nearest: bool,
    scale: f64,
    numerator: &mut ArrayD<f32>,
    weight: &mut ArrayD<f32>,
) {
    let ps = weighted_pixels.as_slice_memory_order().expect("contiguous");
    let bs = weighted_beam.as_slice_memory_order().expect("contiguous");
    let ms = mask.and_then(|m| m.as_slice_memory_order());
    let ns = numerator.as_slice_memory_order_mut().expect("contiguous");
    let ws = weight.as_slice_memory_order_mut().expect("contiguous");

    let in_stride = in_plane[0] * in_plane[1];
    let out_stride = out_plane[0] * out_plane[1];
    let n_planes = ps.len() / in_stride;
    let out_nx = out_plane[0];
    let y0 = start[1];
    let y1 = start[1] + box_h;

    for p in 0..n_planes {
        let pix_p = &ps[p * in_stride..(p + 1) * in_stride];
        let pb_p = &bs[p * in_stride..(p + 1) * in_stride];
        let mask_p = ms.map(|m| &m[p * in_stride..(p + 1) * in_stride]);
        let num_p = &mut ns[p * out_stride + y0 * out_nx..p * out_stride + y1 * out_nx];
        let wt_p = &mut ws[p * out_stride + y0 * out_nx..p * out_stride + y1 * out_nx];

        num_p
            .par_chunks_mut(out_nx)
            .zip(wt_p.par_chunks_mut(out_nx))
            .enumerate()
            .for_each(|(dy, (num_row, wt_row))| {
                let pos_row = &positions[dy * box_w..(dy + 1) * box_w];
                for (dx, &at_opt) in pos_row.iter().enumerate() {
                    if let Some(at) = at_opt
                        && let Some((pv, bv)) =
                            sample_pair(pix_p, pb_p, mask_p, in_plane, at, is_nearest, scale)
                    {
                        let x = start[0] + dx;
                        num_row[x] += pv;
                        wt_row[x] += bv;
                    }
                }
            });
    }
}

fn accumulate_via_temp_regrid(
    image: &Image,
    weighted_pixels: ArrayD<f32>,
    weighted_beam: ArrayD<f32>,
    mask: Option<ArrayD<bool>>,
    grid: &RegridTemplate,
    numerator: &mut ArrayD<f32>,
    weight: &mut ArrayD<f32>,
) -> Result<(), ImageError> {
    let mut scratch = TempImage::new(
        image.shape().to_vec(),
        image.coordinates().clone(),
        TempStoragePolicy::Memory,
    )?;
    let start = vec![0; image.shape().len()];
    if let Some(mask) = mask {
        scratch.make_mask("coverage", true, true)?;
        scratch.put_mask("coverage", &mask)?;
    }
    for (pixels, sum, units) in [
        (weighted_pixels, numerator, image.units()),
        (weighted_beam, weight, ""),
    ] {
        scratch.set_units(units)?;
        scratch.put_slice(&pixels, &start)?;
        let projected = regrid_mosaic_pointing(&scratch, grid)?;
        ndarray::Zip::from(sum)
            .and(&projected.data)
            .and(&projected.mask)
            .for_each(|total, &value, &valid| {
                if valid {
                    *total += value;
                }
            });
    }
    Ok(())
}
