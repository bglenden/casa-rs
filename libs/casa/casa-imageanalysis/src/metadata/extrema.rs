// SPDX-License-Identifier: LGPL-3.0-or-later

//! Fast parallel extrema calculation on an already-open [`AnyPagedImage`]
//! (falling back to bounded chunk traversal for cubes > 16M pixels).

use std::path::Path;

use casa_coordinates::{CoordinateModel, CoordinateSystem, StokesType};
use casa_core::ArrayD;
use casa_core::measures::direction::DirectionRef;
use casa_core::quanta::format::{ANGLE, DIG2, TIME, format_angle};
use casa_images::{AnyPagedImage, ImageError, ImagePixel, PagedImage};
use casa_lattices::StatsElement;
use ndarray::Dimension;
use rayon::prelude::*;

use super::summary::cpp_number_precision;
use crate::analysis::{ImageExtrema, imhead_extrema};

const FAST_EXTREMA_LIMIT: usize = 16_777_216;

#[derive(Clone, Copy)]
struct Candidate {
    value: f64,
    linear: usize,
}

pub(super) fn extrema_from_open_image(
    path: &Path,
    image: &AnyPagedImage,
) -> Result<Option<ImageExtrema>, ImageError> {
    let nelems: usize = image.shape().iter().product();
    if nelems > FAST_EXTREMA_LIMIT {
        return imhead_extrema(path);
    }
    match image {
        AnyPagedImage::Float32(img) => fast_extrema(img),
        AnyPagedImage::Float64(img) => fast_extrema(img),
        AnyPagedImage::Complex32(_) | AnyPagedImage::Complex64(_) => Ok(None),
    }
}

fn fast_extrema<T: ImagePixel + StatsElement>(
    image: &PagedImage<T>,
) -> Result<Option<ImageExtrema>, ImageError> {
    let data = image.get()?;
    let mask = image.get_mask()?;
    let shape = image.shape();
    let strides = fortran_strides(shape)?;

    let (first, minimum, maximum) = scan_array(&data, mask.as_ref());
    let Some(first) = first else {
        return Ok(None);
    };
    let (min_cand, max_cand) = if first.value.is_nan() {
        (first, first)
    } else {
        (
            minimum.expect("non-NaN first"),
            maximum.expect("non-NaN first"),
        )
    };
    let min_pos = position_from_linear(min_cand.linear, shape, &strides);
    let max_pos = position_from_linear(max_cand.linear, shape, &strides);
    let spectral_axis = image.first_spectral_pixel_axis()?;
    let min_world = format_position(image.coordinates(), &min_pos, spectral_axis)?;
    let max_world = format_position(image.coordinates(), &max_pos, spectral_axis)?;
    Ok(Some(ImageExtrema {
        min: min_cand.value,
        max: max_cand.value,
        min_position: min_pos,
        max_position: max_pos,
        min_world,
        max_world,
    }))
}

fn fortran_strides(shape: &[usize]) -> Result<Vec<usize>, ImageError> {
    let mut strides = Vec::with_capacity(shape.len());
    let mut prod = 1usize;
    for &len in shape {
        strides.push(prod);
        prod = prod.checked_mul(len).ok_or_else(|| {
            ImageError::InvalidMetadata("image shape overflows addressable pixels".into())
        })?;
    }
    Ok(strides)
}

fn position_from_linear(mut linear: usize, shape: &[usize], strides: &[usize]) -> Vec<usize> {
    let mut pos = vec![0; shape.len()];
    for ax in (0..shape.len()).rev() {
        let s = strides[ax];
        pos[ax] = linear / s;
        linear %= s;
    }
    pos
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

fn scan_chunk<T: StatsElement>(
    offset: usize,
    vals: &[T],
    mask: Option<&[bool]>,
) -> [Option<Candidate>; 3] {
    let mut first: Option<Candidate> = None;
    let mut min_c: Option<Candidate> = None;
    let mut max_c: Option<Candidate> = None;
    for (i, v) in vals.iter().enumerate() {
        if mask.is_some_and(|m| !m[i]) {
            continue;
        }
        let val = v.to_f64_stats();
        let linear = offset + i;
        if first.is_none() {
            first = Some(Candidate { value: val, linear });
        }
        if !val.is_nan() {
            if min_c.is_none_or(|c| val < c.value) {
                min_c = Some(Candidate { value: val, linear });
            }
            if max_c.is_none_or(|c| val > c.value) {
                max_c = Some(Candidate { value: val, linear });
            }
        }
    }
    [first, min_c, max_c]
}

fn merge_triples(a: [Option<Candidate>; 3], b: [Option<Candidate>; 3]) -> [Option<Candidate>; 3] {
    let first = match (a[0], b[0]) {
        (Some(x), Some(y)) => Some(if x.linear <= y.linear { x } else { y }),
        (x, None) | (None, x) => x,
    };
    let min_c = match (a[1], b[1]) {
        (Some(x), Some(y)) => Some(
            if x.value < y.value || (x.value == y.value && x.linear < y.linear) {
                x
            } else {
                y
            },
        ),
        (x, None) | (None, x) => x,
    };
    let max_c = match (a[2], b[2]) {
        (Some(x), Some(y)) => Some(
            if x.value > y.value || (x.value == y.value && x.linear < y.linear) {
                x
            } else {
                y
            },
        ),
        (x, None) | (None, x) => x,
    };
    [first, min_c, max_c]
}

fn scan_array<T: StatsElement>(
    values: &ArrayD<T>,
    mask: Option<&ArrayD<bool>>,
) -> (Option<Candidate>, Option<Candidate>, Option<Candidate>) {
    let val_s = is_fortran_contiguous(values)
        .then(|| values.as_slice_memory_order())
        .flatten();
    let mask_s = mask
        .filter(|m| is_fortran_contiguous(m))
        .and_then(|m| m.as_slice_memory_order());
    let [first, min_c, max_c] = match (val_s, mask, mask_s) {
        (Some(vs), None, _) => vs
            .par_chunks(16_384)
            .enumerate()
            .map(|(chunk_idx, chunk)| scan_chunk(chunk_idx * 16_384, chunk, None))
            .reduce(|| [None, None, None], merge_triples),
        (Some(vs), Some(_), Some(ms)) => vs
            .par_chunks(16_384)
            .zip(ms.par_chunks(16_384))
            .enumerate()
            .map(|(chunk_idx, (vc, mc))| scan_chunk(chunk_idx * 16_384, vc, Some(mc)))
            .reduce(|| [None, None, None], merge_triples),
        _ => {
            let strides = fortran_strides(values.shape()).expect("strides");
            let mut acc = [None, None, None];
            for (index, pixel) in values.indexed_iter() {
                if mask.is_some_and(|m| !m[index.clone()]) {
                    continue;
                }
                let linear: usize = index
                    .slice()
                    .iter()
                    .zip(&strides)
                    .map(|(&p, &s)| p * s)
                    .sum();
                let val = pixel.to_f64_stats();
                let cand = Candidate { value: val, linear };
                let non_nan = (!val.is_nan()).then_some(cand);
                acc = merge_triples(acc, [Some(cand), non_nan, non_nan]);
            }
            acc
        }
    };
    (first, min_c, max_c)
}

fn format_position(
    coordinates: &CoordinateSystem,
    position: &[usize],
    spectral_axis: Option<usize>,
) -> Result<String, ImageError> {
    let pixels: Vec<f64> = position
        .iter()
        .take(coordinates.n_pixel_axes())
        .map(|&v| v as f64)
        .collect();
    let world = coordinates.to_world(&pixels)?;
    let mut fields = Vec::with_capacity(world.len());
    for (axis, value) in world.into_iter().enumerate() {
        let (index, local) = coordinates
            .world_axis_owner(axis)
            .expect("existing world axis");
        let coordinate = coordinates.coordinate(index);
        let increments = coordinate.increment();
        let text = match coordinate {
            CoordinateModel::Direction(direction) => direction_value(
                direction.direction_ref(),
                direction.longitude_axis() == Some(local),
                value,
            ),
            CoordinateModel::Stokes(_) => StokesType::from_code(value.round() as i32)
                .map_or("Undefined", StokesType::name)
                .to_owned(),
            CoordinateModel::Spectral(_) => {
                let pixel = coordinates
                    .coordinate_pixel_axes(index)
                    .and_then(|axes| axes.get(local).copied().flatten());
                let unit = if pixel.is_some() && spectral_axis == pixel {
                    coordinate.axis_units()[0].clone()
                } else {
                    String::new()
                };
                format!("{}{unit}", format_number(value, increments[0]))
            }
            _ => format_number(value, increments[local]),
        };
        fields.push(text);
    }
    Ok(fields.join(" "))
}

fn direction_value(frame: DirectionRef, longitude: bool, radians: f64) -> String {
    match frame {
        DirectionRef::HADEC => {
            if longitude {
                let angle = (radians + std::f64::consts::PI).rem_euclid(std::f64::consts::TAU)
                    - std::f64::consts::PI;
                if angle == -std::f64::consts::PI {
                    "-12:00:00.000".into()
                } else {
                    format_angle(angle, TIME | DIG2, 9)
                }
            } else {
                format_angle(radians, ANGLE | DIG2, 9)
            }
        }
        DirectionRef::GALACTIC
        | DirectionRef::SUPERGAL
        | DirectionRef::ECLIPTIC
        | DirectionRef::MECLIPTIC
        | DirectionRef::TECLIPTIC
        | DirectionRef::AZEL
        | DirectionRef::AZELSW
        | DirectionRef::AZELGEO
        | DirectionRef::AZELSWGEO => {
            let mut degrees = radians.to_degrees();
            if longitude {
                degrees = degrees.rem_euclid(360.0);
                if matches!(
                    frame,
                    DirectionRef::ECLIPTIC | DirectionRef::MECLIPTIC | DirectionRef::TECLIPTIC
                ) && degrees >= 180.0
                {
                    degrees -= 360.0;
                }
            }
            format!("{degrees:.6}")
        }
        _ => {
            if longitude {
                format_angle(radians, TIME, 9)
            } else {
                format_angle(radians, ANGLE | DIG2, 9)
            }
        }
    }
}

fn format_number(value: f64, increment: f64) -> String {
    let mut precision = 6usize;
    if value.is_finite() && increment.is_finite() && value.fract() != 0.0 {
        let mut needed = 1usize;
        let mut compare = 1.0;
        while value.abs() > compare {
            needed += 1;
            compare *= 10.0;
        }
        if increment.abs() < 1.0 {
            compare = 0.1;
            while increment.abs() < compare {
                needed += 1;
                compare /= 10.0;
            }
        } else {
            let mut adjust = 1usize;
            compare = 1.0;
            while increment.abs() > compare {
                adjust += 1;
                compare *= 10.0;
            }
            if adjust < needed {
                needed -= adjust;
            }
        }
        if needed > 5 {
            precision = needed + 1;
        }
    }
    cpp_number_precision(value, precision)
}
