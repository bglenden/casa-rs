// SPDX-License-Identifier: LGPL-3.0-or-later
//! The real-valued, mask-aware extrema needed by CASA's image header.

use std::path::Path;

use casa_lattices::{Lattice, StatsElement, TraversalCursorIter, TraversalSpec};
use ndarray::{ArrayD, Dimension};
use rayon::prelude::*;

use super::{ImageExtrema, world_header::format_position};
use casa_images::{AnyPagedImage, ImageError, ImagePixel, PagedImage};

/// Read only bounded pixel and mask chunks to find an image's extrema.
///
/// CASA reports no extrema for complex images or wholly masked images.
/// The chunk buffers are capped at 1,048,576 pixels each; the table storage
/// manager can additionally retain a complete physical tile in its cache.
pub fn imhead_extrema(path: impl AsRef<Path>) -> Result<Option<ImageExtrema>, ImageError> {
    let path = path.as_ref();
    if path.is_file() {
        return super::imhead_fits::extrema(path);
    }

    paged_extrema(&AnyPagedImage::open(path)?, false)
}

pub(crate) fn extrema_from_open_image(
    image: &AnyPagedImage,
) -> Result<Option<ImageExtrema>, ImageError> {
    // The metadata tool scans small cubes in parallel. Larger cubes use
    // imhead's bounded traversal on the handle the caller already owns.
    const FAST_EXTREMA_LIMIT: usize = 16_777_216;
    paged_extrema(
        image,
        image.shape().iter().product::<usize>() <= FAST_EXTREMA_LIMIT,
    )
}

fn paged_extrema(
    image: &AnyPagedImage,
    parallel: bool,
) -> Result<Option<ImageExtrema>, ImageError> {
    match image {
        AnyPagedImage::Float32(image) => extrema(image, parallel),
        AnyPagedImage::Float64(image) => extrema(image, parallel),
        AnyPagedImage::Complex32(_) | AnyPagedImage::Complex64(_) => Ok(None),
    }
}

#[derive(Clone, Copy)]
struct Candidate {
    value: f64,
    linear: usize,
}

// First unmasked pixel, smallest non-NaN, largest non-NaN. A leading NaN
// wins only after the first unmasked pixel of the whole image is known.
type Candidates = [Option<Candidate>; 3];

fn fortran_slice<T>(array: &ArrayD<T>) -> Option<&[T]> {
    let mut stride = 1isize;
    for (&length, &actual) in array.shape().iter().zip(array.strides()) {
        if length > 1 && actual != stride {
            return None;
        }
        stride = stride.checked_mul(isize::try_from(length).ok()?)?;
    }
    array.as_slice_memory_order()
}

fn scan_chunk<T: StatsElement>(offset: usize, vals: &[T], mask: Option<&[bool]>) -> Candidates {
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

fn merge_triples(a: Candidates, b: Candidates) -> Candidates {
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
    parallel: bool,
) -> Candidates {
    const CHUNK: usize = 16_384;
    if let Some(pixels) = fortran_slice(values) {
        let mask_slice = mask.and_then(fortran_slice);
        if mask.is_none() || mask_slice.is_some() {
            if !parallel {
                return scan_chunk(0, pixels, mask_slice);
            }
            return pixels
                .par_chunks(CHUNK)
                .enumerate()
                .map(|(index, chunk)| {
                    let start = index * CHUNK;
                    scan_chunk(
                        start,
                        chunk,
                        mask_slice.map(|m| &m[start..start + chunk.len()]),
                    )
                })
                .reduce(|| [None; 3], merge_triples);
        }
    }

    let mut candidates = [None; 3];
    for (index, pixel) in values.indexed_iter() {
        if mask.is_some_and(|mask| !mask[index.clone()]) {
            continue;
        }
        let linear = index
            .slice()
            .iter()
            .zip(values.shape())
            .rev()
            .fold(0, |offset, (&pos, &length)| offset * length + pos);
        let value = pixel.to_f64_stats();
        let candidate = Candidate { value, linear };
        let non_nan = (!value.is_nan()).then_some(candidate);
        candidates = merge_triples(candidates, [Some(candidate), non_nan, non_nan]);
    }
    candidates
}

fn bounded_scan<T: ImagePixel + StatsElement>(
    image: &PagedImage<T>,
    strides: &[usize],
) -> Result<Candidates, ImageError> {
    let shape = image.shape();
    let chunk_shape = bounded_cursor_shape(image.nice_cursor_shape(), shape, 1_048_576);
    let cursors = TraversalCursorIter::new(
        shape.to_vec(),
        chunk_shape.clone(),
        TraversalSpec::chunks(chunk_shape),
    );
    let mut result = [None; 3];
    let step = vec![1; shape.len()];
    for cursor in cursors {
        let cursor = cursor?;
        let values = image.get_slice(&cursor.position, &cursor.shape)?;
        let mask = image.get_mask_slice(&cursor.position, &cursor.shape, &step)?;

        // Each rectangular cursor preserves Fortran order, but the cursors
        // themselves can interleave. Compare their winners in global order.
        let local = scan_array(&values, mask.as_ref(), false);
        let global = local.map(|candidate| {
            candidate.map(|mut candidate| {
                let mut index = candidate.linear;
                let mut linear = 0;
                for ((&start, &length), &stride) in
                    cursor.position.iter().zip(&cursor.shape).zip(strides)
                {
                    linear += (start + index % length) * stride;
                    index /= length;
                }
                candidate.linear = linear;
                candidate
            })
        });
        result = merge_triples(result, global);
    }
    Ok(result)
}

fn extrema<T: ImagePixel + StatsElement>(
    image: &PagedImage<T>,
    parallel: bool,
) -> Result<Option<ImageExtrema>, ImageError> {
    let shape = image.shape();
    let mut strides = Vec::with_capacity(shape.len());
    let mut product = 1usize;
    for &length in shape {
        strides.push(product);
        product = product.checked_mul(length).ok_or_else(|| {
            ImageError::InvalidMetadata("image shape overflows addressable pixels".into())
        })?;
    }

    let [first, minimum, maximum] = if parallel {
        let data = image.get()?;
        let mask = image.get_mask()?;
        scan_array(&data, mask.as_ref(), true)
    } else {
        bounded_scan(image, &strides)?
    };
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
    let min_pos = position_from_linear(min_cand.linear, &strides);
    let max_pos = position_from_linear(max_cand.linear, &strides);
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

fn position_from_linear(mut linear: usize, strides: &[usize]) -> Vec<usize> {
    let mut pos = vec![0; strides.len()];
    for ax in (0..strides.len()).rev() {
        let s = strides[ax];
        pos[ax] = linear / s;
        linear %= s;
    }
    pos
}

/// Bound our pixel and mask buffers even if the physical tile is enormous.
fn bounded_cursor_shape(tile: Vec<usize>, shape: &[usize], limit: usize) -> Vec<usize> {
    let mut remaining = limit;
    tile.into_iter()
        .zip(shape)
        .map(|(tile, &length)| {
            let extent = tile.min(length).min(remaining).max(1);
            remaining = (remaining / extent).max(1);
            extent
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use casa_coordinates::CoordinateSystem;
    use casa_core::{ArrayValue, Value};
    use casa_tables::{Table, TableOptions};

    use super::{PagedImage, bounded_cursor_shape, extrema};

    #[test]
    fn mapped_image_extrema_keep_the_first_spectral_axis_and_casa_order() {
        let source = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../casacore/casa-images/tests/data/casa-6.7.6/axis_maps");
        let scratch = tempfile::tempdir().unwrap();
        for (name, expected) in [
            ("swapped.image", "-22.55.03.860 04:35:00.961 Q 1.419e+09Hz"),
            (
                "interleaved.image",
                "04:35:00.961 Q -22.55.03.860 1.419e+09Hz",
            ),
        ] {
            let table = Table::open(TableOptions::new(source.join(name))).unwrap();
            let Some(Value::Record(record)) = table.keywords().get("coords") else {
                panic!("{name}: no coordinate record");
            };
            let ArrayValue::Float32(data) = table.row_accessor().array_cell(0, "map").unwrap()
            else {
                panic!("{name}: expected float pixels");
            };
            let coordinates = CoordinateSystem::from_mapped_record(record).unwrap();
            let path = scratch.path().join(name);
            let mut image =
                PagedImage::<f32>::create(data.shape().to_vec(), coordinates, path).unwrap();
            image.put_slice(data, &vec![0; data.ndim()]).unwrap();
            assert_eq!(image.first_spectral_pixel_axis().unwrap(), Some(3));
            for parallel in [false, true] {
                assert_eq!(
                    extrema(&image, parallel).unwrap().unwrap().max_world,
                    expected,
                    "{name}, parallel={parallel}"
                );
            }
        }
    }

    #[test]
    fn extrema_follow_the_first_unmasked_pixel_and_fortran_tie_order() {
        use casa_coordinates::defaults::coordinate_system_for_shape;
        use ndarray::{ArrayD, IxDyn, ShapeBuilder};

        let dir = tempfile::tempdir().unwrap();
        let shape = [257, 64];
        let coords = coordinate_system_for_shape(&shape, true);
        let mut image =
            PagedImage::<f32>::create(shape.to_vec(), coords, dir.path().join("masked.im"))
                .unwrap();
        let mut data = ArrayD::zeros(IxDyn(&shape).f());
        data[[0, 0]] = f32::NAN;
        data[[256, 0]] = -4.;
        data[[0, 1]] = -4.;
        data[[256, 62]] = 7.;
        data[[256, 63]] = 7.;
        data[[255, 63]] = 20.;
        image.put_slice(&data, &[0, 0]).unwrap();
        image.make_mask("valid", true, true).unwrap();
        let mut valid = ArrayD::from_elem(IxDyn(&shape).f(), true);
        valid[[255, 63]] = false;
        for leading_nan in [true, false] {
            valid[[0, 0]] = leading_nan;
            image.put_mask("valid", &valid).unwrap();
            for parallel in [false, true] {
                let got = extrema(&image, parallel).unwrap().unwrap();
                if leading_nan {
                    assert!(got.min.is_nan() && got.max.is_nan());
                    assert_eq!(got.min_position, [0, 0]);
                    assert_eq!(got.max_position, [0, 0]);
                } else {
                    assert_eq!((got.min, got.max), (-4., 7.));
                    assert_eq!(got.min_position, [256, 0]);
                    assert_eq!(got.max_position, [256, 62]);
                    assert_eq!(got.min_world, "127 -32");
                    assert_eq!(got.max_world, "127 30");
                }
            }
        }
        valid.fill(false);
        image.put_mask("valid", &valid).unwrap();
        for parallel in [false, true] {
            assert!(extrema(&image, parallel).unwrap().is_none());
        }
    }

    #[test]
    fn extrema_pixel_and_mask_buffers_are_bounded_even_for_large_tiles() {
        for (tile, shape) in [
            (vec![16_384, 16_384], vec![16_384, 16_384]),
            (vec![64, 128, 4, 512], vec![64, 128, 4, 512]),
            (vec![256, 256], vec![64, 32]),
        ] {
            let cursor = bounded_cursor_shape(tile, &shape, 1_048_576);
            assert!(cursor.iter().product::<usize>() <= 1_048_576);
            assert!(
                cursor
                    .iter()
                    .zip(shape)
                    .all(|(&n, length)| n > 0 && n <= length)
            );
        }
    }
}
