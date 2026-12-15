// SPDX-License-Identifier: LGPL-3.0-or-later
//! Modular operations on saved synthesis products. Each operation holds
//! locks on its inputs and outputs. Scratch is a constant number of channel
//! planes plus one plane per Taylor term, O(channels) frequencies and
//! weights, and the image tile caches. No visibility data is loaded.

use crate::restart::product_path;
use casa_coordinates::{CoordinateModel, CoordinateType};
use casa_images::{AnyPagedImage, ImageError, LockType, PagedImage};
use casa_imaging_products::normalize_moment;
use ndarray::ArrayD;
use std::path::Path;

type Image = PagedImage<f32>;
pub(crate) fn invalid(reason: impl ToString) -> ImageError {
    ImageError::InvalidMetadata(reason.to_string())
}

pub(crate) fn open_product(base: &Path, member: &str, write: bool) -> Result<Image, ImageError> {
    open_path(&product_path(base, member), write)
}

pub(crate) fn open_path(path: &Path, write: bool) -> Result<Image, ImageError> {
    let AnyPagedImage::Float32(mut image) = AnyPagedImage::open_with_lock(path, 1)? else {
        return Err(invalid(format!(
            "Expected a Float image in {}",
            path.display()
        )));
    };
    if write && !image.lock(LockType::Write, 1)? {
        return Err(ImageError::Io(format!(
            "Image is locked: {}",
            path.display()
        )));
    }
    Ok(image)
}

pub(crate) fn dimensions(image: &Image) -> Result<[usize; 3], ImageError> {
    let &[nx, ny, 1, nchan] = image.shape() else {
        return Err(invalid("Expected a single-polarization cube (#2752)"));
    };
    let coords = image.coordinates();
    if nx == 0
        || ny == 0
        || nchan == 0
        || coords.pixel_axis_type(0) != Some(CoordinateType::Direction)
        || coords.pixel_axis_type(1) != Some(CoordinateType::Direction)
        || coords.pixel_axis_type(2) != Some(CoordinateType::Stokes)
        || coords.pixel_axis_type(3) != Some(CoordinateType::Spectral)
    {
        return Err(invalid(
            "Expected nonempty direction, Stokes and frequency axes (#2752)",
        ));
    }
    Ok([nx, ny, nchan])
}

pub(crate) fn check(image: &Image, expected: [usize; 3]) -> Result<(), ImageError> {
    if dimensions(image)? != expected {
        return Err(invalid("Cube and Taylor image dimensions disagree"));
    }
    Ok(())
}

pub(crate) fn plane(image: &Image, chan: usize) -> Result<ArrayD<f32>, ImageError> {
    let [nx, ny, _] = dimensions(image)?;
    image.get_slice(&[0, 0, 0, chan], &[nx, ny, 1, 1])
}

pub(crate) fn valid_pixels(
    image: &Image,
    chan: usize,
    values: &ArrayD<f32>,
) -> Result<ArrayD<f32>, ImageError> {
    let mut selected = values.clone();
    if let Some(mask) = image.get_mask_slice(&[0, 0, 0, chan], values.shape(), &[1; 4])? {
        selected.zip_mut_with(&mask, |v, &valid| {
            if !valid {
                *v = 0.;
            }
        });
    }
    Ok(selected)
}

// A sum-of-weights image has only one spatial pixel, but it carries
// the store's sky coordinates. A PSF can have its own phase center.
pub(crate) fn check_coordinates(a: &Image, b: &Image) -> Result<(), ImageError> {
    if a.coordinates().to_record() != b.coordinates().to_record() {
        return Err(invalid(
            "Synthesis product coordinate systems disagree (#2752, #2756)",
        ));
    }
    Ok(())
}

fn offsets(image: &Image, reference: f64) -> Result<Vec<f64>, ImageError> {
    if !reference.is_finite() || reference <= 0. {
        return Err(invalid("Expected a positive reference frequency"));
    }
    let coords = image.coordinates();
    let axis = coords
        .find_coordinate(CoordinateType::Spectral)
        .ok_or_else(|| invalid("Missing spectral coordinate"))?;
    let CoordinateModel::Spectral(spectrum) = coords.coordinate(axis) else {
        return Err(invalid("Invalid spectrum"));
    };
    (0..dimensions(image)?[2])
        .map(|c| {
            let frequency = spectrum.world_frequency_hz(c as f64).map_err(invalid)?;
            Ok((frequency - reference) / reference)
        })
        .collect()
}

fn terms(
    base: &Path,
    kind: &str,
    count: i32,
    shape: [usize; 3],
    write: bool,
) -> Result<Vec<Image>, ImageError> {
    if count < 1 {
        return Err(invalid("Expected at least one Taylor term"));
    }
    let mut terms = vec![];
    for i in 0..count {
        let image = open_product(base, &format!("{kind}.tt{i}"), write)?;
        check(&image, shape)?;
        terms.push(image);
    }
    Ok(terms)
}

pub(crate) fn add_term(value: f32, term: f32, factor: f64) -> f32 {
    (f64::from(value) + factor * f64::from(term)) as f32
}

pub(crate) fn apply_beam(model: f32, channel: f32, mean: f32) -> f32 {
    model * channel / mean
}

/// Expand the model coefficients into the existing model cube.
pub fn expand(cube: &Path, mt: &Path, count: i32, reference: f64) -> Result<(), ImageError> {
    let mut model = open_product(cube, "model", true)?;
    let [nx, ny, _] = dimensions(&model)?;
    let coeffs = terms(mt, "model", count, [nx, ny, 1], false)?;
    let coeffs = coeffs
        .iter()
        .map(|img| plane(img, 0))
        .collect::<Result<Vec<_>, _>>()?;
    let mut out = coeffs[0].clone();
    let frequencies = if product_path(cube, "sumwt").exists() {
        let weights = open_product(cube, "sumwt", false)?;
        check_coordinates(&weights, &model)?;
        if dimensions(&weights)?[2] != dimensions(&model)?[2] {
            return Err(invalid("Weight channel count mismatch"));
        }
        offsets(&weights, reference)?
    } else {
        offsets(&model, reference)?
    };
    for write in [false, true] {
        for (channel, &x) in frequencies.iter().enumerate() {
            out.assign(&coeffs[0]);
            for (i, term) in coeffs.iter().enumerate().skip(1) {
                let factor = x.powi(i as i32);
                out.zip_mut_with(term, |v, t| *v = add_term(*v, *t, factor));
            }
            finite(&out)?;
            if write {
                model.put_slice(&out, &[0, 0, 0, channel])?;
            }
        }
    }
    model.save()
}

/// Apply the channel-to-mean primary beam ratio to the model, or remove
/// it from the residual. CASA skips channels with a completely blank PB.
pub fn adjust_beam(cube: &Path, mt: &Path, limit: f32, apply: bool) -> Result<(), ImageError> {
    if !limit.is_finite() {
        return Err(invalid("Nonfinite beam limit"));
    }
    let mut data = open_product(cube, if apply { "model" } else { "residual" }, true)?;
    let pb = open_product(cube, "pb", false)?;
    let mean = open_product(mt, "pb.tt0", false)?;
    let [nx, ny, n] = dimensions(&data)?;
    check(&pb, [nx, ny, n])?;
    check_coordinates(&data, &pb)?;
    if product_path(cube, "sumwt").exists() {
        check_coordinates(&data, &open_product(cube, "sumwt", false)?)?;
    }
    check(&mean, [nx, ny, 1])?;
    let mean_pixels = plane(&mean, 0)?;
    if apply
        && !valid_pixels(&mean, 0, &mean_pixels)?
            .iter()
            .any(|&v| v > 0.)
    {
        return Ok(());
    }
    // One preflight pass prevents a bad denominator in the final
    // channel from leaving the earlier channels partially updated.
    for write in [false, true] {
        for c in 0..n {
            let beam = plane(&pb, c)?;
            if !valid_pixels(&pb, c, &beam)?.iter().any(|&v| v > 0.) {
                continue;
            }
            let mut pixels = plane(&data, c)?;
            ndarray::Zip::from(&mut pixels)
                .and(&beam)
                .and(&mean_pixels)
                .for_each(|v, &b, &m| {
                    *v = if !apply {
                        casa_imaging_products::adjust_residual_pixel(*v, m, b, limit)
                    } else if b > limit {
                        apply_beam(*v, b, m)
                    } else {
                        0.
                    };
                });
            finite(&pixels)?;
            if write {
                data.put_slice(&pixels, &[0, 0, 0, c])?;
            }
        }
    }
    data.save()
}

/// Reduce a saved PSF (0), residual (1), primary beam (2) or weight (3)
/// cube into pre-existing Taylor images using the cube's sum of weights.
pub fn reduce(
    cube: &Path,
    mt: &Path,
    count: i32,
    reference: f64,
    kind: i32,
    limit: f32,
) -> Result<(), ImageError> {
    if count < 1 {
        return Err(invalid("Expected a positive Taylor term count"));
    }
    let moments = count
        .checked_mul(2)
        .ok_or_else(|| invalid("Too many Taylor terms"))?
        - 1;
    let (name, nterms) = match kind {
        0 => ("psf", moments),
        1 => ("residual", count),
        2 => ("pb", 1),
        3 => ("sumwt", moments),
        _ => return Err(invalid("Expected imtype 0 through 3")),
    };
    let input = open_product(cube, name, false)?;
    let [nx, ny, n] = dimensions(&input)?;
    if !limit.is_finite() {
        return Err(invalid("Nonfinite beam limit"));
    }
    if kind != 0 && product_path(cube, "psf").exists() {
        let shape = dimensions(&open_product(cube, "psf", false)?)?;
        if shape[2] != n || (kind != 3 && shape != [nx, ny, n]) {
            return Err(invalid("PSF cube shape mismatch"));
        }
    }
    let weight_image = if kind == 3 {
        None
    } else {
        Some(open_product(cube, "sumwt", false)?)
    };
    let weights = weight_image.as_ref().unwrap_or(&input);
    if dimensions(weights)?[2] != n {
        return Err(invalid("Weight channel count mismatch"));
    }
    if matches!(kind, 1 | 2) {
        check_coordinates(weights, &input)?;
    }
    let freq = offsets(weights, reference)?;
    let mut total = 0.;
    let mut w = vec![];
    for c in 0..n {
        let values = plane(weights, c)?;
        total += valid_pixels(weights, c, &values)?.sum();
        w.push(values[[0, 0, 0, 0]]);
    }
    if !total.is_finite() || total <= 0. {
        return Err(invalid("Expected positive total weight"));
    }
    let beams = if kind < 2 {
        let pb = open_product(cube, "pb", false)?;
        check(&pb, [nx, ny, n])?;
        check_coordinates(weights, &pb)?;
        let common = open_product(mt, "pb.tt0", false)?;
        check(&common, [nx, ny, 1])?;
        let mean = plane(&common, 0)?;
        if !valid_pixels(&common, 0, &mean)?.iter().any(|&v| v > 0.) {
            return Err(invalid("Compute the mean primary beam first"));
        }
        Some((pb, mean))
    } else {
        None
    };
    let mut outputs = terms(mt, name, nterms, [nx, ny, 1], true)?;
    let mut sums = vec![ArrayD::<f32>::zeros(ndarray::IxDyn(&[nx, ny, 1, 1])); outputs.len()];
    for c in 0..n {
        let mut pixels = plane(&input, c)?;
        if let Some((pb, _)) = &beams {
            pixels *= &plane(pb, c)?;
        }
        for (i, sum) in sums.iter_mut().enumerate() {
            let factor = freq[c].powi(i as i32) * f64::from(w[c]);
            sum.zip_mut_with(&pixels, |v, t| *v = add_term(*v, *t, factor));
        }
    }
    for sum in &mut sums {
        if let Some((_, mean)) = &beams {
            sum.zip_mut_with(mean, |v, &m| *v = normalize_moment(*v, total, m, limit));
        } else {
            sum.mapv_inplace(|v| v / total);
        }
        finite(sum)?;
    }
    for (output, sum) in outputs.iter_mut().zip(&sums) {
        if kind == 2 {
            output.update_generated_mask(&sum.mapv(|v| v > limit.abs()))?;
        }
        output.put_slice(sum, &[0; 4])?;
        output.save()?;
    }
    Ok(())
}

pub(crate) fn finite(data: &ArrayD<f32>) -> Result<(), ImageError> {
    if data.iter().any(|x| !x.is_finite()) {
        return Err(invalid("Nonfinite synthesis image result"));
    }
    Ok(())
}

/// Fill a new product before publishing it, or lock and update an existing
/// product only after checking that its grid still matches the source.
pub(crate) fn write_product(
    base: &Path,
    name: &str,
    source: &Image,
    pixels: &ArrayD<f32>,
    units: &str,
    beam: Option<&casa_images::StoredGaussianBeam>,
    mask: Option<&ArrayD<bool>>,
) -> Result<(), ImageError> {
    finite(pixels)?;
    let output = product_path(base, name);
    let fill = |mut dest: Image| -> Result<(), ImageError> {
        check(&dest, dimensions(source)?)?;
        check_coordinates(&dest, source)?;
        if let Some(b) = beam {
            dest.image_info()?;
            if b.is_null() {
                return Err(invalid("Null restoring beam"));
            }
            casa_images::GaussianBeam::from_record(&b.to_record())?;
        }
        let current = dest.default_mask_name();
        if (name == "image" && product_path(base, "pb").exists())
            || matches!(name, "alpha" | "alpha.error" | "image.tt0" | "image.tt1")
        {
            if let Some(m) = mask {
                dest.update_generated_mask(m)?;
            } else if current.as_deref() == Some("mask0") {
                dest.unset_default_mask()?;
            }
        } else if name.ends_with(".pbcor")
            && current.is_none()
            && let Some(m) = mask
        {
            dest.update_generated_mask(m)?;
        }
        if !units.is_empty() {
            dest.set_units(units)?;
        }
        if let Some(b) = beam {
            dest.set_stored_restoring_beam(b)?;
        }
        dest.put_slice(pixels, &[0; 4])?;
        dest.save()
    };
    if output.exists() {
        return fill(open_product(base, name, true)?);
    }
    let parent = output
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let staging = tempfile::Builder::new()
        .prefix(".synthesis-")
        .tempdir_in(parent)
        .map_err(invalid)?;
    let path = staging.path().join("image");
    PagedImage::<f32>::create(source.shape().to_vec(), source.coordinates().clone(), &path)?;
    fill(open_path(&path, true)?)?;
    casa_images::ImageReplacementLock::default()
        .publish_directory(&path, &output)
        .map_err(invalid)
}
