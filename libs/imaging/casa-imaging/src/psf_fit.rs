// SPDX-License-Identifier: LGPL-3.0-or-later
//! Refit the restoring beam of a saved synthesis PSF.

use crate::{compile::domains::direction_model_spec, synthesis_store::open_product};
use casa_coordinates::CoordinateType;
use casa_core::quanta::Quantity;
use casa_images::{ImageError, StoredGaussianBeam};
use casa_imaging_products::fit_restoring_beam;
use std::path::Path;

/// Refit the single continuum PSF or the zeroth Taylor PSF. CASA stores
/// the fitted parameters as single-precision arcseconds and degrees.
/// Memory is one PSF plane and the shared fitter's workspace.
pub fn refit_psf(prefix: &Path, terms: i32, cutoff: f32) -> Result<bool, ImageError> {
    if !(cutoff > 0. && cutoff < 1.) {
        return Ok(false);
    }
    let mut image = open_product(prefix, if terms > 1 { "psf.tt0" } else { "psf" }, true)?;
    let plane = crate::synthesis_store::plane(&image, 0)?;
    let beam = fit(&image, &plane, cutoff, false)?;
    image.set_stored_restoring_beam(&beam)?;
    image.save()?;
    Ok(true)
}

type Image = casa_images::PagedImage<f32>;

pub(crate) fn ensure_beam(
    image: &mut Image,
    plane: &casa_core::ArrayD<f32>,
    cutoff: f32,
) -> Result<(), ImageError> {
    if image.stored_restoring_beam()?.is_none() {
        let beam = fit(image, plane, cutoff, true)?;
        image.set_stored_restoring_beam(&beam)?;
    }
    Ok(())
}

/// Fit and store CASA's PSF beam set across every `(chan, pol)` plane,
/// preserving an existing complete beam set (`SIImageStore::makeImageBeamSet`).
/// Blank or un-fittable planes receive the largest fitted beam, or a
/// `1e-6 arcsec` round fallback when no plane yields a fit.
///
/// Memory is one `f32` plane (plus optional mask plane) at a time and
/// `O(nchan * npol)` fitted beam structs.
pub(crate) fn ensure_beam_set(image: &mut Image, cutoff: f32) -> Result<(), ImageError> {
    let &[nx, ny, npol, nchan] = image.shape() else {
        return Err(ImageError::InvalidMetadata(
            "Expected a 4D PSF image for beam fitting".into(),
        ));
    };
    if nx == 0 || ny == 0 || npol == 0 || nchan == 0 {
        return Err(ImageError::InvalidMetadata(
            "Expected nonempty PSF dimensions".into(),
        ));
    }
    if npol == 1 && nchan == 1 {
        if image.stored_restoring_beam()?.is_some() {
            return Ok(());
        }
        let plane = image.get_slice(&[0, 0, 0, 0], &[nx, ny, 1, 1])?;
        return ensure_beam(image, &plane, cutoff);
    }
    let mut info = image.image_info()?;
    if info.beam_set.shape() == (nchan, npol) {
        return Ok(());
    }
    let increment_rad = psf_direction_increment(image)?;
    let mut fitted: Vec<Vec<Option<(StoredGaussianBeam, casa_images::GaussianBeam)>>> =
        vec![vec![None; npol]; nchan];
    let mut best: Option<(f64, StoredGaussianBeam, casa_images::GaussianBeam)> = None;
    for (chan, fitted_row) in fitted.iter_mut().enumerate() {
        for (pol, slot) in fitted_row.iter_mut().enumerate() {
            let plane = image.get_slice(&[0, 0, pol, chan], &[nx, ny, 1, 1])?;
            let valid = valid_plane_positive(image, pol, chan, &plane)?;
            if !valid {
                continue;
            }
            let pixels = plane.as_standard_layout();
            if let Ok(result) = fit_restoring_beam(
                pixels.as_slice().expect("standard layout"),
                [nx, ny],
                increment_rad,
                cutoff,
            ) {
                let stored = stored_beam_from_fit(&result)?;
                let numeric = casa_images::GaussianBeam::from_record(&stored.to_record())?;
                let area = numeric.area();
                if best.as_ref().is_none_or(|(b, _, _)| area > *b) {
                    best = Some((area, stored.clone(), numeric));
                }
                *slot = Some((stored, numeric));
            }
        }
    }
    let (default_stored, default_numeric) = match best {
        Some((_, stored, numeric)) => (stored, numeric),
        None => {
            let stored = tiny_fallback_beam()?;
            let numeric = casa_images::GaussianBeam::from_record(&stored.to_record())?;
            (stored, numeric)
        }
    };
    let mut grid = Vec::with_capacity(nchan);
    let mut stored_grid = Vec::with_capacity(nchan);
    for row in fitted {
        let mut num_row = Vec::with_capacity(npol);
        let mut st_row = Vec::with_capacity(npol);
        for cell in row {
            let (stored, numeric) =
                cell.unwrap_or_else(|| (default_stored.clone(), default_numeric));
            num_row.push(numeric);
            st_row.push(stored);
        }
        grid.push(num_row);
        stored_grid.push(st_row);
    }
    info.beam_set = casa_images::ImageBeamSet::from_grid(grid);
    let mut beam_records = casa_core::RecordValue::default();
    let mut count = 0usize;
    for pol in 0..npol {
        for chan_beams in &stored_grid {
            beam_records.upsert(
                format!("*{count}"),
                casa_core::Value::Record(chan_beams[pol].to_record()),
            );
            count += 1;
        }
    }
    image.set_image_info_with_beam_records(&info, &beam_records)
}

fn valid_plane_positive(
    image: &Image,
    pol: usize,
    chan: usize,
    plane: &casa_core::ArrayD<f32>,
) -> Result<bool, ImageError> {
    if let Some(mask) = image.get_mask_slice(&[0, 0, pol, chan], plane.shape(), &[1; 4])? {
        Ok(plane.iter().zip(mask.iter()).any(|(&v, &ok)| ok && v > 0.))
    } else {
        Ok(plane.iter().any(|&v| v > 0.))
    }
}

fn psf_direction_increment(image: &Image) -> Result<[f64; 2], ImageError> {
    let coords = image.coordinates();
    let index = coords
        .find_coordinate(CoordinateType::Direction)
        .ok_or_else(|| ImageError::InvalidMetadata("No direction axes in PSF".into()))?;
    if coords.pixel_axis_type(0) != Some(CoordinateType::Direction)
        || coords.pixel_axis_type(1) != Some(CoordinateType::Direction)
    {
        return Err(ImageError::InvalidMetadata(
            "PSF must have direction axes first (#2752)".into(),
        ));
    }
    let direction = direction_model_spec(coords.coordinate(index))
        .map_err(|e| ImageError::InvalidMetadata(e.to_string()))?;
    Ok(direction.increment_rad())
}

fn tiny_fallback_beam() -> Result<StoredGaussianBeam, ImageError> {
    let tiny = Quantity::new(1e-6, "arcsec").expect("angular unit");
    StoredGaussianBeam::new(
        tiny.clone(),
        tiny,
        Quantity::new(0., "deg").expect("angular unit"),
    )
}

fn stored_beam_from_fit(
    fit: &casa_imaging_products::RestoringBeam,
) -> Result<StoredGaussianBeam, ImageError> {
    let arcsec = |rad: f64| {
        Quantity::new(f64::from((rad.to_degrees() * 3600.0) as f32), "arcsec")
            .expect("angular unit")
    };
    StoredGaussianBeam::new(
        arcsec(fit.major_fwhm_rad()),
        arcsec(fit.minor_fwhm_rad()),
        Quantity::new(
            f64::from(fit.position_angle_rad().to_degrees() as f32),
            "deg",
        )
        .expect("angular unit"),
    )
}

fn fit(
    image: &Image,
    plane: &casa_core::ArrayD<f32>,
    cutoff: f32,
    allow_dummy: bool,
) -> Result<StoredGaussianBeam, ImageError> {
    let &[nx, ny, 1, 1] = image.shape() else {
        return Err(ImageError::InvalidMetadata(
            "Only continuum PSF fits are supported (#2752)".into(),
        ));
    };
    let increment_rad = psf_direction_increment(image)?;
    let pixels = plane.as_standard_layout();
    let fit = fit_restoring_beam(
        pixels.as_slice().expect("standard layout"),
        [nx, ny],
        increment_rad,
        cutoff,
    );
    if allow_dummy
        && (fit.is_err()
            || !crate::synthesis_store::valid_pixels(image, 0, plane)?
                .iter()
                .any(|&x| x > 0.))
    {
        return tiny_fallback_beam();
    }
    let fit = fit.map_err(|e| ImageError::InvalidMetadata(e.to_string()))?;
    stored_beam_from_fit(&fit)
}
