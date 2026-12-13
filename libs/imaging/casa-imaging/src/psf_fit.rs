// SPDX-License-Identifier: LGPL-3.0-or-later
//! Refit the restoring beam of a saved synthesis PSF.

use crate::{compile::domains::direction_model_spec, restart::product_path};
use casa_coordinates::CoordinateType;
use casa_core::quanta::Quantity;
use casa_images::{AnyPagedImage, ImageError, StoredGaussianBeam};
use casa_imaging_products::fit_restoring_beam;
use std::path::Path;

/// Refit the single continuum PSF or the zeroth Taylor PSF. CASA stores
/// the fitted parameters as single-precision arcseconds and degrees.
/// Memory is one PSF plane and the shared fitter's workspace.
pub fn refit_psf(prefix: &Path, terms: i32, cutoff: f32) -> Result<bool, ImageError> {
    if !(cutoff > 0. && cutoff < 1.) {
        return Ok(false);
    }
    let path = product_path(prefix, if terms > 1 { "psf.tt0" } else { "psf" });
    let AnyPagedImage::Float32(mut image) = AnyPagedImage::open_with_lock(path, 1)? else {
        return Err(ImageError::InvalidMetadata("Expected a Float PSF".into()));
    };
    if !image.lock(casa_images::LockType::Write, 1)? {
        return Err(ImageError::Io("PSF is locked for editing".into()));
    }
    let &[nx, ny, 1, 1] = image.shape() else {
        return Err(ImageError::InvalidMetadata(
            "Only continuum PSF fits are supported (#2752)".into(),
        ));
    };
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
    let plane = image.get_slice(&[0; 4], &[nx, ny, 1, 1])?;
    let pixels = plane.as_standard_layout();
    let fit = fit_restoring_beam(
        pixels.as_slice().expect("standard layout"),
        [nx, ny],
        direction.increment_rad(),
        cutoff,
    )
    .map_err(|e| ImageError::InvalidMetadata(e.to_string()))?;
    let arcsec = |rad: f64| {
        Quantity::new(f64::from((rad.to_degrees() * 3600.0) as f32), "arcsec")
            .expect("angular unit")
    };
    let beam = StoredGaussianBeam::new(
        arcsec(fit.major_fwhm_rad()),
        arcsec(fit.minor_fwhm_rad()),
        Quantity::new(
            f64::from(fit.position_angle_rad().to_degrees() as f32),
            "deg",
        )
        .expect("angular unit"),
    )?;
    image.set_stored_restoring_beam(&beam)?;
    image.save()?;
    Ok(true)
}
