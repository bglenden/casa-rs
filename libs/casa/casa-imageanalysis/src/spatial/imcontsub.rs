// SPDX-License-Identifier: LGPL-3.0-or-later
//! Polynomial spectral continuum subtraction task (`imcontsub`).

use std::path::{Path, PathBuf};

use casa_images::ImageError;

use crate::tool::AttachedImage;
use crate::tool::ops_transform::continuum_sub;

use super::common::{
    TaskRegion, append_task_history, resolve_bcs_region, selected_channel_indices, tool_error,
};

/// Parameters for the CASA `imcontsub` task.
#[derive(Debug, Clone, Default)]
pub struct ImcontsubRequest {
    /// Input spectral image cube path.
    pub imagename: PathBuf,
    /// Output continuum-subtracted spectral line cube (`""` omits saving to disk).
    pub linefile: String,
    /// Output fitted continuum cube (`""` omits saving to disk).
    pub contfile: String,
    /// Polynomial fit degree (`>= 0`).
    pub fitorder: i64,
    /// Optional region specification.
    pub region: TaskRegion,
    /// Rectangular pixel box string.
    pub box_selection: String,
    /// Channels used to fit the continuum (not cropped from the output).
    pub chans: String,
    /// Stokes selection string.
    pub stokes: String,
}

/// Subtract polynomial spectral continuum from an image cube (`imcontsub`).
///
/// # Errors
/// Returns an error if `linefile`/`contfile` already exist, inputs are invalid,
/// or continuum fitting fails.
pub fn imcontsub(request: &ImcontsubRequest) -> Result<(), ImageError> {
    if request.imagename.as_os_str().is_empty() {
        return Err(ImageError::CasaSelection(
            "imagename must be specified".into(),
        ));
    }
    let linefile = request.linefile.trim();
    let contfile = request.contfile.trim();
    if !linefile.is_empty() && Path::new(linefile).exists() {
        return Err(ImageError::CasaSelection(format!(
            "Error: file {linefile} already exists, please delete before continuing."
        )));
    }
    if !contfile.is_empty() && Path::new(contfile).exists() {
        return Err(ImageError::CasaSelection(format!(
            "Error: Unable to continue file {contfile} already exists, please delete before continuing."
        )));
    }

    let attached = AttachedImage::open(&request.imagename).map_err(tool_error)?;
    // Match task_imcontsub.py: region selects output subset without `chans`,
    // while `chans` selects line-free channels for the polynomial fit.
    let reg = resolve_bcs_region(
        &attached,
        &request.box_selection,
        "",
        &request.stokes,
        "f",
        &request.region,
    )?;
    let channels = selected_channel_indices(&attached, &request.chans)?;
    let out = continuum_sub(
        &attached,
        linefile,
        contfile,
        reg.as_subimage_region(),
        &channels,
        request.fitorder,
        false,
        None,
        &|_| false,
    )
    .map_err(tool_error)?;
    drop(out);
    drop(attached);

    let call = format!(
        "imcontsub(imagename={:?}, linefile={:?}, contfile={:?}, fitorder={}, region={}, box={:?}, chans={:?}, stokes={:?})",
        request.imagename.display().to_string(),
        linefile,
        contfile,
        request.fitorder,
        request.region.history_repr(),
        request.box_selection,
        request.chans,
        request.stokes,
    );
    for out_path in [linefile, contfile] {
        if !out_path.is_empty() {
            append_task_history(Path::new(out_path), "imcontsub", &call)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use casa_coordinates::{
        CoordinateSystem, DirectionCoordinate, Projection, ProjectionType, SpectralCoordinate,
    };
    use casa_core::measures::direction::DirectionRef;
    use casa_core::measures::frequency::FrequencyRef;
    use casa_images::PagedImage;
    use ndarray::{ArrayD, IxDyn, ShapeBuilder};

    #[test]
    fn imcontsub_separates_linear_continuum_from_line() {
        let dir = tempfile::tempdir().unwrap();
        let im_path = dir.path().join("in.im");
        let line_path = dir.path().join("line.im");
        let cont_path = dir.path().join("cont.im");
        let mut coords = CoordinateSystem::new();
        coords.add_coordinate(DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::new(ProjectionType::SIN),
            [0.0, 0.0],
            [-1e-4, 1e-4],
            [1.0, 1.0],
        ));
        coords.add_coordinate(SpectralCoordinate::new(
            FrequencyRef::LSRK,
            1.42e9,
            1e6,
            0.0,
            1.42e9,
        ));
        let mut img = PagedImage::<f32>::create(vec![2, 2, 10], coords, &im_path).unwrap();
        let data = ArrayD::from_shape_fn(IxDyn(&[2, 2, 10]).f(), |idx| {
            let c = idx[2];
            1.0 + 0.5 * c as f32 + if (4..=5).contains(&c) { 8.0 } else { 0.0 }
        });
        img.put_slice(&data, &[0, 0, 0]).unwrap();
        img.save().unwrap();

        imcontsub(&ImcontsubRequest {
            imagename: im_path,
            linefile: line_path.to_string_lossy().into_owned(),
            contfile: cont_path.to_string_lossy().into_owned(),
            fitorder: 1,
            chans: "0~3;6~9".into(),
            ..Default::default()
        })
        .unwrap();

        let line = PagedImage::<f32>::open(&line_path).unwrap().get().unwrap();
        assert!((line[[0, 0, 0]]).abs() < 1e-4);
        assert!((line[[0, 0, 4]] - 8.0).abs() < 1e-4);
        let cont = PagedImage::<f32>::open(&cont_path).unwrap().get().unwrap();
        assert!((cont[[0, 0, 4]] - 3.0).abs() < 1e-4);
    }
}
