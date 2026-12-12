// SPDX-License-Identifier: LGPL-3.0-or-later
//! Image integer-factor rebinning task (`imrebin`).

use std::path::{Path, PathBuf};

use casa_images::ImageError;

use crate::analysis::imsubimage::ImageRebinOptions;
use crate::tool::AttachedImage;
use crate::tool::ops_spatial::rebin_image;

use super::common::{TaskRegion, append_task_history, nonempty, resolve_bcs_region, tool_error};

/// Parameters for the CASA `imrebin` task.
#[derive(Debug, Clone, Default)]
pub struct ImrebinRequest {
    /// Input image path.
    pub imagename: PathBuf,
    /// Output rebinned image path.
    pub outfile: String,
    /// Rebinning integer factor per axis.
    pub factor: Vec<i64>,
    /// Optional region specification.
    pub region: TaskRegion,
    /// Rectangular pixel box string.
    pub box_selection: String,
    /// Channel range string.
    pub chans: String,
    /// Stokes selection string.
    pub stokes: String,
    /// LEL mask expression.
    pub mask: String,
    /// Drop degenerate axes.
    pub dropdeg: bool,
    /// Overwrite existing `outfile`.
    pub overwrite: bool,
    /// Stretch compatible mask axes.
    pub stretch: bool,
    /// Crop excess pixels outside full bins at axis ends.
    pub crop: bool,
}

/// Rebin an image by integer factors along axes (`imrebin`).
///
/// # Errors
/// Returns an error if `outfile` is empty, factors/selection are invalid, or image I/O fails.
pub fn imrebin(request: &ImrebinRequest) -> Result<(), ImageError> {
    if request.imagename.as_os_str().is_empty() {
        return Err(ImageError::CasaSelection(
            "imagename must be specified".into(),
        ));
    }
    let outfile = request.outfile.trim();
    if outfile.is_empty() {
        return Err(ImageError::CasaSelection(
            "outfile must be specified.".into(),
        ));
    }

    let attached = AttachedImage::open(&request.imagename).map_err(tool_error)?;
    let factors = request
        .factor
        .iter()
        .map(|&n| {
            usize::try_from(n)
                .map_err(|_| ImageError::CasaSelection("All factors must be positive".into()))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let reg = if let TaskRegion::Record(rec) = &request.region
        && request.box_selection.trim().is_empty()
        && request.chans.trim().is_empty()
        && request.stokes.trim().is_empty()
    {
        super::common::ResolvedRegion::Record(rec.clone())
    } else {
        resolve_bcs_region(
            &attached,
            &request.box_selection,
            &request.chans,
            &request.stokes,
            "a",
            &request.region,
        )?
    };
    let options = ImageRebinOptions {
        factors: &factors,
        region: reg.as_subimage_region(),
        mask: nonempty(&request.mask),
        stretch: request.stretch,
        dropdeg: request.dropdeg,
        crop: request.crop,
    };
    let out = rebin_image(
        &attached,
        outfile,
        request.overwrite,
        options,
        None,
        &|_| false,
    )
    .map_err(tool_error)?;
    drop(out);
    drop(attached);

    let call = format!(
        "imrebin(imagename={:?}, outfile={:?}, factor={:?}, region={}, box={:?}, chans={:?}, stokes={:?}, dropdeg={}, crop={})",
        request.imagename.display().to_string(),
        outfile,
        request.factor,
        request.region.history_repr(),
        request.box_selection,
        request.chans,
        request.stokes,
        request.dropdeg,
        request.crop,
    );
    append_task_history(Path::new(outfile), "imrebin", &call)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use casa_coordinates::{CoordinateSystem, DirectionCoordinate, Projection, ProjectionType};
    use casa_core::measures::direction::DirectionRef;
    use casa_images::PagedImage;
    use ndarray::{ArrayD, IxDyn, ShapeBuilder};

    #[test]
    fn imrebin_averages_blocks_and_writes_history() {
        let dir = tempfile::tempdir().unwrap();
        let im_path = dir.path().join("in.im");
        let out_path = dir.path().join("rebin.im");
        let mut coords = CoordinateSystem::new();
        coords.add_coordinate(DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::new(ProjectionType::SIN),
            [0.0, 0.0],
            [-1e-4, 1e-4],
            [2.0, 2.0],
        ));
        let mut img = PagedImage::<f32>::create(vec![4, 4], coords, &im_path).unwrap();
        let data = ArrayD::from_elem(IxDyn(&[4, 4]).f(), 3.0_f32);
        img.put_slice(&data, &[0, 0]).unwrap();
        img.save().unwrap();

        imrebin(&ImrebinRequest {
            imagename: im_path,
            outfile: out_path.to_string_lossy().into_owned(),
            factor: vec![2, 2],
            overwrite: true,
            ..Default::default()
        })
        .unwrap();
        let rebinned = PagedImage::<f32>::open(&out_path).unwrap().get().unwrap();
        assert_eq!(rebinned.shape(), &[2, 2]);
        assert!((rebinned[[0, 0]] - 3.0).abs() < 1e-6);
    }
}
