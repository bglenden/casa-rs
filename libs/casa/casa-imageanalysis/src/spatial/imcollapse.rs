// SPDX-License-Identifier: LGPL-3.0-or-later
//! Image axis reduction task (`imcollapse`).

use std::path::{Path, PathBuf};

use casa_images::ImageError;

use crate::tool::AttachedImage;
use crate::tool::ops_transform::{CollapseAxes, CollapseRequest, collapse_image};

use super::common::{TaskRegion, append_task_history, tool_error};

/// Axes specification accepted by `imcollapse`.
#[derive(Debug, Clone, Default)]
pub enum ImcollapseAxes {
    /// Omitted or empty axes list (errors matching CASA).
    #[default]
    Missing,
    /// Numeric pixel axis indices.
    Numbers(Vec<i64>),
    /// Axis world names or prefixes (e.g. `"spectral"`, `"ra"`).
    Names(Vec<String>),
}

/// Parameters for the CASA `imcollapse` task.
#[derive(Debug, Clone, Default)]
pub struct ImcollapseRequest {
    /// Input image path.
    pub imagename: PathBuf,
    /// Reduction function (`"mean"`, `"sum"`, `"flux"`, `"max"`, `"min"`, `"median"`, ...).
    pub function: String,
    /// Pixel axis indices or names to collapse.
    pub axes: ImcollapseAxes,
    /// Output collapsed image path (`""` produces error if `wantreturn == false` or temporary image).
    pub outfile: String,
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
    /// Overwrite existing `outfile`.
    pub overwrite: bool,
    /// Stretch compatible mask axes.
    pub stretch: bool,
    /// Return a handle/success status (matches CASA's `wantreturn` flag; always returns bool for task).
    pub wantreturn: bool,
}

/// Collapse an image along one or more axes (`imcollapse`).
///
/// # Errors
/// Returns an error if inputs are invalid, the axes are unsupported, or image I/O fails.
pub fn imcollapse(request: &ImcollapseRequest) -> Result<bool, ImageError> {
    if request.imagename.as_os_str().is_empty() {
        return Err(ImageError::CasaSelection(
            "imagename must be specified".into(),
        ));
    }
    let attached = AttachedImage::open(&request.imagename).map_err(tool_error)?;
    let axes = match &request.axes {
        ImcollapseAxes::Missing => CollapseAxes::Missing,
        ImcollapseAxes::Numbers(nums) if nums.is_empty() => CollapseAxes::Missing,
        ImcollapseAxes::Numbers(nums) => CollapseAxes::Numbers(nums.clone()),
        ImcollapseAxes::Names(names) if names.is_empty() => CollapseAxes::Missing,
        ImcollapseAxes::Names(names) => CollapseAxes::Names(names.clone()),
    };
    let collapse_req = CollapseRequest {
        function: &request.function,
        axes,
        outfile: &request.outfile,
        region: request.region.as_subimage_region(),
        spatial: &request.box_selection,
        chans: &request.chans,
        stokes: &request.stokes,
        mask: &request.mask,
        overwrite: request.overwrite,
        stretch: request.stretch,
        history_command: None,
    };
    let out = collapse_image(&attached, &collapse_req, &|_| false).map_err(tool_error)?;
    drop(out);
    drop(attached);

    if !request.outfile.trim().is_empty() {
        let call = format!(
            "imcollapse(imagename={:?}, function={:?}, outfile={:?}, box={:?}, chans={:?}, stokes={:?})",
            request.imagename.display().to_string(),
            request.function,
            request.outfile,
            request.box_selection,
            request.chans,
            request.stokes,
        );
        append_task_history(Path::new(request.outfile.trim()), "imcollapse", &call)?;
    }
    Ok(true)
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
    fn imcollapse_reduces_spectral_axis_and_writes_history() {
        let dir = tempfile::tempdir().unwrap();
        let im_path = dir.path().join("in.im");
        let out_path = dir.path().join("out.im");
        let mut coords = CoordinateSystem::new();
        coords.add_coordinate(DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::new(ProjectionType::SIN),
            [0.0, 0.0],
            [-1e-4, 1e-4],
            [2.0, 2.0],
        ));
        coords.add_coordinate(SpectralCoordinate::new(
            FrequencyRef::LSRK,
            1.42e9,
            1e6,
            0.0,
            1.42e9,
        ));
        let mut img = PagedImage::<f32>::create(vec![4, 4, 4], coords, &im_path).unwrap();
        let data = ArrayD::from_shape_fn(IxDyn(&[4, 4, 4]).f(), |idx| (idx[2] + 1) as f32);
        img.put_slice(&data, &[0, 0, 0]).unwrap();
        img.save().unwrap();

        let ok = imcollapse(&ImcollapseRequest {
            imagename: im_path,
            function: "mean".into(),
            axes: ImcollapseAxes::Numbers(vec![2]),
            outfile: out_path.to_string_lossy().into_owned(),
            overwrite: true,
            ..Default::default()
        })
        .unwrap();
        assert!(ok);
        let collapsed = PagedImage::<f32>::open(&out_path).unwrap().get().unwrap();
        assert_eq!(collapsed.shape(), &[4, 4, 1]);
        assert!((collapsed[[0, 0, 0]] - 2.5).abs() < 1e-6);
        let hist = casa_images::image_history_entries(&out_path).unwrap();
        assert!(hist[hist.len() - 2].message.contains("version"));
        assert!(hist[hist.len() - 1].message.contains("imcollapse"));
    }
}
