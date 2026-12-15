// SPDX-License-Identifier: LGPL-3.0-or-later
//! 1D spectral smoothing and optional decimation task (`specsmooth`).

use std::path::{Path, PathBuf};

use casa_images::ImageError;

use crate::analysis::imsubimage::{DecimationMethod, SmoothingKernel, SmoothingOptions};
use crate::spatial::common::{TaskRegion, nonempty, resolve_bcs_region, tool_error};
use crate::tool::AttachedImage;
use crate::tool::ops_transform::smooth_axis_with_task_history;

/// Parameters for the CASA `specsmooth` task.
#[derive(Debug, Clone)]
pub struct SpecsmoothRequest {
    /// Input image path.
    pub imagename: PathBuf,
    /// Output smoothed image path.
    pub outfile: String,
    /// Rectangular pixel box string.
    pub box_selection: String,
    /// Channel selection string.
    pub chans: String,
    /// Stokes selection string.
    pub stokes: String,
    /// Optional region specification.
    pub region: TaskRegion,
    /// LEL mask expression.
    pub mask: String,
    /// Overwrite existing `outfile`.
    pub overwrite: bool,
    /// Stretch compatible mask axes.
    pub stretch: bool,
    /// Pixel axis along which to smooth (`< 0` chooses spectral axis).
    pub axis: i64,
    /// Smoothing function (`"boxcar"` or `"hanning"`, minimal match supported).
    pub function: String,
    /// Boxcar kernel width in pixels (`function == "boxcar"`).
    pub width: i64,
    /// Decimation method (`""` retains all channels, `"copy"` or `"mean"` decimates).
    pub dmethod: String,
}

impl Default for SpecsmoothRequest {
    fn default() -> Self {
        Self {
            imagename: PathBuf::new(),
            outfile: String::new(),
            box_selection: String::new(),
            chans: String::new(),
            stokes: String::new(),
            region: TaskRegion::None,
            mask: String::new(),
            overwrite: false,
            stretch: false,
            axis: -1,
            function: "hanning".into(),
            width: 2,
            dmethod: "copy".into(),
        }
    }
}

/// Smooth an image cube along a spectral/specified axis (`specsmooth`).
///
/// # Errors
/// Returns an error if `outfile` is empty, `function`/`dmethod`/`width` are invalid,
/// or smoothing/I/O fails.
pub fn specsmooth(request: &SpecsmoothRequest) -> Result<(), ImageError> {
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
    let func_lower = request.function.trim().to_ascii_lowercase();
    let kernel = if func_lower.starts_with('b') {
        let width = usize::try_from(request.width)
            .ok()
            .filter(|&w| w > 0)
            .ok_or_else(|| ImageError::CasaSelection("Boxcar width must be positive".into()))?;
        SmoothingKernel::Boxcar(width)
    } else if func_lower.starts_with('h') {
        SmoothingKernel::Hanning
    } else {
        return Err(ImageError::CasaSelection(format!(
            "Unsupported convolution function {}",
            request.function
        )));
    };

    let dmethod_trimmed = request.dmethod.trim();
    let decimate = if dmethod_trimmed.is_empty() {
        None
    } else {
        match dmethod_trimmed
            .as_bytes()
            .first()
            .map(u8::to_ascii_lowercase)
        {
            Some(b'c') => Some(DecimationMethod::Copy),
            Some(b'm') => Some(DecimationMethod::Mean),
            _ => {
                return Err(ImageError::CasaSelection(
                    "Value of dmethod must be either 'm'(ean) or 'c'(opy)".into(),
                ));
            }
        }
    };

    let attached = AttachedImage::open(&request.imagename).map_err(tool_error)?;
    let reg = resolve_bcs_region(
        &attached,
        &request.box_selection,
        &request.chans,
        &request.stokes,
        "a",
        &request.region,
    )?;
    let options = SmoothingOptions {
        axis: request.axis,
        kernel,
        decimate,
        region: reg.as_subimage_region(),
        mask: nonempty(&request.mask),
        stretch: request.stretch,
        destination: Some(Path::new(outfile)),
    };
    let call = format!(
        "specsmooth(imagename={:?}, outfile={:?}, axis={}, function={:?}, width={}, dmethod={:?})",
        request.imagename.display().to_string(),
        outfile,
        request.axis,
        request.function,
        request.width,
        request.dmethod,
    );
    let version = concat!("version: casa-rs ", env!("CARGO_PKG_VERSION")).to_owned();
    let history_rows = [version, call];
    let out = smooth_axis_with_task_history(
        &attached,
        outfile,
        request.overwrite,
        options,
        None,
        Some(("::specsmooth", &history_rows)),
        &|_| false,
    )
    .map_err(tool_error)?;
    drop(out);
    drop(attached);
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
    fn specsmooth_hanning_matches_casa_values_and_history() {
        let dir = tempfile::tempdir().unwrap();
        let im_path = dir.path().join("in.im");
        let out_path = dir.path().join("smooth.im");
        let mut coords = CoordinateSystem::new();
        coords.add_coordinate(DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::new(ProjectionType::SIN),
            [0.0, 0.0],
            [-1e-4, 1e-4],
            [0.0, 0.0],
        ));
        coords.add_coordinate(SpectralCoordinate::new(
            FrequencyRef::LSRK,
            1.42e9,
            1e6,
            0.0,
            1.42e9,
        ));
        let mut img = PagedImage::<f32>::create(vec![1, 1, 4], coords, &im_path).unwrap();
        let data = ArrayD::from_shape_fn(IxDyn(&[1, 1, 4]).f(), |idx| {
            let i = idx[2] as f32;
            i * i + 1.0
        });
        img.put_slice(&data, &[0, 0, 0]).unwrap();
        img.save().unwrap();

        specsmooth(&SpecsmoothRequest {
            imagename: im_path,
            outfile: out_path.to_string_lossy().into_owned(),
            axis: 2,
            function: "h".into(),
            dmethod: String::new(),
            overwrite: true,
            ..Default::default()
        })
        .unwrap();
        let got = PagedImage::<f32>::open(&out_path).unwrap().get().unwrap();
        assert_eq!(got.as_slice().unwrap(), &[1.5, 2.5, 5.5, 7.5]);
        let hist = casa_images::image_history_entries(&out_path).unwrap();
        assert!(hist[hist.len() - 2].message.contains("version"));
        assert!(hist[hist.len() - 1].message.contains("specsmooth"));
    }
}
