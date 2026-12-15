// SPDX-License-Identifier: LGPL-3.0-or-later
//! 2D image smoothing task (`imsmooth`: Gaussian, commonbeam, boxcar, or kernel image).

use std::path::{Path, PathBuf};

use casa_core::quanta::Quantity;
use casa_core::{RecordValue, Value};
use casa_images::ImageError;

use crate::analysis::imsubimage::{GaussianConvolutionOptions, SepConvolutionOptions};
use crate::tool::AttachedImage;
use crate::tool::beams::common_beam_record;
use crate::tool::ops_transform::{
    ConvolveKernelInput, convolve_2d_gaussian, convolve_image, sepconvolve_image,
};

use super::common::{
    TaskRegion, append_task_history, nonempty, parse_quantity, quantity_from_value,
    resolve_bcs_region, tool_error,
};

/// Parameters for the CASA `imsmooth` task.
#[derive(Debug, Clone)]
pub struct ImsmoothRequest {
    /// Input image path.
    pub imagename: PathBuf,
    /// Smoothing kernel (`"gauss"`, `"commonbeam"`, `"boxcar"`, `"image"`).
    pub kernel: String,
    /// Gaussian/boxcar major axis width (numeric defaults to `"arcsec"`).
    pub major: String,
    /// Gaussian/boxcar minor axis width (numeric defaults to `"arcsec"`).
    pub minor: String,
    /// Gaussian position angle (numeric defaults to `"deg"`).
    pub pa: String,
    /// Interpret `(major, minor, pa)` / `beam` as target output resolution (`true`) vs kernel (`false`).
    pub targetres: bool,
    /// Kernel image path when `kernel == "image"`.
    pub kimage: String,
    /// Kernel scaling factor (`-1.0` for auto normalization) when `kernel == "image"`.
    pub scale: f64,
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
    /// Output image path (`""` defaults to `"imsmooth_results.im"`).
    pub outfile: String,
    /// Stretch compatible mask axes.
    pub stretch: bool,
    /// Overwrite existing `outfile`.
    pub overwrite: bool,
    /// Alternate Gaussian specification `{major, minor, pa|positionangle}`.
    pub beam: Option<RecordValue>,
}

impl Default for ImsmoothRequest {
    fn default() -> Self {
        Self {
            imagename: PathBuf::new(),
            kernel: "gauss".into(),
            major: String::new(),
            minor: String::new(),
            pa: String::new(),
            targetres: false,
            kimage: String::new(),
            scale: -1.0,
            region: TaskRegion::None,
            box_selection: String::new(),
            chans: String::new(),
            stokes: String::new(),
            mask: String::new(),
            outfile: String::new(),
            stretch: false,
            overwrite: false,
            beam: None,
        }
    }
}

/// Smooth an image using a Gaussian, common beam, boxcar, or kernel image (`imsmooth`).
///
/// # Errors
/// Returns an error for unsupported kernels, missing/conflicting beam geometry, or I/O failure.
pub fn imsmooth(request: &ImsmoothRequest) -> Result<(), ImageError> {
    if request.imagename.as_os_str().is_empty() {
        return Err(ImageError::CasaSelection(
            "imagename must be specified".into(),
        ));
    }
    let kernel_lower = request.kernel.trim().to_ascii_lowercase();
    let is_image = kernel_lower.starts_with('i');
    let is_common = kernel_lower.starts_with('c');
    let is_boxcar = kernel_lower.starts_with('b');
    let is_gauss = kernel_lower.starts_with('g');
    if !(is_image || is_common || is_boxcar || is_gauss) {
        return Err(ImageError::CasaSelection(format!(
            "Unsupported kernel, {}",
            request.kernel
        )));
    }

    let outfile = if request.outfile.trim().is_empty() {
        "imsmooth_results.im"
    } else {
        request.outfile.trim()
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

    if is_gauss || is_common {
        let mut beam = request.beam.clone().filter(|rec| !rec.is_empty());
        let mut major = request.major.trim().to_owned();
        let mut minor = request.minor.trim().to_owned();
        let mut pa = request.pa.trim().to_owned();
        let mut targetres = request.targetres;
        if is_common {
            let mut common = {
                let handle = attached.lock();
                common_beam_record(&handle, &attached.beam_view()).map_err(tool_error)?
            };
            scale_beam_field(&mut common, "major", 1.0 + 1e-10)?;
            scale_beam_field(&mut common, "minor", 1.0 + 1e-10)?;
            beam = Some(common);
            major.clear();
            minor.clear();
            pa.clear();
            targetres = true;
        }
        if beam.is_some() && (!major.is_empty() || !minor.is_empty() || !pa.is_empty()) {
            return Err(ImageError::CasaSelection(
                "You may specify only beam or the set of major/minor/pa".into(),
            ));
        }
        let widths = if let Some(beam_rec) = beam.as_ref() {
            parse_beam_record(beam_rec)?
        } else {
            if major.is_empty() {
                return Err(ImageError::CasaSelection(
                    "Major axis must be specified".into(),
                ));
            }
            if minor.is_empty() {
                return Err(ImageError::CasaSelection(
                    "Minor axis must be specified".into(),
                ));
            }
            if pa.is_empty() {
                return Err(ImageError::CasaSelection(
                    "Position angle must be specified".into(),
                ));
            }
            [
                parse_quantity(&major, "arcsec")?,
                parse_quantity(&minor, "arcsec")?,
                parse_quantity(&pa, "deg")?,
            ]
        };
        let geometry = GaussianConvolutionOptions {
            axes: vec![0, 1],
            widths,
            scale: -1.0,
            target_resolution: targetres,
        };
        let out = convolve_2d_gaussian(
            &attached,
            outfile,
            reg.as_subimage_region(),
            &request.mask,
            geometry,
            -1.0,
            request.overwrite,
            request.stretch,
            None,
            &|_| false,
        )
        .map_err(tool_error)?;
        drop(out);
    } else if is_boxcar {
        let major = request.major.trim();
        let minor = request.minor.trim();
        if major.is_empty() || minor.is_empty() {
            return Err(ImageError::CasaSelection(
                "Both major and minor must be specified.".into(),
            ));
        }
        let minor_q = parse_quantity(minor, "arcsec")?;
        let major_q = parse_quantity(major, "arcsec")?;
        let opts = SepConvolutionOptions {
            axes: &[0, 1],
            types: &["box".into(), "box".into()],
            widths: &[minor_q, major_q],
            scale: -1.0,
            region: reg.as_subimage_region(),
            mask: nonempty(&request.mask),
            stretch: request.stretch,
            destination: Some(Path::new(outfile)),
        };
        let out = sepconvolve_image(&attached, outfile, request.overwrite, opts, None, &|_| {
            false
        })
        .map_err(tool_error)?;
        drop(out);
    } else {
        let kernel = ConvolveKernelInput::ImagePath(PathBuf::from(request.kimage.trim()));
        let out = convolve_image(
            &attached,
            outfile,
            &kernel,
            request.scale,
            reg.as_subimage_region(),
            &request.mask,
            request.overwrite,
            request.stretch,
            None,
            &|_| false,
        )
        .map_err(tool_error)?;
        drop(out);
    }
    drop(attached);

    let call = format!(
        "imsmooth(imagename={:?}, kernel={:?}, major={:?}, minor={:?}, pa={:?}, targetres={}, outfile={:?})",
        request.imagename.display().to_string(),
        request.kernel,
        request.major,
        request.minor,
        request.pa,
        request.targetres,
        outfile,
    );
    append_task_history(Path::new(outfile), "imsmooth", &call)?;
    Ok(())
}

fn scale_beam_field(record: &mut RecordValue, key: &str, factor: f64) -> Result<(), ImageError> {
    if let Some(Value::Record(sub)) = record.get(key).cloned() {
        let q = quantity_from_value(&Value::Record(sub))?;
        let mut updated = RecordValue::default();
        updated.upsert(
            "value",
            Value::Scalar(casa_core::ScalarValue::Float64(q.value() * factor)),
        );
        updated.upsert(
            "unit",
            Value::Scalar(casa_core::ScalarValue::String(q.unit().name().into())),
        );
        record.upsert(key, Value::Record(updated));
    }
    Ok(())
}

fn parse_beam_record(beam: &RecordValue) -> Result<[Quantity; 3], ImageError> {
    if beam.len() != 3 {
        return Err(ImageError::CasaSelection(
            "If given, beam must have exactly three fields".into(),
        ));
    }
    let major = beam
        .get("major")
        .ok_or_else(|| ImageError::CasaSelection("Beam must have a 'major' field".into()))?;
    let minor = beam
        .get("minor")
        .ok_or_else(|| ImageError::CasaSelection("Beam must have a 'minor' field".into()))?;
    let pa = beam
        .get("pa")
        .or_else(|| beam.get("positionangle"))
        .ok_or_else(|| {
            ImageError::CasaSelection("Beam must have a 'positionangle' or 'pa' field".into())
        })?;
    Ok([
        quantity_from_value(major)?,
        quantity_from_value(minor)?,
        quantity_from_value(pa)?,
    ])
}

#[cfg(test)]
mod tests {
    use super::*;
    use casa_coordinates::{CoordinateSystem, DirectionCoordinate, Projection, ProjectionType};
    use casa_core::measures::direction::DirectionRef;
    use casa_images::PagedImage;
    use ndarray::{ArrayD, IxDyn, ShapeBuilder};

    #[test]
    fn imsmooth_gaussian_convolves_point_source_and_writes_history() {
        let dir = tempfile::tempdir().unwrap();
        let im_path = dir.path().join("in.im");
        let out_path = dir.path().join("smooth.im");
        let arcsec = std::f64::consts::PI / 648_000.0;
        let mut coords = CoordinateSystem::new();
        coords.add_coordinate(DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::new(ProjectionType::SIN),
            [0.0, 0.0],
            [-arcsec, arcsec],
            [8.0, 8.0],
        ));
        let mut img = PagedImage::<f32>::create(vec![16, 16], coords, &im_path).unwrap();
        let mut data = ArrayD::zeros(IxDyn(&[16, 16]).f());
        data[[8, 8]] = 1.0;
        img.put_slice(&data, &[0, 0]).unwrap();
        img.set_units("Jy/pixel").unwrap();
        img.save().unwrap();

        imsmooth(&ImsmoothRequest {
            imagename: im_path,
            kernel: "gauss".into(),
            major: "4arcsec".into(),
            minor: "4arcsec".into(),
            pa: "0deg".into(),
            outfile: out_path.to_string_lossy().into_owned(),
            overwrite: true,
            ..Default::default()
        })
        .unwrap();
        let smoothed_img = PagedImage::<f32>::open(&out_path).unwrap();
        let smoothed = smoothed_img.get().unwrap();
        assert!((smoothed[[8, 8]] - 1.0).abs() < 1e-4);
        assert!(smoothed[[8, 9]] > 0.0 && smoothed[[8, 9]] < 1.0);
        assert_eq!(smoothed_img.units(), "Jy/beam");
        let hist = casa_images::image_history_entries(&out_path).unwrap();
        assert!(hist[hist.len() - 1].message.contains("imsmooth"));
    }
}
