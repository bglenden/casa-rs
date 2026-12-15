// SPDX-License-Identifier: LGPL-3.0-or-later
//! Spectral flux density and profile reporting task (`specflux`).

use std::fmt::Write as _;
use std::path::{Path, PathBuf};

use casa_coordinates::CoordinateType;
use casa_core::RecordValue;
use casa_core::quanta::{Quantity, Unit};
use casa_images::ImageError;

use crate::analysis::imsubimage::{
    CollapseFunction, ImageReadProfile, ReadProfileOptions, profile_coordinates_for_planes,
};
use crate::spatial::common::{
    TaskRegion, nonempty, parse_quantity, resolve_bcs_region, tool_error,
};
use crate::tool::beam_ops::{FullSetBeamRequest, set_restoring_beam_full};
use crate::tool::beams::{beam_area_record, common_beam_record, image_info};
use crate::tool::ops_fit::{ProfileData, get_profile};
use crate::tool::subimage::{SubimageRequest, extract_subimage};
use crate::tool::{AttachedImage, ImageHandle};

/// Parameters for the CASA `specflux` task.
#[derive(Debug, Clone)]
pub struct SpecfluxRequest {
    /// Input spectral image cube path.
    pub imagename: PathBuf,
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
    /// Stretch compatible mask axes.
    pub stretch: bool,
    /// Aggregate function (`"flux density"`, `"mean"`, `"median"`, `"sum"` — minimal match).
    pub function: String,
    /// Spectral axis display unit (`"km/s"`, `"MHz"`, `"GHz"`, etc.).
    pub unit: String,
    /// Optional overriding restoring beam major axis quantity.
    pub major: String,
    /// Optional overriding restoring beam minor axis quantity.
    pub minor: String,
    /// Optional logfile output path (`""` skips writing file).
    pub logfile: String,
    /// Overwrite `logfile` if it exists.
    pub overwrite: bool,
}

impl Default for SpecfluxRequest {
    fn default() -> Self {
        Self {
            imagename: PathBuf::new(),
            region: TaskRegion::None,
            box_selection: String::new(),
            chans: String::new(),
            stokes: String::new(),
            mask: String::new(),
            stretch: false,
            function: "flux density".into(),
            unit: "km/s".into(),
            major: String::new(),
            minor: String::new(),
            logfile: String::new(),
            overwrite: false,
        }
    }
}

/// Output produced by [`specflux`].
#[derive(Debug, Clone)]
pub struct SpecfluxOutcome {
    /// Formatted CASA text report (matches `logfile` contents).
    pub report: String,
    /// Integrated total flux over selected channels (`sum(flux_density * |delta_x|)`).
    pub total_flux: f64,
    /// Log/report lines for logger emission.
    pub warnings: Vec<String>,
}

const NO_UNIT_NO_BEAM: &str = "This application is required to do a flux density calculation but cannot because the image has no beam and/or appropriate brightness unit. Please define a beam using the relevant task parameter inputs. To add a beam and brightness unit to your image, use ia.setrestoringbeam() and ia.setbrightnessunit(). To simply return a one-dimensional profile along a specified axis, ia.getprofile() is also available.";

/// Compute and format spectral flux density / summary table (`specflux`).
///
/// # Errors
/// Returns an error if `logfile` exists with `overwrite=false`, inputs/units/beam are invalid,
/// the image lacks a multi-channel spectral axis, or profile extraction fails.
pub fn specflux(request: &SpecfluxRequest) -> Result<SpecfluxOutcome, ImageError> {
    if request.imagename.as_os_str().is_empty() {
        return Err(ImageError::CasaSelection(
            "imagename must be specified".into(),
        ));
    }
    let logfile = request.logfile.trim();
    if !logfile.is_empty() && !request.overwrite && Path::new(logfile).exists() {
        return Err(ImageError::CasaSelection(format!(
            "{logfile} exists and overwrite is False"
        )));
    }
    let func_lower = request.function.trim().to_ascii_lowercase();
    let (real_func, agg_title) = if func_lower.starts_with('f') {
        (None, "Flux_density")
    } else if func_lower.starts_with("mea") {
        (Some(CollapseFunction::Mean), "Mean")
    } else if func_lower.starts_with("med") {
        (Some(CollapseFunction::Median), "Median")
    } else if func_lower.starts_with('s') {
        (Some(CollapseFunction::Sum), "Sum")
    } else {
        return Err(ImageError::CasaSelection(format!(
            "Unsupported function {}",
            request.function
        )));
    };

    let major_t = request.major.trim();
    let minor_t = request.minor.trim();
    if major_t.is_empty() != minor_t.is_empty() {
        return Err(ImageError::CasaSelection(
            "You must specify both of major and minor, or neither of them".into(),
        ));
    }

    let attached = AttachedImage::open(&request.imagename).map_err(tool_error)?;
    let (bunit, axis) = {
        let handle = attached.lock();
        let bunit = handle.units().to_owned();
        let unit_is_per_beam = bunit.contains("/beam");
        if bunit.is_empty() || !(unit_is_per_beam || bunit.ends_with('K')) {
            return Err(ImageError::CasaSelection(NO_UNIT_NO_BEAM.into()));
        }
        let info = image_info(&handle)?;
        let mut info_rec = info.to_record();
        attached.beam_view().apply_to(&mut info_rec);
        let has_beam = !casa_images::ImageInfo::from_record(&info_rec)?
            .beam_set
            .is_empty();
        if unit_is_per_beam && major_t.is_empty() && !has_beam {
            return Err(ImageError::CasaSelection(NO_UNIT_NO_BEAM.into()));
        }
        let coords = handle.coordinates();
        let axis = coords
            .find_coordinate(CoordinateType::Spectral)
            .and_then(|idx| coords.coordinate_pixel_axes(idx))
            .and_then(|axes| axes.into_iter().flatten().next())
            .ok_or_else(|| {
                ImageError::CasaSelection(
                    "Image does not have a spectral coordinate, cannot proceed".into(),
                )
            })?;
        if handle.shape()[axis] == 1 {
            return Err(ImageError::CasaSelection(
                "This application only supports multi-channel images".into(),
            ));
        }
        (bunit, axis)
    };

    let reg = resolve_bcs_region(
        &attached,
        &request.box_selection,
        &request.chans,
        &request.stokes,
        "a",
        &request.region,
    )?;

    let mut warnings = Vec::new();
    let attached = override_beam_for_flux(attached, &bunit, major_t, minor_t, &mut warnings)?;

    let flux_profile = read_float_profile(
        &attached,
        axis,
        CollapseFunction::Flux,
        reg.as_subimage_region(),
        nonempty(&request.mask),
        request.stretch,
        &request.unit,
    )?;

    let (vals, val_unit) = if let Some(func) = real_func {
        let other = read_float_profile(
            &attached,
            axis,
            func,
            reg.as_subimage_region(),
            nonempty(&request.mask),
            request.stretch,
            &request.unit,
        )?;
        (other.values, other.y_unit)
    } else {
        (flux_profile.values.clone(), flux_profile.y_unit.clone())
    };

    let (report, total_flux) = format_specflux_report(
        request,
        &attached,
        axis,
        agg_title,
        &flux_profile,
        &vals,
        &val_unit,
    )?;

    if !logfile.is_empty() {
        std::fs::write(logfile, &report).map_err(|e| ImageError::Io(e.to_string()))?;
    }

    Ok(SpecfluxOutcome {
        report,
        total_flux,
        warnings,
    })
}

fn override_beam_for_flux(
    attached: AttachedImage,
    bunit: &str,
    major_t: &str,
    minor_t: &str,
    warnings: &mut Vec<String>,
) -> Result<AttachedImage, ImageError> {
    if major_t.is_empty() {
        return Ok(attached);
    }
    if !bunit.contains("/beam") {
        warnings.push(format!(
            "Image brightness unit is {bunit}. Ignorming major and minor specificaitons."
        ));
        return Ok(attached);
    }
    let (sub, _) = extract_subimage(
        &attached,
        &SubimageRequest {
            outfile: "",
            region: None,
            mask: None,
            dropdeg: false,
            overwrite: false,
            list: false,
            stretch: false,
            wantreturn: true,
            keepaxes: &[],
        },
        false,
        &|_| false,
    )
    .map_err(tool_error)?;
    let out = sub.expect("wantreturn subimage");
    let empty_rec = RecordValue::default();
    let q_maj = parse_quantity(major_t, "arcsec")?;
    let q_min = parse_quantity(minor_t, "arcsec")?;
    let q_pa = Quantity::new(0.0, "deg").expect("deg unit");
    set_restoring_beam_full(
        &out,
        &FullSetBeamRequest {
            quantities: Some([q_maj, q_min, q_pa]),
            beam: &empty_rec,
            beam_history: "{}",
            input_histories: [major_t, minor_t, "0deg"],
            remove: false,
            log: false,
            channel: -1,
            polarization: -1,
            imagename: "",
            imagename_path: None,
            has_axis_args: true,
        },
        false,
    )
    .map_err(tool_error)?;
    Ok(out)
}

fn format_specflux_report(
    request: &SpecfluxRequest,
    attached: &AttachedImage,
    axis: usize,
    agg_title: &str,
    flux_profile: &ImageReadProfile<f32>,
    vals: &[f32],
    val_unit: &str,
) -> Result<(String, f64), ImageError> {
    let x_unit = &flux_profile.x_unit;
    let coords = &flux_profile.coordinates;
    if coords.len() < 2 {
        return Err(ImageError::CasaSelection(
            "This application only supports multi-channel images".into(),
        ));
    }
    let mut increments: Vec<f64> = coords.windows(2).map(|w| w[1] - w[0]).collect();
    let last_inc = *increments.last().unwrap_or(&0.0);
    increments.push(last_inc);
    let total_flux: f64 = flux_profile
        .values
        .iter()
        .zip(&increments)
        .map(|(&fd, &dx)| f64::from(fd) * dx.abs())
        .sum();

    let csys = attached.lock().coordinates().clone();
    let x_q = Unit::new(x_unit).map_err(|e| ImageError::CasaSelection(e.to_string()))?;
    let kms_u = Unit::new("km/s").expect("km/s unit");
    let mhz_u = Unit::new("MHz").expect("MHz unit");
    let (vels, vel_unit) = if x_q.conformant(&kms_u) {
        (coords.clone(), x_unit.clone())
    } else {
        profile_coordinates_for_planes(&csys, axis, &flux_profile.planes, "km/s", None, None)?
    };
    let (freqs, freq_unit) = if x_q.conformant(&mhz_u) {
        (coords.clone(), x_unit.clone())
    } else {
        profile_coordinates_for_planes(&csys, axis, &flux_profile.planes, "MHz", None, None)?
    };

    let beam_line = format_beam_summary(attached)?;
    let wreg = if !request.box_selection.is_empty()
        || !request.chans.is_empty()
        || !request.stokes.is_empty()
    {
        format!(
            "box={}, chans={}, stokes={}",
            request.box_selection, request.chans, request.stokes
        )
    } else {
        format!("region={}", request.region.history_repr())
    };

    let mut report = String::new();
    let _ = writeln!(report, "# {}, {}", request.imagename.display(), wreg);
    let _ = writeln!(report, "{beam_line}");
    let _ = writeln!(
        report,
        "# Total flux: {} {}.{}",
        format_py_g12(total_flux),
        flux_profile.y_unit,
        x_unit
    );
    let freq_col = format!("frequency_({freq_unit})");
    let vel_col = format!("Velocity_({vel_unit})");
    let flux_col = format!("{agg_title}_({val_unit})");
    let freq_w = freq_col.len();
    let vel_w = vel_col.len();
    let flux_w = flux_col.len().max(12);
    let _ = writeln!(
        report,
        "# Channel number_of_unmasked_pixels {freq_col} {vel_col} {flux_col}"
    );
    for i in 0..vals.len() {
        let _ = writeln!(
            report,
            "{:9} {:25} {:>freq_w$.6} {:>vel_w$.6} {:>flux_w$}",
            flux_profile.planes[i] as i64,
            flux_profile.counts[i],
            freqs[i],
            vels[i],
            format_py_e6(f64::from(vals[i])),
        );
    }
    Ok((report, total_flux))
}

fn read_float_profile(
    attached: &AttachedImage,
    axis: usize,
    function: CollapseFunction,
    region: Option<crate::analysis::imsubimage::SubimageRegion<'_>>,
    mask: Option<&str>,
    stretch: bool,
    unit: &str,
) -> Result<ImageReadProfile<f32>, ImageError> {
    let options = ReadProfileOptions {
        axis,
        function,
        region,
        mask,
        stretch,
        unit,
        spectral_type: "default",
        rest_frequency: None,
        spectral_frame: None,
        logfile: None,
    };
    match get_profile(attached, options).map_err(tool_error)? {
        ProfileData::Float(profile) => Ok(profile),
        ProfileData::Complex(_) => Err(ImageError::CasaSelection(
            "specflux only supports real-valued images".into(),
        )),
    }
}

fn format_beam_summary(attached: &AttachedImage) -> Result<String, ImageError> {
    let handle = attached.lock();
    let mut rec = image_info(&handle)?.to_record();
    let beam_view = attached.beam_view();
    beam_view.apply_to(&mut rec);
    let beam_set = casa_images::ImageInfo::from_record(&rec)?.beam_set;
    if beam_set.is_empty() {
        return Ok("# no beam".into());
    }
    if beam_set.is_multi() {
        return Ok("# multiple beams".into());
    }
    if let Ok(area_rec) = beam_area_record(&handle, &beam_view, 0, 0) {
        let arcsec2 = match area_rec.get("arcsec2") {
            Some(casa_core::Value::Scalar(casa_core::ScalarValue::Float64(v))) => Some(*v),
            _ => None,
        };
        let pixels = match area_rec.get("pixels") {
            Some(casa_core::Value::Scalar(casa_core::ScalarValue::Float64(v))) => Some(*v),
            _ => None,
        };
        if let (Some(a), Some(p)) = (arcsec2, pixels) {
            return Ok(format!("# beam size: {a} arcsec2, {p} pixels"));
        }
    }
    let _ = common_beam_record(&handle, &beam_view);
    let _ = ImageHandle::Float;
    Ok("# no beam".into())
}

fn format_py_g12(value: f64) -> String {
    if !value.is_finite() || value == 0.0 {
        return if value == 0.0 {
            "0".into()
        } else {
            value.to_string()
        };
    }
    let scientific = format!("{value:.11e}");
    let (mantissa, exponent) = scientific.split_once('e').expect("scientific notation");
    let exponent: i32 = exponent.parse().expect("scientific exponent");
    if !(-4..12).contains(&exponent) {
        let mantissa = mantissa.trim_end_matches('0').trim_end_matches('.');
        format!("{mantissa}e{exponent:+03}")
    } else {
        let decimals = (11 - exponent).max(0) as usize;
        let fixed = format!("{value:.decimals$}");
        if fixed.contains('.') {
            fixed.trim_end_matches('0').trim_end_matches('.').to_owned()
        } else {
            fixed
        }
    }
}

fn format_py_e6(value: f64) -> String {
    let val = if value == 0.0 { 0.0 } else { value };
    let formatted = format!("{val:.6e}");
    let (mantissa, exponent) = formatted.split_once('e').expect("scientific notation");
    let exponent: i32 = exponent.parse().expect("scientific exponent");
    format!("{mantissa}e{exponent:+03}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use casa_coordinates::{
        CoordinateSystem, DirectionCoordinate, Projection, ProjectionType, SpectralCoordinate,
        StokesCoordinate, StokesType,
    };
    use casa_core::measures::direction::DirectionRef;
    use casa_core::measures::frequency::FrequencyRef;
    use casa_images::PagedImage;
    use ndarray::{ArrayD, IxDyn, ShapeBuilder};

    #[test]
    fn python_formatters_match_casa_specflux_table() {
        assert_eq!(format_py_g12(1234.5), "1234.5");
        assert_eq!(format_py_g12(0.0), "0");
        assert_eq!(format_py_g12(1.234567890123e-5), "1.23456789012e-05");
        assert_eq!(format_py_e6(1234.5678), "1.234568e+03");
        assert_eq!(format_py_e6(0.0), "0.000000e+00");
    }

    #[test]
    fn specflux_computes_kelvin_flux_and_writes_logfile() {
        let dir = tempfile::tempdir().unwrap();
        let img_path = dir.path().join("cube.im");
        let log_path = dir.path().join("specflux.log");
        let mut coords = CoordinateSystem::new();
        coords.add_coordinate(DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::new(ProjectionType::SIN),
            [0.0, 0.0],
            [-1e-4, 1e-4],
            [1.0, 1.0],
        ));
        coords.add_coordinate(StokesCoordinate::new(vec![StokesType::I]));
        coords.add_coordinate(SpectralCoordinate::new(
            FrequencyRef::LSRK,
            1.42e9,
            1e6,
            0.0,
            1.420_405_75e9,
        ));
        let mut img = PagedImage::<f32>::create(vec![2, 2, 1, 4], coords, &img_path).unwrap();
        let data = ArrayD::from_elem(IxDyn(&[2, 2, 1, 4]).f(), 2.0_f32);
        img.put_slice(&data, &[0, 0, 0, 0]).unwrap();
        img.set_units("K").unwrap();
        img.save().unwrap();

        let out = specflux(&SpecfluxRequest {
            imagename: img_path,
            logfile: log_path.to_string_lossy().into_owned(),
            overwrite: true,
            ..Default::default()
        })
        .unwrap();
        assert!(out.total_flux > 0.0);
        assert!(log_path.exists());
        assert!(out.report.contains("# Total flux:"));
        assert!(out.report.contains("# Channel number_of_unmasked_pixels"));
    }

    #[test]
    fn specflux_channel_selection_uses_selected_plane_coordinates() {
        let dir = tempfile::tempdir().unwrap();
        let img_path = dir.path().join("chan_cube.im");
        let mut coords = CoordinateSystem::new();
        coords.add_coordinate(DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::new(ProjectionType::SIN),
            [0.0, 0.0],
            [-1e-4, 1e-4],
            [1.0, 1.0],
        ));
        coords.add_coordinate(StokesCoordinate::new(vec![StokesType::I]));
        coords.add_coordinate(SpectralCoordinate::new(
            FrequencyRef::LSRK,
            1.42e9,
            1e6,
            0.0,
            1.42e9,
        ));
        let mut img = PagedImage::<f32>::create(vec![2, 2, 1, 5], coords, &img_path).unwrap();
        let data = ArrayD::from_shape_fn(IxDyn(&[2, 2, 1, 5]).f(), |idx| (idx[3] + 1) as f32);
        img.put_slice(&data, &[0, 0, 0, 0]).unwrap();
        img.set_units("K").unwrap();
        img.save().unwrap();

        let out = specflux(&SpecfluxRequest {
            imagename: img_path,
            chans: "2~4".into(),
            unit: "MHz".into(),
            ..Default::default()
        })
        .unwrap();
        assert!(out.report.contains("1422.000000"), "{}", out.report);
        assert!(out.report.contains("1424.000000"), "{}", out.report);
        assert!(!out.report.contains("1420.000000"), "{}", out.report);
    }
}
