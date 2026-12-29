// SPDX-License-Identifier: LGPL-3.0-or-later

//! Peak flux <-> integrated flux conversion (`ia.convertflux`).

use casa_coordinates::{Coordinate, CoordinateSystem};
use casa_core::quanta::unit_val::UnitVal;
use casa_core::quanta::{Quantity, Unit, casacore};
use casa_images::{BeamComponent, GaussianBeam, ImagePixelType};

use super::beam_view::BeamView;
use super::beams::beam_for_units;
use super::error::{ImageToolError, ImageToolResult, ToolLogLine};
use super::handle::{ImageHandle, with_pixels, with_storage};

struct FluxAreas {
    pixel: f64,
    beam: Option<f64>,
}

impl FluxAreas {
    fn unit(&self, name: &str) -> ImageToolResult<Unit> {
        let area = UnitVal::ANGLE.pow(2).dim;
        let pixel = ("pixel", UnitVal::new(self.pixel, area));
        let unit = if name.contains("beam") {
            let beam = self.beam.ok_or_else(|| {
                ImageToolError::new(format!(
                    "No beam defined even though the image brightness units are {name}"
                ))
            })?;
            Unit::with_local_definitions(name, &[pixel, ("beam", UnitVal::new(beam, area))])
        } else {
            Unit::with_local_definitions(name, &[pixel])
        }?;
        Ok(unit)
    }

    fn brightness_unit(&self, name: &str, logs: &mut Vec<ToolLogLine>) -> ImageToolResult<Unit> {
        let unit = self.unit(name)?;
        let dimensions = unit.val().dim * UnitVal::ANGLE.pow(2).dim;
        let jy = Unit::new("Jy").expect("built-in flux unit");
        if matches!(name, "K" | "Jy/beam.km/s") || dimensions == jy.val().dim {
            return Ok(unit);
        }
        if name.is_empty() {
            logs.push(ToolLogLine::warning(
                "There are no image brightness units, assuming Jy/pixel",
            ));
        } else {
            logs.push(ToolLogLine::warning(format!(
                "The image units '{name}' are not consistent with Jy when integrated over the sky.  Assuming Jy/pixel"
            )));
        }
        self.unit("Jy/pixel")
    }
}

fn checked_axis(axis: &Quantity, label: &str, radians: &Unit) -> ImageToolResult<Quantity> {
    if !axis.unit().conformant(radians) {
        return Err(ImageToolError::new(format!(
            "Exception: {label} axis must have angular units ({} is not)..",
            axis.unit().name()
        )));
    }
    if axis.value() < 0.0 {
        return Err(ImageToolError::new(format!(
            "Exception: {label} axis cannot be less than zero.."
        )));
    }
    Ok(casacore::convert(axis, Some(radians))?)
}

/// Converts between peak brightness and integrated flux using CASA [`Quantity`] rules (`ia.convertflux`).
#[allow(clippy::too_many_arguments)]
pub fn convert_flux_quantity(
    image: &ImageHandle,
    beam_view: &BeamView,
    value: Quantity,
    axes: [Quantity; 2],
    to_peak: bool,
    plane: (i64, i64),
) -> ImageToolResult<(Quantity, Vec<ToolLogLine>)> {
    if image.kind() != ImagePixelType::Float32 {
        return Err(ImageToolError::new(
            "This method only supports Float valued images",
        ));
    }
    // A sky slice still needs the original two increments for its pixel area.
    let Some((_, direction)) =
        CoordinateSystem::first_direction_in_record(&image.coordinate_record_view())?
    else {
        let name = image
            .path()
            .map_or_else(|| "Temporary_Image".into(), |path| path.to_string_lossy());
        return Err(ImageToolError::new(format!(
            "Exception: Image {name} does not have required coordinate Direction."
        )));
    };
    let radians = Unit::new("rad").expect("built-in angle unit");
    let major = checked_axis(&axes[0], "Major", &radians)?;
    let minor = checked_axis(&axes[1], "Minor", &radians)?;
    if major.value() < minor.value() {
        return Err(ImageToolError::new(
            "Exception: Major axis must be greater or equal to minor axis.",
        ));
    }
    let brightness =
        with_pixels!(image, storage => with_storage!(storage, image => image.units().to_owned()));
    let beam = beam_for_units(beam_view, plane.0, plane.1)?.map(|beam| {
        GaussianBeam::new(
            beam.component(BeamComponent::Major).get_si_value(),
            beam.component(BeamComponent::Minor).get_si_value(),
            0.0,
        )
    });
    let inc = direction.increment();
    let pixel = (inc[0] * inc[1]).abs();
    let mut beam = beam.filter(|beam| !beam.is_null()).map(|beam| beam.area());
    if brightness.contains("/beam") && beam.is_none() {
        // CASA's fallback beam uses the numerical coordinate increments in
        // their saved units as the full-width axes in radians.
        let (_, increments) = direction.reference_and_increment_in_world_units();
        let (major, minor) = (increments[0].abs(), increments[1].abs());
        if major < minor {
            return Err(ImageToolError::new(
                "Exception: Major axis must be greater or equal to minor axis.",
            ));
        }
        let fallback = GaussianBeam::new(major, minor, 0.0);
        beam = (!fallback.is_null()).then(|| fallback.area());
    }
    let areas = FluxAreas { pixel, beam };
    let jy = Unit::new("Jy").expect("built-in flux unit");
    let jykms = Unit::new("Jy.km/s").expect("built-in integrated flux unit");
    let kelvin_area = Unit::new("K.rad2").expect("built-in temperature-area unit");
    let gaussian = std::f64::consts::PI / 4.0 / 2.0_f64.ln();
    let mut logs = Vec::new();
    let result = if to_peak {
        let target = if value.unit().conformant(&jy) {
            &jy
        } else if value.unit().conformant(&jykms) {
            &jykms
        } else if value.unit().conformant(&kelvin_area) {
            value.unit()
        } else {
            return Err(ImageToolError::new(format!(
                "Cannot convert units of Flux integral ({}) to Jy",
                value.unit().name()
            )));
        };
        let flux = casacore::convert(&value, Some(target))?;
        let scaled = Quantity::with_unit(flux.value() / gaussian, flux.unit().clone());
        let scaled = casacore::div(&scaled, &major)?;
        let peak = casacore::div(&scaled, &minor)?;
        let brightness = areas.brightness_unit(&brightness, &mut logs)?;
        casacore::convert(&peak, Some(&brightness))?
    } else {
        let brightness = areas.brightness_unit(value.unit().name(), &mut logs)?;
        let integrated = areas.unit(&format!("{}.rad.rad", brightness.name()))?;
        let flux = Quantity::with_unit(
            value.value() * gaussian * major.value() * minor.value(),
            integrated,
        );
        if flux.unit().conformant(&jy) {
            casacore::convert(&flux, Some(&jy))?
        } else if flux.unit().conformant(&jykms) {
            casacore::convert(&flux, Some(&jykms))?
        } else if flux.unit().conformant(&kelvin_area) {
            flux
        } else {
            logs.push(ToolLogLine::warning(
                "Cannot convert units of Flux integral to Jy - will assume Jy",
            ));
            Quantity::with_unit(flux.value(), jy)
        }
    };
    Ok((result, logs))
}
