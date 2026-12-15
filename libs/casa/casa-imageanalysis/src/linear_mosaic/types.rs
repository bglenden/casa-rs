// SPDX-License-Identifier: LGPL-3.0-or-later

//! Parameter types and coordinate/quantity parsers for linear mosaicking.

use std::str::FromStr;

use casa_core::RecordValue;
use casa_core::measures::direction::{DirectionRef, MDirection};
use casa_core::measures::direction_from_record;
use casa_core::quanta::{Quantity, Unit};

use casa_images::ImageError;

/// Weighting scheme used when combining pointings in a linear mosaic.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum LinearMosaicType {
    /// Optimal flat-sky weighting: `sum(I * PB^2) / sum(PB^2)`.
    #[default]
    Optimal,
    /// Primary-beam flat-noise weighting: `sum(I * PB) / sum(PB)`.
    PbWeight,
}

impl LinearMosaicType {
    /// Parse a CASA `linmostype` string (`"optimal"` or `"pbweight"`).
    pub fn parse(value: &str) -> Result<Self, ImageError> {
        let lower = value.trim().to_ascii_lowercase();
        if lower == "optimal" || lower == "flatsky" {
            Ok(Self::Optimal)
        } else if lower == "pbweight" || lower == "flatnoise" {
            Ok(Self::PbWeight)
        } else {
            Err(invalid(&format!(
                "unsupported linmostype {value:?}; expected 'optimal' or 'pbweight'"
            )))
        }
    }
}

/// Weighting already applied to an input or existing mosaic image.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i32)]
pub enum ImageWeightType {
    /// Input pixels hold flat-sky brightness `I_true`.
    FlatSky = 0,
    /// Input pixels hold flat-noise brightness `I_true * PB`.
    FlatNoise = 1,
    /// Input pixels hold optimally weighted brightness `I_true * PB^2`.
    OptimalWeight = 2,
}

impl TryFrom<i64> for ImageWeightType {
    type Error = ImageError;

    fn try_from(value: i64) -> Result<Self, Self::Error> {
        match value {
            0 => Ok(Self::FlatSky),
            1 => Ok(Self::FlatNoise),
            2 => Ok(Self::OptimalWeight),
            _ => Err(invalid(&format!(
                "invalid imageweighttype {value}; expected 0, 1, or 2"
            ))),
        }
    }
}

/// Representation stored in a weight / primary-beam image.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i32)]
pub enum WeightType {
    /// Image stores primary-beam response `PB`.
    Pb = 1,
    /// Image stores squared primary-beam response `PB^2`.
    PbSquared = 2,
}

impl TryFrom<i64> for WeightType {
    type Error = ImageError;

    fn try_from(value: i64) -> Result<Self, Self::Error> {
        match value {
            1 => Ok(Self::Pb),
            2 => Ok(Self::PbSquared),
            _ => Err(invalid(&format!(
                "invalid weighttype {value}; expected 1 or 2"
            ))),
        }
    }
}

/// Parse an angular cell size into positive radians.
///
/// An empty string returns `Ok(None)`; numeric values without units default to
/// arcseconds (matching CASA's `Quantity` fallback for cell sizes).
pub fn parse_cell_radians(text: &str) -> Result<Option<f64>, ImageError> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    let rad = Unit::new("rad").map_err(|err| invalid(&err.to_string()))?;
    let quantity = Quantity::read(trimmed).map_err(|err| invalid(&err.to_string()))?;
    let radians = if quantity.unit().name().is_empty() {
        Quantity::new(quantity.value(), "arcsec")
            .and_then(|q| q.get_value_in(&rad))
            .map_err(|err| invalid(&err.to_string()))?
    } else {
        quantity
            .get_value_in(&rad)
            .map_err(|err| invalid(&err.to_string()))?
    };
    if !radians.is_finite() || radians == 0.0 {
        return Err(invalid("cell size must be finite and non-zero"));
    }
    Ok(Some(radians.abs()))
}

/// Parse an angular [`Quantity`] cell size into positive radians.
pub fn cell_quantity_radians(quantity: &Quantity) -> Result<f64, ImageError> {
    let rad = Unit::new("rad").map_err(|err| invalid(&err.to_string()))?;
    let radians = if quantity.unit().name().is_empty() {
        Quantity::new(quantity.value(), "arcsec")
            .and_then(|q| q.get_value_in(&rad))
            .map_err(|err| invalid(&err.to_string()))?
    } else {
        quantity
            .get_value_in(&rad)
            .map_err(|err| invalid(&err.to_string()))?
    };
    if !radians.is_finite() || radians == 0.0 {
        return Err(invalid("cell size must be finite and non-zero"));
    }
    Ok(radians.abs())
}

/// Parse a CASA direction string (`"J2000 19h59m28.5 +40d40m01.5"`) into [`MDirection`].
pub fn parse_direction_string(text: &str) -> Result<MDirection, ImageError> {
    let fields: Vec<&str> = text
        .split(|ch: char| ch == ',' || ch.is_whitespace())
        .filter(|part| !part.is_empty())
        .collect();
    let (frame, lon_text, lat_text) = match fields.as_slice() {
        [lon, lat] => (DirectionRef::J2000, *lon, *lat),
        [frame, lon, lat] => (
            DirectionRef::from_str(frame).map_err(|_| {
                invalid(&format!("Could not interpret phasecenter frame {frame:?}"))
            })?,
            *lon,
            *lat,
        ),
        _ => {
            return Err(invalid(
                "Could not interprete phasecenter parameter: expected '[FRAME] LON LAT'",
            ));
        }
    };
    let lon = crate::regions::parse_world_angle(lon_text)?;
    let lat = crate::regions::parse_world_angle(lat_text)?;
    Ok(MDirection::from_angles(lon, lat, frame))
}

/// Parse a CASA direction measure record into [`MDirection`].
pub fn parse_direction_record(record: &RecordValue) -> Result<MDirection, ImageError> {
    direction_from_record(record).map_err(|err| invalid(&err.to_string()))
}

pub(super) fn invalid(message: &str) -> ImageError {
    ImageError::InvalidMetadata(format!("linearmosaic: {message}"))
}
