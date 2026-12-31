// SPDX-License-Identifier: LGPL-3.0-or-later
//! CASA-style display formatting of world coordinates.
//!
//! casacore's `CoordinateSystem::format` chain renders each world axis
//! for display, and the statistics surfaces join one field per world
//! axis with `", "`. This module reproduces that rendering for the
//! forms those surfaces reach:
//!
//! - equatorial directions as sexagesimal coordinates and Galactic,
//!   ecliptic, and horizontal directions as fixed decimal degrees,
//! - Stokes and Quality planes by name,
//! - every other axis as C++'s default `ostream <<` rendering of the
//!   world value with its unit appended directly.

use casa_core::measures::direction::DirectionRef;

use crate::coordinate::CoordinateModel;
use crate::coordinate_system::CoordinateSystem;
use crate::error::CoordinateError;

/// Format the world coordinates of `pixel` the way CASA's statistics
/// surfaces render them: one field per world axis, comma-separated.
///
/// The pixel vector has one value per pixel axis, in axis order. The
/// returned string is casacore's `CoordinateSystem::format` rendering
/// of every world axis, joined with `", "` as `ia.statistics` builds
/// its `blcf`, `trcf`, `minposf` and `maxposf` strings.
///
/// # Errors
///
/// A pixel the projection cannot place or whose length is not the
/// coordinate system's pixel-axis count.
///
/// # Examples
///
/// ```
/// use casa_coordinates::format_world_display;
/// use casa_coordinates::{
///     DirectionCoordinate, Projection, ProjectionType, StokesCoordinate, StokesType,
/// };
/// use casa_core::measures::direction::DirectionRef;
///
/// let arcmin = std::f64::consts::PI / 180.0 / 60.0;
/// let mut coords = casa_coordinates::CoordinateSystem::new();
/// coords.add_coordinate(
///     DirectionCoordinate::new(
///         DirectionRef::J2000,
///         Projection::new(ProjectionType::SIN),
///         [0.0, 0.0],
///         [-arcmin, arcmin],
///         [4.0, 4.0],
///     )
///     .with_world_units(["'", "'"])
///     .expect("arcminutes"),
/// );
/// coords.add_coordinate(StokesCoordinate::new(vec![StokesType::I]));
/// let text = format_world_display(&coords, &[0.0, 0.0, 0.0]).expect("inside the projection");
/// assert_eq!(text, "00:00:16.000, -00.04.00.000, I");
/// ```
pub fn format_world_display(
    coords: &CoordinateSystem,
    pixel: &[f64],
) -> Result<String, CoordinateError> {
    let world = coords.to_world(pixel)?;
    let fields: Vec<_> = world
        .into_iter()
        .enumerate()
        .map(|(axis, value)| {
            let (index, local) = coords.world_axis_owner(axis).expect("public world axis");
            let (coord, local) = coords
                .coordinate(index)
                .world_axis_leaf(local)
                .expect("leaf world axis");
            match coord {
                CoordinateModel::Direction(direction) => direction_field(
                    direction.conversion_direction_ref(),
                    direction.longitude_axis() == Some(local),
                    value,
                ),
                CoordinateModel::Stokes(_) => {
                    let code = value.round() as i32;
                    crate::stokes::StokesType::from_code(code)
                        .map_or_else(|| code.to_string(), |kind| kind.name().into())
                }
                CoordinateModel::Quality(_) => crate::QualityType::from_world(value).name().into(),
                _ => format!(
                    "{}{}",
                    format_stream_value(value),
                    coord.axis_units()[local]
                ),
            }
        })
        .collect();
    Ok(fields.join(", "))
}

fn format_non_finite(value: f64) -> String {
    if value.is_nan() {
        "nan".to_string()
    } else if value > 0.0 {
        "inf".to_string()
    } else {
        "-inf".to_string()
    }
}

fn direction_field(frame: DirectionRef, longitude: bool, radians: f64) -> String {
    if !radians.is_finite() {
        return format_non_finite(radians);
    }
    if frame == DirectionRef::HADEC && longitude {
        let signed = (radians + std::f64::consts::PI).rem_euclid(std::f64::consts::TAU)
            - std::f64::consts::PI;
        let sign = if signed < 0.0 { '-' } else { '+' };
        if signed == -std::f64::consts::PI {
            return "-12:00:00.000".to_string();
        }
        return format!("{sign}{}", format_longitude_hours(signed.abs()));
    }
    let signed = matches!(
        frame,
        DirectionRef::ECLIPTIC | DirectionRef::MECLIPTIC | DirectionRef::TECLIPTIC
    );
    let positive = matches!(
        frame,
        DirectionRef::GALACTIC
            | DirectionRef::SUPERGAL
            | DirectionRef::AZEL
            | DirectionRef::AZELSW
            | DirectionRef::AZELGEO
            | DirectionRef::AZELSWGEO
    );
    if !(signed || positive) {
        return if longitude {
            format_longitude_hours(radians)
        } else {
            format_latitude_dms(radians)
        };
    }
    let degrees = radians.to_degrees();
    let mut wrapped = if !longitude {
        degrees
    } else if signed {
        (degrees + 180.0).rem_euclid(360.0) - 180.0
    } else {
        let mut deg = degrees.rem_euclid(360.0);
        if deg >= 360.0 {
            deg = 0.0;
        }
        deg
    };
    if wrapped == 0.0 {
        wrapped = 0.0;
    }
    if longitude && positive && (wrapped * 1_000_000.0).round() >= 360_000_000.0 {
        wrapped = 0.0;
    }
    format!("{wrapped:.6}deg")
}

/// Decompose a non-negative finite sexagesimal magnitude (hours or degrees)
/// into `(major, minute, seconds)` rounded to `decimals` fractional digits.
fn decompose_sexagesimal(total_units: f64, decimals: usize) -> (u64, u32, f64) {
    let mut major = total_units.floor() as u64;
    let rem_seconds = ((total_units - major as f64) * 3600.0).max(0.0);
    let mut minute = (rem_seconds / 60.0).floor() as u32;
    let mut seconds = (rem_seconds - f64::from(minute) * 60.0).max(0.0);
    if decimals <= 15 {
        let scale = 10.0_f64.powi(decimals as i32);
        seconds = (seconds * scale).round() / scale;
    }
    if seconds >= 60.0 {
        seconds = 0.0;
        minute += 1;
    }
    if minute >= 60 {
        major = major.saturating_add(u64::from(minute / 60));
        minute %= 60;
    }
    if seconds == 0.0 {
        seconds = 0.0;
    }
    (major, minute, seconds)
}

fn seconds_width(decimals: usize) -> usize {
    if decimals == 0 { 2 } else { decimals + 3 }
}

/// Format a longitude in radians as hours `HH:MM:SS.sss`, wrapped into
/// one revolution, with the seconds rounded to three decimals.
pub fn format_longitude_hours(radians: f64) -> String {
    format_longitude_hours_with_precision(radians, 3)
}

/// Format a longitude in hours, with the requested number of second decimals.
pub fn format_longitude_hours_with_precision(radians: f64, decimals: usize) -> String {
    if !radians.is_finite() {
        return format_non_finite(radians);
    }
    let mut hours = (radians * 12.0 / std::f64::consts::PI).rem_euclid(24.0);
    if hours >= 24.0 {
        hours = 0.0;
    }
    let (major, minute, seconds) = decompose_sexagesimal(hours, decimals);
    let hour = major % 24;
    let width = seconds_width(decimals);
    format!("{hour:02}:{minute:02}:{seconds:0width$.decimals$}")
}

/// Format a latitude in radians as signed `DDD.MM.SS.sss` with the
/// seconds rounded to three decimals and the sign carried at zero
/// degrees, as casacore's ANGLE rendering gives it.
pub fn format_latitude_dms(radians: f64) -> String {
    format_latitude_dms_with_precision(radians, 3)
}

/// Format a signed angle in degrees, with the requested number of second decimals.
pub fn format_latitude_dms_with_precision(radians: f64, decimals: usize) -> String {
    if !radians.is_finite() {
        return format_non_finite(radians);
    }
    let degrees = radians * 180.0 / std::f64::consts::PI;
    let sign = if degrees < 0.0 { "-" } else { "+" };
    let (degree, minute, seconds) = decompose_sexagesimal(degrees.abs(), decimals);
    let width = seconds_width(decimals);
    format!("{sign}{degree:02}.{minute:02}.{seconds:0width$.decimals$}")
}

/// Format a world value as C++'s default `ostream <<` rendering: `%g`
/// with six significant digits, trailing zeros stripped.
pub fn format_stream_value(value: f64) -> String {
    format_stream_value_with_precision(value, 6)
}

/// Format a world value with the given number of significant digits.
pub fn format_stream_value_with_precision(value: f64, precision: usize) -> String {
    if value == 0.0 {
        return "0".to_string();
    }
    if !value.is_finite() {
        return format_non_finite(value);
    }

    // In scientific form the mantissa carries
    // the digits, and the exponent decides %g's fixed-versus-scientific
    // choice.
    let precision = precision.max(1);
    let fractional = precision - 1;
    let scientific = format!("{value:.fractional$e}");
    let (mantissa, exponent) = scientific
        .split_once('e')
        .expect("scientific formatting carries an exponent");
    let exponent: i32 = exponent.parse().expect("a decimal exponent");
    let digits: String = mantissa.chars().filter(|c| c.is_ascii_digit()).collect();
    let sign = if mantissa.starts_with('-') { "-" } else { "" };

    if !(-4..precision as i32).contains(&exponent) {
        let mut text = format!("{}.{}", &digits[..1], &digits[1..]);
        while text.ends_with('0') {
            text.pop();
        }
        if text.ends_with('.') {
            text.pop();
        }
        let sign_char = if exponent < 0 { '-' } else { '+' };
        let magnitude = exponent.unsigned_abs();
        format!("{sign}{text}e{sign_char}{magnitude:02}")
    } else {
        let decimals = (fractional as i32 - exponent).max(0) as usize;
        let mut text = format!("{:.decimals$}", value.abs());
        if text.contains('.') {
            while text.ends_with('0') {
                text.pop();
            }
            if text.ends_with('.') {
                text.pop();
            }
        }
        format!("{sign}{text}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hours_wrap_and_round() {
        let to_hours = |deg: f64| deg * std::f64::consts::PI / 180.0;
        assert_eq!(format_longitude_hours(to_hours(0.0)), "00:00:00.000");
        assert_eq!(
            format_longitude_hours(to_hours(-1.0 / 60.0)),
            "23:59:56.000"
        );
        assert_eq!(format_longitude_hours(to_hours(180.0)), "12:00:00.000");
        // Four arcminutes of sky is sixteen seconds of time.
        let arcmin = to_hours(1.0 / 60.0);
        assert_eq!(format_longitude_hours(4.0 * arcmin), "00:00:16.000");
        // Rounding past a whole second carries into the minute.
        let nearly = to_hours(10.0) + 59.9996 * std::f64::consts::PI / 12.0 / 3600.0;
        assert_eq!(format_longitude_hours(nearly), "00:41:00.000");
    }

    #[test]
    fn latitude_carries_the_sign_at_every_magnitude() {
        let to_deg = |deg: f64| deg * std::f64::consts::PI / 180.0;
        assert_eq!(format_latitude_dms(to_deg(0.0)), "+00.00.00.000");
        assert_eq!(format_latitude_dms(to_deg(-4.0 / 60.0)), "-00.04.00.000");
        assert_eq!(format_latitude_dms(to_deg(-90.0)), "-90.00.00.000");
        assert_eq!(format_latitude_dms(to_deg(45.5)), "+45.30.00.000");
        assert_eq!(format_latitude_dms(to_deg(3.0 / 60.0)), "+00.03.00.000");
        // Rounding past a whole second carries into the minute.
        let nearly = to_deg(45.0) + 59.9996 * std::f64::consts::PI / 180.0 / 3600.0;
        assert_eq!(format_latitude_dms(nearly), "+45.01.00.000");
    }

    #[test]
    fn stream_values_match_cxx_default_formatting() {
        assert_eq!(format_stream_value(0.0), "0");
        assert_eq!(format_stream_value(1.415002e9), "1.415e+09");
        assert_eq!(format_stream_value(-2.5), "-2.5");
        assert_eq!(format_stream_value(0.25), "0.25");
        assert_eq!(format_stream_value(1e-7), "1e-07");
        assert_eq!(format_stream_value(123456.0), "123456");
        assert_eq!(format_stream_value(1234567.0), "1.23457e+06");
        assert_eq!(format_stream_value(999999.5), "1e+06");
        assert_eq!(format_stream_value(-1e-5), "-1e-05");
    }

    #[test]
    fn sexagesimal_handles_zero_decimals_tiny_negatives_and_non_finite() {
        assert_eq!(format_longitude_hours_with_precision(0.0, 0), "00:00:00");
        assert_eq!(format_latitude_dms_with_precision(0.0, 0), "+00.00.00");
        assert_eq!(format_latitude_dms(-0.0), "+00.00.00.000");
        // Tiny negative angles must wrap to 00:00:00.000 / 0.000000deg, never 24h / 360deg.
        assert_eq!(format_longitude_hours(-1e-17), "00:00:00.000");
        assert_eq!(
            direction_field(DirectionRef::GALACTIC, true, -1e-17),
            "0.000000deg"
        );
        assert_eq!(
            direction_field(DirectionRef::GALACTIC, true, -1e-10),
            "0.000000deg"
        );
        assert_eq!(
            direction_field(DirectionRef::HADEC, true, -std::f64::consts::FRAC_PI_4),
            "-03:00:00.000"
        );
        assert_eq!(format_longitude_hours(f64::NAN), "nan");
        assert_eq!(format_latitude_dms(f64::INFINITY), "inf");
        assert_eq!(format_latitude_dms(f64::NEG_INFINITY), "-inf");
        assert!(
            format_longitude_hours_with_precision(1.0, 400).starts_with("03:49:10."),
            "large precision must not overflow powi to NaN"
        );
    }

    #[test]
    fn format_world_display_uses_conversion_ref_and_nested_systems() {
        use crate::{
            DirectionCoordinate, Projection, ProjectionType, StokesCoordinate, StokesType,
        };

        let arcmin = std::f64::consts::PI / 180.0 / 60.0;
        let dir = DirectionCoordinate::new(
            DirectionRef::J2000,
            Projection::new(ProjectionType::SIN),
            [0.0, 0.0],
            [-arcmin, arcmin],
            [0.0, 0.0],
        )
        .with_conversion_direction_ref(DirectionRef::GALACTIC);
        let mut child = CoordinateSystem::new();
        child.add_coordinate(dir);
        child.add_coordinate(StokesCoordinate::new(vec![StokesType::Q]));

        let mut parent = CoordinateSystem::new();
        parent.add_coordinate(child);

        let text = format_world_display(&parent, &[0.0, 0.0, 0.0]).unwrap();
        let parts: Vec<_> = text.split(", ").collect();
        assert_eq!(parts.len(), 3);
        assert!(
            parts[0].ends_with("deg"),
            "expected galactic deg, got {text}"
        );
        assert!(
            parts[1].ends_with("deg"),
            "expected galactic deg, got {text}"
        );
        assert_eq!(parts[2], "Q");
    }
}
