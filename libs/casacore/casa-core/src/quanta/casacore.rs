// SPDX-License-Identifier: LGPL-3.0-or-later
//! casacore's `Quantum<Double>` arithmetic, and the strings CASA's `quanta`
//! tool (`qa`) writes, for code that must reproduce CASA's numbers to the
//! last bit: casars' `qa` tool, and `simutil`'s pointing lists, whose
//! printed digits follow every rounding of casacore's arithmetic.
//!
//! [`Quantity`]'s operators round differently:
//! - **Sums** here divide the second value by the ratio of the unit factors
//!   (`Quantum::getValue`), and take the first unit (`'1km' + '1m'` is
//!   `1.001 km`); they need units of equal dimensions.
//! - **Conversions** multiply by that ratio (`Quantum::convert`). Between
//!   angles and times they go at 360 degrees a day. For other units the value
//!   is kept in the target unit times the remaining SI dimensions (`'1.5km'`
//!   to `s` is `1500 s.m.s-1`). With no target they convert to SI base units.
//! - **Products and quotients** name their unit `a.b`, `a/(b)` and `(b)-1`.
//!
//! Unit names are normalised as casacore's `Unit::check` normalises them
//! ([`casacore_unit`]).

use std::fmt;

use super::format::{ANGLE, TIME, format_angle};
use super::{Dimension, Quantity, Unit, UnitDim, UnitVal};

/// casacore's `C::circle`.
const CIRCLE: f64 = 2.0 * std::f64::consts::PI;
/// casacore's `C::day`, s.
const DAY_S: f64 = 86_400.0;
/// The speed of light, m/s (casacore's `QC::c`).
const SPEED_OF_LIGHT_M_S: f64 = 299_792_458.0;
/// Planck's constant, J s, as casacore's `QC::h` gives it (the 1986 CODATA
/// value).
const PLANCK_J_S: f64 = 6.626_075_5e-34;
/// Upper bound on total digit width passed from `formxxx` to `format_angle`:
/// above ~314, `10^(digits - 6)` overflows `f64` to infinity and huge widths
/// risk multi-gigabyte allocations.
const MAX_FORMXXX_DIGITS: i64 = 300;

/// A casacore `Quantum` error, with casacore's message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuantumError(pub String);

impl fmt::Display for QuantumError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for QuantumError {}

/// Returns the explicit flux density in a per-beam quantity such as `1mJy/beam`.
///
/// Use only when a parameter already implies one synthesized beam. Verify
/// the numerator is conformant to Jy and require the literal denominator,
/// since beam and pixel share a dimension in the casacore unit table.
/// The returned text retains the input prefix and numeric precision.
pub fn flux_per_beam_numerator(text: &str) -> Option<&str> {
    let flux = text.trim().strip_suffix("/beam")?.trim();
    let quantity = flux.parse::<Quantity>().ok()?;
    quantity.get_value_in(&Unit::new("Jy").ok()?).ok()?;
    Some(flux)
}

/// casacore's `Unit(name)`: resolve the unit before dropping power markers.
pub fn casacore_unit(name: &str) -> Result<Unit, QuantumError> {
    Unit::from_casa(name)
        .map_err(|_| QuantumError(format!("Unit::check Illegal unit string '{name}'")))
}

/// What `Quantum<Double>::convert` does to each value, which depends only on
/// the units: a product with the ratio of their factors, and between an
/// angle and a time the day's turn.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Scaling {
    /// `value * ratio`.
    By(f64),
    /// `value * ratio * C::day / C::circle`.
    AngleToTime(f64),
    /// `value * ratio * C::circle / C::day`.
    TimeToAngle(f64),
}

impl Scaling {
    /// One value scaled.
    pub fn apply(self, value: f64) -> f64 {
        match self {
            Self::By(ratio) => value * ratio,
            Self::AngleToTime(ratio) => value * ratio * DAY_S / CIRCLE,
            Self::TimeToAngle(ratio) => value * ratio * CIRCLE / DAY_S,
        }
    }
}

/// `Quantum<Double>::convert` from `unit` to `target` (SI base units for
/// `None`): how each value scales, and the new unit.
pub fn conversion(unit: &Unit, target: Option<&Unit>) -> Result<(Scaling, Unit), QuantumError> {
    let mine = *unit.val();
    let theirs = target.map_or(UnitVal::NODIM, |target| *target.val());
    let target_unit = || target.cloned().unwrap_or_else(Unit::dimensionless);
    let angle = UnitDim::basis(Dimension::Angle);
    let time = UnitDim::basis(Dimension::Time);
    let ratio = mine.factor / theirs.factor;
    if mine.dim == theirs.dim {
        return Ok((Scaling::By(ratio), target_unit()));
    }
    if mine.dim == angle && theirs.dim == time {
        return Ok((Scaling::AngleToTime(ratio), target_unit()));
    }
    if mine.dim == time && theirs.dim == angle {
        return Ok((Scaling::TimeToAngle(ratio), target_unit()));
    }
    let remainder = mine / theirs;
    let dimensions = remainder.dim.to_string();
    let name = match target {
        Some(target) if !target.name().is_empty() => format!("{}.{dimensions}", target.name()),
        _ => dimensions,
    };
    Ok((Scaling::By(remainder.factor), casacore_unit(&name)?))
}

/// `Quantum::get(target)` of one value (`qa.convert`); SI base units for
/// `None`.
pub fn convert(value: &Quantity, target: Option<&Unit>) -> Result<Quantity, QuantumError> {
    let (scaling, unit) = conversion(value.unit(), target)?;
    Ok(Quantity::with_unit(scaling.apply(value.value()), unit))
}

fn inconsistent_units(source: &Unit, target: &Unit) -> QuantumError {
    QuantumError(format!(
        "From/to units not consistent. Cannot convert {} to {}",
        source.name(),
        target.name()
    ))
}

/// Return `Quantum::getValue` in a conformant unit, preserving its operation order.
///
/// Unlike [`convert`], casacore divides by the inverse unit ratio. The two
/// forms can differ by a floating-point rounding bit.
///
/// # Errors
///
/// Returns an error when the units have different dimensions.
pub fn get_conformant_value(value: &Quantity, target: &Unit) -> Result<f64, QuantumError> {
    if value.unit().val().dim != target.val().dim {
        return Err(inconsistent_units(value.unit(), target));
    }
    Ok(get_value(value, target))
}

/// Return casacore's `Quantum::getValue(target)` without requiring conformant
/// dimensions. Angle/time and frequency/wavelength use casacore's special
/// conversions; other mismatched dimensions use the unit-factor ratio.
#[must_use]
pub fn get_value(value: &Quantity, target: &Unit) -> f64 {
    let mut result = [value.value()];
    get_values_in_place(&mut result, value.unit(), target, false)
        .expect("unrestricted getValue accepts every unit pair");
    result[0]
}

/// Apply casacore's `Quantum::getValue(target, requireConform)` to values
/// sharing one unit. Unlike [`get_conformant_value`], this permits angle/time
/// and frequency/wavelength conversions even when `require_conform` is true.
///
/// # Errors
///
/// If `require_conform` is true, other dimensional mismatches return an
/// error without modifying the values.
#[inline]
pub fn get_values_in_place(
    values: &mut [f64],
    unit: &Unit,
    target: &Unit,
    require_conform: bool,
) -> Result<(), QuantumError> {
    let source = unit.val();
    let destination = target.val();
    let mut inverse = destination.factor / source.factor;
    let angle = UnitDim::basis(Dimension::Angle);
    let time = UnitDim::basis(Dimension::Time);
    let length = UnitDim::basis(Dimension::Length);
    let frequency = time.pow(-1);
    if source.dim == angle && destination.dim == time {
        inverse *= CIRCLE / DAY_S;
    } else if source.dim == time && destination.dim == angle {
        inverse *= DAY_S / CIRCLE;
    } else if (source.dim == frequency && destination.dim == length)
        || (source.dim == length && destination.dim == frequency)
    {
        for value in values {
            *value = SPEED_OF_LIGHT_M_S / *value / source.factor / destination.factor;
        }
        return Ok(());
    } else if require_conform && source.dim != destination.dim {
        return Err(inconsistent_units(unit, target));
    }
    // Skip an identity pass on arrays. For one scalar, divide directly.
    if values.len() == 1 || inverse != 1.0 {
        for value in values {
            *value /= inverse;
        }
    }
    Ok(())
}

/// casacore's `Quantum::operator+`: the second value in the first's unit,
/// added (`qa.add`).
pub fn add(left: &Quantity, right: &Quantity) -> Result<Quantity, QuantumError> {
    sum(left, right, false)
}

/// casacore's `Quantum::operator-` (`qa.sub`).
pub fn sub(left: &Quantity, right: &Quantity) -> Result<Quantity, QuantumError> {
    sum(left, right, true)
}

fn sum(left: &Quantity, right: &Quantity, subtract: bool) -> Result<Quantity, QuantumError> {
    if left.unit().val().dim != right.unit().val().dim {
        return Err(QuantumError(format!(
            "Quantum::operator{} unequal units '{}, '{}'",
            if subtract { '-' } else { '+' },
            left.unit().name(),
            right.unit().name()
        )));
    }
    // `other.getValue(qUnit)`: divided by the ratio of the unit factors.
    let right = right.value() / (left.unit().val().factor / right.unit().val().factor);
    let value = if subtract {
        left.value() - right
    } else {
        left.value() + right
    };
    Ok(Quantity::with_unit(value, left.unit().clone()))
}

/// casacore's `Quantum::operator*` (`qa.mul`).
pub fn mul(left: &Quantity, right: &Quantity) -> Result<Quantity, QuantumError> {
    product(left, right, false)
}

/// casacore's `Quantum::operator/` (`qa.div`).
pub fn div(left: &Quantity, right: &Quantity) -> Result<Quantity, QuantumError> {
    product(left, right, true)
}

fn product(left: &Quantity, right: &Quantity, divide: bool) -> Result<Quantity, QuantumError> {
    let (mine, theirs) = (left.unit().name(), right.unit().name());
    let value = if divide {
        left.value() / right.value()
    } else {
        left.value() * right.value()
    };
    let unit = if theirs.is_empty() {
        left.unit().clone()
    } else if mine.is_empty() {
        if divide {
            casacore_unit(&format!("({theirs})-1"))?
        } else {
            right.unit().clone()
        }
    } else if divide {
        casacore_unit(&format!("{mine}/({theirs})"))?
    } else {
        casacore_unit(&format!("{mine}.{theirs}"))?
    };
    Ok(Quantity::with_unit(value, unit))
}

/// casacore's `MVAngle(Quantity)`: radians of an angle, or of a time at 360
/// degrees a day.
pub fn mvangle_radians(value: &Quantity) -> Result<f64, QuantumError> {
    let base = value.get_si_value();
    let dim = value.unit().val().dim;
    if dim == UnitDim::basis(Dimension::Angle) {
        Ok(base)
    } else if dim == UnitDim::basis(Dimension::Time) {
        Ok(base * (CIRCLE / DAY_S))
    } else {
        Err(QuantumError(format!(
            "Quantum::assure non-conforming unit type '{}'",
            value.unit().name()
        )))
    }
}

/// casacore's `MVAngle::operator()(norm)`: `radians` moved by whole turns
/// into `[norm, norm + 1)` turns, but only when it lies outside them, so an
/// angle already inside is left exactly as it is.
pub fn mvangle_normalized(radians: f64, norm: f64) -> f64 {
    let t = radians / CIRCLE - norm;
    if t < 0.0 || t >= 1.0 {
        radians - t.floor() * CIRCLE
    } else {
        radians
    }
}

/// `value` as a C++ `ostream` writes a `double` by default: six significant
/// digits, in fixed or scientific notation as `%g` chooses, without
/// trailing zeros (`3.14159`, `6.37358e+06`, `58849`).
pub fn stream_double(value: f64) -> String {
    stream_double_precision(value, 6)
}

/// `value` as a C++ `ostream` writes a `double` with `precision` significant
/// digits (`std::setprecision(precision)`), in fixed or scientific notation
/// as `%g` chooses, without trailing zeros.
pub fn stream_double_precision(value: f64, precision: usize) -> String {
    let precision = precision.max(1);
    if value == 0.0 {
        return if value.is_sign_negative() { "-0" } else { "0" }.to_string();
    }
    if !value.is_finite() {
        return if value.is_nan() {
            "nan".to_string()
        } else if value > 0.0 {
            "inf".to_string()
        } else {
            "-inf".to_string()
        };
    }
    let scientific = format!("{:.*e}", precision - 1, value);
    let (mantissa, exponent) = scientific.split_once('e').expect("Rust writes an exponent");
    let exponent: i32 = exponent.parse().expect("Rust writes an integer exponent");
    let trim = |digits: &str| {
        if digits.contains('.') {
            digits
                .trim_end_matches('0')
                .trim_end_matches('.')
                .to_string()
        } else {
            digits.to_string()
        }
    };
    if exponent < -4 || i32::try_from(precision).is_ok_and(|p| exponent >= p) {
        let sign = if exponent < 0 { '-' } else { '+' };
        format!("{}e{sign}{:02}", trim(mantissa), exponent.abs())
    } else {
        let decimals = if exponent >= 0 {
            (precision - 1).saturating_sub(exponent as usize)
        } else {
            (precision - 1).saturating_add(exponent.unsigned_abs() as usize)
        };
        trim(&format!("{value:.decimals$}"))
    }
}

/// casatools' `qa.formxxx(value, format, prec)` (`ang_as_formatted_str`):
/// an angle or time as `hms` (`MVAngle::TIME`, `6 + prec` digits), `dms`
/// (`MVAngle::ANGLE` after normalising into [−180°, 180°), `7 + prec`
/// digits), or `deg`, `rad` and `+deg` as a C++ stream writes the number
/// (normalised into [−180°, 180°), or into [0°, 360°) for `+deg`).
/// `Ok(None)` for any other format, which CASA answers with an empty string
/// and a warning. The format's case is ignored.
pub fn formxxx(
    value: &Quantity,
    format: &str,
    precision: i64,
) -> Result<Option<String>, QuantumError> {
    let radians = mvangle_radians(value)?;
    // casacore's `Int ndig = 6 + precision`; clamp negative counts to 0
    // (`STREAM_PRECISION`) instead of wrapping to `u32::MAX` (which would
    // request a ~4 GiB formatted string), and bound huge positive counts
    // below `f64` overflow.
    let digits = |extra: i64| {
        precision
            .saturating_add(6)
            .saturating_add(extra)
            .clamp(0, MAX_FORMXXX_DIGITS) as u32
    };
    // `MVAngle::degree()` divides by `C::degree` (π/180).
    let degrees = |radians: f64| radians / (std::f64::consts::PI / 180.0);
    let out = match format.to_ascii_lowercase().as_str() {
        "dms" => format_angle(mvangle_normalized(radians, -0.5), ANGLE, digits(1)),
        "hms" => format_angle(radians, TIME, digits(0)),
        "deg" => stream_double(degrees(mvangle_normalized(radians, -0.5))),
        "rad" => stream_double(mvangle_normalized(radians, -0.5)),
        "+deg" => stream_double(degrees(mvangle_normalized(radians, 0.0))),
        _ => return Ok(None),
    };
    Ok(Some(out))
}

/// casatools' `qa.tos(value, prec)`: the value in fixed notation with
/// `prec` decimals (C++'s default six for a negative one), then the unit.
pub fn tos(value: &Quantity, precision: i64) -> String {
    let decimals = usize::try_from(precision).unwrap_or(6);
    format!("{:.decimals$}{}", value.value(), value.unit().name())
}

#[cfg(test)]
#[path = "casacore_tests.rs"]
mod tests;

/// Convert a frequency, period, angular rate, wavelength, wavenumber or
/// energy to Hz using casacore’s `MVFrequency::makeF` conventions.
///
/// For compatibility, the impulse branch accepts mass times length (`kg.m`)
/// and rejects physical momentum (`kg.m/s`). For a photon of momentum `p`,
/// supply its energy `p * c` in joules.
pub fn frequency_hz(quantity: &Quantity) -> Option<f64> {
    let unit = quantity.unit().val();
    let (value, factor) = (quantity.value(), unit.factor);
    let basis = UnitDim::basis;
    let time = basis(Dimension::Time);
    let length = basis(Dimension::Length);
    let energy = basis(Dimension::Mass) * length * length / time / time;
    let momentum = basis(Dimension::Mass) * length;
    let dim = unit.dim;
    if dim == time {
        Some(1.0 / factor / value)
    } else if dim == UnitDim::NODIM / time {
        Some(value * factor)
    } else if dim == basis(Dimension::Angle) / time {
        Some(value * (factor / std::f64::consts::PI / 2.0))
    } else if dim == length {
        Some(SPEED_OF_LIGHT_M_S / factor / value)
    } else if dim == UnitDim::NODIM / length {
        Some(value * (SPEED_OF_LIGHT_M_S * factor / std::f64::consts::PI / 2.0))
    } else if dim == energy {
        Some(value * (factor / PLANCK_J_S))
    } else if dim == momentum {
        Some(value * (factor * SPEED_OF_LIGHT_M_S / PLANCK_J_S))
    } else {
        None
    }
}

#[cfg(test)]
mod regression_tests {
    use super::*;

    #[test]
    fn formxxx_handles_extreme_negative_and_positive_precisions_without_oom_or_panic() {
        let hms = Quantity::read("12h").unwrap();
        let dms = Quantity::read("10deg").unwrap();

        for prec in [-7, -8, -100, i64::MIN] {
            assert_eq!(
                formxxx(&hms, "hms", prec).unwrap().as_deref(),
                Some("12:00:00"),
                "hms prec={prec}"
            );
            assert_eq!(
                formxxx(&dms, "dms", prec).unwrap().as_deref(),
                Some("+010.00.00"),
                "dms prec={prec}"
            );
        }

        // Preserve existing negative precisions where 6 + prec (+ extra) > 0.
        assert_eq!(formxxx(&hms, "hms", -5).unwrap().as_deref(), Some("12::"));
        assert_eq!(
            formxxx(&hms, "hms", -6).unwrap().as_deref(),
            Some("12:00:00")
        );
        assert_eq!(formxxx(&dms, "dms", -6).unwrap().as_deref(), Some("+010.."));
        assert_eq!(
            formxxx(&dms, "dms", -7).unwrap().as_deref(),
            Some("+010.00.00")
        );

        // Huge positive precisions clamp without overflowing i64 or allocating GiB.
        for prec in [300, 10_000, i64::MAX] {
            let formatted = formxxx(&hms, "hms", prec).unwrap().unwrap();
            assert!(
                formatted.starts_with("12:00:00.") || formatted.starts_with("11:59:59."),
                "{prec}: {formatted}"
            );
            assert!(!formatted.contains("NaN"), "{prec}: {formatted}");
            assert!(formatted.len() < 400, "{prec}: len={}", formatted.len());
        }
    }

    #[test]
    fn frequency_hz_covers_all_mvfrequency_dimensions() {
        assert_eq!(frequency_hz(&Quantity::read("2GHz").unwrap()), Some(2.0e9));
        assert_eq!(frequency_hz(&Quantity::read("0.5s").unwrap()), Some(2.0));
        let omega = Quantity::new(CIRCLE, "rad/s").unwrap();
        assert!((frequency_hz(&omega).unwrap() - 1.0).abs() < 1e-12);
        let lambda = Quantity::new(1.0, "m").unwrap();
        assert_eq!(frequency_hz(&lambda), Some(SPEED_OF_LIGHT_M_S));
        let wavenumber = Quantity::new(CIRCLE, "m-1").unwrap();
        assert!((frequency_hz(&wavenumber).unwrap() - SPEED_OF_LIGHT_M_S).abs() < 1e-6);
        let energy = Quantity::new(PLANCK_J_S, "J").unwrap();
        assert!((frequency_hz(&energy).unwrap() - 1.0).abs() < 1e-12);
        let impulse = Quantity::new(PLANCK_J_S / SPEED_OF_LIGHT_M_S, "kg.m").unwrap();
        assert!((frequency_hz(&impulse).unwrap() - 1.0).abs() < 1e-12);
        assert_eq!(frequency_hz(&Quantity::new(1.0, "kg.m/s").unwrap()), None);
        assert_eq!(frequency_hz(&Quantity::new(1.0, "Jy").unwrap()), None);
    }
}
