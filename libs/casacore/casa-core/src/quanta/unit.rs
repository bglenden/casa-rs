// SPDX-License-Identifier: LGPL-3.0-or-later
//! The validated unit type.
//!
//! [`Unit`] wraps a unit name string with its pre-parsed [`UnitVal`],
//! providing a zero-cost way to carry unit metadata through computations.
//! It is the Rust counterpart of C++ `casa::Unit`.

use std::fmt;
use std::str::FromStr;

use crate::quanta::error::UnitError;
use crate::quanta::parser::{parse_unit, parse_unit_with_definitions};
use crate::quanta::unit_val::UnitVal;

/// A validated unit: a name string paired with its resolved [`UnitVal`].
///
/// Parsing is performed once at construction time. The resolved value
/// (scale factor and dimensions) is cached for efficient arithmetic
/// and conversion.
///
/// Corresponds to C++ `casa::Unit`.
///
/// # Examples
///
/// ```
/// use casa_core::quanta::Unit;
///
/// let km = Unit::new("km").unwrap();
/// assert_eq!(km.name(), "km");
/// assert!((km.val().factor - 1e3).abs() < 1e-10);
/// ```
#[derive(Debug, Clone)]
pub struct Unit {
    name: String,
    val: UnitVal,
}

impl Unit {
    /// Creates a new `Unit` by parsing the given unit string.
    ///
    /// Returns `Err(UnitError)` if the string is not a valid unit expression.
    pub fn new(s: &str) -> Result<Self, UnitError> {
        let val = if needs_normalization(s) {
            parse_unit(&normalized_parse_target(&normalize(s, true)))?
        } else {
            match parse_unit(s) {
                Ok(value) => value,
                Err(_) => parse_unit(&normalized_parse_target(&normalize(s, true)))?,
            }
        };
        Ok(Self {
            name: s.to_owned(),
            val,
        })
    }

    /// Creates a `Unit` directly from a name and pre-computed [`UnitVal`].
    pub(crate) fn from_parts(name: String, val: UnitVal) -> Self {
        Self { name, val }
    }

    /// Like casacore Unit::check, resolve the value before removing explicit
    /// power markers from the displayed name. MS^02 and MS02 display alike
    /// but have different dimensions and must use different cache keys.
    pub(super) fn from_casa(input: &str) -> Result<Self, UnitError> {
        let mut name = normalize(input, true);
        let val = parse_unit(&normalized_parse_target(&name))?;
        if name.contains('^') {
            name.retain(|ch| ch != '^');
        }
        Ok(Self { name, val })
    }

    /// Parse a unit using local definitions before looking up global units.
    /// The local meanings apply only to this parse and are not cached.
    /// # Errors
    /// Returns an error if the unit expression cannot be parsed.
    pub fn with_local_definitions(
        name: &str,
        definitions: &[(&str, UnitVal)],
    ) -> Result<Self, UnitError> {
        let val = if needs_normalization(name) {
            let normalized = normalize(name, true);
            parse_unit_with_definitions(&normalized_parse_target(&normalized), definitions)?
        } else {
            parse_unit_with_definitions(name, definitions).or_else(|_| {
                let normalized = normalize(name, true);
                parse_unit_with_definitions(&normalized_parse_target(&normalized), definitions)
            })?
        };
        Ok(Self {
            name: name.to_owned(),
            val,
        })
    }

    /// Returns the unit name as originally provided.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Returns the resolved unit value (factor + dimensions).
    pub fn val(&self) -> &UnitVal {
        &self.val
    }

    /// Returns `true` if this unit is dimensionally conformant with `other`.
    pub fn conformant(&self, other: &Unit) -> bool {
        self.val.conformant(&other.val)
    }

    /// Creates a dimensionless unit (empty name, factor 1).
    pub fn dimensionless() -> Self {
        Self {
            name: String::new(),
            val: UnitVal::NODIM,
        }
    }
}

fn needs_normalization(input: &str) -> bool {
    input.bytes().any(|b| matches!(b, b'*' | b' ')) || input.contains("//") || input.contains("/.")
}

fn normalized_parse_target(normalized: &str) -> std::borrow::Cow<'_, str> {
    if normalized.contains("//") {
        std::borrow::Cow::Owned(normalized.replace("//", "."))
    } else {
        std::borrow::Cow::Borrowed(normalized)
    }
}

/// Canonicalize the spelling of a casacore unit expression.
///
/// This mirrors the two spelling passes in `Unit::check`; it does not
/// validate the expression, so callers should also parse it with [`Unit`].
#[must_use]
pub fn normalize_casa_unit_name(input: &str) -> String {
    normalize(input, false)
}

fn normalize(input: &str, keep_powers: bool) -> String {
    let mut chars = input.chars().peekable();
    let mut first = String::with_capacity(input.len());
    while let Some(ch) = chars.next() {
        match ch {
            '^' | '*' if ch == '^' || chars.next_if_eq(&'*').is_some() => {
                if keep_powers {
                    first.push('^');
                }
            }
            '*' => first.push('.'),
            ' ' => {
                let mut separator = '.';
                while matches!(chars.peek(), Some(' ' | '/')) {
                    if chars.next() == Some('/') {
                        separator = '/';
                    }
                }
                first.push(separator);
            }
            '/' if chars.peek() == Some(&'/') => {
                chars.next();
                first.push('.');
            }
            _ => first.push(ch),
        }
    }
    let first = first.trim_matches('.');
    let mut chars = first.chars().peekable();
    let mut output = String::with_capacity(first.len());
    while let Some(ch) = chars.next() {
        if ch == '.' {
            let mut separator = '.';
            while matches!(chars.peek(), Some('.' | '/')) {
                if chars.next() == Some('/') {
                    separator = '/';
                }
            }
            output.push(separator);
        } else {
            output.push(ch);
        }
    }
    output
}

impl FromStr for Unit {
    type Err = UnitError;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::new(s)
    }
}

impl fmt::Display for Unit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.name)
    }
}

impl PartialEq for Unit {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name && self.val == other.val
    }
}

impl Eq for Unit {}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::quanta::dim::Dimension;

    #[test]
    fn local_brightness_area_definitions_do_not_change_global_units() {
        let ordinary = Unit::new("Jy/beam").unwrap();
        let angle = UnitVal::ANGLE.pow(2);
        let contextual =
            Unit::with_local_definitions("Jy/beam", &[("beam", UnitVal::new(2e-10, angle.dim))])
                .unwrap();
        let jy = Unit::new("Jy").unwrap();
        assert_eq!(contextual.val().dim * angle.dim, jy.val().dim);
        assert!((contextual.val().factor / jy.val().factor - 5e9).abs() < 1e-6);
        let afterward = Unit::new("Jy/beam").unwrap();
        assert_eq!(ordinary.val().dim, afterward.val().dim);
        assert_eq!(ordinary.val().factor, afterward.val().factor);
    }

    #[test]
    fn unit_equality_compares_resolved_value_not_only_name() {
        let angle = UnitVal::ANGLE.pow(2).dim;
        let area_a =
            Unit::with_local_definitions("Jy/beam", &[("beam", UnitVal::new(1e-10, angle))])
                .unwrap();
        let area_b =
            Unit::with_local_definitions("Jy/beam", &[("beam", UnitVal::new(5e-10, angle))])
                .unwrap();
        let global = Unit::new("Jy/beam").unwrap();
        assert_ne!(area_a, area_b);
        assert_ne!(area_a, global);
        assert_eq!(
            area_a,
            Unit::with_local_definitions("Jy/beam", &[("beam", UnitVal::new(1e-10, angle))])
                .unwrap()
        );
    }

    #[test]
    fn from_casa_and_new_accept_double_slash_via_dot_separator() {
        let casa = Unit::from_casa("m/./s").unwrap();
        assert_eq!(casa.name(), "m//s");
        assert_eq!(casa.val().dim, (UnitVal::LENGTH * UnitVal::TIME).dim);
        let u = Unit::new("m/./s").unwrap();
        assert_eq!(u.val().dim, (UnitVal::LENGTH * UnitVal::TIME).dim);
    }

    #[test]
    fn contextual_prefixes_and_powers_ignore_cached_ordinary_units() {
        let angular_area = UnitVal::new(2e-10, UnitVal::ANGLE.pow(2).dim);
        let definitions = [("pixel", angular_area)];
        let before = Unit::with_local_definitions("Jy/mpixel2", &definitions).unwrap();
        Unit::new("mpixel").unwrap();
        Unit::new("mpixel2").unwrap();
        let after = Unit::with_local_definitions("Jy/mpixel2", &definitions).unwrap();
        let jy = Unit::new("Jy").unwrap();
        let expected = *jy.val() / UnitVal::new(2e-13, angular_area.dim).pow(2);
        assert_eq!(before.val().dim, expected.dim);
        assert_eq!(before.val().factor, expected.factor);
        assert_eq!(after.val().dim, before.val().dim);
        assert_eq!(after.val().factor, before.val().factor);
    }

    #[test]
    fn casacore_unit_spelling_is_available_to_all_consumers() {
        for (source, expected) in [
            (" Jy / beam ", "Jy/beam"),
            ("Jy beam-1", "Jy.beam-1"),
            ("Jy**2", "Jy2"),
            ("Jy^2", "Jy2"),
            ("  ", ""),
        ] {
            assert_eq!(normalize_casa_unit_name(source), expected);
        }
    }

    #[test]
    fn unit_new_base() {
        let m = Unit::new("m").unwrap();
        assert_eq!(m.name(), "m");
        assert_eq!(m.val().factor, 1.0);
        assert_eq!(m.val().dim.get(Dimension::Length), 1);
    }

    #[test]
    fn unit_from_str() {
        let u: Unit = "km/s".parse().unwrap();
        assert_eq!(u.name(), "km/s");
    }

    #[test]
    fn unit_display() {
        let u = Unit::new("Jy/beam").unwrap();
        assert_eq!(format!("{u}"), "Jy/beam");
    }

    #[test]
    fn unit_conformant() {
        let m = Unit::new("m").unwrap();
        let km = Unit::new("km").unwrap();
        let s = Unit::new("s").unwrap();
        assert!(m.conformant(&km));
        assert!(!m.conformant(&s));
    }

    #[test]
    fn unit_invalid() {
        assert!(Unit::new("xyzzy").is_err());
    }
}
