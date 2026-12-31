// SPDX-License-Identifier: LGPL-3.0-or-later
//! Quantity: a value with a unit.
//!
//! [`Quantity`] pairs an `f64` value with a [`Unit`], providing arithmetic
//! and conversion operations.  It is the Rust counterpart of C++
//! `casa::Quantum<Double>` (a.k.a. `Quantity`).

use std::fmt;
use std::ops;
use std::str::FromStr;

use crate::quanta::error::UnitError;
use crate::quanta::registry_data::PREFIXES;
use crate::quanta::unit::Unit;

/// A value with an associated unit.
///
/// `Quantity` is `Quantum<f64>` — the most common specialisation in casacore.
/// Arithmetic operations follow dimensional analysis rules:
///
/// - **Add/Sub** require conformant units and auto-convert to the left operand's unit.
/// - **Mul/Div** combine dimensions freely.
/// - Scalar `f64` multiplication/division preserves the unit.
///
/// # Examples
///
/// ```
/// use casa_core::quanta::Quantity;
///
/// let d = Quantity::new(1.5, "km").unwrap();
/// let t = Quantity::new(3.0, "s").unwrap();
/// let v = &d / &t;
/// assert_eq!(v.unit().name(), "km/s");
/// ```
#[derive(Debug, Clone)]
pub struct Quantity {
    value: f64,
    unit: Unit,
}

impl Quantity {
    /// Creates a new `Quantity` from a value and a unit string.
    pub fn new(value: f64, unit: &str) -> Result<Self, UnitError> {
        Ok(Self {
            value,
            unit: Unit::new(unit)?,
        })
    }

    /// Creates a `Quantity` from a value and a pre-parsed [`Unit`].
    pub fn with_unit(value: f64, unit: Unit) -> Self {
        Self { value, unit }
    }

    /// Creates a dimensionless quantity.
    pub fn dimensionless(value: f64) -> Self {
        Self {
            value,
            unit: Unit::dimensionless(),
        }
    }

    /// Returns the numeric value in the current unit.
    pub fn value(&self) -> f64 {
        self.value
    }

    /// Returns a reference to the unit.
    pub fn unit(&self) -> &Unit {
        &self.unit
    }

    /// Converts this quantity to the target unit, returning a new `Quantity`.
    ///
    /// Returns `Err(UnitError::NonConformant)` if the units are not
    /// dimensionally compatible.
    pub fn convert(&self, target: &Unit) -> Result<Quantity, UnitError> {
        let v = self.get_value_in(target)?;
        Ok(Quantity {
            value: v,
            unit: target.clone(),
        })
    }

    /// Returns the numeric value expressed in the given target unit.
    ///
    /// Returns `Err(UnitError::NonConformant)` if the units are not
    /// dimensionally compatible.
    pub fn get_value_in(&self, target: &Unit) -> Result<f64, UnitError> {
        let src = self.unit.val();
        let dst = target.val();
        if !src.conformant(dst) {
            return Err(UnitError::NonConformant {
                lhs: self.unit.name().to_owned(),
                rhs: target.name().to_owned(),
            });
        }
        Ok(scale_by_factor(self.value, src.factor, dst.factor))
    }

    /// Returns the value in SI base units.
    pub fn get_si_value(&self) -> f64 {
        self.value * self.unit.val().factor
    }

    /// Chooses a conformant display quantity using SI prefixes when possible.
    ///
    /// This is a presentation helper built on the quanta unit system. It uses
    /// the shared prefix table plus conformant unit conversion and prefers a
    /// numeric magnitude in the readable range `[1, 1000)`.
    pub fn auto_scaled(&self) -> Result<Quantity, UnitError> {
        let Some(target) = auto_display_unit_for(self) else {
            return Ok(self.clone());
        };
        self.convert(&target)
    }

    fn compare_values(&self, other: &Self) -> Option<(f64, f64)> {
        let src = self.unit.val();
        let dst = other.unit.val();
        if !src.conformant(dst) {
            return None;
        }
        if src.factor == dst.factor {
            return Some((self.value, other.value));
        }
        let src_abs = src.factor.abs();
        let dst_abs = dst.factor.abs();
        if src_abs > dst_abs || (src_abs == dst_abs && src.factor >= dst.factor) {
            Some((
                self.value,
                scale_by_factor(other.value, dst.factor, src.factor),
            ))
        } else {
            Some((
                scale_by_factor(self.value, src.factor, dst.factor),
                other.value,
            ))
        }
    }
}

fn scale_by_factor(value: f64, src_factor: f64, dst_factor: f64) -> f64 {
    if src_factor == dst_factor {
        return value;
    }
    let ratio = src_factor / dst_factor;
    if ratio.is_finite() && ratio != 0.0 {
        value * ratio
    } else {
        value * src_factor / dst_factor
    }
}

fn approx_eq(a: f64, b: f64) -> bool {
    if a == b {
        return true;
    }
    if !a.is_finite() || !b.is_finite() {
        return false;
    }
    let scale = a.abs().max(b.abs());
    (a - b).abs() <= 4.0 * f64::EPSILON * scale
}

impl fmt::Display for Quantity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.unit.name().is_empty() {
            write!(f, "{}", self.value)
        } else {
            write!(f, "{} {}", self.value, self.unit)
        }
    }
}

fn numeric_prefix_len(s: &str) -> usize {
    let bytes = s.as_bytes();
    let mut pos = 0;
    if matches!(bytes.get(pos), Some(b'+' | b'-')) {
        pos += 1;
    }
    let digits_start = pos;
    while bytes.get(pos).is_some_and(u8::is_ascii_digit) {
        pos += 1;
    }
    let mut has_digits = pos > digits_start;
    if bytes.get(pos) == Some(&b'.') {
        let frac_start = pos + 1;
        let mut frac_end = frac_start;
        while bytes.get(frac_end).is_some_and(u8::is_ascii_digit) {
            frac_end += 1;
        }
        if has_digits || frac_end > frac_start {
            pos = frac_end;
            has_digits = true;
        }
    }
    if !has_digits {
        return 0;
    }
    // Consume scientific exponent only when followed by `[+-]? digits`, so units
    // starting with `e`/`E` (e.g. `1eV`, `5erg`, `1EHz`, `1.5e-3eV`) stay intact.
    if matches!(bytes.get(pos), Some(b'e' | b'E')) {
        let mut exp_pos = pos + 1;
        if matches!(bytes.get(exp_pos), Some(b'+' | b'-')) {
            exp_pos += 1;
        }
        let exp_digits_start = exp_pos;
        while bytes.get(exp_pos).is_some_and(u8::is_ascii_digit) {
            exp_pos += 1;
        }
        if exp_pos > exp_digits_start {
            pos = exp_pos;
        }
    }
    pos
}

impl FromStr for Quantity {
    type Err = UnitError;
    /// Parses a string like `"2.73 km/s"` or `"1eV"` into a `Quantity`.
    ///
    /// If no unit is present, the quantity is dimensionless.
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let s = s.trim();
        let split = numeric_prefix_len(s);
        let num_str = s[..split].trim();
        let unit_str = s[split..].trim();

        let value: f64 = num_str.parse().map_err(|_| UnitError::InvalidUnit {
            input: s.to_owned(),
        })?;

        if unit_str.is_empty() {
            Ok(Self::dimensionless(value))
        } else {
            Self::new(value, unit_str)
        }
    }
}

fn auto_display_unit_for(quantity: &Quantity) -> Option<Unit> {
    let original = quantity.unit();
    let original_name = original.name();
    if original_name.is_empty() || !quantity.value.is_finite() || quantity.value == 0.0 {
        return Some(original.clone());
    }

    let base_name =
        strip_leading_si_prefix(original_name, original).unwrap_or_else(|| original_name.into());
    let mut best_unit: Option<Unit> = None;
    let mut best_score = f64::INFINITY;

    let mut consider = |unit: Unit| {
        if !unit.conformant(original) {
            return;
        }
        let score = auto_display_score(quantity, &unit);
        if best_unit.is_none() || score < best_score {
            best_score = score;
            best_unit = Some(unit);
        }
    };

    consider(original.clone());
    if base_name != original_name
        && let Ok(unit) = Unit::with_local_definitions(&base_name, &[])
    {
        consider(unit);
    }
    let mut candidate = String::with_capacity(base_name.len() + 2);
    for &(prefix, factor, _) in PREFIXES {
        let exponent = factor.abs().log10().round() as i32;
        if exponent % 3 != 0 {
            continue;
        }
        candidate.clear();
        candidate.push_str(prefix);
        candidate.push_str(&base_name);
        if candidate == original_name {
            continue;
        }
        // Parse without polluting the process-wide unit cache with unused prefixes.
        if let Ok(unit) = Unit::with_local_definitions(&candidate, &[]) {
            consider(unit);
        }
    }
    best_unit
}

fn strip_leading_si_prefix(unit_name: &str, full_unit: &Unit) -> Option<String> {
    // Check 2-char prefixes (`da`) before 1-char prefixes without sorting/allocating.
    for target_len in [2usize, 1] {
        for &(prefix, _, _) in PREFIXES {
            if prefix.len() != target_len {
                continue;
            }
            let Some(rest) = unit_name.strip_prefix(prefix) else {
                continue;
            };
            if rest.is_empty() {
                continue;
            }
            if let Ok(rest_unit) = Unit::with_local_definitions(rest, &[])
                && rest_unit.conformant(full_unit)
            {
                return Some(rest.to_string());
            }
        }
    }
    None
}

fn auto_display_score(quantity: &Quantity, unit: &Unit) -> f64 {
    let abs_value = quantity
        .get_value_in(unit)
        .ok()
        .map(f64::abs)
        .unwrap_or(f64::INFINITY);
    if !abs_value.is_finite() {
        return f64::INFINITY;
    }
    let preferred_penalty = if (1.0..1000.0).contains(&abs_value) {
        0.0
    } else {
        10.0
    };
    preferred_penalty + (abs_value.log10() - 1.0).abs()
}

// ── Arithmetic with another Quantity ──

impl ops::Add for &Quantity {
    type Output = Quantity;
    /// Adds two quantities, converting the RHS to the LHS unit.
    ///
    /// # Panics
    ///
    /// Panics if the units are not conformant.
    fn add(self, rhs: &Quantity) -> Quantity {
        let rhs_val = rhs
            .get_value_in(&self.unit)
            .expect("non-conformant units in Quantity addition");
        Quantity {
            value: self.value + rhs_val,
            unit: self.unit.clone(),
        }
    }
}

impl ops::Sub for &Quantity {
    type Output = Quantity;
    /// Subtracts two quantities, converting the RHS to the LHS unit.
    ///
    /// # Panics
    ///
    /// Panics if the units are not conformant.
    fn sub(self, rhs: &Quantity) -> Quantity {
        let rhs_val = rhs
            .get_value_in(&self.unit)
            .expect("non-conformant units in Quantity subtraction");
        Quantity {
            value: self.value - rhs_val,
            unit: self.unit.clone(),
        }
    }
}

impl ops::Mul for &Quantity {
    type Output = Quantity;
    /// Multiplies two quantities, combining their units directly without
    /// losing local definitions or re-parsing through the global registry.
    fn mul(self, rhs: &Quantity) -> Quantity {
        let unit = if rhs.unit.name().is_empty() && *rhs.unit.val() == crate::quanta::UnitVal::NODIM
        {
            self.unit.clone()
        } else if self.unit.name().is_empty() && *self.unit.val() == crate::quanta::UnitVal::NODIM {
            rhs.unit.clone()
        } else {
            let name = if rhs.unit.name().is_empty() {
                self.unit.name().to_owned()
            } else if self.unit.name().is_empty() {
                rhs.unit.name().to_owned()
            } else {
                format!("{}.{}", self.unit.name(), rhs.unit.name())
            };
            Unit::from_parts(name, *self.unit.val() * *rhs.unit.val())
        };
        Quantity {
            value: self.value * rhs.value,
            unit,
        }
    }
}

impl ops::Div for &Quantity {
    type Output = Quantity;
    /// Divides two quantities, parenthesizing compound denominators and
    /// combining unit values directly.
    fn div(self, rhs: &Quantity) -> Quantity {
        let unit = if rhs.unit.name().is_empty() && *rhs.unit.val() == crate::quanta::UnitVal::NODIM
        {
            self.unit.clone()
        } else {
            let rhs_name = rhs.unit.name();
            let name = if rhs_name.is_empty() {
                self.unit.name().to_owned()
            } else if self.unit.name().is_empty() {
                format!("({rhs_name})-1")
            } else if rhs_name.contains(['.', '/', ' ', '*']) {
                format!("{}/({rhs_name})", self.unit.name())
            } else {
                format!("{}/{rhs_name}", self.unit.name())
            };
            Unit::from_parts(name, *self.unit.val() / *rhs.unit.val())
        };
        Quantity {
            value: self.value / rhs.value,
            unit,
        }
    }
}

// ── Scalar arithmetic ──

impl ops::Mul<f64> for &Quantity {
    type Output = Quantity;
    fn mul(self, rhs: f64) -> Quantity {
        Quantity {
            value: self.value * rhs,
            unit: self.unit.clone(),
        }
    }
}

impl ops::Mul<&Quantity> for f64 {
    type Output = Quantity;
    fn mul(self, rhs: &Quantity) -> Quantity {
        rhs * self
    }
}

impl ops::Div<f64> for &Quantity {
    type Output = Quantity;
    fn div(self, rhs: f64) -> Quantity {
        Quantity {
            value: self.value / rhs,
            unit: self.unit.clone(),
        }
    }
}

impl ops::Neg for &Quantity {
    type Output = Quantity;
    fn neg(self) -> Quantity {
        Quantity {
            value: -self.value,
            unit: self.unit.clone(),
        }
    }
}

// ── Comparison (auto-converting, symmetric, consistent) ──

impl PartialEq for Quantity {
    fn eq(&self, other: &Self) -> bool {
        self.compare_values(other)
            .is_some_and(|(a, b)| approx_eq(a, b))
    }
}

impl PartialOrd for Quantity {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        let (a, b) = self.compare_values(other)?;
        if approx_eq(a, b) {
            return Some(std::cmp::Ordering::Equal);
        }
        a.partial_cmp(&b)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::quanta::{Dimension, UnitVal};

    fn close(a: f64, b: f64, tol: f64) -> bool {
        let diff = (a - b).abs();
        let scale = a.abs().max(b.abs()).max(1e-30);
        diff / scale < tol
    }

    #[test]
    fn quantity_new() {
        let q = Quantity::new(2.73, "km").unwrap();
        assert_eq!(q.value(), 2.73);
        assert_eq!(q.unit().name(), "km");
    }

    #[test]
    fn quantity_convert() {
        let km = Quantity::new(1.0, "km").unwrap();
        let m_unit = Unit::new("m").unwrap();
        let m = km.convert(&m_unit).unwrap();
        assert!(close(m.value(), 1000.0, 1e-12));
    }

    #[test]
    fn quantity_convert_nonconformant() {
        let km = Quantity::new(1.0, "km").unwrap();
        let s_unit = Unit::new("s").unwrap();
        assert!(km.convert(&s_unit).is_err());
    }

    #[test]
    fn quantity_get_value_in() {
        let q = Quantity::new(2.5, "km").unwrap();
        let m_unit = Unit::new("m").unwrap();
        let val = q.get_value_in(&m_unit).unwrap();
        assert!(close(val, 2500.0, 1e-12));
    }

    #[test]
    fn quantity_get_value_in_avoids_intermediate_overflow_and_underflow() {
        let mpc = Unit::new("Mpc").unwrap();
        let pc = Unit::new("pc").unwrap();
        let huge = Quantity::with_unit(1e300, mpc.clone());
        assert_eq!(huge.get_value_in(&mpc).unwrap(), 1e300);
        assert!(close(huge.get_value_in(&pc).unwrap(), 1e306, 1e-12));

        let jy = Unit::new("Jy").unwrap();
        let mjy = Unit::new("mJy").unwrap();
        let tiny = Quantity::with_unit(1e-300, jy.clone());
        assert_eq!(tiny.get_value_in(&jy).unwrap(), 1e-300);
        assert!(close(tiny.get_value_in(&mjy).unwrap(), 1e-297, 1e-12));
    }

    #[test]
    fn quantity_add() {
        let a = Quantity::new(1.0, "km").unwrap();
        let b = Quantity::new(500.0, "m").unwrap();
        let c = &a + &b;
        assert!(close(c.value(), 1.5, 1e-12));
        assert_eq!(c.unit().name(), "km");
    }

    #[test]
    fn quantity_sub() {
        let a = Quantity::new(1.0, "km").unwrap();
        let b = Quantity::new(500.0, "m").unwrap();
        let c = &a - &b;
        assert!(close(c.value(), 0.5, 1e-12));
    }

    #[test]
    fn quantity_mul_scalar() {
        let a = Quantity::new(3.0, "m").unwrap();
        let b = &a * 2.0;
        assert!(close(b.value(), 6.0, 1e-12));
        assert_eq!(b.unit().name(), "m");
    }

    #[test]
    fn quantity_div_quantities() {
        let d = Quantity::new(1.5, "km").unwrap();
        let t = Quantity::new(3.0, "s").unwrap();
        let v = &d / &t;
        assert!(close(v.value(), 0.5, 1e-12));
        assert_eq!(v.unit().name(), "km/s");
    }

    #[test]
    fn quantity_div_parenthesizes_compound_denominators_and_preserves_dimensions() {
        let dist = Quantity::new(10.0, "m").unwrap();
        let vel = Quantity::new(2.0, "m/s").unwrap();
        let time = &dist / &vel;
        assert_eq!(time.unit().name(), "m/(m/s)");
        assert_eq!(time.unit().val().dim.get(Dimension::Time), 1);
        assert!(close(
            time.get_value_in(&Unit::new("s").unwrap()).unwrap(),
            5.0,
            1e-12
        ));

        let ratio = &vel / &vel;
        assert!(ratio.unit().val().dim.is_dimensionless());

        let energy = Quantity::new(10.0, "J").unwrap();
        let kms = Quantity::new(2.0, "km.s").unwrap();
        let res = &energy / &kms;
        assert_eq!(res.unit().name(), "J/(km.s)");
        assert_eq!(res.unit().val().dim.get(Dimension::Time), -3);
        assert_eq!(res.unit().val().dim.get(Dimension::Length), 1);
    }

    #[test]
    fn quantity_mul_div_preserve_local_definitions() {
        let area = UnitVal::new(2e-10, UnitVal::ANGLE.pow(2).dim);
        let local_u = Unit::with_local_definitions("Jy/beam", &[("beam", area)]).unwrap();
        let q_local = Quantity::with_unit(1.0, local_u);
        let scaled = &q_local * &Quantity::dimensionless(2.0);
        assert_eq!(scaled.unit().val(), q_local.unit().val());
        let divided = &q_local / &Quantity::new(2.0, "s").unwrap();
        assert_eq!(
            divided.unit().val().dim,
            q_local.unit().val().dim / UnitVal::TIME.dim
        );
    }

    #[test]
    fn quantity_from_str() {
        let q: Quantity = "2.73 km/s".parse().unwrap();
        assert!(close(q.value(), 2.73, 1e-12));
        assert_eq!(q.unit().name(), "km/s");
    }

    #[test]
    fn quantity_from_str_handles_units_starting_with_e() {
        for (input, expected_val, expected_unit) in [
            ("1eV", 1.0, "eV"),
            ("5erg", 5.0, "erg"),
            ("1EHz", 1.0, "EHz"),
            ("1.5e-3eV", 1.5e-3, "eV"),
            ("1e3erg/s", 1e3, "erg/s"),
        ] {
            let q: Quantity = input.parse().unwrap_or_else(|e| panic!("{input}: {e}"));
            assert!(close(q.value(), expected_val, 1e-12), "{input}");
            assert_eq!(q.unit().name(), expected_unit, "{input}");
        }
        assert!("1e".parse::<Quantity>().is_err());
    }

    #[test]
    fn quantity_from_str_no_unit() {
        let q: Quantity = "42".parse().unwrap();
        assert!(close(q.value(), 42.0, 1e-12));
        assert!(q.unit().name().is_empty());
    }

    #[test]
    fn quantity_display() {
        let q = Quantity::new(2.73, "km/s").unwrap();
        assert_eq!(format!("{q}"), "2.73 km/s");
    }

    #[test]
    fn quantity_partial_ord() {
        let a = Quantity::new(1.0, "km").unwrap();
        let b = Quantity::new(500.0, "m").unwrap();
        assert!(a > b);
    }

    #[test]
    fn quantity_eq_and_partial_ord_are_symmetric_consistent_and_scale_accurate() {
        let one_mjy_si = Quantity::new(1e-20, "W/m2/Hz").unwrap();
        let zero_si = Quantity::new(0.0, "W/m2/Hz").unwrap();
        assert_ne!(one_mjy_si, zero_si);
        assert!(one_mjy_si > zero_si);

        let a = Quantity::new(1e-17, "km").unwrap();
        let b = Quantity::new(0.0, "m").unwrap();
        assert_ne!(a, b);
        assert_ne!(b, a);
        assert!(a > b);
        assert!(b < a);

        let deg = Quantity::new(1.0, "deg").unwrap();
        let arcmin = Quantity::new(60.0, "arcmin").unwrap();
        assert_eq!(deg, arcmin);
        assert_eq!(arcmin, deg);
        assert_eq!(deg.partial_cmp(&arcmin), Some(std::cmp::Ordering::Equal));

        let inf = Quantity::new(f64::INFINITY, "m").unwrap();
        assert_eq!(inf, inf);
        assert_eq!(inf.partial_cmp(&inf), Some(std::cmp::Ordering::Equal));
        assert!(inf > a);

        let nan = Quantity::new(f64::NAN, "m").unwrap();
        assert_ne!(nan, nan);
        assert_eq!(nan.partial_cmp(&nan), None);
    }

    #[test]
    fn quantity_si_value() {
        let q = Quantity::new(3.0, "km").unwrap();
        assert!(close(q.get_si_value(), 3000.0, 1e-12));
    }

    #[test]
    fn quantity_auto_scaled_promotes_small_jansky_values() {
        let q = Quantity::new(0.005, "Jy/beam")
            .unwrap()
            .auto_scaled()
            .unwrap();
        assert_eq!(q.unit().name(), "mJy/beam");
        assert!(close(q.value(), 5.0, 1e-12));
    }

    #[test]
    fn quantity_auto_scaled_uses_engineering_prefixes_only() {
        let q = Quantity::new(0.1, "Jy/beam")
            .unwrap()
            .auto_scaled()
            .unwrap();
        assert_eq!(q.unit().name(), "mJy/beam");
        assert!(close(q.value(), 100.0, 1e-12));
    }

    #[test]
    fn dimensionless_named_one_preserves_units_in_arithmetic() {
        let one = Quantity::new(2.0, "1").unwrap();
        let length = Quantity::new(3.0, "km").unwrap();
        let product = &one * &length;
        assert_eq!(product.value(), 6.0);
        assert_eq!(
            product.get_value_in(&Unit::new("m").unwrap()).unwrap(),
            6000.0
        );
        let quotient = &length / &one;
        assert_eq!(quotient.value(), 1.5);
        assert_eq!(
            quotient.get_value_in(&Unit::new("m").unwrap()).unwrap(),
            1500.0
        );
        let inverse = &one / &length;
        assert_eq!(inverse.unit().val().dim, Unit::new("/m").unwrap().val().dim);
    }

    #[test]
    fn quantity_auto_scaled_promotes_frequency_values() {
        let q = Quantity::new(115_000_000_000.0, "Hz")
            .unwrap()
            .auto_scaled()
            .unwrap();
        assert_eq!(q.unit().name(), "GHz");
        assert!(close(q.value(), 115.0, 1e-12));
    }

    #[test]
    fn quantity_auto_scaled_preserves_zero_unit() {
        let q = Quantity::new(0.0, "Jy/beam")
            .unwrap()
            .auto_scaled()
            .unwrap();
        assert_eq!(q.unit().name(), "Jy/beam");
        assert_eq!(q.value(), 0.0);
    }
}
