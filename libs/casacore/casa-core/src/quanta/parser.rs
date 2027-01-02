// SPDX-License-Identifier: LGPL-3.0-or-later
//! Recursive descent parser for unit expressions.
//!
//! Parses strings like `"km/s"`, `"kg.m.s-2"`, `"Jy/beam"` into a
//! [`UnitVal`].  The grammar matches the C++ `UnitVal::create()` parser.
//!
//! # Grammar
//!
//! ```text
//! unit_expr = [separator] term { separator term } [separator]
//! separator = '.' | '/' ['.']
//! term      = '(' unit_expr ')' [exponent]
//!           | field [exponent]
//! field     = known_unit                   # try full name
//!           | prefix(1) known_unit         # 1-char prefix + rest
//!           | prefix(2) known_unit         # 2-char prefix + rest
//! exponent  = ['^'] ['+' | '-'] digits
//! ```
//!
//! The separator between terms is `.` (multiply) or `/` (divide).
//! A digit belonging to a unit name (e.g. `S0` or `arcsec_2`) precedes any power.

use crate::quanta::error::UnitError;
use crate::quanta::registry::global_registry;
use crate::quanta::unit_val::UnitVal;

/// Parses a unit string into a [`UnitVal`].
///
/// On success the result is cached in the global registry for future lookups.
/// Returns `Err(UnitError::InvalidUnit)` if the string cannot be parsed.
pub fn parse_unit(input: &str) -> Result<UnitVal, UnitError> {
    parse_unit_with_hook(input, || {})
}

/// `after_parse` permits a deterministic registration interleaving in tests.
fn parse_unit_with_hook(input: &str, mut after_parse: impl FnMut()) -> Result<UnitVal, UnitError> {
    let input = input.trim();
    if input.is_empty() {
        return Ok(UnitVal::NODIM);
    }

    // Check the registry cache first.
    let reg = global_registry();
    if let Some(val) = reg.lookup_unit(input) {
        return Ok(val);
    }

    loop {
        // FITS may change the meaning of any matching alias. If registration
        // or a user definition changes during parsing, retry.
        let fits_enabled = reg.cache_fits_state();
        let user_generation = reg.user_generation();
        // Cached expressions are valid as a whole, not as the base of a
        // second prefix (e.g. reading mJy must not make mmJy a unit).
        let result = parse_complete(input, &|name| reg.lookup_declared_unit(name));
        after_parse();
        if fits_enabled != reg.cache_fits_state() || user_generation != reg.user_generation() {
            continue;
        }
        let result = result?;
        // A late cache write retains the state under which parsing began.
        reg.cache_put_at_state(input, result, fits_enabled, user_generation);
        return Ok(result);
    }
}

/// Parse while resolving a few unit names in the caller's local context.
pub(super) fn parse_unit_with_definitions(
    input: &str,
    definitions: &[(&str, UnitVal)],
) -> Result<UnitVal, UnitError> {
    let reg = global_registry();
    reg.with_stable_units(|| {
        parse_complete(input.trim(), &|name| {
            definitions
                .iter()
                .find_map(|(label, value)| (*label == name).then_some(*value))
                .or_else(|| reg.lookup_declared_unit(name))
        })
    })
}

/// Maximum nested parenthesis depth accepted by the unit parser.
const MAX_PAREN_DEPTH: usize = 64;

fn parse_complete(
    input: &str,
    resolve: &impl Fn(&str) -> Option<UnitVal>,
) -> Result<UnitVal, UnitError> {
    let bytes = input.as_bytes();
    let mut pos = 0;
    let unit = parse_expr(bytes, &mut pos, resolve, 0)?;
    if pos != bytes.len() {
        return Err(UnitError::InvalidUnit {
            input: input.to_owned(),
        });
    }
    Ok(unit)
}

/// Parse a sequence of terms separated by `.` or `/`.
/// A leading `/` is treated as `1/…` (e.g. `/mol` → mol⁻¹).
fn parse_expr(
    bytes: &[u8],
    pos: &mut usize,
    resolve: &impl Fn(&str) -> Option<UnitVal>,
    depth: usize,
) -> Result<UnitVal, UnitError> {
    let mut result = if matches!(bytes.get(*pos), Some(b'.' | b'/')) {
        UnitVal::NODIM
    } else {
        parse_term(bytes, pos, resolve, depth)?
    };

    while let Some(&op @ (b'.' | b'/')) = bytes.get(*pos) {
        *pos += 1;
        // Unit::check can leave a dot for a space after a slash or just
        // inside parentheses. UnitVal::psign keeps the pending division.
        if op == b'/' && bytes.get(*pos) == Some(&b'.') {
            *pos += 1;
        }
        if bytes.get(*pos) == Some(&b')') {
            break;
        }
        let term = parse_term(bytes, pos, resolve, depth)?;
        result = if op == b'/' {
            result / term
        } else {
            result * term
        };
    }
    Ok(result)
}

/// Parse a single term: parenthesised expression or field, optionally with exponent.
fn parse_term(
    bytes: &[u8],
    pos: &mut usize,
    resolve: &impl Fn(&str) -> Option<UnitVal>,
    depth: usize,
) -> Result<UnitVal, UnitError> {
    if *pos >= bytes.len() {
        return Ok(UnitVal::NODIM);
    }

    let val = if bytes[*pos].is_ascii_digit() || matches!(bytes[*pos], b'+' | b'-') {
        // casacore accepts dimensionless powers before a named unit,
        // including leading signs and adjacent numbers (for example `--5s`).
        while matches!(bytes.get(*pos), Some(b'+' | b'-')) {
            *pos += 1;
        }
        while bytes.get(*pos).is_some_and(u8::is_ascii_digit) {
            *pos += 1;
        }
        if bytes.get(*pos).is_some_and(|&b| is_field_char(b)) {
            parse_term(bytes, pos, resolve, depth)?
        } else {
            UnitVal::NODIM
        }
    } else if bytes[*pos] == b'(' {
        if depth >= MAX_PAREN_DEPTH {
            return Err(UnitError::InvalidUnit {
                input: String::from_utf8_lossy(bytes).into_owned(),
            });
        }
        *pos += 1;
        let inner = parse_expr(bytes, pos, resolve, depth + 1)?;
        if *pos >= bytes.len() || bytes[*pos] != b')' {
            return Err(UnitError::InvalidUnit {
                input: String::from_utf8_lossy(bytes).into_owned(),
            });
        }
        *pos += 1;
        inner
    } else {
        parse_field(bytes, pos, resolve)?
    };

    // Optional exponent.
    let exp = parse_exponent(bytes, pos);
    if exp != 1 { Ok(val.pow(exp)) } else { Ok(val) }
}

fn is_field_char(b: u8) -> bool {
    b.is_ascii_alphabetic() || b"_'\"$:%".contains(&b)
}

/// Resolve the full name first. UnitVal::field tries a one-letter prefix
/// before two letters: `das` is deci-arcseconds, while `dam` is dekametres.
fn resolve_field(field: &str, resolve: &impl Fn(&str) -> Option<UnitVal>) -> Option<UnitVal> {
    if let Some(value) = resolve(field) {
        return Some(value);
    }
    for length in [1, 2] {
        if field.len() > length
            && let Some(scale) = global_registry().lookup_prefix(&field[..length])
            && let Some(base) = resolve(&field[length..])
        {
            return Some(UnitVal::new(scale * base.factor, base.dim));
        }
    }
    None
}

fn parse_field(
    bytes: &[u8],
    pos: &mut usize,
    resolve: &impl Fn(&str) -> Option<UnitVal>,
) -> Result<UnitVal, UnitError> {
    let start = *pos;
    if !bytes.get(start).is_some_and(|&b| is_field_char(b)) {
        return Err(UnitError::InvalidUnit {
            input: String::from_utf8_lossy(bytes).into_owned(),
        });
    }
    *pos += 1;
    // UnitVal::field includes zero and a digit following '_' in the name.
    // MS02 is (MS0) squared, while MS^02 is (MS) squared.
    while let Some(&b) = bytes.get(*pos) {
        if is_field_char(b) || b == b'0' || (b.is_ascii_digit() && bytes[*pos - 1] == b'_') {
            *pos += 1;
        } else {
            break;
        }
    }
    let name = |end| std::str::from_utf8(&bytes[start..end]).expect("ASCII unit field");
    // Preserve exact user-defined names ending in other digits.
    let mut end = *pos;
    while bytes.get(end).is_some_and(u8::is_ascii_digit) {
        end += 1;
    }
    if end > *pos
        && let Some(value) = resolve(name(end))
    {
        *pos = end;
        return Ok(value);
    }
    let field = name(*pos);
    resolve_field(field, resolve).ok_or_else(|| UnitError::UnknownUnit {
        name: field.to_owned(),
    })
}

/// Parse an optional integer exponent (possibly negative).
fn parse_exponent(bytes: &[u8], pos: &mut usize) -> i32 {
    if bytes.get(*pos) == Some(&b'^') {
        *pos += 1;
    }
    let mut sign = 1;
    if matches!(bytes.get(*pos), Some(b'+' | b'-')) {
        if !bytes.get(*pos + 1).is_some_and(u8::is_ascii_digit) {
            return 1;
        }
        if bytes[*pos] == b'-' {
            sign = -1;
        }
        *pos += 1;
    }
    let mut value = 0i32;
    while *pos < bytes.len() && bytes[*pos].is_ascii_digit() {
        // Saturate: unit strings come from users (`Quantity::read`), and a
        // long digit run must not overflow.
        value = value
            .saturating_mul(10)
            .saturating_add((bytes[*pos] - b'0') as i32);
        *pos += 1;
    }
    // UnitVal::power uses the sign alone for a missing or zero exponent.
    sign * value.max(1)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::quanta::dim::Dimension;

    fn assert_close(a: f64, b: f64, tol: f64) {
        let diff = (a - b).abs();
        let scale = a.abs().max(b.abs()).max(1e-30);
        assert!(
            diff / scale < tol,
            "expected {a} ≈ {b} (rel diff {:.2e})",
            diff / scale,
        );
    }

    #[test]
    fn a_non_s_expression_is_retried_if_fits_is_registered_during_parse() {
        let reg = global_registry();
        reg.put_user("IXEL", UnitVal::new(2.0, UnitVal::TIME.dim), "test");
        let mut registered = false;
        let value = parse_unit_with_hook("PIXEL.m", || {
            if !registered {
                reg.add_fits_units();
                registered = true;
            }
        })
        .unwrap();
        assert_eq!(
            (value.factor, value.dim),
            (1.0, (UnitVal::UNDIM * UnitVal::LENGTH).dim)
        );
        let direct = parse_unit("PIXEL").unwrap();
        assert_eq!((direct.factor, direct.dim), (1.0, UnitVal::UNDIM.dim));
    }

    #[test]
    fn parse_empty() {
        let val = parse_unit("").unwrap();
        assert_eq!(val.factor, 1.0);
        assert!(val.dim.is_dimensionless());
    }

    #[test]
    fn parse_one_is_dimensionless() {
        let val = parse_unit("1").unwrap();
        assert_eq!(val.factor, 1.0);
        assert!(val.dim.is_dimensionless());
        for expression in ["1.m", "m.1", "1m", "(1).m", "2.m"] {
            let actual = parse_unit(expression).unwrap();
            let expected = parse_unit("m").unwrap();
            assert_eq!(actual.dim, expected.dim, "{expression}");
            assert_eq!(actual.factor, expected.factor, "{expression}");
        }
        assert_eq!(
            parse_unit("1/m").unwrap().dim,
            parse_unit("/m").unwrap().dim
        );
        assert!(parse_unit("(1)2").unwrap().dim.is_dimensionless());
    }

    #[test]
    fn parse_base_unit() {
        let val = parse_unit("m").unwrap();
        assert_eq!(val.factor, 1.0);
        assert_eq!(val.dim.get(Dimension::Length), 1);
    }

    #[test]
    fn parse_prefixed_unit() {
        let val = parse_unit("km").unwrap();
        assert_close(val.factor, 1e3, 1e-12);
        assert_eq!(val.dim.get(Dimension::Length), 1);
    }

    #[test]
    fn parse_compound() {
        let val = parse_unit("m/s").unwrap();
        assert_eq!(val.factor, 1.0);
        assert_eq!(val.dim.get(Dimension::Length), 1);
        assert_eq!(val.dim.get(Dimension::Time), -1);
    }

    #[test]
    fn parse_with_exponent() {
        let val = parse_unit("m2").unwrap();
        assert_eq!(val.factor, 1.0);
        assert_eq!(val.dim.get(Dimension::Length), 2);
    }

    #[test]
    fn parse_negative_exponent() {
        let val = parse_unit("s-2").unwrap();
        assert_eq!(val.factor, 1.0);
        assert_eq!(val.dim.get(Dimension::Time), -2);
    }

    #[test]
    fn underscore_field_requires_a_sign_on_direct_exponents() {
        for invalid in ["_0", "_1", "_2", "_4", "m_2", "k_2", "da_2", "m._2", "m/_2"] {
            assert!(parse_unit(invalid).is_err(), "{invalid}");
        }
        for valid in [
            "_", "_+2", "_-0", "_-1", "_-2", "m_", "m_-2", "m_+2", "(_)2", "(_)-2", "_._", "_/s2",
        ] {
            assert!(parse_unit(valid).is_ok(), "{valid}");
        }
    }

    #[test]
    fn parse_complex_expression() {
        let val = parse_unit("kg.m.s-2").unwrap();
        assert_eq!(val.factor, 1.0);
        assert_eq!(val.dim.get(Dimension::Mass), 1);
        assert_eq!(val.dim.get(Dimension::Length), 1);
        assert_eq!(val.dim.get(Dimension::Time), -2);
    }

    #[test]
    fn parse_parenthesised() {
        let val = parse_unit("(m/s)2").unwrap();
        assert_eq!(val.dim.get(Dimension::Length), 2);
        assert_eq!(val.dim.get(Dimension::Time), -2);
    }

    #[test]
    fn parse_jansky() {
        let val = parse_unit("Jy").unwrap();
        assert_close(val.factor, 1e-26, 1e-12);
    }

    #[test]
    fn parse_km_s() {
        let val = parse_unit("km/s").unwrap();
        assert_close(val.factor, 1e3, 1e-12);
        assert_eq!(val.dim.get(Dimension::Length), 1);
        assert_eq!(val.dim.get(Dimension::Time), -1);
    }

    #[test]
    fn parse_mjy() {
        let val = parse_unit("mJy").unwrap();
        assert_close(val.factor, 1e-29, 1e-12);
    }

    #[test]
    fn parse_degree() {
        let val = parse_unit("deg").unwrap();
        assert_eq!(val.dim.get(Dimension::Angle), 1);
        assert_close(val.factor, std::f64::consts::PI / 180.0, 1e-15);
    }

    #[test]
    fn parse_unknown_unit() {
        let err = parse_unit("xyzzy").unwrap_err();
        assert!(matches!(err, UnitError::UnknownUnit { .. }));
    }

    #[test]
    fn parse_w_m2_hz() {
        let val = parse_unit("W/m2/Hz").unwrap();
        // W = kg.m2.s-3, /m2 = kg.s-3, /Hz = /s-1 = kg.s-2
        assert_eq!(val.dim.get(Dimension::Mass), 1);
        assert_eq!(val.dim.get(Dimension::Time), -2);
        assert_eq!(val.dim.get(Dimension::Length), 0);
    }

    #[test]
    fn separator_dots_preserve_division_and_group_powers() {
        // W / (cm Hz)^2 = 10^4 kg/s.
        let value = parse_unit("W/.(.cm.Hz.)2").unwrap();
        assert_eq!(value.dim, (UnitVal::MASS / UnitVal::TIME).dim);
        assert_close(value.factor, 1e4, 1e-14);
        for invalid in ["W/.(.cm.Hz.", "W/.cm.Hz.)", "W/.(.cm.unknown.)2"] {
            assert!(parse_unit(invalid).is_err(), "{invalid}");
        }
    }

    #[test]
    fn parse_multiple_divisions() {
        let val = parse_unit("J/K/mol").unwrap();
        // J = kg.m2.s-2, /K, /mol
        assert_eq!(val.dim.get(Dimension::Mass), 1);
        assert_eq!(val.dim.get(Dimension::Length), 2);
        assert_eq!(val.dim.get(Dimension::Time), -2);
        assert_eq!(val.dim.get(Dimension::Temperature), -1);
        assert_eq!(val.dim.get(Dimension::Amount), -1);
    }

    #[test]
    fn concurrent_user_redefinitions_do_not_mix_one_expression() {
        let reg = global_registry();
        let unit = |factor| UnitVal::new(factor, crate::quanta::UnitDim::NODIM);
        reg.put_user("casaRaceUnit", unit(2.0), "test");
        std::thread::scope(|scope| {
            scope.spawn(|| {
                for i in 0..4000 {
                    reg.put_user(
                        "casaRaceUnit",
                        unit(if i % 2 == 0 { 3.0 } else { 2.0 }),
                        "test",
                    );
                }
            });
            for _ in 0..4000 {
                let result = parse_unit("casaRaceUnit.casaRaceUnit").unwrap().factor;
                assert!(result == 4.0 || result == 9.0, "mixed definition: {result}");
            }
        });
        reg.remove_user("casaRaceUnit");
    }

    #[test]
    fn deeply_nested_parentheses_are_bounded_without_stack_overflow() {
        let at_limit = format!(
            "{}m{}",
            "(".repeat(MAX_PAREN_DEPTH),
            ")".repeat(MAX_PAREN_DEPTH)
        );
        let parsed = parse_unit(&at_limit).expect("at limit should succeed");
        assert_eq!(parsed.dim, UnitVal::LENGTH.dim);
        assert_eq!(parsed.factor, 1.0);

        let over_limit = format!(
            "{}m{}",
            "(".repeat(MAX_PAREN_DEPTH + 1),
            ")".repeat(MAX_PAREN_DEPTH + 1)
        );
        assert!(matches!(
            parse_unit(&over_limit),
            Err(UnitError::InvalidUnit { .. })
        ));

        let unclosed_deep = "(".repeat(10_000);
        assert!(matches!(
            parse_unit(&unclosed_deep),
            Err(UnitError::InvalidUnit { .. })
        ));
    }
}
