// SPDX-License-Identifier: LGPL-3.0-or-later
//! Angle formatting helpers for radian values.
//!
//! This module provides [`MvAngle`], a lightweight Rust counterpart to C++
//! `casacore::MVAngle`. Like `MVAngle`, it stores an angle as radians and
//! supports normalization plus sexagesimal formatting. The current Rust
//! implementation covers the subset needed by CASA-style summary/reporting
//! code: fixed-width angle formatting, two-digit declination-style formatting,
//! and time-style formatting for right ascension.

/// An angle value stored in radians.
///
/// This is the Rust counterpart to C++ `casacore::MVAngle`. It is intended for
/// angle normalization and human-readable formatting. For directional
/// reference-frame conversion use the measure-layer types such as
/// [`crate::measures::direction::MDirection`].
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct MvAngle {
    radians: f64,
}

impl MvAngle {
    /// Creates an `MvAngle` from radians.
    pub const fn from_radians(radians: f64) -> Self {
        Self { radians }
    }

    /// Returns the stored angle in radians.
    pub const fn as_radians(self) -> f64 {
        self.radians
    }

    /// Returns the stored angle in degrees.
    pub fn as_degrees(self) -> f64 {
        self.radians.to_degrees()
    }

    /// Normalizes the angle into the interval `[lower_turns, lower_turns + 1)`.
    ///
    /// Angles already inside the target interval are returned unchanged to
    /// preserve precision. This mirrors C++ `MVAngle::operator()(Double)`.
    pub fn normalized(self, lower_turns: f64) -> Self {
        if !self.radians.is_finite() || !lower_turns.is_finite() {
            return self;
        }
        let tau = std::f64::consts::TAU;
        let lower = lower_turns * tau;
        let upper = (lower_turns + 1.0) * tau;
        if self.radians >= lower && self.radians < upper {
            return self;
        }
        let turns = self.radians / tau - lower_turns;
        let mut radians = self.radians - turns.floor() * tau;
        if radians >= upper || radians < lower {
            radians = lower;
        }
        Self { radians }
    }

    /// Formats the angle as `+ddd.mm.ss[.f...]`.
    pub fn format_angle(self, second_decimals: usize) -> String {
        format_sexagesimal(
            self.as_degrees(),
            3,
            '.',
            '.',
            second_decimals,
            SignStyle::Always,
        )
    }

    /// Formats the angle as `+dd.mm.ss[.f...]`.
    ///
    /// This matches the common `MVAngle::DIG2` usage for declination- and
    /// latitude-style values.
    pub fn format_angle_dig2(self, second_decimals: usize) -> String {
        format_sexagesimal(
            self.as_degrees(),
            2,
            '.',
            '.',
            second_decimals,
            SignStyle::Always,
        )
    }

    /// Formats the angle as `hh:mm:ss[.f...]` wrapped into `[0, 24h)`.
    ///
    /// Matches C++ `MVAngle::TIME` display used for right ascension.
    pub fn format_time(self, second_decimals: usize) -> String {
        let wrapped = self.normalized(0.0);
        format_sexagesimal(
            wrapped.radians * (24.0 / std::f64::consts::TAU),
            2,
            ':',
            '.',
            second_decimals,
            SignStyle::NegativeOnly,
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SignStyle {
    Always,
    NegativeOnly,
}

fn format_sexagesimal(
    primary_units: f64,
    primary_width: usize,
    field_sep: char,
    fraction_sep: char,
    second_decimals: usize,
    sign_style: SignStyle,
) -> String {
    if !primary_units.is_finite() {
        return format!("{primary_units}");
    }
    let is_negative = primary_units < 0.0;
    let total_seconds = primary_units.abs() * 3_600.0;
    if !total_seconds.is_finite() || total_seconds >= 1e30 {
        return format!("{primary_units}");
    }

    let eff_dec = second_decimals.min(15);
    let scale = 10_u128.pow(eff_dec as u32);
    let whole_sec = total_seconds.floor();
    let frac_sec = total_seconds - whole_sec;
    let mut scaled_frac = (frac_sec * scale as f64).round() as u128;
    let mut whole_sec_u = whole_sec as u128;
    if scaled_frac >= scale {
        whole_sec_u += 1;
        scaled_frac -= scale;
    }

    let primary = whole_sec_u / 3_600;
    let minutes = (whole_sec_u / 60) % 60;
    let seconds = whole_sec_u % 60;

    let sign = match sign_style {
        SignStyle::Always if is_negative => "-",
        SignStyle::Always => "+",
        SignStyle::NegativeOnly if is_negative => "-",
        SignStyle::NegativeOnly => "",
    };

    if second_decimals == 0 {
        return format!(
            "{sign}{primary:0primary_width$}{field_sep}{minutes:02}{field_sep}{seconds:02}"
        );
    }

    let mut out = format!(
        "{sign}{primary:0primary_width$}{field_sep}{minutes:02}{field_sep}{seconds:02}{fraction_sep}{scaled_frac:0eff_dec$}"
    );
    for _ in eff_dec..second_decimals {
        out.push('0');
    }
    out
}

#[cfg(test)]
mod tests {
    use super::MvAngle;

    #[test]
    fn right_ascension_time_wraps_to_zero_to_twenty_four_hours() {
        let ra = MvAngle::from_radians(-0.25 * std::f64::consts::TAU).normalized(0.0);
        assert_eq!(ra.format_time(6), "18:00:00.000000");
        // format_time also wraps negative angles directly like MVAngle::TIME.
        assert_eq!(
            MvAngle::from_radians(-0.25 * std::f64::consts::TAU).format_time(6),
            "18:00:00.000000"
        );
    }

    #[test]
    fn normalized_preserves_in_range_precision_and_half_open_bounds() {
        let tiny_neg = MvAngle::from_radians(-1e-20).normalized(0.0).as_radians();
        assert!((0.0..std::f64::consts::TAU).contains(&tiny_neg));

        assert_eq!(
            MvAngle::from_radians(1e-16).normalized(-0.5).as_radians(),
            1e-16
        );
        assert_eq!(
            MvAngle::from_radians(1e-12).normalized(-0.5).as_radians(),
            1e-12
        );
    }

    #[test]
    fn formats_negative_zero_nonfinite_and_high_precision_safely() {
        assert_eq!(MvAngle::from_radians(-0.0).format_time(2), "00:00:00.00");
        assert_eq!(MvAngle::from_radians(-0.0).format_angle(2), "+000.00.00.00");
        assert_eq!(MvAngle::from_radians(f64::NAN).format_angle(2), "NaN");
        assert_eq!(
            MvAngle::from_radians(300.0_f64.to_radians()).format_angle(13),
            "+300.00.00.0000000000000"
        );
        assert_eq!(
            MvAngle::from_radians(1.0_f64.to_radians()).format_angle(16),
            "+001.00.00.0000000000000000"
        );
    }

    #[test]
    fn declination_uses_two_digit_signed_format() {
        let dec = MvAngle::from_radians((-12.5_f64).to_radians());
        assert_eq!(dec.format_angle_dig2(5), "-12.30.00.00000");
    }

    #[test]
    fn longitude_uses_three_digit_signed_format() {
        let lon = MvAngle::from_radians(123.5_f64.to_radians());
        assert_eq!(lon.format_angle(1), "+123.30.00.0");
    }
}
