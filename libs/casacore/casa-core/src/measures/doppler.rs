// SPDX-License-Identifier: LGPL-3.0-or-later
//! Doppler measure: velocity/frequency ratio in various conventions.
//!
//! This module provides:
//!
//! - [`DopplerRef`] — the 5 Doppler reference conventions supported by casacore.
//! - [`MDoppler`] — a Doppler measure pairing a value with a convention, equivalent
//!   to C++ `MDoppler`.
//!
//! All conversions go through [`DopplerRef::RATIO`] as a hub (the frequency ratio
//! f/f₀), using pure algebra — no frame data is needed.
//!
//! # Conventions
//!
//! | Convention | Value meaning | Formula (to RATIO) |
//! |------------|---------------|-------------------|
//! | RADIO | v_radio/c | ratio = 1 − v |
//! | Z (OPTICAL)| z = Δf/f | ratio = 1/(1 + z) |
//! | RATIO | f/f₀ | identity |
//! | BETA (RELATIVISTIC) | v/c (relativistic) | ratio = √((1−β)/(1+β)) |
//! | GAMMA | Lorentz factor γ | ratio = γ(1 − √(1−1/γ²)) |

use std::fmt;
use std::str::FromStr;

use super::error::MeasureError;
use super::frame::MeasFrame;

// ---------------------------------------------------------------------------
// DopplerRef
// ---------------------------------------------------------------------------

/// Doppler reference conventions.
///
/// Corresponds to C++ `MDoppler::Types`. All five conventions describe the
/// same physical Doppler shift using different parameterizations.
///
/// # Aliases
///
/// When parsing from strings:
/// - `OPTICAL` → [`Z`](DopplerRef::Z)
/// - `TRUE` or `RELATIVISTIC` → [`BETA`](DopplerRef::BETA)
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DopplerRef {
    /// Radio convention: v = c(1 − f/f₀). Value is v/c.
    RADIO,
    /// Optical/redshift convention: z = f₀/f − 1. Value is z.
    ///
    /// Also known as `OPTICAL` in C++ casacore.
    Z,
    /// Frequency ratio: f/f₀. Dimensionless, in (0, ∞).
    RATIO,
    /// Relativistic velocity: v/c from the full Lorentz formula.
    ///
    /// Also known as `RELATIVISTIC` in C++ casacore.
    BETA,
    /// Lorentz factor: γ = 1/√(1 − β²). Value ≥ 1.
    GAMMA,
}

impl DopplerRef {
    /// Returns the C++ casacore integer code for this reference type.
    ///
    /// These codes match the `MDoppler::Types` enum values defined in C++
    /// `MDoppler.h`.
    pub fn casacore_code(self) -> i32 {
        match self {
            Self::RADIO => 0,
            Self::Z => 1, // C++ OPTICAL=1
            Self::RATIO => 2,
            Self::BETA => 3, // C++ RELATIVISTIC=3
            Self::GAMMA => 4,
        }
    }

    /// Converts a C++ casacore integer code to the corresponding reference type.
    pub fn from_casacore_code(code: i32) -> Option<Self> {
        match code {
            0 => Some(Self::RADIO),
            1 => Some(Self::Z),
            2 => Some(Self::RATIO),
            3 => Some(Self::BETA),
            4 => Some(Self::GAMMA),
            _ => None,
        }
    }

    /// All 5 reference types in canonical order.
    pub const ALL: [DopplerRef; 5] = [Self::RADIO, Self::Z, Self::RATIO, Self::BETA, Self::GAMMA];

    /// Returns the canonical string name.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::RADIO => "RADIO",
            Self::Z => "Z",
            Self::RATIO => "RATIO",
            Self::BETA => "BETA",
            Self::GAMMA => "GAMMA",
        }
    }
}

impl FromStr for DopplerRef {
    type Err = MeasureError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_uppercase().as_str() {
            "RADIO" => Ok(Self::RADIO),
            "Z" | "OPTICAL" => Ok(Self::Z),
            "RATIO" => Ok(Self::RATIO),
            "BETA" | "TRUE" | "RELATIVISTIC" => Ok(Self::BETA),
            "GAMMA" => Ok(Self::GAMMA),
            _ => Err(MeasureError::UnknownRefType {
                input: s.to_owned(),
            }),
        }
    }
}

impl fmt::Display for DopplerRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

// ---------------------------------------------------------------------------
// MDoppler
// ---------------------------------------------------------------------------

/// A Doppler measure: a velocity/frequency ratio in a specified convention.
///
/// `MDoppler` stores a single `f64` value whose interpretation depends on the
/// [`DopplerRef`] convention. This is the Rust equivalent of C++ `casa::MDoppler`.
///
/// # Conversions
///
/// All conversions route through [`DopplerRef::RATIO`] (the frequency ratio)
/// as a hub. The math is pure algebra — no [`MeasFrame`] data is needed, but
/// the `frame` parameter is accepted for API consistency with other measures.
///
/// # Examples
///
/// ```
/// use casa_core::measures::doppler::{MDoppler, DopplerRef};
/// use casa_core::measures::MeasFrame;
///
/// // A source at z = 1 (redshift)
/// let z = MDoppler::new(1.0, DopplerRef::Z);
/// let frame = MeasFrame::new();
/// let radio = z.convert_to(DopplerRef::RADIO, &frame).unwrap();
/// // Radio velocity = 1 - 1/(1+z) = 0.5
/// assert!((radio.value() - 0.5).abs() < 1e-12);
/// ```
#[derive(Debug, Clone)]
pub struct MDoppler {
    value: f64,
    refer: DopplerRef,
}

impl MDoppler {
    /// Creates a new `MDoppler` from a value and convention.
    pub fn new(value: f64, refer: DopplerRef) -> Self {
        Self { value, refer }
    }

    /// Returns the stored value.
    pub fn value(&self) -> f64 {
        self.value
    }

    /// Returns the reference convention.
    pub fn refer(&self) -> DopplerRef {
        self.refer
    }

    /// Returns the frequency ratio `f / f0` represented by this Doppler value.
    ///
    /// This is the common hub quantity used by casacore when converting between
    /// Doppler conventions and when shifting frequencies with
    /// `MFrequency::fromDoppler` / `MFrequency::toRest`.
    pub fn as_frequency_ratio(&self) -> f64 {
        to_ratio(self.value, self.refer)
    }

    /// Applies this Doppler shift to a rest frequency in Hz.
    ///
    /// This matches the casacore `MFrequency::fromDoppler` convention:
    /// the supplied frequency is treated as the rest frequency `f0`, and the
    /// returned value is the shifted frequency `f = ratio * f0`.
    pub fn shift_frequency_hz(&self, rest_hz: f64) -> f64 {
        rest_hz * self.as_frequency_ratio()
    }

    /// Recovers the rest frequency in Hz from an observed frequency.
    ///
    /// This matches the casacore `MFrequency::toRest` convention:
    /// the supplied frequency is treated as the shifted/observed frequency `f`,
    /// and the returned value is the rest frequency `f0 = f / ratio`.
    pub fn rest_frequency_hz(&self, observed_hz: f64) -> f64 {
        observed_hz / self.as_frequency_ratio()
    }

    /// Converts this Doppler measure to a different convention.
    ///
    /// The `frame` parameter is unused (Doppler conversions are pure algebra)
    /// but accepted for API consistency with other measure types.
    pub fn convert_to(
        &self,
        target: DopplerRef,
        _frame: &MeasFrame,
    ) -> Result<MDoppler, MeasureError> {
        if !self.value.is_finite() {
            return Err(MeasureError::ModelError {
                model: "Doppler",
                reason: format!("non-finite {} Doppler value: {}", self.refer, self.value),
            });
        }
        if self.refer == target {
            return Ok(self.clone());
        }
        validate_doppler_domain(self.value, self.refer)?;

        // Convert to RATIO first, then to target.
        let ratio = to_ratio(self.value, self.refer);
        if !ratio.is_finite() || ratio < 0.0 {
            return Err(MeasureError::ModelError {
                model: "Doppler",
                reason: format!(
                    "Doppler conversion {}({}) → {} yields invalid frequency ratio {ratio}",
                    self.refer, self.value, target
                ),
            });
        }
        let out = from_ratio(ratio, target);
        if !out.is_finite() {
            return Err(MeasureError::ModelError {
                model: "Doppler",
                reason: format!(
                    "Doppler conversion {}({}) → {} is not finite",
                    self.refer, self.value, target
                ),
            });
        }

        Ok(MDoppler {
            value: out,
            refer: target,
        })
    }
}

impl fmt::Display for MDoppler {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Doppler: {} {}", self.value, self.refer)
    }
}

// ---------------------------------------------------------------------------
// Conversion formulas
// ---------------------------------------------------------------------------

fn validate_doppler_domain(value: f64, from: DopplerRef) -> Result<(), MeasureError> {
    let valid = match from {
        DopplerRef::RADIO => value <= 1.0,
        DopplerRef::Z => value > -1.0,
        DopplerRef::RATIO => value >= 0.0,
        DopplerRef::BETA => value > -1.0 && value <= 1.0,
        DopplerRef::GAMMA => value >= 1.0,
    };
    if !valid {
        return Err(MeasureError::ModelError {
            model: "Doppler",
            reason: format!("{from} Doppler value {value} is outside its physical domain"),
        });
    }
    Ok(())
}

/// Converts a value in the given convention to RATIO (f/f₀).
fn to_ratio(value: f64, from: DopplerRef) -> f64 {
    match from {
        DopplerRef::RATIO => value,
        DopplerRef::RADIO => 1.0 - value,
        DopplerRef::Z => 1.0 / (1.0 + value),
        DopplerRef::BETA => ((1.0 - value) / (1.0 + value)).sqrt(),
        DopplerRef::GAMMA => {
            let inv = 1.0 / value;
            let root = (1.0 - inv * inv).sqrt();
            if value >= 0.0 {
                1.0 / (value * (1.0 + root))
            } else {
                value * (1.0 - root)
            }
        }
    }
}

/// Converts a RATIO value (f/f₀) to the target convention.
fn from_ratio(ratio: f64, to: DopplerRef) -> f64 {
    match to {
        DopplerRef::RATIO => ratio,
        DopplerRef::RADIO => 1.0 - ratio,
        DopplerRef::Z => 1.0 / ratio - 1.0,
        DopplerRef::BETA => {
            if ratio.abs() > 1.0 {
                let inv = 1.0 / ratio;
                let i2 = inv * inv;
                (i2 - 1.0) / (i2 + 1.0)
            } else {
                let r2 = ratio * ratio;
                (1.0 - r2) / (1.0 + r2)
            }
        }
        DopplerRef::GAMMA => 0.5 * (ratio + 1.0 / ratio),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn doppler_ref_parse_all() {
        for r in DopplerRef::ALL {
            let parsed: DopplerRef = r.as_str().parse().unwrap();
            assert_eq!(parsed, r);
        }
    }

    #[test]
    fn doppler_ref_parse_aliases() {
        assert_eq!("OPTICAL".parse::<DopplerRef>().unwrap(), DopplerRef::Z);
        assert_eq!(
            "RELATIVISTIC".parse::<DopplerRef>().unwrap(),
            DopplerRef::BETA
        );
    }

    #[test]
    fn radio_frequency_ratio_and_shift_helpers() {
        let doppler = MDoppler::new(0.5, DopplerRef::RADIO);
        assert!((doppler.as_frequency_ratio() - 0.5).abs() < 1e-12);
        assert!((doppler.shift_frequency_hz(1.0e9) - 5.0e8).abs() < 1e-3);
        assert!((doppler.rest_frequency_hz(5.0e8) - 1.0e9).abs() < 1e-3);
    }

    #[test]
    fn radio_to_ratio_and_back() {
        let frame = MeasFrame::new();
        let radio = MDoppler::new(0.5, DopplerRef::RADIO);
        let ratio = radio.convert_to(DopplerRef::RATIO, &frame).unwrap();
        assert!((ratio.value() - 0.5).abs() < 1e-15);
        let back = ratio.convert_to(DopplerRef::RADIO, &frame).unwrap();
        assert!((back.value() - 0.5).abs() < 1e-15);
    }

    #[test]
    fn z_to_ratio() {
        let frame = MeasFrame::new();
        // z=1 → ratio = 1/(1+1) = 0.5
        let z = MDoppler::new(1.0, DopplerRef::Z);
        let ratio = z.convert_to(DopplerRef::RATIO, &frame).unwrap();
        assert!((ratio.value() - 0.5).abs() < 1e-15);
    }

    #[test]
    fn beta_to_ratio() {
        let frame = MeasFrame::new();
        // β=0 → ratio = 1 (no shift)
        let beta = MDoppler::new(0.0, DopplerRef::BETA);
        let ratio = beta.convert_to(DopplerRef::RATIO, &frame).unwrap();
        assert!((ratio.value() - 1.0).abs() < 1e-15);
    }

    #[test]
    fn gamma_to_ratio() {
        let frame = MeasFrame::new();
        // γ=1 → β=0 → ratio=1
        let gamma = MDoppler::new(1.0, DopplerRef::GAMMA);
        let ratio = gamma.convert_to(DopplerRef::RATIO, &frame).unwrap();
        assert!((ratio.value() - 1.0).abs() < 1e-15);
    }

    #[test]
    fn roundtrip_all_conventions() {
        let frame = MeasFrame::new();
        let original = MDoppler::new(0.3, DopplerRef::RADIO);

        for target in DopplerRef::ALL {
            let converted = original.convert_to(target, &frame).unwrap();
            let back = converted.convert_to(DopplerRef::RADIO, &frame).unwrap();
            assert!(
                (back.value() - 0.3).abs() < 1e-12,
                "Roundtrip via {target} failed: got {} expected 0.3",
                back.value()
            );
        }
    }

    #[test]
    fn casacore_code_roundtrip() {
        for r in DopplerRef::ALL {
            let code = r.casacore_code();
            assert_eq!(DopplerRef::from_casacore_code(code), Some(r));
        }
    }

    #[test]
    fn casacore_code_known_values() {
        assert_eq!(DopplerRef::RADIO.casacore_code(), 0);
        assert_eq!(DopplerRef::Z.casacore_code(), 1);
        assert_eq!(DopplerRef::GAMMA.casacore_code(), 4);
    }

    #[test]
    fn large_gamma_and_large_ratio_avoid_cancellation_and_overflow() {
        let frame = MeasFrame::new();
        let gamma = MDoppler::new(1.0e9, DopplerRef::GAMMA);
        let ratio = gamma.convert_to(DopplerRef::RATIO, &frame).unwrap();
        assert!(
            (ratio.value() - 5.0e-10).abs() < 1.0e-22,
            "ratio = {}",
            ratio.value()
        );
        let z = gamma.convert_to(DopplerRef::Z, &frame).unwrap();
        assert!(
            (z.value() - (2.0e9 - 1.0)).abs() < 1.0e-5,
            "z = {}",
            z.value()
        );

        let huge_ratio = MDoppler::new(1.0e200, DopplerRef::RATIO);
        let beta = huge_ratio.convert_to(DopplerRef::BETA, &frame).unwrap();
        assert_eq!(beta.value(), -1.0);
        let out_gamma = huge_ratio.convert_to(DopplerRef::GAMMA, &frame).unwrap();
        assert!((out_gamma.value() - 5.0e199).abs() / 5.0e199 < 1e-15);
    }

    #[test]
    fn doppler_preserves_valid_limits_and_rejects_unphysical_domains() {
        let frame = MeasFrame::new();
        assert_eq!(
            MDoppler::new(1.0, DopplerRef::RADIO)
                .convert_to(DopplerRef::RATIO, &frame)
                .unwrap()
                .value(),
            0.0
        );
        assert_eq!(
            MDoppler::new(1.0, DopplerRef::BETA)
                .convert_to(DopplerRef::RATIO, &frame)
                .unwrap()
                .value(),
            0.0
        );
        assert_eq!(
            MDoppler::new(0.0, DopplerRef::RATIO)
                .convert_to(DopplerRef::BETA, &frame)
                .unwrap()
                .value(),
            1.0
        );
        assert_eq!(
            MDoppler::new(0.0, DopplerRef::RATIO)
                .convert_to(DopplerRef::RADIO, &frame)
                .unwrap()
                .value(),
            1.0
        );

        for (val, from, to) in [
            (2.0, DopplerRef::RADIO, DopplerRef::BETA),
            (-1.0, DopplerRef::RATIO, DopplerRef::BETA),
            (0.5, DopplerRef::GAMMA, DopplerRef::RATIO),
            (-2.0, DopplerRef::GAMMA, DopplerRef::RATIO),
            (1.5, DopplerRef::BETA, DopplerRef::RATIO),
            (-1.0, DopplerRef::BETA, DopplerRef::RATIO),
            (-1.0, DopplerRef::Z, DopplerRef::RATIO),
            (-2.0, DopplerRef::Z, DopplerRef::BETA),
            (0.0, DopplerRef::RATIO, DopplerRef::Z),
            (0.0, DopplerRef::RATIO, DopplerRef::GAMMA),
            (f64::NAN, DopplerRef::RADIO, DopplerRef::RADIO),
            (f64::INFINITY, DopplerRef::Z, DopplerRef::RATIO),
        ] {
            assert!(
                matches!(
                    MDoppler::new(val, from).convert_to(to, &frame),
                    Err(MeasureError::ModelError { .. })
                ),
                "expected ModelError for {from}({val}) -> {to}"
            );
        }
    }
}
