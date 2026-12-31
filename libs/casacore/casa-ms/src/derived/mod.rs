// SPDX-License-Identifier: LGPL-3.0-or-later
//! Derived quantities computed from MS metadata: hour angle, parallactic
//! angle, azimuth/elevation, local apparent sidereal time, and J2000 UVW.
//!
//! The [`engine::MsCalEngine`] caches antenna positions, field directions, and
//! the observatory position extracted from an MS, then computes derived
//! quantities on demand using the `casa_core::measures` conversion
//! machinery.
//!
//! Cf. C++ `DerivedMC::MSCalEngine`, `DerivedColumn`.

pub mod columns;
pub mod engine;

use casa_core::measures::direction::{DirectionRef, MDirection};
use casa_core::quanta::{Quantity, Unit};

/// Parse two angular quantities with an optional direction frame, as CASA
/// tasks accept for an explicit phase center.
pub fn parse_phase_direction(value: &str) -> Option<MDirection> {
    let mut parts = value.split_whitespace();
    let (frame, longitude, latitude) =
        match (parts.next(), parts.next(), parts.next(), parts.next()) {
            (Some(longitude), Some(latitude), None, None) => {
                (DirectionRef::J2000, longitude, latitude)
            }
            (Some(frame), Some(longitude), Some(latitude), None) => {
                (frame.parse().ok()?, longitude, latitude)
            }
            _ => return None,
        };
    let rad = Unit::new("rad").expect("known angular unit");
    let angle = |text| {
        Quantity::read(text)
            .ok()?
            .get_value_in(&rad)
            .ok()
            .filter(|r| r.is_finite())
    };
    Some(MDirection::from_angles(
        angle(longitude)?,
        angle(latitude)?,
        frame,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_phase_direction_handles_default_explicit_and_sexagesimal_forms() {
        let default_j2000 = parse_phase_direction("180deg -30deg").expect("2-token J2000");
        assert_eq!(default_j2000.refer(), DirectionRef::J2000);
        let (ra, dec) = default_j2000.as_angles();
        assert!((ra - std::f64::consts::PI).abs() < 1e-12);
        assert!((dec - (-30.0_f64).to_radians()).abs() < 1e-12);

        let icrs = parse_phase_direction("ICRS 12:30:00 +45.00.00").expect("sexagesimal ICRS");
        assert_eq!(icrs.refer(), DirectionRef::ICRS);
        let (ra, dec) = icrs.as_angles();
        assert!((ra - 187.5_f64.to_radians()).abs() < 1e-12);
        assert!((dec - 45.0_f64.to_radians()).abs() < 1e-12);

        let galactic = parse_phase_direction("GALACTIC 1.25rad -0.5rad").expect("galactic");
        assert_eq!(galactic.refer(), DirectionRef::GALACTIC);
        let (lon, lat) = galactic.as_angles();
        assert!((lon - 1.25).abs() < 1e-12);
        assert!((lat - (-0.5)).abs() < 1e-12);
    }

    #[test]
    fn parse_phase_direction_rejects_malformed_unknown_and_non_finite_inputs() {
        for bad in [
            "",
            "10deg",
            "J2000 10deg 20deg extra",
            "UNKNOWN_FRAME 10deg 20deg",
            "J2000 10m 20deg",
            "J2000 10deg 20s",
            "J2000 NaNrad 0rad",
            "J2000 0rad infrad",
        ] {
            assert!(
                parse_phase_direction(bad).is_none(),
                "should reject {bad:?}"
            );
        }
    }
}
