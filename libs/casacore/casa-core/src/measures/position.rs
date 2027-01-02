// SPDX-License-Identifier: LGPL-3.0-or-later
//! Position measure: 3D spatial positions in different reference frames.
//!
//! This module provides:
//!
//! - [`PositionRef`] — supported position reference types (ITRF, WGS84).
//! - [`MPosition`] — a 3D position in a specified reference frame, equivalent
//!   to C++ `MPosition`.
//!
//! Conversions between ITRF (geocentric Cartesian) and WGS84 (geodetic) use
//! casacore-compatible WGS84 ellipsoid constants and the iteration in
//! casacore's `MCPosition` for ITRF-to-WGS84.

use std::fmt;
use std::str::FromStr;

use crate::quanta::{Quantity, UnitVal};

use super::error::MeasureError;
use super::provider::{MeasuresProvider, ObservatoryPosition};

/// WGS84 ellipsoid identifier for sofars (n=1).
const WGS84_ELLIPSOID: i32 = 1;
const CASACORE_WGS84_A_M: f64 = 6_378_137.0;
const CASACORE_WGS84_FLATTENING: f64 = 1.0 / 298.257_223_563;
const CASACORE_WGS84_ECCENTRICITY_SQUARED: f64 =
    CASACORE_WGS84_FLATTENING * (2.0 - CASACORE_WGS84_FLATTENING);

/// Position reference frame types.
///
/// Corresponds to the subset of C++ `MPosition::Types` needed for ITRF and
/// WGS84 conversions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PositionRef {
    /// International Terrestrial Reference Frame — geocentric Cartesian (x, y, z) in metres.
    ITRF,
    /// World Geodetic System 1984 — geodetic (longitude, latitude, height) with
    /// longitude and latitude in radians, height in metres above the ellipsoid.
    WGS84,
}

impl PositionRef {
    /// Returns the C++ casacore integer code for this reference type.
    ///
    /// These codes match the `MPosition::Types` enum values defined in C++
    /// `MPosition.h`.
    pub fn casacore_code(self) -> i32 {
        match self {
            Self::ITRF => 0,
            Self::WGS84 => 1,
        }
    }

    /// Converts a C++ casacore integer code to the corresponding reference type.
    pub fn from_casacore_code(code: i32) -> Option<Self> {
        match code {
            0 => Some(Self::ITRF),
            1 => Some(Self::WGS84),
            _ => None,
        }
    }

    /// Returns the canonical string name.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ITRF => "ITRF",
            Self::WGS84 => "WGS84",
        }
    }
}

impl FromStr for PositionRef {
    type Err = MeasureError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_uppercase().as_str() {
            "ITRF" => Ok(Self::ITRF),
            "WGS84" => Ok(Self::WGS84),
            _ => Err(MeasureError::UnknownRefType {
                input: s.to_owned(),
            }),
        }
    }
}

impl fmt::Display for PositionRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// The band of vector lengths in which casacore encodes WGS84 heights
/// (`MVPosition::loLimit` and `hiLimit`).
const LO_LIMIT_M: f64 = 743.568;
const HI_LIMIT_M: f64 = 743.569;

/// Encode a spherical length in metres as the scale of a casacore `MVPosition`
/// vector. The nonzero scale at zero height preserves the direction.
pub fn encode_position_length(length_m: f64) -> f64 {
    let mut t = length_m;
    if t < 0.0 && t > -7.0e6 {
        t = t / 1.0e7 + HI_LIMIT_M;
    } else if t > LO_LIMIT_M && t < HI_LIMIT_M {
        t += 0.001;
    }
    if t == 0.0 { 1e-6 } else { t }
}

/// Recover the signed height in metres carried by a casacore `MVPosition`
/// vector of the given magnitude.
pub fn decode_position_length(length_m: f64) -> f64 {
    if length_m > LO_LIMIT_M && length_m < HI_LIMIT_M {
        (length_m - HI_LIMIT_M) * 1e7
    } else {
        length_m
    }
}

/// The two forms of a casacore `MVPosition` record in SI units.
/// A spherical length is a geocentric radius in ITRF and a height in WGS84.
#[derive(Debug, Clone, Copy)]
pub enum PositionComponents {
    /// x, y and z in metres.
    Cartesian([f64; 3]),
    /// Longitude and latitude in radians, followed by length in metres.
    Spherical([f64; 3]),
}

impl PositionComponents {
    /// Read the three quantity layouts accepted by `MVPosition::putValue`.
    /// Both length-first and angle-first spherical records are legal.
    pub fn from_quantities(values: &[Quantity]) -> Option<Self> {
        let [a, b, c] = values else { return None };
        let length = |q: &Quantity| q.unit().val().conformant(&UnitVal::LENGTH);
        let angle = |q: &Quantity| q.unit().val().conformant(&UnitVal::ANGLE);
        if length(a) && length(b) && length(c) {
            return Some(Self::Cartesian([a, b, c].map(Quantity::get_si_value)));
        }
        let spherical = if angle(a) && angle(b) && length(c) {
            [a, b, c]
        } else if length(a) && angle(b) && angle(c) {
            [b, c, a]
        } else {
            return None;
        };
        Some(Self::Spherical(spherical.map(Quantity::get_si_value)))
    }
}

/// A 3D position in a specified reference frame.
///
/// `MPosition` stores three coordinate values whose meaning depends on the
/// reference type:
///
/// - **ITRF**: `(x, y, z)` in metres (geocentric Cartesian).
/// - **WGS84**: `(longitude_rad, latitude_rad, height_m)` (geodetic).
///
/// This is the Rust equivalent of C++ `casa::MPosition`.
///
/// # Conversions
///
/// Use [`convert_to`](MPosition::convert_to) to transform between reference
/// frames. The conversion uses the WGS84 reference ellipsoid.
///
/// # Examples
///
/// ```
/// use casa_core::measures::{MPosition, PositionRef};
///
/// // VLA position in ITRF
/// let vla = MPosition::new_itrf(-1601185.4, -5041977.5, 3554875.9);
/// let wgs = vla.convert_to(PositionRef::WGS84).unwrap();
/// assert!((wgs.latitude_rad().to_degrees() - 34.08).abs() < 0.1);
/// ```
#[derive(Debug, Clone)]
pub struct MPosition {
    values: [f64; 3],
    refer: PositionRef,
}

impl MPosition {
    /// Creates an ITRF position from geocentric Cartesian coordinates in metres.
    pub fn new_itrf(x: f64, y: f64, z: f64) -> Self {
        Self {
            values: [x, y, z],
            refer: PositionRef::ITRF,
        }
    }

    /// Creates a WGS84 position from geodetic coordinates.
    ///
    /// - `longitude_rad`: east-positive longitude in radians.
    /// - `latitude_rad`: latitude in radians.
    /// - `height_m`: height above the WGS84 ellipsoid in metres.
    pub fn new_wgs84(longitude_rad: f64, latitude_rad: f64, height_m: f64) -> Self {
        Self {
            values: [longitude_rad, latitude_rad, height_m],
            refer: PositionRef::WGS84,
        }
    }

    /// Decode a Cartesian casacore WGS84 vector in metres. It points
    /// along the ellipsoid normal and its length encodes signed height.
    pub fn from_wgs84_vector([x, y, z]: [f64; 3]) -> Self {
        let (lon, lat, length) = Self::new_itrf(x, y, z).as_spherical();
        if length == 0.0 {
            // MCPosition maps a zero WGS84 vector to the north pole.
            Self::new_wgs84(0.0, std::f64::consts::FRAC_PI_2, 0.0)
        } else {
            Self::new_wgs84(lon, lat, decode_position_length(length))
        }
    }

    /// Resolve an observatory name through an explicit measures provider.
    pub fn from_observatory_name(
        name: &str,
        provider: &dyn MeasuresProvider,
    ) -> Result<Option<Self>, MeasureError> {
        let position = provider
            .observatory(name)
            .map_err(|reason| MeasureError::ModelError {
                model: "Observatories",
                reason,
            })?;
        Ok(position.map(|position| match position {
            ObservatoryPosition::Itrf { x_m, y_m, z_m } => Self::new_itrf(x_m, y_m, z_m),
            ObservatoryPosition::Wgs84 {
                longitude_rad,
                latitude_rad,
                height_m,
            } => Self::new_wgs84(longitude_rad, latitude_rad, height_m),
        }))
    }

    /// The position CASA gives the observatory `name`: casacore's own
    /// `MeasTable::Observatory` position for `EVLA`, else the provider's
    /// observatory table's; `None` when neither knows the name. The EVLA
    /// position is the one current measures data give it (its `Long`,
    /// `Lat` and `Height`), kept for tables that predate the EVLA row.
    pub fn casa_observatory(name: &str, provider: &dyn MeasuresProvider) -> Option<Self> {
        if name.trim().eq_ignore_ascii_case("EVLA") {
            return Some(Self::new_itrf(
                -1_601_156.673_287_362,
                -5_041_988.986_065_895,
                3_554_879.236_820_509_7,
            ));
        }
        Self::from_observatory_name(name, provider).ok().flatten()
    }

    /// The position CASA's imager measures an array's geometry from: the
    /// observatory `telescope` names ([`Self::casa_observatory`]), else
    /// `first_antenna`'s position, else the geocentre.
    pub fn casa_array_reference(
        telescope: Option<&str>,
        first_antenna: Option<&Self>,
        provider: &dyn MeasuresProvider,
    ) -> Self {
        telescope
            .and_then(|name| Self::casa_observatory(name, provider))
            .or_else(|| first_antenna.cloned())
            .unwrap_or_else(|| Self::new_itrf(0.0, 0.0, 0.0))
    }

    /// Returns the raw coordinate triplet.
    pub fn values(&self) -> [f64; 3] {
        self.values
    }

    /// Returns the reference type.
    pub fn refer(&self) -> PositionRef {
        self.refer
    }

    /// Returns the longitude in radians, regardless of reference frame.
    ///
    /// For ITRF, computes `atan2(y, x)`. For WGS84, returns the stored value.
    pub fn longitude_rad(&self) -> f64 {
        match self.refer {
            PositionRef::ITRF => self.values[1].atan2(self.values[0]),
            PositionRef::WGS84 => self.values[0],
        }
    }

    /// Returns the latitude in radians, regardless of reference frame.
    ///
    /// For ITRF, computes the geodetic latitude via WGS84 conversion.
    /// For WGS84, returns the stored value.
    pub fn latitude_rad(&self) -> f64 {
        match self.refer {
            PositionRef::ITRF => {
                // Convert to WGS84 to get geodetic latitude.
                match sofars::coords::gc2gd(WGS84_ELLIPSOID, self.values) {
                    Ok((_lon, lat, _h)) => lat,
                    Err(_) => {
                        // Fallback: geocentric latitude
                        let r = self.values[0].hypot(self.values[1]);
                        self.values[2].atan2(r)
                    }
                }
            }
            PositionRef::WGS84 => self.values[1],
        }
    }

    /// Returns the geocentric latitude in radians: `asin(z / r)`.
    ///
    /// This is the angle from the equatorial plane to the position vector,
    /// as opposed to the geodetic latitude (normal to the ellipsoid surface).
    /// C++ casacore uses geocentric latitude for `AZEL` (and geodetic for `AZELGEO`).
    pub fn geocentric_latitude_rad(&self) -> f64 {
        let xyz = self.as_itrf();
        let r = (xyz[0] * xyz[0] + xyz[1] * xyz[1] + xyz[2] * xyz[2]).sqrt();
        if r.is_finite() && r > 0.0 {
            (xyz[2] / r).clamp(-1.0, 1.0).asin()
        } else {
            let rxy = xyz[0].hypot(xyz[1]);
            if rxy == 0.0 && xyz[2] == 0.0 {
                0.0
            } else {
                xyz[2].atan2(rxy)
            }
        }
    }

    /// Returns the ITRF (x, y, z) coordinates in metres.
    ///
    /// If this position is already ITRF, returns the stored values directly.
    /// If WGS84, converts to geocentric Cartesian.
    pub fn as_itrf(&self) -> [f64; 3] {
        match self.refer {
            PositionRef::ITRF => self.values,
            PositionRef::WGS84 => {
                casacore_wgs84_to_itrf(self.values[0], self.values[1], self.values[2])
            }
        }
    }

    /// Returns the position as geocentric spherical coordinates
    /// `(longitude_rad, latitude_rad, radius_m)`.
    ///
    /// For WGS84 this first converts to ITRF. Use [`Self::values`] for the
    /// stored geodetic latitude and signed height above the ellipsoid.
    ///
    /// ```
    /// use casa_core::measures::MPosition;
    ///
    /// let site = MPosition::new_wgs84(0.0, 45_f64.to_radians(), -100.0);
    /// let (_, latitude, radius) = site.as_spherical();
    /// // Geocentric values from ERFA gd2gc followed by p2s.
    /// assert!((latitude - 0.782_039_691_977_343).abs() < 1e-12);
    /// assert!((radius - 6_367_389.544_427_422).abs() < 1e-6);
    /// ```
    pub fn as_spherical(&self) -> (f64, f64, f64) {
        let [x, y, z] = self.as_itrf();
        let rxy = x.hypot(y);
        let r = rxy.hypot(z);
        let lon = y.atan2(x);
        let lat = z.atan2(rxy);
        (lon, lat, r)
    }

    /// Converts this position to a different reference frame.
    pub fn convert_to(&self, target: PositionRef) -> Result<MPosition, MeasureError> {
        if self.refer == target {
            return Ok(self.clone());
        }

        match (self.refer, target) {
            (PositionRef::ITRF, PositionRef::WGS84) => Ok(MPosition {
                values: casacore_itrf_to_wgs84(self.values)?,
                refer: PositionRef::WGS84,
            }),
            (PositionRef::WGS84, PositionRef::ITRF) => {
                if !self.values.iter().all(|v| v.is_finite()) {
                    return Err(MeasureError::ModelError {
                        model: "ITRF",
                        reason: "WGS84 position has non-finite coordinates".into(),
                    });
                }
                let values = casacore_wgs84_to_itrf(self.values[0], self.values[1], self.values[2]);
                if !values.iter().all(|v| v.is_finite()) {
                    return Err(MeasureError::ModelError {
                        model: "ITRF",
                        reason: "converted ITRF position is non-finite".into(),
                    });
                }
                Ok(MPosition {
                    values,
                    refer: PositionRef::ITRF,
                })
            }
            _ => unreachable!("only two position reference types exist"),
        }
    }
}

fn casacore_itrf_to_wgs84([x, y, z]: [f64; 3]) -> Result<[f64; 3], MeasureError> {
    const MAX_CASACORE_ITERS: usize = 64;

    if ![x, y, z].iter().all(|v| v.is_finite()) {
        return Err(MeasureError::ModelError {
            model: "WGS84",
            reason: "ITRF position has non-finite coordinates".into(),
        });
    }
    let planar_radius = x.hypot(y);
    let radius = planar_radius.hypot(z);
    if !radius.is_finite() {
        return Err(MeasureError::ModelError {
            model: "WGS84",
            reason: "ITRF position has a non-finite radius".into(),
        });
    }
    let longitude = y.atan2(x);
    let mut latitude = if radius == 0.0 {
        0.0
    } else {
        z.atan2(planar_radius)
    };
    // Match casacore MCPosition's fixed-point iteration where it converges
    // rapidly, and fall back to convex bisection on [0, π/2] near the
    // equatorial evolute cusp so extreme interior points cannot hang.
    for _ in 0..MAX_CASACORE_ITERS {
        let previous = latitude;
        let sine = previous.sin();
        let normal_radius =
            CASACORE_WGS84_A_M / (1.0 - CASACORE_WGS84_ECCENTRICITY_SQUARED * sine * sine).sqrt();
        let axial = z + normal_radius * CASACORE_WGS84_ECCENTRICITY_SQUARED * sine;
        latitude = if planar_radius == 0.0 {
            if axial >= 0.0 {
                std::f64::consts::FRAC_PI_2
            } else {
                -std::f64::consts::FRAC_PI_2
            }
        } else {
            (axial / planar_radius).atan()
        };
        if (latitude - previous).abs() <= 1.0e-10 {
            // Both ratios give the normal radius plus height. Near the poles
            // (including the geocenter where latitude = +π/2 and z = 0), use
            // the axial component to avoid dividing by a vanishing cosine.
            let (sin_lat, cos_lat) = latitude.sin_cos();
            let height = if sin_lat.abs() > cos_lat.abs() {
                axial / sin_lat
            } else {
                planar_radius / cos_lat
            } - normal_radius;
            if !height.is_finite() {
                return Err(MeasureError::ModelError {
                    model: "WGS84",
                    reason: "converted WGS84 height is non-finite".into(),
                });
            }
            return Ok([longitude, latitude, height]);
        }
    }
    // Fallback for slow convergence near the equatorial evolute cusp:
    // F(phi) = r_xy*sin(phi) - |z|*cos(phi) - N(phi)*e^2*sin(phi)*cos(phi)
    // divided by cos(phi) is strictly convex in u = tan(phi) on [0, inf) with
    // F(0) <= 0 and F(pi/2) >= 0, so bisection on [0, pi/2] finds the unique
    // geodetic latitude to 53-bit precision in 60 steps.
    let abs_z = z.abs();
    let (mut lo, mut hi) = (0.0_f64, std::f64::consts::FRAC_PI_2);
    for _ in 0..60 {
        let mid = 0.5 * (lo + hi);
        let (sin_m, cos_m) = mid.sin_cos();
        let n =
            CASACORE_WGS84_A_M / (1.0 - CASACORE_WGS84_ECCENTRICITY_SQUARED * sin_m * sin_m).sqrt();
        let residual = planar_radius * sin_m
            - abs_z * cos_m
            - n * CASACORE_WGS84_ECCENTRICITY_SQUARED * sin_m * cos_m;
        if residual < 0.0 {
            lo = mid;
        } else {
            hi = mid;
        }
    }
    let mut lat = 0.5 * (lo + hi);
    if z < 0.0 {
        lat = -lat;
    }
    let (sin_lat, cos_lat) = lat.sin_cos();
    let normal_radius =
        CASACORE_WGS84_A_M / (1.0 - CASACORE_WGS84_ECCENTRICITY_SQUARED * sin_lat * sin_lat).sqrt();
    let axial = z + normal_radius * CASACORE_WGS84_ECCENTRICITY_SQUARED * sin_lat;
    let height = if sin_lat.abs() > cos_lat.abs() {
        axial / sin_lat
    } else {
        planar_radius / cos_lat
    } - normal_radius;
    if !height.is_finite() {
        return Err(MeasureError::ModelError {
            model: "WGS84",
            reason: "converted WGS84 position is non-finite".into(),
        });
    }
    Ok([longitude, lat, height])
}

fn casacore_wgs84_to_itrf(longitude_rad: f64, latitude_rad: f64, height_m: f64) -> [f64; 3] {
    let e2 = CASACORE_WGS84_ECCENTRICITY_SQUARED;
    let (sin_lat, cos_lat) = latitude_rad.sin_cos();
    let (sin_lon, cos_lon) = longitude_rad.sin_cos();
    let n = CASACORE_WGS84_A_M / (1.0 - e2 * sin_lat * sin_lat).sqrt();
    [
        (n + height_m) * cos_lat * cos_lon,
        (n + height_m) * cos_lat * sin_lon,
        (n * (1.0 - e2) + height_m) * sin_lat,
    ]
}

impl fmt::Display for MPosition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.refer {
            PositionRef::ITRF => write!(
                f,
                "Position ITRF: [{:.3}, {:.3}, {:.3}] m",
                self.values[0], self.values[1], self.values[2]
            ),
            PositionRef::WGS84 => write!(
                f,
                "Position WGS84: lon={:.6}°, lat={:.6}°, h={:.3} m",
                self.values[0].to_degrees(),
                self.values[1].to_degrees(),
                self.values[2]
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::measures::provider::test_measures;

    #[test]
    fn position_ref_parse() {
        assert_eq!("ITRF".parse::<PositionRef>().unwrap(), PositionRef::ITRF);
        assert_eq!("WGS84".parse::<PositionRef>().unwrap(), PositionRef::WGS84);
        assert_eq!("itrf".parse::<PositionRef>().unwrap(), PositionRef::ITRF);
        assert!("GALACTIC".parse::<PositionRef>().is_err());
    }

    #[test]
    fn itrf_to_wgs84_roundtrip() {
        // VLA coordinates
        let itrf = MPosition::new_itrf(-1601185.4, -5041977.5, 3554875.9);
        let wgs = itrf.convert_to(PositionRef::WGS84).unwrap();
        let back = wgs.convert_to(PositionRef::ITRF).unwrap();

        for i in 0..3 {
            assert!(
                (back.values[i] - itrf.values[i]).abs() < 1e-3,
                "coordinate {i} mismatch: {} vs {}",
                back.values[i],
                itrf.values[i]
            );
        }
    }

    #[test]
    fn longitude_latitude_consistency() {
        let itrf = MPosition::new_itrf(-1601185.4, -5041977.5, 3554875.9);
        let wgs = itrf.convert_to(PositionRef::WGS84).unwrap();

        // Longitude should match
        let lon_diff = (itrf.longitude_rad() - wgs.longitude_rad()).abs();
        assert!(lon_diff < 1e-10, "longitude mismatch: {lon_diff}");

        // Latitude should match
        let lat_diff = (itrf.latitude_rad() - wgs.latitude_rad()).abs();
        assert!(lat_diff < 1e-10, "latitude mismatch: {lat_diff}");
    }

    #[test]
    fn alma_wgs84_matches_casacore_itrf() {
        let alma = MPosition::new_wgs84(
            -67.754_929_f64.to_radians(),
            -23.022_886_f64.to_radians(),
            5056.8,
        );
        let [x, y, z] = alma.as_itrf();

        // CASA 6.7.6.14's ITRF measure converted from spherical to Cartesian.
        // The earlier values used a rounded polar radius instead of casacore's
        // inverse flattening.
        assert!((x - 2_225_142.180_268_967).abs() < 1.0e-7, "x={x}");
        assert!((y - -5_440_307.370_348_562).abs() < 1.0e-7, "y={y}");
        assert!((z - -2_481_029.851_873_546_4).abs() < 1.0e-7, "z={z}");
    }

    #[test]
    fn casacore_code_roundtrip() {
        for &r in &[PositionRef::ITRF, PositionRef::WGS84] {
            let code = r.casacore_code();
            assert_eq!(PositionRef::from_casacore_code(code), Some(r));
        }
    }

    #[test]
    fn casacore_code_known_values() {
        assert_eq!(PositionRef::ITRF.casacore_code(), 0);
        assert_eq!(PositionRef::WGS84.casacore_code(), 1);
    }

    #[test]
    fn observatory_catalog_resolves_known_sites() {
        let measures = test_measures();
        let alma = MPosition::from_observatory_name("ALMA", measures.as_ref())
            .expect("catalog read")
            .expect("ALMA in catalog");
        let vla = MPosition::from_observatory_name("vla", measures.as_ref())
            .expect("catalog read")
            .expect("VLA in catalog");
        assert_eq!(alma.refer(), PositionRef::WGS84);
        assert_eq!(vla.refer(), PositionRef::ITRF);
    }

    #[test]
    fn itrf_to_wgs84_geocenter_and_poles_roundtrip() {
        let b = CASACORE_WGS84_A_M * (1.0 - CASACORE_WGS84_FLATTENING);
        let geocenter = MPosition::new_itrf(0.0, 0.0, 0.0)
            .convert_to(PositionRef::WGS84)
            .unwrap();
        assert!((geocenter.values()[1] - std::f64::consts::FRAC_PI_2).abs() < 1e-15);
        assert!(
            (geocenter.values()[2] + b).abs() < 1e-6,
            "geocenter height = {}, expected -b = {}",
            geocenter.values()[2],
            -b
        );
        let back = geocenter.convert_to(PositionRef::ITRF).unwrap();
        for c in back.values() {
            assert!(c.abs() < 1e-6, "geocenter roundtrip component {c}");
        }

        for sign in [-1.0, 1.0] {
            let pole = MPosition::new_itrf(0.0, 0.0, sign * b)
                .convert_to(PositionRef::WGS84)
                .unwrap();
            assert!((pole.values()[1] - sign * std::f64::consts::FRAC_PI_2).abs() < 1e-15);
            assert!(
                pole.values()[2].abs() < 1e-9,
                "pole height = {}",
                pole.values()[2]
            );
        }
    }

    #[test]
    fn itrf_to_wgs84_evolute_cusp_and_extreme_vectors_avoid_hang_and_overflow() {
        let cusp_x = CASACORE_WGS84_A_M * CASACORE_WGS84_ECCENTRICITY_SQUARED;
        for xyz in [
            [cusp_x, 0.0, 1.0e-4],
            [cusp_x - 1.0, 0.0, 1.0e-3],
            [1.0e200, 0.0, 0.0],
        ] {
            let pos = MPosition::new_itrf(xyz[0], xyz[1], xyz[2]);
            let wgs = pos.convert_to(PositionRef::WGS84).unwrap();
            assert!(
                wgs.values().iter().all(|v| v.is_finite()),
                "{xyz:?} -> {wgs:?}"
            );
            let back = wgs.convert_to(PositionRef::ITRF).unwrap();
            let tol = (xyz[0].abs() * 1e-12).max(1e-6);
            for i in 0..3 {
                assert!(
                    (back.values()[i] - xyz[i]).abs() < tol,
                    "xyz={xyz:?} coord {i}: {} vs {}",
                    back.values()[i],
                    xyz[i]
                );
            }
        }

        let tiny = MPosition::new_itrf(0.0, 0.0, 1.0e-200);
        assert!((tiny.geocentric_latitude_rad() - std::f64::consts::FRAC_PI_2).abs() < 1e-15);
        assert_eq!(tiny.as_spherical().2, 1.0e-200);
        let huge = MPosition::new_itrf(0.0, 0.0, 1.0e200);
        assert!((huge.geocentric_latitude_rad() - std::f64::consts::FRAC_PI_2).abs() < 1e-15);
        assert_eq!(huge.as_spherical().2, 1.0e200);
        let tiny_wgs = MPosition::from_wgs84_vector([1.0e-200, 0.0, 0.0]);
        assert_eq!(tiny_wgs.values()[1], 0.0);
        assert_eq!(tiny_wgs.values()[2], 1.0e-200);
    }

    #[test]
    fn position_convert_rejects_non_finite_coordinates() {
        for bad in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            assert!(matches!(
                MPosition::new_itrf(bad, 0.0, 0.0).convert_to(PositionRef::WGS84),
                Err(MeasureError::ModelError { .. })
            ));
            assert!(matches!(
                MPosition::new_wgs84(0.0, 0.0, bad).convert_to(PositionRef::ITRF),
                Err(MeasureError::ModelError { .. })
            ));
            assert!(matches!(
                MPosition::new_wgs84(bad, 0.0, 0.0).convert_to(PositionRef::ITRF),
                Err(MeasureError::ModelError { .. })
            ));
        }
    }
}
