// SPDX-License-Identifier: LGPL-3.0-or-later
//! Frequency measure: spectral frequencies in various velocity reference frames.
//!
//! This module provides:
//!
//! - [`FrequencyRef`] — velocity reference frame types (LSRK, BARY, TOPO, etc.).
//! - [`MFrequency`] — a frequency in a specified reference frame, equivalent
//!   to C++ `MFrequency`.
//!
//! Conversions between frames use relativistic Doppler shifts computed from
//! the radial velocity of one frame relative to another along the line of sight.
//!
//! # Velocity constants
//!
//! The standard velocity vectors (from casacore `MeasTable`) are defined in J2000
//! coordinates as direction × speed (m/s):
//!
//! | Frame | Speed | Reference |
//! |-------|-------|-----------|
//! | LSRK | 20 km/s | Solar motion, kinematic (IAU 1985) |
//! | LSRD | 16.55 km/s | Solar motion, dynamical (9,12,7 km/s galactic) |
//! | GALACTO | 220 km/s | Galactic rotation |
//! | LGROUP | 308 km/s | Local group motion |
//! | CMB | 369.5 km/s | CMB dipole |

use std::fmt;
use std::str::FromStr;

use super::casacore_aberration::{
    earth_barycentric_velocity_and_derivative, earth_barycentric_velocity_ms,
};
use super::direction::DirectionRef;
use super::epoch::EpochRef;
use super::error::MeasureError;
use super::frame::MeasFrame;
use super::provider::MeasuresProvider;

/// Speed of light in m/s.
pub(super) const C_M_PER_S: f64 = 299_792_458.0;

// ---------------------------------------------------------------------------
// FrequencyRef
// ---------------------------------------------------------------------------

/// Velocity reference frame types for frequency measures.
///
/// Corresponds to a subset of C++ `MFrequency::Types`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum FrequencyRef {
    /// Source rest frame. Conversions deferred (need radial velocity).
    REST,
    /// Local Standard of Rest, kinematic definition.
    LSRK,
    /// Local Standard of Rest, dynamical definition.
    LSRD,
    /// Solar system barycenter.
    BARY,
    /// Geocentric (Earth center).
    GEO,
    /// Topocentric (observatory location).
    TOPO,
    /// Galactocentric.
    GALACTO,
    /// Local group.
    LGROUP,
    /// Cosmic microwave background.
    CMB,
    /// An unspecified frequency frame, retained by casacore as code 64.
    /// Only identity conversion is defined for this reference.
    Undefined,
}

/// Number of physical reference frames, excluding casacore's extra code.
const NUM_FREQ_REFS: usize = 9;

impl FrequencyRef {
    /// Returns the C++ casacore integer code for this reference type.
    ///
    /// These codes match the `MFrequency::Types` enum values defined in C++
    /// `MFrequency.h`.
    pub fn casacore_code(self) -> i32 {
        match self {
            Self::REST => 0,
            Self::LSRK => 1,
            Self::LSRD => 2,
            Self::BARY => 3,
            Self::GEO => 4,
            Self::TOPO => 5,
            Self::GALACTO => 6,
            Self::LGROUP => 7,
            Self::CMB => 8,
            Self::Undefined => 64,
        }
    }

    /// Converts a C++ casacore integer code to the corresponding reference type.
    pub fn from_casacore_code(code: i32) -> Option<Self> {
        match code {
            0 => Some(Self::REST),
            1 => Some(Self::LSRK),
            2 => Some(Self::LSRD),
            3 => Some(Self::BARY),
            4 => Some(Self::GEO),
            5 => Some(Self::TOPO),
            6 => Some(Self::GALACTO),
            7 => Some(Self::LGROUP),
            8 => Some(Self::CMB),
            64 => Some(Self::Undefined),
            _ => None,
        }
    }

    /// All physical reference types in canonical order. Casacore's extra
    /// `Undefined` code is excluded from this list and its routing graph.
    pub const ALL: [FrequencyRef; NUM_FREQ_REFS] = [
        Self::REST,
        Self::LSRK,
        Self::LSRD,
        Self::BARY,
        Self::GEO,
        Self::TOPO,
        Self::GALACTO,
        Self::LGROUP,
        Self::CMB,
    ];

    /// Returns the canonical string name.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::REST => "REST",
            Self::LSRK => "LSRK",
            Self::LSRD => "LSRD",
            Self::BARY => "BARY",
            Self::GEO => "GEO",
            Self::TOPO => "TOPO",
            Self::GALACTO => "GALACTO",
            Self::LGROUP => "LGROUP",
            Self::CMB => "CMB",
            Self::Undefined => "Undefined",
        }
    }
}

impl FromStr for FrequencyRef {
    type Err = MeasureError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_uppercase().as_str() {
            "REST" => Ok(Self::REST),
            "LSRK" => Ok(Self::LSRK),
            "LSRD" => Ok(Self::LSRD),
            "BARY" | "BARYCENTRIC" => Ok(Self::BARY),
            "GEO" | "GEOCENTRIC" => Ok(Self::GEO),
            "TOPO" | "TOPOCENTRIC" => Ok(Self::TOPO),
            "GALACTO" | "GALACTOCENTRIC" => Ok(Self::GALACTO),
            "LGROUP" => Ok(Self::LGROUP),
            "CMB" => Ok(Self::CMB),
            "UNDEFINED" => Ok(Self::Undefined),
            _ => Err(MeasureError::UnknownRefType {
                input: s.to_owned(),
            }),
        }
    }
}

impl fmt::Display for FrequencyRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A CASA spectral reference frame, including its undefined frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CasaFrequencyFrame {
    /// A defined frequency reference frame.
    Defined(FrequencyRef),
    /// The CASA `Undefined` frame.
    Undefined,
}

impl CasaFrequencyFrame {
    /// CASA's canonical spelling for this frame.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Defined(frame) => frame.as_str(),
            Self::Undefined => "Undefined",
        }
    }
}

impl FromStr for CasaFrequencyFrame {
    type Err = MeasureError;

    /// Parse as casacore's `MFrequency::getType`: exact case-insensitive
    /// matches take precedence, then an unambiguous prefix in either direction.
    fn from_str(input: &str) -> Result<Self, Self::Err> {
        const FRAMES: [CasaFrequencyFrame; NUM_FREQ_REFS + 1] = [
            CasaFrequencyFrame::Defined(FrequencyRef::REST),
            CasaFrequencyFrame::Defined(FrequencyRef::LSRK),
            CasaFrequencyFrame::Defined(FrequencyRef::LSRD),
            CasaFrequencyFrame::Defined(FrequencyRef::BARY),
            CasaFrequencyFrame::Defined(FrequencyRef::GEO),
            CasaFrequencyFrame::Defined(FrequencyRef::TOPO),
            CasaFrequencyFrame::Defined(FrequencyRef::GALACTO),
            CasaFrequencyFrame::Defined(FrequencyRef::LGROUP),
            CasaFrequencyFrame::Defined(FrequencyRef::CMB),
            CasaFrequencyFrame::Undefined,
        ];
        crate::quanta::unique_prefix_position(input, &FRAMES, |frame| frame.as_str())
            .map(|index| FRAMES[index])
            .ok_or_else(|| MeasureError::UnknownRefType {
                input: input.to_owned(),
            })
    }
}

// ---------------------------------------------------------------------------
// MFrequency
// ---------------------------------------------------------------------------

/// A frequency in a specified velocity reference frame.
///
/// `MFrequency` stores a frequency in Hz with an associated reference frame.
/// This is the Rust equivalent of C++ `casa::MFrequency`.
///
/// # Conversions
///
/// Use [`convert_to`](MFrequency::convert_to) to transform between frames.
/// Most conversions require a direction in the [`MeasFrame`] (to compute the
/// radial velocity component). Some also need epoch and position.
///
/// # Examples
///
/// ```
/// use casa_core::measures::frequency::{MFrequency, FrequencyRef};
/// use casa_core::measures::direction::{MDirection, DirectionRef};
/// use casa_core::measures::MeasFrame;
///
/// let freq = MFrequency::new(1.42e9, FrequencyRef::LSRK);
/// let dir = MDirection::from_angles(0.0, 0.0, DirectionRef::J2000);
/// let frame = MeasFrame::new().with_direction(dir);
/// let bary = freq.convert_to(FrequencyRef::BARY, &frame).unwrap();
/// // Frequency shift depends on direction relative to solar motion
/// assert!((bary.hz() - 1.42e9).abs() < 1e6); // within ~1 MHz
/// ```
#[derive(Debug, Clone)]
pub struct MFrequency {
    hz: f64,
    refer: FrequencyRef,
}

/// Reusable frequency-frame converter with casacore-compatible aberration
/// interpolation across an ordered sequence of frames.
///
/// Casacore's `MFrequency::Convert` retains one `Aberration::STANDARD`
/// instance, while its measures runtime also reuses dUT1 within a 0.04-day
/// interval. Successive conversions preserve both behaviors. This state is
/// observable at sub-millihertz precision and is required when reproducing
/// CASA coordinate metadata from an ordered MS row traversal.
#[derive(Debug, Clone)]
pub struct MFrequencyConverter {
    source: FrequencyRef,
    target: FrequencyRef,
    aberration: CasacoreAberrationInterpolation,
    dut1: CasacoreDut1Interpolation,
}

#[derive(Debug, Clone, Default)]
struct CasacoreAberrationInterpolation {
    anchor_tdb_mjd: Option<f64>,
    velocity_ms: [f64; 3],
    derivative_ms_per_day: [f64; 3],
}

#[derive(Debug, Clone, Default)]
struct CasacoreDut1Interpolation {
    anchor_utc_mjd: Option<f64>,
    dut1_seconds: Option<f64>,
}

impl CasacoreDut1Interpolation {
    const INTERVAL_DAYS: f64 = 0.04;

    fn value_seconds(
        &mut self,
        utc_mjd: f64,
        frame: &MeasFrame,
    ) -> Result<Option<f64>, MeasureError> {
        if !utc_mjd.is_finite() {
            return Err(MeasureError::ModelError {
                model: "frequency",
                reason: format!("non-finite UTC MJD {utc_mjd} for dUT1 interpolation"),
            });
        }
        let refresh = self
            .anchor_utc_mjd
            .is_none_or(|anchor| (utc_mjd - anchor).abs() > Self::INTERVAL_DAYS);
        if refresh {
            let dut1 = frame.dut1_for_mjd(utc_mjd)?;
            self.anchor_utc_mjd = Some(utc_mjd);
            self.dut1_seconds = dut1;
        }
        Ok(self.dut1_seconds)
    }
}

impl CasacoreAberrationInterpolation {
    const INTERVAL_DAYS: f64 = 0.04;

    fn velocity_ms(&mut self, tdb_mjd: f64) -> Result<[f64; 3], MeasureError> {
        if !tdb_mjd.is_finite() {
            return Err(MeasureError::ModelError {
                model: "frequency",
                reason: format!("non-finite TDB MJD {tdb_mjd} for Earth orbital velocity"),
            });
        }
        let refresh = self
            .anchor_tdb_mjd
            .is_none_or(|anchor| (tdb_mjd - anchor).abs() > Self::INTERVAL_DAYS);
        if refresh {
            let (velocity_ms, derivative_ms_per_day) =
                earth_barycentric_velocity_and_derivative(tdb_mjd);
            self.anchor_tdb_mjd = Some(tdb_mjd);
            self.velocity_ms = velocity_ms;
            self.derivative_ms_per_day = derivative_ms_per_day;
        }
        let delta_days = tdb_mjd - self.anchor_tdb_mjd.expect("anchor set above");
        Ok(std::array::from_fn(|axis| {
            self.velocity_ms[axis] + delta_days * self.derivative_ms_per_day[axis]
        }))
    }
}

impl MFrequencyConverter {
    /// Construct an ordered converter between two spectral frames.
    pub fn new(source: FrequencyRef, target: FrequencyRef) -> Self {
        Self {
            source,
            target,
            aberration: CasacoreAberrationInterpolation::default(),
            dut1: CasacoreDut1Interpolation::default(),
        }
    }

    /// Convert one frequency using the next frame in the ordered sequence.
    pub fn convert_hz(
        &mut self,
        frequency_hz: f64,
        frame: &MeasFrame,
    ) -> Result<MFrequency, MeasureError> {
        if !frequency_hz.is_finite() {
            return Err(MeasureError::ModelError {
                model: "frequency",
                reason: format!("non-finite frequency: {frequency_hz} Hz"),
            });
        }
        if self.source == self.target {
            return Ok(MFrequency::new(frequency_hz, self.target));
        }
        let path = find_freq_path(self.source, self.target)?;
        let (mut uses_aberration, mut uses_diurnal) = (false, false);
        let mut prev = self.source;
        for &next in &path {
            match (prev, next) {
                (FrequencyRef::BARY, FrequencyRef::GEO)
                | (FrequencyRef::GEO, FrequencyRef::BARY) => uses_aberration = true,
                (FrequencyRef::GEO, FrequencyRef::TOPO)
                | (FrequencyRef::TOPO, FrequencyRef::GEO) => {
                    uses_aberration = true;
                    uses_diurnal = true;
                }
                _ => {}
            }
            prev = next;
        }
        let mut effective_frame = if uses_aberration {
            let epoch = frame.epoch().ok_or(MeasureError::MissingFrameData {
                what: "epoch (for Earth orbital velocity)",
            })?;
            let tdb_mjd = epoch.convert_to(EpochRef::TDB, frame)?.value().as_mjd();
            frame
                .clone()
                .with_cached_earth_velocity_ms(self.aberration.velocity_ms(tdb_mjd)?)
        } else {
            frame.clone()
        };
        if uses_diurnal {
            let epoch = frame.epoch().ok_or(MeasureError::MissingFrameData {
                what: "epoch (for Earth rotation angle)",
            })?;
            // Resolve any offset or razing even when the epoch is already UTC.
            let utc_mjd =
                if epoch.refer() == EpochRef::UTC && epoch.offset().is_none() && !epoch.is_razing()
                {
                    epoch.value().as_mjd()
                } else {
                    epoch.convert_to(EpochRef::UTC, frame)?.value().as_mjd()
                };
            if let Some(dut1_seconds) = self.dut1.value_seconds(utc_mjd, frame)? {
                effective_frame = effective_frame.with_dut1(dut1_seconds);
            }
        }
        let mut hz = frequency_hz;
        let mut current_ref = self.source;
        for next_ref in path {
            hz = apply_freq_hop(hz, current_ref, next_ref, &effective_frame)?;
            current_ref = next_ref;
        }
        Ok(MFrequency::new(hz, self.target))
    }
}

impl MFrequency {
    /// Creates a new frequency from a value in Hz and a reference frame.
    pub fn new(hz: f64, refer: FrequencyRef) -> Self {
        Self { hz, refer }
    }

    /// Resolves a casacore/CASA spectral-line name into a rest frequency.
    ///
    /// This mirrors C++ `MeasTable::Line`, using the runtime
    /// `ephemerides/Lines` table bundled with or discovered by
    /// `casa-measures-data`.
    pub fn from_line_name(
        line_name: &str,
        provider: &dyn MeasuresProvider,
    ) -> Result<Self, MeasureError> {
        let frequency_hz = provider
            .spectral_line_hz(line_name)
            .map_err(|reason| MeasureError::ModelError {
                model: "Spectral lines",
                reason,
            })?
            .ok_or_else(|| MeasureError::UnknownLineName {
                input: line_name.to_string(),
            })?;
        Ok(Self::new(frequency_hz, FrequencyRef::REST))
    }

    /// Returns the frequency in Hz.
    pub fn hz(&self) -> f64 {
        self.hz
    }

    /// Returns the reference frame.
    pub fn refer(&self) -> FrequencyRef {
        self.refer
    }

    /// Converts this frequency to a different reference frame.
    ///
    /// Most conversions require a direction in the frame (for velocity
    /// projection). Some also need epoch (BARY↔GEO) and position (GEO↔TOPO).
    pub fn convert_to(
        &self,
        target: FrequencyRef,
        frame: &MeasFrame,
    ) -> Result<MFrequency, MeasureError> {
        if !self.hz.is_finite() {
            return Err(MeasureError::ModelError {
                model: "frequency",
                reason: format!("non-finite frequency: {} Hz", self.hz),
            });
        }
        if self.refer == target {
            return Ok(self.clone());
        }
        let path = find_freq_path(self.refer, target)?;
        let mut hz = self.hz;
        let mut current_ref = self.refer;

        for next_ref in path {
            hz = apply_freq_hop(hz, current_ref, next_ref, frame)?;
            current_ref = next_ref;
        }

        Ok(MFrequency { hz, refer: target })
    }
}

impl fmt::Display for MFrequency {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.hz.abs() >= 1e9 {
            write!(f, "Frequency: {:.6} GHz {}", self.hz / 1e9, self.refer)
        } else if self.hz.abs() >= 1e6 {
            write!(f, "Frequency: {:.6} MHz {}", self.hz / 1e6, self.refer)
        } else {
            write!(f, "Frequency: {:.3} Hz {}", self.hz, self.refer)
        }
    }
}

// ---------------------------------------------------------------------------
// Velocity constants from casacore MeasTable (which=0, J2000)
// ---------------------------------------------------------------------------

/// LSRK velocity: Solar motion relative to kinematic LSR.
/// Direction cosines (J2000) × speed (m/s): 20 km/s.
pub(super) const LSRK_VELOCITY: [f64; 3] = [
    20000.0 * 0.014_502_1,
    20000.0 * -0.865_863,
    20000.0 * 0.500_071,
];

/// LSRD velocity: Solar motion relative to dynamical LSR.
/// Direction cosines (J2000) × speed (m/s): sqrt(274) km/s ≈ 16552.9 m/s.
/// (9,12,7) km/s in galactic, converted to J2000.
pub(super) const LSRD_SPEED: f64 = 16_552.945_357_171_347; // sqrt(274) * 1000
pub(super) const LSRD_VELOCITY: [f64; 3] = [
    LSRD_SPEED * -0.038_556_8,
    LSRD_SPEED * -0.881_138,
    LSRD_SPEED * 0.471_285,
];

/// Galactocentric velocity: galactic rotation relative to LSR(D).
/// 220 km/s toward l=90°, b=0° (galactic), converted to J2000.
pub(super) const GALACTO_VELOCITY: [f64; 3] = [
    220000.0 * 0.494_109,
    220000.0 * -0.444_83,
    220000.0 * 0.746_982,
];

/// Local group velocity relative to barycenter.
/// 308 km/s toward l=105°, b=-7°, converted to J2000.
pub(super) const LGROUP_VELOCITY: [f64; 3] = [
    308000.0 * 0.593_553_979_227,
    308000.0 * -0.177_954_636_914,
    308000.0 * 0.784_873_124_106,
];

/// CMB dipole velocity relative to barycenter.
/// 369.5 km/s toward l=264.4°, b=48.4°, converted to J2000.
pub(super) const CMB_VELOCITY: [f64; 3] = [
    369500.0 * -0.971_769_852_57,
    369500.0 * 0.202_393_953_108,
    369500.0 * -0.121_243_727_187,
];

// ---------------------------------------------------------------------------
// Relativistic Doppler
// ---------------------------------------------------------------------------

/// Apply relativistic Doppler shift.
///
/// `beta` is the radial velocity in units of c (positive = approaching).
/// Returns `f_out = f_in * sqrt((1 + beta) / (1 - beta))`.
pub(super) fn doppler_shift(f_in: f64, beta: f64) -> Result<f64, MeasureError> {
    if !f_in.is_finite() {
        return Err(MeasureError::ModelError {
            model: "frequency",
            reason: format!("non-finite frequency: {f_in} Hz"),
        });
    }
    if !beta.is_finite() || beta.abs() >= 1.0 {
        return Err(MeasureError::ModelError {
            model: "frequency",
            reason: format!("invalid Doppler beta {beta} (must satisfy |beta| < 1)"),
        });
    }
    let shifted = f_in * ((1.0 + beta) / (1.0 - beta)).sqrt();
    if !shifted.is_finite() {
        return Err(MeasureError::ModelError {
            model: "frequency",
            reason: format!("shifted frequency overflowed for {f_in} Hz at beta {beta}"),
        });
    }
    Ok(shifted)
}

/// Compute the radial velocity beta = v · d̂ / c for a constant velocity vector.
pub(super) fn compute_beta(velocity_ms: &[f64; 3], dir_j2000: &[f64; 3]) -> f64 {
    sofars::vm::pdp(velocity_ms, dir_j2000) / C_M_PER_S
}

/// Project casacore's Earth-orbital aberration vector after converting each
/// component from metres per second to beta, matching `Aberration::operator()`.
pub(super) fn compute_earth_beta(velocity_ms: &[f64; 3], dir_j2000: &[f64; 3]) -> f64 {
    let velocity_beta = velocity_ms.map(|component| component / C_M_PER_S);
    sofars::vm::pdp(&velocity_beta, dir_j2000)
}

/// Get direction in J2000 from the frame.
pub(super) fn get_direction_j2000(frame: &MeasFrame) -> Result<[f64; 3], MeasureError> {
    frame.cached_direction_j2000(|| {
        Ok(frame
            .direction_in(DirectionRef::J2000, "direction (for velocity projection)")?
            .cosines())
    })
}

/// Get direction in APP from the frame.
pub(super) fn get_direction_app(frame: &MeasFrame) -> Result<[f64; 3], MeasureError> {
    frame.cached_direction_app(|| {
        Ok(frame
            .direction_in(DirectionRef::APP, "direction (for velocity projection)")?
            .cosines())
    })
}

/// Get Earth's barycentric velocity in m/s (J2000).
pub(super) fn earth_velocity_ms(frame: &MeasFrame) -> Result<[f64; 3], MeasureError> {
    frame.cached_earth_velocity_ms(|| {
        let epoch = frame.epoch().ok_or(MeasureError::MissingFrameData {
            what: "epoch (for Earth orbital velocity)",
        })?;
        let tdb_mjd = epoch.convert_to(EpochRef::TDB, frame)?.value().as_mjd();
        Ok(earth_barycentric_velocity_ms(tdb_mjd))
    })
}

fn diurnal_aberration_factor(radius_m: f64, tdb_mjd: f64) -> f64 {
    let centuries_since_j2000 = (tdb_mjd - 51_544.5) / 36_525.0;
    let ut_to_st = 1.002_737_909_350_795
        + (5.9006e-11 + (-5.9e-15) * centuries_since_j2000) * centuries_since_j2000;
    (2.0 * std::f64::consts::PI) * radius_m / 86_400.0 * ut_to_st / C_M_PER_S
}

/// Compute the GEO↔TOPO beta term using casacore's diurnal-aberration model.
///
/// Casacore does not model this hop as a J2000 observer-velocity projection.
/// It uses the apparent source direction together with LAST, TDB, the
/// observatory radius, and geocentric latitude. Matching that formulation keeps
/// TOPO↔LSRK conversions in the sub-Hz regime required by spectral regridding.
pub(super) fn geo_topo_beta(
    frame: &MeasFrame,
    setjy_default_observer: bool,
) -> Result<f64, MeasureError> {
    let epoch = frame.epoch().ok_or(MeasureError::MissingFrameData {
        what: "epoch (for Earth rotation angle)",
    })?;
    let pos = frame.position().ok_or(MeasureError::MissingFrameData {
        what: "position (for diurnal velocity)",
    })?;
    // MCFrame::getLASTr extracts the fraction only after MVEpoch::get has
    // combined the day and fraction into one double. Keeping the split
    // fraction here can move a converted channel edge by one frequency ULP.
    let last = epoch
        .convert_to(EpochRef::LAST, frame)?
        .value()
        .as_mjd()
        .fract()
        * std::f64::consts::TAU;
    let tdb_mjd = epoch.convert_to(EpochRef::TDB, frame)?.value().as_mjd();
    let scale = if setjy_default_observer {
        // #3000: MVPosition::readjust(0) substitutes this dimensionless
        // speed in CASA's default setjy spectrum. It is not a site radius.
        1e-6
    } else {
        let xyz = pos.as_itrf();
        let r2_sqrt = (xyz[0] * xyz[0] + xyz[1] * xyz[1] + xyz[2] * xyz[2]).sqrt();
        let radius = if r2_sqrt.is_finite() && r2_sqrt > 0.0 {
            r2_sqrt
        } else {
            xyz[0].hypot(xyz[1]).hypot(xyz[2])
        };
        diurnal_aberration_factor(radius, tdb_mjd) * pos.geocentric_latitude_rad().cos()
    };
    let app_dir = get_direction_app(frame)?;
    let diurnal_dir = [-last.sin(), last.cos(), 0.0];
    let diurnal_beta = diurnal_dir.map(|component| component * scale);
    Ok(sofars::vm::pdp(&diurnal_beta, &app_dir))
}

// ---------------------------------------------------------------------------
// Frequency routing graph
// ---------------------------------------------------------------------------

const FREQ_ROUTING_EDGES: &[(FrequencyRef, FrequencyRef)] = &[
    (FrequencyRef::REST, FrequencyRef::LSRK),
    (FrequencyRef::LSRK, FrequencyRef::BARY),
    (FrequencyRef::LSRD, FrequencyRef::BARY),
    (FrequencyRef::LSRD, FrequencyRef::GALACTO),
    (FrequencyRef::BARY, FrequencyRef::LGROUP),
    (FrequencyRef::BARY, FrequencyRef::CMB),
    (FrequencyRef::BARY, FrequencyRef::GEO),
    (FrequencyRef::GEO, FrequencyRef::TOPO),
];

fn freq_ref_index(r: FrequencyRef) -> usize {
    match r {
        FrequencyRef::REST => 0,
        FrequencyRef::LSRK => 1,
        FrequencyRef::LSRD => 2,
        FrequencyRef::BARY => 3,
        FrequencyRef::GEO => 4,
        FrequencyRef::TOPO => 5,
        FrequencyRef::GALACTO => 6,
        FrequencyRef::LGROUP => 7,
        FrequencyRef::CMB => 8,
        FrequencyRef::Undefined => 9,
    }
}

pub(super) fn find_freq_path(
    source: FrequencyRef,
    target: FrequencyRef,
) -> Result<Vec<FrequencyRef>, MeasureError> {
    use std::collections::VecDeque;

    let mut visited = [false; NUM_FREQ_REFS + 1];
    let mut parent: [Option<FrequencyRef>; NUM_FREQ_REFS + 1] = [None; NUM_FREQ_REFS + 1];
    let mut queue = VecDeque::new();

    visited[freq_ref_index(source)] = true;
    queue.push_back(source);

    let mut found = false;

    while let Some(current) = queue.pop_front() {
        if current == target {
            found = true;
            break;
        }

        for &(a, b) in FREQ_ROUTING_EDGES {
            let neighbor = if a == current {
                b
            } else if b == current {
                a
            } else {
                continue;
            };
            let idx = freq_ref_index(neighbor);
            if !visited[idx] {
                visited[idx] = true;
                parent[idx] = Some(current);
                queue.push_back(neighbor);
            }
        }
    }

    if found {
        let mut path = Vec::new();
        let mut cur = target;
        while cur != source {
            path.push(cur);
            cur = parent[freq_ref_index(cur)].expect("BFS parent must be set");
        }
        path.reverse();
        return Ok(path);
    }

    Err(MeasureError::NotYetImplemented {
        route: format!("{source} → {target} (no route found)"),
    })
}

// ---------------------------------------------------------------------------
// Frequency hop implementations
// ---------------------------------------------------------------------------

fn apply_freq_hop(
    hz: f64,
    from: FrequencyRef,
    to: FrequencyRef,
    frame: &MeasFrame,
) -> Result<f64, MeasureError> {
    use FrequencyRef::*;

    match (from, to) {
        // REST ↔ LSRK: requires radial velocity in frame
        // The REST frame is the source rest frame. To convert REST → LSRK,
        // we need the radial velocity of the source in the LSRK frame.
        // f_lsrk = f_rest * sqrt((1 - v/c) / (1 + v/c))  [source receding → v positive → redshift]
        (REST, LSRK) => {
            let rv = frame
                .radial_velocity()
                .ok_or(MeasureError::MissingFrameData {
                    what: "radial_velocity (for REST frequency conversion)",
                })?;
            // Get the radial velocity in LSRK m/s
            let rv_lsrk = rv.convert_to(super::radial_velocity::RadialVelocityRef::LSRK, frame)?;
            let beta = rv_lsrk.ms() / C_M_PER_S;
            // Source receding (positive velocity) → frequency decreases → negative beta for doppler_shift
            doppler_shift(hz, -beta)
        }
        (LSRK, REST) => {
            let rv = frame
                .radial_velocity()
                .ok_or(MeasureError::MissingFrameData {
                    what: "radial_velocity (for REST frequency conversion)",
                })?;
            let rv_lsrk = rv.convert_to(super::radial_velocity::RadialVelocityRef::LSRK, frame)?;
            let beta = rv_lsrk.ms() / C_M_PER_S;
            doppler_shift(hz, beta)
        }

        // LSRK ↔ BARY: 20 km/s solar motion
        (LSRK, BARY) => {
            let d = get_direction_j2000(frame)?;
            let beta = compute_beta(&LSRK_VELOCITY, &d);
            doppler_shift(hz, beta)
        }
        (BARY, LSRK) => {
            let d = get_direction_j2000(frame)?;
            let beta = compute_beta(&LSRK_VELOCITY, &d);
            doppler_shift(hz, -beta)
        }

        // LSRD ↔ BARY: dynamical solar motion
        (LSRD, BARY) => {
            let d = get_direction_j2000(frame)?;
            let beta = compute_beta(&LSRD_VELOCITY, &d);
            doppler_shift(hz, beta)
        }
        (BARY, LSRD) => {
            let d = get_direction_j2000(frame)?;
            let beta = compute_beta(&LSRD_VELOCITY, &d);
            doppler_shift(hz, -beta)
        }

        // LSRD ↔ GALACTO: galactic rotation
        (LSRD, GALACTO) => {
            let d = get_direction_j2000(frame)?;
            let beta = compute_beta(&GALACTO_VELOCITY, &d);
            doppler_shift(hz, -beta)
        }
        (GALACTO, LSRD) => {
            let d = get_direction_j2000(frame)?;
            let beta = compute_beta(&GALACTO_VELOCITY, &d);
            doppler_shift(hz, beta)
        }

        // BARY ↔ LGROUP
        (LGROUP, BARY) => {
            let d = get_direction_j2000(frame)?;
            let beta = compute_beta(&LGROUP_VELOCITY, &d);
            doppler_shift(hz, beta)
        }
        (BARY, LGROUP) => {
            let d = get_direction_j2000(frame)?;
            let beta = compute_beta(&LGROUP_VELOCITY, &d);
            doppler_shift(hz, -beta)
        }

        // BARY ↔ CMB
        (CMB, BARY) => {
            let d = get_direction_j2000(frame)?;
            let beta = compute_beta(&CMB_VELOCITY, &d);
            doppler_shift(hz, beta)
        }
        (BARY, CMB) => {
            let d = get_direction_j2000(frame)?;
            let beta = compute_beta(&CMB_VELOCITY, &d);
            doppler_shift(hz, -beta)
        }

        // BARY ↔ GEO: Earth orbital velocity (epoch-dependent)
        (BARY, GEO) => {
            let d = get_direction_j2000(frame)?;
            let v_earth = earth_velocity_ms(frame)?;
            let beta = compute_earth_beta(&v_earth, &d);
            doppler_shift(hz, beta)
        }
        (GEO, BARY) => {
            let d = get_direction_j2000(frame)?;
            let v_earth = earth_velocity_ms(frame)?;
            let beta = compute_earth_beta(&v_earth, &d);
            doppler_shift(hz, -beta)
        }

        // GEO ↔ TOPO: diurnal rotation velocity
        (GEO, TOPO) => {
            let beta = geo_topo_beta(frame, frame.setjy_default_observer)?;
            doppler_shift(hz, beta)
        }
        (TOPO, GEO) => {
            let beta = geo_topo_beta(frame, frame.setjy_default_observer)?;
            doppler_shift(hz, -beta)
        }

        _ => Err(MeasureError::NotYetImplemented {
            route: format!("{from} → {to}"),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::measures::direction::{DirectionRef, MDirection};
    use crate::measures::epoch::{EpochRef, MEpoch};
    use crate::measures::provider::test_measures;

    #[test]
    fn frequency_ref_parse_all() {
        for r in FrequencyRef::ALL {
            let parsed: FrequencyRef = r.as_str().parse().unwrap();
            assert_eq!(parsed, r);
        }
    }

    #[test]
    fn casa_frequency_frame_accepts_only_unambiguous_prefixes() {
        for (input, expected) in [
            ("b", CasaFrequencyFrame::Defined(FrequencyRef::BARY)),
            (
                "BARYCENTER",
                CasaFrequencyFrame::Defined(FrequencyRef::BARY),
            ),
            (
                "LSRKanything",
                CasaFrequencyFrame::Defined(FrequencyRef::LSRK),
            ),
            ("GEOCENTER", CasaFrequencyFrame::Defined(FrequencyRef::GEO)),
            ("UNDEF", CasaFrequencyFrame::Undefined),
        ] {
            assert_eq!(input.parse::<CasaFrequencyFrame>().unwrap(), expected);
        }
        for input in ["", "L", "LSR", "G", " BAD"] {
            assert!(input.parse::<CasaFrequencyFrame>().is_err(), "{input}");
        }
    }

    #[test]
    fn undefined_reference_round_trips_and_has_no_cross_frame_route() {
        let undefined = FrequencyRef::Undefined;
        assert_eq!("Undefined".parse::<FrequencyRef>().unwrap(), undefined);
        assert_eq!(undefined.as_str(), "Undefined");
        assert_eq!(undefined.casacore_code(), 64);
        assert_eq!(FrequencyRef::from_casacore_code(64), Some(undefined));
        let value = MFrequency::new(1.4e9, undefined);
        let frame = MeasFrame::new();
        assert_eq!(value.convert_to(undefined, &frame).unwrap().hz(), 1.4e9);
        assert!(value.convert_to(FrequencyRef::LSRK, &frame).is_err());
        assert!(
            MFrequency::new(1.4e9, FrequencyRef::LSRK)
                .convert_to(undefined, &frame)
                .is_err()
        );
        let mut converter = MFrequencyConverter::new(undefined, FrequencyRef::LSRK);
        assert!(converter.convert_hz(1.4e9, &frame).is_err());
        let mut identity = MFrequencyConverter::new(undefined, undefined);
        assert_eq!(identity.convert_hz(1.4e9, &frame).unwrap().hz(), 1.4e9);
    }

    #[test]
    fn setjy_default_applies_only_to_frequency_until_a_position_is_supplied() {
        use crate::measures::position::MPosition;
        use crate::measures::radial_velocity::{MRadialVelocity, RadialVelocityRef};

        // casacore 3.7.1 MCFrequency, default MPosition and a fixed APP direction.
        let default = MeasFrame::new()
            .with_measures(test_measures())
            .with_epoch(MEpoch::from_mjd_seconds(
                5_084_555_502.498_342_5,
                EpochRef::UTC,
            ))
            .with_dut1(-0.177_132_293_810_649_1)
            .with_direction(MDirection::from_angles(
                0.,
                -std::f64::consts::FRAC_PI_6,
                DirectionRef::APP,
            ))
            .with_setjy_default_observer();
        let origin = default
            .clone()
            .with_position(MPosition::new_itrf(0., 0., 0.));
        assert_eq!(default.position().unwrap().as_itrf(), [0.; 3]);
        for (source, target, expected) in [
            (
                FrequencyRef::TOPO,
                FrequencyRef::GEO,
                1_400_001_152.665_111_8,
            ),
            (
                FrequencyRef::GEO,
                FrequencyRef::TOPO,
                1_399_998_847.335_837_4,
            ),
        ] {
            let input = MFrequency::new(1.4e9, source);
            let converted = input.convert_to(target, &default).unwrap().hz();
            assert!((converted - expected).abs() < 1e-6, "{converted} Hz");
            assert_eq!(input.convert_to(target, &origin).unwrap().hz(), input.hz());
        }
        for (source, target) in [
            (RadialVelocityRef::TOPO, RadialVelocityRef::GEO),
            (RadialVelocityRef::GEO, RadialVelocityRef::TOPO),
        ] {
            let velocity = MRadialVelocity::new(1000., source);
            for frame in [&default, &origin] {
                let converted = velocity.convert_to(target, frame).unwrap().ms();
                assert!((converted - velocity.ms()).abs() < 1e-7, "{converted} m/s");
            }
        }
    }

    #[test]
    fn topo_geocentric_channel_edge_uses_casacore_scalar_sidereal_time() {
        use crate::measures::position::MPosition;

        // CASA 6.7.6 MCFrequency/MCFrame values at refim_point_withline's
        // first integration. Pin APP and DUT1 to isolate the diurnal hop
        // from direction-conversion and external EOP-table differences.
        let frame = MeasFrame::new()
            .with_measures(test_measures())
            .with_epoch(MEpoch::from_mjd(54_793.790_280_962_98, EpochRef::UTC))
            .with_dut1(-0.553_816_432_367_572)
            .with_position(MPosition::new_itrf(
                -1_601_185.365_000_001_9,
                -5_041_977.546_999_999,
                3_554_875.870_000_000_6,
            ))
            .with_direction(MDirection::from_cosines(
                [
                    0.378_060_949_421_031_24,
                    -0.656_335_950_100_960_8,
                    0.652_911_203_095_748_5,
                ],
                DirectionRef::APP,
            ));
        let expected_hz = 1_549_998_692.440_578_f64;
        let converted = MFrequency::new(1.55e9, FrequencyRef::TOPO)
            .convert_to(FrequencyRef::GEO, &frame)
            .unwrap();
        assert_eq!(converted.hz().to_bits(), expected_hz.to_bits());

        let converted = MFrequencyConverter::new(FrequencyRef::TOPO, FrequencyRef::GEO)
            .convert_hz(1.55e9, &frame)
            .unwrap();
        assert_eq!(converted.hz().to_bits(), expected_hz.to_bits());
    }

    #[test]
    fn ordered_converter_reuses_casacore_dut1_within_interpolation_interval() {
        let mut interpolation = CasacoreDut1Interpolation::default();
        let first = MeasFrame::new().with_dut1(0.1);
        let within_interval = MeasFrame::new().with_dut1(0.2);
        let after_interval = MeasFrame::new().with_dut1(0.3);

        assert_eq!(
            interpolation.value_seconds(58_574.0, &first).unwrap(),
            Some(0.1)
        );
        assert_eq!(
            interpolation
                .value_seconds(58_574.02, &within_interval)
                .unwrap(),
            Some(0.1)
        );
        assert_eq!(
            interpolation
                .value_seconds(58_574.05, &after_interval)
                .unwrap(),
            Some(0.3)
        );
    }

    #[test]
    fn lsrk_to_bary_needs_direction() {
        let f = MFrequency::new(1.42e9, FrequencyRef::LSRK);
        let frame = MeasFrame::new(); // no direction
        let result = f.convert_to(FrequencyRef::BARY, &frame);
        assert!(matches!(result, Err(MeasureError::MissingFrameData { .. })));
    }

    #[test]
    fn lsrk_to_bary_roundtrip() {
        let f = MFrequency::new(1.42e9, FrequencyRef::LSRK);
        let dir = MDirection::from_angles(0.0, 0.5, DirectionRef::J2000);
        let frame = MeasFrame::new().with_direction(dir);

        let bary = f.convert_to(FrequencyRef::BARY, &frame).unwrap();
        let back = bary.convert_to(FrequencyRef::LSRK, &frame).unwrap();

        let diff = (back.hz() - f.hz()).abs();
        assert!(diff < 0.01, "Roundtrip error: {diff} Hz");
    }

    #[test]
    fn rest_needs_radial_velocity() {
        let f = MFrequency::new(1.42e9, FrequencyRef::REST);
        let dir = MDirection::from_angles(0.0, 0.5, DirectionRef::J2000);
        let frame = MeasFrame::new().with_direction(dir);
        let result = f.convert_to(FrequencyRef::LSRK, &frame);
        assert!(matches!(result, Err(MeasureError::MissingFrameData { .. })));
    }

    #[test]
    fn line_name_hi_resolves_from_runtime_catalog() {
        let f = MFrequency::from_line_name("HI", test_measures().as_ref()).unwrap();
        assert_eq!(f.refer(), FrequencyRef::REST);
        assert!((f.hz() - 1.420_405_752e9).abs() < 5.0e3);
    }

    #[test]
    fn line_name_unknown_is_rejected() {
        let error =
            MFrequency::from_line_name("NOT_A_REAL_LINE", test_measures().as_ref()).unwrap_err();
        assert!(matches!(error, MeasureError::UnknownLineName { .. }));
    }

    #[test]
    fn rest_to_lsrk_with_radial_velocity() {
        use crate::measures::radial_velocity::{MRadialVelocity, RadialVelocityRef};
        // Source at 1000 km/s in LSRK → should see a redshift
        let rv = MRadialVelocity::new(1_000_000.0, RadialVelocityRef::LSRK);
        let dir = MDirection::from_angles(0.0, 0.5, DirectionRef::J2000);
        let frame = MeasFrame::new()
            .with_direction(dir)
            .with_radial_velocity(rv);
        let f_rest = MFrequency::new(1.42e9, FrequencyRef::REST);
        let f_lsrk = f_rest.convert_to(FrequencyRef::LSRK, &frame).unwrap();
        // Receding source → observed frequency should be lower
        assert!(f_lsrk.hz() < f_rest.hz());
        // Roundtrip
        let back = f_lsrk.convert_to(FrequencyRef::REST, &frame).unwrap();
        assert!((back.hz() - f_rest.hz()).abs() < 0.1);
    }

    #[test]
    fn identity_conversion() {
        let f = MFrequency::new(1.42e9, FrequencyRef::LSRK);
        let frame = MeasFrame::new();
        let same = f.convert_to(FrequencyRef::LSRK, &frame).unwrap();
        assert_eq!(same.hz(), f.hz());
    }

    #[test]
    fn lsrk_to_bary_reasonable_shift() {
        // The LSRK velocity is 20 km/s. Maximum Doppler shift at 1.4 GHz
        // is about 20/3e5 * 1.4e9 ≈ 93 kHz.
        let f = MFrequency::new(1.4e9, FrequencyRef::LSRK);
        let dir = MDirection::from_angles(0.0, 0.0, DirectionRef::J2000);
        let frame = MeasFrame::new().with_direction(dir);

        let bary = f.convert_to(FrequencyRef::BARY, &frame).unwrap();
        let shift = (bary.hz() - f.hz()).abs();
        // Should be < 20 km/s / c * 1.4 GHz ≈ 93 kHz
        assert!(shift < 100_000.0, "shift = {shift} Hz, expected < 100 kHz");
    }

    #[test]
    fn casacore_code_roundtrip() {
        for r in FrequencyRef::ALL {
            let code = r.casacore_code();
            assert_eq!(FrequencyRef::from_casacore_code(code), Some(r));
        }
    }

    #[test]
    fn casacore_code_known_values() {
        assert_eq!(FrequencyRef::REST.casacore_code(), 0);
        assert_eq!(FrequencyRef::LSRK.casacore_code(), 1);
        assert_eq!(FrequencyRef::TOPO.casacore_code(), 5);
        assert_eq!(FrequencyRef::CMB.casacore_code(), 8);
    }

    #[test]
    fn reusable_converter_preserves_casacore_aberration_anchor() {
        let anchor_mjd = 58_574.453_934_895_835;
        let next_mjd = anchor_mjd + 0.01;
        let direction = MDirection::from_angles(3.25, 0.55, DirectionRef::J2000);
        let anchor_frame = MeasFrame::new()
            .with_epoch(MEpoch::from_mjd(anchor_mjd, EpochRef::TDB))
            .with_direction(direction.clone());
        let next_frame = MeasFrame::new()
            .with_epoch(MEpoch::from_mjd(next_mjd, EpochRef::TDB))
            .with_direction(direction);
        let frequency_hz = 3.0e9;

        let mut converter = MFrequencyConverter::new(FrequencyRef::BARY, FrequencyRef::GEO);
        converter.convert_hz(frequency_hz, &anchor_frame).unwrap();
        let interpolated = converter.convert_hz(frequency_hz, &next_frame).unwrap();

        let (mut expected_velocity, derivative) =
            earth_barycentric_velocity_and_derivative(anchor_mjd);
        for axis in 0..3 {
            expected_velocity[axis] += (next_mjd - anchor_mjd) * derivative[axis];
        }
        let expected_frame = next_frame.with_cached_earth_velocity_ms(expected_velocity);
        let expected = MFrequency::new(frequency_hz, FrequencyRef::BARY)
            .convert_to(FrequencyRef::GEO, &expected_frame)
            .unwrap();

        assert_eq!(interpolated.hz().to_bits(), expected.hz().to_bits());
    }

    #[test]
    fn reusable_converter_refreshes_outside_casacore_interval() {
        let anchor_mjd = 58_574.453_934_895_835;
        let next_mjd = anchor_mjd + CasacoreAberrationInterpolation::INTERVAL_DAYS + 0.001;
        let direction = MDirection::from_angles(3.25, 0.55, DirectionRef::J2000);
        let anchor_frame = MeasFrame::new()
            .with_epoch(MEpoch::from_mjd(anchor_mjd, EpochRef::TDB))
            .with_direction(direction.clone());
        let next_frame = MeasFrame::new()
            .with_epoch(MEpoch::from_mjd(next_mjd, EpochRef::TDB))
            .with_direction(direction);
        let frequency_hz = 3.0e9;

        let mut converter = MFrequencyConverter::new(FrequencyRef::BARY, FrequencyRef::GEO);
        converter.convert_hz(frequency_hz, &anchor_frame).unwrap();
        let refreshed = converter.convert_hz(frequency_hz, &next_frame).unwrap();
        let stateless = MFrequency::new(frequency_hz, FrequencyRef::BARY)
            .convert_to(FrequencyRef::GEO, &next_frame)
            .unwrap();

        assert_eq!(refreshed.hz().to_bits(), stateless.hz().to_bits());
    }

    #[test]
    fn dut1_and_aberration_caches_survive_errors_and_reject_non_finite_epochs() {
        #[derive(Debug)]
        struct FailingEopProvider;
        impl MeasuresProvider for FailingEopProvider {
            fn eop_values(
                &self,
                _utc_mjd: f64,
            ) -> Result<Option<crate::measures::EopValues>, String> {
                Err("transient EOP read failure".to_string())
            }
        }

        let mut dut1 = CasacoreDut1Interpolation::default();
        let good_first = MeasFrame::new().with_dut1(0.1);
        let failing = MeasFrame::new().with_measures(std::sync::Arc::new(FailingEopProvider));
        let good_second = MeasFrame::new().with_dut1(0.25);

        assert_eq!(
            dut1.value_seconds(59_000.0, &good_first).unwrap(),
            Some(0.1)
        );
        assert!(dut1.value_seconds(59_001.0, &failing).is_err());
        // Failed refresh must not advance anchor_utc_mjd to 59_001.0.
        assert_eq!(
            dut1.value_seconds(59_001.0, &good_second).unwrap(),
            Some(0.25)
        );
        // Non-finite MJD must error without poisoning the cache.
        assert!(matches!(
            dut1.value_seconds(f64::NAN, &good_second),
            Err(MeasureError::ModelError { .. })
        ));
        assert_eq!(
            dut1.value_seconds(59_001.01, &good_first).unwrap(),
            Some(0.25)
        );

        let mut aberration = CasacoreAberrationInterpolation::default();
        assert!(matches!(
            aberration.velocity_ms(f64::NAN),
            Err(MeasureError::ModelError { .. })
        ));
        let v = aberration.velocity_ms(59_000.0).unwrap();
        assert!(v.iter().all(|c| c.is_finite()));
        assert!(matches!(
            aberration.velocity_ms(f64::INFINITY),
            Err(MeasureError::ModelError { .. })
        ));
        let v2 = aberration.velocity_ms(59_000.01).unwrap();
        assert!(v2.iter().all(|c| c.is_finite()));
    }

    #[test]
    fn converter_resolves_utc_epoch_offset_for_dut1_lookup() {
        use crate::measures::position::MPosition;
        use std::sync::Mutex;

        #[derive(Debug)]
        struct RecordingProvider {
            seen_eop_mjds: Mutex<Vec<f64>>,
        }
        impl MeasuresProvider for RecordingProvider {
            fn eop_values(
                &self,
                utc_mjd: f64,
            ) -> Result<Option<crate::measures::EopValues>, String> {
                self.seen_eop_mjds.lock().unwrap().push(utc_mjd);
                Ok(Some(crate::measures::EopValues {
                    dut1_seconds: -0.1,
                    x_arcsec: 0.0,
                    y_arcsec: 0.0,
                    dx_mas: 0.0,
                    dy_mas: 0.0,
                    is_predicted: false,
                }))
            }
            fn tai_minus_utc_seconds(&self, _utc_mjd: f64) -> Result<f64, String> {
                Ok(37.0)
            }
            fn utc_from_tai_mjd(&self, tai_mjd: f64) -> Result<f64, String> {
                Ok(tai_mjd - 37.0 / 86_400.0)
            }
        }

        let provider = std::sync::Arc::new(RecordingProvider {
            seen_eop_mjds: Mutex::new(Vec::new()),
        });
        let offset_epoch = MEpoch::from_mjd(0.01, EpochRef::UTC)
            .with_offset(MEpoch::from_mjd(59_000.0, EpochRef::UTC));
        let frame = MeasFrame::new()
            .with_measures(provider.clone())
            .with_epoch(offset_epoch)
            .with_position(MPosition::new_itrf(-1_601_185.0, -5_041_977.0, 3_554_875.0))
            .with_direction(MDirection::from_angles(1.0, 0.5, DirectionRef::APP));

        let mut converter = MFrequencyConverter::new(FrequencyRef::TOPO, FrequencyRef::GEO);
        let converted = converter.convert_hz(1.42e9, &frame).unwrap();
        assert!(converted.hz().is_finite());

        let mjds = provider.seen_eop_mjds.lock().unwrap();
        assert!(
            mjds.iter().all(|&m| (m - 59_000.01).abs() < 1e-6),
            "expected all EOP lookups near 59000.01, saw {mjds:?}"
        );
    }

    #[test]
    fn frequency_static_frames_match_casa_677_and_reject_invalid_shifts() {
        use crate::measures::position::MPosition;
        use crate::measures::radial_velocity::{MRadialVelocity, RadialVelocityRef};

        let dir = MDirection::from_angles(1.0, 0.5, DirectionRef::J2000);
        let frame = MeasFrame::new()
            .with_direction(dir)
            .with_radial_velocity(MRadialVelocity::new(100_000.0, RadialVelocityRef::LSRK));
        let f = MFrequency::new(1.42e9, FrequencyRef::LSRK);
        // CASA 6.7.7-19 me.measure(me.frequency('LSRK', '1.42e9Hz'), target)
        for (target, expected_hz) in [
            (FrequencyRef::REST, 1_420_473_740.039_693),
            (FrequencyRef::LSRD, 1_419_997_525.897_633_8),
            (FrequencyRef::BARY, 1_419_962_791.355_297_3),
            (FrequencyRef::GALACTO, 1_419_722_534.431_74),
            (FrequencyRef::LGROUP, 1_419_195_190.261_681_8),
            (FrequencyRef::CMB, 1_420_609_510.263_985),
        ] {
            let out = f.convert_to(target, &frame).unwrap();
            assert!(
                (out.hz() - expected_hz).abs() < 1e-3,
                "{target}: got {}, expected {expected_hz}",
                out.hz()
            );
        }

        // Zero rest frequency remains zero under subluminal shifts.
        let zero = MFrequency::new(0.0, FrequencyRef::REST)
            .convert_to(FrequencyRef::LSRK, &frame)
            .unwrap();
        assert_eq!(zero.hz(), 0.0);

        // Non-finite frequencies and |rv| >= c shifts fail cleanly.
        assert!(matches!(
            MFrequency::new(f64::NAN, FrequencyRef::LSRK).convert_to(FrequencyRef::BARY, &frame),
            Err(MeasureError::ModelError { .. })
        ));
        for bad_rv in [C_M_PER_S, -C_M_PER_S, 2.0 * C_M_PER_S, f64::NAN] {
            let bad_frame = frame
                .clone()
                .with_radial_velocity(MRadialVelocity::new(bad_rv, RadialVelocityRef::LSRK));
            assert!(
                matches!(
                    MFrequency::new(1.0e9, FrequencyRef::REST)
                        .convert_to(FrequencyRef::LSRK, &bad_frame),
                    Err(MeasureError::ModelError { .. })
                ),
                "expected ModelError for rv={bad_rv}"
            );
        }

        // Superluminal synthetic observer radius on GEO->TOPO fails cleanly.
        let superluminal = MeasFrame::new()
            .with_measures(test_measures())
            .with_epoch(MEpoch::from_mjd(59_000.0, EpochRef::UTC))
            .with_position(MPosition::new_itrf(1.0e15, 0.0, 0.0))
            .with_direction(MDirection::from_angles(1.0, 0.0, DirectionRef::APP));
        assert!(matches!(
            MFrequency::new(1.4e9, FrequencyRef::GEO).convert_to(FrequencyRef::TOPO, &superluminal),
            Err(MeasureError::ModelError { .. })
        ));
    }
}
