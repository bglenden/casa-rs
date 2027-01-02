// SPDX-License-Identifier: LGPL-3.0-or-later
//! Radial velocity measure: line-of-sight velocities in various reference frames.
//!
//! This module provides:
//!
//! - [`RadialVelocityRef`] — velocity reference frame types (LSRK, BARY, GEO, etc.).
//! - [`MRadialVelocity`] — a radial velocity in a specified reference frame,
//!   equivalent to C++ `MRadialVelocity`.
//!
//! Each frame change composes the source velocity with the projected frame
//! velocity, as in casacore's `MCRadialVelocity::doConvert`. The projections
//! are shared with [`MFrequency`](super::frequency::MFrequency).

use std::collections::VecDeque;
use std::fmt;
use std::str::FromStr;

use super::error::MeasureError;
use super::frame::MeasFrame;
use super::frequency::{
    C_M_PER_S, CMB_VELOCITY, GALACTO_VELOCITY, LGROUP_VELOCITY, LSRD_VELOCITY, LSRK_VELOCITY,
    compute_beta, compute_earth_beta, earth_velocity_ms, geo_topo_beta, get_direction_j2000,
};

// ---------------------------------------------------------------------------
// RadialVelocityRef
// ---------------------------------------------------------------------------

/// Velocity reference frame types for radial velocity measures.
///
/// Corresponds to C++ `MRadialVelocity::Types`. These are the same frames
/// as [`FrequencyRef`](super::frequency::FrequencyRef) minus REST.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RadialVelocityRef {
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
}

/// Total number of RadialVelocityRef variants.
const NUM_RV_REFS: usize = 8;

impl RadialVelocityRef {
    /// Returns the C++ casacore integer code for this reference type.
    ///
    /// These codes match the `MRadialVelocity::Types` enum values defined in
    /// C++ `MRadialVelocity.h`.
    pub fn casacore_code(self) -> i32 {
        match self {
            Self::LSRK => 0,
            Self::LSRD => 1,
            Self::BARY => 2,
            Self::GEO => 3,
            Self::TOPO => 4,
            Self::GALACTO => 5,
            Self::LGROUP => 6,
            Self::CMB => 7,
        }
    }

    /// Converts a C++ casacore integer code to the corresponding reference type.
    pub fn from_casacore_code(code: i32) -> Option<Self> {
        match code {
            0 => Some(Self::LSRK),
            1 => Some(Self::LSRD),
            2 => Some(Self::BARY),
            3 => Some(Self::GEO),
            4 => Some(Self::TOPO),
            5 => Some(Self::GALACTO),
            6 => Some(Self::LGROUP),
            7 => Some(Self::CMB),
            _ => None,
        }
    }

    /// All reference types in canonical order.
    pub const ALL: [RadialVelocityRef; NUM_RV_REFS] = [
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
            Self::LSRK => "LSRK",
            Self::LSRD => "LSRD",
            Self::BARY => "BARY",
            Self::GEO => "GEO",
            Self::TOPO => "TOPO",
            Self::GALACTO => "GALACTO",
            Self::LGROUP => "LGROUP",
            Self::CMB => "CMB",
        }
    }
}

impl FromStr for RadialVelocityRef {
    type Err = MeasureError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_uppercase().as_str() {
            "LSRK" => Ok(Self::LSRK),
            "LSRD" => Ok(Self::LSRD),
            "BARY" | "BARYCENTRIC" => Ok(Self::BARY),
            "GEO" | "GEOCENTRIC" => Ok(Self::GEO),
            "TOPO" | "TOPOCENTRIC" => Ok(Self::TOPO),
            "GALACTO" | "GALACTOCENTRIC" => Ok(Self::GALACTO),
            "LGROUP" => Ok(Self::LGROUP),
            "CMB" => Ok(Self::CMB),
            _ => Err(MeasureError::UnknownRefType {
                input: s.to_owned(),
            }),
        }
    }
}

impl fmt::Display for RadialVelocityRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

// ---------------------------------------------------------------------------
// MRadialVelocity
// ---------------------------------------------------------------------------

/// A radial velocity in a specified reference frame.
///
/// `MRadialVelocity` stores a velocity in m/s with an associated reference frame.
/// This is the Rust equivalent of C++ `casa::MRadialVelocity`.
///
/// # Conversions
///
/// Use [`convert_to`](MRadialVelocity::convert_to) to transform between frames.
/// Most conversions require a direction in the [`MeasFrame`] (for velocity
/// projection). Some also need epoch and position.
///
/// # Examples
///
/// ```
/// use casa_core::measures::radial_velocity::{MRadialVelocity, RadialVelocityRef};
/// use casa_core::measures::direction::{MDirection, DirectionRef};
/// use casa_core::measures::MeasFrame;
///
/// let rv = MRadialVelocity::new(100_000.0, RadialVelocityRef::LSRK); // 100 km/s
/// let dir = MDirection::from_angles(0.0, 0.0, DirectionRef::J2000);
/// let frame = MeasFrame::new().with_direction(dir);
/// let bary = rv.convert_to(RadialVelocityRef::BARY, &frame).unwrap();
/// // Velocity shift depends on direction relative to solar motion
/// assert!((bary.ms() - 100_000.0).abs() < 25_000.0);
/// ```
#[derive(Debug, Clone)]
pub struct MRadialVelocity {
    ms: f64,
    refer: RadialVelocityRef,
}

impl MRadialVelocity {
    /// Creates a new radial velocity from a value in m/s and a reference frame.
    pub fn new(ms: f64, refer: RadialVelocityRef) -> Self {
        Self { ms, refer }
    }

    /// Returns the velocity in m/s.
    pub fn ms(&self) -> f64 {
        self.ms
    }

    /// Returns the reference frame.
    pub fn refer(&self) -> RadialVelocityRef {
        self.refer
    }

    /// Converts this radial velocity to a different reference frame.
    ///
    /// Positive velocities denote recession. Each step applies relativistic
    /// velocity addition along the line of sight. A missing direction, epoch
    /// or position required by the route returns [`MeasureError::MissingFrameData`].
    pub fn convert_to(
        &self,
        target: RadialVelocityRef,
        frame: &MeasFrame,
    ) -> Result<MRadialVelocity, MeasureError> {
        if !self.ms.is_finite() {
            return Err(MeasureError::ModelError {
                model: "radial_velocity",
                reason: format!("non-finite radial velocity: {} m/s", self.ms),
            });
        }
        if self.refer == target {
            return Ok(self.clone());
        }
        let path = find_rv_path(self.refer, target)?;
        let mut ms = self.ms;
        let mut current_ref = self.refer;

        for next_ref in path {
            ms = apply_rv_hop(ms, current_ref, next_ref, frame)?;
            current_ref = next_ref;
        }

        Ok(MRadialVelocity { ms, refer: target })
    }
}

impl fmt::Display for MRadialVelocity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.ms.abs() >= 1000.0 {
            write!(
                f,
                "RadialVelocity: {:.3} km/s {}",
                self.ms / 1000.0,
                self.refer
            )
        } else {
            write!(f, "RadialVelocity: {:.3} m/s {}", self.ms, self.refer)
        }
    }
}

// ---------------------------------------------------------------------------
// Routing graph (same topology as frequency)
// ---------------------------------------------------------------------------

const RV_ROUTING_EDGES: &[(RadialVelocityRef, RadialVelocityRef)] = &[
    (RadialVelocityRef::LSRK, RadialVelocityRef::BARY),
    (RadialVelocityRef::LSRD, RadialVelocityRef::BARY),
    (RadialVelocityRef::LSRD, RadialVelocityRef::GALACTO),
    (RadialVelocityRef::BARY, RadialVelocityRef::LGROUP),
    (RadialVelocityRef::BARY, RadialVelocityRef::CMB),
    (RadialVelocityRef::BARY, RadialVelocityRef::GEO),
    (RadialVelocityRef::GEO, RadialVelocityRef::TOPO),
];

fn rv_ref_index(r: RadialVelocityRef) -> usize {
    match r {
        RadialVelocityRef::LSRK => 0,
        RadialVelocityRef::LSRD => 1,
        RadialVelocityRef::BARY => 2,
        RadialVelocityRef::GEO => 3,
        RadialVelocityRef::TOPO => 4,
        RadialVelocityRef::GALACTO => 5,
        RadialVelocityRef::LGROUP => 6,
        RadialVelocityRef::CMB => 7,
    }
}

fn find_rv_path(
    source: RadialVelocityRef,
    target: RadialVelocityRef,
) -> Result<Vec<RadialVelocityRef>, MeasureError> {
    let mut visited = [false; NUM_RV_REFS];
    let mut parent: [Option<RadialVelocityRef>; NUM_RV_REFS] = [None; NUM_RV_REFS];
    let mut queue = VecDeque::new();

    visited[rv_ref_index(source)] = true;
    queue.push_back(source);

    let mut found = false;

    while let Some(current) = queue.pop_front() {
        if current == target {
            found = true;
            break;
        }

        for &(a, b) in RV_ROUTING_EDGES {
            let neighbor = if a == current {
                b
            } else if b == current {
                a
            } else {
                continue;
            };
            let idx = rv_ref_index(neighbor);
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
            cur = parent[rv_ref_index(cur)].expect("BFS parent must be set");
        }
        path.reverse();
        return Ok(path);
    }

    Err(MeasureError::NotYetImplemented {
        route: format!("{source} → {target} (no route found)"),
    })
}

// ---------------------------------------------------------------------------
// Hop implementations
// ---------------------------------------------------------------------------

fn apply_rv_hop(
    ms: f64,
    from: RadialVelocityRef,
    to: RadialVelocityRef,
    frame: &MeasFrame,
) -> Result<f64, MeasureError> {
    use RadialVelocityRef::*;

    let project = |velocity| get_direction_j2000(frame).map(|d| compute_beta(velocity, &d));
    let frame_beta = match (from, to) {
        (LSRK, BARY) => project(&LSRK_VELOCITY)?,
        (BARY, LSRK) => -project(&LSRK_VELOCITY)?,
        (LSRD, BARY) => project(&LSRD_VELOCITY)?,
        (BARY, LSRD) => -project(&LSRD_VELOCITY)?,
        (LSRD, GALACTO) => -project(&GALACTO_VELOCITY)?,
        (GALACTO, LSRD) => project(&GALACTO_VELOCITY)?,
        (LGROUP, BARY) => project(&LGROUP_VELOCITY)?,
        (BARY, LGROUP) => -project(&LGROUP_VELOCITY)?,
        (CMB, BARY) => project(&CMB_VELOCITY)?,
        (BARY, CMB) => -project(&CMB_VELOCITY)?,
        (BARY, GEO) | (GEO, BARY) => {
            let d = get_direction_j2000(frame)?;
            let beta = compute_earth_beta(&earth_velocity_ms(frame)?, &d);
            if from == BARY { beta } else { -beta }
        }
        (GEO, TOPO) => geo_topo_beta(frame, false)?,
        (TOPO, GEO) => -geo_topo_beta(frame, false)?,
        _ => {
            return Err(MeasureError::NotYetImplemented {
                route: format!("{from} → {to}"),
            });
        }
    };

    if !frame_beta.is_finite() || frame_beta.abs() >= 1.0 {
        return Err(MeasureError::ModelError {
            model: "radial_velocity",
            reason: format!("invalid frame velocity beta {frame_beta} for {from} → {to}"),
        });
    }
    // Positive frame motion towards the source reduces its recession speed.
    // Converting through a frequency ratio loses small residuals near unity.
    let source_beta = ms / C_M_PER_S;
    if !source_beta.is_finite() || source_beta.abs() > 1.0 {
        return Err(MeasureError::ModelError {
            model: "radial_velocity",
            reason: format!("radial velocity {ms} m/s exceeds the speed of light"),
        });
    }
    Ok((source_beta - frame_beta) / (1.0 - source_beta * frame_beta) * C_M_PER_S)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::measures::direction::{DirectionRef, MDirection};

    #[test]
    fn radial_velocity_ref_parse_all() {
        for r in RadialVelocityRef::ALL {
            let parsed: RadialVelocityRef = r.as_str().parse().unwrap();
            assert_eq!(parsed, r);
        }
    }

    #[test]
    fn lsrk_to_bary_needs_direction() {
        let rv = MRadialVelocity::new(100_000.0, RadialVelocityRef::LSRK);
        let frame = MeasFrame::new();
        let result = rv.convert_to(RadialVelocityRef::BARY, &frame);
        assert!(matches!(result, Err(MeasureError::MissingFrameData { .. })));
    }

    #[test]
    fn lsrk_to_bary_roundtrip() {
        let rv = MRadialVelocity::new(100_000.0, RadialVelocityRef::LSRK);
        let dir = MDirection::from_angles(0.0, 0.5, DirectionRef::J2000);
        let frame = MeasFrame::new().with_direction(dir);

        let bary = rv.convert_to(RadialVelocityRef::BARY, &frame).unwrap();
        let back = bary.convert_to(RadialVelocityRef::LSRK, &frame).unwrap();

        let diff = (back.ms() - rv.ms()).abs();
        assert!(diff < 0.01, "Roundtrip error: {diff} m/s");
    }

    #[test]
    fn identity_conversion() {
        let rv = MRadialVelocity::new(50_000.0, RadialVelocityRef::LSRK);
        let frame = MeasFrame::new();
        let same = rv.convert_to(RadialVelocityRef::LSRK, &frame).unwrap();
        assert_eq!(same.ms(), rv.ms());
    }

    #[test]
    fn bary_to_lsrk_preserves_small_signed_residuals() {
        let frame =
            MeasFrame::new().with_direction(MDirection::from_angles(0.0, 0.0, DirectionRef::J2000));
        // CASA 6.7.6.14, m/s. The projected correction is +290.042 m/s.
        // Bracket cancellation and check the relativistic term away from it.
        for (input, expected) in [
            (-290.042_000_01, -1e-8),
            (-290.041_999_99, 1e-8),
            (50_000.0, 50_290.041_991_885_32),
        ] {
            let rv = MRadialVelocity::new(input, RadialVelocityRef::BARY);
            let lsrk = rv.convert_to(RadialVelocityRef::LSRK, &frame).unwrap();
            assert_eq!(lsrk.refer(), RadialVelocityRef::LSRK);
            assert!((lsrk.ms() - expected).abs() < 1e-10, "{input} → {lsrk:?}");
        }
    }

    #[test]
    fn lsrk_to_bary_at_zero_and_both_light_speed_limits() {
        let dir = MDirection::from_angles(0.0, 0.0, DirectionRef::J2000);
        let frame = MeasFrame::new().with_direction(dir);
        for (ms, expected) in [
            (-C_M_PER_S, -C_M_PER_S),
            (0.0, -290.042),
            (C_M_PER_S, C_M_PER_S),
        ] {
            let rv = MRadialVelocity::new(ms, RadialVelocityRef::LSRK);
            let bary = rv.convert_to(RadialVelocityRef::BARY, &frame).unwrap();
            assert!((bary.ms() - expected).abs() < 1e-10, "{ms} → {bary:?}");
        }
    }

    #[test]
    fn casacore_code_roundtrip() {
        for r in RadialVelocityRef::ALL {
            let code = r.casacore_code();
            assert_eq!(RadialVelocityRef::from_casacore_code(code), Some(r));
        }
    }

    #[test]
    fn casacore_code_known_values() {
        assert_eq!(RadialVelocityRef::LSRK.casacore_code(), 0);
        assert_eq!(RadialVelocityRef::BARY.casacore_code(), 2);
        assert_eq!(RadialVelocityRef::TOPO.casacore_code(), 4);
        assert_eq!(RadialVelocityRef::CMB.casacore_code(), 7);
    }

    #[test]
    fn radial_velocity_static_frames_match_casa_677() {
        let dir = MDirection::from_angles(1.0, 0.5, DirectionRef::J2000);
        let frame = MeasFrame::new().with_direction(dir);
        let rv = MRadialVelocity::new(100_000.0, RadialVelocityRef::LSRK);
        // CASA 6.7.7-19 me.measure(me.radialvelocity('LSRK', '100000m/s'), target)
        for (target, expected_ms) in [
            (RadialVelocityRef::LSRD, 100_522.336_473_876_58),
            (RadialVelocityRef::BARY, 107_855.644_973_724_76),
            (RadialVelocityRef::GALACTO, 158_584.645_674_982_2),
            (RadialVelocityRef::LGROUP, 269_960.697_764_584_56),
            (RadialVelocityRef::CMB, -28_653.077_424_850_715),
        ] {
            let converted = rv.convert_to(target, &frame).unwrap();
            assert!(
                (converted.ms() - expected_ms).abs() < 1e-6,
                "{target}: got {}, expected {expected_ms}",
                converted.ms()
            );
        }
    }

    #[test]
    fn radial_velocity_rejects_non_finite_superluminal_and_superluminal_frame() {
        use crate::measures::epoch::{EpochRef, MEpoch};
        use crate::measures::position::MPosition;
        use crate::measures::provider::test_measures;

        let dir = MDirection::from_angles(0.0, 0.0, DirectionRef::J2000);
        let frame = MeasFrame::new().with_direction(dir);
        for bad in [
            f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
            2.0 * C_M_PER_S,
            -2.0 * C_M_PER_S,
        ] {
            assert!(
                matches!(
                    MRadialVelocity::new(bad, RadialVelocityRef::LSRK)
                        .convert_to(RadialVelocityRef::BARY, &frame),
                    Err(MeasureError::ModelError { .. })
                ),
                "expected ModelError for ms={bad}"
            );
        }

        let superluminal_site = MeasFrame::new()
            .with_measures(test_measures())
            .with_epoch(MEpoch::from_mjd(59_000.0, EpochRef::UTC))
            .with_position(MPosition::new_itrf(1.0e15, 0.0, 0.0))
            .with_direction(MDirection::from_angles(1.0, 0.0, DirectionRef::APP));
        assert!(matches!(
            MRadialVelocity::new(0.0, RadialVelocityRef::GEO)
                .convert_to(RadialVelocityRef::TOPO, &superluminal_site),
            Err(MeasureError::ModelError { .. })
        ));
    }
}
