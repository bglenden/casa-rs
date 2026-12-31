// SPDX-License-Identifier: LGPL-3.0-or-later
//! casacore's `UVWMachine` between two sky directions: the rotation of
//! UVW coordinates from one phase centre to another, and the phase change
//! that goes with it.
//!
//! The arithmetic follows casacore's own statement by statement, Euler
//! rotations and matrix products included, because imaging and simulation
//! reproduce CASA to rounding: its `RotMatrix` products accumulate each term
//! as a separate statement, and its machine rotates even between two equal
//! directions, which leaves a rounding residue CASA's gridders depend on.

use std::borrow::Cow;

use super::direction::{DirectionRef, MDirection};
use super::{MeasFrame, MeasureError};

/// casacore `UVWMachine` for an explicit output direction.
///
/// [`Self::convert`] is `UVWMachine::convertUVW(Double&, Vector<Double>&)`
/// with `project=false`: the rotated UVW and the phase change in metres
/// (`dphase`). [`Self::convert_projected`] is the `project=true` machine,
/// which also reprojects the rotated UV plane onto the input direction's
/// tangent plane, as CASA's faceted imaging builds it.
///
/// The UVW and the phase change are in casacore's sign convention, whose u
/// and v are the negatives of a MeasurementSet's.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct UvwMachine {
    rotation: [[f64; 3]; 3],
    input_plane_projection: [[f64; 3]; 3],
    phase_rotation: [f64; 3],
}

// Only construction converts the phase centre. A frame refresh uses the
// original phase vector even when the basis directions have moved.
enum Phase<'a> {
    ConvertedInput(&'a MDirection),
    Retain([f64; 3]),
}

impl UvwMachine {
    /// The machine from UVW phased on `input` to UVW phased on `output` in the
    /// same coordinate reference (the reference-frame conversion of casacore's
    /// machine is then the identity, and is not formed).
    #[must_use]
    pub fn new(output: &MDirection, input: &MDirection) -> Self {
        Self::from_frame_rotation(output, input, Phase::ConvertedInput(input), IDENTITY)
    }

    /// Build casacore's explicit-output machine with reference conversion.
    ///
    /// Resolves any dynamical solar-system reference (`SUN`, `MOON`, planets)
    /// to J2000 as `UVWMachine::planetinit` does, then converts the input XYZ
    /// unit directions and phase centre into the output reference, as
    /// `UVWMachine::init` forms `rot2` and `outin`. `frame` supplies any epoch
    /// or position required by those references. Equal references retain the
    /// original rotation arithmetic.
    ///
    /// # Errors
    ///
    /// A direction conversion is unavailable or lacks required frame context.
    pub fn with_frame(
        output: &MDirection,
        input: &MDirection,
        frame: &MeasFrame,
    ) -> Result<Self, MeasureError> {
        let output = resolve_dynamical(output, frame)?;
        let input = resolve_dynamical(input, frame)?;
        let converted_input = input.convert_to(output.refer(), frame)?;
        Ok(Self::from_frame_rotation(
            &output,
            &input,
            Phase::ConvertedInput(&converted_input),
            frame_rotation(input.refer(), output.refer(), frame)?,
        ))
    }

    /// Refresh the rotation for a changed conversion frame, retaining the
    /// construction-time phase vector, as casacore's `reCalculate` does.
    ///
    /// `output` and `input` must be the directions used to build this machine.
    ///
    /// # Errors
    ///
    /// A direction conversion lacks required epoch or position context.
    pub fn recalculate_with_frame(
        &mut self,
        output: &MDirection,
        input: &MDirection,
        frame: &MeasFrame,
    ) -> Result<(), MeasureError> {
        let output = resolve_dynamical(output, frame)?;
        let input = resolve_dynamical(input, frame)?;
        let axes = frame_rotation(input.refer(), output.refer(), frame)?;
        *self =
            Self::from_frame_rotation(&output, &input, Phase::Retain(self.phase_rotation), axes);
        Ok(())
    }

    fn from_frame_rotation(
        output: &MDirection,
        input: &MDirection,
        phase: Phase<'_>,
        frame_rotation: [[f64; 3]; 3],
    ) -> Self {
        let [input_ra, input_dec] = angles(input);
        let [output_ra, output_dec] = angles(output);
        let rot1 = euler(&[
            (-(std::f64::consts::FRAC_PI_2 - input_ra), Axis::Z),
            (input_dec - std::f64::consts::FRAC_PI_2, Axis::X),
        ]);
        let rot3 = euler(&[
            (std::f64::consts::FRAC_PI_2 - output_dec, Axis::X),
            (-(output_ra - std::f64::consts::FRAC_PI_2), Axis::Z),
        ]);
        let rotation = transpose(product(product(rot3, frame_rotation), rot1));
        // The `project=true` reprojection of the rotated UV plane onto the
        // input direction's plane, with casacore's literal Euler rotation
        // and sparse assignment.
        let projection = euler(&[
            (-(std::f64::consts::FRAC_PI_2 - output_dec), Axis::X),
            (output_ra - input_ra, Axis::Z),
            (std::f64::consts::FRAC_PI_2 - input_dec, Axis::X),
        ]);
        let denominator = projection[2][2];
        let mut input_plane_projection = IDENTITY;
        input_plane_projection[0][0] = projection[1][1] / denominator;
        input_plane_projection[1][1] = projection[0][0] / denominator;
        input_plane_projection[0][1] = projection[1][0] / denominator;
        input_plane_projection[1][0] = projection[0][1] / denominator;
        let phase_rotation = match phase {
            Phase::Retain(vector) => vector,
            Phase::ConvertedInput(direction) => {
                let out = output.cosines();
                let input = direction.cosines();
                matrix_vector(
                    rot3,
                    [out[0] - input[0], out[1] - input[1], out[2] - input[2]],
                )
            }
        };
        Self {
            rotation,
            input_plane_projection,
            phase_rotation,
        }
    }

    /// `uvw_m` rotated to the output direction, and the phase change in
    /// metres.
    #[must_use]
    pub fn convert(&self, uvw_m: [f64; 3]) -> ([f64; 3], f64) {
        let rotated = vector_matrix(uvw_m, self.rotation);
        (rotated, dot(self.phase_rotation, rotated))
    }

    /// As [`Self::convert`], the rotated UV plane then reprojected onto the
    /// input direction's tangent plane (`project=true`); the phase change
    /// is that of the rotation alone.
    ///
    /// As in casacore's `UVWMachine`, tangent-plane reprojection scales by
    /// `1 / cos(separation)` and becomes singular when `input` and `output`
    /// are 90° apart.
    #[must_use]
    pub fn convert_projected(&self, uvw_m: [f64; 3]) -> ([f64; 3], f64) {
        let rotated = vector_matrix(uvw_m, self.rotation);
        let phase_m = dot(self.phase_rotation, rotated);
        (vector_matrix(rotated, self.input_plane_projection), phase_m)
    }

    /// The UVW rotation, applied as `uvw · rotation` (casacore `uvrot_p`).
    #[must_use]
    pub const fn rotation(&self) -> [[f64; 3]; 3] {
        self.rotation
    }

    /// The phase-change vector dotted with rotated UVW (casacore
    /// `phrot_p`).
    #[must_use]
    pub const fn phase_rotation(&self) -> [f64; 3] {
        self.phase_rotation
    }
}

const IDENTITY: [[f64; 3]; 3] = [[1.0, 0.0, 0.0], [0.0, 1.0, 0.0], [0.0, 0.0, 1.0]];

/// Resolve dynamical solar-system references to J2000 as `UVWMachine::planetinit`
/// does, so basis-axis rotation and phase-centre angles use the body's sky
/// direction rather than placeholder cosines.
fn resolve_dynamical<'a>(
    direction: &'a MDirection,
    frame: &MeasFrame,
) -> Result<Cow<'a, MDirection>, MeasureError> {
    if direction.refer().casacore_code() >= 32 {
        Ok(Cow::Owned(
            direction.convert_to(DirectionRef::J2000, frame)?,
        ))
    } else {
        Ok(Cow::Borrowed(direction))
    }
}

fn frame_rotation(
    input: DirectionRef,
    output: DirectionRef,
    frame: &MeasFrame,
) -> Result<[[f64; 3]; 3], MeasureError> {
    if input == output {
        return Ok(IDENTITY);
    }
    let mut axes = IDENTITY;
    for axis in &mut axes {
        *axis = MDirection::from_cosines(*axis, input)
            .convert_to(output, frame)?
            .cosines();
    }
    Ok(transpose(axes))
}

/// A direction's longitude and latitude as casacore's `MVDirection::get` forms
/// them from its cosines, guarding the poles against signed-zero `atan2` flips
/// and 1-ULP `|z| > 1` rounding.
fn angles(direction: &MDirection) -> [f64; 2] {
    let cosines = direction.cosines();
    let longitude = if cosines[0] != 0.0 || cosines[1] != 0.0 {
        cosines[1].atan2(cosines[0])
    } else {
        0.0
    };
    [longitude, cosines[2].clamp(-1.0, 1.0).asin()]
}

#[derive(Clone, Copy)]
enum Axis {
    X,
    Z,
}

impl Axis {
    /// casacore's axis number, which `Euler` multiplies by the angle to
    /// skip a zero rotation.
    const fn number(self) -> f64 {
        match self {
            Self::X => 1.0,
            Self::Z => 3.0,
        }
    }

    const fn indices(self) -> (usize, usize) {
        match self {
            Self::X => (1, 2),
            Self::Z => (0, 1),
        }
    }
}

/// casacore `RotMatrix(Euler(...))`: the product of the axis rotations, in
/// order, a zero rotation skipped. Keep the two- and three-step sequences
/// fixed at compile time so the optimizer can unroll the matrix products.
fn euler<const N: usize>(operations: &[(f64, Axis); N]) -> [[f64; 3]; 3] {
    let mut matrix = IDENTITY;
    for &(angle, axis) in operations {
        if angle * axis.number() == 0.0 {
            continue;
        }
        let mut rotation = IDENTITY;
        let (i, j) = axis.indices();
        let (sine, cosine) = (angle.sin(), angle.cos());
        rotation[i][i] = cosine;
        rotation[j][j] = cosine;
        rotation[j][i] = sine;
        rotation[i][j] = -sine;
        matrix = product(matrix, rotation);
    }
    matrix
}

/// casacore `RotMatrix::operator*=`, each multiply and addition a separate
/// statement: these construction-time cancellations differ observably from
/// fused multiply-adds.
fn product(left: [[f64; 3]; 3], right: [[f64; 3]; 3]) -> [[f64; 3]; 3] {
    let mut output = IDENTITY;
    for row in 0..3 {
        let source = left[row];
        for column in 0..3 {
            let mut value = source[0] * right[0][column];
            value += source[1] * right[1][column];
            value += source[2] * right[2][column];
            output[row][column] = value;
        }
    }
    output
}

fn transpose(matrix: [[f64; 3]; 3]) -> [[f64; 3]; 3] {
    [
        [matrix[0][0], matrix[1][0], matrix[2][0]],
        [matrix[0][1], matrix[1][1], matrix[2][1]],
        [matrix[0][2], matrix[1][2], matrix[2][2]],
    ]
}

fn vector_matrix(vector: [f64; 3], matrix: [[f64; 3]; 3]) -> [f64; 3] {
    let mut output = [0.0; 3];
    for column in 0..3 {
        output[column] = vector[0] * matrix[0][column];
        output[column] += vector[1] * matrix[1][column];
        output[column] += vector[2] * matrix[2][column];
    }
    output
}

/// casacore's `RotMatrix * MVPosition`, accumulated as three statements.
fn matrix_vector(matrix: [[f64; 3]; 3], vector: [f64; 3]) -> [f64; 3] {
    let mut output = [0.0; 3];
    for row in 0..3 {
        output[row] += matrix[row][0] * vector[0];
        output[row] += matrix[row][1] * vector[1];
        output[row] += matrix[row][2] * vector[2];
    }
    output
}

fn dot(left: [f64; 3], right: [f64; 3]) -> f64 {
    let mut result = 0.0;
    for axis in 0..3 {
        result += left[axis] * right[axis];
    }
    result
}

#[cfg(test)]
mod tests {
    use super::UvwMachine;
    use crate::measures::direction::{DirectionRef, MDirection};

    /// The machine between a direction and itself keeps UVW to rounding
    /// with no phase change; between two directions it keeps the baseline
    /// length.
    #[test]
    fn rotation_keeps_length_and_equal_directions_keep_uvw() {
        let centre = MDirection::from_angles(
            2.617_993_877_991_494,
            -0.523_598_775_598_298_8,
            DirectionRef::J2000,
        );
        let other = MDirection::from_angles(2.618_001_1, -0.523_603_5, DirectionRef::J2000);
        let uvw = [120.5, -48.25, 3.5];
        let (same, phase) = UvwMachine::new(&centre, &centre).convert(uvw);
        for axis in 0..3 {
            assert!((same[axis] - uvw[axis]).abs() < 1e-10);
        }
        assert!(phase.abs() < 1e-10);
        let (rotated, _) = UvwMachine::new(&other, &centre).convert(uvw);
        let length = |v: [f64; 3]| v.iter().map(|x| x * x).sum::<f64>().sqrt();
        assert!((length(rotated) - length(uvw)).abs() < 1e-9);
    }

    #[test]
    fn refresh_changes_the_basis_but_keeps_the_initial_phase_vector() {
        use crate::measures::{EpochRef, MEpoch, MeasFrame};

        let input = MDirection::from_angles(1.4, 0.35, DirectionRef::J2000);
        let output = MDirection::from_angles(1.37, 0.36, DirectionRef::JMEAN);
        let frame = |day| MeasFrame::new().with_epoch(MEpoch::from_mjd(day, EpochRef::TT));
        let mut machine = UvwMachine::with_frame(&output, &input, &frame(59_000.)).unwrap();
        let initial = machine;
        assert!(
            machine
                .recalculate_with_frame(&output, &input, &MeasFrame::new())
                .is_err()
        );
        assert_eq!(machine, initial);

        machine
            .recalculate_with_frame(&output, &input, &frame(62_000.))
            .unwrap();
        assert_eq!(machine.phase_rotation(), initial.phase_rotation());
        // CASA 6.7.6.14, explicit output, project=true, resetEpoch then
        // reCalculate. A new machine at the later epoch gives 26.79655 m.
        let (uvw, phase) = machine.convert_projected([706.12, -394.8, 2650.]);
        let expected = [
            612.970_201_525_869_5,
            -369.376_960_425_559_45,
            2_676.796_553_716_077,
        ];
        for (got, want) in uvw.into_iter().zip(expected) {
            assert!((got - want).abs() < 1e-9, "{got} against {want}");
        }
        assert!((phase - 25.446_560_678_109_03).abs() < 1e-9);
    }

    #[test]
    fn dynamical_planet_references_resolve_to_j2000_before_rotation() {
        use crate::measures::{EpochRef, MEpoch, MeasFrame, MeasureError};

        let frame = MeasFrame::new().with_epoch(MEpoch::from_mjd(59_000.0, EpochRef::TDB));
        let sun = MDirection::from_angles(0.0, 0.0, DirectionRef::SUN);
        let sun_j2000 = sun.convert_to(DirectionRef::J2000, &frame).unwrap();
        let fixed = MDirection::from_angles(1.1, 0.25, DirectionRef::J2000);
        let uvw = [300.0, -400.0, 1200.0];
        let norm = |v: [f64; 3]| v[0].hypot(v[1]).hypot(v[2]);

        // Dynamical input: must match pre-resolved J2000 and preserve length.
        let from_sun = UvwMachine::with_frame(&fixed, &sun, &frame).unwrap();
        let from_resolved = UvwMachine::with_frame(&fixed, &sun_j2000, &frame).unwrap();
        assert_eq!(from_sun, from_resolved);
        let (rotated, _) = from_sun.convert(uvw);
        assert!((norm(rotated) - norm(uvw)).abs() < 1e-9);

        // Dynamical output: must match pre-resolved J2000 and preserve length.
        let to_sun = UvwMachine::with_frame(&sun, &fixed, &frame).unwrap();
        let to_resolved = UvwMachine::with_frame(&sun_j2000, &fixed, &frame).unwrap();
        assert_eq!(to_sun, to_resolved);
        let (rotated_to, _) = to_sun.convert(uvw);
        assert!((norm(rotated_to) - norm(uvw)).abs() < 1e-9);

        // Unattached COMET reference reports missing comet data cleanly.
        let comet = MDirection::from_angles(0.0, 0.0, DirectionRef::COMET);
        let err = UvwMachine::with_frame(&fixed, &comet, &frame).unwrap_err();
        assert!(matches!(err, MeasureError::MissingFrameData { .. }));
    }

    #[test]
    fn poles_avoid_nan_and_signed_zero_uv_flips() {
        let north_pos = MDirection::from_cosines([0.0, 0.0, 1.0], DirectionRef::J2000);
        let north_neg_zero = MDirection::from_cosines([-0.0, -0.0, 1.0], DirectionRef::J2000);
        let target = MDirection::from_angles(0.7, 0.4, DirectionRef::J2000);
        let uvw = [150.0, -80.0, 40.0];

        let m_pos = UvwMachine::new(&target, &north_pos);
        let m_neg = UvwMachine::new(&target, &north_neg_zero);
        let (out_pos, phase_pos) = m_pos.convert(uvw);
        let (out_neg, phase_neg) = m_neg.convert(uvw);
        assert_eq!(out_pos, out_neg);
        assert_eq!(phase_pos, phase_neg);
        assert!(out_pos.iter().all(|v| v.is_finite()) && phase_pos.is_finite());

        // Cross-frame ICRS pole converted to J2000 must stay finite.
        let icrs_pole =
            MDirection::from_angles(0.0, std::f64::consts::FRAC_PI_2, DirectionRef::ICRS);
        let frame = crate::measures::MeasFrame::new();
        let pole_machine = UvwMachine::with_frame(&north_pos, &icrs_pole, &frame).unwrap();
        let (rot, dphase) = pole_machine.convert(uvw);
        assert!(rot.iter().all(|v| v.is_finite()) && dphase.is_finite());

        // Zero baseline produces zero UVW and zero phase shift.
        let (zero_uvw, zero_phase) = m_pos.convert([0.0, 0.0, 0.0]);
        assert_eq!(zero_uvw, [0.0, 0.0, 0.0]);
        assert_eq!(zero_phase, 0.0);
    }
}
