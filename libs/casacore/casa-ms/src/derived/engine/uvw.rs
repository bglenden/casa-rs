// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

/// The unprojected casacore UVWMachine rotation between two directions in
/// the same reference frame.
pub struct UvwRotation {
    pub(super) uvw: [[f64; 3]; 3],
    pub(super) phase: [f64; 3],
}

impl UvwRotation {
    /// Build a UVW coordinate rotation from `source` to `target` in the same frame.
    pub fn new(source: &MDirection, target: &MDirection) -> Self {
        Self {
            uvw: uvw_rotation_matrix(source, target),
            phase: uvw_phase_rotation_vector(source, target),
        }
    }

    /// Return the rotated UVW and geometric path difference in metres.
    pub fn apply(&self, uvw: [f64; 3]) -> ([f64; 3], f64) {
        let rotated = row_vec3_mul_mat3(uvw, self.uvw);
        (rotated, dot3(self.phase, rotated))
    }
}

/// Per-integration UVW projection built once for a `(epoch, direction, target_ref)`
/// and shared across all baselines in that integration (`calcuvw(..., reuse=False)`).
///
/// Uses `casa_core::measures::baseline::baseline_rotation(ITRF, target_ref)` and
/// `j2000_baseline_uvw`, matching casacore's `MSUVWGenerator` / `FixVis::calc_uvw`
/// with baseline vector `ant1_itrf - ant2_itrf`.
#[derive(Debug, Clone)]
pub struct IntegrationUvwProjection {
    rotation: [[f64; 3]; 3],
    target_direction: MDirection,
    antenna_uvws: Box<[[f64; 3]]>,
}

impl IntegrationUvwProjection {
    pub(super) fn new(
        epoch: MEpoch,
        observatory: &MPosition,
        direction: &MDirection,
        target_ref: DirectionRef,
        antenna_positions: &[MPosition],
        measures: Arc<dyn MeasuresProvider>,
    ) -> MsResult<Self> {
        let dir_frame = MeasFrame::new()
            .with_epoch(epoch.clone())
            .with_position(observatory.clone())
            .with_measures(Arc::clone(&measures));
        let target_direction = if direction.refer() == target_ref {
            direction.clone()
        } else {
            direction.convert_to(target_ref, &dir_frame)?
        };
        let frame_dir = if target_direction.refer().casacore_code() < 32 {
            target_direction.clone()
        } else {
            target_direction.convert_to(DirectionRef::J2000, &dir_frame)?
        };
        let rot_frame = MeasFrame::new()
            .with_epoch(epoch)
            .with_position(observatory.clone())
            .with_direction(frame_dir)
            .with_measures(measures);
        let rotation = casa_core::measures::baseline::baseline_rotation(
            DirectionRef::ITRF,
            target_ref,
            &rot_frame,
            false,
        )?;
        let obs = observatory.as_itrf();
        let antenna_uvws = antenna_positions
            .iter()
            .map(|pos| {
                let p = pos.as_itrf();
                let base = [obs[0] - p[0], obs[1] - p[1], obs[2] - p[2]];
                let rotated = mat3_mul_vec3(rotation, base);
                casa_core::measures::baseline::j2000_baseline_uvw(rotated, &target_direction)
            })
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Ok(Self {
            rotation,
            target_direction,
            antenna_uvws,
        })
    }

    /// Projected UVW in metres for baseline `(ant1, ant2)` (`ant1 - ant2` in ITRF).
    pub fn baseline_uvw(&self, ant1: usize, ant2: usize) -> MsResult<[f64; 3]> {
        let uvw1 = self
            .antenna_uvws
            .get(ant1)
            .ok_or_else(|| MsError::InvalidIndex {
                index: ant1,
                max: self.antenna_uvws.len(),
                context: "ant1".to_string(),
            })?;
        let uvw2 = self
            .antenna_uvws
            .get(ant2)
            .ok_or_else(|| MsError::InvalidIndex {
                index: ant2,
                max: self.antenna_uvws.len(),
                context: "ant2".to_string(),
            })?;
        Ok([uvw2[0] - uvw1[0], uvw2[1] - uvw1[1], uvw2[2] - uvw1[2]])
    }

    /// Project an explicit ITRF baseline vector `ant1_itrf - ant2_itrf` into `target_ref` UVW.
    pub fn vector_uvw(&self, itrf_ant1_minus_ant2: [f64; 3]) -> [f64; 3] {
        let rotated = mat3_mul_vec3(self.rotation, itrf_ant1_minus_ant2);
        casa_core::measures::baseline::j2000_baseline_uvw(rotated, &self.target_direction)
    }

    /// The phase direction evaluated in `target_ref`.
    pub fn target_direction(&self) -> &MDirection {
        &self.target_direction
    }
}

/// Per-integration rigid UVW frame rotation (`MCuvw`: `from_ref` -> `to_ref` at constant sky point).
#[derive(Debug, Clone)]
pub struct UvwFrameRotation {
    rotation: [[f64; 3]; 3],
}

impl UvwFrameRotation {
    pub(super) fn new(
        epoch: MEpoch,
        observatory: &MPosition,
        phase_center: &MDirection,
        from_ref: DirectionRef,
        to_ref: DirectionRef,
        measures: Arc<dyn MeasuresProvider>,
    ) -> MsResult<Self> {
        if from_ref == to_ref {
            return Ok(Self {
                rotation: identity3(),
            });
        }
        let dir_frame = MeasFrame::new()
            .with_epoch(epoch.clone())
            .with_position(observatory.clone())
            .with_measures(Arc::clone(&measures));
        let frame_dir = if phase_center.refer().casacore_code() < 32 {
            phase_center.clone()
        } else {
            phase_center.convert_to(DirectionRef::J2000, &dir_frame)?
        };
        let rot_frame = MeasFrame::new()
            .with_epoch(epoch)
            .with_position(observatory.clone())
            .with_direction(frame_dir)
            .with_measures(measures);
        let rotation =
            casa_core::measures::baseline::baseline_rotation(from_ref, to_ref, &rot_frame, true)?;
        Ok(Self { rotation })
    }

    /// Rotate an existing UVW vector from `from_ref` to `to_ref`.
    pub fn apply(&self, uvw_m: [f64; 3]) -> [f64; 3] {
        mat3_mul_vec3(self.rotation, uvw_m)
    }
}

pub(super) fn uvw_rotation_matrix(
    source_direction: &MDirection,
    target_direction: &MDirection,
) -> [[f64; 3]; 3] {
    let (source_ra, source_dec) = source_direction.as_angles();
    let (target_ra, target_dec) = target_direction.as_angles();
    let rot1 = euler_rotation(&[
        (-(std::f64::consts::FRAC_PI_2 - source_ra), Axis::Z),
        (source_dec - std::f64::consts::FRAC_PI_2, Axis::X),
    ]);
    let rot2 = identity3();
    let rot3 = euler_rotation(&[
        (std::f64::consts::FRAC_PI_2 - target_dec, Axis::X),
        (-(target_ra - std::f64::consts::FRAC_PI_2), Axis::Z),
    ]);
    let uvrot = mat3_mul_mat3(mat3_mul_mat3(rot3, rot2), rot1);
    mat3_transpose(uvrot)
}

pub(super) fn mat3_mul_vec3(matrix: [[f64; 3]; 3], vector: [f64; 3]) -> [f64; 3] {
    [
        matrix[0][0] * vector[0] + matrix[0][1] * vector[1] + matrix[0][2] * vector[2],
        matrix[1][0] * vector[0] + matrix[1][1] * vector[1] + matrix[1][2] * vector[2],
        matrix[2][0] * vector[0] + matrix[2][1] * vector[1] + matrix[2][2] * vector[2],
    ]
}

pub(super) fn row_vec3_mul_mat3(vector: [f64; 3], matrix: [[f64; 3]; 3]) -> [f64; 3] {
    [
        vector[0] * matrix[0][0] + vector[1] * matrix[1][0] + vector[2] * matrix[2][0],
        vector[0] * matrix[0][1] + vector[1] * matrix[1][1] + vector[2] * matrix[2][1],
        vector[0] * matrix[0][2] + vector[1] * matrix[1][2] + vector[2] * matrix[2][2],
    ]
}

pub(super) fn uvw_phase_rotation_vector(
    source_direction: &MDirection,
    target_direction: &MDirection,
) -> [f64; 3] {
    let (target_ra, target_dec) = target_direction.as_angles();
    let rot3 = euler_rotation(&[
        (std::f64::consts::FRAC_PI_2 - target_dec, Axis::X),
        (-(target_ra - std::f64::consts::FRAC_PI_2), Axis::Z),
    ]);
    let target_cosines = target_direction.cosines();
    let source_cosines = source_direction.cosines();
    mat3_mul_vec3(
        rot3,
        [
            target_cosines[0] - source_cosines[0],
            target_cosines[1] - source_cosines[1],
            target_cosines[2] - source_cosines[2],
        ],
    )
}

pub(super) fn dot3(left: [f64; 3], right: [f64; 3]) -> f64 {
    left[0] * right[0] + left[1] * right[1] + left[2] * right[2]
}

pub(super) fn identity3() -> [[f64; 3]; 3] {
    [[1.0, 0.0, 0.0], [0.0, 1.0, 0.0], [0.0, 0.0, 1.0]]
}

pub(super) fn mat3_mul_mat3(left: [[f64; 3]; 3], right: [[f64; 3]; 3]) -> [[f64; 3]; 3] {
    let mut out = [[0.0; 3]; 3];
    for row in 0..3 {
        for col in 0..3 {
            out[row][col] = left[row][0] * right[0][col]
                + left[row][1] * right[1][col]
                + left[row][2] * right[2][col];
        }
    }
    out
}

pub(super) fn mat3_transpose(matrix: [[f64; 3]; 3]) -> [[f64; 3]; 3] {
    [
        [matrix[0][0], matrix[1][0], matrix[2][0]],
        [matrix[0][1], matrix[1][1], matrix[2][1]],
        [matrix[0][2], matrix[1][2], matrix[2][2]],
    ]
}

#[derive(Clone, Copy)]
pub(super) enum Axis {
    X,
    Z,
}

pub(super) fn euler_rotation(operations: &[(f64, Axis)]) -> [[f64; 3]; 3] {
    let mut matrix = identity3();
    for (angle, axis) in operations {
        matrix = mat3_mul_mat3(matrix, axis_rotation(*angle, *axis));
    }
    matrix
}

pub(super) fn axis_rotation(angle: f64, axis: Axis) -> [[f64; 3]; 3] {
    let (sin_angle, cos_angle) = angle.sin_cos();
    match axis {
        Axis::X => [
            [1.0, 0.0, 0.0],
            [0.0, cos_angle, -sin_angle],
            [0.0, sin_angle, cos_angle],
        ],
        Axis::Z => [
            [cos_angle, -sin_angle, 0.0],
            [sin_angle, cos_angle, 0.0],
            [0.0, 0.0, 1.0],
        ],
    }
}
