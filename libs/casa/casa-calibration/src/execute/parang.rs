// SPDX-License-Identifier: LGPL-3.0-or-later
//! PJones::calcOneJones: diagonal circular gains or a full linear-feed rotation.

use super::*;

pub(super) fn apply_slice(
    data_desc_id: i32,
    correlations: &[i32],
    first_angle: f64,
    second_angle: f64,
    slice: &mut [Complex32],
) -> Result<(), ApplyExecutionError> {
    let ncorr = correlations.len();
    if correlations.iter().all(|code| matches!(code, 5..=8)) {
        let mut stack_gains = [Complex32::ONE; 4];
        let mut heap_gains = Vec::new();
        let gains: &mut [Complex32] = if ncorr <= stack_gains.len() {
            &mut stack_gains[..ncorr]
        } else {
            heap_gains.resize(ncorr, Complex32::ONE);
            &mut heap_gains
        };
        for (dst, &code) in gains.iter_mut().zip(correlations) {
            *dst = parallactic_angle_gain(
                code,
                data_desc_id,
                correlations,
                first_angle,
                second_angle,
            )?;
        }
        for chunk in slice.chunks_exact_mut(ncorr) {
            for (value, &gain) in chunk.iter_mut().zip(gains.iter()) {
                *value /= gain;
            }
        }
        return Ok(());
    }
    let indices = linear_indices(data_desc_id, correlations)?;
    let rotations = linear_rotations(first_angle, second_angle);
    for chunk in slice.as_chunks_mut::<4>().0 {
        let data = indices.map(|index| chunk[index]);
        let rotated = rotate_linear(data, rotations);
        for (index, value) in indices.into_iter().zip(rotated) {
            chunk[index] = value;
        }
    }
    Ok(())
}

pub(super) fn corrupt_slice(
    data_desc_id: i32,
    correlations: &[i32],
    first_angle: f64,
    second_angle: f64,
    slice: &mut [Complex32],
) -> Result<(), ApplyExecutionError> {
    if !correlations.iter().all(|code| matches!(code, 5..=8)) {
        return apply_slice(
            data_desc_id,
            correlations,
            -first_angle,
            -second_angle,
            slice,
        );
    }
    let [left, right] =
        [first_angle, second_angle].map(|angle| circular_parang_gain(f64::from(angle as f32)));
    let ncorr = correlations.len();
    let mut stack_factors = [(Complex32::ONE, Complex32::ONE); 4];
    let mut heap_factors = Vec::new();
    let factors: &mut [(Complex32, Complex32)] = if ncorr <= stack_factors.len() {
        &mut stack_factors[..ncorr]
    } else {
        heap_factors.resize(ncorr, (Complex32::ONE, Complex32::ONE));
        &mut heap_factors
    };
    for (dst, &correlation) in factors.iter_mut().zip(correlations) {
        *dst = match correlation {
            5 => (left.conj(), right),
            6 => (left.conj(), right.conj()),
            7 => (left, right),
            8 => (left, right.conj()),
            _ => unreachable!("circular correlations"),
        };
    }
    for chunk in slice.chunks_exact_mut(ncorr) {
        for (value, &(first, second)) in chunk.iter_mut().zip(factors.iter()) {
            *value = (*value * first) * second;
        }
    }
    Ok(())
}

pub(super) fn propagate_flags_slice(correlations: &[i32], slice: &mut [bool]) -> usize {
    if correlations.len() != 4 || !correlations.iter().all(|code| matches!(code, 9..=12)) {
        return 0;
    }
    let mut added = 0;
    for chunk in slice.as_chunks_mut::<4>().0 {
        if chunk[0] || chunk[1] || chunk[2] || chunk[3] {
            for flag in chunk {
                if !*flag {
                    added += 1;
                    *flag = true;
                }
            }
        }
    }
    added
}

fn linear_indices(
    data_desc_id: i32,
    correlations: &[i32],
) -> Result<[usize; 4], ApplyExecutionError> {
    let indices = [9, 10, 11, 12].map(|code| correlations.iter().position(|&value| value == code));
    let error = || ApplyExecutionError::UnsupportedParallacticAngleBasis {
        data_desc_id,
        correlation_types: correlations
            .iter()
            .map(|&code| stokes_name(code).to_string())
            .collect(),
    };
    if correlations.len() != 4 {
        return Err(error());
    }
    let [Some(xx), Some(xy), Some(yx), Some(yy)] = indices else {
        return Err(error());
    };
    Ok([xx, xy, yx, yy])
}

fn linear_rotations(first_angle: f64, second_angle: f64) -> [(f32, f32); 2] {
    [first_angle, second_angle].map(|angle| {
        // PJones stores the feed angle as Float and constructs its Jones
        // matrix from the argument of a single-precision unit phasor.
        let (sin, cos) = f64::from(angle as f32).sin_cos();
        (sin as f32).atan2(cos as f32).sin_cos()
    })
}

pub(crate) fn apply(
    data_desc_id: i32,
    correlations: &[i32],
    first_angle: f64,
    second_angle: f64,
    corrected: &mut ArrayD<Complex32>,
) -> Result<(), ApplyExecutionError> {
    let ncorr = correlations.len();
    if corrected.ndim() == 2
        && corrected.strides()[0] == 1
        && corrected.shape()[0] == ncorr
        && let Some(slice) = corrected.as_slice_memory_order_mut()
    {
        return apply_slice(data_desc_id, correlations, first_angle, second_angle, slice);
    }
    if correlations.iter().all(|code| matches!(code, 5..=8)) {
        let mut stack_gains = [Complex32::ONE; 4];
        let mut heap_gains = Vec::new();
        let gains: &mut [Complex32] = if ncorr <= stack_gains.len() {
            &mut stack_gains[..ncorr]
        } else {
            heap_gains.resize(ncorr, Complex32::ONE);
            &mut heap_gains
        };
        for (dst, &code) in gains.iter_mut().zip(correlations) {
            *dst = parallactic_angle_gain(
                code,
                data_desc_id,
                correlations,
                first_angle,
                second_angle,
            )?;
        }
        for (corr, &gain) in gains.iter().enumerate() {
            corrected
                .index_axis_mut(ndarray::Axis(0), corr)
                .mapv_inplace(|value| value / gain);
        }
        return Ok(());
    }
    let indices = linear_indices(data_desc_id, correlations)?;
    let rotations = linear_rotations(first_angle, second_angle);
    for channel in 0..corrected.shape()[1] {
        let data = indices.map(|index| corrected[[index, channel]]);
        let rotated = rotate_linear(data, rotations);
        for (index, value) in indices.into_iter().zip(rotated) {
            corrected[[index, channel]] = value;
        }
    }
    Ok(())
}

/// Corrupt a model with the two feed Jones matrices in CASA's order.
pub(crate) fn corrupt(
    data_desc_id: i32,
    correlations: &[i32],
    first_angle: f64,
    second_angle: f64,
    model: &mut ArrayD<Complex32>,
) -> Result<(), ApplyExecutionError> {
    if !correlations.iter().all(|code| matches!(code, 5..=8)) {
        return apply(
            data_desc_id,
            correlations,
            -first_angle,
            -second_angle,
            model,
        );
    }
    if model.ndim() == 2
        && model.strides()[0] == 1
        && model.shape()[0] == correlations.len()
        && let Some(slice) = model.as_slice_memory_order_mut()
    {
        return corrupt_slice(data_desc_id, correlations, first_angle, second_angle, slice);
    }
    // PJones rounds each feed angle to Float before taking its phasor.
    // JonesDiag then multiplies the model by the left matrix and the
    // conjugate right matrix separately, rounding at each antenna.
    let [left, right] =
        [first_angle, second_angle].map(|angle| circular_parang_gain(f64::from(angle as f32)));
    for (index, correlation) in correlations.iter().enumerate() {
        let (first, second) = match correlation {
            5 => (left.conj(), right),
            6 => (left.conj(), right.conj()),
            7 => (left, right),
            8 => (left, right.conj()),
            _ => unreachable!("circular correlations"),
        };
        model
            .index_axis_mut(ndarray::Axis(0), index)
            .mapv_inplace(|value| (value * first) * second);
    }
    Ok(())
}

/// Correction for two real Jones matrices with rows [cos(a), sin(a)] and
/// [-sin(a), cos(a)] uses transpose(P1) * V * P2.
pub(super) fn rotate_linear(
    [xx, xy, yx, yy]: [Complex32; 4],
    [(s1, c1), (s2, c2)]: [(f32, f32); 2],
) -> [Complex32; 4] {
    let (a, b) = (xx * c1 - yx * s1, xy * c1 - yy * s1);
    let (c, d) = (xx * s1 + yx * c1, xy * s1 + yy * c1);
    [
        a * c2 - b * s2,
        a * s2 + b * c2,
        c * c2 - d * s2,
        c * s2 + d * c2,
    ]
}

/// Jones::flagRight then flagLeft propagates an input flag through all four
/// correlations of a general linear-feed matrix, even for a zero sine term.
pub(super) fn propagate_flags(correlations: &[i32], flags: &mut ArrayD<bool>) -> usize {
    if correlations.len() != 4 || !correlations.iter().all(|code| matches!(code, 9..=12)) {
        return 0;
    }
    if flags.ndim() == 2
        && flags.strides()[0] == 1
        && flags.shape()[0] == 4
        && let Some(slice) = flags.as_slice_memory_order_mut()
    {
        return propagate_flags_slice(correlations, slice);
    }
    let mut added = 0;
    for mut channel in flags.axis_iter_mut(ndarray::Axis(1)) {
        if channel.iter().any(|flag| *flag) {
            for flag in &mut channel {
                if !*flag {
                    added += 1;
                }
                *flag = true;
            }
        }
    }
    added
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quarter_turns_rotate_rows_and_columns_with_the_jones_inverse_signs() {
        let original = [
            Complex32::new(1., 2.),
            Complex32::new(3., 4.),
            Complex32::new(5., 6.),
            Complex32::new(7., 8.),
        ];
        let quarter = std::f64::consts::FRAC_PI_2;
        for (first, second, expected) in [
            (
                quarter,
                0.,
                [-original[2], -original[3], original[0], original[1]],
            ),
            (
                0.,
                quarter,
                [-original[1], original[0], -original[3], original[2]],
            ),
            (
                quarter,
                quarter,
                [original[3], -original[2], -original[1], original[0]],
            ),
        ] {
            let mut data = ArrayD::from_shape_vec(IxDyn(&[4, 1]), original.to_vec()).unwrap();
            apply(0, &[9, 10, 11, 12], first, second, &mut data).unwrap();
            for (value, expected) in data.iter().zip(expected) {
                assert!((*value - expected).norm() < 1e-6);
            }
        }
    }

    #[test]
    fn incomplete_linear_correlations_fail_before_changing_the_buffer() {
        let mut data = ArrayD::from_elem(IxDyn(&[2, 2]), Complex32::new(1., 2.));
        let before = data.clone();
        assert!(matches!(
            apply(7, &[9, 12], 0.1, 0.2, &mut data),
            Err(ApplyExecutionError::UnsupportedParallacticAngleBasis {
                data_desc_id: 7,
                ..
            })
        ));
        assert_eq!(data, before);
    }
    #[test]
    fn linear_flags_spread_across_the_vector_but_preserve_other_channels() {
        let mut flags = ArrayD::from_elem(IxDyn(&[4, 3]), false);
        flags[[1, 0]] = true;
        flags[[2, 1]] = true;
        assert_eq!(propagate_flags(&[9, 10, 11, 12], &mut flags), 6);
        for corr in 0..4 {
            assert!(flags[[corr, 0]]);
            assert!(flags[[corr, 1]]);
            assert!(!flags[[corr, 2]]);
        }
        assert_eq!(propagate_flags(&[9, 10, 11, 12], &mut flags), 0);
    }
}
