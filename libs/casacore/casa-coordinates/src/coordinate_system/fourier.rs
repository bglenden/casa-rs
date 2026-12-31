// SPDX-License-Identifier: LGPL-3.0-or-later

use casa_core::quanta::{Quantity, Unit};
use ndarray::Array2;

use crate::coordinate::CoordinateModel;
use crate::error::CoordinateError;
use crate::linear::{LinearCoordinate, invert_matrix};

use super::CoordinateSystem;

impl CoordinateSystem {
    /// Replace the selected pixel axes with Fourier coordinates for this shape.
    /// The transform keeps the pixel and world axis maps of the original system.
    ///
    /// # Errors
    /// An axis is absent, only one direction axis is selected, or the source
    /// cannot be represented by a linear transform in the Fourier domain.
    pub fn fourier_axes(&self, shape: &[usize], axes: &[usize]) -> Result<Self, CoordinateError> {
        let ndim = self.n_pixel_axes();
        if shape.len() != ndim {
            return Err(CoordinateError::DimensionMismatch {
                expected: ndim,
                got: shape.len(),
            });
        }
        if axes.is_empty() {
            return Err(failed("You have not specified any axes to transform"));
        }
        if shape.contains(&0) {
            return Err(failed(
                "Image shape must have positive lengths along all axes",
            ));
        }
        let mut active = vec![false; ndim];
        for &axis in axes {
            *active
                .get_mut(axis)
                .ok_or(CoordinateError::AxisOutOfRange {
                    index: axis,
                    naxes: ndim,
                })? = true;
        }
        let mut output = self.clone();
        for index in 0..self.n_coordinates() {
            let pixel_axes = self
                .coordinate_pixel_axes(index)
                .expect("existing coordinate");
            let lengths = pixel_axes
                .iter()
                .map(|axis| axis.filter(|&axis| active[axis]).map(|axis| shape[axis]))
                .collect::<Vec<_>>();
            if lengths.iter().all(Option::is_none) {
                continue;
            }
            let source = self.coordinate(index);
            let converted = fourier_coordinate(source, &lengths)?;
            output.replace_coordinate(index, converted);
        }
        Ok(output)
    }
}

fn failed(message: &str) -> CoordinateError {
    CoordinateError::ConversionFailed(message.into())
}

fn fourier_coordinate(
    source: &CoordinateModel,
    lengths: &[Option<usize>],
) -> Result<CoordinateModel, CoordinateError> {
    let n = source.n_pixel_axes();
    if lengths.len() != n || source.n_world_axes() != n {
        return Err(failed(
            "A selected coordinate has incompatible pixel and world axes",
        ));
    }
    let mut names = source.axis_names();
    let mut units = source.axis_units();
    let mut center = source.reference_value();
    let mut pixel = source.reference_pixel();
    let mut increment = source.increment();
    let transform = match source {
        CoordinateModel::System(system) => {
            let shape = lengths
                .iter()
                .map(|length| length.unwrap_or(1))
                .collect::<Vec<_>>();
            let axes = lengths
                .iter()
                .enumerate()
                .filter_map(|(axis, length)| length.map(|_| axis))
                .collect::<Vec<_>>();
            return system.fourier_axes(&shape, &axes).map(Into::into);
        }
        CoordinateModel::Direction(direction) => {
            if n != 2 || lengths.iter().any(Option::is_none) {
                return Err(failed(
                    "You must specify both the DirectionCoordinate (sky) axes to FFT",
                ));
            }
            names = vec!["UU".into(), "VV".into()];
            units = vec!["lambda".into(); 2];
            invert_pc(direction.pc_matrix(), lengths)?
        }
        CoordinateModel::Linear(linear) => {
            for (i, length) in lengths.iter().enumerate() {
                if length.is_some() {
                    let original = units[i].clone();
                    let canonical = inverse_axis_units(&mut names[i], &mut units[i])?;
                    increment[i] = convert_increment(increment[i], &original, &canonical)?;
                }
            }
            invert_pc(linear.pc_matrix(), lengths)?
        }
        CoordinateModel::Spectral(spectral) if spectral.has_linear_mapping() => {
            let source_unit = units[0].clone();
            let canonical = inverse_axis_units(&mut names[0], &mut units[0])?;
            increment[0] = convert_increment(increment[0], &source_unit, &canonical)?;
            invert_pc(
                &Array2::from_elem((1, 1), spectral.linear_transform()),
                lengths,
            )?
        }
        CoordinateModel::Tabular(table) if table.pixel_values().is_empty() => {
            let source_unit = units[0].clone();
            let canonical = inverse_axis_units(&mut names[0], &mut units[0])?;
            increment[0] = convert_increment(increment[0], &source_unit, &canonical)?;
            invert_pc(
                &Array2::from_elem((1, 1), table.linear_transform()),
                lengths,
            )?
        }
        CoordinateModel::Spectral(_) => {
            return Err(failed(
                "Cannot Fourier Transform a non-linear SpectralCoordinate",
            ));
        }
        CoordinateModel::Tabular(_) => {
            return Err(failed(
                "Cannot Fourier Transform a non-linear TabularCoordinate",
            ));
        }
        CoordinateModel::Stokes(_) => {
            return Err(failed(
                "Coordinates of type Stokes cannot be Fourier Transformed",
            ));
        }
        CoordinateModel::Quality(_) => {
            return Err(failed(
                "Coordinates of type Quality cannot be Fourier Transformed",
            ));
        }
    };
    for (i, &length) in lengths.iter().enumerate() {
        if let Some(length) = length {
            if increment[i] == 0. || !increment[i].is_finite() {
                return Err(failed(
                    "A Fourier transform requires a nonzero finite coordinate increment",
                ));
            }
            let fourier_increment = 1. / (length as f64 * increment[i]);
            if fourier_increment == 0. || !fourier_increment.is_finite() {
                return Err(failed(
                    "A Fourier transform requires a nonzero finite coordinate increment",
                ));
            }
            center[i] = 0.;
            increment[i] = fourier_increment;
            pixel[i] = (length / 2) as f64;
        }
    }
    Ok(LinearCoordinate::new(n, names, units)
        .with_reference_value(center)
        .with_reference_pixel(pixel)
        .with_increment(increment)
        .with_pc_matrix(transform)
        .into())
}

fn invert_pc(
    matrix: &Array2<f64>,
    lengths: &[Option<usize>],
) -> Result<Array2<f64>, CoordinateError> {
    if matrix.iter().any(|value| !value.is_finite()) {
        return Err(CoordinateError::SingularTransform("non-finite PC matrix"));
    }
    let all_selected = lengths.iter().all(Option::is_some);
    let exact_diagonal = matrix
        .indexed_iter()
        .all(|((i, j), &value)| i == j || value == 0.0);
    let near_diagonal = !all_selected
        && matrix
            .indexed_iter()
            .all(|((i, j), &value)| i == j || value.abs() <= 1e-12);
    if exact_diagonal || near_diagonal {
        let mut inverse = matrix.clone();
        for (i, length) in lengths.iter().enumerate() {
            if length.is_some() {
                let diag = inverse[[i, i]];
                let reciprocal = diag.recip();
                if diag == 0.0 || !reciprocal.is_finite() || reciprocal == 0.0 {
                    return Err(CoordinateError::SingularTransform("singular PC matrix"));
                }
                inverse[[i, i]] = reciprocal;
            }
        }
        Ok(inverse)
    } else if all_selected {
        let inverse = invert_matrix(matrix)?;
        if inverse.iter().any(|value| !value.is_finite()) {
            return Err(CoordinateError::SingularTransform("singular PC matrix"));
        }
        Ok(inverse)
    } else {
        Err(failed(
            "Cannot invert non-diagonal PC matrix when some axes are not being transformed",
        ))
    }
}

fn inverse_axis_units(name: &mut String, unit: &mut String) -> Result<String, CoordinateError> {
    let input = Unit::new(unit.as_str()).map_err(|error| failed(&error.to_string()))?;
    let hz = Unit::new("Hz").expect("hertz unit");
    let seconds = Unit::new("s").expect("second unit");
    let canonical = if input.conformant(&hz) {
        *name = "Time".into();
        *unit = "s".into();
        "Hz".into()
    } else if input.conformant(&seconds) {
        *name = "Frequency".into();
        *unit = "Hz".into();
        "s".into()
    } else {
        *name = format!("Inverse({name})");
        let original = std::mem::take(unit);
        let trimmed = original.trim();
        if trimmed.is_empty() {
            *unit = String::new();
        } else if trimmed.contains(['/', '.', '*', ' ']) {
            *unit = format!("1/({trimmed})");
        } else {
            *unit = format!("1/{trimmed}");
        }
        original
    };
    Ok(canonical)
}

fn convert_increment(value: f64, unit: &str, canonical: &str) -> Result<f64, CoordinateError> {
    let target = Unit::new(canonical).map_err(|error| failed(&error.to_string()))?;
    Quantity::new(value, unit)
        .and_then(|increment| increment.get_value_in(&target))
        .map_err(|error| failed(&error.to_string()))
}

#[cfg(test)]
mod tests {
    use casa_core::measures::frequency::FrequencyRef;
    use casa_core::quanta::Unit;
    use ndarray::array;

    use super::*;
    use crate::spectral::SpectralCoordinate;
    use crate::tabular::TabularCoordinate;

    #[test]
    fn fourier_inverts_spectral_and_tabular_linear_transform() {
        let mut cs = CoordinateSystem::new();
        cs.add_coordinate(
            SpectralCoordinate::new(FrequencyRef::LSRK, 1.4e9, 1.0, 0.0, 1.42e9)
                .with_linear_transform(1.0e6)
                .unwrap(),
        );
        cs.add_coordinate(
            TabularCoordinate::linear(0.0, 1.0, 0.0, "Delay", "s")
                .with_linear_transform(0.002)
                .unwrap(),
        );
        let transformed = cs.fourier_axes(&[4, 4], &[0, 1]).unwrap();
        // Effective spectral world increment is 1 / (4 * 1e6) = 2.5e-7 s.
        let world = transformed.to_world(&[3.0, 3.0]).unwrap();
        assert!((world[0] - 2.5e-7).abs() < 1e-18, "world[0]={}", world[0]);
        // Effective tabular world increment is 1 / (4 * 0.002) = 125 Hz.
        assert!((world[1] - 125.0).abs() < 1e-10, "world[1]={}", world[1]);
    }

    #[test]
    fn fourier_preserves_compound_and_empty_unit_dimensions() {
        let mut cs = CoordinateSystem::new();
        cs.add_coordinate(
            LinearCoordinate::new(
                2,
                vec!["Velocity".into(), "Index".into()],
                vec!["m/s".into(), String::new()],
            )
            .with_increment(vec![2.0, 5.0]),
        );
        let transformed = cs.fourier_axes(&[4, 4], &[0, 1]).unwrap();
        let units = transformed.coordinate(0).axis_units();
        assert_eq!(units, vec!["1/(m/s)", ""]);
        assert!(
            Unit::new(&units[0])
                .unwrap()
                .conformant(&Unit::new("s/m").unwrap())
        );
        assert!(Unit::new(&units[1]).is_ok());

        // Double Fourier transform of "km" yields "1/(1/km)", conformant with "km".
        let mut cs_km = CoordinateSystem::new();
        cs_km.add_coordinate(LinearCoordinate::new(
            1,
            vec!["Dist".into()],
            vec!["km".into()],
        ));
        let once = cs_km.fourier_axes(&[4], &[0]).unwrap();
        assert_eq!(once.coordinate(0).axis_units(), vec!["1/km"]);
        let twice = once.fourier_axes(&[4], &[0]).unwrap();
        assert!(
            Unit::new(&twice.coordinate(0).axis_units()[0])
                .unwrap()
                .conformant(&Unit::new("km").unwrap())
        );
    }

    #[test]
    fn fourier_rejects_nonfinite_pc_and_overflowing_increment_and_inverts_small_offdiag() {
        let mut bad_pc = CoordinateSystem::new();
        bad_pc.add_coordinate(
            LinearCoordinate::new(
                2,
                vec!["X".into(), "Y".into()],
                vec!["m".into(), "m".into()],
            )
            .with_pc_matrix(array![[f64::INFINITY, 0.0], [0.0, 1.0]]),
        );
        assert!(bad_pc.fourier_axes(&[4, 4], &[0, 1]).is_err());

        let mut tiny_inc = CoordinateSystem::new();
        tiny_inc.add_coordinate(
            LinearCoordinate::new(1, vec!["X".into()], vec!["m".into()])
                .with_increment(vec![1e-315]),
        );
        assert!(tiny_inc.fourier_axes(&[1], &[0]).is_err());

        // Full transform with small off-diagonal 1e-13 must negate it on inversion.
        let mut shear = CoordinateSystem::new();
        shear.add_coordinate(
            LinearCoordinate::new(
                2,
                vec!["X".into(), "Y".into()],
                vec!["m".into(), "m".into()],
            )
            .with_pc_matrix(array![[1.0, 1e-13], [0.0, 1.0]]),
        );
        let inv = shear.fourier_axes(&[4, 4], &[0, 1]).unwrap();
        let CoordinateModel::Linear(linear) = inv.coordinate(0) else {
            panic!("expected linear coordinate");
        };
        assert!((linear.pc_matrix()[[0, 1]] + 1e-13).abs() < 1e-25);
    }
}
