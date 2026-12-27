// SPDX-License-Identifier: LGPL-3.0-or-later
//! CASA's incremental type promotion while traversing nested Python lists.

use casa_core::{ArrayD, ArrayValue, Complex64};

use crate::{CasaFloat, ParameterValue};

use super::{array_parameter_element, casa_array_string, casa_variant_integer, collect_elements};

struct Accumulator {
    rank: u8,
    values: Vec<ParameterValue>,
}

impl Accumulator {
    fn new() -> Self {
        Self {
            rank: 0,
            values: Vec::new(),
        }
    }

    fn resize(&mut self, size: usize) {
        let default = match self.rank {
            0 => ParameterValue::Bool(false),
            1 => ParameterValue::Integer(0),
            2 => ParameterValue::Float(0.0),
            3 => ParameterValue::Complex([CasaFloat(0.0), CasaFloat(0.0)]),
            _ => ParameterValue::String(String::new()),
        };
        if size > self.values.len() {
            self.values.resize(size, default);
        }
    }

    fn place(&mut self, index: usize, value: &ParameterValue) -> Result<(), &'static str> {
        let Some(value) = array_parameter_element(value) else {
            return Ok(());
        };
        let rank = scalar_rank(value)?;
        if rank > self.rank {
            for old in &mut self.values {
                *old = promote(old, rank)?;
            }
            self.rank = rank;
        }
        self.values[index] = promote(value, self.rank)?;
        Ok(())
    }

    fn visit(
        &mut self,
        values: &[ParameterValue],
        stride: usize,
        offset: usize,
    ) -> Result<(), &'static str> {
        if matches!(values.first(), Some(ParameterValue::Array(_))) {
            let stride_next = stride
                .checked_mul(values.len())
                .ok_or("array shape is too large (#977)")?;
            for (index, value) in values.iter().enumerate() {
                let ParameterValue::Array(nested) = value else {
                    return Err("ragged arrays are unsupported (#977)");
                };
                let position = index
                    .checked_mul(stride)
                    .and_then(|n| n.checked_add(offset))
                    .ok_or("array shape is too large (#977)")?;
                self.visit(nested, stride_next, position)?;
            }
        } else {
            let size = values
                .len()
                .checked_sub(1)
                .and_then(|n| n.checked_mul(stride))
                .and_then(|n| n.checked_add(offset))
                .and_then(|n| n.checked_add(1))
                .ok_or("array shape is too large (#977)")?;
            self.resize(size);
            for (index, value) in values.iter().enumerate() {
                let position = index
                    .checked_mul(stride)
                    .and_then(|n| n.checked_add(offset))
                    .ok_or("array shape is too large (#977)")?;
                self.place(position, value)?;
            }
        }
        Ok(())
    }
}

fn scalar_rank(value: &ParameterValue) -> Result<u8, &'static str> {
    match value {
        ParameterValue::Bool(_) => Ok(0),
        ParameterValue::Integer(_) => Ok(1),
        ParameterValue::Float(_) => Ok(2),
        ParameterValue::Complex(_) => Ok(3),
        ParameterValue::String(value) if !value.contains('\0') => Ok(4),
        _ => Err("array element is not supported (#977)"),
    }
}

fn promote(value: &ParameterValue, rank: u8) -> Result<ParameterValue, &'static str> {
    use ParameterValue::{Bool, Complex, Float, Integer, String as Text};
    if rank == 4 {
        return Ok(Text(casa_array_string(value)));
    }
    Ok(match (rank, value) {
        (0, Bool(value)) => Bool(*value),
        (1, Bool(value)) => Integer(i64::from(*value)),
        (1, Integer(value)) => Integer(*value),
        (2, Bool(value)) => Float(f64::from(u8::from(*value))),
        (2, Integer(value)) => Float(*value as f64),
        (2, Float(value)) => Float(*value),
        (3, Bool(value)) => Complex([CasaFloat(f64::from(u8::from(*value))), CasaFloat(0.0)]),
        (3, Integer(value)) => Complex([CasaFloat(*value as f64), CasaFloat(0.0)]),
        (3, Float(value)) => Complex([CasaFloat(*value), CasaFloat(0.0)]),
        (3, Complex(value)) => Complex(*value),
        _ => return Err("array element cannot be promoted (#977)"),
    })
}

/// Every slot, including defaults for ignored elements, has already been
/// promoted to the accumulator's final rank. Narrow integers only now.
fn into_array(rank: u8, values: impl ExactSizeIterator<Item = ParameterValue>) -> ArrayValue {
    macro_rules! extract {
        ($variant:ident) => {
            values.map(|value| match value {
                ParameterValue::$variant(value) => value,
                _ => unreachable!("all slots have the promoted type"),
            })
        };
    }
    match rank {
        0 => ArrayValue::from_bool_vec(collect_elements(extract!(Bool))),
        1 => ArrayValue::from_i32_vec(collect_elements(
            extract!(Integer).map(casa_variant_integer),
        )),
        2 => ArrayValue::from_f64_vec(collect_elements(extract!(Float))),
        3 => ArrayValue::from_complex64_vec(collect_elements(
            extract!(Complex).map(|[real, imag]| Complex64::new(real.0, imag.0)),
        )),
        _ => ArrayValue::from_string_vec(collect_elements(extract!(String))),
    }
}

/// Traverse in Python order and return the promoted values in row-major order.
pub(super) fn convert(
    values: &[ParameterValue],
    shape: &[usize],
) -> Result<ArrayValue, &'static str> {
    let total = shape
        .iter()
        .try_fold(1usize, |n, &size| n.checked_mul(size))
        .ok_or("array shape is too large (#977)")?;
    let mut accumulator = Accumulator::new();
    // Reserve storage only. Growing the initialized prefix during traversal
    // determines the promoted defaults in ignored NumPy positions.
    accumulator
        .values
        .try_reserve_exact(total)
        .map_err(|_| "array shape is too large (#977)")?;
    accumulator.visit(values, 1, 0)?;
    // The accumulator places values first axis fastest. Reversing the shape
    // and axes lets ndarray move them out in logical order, including strings.
    let reversed = shape.iter().rev().copied().collect::<Vec<_>>();
    let columns = ArrayD::from_shape_vec(reversed, accumulator.values)
        .map_err(|_| "invalid array shape (#977)")?;
    Ok(into_array(
        accumulator.rank,
        columns.reversed_axes().into_iter(),
    ))
}

/// Flat Python lists append supported elements while promoting the prior values.
pub(super) fn flat(values: &[ParameterValue]) -> Result<ArrayValue, &'static str> {
    let mut accumulator = Accumulator::new();
    for value in values {
        let Some(value) = array_parameter_element(value) else {
            continue;
        };
        let index = accumulator.values.len();
        accumulator.resize(index + 1);
        accumulator.place(index, value)?;
    }
    Ok(into_array(accumulator.rank, accumulator.values.into_iter()))
}
