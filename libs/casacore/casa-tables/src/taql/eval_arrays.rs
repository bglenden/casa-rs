// SPDX-License-Identifier: LGPL-3.0-or-later
//! Vector literals and scalar broadcasting use the scalar TaQL operators.
use super::{
    ArrayValue, EvalContext, Expr, ExprValue, Literal, TaqlError, UnaryOp, eval_binary, eval_expr,
};
use casa_core::quanta::{Quantity, Unit, UnitError, UnitVal};
use num_complex::Complex64;

fn literal_quantity(expr: &Expr) -> Option<(f64, &str)> {
    match expr {
        Expr::Literal(Literal::Quantity { value, unit }) => Some((*value, unit.as_str())),
        Expr::Unary {
            op: UnaryOp::Negate,
            operand,
        } => match operand.as_ref() {
            Expr::Literal(Literal::Quantity { value, unit }) => Some((-*value, unit.as_str())),
            _ => None,
        },
        _ => None,
    }
}

fn unit_scale(src: &UnitVal, dst: &UnitVal) -> Option<f64> {
    if src.factor == dst.factor {
        return Some(1.0);
    }
    let ratio = src.factor / dst.factor;
    (ratio.is_finite() && ratio != 0.0).then_some(ratio)
}

fn scale_value(value: f64, src: &UnitVal, dst: &UnitVal, ratio: Option<f64>) -> f64 {
    if src.factor == dst.factor {
        value
    } else if let Some(ratio) = ratio {
        value * ratio
    } else {
        value * src.factor / dst.factor
    }
}

fn parse_unit(unit: &str) -> Result<Unit, TaqlError> {
    Unit::new(unit).map_err(|error| TaqlError::TypeError {
        message: error.to_string(),
    })
}

fn incompatible_types() -> TaqlError {
    TaqlError::TypeError {
        message: "incompatible vector element types".into(),
    }
}

fn normalize_literal_quantity<'a>(
    number: f64,
    unit: &'a str,
    target: &Unit,
    cached_src: &mut Option<(&'a str, UnitVal, Option<f64>)>,
) -> Result<ExprValue, TaqlError> {
    if unit.is_empty() || unit == target.name() {
        return Ok(ExprValue::Quantity(Quantity::with_unit(
            number,
            target.clone(),
        )));
    }
    let (src_val, ratio) = match *cached_src {
        Some((cached_name, src_val, ratio)) if cached_name == unit => (src_val, ratio),
        _ => {
            let parsed = parse_unit(unit)?;
            let src_val = *parsed.val();
            if !src_val.conformant(target.val()) {
                return Err(TaqlError::TypeError {
                    message: UnitError::NonConformant {
                        lhs: unit.to_owned(),
                        rhs: target.name().to_owned(),
                    }
                    .to_string(),
                });
            }
            let ratio = unit_scale(&src_val, target.val());
            *cached_src = Some((unit, src_val, ratio));
            (src_val, ratio)
        }
    };
    let scaled = scale_value(number, &src_val, target.val(), ratio);
    Ok(ExprValue::Quantity(Quantity::with_unit(
        scaled,
        target.clone(),
    )))
}

fn normalize_unit_value(value: ExprValue, target: &Unit) -> Result<ExprValue, TaqlError> {
    match value {
        ExprValue::Quantity(quantity) => {
            if quantity.unit().name().is_empty() {
                Ok(ExprValue::Quantity(Quantity::with_unit(
                    quantity.value(),
                    target.clone(),
                )))
            } else if quantity.unit().name() == target.name() {
                Ok(ExprValue::Quantity(quantity))
            } else {
                let converted =
                    quantity
                        .get_value_in(target)
                        .map_err(|error| TaqlError::TypeError {
                            message: error.to_string(),
                        })?;
                Ok(ExprValue::Quantity(Quantity::with_unit(
                    converted,
                    target.clone(),
                )))
            }
        }
        ExprValue::Float(number) => Ok(ExprValue::Quantity(Quantity::with_unit(
            number,
            target.clone(),
        ))),
        ExprValue::Int(number) => Ok(ExprValue::Quantity(Quantity::with_unit(
            number as f64,
            target.clone(),
        ))),
        _ => Err(incompatible_types()),
    }
}

pub(super) fn literal(values: &[Expr], ctx: &EvalContext<'_>) -> Result<ExprValue, TaqlError> {
    let mut data = Vec::with_capacity(values.len());
    let mut target: Option<(Unit, usize)> = None;
    let mut cached_src: Option<(&str, UnitVal, Option<f64>)> = None;
    let mut has_complex = false;
    let mut has_float = false;
    let mut mixed_discriminant = false;
    let mut first_disc = None;

    for (index, expr) in values.iter().enumerate() {
        let value = if let Some((number, unit)) = literal_quantity(expr) {
            if has_complex {
                return Err(incompatible_types());
            }
            if let Some((target_unit, _)) = &target {
                normalize_literal_quantity(number, unit, target_unit, &mut cached_src)?
            } else if unit.is_empty() {
                ExprValue::Quantity(Quantity::with_unit(number, Unit::dimensionless()))
            } else {
                let parsed = parse_unit(unit)?;
                let value = ExprValue::Quantity(Quantity::with_unit(number, parsed.clone()));
                target = Some((parsed, index));
                value
            }
        } else {
            let value = eval_expr(expr, ctx)?;
            if matches!(value, ExprValue::Array(_)) {
                return Err(TaqlError::Unsupported {
                    message: "nested vector literals".into(),
                });
            }
            if let Some((target_unit, _)) = &target {
                normalize_unit_value(value, target_unit)?
            } else if let ExprValue::Quantity(quantity) = value {
                if has_complex {
                    return Err(incompatible_types());
                }
                if !quantity.unit().name().is_empty() {
                    target = Some((quantity.unit().clone(), index));
                }
                ExprValue::Quantity(quantity)
            } else {
                match value {
                    ExprValue::Complex(_) => has_complex = true,
                    ExprValue::Float(_) => has_float = true,
                    _ => {}
                }
                value
            }
        };
        let disc = std::mem::discriminant(&value);
        match first_disc {
            None => first_disc = Some(disc),
            Some(first) if first != disc => mixed_discriminant = true,
            Some(_) => {}
        }
        data.push(value);
    }

    if let Some((target_unit, first_unit_index)) = target {
        for value in &mut data[..first_unit_index] {
            let owned = std::mem::replace(value, ExprValue::Null);
            *value = normalize_unit_value(owned, &target_unit)?;
        }
    } else if has_complex {
        for value in &mut data {
            *value = ExprValue::Complex(match value {
                ExprValue::Complex(value) => *value,
                ExprValue::Float(value) => Complex64::new(*value, 0.),
                ExprValue::Int(value) => Complex64::new(*value as f64, 0.),
                _ => return Err(incompatible_types()),
            });
        }
    } else if has_float && mixed_discriminant {
        for value in &mut data {
            *value = ExprValue::Float(value.to_float()?);
        }
    } else if mixed_discriminant {
        return Err(incompatible_types());
    }
    Ok(ExprValue::Array(ArrayValue {
        shape: vec![data.len()],
        data,
    }))
}

pub(super) fn binary(
    op: super::BinaryOp,
    lhs: &ExprValue,
    rhs: &ExprValue,
) -> Option<Result<ExprValue, TaqlError>> {
    let left_data = lhs.array_with_mask();
    let right_data = rhs.array_with_mask();
    let left = left_data.map(|(array, _)| array);
    let right = right_data.map(|(array, _)| array);
    let array = left.or(right)?;
    if left
        .zip(right)
        .is_some_and(|(left, right)| left.shape != right.shape)
    {
        return Some(Err(TaqlError::TypeError {
            message: "array operand shapes differ".into(),
        }));
    }
    let values = (0..array.data.len())
        .map(|index| {
            eval_binary(
                op,
                left.map_or(lhs, |array| &array.data[index]).clone(),
                right.map_or(rhs, |array| &array.data[index]).clone(),
            )
        })
        .collect::<Result<Vec<_>, _>>();
    let left_mask = left_data.and_then(|(_, mask)| mask);
    let right_mask = right_data.and_then(|(_, mask)| mask);
    let mask = match (left_mask, right_mask) {
        (Some(left), Some(right)) => Some(left.iter().zip(right).map(|(&a, &b)| a || b).collect()),
        (left, right) => left.or(right).map(<[bool]>::to_vec),
    };
    Some(values.map(|data| {
        ExprValue::from_array_with_mask(
            ArrayValue {
                shape: array.shape.clone(),
                data,
            },
            mask,
        )
    }))
}
