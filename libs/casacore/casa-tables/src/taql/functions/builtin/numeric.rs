// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

pub(super) fn pi(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    check_arity(name, args, 0)?;
    Ok(ExprValue::Float(std::f64::consts::PI))
}

pub(super) fn euler(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    check_arity(name, args, 0)?;
    Ok(ExprValue::Float(std::f64::consts::E))
}

pub(super) fn light_speed(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    // Speed of light in m/s
    check_arity(name, args, 0)?;
    Ok(ExprValue::Float(299_792_458.0))
}

pub(super) fn atan2(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    check_arity(name, args, 2)?;
    if args[0].is_null() || args[1].is_null() {
        return Ok(ExprValue::Null);
    }
    let y = args[0].to_float()?;
    let x = args[1].to_float()?;
    Ok(ExprValue::Float(y.atan2(x)))
}

pub(super) fn pow(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    check_arity(name, args, 2)?;
    if args[0].is_null() || args[1].is_null() {
        return Ok(ExprValue::Null);
    }
    let base = args[0].to_float()?;
    let exp = args[1].to_float()?;
    Ok(ExprValue::Float(base.powf(exp)))
}

pub(super) fn sign(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    check_arity(name, args, 1)?;
    match &args[0] {
        ExprValue::Null => Ok(ExprValue::Null),
        ExprValue::Int(n) => Ok(ExprValue::Int(n.signum())),
        // Both comparisons are false for either signed zero and for NaN.
        ExprValue::Float(v) => Ok(ExprValue::Float(f64::from(*v > 0.0) - f64::from(*v < 0.0))),
        other => Err(TaqlError::TypeError {
            message: format!("sign() cannot operate on {}", other.type_name()),
        }),
    }
}

pub(super) fn fmod(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    use ExprValue::{Float, Int, Null};

    check_arity(name, args, 2)?;
    match (&args[0], &args[1]) {
        (Null, _) | (_, Null) => Ok(Null),
        (Int(_), Int(0)) => Err(TaqlError::DivisionByZero),
        // FMOD keeps the dividend's sign. MIN % -1 has remainder zero.
        (Int(a), Int(b)) => Ok(Int(a.wrapping_rem(*b))),
        (Float(a), Float(b)) => Ok(Float(a % b)),
        (Int(a), Float(b)) => Ok(Float(*a as f64 % b)),
        (Float(a), Int(b)) => Ok(Float(a % *b as f64)),
        _ => Err(TaqlError::TypeError {
            message: format!("{name} requires two real operands"),
        }),
    }
}

pub(super) fn extreme(
    name: &str,
    args: &[ExprValue],
    minimum: bool,
) -> Result<ExprValue, TaqlError> {
    check_arity(name, args, 2)?;
    if args[0].is_null() {
        return Ok(args[1].clone());
    }
    if args[1].is_null() {
        return Ok(args[0].clone());
    }
    let order = args[0].compare(&args[1])?;
    let use_second = if minimum {
        order.is_gt()
    } else {
        order.is_lt()
    };
    Ok(args[usize::from(use_second)].clone())
}

pub(super) fn integer(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    check_arity(name, args, 1)?;
    if args[0].is_null() {
        return Ok(ExprValue::Null);
    }
    Ok(ExprValue::Int(args[0].to_int()?))
}

pub(super) fn as_string(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    check_arity(name, args, 1)?;
    if args[0].is_null() {
        return Ok(ExprValue::Null);
    }
    Ok(ExprValue::String(args[0].to_string()))
}

pub(super) fn as_complex(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    check_arity(name, args, 2)?;
    if args[0].is_null() || args[1].is_null() {
        return Ok(ExprValue::Null);
    }
    let re = args[0].to_float()?;
    let im = args[1].to_float()?;
    Ok(ExprValue::Complex(Complex64::new(re, im)))
}

pub(super) fn conj(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    check_arity(name, args, 1)?;
    if args[0].is_null() {
        return Ok(ExprValue::Null);
    }
    match &args[0] {
        ExprValue::Complex(c) => Ok(ExprValue::Complex(c.conj())),
        _ => {
            let v = args[0].to_float()?;
            Ok(ExprValue::Float(v))
        }
    }
}

pub(super) fn norm(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    // |z|^2 for complex, x^2 for real
    check_arity(name, args, 1)?;
    if args[0].is_null() {
        return Ok(ExprValue::Null);
    }
    match &args[0] {
        ExprValue::Complex(c) => Ok(ExprValue::Float(c.norm_sqr())),
        _ => {
            let v = args[0].to_float()?;
            Ok(ExprValue::Float(v * v))
        }
    }
}

pub(super) fn arg(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    // Phase angle in radians
    check_arity(name, args, 1)?;
    if args[0].is_null() {
        return Ok(ExprValue::Null);
    }
    match &args[0] {
        ExprValue::Complex(c) => Ok(ExprValue::Float(c.arg())),
        _ => {
            let v = args[0].to_float()?;
            Ok(ExprValue::Float(if v >= 0.0 {
                0.0
            } else {
                std::f64::consts::PI
            }))
        }
    }
}

pub(super) fn square(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    check_arity(name, args, 1)?;
    if args[0].is_null() {
        return Ok(ExprValue::Null);
    }
    match &args[0] {
        ExprValue::Int(n) => Ok(ExprValue::Int(n * n)),
        ExprValue::Float(v) => Ok(ExprValue::Float(v * v)),
        ExprValue::Complex(c) => Ok(ExprValue::Complex(c * c)),
        other => Err(TaqlError::TypeError {
            message: format!("square() cannot operate on {}", other.type_name()),
        }),
    }
}

pub(super) fn cube(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    check_arity(name, args, 1)?;
    if args[0].is_null() {
        return Ok(ExprValue::Null);
    }
    match &args[0] {
        ExprValue::Int(n) => Ok(ExprValue::Int(n * n * n)),
        ExprValue::Float(v) => Ok(ExprValue::Float(v * v * v)),
        ExprValue::Complex(c) => Ok(ExprValue::Complex(c * c * c)),
        other => Err(TaqlError::TypeError {
            message: format!("cube() cannot operate on {}", other.type_name()),
        }),
    }
}

pub(super) fn boolean(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    check_arity(name, args, 1)?;
    if args[0].is_null() {
        return Ok(ExprValue::Null);
    }
    Ok(ExprValue::Bool(args[0].to_bool()?))
}

pub(super) fn near(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    // near(a, b [, tolerance]) — relative tolerance (default 1e-13)
    if args.len() < 2 || args.len() > 3 {
        return Err(TaqlError::ArgumentCount {
            name: name.to_string(),
            expected: "2-3".to_string(),
            got: args.len(),
        });
    }
    if args[0].is_null() || args[1].is_null() {
        return Ok(ExprValue::Null);
    }
    let a = args[0].to_float()?;
    let b = args[1].to_float()?;
    let tol = if args.len() == 3 {
        args[2].to_float()?
    } else {
        1e-13
    };
    let max_abs = a.abs().max(b.abs());
    let result = if max_abs == 0.0 {
        true
    } else {
        (a - b).abs() / max_abs <= tol
    };
    Ok(ExprValue::Bool(result))
}

pub(super) fn nearabs(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    // nearabs(a, b [, tolerance]) — absolute tolerance (default 1e-13)
    if args.len() < 2 || args.len() > 3 {
        return Err(TaqlError::ArgumentCount {
            name: name.to_string(),
            expected: "2-3".to_string(),
            got: args.len(),
        });
    }
    if args[0].is_null() || args[1].is_null() {
        return Ok(ExprValue::Null);
    }
    let a = args[0].to_float()?;
    let b = args[1].to_float()?;
    let tol = if args.len() == 3 {
        args[2].to_float()?
    } else {
        1e-13
    };
    Ok(ExprValue::Bool((a - b).abs() <= tol))
}

pub(super) fn sqrt(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    map_unary(name, args, |value| match value {
        ExprValue::Complex(c) => Ok(ExprValue::Complex(c.sqrt())),
        _ => Ok(ExprValue::Float(value.to_float()?.sqrt())),
    })
}

pub(super) fn abs(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    map_unary(name, args, |value| match value {
        ExprValue::Int(n) => Ok(ExprValue::Int(n.abs())),
        ExprValue::Float(v) => Ok(ExprValue::Float(v.abs())),
        ExprValue::Complex(c) => Ok(ExprValue::Float(c.norm())),
        ExprValue::Quantity(q) => Ok(ExprValue::Quantity(Quantity::with_unit(
            q.value().abs(),
            q.unit().clone(),
        ))),
        other => Err(TaqlError::TypeError {
            message: format!("abs() cannot operate on {}", other.type_name()),
        }),
    })
}

pub(super) fn real(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    map_unary(name, args, |value| match value {
        ExprValue::Complex(c) => Ok(ExprValue::Float(c.re)),
        _ => Ok(ExprValue::Float(value.to_float()?)),
    })
}

pub(super) fn imag(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    map_unary(name, args, |value| match value {
        ExprValue::Complex(c) => Ok(ExprValue::Float(c.im)),
        _ => Ok(ExprValue::Float(0.0)),
    })
}
