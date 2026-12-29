// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

pub(super) fn sum(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    check_arity(name, args, 1)?;
    array_reduce_float(name, &args[0], 0.0, |acc, v| acc + v)
}

pub(super) fn product(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    check_arity(name, args, 1)?;
    array_reduce_float(name, &args[0], 1.0, |acc, v| acc * v)
}

pub(super) fn sumsqr(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    check_arity(name, args, 1)?;
    array_reduce_float(name, &args[0], 0.0, |acc, v| acc + v * v)
}

pub(super) fn mean(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    check_arity(name, args, 1)?;
    let arr = require_array(name, &args[0])?;
    if arr.data.is_empty() {
        return Ok(ExprValue::Null);
    }
    let sum = arr
        .data
        .iter()
        .map(ExprValue::to_float)
        .sum::<Result<f64, _>>()?;
    Ok(ExprValue::Float(sum / arr.data.len() as f64))
}

pub(super) fn dispersion(
    name: &str,
    args: &[ExprValue],
    lower: &str,
) -> Result<ExprValue, TaqlError> {
    check_arity(name, args, 1)?;
    let absolute = lower == "avdev";
    if !absolute
        && matches!(
            args[0],
            ExprValue::Int(_) | ExprValue::Float(_) | ExprValue::Complex(_)
        )
    {
        return Ok(ExprValue::Float(0.0));
    }
    let (array, mask) = masked_arrays::require_array(name, &args[0])?;
    if mask.is_some_and(|flags| flags.len() != array.data.len()) {
        return Err(TaqlError::TypeError {
            message: format!("{name}() data and mask lengths differ"),
        });
    }
    if absolute && array.data.is_empty() {
        return Ok(ExprValue::Null);
    }

    // Validate hidden elements too. Both passes use the same unflagged samples.
    let samples = array.data.iter().enumerate().filter_map(|(i, value)| {
        let x = match value {
            ExprValue::Int(x) => Complex64::from(*x as f64),
            ExprValue::Float(x) => Complex64::from(*x),
            ExprValue::Complex(x) => *x,
            _ => {
                return Some(Err(TaqlError::TypeError {
                    message: format!(
                        "{name}() requires numeric elements, got {}",
                        value.type_name()
                    ),
                }));
            }
        };
        (!mask.is_some_and(|flags| flags[i])).then_some(Ok(x))
    });
    let mut sum = Complex64::default();
    let mut count = 0_usize;
    for x in samples.clone() {
        sum += x?;
        count += 1;
    }
    // Casacore MArrayMath returns zero for insufficient valid samples.
    let ddof = usize::from(lower.starts_with("sample"));
    if count <= ddof {
        return Ok(ExprValue::Float(0.0));
    }
    let mean = sum / count as f64;
    let mut deviation = 0.0;
    if absolute {
        for x in samples {
            let d = x? - mean;
            deviation += if d.im == 0.0 { d.re.abs() } else { d.norm() };
        }
    } else {
        // Complex variance sums the squared distances to the complex mean.
        for x in samples {
            deviation += (x? - mean).norm_sqr();
        }
    }
    let result = deviation / (count - ddof) as f64;
    Ok(ExprValue::Float(if lower.ends_with("stddev") {
        result.sqrt()
    } else {
        result
    }))
}

pub(super) fn rms(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    check_arity(name, args, 1)?;
    let (arr, mask) = masked_arrays::require_array(name, &args[0])?;
    if mask.is_some_and(|flags| flags.len() != arr.data.len()) {
        return Err(TaqlError::TypeError {
            message: format!("{name}() data and mask lengths differ"),
        });
    }
    if arr.data.is_empty() {
        return Ok(ExprValue::Null);
    }
    // Check every element, including masked positions, before squaring.
    let samples = arr.data.iter().map(|value| match value {
        ExprValue::Float(x) => Ok(*x),
        ExprValue::Int(x) => Ok(*x as f64),
        _ => Err(TaqlError::TypeError {
            message: format!("{name}() requires real elements, got {}", value.type_name()),
        }),
    });
    let (squares, count) = if let Some(flags) = mask {
        let (mut squares, mut count) = (0.0, 0_usize);
        for (sample, &flag) in samples.zip(flags) {
            let x = sample?;
            if !flag {
                squares += x * x;
                count += 1;
            }
        }
        (squares, count)
    } else {
        let squares = samples
            .map(|value| value.map(|x| x * x))
            .sum::<Result<f64, _>>()?;
        (squares, arr.data.len())
    };
    // Casacore MArrayMath::rms returns zero for a fully masked cell.
    Ok(ExprValue::Float(if count == 0 {
        0.0
    } else {
        (squares / count as f64).sqrt()
    }))
}

pub(super) fn median(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    check_arity(name, args, 1)?;
    let arr = require_array(name, &args[0])?;
    if arr.data.is_empty() {
        return Ok(ExprValue::Null);
    }
    let mut vals: Vec<f64> = arr
        .data
        .iter()
        .map(|v| v.to_float())
        .collect::<Result<_, _>>()?;
    vals.sort_by(|a, b| a.total_cmp(b));
    let n = vals.len();
    let med = if n.is_multiple_of(2) {
        (vals[n / 2 - 1] + vals[n / 2]) / 2.0
    } else {
        vals[n / 2]
    };
    Ok(ExprValue::Float(med))
}

pub(super) fn fractile(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    check_arity(name, args, 2)?;
    let arr = require_array(name, &args[0])?;
    if arr.data.is_empty() {
        return Ok(ExprValue::Null);
    }
    let fraction = args[1].to_float()?;
    let mut vals: Vec<f64> = arr
        .data
        .iter()
        .map(|v| v.to_float())
        .collect::<Result<_, _>>()?;
    vals.sort_by(|a, b| a.total_cmp(b));
    let idx = ((vals.len() as f64 - 1.0) * fraction.clamp(0.0, 1.0)) as usize;
    Ok(ExprValue::Float(vals[idx]))
}

pub(super) fn boolean_reduction(
    name: &str,
    args: &[ExprValue],
    lower: &str,
) -> Result<ExprValue, TaqlError> {
    check_arity(name, args, 1)?;
    masked_arrays::reduce_bool(lower, &args[0])
}

pub(super) fn amin(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    check_arity(name, args, 1)?;
    array_reduce_float(name, &args[0], f64::INFINITY, f64::min)
}

pub(super) fn amax(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    check_arity(name, args, 1)?;
    array_reduce_float(name, &args[0], f64::NEG_INFINITY, f64::max)
}
