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
    let population = !lower.starts_with("sample");
    match array_variance(name, &args[0], population)? {
        ExprValue::Float(v) if lower.ends_with("stddev") => Ok(ExprValue::Float(v.sqrt())),
        other => Ok(other),
    }
}

pub(super) fn avdev(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    // Average absolute deviation from the mean
    check_arity(name, args, 1)?;
    let arr = require_array(name, &args[0])?;
    if arr.data.is_empty() {
        return Ok(ExprValue::Null);
    }
    let vals: Vec<f64> = arr
        .data
        .iter()
        .map(|v| v.to_float())
        .collect::<Result<_, _>>()?;
    let mean = vals.iter().sum::<f64>() / vals.len() as f64;
    let avdev = vals.iter().map(|v| (v - mean).abs()).sum::<f64>() / vals.len() as f64;
    Ok(ExprValue::Float(avdev))
}

pub(super) fn rms(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    check_arity(name, args, 1)?;
    let arr = require_array(name, &args[0])?;
    if arr.data.is_empty() {
        return Ok(ExprValue::Null);
    }
    let squares = arr
        .data
        .iter()
        .map(|value| value.to_float().map(|x| x * x))
        .sum::<Result<f64, _>>()?;
    let rms = (squares / arr.data.len() as f64).sqrt();
    Ok(ExprValue::Float(rms))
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
