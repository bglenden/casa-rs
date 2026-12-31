// SPDX-License-Identifier: LGPL-3.0-or-later
//! Built-in function registry for TaQL.
//!
//! ~35 built-in scalar functions covering math, trig, string manipulation,
//! type conversion, and array inspection. Functions are looked up by name
//! (case-insensitive) and dispatched to typed implementations.
//!
//! # Function categories
//!
//! | Category | Functions |
//! |----------|-----------|
//! | Math constants | `pi`, `e`, `c` |
//! | Trigonometric | `sin`, `cos`, `tan`, `asin`, `acos`, `atan`, `atan2` |
//! | Exponential | `exp`, `log`, `log10`, `sqrt`, `pow` |
//! | Rounding | `abs`, `sign`, `floor`, `ceil`, `round`, `fmod` |
//! | Min/Max | `min`, `max` |
//! | Type conversion | `int`, `real`, `imag`, `string` |
//! | String | `upper`, `lower`, `trim`, `ltrim`, `rtrim`, `length`/`strlen`, `substr`, `replace` |
//! | Array inspection | `shape`, `ndim`, `nelements` |
//! | Boolean/null | `isnan`, `isinf`, `iif` |
//!
//! # C++ reference
//!
//! `TableExprFuncNode.cc`, `TaQLNode.cc`.

use std::collections::HashMap;
use std::sync::{LazyLock, Mutex};

use casa_core::quanta::{Quantity, Unit};

use super::error::TaqlError;
use super::eval::{ArrayValue, EvalContext, ExprValue};
use super::masked_arrays;
use num_complex::Complex64;

/// Trait for user-defined TaQL functions.
///
/// Implement this trait to add custom functions to the TaQL evaluator.
/// Registered UDFs take precedence over built-in functions with the
/// same name.
///
/// # C++ reference
///
/// `UDFBase` — the base class for casacore user-defined TaQL functions.
pub trait TaqlUdf: Send + Sync {
    /// Execute the function with the given arguments and row context.
    fn call(&self, args: &[ExprValue], ctx: &EvalContext<'_>) -> Result<ExprValue, TaqlError>;
}

/// A boxed function pointer variant for simple UDFs.
type UdfFn =
    Box<dyn Fn(&[ExprValue], &EvalContext<'_>) -> Result<ExprValue, TaqlError> + Send + Sync>;

enum UdfEntry {
    Trait(Box<dyn TaqlUdf>),
    Fn(UdfFn),
}

static UDF_REGISTRY: Mutex<Option<HashMap<String, UdfEntry>>> = Mutex::new(None);

fn with_registry<R>(f: impl FnOnce(&mut HashMap<String, UdfEntry>) -> R) -> R {
    let mut guard = UDF_REGISTRY.lock().unwrap();
    let registry = guard.get_or_insert_with(HashMap::new);
    f(registry)
}

/// Register a user-defined function by name.
///
/// The function takes precedence over built-in functions with the same name.
/// Names are stored case-insensitively (lowercased).
///
/// # Examples
///
/// ```rust
/// use casa_tables::taql::functions::register_udf;
/// use casa_tables::taql::eval::ExprValue;
///
/// register_udf("double", |args, _ctx| {
///     let v = args[0].to_float()?;
///     Ok(ExprValue::Float(v * 2.0))
/// });
/// ```
pub fn register_udf<F>(name: &str, f: F)
where
    F: Fn(&[ExprValue], &EvalContext<'_>) -> Result<ExprValue, TaqlError> + Send + Sync + 'static,
{
    with_registry(|reg| {
        reg.insert(name.to_lowercase(), UdfEntry::Fn(Box::new(f)));
    });
}

/// Register a user-defined function using the [`TaqlUdf`] trait.
///
/// The function takes precedence over built-in functions with the same name.
pub fn register_udf_trait(name: &str, udf: Box<dyn TaqlUdf>) {
    with_registry(|reg| {
        reg.insert(name.to_lowercase(), UdfEntry::Trait(udf));
    });
}

/// Unregister a user-defined function by name.
///
/// Returns `true` if the function was registered and removed.
pub fn unregister_udf(name: &str) -> bool {
    with_registry(|reg| reg.remove(&name.to_lowercase()).is_some())
}

/// Clear all registered user-defined functions.
pub fn clear_udfs() {
    with_registry(|reg| reg.clear());
}

fn try_eval_mean_call(
    name: &str,
    args: &[super::ast::Expr],
    ctx: &EvalContext<'_>,
) -> Result<Option<ExprValue>, TaqlError> {
    let lower = if name.eq_ignore_ascii_case("mean") {
        "mean"
    } else if name.eq_ignore_ascii_case("avg") {
        "avg"
    } else {
        return Ok(None);
    };
    if let [super::ast::Expr::ColumnRef(column)] = args {
        let value = super::eval::column_value(column, ctx)?;
        if !with_registry(|reg| reg.contains_key(lower)) {
            let mut acc = super::aggregate::MeanAccum::default();
            if acc.add_table_array(value, None)? {
                return Ok(Some(acc.finish()));
            }
        }
        return call_function(name, &[ExprValue::from(value)], ctx).map(Some);
    }
    if let [
        super::ast::Expr::FunctionCall {
            name: inner,
            args: inner_args,
        },
    ] = args
        && inner.eq_ignore_ascii_case("marray")
        && let [
            super::ast::Expr::ColumnRef(data_col),
            super::ast::Expr::ColumnRef(flag_col),
        ] = inner_args.as_slice()
        && !with_registry(|reg| reg.contains_key(lower) || reg.contains_key("marray"))
    {
        let data = super::eval::column_value(data_col, ctx)?;
        let flags = super::eval::column_value(flag_col, ctx)?;
        if let casa_core::Value::Array(casa_core::ArrayValue::Bool(mask)) = flags {
            let mut acc = super::aggregate::MeanAccum::default();
            if acc.add_table_array(data, Some(mask))? {
                return Ok(Some(acc.finish()));
            }
        }
    }
    Ok(None)
}

pub(super) fn eval_call(
    name: &str,
    args: &[super::ast::Expr],
    ctx: &EvalContext<'_>,
) -> Result<ExprValue, TaqlError> {
    if let Some(result) = try_eval_mean_call(name, args, ctx)? {
        return Ok(result);
    }
    if let [super::ast::Expr::ColumnRef(column)] = args {
        let value = super::eval::column_value(column, ctx)?;
        if let casa_core::Value::Array(casa_core::ArrayValue::Bool(values)) = value {
            let lower = name.to_lowercase();
            if !with_registry(|registry| registry.contains_key(&lower))
                && let Some(result) = masked_arrays::reduce_column(&lower, values)
            {
                return Ok(result);
            }
        }
        // Rank and element count only need this row's axes. An override
        // still receives the full array through the ordinary call below.
        if let casa_core::Value::Array(array) = value
            && let Some(op) = ["ndim", "nelements"]
                .into_iter()
                .find(|op| name.eq_ignore_ascii_case(op))
            && !with_registry(|registry| registry.contains_key(op))
        {
            return array::inspect(op, Some(array.shape())).map_err(TaqlError::Table);
        }
        return call_function(name, &[ExprValue::from(value)], ctx);
    }
    if name.eq_ignore_ascii_case("any")
        && let [super::ast::Expr::FunctionCall { name: inner, args }] = args
        && let [operand] = args.as_slice()
    {
        let lower = inner.to_lowercase();
        if let Some(test) = FloatTest::parse(&lower)
            && !with_registry(|reg| reg.contains_key(&lower) || reg.contains_key("any"))
        {
            let value = super::eval::eval_expr(operand, ctx)?;
            return test.any(inner, &value);
        }
    }
    if let [data, flags] = args
        && name.eq_ignore_ascii_case("marray")
    {
        // Transfer the evaluated cell to MARRAY instead of cloning it per row.
        let data = super::eval::eval_expr(data, ctx)?;
        let flags = super::eval::eval_expr(flags, ctx)?;
        if with_registry(|registry| registry.contains_key("marray")) {
            return call_function(name, &[data, flags], ctx);
        }
        return masked_arrays::create(std::borrow::Cow::Owned(data), &flags);
    }
    let values = args
        .iter()
        .map(|arg| super::eval::eval_expr(arg, ctx))
        .collect::<Result<Vec<_>, _>>()?;
    call_function(name, &values, ctx)
}

/// Call a built-in TaQL function by name.
///
/// Function names are matched case-insensitively. The `ctx` parameter
/// provides row context for functions like `rownumber()` and `rowid()`.
///
/// User-defined functions registered via [`register_udf`] take precedence
/// over built-in functions.
pub fn call_function(
    name: &str,
    args: &[ExprValue],
    ctx: &EvalContext<'_>,
) -> Result<ExprValue, TaqlError> {
    // Avoid allocating a lowercase name for every row of an RMS query.
    let lower: &str = if name.eq_ignore_ascii_case("rms") {
        "rms"
    } else {
        &name.to_lowercase()
    };

    // Check UDF registry first (UDFs override built-ins)
    let udf_result = with_registry(|reg| {
        reg.get(lower).map(|entry| match entry {
            UdfEntry::Trait(udf) => udf.call(args, ctx),
            UdfEntry::Fn(f) => f(args, ctx),
        })
    });
    if let Some(result) = udf_result {
        return result;
    }
    call_builtin(lower, name, args, ctx)
}

/// Validate a call's name and arity without reading a source row or calling
/// a user-defined function. Builtins receive null placeholders for the
/// supplied arguments so validation can use their existing dispatch.
///
/// # Errors
/// The builtin is unknown or its number of arguments is invalid.
pub(super) fn validate_function_call(name: &str, arguments: usize) -> Result<(), TaqlError> {
    let lower = name.to_lowercase();
    if with_registry(|reg| reg.contains_key(&lower)) {
        return Ok(());
    }
    let row = casa_core::RecordValue::default();
    let context = EvalContext {
        row: &row,
        row_index: 0,
        style: super::ast::IndexStyle::Glish,
        measures: None,
    };
    match call_builtin(&lower, name, &vec![ExprValue::Null; arguments], &context) {
        Err(error @ (TaqlError::UnknownFunction { .. } | TaqlError::ArgumentCount { .. })) => {
            Err(error)
        }
        _ => Ok(()),
    }
}

pub(crate) fn has_udf(name: &str) -> bool {
    with_registry(|registry| registry.contains_key(&name.to_ascii_lowercase()))
}

pub(crate) mod array;
mod builtin;
pub(crate) mod reductions;

use builtin::*;

/// Check that a function received the expected number of arguments.
fn check_arity(name: &str, args: &[ExprValue], expected: usize) -> Result<(), TaqlError> {
    if args.len() != expected {
        Err(TaqlError::ArgumentCount {
            name: name.to_string(),
            expected: expected.to_string(),
            got: args.len(),
        })
    } else {
        Ok(())
    }
}

/// Numeric classifications shared by TaQL evaluation and selected mask counts.
#[derive(Clone, Copy)]
pub(crate) enum FloatTest {
    Nan,
    Infinite,
    Finite,
}

impl FloatTest {
    pub(crate) fn parse(lower: &str) -> Option<Self> {
        match lower {
            "isnan" => Some(Self::Nan),
            "isinf" => Some(Self::Infinite),
            "isfinite" => Some(Self::Finite),
            _ => None,
        }
    }

    pub(crate) fn real(self, v: f64) -> bool {
        match self {
            Self::Nan => v.is_nan(),
            Self::Infinite => v.is_infinite(),
            Self::Finite => v.is_finite(),
        }
    }

    pub(crate) fn complex(self, re: f64, im: f64) -> bool {
        // casacore BasicSL/Complex.cc uses OR even for isFinite.
        self.real(re) || self.real(im)
    }

    fn classify(self, name: &str, value: &ExprValue) -> Result<bool, TaqlError> {
        match value {
            ExprValue::Int(_) => Ok(matches!(self, Self::Finite)),
            ExprValue::Float(x) => Ok(self.real(*x)),
            ExprValue::Quantity(q) => Ok(self.real(q.value())),
            ExprValue::Complex(c) => Ok(self.complex(c.re, c.im)),
            _ => Err(TaqlError::TypeError {
                message: format!(
                    "{name}() requires a numeric operand, got {}",
                    value.type_name()
                ),
            }),
        }
    }

    fn any(self, name: &str, value: &ExprValue) -> Result<ExprValue, TaqlError> {
        let Some((array, mask)) = value.array_with_mask() else {
            let flag = self.evaluate(name, std::slice::from_ref(value))?;
            return masked_arrays::reduce_bool("any", &flag);
        };
        // Classify every element even after a match. Masked and trailing inputs
        // must raise the same errors as a separately materialized classifier.
        let mut found = false;
        for (index, element) in array.data.iter().enumerate() {
            if !element.is_null() {
                found |= self.classify(name, element)? && !mask.is_some_and(|flags| flags[index]);
            }
        }
        Ok(ExprValue::Bool(found))
    }

    fn evaluate(self, name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
        check_arity(name, args, 1)?;
        let value = &args[0];
        if let Some((array, mask)) = value.array_with_mask() {
            // Write each flag directly, avoiding a fallible ExprValue temporary per sample.
            let mut data = Vec::with_capacity(array.data.len());
            for element in &array.data {
                if element.is_null() {
                    data.push(ExprValue::Null);
                } else {
                    data.push(ExprValue::Bool(self.classify(name, element)?));
                }
            }
            return Ok(ExprValue::from_array_with_mask(
                ArrayValue {
                    shape: array.shape.clone(),
                    data,
                },
                mask.map(<[bool]>::to_vec),
            ));
        }
        match value {
            ExprValue::Null if matches!(self, Self::Finite) => Ok(ExprValue::Bool(false)),
            ExprValue::Null => Ok(ExprValue::Null),
            _ => Ok(ExprValue::Bool(self.classify(name, value)?)),
        }
    }
}

fn map_unary(
    name: &str,
    args: &[ExprValue],
    apply: impl Fn(&ExprValue) -> Result<ExprValue, TaqlError>,
) -> Result<ExprValue, TaqlError> {
    check_arity(name, args, 1)?;
    let element = |value: &ExprValue| {
        if value.is_null() {
            Ok(ExprValue::Null)
        } else {
            apply(value)
        }
    };
    let value = &args[0];
    if let Some((array, mask)) = value.array_with_mask() {
        let data = array.data.iter().map(element).collect::<Result<_, _>>()?;
        return Ok(ExprValue::from_array_with_mask(
            ArrayValue {
                shape: array.shape.clone(),
                data,
            },
            mask.map(<[bool]>::to_vec),
        ));
    }
    element(value)
}

fn angle(value: &ExprValue) -> Result<f64, TaqlError> {
    static RADIANS: LazyLock<Unit> = LazyLock::new(|| Unit::new("rad").expect("radian unit"));
    static SECONDS: LazyLock<Unit> = LazyLock::new(|| Unit::new("s").expect("second unit"));
    match value {
        // Casacore also interprets one day of time as one turn.
        ExprValue::Quantity(q) if q.unit().conformant(&SECONDS) => {
            Ok(q.get_si_value() * (std::f64::consts::TAU / 86_400.0))
        }
        ExprValue::Quantity(q) => q
            .get_value_in(&RADIANS)
            .map_err(|err| TaqlError::TypeError {
                message: err.to_string(),
            }),
        _ => value.to_float(),
    }
}

/// Evaluate a unary function that operates on f64.
fn unary_float(name: &str, args: &[ExprValue], f: fn(f64) -> f64) -> Result<ExprValue, TaqlError> {
    map_unary(name, args, |value| {
        Ok(ExprValue::Float(f(value.to_float()?)))
    })
}

/// Format radians as `HH:MM:SS.sss` (hours/minutes/seconds).
///
/// Normalises to [0, 2pi) then converts to hours.
fn radians_to_hms(rad: f64) -> String {
    let two_pi = 2.0 * std::f64::consts::PI;
    let mut r = rad % two_pi;
    if r < 0.0 {
        r += two_pi;
    }
    let total_hours = r * 12.0 / std::f64::consts::PI;
    let h = total_hours as u32;
    let remainder = (total_hours - h as f64) * 60.0;
    let m = remainder as u32;
    let s = (remainder - m as f64) * 60.0;
    format!("{h:02}:{m:02}:{s:06.3}")
}

/// Format radians as `+DD.MM.SS.sss` (degrees/arcmin/arcsec).
///
/// The sign prefix is always present (`+` or `-`).
fn radians_to_dms(rad: f64) -> String {
    let sign = if rad < 0.0 { '-' } else { '+' };
    let total_deg = rad.abs().to_degrees();
    let d = total_deg as u32;
    let remainder = (total_deg - d as f64) * 60.0;
    let m = remainder as u32;
    let s = (remainder - m as f64) * 60.0;
    format!("{sign}{d:03}.{m:02}.{s:06.3}")
}

// ── Date/Time helpers ──────────────────────────────────────────────────

/// Parse a date/time string to MJD.
///
/// Supported formats:
/// - `YYYY-MM-DD` or `YYYY/MM/DD`
/// - `YYYY-MM-DDThh:mm:ss[.sss]`
/// - `YYYY/MM/DD/hh:mm:ss[.sss]`
fn parse_datetime_to_mjd(s: &str) -> Result<f64, TaqlError> {
    let trimmed = s.trim();
    let (date_raw, mut time_part) = match trimmed.split_once(['T', ' ']) {
        Some((date, time)) => (date, Some(time.trim())),
        None => (trimmed, None),
    };
    let date_fields: Vec<&str> = if date_raw.contains('/') {
        let mut fields: Vec<&str> = date_raw.split('/').collect();
        if fields.len() == 4 && time_part.is_none() {
            time_part = fields.pop();
        }
        fields
    } else if date_raw.contains('-') {
        date_raw.split('-').collect()
    } else {
        return Err(TaqlError::TypeError {
            message: format!("cannot parse date from '{s}'"),
        });
    };
    if date_fields.len() != 3 {
        return Err(TaqlError::TypeError {
            message: format!("cannot parse date from '{s}'"),
        });
    }
    let y: i32 = date_fields[0].parse().map_err(|_| TaqlError::TypeError {
        message: format!("invalid year in '{s}'"),
    })?;
    let m: u32 = date_fields[1].parse().map_err(|_| TaqlError::TypeError {
        message: format!("invalid month in '{s}'"),
    })?;
    let d: u32 = date_fields[2].parse().map_err(|_| TaqlError::TypeError {
        message: format!("invalid day in '{s}'"),
    })?;

    let mjd_date = ymd_to_mjd(y, m, d);

    let frac_day = if let Some(time_str) = time_part {
        let time_fields: Vec<&str> = time_str.split(':').collect();
        if time_fields.is_empty() || time_fields.len() > 3 {
            return Err(TaqlError::TypeError {
                message: format!("invalid time in '{s}'"),
            });
        }
        let h: u32 = time_fields[0].parse().map_err(|_| TaqlError::TypeError {
            message: format!("invalid hour in '{s}'"),
        })?;
        let min: u32 = match time_fields.get(1) {
            Some(field) => field.parse().map_err(|_| TaqlError::TypeError {
                message: format!("invalid minute in '{s}'"),
            })?,
            None => 0,
        };
        let sec: f64 = match time_fields.get(2) {
            Some(field) => {
                let starts_digit = field.bytes().next().is_some_and(|b| b.is_ascii_digit());
                let parsed: f64 = field.parse().map_err(|_| TaqlError::TypeError {
                    message: format!("invalid second in '{s}'"),
                })?;
                if !starts_digit || !parsed.is_finite() {
                    return Err(TaqlError::TypeError {
                        message: format!("invalid second in '{s}'"),
                    });
                }
                parsed
            }
            None => 0.0,
        };
        (f64::from(h) * 3600.0 + f64::from(min) * 60.0 + sec) / 86400.0
    } else {
        0.0
    };
    Ok(mjd_date + frac_day)
}

/// Convert MJD to ISO date string.
fn mjd_to_date_string(mjd: f64) -> String {
    let (y, m, d) = mjd_to_ymd(mjd);
    let frac = mjd.fract().abs();
    let total_sec = frac * 86400.0;
    let h = (total_sec / 3600.0) as u32;
    let min = ((total_sec - h as f64 * 3600.0) / 60.0) as u32;
    let sec = total_sec - h as f64 * 3600.0 - min as f64 * 60.0;
    if h == 0 && min == 0 && sec < 0.001 {
        format!("{y:04}-{m:02}-{d:02}")
    } else {
        format!("{y:04}-{m:02}-{d:02}T{h:02}:{min:02}:{sec:06.3}")
    }
}

/// Convert (year, month, day) to MJD.
///
/// Uses the algorithm from Meeus, "Astronomical Algorithms".
fn ymd_to_mjd(y: i32, m: u32, d: u32) -> f64 {
    let (y, m) = if m <= 2 {
        (y as i64 - 1, m as i64 + 12)
    } else {
        (y as i64, m as i64)
    };
    let a = y / 100;
    let b = 2 - a + a / 4;
    let jd = (365.25 * (y + 4716) as f64).floor()
        + (30.6001 * (m + 1) as f64).floor()
        + d as f64
        + b as f64
        - 1524.5;
    jd - 2_400_000.5
}

/// Convert MJD to (year, month, day).
fn mjd_to_ymd(mjd: f64) -> (i32, u32, u32) {
    let jd = mjd + 2_400_000.5;
    let z = (jd + 0.5).floor() as i64;
    let a = if z < 2_299_161 {
        z
    } else {
        let alpha = ((z as f64 - 1_867_216.25) / 36_524.25).floor() as i64;
        z + 1 + alpha - alpha / 4
    };
    let b = a + 1524;
    let c = ((b as f64 - 122.1) / 365.25).floor() as i64;
    let d = (365.25 * c as f64).floor() as i64;
    let e = ((b - d) as f64 / 30.6001).floor() as i64;

    let day = (b - d - (30.6001 * e as f64).floor() as i64) as u32;
    let month = if e < 14 { e - 1 } else { e - 13 } as u32;
    let year = if month > 2 { c - 4716 } else { c - 4715 } as i32;
    (year, month, day)
}

/// Extract MJD from an ExprValue (DateTime or numeric).
fn extract_mjd(val: &ExprValue) -> Result<f64, TaqlError> {
    match val {
        ExprValue::DateTime(v) => Ok(*v),
        _ => val.to_float(),
    }
}

/// Day of year for a given date.
fn day_of_year(y: i32, m: u32, d: u32) -> u32 {
    let is_leap = (y % 4 == 0 && y % 100 != 0) || y % 400 == 0;
    let days_in_month = [0, 31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];
    let mut doy: u32 = d;
    for i in 1..m {
        doy += days_in_month[i as usize];
    }
    if is_leap && m > 2 {
        doy += 1;
    }
    doy
}

// ── Array helpers ──────────────────────────────────────────────────────

/// Require that an argument is an Array, returning a reference to it.
fn require_array<'a>(
    name: &str,
    val: &'a ExprValue,
) -> Result<&'a super::eval::ArrayValue, TaqlError> {
    val.array_with_mask()
        .map(|(array, _)| array)
        .ok_or_else(|| TaqlError::TypeError {
            message: format!("{}() requires Array, got {}", name, val.type_name()),
        })
}

/// Reduce an array to a single float using a fold operation.
fn array_reduce_float(
    name: &str,
    val: &ExprValue,
    init: f64,
    fold_fn: fn(f64, f64) -> f64,
) -> Result<ExprValue, TaqlError> {
    let arr = require_array(name, val)?;
    if arr.data.is_empty() {
        return Ok(ExprValue::Null);
    }
    let result = arr
        .data
        .iter()
        .map(|v| v.to_float())
        .try_fold(init, |acc, v| v.map(|v| fold_fn(acc, v)))?;
    Ok(ExprValue::Float(result))
}

// ── Astronomy helpers ──────────────────────────────────────────────────

/// Angular distance between two sky positions using the Vincenty formula.
///
/// All arguments in radians. Returns distance in radians.
fn angular_distance(ra1: f64, dec1: f64, ra2: f64, dec2: f64) -> f64 {
    let delta_ra = ra2 - ra1;
    let cos_dec1 = dec1.cos();
    let cos_dec2 = dec2.cos();
    let sin_dec1 = dec1.sin();
    let sin_dec2 = dec2.sin();

    let x = cos_dec2 * delta_ra.sin();
    let y = cos_dec1 * sin_dec2 - sin_dec1 * cos_dec2 * delta_ra.cos();
    let z = sin_dec1 * sin_dec2 + cos_dec1 * cos_dec2 * delta_ra.cos();

    x.hypot(y).atan2(z)
}

/// Angular distance using cross-product formula (more stable for small angles).
fn angular_distance_x(ra1: f64, dec1: f64, ra2: f64, dec2: f64) -> f64 {
    // Convert to Cartesian
    let x1 = dec1.cos() * ra1.cos();
    let y1 = dec1.cos() * ra1.sin();
    let z1 = dec1.sin();
    let x2 = dec2.cos() * ra2.cos();
    let y2 = dec2.cos() * ra2.sin();
    let z2 = dec2.sin();

    // Cross product magnitude
    let cx = y1 * z2 - z1 * y2;
    let cy = z1 * x2 - x1 * z2;
    let cz = x1 * y2 - y1 * x2;
    let cross_mag = (cx * cx + cy * cy + cz * cz).sqrt();

    // Dot product
    let dot = x1 * x2 + y1 * y2 + z1 * z2;

    cross_mag.atan2(dot)
}

/// Extract (ra, dec) pair from a 2-element array ExprValue.
fn extract_ra_dec(val: &ExprValue) -> Result<(f64, f64), TaqlError> {
    match val {
        ExprValue::Array(arr) => {
            if arr.data.len() != 2 {
                return Err(TaqlError::TypeError {
                    message: "expected 2-element array for (ra, dec)".to_string(),
                });
            }
            Ok((arr.data[0].to_float()?, arr.data[1].to_float()?))
        }
        _ => Err(TaqlError::TypeError {
            message: format!("expected Array for (ra, dec), got {}", val.type_name()),
        }),
    }
}

// ── Wave 7: Utility helpers ─────────────────────────────────────────

/// Convert a shell-style glob pattern to a regex string.
///
/// `*` → `.*`, `?` → `.`, all other regex-special chars are escaped.
///
/// C++ reference: `Regex::fromPattern()`.
fn glob_to_regex(pattern: &str) -> String {
    let mut result = String::from("^");
    for ch in pattern.chars() {
        match ch {
            '*' => result.push_str(".*"),
            '?' => result.push('.'),
            '.' | '+' | '(' | ')' | '{' | '}' | '[' | ']' | '|' | '^' | '$' | '\\' => {
                result.push('\\');
                result.push(ch);
            }
            _ => result.push(ch),
        }
    }
    result.push('$');
    result
}

/// Convert a SQL LIKE pattern (`%` and `_`) to a regex string.
///
/// `%` → `.*`, `_` → `.`, other regex chars are escaped.
///
/// C++ reference: `Regex::fromSQLPattern()`.
fn sql_like_to_regex(pattern: &str) -> String {
    let mut result = String::from("^");
    for ch in pattern.chars() {
        match ch {
            '%' => result.push_str(".*"),
            '_' => result.push('.'),
            '.' | '+' | '*' | '?' | '(' | ')' | '{' | '}' | '[' | ']' | '|' | '^' | '$' | '\\' => {
                result.push('\\');
                result.push(ch);
            }
            _ => result.push(ch),
        }
    }
    result.push('$');
    result
}

#[cfg(test)]
mod tests;
