// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

pub(super) fn datetime(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    // datetime(string) — parse ISO date string to MJD
    check_arity(name, args, 1)?;
    if args[0].is_null() {
        return Ok(ExprValue::Null);
    }
    match &args[0] {
        ExprValue::String(s) => Ok(ExprValue::DateTime(parse_datetime_to_mjd(s)?)),
        _ => Err(TaqlError::TypeError {
            message: "datetime() requires String argument".to_string(),
        }),
    }
}

pub(super) fn mjdtodate(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    // Convert MJD to ISO date string
    check_arity(name, args, 1)?;
    if args[0].is_null() {
        return Ok(ExprValue::Null);
    }
    let mjd = extract_mjd(&args[0])?;
    Ok(ExprValue::String(mjd_to_date_string(mjd)))
}

pub(super) fn mjd(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    // Extract MJD as float
    check_arity(name, args, 1)?;
    if args[0].is_null() {
        return Ok(ExprValue::Null);
    }
    match &args[0] {
        ExprValue::DateTime(v) => Ok(ExprValue::Float(*v)),
        _ => Ok(ExprValue::Float(args[0].to_float()?)),
    }
}

pub(super) fn date(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    // Extract date part (truncate to integer MJD)
    check_arity(name, args, 1)?;
    if args[0].is_null() {
        return Ok(ExprValue::Null);
    }
    let mjd = extract_mjd(&args[0])?;
    Ok(ExprValue::DateTime(mjd.floor()))
}

pub(super) fn time(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    // Extract time-of-day as fractional day
    check_arity(name, args, 1)?;
    if args[0].is_null() {
        return Ok(ExprValue::Null);
    }
    let mjd = extract_mjd(&args[0])?;
    Ok(ExprValue::Float(mjd.fract()))
}

pub(super) fn year(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    check_arity(name, args, 1)?;
    if args[0].is_null() {
        return Ok(ExprValue::Null);
    }
    let mjd = extract_mjd(&args[0])?;
    let (y, _, _) = mjd_to_ymd(mjd);
    Ok(ExprValue::Int(y as i64))
}

pub(super) fn month(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    check_arity(name, args, 1)?;
    if args[0].is_null() {
        return Ok(ExprValue::Null);
    }
    let mjd = extract_mjd(&args[0])?;
    let (_, m, _) = mjd_to_ymd(mjd);
    Ok(ExprValue::Int(m as i64))
}

pub(super) fn day(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    check_arity(name, args, 1)?;
    if args[0].is_null() {
        return Ok(ExprValue::Null);
    }
    let mjd = extract_mjd(&args[0])?;
    let (_, _, d) = mjd_to_ymd(mjd);
    Ok(ExprValue::Int(d as i64))
}

pub(super) fn cmonth(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    // Month name (Jan, Feb, ...)
    check_arity(name, args, 1)?;
    if args[0].is_null() {
        return Ok(ExprValue::Null);
    }
    let mjd = extract_mjd(&args[0])?;
    let (_, m, _) = mjd_to_ymd(mjd);
    let names = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ];
    Ok(ExprValue::String(
        names.get(m as usize - 1).unwrap_or(&"???").to_string(),
    ))
}

pub(super) fn weekday(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    // Day of week: 0=Monday ... 6=Sunday (C++ casacore convention)
    check_arity(name, args, 1)?;
    if args[0].is_null() {
        return Ok(ExprValue::Null);
    }
    let mjd = extract_mjd(&args[0])?;
    // MJD 0 = 17 Nov 1858 (Wednesday=2)
    let dow = ((mjd.floor() as i64 + 2) % 7 + 7) % 7;
    Ok(ExprValue::Int(dow))
}

pub(super) fn cdow(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    // Day-of-week name
    check_arity(name, args, 1)?;
    if args[0].is_null() {
        return Ok(ExprValue::Null);
    }
    let mjd = extract_mjd(&args[0])?;
    let dow = ((mjd.floor() as i64 + 2) % 7 + 7) % 7;
    let names = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"];
    Ok(ExprValue::String(names[dow as usize % 7].to_string()))
}

pub(super) fn week(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    // ISO week number (1-53)
    check_arity(name, args, 1)?;
    if args[0].is_null() {
        return Ok(ExprValue::Null);
    }
    let mjd = extract_mjd(&args[0])?;
    let (y, m, d) = mjd_to_ymd(mjd);
    let day_of_year = day_of_year(y, m, d);
    let week = day_of_year.div_ceil(7);
    Ok(ExprValue::Int(week.max(1) as i64))
}

pub(super) fn ctod(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    // String to DateTime
    check_arity(name, args, 1)?;
    if args[0].is_null() {
        return Ok(ExprValue::Null);
    }
    match &args[0] {
        ExprValue::String(s) => Ok(ExprValue::DateTime(parse_datetime_to_mjd(s)?)),
        _ => Err(TaqlError::TypeError {
            message: "ctod() requires String argument".to_string(),
        }),
    }
}

pub(super) fn cdate(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    // DateTime to date string (YYYY/MM/DD)
    check_arity(name, args, 1)?;
    if args[0].is_null() {
        return Ok(ExprValue::Null);
    }
    let mjd = extract_mjd(&args[0])?;
    let (y, m, d) = mjd_to_ymd(mjd);
    Ok(ExprValue::String(format!("{y:04}/{m:02}/{d:02}")))
}

pub(super) fn ctime(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    // DateTime to time string (HH:MM:SS.sss)
    check_arity(name, args, 1)?;
    if args[0].is_null() {
        return Ok(ExprValue::Null);
    }
    let mjd = extract_mjd(&args[0])?;
    let frac = mjd.fract().abs();
    let total_sec = frac * 86400.0;
    let h = (total_sec / 3600.0) as u32;
    let m = ((total_sec - h as f64 * 3600.0) / 60.0) as u32;
    let s = total_sec - h as f64 * 3600.0 - m as f64 * 60.0;
    Ok(ExprValue::String(format!("{h:02}:{m:02}:{s:06.3}")))
}
