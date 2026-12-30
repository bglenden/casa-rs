// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

pub(super) fn hms(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    // Format radians as HH:MM:SS.sss
    check_arity(name, args, 1)?;
    if args[0].is_null() {
        return Ok(ExprValue::Null);
    }
    let rad = args[0].to_float()?;
    Ok(ExprValue::String(radians_to_hms(rad)))
}

pub(super) fn dms(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    // Format radians as DD.MM.SS.sss
    check_arity(name, args, 1)?;
    if args[0].is_null() {
        return Ok(ExprValue::Null);
    }
    let rad = args[0].to_float()?;
    Ok(ExprValue::String(radians_to_dms(rad)))
}

pub(super) fn hdms(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    // Format (ra, dec) pair
    check_arity(name, args, 2)?;
    if args[0].is_null() || args[1].is_null() {
        return Ok(ExprValue::Null);
    }
    let ra = args[0].to_float()?;
    let dec = args[1].to_float()?;
    Ok(ExprValue::String(format!(
        "{}/{}",
        radians_to_hms(ra),
        radians_to_dms(dec)
    )))
}

pub(super) fn angdist(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    // Angular distance between two (ra,dec) pairs (radians)
    // angdist([ra1,dec1], [ra2,dec2]) or angdist(ra1,dec1,ra2,dec2)
    if args.len() == 4 {
        let ra1 = args[0].to_float()?;
        let dec1 = args[1].to_float()?;
        let ra2 = args[2].to_float()?;
        let dec2 = args[3].to_float()?;
        Ok(ExprValue::Float(angular_distance(ra1, dec1, ra2, dec2)))
    } else if args.len() == 2 {
        let (ra1, dec1) = extract_ra_dec(&args[0])?;
        let (ra2, dec2) = extract_ra_dec(&args[1])?;
        Ok(ExprValue::Float(angular_distance(ra1, dec1, ra2, dec2)))
    } else {
        Err(TaqlError::ArgumentCount {
            name: name.to_string(),
            expected: "2 or 4".to_string(),
            got: args.len(),
        })
    }
}

pub(super) fn angdistx(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    // Same as angdist but uses cross-product formula (more stable for small angles)
    if args.len() == 4 {
        let ra1 = args[0].to_float()?;
        let dec1 = args[1].to_float()?;
        let ra2 = args[2].to_float()?;
        let dec2 = args[3].to_float()?;
        Ok(ExprValue::Float(angular_distance_x(ra1, dec1, ra2, dec2)))
    } else if args.len() == 2 {
        let (ra1, dec1) = extract_ra_dec(&args[0])?;
        let (ra2, dec2) = extract_ra_dec(&args[1])?;
        Ok(ExprValue::Float(angular_distance_x(ra1, dec1, ra2, dec2)))
    } else {
        Err(TaqlError::ArgumentCount {
            name: name.to_string(),
            expected: "2 or 4".to_string(),
            got: args.len(),
        })
    }
}

pub(super) fn normangle(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    // Like casacore, keep the sign of an exact half-turn after reduction.
    check_arity(name, args, 1)?;
    if args[0].is_null() {
        return Ok(ExprValue::Null);
    }
    let rad = args[0].to_float()?;
    let pi = std::f64::consts::PI;
    let mut norm = rad % (2.0 * pi);
    if norm > pi {
        norm -= 2.0 * pi;
    } else if norm < -pi {
        norm += 2.0 * pi;
    }
    Ok(ExprValue::Float(norm))
}

pub(super) fn cones(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    // cones(ra, dec, ra_list, dec_list, radius) — test if point is in any cone
    // Simplified: anycone(ra, dec, cone_ra, cone_dec, radius) for single cone
    if args.len() == 5 {
        let ra = args[0].to_float()?;
        let dec = args[1].to_float()?;
        let cone_ra = args[2].to_float()?;
        let cone_dec = args[3].to_float()?;
        let radius = args[4].to_float()?;
        let dist = angular_distance(ra, dec, cone_ra, cone_dec);
        Ok(ExprValue::Bool(dist <= radius))
    } else {
        Err(TaqlError::ArgumentCount {
            name: name.to_string(),
            expected: "5".to_string(),
            got: args.len(),
        })
    }
}

pub(super) fn findcone(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    // findcone(ra, dec, cone_ra, cone_dec, radius) — returns index of matching cone
    if args.len() == 5 {
        let ra = args[0].to_float()?;
        let dec = args[1].to_float()?;
        let cone_ra = args[2].to_float()?;
        let cone_dec = args[3].to_float()?;
        let radius = args[4].to_float()?;
        let dist = angular_distance(ra, dec, cone_ra, cone_dec);
        if dist <= radius {
            Ok(ExprValue::Int(0)) // single cone: index 0
        } else {
            Ok(ExprValue::Int(-1)) // no match
        }
    } else {
        Err(TaqlError::ArgumentCount {
            name: name.to_string(),
            expected: "5".to_string(),
            got: args.len(),
        })
    }
}
