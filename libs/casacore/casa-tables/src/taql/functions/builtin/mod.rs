// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

mod angles;
mod arrays;
mod dates;
mod numeric;
mod row;
mod stats;
mod strings;

pub(super) fn call_builtin(
    lower: &str,
    name: &str,
    args: &[ExprValue],
    ctx: &EvalContext<'_>,
) -> Result<ExprValue, TaqlError> {
    if lower == "rms" {
        return stats::rms(name, args);
    }
    if let Some(test) = FloatTest::parse(lower) {
        return test.evaluate(name, args);
    }
    if let Some(reduction) = reductions::Reduction::parse(lower) {
        return reduction.evaluate(name, args, ctx.style);
    }
    match lower {
        "mscal.help" | "derivedmscal.help" => super::super::mscal_help::help(name, args),
        "pi" => numeric::pi(name, args),
        "e" => numeric::euler(name, args),
        "c" => numeric::light_speed(name, args),

        "sin" => map_unary(name, args, |arg| Ok(ExprValue::Float(angle(arg)?.sin()))),
        "cos" => map_unary(name, args, |arg| Ok(ExprValue::Float(angle(arg)?.cos()))),
        "tan" => map_unary(name, args, |arg| Ok(ExprValue::Float(angle(arg)?.tan()))),
        "asin" => unary_float(name, args, f64::asin),
        "acos" => unary_float(name, args, f64::acos),
        "atan" => unary_float(name, args, f64::atan),
        "atan2" => numeric::atan2(name, args),

        "exp" => unary_float(name, args, f64::exp),
        "log" | "ln" => unary_float(name, args, f64::ln),
        "log10" => unary_float(name, args, f64::log10),
        "sqrt" => numeric::sqrt(name, args),
        "pow" => numeric::pow(name, args),

        "abs" => numeric::abs(name, args),
        "sign" => numeric::sign(name, args),
        "floor" => unary_float(name, args, f64::floor),
        "ceil" => unary_float(name, args, f64::ceil),
        "round" => unary_float(name, args, f64::round),
        "fmod" => numeric::fmod(name, args),

        "min" | "max" => numeric::extreme(name, args, lower == "min"),

        "int" | "integer" => numeric::integer(name, args),
        "real" | "float" | "double" => numeric::real(name, args),
        "imag" => numeric::imag(name, args),
        "string" | "str" => numeric::as_string(name, args),

        "upper" | "upcase" => strings::upper(name, args),
        "lower" | "downcase" => strings::lower(name, args),
        "trim" => strings::trim(name, args),
        "ltrim" => strings::ltrim(name, args),
        "rtrim" => strings::rtrim(name, args),
        "length" | "strlen" | "len" => strings::length(name, args),
        "substr" | "substring" => strings::substr(name, args),
        "replace" => strings::replace(name, args),

        "shape" | "ndim" | "nelements" | "count" => arrays::shape(name, args, lower),

        "iif" => arrays::iif(name, args),

        "complex" => numeric::as_complex(name, args),

        "sinh" => unary_float(name, args, f64::sinh),
        "cosh" => unary_float(name, args, f64::cosh),
        "tanh" => unary_float(name, args, f64::tanh),

        "conj" => numeric::conj(name, args),
        "norm" => numeric::norm(name, args),
        "arg" | "phase" => numeric::arg(name, args),

        "square" | "sqr" => numeric::square(name, args),
        "cube" => numeric::cube(name, args),

        "bool" | "boolean" => numeric::boolean(name, args),

        "near" => numeric::near(name, args),
        "nearabs" => numeric::nearabs(name, args),

        "isnull" => arrays::isnull(name, args),
        "isdefined" => arrays::isdefined(name, args),

        "capitalize" => strings::capitalize(name, args),
        "sreverse" | "reversestring" => strings::sreverse(name, args),

        "rand" => row::rand(name, args, ctx),
        "rownumber" | "rownr" => row::rownumber(name, args, ctx),
        "rowid" => row::rowid(name, args, ctx),

        "hms" => angles::hms(name, args),
        "dms" => angles::dms(name, args),
        "hdms" => angles::hdms(name, args),

        "iscolumn" => row::iscolumn(name, args, ctx),
        "iskeyword" => row::iskeyword(name, args),

        "datetime" => dates::datetime(name, args),
        "mjdtodate" | "mjd2date" => dates::mjdtodate(name, args),
        "mjd" => dates::mjd(name, args),
        "date" => dates::date(name, args),
        "time" => dates::time(name, args),
        "year" => dates::year(name, args),
        "month" => dates::month(name, args),
        "day" => dates::day(name, args),
        "cmonth" => dates::cmonth(name, args),
        "weekday" | "dow" => dates::weekday(name, args),
        "cdow" => dates::cdow(name, args),
        "week" => dates::week(name, args),
        "ctod" => dates::ctod(name, args),
        "cdate" => dates::cdate(name, args),
        "ctime" => dates::ctime(name, args),

        "sum" => stats::sum(name, args),
        "product" => stats::product(name, args),
        "sumsqr" | "sumsquare" => stats::sumsqr(name, args),
        "mean" | "avg" => stats::mean(name, args),
        "variance" | "samplevariance" | "stddev" | "samplestddev" => {
            stats::dispersion(name, args, lower)
        }
        "avdev" => stats::avdev(name, args),
        "median" => stats::median(name, args),
        "fractile" => stats::fractile(name, args),

        "any" | "all" | "ntrue" | "nfalse" => stats::boolean_reduction(name, args, lower),

        "amin" => stats::amin(name, args),
        "amax" => stats::amax(name, args),

        "array" => array::construct(name, args),
        "transpose" | "areverse" | "diagonal" | "flatten" | "arrayflatten" => {
            arrays::rearrange(name, args, lower)
        }
        "nullarray" => array::null_array(name, args),
        "resize" => array::resize(name, args),
        "arraydata" | "getarrdata" | "arraymask" | "getarrmask" | "negatemask" => {
            arrays::inspect_mask(name, args, lower)
        }
        "marray" => arrays::marray(name, args),
        "replacemasked" | "replaceunmasked" => arrays::replace(name, args, lower),

        "angdist" => angles::angdist(name, args),
        "angdistx" => angles::angdistx(name, args),
        "normangle" => angles::normangle(name, args),
        "cones" | "anycone" => angles::cones(name, args),
        "findcone" => angles::findcone(name, args),

        "pattern" => strings::pattern(name, args),
        "sqlpattern" => strings::sqlpattern(name, args),

        _ if lower.starts_with("meas.") => {
            super::super::meas_udf::call_meas_function_with_provider(lower, args, ctx.measures)
        }

        _ => Err(TaqlError::UnknownFunction {
            name: name.to_string(),
        }),
    }
}
