// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

pub(super) fn shape(name: &str, args: &[ExprValue], lower: &str) -> Result<ExprValue, TaqlError> {
    check_arity(name, args, 1)?;
    if args[0].is_null() {
        return Ok(ExprValue::Null);
    }
    let shape = args[0]
        .array_with_mask()
        .map(|(array, _)| array.shape.as_slice());
    array::inspect(lower, shape).map_err(TaqlError::Table)
}

pub(super) fn iif(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    check_arity(name, args, 3)?;
    array::conditional(&args[0], &args[1], &args[2])
}

pub(super) fn isnull(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    check_arity(name, args, 1)?;
    Ok(ExprValue::Bool(args[0].is_null()))
}

pub(super) fn isdefined(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    check_arity(name, args, 1)?;
    Ok(ExprValue::Bool(!args[0].is_null()))
}

pub(super) fn rearrange(
    name: &str,
    args: &[ExprValue],
    lower: &str,
) -> Result<ExprValue, TaqlError> {
    check_arity(name, args, 1)?;
    array::rearrange(lower, &args[0])
}

pub(super) fn inspect_mask(
    name: &str,
    args: &[ExprValue],
    lower: &str,
) -> Result<ExprValue, TaqlError> {
    check_arity(name, args, 1)?;
    masked_arrays::inspect(lower, &args[0])
}

pub(super) fn marray(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    check_arity(name, args, 2)?;
    masked_arrays::create(std::borrow::Cow::Borrowed(&args[0]), &args[1])
}

pub(super) fn replace(name: &str, args: &[ExprValue], lower: &str) -> Result<ExprValue, TaqlError> {
    check_arity(name, args, 2)?;
    masked_arrays::replace(lower, &args[0], &args[1])
}
