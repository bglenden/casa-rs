// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

pub(super) fn rand(
    name: &str,
    args: &[ExprValue],
    ctx: &EvalContext<'_>,
) -> Result<ExprValue, TaqlError> {
    check_arity(name, args, 0)?;
    // Simple pseudo-random using a combination of ctx info.
    // For proper randomness, a real RNG would be needed.
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};
    let mut hasher = DefaultHasher::new();
    ctx.row_index.hash(&mut hasher);
    // Mix in a changing seed from address of ctx.
    (ctx as *const EvalContext<'_> as usize).hash(&mut hasher);
    let h = hasher.finish();
    Ok(ExprValue::Float((h as f64) / (u64::MAX as f64)))
}

pub(super) fn rownumber(
    name: &str,
    args: &[ExprValue],
    ctx: &EvalContext<'_>,
) -> Result<ExprValue, TaqlError> {
    check_arity(name, args, 0)?;
    let n = if ctx.style.is_one_based() {
        ctx.row_index + 1
    } else {
        ctx.row_index
    };
    Ok(ExprValue::Int(n as i64))
}

pub(super) fn rowid(
    name: &str,
    args: &[ExprValue],
    ctx: &EvalContext<'_>,
) -> Result<ExprValue, TaqlError> {
    check_arity(name, args, 0)?;
    Ok(ExprValue::Int(ctx.row_index as i64))
}

pub(super) fn iscolumn(
    name: &str,
    args: &[ExprValue],
    ctx: &EvalContext<'_>,
) -> Result<ExprValue, TaqlError> {
    // Test if a column exists — check if the name is in the row.
    check_arity(name, args, 1)?;
    match &args[0] {
        ExprValue::String(col_name) => Ok(ExprValue::Bool(ctx.row.get(col_name).is_some())),
        _ => Ok(ExprValue::Bool(false)),
    }
}

pub(super) fn iskeyword(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    // Test if a keyword exists — for now, always false (no keyword context).
    check_arity(name, args, 1)?;
    Ok(ExprValue::Bool(false))
}
