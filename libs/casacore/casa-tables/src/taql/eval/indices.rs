// SPDX-License-Identifier: LGPL-3.0-or-later
//! Resolve a slice once per dimension, independently of the number of cells.
use super::{EvalContext, Expr, ExprValue, IndexElement, IndexStyle, TaqlError, eval_expr};

pub(super) struct Axis {
    first: usize,
    step: i64,
    pub(super) len: usize,
}

impl Axis {
    pub(super) fn position(&self, index: usize) -> usize {
        let offset = index * self.step.unsigned_abs() as usize;
        if self.step < 0 {
            self.first - offset
        } else {
            self.first + offset
        }
    }
}

fn invalid(message: impl Into<String>) -> TaqlError {
    TaqlError::TypeError {
        message: message.into(),
    }
}

fn relative(idx: i64, len: i64, style: IndexStyle) -> i64 {
    let shifted = idx - i64::from(idx >= 0 && style.is_one_based());
    if shifted < 0 { len + shifted } else { shifted }
}

/// Count the terms in the clipped progression. Widen before computing
/// distances so even a stride of i64::MIN never needs wrapping arithmetic.
fn slice(
    start: Option<i64>,
    end: Option<i64>,
    step: i64,
    len: i64,
    style: IndexStyle,
) -> Result<Axis, TaqlError> {
    if step == 0 {
        return Err(invalid("slice step cannot be zero"));
    }
    if len == 0 {
        return Ok(Axis {
            first: 0,
            step,
            len: 0,
        });
    }
    let index = |v| relative(v, len, style);
    let forward = step > 0;
    let first = start.map_or(if forward { 0 } else { len - 1 }, index);
    let stride = i128::from(step).abs();
    let (first, distance) = if style.is_end_inclusive() {
        let last = end.map_or(if forward { len - 1 } else { 0 }, index);
        if style == IndexStyle::Glish
            && (!forward || !(0..len).contains(&first) || !(first..len).contains(&last))
        {
            return Err(invalid(format!(
                "Slicer error: invalid bounds or stride for axis of length {len}"
            )));
        }
        let mut first = i128::from(first);
        let outside = if forward {
            -first
        } else {
            first - i128::from(len - 1)
        };
        if outside > 0 {
            first += ((outside + stride - 1) / stride) * i128::from(step);
        }
        let span = if forward {
            i128::from(last.min(len - 1)) - first
        } else {
            first - i128::from(last.max(0))
        };
        (first, span + 1)
    } else if forward {
        let first = first.clamp(0, len);
        let stop = end.map_or(len, index).clamp(0, len);
        (i128::from(first), i128::from(stop - first))
    } else {
        let first = first.clamp(-1, len - 1);
        let stop = end.map_or(-1, index).clamp(-1, len - 1);
        (i128::from(first), i128::from(first - stop))
    };
    let count = (distance.max(0) + stride - 1) / stride;
    Ok(Axis {
        first: if count == 0 { 0 } else { first as usize },
        step,
        len: count as usize,
    })
}

/// Resolve one subscript with the same base and negative indexing for
/// numerical cells and shape vectors.
pub(crate) fn single_index(idx: i64, len: i64, style: IndexStyle) -> Result<usize, TaqlError> {
    let first = relative(idx, len, style);
    if !(0..len).contains(&first) {
        return Err(invalid(format!(
            "array index {idx} out of bounds (length {len})"
        )));
    }
    Ok(first as usize)
}

// Read one typed sample for DATA[i,j]. The builtin complex phase can
// commute with this index, so PHASE(DATA)[i,j] needs the same sample.
// Do not infer the type of dynamic indices from their runtime values.
pub(super) fn column_sample(
    operand: &Expr,
    indices: &[IndexElement],
    ctx: &EvalContext<'_>,
) -> Result<Option<ExprValue>, TaqlError> {
    use casa_core::{ArrayValue, Value};

    let (column, phase) = match operand {
        Expr::ColumnRef(column) => (column, None),
        Expr::FunctionCall { name, args }
            if (name.eq_ignore_ascii_case("arg") || name.eq_ignore_ascii_case("phase"))
                && let [Expr::ColumnRef(column)] = args.as_slice() =>
        {
            (column, Some(name))
        }
        _ => return Ok(None),
    };
    if !indices.iter().all(|index| {
        matches!(index, IndexElement::Single(expr) if super::integer_literal(expr).is_some())
    }) {
        return Ok(None);
    }
    let Value::Array(array) = super::column_value(column, ctx)? else {
        return Ok(None);
    };
    if indices.len() != array.ndim() {
        return Ok(None);
    }
    if let Some(name) = phase
        && (!matches!(array, ArrayValue::Complex32(_) | ArrayValue::Complex64(_))
            || crate::taql::functions::has_udf(name))
    {
        return Ok(None);
    }
    let (axes, _) = plan(array.shape(), indices, ctx)?;
    let index: Vec<_> = axes.iter().map(|axis| axis.first).collect();
    let sample = super::array_value_to_expr(array, Some(&index));
    Ok(Some(match sample {
        ExprValue::Complex(c) if phase.is_some() => ExprValue::Float(c.arg()),
        value => value,
    }))
}

pub(super) fn plan(
    shape: &[usize],
    indices: &[IndexElement],
    ctx: &EvalContext<'_>,
) -> Result<(Vec<Axis>, Vec<usize>), TaqlError> {
    plan_with(shape, indices, ctx.style, |expr| {
        eval_expr(expr, ctx)?.to_int()
    })
}

fn plan_with(
    shape: &[usize],
    indices: &[IndexElement],
    style: IndexStyle,
    integer: impl Fn(&crate::taql::ast::Expr) -> Result<i64, TaqlError> + Copy,
) -> Result<(Vec<Axis>, Vec<usize>), TaqlError> {
    if indices.len() > shape.len() {
        return Err(invalid(format!(
            "#indices mismatches array dimensionality ({} for {}-dimensional array)",
            indices.len(),
            shape.len()
        )));
    }
    let mut axes = Vec::with_capacity(shape.len());
    let mut output = Vec::with_capacity(shape.len());
    for (dim, &size) in shape.iter().enumerate() {
        let len = i64::try_from(size).map_err(|_| invalid("array dimension exceeds i64"))?;
        let pos = if style.is_fortran_order() {
            dim
        } else {
            shape.len() - 1 - dim
        };
        let axis = match indices.get(pos) {
            Some(IndexElement::Single(expr)) => {
                axes.push(Axis {
                    first: single_index(integer(expr)?, len, style)?,
                    step: 1,
                    len: 1,
                });
                continue;
            }
            Some(IndexElement::Slice { start, end, step }) => slice(
                start.as_ref().map(integer).transpose()?,
                end.as_ref().map(integer).transpose()?,
                step.as_ref().map(integer).transpose()?.unwrap_or(1),
                len,
                style,
            )?,
            None => Axis {
                first: 0,
                step: 1,
                len: size,
            },
        };
        output.push(axis.len);
        axes.push(axis);
    }
    Ok((axes, output))
}

pub(crate) fn slice_shape(
    shape: &[usize],
    indices: &[IndexElement],
    ctx: &EvalContext<'_>,
    bound: impl Fn(&crate::taql::ast::Expr) -> Option<i64> + Copy,
) -> Option<Vec<usize>> {
    plan_with(shape, indices, ctx.style, |expr| match bound(expr) {
        Some(value) => Ok(value),
        None => eval_expr(expr, ctx)?.to_int(),
    })
    .ok()
    .map(|(_, output)| output)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slice_counts_do_not_expand_the_axis_or_step_past_integer_limits() {
        let wide = slice(None, None, 3, i32::MAX.into(), IndexStyle::Glish).unwrap();
        assert_eq!(wide.len, 715_827_883);
        assert_eq!(wide.position(wide.len - 1), 2_147_483_646);
        for (step, expected) in [(i64::MAX, 1), (i64::MIN, 6)] {
            let axis = slice(Some(expected), None, step, 7, IndexStyle::Python).unwrap();
            assert_eq!(axis.len, 1);
            assert_eq!(axis.position(0), expected as usize);
        }
        let reverse = slice(None, None, -2, 6, IndexStyle::Python).unwrap();
        assert_eq!(reverse.len, 3);
        assert_eq!(reverse.position(2), 1);
    }
}
