// SPDX-License-Identifier: LGPL-3.0-or-later
//! Single-axis TaQL reductions and their metadata-only shape rules.

use super::{ExprValue, TaqlError, array, check_arity, require_array};
use crate::taql::{ast::IndexStyle, eval::ArrayValue};

#[derive(Debug, Clone, Copy)]
enum Op {
    Min,
    Max,
    Sum,
    Mean,
    Median,
    Rms,
    Variance,
    StdDev,
    Any,
    All,
}

/// Compute a single aggregate value from a window of floats.
fn window_aggregate(vals: &mut [f64], op: Op) -> f64 {
    let n = vals.len() as f64;
    match op {
        Op::Min => vals.iter().copied().fold(f64::INFINITY, f64::min),
        Op::Max => vals.iter().copied().fold(f64::NEG_INFINITY, f64::max),
        Op::Sum => vals.iter().sum(),
        Op::Mean => vals.iter().sum::<f64>() / n,
        Op::Median => {
            let middle = (vals.len() - 1) / 2;
            *vals.select_nth_unstable_by(middle, f64::total_cmp).1
        }
        Op::Rms => (vals.iter().map(|v| v * v).sum::<f64>() / n).sqrt(),
        Op::Variance => {
            let mean = vals.iter().sum::<f64>() / n;
            vals.iter().map(|v| (v - mean).powi(2)).sum::<f64>() / n
        }
        Op::StdDev => {
            let mean = vals.iter().sum::<f64>() / n;
            (vals.iter().map(|v| (v - mean).powi(2)).sum::<f64>() / n).sqrt()
        }
        Op::Any => {
            if vals.iter().any(|v| *v != 0.0) {
                1.0
            } else {
                0.0
            }
        }
        Op::All => {
            if vals.iter().all(|v| *v != 0.0) {
                1.0
            } else {
                0.0
            }
        }
    }
}

/// Returns true if the result type should be Bool for this op.
fn is_bool_op(op: Op) -> bool {
    matches!(op, Op::Any | Op::All)
}

/// Resolve a single collapse axis like TableExprFuncNodeArray::getAxes.
/// Axes above the rank are ignored. Even a full collapse returns a vector.
fn reduction_axis(
    shape: &mut Vec<usize>,
    requested: i64,
    style: IndexStyle,
) -> Result<Option<usize>, TaqlError> {
    let origin = i64::from(style.is_one_based());
    if requested < origin {
        return Err(TaqlError::TypeError {
            message: format!("reduction axis {requested} is below the index origin {origin}"),
        });
    }
    let axis = (requested - origin) as usize;
    if axis >= shape.len() {
        return Ok(None);
    }
    let axis = if style.is_fortran_order() {
        axis
    } else {
        shape.len() - 1 - axis
    };
    let extent = shape.remove(axis);
    if shape.is_empty() {
        shape.push(1);
    }
    if extent == 0 && !shape.contains(&0) {
        return Err(TaqlError::TypeError {
            message: "cannot reduce a zero-length axis into nonempty output (#9)".into(),
        });
    }
    Ok(Some(axis))
}

#[derive(Clone, Copy)]
enum Kind {
    Partial,
    Running,
    Boxed,
}

#[derive(Clone, Copy)]
pub(crate) struct Reduction {
    kind: Kind,
    op: Op,
}

impl Reduction {
    pub(crate) fn parse(lower: &str) -> Option<Self> {
        let (kind, operation) = if let Some(op) = lower.strip_prefix("running") {
            (Kind::Running, op)
        } else if let Some(op) = lower.strip_prefix("boxed") {
            (Kind::Boxed, op)
        } else {
            (Kind::Partial, lower.strip_suffix('s')?)
        };
        let op = match operation {
            "sum" => Op::Sum,
            "mean" => Op::Mean,
            "min" => Op::Min,
            "max" => Op::Max,
            "median" => Op::Median,
            "variance" => Op::Variance,
            "stddev" => Op::StdDev,
            "rms" => Op::Rms,
            "any" => Op::Any,
            "all" => Op::All,
            _ => return None,
        };
        Some(Self { kind, op })
    }

    // ArrayPartMath::fillBoxedShape and fillSlidingShape extend a single
    // supplied width with unit boxes or zero radii on the remaining axes.
    fn layout(
        self,
        shape: &mut Vec<usize>,
        arg: i64,
        style: IndexStyle,
    ) -> Result<Layout, TaqlError> {
        match self.kind {
            Kind::Partial => reduction_axis(shape, arg, style).map(Layout::Partial),
            Kind::Running => {
                usize::try_from(arg)
                    .map(Layout::Running)
                    .map_err(|_| TaqlError::TypeError {
                        message: "running half-width must be nonnegative".into(),
                    })
            }
            Kind::Boxed => {
                let extent = shape.first().copied().unwrap_or(0);
                let width = if arg <= 0 {
                    extent
                } else {
                    usize::try_from(arg).unwrap_or(extent).min(extent)
                }
                .max(1);
                if let Some(first) = shape.first_mut() {
                    *first = extent.div_ceil(width);
                }
                Ok(Layout::Boxed(width))
            }
        }
    }

    pub(crate) fn reshape(
        self,
        shape: &mut Vec<usize>,
        arg: i64,
        style: IndexStyle,
    ) -> Result<(), TaqlError> {
        self.layout(shape, arg, style).map(|_| ())
    }

    pub(super) fn evaluate(
        self,
        name: &str,
        args: &[ExprValue],
        style: IndexStyle,
    ) -> Result<ExprValue, TaqlError> {
        let op = self.op;
        check_arity(name, args, 2)?;
        let arr = require_array(name, &args[0])?;
        let mask = args[0].array_with_mask().and_then(|(_, mask)| mask);
        if array::element_count(&arr.shape).ok() != Some(arr.data.len())
            || mask.is_some_and(|m| m.len() != arr.data.len())
        {
            return Err(TaqlError::TypeError {
                message: format!("{name}(): invalid input shape or mask length"),
            });
        }
        let mut shape = arr.shape.clone();

        let layout = self.layout(&mut shape, args[1].to_int()?, style)?;
        let count =
            array::element_count(&shape).map_err(|message| TaqlError::TypeError { message })?;
        let mut data = Vec::with_capacity(count);
        let mut out_mask = mask.map(|_| Vec::with_capacity(count));
        let mut window = Vec::new();
        let integers = matches!(op, Op::Sum | Op::Min | Op::Max)
            && arr.data.iter().all(|v| matches!(v, ExprValue::Int(_)));
        layout.visit(&arr.shape, arr.data.len(), |range, stride| {
            let indices = range
                .step_by(stride)
                .filter(|&i| !mask.is_some_and(|m| m[i]));
            let (value, empty) = if integers {
                let result = indices
                    .map(|i| match arr.data[i] {
                        ExprValue::Int(n) => n,
                        _ => unreachable!(),
                    })
                    .reduce(|a, b| match op {
                        Op::Sum => a.wrapping_add(b),
                        Op::Min => a.min(b),
                        _ => a.max(b),
                    });
                (ExprValue::Int(result.unwrap_or_default()), result.is_none())
            } else {
                window.clear();
                for i in indices {
                    window.push(arr.data[i].to_float()?);
                }
                let value = if window.is_empty() {
                    0.
                } else if matches!(layout, Layout::Partial(None)) && matches!(op, Op::Rms) {
                    // partialRMSs copies its input when no axis remains.
                    window[0]
                } else {
                    window_aggregate(&mut window, op)
                };
                let result = if is_bool_op(op) {
                    ExprValue::Bool(value != 0.)
                } else {
                    ExprValue::Float(value)
                };
                (result, window.is_empty())
            };
            data.push(value);
            if let Some(mask) = &mut out_mask {
                mask.push(empty);
            }

            Ok(())
        })?;
        Ok(ExprValue::from_array_with_mask(
            ArrayValue { shape, data },
            out_mask,
        ))
    }
}

#[derive(Clone, Copy)]
enum Layout {
    Partial(Option<usize>),
    Boxed(usize),
    Running(usize),
}

impl Layout {
    // Visit windows in first-axis-fastest order. An empty range supplies
    // zero padding, marked invalid only for a masked input.
    fn visit(
        self,
        shape: &[usize],
        len: usize,
        mut emit: impl FnMut(std::ops::Range<usize>, usize) -> Result<(), TaqlError>,
    ) -> Result<(), TaqlError> {
        if len == 0 {
            return Ok(());
        }
        match self {
            Self::Partial(axis) => {
                let (width, stride) = axis.map_or((1, 1), |axis| {
                    (shape[axis], shape[..axis].iter().product::<usize>())
                });
                let block = width * stride;
                for start in (0..len).step_by(block) {
                    for offset in 0..stride {
                        emit(start + offset..start + block, stride)?;
                    }
                }
            }
            Self::Boxed(width) => {
                for base in (0..len).step_by(shape[0]) {
                    let end = base + shape[0];
                    for start in (base..end).step_by(width) {
                        emit(start..(start + width).min(end), 1)?;
                    }
                }
            }
            Self::Running(half) => {
                for base in (0..len).step_by(shape[0]) {
                    let end = base + shape[0];
                    for pos in base..end {
                        if half > pos - base || half >= end - pos {
                            emit(0..0, 1)?;
                        } else {
                            emit(pos - half..pos + half + 1, 1)?;
                        }
                    }
                }
            }
        }
        Ok(())
    }
}
