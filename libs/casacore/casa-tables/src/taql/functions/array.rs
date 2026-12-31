// SPDX-License-Identifier: LGPL-3.0-or-later
//! TaQL array construction and extent checks shared with metadata reads.

use super::{ArrayValue, ExprValue, TaqlError};

pub(crate) fn extent(n: i64) -> Result<usize, String> {
    usize::try_from(n).map_err(|_| format!("invalid array dimension {n}"))
}

pub(crate) fn element_count(shape: &[usize]) -> Result<usize, String> {
    if shape.is_empty() {
        return Ok(0);
    }
    shape
        .iter()
        .try_fold(1usize, |size, &axis| size.checked_mul(axis))
        .filter(|&n| n <= isize::MAX as usize)
        .ok_or_else(|| format!("array shape {shape:?} exceeds addressable size"))
}

/// TaQL inspects all axes, including masked elements. Scalars have no
/// axes and one element, distinct from an empty array.
pub(crate) fn inspect(name: &str, shape: Option<&[usize]>) -> Result<ExprValue, String> {
    let axes = shape.unwrap_or_default();
    Ok(match name {
        "shape" => ExprValue::Array(ArrayValue {
            shape: vec![axes.len()],
            data: axes.iter().map(|&n| ExprValue::Int(n as i64)).collect(),
        }),
        "ndim" => ExprValue::Int(axes.len() as i64),
        "nelements" | "count" => ExprValue::Int(match shape {
            Some(dims) => element_count(dims)? as i64,
            None => 1,
        }),
        _ => unreachable!("not an array inspection function"),
    })
}

/// Default TaQL diagonals span the first two axes and retain later axes.
pub(crate) fn diagonal_shape(shape: &[usize]) -> Result<Vec<usize>, String> {
    if shape.len() < 2 || shape[0] != shape[1] {
        return Err("diagonal() requires two leading axes of equal length".into());
    }
    Ok(shape[1..].to_vec())
}

/// Move values and masks together in first-axis-fastest storage order.
/// Transpose computes the input offset directly, without allocating a
/// coordinate vector per element.
pub(super) fn rearrange(name: &str, value: &ExprValue) -> Result<ExprValue, TaqlError> {
    let (input, flags) = value
        .array_with_mask()
        .ok_or_else(|| TaqlError::TypeError {
            message: format!("{name}() requires Array, got {}", value.type_name()),
        })?;
    let mut shape = input.shape.clone();
    match name {
        "transpose" => shape.reverse(),
        "areverse" => (),
        "diagonal" => {
            shape = diagonal_shape(&shape).map_err(|message| TaqlError::TypeError { message })?
        }
        "flatten" | "arrayflatten" => {
            // Casacore compresses masked arrays to the unmasked elements.
            let data: Vec<_> = match flags {
                None => input.data.clone(),
                Some(mask) => input
                    .data
                    .iter()
                    .zip(mask)
                    .filter(|(_, flag)| !**flag)
                    .map(|(v, _)| v.clone())
                    .collect(),
            };
            return Ok(ExprValue::Array(ArrayValue {
                shape: vec![data.len()],
                data,
            }));
        }
        _ => unreachable!("not an array rearrangement"),
    }
    let count = element_count(&shape).map_err(TaqlError::Table)?;
    let mut data = Vec::with_capacity(count);
    let mut mask = flags.map(|_| Vec::with_capacity(count));
    for i in 0..count {
        let source = match name {
            "transpose" => {
                let mut offset = 0;
                let mut remaining = i;
                for &axis in &shape {
                    offset = offset * axis + remaining % axis;
                    remaining /= axis;
                }
                offset
            }
            "diagonal" => {
                let n = shape[0];
                (i / n) * n * n + (i % n) * (n + 1)
            }
            _ => count - i - 1,
        };
        data.push(input.data[source].clone());
        if let (Some(output), Some(flags)) = (&mut mask, flags) {
            output.push(flags[source]);
        }
    }
    Ok(ExprValue::from_array_with_mask(
        ArrayValue { shape, data },
        mask,
    ))
}

pub(super) fn construct(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    if args.len() < 2 {
        return Err(TaqlError::ArgumentCount {
            name: name.to_string(),
            expected: "2+".to_string(),
            got: args.len(),
        });
    }
    let (shape, mut data, total) = allocate(&args[1..], None)?;
    if let Some((source, mask)) = args[0].array_with_mask() {
        // ExprFuncNodeArray.cc TEFNAFillArray cycles through physical storage.
        if total != 0 && source.data.is_empty() {
            return Err(TaqlError::Table(
                "cannot fill a nonempty array from an empty array".into(),
            ));
        }
        data.extend(source.data.iter().cycle().take(total).cloned());
        let mask = mask.map(|bits| bits.iter().cycle().take(total).copied().collect());
        return Ok(ExprValue::from_array_with_mask(
            ArrayValue { shape, data },
            mask,
        ));
    }
    data.resize(total, args[0].clone());
    Ok(ExprValue::Array(ArrayValue { shape, data }))
}

pub(crate) fn axis_extent(
    n: i64,
    index: usize,
    original: Option<&[usize]>,
) -> Result<usize, String> {
    if n < 0
        && let Some(shape) = original
    {
        return Ok(shape.get(index).copied().unwrap_or(1));
    }
    extent(n)
}

fn allocate(
    axes: &[ExprValue],
    original: Option<&[usize]>,
) -> Result<(Vec<usize>, Vec<ExprValue>, usize), TaqlError> {
    let axes = match axes {
        [ExprValue::Array(vector)] if vector.shape.len() == 1 => vector.data.as_slice(),
        axes => axes,
    };
    let shape = axes
        .iter()
        .enumerate()
        .map(|(index, a)| axis_extent(a.to_int()?, index, original).map_err(TaqlError::Table))
        .collect::<Result<Vec<_>, _>>()?;
    let total = element_count(&shape).map_err(TaqlError::Table)?;
    let mut data = Vec::new();
    data.try_reserve_exact(total)
        .map_err(|error| TaqlError::Table(format!("cannot allocate array {shape:?}: {error}")))?;
    Ok((shape, data, total))
}

pub(super) fn null_array(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    if args.is_empty() {
        return Err(TaqlError::ArgumentCount {
            name: name.to_string(),
            expected: "1+".to_string(),
            got: 0,
        });
    }
    let (shape, mut data, total) = allocate(args, None)?;
    data.resize(total, ExprValue::Null);
    Ok(ExprValue::Array(ArrayValue { shape, data }))
}

pub(super) fn resize(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    if args.len() < 2 {
        return Err(TaqlError::ArgumentCount {
            name: name.to_string(),
            expected: "2+".to_string(),
            got: args.len(),
        });
    }
    let (input, mask) = args[0]
        .array_with_mask()
        .ok_or_else(|| TaqlError::TypeError {
            message: format!("{name}() requires Array, got {}", args[0].type_name()),
        })?;
    let (shape, mut data, total) = allocate(&args[1..], Some(&input.shape))?;
    // Array::copyMatchingPart copies the common box. Axes present only
    // on one side contribute the first plane. Axis zero varies fastest.
    let pad = match input.data.first() {
        Some(ExprValue::Int(_)) => ExprValue::Int(0),
        Some(ExprValue::Bool(_)) => ExprValue::Bool(false),
        Some(ExprValue::String(_)) => ExprValue::String(String::new()),
        Some(ExprValue::Complex(_)) => ExprValue::Complex(Default::default()),
        Some(ExprValue::DateTime(_)) => ExprValue::DateTime(0.0),
        Some(ExprValue::Quantity(q)) => {
            ExprValue::Quantity(super::Quantity::with_unit(0.0, q.unit().clone()))
        }
        _ => ExprValue::Float(0.0),
    };
    data.resize(total, pad);
    let mut output_mask = mask.map(|_| vec![false; total]);
    if total > 0 && !input.data.is_empty() {
        let width = shape[0].min(input.shape[0]);
        let common = shape.len().min(input.shape.len());
        let lines = shape[1..common]
            .iter()
            .zip(&input.shape[1..common])
            .map(|(&a, &b)| a.min(b))
            .product::<usize>();
        for mut line in 0..lines {
            let (mut src, mut dst) = (0, 0);
            let (mut src_stride, mut dst_stride) = (input.shape[0], shape[0]);
            for (&from, &to) in input.shape[1..common].iter().zip(&shape[1..common]) {
                let count = from.min(to);
                let position = line % count;
                line /= count;
                src += position * src_stride;
                dst += position * dst_stride;
                src_stride *= from;
                dst_stride *= to;
            }
            data[dst..dst + width].clone_from_slice(&input.data[src..src + width]);
            if let (Some(bits), Some(output)) = (mask, &mut output_mask) {
                output[dst..dst + width].copy_from_slice(&bits[src..src + width]);
            }
        }
    }
    Ok(ExprValue::from_array_with_mask(
        ArrayValue { shape, data },
        output_mask,
    ))
}

fn numeric_rank(value: &ExprValue) -> Result<Option<u8>, TaqlError> {
    match value {
        ExprValue::Int(_) => Ok(Some(1)),
        ExprValue::Float(_) => Ok(Some(2)),
        ExprValue::Complex(_) => Ok(Some(3)),
        ExprValue::Null | ExprValue::Quantity(_) => Ok(None),
        other => Err(TaqlError::TypeError {
            message: format!(
                "incompatible operand type {} in function IIF",
                other.type_name()
            ),
        }),
    }
}

fn branch_numeric_rank(branch: &ExprValue) -> Option<Result<u8, TaqlError>> {
    let Some((array, _)) = branch.array_with_mask() else {
        return match numeric_rank(branch) {
            Ok(rank) => rank.map(Ok),
            Err(err) => Some(Err(err)),
        };
    };
    let mut best: Option<u8> = None;
    for elem in &array.data {
        match numeric_rank(elem) {
            Ok(Some(3)) => return Some(Ok(3)),
            Ok(Some(rank)) => best = Some(best.map_or(rank, |prev| prev.max(rank))),
            Ok(None) => {}
            Err(err) => return Some(Err(err)),
        }
    }
    best.map(Ok)
}

fn common_numeric_rank(yes: &ExprValue, no: &ExprValue) -> Result<Option<u8>, TaqlError> {
    match (branch_numeric_rank(yes), branch_numeric_rank(no)) {
        (Some(Err(err)), Some(Ok(_))) | (Some(Ok(_)), Some(Err(err))) => Err(err),
        (Some(Ok(a)), Some(Ok(b))) => Ok(Some(a.max(b))),
        _ => Ok(None),
    }
}

fn promote_numeric_scalar(value: &ExprValue, target: u8) -> ExprValue {
    use num_complex::Complex64;
    match (target, value) {
        (2, ExprValue::Int(n)) => ExprValue::Float(*n as f64),
        (2, ExprValue::Float(x)) => ExprValue::Float(*x),
        (3, ExprValue::Int(n)) => ExprValue::Complex(Complex64::new(*n as f64, 0.0)),
        (3, ExprValue::Float(x)) => ExprValue::Complex(Complex64::new(*x, 0.0)),
        (3, ExprValue::Complex(c)) => ExprValue::Complex(*c),
        (_, other) => other.clone(),
    }
}

fn promote_branch(value: &ExprValue, target: Option<u8>) -> ExprValue {
    let Some(rank) = target.filter(|&r| r > 1) else {
        return value.clone();
    };
    if let Some((array, mask)) = value.array_with_mask() {
        let data = array
            .data
            .iter()
            .map(|elem| promote_numeric_scalar(elem, rank))
            .collect();
        return ExprValue::from_array_with_mask(
            ArrayValue {
                shape: array.shape.clone(),
                data,
            },
            mask.map(<[bool]>::to_vec),
        );
    }
    promote_numeric_scalar(value, rank)
}

/// Match ExprFuncNodeArray.cc TEFNAiif. A scalar predicate can choose
/// between different shapes. An array predicate fixes the output shape.
pub(super) fn conditional(
    condition: &ExprValue,
    yes: &ExprValue,
    no: &ExprValue,
) -> Result<ExprValue, TaqlError> {
    let Some((flags, condition_mask)) = condition.array_with_mask() else {
        let is_true = condition.to_bool()?;
        let target = common_numeric_rank(yes, no)?;
        let (chosen, other) = if is_true { (yes, no) } else { (no, yes) };
        if chosen.array_with_mask().is_none()
            && let Some((array, _)) = other.array_with_mask()
        {
            let fill = promote_branch(chosen, target);
            return Ok(ExprValue::Array(ArrayValue {
                shape: array.shape.clone(),
                data: vec![fill; array.data.len()],
            }));
        }
        return Ok(promote_branch(chosen, target));
    };
    let branches = [no, yes];
    let arrays = branches.map(ExprValue::array_with_mask);
    let mut masked = condition_mask.is_some();
    for (array, mask) in arrays.iter().flatten() {
        if array.shape != flags.shape {
            return Err(TaqlError::TypeError {
                message: "array shapes mismatch in function IIF".into(),
            });
        }
        masked |= mask.is_some();
    }
    let promote = common_numeric_rank(yes, no)?.filter(|&r| r > 1);
    let mut mask = masked.then(|| Vec::with_capacity(flags.data.len()));
    let mut data = Vec::with_capacity(flags.data.len());
    for (i, flag) in flags.data.iter().enumerate() {
        let branch = usize::from(flag.to_bool()?);
        let (value, branch_mask) = match arrays[branch] {
            Some((array, bits)) => (&array.data[i], bits),
            None => (branches[branch], None),
        };
        data.push(match promote {
            Some(rank) => promote_numeric_scalar(value, rank),
            None => value.clone(),
        });
        if let Some(output) = &mut mask {
            output.push(
                condition_mask.is_some_and(|bits| bits[i])
                    || branch_mask.is_some_and(|bits| bits[i]),
            );
        }
    }
    Ok(ExprValue::from_array_with_mask(
        ArrayValue {
            shape: flags.shape.clone(),
            data,
        },
        mask,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use ExprValue::Int;

    #[test]
    fn conditional_selects_masks_and_broadcasts_scalars() {
        use ExprValue::Bool;
        let masked = |data, bits| {
            ExprValue::from_array_with_mask(
                ArrayValue {
                    shape: vec![3],
                    data,
                },
                Some(bits),
            )
        };
        let flags = masked(
            vec![Bool(true), Bool(false), Bool(true)],
            vec![false, true, false],
        );
        let yes = masked(vec![Int(1), Int(2), Int(3)], vec![true, true, false]);
        let result = conditional(&flags, &yes, &Int(7)).unwrap();
        assert_eq!(
            result,
            masked(vec![Int(1), Int(7), Int(3)], vec![true, true, false])
        );
        let broadcast = conditional(&Bool(false), &yes, &Int(7)).unwrap();
        assert_eq!(
            broadcast,
            ExprValue::Array(ArrayValue {
                shape: vec![3],
                data: vec![Int(7); 3]
            })
        );
        let short = ExprValue::Array(ArrayValue {
            shape: vec![1],
            data: vec![Int(9)],
        });
        assert!(conditional(&flags, &short, &yes).is_err());
        assert_eq!(conditional(&Bool(true), &short, &yes).unwrap(), short);
    }

    #[test]
    fn resize_copies_matching_coordinates() {
        let input = ExprValue::from_array_with_mask(
            ArrayValue {
                shape: vec![2, 2],
                data: (1..=4).map(Int).collect(),
            },
            Some(vec![true, false, false, true]),
        );
        let output = resize("resize", &[input.clone(), Int(3), Int(-1), Int(-1)]).unwrap();
        let (array, mask) = output.array_with_mask().unwrap();
        assert_eq!(array.shape, [3, 2, 1]);
        assert_eq!(array.data, [Int(1), Int(2), Int(0), Int(3), Int(4), Int(0)]);
        assert_eq!(mask.unwrap(), [true, false, false, false, true, false]);
        let cropped = resize("resize", &[input, Int(1), Int(2)]).unwrap();
        assert_eq!(cropped.array_with_mask().unwrap().0.data, [Int(1), Int(3)]);
        assert!(null_array("nullarray", &[Int(-1)]).is_err());
    }

    #[test]
    fn array_fill_cycles_values_and_masks() {
        let input = ExprValue::from_array_with_mask(
            ArrayValue {
                shape: vec![2],
                data: vec![Int(4), Int(7)],
            },
            Some(vec![true, false]),
        );
        let output = construct("array", &[input, Int(3)]).unwrap();
        let (array, mask) = output.array_with_mask().unwrap();
        assert_eq!(array.data, [Int(4), Int(7), Int(4)]);
        assert_eq!(mask.unwrap(), [true, false, true]);
    }

    #[test]
    fn array_dimensions_are_checked_before_allocation() {
        for axes in [vec![-1], vec![i64::MAX], vec![i64::MAX, 3]] {
            let mut args = vec![Int(1)];
            args.extend(axes.into_iter().map(Int));
            assert!(construct("array", &args).is_err());
        }
        for width in [0, 3] {
            let vector = ExprValue::Array(ArrayValue {
                shape: vec![2],
                data: vec![Int(2), Int(width)],
            });
            let array = construct("array", &[Int(7), vector]).unwrap();
            assert_eq!(
                array,
                construct("array", &[Int(7), Int(2), Int(width)]).unwrap()
            );
        }
    }
}
