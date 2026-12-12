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

pub(super) fn construct(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    if args.len() < 2 {
        return Err(TaqlError::ArgumentCount {
            name: name.to_string(),
            expected: "2+".to_string(),
            got: args.len(),
        });
    }
    let axes = match &args[1..] {
        [ExprValue::Array(vector)] if vector.shape.len() == 1 => vector.data.as_slice(),
        axes => axes,
    };
    let shape = axes
        .iter()
        .map(|a| extent(a.to_int()?).map_err(TaqlError::Table))
        .collect::<Result<Vec<_>, _>>()?;
    let total = element_count(&shape).map_err(TaqlError::Table)?;
    let mut data = Vec::new();
    data.try_reserve_exact(total)
        .map_err(|error| TaqlError::Table(format!("cannot allocate array {shape:?}: {error}")))?;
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

#[cfg(test)]
mod tests {
    use super::*;
    use ExprValue::Int;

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
