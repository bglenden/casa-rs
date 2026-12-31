// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

pub(super) fn sum(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    check_arity(name, args, 1)?;
    array_reduce_float(name, &args[0], 0.0, |acc, v| acc + v)
}

pub(super) fn product(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    check_arity(name, args, 1)?;
    array_reduce_float(name, &args[0], 1.0, |acc, v| acc * v)
}

pub(super) fn sumsqr(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    check_arity(name, args, 1)?;
    array_reduce_float(name, &args[0], 0.0, |acc, v| acc + v * v)
}

pub(super) fn mean(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    check_arity(name, args, 1)?;
    let mut acc = crate::taql::aggregate::MeanAccum::default();
    if let Some((arr, mask)) = args[0].array_with_mask() {
        if mask.is_some_and(|flags| flags.len() != arr.data.len()) {
            return Err(TaqlError::TypeError {
                message: format!("{name}() data and mask lengths differ"),
            });
        }
        if arr.data.is_empty() {
            return Ok(ExprValue::Null);
        }
        acc.add_array_expr(name, arr, mask)?;
    } else {
        acc.add_expr(name, &args[0], false)?;
    }
    Ok(acc.finish())
}

pub(super) fn dispersion(
    name: &str,
    args: &[ExprValue],
    lower: &str,
) -> Result<ExprValue, TaqlError> {
    check_arity(name, args, 1)?;
    let absolute = lower == "avdev";
    if !absolute
        && matches!(
            args[0],
            ExprValue::Int(_) | ExprValue::Float(_) | ExprValue::Complex(_)
        )
    {
        return Ok(ExprValue::Float(0.0));
    }
    let (array, mask) = masked_arrays::require_array(name, &args[0])?;
    if mask.is_some_and(|flags| flags.len() != array.data.len()) {
        return Err(TaqlError::TypeError {
            message: format!("{name}() data and mask lengths differ"),
        });
    }
    if absolute && array.data.is_empty() {
        return Ok(ExprValue::Null);
    }

    // Validate hidden elements too. Both passes use the same unflagged samples.
    let samples = array.data.iter().enumerate().filter_map(|(i, value)| {
        let x = match value {
            ExprValue::Int(x) => Complex64::from(*x as f64),
            ExprValue::Float(x) => Complex64::from(*x),
            ExprValue::Complex(x) => *x,
            _ => {
                return Some(Err(TaqlError::TypeError {
                    message: format!(
                        "{name}() requires numeric elements, got {}",
                        value.type_name()
                    ),
                }));
            }
        };
        (!mask.is_some_and(|flags| flags[i])).then_some(Ok(x))
    });
    let mut sum = Complex64::default();
    let mut count = 0_usize;
    for x in samples.clone() {
        sum += x?;
        count += 1;
    }
    // Casacore MArrayMath returns zero for insufficient valid samples.
    let ddof = usize::from(lower.starts_with("sample"));
    if count <= ddof {
        return Ok(ExprValue::Float(0.0));
    }
    let mean = sum / count as f64;
    let mut deviation = 0.0;
    if absolute {
        for x in samples {
            let d = x? - mean;
            deviation += if d.im == 0.0 { d.re.abs() } else { d.norm() };
        }
    } else {
        // Complex variance sums the squared distances to the complex mean.
        for x in samples {
            deviation += (x? - mean).norm_sqr();
        }
    }
    let result = deviation / (count - ddof) as f64;
    Ok(ExprValue::Float(if lower.ends_with("stddev") {
        result.sqrt()
    } else {
        result
    }))
}

pub(super) fn rms(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    check_arity(name, args, 1)?;
    let (arr, mask) = masked_arrays::require_array(name, &args[0])?;
    if mask.is_some_and(|flags| flags.len() != arr.data.len()) {
        return Err(TaqlError::TypeError {
            message: format!("{name}() data and mask lengths differ"),
        });
    }
    if arr.data.is_empty() {
        return Ok(ExprValue::Null);
    }
    // Check every element, including masked positions, before squaring.
    let samples = arr.data.iter().map(|value| match value {
        ExprValue::Float(x) => Ok(*x),
        ExprValue::Int(x) => Ok(*x as f64),
        _ => Err(TaqlError::TypeError {
            message: format!("{name}() requires real elements, got {}", value.type_name()),
        }),
    });
    let (squares, count) = if let Some(flags) = mask {
        let (mut squares, mut count) = (0.0, 0_usize);
        for (sample, &flag) in samples.zip(flags) {
            let x = sample?;
            if !flag {
                squares += x * x;
                count += 1;
            }
        }
        (squares, count)
    } else {
        let squares = samples
            .map(|value| value.map(|x| x * x))
            .sum::<Result<f64, _>>()?;
        (squares, arr.data.len())
    };
    // Casacore MArrayMath::rms returns zero for a fully masked cell.
    Ok(ExprValue::Float(if count == 0 {
        0.0
    } else {
        (squares / count as f64).sqrt()
    }))
}

pub(super) fn order_statistic(
    name: &str,
    args: &[ExprValue],
    lower: &str,
) -> Result<ExprValue, TaqlError> {
    check_arity(name, args, if lower == "median" { 1 } else { 2 })?;
    let real = |value: &ExprValue| match value {
        ExprValue::Float(x) => Ok(*x),
        ExprValue::Int(x) => Ok(*x as f64),
        _ => Err(TaqlError::TypeError {
            message: format!("{name}() requires real values, got {}", value.type_name()),
        }),
    };
    let fraction = args.get(1).map(real).transpose()?;
    let Some((array, mask)) = args[0].array_with_mask() else {
        return real(&args[0]).map(ExprValue::Float);
    };
    let size = array.data.len();
    if mask.is_some_and(|flags| flags.len() != size) {
        return Err(TaqlError::TypeError {
            message: format!("{name}() data and mask lengths differ"),
        });
    }
    if size == 0 {
        return Ok(ExprValue::Float(0.0));
    }
    // UVW and per-correlation weights usually fit in four slots.
    let mut small = [0.; 4];
    let mut large;
    let values: &mut [f64] = if size <= small.len() {
        &mut small
    } else {
        large = vec![0.; size];
        &mut large
    };
    let mut count = 0;
    for (index, item) in array.data.iter().enumerate() {
        let x = real(item)?;
        if !mask.is_some_and(|flags| flags[index]) {
            values[count] = x;
            count += 1;
        }
    }
    if count == 0 {
        return Ok(ExprValue::Float(0.0));
    }
    let (target_rank, even_pair) = if let Some(fraction) = fraction {
        // ArrayMath::fractile takes a Float and allows 0.01 of a rank for rounding.
        let f = fraction as f32;
        if !(0.0..=1.0).contains(&f) {
            return Err(TaqlError::TypeError {
                message: format!("{name}() fraction must be between 0 and 1"),
            });
        }
        (((count - 1) as f64 * f64::from(f) + 0.01) as usize, false)
    } else {
        // MArrayMath chooses the even-pair rule before removing flagged samples.
        ((count - 1) / 2, size <= 100 && count.is_multiple_of(2))
    };
    let values = &mut values[..count];
    // Order a short cell once for both ranks. NaNs and signed-zero
    // ties need CASA's partition order even on a four-element cell.
    let ordered = if even_pair
        && count <= 4
        && values
            .iter()
            .all(|x| !x.is_nan() && x.to_bits() != (-0.0_f64).to_bits())
    {
        values.sort_unstable_by(f64::total_cmp);
        true
    } else {
        values[1..]
            .iter()
            .all(|x| x.to_bits() == values[0].to_bits())
    };
    let mut rank = |i| {
        if ordered {
            values[i]
        } else {
            cell_rank(values, i)
        }
    };
    let lower_value = rank(target_rank);
    Ok(ExprValue::Float(if even_pair {
        0.5 * (lower_value + rank(target_rank + 1))
    } else {
        lower_value
    }))
}

// ArrayMath uses nth_element twice on the same buffer for an even pair.
// The pinned partition order is observable for NaNs and signed zeros.
// GMEDIAN uses a different rank algorithm.
fn cell_rank(mut values: &mut [f64], mut rank: usize) -> f64 {
    let mut budget = 2 * values.len().ilog2();
    while values.len() > 3 {
        if budget == 0 {
            return heap_rank(values, rank);
        }
        budget -= 1;
        let last = values.len() - 1;
        let mid = values.len() / 2;
        // Median of the second, middle and last elements. Keep comparison
        // order even for unordered pairs.
        let (a, b) = if values[1] < values[mid] {
            (1, mid)
        } else {
            (mid, 1)
        };
        let pivot = if values[b] < values[last] {
            b
        } else if values[a] < values[last] {
            last
        } else {
            a
        };
        values.swap(0, pivot);
        let (mut left, mut right) = (1, last);
        loop {
            while left < last && values[left] < values[0] {
                left += 1;
            }
            while values[right] > values[0] {
                right -= 1;
            }
            if left >= right {
                break;
            }
            values.swap(left, right);
            left += 1;
            right -= 1;
        }
        if rank < left {
            values = &mut values[..left];
        } else {
            rank -= left;
            values = &mut values[left..];
        }
    }
    // At most three remain, so insertion moves each by at most two places.
    for i in 1..values.len() {
        if values[i] < values[0] {
            values[..=i].rotate_right(1);
        } else if values[i] < values[i - 1] {
            values.swap(i, i - 1);
        }
    }
    values[rank]
}

// Bound the work for adversarial partitions with a max heap of the
// smallest rank + 1 values. The pinned nth_element chooses the right
// child on ties, which can change the sign of a zero at the median.
fn heap_rank(values: &mut [f64], rank: usize) -> f64 {
    fn restore(heap: &mut [f64], start: usize) {
        let x = heap[start];
        let mut pos = start;
        while pos < heap.len() / 2 {
            let left = 2 * pos + 1;
            let child = if left + 1 == heap.len() || heap[left + 1] < heap[left] {
                left
            } else {
                left + 1
            };
            heap[pos] = heap[child];
            pos = child;
        }
        while pos > start && heap[(pos - 1) / 2] < x {
            heap[pos] = heap[(pos - 1) / 2];
            pos = (pos - 1) / 2;
        }
        heap[pos] = x;
    }

    let (heap, rest) = values.split_at_mut(rank + 1);
    for start in (0..heap.len() / 2).rev() {
        restore(heap, start);
    }
    for sample in rest {
        if *sample < heap[0] {
            std::mem::swap(&mut heap[0], sample);
            restore(heap, 0);
        }
    }
    heap.swap(0, rank);
    heap[rank]
}

pub(super) fn boolean_reduction(
    name: &str,
    args: &[ExprValue],
    lower: &str,
) -> Result<ExprValue, TaqlError> {
    check_arity(name, args, 1)?;
    masked_arrays::reduce_bool(lower, &args[0])
}

pub(super) fn amin(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    check_arity(name, args, 1)?;
    array_reduce_float(name, &args[0], f64::INFINITY, f64::min)
}

pub(super) fn amax(name: &str, args: &[ExprValue]) -> Result<ExprValue, TaqlError> {
    check_arity(name, args, 1)?;
    array_reduce_float(name, &args[0], f64::NEG_INFINITY, f64::max)
}
