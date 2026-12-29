// SPDX-License-Identifier: LGPL-3.0-or-later
//! TaQL mask construction, inspection, and Boolean reductions.

use std::borrow::Cow;

use super::TaqlError;
use super::eval::{ArrayValue, ExprValue};

pub(super) fn create(
    value: Cow<'_, ExprValue>,
    flag_value: &ExprValue,
) -> Result<ExprValue, TaqlError> {
    // Casacore MArray(data, flags) takes the values of both operands.
    // To keep existing flags, the caller must include them in the new mask.
    let (array, _) = require_array("marray", &value)?;
    let (flags, _) = require_array("marray", flag_value)?;
    if array.shape != flags.shape || array.data.len() != flags.data.len() {
        return Err(type_error("marray() data and mask shapes differ"));
    }
    let mask = flags
        .data
        .iter()
        .map(|flag| match flag {
            ExprValue::Bool(flag) => Ok(*flag),
            _ => Err(type_error("marray() needs a Boolean mask")),
        })
        .collect::<Result<_, _>>()?;
    let data = match value {
        Cow::Owned(ExprValue::Array(data)) => Box::new(data),
        Cow::Owned(ExprValue::MaskedArray(data, _)) => data,
        _ => Box::new(array.clone()),
    };
    Ok(ExprValue::MaskedArray(data, mask))
}

pub(super) fn inspect(name: &str, value: &ExprValue) -> Result<ExprValue, TaqlError> {
    let (array, mask) = require_array(name, value)?;
    Ok(match name {
        "arraydata" | "getarrdata" => ExprValue::Array(array.clone()),
        "negatemask" => {
            let mask = (0..array.data.len())
                .map(|index| !mask.is_some_and(|flag| flag[index]))
                .collect();
            ExprValue::MaskedArray(Box::new(array.clone()), mask)
        }
        _ => {
            // The pinned Boolean accessor asks for the mask of its Boolean mask.
            let mask = mask.filter(|_| !matches!(array.data.first(), Some(ExprValue::Bool(_))));
            let data = (0..array.data.len())
                .map(|index| ExprValue::Bool(mask.is_some_and(|flag| flag[index])))
                .collect();
            ExprValue::Array(ArrayValue {
                shape: array.shape.clone(),
                data,
            })
        }
    })
}

pub(super) fn replace(
    name: &str,
    value: &ExprValue,
    replacements: &ExprValue,
) -> Result<ExprValue, TaqlError> {
    let (array, mask) = require_array(name, value)?;
    let replacement_array = replacements.array_with_mask().map(|(array, _)| array);
    if replacement_array.is_some_and(|replacement| replacement.shape != array.shape) {
        return Err(type_error(format!("{name}() array shapes differ")));
    }
    let masked = name == "replacemasked";
    let data = array
        .data
        .iter()
        .enumerate()
        .map(|(index, value)| {
            let is_masked = mask.is_some_and(|flag| flag[index]);
            if is_masked == masked {
                replacement_array
                    .map_or(replacements, |array| &array.data[index])
                    .clone()
            } else {
                value.clone()
            }
        })
        .collect();
    Ok(ExprValue::from_array_with_mask(
        ArrayValue {
            shape: array.shape.clone(),
            data,
        },
        mask.map(<[bool]>::to_vec),
    ))
}

// A typed Boolean column needs neither per-element validation nor a temporary
// ExprValue array. These reductions are independent of the storage order.
pub(super) fn reduce_column(lower: &str, values: &ndarray::ArrayD<bool>) -> Option<ExprValue> {
    let storage = values.as_slice_memory_order();
    let contains = |flag| match storage {
        Some(data) => data.contains(&flag),
        None => values.iter().any(|&v| v == flag),
    };
    let count = |flag| match storage {
        Some(data) => data.iter().filter(|&&v| v == flag).count(),
        None => values.iter().filter(|&&v| v == flag).count(),
    };
    Some(match lower {
        "any" => ExprValue::Bool(contains(true)),
        "all" => ExprValue::Bool(!contains(false)),
        "ntrue" => ExprValue::Int(count(true) as i64),
        "nfalse" => ExprValue::Int(count(false) as i64),
        _ => return None,
    })
}

pub(super) fn reduce_bool(name: &str, value: &ExprValue) -> Result<ExprValue, TaqlError> {
    let (data, mask) = match value {
        ExprValue::Bool(_) => (std::slice::from_ref(value), None),
        _ => {
            let (array, mask) = require_array(name, value)?;
            (array.data.as_slice(), mask)
        }
    };
    // The mask excludes values from the result, not from type checking.
    let (mut trues, mut falses, mut has_null) = (0, 0, false);
    for (index, value) in data.iter().enumerate() {
        let included = !mask.is_some_and(|flags| flags[index]);
        match value {
            ExprValue::Bool(true) => trues += i64::from(included),
            ExprValue::Bool(false) => falses += i64::from(included),
            ExprValue::Null => has_null |= included,
            _ => return Err(type_error(format!("{name}() requires Boolean elements"))),
        }
    }
    Ok(match name {
        "any" => ExprValue::Bool(trues != 0),
        // Casacore allTrue is true when the mask excludes every element.
        "all" => ExprValue::Bool(falses == 0 && !has_null),
        "ntrue" => ExprValue::Int(trues),
        _ => ExprValue::Int(falses),
    })
}

pub(super) fn require_array<'a>(
    name: &str,
    val: &'a ExprValue,
) -> Result<(&'a ArrayValue, Option<&'a [bool]>), TaqlError> {
    val.array_with_mask()
        .ok_or_else(|| type_error(format!("{name}() requires Array, got {}", val.type_name())))
}

fn type_error(message: impl Into<String>) -> TaqlError {
    TaqlError::TypeError {
        message: message.into(),
    }
}
