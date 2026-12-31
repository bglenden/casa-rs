// SPDX-License-Identifier: LGPL-3.0-or-later
//! Conversion helpers between TaQL [`ExprValue`] and `casa_core::Value` / table schemas.

use casa_core::{ScalarValue, Value};

use super::TaqlError;
use crate::taql::eval::ExprValue;

/// Infer a ColumnSchema from a Value.
pub(super) fn col_schema_from_value(
    name: &str,
    val: Option<&Value>,
) -> crate::schema::ColumnSchema {
    use casa_core::PrimitiveType as PT;
    match val {
        Some(Value::Scalar(s)) => {
            let pt = match s {
                ScalarValue::Bool(_) => PT::Bool,
                ScalarValue::UInt8(_) => PT::UInt8,
                ScalarValue::UInt16(_) => PT::UInt16,
                ScalarValue::UInt32(_) => PT::UInt32,
                ScalarValue::Int16(_) => PT::Int16,
                ScalarValue::Int32(_) => PT::Int32,
                ScalarValue::Int64(_) => PT::Int64,
                ScalarValue::Float32(_) => PT::Float32,
                ScalarValue::Float64(_) => PT::Float64,
                ScalarValue::Complex32(_) => PT::Complex32,
                ScalarValue::Complex64(_) => PT::Complex64,
                ScalarValue::String(_) => PT::String,
            };
            crate::schema::ColumnSchema::scalar(name, pt)
        }
        Some(Value::Array(arr)) => {
            let pt = arr.primitive_type();
            let shape: Vec<usize> = arr.shape().to_vec();
            crate::schema::ColumnSchema::array_fixed(name, pt, shape)
        }
        _ => crate::schema::ColumnSchema::scalar(name, PT::String),
    }
}

/// Convert an ExprValue back to a table Value, matching the column's schema type.
pub(super) fn expr_value_to_table_value(
    val: &ExprValue,
    table: &crate::Table,
    column: &str,
) -> Result<Value, TaqlError> {
    use crate::schema::ColumnType;

    if let Some(schema) = table.schema()
        && let Some(col_schema) = schema.columns().iter().find(|c| c.name() == column)
        && let Some(ptype) = col_schema.data_type()
    {
        match (col_schema.column_type(), val) {
            (ColumnType::Array(_), ExprValue::Array(arr)) => {
                return Ok(expr_array_to_typed_value(arr, ptype));
            }
            (ColumnType::Scalar, _) => {
                if let Some(scalar) = expr_scalar_to_type(val, ptype) {
                    return Ok(Value::Scalar(scalar));
                }
            }
            _ => {}
        }
    }
    Ok(expr_value_to_value_untyped(val))
}

fn expr_scalar_as_i64(val: &ExprValue) -> Option<i64> {
    match val {
        ExprValue::Int(n) => Some(*n),
        ExprValue::Float(v) | ExprValue::DateTime(v) => Some(*v as i64),
        ExprValue::Quantity(q) => Some(q.value() as i64),
        ExprValue::Bool(b) => Some(i64::from(*b)),
        _ => None,
    }
}

fn expr_scalar_as_f64(val: &ExprValue) -> Option<f64> {
    match val {
        ExprValue::Float(v) | ExprValue::DateTime(v) => Some(*v),
        ExprValue::Quantity(q) => Some(q.value()),
        ExprValue::Int(n) => Some(*n as f64),
        ExprValue::Bool(b) => Some(f64::from(*b)),
        _ => None,
    }
}

fn expr_scalar_as_c64(val: &ExprValue) -> Option<num_complex::Complex64> {
    match val {
        ExprValue::Complex(c) => Some(*c),
        _ => expr_scalar_as_f64(val).map(|v| num_complex::Complex64::new(v, 0.0)),
    }
}

pub(crate) fn expr_scalar_to_type(
    val: &ExprValue,
    ptype: casa_core::PrimitiveType,
) -> Option<ScalarValue> {
    use casa_core::PrimitiveType as PT;
    let as_i64 = expr_scalar_as_i64(val);
    let as_f64 = expr_scalar_as_f64(val);
    let as_c64 = expr_scalar_as_c64(val);
    match ptype {
        PT::Bool => match val {
            ExprValue::Bool(b) => Some(ScalarValue::Bool(*b)),
            ExprValue::Int(n) => Some(ScalarValue::Bool(*n != 0)),
            _ => None,
        },
        PT::UInt8 => as_i64.map(|n| ScalarValue::UInt8(n as u8)),
        PT::UInt16 => as_i64.map(|n| ScalarValue::UInt16(n as u16)),
        PT::UInt32 => as_i64.map(|n| ScalarValue::UInt32(n as u32)),
        PT::Int16 => as_i64.map(|n| ScalarValue::Int16(n as i16)),
        PT::Int32 => as_i64.map(|n| ScalarValue::Int32(n as i32)),
        PT::Int64 => as_i64.map(ScalarValue::Int64),
        PT::Float32 => as_f64.map(|v| ScalarValue::Float32(v as f32)),
        PT::Float64 => as_f64.map(ScalarValue::Float64),
        PT::Complex32 => as_c64
            .map(|c| ScalarValue::Complex32(num_complex::Complex32::new(c.re as f32, c.im as f32))),
        PT::Complex64 => as_c64.map(ScalarValue::Complex64),
        PT::String => match val {
            ExprValue::String(s) => Some(ScalarValue::String(s.clone())),
            _ => None,
        },
    }
}

/// Convert an ExprValue to a Value without schema type information.
pub(super) fn expr_value_to_value_untyped(val: &ExprValue) -> Value {
    match val {
        ExprValue::Bool(b) => Value::Scalar(ScalarValue::Bool(*b)),
        ExprValue::Int(n) => Value::Scalar(ScalarValue::Int64(*n)),
        ExprValue::Float(v) => Value::Scalar(ScalarValue::Float64(*v)),
        ExprValue::Quantity(q) => Value::Scalar(ScalarValue::Float64(q.value())),
        ExprValue::Complex(c) => Value::Scalar(ScalarValue::Complex64(*c)),
        ExprValue::String(s) => Value::Scalar(ScalarValue::String(s.clone())),
        ExprValue::DateTime(v) => Value::Scalar(ScalarValue::Float64(*v)),
        ExprValue::Array(arr) => expr_array_to_value(arr),
        ExprValue::MaskedArray(arr, _) => expr_array_to_value(arr),
        ExprValue::Regex { pattern, .. } => Value::Scalar(ScalarValue::String(pattern.clone())),
        ExprValue::Null => Value::Scalar(ScalarValue::Bool(false)), // fallback
    }
}

/// Convert an `eval::ArrayValue` to a `casa_core::Value::Array` matching `ptype`.
pub(crate) fn expr_array_to_typed_value(
    arr: &super::super::eval::ArrayValue,
    ptype: casa_core::PrimitiveType,
) -> Value {
    use casa_core::{ArrayValue as AV, PrimitiveType as PT};
    use ndarray::{ArrayD, IxDyn, ShapeBuilder};

    let shape = IxDyn(&arr.shape).f();
    let to_i64 = |e: &ExprValue| expr_scalar_as_i64(e).unwrap_or(0);
    let to_f64 = |e: &ExprValue| expr_scalar_as_f64(e).unwrap_or(0.0);
    let to_c64 = |e: &ExprValue| {
        expr_scalar_as_c64(e).unwrap_or_else(|| num_complex::Complex64::new(0.0, 0.0))
    };
    macro_rules! map_array {
        ($variant:ident, $map:expr) => {{
            let data: Vec<_> = arr.data.iter().map($map).collect();
            Value::Array(AV::$variant(
                ArrayD::from_shape_vec(shape, data).unwrap_or_default(),
            ))
        }};
    }
    match ptype {
        PT::Bool => map_array!(Bool, |e| matches!(e, ExprValue::Bool(true))),
        PT::UInt8 => map_array!(UInt8, |e| to_i64(e) as u8),
        PT::UInt16 => map_array!(UInt16, |e| to_i64(e) as u16),
        PT::UInt32 => map_array!(UInt32, |e| to_i64(e) as u32),
        PT::Int16 => map_array!(Int16, |e| to_i64(e) as i16),
        PT::Int32 => map_array!(Int32, |e| to_i64(e) as i32),
        PT::Int64 => map_array!(Int64, to_i64),
        PT::Float32 => map_array!(Float32, |e| to_f64(e) as f32),
        PT::Float64 => map_array!(Float64, to_f64),
        PT::Complex32 => map_array!(Complex32, |e| {
            let c = to_c64(e);
            num_complex::Complex32::new(c.re as f32, c.im as f32)
        }),
        PT::Complex64 => map_array!(Complex64, to_c64),
        PT::String => map_array!(String, |e| match e {
            ExprValue::String(s) => s.clone(),
            _ => String::new(),
        }),
    }
}

/// Convert an `eval::ArrayValue` to a `casa_core::Value::Array`.
///
/// Determines the element type from the first element and builds an
/// `ndarray::ArrayD` with Fortran (column-major) layout, matching casacore conventions.
fn expr_array_to_value(arr: &super::super::eval::ArrayValue) -> Value {
    use casa_core::PrimitiveType as PT;
    let inferred = match arr.data.first() {
        Some(ExprValue::Bool(_)) => PT::Bool,
        Some(ExprValue::Int(_)) => PT::Int64,
        Some(ExprValue::Complex(_)) => PT::Complex64,
        Some(ExprValue::String(_)) => PT::String,
        _ => PT::Float64,
    };
    expr_array_to_typed_value(arr, inferred)
}
