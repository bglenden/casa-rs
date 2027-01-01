// SPDX-License-Identifier: LGPL-3.0-or-later
//! Rows of MeasurementSet subtables built from their schema: every required
//! column at its default, with the values a writer gives overriding them.
//! The simulator and the converter fill subtables through these.

use casa_core::{ArrayValue, PrimitiveType, RecordField, RecordValue, ScalarValue, Value};
use ndarray::{ArrayD, IxDyn};
use num_complex::{Complex32, Complex64};

use crate::MeasurementSet;
use crate::column_def::{ColumnDef, ColumnKind};
use crate::error::{MsError, MsResult};
use crate::schema::SubtableId;

/// Subtable `id` of `ms`, writable.
#[doc(hidden)]
pub fn subtable_mut(ms: &mut MeasurementSet, id: SubtableId) -> MsResult<&mut casa_tables::Table> {
    ms.subtable_mut(id)
        .ok_or_else(|| MsError::MissingSubtable(id.name().to_string()))
}

/// A row of a subtable whose required columns are `defs`: each column's
/// value from `overrides`, or its default (zero, false, empty).
#[doc(hidden)]
pub fn row_from_defs(defs: &[ColumnDef], overrides: &[(&str, Value)]) -> RecordValue {
    let fields = defs
        .iter()
        .map(|definition| {
            if let Some((_, value)) = overrides.iter().find(|(name, _)| *name == definition.name) {
                RecordField::new(definition.name, value.clone())
            } else {
                RecordField::new(definition.name, default_value(definition))
            }
        })
        .collect();
    RecordValue::new(fields)
}

fn default_scalar(data_type: PrimitiveType) -> Value {
    let scalar = match data_type {
        PrimitiveType::Bool => ScalarValue::Bool(false),
        PrimitiveType::UInt8 => ScalarValue::UInt8(0),
        PrimitiveType::UInt16 => ScalarValue::UInt16(0),
        PrimitiveType::UInt32 => ScalarValue::UInt32(0),
        PrimitiveType::Int16 => ScalarValue::Int16(0),
        PrimitiveType::Int32 => ScalarValue::Int32(0),
        PrimitiveType::Int64 => ScalarValue::Int64(0),
        PrimitiveType::Float32 => ScalarValue::Float32(0.0),
        PrimitiveType::Float64 => ScalarValue::Float64(0.0),
        PrimitiveType::Complex32 => ScalarValue::Complex32(Complex32::new(0.0, 0.0)),
        PrimitiveType::Complex64 => ScalarValue::Complex64(Complex64::new(0.0, 0.0)),
        PrimitiveType::String => ScalarValue::String(String::new()),
    };
    Value::Scalar(scalar)
}

fn default_array(data_type: PrimitiveType, shape: &[usize]) -> Value {
    let dims = IxDyn(shape);
    let array = match data_type {
        PrimitiveType::Bool => ArrayValue::Bool(ArrayD::from_elem(dims, false)),
        PrimitiveType::UInt8 => ArrayValue::UInt8(ArrayD::from_elem(dims, 0)),
        PrimitiveType::UInt16 => ArrayValue::UInt16(ArrayD::from_elem(dims, 0)),
        PrimitiveType::UInt32 => ArrayValue::UInt32(ArrayD::from_elem(dims, 0)),
        PrimitiveType::Int16 => ArrayValue::Int16(ArrayD::from_elem(dims, 0)),
        PrimitiveType::Int32 => ArrayValue::Int32(ArrayD::from_elem(dims, 0)),
        PrimitiveType::Int64 => ArrayValue::Int64(ArrayD::from_elem(dims, 0)),
        PrimitiveType::Float32 => ArrayValue::Float32(ArrayD::from_elem(dims, 0.0)),
        PrimitiveType::Float64 => ArrayValue::Float64(ArrayD::from_elem(dims, 0.0)),
        PrimitiveType::Complex32 => {
            ArrayValue::Complex32(ArrayD::from_elem(dims, Complex32::new(0.0, 0.0)))
        }
        PrimitiveType::Complex64 => {
            ArrayValue::Complex64(ArrayD::from_elem(dims, Complex64::new(0.0, 0.0)))
        }
        PrimitiveType::String => ArrayValue::String(ArrayD::from_elem(dims, String::new())),
    };
    Value::Array(array)
}

fn default_value(definition: &ColumnDef) -> Value {
    match definition.column_kind {
        ColumnKind::Scalar => default_scalar(definition.data_type),
        ColumnKind::FixedArray { shape } => default_array(definition.data_type, shape),
        ColumnKind::VariableArray { ndim } => {
            let shape = vec![1; ndim];
            default_array(definition.data_type, &shape)
        }
    }
}

#[doc(hidden)]
pub fn s(value: &str) -> Value {
    Value::Scalar(ScalarValue::String(value.to_string()))
}

#[doc(hidden)]
pub fn i(value: i32) -> Value {
    Value::Scalar(ScalarValue::Int32(value))
}

#[doc(hidden)]
pub fn f(value: f64) -> Value {
    Value::Scalar(ScalarValue::Float64(value))
}

#[doc(hidden)]
pub fn b(value: bool) -> Value {
    Value::Scalar(ScalarValue::Bool(value))
}

#[doc(hidden)]
pub fn bool_array(values: &[bool], shape: Vec<usize>) -> Value {
    Value::Array(ArrayValue::Bool(
        ArrayD::from_shape_vec(shape, values.to_vec()).unwrap(),
    ))
}

#[doc(hidden)]
pub fn i32_array(values: &[i32], shape: Vec<usize>) -> Value {
    Value::Array(ArrayValue::Int32(
        ArrayD::from_shape_vec(shape, values.to_vec()).unwrap(),
    ))
}

#[doc(hidden)]
pub fn f32_array(values: &[f32], shape: Vec<usize>) -> Value {
    Value::Array(ArrayValue::Float32(
        ArrayD::from_shape_vec(shape, values.to_vec()).unwrap(),
    ))
}

#[doc(hidden)]
pub fn f64_array(values: &[f64], shape: Vec<usize>) -> Value {
    Value::Array(ArrayValue::Float64(
        ArrayD::from_shape_vec(shape, values.to_vec()).unwrap(),
    ))
}

#[doc(hidden)]
pub fn complex_array(values: &[Complex32], shape: Vec<usize>) -> Value {
    Value::Array(ArrayValue::Complex32(
        ArrayD::from_shape_vec(shape, values.to_vec()).unwrap(),
    ))
}

#[doc(hidden)]
pub fn string_array(values: &[&str], shape: Vec<usize>) -> Value {
    Value::Array(ArrayValue::String(
        ArrayD::from_shape_vec(
            shape,
            values.iter().map(|value| value.to_string()).collect(),
        )
        .unwrap(),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_values_preserve_exact_primitive_types() {
        let types = [
            PrimitiveType::Bool,
            PrimitiveType::UInt8,
            PrimitiveType::UInt16,
            PrimitiveType::UInt32,
            PrimitiveType::Int16,
            PrimitiveType::Int32,
            PrimitiveType::Int64,
            PrimitiveType::Float32,
            PrimitiveType::Float64,
            PrimitiveType::Complex32,
            PrimitiveType::Complex64,
            PrimitiveType::String,
        ];
        for ty in types {
            let scalar = default_value(&ColumnDef::scalar("S", ty, ""));
            let Value::Scalar(sv) = scalar else {
                panic!("expected scalar for {ty:?}");
            };
            assert_eq!(sv.primitive_type(), ty);

            let fixed = default_value(&ColumnDef::fixed("F", ty, &[2, 3], ""));
            let Value::Array(av) = fixed else {
                panic!("expected fixed array for {ty:?}");
            };
            assert_eq!(av.primitive_type(), ty);
            assert_eq!(av.shape(), &[2, 3]);

            let variable = default_value(&ColumnDef::variable("V", ty, 2, ""));
            let Value::Array(vv) = variable else {
                panic!("expected variable array for {ty:?}");
            };
            assert_eq!(vv.primitive_type(), ty);
            assert_eq!(vv.shape(), &[1, 1]);
        }
    }

    #[test]
    fn row_from_defs_applies_overrides_and_defaults() {
        let defs = [
            ColumnDef::scalar("NAME", PrimitiveType::String, ""),
            ColumnDef::fixed("GAIN", PrimitiveType::Complex32, &[2], ""),
        ];
        let row = row_from_defs(&defs, &[("NAME", s("ANT0"))]);
        assert_eq!(row.get("NAME"), Some(&s("ANT0")));
        let Some(Value::Array(ArrayValue::Complex32(gain))) = row.get("GAIN") else {
            panic!("expected Complex32 fixed-array default");
        };
        assert_eq!(gain.shape(), &[2]);
        assert_eq!(gain[[0]], Complex32::new(0.0, 0.0));
    }
}
