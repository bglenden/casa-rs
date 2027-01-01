// SPDX-License-Identifier: LGPL-3.0-or-later
//! Total-order canonical encoding of casacore table rows for exact ASDM
//! deduplication and composite primary-key conflict detection.

use casa_core::{ArrayValue, RecordValue, ScalarValue, Value};
use casa_tables::TableSchema;

/// Deterministic canonical byte encoding of a cell, key slice, or row.
///
/// Floating-point `-0.0` is normalized to `+0.0` and all `NaN` payloads share
/// one canonical bit pattern so `Eq`, `Ord`, and `Hash` are exact and total.
/// Undefined optional cells (`None`) are encoded distinctly from defined empty
/// values, and array shapes are included before element payloads.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(super) struct CanonicalBytes(Vec<u8>);

impl CanonicalBytes {
    pub(super) fn from_columns<'a>(
        row: &RecordValue,
        columns: impl IntoIterator<Item = &'a str>,
    ) -> Self {
        let mut buf = Vec::new();
        for name in columns {
            encode_option_value(&mut buf, row.get(name));
        }
        Self(buf)
    }

    pub(super) fn from_row_excluding(
        row: &RecordValue,
        schema: &TableSchema,
        excluded: &[&str],
    ) -> (Self, usize) {
        let mut buf = Vec::new();
        let mut count = 0usize;
        for col in schema.columns() {
            let name = col.name();
            if excluded.contains(&name) {
                continue;
            }
            count += 1;
            encode_option_value(&mut buf, row.get(name));
        }
        (Self(buf), count)
    }

    pub(super) fn from_full_row(row: &RecordValue, schema: &TableSchema) -> Self {
        Self::from_row_excluding(row, schema, &[]).0
    }

    pub(super) fn push_u8(&mut self, value: u8) {
        self.0.push(value);
    }

    pub(super) fn push_bool(&mut self, value: bool) {
        self.0.push(u8::from(value));
    }

    pub(super) fn push_i32(&mut self, value: i32) {
        self.0.extend_from_slice(&value.to_le_bytes());
    }

    pub(super) fn push_u32(&mut self, value: u32) {
        self.0.extend_from_slice(&value.to_le_bytes());
    }

    pub(super) fn push_str(&mut self, value: &str) {
        push_str(&mut self.0, value);
    }

    pub(super) fn push_shape(&mut self, shape: &[usize]) {
        push_shape(&mut self.0, shape);
    }
}

fn encode_option_value(buf: &mut Vec<u8>, value: Option<&Value>) {
    match value {
        None => buf.push(0),
        Some(v) => {
            buf.push(1);
            encode_value(buf, v);
        }
    }
}

fn encode_value(buf: &mut Vec<u8>, value: &Value) {
    match value {
        Value::Scalar(s) => {
            buf.push(10);
            encode_scalar(buf, s);
        }
        Value::Array(a) => {
            buf.push(11);
            encode_array(buf, a);
        }
        Value::Record(r) => {
            buf.push(12);
            push_len(buf, r.fields().len());
            for field in r.fields() {
                push_str(buf, &field.name);
                encode_value(buf, &field.value);
            }
        }
        Value::TableRef(path) => {
            buf.push(13);
            push_str(buf, path);
        }
    }
}

fn encode_scalar(buf: &mut Vec<u8>, scalar: &ScalarValue) {
    match scalar {
        ScalarValue::Bool(v) => {
            buf.push(1);
            buf.push(u8::from(*v));
        }
        ScalarValue::UInt8(v) => {
            buf.push(2);
            buf.push(*v);
        }
        ScalarValue::Int16(v) => {
            buf.push(3);
            buf.extend_from_slice(&v.to_le_bytes());
        }
        ScalarValue::UInt16(v) => {
            buf.push(4);
            buf.extend_from_slice(&v.to_le_bytes());
        }
        ScalarValue::Int32(v) => {
            buf.push(5);
            buf.extend_from_slice(&v.to_le_bytes());
        }
        ScalarValue::UInt32(v) => {
            buf.push(6);
            buf.extend_from_slice(&v.to_le_bytes());
        }
        ScalarValue::Int64(v) => {
            buf.push(7);
            buf.extend_from_slice(&v.to_le_bytes());
        }
        ScalarValue::Float32(v) => {
            buf.push(8);
            buf.extend_from_slice(&canonical_f32(*v).to_le_bytes());
        }
        ScalarValue::Float64(v) => {
            buf.push(9);
            buf.extend_from_slice(&canonical_f64(*v).to_le_bytes());
        }
        ScalarValue::Complex32(v) => {
            buf.push(10);
            buf.extend_from_slice(&canonical_f32(v.re).to_le_bytes());
            buf.extend_from_slice(&canonical_f32(v.im).to_le_bytes());
        }
        ScalarValue::Complex64(v) => {
            buf.push(11);
            buf.extend_from_slice(&canonical_f64(v.re).to_le_bytes());
            buf.extend_from_slice(&canonical_f64(v.im).to_le_bytes());
        }
        ScalarValue::String(s) => {
            buf.push(12);
            push_str(buf, s);
        }
    }
}

fn encode_array(buf: &mut Vec<u8>, array: &ArrayValue) {
    macro_rules! encode_typed {
        ($tag:expr, $arr:expr, $write:expr) => {{
            buf.push($tag);
            push_shape(buf, $arr.shape());
            for item in $arr.iter() {
                $write(buf, item);
            }
        }};
    }
    match array {
        ArrayValue::Bool(a) => {
            encode_typed!(1, a, |b: &mut Vec<u8>, v: &bool| b.push(u8::from(*v)))
        }
        ArrayValue::UInt8(a) => encode_typed!(2, a, |b: &mut Vec<u8>, v: &u8| b.push(*v)),
        ArrayValue::Int16(a) => {
            encode_typed!(3, a, |b: &mut Vec<u8>, v: &i16| b
                .extend_from_slice(&v.to_le_bytes()))
        }
        ArrayValue::UInt16(a) => {
            encode_typed!(4, a, |b: &mut Vec<u8>, v: &u16| b
                .extend_from_slice(&v.to_le_bytes()))
        }
        ArrayValue::Int32(a) => {
            encode_typed!(5, a, |b: &mut Vec<u8>, v: &i32| b
                .extend_from_slice(&v.to_le_bytes()))
        }
        ArrayValue::UInt32(a) => {
            encode_typed!(6, a, |b: &mut Vec<u8>, v: &u32| b
                .extend_from_slice(&v.to_le_bytes()))
        }
        ArrayValue::Int64(a) => {
            encode_typed!(7, a, |b: &mut Vec<u8>, v: &i64| b
                .extend_from_slice(&v.to_le_bytes()))
        }
        ArrayValue::Float32(a) => encode_typed!(8, a, |b: &mut Vec<u8>, v: &f32| {
            b.extend_from_slice(&canonical_f32(*v).to_le_bytes())
        }),
        ArrayValue::Float64(a) => encode_typed!(9, a, |b: &mut Vec<u8>, v: &f64| {
            b.extend_from_slice(&canonical_f64(*v).to_le_bytes())
        }),
        ArrayValue::Complex32(a) => {
            encode_typed!(10, a, |b: &mut Vec<u8>, v: &num_complex::Complex32| {
                b.extend_from_slice(&canonical_f32(v.re).to_le_bytes());
                b.extend_from_slice(&canonical_f32(v.im).to_le_bytes());
            })
        }
        ArrayValue::Complex64(a) => {
            encode_typed!(11, a, |b: &mut Vec<u8>, v: &num_complex::Complex64| {
                b.extend_from_slice(&canonical_f64(v.re).to_le_bytes());
                b.extend_from_slice(&canonical_f64(v.im).to_le_bytes());
            })
        }
        ArrayValue::String(a) => encode_typed!(12, a, |b: &mut Vec<u8>, v: &String| push_str(b, v)),
    }
}

fn push_len(buf: &mut Vec<u8>, len: usize) {
    buf.extend_from_slice(&(len as u64).to_le_bytes());
}

fn push_shape(buf: &mut Vec<u8>, shape: &[usize]) {
    push_len(buf, shape.len());
    for &dim in shape {
        push_len(buf, dim);
    }
}

fn push_str(buf: &mut Vec<u8>, s: &str) {
    push_len(buf, s.len());
    buf.extend_from_slice(s.as_bytes());
}

fn canonical_f32(v: f32) -> u32 {
    if v.is_nan() {
        f32::NAN.to_bits()
    } else if v == 0.0 {
        0.0f32.to_bits()
    } else {
        v.to_bits()
    }
}

fn canonical_f64(v: f64) -> u64 {
    if v.is_nan() {
        f64::NAN.to_bits()
    } else if v == 0.0 {
        0.0f64.to_bits()
    } else {
        v.to_bits()
    }
}

#[cfg(test)]
mod tests {
    use casa_core::{ArrayValue, PrimitiveType, RecordField, RecordValue, ScalarValue, Value};
    use casa_tables::{ColumnSchema, TableSchema};
    use ndarray::{ArrayD, IxDyn};

    use super::CanonicalBytes;

    #[test]
    fn normalizes_signed_zero_and_nan_payloads() {
        let schema = TableSchema::new(vec![
            ColumnSchema::scalar("f32", PrimitiveType::Float32),
            ColumnSchema::scalar("f64", PrimitiveType::Float64),
            ColumnSchema::scalar("c64", PrimitiveType::Complex64),
        ])
        .unwrap();
        let nan_a = f64::from_bits(0x7ff8_0000_0000_0001);
        let nan_b = f64::from_bits(0xfff8_0000_0000_0042);
        let row_a = RecordValue::new(vec![
            RecordField::new("f32", Value::Scalar(ScalarValue::Float32(-0.0))),
            RecordField::new("f64", Value::Scalar(ScalarValue::Float64(nan_a))),
            RecordField::new(
                "c64",
                Value::Scalar(ScalarValue::Complex64(num_complex::Complex64::new(
                    -0.0, nan_a,
                ))),
            ),
        ]);
        let row_b = RecordValue::new(vec![
            RecordField::new("f32", Value::Scalar(ScalarValue::Float32(0.0))),
            RecordField::new("f64", Value::Scalar(ScalarValue::Float64(nan_b))),
            RecordField::new(
                "c64",
                Value::Scalar(ScalarValue::Complex64(num_complex::Complex64::new(
                    0.0, nan_b,
                ))),
            ),
        ]);
        assert_eq!(
            CanonicalBytes::from_full_row(&row_a, &schema),
            CanonicalBytes::from_full_row(&row_b, &schema)
        );
    }

    #[test]
    fn distinguishes_undefined_cells_empty_arrays_and_shapes() {
        let schema = TableSchema::new(vec![ColumnSchema::array_variable(
            "arr",
            PrimitiveType::Int32,
            None,
        )])
        .unwrap();
        let undef = RecordValue::default();
        let empty = RecordValue::new(vec![RecordField::new(
            "arr",
            Value::Array(ArrayValue::Int32(
                ArrayD::from_shape_vec(IxDyn(&[0]), vec![]).unwrap(),
            )),
        )]);
        let flat = RecordValue::new(vec![RecordField::new(
            "arr",
            Value::Array(ArrayValue::Int32(
                ArrayD::from_shape_vec(IxDyn(&[2]), vec![1, 2]).unwrap(),
            )),
        )]);
        let mat = RecordValue::new(vec![RecordField::new(
            "arr",
            Value::Array(ArrayValue::Int32(
                ArrayD::from_shape_vec(IxDyn(&[1, 2]), vec![1, 2]).unwrap(),
            )),
        )]);
        let k_undef = CanonicalBytes::from_full_row(&undef, &schema);
        let k_empty = CanonicalBytes::from_full_row(&empty, &schema);
        let k_flat = CanonicalBytes::from_full_row(&flat, &schema);
        let k_mat = CanonicalBytes::from_full_row(&mat, &schema);
        assert_ne!(k_undef, k_empty);
        assert_ne!(k_flat, k_mat);
    }
}
