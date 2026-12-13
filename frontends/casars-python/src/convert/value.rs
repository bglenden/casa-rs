// SPDX-License-Identifier: LGPL-3.0-or-later
//! Values CASA's tools return: casatools' `record` and `variant` results,
//! built without the GIL and converted to Python once a call is done.
//!
//! casatools hands records to Python as `dict`s whose keys are sorted (its
//! records are `std::map`s), so [`CasaValue::record`] sorts them; arrays
//! become NumPy arrays, real ones of `float64`, complex ones of `complex128`
//! and string ones of NumPy's unicode type, as casatools returns them.
//! [`CasaValue::from_record`] converts a casacore record built in Rust.

use casa_core::{ArrayValue, RecordValue, ScalarValue, Value};
use ndarray::{ArrayD, IxDyn, ShapeBuilder};
use num_complex::Complex64;
use numpy::IntoPyArray;
use pyo3::prelude::*;
use pyo3::types::{PyComplex, PyDict, PyList, PyTuple};

use super::Variant;

/// A value a CASA tool returns.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum CasaValue {
    /// A `bool`.
    Bool(bool),
    /// An `int`.
    Int(i64),
    /// A `float`.
    Float(f64),
    /// A `complex`.
    Complex(Complex64),
    /// A `str`.
    Text(String),
    /// A NumPy `float64` array of `shape`, its values in Fortran (column-major)
    /// order, as casacore arrays hold them.
    Floats { shape: Vec<usize>, values: Vec<f64> },
    /// A NumPy `complex128` array of `shape`, in Fortran order.
    Complexes {
        shape: Vec<usize>,
        values: Vec<Complex64>,
    },
    /// A NumPy unicode array.
    Texts(Vec<String>),
    /// A NumPy `int64` array of `shape`, its values in Fortran order.
    Ints { shape: Vec<usize>, values: Vec<i64> },
    /// A NumPy `bool` array of `shape`, in Fortran order.
    Bools {
        shape: Vec<usize>,
        values: Vec<bool>,
    },
    /// A NumPy unicode array of `shape`, in Fortran order.
    TextArray {
        shape: Vec<usize>,
        values: Vec<String>,
    },
    /// A Python `list`.
    List(Vec<CasaValue>),
    /// A Python `tuple`.
    Tuple(Vec<CasaValue>),
    /// A `dict` with sorted keys.
    Record(Vec<(String, CasaValue)>),
}

impl CasaValue {
    /// A record of `fields`, sorted by key as casatools sorts them.
    pub(crate) fn record(fields: impl IntoIterator<Item = (impl Into<String>, CasaValue)>) -> Self {
        let mut fields = fields
            .into_iter()
            .map(|(key, value)| (key.into(), value))
            .collect::<Vec<_>>();
        fields.sort_by(|left, right| left.0.cmp(&right.0));
        Self::Record(fields)
    }

    /// The empty record `{}`: what CASA's tools return for a failure they
    /// log.
    pub(crate) fn empty_record() -> Self {
        Self::Record(Vec::new())
    }

    /// A one-dimensional `float64` array.
    pub(crate) fn floats(values: Vec<f64>) -> Self {
        Self::Floats {
            shape: vec![values.len()],
            values,
        }
    }

    /// An argument as CASA hands a record field back (`me.getvalue`).
    pub(crate) fn from_variant(value: &Variant) -> Self {
        match value {
            Variant::Empty => Self::List(Vec::new()),
            Variant::Bool(flag) => Self::Bool(*flag),
            Variant::Number(number) => Self::Float(*number),
            Variant::Text(text) | Variant::Other(text) => Self::Text(text.clone()),
            Variant::Texts(texts) => Self::Texts(texts.clone()),
            Variant::Numbers(numbers) => Self::floats(numbers.clone()),
            Variant::Complex(value) => Self::Complex(*value),
            Variant::Complexes(values) => Self::Complexes {
                shape: vec![values.len()],
                values: values.clone(),
            },
            Variant::ComplexArray { shape, values } => Self::Complexes {
                shape: shape.clone(),
                values: values.clone(),
            },
            Variant::Array { shape, values } => Self::Floats {
                shape: shape.clone(),
                values: values.clone(),
            },
            Variant::Record(record) => Self::record(
                record
                    .iter()
                    .map(|(key, value)| (key.clone(), Self::from_variant(value))),
            ),
        }
    }

    /// A casacore record as casatools hands it to Python: its fields sorted
    /// by key, its arrays as NumPy arrays (integer arrays as `float64`).
    pub(crate) fn from_record(record: &RecordValue) -> Self {
        Self::record(
            record
                .fields()
                .iter()
                .map(|field| (field.name.clone(), Self::from_value(&field.value))),
        )
    }

    /// A tool parameter record that must preserve integer arrays on round trips.
    pub(crate) fn parameter_record(record: &RecordValue) -> Self {
        Self::record(record.fields().iter().map(|field| {
            let value = match &field.value {
                Value::Array(ArrayValue::Int32(a)) => Self::Ints {
                    shape: a.shape().to_vec(),
                    values: a.t().iter().copied().map(i64::from).collect(),
                },
                Value::Array(ArrayValue::Int64(a)) => Self::Ints {
                    shape: a.shape().to_vec(),
                    values: a.t().iter().copied().collect(),
                },
                Value::Record(child) => Self::parameter_record(child),
                other => Self::from_value(other),
            };
            (field.name.clone(), value)
        }))
    }

    /// A casacore value; see [`Self::from_record`].
    pub(crate) fn from_value(value: &Value) -> Self {
        match value {
            Value::Scalar(scalar) => Self::from_scalar(scalar),
            Value::Array(array) => Self::from_array(array),
            Value::Record(record) => Self::from_record(record),
            // casatools hands a table keyword to Python as its path.
            Value::TableRef(path) => Self::Text(path.clone()),
        }
    }

    /// A casacore scalar: any integer type becomes an `int`, any real type a
    /// `float`.
    pub(crate) fn from_scalar(scalar: &ScalarValue) -> Self {
        match scalar {
            ScalarValue::Bool(flag) => Self::Bool(*flag),
            ScalarValue::UInt8(value) => Self::Int(i64::from(*value)),
            ScalarValue::UInt16(value) => Self::Int(i64::from(*value)),
            ScalarValue::UInt32(value) => Self::Int(i64::from(*value)),
            ScalarValue::Int16(value) => Self::Int(i64::from(*value)),
            ScalarValue::Int32(value) => Self::Int(i64::from(*value)),
            ScalarValue::Int64(value) => Self::Int(*value),
            ScalarValue::Float32(value) => Self::Float(f64::from(*value)),
            ScalarValue::Float64(value) => Self::Float(*value),
            ScalarValue::Complex32(value) => {
                Self::Complex(Complex64::new(f64::from(value.re), f64::from(value.im)))
            }
            ScalarValue::Complex64(value) => Self::Complex(*value),
            ScalarValue::String(text) => Self::Text(text.clone()),
        }
    }

    fn from_array(array: &ArrayValue) -> Self {
        /// Fortran order: the transpose's logical order.
        fn fortran<T: Copy, U>(
            array: &ArrayD<T>,
            convert: impl Fn(T) -> U,
        ) -> (Vec<usize>, Vec<U>) {
            (
                array.shape().to_vec(),
                array.t().iter().map(|value| convert(*value)).collect(),
            )
        }
        let floats = |(shape, values)| Self::Floats { shape, values };
        match array {
            ArrayValue::Bool(values) => {
                Self::List(values.t().iter().map(|flag| Self::Bool(*flag)).collect())
            }
            ArrayValue::UInt8(values) => floats(fortran(values, f64::from)),
            ArrayValue::UInt16(values) => floats(fortran(values, f64::from)),
            ArrayValue::UInt32(values) => floats(fortran(values, f64::from)),
            ArrayValue::Int16(values) => floats(fortran(values, f64::from)),
            ArrayValue::Int32(values) => floats(fortran(values, f64::from)),
            ArrayValue::Int64(values) => floats(fortran(values, |value| value as f64)),
            ArrayValue::Float32(values) => floats(fortran(values, f64::from)),
            ArrayValue::Float64(values) => floats(fortran(values, |value| value)),
            ArrayValue::Complex32(values) => {
                let (shape, values) = fortran(values, |value| {
                    Complex64::new(f64::from(value.re), f64::from(value.im))
                });
                Self::Complexes { shape, values }
            }
            ArrayValue::Complex64(values) => {
                let (shape, values) = fortran(values, |value| value);
                Self::Complexes { shape, values }
            }
            ArrayValue::String(texts) => Self::Texts(texts.t().iter().cloned().collect()),
        }
    }

    /// A quantity record `{'unit': unit, 'value': value}`.
    pub(crate) fn quantity(value: f64, unit: impl Into<String>) -> Self {
        Self::record([
            ("unit", Self::Text(unit.into())),
            ("value", Self::Float(value)),
        ])
    }

    /// The value as a Python object.
    pub(crate) fn into_python(self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        Ok(match self {
            Self::Bool(flag) => flag.into_pyobject(py)?.to_owned().into_any().unbind(),
            Self::Int(value) => value.into_pyobject(py)?.into_any().unbind(),
            Self::Float(value) => value.into_pyobject(py)?.into_any().unbind(),
            Self::Complex(value) => PyComplex::from_doubles(py, value.re, value.im)
                .into_any()
                .unbind(),
            Self::Text(text) => text.into_pyobject(py)?.into_any().unbind(),
            Self::Floats { shape, values } => into_fortran_pyarray(py, shape, values)?.unbind(),
            Self::Complexes { shape, values } => into_fortran_pyarray(py, shape, values)?.unbind(),
            Self::Ints { shape, values } => into_fortran_pyarray(py, shape, values)?.unbind(),
            Self::Bools { shape, values } => into_fortran_pyarray(py, shape, values)?.unbind(),
            Self::Texts(texts) => {
                let keywords = PyDict::new(py);
                keywords.set_item("dtype", "str")?;
                py.import("numpy")?
                    .call_method("array", (PyList::new(py, texts)?,), Some(&keywords))?
                    .unbind()
            }
            Self::TextArray { shape, values } => {
                let numpy = py.import("numpy")?;
                let keywords = PyDict::new(py);
                let dtype = if values.is_empty()
                    || (values.iter().any(String::is_empty)
                        && values.iter().all(|text| text.chars().count() <= 5))
                {
                    // The CASA record converter reserves five characters for
                    // an empty string before it creates the NumPy array.
                    "U5"
                } else {
                    "str"
                };
                keywords.set_item("dtype", dtype)?;
                let flat =
                    numpy.call_method("array", (PyList::new(py, values)?,), Some(&keywords))?;
                let order = PyDict::new(py);
                order.set_item("order", "F")?;
                flat.call_method("reshape", (shape,), Some(&order))?
                    .unbind()
            }
            Self::List(items) => {
                let items = items
                    .into_iter()
                    .map(|item| item.into_python(py))
                    .collect::<PyResult<Vec<_>>>()?;
                PyList::new(py, items)?.into_any().unbind()
            }
            Self::Tuple(items) => {
                let items = items
                    .into_iter()
                    .map(|item| item.into_python(py))
                    .collect::<PyResult<Vec<_>>>()?;
                PyTuple::new(py, items)?.into_any().unbind()
            }
            Self::Record(fields) => {
                let dict = PyDict::new(py);
                for (key, value) in fields {
                    dict.set_item(key, value.into_python(py)?)?;
                }
                dict.into_any().unbind()
            }
        })
    }
}

/// `values`, in Fortran order, as a NumPy array of `shape` without copying.
fn into_fortran_pyarray<'py, T: numpy::Element>(
    py: Python<'py>,
    mut shape: Vec<usize>,
    values: Vec<T>,
) -> PyResult<Bound<'py, PyAny>> {
    use numpy::PyArrayMethods;
    let len = values.len();
    let flat = values.into_pyarray(py);
    if shape.len() == 1 && shape[0] == len {
        return Ok(flat.into_any());
    }
    shape.reverse();
    flat.reshape(shape)?.getattr("T")
}

/// `values`, in Fortran order, as an array of `shape`.
#[allow(dead_code)]
pub(crate) fn fortran_array<T>(shape: Vec<usize>, values: Vec<T>) -> PyResult<ArrayD<T>> {
    ArrayD::from_shape_vec(IxDyn(&shape).f(), values).map_err(|error| {
        pyo3::exceptions::PyRuntimeError::new_err(format!("array of shape {shape:?}: {error}"))
    })
}

/// `value` as a C++ `ostream` writes a `double` by default.
pub(crate) use casa_core::quanta::casacore::stream_double;

#[cfg(test)]
mod tests {
    use super::CasaValue;

    #[test]
    fn records_sort_their_keys_as_casatools_does() {
        let record = CasaValue::record([
            ("type", CasaValue::Text("epoch".into())),
            ("m0", CasaValue::quantity(1.0, "d")),
            ("refer", CasaValue::Text("UTC".into())),
        ]);
        let CasaValue::Record(fields) = record else {
            panic!("a record");
        };
        let keys = fields
            .iter()
            .map(|(key, _)| key.as_str())
            .collect::<Vec<_>>();
        assert_eq!(keys, ["m0", "refer", "type"]);
        let CasaValue::Record(quantity) = &fields[0].1 else {
            panic!("a quantity record");
        };
        assert_eq!(quantity[0].0, "unit");
        assert_eq!(quantity[1].0, "value");
    }
}
