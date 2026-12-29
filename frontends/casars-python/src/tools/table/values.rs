// SPDX-License-Identifier: LGPL-3.0-or-later
//! A table's cells and keywords as casatools hands them to Python.
//!
//! casatools promotes on the way out: integer cells and columns become
//! `int64`, real ones `float64`, complex ones `complex128`, as probed in
//! CASA 6.7.6.14 (`tools/casa-compat/table_tool_oracle.py`). Arrays keep
//! casacore's axis order, and a column's rows come last
//! ([`stack_rows`]). A table keyword is the path of its table, written
//! `Table: <absolute path>`.

use std::path::Path;

use casa_core::{ArrayValue, PrimitiveType, RecordValue, ScalarValue, Value};
use casa_tables::add_directory;
use num_complex::Complex64;

use super::state::Fail;
use crate::convert::value::CasaValue;

fn complex32(value: num_complex::Complex32) -> Complex64 {
    Complex64::new(f64::from(value.re), f64::from(value.im))
}

/// An array cell as casatools returns it, without a trailing row axis.
pub(super) fn array(array: &ArrayValue) -> CasaValue {
    promoted(std::slice::from_ref(array), array.shape().to_vec())
        .expect("a single cell always conforms")
}

fn nonconforming() -> Fail {
    Fail::Runtime(
        "Table DataManager error: Internal error: StManIndArray::get/put shapes not conforming"
            .into(),
    )
}

/// Stack uniform cells with rows last, so row `r` is `result[:, :, r]` for
/// a two-dimensional cell. Check all shapes before sizing the output.
pub(super) fn stack_rows(cells: &[ArrayValue]) -> Result<CasaValue, Fail> {
    let first = cells.first().ok_or_else(nonconforming)?;
    if cells[1..].iter().any(|cell| cell.shape() != first.shape()) {
        return Err(nonconforming());
    }
    let mut shape = first.shape().to_vec();
    shape.push(cells.len());
    promoted(cells, shape)
}

/// Convert straight into one buffer for the Python result. Each
/// cell's transpose iterates in Fortran order even for non-contiguous cells.
fn promoted(cells: &[ArrayValue], shape: Vec<usize>) -> Result<CasaValue, Fail> {
    let len = cells[0]
        .len()
        .checked_mul(cells.len())
        .ok_or_else(nonconforming)?;
    macro_rules! convert {
        ($source:ident, $output:ident $(, $promote:expr)?) => {{
            let mut values = Vec::with_capacity(len);
            for cell in cells {
                let ArrayValue::$source(row) = cell else {
                    return Err(nonconforming());
                };
                values.extend(row.t().iter().cloned()$(.map($promote))?);
            }
            CasaValue::$output { shape, values }
        }};
    }
    Ok(match &cells[0] {
        ArrayValue::Bool(_) => convert!(Bool, Bools),
        ArrayValue::UInt8(_) => convert!(UInt8, Ints, i64::from),
        ArrayValue::UInt16(_) => convert!(UInt16, Ints, i64::from),
        ArrayValue::UInt32(_) => convert!(UInt32, Ints, i64::from),
        ArrayValue::Int16(_) => convert!(Int16, Ints, i64::from),
        ArrayValue::Int32(_) => convert!(Int32, Ints, i64::from),
        ArrayValue::Int64(_) => convert!(Int64, Ints),
        ArrayValue::Float32(_) => convert!(Float32, Floats, f64::from),
        ArrayValue::Float64(_) => convert!(Float64, Floats),
        ArrayValue::Complex32(_) => convert!(Complex32, Complexes, complex32),
        ArrayValue::Complex64(_) => convert!(Complex64, Complexes),
        ArrayValue::String(_) => convert!(String, TextArray),
    })
}

/// A cell or keyword value; `owner` is the table directory a table keyword
/// is relative to.
pub(crate) fn value(value: &Value, owner: &Path) -> CasaValue {
    match value {
        Value::Scalar(scalar) => CasaValue::from_scalar(scalar),
        Value::Array(cells) => array(cells),
        Value::Record(fields) => record(fields, owner),
        Value::TableRef(stored) => {
            let stored = stored.strip_prefix("Table: ").unwrap_or(stored);
            CasaValue::Text(format!(
                "Table: {}",
                add_directory(stored, owner).to_string_lossy()
            ))
        }
    }
}

/// A record as a `dict` whose keys are sorted, as casatools sorts them.
pub(crate) fn record(fields: &RecordValue, owner: &Path) -> CasaValue {
    CasaValue::record(
        fields
            .fields()
            .iter()
            .map(|field| (field.name.clone(), value(&field.value, owner))),
    )
}

/// An empty typed array of `shape` (whose product is `0`).
pub(super) fn empty_array_of(data_type: Option<PrimitiveType>, shape: Vec<usize>) -> CasaValue {
    match data_type {
        Some(PrimitiveType::String) => CasaValue::TextArray {
            shape,
            values: Vec::new(),
        },
        Some(PrimitiveType::Complex32 | PrimitiveType::Complex64) => CasaValue::Complexes {
            shape,
            values: Vec::new(),
        },
        Some(PrimitiveType::Float32 | PrimitiveType::Float64) => CasaValue::Floats {
            shape,
            values: Vec::new(),
        },
        Some(PrimitiveType::Bool) | None => CasaValue::Bools {
            shape,
            values: Vec::new(),
        },
        Some(_) => CasaValue::Ints {
            shape,
            values: Vec::new(),
        },
    }
}

/// A column of no rows: an empty array of the column's type, whatever its
/// cells' shape.
pub(super) fn empty_column(data_type: Option<PrimitiveType>) -> CasaValue {
    empty_array_of(data_type, vec![0])
}

/// The scalar cells of a column as one array, as `getcol` returns them.
pub(super) fn scalar_column(cells: Vec<ScalarValue>) -> CasaValue {
    let rows = vec![cells.len()];
    match cells.first() {
        None => CasaValue::Bools {
            shape: vec![0],
            values: Vec::new(),
        },
        Some(ScalarValue::Bool(_)) => CasaValue::Bools {
            shape: rows,
            values: cells
                .iter()
                .map(|cell| matches!(cell, ScalarValue::Bool(true)))
                .collect(),
        },
        Some(ScalarValue::String(_)) => CasaValue::TextArray {
            shape: rows,
            values: cells.iter().map(string_of).collect(),
        },
        Some(ScalarValue::Complex32(_) | ScalarValue::Complex64(_)) => CasaValue::Complexes {
            shape: rows,
            values: cells
                .iter()
                .map(|cell| match CasaValue::from_scalar(cell) {
                    CasaValue::Complex(value) => value,
                    _ => Complex64::new(0.0, 0.0),
                })
                .collect(),
        },
        Some(
            ScalarValue::UInt8(_)
            | ScalarValue::UInt16(_)
            | ScalarValue::UInt32(_)
            | ScalarValue::Int16(_)
            | ScalarValue::Int32(_)
            | ScalarValue::Int64(_),
        ) => CasaValue::Ints {
            shape: rows,
            values: cells
                .iter()
                .map(|cell| match CasaValue::from_scalar(cell) {
                    CasaValue::Int(value) => value,
                    _ => 0,
                })
                .collect(),
        },
        Some(ScalarValue::Float32(_) | ScalarValue::Float64(_)) => CasaValue::Floats {
            shape: rows,
            values: cells
                .iter()
                .map(|cell| match CasaValue::from_scalar(cell) {
                    CasaValue::Float(value) => value,
                    _ => 0.0,
                })
                .collect(),
        },
    }
}

fn string_of(cell: &ScalarValue) -> String {
    match cell {
        ScalarValue::String(text) => text.clone(),
        _ => String::new(),
    }
}
