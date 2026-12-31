// SPDX-License-Identifier: LGPL-3.0-or-later
//! The bytes of one IncrementalStMan cell, a scalar or a fixed-shape array,
//! as casacore's `ISMColumn` writes and reads them.
//!
//! A cell of `nrelem` elements is its elements in canonical form, in storage
//! (Fortran) order ([`cell_elements`](super::super::cell_elements)): Bools
//! bit-packed from the cell's first byte (`Conversion::boolToBit`), other
//! fixed-width types at their canonical size in the file's byte order, and
//! strings as `ISMColumn::fromString` lays them out. A scalar is a cell of
//! one element, so a one-element array is stored exactly as a scalar of its
//! type.

use std::iter::repeat_n;

use casa_core::{ArrayValue, Value};
use ndarray::{ArrayD, IxDyn, ShapeBuilder};

pub(super) use super::super::cell_elements::Cell;
use super::super::cell_elements::{Canonical, Element, encode_fixed_cell, for_each_element};
use super::{CasacoreDataType, ColumnRawData, StorageError, ism_element_size, read_ism_string};

/// Verify that `cell` matches `data_type` and `nrelem` (no silent zeroing,
/// truncation, or zero-padding on mistyped/wrong-shape cells).
fn validate_cell(
    cell: Cell<'_>,
    data_type: CasacoreDataType,
    nrelem: usize,
) -> Result<(), StorageError> {
    use casa_core::PrimitiveType;
    let expected = match data_type {
        CasacoreDataType::TpBool => PrimitiveType::Bool,
        CasacoreDataType::TpUChar => PrimitiveType::UInt8,
        CasacoreDataType::TpShort => PrimitiveType::Int16,
        CasacoreDataType::TpUShort => PrimitiveType::UInt16,
        CasacoreDataType::TpInt => PrimitiveType::Int32,
        CasacoreDataType::TpUInt => PrimitiveType::UInt32,
        CasacoreDataType::TpInt64 => PrimitiveType::Int64,
        CasacoreDataType::TpFloat => PrimitiveType::Float32,
        CasacoreDataType::TpDouble => PrimitiveType::Float64,
        CasacoreDataType::TpComplex => PrimitiveType::Complex32,
        CasacoreDataType::TpDComplex => PrimitiveType::Complex64,
        CasacoreDataType::TpString => PrimitiveType::String,
        _ => {
            return Err(StorageError::FormatMismatch(format!(
                "unsupported ISM cell data type: {data_type:?}"
            )));
        }
    };
    match cell {
        Cell::Undefined => Ok(()),
        Cell::Scalar(scalar) => {
            if nrelem != 1 {
                return Err(StorageError::FormatMismatch(format!(
                    "ISM scalar value passed to {nrelem}-element column ({data_type:?})"
                )));
            }
            if scalar.primitive_type() != expected {
                return Err(StorageError::FormatMismatch(format!(
                    "ISM scalar type mismatch: expected {expected:?}, got {:?}",
                    scalar.primitive_type()
                )));
            }
            Ok(())
        }
        Cell::Array(array) => {
            let actual = array.primitive_type();
            if actual != expected {
                return Err(StorageError::FormatMismatch(format!(
                    "ISM array element type mismatch: expected {expected:?}, got {actual:?}"
                )));
            }
            let len = array.len();
            if len != nrelem {
                return Err(StorageError::FormatMismatch(format!(
                    "ISM direct array element count mismatch: expected {nrelem}, got {len}"
                )));
            }
            Ok(())
        }
    }
}

/// The canonical bytes of `cell` in a column of `nrelem` elements of type
/// `data_type`; an undefined cell encodes as zeros or empty strings.
///
/// Rejects mistyped cells, wrong-length arrays, unsupported types, and strings
/// exceeding `max_length` (when `max_length > 0`).
pub(super) fn encode_cell(
    cell: Cell<'_>,
    data_type: CasacoreDataType,
    nrelem: usize,
    max_length: u32,
    big_endian: bool,
) -> Result<Vec<u8>, StorageError> {
    validate_cell(cell, data_type, nrelem)?;
    match data_type {
        CasacoreDataType::TpBool => {
            let mut bytes = vec![0u8; nrelem.div_ceil(8)];
            for_each_element::<bool>(cell, nrelem, |index, &element| {
                if element {
                    bytes[index / 8] |= 1 << (index % 8);
                }
            });
            Ok(bytes)
        }
        CasacoreDataType::TpString => encode_strings(cell, nrelem, max_length, big_endian),
        _ => {
            let byte_len = ism_element_size(data_type)
                .checked_mul(nrelem)
                .ok_or_else(|| {
                    StorageError::FormatMismatch("ISM cell byte length overflow".into())
                })?;
            let mut bytes = vec![0u8; byte_len];
            encode_fixed_cell(&mut bytes, cell, data_type, nrelem, big_endian);
            Ok(bytes)
        }
    }
}

/// Check that every string element in an indirect string array satisfies `max_length`.
pub(super) fn check_string_array_max_length(
    value: &Value,
    max_length: u32,
) -> Result<(), StorageError> {
    if max_length == 0 {
        return Ok(());
    }
    let max_len = max_length as usize;
    if let Value::Array(ArrayValue::String(arr)) = value {
        for s in arr {
            if s.len() > max_len {
                return Err(StorageError::FormatMismatch(format!(
                    "ISM string value of {} bytes exceeds max_length {max_len}",
                    s.len()
                )));
            }
        }
    }
    Ok(())
}

/// Strings as `ISMColumn::fromString` writes them: a length that includes
/// itself, then each string. One string is its bytes after the length
/// (`[4 + len][bytes]`, the layout of a scalar); several are each preceded
/// by their own length.
fn encode_strings(
    cell: Cell<'_>,
    nrelem: usize,
    max_length: u32,
    big_endian: bool,
) -> Result<Vec<u8>, StorageError> {
    let encode_len = |length: usize| -> Result<[u8; 4], StorageError> {
        let length = u32::try_from(length).map_err(|_| {
            StorageError::FormatMismatch(format!("ISM string length {length} exceeds u32"))
        })?;
        Ok(if big_endian {
            length.to_be_bytes()
        } else {
            length.to_le_bytes()
        })
    };
    let check_max = |s: &str| -> Result<(), StorageError> {
        if max_length > 0 && s.len() > max_length as usize {
            return Err(StorageError::FormatMismatch(format!(
                "ISM string value of {} bytes exceeds max_length {max_length}",
                s.len()
            )));
        }
        Ok(())
    };
    if nrelem == 1 {
        let mut string = "";
        for_each_element::<String>(cell, 1, |_, element| string = element.as_str());
        check_max(string)?;
        let total = 4usize
            .checked_add(string.len())
            .ok_or_else(|| StorageError::FormatMismatch("ISM string length overflow".into()))?;
        let mut bytes = Vec::with_capacity(total);
        bytes.extend_from_slice(&encode_len(total)?);
        bytes.extend_from_slice(string.as_bytes());
        return Ok(bytes);
    }
    let mut strings = vec![""; nrelem];
    for_each_element::<String>(cell, nrelem, |index, element| {
        strings[index] = element.as_str();
    });
    let mut total = 4usize;
    for &string in &strings {
        check_max(string)?;
        total = total
            .checked_add(4)
            .and_then(|t| t.checked_add(string.len()))
            .ok_or_else(|| {
                StorageError::FormatMismatch("ISM string array length overflow".into())
            })?;
    }
    let mut bytes = Vec::with_capacity(total);
    bytes.extend_from_slice(&encode_len(total)?);
    for string in strings {
        bytes.extend_from_slice(&encode_len(string.len())?);
        bytes.extend_from_slice(string.as_bytes());
    }
    Ok(bytes)
}

/// The fixed-shape array cell of `nrelem` elements of type `data_type` and
/// shape `shape` at the start of `data`.
pub(super) fn decode_array_cell(
    data: &[u8],
    data_type: CasacoreDataType,
    nrelem: usize,
    shape: &[i32],
    big_endian: bool,
) -> Result<Value, StorageError> {
    let shape = shape
        .iter()
        .map(|&dim| {
            usize::try_from(dim).map_err(|_| {
                StorageError::FormatMismatch(format!("negative ISM array shape dimension {dim}"))
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    fn shaped<T>(shape: &[usize], elements: Vec<T>) -> Result<ArrayD<T>, StorageError> {
        ArrayD::from_shape_vec(IxDyn(shape).f(), elements)
            .map_err(|err| StorageError::FormatMismatch(format!("array shape: {err}")))
    }
    fn fixed<T: Canonical>(
        data: &[u8],
        nrelem: usize,
        big_endian: bool,
    ) -> Result<Vec<T>, StorageError> {
        let byte_len = nrelem
            .checked_mul(T::BYTES)
            .ok_or_else(|| StorageError::FormatMismatch("ISM array byte length overflow".into()))?;
        let slice = data.get(..byte_len).ok_or_else(|| {
            StorageError::FormatMismatch(format!(
                "ISM array cell truncated: need {byte_len} bytes, have {}",
                data.len()
            ))
        })?;
        Ok(slice
            .chunks_exact(T::BYTES)
            .map(|bytes| T::get(bytes, big_endian))
            .collect())
    }
    let array = match data_type {
        CasacoreDataType::TpBool => {
            let byte_len = nrelem.div_ceil(8);
            let slice = data.get(..byte_len).ok_or_else(|| {
                StorageError::FormatMismatch(format!(
                    "ISM bool array cell truncated: need {byte_len} bytes, have {}",
                    data.len()
                ))
            })?;
            ArrayValue::Bool(shaped(
                &shape,
                (0..nrelem)
                    .map(|index| (slice[index / 8] >> (index % 8)) & 1 != 0)
                    .collect(),
            )?)
        }
        CasacoreDataType::TpString => {
            ArrayValue::String(shaped(&shape, read_ism_string(data, nrelem, big_endian)?)?)
        }
        CasacoreDataType::TpUChar => {
            ArrayValue::UInt8(shaped(&shape, fixed(data, nrelem, big_endian)?)?)
        }
        CasacoreDataType::TpShort => {
            ArrayValue::Int16(shaped(&shape, fixed(data, nrelem, big_endian)?)?)
        }
        CasacoreDataType::TpUShort => {
            ArrayValue::UInt16(shaped(&shape, fixed(data, nrelem, big_endian)?)?)
        }
        CasacoreDataType::TpInt => {
            ArrayValue::Int32(shaped(&shape, fixed(data, nrelem, big_endian)?)?)
        }
        CasacoreDataType::TpUInt => {
            ArrayValue::UInt32(shaped(&shape, fixed(data, nrelem, big_endian)?)?)
        }
        CasacoreDataType::TpInt64 => {
            ArrayValue::Int64(shaped(&shape, fixed(data, nrelem, big_endian)?)?)
        }
        CasacoreDataType::TpFloat => {
            ArrayValue::Float32(shaped(&shape, fixed(data, nrelem, big_endian)?)?)
        }
        CasacoreDataType::TpDouble => {
            ArrayValue::Float64(shaped(&shape, fixed(data, nrelem, big_endian)?)?)
        }
        CasacoreDataType::TpComplex => {
            ArrayValue::Complex32(shaped(&shape, fixed(data, nrelem, big_endian)?)?)
        }
        CasacoreDataType::TpDComplex => {
            ArrayValue::Complex64(shaped(&shape, fixed(data, nrelem, big_endian)?)?)
        }
        _ => {
            return Err(StorageError::FormatMismatch(format!(
                "unsupported ISM array type: {data_type:?}"
            )));
        }
    };
    Ok(Value::Array(array))
}

/// Array cells of `nrelem` elements of type `data_type`, flattened in
/// Fortran order, a mistyped or non-array cell as `nrelem` zeros or empty
/// strings.
pub(super) fn flatten_array_cells(
    values: &[Value],
    data_type: CasacoreDataType,
    nrelem: usize,
) -> Result<ColumnRawData, StorageError> {
    fn flatten<T: Element + Clone + Default>(
        values: &[Value],
        nrelem: usize,
    ) -> Result<Vec<T>, StorageError> {
        let total = values
            .len()
            .checked_mul(nrelem)
            .ok_or_else(|| StorageError::FormatMismatch("ISM flattened array overflow".into()))?;
        let mut flat = Vec::with_capacity(total);
        for value in values {
            if let Value::Array(array) = value
                && let Some(array) = T::of_array(array)
            {
                if array.len() != nrelem {
                    return Err(StorageError::FormatMismatch(format!(
                        "ISM flattened array element count mismatch: expected {nrelem}, got {}",
                        array.len()
                    )));
                }
                flat.extend(array.t().iter().cloned());
            } else {
                flat.extend(repeat_n(T::default(), nrelem));
            }
        }
        Ok(flat)
    }
    Ok(match data_type {
        CasacoreDataType::TpBool => ColumnRawData::Bool(flatten(values, nrelem)?),
        CasacoreDataType::TpUChar => ColumnRawData::UInt8(flatten(values, nrelem)?),
        CasacoreDataType::TpShort => ColumnRawData::Int16(flatten(values, nrelem)?),
        CasacoreDataType::TpUShort => ColumnRawData::UInt16(flatten(values, nrelem)?),
        CasacoreDataType::TpInt => ColumnRawData::Int32(flatten(values, nrelem)?),
        CasacoreDataType::TpUInt => ColumnRawData::UInt32(flatten(values, nrelem)?),
        CasacoreDataType::TpInt64 => ColumnRawData::Int64(flatten(values, nrelem)?),
        CasacoreDataType::TpFloat => ColumnRawData::Float32(flatten(values, nrelem)?),
        CasacoreDataType::TpDouble => ColumnRawData::Float64(flatten(values, nrelem)?),
        CasacoreDataType::TpComplex => ColumnRawData::Complex32(flatten(values, nrelem)?),
        CasacoreDataType::TpDComplex => ColumnRawData::Complex64(flatten(values, nrelem)?),
        CasacoreDataType::TpString => ColumnRawData::String(flatten(values, nrelem)?),
        _ => {
            return Err(StorageError::FormatMismatch(format!(
                "unsupported ISM array type: {data_type:?}"
            )));
        }
    })
}

#[cfg(test)]
mod tests {
    //! A one-element array is stored as a scalar of its type; arrays keep
    //! every element, in storage order, for every element type.

    use casa_core::{Complex32, Complex64, ScalarValue};

    use super::*;

    /// A scalar of each element type and the matching data type.
    fn scalars() -> Vec<(ScalarValue, CasacoreDataType)> {
        vec![
            (ScalarValue::Bool(true), CasacoreDataType::TpBool),
            (ScalarValue::UInt8(200), CasacoreDataType::TpUChar),
            (ScalarValue::Int16(-300), CasacoreDataType::TpShort),
            (ScalarValue::UInt16(60_000), CasacoreDataType::TpUShort),
            (ScalarValue::Int32(-70_000), CasacoreDataType::TpInt),
            (ScalarValue::UInt32(4_000_000_000), CasacoreDataType::TpUInt),
            (ScalarValue::Int64(-1 << 40), CasacoreDataType::TpInt64),
            (ScalarValue::Float32(2.5), CasacoreDataType::TpFloat),
            (ScalarValue::Float64(7.0), CasacoreDataType::TpDouble),
            (
                ScalarValue::Complex32(Complex32::new(1.5, -2.0)),
                CasacoreDataType::TpComplex,
            ),
            (
                ScalarValue::Complex64(Complex64::new(-3.0, 0.25)),
                CasacoreDataType::TpDComplex,
            ),
            (
                ScalarValue::String("seven".to_string()),
                CasacoreDataType::TpString,
            ),
        ]
    }

    /// The one-element array holding `scalar`.
    fn singleton(scalar: &ScalarValue) -> ArrayValue {
        fn one<T: Clone>(value: &T) -> ArrayD<T> {
            ArrayD::from_elem(IxDyn(&[1]), value.clone())
        }
        match scalar {
            ScalarValue::Bool(value) => ArrayValue::Bool(one(value)),
            ScalarValue::UInt8(value) => ArrayValue::UInt8(one(value)),
            ScalarValue::Int16(value) => ArrayValue::Int16(one(value)),
            ScalarValue::UInt16(value) => ArrayValue::UInt16(one(value)),
            ScalarValue::Int32(value) => ArrayValue::Int32(one(value)),
            ScalarValue::UInt32(value) => ArrayValue::UInt32(one(value)),
            ScalarValue::Int64(value) => ArrayValue::Int64(one(value)),
            ScalarValue::Float32(value) => ArrayValue::Float32(one(value)),
            ScalarValue::Float64(value) => ArrayValue::Float64(one(value)),
            ScalarValue::Complex32(value) => ArrayValue::Complex32(one(value)),
            ScalarValue::Complex64(value) => ArrayValue::Complex64(one(value)),
            ScalarValue::String(value) => ArrayValue::String(one(value)),
        }
    }

    #[test]
    fn a_one_element_array_encodes_as_its_scalar() {
        for big_endian in [false, true] {
            for (scalar, data_type) in scalars() {
                let array = singleton(&scalar);
                let from_scalar =
                    encode_cell(Cell::Scalar(&scalar), data_type, 1, 0, big_endian).unwrap();
                let from_array =
                    encode_cell(Cell::Array(&array), data_type, 1, 0, big_endian).unwrap();
                assert_eq!(from_array, from_scalar, "{data_type:?}");
                assert_ne!(
                    from_array,
                    encode_cell(Cell::Undefined, data_type, 1, 0, big_endian).unwrap(),
                    "{data_type:?} keeps its value"
                );
                let decoded =
                    decode_array_cell(&from_array, data_type, 1, &[1], big_endian).unwrap();
                assert_eq!(decoded, Value::Array(array), "{data_type:?}");
            }
        }
    }

    #[test]
    fn one_string_takes_the_scalar_layout() {
        let array = ArrayValue::String(ArrayD::from_elem(IxDyn(&[1]), "seven".to_string()));
        let mut expected = 9u32.to_le_bytes().to_vec();
        expected.extend_from_slice(b"seven");
        assert_eq!(
            encode_cell(Cell::Array(&array), CasacoreDataType::TpString, 1, 0, false).unwrap(),
            expected
        );
    }

    #[test]
    fn arrays_keep_their_elements_in_storage_order() {
        let values = (0..6).map(|i| i * 3 + 1).collect::<Vec<i32>>();
        let ints = ArrayD::from_shape_vec(IxDyn(&[2, 3]), values).unwrap();
        let strings = ints.mapv(|value| format!("s{value}"));
        let flags = ints.mapv(|value| value % 2 == 0);
        for big_endian in [false, true] {
            for (array, data_type) in [
                (ArrayValue::Int32(ints.clone()), CasacoreDataType::TpInt),
                (
                    ArrayValue::String(strings.clone()),
                    CasacoreDataType::TpString,
                ),
                (ArrayValue::Bool(flags.clone()), CasacoreDataType::TpBool),
                (
                    ArrayValue::Int16(ints.mapv(|value| value as i16)),
                    CasacoreDataType::TpShort,
                ),
                (
                    ArrayValue::UInt16(ints.mapv(|value| value as u16)),
                    CasacoreDataType::TpUShort,
                ),
                (
                    ArrayValue::UInt32(ints.mapv(|value| value as u32)),
                    CasacoreDataType::TpUInt,
                ),
                (
                    ArrayValue::Int64(ints.mapv(i64::from)),
                    CasacoreDataType::TpInt64,
                ),
                (
                    ArrayValue::UInt8(ints.mapv(|value| value as u8)),
                    CasacoreDataType::TpUChar,
                ),
            ] {
                let encoded =
                    encode_cell(Cell::Array(&array), data_type, 6, 0, big_endian).unwrap();
                let decoded =
                    decode_array_cell(&encoded, data_type, 6, &[2, 3], big_endian).unwrap();
                assert_eq!(decoded, Value::Array(array), "{data_type:?}");
            }
        }
        // Storage order is Fortran order: the first element, then the one
        // below it.
        let encoded = encode_cell(
            Cell::Array(&ArrayValue::Int32(ints)),
            CasacoreDataType::TpInt,
            6,
            0,
            false,
        )
        .unwrap();
        assert_eq!(i32::from_le_bytes(encoded[4..8].try_into().unwrap()), 10);
    }
}
