// SPDX-License-Identifier: LGPL-3.0-or-later
//! Sparse tile patches can borrow cells already in numeric tile order.

use super::{
    ArrayD, ArrayValue, CasacoreDataType, Cow, StorageError, TilePixel, encode_tiled_array,
    is_fortran_contiguous, tile_values_as_bytes,
};

pub(super) fn encode_row(
    value: &ArrayValue,
    big_endian: bool,
) -> Result<(Cow<'_, [u8]>, CasacoreDataType), StorageError> {
    if let ArrayValue::UInt8(array) = value
        && let Some(bytes) = fortran_bytes(array)
    {
        return Ok((Cow::Borrowed(bytes), CasacoreDataType::TpUChar));
    }
    if big_endian == cfg!(target_endian = "big") {
        let borrowed = match value {
            ArrayValue::Int16(array) => {
                fortran_bytes(array).map(|bytes| (bytes, CasacoreDataType::TpShort))
            }
            ArrayValue::UInt16(array) => {
                fortran_bytes(array).map(|bytes| (bytes, CasacoreDataType::TpUShort))
            }
            ArrayValue::Int32(array) => {
                fortran_bytes(array).map(|bytes| (bytes, CasacoreDataType::TpInt))
            }
            ArrayValue::UInt32(array) => {
                fortran_bytes(array).map(|bytes| (bytes, CasacoreDataType::TpUInt))
            }
            ArrayValue::Int64(array) => {
                fortran_bytes(array).map(|bytes| (bytes, CasacoreDataType::TpInt64))
            }
            ArrayValue::Float32(array) => {
                fortran_bytes(array).map(|bytes| (bytes, CasacoreDataType::TpFloat))
            }
            ArrayValue::Float64(array) => {
                fortran_bytes(array).map(|bytes| (bytes, CasacoreDataType::TpDouble))
            }
            ArrayValue::Complex32(array) => {
                fortran_bytes(array).map(|bytes| (bytes, CasacoreDataType::TpComplex))
            }
            ArrayValue::Complex64(array) => {
                fortran_bytes(array).map(|bytes| (bytes, CasacoreDataType::TpDComplex))
            }
            _ => None,
        };
        if let Some((bytes, data_type)) = borrowed {
            return Ok((Cow::Borrowed(bytes), data_type));
        }
    }
    encode_tiled_array(value, big_endian).map(|(bytes, data_type)| (Cow::Owned(bytes), data_type))
}

fn fortran_bytes<T: TilePixel>(array: &ArrayD<T>) -> Option<&[u8]> {
    if !is_fortran_contiguous(array.shape(), array.strides()) {
        return None;
    }
    array.as_slice_memory_order().map(tile_values_as_bytes)
}

#[cfg(test)]
mod tests {
    use casa_core::{Complex32, Complex64};
    use ndarray::{IxDyn, ShapeBuilder};

    use super::*;

    #[test]
    fn sparse_numeric_cells_preserve_layout_and_endianness() {
        let shape = IxDyn(&[2, 3]);
        let floats = vec![
            1.25,
            f32::from_bits(0x7fc0_1234),
            -0.0,
            4.0,
            -2.5,
            f32::INFINITY,
        ];
        let doubles: Vec<f64> = floats.iter().map(|&v| f64::from(v) * 1.5).collect();
        let ints = [1_i32, -2, 3, -4, 5, 6];
        let bytes = [10_u8, 20, 30, 40, 50, 60];
        let complex32: Vec<Complex32> = floats.iter().map(|&r| Complex32::new(r, -r)).collect();
        let complex64: Vec<Complex64> = doubles.iter().map(|&r| Complex64::new(r, -r)).collect();

        let cases = [
            (
                ArrayValue::UInt8(ArrayD::from_shape_vec(shape.clone(), bytes.to_vec()).unwrap()),
                false,
                true,
            ),
            (
                ArrayValue::UInt8(
                    ArrayD::from_shape_vec(shape.clone().f(), bytes.to_vec()).unwrap(),
                ),
                true,
                true,
            ),
            (
                ArrayValue::Int32(ArrayD::from_shape_vec(shape.clone(), ints.to_vec()).unwrap()),
                false,
                false,
            ),
            (
                ArrayValue::Int32(
                    ArrayD::from_shape_vec(shape.clone().f(), ints.to_vec()).unwrap(),
                ),
                true,
                false,
            ),
            (
                ArrayValue::Float32(ArrayD::from_shape_vec(shape.clone(), floats.clone()).unwrap()),
                false,
                false,
            ),
            (
                ArrayValue::Float32(ArrayD::from_shape_vec(shape.clone().f(), floats).unwrap()),
                true,
                false,
            ),
            (
                ArrayValue::Float64(ArrayD::from_shape_vec(shape.clone().f(), doubles).unwrap()),
                true,
                false,
            ),
            (
                ArrayValue::Complex32(
                    ArrayD::from_shape_vec(shape.clone(), complex32.clone()).unwrap(),
                ),
                false,
                false,
            ),
            (
                ArrayValue::Complex32(
                    ArrayD::from_shape_vec(shape.clone().f(), complex32).unwrap(),
                ),
                true,
                false,
            ),
            (
                ArrayValue::Complex64(ArrayD::from_shape_vec(shape.f(), complex64).unwrap()),
                true,
                false,
            ),
        ];

        for (value, fortran, always_borrow) in cases {
            for big_endian in [false, true] {
                let (reference, reference_type) = encode_tiled_array(&value, big_endian).unwrap();
                let (encoded, actual_type) = encode_row(&value, big_endian).unwrap();
                assert_eq!(encoded, reference);
                assert_eq!(actual_type, reference_type);
                assert_eq!(
                    matches!(encoded, Cow::Borrowed(_)),
                    fortran && (always_borrow || big_endian == cfg!(target_endian = "big"))
                );
            }
        }
    }

    #[test]
    fn sparse_write_bytes_handles_remaining_types_bool_string_and_non_contiguous_views() {
        let shape = IxDyn(&[2, 3]);
        let native_be = cfg!(target_endian = "big");
        let integer_cases = [
            ArrayValue::Int16(
                ArrayD::from_shape_vec(shape.clone().f(), vec![-3, 1, 2, -4, 5, 6]).unwrap(),
            ),
            ArrayValue::UInt16(
                ArrayD::from_shape_vec(shape.clone().f(), vec![1, 2, 3, 4, 5, 6]).unwrap(),
            ),
            ArrayValue::UInt32(
                ArrayD::from_shape_vec(shape.clone().f(), vec![10, 20, 30, 40, 50, 60]).unwrap(),
            ),
            ArrayValue::Int64(
                ArrayD::from_shape_vec(shape.clone().f(), vec![-1, 2, -3, 4, -5, 6]).unwrap(),
            ),
        ];
        for value in integer_cases {
            for big_endian in [false, true] {
                let (reference, ref_dt) = encode_tiled_array(&value, big_endian).unwrap();
                let (encoded, actual_dt) = encode_row(&value, big_endian).unwrap();
                assert_eq!(encoded, reference);
                assert_eq!(actual_dt, ref_dt);
                assert_eq!(matches!(encoded, Cow::Borrowed(_)), big_endian == native_be);
            }
        }

        // Bool always allocates through encode_tiled_array rather than borrowing.
        let bools = ArrayValue::Bool(
            ArrayD::from_shape_vec(shape.f(), vec![true, false, true, false, true, false]).unwrap(),
        );
        for big_endian in [false, true] {
            let (reference, ref_dt) = encode_tiled_array(&bools, big_endian).unwrap();
            let (encoded, actual_dt) = encode_row(&bools, big_endian).unwrap();
            assert_eq!(encoded, reference);
            assert_eq!(actual_dt, ref_dt);
            assert!(matches!(encoded, Cow::Owned(_)));
        }

        // Reversed-stride Fortran array must not borrow and must match reference encoding.
        let mut reversed =
            ArrayD::from_shape_vec(IxDyn(&[2, 3]).f(), vec![1_i32, 2, 3, 4, 5, 6]).unwrap();
        reversed.invert_axis(ndarray::Axis(0));
        let reversed_val = ArrayValue::Int32(reversed);
        let (reference, _) = encode_tiled_array(&reversed_val, native_be).unwrap();
        let (encoded, _) = encode_row(&reversed_val, native_be).unwrap();
        assert_eq!(encoded, reference);
        assert!(matches!(encoded, Cow::Owned(_)));

        // Empty Fortran array borrows an empty slice cleanly.
        let empty =
            ArrayValue::Float32(ArrayD::from_shape_vec(IxDyn(&[0, 3]).f(), vec![]).unwrap());
        let (encoded, dt) = encode_row(&empty, native_be).unwrap();
        assert_eq!(dt, CasacoreDataType::TpFloat);
        assert!(encoded.is_empty());

        // String arrays are rejected cleanly.
        let strings = ArrayValue::String(
            ArrayD::from_shape_vec(IxDyn(&[2]), vec!["a".into(), "b".into()]).unwrap(),
        );
        assert!(encode_row(&strings, false).is_err());
    }
}
