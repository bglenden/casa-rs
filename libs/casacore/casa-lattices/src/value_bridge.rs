// SPDX-License-Identifier: LGPL-3.0-or-later
//! Internal conversions between typed `ArrayD<T>` and `ArrayValue`.

use std::any::Any;

use casa_core::{ArrayValue, PrimitiveType};
use ndarray::ArrayD;
use num_complex::{Complex32, Complex64};

use crate::element::LatticeElement;
use crate::error::LatticeError;

/// Moves a typed `ArrayD<T>` into an `ArrayValue` for table storage without cloning.
pub(crate) fn into_array_value<T: LatticeElement>(data: ArrayD<T>) -> ArrayValue {
    let mut slot = Some(data);
    let any: &mut dyn Any = &mut slot;
    macro_rules! take_variant {
        ($variant:ident, $ty:ty) => {{
            let typed = any
                .downcast_mut::<Option<ArrayD<$ty>>>()
                .expect("sealed LatticeElement matches PrimitiveType")
                .take()
                .expect("array moved once");
            ArrayValue::$variant(typed)
        }};
    }
    match T::PRIMITIVE_TYPE {
        PrimitiveType::Bool => take_variant!(Bool, bool),
        PrimitiveType::UInt8 => take_variant!(UInt8, u8),
        PrimitiveType::Int16 => take_variant!(Int16, i16),
        PrimitiveType::UInt16 => take_variant!(UInt16, u16),
        PrimitiveType::Int32 => take_variant!(Int32, i32),
        PrimitiveType::UInt32 => take_variant!(UInt32, u32),
        PrimitiveType::Int64 => take_variant!(Int64, i64),
        PrimitiveType::Float32 => take_variant!(Float32, f32),
        PrimitiveType::Float64 => take_variant!(Float64, f64),
        PrimitiveType::Complex32 => take_variant!(Complex32, Complex32),
        PrimitiveType::Complex64 => take_variant!(Complex64, Complex64),
        PrimitiveType::String => take_variant!(String, String),
    }
}

/// Borrows the typed array inside an `ArrayValue`.
///
/// Returns an error if the `ArrayValue` variant does not match `T`.
pub(crate) fn array_ref<T: LatticeElement>(value: &ArrayValue) -> Result<&ArrayD<T>, LatticeError> {
    if value.primitive_type() != T::PRIMITIVE_TYPE {
        return Err(LatticeError::Table(format!(
            "type mismatch: expected {:?}, got {:?}",
            T::PRIMITIVE_TYPE,
            value.primitive_type()
        )));
    }
    let any: &dyn Any = match value {
        ArrayValue::Bool(a) => a,
        ArrayValue::UInt8(a) => a,
        ArrayValue::Int16(a) => a,
        ArrayValue::UInt16(a) => a,
        ArrayValue::Int32(a) => a,
        ArrayValue::UInt32(a) => a,
        ArrayValue::Int64(a) => a,
        ArrayValue::Float32(a) => a,
        ArrayValue::Float64(a) => a,
        ArrayValue::Complex32(a) => a,
        ArrayValue::Complex64(a) => a,
        ArrayValue::String(a) => a,
    };
    any.downcast_ref::<ArrayD<T>>().ok_or_else(|| {
        LatticeError::Table(format!(
            "type mismatch: expected {:?}, got {:?}",
            T::PRIMITIVE_TYPE,
            value.primitive_type()
        ))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use ndarray::IxDyn;

    #[test]
    fn roundtrip_all_lattice_element_types() {
        fn check<T: LatticeElement + PartialEq>(value: T, expected_type: PrimitiveType) {
            let data = ArrayD::from_elem(IxDyn(&[2, 3]), value);
            let expected = data.clone();
            let av = into_array_value(data);
            assert_eq!(av.primitive_type(), expected_type);
            let back: &ArrayD<T> = array_ref(&av).unwrap();
            assert_eq!(back, &expected);
        }

        check(true, PrimitiveType::Bool);
        check(7u8, PrimitiveType::UInt8);
        check(-3i16, PrimitiveType::Int16);
        check(9u16, PrimitiveType::UInt16);
        check(-11i32, PrimitiveType::Int32);
        check(13u32, PrimitiveType::UInt32);
        check(-17i64, PrimitiveType::Int64);
        check(1.25f32, PrimitiveType::Float32);
        check(2.5f64, PrimitiveType::Float64);
        check(Complex32::new(1.0, -1.0), PrimitiveType::Complex32);
        check(Complex64::new(-2.0, 3.5), PrimitiveType::Complex64);
        check("casa".to_owned(), PrimitiveType::String);
    }

    #[test]
    fn type_mismatch_error() {
        let data = ArrayD::from_elem(IxDyn(&[2]), 1.0f32);
        let av = into_array_value(data);
        let result: Result<&ArrayD<f64>, _> = array_ref(&av);
        assert!(result.is_err());
    }
}
