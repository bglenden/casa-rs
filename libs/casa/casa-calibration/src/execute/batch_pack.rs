// SPDX-License-Identifier: LGPL-3.0-or-later
//! Compact packing of row-major `ArrayValue` batches into typed mutation payloads.

use super::*;

pub(crate) fn fortran_2d_shape<T>(array: &ArrayD<T>) -> Option<[usize; 2]> {
    let &[c, ch] = array.shape() else { return None };
    if c == 0 || ch == 0 {
        return None;
    }
    let strides = array.strides();
    let f_order = (c == 1 || strides[0] == 1) && (ch == 1 || strides[1] == c as isize);
    (f_order && array.as_slice_memory_order().is_some()).then_some([c, ch])
}

macro_rules! pack_fortran_2d_batch {
    ($values:expr, $variant:ident, $grid:ident) => {{
        let values = $values;
        let Some(ArrayValue::$variant(first)) = values.first() else {
            return MeasurementSetMutationColumnValues::Arrays(values);
        };
        let Some(shape) = fortran_2d_shape(first) else {
            return MeasurementSetMutationColumnValues::Arrays(values);
        };
        if !values.iter().all(|v| matches!(v, ArrayValue::$variant(a) if fortran_2d_shape(a) == Some(shape))) {
            return MeasurementSetMutationColumnValues::Arrays(values);
        }
        let mut packed = Vec::with_capacity(values.len() * shape[0] * shape[1]);
        for value in values {
            if let ArrayValue::$variant(array) = value {
                packed.extend_from_slice(array.as_slice_memory_order().expect("checked slice"));
            }
        }
        MeasurementSetMutationColumnValues::$grid {
            cell_shape: shape,
            values: Arc::new(packed),
        }
    }};
}

pub(super) fn pack_complex32_batch(values: Vec<ArrayValue>) -> MeasurementSetMutationColumnValues {
    pack_fortran_2d_batch!(values, Complex32, Complex32Grid)
}

pub(super) fn pack_bool_batch(values: Vec<ArrayValue>) -> MeasurementSetMutationColumnValues {
    match pack_fortran_2d_batch!(values, Bool, BoolGrid) {
        MeasurementSetMutationColumnValues::BoolGrid { cell_shape, values } => {
            let mut packed = Vec::new();
            let row_bytes = staging::pack_bool_grid_rows(cell_shape, &values, &mut packed);
            MeasurementSetMutationColumnValues::BoolPackedGrid {
                cell_shape,
                row_bytes,
                bytes: Arc::new(packed),
            }
        }
        other => other,
    }
}

pub(super) fn pack_float32_grid_batch(
    values: Vec<ArrayValue>,
) -> MeasurementSetMutationColumnValues {
    pack_fortran_2d_batch!(values, Float32, Float32Grid)
}

pub(super) fn pack_float32_vec1d_batch(
    values: Vec<ArrayValue>,
) -> MeasurementSetMutationColumnValues {
    let Some(ArrayValue::Float32(first)) = values.first() else {
        return MeasurementSetMutationColumnValues::Arrays(values);
    };
    let &[len] = first.shape() else {
        return MeasurementSetMutationColumnValues::Arrays(values);
    };
    if len == 0
        || !values.iter().all(|v| {
            matches!(v, ArrayValue::Float32(a) if a.shape() == [len] && a.as_slice_memory_order().is_some())
        })
    {
        return MeasurementSetMutationColumnValues::Arrays(values);
    }
    let mut packed = Vec::with_capacity(values.len() * len);
    for value in values {
        if let ArrayValue::Float32(array) = value {
            packed.extend_from_slice(array.as_slice_memory_order().expect("checked slice"));
        }
    }
    MeasurementSetMutationColumnValues::Float32Vec1D {
        cell_len: len,
        values: Arc::new(packed),
    }
}
