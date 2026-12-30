// SPDX-License-Identifier: LGPL-3.0-or-later
//! Coordinate and id columns read from `TSMCube` values records.

use casa_core::{ArrayValue, ScalarValue, Value};

use super::metadata_shapes::row_location;
use super::{ColumnDescContents, StorageError, TiledStManHeader, TiledVariant, TsmCubeInfo};

/// Returns the hypercube's id cell for `col_desc` (a scalar field in `values`).
pub(super) fn hypercube_id_cell(
    cube: &TsmCubeInfo,
    col_desc: &ColumnDescContents,
) -> Result<Value, StorageError> {
    match cube.values.get(&col_desc.col_name) {
        Some(value @ Value::Scalar(scalar)) => {
            if let Some(expected) = col_desc.primitive_type
                && scalar.primitive_type() != expected
            {
                return Err(StorageError::FormatMismatch(format!(
                    "TiledDataStMan id column '{}' has scalar type {:?}; expected {expected:?}",
                    col_desc.col_name,
                    scalar.primitive_type()
                )));
            }
            Ok(value.clone())
        }
        Some(_) => Err(StorageError::FormatMismatch(format!(
            "TiledDataStMan id column '{}' is not a scalar",
            col_desc.col_name
        ))),
        None => Err(StorageError::FormatMismatch(format!(
            "TiledDataStMan hypercube has no value for its id column '{}'",
            col_desc.col_name
        ))),
    }
}

/// Validates and borrows the 1-D coordinate vector stored in `cube.values`.
pub(super) fn validate_coord_array<'a>(
    cube: &'a TsmCubeInfo,
    col_desc: &ColumnDescContents,
    axis: usize,
) -> Result<Option<&'a ArrayValue>, StorageError> {
    let Some(value) = cube.values.get(&col_desc.col_name) else {
        return Ok(None);
    };
    let Value::Array(array) = value else {
        return Err(StorageError::FormatMismatch(format!(
            "coordinate column '{}' hypercube value is not an array",
            col_desc.col_name
        )));
    };
    if array.ndim() != 1 {
        return Err(StorageError::FormatMismatch(format!(
            "coordinate column '{}' hypercube array has ndim {}; expected 1",
            col_desc.col_name,
            array.ndim()
        )));
    }
    if let Some(expected) = col_desc.primitive_type
        && array.primitive_type() != expected
    {
        return Err(StorageError::FormatMismatch(format!(
            "coordinate column '{}' has element type {:?}; expected {expected:?}",
            col_desc.col_name,
            array.primitive_type()
        )));
    }
    if let Some(&expected_len) = cube.cube_shape.get(axis)
        && array.len() != expected_len
    {
        return Err(StorageError::FormatMismatch(format!(
            "coordinate column '{}' has length {}; expected {expected_len} for cube axis {axis}",
            col_desc.col_name,
            array.len()
        )));
    }
    Ok(Some(array))
}

/// Reads a vector coordinate column's cell from a hypercube's `values` record.
pub(super) fn hypercube_coord_array(
    cube: &TsmCubeInfo,
    col_desc: &ColumnDescContents,
    axis: usize,
) -> Result<Option<ArrayValue>, StorageError> {
    Ok(validate_coord_array(cube, col_desc, axis)?.cloned())
}

/// Extracts element `pos` from a 1-D coordinate `ArrayValue` as a `ScalarValue`.
pub(super) fn coord_scalar_at(
    array: &ArrayValue,
    col_name: &str,
    pos: usize,
) -> Result<ScalarValue, StorageError> {
    if array.ndim() != 1 || pos >= array.len() {
        return Err(StorageError::FormatMismatch(format!(
            "coordinate column '{col_name}' position {pos} is out of bounds for shape {:?}",
            array.shape()
        )));
    }
    macro_rules! extract {
        ($values:expr, $variant:ident) => {
            Ok(ScalarValue::$variant($values[ndarray::IxDyn(&[pos])]))
        };
    }
    match array {
        ArrayValue::Bool(values) => extract!(values, Bool),
        ArrayValue::UInt8(values) => extract!(values, UInt8),
        ArrayValue::UInt16(values) => extract!(values, UInt16),
        ArrayValue::UInt32(values) => extract!(values, UInt32),
        ArrayValue::Int16(values) => extract!(values, Int16),
        ArrayValue::Int32(values) => extract!(values, Int32),
        ArrayValue::Int64(values) => extract!(values, Int64),
        ArrayValue::Float32(values) => extract!(values, Float32),
        ArrayValue::Float64(values) => extract!(values, Float64),
        ArrayValue::Complex32(values) => extract!(values, Complex32),
        ArrayValue::Complex64(values) => extract!(values, Complex64),
        ArrayValue::String(values) => {
            Ok(ScalarValue::String(values[ndarray::IxDyn(&[pos])].clone()))
        }
    }
}

/// Reads one row's scalar coordinate cell at `pos_in_cube` along the row axis.
pub(super) fn hypercube_coord_scalar(
    cube: &TsmCubeInfo,
    col_desc: &ColumnDescContents,
    axis: usize,
    pos_in_cube: usize,
) -> Result<Option<ScalarValue>, StorageError> {
    let Some(array) = validate_coord_array(cube, col_desc, axis)? else {
        return Ok(None);
    };
    coord_scalar_at(array, &col_desc.col_name, pos_in_cube).map(Some)
}

/// Reads either a vector coordinate cell (`is_array == true`) or a scalar
/// coordinate cell (`is_array == false`) at `pos_in_cube`.
pub(super) fn hypercube_coord_cell(
    cube: &TsmCubeInfo,
    col_desc: &ColumnDescContents,
    axis: usize,
    pos_in_cube: usize,
) -> Result<Option<Value>, StorageError> {
    if col_desc.is_array {
        hypercube_coord_array(cube, col_desc, axis).map(|opt| opt.map(Value::Array))
    } else {
        hypercube_coord_scalar(cube, col_desc, axis, pos_in_cube).map(|opt| opt.map(Value::Scalar))
    }
}

/// Reads selected rows of a vector coordinate column from hypercube `values`.
pub(super) fn load_tiled_coord_column_rows(
    variant: &TiledVariant,
    header: &TiledStManHeader,
    col_desc: &ColumnDescContents,
    axis: usize,
    selected_rows: &[usize],
) -> Result<Vec<Option<ArrayValue>>, StorageError> {
    let mut outputs = Vec::with_capacity(selected_rows.len());
    for &row_idx in selected_rows {
        let Some((cube_idx, _)) = row_location(variant, header, row_idx)? else {
            outputs.push(None);
            continue;
        };
        let Some(cube) = header.cubes.get(cube_idx) else {
            outputs.push(None);
            continue;
        };
        outputs.push(hypercube_coord_array(cube, col_desc, axis)?);
    }
    Ok(outputs)
}
