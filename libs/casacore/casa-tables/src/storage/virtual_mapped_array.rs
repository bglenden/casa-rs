// SPDX-License-Identifier: LGPL-3.0-or-later
//! Single-precision views of double-precision complex casacore arrays.

use casa_core::{ArrayValue, Complex32, PrimitiveType, RecordValue, ScalarValue, Value};

use super::StorageError;
use super::table_control::{ColumnDescContents, PlainColumnEntry};
use super::virtual_engine::{VirtualColumnEngine, VirtualContext, is_virtual_engine};

/// The MappedArrayEngine specialization registered by casacore by default.
pub(crate) const MAPPED_VISIBILITY: &str = "MappedArrayEngine<Complex ,DComplex>";
pub(super) const BACKING_COLUMN: &str = "_BaseMappedArrayEngine_Name";

#[derive(Debug)]
pub(super) struct MappedVisibilityEngine;

impl VirtualColumnEngine for MappedVisibilityEngine {
    fn type_name(&self) -> &str {
        MAPPED_VISIBILITY
    }

    fn materialize(
        &self,
        ctx: &VirtualContext,
        bound_cols: &[(usize, &PlainColumnEntry)],
        rows: &mut [RecordValue],
    ) -> Result<(), StorageError> {
        for &(index, _) in bound_cols {
            let mapped = &ctx.col_descs[index];
            let backing_name = backing_column(mapped, ctx.col_descs)?;
            for (index, (stored, output)) in ctx.rows.iter().zip(rows.iter_mut()).enumerate() {
                match stored.get(backing_name) {
                    None => {}
                    Some(Value::Array(ArrayValue::Complex64(array))) => {
                        let shape_ok = (mapped.nrdim <= 0 || array.ndim() == mapped.nrdim as usize)
                            && (mapped.shape.is_empty()
                                || array.shape().iter().copied().map(i32::try_from).eq(mapped
                                    .shape
                                    .iter()
                                    .copied()
                                    .map(Ok)));
                        if !shape_ok {
                            return Err(StorageError::FormatMismatch(format!(
                                "MappedArrayEngine: backing column '{backing_name}' row {index} \
                                 has shape {:?} incompatible with '{}'",
                                array.shape(),
                                mapped.col_name
                            )));
                        }
                        let narrowed =
                            array.mapv(|value| Complex32::new(value.re as f32, value.im as f32));
                        output.upsert(
                            &mapped.col_name,
                            Value::Array(ArrayValue::Complex32(narrowed)),
                        );
                    }
                    Some(_) => {
                        return Err(StorageError::FormatMismatch(format!(
                            "MappedArrayEngine: backing column '{backing_name}' row {index} \
                             needs a Complex64 array"
                        )));
                    }
                }
            }
        }
        Ok(())
    }
}

fn backing_column<'a>(
    mapped: &'a ColumnDescContents,
    columns: &[ColumnDescContents],
) -> Result<&'a str, StorageError> {
    let Some(Value::Scalar(ScalarValue::String(name))) = mapped.keywords.get(BACKING_COLUMN) else {
        return Err(StorageError::FormatMismatch(format!(
            "MappedArrayEngine: column '{}' needs a backing-column name in {BACKING_COLUMN}",
            mapped.col_name
        )));
    };
    if !mapped.is_array
        || mapped.primitive_type != Some(PrimitiveType::Complex32)
        || !columns.iter().any(|column| {
            column.col_name == *name
                && column.is_array
                && column.primitive_type == Some(PrimitiveType::Complex64)
                && !is_virtual_engine(&column.data_manager_type)
        })
    {
        return Err(StorageError::FormatMismatch(format!(
            "MappedArrayEngine: column '{}' must be a Complex32 array backed by \
             a stored Complex64 array '{name}'",
            mapped.col_name
        )));
    }
    Ok(name)
}
