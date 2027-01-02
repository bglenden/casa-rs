// SPDX-License-Identifier: LGPL-3.0-or-later
//! Visibility projections and batched reads through CASA reference tables.

use std::collections::HashMap;

use casa_core::ArrayValue;
use casa_tables::{PlainReferenceRead, RequiredScalarColumnValues};
use num_complex::Complex32;

use super::{VisibilityPolarization, divide_visibility, input};

use casa_ms::MsResult;

/// Resolve exposed column names and batch-read already translated parent rows.
pub(crate) fn read_reference_scalars(
    reference: &PlainReferenceRead,
    columns: &[&str],
    parent_rows: &[usize],
) -> MsResult<HashMap<String, RequiredScalarColumnValues>> {
    let physical = columns
        .iter()
        .map(|name| reference.parent_column(name))
        .collect::<Result<Vec<_>, _>>()?;
    let mut values = reference
        .parent()
        .required_scalar_columns_owned_for_rows(&physical, parent_rows)?;
    if columns == physical.as_slice() {
        return Ok(values);
    }

    let mut logical = HashMap::with_capacity(columns.len());
    for (index, (&name, &parent_name)) in columns.iter().zip(&physical).enumerate() {
        // Several exposed names can refer to the same parent column.
        let column = if physical[index + 1..].contains(&parent_name) {
            values
                .get(parent_name)
                .cloned()
                .ok_or_else(|| input(format!("missing parent column {parent_name}")))?
        } else {
            values
                .remove(parent_name)
                .ok_or_else(|| input(format!("missing parent column {parent_name}")))?
        };
        logical.insert(name.to_owned(), column);
    }
    Ok(logical)
}

impl super::VisibilityRead<'_> {
    pub(super) fn model_product(
        &self,
        data: ArrayValue,
        prefix: &str,
        average: bool,
        convert: Option<&VisibilityPolarization>,
    ) -> MsResult<ArrayValue> {
        let model_values = self.matrix_cells("MODEL_DATA", false)?;
        let (data, model_values) = if let Some(plan) = convert.filter(|_| self.legacy) {
            (
                self.convert_visibility_product(data, plan, false)?,
                self.convert_visibility_product(model_values, plan, false)?,
            )
        } else {
            (data, model_values)
        };
        let (ArrayValue::Complex32(mut observed), ArrayValue::Complex32(expected)) =
            (data, model_values)
        else {
            return Err(input("visibility columns must contain Complex values"));
        };
        if observed.shape() != expected.shape() {
            return Err(input("visibility columns have different shapes"));
        }
        if prefix == "ratio_" {
            observed.zip_mut_with(&expected, |observed, expected| {
                *observed = if self.legacy && *expected == Complex32::ZERO {
                    Complex32::ONE
                } else {
                    divide_visibility(*observed, *expected)
                };
            });
            if !self.legacy
                && !average
                && let Some(channels) = self.channels
                && channels.width() > 1
                && !self.rows.is_empty()
            {
                let flags = self.channel_flags(channels)?;
                if observed.shape() != flags.shape() {
                    return Err(input("FLAG and visibility dimensions differ"));
                }
                observed.zip_mut_with(flags, |observed, &flagged| {
                    if flagged {
                        *observed = Complex32::default();
                    }
                });
            }
        } else {
            observed.zip_mut_with(&expected, |observed, expected| *observed -= *expected);
        }
        Ok(ArrayValue::Complex32(observed))
    }
}

#[cfg(test)]
mod tests {
    use casa_core::{PrimitiveType, RecordField, RecordValue, ScalarValue, Value};
    use casa_tables::{ColumnSchema, Table, TableSchema};
    use ndarray::{ArrayD, IxDyn, ShapeBuilder};

    use super::*;
    use crate::tool_visibility::{VisibilityChannels, VisibilityReadOptions, read_tool_visibility};

    #[test]
    fn ratio_channel_flag_mask_rejects_mismatched_flag_shape_without_panicking() {
        let schema = TableSchema::new(vec![
            ColumnSchema::array_fixed("CORRECTED_DATA", PrimitiveType::Complex32, vec![2, 4]),
            ColumnSchema::array_fixed("MODEL_DATA", PrimitiveType::Complex32, vec![2, 4]),
            ColumnSchema::array_fixed("FLAG", PrimitiveType::Bool, vec![1, 4]),
            ColumnSchema::array_fixed("WEIGHT", PrimitiveType::Float32, vec![2]),
            ColumnSchema::scalar("TIME", PrimitiveType::Float64),
        ])
        .unwrap();
        let mut table = Table::with_schema_memory(schema);
        let data = ArrayD::from_shape_vec(IxDyn(&[2, 4]).f(), vec![Complex32::ONE; 8]).unwrap();
        let flag = ArrayD::from_shape_vec(IxDyn(&[1, 4]).f(), vec![false; 4]).unwrap();
        let weight = ArrayD::from_shape_vec(IxDyn(&[2]).f(), vec![1.0_f32; 2]).unwrap();
        table
            .add_row(RecordValue::new(vec![
                RecordField::new(
                    "CORRECTED_DATA",
                    Value::Array(ArrayValue::Complex32(data.clone())),
                ),
                RecordField::new("MODEL_DATA", Value::Array(ArrayValue::Complex32(data))),
                RecordField::new("FLAG", Value::Array(ArrayValue::Bool(flag))),
                RecordField::new("WEIGHT", Value::Array(ArrayValue::Float32(weight))),
                RecordField::new("TIME", Value::Scalar(ScalarValue::Float64(100.0))),
            ]))
            .unwrap();
        let channels = VisibilityChannels::new(2, 0, 2, 2, 4).unwrap();
        let err = read_tool_visibility(
            &table,
            &[],
            None,
            &[0],
            &["ratio_data".to_owned()],
            None,
            VisibilityReadOptions {
                channels: Some(channels),
                ..Default::default()
            },
        )
        .unwrap_err();
        assert!(err.to_string().contains("FLAG"), "{err}");
    }
}
