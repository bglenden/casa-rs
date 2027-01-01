// SPDX-License-Identifier: LGPL-3.0-or-later
//! Array column sources: the data-manager groups a save writes from a
//! [`GeneratedArrayColumn`], and the checks on its cells.
//!
//! A group holding a generated array column is written from its column
//! sources, a cell at a time, by the StandardStMan or IncrementalStMan
//! group writer, so its rows are never materialized as records. That needs
//! every column of the group overridden; other storage managers, and
//! IncrementalStMan's variable-shape arrays and fixed-shape arrays without
//! the Direct option, refuse the override.

use std::borrow::Cow;

use casa_core::{ArrayValue, PrimitiveType, Value};

use super::StorageError;
use super::incremental_stman::refuse_ism_indirect_fixed_arrays;
use super::scalar_sources::{ColumnSource, ColumnSources, scalar_column_source};
use super::table_control::ColumnDescContents;
use crate::table::{ColumnOverride, ColumnOverrides, DataManagerKind, GeneratedArrayColumn};

struct ArrayShapeContract {
    data_type: Option<PrimitiveType>,
    /// The fixed cell shape, or `None` for a variable-shape column.
    shape: Option<Vec<usize>>,
    /// The dimensionality a variable-shape column fixes, if any.
    ndim: Option<usize>,
}

impl ArrayShapeContract {
    fn from_desc(desc: &ColumnDescContents) -> Result<Self, StorageError> {
        let shape = if desc.shape.is_empty() {
            None
        } else {
            let mut dims = Vec::with_capacity(desc.shape.len());
            for &dim in &desc.shape {
                let dim = usize::try_from(dim).map_err(|_| {
                    StorageError::FormatMismatch(format!(
                        "array column {} has negative shape dimension {dim}",
                        desc.col_name
                    ))
                })?;
                dims.push(dim);
            }
            Some(dims)
        };
        let ndim = usize::try_from(desc.nrdim).ok().filter(|&ndim| ndim > 0);
        if let (Some(dims), Some(expected_ndim)) = (&shape, ndim)
            && dims.len() != expected_ndim
        {
            return Err(StorageError::FormatMismatch(format!(
                "array column {} has shape {dims:?} contradicting nrdim {expected_ndim}",
                desc.col_name
            )));
        }
        Ok(Self {
            data_type: desc.primitive_type,
            shape,
            ndim,
        })
    }

    fn validate_cell(
        &self,
        column: &str,
        row: usize,
        array: &ArrayValue,
    ) -> Result<(), StorageError> {
        let mismatch = |what: String| {
            Err(StorageError::FormatMismatch(format!(
                "generated array column {column} row {row}: {what}"
            )))
        };
        if self.data_type != Some(array.primitive_type()) {
            return mismatch(format!(
                "{:?} cell in a {:?} column",
                array.primitive_type(),
                self.data_type
            ));
        }
        if let Some(shape) = &self.shape {
            if array.shape() != shape.as_slice() {
                return mismatch(format!(
                    "shape {:?} in a column of shape {shape:?}",
                    array.shape()
                ));
            }
        } else if let Some(ndim) = self.ndim
            && array.ndim() != ndim
        {
            return mismatch(format!("{} axes in a column of {ndim}", array.ndim()));
        }
        Ok(())
    }
}

/// A generated array column with the type and shape its cells must have.
pub(crate) struct GeneratedArraySource<'a> {
    column: &'a GeneratedArrayColumn,
    name: String,
    contract: ArrayShapeContract,
}

impl<'a> GeneratedArraySource<'a> {
    fn new(
        column: &'a GeneratedArrayColumn,
        desc: &ColumnDescContents,
    ) -> Result<Self, StorageError> {
        Ok(Self {
            column,
            name: desc.col_name.clone(),
            contract: ArrayShapeContract::from_desc(desc)?,
        })
    }

    /// The cell in `row`, refused when its type or shape does not fit the
    /// column.
    pub(crate) fn cell(&self, row: usize) -> Result<Option<Cow<'a, Value>>, StorageError> {
        let Some(cell) = self.column.cell(row) else {
            return Ok(None);
        };
        let Value::Array(array) = cell.as_ref() else {
            unreachable!("a generated array cell is an array");
        };
        self.contract.validate_cell(&self.name, row, array)?;
        Ok(Some(cell))
    }
}

/// The column sources of a data-manager group that holds a generated array
/// column, or `None` when it holds none.
///
/// # Errors
///
/// The group's storage manager is not StandardStMan or IncrementalStMan; a
/// column of the group has no override, is deferred or is a record column;
/// an override does not fit its column; or an IncrementalStMan column has
/// arrays casacore keeps in its `table.fNi` array file, which its writer
/// does not store: variable-shape arrays, and fixed-shape arrays without the
/// Direct option ([`StorageError::IsmIndirectArrayColumn`]).
pub(super) fn generated_array_group_sources<'a>(
    dm_kind: DataManagerKind,
    group_col_descs: &[ColumnDescContents],
    column_overrides: &'a ColumnOverrides,
    row_count: usize,
) -> Result<Option<ColumnSources<'a>>, StorageError> {
    let Some(generated) = group_col_descs.iter().find(|desc| {
        matches!(
            column_overrides.get(&desc.col_name),
            Some(ColumnOverride::GeneratedArray(_))
        )
    }) else {
        return Ok(None);
    };
    let refuse = |message: String| Err(StorageError::FormatMismatch(message));
    if !matches!(
        dm_kind,
        DataManagerKind::StandardStMan | DataManagerKind::IncrementalStMan
    ) {
        return refuse(format!(
            "generated array column {} needs StandardStMan or IncrementalStMan, not {dm_kind:?}",
            generated.col_name
        ));
    }
    let mut columns = Vec::with_capacity(group_col_descs.len());
    for desc in group_col_descs {
        let Some(override_value) = column_overrides.get(&desc.col_name) else {
            return refuse(format!(
                "generated array column {} shares its {dm_kind:?} group with column {}, \
                 which has no override; every column of the group must be overridden",
                generated.col_name, desc.col_name
            ));
        };
        if desc.is_record() {
            return refuse(format!(
                "record column {} cannot share a group with generated array column {}",
                desc.col_name, generated.col_name
            ));
        }
        if desc.is_array && desc.shape.is_empty() && dm_kind == DataManagerKind::IncrementalStMan {
            return refuse(format!(
                "IncrementalStMan does not write variable-shape array column {}",
                desc.col_name
            ));
        }
        if dm_kind == DataManagerKind::IncrementalStMan {
            refuse_ism_indirect_fixed_arrays(std::slice::from_ref(desc))?;
        }
        let source = if desc.is_array {
            match override_value {
                ColumnOverride::Values(values) => {
                    if values.len() != row_count {
                        return refuse(format!(
                            "array column {} override has {} values for {row_count} rows",
                            desc.col_name,
                            values.len()
                        ));
                    }
                    let contract = ArrayShapeContract::from_desc(desc)?;
                    for (row, value) in values.iter().enumerate() {
                        match value {
                            Some(Value::Array(array)) => {
                                contract.validate_cell(&desc.col_name, row, array)?;
                            }
                            Some(other) => {
                                return refuse(format!(
                                    "column override {} row {row} expected array value, found {:?}",
                                    desc.col_name,
                                    other.kind()
                                ));
                            }
                            None => {}
                        }
                    }
                    ColumnSource::Cells(values)
                }
                ColumnOverride::GeneratedArray(column) => {
                    if column.row_count() != row_count {
                        return refuse(format!(
                            "generated array column {} has {} rows for {row_count} rows",
                            desc.col_name,
                            column.row_count()
                        ));
                    }
                    ColumnSource::GeneratedArray(GeneratedArraySource::new(column, desc)?)
                }
                ColumnOverride::GeneratedScalar(_) | ColumnOverride::StreamedScalar(_) => {
                    return refuse(format!(
                        "array column {} cannot take a scalar override",
                        desc.col_name
                    ));
                }
                ColumnOverride::Deferred => return Err(deferred(desc, generated)),
            }
        } else {
            scalar_column_source(desc, override_value)?.ok_or_else(|| deferred(desc, generated))?
        };
        columns.push(source);
    }
    Ok(Some(ColumnSources::new(row_count, columns)))
}

fn deferred(desc: &ColumnDescContents, generated: &ColumnDescContents) -> StorageError {
    StorageError::FormatMismatch(format!(
        "deferred column {} cannot share a group with generated array column {}",
        desc.col_name, generated.col_name
    ))
}

#[cfg(test)]
mod tests {
    use casa_core::{ArrayValue, PrimitiveType, ScalarValue, Value};
    use ndarray::{ArrayD, IxDyn};

    use super::*;
    use crate::ColumnSchema;

    fn array_desc(
        name: &str,
        dtype: PrimitiveType,
        shape: Vec<i32>,
        nrdim: i32,
    ) -> ColumnDescContents {
        let mut desc = ColumnDescContents::from_column_schema(&ColumnSchema::array_variable(
            name, dtype, None,
        ));
        desc.shape = shape;
        desc.nrdim = nrdim;
        desc
    }

    #[test]
    fn rejects_negative_shape_dimension_without_wrapping() {
        let desc = array_desc("A", PrimitiveType::Float32, vec![-1, 4], 2);
        let generated = GeneratedArrayColumn::constant(1, None);
        let mut overrides = ColumnOverrides::for_row_count(1);
        overrides.insert_generated_array("A", generated);
        let err =
            generated_array_group_sources(DataManagerKind::StandardStMan, &[desc], &overrides, 1)
                .err()
                .expect("negative shape dimension must be rejected");
        assert!(err.to_string().contains("negative shape dimension"));
    }

    #[test]
    fn rejects_contradictory_nrdim_and_shape_length() {
        let desc = array_desc("A", PrimitiveType::Float32, vec![2, 3], 3);
        let generated = GeneratedArrayColumn::constant(1, None);
        let mut overrides = ColumnOverrides::for_row_count(1);
        overrides.insert_generated_array("A", generated);
        let err =
            generated_array_group_sources(DataManagerKind::StandardStMan, &[desc], &overrides, 1)
                .err()
                .expect("contradictory nrdim must be rejected");
        assert!(err.to_string().contains("contradicting nrdim"));
    }

    #[test]
    fn rejects_mismatched_sibling_array_values_and_row_counts() {
        let gen_desc = array_desc("GEN", PrimitiveType::Float32, vec![2], 1);
        let sib_desc = array_desc("SIB", PrimitiveType::Float32, vec![2], 1);
        let mut overrides = ColumnOverrides::for_row_count(1);
        overrides.insert_generated_array("GEN", GeneratedArrayColumn::constant(1, None));
        overrides.insert_values("SIB", vec![Some(Value::Scalar(ScalarValue::Float32(1.0)))]);
        let err = generated_array_group_sources(
            DataManagerKind::StandardStMan,
            &[gen_desc.clone(), sib_desc.clone()],
            &overrides,
            1,
        )
        .err()
        .expect("scalar value in array Values override must be rejected");
        assert!(err.to_string().contains("expected array value"));

        let wrong_shape = ArrayValue::Float32(ArrayD::zeros(IxDyn(&[3])));
        overrides.insert_values("SIB", vec![Some(Value::Array(wrong_shape))]);
        let err = generated_array_group_sources(
            DataManagerKind::StandardStMan,
            &[gen_desc.clone(), sib_desc.clone()],
            &overrides,
            1,
        )
        .err()
        .expect("wrong shape in sibling Values override must be rejected");
        assert!(err.to_string().contains("shape [3]"));

        overrides.insert_generated_array("GEN", GeneratedArrayColumn::constant(2, None));
        overrides.insert_values("SIB", vec![None]);
        let err = generated_array_group_sources(
            DataManagerKind::StandardStMan,
            &[gen_desc, sib_desc],
            &overrides,
            1,
        )
        .err()
        .expect("generated array row count mismatch must be rejected");
        assert!(err.to_string().contains("has 2 rows for 1 rows"));
    }
}
