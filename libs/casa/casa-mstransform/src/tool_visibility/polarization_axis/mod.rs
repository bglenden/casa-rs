// SPDX-License-Identifier: LGPL-3.0-or-later
//! Correlation selection and Stokes projection on the MS tool's leading axis.

use std::collections::HashMap;
use std::sync::Arc;

use casa_coordinates::StokesType;
use casa_core::ArrayValue;
use ndarray::ArrayD;

use super::{input, shaped};
use casa_ms::selection::ToolCorrelationSelection;
use casa_ms::{MeasurementSet, MsResult};

mod conversion;
pub(super) use conversion::Conversion;

/// In-row selection of recorded correlation products or derived Stokes values.
pub struct VisibilityPolarization {
    project: Projection,
}

type RecordedCorrelations = Arc<HashMap<i32, ToolCorrelationSelection>>;

enum Projection {
    Stored(RecordedCorrelations),
    Converted {
        types: Vec<StokesType>,
        plans: HashMap<i32, Conversion>,
        recorded: Option<RecordedCorrelations>,
    },
}

#[derive(Clone, Copy)]
pub(super) enum WritePolarization<'a> {
    Stored(&'a [usize]),
    Converted { count: usize, plan: &'a Conversion },
}

impl WritePolarization<'_> {
    pub(super) fn count(self) -> usize {
        match self {
            Self::Stored(indices) => indices.len(),
            Self::Converted { count, .. } => count,
        }
    }
}

impl VisibilityPolarization {
    /// Use the recorded products selected by the CASA MS selection grammar.
    pub fn stored(matches: Vec<ToolCorrelationSelection>) -> Self {
        Self {
            project: Projection::Stored(Arc::new(
                matches
                    .into_iter()
                    .map(|plan| (plan.description_id, plan))
                    .collect(),
            )),
        }
    }

    /// Select or convert correlations using the legacy selector's initialized
    /// layout. It takes that layout from the first selected data description.
    pub fn legacy_selected(
        description_count: usize,
        input_codes: &[i32],
        types: Vec<StokesType>,
    ) -> Self {
        let indices = types
            .iter()
            .map(|kind| input_codes.iter().position(|&code| code == kind.code()))
            .collect::<Option<Vec<_>>>();
        if let Some(indices) = indices {
            Self::stored(
                (0..description_count)
                    .map(|id| ToolCorrelationSelection {
                        description_id: id as i32,
                        indices: indices.clone(),
                        types: types.clone(),
                    })
                    .collect(),
            )
        } else {
            let plans = (0..description_count)
                .map(|id| (id as i32, Conversion::new(input_codes, &types)))
                .collect();
            Self {
                project: Projection::Converted {
                    plans,
                    types,
                    recorded: None,
                },
            }
        }
    }

    /// Convert the selected rows to the requested Stokes or correlation types.
    /// # Errors
    /// The DATA_DESCRIPTION or POLARIZATION rows cannot be read.
    pub fn converted(ms: &MeasurementSet, types: Vec<StokesType>) -> MsResult<Self> {
        let descriptions = ms.data_description()?;
        let polarization = ms.polarization()?;
        let mut plans = HashMap::with_capacity(descriptions.row_count());
        for id in 0..descriptions.row_count() {
            if descriptions.flag_row(id)? {
                continue;
            }
            let pol_id = usize::try_from(descriptions.polarization_id(id)?)
                .map_err(|_| input("negative POLARIZATION_ID"))?;
            let codes = polarization.corr_type(pol_id)?;
            let id = i32::try_from(id).map_err(|_| input("DATA_DESCRIPTION row exceeds i32"))?;
            plans.insert(id, Conversion::new(&codes, &types));
        }
        Ok(Self {
            project: Projection::Converted {
                types,
                plans,
                recorded: None,
            },
        })
    }

    /// Apply this conversion to products already selected by an iterator.
    /// Each conversion uses the physical correlation labels of its input.
    ///
    /// # Errors
    /// Requires a conversion and a stored-product selection respectively.
    pub fn over_recorded_selection(&self, selection: &Self) -> MsResult<Self> {
        let (Projection::Converted { types, .. }, Projection::Stored(recorded)) =
            (&self.project, &selection.project)
        else {
            return Err(input("expected converted and recorded polarization plans"));
        };
        let plans = recorded
            .iter()
            .map(|(&id, selection)| {
                let codes = selection
                    .types
                    .iter()
                    .map(|kind| kind.code())
                    .collect::<Vec<_>>();
                (id, Conversion::new(&codes, types))
            })
            .collect();
        Ok(Self {
            project: Projection::Converted {
                types: types.clone(),
                plans,
                recorded: Some(Arc::clone(recorded)),
            },
        })
    }

    /// Whether complex visibilities are converted to derived polarization values.
    pub fn is_conversion(&self) -> bool {
        matches!(self.project, Projection::Converted { .. })
    }

    /// Whether a legacy stored selection needs a permutation or a subset of
    /// three or more correlations. The legacy complex writer refuses those
    /// projections because they cannot be represented by its column slice.
    pub fn legacy_noncanonical_complex_write(&self, recorded_count: usize) -> bool {
        let Projection::Stored(plans) = &self.project else {
            return false;
        };
        plans.values().next().is_some_and(|plan| {
            !plan.indices.is_sorted()
                || (plan.indices.len() > 2 && plan.indices.len() != recorded_count)
        })
    }

    pub(super) fn write_projection(&self, id: i32) -> MsResult<WritePolarization<'_>> {
        match &self.project {
            Projection::Stored(plans) => plans
                .get(&id)
                .map(|plan| WritePolarization::Stored(&plan.indices))
                .ok_or_else(|| missing_description(id)),
            Projection::Converted { types, plans, .. } => plans
                .get(&id)
                .map(|plan| WritePolarization::Converted {
                    count: types.len(),
                    plan,
                })
                .ok_or_else(|| missing_description(id)),
        }
    }

    pub(super) fn types(&self, id: i32) -> MsResult<&[StokesType]> {
        match &self.project {
            Projection::Stored(plans) => plans
                .get(&id)
                .map(|plan| plan.types.as_slice())
                .ok_or_else(|| missing_description(id)),
            Projection::Converted { types, .. } => Ok(types),
        }
    }

    pub(super) fn gather(&self, values: ArrayValue, ids: &[i32]) -> MsResult<ArrayValue> {
        let plans = match &self.project {
            Projection::Stored(plans) => plans,
            Projection::Converted {
                recorded: Some(plans),
                ..
            } => plans,
            Projection::Converted { recorded: None, .. } => return Ok(values),
        };
        macro_rules! gather {
            ($($kind:ident),+) => {
                match values {
                    $(ArrayValue::$kind(values) => gather_correlations(&values, ids, plans)
                        .map(ArrayValue::$kind),)+
                    _ => Err(input("invalid correlation array element type")),
                }
            };
        }
        gather!(Bool, Float32, Complex32, Complex64)
    }

    pub(super) fn apply_conversion(&self, values: ArrayValue, ids: &[i32]) -> MsResult<ArrayValue> {
        let Projection::Converted { types, plans, .. } = &self.project else {
            return Ok(values);
        };
        let ArrayValue::Complex32(values) = values else {
            return Err(input(
                "polarization conversion requires Complex visibility data",
            ));
        };
        project_rows(&values, ids, types.len(), plans, |plan, samples, output| {
            plan.append(samples, output)
        })
        .map(ArrayValue::Complex32)
    }

    pub(super) fn converted_flags(
        &self,
        flags: &ArrayD<bool>,
        ids: &[i32],
    ) -> MsResult<ArrayD<bool>> {
        let Projection::Converted { types, plans, .. } = &self.project else {
            return Err(input("Stokes projection is missing"));
        };
        project_rows(flags, ids, types.len(), plans, Conversion::append_flags)
    }

    pub(super) fn legacy_weight(
        &self,
        values: ArrayValue,
        ids: &[i32],
        sigma: bool,
    ) -> MsResult<ArrayValue> {
        let Projection::Converted { types, plans, .. } = &self.project else {
            return Ok(values);
        };
        let ArrayValue::Float32(values) = values else {
            return Err(input(
                "polarization projection requires Float WEIGHT or SIGMA",
            ));
        };
        project_rows(&values, ids, types.len(), plans, |plan, samples, output| {
            if sigma {
                plan.append_sigmas(samples, output)
            } else {
                plan.append_weights(samples, output)
            }
        })
        .map(ArrayValue::Float32)
    }

    pub(super) fn averaging_inputs(
        &self,
        flags: ArrayValue,
        weights: ArrayValue,
        ids: &[i32],
    ) -> MsResult<(ArrayValue, ArrayValue)> {
        let Projection::Converted { types, plans, .. } = &self.project else {
            return Ok((flags, weights));
        };
        let (ArrayValue::Bool(flags), ArrayValue::Float32(weights)) = (flags, weights) else {
            return Err(input(
                "polarization averaging requires Bool FLAG and Float WEIGHT",
            ));
        };
        let width = types.len();
        let &[in_corr, channels, rows] = flags.shape() else {
            return Err(input("polarization averaging requires a FLAG cube"));
        };
        if weights.shape() != [in_corr, rows] {
            return Err(input(
                "WEIGHT does not match the polarization averaging axes",
            ));
        }
        let row_size = super::baseline_axis::element_count(&[width, channels])?;
        if row_size == 0 {
            return Err(input(
                "polarization averaging requires nonempty correlation and channel axes",
            ));
        }
        let mut flags = self.converted_flags(&flags, ids)?;
        let weights = project_rows(&weights, ids, width, plans, Conversion::append_weights)?;
        let flags_mem = flags
            .as_slice_memory_order_mut()
            .ok_or_else(|| input("projected flags are not contiguous"))?;
        let weights_mem = weights
            .as_slice_memory_order()
            .ok_or_else(|| input("projected weights are not contiguous"))?;
        for (row_flags, row_weights) in flags_mem
            .chunks_exact_mut(row_size)
            .zip(weights_mem.chunks_exact(width))
        {
            for cell in row_flags.chunks_exact_mut(width) {
                for (flag, &weight) in cell.iter_mut().zip(row_weights) {
                    *flag |= weight <= 0.0;
                }
            }
        }
        Ok((ArrayValue::Bool(flags), ArrayValue::Float32(weights)))
    }
}

fn gather_correlations<T: Copy>(
    values: &ArrayD<T>,
    ids: &[i32],
    plans: &HashMap<i32, ToolCorrelationSelection>,
) -> MsResult<ArrayD<T>> {
    let id = ids
        .first()
        .ok_or_else(|| input("no selected polarization rows"))?;
    let width = plans
        .get(id)
        .ok_or_else(|| missing_description(*id))?
        .indices
        .len();
    project_rows(values, ids, width, plans, |plan, samples, output| {
        if plan.indices.len() != width {
            return Err(input(
                "selected data descriptions have different correlation counts",
            ));
        }
        for &index in &plan.indices {
            output.push(
                *samples
                    .get(index)
                    .ok_or_else(|| input("selected correlation is outside the visibility axis"))?,
            );
        }
        Ok(())
    })
}

fn project_rows<T: Copy, P>(
    values: &ArrayD<T>,
    ids: &[i32],
    width: usize,
    plans: &HashMap<i32, P>,
    mut project: impl FnMut(&P, &[T], &mut Vec<T>) -> MsResult<()>,
) -> MsResult<ArrayD<T>> {
    let mut shape = values.shape().to_vec();
    let input_width = shape.first().copied().unwrap_or(0);
    if shape.len() < 2 || input_width == 0 || shape.last().copied() != Some(ids.len()) {
        return Err(input(
            "visibility array has invalid correlation or row dimensions",
        ));
    }
    let memory = values
        .as_slice_memory_order()
        .ok_or_else(|| input("visibility correlation array is not contiguous"))?;
    let cells_per_row = super::baseline_axis::element_count(&shape[1..shape.len() - 1])?;
    let row_stride = input_width
        .checked_mul(cells_per_row)
        .ok_or_else(|| input("visibility shape is too large"))?;
    shape[0] = width;
    let total = super::baseline_axis::element_count(&shape)?;
    let mut output = Vec::new();
    output
        .try_reserve_exact(total)
        .map_err(|_| input("cannot allocate polarization-projected visibility array"))?;
    if cells_per_row == 0 {
        return shaped(&shape, output);
    }
    for (&id, row) in ids.iter().zip(memory.chunks_exact(row_stride)) {
        let plan = plans.get(&id).ok_or_else(|| missing_description(id))?;
        for samples in row.chunks_exact(input_width) {
            project(plan, samples, &mut output)?;
        }
    }
    shaped(&shape, output)
}

fn missing_description(id: i32) -> casa_ms::MsError {
    input(format!(
        "no polarization selection for data description {id}"
    ))
}

#[cfg(test)]
mod tests {
    use casa_core::{PrimitiveType, RecordField, RecordValue, ScalarValue, Value};
    use casa_tables::{ColumnSchema, Table, TableSchema};

    use super::*;
    use crate::tool_visibility::{VisibilityChannels, VisibilityReadOptions, read_tool_visibility};

    #[test]
    fn averaging_inputs_rejects_mismatched_weight_rank() {
        let plan = VisibilityPolarization::legacy_selected(1, &[5, 8], vec![StokesType::I]);
        let flags = ArrayValue::Bool(shaped(&[2, 4, 1], vec![false; 8]).unwrap());
        let bad_weights = ArrayValue::Float32(shaped(&[2, 2, 1], vec![1.0; 4]).unwrap());
        let err = plan.averaging_inputs(flags, bad_weights, &[0]).unwrap_err();
        assert!(err.to_string().contains("WEIGHT"), "{err}");
    }

    #[test]
    fn empty_correlation_flag_row_channel_averaging_does_not_panic() {
        let schema = TableSchema::new(vec![
            ColumnSchema::scalar("DATA_DESC_ID", PrimitiveType::Int32),
            ColumnSchema::array_fixed("FLAG", PrimitiveType::Bool, vec![2, 4]),
            ColumnSchema::scalar("TIME", PrimitiveType::Float64),
        ])
        .unwrap();
        let mut table = Table::with_schema_memory(schema);
        for _ in 0..2 {
            table
                .add_row(RecordValue::new(vec![
                    RecordField::new("DATA_DESC_ID", Value::Scalar(ScalarValue::Int32(0))),
                    RecordField::new(
                        "FLAG",
                        Value::Array(ArrayValue::Bool(shaped(&[2, 4], vec![false; 8]).unwrap())),
                    ),
                    RecordField::new("TIME", Value::Scalar(ScalarValue::Float64(100.0))),
                ]))
                .unwrap();
        }
        let pol = VisibilityPolarization::stored(vec![ToolCorrelationSelection {
            description_id: 0,
            indices: Vec::new(),
            types: Vec::new(),
        }]);
        let channels = VisibilityChannels::new(2, 0, 2, 2, 4).unwrap();
        let record = read_tool_visibility(
            &table,
            &[],
            None,
            &[0, 1],
            &["flag_row".to_owned()],
            None,
            VisibilityReadOptions {
                channels: Some(channels),
                polarization: Some(&pol),
                ..Default::default()
            },
        )
        .unwrap();
        let Some(Value::Array(ArrayValue::Bool(flags))) = record.get("flag_row") else {
            panic!("expected flag_row");
        };
        assert_eq!(flags.shape(), &[2]);
        assert!(flags.iter().all(|&flagged| flagged));
    }
}
