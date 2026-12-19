// SPDX-License-Identifier: LGPL-3.0-or-later
//! Physical visibility columns requested by a MeasurementSet transform.

use std::path::Path;

use casa_core::ArrayValue;
use casa_tables::streamed_tiled::StreamedTiledShapeValueType;

use casa_ms::MeasurementSet;
use casa_ms::schema::main_table::OptionalMainColumn;

use super::channel_average::{sigma_from_weight, weight_from_sigma};
use super::{MsTransformError, TransformDataColumn, TransformInputView};

#[derive(Clone, Copy)]
pub(super) struct VisibilityCopy {
    pub(super) source: OptionalMainColumn,
    pub(super) output: OptionalMainColumn,
}

impl VisibilityCopy {
    pub(super) fn value_type(self) -> StreamedTiledShapeValueType {
        if self.source == OptionalMainColumn::FloatData {
            StreamedTiledShapeValueType::Float32
        } else {
            StreamedTiledShapeValueType::Complex32
        }
    }
}

pub(super) struct VisibilityColumns(Vec<VisibilityCopy>);

impl VisibilityColumns {
    pub(super) fn resolve(
        input: &MeasurementSet,
        selection: TransformDataColumn,
        explicit: Option<&[OptionalMainColumn]>,
        path: &Path,
        view: Option<&dyn TransformInputView>,
    ) -> Result<Self, MsTransformError> {
        use OptionalMainColumn::{CorrectedData, Data, FloatData, LagData, ModelData};

        let default: (&[OptionalMainColumn], bool) = match selection {
            TransformDataColumn::Data => (&[Data], false),
            TransformDataColumn::CorrectedData => (&[CorrectedData], true),
            TransformDataColumn::ModelData => (&[ModelData], true),
            TransformDataColumn::DataModelCorrected => (&[Data, ModelData, CorrectedData], false),
            TransformDataColumn::FloatData => (&[FloatData], false),
            TransformDataColumn::FloatDataAndData => (&[FloatData, Data], false),
            TransformDataColumn::LagData => (&[LagData], false),
            TransformDataColumn::LagDataAndData => (&[LagData, Data], false),
            TransformDataColumn::All => {
                (&[Data, CorrectedData, ModelData, FloatData, LagData], false)
            }
        };
        let (sources, rename_to_data) = explicit.map_or(default, |columns| {
            (columns, matches!(columns, [CorrectedData | ModelData]))
        });
        let contains = |column: OptionalMainColumn| {
            view.is_some_and(|view| view.provides(input, column.name()))
                || input
                    .main_table()
                    .schema()
                    .is_some_and(|schema| schema.contains_column(column.name()))
        };
        let missing = |column: OptionalMainColumn| MsTransformError::MissingDataColumn {
            path: path.display().to_string(),
            column: column.name().to_string(),
        };
        let mut columns = Vec::new();
        for &source in sources {
            if contains(source) {
                let output = if rename_to_data { Data } else { source };
                columns.push(VisibilityCopy { source, output });
            } else if explicit.is_some() || selection != TransformDataColumn::All {
                return Err(missing(source));
            }
        }
        if columns.is_empty() {
            return Err(MsTransformError::NoDataColumns);
        }
        Ok(Self(columns))
    }

    pub(super) fn copies(&self) -> &[VisibilityCopy] {
        &self.0
    }

    #[cfg(test)]
    pub(super) fn from_copies(copies: Vec<VisibilityCopy>) -> Self {
        Self(copies)
    }

    pub(super) fn promote_singleton_visibility(&mut self) {
        use OptionalMainColumn::{CorrectedData, Data, ModelData};
        if let [copy] = self.0.as_mut_slice()
            && matches!(copy.source, CorrectedData | ModelData)
        {
            copy.output = Data;
        }
    }

    pub(super) fn contains_output(&self, name: &str) -> bool {
        self.0.iter().any(|copy| copy.output.name() == name)
    }

    pub(super) fn regular_bytes_per_sample(&self) -> usize {
        self.0
            .iter()
            .map(|column| match column.source {
                OptionalMainColumn::LagData => 0,
                OptionalMainColumn::FloatData => 4,
                _ => 8,
            })
            .sum()
    }

    pub(super) fn source_names(&self) -> String {
        self.0
            .iter()
            .map(|copy| copy.source.name())
            .collect::<Vec<_>>()
            .join(",")
    }

    pub(super) fn output_names(&self) -> String {
        self.0
            .iter()
            .map(|copy| copy.output.name())
            .collect::<Vec<_>>()
            .join(",")
    }

    pub(super) fn corrected_becomes_data(&self) -> bool {
        self.0.iter().any(|copy| {
            copy.source == OptionalMainColumn::CorrectedData
                && copy.output == OptionalMainColumn::Data
        })
    }

    pub(super) fn align_scalar_weights_slices(&self, weight: &mut [f32], sigma: &mut [f32]) {
        if self.corrected_becomes_data() {
            for (dst_sigma, &src_weight) in sigma.iter_mut().zip(weight.iter()) {
                *dst_sigma = sigma_from_weight(src_weight);
            }
        } else if !self.preserves_both_scalars() {
            for (dst_weight, &src_sigma) in weight.iter_mut().zip(sigma.iter()) {
                *dst_weight = weight_from_sigma(src_sigma);
            }
        }
    }

    pub(super) fn align_scalar_weights(&self, weight: &mut ArrayValue, sigma: &mut ArrayValue) {
        if let (ArrayValue::Float32(weight_arr), ArrayValue::Float32(sigma_arr)) = (weight, sigma) {
            if let (Some(w), Some(s)) = (weight_arr.as_slice_mut(), sigma_arr.as_slice_mut())
                && w.len() == s.len()
            {
                self.align_scalar_weights_slices(w, s);
                return;
            }
            if self.corrected_becomes_data() {
                *sigma_arr = weight_arr.mapv(sigma_from_weight);
            } else if !self.preserves_both_scalars() {
                *weight_arr = sigma_arr.mapv(weight_from_sigma);
            }
        }
    }

    fn preserves_both_scalars(&self) -> bool {
        use OptionalMainColumn::{CorrectedData, Data, ModelData};
        // Preserve the weights of sparse layouts that CASA's all mode cannot
        // copy. A singleton mapped into DATA takes the ordinary DATA rules.
        if let [column] = self.0.as_slice() {
            matches!(column.output, CorrectedData | ModelData)
        } else {
            self.contains_output(CorrectedData.name()) && self.contains_output(Data.name())
        }
    }
}
