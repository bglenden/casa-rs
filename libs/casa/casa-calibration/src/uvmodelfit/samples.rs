// SPDX-License-Identifier: LGPL-3.0-or-later
//! Accumulate the fit's small normal equations in bounded MS row batches.

use std::collections::BTreeMap;
use std::ops::Range;

use casa_components::ShapeTransform;
use casa_core::{ArrayValue, Complex32, Complex64};
use casa_ms::maximum_visibility_cell_elements;
use casa_ms::schema::main_table::VisibilityDataColumn;
use casa_ms::{MeasurementSet, MsResult, ResolvedMsSelection, ResolvedMsSelectionRow};
use casa_tables::{SelectedArray1DCells, Table};
use ndarray::{ArrayD, Axis};

use super::{Equations, FitModel, PARAMETERS, invalid};
use crate::model_columns::calibration_channel_span;
const CORRECTED: VisibilityDataColumn = VisibilityDataColumn::CorrectedData;
const WORKSPACE_BYTES: usize = 32 * 1024 * 1024;

pub(super) struct FitSamples<'a> {
    ms: &'a MeasurementSet,
    selected: &'a ResolvedMsSelection,
    frequencies: BTreeMap<i32, Vec<f64>>,
    channels: BTreeMap<i32, Range<usize>>,
    parallel: BTreeMap<i32, Vec<usize>>,
    batch_rows: usize,
}

impl<'a> FitSamples<'a> {
    pub(super) fn new(ms: &'a MeasurementSet, selected: &'a ResolvedMsSelection) -> MsResult<Self> {
        let spectral_windows = ms.spectral_window()?;
        let mut frequencies = BTreeMap::new();
        let mut channels = BTreeMap::new();
        let polarization = ms.polarization()?;
        let mut parallel = BTreeMap::new();
        for row in &selected.selected_rows {
            let window = row.spectral_window_id;
            if let std::collections::btree_map::Entry::Vacant(entry) = frequencies.entry(window) {
                let window_index =
                    usize::try_from(window).map_err(|_| invalid("negative SPECTRAL_WINDOW_ID"))?;
                let values = spectral_windows.chan_freq(window_index)?;
                let indices = selected
                    .channel_selections
                    .get(&window)
                    .and_then(calibration_channel_span)
                    .unwrap_or(0..values.len());
                if indices.end > values.len() {
                    return Err(invalid("channel selection exceeds the spectral window"));
                }
                channels.insert(window, indices);
                entry.insert(values);
            }
            let id = row.polarization_id;
            if let std::collections::btree_map::Entry::Vacant(entry) = parallel.entry(id) {
                let pol_index =
                    usize::try_from(id).map_err(|_| invalid("negative POLARIZATION_ID"))?;
                let correlations = polarization.corr_type(pol_index)?;
                entry.insert(
                    correlations
                        .iter()
                        .enumerate()
                        .filter_map(|(index, &code)| {
                            matches!(code, 5 | 8 | 9 | 12).then_some(index)
                        })
                        .collect(),
                );
            }
        }
        let cell_elements = maximum_visibility_cell_elements(ms).map_err(invalid)?;
        let bytes_per_row = cell_elements.saturating_mul(16).max(1);
        let batch_rows = (WORKSPACE_BYTES / bytes_per_row).clamp(1, 1024);
        Ok(Self {
            ms,
            selected,
            frequencies,
            channels,
            parallel,
            batch_rows,
        })
    }

    pub(super) fn equations(
        &self,
        model: FitModel,
        vary: &[bool; PARAMETERS],
    ) -> MsResult<Equations> {
        let transform = model.transform()?;
        let mut equations = Equations::default();
        for rows in self.selected.selected_rows.chunks(self.batch_rows) {
            let rows: Vec<_> = rows
                .iter()
                .filter(|row| !row.flag_row && row.antenna1_id != row.antenna2_id)
                .collect();
            if rows.is_empty() {
                continue;
            }
            let batch = self.batch(&rows)?;
            for (index, row) in rows.into_iter().enumerate() {
                let sample = batch.sample(index)?;
                self.accumulate(&mut equations, row, sample, &transform, model, vary)?;
            }
        }
        if equations.sum_weight.is_nan() || equations.sum_weight <= 0.0 {
            return Err(invalid(
                "found no unflagged weighted visibility data to fit",
            ));
        }
        Ok(equations)
    }

    fn batch(&self, rows: &[&ResolvedMsSelectionRow]) -> MsResult<Batch> {
        let indices: Vec<_> = rows.iter().map(|row| row.row_index).collect();
        let main = self.ms.main_table();
        let read = |column| {
            main.column_accessor(column)?
                .array_cells_owned_uncached(&indices)
        };
        Ok(Batch {
            data: read(CORRECTED.name())?,
            flags: read("FLAG")?,
            weights: read("WEIGHT")?,
            uvw: read_uvw(main, &indices)?,
        })
    }

    fn accumulate(
        &self,
        equations: &mut Equations,
        row: &ResolvedMsSelectionRow,
        sample: Sample<'_>,
        transform: &ShapeTransform,
        model: FitModel,
        vary: &[bool; PARAMETERS],
    ) -> MsResult<()> {
        let window = &self.frequencies[&row.spectral_window_id];
        let parallel = &self.parallel[&row.polarization_id];
        if sample.flags.shape() != sample.data.shape()
            || sample.data.shape()[1] != window.len()
            || parallel.iter().any(|&pol| pol >= sample.data.shape()[0])
        {
            return Err(invalid(
                "visibility arrays do not match the MeasurementSet layout",
            ));
        }
        if !sample.weight.is_finite()
            || sample.weight <= 0.0
            || !sample.uvw.iter().all(|v| v.is_finite())
        {
            return Ok(());
        }
        let baseline = transform.at_baseline(sample.uvw);
        for channel in self.channels[&row.spectral_window_id].clone() {
            if sample
                .flags
                .index_axis(Axis(1), channel)
                .iter()
                .any(|&flag| flag)
            {
                continue;
            }
            let frequency = window[channel];
            let shape = baseline.at_frequency(frequency).map_err(invalid)?;
            let (predicted, slopes) = model.derivatives(sample.uvw, frequency, shape);
            for &polarization in parallel {
                let value = sample.data[[polarization, channel]];
                if !value.is_finite() {
                    continue;
                }
                let measured = Complex64::new(f64::from(value.re), f64::from(value.im));
                equations.add(measured - predicted, &slopes, sample.weight, vary);
            }
        }
        Ok(())
    }
}

fn read_uvw(table: &Table, rows: &[usize]) -> MsResult<Vec<[f64; 3]>> {
    let column = table.column_accessor("UVW")?;
    let expected = rows
        .len()
        .checked_mul(3)
        .ok_or_else(|| invalid("UVW batch size overflow"))?;
    // The typed selected-row reader avoids a whole-column read for IncrementalStMan.
    if let Ok(SelectedArray1DCells::Float64(values)) = column.array_cells_1d_typed_uncached(rows) {
        if values.axis0_count() != 3 || values.values().len() != expected {
            return Err(invalid("a visibility fit row has an invalid cell shape"));
        }
        return Ok(values.values().as_chunks::<3>().0.to_vec());
    }

    column
        .array_cells_owned_uncached(rows)?
        .into_iter()
        .map(|value| {
            let Some(ArrayValue::Float64(uvw)) = value else {
                return Err(invalid("UVW is not a Double array"));
            };
            if uvw.ndim() != 1 || uvw.len() != 3 {
                return Err(invalid("a visibility fit row has an invalid cell shape"));
            }
            Ok(std::array::from_fn(|axis| uvw[axis]))
        })
        .collect()
}

struct Batch {
    data: Vec<Option<ArrayValue>>,
    flags: Vec<Option<ArrayValue>>,
    weights: Vec<Option<ArrayValue>>,
    uvw: Vec<[f64; 3]>,
}

impl Batch {
    fn sample(&self, index: usize) -> MsResult<Sample<'_>> {
        let Some(ArrayValue::Complex32(data)) = &self.data[index] else {
            return Err(invalid("there are no corrected visibility samples"));
        };
        let Some(ArrayValue::Bool(flags)) = &self.flags[index] else {
            return Err(invalid("FLAG is not a Bool array"));
        };
        let Some(ArrayValue::Float32(weights)) = &self.weights[index] else {
            return Err(invalid("WEIGHT is not a Float array"));
        };
        if weights.is_empty() || weights.ndim() != 1 || data.ndim() != 2 || flags.ndim() != 2 {
            return Err(invalid("a visibility fit row has an invalid cell shape"));
        }
        let first = weights[[0]];
        let last = weights[[weights.len() - 1]];
        let weight = 0.5 * f64::from(first) + 0.5 * f64::from(last);
        Ok(Sample {
            data,
            flags,
            weight,
            uvw: self.uvw[index],
        })
    }
}

struct Sample<'a> {
    data: &'a ArrayD<Complex32>,
    flags: &'a ArrayD<bool>,
    weight: f64,
    uvw: [f64; 3],
}

#[cfg(test)]
mod tests {
    use casa_core::Value;
    use casa_ms::{MsSelection, build_table_schema, schema::main_table::OptionalMainColumn};
    use ndarray::{ArrayD, IxDyn, arr1};

    use crate::session::resolve_casa_calibration_selection;
    use crate::solve::observation_gain::tests::trial_ms;
    use crate::uvmodelfit::{VisibilityFitRequest, VisibilityFitShape, fit_visibility_component};

    use super::*;

    #[test]
    fn msv2_fit_skips_zero_weight_nan_negative_weight_and_nan_uvw() {
        let root = trial_ms();
        let path = root.path().join("ms_trial.ms");
        let mut ms = MeasurementSet::open(&path).unwrap();
        let selection = resolve_casa_calibration_selection(&ms, &MsSelection::default()).unwrap();
        let cross_rows: Vec<usize> = selection
            .selected_rows
            .iter()
            .filter(|r| !r.flag_row && r.antenna1_id != r.antenna2_id)
            .map(|r| r.row_index)
            .collect();
        assert!(cross_rows.len() >= 4);

        let data0 = ms
            .main_table()
            .cell_accessor(cross_rows[0], "DATA")
            .unwrap()
            .array()
            .unwrap()
            .clone();
        let ArrayValue::Complex32(template) = data0 else {
            panic!("complex DATA");
        };
        let shape = template.shape().to_vec();
        let schema =
            build_table_schema(&[*OptionalMainColumn::CorrectedData.column_def()]).unwrap();
        let col_def = schema.column("CORRECTED_DATA").unwrap().clone();
        let default_val = Value::Array(ArrayValue::Complex32(ArrayD::from_elem(
            IxDyn(&shape),
            Complex32::new(7.5, 0.0),
        )));
        ms.main_table_mut()
            .add_column(col_def, Some(default_val))
            .unwrap();

        // Row 0: zero weight + NaN visibility.
        let wt_len = shape[0];
        ms.main_table_mut()
            .cell_accessor_mut(cross_rows[0], "WEIGHT")
            .unwrap()
            .set(Value::Array(ArrayValue::Float32(ArrayD::from_elem(
                IxDyn(&[wt_len]),
                0.0_f32,
            ))))
            .unwrap();
        ms.main_table_mut()
            .cell_accessor_mut(cross_rows[0], "CORRECTED_DATA")
            .unwrap()
            .set(Value::Array(ArrayValue::Complex32(ArrayD::from_elem(
                IxDyn(&shape),
                Complex32::new(f32::NAN, f32::NAN),
            ))))
            .unwrap();
        // Row 1: negative weight + huge outlier.
        ms.main_table_mut()
            .cell_accessor_mut(cross_rows[1], "WEIGHT")
            .unwrap()
            .set(Value::Array(ArrayValue::Float32(ArrayD::from_elem(
                IxDyn(&[wt_len]),
                -50.0_f32,
            ))))
            .unwrap();
        ms.main_table_mut()
            .cell_accessor_mut(cross_rows[1], "CORRECTED_DATA")
            .unwrap()
            .set(Value::Array(ArrayValue::Complex32(ArrayD::from_elem(
                IxDyn(&shape),
                Complex32::new(999.0, 0.0),
            ))))
            .unwrap();
        // Row 2: NaN UVW.
        ms.main_table_mut()
            .cell_accessor_mut(cross_rows[2], "UVW")
            .unwrap()
            .set(Value::Array(ArrayValue::Float64(
                arr1(&[f64::NAN, 0.0, 0.0]).into_dyn(),
            )))
            .unwrap();
        ms.save().unwrap();

        let reopened = MeasurementSet::open(&path).unwrap();
        let resolved =
            resolve_casa_calibration_selection(&reopened, &MsSelection::default()).unwrap();
        let fit = fit_visibility_component(
            &reopened,
            &resolved,
            VisibilityFitRequest {
                shape: VisibilityFitShape::Point,
                initial: &[2.0, 0.0, 0.0],
                vary: &[true, false, false],
                iterations: 5,
            },
        )
        .unwrap();
        assert!(
            (fit.parameters[0] - 7.5).abs() < 1.0e-5,
            "got {:?}",
            fit.parameters
        );
        assert!(fit.formal_errors[0].is_finite() && fit.formal_errors[0] > 0.0);
    }

    #[test]
    fn msv2_fit_rejects_mismatched_correlation_layout_without_panicking() {
        let root = trial_ms();
        let path = root.path().join("ms_trial.ms");
        let ms = MeasurementSet::open(&path).unwrap();
        let selection = resolve_casa_calibration_selection(&ms, &MsSelection::default()).unwrap();
        let samples = FitSamples::new(&ms, &selection).unwrap();
        let row = selection
            .selected_rows
            .iter()
            .find(|r| !r.flag_row && r.antenna1_id != r.antenna2_id)
            .unwrap();
        let nchan = samples.frequencies[&row.spectral_window_id].len();
        // Provide only 1 correlation row while ms_trial POLARIZATION has 4 (parallel indices [0, 3]).
        assert!(
            samples.parallel[&row.polarization_id]
                .iter()
                .any(|&p| p >= 1)
        );
        let narrow_data = ArrayD::from_elem(IxDyn(&[1, nchan]), Complex32::new(1.0, 0.0));
        let narrow_flags = ArrayD::from_elem(IxDyn(&[1, nchan]), false);
        let sample = Sample {
            data: &narrow_data,
            flags: &narrow_flags,
            weight: 1.0,
            uvw: [10.0, 20.0, 0.0],
        };
        let model = FitModel {
            shape: VisibilityFitShape::Point,
            values: [1.0, 0.0, 0.0, 0.0, 0.0, 0.0],
        };
        let transform = model.transform().unwrap();
        let mut eq = Equations::default();
        let err = samples
            .accumulate(
                &mut eq,
                row,
                sample,
                &transform,
                model,
                &[true, false, false, false, false, false],
            )
            .unwrap_err();
        assert!(err.to_string().contains("layout"));
    }
}
