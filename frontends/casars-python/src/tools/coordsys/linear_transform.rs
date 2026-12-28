// SPDX-License-Identifier: LGPL-3.0-or-later

use casa_coordinates::TabularEdit;
use casa_coordinates::{CoordinateError, CoordinateModel, CoordinateSystem, CoordinateType};
use casa_core::{ArrayValue, RecordValue, ScalarValue, Value};
use ndarray::Array2;
use numpy::{PyArrayDescrMethods, PyReadonlyArrayDyn, PyUntypedArray, PyUntypedArrayMethods};
use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;

use crate::convert::Variant;

use super::frame_metadata::{coordinate, missing};
use super::inspect::coordinate_type;
use super::{CoordinateState, PyCoordsys};

fn raised(message: impl ToString) -> PyErr {
    PyRuntimeError::new_err(message.to_string())
}

pub(in crate::tools) fn validate_restored_linear_coordinates(
    coordinates: &CoordinateSystem,
    record: &RecordValue,
) -> PyResult<()> {
    casa_imageanalysis::tool::coords::validate_restored_linear_coordinates(coordinates, record)
        .map_err(raised)
}

pub(super) fn matrix_input(value: Option<&Bound<'_, PyAny>>) -> PyResult<Array2<f64>> {
    let invalid = || raised("The value array is not a double or integer array");
    let value = value.filter(|value| !value.is_none()).ok_or_else(invalid)?;
    let (mut shape, values) = if let Ok(array) = value.cast::<PyUntypedArray>() {
        if array.ndim() == 0 {
            return Err(raised("The value array is empty"));
        }
        if !matches!(array.dtype().kind(), b'i' | b'u' | b'f') {
            return Err(invalid());
        }
        let native = value.call_method1("astype", ("float64",))?;
        let native = native.extract::<PyReadonlyArrayDyn<'_, f64>>()?;
        (
            native.shape().to_vec(),
            native.as_array().t().iter().copied().collect(),
        )
    } else {
        match value.extract::<Variant>()? {
            Variant::Numbers(values) => (vec![values.len()], values),
            Variant::Array { shape, values } => (shape, values),
            Variant::Complex(_) => {
                return Err(raised("The value array is empty"));
            }
            _ => return Err(invalid()),
        }
    };
    if shape.len() == 1 {
        shape.push(1);
    }
    let [rows, cols] = shape.as_slice() else {
        return Err(raised(
            "The transform matrix must have at most two dimensions",
        ));
    };
    // CASA's displayed transform is the transpose of its native WCS PC.
    Array2::from_shape_vec((*cols, *rows), values).map_err(raised)
}

fn write_fields(target: &mut RecordValue, source: &RecordValue, fields: &[&str]) -> PyResult<()> {
    for &name in fields {
        let value = source
            .get(name)
            .ok_or_else(|| raised(format!("Missing coordinate field {name}")))?;
        target.upsert(name, value.clone());
    }
    Ok(())
}

fn edit_record(original: &RecordValue, changed: &CoordinateModel) -> PyResult<RecordValue> {
    let mut updated = original.clone();
    let native = changed.to_record();
    match changed {
        CoordinateModel::Spectral(spectral) => {
            let (key, fields) = if spectral.has_linear_mapping() {
                ("wcs", &["pc"][..])
            } else {
                (
                    "tabular",
                    &[
                        "pc",
                        "crval",
                        "cdelt",
                        "crpix",
                        "units",
                        "pixelvalues",
                        "worldvalues",
                    ][..],
                )
            };
            let Some(Value::Record(source)) = native.get(key) else {
                return Err(raised(format!("Missing spectral coordinate field {key}")));
            };
            if let Some(Value::Record(destination)) = updated.get_mut(key) {
                write_fields(destination, source, fields)?;
            } else {
                updated.upsert(key, Value::Record(source.clone()));
            }
        }
        CoordinateModel::Direction(_) => write_fields(&mut updated, &native, &["pc", "cdelt"])?,
        CoordinateModel::Tabular(_) => write_fields(
            &mut updated,
            &native,
            &["pc", "crval", "cdelt", "crpix", "worldvalues"],
        )?,
        _ => write_fields(&mut updated, &native, &["pc"])?,
    }
    Ok(updated)
}

pub(super) fn normalize_restored_matrix(
    original: &RecordValue,
    model: &CoordinateModel,
) -> PyResult<Option<RecordValue>> {
    let table = match model {
        CoordinateModel::Tabular(_) => original,
        CoordinateModel::Spectral(spectral) if !spectral.has_linear_mapping() => {
            recorded_coordinate(original, "tabular")?
        }
        _ => return Ok(None),
    };
    let matrix = match table.get("pc") {
        Some(Value::Array(ArrayValue::Float64(values))) => values.first().copied(),
        Some(Value::Array(ArrayValue::Float32(values))) => values.first().copied().map(f64::from),
        Some(Value::Scalar(ScalarValue::Float64(value))) => Some(*value),
        _ => None,
    };
    if matrix.is_some_and(|factor| factor != 1.0) {
        Ok(Some(edit_record(original, model)?))
    } else if matches!(model, CoordinateModel::Spectral(_)) {
        let edited = edit_record(original, model)?;
        let normalized = recorded_coordinate(&edited, "tabular")?;
        // Restore replaces stored sample positions with channel numbers.
        // The three reference fields may already match on a different grid.
        let changed = ["crpix", "crval", "cdelt", "pixelvalues"]
            .iter()
            .any(|field| table.get(field) != normalized.get(field));
        Ok(changed.then_some(edited))
    } else if matches!(model, CoordinateModel::Tabular(table) if !table.pixel_values().is_empty()) {
        let edited = edit_record(original, model)?;
        Ok((&edited != original).then_some(edited))
    } else {
        Ok(None)
    }
}

fn update_stored_coordinate(
    record: &mut RecordValue,
    field: &str,
    model: &CoordinateModel,
) -> PyResult<()> {
    let Some(Value::Record(original)) = record.get(field) else {
        return Err(raised("Missing coordinate record"));
    };
    let stored = edit_record(original, model)?;
    record.upsert(field, Value::Record(stored));
    Ok(())
}

fn change_tabular_matrix(model: &CoordinateModel, factor: f64) -> PyResult<CoordinateModel> {
    match model {
        CoordinateModel::Tabular(tabular) => Ok(tabular
            .clone()
            .with_linear_transform(factor)
            .map_err(raised)?
            .into()),
        CoordinateModel::Spectral(spectral) => Ok(spectral
            .clone()
            .with_linear_transform(factor)
            .map_err(raised)?
            .into()),
        _ => Err(raised(
            "Coordinate no longer supports its tabular transform",
        )),
    }
}

fn recorded_coordinate<'a>(record: &'a RecordValue, field: &str) -> PyResult<&'a RecordValue> {
    match record.get(field) {
        Some(Value::Record(value)) => Ok(value),
        _ => Err(raised("Missing coordinate record")),
    }
}

impl CoordinateState {
    // The live record reader retains sampled references. Only a non-unit
    // matrix needs to be removed before editing and reapplied afterwards.
    fn live_tabular_factors(&self) -> impl Iterator<Item = (usize, f64)> + '_ {
        (0..self.coordinates.n_coordinates()).filter_map(|index| {
            let factor = match self.coordinates.coordinate(index) {
                CoordinateModel::Tabular(table) => table.linear_transform(),
                CoordinateModel::Spectral(spectral) if !spectral.has_linear_mapping() => {
                    spectral.linear_transform()
                }
                _ => return None,
            };
            (factor != 1.0).then_some((index, factor))
        })
    }

    pub(super) fn editable_record(&self) -> PyResult<RecordValue> {
        let mut record = self.record.clone();
        let mut matrices = self.live_tabular_factors().peekable();
        if matrices.peek().is_none() {
            return Ok(record);
        }
        let placements = self
            .coordinates
            .coordinates_in_record(&record)
            .map_err(raised)?;
        for (index, _) in matrices {
            let original = self.coordinates.coordinate(index);
            let unscaled = change_tabular_matrix(original, 1.0)?;
            update_stored_coordinate(&mut record, &placements[index].field, &unscaled)?;
        }
        Ok(record)
    }

    pub(super) fn apply_edited_record(&mut self, record: RecordValue) -> PyResult<()> {
        let coordinates = self
            .coordinates
            .restore_live_record_with_layout(&record)
            .map_err(raised)?;
        self.apply_edited_coordinates(record, coordinates)
    }

    pub(super) fn edit_record_axis(
        &self,
        record: &mut RecordValue,
        axis: usize,
        edit: TabularEdit,
    ) -> PyResult<()> {
        let owner = if matches!(edit, TabularEdit::ReferencePixel(_)) {
            self.coordinates.pixel_axis_owner(axis)
        } else {
            self.coordinates.world_axis_owner(axis)
        };
        if let Some((index, _)) = owner {
            match self.coordinates.coordinate(index) {
                CoordinateModel::Spectral(spectral) if !spectral.has_linear_mapping() => {
                    return self
                        .coordinates
                        .edit_live_spectral_reference_in_record(record, index, edit)
                        .map_err(raised);
                }
                CoordinateModel::Tabular(table)
                    if !table.pixel_values().is_empty() || table.linear_transform() != 1.0 =>
                {
                    let placements = self
                        .coordinates
                        .coordinates_in_record(record)
                        .map_err(raised)?;
                    let placement = &placements[index];
                    let native = recorded_coordinate(record, &placement.field)?;
                    let CoordinateModel::Tabular(table) =
                        placement.model(record).map_err(raised)?
                    else {
                        return Err(raised(
                            "Coordinate no longer supports its tabular transform",
                        ));
                    };
                    let mut table = table.with_live_reference(native).map_err(raised)?;
                    table.edit_live_reference(edit).map_err(raised)?;
                    return update_stored_coordinate(record, &placement.field, &table.into());
                }
                _ => {}
            }
        }
        match edit {
            TabularEdit::ReferencePixel(value) => {
                CoordinateSystem::set_reference_pixel_in_record(record, axis, value)
            }
            TabularEdit::ReferenceValue(value) => {
                CoordinateSystem::set_world_reference_value_in_record(record, axis, value)
            }
            TabularEdit::Increment(value) => {
                CoordinateSystem::set_world_increment_in_record(record, axis, value)
            }
        }
        .map(|_| ())
        .map_err(raised)
    }

    pub(super) fn apply_edited_coordinates(
        &mut self,
        mut record: RecordValue,
        mut coordinates: CoordinateSystem,
    ) -> PyResult<()> {
        let mut matrices = self.live_tabular_factors().peekable();
        if matrices.peek().is_some() {
            let previous = self
                .coordinates
                .coordinates_in_record(&self.record)
                .map_err(raised)?;
            let placements = coordinates.coordinates_in_record(&record).map_err(raised)?;
            for (index, factor) in &mut matrices {
                let field = &previous[index].field;
                let index = placements
                    .iter()
                    .position(|placement| &placement.field == field)
                    .ok_or_else(|| raised("Missing coordinate placement"))?;
                let changed = change_tabular_matrix(coordinates.coordinate(index), factor)?;
                update_stored_coordinate(&mut record, field, &changed)?;
                coordinates.replace_coordinate(index, changed);
            }
        }
        drop(matrices);
        coordinates.retain_direction_mix_ranges(&self.coordinates);
        self.record = record;
        self.coordinates = coordinates;
        Ok(())
    }
}

fn apply_matrix(
    state: &mut CoordinateState,
    kind: CoordinateType,
    matrix: Array2<f64>,
) -> PyResult<bool> {
    let (model, placement) = coordinate(state, kind)?.ok_or_else(|| missing(kind))?;
    let placements = state
        .coordinates
        .coordinates_in_record(&state.record)
        .map_err(raised)?;
    let index = placements
        .iter()
        .position(|entry| entry.field == placement.field)
        .ok_or_else(|| raised("Missing coordinate placement"))?;
    let sliced = placement.pixel_axes.len() != model.n_pixel_axes()
        || placement.world_axes.len() != model.n_world_axes();
    let full = if sliced {
        placement.model(&state.record).map_err(raised)?
    } else {
        model.clone()
    };
    let count = full.n_world_axes();
    let valid_shape = if matches!(full, CoordinateModel::Tabular(_)) {
        matrix.len() == 1
    } else {
        matrix.dim() == (count, count)
    };
    // CASA returns true when the coordinate refuses a matrix of the wrong shape.
    if !valid_shape
        || matches!(
            full,
            CoordinateModel::Stokes(_) | CoordinateModel::Quality(_)
        )
    {
        return Ok(true);
    }
    if matrix.iter().any(|value| !value.is_finite()) {
        return Err(raised(
            "The linear transform matrix must contain finite values",
        ));
    }
    let changed = match full {
        CoordinateModel::Direction(direction) => direction
            .with_normalized_pc_matrix(matrix)
            .map_err(raised)?
            .into(),
        CoordinateModel::Linear(linear) => {
            if casa_imageanalysis::tool::coords::has_zero_row(&matrix) {
                return Err(raised(
                    "wcs wcsset_error: Linear transformation matrix is singular",
                ));
            }
            linear.with_pc_matrix(matrix).into()
        }
        CoordinateModel::Spectral(spectral) => spectral
            .with_linear_transform(matrix[[0, 0]])
            .map_err(raised)?
            .into(),
        CoordinateModel::Tabular(tabular) => tabular
            .with_linear_transform(matrix[[0, 0]])
            .map_err(raised)?
            .into(),
        CoordinateModel::Stokes(_) | CoordinateModel::Quality(_) | CoordinateModel::System(_) => {
            return Ok(true);
        }
    };
    let mut record = state.record.clone();
    update_stored_coordinate(&mut record, &placement.field, &changed)?;
    let changed = if sliced {
        match state.coordinates.restore_record_with_layout(&record) {
            Ok(restored) => restored.coordinate(index).clone(),
            Err(CoordinateError::UnsupportedAxisLayout(_)) => {
                let mut record = state.editable_record()?;
                update_stored_coordinate(&mut record, &placement.field, &changed)?;
                let restored =
                    CoordinateSystem::from_live_mapped_record(&record).map_err(raised)?;
                state.apply_edited_coordinates(record, restored)?;
                return Ok(true);
            }
            Err(error) => return Err(raised(error)),
        }
    } else {
        changed
    };
    state.coordinates.replace_coordinate(index, changed);
    state.record = record;
    Ok(true)
}

#[pymethods]
impl PyCoordsys {
    #[pyo3(signature = (r#type="", value=None), text_signature = "($self, type='', value=[])")]
    fn setlineartransform(
        &self,
        py: Python<'_>,
        r#type: &str,
        value: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<bool> {
        if r#type.is_empty() {
            return Err(raised("You must specify the coordinate type"));
        }
        let matrix = matrix_input(value)?;
        py.detach(|| apply_matrix(&mut self.state(), coordinate_type(r#type), matrix))
    }
}
