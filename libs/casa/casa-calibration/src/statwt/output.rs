// SPDX-License-Identifier: LGPL-3.0-or-later
//! Resolve which scalar and spectral weight columns statwt writes.

use casa_core::{ArrayValue, Value};
use casa_ms::{MsError, MsResult};
use casa_tables::{Table, TableWriteLock};
use ndarray::{Array1, ArrayD, IxDyn, ShapeBuilder};

use crate::weight_spectra::{NewSpectra, SIGMA_SPECTRUM, WEIGHT_SPECTRUM, has_column};

use super::StatWtDataColumn;

#[derive(PartialEq, Eq)]
pub(super) struct Output {
    weight: bool,
    sigma: bool,
    weight_spectrum: bool,
    sigma_spectrum: bool,
    pub(super) spectral: bool,
}

pub(super) struct OutputPlan {
    pub(super) output: Output,
    initialize: Vec<(&'static str, &'static str)>,
    pub(super) empty_table: bool,
}

impl OutputPlan {
    pub(super) fn initialize(
        self,
        table: &mut Table,
        lock: &mut TableWriteLock,
    ) -> MsResult<Output> {
        if !self.initialize.is_empty() {
            initialize_spectra(table, &self.initialize, lock)?;
        }
        Ok(self.output)
    }
}

impl Output {
    pub(super) fn plan(
        table: &Table,
        column: StatWtDataColumn,
        split_channels: bool,
        selection: &[usize],
        persist: bool,
    ) -> MsResult<OutputPlan> {
        let sigma = column.raw();
        let weight = !sigma || !has_column(table, "CORRECTED_DATA");
        if !has_column(table, column.visibility_column()) {
            return Err(MsError::InvalidInput(format!(
                "statwt requires the {} column",
                column.visibility_column()
            )));
        }
        let weight_initialized = initialized(table, WEIGHT_SPECTRUM)?;
        let sigma_initialized = initialized(table, SIGMA_SPECTRUM)?;
        let spectral = split_channels || weight_initialized;
        if weight_initialized {
            check_spectrum(table, WEIGHT_SPECTRUM, selection)?;
        }
        let weight_spectrum = weight && spectral;
        let sigma_spectrum = sigma && (split_channels || sigma_initialized);
        if sigma_spectrum && sigma_initialized {
            check_spectrum(table, SIGMA_SPECTRUM, selection)?;
        }
        let mut initialize = Vec::new();
        if persist {
            if sigma_spectrum && !spectral {
                return Err(MsError::InvalidInput(
                    "SIGMA_SPECTRUM is only partially initialized".into(),
                ));
            }
            if weight_spectrum && !weight_initialized {
                initialize.push(("WEIGHT", WEIGHT_SPECTRUM));
            }
            if sigma_spectrum && !sigma_initialized {
                initialize.push(("SIGMA", SIGMA_SPECTRUM));
            }
        }
        Ok(OutputPlan {
            output: Self {
                weight,
                sigma,
                weight_spectrum,
                sigma_spectrum,
                spectral,
            },
            initialize,
            empty_table: table.row_count() == 0,
        })
    }

    pub(super) fn columns(&self) -> Vec<&'static str> {
        self.values().map(|(column, _)| column).collect()
    }

    pub(super) fn has_weight(&self) -> bool {
        self.weight
    }

    pub(super) fn has_sigma(&self) -> bool {
        self.sigma
    }

    pub(super) fn has_weight_spectrum(&self) -> bool {
        self.weight_spectrum
    }

    pub(super) fn has_sigma_spectrum(&self) -> bool {
        self.sigma_spectrum
    }

    fn values(&self) -> impl Iterator<Item = (&'static str, OutputValue)> {
        [
            (self.weight, "WEIGHT", OutputValue::Weight),
            (self.sigma, "SIGMA", OutputValue::Sigma),
            (
                self.weight_spectrum,
                WEIGHT_SPECTRUM,
                OutputValue::WeightSpectrum,
            ),
            (
                self.sigma_spectrum,
                SIGMA_SPECTRUM,
                OutputValue::SigmaSpectrum,
            ),
        ]
        .into_iter()
        .filter_map(|(write, name, value)| write.then_some((name, value)))
    }

    /// Build the output cells. `spectrum` is in casacore cell order for a
    /// `[correlation, channel]` cell of `shape`; it becomes WEIGHT_SPECTRUM
    /// without copying.
    pub(super) fn cells(
        &self,
        scalar_weights: &[f32],
        spectrum: Option<Vec<f32>>,
        shape: [usize; 2],
    ) -> Vec<ArrayValue> {
        let cell = |values: Vec<f32>| {
            ArrayD::from_shape_vec(IxDyn(&shape).f(), values).expect("spectrum cell shape")
        };
        let mut sigma_spectrum = self.sigma_spectrum.then(|| {
            let spectrum = spectrum.as_deref().expect("spectral output");
            cell(spectrum.iter().copied().map(sigma).collect())
        });
        let mut weight_spectrum = spectrum.filter(|_| self.weight_spectrum).map(cell);
        self.values()
            .map(|(_, value)| {
                ArrayValue::Float32(match value {
                    OutputValue::Weight => Array1::from_vec(scalar_weights.to_vec()).into_dyn(),
                    OutputValue::Sigma => {
                        Array1::from_iter(scalar_weights.iter().copied().map(sigma)).into_dyn()
                    }
                    OutputValue::WeightSpectrum => weight_spectrum.take().expect("spectral output"),
                    OutputValue::SigmaSpectrum => sigma_spectrum.take().expect("spectral output"),
                })
            })
            .collect()
    }
}

enum OutputValue {
    Weight,
    Sigma,
    WeightSpectrum,
    SigmaSpectrum,
}

pub(super) fn sigma(weight: f32) -> f32 {
    if weight == 0.0 {
        -1.0
    } else {
        weight.sqrt().recip()
    }
}

fn initialized(table: &Table, column: &str) -> MsResult<bool> {
    if table.row_count() == 0 || !has_column(table, column) {
        return Ok(false);
    }
    let reader = table.column_accessor(column)?;
    Ok(match reader.array_cell_is_defined_uncached(0) {
        Ok(defined) => defined,
        Err(_) => reader.array_cells_owned_uncached(&[0])?[0].is_some(),
    })
}

fn check_spectrum(table: &Table, column: &str, selection: &[usize]) -> MsResult<()> {
    let reader = table.column_accessor(column)?;
    for batch in selection.chunks(8192) {
        let missing = match reader.array_shapes_uncached(batch) {
            Ok(shapes) => shapes.iter().position(Option::is_none),
            Err(_) => reader
                .array_cells_owned_uncached(batch)?
                .iter()
                .position(Option::is_none),
        };
        if let Some(index) = missing {
            return Err(MsError::InvalidInput(format!(
                "{column} is undefined at row {}",
                batch[index]
            )));
        }
    }
    Ok(())
}

fn initialize_spectra(
    table: &mut Table,
    columns: &[(&'static str, &'static str)],
    lock: &mut TableWriteLock,
) -> MsResult<()> {
    let rows: Vec<_> = (0..table.row_count()).collect();
    let shapes = read_flag_shapes(table, &rows)?;
    let spectrum_names: Vec<&'static str> = columns.iter().map(|&(_, spectrum)| spectrum).collect();
    let mut new_spectra = NewSpectra::prepare(table, &spectrum_names, shapes.iter().copied())?;
    let max_cell = shapes.iter().map(|[a, b]| a * b).max().unwrap_or(1).max(1);
    let batch_size = (casa_ms::TARGET_BATCH_BYTES / (4 * max_cell)).clamp(1, 8192);
    let chunks: Vec<&[usize]> = rows.chunks(batch_size).collect();

    // Stage all newly created columns first so a missing or mismatched scalar
    // cell aborts before any schema or on-disk table mutation occurs.
    for &(scalar, spectrum) in columns {
        if new_spectra.contains(spectrum) && !chunks.is_empty() {
            stage_new_spectrum(table, scalar, spectrum, &shapes, &chunks, &mut new_spectra)?;
        }
    }

    // Validate all scalar inputs for pre-existing uninitialized columns before
    // publishing any new columns or writing any in-place chunks.
    let existing: Vec<_> = columns
        .iter()
        .copied()
        .filter(|&(_, spectrum)| !new_spectra.contains(spectrum))
        .collect();
    for &(scalar, _) in &existing {
        validate_scalar_column(table, scalar, &rows, &shapes)?;
    }

    new_spectra.publish(table, lock)?;

    for (scalar, spectrum) in existing {
        for &selected in &chunks {
            let input = table
                .column_accessor(scalar)?
                .array_cells_owned_uncached(selected)?;
            let mut edit = table.row_accessor_mut().prepare(&[spectrum])?;
            for (&row, value) in selected.iter().zip(input) {
                let expanded = expand_scalar_to_spectrum(row, shapes[row], value, scalar)?;
                edit.seek(row)?;
                edit.set_value_at(0, Value::Array(expanded))?;
            }
            edit.flush()?;
            drop(edit);
            lock.record_write();
            table
                .prepare_patch()?
                .using_write_lock(Some(lock))
                .save_selected_rows(&[spectrum], selected)?;
            table.discard_persisted_cell_updates(&[spectrum], selected);
        }
    }
    Ok(())
}

fn read_flag_shapes(table: &Table, rows: &[usize]) -> MsResult<Vec<[usize; 2]>> {
    let flag_column = table.column_accessor("FLAG")?;
    let mut shapes = Vec::with_capacity(rows.len());
    for selected in rows.chunks(8192) {
        let batch = match flag_column.array_shapes_uncached(selected) {
            Ok(shapes) => shapes,
            Err(_) => flag_column
                .array_cells_owned_uncached(selected)?
                .iter()
                .map(|value| value.as_ref().map(|cell| cell.shape().to_vec()))
                .collect(),
        };
        for (&row, shape) in selected.iter().zip(batch) {
            let Some([correlations, channels]) = shape.as_deref() else {
                return Err(MsError::InvalidInput(format!(
                    "invalid FLAG shape at row {row}"
                )));
            };
            shapes.push([*correlations, *channels]);
        }
    }
    Ok(shapes)
}

fn validate_scalar_column(
    table: &Table,
    scalar: &str,
    rows: &[usize],
    shapes: &[[usize; 2]],
) -> MsResult<()> {
    let reader = table.column_accessor(scalar)?;
    for selected in rows.chunks(8192) {
        let cells = reader.array_cells_owned_uncached(selected)?;
        for (&row, value) in selected.iter().zip(cells) {
            let Some(ArrayValue::Float32(value)) = value else {
                return Err(MsError::InvalidInput(format!(
                    "{scalar} is undefined at row {row}"
                )));
            };
            if value.shape() != [shapes[row][0]] {
                return Err(MsError::InvalidInput(format!(
                    "invalid {scalar} shape at row {row}"
                )));
            }
        }
    }
    Ok(())
}

fn stage_new_spectrum(
    table: &Table,
    scalar: &str,
    spectrum: &'static str,
    shapes: &[[usize; 2]],
    chunks: &[&[usize]],
    new_spectra: &mut NewSpectra,
) -> MsResult<()> {
    let read_chunk = |selected: &[usize]| -> MsResult<Vec<Option<ArrayValue>>> {
        Ok(table
            .column_accessor(scalar)?
            .array_cells_owned_uncached(selected)?)
    };
    let mut current = read_chunk(chunks[0])?;
    for (idx, &selected) in chunks.iter().enumerate() {
        let (write_res, next_res) = std::thread::scope(|scope| {
            let reader = chunks
                .get(idx + 1)
                .map(|&next_sel| scope.spawn(|| read_chunk(next_sel)));
            let write_res = (|| -> MsResult<()> {
                for (&row, value) in selected.iter().zip(current.drain(..)) {
                    let expanded = expand_scalar_to_spectrum(row, shapes[row], value, scalar)?;
                    new_spectra.append(spectrum, &expanded)?;
                }
                Ok(())
            })();
            let next_res = reader.map(|handle| handle.join().expect("scalar prefetch panicked"));
            (write_res, next_res)
        });
        write_res?;
        if let Some(next) = next_res {
            current = next?;
        }
    }
    Ok(())
}

fn expand_scalar_to_spectrum(
    row: usize,
    [correlations, channels]: [usize; 2],
    value: Option<ArrayValue>,
    scalar: &str,
) -> MsResult<ArrayValue> {
    let Some(ArrayValue::Float32(value)) = value else {
        return Err(MsError::InvalidInput(format!(
            "{scalar} is undefined at row {row}"
        )));
    };
    if value.shape() != [correlations] {
        return Err(MsError::InvalidInput(format!(
            "invalid {scalar} shape at row {row}"
        )));
    }
    let mut flat = Vec::with_capacity(correlations * channels);
    if let Some(slice) = value.as_slice_memory_order() {
        for _ in 0..channels {
            flat.extend_from_slice(slice);
        }
    } else {
        let base: Vec<f32> = (0..correlations).map(|c| value[c]).collect();
        for _ in 0..channels {
            flat.extend_from_slice(&base);
        }
    }
    Ok(ArrayValue::Float32(
        ArrayD::from_shape_vec(IxDyn(&[correlations, channels]).f(), flat)
            .expect("expanded spectrum shape"),
    ))
}

#[cfg(test)]
mod output_tests {
    use casa_core::{PrimitiveType, RecordField, RecordValue, ScalarValue, Value};
    use casa_ms::schema::main_table::REQUIRED_COLUMNS;
    use casa_ms::{ColumnKind, MeasurementSet, MeasurementSetBuilder};
    use casa_tables::{ColumnSchema, TableWriteLock};

    use super::*;

    fn two_row_ms(path: &std::path::Path) -> MeasurementSet {
        let mut ms = MeasurementSet::create_memory(MeasurementSetBuilder::new()).unwrap();
        ms.main_table_mut()
            .add_column(
                ColumnSchema::array_variable("DATA", PrimitiveType::Complex32, Some(2)),
                None,
            )
            .unwrap();
        for _ in 0..2 {
            let mut fields: Vec<RecordField> = REQUIRED_COLUMNS
                .iter()
                .map(|column| {
                    let value = match (column.data_type, column.column_kind) {
                        (PrimitiveType::Int32, ColumnKind::Scalar) => {
                            Value::Scalar(ScalarValue::Int32(0))
                        }
                        (PrimitiveType::Float64, ColumnKind::Scalar) => {
                            Value::Scalar(ScalarValue::Float64(1.0))
                        }
                        (PrimitiveType::Bool, ColumnKind::Scalar) => {
                            Value::Scalar(ScalarValue::Bool(false))
                        }
                        (PrimitiveType::Bool, ColumnKind::VariableArray { ndim }) => {
                            let shape = if ndim == 2 { vec![2, 4] } else { vec![1; ndim] };
                            Value::Array(ArrayValue::Bool(ArrayD::from_elem(IxDyn(&shape), false)))
                        }
                        (PrimitiveType::Float64, ColumnKind::FixedArray { shape }) => {
                            Value::Array(ArrayValue::Float64(ArrayD::zeros(IxDyn(shape))))
                        }
                        (PrimitiveType::Float32, ColumnKind::VariableArray { ndim: 1 }) => {
                            Value::Array(ArrayValue::Float32(ArrayD::from_elem(IxDyn(&[2]), 1.0)))
                        }
                        _ => unreachable!("unexpected MAIN column {}", column.name),
                    };
                    RecordField::new(column.name, value)
                })
                .collect();
            fields.push(RecordField::new(
                "DATA",
                Value::Array(ArrayValue::Complex32(ArrayD::from_elem(
                    IxDyn(&[2, 4]),
                    casa_core::Complex32::new(1.0, 0.0),
                ))),
            ));
            ms.main_table_mut()
                .add_row(RecordValue::new(fields))
                .unwrap();
        }
        ms.save_as(path).unwrap();
        MeasurementSet::open(path).unwrap()
    }

    #[test]
    fn rejects_partially_initialized_sigma_spectrum_in_preview_and_write() {
        let scratch = tempfile::tempdir().unwrap();
        let path = scratch.path().join("partial_sigma_spec.ms");
        let mut ms = two_row_ms(&path);
        let table = ms.main_table_mut();
        table
            .add_column(
                ColumnSchema::array_variable(WEIGHT_SPECTRUM, PrimitiveType::Float32, Some(2)),
                None,
            )
            .unwrap();
        table
            .add_column(
                ColumnSchema::array_variable(SIGMA_SPECTRUM, PrimitiveType::Float32, Some(2)),
                None,
            )
            .unwrap();
        let cell = Value::Array(ArrayValue::Float32(ArrayD::from_elem(IxDyn(&[2, 4]), 1.0)));
        table
            .column_accessor_mut(WEIGHT_SPECTRUM)
            .unwrap()
            .set(0, cell.clone())
            .unwrap();
        table
            .column_accessor_mut(WEIGHT_SPECTRUM)
            .unwrap()
            .set(1, cell.clone())
            .unwrap();
        // Define only row 0 of SIGMA_SPECTRUM, leaving row 1 undefined.
        table
            .column_accessor_mut(SIGMA_SPECTRUM)
            .unwrap()
            .set(0, cell)
            .unwrap();
        for persist in [false, true] {
            let err = Output::plan(table, StatWtDataColumn::Data, false, &[0, 1], persist)
                .err()
                .unwrap();
            assert!(
                err.to_string()
                    .contains("SIGMA_SPECTRUM is undefined at row 1"),
                "{err}"
            );
        }
    }

    #[test]
    fn dual_spectrum_init_does_not_publish_weight_spectrum_when_sigma_is_invalid() {
        let scratch = tempfile::tempdir().unwrap();
        let path = scratch.path().join("bad_sigma.ms");
        let mut ms = two_row_ms(&path);
        // Corrupt row 1 SIGMA to shape [1] while FLAG has 2 correlations.
        ms.main_table_mut()
            .column_accessor_mut("SIGMA")
            .unwrap()
            .set(
                1,
                Value::Array(ArrayValue::Float32(ArrayD::from_elem(IxDyn(&[1]), 1.0))),
            )
            .unwrap();
        ms.main_table_mut()
            .prepare_patch()
            .unwrap()
            .save_selected_rows(&["SIGMA"], &[1])
            .unwrap();

        let mut lock = TableWriteLock::acquire_to_reread(&path, 0).unwrap();
        let mut reopened = MeasurementSet::open(&path).unwrap();
        let plan = Output::plan(
            reopened.main_table(),
            StatWtDataColumn::Data,
            true,
            &[0, 1],
            true,
        )
        .unwrap();
        let err = plan
            .initialize(reopened.main_table_mut(), &mut lock)
            .err()
            .unwrap();
        assert!(
            err.to_string().contains("invalid SIGMA shape at row 1"),
            "{err}"
        );
        drop(reopened);
        lock.release().unwrap();

        let after = MeasurementSet::open(&path).unwrap();
        assert!(!has_column(after.main_table(), WEIGHT_SPECTRUM));
        assert!(!has_column(after.main_table(), SIGMA_SPECTRUM));
    }
}
