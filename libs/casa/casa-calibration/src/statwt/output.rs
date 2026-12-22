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

impl Output {
    pub(super) fn prepare(
        table: &mut Table,
        column: StatWtDataColumn,
        split_channels: bool,
        selection: &[usize],
        lock: Option<&mut TableWriteLock>,
    ) -> MsResult<Self> {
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
            check_weight_spectrum(table, selection)?;
        }
        let weight_spectrum = weight && spectral;
        let sigma_spectrum = sigma && (split_channels || sigma_initialized);
        if let Some(lock) = lock {
            if sigma_spectrum && !spectral {
                return Err(MsError::InvalidInput(
                    "SIGMA_SPECTRUM is only partially initialized".into(),
                ));
            }
            let mut initialize = Vec::new();
            if weight_spectrum && !weight_initialized {
                initialize.push(("WEIGHT", WEIGHT_SPECTRUM));
            }
            if sigma_spectrum && !sigma_initialized {
                initialize.push(("SIGMA", SIGMA_SPECTRUM));
            }
            for (scalar, spectrum) in initialize {
                initialize_spectrum(table, scalar, spectrum, lock)?;
            }
        }
        Ok(Self {
            weight,
            sigma,
            weight_spectrum,
            sigma_spectrum,
            spectral,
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

fn check_weight_spectrum(table: &Table, selection: &[usize]) -> MsResult<()> {
    let reader = table.column_accessor(WEIGHT_SPECTRUM)?;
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
                "WEIGHT_SPECTRUM is undefined at row {}",
                batch[index]
            )));
        }
    }
    Ok(())
}

fn initialize_spectrum(
    table: &mut Table,
    scalar: &str,
    spectrum: &'static str,
    lock: &mut TableWriteLock,
) -> MsResult<()> {
    let rows: Vec<_> = (0..table.row_count()).collect();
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
    let mut new_spectrum = NewSpectra::prepare(table, &[spectrum], shapes.iter().copied())?;
    let max_cell = shapes.iter().map(|[a, b]| a * b).max().unwrap_or(1).max(1);
    let batch_size = (casa_ms::TARGET_BATCH_BYTES / (4 * max_cell)).clamp(1, 8192);
    let chunks: Vec<&[usize]> = rows.chunks(batch_size).collect();
    if new_spectrum.contains(spectrum) && !chunks.is_empty() {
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
                        new_spectrum.append(spectrum, &expanded)?;
                    }
                    Ok(())
                })();
                let next_res =
                    reader.map(|handle| handle.join().expect("scalar prefetch panicked"));
                (write_res, next_res)
            });
            write_res?;
            if let Some(next) = next_res {
                current = next?;
            }
        }
        return new_spectrum.publish(table, lock);
    }
    for selected in chunks {
        let input = table
            .column_accessor(scalar)?
            .array_cells_owned_uncached(selected)?;
        let mut edit = (!new_spectrum.contains(spectrum))
            .then(|| table.row_accessor_mut().prepare(&[spectrum]))
            .transpose()?;
        for (&row, value) in selected.iter().zip(input) {
            let expanded = expand_scalar_to_spectrum(row, shapes[row], value, scalar)?;
            if let Some(edit) = &mut edit {
                edit.seek(row)?;
                edit.set_value_at(0, Value::Array(expanded))?;
            } else {
                new_spectrum.append(spectrum, &expanded)?;
            }
        }
        if let Some(mut edit) = edit {
            edit.flush()?;
            lock.record_write();
            table
                .prepare_patch()?
                .using_write_lock(Some(lock))
                .save_selected_rows(&[spectrum], selected)?;
            table.discard_persisted_cell_updates(&[spectrum], selected);
        }
    }
    new_spectrum.publish(table, lock)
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
