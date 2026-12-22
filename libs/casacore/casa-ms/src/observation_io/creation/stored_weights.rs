// SPDX-License-Identifier: LGPL-3.0-or-later
//! Preserve MSv2's stored flags and uncertainty columns alongside a batch.
//! MSv4's scientific batch folds row flags and carries no separate sigma.
//! These storage-preservation reads stay inside the MSv2 creation adapter.
use crate::observation_io::{
    Msv2Observation,
    update::{request_error, storage},
};
use casa_core::measures::MjdHighPrec;
use casa_observation::{ObservationError, VisibilityBatch};
use casa_tables::{
    RequiredScalarColumnDestination, RequiredScalarColumnValuesMut, SelectedArray1DCellsMut,
    SelectedArray2DCellsMut, Table,
};

/// Reused storage for one batch's original acquired rows, without padding.
#[derive(Default)]
pub(super) struct StoredWeights {
    rows: Vec<usize>,
    flagged_rows: Vec<usize>,
    flag_slots: Vec<usize>,
    samples: Vec<Option<usize>>,
    flags: Vec<bool>,
    row_flags: Vec<bool>,
    weights: Vec<f32>,
    sigmas: Vec<f32>,
    weight_spectrum: Vec<f32>,
    sigma_spectrum: Vec<f32>,
    weight_spectrum_in_batch: bool,
    correlations: usize,
    cell: usize,
}

/// Original columns of one acquired sample, in correlation-fastest order.
#[derive(Clone, Copy)]
pub(super) struct StoredSample<'a> {
    /// Stored `FLAG` cell when `row_flag` is true; `None` means the batch's
    /// flags are already identical to stored `FLAG`.
    pub(super) flags: Option<&'a [bool]>,
    pub(super) row_flag: bool,
    /// Stored `WEIGHT` cell when the batch carries `WEIGHT_SPECTRUM`; `None`
    /// means the batch's weight row 0 is already stored `WEIGHT`.
    pub(super) weights: Option<&'a [f32]>,
    pub(super) sigmas: Option<&'a [f32]>,
    pub(super) weight_spectrum: Option<&'a [f32]>,
    pub(super) weight_spectrum_from_batch: bool,
    pub(super) sigma_spectrum: Option<&'a [f32]>,
}

impl StoredWeights {
    /// Whether `WEIGHT_SPECTRUM` is already held in the read batch's weights.
    pub(super) fn weight_spectrum_in_batch(&self) -> bool {
        self.weight_spectrum_in_batch
    }

    /// Preserve stored metadata alongside an already-read `Roles::ALL` batch,
    /// skipping re-reads of `FLAG` (except row-flagged rows), `WEIGHT` (when
    /// the batch read `WEIGHT`), and `WEIGHT_SPECTRUM` (when the batch read
    /// `WEIGHT_SPECTRUM`).
    pub(super) fn read(
        &mut self,
        source: &Msv2Observation,
        batch: &VisibilityBatch<'_>,
        weight_column: &str,
    ) -> Result<(), ObservationError> {
        self.rows.clear();
        self.flagged_rows.clear();
        self.flag_slots.clear();
        self.samples.clear();
        self.flags.clear();
        self.row_flags.clear();
        self.weights.clear();
        self.sigmas.clear();
        self.weight_spectrum.clear();
        self.sigma_spectrum.clear();
        self.weight_spectrum_in_batch = weight_column == "WEIGHT_SPECTRUM";
        self.correlations = batch.correlations.len();
        self.cell = self.correlations * batch.channel_count();
        let origin = MjdHighPrec::new(0., 0.);
        for sample in 0..batch.samples() {
            let coordinate = batch.sample(sample);
            let time = batch
                .time
                .seconds_since(sample / batch.samples_per_time(), origin);
            let row = source.main_row(batch.partition, time, coordinate.baseline);
            self.samples.push(row.map(|row| {
                let index = self.rows.len();
                self.rows.push(row as usize);
                index
            }));
        }
        if self.rows.is_empty() {
            return Ok(());
        }
        let main = source.measurement_set().main_table();
        main.required_scalar_columns_for_rows_into(
            &self.rows,
            &mut [RequiredScalarColumnDestination::new(
                "FLAG_ROW",
                RequiredScalarColumnValuesMut::Bool(&mut self.row_flags),
            )],
        )
        .map_err(storage)?;
        if self.row_flags.len() != self.rows.len() {
            return Err(request_error(
                "stored flags/weights do not have the batch's cell shape",
            ));
        }
        self.flag_slots.reserve(self.rows.len());
        for (&row, &row_flag) in self.rows.iter().zip(&self.row_flags) {
            if row_flag {
                self.flag_slots.push(self.flagged_rows.len());
                self.flagged_rows.push(row);
            } else {
                self.flag_slots.push(usize::MAX);
            }
        }
        if !self.flagged_rows.is_empty() {
            main.column_accessor("FLAG")
                .map_err(storage)?
                .fill_array_cells_2d_channel_range_typed_uncached(
                    &self.flagged_rows,
                    0,
                    batch.channel_count(),
                    SelectedArray2DCellsMut::RowChannelBool(&mut self.flags),
                )
                .map_err(storage)?
                .ok_or_else(|| request_error("undefined stored FLAG"))?;
            if self.flags.len() != self.flagged_rows.len() * self.cell {
                return Err(request_error(
                    "stored flags/weights do not have the batch's cell shape",
                ));
            }
        }
        if self.weight_spectrum_in_batch {
            row(main, &self.rows, "WEIGHT", &mut self.weights)?;
            if self.weights.len() != self.rows.len() * self.correlations {
                return Err(request_error(
                    "stored flags/weights do not have the batch's cell shape",
                ));
            }
        } else {
            spectrum(
                main,
                &self.rows,
                "WEIGHT_SPECTRUM",
                batch.channel_count(),
                &mut self.weight_spectrum,
            )?;
        }
        row(main, &self.rows, "SIGMA", &mut self.sigmas)?;
        spectrum(
            main,
            &self.rows,
            "SIGMA_SPECTRUM",
            batch.channel_count(),
            &mut self.sigma_spectrum,
        )?;
        for (values, width) in [
            (&self.sigmas, self.correlations),
            (&self.weight_spectrum, self.cell),
            (&self.sigma_spectrum, self.cell),
        ] {
            if !values.is_empty() && values.len() != self.rows.len() * width {
                return Err(request_error(
                    "stored uncertainty column does not have the batch's cell shape",
                ));
            }
        }
        Ok(())
    }

    /// CASA appends rows in input order. Restore the source ordering within
    /// each integration after gridding, including autocorrelations (#168).
    pub(super) fn source_order(&self, width: usize) -> Option<Vec<usize>> {
        let source = |&sample: &usize| self.samples[sample].map_or(usize::MAX, |i| self.rows[i]);
        if self.rows.is_sorted() {
            return None;
        }
        let mut order: Vec<_> = (0..self.samples.len()).collect();
        for block in order.chunks_mut(width.max(1)) {
            block.sort_unstable_by_key(source);
        }
        Some(order)
    }

    pub(super) fn sample(&self, sample: usize) -> Option<StoredSample<'_>> {
        let row = self.samples[sample]?;
        let scalar = row * self.correlations..(row + 1) * self.correlations;
        let cell = row * self.cell..(row + 1) * self.cell;
        let flag_slot = self.flag_slots[row];
        let flags = (flag_slot != usize::MAX)
            .then(|| &self.flags[flag_slot * self.cell..(flag_slot + 1) * self.cell]);
        Some(StoredSample {
            flags,
            row_flag: self.row_flags[row],
            weights: (!self.weights.is_empty()).then(|| &self.weights[scalar.clone()]),
            sigmas: (!self.sigmas.is_empty()).then(|| &self.sigmas[scalar]),
            weight_spectrum: (!self.weight_spectrum.is_empty())
                .then(|| &self.weight_spectrum[cell.clone()]),
            weight_spectrum_from_batch: self.weight_spectrum_in_batch,
            sigma_spectrum: (!self.sigma_spectrum.is_empty()).then(|| &self.sigma_spectrum[cell]),
        })
    }
}

fn row(
    table: &Table,
    rows: &[usize],
    column: &str,
    values: &mut Vec<f32>,
) -> Result<(), ObservationError> {
    values.clear();
    if !table
        .schema()
        .is_some_and(|schema| schema.contains_column(column))
        || rows.is_empty()
    {
        return Ok(());
    }
    table
        .column_accessor(column)
        .map_err(storage)?
        .fill_array_cells_1d_typed_uncached(rows, SelectedArray1DCellsMut::Float32(values))
        .map_err(storage)?;
    Ok(())
}

fn spectrum(
    table: &Table,
    rows: &[usize],
    column: &str,
    channels: usize,
    values: &mut Vec<f32>,
) -> Result<(), ObservationError> {
    values.clear();
    if !table
        .schema()
        .is_some_and(|schema| schema.contains_column(column))
        || rows.is_empty()
    {
        return Ok(());
    }
    let accessor = table.column_accessor(column).map_err(storage)?;
    let filled = accessor
        .fill_array_cells_2d_channel_range_typed_uncached(
            rows,
            0,
            channels,
            SelectedArray2DCellsMut::RowChannelFloat32(values),
        )
        .map_err(storage)?;
    if filled.is_none() {
        // A declared, wholly undefined spectrum is legal MSv2 metadata;
        // its WEIGHT/SIGMA summary remains authoritative.
        if accessor
            .array_shapes_uncached(rows)
            .map_err(storage)?
            .iter()
            .any(Option::is_some)
        {
            return Err(request_error(
                "mixed defined/undefined uncertainty spectra are outside #939",
            ));
        }
        values.clear();
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::StoredWeights;

    #[test]
    fn restores_autocorrelations_first_without_crossing_integration_boundaries() {
        let rows = StoredWeights {
            rows: vec![4, 6, 5, 0, 1],
            samples: vec![Some(0), Some(1), Some(2), None, Some(3), Some(4)],
            ..Default::default()
        };
        assert_eq!(rows.source_order(3).unwrap(), [0, 2, 1, 4, 5, 3]);
    }
}
