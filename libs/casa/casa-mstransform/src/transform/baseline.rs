// SPDX-License-Identifier: LGPL-3.0-or-later
//! Read original row identities for single-dish baseline fits and application.

use casa_core::{ArrayValue, Complex32};
use casa_tables::{RequiredScalarColumnDestination, RequiredScalarColumnValuesMut, Table};
use ndarray::ArrayD;

use super::{MsTransformError, MsTransformRequest};

/// The original MeasurementSet coordinates of a selected baseline spectrum.
#[derive(Clone, Copy)]
pub struct SpectrumRow {
    /// Physical row index in MAIN.
    pub row: usize,
    /// Selected MAIN row index, or the row within a time-averaged iterator chunk.
    pub selection_row: usize,
    /// Original spectral-window identifier.
    pub window: i32,
    /// Parallel-hand positions after the correlation selector, when requested.
    pub parallel_hands: Option<[usize; 2]>,
    /// Scan number.
    pub scan: i32,
    /// Single-dish antenna identifier.
    pub antenna: i32,
    /// Feed or beam identifier.
    pub feed: i32,
    /// Integration time in MJD seconds.
    pub time: f64,
    /// Nominal integration length in seconds.
    pub interval: f64,
}

/// Weight cells supplied to a selected spectral operation.
pub struct SpectrumWeights<'a> {
    /// Row-level weights for the selected correlations.
    pub scalar: Option<&'a ArrayValue>,
    /// Optional per-channel weights for the selected correlations.
    pub spectrum: Option<&'a ArrayValue>,
}

/// Packed `[row, chan, corr]` visibility buffer passed to
/// [`SpectrumBaseline::process_packed_strip`].
pub enum PackedBaselineData<'a> {
    /// Real-valued spectra (`FLOAT_DATA`).
    Float32(&'a mut [f32]),
    /// Complex-valued spectra (`DATA`, `CORRECTED_DATA`, `MODEL_DATA`).
    Complex32(&'a mut [Complex32]),
}

/// Contiguous strip of packed `[row, chan, corr]` spectra for batch baseline processing.
pub struct PackedBaselineStrip<'a> {
    /// Original MeasurementSet coordinates for each row in the strip.
    pub rows: &'a [SpectrumRow],
    /// Number of correlations (receptors) per row.
    pub correlations: usize,
    /// Number of channels per row.
    pub channels: usize,
    /// Packed visibility cells in `[row, chan, corr]` order, mutated in place.
    pub data: PackedBaselineData<'a>,
    /// Packed `FLAG` cells in `[row, chan, corr]` order, mutated in place.
    pub flags: &'a mut [bool],
    /// Optional `[row, corr]` scalar weights mutated in place when `updates_weight()` is true.
    pub scalar_weights: Option<&'a mut [f32]>,
}

/// Fit or apply a baseline within the selected MeasurementSet stream.
pub trait SpectrumBaseline {
    /// Whether to visit selected rows by observation, array, feed, and description.
    fn atmospheric_order(&self) -> bool {
        false
    }

    /// Whether to fill the output MeasurementSet with processed spectra.
    fn writes_rows(&self) -> bool;

    /// Whether the operation derives scalar weights and leaves spectral weights undefined.
    fn updates_weight(&self) -> bool;

    /// Whether the operation uses the two selected parallel-hand positions.
    fn reads_parallel_hands(&self) -> bool {
        false
    }

    /// Whether to read input channel weights for a spectrum that is not written.
    fn reads_spectral_weights(&self) -> bool {
        false
    }

    /// Whether the task removes its now-undefined spectral weight columns.
    fn omit_spectral_weights(&self) -> bool;

    /// Whether this operation implements [`Self::process_packed_strip`] for the
    /// contiguous packed-strip fast path.
    fn supports_packed_strip(&self) -> bool {
        false
    }

    /// Process a contiguous strip of `[row, chan, corr]` spectra in place.
    ///
    /// Returns `Ok(true)` if the strip was processed, or `Ok(false)` to fall back
    /// to per-row [`Self::process`] calls.
    fn process_packed_strip(&mut self, strip: PackedBaselineStrip<'_>) -> Result<bool, String> {
        let _ = strip;
        Ok(false)
    }

    /// Process one whole selected spectrum, optionally returning new scalar weights.
    fn process(
        &mut self,
        row: &SpectrumRow,
        data: &mut ArrayValue,
        flags: &mut ArrayD<bool>,
        weights: SpectrumWeights<'_>,
    ) -> Result<Option<ArrayValue>, String>;
}

pub(super) fn spectrum_rows(
    table: &Table,
    request: &MsTransformRequest,
    rows: &[usize],
    coordinates: impl Iterator<Item = (i32, Option<[usize; 2]>)>,
) -> Result<Vec<SpectrumRow>, MsTransformError> {
    let mut scan = Vec::with_capacity(rows.len());
    let mut antenna = Vec::with_capacity(rows.len());
    let mut feed = Vec::with_capacity(rows.len());
    let mut times = Vec::with_capacity(rows.len());
    let mut intervals = Vec::with_capacity(rows.len());
    let mut destinations = [
        RequiredScalarColumnDestination::new(
            "SCAN_NUMBER",
            RequiredScalarColumnValuesMut::Int32(&mut scan),
        ),
        RequiredScalarColumnDestination::new(
            "ANTENNA1",
            RequiredScalarColumnValuesMut::Int32(&mut antenna),
        ),
        RequiredScalarColumnDestination::new(
            "FEED1",
            RequiredScalarColumnValuesMut::Int32(&mut feed),
        ),
        RequiredScalarColumnDestination::new(
            "TIME",
            RequiredScalarColumnValuesMut::Float64(&mut times),
        ),
        RequiredScalarColumnDestination::new(
            "INTERVAL",
            RequiredScalarColumnValuesMut::Float64(&mut intervals),
        ),
    ];
    table
        .required_scalar_columns_for_rows_into(rows, &mut destinations)
        .map_err(|source| MsTransformError::MutateMeasurementSet {
            path: request.input_ms.display().to_string(),
            source: Box::new(source),
        })?;
    let strictly_increasing = rows.windows(2).all(|pair| pair[0] < pair[1]);
    let selection_rows = if strictly_increasing {
        Vec::new()
    } else {
        let mut sorted = rows.to_vec();
        sorted.sort_unstable();
        sorted
    };
    rows.iter()
        .zip(coordinates)
        .enumerate()
        .map(|(index, (&row, (window, parallel_hands)))| {
            let selection_row = if strictly_increasing {
                index
            } else {
                selection_rows
                    .binary_search(&row)
                    .expect("selected MAIN row")
            };
            Ok(SpectrumRow {
                row,
                selection_row,
                window,
                parallel_hands,
                scan: scan[index],
                antenna: antenna[index],
                feed: feed[index],
                time: times[index],
                interval: intervals[index],
            })
        })
        .collect()
}
