// SPDX-License-Identifier: LGPL-3.0-or-later
//! MAIN's rows of an MSv2 a plan creates: one per sample, padding a flagged
//! row, or one per acquisition with padding omitted, input after input and
//! in batch order. A sample's array cells go to the variable-shape creation
//! writers as they are read; its keys are gathered per batch and pushed to
//! the scalar columns a column at a time. Each input's identities are
//! written as the output's through its [`RowMap`].

use std::collections::BTreeMap;

use casa_core::ScalarValue;
use casa_core::measures::MjdHighPrec;
use casa_observation::{
    AntennaId, Catalogue, Correlation, ObservationError, OrderedBaseline, PartitionId,
    VisibilityBatch,
};
use casa_tables::StreamedScalarValues;
use ndarray::{ArrayView2, ArrayView3, Axis};
use num_complex::Complex32;

use super::msv2_tables::Layout;
use super::{Msv2MainWriter, PaddingRows, msv2_array_columns, msv2_main_plan};
use crate::observation_io::Msv2Observation;
use crate::observation_io::update::{request_error, storage};
use crate::write_session::{
    MeasurementSetArrayColumnPlan, MeasurementSetWritePlan, ScalarColumnId,
    standard_main_scalar_column_plans,
};
use crate::{MeasurementSet, SubtableColumnOverrides, initial_model_visibility};

/// The rows each output partition will hold, from its inputs' grids.
pub(super) struct Occupancy {
    /// Rows of each output partition: its inputs' grid cells, or with
    /// padding omitted their acquisitions (samples that are not padding).
    pub(super) rows: Vec<usize>,
    /// Each output partition's grid interval, a padded row's `INTERVAL`.
    pub(super) intervals: Vec<f64>,
    /// The times the grids span.
    pub(super) spans: Spans,
}

/// The times an observation's grids span, which its subtables' times
/// state.
pub(super) struct Spans {
    /// The first and last time of any grid, MJD seconds.
    pub(super) time_range: [f64; 2],
    /// Each session's grids' span, by session: from the start of the
    /// first integration to the end of the last.
    pub(super) observation_ranges: Vec<[f64; 2]>,
    /// Each catalogue field's first time in any grid, MJD seconds; `None`
    /// for a field no grid names.
    pub(super) field_first: Vec<Option<f64>>,
}

/// Where a data column's values come from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ColumnSource {
    /// The read data group of this index.
    Group(usize),
    /// CASA's initial model (`VisSetUtil::initScrCols`): 1 on the parallel
    /// hands and 0 on the cross hands, as `initial_model_visibility` gives.
    InitialModel,
}

/// The `STATE_ID` an input partition's rows are written with.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum StateIds {
    /// One for every row: a merged state, or -1 for none.
    One(i32),
    /// The output partition's state of intents, written for partitions
    /// that state intents but no state.
    Intents,
    /// Each row's own (an MSv2's rows of one `OBS_MODE` holding several),
    /// as the merged state [`RowMap::states`] gives it, -1 for -1 and a
    /// state beyond the input's `STATE`; the merged states they use.
    PerRow(Vec<i32>),
}

/// Where one input partition's rows go, and what they are written with.
#[derive(Clone, Debug, PartialEq)]
pub(super) struct Placement {
    /// The output partition.
    pub(super) output: usize,
    /// `STATE_ID`.
    pub(super) state: StateIds,
    /// `PROCESSOR_ID`, -1 for none.
    pub(super) processor: i32,
    /// Added to the input's scan numbers.
    pub(super) scan_offset: i32,
    /// The data groups read, the first with every role.
    pub(super) groups: Vec<String>,
    /// Each data column's source, in data-column order.
    pub(super) columns: Vec<ColumnSource>,
    /// Source indices for rows whose remapped antenna order is reversed.
    pub(super) reversed: Option<[u8; Correlation::ALL.len()]>,
}

/// One input's identities in the output, and its weights' scale.
#[derive(Clone, Debug, PartialEq)]
pub(super) struct RowMap {
    /// `ANTENNA` row of each of the input's antennas.
    pub(super) antennas: Vec<i32>,
    /// `FIELD` row of each of the input's fields.
    pub(super) fields: Vec<i32>,
    /// `SCAN_NUMBER` of each of the input's scans, before its partition's
    /// offset.
    pub(super) scans: Vec<i32>,
    /// `STATE` row of each of the input's states.
    pub(super) states: Vec<i32>,
    /// Each of the input's partitions.
    pub(super) partitions: Vec<Placement>,
    /// The factor every acquisition's weights are multiplied by.
    pub(super) weight_scale: f32,
    pub(super) baseline_order: BaselineOrder,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum BaselineOrder {
    /// The first MSv2 retains its stored order, as CASA's copy does.
    Preserve,
    /// CASA orders the antenna IDs of each appended MSv2 row.
    Canonicalize,
    /// Reorientation of MSv4 visibility data remains unsupported.
    RequireAscending,
}

impl RowMap {
    pub(super) fn baseline(&self, source: OrderedBaseline) -> (OrderedBaseline, bool) {
        let antenna = |id: AntennaId| AntennaId(self.antennas[id.0 as usize] as u32);
        let mut first = antenna(source.antenna1);
        let mut second = antenna(source.antenna2);
        let reversed = self.baseline_order == BaselineOrder::Canonicalize && first > second;
        if reversed {
            std::mem::swap(&mut first, &mut second);
        }
        (
            OrderedBaseline {
                antenna1: first,
                antenna2: second,
            },
            reversed,
        )
    }
}

/// Whether a sample's weights (`[channel, correlation]`) are an
/// acquisition's rather than padding's, whose every weight is non-finite.
///
/// # Errors
///
/// An acquisition whose weights vary over channels: an MSv2 `WEIGHT` holds
/// one per correlation, and the conversion writes no `WEIGHT_SPECTRUM`.
pub(super) fn acquired(weights: ArrayView2<'_, f32>) -> Result<bool, ObservationError> {
    let Some(first) = weights.outer_iter().next() else {
        return Ok(false);
    };
    if !crate::observation_io::has_finite_weight(&weights) {
        return Ok(false);
    }
    let varies = weights.outer_iter().skip(1).any(|channel| {
        channel
            .iter()
            .zip(first.iter())
            .any(|(weight, first)| weight.to_bits() != first.to_bits())
    });
    if varies {
        return Err(ObservationError::Unsupported {
            what: "converting weights that vary over channels into an MSv2 (WEIGHT_SPECTRUM)",
        });
    }
    Ok(true)
}

/// CASA's `SIGMA` for a weight, as `mstransform` derives it
/// (`weightToSigma`): `1/√w`, and -1 where `w` is not positive.
pub(super) fn sigma(weight: f32) -> f32 {
    if weight > f32::MIN_POSITIVE {
        1.0 / weight.sqrt()
    } else {
        -1.0
    }
}

/// One sample's cells as a batch holds them: each data column's values
/// (`None` for the initial model), the flags and the weights.
type Cells<'a, 'b> = (
    &'a [Option<ArrayView3<'b, Complex32>>],
    ArrayView3<'b, bool>,
    ArrayView2<'b, f32>,
);

/// The scalar columns, resolved once.
struct Scalars {
    antenna1: ScalarColumnId,
    antenna2: ScalarColumnId,
    field: ScalarColumnId,
    scan: ScalarColumnId,
    time: ScalarColumnId,
    centroid: ScalarColumnId,
    interval: ScalarColumnId,
    exposure: ScalarColumnId,
    row_flag: ScalarColumnId,
    /// Columns constant over an input partition: `ARRAY_ID`,
    /// `DATA_DESC_ID`, `FEED1`, `FEED2`, `FLAG_ROW`, `OBSERVATION_ID`,
    /// `PROCESSOR_ID`.
    constant: [ScalarColumnId; 6],
    /// `STATE_ID`, constant over an input partition unless its rows'
    /// states are written row by row ([`StateIds::PerRow`]).
    state: ScalarColumnId,
}

/// One batch's keys, gathered for the scalar columns.
#[derive(Default)]
struct Keys {
    antenna1: Vec<i32>,
    antenna2: Vec<i32>,
    field: Vec<i32>,
    scan: Vec<i32>,
    /// Gathered only where states are written row by row.
    state: Vec<i32>,
    time: Vec<f64>,
    centroid: Vec<f64>,
    interval: Vec<f64>,
    exposure: Vec<f64>,
    row_flag: Vec<bool>,
}

impl Keys {
    fn clear(&mut self) {
        self.antenna1.clear();
        self.antenna2.clear();
        self.field.clear();
        self.scan.clear();
        self.state.clear();
        self.time.clear();
        self.centroid.clear();
        self.interval.clear();
        self.exposure.clear();
        self.row_flag.clear();
    }
}

/// Each sample's `STATE_ID` in an MSv2 input's batches, read from its
/// MAIN where an input partition's rows are written row by row
/// ([`StateIds::PerRow`]); one input partition's batches in turn.
#[derive(Default)]
pub(super) struct RowStates {
    /// The input partition's times the batches so far hold.
    times: usize,
    rows: Vec<usize>,
    states: Vec<i32>,
}

impl RowStates {
    /// Start an input partition's batches.
    pub(super) fn restart(&mut self) {
        self.times = 0;
    }

    /// Each sample's input `STATE_ID` in `batch`, the next of partition
    /// `id` of `observation`.
    ///
    /// # Errors
    ///
    /// A batch that is not its grid's next times, or a failed read.
    pub(super) fn of(
        &mut self,
        observation: &Msv2Observation,
        id: PartitionId,
        batch: &VisibilityBatch<'_>,
    ) -> Result<&[i32], ObservationError> {
        let times = batch.samples() / batch.samples_per_time().max(1);
        observation.cell_states_into(
            id,
            self.times..self.times + times,
            (&mut self.rows, &mut self.states),
        )?;
        if self.states.len() != batch.samples() {
            return Err(request_error(
                "a batch's samples are not its grid's cells at its times",
            ));
        }
        self.times += times;
        Ok(&self.states)
    }
}

/// Cells copied when a view is not contiguous: an MSv2 source's weights
/// (one per correlation, a zero stride along channels) and any strided
/// payload; and a batch's initial-model cell.
#[derive(Default)]
struct Scratch {
    values: Vec<Complex32>,
    flags: Vec<bool>,
    weights: Vec<f32>,
    sigmas: Vec<f32>,
    spectrum: Vec<f32>,
    model: Vec<Complex32>,
}

/// What every row of an output partition shares.
struct Output {
    observation: i32,
    feeds: [i32; 2],
    /// The grid interval, a padded row's `INTERVAL`.
    interval: f64,
}

/// The creation session of a created MSv2's MAIN.
pub(super) struct MainRows {
    writer: Msv2MainWriter,
    layout: Layout,
    outputs: Vec<Output>,
    padding: PaddingRows,
    data_columns: Vec<&'static str>,
    spectra: Vec<&'static str>,
    scalars: Scalars,
    planned: usize,
    rows: usize,
    keys: Keys,
    scratch: Scratch,
}

impl MainRows {
    /// Resolve MAIN's writers for
    /// the `occupancy` of `catalogue`'s (output) partitions, with
    /// `data_columns` (`DATA`, `CORRECTED_DATA`, `MODEL_DATA`), the
    /// subtables' `layout` and the `padding` policy the occupancy was
    /// counted under.
    pub(super) fn start(
        writer: Msv2MainWriter,
        catalogue: &Catalogue,
        (data_columns, spectra): (Vec<&'static str>, Vec<&'static str>),
        occupancy: &Occupancy,
        layout: Layout,
        padding: PaddingRows,
    ) -> Result<Self, ObservationError> {
        let planned = occupancy.rows.iter().sum();
        let id = |name: &str| writer.session.scalar_column(name).map_err(storage);
        let scalars = Scalars {
            antenna1: id("ANTENNA1")?,
            antenna2: id("ANTENNA2")?,
            field: id("FIELD_ID")?,
            scan: id("SCAN_NUMBER")?,
            time: id("TIME")?,
            centroid: id("TIME_CENTROID")?,
            interval: id("INTERVAL")?,
            exposure: id("EXPOSURE")?,
            row_flag: id("FLAG_ROW")?,
            constant: [
                id("ARRAY_ID")?,
                id("DATA_DESC_ID")?,
                id("FEED1")?,
                id("FEED2")?,
                id("OBSERVATION_ID")?,
                id("PROCESSOR_ID")?,
            ],
            state: id("STATE_ID")?,
        };
        let outputs = catalogue
            .partitions
            .iter()
            .zip(&occupancy.intervals)
            .map(|(entry, interval)| {
                let [feed1, feed2] = entry.feeds.unwrap_or([0, 0]);
                Output {
                    observation: entry.observation.0 as i32,
                    feeds: [feed1 as i32, feed2 as i32],
                    interval: *interval,
                }
            })
            .collect();
        Ok(Self {
            writer,
            layout,
            outputs,
            padding,
            data_columns,
            spectra,
            scalars,
            planned,
            rows: 0,
            keys: Keys::default(),
            scratch: Scratch::default(),
        })
    }

    /// Write a row for every sample of `batches` (every acquisition, with
    /// padding omitted), one batch per group the partition reads, of the
    /// same times, the first with every role; the input's identities
    /// written as `map` gives them, and each sample's input `STATE_ID`
    /// as `states` give them where they are written row by row.
    pub(super) fn push(
        &mut self,
        map: &RowMap,
        batches: &[VisibilityBatch<'_>],
        states: Option<&[i32]>,
        stored: Option<&super::stored_weights::StoredWeights>,
    ) -> Result<(), ObservationError> {
        let batch = &batches[0];
        let missing = |role: &str| request_error(format!("a converted batch carries its {role}"));
        let weights = batch.group.weights.ok_or_else(|| missing("weights"))?;
        let flags = batch.group.flags.ok_or_else(|| missing("flags"))?;
        let uvw = batch.group.uvw.ok_or_else(|| missing("UVW"))?;
        let centroid = batch
            .timing
            .centroid
            .ok_or_else(|| missing("time centroids"))?;
        if batches.iter().any(|each| {
            each.partition != batch.partition
                || each.samples() != batch.samples()
                || each.time.offsets_s() != batch.time.offsets_s()
        }) {
            return Err(request_error(
                "a further group's batch is not the first's partition and times",
            ));
        }
        let placement = &map.partitions[batch.partition.0 as usize];
        if matches!(placement.state, StateIds::PerRow(_)) != states.is_some() {
            return Err(request_error(
                "a batch's row states are given exactly where they are written row by row",
            ));
        }
        let values = placement
            .columns
            .iter()
            .map(|source| match source {
                ColumnSource::Group(index) => batches[*index]
                    .group
                    .values
                    .map(Some)
                    .ok_or_else(|| missing("visibilities")),
                ColumnSource::InitialModel => Ok(None),
            })
            .collect::<Result<Vec<_>, _>>()?;
        let shape = [batch.correlations.len(), batch.channel_count()];
        if placement.columns.contains(&ColumnSource::InitialModel) {
            self.scratch.model.clear();
            for _ in 0..shape[1] {
                self.scratch.model.extend(
                    batch
                        .correlations
                        .iter()
                        .map(|correlation| initial_model_visibility(correlation.casacore_code())),
                );
            }
        }
        let origin = MjdHighPrec::new(0.0, 0.0);
        let interval = self.outputs[placement.output].interval;
        self.keys.clear();
        let input_order = stored
            .filter(|_| self.padding == PaddingRows::Omitted)
            .and_then(|rows| rows.source_order(batch.samples_per_time()));
        for slot in 0..batch.samples() {
            let sample = input_order.as_ref().map_or(slot, |order| order[slot]);
            let coordinate = batch.sample(sample);
            let time = batch
                .time
                .seconds_since(sample / batch.samples_per_time(), origin);
            let preserved = stored.and_then(|stored| stored.sample(sample));
            let sample_weights = weights.index_axis(Axis(0), sample);
            // A real MSv2 row can have NaN weights (for example after
            // flagging). Its stored row, rather than its statistics, proves
            // its existence and carries channel-varying spectra unchanged.
            let acquisition = if stored.is_some() {
                preserved.is_some()
            } else {
                acquired(sample_weights)?
            };
            if !acquisition && self.padding == PaddingRows::Omitted {
                continue;
            }
            self.keys
                .row_flag
                .push(preserved.is_some_and(|sample| sample.row_flag));
            let (baseline, reversed) = map.baseline(coordinate.baseline);
            let (metres, order) = if reversed {
                let order = placement
                    .reversed
                    .as_ref()
                    .expect("planned baseline reversal");
                (
                    uvw.metres_at(sample).map(|value| -value),
                    &order[..shape[0]],
                )
            } else {
                (uvw.metres_at(sample), &[][..])
            };
            self.push_cells(
                (sample, order),
                shape,
                (&values, flags, sample_weights),
                (acquisition, map.weight_scale),
                preserved,
            )?;
            self.writer
                .session
                .push_f64_row("UVW", &[3], &metres)
                .map_err(storage)?;
            let scan = batch.scan(sample).ok_or_else(|| missing("scans"))?;
            let keys = &mut self.keys;
            keys.antenna1.push(baseline.antenna1.0 as i32);
            keys.antenna2.push(baseline.antenna2.0 as i32);
            keys.field.push(map.fields[coordinate.field.0 as usize]);
            keys.scan
                .push(map.scans[scan.0 as usize] + placement.scan_offset);
            if let Some(states) = states {
                let state = usize::try_from(states[sample])
                    .ok()
                    .and_then(|state| map.states.get(state));
                keys.state.push(state.copied().unwrap_or(-1));
            }
            keys.time.push(time);
            if acquisition {
                keys.centroid.push(centroid.seconds_since(sample, origin));
                keys.interval.push(
                    batch
                        .interval_s(sample)
                        .ok_or_else(|| missing("intervals"))?,
                );
                keys.exposure.push(
                    batch
                        .exposure_s(sample)
                        .ok_or_else(|| missing("exposures"))?,
                );
            } else {
                // A padded row's keys stay valid: nothing was integrated,
                // over the grid's interval, centred on its time.
                keys.centroid.push(time);
                keys.interval.push(interval);
                keys.exposure.push(0.0);
            }
        }
        self.push_keys(placement)
    }

    /// One sample's visibility, flag, weight and sigma cells; padding's
    /// flagged throughout with NaN weights, padding's one mark. An
    /// acquisition's weights are multiplied by `scale`; stored sigmas are
    /// divided by its square root, or derived where the input supplies none.
    fn push_cells(
        &mut self,
        (sample, order): (usize, &[u8]),
        shape: [usize; 2],
        (values, flags, weights): Cells<'_, '_>,
        (acquisition, scale): (bool, f32),
        preserved: Option<super::stored_weights::StoredSample<'_>>,
    ) -> Result<(), ObservationError> {
        // A sample's `[channel, correlation]` cells, correlation fastest,
        // are an MSv2 cell of shape `[correlation, channel]` as casacore
        // stores it.
        let scratch = &mut self.scratch;
        for (column, values) in self.data_columns.iter().zip(values) {
            let cell = match values {
                Some(values) if !order.is_empty() => {
                    scratch.values.clear();
                    for channel in values.index_axis(Axis(0), sample).outer_iter() {
                        scratch
                            .values
                            .extend(order.iter().map(|&corr| channel[corr as usize].conj()));
                    }
                    &scratch.values
                }
                Some(values) => contiguous(values.index_axis(Axis(0), sample), &mut scratch.values),
                None => &scratch.model,
            };
            self.writer
                .session
                .push_complex32_row(column, &shape, cell)
                .map_err(storage)?;
        }
        let cell = if acquisition && order.is_empty() {
            match preserved {
                Some(stored) => stored.flags,
                None => contiguous(flags.index_axis(Axis(0), sample), &mut scratch.flags),
            }
        } else {
            scratch.flags.clear();
            if acquisition {
                match preserved {
                    Some(stored) => scratch.flags.extend_from_slice(stored.flags),
                    None => scratch
                        .flags
                        .extend(flags.index_axis(Axis(0), sample).iter().copied()),
                }
                swap_correlation_hands(&mut scratch.flags, order);
            } else {
                scratch.flags.resize(shape[0] * shape[1], true);
            }
            &scratch.flags
        };
        self.writer
            .session
            .push_bool_row("FLAG", &shape, cell)
            .map_err(storage)?;
        self.writer
            .session
            .push_undefined_row("FLAG_CATEGORY")
            .map_err(storage)?;
        self.push_uncertainties(shape, weights, (acquisition, scale), preserved, order)
    }

    fn push_uncertainties(
        &mut self,
        shape: [usize; 2],
        weights: ArrayView2<'_, f32>,
        (acquisition, scale): (bool, f32),
        preserved: Option<super::stored_weights::StoredSample<'_>>,
        order: &[u8],
    ) -> Result<(), ObservationError> {
        let scratch = &mut self.scratch;
        scratch.weights.clear();
        if acquisition {
            scratch
                .weights
                .extend(weights.row(0).iter().map(|weight| weight * scale));
        } else {
            scratch.weights.resize(shape[0], f32::NAN);
        }
        scratch.sigmas.clear();
        if let Some(stored) = preserved {
            scratch.weights.clear();
            scratch
                .weights
                .extend(stored.weights.iter().map(|weight| *weight * scale));
            if let Some(sigmas) = stored.sigmas {
                scratch
                    .sigmas
                    .extend(sigmas.iter().map(|sigma| *sigma / scale.sqrt()));
            }
        }
        if scratch.sigmas.is_empty() {
            scratch
                .sigmas
                .extend(scratch.weights.iter().map(|weight| sigma(*weight)));
        }
        swap_correlation_hands(&mut scratch.weights, order);
        swap_correlation_hands(&mut scratch.sigmas, order);
        let correlations = [shape[0]];
        self.writer
            .session
            .push_f32_row("WEIGHT", &correlations, &scratch.weights)
            .map_err(storage)?;
        self.writer
            .session
            .push_f32_row("SIGMA", &correlations, &scratch.sigmas)
            .map_err(storage)?;
        for column in &self.spectra {
            scratch.spectrum.clear();
            if let Some(stored) = preserved {
                let (values, factor) = if *column == "WEIGHT_SPECTRUM" {
                    (stored.weight_spectrum, scale)
                } else {
                    (stored.sigma_spectrum, 1.0 / scale.sqrt())
                };
                if let Some(values) = values {
                    scratch
                        .spectrum
                        .extend(values.iter().map(|value| *value * factor));
                }
            }
            if scratch.spectrum.is_empty() {
                self.writer
                    .session
                    .push_undefined_row(column)
                    .map_err(storage)?;
            } else {
                swap_correlation_hands(&mut scratch.spectrum, order);
                self.writer
                    .session
                    .push_f32_row(column, &shape, &scratch.spectrum)
                    .map_err(storage)?;
            }
        }
        Ok(())
    }

    /// The batch's gathered keys, and its input partition's constant ones.
    fn push_keys(&mut self, placement: &Placement) -> Result<(), ObservationError> {
        let keys = &self.keys;
        let count = keys.antenna1.len();
        let scalars = &self.scalars;
        for (column, values) in [
            (
                scalars.antenna1,
                StreamedScalarValues::Int32(&keys.antenna1),
            ),
            (
                scalars.antenna2,
                StreamedScalarValues::Int32(&keys.antenna2),
            ),
            (scalars.field, StreamedScalarValues::Int32(&keys.field)),
            (scalars.scan, StreamedScalarValues::Int32(&keys.scan)),
            (scalars.time, StreamedScalarValues::Float64(&keys.time)),
            (scalars.row_flag, StreamedScalarValues::Bool(&keys.row_flag)),
            (
                scalars.centroid,
                StreamedScalarValues::Float64(&keys.centroid),
            ),
            (
                scalars.interval,
                StreamedScalarValues::Float64(&keys.interval),
            ),
            (
                scalars.exposure,
                StreamedScalarValues::Float64(&keys.exposure),
            ),
        ] {
            self.writer
                .session
                .push_scalar_column(column, values)
                .map_err(storage)?;
        }
        let output = placement.output;
        let [feed1, feed2] = self.outputs[output].feeds;
        let constants = [
            ScalarValue::Int32(0),
            ScalarValue::Int32(self.layout.data_description[output]),
            ScalarValue::Int32(feed1),
            ScalarValue::Int32(feed2),
            ScalarValue::Int32(self.outputs[output].observation),
            ScalarValue::Int32(placement.processor),
        ];
        for (column, value) in scalars.constant.iter().zip(constants) {
            self.writer
                .session
                .push_repeated_scalar(*column, Some(value), count)
                .map_err(storage)?;
        }
        let state = match placement.state {
            StateIds::One(state) => Some(state),
            StateIds::Intents => Some(self.layout.intent_states[output].unwrap_or(-1)),
            StateIds::PerRow(_) => None,
        };
        match state {
            Some(state) => self.writer.session.push_repeated_scalar(
                scalars.state,
                Some(ScalarValue::Int32(state)),
                count,
            ),
            None => self
                .writer
                .session
                .push_scalar_column(scalars.state, StreamedScalarValues::Int32(&keys.state)),
        }
        .map_err(storage)?;
        self.rows += count;
        Ok(())
    }

    /// Save `ms` with MAIN's columns installed; the rows written.
    ///
    /// # Errors
    ///
    /// Fewer rows than planned (an input changed between the passes), or
    /// a write failure.
    pub(super) fn finish(
        self,
        ms: &mut MeasurementSet,
        generated: &SubtableColumnOverrides,
    ) -> Result<usize, ObservationError> {
        if self.rows != self.planned {
            return Err(request_error(format!(
                "{} rows written of the {} the occupancy pass counted",
                self.rows, self.planned
            )));
        }
        self.writer.finish_with_subtables(ms, generated)?;
        Ok(self.rows)
    }
}

/// Transposition is an involution, so each pair of hands is swapped once.
fn swap_correlation_hands<T>(values: &mut [T], order: &[u8]) {
    if order.is_empty() {
        return;
    }
    for channel in values.chunks_exact_mut(order.len()) {
        for (target, &source) in order.iter().enumerate() {
            if target < source as usize {
                channel.swap(target, source as usize);
            }
        }
    }
}

/// `view`'s elements in order: the view itself when contiguous, else a
/// copy in `scratch`.
fn contiguous<'a, T: Copy>(view: ArrayView2<'a, T>, scratch: &'a mut Vec<T>) -> &'a [T] {
    match view.to_slice() {
        Some(slice) => slice,
        None => {
            scratch.clear();
            scratch.extend(view.iter().copied());
            scratch
        }
    }
}

/// MAIN's variable-shape creation plan for the `occupancy` of
/// `catalogue`'s partitions with `data_columns`, each array column's writer
/// given `column_bytes` ([`array_columns`]).
pub(super) fn write_plan(
    columns: Vec<MeasurementSetArrayColumnPlan>,
    occupancy: &Occupancy,
    column_bytes: usize,
) -> Result<MeasurementSetWritePlan, ObservationError> {
    let scalars = standard_main_scalar_column_plans();
    let resources = MeasurementSetWritePlan::variable_array_creation_resources(
        columns.len(),
        scalars.len(),
        column_bytes,
    )
    .ok_or_else(|| request_error("the MAIN writers' memory overflows"))?;
    msv2_main_plan(occupancy.rows.iter().sum(), columns, resources)
}

/// What one batch's rows hold in [`MainRows`] beside the writers: the keys
/// of `samples` samples with the reading of their states ([`RowStates`]),
/// and a cell of `cell` elements of each kind.
pub(super) fn held_bytes(samples: usize, cell: usize) -> usize {
    let keys = 5 * size_of::<i32>() + 4 * size_of::<f64>() + size_of::<bool>();
    let states = size_of::<usize>() + size_of::<i32>();
    let scratch = 2 * size_of::<Complex32>() + size_of::<bool>() + 4 * size_of::<f32>();
    // Original row indices, sample mappings, input order, flags, row weights,
    // sigma and both spectra; the maximum cell also bounds correlation rows.
    let stored = samples * (4 * size_of::<usize>() + size_of::<bool>() + 34 * cell);
    samples * (keys + states) + cell * scratch + stored
}

/// MAIN's array columns for the `occupancy` of `catalogue`'s partitions
/// with `data_columns`: one hypercube per visibility shape and per
/// correlation count, sized by the rows each holds.
pub(super) fn array_columns(
    catalogue: &Catalogue,
    data_columns: &[&'static str],
    occupancy: &Occupancy,
) -> Result<Vec<MeasurementSetArrayColumnPlan>, ObservationError> {
    let telescope = catalogue
        .observations
        .first()
        .map_or("", |observation| observation.telescope.as_str());
    let mut by_shape = BTreeMap::<(usize, usize), usize>::new();
    for (entry, rows) in catalogue.partitions.iter().zip(&occupancy.rows) {
        *by_shape
            .entry((entry.correlations.len(), entry.frequencies_hz.len()))
            .or_default() += rows;
    }
    msv2_array_columns(&by_shape, data_columns, telescope, 1)
}

#[cfg(test)]
mod tests {
    use ndarray::array;

    use super::{acquired, sigma};

    #[test]
    fn padding_is_a_sample_of_non_finite_weights_only() {
        assert!(!acquired(array![[f32::NAN, f32::NAN], [f32::NAN, f32::INFINITY]].view()).unwrap());
        assert!(acquired(array![[1.0, f32::NAN], [1.0, f32::NAN]].view()).unwrap());
        assert!(acquired(array![[0.0, 0.0], [0.0, 0.0]].view()).unwrap());
        assert!(
            acquired(array![[1.0, 2.0], [1.0, 3.0]].view()).is_err(),
            "weights varying over channels are refused"
        );
    }

    #[test]
    fn sigma_is_casas_inverse_of_the_weight() {
        assert_eq!(sigma(4.0), 0.5);
        assert_eq!(sigma(0.0), -1.0);
        assert_eq!(sigma(-1.0), -1.0);
        assert_eq!(sigma(f32::NAN), -1.0);
    }
}
