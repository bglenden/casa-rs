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
    ArrayColumnId, MeasurementSetArrayColumnPlan, MeasurementSetWritePlan, ScalarColumnId,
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

/// One batch's cells as a batch holds them: each data column's values
/// (`None` for the initial model), the flags and the weights.
type Cells<'a, 'b> = (
    &'a [Option<ArrayView3<'b, Complex32>>],
    ArrayView3<'b, bool>,
    ArrayView3<'b, f32>,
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

/// Maximum buffered payload when gathering chunked array pushes.
const MAX_SCRATCH_BYTES: usize = 512 * 1024;

/// Cells copied when a view is not contiguous, reversed, reordered, padded,
/// or initialized from a constant model; and batched small array columns.
#[derive(Default)]
struct Scratch {
    values: Vec<Complex32>,
    flags: Vec<bool>,
    uvw: Vec<f64>,
    weights: Vec<f32>,
    sigmas: Vec<f32>,
    spectrum: Vec<f32>,
    model: Vec<Complex32>,
    samples: Vec<usize>,
    acquired: Vec<bool>,
    reversed: Vec<bool>,
}

impl Scratch {
    fn clear_batch(&mut self) {
        self.uvw.clear();
        self.weights.clear();
        self.sigmas.clear();
        self.samples.clear();
        self.acquired.clear();
        self.reversed.clear();
    }
}

/// The array columns, resolved once.
struct Arrays {
    data: Vec<(ArrayColumnId, &'static str)>,
    flag: ArrayColumnId,
    flag_category: ArrayColumnId,
    uvw: ArrayColumnId,
    weight: ArrayColumnId,
    sigma: ArrayColumnId,
    spectra: Vec<(ArrayColumnId, &'static str)>,
    spectra_names: Vec<&'static str>,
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
    arrays: Arrays,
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
        let arr = |name: &str| writer.session.array_column(name).map_err(storage);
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
        let arrays = Arrays {
            data: data_columns
                .into_iter()
                .map(|name| Ok((arr(name)?, name)))
                .collect::<Result<Vec<_>, ObservationError>>()?,
            flag: arr("FLAG")?,
            flag_category: arr("FLAG_CATEGORY")?,
            uvw: arr("UVW")?,
            weight: arr("WEIGHT")?,
            sigma: arr("SIGMA")?,
            spectra_names: spectra.clone(),
            spectra: spectra
                .into_iter()
                .map(|name| Ok((arr(name)?, name)))
                .collect::<Result<Vec<_>, ObservationError>>()?,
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
            arrays,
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
        mut timing: Option<&mut super::averaged::IntervalReader>,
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
        self.scratch.clear_batch();
        let input_order = stored
            .filter(|_| self.padding == PaddingRows::Omitted)
            .and_then(|rows| rows.source_order(batch.samples_per_time()));
        let mut any_reversed = false;
        let mut any_padded = false;
        let mut any_flag_override = false;
        let inv_sqrt_scale = 1.0 / map.weight_scale.sqrt();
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
                any_reversed = true;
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
            if !acquisition {
                any_padded = true;
            }
            if preserved.and_then(|sample| sample.flags).is_some() {
                any_flag_override = true;
            }
            self.scratch.samples.push(sample);
            self.scratch.acquired.push(acquisition);
            self.scratch.reversed.push(reversed);
            self.scratch.uvw.extend_from_slice(&metres);
            gather_row_uncertainties(
                &mut self.scratch,
                shape[0],
                sample_weights,
                (acquisition, map.weight_scale, inv_sqrt_scale),
                preserved,
                order,
            );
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
                keys.interval.push(match &mut timing {
                    Some(reader) => reader.interval(batch, sample)?,
                    None => batch
                        .interval_s(sample)
                        .ok_or_else(|| missing("intervals"))?,
                });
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
        let count = self.keys.antenna1.len();
        if count > 0 {
            let direct_rows =
                input_order.is_none() && count == batch.samples() && !any_reversed && !any_padded;
            let reverse_order = placement
                .reversed
                .as_ref()
                .map_or(&[][..], |order| &order[..shape[0]]);
            self.push_batch_arrays(
                count,
                shape,
                (&values, flags, weights),
                (direct_rows, any_flag_override, reverse_order),
                (map.weight_scale, inv_sqrt_scale),
                stored,
            )?;
        }
        self.push_keys(placement)
    }

    fn push_batch_arrays(
        &mut self,
        count: usize,
        shape: [usize; 2],
        (values, flags, weights): Cells<'_, '_>,
        (direct_rows, any_flag_override, reverse_order): (bool, bool, &[u8]),
        (scale, inv_sqrt_scale): (f32, f32),
        stored: Option<&super::stored_weights::StoredWeights>,
    ) -> Result<(), ObservationError> {
        let cell_elems = shape[0].saturating_mul(shape[1]).max(1);
        for (&(column, _), values) in self.arrays.data.iter().zip(values) {
            push_data_column(
                &mut self.writer,
                &mut self.scratch,
                column,
                (count, shape, cell_elems),
                *values,
                (direct_rows, reverse_order),
            )?;
        }
        push_flag_column(
            &mut self.writer,
            &mut self.scratch,
            self.arrays.flag,
            (count, shape, cell_elems),
            flags,
            (direct_rows, any_flag_override, reverse_order),
            stored,
        )?;
        self.writer
            .session
            .push_undefined_rows(self.arrays.flag_category, count)
            .map_err(storage)?;
        self.writer
            .session
            .push_f64_rows(self.arrays.uvw, &[3], count, &self.scratch.uvw)
            .map_err(storage)?;
        let correlations = [shape[0]];
        self.writer
            .session
            .push_f32_rows(
                self.arrays.weight,
                &correlations,
                count,
                &self.scratch.weights,
            )
            .map_err(storage)?;
        self.writer
            .session
            .push_f32_rows(
                self.arrays.sigma,
                &correlations,
                count,
                &self.scratch.sigmas,
            )
            .map_err(storage)?;
        for index in 0..self.arrays.spectra.len() {
            let (column, name) = self.arrays.spectra[index];
            push_spectrum_column(
                &mut self.writer,
                &mut self.scratch,
                (column, name),
                (count, shape, cell_elems),
                weights,
                (direct_rows, reverse_order),
                (scale, inv_sqrt_scale),
                stored,
            )?;
        }
        Ok(())
    }

    /// Names of planned uncertainty spectrum columns in writer order.
    pub(super) fn spectra_names(&self) -> &[&'static str] {
        &self.arrays.spectra_names
    }

    pub(super) fn output_data_description(&self, output: usize) -> i32 {
        self.layout.data_description[output]
    }

    pub(super) fn output_intent_state(&self, output: usize) -> Option<i32> {
        self.layout.intent_states[output]
    }

    pub(super) fn output_observation(&self, output: usize) -> i32 {
        self.outputs[output].observation
    }

    pub(super) fn output_feeds(&self, output: usize) -> [i32; 2] {
        self.outputs[output].feeds
    }

    /// Push one pre-read, pre-transformed physical-order batch directly from
    /// an MSv2 source without going through `VisibilityBatch`, `StoredWeights`,
    /// or `Scratch`.
    pub(super) fn push_direct(
        &mut self,
        columns: &[ColumnSource],
        batch: &super::direct_msv2::DirectBatch,
        model_buf: &[Complex32],
    ) -> Result<(), ObservationError> {
        let count = batch.rows.len();
        if count == 0 {
            return Ok(());
        }
        if batch.active_slots <= 1 {
            let slot = &batch.slots[0];
            let shape = slot.compat.shape;
            let cell = shape[0].saturating_mul(shape[1]).max(1);
            for (&(column, _), source) in self.arrays.data.iter().zip(columns) {
                match source {
                    ColumnSource::Group(index) => {
                        self.writer
                            .session
                            .push_complex32_rows(column, &shape, count, &slot.groups[*index])
                            .map_err(storage)?;
                    }
                    ColumnSource::InitialModel => {
                        let chunk_rows = (model_buf.len() / cell).max(1);
                        let mut pushed = 0;
                        while pushed < count {
                            let rows = (count - pushed).min(chunk_rows);
                            self.writer
                                .session
                                .push_complex32_rows(
                                    column,
                                    &shape,
                                    rows,
                                    &model_buf[..rows * cell],
                                )
                                .map_err(storage)?;
                            pushed += rows;
                        }
                    }
                }
            }
            self.writer
                .session
                .push_bool_rows(self.arrays.flag, &shape, count, &slot.flags)
                .map_err(storage)?;
            for (&(column, _), spectrum) in self.arrays.spectra.iter().zip(&slot.spectra) {
                if spectrum.defined {
                    self.writer
                        .session
                        .push_f32_rows(column, &shape, count, &spectrum.values)
                        .map_err(storage)?;
                } else {
                    self.writer
                        .session
                        .push_undefined_rows(column, count)
                        .map_err(storage)?;
                }
            }
        } else {
            self.push_direct_multi_slot_arrays(columns, batch)?;
        }
        self.writer
            .session
            .push_undefined_rows(self.arrays.flag_category, count)
            .map_err(storage)?;
        self.writer
            .session
            .push_f64_rows(self.arrays.uvw, &[3], count, &batch.uvw)
            .map_err(storage)?;
        let correlations = [batch.compat.shape[0]];
        self.writer
            .session
            .push_f32_rows(self.arrays.weight, &correlations, count, &batch.weights)
            .map_err(storage)?;
        self.writer
            .session
            .push_f32_rows(self.arrays.sigma, &correlations, count, &batch.sigmas)
            .map_err(storage)?;
        self.push_direct_scalars(batch)
    }

    fn push_direct_multi_slot_arrays(
        &mut self,
        columns: &[ColumnSource],
        batch: &super::direct_msv2::DirectBatch,
    ) -> Result<(), ObservationError> {
        let mut cursors = [0usize; super::direct_msv2::MAX_MULTI_SHAPE_SLOTS];
        for (&(column, _), source) in self.arrays.data.iter().zip(columns) {
            let ColumnSource::Group(index) = source else {
                unreachable!("multi-slot batches are disabled for InitialModel");
            };
            cursors.fill(0);
            for run in &batch.runs {
                let slot = &batch.slots[run.slot];
                let shape = slot.compat.shape;
                let cell = shape[0].saturating_mul(shape[1]);
                let start = cursors[run.slot] * cell;
                let end = start + run.len * cell;
                self.writer
                    .session
                    .push_complex32_rows(column, &shape, run.len, &slot.groups[*index][start..end])
                    .map_err(storage)?;
                cursors[run.slot] += run.len;
            }
        }
        cursors.fill(0);
        for run in &batch.runs {
            let slot = &batch.slots[run.slot];
            let shape = slot.compat.shape;
            let cell = shape[0].saturating_mul(shape[1]);
            let start = cursors[run.slot] * cell;
            let end = start + run.len * cell;
            self.writer
                .session
                .push_bool_rows(self.arrays.flag, &shape, run.len, &slot.flags[start..end])
                .map_err(storage)?;
            cursors[run.slot] += run.len;
        }
        for (spec_idx, &(column, _)) in self.arrays.spectra.iter().enumerate() {
            cursors.fill(0);
            for run in &batch.runs {
                let slot = &batch.slots[run.slot];
                let spectrum = &slot.spectra[spec_idx];
                if spectrum.defined {
                    let shape = slot.compat.shape;
                    let cell = shape[0].saturating_mul(shape[1]);
                    let start = cursors[run.slot] * cell;
                    let end = start + run.len * cell;
                    self.writer
                        .session
                        .push_f32_rows(column, &shape, run.len, &spectrum.values[start..end])
                        .map_err(storage)?;
                } else {
                    self.writer
                        .session
                        .push_undefined_rows(column, run.len)
                        .map_err(storage)?;
                }
                cursors[run.slot] += run.len;
            }
        }
        Ok(())
    }

    /// The batch's gathered keys, and its input partition's constant ones.
    fn push_keys(&mut self, placement: &Placement) -> Result<(), ObservationError> {
        let count = self.keys.antenna1.len();
        let scalars = &self.scalars;
        for (column, values) in [
            (
                scalars.antenna1,
                StreamedScalarValues::Int32(&self.keys.antenna1),
            ),
            (
                scalars.antenna2,
                StreamedScalarValues::Int32(&self.keys.antenna2),
            ),
            (scalars.field, StreamedScalarValues::Int32(&self.keys.field)),
            (scalars.scan, StreamedScalarValues::Int32(&self.keys.scan)),
            (scalars.time, StreamedScalarValues::Float64(&self.keys.time)),
            (
                scalars.row_flag,
                StreamedScalarValues::Bool(&self.keys.row_flag),
            ),
            (
                scalars.centroid,
                StreamedScalarValues::Float64(&self.keys.centroid),
            ),
            (
                scalars.interval,
                StreamedScalarValues::Float64(&self.keys.interval),
            ),
            (
                scalars.exposure,
                StreamedScalarValues::Float64(&self.keys.exposure),
            ),
        ] {
            self.writer
                .session
                .push_scalar_column(column, values)
                .map_err(storage)?;
        }
        push_constant_and_state_keys(
            &mut self.writer,
            &self.scalars,
            &self.outputs,
            &self.layout,
            placement,
            count,
            &self.keys.state,
        )?;
        self.rows += count;
        Ok(())
    }

    fn push_direct_scalars(
        &mut self,
        batch: &super::direct_msv2::DirectBatch,
    ) -> Result<(), ObservationError> {
        let count = batch.rows.len();
        let scalars = &self.scalars;
        for (column, values) in [
            (
                scalars.antenna1,
                StreamedScalarValues::Int32(&batch.antenna1),
            ),
            (
                scalars.antenna2,
                StreamedScalarValues::Int32(&batch.antenna2),
            ),
            (scalars.field, StreamedScalarValues::Int32(&batch.field)),
            (scalars.scan, StreamedScalarValues::Int32(&batch.scan)),
            (scalars.time, StreamedScalarValues::Float64(&batch.time)),
            (
                scalars.row_flag,
                StreamedScalarValues::Bool(&batch.row_flag),
            ),
            (
                scalars.centroid,
                StreamedScalarValues::Float64(&batch.centroid),
            ),
            (
                scalars.interval,
                StreamedScalarValues::Float64(&batch.interval),
            ),
            (
                scalars.exposure,
                StreamedScalarValues::Float64(&batch.exposure),
            ),
        ] {
            self.writer
                .session
                .push_scalar_column(column, values)
                .map_err(storage)?;
        }
        let [feed1, feed2] = batch.compat.feeds;
        for (column, value) in [
            (scalars.constant[0], ScalarValue::Int32(0)),
            (scalars.constant[2], ScalarValue::Int32(feed1)),
            (scalars.constant[3], ScalarValue::Int32(feed2)),
        ] {
            self.writer
                .session
                .push_repeated_scalar(column, Some(value), count)
                .map_err(storage)?;
        }
        for (column, constant, slice) in [
            (
                scalars.constant[1],
                batch.constant_data_description,
                batch.data_description.as_slice(),
            ),
            (
                scalars.constant[4],
                batch.constant_observation,
                batch.observation.as_slice(),
            ),
            (
                scalars.constant[5],
                batch.constant_processor,
                batch.processor.as_slice(),
            ),
            (scalars.state, batch.constant_state, batch.state.as_slice()),
        ] {
            match constant {
                Some(value) => self.writer.session.push_repeated_scalar(
                    column,
                    Some(ScalarValue::Int32(value)),
                    count,
                ),
                None => self
                    .writer
                    .session
                    .push_scalar_column(column, StreamedScalarValues::Int32(slice)),
            }
            .map_err(storage)?;
        }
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

fn push_constant_and_state_keys(
    writer: &mut Msv2MainWriter,
    scalars: &Scalars,
    outputs: &[Output],
    layout: &Layout,
    placement: &Placement,
    count: usize,
    per_row_states: &[i32],
) -> Result<(), ObservationError> {
    let output = placement.output;
    let [feed1, feed2] = outputs[output].feeds;
    let constants = [
        ScalarValue::Int32(0),
        ScalarValue::Int32(layout.data_description[output]),
        ScalarValue::Int32(feed1),
        ScalarValue::Int32(feed2),
        ScalarValue::Int32(outputs[output].observation),
        ScalarValue::Int32(placement.processor),
    ];
    for (column, value) in scalars.constant.iter().zip(constants) {
        writer
            .session
            .push_repeated_scalar(*column, Some(value), count)
            .map_err(storage)?;
    }
    let state = match placement.state {
        StateIds::One(state) => Some(state),
        StateIds::Intents => Some(layout.intent_states[output].unwrap_or(-1)),
        StateIds::PerRow(_) => None,
    };
    match state {
        Some(state) => writer.session.push_repeated_scalar(
            scalars.state,
            Some(ScalarValue::Int32(state)),
            count,
        ),
        None => writer
            .session
            .push_scalar_column(scalars.state, StreamedScalarValues::Int32(per_row_states)),
    }
    .map_err(storage)
}

/// Gather one row's `WEIGHT` and `SIGMA` into `scratch`, scaling and
/// swapping correlation hands for reversed baselines.
fn gather_row_uncertainties(
    scratch: &mut Scratch,
    correlations: usize,
    weights: ArrayView2<'_, f32>,
    (acquisition, scale, inv_sqrt_scale): (bool, f32, f32),
    preserved: Option<super::stored_weights::StoredSample<'_>>,
    order: &[u8],
) {
    let w_start = scratch.weights.len();
    let s_start = scratch.sigmas.len();
    if let Some(stored) = preserved {
        if let Some(stored_weights) = stored.weights {
            scratch
                .weights
                .extend(stored_weights.iter().map(|weight| *weight * scale));
        } else {
            scratch
                .weights
                .extend(weights.row(0).iter().map(|weight| weight * scale));
        }
        if let Some(sigmas) = stored.sigmas {
            scratch
                .sigmas
                .extend(sigmas.iter().map(|sigma| *sigma * inv_sqrt_scale));
        }
    } else if acquisition {
        scratch
            .weights
            .extend(weights.row(0).iter().map(|weight| weight * scale));
    } else {
        scratch.weights.resize(w_start + correlations, f32::NAN);
    }
    if scratch.sigmas.len() == s_start {
        let w_slice = &scratch.weights[w_start..];
        scratch
            .sigmas
            .extend(w_slice.iter().map(|weight| sigma(*weight)));
    }
    swap_correlation_hands(&mut scratch.weights[w_start..], order);
    swap_correlation_hands(&mut scratch.sigmas[s_start..], order);
}

fn push_data_column(
    writer: &mut Msv2MainWriter,
    scratch: &mut Scratch,
    column: ArrayColumnId,
    (count, shape, cell_elems): (usize, [usize; 2], usize),
    values: Option<ArrayView3<'_, Complex32>>,
    (direct_rows, reverse_order): (bool, &[u8]),
) -> Result<(), ObservationError> {
    if let Some(values) = values
        && direct_rows
        && let Some(slice) = values.as_slice()
    {
        return writer
            .session
            .push_complex32_rows(column, &shape, count, slice)
            .map_err(storage);
    }
    let chunk_rows = (MAX_SCRATCH_BYTES / (cell_elems * size_of::<Complex32>()).max(1)).max(1);
    for start in (0..count).step_by(chunk_rows) {
        let end = (start + chunk_rows).min(count);
        scratch.values.clear();
        scratch.values.reserve((end - start) * cell_elems);
        match values {
            Some(values) => {
                for row in start..end {
                    let sample = scratch.samples[row];
                    let row_view = values.index_axis(Axis(0), sample);
                    if scratch.reversed[row] {
                        for channel in row_view.outer_iter() {
                            scratch.values.extend(
                                reverse_order
                                    .iter()
                                    .map(|&corr| channel[corr as usize].conj()),
                            );
                        }
                    } else if let Some(slice) = row_view.to_slice() {
                        scratch.values.extend_from_slice(slice);
                    } else {
                        scratch.values.extend(row_view.iter().copied());
                    }
                }
            }
            None => {
                for _ in start..end {
                    scratch.values.extend_from_slice(&scratch.model);
                }
            }
        }
        writer
            .session
            .push_complex32_rows(column, &shape, end - start, &scratch.values)
            .map_err(storage)?;
    }
    Ok(())
}

fn push_flag_column(
    writer: &mut Msv2MainWriter,
    scratch: &mut Scratch,
    column: ArrayColumnId,
    (count, shape, cell_elems): (usize, [usize; 2], usize),
    flags: ArrayView3<'_, bool>,
    (direct_rows, any_flag_override, reverse_order): (bool, bool, &[u8]),
    stored: Option<&super::stored_weights::StoredWeights>,
) -> Result<(), ObservationError> {
    if direct_rows
        && !any_flag_override
        && let Some(slice) = flags.as_slice()
    {
        return writer
            .session
            .push_bool_rows(column, &shape, count, slice)
            .map_err(storage);
    }
    let chunk_rows = (MAX_SCRATCH_BYTES / cell_elems.max(1)).max(1);
    for start in (0..count).step_by(chunk_rows) {
        let end = (start + chunk_rows).min(count);
        scratch.flags.clear();
        scratch.flags.reserve((end - start) * cell_elems);
        for row in start..end {
            let row_start = scratch.flags.len();
            if !scratch.acquired[row] {
                scratch.flags.resize(row_start + cell_elems, true);
                continue;
            }
            let sample = scratch.samples[row];
            let override_flags = stored
                .and_then(|rows| rows.sample(sample))
                .and_then(|sample| sample.flags);
            if let Some(override_flags) = override_flags {
                scratch.flags.extend_from_slice(override_flags);
            } else {
                let row_view = flags.index_axis(Axis(0), sample);
                if let Some(slice) = row_view.to_slice() {
                    scratch.flags.extend_from_slice(slice);
                } else {
                    scratch.flags.extend(row_view.iter().copied());
                }
            }
            if scratch.reversed[row] {
                swap_correlation_hands(&mut scratch.flags[row_start..], reverse_order);
            }
        }
        writer
            .session
            .push_bool_rows(column, &shape, end - start, &scratch.flags)
            .map_err(storage)?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn push_spectrum_column(
    writer: &mut Msv2MainWriter,
    scratch: &mut Scratch,
    (column, name): (ArrayColumnId, &'static str),
    (count, shape, cell_elems): (usize, [usize; 2], usize),
    weights: ArrayView3<'_, f32>,
    (direct_rows, reverse_order): (bool, &[u8]),
    (scale, inv_sqrt_scale): (f32, f32),
    stored: Option<&super::stored_weights::StoredWeights>,
) -> Result<(), ObservationError> {
    let Some(stored) = stored else {
        return writer
            .session
            .push_undefined_rows(column, count)
            .map_err(storage);
    };
    let is_weight = name == "WEIGHT_SPECTRUM";
    if is_weight
        && direct_rows
        && scale == 1.0
        && stored.weight_spectrum_in_batch()
        && let Some(slice) = weights.as_slice()
    {
        return writer
            .session
            .push_f32_rows(column, &shape, count, slice)
            .map_err(storage);
    }
    let factor = if is_weight { scale } else { inv_sqrt_scale };
    let chunk_rows = (MAX_SCRATCH_BYTES / (cell_elems * size_of::<f32>()).max(1)).max(1);
    let mut row = 0;
    while row < count {
        let has_value = |r: usize| {
            stored.sample(scratch.samples[r]).is_some_and(|sample| {
                if is_weight {
                    sample.weight_spectrum_from_batch || sample.weight_spectrum.is_some()
                } else {
                    sample.sigma_spectrum.is_some()
                }
            })
        };
        if !has_value(row) {
            let start = row;
            row += 1;
            while row < count && !has_value(row) {
                row += 1;
            }
            writer
                .session
                .push_undefined_rows(column, row - start)
                .map_err(storage)?;
            continue;
        }
        let end = (row + chunk_rows).min(count);
        let mut run_end = row;
        scratch.spectrum.clear();
        while run_end < end && has_value(run_end) {
            let sample_index = scratch.samples[run_end];
            let sample = stored.sample(sample_index).expect("checked stored sample");
            let row_start = scratch.spectrum.len();
            if is_weight && sample.weight_spectrum_from_batch {
                scratch.spectrum.extend(
                    weights
                        .index_axis(Axis(0), sample_index)
                        .iter()
                        .map(|value| *value * factor),
                );
            } else {
                let values = if is_weight {
                    sample.weight_spectrum
                } else {
                    sample.sigma_spectrum
                }
                .expect("checked spectrum values");
                scratch
                    .spectrum
                    .extend(values.iter().map(|value| *value * factor));
            }
            if scratch.reversed[run_end] {
                swap_correlation_hands(&mut scratch.spectrum[row_start..], reverse_order);
            }
            run_end += 1;
        }
        writer
            .session
            .push_f32_rows(column, &shape, run_end - row, &scratch.spectrum)
            .map_err(storage)?;
        row = run_end;
    }
    Ok(())
}

/// Transposition is an involution, so each pair of hands is swapped once.
pub(super) fn swap_correlation_hands<T>(values: &mut [T], order: &[u8]) {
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
