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

fn same_weight(a: f32, b: f32) -> bool {
    (a.is_nan() && b.is_nan()) || (a == 0.0 && b == 0.0) || a.to_bits() == b.to_bits()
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
            .any(|(&weight, &first)| !same_weight(weight, first))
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
    /// `DATA_DESC_ID`, `FEED1`, `FEED2`, `OBSERVATION_ID`, `PROCESSOR_ID`.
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
        let end = self
            .times
            .checked_add(batch.times())
            .ok_or_else(|| request_error("batch time index overflows"))?;
        observation.cell_states_into(id, self.times..end, (&mut self.rows, &mut self.states))?;
        ensure(
            self.states.len() == batch.samples(),
            "a batch's samples are not its grid's cells at its times",
        )?;
        self.times = end;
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
        let n = catalogue.partitions.len();
        ensure(
            occupancy.rows.len() == n
                && occupancy.intervals.len() == n
                && layout.data_description.len() == n
                && layout.intent_states.len() == n,
            "MAIN occupancy or layout disagrees with partition count",
        )?;
        let planned = checked_row_sum(&occupancy.rows)?;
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
        let resolve = |names: Vec<&'static str>| {
            names
                .into_iter()
                .map(|name| Ok((arr(name)?, name)))
                .collect::<Result<Vec<_>, ObservationError>>()
        };
        let arrays = Arrays {
            data: resolve(data_columns)?,
            flag: arr("FLAG")?,
            flag_category: arr("FLAG_CATEGORY")?,
            uvw: arr("UVW")?,
            weight: arr("WEIGHT")?,
            sigma: arr("SIGMA")?,
            spectra_names: spectra.clone(),
            spectra: resolve(spectra)?,
        };
        let to_i32 = |v: u32, what| i32::try_from(v).map_err(|_| request_error(what));
        let outputs = catalogue
            .partitions
            .iter()
            .zip(&occupancy.intervals)
            .map(|(entry, &interval)| {
                let [f1, f2] = entry.feeds.unwrap_or([0, 0]);
                Ok(Output {
                    observation: to_i32(entry.observation.0, "OBSERVATION_ID overflows i32")?,
                    feeds: [
                        to_i32(f1, "FEED1 overflows i32")?,
                        to_i32(f2, "FEED2 overflows i32")?,
                    ],
                    interval,
                })
            })
            .collect::<Result<Vec<_>, ObservationError>>()?;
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

    fn validate_push<'a, 'b>(
        &self,
        map: &'a RowMap,
        batches: &'a [VisibilityBatch<'b>],
        states: Option<&[i32]>,
    ) -> Result<PushPlan<'a, 'b>, ObservationError> {
        let batch = batches
            .first()
            .ok_or_else(|| request_error("converted batch list is empty"))?;
        ensure(
            map.weight_scale.is_finite() && map.weight_scale > 0.0,
            "weight scale must be finite and positive",
        )?;
        let missing = |role: &str| request_error(format!("a converted batch carries its {role}"));
        let weights = batch.group.weights.ok_or_else(|| missing("weights"))?;
        let flags = batch.group.flags.ok_or_else(|| missing("flags"))?;
        let uvw = batch.group.uvw.ok_or_else(|| missing("UVW"))?;
        let centroid = batch
            .timing
            .centroid
            .ok_or_else(|| missing("time centroids"))?;
        ensure(
            batches.iter().all(|b| {
                b.partition == batch.partition
                    && b.samples() == batch.samples()
                    && b.channel_count() == batch.channel_count()
                    && b.first_channel == batch.first_channel
                    && b.correlations == batch.correlations
                    && b.time.origin() == batch.time.origin()
                    && b.time.offsets_s() == batch.time.offsets_s()
            }),
            "a further group's batch is not the first's partition and times",
        )?;
        let placement = map
            .partitions
            .get(batch.partition.0 as usize)
            .ok_or_else(|| request_error("row map lacks partition placement"))?;
        let interval = self
            .outputs
            .get(placement.output)
            .ok_or_else(|| request_error("placement output out of range"))?
            .interval;
        ensure(
            placement.columns.len() == self.arrays.data.len()
                && matches!(placement.state, StateIds::PerRow(_)) == states.is_some()
                && states.is_none_or(|rows| rows.len() == batch.samples()),
            "batch columns or row states disagree with planned MAIN layout",
        )?;
        let expected = batch.shape();
        ensure(
            flags.shape() == expected
                && weights.shape() == expected
                && uvw.metres().nrows() == batch.samples()
                && centroid.len() == batch.samples()
                && batch.field.len() == batch.times()
                && (batch.samples() == 0 || batch.samples_per_time() > 0),
            "batch payload dimensions disagree with batch shape",
        )?;
        let values = placement
            .columns
            .iter()
            .map(|source| match source {
                ColumnSource::Group(index) => {
                    let view = batches
                        .get(*index)
                        .ok_or_else(|| request_error("data column references missing batch"))?
                        .group
                        .values
                        .ok_or_else(|| missing("visibilities"))?;
                    ensure(view.shape() == expected, "visibility dimensions disagree")?;
                    Ok(Some(view))
                }
                ColumnSource::InitialModel => Ok(None),
            })
            .collect::<Result<Vec<_>, _>>()?;
        let shape = [batch.correlations.len(), batch.channel_count()];
        let cell = shape[0]
            .checked_mul(shape[1])
            .ok_or_else(|| request_error("visibility cell size overflows"))?;
        let rev = placement
            .reversed
            .as_ref()
            .map(|order| validate_reverse_order(order, shape[0]))
            .transpose()?
            .unwrap_or(&[]);
        Ok(PushPlan {
            placement,
            interval,
            values,
            shape,
            cell,
            rev,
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
        let plan = self.validate_push(map, batches, states)?;
        let (batch, placement) = (&batches[0], plan.placement);
        let weights = batch.group.weights.expect("validated weights");
        let flags = batch.group.flags.expect("validated flags");
        let uvw = batch.group.uvw.expect("validated UVW");
        let centroid = batch.timing.centroid.expect("validated centroids");
        let missing = |role: &str| request_error(format!("a converted batch carries its {role}"));
        if placement.columns.contains(&ColumnSource::InitialModel) {
            self.scratch.model.clear();
            self.scratch.model.reserve(plan.cell);
            for _ in 0..plan.shape[1] {
                self.scratch.model.extend(
                    batch
                        .correlations
                        .iter()
                        .map(|c| initial_model_visibility(c.casacore_code())),
                );
            }
        }
        let origin = MjdHighPrec::new(0.0, 0.0);
        self.keys.clear();
        self.scratch.clear_batch();
        let per_time = batch.samples_per_time();
        let input_order = stored
            .filter(|_| self.padding == PaddingRows::Omitted)
            .and_then(|rows| rows.source_order(per_time));
        ensure(
            input_order
                .as_ref()
                .is_none_or(|o| o.len() == batch.samples()),
            "stored source ordering disagrees with batch sample count",
        )?;
        let (mut any_reversed, mut any_padded, mut any_flag_override) = (false, false, false);
        let inv_sqrt_scale = 1.0 / map.weight_scale.sqrt();
        for slot in 0..batch.samples() {
            let sample = input_order.as_ref().map_or(slot, |order| order[slot]);
            let coordinate = batch.sample(sample);
            let time = batch.time.seconds_since(sample / per_time, origin);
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
                ensure(placement.reversed.is_some(), "missing reversal swap plan")?;
                (uvw.metres_at(sample).map(|value| -value), plan.rev)
            } else {
                (uvw.metres_at(sample), &[][..])
            };
            any_padded |= !acquisition;
            any_flag_override |= preserved.and_then(|sample| sample.flags).is_some();
            self.scratch.samples.push(sample);
            self.scratch.acquired.push(acquisition);
            self.scratch.reversed.push(reversed);
            self.scratch.uvw.extend_from_slice(&metres);
            gather_row_uncertainties(
                &mut self.scratch,
                plan.shape[0],
                sample_weights,
                (acquisition, map.weight_scale, inv_sqrt_scale),
                preserved,
                order,
            )?;
            let scan = batch.scan(sample).ok_or_else(|| missing("scans"))?;
            let to_i32 = |v: u32, what| i32::try_from(v).map_err(|_| request_error(what));
            let ant1 = to_i32(baseline.antenna1.0, "ANTENNA1 overflows i32")?;
            let ant2 = to_i32(baseline.antenna2.0, "ANTENNA2 overflows i32")?;
            let field = *map
                .fields
                .get(coordinate.field.0 as usize)
                .ok_or_else(|| request_error("row map lacks field index"))?;
            let scan_num = map
                .scans
                .get(scan.0 as usize)
                .and_then(|base| base.checked_add(placement.scan_offset))
                .ok_or_else(|| request_error("scan index out of range or overflows i32"))?;
            let keys = &mut self.keys;
            keys.antenna1.push(ant1);
            keys.antenna2.push(ant2);
            keys.field.push(field);
            keys.scan.push(scan_num);
            if let Some(states) = states {
                let st = usize::try_from(states[sample])
                    .ok()
                    .and_then(|s| map.states.get(s));
                keys.state.push(st.copied().unwrap_or(-1));
            }
            keys.time.push(time);
            if acquisition {
                let iv = match &mut timing {
                    Some(reader) => reader.interval(batch, sample)?,
                    None => batch
                        .interval_s(sample)
                        .ok_or_else(|| missing("intervals"))?,
                };
                let exp = batch
                    .exposure_s(sample)
                    .ok_or_else(|| missing("exposures"))?;
                keys.centroid.push(centroid.seconds_since(sample, origin));
                keys.interval.push(iv);
                keys.exposure.push(exp);
            } else {
                // A padded row's keys stay valid: nothing was integrated,
                // over the grid's interval, centred on its time.
                keys.centroid.push(time);
                keys.interval.push(plan.interval);
                keys.exposure.push(0.0);
            }
        }
        let count = self.keys.antenna1.len();
        if count == 0 {
            return Ok(());
        }
        let spec = BatchSpec {
            count,
            shape: plan.shape,
            cell: plan.cell,
            direct: input_order.is_none()
                && count == batch.samples()
                && !any_reversed
                && !any_padded,
            rev: plan.rev,
        };
        let (w, sc) = (&mut self.writer, &mut self.scratch);
        for (&(col, _), vals) in self.arrays.data.iter().zip(&plan.values) {
            push_data_column(w, sc, col, spec, *vals)?;
        }
        push_flag_column(
            w,
            sc,
            self.arrays.flag,
            spec,
            (flags, any_flag_override, stored),
        )?;
        push_common_arrays(
            w,
            &self.arrays,
            count,
            plan.shape[0],
            (&sc.uvw, &sc.weights, &sc.sigmas),
        )?;
        for &(col, name) in &self.arrays.spectra {
            push_spectrum_column(
                w,
                sc,
                (col, name),
                spec,
                (weights, map.weight_scale, inv_sqrt_scale, stored),
            )?;
        }
        self.push_keys(placement)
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
        self.validate_direct_batch(columns, batch, model_buf)?;
        if batch.active_slots == 1 {
            let slot = &batch.slots[0];
            let shape = slot.compat.shape;
            let cell = shape[0] * shape[1];
            let session = &mut self.writer.session;
            for (&(col, _), source) in self.arrays.data.iter().zip(columns) {
                match source {
                    ColumnSource::Group(i) => session
                        .push_complex32_rows(col, &shape, count, &slot.groups[*i])
                        .map_err(storage)?,
                    ColumnSource::InitialModel if cell == 0 => session
                        .push_complex32_rows(col, &shape, count, &[])
                        .map_err(storage)?,
                    ColumnSource::InitialModel => {
                        let chunk = model_buf.len() / cell;
                        for start in (0..count).step_by(chunk) {
                            let rows = (count - start).min(chunk);
                            session
                                .push_complex32_rows(col, &shape, rows, &model_buf[..rows * cell])
                                .map_err(storage)?;
                        }
                    }
                }
            }
            session
                .push_bool_rows(self.arrays.flag, &shape, count, &slot.flags)
                .map_err(storage)?;
            for (&(col, _), spec) in self.arrays.spectra.iter().zip(&slot.spectra) {
                if spec.defined {
                    session
                        .push_f32_rows(col, &shape, count, &spec.values)
                        .map_err(storage)?;
                } else {
                    session.push_undefined_rows(col, count).map_err(storage)?;
                }
            }
        } else {
            self.push_direct_multi_slot_arrays(columns, batch)?;
        }
        push_common_arrays(
            &mut self.writer,
            &self.arrays,
            count,
            batch.compat.shape[0],
            (&batch.uvw, &batch.weights, &batch.sigmas),
        )?;
        self.push_direct_scalars(batch)
    }

    fn validate_direct_batch(
        &self,
        columns: &[ColumnSource],
        batch: &super::direct_msv2::DirectBatch,
        model_buf: &[Complex32],
    ) -> Result<(), ObservationError> {
        let count = batch.rows.len();
        ensure(
            columns.len() == self.arrays.data.len()
                && batch.active_slots > 0
                && batch.active_slots <= batch.slots.len()
                && batch.active_slots <= super::direct_msv2::MAX_MULTI_SHAPE_SLOTS,
            "direct batch columns or active_slots invalid",
        )?;
        let wlen = count.checked_mul(batch.compat.shape[0]);
        let scalar_ok = [
            batch.antenna1.len(),
            batch.antenna2.len(),
            batch.field.len(),
            batch.scan.len(),
            batch.time.len(),
            batch.centroid.len(),
            batch.interval.len(),
            batch.exposure.len(),
            batch.row_flag.len(),
        ]
        .into_iter()
        .all(|n| n == count)
            && [
                (
                    batch.constant_data_description,
                    batch.data_description.len(),
                ),
                (batch.constant_observation, batch.observation.len()),
                (batch.constant_processor, batch.processor.len()),
                (batch.constant_state, batch.state.len()),
            ]
            .into_iter()
            .all(|(c, n)| c.is_some() || n == count);
        ensure(
            scalar_ok
                && Some(batch.uvw.len()) == count.checked_mul(3)
                && Some(batch.weights.len()) == wlen
                && Some(batch.sigmas.len()) == wlen,
            "direct batch scalar or uncertainty lengths disagree with row count",
        )?;
        let mut slot_rows = [0usize; super::direct_msv2::MAX_MULTI_SHAPE_SLOTS];
        if batch.active_slots == 1 {
            slot_rows[0] = count;
        } else {
            ensure(
                !columns.contains(&ColumnSource::InitialModel),
                "multi-slot direct batches do not support InitialModel",
            )?;
            let mut total = 0usize;
            for run in &batch.runs {
                ensure(
                    run.slot < batch.active_slots,
                    "direct run slot out of bounds",
                )?;
                slot_rows[run.slot] = slot_rows[run.slot]
                    .checked_add(run.len)
                    .ok_or_else(|| request_error("direct slot row count overflows"))?;
                total = total
                    .checked_add(run.len)
                    .ok_or_else(|| request_error("direct run row count overflows"))?;
            }
            ensure(total == count, "direct runs total disagrees with row count")?;
        }
        for (idx, slot) in batch.slots[..batch.active_slots].iter().enumerate() {
            let cell = slot.compat.shape[0]
                .checked_mul(slot.compat.shape[1])
                .ok_or_else(|| request_error("direct batch cell size overflows"))?;
            let expected = slot_rows[idx]
                .checked_mul(cell)
                .ok_or_else(|| request_error("direct batch payload size overflows"))?;
            ensure(
                slot.flags.len() == expected
                    && slot.spectra.len() == self.arrays.spectra.len()
                    && slot
                        .spectra
                        .iter()
                        .all(|s| !s.defined || s.values.len() == expected),
                "direct batch slot flags or spectra disagree with planned layout",
            )?;
            for source in columns {
                match source {
                    ColumnSource::Group(i) => ensure(
                        slot.groups.get(*i).is_some_and(|g| g.len() == expected),
                        "direct batch group payload missing or wrong length",
                    )?,
                    ColumnSource::InitialModel => ensure(
                        cell == 0 || model_buf.len() >= cell,
                        "direct batch InitialModel buffer shorter than one cell",
                    )?,
                }
            }
        }
        Ok(())
    }

    fn push_direct_multi_slot_arrays(
        &mut self,
        columns: &[ColumnSource],
        batch: &super::direct_msv2::DirectBatch,
    ) -> Result<(), ObservationError> {
        let session = &mut self.writer.session;
        for (&(col, _), source) in self.arrays.data.iter().zip(columns) {
            if let ColumnSource::Group(index) = source {
                visit_direct_runs(batch, |slot, shape, len, range| {
                    session
                        .push_complex32_rows(col, &shape, len, &slot.groups[*index][range])
                        .map_err(storage)
                })?;
            }
        }
        visit_direct_runs(batch, |slot, shape, len, range| {
            session
                .push_bool_rows(self.arrays.flag, &shape, len, &slot.flags[range])
                .map_err(storage)
        })?;
        for (spec_idx, &(col, _)) in self.arrays.spectra.iter().enumerate() {
            visit_direct_runs(batch, |slot, shape, len, range| {
                let spec = &slot.spectra[spec_idx];
                if spec.defined {
                    session.push_f32_rows(col, &shape, len, &spec.values[range])
                } else {
                    session.push_undefined_rows(col, len)
                }
                .map_err(storage)
            })?;
        }
        Ok(())
    }

    /// The batch's gathered keys, and its input partition's constant ones.
    fn push_keys(&mut self, placement: &Placement) -> Result<(), ObservationError> {
        let out = placement.output;
        let [f1, f2] = self.outputs[out].feeds;
        let state = match placement.state {
            StateIds::One(state) => Some(state),
            StateIds::Intents => Some(self.layout.intent_states[out].unwrap_or(-1)),
            StateIds::PerRow(_) => None,
        };
        let k = &self.keys;
        push_scalars(
            &mut self.writer,
            &self.scalars,
            &mut self.rows,
            [&k.antenna1, &k.antenna2, &k.field, &k.scan],
            [&k.time, &k.centroid, &k.interval, &k.exposure],
            &k.row_flag,
            [
                (Some(0), &[][..]),
                (Some(self.layout.data_description[out]), &[][..]),
                (Some(f1), &[][..]),
                (Some(f2), &[][..]),
                (Some(self.outputs[out].observation), &[][..]),
                (Some(placement.processor), &[][..]),
                (state, &k.state),
            ],
        )
    }

    fn push_direct_scalars(
        &mut self,
        batch: &super::direct_msv2::DirectBatch,
    ) -> Result<(), ObservationError> {
        let [f1, f2] = batch.compat.feeds;
        push_scalars(
            &mut self.writer,
            &self.scalars,
            &mut self.rows,
            [&batch.antenna1, &batch.antenna2, &batch.field, &batch.scan],
            [
                &batch.time,
                &batch.centroid,
                &batch.interval,
                &batch.exposure,
            ],
            &batch.row_flag,
            [
                (Some(0), &[][..]),
                (batch.constant_data_description, &batch.data_description),
                (Some(f1), &[][..]),
                (Some(f2), &[][..]),
                (batch.constant_observation, &batch.observation),
                (batch.constant_processor, &batch.processor),
                (batch.constant_state, &batch.state),
            ],
        )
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

struct PushPlan<'a, 'b> {
    placement: &'a Placement,
    interval: f64,
    values: Vec<Option<ArrayView3<'b, Complex32>>>,
    shape: [usize; 2],
    cell: usize,
    rev: &'a [u8],
}

#[derive(Clone, Copy)]
struct BatchSpec<'a> {
    count: usize,
    shape: [usize; 2],
    cell: usize,
    direct: bool,
    rev: &'a [u8],
}

fn ensure(cond: bool, message: &str) -> Result<(), ObservationError> {
    if cond {
        Ok(())
    } else {
        Err(request_error(message))
    }
}

fn push_scalars(
    writer: &mut Msv2MainWriter,
    s: &Scalars,
    total_rows: &mut usize,
    [a1, a2, field, scan]: [&[i32]; 4],
    [time, centroid, interval, exposure]: [&[f64]; 4],
    row_flag: &[bool],
    opts: [(Option<i32>, &[i32]); 7],
) -> Result<(), ObservationError> {
    let count = a1.len();
    let session = &mut writer.session;
    for (col, vals) in [
        (s.antenna1, StreamedScalarValues::Int32(a1)),
        (s.antenna2, StreamedScalarValues::Int32(a2)),
        (s.field, StreamedScalarValues::Int32(field)),
        (s.scan, StreamedScalarValues::Int32(scan)),
        (s.time, StreamedScalarValues::Float64(time)),
        (s.row_flag, StreamedScalarValues::Bool(row_flag)),
        (s.centroid, StreamedScalarValues::Float64(centroid)),
        (s.interval, StreamedScalarValues::Float64(interval)),
        (s.exposure, StreamedScalarValues::Float64(exposure)),
    ] {
        session.push_scalar_column(col, vals).map_err(storage)?;
    }
    for (col, (constant, slice)) in s.constant.into_iter().chain([s.state]).zip(opts) {
        match constant {
            Some(v) => session.push_repeated_scalar(col, Some(ScalarValue::Int32(v)), count),
            None => session.push_scalar_column(col, StreamedScalarValues::Int32(slice)),
        }
        .map_err(storage)?;
    }
    *total_rows = total_rows
        .checked_add(count)
        .ok_or_else(|| request_error("MAIN row count overflows"))?;
    Ok(())
}

fn push_common_arrays(
    writer: &mut Msv2MainWriter,
    arrays: &Arrays,
    count: usize,
    ncorr: usize,
    (uvw, weights, sigmas): (&[f64], &[f32], &[f32]),
) -> Result<(), ObservationError> {
    let s = &mut writer.session;
    s.push_undefined_rows(arrays.flag_category, count)
        .map_err(storage)?;
    s.push_f64_rows(arrays.uvw, &[3], count, uvw)
        .map_err(storage)?;
    s.push_f32_rows(arrays.weight, &[ncorr], count, weights)
        .map_err(storage)?;
    s.push_f32_rows(arrays.sigma, &[ncorr], count, sigmas)
        .map_err(storage)
}

fn visit_direct_runs(
    batch: &super::direct_msv2::DirectBatch,
    mut visit: impl FnMut(
        &super::direct_msv2::ShapeSlot,
        [usize; 2],
        usize,
        std::ops::Range<usize>,
    ) -> Result<(), ObservationError>,
) -> Result<(), ObservationError> {
    let mut cursors = [0usize; super::direct_msv2::MAX_MULTI_SHAPE_SLOTS];
    for run in &batch.runs {
        let slot = &batch.slots[run.slot];
        let shape = slot.compat.shape;
        let cell = shape[0] * shape[1];
        let start = cursors[run.slot] * cell;
        cursors[run.slot] += run.len;
        visit(slot, shape, run.len, start..cursors[run.slot] * cell)?;
    }
    Ok(())
}

fn checked_row_sum(rows: &[usize]) -> Result<usize, ObservationError> {
    rows.iter()
        .try_fold(0usize, |acc, &count| acc.checked_add(count))
        .ok_or_else(|| request_error("MAIN planned row count overflows"))
}

fn validate_reverse_order(order: &[u8], ncorr: usize) -> Result<&[u8], ObservationError> {
    let slice = order
        .get(..ncorr)
        .ok_or_else(|| request_error("correlation reversal order shorter than correlations"))?;
    ensure(
        slice.iter().enumerate().all(|(target, &source)| {
            let source = source as usize;
            source < ncorr && slice[source] as usize == target
        }),
        "correlation reversal order is not a valid involution",
    )?;
    Ok(slice)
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
) -> Result<(), ObservationError> {
    let (w_start, s_start) = (scratch.weights.len(), scratch.sigmas.len());
    let from_batch = |dst: &mut Vec<f32>| -> Result<(), ObservationError> {
        let first = weights
            .outer_iter()
            .next()
            .ok_or_else(|| request_error("batch weights have no channels"))?;
        dst.extend(first.iter().map(|w| w * scale));
        Ok(())
    };
    if let Some(stored) = preserved {
        if let Some(sw) = stored.weights {
            ensure(sw.len() == correlations, "stored WEIGHT length mismatch")?;
            scratch.weights.extend(sw.iter().map(|w| *w * scale));
        } else {
            from_batch(&mut scratch.weights)?;
        }
        if let Some(sigmas) = stored.sigmas {
            ensure(sigmas.len() == correlations, "stored SIGMA length mismatch")?;
            scratch
                .sigmas
                .extend(sigmas.iter().map(|s| *s * inv_sqrt_scale));
        }
    } else if acquisition {
        from_batch(&mut scratch.weights)?;
    } else {
        scratch.weights.resize(w_start + correlations, f32::NAN);
    }
    if scratch.sigmas.len() == s_start {
        scratch
            .sigmas
            .extend(scratch.weights[w_start..].iter().map(|w| sigma(*w)));
    }
    swap_correlation_hands(&mut scratch.weights[w_start..], order);
    swap_correlation_hands(&mut scratch.sigmas[s_start..], order);
    Ok(())
}

fn push_data_column(
    writer: &mut Msv2MainWriter,
    scratch: &mut Scratch,
    column: ArrayColumnId,
    spec: BatchSpec<'_>,
    values: Option<ArrayView3<'_, Complex32>>,
) -> Result<(), ObservationError> {
    if let Some(values) = values
        && spec.direct
        && let Some(slice) = values.as_slice()
    {
        return writer
            .session
            .push_complex32_rows(column, &spec.shape, spec.count, slice)
            .map_err(storage);
    }
    let chunk =
        (MAX_SCRATCH_BYTES / spec.cell.saturating_mul(size_of::<Complex32>()).max(1)).max(1);
    for start in (0..spec.count).step_by(chunk) {
        let end = start.saturating_add(chunk).min(spec.count);
        scratch.values.clear();
        scratch
            .values
            .reserve((end - start).saturating_mul(spec.cell));
        match values {
            Some(values) => {
                for row in start..end {
                    let view = values.index_axis(Axis(0), scratch.samples[row]);
                    if scratch.reversed[row] {
                        for ch in view.outer_iter() {
                            scratch
                                .values
                                .extend(spec.rev.iter().map(|&c| ch[c as usize].conj()));
                        }
                    } else if let Some(slice) = view.to_slice() {
                        scratch.values.extend_from_slice(slice);
                    } else {
                        scratch.values.extend(view.iter().copied());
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
            .push_complex32_rows(column, &spec.shape, end - start, &scratch.values)
            .map_err(storage)?;
    }
    Ok(())
}

fn push_flag_column(
    writer: &mut Msv2MainWriter,
    scratch: &mut Scratch,
    column: ArrayColumnId,
    spec: BatchSpec<'_>,
    (flags, any_override, stored): (
        ArrayView3<'_, bool>,
        bool,
        Option<&super::stored_weights::StoredWeights>,
    ),
) -> Result<(), ObservationError> {
    if spec.direct
        && !any_override
        && let Some(slice) = flags.as_slice()
    {
        return writer
            .session
            .push_bool_rows(column, &spec.shape, spec.count, slice)
            .map_err(storage);
    }
    let chunk = (MAX_SCRATCH_BYTES / spec.cell.max(1)).max(1);
    for start in (0..spec.count).step_by(chunk) {
        let end = start.saturating_add(chunk).min(spec.count);
        scratch.flags.clear();
        scratch
            .flags
            .reserve((end - start).saturating_mul(spec.cell));
        for row in start..end {
            let row_start = scratch.flags.len();
            if !scratch.acquired[row] {
                scratch.flags.resize(row_start + spec.cell, true);
                continue;
            }
            let sample = scratch.samples[row];
            if let Some(ov) = stored.and_then(|r| r.sample(sample)).and_then(|s| s.flags) {
                ensure(ov.len() == spec.cell, "stored FLAG cell length mismatch")?;
                scratch.flags.extend_from_slice(ov);
            } else {
                let view = flags.index_axis(Axis(0), sample);
                if let Some(slice) = view.to_slice() {
                    scratch.flags.extend_from_slice(slice);
                } else {
                    scratch.flags.extend(view.iter().copied());
                }
            }
            if scratch.reversed[row] {
                swap_correlation_hands(&mut scratch.flags[row_start..], spec.rev);
            }
        }
        writer
            .session
            .push_bool_rows(column, &spec.shape, end - start, &scratch.flags)
            .map_err(storage)?;
    }
    Ok(())
}

fn push_spectrum_column(
    writer: &mut Msv2MainWriter,
    scratch: &mut Scratch,
    (column, name): (ArrayColumnId, &'static str),
    spec: BatchSpec<'_>,
    (weights, scale, inv_sqrt_scale, stored): (
        ArrayView3<'_, f32>,
        f32,
        f32,
        Option<&super::stored_weights::StoredWeights>,
    ),
) -> Result<(), ObservationError> {
    let Some(stored) = stored else {
        return writer
            .session
            .push_undefined_rows(column, spec.count)
            .map_err(storage);
    };
    let is_weight = name == "WEIGHT_SPECTRUM";
    if is_weight
        && spec.direct
        && scale == 1.0
        && stored.weight_spectrum_in_batch()
        && let Some(slice) = weights.as_slice()
    {
        return writer
            .session
            .push_f32_rows(column, &spec.shape, spec.count, slice)
            .map_err(storage);
    }
    let factor = if is_weight { scale } else { inv_sqrt_scale };
    let chunk = (MAX_SCRATCH_BYTES / spec.cell.saturating_mul(size_of::<f32>()).max(1)).max(1);
    let mut row = 0;
    while row < spec.count {
        let has = |r: usize| {
            stored.sample(scratch.samples[r]).is_some_and(|s| {
                if is_weight {
                    s.weight_spectrum_from_batch || s.weight_spectrum.is_some()
                } else {
                    s.sigma_spectrum.is_some()
                }
            })
        };
        if !has(row) {
            let start = row;
            while row < spec.count && !has(row) {
                row += 1;
            }
            writer
                .session
                .push_undefined_rows(column, row - start)
                .map_err(storage)?;
            continue;
        }
        let end = row.saturating_add(chunk).min(spec.count);
        let mut run_end = row;
        scratch.spectrum.clear();
        while run_end < end && has(run_end) {
            let idx = scratch.samples[run_end];
            let sample = stored.sample(idx).expect("checked stored sample");
            let row_start = scratch.spectrum.len();
            if is_weight && sample.weight_spectrum_from_batch {
                scratch
                    .spectrum
                    .extend(weights.index_axis(Axis(0), idx).iter().map(|v| *v * factor));
            } else {
                let vals = if is_weight {
                    sample.weight_spectrum
                } else {
                    sample.sigma_spectrum
                }
                .expect("checked spectrum values");
                ensure(
                    vals.len() == spec.cell,
                    "stored spectrum cell length mismatch",
                )?;
                scratch.spectrum.extend(vals.iter().map(|v| *v * factor));
            }
            if scratch.reversed[run_end] {
                swap_correlation_hands(&mut scratch.spectrum[row_start..], spec.rev);
            }
            run_end += 1;
        }
        writer
            .session
            .push_f32_rows(column, &spec.shape, run_end - row, &scratch.spectrum)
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
    debug_assert_eq!(values.len() % order.len(), 0);
    for channel in values.chunks_exact_mut(order.len()) {
        for (target, &source) in order.iter().enumerate() {
            let source = source as usize;
            if target < source && source < channel.len() {
                channel.swap(target, source);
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
    msv2_main_plan(checked_row_sum(&occupancy.rows)?, columns, resources)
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
    let stored_per_sample =
        (4 * size_of::<usize>() + size_of::<bool>()).saturating_add(cell.saturating_mul(34));
    let stored = samples.saturating_mul(stored_per_sample);
    samples
        .saturating_mul(keys + states)
        .saturating_add(cell.saturating_mul(scratch))
        .saturating_add(stored)
}

/// MAIN's array columns for the `occupancy` of `catalogue`'s partitions
/// with `data_columns`: one hypercube per visibility shape and per
/// correlation count, sized by the rows each holds.
pub(super) fn array_columns(
    catalogue: &Catalogue,
    data_columns: &[&'static str],
    occupancy: &Occupancy,
) -> Result<Vec<MeasurementSetArrayColumnPlan>, ObservationError> {
    ensure(
        occupancy.rows.len() == catalogue.partitions.len(),
        "occupancy row counts disagree with catalogue partition count",
    )?;
    let telescope = catalogue
        .observations
        .first()
        .map_or("", |o| o.telescope.as_str());
    let mut by_shape = BTreeMap::<(usize, usize), usize>::new();
    for (entry, &rows) in catalogue.partitions.iter().zip(&occupancy.rows) {
        let total = by_shape
            .entry((entry.correlations.len(), entry.frequencies_hz.len()))
            .or_default();
        *total = total
            .checked_add(rows)
            .ok_or_else(|| request_error("MAIN shape row count overflows"))?;
    }
    msv2_array_columns(&by_shape, data_columns, telescope, 1)
}

#[cfg(test)]
mod tests {
    use ndarray::array;

    use super::{
        acquired, checked_row_sum, held_bytes, sigma, swap_correlation_hands,
        validate_reverse_order,
    };

    #[test]
    fn padding_is_a_sample_of_non_finite_weights_only() {
        assert!(!acquired(array![[f32::NAN, f32::NAN], [f32::NAN, f32::INFINITY]].view()).unwrap());
        assert!(acquired(array![[1.0, f32::NAN], [1.0, -f32::NAN]].view()).unwrap());
        assert!(acquired(array![[0.0, -0.0], [-0.0, 0.0]].view()).unwrap());
        assert!(acquired(array![[1.0, 2.0], [1.0, 3.0]].view()).is_err());
    }

    #[test]
    fn sigma_and_row_helpers_handle_edge_cases_without_overflow_or_panic() {
        assert_eq!(
            (sigma(4.0), sigma(0.0), sigma(-1.0), sigma(f32::NAN)),
            (0.5, -1.0, -1.0, -1.0)
        );
        assert_eq!(held_bytes(usize::MAX, usize::MAX), usize::MAX);
        assert!(checked_row_sum(&[usize::MAX, 1]).is_err());
        assert!(validate_reverse_order(&[0, 2, 1, 3], 4).is_ok());
        assert!(validate_reverse_order(&[0, 2, 0, 3], 4).is_err());
        assert!(validate_reverse_order(&[0, 5], 2).is_err());
        let mut vals = [10, 20, 30, 40];
        swap_correlation_hands(&mut vals, &[0, 2, 1, 3]);
        assert_eq!(vals, [10, 30, 20, 40]);
    }
}
