// SPDX-License-Identifier: LGPL-3.0-or-later
//! An MSv2 destination preserves an MSv2 source's POINTING rows and required
//! metadata, remapping only antenna IDs. For MSv4, it writes the samples
//! each input's plan's reads
//! gather through the boundary ([`Observation::pointing`],
//! [`PointingPlan::reads`]), one row per sample, input after input, each
//! input's in (time, antenna) order as casacore's
//! `MSPointingColumns::pointingIndex` expects it and its antennas the
//! output's. An MSv4 source states no
//! interval, so its rows have `INTERVAL` 0 (which casacore reads as covering
//! half the gap to the antenna's next row, and casa-rs's reader as covering
//! nothing); it holds no target, so `TARGET` repeats the direction, as MSv2
//! writers without a separate target write it.

use std::mem::size_of;
use std::sync::Arc;

use casa_core::measures::direction::DirectionRef;
use casa_core::measures::{EpochView, MjdHighPrec};
use casa_core::{ArrayValue, ScalarValue, Value};
use casa_measures::table_measures::{MeasureType, TableMeasDesc};
use casa_observation::{AntennaId, Observation, ObservationError, PointingSeries};
use casa_tables::{ColumnOverrides, GeneratedArrayColumn, GeneratedScalarColumn, Table};
use ndarray::{ArrayD, ArrayView1};

use super::pointing_plan::PointingPlan;
use crate::observation_io::update::storage;
use crate::schema::{self, SubtableId};
use crate::subtable_rows::{b, f, i, row_from_defs, s, subtable_mut};
use crate::{MeasurementSet, SubtableColumnOverrides};

/// One gathered `POINTING` row, its times in MJD seconds; its coefficients,
/// `[axis][term]`, are `terms` per axis from `start` in the gathered
/// coefficients.
#[derive(Clone, Copy, Debug)]
struct Row {
    /// The time's bit pattern, so that equal times compare equal.
    time_bits: u64,
    antenna: AntennaId,
    /// The row's place among its antenna's samples at its time.
    repeat: u32,
    interval_s: f64,
    origin_s: f64,
    start: usize,
    terms: usize,
}

/// About the bytes a `POINTING` row holds in the created MeasurementSet's
/// table until it is saved (#950), as the counting laws measure it.
pub(super) const TABLE_ROW_BYTES: usize = 2_560;

/// StandardStMan's buckets and metadata when generating the POINTING cells.
pub(super) const GENERATED_TABLE_WORKSPACE_BYTES: usize = 64 << 10;

/// The bytes the writer holds for `samples` gathered samples of
/// `coefficients` coefficients in all: it reserves exactly that and
/// removes repeats in place.
pub(super) fn gathered_bytes(samples: usize, coefficients: usize) -> usize {
    samples
        .saturating_mul(size_of::<Row>())
        .saturating_add(coefficients.saturating_mul(size_of::<f64>()))
}

/// One input's pointing: its opening, the reads its plan carries, and the
/// output's `ANTENNA` row of each of its antennas.
pub(super) struct Pointed<'a> {
    pub(super) observation: &'a dyn Observation,
    pub(super) msv2: Option<&'a crate::observation_io::Msv2Observation>,
    pub(super) plan: &'a PointingPlan,
    pub(super) antennas: &'a [i32],
}

/// One input's gathered rows and their coefficients.
struct Gathered {
    rows: Vec<Row>,
    coefficients: Vec<f64>,
}

impl Gathered {
    fn terms(&self) -> usize {
        self.rows.iter().map(|row| row.terms).max().unwrap_or(1)
    }

    fn direction(&self, row: &Row, terms: usize) -> ArrayValue {
        // Each axis is padded to the largest polynomial in this input.
        let mut direction = Vec::with_capacity(2 * terms);
        for axis in 0..2 {
            let start = row.start + axis * row.terms;
            direction.extend_from_slice(&self.coefficients[start..start + row.terms]);
            direction.extend(std::iter::repeat_n(0.0, terms - row.terms));
        }
        ArrayValue::Float64(ArrayD::from_shape_vec(vec![2, terms], direction).expect("two axes"))
    }
}

/// Write `inputs`' pointing, as their plans carry it, into `ms`'s
/// `POINTING`, input after input, each input's antennas as the output
/// numbers them. Reads of one input that hold the same sample (an MSv4's
/// datasets each hold their antennas' pointing) write it once: a sample is
/// the k-th at its antenna and time, and different samples there are
/// refused. Samples of different inputs are all written. Every input's
/// directions must be in one frame.
pub(super) fn write(
    ms: &mut MeasurementSet,
    inputs: &[Pointed<'_>],
) -> Result<SubtableColumnOverrides, ObservationError> {
    if let Some(first) = inputs.first()
        && first.plan.empty_optional_schema()
    {
        // CASA starts with the first table's description. No inputs in
        // this plan supply rows, so its optional columns remain empty.
        let source = first
            .msv2
            .expect("preserved MSv2 pointing")
            .measurement_set()
            .subtable(SubtableId::Pointing)
            .expect("planned POINTING schema");
        let schema = source.schema().expect("planned schema");
        let mut table = Table::with_schema(schema.clone());
        *table.keywords_mut() = source.keywords().clone();
        table.set_info(source.info().clone());
        for column in schema.columns() {
            if let Some(keywords) = source.column_keywords(column.name()) {
                table.set_column_keywords(column.name(), keywords.clone());
            }
        }
        *subtable_mut(ms, SubtableId::Pointing).map_err(storage)? = table;
        return Ok(SubtableColumnOverrides::new());
    }
    if let [input] = inputs
        && !input.plan.preserved()
    {
        return generated(ms, input);
    }
    // Preserving MSv2 storage decorations belongs here, inside its adapter's
    // writer; no task reads or reconstructs pointing payload itself.
    for input in inputs {
        if input.plan.preserved() {
            copy_msv2(ms, input)?;
        } else {
            write_series(ms, std::slice::from_ref(input))?;
        }
    }
    Ok(SubtableColumnOverrides::new())
}

/// Move the compact MSv4 rows and coefficients into the subtable's column
/// generators. The existing StandardStMan writer requests cells as it writes
/// each column, so neither the rows nor the encoded array cells accumulate.
fn generated(
    ms: &mut MeasurementSet,
    input: &Pointed<'_>,
) -> Result<SubtableColumnOverrides, ObservationError> {
    let mut subtables = SubtableColumnOverrides::new();
    let (gathered, frame) = gather_input(input)?;
    let Some(frame) = frame else {
        return Ok(subtables);
    };
    write_frame(
        subtable_mut(ms, SubtableId::Pointing).map_err(storage)?,
        frame,
    )?;
    let row_count = gathered.rows.len();
    let terms = gathered.terms();
    let gathered = Arc::new(gathered);
    let mut columns = ColumnOverrides::for_row_count(row_count);
    for (name, value) in [
        ("NAME", ScalarValue::String(String::new())),
        ("NUM_POLY", ScalarValue::Int32(terms as i32 - 1)),
        ("TRACKING", ScalarValue::Bool(true)),
    ] {
        columns.insert_generated_scalar(
            name,
            GeneratedScalarColumn::constant(row_count, Some(value)),
        );
    }
    let mut scalar = |name, extract: fn(&Row) -> ScalarValue| {
        let gathered = Arc::clone(&gathered);
        columns.insert_generated_scalar(
            name,
            GeneratedScalarColumn::new(row_count, move |row| Some(extract(&gathered.rows[row]))),
        );
    };
    scalar("ANTENNA_ID", |row| ScalarValue::Int32(row.antenna.0 as i32));
    scalar("TIME", |row| {
        ScalarValue::Float64(f64::from_bits(row.time_bits))
    });
    scalar("INTERVAL", |row| ScalarValue::Float64(row.interval_s));
    scalar("TIME_ORIGIN", |row| ScalarValue::Float64(row.origin_s));
    for column in ["DIRECTION", "TARGET"] {
        let gathered = Arc::clone(&gathered);
        columns.insert_generated_array(
            column,
            GeneratedArrayColumn::new(row_count, move |row| {
                Some(gathered.direction(&gathered.rows[row], terms))
            }),
        );
    }
    subtables.insert(SubtableId::Pointing, columns);
    Ok(subtables)
}

fn write_frame(table: &mut Table, frame: DirectionRef) -> Result<(), ObservationError> {
    if frame != DirectionRef::J2000 {
        for column in ["DIRECTION", "TARGET"] {
            TableMeasDesc::new_fixed(column, MeasureType::Direction, frame.as_str())
                .write(table)
                .map_err(storage)?;
        }
    }
    Ok(())
}

fn copy_msv2(ms: &mut MeasurementSet, input: &Pointed<'_>) -> Result<(), ObservationError> {
    let source = input
        .msv2
        .expect("preserved MSv2 pointing")
        .measurement_set();
    let Some(source) = source.subtable(SubtableId::Pointing) else {
        return Ok(());
    };
    let table = subtable_mut(ms, SubtableId::Pointing).map_err(storage)?;
    if source.row_count() == 0 {
        return Ok(());
    }
    for column in schema::pointing::REQUIRED_COLUMNS {
        if let Some(keywords) = source.column_keywords(column.name) {
            if table.row_count() > 0 && table.column_keywords(column.name) != Some(keywords) {
                return Err(crate::observation_io::update::request_error(
                    "POINTING column metadata differs between inputs (#939)",
                ));
            }
            table.set_column_keywords(column.name, keywords.clone());
        }
    }
    for row in source.rows().map_err(storage)? {
        let mut row = row.clone();
        let antenna = match row.get("ANTENNA_ID") {
            Some(casa_core::Value::Scalar(casa_core::ScalarValue::Int32(id))) => *id,
            _ => {
                return Err(crate::observation_io::update::request_error(
                    "POINTING ANTENNA_ID is not int32",
                ));
            }
        };
        // -1 is CASA's all-antennas row, which remains -1.
        if antenna >= 0 {
            let mapped = *input.antennas.get(antenna as usize).ok_or_else(|| {
                crate::observation_io::update::request_error("POINTING names an unknown antenna")
            })?;
            *row.get_mut("ANTENNA_ID").expect("checked antenna") = i(mapped);
        }
        table.add_row(row).map_err(storage)?;
    }
    Ok(())
}

fn write_series(ms: &mut MeasurementSet, inputs: &[Pointed<'_>]) -> Result<(), ObservationError> {
    let mut gathered = Vec::with_capacity(inputs.len());
    let mut frame = None;
    for input in inputs {
        let (own, own_frame) = gather_input(input)?;
        if let Some(own_frame) = own_frame {
            if frame.is_some_and(|known| known != own_frame) {
                return Err(ObservationError::Unsupported {
                    what: "writing MSv2 pointing of inputs in different frames",
                });
            }
            frame = Some(own_frame);
        }
        gathered.push(own);
    }
    let Some(frame) = frame else {
        return Ok(());
    };
    let terms = gathered
        .iter()
        .flat_map(|own| own.rows.iter().map(|row| row.terms))
        .max()
        .unwrap_or(1);
    let table = subtable_mut(ms, SubtableId::Pointing).map_err(storage)?;
    write_frame(table, frame)?;
    for own in &gathered {
        for row in &own.rows {
            let direction = Value::Array(own.direction(row, terms));
            let values = row_from_defs(
                schema::pointing::REQUIRED_COLUMNS,
                &[
                    ("ANTENNA_ID", i(row.antenna.0 as i32)),
                    ("TIME", f(f64::from_bits(row.time_bits))),
                    ("INTERVAL", f(row.interval_s)),
                    ("NAME", s("")),
                    ("NUM_POLY", i(terms as i32 - 1)),
                    ("TIME_ORIGIN", f(row.origin_s)),
                    ("DIRECTION", direction.clone()),
                    ("TARGET", direction),
                    ("TRACKING", b(true)),
                ],
            );
            table.add_row(values).map_err(storage)?;
        }
    }
    Ok(())
}

/// One input's rows, in (time, antenna) order with its repeats removed and
/// its antennas the output's, and their frame (`None` for no pointing).
fn gather_input(input: &Pointed<'_>) -> Result<(Gathered, Option<DirectionRef>), ObservationError> {
    let (observation, plan) = (input.observation, input.plan);
    let catalogue = observation.catalogue();
    let (samples, held) = plan.gathered();
    let mut rows = Vec::with_capacity(samples);
    let mut coefficients = Vec::with_capacity(held);
    let mut frame = None;
    for read in plan.reads() {
        let series = observation.pointing(read)?;
        if series.antennas.is_empty() {
            continue;
        }
        if frame.is_some_and(|known| known != series.frame) {
            return Err(ObservationError::Unsupported {
                what: "pointing in different frames in different partitions",
            });
        }
        frame = Some(series.frame);
        let entry = catalogue.partition(read.partition);
        gather(&series, entry, &mut rows, &mut coefficients);
    }
    rows.sort_unstable_by(|a, b| {
        f64::from_bits(a.time_bits)
            .total_cmp(&f64::from_bits(b.time_bits))
            .then(a.antenna.cmp(&b.antenna))
            .then(a.repeat.cmp(&b.repeat))
            // Keep the first input representation when equal samples have
            // different numbers of trailing zero coefficients.
            .then(a.start.cmp(&b.start))
    });
    // Remove repeats in place: a sample two reads gathered is written once.
    let key = |row: &Row| (row.time_bits, row.antenna, row.repeat);
    let mut kept = 0;
    for index in 0..rows.len() {
        if kept > 0 && key(&rows[kept - 1]) == key(&rows[index]) {
            if !same_sample(&rows[kept - 1], &rows[index], &coefficients) {
                return Err(ObservationError::Unsupported {
                    what: "partitions with different pointing at one antenna and time",
                });
            }
            continue;
        }
        rows[kept] = rows[index];
        kept += 1;
    }
    rows.truncate(kept);
    for row in &mut rows {
        row.antenna = AntennaId(input.antennas[row.antenna.0 as usize] as u32);
    }
    Ok((Gathered { rows, coefficients }, frame))
}

/// Add `series`' samples (in `entry`'s time system) to `rows`, their
/// coefficients to `coefficients`.
fn gather(
    series: &PointingSeries,
    entry: &casa_observation::PartitionEntry,
    rows: &mut Vec<Row>,
    coefficients: &mut Vec<f64>,
) {
    // Times in the MSv2's own system: MJD seconds.
    let mjd = |times: &[f64]| -> Vec<f64> {
        let view = EpochView::new(entry.time_scale, entry.time_origin, ArrayView1::from(times));
        (0..times.len())
            .map(|time| view.seconds_since(time, MjdHighPrec::new(0.0, 0.0)))
            .collect()
    };
    for (antenna, samples) in &series.antennas {
        let times = mjd(samples.times_s());
        let origins = mjd(samples.origins_s());
        let terms = samples.terms();
        let mut repeat = 0;
        for (sample, time) in times.iter().enumerate() {
            repeat = if sample > 0 && times[sample - 1].to_bits() == time.to_bits() {
                repeat + 1
            } else {
                0
            };
            rows.push(Row {
                time_bits: time.to_bits(),
                antenna: *antenna,
                repeat,
                interval_s: samples
                    .intervals_s()
                    .map_or(0.0, |intervals| intervals[sample]),
                origin_s: origins[sample],
                start: coefficients.len(),
                terms,
            });
            coefficients.extend_from_slice(
                &samples.coefficients()[sample * 2 * terms..(sample + 1) * 2 * terms],
            );
        }
    }
}

/// Whether two gathered rows are one sample: the same interval, origin and
/// polynomial, terms beyond either's own being zero (a read pads each
/// antenna's terms to the most any of its antennas has).
fn same_sample(a: &Row, b: &Row, coefficients: &[f64]) -> bool {
    let term = |row: &Row, axis: usize, term: usize| {
        if term < row.terms {
            coefficients[row.start + axis * row.terms + term]
        } else {
            0.0
        }
    };
    let terms = a.terms.max(b.terms);
    a.interval_s.to_bits() == b.interval_s.to_bits()
        && a.origin_s.to_bits() == b.origin_s.to_bits()
        && (0..2).all(|axis| {
            (0..terms).all(|index| term(a, axis, index).to_bits() == term(b, axis, index).to_bits())
        })
}

#[cfg(test)]
mod tests {
    use casa_observation::AntennaId;

    use super::{Row, same_sample};

    /// One sample read with its antenna's own terms and with terms padded
    /// to another antenna's is the same sample; a different term is not.
    #[test]
    fn padding_does_not_make_a_different_sample() {
        let row = |start, terms| Row {
            time_bits: 1.0_f64.to_bits(),
            antenna: AntennaId(1),
            repeat: 0,
            interval_s: 1.0,
            origin_s: 0.5,
            start,
            terms,
        };
        // [ra, dec]; [ra, 0, dec, 0]; [ra, 1e-6, dec, 0].
        let coefficients = [1.0, -0.5, 1.0, 0.0, -0.5, 0.0, 1.0, 1e-6, -0.5, 0.0];
        assert!(same_sample(&row(0, 1), &row(2, 2), &coefficients));
        assert!(!same_sample(&row(0, 1), &row(6, 2), &coefficients));
    }
}
