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
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use casa_core::measures::direction::DirectionRef;
use casa_core::measures::{EpochView, MjdHighPrec};
use casa_core::{ArrayValue, PrimitiveType, ScalarValue};
use casa_measures::table_measures::{MeasureType, TableMeasDesc};
use casa_observation::{AntennaId, Observation, ObservationError, PointingSeries};
use casa_tables::{
    ColumnOverrides, ColumnType, GeneratedArrayColumn, GeneratedScalarColumn, Table, TableOptions,
};
use ndarray::{ArrayD, ArrayView1};

use super::pointing_plan::PointingPlan;
use crate::observation_io::msv2::storage_bytes;
use crate::observation_io::update::{request_error, storage};
use crate::schema::{self, SubtableId};
use crate::subtable_rows::subtable_mut;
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

/// StandardStMan's buckets and metadata when generating the POINTING cells.
pub(super) const GENERATED_TABLE_WORKSPACE_BYTES: usize = 64 << 10;

/// Rows read per block from a preserved scalar column in POINTING.
pub(super) const SCALAR_BLOCK_ROWS: usize = 512;

/// Maximum rows read per block from a preserved array column in POINTING.
pub(super) const ARRAY_BLOCK_ROWS: usize = 512;

/// Payload byte cap per block when probing large preserved array columns.
pub(super) const ARRAY_BLOCK_BYTES: usize = 256 << 10;

/// Directory storage byte threshold above which non-SSM scalar `NAME` reads
/// fall back to single-row blocks.
const LARGE_NON_SSM_NAME_BYTES: usize = 64 << 10;

/// SSM indirect array file bytes per row above which preserved array reads
/// probe cell shapes before reading a block (`256 * 512 = 128 KiB <= ARRAY_BLOCK_BYTES`).
const PROBE_ARRAY_FILE_BYTES_PER_ROW: usize = 256;

/// Generated `POINTING` column overrides and the deferred failure state for
/// streaming cell generators invoked during `save_with_column_overrides`.
pub(super) struct GeneratedPointing {
    subtables: SubtableColumnOverrides,
    failure: Arc<Failure>,
}

impl GeneratedPointing {
    fn empty() -> Self {
        Self {
            subtables: SubtableColumnOverrides::new(),
            failure: Arc::new(Failure::default()),
        }
    }

    pub(super) fn subtables(&self) -> &SubtableColumnOverrides {
        &self.subtables
    }

    pub(super) fn check(&self) -> Result<(), ObservationError> {
        match self.failure.take() {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }
}

#[derive(Default)]
struct Failure {
    failed: AtomicBool,
    error: Mutex<Option<ObservationError>>,
}

impl Failure {
    fn is_failed(&self) -> bool {
        self.failed.load(Ordering::Relaxed)
    }

    fn record(&self, error: ObservationError) {
        let mut guard = self.error.lock().expect("pointing failure mutex");
        if guard.is_none() {
            *guard = Some(error);
            self.failed.store(true, Ordering::Release);
        }
    }

    fn take(&self) -> Option<ObservationError> {
        self.error.lock().expect("pointing failure mutex").take()
    }
}

enum Slot<T> {
    Ready(Option<T>),
    Taken,
}

struct RowBlock<T> {
    segment: usize,
    first: usize,
    slots: Vec<Slot<T>>,
}

impl<T> RowBlock<T> {
    fn new() -> Self {
        Self {
            segment: 0,
            first: 0,
            slots: Vec::new(),
        }
    }

    fn clear(&mut self) {
        self.slots = Vec::new();
    }

    fn take(
        &mut self,
        segment: usize,
        row: usize,
        load: impl FnOnce() -> Result<Vec<Option<T>>, ObservationError>,
    ) -> Result<Option<T>, ObservationError> {
        if self.segment == segment && row >= self.first && row - self.first < self.slots.len() {
            let index = row - self.first;
            if let Slot::Ready(value) = std::mem::replace(&mut self.slots[index], Slot::Taken) {
                if index + 1 == self.slots.len() {
                    self.clear();
                }
                return Ok(value);
            }
        }
        let loaded = load()?;
        let len = loaded.len();
        let mut iter = loaded.into_iter().map(Slot::Ready);
        let first = match iter.next() {
            Some(Slot::Ready(value)) => value,
            _ => None,
        };
        if len <= 1 {
            self.clear();
            return Ok(first);
        }
        self.segment = segment;
        self.first = row;
        self.slots = std::iter::once(Slot::Taken).chain(iter).collect();
        Ok(first)
    }
}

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

struct Preserved {
    rows: usize,
    table: Arc<Table>,
    antennas: Vec<i32>,
    scalar_rows: usize,
    name_rows: usize,
    probe_shapes: [bool; 2],
}

impl Preserved {
    fn open(source: &Table, antennas: &[i32]) -> Result<Self, ObservationError> {
        let valid_antenna = source
            .schema()
            .and_then(|s| s.column("ANTENNA_ID"))
            .is_some_and(|col| {
                matches!(col.column_type(), ColumnType::Scalar)
                    && col.data_type() == Some(PrimitiveType::Int32)
            });
        if !valid_antenna {
            return Err(request_error("POINTING ANTENNA_ID is not int32"));
        }
        let path = source
            .path()
            .ok_or_else(|| request_error("preserved MSv2 POINTING table has no path"))?;
        let table = Arc::new(Table::open(TableOptions::new(path)).map_err(storage)?);
        let rows = source.row_count();
        let dm_info = table.data_manager_info();
        let manager_for = |name: &str| {
            dm_info
                .iter()
                .find(|dm| dm.columns.iter().any(|col| col == name))
        };
        let total_storage = storage_bytes(path);
        let name_dm = manager_for("NAME");
        let large_non_ssm_name = name_dm.is_some_and(|dm| dm.dm_type != "StandardStMan")
            && total_storage > LARGE_NON_SSM_NAME_BYTES;
        let name_rows = if large_non_ssm_name {
            1
        } else {
            SCALAR_BLOCK_ROWS
        };
        let shares_large_ism = large_non_ssm_name
            && name_dm.is_some_and(|dm| dm.dm_type == "IncrementalStMan" && dm.columns.len() > 1);
        let scalar_rows = if shares_large_ism {
            1
        } else {
            SCALAR_BLOCK_ROWS
        };
        let probe_array = |name: &str| match manager_for(name) {
            Some(dm) if dm.dm_type == "StandardStMan" => {
                let indirect = path.join(format!("table.f{}i", dm.seq_nr));
                std::fs::metadata(indirect).is_ok_and(|meta| {
                    meta.len() > (rows.saturating_mul(PROBE_ARRAY_FILE_BYTES_PER_ROW) as u64)
                })
            }
            Some(_) => true,
            None => false,
        };
        let probe_shapes = [probe_array("DIRECTION"), probe_array("TARGET")];
        Ok(Self {
            rows,
            table,
            antennas: antennas.to_vec(),
            scalar_rows,
            name_rows,
            probe_shapes,
        })
    }

    fn has_column(&self, column: &str) -> bool {
        self.table
            .schema()
            .is_some_and(|schema| schema.contains_column(column))
    }

    fn read_scalar_block(
        &self,
        column: &str,
        local_row: usize,
        block_size: usize,
    ) -> Result<Vec<Option<ScalarValue>>, ObservationError> {
        let end = self.rows.min(local_row.saturating_add(block_size));
        let indices: Vec<usize> = (local_row..end).collect();
        self.table
            .column_accessor(column)
            .map_err(storage)?
            .scalar_cells_owned_for_rows(&indices)
            .map_err(storage)
    }

    fn read_array_block(
        &self,
        column: &str,
        array_index: usize,
        local_row: usize,
    ) -> Result<Vec<Option<ArrayValue>>, ObservationError> {
        let accessor = self.table.column_accessor(column).map_err(storage)?;
        let count = if self.probe_shapes[array_index] {
            let candidates: Vec<usize> = (local_row..self.rows.min(local_row + 64)).collect();
            let shapes = accessor
                .array_shapes_uncached(&candidates)
                .map_err(storage)?;
            let max_cell = shapes
                .iter()
                .flatten()
                .map(|shape| shape.iter().copied().fold(8usize, usize::saturating_mul))
                .max()
                .unwrap_or(16)
                .max(16);
            (ARRAY_BLOCK_BYTES / max_cell).clamp(1, candidates.len())
        } else {
            (self.rows - local_row).min(ARRAY_BLOCK_ROWS)
        };
        let indices: Vec<usize> = (local_row..local_row + count).collect();
        accessor
            .array_cells_owned_uncached(&indices)
            .map_err(storage)
    }
}

enum Segment {
    Preserved(Preserved),
    Gathered { gathered: Gathered, terms: usize },
}

impl Segment {
    fn rows(&self) -> usize {
        match self {
            Self::Preserved(preserved) => preserved.rows,
            Self::Gathered { gathered, .. } => gathered.rows.len(),
        }
    }
}

struct Sources {
    starts: Vec<usize>,
    segments: Vec<Segment>,
    total_rows: usize,
}

impl Sources {
    fn new(segments: Vec<Segment>) -> Self {
        let mut starts = Vec::with_capacity(segments.len());
        let mut total_rows = 0usize;
        for segment in &segments {
            starts.push(total_rows);
            total_rows += segment.rows();
        }
        Self {
            starts,
            segments,
            total_rows,
        }
    }

    fn locate(&self, row: usize) -> (usize, &Segment, usize) {
        let index = self.starts.partition_point(|&start| start <= row) - 1;
        (index, &self.segments[index], row - self.starts[index])
    }

    fn all_gathered(&self) -> bool {
        self.segments
            .iter()
            .all(|segment| matches!(segment, Segment::Gathered { .. }))
    }
}

/// Write `inputs`' pointing, as their plans carry it, into `ms`'s
/// `POINTING`, input after input, each input's antennas as the output
/// numbers them. Preserved MSv2 rows and gathered MSv4 rows both stream
/// through `SubtableColumnOverrides` during save rather than retaining
/// row records in memory. Every input's directions must be in one frame.
pub(super) fn write(
    ms: &mut MeasurementSet,
    inputs: &[Pointed<'_>],
) -> Result<GeneratedPointing, ObservationError> {
    if let Some(first) = inputs.first()
        && first.plan.empty_optional_schema()
    {
        return copy_empty_optional_schema(ms, first);
    }
    let mut segments = Vec::with_capacity(inputs.len());
    let mut had_rows = false;
    let mut frame = None;
    for input in inputs {
        if input.plan.preserved() {
            if let Some(segment) = prepare_preserved(ms, input, had_rows, &mut frame)? {
                segments.push(Segment::Preserved(segment));
                had_rows = true;
            }
        } else if let Some(segment) = prepare_gathered(ms, input, &mut frame)? {
            segments.push(segment);
            had_rows = true;
        }
    }
    if segments.is_empty() {
        return Ok(GeneratedPointing::empty());
    }
    let sources = Arc::new(Sources::new(segments));
    let failure = Arc::new(Failure::default());
    let columns = if sources.all_gathered() {
        gathered_only_overrides(&sources)
    } else {
        streamed_overrides(&sources, &failure)
    };
    let mut subtables = SubtableColumnOverrides::new();
    subtables.insert(SubtableId::Pointing, columns);
    Ok(GeneratedPointing { subtables, failure })
}

fn copy_empty_optional_schema(
    ms: &mut MeasurementSet,
    first: &Pointed<'_>,
) -> Result<GeneratedPointing, ObservationError> {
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
    Ok(GeneratedPointing::empty())
}

fn prepare_preserved(
    ms: &mut MeasurementSet,
    input: &Pointed<'_>,
    had_rows: bool,
    frame: &mut Option<DirectionRef>,
) -> Result<Option<Preserved>, ObservationError> {
    let source = input
        .msv2
        .expect("preserved MSv2 pointing")
        .measurement_set();
    let Some(source) = source.subtable(SubtableId::Pointing) else {
        return Ok(None);
    };
    if source.row_count() == 0 {
        return Ok(None);
    }
    if let Some(own_frame) = input.plan.frame() {
        if frame.is_some_and(|known| known != own_frame) {
            return Err(ObservationError::Unsupported {
                what: "writing MSv2 pointing of inputs in different frames",
            });
        }
        *frame = Some(own_frame);
    }
    let table = subtable_mut(ms, SubtableId::Pointing).map_err(storage)?;
    for column in schema::pointing::REQUIRED_COLUMNS {
        if let Some(keywords) = source.column_keywords(column.name) {
            if had_rows && table.column_keywords(column.name) != Some(keywords) {
                return Err(request_error(
                    "POINTING column metadata differs between inputs (#939)",
                ));
            }
            table.set_column_keywords(column.name, keywords.clone());
        }
    }
    Ok(Some(Preserved::open(source, input.antennas)?))
}

fn prepare_gathered(
    ms: &mut MeasurementSet,
    input: &Pointed<'_>,
    frame: &mut Option<DirectionRef>,
) -> Result<Option<Segment>, ObservationError> {
    let (gathered, own_frame) = gather_input(input)?;
    let Some(own_frame) = own_frame else {
        return Ok(None);
    };
    if frame.is_some_and(|known| known != own_frame) {
        return Err(ObservationError::Unsupported {
            what: "writing MSv2 pointing of inputs in different frames",
        });
    }
    *frame = Some(own_frame);
    write_frame(
        subtable_mut(ms, SubtableId::Pointing).map_err(storage)?,
        own_frame,
    )?;
    if gathered.rows.is_empty() {
        return Ok(None);
    }
    let terms = gathered.terms();
    Ok(Some(Segment::Gathered { gathered, terms }))
}

fn gathered_scalar(segment: &Segment, local_row: usize, column: &str) -> ScalarValue {
    let Segment::Gathered { gathered, terms } = segment else {
        unreachable!("gathered scalar extracted from preserved segment");
    };
    let row = &gathered.rows[local_row];
    match column {
        "ANTENNA_ID" => ScalarValue::Int32(row.antenna.0 as i32),
        "TIME" => ScalarValue::Float64(f64::from_bits(row.time_bits)),
        "INTERVAL" => ScalarValue::Float64(row.interval_s),
        "TIME_ORIGIN" => ScalarValue::Float64(row.origin_s),
        "NAME" => ScalarValue::String(String::new()),
        "NUM_POLY" => ScalarValue::Int32(*terms as i32 - 1),
        "TRACKING" => ScalarValue::Bool(true),
        _ => unreachable!("unknown gathered pointing column {column}"),
    }
}

fn gathered_only_overrides(sources: &Arc<Sources>) -> ColumnOverrides {
    let total_rows = sources.total_rows;
    let mut columns = ColumnOverrides::for_row_count(total_rows);
    for (name, value) in [
        ("NAME", ScalarValue::String(String::new())),
        ("TRACKING", ScalarValue::Bool(true)),
    ] {
        columns.insert_generated_scalar(
            name,
            GeneratedScalarColumn::constant(total_rows, Some(value)),
        );
    }
    let first_terms = match sources.segments.first() {
        Some(Segment::Gathered { terms, .. }) => Some(*terms),
        _ => None,
    };
    if let Some(terms) = first_terms
        && sources
            .segments
            .iter()
            .all(|segment| matches!(segment, Segment::Gathered { terms: t, .. } if *t == terms))
    {
        columns.insert_generated_scalar(
            "NUM_POLY",
            GeneratedScalarColumn::constant(total_rows, Some(ScalarValue::Int32(terms as i32 - 1))),
        );
    } else {
        let sources = Arc::clone(sources);
        columns.insert_generated_scalar(
            "NUM_POLY",
            GeneratedScalarColumn::new(total_rows, move |row| {
                let (_, segment, local_row) = sources.locate(row);
                Some(gathered_scalar(segment, local_row, "NUM_POLY"))
            }),
        );
    }
    for name in ["ANTENNA_ID", "TIME", "INTERVAL", "TIME_ORIGIN"] {
        let sources = Arc::clone(sources);
        columns.insert_generated_scalar(
            name,
            GeneratedScalarColumn::new(total_rows, move |row| {
                let (_, segment, local_row) = sources.locate(row);
                Some(gathered_scalar(segment, local_row, name))
            }),
        );
    }
    for column in ["DIRECTION", "TARGET"] {
        let sources = Arc::clone(sources);
        columns.insert_generated_array(
            column,
            GeneratedArrayColumn::new(total_rows, move |row| {
                let (_, segment, local_row) = sources.locate(row);
                let Segment::Gathered { gathered, terms } = segment else {
                    unreachable!("gathered array extracted from preserved segment");
                };
                Some(gathered.direction(&gathered.rows[local_row], *terms))
            }),
        );
    }
    columns
}

fn antenna_id_override(sources: &Arc<Sources>, failure: &Arc<Failure>) -> GeneratedScalarColumn {
    let total_rows = sources.total_rows;
    let sources = Arc::clone(sources);
    let failure = Arc::clone(failure);
    let block = Mutex::new(RowBlock::<ScalarValue>::new());
    GeneratedScalarColumn::new(total_rows, move |row| {
        if failure.is_failed() {
            return None;
        }
        let (seg_idx, segment, local_row) = sources.locate(row);
        let mut guard = block.lock().expect("pointing ANTENNA_ID block");
        match segment {
            Segment::Gathered { .. } => {
                guard.clear();
                Some(gathered_scalar(segment, local_row, "ANTENNA_ID"))
            }
            Segment::Preserved(preserved) => {
                let cell = match guard.take(seg_idx, local_row, || {
                    preserved.read_scalar_block("ANTENNA_ID", local_row, preserved.scalar_rows)
                }) {
                    Ok(cell) => cell,
                    Err(error) => {
                        failure.record(error);
                        return None;
                    }
                };
                let id = match cell {
                    Some(ScalarValue::Int32(id)) => id,
                    _ => {
                        failure.record(request_error("POINTING ANTENNA_ID is not int32"));
                        return None;
                    }
                };
                if id < 0 {
                    Some(ScalarValue::Int32(id))
                } else if let Some(&mapped) = preserved.antennas.get(id as usize) {
                    Some(ScalarValue::Int32(mapped))
                } else {
                    failure.record(request_error("POINTING names an unknown antenna"));
                    None
                }
            }
        }
    })
}

fn streamed_overrides(sources: &Arc<Sources>, failure: &Arc<Failure>) -> ColumnOverrides {
    let total_rows = sources.total_rows;
    let mut columns = ColumnOverrides::for_row_count(total_rows);
    columns.insert_generated_scalar("ANTENNA_ID", antenna_id_override(sources, failure));
    for name in [
        "INTERVAL",
        "NAME",
        "NUM_POLY",
        "TIME",
        "TIME_ORIGIN",
        "TRACKING",
    ] {
        let sources = Arc::clone(sources);
        let failure = Arc::clone(failure);
        let block = Mutex::new(RowBlock::<ScalarValue>::new());
        columns.insert_generated_scalar(
            name,
            GeneratedScalarColumn::new(total_rows, move |row| {
                if failure.is_failed() {
                    return None;
                }
                let (seg_idx, segment, local_row) = sources.locate(row);
                let mut guard = block.lock().expect("pointing scalar block");
                match segment {
                    Segment::Gathered { .. } => {
                        guard.clear();
                        Some(gathered_scalar(segment, local_row, name))
                    }
                    Segment::Preserved(preserved) => {
                        if !preserved.has_column(name) {
                            return None;
                        }
                        let block_size = if name == "NAME" {
                            preserved.name_rows
                        } else {
                            preserved.scalar_rows
                        };
                        match guard.take(seg_idx, local_row, || {
                            preserved.read_scalar_block(name, local_row, block_size)
                        }) {
                            Ok(value) => value,
                            Err(error) => {
                                failure.record(error);
                                None
                            }
                        }
                    }
                }
            }),
        );
    }
    for (array_index, name) in ["DIRECTION", "TARGET"].into_iter().enumerate() {
        let sources = Arc::clone(sources);
        let failure = Arc::clone(failure);
        let block = Mutex::new(RowBlock::<ArrayValue>::new());
        columns.insert_generated_array(
            name,
            GeneratedArrayColumn::new(total_rows, move |row| {
                if failure.is_failed() {
                    return None;
                }
                let (seg_idx, segment, local_row) = sources.locate(row);
                let mut guard = block.lock().expect("pointing array block");
                match segment {
                    Segment::Gathered { gathered, terms } => {
                        guard.clear();
                        Some(gathered.direction(&gathered.rows[local_row], *terms))
                    }
                    Segment::Preserved(preserved) => {
                        if !preserved.has_column(name) {
                            return None;
                        }
                        match guard.take(seg_idx, local_row, || {
                            preserved.read_array_block(name, array_index, local_row)
                        }) {
                            Ok(value) => value,
                            Err(error) => {
                                failure.record(error);
                                None
                            }
                        }
                    }
                }
            }),
        );
    }
    columns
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
