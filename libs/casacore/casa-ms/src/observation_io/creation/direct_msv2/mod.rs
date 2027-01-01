// SPDX-License-Identifier: LGPL-3.0-or-later
//! Direct MSv2-to-MSv2 streaming for [`super::PaddingRows::Omitted`].
//!
//! Streams every physical MAIN row `0..N` of an MSv2 input in exact input row
//! order, bypassing dense padded `VisibilityBatch` assembly and `StoredWeights`
//! re-reads. When an input interleaves multiple cell shapes sharing a
//! correlation template and feed pair (for example ALMA multi-SPW tracks where
//! wide and narrow spectral windows alternate per baseline or integration),
//! each batch groups rows by shape into bounded [`ShapeSlot`]s so
//! `TileReadSession` reads each TSM hypercube sequentially without read-ahead
//! thrashing, while [`ShapeRun`] replays the slots into `StreamingTiledShapeWriter`
//! in exact physical MAIN row order.
//!
//! ## Memory counting law
//!
//! All working storage for one input is bounded by the `direct_buffer_bytes`
//! admitted by [`super::writing::admit`] (plus the single persistent
//! `TileReadSession` staging admitted alongside it):
//!
//! - Static metadata (`InputSpec`): `O(P)` in partition count `P`.
//! - Contiguous scalar-key pre-scan buffer (`KeyChunk`): capped at
//!   `MAX_KEY_CHUNK_ROWS` (`8192`) and `direct_buffer_bytes / 16` (`<= 664 KiB`).
//! - Reusable `InitialModel` template (`ModelCache`): `0` unless `MODEL_DATA`
//!   is synthesized, otherwise capped at `(direct_buffer_bytes / 8).min(1 MiB)`.
//! - Spectrum shape-probe scratch: `<= 4096` rows when spectrum columns exist.
//! - One (single-buffered) or two (double-buffered) [`DirectBatch`] buffers,
//!   each holding `slots` (`1..=MAX_MULTI_SHAPE_SLOTS`) pre-allocated
//!   [`ShapeSlot`]s sized from `available = direct_buffer_bytes - fixed_bytes`
//!   so that across all shapes simultaneously:
//!   `row_cap * scalar_and_small_bytes_per_row(slots) + slots * slot_elem_cap * elem_bytes <= per_batch_budget`
//!   with zero reallocations.
//!
//! Consequently, peak streaming heap is strictly `O(1)` in MAIN row count `N`
//! and never exceeds `direct_buffer_bytes`.

mod planner;
#[cfg(test)]
mod tests;

use std::sync::mpsc;

use casa_observation::{Correlation, ObservationError};
use casa_tables::{SelectedArray1DCellsMut, SelectedArray2DCellsMut, TileReadSession};
use num_complex::Complex32;

use planner::{InputSpec, MAX_KEY_CHUNK_ROWS, PhysicalRowPlanner, RunCompatKey};

use super::msv2_rows::{MainRows, RowMap, sigma, swap_correlation_hands};
use crate::initial_model_visibility;
use crate::observation_io::msv2::Msv2Observation;
use crate::observation_io::update::{request_error, storage};

/// Maximum single batch buffer size for double-buffered MSv2 streaming.
const MAX_DIRECT_BATCH_BYTES: usize = 32 << 20;

/// Minimum total input payload before spawning a scoped reader thread.
const MIN_DOUBLE_BUFFER_BYTES: usize = 2 << 20;

/// Maximum chunk size for the reusable `InitialModel` expansion buffer.
const MAX_MODEL_CHUNK_BYTES: usize = 1 << 20;

/// Maximum concurrent shape slots inside one multi-shape [`DirectBatch`].
pub(super) const MAX_MULTI_SHAPE_SLOTS: usize = 8;

/// Rows probed per call when distinguishing wholly undefined spectra from
/// mixed defined/undefined spectra.
const SHAPE_PROBE_CHUNK: usize = 4096;

/// Summary matching `lockstep::Read` for `CreationReport`.
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct DirectRead {
    pub(super) batches: usize,
    pub(super) samples: usize,
}

/// Reusable spectrum column payload for one shape slot (never dropped across
/// defined/undefined transitions so capacity stays fixed).
pub(super) struct SpectrumSlot {
    pub(super) defined: bool,
    pub(super) values: Vec<f32>,
}

/// One contiguous physical-order run referencing rows from [`DirectBatch::slots`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct ShapeRun {
    pub(super) slot: usize,
    pub(super) len: usize,
}

/// Per-shape payload buffers inside one [`DirectBatch`], pre-allocated once so
/// every TSM hypercube in an interleaved batch is read in a single sorted scan.
pub(super) struct ShapeSlot {
    pub(super) compat: RunCompatKey,
    pub(super) row_count: usize,
    pub(super) rows: Vec<usize>,
    pub(super) reversed: Vec<bool>,
    pub(super) any_reversed: bool,
    pub(super) groups: Vec<Vec<Complex32>>,
    pub(super) flags: Vec<bool>,
    pub(super) spectra: Vec<SpectrumSlot>,
    float_scratch: Vec<f32>,
}

impl ShapeSlot {
    fn with_capacity(
        row_cap: usize,
        elem_cap: usize,
        multi_slot: bool,
        spec: &InputSpec<'_>,
    ) -> Self {
        let rows_cap = if multi_slot { row_cap } else { 0 };
        let rev_cap = if multi_slot && spec.canonicalize {
            row_cap
        } else {
            0
        };
        let float_cap = if spec.any_float_data { elem_cap } else { 0 };
        let groups = (0..spec.group_columns.len())
            .map(|_| Vec::with_capacity(elem_cap))
            .collect();
        let spectra = spec
            .spectra_present
            .iter()
            .map(|&present| SpectrumSlot {
                defined: false,
                values: if present {
                    Vec::with_capacity(elem_cap)
                } else {
                    Vec::new()
                },
            })
            .collect();
        Self {
            compat: RunCompatKey::default(),
            row_count: 0,
            rows: Vec::with_capacity(rows_cap),
            reversed: Vec::with_capacity(rev_cap),
            any_reversed: false,
            groups,
            flags: Vec::with_capacity(elem_cap),
            spectra,
            float_scratch: Vec::with_capacity(float_cap),
        }
    }

    fn clear(&mut self) {
        self.compat = RunCompatKey::default();
        self.row_count = 0;
        self.rows.clear();
        self.reversed.clear();
        self.any_reversed = false;
        for group in &mut self.groups {
            group.clear();
        }
        self.flags.clear();
        for spectrum in &mut self.spectra {
            spectrum.defined = false;
            spectrum.values.clear();
        }
        self.float_scratch.clear();
    }
}

/// One batch of contiguous physical MSv2 MAIN rows, already scaled, remapped,
/// and canonicalized in exact input row order.
pub(super) struct DirectBatch {
    pub(super) compat: RunCompatKey,
    pub(super) active_slots: usize,
    pub(super) slots: Vec<ShapeSlot>,
    pub(super) runs: Vec<ShapeRun>,
    pub(super) rows: Vec<usize>,
    pub(super) antenna1: Vec<i32>,
    pub(super) antenna2: Vec<i32>,
    pub(super) field: Vec<i32>,
    pub(super) scan: Vec<i32>,
    pub(super) state: Vec<i32>,
    pub(super) data_description: Vec<i32>,
    pub(super) observation: Vec<i32>,
    pub(super) processor: Vec<i32>,
    pub(super) constant_data_description: Option<i32>,
    pub(super) constant_observation: Option<i32>,
    pub(super) constant_processor: Option<i32>,
    pub(super) constant_state: Option<i32>,
    pub(super) time: Vec<f64>,
    pub(super) centroid: Vec<f64>,
    pub(super) interval: Vec<f64>,
    pub(super) exposure: Vec<f64>,
    pub(super) row_flag: Vec<bool>,
    pub(super) reversed: Vec<bool>,
    pub(super) any_reversed: bool,
    pub(super) uvw: Vec<f64>,
    pub(super) weights: Vec<f32>,
    pub(super) sigmas: Vec<f32>,
}

impl DirectBatch {
    fn with_capacity(
        row_cap: usize,
        slot_elem_cap: usize,
        max_slots: usize,
        spec: &InputSpec<'_>,
    ) -> Self {
        let multi_cap = if spec.single_partition { 0 } else { row_cap };
        let state_cap = if !spec.single_partition || spec.any_per_row_state {
            row_cap
        } else {
            0
        };
        let reversed_cap = if spec.canonicalize { row_cap } else { 0 };
        let multi_slot = max_slots > 1;
        let runs_cap = if multi_slot { row_cap } else { 1 };
        let slots = (0..max_slots)
            .map(|_| ShapeSlot::with_capacity(row_cap, slot_elem_cap, multi_slot, spec))
            .collect();
        Self {
            compat: RunCompatKey::default(),
            active_slots: 0,
            slots,
            runs: Vec::with_capacity(runs_cap),
            rows: Vec::with_capacity(row_cap),
            antenna1: Vec::with_capacity(row_cap),
            antenna2: Vec::with_capacity(row_cap),
            field: Vec::with_capacity(row_cap),
            scan: Vec::with_capacity(row_cap),
            state: Vec::with_capacity(state_cap),
            data_description: Vec::with_capacity(multi_cap),
            observation: Vec::with_capacity(multi_cap),
            processor: Vec::with_capacity(multi_cap),
            constant_data_description: None,
            constant_observation: None,
            constant_processor: None,
            constant_state: None,
            time: Vec::with_capacity(row_cap),
            centroid: Vec::with_capacity(row_cap),
            interval: Vec::with_capacity(row_cap),
            exposure: Vec::with_capacity(row_cap),
            row_flag: Vec::with_capacity(row_cap),
            reversed: Vec::with_capacity(reversed_cap),
            any_reversed: false,
            uvw: Vec::with_capacity(row_cap.saturating_mul(3)),
            weights: Vec::with_capacity(row_cap.saturating_mul(spec.max_corr)),
            sigmas: Vec::with_capacity(row_cap.saturating_mul(spec.max_corr)),
        }
    }

    pub(super) fn clear(&mut self) {
        self.compat = RunCompatKey::default();
        for slot in &mut self.slots[..self.active_slots] {
            slot.clear();
        }
        self.active_slots = 0;
        self.runs.clear();
        self.rows.clear();
        self.antenna1.clear();
        self.antenna2.clear();
        self.field.clear();
        self.scan.clear();
        self.state.clear();
        self.data_description.clear();
        self.observation.clear();
        self.processor.clear();
        self.constant_data_description = None;
        self.constant_observation = None;
        self.constant_processor = None;
        self.constant_state = None;
        self.time.clear();
        self.centroid.clear();
        self.interval.clear();
        self.exposure.clear();
        self.row_flag.clear();
        self.reversed.clear();
        self.any_reversed = false;
        self.uvw.clear();
        self.weights.clear();
        self.sigmas.clear();
    }
}

/// Reusable bounded buffer for CASA's initial model visibilities, refilled
/// in place only when `(corr_signature, channels)` changes.
struct ModelCache {
    budget_bytes: usize,
    key: Option<(u16, usize)>,
    buffer: Vec<Complex32>,
}

impl ModelCache {
    fn new(budget_bytes: usize) -> Self {
        let cap = budget_bytes / size_of::<Complex32>();
        Self {
            budget_bytes,
            key: None,
            buffer: Vec::with_capacity(cap),
        }
    }

    fn slice_for(
        &mut self,
        corr_signature: u16,
        correlations: &[Correlation],
        channels: usize,
    ) -> &[Complex32] {
        if self.budget_bytes == 0 {
            return &[];
        }
        if self.key != Some((corr_signature, channels)) {
            self.buffer.clear();
            let cell = correlations.len().saturating_mul(channels);
            if cell > 0 {
                let row_bytes = cell.saturating_mul(size_of::<Complex32>()).max(1);
                let chunk_rows = (self.budget_bytes / row_bytes).max(1);
                let corr_len = correlations.len();
                self.buffer.extend(
                    correlations
                        .iter()
                        .map(|correlation| initial_model_visibility(correlation.casacore_code())),
                );
                for _ in 1..channels {
                    self.buffer.extend_from_within(..corr_len);
                }
                for _ in 1..chunk_rows {
                    self.buffer.extend_from_within(..cell);
                }
            }
            self.key = Some((corr_signature, channels));
        }
        &self.buffer
    }
}

/// Reads and transforms all array columns of one physical-order batch using a
/// persistent [`TileReadSession`].
fn read_and_transform(
    spec: &InputSpec<'_>,
    batch: &mut DirectBatch,
    session: &mut TileReadSession,
) -> Result<(), ObservationError> {
    let count = batch.rows.len();
    let corr = batch.compat.shape[0];
    let expected_row_elems = count
        .checked_mul(corr)
        .ok_or_else(|| request_error("direct batch correlation element count overflows"))?;
    let expected_uvw_elems = count
        .checked_mul(3)
        .ok_or_else(|| request_error("direct batch UVW element count overflows"))?;

    spec.main
        .column_accessor(spec.uvw_column)
        .map_err(storage)?
        .fill_array_cells_1d_typed_uncached_with_session(
            &batch.rows,
            SelectedArray1DCellsMut::Float64(&mut batch.uvw),
            session,
        )
        .map_err(storage)?;
    if batch.uvw.len() != expected_uvw_elems {
        return Err(request_error("stored UVW does not have shape [3]"));
    }
    spec.main
        .column_accessor("WEIGHT")
        .map_err(storage)?
        .fill_array_cells_1d_typed_uncached_with_session(
            &batch.rows,
            SelectedArray1DCellsMut::Float32(&mut batch.weights),
            session,
        )
        .map_err(storage)?;
    if batch.weights.len() != expected_row_elems {
        return Err(request_error(
            "stored WEIGHT does not have the partition's correlation count",
        ));
    }
    if spec.weight_scale != 1.0 {
        for value in &mut batch.weights {
            *value *= spec.weight_scale;
        }
    }
    if spec.has_sigma {
        spec.main
            .column_accessor("SIGMA")
            .map_err(storage)?
            .fill_array_cells_1d_typed_uncached_with_session(
                &batch.rows,
                SelectedArray1DCellsMut::Float32(&mut batch.sigmas),
                session,
            )
            .map_err(storage)?;
        if !batch.sigmas.is_empty() && batch.sigmas.len() != expected_row_elems {
            return Err(request_error(
                "stored uncertainty column does not have the batch's cell shape",
            ));
        }
    }
    if batch.sigmas.is_empty() {
        batch
            .sigmas
            .extend(batch.weights.iter().map(|&weight| sigma(weight)));
    } else if spec.inv_sqrt_scale != 1.0 {
        for value in &mut batch.sigmas {
            *value *= spec.inv_sqrt_scale;
        }
    }
    if batch.any_reversed {
        canonicalize_row_arrays(spec, batch);
    }

    let multi_slot = batch.slots.len() > 1;
    let active = batch.active_slots;
    for slot_idx in 0..active {
        read_and_transform_slot(
            spec,
            &mut batch.slots[slot_idx],
            multi_slot,
            &batch.rows,
            (&batch.reversed, batch.any_reversed),
            session,
        )?;
    }
    Ok(())
}

fn read_and_transform_slot(
    spec: &InputSpec<'_>,
    slot: &mut ShapeSlot,
    multi_slot: bool,
    batch_rows: &[usize],
    (batch_reversed, batch_any_reversed): (&[bool], bool),
    session: &mut TileReadSession,
) -> Result<(), ObservationError> {
    let rows: &[usize] = if multi_slot { &slot.rows } else { batch_rows };
    let (reversed, any_reversed): (&[bool], bool) = if multi_slot {
        (&slot.reversed, slot.any_reversed)
    } else {
        (batch_reversed, batch_any_reversed)
    };
    let [corr, channels] = slot.compat.shape;
    let cell = corr
        .checked_mul(channels)
        .ok_or_else(|| request_error("direct slot cell size overflows"))?;
    let expected_cell_elems = rows
        .len()
        .checked_mul(cell)
        .ok_or_else(|| request_error("direct slot element count overflows"))?;

    for (g_idx, &column) in spec.group_columns.iter().enumerate() {
        read_visibilities(
            spec,
            column,
            channels,
            rows,
            &mut slot.groups[g_idx],
            &mut slot.float_scratch,
            session,
        )?;
        if slot.groups[g_idx].len() != expected_cell_elems {
            return Err(request_error(format!(
                "stored {column} does not have the partition's cell shape"
            )));
        }
    }
    spec.main
        .column_accessor(spec.flag_column)
        .map_err(storage)?
        .fill_array_cells_2d_channel_range_typed_uncached_with_session(
            rows,
            0,
            channels,
            SelectedArray2DCellsMut::RowChannelBool(&mut slot.flags),
            session,
        )
        .map_err(storage)?
        .ok_or_else(|| request_error("undefined stored FLAG"))?;
    if slot.flags.len() != expected_cell_elems {
        return Err(request_error(
            "stored FLAG does not have the partition's cell shape",
        ));
    }
    read_slot_spectra(
        spec,
        &mut slot.spectra,
        rows,
        channels,
        expected_cell_elems,
        session,
    )?;
    if any_reversed {
        canonicalize_slot_arrays(
            spec,
            slot.compat,
            &mut slot.groups,
            &mut slot.flags,
            &mut slot.spectra,
            reversed,
        );
    }
    Ok(())
}

fn read_slot_spectra(
    spec: &InputSpec<'_>,
    spectra: &mut [SpectrumSlot],
    rows: &[usize],
    channels: usize,
    expected_cell_elems: usize,
    session: &mut TileReadSession,
) -> Result<(), ObservationError> {
    for (idx, (&name, &present)) in spec
        .spectra_names
        .iter()
        .zip(&spec.spectra_present)
        .enumerate()
    {
        let spectrum = &mut spectra[idx];
        spectrum.defined = false;
        spectrum.values.clear();
        if !present {
            continue;
        }
        let accessor = spec.main.column_accessor(name).map_err(storage)?;
        let filled = accessor
            .fill_array_cells_2d_channel_range_typed_uncached_with_session(
                rows,
                0,
                channels,
                SelectedArray2DCellsMut::RowChannelFloat32(&mut spectrum.values),
                session,
            )
            .map_err(storage)?;
        match filled {
            Some(_) => {
                if spectrum.values.len() != expected_cell_elems {
                    return Err(request_error(
                        "stored uncertainty column does not have the batch's cell shape",
                    ));
                }
                let factor = if name == "WEIGHT_SPECTRUM" {
                    spec.weight_scale
                } else {
                    spec.inv_sqrt_scale
                };
                if factor != 1.0 {
                    for value in &mut spectrum.values {
                        *value *= factor;
                    }
                }
                spectrum.defined = true;
            }
            None => {
                ensure_all_undefined(&accessor, rows)?;
                spectrum.values.clear();
            }
        }
    }
    Ok(())
}

fn read_visibilities(
    spec: &InputSpec<'_>,
    column: &str,
    channels: usize,
    rows: &[usize],
    dst: &mut Vec<Complex32>,
    float_scratch: &mut Vec<f32>,
    session: &mut TileReadSession,
) -> Result<(), ObservationError> {
    if column == "FLOAT_DATA" {
        float_scratch.clear();
        spec.main
            .column_accessor(column)
            .map_err(storage)?
            .fill_array_cells_2d_channel_range_typed_uncached_with_session(
                rows,
                0,
                channels,
                SelectedArray2DCellsMut::RowChannelFloat32(float_scratch),
                session,
            )
            .map_err(storage)?
            .ok_or_else(|| request_error("undefined stored FLOAT_DATA"))?;
        dst.clear();
        dst.extend(
            float_scratch
                .iter()
                .map(|&value| Complex32::new(value, 0.0)),
        );
        return Ok(());
    }
    spec.main
        .column_accessor(column)
        .map_err(storage)?
        .fill_array_cells_2d_channel_range_typed_uncached_with_session(
            rows,
            0,
            channels,
            SelectedArray2DCellsMut::RowChannelComplex32(dst),
            session,
        )
        .map_err(storage)?
        .ok_or_else(|| request_error(format!("undefined stored {column}")))?;
    Ok(())
}

fn ensure_all_undefined(
    accessor: &casa_tables::TableColumn<'_>,
    rows: &[usize],
) -> Result<(), ObservationError> {
    for chunk in rows.chunks(SHAPE_PROBE_CHUNK) {
        if accessor
            .array_shapes_uncached(chunk)
            .map_err(storage)?
            .iter()
            .any(Option::is_some)
        {
            return Err(request_error(
                "mixed defined/undefined uncertainty spectra are outside #939",
            ));
        }
    }
    Ok(())
}

fn canonicalize_row_arrays(spec: &InputSpec<'_>, batch: &mut DirectBatch) {
    let corr = batch.compat.shape[0];
    let order = spec.reverse_order(batch.compat.corr_signature, corr);
    for (row, &is_reversed) in batch.reversed.iter().enumerate() {
        if !is_reversed {
            continue;
        }
        debug_assert!(!order.is_empty(), "reversed row lacks correlation swap map");
        let uvw = &mut batch.uvw[row * 3..(row + 1) * 3];
        uvw[0] = -uvw[0];
        uvw[1] = -uvw[1];
        uvw[2] = -uvw[2];
        swap_correlation_hands(&mut batch.weights[row * corr..(row + 1) * corr], order);
        swap_correlation_hands(&mut batch.sigmas[row * corr..(row + 1) * corr], order);
    }
}

fn canonicalize_slot_arrays(
    spec: &InputSpec<'_>,
    compat: RunCompatKey,
    groups: &mut [Vec<Complex32>],
    flags: &mut [bool],
    spectra: &mut [SpectrumSlot],
    reversed: &[bool],
) {
    let [corr, channels] = compat.shape;
    let order = spec.reverse_order(compat.corr_signature, corr);
    let cell = corr.saturating_mul(channels);
    for (row, &is_reversed) in reversed.iter().enumerate() {
        if !is_reversed {
            continue;
        }
        debug_assert!(!order.is_empty(), "reversed row lacks correlation swap map");
        let start = row * cell;
        let end = start + cell;
        swap_correlation_hands(&mut flags[start..end], order);
        for group in groups.iter_mut() {
            let slice = &mut group[start..end];
            swap_correlation_hands(slice, order);
            for value in slice {
                *value = value.conj();
            }
        }
        for spectrum in spectra.iter_mut() {
            if spectrum.defined {
                swap_correlation_hands(&mut spectrum.values[start..end], order);
            }
        }
    }
}

/// Compute exact pre-allocated `(row_cap, slot_elem_cap, max_slots)` for one
/// [`DirectBatch`] such that
/// `row_cap * scalar_and_small_bytes(max_slots) + max_slots * slot_elem_cap * elem_bytes <= budget`
/// across all shapes of `spec`.
fn batch_capacities(spec: &InputSpec<'_>, budget: usize) -> (usize, usize, usize) {
    let e = spec.elem_bytes();
    let desired_slots = if spec.has_initial_model {
        1
    } else {
        spec.distinct_compat_count
    };
    let max_slots = if desired_slots > 1 {
        let min_multi = spec
            .scalar_and_small_bytes_per_row(desired_slots)
            .saturating_add(desired_slots.saturating_mul(spec.max_cell.saturating_mul(e)));
        // Enable multi-slot grouping only when each slot comfortably fits >= 2 widest rows.
        if min_multi.checked_mul(2).is_some_and(|need| budget >= need) {
            desired_slots
        } else {
            1
        }
    } else {
        1
    };
    let s = spec.scalar_and_small_bytes_per_row(max_slots).max(1);
    let min_elem_bytes = max_slots.saturating_mul(spec.max_cell.saturating_mul(e));
    let by_min_cell = budget / s.saturating_add(spec.min_cell.saturating_mul(e)).max(1);
    let by_max_cell = budget.saturating_sub(min_elem_bytes) / s;
    let row_cap = by_min_cell
        .min(by_max_cell)
        .max(1)
        .min(spec.total_rows.max(1));
    let elem_budget = budget.saturating_sub(row_cap.saturating_mul(s));
    let slot_elem_cap = (elem_budget / max_slots.saturating_mul(e).max(1))
        .max(spec.max_cell)
        .min(spec.total_cells.max(spec.max_cell));
    (row_cap, slot_elem_cap, max_slots)
}

/// Stream one entire MSv2 input directly into `main` in exact physical MAIN
/// row order (`0..N`), batching contiguous compatible-shape runs (and grouping
/// interleaved shapes into per-shape read slots when admitted memory allows)
/// with double-buffered read-ahead.
pub(super) fn stream_input(
    source: &Msv2Observation,
    map: &RowMap,
    main: &mut MainRows,
    (batch_bytes, direct_buffer_bytes): (usize, usize),
) -> Result<DirectRead, ObservationError> {
    let samples: usize = source
        .catalogue()
        .partition_ids()
        .into_iter()
        .map(|id| source.grid_view(id).cells.len())
        .sum();
    let total_rows = source.measurement_set().main_table().row_count();
    if total_rows == 0 {
        return Ok(DirectRead {
            batches: 0,
            samples,
        });
    }
    let spec = InputSpec::new(source, map, main)?;
    let spec_bytes = spec.held_bytes();
    let max_model_row_bytes = spec.max_cell.saturating_mul(size_of::<Complex32>());
    let model_budget = if spec.has_initial_model {
        (direct_buffer_bytes / 8)
            .min(MAX_MODEL_CHUNK_BYTES)
            .max(max_model_row_bytes)
    } else {
        0
    };
    let shape_probe_bytes = if spec.spectra_present.iter().any(|&p| p) {
        SHAPE_PROBE_CHUNK.min(total_rows)
            * (size_of::<Option<Vec<usize>>>() + 3 * size_of::<usize>())
    } else {
        0
    };
    let key_row_bytes = spec.key_chunk_row_bytes().max(1);
    let key_chunk_cap = ((direct_buffer_bytes / 16) / key_row_bytes)
        .clamp(1, MAX_KEY_CHUNK_ROWS)
        .min(total_rows);
    let key_chunk_bytes = key_chunk_cap.saturating_mul(key_row_bytes);
    let fixed_bytes = spec_bytes
        .saturating_add(model_budget)
        .saturating_add(shape_probe_bytes)
        .saturating_add(key_chunk_bytes);
    let available = direct_buffer_bytes.saturating_sub(fixed_bytes);
    let min_one = spec.max_row_bytes();
    let cap_one = batch_bytes.min(MAX_DIRECT_BATCH_BYTES).max(min_one);
    let (double_buffer, row_cap, slot_elem_cap, max_slots) =
        if min_one.checked_mul(2).is_some_and(|need| available >= need) {
            let half = (available / 2).min(cap_one);
            let (r_cap, e_cap, slots) = batch_capacities(&spec, half);
            let max_rows_widest = (e_cap / spec.max_cell.max(1)).min(r_cap).max(1);
            let use_double = total_rows > max_rows_widest
                && spec.total_payload_bytes() >= MIN_DOUBLE_BUFFER_BYTES;
            if use_double {
                (true, r_cap, e_cap, slots)
            } else {
                let (r1, e1, s1) = batch_capacities(&spec, available.min(cap_one));
                (false, r1, e1, s1)
            }
        } else {
            let (r1, e1, s1) = batch_capacities(&spec, available.min(cap_one));
            (false, r1, e1, s1)
        };
    let mut model_cache = ModelCache::new(model_budget);
    let caps = (row_cap, slot_elem_cap, max_slots, key_chunk_cap);
    let batches = if double_buffer {
        stream_double_buffered(&spec, main, &mut model_cache, caps)?
    } else {
        stream_single_buffered(&spec, main, &mut model_cache, caps)?
    };
    Ok(DirectRead { batches, samples })
}

fn push_batch(
    spec: &InputSpec<'_>,
    main: &mut MainRows,
    model_cache: &mut ModelCache,
    batch: &DirectBatch,
) -> Result<(), ObservationError> {
    let model_buf = if spec.has_initial_model {
        let sig = batch.compat.corr_signature;
        model_cache.slice_for(
            sig,
            spec.corr_templates[sig as usize],
            batch.compat.shape[1],
        )
    } else {
        &[]
    };
    main.push_direct(&spec.columns, batch, model_buf)
}

fn stream_single_buffered(
    spec: &InputSpec<'_>,
    main: &mut MainRows,
    model_cache: &mut ModelCache,
    caps: (usize, usize, usize, usize),
) -> Result<usize, ObservationError> {
    let (row_cap, slot_elem_cap, max_slots, _) = caps;
    let mut planner = PhysicalRowPlanner::new(spec, caps);
    let mut batch = DirectBatch::with_capacity(row_cap, slot_elem_cap, max_slots, spec);
    let mut session = TileReadSession::new();
    let mut batches = 0usize;
    while planner.fill_next(&mut batch)? > 0 {
        read_and_transform(spec, &mut batch, &mut session)?;
        push_batch(spec, main, model_cache, &batch)?;
        batches += 1;
    }
    Ok(batches)
}

fn stream_double_buffered(
    spec: &InputSpec<'_>,
    main: &mut MainRows,
    model_cache: &mut ModelCache,
    caps: (usize, usize, usize, usize),
) -> Result<usize, ObservationError> {
    let (row_cap, slot_elem_cap, max_slots, _) = caps;
    let (ready_tx, ready_rx) = mpsc::sync_channel::<Result<DirectBatch, ObservationError>>(2);
    let (free_tx, free_rx) = mpsc::sync_channel::<DirectBatch>(2);
    let _ = free_tx.send(DirectBatch::with_capacity(
        row_cap,
        slot_elem_cap,
        max_slots,
        spec,
    ));
    let _ = free_tx.send(DirectBatch::with_capacity(
        row_cap,
        slot_elem_cap,
        max_slots,
        spec,
    ));
    std::thread::scope(|scope| {
        let reader = scope.spawn(move || {
            let mut planner = PhysicalRowPlanner::new(spec, caps);
            let mut session = TileReadSession::new();
            while let Ok(mut batch) = free_rx.recv() {
                match planner.fill_next(&mut batch) {
                    Ok(0) => break,
                    Ok(_) => match read_and_transform(spec, &mut batch, &mut session) {
                        Ok(()) => {
                            if ready_tx.send(Ok(batch)).is_err() {
                                break;
                            }
                        }
                        Err(error) => {
                            let _ = ready_tx.send(Err(error));
                            break;
                        }
                    },
                    Err(error) => {
                        let _ = ready_tx.send(Err(error));
                        break;
                    }
                }
            }
        });
        let write_result = (|| -> Result<usize, ObservationError> {
            let mut batches = 0usize;
            while let Ok(message) = ready_rx.recv() {
                let batch = message?;
                push_batch(spec, main, model_cache, &batch)?;
                batches += 1;
                let _ = free_tx.send(batch);
            }
            Ok(batches)
        })();
        drop(free_tx);
        drop(ready_rx);
        reader.join().expect("direct MSv2 reader thread panicked");
        write_result
    })
}

#[cfg(test)]
mod unit_tests {
    use casa_observation::Correlation;
    use num_complex::Complex32;

    use super::ModelCache;
    use crate::initial_model_visibility;

    #[test]
    fn model_cache_handles_zero_cell_and_tiles_multi_row_template() {
        let corrs = [
            Correlation::XX,
            Correlation::XY,
            Correlation::YX,
            Correlation::YY,
        ];
        let mut cache = ModelCache::new(1 << 20);
        // Zero channels must return empty immediately without spinning.
        assert!(cache.slice_for(0, &corrs, 0).is_empty());
        assert!(cache.slice_for(1, &[], 8).is_empty());

        // Non-zero cell tiles exact initial_model_visibility across channels and rows.
        let mut small = ModelCache::new(4 * 2 * size_of::<Complex32>() * 3);
        let slice = small.slice_for(0, &corrs, 2);
        assert_eq!(slice.len(), 24);
        let expected_chan = corrs.map(|c| initial_model_visibility(c.casacore_code()));
        let (chunks, remainder) = slice.as_chunks::<4>();
        assert!(remainder.is_empty());
        for chunk in chunks {
            assert_eq!(chunk, &expected_chan);
        }
    }
}
