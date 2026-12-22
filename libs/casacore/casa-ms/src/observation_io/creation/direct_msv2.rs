// SPDX-License-Identifier: LGPL-3.0-or-later
//! Direct MSv2-to-MSv2 streaming for [`super::PaddingRows::Omitted`].
//!
//! Bypasses dense padded `VisibilityBatch` assembly, `StoredWeights` re-reads,
//! and `source_order` re-sorting by reading physical MAIN rows directly from
//! the partition's opening [`GridView`] in exact output order (ascending
//! `TIME` block, ascending physical MAIN row within each time block) using a
//! persistent [`TileReadSession`]. When the admitted buffer budget holds two
//! batches and the partition spans multiple batches above
//! [`MIN_DOUBLE_BUFFER_BYTES`], a scoped reader thread fills batch `N + 1`
//! (including scaling and baseline-reversal transforms) while the writer
//! thread pushes batch `N` into [`MainRows`].

use std::sync::mpsc;

use casa_core::measures::MjdHighPrec;
use casa_observation::{Correlation, ObservationError, PartitionId};
use casa_tables::{
    RequiredScalarColumnDestination, RequiredScalarColumnValuesMut, SelectedArray1DCellsMut,
    SelectedArray2DCellsMut, Table, TileReadSession,
};
use num_complex::Complex32;

use super::msv2_rows::{
    BaselineOrder, ColumnSource, MainRows, Placement, RowMap, StateIds, sigma,
    swap_correlation_hands,
};
use crate::initial_model_visibility;
use crate::observation_io::msv2::{GridView, Msv2Observation, NO_GRID_ROW};
use crate::observation_io::update::{request_error, storage};

/// Maximum single batch buffer size for double-buffered MSv2 streaming.
const MAX_DIRECT_BATCH_BYTES: usize = 32 << 20;

/// Minimum total partition payload before spawning a scoped reader thread.
const MIN_DOUBLE_BUFFER_BYTES: usize = 2 << 20;

/// Maximum chunk size for the temporary `InitialModel` expansion buffer.
const MAX_MODEL_CHUNK_BYTES: usize = 1 << 20;

/// Rows probed per call when distinguishing wholly undefined spectra from
/// mixed defined/undefined spectra.
const SHAPE_PROBE_CHUNK: usize = 4096;

/// Summary matching `lockstep::Read` for `CreationReport`.
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct DirectRead {
    pub(super) batches: usize,
    pub(super) samples: usize,
}

/// Spectrum column payload for one direct batch.
pub(super) enum SpectrumBatch {
    Defined(Vec<f32>),
    AllUndefined,
}

/// One batch of physical MSv2 MAIN rows, already scaled, remapped, and
/// canonicalized in exact output row order.
pub(super) struct DirectBatch {
    pub(super) rows: Vec<usize>,
    pub(super) antenna1: Vec<i32>,
    pub(super) antenna2: Vec<i32>,
    pub(super) field: Vec<i32>,
    pub(super) scan: Vec<i32>,
    pub(super) state: Vec<i32>,
    pub(super) time: Vec<f64>,
    pub(super) centroid: Vec<f64>,
    pub(super) interval: Vec<f64>,
    pub(super) exposure: Vec<f64>,
    pub(super) row_flag: Vec<bool>,
    pub(super) reversed: Vec<bool>,
    pub(super) any_reversed: bool,
    pub(super) groups: Vec<Vec<Complex32>>,
    pub(super) flags: Vec<bool>,
    pub(super) uvw: Vec<f64>,
    pub(super) weights: Vec<f32>,
    pub(super) sigmas: Vec<f32>,
    pub(super) spectra: Vec<SpectrumBatch>,
    float_scratch: Vec<f32>,
}

impl DirectBatch {
    fn with_capacity(max_rows: usize, spec: &PartitionSpec<'_>) -> Self {
        let corr = spec.shape[0];
        let cell = spec.cell;
        let elems = max_rows.saturating_mul(cell);
        let state_cap = if spec.per_row_state { max_rows } else { 0 };
        let reversed_cap = if spec.canonicalize { max_rows } else { 0 };
        let float_cap = if spec.any_float_data { elems } else { 0 };
        let groups = (0..spec.group_columns.len())
            .map(|_| Vec::with_capacity(elems))
            .collect();
        let spectra = spec
            .spectra_present
            .iter()
            .map(|&present| {
                if present {
                    SpectrumBatch::Defined(Vec::with_capacity(elems))
                } else {
                    SpectrumBatch::AllUndefined
                }
            })
            .collect();
        Self {
            rows: Vec::with_capacity(max_rows),
            antenna1: Vec::with_capacity(max_rows),
            antenna2: Vec::with_capacity(max_rows),
            field: Vec::with_capacity(max_rows),
            scan: Vec::with_capacity(max_rows),
            state: Vec::with_capacity(state_cap),
            time: Vec::with_capacity(max_rows),
            centroid: Vec::with_capacity(max_rows),
            interval: Vec::with_capacity(max_rows),
            exposure: Vec::with_capacity(max_rows),
            row_flag: Vec::with_capacity(max_rows),
            reversed: Vec::with_capacity(reversed_cap),
            any_reversed: false,
            groups,
            flags: Vec::with_capacity(elems),
            uvw: Vec::with_capacity(max_rows.saturating_mul(3)),
            weights: Vec::with_capacity(max_rows.saturating_mul(corr)),
            sigmas: Vec::with_capacity(max_rows.saturating_mul(corr)),
            spectra,
            float_scratch: Vec::with_capacity(float_cap),
        }
    }

    fn clear(&mut self) {
        self.rows.clear();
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
        self.reversed.clear();
        self.any_reversed = false;
        for group in &mut self.groups {
            group.clear();
        }
        self.flags.clear();
        self.uvw.clear();
        self.weights.clear();
        self.sigmas.clear();
        for spectrum in &mut self.spectra {
            if let SpectrumBatch::Defined(values) = spectrum {
                values.clear();
            }
        }
        self.float_scratch.clear();
    }
}

/// Static column and scaling plan for one input MSv2 partition.
struct PartitionSpec<'a> {
    main: &'a Table,
    map: &'a RowMap,
    placement: &'a Placement,
    shape: [usize; 2],
    cell: usize,
    per_row_state: bool,
    canonicalize: bool,
    reverse_order: &'a [u8],
    group_columns: Vec<&'a str>,
    flag_column: &'a str,
    uvw_column: &'a str,
    any_float_data: bool,
    has_sigma: bool,
    spectra_names: &'a [&'static str],
    spectra_present: Vec<bool>,
    weight_scale: f32,
    inv_sqrt_scale: f32,
}

impl<'a> PartitionSpec<'a> {
    fn new(
        source: &'a Msv2Observation,
        id: PartitionId,
        map: &'a RowMap,
        placement: &'a Placement,
        spectra_names: &'a [&'static str],
    ) -> Result<Self, ObservationError> {
        let entry = source.catalogue().partition(id);
        debug_assert_eq!(entry.time_origin, MjdHighPrec::new(0.0, 0.0));
        let shape = [entry.correlations.len(), entry.frequencies_hz.len()];
        let cell = shape[0].saturating_mul(shape[1]);
        let main = source.measurement_set().main_table();
        let schema = main.schema();
        let has_column = |name: &str| schema.is_some_and(|s| s.contains_column(name));
        let mut group_columns = Vec::with_capacity(placement.groups.len());
        for name in &placement.groups {
            let (_, group) = entry
                .data_group(name)
                .ok_or_else(|| request_error(format!("partition lacks data group {name}")))?;
            group_columns.push(group.visibilities.as_str());
        }
        let (_, first_group) = entry
            .data_group(&placement.groups[0])
            .ok_or_else(|| request_error("partition lacks its first data group"))?;
        let any_float_data = group_columns.contains(&"FLOAT_DATA");
        let spectra_present = spectra_names.iter().map(|&name| has_column(name)).collect();
        let reverse_order = placement
            .reversed
            .as_ref()
            .map_or(&[][..], |order| &order[..shape[0]]);
        Ok(Self {
            main,
            map,
            placement,
            shape,
            cell,
            per_row_state: matches!(placement.state, StateIds::PerRow(_)),
            canonicalize: map.baseline_order == BaselineOrder::Canonicalize,
            reverse_order,
            group_columns,
            flag_column: first_group.flags.as_str(),
            uvw_column: first_group.uvw.as_str(),
            any_float_data,
            has_sigma: has_column("SIGMA"),
            spectra_names,
            spectra_present,
            weight_scale: map.weight_scale,
            inv_sqrt_scale: 1.0 / map.weight_scale.sqrt(),
        })
    }

    fn per_row_bytes(&self) -> usize {
        let corr = self.shape[0];
        let cell = self.cell;
        let scalars = size_of::<usize>()
            + 4 * size_of::<i32>()
            + usize::from(self.per_row_state) * size_of::<i32>()
            + 4 * size_of::<f64>()
            + size_of::<bool>()
            + usize::from(self.canonicalize) * size_of::<bool>();
        let small_arrays = 3 * size_of::<f64>() + 2 * corr * size_of::<f32>();
        let vis_bytes = self.group_columns.len() * cell * size_of::<Complex32>();
        let flag_bytes = cell * size_of::<bool>();
        let float_bytes = usize::from(self.any_float_data) * cell * size_of::<f32>();
        let spectra_count = self.spectra_present.iter().filter(|&&p| p).count();
        let spectra_bytes = spectra_count * cell * size_of::<f32>();
        (scalars + small_arrays + vis_bytes + flag_bytes + float_bytes + spectra_bytes).max(1)
    }
}

/// Yields physical MAIN rows in exact `source_order`: ascending `TIME` block,
/// ascending physical row index within each block.
struct GridRowPlanner<'a> {
    grid: GridView<'a>,
    map: &'a RowMap,
    scan_offset: i32,
    canonicalize: bool,
    next_time: usize,
    pending: Vec<(u32, u32)>,
    pending_pos: usize,
    pending_time: usize,
}

impl<'a> GridRowPlanner<'a> {
    fn new(grid: GridView<'a>, map: &'a RowMap, scan_offset: i32, canonicalize: bool) -> Self {
        Self {
            pending: Vec::with_capacity(grid.baselines.len()),
            grid,
            map,
            scan_offset,
            canonicalize,
            next_time: 0,
            pending_pos: 0,
            pending_time: 0,
        }
    }

    fn fill_next(&mut self, batch: &mut DirectBatch, max_rows: usize) -> usize {
        batch.clear();
        while batch.rows.len() < max_rows {
            if self.pending_pos >= self.pending.len() {
                if self.next_time >= self.grid.times_s.len() {
                    break;
                }
                let t = self.next_time;
                self.next_time += 1;
                let width = self.grid.baselines.len();
                let row_cells = &self.grid.cells[t * width..(t + 1) * width];
                self.pending.clear();
                let mut sorted = true;
                let mut prev = 0u32;
                for (b, &row) in row_cells.iter().enumerate() {
                    if row != NO_GRID_ROW {
                        sorted &= row >= prev;
                        prev = row;
                        self.pending.push((row, b as u32));
                    }
                }
                if self.pending.is_empty() {
                    continue;
                }
                if !sorted {
                    self.pending.sort_unstable_by_key(|&(row, _)| row);
                }
                self.pending_pos = 0;
                self.pending_time = t;
            }
            let t = self.pending_time;
            let field = self.map.fields[self.grid.field_per_time[t].0 as usize];
            let scan = self.map.scans[self.grid.scan_per_time[t].0 as usize] + self.scan_offset;
            let time = self.grid.times_s[t];
            let take = (self.pending.len() - self.pending_pos).min(max_rows - batch.rows.len());
            let slice = &self.pending[self.pending_pos..self.pending_pos + take];
            for &(row, b) in slice {
                let (baseline, reversed) = self.map.baseline(self.grid.baselines[b as usize]);
                batch.rows.push(row as usize);
                batch.antenna1.push(baseline.antenna1.0 as i32);
                batch.antenna2.push(baseline.antenna2.0 as i32);
                batch.field.push(field);
                batch.scan.push(scan);
                batch.time.push(time);
                if self.canonicalize {
                    batch.reversed.push(reversed);
                    batch.any_reversed |= reversed;
                }
            }
            self.pending_pos += take;
        }
        batch.rows.len()
    }
}

/// Reads and transforms one batch directly from MAIN using a persistent
/// [`TileReadSession`].
fn read_and_transform(
    spec: &PartitionSpec<'_>,
    batch: &mut DirectBatch,
    session: &mut TileReadSession,
) -> Result<(), ObservationError> {
    let count = batch.rows.len();
    let corr = spec.shape[0];
    let channels = spec.shape[1];
    let cell = spec.cell;
    let expected_cell_elems = count * cell;
    let expected_row_elems = count * corr;

    read_scalars(spec, batch)?;
    for (g_idx, &column) in spec.group_columns.iter().enumerate() {
        read_visibilities(
            spec,
            column,
            &batch.rows,
            &mut batch.groups[g_idx],
            &mut batch.float_scratch,
            session,
        )?;
        if batch.groups[g_idx].len() != expected_cell_elems {
            return Err(request_error(format!(
                "stored {column} does not have the partition's cell shape"
            )));
        }
    }
    spec.main
        .column_accessor(spec.flag_column)
        .map_err(storage)?
        .fill_array_cells_2d_channel_range_typed_uncached_with_session(
            &batch.rows,
            0,
            channels,
            SelectedArray2DCellsMut::RowChannelBool(&mut batch.flags),
            session,
        )
        .map_err(storage)?
        .ok_or_else(|| request_error("undefined stored FLAG"))?;
    if batch.flags.len() != expected_cell_elems {
        return Err(request_error(
            "stored FLAG does not have the partition's cell shape",
        ));
    }
    spec.main
        .column_accessor(spec.uvw_column)
        .map_err(storage)?
        .fill_array_cells_1d_typed_uncached_with_session(
            &batch.rows,
            SelectedArray1DCellsMut::Float64(&mut batch.uvw),
            session,
        )
        .map_err(storage)?;
    if batch.uvw.len() != count * 3 {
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
    for (idx, (&name, &present)) in spec
        .spectra_names
        .iter()
        .zip(&spec.spectra_present)
        .enumerate()
    {
        if !present {
            batch.spectra[idx] = SpectrumBatch::AllUndefined;
            continue;
        }
        let mut values =
            match std::mem::replace(&mut batch.spectra[idx], SpectrumBatch::AllUndefined) {
                SpectrumBatch::Defined(values) => values,
                SpectrumBatch::AllUndefined => Vec::with_capacity(expected_cell_elems),
            };
        values.clear();
        let accessor = spec.main.column_accessor(name).map_err(storage)?;
        let filled = accessor
            .fill_array_cells_2d_channel_range_typed_uncached_with_session(
                &batch.rows,
                0,
                channels,
                SelectedArray2DCellsMut::RowChannelFloat32(&mut values),
                session,
            )
            .map_err(storage)?;
        match filled {
            Some(_) => {
                if values.len() != expected_cell_elems {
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
                    for value in &mut values {
                        *value *= factor;
                    }
                }
                batch.spectra[idx] = SpectrumBatch::Defined(values);
            }
            None => {
                ensure_all_undefined(&accessor, &batch.rows)?;
                values.clear();
                batch.spectra[idx] = SpectrumBatch::AllUndefined;
            }
        }
    }
    if batch.any_reversed {
        canonicalize_reversed(spec, batch);
    }
    Ok(())
}

fn read_scalars(spec: &PartitionSpec<'_>, batch: &mut DirectBatch) -> Result<(), ObservationError> {
    let count = batch.rows.len();
    let mut destinations = Vec::with_capacity(5);
    destinations.push(RequiredScalarColumnDestination::new(
        "FLAG_ROW",
        RequiredScalarColumnValuesMut::Bool(&mut batch.row_flag),
    ));
    destinations.push(RequiredScalarColumnDestination::new(
        "TIME_CENTROID",
        RequiredScalarColumnValuesMut::Float64(&mut batch.centroid),
    ));
    destinations.push(RequiredScalarColumnDestination::new(
        "INTERVAL",
        RequiredScalarColumnValuesMut::Float64(&mut batch.interval),
    ));
    destinations.push(RequiredScalarColumnDestination::new(
        "EXPOSURE",
        RequiredScalarColumnValuesMut::Float64(&mut batch.exposure),
    ));
    if spec.per_row_state {
        destinations.push(RequiredScalarColumnDestination::new(
            "STATE_ID",
            RequiredScalarColumnValuesMut::Int32(&mut batch.state),
        ));
    }
    spec.main
        .required_scalar_columns_for_rows_into(&batch.rows, &mut destinations)
        .map_err(storage)?;
    if batch.row_flag.len() != count
        || batch.centroid.len() != count
        || batch.interval.len() != count
        || batch.exposure.len() != count
        || (spec.per_row_state && batch.state.len() != count)
    {
        return Err(request_error(
            "stored scalar columns do not match the batch's row count",
        ));
    }
    if spec.per_row_state {
        for state in &mut batch.state {
            *state = usize::try_from(*state)
                .ok()
                .and_then(|index| spec.map.states.get(index))
                .copied()
                .unwrap_or(-1);
        }
    }
    Ok(())
}

fn read_visibilities(
    spec: &PartitionSpec<'_>,
    column: &str,
    rows: &[usize],
    dst: &mut Vec<Complex32>,
    float_scratch: &mut Vec<f32>,
    session: &mut TileReadSession,
) -> Result<(), ObservationError> {
    let channels = spec.shape[1];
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

fn canonicalize_reversed(spec: &PartitionSpec<'_>, batch: &mut DirectBatch) {
    let order = spec.reverse_order;
    let corr = spec.shape[0];
    let cell = spec.cell;
    for (row, &is_reversed) in batch.reversed.iter().enumerate() {
        if !is_reversed {
            continue;
        }
        let uvw = &mut batch.uvw[row * 3..(row + 1) * 3];
        uvw[0] = -uvw[0];
        uvw[1] = -uvw[1];
        uvw[2] = -uvw[2];
        swap_correlation_hands(&mut batch.weights[row * corr..(row + 1) * corr], order);
        swap_correlation_hands(&mut batch.sigmas[row * corr..(row + 1) * corr], order);
        let start = row * cell;
        let end = start + cell;
        swap_correlation_hands(&mut batch.flags[start..end], order);
        for group in &mut batch.groups {
            let slice = &mut group[start..end];
            swap_correlation_hands(slice, order);
            for value in slice {
                *value = value.conj();
            }
        }
        for spectrum in &mut batch.spectra {
            if let SpectrumBatch::Defined(values) = spectrum {
                swap_correlation_hands(&mut values[start..end], order);
            }
        }
    }
}

fn build_model_buffer(
    correlations: &[Correlation],
    channels: usize,
    budget_bytes: usize,
) -> Vec<Complex32> {
    let cell = correlations.len().saturating_mul(channels);
    let row_bytes = cell.saturating_mul(size_of::<Complex32>()).max(1);
    let chunk_rows = (budget_bytes.min(MAX_MODEL_CHUNK_BYTES) / row_bytes).max(1);
    let mut buffer = Vec::with_capacity(chunk_rows.saturating_mul(cell));
    for _ in 0..chunk_rows {
        for _ in 0..channels {
            buffer.extend(
                correlations
                    .iter()
                    .map(|correlation| initial_model_visibility(correlation.casacore_code())),
            );
        }
    }
    buffer
}

/// Stream one MSv2 partition directly into `main` in exact source-row order
/// with double-buffered read-ahead when admitted memory allows it.
pub(super) fn stream_partition(
    source: &Msv2Observation,
    id: PartitionId,
    (map, placement): (&RowMap, &Placement),
    main: &mut MainRows,
    (batch_bytes, direct_buffer_bytes): (usize, usize),
) -> Result<DirectRead, ObservationError> {
    let grid = source.grid_view(id);
    let samples = grid.cells.len();
    if grid.rows == 0 {
        return Ok(DirectRead {
            batches: 0,
            samples,
        });
    }
    let spectra_names: Vec<&'static str> = main.spectra_names().to_vec();
    let spec = PartitionSpec::new(source, id, map, placement, &spectra_names)?;
    let has_initial_model = placement.columns.contains(&ColumnSource::InitialModel);
    let model_row_bytes = spec.cell.saturating_mul(size_of::<Complex32>());
    let pending_bytes = grid.baselines.len().saturating_mul(size_of::<(u32, u32)>());
    let model_budget = if has_initial_model {
        direct_buffer_bytes
            .saturating_sub(pending_bytes)
            .min(MAX_MODEL_CHUNK_BYTES)
            .max(model_row_bytes)
    } else {
        0
    };
    let shape_probe_bytes = if spec.spectra_present.iter().any(|&p| p) {
        SHAPE_PROBE_CHUNK.min(grid.rows)
            * (size_of::<Option<Vec<usize>>>() + 3 * size_of::<usize>())
    } else {
        0
    };
    let fixed_bytes = pending_bytes
        .saturating_add(model_budget)
        .saturating_add(shape_probe_bytes);
    let available = direct_buffer_bytes.saturating_sub(fixed_bytes);
    let per_row = spec.per_row_bytes();
    let cap_one = batch_bytes.min(MAX_DIRECT_BATCH_BYTES).max(per_row);
    let (double_buffer, max_rows) = if available >= per_row.saturating_mul(2) {
        let half = (available / 2).min(cap_one);
        let rows = (half / per_row).clamp(1, grid.rows);
        let total_bytes = grid.rows.saturating_mul(per_row);
        (
            grid.rows > rows && total_bytes >= MIN_DOUBLE_BUFFER_BYTES,
            rows,
        )
    } else {
        let one = available.min(cap_one);
        (false, (one / per_row).clamp(1, grid.rows))
    };
    let mut model_buf = if has_initial_model {
        build_model_buffer(
            &source.catalogue().partition(id).correlations,
            spec.shape[1],
            model_budget,
        )
    } else {
        Vec::new()
    };
    let batches = if double_buffer {
        stream_double_buffered(grid, &spec, main, &mut model_buf, max_rows)?
    } else {
        stream_single_buffered(grid, &spec, main, &mut model_buf, max_rows)?
    };
    Ok(DirectRead { batches, samples })
}

fn stream_single_buffered(
    grid: GridView<'_>,
    spec: &PartitionSpec<'_>,
    main: &mut MainRows,
    model_buf: &mut [Complex32],
    max_rows: usize,
) -> Result<usize, ObservationError> {
    let mut planner = GridRowPlanner::new(
        grid,
        spec.map,
        spec.placement.scan_offset,
        spec.canonicalize,
    );
    let mut batch = DirectBatch::with_capacity(max_rows, spec);
    let mut session = TileReadSession::new();
    let mut batches = 0usize;
    while planner.fill_next(&mut batch, max_rows) > 0 {
        read_and_transform(spec, &mut batch, &mut session)?;
        main.push_direct(spec.placement, spec.shape, &batch, model_buf)?;
        batches += 1;
    }
    Ok(batches)
}

fn stream_double_buffered(
    grid: GridView<'_>,
    spec: &PartitionSpec<'_>,
    main: &mut MainRows,
    model_buf: &mut [Complex32],
    max_rows: usize,
) -> Result<usize, ObservationError> {
    let (ready_tx, ready_rx) = mpsc::sync_channel::<Result<DirectBatch, ObservationError>>(2);
    let (free_tx, free_rx) = mpsc::sync_channel::<DirectBatch>(2);
    let _ = free_tx.send(DirectBatch::with_capacity(max_rows, spec));
    let _ = free_tx.send(DirectBatch::with_capacity(max_rows, spec));
    std::thread::scope(|scope| {
        let reader = scope.spawn(move || {
            let mut planner = GridRowPlanner::new(
                grid,
                spec.map,
                spec.placement.scan_offset,
                spec.canonicalize,
            );
            let mut session = TileReadSession::new();
            while let Ok(mut batch) = free_rx.recv() {
                if planner.fill_next(&mut batch, max_rows) == 0 {
                    break;
                }
                match read_and_transform(spec, &mut batch, &mut session) {
                    Ok(()) => {
                        if ready_tx.send(Ok(batch)).is_err() {
                            break;
                        }
                    }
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
                main.push_direct(spec.placement, spec.shape, &batch, model_buf)?;
                batches += 1;
                let _ = free_tx.send(batch);
            }
            Ok(batches)
        })();
        // Drop both endpoints before joining so the reader thread cannot block.
        drop(free_tx);
        drop(ready_rx);
        reader.join().expect("direct MSv2 reader thread panicked");
        write_result
    })
}

#[cfg(test)]
mod tests {
    use casa_observation::{AntennaId, FieldId, OrderedBaseline, ScanId};

    use super::*;

    fn test_row_map(antennas: Vec<i32>, baseline_order: BaselineOrder) -> RowMap {
        RowMap {
            antennas,
            fields: vec![10, 20],
            scans: vec![1, 2],
            states: vec![3],
            partitions: Vec::new(),
            weight_scale: 1.0,
            baseline_order,
        }
    }

    #[test]
    fn grid_row_planner_matches_source_order_and_splits_mid_integration() {
        let times = [100.0, 200.0];
        let fields = [FieldId(0), FieldId(1)];
        let scans = [ScanId(0), ScanId(1)];
        let baselines = [
            OrderedBaseline {
                antenna1: AntennaId(0),
                antenna2: AntennaId(0),
            },
            OrderedBaseline {
                antenna1: AntennaId(0),
                antenna2: AntennaId(1),
            },
            OrderedBaseline {
                antenna1: AntennaId(1),
                antenna2: AntennaId(1),
            },
        ];
        // Time 0 has rows [4, 6, 5] -> sorted [4, 5, 6].
        // Time 1 has rows [0, NO_GRID_ROW, 1] -> sorted [0, 1].
        let cells = [4, 6, 5, 0, NO_GRID_ROW, 1];
        let grid = GridView {
            times_s: &times,
            field_per_time: &fields,
            scan_per_time: &scans,
            baselines: &baselines,
            cells: &cells,
            rows: 5,
        };
        let map = test_row_map(vec![1, 0], BaselineOrder::Canonicalize);
        let mut planner = GridRowPlanner::new(grid, &map, 5, true);
        let mut batch = DirectBatch {
            rows: Vec::new(),
            antenna1: Vec::new(),
            antenna2: Vec::new(),
            field: Vec::new(),
            scan: Vec::new(),
            state: Vec::new(),
            time: Vec::new(),
            centroid: Vec::new(),
            interval: Vec::new(),
            exposure: Vec::new(),
            row_flag: Vec::new(),
            reversed: Vec::new(),
            any_reversed: false,
            groups: Vec::new(),
            flags: Vec::new(),
            uvw: Vec::new(),
            weights: Vec::new(),
            sigmas: Vec::new(),
            spectra: Vec::new(),
            float_scratch: Vec::new(),
        };

        let mut seen = Vec::new();
        while planner.fill_next(&mut batch, 2) > 0 {
            for i in 0..batch.rows.len() {
                seen.push((
                    batch.rows[i],
                    batch.time[i],
                    batch.field[i],
                    batch.scan[i],
                    batch.antenna1[i],
                    batch.antenna2[i],
                    batch.reversed[i],
                ));
            }
        }
        assert_eq!(
            seen,
            vec![
                (4, 100.0, 10, 6, 1, 1, false),
                (5, 100.0, 10, 6, 0, 0, false),
                (6, 100.0, 10, 6, 0, 1, true),
                (0, 200.0, 20, 7, 1, 1, false),
                (1, 200.0, 20, 7, 0, 0, false),
            ]
        );
    }

    #[test]
    fn canonicalize_reversed_transforms_all_payloads() {
        let map = test_row_map(vec![1, 0], BaselineOrder::Canonicalize);
        let mut reversed = [0u8; Correlation::ALL.len()];
        reversed[..4].copy_from_slice(&[0, 2, 1, 3]);
        let placement = Placement {
            output: 0,
            state: StateIds::One(-1),
            processor: -1,
            scan_offset: 0,
            groups: vec!["base".into()],
            columns: vec![ColumnSource::Group(0)],
            reversed: Some(reversed),
        };
        let dummy = crate::MeasurementSet::create_memory(crate::MeasurementSetBuilder::new())
            .expect("empty ms");
        let spec = PartitionSpec {
            main: dummy.main_table(),
            map: &map,
            placement: &placement,
            shape: [4, 2],
            cell: 8,
            per_row_state: false,
            canonicalize: true,
            reverse_order: &[0, 2, 1, 3],
            group_columns: vec!["DATA"],
            flag_column: "FLAG",
            uvw_column: "UVW",
            any_float_data: false,
            has_sigma: true,
            spectra_names: &["WEIGHT_SPECTRUM", "SIGMA_SPECTRUM"],
            spectra_present: vec![true, true],
            weight_scale: 1.0,
            inv_sqrt_scale: 1.0,
        };
        let mut batch = DirectBatch::with_capacity(2, &spec);
        batch.reversed.extend([false, true]);
        batch.any_reversed = true;
        batch.uvw.extend([1.0, 2.0, 3.0, 4.0, -5.0, 6.0]);
        batch
            .weights
            .extend([1.0, 2.0, 3.0, 4.0, 10.0, 20.0, 30.0, 40.0]);
        batch
            .sigmas
            .extend([0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8]);
        let row_flags = [
            false, true, false, false, false, false, true, false, true, false, true, false, false,
            true, false, true,
        ];
        batch.flags.extend(row_flags);
        let vis: Vec<Complex32> = (0..16)
            .map(|i| Complex32::new(i as f32, (i + 1) as f32))
            .collect();
        batch.groups[0].extend(vis.clone());
        let ws: Vec<f32> = (0..16).map(|i| i as f32).collect();
        let ss: Vec<f32> = (0..16).map(|i| 100.0 + i as f32).collect();
        batch.spectra[0] = SpectrumBatch::Defined(ws.clone());
        batch.spectra[1] = SpectrumBatch::Defined(ss.clone());

        canonicalize_reversed(&spec, &mut batch);

        assert_eq!(batch.uvw, [1.0, 2.0, 3.0, -4.0, 5.0, -6.0]);
        assert_eq!(batch.weights, [1.0, 2.0, 3.0, 4.0, 10.0, 30.0, 20.0, 40.0]);
        assert_eq!(batch.sigmas, [0.1, 0.2, 0.3, 0.4, 0.5, 0.7, 0.6, 0.8]);
        assert_eq!(&batch.flags[..8], &row_flags[..8]);
        assert_eq!(
            &batch.flags[8..],
            &[true, true, false, false, false, false, true, true]
        );
        assert_eq!(&batch.groups[0][..8], &vis[..8]);
        assert_eq!(
            &batch.groups[0][8..12],
            &[vis[8].conj(), vis[10].conj(), vis[9].conj(), vis[11].conj()]
        );
        assert_eq!(
            &batch.groups[0][12..16],
            &[
                vis[12].conj(),
                vis[14].conj(),
                vis[13].conj(),
                vis[15].conj()
            ]
        );
        if let SpectrumBatch::Defined(got) = &batch.spectra[0] {
            assert_eq!(&got[..8], &ws[..8]);
            assert_eq!(&got[8..], &[8.0, 10.0, 9.0, 11.0, 12.0, 14.0, 13.0, 15.0]);
        } else {
            panic!("expected defined WEIGHT_SPECTRUM");
        }
        if let SpectrumBatch::Defined(got) = &batch.spectra[1] {
            assert_eq!(&got[..8], &ss[..8]);
            assert_eq!(
                &got[8..],
                &[108.0, 110.0, 109.0, 111.0, 112.0, 114.0, 113.0, 115.0]
            );
        } else {
            panic!("expected defined SIGMA_SPECTRUM");
        }
    }

    #[test]
    fn double_buffered_streaming_matches_single_buffered_bit_for_bit() {
        use crate::observation_io::creation::{
            CreationInput, CreationOptions, CreationPlan, Destination, LossKind, PaddingRows,
        };
        use crate::{MeasurementSet, OptionalMainColumn};
        use casa_core::{ArrayValue, ScalarValue, Value};
        use casa_observation::MergeTolerance;
        use ndarray::{ArrayD, IxDyn};

        let root = tempfile::tempdir().expect("tempdir");
        let base_ms = root.path().join("base.ms");
        let mut request = casa_simulation::synthetic::ObservationRequest::vla_ppdisk(
            root.path().join("unused.fits"),
            &base_ms,
            casa_simulation::synthetic::tutorial_vla_a_antennas(),
        );
        request.duration_seconds = 40.0;
        request.integration_seconds = 10.0;
        request.predict_model = false;
        request.spectral_windows[0].channel_count = 8;
        request.spectral_windows[0].channel_width_hz = 1.0e6;
        casa_simulation::synthetic::generate_unflagged(&request).expect("generate ms");

        // Add independent FLAG_ROW and non-trivial SIGMA values to verify preservation.
        let mut ms = MeasurementSet::open(&base_ms).expect("open base");
        let rows = ms.main_table().row_count();
        assert!(rows > 8);
        let ncorr = match ms
            .main_table()
            .row_accessor()
            .row(0)
            .expect("row 0")
            .get("SIGMA")
        {
            Some(Value::Array(ArrayValue::Float32(array))) => array.len(),
            other => panic!("unexpected SIGMA cell: {other:?}"),
        };
        let sigma_values: Vec<f32> = (0..ncorr).map(|i| 0.25 * (i as f32 + 1.0)).collect();
        for row in 0..rows {
            let main = ms.main_table_mut();
            main.row_accessor_mut()
                .set_cell(
                    row,
                    "FLAG_ROW",
                    Value::Scalar(ScalarValue::Bool(row % 5 == 0)),
                )
                .expect("flag row");
            main.row_accessor_mut()
                .set_cell(
                    row,
                    "SIGMA",
                    Value::Array(ArrayValue::Float32(
                        ArrayD::from_shape_vec(IxDyn(&[ncorr]), sigma_values.clone())
                            .expect("sigma"),
                    )),
                )
                .expect("sigma");
        }
        ms.save().expect("save base");
        drop(ms);

        let opts = CreationOptions {
            copy_pointing: false,
            data_groups: None,
            accept: LossKind::ALL.to_vec(),
            batch_bytes: 1 << 20,
            memory_bytes: 1 << 28,
            padding: PaddingRows::Omitted,
            tolerance: MergeTolerance::default(),
            history: Vec::new(),
            creation_date: "2026-12-21T00:00:00".to_string(),
        };
        let via_plan = root.path().join("plan.ms");
        CreationPlan::new(
            &[CreationInput {
                path: base_ms.clone(),
                weight_scale: 0.25,
            }],
            &opts,
            Destination::New(via_plan.clone()),
        )
        .and_then(CreationPlan::write)
        .expect("plan write");

        // Exercise stream_double_buffered directly with small max_rows = 7
        // against stream_single_buffered on the exact same Msv2Observation.
        let source = Msv2Observation::open(&base_ms).expect("open source");
        let id = PartitionId(0);
        let entry = source.catalogue().partition(id);
        let map = RowMap {
            antennas: (0..source.catalogue().antennas.len() as i32).collect(),
            fields: (0..source.catalogue().fields.len() as i32).collect(),
            scans: source
                .catalogue()
                .scans
                .iter()
                .map(|scan| scan.number.unwrap_or(0))
                .collect(),
            states: (0..source.catalogue().states.len() as i32).collect(),
            partitions: Vec::new(),
            weight_scale: 0.25,
            baseline_order: BaselineOrder::Preserve,
        };
        let placement = Placement {
            output: 0,
            state: StateIds::One(-1),
            processor: -1,
            scan_offset: 0,
            groups: vec!["base".into()],
            columns: vec![ColumnSource::Group(0)],
            reversed: None,
        };
        let make_out = |name: &str, double: bool| {
            let out = root.path().join(name);
            let builder =
                crate::MeasurementSetBuilder::new().with_main_column(OptionalMainColumn::Data);
            let mut out_ms = MeasurementSet::create(&out, builder).expect("create out");
            let grid = source.grid_view(id);
            let mut by_shape = std::collections::BTreeMap::new();
            by_shape.insert(
                (entry.correlations.len(), entry.frequencies_hz.len()),
                grid.rows,
            );
            let columns =
                super::super::msv2_array_columns(&by_shape, &["DATA"], "VLA", 1).expect("cols");
            let occupancy = super::super::msv2_rows::Occupancy {
                rows: vec![grid.rows],
                intervals: vec![10.0],
                spans: super::super::msv2_rows::Spans {
                    time_range: [0.0, 0.0],
                    observation_ranges: vec![[0.0, 0.0]],
                    field_first: vec![None; source.catalogue().fields.len()],
                },
            };
            let write_plan =
                super::super::msv2_rows::write_plan(columns, &occupancy, 1 << 20).expect("wp");
            let writer = super::super::Msv2MainWriter::start(&out, write_plan).expect("writer");
            let layout = super::super::msv2_tables::Layout {
                data_description: vec![0],
                spectral_window: vec![0],
                intent_states: vec![None],
            };
            let mut main = MainRows::start(
                writer,
                source.catalogue(),
                (vec!["DATA"], Vec::new()),
                &occupancy,
                layout,
                super::super::PaddingRows::Omitted,
            )
            .expect("main rows");
            let spectra_names = main.spectra_names().to_vec();
            let spec =
                PartitionSpec::new(&source, id, &map, &placement, &spectra_names).expect("spec");
            let batches = if double {
                stream_double_buffered(grid, &spec, &mut main, &mut [], 7).expect("double")
            } else {
                stream_single_buffered(grid, &spec, &mut main, &mut [], 7).expect("single")
            };
            assert!(batches > 1);
            let _ = main
                .finish(&mut out_ms, &Default::default())
                .expect("finish");
            out
        };
        let single_path = make_out("single.ms", false);
        let double_path = make_out("double.ms", true);
        for (a_path, b_path) in [(&single_path, &double_path), (&single_path, &via_plan)] {
            let a = MeasurementSet::open_retained_read(a_path).expect("open a");
            let b = MeasurementSet::open_retained_read(b_path).expect("open b");
            assert_eq!(a.main_table().row_count(), b.main_table().row_count());
            for row in 0..a.main_table().row_count() {
                for col in [
                    "ANTENNA1",
                    "ANTENNA2",
                    "TIME",
                    "TIME_CENTROID",
                    "INTERVAL",
                    "EXPOSURE",
                    "FLAG_ROW",
                    "WEIGHT",
                    "SIGMA",
                    "UVW",
                    "FLAG",
                    "DATA",
                ] {
                    assert_eq!(
                        a.main_table().row_accessor().row(row).expect("a").get(col),
                        b.main_table().row_accessor().row(row).expect("b").get(col),
                        "mismatch for {col} at row {row}"
                    );
                }
            }
        }
    }
}
