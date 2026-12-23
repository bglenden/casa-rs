// SPDX-License-Identifier: LGPL-3.0-or-later
//! Persistent `TileReadSession` reads and double-buffered batch execution for `applycal`.

use super::chunk_batch::{
    ChunkContext, TableStepMeta, apply_packed_row_in_place, build_balanced_chunk_ranges,
    split_mut_ranges,
};
use super::staging::BatchOutput;
use super::*;
use casa_tables::{RowChannelSliceMut, TileReadSession};

/// Reusable read sessions and column buffers for one in-flight packed `applycal` batch.
pub(super) struct ApplyReadState {
    data_session: TileReadSession,
    flag_session: TileReadSession,
    sigma_spec_session: TileReadSession,
    row_indices: Vec<usize>,
    data_buf: Vec<Complex32>,
    flag_buf: Vec<bool>,
    packed_flag_buf: Vec<u8>,
    ws_buf: Vec<f32>,
    weight_buf: Vec<f32>,
}

impl ApplyReadState {
    pub(super) fn new() -> Self {
        Self {
            data_session: TileReadSession::new(),
            flag_session: TileReadSession::new(),
            sigma_spec_session: TileReadSession::new(),
            row_indices: Vec::new(),
            data_buf: Vec::new(),
            flag_buf: Vec::new(),
            packed_flag_buf: Vec::new(),
            ws_buf: Vec::new(),
            weight_buf: Vec::new(),
        }
    }
}

/// Borrowed immutable configuration shared across parallel read/compute stages.
#[derive(Clone, Copy)]
pub(super) struct PackedRunParams<'a> {
    pub(super) plan: &'a ApplyPlan,
    pub(super) chain: &'a ApplyChain,
    pub(super) corr_map: &'a HashMap<i32, Vec<i32>>,
    pub(super) step_meta: &'a [TableStepMeta],
    pub(super) pool: &'a GeometryCachePool,
    pub(super) observed_column: &'a str,
    pub(super) writes_corr: bool,
    pub(super) writes_flags: bool,
    pub(super) any_calwt: bool,
    pub(super) has_weight_spectrum: bool,
    pub(super) has_sigma_spectrum: bool,
    pub(super) ms_path: &'a str,
    pub(super) inline_unavailable: Option<&'a availability::InlineUnavailable>,
}

struct ReclaimHandles {
    data: Option<Arc<Vec<Complex32>>>,
    flags: Option<Arc<Vec<bool>>>,
    packed_flags: Option<Arc<Vec<u8>>>,
    weights: Option<Arc<Vec<f32>>>,
    ws: Option<Arc<Vec<f32>>>,
}

impl ReclaimHandles {
    fn from_batch(batch: &MeasurementSetMutationBatch) -> Self {
        let mut handles = Self {
            data: None,
            flags: None,
            packed_flags: None,
            weights: None,
            ws: None,
        };
        for column in &batch.columns {
            match (column.name.as_str(), &column.values) {
                (
                    "CORRECTED_DATA",
                    MeasurementSetMutationColumnValues::Complex32Grid { values, .. },
                ) => {
                    handles.data = Some(Arc::clone(values));
                }
                ("FLAG", MeasurementSetMutationColumnValues::BoolGrid { values, .. }) => {
                    handles.flags = Some(Arc::clone(values));
                }
                ("FLAG", MeasurementSetMutationColumnValues::BoolPackedGrid { bytes, .. }) => {
                    handles.packed_flags = Some(Arc::clone(bytes));
                }
                ("WEIGHT", MeasurementSetMutationColumnValues::Float32Vec1D { values, .. }) => {
                    handles.weights = Some(Arc::clone(values));
                }
                (
                    "WEIGHT_SPECTRUM",
                    MeasurementSetMutationColumnValues::Float32Grid { values, .. },
                ) => {
                    handles.ws = Some(Arc::clone(values));
                }
                _ => {}
            }
        }
        handles
    }

    fn restore_into(self, state: &mut ApplyReadState) {
        if let Some(arc) = self.data
            && let Ok(vec) = Arc::try_unwrap(arc)
        {
            state.data_buf = vec;
        }
        if let Some(arc) = self.flags
            && let Ok(vec) = Arc::try_unwrap(arc)
        {
            state.flag_buf = vec;
        }
        if let Some(arc) = self.packed_flags
            && let Ok(vec) = Arc::try_unwrap(arc)
        {
            state.packed_flag_buf = vec;
        }
        if let Some(arc) = self.weights
            && let Ok(vec) = Arc::try_unwrap(arc)
        {
            state.weight_buf = vec;
        }
        if let Some(arc) = self.ws
            && let Ok(vec) = Arc::try_unwrap(arc)
        {
            state.ws_buf = vec;
        }
    }
}

fn read_uniform_shape(
    table: &Table,
    column: &str,
    row_indices: &[usize],
    ms_path: &str,
) -> Result<Option<[usize; 2]>, ApplyExecutionError> {
    let shapes = table
        .column_accessor(column)
        .and_then(|col| col.array_shapes_uncached(row_indices))
        .map_err(|source| ApplyExecutionError::MutateMeasurementSet {
            path: ms_path.to_string(),
            source: MsError::from(source),
        })?;
    let Some(first) = shapes.first().and_then(Option::as_deref) else {
        return Ok(None);
    };
    let &[n_corr, n_chan] = first else {
        return Ok(None);
    };
    if n_corr == 0 || n_chan == 0 {
        return Ok(None);
    }
    if shapes
        .iter()
        .all(|shape| shape.as_deref() == Some([n_corr, n_chan].as_slice()))
    {
        Ok(Some([n_corr, n_chan]))
    } else {
        Ok(None)
    }
}

fn fill_column_slice(
    table: &Table,
    column: &str,
    row_indices: &[usize],
    shape: [usize; 2],
    dest: RowChannelSliceMut<'_>,
    session: &mut TileReadSession,
) -> bool {
    let Ok(accessor) = table.column_accessor(column) else {
        return false;
    };
    match accessor.fill_array_cells_2d_channel_range_slice_uncached_with_session(
        row_indices,
        0,
        shape[1],
        dest,
        session,
    ) {
        Ok(Some(got)) => {
            got.row_count == row_indices.len()
                && got.axis0_count == shape[0]
                && got.channel_count == shape[1]
        }
        Ok(None) | Err(_) => false,
    }
}

fn read_sigma_into(
    table: &Table,
    row_indices: &[usize],
    n_corr: usize,
    out: &mut Vec<f32>,
    ms_path: &str,
) -> Result<bool, ApplyExecutionError> {
    let cells = table
        .column_accessor("SIGMA")
        .and_then(|c| c.array_cells_owned_uncached(row_indices))
        .map_err(|source| ApplyExecutionError::MutateMeasurementSet {
            path: ms_path.to_string(),
            source: MsError::from(source),
        })?;
    out.clear();
    out.reserve(cells.len().saturating_mul(n_corr));
    for cell in cells {
        let Some(ArrayValue::Float32(arr)) = cell else {
            return Ok(false);
        };
        if arr.shape() != [n_corr] {
            return Ok(false);
        }
        let Some(slice) = arr.as_slice_memory_order() else {
            return Ok(false);
        };
        for &sigma in slice {
            out.push(if sigma > 0.0 {
                1.0 / (sigma * sigma)
            } else {
                0.0
            });
        }
    }
    Ok(true)
}

fn plan_uniform_shape(params: PackedRunParams<'_>) -> Option<[usize; 2]> {
    let mut uniform: Option<[usize; 2]> = None;
    let spw_chans = |spw_id: i32| -> Option<usize> {
        params
            .plan
            .measurement_set_spectral_windows
            .iter()
            .find(|spw| spw.spw_id == spw_id)
            .and_then(|spw| usize::try_from(spw.num_chan).ok())
            .filter(|&n| n > 0)
    };
    for row in &params.plan.selected_rows {
        let n_corr = params.corr_map.get(&row.data_desc_id)?.len();
        let n_chan = spw_chans(row.data_spw_id)?;
        if n_corr == 0 {
            return None;
        }
        let shape = [n_corr, n_chan];
        match uniform {
            None => uniform = Some(shape),
            Some(prev) if prev != shape => return None,
            Some(_) => {}
        }
    }
    uniform
}

fn chunk_uniform_shape_from_plan(
    params: PackedRunParams<'_>,
    planned_rows: &[ApplyRowPlan],
) -> Option<[usize; 2]> {
    let first = planned_rows.first()?;
    let n_corr = params.corr_map.get(&first.data_desc_id)?.len();
    let n_chan = params
        .plan
        .measurement_set_spectral_windows
        .iter()
        .find(|spw| spw.spw_id == first.data_spw_id)
        .and_then(|spw| usize::try_from(spw.num_chan).ok())?;
    if n_corr == 0 || n_chan == 0 {
        return None;
    }
    let shape = [n_corr, n_chan];
    for row in &planned_rows[1..] {
        let rc = params.corr_map.get(&row.data_desc_id)?.len();
        if rc != n_corr {
            return None;
        }
        if row.data_spw_id != first.data_spw_id {
            let rch = params
                .plan
                .measurement_set_spectral_windows
                .iter()
                .find(|spw| spw.spw_id == row.data_spw_id)
                .and_then(|spw| usize::try_from(spw.num_chan).ok())?;
            if rch != n_chan {
                return None;
            }
        }
    }
    Some(shape)
}

fn flag_direct_row_tile(table: &Table) -> Option<usize> {
    let standalone = table.data_manager_info().iter().any(|dm| {
        dm.columns.len() == 1
            && dm.columns[0] == "FLAG"
            && matches!(dm.dm_type.as_str(), "TiledShapeStMan" | "TiledColumnStMan")
    });
    if !standalone {
        return None;
    }
    let shape = table.array_column_tile_shape("FLAG").ok().flatten()?;
    if shape.len() != 3 {
        return None;
    }
    Some(shape[2].max(1))
}

fn row_bounds_ascending(rows: &[ApplyRowPlan]) -> Option<(usize, usize)> {
    let first = rows.first()?.row_index;
    let mut prev = first;
    for row in &rows[1..] {
        if row.row_index <= prev {
            return None;
        }
        prev = row.row_index;
    }
    Some((first, prev))
}

fn direct_read_is_disjoint(
    params: PackedRunParams<'_>,
    flag_row_tile: Option<usize>,
    prev_rows: Option<&[ApplyRowPlan]>,
    prev_is_packed: bool,
    next_rows: &[ApplyRowPlan],
    plan_shape_uniform: bool,
) -> bool {
    if matches!(
        params.observed_column,
        "CORRECTED_DATA" | "WEIGHT" | "WEIGHT_SPECTRUM"
    ) {
        return false;
    }
    if !params.writes_flags {
        return true;
    }
    let Some(prev_rows) = prev_rows else {
        return true;
    };
    if !prev_is_packed || !plan_shape_uniform {
        return false;
    }
    let Some(tile_rows) = flag_row_tile else {
        return false;
    };
    let (Some((p_min, p_max)), Some((n_min, n_max))) = (
        row_bounds_ascending(prev_rows),
        row_bounds_ascending(next_rows),
    ) else {
        return false;
    };
    p_max.saturating_add(tile_rows) <= n_min || n_max.saturating_add(tile_rows) <= p_min
}

pub(super) fn read_packed_batch(
    ms: &MeasurementSet,
    params: PackedRunParams<'_>,
    planned_rows: &[ApplyRowPlan],
    state: &mut ApplyReadState,
) -> Result<Option<[usize; 2]>, ApplyExecutionError> {
    read_packed_batch_from_table(ms.main_table(), params, planned_rows, state, None, false)
}

fn read_packed_batch_from_table(
    table: &Table,
    params: PackedRunParams<'_>,
    planned_rows: &[ApplyRowPlan],
    state: &mut ApplyReadState,
    cached_shape: Option<[usize; 2]>,
    overlap_io: bool,
) -> Result<Option<[usize; 2]>, ApplyExecutionError> {
    if params.observed_column == "FLOAT_DATA" || planned_rows.is_empty() {
        return Ok(None);
    }
    state.row_indices.clear();
    state
        .row_indices
        .extend(planned_rows.iter().map(|row| row.row_index));
    let shape = match cached_shape.or_else(|| chunk_uniform_shape_from_plan(params, planned_rows)) {
        Some(shape) => shape,
        None => {
            let Some(shape) = read_uniform_shape(
                table,
                params.observed_column,
                &state.row_indices,
                params.ms_path,
            )?
            else {
                return Ok(None);
            };
            shape
        }
    };
    let [n_corr, n_chan] = shape;
    let row_count = planned_rows.len();
    let total_elems = row_count * n_corr * n_chan;
    state.data_buf.resize(total_elems, Complex32::default());
    if params.writes_flags {
        state.flag_buf.resize(total_elems, false);
    }
    if params.has_sigma_spectrum {
        state.ws_buf.resize(total_elems, 0.0);
    } else if params.any_calwt && params.has_weight_spectrum {
        state.ws_buf.clear();
        state.ws_buf.resize(total_elems, 0.0);
    }
    let row_indices = state.row_indices.as_slice();
    let (data_ok, flag_ok, ws_ok, sigma_ok) = if overlap_io {
        // Use OS threads for overlapping tile I/O so blocking reads never
        // contend with Rayon compute workers.
        std::thread::scope(|scope| {
            let h_data = scope.spawn(|| {
                fill_column_slice(
                    table,
                    params.observed_column,
                    row_indices,
                    [n_corr, n_chan],
                    RowChannelSliceMut::Complex32(&mut state.data_buf),
                    &mut state.data_session,
                )
            });
            let h_flag = params.writes_flags.then(|| {
                scope.spawn(|| {
                    fill_column_slice(
                        table,
                        "FLAG",
                        row_indices,
                        [n_corr, n_chan],
                        RowChannelSliceMut::Bool(&mut state.flag_buf),
                        &mut state.flag_session,
                    )
                })
            });
            let h_ws = params.has_sigma_spectrum.then(|| {
                scope.spawn(|| {
                    fill_column_slice(
                        table,
                        "SIGMA_SPECTRUM",
                        row_indices,
                        [n_corr, n_chan],
                        RowChannelSliceMut::Float32(&mut state.ws_buf),
                        &mut state.sigma_spec_session,
                    )
                })
            });
            let sigma_ok = if params.any_calwt {
                read_sigma_into(
                    table,
                    row_indices,
                    n_corr,
                    &mut state.weight_buf,
                    params.ms_path,
                )
            } else {
                Ok(true)
            };
            (
                h_data.join().expect("applycal data reader panicked"),
                h_flag
                    .map(|h| h.join().expect("applycal flag reader panicked"))
                    .unwrap_or(true),
                h_ws.map(|h| h.join().expect("applycal sigma_spec reader panicked"))
                    .unwrap_or(true),
                sigma_ok,
            )
        })
    } else {
        let (data_ok, (flag_ok, (ws_ok, sigma_ok))) = rayon::join(
            || {
                fill_column_slice(
                    table,
                    params.observed_column,
                    row_indices,
                    [n_corr, n_chan],
                    RowChannelSliceMut::Complex32(&mut state.data_buf),
                    &mut state.data_session,
                )
            },
            || {
                rayon::join(
                    || {
                        !params.writes_flags
                            || fill_column_slice(
                                table,
                                "FLAG",
                                row_indices,
                                [n_corr, n_chan],
                                RowChannelSliceMut::Bool(&mut state.flag_buf),
                                &mut state.flag_session,
                            )
                    },
                    || {
                        rayon::join(
                            || {
                                !params.has_sigma_spectrum
                                    || fill_column_slice(
                                        table,
                                        "SIGMA_SPECTRUM",
                                        row_indices,
                                        [n_corr, n_chan],
                                        RowChannelSliceMut::Float32(&mut state.ws_buf),
                                        &mut state.sigma_spec_session,
                                    )
                            },
                            || {
                                if params.any_calwt {
                                    read_sigma_into(
                                        table,
                                        row_indices,
                                        n_corr,
                                        &mut state.weight_buf,
                                        params.ms_path,
                                    )
                                } else {
                                    Ok(true)
                                }
                            },
                        )
                    },
                )
            },
        );
        (data_ok, flag_ok, ws_ok, sigma_ok)
    };
    if !(data_ok && flag_ok && ws_ok && sigma_ok?) {
        return Ok(None);
    }
    if params.any_calwt
        && let Some(unavail) = params.inline_unavailable
        && unavail.batch_has_any(planned_rows)
        && !preserve_unavailable_weights(
            table,
            planned_rows,
            unavail,
            [n_corr, n_chan],
            params.has_weight_spectrum,
            &mut state.weight_buf,
            &mut state.ws_buf,
            params.ms_path,
        )?
    {
        return Ok(None);
    }
    Ok(Some([n_corr, n_chan]))
}

#[allow(clippy::too_many_arguments)]
fn preserve_unavailable_weights(
    table: &Table,
    planned_rows: &[ApplyRowPlan],
    unavail: &availability::InlineUnavailable,
    [n_corr, n_chan]: [usize; 2],
    has_weight_spectrum: bool,
    weight_buf: &mut [f32],
    ws_buf: &mut [f32],
    ms_path: &str,
) -> Result<bool, ApplyExecutionError> {
    let mut slots = Vec::new();
    let mut rows = Vec::new();
    for (slot, row) in planned_rows.iter().enumerate() {
        if unavail.contains(row.row_index) {
            slots.push(slot);
            rows.push(row.row_index);
        }
    }
    if rows.is_empty() {
        return Ok(true);
    }
    let read_err = |source: TableError| ApplyExecutionError::MutateMeasurementSet {
        path: ms_path.to_string(),
        source: MsError::from(source),
    };
    let wt_cells = table
        .column_accessor("WEIGHT")
        .and_then(|c| c.array_cells_owned_uncached(&rows))
        .map_err(read_err)?;
    for (&slot, cell) in slots.iter().zip(wt_cells) {
        let Some(ArrayValue::Float32(arr)) = cell else {
            return Ok(false);
        };
        if arr.shape() != [n_corr] {
            return Ok(false);
        }
        let Some(slice) = arr.as_slice_memory_order() else {
            return Ok(false);
        };
        weight_buf[slot * n_corr..(slot + 1) * n_corr].copy_from_slice(slice);
    }
    if has_weight_spectrum {
        let cell_len = n_corr * n_chan;
        let ws_cells = table
            .column_accessor("WEIGHT_SPECTRUM")
            .and_then(|c| c.array_cells_owned_uncached(&rows))
            .map_err(read_err)?;
        for (&slot, cell) in slots.iter().zip(ws_cells) {
            let Some(ArrayValue::Float32(arr)) = cell else {
                return Ok(false);
            };
            if fortran_2d_shape(&arr) != Some([n_corr, n_chan]) {
                return Ok(false);
            }
            let Some(slice) = arr.as_slice_memory_order() else {
                return Ok(false);
            };
            ws_buf[slot * cell_len..(slot + 1) * cell_len].copy_from_slice(slice);
        }
    }
    Ok(true)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn run_packed_slices(
    params: PackedRunParams<'_>,
    planned_rows: &[ApplyRowPlan],
    [n_corr, n_chan]: [usize; 2],
    data_vec: &mut [Complex32],
    mut flag_vec: Option<&mut [bool]>,
    mut weight_vec: Option<&mut [f32]>,
    mut ws_vec: Option<&mut [f32]>,
    single_cache: Option<&mut RowGeometryCache>,
) -> Result<(usize, usize, usize), ApplyExecutionError> {
    let cell_len = n_corr * n_chan;
    let has_ws = params.any_calwt && params.has_weight_spectrum;
    let has_sigma_ws = params.has_sigma_spectrum;
    let inline_unavail = params.inline_unavailable;
    let run_chunk = |rows: &[ApplyRowPlan],
                     data: &mut [Complex32],
                     mut flags: Option<&mut [bool]>,
                     mut weights: Option<&mut [f32]>,
                     mut ws: Option<&mut [f32]>,
                     cache: &mut RowGeometryCache,
                     scratch: &mut RowScratch,
                     chunk: &mut ChunkContext|
     -> Result<(usize, usize, usize), ApplyExecutionError> {
        let chunk_has_unavail = inline_unavail.is_some_and(|u| u.batch_has_any(rows));
        if has_sigma_ws
            && !chunk_has_unavail
            && let Some(ws_all) = ws.as_deref_mut()
        {
            for sigma in ws_all.iter_mut() {
                *sigma = if *sigma > 0.0 {
                    1.0 / (*sigma * *sigma)
                } else {
                    0.0
                };
            }
        }
        let (mut updated_rows, mut flagged_rows, mut flagged_samples) = (0usize, 0usize, 0usize);
        for (i, row) in rows.iter().enumerate() {
            let (d_off, w_off) = (i * cell_len, i * n_corr);
            if chunk_has_unavail
                && let Some(unavail) = inline_unavail
                && unavail.contains(row.row_index)
            {
                if unavail.strict {
                    updated_rows += 1;
                    if let Some(row_flags) = flags
                        .as_deref_mut()
                        .map(|s| &mut s[d_off..d_off + cell_len])
                    {
                        let changed = row_flags.iter().filter(|&&f| !f).count();
                        if changed > 0 {
                            row_flags.fill(true);
                            flagged_samples += changed;
                            flagged_rows += 1;
                        }
                    }
                }
                continue;
            }
            if has_sigma_ws
                && chunk_has_unavail
                && let Some(row_ws) = ws.as_deref_mut().map(|s| &mut s[d_off..d_off + cell_len])
            {
                for sigma in row_ws.iter_mut() {
                    *sigma = if *sigma > 0.0 {
                        1.0 / (*sigma * *sigma)
                    } else {
                        0.0
                    };
                }
            }
            let corr_types = params.corr_map.get(&row.data_desc_id).ok_or_else(|| {
                ApplyExecutionError::UnsupportedCorrelationLayout {
                    data_desc_id: row.data_desc_id,
                    correlation_types: Vec::new(),
                }
            })?;
            if corr_types.len() != n_corr {
                return Err(ApplyExecutionError::UnsupportedCorrelationLayout {
                    data_desc_id: row.data_desc_id,
                    correlation_types: corr_types
                        .iter()
                        .map(|c| stokes_name(*c).to_string())
                        .collect(),
                });
            }
            let (nf, full) = apply_packed_row_in_place(
                row,
                corr_types,
                &mut data[d_off..d_off + cell_len],
                flags
                    .as_deref_mut()
                    .map(|s| &mut s[d_off..d_off + cell_len]),
                weights
                    .as_deref_mut()
                    .map(|s| &mut s[w_off..w_off + n_corr]),
                ws.as_deref_mut().map(|s| &mut s[d_off..d_off + cell_len]),
                has_ws,
                has_sigma_ws,
                params.plan,
                params.chain,
                params.step_meta,
                cache,
                scratch,
                chunk,
            )?;
            updated_rows += 1;
            flagged_samples += nf;
            flagged_rows += usize::from(full);
        }
        Ok((updated_rows, flagged_rows, flagged_samples))
    };
    if planned_rows.len() < 64 {
        let mut scratch = RowScratch::default();
        let mut chunk = ChunkContext::new(params.chain.tables.len());
        return match single_cache {
            Some(cache) => run_chunk(
                planned_rows,
                data_vec,
                flag_vec,
                weight_vec,
                ws_vec,
                cache,
                &mut scratch,
                &mut chunk,
            ),
            None => {
                let mut cache = params.pool.checkout();
                run_chunk(
                    planned_rows,
                    data_vec,
                    flag_vec,
                    weight_vec,
                    ws_vec,
                    &mut cache,
                    &mut scratch,
                    &mut chunk,
                )
            }
        };
    }
    use rayon::prelude::*;
    let ranges = build_balanced_chunk_ranges(planned_rows, rayon::current_num_threads().max(1));
    let scale_ranges = |unit: usize| {
        ranges
            .iter()
            .map(|r| r.start * unit..r.end * unit)
            .collect::<Vec<_>>()
    };
    let cell_ranges = scale_ranges(cell_len);
    let weight_ranges = scale_ranges(n_corr);
    let data_chunks = split_mut_ranges(data_vec, &cell_ranges);
    let mut flag_chunks = flag_vec.take().map(|s| split_mut_ranges(s, &cell_ranges));
    let mut weight_chunks = weight_vec
        .take()
        .map(|s| split_mut_ranges(s, &weight_ranges));
    let mut ws_chunks = ws_vec.take().map(|s| split_mut_ranges(s, &cell_ranges));
    let tasks: Vec<_> = (0..ranges.len())
        .zip(data_chunks)
        .map(|(idx, data)| {
            let flags = flag_chunks.as_mut().map(|v| std::mem::take(&mut v[idx]));
            let weights = weight_chunks.as_mut().map(|v| std::mem::take(&mut v[idx]));
            let ws = ws_chunks.as_mut().map(|v| std::mem::take(&mut v[idx]));
            (&planned_rows[ranges[idx].clone()], data, flags, weights, ws)
        })
        .collect();
    let pool = params.pool;
    let totals: Result<Vec<(usize, usize, usize)>, ApplyExecutionError> = tasks
        .into_par_iter()
        .map_init(
            || {
                (
                    pool.checkout(),
                    RowScratch::default(),
                    ChunkContext::new(params.chain.tables.len()),
                )
            },
            |(cache, scratch, chunk), (rows, data, flags, weights, ws)| {
                run_chunk(rows, data, flags, weights, ws, cache, scratch, chunk)
            },
        )
        .collect();
    Ok(totals?
        .into_iter()
        .fold((0, 0, 0), |(ua, ra, sa), (ub, rb, sb)| {
            (ua + ub, ra + rb, sa + sb)
        }))
}

struct ComputedBatch {
    batch: MeasurementSetMutationBatch,
    updated_rows: usize,
    flagged_rows: usize,
    flagged_samples: usize,
    compute_ns: u64,
}

fn compute_and_pack_state(
    params: PackedRunParams<'_>,
    planned_rows: &[ApplyRowPlan],
    shape: [usize; 2],
    state: &mut ApplyReadState,
) -> Result<ComputedBatch, ApplyExecutionError> {
    let [n_corr, n_chan] = shape;
    let compute_started = Instant::now();
    let (updated_rows, flagged_rows, flagged_samples) = run_packed_slices(
        params,
        planned_rows,
        shape,
        &mut state.data_buf,
        params.writes_flags.then_some(state.flag_buf.as_mut_slice()),
        params.any_calwt.then_some(state.weight_buf.as_mut_slice()),
        (params.any_calwt && params.has_weight_spectrum).then_some(state.ws_buf.as_mut_slice()),
        None,
    )?;
    let compute_ns = compute_started.elapsed().as_nanos() as u64;
    let mut columns = Vec::with_capacity(4);
    if params.writes_corr {
        columns.push(MeasurementSetMutationColumnBatch {
            name: VisibilityDataColumn::CorrectedData.name().to_string(),
            values: MeasurementSetMutationColumnValues::Complex32Grid {
                cell_shape: [n_corr, n_chan],
                values: Arc::new(std::mem::take(&mut state.data_buf)),
            },
        });
    }
    if params.writes_flags {
        let values = if flagged_samples == 0 {
            MeasurementSetMutationColumnValues::Unchanged
        } else {
            let row_bytes = staging::pack_bool_grid_rows(
                [n_corr, n_chan],
                &state.flag_buf,
                &mut state.packed_flag_buf,
            );
            MeasurementSetMutationColumnValues::BoolPackedGrid {
                cell_shape: [n_corr, n_chan],
                row_bytes,
                bytes: Arc::new(std::mem::take(&mut state.packed_flag_buf)),
            }
        };
        columns.push(MeasurementSetMutationColumnBatch {
            name: "FLAG".to_string(),
            values,
        });
    }
    if params.any_calwt {
        columns.push(MeasurementSetMutationColumnBatch {
            name: "WEIGHT".to_string(),
            values: MeasurementSetMutationColumnValues::Float32Vec1D {
                cell_len: n_corr,
                values: Arc::new(std::mem::take(&mut state.weight_buf)),
            },
        });
        if params.has_weight_spectrum {
            columns.push(MeasurementSetMutationColumnBatch {
                name: "WEIGHT_SPECTRUM".to_string(),
                values: MeasurementSetMutationColumnValues::Float32Grid {
                    cell_shape: [n_corr, n_chan],
                    values: Arc::new(std::mem::take(&mut state.ws_buf)),
                },
            });
        }
    }
    let batch = MeasurementSetMutationBatch {
        row_indices: state.row_indices.clone(),
        columns,
    };
    Ok(ComputedBatch {
        batch,
        updated_rows,
        flagged_rows,
        flagged_samples,
        compute_ns,
    })
}

#[derive(Default)]
pub(super) struct PipelineTrace {
    pub(super) read_ns: u64,
    pub(super) compute_ns: u64,
    pub(super) write_ns: u64,
    pub(super) updated_rows: usize,
    pub(super) flagged_rows: usize,
    pub(super) flagged_samples: usize,
}

enum PendingBatch {
    Packed {
        index: usize,
        batch: MeasurementSetMutationBatch,
        handles: ReclaimHandles,
        state_slot: usize,
    },
    Unpacked {
        index: usize,
        batch: MeasurementSetMutationBatch,
    },
}

fn write_pending(
    output: &mut BatchOutput<'_, '_>,
    ms: &mut MeasurementSet,
    pending: PendingBatch,
    states: &mut [ApplyReadState],
    trace: &mut PipelineTrace,
) -> Result<(), ApplyExecutionError> {
    let write_started = Instant::now();
    match pending {
        PendingBatch::Packed {
            index,
            batch,
            handles,
            state_slot,
        } => {
            output.write(ms, batch, index)?;
            handles.restore_into(&mut states[state_slot]);
        }
        PendingBatch::Unpacked { index, batch } => {
            output.write(ms, batch, index)?;
        }
    }
    trace.write_ns += write_started.elapsed().as_nanos() as u64;
    Ok(())
}

fn write_prev_batch(
    prev: PendingBatch,
    write_fn: impl FnOnce(MeasurementSetMutationBatch, usize) -> Result<(), ApplyExecutionError>,
) -> Result<Option<(usize, ReclaimHandles)>, ApplyExecutionError> {
    match prev {
        PendingBatch::Packed {
            index,
            batch,
            handles,
            state_slot,
        } => {
            write_fn(batch, index)?;
            Ok(Some((state_slot, handles)))
        }
        PendingBatch::Unpacked { index, batch } => {
            write_fn(batch, index)?;
            Ok(None)
        }
    }
}

fn execute_sequential(
    output: &mut BatchOutput<'_, '_>,
    ms: &mut MeasurementSet,
    params: PackedRunParams<'_>,
    chunks: &[&[ApplyRowPlan]],
    mut fallback: impl FnMut(
        &MeasurementSet,
        &[ApplyRowPlan],
    ) -> Result<MeasurementSetMutationBatch, ApplyExecutionError>,
) -> Result<PipelineTrace, ApplyExecutionError> {
    let mut trace = PipelineTrace::default();
    let mut states = [ApplyReadState::new(), ApplyReadState::new()];
    for (idx, planned_rows) in chunks.iter().enumerate() {
        output.begin(idx)?;
        let read_started = Instant::now();
        let shape = read_packed_batch(ms, params, planned_rows, &mut states[0])?;
        trace.read_ns += read_started.elapsed().as_nanos() as u64;
        if let Some(shape) = shape {
            let computed = compute_and_pack_state(params, planned_rows, shape, &mut states[0])?;
            let handles = ReclaimHandles::from_batch(&computed.batch);
            trace.compute_ns += computed.compute_ns;
            trace.updated_rows += computed.updated_rows;
            trace.flagged_rows += computed.flagged_rows;
            trace.flagged_samples += computed.flagged_samples;
            write_pending(
                output,
                ms,
                PendingBatch::Packed {
                    index: idx,
                    batch: computed.batch,
                    handles,
                    state_slot: 0,
                },
                &mut states,
                &mut trace,
            )?;
        } else {
            let batch = fallback(ms, planned_rows)?;
            write_pending(
                output,
                ms,
                PendingBatch::Unpacked { index: idx, batch },
                &mut states,
                &mut trace,
            )?;
        }
    }
    Ok(trace)
}

fn split_two_mut<T>(slice: &mut [T], a: usize, b: usize) -> (&mut T, &mut T) {
    assert_ne!(a, b);
    if a < b {
        let (left, right) = slice.split_at_mut(b);
        (&mut left[a], &mut right[0])
    } else {
        let (left, right) = slice.split_at_mut(a);
        (&mut right[0], &mut left[b])
    }
}

type OverlappedStepResult = (
    ComputedBatch,
    Option<[usize; 2]>,
    Option<(usize, ReclaimHandles)>,
);

#[allow(clippy::too_many_arguments)]
fn run_overlapped_step(
    overlap_read: bool,
    output: &mut BatchOutput<'_, '_>,
    ms: &mut MeasurementSet,
    params: PackedRunParams<'_>,
    planned_rows: &[ApplyRowPlan],
    next_rows: Option<&[ApplyRowPlan]>,
    shape: [usize; 2],
    cached_shape: Option<[usize; 2]>,
    cur_state: &mut ApplyReadState,
    next_state: &mut ApplyReadState,
    next_slot: usize,
    prev: Option<PendingBatch>,
    overlap_direct_read: bool,
    trace: &mut PipelineTrace,
) -> Result<OverlappedStepResult, ApplyExecutionError> {
    let mut computed = None;
    let mut prefetched = None;
    let mut write_ns = 0u64;
    let mut write_err: Option<ApplyExecutionError> = None;
    let mut reclaimed: Option<(usize, ReclaimHandles)> = None;
    if overlap_read {
        // Staged mode never mutates `ms` and uses a 3-slot ring, so `read(i+1)`
        // and `write(i-1)` run concurrently on OS threads while Rayon runs
        // `compute(i)` with zero I/O or thread-pool contention.
        let ms_ref: &MeasurementSet = &*ms;
        let mut staged = output.split_staged().expect("staged output");
        let (read_res, read_ns, w_res, w_ns) = std::thread::scope(|scope| {
            let reader = next_rows.map(|nr| {
                scope.spawn(|| {
                    let started = Instant::now();
                    let res = read_packed_batch_from_table(
                        ms_ref.main_table(),
                        params,
                        nr,
                        next_state,
                        cached_shape,
                        true,
                    );
                    (res, started.elapsed().as_nanos() as u64)
                })
            });
            let writer = prev.map(|prev_batch| {
                scope.spawn(move || {
                    let started = Instant::now();
                    let res = write_prev_batch(prev_batch, |b, i| staged.write_staged(b, i));
                    (res, started.elapsed().as_nanos() as u64)
                })
            });
            computed = Some(compute_and_pack_state(
                params,
                planned_rows,
                shape,
                cur_state,
            ));
            let (r_res, r_ns) = match reader {
                Some(handle) => handle.join().expect("applycal staged prefetch panicked"),
                None => (Ok(None), 0),
            };
            let (w_res, w_ns) = match writer {
                Some(handle) => handle.join().expect("applycal staged writer panicked"),
                None => (Ok(None), 0),
            };
            (r_res, r_ns, w_res, w_ns)
        });
        trace.write_ns += w_ns;
        trace.read_ns += read_ns;
        reclaimed = w_res?;
        prefetched = read_res?;
    } else if overlap_direct_read && let Some(next_rows) = next_rows {
        // Direct mode holds a separate lock-authorized read handle and has
        // verified disjoint `FLAG` row tiles (or does not write `FLAG`). Run
        // `read(i+1)` on an OS thread outside `rayon::in_place_scope` so it
        // overlaps both `compute(i)` and `write(i-1)` without Rayon contention.
        let direct = output.split_direct().expect("direct output");
        let read_table = direct.read_table.expect("checked read handle");
        let writer = direct.writer;
        let write_error = direct.write_error;
        let (read_res, read_ns) = std::thread::scope(|scope| {
            let reader = scope.spawn(|| {
                let started = Instant::now();
                let res = read_packed_batch_from_table(
                    read_table,
                    params,
                    next_rows,
                    next_state,
                    cached_shape,
                    true,
                );
                (res, started.elapsed().as_nanos() as u64)
            });
            rayon::in_place_scope(|rscope| {
                rscope.spawn(|_| {
                    computed = Some(compute_and_pack_state(
                        params,
                        planned_rows,
                        shape,
                        cur_state,
                    ));
                });
                if let Some(prev_batch) = prev {
                    let started = Instant::now();
                    let wres = write_prev_batch(prev_batch, |b, _| {
                        writer.write_mutation_batch(ms, b).map_err(write_error)
                    });
                    match wres {
                        Ok(rec) => reclaimed = rec,
                        Err(err) => write_err = Some(err),
                    }
                    write_ns = started.elapsed().as_nanos() as u64;
                }
            });
            reader.join().expect("applycal direct prefetch panicked")
        });
        trace.write_ns += write_ns;
        trace.read_ns += read_ns;
        if let Some(err) = write_err {
            return Err(err);
        }
        prefetched = read_res?;
    } else {
        // Fallback when direct-mode overlap is unavailable or tiles could overlap.
        rayon::in_place_scope(|scope| {
            scope.spawn(|_| {
                computed = Some(compute_and_pack_state(
                    params,
                    planned_rows,
                    shape,
                    cur_state,
                ));
            });
            if let Some(prev_batch) = prev {
                let started = Instant::now();
                match write_prev_batch(prev_batch, |b, i| output.write(ms, b, i)) {
                    Ok(rec) => reclaimed = rec,
                    Err(err) => write_err = Some(err),
                }
                write_ns = started.elapsed().as_nanos() as u64;
            }
        });
        trace.write_ns += write_ns;
        if let Some(err) = write_err {
            return Err(err);
        }
        if let Some((slot, handles)) = reclaimed.take() {
            if slot == next_slot {
                handles.restore_into(next_state);
            } else {
                reclaimed = Some((slot, handles));
            }
        }
        if let Some(next_rows) = next_rows {
            let started = Instant::now();
            prefetched = read_packed_batch_from_table(
                ms.main_table(),
                params,
                next_rows,
                next_state,
                cached_shape,
                false,
            )?;
            trace.read_ns += started.elapsed().as_nanos() as u64;
        }
    }
    Ok((computed.expect("computed batch")?, prefetched, reclaimed))
}

/// Execute `chunks` with persistent `TileReadSession`s and double-/triple-buffered
/// read / compute / write overlap. Falls back cleanly per batch if any chunk
/// cannot use packed tiled reads.
pub(super) fn execute_pipelined(
    output: &mut BatchOutput<'_, '_>,
    ms: &mut MeasurementSet,
    params: PackedRunParams<'_>,
    chunks: &[&[ApplyRowPlan]],
    mut fallback: impl FnMut(
        &MeasurementSet,
        &[ApplyRowPlan],
    ) -> Result<MeasurementSetMutationBatch, ApplyExecutionError>,
) -> Result<PipelineTrace, ApplyExecutionError> {
    if chunks.is_empty() {
        return Ok(PipelineTrace::default());
    }
    let overlap_read = !output.is_direct() && !output.observing_hooks();
    let overlap_direct = output.is_direct();
    if !overlap_read && !overlap_direct {
        return execute_sequential(output, ms, params, chunks, fallback);
    }

    let cached_shape = plan_uniform_shape(params);
    let flag_row_tile = if overlap_direct && params.writes_flags {
        output.direct_read_table().and_then(flag_direct_row_tile)
    } else {
        None
    };
    let use_ring3_direct =
        overlap_direct && output.direct_read_table().is_some() && chunks.len() > 1;
    let use_ring3 = (overlap_read && chunks.len() > 1) || use_ring3_direct;
    let ring_len = if use_ring3 { 3 } else { 2 };

    let mut trace = PipelineTrace::default();
    let mut states: Vec<ApplyReadState> = (0..ring_len).map(|_| ApplyReadState::new()).collect();
    let read_started = Instant::now();
    let mut next_shape = read_packed_batch_from_table(
        ms.main_table(),
        params,
        chunks[0],
        &mut states[0],
        cached_shape,
        false,
    )?;
    trace.read_ns += read_started.elapsed().as_nanos() as u64;
    let mut pending: Option<PendingBatch> = None;
    for (idx, planned_rows) in chunks.iter().enumerate() {
        output.begin(idx)?;
        let cur_slot = idx % ring_len;
        let next_slot = (idx + 1) % ring_len;
        let next_rows = chunks.get(idx + 1).copied();
        if let Some(shape) = next_shape.take() {
            let overlap_direct_now = use_ring3_direct
                && next_rows.is_some_and(|nr| {
                    let prev_rows = idx.checked_sub(1).map(|p| chunks[p]);
                    let prev_packed = matches!(pending, Some(PendingBatch::Packed { .. }));
                    direct_read_is_disjoint(
                        params,
                        flag_row_tile,
                        prev_rows,
                        prev_packed,
                        nr,
                        cached_shape.is_some(),
                    )
                });
            let (cur_state, next_state) = split_two_mut(&mut states, cur_slot, next_slot);
            let (computed, prefetched, reclaimed) = run_overlapped_step(
                overlap_read,
                output,
                ms,
                params,
                planned_rows,
                next_rows,
                shape,
                cached_shape,
                cur_state,
                next_state,
                next_slot,
                pending.take(),
                overlap_direct_now,
                &mut trace,
            )?;
            if let Some((slot, handles)) = reclaimed {
                handles.restore_into(&mut states[slot]);
            }
            let handles = ReclaimHandles::from_batch(&computed.batch);
            trace.compute_ns += computed.compute_ns;
            trace.updated_rows += computed.updated_rows;
            trace.flagged_rows += computed.flagged_rows;
            trace.flagged_samples += computed.flagged_samples;
            pending = Some(PendingBatch::Packed {
                index: idx,
                batch: computed.batch,
                handles,
                state_slot: cur_slot,
            });
            next_shape = prefetched;
        } else {
            if let Some(prev_batch) = pending.take() {
                write_pending(output, ms, prev_batch, &mut states, &mut trace)?;
            }
            let batch = fallback(ms, planned_rows)?;
            pending = Some(PendingBatch::Unpacked { index: idx, batch });
            if let Some(nr) = next_rows {
                let started = Instant::now();
                next_shape = read_packed_batch_from_table(
                    ms.main_table(),
                    params,
                    nr,
                    &mut states[next_slot],
                    cached_shape,
                    false,
                )?;
                trace.read_ns += started.elapsed().as_nanos() as u64;
            }
        }
    }
    if let Some(prev_batch) = pending.take() {
        write_pending(output, ms, prev_batch, &mut states, &mut trace)?;
    }
    Ok(trace)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plan::{ApplyMode, SpectralWindowPlan};

    fn test_row(row_index: usize, ddid: i32, spw: i32) -> ApplyRowPlan {
        ApplyRowPlan {
            row_index,
            field_id: 0,
            observation_id: 0,
            calibration_observation_id: 0,
            scan_number: 1,
            data_desc_id: ddid,
            data_spw_id: spw,
            polarization_id: 0,
            antenna1: 0,
            antenna2: 1,
            feed1: 0,
            feed2: 0,
            time_seconds: 0.0,
            interval_seconds: 1.0,
        }
    }

    fn test_plan(rows: Vec<ApplyRowPlan>, spws: Vec<SpectralWindowPlan>) -> ApplyPlan {
        let count = rows.len();
        ApplyPlan {
            measurement_set_path: None,
            apply_mode: ApplyMode::CalFlag,
            requires_corrected_data_column: false,
            selected_rows: rows,
            selected_row_count: count,
            parang: false,
            selected_field_ids: vec![0],
            selected_data_desc_ids: vec![0],
            selected_data_spw_ids: vec![0],
            channel_selections: Default::default(),
            measurement_set_spectral_windows: spws,
            calibration_tables: Vec::new(),
        }
    }

    #[test]
    fn plan_uniform_shape_caches_uniform_and_rejects_mixed_shapes() {
        let chain = ApplyChain {
            tables: Vec::new(),
            steps: Vec::new(),
            data_spw_indices: HashMap::new(),
            table_spw_maps: Vec::new(),
            table_nearest_gainfields: Vec::new(),
            parang: None,
            additive: None,
            legacy_corruption: false,
            legacy_scans: HashMap::new(),
            single_dish_solve: false,
        };
        let mut corr_map = HashMap::new();
        corr_map.insert(0, vec![5, 6, 7, 8]);
        corr_map.insert(1, vec![5, 8]);
        let pool = GeometryCachePool::default();
        let spw0 = SpectralWindowPlan {
            spw_id: 0,
            num_chan: 64,
            ref_frequency_hz: 1.4e9,
            channel_frequencies_hz: vec![1.4e9; 64],
        };
        let spw1 = SpectralWindowPlan {
            spw_id: 1,
            num_chan: 32,
            ref_frequency_hz: 1.5e9,
            channel_frequencies_hz: vec![1.5e9; 32],
        };
        let uniform = test_plan(
            vec![test_row(0, 0, 0), test_row(1, 0, 0)],
            vec![spw0.clone()],
        );
        let params = PackedRunParams {
            plan: &uniform,
            chain: &chain,
            corr_map: &corr_map,
            step_meta: &[],
            pool: &pool,
            observed_column: "DATA",
            writes_corr: true,
            writes_flags: true,
            any_calwt: false,
            has_weight_spectrum: false,
            has_sigma_spectrum: false,
            ms_path: "test.ms",
            inline_unavailable: None,
        };
        assert_eq!(plan_uniform_shape(params), Some([4, 64]));

        let mixed = test_plan(vec![test_row(0, 0, 0), test_row(1, 1, 1)], vec![spw0, spw1]);
        let mixed_params = PackedRunParams {
            plan: &mixed,
            ..params
        };
        assert_eq!(plan_uniform_shape(mixed_params), None);
        assert_eq!(
            chunk_uniform_shape_from_plan(mixed_params, &mixed.selected_rows[..1]),
            Some([4, 64])
        );
        assert_eq!(
            chunk_uniform_shape_from_plan(mixed_params, &mixed.selected_rows),
            None
        );

        let prev = [test_row(0, 0, 0), test_row(63, 0, 0)];
        let disjoint_next = [test_row(128, 0, 0), test_row(191, 0, 0)];
        let overlapping_next = [test_row(80, 0, 0), test_row(120, 0, 0)];
        assert!(direct_read_is_disjoint(
            params,
            Some(32),
            Some(&prev),
            true,
            &disjoint_next,
            true
        ));
        assert!(!direct_read_is_disjoint(
            params,
            Some(32),
            Some(&prev),
            true,
            &overlapping_next,
            true
        ));
        assert!(!direct_read_is_disjoint(
            params,
            Some(32),
            Some(&prev),
            false,
            &disjoint_next,
            true
        ));
        assert!(direct_read_is_disjoint(
            PackedRunParams {
                writes_flags: false,
                ..params
            },
            None,
            Some(&prev),
            false,
            &overlapping_next,
            false
        ));
        assert!(!direct_read_is_disjoint(
            PackedRunParams {
                observed_column: "CORRECTED_DATA",
                ..params
            },
            Some(32),
            Some(&prev),
            true,
            &disjoint_next,
            true
        ));
    }
}
