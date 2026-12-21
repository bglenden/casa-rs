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
}

struct ReclaimHandles {
    data: Option<Arc<Vec<Complex32>>>,
    flags: Option<Arc<Vec<bool>>>,
    weights: Option<Arc<Vec<f32>>>,
    ws: Option<Arc<Vec<f32>>>,
}

impl ReclaimHandles {
    fn from_batch(batch: &MeasurementSetMutationBatch) -> Self {
        let mut handles = Self {
            data: None,
            flags: None,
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

pub(super) fn read_packed_batch(
    ms: &MeasurementSet,
    params: PackedRunParams<'_>,
    planned_rows: &[ApplyRowPlan],
    state: &mut ApplyReadState,
) -> Result<Option<[usize; 2]>, ApplyExecutionError> {
    if params.observed_column == "FLOAT_DATA" || planned_rows.is_empty() {
        return Ok(None);
    }
    let table = ms.main_table();
    state.row_indices.clear();
    state
        .row_indices
        .extend(planned_rows.iter().map(|row| row.row_index));
    let Some([n_corr, n_chan]) = read_uniform_shape(
        table,
        params.observed_column,
        &state.row_indices,
        params.ms_path,
    )?
    else {
        return Ok(None);
    };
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
    if !(data_ok && flag_ok && ws_ok && sigma_ok?) {
        return Ok(None);
    }
    Ok(Some([n_corr, n_chan]))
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
) -> Result<(usize, usize), ApplyExecutionError> {
    let cell_len = n_corr * n_chan;
    let has_ws = params.any_calwt && params.has_weight_spectrum;
    let has_sigma_ws = params.has_sigma_spectrum;
    let run_chunk = |rows: &[ApplyRowPlan],
                     data: &mut [Complex32],
                     mut flags: Option<&mut [bool]>,
                     mut weights: Option<&mut [f32]>,
                     mut ws: Option<&mut [f32]>,
                     cache: &mut RowGeometryCache,
                     scratch: &mut RowScratch,
                     chunk: &mut ChunkContext|
     -> Result<(usize, usize), ApplyExecutionError> {
        if has_sigma_ws && let Some(ws_all) = ws.as_deref_mut() {
            for sigma in ws_all.iter_mut() {
                *sigma = if *sigma > 0.0 {
                    1.0 / (*sigma * *sigma)
                } else {
                    0.0
                };
            }
        }
        let (mut flagged_rows, mut flagged_samples) = (0usize, 0usize);
        for (i, row) in rows.iter().enumerate() {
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
            let (d_off, w_off) = (i * cell_len, i * n_corr);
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
            flagged_samples += nf;
            flagged_rows += usize::from(full);
        }
        Ok((flagged_rows, flagged_samples))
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
    let totals: Result<Vec<(usize, usize)>, ApplyExecutionError> = tasks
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
        .fold((0, 0), |(ra, sa), (rb, sb)| (ra + rb, sa + sb)))
}

struct ComputedBatch {
    batch: MeasurementSetMutationBatch,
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
    let (flagged_rows, flagged_samples) = run_packed_slices(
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
        columns.push(MeasurementSetMutationColumnBatch {
            name: "FLAG".to_string(),
            values: MeasurementSetMutationColumnValues::BoolGrid {
                cell_shape: [n_corr, n_chan],
                values: Arc::new(std::mem::take(&mut state.flag_buf)),
            },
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
    states: &mut [ApplyReadState; 2],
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
            trace.updated_rows += planned_rows.len();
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

#[allow(clippy::too_many_arguments)]
fn run_overlapped_step(
    overlap_read: bool,
    output: &mut BatchOutput<'_, '_>,
    ms: &mut MeasurementSet,
    params: PackedRunParams<'_>,
    planned_rows: &[ApplyRowPlan],
    next_rows: Option<&[ApplyRowPlan]>,
    shape: [usize; 2],
    cur_state: &mut ApplyReadState,
    next_state: &mut ApplyReadState,
    next_slot: usize,
    prev: Option<PendingBatch>,
    trace: &mut PipelineTrace,
) -> Result<(ComputedBatch, Option<[usize; 2]>), ApplyExecutionError> {
    let mut computed = None;
    let mut prefetched = None;
    let mut prefetch_ns = 0u64;
    let mut write_ns = 0u64;
    let mut write_err: Option<ApplyExecutionError> = None;
    let mut read_err: Option<ApplyExecutionError> = None;
    let mut reclaimed: Option<(usize, ReclaimHandles)> = None;
    if overlap_read {
        // Staged mode never mutates `ms`, so we overlap `compute(i)` on Rayon
        // with `write(i-1)` to the spool and `read(i+1)` from `ms`.
        let ms_ref: &MeasurementSet = &*ms;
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
                match write_prev_batch(prev_batch, |b, i| output.write_staged(b, i)) {
                    Ok(rec) => reclaimed = rec,
                    Err(err) => write_err = Some(err),
                }
                write_ns = started.elapsed().as_nanos() as u64;
            }
            if write_err.is_none()
                && let Some(next_rows) = next_rows
            {
                if let Some((slot, handles)) = reclaimed.take()
                    && slot == next_slot
                {
                    handles.restore_into(next_state);
                }
                let started = Instant::now();
                match read_packed_batch(ms_ref, params, next_rows, next_state) {
                    Ok(s) => prefetched = s,
                    Err(err) => read_err = Some(err),
                }
                prefetch_ns = started.elapsed().as_nanos() as u64;
            }
        });
        trace.write_ns += write_ns;
        trace.read_ns += prefetch_ns;
        if let Some(err) = write_err {
            return Err(err);
        }
        if let Some(err) = read_err {
            return Err(err);
        }
    } else {
        // Direct mode mutates `ms` in `output.write`, so we overlap `compute(i)`
        // on Rayon with `write(i-1)` on the calling thread, then read `i+1`.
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
        if let Some((slot, handles)) = reclaimed.take()
            && slot == next_slot
        {
            handles.restore_into(next_state);
        }
        if let Some(next_rows) = next_rows {
            let started = Instant::now();
            prefetched = read_packed_batch(ms, params, next_rows, next_state)?;
            trace.read_ns += started.elapsed().as_nanos() as u64;
        }
    }
    Ok((computed.expect("computed batch")?, prefetched))
}

/// Execute `chunks` with persistent `TileReadSession`s and double-buffered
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

    let mut trace = PipelineTrace::default();
    let mut states = [ApplyReadState::new(), ApplyReadState::new()];
    let read_started = Instant::now();
    let mut next_shape = read_packed_batch(ms, params, chunks[0], &mut states[0])?;
    trace.read_ns += read_started.elapsed().as_nanos() as u64;
    let mut pending: Option<PendingBatch> = None;
    for (idx, planned_rows) in chunks.iter().enumerate() {
        output.begin(idx)?;
        let cur_slot = idx & 1;
        let next_slot = cur_slot ^ 1;
        if let Some(shape) = next_shape.take() {
            let [state_a, state_b] = &mut states;
            let (cur_state, next_state) = if cur_slot == 0 {
                (state_a, state_b)
            } else {
                (state_b, state_a)
            };
            let (computed, prefetched) = run_overlapped_step(
                overlap_read,
                output,
                ms,
                params,
                planned_rows,
                chunks.get(idx + 1).copied(),
                shape,
                cur_state,
                next_state,
                next_slot,
                pending.take(),
                &mut trace,
            )?;
            let handles = ReclaimHandles::from_batch(&computed.batch);
            trace.compute_ns += computed.compute_ns;
            trace.updated_rows += planned_rows.len();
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
            if let Some(next_rows) = chunks.get(idx + 1) {
                let started = Instant::now();
                next_shape = read_packed_batch(ms, params, next_rows, &mut states[next_slot])?;
                trace.read_ns += started.elapsed().as_nanos() as u64;
            }
        }
    }
    if let Some(prev_batch) = pending.take() {
        write_pending(output, ms, prev_batch, &mut states, &mut trace)?;
    }
    Ok(trace)
}
