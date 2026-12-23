// SPDX-License-Identifier: LGPL-3.0-or-later
//! Single-pass streamed `TiledShapeStMan` creation for initial `CORRECTED_DATA`.

use std::collections::BTreeMap;
use std::path::Path;

use casa_core::{ArrayValue, Complex32, PrimitiveType};
use casa_ms::{MeasurementSet, MeasurementSetWriteResources, MsResult};
use casa_tables::streamed_tiled::{
    StreamedTiledShapeColumn, StreamedTiledShapeCubeLayout, StreamedTiledShapeValueType,
    StreamingTiledShapeWriter,
};
use casa_tables::{
    RowChannelSliceMut, TableColumn, TableWriteLock, TileLayoutPlanner, TileReadSession,
};

use super::{CORRECTED, add_scratch_schema, invalid};

const MIN_STREAM_BATCH_BYTES: usize = 1024 * 1024;
const MAX_STREAM_BATCH_BYTES: usize = 32 * 1024 * 1024;
const MAX_STREAM_BATCH_ROWS: usize = 4_096;

/// Create and persist an initial `CORRECTED_DATA` column by streaming `observed`
/// rows once into a `StreamingTiledShapeWriter` (widening `Float32` to
/// `Complex32::new(v, 0.0)` when `observed` is `FLOAT_DATA`).
pub(super) fn install_initial_corrected_from_observed(
    ms: &mut MeasurementSet,
    rows: &[usize],
    observed: &str,
    lock: &mut TableWriteLock,
) -> MsResult<()> {
    let staging = tempfile::tempdir_in(lock.path()).map_err(invalid)?;
    let corrected = stream_initial_corrected_from_observed(
        ms,
        rows,
        observed,
        &staging.path().join("CORRECTED"),
    )?;
    add_scratch_schema(ms, CORRECTED, observed)?;
    lock.record_write();
    ms.main_table_mut()
        .prepare_patch()?
        .using_write_lock(Some(lock))
        .add_streamed_tiled_shape_column(CORRECTED.name(), corrected)?;
    Ok(())
}

fn stream_initial_corrected_from_observed(
    ms: &MeasurementSet,
    rows: &[usize],
    observed: &str,
    temporary: &Path,
) -> MsResult<StreamedTiledShapeColumn> {
    let table = ms.main_table();
    let observed_type = table
        .schema()
        .and_then(|schema| schema.column(observed))
        .and_then(|column| column.data_type());
    let col = table.column_accessor(observed)?;
    let shapes = col
        .array_shapes_uncached(rows)?
        .into_iter()
        .map(|shape| {
            let Some([correlations, channels]) = shape.as_deref() else {
                return Err(invalid("observed data must have a defined rank-2 shape"));
            };
            if *correlations == 0 || *channels == 0 {
                return Err(invalid("observed data must have a non-empty rank-2 shape"));
            }
            Ok([*correlations, *channels])
        })
        .collect::<MsResult<Vec<_>>>()?;

    let mut rows_per_shape = BTreeMap::<[usize; 2], usize>::new();
    for &shape in &shapes {
        *rows_per_shape.entry(shape).or_default() += 1;
    }
    let layouts = rows_per_shape
        .into_iter()
        .map(|(shape, count)| {
            let tiles = TileLayoutPlanner::repository_default()
                .plan_column(&shape, count, std::mem::size_of::<Complex32>())
                .map_err(invalid)?;
            Ok(StreamedTiledShapeCubeLayout::new(
                shape.to_vec(),
                count,
                tiles.tile_shape().to_vec(),
            ))
        })
        .collect::<MsResult<Vec<_>>>()?;

    let big_endian = table
        .stored_endian_format()?
        .is_none_or(casa_tables::EndianFormat::is_big_endian);
    let resources = MeasurementSetWriteResources::from_system_memory(1).map_err(invalid)?;
    let mut writer = StreamingTiledShapeWriter::create(
        temporary,
        StreamedTiledShapeValueType::Complex32,
        layouts,
        resources.available_bytes,
        big_endian,
    )
    .map_err(invalid)?;

    let max_batch_bytes =
        (resources.available_bytes / 4).clamp(MIN_STREAM_BATCH_BYTES, MAX_STREAM_BATCH_BYTES);
    let mut session = TileReadSession::new();
    let mut float_buf = Vec::<f32>::new();
    let mut complex_buf = Vec::<Complex32>::new();
    let mut pos = 0usize;
    while pos < rows.len() {
        let win_end = next_window_end(&shapes, pos, max_batch_bytes);
        let first_shape = shapes[pos];
        let uniform = shapes[pos..win_end].iter().all(|&s| s == first_shape);
        if uniform {
            read_uniform_observed_complex32(
                &col,
                observed_type,
                &rows[pos..win_end],
                first_shape,
                &mut float_buf,
                &mut complex_buf,
                &mut session,
            )?;
            writer
                .push_complex32_rows(&first_shape, win_end - pos, &complex_buf)
                .map_err(invalid)?;
        } else {
            stream_mixed_shape_window(
                &col,
                observed_type,
                &rows[pos..win_end],
                &shapes[pos..win_end],
                &mut float_buf,
                &mut session,
                &mut writer,
            )?;
        }
        pos = win_end;
    }
    writer.finish().map_err(invalid)
}

fn next_window_end(shapes: &[[usize; 2]], start: usize, max_batch_bytes: usize) -> usize {
    let mut end = start;
    let mut bytes = 0usize;
    while end < shapes.len() && end - start < MAX_STREAM_BATCH_ROWS {
        let row_bytes = shapes[end][0]
            .saturating_mul(shapes[end][1])
            .saturating_mul(std::mem::size_of::<Complex32>());
        if end > start && bytes.saturating_add(row_bytes) > max_batch_bytes {
            break;
        }
        bytes = bytes.saturating_add(row_bytes);
        end += 1;
    }
    end
}

fn stream_mixed_shape_window(
    col: &TableColumn<'_>,
    observed_type: Option<PrimitiveType>,
    window_rows: &[usize],
    window_shapes: &[[usize; 2]],
    float_buf: &mut Vec<f32>,
    session: &mut TileReadSession,
    writer: &mut StreamingTiledShapeWriter,
) -> MsResult<()> {
    let mut by_shape = BTreeMap::<[usize; 2], Vec<usize>>::new();
    for (slot, &shape) in window_shapes.iter().enumerate() {
        by_shape.entry(shape).or_default().push(slot);
    }
    let mut shape_bufs = BTreeMap::<[usize; 2], (Vec<Complex32>, usize)>::new();
    let mut shape_rows = Vec::new();
    for (shape, slots) in by_shape {
        shape_rows.clear();
        shape_rows.extend(slots.iter().map(|&slot| window_rows[slot]));
        let mut buf = Vec::new();
        read_uniform_observed_complex32(
            col,
            observed_type,
            &shape_rows,
            shape,
            float_buf,
            &mut buf,
            session,
        )?;
        shape_bufs.insert(shape, (buf, 0));
    }
    let mut slot = 0usize;
    while slot < window_shapes.len() {
        let shape = window_shapes[slot];
        let mut run_end = slot + 1;
        while run_end < window_shapes.len() && window_shapes[run_end] == shape {
            run_end += 1;
        }
        let run_len = run_end - slot;
        let (buf, cursor) = shape_bufs.get_mut(&shape).expect("shape buffer populated");
        let cell_elems = shape[0] * shape[1];
        let slice = &buf[*cursor * cell_elems..(*cursor + run_len) * cell_elems];
        if run_len == 1 {
            writer.push_complex32_row(&shape, slice).map_err(invalid)?;
        } else {
            writer
                .push_complex32_rows(&shape, run_len, slice)
                .map_err(invalid)?;
        }
        *cursor += run_len;
        slot = run_end;
    }
    Ok(())
}

fn read_uniform_observed_complex32(
    col: &TableColumn<'_>,
    observed_type: Option<PrimitiveType>,
    row_indices: &[usize],
    shape: [usize; 2],
    float_buf: &mut Vec<f32>,
    complex_buf: &mut Vec<Complex32>,
    session: &mut TileReadSession,
) -> MsResult<()> {
    let [correlations, channels] = shape;
    let total_elems = row_indices.len() * correlations * channels;
    match observed_type {
        Some(PrimitiveType::Float32) => {
            float_buf.resize(total_elems, 0.0);
            if let Ok(Some(got)) = col
                .fill_array_cells_2d_channel_range_slice_uncached_with_session(
                    row_indices,
                    0,
                    channels,
                    RowChannelSliceMut::Float32(float_buf),
                    session,
                )
                && got.row_count == row_indices.len()
                && got.axis0_count == correlations
                && got.channel_count == channels
            {
                complex_buf.clear();
                complex_buf.reserve(total_elems);
                complex_buf.extend(float_buf.iter().map(|&v| Complex32::new(v, 0.0)));
                return Ok(());
            }
        }
        Some(PrimitiveType::Complex32) => {
            complex_buf.resize(total_elems, Complex32::default());
            if let Ok(Some(got)) = col
                .fill_array_cells_2d_channel_range_slice_uncached_with_session(
                    row_indices,
                    0,
                    channels,
                    RowChannelSliceMut::Complex32(complex_buf),
                    session,
                )
                && got.row_count == row_indices.len()
                && got.axis0_count == correlations
                && got.channel_count == channels
            {
                return Ok(());
            }
        }
        _ => {}
    }
    let cells = col.array_cells_owned_uncached(row_indices)?;
    complex_buf.clear();
    complex_buf.reserve(total_elems);
    for cell in cells {
        match cell {
            Some(ArrayValue::Float32(arr)) => {
                if arr.shape() != shape {
                    return Err(invalid("observed visibility shape mismatch"));
                }
                if crate::execute::fortran_2d_shape(&arr) == Some(shape)
                    && let Some(slice) = arr.as_slice_memory_order()
                {
                    complex_buf.extend(slice.iter().map(|&v| Complex32::new(v, 0.0)));
                } else {
                    for ch in 0..channels {
                        for corr in 0..correlations {
                            complex_buf.push(Complex32::new(arr[[corr, ch]], 0.0));
                        }
                    }
                }
            }
            Some(ArrayValue::Complex32(arr)) => {
                if arr.shape() != shape {
                    return Err(invalid("observed visibility shape mismatch"));
                }
                if crate::execute::fortran_2d_shape(&arr) == Some(shape)
                    && let Some(slice) = arr.as_slice_memory_order()
                {
                    complex_buf.extend_from_slice(slice);
                } else {
                    for ch in 0..channels {
                        for corr in 0..correlations {
                            complex_buf.push(arr[[corr, ch]]);
                        }
                    }
                }
            }
            Some(_) => return Err(invalid("expected Float32 or Complex32 observed visibility")),
            None => return Err(invalid("observed visibility is undefined")),
        }
    }
    Ok(())
}
