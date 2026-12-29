// SPDX-License-Identifier: LGPL-3.0-or-later
//! Direct tiled replacement path for `clearcal` scratch columns.

use super::*;

const SHAPE_CHUNK: usize = 65_536;
const MAX_CHUNK_BYTES: usize = 64 * 1024 * 1024;

pub(super) fn can_patch_tiled_replace(
    ms: &MeasurementSet,
    columns: &[VisibilityDataColumn],
    observed: &str,
) -> bool {
    if columns.contains(&CORRECTED) && observed != DATA.name() {
        return false;
    }
    let table = ms.main_table();
    if table.is_virtual_column(observed) {
        return false;
    }
    let Some(schema) = table.schema() else {
        return false;
    };
    if schema
        .columns()
        .iter()
        .any(|col| table.is_virtual_column(col.name()))
    {
        return false;
    }
    let managers = table.data_manager_info();
    columns.iter().all(|column| {
        let name = column.name();
        schema.column(name).and_then(|col| col.data_type()) == Some(PrimitiveType::Complex32)
            && managers.iter().any(|dm| {
                dm.columns.len() == 1
                    && dm.columns[0] == name
                    && matches!(dm.dm_type.as_str(), "TiledShapeStMan" | "TiledColumnStMan")
            })
    })
}

pub(super) fn data_accessor_packed_complex32(
    accessor: &casa_tables::TableColumn<'_>,
    rows: &[usize],
    expected_shape: [usize; 2],
) -> MsResult<Option<Vec<Complex32>>> {
    let Some(ArrayValue::Complex32(array)) = accessor.packed_2d_cells_uncached(rows)? else {
        return Ok(None);
    };
    Ok(unpack_packed_fortran_3d(array, rows.len(), expected_shape))
}

fn unpack_packed_fortran_3d(
    array: ArrayD<Complex32>,
    expected_rows: usize,
    expected_shape: [usize; 2],
) -> Option<Vec<Complex32>> {
    let [c, ch] = expected_shape;
    if array.shape() != [c, ch, expected_rows] || c == 0 || ch == 0 {
        return None;
    }
    let strides = array.strides();
    let f_order = (c == 1 || strides[0] == 1)
        && (ch == 1 || strides[1] == c as isize)
        && (expected_rows == 1 || strides[2] == (c * ch) as isize);
    if !f_order {
        return None;
    }
    let (values, offset) = array.into_raw_vec_and_offset();
    (offset == Some(0) && values.len() == c * ch * expected_rows).then_some(values)
}

fn fill_model_packed(
    rows: &[ResolvedMsSelectionRow],
    order: &[usize],
    shape: [usize; 2],
    polarizations: &BTreeMap<i32, Vec<Complex32>>,
    cell_buf: &mut Vec<Complex32>,
    model_buf: &mut Vec<Complex32>,
) -> MsResult<Option<Complex32>> {
    let [correlations, channels] = shape;
    let first_pol = rows[order[0]].polarization_id;
    let same_pol = order.iter().all(|&i| rows[i].polarization_id == first_pol);
    if same_pol {
        let model = polarizations
            .get(&first_pol)
            .ok_or_else(|| invalid("invalid POLARIZATION_ID"))?;
        if model.len() != correlations {
            return Err(invalid("POLARIZATION does not agree with DATA"));
        }
        if model.iter().all(|&v| v == model[0]) {
            return Ok(Some(model[0]));
        }
        cell_buf.clear();
        cell_buf.extend(model.iter().copied().cycle().take(correlations * channels));
        model_buf.clear();
        model_buf.reserve(order.len() * cell_buf.len());
        for _ in order {
            model_buf.extend_from_slice(cell_buf);
        }
        return Ok(None);
    }
    model_buf.clear();
    model_buf.reserve(order.len() * correlations * channels);
    for &i in order {
        let model = polarizations
            .get(&rows[i].polarization_id)
            .ok_or_else(|| invalid("invalid POLARIZATION_ID"))?;
        if model.len() != correlations {
            return Err(invalid("POLARIZATION does not agree with DATA"));
        }
        model_buf.extend(model.iter().copied().cycle().take(correlations * channels));
    }
    Ok(None)
}

/// Patch one common channel span while the existing write plan admits all
/// selected rows in one batch. Other layouts use the ordinary mutation path.
pub(super) fn try_patch_channel_span(
    ms: &mut MeasurementSet,
    rows: &[ResolvedMsSelectionRow],
    columns: &[VisibilityDataColumn],
    ranges: &BTreeMap<i32, Range<usize>>,
    polarizations: &BTreeMap<i32, Vec<Complex32>>,
    lock: &mut TableWriteLock,
) -> MsResult<bool> {
    let Some((&spw, range)) = ranges.first_key_value() else {
        return Ok(false);
    };
    if ranges.len() != 1
        || range.is_empty()
        || rows.is_empty()
        || rows.len() > SHAPE_CHUNK
        || rows.iter().any(|row| row.spectral_window_id != spw)
        || !columns.contains(&CORRECTED)
        || !can_patch_tiled_replace(ms, columns, DATA.name())
        || !rows.windows(2).all(|w| w[0].row_index < w[1].row_index)
    {
        return Ok(false);
    }
    let indices: Vec<_> = rows.iter().map(|r| r.row_index).collect();
    let accessor = ms.main_table().column_accessor(DATA.name())?;
    let shapes = accessor.array_shapes_uncached(&indices)?;
    let Some(&[corr, chan]) = shapes.first().and_then(|s| s.as_deref()) else {
        return Ok(false);
    };
    if corr == 0 || range.end > chan || !shapes.iter().all(|s| s.as_deref() == Some(&[corr, chan]))
    {
        return Ok(false);
    }
    let samples = rows.len().saturating_mul(range.len()).saturating_mul(corr);
    if samples > MAX_CHUNK_BYTES / std::mem::size_of::<Complex32>() {
        return Ok(false);
    }
    // Check every destination before touching the first scratch column.
    for column in columns {
        if ms
            .main_table()
            .column_accessor(column.name())?
            .array_shapes_uncached(&indices)?
            != shapes
        {
            return Ok(false);
        }
    }
    let mut observed = vec![Complex32::default(); samples];
    let shape = [corr, range.len()];
    if !fill_channel_range(
        &accessor,
        &indices,
        range.start,
        shape,
        &mut observed,
        &mut casa_tables::TileReadSession::new(),
    ) {
        return Ok(false);
    }
    let mut model = Vec::new();
    if columns.contains(&MODEL) {
        let order: Vec<_> = (0..rows.len()).collect();
        if let Some(constant) = fill_model_packed(
            rows,
            &order,
            shape,
            polarizations,
            &mut Vec::new(),
            &mut model,
        )? {
            model.resize(samples, constant);
        }
    }
    let present: Vec<_> = indices.into_iter().enumerate().collect();
    let products: Vec<_> = (0..corr).collect();
    for column in columns {
        let values = if *column == CORRECTED {
            &observed
        } else {
            &model
        };
        let patch = casa_tables::TiledComplex32WindowPatch {
            present: &present,
            first_channel: range.start,
            cell_channels: chan,
            cell_correlations: corr,
            products: &products,
            values: ndarray::ArrayView3::from_shape((rows.len(), range.len(), corr), values)
                .map_err(invalid)?,
            written: None,
        };
        if !ms
            .main_table_mut()
            .prepare_patch()?
            .using_write_lock(Some(lock))
            .patch_tiled_complex32_window(column.name(), &patch)?
        {
            return Ok(false);
        }
        lock.record_write();
    }
    Ok(true)
}

pub(super) fn try_patch_replace_holding(
    ms: &mut MeasurementSet,
    rows: &[ResolvedMsSelectionRow],
    columns: &[VisibilityDataColumn],
    observed: &str,
    lock: &mut TableWriteLock,
) -> MsResult<bool> {
    if !can_patch_tiled_replace(ms, columns, observed) {
        return Ok(false);
    }
    let mut order: Vec<usize> = (0..rows.len()).collect();
    if !rows.windows(2).all(|w| w[0].row_index < w[1].row_index) {
        order.sort_unstable_by_key(|&i| rows[i].row_index);
        if !order
            .windows(2)
            .all(|w| rows[w[0]].row_index < rows[w[1]].row_index)
        {
            return Ok(false);
        }
    }
    let resources = MeasurementSetWriteResources::from_system_memory(2).map_err(invalid)?;
    let max_chunk_bytes = (resources.available_bytes / 2).clamp(1, MAX_CHUNK_BYTES);
    let polarizations = if columns.contains(&MODEL) {
        model_polarizations(ms)?
    } else {
        BTreeMap::new()
    };
    let mut row_indices = Vec::new();
    let mut cell_buf = Vec::new();
    let mut model_buf = Vec::new();
    let mut data_buf = Vec::new();
    let mut data_session = casa_tables::TileReadSession::new();
    let write_corrected = columns.contains(&CORRECTED);
    let write_model = columns.contains(&MODEL);
    for shape_order in order.chunks(SHAPE_CHUNK) {
        row_indices.clear();
        row_indices.extend(shape_order.iter().map(|&i| rows[i].row_index));
        let shapes = ms
            .main_table()
            .column_accessor(observed)?
            .array_shapes_uncached(&row_indices)?;
        let mut run_start = 0;
        while run_start < shape_order.len() {
            let Some([correlations, channels]) = shapes[run_start].as_deref() else {
                return Err(invalid("DATA is undefined"));
            };
            let shape = [*correlations, *channels];
            if *correlations == 0 || *channels == 0 {
                return Ok(false);
            }
            let mut run_end = run_start + 1;
            while run_end < shape_order.len()
                && shapes[run_end].as_deref() == Some(shape.as_slice())
            {
                run_end += 1;
            }
            let cell_bytes = correlations
                .saturating_mul(*channels)
                .saturating_mul(std::mem::size_of::<Complex32>())
                .max(1);
            let chunk_rows = (max_chunk_bytes / cell_bytes).max(1);
            let mut pos = run_start;
            while pos < run_end {
                let end = (pos + chunk_rows).min(run_end);
                let chunk_order = &shape_order[pos..end];
                let chunk_indices = &row_indices[pos..end];
                let mut model_constant = None;
                let mut read_ok = true;
                if write_corrected && write_model {
                    let (read_res, model_res) = rayon::join(
                        || {
                            read_packed_complex32_into(
                                ms.main_table(),
                                observed,
                                chunk_indices,
                                shape,
                                &mut data_buf,
                                &mut data_session,
                            )
                        },
                        || {
                            fill_model_packed(
                                rows,
                                chunk_order,
                                shape,
                                &polarizations,
                                &mut cell_buf,
                                &mut model_buf,
                            )
                        },
                    );
                    read_ok = read_res?;
                    model_constant = Some(model_res?);
                } else if write_corrected {
                    read_ok = read_packed_complex32_into(
                        ms.main_table(),
                        observed,
                        chunk_indices,
                        shape,
                        &mut data_buf,
                        &mut data_session,
                    )?;
                }
                if write_corrected {
                    if !read_ok {
                        return Ok(false);
                    }
                    if !ms
                        .main_table_mut()
                        .prepare_patch()?
                        .using_write_lock(Some(lock))
                        .patch_tiled_complex32_rows(
                            CORRECTED.name(),
                            chunk_indices,
                            shape,
                            &data_buf,
                        )?
                    {
                        return Ok(false);
                    }
                    lock.record_write();
                }
                if write_model {
                    let constant = match model_constant {
                        Some(constant) => constant,
                        None => fill_model_packed(
                            rows,
                            chunk_order,
                            shape,
                            &polarizations,
                            &mut cell_buf,
                            &mut model_buf,
                        )?,
                    };
                    let patched = match constant {
                        Some(constant) => ms
                            .main_table_mut()
                            .prepare_patch()?
                            .using_write_lock(Some(lock))
                            .patch_tiled_complex32_constant(
                                MODEL.name(),
                                chunk_indices,
                                shape,
                                constant,
                            )?,
                        None => ms
                            .main_table_mut()
                            .prepare_patch()?
                            .using_write_lock(Some(lock))
                            .patch_tiled_complex32_rows(
                                MODEL.name(),
                                chunk_indices,
                                shape,
                                &model_buf,
                            )?,
                    };
                    if !patched {
                        return Ok(false);
                    }
                    lock.record_write();
                }
                pos = end;
            }
            run_start = run_end;
        }
    }
    Ok(true)
}

fn read_packed_complex32_into(
    table: &casa_tables::Table,
    column: &str,
    rows: &[usize],
    shape: [usize; 2],
    out: &mut Vec<Complex32>,
    session: &mut casa_tables::TileReadSession,
) -> MsResult<bool> {
    let total = rows.len() * shape[0] * shape[1];
    out.resize(total, Complex32::default());
    let accessor = table.column_accessor(column)?;
    if fill_channel_range(&accessor, rows, 0, shape, out, session) {
        return Ok(true);
    }
    let Some(packed) = data_accessor_packed_complex32(&accessor, rows, shape)? else {
        return Ok(false);
    };
    *out = packed;
    Ok(true)
}

fn fill_channel_range(
    accessor: &casa_tables::TableColumn<'_>,
    rows: &[usize],
    first_channel: usize,
    [correlations, channels]: [usize; 2],
    out: &mut [Complex32],
    session: &mut casa_tables::TileReadSession,
) -> bool {
    let read = accessor.fill_array_cells_2d_channel_range_slice_uncached_with_session(
        rows,
        first_channel,
        channels,
        casa_tables::RowChannelSliceMut::Complex32(out),
        session,
    );
    matches!(read, Ok(Some(got))
        if got.row_count == rows.len()
            && got.axis0_count == correlations
            && got.channel_count == channels)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use casa_core::Complex32;
    use casa_ms::selection::ResolvedMsSelectionRow;
    use ndarray::{ArrayD, IxDyn, ShapeBuilder};

    use super::{fill_model_packed, unpack_packed_fortran_3d};

    fn selection_row(row_index: usize, polarization_id: i32) -> ResolvedMsSelectionRow {
        ResolvedMsSelectionRow {
            row_index,
            field_id: 0,
            data_desc_id: 0,
            spectral_window_id: 0,
            polarization_id,
            antenna1_id: 0,
            antenna2_id: 1,
            flag_row: false,
            time_mjd_seconds: 0.0,
        }
    }

    #[test]
    fn unpack_packed_fortran_3d_accepts_fortran_and_rejects_c_order() {
        let values: Vec<Complex32> = (0..12)
            .map(|i| Complex32::new(i as f32, -(i as f32)))
            .collect();
        let fortran = ArrayD::from_shape_vec(IxDyn(&[2, 3, 2]).f(), values.clone()).unwrap();
        assert_eq!(
            unpack_packed_fortran_3d(fortran, 2, [2, 3]),
            Some(values.clone())
        );
        let c_order = ArrayD::from_shape_vec(IxDyn(&[2, 3, 2]), values).unwrap();
        assert!(unpack_packed_fortran_3d(c_order, 2, [2, 3]).is_none());
    }

    #[test]
    fn fill_model_packed_handles_constant_uniform_and_mixed_polarizations() {
        let mut polarizations = BTreeMap::new();
        polarizations.insert(0, vec![Complex32::new(1.0, 0.0), Complex32::new(1.0, 0.0)]);
        polarizations.insert(1, vec![Complex32::new(1.0, 0.0), Complex32::new(0.0, 0.0)]);
        let mut cell = Vec::new();
        let mut packed = Vec::new();

        let same_const = [selection_row(0, 0), selection_row(1, 0)];
        assert_eq!(
            fill_model_packed(
                &same_const,
                &[0, 1],
                [2, 3],
                &polarizations,
                &mut cell,
                &mut packed
            )
            .unwrap(),
            Some(Complex32::new(1.0, 0.0))
        );

        let same_pattern = [selection_row(0, 1), selection_row(1, 1)];
        assert_eq!(
            fill_model_packed(
                &same_pattern,
                &[0, 1],
                [2, 3],
                &polarizations,
                &mut cell,
                &mut packed
            )
            .unwrap(),
            None
        );
        let expected_pol1 = [
            Complex32::new(1.0, 0.0),
            Complex32::new(0.0, 0.0),
            Complex32::new(1.0, 0.0),
            Complex32::new(0.0, 0.0),
            Complex32::new(1.0, 0.0),
            Complex32::new(0.0, 0.0),
        ];
        assert_eq!(&packed[..6], &expected_pol1);
        assert_eq!(&packed[6..], &expected_pol1);

        let mixed = [selection_row(0, 0), selection_row(1, 1)];
        assert_eq!(
            fill_model_packed(
                &mixed,
                &[0, 1],
                [2, 3],
                &polarizations,
                &mut cell,
                &mut packed
            )
            .unwrap(),
            None
        );
        assert!(packed[..6].iter().all(|&v| v == Complex32::new(1.0, 0.0)));
        assert_eq!(&packed[6..], &expected_pol1);
    }
}
