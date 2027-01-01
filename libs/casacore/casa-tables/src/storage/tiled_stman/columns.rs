// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

fn resolve_bound_descs<'a>(
    table_desc: &'a TableDescContents,
    bound_cols: &[(usize, &PlainColumnEntry)],
) -> Result<Vec<&'a ColumnDescContents>, StorageError> {
    bound_cols
        .iter()
        .map(|(desc_idx, _)| {
            table_desc.columns.get(*desc_idx).ok_or_else(|| {
                StorageError::FormatMismatch(format!(
                    "tiled column desc index {desc_idx} out of range for table description ({} columns)",
                    table_desc.columns.len()
                ))
            })
        })
        .collect()
}

fn try_vec_none<T>(len: usize, what: &str) -> Result<Vec<Option<T>>, StorageError> {
    let mut values = Vec::new();
    values.try_reserve_exact(len).map_err(|_| {
        StorageError::FormatMismatch(format!("cannot allocate {len} slots for {what}"))
    })?;
    values.resize_with(len, || None);
    Ok(values)
}

fn validate_cube_layout_and_offset(
    tile_types: &[CasacoreDataType],
    cube: &TsmCubeInfo,
) -> Result<(usize, usize, Vec<usize>, usize), StorageError> {
    if cube.tile_shape.len() != cube.cube_shape.len() || cube.tile_shape.contains(&0) {
        return Err(StorageError::FormatMismatch(format!(
            "invalid tile shape {:?} for cube shape {:?}",
            cube.tile_shape, cube.cube_shape
        )));
    }
    let file_offset = usize::try_from(cube.file_offset).map_err(|_| {
        StorageError::FormatMismatch(format!("invalid TSMCube file offset: {}", cube.file_offset))
    })?;
    let (bucket_size, col_offsets) = checked_tile_layout(tile_types, &cube.tile_shape)?;
    let cube_nelem = checked_storage_product(&cube.cube_shape, "cube elements")?;
    Ok((file_offset, bucket_size, col_offsets, cube_nelem))
}

#[allow(clippy::too_many_arguments)]
fn reconstruct_cube_column_checked(
    file_data: &[u8],
    file_offset: usize,
    cube_shape: &[usize],
    tile_shape: &[usize],
    col_offset_in_tile: usize,
    bucket_size: usize,
    dt: CasacoreDataType,
    elem_size: usize,
    cube_nelem: usize,
) -> Result<Vec<u8>, StorageError> {
    // Guard against OOM in `reconstruct_cube_column`: when `cube_nelem == 0`
    // (`nr_tiles == 0`), `reconstruct_cube_column` skips the file-size check
    // yet allocates `vec![0u8; nrpixels]` for `TpBool` scratch.
    if cube_nelem == 0 {
        return Ok(Vec::new());
    }
    reconstruct_cube_column(
        file_data,
        file_offset,
        cube_shape,
        tile_shape,
        col_offset_in_tile,
        bucket_size,
        dt,
        elem_size,
    )
}

fn checked_row_slice(
    raw: &[u8],
    pos_in_cube: usize,
    cell_nelem: usize,
    elem_size: usize,
) -> Result<Option<&[u8]>, StorageError> {
    let row_bytes = cell_nelem
        .checked_mul(elem_size)
        .ok_or_else(|| StorageError::FormatMismatch("tiled row byte size overflow".into()))?;
    let start = pos_in_cube
        .checked_mul(row_bytes)
        .ok_or_else(|| StorageError::FormatMismatch("tiled row byte offset overflow".into()))?;
    let end = start
        .checked_add(row_bytes)
        .ok_or_else(|| StorageError::FormatMismatch("tiled row byte end overflow".into()))?;
    if end > raw.len() {
        return Ok(None);
    }
    Ok(Some(&raw[start..end]))
}

struct CubeColumnData {
    raw: Vec<u8>,
    cell_shape: Vec<usize>,
    cell_nelem: usize,
}

fn reconstruct_all_cubes(
    table_path: &Path,
    dm_seq_nr: u32,
    header: &TiledStManHeader,
    has_data: bool,
) -> Result<Vec<Vec<Option<CubeColumnData>>>, StorageError> {
    let tile_types = &header.col_data_types;
    if !has_data {
        return Ok((0..header.cubes.len()).map(|_| Vec::new()).collect());
    }
    let mut file_cache: std::collections::HashMap<u32, Vec<u8>> = std::collections::HashMap::new();
    let mut cube_col_data: Vec<Vec<Option<CubeColumnData>>> =
        Vec::with_capacity(header.cubes.len());

    for cube in &header.cubes {
        let mut cols = Vec::with_capacity(tile_types.len());
        let Ok(fseq) = u32::try_from(cube.file_seq_nr) else {
            cols.resize_with(tile_types.len(), || None);
            cube_col_data.push(cols);
            continue;
        };
        if cube.cube_shape.is_empty() {
            cols.resize_with(tile_types.len(), || None);
            cube_col_data.push(cols);
            continue;
        }
        let (file_offset, bucket_size, col_offsets, cube_nelem) =
            validate_cube_layout_and_offset(tile_types, cube)?;
        if let std::collections::hash_map::Entry::Vacant(e) = file_cache.entry(fseq) {
            let path = tsm_data_path(table_path, dm_seq_nr, fseq);
            let data = DataFile::read_all(&path).map_err(|err| {
                StorageError::FormatMismatch(format!("cannot read {}: {err}", path.display()))
            })?;
            e.insert(data);
        }
        let file_data = &file_cache[&fseq];
        let cell_ndim = cube.cube_shape.len() - 1;
        let cell_shape: Vec<usize> = cube.cube_shape[..cell_ndim].to_vec();
        let cell_nelem = checked_storage_product(&cell_shape, "cube cell elements")?;

        for (tile_idx, &dt) in tile_types.iter().enumerate() {
            let elem_size = tile_element_size(dt);
            if elem_size == 0 {
                cols.push(None);
                continue;
            }
            let raw = reconstruct_cube_column_checked(
                file_data,
                file_offset,
                &cube.cube_shape,
                &cube.tile_shape,
                col_offsets[tile_idx],
                bucket_size,
                dt,
                elem_size,
                cube_nelem,
            )?;
            cols.push(Some(CubeColumnData {
                raw,
                cell_shape: cell_shape.clone(),
                cell_nelem,
            }));
        }
        cube_col_data.push(cols);
    }
    Ok(cube_col_data)
}

/// Load columns from a tiled storage manager into row records.
///
/// This is the main entry point called from `CompositeStorage::load_plain_table`.
pub(crate) fn load_tiled_columns(
    table_path: &Path,
    dm: &DataManagerEntry,
    table_desc: &TableDescContents,
    bound_cols: &[(usize, &PlainColumnEntry)],
    rows: &mut [RecordValue],
    undefined_cells: &mut [HashSet<String>],
    nrrow: usize,
) -> Result<(), StorageError> {
    let header_path = table_path.join(format!("table.f{}", dm.seq_nr));
    let (variant, header) = read_tiled_header(&header_path)?;

    let col_descs = resolve_bound_descs(table_desc, bound_cols)?;
    let tiles = tile_columns(&variant, Cow::Owned(header), &col_descs, table_desc, nrrow)?;

    match variant {
        TiledVariant::Column { .. } => load_tiled_column_stman(
            table_path,
            dm.seq_nr,
            &tiles,
            &col_descs,
            rows,
            undefined_cells,
            nrrow,
        ),
        TiledVariant::Shape {
            nr_used_row_map,
            ref row_map,
            ref cube_map,
            ref pos_map,
            ..
        } => load_tiled_shape_stman(
            table_path,
            dm.seq_nr,
            &tiles,
            &col_descs,
            rows,
            undefined_cells,
            nrrow,
            &ShapeRowMapping {
                nr_used_row_map,
                row_map,
                cube_map,
                pos_map,
            },
        ),
        TiledVariant::Cell { .. } => load_tiled_cell_stman(
            table_path,
            dm.seq_nr,
            &tiles,
            &col_descs,
            rows,
            undefined_cells,
            nrrow,
        ),
        TiledVariant::Data {
            ref row_map,
            ref cube_map,
            ref pos_map,
            ..
        } => load_tiled_data_stman(
            table_path,
            dm.seq_nr,
            &tiles,
            &col_descs,
            rows,
            undefined_cells,
            nrrow,
            row_map,
            cube_map,
            pos_map,
        ),
    }
}

pub(crate) fn collect_tiled_scalar_columns(
    table_path: &Path,
    dm: &DataManagerEntry,
    table_desc: &TableDescContents,
    all_bound_cols: &[(usize, &PlainColumnEntry)],
    requested_columns: Option<&HashSet<&str>>,
    nrrow: usize,
    columns: &mut HashMap<String, Vec<Option<ScalarValue>>>,
) -> Result<(), StorageError> {
    let header_path = table_path.join(format!("table.f{}", dm.seq_nr));
    let (variant, header) = read_tiled_header(&header_path)?;
    let col_descs = resolve_bound_descs(table_desc, all_bound_cols)?;
    let tiles = tile_columns(&variant, Cow::Owned(header), &col_descs, table_desc, nrrow)?;
    let header = &*tiles.header;

    for (col_idx, col_desc) in col_descs.iter().enumerate() {
        if col_desc.is_array
            || requested_columns
                .is_some_and(|requested| !requested.contains(col_desc.col_name.as_str()))
        {
            continue;
        }
        match tiles.roles[col_idx] {
            TiledColumnRole::Data(_) => {
                return Err(StorageError::FormatMismatch(format!(
                    "column '{}' is a {} scalar data column; scalar tiled data is not supported",
                    col_desc.col_name,
                    variant.manager_name()
                )));
            }
            TiledColumnRole::Id => {
                let mut values = try_vec_none(nrrow, "tiled id scalar column")?;
                let mut cube_scalars: Vec<Option<ScalarValue>> = vec![None; header.cubes.len()];
                for (row_idx, slot) in values.iter_mut().enumerate() {
                    let Some((cube_idx, _)) =
                        metadata_shapes::row_location(&variant, header, row_idx)?
                    else {
                        continue;
                    };
                    if cube_idx >= header.cubes.len() {
                        continue;
                    }
                    if cube_scalars[cube_idx].is_none() {
                        let Value::Scalar(scalar) =
                            coord_columns::hypercube_id_cell(&header.cubes[cube_idx], col_desc)?
                        else {
                            return Err(StorageError::FormatMismatch(format!(
                                "TiledDataStMan id column '{}' is not a scalar",
                                col_desc.col_name
                            )));
                        };
                        cube_scalars[cube_idx] = Some(scalar);
                    }
                    *slot = cube_scalars[cube_idx].clone();
                }
                columns.insert(col_desc.col_name.clone(), values);
            }
            TiledColumnRole::Coord { axis } => {
                let mut values = try_vec_none(nrrow, "tiled coord scalar column")?;
                for (row_idx, slot) in values.iter_mut().enumerate() {
                    let Some((cube_idx, pos_in_cube)) =
                        metadata_shapes::row_location(&variant, header, row_idx)?
                    else {
                        continue;
                    };
                    let Some(cube) = header.cubes.get(cube_idx) else {
                        continue;
                    };
                    *slot =
                        coord_columns::hypercube_coord_scalar(cube, col_desc, axis, pos_in_cube)?;
                }
                columns.insert(col_desc.col_name.clone(), values);
            }
        }
    }
    Ok(())
}

pub(crate) fn load_tiled_column_rows(
    table_path: &Path,
    dm: &DataManagerEntry,
    table_desc: &TableDescContents,
    bound_cols: &[(usize, &PlainColumnEntry)],
    target_desc_idx: usize,
    selected_rows: &[usize],
    retained: Option<&TiledReadMetadata>,
) -> Result<Vec<Option<ArrayValue>>, StorageError> {
    let mut session = TileReadSession::default();
    load_tiled_column_rows_with_session(
        table_path,
        dm,
        table_desc,
        bound_cols,
        target_desc_idx,
        selected_rows,
        retained,
        &mut session,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn load_tiled_column_rows_with_session(
    table_path: &Path,
    dm: &DataManagerEntry,
    table_desc: &TableDescContents,
    bound_cols: &[(usize, &PlainColumnEntry)],
    target_desc_idx: usize,
    selected_rows: &[usize],
    retained: Option<&TiledReadMetadata>,
    session: &mut TileReadSession,
) -> Result<Vec<Option<ArrayValue>>, StorageError> {
    let header_path = table_path.join(format!("table.f{}", dm.seq_nr));
    let current = retained.and_then(|metadata| metadata.current_header(dm.seq_nr, &header_path));
    let owned_variant;
    let (variant, header) = if let Some(metadata) = current {
        (&metadata.variant, Cow::Borrowed(&metadata.header))
    } else {
        let (variant, header) = read_tiled_header(&header_path)?;
        owned_variant = variant;
        (&owned_variant, Cow::Owned(header))
    };
    let (tiles, bound_idx) = column_target(
        variant,
        header,
        table_desc,
        bound_cols,
        target_desc_idx,
        (dm.seq_nr, selected_rows),
    )?;
    let col_desc = table_desc.columns.get(target_desc_idx).ok_or_else(|| {
        StorageError::FormatMismatch(format!(
            "tiled column desc index {target_desc_idx} out of range for table description ({} columns)",
            table_desc.columns.len()
        ))
    })?;
    let target_col_idx = match tiles.roles[bound_idx] {
        TiledColumnRole::Data(tile) => tile,
        TiledColumnRole::Coord { axis } => {
            if !col_desc.is_array {
                return Err(StorageError::FormatMismatch(format!(
                    "coordinate column '{}' is not an array column",
                    col_desc.col_name
                )));
            }
            return coord_columns::load_tiled_coord_column_rows(
                variant,
                &tiles.header,
                col_desc,
                axis,
                selected_rows,
            );
        }
        TiledColumnRole::Id => {
            return Err(StorageError::FormatMismatch(format!(
                "column '{}' is a {} id column, not an array column",
                col_desc.col_name,
                variant.manager_name()
            )));
        }
    };
    let header = &*tiles.header;
    let dt = *header.col_data_types.get(target_col_idx).ok_or_else(|| {
        StorageError::FormatMismatch(format!(
            "tiled column index {target_col_idx} out of range for {} tile columns",
            header.col_data_types.len()
        ))
    })?;
    let elem_size = tile_element_size(dt);
    if elem_size == 0 {
        return Ok(vec![None; selected_rows.len()]);
    }

    match variant {
        TiledVariant::Column { .. } => load_tiled_column_rows_column_variant_with_session(
            table_path,
            dm.seq_nr,
            header,
            target_col_idx,
            col_desc,
            dt,
            elem_size,
            selected_rows,
            session,
        ),
        TiledVariant::Shape {
            nr_used_row_map,
            row_map,
            cube_map,
            pos_map,
            ..
        } => load_tiled_column_rows_shape_variant_with_session(
            table_path,
            dm.seq_nr,
            header,
            target_col_idx,
            col_desc,
            dt,
            elem_size,
            selected_rows,
            &ShapeRowMapping {
                nr_used_row_map: *nr_used_row_map,
                row_map,
                cube_map,
                pos_map,
            },
            session,
        ),
        TiledVariant::Cell { .. } => load_tiled_column_rows_cell_variant_with_session(
            table_path,
            dm.seq_nr,
            header,
            target_col_idx,
            col_desc,
            dt,
            elem_size,
            selected_rows,
            session,
        ),
        TiledVariant::Data {
            row_map,
            cube_map,
            pos_map,
            ..
        } => load_tiled_column_rows_data_variant_with_session(
            table_path,
            dm.seq_nr,
            header,
            target_col_idx,
            col_desc,
            dt,
            elem_size,
            selected_rows,
            row_map,
            cube_map,
            pos_map,
            session,
        ),
    }
}

/// Load columns from a `TiledColumnStMan` (single hypercube for all rows).
pub(super) fn load_tiled_column_stman(
    table_path: &Path,
    dm_seq_nr: u32,
    tiles: &TileColumns<'_>,
    col_descs: &[&ColumnDescContents],
    rows: &mut [RecordValue],
    _undefined_cells: &mut [HashSet<String>],
    nrrow: usize,
) -> Result<(), StorageError> {
    let header = &*tiles.header;
    let Some(cube) = header.cubes.first() else {
        return Ok(());
    };
    let Ok(fseq) = u32::try_from(cube.file_seq_nr) else {
        return Ok(());
    };
    if cube.cube_shape.is_empty() {
        return Ok(());
    }

    let has_data = tiles
        .roles
        .iter()
        .any(|role| matches!(role, TiledColumnRole::Data(_)));
    let (file_data, file_offset, bucket_size, col_offsets, cube_nelem) = if has_data {
        let (file_offset, bucket_size, col_offsets, cube_nelem) =
            validate_cube_layout_and_offset(&header.col_data_types, cube)?;
        let tsm_file_name = tsm_data_path(table_path, dm_seq_nr, fseq);
        let data = DataFile::read_all(&tsm_file_name).map_err(|e| {
            StorageError::FormatMismatch(format!("cannot read {}: {e}", tsm_file_name.display()))
        })?;
        (data, file_offset, bucket_size, col_offsets, cube_nelem)
    } else {
        (Vec::new(), 0, 0, Vec::new(), 0)
    };

    // Cell shape = cube_shape without the last dimension (row dimension).
    let cell_ndim = cube.cube_shape.len() - 1;
    let cell_shape: Vec<usize> = cube.cube_shape[..cell_ndim].to_vec();
    let cell_nelem = checked_storage_product(&cell_shape, "column cell elements")?;
    let limit = nrrow.min(cube.cube_shape[cell_ndim]).min(rows.len());

    // Extract each column (tile columns from cube data, coordinate columns from cube values).
    for (col_idx, col_desc) in col_descs.iter().enumerate() {
        match tiles.roles[col_idx] {
            TiledColumnRole::Data(tile_idx) => {
                let Some(&dt) = header.col_data_types.get(tile_idx) else {
                    continue;
                };
                let elem_size = tile_element_size(dt);
                if elem_size == 0 {
                    continue;
                }

                let cube_raw = reconstruct_cube_column_checked(
                    &file_data,
                    file_offset,
                    &cube.cube_shape,
                    &cube.tile_shape,
                    col_offsets[tile_idx],
                    bucket_size,
                    dt,
                    elem_size,
                    cube_nelem,
                )?;

                for (row_idx, row) in rows.iter_mut().enumerate().take(limit) {
                    let Some(slice) = checked_row_slice(&cube_raw, row_idx, cell_nelem, elem_size)?
                    else {
                        break;
                    };
                    let value = decode_array_value(slice, &cell_shape, dt, header.big_endian)?;
                    row.push(RecordField::new(col_desc.col_name.clone(), value));
                }
            }
            TiledColumnRole::Coord { axis } => {
                if col_desc.is_array {
                    if let Some(array) = coord_columns::hypercube_coord_array(cube, col_desc, axis)?
                    {
                        for row in rows.iter_mut().take(limit) {
                            row.push(RecordField::new(
                                col_desc.col_name.clone(),
                                Value::Array(array.clone()),
                            ));
                        }
                    }
                } else if let Some(array) =
                    coord_columns::validate_coord_array(cube, col_desc, axis)?
                {
                    for (row_idx, row) in rows.iter_mut().enumerate().take(limit) {
                        let scalar =
                            coord_columns::coord_scalar_at(array, &col_desc.col_name, row_idx)?;
                        row.push(RecordField::new(
                            col_desc.col_name.clone(),
                            Value::Scalar(scalar),
                        ));
                    }
                }
            }
            TiledColumnRole::Id => {
                return Err(StorageError::FormatMismatch(format!(
                    "TiledColumnStMan does not support id column '{}'",
                    col_desc.col_name
                )));
            }
        }
    }

    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(super) fn load_tiled_column_rows_column_variant_with_session(
    table_path: &Path,
    dm_seq_nr: u32,
    header: &TiledStManHeader,
    target_col_idx: usize,
    col_desc: &ColumnDescContents,
    dt: CasacoreDataType,
    elem_size: usize,
    selected_rows: &[usize],
    session: &mut TileReadSession,
) -> Result<Vec<Option<ArrayValue>>, StorageError> {
    let Some(cube) = header.cubes.first() else {
        return Ok(vec![None; selected_rows.len()]);
    };
    if cube.file_seq_nr < 0 {
        return Ok(vec![None; selected_rows.len()]);
    }
    let Some(&cube_rows) = cube.cube_shape.last() else {
        return Ok(vec![None; selected_rows.len()]);
    };
    let patches: Vec<SelectedCubeRow> = selected_rows
        .iter()
        .enumerate()
        .filter_map(|(out_idx, &row_idx)| {
            (row_idx < cube_rows).then_some(SelectedCubeRow {
                out_idx,
                pos_in_cube: row_idx,
            })
        })
        .collect();
    if patches.is_empty() {
        return Ok(vec![None; selected_rows.len()]);
    }
    let patches_by_cube = std::iter::once((0usize, patches)).collect();
    load_selected_rows_from_touched_cubes_with_session(
        table_path,
        dm_seq_nr,
        header,
        target_col_idx,
        col_desc,
        dt,
        elem_size,
        selected_rows.len(),
        patches_by_cube,
        session,
    )
}

/// Row-to-cube mapping tables extracted from `TiledShapeStMan` variant data.
pub(super) struct ShapeRowMapping<'a> {
    pub(super) nr_used_row_map: u32,
    pub(super) row_map: &'a [u32],
    pub(super) cube_map: &'a [u32],
    pub(super) pos_map: &'a [u32],
}

fn validate_shape_row_map(mapping: &ShapeRowMapping<'_>) -> Result<usize, StorageError> {
    let interval_count = mapping.nr_used_row_map as usize;
    if interval_count > mapping.row_map.len()
        || interval_count > mapping.cube_map.len()
        || interval_count > mapping.pos_map.len()
    {
        return Err(StorageError::FormatMismatch(
            "invalid TiledShapeStMan row-map lengths".to_string(),
        ));
    }
    if !mapping.row_map[..interval_count]
        .windows(2)
        .all(|w| w[0] <= w[1])
    {
        return Err(StorageError::FormatMismatch(
            "invalid non-monotonic TiledShapeStMan row map".to_string(),
        ));
    }
    Ok(interval_count)
}

pub(super) fn shape_row_location(
    header: &TiledStManHeader,
    mapping: &ShapeRowMapping<'_>,
    row_index: usize,
) -> Result<Option<(usize, usize)>, StorageError> {
    let interval_count = mapping.nr_used_row_map as usize;
    if interval_count > mapping.row_map.len()
        || interval_count > mapping.cube_map.len()
        || interval_count > mapping.pos_map.len()
    {
        return Err(StorageError::FormatMismatch(
            "invalid TiledShapeStMan row-map lengths".to_string(),
        ));
    }
    let Ok(row_u32) = u32::try_from(row_index) else {
        return Ok(None);
    };
    let interval = mapping.row_map[..interval_count].partition_point(|&row| row < row_u32);
    if interval >= interval_count {
        return Ok(None);
    }
    if (interval > 0 && mapping.row_map[interval - 1] > mapping.row_map[interval])
        || (interval + 1 < interval_count
            && mapping.row_map[interval] > mapping.row_map[interval + 1])
    {
        return Err(StorageError::FormatMismatch(
            "invalid non-monotonic TiledShapeStMan row map".to_string(),
        ));
    }
    let cube_index = mapping.cube_map[interval] as usize;
    if cube_index == 0 {
        return Ok(None);
    }
    let Some(cube) = header.cubes.get(cube_index) else {
        return Ok(None);
    };
    if cube.file_seq_nr < 0 {
        return Ok(None);
    }
    let Some(&cube_rows) = cube.cube_shape.last() else {
        return Ok(None);
    };
    let Some(row_delta) = mapping.row_map[interval].checked_sub(row_u32) else {
        return Err(StorageError::FormatMismatch(
            "invalid non-monotonic TiledShapeStMan row map".to_string(),
        ));
    };
    let Some(position_u32) = mapping.pos_map[interval].checked_sub(row_delta) else {
        return Ok(None);
    };
    let position = position_u32 as usize;
    if position >= cube_rows {
        return Ok(None);
    }
    Ok(Some((cube_index, position)))
}

fn validate_data_row_map(
    row_map: &[u64],
    cube_map: &[u32],
    pos_map: &[u32],
) -> Result<(), StorageError> {
    if row_map.len() != cube_map.len() || row_map.len() != pos_map.len() {
        return Err(StorageError::FormatMismatch(
            "invalid TiledDataStMan row-map lengths".to_string(),
        ));
    }
    if !row_map.windows(2).all(|w| w[0] <= w[1]) {
        return Err(StorageError::FormatMismatch(
            "invalid non-monotonic TiledDataStMan row map".to_string(),
        ));
    }
    Ok(())
}

pub(super) fn data_row_location(
    header: &TiledStManHeader,
    row_map: &[u64],
    cube_map: &[u32],
    pos_map: &[u32],
    row_index: usize,
) -> Result<Option<(usize, usize)>, StorageError> {
    if row_map.len() != cube_map.len() || row_map.len() != pos_map.len() {
        return Err(StorageError::FormatMismatch(
            "invalid TiledDataStMan row-map lengths".to_string(),
        ));
    }
    let Ok(row_u64) = u64::try_from(row_index) else {
        return Ok(None);
    };
    let Some(chunk) = row_map
        .partition_point(|&start| start <= row_u64)
        .checked_sub(1)
    else {
        return Ok(None);
    };
    if (chunk > 0 && row_map[chunk - 1] > row_map[chunk])
        || (chunk + 1 < row_map.len() && row_map[chunk] > row_map[chunk + 1])
    {
        return Err(StorageError::FormatMismatch(
            "invalid non-monotonic TiledDataStMan row map".to_string(),
        ));
    }
    let Some(delta_u64) = row_u64.checked_sub(row_map[chunk]) else {
        return Err(StorageError::FormatMismatch(
            "invalid non-monotonic TiledDataStMan row map".to_string(),
        ));
    };
    let delta = usize::try_from(delta_u64).map_err(|_| {
        StorageError::FormatMismatch("tiled row position offset overflows usize".to_string())
    })?;
    let cube_index = cube_map[chunk] as usize;
    let Some(cube) = header.cubes.get(cube_index) else {
        return Ok(None);
    };
    if cube.file_seq_nr < 0 {
        return Ok(None);
    }
    let Some(&cube_rows) = cube.cube_shape.last() else {
        return Ok(None);
    };
    let position = (pos_map[chunk] as usize)
        .checked_add(delta)
        .ok_or_else(|| {
            StorageError::FormatMismatch("tiled row position overflows usize".to_string())
        })?;
    if position >= cube_rows {
        return Ok(None);
    }
    Ok(Some((cube_index, position)))
}

/// Load columns from a `TiledShapeStMan` (one hypercube per unique shape).
#[allow(clippy::too_many_arguments)]
pub(super) fn load_tiled_shape_stman(
    table_path: &Path,
    dm_seq_nr: u32,
    tiles: &TileColumns<'_>,
    col_descs: &[&ColumnDescContents],
    rows: &mut [RecordValue],
    undefined_cells: &mut [HashSet<String>],
    nrrow: usize,
    mapping: &ShapeRowMapping<'_>,
) -> Result<(), StorageError> {
    let n_intervals = validate_shape_row_map(mapping)?;
    let header = &*tiles.header;
    let tile_types = &header.col_data_types;
    let has_data = tiles
        .roles
        .iter()
        .any(|role| matches!(role, TiledColumnRole::Data(_)));
    let cube_col_data = reconstruct_all_cubes(table_path, dm_seq_nr, header, has_data)?;

    if n_intervals != 0 {
        for (row_idx, row) in rows.iter_mut().enumerate().take(nrrow) {
            let Some((cube_idx, pos_in_cube)) = shape_row_location(header, mapping, row_idx)?
            else {
                continue;
            };
            for (col_idx, col_desc) in col_descs.iter().enumerate() {
                match tiles.roles[col_idx] {
                    TiledColumnRole::Data(tile) => {
                        if let Some(Some(ccd)) =
                            cube_col_data.get(cube_idx).and_then(|cols| cols.get(tile))
                        {
                            let dt = tile_types[tile];
                            let elem_size = tile_element_size(dt);
                            if let Some(slice) =
                                checked_row_slice(&ccd.raw, pos_in_cube, ccd.cell_nelem, elem_size)?
                            {
                                let value = decode_array_value(
                                    slice,
                                    &ccd.cell_shape,
                                    dt,
                                    header.big_endian,
                                )?;
                                row.upsert(col_desc.col_name.clone(), value);
                            }
                        }
                    }
                    TiledColumnRole::Coord { axis } => {
                        if let Some(value) = coord_columns::hypercube_coord_cell(
                            &header.cubes[cube_idx],
                            col_desc,
                            axis,
                            pos_in_cube,
                        )? {
                            row.upsert(col_desc.col_name.clone(), value);
                        }
                    }
                    TiledColumnRole::Id => {
                        return Err(StorageError::FormatMismatch(format!(
                            "TiledShapeStMan does not support id column '{}'",
                            col_desc.col_name
                        )));
                    }
                }
            }
        }
    }

    // The cells no hypercube holds are undefined.
    for (row, undefined) in rows.iter_mut().zip(undefined_cells.iter_mut()).take(nrrow) {
        for col_desc in col_descs {
            if row.get(&col_desc.col_name).is_none()
                && let Some(value) = super::super::undefined_indirect_cell(col_desc, undefined)
            {
                row.push(RecordField::new(col_desc.col_name.clone(), value));
            }
        }
    }

    Ok(())
}

#[derive(Clone, Copy, Debug)]
pub(super) struct SelectedCubeRow {
    pub(super) out_idx: usize,
    pub(super) pos_in_cube: usize,
}

#[allow(clippy::too_many_arguments)]
pub(super) fn load_tiled_column_rows_shape_variant_with_session(
    table_path: &Path,
    dm_seq_nr: u32,
    header: &TiledStManHeader,
    target_col_idx: usize,
    col_desc: &ColumnDescContents,
    dt: CasacoreDataType,
    elem_size: usize,
    selected_rows: &[usize],
    mapping: &ShapeRowMapping<'_>,
    session: &mut TileReadSession,
) -> Result<Vec<Option<ArrayValue>>, StorageError> {
    let n_intervals = validate_shape_row_map(mapping)?;
    if n_intervals == 0 {
        return Ok(vec![None; selected_rows.len()]);
    }

    let mut patches_by_cube: std::collections::BTreeMap<usize, Vec<SelectedCubeRow>> =
        std::collections::BTreeMap::new();
    for (out_idx, &row_idx) in selected_rows.iter().enumerate() {
        let Some((cube_idx, pos_in_cube)) = shape_row_location(header, mapping, row_idx)? else {
            continue;
        };
        patches_by_cube
            .entry(cube_idx)
            .or_default()
            .push(SelectedCubeRow {
                out_idx,
                pos_in_cube,
            });
    }
    load_selected_rows_from_touched_cubes_with_session(
        table_path,
        dm_seq_nr,
        header,
        target_col_idx,
        col_desc,
        dt,
        elem_size,
        selected_rows.len(),
        patches_by_cube,
        session,
    )
}

/// Load columns from a `TiledDataStMan` (user-controlled hypercube assignment).
///
/// Uses binary search in `row_map` to find the chunk index for each row.
/// `cube_map[chunk]` gives the hypercube and `pos_map[chunk]` gives the
/// starting position in the last dimension. Data columns come from the
/// tiles; id and coordinate columns come from the hypercube values record.
///
/// # C++ equivalent
///
/// `TiledDataStMan::getArraySection()`.
#[allow(clippy::too_many_arguments)]
pub(super) fn load_tiled_data_stman(
    table_path: &Path,
    dm_seq_nr: u32,
    tiles: &TileColumns<'_>,
    col_descs: &[&ColumnDescContents],
    rows: &mut [RecordValue],
    _undefined_cells: &mut [HashSet<String>],
    nrrow: usize,
    row_map: &[u64],
    cube_map: &[u32],
    pos_map: &[u32],
) -> Result<(), StorageError> {
    validate_data_row_map(row_map, cube_map, pos_map)?;
    let header = &*tiles.header;
    let tile_types = &header.col_data_types;
    let has_data = tiles
        .roles
        .iter()
        .any(|role| matches!(role, TiledColumnRole::Data(_)));
    let cube_col_data = reconstruct_all_cubes(table_path, dm_seq_nr, header, has_data)?;

    for (row_idx, row) in rows.iter_mut().enumerate().take(nrrow) {
        let Some((cube_idx, pos_in_cube)) =
            data_row_location(header, row_map, cube_map, pos_map, row_idx)?
        else {
            continue;
        };

        for (col_idx, col_desc) in col_descs.iter().enumerate() {
            match tiles.roles[col_idx] {
                TiledColumnRole::Data(tile) => {
                    if let Some(Some(ccd)) =
                        cube_col_data.get(cube_idx).and_then(|cols| cols.get(tile))
                    {
                        let dt = tile_types[tile];
                        let elem_size = tile_element_size(dt);
                        if let Some(slice) =
                            checked_row_slice(&ccd.raw, pos_in_cube, ccd.cell_nelem, elem_size)?
                        {
                            let value =
                                decode_array_value(slice, &ccd.cell_shape, dt, header.big_endian)?;
                            row.push(RecordField::new(col_desc.col_name.clone(), value));
                        }
                    }
                }
                TiledColumnRole::Id => {
                    let value =
                        coord_columns::hypercube_id_cell(&header.cubes[cube_idx], col_desc)?;
                    row.push(RecordField::new(col_desc.col_name.clone(), value));
                }
                TiledColumnRole::Coord { axis } => {
                    if let Some(value) = coord_columns::hypercube_coord_cell(
                        &header.cubes[cube_idx],
                        col_desc,
                        axis,
                        pos_in_cube,
                    )? {
                        row.push(RecordField::new(col_desc.col_name.clone(), value));
                    }
                }
            }
        }
    }

    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(super) fn load_tiled_column_rows_data_variant_with_session(
    table_path: &Path,
    dm_seq_nr: u32,
    header: &TiledStManHeader,
    target_col_idx: usize,
    col_desc: &ColumnDescContents,
    dt: CasacoreDataType,
    elem_size: usize,
    selected_rows: &[usize],
    row_map: &[u64],
    cube_map: &[u32],
    pos_map: &[u32],
    session: &mut TileReadSession,
) -> Result<Vec<Option<ArrayValue>>, StorageError> {
    validate_data_row_map(row_map, cube_map, pos_map)?;
    let mut patches_by_cube: std::collections::BTreeMap<usize, Vec<SelectedCubeRow>> =
        std::collections::BTreeMap::new();
    for (out_idx, &row_idx) in selected_rows.iter().enumerate() {
        let Some((cube_idx, pos_in_cube)) =
            data_row_location(header, row_map, cube_map, pos_map, row_idx)?
        else {
            continue;
        };
        patches_by_cube
            .entry(cube_idx)
            .or_default()
            .push(SelectedCubeRow {
                out_idx,
                pos_in_cube,
            });
    }
    load_selected_rows_from_touched_cubes_with_session(
        table_path,
        dm_seq_nr,
        header,
        target_col_idx,
        col_desc,
        dt,
        elem_size,
        selected_rows.len(),
        patches_by_cube,
        session,
    )
}

/// Load columns from a `TiledCellStMan` (one hypercube per row).
pub(super) fn load_tiled_cell_stman(
    table_path: &Path,
    dm_seq_nr: u32,
    tiles: &TileColumns<'_>,
    col_descs: &[&ColumnDescContents],
    rows: &mut [RecordValue],
    undefined_cells: &mut [HashSet<String>],
    nrrow: usize,
) -> Result<(), StorageError> {
    let header = &*tiles.header;
    let mut file_cache: std::collections::HashMap<u32, Vec<u8>> = std::collections::HashMap::new();
    let has_data = tiles
        .roles
        .iter()
        .any(|role| matches!(role, TiledColumnRole::Data(_)));

    for (row, cube) in rows.iter_mut().zip(header.cubes.iter()).take(nrrow) {
        let layout = if has_data && !cube.cube_shape.is_empty() {
            if let Ok(fseq) = u32::try_from(cube.file_seq_nr) {
                let (file_offset, bucket_size, col_offsets, cube_nelem) =
                    validate_cube_layout_and_offset(&header.col_data_types, cube)?;
                if let std::collections::hash_map::Entry::Vacant(e) = file_cache.entry(fseq) {
                    let path = tsm_data_path(table_path, dm_seq_nr, fseq);
                    let data = DataFile::read_all(&path).map_err(|err| {
                        StorageError::FormatMismatch(format!(
                            "cannot read {}: {err}",
                            path.display()
                        ))
                    })?;
                    e.insert(data);
                }
                Some((fseq, file_offset, bucket_size, col_offsets, cube_nelem))
            } else {
                None
            }
        } else {
            None
        };

        for (col_idx, col_desc) in col_descs.iter().enumerate() {
            match tiles.roles[col_idx] {
                TiledColumnRole::Data(tile_idx) => {
                    let Some((fseq, file_offset, bucket_size, ref col_offsets, cube_nelem)) =
                        layout
                    else {
                        continue;
                    };
                    let Some(&dt) = header.col_data_types.get(tile_idx) else {
                        continue;
                    };
                    let elem_size = tile_element_size(dt);
                    if elem_size == 0 {
                        continue;
                    }
                    let file_data = &file_cache[&fseq];
                    // For TiledCellStMan, the cube IS the cell (no extra row dimension).
                    let cell_shape = &cube.cube_shape;
                    let raw = reconstruct_cube_column_checked(
                        file_data,
                        file_offset,
                        cell_shape,
                        &cube.tile_shape,
                        col_offsets[tile_idx],
                        bucket_size,
                        dt,
                        elem_size,
                        cube_nelem,
                    )?;
                    let value = decode_array_value(&raw, cell_shape, dt, header.big_endian)?;
                    row.push(RecordField::new(col_desc.col_name.clone(), value));
                }
                TiledColumnRole::Coord { axis } => {
                    if let Some(value) =
                        coord_columns::hypercube_coord_cell(cube, col_desc, axis, 0)?
                    {
                        row.push(RecordField::new(col_desc.col_name.clone(), value));
                    }
                }
                TiledColumnRole::Id => {
                    return Err(StorageError::FormatMismatch(format!(
                        "TiledCellStMan does not support id column '{}'",
                        col_desc.col_name
                    )));
                }
            }
        }
    }

    // The cells no hypercube holds are undefined.
    for (row, undefined) in rows.iter_mut().zip(undefined_cells.iter_mut()).take(nrrow) {
        for col_desc in col_descs {
            if row.get(&col_desc.col_name).is_none()
                && let Some(value) = super::super::undefined_indirect_cell(col_desc, undefined)
            {
                row.push(RecordField::new(col_desc.col_name.clone(), value));
            }
        }
    }

    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(super) fn load_tiled_column_rows_cell_variant_with_session(
    table_path: &Path,
    dm_seq_nr: u32,
    header: &TiledStManHeader,
    target_col_idx: usize,
    col_desc: &ColumnDescContents,
    dt: CasacoreDataType,
    elem_size: usize,
    selected_rows: &[usize],
    read_session: &mut TileReadSession,
) -> Result<Vec<Option<ArrayValue>>, StorageError> {
    let mut outputs = vec![None; selected_rows.len()];

    for (out_idx, &row_idx) in selected_rows.iter().enumerate() {
        let Some(cube) = header.cubes.get(row_idx) else {
            continue;
        };
        if cube.file_seq_nr < 0 || cube.cube_shape.is_empty() {
            continue;
        }
        outputs[out_idx] = decode_tiled_cell_from_shared_tiles(
            table_path,
            dm_seq_nr,
            header,
            row_idx,
            cube,
            target_col_idx,
            col_desc,
            dt,
            elem_size,
            read_session,
        )?;
    }
    Ok(outputs)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn float_col_desc(name: &str, dm: &str) -> ColumnDescContents {
        ColumnDescContents {
            class_name: String::new(),
            col_name: name.into(),
            comment: String::new(),
            data_manager_type: dm.into(),
            data_manager_group: name.into(),
            data_type: CasacoreDataType::TpFloat,
            option: 0,
            nrdim: 2,
            shape: Vec::new(),
            max_length: 0,
            scalar_default: Default::default(),
            keywords: RecordValue::default(),
            is_array: true,
            primitive_type: Some(PrimitiveType::Float32),
        }
    }

    fn cube_with(
        cube_shape: Vec<usize>,
        tile_shape: Vec<usize>,
        file_seq_nr: i32,
        file_offset: i64,
    ) -> TsmCubeInfo {
        TsmCubeInfo {
            values: RecordValue::default(),
            extensible: true,
            cube_shape,
            tile_shape,
            file_seq_nr,
            file_offset,
        }
    }

    #[test]
    fn shape_row_location_guards_u32_overflow_unbacked_oob_and_unsorted_maps() {
        let header = TiledStManHeader {
            big_endian: false,
            seq_nr: 0,
            nrrow: 10,
            col_data_types: vec![CasacoreDataType::TpFloat],
            hypercolumn_name: "DATA".into(),
            max_cache_size: 0,
            nrdim: 3,
            files: Vec::new(),
            cubes: vec![
                cube_with(vec![], vec![], -1, 0),
                cube_with(vec![2, 2, 2], vec![2, 2, 1], 0, 0),
                cube_with(vec![2, 2, 2], vec![2, 2, 1], -1, 0),
                cube_with(vec![], vec![], 0, 0),
            ],
        };
        // Interval 0 maps rows 0..=3 to cube 1 (which only holds 2 rows -> rows 2..=3 are OOB).
        // Interval 1 maps row 4 to unbacked cube 2 (file_seq_nr == -1).
        // Interval 2 maps row 5 to empty-shape cube 3.
        let mapping = ShapeRowMapping {
            nr_used_row_map: 3,
            row_map: &[3, 4, 5],
            cube_map: &[1, 2, 3],
            pos_map: &[3, 0, 0],
        };
        assert_eq!(
            shape_row_location(&header, &mapping, 0).unwrap(),
            Some((1, 0))
        );
        assert_eq!(
            shape_row_location(&header, &mapping, 1).unwrap(),
            Some((1, 1))
        );
        assert_eq!(shape_row_location(&header, &mapping, 2).unwrap(), None);
        assert_eq!(shape_row_location(&header, &mapping, 3).unwrap(), None);
        assert_eq!(shape_row_location(&header, &mapping, 4).unwrap(), None);
        assert_eq!(shape_row_location(&header, &mapping, 5).unwrap(), None);

        #[cfg(target_pointer_width = "64")]
        {
            assert_eq!(
                shape_row_location(&header, &mapping, (u32::MAX as usize) + 1).unwrap(),
                None
            );
            assert_eq!(
                shape_row_location(&header, &mapping, usize::MAX).unwrap(),
                None
            );
        }

        // Unsorted row_map must error instead of panicking on underflow.
        let unsorted = ShapeRowMapping {
            nr_used_row_map: 2,
            row_map: &[5, 2],
            cube_map: &[1, 1],
            pos_map: &[1, 1],
        };
        assert!(validate_shape_row_map(&unsorted).is_err());

        // nr_used_row_map exceeding slice length errors cleanly.
        let short = ShapeRowMapping {
            nr_used_row_map: 4,
            row_map: &[0, 1],
            cube_map: &[1, 1],
            pos_map: &[0, 1],
        };
        assert!(shape_row_location(&header, &short, 0).is_err());
    }

    #[test]
    fn whole_table_loaders_guard_zero_row_bool_oom_negative_offset_short_rows_and_corrupt_maps() {
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::write(tsm_data_path(dir.path(), 0, 0), []).expect("empty tsm");
        let bool_col = ColumnDescContents {
            data_type: CasacoreDataType::TpBool,
            primitive_type: Some(PrimitiveType::Bool),
            ..float_col_desc("FLAG", "TiledColumnStMan")
        };

        // 1. 0-row TpBool cube with huge tile_shape must NOT allocate bool_scratch (OOM guard).
        let huge_zero_row_hdr = TiledStManHeader {
            big_endian: false,
            seq_nr: 0,
            nrrow: 0,
            col_data_types: vec![CasacoreDataType::TpBool],
            hypercolumn_name: "FLAG".into(),
            max_cache_size: 0,
            nrdim: 3,
            files: vec![Some(TsmFileInfo {
                seq_nr: 0,
                length: 0,
            })],
            cubes: vec![cube_with(
                vec![4, 4, 0],
                vec![1_000_000, 1_000_000, 1],
                0,
                0,
            )],
        };
        let tiles = TileColumns {
            header: Cow::Borrowed(&huge_zero_row_hdr),
            roles: vec![TiledColumnRole::Data(0)],
        };
        let mut rows: Vec<RecordValue> = Vec::new();
        let mut undef: Vec<HashSet<String>> = Vec::new();
        load_tiled_column_stman(
            dir.path(),
            0,
            &tiles,
            &[&bool_col],
            &mut rows,
            &mut undef,
            0,
        )
        .expect("0-row cube should succeed without allocating huge bool_scratch");

        // 2. Negative file_offset must return FormatMismatch, not wrap to usize::MAX.
        let neg_off_hdr = TiledStManHeader {
            cubes: vec![cube_with(vec![2, 2, 1], vec![2, 2, 1], 0, -16)],
            ..huge_zero_row_hdr.clone()
        };
        let neg_tiles = TileColumns {
            header: Cow::Borrowed(&neg_off_hdr),
            roles: vec![TiledColumnRole::Data(0)],
        };
        let mut one_row = vec![RecordValue::default()];
        let mut one_undef = vec![HashSet::new()];
        assert!(
            load_tiled_column_stman(
                dir.path(),
                0,
                &neg_tiles,
                &[&bool_col],
                &mut one_row,
                &mut one_undef,
                1,
            )
            .is_err()
        );

        // 3. load_tiled_cell_stman with rows.len() < nrrow must not panic on OOB rows[row_idx].
        let cell_hdr = TiledStManHeader {
            nrrow: 3,
            cubes: vec![
                cube_with(vec![], vec![], 0, 0),
                cube_with(vec![], vec![], 0, 0),
                cube_with(vec![], vec![], 0, 0),
            ],
            ..huge_zero_row_hdr.clone()
        };
        let cell_tiles = TileColumns {
            header: Cow::Borrowed(&cell_hdr),
            roles: vec![TiledColumnRole::Data(0)],
        };
        let mut short_rows = vec![RecordValue::default()];
        let mut short_undef = vec![HashSet::new()];
        load_tiled_cell_stman(
            dir.path(),
            0,
            &cell_tiles,
            &[&bool_col],
            &mut short_rows,
            &mut short_undef,
            3,
        )
        .expect("short rows slice must not panic");

        // 4. TiledDataStMan mismatched & unsorted maps fail cleanly instead of panicking.
        let mut session = TileReadSession::new();
        assert!(
            load_tiled_column_rows_data_variant_with_session(
                dir.path(),
                0,
                &huge_zero_row_hdr,
                0,
                &bool_col,
                CasacoreDataType::TpBool,
                1,
                &[0],
                &[0, 2],
                &[0],
                &[0, 0],
                &mut session,
            )
            .is_err()
        );
        assert!(
            load_tiled_column_rows_data_variant_with_session(
                dir.path(),
                0,
                &huge_zero_row_hdr,
                0,
                &bool_col,
                CasacoreDataType::TpBool,
                1,
                &[1],
                &[5, 0],
                &[0, 0],
                &[0, 0],
                &mut session,
            )
            .is_err()
        );

        // 5. Column-variant selected read filters OOB rows without needing the backing TSM file.
        let missing_tsm_hdr = TiledStManHeader {
            cubes: vec![cube_with(vec![2, 2, 2], vec![2, 2, 1], 9, 0)],
            ..huge_zero_row_hdr
        };
        let oob = load_tiled_column_rows_column_variant_with_session(
            dir.path(),
            0,
            &missing_tsm_hdr,
            0,
            &bool_col,
            CasacoreDataType::TpBool,
            1,
            &[2, 5, usize::MAX],
            &mut session,
        )
        .expect("OOB column-variant rows return None without reading TSM");
        assert_eq!(oob, vec![None, None, None]);
    }
}
