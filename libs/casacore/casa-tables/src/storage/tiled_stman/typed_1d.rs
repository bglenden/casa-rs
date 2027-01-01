// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

fn try_resize_vec<T: Copy>(
    values: &mut Vec<T>,
    len: usize,
    init: T,
    what: &str,
) -> Result<(), StorageError> {
    if len > values.len() {
        values.try_reserve_exact(len - values.len()).map_err(|_| {
            StorageError::FormatMismatch(format!("cannot allocate {len} elements for {what}"))
        })?;
    }
    values.resize(len, init);
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn load_tiled_column_rows_1d_typed(
    table_path: &Path,
    read_metadata: &TiledReadMetadata,
    dm: &DataManagerEntry,
    table_desc: &TableDescContents,
    bound_cols: &[(usize, &PlainColumnEntry)],
    target_desc_idx: usize,
    selected_rows: &[usize],
) -> Result<Option<SelectedArray1DCells>, StorageError> {
    let mut session = TileReadSession::default();
    load_tiled_column_rows_1d_typed_with_session(
        table_path,
        read_metadata,
        dm,
        table_desc,
        bound_cols,
        target_desc_idx,
        selected_rows,
        &mut session,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn load_tiled_column_rows_1d_typed_with_session(
    table_path: &Path,
    read_metadata: &TiledReadMetadata,
    dm: &DataManagerEntry,
    table_desc: &TableDescContents,
    bound_cols: &[(usize, &PlainColumnEntry)],
    target_desc_idx: usize,
    selected_rows: &[usize],
    session: &mut TileReadSession,
) -> Result<Option<SelectedArray1DCells>, StorageError> {
    let Some(prepared) = prepare_tiled_1d_read(
        read_metadata,
        dm,
        table_desc,
        bound_cols,
        target_desc_idx,
        selected_rows,
    )?
    else {
        return Ok(None);
    };
    let row_count = prepared.row_count;
    let axis0_count = prepared.axis0_count;
    let sample_count = prepared.sample_count;
    let fill_plan = prepared.fill_plan(table_path, dm.seq_nr);

    let cells = match prepared.dt {
        CasacoreDataType::TpBool => {
            let mut values = Vec::new();
            try_resize_vec(&mut values, sample_count, false, "typed 1-D bool cells")?;
            fill_typed_selected_1d_rows(fill_plan, session, &mut values, |bytes, _big_endian| {
                bytes[0] != 0
            })?;
            SelectedArray1DCells::Bool(SelectedArray1D::new(row_count, axis0_count, values))
        }
        CasacoreDataType::TpFloat => {
            let mut values = Vec::new();
            try_resize_vec(&mut values, sample_count, 0.0f32, "typed 1-D float32 cells")?;
            fill_typed_selected_1d_rows_by_copy(fill_plan, session, &mut values)?;
            SelectedArray1DCells::Float32(SelectedArray1D::new(row_count, axis0_count, values))
        }
        CasacoreDataType::TpDouble => {
            let mut values = Vec::new();
            try_resize_vec(&mut values, sample_count, 0.0f64, "typed 1-D float64 cells")?;
            fill_typed_selected_1d_rows_by_copy(fill_plan, session, &mut values)?;
            SelectedArray1DCells::Float64(SelectedArray1D::new(row_count, axis0_count, values))
        }
        CasacoreDataType::TpComplex => {
            let mut values = Vec::new();
            try_resize_vec(
                &mut values,
                sample_count,
                Complex32::new(0.0, 0.0),
                "typed 1-D complex32 cells",
            )?;
            fill_typed_selected_1d_rows_by_copy(fill_plan, session, &mut values)?;
            SelectedArray1DCells::Complex32(SelectedArray1D::new(row_count, axis0_count, values))
        }
        CasacoreDataType::TpDComplex => {
            let mut values = Vec::new();
            try_resize_vec(
                &mut values,
                sample_count,
                Complex64::new(0.0, 0.0),
                "typed 1-D complex64 cells",
            )?;
            fill_typed_selected_1d_rows_by_copy(fill_plan, session, &mut values)?;
            SelectedArray1DCells::Complex64(SelectedArray1D::new(row_count, axis0_count, values))
        }
        other => {
            return Err(StorageError::FormatMismatch(format!(
                "typed selected 1-D read does not support {other:?} for column {}",
                prepared.col_desc.col_name
            )));
        }
    };
    Ok(Some(cells))
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn fill_tiled_column_rows_1d_typed_with_session(
    table_path: &Path,
    read_metadata: &TiledReadMetadata,
    dm: &DataManagerEntry,
    table_desc: &TableDescContents,
    bound_cols: &[(usize, &PlainColumnEntry)],
    target_desc_idx: usize,
    selected_rows: &[usize],
    destination: SelectedArray1DCellsMut<'_>,
    session: &mut TileReadSession,
) -> Result<Option<SelectedArray1DShape>, StorageError> {
    let Some(prepared) = prepare_tiled_1d_read(
        read_metadata,
        dm,
        table_desc,
        bound_cols,
        target_desc_idx,
        selected_rows,
    )?
    else {
        return Ok(None);
    };
    let row_count = prepared.row_count;
    let axis0_count = prepared.axis0_count;
    let sample_count = prepared.sample_count;
    let fill_plan = prepared.fill_plan(table_path, dm.seq_nr);

    match (prepared.dt, destination) {
        (CasacoreDataType::TpBool, SelectedArray1DCellsMut::Bool(values)) => {
            try_resize_vec(values, sample_count, false, "typed 1-D bool destination")?;
            fill_typed_selected_1d_rows(fill_plan, session, values, |bytes, _| bytes[0] != 0)?;
        }
        (CasacoreDataType::TpFloat, SelectedArray1DCellsMut::Float32(values)) => {
            try_resize_vec(values, sample_count, 0.0, "typed 1-D float32 destination")?;
            fill_typed_selected_1d_rows_by_copy(fill_plan, session, values)?;
        }
        (CasacoreDataType::TpDouble, SelectedArray1DCellsMut::Float64(values)) => {
            try_resize_vec(values, sample_count, 0.0, "typed 1-D float64 destination")?;
            fill_typed_selected_1d_rows_by_copy(fill_plan, session, values)?;
        }
        (CasacoreDataType::TpComplex, SelectedArray1DCellsMut::Complex32(values)) => {
            try_resize_vec(
                values,
                sample_count,
                Complex32::new(0.0, 0.0),
                "typed 1-D complex32 destination",
            )?;
            fill_typed_selected_1d_rows_by_copy(fill_plan, session, values)?;
        }
        (CasacoreDataType::TpDComplex, SelectedArray1DCellsMut::Complex64(values)) => {
            try_resize_vec(
                values,
                sample_count,
                Complex64::new(0.0, 0.0),
                "typed 1-D complex64 destination",
            )?;
            fill_typed_selected_1d_rows_by_copy(fill_plan, session, values)?;
        }
        (actual, destination) => {
            return Err(StorageError::FormatMismatch(format!(
                "typed selected 1-D destination {:?} does not match {actual:?} column {}",
                destination.primitive_type(),
                prepared.col_desc.col_name
            )));
        }
    }
    Ok(Some(SelectedArray1DShape {
        row_count,
        axis0_count,
    }))
}

struct Prepared1DRead<'a> {
    header: Cow<'a, TiledStManHeader>,
    target_col_idx: usize,
    col_desc: &'a ColumnDescContents,
    dt: CasacoreDataType,
    elem_size: usize,
    patches_by_cube: std::collections::BTreeMap<usize, Vec<SelectedCubeRow>>,
    row_count: usize,
    axis0_count: usize,
    sample_count: usize,
}

impl Prepared1DRead<'_> {
    fn fill_plan<'a>(
        &'a self,
        table_path: &'a Path,
        dm_seq_nr: u32,
    ) -> TypedSelected1DFillPlan<'a> {
        TypedSelected1DFillPlan {
            table_path,
            dm_seq_nr,
            header: &self.header,
            target_col_idx: self.target_col_idx,
            dt: self.dt,
            elem_size: self.elem_size,
            patches_by_cube: &self.patches_by_cube,
            row_count: self.row_count,
            axis0_count: self.axis0_count,
        }
    }
}

fn prepare_tiled_1d_read<'a>(
    read_metadata: &'a TiledReadMetadata,
    dm: &DataManagerEntry,
    table_desc: &'a TableDescContents,
    bound_cols: &[(usize, &PlainColumnEntry)],
    target_desc_idx: usize,
    selected_rows: &[usize],
) -> Result<Option<Prepared1DRead<'a>>, StorageError> {
    if selected_rows.contains(&usize::MAX) {
        return Err(StorageError::FormatMismatch(
            "typed selected 1-D read row index usize::MAX is out of range".to_string(),
        ));
    }
    let TiledReadHeader {
        variant, header, ..
    } = read_metadata.header(dm.seq_nr)?;
    let (tiles, bound_idx) = column_target(
        variant,
        Cow::Borrowed(header),
        table_desc,
        bound_cols,
        target_desc_idx,
        (dm.seq_nr, selected_rows),
    )?;
    let col_desc = &table_desc.columns[target_desc_idx];
    let target_col_idx = match tiles.roles[bound_idx] {
        TiledColumnRole::Data(tile) => tile,
        TiledColumnRole::Coord { .. } => return Ok(None),
        TiledColumnRole::Id => {
            return Err(StorageError::FormatMismatch(format!(
                "column '{}' is a {} id column, not a 1-D array column",
                col_desc.col_name,
                variant.manager_name()
            )));
        }
    };
    let header = tiles.header;
    let dt = *header.col_data_types.get(target_col_idx).ok_or_else(|| {
        StorageError::FormatMismatch(format!(
            "typed selected 1-D column index {target_col_idx} out of range for {}",
            col_desc.col_name
        ))
    })?;
    let elem_size = tile_element_size(dt);
    if elem_size == 0 {
        return Err(StorageError::FormatMismatch(format!(
            "typed selected 1-D read does not support zero-sized element type for column {}",
            col_desc.col_name
        )));
    }

    let patches_by_cube = collect_1d_patches(variant, &header, col_desc, selected_rows)?;
    let axis0_count =
        validate_1d_patches(&header, col_desc, selected_rows.len(), &patches_by_cube)?;
    let sample_count = selected_rows
        .len()
        .checked_mul(axis0_count)
        .ok_or_else(|| {
            StorageError::FormatMismatch(format!(
                "typed selected 1-D read sample count overflows usize for {}",
                col_desc.col_name
            ))
        })?;
    sample_count.checked_mul(elem_size).ok_or_else(|| {
        StorageError::FormatMismatch(format!(
            "typed selected 1-D read byte size overflows usize for {}",
            col_desc.col_name
        ))
    })?;

    Ok(Some(Prepared1DRead {
        header,
        target_col_idx,
        col_desc,
        dt,
        elem_size,
        patches_by_cube,
        row_count: selected_rows.len(),
        axis0_count,
        sample_count,
    }))
}

fn collect_1d_patches(
    variant: &TiledVariant,
    header: &TiledStManHeader,
    col_desc: &ColumnDescContents,
    selected_rows: &[usize],
) -> Result<std::collections::BTreeMap<usize, Vec<SelectedCubeRow>>, StorageError> {
    match variant {
        TiledVariant::Column { .. } => {
            if header.cubes.is_empty() {
                return Err(StorageError::FormatMismatch(format!(
                    "typed selected 1-D read for {} found no TiledColumnStMan cube",
                    col_desc.col_name
                )));
            }
            Ok(std::iter::once((
                0usize,
                selected_rows
                    .iter()
                    .enumerate()
                    .map(|(out_idx, &pos_in_cube)| SelectedCubeRow {
                        out_idx,
                        pos_in_cube,
                    })
                    .collect(),
            ))
            .collect())
        }
        TiledVariant::Shape {
            nr_used_row_map,
            row_map,
            cube_map,
            pos_map,
            ..
        } => {
            if *nr_used_row_map == 0 {
                return Err(StorageError::FormatMismatch(format!(
                    "typed selected 1-D read for {} found an empty row map",
                    col_desc.col_name
                )));
            }
            let mapping = ShapeRowMapping {
                nr_used_row_map: *nr_used_row_map,
                row_map,
                cube_map,
                pos_map,
            };
            let mut patches_by_cube: std::collections::BTreeMap<usize, Vec<SelectedCubeRow>> =
                std::collections::BTreeMap::new();
            let mut mapped_rows = 0usize;
            for (out_idx, &row_idx) in selected_rows.iter().enumerate() {
                if u32::try_from(row_idx).is_err() {
                    continue;
                }
                let Some((cube_idx, pos_in_cube)) = shape_row_location(header, &mapping, row_idx)?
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
                mapped_rows += 1;
            }
            if mapped_rows != selected_rows.len() {
                return Err(StorageError::FormatMismatch(format!(
                    "typed selected 1-D read for {} mapped {} of {} requested rows",
                    col_desc.col_name,
                    mapped_rows,
                    selected_rows.len()
                )));
            }
            Ok(patches_by_cube)
        }
        _ => Err(StorageError::FormatMismatch(format!(
            "typed selected 1-D reads for column {} require TiledColumnStMan or TiledShapeStMan",
            col_desc.col_name
        ))),
    }
}

fn validate_1d_patches(
    header: &TiledStManHeader,
    col_desc: &ColumnDescContents,
    row_count: usize,
    patches_by_cube: &std::collections::BTreeMap<usize, Vec<SelectedCubeRow>>,
) -> Result<usize, StorageError> {
    let mut axis0_count = None::<usize>;
    for (&cube_idx, patches) in patches_by_cube {
        if patches.is_empty() {
            continue;
        }
        let cube = header.cubes.get(cube_idx).ok_or_else(|| {
            StorageError::FormatMismatch(format!("typed selected 1-D read missing cube {cube_idx}"))
        })?;
        if cube.file_seq_nr < 0 || cube.cube_shape.is_empty() {
            return Err(StorageError::FormatMismatch(format!(
                "typed selected 1-D read for {} encountered unbacked cube {cube_idx}",
                col_desc.col_name
            )));
        }
        let shape = typed_1d_cube_shape(cube)?;
        let cube_rows = cube.cube_shape[1];
        for &patch in patches {
            if patch.pos_in_cube >= cube_rows {
                return Err(StorageError::FormatMismatch(format!(
                    "typed selected 1-D read for {} row position {} out of bounds for cube {cube_idx} ({cube_rows} rows)",
                    col_desc.col_name, patch.pos_in_cube
                )));
            }
            if patch.out_idx >= row_count {
                return Err(StorageError::FormatMismatch(format!(
                    "typed selected 1-D read for {} output index {} out of bounds for {row_count} rows",
                    col_desc.col_name, patch.out_idx
                )));
            }
        }
        match axis0_count {
            Some(expected) if expected != shape.axis0_count => {
                return Err(StorageError::FormatMismatch(format!(
                    "typed selected 1-D read for {} found mixed axis-0 lengths: {} and {expected}",
                    col_desc.col_name, shape.axis0_count
                )));
            }
            None => axis0_count = Some(shape.axis0_count),
            _ => {}
        }
    }
    axis0_count.ok_or_else(|| {
        StorageError::FormatMismatch(format!(
            "typed selected 1-D read for {} found no selected rows",
            col_desc.col_name
        ))
    })
}

#[derive(Debug, Clone, Copy)]
pub(super) struct Typed1DCubeShape {
    pub(super) axis0_count: usize,
}

#[derive(Clone, Copy)]
pub(super) struct TypedSelected1DFillPlan<'a> {
    pub(super) table_path: &'a Path,
    pub(super) dm_seq_nr: u32,
    pub(super) header: &'a TiledStManHeader,
    pub(super) target_col_idx: usize,
    pub(super) dt: CasacoreDataType,
    pub(super) elem_size: usize,
    pub(super) patches_by_cube: &'a std::collections::BTreeMap<usize, Vec<SelectedCubeRow>>,
    pub(super) row_count: usize,
    pub(super) axis0_count: usize,
}

impl TypedSelected1DFillPlan<'_> {
    /// The tiles of cube `cube_idx` this read walks, along with its row extent.
    fn tiles(&self, cube_idx: usize) -> Result<(SelectedTiles<'_>, usize), StorageError> {
        let cube = self.header.cubes.get(cube_idx).ok_or_else(|| {
            StorageError::FormatMismatch(format!("typed selected 1-D read missing cube {cube_idx}"))
        })?;
        if cube.file_seq_nr < 0 || cube.cube_shape.is_empty() {
            return Err(StorageError::FormatMismatch(format!(
                "typed selected 1-D read encountered unbacked cube {cube_idx}"
            )));
        }
        let shape = typed_1d_cube_shape(cube)?;
        if shape.axis0_count != self.axis0_count {
            return Err(StorageError::FormatMismatch(format!(
                "typed selected 1-D cube {cube_idx} axis-0 length {} does not match {}",
                shape.axis0_count, self.axis0_count
            )));
        }
        let tiles = SelectedTiles::new(
            self.table_path,
            self.dm_seq_nr,
            self.header,
            self.target_col_idx,
            self.dt,
            cube_idx,
            cube,
        )?;
        Ok((tiles, cube.cube_shape[1]))
    }

    fn validate_output_len(&self, values_len: usize) -> Result<(), StorageError> {
        let expected = self
            .row_count
            .checked_mul(self.axis0_count)
            .ok_or_else(|| StorageError::FormatMismatch("typed 1-D output size overflow".into()))?;
        if values_len < expected {
            return Err(StorageError::FormatMismatch(format!(
                "typed 1-D output buffer has {values_len} elements, need {expected}"
            )));
        }
        Ok(())
    }
}

/// Refuse a cube whose tile shape is not of its rank, which the typed
/// shape checks below would otherwise slice past.
pub(super) fn check_tile_rank(cube: &TsmCubeInfo) -> Result<(), StorageError> {
    if cube.tile_shape.len() == cube.cube_shape.len() {
        return Ok(());
    }
    Err(StorageError::FormatMismatch(format!(
        "typed selected read found tile shape {:?} for cube shape {:?}",
        cube.tile_shape, cube.cube_shape
    )))
}

/// The rank-1 cell shape of `cube`. Its axis may lie in several tiles
/// ([`SelectedTiles`]).
pub(super) fn typed_1d_cube_shape(cube: &TsmCubeInfo) -> Result<Typed1DCubeShape, StorageError> {
    check_tile_rank(cube)?;
    let cell_ndim = cube.cube_shape.len().saturating_sub(1);
    let cell_shape = &cube.cube_shape[..cell_ndim];
    let cell_tile_shape = &cube.tile_shape[..cell_ndim];
    if cell_shape.len() != 1 || cell_tile_shape.len() != 1 {
        return Err(StorageError::FormatMismatch(format!(
            "typed selected 1-D read requires rank-1 cells, found cell_shape={cell_shape:?}"
        )));
    }
    Ok(Typed1DCubeShape {
        axis0_count: cell_shape[0],
    })
}

fn validate_cube_patches(
    patches: &[SelectedCubeRow],
    cube_rows: usize,
    row_count: usize,
) -> Result<(), StorageError> {
    for &selected in patches {
        if selected.pos_in_cube >= cube_rows {
            return Err(StorageError::FormatMismatch(format!(
                "typed selected 1-D row position {} exceeds cube rows {cube_rows}",
                selected.pos_in_cube
            )));
        }
        if selected.out_idx >= row_count {
            return Err(StorageError::FormatMismatch(format!(
                "typed selected 1-D output index {} exceeds {row_count}",
                selected.out_idx
            )));
        }
    }
    Ok(())
}

/// Decode each selected row's cell into `values` (`[row, axis 0]`),
/// gathering it from every tile along axis 0 that holds a part.
pub(super) fn fill_typed_selected_1d_rows<T: Copy>(
    plan: TypedSelected1DFillPlan<'_>,
    session: &mut TileReadSession,
    values: &mut [T],
    decode: fn(&[u8], bool) -> T,
) -> Result<(), StorageError> {
    plan.validate_output_len(values.len())?;
    let elem_size = plan.elem_size;
    if elem_size == 0 {
        return Err(StorageError::FormatMismatch(
            "typed selected 1-D decode requires non-zero element size".into(),
        ));
    }
    for (&cube_idx, patches) in plan.patches_by_cube {
        if patches.is_empty() {
            continue;
        }
        let (tiles, cube_rows) = plan.tiles(cube_idx)?;
        validate_cube_patches(patches, cube_rows, plan.row_count)?;
        for (row_tile, row_patches) in tiles.rows_by_tile(patches) {
            for span in tiles.axis0_spans() {
                let tile = tiles.shared(tiles.tile_index(&[span.tile, row_tile]), session)?;
                let span_bytes = span.len.checked_mul(elem_size).ok_or_else(|| {
                    StorageError::FormatMismatch("typed 1-D span byte length overflow".into())
                })?;
                for &selected in &row_patches {
                    let src = tiles
                        .row_offset(selected)
                        .checked_mul(elem_size)
                        .ok_or_else(|| {
                            StorageError::FormatMismatch(
                                "typed 1-D source byte offset overflow".into(),
                            )
                        })?;
                    let src_end = src.checked_add(span_bytes).ok_or_else(|| {
                        StorageError::FormatMismatch("typed 1-D source byte end overflow".into())
                    })?;
                    let src_slice = tile.get(src..src_end).ok_or_else(|| {
                        StorageError::FormatMismatch(format!(
                            "typed 1-D tile slice {src}..{src_end} exceeds tile length {}",
                            tile.len()
                        ))
                    })?;
                    let dst = selected.out_idx * plan.axis0_count + span.start;
                    let dst_slice = values.get_mut(dst..dst + span.len).ok_or_else(|| {
                        StorageError::FormatMismatch("typed 1-D output slice out of bounds".into())
                    })?;
                    for (axis0, value) in dst_slice.iter_mut().enumerate() {
                        let byte = axis0 * elem_size;
                        *value = decode(&src_slice[byte..byte + elem_size], SHARED_TILE_BIG_ENDIAN);
                    }
                }
            }
        }
    }
    Ok(())
}

/// Copy each selected row's cell into `values` (`[row, axis 0]`), a run of
/// elements from every tile along axis 0 that holds a part.
pub(super) fn fill_typed_selected_1d_rows_by_copy<T: TilePixel>(
    plan: TypedSelected1DFillPlan<'_>,
    session: &mut TileReadSession,
    values: &mut [T],
) -> Result<(), StorageError> {
    if plan.elem_size != T::ELEM_SIZE {
        return Err(StorageError::FormatMismatch(format!(
            "typed selected 1-D element size {} does not match {}",
            plan.elem_size,
            T::ELEM_SIZE
        )));
    }
    plan.validate_output_len(values.len())?;
    let elem_size = plan.elem_size;
    let values_bytes = tile_values_as_bytes_mut(values);
    for (&cube_idx, patches) in plan.patches_by_cube {
        if patches.is_empty() {
            continue;
        }
        let (tiles, cube_rows) = plan.tiles(cube_idx)?;
        validate_cube_patches(patches, cube_rows, plan.row_count)?;
        for (row_tile, row_patches) in tiles.rows_by_tile(patches) {
            for span in tiles.axis0_spans() {
                let tile = tiles.shared(tiles.tile_index(&[span.tile, row_tile]), session)?;
                let span_bytes = span.len.checked_mul(elem_size).ok_or_else(|| {
                    StorageError::FormatMismatch("typed 1-D span byte length overflow".into())
                })?;
                for &selected in &row_patches {
                    let src_byte = tiles
                        .row_offset(selected)
                        .checked_mul(elem_size)
                        .ok_or_else(|| {
                            StorageError::FormatMismatch(
                                "typed 1-D source byte offset overflow".into(),
                            )
                        })?;
                    let dst_byte = (selected.out_idx * plan.axis0_count + span.start)
                        .checked_mul(elem_size)
                        .ok_or_else(|| {
                            StorageError::FormatMismatch(
                                "typed 1-D destination byte offset overflow".into(),
                            )
                        })?;
                    if src_byte
                        .checked_add(span_bytes)
                        .is_none_or(|end| end > tile.len())
                        || dst_byte
                            .checked_add(span_bytes)
                            .is_none_or(|end| end > values_bytes.len())
                    {
                        return Err(StorageError::FormatMismatch(
                            "typed 1-D copy bounds out of range".into(),
                        ));
                    }
                    copy_pixels::<T>(values_bytes, dst_byte, &tile, src_byte, span.len);
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn one_col_table_desc(name: &str, dt: CasacoreDataType) -> TableDescContents {
        TableDescContents {
            name: String::new(),
            version: String::new(),
            comment: String::new(),
            table_keywords: RecordValue::default(),
            private_keywords: RecordValue::default(),
            columns: vec![ColumnDescContents {
                class_name: String::new(),
                col_name: name.into(),
                comment: String::new(),
                data_manager_type: "TiledColumnStMan".into(),
                data_manager_group: name.into(),
                data_type: dt,
                option: 0,
                nrdim: 1,
                shape: vec![],
                max_length: 0,
                scalar_default: crate::schema::ScalarDefault::default(),
                keywords: RecordValue::default(),
                is_array: true,
                primitive_type: dt.to_primitive_type(),
            }],
        }
    }

    fn write_test_manager(
        dir: &Path,
        variant: &TiledVariant,
        header: &TiledStManHeader,
    ) -> (TiledReadMetadata, DataManagerEntry, PlainColumnEntry) {
        write_tiled_header(&dir.join("table.f0"), variant, header).expect("write header");
        let dm = DataManagerEntry {
            type_name: variant.manager_name().into(),
            seq_nr: 0,
            data: Vec::new(),
        };
        let meta = TiledReadMetadata::open(dir, std::slice::from_ref(&dm)).expect("open meta");
        let col = PlainColumnEntry {
            original_name: header.hypercolumn_name.clone(),
            dm_seq_nr: 0,
            is_array: true,
        };
        (meta, dm, col)
    }

    #[test]
    fn typed_1d_rejects_unbacked_cube_and_oob_rows_instead_of_returning_zeros() {
        let dir = tempfile::tempdir().expect("tempdir");
        let table_desc = one_col_table_desc("WEIGHT", CasacoreDataType::TpFloat);

        // 1. Unbacked TiledColumnStMan cube (file_seq_nr == -1) must error, not return zeros.
        let unbacked_hdr = TiledStManHeader {
            big_endian: false,
            seq_nr: 0,
            nrrow: 2,
            col_data_types: vec![CasacoreDataType::TpFloat],
            hypercolumn_name: "WEIGHT".into(),
            max_cache_size: 0,
            nrdim: 2,
            files: vec![],
            cubes: vec![TsmCubeInfo {
                values: RecordValue::default(),
                extensible: true,
                cube_shape: vec![2, 2],
                tile_shape: vec![2, 4],
                file_seq_nr: -1,
                file_offset: 0,
            }],
        };
        let col_variant = TiledVariant::Column {
            default_tile_shape: vec![2, 4],
        };
        let (meta, dm, col) = write_test_manager(dir.path(), &col_variant, &unbacked_hdr);
        let bound = vec![(0usize, &col)];
        let err =
            load_tiled_column_rows_1d_typed(dir.path(), &meta, &dm, &table_desc, &bound, 0, &[0])
                .expect_err("unbacked cube must fail");
        assert!(err.to_string().contains("unbacked"), "{err}");

        // 2. Backed cube with 2 rows in a 4-row tile must reject OOB row 2 (padding slot).
        let raw = vec![0u8; 2 * 4 * 4];
        std::fs::write(tsm_data_path(dir.path(), 0, 0), &raw).expect("write tsm");
        let backed_hdr = TiledStManHeader {
            files: vec![Some(TsmFileInfo {
                seq_nr: 0,
                length: raw.len() as i64,
            })],
            cubes: vec![TsmCubeInfo {
                file_seq_nr: 0,
                ..unbacked_hdr.cubes[0].clone()
            }],
            ..unbacked_hdr
        };
        let (meta, dm, col) = write_test_manager(dir.path(), &col_variant, &backed_hdr);
        let bound = vec![(0usize, &col)];
        let err =
            load_tiled_column_rows_1d_typed(dir.path(), &meta, &dm, &table_desc, &bound, 0, &[2])
                .expect_err("padding OOB row must fail");
        assert!(err.to_string().contains("out of bounds"), "{err}");

        // 3. usize::MAX must fail cleanly without panicking in rows_reached.
        let err = load_tiled_column_rows_1d_typed(
            dir.path(),
            &meta,
            &dm,
            &table_desc,
            &bound,
            0,
            &[usize::MAX],
        )
        .expect_err("usize::MAX row must fail cleanly");
        assert!(err.to_string().contains("out of range"), "{err}");
    }

    #[test]
    fn typed_1d_shape_variant_guards_u32_overflow_row_indices_and_decodes_bool_endian() {
        let dir = tempfile::tempdir().expect("tempdir");
        // Write a big-endian packed Bool 1-D cube: 3 elements x 2 rows, split into [2, 2] tiles.
        let table_desc = one_col_table_desc("FLAGS", CasacoreDataType::TpBool);
        // Tile 0 (axis0 0..2, rows 0..2): row0=[T, F], row1=[F, T] -> bits [1, 0, 0, 1] = 0b1001 = 0x09.
        // Tile 1 (axis0 2..3, rows 0..2): row0=[T, pad0], row1=[F, pad0] -> bits [1, 0, 0, 0] = 0x01.
        std::fs::write(tsm_data_path(dir.path(), 0, 0), [0x09u8, 0x01u8]).expect("write bool tsm");
        let hdr = TiledStManHeader {
            big_endian: true,
            seq_nr: 0,
            nrrow: 2,
            col_data_types: vec![CasacoreDataType::TpBool],
            hypercolumn_name: "FLAGS".into(),
            max_cache_size: 0,
            nrdim: 2,
            files: vec![Some(TsmFileInfo {
                seq_nr: 0,
                length: 2,
            })],
            cubes: vec![
                TsmCubeInfo {
                    values: RecordValue::default(),
                    extensible: false,
                    cube_shape: vec![],
                    tile_shape: vec![],
                    file_seq_nr: -1,
                    file_offset: 0,
                },
                TsmCubeInfo {
                    values: RecordValue::default(),
                    extensible: true,
                    cube_shape: vec![3, 2],
                    tile_shape: vec![2, 2],
                    file_seq_nr: 0,
                    file_offset: 0,
                },
            ],
        };
        let shape_variant = TiledVariant::Shape {
            default_tile_shape: vec![2, 2],
            nr_used_row_map: 1,
            row_map: vec![1],
            cube_map: vec![1],
            pos_map: vec![1],
        };
        let (meta, dm, col) = write_test_manager(dir.path(), &shape_variant, &hdr);
        let bound = vec![(0usize, &col)];

        // Reading both rows in reverse order decodes packed split-axis0 bool tiles accurately.
        let Some(SelectedArray1DCells::Bool(cells)) = load_tiled_column_rows_1d_typed(
            dir.path(),
            &meta,
            &dm,
            &table_desc,
            &bound,
            0,
            &[1, 0],
        )
        .expect("read bool 1-D") else {
            panic!("expected Bool cells");
        };
        assert_eq!(cells.values(), &[false, true, false, true, false, true]);

        // Row index > u32::MAX must not truncate & underflow inside shape_row_location.
        #[cfg(target_pointer_width = "64")]
        {
            let big_row = (u32::MAX as usize) + 1;
            let err = load_tiled_column_rows_1d_typed(
                dir.path(),
                &meta,
                &dm,
                &table_desc,
                &bound,
                0,
                &[big_row],
            )
            .expect_err("row > u32::MAX must fail cleanly");
            assert!(err.to_string().contains("mapped 0 of 1"), "{err}");
        }
    }
}
