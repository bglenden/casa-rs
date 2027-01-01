// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

/// The hypercolumn a tiled writer lays out: its name, which the header
/// records, and the table description's private keywords, which hold its
/// definition if the table has one.
#[derive(Clone, Copy)]
pub(super) struct Hypercolumn<'a> {
    pub(super) name: &'a str,
    pub(super) private_keywords: &'a RecordValue,
}

fn checked_shape_i32_to_usize(shape: &[i32], col_name: &str) -> Result<Vec<usize>, StorageError> {
    shape
        .iter()
        .map(|&extent| {
            usize::try_from(extent).map_err(|_| {
                StorageError::FormatMismatch(format!(
                    "tiled column '{col_name}' has negative fixed shape extent {extent}"
                ))
            })
        })
        .collect()
}

fn resolve_tiled_column_types(
    col_descs: &[ColumnDescContents],
) -> Result<(Vec<CasacoreDataType>, usize), StorageError> {
    let mut col_data_types = Vec::with_capacity(col_descs.len());
    let mut bytes_per_cell_element = 0usize;
    for col_desc in col_descs {
        let dt = CasacoreDataType::from_primitive_type(col_desc.require_primitive_type()?, false);
        let elem_size = tile_element_size(dt);
        if elem_size == 0 {
            return Err(StorageError::FormatMismatch(format!(
                "unsupported tiled column '{}' element type: {dt:?}",
                col_desc.col_name
            )));
        }
        bytes_per_cell_element =
            bytes_per_cell_element
                .checked_add(elem_size)
                .ok_or_else(|| {
                    StorageError::FormatMismatch("tiled column element bytes overflow".to_string())
                })?;
        col_data_types.push(dt);
    }
    Ok((col_data_types, bytes_per_cell_element))
}

fn validate_cell_array<'a>(
    value: &'a Value,
    expected_dt: CasacoreDataType,
    expected_shape: Option<&[usize]>,
    col_name: &str,
    row_idx: usize,
) -> Result<&'a ArrayValue, StorageError> {
    let Value::Array(av) = value else {
        return Err(StorageError::FormatMismatch(format!(
            "tiled column '{col_name}' row {row_idx} expected array value"
        )));
    };
    if matches!(av, ArrayValue::String(_)) {
        return Err(StorageError::FormatMismatch(
            "string arrays not supported in tiled storage".to_string(),
        ));
    }
    let actual_dt = CasacoreDataType::from_primitive_type(av.primitive_type(), false);
    if actual_dt != expected_dt {
        return Err(StorageError::FormatMismatch(format!(
            "tiled column '{col_name}' row {row_idx} has element type {actual_dt:?}, expected {expected_dt:?}"
        )));
    }
    if let Some(shape) = expected_shape
        && !array_shape_equals(av, shape)
    {
        return Err(StorageError::FormatMismatch(format!(
            "tiled column '{col_name}' row {row_idx} has shape {:?}, expected {shape:?}",
            av.shape()
        )));
    }
    Ok(av)
}

#[allow(clippy::too_many_arguments)]
fn encode_validated_cube_column<'a>(
    values: impl Iterator<Item = (usize, Option<&'a Value>)>,
    expected_dt: CasacoreDataType,
    cell_shape: &[usize],
    cube_shape: &[usize],
    elem_size: usize,
    big_endian: bool,
    col_name: &str,
) -> Result<Vec<u8>, StorageError> {
    let cell_nelem = checked_storage_product(cell_shape, "tiled cell elements")?;
    let row_bytes = cell_nelem
        .checked_mul(elem_size)
        .ok_or_else(|| StorageError::FormatMismatch("tiled row byte size overflow".into()))?;
    let cube_nelem = checked_storage_product(cube_shape, "tiled cube elements")?;
    let total_bytes = cube_nelem
        .checked_mul(elem_size)
        .ok_or_else(|| StorageError::FormatMismatch("tiled cube byte size overflow".into()))?;
    let mut cube_bytes = try_zeroed_vec(total_bytes, "tiled cube bytes")?;

    for (pos, (row_idx, value)) in values.enumerate() {
        let Some(value) = value else {
            continue;
        };
        let av = validate_cell_array(value, expected_dt, Some(cell_shape), col_name, row_idx)?;
        let (encoded, encoded_dt) = encode_tiled_array(av, big_endian)?;
        if encoded_dt != expected_dt || encoded.len() != row_bytes {
            return Err(StorageError::FormatMismatch(format!(
                "tiled column '{col_name}' row {row_idx} encoded {} bytes ({encoded_dt:?}), expected {row_bytes} ({expected_dt:?})",
                encoded.len()
            )));
        }
        let start = pos
            .checked_mul(row_bytes)
            .ok_or_else(|| StorageError::FormatMismatch("tiled cube row offset overflow".into()))?;
        let end = start
            .checked_add(row_bytes)
            .ok_or_else(|| StorageError::FormatMismatch("tiled cube row end overflow".into()))?;
        if end > cube_bytes.len() {
            return Err(StorageError::FormatMismatch(format!(
                "tiled column '{col_name}' row {row_idx} span {start}..{end} exceeds cube size {}",
                cube_bytes.len()
            )));
        }
        cube_bytes[start..end].copy_from_slice(&encoded);
    }
    Ok(cube_bytes)
}

#[allow(clippy::too_many_arguments)]
fn publish_tiled_column_cube(
    table_path: &Path,
    dm_seq_nr: u32,
    dm_name: &str,
    big_endian: bool,
    nrrow: usize,
    col_data_types: Vec<CasacoreDataType>,
    col_cube_data: &[Vec<u8>],
    col_offsets: &[usize],
    bucket_size: usize,
    cube_shape: Vec<usize>,
    tile_shape: Vec<usize>,
    default_ts_i32: Vec<i32>,
    mut profiler: Option<StorageProfiler>,
) -> Result<(), StorageError> {
    let nrdim = u32::try_from(cube_shape.len())
        .map_err(|_| StorageError::FormatMismatch("tiled column rank overflows u32".into()))?;
    let (tsm_data, nr_tiles, nrpixels) = assemble_cube_tiles(
        col_cube_data,
        &col_data_types,
        col_offsets,
        bucket_size,
        &cube_shape,
        &tile_shape,
    )?;
    if let Some(profiler) = profiler.as_mut() {
        profiler.mark_with_detail(
            "assemble_tiles",
            Some(format!(
                "tiles={} bucket_size={} nrpixels={}",
                nr_tiles, bucket_size, nrpixels
            )),
        );
    }
    let file_len = i64::try_from(tsm_data.len()).map_err(|_| {
        StorageError::FormatMismatch("tiled column payload length exceeds i64".into())
    })?;
    let nrrow_u64 = u64::try_from(nrrow)
        .map_err(|_| StorageError::FormatMismatch("tiled column row count exceeds u64".into()))?;
    let header = TiledStManHeader {
        big_endian,
        seq_nr: dm_seq_nr,
        nrrow: nrrow_u64,
        col_data_types,
        hypercolumn_name: dm_name.to_string(),
        max_cache_size: 0,
        nrdim,
        files: vec![Some(TsmFileInfo {
            seq_nr: 0,
            length: file_len,
        })],
        cubes: vec![TsmCubeInfo {
            values: RecordValue::default(),
            extensible: true,
            cube_shape,
            tile_shape,
            file_seq_nr: 0,
            file_offset: 0,
        }],
    };
    let variant = TiledVariant::Column {
        default_tile_shape: default_ts_i32,
    };
    let header_bytes = serialize_tiled_header(&variant, &header)?;

    let mut staged = StagedManagerFiles::new(table_path, dm_seq_nr);
    staged.stage_tsm_bytes(0, &tsm_data)?;
    staged.publish(&header_bytes)?;
    if let Some(profiler) = profiler.as_mut() {
        profiler.mark("write_header");
    }
    Ok(())
}

/// Save columns to a tiled storage manager.
///
/// Determines the appropriate variant from the `DataManagerKind` and writes
/// header + tile data files.
///
/// `dm_name` is the hypercolumn / data-manager name written into the
/// TiledStMan header. C++ uses this to look up the DM when opening the
/// table. Pass the column name (or an explicit name) to match C++ behaviour.
/// The tiles are laid out as casacore lays them out: over the hypercolumn's
/// data columns in the order of its definition, if `private_keywords` (the
/// table description's) holds one, else the binding order, sorted by
/// descending pixel size (#755).
#[allow(clippy::too_many_arguments)]
pub(crate) fn save_tiled_columns(
    table_path: &Path,
    dm_seq_nr: u32,
    dm_type_name: &str,
    all_col_descs: &[ColumnDescContents],
    rows: &[RecordValue],
    big_endian: bool,
    default_tile_shape: Option<&[usize]>,
    dm_name: &str,
    private_keywords: &RecordValue,
) -> Result<(), StorageError> {
    let mut profiler = StorageProfiler::start(format!(
        "tiled::save_tiled_columns dm_seq={} type={} cols={} rows={}",
        dm_seq_nr,
        dm_type_name,
        all_col_descs.len(),
        rows.len()
    ));
    let hypercolumn = Hypercolumn {
        name: dm_name,
        private_keywords,
    };
    let result = match dm_type_name {
        "TiledColumnStMan" => save_tiled_column_stman(
            table_path,
            dm_seq_nr,
            all_col_descs,
            rows,
            big_endian,
            default_tile_shape,
            hypercolumn,
        ),
        "TiledShapeStMan" => save_tiled_shape_stman(
            table_path,
            dm_seq_nr,
            all_col_descs,
            rows,
            big_endian,
            default_tile_shape,
            hypercolumn,
        ),
        "TiledCellStMan" => save_tiled_cell_stman(
            table_path,
            dm_seq_nr,
            all_col_descs,
            rows,
            big_endian,
            default_tile_shape,
            hypercolumn,
        ),
        other => Err(StorageError::FormatMismatch(format!(
            "unknown tiled DM type: {other}"
        ))),
    };
    if let Some(profiler) = profiler.as_mut() {
        profiler.mark("dispatch_complete");
    }
    result
}

pub(crate) struct SingleColumnTiledSaveOptions<'a> {
    pub(crate) dm_type_name: &'a str,
    pub(crate) big_endian: bool,
    pub(crate) default_tile_shape: Option<&'a [usize]>,
    pub(crate) dm_name: &'a str,
}

pub(crate) fn save_tiled_single_column_values(
    table_path: &Path,
    dm_seq_nr: u32,
    col_desc: &ColumnDescContents,
    values: &[Option<&Value>],
    options: SingleColumnTiledSaveOptions<'_>,
) -> Result<(), StorageError> {
    match options.dm_type_name {
        "TiledColumnStMan" => save_single_column_tiled_column_stman(
            table_path,
            dm_seq_nr,
            col_desc,
            values,
            options.big_endian,
            options.default_tile_shape,
            options.dm_name,
        ),
        "TiledShapeStMan" => save_single_column_tiled_shape_stman(
            table_path,
            dm_seq_nr,
            col_desc,
            values,
            options.big_endian,
            options.default_tile_shape,
            options.dm_name,
        ),
        _ => {
            let rows: Vec<RecordValue> = values
                .iter()
                .map(|value| match value {
                    Some(value) => RecordValue::new(vec![RecordField::new(
                        col_desc.col_name.clone(),
                        (*value).clone(),
                    )]),
                    None => RecordValue::default(),
                })
                .collect();
            save_tiled_columns(
                table_path,
                dm_seq_nr,
                options.dm_type_name,
                std::slice::from_ref(col_desc),
                &rows,
                options.big_endian,
                options.default_tile_shape,
                options.dm_name,
                &RecordValue::default(),
            )
        }
    }
}

pub(crate) fn save_empty_tiled_shape_column(
    table_path: &Path,
    dm_seq_nr: u32,
    col_desc: &ColumnDescContents,
    row_count: usize,
    big_endian: bool,
    default_tile_shape: Option<&[usize]>,
    dm_name: &str,
) -> Result<(), StorageError> {
    let (col_data_types, _) = resolve_tiled_column_types(std::slice::from_ref(col_desc))?;
    let nrdim = if col_desc.nrdim > 0 {
        checked_nrdim_plus_one(col_desc.nrdim, &col_desc.col_name)?
    } else if col_desc.nrdim >= -1 {
        2
    } else {
        return Err(StorageError::FormatMismatch(format!(
            "tiled column '{}' has invalid dimensionality {}",
            col_desc.col_name, col_desc.nrdim
        )));
    };
    let default_tile_shape_i32 = default_tile_shape
        .map(validate_default_tile_shape_i32)
        .transpose()?
        .unwrap_or_default();
    let nrrow = u64::try_from(row_count)
        .map_err(|_| StorageError::FormatMismatch(format!("row count {row_count} exceeds u64")))?;
    let header = TiledStManHeader {
        big_endian,
        seq_nr: dm_seq_nr,
        nrrow,
        col_data_types,
        hypercolumn_name: dm_name.to_string(),
        max_cache_size: 0,
        nrdim,
        files: Vec::new(),
        cubes: vec![TsmCubeInfo {
            values: RecordValue::default(),
            extensible: false,
            cube_shape: Vec::new(),
            tile_shape: Vec::new(),
            file_seq_nr: -1,
            file_offset: 0,
        }],
    };
    let variant = TiledVariant::Shape {
        default_tile_shape: default_tile_shape_i32,
        nr_used_row_map: 0,
        row_map: Vec::new(),
        cube_map: Vec::new(),
        pos_map: Vec::new(),
    };
    let header_bytes = serialize_tiled_header(&variant, &header)?;
    StagedManagerFiles::new(table_path, dm_seq_nr).publish(&header_bytes)
}

pub(super) fn save_single_column_tiled_column_stman(
    table_path: &Path,
    dm_seq_nr: u32,
    col_desc: &ColumnDescContents,
    values: &[Option<&Value>],
    big_endian: bool,
    user_tile_shape: Option<&[usize]>,
    dm_name: &str,
) -> Result<(), StorageError> {
    let mut profiler = StorageProfiler::start(format!(
        "tiled::column dm_seq={} cols=1 rows={}",
        dm_seq_nr,
        values.len()
    ));
    // With no rows the cube's row axis is empty and it has no tiles, as
    // `TiledColumnStMan::create64` makes it (#764 review).
    let nrrow = values.len();
    let cell_shape = checked_shape_i32_to_usize(&col_desc.shape, &col_desc.col_name)?;
    let mut cube_shape = cell_shape.clone();
    cube_shape.push(nrrow);

    let (col_data_types, elem_size) = resolve_tiled_column_types(std::slice::from_ref(col_desc))?;
    let col_data_type = col_data_types[0];
    let tile_shape = planned_tile_shape(&cell_shape, Some(nrrow), elem_size, user_tile_shape)?;
    let default_ts_i32 = validate_default_tile_shape_i32(&tile_shape)?;
    if let Some(profiler) = profiler.as_mut() {
        profiler.mark_with_detail(
            "layout",
            Some(format!(
                "cube_shape={} tile_shape={}",
                format_shape(&cube_shape),
                format_shape(&tile_shape)
            )),
        );
    }

    let cell_nelem = checked_storage_product(&cell_shape, "tiled cell elements")?;
    let (bucket_size, col_offsets) =
        checked_tile_layout(std::slice::from_ref(&col_data_type), &tile_shape)?;
    for (row_idx, value) in values.iter().enumerate() {
        if let Some(value) = value {
            validate_cell_array(
                value,
                col_data_type,
                Some(&cell_shape),
                &col_desc.col_name,
                row_idx,
            )?;
        }
    }
    let cube_bytes =
        encode_column_cube_values(values, &cube_shape, cell_nelem, elem_size, big_endian)?;
    publish_tiled_column_cube(
        table_path,
        dm_seq_nr,
        dm_name,
        big_endian,
        nrrow,
        col_data_types,
        std::slice::from_ref(&cube_bytes),
        &col_offsets,
        bucket_size,
        cube_shape,
        tile_shape,
        default_ts_i32,
        profiler,
    )
}

/// Group rows in order of first occurrence of each cell shape.
fn group_shapes<'a>(
    cells: impl Iterator<Item = (usize, &'a [usize])>,
) -> Vec<(Vec<usize>, Vec<usize>)> {
    let mut groups: Vec<(Vec<usize>, Vec<usize>)> = Vec::new();
    for (row, shape) in cells {
        if let Some((_, indices)) = groups
            .iter_mut()
            .find(|(candidate, _)| candidate.as_slice() == shape)
        {
            indices.push(row);
        } else {
            groups.push((shape.to_vec(), vec![row]));
        }
    }
    groups
}

struct ShapeIndex {
    header: TiledStManHeader,
    infer_nrdim: bool,
    row_locations: Vec<(u32, u32, u32)>,
}

impl ShapeIndex {
    fn new(
        dm_seq_nr: u32,
        dm_name: &str,
        big_endian: bool,
        nrrow: usize,
        first: Option<&ColumnDescContents>,
        col_data_types: Vec<CasacoreDataType>,
    ) -> Result<Self, StorageError> {
        let rows = if first.is_some() { nrrow } else { 0 };
        let nrrow_u64 = u64::try_from(rows).map_err(|_| {
            StorageError::FormatMismatch("tiled shape row count exceeds u64".into())
        })?;
        let (nrdim, infer_nrdim) = match first {
            None => (0, false),
            Some(column) if column.nrdim > 0 => (
                checked_nrdim_plus_one(column.nrdim, &column.col_name)?,
                false,
            ),
            Some(column) if column.nrdim >= -1 => (if rows > 0 { 2 } else { 0 }, rows > 0),
            Some(column) => {
                return Err(StorageError::FormatMismatch(format!(
                    "tiled column '{}' has invalid dimensionality {}",
                    column.col_name, column.nrdim
                )));
            }
        };
        Ok(Self {
            header: TiledStManHeader {
                big_endian,
                seq_nr: dm_seq_nr,
                nrrow: nrrow_u64,
                col_data_types,
                hypercolumn_name: dm_name.to_string(),
                max_cache_size: 0,
                nrdim,
                files: vec![],
                cubes: vec![TsmCubeInfo {
                    values: RecordValue::default(),
                    extensible: false,
                    cube_shape: vec![],
                    tile_shape: vec![],
                    file_seq_nr: -1,
                    file_offset: 0,
                }],
            },
            infer_nrdim,
            row_locations: Vec::new(),
        })
    }

    fn next_file_seq_nr(&self) -> Result<u32, StorageError> {
        let seq = i32::try_from(self.header.files.len()).map_err(|_| {
            StorageError::FormatMismatch("TiledShapeStMan file count exceeds i32::MAX".into())
        })?;
        Ok(seq as u32)
    }

    fn add_cube(
        &mut self,
        cube_shape: Vec<usize>,
        tile_shape: Vec<usize>,
        file_len: usize,
        group_rows: &[usize],
    ) -> Result<(), StorageError> {
        let cube_idx = u32::try_from(self.header.cubes.len()).map_err(|_| {
            StorageError::FormatMismatch("TiledShapeStMan cube count exceeds u32::MAX".into())
        })?;
        let file_seq_nr = self.next_file_seq_nr()?;
        let file_len_i64 = i64::try_from(file_len).map_err(|_| {
            StorageError::FormatMismatch("TiledShapeStMan cube length exceeds i64::MAX".into())
        })?;
        if self.infer_nrdim {
            self.header.nrdim = u32::try_from(cube_shape.len()).map_err(|_| {
                StorageError::FormatMismatch("TiledShapeStMan cube rank exceeds u32::MAX".into())
            })?;
            self.infer_nrdim = false;
        }
        self.header.files.push(Some(TsmFileInfo {
            seq_nr: file_seq_nr,
            length: file_len_i64,
        }));

        self.header.cubes.push(TsmCubeInfo {
            values: RecordValue::default(),
            extensible: true,
            cube_shape,
            tile_shape,
            file_seq_nr: file_seq_nr as i32,
            file_offset: 0,
        });

        for (pos_in_cube, &row_idx) in group_rows.iter().enumerate() {
            let row_u32 = u32::try_from(row_idx).map_err(|_| {
                StorageError::FormatMismatch(format!(
                    "TiledShapeStMan row index {row_idx} exceeds casacore u32 row-map limit"
                ))
            })?;
            let pos_u32 = u32::try_from(pos_in_cube).map_err(|_| {
                StorageError::FormatMismatch(format!(
                    "TiledShapeStMan cube position {pos_in_cube} exceeds casacore u32 limit"
                ))
            })?;
            self.row_locations.push((row_u32, cube_idx, pos_u32));
        }
        Ok(())
    }

    fn publish(
        self,
        staged: StagedManagerFiles<'_>,
        user_tile_shape: Option<&[usize]>,
        bytes_per_cell_element: usize,
        mut profiler: Option<StorageProfiler>,
    ) -> Result<(), StorageError> {
        let nrrow = usize::try_from(self.header.nrrow).map_err(|_| {
            StorageError::FormatMismatch("TiledShapeStMan row count exceeds usize".into())
        })?;
        let mut row_locations = self.row_locations;
        let (row_map_vec, cube_map_vec, pos_map_vec) = shape_row_intervals(&mut row_locations);
        if let Some(profiler) = profiler.as_mut() {
            profiler.mark_with_detail("row_map", Some(format!("intervals={}", row_map_vec.len())));
        }

        let default_ts_i32 = if nrrow == 0 {
            if let Some(ts) = user_tile_shape {
                let _ = validate_default_tile_shape_i32(ts)?;
            }
            vec![]
        } else if let Some(ts) = user_tile_shape {
            validate_default_tile_shape_i32(ts)?
        } else if let Some(first) = self.header.cubes.get(1) {
            let cell_shape = &first.cube_shape[..first.cube_shape.len() - 1];
            let planned = default_tile_shape_for(cell_shape, nrrow, bytes_per_cell_element)?;
            validate_default_tile_shape_i32(&planned)?
        } else {
            vec![]
        };
        let nr_used_row_map = u32::try_from(row_map_vec.len()).map_err(|_| {
            StorageError::FormatMismatch("TiledShapeStMan row-map length exceeds u32::MAX".into())
        })?;
        let variant = TiledVariant::Shape {
            default_tile_shape: default_ts_i32,
            nr_used_row_map,
            row_map: row_map_vec,
            cube_map: cube_map_vec,
            pos_map: pos_map_vec,
        };
        let header_bytes = serialize_tiled_header(&variant, &self.header)?;
        staged.publish(&header_bytes)?;
        if let Some(profiler) = profiler.as_mut() {
            profiler.mark("write_header");
        }

        Ok(())
    }
}

pub(super) fn save_single_column_tiled_shape_stman(
    table_path: &Path,
    dm_seq_nr: u32,
    col_desc: &ColumnDescContents,
    values: &[Option<&Value>],
    big_endian: bool,
    user_tile_shape: Option<&[usize]>,
    dm_name: &str,
) -> Result<(), StorageError> {
    let mut profiler = StorageProfiler::start(format!(
        "tiled::shape dm_seq={} cols=1 rows={}",
        dm_seq_nr,
        values.len()
    ));
    let nrrow = values.len();
    let (col_data_types, elem_size) = resolve_tiled_column_types(std::slice::from_ref(col_desc))?;
    let col_data_type = col_data_types[0];
    if let Some(ts) = user_tile_shape {
        let _ = validate_default_tile_shape_i32(ts)?;
    }
    for (row_idx, value) in values.iter().enumerate() {
        if let Some(value) = value {
            let av = validate_cell_array(value, col_data_type, None, &col_desc.col_name, row_idx)?;
            if av.shape().is_empty() {
                planned_tile_shape(&[], Some(1), elem_size, user_tile_shape)?;
            }
        }
    }

    let mut index = ShapeIndex::new(
        dm_seq_nr,
        dm_name,
        big_endian,
        nrrow,
        Some(col_desc),
        vec![col_data_type],
    )?;
    let shape_groups = same_shape_group(values).unwrap_or_else(|| {
        group_shapes(values.iter().enumerate().filter_map(|(row, cell)| {
            let Some(Value::Array(av)) = *cell else {
                return None;
            };
            Some((row, av.shape()))
        }))
    });
    if let Some(profiler) = profiler.as_mut() {
        profiler.mark_with_detail(
            "group_shapes",
            Some(format!("shape_groups={}", shape_groups.len())),
        );
    }

    let mut staged = StagedManagerFiles::new(table_path, dm_seq_nr);
    for (group_idx, (cell_shape, group_rows)) in shape_groups.iter().enumerate() {
        let cube_idx = group_idx + 1;
        let n_in_cube = group_rows.len();
        let mut cube_shape = cell_shape.clone();
        cube_shape.push(n_in_cube);

        let tile_shape =
            planned_tile_shape(cell_shape, Some(n_in_cube), elem_size, user_tile_shape)?;
        let file_seq_nr = index.next_file_seq_nr()?;
        let (bucket_size, col_offsets) =
            checked_tile_layout(std::slice::from_ref(&col_data_type), &tile_shape)?;
        let tiles_per_dim: Vec<usize> = cube_shape
            .iter()
            .zip(tile_shape.iter())
            .map(|(&cs, &ts)| cs.div_ceil(ts))
            .collect();
        let nr_tiles = checked_storage_product(&tiles_per_dim, "tile count")?;
        let cell_nelem = checked_storage_product(cell_shape, "tiled cell elements")?;

        let group_values: Vec<Option<&Value>> =
            group_rows.iter().map(|&row_idx| values[row_idx]).collect();
        let temp_tsm_path = staged.alloc_temp_path(&format!("tsm{file_seq_nr}"))?;
        let file_len = if let Some(streamed) = write_single_column_shape_cube_direct_to_file(
            &temp_tsm_path,
            &group_values,
            cell_shape,
            &tile_shape,
            cell_nelem,
            elem_size,
            nr_tiles,
            bucket_size,
            col_offsets[0],
            col_data_type,
            big_endian,
            profiler.is_some(),
        )? {
            staged.register_tsm_temp(file_seq_nr, temp_tsm_path);
            if let Some(profiler) = profiler.as_mut() {
                profiler.mark_with_detail(
                    "stream_cube_file",
                    Some(format!(
                        "cube={} shape={} rows={} tile_shape={} bytes={} assemble={:.3}s write={:.3}s",
                        cube_idx,
                        format_shape(&cube_shape),
                        n_in_cube,
                        format_shape(&tile_shape),
                        streamed.bytes,
                        streamed.assemble_seconds,
                        streamed.write_seconds
                    )),
                );
            }
            streamed.bytes
        } else {
            let cube_bytes = encode_column_cube_values(
                &group_values,
                &cube_shape,
                cell_nelem,
                elem_size,
                big_endian,
            )?;
            let (tsm_data, _, _) = assemble_cube_tiles(
                std::slice::from_ref(&cube_bytes),
                std::slice::from_ref(&col_data_type),
                &col_offsets,
                bucket_size,
                &cube_shape,
                &tile_shape,
            )?;
            let mut file = OpenOptions::new()
                .write(true)
                .truncate(true)
                .open(&temp_tsm_path)?;
            file.write_all(&tsm_data)?;
            file.flush()?;
            staged.register_tsm_temp(file_seq_nr, temp_tsm_path);
            if let Some(profiler) = profiler.as_mut() {
                profiler.mark_with_detail(
                    "write_cube_file",
                    Some(format!(
                        "cube={} shape={} rows={} tile_shape={} bytes={}",
                        cube_idx,
                        format_shape(&cube_shape),
                        n_in_cube,
                        format_shape(&tile_shape),
                        tsm_data.len()
                    )),
                );
            }
            tsm_data.len()
        };

        index.add_cube(cube_shape, tile_shape, file_len, group_rows)?;
    }
    index.publish(staged, user_tile_shape, elem_size, profiler)
}

/// Each entry covers all rows from the previous endpoint through this one.
/// Casacore represents a gap before a defined cell with an interval in cube 0.
/// Rows after the final endpoint are implicitly undefined.
pub(super) fn shape_row_intervals(
    locations: &mut [(u32, u32, u32)],
) -> (Vec<u32>, Vec<u32>, Vec<u32>) {
    locations.sort_unstable_by_key(|&(row, _, _)| row);
    let mut rows = Vec::new();
    let mut cubes = Vec::new();
    let mut positions = Vec::<u32>::new();
    let mut next_row = 0u64;
    for &(row, cube, position) in locations.iter() {
        if u64::from(row) > next_row {
            rows.push(row - 1);
            cubes.push(0);
            positions.push(0);
        }
        if u64::from(row) == next_row
            && cubes.last() == Some(&cube)
            && positions
                .last()
                .is_some_and(|&last| last.checked_add(1) == Some(position))
        {
            *rows.last_mut().expect("interval row endpoint") = row;
            *positions.last_mut().expect("interval cube endpoint") = position;
        } else {
            rows.push(row);
            cubes.push(cube);
            positions.push(position);
        }
        next_row = u64::from(row) + 1;
    }
    (rows, cubes, positions)
}

/// Compute the shared byte-aware default tile for a tiled column.
pub(super) fn default_tile_shape_for(
    cell_shape: &[usize],
    nrow: usize,
    bytes_per_cell_element: usize,
) -> Result<Vec<usize>, StorageError> {
    TileLayoutPlanner::repository_default()
        .plan_column(cell_shape, nrow, bytes_per_cell_element)
        .map(|plan| plan.tile_shape().to_vec())
        .map_err(|error| StorageError::FormatMismatch(error.to_string()))
}

pub(super) fn planned_tile_shape(
    cell_shape: &[usize],
    row_count: Option<usize>,
    element_bytes: usize,
    explicit: Option<&[usize]>,
) -> Result<Vec<usize>, StorageError> {
    let axis_order: Vec<usize> = (0..cell_shape.len()).collect();
    TileLayoutPlanner::repository_default()
        .plan(cell_shape, row_count, element_bytes, &axis_order, explicit)
        .map(|plan| plan.tile_shape().to_vec())
        .map_err(|error| StorageError::FormatMismatch(error.to_string()))
}

/// Save with `TiledColumnStMan` (single hypercube, all rows same shape).
pub(super) fn save_tiled_column_stman(
    table_path: &Path,
    dm_seq_nr: u32,
    col_descs: &[ColumnDescContents],
    rows: &[RecordValue],
    big_endian: bool,
    user_tile_shape: Option<&[usize]>,
    hypercolumn: Hypercolumn<'_>,
) -> Result<(), StorageError> {
    let mut profiler = StorageProfiler::start(format!(
        "tiled::column dm_seq={} cols={} rows={}",
        dm_seq_nr,
        col_descs.len(),
        rows.len()
    ));
    let nrrow = rows.len();
    let (col_data_types, bytes_per_cell_element) = resolve_tiled_column_types(col_descs)?;
    let tile_order = writer_tile_order(
        hypercolumn.name,
        col_descs,
        &col_data_types,
        hypercolumn.private_keywords,
    )?;
    if let Some(ts) = user_tile_shape {
        let _ = validate_default_tile_shape_i32(ts)?;
    }
    // With no rows the cube's row axis is empty and it has no tiles, as
    // `TiledColumnStMan::create64` makes it (#764 review).
    if col_descs.is_empty() {
        let header = TiledStManHeader {
            big_endian,
            seq_nr: dm_seq_nr,
            nrrow: 0,
            col_data_types,
            hypercolumn_name: hypercolumn.name.to_string(),
            max_cache_size: 0,
            nrdim: 0,
            files: vec![],
            cubes: vec![],
        };
        let variant = TiledVariant::Column {
            default_tile_shape: vec![],
        };
        let header_bytes = serialize_tiled_header(&variant, &header)?;
        return StagedManagerFiles::new(table_path, dm_seq_nr).publish(&header_bytes);
    }

    let cell_shape = checked_shape_i32_to_usize(&col_descs[0].shape, &col_descs[0].col_name)?;
    for col_desc in &col_descs[1..] {
        let other_shape = checked_shape_i32_to_usize(&col_desc.shape, &col_desc.col_name)?;
        if other_shape != cell_shape {
            return Err(StorageError::FormatMismatch(format!(
                "TiledColumnStMan column '{}' has fixed shape {:?}, expected {:?} to match '{}'",
                col_desc.col_name, other_shape, cell_shape, col_descs[0].col_name
            )));
        }
    }
    let mut cube_shape = cell_shape.clone();
    cube_shape.push(nrrow);

    let tile_shape = planned_tile_shape(
        &cell_shape,
        Some(nrrow),
        bytes_per_cell_element,
        user_tile_shape,
    )?;
    let default_ts_i32 = validate_default_tile_shape_i32(&tile_shape)?;
    if let Some(profiler) = profiler.as_mut() {
        profiler.mark_with_detail(
            "layout",
            Some(format!(
                "cube_shape={} tile_shape={}",
                format_shape(&cube_shape),
                format_shape(&tile_shape)
            )),
        );
    }

    let (bucket_size, col_offsets) = bound_tile_layout(&col_data_types, &tile_order, &tile_shape)?;
    let mut col_cube_data: Vec<Vec<u8>> = Vec::with_capacity(col_descs.len());
    for (col_idx, col_desc) in col_descs.iter().enumerate() {
        let dt = col_data_types[col_idx];
        let elem_size = tile_element_size(dt);
        let cube_bytes = encode_validated_cube_column(
            rows.iter()
                .enumerate()
                .map(|(row_idx, row)| (row_idx, row.get(&col_desc.col_name))),
            dt,
            &cell_shape,
            &cube_shape,
            elem_size,
            big_endian,
            &col_desc.col_name,
        )?;
        col_cube_data.push(cube_bytes);
    }
    publish_tiled_column_cube(
        table_path,
        dm_seq_nr,
        hypercolumn.name,
        big_endian,
        nrrow,
        col_data_types,
        &col_cube_data,
        &col_offsets,
        bucket_size,
        cube_shape,
        tile_shape,
        default_ts_i32,
        profiler,
    )
}

/// Validate all present cells in one row of a multi-column `TiledShapeStMan`
/// or `TiledCellStMan`, returning the row's shared cell shape or `None` when
/// every bound column in the row is undefined.
#[allow(clippy::too_many_arguments)]
fn resolve_row_cell_shape<'a>(
    manager_name: &str,
    col_descs: &[ColumnDescContents],
    col_data_types: &[CasacoreDataType],
    row_idx: usize,
    row: &'a RecordValue,
    row_count_for_0d: Option<usize>,
    bytes_per_cell_element: usize,
    user_tile_shape: Option<&[usize]>,
) -> Result<Option<&'a [usize]>, StorageError> {
    let mut row_shape: Option<(&str, &'a [usize])> = None;
    for (col_idx, col_desc) in col_descs.iter().enumerate() {
        let Some(value) = row.get(&col_desc.col_name) else {
            continue;
        };
        let av = validate_cell_array(
            value,
            col_data_types[col_idx],
            None,
            &col_desc.col_name,
            row_idx,
        )?;
        let shape = av.shape();
        if shape.is_empty() {
            planned_tile_shape(
                &[],
                row_count_for_0d,
                bytes_per_cell_element,
                user_tile_shape,
            )?;
        }
        if let Some((first_name, expected)) = row_shape {
            if shape != expected {
                return Err(StorageError::FormatMismatch(format!(
                    "{manager_name} column '{}' row {row_idx} has shape {shape:?}, expected {expected:?} to match '{first_name}'",
                    col_desc.col_name,
                )));
            }
        } else {
            row_shape = Some((&col_desc.col_name, shape));
        }
    }
    Ok(row_shape.map(|(_, shape)| shape))
}

/// Save with `TiledShapeStMan` (one hypercube per unique array shape).
pub(super) fn save_tiled_shape_stman(
    table_path: &Path,
    dm_seq_nr: u32,
    col_descs: &[ColumnDescContents],
    rows: &[RecordValue],
    big_endian: bool,
    user_tile_shape: Option<&[usize]>,
    hypercolumn: Hypercolumn<'_>,
) -> Result<(), StorageError> {
    let mut profiler = StorageProfiler::start(format!(
        "tiled::shape dm_seq={} cols={} rows={}",
        dm_seq_nr,
        col_descs.len(),
        rows.len()
    ));
    let nrrow = rows.len();
    let (col_data_types, bytes_per_cell_element) = resolve_tiled_column_types(col_descs)?;
    let tile_order = writer_tile_order(
        hypercolumn.name,
        col_descs,
        &col_data_types,
        hypercolumn.private_keywords,
    )?;
    if let Some(ts) = user_tile_shape {
        let _ = validate_default_tile_shape_i32(ts)?;
    }

    // A single-column Complex32 manager can stream tile-at-a-time via the
    // single-column writer, which matches our undefined-row handling.
    if let [column] = col_descs
        && col_data_types == [CasacoreDataType::TpComplex]
        && tile_order == [0]
    {
        let values: Vec<_> = rows.iter().map(|row| row.get(&column.col_name)).collect();
        return save_single_column_tiled_shape_stman(
            table_path,
            dm_seq_nr,
            column,
            &values,
            big_endian,
            user_tile_shape,
            hypercolumn.name,
        );
    }

    let mut index = ShapeIndex::new(
        dm_seq_nr,
        hypercolumn.name,
        big_endian,
        nrrow,
        col_descs.first(),
        col_data_types,
    )?;
    if col_descs.is_empty() {
        return index.publish(
            StagedManagerFiles::new(table_path, dm_seq_nr),
            user_tile_shape,
            bytes_per_cell_element,
            profiler,
        );
    }

    // Validate every row's types and cross-column shapes before staging any cube.
    let mut defined_rows: Vec<(usize, &[usize])> = Vec::with_capacity(rows.len());
    for (row_idx, row) in rows.iter().enumerate() {
        if let Some(shape) = resolve_row_cell_shape(
            "TiledShapeStMan",
            col_descs,
            &index.header.col_data_types,
            row_idx,
            row,
            Some(1),
            bytes_per_cell_element,
            user_tile_shape,
        )? {
            defined_rows.push((row_idx, shape));
        }
    }
    let shape_groups = group_shapes(defined_rows.into_iter());
    if let Some(profiler) = profiler.as_mut() {
        profiler.mark_with_detail(
            "group_shapes",
            Some(format!("shape_groups={}", shape_groups.len())),
        );
    }

    let mut staged = StagedManagerFiles::new(table_path, dm_seq_nr);
    for (group_idx, (cell_shape, group_rows)) in shape_groups.iter().enumerate() {
        let cube_idx = group_idx + 1; // cube 0 is dummy
        let col_data_types = &index.header.col_data_types;
        let n_in_cube = group_rows.len();

        let mut cube_shape = cell_shape.clone();
        cube_shape.push(n_in_cube);

        let tile_shape = planned_tile_shape(
            cell_shape,
            Some(n_in_cube),
            bytes_per_cell_element,
            user_tile_shape,
        )?;
        let file_seq_nr = index.next_file_seq_nr()?;
        let (bucket_size, col_offsets) =
            bound_tile_layout(col_data_types, &tile_order, &tile_shape)?;

        let mut col_cube_data: Vec<Vec<u8>> = Vec::with_capacity(col_descs.len());
        for (col_idx, col_desc) in col_descs.iter().enumerate() {
            let dt = col_data_types[col_idx];
            let elem_size = tile_element_size(dt);
            let cube_bytes = encode_validated_cube_column(
                group_rows
                    .iter()
                    .map(|&row_idx| (row_idx, rows[row_idx].get(&col_desc.col_name))),
                dt,
                cell_shape,
                &cube_shape,
                elem_size,
                big_endian,
                &col_desc.col_name,
            )?;
            col_cube_data.push(cube_bytes);
        }

        let (tsm_data, _, _) = assemble_cube_tiles(
            &col_cube_data,
            col_data_types,
            &col_offsets,
            bucket_size,
            &cube_shape,
            &tile_shape,
        )?;
        staged.stage_tsm_bytes(file_seq_nr, &tsm_data)?;
        if let Some(profiler) = profiler.as_mut() {
            profiler.mark_with_detail(
                "write_cube",
                Some(format!(
                    "cube={} shape={} rows={} tile_shape={} bytes={}",
                    cube_idx,
                    format_shape(&cube_shape),
                    n_in_cube,
                    format_shape(&tile_shape),
                    tsm_data.len()
                )),
            );
        }

        index.add_cube(cube_shape, tile_shape, tsm_data.len(), group_rows)?;
    }
    index.publish(staged, user_tile_shape, bytes_per_cell_element, profiler)
}

/// Save with `TiledCellStMan` (one hypercube per row).
pub(super) fn save_tiled_cell_stman(
    table_path: &Path,
    dm_seq_nr: u32,
    col_descs: &[ColumnDescContents],
    rows: &[RecordValue],
    big_endian: bool,
    user_tile_shape: Option<&[usize]>,
    hypercolumn: Hypercolumn<'_>,
) -> Result<(), StorageError> {
    for col_desc in col_descs {
        if col_desc.nrdim <= 0 {
            return Err(StorageError::FormatMismatch(format!(
                "TiledCellStMan: unknown dimensionality for column {}",
                col_desc.col_name
            )));
        }
    }
    let nrrow = rows.len();
    let (col_data_types, bytes_per_cell_element) = resolve_tiled_column_types(col_descs)?;
    let tile_order = writer_tile_order(
        hypercolumn.name,
        col_descs,
        &col_data_types,
        hypercolumn.private_keywords,
    )?;
    let default_ts_i32 = user_tile_shape
        .map(validate_default_tile_shape_i32)
        .transpose()?
        .unwrap_or_default();
    let nrrow_u64 = u64::try_from(nrrow)
        .map_err(|_| StorageError::FormatMismatch("TiledCellStMan row count exceeds u64".into()))?;
    if col_descs.is_empty() {
        let header = TiledStManHeader {
            big_endian,
            seq_nr: dm_seq_nr,
            nrrow: nrrow_u64,
            col_data_types,
            hypercolumn_name: hypercolumn.name.to_string(),
            max_cache_size: 0,
            nrdim: 0,
            files: vec![],
            cubes: vec![],
        };
        let variant = TiledVariant::Cell {
            default_tile_shape: vec![],
        };
        let header_bytes = serialize_tiled_header(&variant, &header)?;
        return StagedManagerFiles::new(table_path, dm_seq_nr).publish(&header_bytes);
    }

    let nrdim = col_descs[0].nrdim as u32;
    for col_desc in &col_descs[1..] {
        if col_desc.nrdim != col_descs[0].nrdim {
            return Err(StorageError::FormatMismatch(format!(
                "TiledCellStMan column '{}' has dimensionality {}, expected {} to match '{}'",
                col_desc.col_name, col_desc.nrdim, col_descs[0].nrdim, col_descs[0].col_name
            )));
        }
    }

    let mut cubes = Vec::with_capacity(nrrow);
    let mut all_files: Vec<Option<TsmFileInfo>> = vec![Some(TsmFileInfo {
        seq_nr: 0,
        length: 0,
    })];
    let mut tsm_data = Vec::new(); // All non-extensible cubes share file 0.

    for (row_idx, row) in rows.iter().enumerate() {
        let Some(cell_shape_slice) = resolve_row_cell_shape(
            "TiledCellStMan",
            col_descs,
            &col_data_types,
            row_idx,
            row,
            None,
            bytes_per_cell_element,
            user_tile_shape,
        )?
        else {
            cubes.push(TsmCubeInfo {
                values: RecordValue::default(),
                extensible: false,
                cube_shape: vec![],
                tile_shape: vec![],
                file_seq_nr: 0,
                file_offset: 0,
            });
            continue;
        };
        if cell_shape_slice.len() != nrdim as usize {
            return Err(StorageError::FormatMismatch(format!(
                "TiledCellStMan row {row_idx} cell shape {cell_shape_slice:?} has rank {}, expected {nrdim}",
                cell_shape_slice.len()
            )));
        }

        let cube_shape = cell_shape_slice.to_vec();
        let tile_shape =
            planned_tile_shape(&cube_shape, None, bytes_per_cell_element, user_tile_shape)?;
        let (bucket_size, col_offsets) =
            bound_tile_layout(&col_data_types, &tile_order, &tile_shape)?;
        let mut encoded_cols = Vec::with_capacity(col_descs.len());
        for (col_idx, col_desc) in col_descs.iter().enumerate() {
            let dt = col_data_types[col_idx];
            let elem_size = tile_element_size(dt);
            let cube_bytes = encode_validated_cube_column(
                std::iter::once((row_idx, row.get(&col_desc.col_name))),
                dt,
                &cube_shape,
                &cube_shape,
                elem_size,
                big_endian,
                &col_desc.col_name,
            )?;
            encoded_cols.push(cube_bytes);
        }

        let file_offset = i64::try_from(tsm_data.len()).map_err(|_| {
            StorageError::FormatMismatch("TiledCellStMan file offset exceeds i64::MAX".into())
        })?;
        let (tile_data, _, _) = assemble_cube_tiles(
            &encoded_cols,
            &col_data_types,
            &col_offsets,
            bucket_size,
            &cube_shape,
            &tile_shape,
        )?;
        tsm_data.try_reserve(tile_data.len()).map_err(|_| {
            StorageError::FormatMismatch(format!(
                "cannot grow TiledCellStMan payload by {} bytes",
                tile_data.len()
            ))
        })?;
        tsm_data.extend_from_slice(&tile_data);

        cubes.push(TsmCubeInfo {
            values: RecordValue::default(),
            extensible: false,
            cube_shape,
            tile_shape,
            file_seq_nr: 0,
            file_offset,
        });
    }

    let file_len = i64::try_from(tsm_data.len()).map_err(|_| {
        StorageError::FormatMismatch("TiledCellStMan payload length exceeds i64::MAX".into())
    })?;
    if let Some(ref mut f) = all_files[0] {
        f.length = file_len;
    }

    let header = TiledStManHeader {
        big_endian,
        seq_nr: dm_seq_nr,
        nrrow: nrrow_u64,
        col_data_types,
        hypercolumn_name: hypercolumn.name.to_string(),
        max_cache_size: 0,
        nrdim,
        files: all_files,
        cubes,
    };
    let variant = TiledVariant::Cell {
        default_tile_shape: default_ts_i32,
    };
    let header_bytes = serialize_tiled_header(&variant, &header)?;

    let mut staged = StagedManagerFiles::new(table_path, dm_seq_nr);
    staged.stage_tsm_bytes(0, &tsm_data)?;
    staged.publish(&header_bytes)
}
