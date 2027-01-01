// SPDX-License-Identifier: LGPL-3.0-or-later

use std::collections::{BTreeMap, HashMap, HashSet};

use super::*;

pub(super) type SparseArrayRowValues<'a> = Vec<(usize, Option<&'a ArrayValue>)>;

#[derive(Clone, Copy, Debug)]
pub(super) struct SparseTiledCubeRowPatch {
    pub(super) global_row_idx: usize,
    pub(super) pos_in_cube: usize,
}

#[derive(Clone, Copy, Debug)]
struct SparsePatchPolicy {
    fallback_on_shape_mismatch: bool,
    fallback_on_undefine: bool,
}

pub(crate) fn save_tiled_columns_sparse_rows_in_place(
    table_path: &Path,
    dm_seq_nr: u32,
    dm_type_name: &str,
    col_descs: &[ColumnDescContents],
    table_desc: &TableDescContents,
    sparse_columns: &[Option<SparseArrayRowValues<'_>>],
    changed_rows: &[usize],
) -> Result<bool, StorageError> {
    if changed_rows.is_empty() {
        return Ok(true);
    }
    if col_descs.len() != sparse_columns.len() {
        return Ok(false);
    }
    match dm_type_name {
        "TiledColumnStMan" => save_tiled_column_group_rows_sparse_in_place(
            table_path,
            dm_seq_nr,
            col_descs,
            table_desc,
            sparse_columns,
            changed_rows,
        ),
        "TiledCellStMan" => save_tiled_cell_group_rows_sparse_in_place(
            table_path,
            dm_seq_nr,
            col_descs,
            table_desc,
            sparse_columns,
            changed_rows,
        ),
        "TiledDataStMan" => save_tiled_data_group_rows_sparse_in_place(
            table_path,
            dm_seq_nr,
            col_descs,
            table_desc,
            sparse_columns,
            changed_rows,
        ),
        "TiledShapeStMan" => save_tiled_shape_group_rows_sparse_in_place(
            table_path,
            dm_seq_nr,
            col_descs,
            table_desc,
            sparse_columns,
            changed_rows,
        ),
        _ => Ok(false),
    }
}

pub(super) fn cube_with_single_row_axis(cube: &TsmCubeInfo) -> TsmCubeInfo {
    let mut cube_with_row_axis = cube.clone();
    cube_with_row_axis.cube_shape.push(1);
    cube_with_row_axis.tile_shape.push(1);
    cube_with_row_axis
}

fn checked_rows_reached(changed_rows: &[usize]) -> Result<usize, StorageError> {
    changed_rows.iter().copied().max().map_or(Ok(0), |row| {
        row.checked_add(1).ok_or_else(|| {
            StorageError::FormatMismatch("tiled sparse save row index usize::MAX overflows".into())
        })
    })
}

/// Collect the set of rows for which at least one sparse column carries `Some(_)`.
/// Order-independent so unsorted `changed_rows` never miss defined cells.
fn defined_sparse_rows(sparse_columns: &[Option<SparseArrayRowValues<'_>>]) -> HashSet<usize> {
    let mut rows = HashSet::new();
    for entries in sparse_columns.iter().flatten() {
        for &(row_idx, value) in entries {
            if value.is_some() {
                rows.insert(row_idx);
            }
        }
    }
    rows
}

fn cube_is_backed(cube: &TsmCubeInfo) -> bool {
    cube.file_seq_nr >= 0 && !cube.cube_shape.is_empty() && !cube.cube_shape.contains(&0)
}

fn save_tiled_column_group_rows_sparse_in_place(
    table_path: &Path,
    dm_seq_nr: u32,
    col_descs: &[ColumnDescContents],
    table_desc: &TableDescContents,
    sparse_columns: &[Option<SparseArrayRowValues<'_>>],
    changed_rows: &[usize],
) -> Result<bool, StorageError> {
    let header_path = table_path.join(format!("table.f{dm_seq_nr}"));
    let (variant, header) = read_tiled_header(&header_path)?;
    if !matches!(variant, TiledVariant::Column { .. })
        || header.col_data_types.len() != col_descs.len()
    {
        return Ok(false);
    }
    let Some(cube) = header.cubes.first() else {
        return Ok(false);
    };
    if !cube_is_backed(cube) {
        return Ok(false);
    }
    let row_count = cube.cube_shape[cube.cube_shape.len() - 1];
    if changed_rows.iter().any(|&row_idx| row_idx >= row_count) {
        return Ok(false);
    }
    let row_patches: Vec<_> = changed_rows
        .iter()
        .copied()
        .map(|row_idx| SparseTiledCubeRowPatch {
            global_row_idx: row_idx,
            pos_in_cube: row_idx,
        })
        .collect();
    let bound: Vec<&ColumnDescContents> = col_descs.iter().collect();
    let tiles = tile_columns(
        &variant,
        Cow::Borrowed(&header),
        &bound,
        table_desc,
        checked_rows_reached(changed_rows)?,
    )?;
    let policy = SparsePatchPolicy {
        fallback_on_shape_mismatch: true,
        fallback_on_undefine: false,
    };
    plan_and_apply_cube_patches(
        table_path,
        dm_seq_nr,
        col_descs,
        sparse_columns,
        header.big_endian,
        &tiles.header.col_data_types,
        &tiles.roles,
        vec![(Cow::Borrowed(cube), row_patches)],
        policy,
    )
}

fn save_tiled_cell_group_rows_sparse_in_place(
    table_path: &Path,
    dm_seq_nr: u32,
    col_descs: &[ColumnDescContents],
    table_desc: &TableDescContents,
    sparse_columns: &[Option<SparseArrayRowValues<'_>>],
    changed_rows: &[usize],
) -> Result<bool, StorageError> {
    let header_path = table_path.join(format!("table.f{dm_seq_nr}"));
    let (variant, header) = read_tiled_header(&header_path)?;
    if !matches!(variant, TiledVariant::Cell { .. })
        || header.col_data_types.len() != col_descs.len()
    {
        return Ok(false);
    }
    let defined = defined_sparse_rows(sparse_columns);
    let bound: Vec<&ColumnDescContents> = col_descs.iter().collect();
    let tiles = tile_columns(
        &variant,
        Cow::Borrowed(&header),
        &bound,
        table_desc,
        checked_rows_reached(changed_rows)?,
    )?;

    let mut cube_work = Vec::new();
    let mut seen_rows = HashSet::new();
    for &row_idx in changed_rows {
        if !seen_rows.insert(row_idx) {
            continue;
        }
        let Some(cube) = header.cubes.get(row_idx) else {
            if defined.contains(&row_idx) {
                return Ok(false);
            }
            continue;
        };
        if !cube_is_backed(cube) {
            if defined.contains(&row_idx) {
                return Ok(false);
            }
            continue;
        }
        cube_work.push((
            Cow::Owned(cube_with_single_row_axis(cube)),
            vec![SparseTiledCubeRowPatch {
                global_row_idx: row_idx,
                pos_in_cube: 0,
            }],
        ));
    }
    if cube_work.is_empty() {
        return Ok(true);
    }
    let policy = SparsePatchPolicy {
        fallback_on_shape_mismatch: true,
        fallback_on_undefine: true,
    };
    plan_and_apply_cube_patches(
        table_path,
        dm_seq_nr,
        col_descs,
        sparse_columns,
        header.big_endian,
        &tiles.header.col_data_types,
        &tiles.roles,
        cube_work,
        policy,
    )
}

fn save_tiled_data_group_rows_sparse_in_place(
    table_path: &Path,
    dm_seq_nr: u32,
    col_descs: &[ColumnDescContents],
    table_desc: &TableDescContents,
    sparse_columns: &[Option<SparseArrayRowValues<'_>>],
    changed_rows: &[usize],
) -> Result<bool, StorageError> {
    let header_path = table_path.join(format!("table.f{dm_seq_nr}"));
    let (variant, header) = read_tiled_header(&header_path)?;
    if header.col_data_types.len() != col_descs.len() {
        return Ok(false);
    }
    let bound: Vec<&ColumnDescContents> = col_descs.iter().collect();
    let tiles = tile_columns(
        &variant,
        Cow::Borrowed(&header),
        &bound,
        table_desc,
        checked_rows_reached(changed_rows)?,
    )?;
    let TiledVariant::Data {
        row_map,
        cube_map,
        pos_map,
        ..
    } = variant
    else {
        return Ok(false);
    };
    if row_map.len() != cube_map.len() || row_map.len() != pos_map.len() {
        return Err(StorageError::FormatMismatch(
            "invalid TiledDataStMan row-map lengths".to_string(),
        ));
    }
    if row_map.is_empty() {
        return Ok(false);
    }
    let defined = defined_sparse_rows(sparse_columns);
    let mut patches_by_cube: BTreeMap<usize, Vec<SparseTiledCubeRowPatch>> = BTreeMap::new();
    for &row_idx in changed_rows {
        let row_u64 = u64::try_from(row_idx).map_err(|_| {
            StorageError::FormatMismatch(format!("row index {row_idx} overflows u64"))
        })?;
        let chunk = match row_map.binary_search(&row_u64) {
            Ok(i) => i,
            Err(0) => {
                if defined.contains(&row_idx) {
                    return Err(StorageError::FormatMismatch(format!(
                        "TiledDataStMan row {row_idx} precedes first row-map entry"
                    )));
                }
                continue;
            }
            Err(i) => i - 1,
        };
        let cube_idx = cube_map[chunk] as usize;
        let Some(cube) = header.cubes.get(cube_idx) else {
            if defined.contains(&row_idx) {
                return Err(StorageError::FormatMismatch(format!(
                    "TiledDataStMan row {row_idx} references missing cube {cube_idx}"
                )));
            }
            continue;
        };
        if !cube_is_backed(cube) {
            if defined.contains(&row_idx) {
                return Err(StorageError::FormatMismatch(format!(
                    "TiledDataStMan row {row_idx} references unbacked cube {cube_idx}"
                )));
            }
            continue;
        }
        let chunk_start = usize::try_from(row_map[chunk]).map_err(|_| {
            StorageError::FormatMismatch("TiledDataStMan chunk start overflows usize".to_string())
        })?;
        let pos_in_cube = (pos_map[chunk] as usize)
            .checked_add(row_idx - chunk_start)
            .ok_or_else(|| {
                StorageError::FormatMismatch("TiledDataStMan row position overflows usize".into())
            })?;
        patches_by_cube
            .entry(cube_idx)
            .or_default()
            .push(SparseTiledCubeRowPatch {
                global_row_idx: row_idx,
                pos_in_cube,
            });
    }
    if patches_by_cube.is_empty() {
        return Ok(true);
    }

    let cube_work = patches_by_cube
        .into_iter()
        .map(|(cube_idx, patches)| (Cow::Borrowed(&header.cubes[cube_idx]), patches))
        .collect();
    let policy = SparsePatchPolicy {
        fallback_on_shape_mismatch: false,
        fallback_on_undefine: false,
    };
    plan_and_apply_cube_patches(
        table_path,
        dm_seq_nr,
        col_descs,
        sparse_columns,
        header.big_endian,
        &tiles.header.col_data_types,
        &tiles.roles,
        cube_work,
        policy,
    )
}

type CubePatchWork<'h> = Vec<(Cow<'h, TsmCubeInfo>, Vec<SparseTiledCubeRowPatch>)>;

fn collect_shape_sparse_cube_work<'h>(
    header: &'h TiledStManHeader,
    nr_used_row_map: u32,
    row_map: &[u32],
    cube_map: &[u32],
    pos_map: &[u32],
    defined: &HashSet<usize>,
    changed_rows: &[usize],
) -> Result<Option<CubePatchWork<'h>>, StorageError> {
    let n_intervals = nr_used_row_map as usize;
    if n_intervals > row_map.len() || n_intervals > cube_map.len() || n_intervals > pos_map.len() {
        return Err(StorageError::FormatMismatch(
            "invalid TiledShapeStMan row-map lengths".to_string(),
        ));
    }
    if n_intervals == 0 {
        return Ok(None);
    }

    let mut patches_by_cube: BTreeMap<usize, Vec<SparseTiledCubeRowPatch>> = BTreeMap::new();
    for &row_idx in changed_rows {
        let interval = match u32::try_from(row_idx) {
            Ok(row_u32) => row_map[..n_intervals].partition_point(|&rm| rm < row_u32),
            Err(_) => n_intervals,
        };
        let cube_idx = if interval < n_intervals {
            cube_map[interval] as usize
        } else {
            0
        };
        let Some(cube) = (cube_idx > 0).then(|| header.cubes.get(cube_idx)).flatten() else {
            if defined.contains(&row_idx) {
                return Ok(None);
            }
            continue;
        };
        if !cube_is_backed(cube) {
            if defined.contains(&row_idx) {
                return Ok(None);
            }
            continue;
        }
        let diff = row_map[interval] as usize - row_idx;
        let Some(pos_in_cube) = (pos_map[interval] as usize).checked_sub(diff) else {
            return Err(StorageError::FormatMismatch(format!(
                "invalid TiledShapeStMan row map for row {row_idx}: interval {interval} has pos {} < diff {diff}",
                pos_map[interval]
            )));
        };
        patches_by_cube
            .entry(cube_idx)
            .or_default()
            .push(SparseTiledCubeRowPatch {
                global_row_idx: row_idx,
                pos_in_cube,
            });
    }
    Ok(Some(
        patches_by_cube
            .into_iter()
            .map(|(cube_idx, patches)| (Cow::Borrowed(&header.cubes[cube_idx]), patches))
            .collect(),
    ))
}

fn save_tiled_shape_group_rows_sparse_in_place(
    table_path: &Path,
    dm_seq_nr: u32,
    col_descs: &[ColumnDescContents],
    table_desc: &TableDescContents,
    sparse_columns: &[Option<SparseArrayRowValues<'_>>],
    changed_rows: &[usize],
) -> Result<bool, StorageError> {
    let header_path = table_path.join(format!("table.f{dm_seq_nr}"));
    let (variant, header) = read_tiled_header(&header_path)?;
    if header.col_data_types.len() != col_descs.len() {
        return Ok(false);
    }
    let bound: Vec<&ColumnDescContents> = col_descs.iter().collect();
    let tiles = tile_columns(
        &variant,
        Cow::Borrowed(&header),
        &bound,
        table_desc,
        checked_rows_reached(changed_rows)?,
    )?;
    let TiledVariant::Shape {
        nr_used_row_map,
        ref row_map,
        ref cube_map,
        ref pos_map,
        ..
    } = variant
    else {
        return Ok(false);
    };
    let defined = defined_sparse_rows(sparse_columns);
    let Some(cube_work) = collect_shape_sparse_cube_work(
        &header,
        nr_used_row_map,
        row_map,
        cube_map,
        pos_map,
        &defined,
        changed_rows,
    )?
    else {
        return Ok(false);
    };
    if cube_work.is_empty() {
        return Ok(true);
    }
    let policy = SparsePatchPolicy {
        fallback_on_shape_mismatch: true,
        fallback_on_undefine: true,
    };
    plan_and_apply_cube_patches(
        table_path,
        dm_seq_nr,
        col_descs,
        sparse_columns,
        header.big_endian,
        &tiles.header.col_data_types,
        &tiles.roles,
        cube_work,
        policy,
    )
}

pub(crate) fn save_tiled_single_column_rows_in_place(
    table_path: &Path,
    dm_seq_nr: u32,
    col_desc: &ColumnDescContents,
    values: &[Option<&Value>],
    changed_rows: &[usize],
    options: SingleColumnTiledSaveOptions<'_>,
) -> Result<bool, StorageError> {
    if changed_rows.is_empty() {
        return Ok(true);
    }
    if !matches!(options.dm_type_name, "TiledColumnStMan" | "TiledShapeStMan") {
        return Ok(false);
    }
    if changed_rows.iter().any(|&row_idx| row_idx >= values.len()) {
        return Ok(false);
    }

    let mut sparse_values: SparseArrayRowValues<'_> = Vec::with_capacity(changed_rows.len());
    for &row_idx in changed_rows {
        let cell = match values[row_idx] {
            Some(Value::Array(array)) => Some(array),
            Some(_) => {
                return Err(StorageError::FormatMismatch(
                    "expected array value for tiled column".to_string(),
                ));
            }
            None => None,
        };
        sparse_values.push((row_idx, cell));
    }
    let sparse_columns = [Some(sparse_values)];
    let col_descs = std::slice::from_ref(col_desc);
    let roles = [TiledColumnRole::Data(0)];

    let header_path = table_path.join(format!("table.f{dm_seq_nr}"));
    let (variant, header) = read_tiled_header(&header_path)?;
    if header.col_data_types.len() != 1 {
        return Ok(false);
    }
    match (options.dm_type_name, &variant) {
        ("TiledColumnStMan", TiledVariant::Column { .. }) => {
            let Some(cube) = header.cubes.first() else {
                return Ok(false);
            };
            if !cube_is_backed(cube) {
                return Ok(false);
            }
            let row_count = cube.cube_shape[cube.cube_shape.len() - 1];
            if changed_rows.iter().any(|&row_idx| row_idx >= row_count) {
                return Ok(false);
            }
            let row_patches = changed_rows
                .iter()
                .copied()
                .map(|row_idx| SparseTiledCubeRowPatch {
                    global_row_idx: row_idx,
                    pos_in_cube: row_idx,
                })
                .collect();
            let policy = SparsePatchPolicy {
                fallback_on_shape_mismatch: true,
                fallback_on_undefine: false,
            };
            plan_and_apply_cube_patches(
                table_path,
                dm_seq_nr,
                col_descs,
                &sparse_columns,
                header.big_endian,
                &header.col_data_types,
                &roles,
                vec![(Cow::Borrowed(cube), row_patches)],
                policy,
            )
        }
        (
            "TiledShapeStMan",
            TiledVariant::Shape {
                nr_used_row_map,
                row_map,
                cube_map,
                pos_map,
                ..
            },
        ) => {
            let defined = defined_sparse_rows(&sparse_columns);
            let Some(cube_work) = collect_shape_sparse_cube_work(
                &header,
                *nr_used_row_map,
                row_map,
                cube_map,
                pos_map,
                &defined,
                changed_rows,
            )?
            else {
                return Ok(false);
            };
            if cube_work.is_empty() {
                return Ok(true);
            }
            let policy = SparsePatchPolicy {
                fallback_on_shape_mismatch: true,
                fallback_on_undefine: true,
            };
            plan_and_apply_cube_patches(
                table_path,
                dm_seq_nr,
                col_descs,
                &sparse_columns,
                header.big_endian,
                &header.col_data_types,
                &roles,
                cube_work,
                policy,
            )
        }
        _ => Ok(false),
    }
}

enum EncodeSparseOutcome<'a> {
    Encoded(Cow<'a, [u8]>),
    NeedsFallback,
}

/// Encode one sparse tiled array cell, enforcing shape parity, type parity,
/// non-0-D layout, and undefine fallback rules.
fn encode_sparse_tiled_cell<'a>(
    col_name: &str,
    value: Option<&'a ArrayValue>,
    cell_shape: &[usize],
    big_endian: bool,
    col_data_type: CasacoreDataType,
    expected_row_bytes: usize,
    policy: SparsePatchPolicy,
) -> Result<EncodeSparseOutcome<'a>, StorageError> {
    let Some(value) = value else {
        if policy.fallback_on_undefine {
            return Ok(EncodeSparseOutcome::NeedsFallback);
        }
        return Ok(EncodeSparseOutcome::Encoded(Cow::Owned(vec![
            0u8;
            expected_row_bytes
        ])));
    };
    let actual_shape = array_shape(value);
    if actual_shape.is_empty() {
        return Err(StorageError::FormatMismatch(
            "tile layout requires at least one logical cell axis".to_string(),
        ));
    }
    if actual_shape.as_slice() != cell_shape {
        if policy.fallback_on_shape_mismatch {
            return Ok(EncodeSparseOutcome::NeedsFallback);
        }
        return Err(StorageError::FormatMismatch(format!(
            "tiled sparse save column {col_name} expected cell shape {cell_shape:?} but got {actual_shape:?}"
        )));
    }
    let (encoded, dt) = sparse_write_bytes::encode_row(value, big_endian)?;
    if dt != col_data_type {
        return Err(StorageError::FormatMismatch(format!(
            "tiled sparse save column {col_name} expected {col_data_type:?} but encoded {dt:?}"
        )));
    }
    if encoded.len() != expected_row_bytes {
        return Err(StorageError::FormatMismatch(format!(
            "tiled sparse save column {col_name} expected {expected_row_bytes} row bytes but encoded {}",
            encoded.len()
        )));
    }
    Ok(EncodeSparseOutcome::Encoded(encoded))
}

struct SparseColumnPatch<'a> {
    col_data_type: CasacoreDataType,
    elem_size: usize,
    expected_row_bytes: usize,
    row_block_bytes: usize,
    tile_storage_len: usize,
    col_offset: usize,
    encoded_rows: HashMap<usize, Cow<'a, [u8]>>,
}

struct PreparedCubePatch<'a> {
    file_seq_nr: u32,
    file_offset: u64,
    cell_shape: Vec<usize>,
    tile_cell_shape: Vec<usize>,
    cube_rows: usize,
    row_tile_len: usize,
    nrpixels: usize,
    bucket_size: usize,
    tiles_per_dim: Vec<usize>,
    cell_tiles_per_dim: Vec<usize>,
    cell_tile_total: usize,
    col_data_types_len: usize,
    column_patches: Vec<SparseColumnPatch<'a>>,
    row_tile_groups: Vec<(usize, Vec<SparseTiledCubeRowPatch>)>,
}

enum CubePlanOutcome<'a> {
    Ready(Box<PreparedCubePatch<'a>>),
    Noop,
    NeedsFallback,
}

#[allow(clippy::too_many_arguments)]
fn plan_and_apply_cube_patches(
    table_path: &Path,
    dm_seq_nr: u32,
    col_descs: &[ColumnDescContents],
    sparse_columns: &[Option<SparseArrayRowValues<'_>>],
    big_endian: bool,
    col_data_types: &[CasacoreDataType],
    roles: &[TiledColumnRole],
    cube_work: CubePatchWork<'_>,
    policy: SparsePatchPolicy,
) -> Result<bool, StorageError> {
    // Pre-validate and encode all touched cubes before opening or mutating any
    // `.tsm` file so shape/type/bounds mismatches never leave partial writes.
    let mut plans = Vec::with_capacity(cube_work.len());
    for (cube, row_patches) in &cube_work {
        match prepare_cube_patch(
            col_descs,
            sparse_columns,
            big_endian,
            col_data_types,
            roles,
            cube.as_ref(),
            row_patches,
            policy,
        )? {
            CubePlanOutcome::Ready(plan) => plans.push(*plan),
            CubePlanOutcome::Noop => {}
            CubePlanOutcome::NeedsFallback => return Ok(false),
        }
    }
    if plans.is_empty() {
        return Ok(true);
    }
    for plan in plans {
        apply_prepared_cube_patch(table_path, dm_seq_nr, plan)?;
    }
    advance_table_cache_write_generation(table_path);
    invalidate_shared_tile_cache_for_manager(table_path, dm_seq_nr);
    Ok(true)
}

#[allow(clippy::too_many_arguments)]
fn prepare_cube_patch<'a>(
    col_descs: &[ColumnDescContents],
    sparse_columns: &[Option<SparseArrayRowValues<'a>>],
    big_endian: bool,
    col_data_types: &[CasacoreDataType],
    roles: &[TiledColumnRole],
    cube: &TsmCubeInfo,
    row_patches: &[SparseTiledCubeRowPatch],
    policy: SparsePatchPolicy,
) -> Result<CubePlanOutcome<'a>, StorageError> {
    let ndim = cube.cube_shape.len();
    if ndim == 0 || cube.cube_shape.contains(&0) {
        return Err(StorageError::FormatMismatch(format!(
            "tiled sparse save invalid cube shape {:?}",
            cube.cube_shape
        )));
    }
    if cube.tile_shape.len() != ndim || cube.tile_shape.contains(&0) {
        return Err(StorageError::FormatMismatch(format!(
            "tiled sparse save invalid tile shape {:?} for cube shape {:?}",
            cube.tile_shape, cube.cube_shape
        )));
    }
    let row_axis = ndim - 1;
    if row_axis == 0 {
        return Err(StorageError::FormatMismatch(
            "tiled sparse save requires array-valued cells".to_string(),
        ));
    }
    let file_seq_nr = u32::try_from(cube.file_seq_nr).map_err(|_| {
        StorageError::FormatMismatch(format!(
            "tiled sparse save negative TSM file index {}",
            cube.file_seq_nr
        ))
    })?;
    let file_offset = u64::try_from(cube.file_offset).map_err(|_| {
        StorageError::FormatMismatch(format!(
            "tiled sparse save negative TSM cube offset {}",
            cube.file_offset
        ))
    })?;

    let cell_shape = &cube.cube_shape[..row_axis];
    let tile_cell_shape = &cube.tile_shape[..row_axis];
    let cube_rows = cube.cube_shape[row_axis];
    let row_tile_len = cube.tile_shape[row_axis];

    for &patch in row_patches {
        if patch.pos_in_cube >= cube_rows {
            if policy.fallback_on_shape_mismatch {
                return Ok(CubePlanOutcome::NeedsFallback);
            }
            return Err(StorageError::FormatMismatch(format!(
                "tiled sparse save row {} maps to cube position {} >= cube rows {cube_rows}",
                patch.global_row_idx, patch.pos_in_cube
            )));
        }
    }

    let cell_nelem = checked_storage_product(cell_shape, "sparse cell elements")?;
    let row_block_pixels = checked_storage_product(tile_cell_shape, "sparse tile row elements")?;
    let nrpixels = checked_storage_product(&cube.tile_shape, "sparse tile elements")?;
    let (bucket_size, col_offsets) = checked_tile_layout(col_data_types, &cube.tile_shape)?;
    let tiles_per_dim: Vec<usize> = cube
        .cube_shape
        .iter()
        .zip(cube.tile_shape.iter())
        .map(|(&cube_len, &tile_len)| cube_len.div_ceil(tile_len))
        .collect();
    let total_tiles = checked_storage_product(&tiles_per_dim, "sparse cube tiles")?;
    let cell_tiles_per_dim = tiles_per_dim[..row_axis].to_vec();
    let cell_tile_total = checked_storage_product(&cell_tiles_per_dim, "sparse cell tiles")?;
    u64::try_from(total_tiles)
        .ok()
        .and_then(|tiles| tiles.checked_mul(u64::try_from(bucket_size).ok()?))
        .and_then(|span| file_offset.checked_add(span))
        .ok_or_else(|| {
            StorageError::FormatMismatch("tiled sparse save file offset overflow".into())
        })?;

    // Only this cube's rows: a heterogeneous TiledShapeStMan holds the other
    // rows, with other cell shapes, in other cubes.
    let cube_rows_set: HashSet<usize> = row_patches
        .iter()
        .map(|patch| patch.global_row_idx)
        .collect();
    let mut column_patches = Vec::new();
    for (col_idx, sparse_values) in sparse_columns.iter().enumerate() {
        let Some(sparse_values) = sparse_values else {
            continue;
        };
        let col_desc = col_descs.get(col_idx).ok_or_else(|| {
            StorageError::FormatMismatch(format!(
                "tiled sparse save column index {col_idx} out of bounds for {} columns",
                col_descs.len()
            ))
        })?;
        let tile = match roles.get(col_idx) {
            Some(&TiledColumnRole::Data(tile)) => tile,
            Some(&TiledColumnRole::Coord { .. } | &TiledColumnRole::Id) => {
                return Err(StorageError::FormatMismatch(format!(
                    "tiled sparse save cannot change id or coordinate column {}",
                    col_desc.col_name
                )));
            }
            None => {
                return Err(StorageError::FormatMismatch(format!(
                    "tiled sparse save missing column role for {}",
                    col_desc.col_name
                )));
            }
        };
        let col_data_type = *col_data_types.get(tile).ok_or_else(|| {
            StorageError::FormatMismatch(format!(
                "tiled sparse save tile column index {tile} out of bounds for {}",
                col_desc.col_name
            ))
        })?;
        let elem_size = tile_element_size(col_data_type);
        if elem_size == 0 {
            return Err(StorageError::FormatMismatch(format!(
                "tiled sparse save does not support non-primitive array column {}",
                col_desc.col_name
            )));
        }
        let expected_row_bytes = cell_nelem.checked_mul(elem_size).ok_or_else(|| {
            StorageError::FormatMismatch("tiled sparse save row byte size overflow".into())
        })?;
        let row_block_bytes = row_block_pixels.checked_mul(elem_size).ok_or_else(|| {
            StorageError::FormatMismatch("tiled sparse save tile-row byte size overflow".into())
        })?;
        let tile_storage_len = match col_data_type {
            CasacoreDataType::TpBool => nrpixels.div_ceil(8),
            _ => nrpixels.checked_mul(elem_size).ok_or_else(|| {
                StorageError::FormatMismatch("tiled sparse save tile byte size overflow".into())
            })?,
        };
        let mut encoded_rows = HashMap::with_capacity(cube_rows_set.len());
        for (row_idx, value) in sparse_values {
            if !cube_rows_set.contains(row_idx) {
                continue;
            }
            match encode_sparse_tiled_cell(
                &col_desc.col_name,
                *value,
                cell_shape,
                big_endian,
                col_data_type,
                expected_row_bytes,
                policy,
            )? {
                EncodeSparseOutcome::Encoded(encoded) => {
                    encoded_rows.insert(*row_idx, encoded);
                }
                EncodeSparseOutcome::NeedsFallback => return Ok(CubePlanOutcome::NeedsFallback),
            }
        }
        if encoded_rows.is_empty() {
            continue;
        }
        column_patches.push(SparseColumnPatch {
            col_data_type,
            elem_size,
            expected_row_bytes,
            row_block_bytes,
            tile_storage_len,
            col_offset: col_offsets[tile],
            encoded_rows,
        });
    }
    if column_patches.is_empty() {
        return Ok(CubePlanOutcome::Noop);
    }

    let mut patches_by_row_tile: BTreeMap<usize, Vec<SparseTiledCubeRowPatch>> = BTreeMap::new();
    for &patch in row_patches {
        patches_by_row_tile
            .entry(patch.pos_in_cube / row_tile_len)
            .or_default()
            .push(patch);
    }
    Ok(CubePlanOutcome::Ready(Box::new(PreparedCubePatch {
        file_seq_nr,
        file_offset,
        cell_shape: cell_shape.to_vec(),
        tile_cell_shape: tile_cell_shape.to_vec(),
        cube_rows,
        row_tile_len,
        nrpixels,
        bucket_size,
        tiles_per_dim,
        cell_tiles_per_dim,
        cell_tile_total,
        col_data_types_len: col_data_types.len(),
        column_patches,
        row_tile_groups: patches_by_row_tile.into_iter().collect(),
    })))
}

fn apply_prepared_cube_patch(
    table_path: &Path,
    dm_seq_nr: u32,
    plan: PreparedCubePatch<'_>,
) -> Result<(), StorageError> {
    let tsm_path = tsm_data_path(table_path, dm_seq_nr, plan.file_seq_nr);
    let file = OpenOptions::new().read(true).write(true).open(&tsm_path)?;
    let file_len = file.metadata()?.len();
    let has_bool_column = plan
        .column_patches
        .iter()
        .any(|column| column.col_data_type == CasacoreDataType::TpBool);
    let writes_all_columns = plan.column_patches.len() == plan.col_data_types_len
        && (!has_bool_column || plan.nrpixels.is_multiple_of(8));
    let mut unpacked_bool = if has_bool_column {
        vec![0u8; plan.nrpixels]
    } else {
        Vec::new()
    };
    let row_axis = plan.cell_shape.len();
    let mut writer = super::typed_patch::TileRunWriter::new(
        file,
        plan.file_offset,
        plan.bucket_size,
        super::typed_patch::MAX_COALESCED_RUN_BYTES,
    );
    let mut apply_tile = |(group_idx, cell_tile_linear): (usize, usize),
                          skip_read: bool,
                          packed_bucket: &mut [u8]| {
        let (_, ref row_tile_patches) = plan.row_tile_groups[group_idx];
        let cell_tile_pos = linear_to_nd(cell_tile_linear, &plan.cell_tiles_per_dim);
        let cell_cube_start: Vec<usize> = (0..row_axis)
            .map(|dim| cell_tile_pos[dim] * plan.tile_cell_shape[dim])
            .collect();
        let actual_cell_extent: Vec<usize> = (0..row_axis)
            .map(|dim| {
                std::cmp::min(
                    plan.tile_cell_shape[dim],
                    plan.cell_shape[dim] - cell_cube_start[dim],
                )
            })
            .collect();
        for column_patch in &plan.column_patches {
            let src_start = column_patch.col_offset;
            let src_end = src_start + column_patch.tile_storage_len;
            let patch_tile = |tile: &mut [u8]| {
                for patch in row_tile_patches {
                    let Some(encoded_row) = column_patch.encoded_rows.get(&patch.global_row_idx)
                    else {
                        continue;
                    };
                    debug_assert_eq!(encoded_row.len(), column_patch.expected_row_bytes);
                    let local_row = patch.pos_in_cube % plan.row_tile_len;
                    let row_start = local_row * column_patch.row_block_bytes;
                    let row = &mut tile[row_start..row_start + column_patch.row_block_bytes];
                    copy_cube_to_tile(
                        encoded_row,
                        &plan.cell_shape,
                        row,
                        &plan.tile_cell_shape,
                        &cell_cube_start,
                        &actual_cell_extent,
                        column_patch.elem_size,
                    );
                }
            };
            let stored = &mut packed_bucket[src_start..src_end];
            if column_patch.col_data_type == CasacoreDataType::TpBool {
                if !skip_read {
                    unpack_bool_bits(stored, &mut unpacked_bool);
                }
                patch_tile(&mut unpacked_bool);
                write_tile_storage(
                    stored,
                    CasacoreDataType::TpBool,
                    &unpacked_bool,
                    plan.nrpixels,
                );
            } else {
                patch_tile(stored);
            }
        }
    };

    for (group_idx, &(row_tile_idx, ref row_tile_patches)) in
        plan.row_tile_groups.iter().enumerate()
    {
        let covers_row_tile = writes_all_columns
            && plan.cube_rows - row_tile_idx * plan.row_tile_len >= plan.row_tile_len
            && row_tile_patches.len() == plan.row_tile_len
            && row_tile_patches.iter().enumerate().all(|(local, patch)| {
                patch.pos_in_cube == row_tile_idx * plan.row_tile_len + local
                    && plan
                        .column_patches
                        .iter()
                        .all(|column| column.encoded_rows.contains_key(&patch.global_row_idx))
            });
        for cell_tile_linear in 0..plan.cell_tile_total {
            let cell_tile_pos = linear_to_nd(cell_tile_linear, &plan.cell_tiles_per_dim);
            let mut tile_pos = cell_tile_pos.clone();
            tile_pos.push(row_tile_idx);
            let tile_idx = nd_to_linear(&tile_pos, &plan.tiles_per_dim);
            let tile_start = plan.file_offset + (tile_idx as u64) * (plan.bucket_size as u64);
            let cell_cube_start: Vec<usize> = (0..row_axis)
                .map(|dim| cell_tile_pos[dim] * plan.tile_cell_shape[dim])
                .collect();
            let actual_cell_extent: Vec<usize> = (0..row_axis)
                .map(|dim| {
                    std::cmp::min(
                        plan.tile_cell_shape[dim],
                        plan.cell_shape[dim] - cell_cube_start[dim],
                    )
                })
                .collect();
            // A complete numeric tile (or byte-aligned TpBool tile) can be
            // replaced from the selected cells without reading the old bucket.
            let can_skip_read = covers_row_tile
                && actual_cell_extent == plan.tile_cell_shape
                && file_len.saturating_sub(tile_start) >= plan.bucket_size as u64;
            writer.push(
                tile_idx,
                can_skip_read,
                (group_idx, cell_tile_linear),
                &mut apply_tile,
            )?;
        }
    }

    writer.finish(&mut apply_tile)
}

pub(super) fn format_shape(shape: &[usize]) -> String {
    let mut out = String::from("[");
    for (idx, value) in shape.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        out.push_str(&value.to_string());
    }
    out.push(']');
    out
}

pub(super) fn encode_column_cube_values(
    values: &[Option<&Value>],
    cube_shape: &[usize],
    cell_nelem: usize,
    elem_size: usize,
    big_endian: bool,
) -> Result<Vec<u8>, StorageError> {
    let cube_nelem = checked_storage_product(cube_shape, "tiled cube elements")?;
    let total_bytes = cube_nelem
        .checked_mul(elem_size)
        .ok_or_else(|| StorageError::FormatMismatch("tiled cube byte size overflow".into()))?;
    let row_bytes = cell_nelem
        .checked_mul(elem_size)
        .ok_or_else(|| StorageError::FormatMismatch("tiled row byte size overflow".into()))?;
    let mut cube_bytes = Vec::new();
    cube_bytes.try_reserve_exact(total_bytes).map_err(|_| {
        StorageError::FormatMismatch(format!(
            "cannot allocate {total_bytes} bytes for tiled cube"
        ))
    })?;
    cube_bytes.resize(total_bytes, 0);
    for (row_idx, value) in values.iter().enumerate() {
        if let Some(value) = value {
            let (encoded, _) = encode_array_value(value, big_endian)?;
            if encoded.len() != row_bytes {
                return Err(StorageError::FormatMismatch(format!(
                    "tiled cube row {row_idx} encoded {} bytes, expected {row_bytes}",
                    encoded.len()
                )));
            }
            let start = row_idx.checked_mul(row_bytes).ok_or_else(|| {
                StorageError::FormatMismatch("tiled cube row offset overflow".into())
            })?;
            let end = start.checked_add(row_bytes).ok_or_else(|| {
                StorageError::FormatMismatch("tiled cube row end overflow".into())
            })?;
            if end > cube_bytes.len() {
                return Err(StorageError::FormatMismatch(format!(
                    "tiled cube row {row_idx} span {start}..{end} exceeds cube size {}",
                    cube_bytes.len()
                )));
            }
            cube_bytes[start..end].copy_from_slice(&encoded);
        }
    }
    Ok(cube_bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn f32_col_desc(name: &str, dm: &str) -> ColumnDescContents {
        ColumnDescContents {
            class_name: String::new(),
            col_name: name.into(),
            comment: String::new(),
            data_manager_type: dm.into(),
            data_manager_group: name.into(),
            data_type: CasacoreDataType::TpFloat,
            option: 0,
            nrdim: 2,
            shape: vec![],
            max_length: 0,
            scalar_default: crate::schema::ScalarDefault::default(),
            keywords: RecordValue::default(),
            is_array: true,
            primitive_type: Some(PrimitiveType::Float32),
        }
    }

    fn empty_table_desc(col: &ColumnDescContents) -> TableDescContents {
        TableDescContents {
            name: String::new(),
            version: String::new(),
            comment: String::new(),
            table_keywords: RecordValue::default(),
            private_keywords: RecordValue::default(),
            columns: vec![col.clone()],
        }
    }

    fn f32_array(shape: &[usize], vals: &[f32]) -> ArrayValue {
        ArrayValue::Float32(
            ArrayD::from_shape_vec(IxDyn(shape).f(), vals.to_vec()).expect("f32 array"),
        )
    }

    #[test]
    fn single_column_sparse_save_uses_header_endianness_not_table_dat_option() {
        let dir = tempfile::tempdir().expect("tempdir");
        let col_desc = f32_col_desc("DATA", "TiledColumnStMan");
        // Write a BIG-ENDIAN TiledColumnStMan manager, but pass options.big_endian = false.
        let hdr = TiledStManHeader {
            big_endian: true,
            seq_nr: 0,
            nrrow: 2,
            col_data_types: vec![CasacoreDataType::TpFloat],
            hypercolumn_name: "DATA".into(),
            max_cache_size: 0,
            nrdim: 3,
            files: vec![Some(TsmFileInfo {
                seq_nr: 0,
                length: 32,
            })],
            cubes: vec![TsmCubeInfo {
                values: RecordValue::default(),
                extensible: true,
                cube_shape: vec![2, 2, 2],
                tile_shape: vec![2, 2, 2],
                file_seq_nr: 0,
                file_offset: 0,
            }],
        };
        let variant = TiledVariant::Column {
            default_tile_shape: vec![2, 2, 2],
        };
        write_tiled_header(&dir.path().join("table.f0"), &variant, &hdr).expect("write f0");
        std::fs::write(tsm_data_path(dir.path(), 0, 0), vec![0u8; 32]).expect("write tsm");

        let v0 = Value::Array(f32_array(&[2, 2], &[1.5, -2.25, 3.75, 4.5]));
        let values = [Some(&v0), None];
        let saved = save_tiled_single_column_rows_in_place(
            dir.path(),
            0,
            &col_desc,
            &values,
            &[0],
            SingleColumnTiledSaveOptions {
                dm_type_name: "TiledColumnStMan",
                big_endian: false, // Opposite of header.big_endian!
                default_tile_shape: None,
                dm_name: "DATA",
            },
        )
        .expect("sparse single-column save");
        assert!(saved);

        let raw = std::fs::read(tsm_data_path(dir.path(), 0, 0)).expect("read tsm");
        let decoded: Vec<f32> = raw[..16]
            .as_chunks::<4>()
            .0
            .iter()
            .map(|&b| f32::from_be_bytes(b))
            .collect();
        assert_eq!(decoded, [1.5, -2.25, 3.75, 4.5]);
    }

    #[test]
    fn sparse_save_declines_same_byte_len_reshape_undefine_and_unsorted_unbacked_rows() {
        let dir = tempfile::tempdir().expect("tempdir");
        let col_desc = f32_col_desc("DATA", "TiledShapeStMan");
        let table_desc = empty_table_desc(&col_desc);
        let original_bytes = vec![0x5Au8; 2 * 3 * 4];
        std::fs::write(tsm_data_path(dir.path(), 0, 0), &original_bytes).expect("write tsm");
        let hdr = TiledStManHeader {
            big_endian: false,
            seq_nr: 0,
            nrrow: 2,
            col_data_types: vec![CasacoreDataType::TpFloat],
            hypercolumn_name: "DATA".into(),
            max_cache_size: 0,
            nrdim: 3,
            files: vec![Some(TsmFileInfo {
                seq_nr: 0,
                length: original_bytes.len() as i64,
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
                    cube_shape: vec![2, 3, 1],
                    tile_shape: vec![2, 3, 1],
                    file_seq_nr: 0,
                    file_offset: 0,
                },
            ],
        };
        let variant = TiledVariant::Shape {
            default_tile_shape: vec![2, 3, 1],
            nr_used_row_map: 2,
            row_map: vec![0, 1],
            cube_map: vec![1, 0], // row 0 in cube 1 ([2,3]), row 1 undefined (cube 0)
            pos_map: vec![0, 0],
        };
        write_tiled_header(&dir.path().join("table.f0"), &variant, &hdr).expect("write f0");

        // 1. Reshaping [2,3] -> [3,2] (same byte length = 24!) must decline (Ok(false)),
        // leaving on-disk bytes untouched so caller rebuilds.
        let reshaped = f32_array(&[3, 2], &[1.0, 2.0, 3.0, 4.0, 5.0, 6.0]);
        let saved = save_tiled_columns_sparse_rows_in_place(
            dir.path(),
            0,
            "TiledShapeStMan",
            std::slice::from_ref(&col_desc),
            &table_desc,
            &[Some(vec![(0, Some(&reshaped))])],
            &[0],
        )
        .expect("reshape returns Ok(false)");
        assert!(!saved, "reshape must trigger fallback rebuild");
        assert_eq!(
            std::fs::read(tsm_data_path(dir.path(), 0, 0)).unwrap(),
            original_bytes
        );

        // 2. Setting defined row 0 to None (undefined) must decline (Ok(false)), not zero in place.
        let saved = save_tiled_columns_sparse_rows_in_place(
            dir.path(),
            0,
            "TiledShapeStMan",
            std::slice::from_ref(&col_desc),
            &table_desc,
            &[Some(vec![(0, None)])],
            &[0],
        )
        .expect("undefine returns Ok(false)");
        assert!(!saved, "undefine on TiledShapeStMan must trigger rebuild");

        // 3. Unsorted changed_rows [1, 0] defining row 1 (cube 0) must return Ok(false)
        // without touching row 0 on disk!
        let valid0 = f32_array(&[2, 3], &[10.0; 6]);
        let valid1 = f32_array(&[2, 3], &[20.0; 6]);
        let saved = save_tiled_columns_sparse_rows_in_place(
            dir.path(),
            0,
            "TiledShapeStMan",
            std::slice::from_ref(&col_desc),
            &table_desc,
            &[Some(vec![(1, Some(&valid1)), (0, Some(&valid0))])],
            &[1, 0],
        )
        .expect("unsorted defining unbacked row returns Ok(false)");
        assert!(!saved, "defining cube-0 row in unsorted batch must rebuild");
        assert_eq!(
            std::fs::read(tsm_data_path(dir.path(), 0, 0)).unwrap(),
            original_bytes
        );
    }

    #[test]
    fn sparse_save_rejects_zero_extents_and_encode_column_cube_values_rejects_mismatches() {
        let col_desc = f32_col_desc("DATA", "TiledColumnStMan");
        let bad_cube = TsmCubeInfo {
            values: RecordValue::default(),
            extensible: true,
            cube_shape: vec![0, 2],
            tile_shape: vec![1, 2],
            file_seq_nr: 0,
            file_offset: 0,
        };
        let arr = f32_array(&[2], &[1.0, 2.0]);
        let err = prepare_cube_patch(
            std::slice::from_ref(&col_desc),
            &[Some(vec![(0, Some(&arr))])],
            false,
            &[CasacoreDataType::TpFloat],
            &[TiledColumnRole::Data(0)],
            &bad_cube,
            &[SparseTiledCubeRowPatch {
                global_row_idx: 0,
                pos_in_cube: 0,
            }],
            SparsePatchPolicy {
                fallback_on_shape_mismatch: true,
                fallback_on_undefine: false,
            },
        )
        .err()
        .expect("zero cube extent must fail cleanly without div-by-zero");
        assert!(err.to_string().contains("invalid cube shape"), "{err}");

        // encode_column_cube_values must error on wrong cell length instead of silently zeroing.
        let wrong_len = Value::Array(f32_array(&[3], &[1.0, 2.0, 3.0]));
        let err = encode_column_cube_values(&[Some(&wrong_len)], &[2, 1], 2, 4, false)
            .expect_err("mismatched row byte count must fail");
        assert!(err.to_string().contains("expected 8"), "{err}");
    }
}
