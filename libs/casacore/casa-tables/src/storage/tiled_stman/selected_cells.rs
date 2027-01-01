// SPDX-License-Identifier: LGPL-3.0-or-later
//! Read complete selected cells in tile order without retaining whole cubes.

use std::collections::BTreeMap;
use std::path::Path;

use super::{
    ArrayValue, CasacoreDataType, ColumnDescContents, SHARED_TILE_BIG_ENDIAN, SelectedCubeRow,
    SelectedTiles, StorageError, TILE_READ_SESSION_RECENT_TILE_COUNT, TileReadSession,
    TiledStManHeader, TsmCubeInfo, Value, copy_tile_to_cube, decode_array_value, linear_to_nd,
};

fn resolve_buffer_target<'h>(
    variant: &super::TiledVariant,
    header: std::borrow::Cow<'h, TiledStManHeader>,
    table_desc: &super::TableDescContents,
    bound_cols: &[(usize, &super::PlainColumnEntry)],
    target_desc_idx: usize,
    dm_seq_nr: u32,
) -> Result<Option<(std::borrow::Cow<'h, TiledStManHeader>, usize)>, StorageError> {
    let (tiles, bound_idx) = super::column_target(
        variant,
        header,
        table_desc,
        bound_cols,
        target_desc_idx,
        (dm_seq_nr, &[]),
    )?;
    match tiles.roles[bound_idx] {
        super::TiledColumnRole::Data(tile) => Ok(Some((tiles.header, tile))),
        super::TiledColumnRole::Coord { .. } => Ok(None),
        super::TiledColumnRole::Id => Err(StorageError::FormatMismatch(format!(
            "column '{}' is a {} id column, not an array column",
            table_desc.columns[target_desc_idx].col_name,
            variant.manager_name()
        ))),
    }
}

pub(crate) fn cell_read_buffer_bytes(
    table_path: &Path,
    dm_seq_nr: u32,
    table_desc: &super::TableDescContents,
    bound_cols: &[(usize, &super::PlainColumnEntry)],
    target_desc_idx: usize,
) -> Result<usize, StorageError> {
    let (variant, header) =
        super::read_tiled_header(&table_path.join(format!("table.f{dm_seq_nr}")))?;
    let Some((header, target)) = resolve_buffer_target(
        &variant,
        std::borrow::Cow::Owned(header),
        table_desc,
        bound_cols,
        target_desc_idx,
        dm_seq_nr,
    )?
    else {
        return Ok(0);
    };
    header.cubes.iter().try_fold(0, |maximum, cube| {
        if cube.file_seq_nr < 0 || cube.cube_shape.is_empty() || cube.cube_shape.contains(&0) {
            return Ok(maximum);
        }
        let cell_manager = matches!(variant, super::TiledVariant::Cell { .. });
        let cell_axes = cube.cube_shape.len() - usize::from(!cell_manager);
        single_cell_buffers(
            &cube.cube_shape[..cell_axes],
            &cube.tile_shape,
            &header.col_data_types,
            target,
            cell_manager,
        )
        .map(|bytes| maximum.max(bytes))
    })
}

pub(crate) fn batch_read_buffer_bytes(
    metadata: &super::TiledReadMetadata,
    dm_seq_nr: u32,
    table_desc: &super::TableDescContents,
    bound_cols: &[(usize, &super::PlainColumnEntry)],
    target_desc_idx: usize,
) -> Result<usize, StorageError> {
    let tiled = metadata.header(dm_seq_nr)?;
    let Some((header, target)) = resolve_buffer_target(
        &tiled.variant,
        std::borrow::Cow::Borrowed(&tiled.header),
        table_desc,
        bound_cols,
        target_desc_idx,
        dm_seq_nr,
    )?
    else {
        return Ok(0);
    };
    batch_buffers(&header, target, &tiled.variant)
}

/// Column-wide scratch bound for selected reads. Rank-2 and TiledDataStMan
/// reads process one cube per session, keeping shared tiles or one decoded
/// tile and a window of consecutive tiles for one row tile.
fn batch_buffers(
    header: &TiledStManHeader,
    target: usize,
    variant: &super::TiledVariant,
) -> Result<usize, StorageError> {
    let dt = *header.col_data_types.get(target).ok_or_else(|| {
        StorageError::FormatMismatch(format!(
            "selected read column index {target} out of range for {} tiled columns",
            header.col_data_types.len()
        ))
    })?;
    let data = matches!(variant, super::TiledVariant::Data { .. });
    let column = matches!(variant, super::TiledVariant::Column { .. });
    let shape = matches!(variant, super::TiledVariant::Shape { .. });
    let cell = matches!(variant, super::TiledVariant::Cell { .. });
    let mut cube_peak = 0;
    let mut other_largest_tile = 0;
    let mut other_recent = 0usize;
    let mut largest_raw_cell = 0;
    for cube in header.cubes.iter().filter(|cube| {
        cube.file_seq_nr >= 0 && !cube.cube_shape.is_empty() && !cube.cube_shape.contains(&0)
    }) {
        if cube.tile_shape.len() != cube.cube_shape.len() || cube.tile_shape.contains(&0) {
            return Err(StorageError::FormatMismatch(
                "invalid selected read tile shape".into(),
            ));
        }
        let pixels = super::checked_storage_product(&cube.tile_shape, "selected row tile")?;
        let decoded = pixels.saturating_mul(super::tile_element_size(dt));
        let tile_counts = cube
            .cube_shape
            .iter()
            .zip(&cube.tile_shape)
            .map(|(&axis, &tile)| axis.div_ceil(tile));
        let tiles = tile_counts.clone().fold(1usize, usize::saturating_mul);
        let rank_two = cube.cube_shape.len() == 3;
        if data || (rank_two && (column || shape)) {
            let whole_cells = data || column;
            let cell_axes = cube.cube_shape.len() - 1;
            let split_cell = cube.tile_shape[..cell_axes] != cube.cube_shape[..cell_axes];
            let run = tile_counts
                .take(cell_axes)
                .fold(1usize, usize::saturating_mul);
            let shared = decoded.saturating_mul(tiles.min(TILE_READ_SESSION_RECENT_TILE_COUNT) + 3);
            let streamed =
                if tiles > TILE_READ_SESSION_RECENT_TILE_COUNT && (!whole_cells || split_cell) {
                    let stored_bytes = |kind| {
                        if kind == CasacoreDataType::TpBool {
                            pixels.div_ceil(8)
                        } else {
                            pixels.saturating_mul(super::tile_element_size(kind))
                        }
                    };
                    let bucket = header
                        .col_data_types
                        .iter()
                        .copied()
                        .map(stored_bytes)
                        .fold(0usize, usize::saturating_add);
                    let stored = stored_bytes(dt);
                    let ahead = super::read_ahead_span(run, bucket, stored)
                        .unwrap_or(usize::MAX)
                        .min(super::STREAMING_TILED_READ_AHEAD_BYTES)
                        .max(stored);
                    decoded.saturating_add(ahead)
                } else {
                    0
                };
            let stripe = if whole_cells && split_cell {
                let cell_bytes = cube.cube_shape[..cell_axes]
                    .iter()
                    .copied()
                    .fold(super::tile_element_size(dt), usize::saturating_mul);
                let rows = cube.cube_shape[cell_axes].min(cube.tile_shape[cell_axes]);
                rows.saturating_mul(cell_bytes.saturating_add(std::mem::size_of::<Vec<u8>>()))
            } else {
                0
            };
            cube_peak = cube_peak.max(shared.max(streamed).saturating_add(stripe));
        } else {
            // Rank-1 and TiledCellStMan readers may keep shared tiles across cubes.
            other_largest_tile = other_largest_tile.max(decoded);
            other_recent = other_recent
                .saturating_add(tiles)
                .min(TILE_READ_SESSION_RECENT_TILE_COUNT);
            if cell {
                let raw_cell = cube
                    .cube_shape
                    .iter()
                    .copied()
                    .fold(super::tile_element_size(dt), usize::saturating_mul);
                largest_raw_cell = largest_raw_cell.max(raw_cell);
            }
        }
    }
    // Include packed input, unpacking and publication of the new shared tile.
    let shared_peak = other_largest_tile
        .saturating_mul(other_recent + 3)
        .saturating_add(largest_raw_cell);
    Ok(cube_peak.max(shared_peak))
}

/// Scratch beside the decoded cell: recent shared tiles or one streamed tile
/// plus its file read-ahead. A CellStMan cell is an entire cube and always
/// uses shared tiles; other managers stream cells spanning more than 8 tiles.
fn single_cell_buffers(
    cell_shape: &[usize],
    tile_shape: &[usize],
    types: &[CasacoreDataType],
    target: usize,
    cell_manager: bool,
) -> Result<usize, StorageError> {
    let invalid = || {
        StorageError::FormatMismatch(
            "selected cell buffer size overflow or invalid tile shape".into(),
        )
    };
    if tile_shape.len() != cell_shape.len() + usize::from(!cell_manager) || tile_shape.contains(&0)
    {
        return Err(invalid());
    }
    let pixels = super::checked_storage_product(tile_shape, "selected cell tile")?;
    let tiles = cell_shape
        .iter()
        .zip(tile_shape)
        .try_fold(1usize, |n, (&cell, &tile)| {
            n.checked_mul(cell.div_ceil(tile)).ok_or_else(invalid)
        })?;
    let dt = *types.get(target).ok_or_else(invalid)?;
    let decoded = pixels
        .checked_mul(super::tile_element_size(dt))
        .ok_or_else(invalid)?;
    if cell_manager || tiles <= TILE_READ_SESSION_RECENT_TILE_COUNT {
        // Vec -> Arc briefly duplicates the newest tile. When the cache is
        // already full it evicts only after this allocation has completed.
        return decoded
            .checked_mul(tiles.min(TILE_READ_SESSION_RECENT_TILE_COUNT + 1) + 1)
            .ok_or_else(invalid);
    }
    let stored = |dt| {
        if dt == CasacoreDataType::TpBool {
            Ok(pixels.div_ceil(8))
        } else {
            pixels
                .checked_mul(super::tile_element_size(dt))
                .ok_or_else(invalid)
        }
    };
    let bucket = types.iter().try_fold(0usize, |n, &dt| {
        n.checked_add(stored(dt)?).ok_or_else(invalid)
    })?;
    let file_tile = stored(dt)?;
    let span = super::read_ahead_span(tiles, bucket, file_tile).ok_or_else(invalid)?;
    let ahead = span
        .min(super::STREAMING_TILED_READ_AHEAD_BYTES)
        .max(file_tile);
    decoded.checked_add(ahead).ok_or_else(invalid)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn load_selected_rows_from_touched_cubes_with_session(
    table_path: &Path,
    dm_seq_nr: u32,
    header: &TiledStManHeader,
    target_col_idx: usize,
    col_desc: &ColumnDescContents,
    dt: CasacoreDataType,
    elem_size: usize,
    output_len: usize,
    patches_by_cube: BTreeMap<usize, Vec<SelectedCubeRow>>,
    session: &mut TileReadSession,
) -> Result<Vec<Option<ArrayValue>>, StorageError> {
    let column = SelectedColumn {
        table_path,
        dm_seq_nr,
        header,
        target_col_idx,
        col_desc,
        dt,
        elem_size,
    };
    let mut outputs = Vec::new();
    outputs.try_reserve_exact(output_len).map_err(|_| {
        StorageError::FormatMismatch(format!(
            "cannot allocate {output_len} selected row output slots"
        ))
    })?;
    outputs.resize(output_len, None);
    for (cube_idx, patches) in patches_by_cube {
        let Some(cube) = header.cubes.get(cube_idx) else {
            continue;
        };
        if cube.file_seq_nr >= 0 && !cube.cube_shape.is_empty() {
            column.read_cube(cube_idx, cube, &patches, &mut outputs, session)?;
        }
    }
    Ok(outputs)
}

struct SelectedColumn<'a> {
    table_path: &'a Path,
    dm_seq_nr: u32,
    header: &'a TiledStManHeader,
    target_col_idx: usize,
    col_desc: &'a ColumnDescContents,
    dt: CasacoreDataType,
    elem_size: usize,
}

impl SelectedColumn<'_> {
    fn read_cube(
        &self,
        cube_idx: usize,
        cube: &TsmCubeInfo,
        patches: &[SelectedCubeRow],
        outputs: &mut [Option<ArrayValue>],
        session: &mut TileReadSession,
    ) -> Result<(), StorageError> {
        let expected_elem_size = super::tile_element_size(self.dt);
        if expected_elem_size == 0 || self.elem_size != expected_elem_size {
            return Err(StorageError::FormatMismatch(format!(
                "selected read element size {} does not match {:?}",
                self.elem_size, self.dt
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
        let cell_axes = cube.cube_shape.len() - 1;
        let cube_rows = cube.cube_shape[cell_axes];
        let mut valid_patches = Vec::with_capacity(patches.len());
        for &patch in patches {
            if patch.out_idx >= outputs.len() {
                return Err(StorageError::FormatMismatch(format!(
                    "selected read output index {} out of bounds for {} rows",
                    patch.out_idx,
                    outputs.len()
                )));
            }
            // Match whole-table loads and metadata_shapes: rows beyond the
            // cube's logical row extent are undefined (`None`), never decoded
            // from trailing zero-padding in the final row tile.
            if patch.pos_in_cube < cube_rows {
                valid_patches.push(patch);
            }
        }
        if valid_patches.is_empty() {
            return Ok(());
        }
        let cell_shape = &cube.cube_shape[..cell_axes];
        let tile_shape = &cube.tile_shape[..cell_axes];
        let tile_row_bytes = super::checked_storage_product(tile_shape, "selected tile row")?
            .checked_mul(self.elem_size)
            .ok_or_else(|| {
                StorageError::FormatMismatch("selected tile row bytes overflow".into())
            })?;
        let rows_by_tile = tiles.rows_by_tile(&valid_patches);
        if tile_shape == cell_shape {
            for (row_tile, rows) in rows_by_tile {
                let tile = tiles.shared(row_tile, session)?;
                for row in rows {
                    let raw = self.tile_row_slice(&tile, &tiles, row, tile_row_bytes)?;
                    outputs[row.out_idx] = Some(self.decode(raw, cell_shape)?);
                }
            }
            return Ok(());
        }

        let count_per_axis: Vec<_> = cell_shape
            .iter()
            .zip(tile_shape)
            .map(|(&cell, &tile)| cell.div_ceil(tile))
            .collect();
        let tiles_per_cell =
            super::checked_storage_product(&count_per_axis, "selected cell tiles")?;
        let cell_bytes = super::checked_storage_product(cell_shape, "selected cell elements")?
            .checked_mul(self.elem_size)
            .ok_or_else(|| {
                StorageError::FormatMismatch("selected cell byte size overflow".into())
            })?;
        let stream =
            rows_by_tile.len().saturating_mul(tiles_per_cell) > TILE_READ_SESSION_RECENT_TILE_COUNT;
        let mut streamed_tile = std::mem::take(&mut session.streamed_tile);
        let result = (|| -> Result<(), StorageError> {
            for (row_tile, rows) in rows_by_tile {
                // Assemble just this stripe. Each tile supplies all selected rows
                // it contains, even when one stripe exceeds the shared cache.
                let mut raw_cells = Vec::new();
                raw_cells.try_reserve_exact(rows.len()).map_err(|_| {
                    StorageError::FormatMismatch(format!(
                        "cannot allocate {} staging buffers for selected cell stripe",
                        rows.len()
                    ))
                })?;
                for _ in 0..rows.len() {
                    let mut buf = Vec::new();
                    buf.try_reserve_exact(cell_bytes).map_err(|_| {
                        StorageError::FormatMismatch(format!(
                            "cannot allocate {cell_bytes} bytes for selected cell staging buffer"
                        ))
                    })?;
                    buf.resize(cell_bytes, 0);
                    raw_cells.push(buf);
                }
                for cell_tile in 0..tiles_per_cell {
                    let tile_index = row_tile
                        .checked_mul(tiles_per_cell)
                        .and_then(|base| base.checked_add(cell_tile))
                        .ok_or_else(|| {
                            StorageError::FormatMismatch("selected cell tile index overflow".into())
                        })?;
                    let loaded = tiles.load(
                        tile_index,
                        stream.then_some(tiles_per_cell - cell_tile),
                        session,
                        &mut streamed_tile,
                    )?;
                    let tile = loaded.as_deref().unwrap_or(&streamed_tile);
                    let start: Vec<_> = linear_to_nd(cell_tile, &count_per_axis)
                        .into_iter()
                        .zip(tile_shape)
                        .map(|(index, &tile)| index * tile)
                        .collect();
                    let extent: Vec<_> = cell_shape
                        .iter()
                        .zip(&start)
                        .zip(tile_shape)
                        .map(|((&cell, &start), &tile)| (cell - start).min(tile))
                        .collect();
                    for (&row, raw) in rows.iter().zip(&mut raw_cells) {
                        let tile_slice = self.tile_row_slice(tile, &tiles, row, tile_row_bytes)?;
                        copy_tile_to_cube(
                            tile_slice,
                            tile_shape,
                            raw,
                            cell_shape,
                            &start,
                            &extent,
                            self.elem_size,
                        );
                    }
                }
                for (row, raw) in rows.into_iter().zip(raw_cells) {
                    outputs[row.out_idx] = Some(self.decode(&raw, cell_shape)?);
                }
            }
            Ok(())
        })();
        session.streamed_tile = streamed_tile;
        result
    }

    fn tile_row_slice<'t>(
        &self,
        tile: &'t [u8],
        tiles: &SelectedTiles<'_>,
        row: SelectedCubeRow,
        tile_row_bytes: usize,
    ) -> Result<&'t [u8], StorageError> {
        let start = tiles
            .row_offset(row)
            .checked_mul(self.elem_size)
            .ok_or_else(|| {
                StorageError::FormatMismatch("selected tile row offset overflow".into())
            })?;
        let end = start
            .checked_add(tile_row_bytes)
            .ok_or_else(|| StorageError::FormatMismatch("selected tile row end overflow".into()))?;
        tile.get(start..end).ok_or_else(|| {
            StorageError::FormatMismatch(format!(
                "selected tile row slice {start}..{end} exceeds tile length {}",
                tile.len()
            ))
        })
    }

    fn decode(&self, raw: &[u8], shape: &[usize]) -> Result<ArrayValue, StorageError> {
        match decode_array_value(raw, shape, self.dt, SHARED_TILE_BIG_ENDIAN)? {
            Value::Array(array) => Ok(array),
            other => Err(StorageError::FormatMismatch(format!(
                "tiled array column {} decoded as non-array value {:?}",
                self.col_desc.col_name,
                other.kind()
            ))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::table_control::ColumnDescContents;

    fn test_col_desc(name: &str) -> ColumnDescContents {
        ColumnDescContents {
            class_name: String::new(),
            col_name: name.into(),
            comment: String::new(),
            data_manager_type: String::new(),
            data_manager_group: String::new(),
            data_type: CasacoreDataType::TpFloat,
            option: 0,
            nrdim: 2,
            shape: vec![],
            max_length: 0,
            scalar_default: crate::schema::ScalarDefault::default(),
            keywords: casa_core::RecordValue::default(),
            is_array: true,
            primitive_type: Some(casa_core::PrimitiveType::Float32),
        }
    }

    #[test]
    fn whole_cell_staging_covers_the_stripe_and_read_ahead() {
        let fixture = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/data/tiled_data_stman/little/table.f0");
        let (data, mut header) = super::super::read_tiled_header(&fixture).unwrap();
        assert!(matches!(data, super::super::TiledVariant::Data { .. }));
        let column = super::super::TiledVariant::Column {
            default_tile_shape: vec![2, 1, 1],
        };
        header.col_data_types = vec![CasacoreDataType::TpComplex];
        header.cubes.truncate(1);
        for correlations in [vec![2], vec![]] {
            let width = correlations.first().copied().unwrap_or(1);
            header.cubes[0].cube_shape = [correlations.as_slice(), &[4096, 1]].concat();
            header.cubes[0].tile_shape = [correlations.as_slice(), &[1, 1]].concat();
            let tile = width * 8;
            let cell = tile * 4096;
            assert!(batch_buffers(&header, 0, &data).unwrap() >= 2 * cell + tile);
            if width > 1 {
                assert!(batch_buffers(&header, 0, &column).unwrap() >= 2 * cell + tile);
            }
        }
        let cell = super::super::TiledVariant::Cell {
            default_tile_shape: vec![2, 1],
        };
        header.cubes[0].cube_shape = vec![2, 4096];
        header.cubes[0].tile_shape = vec![2, 1];
        assert!(batch_buffers(&header, 0, &cell).unwrap() >= 2 * 4096 * 8 + 16);
    }

    #[test]
    fn cell_read_buffers_follow_physical_tiles() {
        let complex = [CasacoreDataType::TpComplex];
        assert_eq!(
            single_cell_buffers(&[1, 9], &[1, 1, 4_194_304], &complex, 0, false).unwrap(),
            64 << 20
        );
        // Bool file bytes are packed, while its decoded tile uses one byte/pixel.
        assert_eq!(
            single_cell_buffers(
                &[1, 9],
                &[1, 1, 8 << 20],
                &[CasacoreDataType::TpBool],
                0,
                false
            )
            .unwrap(),
            17 << 20
        );
        assert_eq!(
            single_cell_buffers(&[1, 8], &[1, 1, 8], &complex, 0, false).unwrap(),
            9 * 64
        );
        assert_eq!(
            single_cell_buffers(&[1, 9], &[1, 1, 8], &[CasacoreDataType::TpInt], 0, false).unwrap(),
            320
        );
        assert_eq!(
            single_cell_buffers(&[1, 100], &[1, 1], &complex, 0, true).unwrap(),
            10 * 8
        );
        assert!(single_cell_buffers(&[1, 9], &[1, 0, 8], &complex, 0, false).is_err());
        assert!(single_cell_buffers(&[1, 9], &[1, usize::MAX, 8], &complex, 0, false).is_err());
    }

    #[test]
    fn selected_row_read_skips_oob_cube_rows_including_tile_padding() {
        let dir = tempfile::tempdir().expect("tempdir");
        // Cube has 2 logical rows in a 4-row tile (positions 2 and 3 are zero-padding).
        let mut raw = Vec::new();
        for val in [1.0f32, 2.0, 3.0, 4.0, 99.0, 99.0, 99.0, 99.0] {
            raw.extend_from_slice(&val.to_le_bytes());
        }
        std::fs::write(super::super::tsm_data_path(dir.path(), 0, 0), &raw).expect("write tsm");
        let header = TiledStManHeader {
            big_endian: false,
            seq_nr: 0,
            nrrow: 2,
            col_data_types: vec![CasacoreDataType::TpFloat],
            hypercolumn_name: "DATA".into(),
            max_cache_size: 0,
            nrdim: 2,
            files: vec![Some(super::super::TsmFileInfo {
                seq_nr: 0,
                length: raw.len() as i64,
            })],
            cubes: vec![TsmCubeInfo {
                values: casa_core::RecordValue::default(),
                extensible: true,
                cube_shape: vec![2, 2],
                tile_shape: vec![2, 4],
                file_seq_nr: 0,
                file_offset: 0,
            }],
        };
        let patches = BTreeMap::from([(
            0usize,
            vec![
                SelectedCubeRow {
                    out_idx: 0,
                    pos_in_cube: 1,
                },
                SelectedCubeRow {
                    out_idx: 1,
                    pos_in_cube: 2, // inside row-tile padding!
                },
                SelectedCubeRow {
                    out_idx: 2,
                    pos_in_cube: 100, // beyond last tile
                },
            ],
        )]);
        let mut session = TileReadSession::default();
        let out = load_selected_rows_from_touched_cubes_with_session(
            dir.path(),
            0,
            &header,
            0,
            &test_col_desc("DATA"),
            CasacoreDataType::TpFloat,
            4,
            3,
            patches,
            &mut session,
        )
        .expect("read with OOB rows");
        assert!(out[0].is_some(), "in-bounds row must decode");
        assert!(out[1].is_none(), "tile-padding OOB row must remain None");
        assert!(out[2].is_none(), "far OOB row must remain None");
    }

    #[test]
    fn selected_row_read_rejects_overflowing_cell_bytes_and_oob_target() {
        let header = TiledStManHeader {
            big_endian: false,
            seq_nr: 0,
            nrrow: 1,
            col_data_types: vec![CasacoreDataType::TpFloat],
            hypercolumn_name: "DATA".into(),
            max_cache_size: 0,
            nrdim: 3,
            files: vec![],
            cubes: vec![TsmCubeInfo {
                values: casa_core::RecordValue::default(),
                extensible: true,
                cube_shape: vec![1 << 31, 1 << 31, 1],
                tile_shape: vec![1 << 15, 1 << 15, 1],
                file_seq_nr: 0,
                file_offset: 0,
            }],
        };
        assert!(
            batch_buffers(
                &header,
                5,
                &super::super::TiledVariant::Column {
                    default_tile_shape: vec![1, 1, 1],
                }
            )
            .is_err()
        );
        let patches = BTreeMap::from([(
            0usize,
            vec![SelectedCubeRow {
                out_idx: 0,
                pos_in_cube: 0,
            }],
        )]);
        let mut session = TileReadSession::default();
        let err = load_selected_rows_from_touched_cubes_with_session(
            Path::new(""),
            0,
            &header,
            0,
            &test_col_desc("DATA"),
            CasacoreDataType::TpFloat,
            4,
            1,
            patches,
            &mut session,
        )
        .expect_err("overflowing cell_bytes must fail cleanly");
        assert!(err.to_string().contains("overflow"), "{err}");

        // Out-of-bounds out_idx must return an error instead of panicking.
        let small_header = TiledStManHeader {
            cubes: vec![TsmCubeInfo {
                values: casa_core::RecordValue::default(),
                extensible: true,
                cube_shape: vec![2, 1],
                tile_shape: vec![2, 1],
                file_seq_nr: 0,
                file_offset: 0,
            }],
            ..header
        };
        let bad_out = BTreeMap::from([(
            0usize,
            vec![SelectedCubeRow {
                out_idx: 3,
                pos_in_cube: 0,
            }],
        )]);
        let err = load_selected_rows_from_touched_cubes_with_session(
            Path::new(""),
            0,
            &small_header,
            0,
            &test_col_desc("DATA"),
            CasacoreDataType::TpFloat,
            4,
            1,
            bad_out,
            &mut session,
        )
        .expect_err("out-of-bounds out_idx must fail cleanly");
        assert!(err.to_string().contains("output index"), "{err}");
    }
}
