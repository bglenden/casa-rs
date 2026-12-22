// SPDX-License-Identifier: LGPL-3.0-or-later
//! Zero-unpack 1-bit packed `TpBool` reads for `TiledShapeStMan` 2-D columns.

use std::collections::BTreeMap;
#[cfg(unix)]
use std::os::unix::fs::FileExt;

use super::columns::{ShapeRowMapping, shape_row_location};
use super::metadata_shapes::uniform_shape_2d;
use super::*;
use crate::table::PackedBoolBits2D;

const MAX_PACKED_SPAN_BYTES: usize = 8 * 1024 * 1024;

#[cfg(unix)]
fn read_exact_at(file: &File, buf: &mut [u8], offset: u64) -> Result<(), StorageError> {
    file.read_exact_at(buf, offset)?;
    Ok(())
}

#[cfg(windows)]
fn read_exact_at(file: &File, mut buf: &mut [u8], mut offset: u64) -> Result<(), StorageError> {
    use std::os::windows::fs::FileExt;

    while !buf.is_empty() {
        match file.seek_read(buf, offset) {
            Ok(0) => {
                return Err(StorageError::Io(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "failed to fill whole buffer",
                )));
            }
            Ok(read) => {
                offset = offset.checked_add(read as u64).ok_or_else(|| {
                    StorageError::FormatMismatch("packed bool file offset overflowed".into())
                })?;
                buf = &mut buf[read..];
            }
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(err) => return Err(StorageError::Io(err)),
        }
    }
    Ok(())
}

#[cfg(not(any(unix, windows)))]
fn read_exact_at(file: &File, buf: &mut [u8], offset: u64) -> Result<(), StorageError> {
    let mut handle = file;
    handle.seek(SeekFrom::Start(offset))?;
    handle.read_exact(buf)?;
    Ok(())
}

impl TiledReadMetadata {
    /// Read uniformly shaped 2-D `TpBool` cells directly in casacore's LSB-first
    /// packed bit layout (`[axis0, channel]` per row, byte-aligned rows) without
    /// unpacking to `Vec<bool>`. Returns `Ok(None)` for any unsupported layout.
    pub(crate) fn load_packed_bool_bits_2d(
        &self,
        path: &Path,
        seq_nr: u32,
        bound: &[&ColumnDescContents],
        table_desc: &TableDescContents,
        bound_index: usize,
        rows: &[usize],
    ) -> Result<Option<PackedBoolBits2D>, StorageError> {
        let read = self.header(seq_nr)?;
        let TiledVariant::Shape {
            nr_used_row_map,
            row_map,
            cube_map,
            pos_map,
            ..
        } = &read.variant
        else {
            return Ok(None);
        };
        if *nr_used_row_map == 0 || rows.is_empty() {
            return Ok(None);
        }
        let tiles = tile_columns(
            &read.variant,
            Cow::Borrowed(&read.header),
            bound,
            table_desc,
            rows_reached(rows),
        )?;
        let Some(TiledColumnRole::Data(target)) = tiles.roles.get(bound_index).copied() else {
            return Ok(None);
        };
        let header = &tiles.header;
        if header.col_data_types[target] != CasacoreDataType::TpBool {
            return Ok(None);
        }
        let mapping = ShapeRowMapping {
            nr_used_row_map: *nr_used_row_map,
            row_map,
            cube_map,
            pos_map,
        };
        let Some([axis0, channels]) = uniform_shape_2d(header, &mapping, rows)? else {
            return Ok(None);
        };
        let Some(row_bits) = axis0.checked_mul(channels) else {
            return Ok(None);
        };
        if row_bits == 0 || !row_bits.is_multiple_of(8) {
            return Ok(None);
        }
        let row_bytes = row_bits / 8;
        let mut by_cube: BTreeMap<usize, Vec<(usize, usize)>> = BTreeMap::new();
        for (out_idx, &row) in rows.iter().enumerate() {
            let Some((cube_idx, pos_in_cube)) = shape_row_location(header, &mapping, row)? else {
                return Ok(None);
            };
            by_cube
                .entry(cube_idx)
                .or_default()
                .push((out_idx, pos_in_cube));
        }
        for &cube_idx in by_cube.keys() {
            let cube = &header.cubes[cube_idx];
            if cube.file_seq_nr < 0
                || cube.file_offset < 0
                || cube.tile_shape.len() != 3
                || cube.tile_shape.contains(&0)
                || cube.tile_shape[0] != axis0
                || !(cube.tile_shape[1].saturating_mul(axis0)).is_multiple_of(8)
            {
                return Ok(None);
            }
        }
        let total_bytes = rows.len().checked_mul(row_bytes).ok_or_else(|| {
            StorageError::FormatMismatch("packed bool output size overflowed".into())
        })?;
        let mut output = vec![0u8; total_bytes];
        let mut scratch = Vec::new();
        for (cube_idx, mut cube_rows) in by_cube {
            read_cube_packed_bools(
                path,
                seq_nr,
                header,
                target,
                &header.cubes[cube_idx],
                [axis0, channels],
                row_bytes,
                &mut cube_rows,
                &mut output,
                &mut scratch,
            )?;
        }
        Ok(Some(PackedBoolBits2D::new(
            [axis0, channels, rows.len()],
            row_bytes,
            output,
        )))
    }
}

#[allow(clippy::too_many_arguments)]
fn read_cube_packed_bools(
    path: &Path,
    seq_nr: u32,
    header: &TiledStManHeader,
    target: usize,
    cube: &TsmCubeInfo,
    [axis0, channels]: [usize; 2],
    row_bytes: usize,
    cube_rows: &mut [(usize, usize)],
    output: &mut [u8],
    scratch: &mut Vec<u8>,
) -> Result<(), StorageError> {
    let [_, t_chan, t_row] = [cube.tile_shape[0], cube.tile_shape[1], cube.tile_shape[2]];
    let chan_tiles = channels.div_ceil(t_chan);
    let (bucket_size, col_offsets) = compute_tile_layout(&header.col_data_types, &cube.tile_shape);
    let col_offset = col_offsets[target];
    let file = File::open(tsm_data_path(path, seq_nr, cube.file_seq_nr as u32))?;
    if !cube_rows.windows(2).all(|w| w[0].1 < w[1].1) {
        cube_rows.sort_unstable_by_key(|&(_, pos)| pos);
    }
    let tile_chan_bytes = (t_chan * axis0) / 8;
    let tile_row_stride = tile_chan_bytes;
    let mut start = 0usize;
    while start < cube_rows.len() {
        let row_tile = cube_rows[start].1 / t_row;
        let mut end = start + 1;
        while end < cube_rows.len() && cube_rows[end].1 / t_row == row_tile {
            end += 1;
        }
        let tile_rows = &cube_rows[start..end];
        for chan_tile in 0..chan_tiles {
            let tile_idx = row_tile * chan_tiles + chan_tile;
            let tile_base = cube.file_offset as u64 + (tile_idx * bucket_size + col_offset) as u64;
            let ch_lo = chan_tile * t_chan;
            let actual_chan = (ch_lo + t_chan).min(channels) - ch_lo;
            let chunk_bytes = (actual_chan * axis0) / 8;
            let dst_chan_off = (ch_lo * axis0) / 8;
            if chan_tiles == 1 && tile_row_stride == row_bytes && tile_rows.len() == t_row {
                let is_contiguous_out = tile_rows
                    .windows(2)
                    .all(|w| w[1].0 == w[0].0 + 1 && w[1].1 == w[0].1 + 1);
                if is_contiguous_out {
                    let out_start = tile_rows[0].0 * row_bytes;
                    read_exact_at(
                        &file,
                        &mut output[out_start..out_start + t_row * row_bytes],
                        tile_base,
                    )?;
                    continue;
                }
            }
            copy_tile_rows_packed(
                &file,
                tile_base,
                t_row,
                tile_row_stride,
                chunk_bytes,
                dst_chan_off,
                row_bytes,
                tile_rows,
                output,
                scratch,
            )?;
        }
        start = end;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn copy_tile_rows_packed(
    file: &File,
    tile_base: u64,
    t_row: usize,
    src_row_stride: usize,
    chunk_bytes: usize,
    dst_chan_off: usize,
    dst_row_bytes: usize,
    tile_rows: &[(usize, usize)],
    output: &mut [u8],
    scratch: &mut Vec<u8>,
) -> Result<(), StorageError> {
    let max_span_rows = (MAX_PACKED_SPAN_BYTES / src_row_stride.max(1)).max(1);
    let mut i = 0usize;
    while i < tile_rows.len() {
        let first_local = tile_rows[i].1 % t_row;
        let mut last_local = first_local;
        let mut j = i + 1;
        while j < tile_rows.len() {
            let next_local = tile_rows[j].1 % t_row;
            if next_local - first_local >= max_span_rows {
                break;
            }
            last_local = next_local;
            j += 1;
        }
        let span_bytes = (last_local - first_local) * src_row_stride + chunk_bytes;
        if scratch.len() < span_bytes {
            scratch.resize(span_bytes, 0);
        }
        let buf = &mut scratch[..span_bytes];
        read_exact_at(file, buf, tile_base + (first_local * src_row_stride) as u64)?;
        for &(out_idx, pos) in &tile_rows[i..j] {
            let rel_local = (pos % t_row) - first_local;
            let src_off = rel_local * src_row_stride;
            let dst_off = out_idx * dst_row_bytes + dst_chan_off;
            output[dst_off..dst_off + chunk_bytes]
                .copy_from_slice(&buf[src_off..src_off + chunk_bytes]);
        }
        i = j;
    }
    Ok(())
}

#[cfg(all(test, unix))]
mod tests {
    use crate::lock::{LockMode, LockOptions, LockType};
    use crate::schema::{ColumnSchema, TableSchema};
    use crate::table::{DataManagerKind, Table, TableOptions};
    use casa_core::{ArrayValue, PrimitiveType, RecordField, RecordValue, Value};
    use ndarray::{ArrayD, IxDyn, ShapeBuilder};

    fn make_flag_table(
        shape: [usize; 2],
        tile: [usize; 3],
        rows: usize,
    ) -> (tempfile::TempDir, std::path::PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("flags.table");
        let schema = TableSchema::new(vec![ColumnSchema::array_variable(
            "FLAG",
            PrimitiveType::Bool,
            Some(2),
        )])
        .unwrap();
        let mut table = Table::with_schema(schema);
        let elems = shape[0] * shape[1];
        for r in 0..rows {
            let vals: Vec<bool> = (0..elems).map(|i| (r * 13 + i * 7) % 3 == 0).collect();
            let arr = ArrayD::from_shape_vec(IxDyn(&shape).f(), vals).unwrap();
            table
                .add_row(RecordValue::new(vec![RecordField::new(
                    "FLAG",
                    Value::Array(ArrayValue::Bool(arr)),
                )]))
                .unwrap();
        }
        let opts = TableOptions::new(&path)
            .with_data_manager(DataManagerKind::TiledShapeStMan)
            .with_tile_shape(tile.to_vec());
        table.save(opts).unwrap();
        (dir, path)
    }

    fn unpack_row(row_bytes: &[u8], elems: usize) -> Vec<bool> {
        (0..elems)
            .map(|bit| ((row_bytes[bit >> 3] >> (bit & 7)) & 1) != 0)
            .collect()
    }

    #[test]
    fn packed_bool_read_and_patch_match_unpacked_for_whole_and_split_tiles() {
        for tile in [[4, 16, 4], [4, 4, 3]] {
            let (_dir, path) = make_flag_table([4, 16], tile, 10);
            let mut table = Table::open_with_lock(
                TableOptions::new(&path),
                LockOptions::new(LockMode::AutoLocking),
            )
            .unwrap();
            let rows = [0usize, 2, 3, 5, 7, 9];
            let acc = table.column_accessor("FLAG").unwrap();
            let packed = acc.read_packed_bool_bits_uncached(&rows).unwrap().unwrap();
            let Some(ArrayValue::Bool(unpacked)) = acc.packed_2d_cells_uncached(&rows).unwrap()
            else {
                panic!("expected unpacked Bool");
            };
            assert_eq!(packed.shape(), [4, 16, rows.len()]);
            assert_eq!(packed.row_bytes(), 8);
            let flat = unpacked.as_slice_memory_order().unwrap();
            for slot in 0..rows.len() {
                let row_bools = &flat[slot * 64..(slot + 1) * 64];
                assert_eq!(unpack_row(packed.row(slot), 64), row_bools);
                let expected_ones = row_bools.iter().filter(|&&b| b).count();
                assert_eq!(packed.count_row_ones(slot), expected_ones);
            }

            assert!(table.lock(LockType::Write, 1).unwrap());
            assert!(
                table
                    .prepare_patch()
                    .unwrap()
                    .patch_tiled_bool_constant("FLAG", &[1, 4], [4, 16], true)
                    .unwrap()
            );
            assert!(
                table
                    .prepare_patch()
                    .unwrap()
                    .patch_tiled_bool_row_constants(
                        "FLAG",
                        &[2, 3, 8],
                        [4, 16],
                        &[false, true, false]
                    )
                    .unwrap()
            );
            let mut custom_bytes = vec![0xAAu8; 8];
            custom_bytes.extend(vec![0x55u8; 8]);
            assert!(
                table
                    .prepare_patch()
                    .unwrap()
                    .patch_tiled_bool_packed_bits("FLAG", &[5, 6], [4, 16], 8, &custom_bytes)
                    .unwrap()
            );
            table.unlock().unwrap();

            let check = Table::open(TableOptions::new(&path)).unwrap();
            let all_rows: Vec<usize> = (0..10).collect();
            let after = check
                .column_accessor("FLAG")
                .unwrap()
                .read_packed_bool_bits_uncached(&all_rows)
                .unwrap()
                .unwrap();
            assert_eq!(after.row(1), [0xFF; 8]);
            assert_eq!(after.row(4), [0xFF; 8]);
            assert_eq!(after.row(2), [0x00; 8]);
            assert_eq!(after.row(3), [0xFF; 8]);
            assert_eq!(after.row(8), [0x00; 8]);
            assert_eq!(after.row(5), [0xAA; 8]);
            assert_eq!(after.row(6), [0x55; 8]);
        }
    }

    #[test]
    fn packed_bool_read_declines_non_byte_aligned_rows_and_patch_falls_back() {
        let (_dir, path) = make_flag_table([1, 3], [1, 1, 3], 5);
        let mut table = Table::open_with_lock(
            TableOptions::new(&path),
            LockOptions::new(LockMode::AutoLocking),
        )
        .unwrap();
        assert!(
            table
                .column_accessor("FLAG")
                .unwrap()
                .read_packed_bool_bits_uncached(&[0, 1, 2])
                .unwrap()
                .is_none()
        );
        assert!(table.lock(LockType::Write, 1).unwrap());
        assert!(
            table
                .prepare_patch()
                .unwrap()
                .patch_tiled_bool_row_constants("FLAG", &[0, 2, 4], [1, 3], &[true, false, true])
                .unwrap()
        );
        table.unlock().unwrap();
        let reopened = Table::open(TableOptions::new(&path)).unwrap();
        let Some(ArrayValue::Bool(after)) = reopened
            .column_accessor("FLAG")
            .unwrap()
            .packed_2d_cells_uncached(&[0, 2, 4])
            .unwrap()
        else {
            panic!("expected unpacked Bool");
        };
        assert_eq!(
            after.as_slice_memory_order().unwrap(),
            &[true, true, true, false, false, false, true, true, true]
        );
    }
}

#[cfg(test)]
mod read_regression_tests {
    use crate::schema::{ColumnSchema, TableSchema};
    use crate::table::{DataManagerKind, Table, TableOptions};
    use casa_core::{ArrayValue, PrimitiveType, RecordField, RecordValue, Value};
    use ndarray::{ArrayD, IxDyn, ShapeBuilder};

    fn make_flag_table(
        shape: [usize; 2],
        tile: [usize; 3],
        rows: usize,
    ) -> (tempfile::TempDir, std::path::PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("flags.table");
        let schema = TableSchema::new(vec![ColumnSchema::array_variable(
            "FLAG",
            PrimitiveType::Bool,
            Some(2),
        )])
        .unwrap();
        let mut table = Table::with_schema(schema);
        let elems = shape[0] * shape[1];
        for r in 0..rows {
            let vals: Vec<bool> = (0..elems).map(|i| (13 * r + 7 * i) % 3 == 0).collect();
            let arr = ArrayD::from_shape_vec(IxDyn(&shape).f(), vals).unwrap();
            table
                .add_row(RecordValue::new(vec![RecordField::new(
                    "FLAG",
                    Value::Array(ArrayValue::Bool(arr)),
                )]))
                .unwrap();
        }
        let opts = TableOptions::new(&path)
            .with_data_manager(DataManagerKind::TiledShapeStMan)
            .with_tile_shape(tile.to_vec());
        table.save(opts).unwrap();
        (dir, path)
    }

    fn unpack_row(row_bytes: &[u8], elems: usize) -> Vec<bool> {
        (0..elems)
            .map(|bit| ((row_bytes[bit >> 3] >> (bit & 7)) & 1) != 0)
            .collect()
    }

    fn assert_packed_matches_unpacked(table: &Table, shape: [usize; 2], rows: &[usize]) {
        let acc = table.column_accessor("FLAG").unwrap();
        let packed = acc.read_packed_bool_bits_uncached(rows).unwrap().unwrap();
        let Some(ArrayValue::Bool(unpacked)) = acc.packed_2d_cells_uncached(rows).unwrap() else {
            panic!("expected unpacked Bool");
        };
        let elems = shape[0] * shape[1];
        assert_eq!(packed.shape(), [shape[0], shape[1], rows.len()]);
        assert_eq!(packed.row_bytes(), elems / 8);
        let flat = unpacked.as_slice_memory_order().unwrap();
        for slot in 0..rows.len() {
            let expected = &flat[slot * elems..(slot + 1) * elems];
            assert_eq!(
                unpack_row(packed.row(slot), elems),
                expected,
                "mismatch at slot {slot} (row {}) for shape {shape:?}",
                rows[slot]
            );
            assert_eq!(
                packed.count_row_ones(slot),
                expected.iter().filter(|&&b| b).count()
            );
        }
    }

    #[test]
    fn packed_bool_read_handles_padded_channel_tile_exact_reproducer() {
        let shape = [4, 8];
        let (_dir, path) = make_flag_table(shape, [4, 16, 3], 6);
        let table = Table::open(TableOptions::new(&path)).unwrap();
        // Full contiguous tiles (previously corrupted row 1+ with tile padding).
        assert_packed_matches_unpacked(&table, shape, &[0, 1, 2, 3, 4, 5]);
        assert_packed_matches_unpacked(&table, shape, &[0, 1, 2]);
        assert_packed_matches_unpacked(&table, shape, &[3, 4, 5]);
        // Partial-tile, shuffled, duplicate, and end-tile subsets.
        assert_packed_matches_unpacked(&table, shape, &[0, 1]);
        assert_packed_matches_unpacked(&table, shape, &[4, 5]);
        assert_packed_matches_unpacked(&table, shape, &[5, 2, 0, 4, 1, 3]);
        assert_packed_matches_unpacked(&table, shape, &[0, 0, 1, 2, 2, 5, 5]);
    }

    #[test]
    fn packed_bool_read_handles_wider_channel_tile_and_partial_end_tiles() {
        for (shape, tile, nrows) in [
            ([4, 16], [4, 32, 4], 10usize),
            ([4, 10], [4, 4, 3], 8usize),
            ([4, 16], [4, 16, 4], 10usize),
        ] {
            let (_dir, path) = make_flag_table(shape, tile, nrows);
            let table = Table::open(TableOptions::new(&path)).unwrap();
            let all_rows: Vec<usize> = (0..nrows).collect();
            assert_packed_matches_unpacked(&table, shape, &all_rows);
            assert_packed_matches_unpacked(&table, shape, &[0, 1]);
            assert_packed_matches_unpacked(&table, shape, &[nrows - 2, nrows - 1]);
            let shuffled: Vec<usize> = (0..nrows).rev().collect();
            assert_packed_matches_unpacked(&table, shape, &shuffled);
            assert_packed_matches_unpacked(&table, shape, &[0, 0, 2, 2, nrows - 1, 1, nrows - 1]);
        }
    }
}
