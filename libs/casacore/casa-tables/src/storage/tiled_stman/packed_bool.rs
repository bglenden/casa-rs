// SPDX-License-Identifier: LGPL-3.0-or-later
//! Zero-unpack 1-bit packed `TpBool` reads for `TiledShapeStMan` 2-D columns.

use std::collections::BTreeMap;

use super::columns::{ShapeRowMapping, shape_row_location};
use super::metadata_shapes::uniform_shape_2d;
use super::*;
use crate::table::{PackedBoolBits2D, SelectedArray2DShape};

const MAX_PACKED_SPAN_BYTES: usize = 8 * 1024 * 1024;
// Coalesce nearby rows without reading a whole FLAG tile across a sparse selection.
const MAX_PACKED_GAP_BYTES: usize = 64 * 1024;

struct PackedBoolReadPlan<'a> {
    header: Cow<'a, TiledStManHeader>,
    target: usize,
    axis0: usize,
    channels: usize,
    chan_start: usize,
    chan_count: usize,
    row_bytes: usize,
    total_bytes: usize,
    by_cube: BTreeMap<usize, Vec<(usize, usize)>>,
}

impl TiledReadMetadata {
    /// Read uniformly shaped 2-D `TpBool` cells (or a byte-aligned channel
    /// slice of them) directly in casacore's LSB-first packed bit layout
    /// (`[axis0, channel]` per row, byte-aligned rows) without unpacking to
    /// `Vec<bool>`, reusing `session`'s cached [`DataFile`] handles and
    /// `packed_scratch` buffer. Returns `Ok(None)` for any unsupported layout.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn load_packed_bool_bits_2d_with_session(
        &self,
        path: &Path,
        seq_nr: u32,
        bound: &[&ColumnDescContents],
        table_desc: &TableDescContents,
        bound_index: usize,
        rows: &[usize],
        channel_range: Option<(usize, usize)>,
        session: &mut TileReadSession,
    ) -> Result<Option<PackedBoolBits2D>, StorageError> {
        let Some(plan) = self.plan_packed_bool_read(
            seq_nr,
            bound,
            table_desc,
            bound_index,
            rows,
            channel_range,
        )?
        else {
            return Ok(None);
        };
        let mut output = vec![0u8; plan.total_bytes];
        let shape = [plan.axis0, plan.chan_count, rows.len()];
        let row_bytes = plan.row_bytes;
        execute_packed_bool_plan(path, seq_nr, plan, &mut output, session)?;
        Ok(Some(PackedBoolBits2D::new(shape, row_bytes, output)))
    }

    /// Fill `destination` with uniformly shaped 2-D `TpBool` cells (or a
    /// byte-aligned channel slice of them) directly in casacore's LSB-first
    /// packed bit layout, reusing `session`'s cached [`DataFile`] handles and
    /// `packed_scratch` buffer. Returns `Ok(None)` for any unsupported layout
    /// or when `destination.len()` does not match the packed byte size.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn fill_packed_bool_bits_2d_with_session(
        &self,
        path: &Path,
        seq_nr: u32,
        bound: &[&ColumnDescContents],
        table_desc: &TableDescContents,
        bound_index: usize,
        rows: &[usize],
        channel_range: Option<(usize, usize)>,
        destination: &mut [u8],
        session: &mut TileReadSession,
    ) -> Result<Option<SelectedArray2DShape>, StorageError> {
        let Some(plan) = self.plan_packed_bool_read(
            seq_nr,
            bound,
            table_desc,
            bound_index,
            rows,
            channel_range,
        )?
        else {
            return Ok(None);
        };
        if destination.len() != plan.total_bytes {
            return Ok(None);
        }
        let shape = SelectedArray2DShape {
            row_count: rows.len(),
            axis0_count: plan.axis0,
            channel_count: plan.chan_count,
        };
        execute_packed_bool_plan(path, seq_nr, plan, destination, session)?;
        Ok(Some(shape))
    }

    fn plan_packed_bool_read(
        &self,
        seq_nr: u32,
        bound: &[&ColumnDescContents],
        table_desc: &TableDescContents,
        bound_index: usize,
        rows: &[usize],
        channel_range: Option<(usize, usize)>,
    ) -> Result<Option<PackedBoolReadPlan<'_>>, StorageError> {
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
        let header = tiles.header;
        if header.col_data_types[target] != CasacoreDataType::TpBool {
            return Ok(None);
        }
        let mapping = ShapeRowMapping {
            nr_used_row_map: *nr_used_row_map,
            row_map,
            cube_map,
            pos_map,
        };
        let Some([axis0, channels]) = uniform_shape_2d(&header, &mapping, rows)? else {
            return Ok(None);
        };
        let (chan_start, chan_count) = match channel_range {
            Some((start, count)) => {
                let Some(end) = start.checked_add(count) else {
                    return Ok(None);
                };
                if count == 0 || end > channels {
                    return Ok(None);
                }
                (start, count)
            }
            None => (0, channels),
        };
        let Some(start_bits) = axis0.checked_mul(chan_start) else {
            return Ok(None);
        };
        let Some(row_bits) = axis0.checked_mul(chan_count) else {
            return Ok(None);
        };
        if row_bits == 0 || !start_bits.is_multiple_of(8) || !row_bits.is_multiple_of(8) {
            return Ok(None);
        }
        let row_bytes = row_bits / 8;
        let mut by_cube: BTreeMap<usize, Vec<(usize, usize)>> = BTreeMap::new();
        for (out_idx, &row) in rows.iter().enumerate() {
            let Some((cube_idx, pos_in_cube)) = shape_row_location(&header, &mapping, row)? else {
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
        Ok(Some(PackedBoolReadPlan {
            header,
            target,
            axis0,
            channels,
            chan_start,
            chan_count,
            row_bytes,
            total_bytes,
            by_cube,
        }))
    }
}

fn execute_packed_bool_plan(
    path: &Path,
    seq_nr: u32,
    plan: PackedBoolReadPlan<'_>,
    output: &mut [u8],
    session: &mut TileReadSession,
) -> Result<(), StorageError> {
    let PackedBoolReadPlan {
        header,
        target,
        axis0,
        channels,
        chan_start,
        chan_count,
        row_bytes,
        by_cube,
        ..
    } = plan;
    for (cube_idx, mut cube_rows) in by_cube {
        read_cube_packed_bools(
            path,
            seq_nr,
            &header,
            target,
            &header.cubes[cube_idx],
            [axis0, channels],
            (chan_start, chan_count),
            row_bytes,
            &mut cube_rows,
            output,
            session,
        )?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn read_cube_packed_bools(
    path: &Path,
    seq_nr: u32,
    header: &TiledStManHeader,
    target: usize,
    cube: &TsmCubeInfo,
    [axis0, channels]: [usize; 2],
    (chan_start, chan_count): (usize, usize),
    row_bytes: usize,
    cube_rows: &mut [(usize, usize)],
    output: &mut [u8],
    session: &mut TileReadSession,
) -> Result<(), StorageError> {
    let [_, t_chan, t_row] = [cube.tile_shape[0], cube.tile_shape[1], cube.tile_shape[2]];
    let chan_tiles = channels.div_ceil(t_chan);
    let chan_end = chan_start + chan_count;
    let first_chan_tile = chan_start / t_chan;
    let last_chan_tile = (chan_end - 1) / t_chan;
    let (bucket_size, col_offsets) = compute_tile_layout(&header.col_data_types, &cube.tile_shape);
    let col_offset = col_offsets[target];
    let (file, scratch) = session.packed_file(path, seq_nr, cube.file_seq_nr as u32)?;
    if !cube_rows.windows(2).all(|w| w[0].1 < w[1].1) {
        cube_rows.sort_unstable_by_key(|&(_, pos)| pos);
    }
    let tile_row_stride = (t_chan * axis0) / 8;
    let mut start = 0usize;
    while start < cube_rows.len() {
        let row_tile = cube_rows[start].1 / t_row;
        let mut end = start + 1;
        while end < cube_rows.len() && cube_rows[end].1 / t_row == row_tile {
            end += 1;
        }
        let tile_rows = &cube_rows[start..end];
        for chan_tile in first_chan_tile..=last_chan_tile {
            let tile_idx = row_tile * chan_tiles + chan_tile;
            let tile_base = cube.file_offset as u64 + (tile_idx * bucket_size + col_offset) as u64;
            let ch_lo = chan_tile * t_chan;
            let overlap_lo = ch_lo.max(chan_start);
            let overlap_hi = (ch_lo + t_chan).min(chan_end);
            let src_chan_off = ((overlap_lo - ch_lo) * axis0) / 8;
            let chunk_bytes = ((overlap_hi - overlap_lo) * axis0) / 8;
            let dst_chan_off = ((overlap_lo - chan_start) * axis0) / 8;
            if first_chan_tile == last_chan_tile
                && tile_row_stride == row_bytes
                && src_chan_off == 0
                && dst_chan_off == 0
                && chunk_bytes == row_bytes
                && tile_rows
                    .windows(2)
                    .all(|w| w[1].0 == w[0].0 + 1 && w[1].1 == w[0].1 + 1)
            {
                let first_local = tile_rows[0].1 % t_row;
                let out_start = tile_rows[0].0 * row_bytes;
                let byte_len = tile_rows.len() * row_bytes;
                file.read_exact_at_or_seek(
                    &mut output[out_start..out_start + byte_len],
                    tile_base + (first_local * tile_row_stride) as u64,
                )?;
                continue;
            }
            copy_tile_rows_packed(
                file,
                scratch,
                tile_base,
                t_row,
                tile_row_stride,
                src_chan_off,
                chunk_bytes,
                dst_chan_off,
                row_bytes,
                tile_rows,
                output,
            )?;
        }
        start = end;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn copy_tile_rows_packed(
    file: &mut DataFile,
    scratch: &mut Vec<u8>,
    tile_base: u64,
    t_row: usize,
    src_row_stride: usize,
    src_chan_off: usize,
    chunk_bytes: usize,
    dst_chan_off: usize,
    dst_row_bytes: usize,
    tile_rows: &[(usize, usize)],
    output: &mut [u8],
) -> Result<(), StorageError> {
    // All positions are sorted and in one tile. Only the file offset needs
    // a tile-local row number. Differences are the same in cube coordinates.
    let max_span_rows = (MAX_PACKED_SPAN_BYTES / src_row_stride).max(1);
    // A checksummed MultiFile verifies entire blocks per read. Splitting
    // a block would repeat that work even for a one-byte channel window.
    let max_step = match file {
        DataFile::Packed(member) if member.has_checksums() => usize::MAX,
        _ => 1 + MAX_PACKED_GAP_BYTES / src_row_stride,
    };
    let mut i = 0usize;
    while i < tile_rows.len() {
        let first = tile_rows[i].1;
        let mut last = first;
        let mut j = i + 1;
        while j < tile_rows.len() {
            let next = tile_rows[j].1;
            if next - first >= max_span_rows || next - last > max_step {
                break;
            }
            last = next;
            j += 1;
        }
        let span_bytes = (last - first) * src_row_stride + chunk_bytes;
        let offset = tile_base + ((first % t_row) * src_row_stride + src_chan_off) as u64;
        if scratch.len() < span_bytes {
            scratch.resize(span_bytes, 0);
        }
        let buf = &mut scratch[..span_bytes];
        file.read_exact_at_or_seek(buf, offset)?;
        for &(out_idx, pos) in &tile_rows[i..j] {
            let src_off = (pos - first) * src_row_stride;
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

    fn assert_channel_range_matches(
        table: &Table,
        rows: &[usize],
        chan_start: usize,
        chan_count: usize,
        session: &mut crate::TileReadSession,
    ) {
        let acc = table.column_accessor("FLAG").unwrap();
        let packed = acc
            .read_packed_bool_bits_channel_range_uncached_with_session(
                rows, chan_start, chan_count, session,
            )
            .unwrap()
            .expect("expected byte-aligned channel range to read packed");
        let Some(crate::SelectedArray2DCells::Bool(expected)) = acc
            .array_cells_2d_channel_range_typed_uncached(rows, chan_start, chan_count)
            .unwrap()
        else {
            panic!("expected SelectedArray2DCells::Bool");
        };
        let axis0 = expected.axis0_count();
        assert_eq!(packed.shape(), [axis0, chan_count, rows.len()]);
        let expected_vals = expected.values(); // [chan][row][axis0]
        let mut row_unpacked = vec![false; axis0 * chan_count];
        for slot in 0..rows.len() {
            packed.unpack_row_into(slot, &mut row_unpacked);
            for ch in 0..chan_count {
                let mut any_expected = false;
                for c in 0..axis0 {
                    let exp = expected_vals[(ch * rows.len() + slot) * axis0 + c];
                    any_expected |= exp;
                    assert_eq!(
                        packed.is_flagged(slot, c, ch),
                        exp,
                        "is_flagged mismatch row_slot={slot} c={c} ch={ch} range={chan_start}..{}",
                        chan_start + chan_count
                    );
                    assert_eq!(row_unpacked[ch * axis0 + c], exp);
                }
                assert_eq!(packed.channel_any_flagged(slot, ch), any_expected);
            }
        }
        let mut filled = vec![0u8; rows.len() * packed.row_bytes()];
        let shape = acc
            .fill_packed_bool_bits_channel_range_uncached_with_session(
                rows,
                chan_start,
                chan_count,
                &mut filled,
                session,
            )
            .unwrap()
            .expect("fill should succeed");
        assert_eq!(shape.row_count, rows.len());
        assert_eq!(shape.axis0_count, axis0);
        assert_eq!(shape.channel_count, chan_count);
        assert_eq!(filled.as_slice(), packed.bytes());
        // Wrong buffer size must cleanly return Ok(None).
        let mut wrong = vec![0u8; filled.len().saturating_sub(1)];
        assert!(
            acc.fill_packed_bool_bits_channel_range_uncached_with_session(
                rows, chan_start, chan_count, &mut wrong, session
            )
            .unwrap()
            .is_none()
        );
    }

    #[test]
    fn sparse_packed_flag_windows_skip_large_gaps_in_each_row_tile() {
        let (_dir, path) = make_flag_table([4, 1024], [4, 1024, 256], 512);
        let rows = [511, 0, 255, 256, 1, 255, 510, 254];
        for multifile in [false, true] {
            if multifile {
                Table::pack_staged_multifile(&path, 4096).unwrap();
            }
            let table = Table::open(TableOptions::new(&path)).unwrap();
            let mut session = crate::TileReadSession::new();
            assert_channel_range_matches(&table, &rows, 8, 128, &mut session);
            // Each cluster spans at most two neighboring 512-byte rows, ending
            // with just the requested 64-byte slice of the last row.
            assert!(session.packed_scratch.len() <= 512 + 64);
        }
    }

    #[test]
    fn packed_bool_channel_range_aligned_padded_split_and_unaligned_fallback() {
        let mut session = crate::TileReadSession::new();
        // Padded channel tile (t_chan = 16 > channels = 8) with 4 pols.
        {
            let (_dir, path) = make_flag_table([4, 8], [4, 16, 3], 6);
            let table = Table::open(TableOptions::new(&path)).unwrap();
            let acc = table.column_accessor("FLAG").unwrap();
            for rows in [
                vec![0, 1, 2, 3, 4, 5],
                vec![0, 1, 2],
                vec![4, 5],
                vec![5, 2, 0, 4, 1, 3],
                vec![0, 0, 2, 5, 5],
            ] {
                for (start, count) in [(0, 8), (0, 2), (2, 4), (4, 4), (6, 2)] {
                    assert_channel_range_matches(&table, &rows, start, count, &mut session);
                }
            }
            // Unaligned start/count, empty, and out-of-range cleanly fall back (Ok(None)).
            for (start, count) in [(1, 2), (0, 1), (2, 3), (0, 0), (6, 4)] {
                assert!(
                    acc.read_packed_bool_bits_channel_range_uncached_with_session(
                        &[0, 1],
                        start,
                        count,
                        &mut session
                    )
                    .unwrap()
                    .is_none(),
                    "expected Ok(None) for ({start}, {count})"
                );
            }
        }
        // Split channel tiles (4-pol, t_chan = 6 across 20 channels -> 4 tiles, padded end).
        {
            let (_dir, path) = make_flag_table([4, 20], [4, 6, 3], 9);
            let table = Table::open(TableOptions::new(&path)).unwrap();
            let acc = table.column_accessor("FLAG").unwrap();
            for rows in [
                (0..9).collect::<Vec<_>>(),
                vec![0, 3, 6, 8],
                vec![8, 7, 2, 0, 2],
            ] {
                for (start, count) in [(0, 20), (4, 10), (2, 16), (6, 6), (12, 8), (18, 2)] {
                    assert_channel_range_matches(&table, &rows, start, count, &mut session);
                }
            }
            for (start, count) in [(1, 4), (4, 3)] {
                assert!(
                    acc.read_packed_bool_bits_channel_range_uncached_with_session(
                        &[0, 1],
                        start,
                        count,
                        &mut session
                    )
                    .unwrap()
                    .is_none()
                );
            }
        }
        // 2-pol (4-channel byte alignment) and 1-pol (8-channel byte alignment).
        {
            let (_dir, path) = make_flag_table([2, 16], [2, 8, 3], 7);
            let table = Table::open(TableOptions::new(&path)).unwrap();
            let acc = table.column_accessor("FLAG").unwrap();
            for (start, count) in [(0, 16), (4, 8), (8, 4), (12, 4)] {
                assert_channel_range_matches(&table, &[0, 2, 4, 6], start, count, &mut session);
            }
            for (start, count) in [(2, 4), (4, 2)] {
                assert!(
                    acc.read_packed_bool_bits_channel_range_uncached_with_session(
                        &[0, 1],
                        start,
                        count,
                        &mut session
                    )
                    .unwrap()
                    .is_none()
                );
            }
        }
        {
            let (_dir, path) = make_flag_table([1, 24], [1, 8, 3], 7);
            let table = Table::open(TableOptions::new(&path)).unwrap();
            let acc = table.column_accessor("FLAG").unwrap();
            for (start, count) in [(0, 24), (8, 8), (8, 16)] {
                assert_channel_range_matches(&table, &[0, 1, 5, 6], start, count, &mut session);
            }
            for (start, count) in [(4, 8), (8, 4)] {
                assert!(
                    acc.read_packed_bool_bits_channel_range_uncached_with_session(
                        &[0, 1],
                        start,
                        count,
                        &mut session
                    )
                    .unwrap()
                    .is_none()
                );
            }
        }
    }

    #[test]
    fn packed_bool_multifile_and_session_reuse_match_unpacked() {
        for (shape, tile) in [([4, 16], [4, 32, 3]), ([4, 16], [4, 4, 3])] {
            let (_dir, path) = make_flag_table(shape, tile, 10);
            Table::pack_staged_multifile(&path, 4096).unwrap();
            assert!(path.join("table.mf").is_file());
            assert!(!path.join("table.f0_TSM0").exists());

            let table = Table::open(TableOptions::new(&path)).unwrap();
            let acc = table.column_accessor("FLAG").unwrap();
            let mut session = crate::TileReadSession::new();
            // Interleave streamed read + packed full read + packed channel-range read
            // on the SAME persistent TileReadSession to ensure file_position is preserved.
            let mut streamed = Vec::new();
            acc.fill_array_cells_2d_channel_range_typed_uncached_with_session(
                &[0, 1, 2, 3],
                0,
                16,
                crate::SelectedArray2DCellsMut::RowChannelBool(&mut streamed),
                &mut session,
            )
            .unwrap()
            .unwrap();
            let full = acc
                .read_packed_bool_bits_uncached_with_session(&[0, 1, 2, 3, 5, 8, 9], &mut session)
                .unwrap()
                .expect("MultiFile packed read must succeed");
            assert_eq!(session.files.len(), 1);
            let mut row_buf = vec![false; 64];
            for slot in 0..4 {
                full.unpack_row_into(slot, &mut row_buf);
                assert_eq!(&row_buf, &streamed[slot * 64..(slot + 1) * 64]);
            }
            assert_channel_range_matches(&table, &[1, 4, 7, 9], 4, 8, &mut session);
            // Streamed read again on the same session after packed reads.
            let mut streamed2 = Vec::new();
            acc.fill_array_cells_2d_channel_range_typed_uncached_with_session(
                &[4, 5, 6, 7],
                0,
                16,
                crate::SelectedArray2DCellsMut::RowChannelBool(&mut streamed2),
                &mut session,
            )
            .unwrap()
            .unwrap();
            let full2 = acc
                .read_packed_bool_bits_uncached_with_session(&[4, 5, 6, 7], &mut session)
                .unwrap()
                .unwrap();
            for slot in 0..4 {
                full2.unpack_row_into(slot, &mut row_buf);
                assert_eq!(&row_buf, &streamed2[slot * 64..(slot + 1) * 64]);
            }
        }
    }

    #[test]
    fn packed_bool_bits_2d_helpers_cover_words_tails_and_ranges() {
        // Test 4-pol x 36ch (144 bits = 18 bytes: 2 full u64 words + 2 tail bytes).
        let axis0 = 4;
        let nchan = 36;
        let row_bytes = (axis0 * nchan) / 8;
        // Row 0: all flagged (0xFF)
        // Row 1: all clear (0x00)
        // Row 2: all flagged except one bit at ch=35, corr=3 (last bit)
        // Row 3: mixed pattern with single clear bit inside word 0, word 1, and tail
        let mut bytes = Vec::new();
        bytes.extend(vec![0xFFu8; row_bytes]);
        bytes.extend(vec![0x00u8; row_bytes]);
        let mut r2 = vec![0xFFu8; row_bytes];
        r2[row_bytes - 1] &= !(1u8 << 7);
        bytes.extend(&r2);
        let mut r3 = vec![0xFFu8; row_bytes];
        // Clear ch=1, corr=2 -> bit = 1*4 + 2 = 6 (byte 0, bit 6)
        r3[0] &= !(1u8 << 6);
        // Clear ch=17, corr=0 -> bit = 17*4 = 68 (byte 8, bit 4)
        r3[8] &= !(1u8 << 4);
        // Clear ch=33, corr=1 -> bit = 33*4 + 1 = 133 (byte 16, bit 5)
        r3[16] &= !(1u8 << 5);
        bytes.extend(&r3);

        let packed = crate::PackedBoolBits2D::new([axis0, nchan, 4], row_bytes, bytes);
        assert!(!packed.any_clear_in_row(0));
        assert!(packed.any_clear_in_row(1));
        assert!(packed.any_clear_in_row(2));
        assert!(!packed.any_clear_in_chan_range(2, 0..35));
        assert!(packed.any_clear_in_chan_range(2, 35..36));
        assert!(packed.any_clear_in_chan_range(2, 30..40)); // clamps end
        assert!(!packed.any_clear_in_chan_range(2, 10..10)); // empty range
        assert!(!packed.any_clear_in_chan_range(3, 0..1));
        assert!(packed.any_clear_in_chan_range(3, 1..2));
        assert!(!packed.any_clear_in_chan_range(3, 2..17));
        assert!(packed.any_clear_in_chan_range(3, 16..18));
        assert!(!packed.any_clear_in_chan_range(3, 18..33));
        assert!(packed.any_clear_in_chan_range(3, 33..34));
        assert!(!packed.any_clear_in_chan_range(3, 34..36));

        // Verify unpack_row_into + is_flagged + channel_any_flagged for all 4 rows.
        let mut dst = vec![false; axis0 * nchan];
        for slot in 0..4 {
            packed.unpack_row_into(slot, &mut dst);
            let ref_bools = unpack_row(packed.row(slot), axis0 * nchan);
            assert_eq!(dst, ref_bools);
            for ch in 0..nchan {
                let mut any = false;
                for c in 0..axis0 {
                    let v = ref_bools[ch * axis0 + c];
                    any |= v;
                    assert_eq!(packed.is_flagged(slot, c, ch), v);
                }
                assert_eq!(packed.channel_any_flagged(slot, ch), any);
            }
        }

        // Also test axis0 = 1, 2, 3 channel_any_flagged and single-byte sub-range any_clear.
        for a0 in [1usize, 2, 3] {
            let nc = 8;
            let rb = a0; // a0 * 8 / 8 = a0 bytes
            let mut b = vec![0xFFu8; rb];
            // Clear channel 3, pol (a0 - 1)
            let clear_bit = 3 * a0 + (a0 - 1);
            b[clear_bit >> 3] &= !(1u8 << (clear_bit & 7));
            let p = crate::PackedBoolBits2D::new([a0, nc, 1], rb, b);
            assert!(!p.any_clear_in_chan_range(0, 0..3));
            assert!(p.any_clear_in_chan_range(0, 3..4));
            assert!(!p.any_clear_in_chan_range(0, 4..8));
            // Single-channel row with all pols cleared at ch=5
            let mut b2 = vec![0u8; rb];
            let set_bit = 5 * a0;
            b2[set_bit >> 3] |= 1u8 << (set_bit & 7);
            let p2 = crate::PackedBoolBits2D::new([a0, nc, 1], rb, b2);
            for ch in 0..nc {
                assert_eq!(p2.channel_any_flagged(0, ch), ch == 5);
            }
        }
    }
}
