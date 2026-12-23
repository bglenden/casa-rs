// SPDX-License-Identifier: LGPL-3.0-or-later
//! Private, invocation-local scratch for selected-row array updates.

use std::io::{self, BufReader, BufWriter, Read, Seek, Write};

pub(super) const SPOOL_BUFFER_BYTES: usize = 64 * 1024;
const SINGLE_MS_SPOOL_BUFFER_BYTES: usize = 4 * 1024 * 1024;
const CHUNK_BYTES: usize = 256 * 1024;

const TAG_ARRAYS: u8 = 0;
const TAG_COMPLEX32_GRID: u8 = 1;
const TAG_FLOAT32_GRID: u8 = 2;
const TAG_BOOL_GRID: u8 = 3;
const TAG_FLOAT32_VEC1D: u8 = 4;
const TAG_BOOL_PACKED_GRID: u8 = 5;
const TAG_UNCHANGED: u8 = 6;
const TAG_BOOL_CONSTANT: u8 = 7;
const TAG_BOOL_ROW_CONSTANTS: u8 = 8;
const TAG_COMPLEX32_CONSTANT: u8 = 9;

#[cfg(target_endian = "little")]
const _: () = {
    assert!(std::mem::size_of::<Complex32>() == 8);
    assert!(std::mem::offset_of!(Complex32, re) == 0);
    assert!(std::mem::offset_of!(Complex32, im) == 4);
};

const BOOL_UNPACK_LUT: [[bool; 8]; 256] = {
    let mut table = [[false; 8]; 256];
    let mut byte = 0usize;
    while byte < 256 {
        let mut bit = 0usize;
        while bit < 8 {
            table[byte][bit] = ((byte >> bit) & 1) != 0;
            bit += 1;
        }
        byte += 1;
    }
    table
};

use super::*;

/// Pack row-major `[row][channel][corr]` booleans into casacore's 1-bit
/// LSB-first `BoolPackedGrid` layout (`row_bytes = ceil((n_corr * n_chan) / 8)`
/// per row). Returns `row_bytes`.
pub(in crate::execute) fn pack_bool_grid_rows(
    cell_shape: [usize; 2],
    flags: &[bool],
    out: &mut Vec<u8>,
) -> usize {
    let cell_elems = cell_shape[0].saturating_mul(cell_shape[1]);
    let row_bytes = cell_elems.div_ceil(8);
    if cell_elems == 0 || flags.is_empty() {
        out.clear();
        return row_bytes;
    }
    let row_count = flags.len() / cell_elems;
    debug_assert_eq!(flags.len(), row_count * cell_elems);
    out.resize(row_count * row_bytes, 0);
    for (row_idx, row_flags) in flags.chunks_exact(cell_elems).enumerate() {
        let dst = &mut out[row_idx * row_bytes..(row_idx + 1) * row_bytes];
        pack_bools_into_slice(row_flags, dst);
    }
    row_bytes
}

fn pack_bools_into_slice(bits: &[bool], dst: &mut [u8]) {
    let (chunks, rem) = bits.as_chunks::<8>();
    for (out_byte, chunk) in dst[..chunks.len()].iter_mut().zip(chunks) {
        *out_byte = u8::from(chunk[0])
            | (u8::from(chunk[1]) << 1)
            | (u8::from(chunk[2]) << 2)
            | (u8::from(chunk[3]) << 3)
            | (u8::from(chunk[4]) << 4)
            | (u8::from(chunk[5]) << 5)
            | (u8::from(chunk[6]) << 6)
            | (u8::from(chunk[7]) << 7);
    }
    if !rem.is_empty() {
        let mut last = 0u8;
        for (bit, &val) in rem.iter().enumerate() {
            if val {
                last |= 1u8 << bit;
            }
        }
        dst[chunks.len()] = last;
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct SpoolChunkMeta {
    row_count: usize,
    unchanged_mask: u64,
    spilled: bool,
    all_unchanged: bool,
}

fn batch_unchanged_mask(columns: &[MeasurementSetMutationColumnBatch]) -> (u64, bool) {
    let mut mask = 0u64;
    let mut all_unchanged = true;
    for (idx, col) in columns.iter().enumerate() {
        if matches!(col.values, MeasurementSetMutationColumnValues::Unchanged) {
            if idx < 64 {
                mask |= 1u64 << idx;
            }
        } else {
            all_unchanged = false;
        }
    }
    (mask, all_unchanged)
}

/// Retain the first bounded batch as-is. Larger selections spill only the
/// subsequent calculated cells, in replay order, to an anonymous file.
/// Batches whose columns are all [`MeasurementSetMutationColumnValues::Unchanged`]
/// are tracked in metadata without allocating or touching disk.
#[derive(Default)]
pub(in crate::execute) struct StagedRows {
    first: Option<MeasurementSetMutationBatch>,
    spill: Option<BufWriter<File>>,
    spill_dir: Option<PathBuf>,
    columns: Vec<String>,
    chunks: Vec<SpoolChunkMeta>,
    encode_scratch: Vec<u8>,
}

impl StagedRows {
    pub(in crate::execute) fn new(spill_dir: Option<PathBuf>) -> Self {
        Self {
            spill_dir,
            ..Self::default()
        }
    }

    pub(in crate::execute) fn push(
        &mut self,
        batch: MeasurementSetMutationBatch,
    ) -> io::Result<()> {
        let row_count = batch.row_indices.len();
        let (unchanged_mask, all_unchanged) = batch_unchanged_mask(&batch.columns);
        if self.chunks.is_empty() {
            self.columns = batch
                .columns
                .iter()
                .map(|column| column.name.clone())
                .collect();
            self.chunks.push(SpoolChunkMeta {
                row_count,
                unchanged_mask,
                spilled: false,
                all_unchanged,
            });
            if !all_unchanged {
                self.first = Some(batch);
            }
            return Ok(());
        }
        if all_unchanged {
            self.chunks.push(SpoolChunkMeta {
                row_count,
                unchanged_mask,
                spilled: false,
                all_unchanged: true,
            });
            return Ok(());
        }
        let writer = match &mut self.spill {
            Some(writer) => writer,
            slot @ None => {
                let (file, cap) = match &self.spill_dir {
                    Some(dir) => (tempfile::tempfile_in(dir)?, SPOOL_BUFFER_BYTES),
                    None => (tempfile::tempfile()?, SINGLE_MS_SPOOL_BUFFER_BYTES),
                };
                slot.insert(BufWriter::with_capacity(cap, file))
            }
        };
        let encode_scratch = &mut self.encode_scratch;
        for column in batch.columns {
            write_column_values(
                writer,
                &column.name,
                column.values,
                row_count,
                encode_scratch,
            )?;
        }
        self.chunks.push(SpoolChunkMeta {
            row_count,
            unchanged_mask,
            spilled: true,
            all_unchanged: false,
        });
        Ok(())
    }

    pub(in crate::execute) fn finish(self) -> io::Result<ReplayRows> {
        let cap = if self.spill_dir.is_some() {
            SPOOL_BUFFER_BYTES
        } else {
            SINGLE_MS_SPOOL_BUFFER_BYTES
        };
        let reader = self
            .spill
            .map(|writer| {
                let mut file = writer.into_inner().map_err(|error| error.into_error())?;
                file.rewind()?;
                Ok::<_, io::Error>(BufReader::with_capacity(cap, file))
            })
            .transpose()?;
        Ok(ReplayRows {
            first: self.first,
            reader,
            columns: self.columns,
            chunks: self.chunks,
            next_chunk: 0,
        })
    }
}

fn write_column_values(
    writer: &mut impl Write,
    name: &str,
    values: MeasurementSetMutationColumnValues,
    row_count: usize,
    encode_scratch: &mut Vec<u8>,
) -> io::Result<()> {
    match values {
        MeasurementSetMutationColumnValues::Arrays(values) => {
            writer.write_all(&[TAG_ARRAYS])?;
            for value in values {
                write_array(writer, name, value, encode_scratch)?;
            }
        }
        MeasurementSetMutationColumnValues::Complex32Grid { cell_shape, values } => {
            write_packed_2d_header(writer, TAG_COMPLEX32_GRID, cell_shape)?;
            write_complex32_slice(writer, &values, encode_scratch)?;
        }
        MeasurementSetMutationColumnValues::Float32Grid { cell_shape, values } => {
            write_packed_2d_header(writer, TAG_FLOAT32_GRID, cell_shape)?;
            write_f32_slice(writer, &values, encode_scratch)?;
        }
        MeasurementSetMutationColumnValues::BoolGrid { cell_shape, values } => {
            write_packed_2d_header(writer, TAG_BOOL_GRID, cell_shape)?;
            write_bool_bits(writer, &values, encode_scratch)?;
        }
        MeasurementSetMutationColumnValues::BoolPackedGrid {
            cell_shape,
            row_bytes,
            bytes,
        } => {
            write_packed_2d_header(writer, TAG_BOOL_PACKED_GRID, cell_shape)?;
            let rb = u32::try_from(row_bytes)
                .map_err(|_| invalid("staged packed bool row_bytes exceeds u32"))?;
            writer.write_all(&rb.to_le_bytes())?;
            writer.write_all(&bytes)?;
        }
        MeasurementSetMutationColumnValues::Float32Vec1D { cell_len, values } => {
            writer.write_all(&[TAG_FLOAT32_VEC1D])?;
            let dim = u32::try_from(cell_len)
                .map_err(|_| invalid("staged array dimension exceeds u32"))?;
            writer.write_all(&dim.to_le_bytes())?;
            write_f32_slice(writer, &values, encode_scratch)?;
        }
        MeasurementSetMutationColumnValues::Complex32Constant {
            cell_shape,
            value,
            row_count: count,
        } => {
            if count != row_count {
                return Err(invalid("staged constant row count mismatch"));
            }
            write_packed_2d_header(writer, TAG_COMPLEX32_CONSTANT, cell_shape)?;
            writer.write_all(&encode_complex32(value))?;
        }
        MeasurementSetMutationColumnValues::BoolConstant {
            cell_shape,
            value,
            row_count: count,
        } => {
            if count != row_count {
                return Err(invalid("staged bool constant row count mismatch"));
            }
            write_packed_2d_header(writer, TAG_BOOL_CONSTANT, cell_shape)?;
            writer.write_all(&[u8::from(value)])?;
        }
        MeasurementSetMutationColumnValues::BoolRowConstants {
            cell_shape,
            row_values,
        } => {
            if row_values.len() != row_count {
                return Err(invalid("staged bool row-constant count mismatch"));
            }
            write_packed_2d_header(writer, TAG_BOOL_ROW_CONSTANTS, cell_shape)?;
            write_bool_bits(writer, &row_values, encode_scratch)?;
        }
        MeasurementSetMutationColumnValues::Unchanged => {
            writer.write_all(&[TAG_UNCHANGED])?;
        }
        MeasurementSetMutationColumnValues::Scalars(_) => {
            return Err(invalid("expected staged array column"));
        }
    }
    Ok(())
}

pub(in crate::execute) struct ReplayRows {
    first: Option<MeasurementSetMutationBatch>,
    reader: Option<BufReader<File>>,
    columns: Vec<String>,
    chunks: Vec<SpoolChunkMeta>,
    next_chunk: usize,
}

impl ReplayRows {
    /// True iff at least one staged batch has a changed column to publish.
    pub(in crate::execute) fn has_any_changed_columns(&self) -> bool {
        !self.columns.is_empty() && (self.first.is_some() || self.reader.is_some())
    }

    /// Collect the exact row slices of every chunk emitted when
    /// `next_coalesced_batch` skips all-unchanged chunks.
    pub(in crate::execute) fn changed_selected_rows(&self, all_rows: &[usize]) -> Vec<usize> {
        let total_changed: usize = self
            .chunks
            .iter()
            .filter(|meta| !meta.all_unchanged)
            .map(|meta| meta.row_count)
            .sum();
        let mut selected = Vec::with_capacity(total_changed);
        let mut offset = 0usize;
        for meta in &self.chunks {
            let end = offset + meta.row_count;
            if !meta.all_unchanged {
                selected.extend_from_slice(&all_rows[offset..end]);
            }
            offset = end;
        }
        selected
    }

    /// Read the next maximal run of chunks that share the same `unchanged_mask`
    /// and fit within `max_rows`. When `skip_unchanged` is true, completely
    /// unchanged chunks are skipped in O(1) without allocating or reading disk;
    /// otherwise they are coalesced into synthetic `Unchanged` batches covering
    /// `all_rows` 1:1.
    pub(in crate::execute) fn next_coalesced_batch(
        &mut self,
        all_rows: &[usize],
        row_offset: &mut usize,
        max_rows: usize,
        skip_unchanged: bool,
    ) -> io::Result<Option<MeasurementSetMutationBatch>> {
        if skip_unchanged {
            while let Some(&meta) = self.chunks.get(self.next_chunk) {
                if meta.all_unchanged {
                    *row_offset += meta.row_count;
                    self.next_chunk += 1;
                    continue;
                }
                break;
            }
        }
        let Some(&first_meta) = self.chunks.get(self.next_chunk) else {
            return Ok(None);
        };
        if first_meta.all_unchanged {
            let start = *row_offset;
            let mut total_rows = first_meta.row_count;
            *row_offset += first_meta.row_count;
            self.next_chunk += 1;
            while let Some(&meta) = self.chunks.get(self.next_chunk) {
                if !meta.all_unchanged || total_rows + meta.row_count > max_rows {
                    break;
                }
                total_rows += meta.row_count;
                *row_offset += meta.row_count;
                self.next_chunk += 1;
            }
            let columns = self
                .columns
                .iter()
                .map(|name| MeasurementSetMutationColumnBatch {
                    name: name.clone(),
                    values: MeasurementSetMutationColumnValues::Unchanged,
                })
                .collect();
            return Ok(Some(MeasurementSetMutationBatch {
                row_indices: all_rows[start..start + total_rows].to_vec(),
                columns,
            }));
        }
        let base_mask = first_meta.unchanged_mask;
        let first_rows = &all_rows[*row_offset..*row_offset + first_meta.row_count];
        let mut batch = if self.next_chunk == 0
            && let Some(first) = self.first.take()
        {
            first
        } else {
            self.read_spill(first_rows)?
        };
        *row_offset += first_meta.row_count;
        self.next_chunk += 1;

        let mut extra_chunks = 0usize;
        let mut extra_rows = 0usize;
        for meta in &self.chunks[self.next_chunk..] {
            if !meta.spilled || meta.unchanged_mask != base_mask {
                break;
            }
            if batch.row_indices.len() + extra_rows + meta.row_count > max_rows {
                break;
            }
            extra_chunks += 1;
            extra_rows += meta.row_count;
        }
        if extra_chunks > 0 {
            batch.row_indices.reserve_exact(extra_rows);
            for column in &mut batch.columns {
                reserve_column_values(&mut column.values, extra_rows);
            }
            let mut scratch = vec![0u8; CHUNK_BYTES];
            for _ in 0..extra_chunks {
                let meta = self.chunks[self.next_chunk];
                let chunk_rows = &all_rows[*row_offset..*row_offset + meta.row_count];
                self.append_spill_into(chunk_rows, &mut batch, &mut scratch)?;
                *row_offset += meta.row_count;
                self.next_chunk += 1;
            }
        }
        Ok(Some(batch))
    }

    #[cfg(test)]
    pub(in crate::execute) fn read(
        &mut self,
        rows: &[usize],
        staging_batch_rows: usize,
    ) -> io::Result<MeasurementSetMutationBatch> {
        let mut chunks = rows.chunks(staging_batch_rows);
        let first = chunks.next().expect("replay has selected rows");
        let mut batch = match self.first.take() {
            Some(batch) => batch,
            None => self.read_spill(first)?,
        };
        let remaining_rows = rows.len().saturating_sub(first.len());
        if remaining_rows > 0 {
            batch.row_indices.reserve_exact(remaining_rows);
            for column in &mut batch.columns {
                reserve_column_values(&mut column.values, remaining_rows);
            }
            let mut scratch = vec![0u8; CHUNK_BYTES];
            for chunk in chunks {
                self.append_spill_into(chunk, &mut batch, &mut scratch)?;
            }
        }
        Ok(batch)
    }

    fn append_spill_into(
        &mut self,
        rows: &[usize],
        batch: &mut MeasurementSetMutationBatch,
        scratch: &mut [u8],
    ) -> io::Result<()> {
        let reader = self
            .reader
            .as_mut()
            .ok_or_else(|| invalid("missing staged data"))?;
        let row_count = rows.len();
        batch.row_indices.extend_from_slice(rows);
        for column in &mut batch.columns {
            append_tagged_column(reader, &column.name, &mut column.values, row_count, scratch)?;
        }
        Ok(())
    }

    fn read_spill(&mut self, rows: &[usize]) -> io::Result<MeasurementSetMutationBatch> {
        let reader = self
            .reader
            .as_mut()
            .ok_or_else(|| invalid("missing staged data"))?;
        let row_count = rows.len();
        let columns = self
            .columns
            .iter()
            .map(|name| {
                let mut tag = [0u8; 1];
                reader.read_exact(&mut tag)?;
                let values = read_tagged_column(reader, name, row_count, tag[0])?;
                Ok(MeasurementSetMutationColumnBatch {
                    name: name.clone(),
                    values,
                })
            })
            .collect::<io::Result<_>>()?;
        Ok(MeasurementSetMutationBatch {
            row_indices: rows.to_vec(),
            columns,
        })
    }
}

fn append_tagged_column(
    reader: &mut impl Read,
    name: &str,
    dst: &mut MeasurementSetMutationColumnValues,
    row_count: usize,
    scratch: &mut [u8],
) -> io::Result<()> {
    let mut tag = [0u8; 1];
    reader.read_exact(&mut tag)?;
    if matches!(
        tag[0],
        TAG_BOOL_GRID | TAG_BOOL_PACKED_GRID | TAG_BOOL_CONSTANT | TAG_BOOL_ROW_CONSTANTS
    ) {
        return append_bool_tagged_column(reader, name, dst, row_count, tag[0], scratch);
    }
    match (&mut *dst, tag[0]) {
        (MeasurementSetMutationColumnValues::Unchanged, TAG_UNCHANGED) => Ok(()),
        (
            MeasurementSetMutationColumnValues::Complex32Grid {
                cell_shape,
                values: dst_vals,
            },
            TAG_COMPLEX32_GRID,
        ) => {
            let shape = read_packed_2d_header(reader)?;
            let count = checked_grid_count(shape, row_count)?;
            if *cell_shape == shape {
                read_complex32_into(reader, count, Arc::make_mut(dst_vals), scratch)
            } else {
                let vals = read_complex32_vec(reader, count)?;
                merge_column_values(
                    dst,
                    MeasurementSetMutationColumnValues::Complex32Grid {
                        cell_shape: shape,
                        values: Arc::new(vals),
                    },
                )
            }
        }
        (
            MeasurementSetMutationColumnValues::Float32Grid {
                cell_shape,
                values: dst_vals,
            },
            TAG_FLOAT32_GRID,
        ) => {
            let shape = read_packed_2d_header(reader)?;
            let count = checked_grid_count(shape, row_count)?;
            if *cell_shape == shape {
                read_f32_into(reader, count, Arc::make_mut(dst_vals), scratch)
            } else {
                let vals = read_f32_vec(reader, count)?;
                merge_column_values(
                    dst,
                    MeasurementSetMutationColumnValues::Float32Grid {
                        cell_shape: shape,
                        values: Arc::new(vals),
                    },
                )
            }
        }
        (
            MeasurementSetMutationColumnValues::Float32Vec1D {
                cell_len,
                values: dst_vals,
            },
            TAG_FLOAT32_VEC1D,
        ) => {
            let shape_len = read_u32_le(reader)? as usize;
            let count = shape_len
                .checked_mul(row_count)
                .ok_or_else(|| invalid("staged array shape overflows"))?;
            if *cell_len == shape_len {
                read_f32_into(reader, count, Arc::make_mut(dst_vals), scratch)
            } else {
                let vals = read_f32_vec(reader, count)?;
                merge_column_values(
                    dst,
                    MeasurementSetMutationColumnValues::Float32Vec1D {
                        cell_len: shape_len,
                        values: Arc::new(vals),
                    },
                )
            }
        }
        (
            MeasurementSetMutationColumnValues::Complex32Constant {
                cell_shape,
                value,
                row_count: dst_rc,
            },
            TAG_COMPLEX32_CONSTANT,
        ) => {
            let shape = read_packed_2d_header(reader)?;
            let mut raw = [0u8; 8];
            reader.read_exact(&mut raw)?;
            let val = decode_complex32(raw);
            if *cell_shape == shape && *value == val {
                *dst_rc += row_count;
                Ok(())
            } else {
                merge_column_values(
                    dst,
                    MeasurementSetMutationColumnValues::Complex32Constant {
                        cell_shape: shape,
                        value: val,
                        row_count,
                    },
                )
            }
        }
        (_, tag_byte) => {
            let values = read_tagged_column(reader, name, row_count, tag_byte)?;
            merge_column_values(dst, values)
        }
    }
}

fn append_bool_tagged_column(
    reader: &mut impl Read,
    name: &str,
    dst: &mut MeasurementSetMutationColumnValues,
    row_count: usize,
    tag: u8,
    scratch: &mut [u8],
) -> io::Result<()> {
    match (&mut *dst, tag) {
        (
            MeasurementSetMutationColumnValues::BoolGrid {
                cell_shape,
                values: dst_vals,
            },
            TAG_BOOL_GRID,
        ) => {
            let shape = read_packed_2d_header(reader)?;
            let count = checked_grid_count(shape, row_count)?;
            if *cell_shape == shape {
                read_bool_bits_into(reader, count, Arc::make_mut(dst_vals), scratch)
            } else {
                let vals = read_bool_bits_vec(reader, count)?;
                merge_column_values(
                    dst,
                    MeasurementSetMutationColumnValues::BoolGrid {
                        cell_shape: shape,
                        values: Arc::new(vals),
                    },
                )
            }
        }
        (
            MeasurementSetMutationColumnValues::BoolPackedGrid {
                cell_shape,
                row_bytes,
                bytes: dst_bytes,
            },
            TAG_BOOL_PACKED_GRID,
        ) => {
            let shape = read_packed_2d_header(reader)?;
            let rb = read_u32_le(reader)? as usize;
            let byte_count = rb
                .checked_mul(row_count)
                .ok_or_else(|| invalid("staged packed bool byte count overflows"))?;
            if *cell_shape == shape && *row_bytes == rb {
                let out = Arc::make_mut(dst_bytes);
                out.try_reserve(byte_count).map_err(io::Error::other)?;
                let old = out.len();
                out.resize(old + byte_count, 0);
                reader.read_exact(&mut out[old..])
            } else {
                let mut bytes = vec![0u8; byte_count];
                reader.read_exact(&mut bytes)?;
                merge_column_values(
                    dst,
                    MeasurementSetMutationColumnValues::BoolPackedGrid {
                        cell_shape: shape,
                        row_bytes: rb,
                        bytes: Arc::new(bytes),
                    },
                )
            }
        }
        (
            MeasurementSetMutationColumnValues::BoolConstant {
                cell_shape,
                value,
                row_count: dst_rc,
            },
            TAG_BOOL_CONSTANT,
        ) => {
            let shape = read_packed_2d_header(reader)?;
            let mut flag = [0u8; 1];
            reader.read_exact(&mut flag)?;
            let val = flag[0] != 0;
            if *cell_shape == shape && *value == val {
                *dst_rc += row_count;
                Ok(())
            } else {
                merge_column_values(
                    dst,
                    MeasurementSetMutationColumnValues::BoolConstant {
                        cell_shape: shape,
                        value: val,
                        row_count,
                    },
                )
            }
        }
        (
            MeasurementSetMutationColumnValues::BoolRowConstants {
                cell_shape,
                row_values,
            },
            TAG_BOOL_ROW_CONSTANTS,
        ) => {
            let shape = read_packed_2d_header(reader)?;
            if *cell_shape == shape {
                read_bool_bits_into(reader, row_count, Arc::make_mut(row_values), scratch)
            } else {
                let vals = read_bool_bits_vec(reader, row_count)?;
                merge_column_values(
                    dst,
                    MeasurementSetMutationColumnValues::BoolRowConstants {
                        cell_shape: shape,
                        row_values: Arc::new(vals),
                    },
                )
            }
        }
        (_, tag_byte) => {
            let values = read_tagged_column(reader, name, row_count, tag_byte)?;
            merge_column_values(dst, values)
        }
    }
}

fn reserve_column_values(values: &mut MeasurementSetMutationColumnValues, extra_rows: usize) {
    match values {
        MeasurementSetMutationColumnValues::Arrays(arrays) => arrays.reserve_exact(extra_rows),
        MeasurementSetMutationColumnValues::Complex32Grid {
            cell_shape,
            values: vals,
        } => {
            if let Some(extra) = cell_shape[0]
                .checked_mul(cell_shape[1])
                .and_then(|c| c.checked_mul(extra_rows))
            {
                Arc::make_mut(vals).reserve_exact(extra);
            }
        }
        MeasurementSetMutationColumnValues::Float32Grid {
            cell_shape,
            values: vals,
        } => {
            if let Some(extra) = cell_shape[0]
                .checked_mul(cell_shape[1])
                .and_then(|c| c.checked_mul(extra_rows))
            {
                Arc::make_mut(vals).reserve_exact(extra);
            }
        }
        MeasurementSetMutationColumnValues::BoolGrid {
            cell_shape,
            values: vals,
        } => {
            if let Some(extra) = cell_shape[0]
                .checked_mul(cell_shape[1])
                .and_then(|c| c.checked_mul(extra_rows))
            {
                Arc::make_mut(vals).reserve_exact(extra);
            }
        }
        MeasurementSetMutationColumnValues::BoolPackedGrid {
            row_bytes, bytes, ..
        } => {
            if let Some(extra) = row_bytes.checked_mul(extra_rows) {
                Arc::make_mut(bytes).reserve_exact(extra);
            }
        }
        MeasurementSetMutationColumnValues::BoolRowConstants { row_values, .. } => {
            Arc::make_mut(row_values).reserve_exact(extra_rows);
        }
        MeasurementSetMutationColumnValues::Float32Vec1D {
            cell_len,
            values: vals,
        } => {
            if let Some(extra) = cell_len.checked_mul(extra_rows) {
                Arc::make_mut(vals).reserve_exact(extra);
            }
        }
        MeasurementSetMutationColumnValues::Complex32Constant { .. }
        | MeasurementSetMutationColumnValues::BoolConstant { .. }
        | MeasurementSetMutationColumnValues::Unchanged
        | MeasurementSetMutationColumnValues::Scalars(_) => {}
    }
}

fn read_tagged_column(
    reader: &mut impl Read,
    name: &str,
    row_count: usize,
    tag: u8,
) -> io::Result<MeasurementSetMutationColumnValues> {
    match tag {
        TAG_ARRAYS => {
            let values = (0..row_count)
                .map(|_| read_array(reader, name))
                .collect::<io::Result<Vec<_>>>()?;
            Ok(MeasurementSetMutationColumnValues::Arrays(values))
        }
        TAG_COMPLEX32_GRID => {
            let shape = read_packed_2d_header(reader)?;
            let count = checked_grid_count(shape, row_count)?;
            let vals = read_complex32_vec(reader, count)?;
            Ok(MeasurementSetMutationColumnValues::Complex32Grid {
                cell_shape: shape,
                values: Arc::new(vals),
            })
        }
        TAG_FLOAT32_GRID => {
            let shape = read_packed_2d_header(reader)?;
            let count = checked_grid_count(shape, row_count)?;
            let vals = read_f32_vec(reader, count)?;
            Ok(MeasurementSetMutationColumnValues::Float32Grid {
                cell_shape: shape,
                values: Arc::new(vals),
            })
        }
        TAG_BOOL_GRID => {
            let shape = read_packed_2d_header(reader)?;
            let count = checked_grid_count(shape, row_count)?;
            let vals = read_bool_bits_vec(reader, count)?;
            Ok(MeasurementSetMutationColumnValues::BoolGrid {
                cell_shape: shape,
                values: Arc::new(vals),
            })
        }
        TAG_BOOL_PACKED_GRID => {
            let shape = read_packed_2d_header(reader)?;
            let row_bytes = read_u32_le(reader)? as usize;
            let byte_count = row_bytes
                .checked_mul(row_count)
                .ok_or_else(|| invalid("staged packed bool byte count overflows"))?;
            let mut bytes = vec![0u8; byte_count];
            reader.read_exact(&mut bytes)?;
            Ok(MeasurementSetMutationColumnValues::BoolPackedGrid {
                cell_shape: shape,
                row_bytes,
                bytes: Arc::new(bytes),
            })
        }
        TAG_FLOAT32_VEC1D => {
            let cell_len = read_u32_le(reader)? as usize;
            let count = cell_len
                .checked_mul(row_count)
                .ok_or_else(|| invalid("staged array shape overflows"))?;
            let vals = read_f32_vec(reader, count)?;
            Ok(MeasurementSetMutationColumnValues::Float32Vec1D {
                cell_len,
                values: Arc::new(vals),
            })
        }
        TAG_UNCHANGED => Ok(MeasurementSetMutationColumnValues::Unchanged),
        TAG_BOOL_CONSTANT => {
            let shape = read_packed_2d_header(reader)?;
            let mut flag = [0u8; 1];
            reader.read_exact(&mut flag)?;
            Ok(MeasurementSetMutationColumnValues::BoolConstant {
                cell_shape: shape,
                value: flag[0] != 0,
                row_count,
            })
        }
        TAG_BOOL_ROW_CONSTANTS => {
            let shape = read_packed_2d_header(reader)?;
            let row_values = read_bool_bits_vec(reader, row_count)?;
            Ok(MeasurementSetMutationColumnValues::BoolRowConstants {
                cell_shape: shape,
                row_values: Arc::new(row_values),
            })
        }
        TAG_COMPLEX32_CONSTANT => {
            let shape = read_packed_2d_header(reader)?;
            let mut raw = [0u8; 8];
            reader.read_exact(&mut raw)?;
            Ok(MeasurementSetMutationColumnValues::Complex32Constant {
                cell_shape: shape,
                value: decode_complex32(raw),
                row_count,
            })
        }
        _ => Err(invalid("unexpected staged column tag")),
    }
}

fn merge_column_values(
    dst: &mut MeasurementSetMutationColumnValues,
    src: MeasurementSetMutationColumnValues,
) -> io::Result<()> {
    match (&mut *dst, src) {
        (
            MeasurementSetMutationColumnValues::Unchanged,
            MeasurementSetMutationColumnValues::Unchanged,
        ) => Ok(()),
        (MeasurementSetMutationColumnValues::Unchanged, _)
        | (_, MeasurementSetMutationColumnValues::Unchanged) => Err(invalid(
            "cannot coalesce Unchanged with changed staged batch",
        )),
        (
            MeasurementSetMutationColumnValues::Arrays(arrays),
            MeasurementSetMutationColumnValues::Arrays(next),
        ) => {
            arrays.extend(next);
            Ok(())
        }
        (
            MeasurementSetMutationColumnValues::Complex32Grid {
                cell_shape: a,
                values: dst_vals,
            },
            MeasurementSetMutationColumnValues::Complex32Grid {
                cell_shape: b,
                values: src_vals,
            },
        ) if *a == b => {
            Arc::make_mut(dst_vals).extend_from_slice(&src_vals);
            Ok(())
        }
        (
            MeasurementSetMutationColumnValues::Float32Grid {
                cell_shape: a,
                values: dst_vals,
            },
            MeasurementSetMutationColumnValues::Float32Grid {
                cell_shape: b,
                values: src_vals,
            },
        ) if *a == b => {
            Arc::make_mut(dst_vals).extend_from_slice(&src_vals);
            Ok(())
        }
        (
            MeasurementSetMutationColumnValues::BoolGrid {
                cell_shape: a,
                values: dst_vals,
            },
            MeasurementSetMutationColumnValues::BoolGrid {
                cell_shape: b,
                values: src_vals,
            },
        ) if *a == b => {
            Arc::make_mut(dst_vals).extend_from_slice(&src_vals);
            Ok(())
        }
        (
            MeasurementSetMutationColumnValues::BoolPackedGrid {
                cell_shape: a,
                row_bytes: ra,
                bytes: dst_bytes,
            },
            MeasurementSetMutationColumnValues::BoolPackedGrid {
                cell_shape: b,
                row_bytes: rb,
                bytes: src_bytes,
            },
        ) if *a == b && *ra == rb => {
            Arc::make_mut(dst_bytes).extend_from_slice(&src_bytes);
            Ok(())
        }
        (
            MeasurementSetMutationColumnValues::Float32Vec1D {
                cell_len: a,
                values: dst_vals,
            },
            MeasurementSetMutationColumnValues::Float32Vec1D {
                cell_len: b,
                values: src_vals,
            },
        ) if *a == b => {
            Arc::make_mut(dst_vals).extend_from_slice(&src_vals);
            Ok(())
        }
        (dst_slot, other) => {
            let prev = std::mem::replace(
                dst_slot,
                MeasurementSetMutationColumnValues::Arrays(Vec::new()),
            );
            let mut arrays = to_array_values(prev)?;
            arrays.extend(to_array_values(other)?);
            *dst_slot = MeasurementSetMutationColumnValues::Arrays(arrays);
            Ok(())
        }
    }
}

fn to_array_values(values: MeasurementSetMutationColumnValues) -> io::Result<Vec<ArrayValue>> {
    if let MeasurementSetMutationColumnValues::Arrays(arrays) = values {
        return Ok(arrays);
    }
    values
        .into_values()
        .into_iter()
        .map(|value| match value {
            Value::Array(array) => Ok(array),
            _ => Err(invalid("expected staged array column")),
        })
        .collect()
}

fn read_u32_le(reader: &mut impl Read) -> io::Result<u32> {
    let mut encoded = [0u8; 4];
    reader.read_exact(&mut encoded)?;
    Ok(u32::from_le_bytes(encoded))
}

fn write_packed_2d_header(writer: &mut impl Write, tag: u8, shape: [usize; 2]) -> io::Result<()> {
    let d0 = u32::try_from(shape[0]).map_err(|_| invalid("staged array dimension exceeds u32"))?;
    let d1 = u32::try_from(shape[1]).map_err(|_| invalid("staged array dimension exceeds u32"))?;
    let mut header = [0u8; 9];
    header[0] = tag;
    header[1..5].copy_from_slice(&d0.to_le_bytes());
    header[5..9].copy_from_slice(&d1.to_le_bytes());
    writer.write_all(&header)
}

fn read_packed_2d_header(reader: &mut impl Read) -> io::Result<[usize; 2]> {
    let mut header = [0u8; 8];
    reader.read_exact(&mut header)?;
    let d0 = u32::from_le_bytes([header[0], header[1], header[2], header[3]]) as usize;
    let d1 = u32::from_le_bytes([header[4], header[5], header[6], header[7]]) as usize;
    Ok([d0, d1])
}

fn checked_grid_count(shape: [usize; 2], rows: usize) -> io::Result<usize> {
    shape[0]
        .checked_mul(shape[1])
        .and_then(|cell| cell.checked_mul(rows))
        .ok_or_else(|| invalid("staged array shape overflows"))
}

fn encode_complex32(value: Complex32) -> [u8; 8] {
    let [a, b, c, d] = value.re.to_le_bytes();
    let [e, f, g, h] = value.im.to_le_bytes();
    [a, b, c, d, e, f, g, h]
}

fn decode_complex32([a, b, c, d, e, f, g, h]: [u8; 8]) -> Complex32 {
    Complex32::new(
        f32::from_le_bytes([a, b, c, d]),
        f32::from_le_bytes([e, f, g, h]),
    )
}

#[allow(clippy::ptr_arg)]
fn write_complex32_slice(
    writer: &mut impl Write,
    values: &[Complex32],
    #[allow(unused_variables)] scratch: &mut Vec<u8>,
) -> io::Result<()> {
    #[cfg(target_endian = "little")]
    {
        // SAFETY: compile-time assertions above verify `Complex32` is tightly
        // packed as `[re: f32, im: f32]` (8 bytes, no padding) on little-endian.
        let bytes = unsafe {
            std::slice::from_raw_parts(values.as_ptr().cast::<u8>(), std::mem::size_of_val(values))
        };
        writer.write_all(bytes)
    }
    #[cfg(not(target_endian = "little"))]
    {
        write_values(writer, values, scratch, encode_complex32)
    }
}

#[allow(clippy::ptr_arg)]
fn write_f32_slice(
    writer: &mut impl Write,
    values: &[f32],
    #[allow(unused_variables)] scratch: &mut Vec<u8>,
) -> io::Result<()> {
    #[cfg(target_endian = "little")]
    {
        // SAFETY: `f32` has no padding bits and native little-endian matches wire order.
        let bytes = unsafe {
            std::slice::from_raw_parts(values.as_ptr().cast::<u8>(), std::mem::size_of_val(values))
        };
        writer.write_all(bytes)
    }
    #[cfg(not(target_endian = "little"))]
    {
        write_values(writer, values, scratch, f32::to_le_bytes)
    }
}

fn read_complex32_into(
    reader: &mut impl Read,
    count: usize,
    dst: &mut Vec<Complex32>,
    #[allow(unused_variables)] scratch: &mut [u8],
) -> io::Result<()> {
    #[cfg(target_endian = "little")]
    {
        dst.try_reserve(count).map_err(io::Error::other)?;
        let old = dst.len();
        dst.resize(old + count, Complex32::default());
        let byte_len = count
            .checked_mul(8)
            .ok_or_else(|| invalid("staged complex32 byte count overflows"))?;
        // SAFETY: `dst[old..]` is initialized, tightly packed little-endian `(f32, f32)` pairs.
        let bytes = unsafe {
            std::slice::from_raw_parts_mut(dst[old..].as_mut_ptr().cast::<u8>(), byte_len)
        };
        reader.read_exact(bytes)
    }
    #[cfg(not(target_endian = "little"))]
    {
        read_values_into(reader, count, dst, scratch, decode_complex32)
    }
}

fn read_f32_into(
    reader: &mut impl Read,
    count: usize,
    dst: &mut Vec<f32>,
    #[allow(unused_variables)] scratch: &mut [u8],
) -> io::Result<()> {
    #[cfg(target_endian = "little")]
    {
        dst.try_reserve(count).map_err(io::Error::other)?;
        let old = dst.len();
        dst.resize(old + count, 0.0);
        let byte_len = count
            .checked_mul(4)
            .ok_or_else(|| invalid("staged f32 byte count overflows"))?;
        // SAFETY: `dst[old..]` is initialized little-endian `f32` elements.
        let bytes = unsafe {
            std::slice::from_raw_parts_mut(dst[old..].as_mut_ptr().cast::<u8>(), byte_len)
        };
        reader.read_exact(bytes)
    }
    #[cfg(not(target_endian = "little"))]
    {
        read_values_into(reader, count, dst, scratch, f32::from_le_bytes)
    }
}

fn read_complex32_vec(reader: &mut impl Read, count: usize) -> io::Result<Vec<Complex32>> {
    let mut cells = Vec::new();
    let mut scratch = Vec::new();
    #[cfg(not(target_endian = "little"))]
    {
        scratch.resize(CHUNK_BYTES, 0);
    }
    read_complex32_into(reader, count, &mut cells, &mut scratch)?;
    Ok(cells)
}

fn read_f32_vec(reader: &mut impl Read, count: usize) -> io::Result<Vec<f32>> {
    let mut cells = Vec::new();
    let mut scratch = Vec::new();
    #[cfg(not(target_endian = "little"))]
    {
        scratch.resize(CHUNK_BYTES, 0);
    }
    read_f32_into(reader, count, &mut cells, &mut scratch)?;
    Ok(cells)
}

fn write_bool_bits(
    writer: &mut impl Write,
    values: &[bool],
    scratch: &mut Vec<u8>,
) -> io::Result<()> {
    if values.is_empty() {
        return Ok(());
    }
    if scratch.len() < CHUNK_BYTES {
        scratch.resize(CHUNK_BYTES, 0);
    }
    let bits_per_chunk = CHUNK_BYTES * 8;
    for chunk in values.chunks(bits_per_chunk) {
        let byte_len = chunk.len().div_ceil(8);
        pack_bools_into_slice(chunk, &mut scratch[..byte_len]);
        writer.write_all(&scratch[..byte_len])?;
    }
    Ok(())
}

fn read_bool_bits_into(
    reader: &mut impl Read,
    mut count: usize,
    dst: &mut Vec<bool>,
    scratch: &mut [u8],
) -> io::Result<()> {
    if count == 0 {
        return Ok(());
    }
    dst.try_reserve(count).map_err(io::Error::other)?;
    let max_bytes = scratch.len().max(1);
    while count != 0 {
        let chunk_bits = count.min(max_bytes * 8);
        let chunk_bytes = chunk_bits.div_ceil(8);
        reader.read_exact(&mut scratch[..chunk_bytes])?;
        let full = chunk_bits / 8;
        for &byte in &scratch[..full] {
            dst.extend_from_slice(&BOOL_UNPACK_LUT[byte as usize]);
        }
        let rem = chunk_bits % 8;
        if rem != 0 {
            dst.extend_from_slice(&BOOL_UNPACK_LUT[scratch[full] as usize][..rem]);
        }
        count -= chunk_bits;
    }
    Ok(())
}

fn read_bool_bits_vec(reader: &mut impl Read, count: usize) -> io::Result<Vec<bool>> {
    let mut cells = Vec::new();
    cells.try_reserve_exact(count).map_err(io::Error::other)?;
    let mut scratch = vec![0u8; CHUNK_BYTES.min(count.div_ceil(8).max(1))];
    read_bool_bits_into(reader, count, &mut cells, &mut scratch)?;
    Ok(cells)
}

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

fn write_array(
    writer: &mut impl Write,
    name: &str,
    value: ArrayValue,
    scratch: &mut Vec<u8>,
) -> io::Result<()> {
    let rank = if name == "WEIGHT" { 1 } else { 2 };
    if value.shape().len() != rank {
        return Err(invalid("unexpected staged array rank"));
    }
    for &dim in value.shape() {
        let dim = u32::try_from(dim).map_err(|_| invalid("staged array dimension exceeds u32"))?;
        writer.write_all(&dim.to_le_bytes())?;
    }
    // Reverse the axes so a Fortran-ordered cell can be encoded without
    // copying. The read side restores its first-axis-fastest layout.
    match (name, value) {
        ("CORRECTED_DATA", ArrayValue::Complex32(array)) => {
            let array = array.reversed_axes();
            if let Some(slice) = array.as_slice() {
                write_complex32_slice(writer, slice, scratch)
            } else {
                write_complex32_slice(
                    writer,
                    array
                        .as_standard_layout()
                        .as_slice()
                        .expect("standard layout"),
                    scratch,
                )
            }
        }
        ("WEIGHT" | "WEIGHT_SPECTRUM", ArrayValue::Float32(array)) => {
            let array = array.reversed_axes();
            if let Some(slice) = array.as_slice() {
                write_f32_slice(writer, slice, scratch)
            } else {
                write_f32_slice(
                    writer,
                    array
                        .as_standard_layout()
                        .as_slice()
                        .expect("standard layout"),
                    scratch,
                )
            }
        }
        ("FLAG", ArrayValue::Bool(array)) => {
            let array = array.reversed_axes();
            if let Some(slice) = array.as_slice() {
                write_bool_bits(writer, slice, scratch)
            } else {
                write_bool_bits(
                    writer,
                    array
                        .as_standard_layout()
                        .as_slice()
                        .expect("standard layout"),
                    scratch,
                )
            }
        }
        _ => Err(invalid("unexpected staged array type")),
    }
}

#[cfg(not(target_endian = "little"))]
fn write_values<T: Copy, const N: usize>(
    writer: &mut impl Write,
    values: &[T],
    scratch: &mut Vec<u8>,
    encode: impl Fn(T) -> [u8; N],
) -> io::Result<()> {
    if scratch.len() < CHUNK_BYTES {
        scratch.resize(CHUNK_BYTES, 0);
    }
    let slots = scratch.as_chunks_mut::<N>().0;
    for chunk in values.chunks(slots.len()) {
        for (value, slot) in chunk.iter().zip(slots.iter_mut()) {
            *slot = encode(*value);
        }
        writer.write_all(slots[..chunk.len()].as_flattened())?;
    }
    Ok(())
}

fn read_array(reader: &mut impl Read, name: &str) -> io::Result<ArrayValue> {
    let mut shape = [0; 2];
    let shape = if name == "WEIGHT" {
        &mut shape[..1]
    } else {
        &mut shape[..]
    };
    for dim in &mut *shape {
        *dim = read_u32_le(reader)? as usize;
    }
    let count = shape
        .iter()
        .try_fold(1usize, |count, dim| count.checked_mul(*dim))
        .ok_or_else(|| invalid("staged array shape overflows"))?;
    match name {
        "CORRECTED_DATA" => {
            let cells = read_complex32_vec(reader, count)?;
            ArrayD::from_shape_vec(IxDyn(shape).f(), cells)
                .map(ArrayValue::Complex32)
                .map_err(io::Error::other)
        }
        "WEIGHT" | "WEIGHT_SPECTRUM" => {
            let cells = read_f32_vec(reader, count)?;
            ArrayD::from_shape_vec(IxDyn(shape).f(), cells)
                .map(ArrayValue::Float32)
                .map_err(io::Error::other)
        }
        "FLAG" => {
            let cells = read_bool_bits_vec(reader, count)?;
            ArrayD::from_shape_vec(IxDyn(shape).f(), cells)
                .map(ArrayValue::Bool)
                .map_err(io::Error::other)
        }
        _ => Err(invalid("unexpected staged column")),
    }
}

#[cfg(not(target_endian = "little"))]
fn read_values_into<T, const N: usize>(
    reader: &mut impl Read,
    mut count: usize,
    cells: &mut Vec<T>,
    encoded: &mut [u8],
    decode: impl Fn([u8; N]) -> T,
) -> io::Result<()> {
    cells.try_reserve(count).map_err(io::Error::other)?;
    let slots = encoded.as_chunks_mut::<N>().0;
    while count != 0 {
        let chunk = count.min(slots.len());
        reader.read_exact(slots[..chunk].as_flattened_mut())?;
        cells.extend(slots[..chunk].iter().copied().map(&decode));
        count -= chunk;
    }
    Ok(())
}

#[cfg(test)]
#[path = "spool_tests.rs"]
mod tests;
