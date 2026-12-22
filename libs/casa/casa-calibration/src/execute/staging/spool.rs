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

use super::*;

/// Retain the first bounded batch as-is. Larger selections spill only the
/// subsequent calculated cells, in replay order, to an anonymous file.
#[derive(Default)]
pub(in crate::execute) struct StagedRows {
    first: Option<MeasurementSetMutationBatch>,
    spill: Option<BufWriter<File>>,
    spill_dir: Option<PathBuf>,
    columns: Vec<String>,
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
        if self.first.is_none() {
            self.columns = batch
                .columns
                .iter()
                .map(|column| column.name.clone())
                .collect();
            self.first = Some(batch);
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
        let row_count = batch.row_indices.len();
        let encode_scratch = &mut self.encode_scratch;
        for column in batch.columns {
            match column.values {
                MeasurementSetMutationColumnValues::Arrays(values) => {
                    writer.write_all(&[TAG_ARRAYS])?;
                    for value in values {
                        write_array(writer, &column.name, value, encode_scratch)?;
                    }
                }
                MeasurementSetMutationColumnValues::Complex32Grid { cell_shape, values } => {
                    write_packed_2d_header(writer, TAG_COMPLEX32_GRID, cell_shape)?;
                    write_values(writer, &values, encode_scratch, encode_complex32)?;
                }
                MeasurementSetMutationColumnValues::Float32Grid { cell_shape, values } => {
                    write_packed_2d_header(writer, TAG_FLOAT32_GRID, cell_shape)?;
                    write_values(writer, &values, encode_scratch, f32::to_le_bytes)?;
                }
                MeasurementSetMutationColumnValues::BoolGrid { cell_shape, values } => {
                    write_packed_2d_header(writer, TAG_BOOL_GRID, cell_shape)?;
                    write_values(writer, &values, encode_scratch, |v| [u8::from(v)])?;
                }
                MeasurementSetMutationColumnValues::Float32Vec1D { cell_len, values } => {
                    writer.write_all(&[TAG_FLOAT32_VEC1D])?;
                    let dim = u32::try_from(cell_len)
                        .map_err(|_| invalid("staged array dimension exceeds u32"))?;
                    writer.write_all(&dim.to_le_bytes())?;
                    write_values(writer, &values, encode_scratch, f32::to_le_bytes)?;
                }
                MeasurementSetMutationColumnValues::Complex32Constant {
                    cell_shape,
                    value,
                    row_count: count,
                } => {
                    if count != row_count {
                        return Err(invalid("staged constant row count mismatch"));
                    }
                    let cell_elems = cell_shape[0]
                        .checked_mul(cell_shape[1])
                        .and_then(|c| c.checked_mul(count))
                        .ok_or_else(|| invalid("staged constant shape overflows"))?;
                    write_packed_2d_header(writer, TAG_COMPLEX32_GRID, cell_shape)?;
                    let repeated = vec![value; cell_elems];
                    write_values(writer, &repeated, encode_scratch, encode_complex32)?;
                }
                MeasurementSetMutationColumnValues::BoolConstant { .. }
                | MeasurementSetMutationColumnValues::BoolRowConstants { .. }
                | MeasurementSetMutationColumnValues::BoolPackedGrid { .. } => {
                    return Err(invalid(
                        "staged packed bool mutation is not supported by applycal spool",
                    ));
                }
                MeasurementSetMutationColumnValues::Scalars(_) => {
                    return Err(invalid("expected staged array column"));
                }
            }
        }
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
        })
    }
}

pub(in crate::execute) struct ReplayRows {
    first: Option<MeasurementSetMutationBatch>,
    reader: Option<BufReader<File>>,
    columns: Vec<String>,
}

impl ReplayRows {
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
            let mut tag = [0u8; 1];
            reader.read_exact(&mut tag)?;
            let name = &column.name;
            match (&mut column.values, tag[0]) {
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
                        read_values_into(
                            reader,
                            count,
                            Arc::make_mut(dst_vals),
                            scratch,
                            decode_complex32,
                        )?;
                    } else {
                        let vals = read_values_vec(reader, count, decode_complex32)?;
                        merge_column_values(
                            &mut column.values,
                            MeasurementSetMutationColumnValues::Complex32Grid {
                                cell_shape: shape,
                                values: Arc::new(vals),
                            },
                        )?;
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
                        read_values_into(
                            reader,
                            count,
                            Arc::make_mut(dst_vals),
                            scratch,
                            f32::from_le_bytes,
                        )?;
                    } else {
                        let vals = read_values_vec(reader, count, f32::from_le_bytes)?;
                        merge_column_values(
                            &mut column.values,
                            MeasurementSetMutationColumnValues::Float32Grid {
                                cell_shape: shape,
                                values: Arc::new(vals),
                            },
                        )?;
                    }
                }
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
                        read_values_into(
                            reader,
                            count,
                            Arc::make_mut(dst_vals),
                            scratch,
                            |[b]| b != 0,
                        )?;
                    } else {
                        let vals = read_values_vec(reader, count, |[b]| b != 0)?;
                        merge_column_values(
                            &mut column.values,
                            MeasurementSetMutationColumnValues::BoolGrid {
                                cell_shape: shape,
                                values: Arc::new(vals),
                            },
                        )?;
                    }
                }
                (
                    MeasurementSetMutationColumnValues::Float32Vec1D {
                        cell_len,
                        values: dst_vals,
                    },
                    TAG_FLOAT32_VEC1D,
                ) => {
                    let mut encoded = [0u8; 4];
                    reader.read_exact(&mut encoded)?;
                    let shape_len = u32::from_le_bytes(encoded) as usize;
                    let count = shape_len
                        .checked_mul(row_count)
                        .ok_or_else(|| invalid("staged array shape overflows"))?;
                    if *cell_len == shape_len {
                        read_values_into(
                            reader,
                            count,
                            Arc::make_mut(dst_vals),
                            scratch,
                            f32::from_le_bytes,
                        )?;
                    } else {
                        let vals = read_values_vec(reader, count, f32::from_le_bytes)?;
                        merge_column_values(
                            &mut column.values,
                            MeasurementSetMutationColumnValues::Float32Vec1D {
                                cell_len: shape_len,
                                values: Arc::new(vals),
                            },
                        )?;
                    }
                }
                (_, tag_byte) => {
                    let values = read_tagged_column(reader, name, row_count, tag_byte)?;
                    merge_column_values(&mut column.values, values)?;
                }
            }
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
        | MeasurementSetMutationColumnValues::BoolRowConstants { .. }
        | MeasurementSetMutationColumnValues::BoolPackedGrid { .. }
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
            let vals = read_values_vec(reader, count, decode_complex32)?;
            Ok(MeasurementSetMutationColumnValues::Complex32Grid {
                cell_shape: shape,
                values: Arc::new(vals),
            })
        }
        TAG_FLOAT32_GRID => {
            let shape = read_packed_2d_header(reader)?;
            let count = checked_grid_count(shape, row_count)?;
            let vals = read_values_vec(reader, count, f32::from_le_bytes)?;
            Ok(MeasurementSetMutationColumnValues::Float32Grid {
                cell_shape: shape,
                values: Arc::new(vals),
            })
        }
        TAG_BOOL_GRID => {
            let shape = read_packed_2d_header(reader)?;
            let count = checked_grid_count(shape, row_count)?;
            let vals = read_values_vec(reader, count, |[b]| b != 0)?;
            Ok(MeasurementSetMutationColumnValues::BoolGrid {
                cell_shape: shape,
                values: Arc::new(vals),
            })
        }
        TAG_FLOAT32_VEC1D => {
            let mut encoded = [0u8; 4];
            reader.read_exact(&mut encoded)?;
            let cell_len = u32::from_le_bytes(encoded) as usize;
            let count = cell_len
                .checked_mul(row_count)
                .ok_or_else(|| invalid("staged array shape overflows"))?;
            let vals = read_values_vec(reader, count, f32::from_le_bytes)?;
            Ok(MeasurementSetMutationColumnValues::Float32Vec1D {
                cell_len,
                values: Arc::new(vals),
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
                write_values(writer, slice, scratch, encode_complex32)
            } else {
                write_values(
                    writer,
                    array
                        .as_standard_layout()
                        .as_slice()
                        .expect("standard layout"),
                    scratch,
                    encode_complex32,
                )
            }
        }
        ("WEIGHT" | "WEIGHT_SPECTRUM", ArrayValue::Float32(array)) => {
            let array = array.reversed_axes();
            if let Some(slice) = array.as_slice() {
                write_values(writer, slice, scratch, f32::to_le_bytes)
            } else {
                write_values(
                    writer,
                    array
                        .as_standard_layout()
                        .as_slice()
                        .expect("standard layout"),
                    scratch,
                    f32::to_le_bytes,
                )
            }
        }
        ("FLAG", ArrayValue::Bool(array)) => {
            let array = array.reversed_axes();
            let encode = |value: bool| [u8::from(value)];
            if let Some(slice) = array.as_slice() {
                write_values(writer, slice, scratch, encode)
            } else {
                write_values(
                    writer,
                    array
                        .as_standard_layout()
                        .as_slice()
                        .expect("standard layout"),
                    scratch,
                    encode,
                )
            }
        }
        _ => Err(invalid("unexpected staged array type")),
    }
}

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
        let mut encoded = [0; 4];
        reader.read_exact(&mut encoded)?;
        *dim = u32::from_le_bytes(encoded) as usize;
    }
    match name {
        "CORRECTED_DATA" => read_values(reader, shape, decode_complex32).map(ArrayValue::Complex32),
        "WEIGHT" | "WEIGHT_SPECTRUM" => {
            read_values(reader, shape, f32::from_le_bytes).map(ArrayValue::Float32)
        }
        "FLAG" => read_values(reader, shape, |[value]| value != 0).map(ArrayValue::Bool),
        _ => Err(invalid("unexpected staged column")),
    }
}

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

fn read_values_vec<T, const N: usize>(
    reader: &mut impl Read,
    count: usize,
    decode: impl Fn([u8; N]) -> T,
) -> io::Result<Vec<T>> {
    let mut cells = Vec::new();
    cells.try_reserve_exact(count).map_err(io::Error::other)?;
    let mut encoded = vec![0u8; CHUNK_BYTES];
    read_values_into(reader, count, &mut cells, &mut encoded, decode)?;
    Ok(cells)
}

fn read_values<T, const N: usize>(
    reader: &mut impl Read,
    shape: &[usize],
    decode: impl Fn([u8; N]) -> T,
) -> io::Result<ArrayD<T>> {
    let count = shape
        .iter()
        .try_fold(1usize, |count, dim| count.checked_mul(*dim))
        .ok_or_else(|| invalid("staged array shape overflows"))?;
    let cells = read_values_vec(reader, count, decode)?;
    ArrayD::from_shape_vec(IxDyn(shape).f(), cells).map_err(io::Error::other)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use casa_ms::{
        MeasurementSetMutationBatch, MeasurementSetMutationColumnBatch,
        MeasurementSetMutationColumnValues,
    };
    use num_complex::Complex32;

    use super::StagedRows;

    #[test]
    fn staged_single_ms_spool_round_trips_packed_typed_batches_and_shape_change_fallback() {
        let rows_per_batch = 16usize;
        let mut staged = StagedRows::new(None);
        let mut all_rows = Vec::new();
        for b in 0..3usize {
            let row_indices: Vec<usize> = (b * rows_per_batch..(b + 1) * rows_per_batch).collect();
            all_rows.extend_from_slice(&row_indices);
            let c: Vec<Complex32> = row_indices
                .iter()
                .flat_map(|&r| {
                    (0..8).map(move |k| Complex32::new(r as f32 + k as f32 * 0.25, -(k as f32)))
                })
                .collect();
            let f: Vec<bool> = row_indices
                .iter()
                .flat_map(|&r| (0..8).map(move |k| (r + k) % 3 == 0))
                .collect();
            let ws: Vec<f32> = row_indices
                .iter()
                .flat_map(|&r| (0..8).map(move |k| 1.0 + r as f32 + k as f32 * 0.5))
                .collect();
            let wt: Vec<f32> = row_indices
                .iter()
                .flat_map(|&r| (0..2).map(move |k| 2.0 + r as f32 + k as f32))
                .collect();
            staged
                .push(MeasurementSetMutationBatch {
                    row_indices,
                    columns: vec![
                        MeasurementSetMutationColumnBatch {
                            name: "CORRECTED_DATA".into(),
                            values: MeasurementSetMutationColumnValues::Complex32Grid {
                                cell_shape: [2, 4],
                                values: Arc::new(c),
                            },
                        },
                        MeasurementSetMutationColumnBatch {
                            name: "FLAG".into(),
                            values: MeasurementSetMutationColumnValues::BoolGrid {
                                cell_shape: [2, 4],
                                values: Arc::new(f),
                            },
                        },
                        MeasurementSetMutationColumnBatch {
                            name: "WEIGHT_SPECTRUM".into(),
                            values: MeasurementSetMutationColumnValues::Float32Grid {
                                cell_shape: [2, 4],
                                values: Arc::new(ws),
                            },
                        },
                        MeasurementSetMutationColumnBatch {
                            name: "WEIGHT".into(),
                            values: MeasurementSetMutationColumnValues::Float32Vec1D {
                                cell_len: 2,
                                values: Arc::new(wt),
                            },
                        },
                    ],
                })
                .unwrap();
        }
        let mut replay = staged.finish().unwrap();
        let batch = replay.read(&all_rows, rows_per_batch).unwrap();
        assert_eq!(batch.row_indices, all_rows);
        let MeasurementSetMutationColumnValues::Complex32Grid {
            cell_shape: [2, 4],
            values: got_c,
        } = &batch.columns[0].values
        else {
            panic!("expected Complex32Grid");
        };
        let MeasurementSetMutationColumnValues::BoolGrid {
            cell_shape: [2, 4],
            values: got_f,
        } = &batch.columns[1].values
        else {
            panic!("expected BoolGrid");
        };
        let MeasurementSetMutationColumnValues::Float32Grid {
            cell_shape: [2, 4],
            values: got_ws,
        } = &batch.columns[2].values
        else {
            panic!("expected Float32Grid");
        };
        let MeasurementSetMutationColumnValues::Float32Vec1D {
            cell_len: 2,
            values: got_wt,
        } = &batch.columns[3].values
        else {
            panic!("expected Float32Vec1D");
        };
        assert_eq!(got_c.len(), 48 * 8);
        assert_eq!(got_f.len(), 48 * 8);
        assert_eq!(got_ws.len(), 48 * 8);
        assert_eq!(got_wt.len(), 48 * 2);
        assert_eq!(got_c[47 * 8 + 7], Complex32::new(47.0 + 7.0 * 0.25, -7.0));
        assert_eq!(got_f[47 * 8 + 1], (47 + 1) % 3 == 0);
        assert_eq!(got_ws[47 * 8 + 3], 1.0 + 47.0 + 3.0 * 0.5);
        assert_eq!(got_wt[47 * 2 + 1], 2.0 + 47.0 + 1.0);

        // Mixed shapes across spilled chunks fall back to Arrays cleanly.
        let mut mixed = StagedRows::new(None);
        mixed
            .push(MeasurementSetMutationBatch {
                row_indices: vec![0],
                columns: vec![MeasurementSetMutationColumnBatch {
                    name: "FLAG".into(),
                    values: MeasurementSetMutationColumnValues::BoolGrid {
                        cell_shape: [2, 2],
                        values: Arc::new(vec![true, false, true, false]),
                    },
                }],
            })
            .unwrap();
        mixed
            .push(MeasurementSetMutationBatch {
                row_indices: vec![1],
                columns: vec![MeasurementSetMutationColumnBatch {
                    name: "FLAG".into(),
                    values: MeasurementSetMutationColumnValues::BoolGrid {
                        cell_shape: [2, 3],
                        values: Arc::new(vec![false; 6]),
                    },
                }],
            })
            .unwrap();
        let mut replay = mixed.finish().unwrap();
        let merged = replay.read(&[0, 1], 1).unwrap();
        let MeasurementSetMutationColumnValues::Arrays(arrs) = &merged.columns[0].values else {
            panic!("expected Arrays fallback on shape change");
        };
        assert_eq!(arrs.len(), 2);
        assert_eq!(arrs[0].shape(), &[2, 2]);
        assert_eq!(arrs[1].shape(), &[2, 3]);
    }
}
