// SPDX-License-Identifier: LGPL-3.0-or-later
//! Selected cells and shapes from incremental buckets and indirect arrays.

use casa_core::{ArrayValue, Value};

use super::*;
use crate::storage::index_blocks::IndexBlock;
use crate::storage::stman_array_file::make_empty_array;

pub(crate) fn read_ism_array_column_shapes(
    path: &Path,
    columns: &[&ColumnDescContents],
    column: usize,
    rows: &[usize],
) -> Result<Option<Vec<Option<Vec<usize>>>>, StorageError> {
    if rows.is_empty() {
        return Ok(Some(Vec::new()));
    }
    let descriptor = array_descriptor(columns, column)?;
    if !descriptor.is_array {
        return Ok(None);
    }
    if !is_ism_indirect_array(descriptor) {
        if descriptor.shape.is_empty() {
            return Ok(None);
        }
        let shape = descriptor.shape.iter().map(|&size| size as usize).collect();
        return Ok(Some(vec![Some(shape); rows.len()]));
    }
    if rows.len() == 1 {
        return read_indirect_rows(path, column, rows, |reader, offset| {
            reader.read_shape_at(offset)
        })
        .map(Some);
    }
    let mut source = ArrayRows::open(path, columns.len(), column, true)?;
    rows.iter()
        .map(|&row| match source.indirect_cell(row)? {
            Some((reader, offset)) => reader.read_shape_at(offset),
            None => Ok(None),
        })
        .collect::<Result<Vec<_>, _>>()
        .map(Some)
}

pub(crate) fn read_ism_array_column_rows(
    path: &Path,
    columns: &[&ColumnDescContents],
    column: usize,
    rows: &[usize],
) -> Result<Option<Vec<Option<ArrayValue>>>, StorageError> {
    if rows.is_empty() {
        return Ok(Some(Vec::new()));
    }
    let descriptor = array_descriptor(columns, column)?;
    if !descriptor.is_array {
        return Ok(None);
    }
    let kind = CasacoreDataType::from_primitive_type(descriptor.require_primitive_type()?, false);
    if is_ism_indirect_array(descriptor) {
        let mut source = ArrayRows::open(path, columns.len(), column, true)?;
        let values = rows
            .iter()
            .map(|&row| match source.indirect_cell(row)? {
                Some((reader, offset)) => {
                    reader.read_array_at(offset, kind)?.map(array).transpose()
                }
                None => Ok(None),
            })
            .collect::<Result<Vec<_>, _>>()?;
        return Ok(Some(values));
    }

    let width = ism_element_size(kind);
    if width == 0 || descriptor.shape.is_empty() {
        return Ok(None);
    }
    let shape = descriptor
        .shape
        .iter()
        .map(|&size| size as usize)
        .collect::<Vec<_>>();
    let elements = shape.iter().try_fold(1usize, |count, &size| {
        count
            .checked_mul(size)
            .ok_or_else(|| invalid("array size overflow"))
    })?;
    let bytes = if kind == CasacoreDataType::TpBool {
        elements.div_ceil(8)
    } else {
        elements
            .checked_mul(width)
            .ok_or_else(|| invalid("array size overflow"))?
    };
    let mut source = ArrayRows::open(path, columns.len(), column, false)?;
    let big_endian = source.header.big_endian;
    rows.iter()
        .map(|&row| {
            let value = match source.payload(row)? {
                Some(payload) => decode_array_cell(
                    payload
                        .get(..bytes)
                        .ok_or_else(|| invalid("array cell exceeds bucket"))?,
                    kind,
                    elements,
                    &descriptor.shape,
                    big_endian,
                )?,
                None => make_empty_array(kind, &shape),
            };
            array(value).map(Some)
        })
        .collect::<Result<Vec<_>, _>>()
        .map(Some)
}

fn array_descriptor<'a>(
    columns: &[&'a ColumnDescContents],
    column: usize,
) -> Result<&'a ColumnDescContents, StorageError> {
    columns
        .get(column)
        .copied()
        .ok_or_else(|| invalid("array column index is out of range"))
}

fn array(value: Value) -> Result<ArrayValue, StorageError> {
    match value {
        Value::Array(value) => Ok(value),
        _ => Err(invalid("invalid array cell")),
    }
}

fn invalid(message: &str) -> StorageError {
    StorageError::FormatMismatch(format!("ISM {message}"))
}

struct ArrayRows {
    file: DataFile,
    header: IsmHeader,
    index: IsmIndex,
    column_count: usize,
    column: usize,
    bucket: Option<(u32, IsmBucket)>,
    array_path: PathBuf,
    indirect: Option<StManArrayFileReader>,
}

impl ArrayRows {
    fn open(
        path: &Path,
        column_count: usize,
        column: usize,
        indirect: bool,
    ) -> Result<Self, StorageError> {
        let mut file = DataFile::open(path)?;
        let header = parse_ism_header(&mut file)?;
        let index = parse_ism_index(&mut file, &header)?;
        let array_path = PathBuf::from(format!("{}i", path.display()));
        let indirect = (indirect && DataFile::is_file(&array_path))
            .then(|| StManArrayFileReader::open(&array_path, header.big_endian))
            .transpose()?;
        Ok(Self {
            file,
            header,
            index,
            column_count,
            column,
            bucket: None,
            array_path,
            indirect,
        })
    }

    fn payload(&mut self, row: usize) -> Result<Option<&[u8]>, StorageError> {
        let interval = self
            .index
            .rows
            .partition_point(|&start| start <= row as u64)
            .checked_sub(1)
            .filter(|&slot| slot < self.index.bucket_nrs.len())
            .ok_or_else(|| invalid(&format!("array row {row} is outside the index")))?;
        let number = self.index.bucket_nrs[interval];
        if self
            .bucket
            .as_ref()
            .is_none_or(|(cached, _)| *cached != number)
        {
            let bytes = read_ism_bucket(&mut self.file, &self.header, number)?;
            let bucket = parse_ism_bucket(&bytes, self.column_count, self.header.big_endian)?;
            self.bucket = Some((number, bucket));
        }
        let (_, bucket) = self.bucket.as_ref().expect("ISM bucket was loaded");
        let Some(indices) = bucket.col_indices.get(self.column) else {
            return Ok(None);
        };
        let relative = u32::try_from(row as u64 - self.index.rows[interval])
            .map_err(|_| invalid("relative array row is too large"))?;
        let entry = get_interval(indices, relative);
        let offset = *indices
            .offsets
            .get(entry)
            .ok_or_else(|| invalid("array cell offset is missing"))?;
        bucket
            .data
            .get(offset as usize..)
            .map(Some)
            .ok_or_else(|| invalid("array cell offset exceeds bucket"))
    }

    fn indirect_cell(
        &mut self,
        row: usize,
    ) -> Result<Option<(&mut StManArrayFileReader, i64)>, StorageError> {
        let big_endian = self.header.big_endian;
        let Some(payload) = self.payload(row)? else {
            return Ok(None);
        };
        let bytes = payload
            .get(..8)
            .ok_or_else(|| invalid("indirect offset exceeds bucket"))?;
        let offset = if big_endian {
            read_i64_be(bytes)
        } else {
            read_i64_le(bytes)
        };
        self.indirect_reader(offset)
    }

    fn indirect_reader(
        &mut self,
        offset: i64,
    ) -> Result<Option<(&mut StManArrayFileReader, i64)>, StorageError> {
        match self.indirect.as_mut() {
            Some(reader) => Ok(Some((reader, offset))),
            None if offset == 0 => Ok(None),
            None => Err(StorageError::MissingDataFile(self.array_path.clone())),
        }
    }
}

/// Stream only the index words and offsets needed by this batch. Neither
/// the bucket size nor the number of buckets determines the workspace.
pub(crate) fn read_ism_array_rows_with_shape(
    path: &Path,
    desc: &ColumnDescContents,
    column: usize,
    selected: &[usize],
    shape: &[usize],
) -> Result<Vec<Option<ArrayValue>>, StorageError> {
    if !is_ism_indirect_array(desc) {
        return Err(invalid("shape-checked reads require indirect arrays"));
    }
    let kind = CasacoreDataType::from_primitive_type(desc.require_primitive_type()?, false);
    read_indirect_rows(path, column, selected, |reader, offset| {
        reader.read_array_at_with_shape(offset, kind, shape)
    })
}

fn read_indirect_rows<T>(
    path: &Path,
    column: usize,
    selected: &[usize],
    mut read: impl FnMut(&mut StManArrayFileReader, i64) -> Result<Option<T>, StorageError>,
) -> Result<Vec<Option<T>>, StorageError> {
    let mut file = DataFile::open(path)?;
    let header = parse_ism_header(&mut file)?;
    let offset = ISM_HEADER_SIZE + u64::from(header.nr_buckets) * u64::from(header.bucket_size);
    file.seek(SeekFrom::Start(offset))?;
    let mut io = AipsIo::new_read_only_with_order(file, header.io_order);
    let version = io.getstart("ISMIndex")?;
    io.get_u32()?; // Active entries.
    let rows = IndexBlock::read(&mut io, if version == 1 { 4 } else { 8 })?;
    let buckets = IndexBlock::read(&mut io, 4)?;
    io.getend()?;
    let mut file = io.into_inner_typed::<DataFile>()?;
    let array_path = PathBuf::from(format!("{}i", path.display()));
    let mut reader = DataFile::is_file(&array_path)
        .then(|| StManArrayFileReader::open(&array_path, header.big_endian))
        .transpose()?;
    selected
        .iter()
        .map(|&index| {
            let row = index as u64;
            let slot = rows
                .partition_point(&mut file, |start| start <= row)?
                .checked_sub(1)
                .filter(|&slot| slot < buckets.len)
                .ok_or_else(|| invalid(&format!("array row {row} is outside the index")))?;
            let first = rows.entry(&mut file, slot)?;
            let bucket = buckets.entry(&mut file, slot)? as u32;
            let relative = u32::try_from(row - first)
                .map_err(|_| invalid("relative array row is too large"))?;
            let Some(offset) =
                single_indirect_offset(&mut file, &header, bucket, column, relative)?
            else {
                return Ok(None);
            };
            match reader.as_mut() {
                Some(reader) => read(reader, offset),
                None if offset == 0 => Ok(None),
                None => Err(StorageError::MissingDataFile(array_path.clone())),
            }
        })
        .collect()
}

/// Locate a single array offset without copying a configured-size bucket.
fn single_indirect_offset(
    file: &mut DataFile,
    header: &IsmHeader,
    bucket: u32,
    target: usize,
    relative: u32,
) -> Result<Option<i64>, StorageError> {
    let size = u64::from(header.bucket_size);
    let base = ISM_HEADER_SIZE + u64::from(bucket) * size;
    let big_endian = header.big_endian;
    let index = u64::from(read_bucket_word(file, base, big_endian)?);
    if index & 0x80000000 != 0 || !(4..=size).contains(&index) {
        return Err(invalid("array bucket has an unsupported index offset"));
    }
    let mut column_start = index;
    for column in 0..=target {
        if column_start + 4 > size {
            return Ok(None);
        }
        let count = u64::from(read_bucket_word(file, base + column_start, big_endian)?);
        let rows = column_start + 4;
        let offsets = rows + count * 4;
        column_start = offsets + count * 4;
        if column_start > size {
            return Err(invalid("array bucket index exceeds bucket"));
        }
        if column != target {
            continue;
        }
        if count == 0 {
            return Err(invalid("array cell offset is missing"));
        }
        let (mut low, mut high) = (0, count);
        while low < high {
            let mid = low + (high - low) / 2;
            let at = read_bucket_word(file, base + rows + mid * 4, big_endian)?;
            if at <= relative {
                low = mid + 1;
            } else {
                high = mid;
            }
        }
        let entry = offsets + low.saturating_sub(1) * 4;
        let offset = 4 + u64::from(read_bucket_word(file, base + entry, big_endian)?);
        if offset + 8 > index {
            return Err(invalid("indirect offset exceeds bucket"));
        }
        let mut bytes = [0; 8];
        file.seek(SeekFrom::Start(base + offset))?;
        file.read_exact(&mut bytes)?;
        return Ok(Some(if big_endian {
            read_i64_be(&bytes)
        } else {
            read_i64_le(&bytes)
        }));
    }
    Ok(None)
}

fn read_bucket_word(
    file: &mut DataFile,
    position: u64,
    big_endian: bool,
) -> Result<u32, StorageError> {
    let mut bytes = [0; 4];
    file.seek(SeekFrom::Start(position))?;
    file.read_exact(&mut bytes)?;
    Ok(if big_endian {
        read_u32_be(&bytes)
    } else {
        read_u32_le(&bytes)
    })
}
