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
        let shape = parse_shape(&descriptor.shape)?;
        return Ok(Some(vec![Some(shape); rows.len()]));
    }
    if rows.len() == 1 {
        return read_indirect_rows(path, column, rows, |reader, offset| {
            reader.read_shape_in_scan(offset)
        })
        .map(Some);
    }
    let mut source = ArrayRows::open(path, columns.len(), column, true)?;
    rows.iter()
        .map(|&row| match source.indirect_cell(row)? {
            Some((reader, offset)) => reader.read_shape_in_scan(offset),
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

    if descriptor.shape.is_empty() {
        return Ok(None);
    }
    let shape = parse_shape(&descriptor.shape)?;
    let (elements, bytes) = direct_size(kind, &shape)?;
    let min_bytes = bytes.unwrap_or(size_of::<u32>());
    let mut source = ArrayRows::open(path, columns.len(), column, false)?;
    let big_endian = source.header.big_endian;
    rows.iter()
        .map(|&row| {
            let value = match source.payload(row)? {
                Some(payload) if payload.len() < min_bytes => {
                    return Err(invalid("array cell exceeds bucket"));
                }
                Some(payload) => {
                    decode_array_cell(payload, kind, elements, &descriptor.shape, big_endian)?
                }
                None => make_empty_array(kind, &shape),
            };
            array(value).map(Some)
        })
        .collect::<Result<Vec<_>, _>>()
        .map(Some)
}

fn parse_shape(dims: &[i32]) -> Result<Vec<usize>, StorageError> {
    dims.iter()
        .map(|&size| usize::try_from(size).map_err(|_| invalid("negative array shape dimension")))
        .collect()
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
        validate_ism_index(&index)?;
        let array_path = indirect_array_path(path);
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
        let active_rows = &self.index.rows[..=self.index.used];
        let interval = find_active_interval(active_rows, row)
            .map_err(|_| invalid(&format!("array row {row} is outside the index")))?;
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
        let relative = u32::try_from(row as u64 - active_rows[interval])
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
    let kind = CasacoreDataType::from_primitive_type(desc.require_primitive_type()?, false);
    if is_ism_indirect_array(desc) {
        if selected.is_empty() {
            return Ok(Vec::new());
        }
        return read_indirect_rows(path, column, selected, |reader, offset| {
            reader.read_array_at_with_shape(offset, kind, shape)
        });
    }
    let desc_shape = parse_shape(&desc.shape)?;
    if shape.is_empty() || desc_shape != shape {
        return Err(invalid(
            "direct array shape differs from the admitted shape",
        ));
    }
    let (elements, width) = direct_size(kind, shape)?;
    let width = width.ok_or_else(|| invalid("variable-width direct array"))?;
    if selected.is_empty() {
        return Ok(Vec::new());
    }
    let mut bytes = Vec::new();
    bytes
        .try_reserve_exact(width)
        .map_err(|err| invalid(&format!("cannot allocate direct array cell: {err}")))?;
    bytes.resize(width, 0);
    read_selected_rows(path, column, selected, width, |file, big_endian| {
        let value = match file {
            Some(file) => {
                file.read_exact(&mut bytes)?;
                decode_array_cell(&bytes, kind, elements, &desc.shape, big_endian)?
            }
            None => make_empty_array(kind, shape),
        };
        array(value).map(Some)
    })
}

/// Direct strings have a known element count but carry their byte length
/// in the cell itself (casacore `ISMColumn::fromString`).
fn direct_size(
    kind: CasacoreDataType,
    shape: &[usize],
) -> Result<(usize, Option<usize>), StorageError> {
    let elements = shape.iter().try_fold(1usize, |count, &size| {
        count
            .checked_mul(size)
            .ok_or_else(|| invalid("array size overflow"))
    })?;
    let width = ism_element_size(kind);
    if width == 0 {
        return Ok((elements, None));
    }
    let bytes = if kind == CasacoreDataType::TpBool {
        elements.div_ceil(8)
    } else {
        elements
            .checked_mul(width)
            .ok_or_else(|| invalid("array size overflow"))?
    };
    Ok((elements, Some(bytes)))
}

fn read_indirect_rows<T>(
    path: &Path,
    column: usize,
    selected: &[usize],
    mut read: impl FnMut(&mut StManArrayFileReader, i64) -> Result<Option<T>, StorageError>,
) -> Result<Vec<Option<T>>, StorageError> {
    let array_path = indirect_array_path(path);
    let mut reader = None;
    read_selected_rows(path, column, selected, 8, |file, big_endian| {
        let Some(file) = file else { return Ok(None) };
        let mut bytes = [0; 8];
        file.read_exact(&mut bytes)?;
        let offset = if big_endian {
            read_i64_be(&bytes)
        } else {
            read_i64_le(&bytes)
        };
        if offset == 0 {
            return Ok(None);
        }
        if reader.is_none() {
            if !DataFile::is_file(&array_path) {
                return Err(StorageError::MissingDataFile(array_path.clone()));
            }
            reader = Some(StManArrayFileReader::open(&array_path, big_endian)?);
        }
        read(reader.as_mut().expect("opened array file"), offset)
    })
}

fn read_selected_rows<T>(
    path: &Path,
    column: usize,
    selected: &[usize],
    width: usize,
    mut read: impl FnMut(Option<&mut DataFile>, bool) -> Result<Option<T>, StorageError>,
) -> Result<Vec<Option<T>>, StorageError> {
    let mut file = DataFile::open(path)?;
    let header = parse_ism_header(&mut file)?;
    let offset = ISM_HEADER_SIZE + u64::from(header.nr_buckets) * u64::from(header.bucket_size);
    file.seek(SeekFrom::Start(offset))?;
    let mut io = AipsIo::new_read_only_with_order(file, header.io_order);
    let version = io.getstart("ISMIndex")?;
    let used = io.get_u32()? as usize;
    let rows = IndexBlock::read(&mut io, if version == 1 { 4 } else { 8 })?;
    let buckets = IndexBlock::read(&mut io, 4)?;
    io.getend()?;
    if used > buckets.len || used >= rows.len {
        return Err(invalid("index active count exceeds block length"));
    }
    let mut file = io.into_inner_typed::<DataFile>()?;
    let active_rows_len = used + 1;
    selected
        .iter()
        .map(|&index| {
            let row = index as u64;
            let (mut low, mut high) = (0usize, active_rows_len);
            while low < high {
                let mid = low + (high - low) / 2;
                if rows.entry(&mut file, mid)? <= row {
                    low = mid + 1;
                } else {
                    high = mid;
                }
            }
            let slot = low
                .checked_sub(1)
                .filter(|&slot| slot < used)
                .ok_or_else(|| invalid(&format!("array row {row} is outside the index")))?;
            let first = rows.entry(&mut file, slot)?;
            let next = rows.entry(&mut file, slot + 1)?;
            if row < first || row >= next {
                return Err(invalid(&format!("array row {row} is outside the index")));
            }
            let bucket = buckets.entry(&mut file, slot)? as u32;
            let relative = u32::try_from(row - first)
                .map_err(|_| invalid("relative array row is too large"))?;
            let located = seek_cell(&mut file, &header, bucket, column, relative, width)?;
            read(located.then_some(&mut file), header.big_endian)
        })
        .collect()
}

/// Locate a single array offset without copying a configured-size bucket.
fn seek_cell(
    file: &mut DataFile,
    header: &IsmHeader,
    bucket: u32,
    target: usize,
    relative: u32,
    width: usize,
) -> Result<bool, StorageError> {
    if bucket >= header.nr_buckets {
        return Err(invalid(&format!(
            "array bucket {bucket} exceeds nr_buckets {}",
            header.nr_buckets
        )));
    }
    let size = u64::from(header.bucket_size);
    let base = ISM_HEADER_SIZE + u64::from(bucket) * size;
    let big_endian = header.big_endian;
    let index = u64::from(read_bucket_word(file, base, big_endian)?);
    if index & 0xf000_0000 != 0 || !(4..=size).contains(&index) {
        return Err(invalid("array bucket has an unsupported index offset"));
    }
    let mut column_start = index;
    for column in 0..=target {
        if column_start + 4 > size {
            return Err(invalid("array bucket index truncated"));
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
        if width as u64 > index.saturating_sub(offset) || offset > index {
            return Err(invalid("array cell exceeds bucket"));
        }
        file.seek(SeekFrom::Start(base + offset))?;
        return Ok(true);
    }
    Ok(false)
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

#[cfg(test)]
mod tests {
    use super::*;
    use casa_core::{PrimitiveType, RecordField, RecordValue};
    use ndarray::{ArrayD, IxDyn};

    fn direct_array_desc(shape: Vec<i32>) -> ColumnDescContents {
        ColumnDescContents {
            class_name: "ArrayColumnDesc<double>".into(),
            col_name: "ARR".into(),
            comment: String::new(),
            data_manager_type: "IncrementalStMan".into(),
            data_manager_group: "ISM".into(),
            data_type: CasacoreDataType::TpDouble,
            option: 5, // Direct | FixedShape
            nrdim: shape.len() as i32,
            shape,
            max_length: 0,
            scalar_default: Default::default(),
            keywords: RecordValue::default(),
            is_array: true,
            primitive_type: Some(PrimitiveType::Float64),
        }
    }

    fn rewrite_index(path: &Path, used: u32, rows: &[u64], bucket_nrs: &[u32]) {
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(path)
            .unwrap();
        let header = parse_ism_header(&mut file).unwrap();
        let mut buf = AipsIoBufferWriter::new(header.io_order);
        buf.putstart("ISMIndex", 2).unwrap();
        buf.put_u32(used);
        buf.putstart("Block", 1).unwrap();
        buf.put_u32(rows.len() as u32);
        for &r in rows {
            buf.put_u64(r);
        }
        buf.putend().unwrap();
        buf.putstart("Block", 1).unwrap();
        buf.put_u32(bucket_nrs.len() as u32);
        for &b in bucket_nrs {
            buf.put_u32(b);
        }
        buf.putend().unwrap();
        buf.putend().unwrap();

        let index_offset =
            ISM_HEADER_SIZE + u64::from(header.nr_buckets) * u64::from(header.bucket_size);
        file.set_len(index_offset).unwrap();
        file.seek(SeekFrom::Start(index_offset)).unwrap();
        file.write_all(&buf.into_bytes()).unwrap();
    }

    fn write_overallocated_index_ism(path: &Path, desc: &ColumnDescContents, big_endian: bool) {
        let rows: Vec<RecordValue> = (0..4)
            .map(|r| {
                RecordValue::new(vec![RecordField::new(
                    "ARR",
                    Value::Array(ArrayValue::Float64(
                        ArrayD::from_shape_vec(IxDyn(&[2]), vec![r as f64, (r * 10) as f64])
                            .unwrap(),
                    )),
                )])
            })
            .collect();
        write_ism_with_layout(
            path,
            std::slice::from_ref(desc),
            &rows,
            big_endian,
            Some(64),
            1,
        )
        .unwrap();

        // Rewrite trailing ISMIndex with casacore-style over-allocated blocks
        // (extra trailing zeros past `used`).
        let mut file = File::open(path).unwrap();
        let header = parse_ism_header(&mut file).unwrap();
        let index = parse_ism_index(&mut file, &header).unwrap();
        drop(file);
        assert!(index.used >= 2);
        let mut padded_rows = index.rows[..=index.used].to_vec();
        padded_rows.extend([0u64; 8]);
        let mut padded_buckets = index.bucket_nrs[..index.used].to_vec();
        padded_buckets.extend([0u32; 8]);
        rewrite_index(path, index.used as u32, &padded_rows, &padded_buckets);
    }

    #[test]
    fn array_rows_and_streaming_reader_handle_overallocated_casacore_index() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("overalloc.f0");
        let desc = direct_array_desc(vec![2]);
        write_overallocated_index_ism(&path, &desc, false);

        let via_array_rows = read_ism_array_column_rows(&path, &[&desc], 0, &[0, 3, 1])
            .unwrap()
            .unwrap();
        let via_stream = read_ism_array_rows_with_shape(&path, &desc, 0, &[0, 3, 1], &[2]).unwrap();
        assert_eq!(via_array_rows, via_stream);
        assert_eq!(via_stream.len(), 3);
        // Out-of-bounds row past active `used` must fail, not read trailing slots.
        assert!(read_ism_array_column_rows(&path, &[&desc], 0, &[4]).is_err());
        assert!(read_ism_array_rows_with_shape(&path, &desc, 0, &[4], &[2]).is_err());
    }

    #[test]
    fn rejects_negative_shape_oob_bucket_and_high_nibble_offset() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bad.f0");
        let desc = direct_array_desc(vec![2]);
        write_overallocated_index_ism(&path, &desc, false);

        // Negative shape dimension rejected before any allocation.
        let neg_desc = direct_array_desc(vec![-2]);
        assert!(read_ism_array_column_shapes(&path, &[&neg_desc], 0, &[0]).is_err());
        assert!(read_ism_array_column_rows(&path, &[&neg_desc], 0, &[0]).is_err());
        assert!(read_ism_array_rows_with_shape(&path, &neg_desc, 0, &[0], &[2]).is_err());

        // High-nibble flag (0x1000_0000) in bucket 0 index offset rejected by seek_cell.
        let mut raw = std::fs::read(&path).unwrap();
        let orig = read_u32_le(&raw[ISM_HEADER_SIZE as usize..]);
        raw[ISM_HEADER_SIZE as usize..ISM_HEADER_SIZE as usize + 4]
            .copy_from_slice(&(orig | 0x1000_0000).to_le_bytes());
        let flagged = dir.path().join("flagged.f0");
        std::fs::write(&flagged, &raw).unwrap();
        assert!(read_ism_array_rows_with_shape(&flagged, &desc, 0, &[0], &[2]).is_err());

        // Out-of-range bucket number in ISMIndex rejected by seek_cell.
        let oob_path = dir.path().join("oob_bucket.f0");
        std::fs::copy(&path, &oob_path).unwrap();
        let header = parse_ism_header(&mut File::open(&oob_path).unwrap()).unwrap();
        rewrite_index(&oob_path, 1, &[0, 4], &[header.nr_buckets]);
        assert!(read_ism_array_rows_with_shape(&oob_path, &desc, 0, &[0], &[2]).is_err());
    }
}
