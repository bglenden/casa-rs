// SPDX-License-Identifier: LGPL-3.0-or-later
//! Selected StManAipsIO array reads. Shape probes stop at the cell header.
use super::*;

pub(crate) fn read_stman_array_column_shapes(
    path: &Path,
    columns: &[&ColumnDescContents],
    column: usize,
    rows: &[usize],
    byte_order: ByteOrder,
) -> Result<Option<Vec<Option<Vec<usize>>>>, StorageError> {
    if rows.is_empty() {
        return Ok(Some(Vec::new()));
    }
    let descriptor = columns.get(column).ok_or_else(|| {
        StorageError::FormatMismatch("StManAipsIO shape column index is out of range".to_string())
    })?;
    if descriptor.is_array && descriptor.option & 1 != 0 && !descriptor.shape.is_empty() {
        let shape = descriptor
            .shape
            .iter()
            .map(|&size| size as usize)
            .collect::<Vec<_>>();
        return Ok(Some(vec![Some(shape); rows.len()]));
    }
    if byte_order != ByteOrder::BigEndian {
        return Ok(None);
    }
    read_indirect_selected(path, columns.len(), column, rows, |reader, offset, _| {
        reader.read_shape_at(offset)
    })
}

/// Use the same streaming offsets for ordinary selected reads, including
/// files containing both narrow and wide offsets.
pub(crate) fn read_stman_array_column_rows(
    path: &Path,
    column_count: usize,
    column: usize,
    desc: &ColumnDescContents,
    rows: &[usize],
) -> Result<Option<Vec<Option<ArrayValue>>>, StorageError> {
    if rows.is_empty() {
        return Ok(Some(Vec::new()));
    }
    if desc.option & 1 != 0 {
        let kind = CasacoreDataType::from_primitive_type(desc.require_primitive_type()?, false);
        if desc.shape.is_empty()
            || desc.shape.contains(&0)
            || kind == CasacoreDataType::TpBool
            || scalar_fixed_width_bytes(kind).is_none()
        {
            return Ok(None);
        }
        let shape = desc.shape.iter().map(|&n| n as usize).collect::<Vec<_>>();
        return read_direct_selected(path, column_count, column, rows, &shape, desc).map(Some);
    }
    read_indirect_selected(
        path,
        column_count,
        column,
        rows,
        |reader, offset, kind| match reader.read_array_at(offset, kind)? {
            None => Ok(None),
            Some(Value::Array(array)) => Ok(Some(array)),
            Some(other) => Err(StorageError::FormatMismatch(format!(
                "expected array value in indirect StManAipsIO column, found {:?}",
                other.kind()
            ))),
        },
    )
}

/// Read only the requested cells, validating the admitted shape before
/// decoding. No manager-wide extent vector is needed for these reads.
pub(crate) fn read_stman_array_rows_with_shape(
    path: &Path,
    columns: &[&ColumnDescContents],
    column: usize,
    rows: &[usize],
    shape: &[usize],
) -> Result<Vec<Option<ArrayValue>>, StorageError> {
    let kind =
        CasacoreDataType::from_primitive_type(columns[column].require_primitive_type()?, false);
    if columns[column].option & 1 != 0 {
        let desc = columns[column];
        if !desc
            .shape
            .iter()
            .map(|&n| n as usize)
            .eq(shape.iter().copied())
        {
            return Err(StorageError::FormatMismatch(
                "StManAipsIO direct array shape mismatch".into(),
            ));
        }
        return read_direct_selected(path, columns.len(), column, rows, shape, desc);
    }
    read_indirect_selected(
        path,
        columns.len(),
        column,
        rows,
        |reader, offset, stored| {
            if kind != stored {
                return Err(StorageError::FormatMismatch(
                    "StManAipsIO array type differs from descriptor".into(),
                ));
            }
            reader.read_array_at_with_shape(offset, kind, shape)
        },
    )?
    .ok_or_else(|| StorageError::FormatMismatch("expected indirect StManAipsIO array".into()))
}

fn array_column(
    path: &Path,
    column_count: usize,
    column: usize,
) -> Result<(std::fs::File, ObjectHeader, usize, CasacoreDataType), StorageError> {
    let (mut file, _, count, types) = sparse_header(path, column_count)?;
    for _ in 0..column {
        let header = read_object_header(&mut file)?;
        file.seek(SeekFrom::Start(header.object_end))?;
    }
    let header = read_object_header(&mut file)?;
    Ok((file, header, count, types[column]))
}

fn read_direct_selected(
    path: &Path,
    column_count: usize,
    column: usize,
    rows: &[usize],
    shape: &[usize],
    desc: &ColumnDescContents,
) -> Result<Vec<Option<ArrayValue>>, StorageError> {
    let invalid = || {
        StorageError::FormatMismatch(format!(
            "invalid direct StManAipsIO layout for '{}'",
            desc.col_name
        ))
    };
    let (mut file, header, count, kind) = array_column(path, column_count, column)?;
    if header.type_name != "StManColumnArrayAipsIO"
        || kind != CasacoreDataType::from_primitive_type(desc.require_primitive_type()?, false)
    {
        return Err(invalid());
    }
    let inner = read_object_header(&mut file)?;
    if inner.type_name != "StManColumnAipsIO" || read_be_u32(&mut file)? as usize != count {
        return Err(invalid());
    }
    let elements = shape
        .iter()
        .try_fold(1usize, |n, &d| n.checked_mul(d))
        .ok_or_else(invalid)?;
    let width = scalar_fixed_width_bytes(kind)
        .and_then(|w| w.checked_mul(elements))
        .ok_or_else(invalid)?;
    let mut bytes = vec![0; width];
    let mut requests: Vec<_> = rows.iter().copied().enumerate().collect();
    requests.sort_unstable_by_key(|&(_, row)| row);
    let mut result = vec![None; rows.len()];
    let mut next = file.stream_position()?;
    let mut end = 0;
    let mut extent = None;
    for (slot, row) in requests {
        if row >= count {
            return Err(invalid());
        }
        while row >= end {
            file.seek(SeekFrom::Start(next))?;
            let current =
                direct_extent(&mut file, count, end, elements, width)?.ok_or_else(invalid)?;
            next = file.stream_position()?;
            if next > inner.object_end {
                return Err(invalid());
            }
            end += current.row_count;
            extent = Some(current);
        }
        let current = extent.as_ref().ok_or_else(invalid)?;
        let offset = current.values_start + ((row - current.row_start) * width) as u64;
        file.seek(SeekFrom::Start(offset))?;
        file.read_exact(&mut bytes)?;
        result[slot] = Some(decode_fixed_array_value(
            kind,
            shape,
            &bytes,
            &desc.col_name,
        )?);
    }
    Ok(result)
}

/// Walk the offset stream once in row order. The only per-request storage
/// beside the output slots is the sorted (row, destination) list.
fn read_indirect_selected<T>(
    path: &Path,
    column_count: usize,
    column: usize,
    rows: &[usize],
    mut read: impl FnMut(
        &mut StManArrayFileReader,
        i64,
        CasacoreDataType,
    ) -> Result<Option<T>, StorageError>,
) -> Result<Option<Vec<Option<T>>>, StorageError> {
    let (mut file, header, count, kind) = array_column(path, column_count, column)?;
    if header.type_name != "StManColumnIndArrayAipsIO" {
        return Ok(None);
    }
    let _compat = read_be_i32(&mut file)?;
    let sequence = read_be_i32(&mut file)?;
    let inner = read_object_header(&mut file)?;
    if inner.type_name != "StManColumnAipsIO" || read_be_u32(&mut file)? as usize != count {
        return Err(StorageError::FormatMismatch(
            "invalid StManAipsIO indirect header".into(),
        ));
    }
    let mut array_path = indirect_array_file_path(path);
    if header.version < 2 {
        array_path.as_mut_os_string().push(sequence.to_string());
    }
    let large =
        std::fs::metadata(&array_path).is_ok_and(|m| m.len() >= u64::from(LARGE_OFFSET_MARKER));
    let mut reader = None;
    let mut selected: Vec<_> = rows.iter().copied().enumerate().collect();
    selected.sort_unstable_by_key(|&(_, row)| row);
    let mut result: Vec<_> = (0..rows.len()).map(|_| None).collect();
    let mut cursor = 0;
    let mut extent_end = 0;
    let mut last = None;
    let mut offset = 0;
    for (slot, row) in selected {
        if row >= count {
            return Err(StorageError::FormatMismatch(
                "StManAipsIO row outside index".into(),
            ));
        }
        if last != Some(row) {
            while cursor <= row {
                if cursor == extent_end {
                    let length = read_be_u32(&mut file)? as usize;
                    if length > count - cursor {
                        return Err(StorageError::FormatMismatch(
                            "StManAipsIO extent exceeds rows".into(),
                        ));
                    }
                    extent_end = if length == 0 { count } else { cursor + length };
                }
                if !large && cursor < row {
                    let stop = row.min(extent_end);
                    file.seek(SeekFrom::Current((stop - cursor) as i64 * 4))?;
                    cursor = stop;
                } else {
                    offset = read_indirect_offset(&mut file)?;
                    cursor += 1;
                }
            }
            if file.stream_position()? > inner.object_end {
                return Err(StorageError::FormatMismatch(
                    "StManAipsIO offset exceeds column".into(),
                ));
            }
            last = Some(row);
        }
        if offset != 0 {
            if reader.is_none() {
                reader = Some(StManArrayFileReader::open(&array_path, true)?);
            }
            result[slot] = read(reader.as_mut().expect("array file opened"), offset, kind)?;
        }
    }
    Ok(Some(result))
}

/// Large AipsIO offsets are marker+i64, interleaved with ordinary u32s.
/// Keep contiguous runs of equal-width entries so requested rows can seek
/// directly without reading any array payload.
pub(super) fn parse_indirect_offsets_layout(
    file: &mut std::fs::File,
    nrrow: usize,
    data_type: CasacoreDataType,
    large_offsets: bool,
) -> Result<Option<SparseColumnLayout>, StorageError> {
    let mut extents: Vec<ExtentLayout> = Vec::new();
    let mut row_start = 0usize;
    while row_start < nrrow {
        let raw_count = read_be_u32(file)? as usize;
        let row_count = if raw_count == 0 {
            nrrow - row_start
        } else {
            raw_count
        };
        if row_count > nrrow - row_start {
            return Err(StorageError::FormatMismatch(
                "AipsIO offset extent exceeds row count".into(),
            ));
        }
        if !large_offsets {
            let values_start = file.stream_position()?;
            file.seek(SeekFrom::Current((row_count * size_of::<u32>()) as i64))?;
            extents.push(ExtentLayout {
                row_start,
                row_count,
                values_start,
                row_width_bytes: size_of::<u32>(),
            });
            row_start += row_count;
            continue;
        }
        for row in row_start..row_start + row_count {
            let values_start = file.stream_position()?;
            let _offset = read_indirect_offset(file)?;
            let width = (file.stream_position()? - values_start) as usize;
            if let Some(previous) = extents.last_mut().filter(|previous| {
                previous.row_width_bytes == width
                    && previous.values_start + (previous.row_count * width) as u64 == values_start
            }) {
                previous.row_count += 1;
            } else {
                extents.push(ExtentLayout {
                    row_start: row,
                    row_count: 1,
                    values_start,
                    row_width_bytes: width,
                });
            }
        }
        row_start += row_count;
    }
    Ok(Some(SparseColumnLayout::IndirectArrayOffsets {
        data_type,
        extents,
    }))
}

fn read_indirect_offset(file: &mut std::fs::File) -> Result<i64, StorageError> {
    let offset = read_be_u32(file)?;
    if offset != LARGE_OFFSET_MARKER {
        return Ok(i64::from(offset));
    }
    let mut bytes = [0u8; 8];
    file.read_exact(&mut bytes)?;
    Ok(i64::from_be_bytes(bytes))
}
