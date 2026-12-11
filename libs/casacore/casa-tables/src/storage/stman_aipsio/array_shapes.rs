// SPDX-License-Identifier: LGPL-3.0-or-later
//! StManAipsIO indirect offsets lead to shape headers, never numerical cells.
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
    let (mut file, _, count, types) = sparse_header(path, column_count)?;
    for _ in 0..column {
        let header = read_object_header(&mut file)?;
        file.seek(SeekFrom::Start(header.object_end))?;
    }
    let header = read_object_header(&mut file)?;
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
            result[slot] = read(
                reader.as_mut().expect("array file opened"),
                offset,
                types[column],
            )?;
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
