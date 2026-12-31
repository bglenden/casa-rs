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
        let (shape, _) = checked_shape(&descriptor.shape)?;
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
        let (shape, _) = checked_shape(&desc.shape)?;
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
    let desc = columns.get(column).ok_or_else(|| {
        StorageError::FormatMismatch("StManAipsIO array column index is out of range".to_string())
    })?;
    let kind = CasacoreDataType::from_primitive_type(desc.require_primitive_type()?, false);
    if desc.option & 1 != 0 {
        let (expected_shape, _) = checked_shape(&desc.shape)?;
        if expected_shape.as_slice() != shape {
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
    if column >= column_count {
        return Err(StorageError::FormatMismatch(format!(
            "StManAipsIO column index {column} out of range ({column_count})"
        )));
    }
    let (mut file, top, count, types) = sparse_header(path, column_count)?;
    for _ in 0..column {
        let header = read_object_header(&mut file, top.object_end)?;
        file.seek(SeekFrom::Start(header.object_end))?;
    }
    let header = read_object_header(&mut file, top.object_end)?;
    let data_type = *types.get(column).ok_or_else(|| {
        StorageError::FormatMismatch(format!(
            "StManAipsIO column index {column} missing data type"
        ))
    })?;
    Ok((file, header, count, data_type))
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
    let inner = read_object_header(&mut file, header.object_end)?;
    if inner.type_name != "StManColumnAipsIO" || read_be_u32(&mut file)? as usize != count {
        return Err(invalid());
    }
    let elements = checked_shape_product(shape)?;
    let width = direct_row_bytes(kind, elements).ok_or_else(invalid)?;
    if rows.is_empty() {
        return Ok(Vec::new());
    }
    let mut next = file.stream_position()?;
    let remaining_bytes = inner.object_end.checked_sub(next).ok_or_else(invalid)?;
    if u64::try_from(width)
        .ok()
        .is_none_or(|w| w > remaining_bytes)
    {
        return Err(invalid());
    }
    let mut bytes = vec![0; width];
    let mut requests: Vec<_> = rows.iter().copied().enumerate().collect();
    requests.sort_unstable_by_key(|&(_, row)| row);
    let mut result = vec![None; rows.len()];
    let mut end = 0;
    let mut extent = None;
    for (slot, row) in requests {
        if row >= count {
            return Err(invalid());
        }
        while row >= end {
            file.seek(SeekFrom::Start(next))?;
            let current = direct_extent(&mut file, count, end, elements, width, inner.object_end)?
                .ok_or_else(invalid)?;
            next = file.stream_position()?;
            if next > inner.object_end {
                return Err(invalid());
            }
            end += current.row_count;
            extent = Some(current);
        }
        let current = extent.as_ref().ok_or_else(invalid)?;
        let row_byte_offset = (row - current.row_start)
            .checked_mul(width)
            .and_then(|n| u64::try_from(n).ok())
            .ok_or_else(invalid)?;
        let offset = current
            .values_start
            .checked_add(row_byte_offset)
            .ok_or_else(invalid)?;
        if offset
            .checked_add(width as u64)
            .is_none_or(|row_end| row_end > inner.object_end)
        {
            return Err(invalid());
        }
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
    let inner = read_object_header(&mut file, header.object_end)?;
    if inner.type_name != "StManColumnAipsIO" || read_be_u32(&mut file)? as usize != count {
        return Err(StorageError::FormatMismatch(
            "invalid StManAipsIO indirect header".into(),
        ));
    }
    let mut array_path = indirect_array_file_path(path);
    if header.version < 2 {
        array_path.as_mut_os_string().push(sequence.to_string());
    }
    let array_file_small =
        std::fs::metadata(&array_path).is_ok_and(|m| m.len() < u64::from(LARGE_OFFSET_MARKER));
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
                let can_fast_seek = if cursor < row {
                    if extent_end == count {
                        // In the final (or only) extent, exact remaining byte count
                        // proves whether any 12-byte large-offset markers exist.
                        let pos = file.stream_position()?;
                        let rem = inner.object_end.checked_sub(pos);
                        let narrow_bytes = (extent_end - cursor)
                            .checked_mul(size_of::<u32>())
                            .and_then(|n| u64::try_from(n).ok());
                        rem.is_some() && rem == narrow_bytes
                    } else {
                        array_file_small
                    }
                } else {
                    false
                };
                if can_fast_seek {
                    let stop = row.min(extent_end);
                    let skip_bytes = (stop - cursor)
                        .checked_mul(size_of::<u32>())
                        .and_then(|n| i64::try_from(n).ok())
                        .ok_or_else(|| {
                            StorageError::FormatMismatch(
                                "StManAipsIO indirect skip overflow".into(),
                            )
                        })?;
                    file.seek(SeekFrom::Current(skip_bytes))?;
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
    array_file_small: bool,
    expected_end: u64,
) -> Result<Option<SparseColumnLayout>, StorageError> {
    let start_pos = file.stream_position()?;
    if array_file_small
        && let Some(extents) = try_parse_narrow_indirect_extents(file, nrrow, expected_end)?
    {
        return Ok(Some(SparseColumnLayout::IndirectArrayOffsets {
            data_type,
            extents,
        }));
    }

    file.seek(SeekFrom::Start(start_pos))?;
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
        for row in row_start..row_start + row_count {
            let values_start = file.stream_position()?;
            let _offset = read_indirect_offset(file)?;
            let pos = file.stream_position()?;
            if pos > expected_end {
                return Err(StorageError::FormatMismatch(
                    "AipsIO indirect offset extends beyond column object".into(),
                ));
            }
            let width = (pos - values_start) as usize;
            if let Some(previous) = extents.last_mut().filter(|previous| {
                previous.row_width_bytes == width
                    && previous
                        .row_count
                        .checked_mul(width)
                        .and_then(|n| u64::try_from(n).ok())
                        .and_then(|n| previous.values_start.checked_add(n))
                        == Some(values_start)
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
    if file.stream_position()? != expected_end {
        return Err(StorageError::FormatMismatch(
            "AipsIO indirect offset column length mismatch".into(),
        ));
    }
    Ok(Some(SparseColumnLayout::IndirectArrayOffsets {
        data_type,
        extents,
    }))
}

fn try_parse_narrow_indirect_extents(
    file: &mut std::fs::File,
    nrrow: usize,
    expected_end: u64,
) -> Result<Option<Vec<ExtentLayout>>, StorageError> {
    let mut extents = Vec::new();
    let mut row_start = 0usize;
    while row_start < nrrow {
        if file
            .stream_position()?
            .checked_add(4)
            .is_none_or(|p| p > expected_end)
        {
            return Ok(None);
        }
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
        let values_start = file.stream_position()?;
        let byte_len = row_count
            .checked_mul(size_of::<u32>())
            .and_then(|n| u64::try_from(n).ok())
            .ok_or_else(|| {
                StorageError::FormatMismatch("AipsIO indirect extent length overflow".into())
            })?;
        let Some(next_pos) = values_start.checked_add(byte_len) else {
            return Ok(None);
        };
        if next_pos > expected_end {
            return Ok(None);
        }
        file.seek(SeekFrom::Start(next_pos))?;
        extents.push(ExtentLayout {
            row_start,
            row_count,
            values_start,
            row_width_bytes: size_of::<u32>(),
        });
        row_start += row_count;
    }
    if file.stream_position()? == expected_end {
        Ok(Some(extents))
    } else {
        Ok(None)
    }
}

fn read_indirect_offset(file: &mut std::fs::File) -> Result<i64, StorageError> {
    let offset = read_be_u32(file)?;
    if offset != LARGE_OFFSET_MARKER {
        return Ok(i64::from(offset));
    }
    let mut bytes = [0u8; 8];
    file.read_exact(&mut bytes)?;
    let big = i64::from_be_bytes(bytes);
    if big < 0 {
        return Err(StorageError::FormatMismatch(format!(
            "negative indirect array offset {big}"
        )));
    }
    Ok(big)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::ScalarDefault;

    fn col_desc(
        name: &str,
        data_type: CasacoreDataType,
        primitive_type: PrimitiveType,
        option: i32,
        shape: Vec<i32>,
    ) -> ColumnDescContents {
        ColumnDescContents {
            class_name: String::new(),
            col_name: name.to_string(),
            comment: String::new(),
            data_manager_type: "StManAipsIO".to_string(),
            data_manager_group: "StandardStMan".to_string(),
            data_type,
            option,
            nrdim: shape.len() as i32,
            shape,
            max_length: 0,
            scalar_default: ScalarDefault::default(),
            keywords: RecordValue::default(),
            is_array: true,
            primitive_type: Some(primitive_type),
        }
    }

    #[test]
    fn array_shapes_rejects_oob_column_and_negative_dimensions() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("missing.f0");
        let neg = col_desc(
            "A",
            CasacoreDataType::TpArrayFloat,
            PrimitiveType::Float32,
            1,
            vec![-1, 4],
        );

        let err = read_stman_array_column_shapes(&path, &[&neg], 0, &[0], ByteOrder::BigEndian)
            .unwrap_err();
        assert!(matches!(err, StorageError::FormatMismatch(_)), "{err:?}");

        let err = read_stman_array_column_rows(&path, 1, 0, &neg, &[0]).unwrap_err();
        assert!(matches!(err, StorageError::FormatMismatch(_)), "{err:?}");

        let err = read_stman_array_rows_with_shape(&path, &[&neg], 5, &[0], &[1, 4]).unwrap_err();
        assert!(matches!(err, StorageError::FormatMismatch(_)), "{err:?}");
    }

    #[test]
    fn read_indirect_selected_does_not_desync_on_large_offset_marker_in_small_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("table.f0");
        let arr_path = indirect_array_file_path(&path);

        // Write two small arrays to table.f0i (< 1 KiB).
        let mut arr_writer = StManArrayFileWriter::create(&arr_path, true, 1).unwrap();
        let row0_val = Value::Array(ArrayValue::Float32(
            ArrayD::from_shape_vec(IxDyn(&[2]).f(), vec![1.0, 2.0]).unwrap(),
        ));
        let row2_val = Value::Array(ArrayValue::Float32(
            ArrayD::from_shape_vec(IxDyn(&[3]).f(), vec![10.0, 20.0, 30.0]).unwrap(),
        ));
        let off0 = arr_writer
            .write_array(&row0_val, CasacoreDataType::TpFloat)
            .unwrap();
        let off2 = arr_writer
            .write_array(&row2_val, CasacoreDataType::TpFloat)
            .unwrap();
        arr_writer.finish().unwrap();

        // Encode row 0 using the 12-byte LARGE_OFFSET_MARKER + i64 form even though
        // table.f0i is tiny, followed by undefined row 1 (4B) and normal row 2 (4B).
        let mut io = AipsIo::open(&path, AipsOpenOption::New).unwrap();
        io.putstart("StManAipsIO", 2).unwrap();
        io.put_string("").unwrap();
        for f in [0, 0, 3, 1] {
            io.put_u32(f).unwrap();
        }
        io.put_i32(CasacoreDataType::TpFloat as i32).unwrap();
        io.putstart("StManColumnIndArrayAipsIO", 2).unwrap();
        io.put_i32(CasacoreDataType::TpFloat as i32).unwrap();
        io.put_i32(0).unwrap();
        io.putstart("StManColumnAipsIO", 2).unwrap();
        io.put_u32(3).unwrap();
        io.put_u32(3).unwrap();
        io.put_u32(LARGE_OFFSET_MARKER).unwrap();
        io.put_i64(off0).unwrap();
        io.put_u32(0).unwrap();
        io.put_u32(off2 as u32).unwrap();
        io.putend().unwrap();
        io.putend().unwrap();
        io.putend().unwrap();
        io.close().unwrap();

        let desc = col_desc(
            "DATA",
            CasacoreDataType::TpArrayFloat,
            PrimitiveType::Float32,
            0,
            vec![],
        );
        // Selecting row 2 skips past row 0; must detect the 12-byte entry and read row 2 accurately.
        let shapes =
            read_stman_array_column_shapes(&path, &[&desc], 0, &[2, 1, 0], ByteOrder::BigEndian)
                .unwrap()
                .unwrap();
        assert_eq!(shapes, vec![Some(vec![3]), None, Some(vec![2])]);

        let cells = read_stman_array_column_rows(&path, 1, 0, &desc, &[2])
            .unwrap()
            .unwrap();
        assert_eq!(
            cells,
            vec![Some(ArrayValue::Float32(
                ArrayD::from_shape_vec(IxDyn(&[3]).f(), vec![10.0, 20.0, 30.0]).unwrap()
            ))]
        );
    }

    #[test]
    fn sparse_header_and_object_header_reject_corrupt_framing_without_oom() {
        let dir = tempfile::tempdir().unwrap();

        // Object header with string length u32::MAX (must fail without allocating 4 GiB).
        let oom_path = dir.path().join("str_oom.f0");
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&AIPSIO_TOP_LEVEL_MAGIC.to_be_bytes());
        bytes.extend_from_slice(&16u32.to_be_bytes());
        bytes.extend_from_slice(&u32::MAX.to_be_bytes());
        bytes.extend_from_slice(&[0u8; 8]);
        std::fs::write(&oom_path, &bytes).unwrap();
        assert!(matches!(
            sparse_header(&oom_path, 0),
            Err(StorageError::FormatMismatch(_))
        ));

        // Object header with len == 0 (smaller than its own header -> backward seek guard).
        let zero_len_path = dir.path().join("zero_len.f0");
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&AIPSIO_TOP_LEVEL_MAGIC.to_be_bytes());
        bytes.extend_from_slice(&0u32.to_be_bytes());
        bytes.extend_from_slice(&11u32.to_be_bytes());
        bytes.extend_from_slice(b"StManAipsIO");
        bytes.extend_from_slice(&2u32.to_be_bytes());
        std::fs::write(&zero_len_path, &bytes).unwrap();
        assert!(matches!(
            sparse_header(&zero_len_path, 0),
            Err(StorageError::FormatMismatch(_))
        ));
    }
}
