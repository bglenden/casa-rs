// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;
use crate::storage::data_file::DataFile;

enum MainFilePatch {
    Bit {
        byte_pos: u64,
        bit_index: usize,
        flag: bool,
    },
    Bytes {
        slot: u64,
        bytes: Vec<u8>,
    },
    IndirectOffset {
        slot: u64,
        write_idx: usize,
    },
}

struct PreparedSparsePatches<'a> {
    patches: Vec<MainFilePatch>,
    indirect_writes: Vec<(&'a Value, CasacoreDataType)>,
    existing_array_len: Option<u64>,
}

pub(crate) fn save_stman_file_rows_in_place(
    path: &Path,
    columns: &[ColumnDescContents],
    changed_values: &HashMap<&str, Vec<(usize, Option<Value>)>>,
    byte_order: ByteOrder,
) -> Result<bool, StorageError> {
    if changed_values.is_empty() {
        return Ok(true);
    }

    let layouts = parse_sparse_column_layouts(path, columns, byte_order)?;
    if layouts.len() != columns.len() {
        return Ok(false);
    }

    let array_file_path = indirect_array_file_path(path);
    let Some(prepared) =
        prepare_sparse_patches(columns, &layouts, changed_values, &array_file_path)?
    else {
        return Ok(false);
    };

    apply_sparse_patches(path, &array_file_path, byte_order, prepared)
}

fn prepare_sparse_patches<'a>(
    columns: &[ColumnDescContents],
    layouts: &[Option<SparseColumnLayout>],
    changed_values: &'a HashMap<&str, Vec<(usize, Option<Value>)>>,
    array_file_path: &Path,
) -> Result<Option<PreparedSparsePatches<'a>>, StorageError> {
    for (&name, row_values) in changed_values {
        if !row_values.is_empty() && !columns.iter().any(|col| col.col_name == name) {
            return Ok(None);
        }
    }

    let mut patches = Vec::new();
    let mut indirect_writes = Vec::new();

    for (col_index, col_desc) in columns.iter().enumerate() {
        let Some(row_values) = changed_values.get(col_desc.col_name.as_str()) else {
            continue;
        };
        if row_values.is_empty() {
            continue;
        }
        let Some(layout) = layouts[col_index].as_ref() else {
            return Ok(None);
        };
        if !stage_column_patches(
            col_desc,
            layout,
            row_values,
            &mut patches,
            &mut indirect_writes,
        )? {
            return Ok(None);
        }
    }

    let existing_array_len = if indirect_writes.is_empty() {
        None
    } else {
        if !array_file_path.exists() {
            return Ok(None);
        }
        let len = std::fs::metadata(array_file_path)?.len();
        if len >= u64::from(LARGE_OFFSET_MARKER) {
            return Ok(None);
        }
        Some(len)
    };

    Ok(Some(PreparedSparsePatches {
        patches,
        indirect_writes,
        existing_array_len,
    }))
}

fn stage_column_patches<'a>(
    col_desc: &ColumnDescContents,
    layout: &SparseColumnLayout,
    row_values: &'a [(usize, Option<Value>)],
    patches: &mut Vec<MainFilePatch>,
    indirect_writes: &mut Vec<(&'a Value, CasacoreDataType)>,
) -> Result<bool, StorageError> {
    match layout {
        SparseColumnLayout::ScalarBoolPacked { extents } => {
            for &(row_index, ref value) in row_values {
                let Some(Value::Scalar(ScalarValue::Bool(flag))) = value else {
                    return Ok(false);
                };
                let (byte_pos, bit_index) = locate_bit_extent_slot(extents, row_index)?;
                patches.push(MainFilePatch::Bit {
                    byte_pos,
                    bit_index,
                    flag: *flag,
                });
            }
        }
        SparseColumnLayout::IndirectArrayOffsets { data_type, extents } => {
            if !extents
                .iter()
                .all(|extent| extent.row_width_bytes == size_of::<u32>())
            {
                return Ok(false);
            }
            for &(row_index, ref value) in row_values {
                let (slot, width) = locate_extent_slot(extents, row_index)?;
                if width != size_of::<u32>() {
                    return Ok(false);
                }
                match value {
                    Some(val @ Value::Array(array)) => {
                        let actual =
                            CasacoreDataType::from_primitive_type(array.primitive_type(), false);
                        if actual != *data_type {
                            return Err(StorageError::FormatMismatch(format!(
                                "type mismatch in sparse indirect patch for column {}: expected {data_type:?}, got {actual:?}",
                                col_desc.col_name
                            )));
                        }
                        let write_idx = indirect_writes.len();
                        indirect_writes.push((val, *data_type));
                        patches.push(MainFilePatch::IndirectOffset { slot, write_idx });
                    }
                    None => patches.push(MainFilePatch::Bytes {
                        slot,
                        bytes: 0u32.to_be_bytes().to_vec(),
                    }),
                    _ => return Ok(false),
                }
            }
        }
        SparseColumnLayout::ScalarFixed { data_type, extents } => {
            for &(row_index, ref value) in row_values {
                let Some(Value::Scalar(scalar)) = value else {
                    return Ok(false);
                };
                let encoded = encode_fixed_scalar_value(*data_type, scalar)?;
                let (slot, width) = locate_extent_slot(extents, row_index)?;
                if encoded.len() != width {
                    return Err(StorageError::FormatMismatch(format!(
                        "sparse scalar patch width {} != slot width {width} for column {}",
                        encoded.len(),
                        col_desc.col_name
                    )));
                }
                patches.push(MainFilePatch::Bytes {
                    slot,
                    bytes: encoded,
                });
            }
        }
        SparseColumnLayout::DirectArrayFixed { data_type, extents } => {
            let (expected_shape, _) = checked_shape(&col_desc.shape)?;
            for &(row_index, ref value) in row_values {
                let Some(Value::Array(array)) = value else {
                    return Ok(false);
                };
                if array.shape() != expected_shape.as_slice() {
                    return Err(StorageError::FormatMismatch(format!(
                        "sparse direct-array patch shape {:?} != expected {:?} for column {}",
                        array.shape(),
                        expected_shape,
                        col_desc.col_name
                    )));
                }
                let encoded = encode_fixed_array_row(*data_type, array)?;
                let (slot, width) = locate_extent_slot(extents, row_index)?;
                if encoded.len() != width {
                    return Err(StorageError::FormatMismatch(format!(
                        "sparse direct-array patch width {} != slot width {width} for column {}",
                        encoded.len(),
                        col_desc.col_name
                    )));
                }
                patches.push(MainFilePatch::Bytes {
                    slot,
                    bytes: encoded,
                });
            }
        }
    }
    Ok(true)
}

fn apply_sparse_patches(
    path: &Path,
    array_file_path: &Path,
    byte_order: ByteOrder,
    prepared: PreparedSparsePatches<'_>,
) -> Result<bool, StorageError> {
    let mut resolved_offsets = Vec::with_capacity(prepared.indirect_writes.len());
    if !prepared.indirect_writes.is_empty() {
        let existing_len = prepared.existing_array_len.unwrap_or(0);
        let mut writer =
            StManArrayFileWriter::open_append(array_file_path, byte_order == ByteOrder::BigEndian)?;
        for (value, data_type) in prepared.indirect_writes {
            let offset = writer.write_array(value, data_type)?;
            if offset <= 0 || offset > MAX_NARROW_INDIRECT_OFFSET {
                // Header file_length is still unmodified because finish() was not called;
                // drop the writer and trim the unreferenced tail before falling back.
                drop(writer);
                if let Ok(file) = OpenOptions::new().write(true).open(array_file_path) {
                    let _ = file.set_len(existing_len);
                }
                return Ok(false);
            }
            resolved_offsets.push(offset as u32);
        }
        // Flush and update table.fNi header BEFORE writing offsets into table.fN.
        writer.finish()?;
    }

    let mut main_file = OpenOptions::new().read(true).write(true).open(path)?;
    for patch in prepared.patches {
        match patch {
            MainFilePatch::Bit {
                byte_pos,
                bit_index,
                flag,
            } => {
                main_file.seek(SeekFrom::Start(byte_pos))?;
                let mut current = [0u8; 1];
                main_file.read_exact(&mut current)?;
                if flag {
                    current[0] |= 1 << bit_index;
                } else {
                    current[0] &= !(1 << bit_index);
                }
                main_file.seek(SeekFrom::Start(byte_pos))?;
                main_file.write_all(&current)?;
            }
            MainFilePatch::Bytes { slot, bytes } => {
                main_file.seek(SeekFrom::Start(slot))?;
                main_file.write_all(&bytes)?;
            }
            MainFilePatch::IndirectOffset { slot, write_idx } => {
                main_file.seek(SeekFrom::Start(slot))?;
                main_file.write_all(&resolved_offsets[write_idx].to_be_bytes())?;
            }
        }
    }
    main_file.flush()?;
    Ok(true)
}

pub(crate) fn read_stman_scalar_column_rows(
    path: &Path,
    columns: &[ColumnDescContents],
    target_col_idx: usize,
    selected_rows: &[usize],
    byte_order: ByteOrder,
) -> Result<Option<Vec<Option<ScalarValue>>>, StorageError> {
    if selected_rows.is_empty() {
        return Ok(Some(Vec::new()));
    }
    let layouts = parse_sparse_column_layouts(path, columns, byte_order)?;
    let Some(layout) = layouts
        .get(target_col_idx)
        .and_then(|layout| layout.as_ref())
    else {
        return Ok(None);
    };
    let column = columns.get(target_col_idx).ok_or_else(|| {
        StorageError::FormatMismatch(format!(
            "target StManAipsIO scalar column index {target_col_idx} is out of range"
        ))
    })?;

    let mut file = DataFile::Separate(std::fs::File::open(path)?);
    let read = |bytes: &mut [u8], offset| file.read_exact_at_or_seek(bytes, offset);
    let mut values = vec![None; selected_rows.len()];
    let store = |index: usize, value: ScalarValue| {
        if !column.omits_scalar(&value) {
            values[index] = Some(value);
        }
    };
    match layout {
        SparseColumnLayout::ScalarBoolPacked { extents } => read_scalar_extents(
            read,
            selected_rows,
            CasacoreDataType::TpBool,
            extents
                .iter()
                .map(|e| (e.row_start, e.row_count, e.values_start)),
            store,
        )?,
        SparseColumnLayout::ScalarFixed { data_type, extents } => read_scalar_extents(
            read,
            selected_rows,
            *data_type,
            extents
                .iter()
                .map(|e| (e.row_start, e.row_count, e.values_start)),
            store,
        )?,
        _ => return Ok(None),
    }
    Ok(Some(values))
}

// Each AipsIO extent starts a fresh packed byte for its first Bool. Read
// adjacent requested slots together, never spanning a gap or extent header.
fn read_scalar_extents(
    mut read: impl FnMut(&mut [u8], u64) -> std::io::Result<()>,
    rows: &[usize],
    data_type: CasacoreDataType,
    extents: impl Iterator<Item = (usize, usize, u64)>,
    mut store: impl FnMut(usize, ScalarValue),
) -> Result<(), StorageError> {
    let width = scalar_fixed_width_bytes(data_type).ok_or_else(|| {
        StorageError::FormatMismatch(format!(
            "unsupported direct StManAipsIO scalar type {data_type:?}"
        ))
    })?;
    let packed = data_type == CasacoreDataType::TpBool;
    let rows_per_slot = if packed { 8 } else { 1 };
    let mut order = Vec::new();
    if !rows.is_sorted() {
        order.extend(0..rows.len());
        order.sort_unstable_by_key(|&i| rows[i]);
    }
    let output = |i: usize| order.get(i).copied().unwrap_or(i);
    let mut next = 0;
    let mut bytes = [0; 4096];
    for (start, count, offset) in extents {
        let local = |i: usize| rows[output(i)].checked_sub(start);
        while next < rows.len() {
            let Some(local_row) = local(next).filter(|&r| r < count) else {
                break;
            };
            let begin = next;
            let first = local_row / rows_per_slot;
            let mut last = first;
            next += 1;
            while next < rows.len() {
                let Some(next_local) = local(next).filter(|&r| r < count) else {
                    break;
                };
                let slot = next_local / rows_per_slot;
                if slot > last + 1 || slot - first >= bytes.len() / width {
                    break;
                }
                last = slot;
                next += 1;
            }
            let read_offset = first
                .checked_mul(width)
                .and_then(|n| u64::try_from(n).ok())
                .and_then(|n| offset.checked_add(n))
                .ok_or_else(|| {
                    StorageError::FormatMismatch("sparse scalar read offset overflow".to_string())
                })?;
            read(&mut bytes[..(last - first + 1) * width], read_offset)?;
            for i in begin..next {
                let row = rows[output(i)] - start;
                let at = (row / rows_per_slot - first) * width;
                let value = if packed {
                    ScalarValue::Bool((bytes[at] >> (row % 8)) & 1 != 0)
                } else {
                    decode_fixed_scalar_value(data_type, &bytes[at..at + width])?
                };
                store(output(i), value);
            }
        }
        if next == rows.len() {
            break;
        }
    }
    let Some(&row) = rows.get(output(next)) else {
        return Ok(());
    };
    let kind = if packed { "bit extents" } else { "extents" };
    Err(StorageError::FormatMismatch(format!(
        "row {row} is outside sparse-patch {kind}"
    )))
}

pub(crate) fn read_stman_scalar_column(
    path: &Path,
    columns: &[ColumnDescContents],
    target_col_idx: usize,
    byte_order: ByteOrder,
) -> Result<Option<Vec<Option<ScalarValue>>>, StorageError> {
    let layouts = parse_sparse_column_layouts(path, columns, byte_order)?;
    let Some(layout) = layouts
        .get(target_col_idx)
        .and_then(|layout| layout.as_ref())
    else {
        return Ok(None);
    };
    let column = columns.get(target_col_idx).ok_or_else(|| {
        StorageError::FormatMismatch(format!(
            "target StManAipsIO scalar column index {target_col_idx} is out of range"
        ))
    })?;

    let mut file = std::fs::File::open(path)?;
    match layout {
        SparseColumnLayout::ScalarBoolPacked { extents } => {
            let total_rows: usize = extents.iter().map(|e| e.row_count).sum();
            let mut values = Vec::with_capacity(total_rows);
            for extent in extents {
                file.seek(SeekFrom::Start(extent.values_start))?;
                let mut packed = vec![0u8; extent.row_count.div_ceil(8)];
                file.read_exact(&mut packed)?;
                for row_offset in 0..extent.row_count {
                    let byte = packed[row_offset / 8];
                    let flag = ((byte >> (row_offset % 8)) & 1) != 0;
                    let scalar = ScalarValue::Bool(flag);
                    if column.omits_scalar(&scalar) {
                        values.push(None);
                    } else {
                        values.push(Some(scalar));
                    }
                }
            }
            Ok(Some(values))
        }
        SparseColumnLayout::ScalarFixed { data_type, extents } => {
            let total_rows: usize = extents.iter().map(|e| e.row_count).sum();
            let mut values = Vec::with_capacity(total_rows);
            for extent in extents {
                file.seek(SeekFrom::Start(extent.values_start))?;
                let byte_len = extent
                    .row_count
                    .checked_mul(extent.row_width_bytes)
                    .ok_or_else(|| {
                        StorageError::FormatMismatch("scalar extent byte length overflow".into())
                    })?;
                let mut raw = vec![0u8; byte_len];
                file.read_exact(&mut raw)?;
                for chunk in raw.chunks_exact(extent.row_width_bytes) {
                    let scalar = decode_fixed_scalar_value(*data_type, chunk)?;
                    if column.omits_scalar(&scalar) {
                        values.push(None);
                    } else {
                        values.push(Some(scalar));
                    }
                }
            }
            Ok(Some(values))
        }
        _ => Ok(None),
    }
}

pub(super) fn sparse_header(
    path: &Path,
    column_count: usize,
) -> Result<(std::fs::File, ObjectHeader, usize, Vec<CasacoreDataType>), StorageError> {
    let mut file = std::fs::File::open(path)?;
    let file_len = file.metadata()?.len();
    let magic = read_be_u32(&mut file)?;
    if magic != AIPSIO_TOP_LEVEL_MAGIC {
        return Err(StorageError::FormatMismatch(format!(
            "StManAipsIO file missing top-level magic: {magic:#x}"
        )));
    }
    let top = read_object_header(&mut file, file_len)?;
    if top.type_name != "StManAipsIO" {
        return Err(StorageError::FormatMismatch(format!(
            "expected StManAipsIO top-level object, found {}",
            top.type_name
        )));
    }

    if top.version >= 2 {
        let name_len = read_be_u32(&mut file)?;
        let next = file
            .stream_position()?
            .checked_add(u64::from(name_len))
            .ok_or_else(|| {
                StorageError::FormatMismatch("StManAipsIO manager name length overflow".into())
            })?;
        if next > top.object_end {
            return Err(StorageError::FormatMismatch(
                "StManAipsIO manager name exceeds top-level object".into(),
            ));
        }
        file.seek(SeekFrom::Start(next))?;
    }
    let _seq_nr = read_be_u32(&mut file)?;
    let _uniq_nr = read_be_u32(&mut file)?;
    let nrrow = read_be_u32(&mut file)? as usize;
    let ncol = read_be_u32(&mut file)? as usize;
    if ncol != column_count {
        return Err(StorageError::FormatMismatch(format!(
            "StManAipsIO column count mismatch: file has {ncol}, expected {}",
            column_count
        )));
    }

    let pos = file.stream_position()?;
    let dtype_bytes = ncol
        .checked_mul(size_of::<i32>())
        .and_then(|n| u64::try_from(n).ok())
        .ok_or_else(|| StorageError::FormatMismatch("StManAipsIO dtype table overflow".into()))?;
    if pos
        .checked_add(dtype_bytes)
        .is_none_or(|end| end > top.object_end)
    {
        return Err(StorageError::FormatMismatch(
            "StManAipsIO dtype table exceeds top-level object".into(),
        ));
    }

    let mut data_types = Vec::with_capacity(ncol);
    for _ in 0..ncol {
        let dt_i32 = read_be_i32(&mut file)?;
        let dt = CasacoreDataType::from_i32(dt_i32).ok_or_else(|| {
            StorageError::FormatMismatch(format!("unknown StManAipsIO dtype tag: {dt_i32}"))
        })?;
        data_types.push(dt);
    }

    Ok((file, top, nrrow, data_types))
}

pub(super) fn parse_sparse_column_layouts(
    path: &Path,
    columns: &[ColumnDescContents],
    byte_order: ByteOrder,
) -> Result<Vec<Option<SparseColumnLayout>>, StorageError> {
    if byte_order != ByteOrder::BigEndian {
        return Ok(vec![None; columns.len()]);
    }

    let (mut file, top, nrrow, data_types) = sparse_header(path, columns.len())?;
    let array_file_small = std::fs::metadata(indirect_array_file_path(path))
        .is_ok_and(|metadata| metadata.len() < u64::from(LARGE_OFFSET_MARKER));
    let ncol = columns.len();
    let mut layouts = Vec::with_capacity(ncol);
    for (col_desc, data_type) in columns.iter().zip(data_types) {
        let column_header = read_object_header(&mut file, top.object_end)?;
        let layout = match column_header.type_name.as_str() {
            "StManColumnIndArrayAipsIO" => {
                // Version 1 uses per-column `.fNi<seqnr>` files; decline sparse patch.
                if column_header.version < 2 {
                    None
                } else {
                    let _compat_dtype = read_be_i32(&mut file)?;
                    let _seqnr = read_be_i32(&mut file)?;
                    let inner = read_object_header(&mut file, column_header.object_end)?;
                    if inner.type_name != "StManColumnAipsIO" {
                        None
                    } else {
                        let stored_nrrow = read_be_u32(&mut file)? as usize;
                        if stored_nrrow != nrrow {
                            None
                        } else {
                            parse_indirect_offsets_layout(
                                &mut file,
                                stored_nrrow,
                                data_type,
                                array_file_small,
                                inner.object_end,
                            )?
                        }
                    }
                }
            }
            "StManColumnAipsIO" => {
                let stored_nrrow = read_be_u32(&mut file)? as usize;
                if stored_nrrow != nrrow {
                    None
                } else {
                    parse_scalar_layout(
                        &mut file,
                        stored_nrrow,
                        data_type,
                        column_header.object_end,
                    )?
                }
            }
            "StManColumnArrayAipsIO" => {
                let inner = read_object_header(&mut file, column_header.object_end)?;
                if inner.type_name != "StManColumnAipsIO" {
                    None
                } else {
                    let stored_nrrow = read_be_u32(&mut file)? as usize;
                    if stored_nrrow != nrrow {
                        None
                    } else {
                        parse_direct_array_layout(
                            &mut file,
                            stored_nrrow,
                            col_desc,
                            data_type,
                            inner.object_end,
                        )?
                    }
                }
            }
            _ => None,
        };
        file.seek(SeekFrom::Start(column_header.object_end))?;
        layouts.push(layout);
    }

    file.seek(SeekFrom::Start(top.object_end))?;
    Ok(layouts)
}

pub(super) fn parse_scalar_layout(
    file: &mut std::fs::File,
    nrrow: usize,
    data_type: CasacoreDataType,
    expected_end: u64,
) -> Result<Option<SparseColumnLayout>, StorageError> {
    if data_type == CasacoreDataType::TpBool {
        let mut extents = Vec::new();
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
                    "StManAipsIO bool scalar extent exceeds row count".into(),
                ));
            }
            let stored_count = read_be_u32(file)? as usize;
            if stored_count != row_count {
                return Ok(None);
            }
            let values_start = file.stream_position()?;
            let packed_bytes = u64::try_from(row_count.div_ceil(8)).map_err(|_| {
                StorageError::FormatMismatch("bool scalar extent length overflow".into())
            })?;
            let next_pos = values_start
                .checked_add(packed_bytes)
                .filter(|&end| end <= expected_end)
                .ok_or_else(|| {
                    StorageError::FormatMismatch(
                        "StManAipsIO bool scalar extent exceeds column object".into(),
                    )
                })?;
            file.seek(SeekFrom::Start(next_pos))?;
            extents.push(BitExtentLayout {
                row_start,
                row_count,
                values_start,
            });
            row_start += row_count;
        }
        if file.stream_position()? != expected_end {
            return Err(StorageError::FormatMismatch(
                "StManAipsIO bool scalar column length mismatch".into(),
            ));
        }
        return Ok(Some(SparseColumnLayout::ScalarBoolPacked { extents }));
    }

    let Some(row_width_bytes) = scalar_fixed_width_bytes(data_type) else {
        return Ok(None);
    };
    let mut extents = Vec::new();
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
                "StManAipsIO scalar extent exceeds row count".into(),
            ));
        }
        let stored_count = read_be_u32(file)? as usize;
        if stored_count != row_count {
            return Ok(None);
        }
        let values_start = file.stream_position()?;
        let byte_len = row_count
            .checked_mul(row_width_bytes)
            .and_then(|n| u64::try_from(n).ok())
            .ok_or_else(|| StorageError::FormatMismatch("scalar extent length overflow".into()))?;
        let next_pos = values_start
            .checked_add(byte_len)
            .filter(|&end| end <= expected_end)
            .ok_or_else(|| {
                StorageError::FormatMismatch(
                    "StManAipsIO scalar extent exceeds column object".into(),
                )
            })?;
        file.seek(SeekFrom::Start(next_pos))?;
        extents.push(ExtentLayout {
            row_start,
            row_count,
            values_start,
            row_width_bytes,
        });
        row_start += row_count;
    }
    if file.stream_position()? != expected_end {
        return Err(StorageError::FormatMismatch(
            "StManAipsIO scalar column length mismatch".into(),
        ));
    }
    Ok(Some(SparseColumnLayout::ScalarFixed { data_type, extents }))
}

pub(super) fn parse_direct_array_layout(
    file: &mut std::fs::File,
    nrrow: usize,
    col_desc: &ColumnDescContents,
    data_type: CasacoreDataType,
    expected_end: u64,
) -> Result<Option<SparseColumnLayout>, StorageError> {
    // The fixed-width patch encoder cannot overwrite packed Bool rows.
    if data_type == CasacoreDataType::TpBool || col_desc.shape.is_empty() {
        return Ok(None);
    }
    let Some(elem_width) = scalar_fixed_width_bytes(data_type) else {
        return Ok(None);
    };
    let (_, elements_per_row) = checked_shape(&col_desc.shape)?;
    if elements_per_row == 0 {
        return Ok(None);
    }
    let row_width_bytes = elements_per_row.checked_mul(elem_width).ok_or_else(|| {
        StorageError::FormatMismatch("direct-array row width overflow".to_string())
    })?;
    let mut extents = Vec::new();
    let mut row_start = 0usize;
    while row_start < nrrow {
        let Some(extent) = direct_extent(
            file,
            nrrow,
            row_start,
            elements_per_row,
            row_width_bytes,
            expected_end,
        )?
        else {
            return Ok(None);
        };
        row_start += extent.row_count;
        extents.push(extent);
    }
    if file.stream_position()? != expected_end {
        return Ok(None);
    }
    Ok(Some(SparseColumnLayout::DirectArrayFixed {
        data_type,
        extents,
    }))
}

/// Read the next extent header and advance to its end, leaving the
/// numerical payload on disk.
pub(super) fn direct_extent(
    file: &mut std::fs::File,
    count: usize,
    row_start: usize,
    elements: usize,
    row_width_bytes: usize,
    expected_end: u64,
) -> Result<Option<ExtentLayout>, StorageError> {
    let raw = read_be_u32(file)? as usize;
    let row_count = if raw == 0 { count - row_start } else { raw };
    let total = read_be_u32(file)? as usize;
    if row_count > count - row_start || row_count.checked_mul(elements) != Some(total) {
        return Ok(None);
    }
    let values_start = file.stream_position()?;
    let byte_len = row_count
        .checked_mul(row_width_bytes)
        .and_then(|n| u64::try_from(n).ok())
        .ok_or_else(|| {
            StorageError::FormatMismatch("direct array extent length overflow".into())
        })?;
    let Some(next_pos) = values_start
        .checked_add(byte_len)
        .filter(|&end| end <= expected_end)
    else {
        return Ok(None);
    };
    file.seek(SeekFrom::Start(next_pos))?;
    Ok(Some(ExtentLayout {
        row_start,
        row_count,
        values_start,
        row_width_bytes,
    }))
}

pub(super) fn read_object_header(
    file: &mut std::fs::File,
    max_end: u64,
) -> Result<ObjectHeader, StorageError> {
    let len_pos = file.stream_position()?;
    if len_pos.checked_add(4).is_none_or(|p| p > max_end) {
        return Err(StorageError::FormatMismatch(
            "AipsIO object header exceeds enclosing boundary".into(),
        ));
    }
    let len = read_be_u32(file)?;
    if len == AIPSIO_TOP_LEVEL_MAGIC {
        return Err(StorageError::FormatMismatch(
            "unsupported unknown-length AipsIO object in sparse reader".into(),
        ));
    }
    let object_end = len_pos
        .checked_add(u64::from(len))
        .filter(|&end| end <= max_end)
        .ok_or_else(|| {
            StorageError::FormatMismatch(format!(
                "AipsIO object length {len} exceeds enclosing boundary {max_end}"
            ))
        })?;
    let type_name = read_be_string(file, object_end)?;
    if file
        .stream_position()?
        .checked_add(4)
        .is_none_or(|p| p > object_end)
    {
        return Err(StorageError::FormatMismatch(format!(
            "AipsIO object '{type_name}' length {len} is smaller than its header"
        )));
    }
    let version = read_be_u32(file)?;
    Ok(ObjectHeader {
        type_name,
        version,
        object_end,
    })
}

pub(super) fn locate_extent_slot(
    extents: &[ExtentLayout],
    row_index: usize,
) -> Result<(u64, usize), StorageError> {
    for extent in extents {
        if let Some(local) = row_index.checked_sub(extent.row_start)
            && local < extent.row_count
        {
            let byte_offset = local
                .checked_mul(extent.row_width_bytes)
                .and_then(|n| u64::try_from(n).ok())
                .and_then(|n| extent.values_start.checked_add(n))
                .ok_or_else(|| {
                    StorageError::FormatMismatch("sparse extent slot offset overflow".into())
                })?;
            return Ok((byte_offset, extent.row_width_bytes));
        }
    }
    Err(StorageError::FormatMismatch(format!(
        "row {row_index} is outside sparse-patch extents"
    )))
}

pub(super) fn locate_bit_extent_slot(
    extents: &[BitExtentLayout],
    row_index: usize,
) -> Result<(u64, usize), StorageError> {
    for extent in extents {
        if let Some(row_offset) = row_index.checked_sub(extent.row_start)
            && row_offset < extent.row_count
        {
            let byte_pos = extent
                .values_start
                .checked_add((row_offset / 8) as u64)
                .ok_or_else(|| {
                    StorageError::FormatMismatch("sparse bit extent slot offset overflow".into())
                })?;
            return Ok((byte_pos, row_offset % 8));
        }
    }
    Err(StorageError::FormatMismatch(format!(
        "row {row_index} is outside sparse-patch bit extents"
    )))
}

pub(super) fn scalar_fixed_width_bytes(data_type: CasacoreDataType) -> Option<usize> {
    match data_type {
        CasacoreDataType::TpBool | CasacoreDataType::TpUChar | CasacoreDataType::TpChar => Some(1),
        CasacoreDataType::TpShort | CasacoreDataType::TpUShort => Some(2),
        CasacoreDataType::TpInt | CasacoreDataType::TpUInt | CasacoreDataType::TpFloat => Some(4),
        CasacoreDataType::TpDouble | CasacoreDataType::TpInt64 | CasacoreDataType::TpComplex => {
            Some(8)
        }
        CasacoreDataType::TpDComplex => Some(16),
        _ => None,
    }
}

pub(super) fn decode_fixed_scalar_value(
    data_type: CasacoreDataType,
    bytes: &[u8],
) -> Result<ScalarValue, StorageError> {
    let scalar = match data_type {
        CasacoreDataType::TpUChar | CasacoreDataType::TpChar => {
            let [byte] = bytes else {
                return Err(StorageError::FormatMismatch(
                    "invalid u8 scalar width".to_string(),
                ));
            };
            ScalarValue::UInt8(*byte)
        }
        CasacoreDataType::TpShort => {
            ScalarValue::Int16(i16::from_be_bytes(bytes.try_into().map_err(|_| {
                StorageError::FormatMismatch("invalid i16 scalar width".to_string())
            })?))
        }
        CasacoreDataType::TpUShort => {
            ScalarValue::UInt16(u16::from_be_bytes(bytes.try_into().map_err(|_| {
                StorageError::FormatMismatch("invalid u16 scalar width".to_string())
            })?))
        }
        CasacoreDataType::TpInt => {
            ScalarValue::Int32(i32::from_be_bytes(bytes.try_into().map_err(|_| {
                StorageError::FormatMismatch("invalid i32 scalar width".to_string())
            })?))
        }
        CasacoreDataType::TpUInt => {
            ScalarValue::UInt32(u32::from_be_bytes(bytes.try_into().map_err(|_| {
                StorageError::FormatMismatch("invalid u32 scalar width".to_string())
            })?))
        }
        CasacoreDataType::TpInt64 => {
            ScalarValue::Int64(i64::from_be_bytes(bytes.try_into().map_err(|_| {
                StorageError::FormatMismatch("invalid i64 scalar width".to_string())
            })?))
        }
        CasacoreDataType::TpFloat => {
            ScalarValue::Float32(f32::from_be_bytes(bytes.try_into().map_err(|_| {
                StorageError::FormatMismatch("invalid f32 scalar width".to_string())
            })?))
        }
        CasacoreDataType::TpDouble => {
            ScalarValue::Float64(f64::from_be_bytes(bytes.try_into().map_err(|_| {
                StorageError::FormatMismatch("invalid f64 scalar width".to_string())
            })?))
        }
        CasacoreDataType::TpComplex => {
            if bytes.len() != 8 {
                return Err(StorageError::FormatMismatch(
                    "invalid complex32 scalar width".to_string(),
                ));
            }
            ScalarValue::Complex32(casa_core::Complex32 {
                re: f32::from_be_bytes(bytes[0..4].try_into().expect("slice width checked")),
                im: f32::from_be_bytes(bytes[4..8].try_into().expect("slice width checked")),
            })
        }
        CasacoreDataType::TpDComplex => {
            if bytes.len() != 16 {
                return Err(StorageError::FormatMismatch(
                    "invalid complex64 scalar width".to_string(),
                ));
            }
            ScalarValue::Complex64(casa_core::Complex64 {
                re: f64::from_be_bytes(bytes[0..8].try_into().expect("slice width checked")),
                im: f64::from_be_bytes(bytes[8..16].try_into().expect("slice width checked")),
            })
        }
        other => {
            return Err(StorageError::FormatMismatch(format!(
                "unsupported direct StManAipsIO scalar decode for {other:?}"
            )));
        }
    };
    Ok(scalar)
}

pub(super) fn direct_row_bytes(kind: CasacoreDataType, elements: usize) -> Option<usize> {
    if kind == CasacoreDataType::TpBool {
        Some(elements.div_ceil(8))
    } else {
        scalar_fixed_width_bytes(kind)?.checked_mul(elements)
    }
}

pub(super) fn decode_fixed_array_value(
    data_type: CasacoreDataType,
    shape: &[usize],
    bytes: &[u8],
    column_name: &str,
) -> Result<ArrayValue, StorageError> {
    let elem_width = scalar_fixed_width_bytes(data_type).ok_or_else(|| {
        StorageError::FormatMismatch(format!(
            "unsupported direct StManAipsIO array type {data_type:?}"
        ))
    })?;
    let elements_per_row = checked_shape_product(shape)?;
    if Some(bytes.len()) != direct_row_bytes(data_type, elements_per_row) {
        return Err(StorageError::FormatMismatch(format!(
            "direct StManAipsIO array column '{column_name}' row width {} does not match shape {:?} and type {:?}",
            bytes.len(),
            shape,
            data_type
        )));
    }

    macro_rules! decode_be {
        ($ty:ty, $variant:ident) => {{
            let values = bytes
                .chunks_exact(elem_width)
                .map(|c| <$ty>::from_be_bytes(c.try_into().expect("chunk width")))
                .collect();
            Ok(ArrayValue::$variant(array_from_fixed_row(shape, values)?))
        }};
    }

    match data_type {
        CasacoreDataType::TpBool => {
            let values = crate::storage::canonical::read_bool_bits(bytes, 0, elements_per_row);
            Ok(ArrayValue::Bool(array_from_fixed_row(shape, values)?))
        }
        CasacoreDataType::TpUChar | CasacoreDataType::TpChar => Ok(ArrayValue::UInt8(
            array_from_fixed_row(shape, bytes.to_vec())?,
        )),
        CasacoreDataType::TpShort => decode_be!(i16, Int16),
        CasacoreDataType::TpUShort => decode_be!(u16, UInt16),
        CasacoreDataType::TpInt => decode_be!(i32, Int32),
        CasacoreDataType::TpUInt => decode_be!(u32, UInt32),
        CasacoreDataType::TpInt64 => decode_be!(i64, Int64),
        CasacoreDataType::TpFloat => decode_be!(f32, Float32),
        CasacoreDataType::TpDouble => decode_be!(f64, Float64),
        CasacoreDataType::TpComplex => {
            let values = bytes
                .chunks_exact(elem_width)
                .map(|c| casa_core::Complex32 {
                    re: f32::from_be_bytes(c[0..4].try_into().expect("chunk width")),
                    im: f32::from_be_bytes(c[4..8].try_into().expect("chunk width")),
                })
                .collect();
            Ok(ArrayValue::Complex32(array_from_fixed_row(shape, values)?))
        }
        CasacoreDataType::TpDComplex => {
            let values = bytes
                .chunks_exact(elem_width)
                .map(|c| casa_core::Complex64 {
                    re: f64::from_be_bytes(c[0..8].try_into().expect("chunk width")),
                    im: f64::from_be_bytes(c[8..16].try_into().expect("chunk width")),
                })
                .collect();
            Ok(ArrayValue::Complex64(array_from_fixed_row(shape, values)?))
        }
        other => Err(StorageError::FormatMismatch(format!(
            "unsupported direct StManAipsIO array decode for {other:?}"
        ))),
    }
}

pub(super) fn array_from_fixed_row<T: Clone>(
    shape: &[usize],
    values: Vec<T>,
) -> Result<ArrayD<T>, StorageError> {
    ArrayD::from_shape_vec(IxDyn(shape).f(), values)
        .map_err(|err| StorageError::FormatMismatch(format!("array shape: {err}")))
}

pub(super) fn encode_fixed_scalar_value(
    data_type: CasacoreDataType,
    value: &ScalarValue,
) -> Result<Vec<u8>, StorageError> {
    let bytes = match (data_type, value) {
        (CasacoreDataType::TpBool, ScalarValue::Bool(v)) => vec![u8::from(*v)],
        (CasacoreDataType::TpUChar, ScalarValue::UInt8(v))
        | (CasacoreDataType::TpChar, ScalarValue::UInt8(v)) => vec![*v],
        (CasacoreDataType::TpShort, ScalarValue::Int16(v)) => v.to_be_bytes().to_vec(),
        (CasacoreDataType::TpUShort, ScalarValue::UInt16(v)) => v.to_be_bytes().to_vec(),
        (CasacoreDataType::TpInt, ScalarValue::Int32(v)) => v.to_be_bytes().to_vec(),
        (CasacoreDataType::TpUInt, ScalarValue::UInt32(v)) => v.to_be_bytes().to_vec(),
        (CasacoreDataType::TpInt64, ScalarValue::Int64(v)) => v.to_be_bytes().to_vec(),
        (CasacoreDataType::TpFloat, ScalarValue::Float32(v)) => v.to_be_bytes().to_vec(),
        (CasacoreDataType::TpDouble, ScalarValue::Float64(v)) => v.to_be_bytes().to_vec(),
        (CasacoreDataType::TpComplex, ScalarValue::Complex32(v)) => {
            let mut bytes = Vec::with_capacity(8);
            bytes.extend_from_slice(&v.re.to_be_bytes());
            bytes.extend_from_slice(&v.im.to_be_bytes());
            bytes
        }
        (CasacoreDataType::TpDComplex, ScalarValue::Complex64(v)) => {
            let mut bytes = Vec::with_capacity(16);
            bytes.extend_from_slice(&v.re.to_be_bytes());
            bytes.extend_from_slice(&v.im.to_be_bytes());
            bytes
        }
        _ => {
            return Err(StorageError::FormatMismatch(format!(
                "unsupported sparse scalar patch for type {data_type:?} value {value:?}"
            )));
        }
    };
    Ok(bytes)
}

pub(super) fn encode_fixed_array_row(
    data_type: CasacoreDataType,
    value: &ArrayValue,
) -> Result<Vec<u8>, StorageError> {
    let mut encoded = Vec::new();
    macro_rules! encode_be {
        ($arr:expr) => {{
            for value in fortran_cow($arr).iter() {
                encoded.extend_from_slice(&value.to_be_bytes());
            }
        }};
    }
    match (data_type, value) {
        (CasacoreDataType::TpBool, _) | (_, ArrayValue::String(_)) => {
            return Err(StorageError::FormatMismatch(format!(
                "unsupported sparse direct-array patch for {data_type:?}"
            )));
        }
        (CasacoreDataType::TpUChar, ArrayValue::UInt8(arr))
        | (CasacoreDataType::TpChar, ArrayValue::UInt8(arr)) => {
            encoded.extend_from_slice(&fortran_cow(arr));
        }
        (CasacoreDataType::TpShort, ArrayValue::Int16(arr)) => encode_be!(arr),
        (CasacoreDataType::TpUShort, ArrayValue::UInt16(arr)) => encode_be!(arr),
        (CasacoreDataType::TpInt, ArrayValue::Int32(arr)) => encode_be!(arr),
        (CasacoreDataType::TpUInt, ArrayValue::UInt32(arr)) => encode_be!(arr),
        (CasacoreDataType::TpInt64, ArrayValue::Int64(arr)) => encode_be!(arr),
        (CasacoreDataType::TpFloat, ArrayValue::Float32(arr)) => encode_be!(arr),
        (CasacoreDataType::TpDouble, ArrayValue::Float64(arr)) => encode_be!(arr),
        (CasacoreDataType::TpComplex, ArrayValue::Complex32(arr)) => {
            for value in fortran_cow(arr).iter() {
                encoded.extend_from_slice(&value.re.to_be_bytes());
                encoded.extend_from_slice(&value.im.to_be_bytes());
            }
        }
        (CasacoreDataType::TpDComplex, ArrayValue::Complex64(arr)) => {
            for value in fortran_cow(arr).iter() {
                encoded.extend_from_slice(&value.re.to_be_bytes());
                encoded.extend_from_slice(&value.im.to_be_bytes());
            }
        }
        _ => {
            return Err(StorageError::FormatMismatch(format!(
                "unsupported sparse direct-array patch for type {data_type:?}"
            )));
        }
    }
    Ok(encoded)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io;

    fn record_reads<'a>(
        data: &'a [u8],
        reads: &'a mut Vec<(u64, usize)>,
    ) -> impl FnMut(&mut [u8], u64) -> io::Result<()> + 'a {
        move |bytes, offset| {
            reads.push((offset, bytes.len()));
            (&data[offset as usize..]).read_exact(bytes)
        }
    }

    #[test]
    fn packed_flags_restart_at_each_extent_and_skip_unused_bytes() {
        let mut reads = Vec::new();
        // Eleven flags, a gap for the next extent header, then 17 flags.
        let data = [0x81, 0x04, 0xff, 0xff, 0x02, 0xff, 0x01];
        let rows = [11, 10, 27, 8, 0, 7, 12, 11];
        let mut flags = [false; 8];
        read_scalar_extents(
            record_reads(&data, &mut reads),
            &rows,
            CasacoreDataType::TpBool,
            [(0, 11, 0), (11, 17, 4)].into_iter(),
            |i, value| {
                let ScalarValue::Bool(flag) = value else {
                    panic!()
                };
                flags[i] = flag;
            },
        )
        .unwrap();
        assert_eq!(flags, [false, true, true, false, true, true, true, false]);
        assert_eq!(reads, [(0, 2), (4, 1), (6, 1)]);
    }

    #[test]
    fn selected_integers_share_bounded_reads_and_require_all_requested_bytes() {
        let mut reads = Vec::new();
        let data = (0..4097_i32).flat_map(i32::to_be_bytes).collect::<Vec<_>>();
        let rows = (0..4096).chain([4095, 4096]).collect::<Vec<_>>();
        let mut values = vec![None; rows.len()];
        read_scalar_extents(
            record_reads(&data, &mut reads),
            &rows,
            CasacoreDataType::TpInt,
            [(0, 4098, 0)].into_iter(),
            |i, value| values[i] = Some(value),
        )
        .unwrap();
        for (&row, value) in rows.iter().zip(values) {
            assert_eq!(value, Some(ScalarValue::Int32(row as i32)));
        }
        assert!(reads.len() < 16);
        assert!(reads.iter().all(|&(_, len)| len <= 4096));
        assert_eq!(reads.iter().map(|&(_, len)| len).sum::<usize>(), 4097 * 4);
        let error = read_scalar_extents(
            record_reads(&data, &mut reads),
            &[4096, 4097],
            CasacoreDataType::TpInt,
            [(0, 4098, 0)].into_iter(),
            |_, _| panic!("a short run must fail"),
        )
        .unwrap_err();
        assert!(
            matches!(error, StorageError::Io(err) if err.kind() == io::ErrorKind::UnexpectedEof)
        );
    }

    #[test]
    fn sparse_scalar_guards_prevent_past_eof_oom_underflow_and_bad_uchar_width() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("huge_scalar.f0");
        let mut io = AipsIo::open(&path, AipsOpenOption::New).unwrap();
        io.putstart("StManAipsIO", 2).unwrap();
        io.put_string("").unwrap();
        for f in [0, 0, 1_000_000_000, 1] {
            io.put_u32(f).unwrap();
        }
        io.put_i32(CasacoreDataType::TpDComplex as i32).unwrap();
        io.putstart("StManColumnAipsIO", 2).unwrap();
        io.put_u32(1_000_000_000).unwrap();
        io.put_u32(1_000_000_000).unwrap();
        io.put_u32(1_000_000_000).unwrap();
        io.putend().unwrap();
        io.putend().unwrap();
        io.close().unwrap();

        let cols = vec![ColumnDescContents {
            class_name: String::new(),
            col_name: "Z".to_string(),
            comment: String::new(),
            data_manager_type: "StManAipsIO".to_string(),
            data_manager_group: "StandardStMan".to_string(),
            data_type: CasacoreDataType::TpDComplex,
            option: 0,
            nrdim: 0,
            shape: vec![],
            max_length: 0,
            scalar_default: crate::schema::ScalarDefault::default(),
            keywords: RecordValue::default(),
            is_array: false,
            primitive_type: Some(PrimitiveType::Complex64),
        }];
        let err = read_stman_scalar_column(&path, &cols, 0, ByteOrder::BigEndian).unwrap_err();
        assert!(matches!(err, StorageError::FormatMismatch(_)), "{err:?}");

        // read_scalar_extents must return Err instead of panicking on underflow when row < start.
        let mut reads = Vec::new();
        let data = [0u8; 16];
        let err = read_scalar_extents(
            record_reads(&data, &mut reads),
            &[2],
            CasacoreDataType::TpInt,
            [(5, 4, 0)].into_iter(),
            |_, _| panic!("must not emit value"),
        )
        .unwrap_err();
        assert!(matches!(err, StorageError::FormatMismatch(_)), "{err:?}");

        // decode_fixed_scalar_value rejects multi-byte slice for TpUChar.
        let err = decode_fixed_scalar_value(CasacoreDataType::TpUChar, &[1, 2]).unwrap_err();
        assert!(matches!(err, StorageError::FormatMismatch(_)), "{err:?}");
    }
}
