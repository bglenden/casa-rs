// SPDX-License-Identifier: LGPL-3.0-or-later

use std::fs::File;
use std::io::{Seek, SeekFrom, Write};
use std::path::Path;

use super::super::stman_array_file::StManArrayFileWriter;
use super::{
    CasacoreDataType, ColumnDescContents, ColumnSources, EncodedCells, ISM_BUCKET_FALLBACK_ROWS,
    ISM_BUCKET_MIN_ROWS, ISM_BUCKET_TARGET_ROWS, ISM_HEADER_SIZE, ISM_MAX_AUTO_BUCKET_SIZE,
    ISM_MAX_BUCKET_SIZE, ISM_MIN_BUCKET_SIZE, ISM_UINT_SIZE, ISM_VAR_ELEMENT_ESTIMATE_BYTES,
    SCALAR_BLOCK_CELLS, StorageError, encode_cell, is_ism_indirect_array, ism_element_size,
    serialize_ism_dm_blob, serialize_ism_header, serialize_ism_index,
    write_ism_file_scalar_run_columns,
};

/// Compute each column's `(data_type, element_count)` and the automatic bucket
/// size using casacore 3.7.1 `ISMBase::init()` (`tables/DataMan/ISMBase.cc`)
/// and `ISMColumn::init()` (`tables/DataMan/ISMColumn.cc`).
///
/// Targets 100 rows with a 32,768-byte floor and 327,680-byte soft ceiling,
/// stepping down to 10 rows and then `max(2 rows, 327_680)`, and rejects sizes
/// reaching the 28-bit offset limit (`1 << 28`). Variable-length string
/// elements count `4 * (nrelem + 1)` fixed bytes plus 32 estimated variable
/// bytes per element; indirect arrays occupy one 8-byte `Int64` offset.
pub(super) fn ism_source_layout(
    col_descs: &[ColumnDescContents],
) -> Result<(Vec<(CasacoreDataType, usize)>, u32), StorageError> {
    if let Some(col_desc) = col_descs.iter().find(|col_desc| col_desc.is_record()) {
        return Err(StorageError::FormatMismatch(format!(
            "ISM column source writer stores scalars and fixed-shape arrays, not column {}",
            col_desc.col_name
        )));
    }
    let col_info: Vec<(CasacoreDataType, usize)> = col_descs
        .iter()
        .map(|c| {
            if is_ism_indirect_array(c) {
                return Ok((CasacoreDataType::TpInt64, 1));
            }
            let dt = CasacoreDataType::from_primitive_type(c.require_primitive_type()?, false);
            let nrelem = c.shape.iter().try_fold(1usize, |acc, &dim| {
                let extent = usize::try_from(dim).map_err(|_| {
                    StorageError::FormatMismatch(format!(
                        "ISM column {} has negative shape extent {dim}",
                        c.col_name
                    ))
                })?;
                acc.checked_mul(extent).ok_or_else(|| {
                    StorageError::FormatMismatch(format!(
                        "ISM column {} shape product overflows usize",
                        c.col_name
                    ))
                })
            })?;
            Ok((dt, if c.is_array { nrelem } else { 1 }))
        })
        .collect::<Result<_, StorageError>>()?;
    let header_size = ISM_UINT_SIZE * (col_descs.len() + 1);
    let mut fixed_size = 0usize;
    let mut var_size = 0usize;
    for &(dt, nrelem) in &col_info {
        fixed_size = fixed_size
            .checked_add(2 * ISM_UINT_SIZE)
            .ok_or_else(|| StorageError::FormatMismatch("ISM fixed size overflow".to_string()))?;
        let fixed_len = if dt == CasacoreDataType::TpBool {
            nrelem.div_ceil(8)
        } else {
            ism_element_size(dt).checked_mul(nrelem).ok_or_else(|| {
                StorageError::FormatMismatch("ISM column element size overflow".to_string())
            })?
        };
        if dt == CasacoreDataType::TpString || fixed_len == 0 {
            let len_header = nrelem
                .checked_add(1)
                .and_then(|n| ISM_UINT_SIZE.checked_mul(n))
                .ok_or_else(|| {
                    StorageError::FormatMismatch("ISM string length header overflow".to_string())
                })?;
            let var_bytes = ISM_VAR_ELEMENT_ESTIMATE_BYTES
                .checked_mul(nrelem)
                .ok_or_else(|| {
                    StorageError::FormatMismatch("ISM variable size estimate overflow".to_string())
                })?;
            fixed_size = fixed_size.checked_add(len_header).ok_or_else(|| {
                StorageError::FormatMismatch("ISM fixed size overflow".to_string())
            })?;
            var_size = var_size.checked_add(var_bytes).ok_or_else(|| {
                StorageError::FormatMismatch("ISM variable size overflow".to_string())
            })?;
        } else {
            fixed_size = fixed_size.checked_add(fixed_len).ok_or_else(|| {
                StorageError::FormatMismatch("ISM fixed size overflow".to_string())
            })?;
        }
    }
    let row_size = fixed_size.checked_add(var_size).ok_or_else(|| {
        StorageError::FormatMismatch("ISM row size estimate overflow".to_string())
    })?;
    let auto_bucket = |rows: usize| {
        row_size
            .checked_mul(rows)
            .and_then(|bytes| header_size.checked_add(bytes))
    };
    let mut bucket_size = auto_bucket(ISM_BUCKET_TARGET_ROWS).unwrap_or(usize::MAX);
    if bucket_size < ISM_MIN_BUCKET_SIZE {
        bucket_size = ISM_MIN_BUCKET_SIZE;
    } else if bucket_size > ISM_MAX_AUTO_BUCKET_SIZE {
        bucket_size = match auto_bucket(ISM_BUCKET_FALLBACK_ROWS) {
            Some(size) if size <= ISM_MAX_AUTO_BUCKET_SIZE => size,
            _ => auto_bucket(ISM_BUCKET_MIN_ROWS)
                .ok_or_else(|| {
                    StorageError::FormatMismatch(
                        "IncrementalStMan bucket size exceeds 28 bits".to_string(),
                    )
                })?
                .max(ISM_MAX_AUTO_BUCKET_SIZE),
        };
    }
    if bucket_size >= ISM_MAX_BUCKET_SIZE {
        return Err(StorageError::FormatMismatch(format!(
            "IncrementalStMan bucket size {bucket_size} exceeds 28 bits (>= {ISM_MAX_BUCKET_SIZE})"
        )));
    }
    let bucket_size = u32::try_from(bucket_size).map_err(|_| {
        StorageError::FormatMismatch("IncrementalStMan bucket size exceeds u32".to_string())
    })?;
    Ok((col_info, bucket_size))
}

/// Write an IncrementalStMan file from column sources, a block of cells at
/// a time: scalars and fixed-shape arrays, in buckets of
/// [`ism_source_layout`]'s size. A bucket starts with each column's value
/// at its first row and then holds each value that changes; a row whose
/// values do not fit an empty bucket is refused.
pub(crate) fn write_ism_file_column_sources(
    file_path: &Path,
    col_descs: &[ColumnDescContents],
    scalar_columns: &ColumnSources<'_>,
    big_endian: bool,
) -> Result<Vec<u8>, StorageError> {
    write_ism_column_sources_with_layout(file_path, col_descs, scalar_columns, big_endian, None, 1)
}

pub(super) fn write_ism_column_sources_with_layout(
    file_path: &Path,
    col_descs: &[ColumnDescContents],
    scalar_columns: &ColumnSources<'_>,
    big_endian: bool,
    bucket: Option<u32>,
    cache_size: u32,
) -> Result<Vec<u8>, StorageError> {
    if scalar_columns.column_count() != col_descs.len() {
        return Err(StorageError::FormatMismatch(format!(
            "ISM column source count mismatch: expected {}, got {}",
            col_descs.len(),
            scalar_columns.column_count()
        )));
    }
    let (col_info, default_bucket) = ism_source_layout(col_descs)?;
    let bucket_size = bucket.unwrap_or(default_bucket);
    let nrrow = scalar_columns.row_count();
    let ncol = col_descs.len();
    if (bucket_size as usize) < 4 + 12 * ncol {
        return Err(StorageError::FormatMismatch(format!(
            "IncrementalStMan bucket size {bucket_size} cannot hold an index for {ncol} columns"
        )));
    }
    if (bucket_size as usize) >= ISM_MAX_BUCKET_SIZE {
        return Err(StorageError::FormatMismatch(format!(
            "IncrementalStMan bucket size {bucket_size} exceeds 28 bits (>= {ISM_MAX_BUCKET_SIZE})"
        )));
    }

    if let Some(scalar_runs) = (0..ncol)
        .map(|col_idx| scalar_columns.scalar_runs(col_idx))
        .collect::<Option<Vec<_>>>()
    {
        return write_ism_file_scalar_run_columns(
            file_path,
            nrrow,
            &col_info,
            &scalar_runs,
            bucket_size,
            big_endian,
            cache_size,
        );
    }

    let mut arrays = col_descs
        .iter()
        .any(is_ism_indirect_array)
        .then(|| {
            let mut array_name = file_path.as_os_str().to_os_string();
            array_name.push("i");
            StManArrayFileWriter::create(Path::new(&array_name), big_endian, 1)
        })
        .transpose()?;

    let mut bucket_start_rows: Vec<usize> = Vec::new();
    let mut last_values: Vec<Vec<u8>> = vec![Vec::new(); ncol];
    let mut file = File::create(file_path)?;
    file.write_all(&vec![0u8; ISM_HEADER_SIZE as usize])?;
    let mut nr_buckets = 0usize;

    if nrrow > 0 {
        let mut current = BucketBuilder {
            data: Vec::new(),
            col_indices: (0..ncol).map(|_| (Vec::new(), Vec::new())).collect(),
        };
        bucket_start_rows.push(0);

        // Each column's cells are encoded a block of rows at a time; the
        // bucket decisions then run row by row over the encoded bytes.
        let mut cells = (0..ncol)
            .map(|_| EncodedCells::default())
            .collect::<Vec<_>>();
        for block_start in (0..nrrow).step_by(SCALAR_BLOCK_CELLS) {
            let block = block_start..nrrow.min(block_start + SCALAR_BLOCK_CELLS);
            for (col_idx, cells) in cells.iter_mut().enumerate() {
                let (dt, nrelem) = col_info[col_idx];
                let desc = &col_descs[col_idx];
                if is_ism_indirect_array(desc) {
                    let writer = arrays.as_mut().expect("shared ISM array file");
                    let element_type = CasacoreDataType::from_primitive_type(
                        desc.require_primitive_type()?,
                        false,
                    );
                    cells.fill_with(
                        scalar_columns,
                        col_idx,
                        block.clone(),
                        dt,
                        big_endian,
                        |value| {
                            let offset = value
                                .map(|v| writer.write_array(v, element_type))
                                .transpose()?
                                .unwrap_or(0);
                            Ok(if big_endian {
                                offset.to_be_bytes()
                            } else {
                                offset.to_le_bytes()
                            }
                            .to_vec())
                        },
                    )?;
                } else {
                    cells.fill(
                        scalar_columns,
                        col_idx,
                        block.clone(),
                        dt,
                        big_endian,
                        |value| encode_cell(value.into(), dt, nrelem, big_endian),
                    )?;
                }
            }
            for row_idx in block {
                let cell = |col_idx: usize| cells[col_idx].cell(row_idx - block_start);
                let rel_row = (row_idx - *bucket_start_rows.last().unwrap()) as u32;

                let new_data_estimate: usize = (0..ncol)
                    .map(cell)
                    .zip(&last_values)
                    .filter(|(encoded, last)| rel_row == 0 || encoded != last)
                    .map(|(encoded, _)| encoded.len())
                    .sum();

                let current_index_size: usize = current
                    .col_indices
                    .iter()
                    .map(|(row_nrs, _)| 4 + (row_nrs.len() + 1) * 4 + (row_nrs.len() + 1) * 4)
                    .sum();
                let total_estimate =
                    4 + current.data.len() + new_data_estimate + current_index_size + ncol * 12;

                let starts_bucket = rel_row > 0 && total_estimate > bucket_size as usize;
                if starts_bucket {
                    write_bucket(&mut file, &current, bucket_size, big_endian)?;
                    nr_buckets += 1;
                    current = BucketBuilder {
                        data: Vec::new(),
                        col_indices: (0..ncol).map(|_| (Vec::new(), Vec::new())).collect(),
                    };
                    bucket_start_rows.push(row_idx);
                }
                let rel_row = if starts_bucket { 0 } else { rel_row };
                for (col_idx, last) in last_values.iter_mut().enumerate() {
                    let encoded = cell(col_idx);
                    if rel_row == 0 || encoded != last.as_slice() {
                        let offset = current.data.len() as u32;
                        current.data.extend_from_slice(encoded);
                        current.col_indices[col_idx].0.push(rel_row);
                        current.col_indices[col_idx].1.push(offset);
                        last.clear();
                        last.extend_from_slice(encoded);
                    }
                }
            }
        }

        write_bucket(&mut file, &current, bucket_size, big_endian)?;
        nr_buckets += 1;
    }

    let mut ism_rows: Vec<u64> = Vec::with_capacity(nr_buckets + 1);
    let mut ism_bucket_nrs: Vec<u32> = Vec::with_capacity(nr_buckets);
    for (i, &start) in bucket_start_rows.iter().enumerate() {
        ism_rows.push(start as u64);
        ism_bucket_nrs.push(i as u32);
    }
    ism_rows.push(nrrow as u64);

    if let Some(arrays) = &mut arrays {
        arrays.finish()?;
    }
    let index_data = serialize_ism_index(&ism_rows, &ism_bucket_nrs, big_endian)?;
    let header_buf = serialize_ism_header(bucket_size, nr_buckets as u32, big_endian, cache_size)?;

    file.write_all(&index_data)?;
    file.seek(SeekFrom::Start(0))?;
    file.write_all(&header_buf)?;

    serialize_ism_dm_blob("ISM")
}

struct BucketBuilder {
    data: Vec<u8>,
    col_indices: Vec<(Vec<u32>, Vec<u32>)>,
}

fn write_bucket(
    file: &mut File,
    bucket: &BucketBuilder,
    bucket_size: u32,
    big_endian: bool,
) -> Result<(), StorageError> {
    let data_len = bucket.data.len();
    let index_len: usize = bucket
        .col_indices
        .iter()
        .map(|(row_nrs, _)| 4 + row_nrs.len() * 8)
        .sum();
    if 4 + data_len + index_len > bucket_size as usize {
        return Err(StorageError::FormatMismatch(format!(
            "ISM bucket requires {} bytes, exceeds planned bucket size {}",
            4 + data_len + index_len,
            bucket_size
        )));
    }
    let mut raw = vec![0u8; bucket_size as usize];
    raw[4..4 + data_len].copy_from_slice(&bucket.data);
    let index_start = raw.len() - index_len;
    let index_offset = index_start as u32;
    if big_endian {
        raw[0..4].copy_from_slice(&index_offset.to_be_bytes());
    } else {
        raw[0..4].copy_from_slice(&index_offset.to_le_bytes());
    }
    let mut cursor = index_start;
    for (row_nrs, offsets) in &bucket.col_indices {
        let count = row_nrs.len() as u32;
        let encoded_count = if big_endian {
            count.to_be_bytes()
        } else {
            count.to_le_bytes()
        };
        raw[cursor..cursor + 4].copy_from_slice(&encoded_count);
        cursor += 4;
        for &row in row_nrs {
            let encoded = if big_endian {
                row.to_be_bytes()
            } else {
                row.to_le_bytes()
            };
            raw[cursor..cursor + 4].copy_from_slice(&encoded);
            cursor += 4;
        }
        for &offset in offsets {
            let encoded = if big_endian {
                offset.to_be_bytes()
            } else {
                offset.to_le_bytes()
            };
            raw[cursor..cursor + 4].copy_from_slice(&encoded);
            cursor += 4;
        }
    }
    file.write_all(&raw)?;
    Ok(())
}
