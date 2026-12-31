// SPDX-License-Identifier: LGPL-3.0-or-later

use std::fs::File;
use std::io::{Seek, SeekFrom, Write};
use std::path::Path;

use super::super::stman_array_file::{StManArrayFileWriter, make_empty_array};
use super::cells::Cell;
use super::{
    CasacoreDataType, ColumnDescContents, ColumnSources, EncodedCells, ISM_BUCKET_FALLBACK_ROWS,
    ISM_BUCKET_MIN_ROWS, ISM_BUCKET_TARGET_ROWS, ISM_HEADER_SIZE, ISM_MAX_AUTO_BUCKET_SIZE,
    ISM_MAX_BUCKET_SIZE, ISM_MIN_BUCKET_SIZE, ISM_UINT_SIZE, ISM_VAR_ELEMENT_ESTIMATE_BYTES,
    SCALAR_BLOCK_CELLS, StorageError, check_string_array_max_length, encode_cell,
    indirect_array_path, is_ism_indirect_array, ism_element_size, serialize_ism_bucket_into,
    serialize_ism_dm_blob, serialize_ism_header, serialize_ism_index,
    write_ism_file_scalar_run_columns,
};

fn parsed_column_shape(desc: &ColumnDescContents) -> Result<Vec<usize>, StorageError> {
    desc.shape
        .iter()
        .map(|&dim| {
            usize::try_from(dim).map_err(|_| {
                StorageError::FormatMismatch(format!(
                    "ISM column {} has negative shape extent {dim}",
                    desc.col_name
                ))
            })
        })
        .collect()
}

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
            if c.is_array && c.shape.is_empty() {
                return Err(StorageError::FormatMismatch(format!(
                    "ISM direct array column {} must declare a fixed shape",
                    c.col_name
                )));
            }
            let dt = CasacoreDataType::from_primitive_type(c.require_primitive_type()?, false);
            let nrelem = parsed_column_shape(c)?
                .into_iter()
                .try_fold(1usize, |acc, extent| {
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
    let header_size = col_descs
        .len()
        .checked_add(1)
        .and_then(|n| ISM_UINT_SIZE.checked_mul(n))
        .ok_or_else(|| StorageError::FormatMismatch("ISM header size overflow".to_string()))?;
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
/// a time: scalars, Direct fixed-shape arrays, and Indirect arrays in `.fNi`,
/// in buckets of [`ism_source_layout`]'s size. A bucket starts with each
/// column's value at its first row and then holds each value that changes;
/// a row whose values do not fit an empty bucket is refused.
pub(crate) fn write_ism_file_column_sources(
    file_path: &Path,
    col_descs: &[ColumnDescContents],
    scalar_columns: &ColumnSources<'_>,
    big_endian: bool,
) -> Result<Vec<u8>, StorageError> {
    write_ism_column_sources_with_layout(
        file_path,
        col_descs,
        scalar_columns,
        big_endian,
        None,
        1,
        "ISM",
    )
}

/// Write an IncrementalStMan file from column sources with an explicit
/// data-manager name (`dataManName_p`).
#[allow(dead_code)] // Wire-up follow-up for storage/save.rs (#3394 F3)
pub(crate) fn write_ism_file_column_sources_named(
    file_path: &Path,
    col_descs: &[ColumnDescContents],
    scalar_columns: &ColumnSources<'_>,
    big_endian: bool,
    dm_name: &str,
) -> Result<Vec<u8>, StorageError> {
    write_ism_column_sources_with_layout(
        file_path,
        col_descs,
        scalar_columns,
        big_endian,
        None,
        1,
        dm_name,
    )
}

/// Build casacore's initial row-0 default bucket for a 0-row IncrementalStMan
/// (`ISMBase::recreate()` / `ISMColumn::doCreate()` / `ISMIndColumn::doCreate()`).
fn populate_empty_default_bucket(
    bucket: &mut BucketBuilder,
    col_descs: &[ColumnDescContents],
    col_info: &[(CasacoreDataType, usize)],
    big_endian: bool,
) -> Result<(), StorageError> {
    for (col_idx, desc) in col_descs.iter().enumerate() {
        let (dt, nrelem) = col_info[col_idx];
        let offset = u32::try_from(bucket.data.len()).map_err(|_| {
            StorageError::FormatMismatch("ISM default bucket offset exceeds u32".into())
        })?;
        if is_ism_indirect_array(desc) {
            bucket.data.extend_from_slice(&[0u8; 8]);
        } else {
            let encoded = encode_cell(Cell::Undefined, dt, nrelem, 0, big_endian)?;
            bucket.data.extend_from_slice(&encoded);
        }
        bucket.col_indices[col_idx].0.push(0);
        bucket.col_indices[col_idx].1.push(offset);
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn encode_block_columns(
    cells: &mut [EncodedCells],
    col_descs: &[ColumnDescContents],
    col_info: &[(CasacoreDataType, usize)],
    scalar_columns: &ColumnSources<'_>,
    arrays: &mut Option<StManArrayFileWriter>,
    block: std::ops::Range<usize>,
    big_endian: bool,
) -> Result<(), StorageError> {
    for (col_idx, cells) in cells.iter_mut().enumerate() {
        let (dt, nrelem) = col_info[col_idx];
        let desc = &col_descs[col_idx];
        if is_ism_indirect_array(desc) {
            let writer = arrays.as_mut().expect("shared ISM array file");
            let element_type =
                CasacoreDataType::from_primitive_type(desc.require_primitive_type()?, false);
            let fixed_shape = (!desc.shape.is_empty())
                .then(|| parsed_column_shape(desc))
                .transpose()?;
            let max_length = desc.max_length;
            cells.fill_with(
                scalar_columns,
                col_idx,
                block.clone(),
                dt,
                big_endian,
                |value| {
                    let offset = match value {
                        Some(v) => {
                            if element_type == CasacoreDataType::TpString {
                                check_string_array_max_length(v, max_length)?;
                            }
                            writer.write_array(v, element_type)?
                        }
                        None => {
                            // Casacore ISMIndColumn::addRow always defines a zero array
                            // for FixedShape indirect columns; variable-shape stays 0.
                            if let Some(shape) = fixed_shape.as_deref() {
                                let default_arr = make_empty_array(element_type, shape);
                                writer.write_array(&default_arr, element_type)?
                            } else {
                                0
                            }
                        }
                    };
                    Ok(if big_endian {
                        offset.to_be_bytes()
                    } else {
                        offset.to_le_bytes()
                    }
                    .to_vec())
                },
            )?;
        } else {
            let max_length = desc.max_length;
            cells.fill_with(
                scalar_columns,
                col_idx,
                block.clone(),
                dt,
                big_endian,
                |value| encode_cell(value.into(), dt, nrelem, max_length, big_endian),
            )?;
        }
    }
    Ok(())
}

pub(super) fn write_ism_column_sources_with_layout(
    file_path: &Path,
    col_descs: &[ColumnDescContents],
    scalar_columns: &ColumnSources<'_>,
    big_endian: bool,
    bucket: Option<u32>,
    cache_size: u32,
    dm_name: &str,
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
    let min_bucket = 4usize
        .checked_add(12usize.checked_mul(ncol).ok_or_else(|| {
            StorageError::FormatMismatch("ISM column count index size overflow".into())
        })?)
        .ok_or_else(|| StorageError::FormatMismatch("ISM minimum bucket size overflow".into()))?;
    if (bucket_size as usize) < min_bucket {
        return Err(StorageError::FormatMismatch(format!(
            "IncrementalStMan bucket size {bucket_size} cannot hold an index for {ncol} columns"
        )));
    }
    if (bucket_size as usize) >= ISM_MAX_BUCKET_SIZE {
        return Err(StorageError::FormatMismatch(format!(
            "IncrementalStMan bucket size {bucket_size} exceeds 28 bits (>= {ISM_MAX_BUCKET_SIZE})"
        )));
    }

    if ncol > 0
        && let Some(scalar_runs) = (0..ncol)
            .map(|col_idx| scalar_columns.scalar_runs(col_idx))
            .collect::<Option<Vec<_>>>()
    {
        let max_lengths: Vec<u32> = col_descs.iter().map(|c| c.max_length).collect();
        return write_ism_file_scalar_run_columns(
            file_path,
            nrrow,
            &col_info,
            &max_lengths,
            &scalar_runs,
            bucket_size,
            big_endian,
            cache_size,
            dm_name,
        );
    }

    let mut arrays = col_descs
        .iter()
        .any(is_ism_indirect_array)
        .then(|| StManArrayFileWriter::create(&indirect_array_path(file_path), big_endian, 1))
        .transpose()?;

    let mut bucket_start_rows: Vec<usize> = vec![0];
    let mut last_values: Vec<Vec<u8>> = vec![Vec::new(); ncol];
    let mut file = File::create(file_path)?;
    file.write_all(&[0u8; ISM_HEADER_SIZE as usize])?;
    let mut raw_bucket = vec![0u8; bucket_size as usize];
    let mut nr_buckets = 0u32;

    let mut current = BucketBuilder {
        data: Vec::new(),
        col_indices: (0..ncol).map(|_| (Vec::new(), Vec::new())).collect(),
    };

    if nrrow == 0 {
        populate_empty_default_bucket(&mut current, col_descs, &col_info, big_endian)?;
        write_bucket(
            &mut file,
            &current,
            &mut raw_bucket,
            bucket_size,
            big_endian,
        )?;
        nr_buckets = 1;
    } else {
        // Each column's cells are encoded a block of rows at a time; the
        // bucket decisions then run row by row over the encoded bytes.
        let mut cells = (0..ncol)
            .map(|_| EncodedCells::default())
            .collect::<Vec<_>>();
        let mut current_index_bytes = 4 * ncol;
        for block_start in (0..nrrow).step_by(SCALAR_BLOCK_CELLS) {
            let block = block_start..nrrow.min(block_start + SCALAR_BLOCK_CELLS);
            encode_block_columns(
                &mut cells,
                col_descs,
                &col_info,
                scalar_columns,
                &mut arrays,
                block.clone(),
                big_endian,
            )?;
            for row_idx in block {
                let cell = |col_idx: usize| cells[col_idx].cell(row_idx - block_start);
                let bucket_start = *bucket_start_rows.last().unwrap();
                let rel_row_usize = row_idx - bucket_start;

                let mut new_data_bytes = 0usize;
                let mut changed_cols = 0usize;
                for (col_idx, last) in last_values.iter().enumerate() {
                    let encoded = cell(col_idx);
                    if rel_row_usize == 0 || encoded != last.as_slice() {
                        new_data_bytes = new_data_bytes.saturating_add(encoded.len());
                        changed_cols += 1;
                    }
                }
                let total_estimate = 4usize
                    .saturating_add(current.data.len())
                    .saturating_add(new_data_bytes)
                    .saturating_add(current_index_bytes)
                    .saturating_add(changed_cols * 8);

                let starts_bucket = rel_row_usize > 0
                    && (rel_row_usize > u32::MAX as usize || total_estimate > bucket_size as usize);
                if starts_bucket {
                    write_bucket(
                        &mut file,
                        &current,
                        &mut raw_bucket,
                        bucket_size,
                        big_endian,
                    )?;
                    nr_buckets = nr_buckets.checked_add(1).ok_or_else(|| {
                        StorageError::FormatMismatch("ISM bucket count exceeds u32".into())
                    })?;
                    current.clear();
                    current_index_bytes = 4 * ncol;
                    bucket_start_rows.push(row_idx);
                }
                let rel_row = if starts_bucket {
                    0
                } else {
                    u32::try_from(rel_row_usize).map_err(|_| {
                        StorageError::FormatMismatch("ISM relative row exceeds u32".into())
                    })?
                };
                for (col_idx, last) in last_values.iter_mut().enumerate() {
                    let encoded = cell(col_idx);
                    if rel_row == 0 || encoded != last.as_slice() {
                        let offset = u32::try_from(current.data.len()).map_err(|_| {
                            StorageError::FormatMismatch(
                                "ISM bucket data offset exceeds u32".into(),
                            )
                        })?;
                        current.data.extend_from_slice(encoded);
                        current.col_indices[col_idx].0.push(rel_row);
                        current.col_indices[col_idx].1.push(offset);
                        current_index_bytes += 8;
                        last.clear();
                        last.extend_from_slice(encoded);
                    }
                }
            }
        }

        write_bucket(
            &mut file,
            &current,
            &mut raw_bucket,
            bucket_size,
            big_endian,
        )?;
        nr_buckets = nr_buckets
            .checked_add(1)
            .ok_or_else(|| StorageError::FormatMismatch("ISM bucket count exceeds u32".into()))?;
    }

    let mut ism_rows: Vec<u64> = Vec::with_capacity(nr_buckets as usize + 1);
    let mut ism_bucket_nrs: Vec<u32> = Vec::with_capacity(nr_buckets as usize);
    for (i, &start) in bucket_start_rows.iter().enumerate() {
        ism_rows.push(start as u64);
        ism_bucket_nrs
            .push(u32::try_from(i).map_err(|_| {
                StorageError::FormatMismatch("ISM bucket index exceeds u32".into())
            })?);
    }
    ism_rows.push(nrrow as u64);

    if let Some(arrays) = &mut arrays {
        arrays.finish()?;
    }
    let index_data = serialize_ism_index(&ism_rows, &ism_bucket_nrs, big_endian)?;
    let header_buf = serialize_ism_header(bucket_size, nr_buckets, big_endian, cache_size)?;

    file.write_all(&index_data)?;
    file.seek(SeekFrom::Start(0))?;
    file.write_all(&header_buf)?;

    serialize_ism_dm_blob(dm_name)
}

struct BucketBuilder {
    data: Vec<u8>,
    col_indices: Vec<(Vec<u32>, Vec<u32>)>,
}

impl BucketBuilder {
    fn clear(&mut self) {
        self.data.clear();
        for (row_nrs, offsets) in &mut self.col_indices {
            row_nrs.clear();
            offsets.clear();
        }
    }
}

fn write_bucket(
    file: &mut File,
    bucket: &BucketBuilder,
    raw: &mut Vec<u8>,
    bucket_size: u32,
    big_endian: bool,
) -> Result<(), StorageError> {
    if !serialize_ism_bucket_into(
        raw,
        bucket_size,
        &bucket.data,
        &bucket.col_indices,
        big_endian,
    )? {
        let index_len: usize = bucket
            .col_indices
            .iter()
            .map(|(row_nrs, _)| 4 + row_nrs.len() * 8)
            .sum();
        return Err(StorageError::FormatMismatch(format!(
            "ISM bucket requires {} bytes, exceeds planned bucket size {}",
            4usize
                .saturating_add(bucket.data.len())
                .saturating_add(index_len),
            bucket_size
        )));
    }
    file.write_all(raw)?;
    Ok(())
}
