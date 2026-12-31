// SPDX-License-Identifier: LGPL-3.0-or-later

use std::collections::{BTreeMap, BTreeSet};

use super::cells::Cell;
use super::*;

pub(crate) fn write_ism_with_layout(
    path: &Path,
    columns: &[ColumnDescContents],
    rows: &[casa_core::RecordValue],
    big_endian: bool,
    bucket_size: Option<u32>,
    cache_size: u32,
) -> Result<Vec<u8>, StorageError> {
    let sources = columns
        .iter()
        .map(|desc| ColumnSource::RowFields(RowFields::new(rows, None, &desc.col_name)))
        .collect();
    write_columns::write_ism_column_sources_with_layout(
        path,
        columns,
        &ColumnSources::new(rows.len(), sources),
        big_endian,
        bucket_size,
        cache_size,
        "ISM",
    )
}

pub(crate) fn write_ism_file_indexed(
    file_path: &Path,
    col_descs: &[ColumnDescContents],
    rows: &[casa_core::RecordValue],
    field_indices: &[usize],
    big_endian: bool,
) -> Result<Vec<u8>, StorageError> {
    write_ism_file_impl(
        file_path,
        col_descs,
        rows,
        Some(field_indices),
        big_endian,
        "ISM",
    )
}

pub(crate) fn write_ism_file_scalar_columns(
    file_path: &Path,
    col_descs: &[ColumnDescContents],
    scalar_columns: &[&[Option<casa_core::ScalarValue>]],
    big_endian: bool,
) -> Result<Vec<u8>, StorageError> {
    write_ism_scalar_columns_with_layout(
        file_path,
        col_descs,
        scalar_columns,
        (big_endian, None, 1),
    )
}

/// Write an ISM scalar-column file with an explicit data-manager name (`dataManName_p`).
#[allow(dead_code)] // Wire-up follow-up for table/io/group_write.rs (#3394 F3)
pub(crate) fn write_ism_file_scalar_columns_named(
    file_path: &Path,
    col_descs: &[ColumnDescContents],
    scalar_columns: &[&[Option<casa_core::ScalarValue>]],
    (big_endian, bucket_size, cache_size): (bool, Option<u32>, u32),
    dm_name: &str,
) -> Result<Vec<u8>, StorageError> {
    let nrrow = scalar_columns.first().map_or(0, |values| values.len());
    if scalar_columns.len() != col_descs.len() {
        return Err(StorageError::FormatMismatch(format!(
            "ISM scalar column count mismatch: expected {}, got {}",
            col_descs.len(),
            scalar_columns.len()
        )));
    }
    for values in scalar_columns.iter().skip(1) {
        if values.len() != nrrow {
            return Err(StorageError::FormatMismatch(
                "ISM scalar columns have inconsistent row counts".to_string(),
            ));
        }
    }
    if col_descs
        .iter()
        .any(|col_desc| col_desc.is_array || col_desc.is_record())
    {
        return Err(StorageError::FormatMismatch(
            "ISM scalar column writer only supports scalar non-record columns".to_string(),
        ));
    }
    let column_sources = ColumnSources::materialized(nrrow, scalar_columns);
    write_columns::write_ism_column_sources_with_layout(
        file_path,
        col_descs,
        &column_sources,
        big_endian,
        bucket_size,
        cache_size,
        dm_name,
    )
}

pub(crate) fn write_ism_scalar_columns_with_layout(
    file_path: &Path,
    col_descs: &[ColumnDescContents],
    scalar_columns: &[&[Option<casa_core::ScalarValue>]],
    layout: (bool, Option<u32>, u32),
) -> Result<Vec<u8>, StorageError> {
    write_ism_file_scalar_columns_named(file_path, col_descs, scalar_columns, layout, "ISM")
}

/// Refuse a fixed-shape array column without the Direct option for callers
/// (such as `GeneratedArraySource`) that require direct bucket-backed fixed
/// arrays rather than `ISMIndColumn` `.fNi` files.
pub(crate) fn refuse_ism_indirect_fixed_arrays(
    col_descs: &[ColumnDescContents],
) -> Result<(), StorageError> {
    match col_descs
        .iter()
        .find(|desc| desc.is_array && !desc.shape.is_empty() && desc.option & 1 == 0)
    {
        Some(desc) => Err(StorageError::IsmIndirectArrayColumn(desc.col_name.clone())),
        None => Ok(()),
    }
}

struct RunBucket {
    data: Vec<u8>,
    col_indices: Vec<(Vec<u32>, Vec<u32>)>,
}

impl RunBucket {
    fn from_values(encoded_values: &[Vec<u8>]) -> Result<Self, StorageError> {
        let mut bucket = Self {
            data: Vec::new(),
            col_indices: (0..encoded_values.len())
                .map(|_| (Vec::new(), Vec::new()))
                .collect(),
        };
        bucket.reset(encoded_values)?;
        Ok(bucket)
    }

    fn reset(&mut self, encoded_values: &[Vec<u8>]) -> Result<(), StorageError> {
        self.data.clear();
        for (col_idx, encoded) in encoded_values.iter().enumerate() {
            let offset = u32::try_from(self.data.len()).map_err(|_| {
                StorageError::FormatMismatch("ISM bucket data offset exceeds u32".into())
            })?;
            self.data.extend_from_slice(encoded);
            self.col_indices[col_idx].0.clear();
            self.col_indices[col_idx].1.clear();
            self.col_indices[col_idx].0.push(0);
            self.col_indices[col_idx].1.push(offset);
        }
        Ok(())
    }

    fn index_area_len(&self, extra_entries: &[bool]) -> usize {
        self.col_indices
            .iter()
            .enumerate()
            .map(|(col_idx, (row_nrs, _))| {
                let entries = row_nrs.len() + usize::from(extra_entries[col_idx]);
                4 + entries * 8
            })
            .sum()
    }
}

fn validate_scalar_runs(
    scalar_runs: &[&[GeneratedScalarValueRun]],
    nrrow: usize,
) -> Result<(), StorageError> {
    for (col_idx, runs) in scalar_runs.iter().enumerate() {
        let Some(first) = runs.first() else {
            return Err(StorageError::FormatMismatch(format!(
                "ISM scalar run column {col_idx} has no initial run"
            )));
        };
        if first.start_row() != 0 {
            return Err(StorageError::FormatMismatch(format!(
                "ISM scalar run column {col_idx} starts at row {}, expected 0",
                first.start_row()
            )));
        }
        let mut prev = 0usize;
        for run in runs.iter().skip(1) {
            let start = run.start_row();
            if start <= prev {
                return Err(StorageError::FormatMismatch(format!(
                    "ISM scalar run column {col_idx} has non-ascending start row {start} after {prev}"
                )));
            }
            if start >= nrrow {
                break;
            }
            prev = start;
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(super) fn write_ism_file_scalar_run_columns(
    file_path: &Path,
    nrrow: usize,
    col_info: &[(CasacoreDataType, usize)],
    max_lengths: &[u32],
    scalar_runs: &[&[GeneratedScalarValueRun]],
    bucket_size: u32,
    big_endian: bool,
    cache_size: u32,
    dm_name: &str,
) -> Result<Vec<u8>, StorageError> {
    let ncol = col_info.len();
    if scalar_runs.len() != ncol || max_lengths.len() != ncol {
        return Err(StorageError::FormatMismatch(format!(
            "ISM scalar run column count mismatch: expected {ncol}, got {}",
            scalar_runs.len()
        )));
    }
    let bucket_size_usize = validate_bucket_size(bucket_size)?;
    if nrrow > 0 {
        validate_scalar_runs(scalar_runs, nrrow)?;
    }

    let mut current_values = Vec::with_capacity(ncol);
    for (col_idx, &(dt, nrelem)) in col_info.iter().enumerate() {
        let cell = if nrrow == 0 {
            Cell::Undefined
        } else {
            scalar_runs[col_idx][0].value().into()
        };
        current_values.push(encode_cell(
            cell,
            dt,
            nrelem,
            max_lengths[col_idx],
            big_endian,
        )?);
    }

    let mut current = RunBucket::from_values(&current_values)?;
    let mut raw_bucket = vec![0u8; bucket_size_usize];
    let mut bucket_start_rows = vec![0usize];
    let mut nr_buckets = 0u32;

    let mut file = File::create(file_path)?;
    file.write_all(&[0u8; ISM_HEADER_SIZE as usize])?;

    let flush_bucket = |file: &mut File,
                        bucket: &RunBucket,
                        raw: &mut Vec<u8>,
                        nr_buckets: &mut u32|
     -> Result<(), StorageError> {
        if !serialize_ism_bucket_into(
            raw,
            bucket_size,
            &bucket.data,
            &bucket.col_indices,
            big_endian,
        )? {
            return Err(StorageError::FormatMismatch(format!(
                "ISM bucket exceeds planned bucket size {bucket_size}"
            )));
        }
        file.write_all(raw)?;
        *nr_buckets = nr_buckets
            .checked_add(1)
            .ok_or_else(|| StorageError::FormatMismatch("ISM bucket count exceeds u32".into()))?;
        Ok(())
    };

    if nrrow > 0 {
        let mut next_run_indices = vec![1usize; ncol];
        let mut bucket_start = 0usize;

        loop {
            let next_row = scalar_runs
                .iter()
                .zip(&next_run_indices)
                .filter_map(|(runs, &idx)| runs.get(idx).map(GeneratedScalarValueRun::start_row))
                .filter(|&row| row < nrrow)
                .min();
            let Some(row) = next_row else {
                break;
            };

            let rel_row_usize = row.checked_sub(bucket_start).ok_or_else(|| {
                StorageError::FormatMismatch("ISM scalar run bucket row underflow".to_string())
            })?;
            let mut changed = Vec::new();
            let mut extra_entries = vec![false; ncol];
            for col_idx in 0..ncol {
                let idx = next_run_indices[col_idx];
                if scalar_runs[col_idx]
                    .get(idx)
                    .is_some_and(|run| run.start_row() == row)
                {
                    let run = &scalar_runs[col_idx][idx];
                    let (dt, nrelem) = col_info[col_idx];
                    let encoded = encode_cell(
                        run.value().into(),
                        dt,
                        nrelem,
                        max_lengths[col_idx],
                        big_endian,
                    )?;
                    next_run_indices[col_idx] += 1;
                    if encoded != current_values[col_idx] {
                        extra_entries[col_idx] = true;
                        changed.push((col_idx, encoded));
                    }
                }
            }
            if changed.is_empty() {
                continue;
            }

            let new_data_bytes: usize = changed.iter().map(|(_, encoded)| encoded.len()).sum();
            let total_estimate = 4usize
                .saturating_add(current.data.len())
                .saturating_add(new_data_bytes)
                .saturating_add(current.index_area_len(&extra_entries));

            if rel_row_usize > 0
                && (rel_row_usize > u32::MAX as usize || total_estimate > bucket_size_usize)
            {
                flush_bucket(&mut file, &current, &mut raw_bucket, &mut nr_buckets)?;
                for (col_idx, encoded) in changed {
                    current_values[col_idx] = encoded;
                }
                bucket_start = row;
                bucket_start_rows.push(bucket_start);
                current.reset(&current_values)?;
                continue;
            }

            let rel_row = u32::try_from(rel_row_usize)
                .map_err(|_| StorageError::FormatMismatch("ISM relative row exceeds u32".into()))?;
            for (col_idx, encoded) in changed {
                let offset = u32::try_from(current.data.len()).map_err(|_| {
                    StorageError::FormatMismatch("ISM bucket data offset exceeds u32".into())
                })?;
                current.data.extend_from_slice(&encoded);
                current.col_indices[col_idx].0.push(rel_row);
                current.col_indices[col_idx].1.push(offset);
                current_values[col_idx] = encoded;
            }
        }
    }

    // Casacore ISM always holds at least one bucket (bucket 0 with row-0 defaults
    // even when nrrow == 0: ISMBase::recreate() / ISMIndex::ISMIndex()).
    flush_bucket(&mut file, &current, &mut raw_bucket, &mut nr_buckets)?;

    let mut ism_rows = Vec::with_capacity(nr_buckets as usize + 1);
    let mut ism_bucket_nrs = Vec::with_capacity(nr_buckets as usize);
    for (idx, &start_row) in bucket_start_rows.iter().enumerate() {
        ism_rows.push(start_row as u64);
        ism_bucket_nrs
            .push(u32::try_from(idx).map_err(|_| {
                StorageError::FormatMismatch("ISM bucket index exceeds u32".into())
            })?);
    }
    ism_rows.push(nrrow as u64);

    let index_data = serialize_ism_index(&ism_rows, &ism_bucket_nrs, big_endian)?;
    let header_buf = serialize_ism_header(bucket_size, nr_buckets, big_endian, cache_size)?;

    file.write_all(&index_data)?;
    file.seek(SeekFrom::Start(0))?;
    file.write_all(&header_buf)?;

    serialize_ism_dm_blob(dm_name)
}

/// Write an IncrementalStMan file from row records, through the
/// column-source writer, each column a source of its rows' fields.
///
/// The two writers once differed: at a bucket's first row this one wrote a
/// copy of every column's previous value as well as the changed ones, and
/// a bucket too small for both lost the tail of its data to its index
/// (#852, ISM bucket layouts). Sharing one writer gives row records the
/// buckets casacore's `ISMBucket` writes when a bucket starts: each
/// column's value at that row, once.
pub(super) fn write_ism_file_impl(
    file_path: &Path,
    col_descs: &[ColumnDescContents],
    rows: &[casa_core::RecordValue],
    field_indices: Option<&[usize]>,
    big_endian: bool,
    dm_name: &str,
) -> Result<Vec<u8>, StorageError> {
    if let Some(indices) = field_indices
        && indices.len() != col_descs.len()
    {
        return Err(StorageError::FormatMismatch(format!(
            "ISM field_indices count mismatch: expected {}, got {}",
            col_descs.len(),
            indices.len()
        )));
    }
    let columns = col_descs
        .iter()
        .enumerate()
        .map(|(col_idx, desc)| {
            let field_index = field_indices.map(|indices| indices[col_idx]);
            ColumnSource::RowFields(RowFields::new(rows, field_index, &desc.col_name))
        })
        .collect();
    write_columns::write_ism_column_sources_with_layout(
        file_path,
        col_descs,
        &ColumnSources::new(rows.len(), columns),
        big_endian,
        None,
        1,
        dm_name,
    )
}

pub(crate) fn save_ism_file_scalar_columns_sparse_rows_in_place(
    file_path: &Path,
    col_descs: &[ColumnDescContents],
    sparse_columns: &[Option<SparseScalarRowValues>],
    changed_rows: &[usize],
    big_endian: bool,
) -> Result<bool, StorageError> {
    if sparse_columns.len() != col_descs.len() {
        return Err(StorageError::FormatMismatch(format!(
            "ISM sparse scalar column count mismatch: expected {}, got {}",
            col_descs.len(),
            sparse_columns.len()
        )));
    }
    if changed_rows.is_empty() || col_descs.is_empty() {
        return Ok(false);
    }
    if sparse_columns.iter().all(Option::is_none) {
        return Ok(false);
    }
    if col_descs
        .iter()
        .any(|col_desc| col_desc.is_array || col_desc.is_record())
    {
        return Ok(false);
    }

    let col_info: Vec<(CasacoreDataType, usize)> = col_descs
        .iter()
        .map(|c| {
            let dt = CasacoreDataType::from_primitive_type(c.require_primitive_type()?, false);
            Ok((dt, 1usize))
        })
        .collect::<Result<_, StorageError>>()?;
    let max_lengths: Vec<u32> = col_descs.iter().map(|c| c.max_length).collect();

    let mut file = OpenOptions::new().read(true).write(true).open(file_path)?;
    let header = parse_ism_header(&mut file)?;
    if header.big_endian != big_endian {
        return Err(StorageError::FormatMismatch(format!(
            "ISM endian mismatch for sparse save: file={}, requested={}",
            header.big_endian, big_endian
        )));
    }
    let index = parse_ism_index(&mut file, &header)?;
    if index.used == 0 {
        return Ok(false);
    }
    let active_rows = &index.rows[..=index.used];
    let active_buckets = &index.bucket_nrs[..index.used];
    let total_rows = active_rows[index.used];
    if total_rows == 0 {
        return Err(StorageError::FormatMismatch(
            "ISM sparse save target table has 0 rows".to_string(),
        ));
    }
    if active_rows.first() != Some(&0) || active_rows.windows(2).any(|pair| pair[0] >= pair[1]) {
        return Err(StorageError::FormatMismatch(
            "ISM sparse save index intervals are not strictly ascending".to_string(),
        ));
    }

    let mut changed_intervals = BTreeSet::new();
    for &row_idx in changed_rows {
        let row_u64 = row_idx as u64;
        if row_u64 >= total_rows {
            return Err(StorageError::FormatMismatch(format!(
                "ISM sparse save row {row_idx} out of bounds for {total_rows} rows"
            )));
        }
        let interval = active_rows.partition_point(|&start| start <= row_u64);
        let interval_idx = interval.checked_sub(1).ok_or_else(|| {
            StorageError::FormatMismatch(format!("ISM sparse save row {row_idx} has no interval"))
        })?;
        changed_intervals.insert(interval_idx);
    }
    if changed_intervals.is_empty() {
        return Ok(false);
    }

    // Group overrides by (col_idx, row_idx) in sorted BTreeMap so each bucket
    // only scans overrides falling in its `[bucket_start, bucket_end)` range.
    let sparse_lookup: Vec<Option<BTreeMap<usize, Option<casa_core::ScalarValue>>>> =
        sparse_columns
            .iter()
            .map(|column| {
                column
                    .as_ref()
                    .map(|rows| rows.iter().cloned().collect::<BTreeMap<_, _>>())
            })
            .collect();

    let mut seen_buckets = BTreeSet::new();
    let mut patched_buckets = Vec::with_capacity(changed_intervals.len());
    for interval_idx in changed_intervals {
        let bucket_start = usize::try_from(active_rows[interval_idx])
            .map_err(|_| StorageError::FormatMismatch("ISM bucket start exceeds usize".into()))?;
        let bucket_end = usize::try_from(active_rows[interval_idx + 1])
            .map_err(|_| StorageError::FormatMismatch("ISM bucket end exceeds usize".into()))?;
        let bucket_nr = active_buckets[interval_idx];
        if bucket_nr >= header.nr_buckets {
            return Err(StorageError::FormatMismatch(format!(
                "ISM bucket number {bucket_nr} exceeds nr_buckets {}",
                header.nr_buckets
            )));
        }
        if !seen_buckets.insert(bucket_nr) {
            // Multiple intervals sharing one physical bucket cannot be patched independently.
            return Ok(false);
        }
        let rows_in_bucket = bucket_end - bucket_start;
        let raw_bucket = read_ism_bucket(&mut file, &header, bucket_nr)?;
        let bucket = parse_ism_bucket(&raw_bucket, col_descs.len(), big_endian)?;

        let mut owned_columns = Vec::with_capacity(col_descs.len());
        for (col_idx, col_desc) in col_descs.iter().enumerate() {
            let mut column = load_scalar_bucket_column_values(
                &bucket,
                col_desc,
                col_idx,
                col_info[col_idx].0,
                rows_in_bucket,
                big_endian,
                false,
            )?;
            if let Some(overrides) = &sparse_lookup[col_idx] {
                for (&row_idx, value) in overrides.range(bucket_start..bucket_end) {
                    column[row_idx - bucket_start] = value.clone();
                }
            }
            owned_columns.push(column);
        }

        let column_refs: Vec<_> = owned_columns.iter().map(Vec::as_slice).collect();
        let Some(raw) = build_ism_scalar_bucket_for_row_range(
            &col_info,
            &max_lengths,
            &column_refs,
            0,
            rows_in_bucket,
            header.bucket_size,
            big_endian,
        )?
        else {
            return Ok(false);
        };
        patched_buckets.push((bucket_nr, raw));
    }

    for (bucket_nr, raw) in patched_buckets {
        let offset = ISM_HEADER_SIZE + u64::from(bucket_nr) * u64::from(header.bucket_size);
        file.seek(SeekFrom::Start(offset))?;
        file.write_all(&raw)?;
    }
    Ok(true)
}

pub(super) fn build_ism_scalar_bucket_for_row_range(
    col_info: &[(CasacoreDataType, usize)],
    max_lengths: &[u32],
    scalar_columns: &[&[Option<casa_core::ScalarValue>]],
    row_start: usize,
    row_end: usize,
    bucket_size: u32,
    big_endian: bool,
) -> Result<Option<Vec<u8>>, StorageError> {
    if row_end <= row_start {
        return Err(StorageError::FormatMismatch(format!(
            "ISM scalar bucket row range is empty ({row_start}..{row_end})"
        )));
    }
    let ncol = scalar_columns.len();
    if ncol == 0 || col_info.len() != ncol || max_lengths.len() != ncol {
        return Err(StorageError::FormatMismatch(
            "ISM scalar bucket column metadata mismatch".to_string(),
        ));
    }
    for (col_idx, col) in scalar_columns.iter().enumerate() {
        if col.len() < row_end {
            return Err(StorageError::FormatMismatch(format!(
                "ISM scalar column {col_idx} length {} shorter than row_end {row_end}",
                col.len()
            )));
        }
    }

    let mut data = Vec::new();
    let mut col_indices: Vec<(Vec<u32>, Vec<u32>)> =
        (0..ncol).map(|_| (Vec::new(), Vec::new())).collect();
    let mut last_values: Vec<Vec<u8>> = vec![Vec::new(); ncol];

    for rel in 0..(row_end - row_start) {
        let rel_row = u32::try_from(rel).map_err(|_| {
            StorageError::FormatMismatch("ISM bucket relative row exceeds u32".into())
        })?;
        let row_idx = row_start + rel;
        for (col_idx, column) in scalar_columns.iter().enumerate() {
            let (dt, nrelem) = col_info[col_idx];
            let encoded = encode_cell(
                column[row_idx].as_ref().into(),
                dt,
                nrelem,
                max_lengths[col_idx],
                big_endian,
            )?;
            if rel_row == 0 || encoded != last_values[col_idx] {
                let offset = u32::try_from(data.len()).map_err(|_| {
                    StorageError::FormatMismatch("ISM bucket data offset exceeds u32".into())
                })?;
                data.extend_from_slice(&encoded);
                col_indices[col_idx].0.push(rel_row);
                col_indices[col_idx].1.push(offset);
                last_values[col_idx] = encoded;
            }
        }
    }

    serialize_ism_bucket(bucket_size, &data, &col_indices, big_endian)
}

#[derive(Clone, Copy)]
pub(super) struct IsmScalarCellDecode {
    pub(super) dt: CasacoreDataType,
    pub(super) big_endian: bool,
    pub(super) preserve_defaults: bool,
}

fn scalar_from_value(
    value: casa_core::Value,
    col_desc: &ColumnDescContents,
    kind: &str,
    preserve_defaults: bool,
) -> Result<Option<ScalarValue>, StorageError> {
    let casa_core::Value::Scalar(scalar) = value else {
        return Err(StorageError::FormatMismatch(format!(
            "ISM {kind} value for column '{}' is not scalar: {value:?}",
            col_desc.col_name
        )));
    };
    if !preserve_defaults && col_desc.omits_scalar(&scalar) {
        Ok(None)
    } else {
        Ok(Some(scalar))
    }
}

pub(super) fn decode_ism_scalar_bucket_cell(
    bucket: &IsmBucket,
    col_desc: &ColumnDescContents,
    col_idx: usize,
    rel_row: u32,
    decode: IsmScalarCellDecode,
) -> Result<Option<ScalarValue>, StorageError> {
    let (value, kind) = if col_idx >= bucket.col_indices.len() {
        (default_value(decode.dt, false, col_desc), "default")
    } else {
        let col_index = &bucket.col_indices[col_idx];
        let interval = get_interval(col_index, rel_row);
        let data_offset = *col_index.offsets.get(interval).ok_or_else(|| {
            StorageError::FormatMismatch(format!(
                "ISM sparse bucket value offset missing for column '{}'",
                col_desc.col_name
            ))
        })? as usize;
        (
            read_scalar_at(&bucket.data, data_offset, decode.dt, decode.big_endian)?,
            "sparse bucket",
        )
    };
    scalar_from_value(value, col_desc, kind, decode.preserve_defaults)
}

/// Expand one scalar column across `0..rows_in_bucket` by decoding each run once.
pub(super) fn load_scalar_bucket_column_values(
    bucket: &IsmBucket,
    col_desc: &ColumnDescContents,
    col_idx: usize,
    dt: CasacoreDataType,
    rows_in_bucket: usize,
    big_endian: bool,
    preserve_defaults: bool,
) -> Result<Vec<Option<ScalarValue>>, StorageError> {
    let decode = IsmScalarCellDecode {
        dt,
        big_endian,
        preserve_defaults,
    };
    if rows_in_bucket == 0 {
        return Ok(Vec::new());
    }
    if col_idx >= bucket.col_indices.len() {
        let value = decode_ism_scalar_bucket_cell(bucket, col_desc, col_idx, 0, decode)?;
        return Ok(vec![value; rows_in_bucket]);
    }

    let col_index = &bucket.col_indices[col_idx];
    if col_index.row_nrs.is_empty() || col_index.row_nrs.len() != col_index.offsets.len() {
        return Err(StorageError::FormatMismatch(format!(
            "ISM sparse bucket value offset missing for column '{}'",
            col_desc.col_name
        )));
    }
    let mut values = Vec::with_capacity(rows_in_bucket);
    if col_index.row_nrs[0] == 0 && col_index.row_nrs.windows(2).all(|w| w[0] < w[1]) {
        for (entry, (&start, &offset)) in
            col_index.row_nrs.iter().zip(&col_index.offsets).enumerate()
        {
            let start = start as usize;
            if start >= rows_in_bucket {
                break;
            }
            let end = col_index
                .row_nrs
                .get(entry + 1)
                .map_or(rows_in_bucket, |&next| rows_in_bucket.min(next as usize));
            let val = read_scalar_at(&bucket.data, offset as usize, dt, big_endian)?;
            let cell = scalar_from_value(val, col_desc, "sparse bucket", preserve_defaults)?;
            values.extend(std::iter::repeat_n(cell, end - start));
        }
        return Ok(values);
    }

    for rel_row in 0..rows_in_bucket {
        let rel_u32 = u32::try_from(rel_row)
            .map_err(|_| StorageError::FormatMismatch("ISM relative row exceeds u32".into()))?;
        values.push(decode_ism_scalar_bucket_cell(
            bucket, col_desc, col_idx, rel_u32, decode,
        )?);
    }
    Ok(values)
}

/// Serialize one ISM bucket into `raw` (resized/zeroed to `bucket_size`).
/// Returns `Ok(false)` if data + index do not fit in `bucket_size`.
pub(super) fn serialize_ism_bucket_into(
    raw: &mut Vec<u8>,
    bucket_size: u32,
    data: &[u8],
    col_indices: &[(Vec<u32>, Vec<u32>)],
    big_endian: bool,
) -> Result<bool, StorageError> {
    let bucket_size_usize = validate_bucket_size(bucket_size)?;

    let mut index_len = 0usize;
    for (row_nrs, offsets) in col_indices {
        if row_nrs.len() != offsets.len() {
            return Err(StorageError::FormatMismatch(
                "ISM bucket row/offset index length mismatch".to_string(),
            ));
        }
        let entries_bytes = row_nrs
            .len()
            .checked_mul(8)
            .and_then(|n| n.checked_add(4))
            .ok_or_else(|| StorageError::FormatMismatch("ISM bucket index size overflow".into()))?;
        index_len = index_len
            .checked_add(entries_bytes)
            .ok_or_else(|| StorageError::FormatMismatch("ISM bucket index size overflow".into()))?;
    }

    let index_start = 4usize
        .checked_add(data.len())
        .ok_or_else(|| StorageError::FormatMismatch("ISM bucket data size overflow".into()))?;
    let required = index_start
        .checked_add(index_len)
        .ok_or_else(|| StorageError::FormatMismatch("ISM bucket total size overflow".into()))?;
    if required > bucket_size_usize {
        return Ok(false);
    }
    if index_start >= ISM_MAX_BUCKET_SIZE {
        return Err(StorageError::FormatMismatch(format!(
            "ISM bucket index offset {index_start} exceeds 28-bit limit"
        )));
    }

    raw.clear();
    raw.resize(bucket_size_usize, 0);
    let encode_u32 = |v: u32| {
        if big_endian {
            v.to_be_bytes()
        } else {
            v.to_le_bytes()
        }
    };

    let index_offset = u32::try_from(index_start)
        .map_err(|_| StorageError::FormatMismatch("ISM bucket index offset exceeds u32".into()))?;
    raw[0..4].copy_from_slice(&encode_u32(index_offset));
    raw[4..index_start].copy_from_slice(data);

    let mut cursor = index_start;
    for (row_nrs, offsets) in col_indices {
        let count = u32::try_from(row_nrs.len()).map_err(|_| {
            StorageError::FormatMismatch("ISM bucket column entry count exceeds u32".into())
        })?;
        raw[cursor..cursor + 4].copy_from_slice(&encode_u32(count));
        cursor += 4;
        for &r in row_nrs {
            raw[cursor..cursor + 4].copy_from_slice(&encode_u32(r));
            cursor += 4;
        }
        for &o in offsets {
            raw[cursor..cursor + 4].copy_from_slice(&encode_u32(o));
            cursor += 4;
        }
    }
    Ok(true)
}

pub(super) fn serialize_ism_bucket(
    bucket_size: u32,
    data: &[u8],
    col_indices: &[(Vec<u32>, Vec<u32>)],
    big_endian: bool,
) -> Result<Option<Vec<u8>>, StorageError> {
    let mut raw = Vec::new();
    if serialize_ism_bucket_into(&mut raw, bucket_size, data, col_indices, big_endian)? {
        Ok(Some(raw))
    } else {
        Ok(None)
    }
}

// ---------------------------------------------------------------------------
// Serialization helpers
// ---------------------------------------------------------------------------

pub(super) fn serialize_ism_header(
    bucket_size: u32,
    nr_buckets: u32,
    big_endian: bool,
    cache_size: u32,
) -> Result<Vec<u8>, StorageError> {
    encode_ism_header(&IsmHeader {
        version: if big_endian { 4 } else { 5 },
        bucket_size,
        nr_buckets,
        pers_cache_size: cache_size,
        uniq_nr: 0,
        nr_free_buckets: 0,
        first_free_bucket: -1,
        big_endian,
        io_order: if big_endian {
            ByteOrder::BigEndian
        } else {
            ByteOrder::LittleEndian
        },
    })
}

pub(super) fn encode_ism_header(header: &IsmHeader) -> Result<Vec<u8>, StorageError> {
    let mut buf = AipsIoBufferWriter::new(header.io_order);
    buf.putstart("IncrementalStMan", header.version)?;
    if header.version >= 5 {
        buf.put_bool(header.big_endian);
    }
    buf.put_u32(header.bucket_size);
    buf.put_u32(header.nr_buckets);
    buf.put_u32(header.pers_cache_size);
    buf.put_u32(header.uniq_nr);
    if header.version > 1 {
        buf.put_u32(header.nr_free_buckets);
        buf.put_i32(header.first_free_bucket);
    }
    buf.putend()?;
    let mut bytes = buf.into_bytes();
    if bytes.len() > ISM_HEADER_SIZE as usize {
        return Err(StorageError::FormatMismatch(format!(
            "ISM header length {} exceeds {ISM_HEADER_SIZE} bytes",
            bytes.len()
        )));
    }
    bytes.resize(ISM_HEADER_SIZE as usize, 0);
    Ok(bytes)
}

pub(super) fn serialize_ism_index(
    rows: &[u64],
    bucket_nrs: &[u32],
    big_endian: bool,
) -> Result<Vec<u8>, StorageError> {
    let io_order = if big_endian {
        ByteOrder::BigEndian
    } else {
        ByteOrder::LittleEndian
    };
    encode_ism_index(rows, bucket_nrs, io_order)
}

pub(super) fn encode_ism_index(
    rows: &[u64],
    bucket_nrs: &[u32],
    io_order: ByteOrder,
) -> Result<Vec<u8>, StorageError> {
    if rows.len() != bucket_nrs.len() + 1 {
        return Err(StorageError::FormatMismatch(format!(
            "ISMIndex rows length {} must equal bucket_nrs length {} + 1",
            rows.len(),
            bucket_nrs.len()
        )));
    }
    let nused = u32::try_from(bucket_nrs.len())
        .map_err(|_| StorageError::FormatMismatch("ISMIndex bucket count exceeds u32".into()))?;
    let rows_len = u32::try_from(rows.len())
        .map_err(|_| StorageError::FormatMismatch("ISMIndex row entry count exceeds u32".into()))?;

    let mut buf = AipsIoBufferWriter::new(io_order);

    // Use version 2 (64-bit row numbers) for safety
    buf.putstart("ISMIndex", 2)?;
    buf.put_u32(nused);

    // rows: Block<Int64> (version 2)
    buf.putstart("Block", 1)?;
    buf.put_u32(rows_len);
    for &r in rows {
        buf.put_u64(r);
    }
    buf.putend()?;

    // bucketNr: Block<uInt>
    buf.putstart("Block", 1)?;
    buf.put_u32(nused);
    for &b in bucket_nrs {
        buf.put_u32(b);
    }
    buf.putend()?;

    buf.putend()?;
    Ok(buf.into_bytes())
}
