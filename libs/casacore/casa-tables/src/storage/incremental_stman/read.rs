// SPDX-License-Identifier: LGPL-3.0-or-later

use std::iter::repeat_n;

use super::*;

/// Validate the active prefix `rows[..=used]` and `bucket_nrs[..used]` of an
/// `ISMIndex`, ignoring any trailing unused `Block` slots emitted by casacore.
pub(super) fn validate_ism_index(index: &IsmIndex) -> Result<(&[u64], &[u32]), StorageError> {
    if index.used > index.bucket_nrs.len() || index.used >= index.rows.len() {
        return Err(StorageError::FormatMismatch(format!(
            "invalid ISMIndex counts: used={}, rows={}, bucket_nrs={}",
            index.used,
            index.rows.len(),
            index.bucket_nrs.len()
        )));
    }
    let active_rows = &index.rows[..=index.used];
    let active_buckets = &index.bucket_nrs[..index.used];
    if active_rows[0] != 0 {
        return Err(StorageError::FormatMismatch(format!(
            "ISMIndex does not start at row 0 (starts at {})",
            active_rows[0]
        )));
    }
    // Valid empty tables have either used == 0 ([0]) or casacore's canonical
    // 0-row bucket 0 (used == 1, rows == [0, 0]). Non-empty tables must have
    // strictly increasing active row boundaries.
    if index.used > 0
        && !(index.used == 1 && active_rows[1] == 0)
        && active_rows.windows(2).any(|pair| pair[0] >= pair[1])
    {
        return Err(StorageError::FormatMismatch(
            "ISMIndex active row boundaries are not strictly increasing".to_string(),
        ));
    }
    Ok((active_rows, active_buckets))
}

/// Find the active bucket interval covering `row` within validated `active_rows`.
pub(super) fn find_active_interval(active_rows: &[u64], row: usize) -> Result<usize, StorageError> {
    let row_u64 = row as u64;
    let interval = active_rows.partition_point(|&start| start <= row_u64);
    if interval == 0 || interval >= active_rows.len() {
        return Err(StorageError::FormatMismatch(format!(
            "ISM index has no bucket for row {row}"
        )));
    }
    let idx = interval - 1;
    if row_u64 < active_rows[idx] || row_u64 >= active_rows[interval] {
        return Err(StorageError::FormatMismatch(format!(
            "ISM index has no bucket for row {row}"
        )));
    }
    Ok(idx)
}

fn checked_shape_elements(shape: &[i32]) -> Result<usize, StorageError> {
    shape.iter().try_fold(1usize, |acc, &dim| {
        let size = usize::try_from(dim).map_err(|_| {
            StorageError::FormatMismatch(format!("negative ISM array shape dimension {dim}"))
        })?;
        acc.checked_mul(size)
            .ok_or_else(|| StorageError::FormatMismatch("ISM array shape overflow".into()))
    })
}

fn is_contiguous_rows(rows: &[usize]) -> bool {
    rows.windows(2)
        .all(|pair| pair[0].checked_add(1) == Some(pair[1]))
}

#[allow(clippy::too_many_arguments)]
fn decode_ism_bucket_column_runs(
    file_path: &Path,
    bucket: &IsmBucket,
    col_desc: &ColumnDescContents,
    source_col_idx: usize,
    dt: CasacoreDataType,
    nrelem: usize,
    is_direct_fixed_array: bool,
    is_indirect_array: bool,
    rows_in_bucket: usize,
    be: bool,
    array_reader: &mut Option<StManArrayFileReader>,
    flat_out: &mut Vec<casa_core::Value>,
    indirect_out: &mut Option<Vec<Option<casa_core::Value>>>,
) -> Result<(), StorageError> {
    if source_col_idx >= bucket.col_indices.len() {
        if is_indirect_array {
            indirect_out
                .as_mut()
                .expect("indirect ISM column storage")
                .extend(repeat_n(None, rows_in_bucket));
        } else {
            flat_out.extend(repeat_n(default_value(dt, false, col_desc), rows_in_bucket));
        }
        return Ok(());
    }

    let col_index = &bucket.col_indices[source_col_idx];
    let mut rel_row = 0usize;
    while rel_row < rows_in_bucket {
        let rel_u32 = u32::try_from(rel_row)
            .map_err(|_| StorageError::FormatMismatch("ISM relative row exceeds u32".into()))?;
        let k = get_interval(col_index, rel_u32);
        let run_end = col_index
            .row_nrs
            .get(k + 1)
            .map_or(rows_in_bucket, |&r| (r as usize).min(rows_in_bucket));
        if run_end <= rel_row {
            return Err(StorageError::FormatMismatch(format!(
                "ISM column '{}' has non-increasing bucket row index at relative row {rel_row}",
                col_desc.col_name
            )));
        }
        let run_rows = run_end - rel_row;
        let data_offset = *col_index.offsets.get(k).ok_or_else(|| {
            StorageError::FormatMismatch(format!(
                "ISM column '{}' missing bucket value offset",
                col_desc.col_name
            ))
        })? as usize;

        if is_indirect_array {
            let offset_value =
                read_scalar_at(&bucket.data, data_offset, CasacoreDataType::TpInt64, be)?;
            let offset = match offset_value {
                casa_core::Value::Scalar(casa_core::ScalarValue::Int64(value)) => value,
                other => {
                    return Err(StorageError::FormatMismatch(format!(
                        "ISM indirect column '{}' expected Int64 offset, got {other:?}",
                        col_desc.col_name
                    )));
                }
            };
            let value = if offset == 0 {
                None
            } else {
                let reader = match array_reader.as_mut() {
                    Some(reader) => reader,
                    None => {
                        let array_path = indirect_array_path(file_path);
                        if !DataFile::is_file(&array_path) {
                            return Err(StorageError::MissingDataFile(array_path));
                        }
                        array_reader.insert(StManArrayFileReader::open(&array_path, be)?)
                    }
                };
                reader.read_array_at(offset, dt)?
            };
            let dst = indirect_out.as_mut().expect("indirect ISM column storage");
            if run_rows == 1 {
                dst.push(value);
            } else {
                dst.extend(repeat_n(value, run_rows));
            }
        } else {
            let value = if is_direct_fixed_array {
                let slice = bucket.data.get(data_offset..).ok_or_else(|| {
                    StorageError::FormatMismatch(format!(
                        "ISM array offset {data_offset} exceeds bucket data length {}",
                        bucket.data.len()
                    ))
                })?;
                decode_array_cell(slice, dt, nrelem, &col_desc.shape, be)?
            } else {
                read_scalar_at(&bucket.data, data_offset, dt, be)?
            };
            if run_rows == 1 {
                flat_out.push(value);
            } else {
                flat_out.extend(repeat_n(value, run_rows));
            }
        }
        rel_row = run_end;
    }
    Ok(())
}

pub(crate) fn read_ism_file_columns(
    file_path: &Path,
    dm_blob: &[u8],
    col_descs: &[(usize, &ColumnDescContents)],
    total_column_count: usize,
    nrrow: usize,
) -> Result<Vec<(String, IsmColumnResult)>, StorageError> {
    let mut file = DataFile::open(file_path)?;
    let header = parse_ism_header(&mut file)?;
    let _dm_name = parse_ism_dm_blob(dm_blob)?;
    let index = parse_ism_index(&mut file, &header)?;
    let (active_rows, active_buckets) = validate_ism_index(&index)?;
    let be = header.big_endian;

    let col_info: Vec<(CasacoreDataType, usize, bool, bool)> = col_descs
        .iter()
        .map(|(_, c)| {
            let scalar_dt =
                CasacoreDataType::from_primitive_type(c.require_primitive_type()?, false);
            let nrelem = if c.is_array && !c.shape.is_empty() {
                checked_shape_elements(&c.shape)?
            } else {
                1
            };
            let indirect = is_ism_indirect_array(c);
            Ok((
                scalar_dt,
                nrelem,
                c.is_array && !indirect && !c.shape.is_empty(),
                indirect,
            ))
        })
        .collect::<Result<_, StorageError>>()?;

    let mut array_reader: Option<StManArrayFileReader> = None;

    let ncol = col_descs.len();
    let mut flat_columns: Vec<Vec<casa_core::Value>> = col_info
        .iter()
        .map(|&(_, _, _, indirect)| {
            if indirect {
                Vec::new()
            } else {
                Vec::with_capacity(nrrow)
            }
        })
        .collect();
    let mut indirect_columns: Vec<Option<Vec<Option<casa_core::Value>>>> = col_info
        .iter()
        .map(|&(_, _, _, indirect)| indirect.then(|| Vec::with_capacity(nrrow)))
        .collect();

    let mut last_bucket_nr: Option<u32> = None;
    let mut cached_bucket: Option<IsmBucket> = None;

    for (interval, &bucket_nr) in active_buckets.iter().enumerate() {
        let bucket_start = usize::try_from(active_rows[interval]).unwrap_or(usize::MAX);
        if bucket_start >= nrrow {
            break;
        }
        let bucket_end = usize::try_from(active_rows[interval + 1])
            .unwrap_or(usize::MAX)
            .min(nrrow);
        let rows_in_bucket = bucket_end - bucket_start;
        if rows_in_bucket == 0 {
            continue;
        }

        if last_bucket_nr != Some(bucket_nr) {
            let raw = read_ism_bucket(&mut file, &header, bucket_nr)?;
            cached_bucket = Some(parse_ism_bucket(&raw, total_column_count, be)?);
            last_bucket_nr = Some(bucket_nr);
        }
        let bucket = cached_bucket.as_ref().expect("ISM bucket loaded");

        for (out_col_idx, &(source_col_idx, col_desc)) in col_descs.iter().enumerate() {
            let (dt, nrelem, is_direct_fixed_array, is_indirect_array) = col_info[out_col_idx];
            decode_ism_bucket_column_runs(
                file_path,
                bucket,
                col_desc,
                source_col_idx,
                dt,
                nrelem,
                is_direct_fixed_array,
                is_indirect_array,
                rows_in_bucket,
                be,
                &mut array_reader,
                &mut flat_columns[out_col_idx],
                &mut indirect_columns[out_col_idx],
            )?;
        }
    }

    let mut result = Vec::with_capacity(ncol);
    for (col_idx, &(_, col_desc)) in col_descs.iter().enumerate() {
        let (dt, nrelem, is_direct_fixed_array, is_indirect_array) = col_info[col_idx];
        if is_indirect_array {
            result.push((
                col_desc.col_name.clone(),
                IsmColumnResult::Indirect(
                    indirect_columns[col_idx]
                        .take()
                        .expect("indirect ISM column storage"),
                ),
            ));
        } else {
            let values = std::mem::take(&mut flat_columns[col_idx]);
            let raw = if is_direct_fixed_array {
                flatten_array_cells(&values, dt, nrelem)?
            } else {
                values_to_column_raw_scalar(values, dt)?
            };
            result.push((col_desc.col_name.clone(), IsmColumnResult::Flat(raw)));
        }
    }

    Ok(result)
}

enum LoadedIsmLayout<'a> {
    Retained(&'a retained::SelectedIsmLayout),
    Parsed(retained::SelectedIsmLayout),
}

impl LoadedIsmLayout<'_> {
    fn header(&self) -> &IsmHeader {
        match self {
            Self::Retained(layout) => &layout.header,
            Self::Parsed(layout) => &layout.header,
        }
    }

    fn index(&self) -> &IsmIndex {
        match self {
            Self::Retained(layout) => &layout.index,
            Self::Parsed(layout) => &layout.index,
        }
    }
}

fn load_ism_layout<'a>(
    file: &mut DataFile,
    dm_blob: &[u8],
    retained: Option<&'a RetainedIsmLayout>,
) -> Result<LoadedIsmLayout<'a>, StorageError> {
    if let Some(layout) = retained.and_then(|layout| layout.for_file(file)) {
        return Ok(LoadedIsmLayout::Retained(layout));
    }
    Ok(LoadedIsmLayout::Parsed(retained::SelectedIsmLayout::read(
        file, dm_blob,
    )?))
}

pub(in crate::storage) fn read_ism_scalar_column_rows(
    file_path: &Path,
    dm_blob: &[u8],
    retained: Option<&RetainedIsmLayout>,
    col_descs: &[&ColumnDescContents],
    target_col_idx: usize,
    selected_rows: &[usize],
    preserve_defaults: bool,
) -> Result<Option<Vec<Option<ScalarValue>>>, StorageError> {
    if target_col_idx >= col_descs.len() {
        return Err(StorageError::FormatMismatch(format!(
            "ISM scalar column index {target_col_idx} is out of range"
        )));
    }
    let target_col_desc = col_descs[target_col_idx];
    if target_col_desc.is_array || target_col_desc.is_record() {
        return Ok(None);
    }
    if selected_rows.is_empty() {
        return Ok(Some(Vec::new()));
    }

    let cache_key =
        selected_scalars_cache::key(file_path, col_descs, selected_rows, preserve_defaults)?;
    if let Some(values) =
        selected_scalars_cache::get(&cache_key, target_col_idx, selected_rows.len())
    {
        return Ok(Some(values));
    }

    let values_by_column = read_ism_scalar_columns_rows_uncached(
        file_path,
        dm_blob,
        retained,
        col_descs,
        selected_rows,
        preserve_defaults,
    )?;
    let values = values_by_column
        .get(target_col_idx)
        .cloned()
        .ok_or_else(|| {
            StorageError::FormatMismatch(format!(
                "ISM scalar column '{}' missing from selected-row cache",
                target_col_desc.col_name
            ))
        })?;
    selected_scalars_cache::insert(cache_key, values_by_column);
    Ok(Some(values))
}

/// Fill selected direct fixed-shape f64 cells from their original ISM buckets.
/// The caller owns the packed output; only the current bucket is retained.
pub(in crate::storage) fn fill_ism_f64_array_rows(
    file_path: &Path,
    dm_blob: &[u8],
    retained: Option<&RetainedIsmLayout>,
    col_descs: &[&ColumnDescContents],
    target_col_idx: usize,
    selected_rows: &[usize],
    values: &mut Vec<f64>,
) -> Result<usize, StorageError> {
    let column = col_descs.get(target_col_idx).ok_or_else(|| {
        StorageError::FormatMismatch("ISM array column binding is missing".into())
    })?;
    if !column.is_array
        || column.option & 1 == 0
        || column.nrdim != 1
        || column.shape.len() != 1
        || column.shape[0] <= 0
        || column.require_primitive_type()? != casa_core::PrimitiveType::Float64
    {
        return Err(StorageError::FormatMismatch(format!(
            "typed selected ISM reads require a direct fixed-shape f64 vector, got '{}'",
            column.col_name
        )));
    }
    let axis0_count = column.shape[0] as usize;
    let output_count = selected_rows
        .len()
        .checked_mul(axis0_count)
        .ok_or_else(|| StorageError::FormatMismatch("ISM selected array size overflow".into()))?;
    let cell_bytes = axis0_count
        .checked_mul(8)
        .ok_or_else(|| StorageError::FormatMismatch("ISM array cell size overflow".into()))?;
    if selected_rows.is_empty() {
        values.clear();
        return Ok(axis0_count);
    }
    let mut file = DataFile::open(file_path)?;
    let layout = load_ism_layout(&mut file, dm_blob, retained)?;
    let header = layout.header();
    let (active_rows, active_buckets) = validate_ism_index(layout.index())?;

    values.clear();
    values.try_reserve(output_count).map_err(|err| {
        StorageError::FormatMismatch(format!("cannot allocate ISM selected array output: {err}"))
    })?;
    values.resize(output_count, 0.0);

    let mut requests: Vec<_> = selected_rows.iter().copied().enumerate().collect();
    requests.sort_unstable_by_key(|&(_, row)| row);
    let mut cached_interval = None;
    let mut cached_bucket_nr = None;
    let mut cached_bucket_start = 0usize;
    let mut cached_bucket_end = 0usize;
    let mut cached_bucket = None;
    for (output_row, row) in requests {
        if cached_interval.is_none() || row < cached_bucket_start || row >= cached_bucket_end {
            let interval = find_active_interval(active_rows, row)?;
            let bucket_nr = active_buckets[interval];
            if cached_bucket_nr != Some(bucket_nr) {
                let raw = read_ism_bucket(&mut file, header, bucket_nr)?;
                cached_bucket = Some(parse_ism_bucket(&raw, col_descs.len(), header.big_endian)?);
                cached_bucket_nr = Some(bucket_nr);
            }
            cached_interval = Some(interval);
            cached_bucket_start = active_rows[interval] as usize;
            cached_bucket_end = active_rows[interval + 1] as usize;
        }
        let bucket = cached_bucket.as_ref().expect("selected ISM bucket loaded");
        let column_index = bucket.col_indices.get(target_col_idx).ok_or_else(|| {
            StorageError::FormatMismatch("ISM selected array value index is missing".into())
        })?;
        let relative_row = u32::try_from(row - cached_bucket_start).map_err(|_| {
            StorageError::FormatMismatch("ISM selected array relative row overflow".into())
        })?;
        let value_interval = get_interval(column_index, relative_row);
        let offset = *column_index.offsets.get(value_interval).ok_or_else(|| {
            StorageError::FormatMismatch("ISM selected array value offset is missing".into())
        })? as usize;
        let end = offset.checked_add(cell_bytes).ok_or_else(|| {
            StorageError::FormatMismatch("ISM selected array offset overflow".into())
        })?;
        let raw = bucket.data.get(offset..end).ok_or_else(|| {
            StorageError::FormatMismatch("ISM selected array exceeds its bucket".into())
        })?;
        for (output, bytes) in values[output_row * axis0_count..(output_row + 1) * axis0_count]
            .iter_mut()
            .zip(raw.as_chunks::<8>().0)
        {
            *output = if header.big_endian {
                read_f64_be(bytes)
            } else {
                read_f64_le(bytes)
            };
        }
    }
    Ok(axis0_count)
}

pub(in crate::storage) enum IsmScalarRows<'a> {
    All(usize),
    Selected(&'a [usize]),
}

fn fill_required_scalar_slice(
    output: &mut RequiredScalarColumnData,
    range: std::ops::Range<usize>,
    bucket_data: &[u8],
    offset: usize,
    big_endian: bool,
) -> Result<(), StorageError> {
    let need = |width: usize| -> Result<&[u8], StorageError> {
        let end = offset.checked_add(width).ok_or_else(|| {
            StorageError::FormatMismatch("ISM required scalar offset overflow".to_string())
        })?;
        bucket_data.get(offset..end).ok_or_else(|| {
            StorageError::FormatMismatch(format!(
                "ISM required scalar offset {offset}..{end} exceeds bucket data length {}",
                bucket_data.len()
            ))
        })
    };
    match output {
        RequiredScalarColumnData::Bool(values) => {
            values[range].fill(need(1)?[0] != 0);
        }
        RequiredScalarColumnData::Int32(values) => {
            let b = need(4)?;
            values[range].fill(if big_endian {
                read_i32_be(b)
            } else {
                read_i32_le(b)
            });
        }
        RequiredScalarColumnData::Float32(values) => {
            let b = need(4)?;
            values[range].fill(if big_endian {
                read_f32_be(b)
            } else {
                read_f32_le(b)
            });
        }
        RequiredScalarColumnData::Float64(values) => {
            let b = need(8)?;
            values[range].fill(if big_endian {
                read_f64_be(b)
            } else {
                read_f64_le(b)
            });
        }
    }
    Ok(())
}

fn prepare_required_scalar_outputs(
    requested_col_descs: &[(usize, &ColumnDescContents)],
    row_count: usize,
    outputs: &mut HashMap<String, RequiredScalarColumnData>,
) -> Result<(), StorageError> {
    // Validate all descriptors and existing output types before mutating `outputs`.
    for (_, col_desc) in requested_col_descs {
        if col_desc.is_array || col_desc.is_record() {
            return Err(StorageError::FormatMismatch(format!(
                "required selected-row ISM column '{}' is not a scalar column",
                col_desc.col_name
            )));
        }
        let supported = matches!(
            col_desc.data_type,
            CasacoreDataType::TpBool
                | CasacoreDataType::TpInt
                | CasacoreDataType::TpFloat
                | CasacoreDataType::TpDouble
        );
        if !supported {
            return Err(StorageError::FormatMismatch(format!(
                "required selected-row ISM column '{}' has unsupported type {:?}",
                col_desc.col_name, col_desc.data_type
            )));
        }
        if let Some(existing) = outputs.get(&col_desc.col_name) {
            let matches_existing = matches!(
                (col_desc.data_type, existing),
                (CasacoreDataType::TpBool, RequiredScalarColumnData::Bool(_))
                    | (CasacoreDataType::TpInt, RequiredScalarColumnData::Int32(_))
                    | (
                        CasacoreDataType::TpFloat,
                        RequiredScalarColumnData::Float32(_)
                    )
                    | (
                        CasacoreDataType::TpDouble,
                        RequiredScalarColumnData::Float64(_)
                    )
            );
            if !matches_existing {
                return Err(StorageError::FormatMismatch(format!(
                    "required selected-row ISM column '{}' has incompatible output type",
                    col_desc.col_name
                )));
            }
        }
    }

    for (_, col_desc) in requested_col_descs {
        let values =
            outputs
                .entry(col_desc.col_name.clone())
                .or_insert_with(|| match col_desc.data_type {
                    CasacoreDataType::TpBool => RequiredScalarColumnData::Bool(Vec::new()),
                    CasacoreDataType::TpInt => RequiredScalarColumnData::Int32(Vec::new()),
                    CasacoreDataType::TpFloat => RequiredScalarColumnData::Float32(Vec::new()),
                    CasacoreDataType::TpDouble => RequiredScalarColumnData::Float64(Vec::new()),
                    _ => unreachable!("validated required scalar data type"),
                });
        match values {
            RequiredScalarColumnData::Bool(v) => {
                v.clear();
                v.try_reserve(row_count).map_err(|e| {
                    StorageError::FormatMismatch(format!("ISM required bool allocation: {e}"))
                })?;
                v.resize(row_count, false);
            }
            RequiredScalarColumnData::Int32(v) => {
                v.clear();
                v.try_reserve(row_count).map_err(|e| {
                    StorageError::FormatMismatch(format!("ISM required i32 allocation: {e}"))
                })?;
                v.resize(row_count, 0);
            }
            RequiredScalarColumnData::Float32(v) => {
                v.clear();
                v.try_reserve(row_count).map_err(|e| {
                    StorageError::FormatMismatch(format!("ISM required f32 allocation: {e}"))
                })?;
                v.resize(row_count, 0.0);
            }
            RequiredScalarColumnData::Float64(v) => {
                v.clear();
                v.try_reserve(row_count).map_err(|e| {
                    StorageError::FormatMismatch(format!("ISM required f64 allocation: {e}"))
                })?;
                v.resize(row_count, 0.0);
            }
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn read_ism_required_scalar_contiguous(
    file: &mut DataFile,
    header: &IsmHeader,
    active_rows: &[u64],
    active_buckets: &[u32],
    total_column_count: usize,
    requested_col_descs: &[(usize, &ColumnDescContents)],
    start_row: usize,
    row_count: usize,
    allow_missing_column: bool,
    outputs: &mut HashMap<String, RequiredScalarColumnData>,
) -> Result<(), StorageError> {
    let mut row_index = start_row;
    let selected_end = row_index
        .checked_add(row_count)
        .ok_or_else(|| StorageError::FormatMismatch("ISM row range overflow".to_string()))?;
    let mut interval_idx = find_active_interval(active_rows, row_index)?;
    let mut output_start = 0usize;
    while row_index < selected_end {
        if interval_idx >= active_buckets.len()
            || (active_rows[interval_idx] as usize) > row_index
            || (active_rows[interval_idx + 1] as usize) <= row_index
        {
            return Err(StorageError::FormatMismatch(format!(
                "ISM index has no bucket for row {row_index}"
            )));
        }
        let bucket_start = active_rows[interval_idx] as usize;
        let bucket_end = (active_rows[interval_idx + 1] as usize).min(selected_end);
        let bucket_nr = active_buckets[interval_idx];
        let raw_bucket = read_ism_bucket(file, header, bucket_nr)?;
        let bucket = parse_ism_bucket(&raw_bucket, total_column_count, header.big_endian)?;
        let relative_start = row_index - bucket_start;
        let span_rows = bucket_end - row_index;
        for (col_idx, col_desc) in requested_col_descs {
            let Some(col_index) = bucket.col_indices.get(*col_idx) else {
                if allow_missing_column {
                    continue;
                }
                return Err(StorageError::FormatMismatch(format!(
                    "required ISM column '{}' missing bucket index {col_idx}",
                    col_desc.col_name
                )));
            };
            let output = outputs
                .get_mut(&col_desc.col_name)
                .expect("required ISM output initialized before range decode");
            fill_ism_required_scalar_range(
                output,
                &bucket.data,
                col_index,
                relative_start,
                output_start,
                span_rows,
                header.big_endian,
            )?;
        }
        row_index = bucket_end;
        output_start += span_rows;
        interval_idx += 1;
    }
    Ok(())
}

/// Expand each ISM run directly into the typed destination. A full column
/// needs neither a row-index vector nor a temporary value per row.
pub(in crate::storage) fn read_ism_required_scalar_columns(
    file_path: &Path,
    dm_blob: &[u8],
    retained: Option<&RetainedIsmLayout>,
    total_column_count: usize,
    requested_col_descs: &[(usize, &ColumnDescContents)],
    rows: IsmScalarRows<'_>,
    outputs: &mut HashMap<String, RequiredScalarColumnData>,
) -> Result<(), StorageError> {
    let (row_count, selected_rows) = match rows {
        IsmScalarRows::All(count) => (count, None),
        IsmScalarRows::Selected(rows) => (rows.len(), Some(rows)),
    };
    prepare_required_scalar_outputs(requested_col_descs, row_count, outputs)?;
    if row_count == 0 || requested_col_descs.is_empty() {
        if retained.is_none() {
            let _dm_name = parse_ism_dm_blob(dm_blob)?;
        }
        return Ok(());
    }

    let mut file = DataFile::open(file_path)?;
    let layout = load_ism_layout(&mut file, dm_blob, retained)?;
    let header = layout.header();
    let (active_rows, active_buckets) = validate_ism_index(layout.index())?;

    let mut requests: Vec<(usize, usize)> = if let Some(indices) = selected_rows
        && !is_contiguous_rows(indices)
    {
        indices
            .iter()
            .copied()
            .enumerate()
            .map(|(out_idx, row)| (row, out_idx))
            .collect()
    } else {
        let start_row = selected_rows.map_or(0, |indices| indices[0]);
        return read_ism_required_scalar_contiguous(
            &mut file,
            header,
            active_rows,
            active_buckets,
            total_column_count,
            requested_col_descs,
            start_row,
            row_count,
            selected_rows.is_none(),
            outputs,
        );
    };
    requests.sort_unstable_by_key(|&(row_index, _)| row_index);

    // Sorted requests for a bucket form one slice. Resolve each column
    // and its destination once for that slice, even with duplicate rows.
    let mut pending = requests.as_slice();
    while let Some(&(row_index, _)) = pending.first() {
        let interval_idx = find_active_interval(active_rows, row_index)?;
        let bucket_nr = active_buckets[interval_idx];
        let bucket_start = active_rows[interval_idx] as usize;
        let bucket_end_u64 = active_rows[interval_idx + 1];
        let end = pending.partition_point(|&(row, _)| (row as u64) < bucket_end_u64);
        if end == 0 {
            return Err(StorageError::FormatMismatch(format!(
                "ISM index interval stalled at row {row_index}"
            )));
        }
        let (selected, rest) = pending.split_at(end);
        pending = rest;
        let raw_bucket = read_ism_bucket(&mut file, header, bucket_nr)?;
        let bucket = parse_ism_bucket(&raw_bucket, total_column_count, header.big_endian)?;
        for (col_idx, col_desc) in requested_col_descs {
            let col_index = bucket.col_indices.get(*col_idx).ok_or_else(|| {
                StorageError::FormatMismatch(format!(
                    "required ISM column '{}' missing bucket index {col_idx}",
                    col_desc.col_name
                ))
            })?;
            let output = outputs
                .get_mut(&col_desc.col_name)
                .expect("required ISM output initialized before decode");
            for &(row, out_idx) in selected {
                let relative_row = u32::try_from(row - bucket_start).map_err(|_| {
                    StorageError::FormatMismatch("ISM relative row overflow".to_string())
                })?;
                let value_interval = get_interval(col_index, relative_row);
                let offset = *col_index.offsets.get(value_interval).ok_or_else(|| {
                    StorageError::FormatMismatch(format!(
                        "required ISM column '{}' missing value offset",
                        col_desc.col_name
                    ))
                })? as usize;
                fill_required_scalar_slice(
                    output,
                    out_idx..out_idx + 1,
                    &bucket.data,
                    offset,
                    header.big_endian,
                )?;
            }
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(super) fn fill_ism_required_scalar_range(
    output: &mut RequiredScalarColumnData,
    bucket_data: &[u8],
    col_index: &IsmBucketColIndex,
    source_row_start: usize,
    output_row_start: usize,
    row_count: usize,
    big_endian: bool,
) -> Result<(), StorageError> {
    let source_end = source_row_start
        .checked_add(row_count)
        .ok_or_else(|| StorageError::FormatMismatch("ISM required scalar range overflow".into()))?;
    let mut source_row = source_row_start;
    let mut output_row = output_row_start;
    while source_row < source_end {
        let source_u32 = u32::try_from(source_row)
            .map_err(|_| StorageError::FormatMismatch("ISM relative row exceeds u32".into()))?;
        let interval = get_interval(col_index, source_u32);
        let run_end = col_index
            .row_nrs
            .get(interval + 1)
            .map_or(source_end, |row| *row as usize)
            .min(source_end);
        if run_end <= source_row {
            return Err(StorageError::FormatMismatch(format!(
                "ISM required scalar column has non-increasing bucket row index at relative row {source_row}"
            )));
        }
        let run_rows = run_end - source_row;
        let offset = *col_index.offsets.get(interval).ok_or_else(|| {
            StorageError::FormatMismatch("ISM required scalar run has no offset".to_string())
        })? as usize;
        fill_required_scalar_slice(
            output,
            output_row..output_row + run_rows,
            bucket_data,
            offset,
            big_endian,
        )?;
        source_row = run_end;
        output_row += run_rows;
    }
    Ok(())
}

pub(crate) fn read_ism_scalar_column(
    file_path: &Path,
    dm_blob: &[u8],
    col_descs: &[&ColumnDescContents],
    target_col_idx: usize,
    nrrow: usize,
) -> Result<Option<Vec<Option<ScalarValue>>>, StorageError> {
    if target_col_idx >= col_descs.len() {
        return Err(StorageError::FormatMismatch(format!(
            "ISM scalar column index {target_col_idx} is out of range"
        )));
    }
    let target_col_desc = col_descs[target_col_idx];
    if target_col_desc.is_array || target_col_desc.is_record() {
        return Ok(None);
    }

    let _dm_name = parse_ism_dm_blob(dm_blob)?;
    let mut file = DataFile::open(file_path)?;
    let header = parse_ism_header(&mut file)?;
    let index = parse_ism_index(&mut file, &header)?;
    let (active_rows, active_buckets) = validate_ism_index(&index)?;
    let big_endian = header.big_endian;
    let scalar_dt =
        CasacoreDataType::from_primitive_type(target_col_desc.require_primitive_type()?, false);

    let mut values = Vec::with_capacity(nrrow);
    let mut last_bucket_nr = None;
    let mut cached_bucket = None;
    for (interval, &bucket_nr) in active_buckets.iter().enumerate() {
        let bucket_start = usize::try_from(active_rows[interval]).unwrap_or(usize::MAX);
        if bucket_start >= nrrow {
            break;
        }
        let bucket_end = usize::try_from(active_rows[interval + 1])
            .unwrap_or(usize::MAX)
            .min(nrrow);
        let rows_in_bucket = bucket_end - bucket_start;
        if rows_in_bucket == 0 {
            continue;
        }
        if last_bucket_nr != Some(bucket_nr) {
            let raw_bucket = read_ism_bucket(&mut file, &header, bucket_nr)?;
            cached_bucket = Some(parse_ism_bucket(&raw_bucket, col_descs.len(), big_endian)?);
            last_bucket_nr = Some(bucket_nr);
        }
        let bucket = cached_bucket
            .as_ref()
            .expect("ISM bucket loaded before scalar column extraction");
        values.extend(load_scalar_bucket_column_values(
            bucket,
            target_col_desc,
            target_col_idx,
            scalar_dt,
            rows_in_bucket,
            big_endian,
            false,
        )?);
    }

    values.truncate(nrrow);
    if values.len() < nrrow {
        values.resize(nrrow, None);
    }
    Ok(Some(values))
}

#[allow(clippy::too_many_arguments)]
fn fill_ism_optional_scalar_range(
    bucket: &IsmBucket,
    col_desc: &ColumnDescContents,
    col_idx: usize,
    source_row_start: usize,
    output_row_start: usize,
    row_count: usize,
    decode: IsmScalarCellDecode,
    column_values: &mut [Option<ScalarValue>],
) -> Result<(), StorageError> {
    if col_idx >= bucket.col_indices.len() {
        let value = decode_ism_scalar_bucket_cell(bucket, col_desc, col_idx, 0, decode)?;
        column_values[output_row_start..output_row_start + row_count].fill(value);
        return Ok(());
    }
    let col_index = &bucket.col_indices[col_idx];
    let source_end = source_row_start
        .checked_add(row_count)
        .ok_or_else(|| StorageError::FormatMismatch("ISM optional scalar range overflow".into()))?;
    let mut source_row = source_row_start;
    let mut output_row = output_row_start;
    while source_row < source_end {
        let source_u32 = u32::try_from(source_row)
            .map_err(|_| StorageError::FormatMismatch("ISM relative row exceeds u32".into()))?;
        let interval = get_interval(col_index, source_u32);
        let run_end = col_index
            .row_nrs
            .get(interval + 1)
            .map_or(source_end, |row| *row as usize)
            .min(source_end);
        if run_end <= source_row {
            return Err(StorageError::FormatMismatch(format!(
                "ISM column '{}' has non-increasing bucket row index at relative row {source_row}",
                col_desc.col_name
            )));
        }
        let run_rows = run_end - source_row;
        let value = decode_ism_scalar_bucket_cell(bucket, col_desc, col_idx, source_u32, decode)?;
        column_values[output_row..output_row + run_rows].fill(value);
        source_row = run_end;
        output_row += run_rows;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn fill_ism_optional_scalar_contiguous_rows(
    file: &mut DataFile,
    header: &IsmHeader,
    active_rows: &[u64],
    active_buckets: &[u32],
    col_descs: &[&ColumnDescContents],
    col_info: &[Option<CasacoreDataType>],
    selected_rows: &[usize],
    preserve_defaults: bool,
    values_by_column: &mut [Vec<Option<ScalarValue>>],
) -> Result<(), StorageError> {
    let selected_end = selected_rows[0]
        .checked_add(selected_rows.len())
        .ok_or_else(|| StorageError::FormatMismatch("ISM row range overflow".to_string()))?;
    let mut row_index = selected_rows[0];
    let mut interval_idx = find_active_interval(active_rows, row_index)?;
    let mut output_start = 0usize;
    let big_endian = header.big_endian;
    while row_index < selected_end {
        if interval_idx >= active_buckets.len()
            || (active_rows[interval_idx] as usize) > row_index
            || (active_rows[interval_idx + 1] as usize) <= row_index
        {
            return Err(StorageError::FormatMismatch(format!(
                "ISM index has no bucket for row {row_index}"
            )));
        }
        let bucket_start = active_rows[interval_idx] as usize;
        let bucket_end = (active_rows[interval_idx + 1] as usize).min(selected_end);
        let bucket_nr = active_buckets[interval_idx];
        let raw_bucket = read_ism_bucket(file, header, bucket_nr)?;
        let bucket = parse_ism_bucket(&raw_bucket, col_descs.len(), big_endian)?;
        let relative_start = row_index - bucket_start;
        let row_count = bucket_end - row_index;
        for (col_idx, ((col_desc, scalar_dt), column_values)) in col_descs
            .iter()
            .zip(col_info.iter())
            .zip(values_by_column.iter_mut())
            .enumerate()
        {
            if let Some(dt) = *scalar_dt {
                fill_ism_optional_scalar_range(
                    &bucket,
                    col_desc,
                    col_idx,
                    relative_start,
                    output_start,
                    row_count,
                    IsmScalarCellDecode {
                        dt,
                        big_endian,
                        preserve_defaults,
                    },
                    column_values,
                )?;
            }
        }
        row_index = bucket_end;
        output_start += row_count;
        interval_idx += 1;
    }
    Ok(())
}

pub(super) fn read_ism_scalar_columns_rows_uncached(
    file_path: &Path,
    dm_blob: &[u8],
    retained: Option<&RetainedIsmLayout>,
    col_descs: &[&ColumnDescContents],
    selected_rows: &[usize],
    preserve_defaults: bool,
) -> Result<Vec<Vec<Option<ScalarValue>>>, StorageError> {
    if selected_rows.is_empty() {
        return Ok(vec![Vec::new(); col_descs.len()]);
    }
    let col_info: Vec<Option<CasacoreDataType>> = col_descs
        .iter()
        .map(|col_desc| {
            if col_desc.is_array || col_desc.is_record() {
                return Ok(None);
            }
            Ok(Some(CasacoreDataType::from_primitive_type(
                col_desc.require_primitive_type()?,
                false,
            )))
        })
        .collect::<Result<_, StorageError>>()?;

    let mut file = DataFile::open(file_path)?;
    let layout = load_ism_layout(&mut file, dm_blob, retained)?;
    let header = layout.header();
    let (active_rows, active_buckets) = validate_ism_index(layout.index())?;
    let big_endian = header.big_endian;
    let mut values_by_column = (0..col_descs.len())
        .map(|_| vec![None; selected_rows.len()])
        .collect::<Vec<_>>();

    if is_contiguous_rows(selected_rows) {
        fill_ism_optional_scalar_contiguous_rows(
            &mut file,
            header,
            active_rows,
            active_buckets,
            col_descs,
            &col_info,
            selected_rows,
            preserve_defaults,
            &mut values_by_column,
        )?;
        return Ok(values_by_column);
    }

    let mut requests: Vec<(usize, usize)> = selected_rows
        .iter()
        .copied()
        .enumerate()
        .map(|(out_idx, row_index)| (row_index, out_idx))
        .collect();
    requests.sort_unstable_by_key(|&(row_index, _)| row_index);

    let mut cached_interval = None;
    let mut cached_bucket_nr = None;
    let mut cached_bucket_start = 0usize;
    let mut cached_bucket_end = 0usize;
    let mut cached_bucket: Option<IsmBucket> = None;

    for (row_index, out_idx) in requests {
        if cached_interval.is_none()
            || row_index < cached_bucket_start
            || row_index >= cached_bucket_end
        {
            let interval_idx = find_active_interval(active_rows, row_index)?;
            let bucket_nr = active_buckets[interval_idx];
            if cached_bucket_nr != Some(bucket_nr) {
                let raw_bucket = read_ism_bucket(&mut file, header, bucket_nr)?;
                cached_bucket = Some(parse_ism_bucket(&raw_bucket, col_descs.len(), big_endian)?);
                cached_bucket_nr = Some(bucket_nr);
            }
            cached_interval = Some(interval_idx);
            cached_bucket_start = active_rows[interval_idx] as usize;
            cached_bucket_end = active_rows[interval_idx + 1] as usize;
        }

        let bucket = cached_bucket
            .as_ref()
            .expect("ISM bucket loaded before decoding selected scalar cells");
        let rel_row = u32::try_from(row_index - cached_bucket_start).map_err(|_| {
            StorageError::FormatMismatch(format!(
                "ISM bucket relative row overflow for row {row_index}"
            ))
        })?;
        for (col_idx, ((col_desc, scalar_dt), column_values)) in col_descs
            .iter()
            .zip(col_info.iter())
            .zip(values_by_column.iter_mut())
            .enumerate()
        {
            if let Some(dt) = *scalar_dt {
                column_values[out_idx] = decode_ism_scalar_bucket_cell(
                    bucket,
                    col_desc,
                    col_idx,
                    rel_row,
                    IsmScalarCellDecode {
                        dt,
                        big_endian,
                        preserve_defaults,
                    },
                )?;
            }
        }
    }

    Ok(values_by_column)
}

pub(super) fn default_value(
    dt: CasacoreDataType,
    _is_array: bool,
    _col_desc: &ColumnDescContents,
) -> casa_core::Value {
    use casa_core::{ScalarValue, Value};
    match dt {
        CasacoreDataType::TpBool => Value::Scalar(ScalarValue::Bool(false)),
        CasacoreDataType::TpUChar => Value::Scalar(ScalarValue::UInt8(0)),
        CasacoreDataType::TpShort => Value::Scalar(ScalarValue::Int16(0)),
        CasacoreDataType::TpUShort => Value::Scalar(ScalarValue::UInt16(0)),
        CasacoreDataType::TpInt => Value::Scalar(ScalarValue::Int32(0)),
        CasacoreDataType::TpUInt => Value::Scalar(ScalarValue::UInt32(0)),
        CasacoreDataType::TpFloat => Value::Scalar(ScalarValue::Float32(0.0)),
        CasacoreDataType::TpDouble => Value::Scalar(ScalarValue::Float64(0.0)),
        CasacoreDataType::TpInt64 => Value::Scalar(ScalarValue::Int64(0)),
        CasacoreDataType::TpComplex => {
            Value::Scalar(ScalarValue::Complex32(casa_core::Complex32::new(0.0, 0.0)))
        }
        CasacoreDataType::TpDComplex => {
            Value::Scalar(ScalarValue::Complex64(casa_core::Complex64::new(0.0, 0.0)))
        }
        CasacoreDataType::TpString => Value::Scalar(ScalarValue::String(String::new())),
        _ => Value::Scalar(ScalarValue::Int32(0)),
    }
}

/// Convert scalar values into column-major ColumnRawData, moving Strings without cloning.
fn values_to_column_raw_scalar(
    values: Vec<casa_core::Value>,
    dt: CasacoreDataType,
) -> Result<ColumnRawData, StorageError> {
    use casa_core::{Complex32, Complex64, ScalarValue, Value};

    macro_rules! collect_scalar {
        ($raw:ident, $scalar:ident, $default:expr) => {
            Ok(ColumnRawData::$raw(
                values
                    .into_iter()
                    .map(|v| match v {
                        Value::Scalar(ScalarValue::$scalar(x)) => x,
                        _ => $default,
                    })
                    .collect(),
            ))
        };
    }

    match dt {
        CasacoreDataType::TpBool => collect_scalar!(Bool, Bool, false),
        CasacoreDataType::TpUChar => collect_scalar!(UInt8, UInt8, 0),
        CasacoreDataType::TpShort => collect_scalar!(Int16, Int16, 0),
        CasacoreDataType::TpUShort => collect_scalar!(UInt16, UInt16, 0),
        CasacoreDataType::TpInt => collect_scalar!(Int32, Int32, 0),
        CasacoreDataType::TpUInt => collect_scalar!(UInt32, UInt32, 0),
        CasacoreDataType::TpFloat => collect_scalar!(Float32, Float32, 0.0),
        CasacoreDataType::TpDouble => collect_scalar!(Float64, Float64, 0.0),
        CasacoreDataType::TpInt64 => collect_scalar!(Int64, Int64, 0),
        CasacoreDataType::TpComplex => {
            collect_scalar!(Complex32, Complex32, Complex32::new(0.0, 0.0))
        }
        CasacoreDataType::TpDComplex => {
            collect_scalar!(Complex64, Complex64, Complex64::new(0.0, 0.0))
        }
        CasacoreDataType::TpString => collect_scalar!(String, String, String::new()),
        _ => Err(StorageError::FormatMismatch(format!(
            "unsupported ISM scalar type: {dt:?}"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use casa_core::{ArrayValue, PrimitiveType, RecordField, RecordValue, Value};
    use ndarray::{ArrayD, IxDyn};

    fn scalar_desc(name: &str, dt: CasacoreDataType, pt: PrimitiveType) -> ColumnDescContents {
        ColumnDescContents {
            class_name: format!("ScalarColumnDesc<{name}>"),
            col_name: name.into(),
            comment: String::new(),
            data_manager_type: "IncrementalStMan".into(),
            data_manager_group: "ISM".into(),
            data_type: dt,
            option: 0,
            nrdim: 0,
            shape: vec![],
            max_length: 0,
            scalar_default: Default::default(),
            keywords: RecordValue::default(),
            is_array: false,
            primitive_type: Some(pt),
        }
    }

    fn rewrite_ism_index(path: &Path, used: u32, rows: &[u64], bucket_nrs: &[u32]) {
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
        let offset = ISM_HEADER_SIZE + u64::from(header.nr_buckets) * u64::from(header.bucket_size);
        file.set_len(offset).unwrap();
        file.seek(SeekFrom::Start(offset)).unwrap();
        file.write_all(&buf.into_bytes()).unwrap();
    }

    #[test]
    fn all_read_paths_ignore_trailing_overallocated_casacore_index_slots() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("overalloc.f0");
        let id_desc = scalar_desc("ID", CasacoreDataType::TpInt, PrimitiveType::Int32);
        let vec_desc = ColumnDescContents {
            class_name: "ArrayColumnDesc<double>".into(),
            col_name: "POS".into(),
            comment: String::new(),
            data_manager_type: "IncrementalStMan".into(),
            data_manager_group: "ISM".into(),
            data_type: CasacoreDataType::TpDouble,
            option: 5,
            nrdim: 1,
            shape: vec![2],
            max_length: 0,
            scalar_default: Default::default(),
            keywords: RecordValue::default(),
            is_array: true,
            primitive_type: Some(PrimitiveType::Float64),
        };
        let rows: Vec<RecordValue> = (0..6)
            .map(|r| {
                RecordValue::new(vec![
                    RecordField::new("ID", Value::Scalar(ScalarValue::Int32(r * 10))),
                    RecordField::new(
                        "POS",
                        Value::Array(ArrayValue::Float64(
                            ArrayD::from_shape_vec(IxDyn(&[2]), vec![r as f64, (r + 1) as f64])
                                .unwrap(),
                        )),
                    ),
                ])
            })
            .collect();
        let dm_blob = write_ism_with_layout(
            &path,
            &[id_desc.clone(), vec_desc.clone()],
            &rows,
            false,
            Some(96),
            1,
        )
        .unwrap();

        // Pad ISMIndex with 10 trailing zero slots, matching casacore Block growth.
        let mut f = DataFile::open(&path).unwrap();
        let hdr = parse_ism_header(&mut f).unwrap();
        let idx = parse_ism_index(&mut f, &hdr).unwrap();
        assert!(idx.used >= 2);
        let mut padded_rows = idx.rows[..=idx.used].to_vec();
        padded_rows.extend([0u64; 10]);
        let mut padded_buckets = idx.bucket_nrs[..idx.used].to_vec();
        padded_buckets.extend([0u32; 10]);
        rewrite_ism_index(&path, idx.used as u32, &padded_rows, &padded_buckets);

        // 1) read_ism_file_columns
        let full =
            read_ism_file_columns(&path, &dm_blob, &[(0, &id_desc), (1, &vec_desc)], 2, 6).unwrap();
        assert!(matches!(
            &full[0].1,
            IsmColumnResult::Flat(ColumnRawData::Int32(v)) if v == &[0, 10, 20, 30, 40, 50]
        ));
        // 2) read_ism_scalar_column
        let col = read_ism_scalar_column(&path, &dm_blob, &[&id_desc, &vec_desc], 0, 6)
            .unwrap()
            .unwrap();
        assert_eq!(col.len(), 6);
        assert_eq!(col[5], Some(ScalarValue::Int32(50)));
        // 3) read_ism_scalar_column_rows (contiguous & non-contiguous)
        let sel = read_ism_scalar_column_rows(
            &path,
            &dm_blob,
            None,
            &[&id_desc, &vec_desc],
            0,
            &[5, 0, 3],
            false,
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            sel,
            vec![
                Some(ScalarValue::Int32(50)),
                Some(ScalarValue::Int32(0)),
                Some(ScalarValue::Int32(30)),
            ]
        );
        // 4) read_ism_required_scalar_columns (all, contiguous, point)
        for mode in [
            IsmScalarRows::All(6),
            IsmScalarRows::Selected(&[1, 2, 3]),
            IsmScalarRows::Selected(&[4, 1, 5]),
        ] {
            let mut out = HashMap::new();
            read_ism_required_scalar_columns(
                &path,
                &dm_blob,
                None,
                2,
                &[(0, &id_desc)],
                mode,
                &mut out,
            )
            .unwrap();
            assert!(out.contains_key("ID"));
        }
        // 5) fill_ism_f64_array_rows
        let mut f64_out = Vec::new();
        let axis0 = fill_ism_f64_array_rows(
            &path,
            &dm_blob,
            None,
            &[&id_desc, &vec_desc],
            1,
            &[5, 2],
            &mut f64_out,
        )
        .unwrap();
        assert_eq!(axis0, 2);
        assert_eq!(f64_out, vec![5.0, 6.0, 2.0, 3.0]);
    }

    #[test]
    fn corrupt_bucket_offsets_and_empty_index_return_error_instead_of_panicking() {
        // Out-of-bounds offset in fill_ism_required_scalar_range must error, not panic.
        let bad_col_index = IsmBucketColIndex {
            n_values: 1,
            row_nrs: vec![0],
            offsets: vec![100],
        };
        let mut out = RequiredScalarColumnData::Int32(vec![0; 3]);
        assert!(matches!(
            fill_ism_required_scalar_range(&mut out, &[0u8; 4], &bad_col_index, 0, 0, 3, false),
            Err(StorageError::FormatMismatch(_))
        ));

        // Missing offsets / empty col_index must error cleanly.
        let empty_col_index = IsmBucketColIndex {
            n_values: 0,
            row_nrs: vec![],
            offsets: vec![],
        };
        assert!(matches!(
            fill_ism_required_scalar_range(&mut out, &[0u8; 4], &empty_col_index, 0, 0, 3, false),
            Err(StorageError::FormatMismatch(_))
        ));

        // Array column rejected by read_ism_required_scalar_columns without mutating outputs.
        let arr_desc = ColumnDescContents {
            is_array: true,
            ..scalar_desc("ARR", CasacoreDataType::TpInt, PrimitiveType::Int32)
        };
        let mut outputs = HashMap::new();
        assert!(matches!(
            read_ism_required_scalar_columns(
                Path::new("unused"),
                &[],
                None,
                1,
                &[(0, &arr_desc)],
                IsmScalarRows::Selected(&[0]),
                &mut outputs,
            ),
            Err(StorageError::FormatMismatch(_))
        ));
        assert!(outputs.is_empty());

        // Empty selected_rows on array column returns Ok(None), not Ok(Some([])).
        assert_eq!(
            read_ism_scalar_column_rows(
                Path::new("unused"),
                &[],
                None,
                &[&arr_desc],
                0,
                &[],
                false
            )
            .unwrap(),
            None
        );
    }

    #[test]
    fn full_read_allows_absent_indirect_array_file_when_all_offsets_are_zero() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("lazy_ind.f0");
        let ind_desc = ColumnDescContents {
            class_name: "ArrayColumnDesc<float>".into(),
            col_name: "DATA".into(),
            comment: String::new(),
            data_manager_type: "IncrementalStMan".into(),
            data_manager_group: "ISM".into(),
            data_type: CasacoreDataType::TpFloat,
            option: 0, // indirect variable-shape
            nrdim: -1,
            shape: vec![],
            max_length: 0,
            scalar_default: Default::default(),
            keywords: RecordValue::default(),
            is_array: true,
            primitive_type: Some(PrimitiveType::Float32),
        };
        let rows = vec![RecordValue::new(vec![]), RecordValue::new(vec![])];
        let dm_blob = write_ism_file(&path, std::slice::from_ref(&ind_desc), &rows, false).unwrap();
        // Simulate casacore lazy .fNi creation by removing the unused .f0i file.
        let _ = std::fs::remove_file(indirect_array_path(&path));
        let cols = read_ism_file_columns(&path, &dm_blob, &[(0, &ind_desc)], 1, 2).unwrap();
        assert!(matches!(
            &cols[0].1,
            IsmColumnResult::Indirect(v) if v == &[None, None]
        ));
    }
}
