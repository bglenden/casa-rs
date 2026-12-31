// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

pub(super) type TimedRead<T> = Option<(T, Duration)>;
pub(super) type DataReadResult = (
    VisibilityComplexSamples,
    usize,
    VisibilityBufferColumnReport,
    u64,
);
pub(super) type BoolChannelReadResult = (Vec<bool>, usize, VisibilityBufferColumnReport, u64);
pub(super) type FloatReadResult = (
    VisibilityFloatSamples,
    usize,
    VisibilityBufferColumnReport,
    u64,
);
pub(super) type UvwReadResult = (Vec<f64>, VisibilityBufferColumnReport);

#[derive(Clone, Copy)]
pub(super) struct ChannelReadSpec<'a> {
    pub(super) column_name: &'a str,
    pub(super) row_indices: &'a [usize],
    pub(super) channel_start: usize,
    pub(super) channel_count: usize,
    pub(super) full_channel_hint: Option<usize>,
}

pub(super) struct ParallelVisibilityReads {
    pub(super) data: TimedRead<DataReadResult>,
    pub(super) flags: TimedRead<BoolChannelReadResult>,
    pub(super) weights: TimedRead<FloatReadResult>,
    pub(super) weight_spectrum: TimedRead<Option<FloatReadResult>>,
    pub(super) uvw: TimedRead<UvwReadResult>,
    pub(super) scalars: TimedRead<ScalarColumnReadResult>,
}

pub(super) struct ScalarColumnExistingBuffers {
    pub(super) antenna1: Option<Vec<i32>>,
    pub(super) antenna2: Option<Vec<i32>>,
    pub(super) data_desc_ids: Option<Vec<i32>>,
    pub(super) field_ids: Option<Vec<i32>>,
    pub(super) flag_row: Option<Vec<bool>>,
    pub(super) time: Option<Vec<f64>>,
    pub(super) interval: Option<Vec<f64>>,
    pub(super) exposure: Option<Vec<f64>>,
    pub(super) array_ids: Option<Vec<i32>>,
    pub(super) observation_ids: Option<Vec<i32>>,
    pub(super) scan_numbers: Option<Vec<i32>>,
    pub(super) state_ids: Option<Vec<i32>>,
}

impl ScalarColumnExistingBuffers {
    pub(super) fn take_for_request(
        request: &VisibilityBufferRequest,
        buffer: &mut VisibilityBuffer,
    ) -> Self {
        Self {
            antenna1: request
                .include_antenna_ids
                .then(|| buffer.antenna1.take())
                .flatten(),
            antenna2: request
                .include_antenna_ids
                .then(|| buffer.antenna2.take())
                .flatten(),
            data_desc_ids: request
                .include_data_desc_ids
                .then(|| buffer.data_desc_ids.take())
                .flatten(),
            field_ids: request
                .include_field_ids
                .then(|| buffer.field_ids.take())
                .flatten(),
            flag_row: request
                .include_flag_row
                .then(|| buffer.flag_row.take())
                .flatten(),
            time: request.include_time.then(|| buffer.time.take()).flatten(),
            interval: request
                .include_interval
                .then(|| buffer.interval.take())
                .flatten(),
            exposure: request
                .include_exposure
                .then(|| buffer.exposure.take())
                .flatten(),
            array_ids: request
                .include_array_ids
                .then(|| buffer.array_ids.take())
                .flatten(),
            observation_ids: request
                .include_observation_ids
                .then(|| buffer.observation_ids.take())
                .flatten(),
            scan_numbers: request
                .include_scan_numbers
                .then(|| buffer.scan_numbers.take())
                .flatten(),
            state_ids: request
                .include_state_ids
                .then(|| buffer.state_ids.take())
                .flatten(),
        }
    }
}

pub(super) struct ScalarColumnReadResult {
    pub(super) antenna1: Option<Vec<i32>>,
    pub(super) antenna2: Option<Vec<i32>>,
    pub(super) data_desc_ids: Option<Vec<i32>>,
    pub(super) field_ids: Option<Vec<i32>>,
    pub(super) flag_row: Option<Vec<bool>>,
    pub(super) time: Option<Vec<f64>>,
    pub(super) interval: Option<Vec<f64>>,
    pub(super) exposure: Option<Vec<f64>>,
    pub(super) array_ids: Option<Vec<i32>>,
    pub(super) observation_ids: Option<Vec<i32>>,
    pub(super) scan_numbers: Option<Vec<i32>>,
    pub(super) state_ids: Option<Vec<i32>>,
    pub(super) reports: Vec<VisibilityBufferColumnReport>,
}

pub(super) fn join_visibility_buffer_worker<T>(
    handle: Option<thread::ScopedJoinHandle<'_, MsResult<(T, Duration)>>>,
) -> MsResult<Option<(T, Duration)>> {
    handle
        .map(|handle| {
            handle
                .join()
                .map_err(|_| invalid_input("visibility buffer read worker panicked".to_string()))?
        })
        .transpose()
}

pub(super) fn is_typed_fast_path_unsupported(error: &casa_tables::TableError) -> bool {
    let casa_tables::TableError::Storage(message) = error else {
        return false;
    };
    message.contains("require a lazy disk-backed table")
        || message.contains("do not support pending array-cell overrides")
        || message.contains("do not support virtual columns")
        || message.contains("require a plain table")
        || message.contains("only as a whole column")
        || message.contains("require an f64 destination")
}

pub(super) fn read_scalar_columns(
    ms: &MeasurementSet,
    request: &VisibilityBufferRequest,
    mut existing: ScalarColumnExistingBuffers,
) -> MsResult<ScalarColumnReadResult> {
    let mut result = ScalarColumnReadResult {
        antenna1: None,
        antenna2: None,
        data_desc_ids: None,
        field_ids: None,
        flag_row: None,
        time: None,
        interval: None,
        exposure: None,
        array_ids: None,
        observation_ids: None,
        scan_numbers: None,
        state_ids: None,
        reports: Vec::new(),
    };
    let mut column_names = Vec::with_capacity(12);
    if request.include_antenna_ids {
        column_names.extend(["ANTENNA1", "ANTENNA2"]);
    }
    if request.include_data_desc_ids {
        column_names.push("DATA_DESC_ID");
    }
    if request.include_field_ids {
        column_names.push("FIELD_ID");
    }
    if request.include_flag_row {
        column_names.push("FLAG_ROW");
    }
    if request.include_time {
        column_names.push("TIME");
    }
    if request.include_interval {
        column_names.push("INTERVAL");
    }
    if request.include_exposure {
        column_names.push("EXPOSURE");
    }
    if request.include_array_ids {
        column_names.push("ARRAY_ID");
    }
    if request.include_observation_ids {
        column_names.push("OBSERVATION_ID");
    }
    if request.include_scan_numbers {
        column_names.push("SCAN_NUMBER");
    }
    if request.include_state_ids {
        column_names.push("STATE_ID");
    }
    let mut columns = ms
        .main_table()
        .required_scalar_columns_owned_for_rows(&column_names, &request.row_indices)?;
    let row_count = request.row_indices.len();

    if request.include_antenna_ids {
        let (antenna1, report) = take_i32_scalar_column(
            ms,
            "ANTENNA1",
            &mut columns,
            row_count,
            existing.antenna1.take(),
        )?;
        let (antenna2, report2) = take_i32_scalar_column(
            ms,
            "ANTENNA2",
            &mut columns,
            row_count,
            existing.antenna2.take(),
        )?;
        result.antenna1 = Some(antenna1);
        result.antenna2 = Some(antenna2);
        result.reports.push(report);
        result.reports.push(report2);
    }
    if request.include_data_desc_ids {
        let (data_desc_ids, report) = take_i32_scalar_column(
            ms,
            "DATA_DESC_ID",
            &mut columns,
            row_count,
            existing.data_desc_ids.take(),
        )?;
        result.data_desc_ids = Some(data_desc_ids);
        result.reports.push(report);
    }
    if request.include_field_ids {
        let (field_ids, report) = take_i32_scalar_column(
            ms,
            "FIELD_ID",
            &mut columns,
            row_count,
            existing.field_ids.take(),
        )?;
        result.field_ids = Some(field_ids);
        result.reports.push(report);
    }
    if request.include_flag_row {
        let (flag_row, report) = take_bool_scalar_column(
            ms,
            "FLAG_ROW",
            &mut columns,
            row_count,
            existing.flag_row.take(),
        )?;
        result.flag_row = Some(flag_row);
        result.reports.push(report);
    }
    if request.include_time {
        let (time, report) =
            take_f64_scalar_column(ms, "TIME", &mut columns, row_count, existing.time.take())?;
        result.time = Some(time);
        result.reports.push(report);
    }
    if request.include_interval {
        let (interval, report) = take_f64_scalar_column(
            ms,
            "INTERVAL",
            &mut columns,
            row_count,
            existing.interval.take(),
        )?;
        result.interval = Some(interval);
        result.reports.push(report);
    }
    if request.include_exposure {
        let (exposure, report) = take_f64_scalar_column(
            ms,
            "EXPOSURE",
            &mut columns,
            row_count,
            existing.exposure.take(),
        )?;
        result.exposure = Some(exposure);
        result.reports.push(report);
    }
    if request.include_array_ids {
        let (array_ids, report) = take_i32_scalar_column(
            ms,
            "ARRAY_ID",
            &mut columns,
            row_count,
            existing.array_ids.take(),
        )?;
        result.array_ids = Some(array_ids);
        result.reports.push(report);
    }
    if request.include_observation_ids {
        let (observation_ids, report) = take_i32_scalar_column(
            ms,
            "OBSERVATION_ID",
            &mut columns,
            row_count,
            existing.observation_ids.take(),
        )?;
        result.observation_ids = Some(observation_ids);
        result.reports.push(report);
    }
    if request.include_scan_numbers {
        let (scan_numbers, report) = take_i32_scalar_column(
            ms,
            "SCAN_NUMBER",
            &mut columns,
            row_count,
            existing.scan_numbers.take(),
        )?;
        result.scan_numbers = Some(scan_numbers);
        result.reports.push(report);
    }
    if request.include_state_ids {
        let (state_ids, report) = take_i32_scalar_column(
            ms,
            "STATE_ID",
            &mut columns,
            row_count,
            existing.state_ids.take(),
        )?;
        result.state_ids = Some(state_ids);
        result.reports.push(report);
    }
    Ok(result)
}

pub(super) fn validate_request_channel_bounds(request: &VisibilityBufferRequest) -> MsResult<()> {
    if request.channel_count == 0 {
        return Err(invalid_input(
            "channel_count must be greater than zero".to_string(),
        ));
    }
    let requested_end = request
        .channel_start
        .checked_add(request.channel_count)
        .ok_or_else(|| invalid_input("visibility buffer channel range overflow".to_string()))?;
    if let Some(source_partition) = &request.source_partition
        && requested_end > source_partition.shape.channel_count
    {
        return Err(invalid_input(format!(
            "requested channel range {}..{} exceeds source partition channel count {}",
            request.channel_start, requested_end, source_partition.shape.channel_count
        )));
    }
    Ok(())
}

pub(super) fn validate_source_partition_corr_count(
    request: &VisibilityBufferRequest,
    corr_count: usize,
) -> MsResult<()> {
    let Some(source_partition) = &request.source_partition else {
        return Ok(());
    };
    if corr_count != 0 && corr_count != source_partition.shape.corr_count {
        return Err(invalid_input(format!(
            "visibility buffer correlation count {corr_count} does not match source partition correlation count {}",
            source_partition.shape.corr_count
        )));
    }
    Ok(())
}

pub(super) fn ensure_typed_channel_block_shape(
    column_name: &str,
    actual_rows: usize,
    axis0_count: usize,
    actual_channels: usize,
    expected_rows: usize,
    expected_channels: usize,
) -> MsResult<usize> {
    if actual_rows != expected_rows {
        return Err(invalid_input(format!(
            "{column_name} typed selected-row block has {actual_rows} rows, expected {expected_rows}"
        )));
    }
    if actual_channels != expected_channels {
        return Err(invalid_input(format!(
            "{column_name} typed selected-row block has {actual_channels} channels, expected {expected_channels}"
        )));
    }
    if axis0_count == 0 {
        return Err(invalid_input(format!(
            "{column_name} typed selected-row block has empty axis 0"
        )));
    }
    Ok(axis0_count)
}

pub(super) fn channel_block_report(
    ms: &MeasurementSet,
    spec: ChannelReadSpec<'_>,
    primitive: PrimitiveType,
    corr_count: usize,
    full_channel_count: Option<usize>,
) -> MsResult<VisibilityBufferColumnReport> {
    column_report(ColumnReportInput {
        table: ms.main_table(),
        column_name: spec.column_name,
        primitive,
        channelized: true,
        channel_start: spec.channel_start,
        requested_channels: spec.channel_count,
        full_channel_count: full_channel_count.or(spec.full_channel_hint),
        elements_per_channel_or_row: corr_count,
        row_count: spec.row_indices.len(),
    })
}

fn pack_2d_channel_cells_fallback<T: Copy>(
    spec: ChannelReadSpec<'_>,
    cells: &[Option<ArrayValue>],
    optional_undefined: bool,
    expected_type: &str,
    extract: fn(&ArrayValue) -> Option<&ndarray::ArrayD<T>>,
    out: &mut Vec<T>,
) -> MsResult<Option<(usize, usize, u64)>> {
    let channel_end = spec
        .channel_start
        .checked_add(spec.channel_count)
        .ok_or_else(|| invalid_input("visibility buffer channel range overflow".to_string()))?;
    if cells.len() != spec.row_indices.len() {
        return Err(invalid_input(format!(
            "{} fallback read returned {} rows, expected {}",
            spec.column_name,
            cells.len(),
            spec.row_indices.len()
        )));
    }
    let mut typed_cells = Vec::with_capacity(cells.len());
    let mut corr_count = None::<usize>;
    let mut max_full_channels = 0usize;
    for (row_slot, cell) in cells.iter().enumerate() {
        let Some(cell) = cell else {
            if optional_undefined {
                return Ok(None);
            }
            return Err(invalid_input(format!(
                "required visibility column {} is undefined for the selected rows",
                spec.column_name
            )));
        };
        let typed = extract(cell).ok_or_else(|| {
            column_type_error(spec.column_name, expected_type, cell.primitive_type())
        })?;
        let shape = typed.shape();
        if shape.len() != 2 {
            return Err(invalid_input(format!(
                "{} row {row_slot} must be rank-2, found rank {}",
                spec.column_name,
                shape.len()
            )));
        }
        if shape[0] == 0 {
            return Err(invalid_input(format!(
                "{} row {row_slot} has empty axis 0",
                spec.column_name
            )));
        }
        if *corr_count.get_or_insert(shape[0]) != shape[0] {
            return Err(invalid_input(format!(
                "{} row {row_slot} correlation count {} does not match expected {}",
                spec.column_name,
                shape[0],
                corr_count.unwrap_or(0)
            )));
        }
        if channel_end > shape[1] {
            return Err(invalid_input(format!(
                "{} row {row_slot} channel range {}..{channel_end} exceeds stored channel count {}",
                spec.column_name, spec.channel_start, shape[1]
            )));
        }
        max_full_channels = max_full_channels.max(shape[1]);
        typed_cells.push(typed);
    }
    let corr_count = corr_count.ok_or_else(|| {
        invalid_input(format!("{} has no defined selected rows", spec.column_name))
    })?;
    let sample_count = spec
        .channel_count
        .checked_mul(cells.len())
        .and_then(|count| count.checked_mul(corr_count))
        .ok_or_else(|| invalid_input(format!("{} sample count overflow", spec.column_name)))?;
    out.clear();
    out.reserve(sample_count);
    for channel in spec.channel_start..channel_end {
        for cell in &typed_cells {
            for corr in 0..corr_count {
                out.push(cell[[corr, channel]]);
            }
        }
    }
    let copied_bytes = (sample_count as u64).saturating_mul(size_of::<T>() as u64);
    Ok(Some((corr_count, max_full_channels, copied_bytes)))
}

fn fill_2d_channel_vec<T: Copy>(
    ms: &MeasurementSet,
    spec: ChannelReadSpec<'_>,
    optional_undefined: bool,
    expected_type: &str,
    extract: fn(&ArrayValue) -> Option<&ndarray::ArrayD<T>>,
    dest: fn(&mut Vec<T>) -> SelectedArray2DCellsMut<'_>,
    values: &mut Vec<T>,
) -> MsResult<Option<(usize, Option<usize>, u64)>> {
    let accessor = ms.main_table().column_accessor(spec.column_name)?;
    match accessor.fill_array_cells_2d_channel_range_typed_uncached(
        spec.row_indices,
        spec.channel_start,
        spec.channel_count,
        dest(values),
    ) {
        Ok(Some(shape)) => {
            let corr_count = ensure_typed_channel_block_shape(
                spec.column_name,
                shape.row_count,
                shape.axis0_count,
                shape.channel_count,
                spec.row_indices.len(),
                spec.channel_count,
            )?;
            let expected_len = spec
                .channel_count
                .checked_mul(spec.row_indices.len())
                .and_then(|count| count.checked_mul(corr_count))
                .ok_or_else(|| {
                    invalid_input(format!("{} sample count overflow", spec.column_name))
                })?;
            if values.len() != expected_len {
                return Err(invalid_input(format!(
                    "{} typed selected-row block has {} samples, expected {expected_len}",
                    spec.column_name,
                    values.len()
                )));
            }
            Ok(Some((corr_count, None, 0)))
        }
        Ok(None) => {
            if optional_undefined {
                Ok(None)
            } else {
                Err(invalid_input(format!(
                    "required visibility column {} is undefined for the selected rows",
                    spec.column_name
                )))
            }
        }
        Err(error) if is_typed_fast_path_unsupported(&error) => {
            let cells = accessor.array_cells_owned_uncached(spec.row_indices)?;
            let Some((corr_count, observed_channels, copied_bytes)) =
                pack_2d_channel_cells_fallback(
                    spec,
                    &cells,
                    optional_undefined,
                    expected_type,
                    extract,
                    values,
                )?
            else {
                return Ok(None);
            };
            Ok(Some((corr_count, Some(observed_channels), copied_bytes)))
        }
        Err(error) => Err(error.into()),
    }
}

pub(super) fn read_complex_channel_column(
    ms: &MeasurementSet,
    spec: ChannelReadSpec<'_>,
    existing: Option<VisibilityComplexSamples>,
) -> MsResult<DataReadResult> {
    let primitive = main_column_primitive_type(ms.main_table(), spec.column_name)?;
    let (samples, corr_count, observed_channels, copied_bytes) = match primitive {
        PrimitiveType::Complex32 => {
            let mut values = match existing {
                Some(VisibilityComplexSamples::Complex32(values)) => values,
                _ => Vec::new(),
            };
            let (corr_count, observed_channels, copied_bytes) = fill_2d_channel_vec(
                ms,
                spec,
                false,
                "Complex32 array",
                |value| match value {
                    ArrayValue::Complex32(array) => Some(array),
                    _ => None,
                },
                |values| SelectedArray2DCellsMut::Complex32(values),
                &mut values,
            )?
            .expect("required complex column never returns Ok(None)");
            (
                VisibilityComplexSamples::Complex32(values),
                corr_count,
                observed_channels,
                copied_bytes,
            )
        }
        PrimitiveType::Complex64 => {
            let mut values = match existing {
                Some(VisibilityComplexSamples::Complex64(values)) => values,
                _ => Vec::new(),
            };
            let (corr_count, observed_channels, copied_bytes) = fill_2d_channel_vec(
                ms,
                spec,
                false,
                "Complex64 array",
                |value| match value {
                    ArrayValue::Complex64(array) => Some(array),
                    _ => None,
                },
                |values| SelectedArray2DCellsMut::Complex64(values),
                &mut values,
            )?
            .expect("required complex column never returns Ok(None)");
            (
                VisibilityComplexSamples::Complex64(values),
                corr_count,
                observed_channels,
                copied_bytes,
            )
        }
        other => {
            return Err(column_type_error(
                spec.column_name,
                "Complex32 or Complex64 array",
                other,
            ));
        }
    };
    let report = channel_block_report(ms, spec, primitive, corr_count, observed_channels)?;
    Ok((samples, corr_count, report, copied_bytes))
}

pub(super) fn read_bool_channel_column(
    ms: &MeasurementSet,
    spec: ChannelReadSpec<'_>,
    existing: Option<Vec<bool>>,
) -> MsResult<BoolChannelReadResult> {
    let primitive = main_column_primitive_type(ms.main_table(), spec.column_name)?;
    if primitive != PrimitiveType::Bool {
        return Err(column_type_error(spec.column_name, "Bool array", primitive));
    }
    let mut out = existing.unwrap_or_default();
    let (corr_count, observed_channels, copied_bytes) = fill_2d_channel_vec(
        ms,
        spec,
        false,
        "Bool array",
        |value| match value {
            ArrayValue::Bool(array) => Some(array),
            _ => None,
        },
        |values| SelectedArray2DCellsMut::Bool(values),
        &mut out,
    )?
    .expect("required bool column never returns Ok(None)");
    let report = channel_block_report(ms, spec, primitive, corr_count, observed_channels)?;
    Ok((out, corr_count, report, copied_bytes))
}

pub(super) fn read_float_channel_column(
    ms: &MeasurementSet,
    spec: ChannelReadSpec<'_>,
    existing: Option<VisibilityFloatSamples>,
) -> MsResult<Option<FloatReadResult>> {
    let primitive = main_column_primitive_type(ms.main_table(), spec.column_name)?;
    let (samples, corr_count, observed_channels, copied_bytes) = match primitive {
        PrimitiveType::Float32 => {
            let mut values = match existing {
                Some(VisibilityFloatSamples::Float32(values)) => values,
                _ => Vec::new(),
            };
            let Some((corr_count, observed_channels, copied_bytes)) = fill_2d_channel_vec(
                ms,
                spec,
                true,
                "Float32 array",
                |value| match value {
                    ArrayValue::Float32(array) => Some(array),
                    _ => None,
                },
                |values| SelectedArray2DCellsMut::Float32(values),
                &mut values,
            )?
            else {
                return Ok(None);
            };
            (
                VisibilityFloatSamples::Float32(values),
                corr_count,
                observed_channels,
                copied_bytes,
            )
        }
        PrimitiveType::Float64 => {
            let mut values = match existing {
                Some(VisibilityFloatSamples::Float64(values)) => values,
                _ => Vec::new(),
            };
            let Some((corr_count, observed_channels, copied_bytes)) = fill_2d_channel_vec(
                ms,
                spec,
                true,
                "Float64 array",
                |value| match value {
                    ArrayValue::Float64(array) => Some(array),
                    _ => None,
                },
                |values| SelectedArray2DCellsMut::Float64(values),
                &mut values,
            )?
            else {
                return Ok(None);
            };
            (
                VisibilityFloatSamples::Float64(values),
                corr_count,
                observed_channels,
                copied_bytes,
            )
        }
        other => {
            return Err(column_type_error(
                spec.column_name,
                "Float32 or Float64 array",
                other,
            ));
        }
    };
    let report = channel_block_report(ms, spec, primitive, corr_count, observed_channels)?;
    Ok(Some((samples, corr_count, report, copied_bytes)))
}

fn ensure_typed_1d_block_shape(
    column_name: &str,
    actual_rows: usize,
    axis0_count: usize,
    actual_len: usize,
    expected_rows: usize,
) -> MsResult<usize> {
    if actual_rows != expected_rows {
        return Err(invalid_input(format!(
            "{column_name} typed selected 1-D block has {actual_rows} rows, expected {expected_rows}"
        )));
    }
    if axis0_count == 0 {
        return Err(invalid_input(format!(
            "{column_name} typed selected 1-D block has empty axis 0"
        )));
    }
    let expected_len = expected_rows
        .checked_mul(axis0_count)
        .ok_or_else(|| invalid_input(format!("{column_name} sample count overflow")))?;
    if actual_len != expected_len {
        return Err(invalid_input(format!(
            "{column_name} typed selected 1-D block has {actual_len} samples, expected {expected_len}"
        )));
    }
    Ok(axis0_count)
}

fn pack_1d_float_rows<T: Copy>(
    column_name: &str,
    values: Vec<Option<ArrayValue>>,
    corr_count: usize,
    zero: T,
    expected_type: &str,
    extract: fn(ArrayValue) -> Result<ndarray::ArrayD<T>, PrimitiveType>,
    existing: Option<Vec<T>>,
) -> MsResult<Vec<T>> {
    let sample_count = values
        .len()
        .checked_mul(corr_count)
        .ok_or_else(|| invalid_input(format!("{column_name} sample count overflow")))?;
    let mut out = existing.unwrap_or_else(|| Vec::with_capacity(sample_count));
    out.clear();
    out.resize(sample_count, zero);
    for (row_slot, value) in values.into_iter().enumerate() {
        let row = require_array(value, column_name, row_slot)?;
        let array =
            extract(row).map_err(|found| column_type_error(column_name, expected_type, found))?;
        let array = array.into_dimensionality::<Ix1>().map_err(|error| {
            invalid_input(format!("{column_name} row {row_slot} rank: {error}"))
        })?;
        ensure_row_shape(column_name, row_slot, array.shape(), corr_count)?;
        let base = row_slot * corr_count;
        for corr in 0..corr_count {
            out[base + corr] = array[corr];
        }
    }
    Ok(out)
}

pub(super) fn read_float_row_column(
    ms: &MeasurementSet,
    column_name: &str,
    row_indices: &[usize],
    existing: Option<VisibilityFloatSamples>,
) -> MsResult<FloatReadResult> {
    let accessor = ms.main_table().column_accessor(column_name)?;
    match accessor.array_cells_1d_typed_uncached(row_indices) {
        Ok(cells) => {
            let primitive = cells.primitive_type();
            let corr_count = cells.axis0_count();
            let actual_rows = cells.row_count();
            let (samples, copied_bytes) = match cells {
                SelectedArray1DCells::Float32(values) => {
                    let replacement = values.into_values();
                    ensure_typed_1d_block_shape(
                        column_name,
                        actual_rows,
                        corr_count,
                        replacement.len(),
                        row_indices.len(),
                    )?;
                    let existing = match existing {
                        Some(VisibilityFloatSamples::Float32(values)) => Some(values),
                        _ => None,
                    };
                    let (values, copied_bytes) = reuse_or_replace_float_vec(existing, replacement);
                    (VisibilityFloatSamples::Float32(values), copied_bytes)
                }
                SelectedArray1DCells::Float64(values) => {
                    let replacement = values.into_values();
                    ensure_typed_1d_block_shape(
                        column_name,
                        actual_rows,
                        corr_count,
                        replacement.len(),
                        row_indices.len(),
                    )?;
                    let existing = match existing {
                        Some(VisibilityFloatSamples::Float64(values)) => Some(values),
                        _ => None,
                    };
                    let (values, copied_bytes) = reuse_or_replace_float_vec(existing, replacement);
                    (VisibilityFloatSamples::Float64(values), copied_bytes)
                }
                other => {
                    return Err(column_type_error(
                        column_name,
                        "Float32 or Float64 array",
                        other.primitive_type(),
                    ));
                }
            };
            let report = column_report(ColumnReportInput {
                table: ms.main_table(),
                column_name,
                primitive,
                channelized: false,
                channel_start: 0,
                requested_channels: 1,
                full_channel_count: None,
                elements_per_channel_or_row: corr_count,
                row_count: row_indices.len(),
            })?;
            return Ok((samples, corr_count, report, copied_bytes));
        }
        Err(error) if is_typed_fast_path_unsupported(&error) => {}
        Err(error) => return Err(error.into()),
    }

    let values = accessor.array_cells_owned_uncached(row_indices)?;
    let primitive = main_column_primitive_type(ms.main_table(), column_name)?;
    let corr_count = first_1d_count(&values, column_name)?;
    let sample_count = row_indices
        .len()
        .checked_mul(corr_count)
        .ok_or_else(|| invalid_input(format!("{column_name} sample count overflow")))?;
    let samples = match primitive {
        PrimitiveType::Float32 => {
            let existing = match existing {
                Some(VisibilityFloatSamples::Float32(values)) => Some(values),
                _ => None,
            };
            let out = pack_1d_float_rows(
                column_name,
                values,
                corr_count,
                0.0f32,
                "Float32 array",
                |row| match row {
                    ArrayValue::Float32(array) => Ok(array),
                    other => Err(other.primitive_type()),
                },
                existing,
            )?;
            VisibilityFloatSamples::Float32(out)
        }
        PrimitiveType::Float64 => {
            let existing = match existing {
                Some(VisibilityFloatSamples::Float64(values)) => Some(values),
                _ => None,
            };
            let out = pack_1d_float_rows(
                column_name,
                values,
                corr_count,
                0.0f64,
                "Float64 array",
                |row| match row {
                    ArrayValue::Float64(array) => Ok(array),
                    other => Err(other.primitive_type()),
                },
                existing,
            )?;
            VisibilityFloatSamples::Float64(out)
        }
        other => {
            return Err(column_type_error(
                column_name,
                "Float32 or Float64 array",
                other,
            ));
        }
    };
    let report = column_report(ColumnReportInput {
        table: ms.main_table(),
        column_name,
        primitive,
        channelized: false,
        channel_start: 0,
        requested_channels: 1,
        full_channel_count: None,
        elements_per_channel_or_row: corr_count,
        row_count: row_indices.len(),
    })?;
    let copied_bytes =
        (sample_count as u64).saturating_mul(primitive.fixed_width_bytes().unwrap_or(0) as u64);
    Ok((samples, corr_count, report, copied_bytes))
}

pub(super) fn reuse_or_replace_float_vec<T: Copy>(
    existing: Option<Vec<T>>,
    replacement: Vec<T>,
) -> (Vec<T>, u64) {
    let Some(mut values) = existing.filter(|values| values.capacity() >= replacement.len()) else {
        return (replacement, 0);
    };
    let copied_bytes = (replacement.len() as u64).saturating_mul(size_of::<T>() as u64);
    values.clear();
    values.extend_from_slice(&replacement);
    (values, copied_bytes)
}

pub(super) fn read_uvw_column(
    ms: &MeasurementSet,
    row_indices: &[usize],
    existing: Option<Vec<f64>>,
) -> MsResult<UvwReadResult> {
    let accessor = ms.main_table().column_accessor("UVW")?;
    match accessor.array_cells_1d_typed_uncached(row_indices) {
        Ok(cells) => {
            let primitive = cells.primitive_type();
            if primitive != PrimitiveType::Float64 {
                return Err(column_type_error("UVW", "Float64 array", primitive));
            }
            let SelectedArray1DCells::Float64(values) = cells else {
                return Err(column_type_error("UVW", "Float64 array", primitive));
            };
            if values.axis0_count() != 3 {
                return Err(invalid_input(format!(
                    "UVW typed selected 1-D rows have axis length {}, expected 3",
                    values.axis0_count()
                )));
            }
            let actual_rows = values.row_count();
            let replacement = values.into_values();
            ensure_typed_1d_block_shape(
                "UVW",
                actual_rows,
                3,
                replacement.len(),
                row_indices.len(),
            )?;
            let mut out = existing.unwrap_or_else(|| Vec::with_capacity(replacement.len()));
            out.clear();
            out.extend_from_slice(&replacement);
            let report = column_report(ColumnReportInput {
                table: ms.main_table(),
                column_name: "UVW",
                primitive,
                channelized: false,
                channel_start: 0,
                requested_channels: 1,
                full_channel_count: None,
                elements_per_channel_or_row: 3,
                row_count: row_indices.len(),
            })?;
            return Ok((out, report));
        }
        Err(error) if is_typed_fast_path_unsupported(&error) => {}
        Err(error) => return Err(error.into()),
    }

    let values = accessor.array_cells_owned_uncached(row_indices)?;
    let primitive = main_column_primitive_type(ms.main_table(), "UVW")?;
    if primitive != PrimitiveType::Float64 {
        return Err(column_type_error("UVW", "Float64 array", primitive));
    }
    let out = pack_1d_float_rows(
        "UVW",
        values,
        3,
        0.0f64,
        "Float64 array",
        |row| match row {
            ArrayValue::Float64(array) => Ok(array),
            other => Err(other.primitive_type()),
        },
        existing,
    )?;
    let report = column_report(ColumnReportInput {
        table: ms.main_table(),
        column_name: "UVW",
        primitive,
        channelized: false,
        channel_start: 0,
        requested_channels: 1,
        full_channel_count: None,
        elements_per_channel_or_row: 3,
        row_count: row_indices.len(),
    })?;
    Ok((out, report))
}

fn take_scalar_column<T: Clone>(
    ms: &MeasurementSet,
    column_name: &str,
    expected_primitive: PrimitiveType,
    expected_label: &str,
    values: Option<Vec<T>>,
    row_count: usize,
    existing: Option<Vec<T>>,
) -> MsResult<(Vec<T>, VisibilityBufferColumnReport)> {
    let primitive = main_column_primitive_type(ms.main_table(), column_name)?;
    if primitive != expected_primitive {
        return Err(column_type_error(column_name, expected_label, primitive));
    }
    let Some(values) = values else {
        return Err(invalid_input(format!(
            "required {expected_label} column {column_name} was not loaded"
        )));
    };
    if values.len() != row_count {
        return Err(invalid_input(format!(
            "required {expected_label} column {column_name} returned {} rows, expected {row_count}",
            values.len()
        )));
    }
    let out = reuse_or_replace_vec(existing, values);
    let report = column_report(ColumnReportInput {
        table: ms.main_table(),
        column_name,
        primitive,
        channelized: false,
        channel_start: 0,
        requested_channels: 1,
        full_channel_count: None,
        elements_per_channel_or_row: 1,
        row_count,
    })?;
    Ok((out, report))
}

pub(super) fn take_i32_scalar_column(
    ms: &MeasurementSet,
    column_name: &str,
    columns: &mut HashMap<String, RequiredScalarColumnValues>,
    row_count: usize,
    existing: Option<Vec<i32>>,
) -> MsResult<(Vec<i32>, VisibilityBufferColumnReport)> {
    let values = match columns.remove(column_name) {
        Some(RequiredScalarColumnValues::Int32(values)) => Some(values),
        _ => None,
    };
    take_scalar_column(
        ms,
        column_name,
        PrimitiveType::Int32,
        "Int32 scalar",
        values,
        row_count,
        existing,
    )
}

pub(super) fn take_f64_scalar_column(
    ms: &MeasurementSet,
    column_name: &str,
    columns: &mut HashMap<String, RequiredScalarColumnValues>,
    row_count: usize,
    existing: Option<Vec<f64>>,
) -> MsResult<(Vec<f64>, VisibilityBufferColumnReport)> {
    let values = match columns.remove(column_name) {
        Some(RequiredScalarColumnValues::Float64(values)) => Some(values),
        _ => None,
    };
    take_scalar_column(
        ms,
        column_name,
        PrimitiveType::Float64,
        "Float64 scalar",
        values,
        row_count,
        existing,
    )
}

pub(super) fn take_bool_scalar_column(
    ms: &MeasurementSet,
    column_name: &str,
    columns: &mut HashMap<String, RequiredScalarColumnValues>,
    row_count: usize,
    existing: Option<Vec<bool>>,
) -> MsResult<(Vec<bool>, VisibilityBufferColumnReport)> {
    let values = match columns.remove(column_name) {
        Some(RequiredScalarColumnValues::Bool(values)) => Some(values),
        _ => None,
    };
    take_scalar_column(
        ms,
        column_name,
        PrimitiveType::Bool,
        "Bool scalar",
        values,
        row_count,
        existing,
    )
}

pub(super) fn reuse_or_replace_vec<T: Clone>(
    existing: Option<Vec<T>>,
    replacement: Vec<T>,
) -> Vec<T> {
    let Some(mut existing) = existing.filter(|values| values.capacity() >= replacement.len())
    else {
        return replacement;
    };
    existing.clear();
    existing.extend_from_slice(&replacement);
    existing
}

#[cfg(test)]
mod unit_tests {
    use super::*;

    #[test]
    fn reuse_or_replace_float_vec_moves_without_copy_when_growing() {
        let existing = Vec::<f32>::with_capacity(2);
        let replacement = vec![1.0f32, 2.0, 3.0, 4.0];
        let replacement_ptr = replacement.as_ptr();
        let (out, copied_bytes) = reuse_or_replace_float_vec(Some(existing), replacement);
        assert_eq!(copied_bytes, 0);
        assert_eq!(out.as_ptr(), replacement_ptr);
        assert_eq!(out, vec![1.0, 2.0, 3.0, 4.0]);

        let mut retained = Vec::<f32>::with_capacity(8);
        retained.extend_from_slice(&[9.0, 9.0]);
        let retained_ptr = retained.as_ptr();
        let (out, copied_bytes) = reuse_or_replace_float_vec(Some(retained), vec![5.0, 6.0]);
        assert_eq!(copied_bytes, 8);
        assert_eq!(out.as_ptr(), retained_ptr);
        assert_eq!(out, vec![5.0, 6.0]);
    }

    #[test]
    fn ensure_typed_1d_block_shape_rejects_empty_and_mismatched_counts() {
        assert!(ensure_typed_1d_block_shape("WEIGHT", 2, 0, 0, 2).is_err());
        assert!(ensure_typed_1d_block_shape("WEIGHT", 1, 2, 2, 2).is_err());
        assert!(ensure_typed_1d_block_shape("WEIGHT", 2, 2, 3, 2).is_err());
        assert_eq!(
            ensure_typed_1d_block_shape("WEIGHT", 2, 4, 8, 2).unwrap(),
            4
        );
    }
}
