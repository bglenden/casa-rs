// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

pub(super) struct ColumnReportInput<'a> {
    pub(super) table: &'a Table,
    pub(super) column_name: &'a str,
    pub(super) primitive: PrimitiveType,
    pub(super) channelized: bool,
    pub(super) channel_start: usize,
    pub(super) requested_channels: usize,
    pub(super) full_channel_count: Option<usize>,
    pub(super) elements_per_channel_or_row: usize,
    pub(super) row_count: usize,
}

pub(super) struct ModeledColumnPhysicalRead {
    pub(super) element_bytes: usize,
    pub(super) granularity: VisibilityChannelReadGranularity,
    pub(super) bytes: u64,
}

pub(super) fn column_report(
    input: ColumnReportInput<'_>,
) -> MsResult<VisibilityBufferColumnReport> {
    let physical_read = modeled_column_physical_read(&input)?;
    let ColumnReportInput {
        table,
        column_name,
        primitive,
        channelized,
        channel_start: _,
        requested_channels,
        full_channel_count: _,
        elements_per_channel_or_row,
        row_count,
    } = input;
    let data_manager_types = data_manager_types_for_column(table, column_name);
    let logical_output_bytes = (row_count as u64)
        .saturating_mul(requested_channels as u64)
        .saturating_mul(elements_per_channel_or_row as u64)
        .saturating_mul(physical_read.element_bytes as u64);
    Ok(VisibilityBufferColumnReport {
        column: column_name.to_string(),
        primitive_type: format!("{primitive:?}"),
        channelized,
        channel_read_granularity: physical_read.granularity,
        element_bytes: physical_read.element_bytes,
        logical_output_bytes,
        modeled_physical_read_bytes: physical_read.bytes,
        data_manager_types,
    })
}

pub(super) fn modeled_column_physical_read(
    input: &ColumnReportInput<'_>,
) -> MsResult<ModeledColumnPhysicalRead> {
    let element_bytes = input.primitive.fixed_width_bytes().ok_or_else(|| {
        MsError::InvalidInput(format!(
            "{} has variable-width type {:?}",
            input.column_name, input.primitive
        ))
    })?;
    let granularity = if input.channelized {
        channel_granularity_for_column(input.table, input.column_name)
    } else {
        VisibilityChannelReadGranularity::NotChannelized
    };
    let physical_channels = match granularity {
        VisibilityChannelReadGranularity::RequestedRange => modeled_tile_aligned_channel_count(
            input.table,
            input.column_name,
            input.channel_start,
            input.requested_channels,
        )
        .unwrap_or(input.requested_channels),
        VisibilityChannelReadGranularity::FullCell if input.channelized => {
            modeled_full_cell_channel_count(
                input.table,
                input.column_name,
                input.full_channel_count,
            )
            .map_or(input.requested_channels, |full| {
                full.max(input.requested_channels)
            })
        }
        VisibilityChannelReadGranularity::FullCell
        | VisibilityChannelReadGranularity::NotChannelized => input.requested_channels,
    };
    let bytes = (input.row_count as u64)
        .saturating_mul(physical_channels as u64)
        .saturating_mul(input.elements_per_channel_or_row as u64)
        .saturating_mul(element_bytes as u64);
    Ok(ModeledColumnPhysicalRead {
        element_bytes,
        granularity,
        bytes,
    })
}

pub(super) fn main_column_primitive_type(
    table: &Table,
    column_name: &str,
) -> MsResult<PrimitiveType> {
    let schema = table
        .schema()
        .ok_or_else(|| MsError::InvalidInput("main table has no schema".to_string()))?;
    schema
        .column(column_name)
        .ok_or_else(|| MsError::MissingColumn {
            column: column_name.to_string(),
            table: "MAIN".to_string(),
        })?
        .data_type()
        .ok_or_else(|| {
            MsError::InvalidInput(format!(
                "main table {column_name} column has no primitive data type"
            ))
        })
}

pub(super) fn main_table_has_column(table: &Table, column_name: &str) -> bool {
    table
        .schema()
        .is_some_and(|schema| schema.contains_column(column_name))
}

pub(super) fn channel_granularity_for_column(
    table: &Table,
    column_name: &str,
) -> VisibilityChannelReadGranularity {
    let uses_tiled_shape_stman = table.data_manager_info().iter().any(|manager| {
        manager.dm_type == "TiledShapeStMan"
            && manager.columns.iter().any(|name| name == column_name)
    });
    if uses_tiled_shape_stman {
        VisibilityChannelReadGranularity::RequestedRange
    } else {
        VisibilityChannelReadGranularity::FullCell
    }
}

pub(super) fn data_manager_types_for_column(table: &Table, column_name: &str) -> Vec<String> {
    table
        .data_manager_info()
        .iter()
        .filter(|manager| manager.columns.iter().any(|name| name == column_name))
        .map(|manager| manager.dm_type.clone())
        .collect()
}

pub(super) fn modeled_full_cell_channel_count(
    table: &Table,
    column_name: &str,
    hinted_channel_count: Option<usize>,
) -> Option<usize> {
    if let Some(channels) = hinted_channel_count.filter(|&count| count > 0) {
        return Some(channels);
    }
    let column = table.schema()?.column(column_name)?;
    match column.column_type() {
        casa_tables::ColumnType::Array(casa_tables::ArrayShapeContract::Fixed { shape })
            if shape.len() == 2 && shape[1] > 0 =>
        {
            Some(shape[1])
        }
        _ => None,
    }
}

pub(super) fn tile_aligned_channel_count(
    channel_start: usize,
    requested_channels: usize,
    tile_width: usize,
) -> Option<usize> {
    if tile_width == 0 {
        return None;
    }
    if requested_channels == 0 {
        return Some(0);
    }
    let requested_end = channel_start.checked_add(requested_channels)?;
    let physical_start = (channel_start / tile_width) * tile_width;
    let physical_end = requested_end.div_ceil(tile_width).checked_mul(tile_width)?;
    Some(
        physical_end
            .saturating_sub(physical_start)
            .max(requested_channels),
    )
}

pub(super) fn modeled_tile_aligned_channel_count(
    table: &Table,
    column_name: &str,
    channel_start: usize,
    requested_channels: usize,
) -> Option<usize> {
    if requested_channels == 0 {
        return Some(0);
    }
    let tile_width = table
        .array_column_2d_channel_tile_width(column_name)
        .ok()
        .flatten()
        .filter(|width| *width > 0)?;
    tile_aligned_channel_count(channel_start, requested_channels, tile_width)
}

pub(super) fn first_1d_count(values: &[Option<ArrayValue>], column_name: &str) -> MsResult<usize> {
    for (row_slot, value) in values.iter().enumerate() {
        let Some(value) = value else {
            continue;
        };
        if value.ndim() != 1 {
            return Err(invalid_input(format!(
                "{column_name} row {row_slot} must be rank-1, found rank {}",
                value.ndim()
            )));
        }
        let axis0 = value.shape()[0];
        if axis0 == 0 {
            return Err(invalid_input(format!(
                "{column_name} row {row_slot} has empty axis 0"
            )));
        }
        return Ok(axis0);
    }
    Err(invalid_input(format!(
        "{column_name} has no defined selected rows"
    )))
}

pub(super) fn require_array(
    value: Option<ArrayValue>,
    column_name: &str,
    row_slot: usize,
) -> MsResult<ArrayValue> {
    value.ok_or_else(|| {
        invalid_input(format!(
            "{column_name} missing for selected row slot {row_slot}"
        ))
    })
}

pub(super) fn collect_capacities(buffer: &VisibilityBuffer) -> BTreeMap<String, usize> {
    let mut capacities = BTreeMap::new();
    capacities.insert("row_indices".to_string(), buffer.row_indices.capacity());
    if let Some(samples) = &buffer.data {
        capacities.insert("data".to_string(), samples.capacity());
        capacities.insert(
            "data_type".to_string(),
            primitive_type_capacity_marker(samples.primitive_type()),
        );
    }
    if let Some(values) = &buffer.flags {
        capacities.insert("flags".to_string(), values.capacity());
    }
    if let Some(samples) = &buffer.weights {
        capacities.insert("weights".to_string(), samples.capacity());
        capacities.insert(
            "weights_type".to_string(),
            primitive_type_capacity_marker(samples.primitive_type()),
        );
    }
    if let Some(samples) = &buffer.weight_spectrum {
        capacities.insert("weight_spectrum".to_string(), samples.capacity());
        capacities.insert(
            "weight_spectrum_type".to_string(),
            primitive_type_capacity_marker(samples.primitive_type()),
        );
    }
    if let Some(values) = &buffer.uvw {
        capacities.insert("uvw".to_string(), values.capacity());
    }
    if let Some(values) = &buffer.antenna1 {
        capacities.insert("antenna1".to_string(), values.capacity());
    }
    if let Some(values) = &buffer.antenna2 {
        capacities.insert("antenna2".to_string(), values.capacity());
    }
    if let Some(values) = &buffer.data_desc_ids {
        capacities.insert("data_desc_ids".to_string(), values.capacity());
    }
    if let Some(values) = &buffer.field_ids {
        capacities.insert("field_ids".to_string(), values.capacity());
    }
    if let Some(values) = &buffer.flag_row {
        capacities.insert("flag_row".to_string(), values.capacity());
    }
    if let Some(values) = &buffer.time {
        capacities.insert("time".to_string(), values.capacity());
    }
    if let Some(values) = &buffer.interval {
        capacities.insert("interval".to_string(), values.capacity());
    }
    if let Some(values) = &buffer.exposure {
        capacities.insert("exposure".to_string(), values.capacity());
    }
    if let Some(values) = &buffer.array_ids {
        capacities.insert("array_ids".to_string(), values.capacity());
    }
    if let Some(values) = &buffer.observation_ids {
        capacities.insert("observation_ids".to_string(), values.capacity());
    }
    if let Some(values) = &buffer.scan_numbers {
        capacities.insert("scan_numbers".to_string(), values.capacity());
    }
    if let Some(values) = &buffer.state_ids {
        capacities.insert("state_ids".to_string(), values.capacity());
    }
    capacities
}

pub(super) fn allocation_report(
    capacity_before: BTreeMap<String, usize>,
    capacity_after: BTreeMap<String, usize>,
) -> VisibilityBufferAllocationReport {
    let mut reused_buffers = 0usize;
    let mut grown_or_retyped_buffers = 0usize;
    for (name, after) in &capacity_after {
        if name.ends_with("_type") {
            continue;
        }
        let already_present = capacity_before.contains_key(name);
        let before = capacity_before.get(name).copied().unwrap_or(0);
        let type_marker = match name.as_str() {
            "data" => Some("data_type"),
            "weights" => Some("weights_type"),
            "weight_spectrum" => Some("weight_spectrum_type"),
            _ => None,
        };
        let same_type = type_marker.is_none_or(|marker| {
            capacity_before.contains_key(marker)
                && capacity_before.get(marker) == capacity_after.get(marker)
        });
        if already_present && before >= *after && same_type && (before > 0 || *after == 0) {
            reused_buffers += 1;
        } else {
            grown_or_retyped_buffers += 1;
        }
    }
    VisibilityBufferAllocationReport {
        reused_buffers,
        grown_or_retyped_buffers,
        capacity_before,
        capacity_after,
    }
}

pub(super) fn scalar_output_reuses_retained_buffer(
    column: &str,
    row_count: usize,
    capacity_before: &BTreeMap<String, usize>,
) -> bool {
    let buffer = match column {
        "ANTENNA1" => "antenna1",
        "ANTENNA2" => "antenna2",
        "DATA_DESC_ID" => "data_desc_ids",
        "FIELD_ID" => "field_ids",
        "FLAG_ROW" => "flag_row",
        "TIME" => "time",
        "INTERVAL" => "interval",
        "EXPOSURE" => "exposure",
        "ARRAY_ID" => "array_ids",
        "OBSERVATION_ID" => "observation_ids",
        "SCAN_NUMBER" => "scan_numbers",
        "STATE_ID" => "state_ids",
        _ => return false,
    };
    capacity_before
        .get(buffer)
        .is_some_and(|capacity| *capacity >= row_count)
}

pub(super) fn primitive_type_capacity_marker(primitive: PrimitiveType) -> usize {
    match primitive {
        PrimitiveType::Complex32 => 32,
        PrimitiveType::Complex64 => 64,
        PrimitiveType::Float32 => 132,
        PrimitiveType::Float64 => 164,
        _ => 0,
    }
}

pub(super) fn elapsed_ns(duration: Duration) -> u128 {
    duration.as_nanos()
}

pub(super) struct RequestedColumnSchemas {
    pub(super) data: Option<PrimitiveType>,
    pub(super) flags: bool,
    pub(super) weights: Option<PrimitiveType>,
    pub(super) weight_spectrum: Option<PrimitiveType>,
    pub(super) uvw: bool,
    pub(super) read_scalars: bool,
}

fn clear_or_new_vec<T>(existing: Option<Vec<T>>) -> Vec<T> {
    match existing {
        Some(mut values) => {
            values.clear();
            values
        }
        None => Vec::new(),
    }
}

pub(super) fn scalar_columns_requested(request: &VisibilityBufferRequest) -> bool {
    request.include_antenna_ids
        || request.include_data_desc_ids
        || request.include_field_ids
        || request.include_flag_row
        || request.include_time
        || request.include_interval
        || request.include_exposure
        || request.include_array_ids
        || request.include_observation_ids
        || request.include_scan_numbers
        || request.include_state_ids
}

pub(super) fn validate_requested_column_schemas(
    table: &Table,
    request: &VisibilityBufferRequest,
) -> MsResult<RequestedColumnSchemas> {
    let data = if request.include_data {
        let col = request.data_column.name();
        let primitive = main_column_primitive_type(table, col)?;
        if !matches!(
            primitive,
            PrimitiveType::Complex32 | PrimitiveType::Complex64
        ) {
            return Err(column_type_error(
                col,
                "Complex32 or Complex64 array",
                primitive,
            ));
        }
        Some(primitive)
    } else {
        None
    };
    if request.include_flags {
        let primitive = main_column_primitive_type(table, "FLAG")?;
        if primitive != PrimitiveType::Bool {
            return Err(column_type_error("FLAG", "Bool array", primitive));
        }
    }
    let weights = if request.include_weights {
        let primitive = main_column_primitive_type(table, "WEIGHT")?;
        if !matches!(primitive, PrimitiveType::Float32 | PrimitiveType::Float64) {
            return Err(column_type_error(
                "WEIGHT",
                "Float32 or Float64 array",
                primitive,
            ));
        }
        Some(primitive)
    } else {
        None
    };
    let weight_spectrum =
        if request.include_weight_spectrum && main_table_has_column(table, "WEIGHT_SPECTRUM") {
            let primitive = main_column_primitive_type(table, "WEIGHT_SPECTRUM")?;
            if !matches!(primitive, PrimitiveType::Float32 | PrimitiveType::Float64) {
                return Err(column_type_error(
                    "WEIGHT_SPECTRUM",
                    "Float32 or Float64 array",
                    primitive,
                ));
            }
            Some(primitive)
        } else {
            None
        };
    if request.include_uvw {
        let primitive = main_column_primitive_type(table, "UVW")?;
        if primitive != PrimitiveType::Float64 {
            return Err(column_type_error("UVW", "Float64 array", primitive));
        }
    }
    let scalar_checks: &[(bool, &str, PrimitiveType, &str)] = &[
        (
            request.include_antenna_ids,
            "ANTENNA1",
            PrimitiveType::Int32,
            "Int32 scalar",
        ),
        (
            request.include_antenna_ids,
            "ANTENNA2",
            PrimitiveType::Int32,
            "Int32 scalar",
        ),
        (
            request.include_data_desc_ids,
            "DATA_DESC_ID",
            PrimitiveType::Int32,
            "Int32 scalar",
        ),
        (
            request.include_field_ids,
            "FIELD_ID",
            PrimitiveType::Int32,
            "Int32 scalar",
        ),
        (
            request.include_flag_row,
            "FLAG_ROW",
            PrimitiveType::Bool,
            "Bool scalar",
        ),
        (
            request.include_time,
            "TIME",
            PrimitiveType::Float64,
            "Float64 scalar",
        ),
        (
            request.include_interval,
            "INTERVAL",
            PrimitiveType::Float64,
            "Float64 scalar",
        ),
        (
            request.include_exposure,
            "EXPOSURE",
            PrimitiveType::Float64,
            "Float64 scalar",
        ),
        (
            request.include_array_ids,
            "ARRAY_ID",
            PrimitiveType::Int32,
            "Int32 scalar",
        ),
        (
            request.include_observation_ids,
            "OBSERVATION_ID",
            PrimitiveType::Int32,
            "Int32 scalar",
        ),
        (
            request.include_scan_numbers,
            "SCAN_NUMBER",
            PrimitiveType::Int32,
            "Int32 scalar",
        ),
        (
            request.include_state_ids,
            "STATE_ID",
            PrimitiveType::Int32,
            "Int32 scalar",
        ),
    ];
    for &(included, name, expected, label) in scalar_checks {
        if included {
            let primitive = main_column_primitive_type(table, name)?;
            if primitive != expected {
                return Err(column_type_error(name, label, primitive));
            }
        }
    }
    Ok(RequestedColumnSchemas {
        data,
        flags: request.include_flags,
        weights,
        weight_spectrum,
        uvw: request.include_uvw,
        read_scalars: scalar_columns_requested(request),
    })
}

pub(super) fn fill_empty_visibility_buffer(
    table: &Table,
    request: &VisibilityBufferRequest,
    schemas: &RequestedColumnSchemas,
    buffer: &mut VisibilityBuffer,
    total_started: Instant,
) -> MsResult<VisibilityBufferFillReport> {
    let capacity_before = collect_capacities(buffer);
    let corr_count = request
        .source_partition
        .as_ref()
        .map_or(0, |partition| partition.shape.corr_count);
    let full_channel_hint = request
        .source_partition
        .as_ref()
        .map(|partition| partition.shape.channel_count);
    buffer.apply_request_metadata(request, corr_count);
    let mut columns = Vec::new();

    if let Some(primitive) = schemas.data {
        buffer.data = Some(VisibilityComplexSamples::clear_for_primitive(
            buffer.data.take(),
            primitive,
        ));
        columns.push(column_report(ColumnReportInput {
            table,
            column_name: request.data_column.name(),
            primitive,
            channelized: true,
            channel_start: request.channel_start,
            requested_channels: request.channel_count,
            full_channel_count: full_channel_hint,
            elements_per_channel_or_row: corr_count,
            row_count: 0,
        })?);
    }
    if schemas.flags {
        buffer.flags = Some(clear_or_new_vec(buffer.flags.take()));
        columns.push(column_report(ColumnReportInput {
            table,
            column_name: "FLAG",
            primitive: PrimitiveType::Bool,
            channelized: true,
            channel_start: request.channel_start,
            requested_channels: request.channel_count,
            full_channel_count: full_channel_hint,
            elements_per_channel_or_row: corr_count,
            row_count: 0,
        })?);
    }
    if let Some(primitive) = schemas.weights {
        buffer.weights = Some(VisibilityFloatSamples::clear_for_primitive(
            buffer.weights.take(),
            primitive,
        ));
        columns.push(column_report(ColumnReportInput {
            table,
            column_name: "WEIGHT",
            primitive,
            channelized: false,
            channel_start: 0,
            requested_channels: 1,
            full_channel_count: None,
            elements_per_channel_or_row: corr_count,
            row_count: 0,
        })?);
    }
    if let Some(primitive) = schemas.weight_spectrum {
        buffer.weight_spectrum = Some(VisibilityFloatSamples::clear_for_primitive(
            buffer.weight_spectrum.take(),
            primitive,
        ));
        columns.push(column_report(ColumnReportInput {
            table,
            column_name: "WEIGHT_SPECTRUM",
            primitive,
            channelized: true,
            channel_start: request.channel_start,
            requested_channels: request.channel_count,
            full_channel_count: full_channel_hint,
            elements_per_channel_or_row: corr_count,
            row_count: 0,
        })?);
    } else {
        buffer.weight_spectrum = None;
    }
    if schemas.uvw {
        buffer.uvw = Some(clear_or_new_vec(buffer.uvw.take()));
        columns.push(column_report(ColumnReportInput {
            table,
            column_name: "UVW",
            primitive: PrimitiveType::Float64,
            channelized: false,
            channel_start: 0,
            requested_channels: 1,
            full_channel_count: None,
            elements_per_channel_or_row: 3,
            row_count: 0,
        })?);
    }
    clear_empty_scalar_buffers(table, request, buffer, &mut columns)?;

    let allocation = allocation_report(capacity_before, collect_capacities(buffer));
    let timings = VisibilityBufferTimings {
        total_ns: elapsed_ns(total_started.elapsed()),
        ..Default::default()
    };
    Ok(VisibilityBufferFillReport {
        row_count: 0,
        channel_start: request.channel_start,
        channel_count: request.channel_count,
        corr_count,
        data_column: request.data_column.name().to_string(),
        timings,
        logical_output_bytes: 0,
        modeled_physical_read_bytes: 0,
        explicit_adaptation_copy_bytes: 0,
        implicit_copy_bytes: 0,
        columns,
        allocation,
    })
}

fn clear_empty_scalar_buffers(
    table: &Table,
    request: &VisibilityBufferRequest,
    buffer: &mut VisibilityBuffer,
    columns: &mut Vec<VisibilityBufferColumnReport>,
) -> MsResult<()> {
    let mut push_scalar = |name: &str, primitive: PrimitiveType| -> MsResult<()> {
        columns.push(column_report(ColumnReportInput {
            table,
            column_name: name,
            primitive,
            channelized: false,
            channel_start: 0,
            requested_channels: 1,
            full_channel_count: None,
            elements_per_channel_or_row: 1,
            row_count: 0,
        })?);
        Ok(())
    };
    if request.include_antenna_ids {
        buffer.antenna1 = Some(clear_or_new_vec(buffer.antenna1.take()));
        buffer.antenna2 = Some(clear_or_new_vec(buffer.antenna2.take()));
        push_scalar("ANTENNA1", PrimitiveType::Int32)?;
        push_scalar("ANTENNA2", PrimitiveType::Int32)?;
    }
    if request.include_data_desc_ids {
        buffer.data_desc_ids = Some(clear_or_new_vec(buffer.data_desc_ids.take()));
        push_scalar("DATA_DESC_ID", PrimitiveType::Int32)?;
    }
    if request.include_field_ids {
        buffer.field_ids = Some(clear_or_new_vec(buffer.field_ids.take()));
        push_scalar("FIELD_ID", PrimitiveType::Int32)?;
    }
    if request.include_flag_row {
        buffer.flag_row = Some(clear_or_new_vec(buffer.flag_row.take()));
        push_scalar("FLAG_ROW", PrimitiveType::Bool)?;
    }
    if request.include_time {
        buffer.time = Some(clear_or_new_vec(buffer.time.take()));
        push_scalar("TIME", PrimitiveType::Float64)?;
    }
    if request.include_interval {
        buffer.interval = Some(clear_or_new_vec(buffer.interval.take()));
        push_scalar("INTERVAL", PrimitiveType::Float64)?;
    }
    if request.include_exposure {
        buffer.exposure = Some(clear_or_new_vec(buffer.exposure.take()));
        push_scalar("EXPOSURE", PrimitiveType::Float64)?;
    }
    if request.include_array_ids {
        buffer.array_ids = Some(clear_or_new_vec(buffer.array_ids.take()));
        push_scalar("ARRAY_ID", PrimitiveType::Int32)?;
    }
    if request.include_observation_ids {
        buffer.observation_ids = Some(clear_or_new_vec(buffer.observation_ids.take()));
        push_scalar("OBSERVATION_ID", PrimitiveType::Int32)?;
    }
    if request.include_scan_numbers {
        buffer.scan_numbers = Some(clear_or_new_vec(buffer.scan_numbers.take()));
        push_scalar("SCAN_NUMBER", PrimitiveType::Int32)?;
    }
    if request.include_state_ids {
        buffer.state_ids = Some(clear_or_new_vec(buffer.state_ids.take()));
        push_scalar("STATE_ID", PrimitiveType::Int32)?;
    }
    Ok(())
}

#[cfg(test)]
mod unit_tests {
    use casa_core::{RecordField, RecordValue, Value};
    use casa_tables::{ColumnSchema, TableSchema};
    use ndarray::ArrayD;

    use super::*;
    use crate::builder::MeasurementSetBuilder;
    use crate::schema::main_table::OptionalMainColumn;
    use crate::test_helpers::default_value;

    fn add_row(table: &mut Table, row_id: i32, corr_count: usize, channel_count: usize) {
        let mut complex_vals = Vec::with_capacity(corr_count * channel_count);
        let mut flag_vals = Vec::with_capacity(corr_count * channel_count);
        let mut ws_vals = Vec::with_capacity(corr_count * channel_count);
        for corr in 0..corr_count {
            for chan in 0..channel_count {
                let value = row_id as f32 * 100.0 + chan as f32 * 10.0 + corr as f32;
                complex_vals.push(Complex32::new(value, -value));
                flag_vals.push((row_id as usize + chan + corr).is_multiple_of(2));
                ws_vals.push(value + 0.5);
            }
        }
        let weight_vals = (0..corr_count)
            .map(|corr| row_id as f32 * 10.0 + corr as f32 + 1.0)
            .collect::<Vec<_>>();
        let fields = table
            .schema()
            .unwrap()
            .columns()
            .iter()
            .map(|column| {
                let value = match column.name() {
                    "DATA" => Value::Array(ArrayValue::Complex32(
                        ArrayD::from_shape_vec(
                            vec![corr_count, channel_count],
                            complex_vals.clone(),
                        )
                        .unwrap(),
                    )),
                    "FLAG" => Value::Array(ArrayValue::Bool(
                        ArrayD::from_shape_vec(vec![corr_count, channel_count], flag_vals.clone())
                            .unwrap(),
                    )),
                    "WEIGHT" => Value::Array(ArrayValue::Float32(
                        ArrayD::from_shape_vec(vec![corr_count], weight_vals.clone()).unwrap(),
                    )),
                    "WEIGHT_SPECTRUM" => Value::Array(ArrayValue::Float32(
                        ArrayD::from_shape_vec(vec![corr_count, channel_count], ws_vals.clone())
                            .unwrap(),
                    )),
                    "UVW" => Value::Array(ArrayValue::Float64(
                        ArrayD::from_shape_vec(
                            vec![3],
                            vec![
                                row_id as f64 * 10.0 + 1.0,
                                row_id as f64 * 10.0 + 2.0,
                                row_id as f64 * 10.0 + 3.0,
                            ],
                        )
                        .unwrap(),
                    )),
                    _ => default_value(column.name()),
                };
                RecordField::new(column.name(), value)
            })
            .collect::<Vec<_>>();
        table.add_row(RecordValue::new(fields)).unwrap();
    }

    #[test]
    fn tile_aligned_channel_count_handles_zero_and_overflow() {
        assert_eq!(tile_aligned_channel_count(3, 0, 4), Some(0));
        assert_eq!(tile_aligned_channel_count(1, 2, 4), Some(4));
        assert_eq!(tile_aligned_channel_count(3, 2, 4), Some(8));
        assert_eq!(tile_aligned_channel_count(usize::MAX - 1, 1, 8), None);
        assert_eq!(tile_aligned_channel_count(usize::MAX, 1, 4), None);
        assert_eq!(tile_aligned_channel_count(0, 4, 0), None);
    }

    #[test]
    fn modeled_full_cell_uses_hint_and_fixed_schema_shape() {
        let schema = TableSchema::new(vec![
            ColumnSchema::array_fixed("DATA", PrimitiveType::Complex32, vec![2, 16]),
            ColumnSchema::array_variable("FLAG", PrimitiveType::Bool, Some(2)),
        ])
        .unwrap();
        let table = Table::with_schema(schema);

        assert_eq!(
            modeled_full_cell_channel_count(&table, "DATA", None),
            Some(16)
        );
        assert_eq!(
            modeled_full_cell_channel_count(&table, "DATA", Some(32)),
            Some(32)
        );
        assert_eq!(modeled_full_cell_channel_count(&table, "FLAG", None), None);
        assert_eq!(
            modeled_full_cell_channel_count(&table, "FLAG", Some(8)),
            Some(8)
        );

        let report = column_report(ColumnReportInput {
            table: &table,
            column_name: "DATA",
            primitive: PrimitiveType::Complex32,
            channelized: true,
            channel_start: 2,
            requested_channels: 2,
            full_channel_count: None,
            elements_per_channel_or_row: 2,
            row_count: 3,
        })
        .unwrap();
        assert_eq!(
            report.channel_read_granularity,
            VisibilityChannelReadGranularity::FullCell
        );
        assert_eq!(report.logical_output_bytes, 3 * 2 * 2 * 8);
        assert_eq!(report.modeled_physical_read_bytes, 3 * 16 * 2 * 8);
    }

    #[test]
    fn first_1d_count_rejects_empty_axis0() {
        let empty = vec![Some(ArrayValue::Float32(
            ArrayD::from_shape_vec(vec![0], Vec::new()).unwrap(),
        ))];
        let err = first_1d_count(&empty, "WEIGHT").unwrap_err();
        assert!(err.to_string().contains("empty axis 0"), "{err}");
    }

    #[test]
    fn allocation_report_distinguishes_zero_capacity_reuse_from_initialization() {
        let before = BTreeMap::from([("row_indices".to_string(), 0)]);
        let after = BTreeMap::from([
            ("row_indices".to_string(), 0),
            ("data".to_string(), 0),
            ("data_type".to_string(), 32),
        ]);
        let first = allocation_report(before, after.clone());
        assert_eq!(first.reused_buffers, 1);
        assert_eq!(first.grown_or_retyped_buffers, 1);

        let second = allocation_report(after.clone(), after);
        assert_eq!(second.reused_buffers, 2);
        assert_eq!(second.grown_or_retyped_buffers, 0);
    }

    #[test]
    fn channel_read_range_handles_usize_max_without_overflow() {
        assert_eq!(
            VisibilityChannelReadRange::from_contiguous_indices(&[usize::MAX, 0]),
            None
        );
        assert_eq!(
            VisibilityChannelReadRange::from_contiguous_indices(&[usize::MAX]),
            Some(VisibilityChannelReadRange::new(usize::MAX, 1))
        );
        assert_eq!(
            VisibilityChannelReadRange::covering_indices([0, usize::MAX]),
            None
        );
        assert_eq!(
            VisibilityChannelReadRange::covering_indices([1, usize::MAX]),
            Some(VisibilityChannelReadRange::new(1, usize::MAX))
        );
    }

    #[test]
    fn fill_visibility_buffer_rejects_channel_range_overflow_without_partition() {
        let dir = tempfile::tempdir().unwrap();
        let ms_path = dir.path().join("overflow.ms");
        let mut ms = MeasurementSet::create(
            &ms_path,
            MeasurementSetBuilder::new().with_main_column(OptionalMainColumn::Data),
        )
        .unwrap();
        add_row(ms.main_table_mut(), 0, 2, 4);
        ms.save().unwrap();
        let ms = MeasurementSet::open(&ms_path).unwrap();

        let request =
            VisibilityBufferRequest::imaging(VisibilityDataColumn::Data, vec![0], usize::MAX, 1);
        let mut buffer = VisibilityBuffer::default();
        let err = ms
            .fill_visibility_buffer(&request, &mut buffer)
            .unwrap_err();
        assert!(err.to_string().contains("overflow"), "{err}");
        assert!(buffer.row_indices.is_empty());
        assert!(buffer.data.is_none());
    }

    #[test]
    fn fill_visibility_buffer_preserves_buffer_on_prevalidation_error_and_clears_on_post_read_error()
     {
        let dir = tempfile::tempdir().unwrap();
        let ms_path = dir.path().join("atomicity.ms");
        let mut ms = MeasurementSet::create(
            &ms_path,
            MeasurementSetBuilder::new().with_main_column(OptionalMainColumn::Data),
        )
        .unwrap();
        add_row(ms.main_table_mut(), 0, 2, 4);
        ms.save().unwrap();
        let ms = MeasurementSet::open(&ms_path).unwrap();

        let valid = VisibilityBufferRequest::imaging(VisibilityDataColumn::Data, vec![0], 1, 2);
        let mut buffer = VisibilityBuffer::default();
        ms.fill_visibility_buffer(&valid, &mut buffer).unwrap();
        assert_eq!(buffer.row_indices, vec![0]);
        assert_eq!(buffer.corr_count, 2);
        assert!(buffer.data.is_some());

        let missing_col =
            VisibilityBufferRequest::imaging(VisibilityDataColumn::ModelData, vec![0], 1, 2);
        let err = ms
            .fill_visibility_buffer(&missing_col, &mut buffer)
            .unwrap_err();
        assert!(matches!(err, MsError::MissingColumn { .. }), "{err}");
        assert_eq!(buffer.row_indices, vec![0]);
        assert_eq!(buffer.corr_count, 2);
        assert!(buffer.data.is_some());

        let bad_channels =
            VisibilityBufferRequest::imaging(VisibilityDataColumn::Data, vec![0], 2, 3)
                .with_source_partition(SourcePartition::new(
                    SourcePartitionId(0),
                    0,
                    0,
                    0,
                    0,
                    4,
                    2,
                ));
        let err = ms
            .fill_visibility_buffer(&bad_channels, &mut buffer)
            .unwrap_err();
        assert!(
            err.to_string().contains("exceeds source partition"),
            "{err}"
        );
        assert_eq!(buffer.row_indices, vec![0]);
        assert_eq!(buffer.corr_count, 2);
        assert!(buffer.data.is_some());

        let bad_corr = VisibilityBufferRequest::imaging(VisibilityDataColumn::Data, vec![0], 1, 2)
            .with_source_partition(SourcePartition::new(SourcePartitionId(0), 0, 0, 0, 0, 4, 4));
        let err = ms
            .fill_visibility_buffer(&bad_corr, &mut buffer)
            .unwrap_err();
        assert!(err.to_string().contains("correlation count"), "{err}");
        assert!(buffer.row_indices.is_empty());
        assert_eq!(buffer.corr_count, 0);
        assert!(buffer.data.is_none());
        assert!(buffer.flags.is_none());
        assert!(buffer.weights.is_none());
    }

    #[test]
    fn fill_visibility_buffer_handles_empty_rows_and_preserves_capacities() {
        let dir = tempfile::tempdir().unwrap();
        let ms_path = dir.path().join("empty-rows.ms");
        let mut ms = MeasurementSet::create(
            &ms_path,
            MeasurementSetBuilder::new().with_main_column(OptionalMainColumn::Data),
        )
        .unwrap();
        add_row(ms.main_table_mut(), 0, 2, 4);
        ms.save().unwrap();
        let ms = MeasurementSet::open(&ms_path).unwrap();

        let partition = SourcePartition::new(SourcePartitionId(1), 0, 0, 0, 0, 4, 2);
        let non_empty = VisibilityBufferRequest::imaging(VisibilityDataColumn::Data, vec![0], 1, 2)
            .with_source_partition(partition.clone());
        let mut buffer = VisibilityBuffer::default();
        ms.fill_visibility_buffer(&non_empty, &mut buffer).unwrap();
        let data_cap_before = buffer.data.as_ref().unwrap().capacity();
        assert!(data_cap_before >= 4);

        let empty = VisibilityBufferRequest::imaging(VisibilityDataColumn::Data, vec![], 1, 2)
            .with_source_partition(partition);
        let report = ms.fill_visibility_buffer(&empty, &mut buffer).unwrap();
        assert_eq!(report.row_count, 0);
        assert_eq!(report.corr_count, 2);
        assert_eq!(report.logical_output_bytes, 0);
        assert_eq!(report.modeled_physical_read_bytes, 0);
        assert_eq!(report.allocation.grown_or_retyped_buffers, 0);
        assert!(report.allocation.reused_buffers > 0);
        assert!(buffer.row_indices.is_empty());
        assert!(buffer.data.as_ref().unwrap().is_empty());
        assert_eq!(buffer.data.as_ref().unwrap().capacity(), data_cap_before);
        assert!(buffer.weight_spectrum.is_none());
    }

    #[test]
    fn fill_visibility_buffer_supports_in_memory_and_pending_override_tables() {
        let dir = tempfile::tempdir().unwrap();
        let ms_path = dir.path().join("in-memory.ms");
        let mut ms = MeasurementSet::create(
            &ms_path,
            MeasurementSetBuilder::new()
                .with_main_column(OptionalMainColumn::Data)
                .with_main_column(OptionalMainColumn::WeightSpectrum),
        )
        .unwrap();
        add_row(ms.main_table_mut(), 0, 2, 4);
        add_row(ms.main_table_mut(), 1, 2, 4);

        let request =
            VisibilityBufferRequest::imaging(VisibilityDataColumn::Data, vec![1, 0], 1, 2)
                .with_source_partition(SourcePartition::new(
                    SourcePartitionId(0),
                    0,
                    0,
                    0,
                    0,
                    4,
                    2,
                ));
        let mut buffer = VisibilityBuffer::default();
        let report = ms.fill_visibility_buffer(&request, &mut buffer).unwrap();
        assert_eq!(buffer.corr_count, 2);
        assert!(report.explicit_adaptation_copy_bytes > 64);
        let data_col = report.columns.iter().find(|c| c.column == "DATA").unwrap();
        assert_eq!(
            data_col.channel_read_granularity,
            VisibilityChannelReadGranularity::FullCell
        );
        assert_eq!(data_col.logical_output_bytes, 2 * 2 * 2 * 8);
        assert_eq!(data_col.modeled_physical_read_bytes, 2 * 4 * 2 * 8);

        let Some(VisibilityComplexSamples::Complex32(data)) = &buffer.data else {
            panic!("expected Complex32 data");
        };
        assert_eq!(
            data[buffer.channel_row_corr_index(0, 0, 0)],
            Complex32::new(110.0, -110.0)
        );
        assert_eq!(
            data[buffer.channel_row_corr_index(1, 1, 1)],
            Complex32::new(21.0, -21.0)
        );

        let mut single_col =
            VisibilityBufferRequest::imaging(VisibilityDataColumn::Data, vec![0], 0, 2);
        single_col.include_flags = false;
        single_col.include_weights = false;
        single_col.include_weight_spectrum = false;
        single_col.include_uvw = false;
        single_col.include_antenna_ids = false;
        single_col.include_data_desc_ids = false;
        single_col.include_field_ids = false;
        single_col.include_flag_row = false;
        let single_report = ms.fill_visibility_buffer(&single_col, &mut buffer).unwrap();
        assert_eq!(single_report.columns.len(), 1);
        assert!(buffer.flags.is_none());
        assert!(buffer.data.is_some());

        // Pending array-cell override on reopened lazy table must also be reflected via fallback.
        ms.save().unwrap();
        let mut reopened = MeasurementSet::open(&ms_path).unwrap();
        let edited =
            ArrayD::from_shape_vec(vec![2, 4], vec![Complex32::new(999.0, -999.0); 8]).unwrap();
        reopened
            .main_table_mut()
            .cell_accessor_mut(0, "DATA")
            .unwrap()
            .set(Value::Array(ArrayValue::Complex32(edited)))
            .unwrap();
        reopened
            .fill_visibility_buffer(&single_col, &mut buffer)
            .unwrap();
        let Some(VisibilityComplexSamples::Complex32(updated)) = &buffer.data else {
            panic!("expected Complex32 data");
        };
        assert_eq!(updated[0], Complex32::new(999.0, -999.0));
    }

    #[test]
    fn fill_visibility_buffer_rejects_empty_weight_axis0() {
        let dir = tempfile::tempdir().unwrap();
        let ms_path = dir.path().join("empty-weight.ms");
        let mut ms = MeasurementSet::create(&ms_path, MeasurementSetBuilder::new()).unwrap();
        let fields = ms
            .main_table()
            .schema()
            .unwrap()
            .columns()
            .iter()
            .map(|column| {
                let value = match column.name() {
                    "WEIGHT" => Value::Array(ArrayValue::Float32(
                        ArrayD::from_shape_vec(vec![0], Vec::new()).unwrap(),
                    )),
                    _ => default_value(column.name()),
                };
                RecordField::new(column.name(), value)
            })
            .collect::<Vec<_>>();
        ms.main_table_mut()
            .add_row(RecordValue::new(fields))
            .unwrap();
        ms.save().unwrap();
        let ms = MeasurementSet::open(&ms_path).unwrap();

        let mut request =
            VisibilityBufferRequest::imaging(VisibilityDataColumn::Data, vec![0], 0, 1)
                .with_source_partition(SourcePartition::new(
                    SourcePartitionId(0),
                    0,
                    0,
                    0,
                    0,
                    4,
                    2,
                ));
        request.include_data = false;
        request.include_flags = false;
        request.include_weight_spectrum = false;
        request.include_uvw = false;
        request.include_antenna_ids = false;
        request.include_data_desc_ids = false;
        request.include_field_ids = false;
        request.include_flag_row = false;
        let mut buffer = VisibilityBuffer::default();
        let err = ms
            .fill_visibility_buffer(&request, &mut buffer)
            .unwrap_err();
        assert!(err.to_string().contains("empty axis 0"), "{err}");
    }
}
