// SPDX-License-Identifier: LGPL-3.0-or-later
//! Bounded, channel-projected reads for unweighted array-column statistics.

use casa_core::ArrayValue;
use casa_tables::{SelectedArray2DCellsMut, SelectedArray2DShape, Table};
use num_complex::Complex32;

use super::cube::{CubeReduction, SampleAxes};
use super::reduction::Moments;
use super::rows::Row;
use super::spec::{Axis, Column, Weighting};
use casa_ms::{MsError, MsReadPlan, MsResult, MsSelectionIoBudget};

pub(super) struct PhysicalPart {
    pub(super) start_row: usize,
    pub(super) end_row: usize,
    pub(super) table: Table,
}

#[derive(Clone, Copy)]
pub(super) enum PackedTarget<'a> {
    Plain(&'a Table),
    Parts(&'a [PhysicalPart]),
}

/// Read cell arrays for global `ConcatTable` `rows` from pre-opened physical parts.
pub(super) fn read_cells_from_parts(
    parts: &[PhysicalPart],
    column: &str,
    rows: &[usize],
) -> MsResult<Vec<Option<ArrayValue>>> {
    if rows.is_empty() {
        return Ok(Vec::new());
    }
    if let Some(part) = find_single_part(parts, rows) {
        let local: Vec<usize> = rows.iter().map(|&r| r - part.start_row).collect();
        return Ok(part
            .table
            .column_accessor(column)?
            .array_cells_owned(&local)?);
    }

    let mut per_part_rows: Vec<Vec<usize>> = vec![Vec::new(); parts.len()];
    let mut row_loc: Vec<(usize, usize)> = Vec::with_capacity(rows.len());
    let mut last_part = 0usize;
    for &row in rows {
        let part_idx = locate_part(parts, row, &mut last_part)?;
        let slot = per_part_rows[part_idx].len();
        per_part_rows[part_idx].push(row - parts[part_idx].start_row);
        row_loc.push((part_idx, slot));
    }

    let mut per_part_cells: Vec<Vec<Option<ArrayValue>>> = Vec::with_capacity(parts.len());
    for (part, local) in parts.iter().zip(&per_part_rows) {
        if local.is_empty() {
            per_part_cells.push(Vec::new());
        } else {
            per_part_cells.push(
                part.table
                    .column_accessor(column)?
                    .array_cells_owned(local)?,
            );
        }
    }

    let mut output = Vec::with_capacity(rows.len());
    for (part_idx, slot) in row_loc {
        output.push(per_part_cells[part_idx][slot].take());
    }
    Ok(output)
}

#[derive(Clone, Copy)]
enum PackedKind<'a> {
    Complex(&'a str, super::spec::ComplexComponent),
    Flag,
}

impl PackedKind<'_> {
    fn element_bytes(self, use_flags: bool) -> usize {
        match self {
            Self::Complex(_, _) => size_of::<Complex32>() + usize::from(use_flags),
            Self::Flag => size_of::<bool>(),
        }
    }

    fn column_name(self) -> &'static str {
        match self {
            Self::Complex(name, _) => match name {
                "DATA" => "DATA",
                "CORRECTED_DATA" => "CORRECTED_DATA",
                "MODEL_DATA" => "MODEL_DATA",
                _ => unreachable!("unsupported packed column name"),
            },
            Self::Flag => "FLAG",
        }
    }
}

enum TypedData {
    Complex(Vec<Complex32>),
    Flag(Vec<bool>),
}

impl TypedData {
    fn len(&self) -> usize {
        match self {
            Self::Complex(v) => v.len(),
            Self::Flag(v) => v.len(),
        }
    }
}

/// Return the number of integration buffers consumed, or `None` when
/// the storage/selection needs the general cell reader.
pub(super) fn reduce(
    reduction: &CubeReduction,
    target: PackedTarget<'_>,
    rows: &[Row],
    axes: &SampleAxes,
    column: Column,
    first_dataset: usize,
    moments: &mut Moments,
) -> MsResult<Option<usize>> {
    if reduction.legacy || reduction.weighting != Weighting::Unweighted || rows.is_empty() {
        return Ok(None);
    }
    let kind = match column {
        Column::Complex(name, component) if name != "FLOAT_DATA" => {
            PackedKind::Complex(name, component)
        }
        Column::Flag => PackedKind::Flag,
        _ => return Ok(None),
    };
    let Some(&first_channel) = axes.channels.first() else {
        return Ok(None);
    };
    // Read the same contiguous physical range even when a later segment
    // revisits earlier channels. Gaps still need the general cell reader.
    let mut end_channel = first_channel;
    for &channel in &axes.channels {
        if channel < first_channel || channel > end_channel {
            return Ok(None);
        }
        end_channel = end_channel.max(channel + 1);
    }
    let channel_count = end_channel - first_channel;
    let bytes_per_row = channel_count
        .saturating_mul(axes.stored_correlations)
        .saturating_mul(kind.element_bytes(reduction.use_flags))
        .saturating_add(size_of::<usize>());
    let budget = MsSelectionIoBudget::from_system_memory(1, bytes_per_row, None)
        .map_err(|error| MsError::InvalidInput(error.to_string()))?;
    let plan = MsReadPlan::new(rows.len(), budget)
        .map_err(|error| MsError::InvalidInput(error.to_string()))?;
    if plan.rows_per_block == 0 {
        return Ok(None);
    }
    if rows.len() > plan.rows_per_block
        && rows
            .chunk_by(|left, right| left.compare(right, Axis::Integration).is_eq())
            .any(|group| group.len() > plan.rows_per_block)
    {
        return Ok(None);
    }

    // Verify column presence on every touched part before reading/mutating moments.
    let col_name = kind.column_name();
    match target {
        PackedTarget::Plain(table) => {
            if table
                .schema()
                .is_none_or(|schema| schema.column(col_name).is_none())
            {
                return Ok(None);
            }
        }
        PackedTarget::Parts(parts) => {
            if parts.iter().any(|p| {
                p.table
                    .schema()
                    .is_none_or(|s| s.column(col_name).is_none())
            }) {
                return Ok(None);
            }
        }
    }

    let mut start = 0usize;
    let mut dataset = first_dataset;
    while start < rows.len() {
        let mut end = (start + plan.rows_per_block).min(rows.len());
        if end < rows.len() {
            while end > start && rows[end - 1].compare(&rows[end], Axis::Integration).is_eq() {
                end -= 1;
            }
            if end == start {
                return Ok(None);
            }
        }
        let block = &rows[start..end];
        let Some(consumed) = reduce_block(
            reduction,
            target,
            block,
            axes,
            kind,
            first_channel,
            channel_count,
            dataset,
            moments,
        )?
        else {
            if start == 0 {
                return Ok(None);
            }
            return Err(MsError::InvalidInput(
                "inconsistent packed visibility shape across blocks".into(),
            ));
        };
        dataset += consumed;
        start = end;
    }
    Ok(Some(dataset - first_dataset))
}

#[allow(clippy::too_many_arguments)]
fn reduce_block(
    reduction: &CubeReduction,
    target: PackedTarget<'_>,
    rows: &[Row],
    axes: &SampleAxes,
    kind: PackedKind<'_>,
    first_channel: usize,
    channel_count: usize,
    first_dataset: usize,
    moments: &mut Moments,
) -> MsResult<Option<usize>> {
    match target {
        PackedTarget::Plain(table) => {
            let physical: Vec<usize> = rows.iter().map(|row| row.physical).collect();
            reduce_single_table(
                reduction,
                table,
                rows,
                &physical,
                axes,
                kind,
                first_channel,
                channel_count,
                first_dataset,
                moments,
            )
        }
        PackedTarget::Parts(parts) => {
            if let Some(part) = find_single_part_rows(parts, rows) {
                let local: Vec<usize> = rows.iter().map(|r| r.physical - part.start_row).collect();
                return reduce_single_table(
                    reduction,
                    &part.table,
                    rows,
                    &local,
                    axes,
                    kind,
                    first_channel,
                    channel_count,
                    first_dataset,
                    moments,
                );
            }
            reduce_multi_part(
                reduction,
                parts,
                rows,
                axes,
                kind,
                first_channel,
                channel_count,
                first_dataset,
                moments,
            )
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn reduce_single_table(
    reduction: &CubeReduction,
    table: &Table,
    rows: &[Row],
    physical: &[usize],
    axes: &SampleAxes,
    kind: PackedKind<'_>,
    first_channel: usize,
    channel_count: usize,
    first_dataset: usize,
    moments: &mut Moments,
) -> MsResult<Option<usize>> {
    let Some((data, flags)) = read_typed_block(
        table,
        physical,
        axes.stored_correlations,
        first_channel,
        channel_count,
        kind,
        reduction.use_flags,
    )?
    else {
        return Ok(None);
    };

    let values_per_row = channel_count * axes.stored_correlations;
    let mut row_offset = 0;
    let mut dataset = first_dataset;
    for group in rows.chunk_by(|left, right| left.compare(right, Axis::Integration).is_eq()) {
        let mut index = 0;
        for row in row_offset..row_offset + group.len() {
            let row_base = row * values_per_row;
            push_row_samples(
                &data,
                &flags,
                row_base,
                first_channel,
                axes,
                kind,
                reduction.use_flags,
                dataset,
                &mut index,
                moments,
            );
        }
        row_offset += group.len();
        dataset += 1;
    }
    Ok(Some(dataset - first_dataset))
}

#[allow(clippy::too_many_arguments)]
fn reduce_multi_part(
    reduction: &CubeReduction,
    parts: &[PhysicalPart],
    rows: &[Row],
    axes: &SampleAxes,
    kind: PackedKind<'_>,
    first_channel: usize,
    channel_count: usize,
    first_dataset: usize,
    moments: &mut Moments,
) -> MsResult<Option<usize>> {
    let mut per_part_rows: Vec<Vec<usize>> = vec![Vec::new(); parts.len()];
    let mut row_loc: Vec<(usize, usize)> = Vec::with_capacity(rows.len());
    let mut last_part = 0usize;
    for row in rows {
        let part_idx = locate_part(parts, row.physical, &mut last_part)?;
        let slot = per_part_rows[part_idx].len();
        per_part_rows[part_idx].push(row.physical - parts[part_idx].start_row);
        row_loc.push((part_idx, slot));
    }

    let mut part_blocks: Vec<Option<(TypedData, Vec<bool>)>> = Vec::with_capacity(parts.len());
    for (part, local) in parts.iter().zip(&per_part_rows) {
        if local.is_empty() {
            part_blocks.push(None);
            continue;
        }
        let Some(block) = read_typed_block(
            &part.table,
            local,
            axes.stored_correlations,
            first_channel,
            channel_count,
            kind,
            reduction.use_flags,
        )?
        else {
            return Ok(None);
        };
        part_blocks.push(Some(block));
    }

    let values_per_row = channel_count * axes.stored_correlations;
    let mut row_offset = 0;
    let mut dataset = first_dataset;
    for group in rows.chunk_by(|left, right| left.compare(right, Axis::Integration).is_eq()) {
        let mut index = 0;
        for &(part_idx, slot) in &row_loc[row_offset..row_offset + group.len()] {
            let (data, flags) = part_blocks[part_idx]
                .as_ref()
                .expect("populated part block");
            let row_base = slot * values_per_row;
            push_row_samples(
                data,
                flags,
                row_base,
                first_channel,
                axes,
                kind,
                reduction.use_flags,
                dataset,
                &mut index,
                moments,
            );
        }
        row_offset += group.len();
        dataset += 1;
    }
    Ok(Some(dataset - first_dataset))
}

fn read_typed_block(
    table: &Table,
    physical: &[usize],
    stored_correlations: usize,
    first_channel: usize,
    channel_count: usize,
    kind: PackedKind<'_>,
    use_flags: bool,
) -> MsResult<Option<(TypedData, Vec<bool>)>> {
    let expected_shape = SelectedArray2DShape {
        row_count: physical.len(),
        axis0_count: stored_correlations,
        channel_count,
    };
    let name = kind.column_name();
    let data = match kind {
        PackedKind::Complex(_, _) => {
            let mut buf = Vec::new();
            let shape = table
                .column_accessor(name)?
                .fill_array_cells_2d_channel_range_typed_uncached(
                    physical,
                    first_channel,
                    channel_count,
                    SelectedArray2DCellsMut::RowChannelComplex32(&mut buf),
                )?;
            if shape != Some(expected_shape) {
                return Ok(None);
            }
            TypedData::Complex(buf)
        }
        PackedKind::Flag => {
            let mut buf = Vec::new();
            let shape = table
                .column_accessor("FLAG")?
                .fill_array_cells_2d_channel_range_typed_uncached(
                    physical,
                    first_channel,
                    channel_count,
                    SelectedArray2DCellsMut::RowChannelBool(&mut buf),
                )?;
            if shape != Some(expected_shape) {
                return Ok(None);
            }
            TypedData::Flag(buf)
        }
    };

    let mut flags = Vec::new();
    let need_flag_col = use_flags && !matches!(kind, PackedKind::Flag);
    if need_flag_col {
        let flag_shape = table
            .column_accessor("FLAG")?
            .fill_array_cells_2d_channel_range_typed_uncached(
                physical,
                first_channel,
                channel_count,
                SelectedArray2DCellsMut::RowChannelBool(&mut flags),
            )?;
        if flag_shape != Some(expected_shape) {
            return Ok(None);
        }
    }

    let expected_values = physical.len() * channel_count * stored_correlations;
    if data.len() != expected_values || (need_flag_col && flags.len() != expected_values) {
        return Err(MsError::InvalidInput(
            "invalid packed visibility shape".into(),
        ));
    }
    Ok(Some((data, flags)))
}

#[allow(clippy::too_many_arguments)]
fn push_row_samples(
    data: &TypedData,
    flags: &[bool],
    row_base: usize,
    first_channel: usize,
    axes: &SampleAxes,
    kind: PackedKind<'_>,
    use_flags: bool,
    dataset: usize,
    index: &mut usize,
    moments: &mut Moments,
) {
    match (kind, data) {
        (PackedKind::Complex(_, component), TypedData::Complex(values)) => {
            for &channel in &axes.channels {
                let channel_base = row_base + (channel - first_channel) * axes.stored_correlations;
                for &correlation in &axes.correlations {
                    let offset = channel_base + correlation;
                    if !use_flags || !flags[offset] {
                        let value = f64::from(component.project(values[offset]));
                        moments.push(value, value * value, 1.0, dataset, *index);
                    }
                    *index += 1;
                }
            }
        }
        (PackedKind::Flag, TypedData::Flag(values)) => {
            for &channel in &axes.channels {
                let channel_base = row_base + (channel - first_channel) * axes.stored_correlations;
                for &correlation in &axes.correlations {
                    let offset = channel_base + correlation;
                    let flag_val = values[offset];
                    if !use_flags || !flag_val {
                        let value = f64::from(f32::from(u8::from(flag_val)));
                        moments.push(value, value * value, 1.0, dataset, *index);
                    }
                    *index += 1;
                }
            }
        }
        _ => unreachable!("mismatched packed kind and typed data"),
    }
}

fn find_single_part<'a>(parts: &'a [PhysicalPart], rows: &[usize]) -> Option<&'a PhysicalPart> {
    let first = *rows.first()?;
    let idx = parts.partition_point(|p| p.end_row <= first);
    let part = parts.get(idx)?;
    if first >= part.start_row
        && first < part.end_row
        && rows
            .iter()
            .all(|&r| r >= part.start_row && r < part.end_row)
    {
        Some(part)
    } else {
        None
    }
}

fn find_single_part_rows<'a>(parts: &'a [PhysicalPart], rows: &[Row]) -> Option<&'a PhysicalPart> {
    let first = rows.first()?.physical;
    let idx = parts.partition_point(|p| p.end_row <= first);
    let part = parts.get(idx)?;
    if first >= part.start_row
        && first < part.end_row
        && rows
            .iter()
            .all(|r| r.physical >= part.start_row && r.physical < part.end_row)
    {
        Some(part)
    } else {
        None
    }
}

fn locate_part(parts: &[PhysicalPart], row: usize, hint: &mut usize) -> MsResult<usize> {
    if let Some(p) = parts.get(*hint)
        && row >= p.start_row
        && row < p.end_row
    {
        return Ok(*hint);
    }
    let idx = parts.partition_point(|p| p.end_row <= row);
    if let Some(p) = parts.get(idx)
        && row >= p.start_row
        && row < p.end_row
    {
        *hint = idx;
        return Ok(idx);
    }
    Err(MsError::InvalidInput(format!(
        "row index {row} out of bounds for concatenated table parts"
    )))
}
