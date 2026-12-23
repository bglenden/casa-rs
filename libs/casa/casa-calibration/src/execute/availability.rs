// SPDX-License-Identifier: LGPL-3.0-or-later
//! Calibrater::correct2 skips unavailable SPWs, or only flags them in STRICT.

use super::*;
use staging::ApplyMutation;

/// Sorted unavailable row indices handled inline during a single-pass applycal
/// when `CORRECTED_DATA` is newly created from `DATA` across the entire MS.
pub(super) struct InlineUnavailable {
    sorted_rows: Vec<usize>,
    pub(super) strict: bool,
    pub(super) has_any_available: bool,
}

impl InlineUnavailable {
    pub(super) fn new(rows: &[ApplyRowPlan], strict: bool, total_selected: usize) -> Self {
        let mut sorted_rows: Vec<usize> = rows.iter().map(|row| row.row_index).collect();
        sorted_rows.sort_unstable();
        let has_any_available = sorted_rows.len() < total_selected;
        Self {
            sorted_rows,
            strict,
            has_any_available,
        }
    }

    #[inline]
    pub(super) fn contains(&self, row_index: usize) -> bool {
        self.sorted_rows.binary_search(&row_index).is_ok()
    }

    /// Fast batch check: returns `false` in O(log U) whenever an ascending
    /// batch's `[min, max]` row-index range contains no unavailable rows.
    pub(super) fn batch_has_any(&self, planned_rows: &[ApplyRowPlan]) -> bool {
        let (Some(first), Some(last)) = (planned_rows.first(), planned_rows.last()) else {
            return false;
        };
        if self.sorted_rows.is_empty() {
            return false;
        }
        let ascending = planned_rows
            .windows(2)
            .all(|pair| pair[0].row_index <= pair[1].row_index);
        if ascending {
            let start = self.sorted_rows.partition_point(|&r| r < first.row_index);
            if start >= self.sorted_rows.len() || self.sorted_rows[start] > last.row_index {
                return false;
            }
            let mut cursor = start;
            for row in planned_rows {
                while cursor < self.sorted_rows.len() && self.sorted_rows[cursor] < row.row_index {
                    cursor += 1;
                }
                if cursor >= self.sorted_rows.len() {
                    return false;
                }
                if self.sorted_rows[cursor] == row.row_index {
                    return true;
                }
            }
            false
        } else {
            planned_rows.iter().any(|row| self.contains(row.row_index))
        }
    }
}

pub(super) fn available(row: &ApplyRowPlan, plan: &ApplyPlan) -> bool {
    plan.calibration_tables
        .iter()
        .filter(|table| table.applies_to(row))
        .all(|table| table_available(row, table))
}

pub(super) fn table_spw_available(data_spw_id: i32, table: &ApplyCalibrationTablePlan) -> bool {
    table
        .spw_mapping
        .iter()
        .find(|mapping| mapping.data_spw_id == data_spw_id)
        .is_some_and(|mapping| {
            table
                .calibration_spectral_windows
                .iter()
                .any(|spw| spw.spw_id == mapping.calibration_spw_id)
        })
}

pub(super) fn table_available(row: &ApplyRowPlan, table: &ApplyCalibrationTablePlan) -> bool {
    table
        .unavailable_row_indices
        .binary_search(&row.row_index)
        .is_err()
        && table_spw_available(row.data_spw_id, table)
}

pub(super) fn execute(
    ms: &mut MeasurementSet,
    plan: ApplyPlan,
    input: ApplyInput<'_>,
    tracer: Option<&mut CalibrationPerfTracer>,
    mut mutation: ApplyMutation<'_, '_>,
    tool: Option<&mut ToolApplyExecution<'_>>,
) -> Result<(ApplyExecutionReport, ExecuteApplyPlanTraceSummary), ApplyExecutionError> {
    let start = Instant::now();
    let strict =
        tool.as_ref().is_some_and(|run| run.correction.strict) || plan.apply_mode.is_strict();
    let unavailable = plan
        .selected_rows
        .iter()
        .filter(|row| !available(row, &plan))
        .cloned()
        .collect::<Vec<_>>();
    if unavailable.is_empty() {
        return execute_apply_available(ms, plan, input, tracer, &mut mutation, tool, None, None);
    }
    // When newly creating `CORRECTED_DATA` across the entire MS from `DATA`
    // (full channels, non-tool, disk-backed), stream unavailable rows as
    // `DATA` passthrough (+ inline strict flagging, preserving existing
    // `WEIGHT`/`WEIGHT_SPECTRUM`) in a single pass so `full_overwrite` stays
    // true and avoids a full on-disk `DATA -> CORRECTED_DATA` pre-clone.
    let single_pass_passthrough = tool.is_none()
        && !input.use_row_cache
        && !crate::model_columns::has_column(ms, VisibilityDataColumn::CorrectedData)
        && plan.apply_mode.writes_corrected_data()
        && input.observed_column == VisibilityDataColumn::Data.name()
        && plan.selected_rows.len() == ms.row_count()
        && plan.channel_selections.is_empty();
    if single_pass_passthrough {
        let inline = InlineUnavailable::new(&unavailable, strict, plan.selected_rows.len());
        return execute_apply_available(
            ms,
            plan,
            input,
            tracer,
            &mut mutation,
            None,
            None,
            Some(&inline),
        );
    }
    let mut usable = plan.clone();
    usable.selected_rows.retain(|row| available(row, &plan));
    usable.selected_row_count = usable.selected_rows.len();
    let usable_count = usable.selected_row_count;
    // An empty mutation still initializes a newly requested CORRECTED_DATA
    // from DATA, as CASA's open(addcorr=True) does before checking availability.
    let (mut report, mut trace) =
        execute_apply_available(ms, usable, input, None, &mut mutation, tool, None, None)?;
    let flag_start = Instant::now();
    if strict {
        let (samples, rows) = flag_unavailable(ms, &plan, &unavailable, &mut mutation)?;
        report.flagged_sample_count += samples;
        report.flagged_row_count += rows;
        report.updated_row_count += unavailable.len();
    }
    let flag_ns = flag_start.elapsed().as_nanos() as u64;
    report.wrote_measurement_set =
        report.created_corrected_data_column || usable_count > 0 || strict;
    report.timings.row_writeback_ns += flag_ns;
    trace.row_writeback_ns += flag_ns;
    let total = start.elapsed().as_nanos() as u64;
    trace.execute_apply_plan_unattributed_ns +=
        total.saturating_sub(trace.execute_apply_plan_ns + flag_ns);
    trace.execute_apply_plan_ns = total;
    trace.selected_row_count = plan.selected_row_count;
    trace.updated_row_count = report.updated_row_count;
    trace.flagged_row_count = report.flagged_row_count;
    trace.flagged_sample_count = report.flagged_sample_count;
    report.plan = plan;
    if let Some(tracer) = tracer {
        tracer.emit_apply_plan_summary(&display_ms_path(ms), &report.plan, trace);
    }
    Ok((report, trace))
}

/// Publish earlier strict flags before a later group's correction can fail.
/// Keep the same MAIN lock and resolved row identities for the whole run.
pub(super) fn execute_strict_tool(
    ms: &mut MeasurementSet,
    mut plan: ApplyPlan,
    observed_column: &str,
    lock: &mut TableWriteLock,
    tool: &mut ToolApplyExecution<'_>,
) -> Result<(), ApplyExecutionError> {
    let mut chain = ApplyChain::load(ms, &plan, false)?;
    chain.arrange_for_tool(&plan, tool.correction.parang_terms, tool.additive);
    let ordered = rows_in_buffer_order(ms, std::mem::take(&mut plan.selected_rows))?
        .into_iter()
        .map(|row| (available(&row, &plan), row))
        .collect::<Vec<_>>();
    for group in ordered.chunk_by(|first, next| first.0 == next.0) {
        plan.selected_rows = group.iter().map(|(_, row)| row.clone()).collect();
        plan.selected_row_count = group.len();
        if !group[0].0 {
            flag_unavailable(
                ms,
                &plan,
                &plan.selected_rows,
                &mut ApplyMutation::Direct(Some(lock)),
            )?;
        } else if tool.correction.tableless_opacity {
            return Err(unresolved_opacity(ms));
        } else if plan.apply_mode == ApplyMode::Trial {
            for_each_apply_row(
                ms,
                &plan,
                observed_column,
                false,
                false,
                PreviewWeightSource::UnitFactors,
                Some(&mut *tool),
                |_, _| {},
            )?;
        } else {
            execute_apply_available(
                ms,
                plan.clone(),
                ApplyInput {
                    observed_column,
                    use_row_cache: true,
                },
                None,
                &mut ApplyMutation::Direct(Some(lock)),
                Some(&mut *tool),
                Some(&chain),
                None,
            )?;
        }
    }
    Ok(())
}

pub(super) fn rows_in_buffer_order(
    ms: &MeasurementSet,
    rows: Vec<ApplyRowPlan>,
) -> Result<Vec<ApplyRowPlan>, ApplyExecutionError> {
    Ok(buffer_ordered_rows(ms, rows)?
        .into_iter()
        .map(|(_, row)| row)
        .collect())
}

/// The explicit VI iterator sort columns identify a single visibility buffer.
type VisibilityBufferKey = (i32, i32, i32, i32, u64);

pub(super) fn buffer_ordered_rows(
    ms: &MeasurementSet,
    rows: Vec<ApplyRowPlan>,
) -> Result<Vec<(VisibilityBufferKey, ApplyRowPlan)>, ApplyExecutionError> {
    let mut ordered = rows
        .into_iter()
        .map(|row| {
            let array = get_i32(ms.main_table(), row.row_index, "ARRAY_ID")?;
            let key = (
                array,
                row.scan_number,
                row.field_id,
                row.data_desc_id,
                row.time_seconds.to_bits(),
            );
            Ok((key, row))
        })
        .collect::<Result<Vec<_>, ApplyExecutionError>>()?;
    ordered.sort_by(|(key_a, a), (key_b, b)| {
        (key_a.0, key_a.1, key_a.2, key_a.3)
            .cmp(&(key_b.0, key_b.1, key_b.2, key_b.3))
            .then_with(|| a.time_seconds.total_cmp(&b.time_seconds))
            .then_with(|| a.row_index.cmp(&b.row_index))
    });
    Ok(ordered)
}

/// Apply inline passthrough/strict-flag semantics to one unavailable row on the
/// unpacked `calculate()` fallback path.
pub(super) fn passthrough_unavailable_row(
    data: ArrayValue,
    original_flags: Option<ArrayValue>,
    preserved_weight: Option<ArrayValue>,
    preserved_weight_spectrum: Option<ArrayValue>,
    strict: bool,
) -> Result<(ExecutionRowResult, Option<ArrayValue>), ApplyExecutionError> {
    let (updated_flags, unchanged_flags, newly_flagged_samples, row_became_fully_flagged) =
        if strict {
            match original_flags {
                Some(ArrayValue::Bool(mut flags)) => {
                    let mut changed = 0usize;
                    for flag in &mut flags {
                        if !*flag {
                            changed += 1;
                            *flag = true;
                        }
                    }
                    let full = changed > 0 && flags.iter().all(|&f| f);
                    (Some(ArrayValue::Bool(flags)), None, changed, full)
                }
                Some(other) => {
                    return Err(ApplyExecutionError::UnsupportedParameterShape {
                        path: "<measurement-set FLAG>".into(),
                        shape: other.shape().to_vec(),
                    });
                }
                None => (None, None, 0, false),
            }
        } else {
            (None, original_flags, 0, false)
        };
    Ok((
        ExecutionRowResult {
            corrected_data: data,
            updated_flags,
            updated_weight: preserved_weight,
            updated_weight_spectrum: preserved_weight_spectrum,
            newly_flagged_samples,
            row_became_fully_flagged,
        },
        unchanged_flags,
    ))
}

fn max_flag_elements(
    ms: &MeasurementSet,
    rows: &[ApplyRowPlan],
    cancellation: Option<&Cancellation>,
    table_error: impl Fn(TableError) -> ApplyExecutionError,
) -> Result<usize, ApplyExecutionError> {
    if let Some(hist) = ms
        .main_table()
        .tiled_2d_shape_histogram("FLAG")
        .map_err(&table_error)?
    {
        return Ok(hist
            .iter()
            .map(|([corr, chan], _)| corr.saturating_mul(*chan))
            .max()
            .unwrap_or(0));
    }
    let column = ms
        .main_table()
        .column_accessor("FLAG")
        .map_err(&table_error)?;
    let mut maximum = 0usize;
    for chunk in rows.chunks(8192) {
        staging::check(cancellation)?;
        let indices: Vec<usize> = chunk.iter().map(|row| row.row_index).collect();
        let shapes = column
            .array_shapes_uncached(&indices)
            .map_err(&table_error)?;
        for shape in shapes {
            let shape = shape.ok_or_else(|| ApplyExecutionError::UnsupportedParameterShape {
                path: "<measurement-set FLAG>".into(),
                shape: vec![],
            })?;
            if shape.len() != 2 {
                return Err(ApplyExecutionError::UnsupportedParameterShape {
                    path: "<measurement-set FLAG>".into(),
                    shape,
                });
            }
            maximum = maximum.max(shape[0].saturating_mul(shape[1]));
        }
    }
    Ok(maximum)
}

#[inline]
fn count_set_bits(row_slice: &[u8], cell_elems: usize) -> usize {
    let full = cell_elems / 8;
    let rem = cell_elems % 8;
    let mut ones = 0usize;
    let (chunks, tail) = row_slice[..full].as_chunks::<8>();
    for chunk in chunks {
        ones += u64::from_ne_bytes(*chunk).count_ones() as usize;
    }
    for &byte in tail {
        ones += byte.count_ones() as usize;
    }
    if rem != 0 {
        let mask = (1u8 << rem) - 1;
        ones += (row_slice[full] & mask).count_ones() as usize;
    }
    ones
}

fn flag_unavailable_packed_batch(
    packed: casa_tables::PackedBoolBits2D,
    plan: &ApplyPlan,
    batch: &[ApplyRowPlan],
) -> Result<(MeasurementSetMutationColumnValues, usize, usize), ApplyExecutionError> {
    let [n_corr, n_chan, n_rows] = packed.shape();
    let cell_elems = n_corr.saturating_mul(n_chan);
    let row_bytes = packed.row_bytes();
    let has_chan_sel = batch
        .iter()
        .any(|row| plan.channel_selections.contains_key(&row.data_spw_id));
    if !has_chan_sel {
        let mut samples = 0usize;
        let mut fully_flagged = 0usize;
        for slot in 0..n_rows {
            let row_changed = cell_elems - count_set_bits(packed.row(slot), cell_elems);
            samples += row_changed;
            fully_flagged += usize::from(row_changed > 0);
        }
        let values = if samples == 0 {
            MeasurementSetMutationColumnValues::Unchanged
        } else {
            MeasurementSetMutationColumnValues::BoolConstant {
                cell_shape: [n_corr, n_chan],
                value: true,
                row_count: n_rows,
            }
        };
        return Ok((values, samples, fully_flagged));
    }

    let mut bytes = packed.into_bytes();
    let mut samples = 0usize;
    let mut fully_flagged = 0usize;
    for (slot, row) in batch.iter().enumerate() {
        let row_slice = &mut bytes[slot * row_bytes..(slot + 1) * row_bytes];
        let mut changed = 0usize;
        if let Some(selection) = plan.channel_selections.get(&row.data_spw_id) {
            for &channel in &selection.indices {
                if channel >= n_chan {
                    return Err(ApplyExecutionError::UnsupportedParameterShape {
                        path: "<measurement-set FLAG>".into(),
                        shape: vec![n_corr, n_chan],
                    });
                }
                let base = channel * n_corr;
                for corr in 0..n_corr {
                    let bit = base + corr;
                    let byte = &mut row_slice[bit / 8];
                    let mask = 1u8 << (bit % 8);
                    if (*byte & mask) == 0 {
                        *byte |= mask;
                        changed += 1;
                    }
                }
            }
        } else {
            changed = cell_elems - count_set_bits(row_slice, cell_elems);
            if changed > 0 {
                let full = cell_elems / 8;
                row_slice[..full].fill(0xFF);
                let rem = cell_elems % 8;
                if rem != 0 {
                    row_slice[full] |= (1u8 << rem) - 1;
                }
            }
        }
        samples += changed;
        if changed > 0 && count_set_bits(row_slice, cell_elems) == cell_elems {
            fully_flagged += 1;
        }
    }
    let values = if samples == 0 {
        MeasurementSetMutationColumnValues::Unchanged
    } else {
        MeasurementSetMutationColumnValues::BoolPackedGrid {
            cell_shape: [n_corr, n_chan],
            row_bytes,
            bytes: Arc::new(bytes),
        }
    };
    Ok((values, samples, fully_flagged))
}

fn flag_unavailable(
    ms: &mut MeasurementSet,
    plan: &ApplyPlan,
    rows: &[ApplyRowPlan],
    mutation: &mut ApplyMutation<'_, '_>,
) -> Result<(usize, usize), ApplyExecutionError> {
    let path = display_ms_path(ms);
    let table_error = |source| ApplyExecutionError::MutateMeasurementSet {
        path: path.clone(),
        source: MsError::from(source),
    };
    let write_error =
        |source: casa_ms::MeasurementSetWriteError| ApplyExecutionError::MutateMeasurementSet {
            path: path.clone(),
            source: MsError::InvalidInput(source.to_string()),
        };
    let maximum = max_flag_elements(ms, rows, mutation.cancellation(), table_error)?;
    let write_plan = MeasurementSetWritePlan::selected_row_mutation(
        rows.iter().map(|row| row.row_index).collect(),
        vec![MeasurementSetWriteColumnPlan {
            name: "FLAG".into(),
            bytes_per_row: maximum,
            mode: MeasurementSetColumnWriteMode::Replace,
            storage_manager: MeasurementSetColumnStorage::Persisted,
            tile_shape: None,
            create_source_column: None,
        }],
        MeasurementSetWriteResources::from_system_memory(2).map_err(write_error)?,
    )
    .map_err(write_error)?;
    let uncached = mutation.is_staged();
    mutation.write(ms, write_plan, write_error, |writer, ms| {
        let (mut samples, mut fully_flagged) = (0, 0);
        for (batch_index, batch) in rows.chunks(writer.batch_rows()).enumerate() {
            writer.begin(batch_index)?;
            let indices = batch.iter().map(|row| row.row_index).collect::<Vec<_>>();
            if uncached
                && let Some(packed) = ms
                    .main_table()
                    .column_accessor("FLAG")
                    .and_then(|column| column.read_packed_bool_bits_uncached(&indices))
                    .map_err(table_error)?
            {
                let (values, batch_samples, batch_full) =
                    flag_unavailable_packed_batch(packed, plan, batch)?;
                samples += batch_samples;
                fully_flagged += batch_full;
                writer.write(
                    ms,
                    MeasurementSetMutationBatch {
                        row_indices: indices,
                        columns: vec![MeasurementSetMutationColumnBatch {
                            name: "FLAG".into(),
                            values,
                        }],
                    },
                    batch_index,
                )?;
                continue;
            }
            let values = ms
                .main_table()
                .column_accessor("FLAG")
                .and_then(|column| {
                    if uncached {
                        column.array_cells_owned_uncached(&indices)
                    } else {
                        column.array_cells_owned(&indices)
                    }
                })
                .map_err(table_error)?;
            let mut output = Vec::with_capacity(batch.len());
            let mut batch_changed = 0usize;
            for (row, value) in batch.iter().zip(values) {
                let value = required_prefetched_array(value, row.row_index, "FLAG", &path)?;
                let ArrayValue::Bool(mut flags) = value else {
                    return Err(ApplyExecutionError::UnsupportedParameterShape {
                        path: "<measurement-set FLAG>".into(),
                        shape: value.shape().to_vec(),
                    });
                };
                let mut changed = 0;
                if let Some(selection) = plan.channel_selections.get(&row.data_spw_id) {
                    for &channel in &selection.indices {
                        if channel >= flags.shape()[1] {
                            return Err(ApplyExecutionError::UnsupportedParameterShape {
                                path: "<measurement-set FLAG>".into(),
                                shape: flags.shape().to_vec(),
                            });
                        }
                        for flag in flags.index_axis_mut(ndarray::Axis(1), channel) {
                            if !*flag {
                                changed += 1;
                            }
                            *flag = true;
                        }
                    }
                } else {
                    for flag in &mut flags {
                        if !*flag {
                            changed += 1;
                        }
                        *flag = true;
                    }
                }
                batch_changed += changed;
                samples += changed;
                fully_flagged += usize::from(changed > 0 && flags.iter().all(|flag| *flag));
                output.push(ArrayValue::Bool(flags));
            }
            let col_values = if batch_changed == 0 {
                MeasurementSetMutationColumnValues::Unchanged
            } else {
                MeasurementSetMutationColumnValues::Arrays(output)
            };
            writer.write(
                ms,
                MeasurementSetMutationBatch {
                    row_indices: indices,
                    columns: vec![MeasurementSetMutationColumnBatch {
                        name: "FLAG".into(),
                        values: col_values,
                    }],
                },
                batch_index,
            )?;
        }
        Ok((samples, fully_flagged))
    })
}
