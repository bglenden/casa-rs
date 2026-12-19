// SPDX-License-Identifier: LGPL-3.0-or-later
//! Estimate visibility weights from the scatter within baseline and data bins.

mod channels;
mod classic;
mod compute;
mod grouping;
mod legacy;
mod observation;
mod output;
mod robust;
mod storage;
#[cfg(test)]
mod tests;

pub use observation::estimate_statwt_msv4;

use std::collections::BTreeMap;
use std::path::PathBuf;

use casa_core::quanta::{Quantity, Unit};
use casa_core::{ArrayValue, Complex32, ScalarValue, Value};
use casa_ms::{MsError, MsResult, ResolvedMsSelectionRow};
use casa_tables::{Table, TableWriteLock};
use ndarray::ArrayD;
use rayon::prelude::*;

use channels::Channels;
use classic::Moments;
use compute::{RowUpdate, SampleBatch, Samples, add_summary, estimate_variances};
use grouping::Group;
pub use legacy::{LegacyStatWtOptions, reweight_legacy};
pub use robust::StatWtAlgorithm;
pub use storage::StatWtMs;

use crate::solve::grouping::{VisibilityModels, correlation_types_for_ddid};

/// Main-table data column contributing samples to a classical weight estimate.
#[derive(Clone, Copy)]
pub enum StatWtDataColumn {
    /// Read the input visibilities from DATA.
    Data,
    /// Read the calibrated visibilities from CORRECTED_DATA.
    Corrected,
    /// Subtract MODEL_DATA from DATA.
    ResidualData,
    /// Subtract MODEL_DATA from CORRECTED_DATA.
    ResidualCorrected,
}

impl StatWtDataColumn {
    /// Interpret the case-insensitive CASA data-column selector.
    pub fn parse(value: &str) -> MsResult<Self> {
        let value = value.to_ascii_lowercase();
        if value.starts_with('d') {
            Ok(Self::Data)
        } else if value.starts_with('c') {
            Ok(Self::Corrected)
        } else if value.starts_with("residual_") {
            Ok(Self::ResidualData)
        } else if value.starts_with("residual") {
            Ok(Self::ResidualCorrected)
        } else {
            Err(MsError::InvalidInput(format!(
                "unknown statwt data column {value:?}"
            )))
        }
    }

    fn visibility_column(self) -> &'static str {
        match self {
            Self::Data | Self::ResidualData => "DATA",
            Self::Corrected | Self::ResidualCorrected => "CORRECTED_DATA",
        }
    }

    fn residual(self) -> bool {
        matches!(self, Self::ResidualData | Self::ResidualCorrected)
    }

    fn raw(self) -> bool {
        matches!(self, Self::Data | Self::ResidualData)
    }
}

/// How the task sets the width of a statistical time bin.
#[derive(Clone, Copy)]
pub enum StatWtTimeBin {
    /// Count distinct timestamps in the selected time series.
    Timestamps(usize),
    /// Bin using the elapsed time in seconds.
    Seconds(f64),
}

impl StatWtTimeBin {
    /// Read a positive duration with time units.
    pub fn duration(value: &str) -> MsResult<Self> {
        physical_width(value, "s", "timebin").map(Self::Seconds)
    }
}

/// Boundaries and correlations to combine within a time bin.
#[derive(Clone, Copy, Default)]
pub struct StatWtCombine {
    /// Combine all visibility correlations.
    pub correlations: bool,
    /// Cross scan boundaries.
    pub scans: bool,
    /// Cross observational state boundaries.
    pub states: bool,
    /// Cross field boundaries.
    pub fields: bool,
}

impl StatWtCombine {
    /// Parse the CASA combination selector.
    pub fn parse(value: &str) -> Self {
        let folded = value.to_ascii_lowercase();
        Self {
            correlations: value.contains("corr"),
            scans: folded.contains("scan"),
            states: folded.contains("state"),
            fields: folded.contains("field"),
        }
    }
}

/// How channels within a spectral window contribute to each estimate.
#[derive(Clone, Copy)]
pub enum StatWtChannelBin {
    /// One bin spans the spectral window.
    Window,
    /// Bin a fixed count of adjacent channels.
    Channels(usize),
    /// Bin channels up to a frequency difference from the first channel.
    Hertz(f64),
}

impl StatWtChannelBin {
    /// Read the all-channel marker or a positive quantity with frequency units.
    pub fn parse(value: &str) -> MsResult<Self> {
        if value == "spw" {
            Ok(Self::Window)
        } else {
            physical_width(value, "Hz", "chanbin").map(Self::Hertz)
        }
    }
}

fn physical_width(value: &str, unit: &str, argument: &str) -> MsResult<f64> {
    let invalid = || MsError::InvalidInput(format!("invalid statwt {argument} {value:?}"));
    let unit = Unit::new(unit).expect("known unit");
    let quantity: Quantity = value.parse().map_err(|_| invalid())?;
    let width = quantity.get_value_in(&unit).map_err(|_| invalid())?;
    if width <= 0.0 || !width.is_finite() {
        return Err(invalid());
    }
    Ok(width)
}

/// Options for visibility weight estimation.
#[derive(Clone)]
pub struct StatWtOptions {
    /// The main-table data to estimate weights from.
    pub data_column: StatWtDataColumn,
    /// Estimate classical moments or use a robust algorithm.
    pub algorithm: StatWtAlgorithm,
    /// The minimum number of unflagged samples in a bin.
    pub minimum_samples: usize,
    /// Combine correlations or data across selected boundaries.
    pub combine: StatWtCombine,
    /// The number of timestamps or seconds per time bin.
    pub time_bin: StatWtTimeBin,
    /// Use a centered window for each timestamp.
    pub sliding: bool,
    /// Channel bins used to estimate and apply each weight.
    pub channel_bin: StatWtChannelBin,
    /// CASA spectral-window and channel expression restricting the fit.
    pub fit_spw: String,
    /// Use the complement of the fit channel selection within named windows.
    pub exclude_channels: bool,
    /// Optional inclusive bounds on acceptable weights.
    pub weight_range: Option<[f64; 2]>,
}

/// Interpret CASA's optional inclusive `wtrange`.
pub fn statwt_weight_range(bounds: &[f64]) -> MsResult<Option<[f64; 2]>> {
    match bounds {
        [] => Ok(None),
        &[left, right] if left >= 0.0 && right >= 0.0 && left != right => {
            Ok(Some([left.min(right), left.max(right)]))
        }
        _ => Err(MsError::InvalidInput(
            "wtrange requires two distinct nonnegative bounds".into(),
        )),
    }
}

/// Statistical summary of the estimated weights over previously unflagged data.
#[derive(Clone, Copy, Debug, PartialEq, serde::Serialize)]
pub struct StatWtSummary {
    /// Mean of the estimated weights, including zeros for insufficient samples.
    pub mean: f64,
    /// Sample variance of the estimated weights.
    pub variance: f64,
}

/// Estimate scalar and spectral weights in block or sliding time bins.
///
/// The caller supplies the MeasurementSet selection held by either the task
/// or the existing MS tool. Pass a MAIN write lock to persist weights and
/// flags. Without a write lock this reports the same statistics in preview.
pub fn estimate_statwt(
    ms: &mut StatWtMs,
    selection: &[ResolvedMsSelectionRow],
    options: &StatWtOptions,
    locks: Option<&mut BTreeMap<PathBuf, TableWriteLock>>,
) -> MsResult<StatWtSummary> {
    estimate_in_batches(ms, selection, options, locks, casa_ms::TARGET_BATCH_BYTES)
}

/// Run [`estimate_statwt`] with read batches of at most `batch_bytes`
/// projected sample bytes.
fn estimate_in_batches(
    ms: &mut StatWtMs,
    selection: &[ResolvedMsSelectionRow],
    options: &StatWtOptions,
    mut locks: Option<&mut BTreeMap<PathBuf, TableWriteLock>>,
    batch_bytes: usize,
) -> MsResult<StatWtSummary> {
    if selection.is_empty() {
        return Err(MsError::InvalidInput(
            "MeasurementSet has zero selected rows".into(),
        ));
    }
    if options.minimum_samples < 2 {
        return Err(MsError::InvalidInput("minsamp must be at least 2".into()));
    }
    if matches!(options.time_bin, StatWtTimeBin::Timestamps(0))
        || matches!(options.time_bin, StatWtTimeBin::Seconds(value) if value <= 0.0 || !value.is_finite())
    {
        return Err(MsError::InvalidInput(
            "statwt time bin must be positive".into(),
        ));
    }
    if matches!(options.channel_bin, StatWtChannelBin::Channels(0))
        || matches!(options.channel_bin, StatWtChannelBin::Hertz(value) if value <= 0.0 || !value.is_finite())
    {
        return Err(MsError::InvalidInput(
            "statwt channel bin must be positive".into(),
        ));
    }
    let channel_plans = channels::prepare(ms.metadata(), selection, options)?;
    let models = options
        .data_column
        .residual()
        .then(|| ms.models(selection))
        .transpose()?;
    let groups = grouping::groups(
        ms,
        selection,
        options.combine,
        options.time_bin,
        options.sliding,
    )?;
    let output = ms.output(selection, options, locks.as_deref_mut())?;
    let columns = output.columns();
    let polarizations = ms.metadata().polarization()?;
    let correlation_count = (0..polarizations.row_count())
        .map(|row| polarizations.num_corr(row).map(|count| count as usize))
        .collect::<MsResult<Vec<_>>>()?;
    let cell_bytes =
        size_of::<Complex32>() * (1 + usize::from(models.is_some())) + size_of::<bool>();
    let persist = locks.is_some();
    let effective_batch_bytes = if output.spectral {
        (batch_bytes / 2).max(1)
    } else {
        batch_bytes
    };
    let mut summary = Moments::default();
    let mut unsaved = Vec::new();
    let mut remaining = groups.as_slice();
    // Memory counting law, with B = `batch_bytes` (TARGET_BATCH_BYTES = 32 MiB
    // in production) and cells = channels x correlations per row:
    // - Each batch holds at most MAX_BATCH_ROWS rows and, unless one group is
    //   larger, projects at most B_eff: 128 + cells x cell_bytes per row
    //   (cell_bytes >= 9 for Complex32 DATA + bool FLAG, or 17 with MODEL_DATA),
    //   where B_eff = B for scalar output and B_eff = B / 2 for spectral output.
    // - Packed reads issue one coalesced uncached read per column directly
    //   into a single flat buffer (no concat copy and no duplicate tile reads),
    //   and any MODEL_DATA buffer is subtracted in-place and dropped before
    //   returning, so retained samples never exceed B_eff.
    // - Non-spectral output retains <= B of packed samples for batch N+1,
    //   <= B / 9 of changed FLAG updates (typically ~0) plus scalar weights
    //   within the 128-byte row allowance, and <= B / 9 of unsaved batch N
    //   updates being saved concurrently: peak <= 1.3 B <= 2 B.
    // - Spectral output retains <= 0.5 B of packed samples, <= 0.5 B of
    //   spectral + changed FLAG updates, <= 0.45 B of 8-byte summary terms,
    //   and <= 0.5 B of batch N updates being saved concurrently: peak
    //   <= 1.95 B <= 2 B.
    while !remaining.is_empty() {
        let count = batch_len(
            remaining,
            &channel_plans,
            &correlation_count,
            cell_bytes,
            effective_batch_bytes,
        )?;
        let (batch, rest) = remaining.split_at(count);
        remaining = rest;
        let samples = read_samples(
            ms,
            options.data_column,
            models.as_deref(),
            batch,
            &channel_plans,
            &correlation_count,
        )?;
        let mut saving = std::mem::take(&mut unsaved);
        let mut evaluated = None;
        // Save the previous batch on this thread while the pool evaluates
        // this one; the table is never read and written at the same time.
        let saved = rayon::in_place_scope(|scope| {
            scope.spawn(|_| {
                evaluated = Some(compute::evaluate_batch(
                    batch,
                    &samples,
                    &channel_plans,
                    &output,
                    options,
                    persist,
                ));
            });
            match locks.as_deref_mut() {
                Some(locks) => ms.persist(&columns, &mut saving, locks),
                None => Ok(()),
            }
        });
        saved?;
        for outcome in evaluated.expect("evaluated batch")? {
            for (weight, count) in outcome.terms {
                summary.add_repeated(f64::from(weight), count as usize);
            }
            unsaved.extend(outcome.updates);
        }
    }
    if let Some(locks) = locks {
        ms.persist(&columns, &mut unsaved, locks)?;
    }
    Ok(StatWtSummary {
        mean: summary.mean(),
        variance: summary.sample_variance(),
    })
}

/// Bound on the rows written by one save, which keeps per-row table
/// bookkeeping bounded for narrow cells.
const MAX_BATCH_ROWS: usize = 65_536;

/// Count the leading groups that form the next read batch.
fn batch_len(
    groups: &[Group<'_>],
    channel_plans: &BTreeMap<i32, Channels>,
    correlation_count: &[usize],
    cell_bytes: usize,
    limit: usize,
) -> MsResult<usize> {
    let mut bytes = 0_usize;
    let mut rows = 0;
    let mut count = 0;
    for group in groups {
        let row = group.rows[0];
        let channels = channel_plans[&row.spectral_window_id].fit.len();
        let correlations = correlation_count
            .get(row.polarization_id as usize)
            .copied()
            .ok_or_else(|| MsError::InvalidInput("invalid POLARIZATION_ID".into()))?;
        let group_bytes = group
            .rows
            .len()
            .saturating_mul(128 + channels * correlations * cell_bytes);
        if count > 0
            && (bytes.saturating_add(group_bytes) > limit
                || rows + group.rows.len() > MAX_BATCH_ROWS)
        {
            break;
        }
        bytes = bytes.saturating_add(group_bytes);
        rows += group.rows.len();
        count += 1;
    }
    Ok(count)
}

fn try_patch_float32_column(
    table: &mut Table,
    column: &str,
    rows: &[usize],
    pending: &[RowUpdate],
    slot: usize,
    lock: &mut TableWriteLock,
) -> MsResult<bool> {
    let Some(ArrayValue::Float32(first)) = pending.first().map(|u| &u.values[slot]) else {
        return Ok(false);
    };
    if let Some(shape) = crate::execute::fortran_2d_shape(first) {
        if !pending.iter().all(|u| {
            matches!(&u.values[slot], ArrayValue::Float32(a) if crate::execute::fortran_2d_shape(a) == Some(shape))
        }) {
            return Ok(false);
        }
        let mut packed = Vec::with_capacity(pending.len() * shape[0] * shape[1]);
        for update in pending {
            if let ArrayValue::Float32(a) = &update.values[slot] {
                packed.extend_from_slice(a.as_slice_memory_order().expect("checked slice"));
            }
        }
        let applied = table
            .prepare_patch()?
            .using_write_lock(Some(lock))
            .patch_tiled_float32_rows(column, rows, shape, &packed)?;
        if applied {
            lock.record_write();
        }
        return Ok(applied);
    }
    if let &[len] = first.shape()
        && len > 0
        && pending.iter().all(|u| {
            matches!(&u.values[slot], ArrayValue::Float32(a) if a.shape() == [len] && a.as_slice_memory_order().is_some())
        })
    {
        let mut packed = Vec::with_capacity(pending.len() * len);
        for update in pending {
            if let ArrayValue::Float32(a) = &update.values[slot] {
                packed.extend_from_slice(a.as_slice_memory_order().expect("checked slice"));
            }
        }
        let applied = table
            .prepare_patch()?
            .using_write_lock(Some(lock))
            .patch_tiled_float32_vec1d_rows(column, rows, len, &packed)?;
        if applied {
            lock.record_write();
        }
        return Ok(applied);
    }
    Ok(false)
}

fn try_patch_bool_column<'a>(
    table: &mut Table,
    column: &str,
    rows: &[usize],
    values: impl Iterator<Item = &'a ArrayValue> + Clone,
    count: usize,
    lock: &mut TableWriteLock,
) -> MsResult<bool> {
    let Some(ArrayValue::Bool(first)) = values.clone().next() else {
        return Ok(false);
    };
    let Some(shape) = crate::execute::fortran_2d_shape(first) else {
        return Ok(false);
    };
    if !values.clone().all(
        |v| matches!(v, ArrayValue::Bool(a) if crate::execute::fortran_2d_shape(a) == Some(shape)),
    ) {
        return Ok(false);
    }
    let mut packed = Vec::with_capacity(count * shape[0] * shape[1]);
    for value in values {
        if let ArrayValue::Bool(a) = value {
            packed.extend_from_slice(a.as_slice_memory_order().expect("checked slice"));
        }
    }
    let applied = table
        .prepare_patch()?
        .using_write_lock(Some(lock))
        .patch_tiled_bool_rows(column, rows, shape, &packed)?;
    if applied {
        lock.record_write();
    }
    Ok(applied)
}

fn persist_updates(
    table: &mut Table,
    weight_columns: &[&str],
    pending: &mut Vec<RowUpdate>,
    lock: &mut TableWriteLock,
) -> MsResult<()> {
    if pending.is_empty() {
        return Ok(());
    }
    let total = pending.len();
    let flag_count = pending.iter().filter(|u| u.flags.is_some()).count();
    let flag_row_count = pending.iter().filter(|u| u.row_flagged.is_some()).count();
    let inline_flag = flag_count == total;
    let inline_flag_row = flag_row_count == total;
    let rows: Vec<_> = pending.iter().map(|update| update.row).collect();

    let mut fallback_weight_slots = Vec::new();
    for (slot, &column) in weight_columns.iter().enumerate() {
        if !try_patch_float32_column(table, column, &rows, pending, slot, lock)? {
            fallback_weight_slots.push((slot, column));
        }
    }
    let mut patched_inline_flag = false;
    if inline_flag {
        patched_inline_flag = try_patch_bool_column(
            table,
            "FLAG",
            &rows,
            pending.iter().filter_map(|u| u.flags.as_ref()),
            total,
            lock,
        )?;
    }

    let write_fallback_flag = inline_flag && !patched_inline_flag;
    let mut main_columns: Vec<&str> = fallback_weight_slots.iter().map(|&(_, c)| c).collect();
    if write_fallback_flag {
        main_columns.push("FLAG");
    }
    if inline_flag_row {
        main_columns.push("FLAG_ROW");
    }

    let mut extra_flags = Vec::with_capacity(if inline_flag { 0 } else { flag_count });
    let mut extra_flag_rows = Vec::with_capacity(if inline_flag_row { 0 } else { flag_row_count });
    if !main_columns.is_empty() {
        for &(_, column) in &fallback_weight_slots {
            table.reserve_array_cell_updates(column, total);
        }
        if write_fallback_flag {
            table.reserve_array_cell_updates("FLAG", total);
        }
        let mut writer = table.row_accessor_mut().prepare(&main_columns)?;
        let flag_slot = write_fallback_flag.then_some(fallback_weight_slots.len());
        let flag_row_slot = inline_flag_row
            .then_some(fallback_weight_slots.len() + usize::from(write_fallback_flag));
        for update in pending.drain(..) {
            writer.seek(update.row)?;
            let mut vals = update.values;
            for (dst_slot, &(src_slot, _)) in fallback_weight_slots.iter().enumerate() {
                let value = std::mem::replace(
                    &mut vals[src_slot],
                    ArrayValue::Bool(ndarray::ArrayD::from_elem(ndarray::IxDyn(&[0]), false)),
                );
                writer.set_value_at(dst_slot, Value::Array(value))?;
            }
            if let Some(flags) = update.flags {
                if let Some(slot) = flag_slot {
                    writer.set_value_at(slot, Value::Array(flags))?;
                } else if !patched_inline_flag {
                    extra_flags.push((update.row, flags));
                }
            }
            if let Some(row_flagged) = update.row_flagged {
                if let Some(slot) = flag_row_slot {
                    writer.set_value_at(slot, Value::Scalar(ScalarValue::Bool(row_flagged)))?;
                } else {
                    extra_flag_rows.push((update.row, row_flagged));
                }
            }
        }
        writer.flush()?;
        drop(writer);
        save_and_discard(table, &main_columns, &rows, lock)?;
    } else {
        for update in pending.drain(..) {
            if !patched_inline_flag && let Some(flags) = update.flags {
                extra_flags.push((update.row, flags));
            }
            if let Some(row_flagged) = update.row_flagged {
                extra_flag_rows.push((update.row, row_flagged));
            }
        }
    }

    if !extra_flags.is_empty() {
        let flag_rows: Vec<_> = extra_flags.iter().map(|(row, _)| *row).collect();
        if try_patch_bool_column(
            table,
            "FLAG",
            &flag_rows,
            extra_flags.iter().map(|(_, v)| v),
            extra_flags.len(),
            lock,
        )? {
            extra_flags.clear();
        }
    }

    if !extra_flags.is_empty()
        && extra_flags.len() == extra_flag_rows.len()
        && extra_flags
            .iter()
            .zip(&extra_flag_rows)
            .all(|((a, _), (b, _))| a == b)
    {
        let flag_rows: Vec<_> = extra_flags.iter().map(|(row, _)| *row).collect();
        table.reserve_array_cell_updates("FLAG", extra_flags.len());
        let cols = ["FLAG", "FLAG_ROW"];
        let mut writer = table.row_accessor_mut().prepare(&cols)?;
        for ((row, flags), (_, row_flagged)) in extra_flags.into_iter().zip(extra_flag_rows) {
            writer.seek(row)?;
            writer.set_value_at(0, Value::Array(flags))?;
            writer.set_value_at(1, Value::Scalar(ScalarValue::Bool(row_flagged)))?;
        }
        writer.flush()?;
        drop(writer);
        save_and_discard(table, &cols, &flag_rows, lock)?;
        return Ok(());
    }
    if !extra_flags.is_empty() {
        let flag_rows: Vec<_> = extra_flags.iter().map(|(row, _)| *row).collect();
        table.reserve_array_cell_updates("FLAG", extra_flags.len());
        let cols = ["FLAG"];
        let mut writer = table.row_accessor_mut().prepare(&cols)?;
        for (row, flags) in extra_flags {
            writer.seek(row)?;
            writer.set_value_at(0, Value::Array(flags))?;
        }
        writer.flush()?;
        drop(writer);
        save_and_discard(table, &cols, &flag_rows, lock)?;
    }
    if !extra_flag_rows.is_empty() {
        let flag_row_indices: Vec<_> = extra_flag_rows.iter().map(|(row, _)| *row).collect();
        let cols = ["FLAG_ROW"];
        let mut writer = table.row_accessor_mut().prepare(&cols)?;
        for (row, row_flagged) in extra_flag_rows {
            writer.seek(row)?;
            writer.set_value_at(0, Value::Scalar(ScalarValue::Bool(row_flagged)))?;
        }
        writer.flush()?;
        drop(writer);
        save_and_discard(table, &cols, &flag_row_indices, lock)?;
    }
    Ok(())
}

fn save_and_discard(
    table: &mut Table,
    columns: &[&str],
    rows: &[usize],
    lock: &mut TableWriteLock,
) -> MsResult<()> {
    lock.record_write();
    table
        .prepare_patch()?
        .using_write_lock(Some(lock))
        .save_selected_rows(columns, rows)?;
    table.discard_persisted_cell_updates(columns, rows);
    Ok(())
}

fn read_samples(
    ms: &StatWtMs,
    column: StatWtDataColumn,
    models: Option<&[VisibilityModels]>,
    batch: &[Group<'_>],
    channel_plans: &BTreeMap<i32, Channels>,
    correlation_count: &[usize],
) -> MsResult<SampleBatch> {
    let integration = batch
        .iter()
        .flat_map(|group| group.rows.iter().copied())
        .collect::<Vec<_>>();
    let indices = integration
        .iter()
        .map(|row| row.row_index)
        .collect::<Vec<_>>();
    let read_model = models.is_some_and(|models| {
        integration
            .iter()
            .any(|row| models[ms.by_row(row.row_index).0].reads_column(row.field_id))
    });
    let all_read_model = models.is_none_or(|models| {
        integration
            .iter()
            .all(|row| models[ms.by_row(row.row_index).0].reads_column(row.field_id))
    });
    if ms.is_single_part()
        && all_read_model
        && let Some(shape) = uniform_batch_shape(batch, channel_plans, correlation_count)
        && let Some(packed) =
            read_packed_samples(ms, column.visibility_column(), read_model, &indices, shape)?
    {
        return Ok(packed);
    }
    read_samples_per_row(ms, column, models, &integration, &indices, read_model)
}

fn uniform_batch_shape(
    batch: &[Group<'_>],
    channel_plans: &BTreeMap<i32, Channels>,
    correlation_count: &[usize],
) -> Option<[usize; 2]> {
    let first = batch.first()?.rows.first()?;
    let shape = [
        *correlation_count.get(first.polarization_id as usize)?,
        channel_plans.get(&first.spectral_window_id)?.fit.len(),
    ];
    if shape[0] == 0 || shape[1] == 0 {
        return None;
    }
    for group in &batch[1..] {
        let row = group.rows[0];
        let correlations = *correlation_count.get(row.polarization_id as usize)?;
        let channels = channel_plans.get(&row.spectral_window_id)?.fit.len();
        if [correlations, channels] != shape {
            return None;
        }
    }
    Some(shape)
}

fn read_packed_samples(
    ms: &StatWtMs,
    data_column: &str,
    read_model: bool,
    rows: &[usize],
    shape: [usize; 2],
) -> MsResult<Option<SampleBatch>> {
    let expected = [shape[0], shape[1], rows.len()];
    // Issue one coalesced packed read per column concurrently (distinct TSM
    // files, zero duplicate tile reads, zero concatenation buffer).
    let (data_and_model, flags) = rayon::join(
        || -> MsResult<Option<Vec<Complex32>>> {
            let (data, model) = if read_model {
                rayon::join(
                    || ms.packed_2d_cells(data_column, rows),
                    || ms.packed_2d_cells("MODEL_DATA", rows),
                )
            } else {
                (ms.packed_2d_cells(data_column, rows), Ok(None))
            };
            let Some(ArrayValue::Complex32(data)) = data? else {
                return Ok(None);
            };
            let Some(mut values) = into_packed_vec(data, expected) else {
                return Ok(None);
            };
            if read_model {
                let Some(ArrayValue::Complex32(model)) = model? else {
                    return Ok(None);
                };
                let Some(model) = into_packed_vec(model, expected) else {
                    return Ok(None);
                };
                let chunk = values
                    .len()
                    .div_ceil(rayon::current_num_threads().max(1))
                    .max(4096);
                values
                    .par_chunks_mut(chunk)
                    .zip(model.par_chunks(chunk))
                    .for_each(|(dst, src)| {
                        for (value, &m) in dst.iter_mut().zip(src) {
                            *value -= m;
                        }
                    });
            }
            Ok(Some(values))
        },
        || -> MsResult<Option<Vec<bool>>> {
            let Some(ArrayValue::Bool(flags)) = ms.packed_2d_cells("FLAG", rows)? else {
                return Ok(None);
            };
            Ok(into_packed_vec(flags, expected))
        },
    );
    Ok(match (data_and_model?, flags?) {
        (Some(values), Some(flags)) => Some(SampleBatch::Packed {
            shape,
            values,
            flags,
        }),
        _ => None,
    })
}

fn into_packed_vec<T: Clone>(array: ArrayD<T>, expected_shape: [usize; 3]) -> Option<Vec<T>> {
    if array.shape() != expected_shape || !array.view().reversed_axes().is_standard_layout() {
        return None;
    }
    let len = array.len();
    let (mut raw, offset) = array.into_raw_vec_and_offset();
    let offset = offset.unwrap_or(0);
    raw.truncate(offset + len);
    raw.drain(..offset);
    Some(raw)
}

fn read_samples_per_row(
    ms: &StatWtMs,
    column: StatWtDataColumn,
    models: Option<&[VisibilityModels]>,
    integration: &[&ResolvedMsSelectionRow],
    indices: &[usize],
    read_model: bool,
) -> MsResult<SampleBatch> {
    let mut names = vec![column.visibility_column(), "FLAG"];
    if read_model {
        names.push("MODEL_DATA");
    }
    let mut cells = read_columns(ms, &names, indices)?.into_iter();
    let data = cells.next().expect("visibility column");
    let flags = cells.next().expect("FLAG column");
    let scratch = cells.next();
    let mut samples = Vec::with_capacity(integration.len());
    for (index, (values, flags)) in data.into_iter().zip(flags).enumerate() {
        let row = integration[index];
        let (Some(ArrayValue::Complex32(mut values)), Some(ArrayValue::Bool(flags))) =
            (values, flags)
        else {
            return Err(MsError::InvalidInput(format!(
                "visibility or flag cell is undefined at row {}",
                row.row_index
            )));
        };
        if values.ndim() != 2 || values.shape() != flags.shape() {
            return Err(MsError::InvalidInput(format!(
                "visibility and flag shapes disagree at row {}",
                row.row_index
            )));
        }
        let model = if let Some(models) = models {
            let (part, physical_ms, physical_row) = ms.by_row(row.row_index);
            let model = &models[part];
            if model.reads_column(row.field_id) {
                match &scratch.as_ref().expect("read scratch model for its field")[index] {
                    Some(ArrayValue::Complex32(model)) => Some(std::borrow::Cow::Borrowed(model)),
                    _ => {
                        return Err(MsError::InvalidInput(format!(
                            "MODEL_DATA is undefined at row {}",
                            row.row_index
                        )));
                    }
                }
            } else {
                let codes = correlation_types_for_ddid(physical_ms, row.data_desc_id)
                    .map_err(|error| MsError::InvalidInput(error.to_string()))?;
                model
                    .predict(physical_ms, physical_row, &codes, &flags)
                    .map_err(|error| MsError::InvalidInput(error.to_string()))?
                    .map(std::borrow::Cow::Owned)
            }
        } else {
            None
        };
        if let Some(model) = model {
            if model.shape() != values.shape() {
                return Err(MsError::InvalidInput(format!(
                    "MODEL_DATA has a different shape at row {}",
                    row.row_index
                )));
            }
            values -= model.as_ref();
        }
        samples.push(Samples::from_arrays(values, flags).expect("checked two-dimensional cells"));
    }
    Ok(SampleBatch::PerRow(samples))
}

/// Read whole cells of each column for `rows`, preserving row order. Distinct
/// columns are decoded concurrently without splitting tiles across threads.
fn read_columns(
    ms: &StatWtMs,
    names: &[&str],
    rows: &[usize],
) -> MsResult<Vec<Vec<Option<ArrayValue>>>> {
    names
        .par_iter()
        .map(|&name| ms.array_cells(name, rows))
        .collect()
}
