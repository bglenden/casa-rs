// SPDX-License-Identifier: LGPL-3.0-or-later
//! Estimate visibility weights from the scatter within baseline and data bins.

mod channels;
mod classic;
mod compute;
mod grouping;
mod legacy;
mod observation;
mod output;
mod parallel_io;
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
use casa_tables::{Table, TableWriteLock, TileReadSession};
use ndarray::{ArrayD, IxDyn, ShapeBuilder};
use rayon::prelude::*;

use channels::Channels;
use classic::Moments;
use compute::{
    GroupUpdates, PackedUpdates, RowUpdate, SampleBatch, Samples, add_summary, estimate_variances,
};
use grouping::Group;
pub use legacy::{LegacyStatWtOptions, reweight_legacy};
use output::Output;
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

impl StatWtOptions {
    fn validate(&self) -> Result<(), &'static str> {
        self.algorithm.validate()?;
        if self.minimum_samples < 2 {
            return Err("minsamp must be at least 2");
        }
        if matches!(self.time_bin, StatWtTimeBin::Timestamps(0))
            || matches!(self.time_bin, StatWtTimeBin::Seconds(value) if value <= 0.0 || !value.is_finite())
        {
            return Err("statwt time bin must be positive");
        }
        if matches!(self.channel_bin, StatWtChannelBin::Channels(0))
            || matches!(self.channel_bin, StatWtChannelBin::Hertz(value) if value <= 0.0 || !value.is_finite())
        {
            return Err("statwt channel bin must be positive");
        }
        if let Some([low, high]) = self.weight_range
            && !(low >= 0.0 && high > low)
        {
            return Err("wtrange requires two distinct nonnegative bounds");
        }
        Ok(())
    }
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

struct StatWtReadState {
    data_session: TileReadSession,
    model_session: TileReadSession,
    flag_session: TileReadSession,
    data_buf: Vec<Complex32>,
    model_buf: Vec<Complex32>,
    flag_buf: Vec<bool>,
    indices_buf: Vec<usize>,
}

impl StatWtReadState {
    fn new() -> Self {
        Self {
            data_session: TileReadSession::new(),
            model_session: TileReadSession::new(),
            flag_session: TileReadSession::new(),
            data_buf: Vec::new(),
            model_buf: Vec::new(),
            flag_buf: Vec::new(),
            indices_buf: Vec::new(),
        }
    }
}

#[derive(Default)]
pub(super) struct StatWtWriteScratch {
    sigma_scalar: Vec<f32>,
    sigma_spec: Vec<f32>,
}

enum OwnedSamples {
    Packed {
        shape: [usize; 2],
        values: Vec<Complex32>,
        flags: Vec<bool>,
    },
    PerRow(Vec<Samples>),
}

fn validate_statwt_options(
    selection: &[ResolvedMsSelectionRow],
    options: &StatWtOptions,
) -> MsResult<()> {
    if selection.is_empty() {
        return Err(MsError::InvalidInput(
            "MeasurementSet has zero selected rows".into(),
        ));
    }
    options
        .validate()
        .map_err(|reason| MsError::InvalidInput(reason.into()))
}

fn read_correlation_counts(ms: &StatWtMs) -> MsResult<Vec<usize>> {
    let polarizations = ms.metadata().polarization()?;
    (0..polarizations.row_count())
        .map(|row| {
            usize::try_from(polarizations.num_corr(row)?)
                .map_err(|_| MsError::InvalidInput(format!("negative NUM_CORR at row {row}")))
        })
        .collect()
}

#[allow(clippy::too_many_arguments)]
fn read_first_batch(
    ms: &StatWtMs,
    read_state: &mut StatWtReadState,
    data_column: StatWtDataColumn,
    models: Option<&[VisibilityModels]>,
    groups: &[grouping::Group<'_>],
    channel_plans: &BTreeMap<i32, Channels>,
    correlation_count: &[usize],
    cell_bytes: usize,
    effective_batch_bytes: usize,
) -> MsResult<Option<(usize, Option<OwnedSamples>)>> {
    if groups.is_empty() {
        return Ok(None);
    }
    let count = batch_len(
        groups,
        channel_plans,
        correlation_count,
        cell_bytes,
        effective_batch_bytes,
    )?;
    let owned = read_samples(
        ms,
        read_state,
        data_column,
        models,
        &groups[..count],
        channel_plans,
        correlation_count,
    )?;
    Ok(Some((count, owned)))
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
    validate_statwt_options(selection, options)?;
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
    let row_tile = if locks.is_some() {
        ms.output_row_tile(&output, &columns)
    } else {
        1
    };
    let single_spw = ms.metadata().spectral_window()?.row_count() <= 1;
    let mut parallel_io = ms.open_parallel_io(
        &output,
        options.data_column.visibility_column(),
        models.is_some(),
        single_spw,
        locks.as_deref(),
    )?;
    let suffix_min_row = parallel_io::build_suffix_min_rows(&groups);
    let correlation_count = read_correlation_counts(ms)?;
    let cell_bytes =
        size_of::<Complex32>() * (1 + usize::from(models.is_some())) + size_of::<bool>();
    let persist = locks.is_some();
    let effective_batch_bytes = if output.spectral {
        (batch_bytes / 2).max(1)
    } else {
        batch_bytes
    };
    let pending_hard_limit = effective_batch_bytes.saturating_mul(4);
    let mut summary = Moments::default();
    let mut unsaved_per_row = Vec::new();
    let mut pending_packed: Option<PackedUpdates> = None;
    let mut pending_flag_rows = Vec::new();
    let mut read_states = [StatWtReadState::new(), StatWtReadState::new()];
    let mut write_scratch = StatWtWriteScratch::default();
    let mut offset = 0usize;
    let mut cur_slot = 0usize;
    let mut cur_owned = read_first_batch(
        ms,
        &mut read_states[cur_slot],
        options.data_column,
        models.as_deref(),
        &groups,
        &channel_plans,
        &correlation_count,
        cell_bytes,
        effective_batch_bytes,
    )?;
    while let Some((count, owned)) = cur_owned.take() {
        let batch = &groups[offset..offset + count];
        let next_offset = offset + count;
        let next_min_row = suffix_min_row[next_offset];
        let frontier_tile =
            (next_min_row < usize::MAX && row_tile > 1).then_some(next_min_row / row_tile);
        let mut saving_packed = parallel_io::plan_pending_flush(
            pending_packed.as_mut(),
            frontier_tile,
            row_tile,
            effective_batch_bytes,
            pending_hard_limit,
        );
        let mut saving_per_row = std::mem::take(&mut unsaved_per_row);
        let flush_flags_now = pending_flag_rows.len() >= MAX_BATCH_ROWS;
        let next_slot = cur_slot ^ 1;
        let next_count = if next_offset < groups.len() {
            Some(batch_len(
                &groups[next_offset..],
                &channel_plans,
                &correlation_count,
                cell_bytes,
                effective_batch_bytes,
            )?)
        } else {
            None
        };
        let next_batch = next_count.map(|n| &groups[next_offset..next_offset + n]);
        let next_packed_shape = next_batch.and_then(|nb| {
            parallel_io::next_batch_packed_shape(
                ms,
                models.as_deref(),
                nb,
                &channel_plans,
                &correlation_count,
            )
        });
        let can_overlap_read = parallel_io::can_overlap_statwt_read(
            parallel_io.as_ref(),
            next_batch,
            next_packed_shape,
            saving_per_row.is_empty(),
            flush_flags_now,
            saving_packed.as_ref(),
        );
        let [state_a, state_b] = &mut read_states;
        let (cur_state, next_state) = if cur_slot == 0 {
            (state_a, state_b)
        } else {
            (state_b, state_a)
        };
        let samples = parallel_io::sample_batch_view(
            owned,
            batch,
            cur_state,
            &channel_plans,
            &correlation_count,
        );
        let (evaluated, prefetched, save_err) = run_statwt_step(
            batch,
            &samples,
            &channel_plans,
            &output,
            options,
            persist,
            ms,
            &columns,
            &mut saving_packed,
            &mut saving_per_row,
            flush_flags_now,
            &mut pending_flag_rows,
            &mut write_scratch,
            parallel_io.as_mut(),
            locks.as_deref_mut(),
            can_overlap_read.then(|| {
                (
                    next_batch.expect("next_batch"),
                    next_packed_shape.expect("shape"),
                    next_state,
                )
            }),
            models.is_some(),
        );
        save_err?;
        let mut writers = parallel_io
            .as_mut()
            .map(parallel_io::ParallelIo::writers_mut);
        fold_batch_outcomes(
            evaluated?,
            &mut summary,
            &mut pending_packed,
            &mut unsaved_per_row,
            &mut pending_flag_rows,
            ms,
            &output,
            row_tile,
            &mut write_scratch,
            writers.as_mut(),
            locks.as_deref_mut(),
        )?;
        if let Some(n) = next_count {
            let nb = &groups[next_offset..next_offset + n];
            let next_owned = parallel_io::resolve_next_owned(
                prefetched,
                ms,
                &mut read_states[next_slot],
                options.data_column,
                models.as_deref(),
                nb,
                &channel_plans,
                &correlation_count,
            )?;
            cur_slot = next_slot;
            cur_owned = Some((n, next_owned));
        }
        offset = next_offset;
    }
    if let Some(locks) = locks {
        parallel_io::flush_remaining_outputs(
            ms,
            &output,
            &columns,
            row_tile,
            pending_packed.take(),
            &mut unsaved_per_row,
            &mut pending_flag_rows,
            &mut write_scratch,
            parallel_io.as_mut(),
            locks,
        )?;
    }
    Ok(StatWtSummary {
        mean: summary.mean(),
        variance: summary.sample_variance(),
    })
}

#[allow(clippy::too_many_arguments)]
fn run_statwt_step(
    batch: &[Group<'_>],
    samples: &SampleBatch<'_>,
    channel_plans: &BTreeMap<i32, Channels>,
    output: &Output,
    options: &StatWtOptions,
    persist: bool,
    ms: &mut StatWtMs,
    columns: &[&str],
    saving_packed: &mut Option<PackedUpdates>,
    saving_per_row: &mut Vec<RowUpdate>,
    flush_flags_now: bool,
    pending_flag_rows: &mut Vec<(usize, bool)>,
    write_scratch: &mut StatWtWriteScratch,
    mut parallel_io: Option<&mut parallel_io::ParallelIo>,
    mut locks: Option<&mut BTreeMap<PathBuf, TableWriteLock>>,
    prefetch: Option<(&[Group<'_>], [usize; 2], &mut StatWtReadState)>,
    read_model: bool,
) -> (
    MsResult<Vec<compute::GroupOutcome>>,
    Option<MsResult<bool>>,
    MsResult<()>,
) {
    let mut evaluated = None;
    let mut save_res = Ok(());
    let mut run_compute_and_save = |mut writers: Option<parallel_io::ParallelWriters<'_>>| {
        // Save the finalized row-tile prefix of the previous batch on this
        // thread while the pool evaluates this one; the table is never read
        // and written at the same time on overlapping tiles.
        let saved = rayon::in_place_scope(|scope| {
            scope.spawn(|_| {
                evaluated = Some(compute::evaluate_batch(
                    batch,
                    samples,
                    channel_plans,
                    output,
                    options,
                    persist,
                ));
            });
            if let Some(locks) = locks.as_deref_mut() {
                if let Some(mut packed) = saving_packed.take() {
                    ms.persist_packed(output, &mut packed, write_scratch, writers.as_mut(), locks)?;
                }
                if !saving_per_row.is_empty() {
                    ms.persist(columns, saving_per_row, locks)?;
                }
                if flush_flags_now {
                    ms.persist_flag_rows(pending_flag_rows, locks)?;
                }
            }
            Ok::<(), MsError>(())
        });
        save_res = saved;
    };
    let prefetched = if let (Some((next_batch, next_shape, next_state)), Some(pio)) =
        (prefetch, parallel_io.as_mut())
    {
        // Overlap `read(i+1)` on an OS thread outside `rayon::in_place_scope`
        // so tile I/O never contends with Rayon compute workers.
        let (read_table, writers) = pio.split_mut();
        let data_column = options.data_column.visibility_column();
        let read_res = std::thread::scope(|scope| {
            let reader = scope.spawn(|| {
                next_state.indices_buf.clear();
                next_state.indices_buf.extend(
                    next_batch
                        .iter()
                        .flat_map(|g| g.rows.iter().map(|r| r.row_index)),
                );
                parallel_io::read_packed_samples_on_table(
                    read_table,
                    next_state,
                    data_column,
                    read_model,
                    next_shape,
                    true,
                )
            });
            run_compute_and_save(Some(writers));
            reader.join().expect("statwt prefetch thread panicked")
        });
        Some(read_res)
    } else {
        run_compute_and_save(parallel_io.map(parallel_io::ParallelIo::writers_mut));
        None
    };
    (evaluated.expect("evaluated batch"), prefetched, save_res)
}

#[allow(clippy::too_many_arguments)]
fn fold_batch_outcomes(
    outcomes: Vec<compute::GroupOutcome>,
    summary: &mut Moments,
    pending_packed: &mut Option<PackedUpdates>,
    unsaved_per_row: &mut Vec<RowUpdate>,
    pending_flag_rows: &mut Vec<(usize, bool)>,
    ms: &mut StatWtMs,
    output: &Output,
    row_tile: usize,
    write_scratch: &mut StatWtWriteScratch,
    mut writers: Option<&mut parallel_io::ParallelWriters<'_>>,
    mut locks: Option<&mut BTreeMap<PathBuf, TableWriteLock>>,
) -> MsResult<()> {
    for outcome in outcomes {
        for (weight, count) in outcome.terms {
            summary.add_repeated(f64::from(weight), count as usize);
        }
        match outcome.updates {
            GroupUpdates::None => {}
            GroupUpdates::Packed(mut group_packed) => {
                pending_flag_rows.append(&mut group_packed.changed_flag_rows);
                if let Some(pending) = pending_packed.as_mut() {
                    if pending.shape == group_packed.shape {
                        pending.extend_from(group_packed);
                    } else {
                        if let Some(locks) = locks.as_deref_mut() {
                            let mut flush = pending.drain_sorted_before(None, row_tile);
                            ms.persist_packed(
                                output,
                                &mut flush,
                                write_scratch,
                                writers.as_deref_mut(),
                                locks,
                            )?;
                        }
                        *pending = group_packed;
                    }
                } else {
                    *pending_packed = Some(group_packed);
                }
            }
            GroupUpdates::PerRow(rows) => unsaved_per_row.extend(rows),
        }
    }
    Ok(())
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
        let group_bytes = group.rows.len().saturating_mul(
            128usize.saturating_add(
                channels
                    .saturating_mul(correlations)
                    .saturating_mul(cell_bytes),
            ),
        );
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

fn persist_packed_updates(
    table: &mut Table,
    output: &Output,
    packed: &mut PackedUpdates,
    scratch: &mut StatWtWriteScratch,
    writers: Option<&mut parallel_io::ParallelWriters<'_>>,
    lock: &mut TableWriteLock,
) -> MsResult<()> {
    if packed.is_empty() {
        return Ok(());
    }
    let rows = &packed.rows;
    let shape = packed.shape;
    let [corr, chans] = shape;
    let cell_len = corr * chans;
    let (fallback_cols, flag_needs_fallback) = if let Some(writers) = writers
        && writers.has_parallel_writers()
    {
        writers.patch_packed_parallel(output, packed, scratch, lock)?
    } else {
        let mut fallback_cols: Vec<&'static str> = Vec::new();
        if output.has_weight() {
            let applied = table
                .prepare_patch()?
                .using_write_lock(Some(lock))
                .patch_tiled_float32_vec1d_rows("WEIGHT", rows, corr, &packed.scalar_weights)?;
            if applied {
                lock.record_write();
            } else {
                fallback_cols.push("WEIGHT");
            }
        }
        if output.has_sigma() {
            fill_sigma_buffer(&packed.scalar_weights, &mut scratch.sigma_scalar);
            let applied = table
                .prepare_patch()?
                .using_write_lock(Some(lock))
                .patch_tiled_float32_vec1d_rows("SIGMA", rows, corr, &scratch.sigma_scalar)?;
            if applied {
                lock.record_write();
            } else {
                fallback_cols.push("SIGMA");
            }
        }
        if output.has_weight_spectrum() {
            let applied = table
                .prepare_patch()?
                .using_write_lock(Some(lock))
                .patch_tiled_float32_rows("WEIGHT_SPECTRUM", rows, shape, &packed.spectra)?;
            if applied {
                lock.record_write();
            } else {
                fallback_cols.push("WEIGHT_SPECTRUM");
            }
        }
        if output.has_sigma_spectrum() {
            fill_sigma_buffer(&packed.spectra, &mut scratch.sigma_spec);
            let applied = table
                .prepare_patch()?
                .using_write_lock(Some(lock))
                .patch_tiled_float32_rows("SIGMA_SPECTRUM", rows, shape, &scratch.sigma_spec)?;
            if applied {
                lock.record_write();
            } else {
                fallback_cols.push("SIGMA_SPECTRUM");
            }
        }
        (fallback_cols, !packed.flag_rows.is_empty())
    };
    if !fallback_cols.is_empty() {
        if fallback_cols.contains(&"SIGMA") {
            fill_sigma_buffer(&packed.scalar_weights, &mut scratch.sigma_scalar);
        }
        if fallback_cols.contains(&"SIGMA_SPECTRUM") {
            fill_sigma_buffer(&packed.spectra, &mut scratch.sigma_spec);
        }
        for &col in &fallback_cols {
            table.reserve_array_cell_updates(col, rows.len());
        }
        let mut writer = table.row_accessor_mut().prepare(&fallback_cols)?;
        for (idx, &row) in rows.iter().enumerate() {
            writer.seek(row)?;
            for (slot, &col) in fallback_cols.iter().enumerate() {
                let value = match col {
                    "WEIGHT" => {
                        let start = idx * corr;
                        ArrayValue::Float32(
                            ArrayD::from_shape_vec(
                                IxDyn(&[corr]),
                                packed.scalar_weights[start..start + corr].to_vec(),
                            )
                            .expect("weight shape"),
                        )
                    }
                    "SIGMA" => {
                        let start = idx * corr;
                        ArrayValue::Float32(
                            ArrayD::from_shape_vec(
                                IxDyn(&[corr]),
                                scratch.sigma_scalar[start..start + corr].to_vec(),
                            )
                            .expect("sigma shape"),
                        )
                    }
                    "WEIGHT_SPECTRUM" => {
                        let start = idx * cell_len;
                        ArrayValue::Float32(
                            ArrayD::from_shape_vec(
                                IxDyn(&shape).f(),
                                packed.spectra[start..start + cell_len].to_vec(),
                            )
                            .expect("weight spectrum shape"),
                        )
                    }
                    "SIGMA_SPECTRUM" => {
                        let start = idx * cell_len;
                        ArrayValue::Float32(
                            ArrayD::from_shape_vec(
                                IxDyn(&shape).f(),
                                scratch.sigma_spec[start..start + cell_len].to_vec(),
                            )
                            .expect("sigma spectrum shape"),
                        )
                    }
                    _ => unreachable!(),
                };
                writer.set_value_at(slot, Value::Array(value))?;
            }
        }
        writer.flush()?;
        drop(writer);
        save_and_discard(table, &fallback_cols, rows, lock)?;
    }
    if flag_needs_fallback && !packed.flag_rows.is_empty() {
        let applied = table
            .prepare_patch()?
            .using_write_lock(Some(lock))
            .patch_tiled_bool_rows("FLAG", &packed.flag_rows, shape, &packed.flag_data)?;
        if applied {
            lock.record_write();
        } else {
            table.reserve_array_cell_updates("FLAG", packed.flag_rows.len());
            let cols = ["FLAG"];
            let mut writer = table.row_accessor_mut().prepare(&cols)?;
            for (idx, &row) in packed.flag_rows.iter().enumerate() {
                let start = idx * cell_len;
                let value = ArrayValue::Bool(
                    ArrayD::from_shape_vec(
                        IxDyn(&shape).f(),
                        packed.flag_data[start..start + cell_len].to_vec(),
                    )
                    .expect("flag shape"),
                );
                writer.seek(row)?;
                writer.set_value_at(0, Value::Array(value))?;
            }
            writer.flush()?;
            drop(writer);
            save_and_discard(table, &cols, &packed.flag_rows, lock)?;
        }
    }
    Ok(())
}

fn persist_flag_rows(
    table: &mut Table,
    flag_rows: &mut Vec<(usize, bool)>,
    lock: &mut TableWriteLock,
) -> MsResult<()> {
    if flag_rows.is_empty() {
        return Ok(());
    }
    flag_rows.sort_unstable_by_key(|&(row, _)| row);
    let cols = ["FLAG_ROW"];
    let mut rows = Vec::with_capacity(flag_rows.len());
    let mut writer = table.row_accessor_mut().prepare(&cols)?;
    for (row, row_flagged) in flag_rows.drain(..) {
        rows.push(row);
        writer.seek(row)?;
        writer.set_value_at(0, Value::Scalar(ScalarValue::Bool(row_flagged)))?;
    }
    writer.flush()?;
    drop(writer);
    save_and_discard(table, &cols, &rows, lock)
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

fn fill_sigma_buffer(weights: &[f32], out: &mut Vec<f32>) {
    out.resize(weights.len(), 0.0);
    if weights.len() >= 16_384 {
        out.par_iter_mut()
            .zip(weights.par_iter().copied())
            .for_each(|(dst, w)| *dst = output::sigma(w));
    } else {
        for (dst, &w) in out.iter_mut().zip(weights) {
            *dst = output::sigma(w);
        }
    }
}

fn read_samples(
    ms: &StatWtMs,
    read_state: &mut StatWtReadState,
    column: StatWtDataColumn,
    models: Option<&[VisibilityModels]>,
    batch: &[Group<'_>],
    channel_plans: &BTreeMap<i32, Channels>,
    correlation_count: &[usize],
) -> MsResult<Option<OwnedSamples>> {
    let integration = batch
        .iter()
        .flat_map(|group| group.rows.iter().copied())
        .collect::<Vec<_>>();
    read_state.indices_buf.clear();
    read_state
        .indices_buf
        .extend(integration.iter().map(|row| row.row_index));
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
    {
        if read_packed_samples_into_state(
            ms,
            read_state,
            column.visibility_column(),
            read_model,
            shape,
        )? {
            return Ok(None);
        }
        if let Some(packed) = read_packed_samples(
            ms,
            column.visibility_column(),
            read_model,
            &read_state.indices_buf,
            shape,
        )? {
            return Ok(Some(packed));
        }
    }
    read_samples_per_row(
        ms,
        column,
        models,
        &integration,
        &read_state.indices_buf,
        read_model,
    )
    .map(Some)
}

fn subtract_model_in_place(values: &mut [Complex32], model: &[Complex32]) {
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

fn read_packed_samples_into_state(
    ms: &StatWtMs,
    read_state: &mut StatWtReadState,
    data_column: &str,
    read_model: bool,
    shape: [usize; 2],
) -> MsResult<bool> {
    if !ms.is_single_part() || read_state.indices_buf.is_empty() {
        return Ok(false);
    }
    let (_, physical_ms, _) = ms.by_row(read_state.indices_buf[0]);
    parallel_io::read_packed_samples_on_table(
        physical_ms.main_table(),
        read_state,
        data_column,
        read_model,
        shape,
        false,
    )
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
) -> MsResult<Option<OwnedSamples>> {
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
                subtract_model_in_place(&mut values, &model);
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
        (Some(values), Some(flags)) => Some(OwnedSamples::Packed {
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
) -> MsResult<OwnedSamples> {
    let mut names = vec![column.visibility_column(), "FLAG"];
    if read_model {
        names.push("MODEL_DATA");
    }
    let mut cells = read_columns(ms, &names, indices)?.into_iter();
    let data = cells.next().expect("visibility column");
    let flags = cells.next().expect("FLAG column");
    let scratch = cells.next();
    let mut ddid_codes = std::collections::HashMap::<(usize, i32), Vec<i32>>::new();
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
        if let Some(models) = models {
            let (part, physical_ms, physical_row) = ms.by_row(row.row_index);
            let model = &models[part];
            if model.reads_column(row.field_id) {
                match &scratch.as_ref().expect("read scratch model for its field")[index] {
                    Some(ArrayValue::Complex32(model)) => {
                        if model.shape() != values.shape() {
                            return Err(MsError::InvalidInput(format!(
                                "MODEL_DATA has a different shape at row {}",
                                row.row_index
                            )));
                        }
                        values -= model;
                    }
                    _ => {
                        return Err(MsError::InvalidInput(format!(
                            "MODEL_DATA is undefined at row {}",
                            row.row_index
                        )));
                    }
                }
            } else {
                let codes = match ddid_codes.entry((part, row.data_desc_id)) {
                    std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
                    std::collections::hash_map::Entry::Vacant(entry) => entry.insert(
                        correlation_types_for_ddid(physical_ms, row.data_desc_id)
                            .map_err(|error| MsError::InvalidInput(error.to_string()))?,
                    ),
                };
                if let Some(predicted) = model
                    .predict(physical_ms, physical_row, codes, &flags)
                    .map_err(|error| MsError::InvalidInput(error.to_string()))?
                {
                    if predicted.shape() != values.shape() {
                        return Err(MsError::InvalidInput(format!(
                            "MODEL_DATA has a different shape at row {}",
                            row.row_index
                        )));
                    }
                    values -= &predicted;
                } else {
                    if codes.len() != values.shape()[0] {
                        return Err(MsError::InvalidInput(format!(
                            "visibility correlations disagree with POLARIZATION at row {}",
                            row.row_index
                        )));
                    }
                    for (corr, &code) in codes.iter().enumerate() {
                        let unity = casa_ms::schema::main_table::initial_model_visibility(code);
                        if unity != Complex32::default() {
                            for chan in 0..values.shape()[1] {
                                values[[corr, chan]] -= unity;
                            }
                        }
                    }
                }
            }
        }
        samples.push(Samples::from_arrays(values, flags).expect("checked two-dimensional cells"));
    }
    Ok(OwnedSamples::PerRow(samples))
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
