// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

/// Validate channel ranges before mutating flags. Public CASA-style calls
/// have already saved any requested backup by this stage.
pub(super) fn check_channel_selections(
    ms: &MeasurementSet,
    selections: &BTreeMap<i32, ChannelSelection>,
) -> Result<(), FlaggingError> {
    let path = display_ms_path(ms);
    let spectral_window = ms
        .spectral_window()
        .map_err(|source| FlaggingError::MutateFlags {
            path: path.clone(),
            reason: format!("open SPECTRAL_WINDOW: {source}"),
        })?;
    for (&spw, selection) in selections {
        let resolved = usize::try_from(spw)
            .map_err(|_| format!("SPW {spw} is negative"))
            .and_then(|row| {
                let count = spectral_window.num_chan(row).map_err(|source| {
                    format!("read SPECTRAL_WINDOW.NUM_CHAN row {spw}: {source}")
                })?;
                usize::try_from(count).map_err(|_| format!("SPW {spw} has a negative NUM_CHAN"))
            })
            .and_then(|channels| {
                selection
                    .indices(channels)
                    .map(|_| ())
                    .map_err(|source| format!("resolve SPW {spw} channels: {source}"))
            });
        resolved.map_err(|reason| FlaggingError::MutateFlags {
            path: path.clone(),
            reason,
        })?;
    }
    Ok(())
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum SelectedFlagRowPolicy {
    ChangedSamples,
    AllSelectedRows,
    FullySelectedRows,
    Preserve,
}

pub(super) fn selected_flag_row_policy(
    correlations: Option<&CorrelationSelection>,
    unfiltered: SelectedFlagRowPolicy,
) -> SelectedFlagRowPolicy {
    match correlations {
        Some(selection) if selection.decorated_stored_products() => {
            SelectedFlagRowPolicy::FullySelectedRows
        }
        Some(_) => SelectedFlagRowPolicy::Preserve,
        None => unfiltered,
    }
}

pub(super) fn set_selected_flags(
    ms: &mut MeasurementSet,
    selected_rows: &[usize],
    channel_selections: Option<&BTreeMap<i32, ChannelSelection>>,
    correlations: Option<&CorrelationSelection>,
    flag: bool,
    row_policy: SelectedFlagRowPolicy,
    cancellation: Option<&Cancellation>,
) -> Result<ChangeSet, FlaggingError> {
    set_selected_flags_with_summary(
        ms,
        selected_rows,
        channel_selections,
        correlations,
        flag,
        row_policy,
        false,
        false,
        cancellation,
    )
}

#[allow(clippy::too_many_arguments)]
pub(super) fn set_selected_flags_with_summary(
    ms: &mut MeasurementSet,
    selected_rows: &[usize],
    channel_selections: Option<&BTreeMap<i32, ChannelSelection>>,
    correlations: Option<&CorrelationSelection>,
    flag: bool,
    row_policy: SelectedFlagRowPolicy,
    compute_summary: bool,
    direct_persist: bool,
    cancellation: Option<&Cancellation>,
) -> Result<ChangeSet, FlaggingError> {
    if selected_rows.is_empty() {
        return Ok(ChangeSet {
            summary: compute_summary.then_some(FlagSummary {
                flagged_samples: 0,
                total_samples: 0,
            }),
            ..ChangeSet::default()
        });
    }
    let row_policy = if is_calibration_table(ms) {
        SelectedFlagRowPolicy::Preserve
    } else {
        row_policy
    };
    if correlations.is_none() && selection::is_whole_row_channel_selection(ms, channel_selections) {
        return set_whole_row_flags(
            ms,
            selected_rows,
            flag,
            row_policy,
            compute_summary,
            direct_persist,
            cancellation,
        );
    }
    let unique_rows = unique_selected_rows(selected_rows);
    let want_summary = compute_summary && unique_rows.len() == selected_rows.len();
    let mut all_summarized = want_summary;
    let mut total = ChangeSet::default();
    for batch in unique_rows.chunks(WRITE_FLAG_BATCH_ROWS) {
        let part = set_selected_flags_batch(
            ms,
            batch,
            channel_selections,
            correlations,
            flag,
            row_policy,
            want_summary,
            cancellation,
        )?;
        all_summarized &= part.summary.is_some();
        merge_autoflag_changes(&mut total, part);
    }
    if !all_summarized {
        total.summary = None;
    }
    Ok(total)
}

#[allow(clippy::too_many_arguments)]
fn set_selected_flags_batch(
    ms: &mut MeasurementSet,
    selected_rows: &[usize],
    channel_selections: Option<&BTreeMap<i32, ChannelSelection>>,
    correlations: Option<&CorrelationSelection>,
    flag: bool,
    row_policy: SelectedFlagRowPolicy,
    compute_summary: bool,
    cancellation: Option<&Cancellation>,
) -> Result<ChangeSet, FlaggingError> {
    let loaded = load_samples(
        ms,
        selected_rows,
        channel_selections,
        None,
        correlations,
        SampleLoadOptions {
            cancellation,
            ..SampleLoadOptions::default()
        },
    )?;
    let mut updates = loaded.flags_by_row;
    let mut changed = ChangeSet::default();
    let mut touched_rows = std::collections::BTreeSet::new();
    let mut coverage = BTreeMap::<usize, usize>::new();
    for (index, sample) in loaded.samples.into_iter().enumerate() {
        if index % 1024 == 0 {
            check_cancelled(cancellation)?;
        }
        if row_policy == SelectedFlagRowPolicy::FullySelectedRows {
            *coverage.entry(sample.row).or_default() += 1;
        }
        if sample.flag != flag
            && let Some(flags) = updates.get_mut(&sample.row)
            && let Some(value) = flags.get_mut(IxDyn(&[sample.corr, sample.chan]))
            && *value != flag
        {
            *value = flag;
            changed.changed_samples += 1;
            touched_rows.insert(sample.row);
        }
    }
    if compute_summary && updates.len() == selected_rows.len() {
        let mut flagged_samples = 0usize;
        let mut total_samples = 0usize;
        for flags in updates.values() {
            total_samples += flags.len();
            flagged_samples += flags.iter().filter(|&&v| v).count();
        }
        changed.summary = Some(FlagSummary {
            flagged_samples,
            total_samples,
        });
    }
    let mut preloaded_flag_rows = None;
    if row_policy == SelectedFlagRowPolicy::AllSelectedRows {
        let path = display_ms_path(ms);
        let row_flags = load_bool_cells(ms.main_table(), selected_rows, FLAG_ROW_COLUMN, &path)?;
        let mut by_row = BTreeMap::new();
        for (&row, flag_row) in selected_rows.iter().zip(row_flags) {
            by_row.insert(row, flag_row);
            if flag_row != flag && updates.get(&row).is_some_and(|flags| !flags.is_empty()) {
                touched_rows.insert(row);
            }
        }
        preloaded_flag_rows = Some(by_row);
    }
    let fully_selected = coverage
        .into_iter()
        .filter_map(|(row, count)| (updates[&row].len() == count).then_some(row))
        .collect::<std::collections::BTreeSet<_>>();
    if !fully_selected.is_empty() {
        let rows = fully_selected.iter().copied().collect::<Vec<_>>();
        let path = display_ms_path(ms);
        let row_flags = load_bool_cells(ms.main_table(), &rows, FLAG_ROW_COLUMN, &path)?;
        let mut by_row = BTreeMap::new();
        for (row, row_flag) in rows.into_iter().zip(row_flags) {
            by_row.insert(row, row_flag);
            if row_flag != flag {
                touched_rows.insert(row);
            }
        }
        preloaded_flag_rows = Some(by_row);
    }
    stage_touched_flag_updates_inner(
        ms,
        updates,
        touched_rows,
        |row| match row_policy {
            SelectedFlagRowPolicy::FullySelectedRows => fully_selected.contains(&row),
            SelectedFlagRowPolicy::Preserve => false,
            _ => true,
        },
        preloaded_flag_rows.as_ref(),
        None,
        &mut changed,
        cancellation,
    )?;
    Ok(changed)
}

fn dedup_rows_cow(selected_rows: &[usize]) -> Cow<'_, [usize]> {
    if selected_rows.windows(2).all(|w| w[0] < w[1]) {
        Cow::Borrowed(selected_rows)
    } else {
        Cow::Owned(unique_selected_rows(selected_rows))
    }
}

enum PackedFlagData {
    Bits(casa_tables::PackedBoolBits2D),
    Bool(ArrayD<bool>),
}

type PackedFlagSubblock = (Vec<usize>, PackedFlagData);

fn read_single_packed_flag_block(
    table: &Table,
    rows: &[usize],
    path: &str,
) -> Result<Option<PackedFlagData>, FlaggingError> {
    if let Some(bits) = tile_scan::read_packed_flag_bits_block(table, rows, path)? {
        return Ok(Some(PackedFlagData::Bits(bits)));
    }
    Ok(tile_scan::read_packed_flag_block(table, rows, path)?.map(PackedFlagData::Bool))
}

fn read_flag_rows_packed(
    table: &Table,
    rows: &[usize],
    path: &str,
) -> Result<Option<Vec<PackedFlagSubblock>>, FlaggingError> {
    if let Some(data) = read_single_packed_flag_block(table, rows, path)? {
        return Ok(Some(vec![(rows.to_vec(), data)]));
    }
    let ddids = match load_i32_cells(table, rows, "DATA_DESC_ID", path) {
        Ok(ids) => ids,
        Err(_) => return Ok(None),
    };
    let mut by_ddid = BTreeMap::<i32, Vec<usize>>::new();
    for (&row, ddid) in rows.iter().zip(ddids) {
        by_ddid.entry(ddid).or_default().push(row);
    }
    if by_ddid.len() <= 1 {
        return Ok(None);
    }
    let mut out = Vec::with_capacity(by_ddid.len());
    for sub_rows in by_ddid.into_values() {
        let Some(data) = read_single_packed_flag_block(table, &sub_rows, path)? else {
            return Ok(None);
        };
        out.push((sub_rows, data));
    }
    Ok(Some(out))
}

#[inline]
fn count_flipped_in_row(flags: &[bool], target: bool) -> usize {
    let trues = tile_scan::count_true_bools(flags);
    if target { flags.len() - trues } else { trues }
}

fn flag_scan_chunk_rows(table: &Table, first_row: usize, path: &str) -> usize {
    if let Ok(Some(bits)) = tile_scan::read_packed_flag_bits_block(table, &[first_row], path) {
        let shape = bits.shape();
        return tile_scan::adaptive_flag_bits_scan_block_rows(shape[0], shape[1]);
    }
    let Ok(Some(arr)) = tile_scan::read_packed_flag_block(table, &[first_row], path) else {
        return tile_scan::TILE_SCAN_BLOCK_ROWS;
    };
    let shape = arr.shape();
    tile_scan::adaptive_flag_scan_block_rows(shape[0], shape[1])
}

type PackedFlagChunkRead =
    Result<Option<(Vec<PackedFlagSubblock>, Option<Vec<bool>>)>, FlaggingError>;

fn read_flag_chunk_with_rows(
    table: &Table,
    chunk: &[usize],
    read_flag_row: bool,
    path: &str,
) -> PackedFlagChunkRead {
    if !read_flag_row || chunk.len() < 128 {
        let Some(subblocks) = read_flag_rows_packed(table, chunk, path)? else {
            return Ok(None);
        };
        let fr = read_flag_row
            .then(|| load_bool_cells(table, chunk, FLAG_ROW_COLUMN, path))
            .transpose()?;
        return Ok(Some((subblocks, fr)));
    }
    let (sub_res, fr_res) = std::thread::scope(|s| {
        let h_fr = s.spawn(|| load_bool_cells(table, chunk, FLAG_ROW_COLUMN, path));
        let sub_res = read_flag_rows_packed(table, chunk, path);
        let fr_res = h_fr.join().expect("FLAG_ROW reader thread");
        (sub_res, fr_res)
    });
    let Some(subblocks) = sub_res? else {
        return Ok(None);
    };
    Ok(Some((subblocks, Some(fr_res?))))
}

fn scan_packed_flag_chunks(
    table: &Table,
    rows: &[usize],
    chunk_rows: usize,
    read_flag_row: bool,
    path: &str,
    cancellation: Option<&Cancellation>,
    mut on_chunk: impl FnMut(&[usize], Vec<PackedFlagSubblock>, Option<Vec<bool>>),
) -> Result<bool, FlaggingError> {
    if rows.len() <= chunk_rows {
        for chunk in rows.chunks(chunk_rows) {
            check_cancelled(cancellation)?;
            let Some((subblocks, fr_vals)) =
                read_flag_chunk_with_rows(table, chunk, read_flag_row, path)?
            else {
                return Ok(false);
            };
            on_chunk(chunk, subblocks, fr_vals);
        }
        return Ok(true);
    }
    std::thread::scope(|scope| {
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        let reader = scope.spawn(move || {
            for chunk in rows.chunks(chunk_rows) {
                if let Err(err) = check_cancelled(cancellation) {
                    let _ = tx.send(Err(err));
                    return;
                }
                let item = read_flag_chunk_with_rows(table, chunk, read_flag_row, path)
                    .map(|opt| opt.map(|v| (chunk, v)));
                let stop = !matches!(&item, Ok(Some(_)));
                if tx.send(item).is_err() || stop {
                    return;
                }
            }
        });
        let mut status = Ok(true);
        for item in rx {
            match item {
                Ok(Some((chunk, (subblocks, fr_vals)))) => on_chunk(chunk, subblocks, fr_vals),
                Ok(None) => {
                    status = Ok(false);
                    break;
                }
                Err(err) => {
                    status = Err(err);
                    break;
                }
            }
        }
        let _ = reader.join();
        status
    })
}

fn count_flipped_by_row_data(
    data: &PackedFlagData,
    n_rows: usize,
    target: bool,
) -> ([usize; 2], Vec<usize>) {
    use rayon::prelude::*;
    match data {
        PackedFlagData::Bits(bits) => {
            let shape = bits.shape();
            let [n_corr, n_chan] = [shape[0], shape[1]];
            let cell_len = n_corr * n_chan;
            let count_one = |slot: usize| {
                let ones = bits.count_row_ones(slot);
                if target { cell_len - ones } else { ones }
            };
            let counts = if cell_len == 0 {
                vec![0usize; n_rows]
            } else if n_rows >= 1_024 && bits.bytes().len() >= 8_192 {
                (0..n_rows).into_par_iter().map(count_one).collect()
            } else {
                (0..n_rows).map(count_one).collect()
            };
            ([n_corr, n_chan], counts)
        }
        PackedFlagData::Bool(arr) => {
            let shape = arr.shape();
            let [n_corr, n_chan] = [shape[0], shape[1]];
            let cell_len = n_corr * n_chan;
            let counts = if cell_len == 0 {
                vec![0usize; n_rows]
            } else {
                let flat = arr.as_slice_memory_order().expect("checked layout");
                count_flipped_by_row(flat, n_rows, cell_len, target)
            };
            ([n_corr, n_chan], counts)
        }
    }
}

fn count_flipped_by_row(flat: &[bool], n_rows: usize, cell_len: usize, target: bool) -> Vec<usize> {
    use rayon::prelude::*;
    if n_rows >= 1_024 && flat.len() >= 65_536 {
        flat.par_chunks_exact(cell_len)
            .map(|row| count_flipped_in_row(row, target))
            .collect()
    } else {
        flat.chunks_exact(cell_len)
            .map(|row| count_flipped_in_row(row, target))
            .collect()
    }
}

fn emit_flag_stage_checkpoints(
    row_count: usize,
    cancellation: Option<&Cancellation>,
) -> Result<(), FlaggingError> {
    let batch_rows = FLAG_BATCH_ROWS;
    #[cfg(feature = "flagdata-test-hooks")]
    let batch_rows = test_hooks::flag_stage_batch_rows(batch_rows);
    let mut remaining = row_count;
    while remaining > 0 {
        check_cancelled(cancellation)?;
        let take = remaining.min(batch_rows);
        #[cfg(feature = "flagdata-test-hooks")]
        test_hooks::observe(test_hooks::Checkpoint::FlagStageStarted(take));
        #[cfg(feature = "flagdata-test-hooks")]
        test_hooks::observe(test_hooks::Checkpoint::FlagStageFinished(take));
        remaining -= take;
    }
    Ok(())
}

#[derive(Clone, Copy)]
struct ChangedWholeRow {
    row: usize,
    cell_shape: [usize; 2],
    flag: bool,
}

fn write_whole_rows_direct_bool_grid(
    ms: &mut MeasurementSet,
    mut changed_rows: Vec<ChangedWholeRow>,
    flag_row_policy_updates: Option<Vec<(usize, bool)>>,
    preloaded_flag_row_count: Option<(Vec<bool>, usize)>,
    changed: &mut ChangeSet,
    cancellation: Option<&Cancellation>,
) -> Result<(), FlaggingError> {
    let ms_path = display_ms_path(ms);
    if changed_rows.is_empty() {
        return Ok(());
    }
    changed_rows.sort_unstable_by_key(|entry| entry.row);
    emit_flag_stage_checkpoints(changed_rows.len(), cancellation)?;

    let plan_rows: Vec<usize> = changed_rows.iter().map(|e| e.row).collect();
    let max_flag_bytes = changed_rows
        .iter()
        .map(|e| e.cell_shape[0].saturating_mul(e.cell_shape[1]).div_ceil(8))
        .max()
        .unwrap_or(0);
    let flag_row_info = if let Some((next, flipped)) = preloaded_flag_row_count {
        (flipped > 0).then_some((next, flipped))
    } else if let Some(target_pairs) = flag_row_policy_updates {
        let mut by_row = HashMap::with_capacity(target_pairs.len());
        for (r, v) in target_pairs {
            by_row.insert(r, v);
        }
        let current = load_bool_cells(ms.main_table(), &plan_rows, FLAG_ROW_COLUMN, &ms_path)?;
        let mut next = Vec::with_capacity(plan_rows.len());
        let mut flipped = 0usize;
        for (&row, cur) in plan_rows.iter().zip(current) {
            let val = by_row.get(&row).copied().unwrap_or(cur);
            if val != cur {
                flipped += 1;
            }
            next.push(val);
        }
        (flipped > 0).then_some((next, flipped))
    } else {
        None
    };

    DirectFlagPlan {
        ms_path,
        plan_rows,
        max_flag_bytes,
        flag_row_info,
    }
    .write(ms, changed, cancellation, |range| {
        whole_row_batch(&changed_rows[range])
    })
}

fn whole_row_batch(chunk: &[ChangedWholeRow]) -> (usize, MeasurementSetMutationColumnValues) {
    let shape = chunk[0].cell_shape;
    let first_flag = chunk[0].flag;
    let run = chunk
        .iter()
        .position(|e| e.cell_shape != shape)
        .unwrap_or(chunk.len());
    let batch_slice = &chunk[..run];
    let uniform_shape = shape[0] > 0 && shape[1] > 0;
    let flag_values = if uniform_shape {
        let all_same_flag = batch_slice.iter().all(|e| e.flag == first_flag);
        if all_same_flag {
            MeasurementSetMutationColumnValues::BoolConstant {
                cell_shape: shape,
                value: first_flag,
                row_count: batch_slice.len(),
            }
        } else {
            let row_values = Arc::new(batch_slice.iter().map(|entry| entry.flag).collect());
            MeasurementSetMutationColumnValues::BoolRowConstants {
                cell_shape: shape,
                row_values,
            }
        }
    } else {
        let arrays = batch_slice
            .iter()
            .map(|entry| ArrayValue::Bool(ArrayD::from_elem(IxDyn(&entry.cell_shape), entry.flag)))
            .collect();
        MeasurementSetMutationColumnValues::Arrays(arrays)
    };
    (run, flag_values)
}

pub(super) struct DirectFlagPlan {
    pub(super) ms_path: String,
    pub(super) plan_rows: Vec<usize>,
    pub(super) max_flag_bytes: usize,
    pub(super) flag_row_info: Option<(Vec<bool>, usize)>,
}

impl DirectFlagPlan {
    /// The encoder consumes a nonempty prefix of each budgeted range.
    pub(super) fn write(
        self,
        ms: &mut MeasurementSet,
        changed: &mut ChangeSet,
        cancellation: Option<&Cancellation>,
        encode: impl Fn(std::ops::Range<usize>) -> (usize, MeasurementSetMutationColumnValues),
    ) -> Result<(), FlaggingError> {
        let Self {
            ms_path,
            plan_rows,
            max_flag_bytes,
            flag_row_info,
        } = self;
        let column = |name: &str, bytes_per_row| MeasurementSetWriteColumnPlan {
            name: name.to_string(),
            bytes_per_row,
            mode: MeasurementSetColumnWriteMode::Replace,
            storage_manager: MeasurementSetColumnStorage::Persisted,
            tile_shape: None,
            create_source_column: None,
        };
        let mut columns = vec![column(FLAG_COLUMN, max_flag_bytes)];
        if flag_row_info.is_some() {
            columns.push(column(FLAG_ROW_COLUMN, 1));
        }
        let plan_error = |error| FlaggingError::MutateFlags {
            path: ms_path.clone(),
            reason: format!("plan direct FLAG mutation: {error}"),
        };
        let resources = MeasurementSetWriteResources::from_system_memory(2).map_err(plan_error)?;
        let write_plan =
            MeasurementSetWritePlan::selected_row_mutation(plan_rows.clone(), columns, resources)
                .map_err(plan_error)?;
        let batch_rows = write_plan.batch_rows();
        #[cfg(feature = "flagdata-test-hooks")]
        test_hooks::observe(test_hooks::Checkpoint::BeforeCommit);
        check_cancelled(cancellation)?;
        let mut write_session = start_flag_mutation(ms, write_plan, &ms_path, cancellation)?;
        let flag_row_vals = flag_row_info.as_ref().map(|(vals, _)| vals.as_slice());
        let mut offset = 0usize;
        while offset < plan_rows.len() {
            check_cancelled(cancellation)?;
            let chunk_end = (offset + batch_rows).min(plan_rows.len());
            let (count, flag_values) = encode(offset..chunk_end);
            debug_assert!(count > 0 && count <= chunk_end - offset);
            let batch_range = offset..offset + count;
            let mut batch_columns = vec![MeasurementSetMutationColumnBatch {
                name: FLAG_COLUMN.to_string(),
                values: flag_values,
            }];
            if let Some(vals) = flag_row_vals {
                let scalars = vals[batch_range.clone()]
                    .iter()
                    .copied()
                    .map(ScalarValue::Bool)
                    .collect();
                batch_columns.push(MeasurementSetMutationColumnBatch {
                    name: FLAG_ROW_COLUMN.to_string(),
                    values: MeasurementSetMutationColumnValues::Scalars(scalars),
                });
            }
            write_session
                .write_mutation_batch(
                    ms,
                    MeasurementSetMutationBatch {
                        row_indices: plan_rows[batch_range].to_vec(),
                        columns: batch_columns,
                    },
                )
                .map_err(|error| FlaggingError::MutateFlags {
                    path: ms_path.clone(),
                    reason: format!("write direct FLAG batch: {error}"),
                })?;
            offset += count;
        }
        write_session
            .finish_mutation()
            .map_err(|error| FlaggingError::MutateFlags {
                path: ms_path.clone(),
                reason: format!("save direct FLAG rows: {error}"),
            })?;
        #[cfg(feature = "flagdata-test-hooks")]
        test_hooks::observe(test_hooks::Checkpoint::MainCommitted);
        changed.already_persisted = true;
        changed.changed_rows = plan_rows.len();
        changed.changed_row_indices = plan_rows;
        changed.changed_flag_row_rows = flag_row_info.map_or(0, |(_, count)| count);
        Ok(())
    }
}

fn set_whole_row_flags_direct(
    ms: &mut MeasurementSet,
    unique_rows: &[usize],
    flag: bool,
    row_policy: SelectedFlagRowPolicy,
    compute_summary: bool,
    cancellation: Option<&Cancellation>,
) -> Result<Option<ChangeSet>, FlaggingError> {
    let path = display_ms_path(ms);
    let mut sorted_rows = if unique_rows.windows(2).all(|w| w[0] < w[1]) {
        Cow::Borrowed(unique_rows)
    } else {
        let mut copy = unique_rows.to_vec();
        copy.sort_unstable();
        Cow::Owned(copy)
    };
    let rows_slice = sorted_rows.to_mut();
    let check_all_row_flags = matches!(
        row_policy,
        SelectedFlagRowPolicy::AllSelectedRows | SelectedFlagRowPolicy::FullySelectedRows
    );
    let update_flag_row = row_policy != SelectedFlagRowPolicy::Preserve;
    let mut changed = ChangeSet::default();
    let mut changed_rows = Vec::new();
    let mut changed_fr_cur = Vec::new();
    let mut total_samples = 0usize;
    let mut flagged_samples = 0usize;
    let table = ms.main_table();
    let chunk_rows = rows_slice
        .first()
        .map_or(tile_scan::TILE_SCAN_BLOCK_ROWS, |&r| {
            flag_scan_chunk_rows(table, r, &path)
        });
    let read_ok = scan_packed_flag_chunks(
        table,
        rows_slice,
        chunk_rows,
        check_all_row_flags,
        &path,
        cancellation,
        |chunk, subblocks, fr_vals| {
            let chunk_flag_rows = fr_vals.map(|vals| {
                let mut map = HashMap::with_capacity(chunk.len());
                for (&r, v) in chunk.iter().zip(vals) {
                    map.insert(r, v);
                }
                map
            });
            for (sub_rows, data) in subblocks {
                let ([n_corr, n_chan], flipped_counts) =
                    count_flipped_by_row_data(&data, sub_rows.len(), flag);
                let cell_len = n_corr * n_chan;
                if cell_len == 0 {
                    continue;
                }
                for (&row, flipped) in sub_rows.iter().zip(flipped_counts) {
                    if compute_summary {
                        total_samples += cell_len;
                        if flag {
                            flagged_samples += cell_len;
                        }
                    }
                    let cur_fr = chunk_flag_rows.as_ref().and_then(|m| m.get(&row).copied());
                    if flipped > 0 {
                        changed.changed_samples += flipped;
                        changed_rows.push(ChangedWholeRow {
                            row,
                            cell_shape: [n_corr, n_chan],
                            flag,
                        });
                        if let Some(c) = cur_fr {
                            changed_fr_cur.push((row, c));
                        }
                    } else if check_all_row_flags && cur_fr.is_some_and(|c| c != flag) {
                        changed_rows.push(ChangedWholeRow {
                            row,
                            cell_shape: [n_corr, n_chan],
                            flag,
                        });
                        if let Some(c) = cur_fr {
                            changed_fr_cur.push((row, c));
                        }
                    }
                }
            }
        },
    )?;
    if !read_ok {
        return Ok(None);
    }
    if compute_summary {
        changed.summary = Some(FlagSummary {
            flagged_samples,
            total_samples,
        });
    }
    let preloaded_fr = if check_all_row_flags && !changed_rows.is_empty() {
        changed_fr_cur.sort_unstable_by_key(|&(r, _)| r);
        let flipped = changed_fr_cur.iter().filter(|&&(_, c)| c != flag).count();
        Some((vec![flag; changed_rows.len()], flipped))
    } else {
        None
    };
    let flag_row_targets = (update_flag_row && preloaded_fr.is_none() && !changed_rows.is_empty())
        .then(|| changed_rows.iter().map(|e| (e.row, flag)).collect());
    write_whole_rows_direct_bool_grid(
        ms,
        changed_rows,
        flag_row_targets,
        preloaded_fr,
        &mut changed,
        cancellation,
    )?;
    Ok(Some(changed))
}

pub(super) struct WholeRowManualCmd<'a> {
    pub(super) rows: &'a [usize],
    pub(super) flag: bool,
    pub(super) row_policy: SelectedFlagRowPolicy,
    pub(super) want_summary: bool,
}

/// Replay a contiguous sequence of whole-row `manual` commands against a single
/// ascending packed read of the union of touched rows, then stage (or directly
/// persist) the final row values once. Returns `Ok(None)` when any block falls
/// outside the packed `Bool` layout so the caller can fall back cleanly.
pub(super) fn apply_whole_row_manual_sequence(
    ms: &mut MeasurementSet,
    commands: &[WholeRowManualCmd<'_>],
    direct_persist: bool,
    cancellation: Option<&Cancellation>,
) -> Result<Option<Vec<ChangeSet>>, FlaggingError> {
    if commands.is_empty() {
        return Ok(Some(Vec::new()));
    }
    let path = display_ms_path(ms);
    let mut union_rows: Vec<usize> = commands
        .iter()
        .flat_map(|c| c.rows.iter().copied())
        .collect();
    if union_rows.is_empty() {
        return Ok(Some(
            commands
                .iter()
                .map(|c| ChangeSet {
                    summary: c.want_summary.then_some(FlagSummary {
                        flagged_samples: 0,
                        total_samples: 0,
                    }),
                    ..ChangeSet::default()
                })
                .collect(),
        ));
    }
    union_rows.sort_unstable();
    union_rows.dedup();
    let n_union = union_rows.len();
    let need_flag_row = commands
        .iter()
        .any(|c| c.row_policy != SelectedFlagRowPolicy::Preserve);
    let mut cell_shapes = vec![[0usize; 2]; n_union];
    let mut cur_flagged = vec![0usize; n_union];
    let mut cur_flag_row = vec![false; n_union];
    let table = ms.main_table();
    let chunk_rows = flag_scan_chunk_rows(table, union_rows[0], &path);
    let mut chunk_start = 0usize;
    let read_ok = scan_packed_flag_chunks(
        table,
        &union_rows,
        chunk_rows,
        need_flag_row,
        &path,
        cancellation,
        |chunk, subblocks, fr_vals| {
            let multi_subblock = subblocks.len() > 1;
            for (sub_rows, data) in subblocks {
                let ([n_corr, n_chan], flagged_counts) =
                    count_flipped_by_row_data(&data, sub_rows.len(), false);
                for (local_idx, (row, cnt)) in sub_rows.into_iter().zip(flagged_counts).enumerate()
                {
                    let idx = if !multi_subblock {
                        chunk_start + local_idx
                    } else {
                        chunk_start + chunk.binary_search(&row).expect("row in chunk")
                    };
                    cell_shapes[idx] = [n_corr, n_chan];
                    cur_flagged[idx] = cnt;
                }
            }
            if let Some(vals) = fr_vals {
                cur_flag_row[chunk_start..chunk_start + chunk.len()].copy_from_slice(&vals);
            }
            chunk_start += chunk.len();
        },
    )?;
    if !read_ok {
        return Ok(None);
    }
    let mut final_flag: Vec<Option<bool>> = vec![None; n_union];
    let mut final_flag_row: Vec<Option<bool>> = vec![None; n_union];
    let mut results = Vec::with_capacity(commands.len());
    for cmd in commands {
        check_cancelled(cancellation)?;
        let unique = dedup_rows_cow(cmd.rows);
        let want_summary = cmd.want_summary && unique.len() == cmd.rows.len();
        let mut cs = ChangeSet::default();
        let mut total_samples = 0usize;
        let mut flagged_samples = 0usize;
        let check_all = cmd.row_policy == SelectedFlagRowPolicy::AllSelectedRows;
        let update_fr = cmd.row_policy != SelectedFlagRowPolicy::Preserve;
        for &row in unique.iter() {
            let u = union_rows.binary_search(&row).expect("row in union");
            let [nc, nk] = cell_shapes[u];
            let cell_len = nc * nk;
            if cell_len == 0 {
                continue;
            }
            if want_summary {
                total_samples += cell_len;
                if cmd.flag {
                    flagged_samples += cell_len;
                }
            }
            let flipped = if cmd.flag {
                cell_len - cur_flagged[u]
            } else {
                cur_flagged[u]
            };
            let fr_mismatch = check_all && cur_flag_row[u] != cmd.flag;
            if flipped > 0 {
                cur_flagged[u] = if cmd.flag { cell_len } else { 0 };
                cs.changed_samples += flipped;
                cs.changed_row_indices.push(row);
                final_flag[u] = Some(cmd.flag);
            } else if fr_mismatch {
                cs.changed_row_indices.push(row);
                if final_flag[u].is_none() {
                    final_flag[u] = Some(cmd.flag);
                }
            }
            if update_fr && (flipped > 0 || fr_mismatch) && cur_flag_row[u] != cmd.flag {
                cur_flag_row[u] = cmd.flag;
                final_flag_row[u] = Some(cmd.flag);
                cs.changed_flag_row_rows += 1;
            }
        }
        cs.changed_rows = cs.changed_row_indices.len();
        if want_summary {
            cs.summary = Some(FlagSummary {
                flagged_samples,
                total_samples,
            });
        }
        results.push(cs);
    }

    let changed_rows: Vec<ChangedWholeRow> = final_flag
        .iter()
        .enumerate()
        .filter_map(|(u, fl)| {
            fl.map(|flag| ChangedWholeRow {
                row: union_rows[u],
                cell_shape: cell_shapes[u],
                flag,
            })
        })
        .collect();
    if changed_rows.is_empty() {
        return Ok(Some(results));
    }
    if direct_persist && ms.path().is_some() {
        let preloaded_fr = need_flag_row.then(|| {
            let mut next = Vec::with_capacity(changed_rows.len());
            let mut flipped = 0usize;
            for (u, fl) in final_flag.iter().enumerate() {
                if fl.is_some() {
                    next.push(cur_flag_row[u]);
                    if final_flag_row[u].is_some() {
                        flipped += 1;
                    }
                }
            }
            (next, flipped)
        });
        let mut sink = ChangeSet::default();
        write_whole_rows_direct_bool_grid(
            ms,
            changed_rows,
            None,
            preloaded_fr,
            &mut sink,
            cancellation,
        )?;
        for cs in &mut results {
            cs.already_persisted = true;
        }
        return Ok(Some(results));
    }

    let fr_updates: Vec<(usize, bool)> = final_flag_row
        .iter()
        .enumerate()
        .filter_map(|(u, v)| v.map(|b| (union_rows[u], b)))
        .collect();
    stage_uniform_whole_rows(ms, &changed_rows, &fr_updates, &path, cancellation)?;
    Ok(Some(results))
}

fn stage_uniform_whole_rows(
    ms: &mut MeasurementSet,
    changed_rows: &[ChangedWholeRow],
    flag_row_updates: &[(usize, bool)],
    path: &str,
    cancellation: Option<&Cancellation>,
) -> Result<(), FlaggingError> {
    let write_flag_row = !flag_row_updates.is_empty();
    ms.main_table_mut()
        .reserve_array_cell_updates(FLAG_COLUMN, changed_rows.len());
    let columns: &[&str] = if write_flag_row {
        &[FLAG_COLUMN, FLAG_ROW_COLUMN]
    } else {
        &[FLAG_COLUMN]
    };
    let mut writer = ms
        .main_table_mut()
        .row_accessor_mut()
        .prepare(columns)
        .map_err(|source| FlaggingError::MutateFlags {
            path: path.to_owned(),
            reason: format!("prepare flag updates: {source}"),
        })?;
    let flag_slot = writer
        .column_index(FLAG_COLUMN)
        .expect("prepared FLAG slot");
    let flag_row_slot = writer.column_index(FLAG_ROW_COLUMN);
    let batch_rows = FLAG_BATCH_ROWS;
    #[cfg(feature = "flagdata-test-hooks")]
    let batch_rows = test_hooks::flag_stage_batch_rows(batch_rows);
    for batch in changed_rows.chunks(batch_rows) {
        check_cancelled(cancellation)?;
        #[cfg(feature = "flagdata-test-hooks")]
        test_hooks::observe(test_hooks::Checkpoint::FlagStageStarted(batch.len()));
        for entry in batch {
            let arr = ArrayD::from_elem(IxDyn(&entry.cell_shape), entry.flag);
            writer
                .seek(entry.row)
                .and_then(|()| writer.set_value_at(flag_slot, Value::Array(ArrayValue::Bool(arr))))
                .map_err(|source| FlaggingError::MutateFlags {
                    path: path.to_owned(),
                    reason: format!("write FLAG row {}: {source}", entry.row),
                })?;
        }
        #[cfg(feature = "flagdata-test-hooks")]
        test_hooks::observe(test_hooks::Checkpoint::FlagStageFinished(batch.len()));
    }
    for batch in flag_row_updates.chunks(batch_rows) {
        check_cancelled(cancellation)?;
        let slot = flag_row_slot.expect("prepared FLAG_ROW slot");
        for &(row, val) in batch {
            writer
                .seek(row)
                .and_then(|()| writer.set_value_at(slot, Value::Scalar(ScalarValue::Bool(val))))
                .map_err(|source| FlaggingError::MutateFlags {
                    path: path.to_owned(),
                    reason: format!("write FLAG_ROW row {row}: {source}"),
                })?;
        }
    }
    Ok(())
}

fn set_whole_row_flags(
    ms: &mut MeasurementSet,
    selected_rows: &[usize],
    flag: bool,
    row_policy: SelectedFlagRowPolicy,
    compute_summary: bool,
    direct_persist: bool,
    cancellation: Option<&Cancellation>,
) -> Result<ChangeSet, FlaggingError> {
    let unique_rows = dedup_rows_cow(selected_rows);
    let want_summary = compute_summary && unique_rows.len() == selected_rows.len();
    if direct_persist
        && ms.path().is_some()
        && let Some(done) = set_whole_row_flags_direct(
            ms,
            &unique_rows,
            flag,
            row_policy,
            want_summary,
            cancellation,
        )?
    {
        return Ok(done);
    }
    let mut all_summarized = want_summary;
    let mut total = ChangeSet::default();
    for batch in unique_rows.chunks(WRITE_FLAG_BATCH_ROWS) {
        let part =
            set_whole_row_flags_batch(ms, batch, flag, row_policy, want_summary, cancellation)?;
        all_summarized &= part.summary.is_some();
        merge_autoflag_changes(&mut total, part);
    }
    if !all_summarized {
        total.summary = None;
    }
    Ok(total)
}

fn set_whole_row_flags_batch(
    ms: &mut MeasurementSet,
    selected_rows: &[usize],
    flag: bool,
    row_policy: SelectedFlagRowPolicy,
    compute_summary: bool,
    cancellation: Option<&Cancellation>,
) -> Result<ChangeSet, FlaggingError> {
    let path = display_ms_path(ms);
    let table = ms.main_table();
    let flag_cells = load_sample_flags(table, selected_rows, &path, cancellation)?;
    let check_all_row_flags = matches!(
        row_policy,
        SelectedFlagRowPolicy::AllSelectedRows | SelectedFlagRowPolicy::FullySelectedRows
    );
    let preloaded_flag_rows = if check_all_row_flags {
        let row_flags = load_bool_cells(table, selected_rows, FLAG_ROW_COLUMN, &path)?;
        Some(
            selected_rows
                .iter()
                .copied()
                .zip(row_flags)
                .collect::<BTreeMap<usize, bool>>(),
        )
    } else {
        None
    };

    let mut updates = BTreeMap::new();
    let mut touched_rows = std::collections::BTreeSet::new();
    let mut changed = ChangeSet::default();
    let mut total_samples = 0usize;
    let mut flagged_samples = 0usize;
    for (index, (&row, mut flags)) in selected_rows.iter().zip(flag_cells).enumerate() {
        if index % 1024 == 0 {
            check_cancelled(cancellation)?;
        }
        if flags.is_empty() {
            continue;
        }
        if compute_summary {
            let n = flags.len();
            total_samples += n;
            if flag {
                flagged_samples += n;
            }
        }
        let flipped = flags.iter().filter(|&&v| v != flag).count();
        if flipped > 0 {
            flags.fill(flag);
            changed.changed_samples += flipped;
            touched_rows.insert(row);
            updates.insert(row, flags);
        } else if check_all_row_flags
            && preloaded_flag_rows
                .as_ref()
                .is_some_and(|map| map.get(&row).copied() != Some(flag))
        {
            touched_rows.insert(row);
            updates.insert(row, flags);
        }
    }
    if compute_summary {
        changed.summary = Some(FlagSummary {
            flagged_samples,
            total_samples,
        });
    }

    stage_touched_flag_updates_inner(
        ms,
        updates,
        touched_rows,
        |_| row_policy != SelectedFlagRowPolicy::Preserve,
        preloaded_flag_rows.as_ref(),
        Some(flag),
        &mut changed,
        cancellation,
    )?;
    Ok(changed)
}

pub(super) fn apply_flag_mask_with_preloaded(
    samples: &[Sample],
    mask: &[bool],
    mut updates: BTreeMap<usize, ArrayD<bool>>,
    ms: &mut MeasurementSet,
    update_flag_rows: bool,
    flag_value: bool,
) -> Result<ChangeSet, FlaggingError> {
    let (touched_rows, changed_samples) = stage_flag_mask(samples, mask, &mut updates, flag_value);
    let mut changed = ChangeSet {
        changed_samples,
        ..ChangeSet::default()
    };
    write_touched_flag_updates(
        ms,
        updates,
        touched_rows,
        |_| update_flag_rows,
        &mut changed,
    )?;
    Ok(changed)
}

pub(super) fn stage_flag_mask(
    samples: &[Sample],
    mask: &[bool],
    updates: &mut BTreeMap<usize, ArrayD<bool>>,
    flag_value: bool,
) -> (std::collections::BTreeSet<usize>, usize) {
    let coordinates = samples
        .iter()
        .zip(mask)
        .filter(|(_, flag)| **flag)
        .map(|(sample, _)| (sample.row, sample.corr, sample.chan));
    stage_flag_coordinates(coordinates, updates, flag_value)
}

pub(super) fn stage_flag_coordinates(
    coordinates: impl Iterator<Item = (usize, usize, usize)>,
    updates: &mut BTreeMap<usize, ArrayD<bool>>,
    flag_value: bool,
) -> (std::collections::BTreeSet<usize>, usize) {
    let mut changed_samples = 0;
    let mut touched_rows = std::collections::BTreeSet::<usize>::new();
    let mut iter = coordinates.peekable();
    while let Some((row, corr, chan)) = iter.next() {
        let Some(flags) = updates.get_mut(&row) else {
            while iter.next_if(|&(r, _, _)| r == row).is_some() {}
            continue;
        };
        let mut row_touched = false;
        let mut apply = |c: usize, ch: usize| {
            if let Some(value) = flags.get_mut(IxDyn(&[c, ch]))
                && *value != flag_value
            {
                *value = flag_value;
                changed_samples += 1;
                row_touched = true;
            }
        };
        apply(corr, chan);
        while let Some((_, c, ch)) = iter.next_if(|&(r, _, _)| r == row) {
            apply(c, ch);
        }
        if row_touched {
            touched_rows.insert(row);
        }
    }
    (touched_rows, changed_samples)
}

pub(super) fn write_touched_flag_updates(
    ms: &mut MeasurementSet,
    updates: BTreeMap<usize, ArrayD<bool>>,
    touched_rows: std::collections::BTreeSet<usize>,
    update_flag_row: impl Fn(usize) -> bool,
    changed: &mut ChangeSet,
) -> Result<(), FlaggingError> {
    stage_touched_flag_updates_inner(
        ms,
        updates,
        touched_rows,
        update_flag_row,
        None,
        None,
        changed,
        None,
    )
}

#[allow(clippy::too_many_arguments)]
fn stage_touched_flag_updates_inner(
    ms: &mut MeasurementSet,
    mut updates: std::collections::BTreeMap<usize, ArrayD<bool>>,
    touched_rows: std::collections::BTreeSet<usize>,
    update_flag_row: impl Fn(usize) -> bool,
    preloaded_flag_rows: Option<&BTreeMap<usize, bool>>,
    known_uniform_flag: Option<bool>,
    changed: &mut ChangeSet,
    cancellation: Option<&Cancellation>,
) -> Result<(), FlaggingError> {
    if touched_rows.is_empty() {
        return Ok(());
    }
    let path = display_ms_path(ms);
    let row_flags = !is_calibration_table(ms);
    let mut prepared = Vec::with_capacity(touched_rows.len());
    for (index, row) in touched_rows.into_iter().enumerate() {
        if index % FLAG_BATCH_ROWS == 0 {
            check_cancelled(cancellation)?;
        }
        let Some(flags) = updates.remove(&row) else {
            continue;
        };
        prepared.push((row, flags));
    }
    let flag_row_updates = if row_flags {
        let selected: Vec<(usize, bool)> = prepared
            .iter()
            .filter(|(row, _)| update_flag_row(*row))
            .map(|(row, flags)| {
                let row_val = known_uniform_flag.unwrap_or_else(|| flags.iter().all(|flag| *flag));
                (*row, row_val)
            })
            .collect();
        if selected.is_empty() {
            Vec::new()
        } else if let Some(known) = preloaded_flag_rows {
            let mut missing = Vec::new();
            for &(row, _) in &selected {
                if !known.contains_key(&row) {
                    missing.push(row);
                }
            }
            let fetched = if missing.is_empty() {
                BTreeMap::new()
            } else {
                let vals = load_bool_cells(ms.main_table(), &missing, FLAG_ROW_COLUMN, &path)?;
                missing.into_iter().zip(vals).collect()
            };
            selected
                .into_iter()
                .filter_map(|(row, flag_row)| {
                    let current = known
                        .get(&row)
                        .copied()
                        .or_else(|| fetched.get(&row).copied())?;
                    (current != flag_row).then_some((row, flag_row))
                })
                .collect()
        } else {
            let rows: Vec<usize> = selected.iter().map(|(row, _)| *row).collect();
            let current_flag_rows =
                load_bool_cells(ms.main_table(), &rows, FLAG_ROW_COLUMN, &path)?;
            selected
                .into_iter()
                .zip(current_flag_rows)
                .filter_map(|((row, flag_row), current)| {
                    (current != flag_row).then_some((row, flag_row))
                })
                .collect()
        }
    } else {
        Vec::new()
    };
    ms.main_table_mut()
        .reserve_array_cell_updates(FLAG_COLUMN, prepared.len());
    changed.changed_rows += prepared.len();
    changed
        .changed_row_indices
        .extend(prepared.iter().map(|(row, _)| *row));
    {
        let columns: &[&str] = if row_flags {
            &[FLAG_COLUMN, FLAG_ROW_COLUMN]
        } else {
            &[FLAG_COLUMN]
        };
        let mut writer = ms
            .main_table_mut()
            .row_accessor_mut()
            .prepare(columns)
            .map_err(|source| FlaggingError::MutateFlags {
                path: path.clone(),
                reason: format!("prepare flag updates: {source}"),
            })?;
        let flag_slot = writer
            .column_index(FLAG_COLUMN)
            .expect("prepared FLAG slot");
        let flag_row_slot = writer.column_index(FLAG_ROW_COLUMN);
        let batch_rows = FLAG_BATCH_ROWS;
        #[cfg(feature = "flagdata-test-hooks")]
        let batch_rows = test_hooks::flag_stage_batch_rows(batch_rows);
        let mut prepared_iter = prepared.into_iter().peekable();
        while prepared_iter.peek().is_some() {
            check_cancelled(cancellation)?;
            let mut batch = Vec::with_capacity(batch_rows);
            for _ in 0..batch_rows {
                let Some(item) = prepared_iter.next() else {
                    break;
                };
                batch.push(item);
            }
            #[cfg(feature = "flagdata-test-hooks")]
            test_hooks::observe(test_hooks::Checkpoint::FlagStageStarted(batch.len()));
            let batch_len = batch.len();
            for (row, flags) in batch {
                writer
                    .seek(row)
                    .and_then(|()| {
                        writer.set_value_at(flag_slot, Value::Array(ArrayValue::Bool(flags)))
                    })
                    .map_err(|source| FlaggingError::MutateFlags {
                        path: path.clone(),
                        reason: format!("write FLAG row {row}: {source}"),
                    })?;
            }
            #[cfg(feature = "flagdata-test-hooks")]
            test_hooks::observe(test_hooks::Checkpoint::FlagStageFinished(batch_len));
            let _ = batch_len;
        }
        for batch in flag_row_updates.chunks(batch_rows) {
            check_cancelled(cancellation)?;
            let flag_row_slot = flag_row_slot.expect("prepared FLAG_ROW slot");
            for (row, flag_row) in batch {
                writer
                    .seek(*row)
                    .and_then(|()| {
                        writer.set_value_at(
                            flag_row_slot,
                            Value::Scalar(ScalarValue::Bool(*flag_row)),
                        )
                    })
                    .map_err(|source| FlaggingError::MutateFlags {
                        path: path.clone(),
                        reason: format!("write FLAG_ROW row {row}: {source}"),
                    })?;
            }
        }
    }
    changed.changed_flag_row_rows += flag_row_updates.len();
    Ok(())
}

pub(super) fn clear_flag_row_for_unflag(
    ms: &mut MeasurementSet,
    rows: &[usize],
    path: &str,
    changed: &mut ChangeSet,
    cancellation: Option<&Cancellation>,
) -> Result<(), FlaggingError> {
    if rows.is_empty() || is_calibration_table(ms) {
        return Ok(());
    }
    let current = load_bool_cells(ms.main_table(), rows, FLAG_ROW_COLUMN, path)?;
    let to_clear: Vec<usize> = rows
        .iter()
        .copied()
        .zip(current)
        .filter_map(|(row, flag_row)| flag_row.then_some(row))
        .collect();
    if to_clear.is_empty() {
        return Ok(());
    }
    {
        let mut writer = ms
            .main_table_mut()
            .row_accessor_mut()
            .prepare(&[FLAG_ROW_COLUMN])
            .map_err(|source| FlaggingError::MutateFlags {
                path: path.to_owned(),
                reason: format!("prepare FLAG_ROW unflag updates: {source}"),
            })?;
        let slot = writer
            .column_index(FLAG_ROW_COLUMN)
            .expect("prepared FLAG_ROW slot");
        for (idx, &row) in to_clear.iter().enumerate() {
            if idx % FLAG_BATCH_ROWS == 0 {
                check_cancelled(cancellation)?;
            }
            writer
                .seek(row)
                .and_then(|()| writer.set_value_at(slot, Value::Scalar(ScalarValue::Bool(false))))
                .map_err(|source| FlaggingError::MutateFlags {
                    path: path.to_owned(),
                    reason: format!("clear FLAG_ROW row {row}: {source}"),
                })?;
        }
    }
    changed.changed_flag_row_rows += to_clear.len();
    changed.changed_row_indices.extend(to_clear);
    changed.changed_row_indices.sort_unstable();
    changed.changed_row_indices.dedup();
    changed.changed_rows = changed.changed_row_indices.len();
    Ok(())
}
