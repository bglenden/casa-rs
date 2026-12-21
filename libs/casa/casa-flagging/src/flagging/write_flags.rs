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
    if channel_selections.is_none() && correlations.is_none() {
        return set_whole_row_flags(
            ms,
            selected_rows,
            flag,
            row_policy,
            compute_summary,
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
        &mut changed,
        cancellation,
    )?;
    Ok(changed)
}

fn set_whole_row_flags(
    ms: &mut MeasurementSet,
    selected_rows: &[usize],
    flag: bool,
    row_policy: SelectedFlagRowPolicy,
    compute_summary: bool,
    cancellation: Option<&Cancellation>,
) -> Result<ChangeSet, FlaggingError> {
    let unique_rows = unique_selected_rows(selected_rows);
    let want_summary = compute_summary && unique_rows.len() == selected_rows.len();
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
    let check_all_row_flags = row_policy == SelectedFlagRowPolicy::AllSelectedRows;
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
    let mut seen_rows = std::collections::HashSet::with_capacity(selected_rows.len());
    let mut total_samples = 0usize;
    let mut flagged_samples = 0usize;
    for (index, (&row, mut flags)) in selected_rows.iter().zip(flag_cells).enumerate() {
        if index % 1024 == 0 {
            check_cancelled(cancellation)?;
        }
        if !seen_rows.insert(row) || flags.is_empty() {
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
        changed,
        None,
    )
}

fn stage_touched_flag_updates_inner(
    ms: &mut MeasurementSet,
    mut updates: std::collections::BTreeMap<usize, ArrayD<bool>>,
    touched_rows: std::collections::BTreeSet<usize>,
    update_flag_row: impl Fn(usize) -> bool,
    preloaded_flag_rows: Option<&BTreeMap<usize, bool>>,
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
            .map(|(row, flags)| (*row, flags.iter().all(|flag| *flag)))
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
