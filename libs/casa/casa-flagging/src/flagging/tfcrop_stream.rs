// SPDX-License-Identifier: LGPL-3.0-or-later
//! Chunked streaming and parallel execution for `flagdata(mode='tfcrop')`.

use rayon::prelude::*;

use super::tfcrop::{
    TfcropFitMasks, TfcropOptions, apply_tfcrop_mask, evaluate_tfcrop_groups, fit_tfcrop_one_group,
};
use super::*;

#[allow(clippy::too_many_arguments)]
pub(super) fn stream_tfcrop_batches(
    ms: &mut MeasurementSet,
    selected_rows: &[usize],
    channel_selections: Option<&BTreeMap<i32, ChannelSelection>>,
    request: &FlagDataRequest,
    columns: Option<&mut ClipColumns>,
    correlations: Option<&TfcropCorrelations>,
    options: Option<TfcropOptions>,
    widths: Option<&[u32]>,
    averaged_time: Option<&TimeSelection>,
    direct_persist: bool,
) -> Result<ChangeSet, FlaggingError> {
    stream_tfcrop_batches_impl(
        ms,
        selected_rows,
        channel_selections,
        request,
        columns,
        correlations,
        options,
        widths,
        averaged_time,
        true,
        direct_persist,
    )
}

#[allow(clippy::too_many_arguments)]
pub(super) fn stream_tfcrop_batches_impl(
    ms: &mut MeasurementSet,
    selected_rows: &[usize],
    channel_selections: Option<&BTreeMap<i32, ChannelSelection>>,
    request: &FlagDataRequest,
    mut columns: Option<&mut ClipColumns>,
    correlations: Option<&TfcropCorrelations>,
    options: Option<TfcropOptions>,
    widths: Option<&[u32]>,
    averaged_time: Option<&TimeSelection>,
    use_tile_scan: bool,
    direct_persist: bool,
) -> Result<ChangeSet, FlaggingError> {
    let path = display_ms_path(ms);
    if !request.action.value()
        && widths.is_none()
        && averaged_time.is_none()
        && selection::is_whole_row_channel_selection(ms, channel_selections)
        && let Some(done) = try_unflag_tfcrop_packed(
            ms,
            selected_rows,
            &path,
            direct_persist,
            request.cancellation.as_ref(),
        )?
    {
        return Ok(done);
    }
    let timed = clip_time::ordered_baseline_chunks(
        ms,
        selected_rows,
        request.time_chunk,
        request.combinescans,
        &path,
        request.cancellation.as_ref(),
    )?;
    let mut changes = ChangeSet::default();
    let corr_admitted = correlations.is_none_or(TfcropCorrelations::has_setup);
    if use_tile_scan
        && widths.is_none()
        && request.action.value()
        && averaged_time.is_none()
        && corr_admitted
        && let Some(opts) = options.as_ref()
        && let Some(cols) = columns.as_deref().and_then(ClipColumns::packed_vis_columns)
        && let Some(done) = super::tfcrop_tile_scan::try_tfcrop_tile_scan(
            ms,
            cols,
            &timed,
            channel_selections,
            request,
            opts,
            correlations,
            direct_persist,
        )?
    {
        return Ok(done);
    }
    let batch_rows_limit = autoflag_batch_rows(ms, selected_rows.first().copied());
    for batch in pack_baseline_batches(&timed, batch_rows_limit) {
        request.check_cancelled()?;
        let batch_rows: Vec<usize> = batch.iter().map(|row| row.row).collect();
        let loaded = load_automatic_samples(
            ms,
            &batch_rows,
            channel_selections,
            request,
            AutomaticSampleSource {
                columns: columns.as_deref_mut(),
                fit: options.is_some(),
                seconds: None,
                widths,
                input: AveragedAgentInput {
                    time: averaged_time,
                    uv: None,
                    view: None,
                },
                timed: Some(batch),
            },
        )?;
        let modified = evaluate_tfcrop_batch_fast(
            &loaded.flags_by_row,
            &loaded.axes,
            &loaded.model_roundoff,
            ms,
            batch,
            &batch_rows,
            &loaded.samples,
            request,
            options.as_ref(),
            correlations,
            channel_selections,
            widths,
            corr_admitted,
        )?;
        let mut part = apply_tfcrop_mask(
            &loaded.samples,
            &modified,
            loaded.flags_by_row,
            &loaded.axes,
            ms,
            !request.action.value(),
            request.action.value(),
        )?;
        if !request.action.value() {
            clear_flag_row_for_unflag(
                ms,
                &batch_rows,
                &path,
                &mut part,
                request.cancellation.as_ref(),
            )?;
        }
        part.selected_rows = loaded.axes.time_selected_rows(averaged_time);
        merge_autoflag_changes(&mut changes, part);
    }
    Ok(changes)
}

#[allow(clippy::too_many_arguments)]
fn evaluate_tfcrop_batch_fast(
    flags_by_row: &BTreeMap<usize, ArrayD<bool>>,
    axes: &AveragedSampleAxes,
    model_roundoff: &[f32],
    ms: &MeasurementSet,
    batch: &[clip_time::ClipTimedRow],
    batch_rows: &[usize],
    samples: &[Sample],
    request: &FlagDataRequest,
    options: Option<&TfcropOptions>,
    correlations: Option<&TfcropCorrelations>,
    channel_selections: Option<&BTreeMap<i32, ChannelSelection>>,
    widths: Option<&[u32]>,
    corr_admitted: bool,
) -> Result<Vec<bool>, FlaggingError> {
    if request.action.value()
        && axes.rows_outside_time.is_empty()
        && model_roundoff.is_empty()
        && let Some(slices) = grouped_autoflag_slices(batch, samples)
    {
        let mut modified = vec![false; samples.len()];
        let mut freq_flags = vec![false; samples.len()];
        let mut time_flags = vec![false; samples.len()];
        let selected_channels =
            request.casa_row_selection && channel_selections.is_some() && widths.is_none();
        let ext_corrs = correlations.filter(|_| corr_admitted);
        let fit_flags =
            selected_channels.then(|| axes.flags_by_bin.as_ref().unwrap_or(flags_by_row));

        let mut mod_rest = modified.as_mut_slice();
        let mut ff_rest = freq_flags.as_mut_slice();
        let mut tf_rest = time_flags.as_mut_slice();
        let mut work = Vec::with_capacity(slices.len());
        let mut cursor = 0usize;
        for (chunk_key, group) in slices {
            let start = group[0].index;
            let len = group.len();
            let skip = start - cursor;
            let (_, m_tail) = mod_rest.split_at_mut(skip);
            let (m_here, m_next) = m_tail.split_at_mut(len);
            mod_rest = m_next;
            let (_, f_tail) = ff_rest.split_at_mut(skip);
            let (f_here, f_next) = f_tail.split_at_mut(len);
            ff_rest = f_next;
            let (_, t_tail) = tf_rest.split_at_mut(skip);
            let (t_here, t_next) = t_tail.split_at_mut(len);
            tf_rest = t_next;
            cursor = start + len;
            work.push((Some(chunk_key.0[4]), group, start, m_here, f_here, t_here));
        }

        let results: Vec<Result<(), FlaggingError>> = work
            .into_par_iter()
            .map(|(ddid, group, start, m_here, f_here, t_here)| {
                if let Some(options) = options {
                    let mut masks = TfcropFitMasks {
                        modified: m_here,
                        freq_flags: f_here,
                        time_flags: t_here,
                    };
                    fit_tfcrop_one_group(
                        ddid,
                        group,
                        options,
                        request,
                        correlations,
                        None,
                        &[],
                        start,
                        &mut masks,
                    )?;
                }
                if request.extendflags {
                    if let Some(selection) = ext_corrs.filter(|s| s.restrict_extension) {
                        let mut ext = m_here.to_vec();
                        super::dense_extend::extend_autoflag_group_dense(
                            group, fit_flags, &mut ext, start,
                        );
                        let planes = selection.extension_planes(
                            ddid.expect("public TFCrop group has a data description"),
                        );
                        for s in group {
                            if planes.binary_search(&s.corr).is_ok() {
                                m_here[s.index - start] = ext[s.index - start];
                            }
                        }
                    } else {
                        super::dense_extend::extend_autoflag_group_dense(
                            group, fit_flags, m_here, start,
                        );
                    }
                }
                Ok(())
            })
            .collect();
        for res in results {
            res?;
        }
        return Ok(modified);
    }

    let (modified, _, _, _) = evaluate_tfcrop_groups(
        flags_by_row,
        axes,
        model_roundoff,
        ms,
        batch_rows,
        Some(batch),
        samples,
        request,
        options,
        correlations,
        None,
        channel_selections,
        widths,
        corr_admitted,
        None,
    )?;
    Ok(modified)
}

/// Fast path for unaveraged whole-channel `tfcrop` unflagging: scans `FLAG` in
/// 1-bit packed chunks without reading visibility data or constructing per-sample
/// records, clears `FLAG` only on partially-flagged rows, and clears `FLAG_ROW`
/// across all selected rows where it was set.
fn try_unflag_tfcrop_packed(
    ms: &mut MeasurementSet,
    selected_rows: &[usize],
    path: &str,
    direct_persist: bool,
    cancellation: Option<&Cancellation>,
) -> Result<Option<ChangeSet>, FlaggingError> {
    if selected_rows.is_empty() {
        return Ok(Some(ChangeSet {
            summary: Some(FlagSummary {
                flagged_samples: 0,
                total_samples: 0,
            }),
            ..ChangeSet::default()
        }));
    }
    if !selected_rows.windows(2).all(|w| w[0] < w[1]) {
        return Ok(None);
    }
    let mut session = casa_tables::TileReadSession::new();
    let mut partial_rows: Vec<(usize, [usize; 2])> = Vec::new();
    let mut total_samples = 0usize;
    let mut flagged_after = 0usize;
    let mut changed_samples = 0usize;
    let mut max_flag_bytes = 0usize;
    for chunk in selected_rows.chunks(tile_scan::TILE_SCAN_BLOCK_ROWS) {
        check_cancelled(cancellation)?;
        let Some(bits) = tile_scan::read_packed_flag_bits_block_with_session(
            ms.main_table(),
            chunk,
            path,
            &mut session,
        )?
        else {
            return Ok(None);
        };
        let n_corr = bits.axis0_count();
        let n_chan = bits.channel_count();
        let cell_len = n_corr * n_chan;
        for (slot, &ms_row) in chunk.iter().enumerate() {
            let ones = bits.count_row_ones(slot);
            total_samples += cell_len;
            if ones == cell_len {
                flagged_after += cell_len;
            } else if ones > 0 {
                changed_samples += ones;
                partial_rows.push((ms_row, [n_corr, n_chan]));
                max_flag_bytes = max_flag_bytes.max(cell_len);
            }
        }
    }
    let current_flag_row = load_bool_cells(ms.main_table(), selected_rows, FLAG_ROW_COLUMN, path)?;
    let flag_row_to_clear: Vec<usize> = selected_rows
        .iter()
        .copied()
        .zip(current_flag_row)
        .filter_map(|(row, set)| set.then_some(row))
        .collect();
    let summary = FlagSummary {
        flagged_samples: flagged_after,
        total_samples,
    };
    if direct_persist && ms.path().is_some() {
        return persist_tfcrop_unflag_direct(
            ms,
            &partial_rows,
            &flag_row_to_clear,
            max_flag_bytes,
            changed_samples,
            summary,
            path,
            cancellation,
        )
        .map(Some);
    }
    stage_tfcrop_unflag_in_memory(
        ms,
        &partial_rows,
        &flag_row_to_clear,
        changed_samples,
        summary,
        path,
        cancellation,
    )
    .map(Some)
}

struct MergedUnflagPlan {
    rows: Vec<usize>,
    shapes: Vec<Option<[usize; 2]>>,
    clear_flag_row: Vec<bool>,
}

fn merge_tfcrop_unflag_rows(
    partial_rows: &[(usize, [usize; 2])],
    flag_row_to_clear: &[usize],
) -> MergedUnflagPlan {
    let mut rows = Vec::with_capacity(partial_rows.len() + flag_row_to_clear.len());
    let mut shapes = Vec::with_capacity(rows.capacity());
    let mut clear_flag_row = Vec::with_capacity(rows.capacity());
    let (mut pi, mut fi) = (0usize, 0usize);
    while pi < partial_rows.len() || fi < flag_row_to_clear.len() {
        let p_row = partial_rows.get(pi).map(|(r, _)| *r);
        let f_row = flag_row_to_clear.get(fi).copied();
        match (p_row, f_row) {
            (Some(pr), Some(fr)) if pr == fr => {
                rows.push(pr);
                shapes.push(Some(partial_rows[pi].1));
                clear_flag_row.push(true);
                pi += 1;
                fi += 1;
            }
            (Some(pr), Some(fr)) if pr < fr => {
                rows.push(pr);
                shapes.push(Some(partial_rows[pi].1));
                clear_flag_row.push(false);
                pi += 1;
            }
            (Some(pr), None) => {
                rows.push(pr);
                shapes.push(Some(partial_rows[pi].1));
                clear_flag_row.push(false);
                pi += 1;
            }
            (_, Some(fr)) => {
                rows.push(fr);
                shapes.push(None);
                clear_flag_row.push(true);
                fi += 1;
            }
            (None, None) => break,
        }
    }
    MergedUnflagPlan {
        rows,
        shapes,
        clear_flag_row,
    }
}

#[allow(clippy::too_many_arguments)]
fn persist_tfcrop_unflag_direct(
    ms: &mut MeasurementSet,
    partial_rows: &[(usize, [usize; 2])],
    flag_row_to_clear: &[usize],
    max_flag_bytes: usize,
    changed_samples: usize,
    summary: FlagSummary,
    path: &str,
    cancellation: Option<&Cancellation>,
) -> Result<ChangeSet, FlaggingError> {
    if partial_rows.is_empty() && flag_row_to_clear.is_empty() {
        return Ok(ChangeSet {
            summary: Some(summary),
            already_persisted: true,
            ..ChangeSet::default()
        });
    }
    let MergedUnflagPlan {
        rows: plan_rows,
        shapes: plan_shapes,
        clear_flag_row: plan_clear_fr,
    } = merge_tfcrop_unflag_rows(partial_rows, flag_row_to_clear);
    let write_flag = !partial_rows.is_empty();
    let write_flag_row = !flag_row_to_clear.is_empty();
    let mut columns = Vec::with_capacity(2);
    if write_flag {
        columns.push(MeasurementSetWriteColumnPlan {
            name: FLAG_COLUMN.to_string(),
            bytes_per_row: max_flag_bytes,
            mode: MeasurementSetColumnWriteMode::Replace,
            storage_manager: MeasurementSetColumnStorage::Persisted,
            tile_shape: None,
            create_source_column: None,
        });
    }
    if write_flag_row {
        columns.push(MeasurementSetWriteColumnPlan {
            name: FLAG_ROW_COLUMN.to_string(),
            bytes_per_row: 1,
            mode: MeasurementSetColumnWriteMode::Replace,
            storage_manager: MeasurementSetColumnStorage::Persisted,
            tile_shape: None,
            create_source_column: None,
        });
    }
    let resources = MeasurementSetWriteResources::from_system_memory(2).map_err(|error| {
        FlaggingError::MutateFlags {
            path: path.to_owned(),
            reason: format!("plan direct tfcrop unflag mutation: {error}"),
        }
    })?;
    let write_plan =
        MeasurementSetWritePlan::selected_row_mutation(plan_rows.clone(), columns, resources)
            .map_err(|error| FlaggingError::MutateFlags {
                path: path.to_owned(),
                reason: format!("plan direct tfcrop unflag mutation: {error}"),
            })?;
    let batch_rows = write_plan.batch_rows();
    #[cfg(feature = "flagdata-test-hooks")]
    test_hooks::observe(test_hooks::Checkpoint::BeforeCommit);
    check_cancelled(cancellation)?;
    let mut session = start_flag_mutation(ms, write_plan, path, cancellation)?;
    let mut offset = 0usize;
    while offset < plan_rows.len() {
        check_cancelled(cancellation)?;
        let limit = (offset + batch_rows).min(plan_rows.len());
        let first_shape = plan_shapes[offset];
        let mut end = offset + 1;
        while end < limit && plan_shapes[end] == first_shape {
            end += 1;
        }
        let mut batch_columns = Vec::with_capacity(2);
        if write_flag {
            let values = match first_shape {
                Some(cell_shape) => MeasurementSetMutationColumnValues::BoolConstant {
                    cell_shape,
                    row_count: end - offset,
                    value: false,
                },
                None => MeasurementSetMutationColumnValues::Unchanged,
            };
            batch_columns.push(MeasurementSetMutationColumnBatch {
                name: FLAG_COLUMN.to_string(),
                values,
            });
        }
        if write_flag_row {
            let any_clear = plan_clear_fr[offset..end].iter().any(|&c| c);
            let values = if any_clear {
                MeasurementSetMutationColumnValues::Scalars(vec![
                    ScalarValue::Bool(false);
                    end - offset
                ])
            } else {
                MeasurementSetMutationColumnValues::Unchanged
            };
            batch_columns.push(MeasurementSetMutationColumnBatch {
                name: FLAG_ROW_COLUMN.to_string(),
                values,
            });
        }
        session
            .write_mutation_batch(
                ms,
                MeasurementSetMutationBatch {
                    row_indices: plan_rows[offset..end].to_vec(),
                    columns: batch_columns,
                },
            )
            .map_err(|error| FlaggingError::MutateFlags {
                path: path.to_owned(),
                reason: format!("write direct tfcrop unflag batch: {error}"),
            })?;
        offset = end;
    }
    session
        .finish_mutation()
        .map_err(|error| FlaggingError::MutateFlags {
            path: path.to_owned(),
            reason: format!("save direct tfcrop unflag rows: {error}"),
        })?;
    #[cfg(feature = "flagdata-test-hooks")]
    test_hooks::observe(test_hooks::Checkpoint::MainCommitted);
    Ok(ChangeSet {
        changed_rows: plan_rows.len(),
        changed_samples,
        changed_row_indices: plan_rows,
        changed_flag_row_rows: flag_row_to_clear.len(),
        summary: Some(summary),
        already_persisted: true,
        ..ChangeSet::default()
    })
}

fn stage_tfcrop_unflag_in_memory(
    ms: &mut MeasurementSet,
    partial_rows: &[(usize, [usize; 2])],
    flag_row_to_clear: &[usize],
    changed_samples: usize,
    summary: FlagSummary,
    path: &str,
    cancellation: Option<&Cancellation>,
) -> Result<ChangeSet, FlaggingError> {
    let mut changed = ChangeSet {
        changed_samples,
        summary: Some(summary),
        ..ChangeSet::default()
    };
    if !partial_rows.is_empty() {
        let mut updates = BTreeMap::new();
        let mut touched = std::collections::BTreeSet::new();
        for &(row, [n_corr, n_chan]) in partial_rows {
            touched.insert(row);
            updates.insert(row, ArrayD::from_elem(IxDyn(&[n_corr, n_chan]), false));
        }
        write_touched_flag_updates(ms, updates, touched, |_| true, &mut changed)?;
    }
    if !flag_row_to_clear.is_empty() {
        clear_flag_row_for_unflag(ms, flag_row_to_clear, path, &mut changed, cancellation)?;
    }
    Ok(changed)
}
