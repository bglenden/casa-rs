// SPDX-License-Identifier: LGPL-3.0-or-later
//! Chunked streaming execution for `flagdata(mode='rflag')`.

use rayon::prelude::*;

use super::rflag::{
    RFlagHistograms, RFlagThresholds, RflagContext, apply_rflag_result, extend_autoflag_grouped,
    extend_rflag_selected_channels, rflag_accumulate_group_histograms,
    rflag_group_flags_with_offset, rflag_threshold_maps_with_roundoff,
    validate_rflag_matrix_scales,
};
use super::*;

#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub(super) fn stream_rflag_batches_impl(
    ms: &mut MeasurementSet,
    selected_rows: &[usize],
    channel_selections: Option<&BTreeMap<i32, ChannelSelection>>,
    request: &FlagDataRequest,
    calculate: bool,
    columns: Option<&mut ClipColumns>,
    correlations: Option<&correlation::RflagCorrelations>,
    active: bool,
    widths: Option<&[u32]>,
    averaged_time: Option<&TimeSelection>,
    use_tile_scan: bool,
    direct_persist: bool,
) -> Result<ChangeSet, FlaggingError> {
    stream_rflag_batches_with_plan(
        ms,
        selected_rows,
        channel_selections,
        request,
        calculate,
        columns,
        correlations,
        active,
        widths,
        averaged_time,
        use_tile_scan,
        direct_persist,
        None,
    )
}

#[allow(clippy::too_many_arguments)]
pub(super) fn stream_rflag_batches_with_plan(
    ms: &mut MeasurementSet,
    selected_rows: &[usize],
    channel_selections: Option<&BTreeMap<i32, ChannelSelection>>,
    request: &FlagDataRequest,
    calculate: bool,
    mut columns: Option<&mut ClipColumns>,
    correlations: Option<&correlation::RflagCorrelations>,
    active: bool,
    widths: Option<&[u32]>,
    averaged_time: Option<&TimeSelection>,
    use_tile_scan: bool,
    direct_persist: bool,
    mut candidate_out: Option<&mut rflag_plan::RflagCandidatePlan>,
) -> Result<ChangeSet, FlaggingError> {
    let path = display_ms_path(ms);
    let timed = clip_time::ordered_baseline_chunks(
        ms,
        selected_rows,
        request.time_chunk,
        request.combinescans,
        &path,
        request.cancellation.as_ref(),
    )?;
    if calculate {
        if use_tile_scan
            && widths.is_none()
            && averaged_time.is_none()
            && active
            && request.rflag_window.is_some()
            && let Some(cols) = columns.as_deref().and_then(ClipColumns::packed_vis_columns)
            && let Some(done) = super::rflag_tile_scan::try_rflag_tile_scan(
                ms,
                cols,
                &timed,
                channel_selections,
                request,
                true,
                correlations,
                false,
            )?
        {
            return Ok(done);
        }
        return calculate_streamed_rflag(
            ms,
            &timed,
            channel_selections,
            request,
            columns,
            correlations,
            active,
            widths,
            averaged_time,
        );
    }

    if active {
        validate_streamed_rflag_matrix_scales(
            ms,
            &timed,
            channel_selections,
            columns.as_deref_mut(),
            correlations,
            widths,
            request,
        )?;
        if use_tile_scan
            && widths.is_none()
            && request.action.value()
            && averaged_time.is_none()
            && request.rflag_window.is_some()
            && let Some(cols) = columns.as_deref().and_then(ClipColumns::packed_vis_columns)
            && let Some(done) = super::rflag_tile_scan::try_rflag_tile_scan(
                ms,
                cols,
                &timed,
                channel_selections,
                request,
                false,
                correlations,
                direct_persist,
            )?
        {
            return Ok(done);
        }
    }

    let batch_rows_limit = autoflag_batch_rows(ms, timed.first().map(|row| row.row));
    let mut changes = ChangeSet::default();
    let mut buffer_cutoffs = Vec::new();
    for chunk_rows in timed.chunk_by(|left, right| left.chunk_key() == right.chunk_key()) {
        request.check_cancelled()?;
        let batches = pack_baseline_batches(chunk_rows, batch_rows_limit);
        let chunk_thresholds = if !active {
            RFlagThresholds::default()
        } else if batches.len() == 1 {
            let single = apply_single_rflag_batch(
                ms,
                batches[0],
                channel_selections,
                request,
                columns.as_deref_mut(),
                correlations,
                active,
                widths,
                averaged_time,
                candidate_out.as_deref_mut(),
            )?;
            buffer_cutoffs.push(single.1);
            merge_autoflag_changes(&mut changes, single.0);
            continue;
        } else {
            let t = compute_multi_batch_thresholds(
                ms,
                &batches,
                channel_selections,
                request,
                columns.as_deref_mut(),
                correlations,
                widths,
                averaged_time,
            )?;
            buffer_cutoffs.push(t.representative_pair());
            t
        };

        for batch in batches {
            request.check_cancelled()?;
            let batch_rows: Vec<usize> = batch.iter().map(|row| row.row).collect();
            let loaded = load_automatic_samples(
                ms,
                &batch_rows,
                channel_selections,
                request,
                AutomaticSampleSource {
                    columns: columns.as_deref_mut(),
                    fit: active,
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
            let context = RflagContext {
                casa_arithmetic: true,
                correlations,
                calibration: None,
                model_roundoff: &loaded.model_roundoff,
            };
            let mut part = apply_rflag_batch_fast(
                ms,
                batch,
                &batch_rows,
                &loaded.samples,
                &loaded.axes,
                loaded.flags_by_row,
                &chunk_thresholds,
                request,
                context,
                channel_selections,
                active,
                candidate_out.as_deref_mut(),
            )?;
            part.selected_rows = loaded.axes.time_selected_rows(averaged_time);
            merge_autoflag_changes(&mut changes, part);
        }
    }

    changes.thresholds = buffer_cutoffs
        .first()
        .copied()
        .filter(|cutoff| buffer_cutoffs.iter().all(|candidate| candidate == cutoff));
    Ok(changes)
}

#[allow(clippy::too_many_arguments)]
fn calculate_streamed_rflag(
    ms: &MeasurementSet,
    timed: &[clip_time::ClipTimedRow],
    channel_selections: Option<&BTreeMap<i32, ChannelSelection>>,
    request: &FlagDataRequest,
    mut columns: Option<&mut ClipColumns>,
    correlations: Option<&correlation::RflagCorrelations>,
    active: bool,
    widths: Option<&[u32]>,
    averaged_time: Option<&TimeSelection>,
) -> Result<ChangeSet, FlaggingError> {
    let mut histograms = RFlagHistograms::default();
    let mut selected_count = averaged_time.map(|_| 0usize);
    let batch_rows_limit = autoflag_batch_rows(ms, timed.first().map(|row| row.row));
    for batch in pack_baseline_batches(timed, batch_rows_limit) {
        request.check_cancelled()?;
        let batch_rows: Vec<usize> = batch.iter().map(|row| row.row).collect();
        let loaded = load_automatic_samples(
            ms,
            &batch_rows,
            channel_selections,
            request,
            AutomaticSampleSource {
                columns: columns.as_deref_mut(),
                fit: active,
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
        if active && let Some(window_size) = request.rflag_window {
            let context = RflagContext {
                casa_arithmetic: true,
                correlations,
                calibration: None,
                model_roundoff: &loaded.model_roundoff,
            };
            accumulate_rflag_batch_histograms(
                batch,
                &loaded,
                window_size,
                context,
                &mut histograms,
                request,
            )?;
        }
        if let Some(count) = &mut selected_count
            && let Some(part) = loaded.axes.time_selected_rows(averaged_time)
        {
            *count += part;
        }
    }
    let thresholds = histograms.into_thresholds(request, true);
    Ok(ChangeSet {
        selected_rows: selected_count,
        rflag_report: (active || request.extendflags)
            .then(|| thresholds.public_report(request, active)),
        ..ChangeSet::default()
    })
}

fn accumulate_rflag_batch_histograms(
    batch: &[clip_time::ClipTimedRow],
    loaded: &LoadedSamples,
    window_size: usize,
    context: RflagContext<'_>,
    histograms: &mut RFlagHistograms,
    request: &FlagDataRequest,
) -> Result<(), FlaggingError> {
    if loaded.axes.rows_outside_time.is_empty()
        && context.model_roundoff.is_empty()
        && let Some(slices) = grouped_autoflag_slices(batch, &loaded.samples)
    {
        let parts: Vec<Result<RFlagHistograms, FlaggingError>> = slices
            .par_iter()
            .map(|(chunk_key, group)| {
                request.check_cancelled()?;
                let mut local = RFlagHistograms::default();
                rflag_accumulate_group_histograms(
                    Some(chunk_key.0[4]),
                    group,
                    &mut local,
                    window_size,
                    context,
                    &mut [],
                )?;
                Ok(local)
            })
            .collect();
        for part in parts {
            super::rflag_fast::merge_rflag_histograms(histograms, part?);
        }
        return Ok(());
    }
    let groups = grouped_autoflag_batch(batch, &loaded.samples);
    let fit_groups = time_selected_autoflag_groups(&groups, &loaded.axes);
    let mut roundoff_buf = if context.model_roundoff.is_empty() {
        Vec::new()
    } else {
        vec![0.0; context.model_roundoff.len()]
    };
    for (chunk_key, group) in fit_groups.iter() {
        request.check_cancelled()?;
        rflag_accumulate_group_histograms(
            Some(chunk_key.0[4]),
            group,
            histograms,
            window_size,
            context,
            &mut roundoff_buf,
        )?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn apply_single_rflag_batch(
    ms: &mut MeasurementSet,
    batch: &[clip_time::ClipTimedRow],
    channel_selections: Option<&BTreeMap<i32, ChannelSelection>>,
    request: &FlagDataRequest,
    columns: Option<&mut ClipColumns>,
    correlations: Option<&correlation::RflagCorrelations>,
    active: bool,
    widths: Option<&[u32]>,
    averaged_time: Option<&TimeSelection>,
    candidate_out: Option<&mut rflag_plan::RflagCandidatePlan>,
) -> Result<(ChangeSet, (f64, f64)), FlaggingError> {
    let batch_rows: Vec<usize> = batch.iter().map(|row| row.row).collect();
    let loaded = load_automatic_samples(
        ms,
        &batch_rows,
        channel_selections,
        request,
        AutomaticSampleSource {
            columns,
            fit: active,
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
    let context = RflagContext {
        casa_arithmetic: true,
        correlations,
        calibration: None,
        model_roundoff: &loaded.model_roundoff,
    };
    let chunk_thresholds = if loaded.axes.rows_outside_time.is_empty()
        && context.model_roundoff.is_empty()
        && grouped_autoflag_slices(batch, &loaded.samples).is_some()
    {
        let mut h = RFlagHistograms::default();
        if let Some(window_size) = request.rflag_window {
            accumulate_rflag_batch_histograms(
                batch,
                &loaded,
                window_size,
                context,
                &mut h,
                request,
            )?;
        }
        h.into_thresholds(request, true).scaled(request, true)
    } else {
        let groups = grouped_autoflag_batch(batch, &loaded.samples);
        let fit_groups = time_selected_autoflag_groups(&groups, &loaded.axes);
        let mut roundoff_buf = if context.model_roundoff.is_empty() {
            Vec::new()
        } else {
            vec![0.0; context.model_roundoff.len()]
        };
        rflag_threshold_maps_with_roundoff(&fit_groups, request, context, &mut roundoff_buf)?
            .scaled(request, true)
    };
    let cutoff = chunk_thresholds.representative_pair();
    let mut part = apply_rflag_batch_fast(
        ms,
        batch,
        &batch_rows,
        &loaded.samples,
        &loaded.axes,
        loaded.flags_by_row,
        &chunk_thresholds,
        request,
        context,
        channel_selections,
        active,
        candidate_out,
    )?;
    part.selected_rows = loaded.axes.time_selected_rows(averaged_time);
    Ok((part, cutoff))
}

#[allow(clippy::too_many_arguments)]
fn compute_multi_batch_thresholds(
    ms: &MeasurementSet,
    batches: &[&[clip_time::ClipTimedRow]],
    channel_selections: Option<&BTreeMap<i32, ChannelSelection>>,
    request: &FlagDataRequest,
    mut columns: Option<&mut ClipColumns>,
    correlations: Option<&correlation::RflagCorrelations>,
    widths: Option<&[u32]>,
    averaged_time: Option<&TimeSelection>,
) -> Result<RFlagThresholds, FlaggingError> {
    let mut chunk_histograms = RFlagHistograms::default();
    for &batch in batches {
        request.check_cancelled()?;
        let batch_rows: Vec<usize> = batch.iter().map(|row| row.row).collect();
        let loaded = load_automatic_samples(
            ms,
            &batch_rows,
            channel_selections,
            request,
            AutomaticSampleSource {
                columns: columns.as_deref_mut(),
                fit: true,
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
        if let Some(window_size) = request.rflag_window {
            let context = RflagContext {
                casa_arithmetic: true,
                correlations,
                calibration: None,
                model_roundoff: &loaded.model_roundoff,
            };
            accumulate_rflag_batch_histograms(
                batch,
                &loaded,
                window_size,
                context,
                &mut chunk_histograms,
                request,
            )?;
        }
    }
    Ok(chunk_histograms
        .into_thresholds(request, true)
        .scaled(request, true))
}

#[allow(clippy::too_many_arguments)]
fn validate_streamed_rflag_matrix_scales(
    ms: &MeasurementSet,
    timed: &[clip_time::ClipTimedRow],
    channel_selections: Option<&BTreeMap<i32, ChannelSelection>>,
    columns: Option<&mut ClipColumns>,
    correlations: Option<&correlation::RflagCorrelations>,
    widths: Option<&[u32]>,
    request: &FlagDataRequest,
) -> Result<(), FlaggingError> {
    if (request.timedevscale > 0.0 || request.timedev_by_field_spw.is_empty())
        && (request.freqdevscale > 0.0 || request.freqdev_by_field_spw.is_empty())
    {
        return Ok(());
    }
    let mut seen = std::collections::BTreeSet::new();
    let mut probe_rows = Vec::new();
    let mut probe_timed = Vec::new();
    for row in timed {
        if seen.insert((row.field(), row.description())) {
            probe_rows.push(row.row);
            probe_timed.push(row.clone());
        }
    }
    if probe_rows.is_empty() {
        return Ok(());
    }
    let loaded = load_automatic_samples(
        ms,
        &probe_rows,
        channel_selections,
        request,
        AutomaticSampleSource {
            columns,
            fit: false,
            seconds: None,
            widths,
            input: AveragedAgentInput {
                time: None,
                uv: None,
                view: None,
            },
            timed: None,
        },
    )?;
    let groups = grouped_autoflag_batch(&probe_timed, &loaded.samples);
    let context = RflagContext {
        casa_arithmetic: true,
        correlations,
        calibration: None,
        model_roundoff: &loaded.model_roundoff,
    };
    validate_rflag_matrix_scales(&groups, request, context)
}

#[allow(clippy::too_many_arguments)]
fn apply_rflag_batch_fast(
    ms: &mut MeasurementSet,
    batch: &[clip_time::ClipTimedRow],
    batch_rows: &[usize],
    samples: &[Sample],
    axes: &AveragedSampleAxes,
    flags_by_row: BTreeMap<usize, ArrayD<bool>>,
    chunk_thresholds: &RFlagThresholds,
    request: &FlagDataRequest,
    context: RflagContext<'_>,
    channel_selections: Option<&BTreeMap<i32, ChannelSelection>>,
    active: bool,
    candidate_out: Option<&mut rflag_plan::RflagCandidatePlan>,
) -> Result<ChangeSet, FlaggingError> {
    if axes.rows_outside_time.is_empty()
        && context.model_roundoff.is_empty()
        && let Some(slices) = grouped_autoflag_slices(batch, samples)
    {
        let mut modified = vec![false; samples.len()];
        let mut time_flags = vec![false; samples.len()];
        let mut freq_flags = vec![false; samples.len()];
        let check_existing = request.action.value() && candidate_out.is_none();
        let do_extend = request.extendflags && candidate_out.is_none();
        let selected_chans = channel_selections.is_some() && axes.channels_by_row.is_empty();
        let fit_flags = selected_chans.then(|| axes.flags_by_bin.as_ref().unwrap_or(&flags_by_row));

        let mut mod_rest = modified.as_mut_slice();
        let mut tf_rest = time_flags.as_mut_slice();
        let mut ff_rest = freq_flags.as_mut_slice();
        let mut work = Vec::with_capacity(slices.len());
        let mut cursor = 0usize;
        for (chunk_key, group) in slices {
            let start = group[0].index;
            let len = group.len();
            let skip = start - cursor;
            let (_, m_tail) = mod_rest.split_at_mut(skip);
            let (m_here, m_next) = m_tail.split_at_mut(len);
            mod_rest = m_next;
            let (_, t_tail) = tf_rest.split_at_mut(skip);
            let (t_here, t_next) = t_tail.split_at_mut(len);
            tf_rest = t_next;
            let (_, f_tail) = ff_rest.split_at_mut(skip);
            let (f_here, f_next) = f_tail.split_at_mut(len);
            ff_rest = f_next;
            cursor = start + len;
            work.push((chunk_key, group, start, m_here, t_here, f_here));
        }
        let results: Vec<Result<(), FlaggingError>> = work
            .into_par_iter()
            .map(|(chunk_key, group, start, m_here, t_here, f_here)| {
                if active {
                    let mut masks = TfcropFitMasks {
                        modified: m_here,
                        freq_flags: f_here,
                        time_flags: t_here,
                    };
                    rflag_group_flags_with_offset(
                        context.correlations.map(|_| chunk_key.0[4]),
                        group,
                        chunk_thresholds,
                        request,
                        context,
                        &mut [],
                        start,
                        check_existing,
                        &mut masks,
                    )?;
                }
                if do_extend {
                    super::dense_extend::extend_autoflag_group_dense(
                        group, fit_flags, m_here, start,
                    );
                }
                Ok(())
            })
            .collect();
        for res in results {
            res?;
        }
        if let Some(plan) = candidate_out {
            plan.record_samples(samples, &modified, &flags_by_row, axes);
            return Ok(ChangeSet::default());
        }
        return apply_rflag_result(
            samples,
            &modified,
            flags_by_row,
            axes,
            ms,
            batch_rows,
            request,
        );
    }
    let groups = grouped_autoflag_batch(batch, samples);
    let fit_groups = time_selected_autoflag_groups(&groups, axes);
    apply_rflag_batch(
        ms,
        batch_rows,
        samples,
        &groups,
        &fit_groups,
        axes,
        flags_by_row,
        chunk_thresholds,
        request,
        context,
        channel_selections,
        active,
        candidate_out,
    )
}

#[allow(clippy::too_many_arguments)]
fn apply_rflag_batch(
    ms: &mut MeasurementSet,
    batch_rows: &[usize],
    samples: &[Sample],
    groups: &[(AutoflagChunk, Vec<Sample>)],
    fit_groups: &[(AutoflagChunk, Vec<Sample>)],
    axes: &AveragedSampleAxes,
    flags_by_row: BTreeMap<usize, ArrayD<bool>>,
    chunk_thresholds: &RFlagThresholds,
    request: &FlagDataRequest,
    context: RflagContext<'_>,
    channel_selections: Option<&BTreeMap<i32, ChannelSelection>>,
    active: bool,
    candidate_out: Option<&mut rflag_plan::RflagCandidatePlan>,
) -> Result<ChangeSet, FlaggingError> {
    let mut modified = vec![false; samples.len()];
    let mut time_flags = vec![false; samples.len()];
    let mut freq_flags = vec![false; samples.len()];
    let check_existing = request.action.value() && candidate_out.is_none();
    if active {
        let mut roundoff_buf = if context.model_roundoff.is_empty() {
            Vec::new()
        } else {
            vec![0.0; samples.len()]
        };
        let mut masks = TfcropFitMasks {
            modified: &mut modified,
            freq_flags: &mut freq_flags,
            time_flags: &mut time_flags,
        };
        for (chunk_key, group) in fit_groups {
            rflag_group_flags_with_offset(
                context.correlations.map(|_| chunk_key.0[4]),
                group,
                chunk_thresholds,
                request,
                context,
                &mut roundoff_buf,
                0,
                check_existing,
                &mut masks,
            )?;
        }
    }
    if let Some(plan) = candidate_out {
        plan.record_samples(samples, &modified, &flags_by_row, axes);
        return Ok(ChangeSet::default());
    }
    if request.extendflags {
        if channel_selections.is_some() && axes.channels_by_row.is_empty() {
            extend_rflag_selected_channels(groups, axes, &flags_by_row, &mut modified, request)?;
        } else {
            extend_autoflag_grouped(
                groups.iter().map(|(_, group)| group.as_slice()),
                samples,
                &mut modified,
            );
        }
    }
    apply_rflag_result(
        samples,
        &modified,
        flags_by_row,
        axes,
        ms,
        batch_rows,
        request,
    )
}
