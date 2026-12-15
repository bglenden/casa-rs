// SPDX-License-Identifier: LGPL-3.0-or-later
//! Chunked streaming execution for `flagdata(mode='rflag')`.

use super::rflag::{
    RFlagHistograms, RFlagThresholds, RflagContext, apply_rflag_result,
    extend_rflag_selected_channels, extend_autoflag_grouped, rflag_accumulate_group_histograms,
    rflag_group_flags, rflag_threshold_maps_with_roundoff, validate_rflag_matrix_scales,
};
use super::*;

#[allow(clippy::too_many_arguments)]
pub(super) fn stream_rflag_batches(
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
    }

    let mut changes = ChangeSet::default();
    let mut buffer_cutoffs = Vec::new();
    for chunk_rows in timed.chunk_by(|left, right| left.chunk_key() == right.chunk_key()) {
        request.check_cancelled()?;
        let batches = pack_baseline_batches(chunk_rows, AUTOFLAG_BATCH_ROWS);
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
                },
            )?;
            let groups = grouped_autoflag_batch(batch, &loaded.samples);
            let fit_groups = time_selected_autoflag_groups(&groups, &loaded.axes);
            let context = RflagContext {
                casa_arithmetic: true,
                correlations,
                calibration: None,
                model_roundoff: &loaded.model_roundoff,
            };
            let mut part = apply_rflag_batch(
                ms,
                &batch_rows,
                &loaded.samples,
                &groups,
                &fit_groups,
                &loaded.axes,
                loaded.flags_by_row,
                &chunk_thresholds,
                request,
                context,
                channel_selections,
                active,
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
    for batch in pack_baseline_batches(timed, AUTOFLAG_BATCH_ROWS) {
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
    mut columns: Option<&mut ClipColumns>,
    correlations: Option<&correlation::RflagCorrelations>,
    active: bool,
    widths: Option<&[u32]>,
    averaged_time: Option<&TimeSelection>,
) -> Result<(ChangeSet, (f64, f64)), FlaggingError> {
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
        },
    )?;
    let groups = grouped_autoflag_batch(batch, &loaded.samples);
    let fit_groups = time_selected_autoflag_groups(&groups, &loaded.axes);
    let context = RflagContext {
        casa_arithmetic: true,
        correlations,
        calibration: None,
        model_roundoff: &loaded.model_roundoff,
    };
    let mut roundoff_buf = if context.model_roundoff.is_empty() {
        Vec::new()
    } else {
        vec![0.0; context.model_roundoff.len()]
    };
    let chunk_thresholds = rflag_threshold_maps_with_roundoff(
        &fit_groups,
        request,
        context,
        &mut roundoff_buf,
    )?
    .scaled(request, true);
    let cutoff = chunk_thresholds.representative_pair();
    let mut part = apply_rflag_batch(
        ms,
        &batch_rows,
        &loaded.samples,
        &groups,
        &fit_groups,
        &loaded.axes,
        loaded.flags_by_row,
        &chunk_thresholds,
        request,
        context,
        channel_selections,
        active,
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
    Ok(chunk_histograms.into_thresholds(request, true).scaled(request, true))
}

#[allow(clippy::too_many_arguments)]
fn validate_streamed_rflag_matrix_scales(
    ms: &MeasurementSet,
    timed: &[clip_time::ClipTimedRow],
    channel_selections: Option<&BTreeMap<i32, ChannelSelection>>,
    mut columns: Option<&mut ClipColumns>,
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
            columns: columns.as_deref_mut(),
            fit: false,
            seconds: None,
            widths,
            input: AveragedAgentInput {
                time: None,
                uv: None,
                view: None,
            },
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
) -> Result<ChangeSet, FlaggingError> {
    let mut modified = vec![false; samples.len()];
    let mut time_flags = vec![false; samples.len()];
    let mut freq_flags = vec![false; samples.len()];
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
            rflag_group_flags(
                context.correlations.map(|_| chunk_key.0[4]),
                group,
                chunk_thresholds,
                request,
                context,
                &mut roundoff_buf,
                &mut masks,
            )?;
        }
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
