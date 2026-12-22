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
