// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

pub(super) fn apply_clip_flags(
    ms: &mut MeasurementSet,
    selected_rows: &[usize],
    channel_selections: Option<&BTreeMap<i32, ChannelSelection>>,
    correlations: Option<&CorrelationSelection>,
    request: &FlagDataRequest,
    model_factory: Option<FlagDataModelFactory>,
    averaging: AveragedAgentInput<'_>,
) -> Result<ChangeSet, FlaggingError> {
    let AveragedAgentInput {
        time: averaged_time,
        uv: averaged_uv,
        view,
    } = averaging;
    let path = display_ms_path(ms);
    let widths = request.clip_channel_bins.as_deref();
    let time_average = request.clip_time_bin.as_deref().map(time_bin_seconds);
    let average = view.is_some()
        || time_average.is_some_and(|interval| interval.is_some())
        || widths.is_some_and(|widths| widths.iter().any(|&width| width != 0));
    let operand_rows = view
        .as_deref()
        .map_or(selected_rows, SharedFlagView::input_rows);
    let models = if request.clipoutside.is_some() {
        clip_models::ClipModels::for_selection(
            ms,
            request.data_column,
            operand_rows,
            model_factory,
            &path,
        )?
    } else {
        None
    };
    let Some(mut columns) =
        ClipColumns::bind(ms.main_table(), request.data_column, average, models)?
    else {
        return Ok(ChangeSet {
            agent_skipped: true,
            ..ChangeSet::default()
        });
    };
    if time_average == Some(None) {
        tracing::warn!("unrecognized timebin disables the clip agent");
        return Ok(ChangeSet {
            agent_skipped: true,
            ..ChangeSet::default()
        });
    }
    let Some(outside) = request.clipoutside else {
        tracing::warn!("clipoutside must be a scalar Boolean to start the clip agent");
        return Ok(ChangeSet {
            agent_skipped: true,
            ..ChangeSet::default()
        });
    };
    if let Some(widths) = widths {
        check_channel_bins(ms, widths, &path)?;
    }
    let options = clip_options(request, correlations, outside);
    if let Some(view) = view {
        view.prepare_column(ms, request.data_column, &mut columns, &path)?;
        return view.clip(
            SharedAgentSelection {
                rows: Some(selected_rows),
                channels: channel_selections,
                correlations,
                time: averaged_time,
                uv: averaged_uv,
            },
            request,
            options,
            &path,
        );
    }
    // CASA flags non-finite data and, with clipzeros, near-zero samples.
    let ddid_to_spw = data_description_spw_map(ms)?;
    let mut changed = ChangeSet::default();
    let mut flagged_samples = 0usize;
    let mut total_samples = 0usize;
    let mut row_changes = Vec::<(usize, usize)>::new();
    let include_ddid = average
        || channel_selections.is_some()
        || correlations.is_some()
        || columns.uses_weight_spectrum();
    let bytes_per_sample = columns.bytes_per_sample(ms.main_table(), &path)?;
    let read_plan = flag_read_plan(ms, selected_rows.len(), bytes_per_sample, include_ddid)?;
    if let Some(Some(seconds)) = time_average {
        return TimeClip {
            averaging: clip_time::TimeAveraging {
                seconds,
                filter: averaged_time,
            },
            chunk_seconds: request.time_chunk,
            column: request.data_column,
            widths,
            channels: channel_selections,
            correlations,
            options,
            flag_value: request.action.value(),
            path: &path,
            cancellation: request.cancellation.as_ref(),
        }
        .apply(ms, selected_rows, &mut columns, &ddid_to_spw, read_plan);
    }
    if !average
        && channel_selections.is_none()
        && correlations.is_none()
        && let Some(packed_cols) = columns.packed_vis_columns()
        && let Some(done) =
            try_clip_packed_complex32(ms, selected_rows, packed_cols, options, request, &path)?
    {
        return Ok(done);
    }
    let batch_rows = read_plan.rows_per_block.max(1);
    #[cfg(feature = "flagdata-test-hooks")]
    let batch_rows = test_hooks::clip_batch_rows(batch_rows);
    for rows in selected_rows.chunks(batch_rows) {
        clip_selected_row_batch(
            ms,
            rows,
            request,
            &mut columns,
            &ddid_to_spw,
            include_ddid,
            correlations,
            average,
            channel_selections,
            widths,
            options,
            &path,
            &mut row_changes,
            &mut changed,
            &mut total_samples,
            &mut flagged_samples,
        )?;
        #[cfg(feature = "flagdata-test-hooks")]
        test_hooks::observe(test_hooks::Checkpoint::ClipBatchStaged);
    }
    finalize_clip_changes(
        ms,
        selected_rows,
        request,
        &path,
        &mut changed,
        flagged_samples,
        total_samples,
    )?;
    Ok(changed)
}

#[allow(clippy::too_many_arguments)]
fn clip_selected_row_batch(
    ms: &mut MeasurementSet,
    rows: &[usize],
    request: &FlagDataRequest,
    columns: &mut ClipColumns,
    ddid_to_spw: &BTreeMap<i32, i32>,
    include_ddid: bool,
    correlations: Option<&CorrelationSelection>,
    average: bool,
    channel_selections: Option<&BTreeMap<i32, ChannelSelection>>,
    widths: Option<&[u32]>,
    options: ClipOptions<'_>,
    path: &str,
    row_changes: &mut Vec<(usize, usize)>,
    changed: &mut ChangeSet,
    total_samples: &mut usize,
    flagged_samples: &mut usize,
) -> Result<(), FlaggingError> {
    request.check_cancelled()?;
    #[cfg(feature = "flagdata-test-hooks")]
    test_hooks::observe(test_hooks::Checkpoint::ClipBatchStarted);
    let table = ms.main_table();
    let mut updates = BTreeMap::<usize, ArrayD<bool>>::new();
    let mut touched_rows = std::collections::BTreeSet::<usize>::new();
    let flag_cells = clip_time::read_flags(table, rows, path)?;
    let ddids = if include_ddid {
        Some(load_i32_cells(table, rows, "DATA_DESC_ID", path)?)
    } else {
        None
    };
    let data_cells = columns.read(ms, rows, &flag_cells, ddids.as_deref(), ddid_to_spw, path)?;
    for (row_slot, (&row, flags)) in rows.iter().zip(&flag_cells).enumerate() {
        *total_samples += flags.len();
        *flagged_samples += flags.iter().filter(|flag| **flag).count();
        let ddid = ddids.as_ref().map(|values| values[row_slot]);
        let projections = correlations
            .zip(ddid)
            .map(|(selection, ddid)| selection.clip_projections_for(ddid, path))
            .transpose()?;
        if projections.is_some_and(|projections| projections.is_empty()) {
            continue;
        }
        let column = request.data_column.name();
        if flags.ndim() != 2 {
            return Err(FlaggingError::MutateFlags {
                path: path.to_owned(),
                reason: format!("{column} row {row} is not rank-2"),
            });
        }
        let nchan = flags.shape()[1];
        let (channels, width) = if average || channel_selections.is_some() {
            clip_channel_selection(ddid, ddid_to_spw, channel_selections, widths, nchan, path)?
        } else {
            (None, 0)
        };
        let bins = channels
            .as_deref()
            .and_then(|channels| ChannelBins::new(width, channels, flags));
        let data_value = data_cells.row(row_slot, flags, bins.as_ref(), row, path)?;
        let flag_value = request.action.value();
        let (clip_flags, clip_channels) = bins
            .as_ref()
            .map_or((flags, channels.as_deref()), |bins| (bins.flags(), None));
        let eval_flags: Cow<'_, ArrayD<bool>> = if flag_value {
            Cow::Borrowed(clip_flags)
        } else {
            Cow::Owned(ArrayD::from_elem(clip_flags.shape(), false))
        };
        row_changes.clear();
        apply_clip_array(
            data_value.as_ref(),
            eval_flags.as_ref(),
            clip_channels,
            ClipOptions {
                projections,
                ..options
            },
            path,
            row,
            row_changes,
        )?;
        if !row_changes.is_empty() {
            let mut updated_flags = flags.clone();
            let mut flag_planes = updated_flags
                .view_mut()
                .into_dimensionality::<Ix2>()
                .map_err(|source| FlaggingError::MutateFlags {
                    path: path.to_owned(),
                    reason: format!("FLAG row {row} must be rank-2: {source}"),
                })?;
            let may_overlap = projections.is_some_and(|items| {
                items.len() > 1
                    && items
                        .iter()
                        .any(|item| matches!(item, ClipProjection::Stokes(..)))
            });
            let row_changed = set_clip_coordinates(
                &mut flag_planes,
                row_changes,
                bins.as_ref(),
                may_overlap,
                flag_value,
            );
            changed.changed_samples += row_changed;
            if flag_value {
                *flagged_samples += row_changed;
            } else {
                *flagged_samples = flagged_samples.saturating_sub(row_changed);
            }
            if row_changed > 0 {
                updates.insert(row, updated_flags);
                touched_rows.insert(row);
            }
        }
    }
    write_touched_flag_updates(
        ms,
        updates,
        touched_rows,
        |_| !request.action.value(),
        changed,
    )
}

fn finalize_clip_changes(
    ms: &mut MeasurementSet,
    selected_rows: &[usize],
    request: &FlagDataRequest,
    path: &str,
    changed: &mut ChangeSet,
    flagged_samples: usize,
    total_samples: usize,
) -> Result<(), FlaggingError> {
    if !request.action.value() {
        clear_flag_row_for_unflag(
            ms,
            selected_rows,
            path,
            changed,
            request.cancellation.as_ref(),
        )?;
    }
    changed.summary = Some(FlagSummary {
        flagged_samples,
        total_samples,
    });
    Ok(())
}

type ClipChunkResult = (usize, usize, usize, Vec<tile_scan::CompactFlagUpdate>);

fn eval_clip_packed_chunk(
    rows: &[usize],
    block: tile_scan::PackedBlock<'_>,
    options: ClipOptions<'_>,
    flag_value: bool,
) -> ClipChunkResult {
    use rayon::prelude::*;
    let n_corr = block.n_corr;
    let n_chan = block.n_chan;
    let row_len = n_corr * n_chan;
    let bounds = options.bounds;
    let outside = options.outside;
    let zeros = options.zeros;
    let hits = |v: Complex32| {
        is_casa_clip_complex32(v, zeros)
            || bounds.is_some_and(|[lo, hi]| {
                let amp = f64::from(v.norm());
                if outside {
                    amp < lo || amp > hi
                } else {
                    amp >= lo && amp <= hi
                }
            })
    };
    let parts: Vec<ClipChunkResult> = rows
        .par_chunks(256)
        .enumerate()
        .map(|(ci, sub_rows)| {
            let base_slot = ci * 256;
            let mut total = 0usize;
            let mut flagged = 0usize;
            let mut changed = 0usize;
            let mut updates = Vec::new();
            let mut row_flag_buf = Vec::new();
            for (offset, &ms_row) in sub_rows.iter().enumerate() {
                let row_slot = base_slot + offset;
                let (d_row, f_row) = block.row_data_and_flags_into(row_slot, &mut row_flag_buf);
                total += row_len;
                flagged += block.count_row_flags(row_slot);
                let mut row_changed = 0usize;
                let mut bits: Option<Vec<u64>> = None;
                for (idx, (&v, &orig)) in d_row.iter().zip(f_row).enumerate() {
                    let flip = if flag_value {
                        !orig && hits(v)
                    } else {
                        orig && hits(v)
                    };
                    if flip {
                        let buf = bits.get_or_insert_with(|| {
                            let mut b = vec![0u64; row_len.div_ceil(64)];
                            for (k, &fl) in f_row.iter().enumerate() {
                                if fl {
                                    let bit = (k % n_corr) * n_chan + (k / n_corr);
                                    b[bit >> 6] |= 1u64 << (bit & 63);
                                }
                            }
                            b
                        });
                        let bit = (idx % n_corr) * n_chan + (idx / n_corr);
                        if flag_value {
                            buf[bit >> 6] |= 1u64 << (bit & 63);
                        } else {
                            buf[bit >> 6] &= !(1u64 << (bit & 63));
                        }
                        row_changed += 1;
                    }
                }
                if row_changed > 0 {
                    changed += row_changed;
                    updates.push(tile_scan::CompactFlagUpdate {
                        ms_row,
                        n_corr,
                        n_chan,
                        bits: bits.expect("allocated on flip"),
                    });
                }
            }
            (total, flagged, changed, updates)
        })
        .collect();
    let (mut total, mut flagged, mut changed) = (0usize, 0usize, 0usize);
    let mut updates = Vec::new();
    for (t, f, c, u) in parts {
        total += t;
        flagged += f;
        changed += c;
        updates.extend(u);
    }
    (total, flagged, changed, updates)
}

/// Fast path for unaveraged whole-row `clip` on packed `Complex32` visibility
/// columns: double-buffers ascending packed tile reads against Rayon clip
/// evaluation and defers bitpacked `FLAG` writes until all reads complete.
fn try_clip_packed_complex32(
    ms: &mut MeasurementSet,
    selected_rows: &[usize],
    cols: clip_columns::PackedVisColumns,
    options: ClipOptions<'_>,
    request: &FlagDataRequest,
    path: &str,
) -> Result<Option<ChangeSet>, FlaggingError> {
    if selected_rows.is_empty()
        || options.projections.is_some()
        || options.metric.is_some()
        || !selected_rows.windows(2).all(|w| w[0] < w[1])
    {
        return Ok(None);
    }
    #[cfg(feature = "flagdata-test-hooks")]
    if test_hooks::clip_batch_rows(usize::MAX) != usize::MAX {
        return Ok(None);
    }
    let mut flag_session = casa_tables::TileReadSession::new();
    let Some(probe) = tile_scan::PackedBlockBuffers::read(
        ms.main_table(),
        cols,
        &[selected_rows[0]],
        path,
        &mut flag_session,
    )?
    else {
        return Ok(None);
    };
    let pv = probe.view();
    if pv.n_corr == 0 || pv.n_chan == 0 {
        return Ok(None);
    }
    let block_rows =
        tile_scan::adaptive_tile_scan_block_rows(pv.n_corr, pv.n_chan, cols.subtract.is_some());
    drop(probe);

    let flag_value = request.action.value();
    let table = ms.main_table();
    let mut total_samples = 0usize;
    let mut orig_flagged = 0usize;
    let mut changed_samples = 0usize;
    let mut all_updates = Vec::new();
    let ok = if selected_rows.len() <= block_rows {
        let mut good = true;
        for chunk in selected_rows.chunks(block_rows) {
            request.check_cancelled()?;
            let Some(buf) =
                tile_scan::PackedBlockBuffers::read(table, cols, chunk, path, &mut flag_session)?
            else {
                good = false;
                break;
            };
            let (t, f, c, u) = eval_clip_packed_chunk(chunk, buf.view(), options, flag_value);
            total_samples += t;
            orig_flagged += f;
            changed_samples += c;
            all_updates.extend(u);
        }
        good
    } else {
        let cancellation = request.cancellation.as_ref();
        std::thread::scope(|scope| {
            let (tx, rx) = std::sync::mpsc::sync_channel(1);
            let reader = scope.spawn(move || {
                for chunk in selected_rows.chunks(block_rows) {
                    if let Err(err) = check_cancelled(cancellation) {
                        let _ = tx.send(Err(err));
                        return;
                    }
                    let item = tile_scan::PackedBlockBuffers::read(
                        table,
                        cols,
                        chunk,
                        path,
                        &mut flag_session,
                    )
                    .map(|opt| opt.map(|buf| (chunk, buf)));
                    let stop = !matches!(&item, Ok(Some(_)));
                    if tx.send(item).is_err() || stop {
                        return;
                    }
                }
            });
            let mut status = Ok(true);
            for item in rx {
                match item {
                    Ok(Some((chunk, buf))) => {
                        let (t, f, c, u) =
                            eval_clip_packed_chunk(chunk, buf.view(), options, flag_value);
                        total_samples += t;
                        orig_flagged += f;
                        changed_samples += c;
                        all_updates.extend(u);
                    }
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
        })?
    };
    if !ok {
        return Ok(None);
    }
    let mut changed = tile_scan::write_compact_updates(
        ms,
        all_updates,
        changed_samples,
        !flag_value,
        false,
        request.cancellation.as_ref(),
    )?;
    let flagged_samples = if flag_value {
        orig_flagged + changed_samples
    } else {
        orig_flagged.saturating_sub(changed_samples)
    };
    finalize_clip_changes(
        ms,
        selected_rows,
        request,
        path,
        &mut changed,
        flagged_samples,
        total_samples,
    )?;
    Ok(Some(changed))
}

pub(super) fn set_clip_coordinates(
    flag_planes: &mut ndarray::ArrayViewMut2<'_, bool>,
    row_changes: &[(usize, usize)],
    bins: Option<&ChannelBins<'_>>,
    may_overlap: bool,
    flag_value: bool,
) -> usize {
    if let Some(bins) = bins {
        row_changes
            .iter()
            .map(|&(corr, bin)| {
                bins.original_channels(bin)
                    .iter()
                    .filter(|&&chan| {
                        std::mem::replace(&mut flag_planes[(corr, chan)], flag_value) != flag_value
                    })
                    .count()
            })
            .sum()
    } else if may_overlap {
        row_changes
            .iter()
            .filter(|&&(corr, chan)| {
                std::mem::replace(&mut flag_planes[(corr, chan)], flag_value) != flag_value
            })
            .count()
    } else {
        let mut changed = 0;
        for &(corr, chan) in row_changes {
            if std::mem::replace(&mut flag_planes[(corr, chan)], flag_value) != flag_value {
                changed += 1;
            }
        }
        changed
    }
}

pub(super) fn clip_options(
    request: &FlagDataRequest,
    correlations: Option<&CorrelationSelection>,
    outside: bool,
) -> ClipOptions<'static> {
    ClipOptions {
        zeros: request.clipzeros,
        signed_zeros: false,
        // CASA's clipping agent stores its bounds as single-precision values.
        bounds: request
            .clipminmax
            .map(|bounds| bounds.map(|limit| f64::from(limit as f32))),
        outside,
        projections: None,
        metric: correlations.and_then(CorrelationSelection::clip_metric),
    }
}

pub(super) fn clip_channel_selection(
    ddid: Option<i32>,
    ddid_to_spw: &BTreeMap<i32, i32>,
    selections: Option<&BTreeMap<i32, ChannelSelection>>,
    widths: Option<&[u32]>,
    channel_count: usize,
    path: &str,
) -> Result<(Option<Vec<usize>>, u32), FlaggingError> {
    let ddid = ddid.expect("selected channels project DATA_DESC_ID");
    let spw = ddid_to_spw
        .get(&ddid)
        .copied()
        .ok_or_else(|| FlaggingError::MutateFlags {
            path: path.to_string(),
            reason: format!("DATA_DESC_ID {ddid} has no SPW mapping"),
        })?;
    let width = match widths {
        None => 0,
        Some([width]) => *width,
        Some(widths) => {
            widths
                .get(spw as usize)
                .copied()
                .ok_or_else(|| FlaggingError::MutateFlags {
                    path: path.to_string(),
                    reason: format!("SPW {spw} has no channel bin"),
                })?
        }
    };
    let mut channels =
        match selections.and_then(|selectors| selectors.get(&spw)) {
            Some(selection) => Some(selection.indices(channel_count).map_err(|source| {
                FlaggingError::MutateFlags {
                    path: path.to_string(),
                    reason: format!("resolve SPW {spw} channels: {source}"),
                }
            })?),
            None if width > 0 => Some((0..channel_count).collect()),
            None => None,
        };
    if width > 0
        && let Some(channels) = &mut channels
    {
        channels.sort_unstable();
    }
    Ok((channels, width))
}

pub(super) fn apply_quack_flags(
    ms: &mut MeasurementSet,
    selected_rows: &[usize],
    channel_selections: Option<&BTreeMap<i32, ChannelSelection>>,
    correlations: Option<&CorrelationSelection>,
    request: &FlagDataRequest,
) -> Result<ChangeSet, FlaggingError> {
    let from_start = match request.quackmode {
        QuackMode::Beg | QuackMode::Tail => true,
        QuackMode::End | QuackMode::BeforeEnd => false,
        QuackMode::Disabled => {
            return Ok(ChangeSet {
                agent_skipped: true,
                ..ChangeSet::default()
            });
        }
    };
    if request.quackinterval.is_nan() || request.quackinterval <= 0.0 {
        tracing::warn!("quackinterval must be greater than zero to start the quack agent");
        return Ok(ChangeSet {
            agent_skipped: true,
            ..ChangeSet::default()
        });
    }
    let table = ms.main_table();
    let mut scan_times = Vec::with_capacity(selected_rows.len());
    let mut edges = BTreeMap::<i32, f64>::new();
    for &row in selected_rows {
        request.check_cancelled()?;
        let scan = table_i32(table, row, "SCAN_NUMBER", ms.path())?;
        let time = table_f64(table, row, "TIME", ms.path())?;
        scan_times.push((row, scan, time));
        // CASA determines the unflagged time limits from whole flag cubes.
        if !request.quackincrement || clone_flag_matrix(ms, row)?.iter().any(|flag| !*flag) {
            edges
                .entry(scan)
                .and_modify(|edge| {
                    *edge = if from_start {
                        edge.min(time)
                    } else {
                        edge.max(time)
                    };
                })
                .or_insert(time);
        }
    }
    let mut quack_rows = Vec::new();
    for (row, scan, time) in scan_times {
        let Some(&edge_time) = edges.get(&scan) else {
            continue;
        };
        // CASA's edge intervals include equality. The complementary modes
        // select the samples strictly outside their respective intervals.
        let flag = match request.quackmode {
            QuackMode::Beg => time <= edge_time + request.quackinterval,
            QuackMode::End => time >= edge_time - request.quackinterval,
            QuackMode::BeforeEnd => time < edge_time - request.quackinterval,
            QuackMode::Tail => time > edge_time + request.quackinterval,
            QuackMode::Disabled => false,
        };
        if flag {
            quack_rows.push(row);
        }
    }
    // CASA updates FLAG_ROW at selected scan times only when the call
    // leaves SPW unspecified, even for an explicitly selected full window.
    let row_policy = if channel_selections.is_some() {
        SelectedFlagRowPolicy::Preserve
    } else {
        selected_flag_row_policy(correlations, SelectedFlagRowPolicy::AllSelectedRows)
    };
    set_selected_flags(
        ms,
        &quack_rows,
        channel_selections,
        correlations,
        request.action.value(),
        row_policy,
        request.cancellation.as_ref(),
    )
}
