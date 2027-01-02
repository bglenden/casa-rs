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
    let models = clip_models::ClipModels::for_selection_with_cancellation(
        ms,
        request.data_column,
        operand_rows,
        model_factory.filter(|_| request.clipoutside.is_some()),
        &path,
        request.cancellation.as_ref(),
    )?;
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
        && selection::is_whole_row_channel_selection(ms, channel_selections)
        && let Some(packed_cols) = columns.packed_vis_columns()
        && let Some(done) = try_clip_packed_complex32(
            ms,
            selected_rows,
            packed_cols,
            correlations,
            &ddid_to_spw,
            options,
            request,
            &path,
        )?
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
        row_changes.clear();
        clip::apply_clip_array_with_mode(
            data_value.as_ref(),
            clip_flags,
            clip_channels,
            ClipOptions {
                projections,
                ..options
            },
            flag_value,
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
            let row_changed =
                set_clip_coordinates(&mut flag_planes, row_changes, bins.as_ref(), flag_value);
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

fn covers_all_stored_planes(projs: &[ClipProjection], n_corr: usize) -> bool {
    let mut seen = vec![false; n_corr];
    for projection in projs {
        match *projection {
            ClipProjection::Stored(idx) if idx < n_corr => seen[idx] = true,
            _ => return false,
        }
    }
    seen.into_iter().all(|flag| flag)
}

fn whole_row_stored_correlations(
    correlations: Option<&CorrelationSelection>,
    ddid_to_spw: &BTreeMap<i32, i32>,
    n_corr: usize,
    path: &str,
) -> bool {
    let Some(selection) = correlations else {
        return true;
    };
    !ddid_to_spw.is_empty()
        && ddid_to_spw.keys().all(|&ddid| {
            selection
                .clip_projections_for(ddid, path)
                .is_ok_and(|projs| covers_all_stored_planes(projs, n_corr))
        })
}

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
                        !orig && options.matches_complex32(v)
                    } else {
                        orig && options.matches_complex32(v)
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
#[allow(clippy::too_many_arguments)]
fn try_clip_packed_complex32(
    ms: &mut MeasurementSet,
    selected_rows: &[usize],
    cols: clip_columns::PackedVisColumns,
    correlations: Option<&CorrelationSelection>,
    ddid_to_spw: &BTreeMap<i32, i32>,
    options: ClipOptions<'_>,
    request: &FlagDataRequest,
    path: &str,
) -> Result<Option<ChangeSet>, FlaggingError> {
    if selected_rows.is_empty()
        || options.projections.is_some()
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
    let expected_corr = pv.n_corr;
    if expected_corr == 0
        || pv.n_chan == 0
        || !whole_row_stored_correlations(correlations, ddid_to_spw, expected_corr, path)
    {
        return Ok(None);
    }
    let block_rows =
        tile_scan::adaptive_tile_scan_block_rows(expected_corr, pv.n_chan, cols.subtract.is_some());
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
            let view = buf.view();
            if view.n_corr != expected_corr {
                good = false;
                break;
            }
            let (t, f, c, u) = eval_clip_packed_chunk(chunk, view, options, flag_value);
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
                        let view = buf.view();
                        if view.n_corr != expected_corr {
                            status = Ok(false);
                            break;
                        }
                        let (t, f, c, u) = eval_clip_packed_chunk(chunk, view, options, flag_value);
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

fn set_clip_coordinates(
    flag_planes: &mut ndarray::ArrayViewMut2<'_, bool>,
    row_changes: &[(usize, usize)],
    bins: Option<&ChannelBins<'_>>,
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
    } else {
        row_changes
            .iter()
            .filter(|&&(corr, chan)| {
                std::mem::replace(&mut flag_planes[(corr, chan)], flag_value) != flag_value
            })
            .count()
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
        bounds: request.clip_bounds(),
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
    let ddid = ddid.ok_or_else(|| FlaggingError::MutateFlags {
        path: path.to_string(),
        reason: "channel selection requires DATA_DESC_ID".to_string(),
    })?;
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
        Some(widths) => usize::try_from(spw)
            .ok()
            .and_then(|index| widths.get(index))
            .copied()
            .ok_or_else(|| FlaggingError::MutateFlags {
                path: path.to_string(),
                reason: format!("SPW {spw} has no channel bin"),
            })?,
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

fn read_quack_times(table: &Table, rows: &[usize], path: &str) -> Result<Vec<f64>, FlaggingError> {
    table
        .column_accessor("TIME")
        .and_then(|column| column.scalar_cells_owned_for_rows(rows))
        .map_err(|source| FlaggingError::MutateFlags {
            path: path.to_string(),
            reason: format!("read selected TIME rows: {source}"),
        })?
        .into_iter()
        .enumerate()
        .map(|(index, value)| match value {
            Some(ScalarValue::Float64(v)) if v.is_finite() => Ok(v),
            Some(ScalarValue::Float32(v)) if v.is_finite() => Ok(f64::from(v)),
            Some(ScalarValue::Float64(_) | ScalarValue::Float32(_)) => {
                Err(FlaggingError::MutateFlags {
                    path: path.to_string(),
                    reason: format!("TIME row {} must be a finite Double", rows[index]),
                })
            }
            Some(other) => Err(FlaggingError::MutateFlags {
                path: path.to_string(),
                reason: format!(
                    "TIME row {} must be Float scalar, found {other:?}",
                    rows[index]
                ),
            }),
            None => Err(FlaggingError::MutateFlags {
                path: path.to_string(),
                reason: format!("TIME row {} is undefined", rows[index]),
            }),
        })
        .collect()
}

fn block_has_unflagged(
    table: &Table,
    rows: &[usize],
    path: &str,
    tile_session: &mut casa_tables::TileReadSession,
) -> Result<Vec<bool>, FlaggingError> {
    let fail = |reason: String| FlaggingError::MutateFlags {
        path: path.to_string(),
        reason,
    };
    let flag_col = table
        .column_accessor(FLAG_COLUMN)
        .map_err(|source| fail(format!("read {FLAG_COLUMN} column: {source}")))?;
    if let Some(bits) = flag_col
        .read_packed_bool_bits_uncached_with_session(rows, tile_session)
        .map_err(|source| fail(format!("read {FLAG_COLUMN} rows: {source}")))?
    {
        let total = bits.axis0_count() * bits.channel_count();
        return Ok((0..bits.row_count())
            .map(|slot| bits.count_row_ones(slot) < total)
            .collect());
    }
    let cells = flag_col
        .array_cells_owned_uncached(rows)
        .map_err(|source| fail(format!("read {FLAG_COLUMN} rows: {source}")))?;
    rows.iter()
        .zip(cells)
        .map(|(&row, cell)| match cell {
            Some(ArrayValue::Bool(flags)) => Ok(flags.iter().any(|&flag| !flag)),
            Some(other) => Err(fail(format!(
                "{FLAG_COLUMN} row {row} must be Bool array, found {other:?}"
            ))),
            None => Err(fail(format!("{FLAG_COLUMN} row {row} is undefined"))),
        })
        .collect()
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
    if selected_rows.is_empty() {
        return Ok(ChangeSet::default());
    }
    let path = display_ms_path(ms);
    let table = ms.main_table();
    let block_rows = if request.quackincrement {
        FLAG_BATCH_ROWS
    } else {
        tile_scan::TILE_SCAN_BLOCK_ROWS
    };
    let mut tile_session = casa_tables::TileReadSession::new();
    let mut scan_times = Vec::with_capacity(selected_rows.len());
    let mut edges = BTreeMap::<i32, f64>::new();
    for block in selected_rows.chunks(block_rows) {
        request.check_cancelled()?;
        let scans = load_i32_cells(table, block, "SCAN_NUMBER", &path)?;
        let times = read_quack_times(table, block, &path)?;
        let unflagged = if request.quackincrement {
            Some(block_has_unflagged(table, block, &path, &mut tile_session)?)
        } else {
            None
        };
        for (slot, ((&row, scan), time)) in block.iter().zip(scans).zip(times).enumerate() {
            scan_times.push((row, scan, time));
            // CASA determines the unflagged time limits from whole flag cubes.
            if unflagged.as_ref().is_none_or(|flags| flags[slot]) {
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
    }
    let mut quack_rows = Vec::new();
    for (index, (row, scan, time)) in scan_times.into_iter().enumerate() {
        if index % 4096 == 0 {
            request.check_cancelled()?;
        }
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

#[cfg(test)]
mod tests {
    use super::*;
    use casa_components::{ComponentList, ComponentShape, Flux, SkyComponent, SpectralModel};
    use casa_core::measures::direction::{DirectionRef, MDirection};
    use casa_core::measures::frequency::{FrequencyRef, MFrequency};
    use casa_ms::{VirtualModelEntry, VirtualModelKind, put_virtual_model};
    use ndarray::ShapeBuilder;
    use tempfile::TempDir;

    use super::super::tile_scan_tests::{build_fixture_ms, copy_dir_recursive, read_all_flags};

    #[test]
    fn packed_clip_fast_path_matches_batch_path_for_all_metrics_flag_and_unflag() {
        let tmp = TempDir::new().unwrap();
        let base = build_fixture_ms(tmp.path(), "packed_clip_base.ms", false);
        // Select SPW 0 rows (uniform [4, 16] shape) and inject edge values:
        // zero, f32::EPSILON rounding edge, NaN, Inf, negative real/imag.
        let spw0_rows: Vec<usize> = {
            let mut ms = MeasurementSet::open(&base).unwrap();
            let ddids = load_i32_cells(
                ms.main_table(),
                &(0..ms.row_count()).collect::<Vec<_>>(),
                "DATA_DESC_ID",
                "base",
            )
            .unwrap();
            let rows: Vec<usize> = ddids
                .iter()
                .enumerate()
                .filter_map(|(r, &d)| (d == 0).then_some(r))
                .collect();
            assert!(!rows.is_empty());
            let mut writer = ms
                .main_table_mut()
                .row_accessor_mut()
                .prepare(&["DATA", "FLAG"])
                .unwrap();
            let data_slot = writer.column_index("DATA").unwrap();
            let flag_slot = writer.column_index("FLAG").unwrap();
            let eps = f32::EPSILON;
            for (i, &r) in rows.iter().enumerate() {
                let mut data =
                    ArrayD::<Complex32>::from_elem(IxDyn(&[4, 16]).f(), Complex32::new(2.0, -1.0));
                let mut flags = ArrayD::<bool>::from_elem(IxDyn(&[4, 16]).f(), false);
                data[[0, 0]] = Complex32::new(0.0, 0.0);
                data[[0, 1]] = Complex32::new(eps, eps * 0.0003);
                data[[0, 2]] = Complex32::new(f32::NAN, 1.0);
                data[[0, 3]] = Complex32::new(1.0, f32::NAN);
                data[[1, 4]] = Complex32::new(f32::INFINITY, 0.0);
                data[[2, 5]] = Complex32::new(-3.0, 4.0);
                data[[3, 6]] = Complex32::new(1e-4, 0.0);
                if i % 2 == 0 {
                    flags[[0, 0]] = true;
                    flags[[2, 5]] = true;
                }
                writer.seek(r).unwrap();
                writer
                    .set_value_at(data_slot, Value::Array(ArrayValue::Complex32(data)))
                    .unwrap();
                writer
                    .set_value_at(flag_slot, Value::Array(ArrayValue::Bool(flags)))
                    .unwrap();
            }
            drop(writer);
            ms.save().unwrap();
            rows
        };

        for (expr, bounds, outside, zeros, action) in [
            (
                "ABS_ALL",
                Some([0.5, 3.0]),
                true,
                true,
                FlagDataAction::Flag,
            ),
            (
                "REAL_ALL",
                Some([-1.0, 2.5]),
                false,
                true,
                FlagDataAction::Flag,
            ),
            (
                "IMAG_ALL",
                Some([-2.0, 0.5]),
                false,
                false,
                FlagDataAction::Flag,
            ),
            (
                "ARG_ALL",
                Some([-1.0, 1.0]),
                false,
                true,
                FlagDataAction::Flag,
            ),
            (
                "NORM_ALL",
                Some([1.0, 6.0]),
                true,
                true,
                FlagDataAction::Flag,
            ),
            (
                "ABS_ALL",
                Some([0.5, 3.0]),
                false,
                true,
                FlagDataAction::Unflag,
            ),
        ] {
            let fast_dir = tmp.path().join(format!("fast_{expr}_{action:?}.ms"));
            let ref_dir = tmp.path().join(format!("ref_{expr}_{action:?}.ms"));
            copy_dir_recursive(&base, &fast_dir);
            copy_dir_recursive(&base, &ref_dir);
            let req = FlagDataRequest {
                mode: FlagDataMode::Clip,
                action,
                data_column: FlagDataColumn::Data,
                correlation: Some(expr.to_string()),
                clipminmax: bounds,
                clipoutside: Some(outside),
                clipzeros: zeros,
                flagbackup: false,
                ..FlagDataRequest::default()
            };

            // Fast path: directly call try_clip_packed_complex32 to guarantee it executes.
            let fast_changes = {
                let mut ms = MeasurementSet::open(&fast_dir).unwrap();
                let ms_display = display_ms_path(&ms);
                let corrs =
                    CorrelationSelection::read(&ms, FlagDataMode::Clip, FlagDataColumn::Data, expr)
                        .unwrap();
                let ddid_to_spw = data_description_spw_map(&ms).unwrap();
                let cols = ClipColumns::bind(ms.main_table(), FlagDataColumn::Data, false, None)
                    .unwrap()
                    .unwrap();
                let packed = cols.packed_vis_columns().unwrap();
                let opts = clip_options(&req, corrs.as_ref(), outside);
                let res = try_clip_packed_complex32(
                    &mut ms,
                    &spw0_rows,
                    packed,
                    corrs.as_ref(),
                    &ddid_to_spw,
                    opts,
                    &req,
                    &ms_display,
                )
                .unwrap()
                .expect("packed clip fast path must activate for uniform stored correlations");
                ms.save().unwrap();
                res
            };

            // Reference path: reverse row order so packed fast path declines and batch path runs.
            let ref_changes = {
                let mut ms = MeasurementSet::open(&ref_dir).unwrap();
                let corrs =
                    CorrelationSelection::read(&ms, FlagDataMode::Clip, FlagDataColumn::Data, expr)
                        .unwrap();
                let mut rev_rows = spw0_rows.clone();
                rev_rows.reverse();
                let res = apply_clip_flags(
                    &mut ms,
                    &rev_rows,
                    None,
                    corrs.as_ref(),
                    &req,
                    None,
                    AveragedAgentInput::default(),
                )
                .unwrap();
                ms.save().unwrap();
                res
            };

            assert_eq!(
                fast_changes.changed_samples, ref_changes.changed_samples,
                "{expr} {action:?}"
            );
            assert_eq!(
                fast_changes.summary, ref_changes.summary,
                "{expr} {action:?}"
            );
            assert_eq!(
                read_all_flags(&fast_dir),
                read_all_flags(&ref_dir),
                "{expr} {action:?}"
            );
        }
    }

    #[test]
    fn clipoutside_none_with_virtual_model_residual_skips_instead_of_missing_column() {
        let tmp = TempDir::new().unwrap();
        let ms_path = build_fixture_ms(tmp.path(), "virt_clipoutside_none.ms", false);
        // Attach a virtual ComponentList on field 0, then remove physical MODEL_DATA.
        {
            let mut ms = MeasurementSet::open(&ms_path).unwrap();
            let mut list = ComponentList::new();
            list.push(SkyComponent::new(
                Flux::stokes_jy(2.0, 0.0, 0.0, 0.0),
                ComponentShape::point(MDirection::from_angles(0.5, 0.3, DirectionRef::J2000)),
                SpectralModel::constant(MFrequency::new(1.4e9, FrequencyRef::LSRK)),
            ));
            let entry = VirtualModelEntry {
                kind: VirtualModelKind::ComponentList,
                index_combination: vec![[0, 0, 1, 0]],
                channel_selection: vec![],
                container: list.to_record().unwrap(),
            };
            put_virtual_model(&mut ms, &entry, false).unwrap();
        }
        let mut ms = MeasurementSet::open(&ms_path).unwrap();
        assert!(
            !ms.main_table()
                .schema()
                .unwrap()
                .contains_column("MODEL_DATA")
        );
        let rows: Vec<usize> = (0..ms.row_count()).collect();

        for (col, expect_skip) in [
            (FlagDataColumn::ResidualData, true),
            (FlagDataColumn::Residual, true),
            (FlagDataColumn::ModelData, false),
        ] {
            let req = FlagDataRequest {
                mode: FlagDataMode::Clip,
                data_column: col,
                clipoutside: None,
                flagbackup: false,
                ..FlagDataRequest::default()
            };
            let result = apply_clip_flags(
                &mut ms,
                &rows,
                None,
                None,
                &req,
                None,
                AveragedAgentInput::default(),
            );
            if expect_skip {
                assert!(
                    result
                        .expect("residual with virtual model skips")
                        .agent_skipped,
                    "{col:?}"
                );
            } else {
                assert!(
                    matches!(result, Err(FlaggingError::MissingClipColumn)),
                    "{col:?}"
                );
            }
        }
    }

    #[test]
    fn quack_batched_uncached_handles_increment_and_rejects_non_finite_time() {
        let tmp = TempDir::new().unwrap();
        let ms_path = build_fixture_ms(tmp.path(), "quack_batch.ms", false);
        let mut ms = MeasurementSet::open(&ms_path).unwrap();
        let rows: Vec<usize> = (0..ms.row_count()).collect();

        // Flag earliest scan-1 timestamp so quackincrement=true advances the scan edge.
        let req = FlagDataRequest {
            mode: FlagDataMode::Quack,
            quackmode: QuackMode::Beg,
            quackinterval: 15.0,
            quackincrement: true,
            flagbackup: false,
            ..FlagDataRequest::default()
        };
        let first = apply_quack_flags(&mut ms, &rows, None, None, &req).expect("first quack");
        assert!(first.changed_samples > 0);
        ms.save().unwrap();

        let mut ms = MeasurementSet::open(&ms_path).unwrap();
        let second = apply_quack_flags(&mut ms, &rows, None, None, &req).expect("second quack");
        assert!(
            second.changed_samples > 0,
            "quackincrement should advance past flagged edge"
        );

        // Inject NaN TIME on row 0 and verify clean rejection.
        let mut writer = ms
            .main_table_mut()
            .row_accessor_mut()
            .prepare(&["TIME"])
            .unwrap();
        let slot = writer.column_index("TIME").unwrap();
        writer.seek(0).unwrap();
        writer
            .set_value_at(slot, Value::Scalar(ScalarValue::Float64(f64::NAN)))
            .unwrap();
        drop(writer);
        let err = apply_quack_flags(&mut ms, &rows, None, None, &req)
            .err()
            .expect("non-finite TIME must error");
        assert!(err.to_string().contains("finite Double"), "{err}");
    }
}
