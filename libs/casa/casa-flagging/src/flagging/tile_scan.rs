// SPDX-License-Identifier: LGPL-3.0-or-later
//! Shared ascending-row packed tile-scan helpers for `rflag` and `tfcrop`.

use std::collections::{BTreeMap, BTreeSet};

use casa_core::{ArrayValue, Complex32};
use casa_ms::MeasurementSet;
use casa_tables::Table;
use ndarray::{ArrayD, IxDyn};

use super::autoflag_stream::{WRITE_FLAG_BATCH_ROWS, merge_autoflag_changes};
use super::{
    ChangeSet, ChannelSelection, FLAG_COLUMN, FlaggingError, check_cancelled, display_ms_path,
    write_touched_flag_updates,
};
use casa_core::cancellation::Cancellation;

/// Contiguous ascending row block size for sequential packed tile scans.
pub(super) const TILE_SCAN_BLOCK_ROWS: usize = 8_192;

/// One row read scheduled in ascending MS row order.
#[derive(Clone, Copy)]
pub(super) struct ScanEvent {
    pub(super) ms_row: usize,
    pub(super) group_id: usize,
    pub(super) time_slot: usize,
}

/// Packed `[corr, chan, row]` Fortran-order block of `Complex32` visibilities and `bool` flags.
pub(super) struct PackedBlock<'a> {
    pub(super) n_corr: usize,
    pub(super) n_chan: usize,
    data: &'a [Complex32],
    flags: &'a [bool],
}

impl<'a> PackedBlock<'a> {
    #[inline]
    pub(super) fn vis(&self, row_slot: usize, corr: usize, chan: usize) -> Complex32 {
        self.data[(row_slot * self.n_chan + chan) * self.n_corr + corr]
    }

    #[inline]
    pub(super) fn flag(&self, row_slot: usize, corr: usize, chan: usize) -> bool {
        self.flags[(row_slot * self.n_chan + chan) * self.n_corr + corr]
    }
}

/// Owned buffers backing a [`PackedBlock`].
pub(super) struct PackedBlockBuffers {
    data: ArrayD<Complex32>,
    flags: ArrayD<bool>,
}

impl PackedBlockBuffers {
    /// Attempt to read `rows` in packed Fortran order `[n_corr, n_chan, n_rows]`.
    /// Returns `Ok(None)` when the layout is unsupported, non-`Complex32`, mixed-shape,
    /// or has pending table edits, signaling the caller to fall back cleanly.
    pub(super) fn read(
        table: &Table,
        data_col: &str,
        rows: &[usize],
        path: &str,
    ) -> Result<Option<Self>, FlaggingError> {
        let fail = |reason: String| FlaggingError::MutateFlags {
            path: path.to_string(),
            reason,
        };
        let data_arr = table
            .column_accessor(data_col)
            .and_then(|acc| acc.packed_2d_cells_uncached(rows))
            .map_err(|e| fail(format!("read packed {data_col}: {e}")))?;
        let Some(ArrayValue::Complex32(data)) = data_arr else {
            return Ok(None);
        };
        let flag_arr = table
            .column_accessor(FLAG_COLUMN)
            .and_then(|acc| acc.packed_2d_cells_uncached(rows))
            .map_err(|e| fail(format!("read packed {FLAG_COLUMN}: {e}")))?;
        let Some(ArrayValue::Bool(flags)) = flag_arr else {
            return Ok(None);
        };
        if data.ndim() != 3 || flags.shape() != data.shape() || data.shape()[2] != rows.len() {
            return Ok(None);
        }
        let n_corr = data.shape()[0];
        let n_chan = data.shape()[1];
        let expected_strides = [1isize, n_corr as isize, (n_corr * n_chan) as isize];
        if data.strides() != expected_strides
            || flags.strides() != expected_strides
            || data.as_slice_memory_order().is_none()
            || flags.as_slice_memory_order().is_none()
        {
            return Ok(None);
        }
        Ok(Some(Self { data, flags }))
    }

    pub(super) fn view(&self) -> PackedBlock<'_> {
        let shape = self.data.shape();
        PackedBlock {
            n_corr: shape[0],
            n_chan: shape[1],
            data: self.data.as_slice_memory_order().expect("checked layout"),
            flags: self.flags.as_slice_memory_order().expect("checked layout"),
        }
    }
}

/// Probe whether `data_col` and `FLAG` on `probe_row` support packed `Complex32` tile scans.
pub(super) fn probe_packed_complex32(
    ms: &MeasurementSet,
    data_col: &str,
    probe_row: usize,
    path: &str,
) -> Result<bool, FlaggingError> {
    Ok(PackedBlockBuffers::read(ms.main_table(), data_col, &[probe_row], path)?.is_some())
}

/// Resolve selected channels for `spw` (or `None` meaning all channels).
pub(super) fn resolve_spw_channels(
    spw: i32,
    n_chan: usize,
    channel_selections: Option<&BTreeMap<i32, ChannelSelection>>,
    path: &str,
) -> Result<Option<Vec<usize>>, FlaggingError> {
    channel_selections
        .and_then(|selectors| selectors.get(&spw))
        .map(|selection| {
            selection
                .indices(n_chan)
                .map_err(|source| FlaggingError::MutateFlags {
                    path: path.to_string(),
                    reason: format!("resolve SPW {spw} channels: {source}"),
                })
        })
        .transpose()
}

/// Compact bitset storing one bit per `(row, corr, chan)` cell.
pub(super) struct BitGrid {
    words: Vec<u64>,
}

impl BitGrid {
    pub(super) fn new(total_bits: usize) -> Self {
        Self {
            words: vec![0u64; total_bits.div_ceil(64)],
        }
    }

    #[inline]
    pub(super) fn get(&self, bit: usize) -> bool {
        (self.words[bit >> 6] & (1u64 << (bit & 63))) != 0
    }

    #[inline]
    pub(super) fn set(&mut self, bit: usize) {
        self.words[bit >> 6] |= 1u64 << (bit & 63);
    }
}

/// Apply CASA's `extendflags` rule (80% across channels, 50% across time, across pols)
/// to a baseline's bitpacked `(orig, modified)` grid.
///
/// When `selected_chans` is `Some`, counts over all `n_corr × n_chan` stored channels
/// and only writes extensions back into `selected_chans` (matching `dense_extend.rs`).
/// When `selected_chans` is `None`, counts over `active_corrs` × `n_chan`.
/// When `restrict_corrs` is `Some`, only updates planes in `restrict_corrs`.
#[allow(clippy::too_many_arguments)]
pub(super) fn extend_bitpacked_baseline(
    n_times: usize,
    n_corr: usize,
    n_chan: usize,
    active_corrs: &[usize],
    selected_chans: Option<&[usize]>,
    restrict_corrs: Option<&[usize]>,
    orig: &BitGrid,
    modified: &mut BitGrid,
) {
    if n_times == 0 || n_chan == 0 {
        return;
    }
    let count_all_corrs = selected_chans.is_some();
    let count_corrs: Vec<usize> = if count_all_corrs {
        (0..n_corr).collect()
    } else {
        active_corrs.to_vec()
    };
    if count_corrs.is_empty() {
        return;
    }
    let nk_sel = selected_chans.map_or(n_chan, <[usize]>::len);
    if nk_sel == 0 {
        return;
    }
    let nc_cnt = count_corrs.len();
    let row_stride = n_corr * n_chan;
    let mut row_counts = vec![0usize; n_times * nc_cnt];
    let mut chan_counts = vec![0usize; nc_cnt * n_chan];
    let mut orig_or_mod = vec![false; n_times * nc_cnt * n_chan];

    for t in 0..n_times {
        let base = t * row_stride;
        for (ci, &c) in count_corrs.iter().enumerate() {
            let mut rsum = 0usize;
            let o_base = (t * nc_cnt + ci) * n_chan;
            for k in 0..n_chan {
                let bit = base + c * n_chan + k;
                let flagged = orig.get(bit) || modified.get(bit);
                orig_or_mod[o_base + k] = flagged;
                if flagged {
                    rsum += 1;
                    chan_counts[ci * n_chan + k] += 1;
                }
            }
            row_counts[t * nc_cnt + ci] = rsum;
        }
    }

    let row_hit: Vec<bool> = row_counts
        .iter()
        .map(|&f| 100.0 * f as f64 / n_chan as f64 >= 80.0)
        .collect();
    let chan_hit: Vec<bool> = chan_counts
        .iter()
        .map(|&f| 100.0 * f as f64 / n_times as f64 >= 50.0)
        .collect();

    let mut pol_any = vec![false; n_times * n_chan];
    for t in 0..n_times {
        let p_base = t * n_chan;
        for ci in 0..nc_cnt {
            if row_hit[t * nc_cnt + ci] {
                pol_any[p_base..p_base + n_chan].fill(true);
                continue;
            }
            let c_hits = &chan_hit[ci * n_chan..(ci + 1) * n_chan];
            let o_slice = &orig_or_mod[(t * nc_cnt + ci) * n_chan..(t * nc_cnt + ci + 1) * n_chan];
            for k in 0..n_chan {
                if o_slice[k] || c_hits[k] {
                    pol_any[p_base + k] = true;
                }
            }
        }
    }

    let write_corrs = restrict_corrs.unwrap_or(active_corrs);
    for t in 0..n_times {
        let base = t * row_stride;
        let p_base = t * n_chan;
        for &c in write_corrs {
            if let Some(chans) = selected_chans {
                for &k in chans {
                    if pol_any[p_base + k] {
                        modified.set(base + c * n_chan + k);
                    }
                }
            } else {
                for k in 0..n_chan {
                    if pol_any[p_base + k] {
                        modified.set(base + c * n_chan + k);
                    }
                }
            }
        }
    }
}

/// Write updated `FLAG` cells `(ms_row, full_flag_array)` in ascending batches.
/// `update_flag_row` is `false` for CASA `action='apply'` flagging calls.
pub(super) fn write_row_updates_batched(
    ms: &mut MeasurementSet,
    mut updates: Vec<(usize, ArrayD<bool>)>,
    changed_samples: usize,
    cancellation: Option<&Cancellation>,
) -> Result<ChangeSet, FlaggingError> {
    let mut total = ChangeSet {
        changed_samples,
        ..ChangeSet::default()
    };
    if updates.is_empty() {
        return Ok(total);
    }
    updates.sort_unstable_by_key(|(row, _)| *row);
    let mut iter = updates.into_iter().peekable();
    while iter.peek().is_some() {
        check_cancelled(cancellation)?;
        let mut map = BTreeMap::new();
        let mut touched = BTreeSet::new();
        for _ in 0..WRITE_FLAG_BATCH_ROWS {
            let Some((row, arr)) = iter.next() else {
                break;
            };
            touched.insert(row);
            map.insert(row, arr);
        }
        let mut part = ChangeSet::default();
        write_touched_flag_updates(ms, map, touched, |_| false, &mut part)?;
        merge_autoflag_changes(&mut total, part);
    }
    Ok(total)
}

/// Read an ascending block of events, splitting by `ddid` only if mixed shapes occur.
pub(super) fn visit_packed_blocks<F>(
    ms: &MeasurementSet,
    data_col: &str,
    events: &[ScanEvent],
    group_ddid: &[i32],
    cancellation: Option<&Cancellation>,
    mut on_subblock: F,
) -> Result<bool, FlaggingError>
where
    F: FnMut(&[(usize, ScanEvent)], PackedBlock<'_>) -> Result<(), FlaggingError>,
{
    let path = display_ms_path(ms);
    let table = ms.main_table();
    let mut mapped = Vec::with_capacity(TILE_SCAN_BLOCK_ROWS);
    let mut unique_rows = Vec::with_capacity(TILE_SCAN_BLOCK_ROWS);
    for chunk in events.chunks(TILE_SCAN_BLOCK_ROWS) {
        check_cancelled(cancellation)?;
        unique_rows.clear();
        mapped.clear();
        for &ev in chunk {
            let slot = if unique_rows.last() == Some(&ev.ms_row) {
                unique_rows.len() - 1
            } else {
                let s = unique_rows.len();
                unique_rows.push(ev.ms_row);
                s
            };
            mapped.push((slot, ev));
        }
        if let Some(buf) = PackedBlockBuffers::read(table, data_col, &unique_rows, &path)? {
            on_subblock(&mapped, buf.view())?;
            continue;
        }
        // Mixed-shape block (e.g. multiple DDIDs with different channel counts):
        // split by DDID while preserving ascending row order inside each sub-block.
        let mut by_ddid = BTreeMap::<i32, Vec<ScanEvent>>::new();
        for &ev in chunk {
            by_ddid.entry(group_ddid[ev.group_id]).or_default().push(ev);
        }
        if by_ddid.len() <= 1 {
            return Ok(false);
        }
        for sub_events in by_ddid.into_values() {
            let mut sub_rows = Vec::with_capacity(sub_events.len());
            let mut sub_mapped = Vec::with_capacity(sub_events.len());
            for ev in sub_events {
                let slot = if sub_rows.last() == Some(&ev.ms_row) {
                    sub_rows.len() - 1
                } else {
                    let s = sub_rows.len();
                    sub_rows.push(ev.ms_row);
                    s
                };
                sub_mapped.push((slot, ev));
            }
            let Some(buf) = PackedBlockBuffers::read(table, data_col, &sub_rows, &path)? else {
                return Ok(false);
            };
            on_subblock(&sub_mapped, buf.view())?;
        }
    }
    Ok(true)
}

/// Compact bitpacked flag update for one MS row (1 bit/sample).
pub(super) struct CompactFlagUpdate {
    pub(super) ms_row: usize,
    pub(super) n_corr: usize,
    pub(super) n_chan: usize,
    pub(super) bits: Vec<u64>,
}

impl CompactFlagUpdate {
    pub(super) fn into_array(self) -> ArrayD<bool> {
        let mut arr = ArrayD::from_elem(IxDyn(&[self.n_corr, self.n_chan]), false);
        let mut bit = 0usize;
        for c in 0..self.n_corr {
            for k in 0..self.n_chan {
                arr[[c, k]] = (self.bits[bit >> 6] & (1u64 << (bit & 63))) != 0;
                bit += 1;
            }
        }
        arr
    }
}

/// Owned buffers backing a flag-only packed block (`[n_corr, n_chan, n_rows]`, Fortran order).
pub(super) struct PackedFlagBlock<'a> {
    pub(super) n_corr: usize,
    pub(super) n_chan: usize,
    flags: &'a [bool],
}

impl<'a> PackedFlagBlock<'a> {
    #[inline]
    pub(super) fn flag(&self, row_slot: usize, corr: usize, chan: usize) -> bool {
        self.flags[(row_slot * self.n_chan + chan) * self.n_corr + corr]
    }
}

fn read_packed_flag_block(
    table: &Table,
    rows: &[usize],
    path: &str,
) -> Result<Option<ArrayD<bool>>, FlaggingError> {
    let flag_arr = table
        .column_accessor(FLAG_COLUMN)
        .and_then(|acc| acc.packed_2d_cells_uncached(rows))
        .map_err(|e| FlaggingError::MutateFlags {
            path: path.to_string(),
            reason: format!("read packed {FLAG_COLUMN}: {e}"),
        })?;
    let Some(ArrayValue::Bool(flags)) = flag_arr else {
        return Ok(None);
    };
    if flags.ndim() != 3 || flags.shape()[2] != rows.len() {
        return Ok(None);
    }
    let n_corr = flags.shape()[0];
    let n_chan = flags.shape()[1];
    let expected_strides = [1isize, n_corr as isize, (n_corr * n_chan) as isize];
    if flags.strides() != expected_strides || flags.as_slice_memory_order().is_none() {
        return Ok(None);
    }
    Ok(Some(flags))
}

/// Read ascending blocks of `FLAG` only, splitting by `ddid` when mixed shapes occur.
pub(super) fn visit_packed_flag_blocks<F>(
    ms: &MeasurementSet,
    events: &[ScanEvent],
    group_ddid: &[i32],
    cancellation: Option<&Cancellation>,
    mut on_subblock: F,
) -> Result<bool, FlaggingError>
where
    F: FnMut(&[(usize, ScanEvent)], PackedFlagBlock<'_>) -> Result<bool, FlaggingError>,
{
    let path = display_ms_path(ms);
    let table = ms.main_table();
    let mut mapped = Vec::with_capacity(TILE_SCAN_BLOCK_ROWS);
    let mut unique_rows = Vec::with_capacity(TILE_SCAN_BLOCK_ROWS);
    for chunk in events.chunks(TILE_SCAN_BLOCK_ROWS) {
        check_cancelled(cancellation)?;
        unique_rows.clear();
        mapped.clear();
        for &ev in chunk {
            let slot = if unique_rows.last() == Some(&ev.ms_row) {
                unique_rows.len() - 1
            } else {
                let s = unique_rows.len();
                unique_rows.push(ev.ms_row);
                s
            };
            mapped.push((slot, ev));
        }
        if let Some(arr) = read_packed_flag_block(table, &unique_rows, &path)? {
            let shape = arr.shape();
            let view = PackedFlagBlock {
                n_corr: shape[0],
                n_chan: shape[1],
                flags: arr.as_slice_memory_order().expect("checked layout"),
            };
            if !on_subblock(&mapped, view)? {
                return Ok(false);
            }
            continue;
        }
        let mut by_ddid = BTreeMap::<i32, Vec<ScanEvent>>::new();
        for &ev in chunk {
            by_ddid.entry(group_ddid[ev.group_id]).or_default().push(ev);
        }
        if by_ddid.len() <= 1 {
            return Ok(false);
        }
        for sub_events in by_ddid.into_values() {
            let mut sub_rows = Vec::with_capacity(sub_events.len());
            let mut sub_mapped = Vec::with_capacity(sub_events.len());
            for ev in sub_events {
                let slot = if sub_rows.last() == Some(&ev.ms_row) {
                    sub_rows.len() - 1
                } else {
                    let s = sub_rows.len();
                    sub_rows.push(ev.ms_row);
                    s
                };
                sub_mapped.push((slot, ev));
            }
            let Some(arr) = read_packed_flag_block(table, &sub_rows, &path)? else {
                return Ok(false);
            };
            let shape = arr.shape();
            let view = PackedFlagBlock {
                n_corr: shape[0],
                n_chan: shape[1],
                flags: arr.as_slice_memory_order().expect("checked layout"),
            };
            if !on_subblock(&sub_mapped, view)? {
                return Ok(false);
            }
        }
    }
    Ok(true)
}

/// Write compact bitpacked flag updates in ascending `WRITE_FLAG_BATCH_ROWS` batches.
pub(super) fn write_compact_updates_batched(
    ms: &mut MeasurementSet,
    mut updates: Vec<CompactFlagUpdate>,
    changed_samples: usize,
    update_flag_row: bool,
    cancellation: Option<&Cancellation>,
) -> Result<ChangeSet, FlaggingError> {
    let mut total = ChangeSet {
        changed_samples,
        ..ChangeSet::default()
    };
    if updates.is_empty() {
        return Ok(total);
    }
    updates.sort_unstable_by_key(|u| u.ms_row);
    let mut iter = updates.into_iter().peekable();
    while iter.peek().is_some() {
        check_cancelled(cancellation)?;
        let mut map = BTreeMap::new();
        let mut touched = BTreeSet::new();
        for _ in 0..WRITE_FLAG_BATCH_ROWS {
            let Some(update) = iter.next() else {
                break;
            };
            let row = update.ms_row;
            touched.insert(row);
            map.insert(row, update.into_array());
        }
        let mut part = ChangeSet::default();
        write_touched_flag_updates(ms, map, touched, |_| update_flag_row, &mut part)?;
        merge_autoflag_changes(&mut total, part);
    }
    Ok(total)
}

/// Build a compact bitpacked update when any sample in `base_bit..base_bit + n_corr * n_chan` flipped.
pub(super) fn build_compact_flag_update(
    ms_row: usize,
    n_corr: usize,
    n_chan: usize,
    orig: &BitGrid,
    modified: &BitGrid,
    base_bit: usize,
) -> Option<(CompactFlagUpdate, usize)> {
    let total = n_corr * n_chan;
    let mut changed = 0usize;
    for i in 0..total {
        if modified.get(base_bit + i) && !orig.get(base_bit + i) {
            changed += 1;
        }
    }
    if changed == 0 {
        return None;
    }
    let mut bits = vec![0u64; total.div_ceil(64)];
    for i in 0..total {
        if orig.get(base_bit + i) || modified.get(base_bit + i) {
            bits[i >> 6] |= 1u64 << (i & 63);
        }
    }
    Some((
        CompactFlagUpdate {
            ms_row,
            n_corr,
            n_chan,
            bits,
        },
        changed,
    ))
}

/// Build `(n_corr, n_chan)` `ArrayD<bool>` for `ms_row`, updating any newly flagged bits.
pub(super) fn build_updated_flag_array(
    n_corr: usize,
    n_chan: usize,
    orig: &BitGrid,
    modified: &BitGrid,
    base_bit: usize,
) -> Option<(ArrayD<bool>, usize)> {
    let mut changed = 0usize;
    let total = n_corr * n_chan;
    for i in 0..total {
        if modified.get(base_bit + i) && !orig.get(base_bit + i) {
            changed += 1;
        }
    }
    if changed == 0 {
        return None;
    }
    let mut arr = ArrayD::from_elem(IxDyn(&[n_corr, n_chan]), false);
    for c in 0..n_corr {
        for k in 0..n_chan {
            let idx = base_bit + c * n_chan + k;
            arr[[c, k]] = orig.get(idx) || modified.get(idx);
        }
    }
    Some((arr, changed))
}
